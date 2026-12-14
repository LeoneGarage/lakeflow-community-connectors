"""Tests of informix_staging.py.

Snapshot staging: pages, manifests and their sweeps, and the start of an incremental
snapshot.
"""

from __future__ import annotations

import contextlib
import dataclasses
import errno
import gzip
import hashlib
import importlib
import json
import os
import pickle
import random as random_module
import tempfile
import threading
import time
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from unittest import mock

from informix_test_support import (
    FakeBridge,
    InformixError,
    InformixLakeflowConnect,
    LakeflowContractCase,
    PurePythonInformixBridge,
    Table,
    _incremental_reader_offset,
    _IndexScanSource,
    _schema_fingerprint,
    _table,
    informix_module,
)


class StagingContractTests(LakeflowContractCase):
    """The contract suite's tests of staging: run against the in-memory bridge."""

    def test_snapshot_defers_timestamp_validation_to_framework(self):
        for label, value in (
            ("invalid", "not-a-timestamp"),
            ("zoned", "2026-07-24T12:00:00+10:00"),
        ):
            with self.subTest(label=label):
                bridge = FakeBridge()
                bridge.tables[0]["columns"].append(
                    {
                        "name": "event_time",
                        "type_name": "DATETIME",
                        "nullable": True,
                        "length": 0x000A,
                    }
                )
                for row in bridge.rows:
                    row["event_time"] = value
                connector = self.connector(bridge, registration_scope=f"bad-timestamp-{label}")

                rows, _ = connector.read_table("app.orders", {}, {})
                self.assertEqual(list(rows)[0]["event_time"], value)

    def test_cdc_defers_spark_type_validation_to_framework(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.orders", {}, {})
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 101},
            {
                "op": "INSERT",
                "tx_id": 7,
                "lsn": 102,
                "row": {"id": object(), "value": "invalid"},
            },
            {"op": "COMMIT", "tx_id": 7, "lsn": 103},
        ]

        rows, _ = connector.read_table("app.orders", checkpoint, {})
        self.assertIs(list(rows)[0]["id"], bridge.changes[1]["row"]["id"])

    def test_a_change_without_the_column_the_scan_paged_by_fails_for_a_full_refresh(self):
        # Informix returns a row logged before a column was dropped without it: replayed
        # after the scan's index column went, a change had no value to place by, and the
        # read failed with a KeyError.
        scan = {
            "index_scan": {
                "keys": ["id"],
                "descending": [False],
                "pages": [[None, 100, 110]],
                "end": 210,
                "suppress": [],
                "keep": [],
                "settled": [],
                "time": None,
            }
        }
        connector = self.connector(_IndexScanSource(random_module.Random(1)))
        connector._read_snapshot_stage_manifest = lambda *_: scan
        connector._offset_scopes = lambda checkpoint: ("scope", "scope")
        keyless = Table.parse(_table(primary_keys=()), "demo")
        transactions = informix_module._transaction_batch(
            [
                {"op": "BEGIN", "tx_id": 1, "lsn": 150},
                {"op": "INSERT", "tx_id": 1, "lsn": 151, "table": keyless.name, "row": {"x": 1}},
                {"op": "COMMIT", "tx_id": 1, "lsn": 152},
            ]
        )[0]
        with self.assertRaisesRegex(
            InformixError, "no longer has column\\(s\\) id, which its index-ordered snapshot"
        ):
            connector._drop_scanned_changes(
                keyless, {"commit_lsn": "90", "schema_id": "s"}, {}, transactions
            )

    def test_an_update_without_the_column_the_scan_paged_by_fails_for_a_full_refresh(self):
        # An UPDATE's two images were compared by the scan's index value before either was
        # checked for it: with the column dropped, the read failed with a KeyError.
        scan = {
            "index_scan": {
                "keys": ["id"],
                "descending": [False],
                "pages": [[None, 100, 110]],
                "end": 210,
                "suppress": [],
                "keep": [],
                "settled": [],
                "time": None,
            }
        }
        connector = self.connector(_IndexScanSource(random_module.Random(1)))
        connector._read_snapshot_stage_manifest = lambda *_: scan
        connector._offset_scopes = lambda checkpoint: ("scope", "scope")
        keyless = Table.parse(_table(primary_keys=()), "demo")
        transactions = informix_module._transaction_batch(
            [
                {"op": "BEGIN", "tx_id": 1, "lsn": 150},
                *(
                    {"op": op, "tx_id": 1, "lsn": lsn, "table": keyless.name, "row": {"x": lsn}}
                    for op, lsn in (("BEFORE_UPDATE", 151), ("AFTER_UPDATE", 152))
                ),
                {"op": "COMMIT", "tx_id": 1, "lsn": 153},
            ]
        )[0]
        with self.assertRaisesRegex(
            InformixError, "no longer has column\\(s\\) id, which its index-ordered snapshot"
        ):
            connector._drop_scanned_changes(
                keyless, {"commit_lsn": "90", "schema_id": "s"}, {}, transactions
            )

    def test_an_index_scans_snapshot_ends_on_an_offset_that_names_its_scan(self):
        # An index-ordered scan's manifest says which changes the stream must drop, and it
        # stays under the scope the pages were staged under. The offset the snapshot ends
        # on names that scope, so that a flow whose own scope changes before the stream's
        # first read (a table.migration relocation) still finds the manifest, and the
        # cleanup of earlier scopes keeps it.
        connector = self.connector()
        table = connector._table("app.orders", {})
        scope, schema = (
            "11111111-2222-3333-4444-555555555555_@_66666666-7777-8888-9999-000000000000",
            "5" * 32,
        )
        reads = []

        def manifest(*args):
            reads.append(args[1:])
            return {"index_scan": {"keys": ["id"]}}

        connector._read_snapshot_stage_manifest = manifest
        end = connector._naming_scan({}, table, scope, schema)
        self.assertEqual(end, {"scan_scope": scope, "scan_schema": schema})
        self.assertEqual(reads, [(scope, schema)])
        # A manifest in hand is not read again, and a snapshot that was no such scan, or
        # that followed no changes, names nothing.
        self.assertEqual(connector._naming_scan({}, table, scope, schema, {}), {})
        self.assertEqual(
            connector._naming_scan({}, table, scope, schema, {"index_scan": False}), {}
        )
        self.assertEqual(len(reads), 1)

    def test_a_process_keeps_one_staging_credential_provider_an_update(self):
        # A drain worker makes a reader a table and a shard daemon one a burst. Each
        # reader minting its own token left a day-long token behind every time: they
        # share one provider now, by host, pipeline, update and lifetime.
        options = {"lakebase.workspace.host": "https://ws", "lakebase.workspace.token": "t"}
        first = self.connector(FakeBridge(), **options)
        second = self.connector(FakeBridge(), **options)
        provider = first._build_staging_credential_provider(required=True)
        self.assertIs(second._build_staging_credential_provider(required=True), provider)
        other = self.connector(FakeBridge(), registration_scope="another-update", **options)
        self.assertIsNot(other._build_staging_credential_provider(required=True), provider)
        # Never shipped to a worker: a provider holds a token and a lock.
        self.assertEqual(pickle.loads(pickle.dumps(informix_module._STAGING_PROVIDERS)), {})

    def test_the_staging_sweep_claim_asks_on_a_connection_of_its_own(self):
        # The provider asks at its first mint, from whichever thread mints first (a drain
        # worker's, an uploader's), through the reader that last took it up: that reader's
        # own connection may be in use on its thread, and psycopg's can't be shared.
        options = {"lakebase.workspace.host": "https://ws", "lakebase.workspace.token": "t"}
        scope = "94368468-bc2d-4797-868d-0cb9e19a5610_@_33333333-3333-4333-8333-333333333333"
        connector = self.connector(FakeBridge(), **options)
        connector.set_registration_scope(scope)
        provider = connector._build_staging_credential_provider(required=True)
        opened = []

        class Connection:
            closed = False

            def close(self):
                self.closed = True

        class State:
            def connect(self):
                opened.append(Connection())
                return opened[-1]

        connector._lakebase_connection = mock.Mock(side_effect=AssertionError("its own"))
        connector._lakebase_state = State()
        with mock.patch.object(informix_module, "claim_staging_sweep", return_value=False) as claim:
            self.assertFalse(provider._sweeps_earlier_updates())
        self.assertIs(claim.call_args.args[0], opened[0])
        self.assertTrue(opened[0].closed)
        # A reader with no state handle yet, as at a flow process's first stream read (it
        # mints before anything opens one), asks on a handle made for the claim, not kept
        # on the reader: taken as "sweep", every flow process of the update swept.
        connector._lakebase_state = None
        own = State()
        with (
            mock.patch.object(connector, "_new_lakebase_state", return_value=own) as made,
            mock.patch.object(informix_module, "claim_staging_sweep", return_value=False) as claim,
        ):
            self.assertFalse(provider._sweeps_earlier_updates())
        made.assert_called_once()
        self.assertIs(claim.call_args.args[0], opened[-1])
        self.assertTrue(opened[-1].closed)
        self.assertIsNone(connector._lakebase_state)

    def test_stale_index_scan_progress_is_swept_with_the_staging(self):
        # A finished scan's progress goes when its stream commits; that of a dropped
        # table, a deleted pipeline, or a stream outside a pipeline stayed for good. A
        # record still young enough to resume from is kept.
        root = os.path.join(self._shared_state.name, "conn", "tbl", "snapshot-scan")
        old, young = time.time() - 9 * 86400, time.time() - 3600
        paths = {}
        for name, at in (("old", old), ("young", young)):
            directory = os.path.join(root, f"{name}-scope", "schema", "100")
            os.makedirs(directory)
            head = os.path.join(directory, "head.json")
            pointer = os.path.join(root, f"{name}-pipeline.json")
            for path in (head, pointer):
                with open(path, "w") as handle:
                    handle.write("{}")
                os.utime(path, (at, at))
            os.utime(directory, (at, at))
            paths[name] = (directory, pointer)
        InformixLakeflowConnect._sweep_connection_staging(
            os.path.join(self._shared_state.name, "conn"), 7 * 86400
        )
        self.assertFalse(os.path.exists(paths["old"][0]))
        self.assertFalse(os.path.exists(paths["old"][1]))
        self.assertTrue(os.path.exists(paths["young"][0]))
        self.assertTrue(os.path.exists(paths["young"][1]))

    def test_a_progress_write_that_fails_leaves_nothing_behind(self):
        # A record is written to a candidate and renamed: one whose write or rename failed
        # (a dropped mount) stayed, under a name no sweep took.
        root = os.path.join(self._shared_state.name, "conn", "tbl", "snapshot-scan")
        os.makedirs(root)
        pointer = os.path.join(root, "pipeline.json")
        with self.assertRaises(TypeError):
            InformixLakeflowConnect._write_progress_file(pointer, {"bad": object()})
        self.assertEqual(os.listdir(root), [])
        # What a write that died before its rename left of a record goes with the stale
        # records; a young one, perhaps still being written, stays.
        old, young = time.time() - 9 * 86400, time.time() - 60
        stale = os.path.join(root, "old-pipeline.json.0123456789abcdef")
        fresh = os.path.join(root, "new-pipeline.json.fedcba9876543210")
        other = os.path.join(root, "notes.json.txt")
        for path, at in ((stale, old), (fresh, young), (other, old)):
            with open(path, "w") as handle:
                handle.write("{")
            os.utime(path, (at, at))
        InformixLakeflowConnect._sweep_connection_staging(
            os.path.join(self._shared_state.name, "conn"), 7 * 86400
        )
        self.assertEqual(
            sorted(os.listdir(root)),
            sorted(["new-pipeline.json.fedcba9876543210", "notes.json.txt"]),
        )

    def test_a_staged_page_is_served_without_the_rows_an_index_scan_read_again(self):
        connector = self.connector()
        table = dataclasses.replace(
            connector._table("app.orders", {}), primary_keys=("value",), key_only_from_option=True
        )
        scope, schema_id = connector._pipeline_scope(), "schema-moved"
        rows = [{"id": 1, "value": "a"}, {"id": 2, "value": "b"}]
        again = [{"id": 9, "value": "a"}]
        connector._publish_snapshot_stage_page(table, scope, schema_id, 100, 0, rows, None)
        connector._publish_snapshot_stage_page(table, scope, schema_id, 100, 1, again, None)
        manifest = {
            "page_count": 2,
            "snapshot_lsn": "100",
            "index_scan": {
                "moved": {
                    "keys": ["value"],
                    "rows": {'["a"]': [100, 110]},
                    "pages": {"0": ['["a"]']},
                    "page": 1,
                }
            },
        }
        served, _end = connector._staged_snapshot_result(table, scope, schema_id, manifest, 0)
        self.assertEqual(list(served), rows[1:])
        # The partitioned reader's executors read pages by descriptor, with no manifest:
        # the descriptor of every page but that one names the rows.
        page = {
            "kind": "page",
            "native_identity": table.native_identity,
            "exposed_name": table.exposed_name,
            "pipeline_scope": scope,
            "schema_id": schema_id,
            "snapshot_lsn": 100,
            "page_index": 0,
        }
        left_out = informix_module._moved_rows_of_page(manifest["index_scan"]["moved"], 0)
        self.assertEqual(left_out, {"keys": ["value"], "rows": ['["a"]']})
        self.assertIsNone(informix_module._moved_rows_of_page(manifest["index_scan"]["moved"], 1))
        self.assertEqual(
            list(connector._read_partition_rows({**page, "moved": left_out}, {})), rows[1:]
        )
        self.assertEqual(list(connector._read_partition_rows({**page, "page_index": 1}, {})), again)
        # Serving the next page removes the one before it.
        served, _end = connector._staged_snapshot_result(table, scope, schema_id, manifest, 1)
        self.assertEqual(list(served), again)

    def test_a_merged_table_paged_by_an_index_follows_no_changes(self):
        # The merge takes out what the snapshot and the stream both hold, so the scan only
        # pages by the index: it reads no changes and records nothing for the stream. On
        # the append path the same table is read as a keyless one is.
        table = self.connector(FakeBridge())._apply_primary_key_override(
            Table.parse(_table(primary_keys=()), "demo"), {"primary.keys": "*"}
        )
        source = _IndexScanSource(random_module.Random(8))
        polls = []
        real = source.read_changes
        source.read_changes = lambda *args, **kwargs: polls.append(1) or real(*args, **kwargs)
        _boundary, staged, scan, connector, _scanned = self._index_scan(source, 5, table=table)
        self.assertEqual(polls, [])
        self.assertFalse(scan.get("index_scan"))
        self.assertGreater(len(staged), 0)
        transactions = informix_module._transaction_batch(source.history(0))[0]
        connector._read_snapshot_stage_manifest = lambda *_: scan
        connector._offset_scopes = lambda checkpoint: ("scope", "scope")
        self.assertEqual(
            connector._drop_scanned_changes(
                table, {"commit_lsn": "0", "schema_id": "s"}, {}, transactions
            ),
            transactions,
        )

        source = _IndexScanSource(random_module.Random(8))
        with mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0):
            _boundary, _staged, scan, _connector, _scanned = self._index_scan(
                source, 5, table=table, options={"append.only.ingestion": "true"}
            )
        self.assertIn("pages", scan["index_scan"])

    def test_a_foreign_incremental_bound_is_recaptured_in_the_copys_own_expressions(self):
        # With snapshot.incremental.datetime.as.string turned off mid-copy the bound was left
        # stale, and paging went on in the checkpoint's expressions against it.
        connector = self.connector(FakeBridge())
        table = connector._table("app.orders", {})
        start = _incremental_reader_offset()
        start["incremental"] = {
            **start["incremental"],
            "chunk_exprs": {"id": "CAST(id AS CHAR(19))"},
            "scope": hashlib.sha256(b"earlier update").hexdigest()[:32],
        }
        seen = []
        with (
            mock.patch.object(connector, "_incremental_bound_is_foreign", return_value=True),
            mock.patch.object(
                connector, "_incremental_datetime_chunk_exprs", return_value=({}, False)
            ),
            mock.patch.object(
                connector,
                "_rebound_incremental_block",
                side_effect=lambda t, block, exprs: seen.append(exprs) or {**block, "done": True},
            ),
            mock.patch.object(
                connector,
                "_read_stream",
                return_value=(iter(()), {"schema_fingerprint": _schema_fingerprint(table)}),
            ),
            mock.patch.object(connector, "_refresh_table_schema", return_value=table),
        ):
            connector._read_incremental(table, start, {})
        self.assertEqual(seen, [{"id": "CAST(id AS CHAR(19))"}])

    def test_snapshot_page_composite_key_carries_first_rows_directive(self):
        # tw305's shape: a two-column key paged by the OR-form keyset. The
        # FIRST_ROWS directive must ride on it so Informix streams the page from
        # the (hpolicy, clm_no) index in order rather than sorting the table.
        class SnapshotTransport:
            def __init__(self):
                self.sql = None
                self.parameters = None

            def execute(self, sql, parameters=(), max_result_bytes=None):
                del max_result_bytes
                self.sql = sql
                self.parameters = parameters
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = SnapshotTransport()

        # Numeric bound values keep the keyset shape without triggering the
        # DATETIME-key describe probe (orthogonal to the directive under test).
        bridge.snapshot_page(
            "demo.app.tw305",
            ["hpolicy", "clm_no"],
            ["hpolicy", "clm_no"],
            [100, 34],
            500,
        )

        # The redundant leading-column seek bound (hpolicy >= ?) precedes the
        # OR-form so the optimizer can seek to the cursor instead of scanning from
        # the index head; its bind leads the OR-form binds.
        self.assertEqual(
            bridge.transport.sql,
            "SELECT {+FIRST_ROWS(500)} FIRST 500 hpolicy,clm_no FROM demo:app.tw305 "
            "WHERE hpolicy >= ? AND ((hpolicy > ?) OR (hpolicy = ? AND clm_no > ?)) "
            "ORDER BY hpolicy,clm_no",
        )
        self.assertEqual(bridge.transport.parameters, (100, 100, 100, 34))

    def test_snapshot_page_seek_bound_flips_for_descending_leading_column(self):
        # A DESC leading column must seek with "<=" (next-in-scan-order is smaller),
        # matching its index-direction iteration -- not ">=", which would drop the
        # rest of the descending scan.
        class SnapshotTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                del max_result_bytes
                self.sql = sql
                self.parameters = parameters
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = SnapshotTransport()
        # Both key columns NOT NULL: no DATETIME column, nothing nullable.
        bridge._paging_column_cache = {("app", "tw305"): ({}, frozenset())}

        bridge.snapshot_page(
            "demo.app.tw305",
            ["hpolicy", "clm_no"],
            ["hpolicy", "clm_no"],
            [100, 34],
            500,
            key_descending=[True, False],
        )

        self.assertEqual(
            bridge.transport.sql,
            "SELECT {+FIRST_ROWS(500)} FIRST 500 hpolicy,clm_no FROM demo:app.tw305 "
            "WHERE hpolicy <= ? AND ((hpolicy < ?) OR (hpolicy = ? AND clm_no > ?)) "
            "ORDER BY hpolicy DESC,clm_no",
        )
        self.assertEqual(bridge.transport.parameters, (100, 100, 100, 34))

    def test_snapshot_page_refuses_to_page_past_a_null_key_value(self):
        # A NULL cursor value (allow.nullable.index, primary.keys) went into "id > ?" and
        # failed inside the SQL binder with a TypeError ("= NULL" matches no row anyway).
        # Paging by key can't go past it: the error says what to set instead.
        class SnapshotTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                raise AssertionError("no query is sent")

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = SnapshotTransport()

        with self.assertRaisesRegex(InformixError, "key column id.*snapshot.scan: cursor"):
            bridge.snapshot_page("demo.app.orders", ["id"], ["id"], [None], 20)

    def test_snapshot_page_seek_bound_omitted_for_chunked_leading_key(self):
        # An order-preserving cast (chunk_exprs) leading key gets no seek bound:
        # no index serves the cast, so the bound would neither seek nor stay
        # provably redundant. (A numeric cursor here keeps the DATETIME describe
        # probe out of the way; the guard is chunk_exprs membership, not value type.)
        class SnapshotTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                del max_result_bytes
                self.sql = sql
                self.parameters = parameters
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = SnapshotTransport()

        bridge.snapshot_page(
            "demo.app.events",
            ["ts"],
            ["ts"],
            [12345],
            20,
            chunk_exprs={"ts": "TO_CHAR(ts)"},
        )

        self.assertNotIn(">=", bridge.transport.sql)
        self.assertNotIn("<=", bridge.transport.sql)
        self.assertEqual(
            bridge.transport.sql,
            "SELECT {+FIRST_ROWS(20)} FIRST 20 ts,TO_CHAR(ts) AS __chunk_ts FROM demo:app.events "
            "WHERE ((TO_CHAR(ts) > ?)) ORDER BY TO_CHAR(ts)",
        )
        self.assertEqual(bridge.transport.parameters, (12345,))

    def test_snapshot_page_chunked_key_ignores_direction(self):
        # A chunked (DATETIME) key has no direction-aware index to match, so even
        # with key_descending set the page keeps the default ascending order.
        class SnapshotTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                del parameters, max_result_bytes
                self.sql = sql
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = SnapshotTransport()

        bridge.snapshot_page(
            "demo.app.events",
            ["ts"],
            ["ts"],
            None,
            2,
            chunk_exprs={"ts": "TO_CHAR(ts)"},
            key_descending=[True],
        )

        self.assertTrue(bridge.transport.sql.rstrip().endswith("ORDER BY TO_CHAR(ts)"))

    def test_staged_page_serves_typed_rows_in_order(self):
        # The serve path decodes a staged page's typed values row-by-row in place
        # (so the encoded and decoded copies never both exist in full -- the memory
        # fix for wide pages). That must preserve row order and decode typed values
        # exactly, identical to a whole-list decode.
        connector = self.connector()
        table = connector._table("app.orders", {})
        scope = connector._pipeline_scope()
        schema_id = "schema-typed-serve"
        snapshot_lsn = 100
        rows = [
            {"id": 1, "value": Decimal("1.50"), "when": date(2026, 1, 1)},
            {"id": 2, "value": Decimal("2.50"), "when": date(2026, 1, 2)},
            {"id": 3, "value": Decimal("3.50"), "when": date(2026, 1, 3)},
        ]
        connector._publish_snapshot_stage_page(table, scope, schema_id, snapshot_lsn, 0, rows, None)

        manifest = {"page_count": 1, "snapshot_lsn": str(snapshot_lsn)}
        served, end = connector._staged_snapshot_result(table, scope, schema_id, manifest, 0)

        self.assertEqual(list(served), rows)  # order + Decimal/date preserved
        self.assertEqual(end["phase"], "stream")

    def test_a_staged_page_whose_size_cannot_be_read_closes_its_file(self):
        # The size was read before the descriptor had a file object to close it: an fstat
        # failing on a flapping mount left the descriptor open, one each read of the page.
        connector = self.connector()
        table = connector._table("app.orders", {})
        scope = connector._pipeline_scope()
        rows = [{"id": 1, "value": "a"}]
        connector._publish_snapshot_stage_page(table, scope, "schema-fstat", 100, 0, rows, None)
        opened = []
        open_state_file, fstat = informix_module._open_state_file, os.fstat

        def recording_open(*args, **kwargs):
            opened.append(open_state_file(*args, **kwargs))
            return opened[-1]

        def failing_fstat(descriptor, *args, **kwargs):
            if descriptor in opened:
                raise OSError(errno.EIO, "Input/output error")
            return fstat(descriptor, *args, **kwargs)

        with (
            mock.patch.object(informix_module, "_open_state_file", recording_open),
            mock.patch.object(informix_module.os, "fstat", failing_fstat),
            self.assertRaises(InformixError),
        ):
            connector._read_staged_page_payload_for(
                table.native_identity, table.exposed_name, scope, "schema-fstat", 100, 0
            )

        self.assertEqual(len(opened), 1)
        with self.assertRaises(OSError) as closed:
            os.fstat(opened[0])
        self.assertEqual(closed.exception.errno, errno.EBADF)

    def test_a_copy_chunk_staged_again_after_a_rest_refusal_takes_the_pages_place(self):
        # A copy chunk's page stands in for one a read staged for a batch never logged. Over
        # REST it is overwritten in place; refused there (401), the mount writes it, and
        # renamed onto the old page it conflicted (218), on every retry of the chunk.
        connector = self.connector()
        table = connector._table("app.orders", {})
        scope = connector._pipeline_scope()
        old, new = [{"id": 1, "value": "a"}], [{"id": 1, "value": "a"}, {"id": 2, "value": "b"}]
        connector._publish_snapshot_stage_page(table, scope, "schema-copy", 100, 0, old, None)
        refused = mock.Mock()
        refused.put.side_effect = informix_module.WorkspaceHttpError("unauthorized", 401)
        with (
            mock.patch.object(connector, "_staging_transport", return_value=refused),
            mock.patch.object(connector, "_staging_fell_back", return_value=True),
        ):
            with self.assertRaisesRegex(InformixError, "Conflicting immutable snapshot page"):
                connector._publish_snapshot_stage_page(
                    table, scope, "schema-copy", 100, 0, new, None
                )
            connector._publish_snapshot_stage_page(
                table, scope, "schema-copy", 100, 0, new, None, overwrite=True
            )

        record = connector._read_snapshot_stage_page_record(table, scope, "schema-copy", 100, 0)
        self.assertEqual(record["row_count"], 2)

    def test_a_copy_chunk_page_that_cannot_be_removed_fails_as_the_volume_did(self):
        # The page a copy chunk replaces was removed best-effort: a removal the mount refused
        # left the old page, the rename met it, and the chunk failed as a conflicting page
        # (218), which nothing retries, where the mount's error is retried.
        connector = self.connector()
        table = connector._table("app.orders", {})
        scope = connector._pipeline_scope()
        old, new = [{"id": 1, "value": "a"}], [{"id": 1, "value": "a"}, {"id": 2, "value": "b"}]
        connector._publish_snapshot_stage_page(table, scope, "schema-gone", 100, 0, old, None)
        refused = OSError(errno.EIO, "Input/output error")
        with (
            mock.patch.object(connector, "_staging_transport", return_value=None),
            mock.patch.object(
                informix_module.PurePythonInformixBridge,
                "_remove_connection_slot_tree",
                side_effect=refused,
            ),
            self.assertRaises(OSError) as raised,
        ):
            connector._publish_snapshot_stage_page(
                table, scope, "schema-gone", 100, 0, new, None, overwrite=True
            )
        self.assertIs(raised.exception, refused)

    def test_the_sweep_keeps_the_pointer_of_a_scan_still_recording(self):
        # A scan's pointer is written once, as it begins: past the retention, the sweep took
        # it by its age while the scan's progress went on being recorded, and the scan's next
        # restart began again at the first row.
        root = tempfile.mkdtemp(dir=self._shared_state.name)
        # Names as the connector writes them: a pipeline scope and a schema id.
        scopes = [f"{uuid.UUID(int=1)}_@_{uuid.UUID(int=update)}" for update in (2, 3)]
        directory = os.path.join(root, scopes[0], "a" * 32, "1234")
        os.makedirs(directory)
        pointers = {}
        for name, record in (
            ("live", {"scope": scopes[0], "schema_id": "a" * 32, "boundary": 1234}),
            ("gone", {"scope": scopes[1], "schema_id": "a" * 32, "boundary": 1234}),
        ):
            pointers[name] = os.path.join(root, f"{name}.json")
            with open(pointers[name], "w") as handle:
                json.dump(record, handle)
        old = time.time() - 40 * 86400
        for path in (*pointers.values(), os.path.join(directory, "head.json")):
            if not os.path.exists(path):
                with open(path, "w") as handle:
                    handle.write("{}")
            os.utime(path, (old, old))
        with open(os.path.join(directory, "00000007.json"), "w") as handle:
            handle.write("{}")

        informix_module.InformixLakeflowConnect._sweep_stale_scan_progress(root, 30 * 86400)

        self.assertTrue(os.path.isdir(directory))
        self.assertTrue(os.path.exists(pointers["live"]))
        self.assertFalse(os.path.exists(pointers["gone"]))

    def test_a_staged_page_with_corrupt_compressed_data_names_the_page(self):
        # Deflate data that cannot be decoded raised zlib.error, which is not an OSError:
        # it left the read with no page or table named, as a bare decompression error.
        connector = self.connector()
        table = connector._table("app.orders", {})
        scope = connector._pipeline_scope()
        rows = [{"id": 1, "value": "a"}]
        connector._publish_snapshot_stage_page(table, scope, "schema-zlib", 100, 0, rows, None)
        page = os.path.join(
            connector._snapshot_stage_namespace_for(table.native_identity, scope, "schema-zlib"),
            "runs",
            "100",
            "page-00000000",
            "data.json.gz",
        )
        os.chmod(page, 0o644)
        with open(page, "wb") as handle:
            handle.write(gzip.compress(b"{}", mtime=0)[:10] + b"\xff" * 4 + b"\x00" * 8)
        with self.assertRaisesRegex(InformixError, "Cannot read staged snapshot page 0"):
            connector._read_staged_page_payload_for(
                table.native_identity, table.exposed_name, scope, "schema-zlib", 100, 0
            )

    def test_a_staged_pages_commit_time_is_read_from_its_first_row_alone(self):
        # The commit time of page 0 an earlier attempt staged is its first row's: the whole
        # page was parsed, written out again to check its digest, and every row decoded,
        # for that one value, up to 256 MiB of page on a worker with 1 GB.
        connector = self.connector()
        table = connector._table("app.orders", {})
        scope = connector._pipeline_scope()
        when = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
        rows = [{"id": i, "value": "v", informix_module.COMMIT_TIME: when} for i in range(3)]
        connector._publish_snapshot_stage_page(table, scope, "schema-time", 100, 0, rows, None)

        with mock.patch.object(
            connector, "_read_snapshot_stage_page_record", side_effect=AssertionError("whole")
        ):
            found = connector._staged_page_commit_time(table, scope, "schema-time", 100)

        self.assertEqual(found, int(when.timestamp()))

    def test_staged_page_rejects_a_row_count_mismatch(self):
        # The pre-decode row_count guard still fires after the in-place refactor.
        connector = self.connector()
        table = connector._table("app.orders", {})
        scope = connector._pipeline_scope()
        schema_id = "schema-typed-serve"
        snapshot_lsn = 100
        rows = [{"id": 1, "value": "a"}, {"id": 2, "value": "b"}]
        connector._publish_snapshot_stage_page(table, scope, schema_id, snapshot_lsn, 0, rows, None)

        # A manifest is not consulted for row_count, but the page record's own
        # row_count/len(rows) agreement is validated inside the page reader; corrupt
        # the staged file to prove the serve path still refuses a bad page.
        page_path = os.path.join(
            connector._snapshot_stage_namespace(table, scope, schema_id),
            "runs",
            str(snapshot_lsn),
            "page-00000000",
            "data.json.gz",
        )
        full = os.path.join(connector._snapshot_staging_location, page_path)
        with gzip.open(full, "rb") as handle:
            record = json.loads(handle.read())
        record["rows"] = record["rows"][:1]  # drop a row without fixing row_count/sha256
        with gzip.open(full, "wb") as handle:
            handle.write(json.dumps(record).encode("utf-8"))

        manifest = {"page_count": 1, "snapshot_lsn": str(snapshot_lsn)}
        with self.assertRaisesRegex(informix_module.InformixError, "Invalid staged snapshot page"):
            connector._staged_snapshot_result(table, scope, schema_id, manifest, 0)

    def test_staged_page_streams_values_that_look_like_json_structure(self):
        # The streaming serve locates the rows array and the top-level sha256 field
        # *structurally* (string-aware), so column values full of JSON structural
        # characters -- brackets, quotes, commas, escapes, even a fake
        # "sha256":"..." and "rows":[ -- must neither confuse the scan nor the
        # integrity check, and must round-trip byte-for-byte.
        connector = self.connector()
        table = connector._table("app.orders", {})
        scope = connector._pipeline_scope()
        schema_id = "schema-adversarial"
        snapshot_lsn = 100
        rows = [
            {"id": 1, "value": "brackets ] [ } { comma , colon :"},
            {"id": 2, "value": 'quote " backslash \\ escaped \\" end'},
            {"id": 3, "value": '"sha256":"deadbeef","rows":[nope],"version":9'},
            {"id": 4, "value": "unicode ☃ and tab \t and newline \n"},
        ]
        connector._publish_snapshot_stage_page(table, scope, schema_id, snapshot_lsn, 0, rows, None)

        manifest = {"page_count": 1, "snapshot_lsn": str(snapshot_lsn)}
        served, _ = connector._staged_snapshot_result(table, scope, schema_id, manifest, 0)
        self.assertEqual(list(served), rows)

    def test_staged_page_streaming_detects_a_tampered_row_value(self):
        # Flipping a byte inside a row value changes the canonical body, so the
        # streamed integrity check must reject it even though row_count is intact.
        connector = self.connector()
        table = connector._table("app.orders", {})
        scope = connector._pipeline_scope()
        schema_id = "schema-tamper"
        snapshot_lsn = 100
        rows = [{"id": 1, "value": "alpha"}, {"id": 2, "value": "bravo"}]
        connector._publish_snapshot_stage_page(table, scope, schema_id, snapshot_lsn, 0, rows, None)

        page_path = os.path.join(
            connector._snapshot_stage_namespace(table, scope, schema_id),
            "runs",
            str(snapshot_lsn),
            "page-00000000",
            "data.json.gz",
        )
        full = os.path.join(connector._snapshot_staging_location, page_path)
        with gzip.open(full, "rb") as handle:
            text = handle.read().decode("ascii")
        tampered = text.replace("alpha", "alpXa")  # same length, sha256 not updated
        self.assertNotEqual(tampered, text)
        with gzip.open(full, "wb") as handle:
            handle.write(tampered.encode("ascii"))

        # Integrity is verified eagerly, before any row is yielded, so the serve
        # call itself refuses the tampered page.
        manifest = {"page_count": 1, "snapshot_lsn": str(snapshot_lsn)}
        with self.assertRaisesRegex(informix_module.InformixError, "Invalid staged snapshot page"):
            connector._staged_snapshot_result(table, scope, schema_id, manifest, 0)

    def test_staged_page_serves_rows_whose_columns_shadow_trailing_header_keys(self):
        # The serve path locates trailing header fields (upper_pk, sha256, version,
        # ...) from the tail with rfind, so a *row column* named exactly like one of
        # them must not be mistaken for the header field: the header field is always
        # the last occurrence (row columns live inside the earlier rows array). Stage
        # rows that shadow every trailing key and confirm they round-trip and the
        # resume cursor is the real header upper_pk (the last row's id), not a column.
        connector = self.connector()
        table = connector._table("app.orders", {})
        scope = connector._pipeline_scope()
        schema_id = "schema-shadow"
        snapshot_lsn = 100
        rows = [
            {
                "id": 1,
                "sha256": "not-a-digest",
                "upper_pk": [999],
                "version": 42,
                "table": "decoy",
                "snapshot_lsn": "0",
            },
            {
                "id": 2,
                "sha256": "still-not",
                "upper_pk": [888],
                "version": 7,
                "table": "decoy2",
                "snapshot_lsn": "0",
            },
        ]
        connector._publish_snapshot_stage_page(table, scope, schema_id, snapshot_lsn, 0, rows, None)

        # Two pages so the served page is non-final and carries a resume cursor.
        manifest = {"page_count": 2, "snapshot_lsn": str(snapshot_lsn)}
        served, end = connector._staged_snapshot_result(table, scope, schema_id, manifest, 0)
        self.assertEqual(list(served), rows)  # shadowing columns round-trip untouched
        # upper_pk is the real header field (last row's primary key), not row content.
        self.assertEqual(end["snapshot"]["last_pk"], [2])
        self.assertEqual(end["snapshot"]["page_index"], 1)

    def test_consumed_snapshot_pages_are_cleaned_incrementally_off_the_serve_path(self):
        # Cleanup deletes only the pages advanced past since the last call (tracked by
        # a per-stream high-water mark), on a background pool -- never the old
        # O(page_index) rescan of every earlier page each microbatch. Verify the
        # observable outcome: the right pages are gone, the current page is kept, and
        # a second advance touches only the newly-consumed pages.
        connector = self.connector()
        table = connector._table("app.orders", {})
        scope = connector._pipeline_scope()
        schema_id = "cleanup"
        snapshot_lsn = 100
        for i in range(6):
            connector._publish_snapshot_stage_page(
                table, scope, schema_id, snapshot_lsn, i, [{"id": i}], None
            )
        run = os.path.join(
            connector._snapshot_stage_namespace(table, scope, schema_id), "runs", str(snapshot_lsn)
        )

        def page_dir(i):
            return os.path.join(run, f"page-{i:08d}")

        # Advancing to page 3 deletes 0,1,2 (async); 3,4,5 remain.
        connector._cleanup_consumed_snapshot_stage_pages(table, scope, schema_id, snapshot_lsn, 3)
        self._flush_snapshot_cleanup(connector)
        self.assertFalse(any(os.path.isdir(page_dir(i)) for i in (0, 1, 2)))
        self.assertTrue(all(os.path.isdir(page_dir(i)) for i in (3, 4, 5)))
        self.assertEqual(connector._snapshot_cleanup_watermark[(scope, schema_id, snapshot_lsn)], 3)

        # Advancing to page 5 deletes only 3,4; page 5 (the current page) is kept.
        connector._cleanup_consumed_snapshot_stage_pages(table, scope, schema_id, snapshot_lsn, 5)
        self._flush_snapshot_cleanup(connector)
        self.assertFalse(any(os.path.isdir(page_dir(i)) for i in range(5)))
        self.assertTrue(os.path.isdir(page_dir(5)))

    def test_cleanup_schedules_each_consumed_page_exactly_once(self):
        # The high-water mark makes cleanup incremental: re-serving the same page is a
        # no-op, and advancing schedules only the delta -- each page exactly once, the
        # current page never. This is what kills the old O(page_index)-per-microbatch
        # (O(N^2)-per-snapshot) FUSE rescan.
        connector = self.connector()
        table = connector._table("app.orders", {})
        scope = connector._pipeline_scope()
        schema_id = "cleanup2"
        snapshot_lsn = 200
        run = os.path.join(
            connector._snapshot_stage_namespace(table, scope, schema_id), "runs", str(snapshot_lsn)
        )
        recorded, lock = [], threading.Lock()

        def record(path):
            with lock:
                recorded.append(path)

        with mock.patch.object(
            informix_module.InformixLakeflowConnect,
            "_delete_snapshot_page",
            staticmethod(record),
        ):
            connector._cleanup_consumed_snapshot_stage_pages(
                table, scope, schema_id, snapshot_lsn, 3
            )
            self._flush_snapshot_cleanup(connector)
            connector._cleanup_consumed_snapshot_stage_pages(
                table, scope, schema_id, snapshot_lsn, 3
            )
            connector._cleanup_consumed_snapshot_stage_pages(
                table, scope, schema_id, snapshot_lsn, 5
            )
            self._flush_snapshot_cleanup(connector)

        expected = [os.path.join(run, f"page-{i:08d}") for i in range(5)]
        self.assertEqual(sorted(recorded), sorted(expected))
        self.assertEqual(len(recorded), 5)  # pages 0..4 once each; page 5 (current) never

    def test_partitioned_snapshot_offset_last_pk_matches_the_boundary_page(self):
        # A non-terminal fan-out offset carries the boundary page's upper_pk as
        # last_pk -- the same resume cursor the serial serve records at that
        # page_index. Validates the boundary-page-header read in latest_offset.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 6)]
        connector = self._partitioned_connector(
            bridge,
            **{"snapshot.page.size": "1", "stream.partitioned.snapshot.pages.per.batch": "2"},
        )

        # Bootstrap page 0 (embedded), then take one fan-out step from page 1.
        first = connector.latest_offset("app.orders", {}, {})
        second = connector.latest_offset("app.orders", {}, first)

        self.assertEqual(second["phase"], "snapshot")
        end_page = second["snapshot"]["page_index"]
        table = connector._table("app.orders", {})
        scope = connector._pipeline_scope(second)
        header, _ = connector._stream_staged_page(
            table, scope, str(second["schema_id"]), int(second["snapshot_lsn"]), end_page - 1
        )
        self.assertEqual(second["snapshot"]["last_pk"], header.get("upper_pk"))

    def test_partitioned_bootstrap_over_an_older_manifest_reads_only_the_boundary(self):
        # A manifest an earlier connector version published has no first_upper_pk: the
        # driver reads page 0's header for the boundary cursor, but still decodes no rows,
        # and the page is served from an executor.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 4)]
        connector = self._partitioned_connector(
            bridge, registration_scope="shared", **{"snapshot.page.size": "2"}
        )
        publish = connector._publish_snapshot_stage_manifest

        with mock.patch.object(
            connector,
            "_publish_snapshot_stage_manifest",
            side_effect=lambda *args: publish(*args[:6]),
        ):
            end, partitions, driver_reads = self._bootstrap_end(connector)

        self.assertEqual(driver_reads, 1)
        self.assertEqual(connector._partition_embedded_rows, {})
        self.assertEqual([(p["kind"], p["page_index"]) for p in partitions], [("page", 0)])
        self.assertEqual(json.dumps(end), json.dumps(self._serial_bootstrap_end(bridge)))

    def test_a_drain_worker_returns_page_zero_unread(self):
        # A drain worker only needs the manifest its drain publishes, so the page-0 serve
        # that ends its drain reads nothing back; the rows are still there if iterated.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 4)]
        worker = self.connector(bridge, **{"snapshot.page.size": "2"})
        worker._defer_staged_rows = True
        table = worker._table("app.orders", {})

        with mock.patch.object(
            worker, "_read_staged_page_payload_for", wraps=worker._read_staged_page_payload_for
        ) as page_reads:
            rows, end = worker._read_snapshot(table, None, {})
            self.assertEqual(page_reads.call_count, 0)
            self.assertEqual([row["id"] for row in rows], [1, 2])

        self.assertEqual(end["snapshot"]["page_index"], 1)

    def test_a_spilled_truncate_pages_alike_under_any_capture_label(self):
        # A TRUNCATE's header carries the capture label where a change's carries the user, so
        # its user_id was the label: two shards listing the table at different places wrote
        # different pages for one run, and the second failed on the first's (218) before the
        # TRUNCATE could fail as unsupported (348).
        connector = self.connector(FakeBridge(), registration_scope="spill-truncate")
        table = connector._table("app.orders", {})
        capture = informix_module._capture_descriptor(table)

        def spilled(label):
            insert = {"op": "INSERT", "tx_id": 7, "lsn": 102, "row": {"id": 1}, "user_id": 1001}
            truncate = {"op": "TRUNCATE", "tx_id": 7, "lsn": 103, "user_id": label}
            changes = [
                {**insert, "table": table.identity, "label": label},
                {**truncate, "table": table.identity, "capture_label": label},
            ]
            pages = []
            with (
                mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2),
                mock.patch.object(
                    connector,
                    "_publish_snapshot_stage_page",
                    side_effect=lambda *args: pages.append(args[5]),
                ),
                mock.patch.object(connector, "_register_spill_run", return_value=False),
            ):
                writer = connector._cdc_spill([capture])
                writer.start(7, 101, changes)
                writer.finish(7, 110)
            return pages

        first, second = spilled(3), spilled(9)
        self.assertEqual(first, second)
        self.assertEqual(first[0][0]["user_id"], 1001)
        self.assertNotIn("user_id", first[0][1])

    def test_the_second_channel_keeps_a_spilled_page_the_first_wrote(self):
        # Both channels read the same transaction under the same capture and scope, so the
        # second to reach a page finds it written and neither encodes nor writes it again. A
        # table's run is named by its own capture, so a shard that captures other tables
        # too names the same pages.
        connector = self.connector(FakeBridge(), registration_scope="spill-once")
        table = connector._table("app.orders", {})
        capture = informix_module._capture_descriptor(table)
        other = {**capture, "identity": "demo:app.audit", "logical_identity": "demo.app.audit"}
        changes = [
            {"op": "INSERT", "tx_id": 7, "lsn": 102 + i, "table": table.identity, "row": {"id": i}}
            for i in range(5)
        ]

        def spill(captures):
            publish = mock.Mock(wraps=connector._publish_snapshot_stage_page)
            with (
                mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2),
                mock.patch.object(connector, "_publish_snapshot_stage_page", publish),
            ):
                writer = connector._cdc_spill(captures)
                writer.start(7, 101, changes)
                return writer.finish(7), publish.call_count

        first, written = spill([capture])
        second, rewritten = spill([other, capture])
        self.assertEqual((written, rewritten), (3, 0))
        self.assertEqual(second, first)

    def test_the_stale_stage_check_stops_at_the_first_recent_file(self):
        # An active run keeps its pages whatever the age of the others, so the sweep stops
        # at its first recent file rather than statting every page over the mount.
        with tempfile.TemporaryDirectory() as run:
            open(os.path.join(run, "fresh"), "wb").close()
            old = time.time() - 10_000
            for index in range(20):
                page = os.path.join(run, f"page-{index:08d}")
                os.makedirs(page)
                open(os.path.join(page, "data.json.gz"), "wb").close()
                os.utime(os.path.join(page, "data.json.gz"), (old, old))
            with mock.patch.object(os, "scandir", wraps=os.scandir) as scanned:
                InformixLakeflowConnect._remove_stale_stage_run(run, time.time() - 100)
            self.assertTrue(os.path.isdir(run))
            self.assertEqual(scanned.call_count, 1)
        # A run directory holds only page directories: those are told apart by the listing,
        # so an active run of many pages costs one stat, its first page's file.
        stats = []
        listing = os.scandir

        class Entry:
            def __init__(self, entry):
                self._entry = entry

            def __getattr__(self, name):
                return getattr(self._entry, name)

            def stat(self, **kwargs):
                stats.append(self._entry.name)
                return self._entry.stat(**kwargs)

        @contextlib.contextmanager
        def counted(path):
            with listing(path) as entries:
                yield (Entry(entry) for entry in entries)

        with tempfile.TemporaryDirectory() as run:
            for index in range(50):
                page = os.path.join(run, f"page-{index:08d}")
                os.makedirs(page)
                open(os.path.join(page, "data.json.gz"), "wb").close()
            with mock.patch.object(os, "scandir", side_effect=counted):
                InformixLakeflowConnect._remove_stale_stage_run(run, time.time() - 100)
            self.assertTrue(os.path.isdir(run))
            self.assertEqual(stats, ["data.json.gz"])
        with tempfile.TemporaryDirectory() as root:
            stale = os.path.join(root, "stale")
            os.makedirs(os.path.join(stale, "page-00000000"))
            page = os.path.join(stale, "page-00000000", "data.json.gz")
            open(page, "wb").close()
            os.utime(page, (time.time() - 10_000,) * 2)
            empty = os.path.join(root, "empty")
            os.makedirs(empty)
            InformixLakeflowConnect._remove_stale_stage_run(stale, time.time() - 100)
            InformixLakeflowConnect._remove_stale_stage_run(empty, time.time() - 100)
            self.assertFalse(os.path.exists(stale))
            # A run with no files is as old as its directory, which was just made.
            self.assertTrue(os.path.isdir(empty))

    def test_a_page_staged_into_a_run_the_sweep_judged_stale_is_kept(self):
        # An exact incremental copy stages every chunk into one long-lived run, empty
        # between its windows and as old as the copy: judged stale then and removed whole,
        # the run took the page staged into it meanwhile, and its replay failed (221).
        staging = importlib.import_module(
            "databricks.labs.community_connector.sources.informix.informix_staging"
        )
        judged = staging._created_since
        with tempfile.TemporaryDirectory() as root:
            run = os.path.join(root, "runs", "100")
            os.makedirs(run)
            old = time.time() - 10_000
            os.utime(run, (old, old))
            page = os.path.join(run, "page-00000001")
            calls = []

            def staged_meanwhile(path, cutoff):
                result = judged(path, cutoff)
                if not calls:  # the copy stages its next page once the run was judged
                    os.makedirs(page)
                    open(os.path.join(page, "data.json.gz"), "wb").close()
                calls.append(path)
                return result

            with mock.patch.object(staging, "_created_since", side_effect=staged_meanwhile):
                InformixLakeflowConnect._remove_stale_stage_run(run, time.time() - 100)
            self.assertTrue(os.path.isfile(os.path.join(page, "data.json.gz")))

    def test_a_replayed_copy_end_is_checked_before_its_chunking_reaches_sql(self):
        # The end offset Spark logged reaches a replayed first batch unchecked: its
        # chunk_exprs went into the key bound's query before the seed made from it was
        # checked, and an exact copy's end with no seed failed with a bare KeyError.
        bridge = FakeBridge()
        options = {"snapshot.mode": "incremental", "snapshot.page.size": "1"}
        _, end = self.connector(bridge).read_table("app.orders", {}, dict(options))
        self.assertIn("incremental", end)
        replay = self.connector(bridge, registration_scope="replay-check")
        table = replay._table("app.orders", options)
        injected = json.loads(json.dumps(end))
        injected["incremental"]["chunk_exprs"] = {"id": "id) OR (1=1"}
        unseeded = json.loads(json.dumps(end))
        unseeded["incremental"].update(exact=[end["pipeline_scope"], "a" * 32], seed=None)
        for logged, expected in ((injected, "chunk_exprs"), (unseeded, "no seed")):
            with self.subTest(expected=expected):
                with (
                    mock.patch.object(
                        bridge, "max_primary_key", side_effect=AssertionError("SQL was sent")
                    ),
                    self.assertRaisesRegex(ValueError, expected),
                ):
                    replay._begin_incremental(
                        table,
                        None,
                        {**options, "_informix.replay.initial.end": json.dumps(logged)},
                    )

    def test_a_stale_run_sweep_goes_on_past_a_page_another_sweep_took(self):
        # Two sweeps over one run: a page the other took between this one's listing and its
        # look at the page raised FileNotFoundError, which ended the whole run's sweep, and
        # the stale pages after it stayed.
        staging = importlib.import_module(
            "databricks.labs.community_connector.sources.informix.informix_staging"
        )
        listed = os.listdir
        with tempfile.TemporaryDirectory() as root:
            run = os.path.join(root, "runs", "100")
            old = time.time() - 10_000
            for index in range(3):
                page = os.path.join(run, f"page-{index:08d}")
                os.makedirs(page)
                open(os.path.join(page, "data.json.gz"), "wb").close()
                os.utime(os.path.join(page, "data.json.gz"), (old, old))
            open(os.path.join(run, "loose"), "wb").close()
            os.utime(os.path.join(run, "loose"), (old, old))

            def taken_meanwhile(path):
                names = listed(path)
                if path == run:
                    # Taken since the listing: a page directory, and a loose file.
                    return ["page-gone", "gone-file"] + sorted(names)
                return names

            judged = staging._created_since

            def judge(path, cutoff):
                if os.path.basename(path) == "gone-file":
                    raise NotADirectoryError(path)
                return judged(path, cutoff)

            with (
                mock.patch.object(os, "listdir", side_effect=taken_meanwhile),
                mock.patch.object(staging, "_created_since", side_effect=judge),
            ):
                InformixLakeflowConnect._remove_stale_stage_run(run, time.time() - 100)
            self.assertFalse(os.path.exists(run))

    def test_an_unpaired_before_image_on_a_spilled_page_fails_the_read(self):
        # In memory a transaction committed with an unpaired BEFORE_UPDATE fails (error 141);
        # served from its pages it fails the same way rather than dropping the image.
        connector = self.connector(FakeBridge(), registration_scope="spill-unpaired")
        table = connector._table("app.orders", {})
        changes = [
            {"op": op, "tx_id": 7, "lsn": lsn, "table": table.identity, "row": {"id": 1}}
            for op, lsn in (("INSERT", 102), ("BEFORE_UPDATE", 103))
        ]
        part, _, _ = self._spilled_run(connector, table, changes)
        tx = informix_module.CommittedTransaction(7, 101, 110, 110, (), None, (part,))
        rows = informix_module._SpilledRows(
            connector._stream_staged_page_for,
            [part],
            tx,
            table,
            {},
            deletes=False,
            tombstones=False,
            encoding="latin-1",
        )
        with self.assertRaisesRegex(InformixError, "unpaired BEFORE_UPDATE"):
            list(rows)

    def test_the_delete_channel_skips_the_pages_of_an_insert_only_spilled_transaction(self):
        # An insert-only transaction has nothing for the delete channel, so it reads none of
        # its pages; the upsert channel still serves every change, and both move past it.
        bridge = FakeBridge()
        connector = self.connector(bridge, registration_scope="spill-inserts")
        table = connector._table("app.orders", {})
        _, checkpoint = connector.read_table("app.orders", {}, {})
        changes = [
            {"op": "INSERT", "tx_id": 7, "lsn": 102 + i, "table": table.identity, "row": {"id": i}}
            for i in range(3)
        ]
        part, _, _ = self._spilled_run(connector, table, changes)
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 101},
            part,
            {"op": "COMMIT", "tx_id": 7, "lsn": 110},
        ]
        with mock.patch.object(
            connector, "_stream_staged_page_for", wraps=connector._stream_staged_page_for
        ) as pages:
            rows, end = connector.read_table_deletes("app.orders", checkpoint, {})
            self.assertEqual(list(rows), [])
            self.assertEqual(pages.call_count, 0)
            rows, upsert_end = connector.read_table("app.orders", checkpoint, {})
            self.assertEqual(len(list(rows)), 3)
        self.assertEqual(end["commit_lsn"], upsert_end["commit_lsn"])

    def test_the_upsert_channel_skips_the_pages_of_a_delete_only_spilled_transaction(self):
        # A keyed table's upsert channel shapes nothing from DELETEs, so a purge in one
        # transaction reads none of its pages there; the delete channel still serves every
        # delete, and both move past it.
        connector, checkpoint = self._delete_only_spill("spill-deletes", {})
        with mock.patch.object(
            connector, "_stream_staged_page_for", wraps=connector._stream_staged_page_for
        ) as pages:
            rows, upsert_end = connector.read_table("app.orders", checkpoint, {})
            self.assertEqual(list(rows), [])
            self.assertEqual(pages.call_count, 0)
            rows, end = connector.read_table_deletes("app.orders", checkpoint, {})
            self.assertEqual(sorted(row["id"] for row in rows), [0, 1, 2])
        self.assertEqual(end["commit_lsn"], upsert_end["commit_lsn"])

    def test_snapshot_pages_replay_exactly_after_source_changes(self):
        bridge = FakeBridge()
        connector = self.connector(
            bridge,
            registration_scope="durable-page-replay",
            **{"snapshot.page.size": "1"},
        )

        planned_rows, first_end = connector.read_table("app.orders", {}, {})
        self.assertEqual([row["value"] for row in planned_rows], ["a"])
        bridge.rows[0]["value"] = "changed-after-planning"
        bridge.rows.insert(0, {"id": 0, "value": "inserted-after-planning"})

        replayed_rows, replayed_end = connector.read_table("app.orders", {}, {})
        second_rows, stream_end = connector.read_table("app.orders", first_end, {})

        self.assertEqual([row["value"] for row in replayed_rows], ["a"])
        self.assertEqual(replayed_end, first_end)
        self.assertEqual([row["value"] for row in second_rows], ["b"])
        self.assertEqual(stream_end["phase"], "stream")

    def test_advanced_snapshot_start_deletes_only_consumed_pages(self):
        bridge = FakeBridge()
        connector = self.connector(
            bridge,
            registration_scope="consumed-page-cleanup",
            **{"snapshot.page.size": "1"},
        )

        _, first_end = connector.read_table("app.orders", {}, {})
        table = Table.parse(bridge.tables[0], "demo")
        stage = connector._snapshot_stage_namespace(
            table,
            connector._pipeline_scope(first_end),
            str(first_end["schema_id"]),
        )
        run = os.path.join(stage, "runs", str(first_end["snapshot_lsn"]))
        first_page = os.path.join(run, "page-00000000")
        current_page = os.path.join(run, "page-00000001")
        self.assertTrue(os.path.isdir(first_page))
        self.assertTrue(os.path.isdir(current_page))

        rows, stream_end = connector.read_table("app.orders", first_end, {})

        self.assertEqual([row["id"] for row in rows], [2])
        self.assertEqual(stream_end["phase"], "stream")
        # Consumed-page deletion is scheduled on a background pool during the read;
        # wait for it before asserting the page is gone.
        self._flush_snapshot_cleanup(connector)
        self.assertFalse(os.path.lexists(first_page))
        self.assertTrue(os.path.isdir(current_page))
        # The manifest is metadata, so it is a state record rather than a
        # directory beside the pages it describes.
        self.assertIsNotNone(
            connector._read_snapshot_stage_manifest(
                table,
                connector._pipeline_scope(first_end),
                str(first_end["schema_id"]),
            )
        )

        replayed, replayed_end = connector.read_table("app.orders", first_end, {})
        self.assertEqual([row["id"] for row in replayed], [2])
        self.assertEqual(replayed_end, stream_end)

    def test_snapshot_staging_retention_days_is_configurable(self):
        connector = self.connector(**{"snapshot.staging.retention.days": "7"})

        self.assertEqual(connector._snapshot_staging_retention_seconds, 7 * 86400)

    def test_snapshot_staging_retention_days_must_be_positive(self):
        with self.assertRaisesRegex(ValueError, "snapshot.staging.retention.days.*>= 1"):
            self.connector(**{"snapshot.staging.retention.days": "0"})
        # A word failed with int()'s own error before the check could name the option.
        with self.assertRaisesRegex(
            ValueError, "Option 'snapshot.staging.retention.days' must be a whole number"
        ):
            self.connector(**{"snapshot.staging.retention.days": "abc"})

    def test_retention_sweep_removes_stale_runs_and_keeps_fresh(self):
        # Build the staging layout by hand with one old run and one fresh run, then run
        # the background sweep worker directly and assert only the stale run is reclaimed.
        with tempfile.TemporaryDirectory() as root:
            runs = os.path.join(root, "scope", "schema", "runs")
            stale = os.path.join(runs, "1000")
            fresh = os.path.join(runs, "2000")
            for run in (stale, fresh):
                os.makedirs(run)
            open(os.path.join(stale, "page-00000000"), "wb").close()
            open(os.path.join(fresh, "page-00000000"), "wb").close()
            now = time.time()
            os.utime(os.path.join(stale, "page-00000000"), (now - 10_000, now - 10_000))
            os.utime(os.path.join(fresh, "page-00000000"), (now, now))

            InformixLakeflowConnect._sweep_stale_snapshot_stages(root, retention_seconds=100.0)

            self.assertFalse(os.path.exists(stale))
            self.assertTrue(os.path.isdir(fresh))

    def test_retention_sweeps_prune_the_directories_they_empty(self):
        # The sweeps took out runs, stages and scans and left the directories that held
        # them: one scope directory per update that ever staged, listed over the mount by
        # every later sweep, for good. An emptied directory that had not changed within the
        # window goes; one that had (an update may be staging there) stays, as does one
        # still holding something.
        now = time.time()
        old = now - 10_000

        def age(*paths):
            for path in sorted(paths, key=len, reverse=True):
                os.utime(path, (old, old))

        with tempfile.TemporaryDirectory() as root:
            pages = os.path.join(root, "snapshot-page-data")
            dead_run = os.path.join(pages, "dead", "schema", "runs", "1000")
            os.makedirs(dead_run)
            open(os.path.join(dead_run, "page-00000000"), "wb").close()
            emptied = os.path.join(pages, "emptied", "schema")
            os.makedirs(emptied)
            young = os.path.join(pages, "young")
            os.makedirs(young)
            live_run = os.path.join(pages, "live", "schema", "runs", "2000")
            os.makedirs(live_run)
            open(os.path.join(live_run, "page-00000000"), "wb").close()
            age(
                os.path.join(dead_run, "page-00000000"),
                dead_run,
                os.path.dirname(dead_run),
                os.path.dirname(os.path.dirname(dead_run)),
                os.path.join(pages, "dead"),
                emptied,
                os.path.dirname(emptied),
                os.path.join(pages, "live"),
            )
            scans = os.path.join(root, "snapshot-scan")
            dead_scan = os.path.join(scans, "scope", "schema", "900")
            os.makedirs(dead_scan)
            open(os.path.join(dead_scan, "head.json"), "w").close()
            day_ago = now - 2 * informix_module._SCAN_RESUME_SECONDS
            for path in (
                os.path.join(dead_scan, "head.json"),
                dead_scan,
                os.path.dirname(dead_scan),
                os.path.join(scans, "scope"),
            ):
                os.utime(path, (day_ago, day_ago))

            InformixLakeflowConnect._sweep_table_staging(root, retention_seconds=100.0)

            self.assertEqual(sorted(os.listdir(pages)), ["live", "young"])
            self.assertTrue(os.path.isdir(live_run))
            self.assertEqual(os.listdir(scans), [])

    def test_retention_sweep_tolerates_missing_root(self):
        # A table that never staged has no root; the sweep must be a quiet no-op.
        InformixLakeflowConnect._sweep_stale_snapshot_stages(
            os.path.join(self._shared_state.name, "never-staged"), retention_seconds=100.0
        )

    def test_maybe_sweep_submits_once_per_table(self):
        connector = self.connector()
        table = Table.parse(FakeBridge().tables[0], "demo")

        class _RecordingExecutor:
            def __init__(self):
                self.submitted = []

            def submit(self, fn, *args):
                self.submitted.append((fn, args))

        rec = _RecordingExecutor()
        with mock.patch.object(connector, "_snapshot_cleanup_executor", return_value=rec):
            connector._maybe_sweep_stale_snapshot_stages(table)
            connector._maybe_sweep_stale_snapshot_stages(table)  # one-shot: no second submit

        self.assertEqual(len(rec.submitted), 1)
        fn, args = rec.submitted[0]
        # The table's staging root: its staged runs and its scans' progress are swept.
        self.assertEqual(fn, connector._sweep_table_staging)
        root = args[0]
        self.assertTrue(root.startswith(connector._snapshot_staging_location))
        self.assertEqual(
            os.path.dirname(os.path.dirname(root)), connector._snapshot_staging_location.rstrip("/")
        )

    def test_maybe_sweep_is_a_noop_without_a_staging_location(self):
        connector = self.connector()
        connector._snapshot_staging_location = ""
        table = Table.parse(FakeBridge().tables[0], "demo")
        with mock.patch.object(connector, "_snapshot_cleanup_executor") as executor:
            connector._maybe_sweep_stale_snapshot_stages(table)
        executor.assert_not_called()

    def test_concurrent_first_uses_share_one_cleanup_pool(self):
        # A drain worker and the consumer schedule page deletions on one connector: two
        # first uses at once each made a pool, and the pool that lost the race was never
        # shut down.
        connector = self.connector()
        made = []
        barrier = threading.Barrier(4)

        class SlowPool:
            def __init__(self, **_):
                made.append(self)
                time.sleep(0.05)  # holds the race window open

            def shutdown(self, **_):
                pass

        def first_use(results):
            barrier.wait()
            results.append(connector._snapshot_cleanup_executor())

        results = []
        with mock.patch("concurrent.futures.ThreadPoolExecutor", SlowPool):
            threads = [threading.Thread(target=first_use, args=(results,)) for _ in range(4)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
        self.assertEqual(len(made), 1)
        self.assertEqual(len(results), 4)
        self.assertTrue(all(pool is made[0] for pool in results))

    def test_snapshot_staging_location_can_be_configured_separately(self):
        with tempfile.TemporaryDirectory() as staging:
            connector = self.connector(
                registration_scope="separate-snapshot-staging",
                **{"snapshot.staging.location": staging},
            )
            rows, _ = connector.read_table("app.orders", {}, {})

            self.assertEqual(len(list(rows)), 2)
            self.assertTrue(os.listdir(staging))

    def test_snapshot_staging_location_rejects_relative_path(self):
        with self.assertRaisesRegex(ValueError, "snapshot.staging.location.*absolute"):
            self.connector(**{"snapshot.staging.location": "relative/staging"})

    def test_snapshot_mode_validation_and_snapshot_only_restrictions(self):
        connector = self.connector(FakeBridge())
        for mode in ("configuration_based", "custom"):
            with self.subTest(mode=mode), self.assertRaisesRegex(ValueError, "not supported"):
                connector.read_table("app.orders", {}, {"snapshot.mode": mode})
        with self.assertRaisesRegex(ValueError, "Unsupported snapshot.mode"):
            connector.read_table("app.orders", {}, {"snapshot.mode": "invalid"})

        bridge = FakeBridge()
        bridge.tables = [_table(cdc=False)]
        for mode in ("cdc_only", "recovery"):
            with self.subTest(mode=mode), self.assertRaisesRegex(ValueError, "CDC-capable"):
                self.connector(bridge).read_table("app.orders", {}, {"snapshot.mode": mode})

    def test_snapshot_continuation_rejects_schema_change_between_pages(self):
        bridge = FakeBridge()
        connector = self.connector(bridge, **{"snapshot.page.size": "1"})
        _, offset = connector.read_table("app.orders", {}, {})
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )

        with self.assertRaisesRegex(InformixError, "schema changed"):
            connector.read_table("app.orders", offset, {})

    def test_staged_serve_skips_the_live_schema_query_within_the_refresh_interval(self):
        # A resumed snapshot re-queries Informix for drift only periodically, not per page.
        # The first resume microbatch refreshes; later ones within the interval serve
        # straight from the Volume with no get_table catalog query -- that per-page Informix
        # connection was the dominant serve cost.
        bridge = FakeBridge()
        bridge.rows.append({"id": 3, "value": "c"})  # three rows -> three single-row pages
        connector = self.connector(bridge, **{"snapshot.page.size": "1"})
        connector._snapshot_schema_refresh_interval = 3600  # no second refresh this stream
        _, o0 = connector.read_table("app.orders", {}, {})  # fresh -> page 0
        _, o1 = connector.read_table("app.orders", o0, {})  # first resume -> page 1 (refreshes)
        with mock.patch.object(bridge, "get_table", wraps=bridge.get_table) as get_table:
            _, o2 = connector.read_table("app.orders", o1, {})  # resume -> page 2, within interval
        self.assertEqual(o2["phase"], "stream", "expected the final page")
        self.assertEqual(
            get_table.call_count,
            0,
            "staged serve re-queried Informix within the refresh interval",
        )

    def test_snapshot_rechecks_schema_after_page_query(self):
        bridge = FakeBridge()
        original = bridge.consistent_snapshot

        def changing_snapshot(*args, **kwargs):
            rows = original(*args, **kwargs)
            bridge.tables[0]["columns"].append(
                {"name": "added", "type_name": "INTEGER", "nullable": True}
            )
            return rows

        bridge.consistent_snapshot = changing_snapshot
        connector = self.connector(bridge)

        with self.assertRaisesRegex(InformixError, "schema changed"):
            connector.read_table("app.orders", {}, {})

    def test_keyless_initial_snapshot_uses_its_own_page_size_default(self):
        # A keyless initial drain has no seek cursor and stages whole pages, so it
        # defaults to a larger page than keyed keyset paging.
        connector, bridge = self._keyless_connector()
        options = dict(self.APPEND, **{"snapshot.mode": "initial"})

        connector.read_table("app.orders", {}, options)

        self.assertEqual(bridge.snapshot_page_sizes, [50000])

    def test_keyless_initial_snapshot_page_size_is_overridable(self):
        connector, bridge = self._keyless_connector()
        options = dict(
            self.APPEND,
            **{"snapshot.mode": "initial", "keyless.snapshot.page.size": "1234"},
        )

        connector.read_table("app.orders", {}, options)

        self.assertEqual(bridge.snapshot_page_sizes, [1234])

    def test_keyed_initial_snapshot_ignores_the_keyless_page_size(self):
        # The keyed blocking snapshot keeps using snapshot.page.size regardless of
        # the keyless knob, so the two options never interfere.
        bridge = FakeBridge()  # default app.orders is keyed
        connector = self.connector(bridge)

        connector.read_table(
            "app.orders",
            {},
            {"snapshot.mode": "initial", "keyless.snapshot.page.size": "1234"},
        )

        self.assertEqual(bridge.snapshot_page_sizes, [20000])

    def test_keyless_snapshot_page_size_below_minimum_is_rejected(self):
        connector, _ = self._keyless_connector()
        options = dict(
            self.APPEND,
            **{"snapshot.mode": "initial", "keyless.snapshot.page.size": "0"},
        )

        with self.assertRaises(ValueError):
            connector.read_table("app.orders", {}, options)

    def test_invalid_staging_transport_is_rejected(self):
        with self.assertRaises(ValueError):
            self.connector(FakeBridge(), **{"snapshot.staging.transport": "sftp"})
