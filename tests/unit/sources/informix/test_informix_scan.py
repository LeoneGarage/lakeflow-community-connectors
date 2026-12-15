"""Tests of informix_scan.py.

Incremental chunks, snapshots, and the index-ordered scan's progress files.
"""

from __future__ import annotations

import base64
import contextlib
import dataclasses
import errno
import glob
import hashlib
import json
import os
import random as random_module
import shutil
import tempfile
import unittest
import uuid
from unittest import mock

from informix_test_support import (
    _OFFSET_VERSION,
    FakeBridge,
    FakeCdcTransport,
    InformixError,
    InformixLakeflowConnect,
    LakeflowContractCase,
    PurePythonInformixBridge,
    Table,
    _committed_transactions,
    _CopySource,
    _drain_snapshots_inline,
    _incremental_reader_offset,
    _IndexScanSource,
    _informix_available_now_base,
    _KeylessIndexBridge,
    _OfflineLakebase,
    _read_cdc_directly,
    _spill_poll_records,
    _stream_offset,
    _table,
    _validated_offset,
    informix_module,
    informix_modules,
)


class ScanContractTests(LakeflowContractCase):
    """The contract suite's tests of scan: run against the in-memory bridge."""

    def test_a_dropped_mount_reaches_the_retry_rather_than_reading_as_no_progress(self):
        # ENOTCONN read as a missing record discarded a scan's progress, or cut its
        # resume short; it goes to the read's dropped-mount retry instead.
        dropped = OSError(errno.ENOTCONN, "Transport endpoint is not connected")
        connector = self.connector(_KeylessIndexBridge())
        table = Table.parse(_table(primary_keys=()), "demo")
        with mock.patch("builtins.open", side_effect=dropped):
            with self.assertRaises(OSError):
                InformixLakeflowConnect._read_progress_file("/Volumes/x/head.json")
        with mock.patch.object(os, "stat", side_effect=dropped):
            with self.assertRaises(OSError):
                InformixLakeflowConnect._latest_progress_file("/Volumes/x")
        scope = f"{uuid.UUID(int=1)}_@_{uuid.UUID(int=3)}"
        connector.set_registration_scope(scope)
        pointer = {
            "version": informix_module._SCAN_PROGRESS_VERSION,
            "table": table.native_identity,
            "scope": f"{uuid.UUID(int=1)}_@_{uuid.UUID(int=2)}",
            "schema_id": "a" * 32,
            "boundary": 90,
        }
        connector.set_update_request("continue")
        with (
            mock.patch.object(connector, "_read_progress_file", return_value=pointer),
            mock.patch.object(connector, "_scan_progress_directory", side_effect=dropped),
            mock.patch.object(connector, "_discard_scan_progress") as discard,
        ):
            with self.assertRaises(OSError):
                connector._adopted_scan_scope(table, scope, {})
        discard.assert_not_called()

    def test_a_chunk_put_back_for_a_changed_layout_never_ends_where_it_began(self):
        # The step that puts a chunk back marks a backlog so the next batch comes at once.
        # With the streak at its cap and the stream at the trigger's end, its offset was
        # the start's: an AvailableNow update took that for the stream's end and finished
        # with the copy undone.
        connector = self.connector(FakeBridge())
        table = connector._table("app.orders", {})
        raw = _table()
        raw["columns"][1]["length"] = 40  # a compatible ALTER since the offset was read
        live = Table.parse(raw, "demo")
        for streak in (3, 4):
            with self.subTest(streak=streak):
                checkpoint = _incremental_reader_offset(90)
                checkpoint["incremental"].update(
                    done=False, max_pk=[9], last_pk=[1], windows=[], chunks=4
                )
                checkpoint["backlog_streak"] = streak
                with (
                    mock.patch.object(
                        connector, "_read_stream", return_value=(iter([]), dict(checkpoint))
                    ),
                    mock.patch.object(connector, "_refresh_table_schema", return_value=live),
                ):
                    rows, reached = connector._read_incremental_step(table, checkpoint, {})
                self.assertEqual(list(rows), [])
                self.assertFalse(reached["incremental"]["done"])
                self.assertNotEqual(
                    json.dumps(reached, sort_keys=True), json.dumps(checkpoint, sort_keys=True)
                )

    def test_a_passing_failure_beside_the_record_leaves_a_scans_progress(self):
        # The check also asks the source (the log's minimum, the index) and stats the
        # Volume: a connection reset or a denied Volume read as a record that cannot be read,
        # and the scan's progress, hours of it perhaps, was thrown away.
        connector = self.connector(_KeylessIndexBridge())
        table = Table.parse(_table(primary_keys=()), "demo")
        scope = f"{uuid.UUID(int=1)}_@_{uuid.UUID(int=3)}"
        connector.set_registration_scope(scope)
        pointer = {
            "version": informix_module._SCAN_PROGRESS_VERSION,
            "table": table.native_identity,
            "scope": f"{uuid.UUID(int=1)}_@_{uuid.UUID(int=2)}",
            "schema_id": "a" * 32,
            "boundary": 90,
            "initial": 80,
        }
        connector.set_update_request("continue")
        for failure in (
            PermissionError(errno.EACCES, "Permission denied"),
            ConnectionResetError(errno.ECONNRESET, "Connection reset by peer"),
        ):
            with self.subTest(failure=failure):
                with (
                    mock.patch.object(connector, "_read_progress_file", return_value=pointer),
                    mock.patch.object(connector, "_latest_progress_file", side_effect=failure),
                    mock.patch.object(connector, "_discard_scan_progress") as discard,
                ):
                    with self.assertRaises(OSError):
                        connector._adopted_scan_scope(table, scope, {})
                discard.assert_not_called()
        # A record gone is one that cannot be read.
        with (
            mock.patch.object(connector, "_read_progress_file", return_value=pointer),
            mock.patch.object(
                connector, "_latest_progress_file", side_effect=FileNotFoundError(2, "gone")
            ),
            mock.patch.object(connector, "_discard_scan_progress") as discard,
        ):
            self.assertEqual(connector._adopted_scan_scope(table, scope, {}), scope)
        discard.assert_called_once()

    def test_a_failed_scan_is_not_taken_up_across_a_log_reinitialized_since(self):
        # A log reinitialized since numbers its positions anew, below the scan's boundary:
        # the log's minimum still at or below where that update's capture began, the scan
        # was taken up, and each update failed reading changes from a position the log no
        # longer holds.
        pipeline = uuid.UUID(int=145)
        scopes = [f"{pipeline}_@_{uuid.UUID(int=update)}" for update in (2, 3)]
        pointers = os.path.join(self._shared_state.name, "**", "snapshot-scan", f"{pipeline}.json")
        bridge, options, _ = self._failed_index_scan(scopes[0])
        later = self.connector(bridge)
        later.set_registration_scope(scopes[1])
        later.set_update_request("continue")
        table = later._table("app.orders", options)
        with (
            mock.patch.object(bridge, "current_lsn", return_value=50),
            mock.patch.object(bridge, "minimum_lsn", return_value=0),
            self.assertLogs(informix_modules.LOGGER, "INFO") as logs,
        ):
            self.assertEqual(later._adopted_scan_scope(table, scopes[1], options), scopes[1])
        self.assertTrue(any("reinitialized since" in line for line in logs.output))
        self.assertEqual(glob.glob(pointers, recursive=True), [])

    def test_a_scan_record_naming_paths_outside_its_root_is_not_followed(self):
        # The scope, schema id and boundary a pointer records are joined into paths: a
        # corrupt one could name a directory outside the table's scan records, which the
        # sweep kept as live and a discard removed. And a record naming another pipeline's
        # scope had that pipeline's scan progress removed.
        names = informix_module._scan_pointer_names
        scope = f"{uuid.UUID(int=146)}_@_{uuid.UUID(int=2)}"
        good = {"scope": scope, "schema_id": "a" * 32, "boundary": 90}
        self.assertEqual(names(good), (scope, "a" * 32, 90))
        for change in (
            {"schema_id": "../../../../x"},
            {"schema_id": "A" * 32},
            {"scope": "../x"},
            {"boundary": "90"},
            {"boundary": True},
            {"boundary": -1},
            {"boundary": 1 << 64},
        ):
            with self.subTest(change=change):
                self.assertIsNone(names({**good, **change}))
        self.assertIsNone(names([]))
        with tempfile.TemporaryDirectory() as root:
            outside = os.path.join(root, "outside")
            os.makedirs(os.path.join(outside, "90"))
            scans = os.path.join(root, "scans")
            os.makedirs(scans)
            pointer = os.path.join(scans, f"{uuid.UUID(int=146)}.json")
            with open(pointer, "w", encoding="utf-8") as handle:
                json.dump({**good, "schema_id": "../../outside"}, handle)
            self.assertFalse(InformixLakeflowConnect._scan_pointer_live(scans, pointer))
            os.makedirs(os.path.join(scans, scope, "a" * 32, "90"))
            with open(pointer, "w", encoding="utf-8") as handle:
                json.dump(good, handle)
            self.assertTrue(InformixLakeflowConnect._scan_pointer_live(scans, pointer))
        # Another pipeline's scope, recorded in this pipeline's pointer, is left alone.
        connector = self.connector(_KeylessIndexBridge())
        connector.set_registration_scope(scope)
        table = Table.parse(_table(primary_keys=()), "demo")
        other = f"{uuid.UUID(int=147)}_@_{uuid.UUID(int=2)}"
        kept = os.path.join(connector._scan_progress_root(table), other, "a" * 32, "90")
        os.makedirs(kept)
        os.makedirs(os.path.dirname(connector._scan_pointer_path(table, scope)), exist_ok=True)
        with open(connector._scan_pointer_path(table, scope), "w", encoding="utf-8") as handle:
            json.dump({**good, "scope": other}, handle)
        connector._discard_scan_progress(table, scope)
        self.assertTrue(os.path.isdir(kept))
        self.assertFalse(os.path.exists(connector._scan_pointer_path(table, scope)))

    def test_an_index_scan_that_cannot_record_its_progress_still_completes(self):
        bridge = _KeylessIndexBridge()
        bridge.rows = [{"id": number, "value": "v"} for number in range(1, 8)]
        options = {"snapshot.mode": "initial", "keyless.snapshot.page.size": "3"}
        connector = self.connector(bridge)
        with (
            mock.patch.object(
                InformixLakeflowConnect,
                "_write_progress_file",
                side_effect=OSError("read-only file system"),
            ),
            self.assertLogs(informix_modules.LOGGER, "WARNING") as logs,
        ):
            ids, _offset_ = self._snapshot_ids(connector, options)
        self.assertEqual(ids, [1, 2, 3, 4, 5, 6, 7])
        # Said once, not for every page.
        warned = [line for line in logs.output if "Cannot record the progress" in line]
        self.assertEqual(len(warned), 1)
        self.assertIn("read-only file system", warned[0])

    def test_the_last_progress_file_is_found_without_listing_them_all(self):
        directory = os.path.join(self._shared_state.name, "progress")
        os.makedirs(directory)
        latest = InformixLakeflowConnect._latest_progress_file
        self.assertEqual(os.path.basename(latest(directory)), "head.json")
        for count in (1, 2, 3, 7, 8, 9, 100):
            for number in range(count):
                with open(os.path.join(directory, f"{number:08d}.json"), "w", encoding="utf-8"):
                    pass
            with mock.patch.object(os, "listdir", side_effect=AssertionError("listed")):
                with mock.patch.object(os, "stat", wraps=os.stat) as probes:
                    self.assertEqual(os.path.basename(latest(directory)), f"{count - 1:08d}.json")
            self.assertLessEqual(probes.call_count, 2 * count.bit_length() + 2)

    def test_a_dropped_mount_removing_scan_records_is_not_taken_for_removed(self):
        # Removal ignoring errors left a discarded scan's record under a dropped mount, for
        # a later update to take up, and left an earlier scan's page records beside a new
        # one's, which a resume took for its own. The discard raises for the read's mount
        # retry, and the record stays for a later read to discard; a scan that cannot clear
        # its directory goes to that retry too, reading nothing and recording nothing.
        pipeline = uuid.UUID(int=143)
        scopes = [f"{pipeline}_@_{uuid.UUID(int=update)}" for update in (2, 3)]
        pointers = os.path.join(self._shared_state.name, "**", "snapshot-scan", f"{pipeline}.json")
        bridge, options, _ = self._failed_index_scan(scopes[0])
        later = self.connector(bridge)
        later.set_registration_scope(scopes[1])
        table = later._table("app.orders", options)
        dropped = OSError(errno.ENOTCONN, "Transport endpoint is not connected")
        for target in ("rmtree", "remove"):
            with self.subTest(target=target):
                module = informix_module.shutil if target == "rmtree" else informix_module.os
                with mock.patch.object(module, target, side_effect=dropped):
                    with self.assertRaises(OSError):
                        later._discard_scan_progress(table, scopes[1])
                self.assertEqual(len(glob.glob(pointers, recursive=True)), 1)
        fresh = self.connector(_KeylessIndexBridge())
        fresh.set_registration_scope(f"{uuid.UUID(int=144)}_@_{uuid.UUID(int=2)}")
        with (
            mock.patch.object(informix_module.shutil, "rmtree", side_effect=dropped),
            mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0),
            self.assertLogs(informix_modules.LOGGER, "WARNING") as logs,
        ):
            rows, _ = fresh.read_table("app.orders", {}, dict(options))
            self.assertEqual(list(rows), [])
        self.assertTrue(any("mount is not connected" in line for line in logs.output))
        self.assertFalse(any("Cannot record the progress" in line for line in logs.output))
        self.assertEqual(
            glob.glob(
                os.path.join(
                    self._shared_state.name, "**", "snapshot-scan", f"{uuid.UUID(int=144)}.json"
                ),
                recursive=True,
            ),
            [],
        )

    def test_a_chunked_snapshot_gives_way_to_paging_by_an_index(self):
        # snapshot.mode=incremental copies a keyed table in chunks that follow its key. A
        # table keyed by primary.keys alone that pages by an index has many rows to an index
        # value, so it takes the one-pass snapshot, as it does under snapshot.scan=cursor.
        bridge = _KeylessIndexBridge()
        connector = self.connector(bridge)
        options = {"snapshot.mode": "incremental", "primary.keys": "value"}
        with self.assertLogs(informix_modules.LOGGER, "INFO") as logs:
            rows, offset = connector.read_table("app.orders", {}, options)
        self.assertEqual([(row["id"], row["_informix_op"]) for row in rows], [(1, "r"), (2, "r")])
        self.assertTrue(any("keyset over an index" in line for line in logs.output))
        self.assertNotIn("incremental", offset)
        self.assertEqual(getattr(bridge, "polls", 0), 0)

    def test_a_keyless_snapshot_pages_by_the_columns_the_option_names(self):
        raw = _table(primary_keys=())
        raw["columns"].append({"name": "region", "type_name": "CHAR", "nullable": False})
        raw["columns"].append({"name": "ratio", "type_name": "FLOAT"})
        table = Table.parse(raw, "demo")
        source = _IndexScanSource(random_module.Random(1))
        source.indexes = [(["id"], [False], 99), (["region", "id"], [True, False], 5)]
        connector = self.connector(source)

        def scan(value):
            return connector._scan_index(table, {"snapshot.scan": value})

        # Named columns replace the choice of the most selective index. A direction left
        # unsaid is that of an index starting with the columns, else ascending.
        self.assertEqual(scan("keyset(region)"), (["region"], [True]))
        self.assertEqual(scan("KEYSET( Region , id desc )"), (["region", "id"], [True, True]))
        self.assertEqual(scan("keyset(region asc, id)"), (["region", "id"], [False, False]))
        self.assertEqual(scan("keyset(id, region)"), (["id", "region"], [False, False]))
        # A column that cannot be paged by fails the snapshot: the option asked for it.
        for value in ("keyset(ratio)", "keyset(missing)"):
            with self.assertRaisesRegex(InformixError, "does not support column"):
                scan(value)
        # A nullable column can: the rows with a NULL in it are read apart.
        self.assertEqual(scan("keyset(value)"), (["value"], [False]))
        for value in (
            "keyset()",
            "keyset(id sideways)",
            "keyset(id desc nulls)",
            "index",
            "index(id)",
        ):
            with self.assertRaisesRegex(ValueError, "must be one of"):
                scan(value)
        # Naming columns needs no index listing from the bridge.
        del source.indexes
        source.table_indexes = None
        self.assertEqual(scan("keyset(id desc)"), (["id"], [True]))

    def test_a_keyless_snapshot_without_a_usable_index_falls_back_to_the_cursor(self):
        raw = _table(primary_keys=())
        raw["columns"].append({"name": "ratio", "type_name": "FLOAT"})
        table = Table.parse(raw, "demo")
        source = _IndexScanSource(random_module.Random(1))
        source.indexes = [(["ratio"], [False], 9)]  # a type that cannot be paged by
        connector = self.connector(source)
        with self.assertLogs(informix_modules.LOGGER, "WARNING") as logs:
            self.assertIsNone(connector._scan_index(table, {}))
        self.assertIn("reads without index order because it has no index", logs.output[0])
        source.indexes = [(["id"], [False], 9)]
        source.buffered_logging = lambda: True
        with self.assertLogs(informix_modules.LOGGER, "WARNING") as logs:
            self.assertIsNone(connector._scan_index(table, {}))
        self.assertIn("a database with buffered logging", logs.output[0])
        # With columns named, the snapshot fails instead of falling back.
        with self.assertRaisesRegex(InformixError, "does not support a database with buffered"):
            connector._scan_index(table, {"snapshot.scan": "keyset(id)"})
        # A bridge that cannot list indexes reads through the cursor, as before.
        self.assertIsNone(self.connector(FakeBridge())._scan_index(table, {}))

    def test_max_primary_key_datetime_chunk_keeps_single_composite_read(self):
        # A DATETIME-chunked key cannot use the stepwise equality prefix (no index
        # serves an order-preserving cast expression), so it stays a single
        # composite read with the FIRST_ROWS directive and the extended budget.
        bridge = self._stepwise_bridge([[{"__chunk_ts": "2026-01-01"}]])

        result = bridge.max_primary_key(
            "demo.app.events", ["ts"], chunk_exprs={"ts": "TO_CHAR(ts)"}
        )

        self.assertEqual(result, ["2026-01-01"])
        self.assertEqual(bridge.transport.timeouts, [300.0, 30.0])
        ((sql, params),) = bridge.transport.selects
        self.assertEqual(params, ())
        self.assertIn("{+FIRST_ROWS(1)}", sql)
        self.assertIn("TO_CHAR(ts) AS __chunk_ts", sql)
        self.assertTrue(sql.rstrip().endswith("ORDER BY TO_CHAR(ts) DESC"))

    def test_a_genuine_cdc_frame_still_decodes_through_read_changes(self):
        """The guard must not reject valid records: same label, live log file."""

        # The captured INSERT belongs to transaction 182; wrap it in the BEGIN and
        # COMMIT the poll requires so the record is a completed transaction.
        begin = base64.b64decode("AAAAKAAAAAAAAAAAAAAAAQAAAAwEpMG3AAAAtgAAAAAAAAAAAAAAAA==")
        good = base64.b64decode(
            "AAAAKAAAACEAAABCAAAAKAAAAAwEpMG4AAAAtgAAAAEAAAAAAAAAHQAAAAEcU3ludGhldGlj"
            "IE9WSEMgaGVhbHRoIGZ1bmQgMQ=="
        )
        commit = base64.b64decode("AAAAJAAAAAAAAAAAAAAAAgAAAAwEpMG5AAAAtgAAAAAAAAAA")

        class RawFrameTransport(FakeCdcTransport):
            def read_lodata(self, descriptor, requested):
                self.reads += 1
                return begin + good + commit if self.reads == 1 else b""

        transport = RawFrameTransport([])
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = transport
        capture = {
            "identity": "demo:app.tw316_ovhc",
            "logical_identity": "demo.app.tw316_ovhc",
            "columns": ["source_rowid", "payload"],
            "descriptors": [
                {"name": "source_rowid", "type_name": "INTEGER", "length": 4},
                {"name": "payload", "type_name": "VARCHAR", "length": 160},
            ],
        }

        records = bridge.read_changes([capture], 51539607552, 1, 64)

        rows = [record["row"] for record in records if record.get("op") == "INSERT"]
        self.assertEqual(rows, [{"source_rowid": 1, "payload": "Synthetic OVHC health fund 1"}])

    def test_discard_rollback_cutoff_may_precede_latest_data_lsn(self):
        transactions = _committed_transactions(
            [
                {"op": "BEGIN", "tx_id": 1, "lsn": 100},
                {"op": "INSERT", "tx_id": 1, "lsn": 105, "row": {"id": 1}},
                {"op": "INSERT", "tx_id": 1, "lsn": 120, "row": {"id": 2}},
                {"op": "DISCARD", "tx_id": 1, "lsn": 110},
                {"op": "COMMIT", "tx_id": 1, "lsn": 130},
            ]
        )

        self.assertEqual([record["row"]["id"] for record in transactions[0].records], [1])

    def test_snapshot_bridge_passes_incremental_result_byte_bound(self):
        class SnapshotTransport:
            def __init__(self):
                self.maximum = None

            def execute(self, sql, parameters=(), max_result_bytes=None):
                self.maximum = max_result_bytes
                return [{"id": 1}]

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"snapshot.max.bytes": "1234"}
        bridge.transport = SnapshotTransport()

        rows = bridge.snapshot_page("demo.app.orders", ["id"], ["id"], None, 2)

        self.assertEqual(rows, [{"id": 1}])
        self.assertEqual(bridge.transport.maximum, 1234)

    def test_order_key_puts_a_null_where_informix_sorts_it(self):
        # Python refused to compare None with a value, so a nullable key's page holding a
        # NULL failed its bound check with a TypeError. Informix sorts NULL lowest: first
        # ascending, last descending, and text keys compare blank-padded around it.
        order_key = informix_module._order_key
        for ascending in ([5], ["a"]):
            self.assertLess(order_key([None], ()), order_key(ascending, ()))
            self.assertGreater(order_key(ascending, ()), order_key([None], ()))
            self.assertGreater(order_key([None], (True,)), order_key(ascending, (True,)))
            self.assertLess(order_key(ascending, (True,)), order_key([None], (True,)))
        self.assertEqual(order_key([None, 1], ()), order_key([None, 1], ()))
        self.assertLess(order_key([None, 1], ()), order_key([None, 2], ()))
        keys = [[3, "b"], [None, "a"], [3, None], [1, "z"]]
        self.assertEqual(
            sorted(keys, key=lambda key: order_key(key, (False, True))),
            [[None, "a"], [1, "z"], [3, "b"], [3, None]],
        )

    def test_incremental_chunk_captures_lsn_before_selecting_rows(self):
        # Incremental correctness rests on stamping snapshot rows with the LSN
        # captured *before* the chunk SELECT: a row read as-of that LSN is only
        # ever superseded by a concurrent or later change committing at a higher
        # LSN. If a refactor moved current_lsn() after the SELECT, the READ row
        # could win over a change it should have lost to, resurrecting stale or
        # deleted data. Pin the ordering so that regression can never land
        # silently -- both statements still execute, so only their order guards
        # the invariant.
        class OrderRecordingTransport:
            def __init__(self):
                self.sql = []

            def execute(self, sql, parameters=(), max_result_bytes=None):
                del parameters, max_result_bytes
                self.sql.append(sql)
                if "sysmaster:sysdatabases" in sql:
                    return [{"is_ansi": 0}]
                if "sysmaster:syslogs" in sql:
                    return [{"uniqid": 2, "used": 3}]
                if "FIRST_ROWS" in sql:
                    return [{"id": 1}]
                return []

            def execute_command(self, sql):
                self.sql.append(f"COMMAND:{sql}")

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"database": "demo"}
        bridge.config = {"database": "demo"}
        bridge.transport = OrderRecordingTransport()

        lsn, rows = bridge.snapshot_chunk("demo.app.orders", ["id"], ["id"], None, 10)

        # The stamp is the conservative boundary: the start of the current log page
        # (used=3 -> two full pages), never the page end that may exceed the true
        # write position (see boundary_lsn).
        self.assertEqual(lsn, (2 << 32) + (2 << 12))
        self.assertEqual(rows, [{"id": 1}])
        lsn_index = next(i for i, sql in enumerate(bridge.transport.sql) if "syslogs" in sql)
        select_index = next(i for i, sql in enumerate(bridge.transport.sql) if "FIRST_ROWS" in sql)
        self.assertLess(
            lsn_index,
            select_index,
            "chunk LSN must be captured before the chunk SELECT",
        )

    def test_production_bridge_streams_consistent_snapshot_pages_to_consumer(self):
        class TransactionalTransport:
            def __init__(self):
                self.queries = 0

            def execute(self, sql, parameters=(), max_result_bytes=None):
                del parameters, max_result_bytes
                if "sysmaster:sysdatabases" in sql:
                    return [{"is_ansi": 0}]
                if "sysmaster:syslogs" in sql:
                    return [{"uniqid": 2, "used": 3}]
                if "FIRST_ROWS" in sql:
                    self.queries += 1
                    return (
                        [{"id": 1}, {"id": 2}]
                        if self.queries == 1
                        else ([{"id": 2}] if self.queries == 2 else [])
                    )
                return []

            @staticmethod
            def execute_command(sql):
                del sql

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"database": "demo"}
        bridge.config = {"database": "demo"}
        bridge.transport = TransactionalTransport()
        consumed = []

        lsn, rows = bridge.consistent_snapshot(
            "demo.app.orders",
            ["id"],
            ["id"],
            1,
            0,
            0,
            page_consumer=lambda boundary, index, page: consumed.append((boundary, index, page)),
        )

        self.assertEqual(rows, [])
        self.assertEqual(
            consumed,
            [
                (lsn, 0, [{"id": 1}]),
                (lsn, 1, [{"id": 2}]),
            ],
        )

    def test_keyless_consistent_snapshot_uses_one_unordered_streaming_cursor(self):
        class TransactionalTransport:
            def __init__(self):
                self.sql = []

            def execute(self, sql, parameters=(), max_result_bytes=None):
                del parameters, max_result_bytes
                self.sql.append(sql)
                if "sysmaster:sysdatabases" in sql:
                    return [{"is_ansi": 0}]
                if "sysmaster:syslogs" in sql:
                    return [{"uniqid": 2, "used": 3}]
                return []

            def execute_pages(self, sql, parameters, page_size, consumer):
                self.sql.append(sql)
                self.assertions = (parameters, page_size)
                consumer([{"id": 1}, {"id": 2}])
                consumer([{"id": 3}])

            def execute_command(self, sql):
                self.sql.append(f"COMMAND:{sql}")

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"database": "demo"}
        bridge.config = {"database": "demo"}
        bridge.transport = TransactionalTransport()
        consumed = []

        lsn, rows = bridge.consistent_snapshot(
            "demo.app.orders",
            ["id"],
            [],
            2,
            100,
            1 << 20,
            page_consumer=lambda boundary, index, page: consumed.append((boundary, index, page)),
        )

        self.assertEqual(rows, [])
        self.assertEqual(bridge.transport.assertions, ((), 2))
        self.assertEqual(
            [sql for sql in bridge.transport.sql if sql.startswith("SELECT id FROM")],
            ["SELECT id FROM demo:app.orders"],
        )
        self.assertNotIn("ORDER BY", bridge.transport.sql[-2])
        self.assertEqual([page for _, _, page in consumed], [[{"id": 1}, {"id": 2}], [{"id": 3}]])

    def test_a_consistent_snapshot_pages_in_the_key_indexs_own_directions(self):
        # A key index with a descending column serves each page's order only when the page
        # asks for that order: the directions reach every page read.
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"database": "demo"}
        bridge.config = {"database": "demo"}
        pages = [[{"a": 1, "b": 9}, {"a": 1, "b": 8}, {"a": 2, "b": 7}], [{"a": 2, "b": 7}]]
        with (
            mock.patch.object(bridge, "_ensure_connected"),
            mock.patch.object(
                bridge, "_repeatable_read_transaction", return_value=contextlib.nullcontext()
            ),
            mock.patch.object(bridge, "boundary_lsn", return_value=100),
            mock.patch.object(bridge, "snapshot_page", side_effect=pages) as page,
        ):
            bridge.consistent_snapshot(
                "demo.app.t", ["a", "b"], ["a", "b"], 2, 0, 0, key_descending=[False, True]
            )
            self.assertEqual(
                [call.kwargs.get("key_descending") for call in page.call_args_list],
                [[False, True], [False, True]],
            )
            self.assertEqual([call.args[3] for call in page.call_args_list], [None, [1, 8]])
            page.reset_mock(side_effect=True)
            page.side_effect = [[{"a": 1, "b": 9}]]
            bridge.consistent_snapshot("demo.app.t", ["a", "b"], ["a", "b"], 2, 0, 0)
            self.assertNotIn("key_descending", page.call_args.kwargs)

    def test_partitioned_snapshot_matches_the_serial_serve(self):
        # The partitioned drive yields exactly the rows a serial read_table drive
        # yields, in the same order -- the fan-out changes only how pages are read.
        def serial_rows():
            bridge = FakeBridge()
            bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 6)]
            connector = self.connector(
                bridge, registration_scope="serial", **{"snapshot.page.size": "1"}
            )
            rows: list[dict] = []
            start: dict = {}
            for _ in range(1000):
                page, end = connector.read_table("app.orders", start, {})
                rows.extend(page)
                start = end
                if end.get("phase") == "stream":
                    break
            return rows

        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 6)]
        connector = self._partitioned_connector(
            bridge,
            registration_scope="partitioned",
            **{"snapshot.page.size": "1", "stream.partitioned.snapshot.pages.per.batch": "2"},
        )

        served, _ = self._drive_partitioned_snapshot(connector)
        self.assertEqual(served, serial_rows())

    def test_partitioned_bootstrap_reads_no_page_on_the_driver(self):
        # Page 0 is read once, by the executor. The first microbatch's end offset comes
        # from the manifest the drain published and matches the simple reader's byte for
        # byte, so a reader-class swap resumes in place.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 4)]
        connector = self._partitioned_connector(
            bridge, registration_scope="shared", **{"snapshot.page.size": "2"}
        )

        end, partitions, driver_reads = self._bootstrap_end(connector)

        self.assertEqual(driver_reads, 0)
        self.assertEqual([(p["kind"], p["page_index"]) for p in partitions], [("page", 0)])
        self.assertEqual(json.dumps(end), json.dumps(self._serial_bootstrap_end(bridge)))
        self.assertEqual([row["id"] for row in self._served(connector, partitions)], [1, 2])

    def test_both_channels_write_the_same_bytes_to_a_shared_spill_page(self):
        # The channels' shards list the table at different positions, so their records carry
        # different capture labels. A page keeps neither, so on FUSE the second channel to
        # rename a page into place finds the first's equal instead of conflicting (218).
        connector = self.connector(FakeBridge(), registration_scope="spill-labels")
        table = connector._table("app.orders", {})
        capture = informix_module._capture_descriptor(table)
        other = {**capture, "identity": "demo:app.audit", "logical_identity": "demo.app.audit"}

        def page(captures, label):
            changes = [
                {"op": "INSERT", "tx_id": 7, "lsn": 102 + i, "label": label, "row": {"id": i}}
                for i in range(2)
            ]
            changes = [{**change, "table": table.identity} for change in changes]
            _, run, _ = self._spilled_run(connector, table, changes, captures=captures)
            with open(os.path.join(run, "page-00000000", "data.json.gz"), "rb") as handle:
                data = handle.read()
            shutil.rmtree(run)
            return data

        self.assertEqual(page([capture], 1), page([other, capture], 2))

    def test_a_fuse_drain_retried_at_the_same_snapshot_keeps_the_first_ones_commit_time(self):
        # A drain that failed after staging a page, retried in the update on a quiet log, took
        # the same snapshot LSN and a new commit time for its rows: on FUSE the page staged
        # first was found unequal, and every retry failed (218) until the log moved on.
        bridge = FakeBridge()
        bridge.rows.append({"id": 3, "value": "c"})
        connector = self.connector(
            bridge,
            registration_scope="fuse-retry",
            **{"snapshot.page.size": "1", "snapshot.staging.transport": "fuse"},
        )
        real = connector._publish_snapshot_stage_page

        def fail_on_the_second_page(*args, **kwargs):
            if args[4] == 1:
                raise InformixError("the drain failed after its first page")
            return real(*args, **kwargs)

        times = iter([1_700_000_100, 1_700_000_200])
        with mock.patch.object(connector, "_source_utc_time", side_effect=lambda: next(times)):
            with (
                mock.patch.object(
                    connector, "_publish_snapshot_stage_page", fail_on_the_second_page
                ),
                self.assertRaisesRegex(InformixError, "after its first page"),
            ):
                rows, _ = connector.read_table("app.orders", {}, {})
                list(rows)
            rows, _ = connector.read_table("app.orders", {}, {})
            rows = list(rows)
        self.assertEqual([row["id"] for row in rows], [1])
        self.assertEqual(
            rows[0][informix_module.COMMIT_TIME],
            informix_module._commit_time_value(1_700_000_100),
        )

    def test_a_fuse_drain_retried_where_an_index_scan_did_not_resume_keeps_its_commit_time(self):
        # The first attempt's commit time was taken up only where the table had no index to
        # scan by. One that did, but did not resume from what it recorded (a byte limit on
        # the snapshot, or a scan that gave way to the cursor), staged with a new one, and on
        # FUSE every retry at the same snapshot failed (218).
        bridge = FakeBridge()
        bridge.rows.append({"id": 3, "value": "c"})
        connector = self.connector(
            bridge,
            registration_scope="fuse-retry-scan",
            **{
                "snapshot.page.size": "1",
                "snapshot.staging.transport": "fuse",
                "snapshot.max.bytes": "100000000",
            },
        )
        real = connector._publish_snapshot_stage_page
        attempts = []

        def fail_on_the_first_attempts_second_page(*args, **kwargs):
            if args[4] == 1 and len(attempts) == 1:
                raise InformixError("the drain failed after its first page")
            return real(*args, **kwargs)

        def gives_way(*_args, **_kwargs):
            attempts.append(True)
            return None

        times = iter([1_700_000_100, 1_700_000_200])
        with (
            mock.patch.object(connector, "_source_utc_time", side_effect=lambda: next(times)),
            mock.patch.object(connector, "_scan_index", return_value=(["id"], [False])),
            mock.patch.object(connector, "_index_scan_snapshot", side_effect=gives_way),
            mock.patch.object(
                connector, "_publish_snapshot_stage_page", fail_on_the_first_attempts_second_page
            ),
        ):
            with self.assertRaisesRegex(InformixError, "after its first page"):
                rows, _ = connector.read_table("app.orders", {}, {})
                list(rows)
            rows, _ = connector.read_table("app.orders", {}, {})
            rows = list(rows)
        self.assertEqual(
            rows[0][informix_module.COMMIT_TIME],
            informix_module._commit_time_value(1_700_000_100),
        )

    def test_consistent_snapshot_publishes_fresh_resume_lsn_to_both_readers(self):
        bridge = FakeBridge()

        def consistent_snapshot(*args, **kwargs):
            bridge.now = 150
            return 150, list(bridge.rows)

        bridge.consistent_snapshot = consistent_snapshot
        changes, upsert_offset = self.connector(bridge).read_table("app.orders", {}, {})
        delete_connector = self.connector(bridge)
        deletes, delete_offset = delete_connector.read_table_deletes("app.orders", {}, {})

        self.assertEqual([row["id"] for row in changes], [1, 2])
        self.assertEqual(upsert_offset["commit_lsn"], "150")
        self.assertEqual(list(deletes), [])
        self.assertEqual(delete_offset["commit_lsn"], "150")

    def test_a_wildcard_key_does_not_grow_during_an_incremental_copy(self):
        # The copy's stored chunk position is laid out by the old key.
        options = {**self.WILDCARD, "snapshot.mode": "incremental", "snapshot.page.size": "1"}
        bridge = FakeBridge()
        bridge.tables = [_table(primary_keys=())]
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.orders", {}, options)
        self.assertIn("incremental", checkpoint, "the copy must still be in progress")
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]

        with self.assertRaisesRegex(InformixError, "primary keys; run a full refresh"):
            rows, _ = self.connector(bridge).read_table("app.orders", checkpoint, options)
            list(rows)

    def test_a_non_key_update_on_a_keyed_append_table_emits_no_tombstone(self):
        changes = [dict(record) for record in self._KEY_CHANGE]
        changes[3]["row"] = {"id": 1, "value": "b"}

        rows = self._keyed_append_stream(changes)

        self.assertEqual(self._ops(rows), [(1, "a", "c"), (1, "b", "u")])

    def test_a_wildcard_keyed_append_table_tombstones_every_update(self):
        # Every column is the key, so even an update to a non-id column changes the key:
        # the old row lands as a 'd' tombstone ahead of the new row's 'u'.
        changes = [dict(record) for record in self._KEY_CHANGE]
        changes[3]["row"] = {"id": 1, "value": "b"}

        rows = self._append_stream({**self.WILDCARD, **self.APPEND}, changes=changes)

        self.assertEqual(self._ops(rows), [(1, "a", "c"), (1, "a", "d"), (1, "b", "u")])


class IncrementalSnapshotTests(unittest.TestCase):
    """Contract regressions for the default incremental (chunked) snapshot."""

    def setUp(self):
        self._shared_state = tempfile.TemporaryDirectory()
        self._lakebase = _OfflineLakebase().install(self)

    def tearDown(self):
        self._shared_state.cleanup()

    def connector(self, bridge=None, **options):
        scope_label = str(options.pop("registration_scope", "incremental-pipeline"))
        connector = InformixLakeflowConnect(
            {
                "database": "demo",
                "snapshot.staging.location": self._shared_state.name,
                "lakebase.password": "test-state-password",
                # Read directly and drain inline (see LakeflowContractTests.connector):
                # these tests inject a bridge directly and must not start a daemon reader.
                "stream.partitioned": "false",
                **options,
            }
        )
        connector.set_registration_scope(hashlib.sha256(scope_label.encode()).hexdigest()[:32])
        connector._bridge_instance = bridge or FakeBridge()
        return _drain_snapshots_inline(_read_cdc_directly(connector))

    def _drain(self, connector, options, start=None):
        """Read microbatches until the incremental block clears; return all rows."""

        offset = start or {}
        collected = []
        for _ in range(100):
            rows, offset = connector.read_table("app.orders", offset, options)
            collected.extend(rows)
            if "incremental" not in offset:
                break
        else:
            self.fail("incremental snapshot did not converge")
        return collected, offset

    def test_incremental_is_the_default_mode(self):
        connector = self.connector()
        self.assertEqual(connector._snapshot_mode({}), "incremental")

    def test_incremental_snapshot_persists_and_reuses_snapshot_filter(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)

        _, offset = connector.read_table(
            "app.orders",
            {},
            {"snapshot.page.size": "1", "snapshot.filter": "value = 'A'"},
        )

        self.assertEqual(offset["incremental"]["snapshot_filter"], "value = 'A'")
        self.assertEqual(bridge.snapshot_filters, ["value = 'A'", "value = 'A'"])
        bridge.snapshot_filters.clear()
        connector.read_table("app.orders", offset, {"snapshot.page.size": "1"})
        self.assertEqual(
            bridge.snapshot_filters,
            ["value = 'A'"],
            "a resumed copy must use its checkpointed filter even if options change",
        )

    def test_an_unfinished_incremental_copy_records_a_backlog_streak(self):
        # Regression, observed in production: after a full refresh every reader sat
        # in the incremental phase and NONE recorded a backlog streak, because the
        # signal was only wired into the CDC row-budget break. The bulk-copy phase
        # is exactly when a flow has the most outstanding work, so a reader whose
        # chunk cursor has not reached the snapshot's upper bound must rank above an
        # idle one -- and here the evidence is exact, not an estimate.
        bridge = FakeBridge()
        connector = self.connector(bridge, **{"snapshot.mode": "incremental"})

        # One row per chunk, so the copy takes several microbatches to converge.
        options = {"snapshot.page.size": "1"}
        offset: dict = {}
        streaks = []
        for _ in range(100):
            _, offset = connector.read_table("app.orders", offset, options)
            if "incremental" not in offset:
                break
            streaks.append(offset.get("backlog_streak"))
        else:
            self.fail("incremental snapshot did not converge")

        self.assertTrue(streaks, "the copy completed in one batch; nothing to assert")
        self.assertTrue(
            all(s is not None and s >= 1 for s in streaks),
            f"an in-progress incremental copy recorded no backlog streak: {streaks}",
        )
        # Consecutive in-progress batches accumulate, up to the saturation cap.
        self.assertEqual(streaks, sorted(streaks), f"streak did not accumulate: {streaks}")
        # Finishing the copy clears it: priority must not outlive the backlog.
        self.assertNotIn(
            "backlog_streak",
            offset,
            "a completed incremental copy kept a stale backlog streak",
        )

    def test_a_mid_incremental_reader_outranks_an_idle_one(self):
        # The point of the signal: it must actually change the rank a waiter uses,
        # not merely appear in the offset.
        bridge = FakeBridge()
        connector = self.connector(bridge, **{"snapshot.mode": "incremental"})
        _, offset = connector.read_table("app.orders", {}, {"snapshot.page.size": "1"})
        self.assertIn("incremental", offset, "expected an in-progress copy")

        mid_copy = informix_module._backlog_rank(0, offset["backlog_streak"])
        idle = informix_module._backlog_rank(0, 0)
        self.assertGreater(mid_copy, idle)

    def test_incremental_chunks_stream_snapshot_rows_in_pk_order(self):
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": str(i)} for i in range(1, 6)]
        connector = self.connector(bridge, **{"snapshot.page.size": "2"})

        rows, offset = self._drain(connector, {"snapshot.page.size": "2"})

        self.assertEqual([row["id"] for row in rows], [1, 2, 3, 4, 5])
        self.assertTrue(all(row["_informix_op"] == "r" for row in rows))
        self.assertEqual(offset["phase"], "stream")
        self.assertNotIn("incremental", offset)

    def test_incremental_mixed_direction_key_pages_in_index_order(self):
        # Key (id ASC, seq DESC). The whole incremental copy -- max_pk, the paged
        # reads, and the cursor/bound comparisons -- must run in the index's own
        # order, not Python's all-ascending tuple order, or rows are emitted out
        # of order and the copy stops at the wrong bound.
        bridge = FakeBridge()
        bridge.tables = [
            {
                "database": "demo",
                "owner": "app",
                "name": "orders",
                "columns": [
                    {"name": "id", "type_name": "INTEGER", "nullable": False},
                    {"name": "seq", "type_name": "INTEGER", "nullable": False},
                    {"name": "value", "type_name": "VARCHAR", "length": 20},
                ],
                "primary_keys": ["id", "seq"],
                "key_descending": [False, True],
            }
        ]
        bridge.rows = [
            {"id": 1, "seq": 2, "value": "a"},
            {"id": 1, "seq": 1, "value": "b"},
            {"id": 2, "seq": 5, "value": "c"},
            {"id": 2, "seq": 3, "value": "d"},
        ]
        connector = self.connector(bridge, **{"snapshot.page.size": "1"})

        rows, offset = self._drain(connector, {"snapshot.page.size": "1"})

        # id ascending, seq descending within each id: a, b, c, d.
        self.assertEqual([row["value"] for row in rows], ["a", "b", "c", "d"])
        self.assertEqual({row["id"] for row in rows}, {1, 2})
        self.assertNotIn("incremental", offset)  # converged at the index-order max (2, 3)

    def test_incremental_resume_under_changed_key_order_fails_closed(self):
        # A checkpoint seeded under the old all-ascending order must not silently
        # resume once the key index is discovered as mixed-direction: the cursor is
        # not comparable across the change, so the copy has to restart.
        bridge = FakeBridge()
        bridge.tables = [
            {
                "database": "demo",
                "owner": "app",
                "name": "orders",
                "columns": [
                    {"name": "id", "type_name": "INTEGER", "nullable": False},
                    {"name": "seq", "type_name": "INTEGER", "nullable": False},
                    {"name": "value", "type_name": "VARCHAR", "length": 20},
                ],
                "primary_keys": ["id", "seq"],
                "key_descending": [False, True],  # table is now mixed-direction
            }
        ]
        bridge.rows = [{"id": 1, "seq": 1, "value": "a"}]
        connector = self.connector(bridge, **{"snapshot.page.size": "1"})

        # A block whose recorded ordering predates the mixed-direction discovery.
        stale = {
            "started": True,
            "last_pk": informix_module._encode_snapshot_stage_value([1, 1]),
            "max_pk": informix_module._encode_snapshot_stage_value([9, 9]),
            "done": False,
            "chunk_exprs": {},
            "snapshot_filter": None,
        }
        with self.assertRaisesRegex(informix_module.InformixError, "full refresh"):
            connector._next_incremental_chunk(
                informix_module.Table.parse(bridge.tables[0], "demo"),
                stale,
                {"snapshot.page.size": "1"},
            )

    def test_an_all_ascending_key_compares_alike_however_it_was_written(self):
        # A key all ascending is written as no directions () where it is normalized, and as
        # one False per column where it is carried: compared as written, the two took each
        # other for a changed order (237), and the copy had to restart.
        bridge = FakeBridge()
        bridge.tables = [
            {
                "database": "demo",
                "owner": "app",
                "name": "orders",
                "columns": [
                    {"name": "id", "type_name": "INTEGER", "nullable": False},
                    {"name": "value", "type_name": "VARCHAR", "length": 20},
                ],
                "primary_keys": ["id"],
            }
        ]
        connector = self.connector(bridge, **{"snapshot.page.size": "1"})
        table = informix_module.Table.parse(bridge.tables[0], "demo")

        class Checked(Exception):
            pass

        for written, held in (([], (False,)), ([False], ())):
            with self.subTest(written=written, held=held):
                block = {
                    "started": True,
                    "last_pk": None,
                    "max_pk": informix_module._encode_snapshot_stage_value([9]),
                    "done": False,
                    "chunk_exprs": {},
                    "snapshot_filter": None,
                    "key_descending": written,
                }
                with (
                    mock.patch.object(connector, "_table_int_option", side_effect=Checked),
                    self.assertRaises(Checked),
                ):
                    connector._next_incremental_chunk(
                        dataclasses.replace(table, key_descending=held), block, {}
                    )

    def test_incremental_snapshot_begins_streaming_immediately(self):
        bridge = FakeBridge()
        bridge.rows = [{"id": 1, "value": "a"}, {"id": 2, "value": "b"}]
        connector = self.connector(bridge, **{"snapshot.page.size": "1"})

        _, offset = connector.read_table("app.orders", {}, {"snapshot.page.size": "1"})

        # CDC runs from the boundary during the snapshot: the very first
        # microbatch is already in the stream phase, unlike the blocking mode.
        self.assertEqual(offset["phase"], "stream")
        self.assertIn("incremental", offset)
        self.assertFalse(offset["incremental"]["done"])

    def test_incremental_interleaves_committed_changes_with_chunks(self):
        bridge = FakeBridge()
        bridge.rows = [{"id": 1, "value": "a"}, {"id": 2, "value": "b"}]
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 121},
            {"op": "INSERT", "tx_id": 7, "lsn": 122, "row": {"id": 9, "value": "new"}},
            {"op": "COMMIT", "tx_id": 7, "lsn": 123},
        ]
        connector = self.connector(bridge, **{"snapshot.page.size": "1"})

        rows, offset = connector.read_table("app.orders", {}, {"snapshot.page.size": "1"})
        rows = list(rows)

        ops = {(row["id"], row["_informix_op"]) for row in rows}
        # First chunk row (r) and the concurrently committed insert (c) both
        # appear in the same microbatch.
        self.assertIn((1, "r"), ops)
        self.assertIn((9, "c"), ops)
        self.assertEqual(offset["commit_lsn"], "123")

    def test_concurrent_change_supersedes_snapshot_row_by_lsn(self):
        bridge = FakeBridge()
        bridge.rows = [{"id": 1, "value": "stale"}]
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 3, "lsn": 121},
            {"op": "INSERT", "tx_id": 3, "lsn": 122, "row": {"id": 1, "value": "fresh"}},
            {"op": "COMMIT", "tx_id": 3, "lsn": 123},
        ]
        connector = self.connector(bridge, **{"snapshot.page.size": "10"})

        rows, _ = connector.read_table("app.orders", {}, {"snapshot.page.size": "10"})
        rows = list(rows)

        snapshot_row = next(r for r in rows if r["_informix_op"] == "r" and r["id"] == 1)
        change_row = next(r for r in rows if r["_informix_op"] == "c" and r["id"] == 1)
        # The change carries a strictly higher change LSN, so apply_changes
        # sequence-merge keeps 'fresh' as the final value without a dedup window.
        self.assertLess(snapshot_row["_informix_change_lsn"], change_row["_informix_change_lsn"])

    def test_incremental_leaves_rows_beyond_max_key_to_the_stream(self):
        bridge = FakeBridge()
        bridge.rows = [{"id": 1, "value": "a"}, {"id": 2, "value": "b"}]
        connector = self.connector(bridge, **{"snapshot.page.size": "10"})

        # A row inserted past the captured max key after the snapshot starts is
        # not copied by the chunk reader; the change stream carries it.
        rows, offset = connector.read_table("app.orders", {}, {"snapshot.page.size": "10"})
        snapshot_ids = [row["id"] for row in rows if row["_informix_op"] == "r"]

        self.assertEqual(snapshot_ids, [1, 2])
        self.assertNotIn("incremental", offset)

    def test_incremental_cursor_never_advances_past_an_unemitted_row(self):
        # Regression, observed in production: tw241 lost exactly 5 rows
        # (agt_no 59964..59968) at the boundary between two incremental chunks.
        # Chunk 3 persisted 20000 rows ending at 59963 and chunk 4 resumed at
        # 59969 -- so ``last_pk`` named a row the reader never emitted, and the
        # strictly-greater keyset predicate skipped everything between forever.
        #
        # The invariant that makes a chunked copy complete: ``last_pk`` is a
        # promise that every row up to and including it has been delivered. Any
        # future truncation between the fetch and the emitted list -- a byte cap,
        # a row cap, a filter -- breaks that promise silently, because a skipped
        # keyset range is indistinguishable from an empty one.
        #
        # Assert the promise directly against the bridge: whatever the reader
        # names as its cursor must be a row the caller actually received.
        bridge = FakeBridge()
        bridge.rows = [{"id": index, "value": str(index)} for index in range(1, 26)]
        connector = self.connector(bridge, **{"snapshot.page.size": "5"})
        options = {"snapshot.page.size": "5"}

        delivered: list[int] = []
        offset: dict = {}
        for _ in range(100):
            rows, offset = connector.read_table("app.orders", offset, options)
            delivered.extend(row["id"] for row in rows if row["_informix_op"] == "r")
            incremental = offset.get("incremental")
            if incremental is None:
                break
            cursor = incremental.get("last_pk")
            if cursor is None:
                continue
            # The cursor is the high-water mark of *delivered* rows, so every
            # source row at or below it must already be in hand. Comparing
            # against the source (not merely against the batch) is what catches
            # a cursor that jumped a gap.
            reached = informix_module._decode_snapshot_stage_value(cursor)[0]
            owed = [row["id"] for row in bridge.rows if row["id"] <= reached]
            self.assertEqual(
                sorted(delivered),
                sorted(owed),
                f"cursor advanced to id={reached} but these rows were never "
                f"emitted: {sorted(set(owed) - set(delivered))}",
            )
        else:
            self.fail("incremental snapshot did not converge")

        self.assertEqual(sorted(delivered), [row["id"] for row in bridge.rows])

    def test_incremental_chunk_emits_every_row_it_fetched(self):
        # The narrower mechanical guard behind the invariant above: the reader
        # must not drop rows between the bridge fetch and the emitted batch.
        # In production chunk 3 fetched a page whose last row was 59968 while
        # persisting only through 59963 -- five fetched rows discarded, and the
        # cursor left naming the discarded end.
        #
        # Count what the bridge handed over and what came back out. They may
        # differ only for rows above ``max_pk``, which the change stream owns.
        bridge = FakeBridge()
        bridge.rows = [{"id": index, "value": str(index)} for index in range(1, 26)]
        fetched: list[int] = []
        original = bridge.snapshot_chunk

        def recording_chunk(*args, **kwargs):
            lsn, rows = original(*args, **kwargs)
            fetched.extend(row["id"] for row in rows)
            return lsn, rows

        bridge.snapshot_chunk = recording_chunk
        connector = self.connector(bridge, **{"snapshot.page.size": "5"})

        delivered, _ = self._drain(connector, {"snapshot.page.size": "5"})
        emitted = [row["id"] for row in delivered if row["_informix_op"] == "r"]

        self.assertTrue(fetched, "the bridge was never asked for a chunk")
        self.assertEqual(
            sorted(set(fetched)),
            sorted(set(emitted)),
            "rows fetched from the source were dropped before being emitted",
        )

    def _replayed_chunk(self, connector, options, start, end):
        """Replay ``[start, end)`` the way readBetweenOffsets does: bounded by
        both the committed LSN and the committed chunk cursor."""

        replay = dict(options)
        replay[informix_module._REPLAY_STOP_LSN_OPTION] = str(end["commit_lsn"])
        stop_pk = (end.get("incremental") or {}).get("last_pk")
        replay[informix_module._REPLAY_STOP_PK_OPTION] = json.dumps(stop_pk)
        return connector.read_table("app.orders", start, replay)

    def test_replayed_range_covers_every_row_its_committed_cursor_claims(self):
        # Regression for the defect behind the tw241 loss. readBetweenOffsets
        # bounds the replayed CDC read by end.commit_lsn, but during the
        # incremental copy the same call ALSO emits a snapshot chunk -- and a
        # chunk is bounded by its keyset cursor, which no LSN constrains.
        #
        # Spark discards the offset a replay returns and commits ``end``
        # regardless. So if the replay's chunk covers less of the key range than
        # end.last_pk claims, the next read resumes past the shortfall and those
        # rows are skipped permanently. Measured on the original code: the
        # original batch emitted ids 5..8 and committed last_pk=8, while a replay
        # after ids 5 and 6 were deleted emitted 7..10 -- leaving 5 and 6 claimed
        # by the commit but never delivered.
        bridge = FakeBridge()
        bridge.rows = [{"id": index, "value": str(index)} for index in range(1, 21)]
        connector = self.connector(bridge, **{"snapshot.page.size": "4"})
        options = {"snapshot.page.size": "4"}

        _, first = connector.read_table("app.orders", {}, dict(options))
        second_rows, second = connector.read_table("app.orders", first, dict(options))
        original = sorted(row["id"] for row in second_rows if row["_informix_op"] == "r")
        self.assertEqual(original, [5, 6, 7, 8], "unexpected second batch")

        # The source moves on before the replay: the head of the replayed range
        # is gone, so an unbounded page slides forward past the committed cursor.
        bridge.rows = [row for row in bridge.rows if row["id"] not in (5, 6)]

        replayed, offset = self._replayed_chunk(connector, options, first, second)
        delivered = sorted(row["id"] for row in replayed if row["_informix_op"] == "r")

        # The replayed range is (first.last_pk, second.last_pk]: rows at or below
        # the start cursor belong to the batch before it and are not re-emitted.
        lower = first["incremental"]["last_pk"][0]
        committed = second["incremental"]["last_pk"][0]
        claimed = [row["id"] for row in bridge.rows if lower < row["id"] <= committed]
        self.assertEqual(
            [row for row in delivered if lower < row <= committed],
            claimed,
            "the replay left rows unclaimed below the cursor Spark commits: "
            f"{sorted(set(claimed) - set(delivered))}",
        )
        # The decisive assertion, and the one the shortfall above cannot make on
        # its own: an unbounded page slides forward and emits rows PAST the
        # committed cursor (measured: 7, 8, 9, 10 for a range committing at 8).
        # Spark commits ``end``, so the cursor it stores no longer describes what
        # was delivered -- and the rows past it are re-read by the next batch
        # while the shortfall behind it never is.
        self.assertLessEqual(
            max(delivered),
            committed,
            f"the replay emitted rows past the committed cursor {committed}: "
            f"{[row for row in delivered if row > committed]}",
        )
        self.assertEqual(
            offset["incremental"]["last_pk"],
            [committed],
            "the replay finished on a different cursor than Spark commits",
        )

    def _replay_through(self, connector, options, start, end):
        replay = dict(options)
        return sorted(
            row["id"]
            for row in informix_module._replay_between_offsets(
                start,
                end,
                lambda offset: connector.read_table("app.orders", offset, replay),
                replay,
                connector.options,
            )
            if row["_informix_op"] == "r"
        )

    def test_a_copys_first_batch_replays_as_a_copy_after_the_scan_option_changed(self):
        # snapshot.scan=cursor may be set while a copy runs: the copy goes on as it began.
        # Its first batch replayed from no position took the option as for a new snapshot,
        # read the blocking one instead, and the replay failed (428) on its pages; on one
        # page it ended in the stream, and the copy Spark went on with read the rest again.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 4)]
        options = {"snapshot.mode": "incremental", "snapshot.page.size": "1"}
        connector = self.connector(bridge)
        _rows, end = connector.read_table("app.orders", {}, dict(options))
        self.assertFalse(end["incremental"]["done"])

        later = self.connector(bridge)
        replayed = self._replay_through(later, {**options, "snapshot.scan": "cursor"}, {}, end)

        self.assertEqual(replayed, [1])

    def test_a_replayed_chunk_reaches_its_cursor_when_rows_at_its_end_are_gone(self):
        # An incremental chunk holds no lock across batches, so rows can be deleted between
        # a batch and its replay. A replay of (4, 8] whose row 8 is gone scans past 8 (or to
        # the end of the table): every row of the range that exists was read, so it stands at
        # the committed cursor. So does one whose whole rest of the copy is gone, a row past
        # max_pk inserted since: the copy is not finished at a cursor Spark logged mid-copy.
        options = {"snapshot.page.size": "4"}
        for gone, added in ((range(8, 9), ()), (range(7, 21), ()), (range(8, 21), (25,))):
            with self.subTest(gone=list(gone), added=added):
                bridge = FakeBridge()
                bridge.rows = [{"id": index, "value": str(index)} for index in range(1, 21)]
                connector = self.connector(bridge, **options)
                _, first = connector.read_table("app.orders", {}, dict(options))
                _, second = connector.read_table("app.orders", first, dict(options))
                self.assertEqual(second["incremental"]["last_pk"], [8])
                bridge.rows = [row for row in bridge.rows if row["id"] not in gone]
                bridge.rows += [{"id": index, "value": str(index)} for index in added]

                delivered = self._replay_through(connector, options, first, second)

                self.assertEqual(delivered, [index for index in (5, 6, 7) if index not in gone])

    def test_a_replay_of_the_chunk_that_finished_the_copy_finishes_it_without_its_max_key(self):
        # The copy's last chunk ended at the end of the table because the max_pk row had been
        # deleted, so its batch logged no copy cursor. Its replay drains to max_pk and meets
        # the end of the table the same way: the copy is finished there too.
        options = {"snapshot.page.size": "4"}
        bridge = FakeBridge()
        bridge.rows = [{"id": index, "value": str(index)} for index in range(1, 11)]
        connector = self.connector(bridge, **options)
        _, first = connector.read_table("app.orders", {}, dict(options))
        _, second = connector.read_table("app.orders", first, dict(options))
        bridge.rows = [row for row in bridge.rows if row["id"] != 10]
        _, third = connector.read_table("app.orders", second, dict(options))
        self.assertNotIn("incremental", third)

        self.assertEqual(self._replay_through(connector, options, second, third), [9])

    def test_an_initial_chunk_replay_re_seeded_below_its_cursor_is_not_held_to_it(self):
        # A copy's first range starts from no position, so its replay seeds the copy again,
        # with the max_pk the table has then. Rows deleted down past the logged cursor end that
        # copy below it; Spark goes on from the logged end, which the next read copies on from.
        options = {"snapshot.page.size": "4"}
        bridge = FakeBridge()
        bridge.rows = [{"id": index, "value": str(index)} for index in range(1, 21)]
        connector = self.connector(bridge, **options)
        _, first = connector.read_table("app.orders", {}, dict(options))
        self.assertEqual(first["incremental"]["last_pk"], [4])
        bridge.rows = [row for row in bridge.rows if row["id"] <= 2]

        self.assertEqual(self._replay_through(connector, options, {}, first), [1, 2])

    def test_replayed_range_pages_past_a_single_chunk_to_reach_the_bound(self):
        # A replay must not stop at snapshot.page.size. If rows were inserted
        # into the committed key range since the original read, that range no
        # longer fits in one page, and returning one page under-delivers exactly
        # as the unbounded read did. The LSN-bounded CDC path already lifts its
        # row budget for this reason (_REPLAY_UNBOUNDED_ROWS); the chunk path
        # must page until it reaches the committed cursor.
        bridge = FakeBridge()
        bridge.rows = [{"id": index * 10, "value": str(index)} for index in range(1, 21)]
        connector = self.connector(bridge, **{"snapshot.page.size": "4"})
        options = {"snapshot.page.size": "4"}

        _, first = connector.read_table("app.orders", {}, dict(options))
        _, second = connector.read_table("app.orders", first, dict(options))
        committed = second["incremental"]["last_pk"][0]

        # Fill the replayed range with far more rows than one page holds. The
        # seeded ids are multiples of ten, so the gaps between them take the
        # inserts without colliding with a row that already exists.
        lower = first["incremental"]["last_pk"][0]
        existing = {row["id"] for row in bridge.rows}
        for index in range(lower + 1, committed):
            if index not in existing:
                bridge.rows.append({"id": index, "value": f"late-{index}"})

        replayed, _ = self._replayed_chunk(connector, options, first, second)
        delivered = sorted(row["id"] for row in replayed if row["_informix_op"] == "r")
        claimed = sorted(row["id"] for row in bridge.rows if lower < row["id"] <= committed)

        self.assertGreater(len(claimed), 4, "the range must exceed one page")
        self.assertEqual(
            [row for row in delivered if lower < row <= committed],
            claimed,
            "the replay stopped at one page instead of reaching the committed cursor",
        )

    def test_chunk_probes_one_row_past_the_page_to_detect_remaining_rows(self):
        # Fix 2. A page filled to exactly snapshot.page.size is ambiguous: it may
        # be the last page, or there may be more. The blocking consistent_snapshot
        # loop resolves this by asking for page_capacity + 1 and keeping only
        # page_capacity. The chunk path must do the same, rather than inferring
        # completion from a coincidence of the max_pk comparison -- in this code
        # path a wrong answer is silent row loss, not an error.
        #
        # A table whose row count is an exact multiple of the page size is the
        # discriminating case: after the final full page the cursor has NOT
        # reached max_pk (it equals it), so an implementation without the probe
        # depends entirely on the >= max_pk clause to terminate.
        bridge = FakeBridge()
        bridge.rows = [{"id": index, "value": str(index)} for index in range(1, 9)]
        limits: list[int] = []
        original = bridge.snapshot_chunk

        def recording_chunk(identity, columns, primary_keys, after, limit, *args, **kwargs):
            limits.append(limit)
            return original(identity, columns, primary_keys, after, limit, *args, **kwargs)

        bridge.snapshot_chunk = recording_chunk
        connector = self.connector(bridge, **{"snapshot.page.size": "4"})

        delivered, offset = self._drain(connector, {"snapshot.page.size": "4"})
        emitted = sorted(row["id"] for row in delivered if row["_informix_op"] == "r")

        self.assertTrue(limits, "no chunk was fetched")
        self.assertEqual(
            set(limits),
            {5},
            f"the chunk fetch must request page_size + 1 to detect more rows; got {limits}",
        )
        # The probe row is a lookahead, never output: 8 rows in, 8 rows out.
        self.assertEqual(emitted, list(range(1, 9)))
        self.assertNotIn("incremental", offset)

    def test_chunk_cursor_of_the_wrong_arity_is_rejected(self):
        # Fix 3. The cursor and bound are compared against keys read from a table
        # refreshed between the CDC read and the chunk read. A cursor of the wrong
        # arity would compare mismatched tuples -- and because every value still
        # exists, rows would be skipped with no error at all. snapshot_page
        # validates this on the blocking path; the chunk path must too, so a
        # mismatch fails loudly instead of silently truncating the copy.
        bridge = FakeBridge()
        bridge.rows = [{"id": index, "value": str(index)} for index in range(1, 11)]
        connector = self.connector(bridge, **{"snapshot.page.size": "4"})
        options = {"snapshot.page.size": "4"}

        _, offset = connector.read_table("app.orders", {}, dict(options))
        self.assertIn("incremental", offset, "expected an in-progress copy")

        # A second key appears in the cursor while the table still has one.
        corrupt = dict(offset)
        corrupt["incremental"] = dict(offset["incremental"])
        corrupt["incremental"]["last_pk"] = [*offset["incremental"]["last_pk"], 0]

        with self.assertRaises((informix_module.CdcProtocolError, InformixError)):
            connector.read_table("app.orders", corrupt, dict(options))

    def test_replaying_the_range_that_finished_the_copy_drains_to_the_max_key(self):
        # The range that COMPLETED the copy has no incremental block on ``end``,
        # so there is no cursor to stop at. That must not be read as "no bound" --
        # the replay has to drain the rest of the snapshot, up to max_pk, or it
        # under-delivers the final range and the copy is left permanently short.
        # This is why the option distinguishes JSON ``null`` from absent.
        bridge = FakeBridge()
        bridge.rows = [{"id": index, "value": str(index)} for index in range(1, 11)]
        connector = self.connector(bridge, **{"snapshot.page.size": "4"})
        options = {"snapshot.page.size": "4"}

        _, first = connector.read_table("app.orders", {}, dict(options))
        _, second = connector.read_table("app.orders", first, dict(options))
        final_rows, final = connector.read_table("app.orders", second, dict(options))
        self.assertNotIn("incremental", final, "the copy did not finish here")
        original = sorted(row["id"] for row in final_rows if row["_informix_op"] == "r")

        replayed, _ = self._replayed_chunk(connector, options, second, final)
        delivered = sorted(row["id"] for row in replayed if row["_informix_op"] == "r")

        self.assertEqual(
            delivered,
            original,
            "replaying the copy's final range did not reproduce it",
        )
        # Nothing is left behind: the union of the three ranges is the table.
        self.assertEqual(max(delivered), max(row["id"] for row in bridge.rows))

    def test_copy_finishing_replay_pages_until_max_key(self):
        bridge = FakeBridge()
        bridge.rows = [{"id": index * 10, "value": str(index)} for index in range(1, 11)]
        connector = self.connector(bridge, **{"snapshot.page.size": "4"})
        options = {"snapshot.page.size": "4"}

        _, first = connector.read_table("app.orders", {}, dict(options))
        _, second = connector.read_table("app.orders", first, dict(options))
        _, final = connector.read_table("app.orders", second, dict(options))
        self.assertNotIn("incremental", final)

        # Grow the final committed key range beyond one page. JSON null must
        # remain distinguishable from an ordinary unbounded one-page read.
        bridge.rows.extend({"id": index, "value": f"late-{index}"} for index in range(81, 90))
        replayed, reached = self._replayed_chunk(connector, options, second, final)
        delivered = sorted(row["id"] for row in replayed if row["_informix_op"] == "r")

        self.assertEqual(delivered, list(range(81, 90)) + [90, 100])
        self.assertNotIn("incremental", reached)

    def test_a_first_batch_replayed_in_a_later_update_leaves_the_delete_floor(self):
        # The replay of an incremental copy's or a cdc_only start's first batch establishes
        # a newer boundary, but Spark goes on from the end it logged. Published as the delete
        # floor, that boundary started the delete flow above a delete made in between, and
        # the row stayed in the target. The floor stays the logged batch's.
        for mode in ("incremental", "cdc_only"):
            with self.subTest(mode=mode):
                bridge = FakeBridge()
                bridge.rows = [{"id": index * 10, "value": str(index)} for index in range(1, 11)]
                options = {"snapshot.mode": mode, "snapshot.page.size": "4"}
                pipeline = f"{uuid.UUID(int=31 if mode == 'cdc_only' else 32)}"

                def reader(update, bridge=bridge, pipeline=pipeline):
                    connector = self.connector(bridge, **{"snapshot.page.size": "4"})
                    connector.set_registration_scope(f"{pipeline}_@_{uuid.UUID(int=update)}")
                    connector.set_update_request("continue")
                    return connector

                _, end = reader(2).read_table("app.orders", {}, dict(options))
                self.assertEqual(end["commit_lsn"], "90")
                bridge.now = 130
                bridge.changes = [
                    {"op": "BEGIN", "tx_id": 7, "lsn": 101},
                    {"op": "DELETE", "tx_id": 7, "lsn": 102, "row": {"id": 10, "value": "1"}},
                    {"op": "COMMIT", "tx_id": 7, "lsn": 103},
                ]
                later = reader(3)
                replay_options = dict(options)
                list(
                    informix_module._replay_between_offsets(
                        {},
                        end,
                        lambda offset, later=later, replay_options=replay_options: later.read_table(
                            "app.orders", offset, replay_options
                        ),
                        replay_options,
                        later.options,
                    )
                )
                table = Table.parse(_table(), "demo")
                floor = later._read_immutable_head(
                    later._immutable_namespace(table, "delete-floor", pipeline)
                )
                self.assertEqual(floor["start_lsn"], "90")

                _, seeded = later.read_table_deletes("app.orders", {}, dict(options))
                self.assertEqual(seeded["commit_lsn"], "90")
                rows, _ = later.read_table_deletes("app.orders", seeded, dict(options))
                self.assertEqual([(row["id"], row["_informix_op"]) for row in rows], [(10, "d")])

    def test_an_auto_snapshot_resnapshot_replayed_later_leaves_the_delete_floor(self):
        # auto_snapshot replaced an expired checkpoint with a snapshot at 150, and the batch
        # was replayed in a later update, which resnapshots at 170. Spark goes on from 150:
        # published under the later update, 170 replaced the floor whatever its LSN and
        # started the delete flow above the deletes between. The floor stays the batch's.
        bridge = FakeBridge()
        bridge.minimum = 91
        bridge.now = 150
        pipeline = f"{uuid.UUID(int=34)}"

        def reader(update):
            connector = self.connector(bridge)
            connector.set_registration_scope(f"{pipeline}_@_{uuid.UUID(int=update)}")
            connector.set_update_request("continue")
            return connector

        checkpoint = _stream_offset(90)
        checkpoint["pipeline_scope"] = f"{pipeline}_@_{uuid.UUID(int=1)}"
        options = {"snapshot.mode": "auto_snapshot", "snapshot.page.size": "1"}
        _, end = reader(2).read_table("app.orders", checkpoint, dict(options))
        self.assertEqual(end["commit_lsn"], "150")
        bridge.now = 170
        later = reader(3)
        replay_options = dict(options)

        list(
            informix_module._replay_between_offsets(
                checkpoint,
                end,
                lambda offset: later.read_table("app.orders", offset, replay_options),
                replay_options,
                later.options,
            )
        )

        table = Table.parse(_table(), "demo")
        floor = later._read_immutable_head(
            later._immutable_namespace(table, "delete-floor", pipeline)
        )
        self.assertEqual(
            (floor["start_lsn"], floor["snapshot_scope"]),
            ("150", f"{pipeline}_@_{uuid.UUID(int=2)}"),
        )

    def test_a_mid_copy_replay_in_a_later_update_keeps_its_batchs_bound(self):
        # Rows from the cursor Spark logged up were deleted before a later update replayed
        # the batch. Its bound captured again fell below that cursor and ended the copy
        # short of it, failing the replay on every restart; it keeps the batch's bound.
        bridge = FakeBridge()
        bridge.rows = [{"id": index * 10, "value": str(index)} for index in range(1, 11)]
        options = {"snapshot.mode": "incremental", "snapshot.page.size": "4"}
        pipeline = "11111111-1111-1111-1111-111111111111"

        def reader(update):
            connector = self.connector(bridge, **{"snapshot.page.size": "4"})
            connector.set_registration_scope(f"{pipeline}_@_{update}")
            return connector

        first_update = reader("22222222-2222-2222-2222-222222222222")
        _, first = first_update.read_table("app.orders", {}, dict(options))
        _, second = first_update.read_table("app.orders", first, dict(options))
        self.assertEqual(second["incremental"]["last_pk"], [80])
        bridge.rows = [row for row in bridge.rows if row["id"] < 80]
        later = reader("33333333-3333-3333-3333-333333333333")
        replay_options = dict(options)

        replayed = list(
            informix_module._replay_between_offsets(
                first,
                second,
                lambda offset: later.read_table("app.orders", offset, replay_options),
                replay_options,
                later.options,
            )
        )

        self.assertEqual(
            sorted(row["id"] for row in replayed if row["_informix_op"] == "r"), [50, 60, 70]
        )

    def test_first_incremental_range_replay_uses_the_end_cursor(self):
        bridge = FakeBridge()
        bridge.rows = [{"id": index * 10, "value": str(index)} for index in range(1, 11)]
        connector = self.connector(bridge, **{"snapshot.page.size": "4"})
        options = {"snapshot.page.size": "4"}
        _, end = connector.read_table("app.orders", {}, dict(options))
        committed = end["incremental"]["last_pk"][0]

        bridge.rows.extend({"id": index, "value": f"late-{index}"} for index in range(1, 10))
        # Replaying start={} after cancellation establishes a fresh boundary.
        # It may be later than the end Spark planned for the abandoned attempt.
        bridge.now += 10

        class TriggerBase:
            pass

        Wrapped = _informix_available_now_base(TriggerBase)

        class LakeflowStreamReader(Wrapped):
            def __init__(inner):  # pylint: disable=no-self-argument
                inner.lakeflow_connect = connector
                inner.options = {"tableName": "app.orders", **options}

            def read(inner, start):  # pylint: disable=no-self-argument
                return connector.read_table("app.orders", start, dict(inner.options))

        reader = LakeflowStreamReader()
        replayed = list(reader.readBetweenOffsets({}, end))
        delivered = sorted(row["id"] for row in replayed if row["_informix_op"] == "r")

        self.assertEqual(max(delivered), committed)

    def test_retry_metadata_does_not_make_an_initial_replay_checkpointed(self):
        """A schema fallback retry is bookkeeping, not a source position.

        Production delete flows restarted with only this key in their start
        offset. A fresh CDC session legitimately selected a later boundary, but
        replay validation mistook the non-empty dict for a checkpoint and failed
        because the reached LSN was greater than Spark's planned end LSN.
        """

        bridge = FakeBridge()
        connector = self.connector(bridge)
        _, end = connector.read_table("app.orders", {}, {})
        bridge.now += 10

        class TriggerBase:
            pass

        Wrapped = _informix_available_now_base(TriggerBase)

        class LakeflowStreamReader(Wrapped):
            def __init__(inner):  # pylint: disable=no-self-argument
                inner.lakeflow_connect = connector
                inner.options = {"tableName": "app.orders"}

            def read(inner, start):  # pylint: disable=no-self-argument
                return connector.read_table("app.orders", start, dict(inner.options))

        reader = LakeflowStreamReader()

        replayed = list(reader.readBetweenOffsets({"schema_node_fallback_retry_count": 1}, end))

        self.assertEqual([row["id"] for row in replayed], [1, 2])

    def test_incremental_empty_table_completes_without_chunks(self):
        bridge = FakeBridge()
        bridge.rows = []
        connector = self.connector(bridge)

        rows, offset = connector.read_table("app.orders", {}, {})

        self.assertEqual(list(rows), [])
        self.assertEqual(offset["phase"], "stream")
        self.assertNotIn("incremental", offset)

    def test_the_snapshot_bound_is_captured_after_the_stream_boundary(self):
        # The invariant the whole fix rests on. max_pk must be read at or AFTER
        # the CDC start LSN, so a row above max_pk necessarily commits above the
        # start LSN and the change stream that begins there carries it.
        #
        # Invert the order and a row inserted in between sits above the key bound
        # (snapshot disowns it) and below the stream start (CDC never reaches it).
        # That is precisely how tw214 lost four rows: max_pk came from 22:41:58
        # while the boundary was published at 22:46:29.
        #
        # Both calls still happen, so only their ORDER carries the guarantee --
        # assert it directly, the way the chunk-LSN ordering test does.
        order: list[str] = []
        bridge = FakeBridge()
        bridge.rows = [{"id": index, "value": str(index)} for index in range(1, 5)]
        original_max = bridge.max_primary_key

        def recording_max(*args, **kwargs):
            order.append("max_pk")
            return original_max(*args, **kwargs)

        bridge.max_primary_key = recording_max
        connector = self.connector(bridge)
        original_publish = connector._publish_snapshot_boundary

        def recording_publish(*args, **kwargs):
            order.append("boundary")
            return original_publish(*args, **kwargs)

        connector._publish_snapshot_boundary = recording_publish

        connector.read_table("app.orders", {}, {"snapshot.page.size": "2"})

        self.assertIn("boundary", order, "no snapshot boundary was published")
        self.assertIn("max_pk", order, "the snapshot bound was never captured")
        self.assertLess(
            order.index("boundary"),
            order.index("max_pk"),
            "the snapshot key bound must be captured after the stream boundary, "
            "or rows inserted in between are owned by neither side",
        )

    def test_recapturing_a_foreign_bound_keeps_the_progress_cursor(self):
        # Only the BOUND is stale when a block comes from another update; the
        # cursor still names rows this destination holds. The framework discards
        # the offset when it truncates the table -- and a discarded offset takes
        # the whole incremental block with it, so that case arrives as start=None
        # and re-seeds from scratch. Resetting last_pk here would therefore
        # re-read a prefix that is still present, protecting nothing: measured as
        # a 5x throughput drop across restarts (+1.47M rows in one 10-minute
        # cycle against +180K in the next).
        bridge = FakeBridge()
        bridge.rows = [{"id": index, "value": str(index)} for index in range(1, 13)]

        first = self.connector(bridge, registration_scope="update-A")
        emitted, offset = first.read_table("app.orders", {}, {"snapshot.page.size": "4"})
        self.assertEqual(
            sorted(row["id"] for row in emitted if row["_informix_op"] == "r"),
            [1, 2, 3, 4],
        )
        self.assertEqual(offset["incremental"]["last_pk"], [4])

        second = self.connector(bridge, registration_scope="update-B")
        resumed_rows, resumed = second.read_table("app.orders", offset, {"snapshot.page.size": "4"})
        delivered = sorted(row["id"] for row in resumed_rows if row["_informix_op"] == "r")

        # The copy continues past the cursor rather than re-reading the prefix.
        self.assertEqual(
            delivered,
            [5, 6, 7, 8],
            "recapturing the bound also reset the cursor and re-read the prefix",
        )
        self.assertEqual(resumed["incremental"]["last_pk"], [8])

    def test_a_replayed_batch_that_recaptured_a_foreign_bound_copies_to_the_bound_it_had(self):
        # The batch took a bound from an earlier update and captured it again higher, then
        # copied past the old one. Replayed, it kept the start's old bound: a batch that
        # stopped inside the copy ended short of its cursor and failed every restart (7),
        # and one that finished the copy stopped at the old bound, its keys above never
        # copied.
        for page_size, expected in (("3", [3, 4, 5]), ("100", [3, 4, 5, 6, 7, 8])):
            with self.subTest(page_size=page_size):
                bridge = FakeBridge()
                bridge.rows = [{"id": index, "value": str(index)} for index in range(1, 5)]
                first = self.connector(bridge, registration_scope="update-A")
                _, start = first.read_table("app.orders", {}, {"snapshot.page.size": "2"})
                self.assertEqual(start["incremental"]["max_pk"], [4])
                bridge.rows += [{"id": index, "value": str(index)} for index in range(5, 9)]
                options = {"snapshot.page.size": page_size}
                second = self.connector(bridge, registration_scope="update-B")
                _, end = second.read_table("app.orders", start, dict(options))

                replaying = self.connector(bridge, registration_scope="update-C")
                self.assertEqual(self._replay_through(replaying, options, start, end), expected)

    def test_a_replayed_copy_step_that_missed_its_end_transaction_fails(self):
        # A copy step's end names the transaction its stream read consumed. A replay that
        # never saw it, a later commit crossing its bound, landed on the bound with none,
        # and the check that refuses that landing skipped copy steps: Spark committed the
        # end, and the transaction's rows were never read.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 5)]
        options = {
            "snapshot.mode": "incremental",
            "snapshot.page.size": "1",
            "max.records.per.batch": "1",
        }
        connector = self.connector(bridge, registration_scope="copy-step")
        _, start = connector.read_table("app.orders", {}, dict(options))
        bridge.now = 120
        later = [
            {"op": "BEGIN", "tx_id": 8, "lsn": 106},
            {"op": "INSERT", "tx_id": 8, "lsn": 107, "row": {"id": 10, "value": "y"}},
            {"op": "COMMIT", "tx_id": 8, "lsn": 110},
        ]
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 101},
            {"op": "INSERT", "tx_id": 7, "lsn": 102, "row": {"id": 9, "value": "x"}},
            {"op": "COMMIT", "tx_id": 7, "lsn": 105},
            *later,
        ]
        _, end = connector.read_table("app.orders", start, dict(options))
        self.assertEqual((end["commit_lsn"], end["tx_id"]), ("105", 7))
        self.assertIn("incremental", end)
        bridge.changes = later  # the replay never sees transaction 7

        replay = dict(options)
        with self.assertRaisesRegex(InformixError, "end transaction 7 at LSN 105"):
            list(
                informix_module._replay_between_offsets(
                    start,
                    end,
                    lambda offset: connector.read_table("app.orders", offset, replay),
                    replay,
                    connector.options,
                )
            )

    def test_a_foreign_scopes_snapshot_bound_is_not_reused(self):
        # Regression for the tw214 loss. A cancelled update published
        # max_pk=W0056332 at 22:41:58; the restart published a fresh, higher
        # initial_lsn at 22:46:29 and then ran the copy with the OLD key bound.
        # Rows inserted in between sat ABOVE the stale bound (so the snapshot
        # disowned them) and BELOW the new stream start (so CDC never reached
        # them) -- owned by neither, lost permanently.
        #
        # The invariant: max_pk must be captured at or after the CDC start LSN.
        # Then a row above max_pk necessarily commits above the start LSN and the
        # change stream carries it. Reusing another scope's bound inverts that.
        bridge = FakeBridge()
        bridge.rows = [{"id": index, "value": str(index)} for index in range(1, 9)]

        first = self.connector(bridge, registration_scope="update-A")
        _, offset = first.read_table("app.orders", {}, {"snapshot.page.size": "4"})
        stale = offset["incremental"]["max_pk"]
        self.assertEqual(stale, [8], "unexpected bound from the cancelled update")

        # The cancelled update's copy is discarded (a full refresh truncates the
        # destination) while its checkpoint survives. Rows arrive above the bound,
        # and the source LSN advances past the point that checkpoint recorded.
        for index in (9, 10, 11, 12):
            bridge.rows.append({"id": index, "value": f"late-{index}"})
        bridge.now += 50

        # A different update resumes that checkpoint. It must not adopt the bound.
        second = self.connector(bridge, registration_scope="update-B")
        rows, resumed = second.read_table("app.orders", offset, {"snapshot.page.size": "4"})
        list(rows)

        self.assertIn("incremental", resumed, "the copy should still be in progress")
        self.assertNotEqual(
            resumed["incremental"]["max_pk"],
            stale,
            "the restart reused the cancelled update's key bound",
        )
        self.assertEqual(
            resumed["incremental"]["max_pk"],
            [12],
            "the restart did not recapture the bound against its own boundary",
        )

    def test_provenance_survives_the_offsets_rewritten_scope_field(self):
        # The block carries its own ``scope`` stamp rather than relying on the
        # offset's ``pipeline_scope``, because _read_stream overwrites that field
        # with the *reading* scope on every batch (end["pipeline_scope"] =
        # pipeline_scope). An offset that has passed through one microbatch of a
        # new update therefore claims the new scope, so it could vouch for
        # itself. The stamp is written once, at capture, and never rewritten.
        bridge = FakeBridge()
        bridge.rows = [{"id": index, "value": str(index)} for index in range(1, 9)]

        first = self.connector(bridge, registration_scope="update-A")
        _, offset = first.read_table("app.orders", {}, {"snapshot.page.size": "4"})
        captured = offset["incremental"]["scope"]

        # Simulate the rewrite: the offset now advertises a different scope than
        # the one that captured the block, exactly as a resumed batch would.
        forged = dict(offset)
        forged["pipeline_scope"] = hashlib.sha256(b"update-B").hexdigest()[:32]

        self.assertEqual(
            forged["incremental"]["scope"],
            captured,
            "the capture stamp must not follow the offset's rewritten scope",
        )
        self.assertNotEqual(
            forged["incremental"]["scope"],
            forged["pipeline_scope"],
            "the forged offset should disagree with the capture stamp",
        )

        # Resuming under B must treat the bound as foreign, even though the
        # offset's own pipeline_scope field now says B.
        second = self.connector(bridge, registration_scope="update-B")
        self.assertTrue(
            second._incremental_bound_is_foreign(forged["incremental"]),
            "a bound whose offset was rewritten to the reading scope was trusted",
        )

    def test_an_ordinary_mid_copy_restart_still_resumes(self):
        # The guard must not turn every restart into a full re-copy: a microbatch
        # continuing within the SAME scope has valid provenance and must resume
        # from its cursor. Without this the fix trades data loss for re-reading
        # the whole table on each batch.
        bridge = FakeBridge()
        bridge.rows = [{"id": index, "value": str(index)} for index in range(1, 13)]
        connector = self.connector(bridge, registration_scope="steady")
        options = {"snapshot.page.size": "4"}

        first_rows, offset = connector.read_table("app.orders", {}, dict(options))
        self.assertEqual(
            sorted(row["id"] for row in first_rows if row["_informix_op"] == "r"),
            [1, 2, 3, 4],
        )

        second_rows, offset = connector.read_table("app.orders", offset, dict(options))
        resumed_ids = sorted(row["id"] for row in second_rows if row["_informix_op"] == "r")

        self.assertEqual(
            resumed_ids,
            [5, 6, 7, 8],
            "a same-scope restart re-read the prefix instead of resuming",
        )

    def test_incremental_boundary_is_consumed_by_delete_reader(self):
        upsert = self.connector(registration_scope="inc-shared")
        upsert.read_table("app.orders", {}, {})

        deletes = self.connector(registration_scope="inc-shared")
        rows, offset = deletes.read_table_deletes("app.orders", {}, {})

        self.assertEqual(list(rows), [])
        self.assertEqual(offset["phase"], "stream")
        self.assertEqual(offset["commit_lsn"], "90")

    def _datetime_bridge(self, qualifier):
        bridge = FakeBridge()
        # id becomes a DATETIME primary key with the given packed qualifier.
        bridge.tables[0]["columns"][0].update({"type_name": "DATETIME", "length": qualifier})
        from datetime import datetime as _dt

        bridge.rows = [
            {"id": _dt(2026, 1, 1, 0, 0, 0), "value": "a"},
            {"id": _dt(2026, 6, 15, 12, 30, 0), "value": "b"},
        ]
        # Simulate the order-preserving string cast Informix would apply.
        bridge.chunk_key_fn = lambda key, value: value.isoformat()
        return bridge

    def test_year_anchored_datetime_key_chunks_as_string(self):
        # 0x000f == YEAR TO FRACTION(5): order-preserving, so incremental
        # chunking proceeds via a string cast instead of falling back.
        bridge = self._datetime_bridge(0x000F)
        connector = self.connector(bridge, **{"snapshot.mode": "incremental"})

        rows, offset = self._drain(connector, {"snapshot.page.size": "1"})

        self.assertEqual([row["value"] for row in rows], ["a", "b"])
        # Emitted rows carry the real DATETIME value, never the helper alias.
        self.assertTrue(all("__chunk_id" not in row for row in rows))
        self.assertTrue(all(row["_informix_op"] == "r" for row in rows))
        self.assertNotIn("incremental", offset)

    def test_hour_anchored_datetime_key_chunks_as_string(self):
        # 0x060a == HOUR TO SECOND (TIME-of-day). Casting in its own qualifier
        # yields fixed-width HH:MM:SS text, a stable order, so it chunks
        # incrementally rather than falling back.
        from datetime import time as _t

        bridge = self._datetime_bridge(0x060A)
        bridge.rows = [
            {"id": _t(9, 29, 9), "value": "a"},
            {"id": _t(17, 5, 0), "value": "b"},
        ]
        bridge.chunk_key_fn = lambda key, value: value.isoformat()
        connector = self.connector(bridge, **{"snapshot.mode": "incremental"})

        rows, offset = self._drain(connector, {"snapshot.page.size": "1"})

        self.assertEqual([row["value"] for row in rows], ["a", "b"])
        self.assertTrue(all("__chunk_id" not in row for row in rows))
        self.assertNotIn("incremental", offset)

    def test_composite_key_with_datetime_and_scalar_chunks(self):
        # Composite key: a DATE-like DATETIME column followed by a string
        # column (the tw221 shape). Both are chunked lexicographically.
        from datetime import datetime as _dt

        bridge = FakeBridge()
        bridge.tables[0]["columns"][0].update(
            {"type_name": "DATETIME", "length": 0x060F}  # HOUR TO FRACTION(5)
        )
        bridge.tables[0]["primary_keys"] = ["id", "value"]
        bridge.rows = [
            {"id": _dt(2017, 5, 30, 9, 29, 9), "value": "C0174895"},
            {"id": _dt(2017, 5, 30, 9, 29, 9), "value": "C0174896"},
            {"id": _dt(2018, 1, 1, 10, 0, 0), "value": "A0000001"},
        ]
        # Only the DATETIME key column is cast; the scalar key compares natively.
        bridge.chunk_key_fn = lambda key, value: value.strftime("%H:%M:%S.00000")
        connector = self.connector(bridge, **{"snapshot.mode": "incremental"})

        rows, offset = self._drain(connector, {"snapshot.page.size": "1"})

        self.assertEqual(len(rows), 3)
        self.assertTrue(all("__chunk_id" not in row for row in rows))
        self.assertTrue(all("__chunk_value" not in row for row in rows))
        self.assertNotIn("incremental", offset)

    def test_malformed_datetime_qualifier_is_rejected_before_chunking(self):
        # A malformed DATETIME qualifier (0x0105, non-field start nibble) is not
        # materializable, and as the key the column can't be left out, so it fails
        # discovery well before the chunk gate is consulted -- it never reaches the
        # string-cast fallback path.
        bridge = self._datetime_bridge(0x0105)
        connector = self.connector(bridge, **{"snapshot.mode": "incremental"})

        with self.assertRaisesRegex(InformixError, "cannot materialize"):
            connector.read_table("app.orders", {}, {})

    def test_datetime_as_string_option_off_falls_back(self):
        bridge = self._datetime_bridge(0x000F)
        connector = self.connector(
            bridge,
            **{
                "snapshot.mode": "incremental",
                "snapshot.incremental.datetime.as.string": "false",
            },
        )

        with self.assertLogs(
            informix_modules.LOGGER,
            level="INFO",
        ) as logs:
            _, offset = connector.read_table("app.orders", {}, {})

        self.assertNotIn("incremental", offset)
        self.assertTrue(
            any("falling back to the blocking" in line for line in logs.output),
            logs.output,
        )

    def test_offset_v10_incremental_block_round_trips(self):
        bridge = FakeBridge()
        connector = self.connector(bridge, **{"snapshot.page.size": "1"})

        _, offset = connector.read_table("app.orders", {}, {"snapshot.page.size": "1"})

        json.dumps(offset)  # must be JSON-serializable for the framework
        self.assertEqual(offset["version"], _OFFSET_VERSION)
        self.assertEqual(_validated_offset(offset), offset)

    def test_offset_incremental_requires_stream_phase(self):
        offset = _stream_offset(90)
        offset["phase"] = "snapshot"
        offset["snapshot_lsn"] = "90"
        offset["snapshot"] = {"last_pk": [1], "page_index": 0}
        offset["incremental"] = {"started": True, "last_pk": [1], "max_pk": [2], "done": False}

        with self.assertRaisesRegex(ValueError, "requires the stream phase"):
            _validated_offset(offset)

    def _copy_log(self, source, options, scope, random, connection=None):
        """Read a change-log copy of ``source`` to its end as Spark would, and return its rows
        in order. Batches are replayed at random, the first one too, and must give the rows
        they gave; the reader is started afresh at random. Every staged page is gone after.
        ``connection`` adds connection options."""
        connection = connection or {}
        connectors = [self.connector(source, registration_scope=scope, **connection)]
        offset, rows, quiet = {}, [], 0
        for _ in range(400):
            start = offset
            batch, offset = connectors[-1].read_table("app.orders", start, options)
            batch = list(batch)
            if random.random() < 0.25:
                replayed = informix_module._replay_between_offsets(
                    start,
                    offset,
                    lambda at: connectors[-1].read_table("app.orders", at, options),
                    options,
                    {},
                )
                # The same rows; read in several polls, its chunk can come before the rest.
                self.assertCountEqual(list(replayed), batch)
            if random.random() < 0.15:
                connectors.append(self.connector(source, registration_scope=scope, **connection))
            rows += batch
            quiet = 0 if batch or start != offset or source.left or source.pending else quiet + 1
            if quiet == 3:
                for connector in connectors:
                    connector.close()
                pages = os.path.join(self._shared_state.name, "**", "page-*")
                self.assertEqual(glob.glob(pages, recursive=True), [])
                return rows
        self.fail("the copy and its stream did not settle")

    @staticmethod
    def _history_fault(source, rows):
        """Why ``rows``, by key in log order, are not a history of ``source``'s table that holds
        and gives its final rows: a row only where there is none (``r``, ``c``, and a ``u``
        moving a row to its key), a change only to the row there; else None."""
        moved = {
            record["lsn"]
            for before, record in zip(source.log, source.log[1:])
            if record["op"] == "AFTER_UPDATE" and before["row"]["id"] != record["row"]["id"]
        }
        state = {}
        for row in sorted(
            rows, key=lambda row: (row["_informix_commit_lsn"], row["_informix_change_lsn"])
        ):
            key, op = row["id"], row["_informix_op"]
            fresh = op in "rc" or op == "u" and int(row["_informix_change_lsn"]) in moved
            if fresh == (key in state) or op == "d" and state[key] != row["value"]:
                return row
            if op == "d":
                del state[key]
            else:
                state[key] = row["value"]
        final = {row["id"]: row["value"] for row in source.rows}
        return None if state == final else (state, final)

    def test_a_keyed_change_log_copy_judges_spilled_transactions_as_it_judges_others(self):
        # Every transaction of two changes or more spilled (cdc.spill.records 1, pages of
        # two records), each a batch of its own served from its pages: the copy's stream
        # judges their pages as it judges records in memory, through replays and restarts,
        # and the log is still a history of the table.
        judge = informix_module._judge_spilled_pages
        judged = []

        def counted(*args, **kwargs):
            parts = judge(*args, **kwargs)
            judged.append(sum(len(part.get("judged") or {}) for part in parts))
            return parts

        for seed in range(60):
            random = random_module.Random(9100 + seed)
            source = _CopySource(random)
            options = {
                "append.only.ingestion": "true",
                "snapshot.mode": "incremental",
                "snapshot.page.size": str(random.choice([2, 3, 5])),
                "max.records.per.batch": str(random.choice([1, 4, 100])),
            }
            with (
                mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2),
                mock.patch.object(informix_module, "_judge_spilled_pages", side_effect=counted),
            ):
                rows = self._copy_log(
                    source, options, f"spilled-{seed}", random, {"cdc.spill.records": "1"}
                )
            self.assertIsNone(self._history_fault(source, rows), f"seed {seed}")
        # Spilled transactions were judged from their pages, and some pages held what the
        # copy held.
        self.assertGreater(len(judged), 50)
        self.assertGreater(sum(judged), 10)

    def test_a_copy_of_a_table_empty_at_its_bound_judges_the_boundary_page_too(self):
        # The boundary is its log page's start, so the stream reads again what committed on
        # that page before the snapshot. A copy keeps a window for it (number -1); one of a
        # table empty at its bound let it go, and the log held the update of a row deleted
        # before the copy began, a change to a row it never had.
        source = _CopySource(random_module.Random(5), transactions=0)
        page = 2048
        source.rows = []
        source.log = [
            {"op": "BEGIN", "tx_id": 1, "lsn": page + 2},
            {"op": "BEFORE_UPDATE", "tx_id": 1, "lsn": page + 3, "row": {"id": 7, "value": "a"}},
            {"op": "AFTER_UPDATE", "tx_id": 1, "lsn": page + 4, "row": {"id": 7, "value": "b"}},
            {"op": "COMMIT", "tx_id": 1, "lsn": page + 5, "timestamp": source.clock},
            {"op": "BEGIN", "tx_id": 2, "lsn": page + 6},
            {"op": "DELETE", "tx_id": 2, "lsn": page + 7, "row": {"id": 7, "value": "b"}},
            {"op": "COMMIT", "tx_id": 2, "lsn": page + 8, "timestamp": source.clock + 1},
        ]
        source.lsn, source.tx_id = page + 10, 2
        options = {"append.only.ingestion": "true", "snapshot.mode": "incremental"}
        rows = self._copy_log(source, options, "empty-at-bound", random_module.Random(5))
        self.assertIsNone(self._history_fault(source, rows))

    def test_a_keyed_change_log_copied_incrementally_holds_each_change_once(self):
        # On the append path nothing merges what an incremental copy and the stream both hold:
        # a change to a key the copy had not read yet was in its chunk and in the stream, and
        # one made while its chunk read it could be either. The copy now follows the stream.
        # The source commits at random between every call, and while a chunk reads; batches
        # are replayed, and the reader restarted. The log must be a history of the table.
        judged = []
        copied = informix_module.InformixLakeflowConnect._drop_copied_changes

        def judge(connector, table, copy, options, transactions):
            kept, marks = copied(connector, table, copy, options, transactions)
            judged.append(any(marks[-1].values()))
            return kept, marks

        def unfiltered(connector, table, copy, options, transactions):
            # As the merged copy does: every change goes on.
            return transactions, [{window[0]: {} for window in copy["windows"]}] * (
                len(transactions) + 1
            )

        overlapped = 0
        for seed in range(60):
            for filtered in (judge, unfiltered):
                random = random_module.Random(9100 + seed)
                source = _CopySource(random)
                options = {
                    "append.only.ingestion": "true",
                    "snapshot.mode": "incremental",
                    "snapshot.page.size": str(random.choice([2, 3, 5])),
                    "max.records.per.batch": str(random.choice([1, 4, 100])),
                }
                with mock.patch.object(
                    informix_module.InformixLakeflowConnect, "_drop_copied_changes", filtered
                ):
                    rows = self._copy_log(source, options, f"{filtered.__name__}-{seed}", random)
                fault = self._history_fault(source, rows)
                if filtered is judge:
                    self.assertIsNone(fault, f"seed {seed}")
                else:
                    overlapped += fault is not None
        # Without the filter the log is no history of the table; with it, keys were judged
        # by the rows their chunks staged.
        self.assertGreater(overlapped, 40)
        self.assertGreater(sum(judged), 10)

    def test_a_spilled_transaction_during_a_copy_stays_on_its_pages(self):
        # A batch holding a transaction past cdc.spill.records is served from its pages. With
        # a chunk added, the copy listed the transaction's rows onto the driver whole; the
        # chunk now waits for the next batch.
        connector = self.connector(FakeBridge())
        table = connector._table("app.orders", {})
        tx = informix_module.CommittedTransaction(7, 106, 110, 110, (), None, ())
        spilled = informix_module._SpilledRows(
            lambda *args: None, [], tx, table, {}, deletes=False, tombstones=False, encoding="x"
        )
        checkpoint = _incremental_reader_offset(90)
        checkpoint["incremental"].update(done=False, max_pk=[9], last_pk=[1])
        with (
            mock.patch.object(
                connector, "_read_stream", return_value=(spilled, _stream_offset(110))
            ),
            mock.patch.object(connector, "_next_incremental_chunk") as chunk,
        ):
            rows, reached = connector._read_incremental_step(table, checkpoint, {})
        self.assertIs(rows, spilled)
        chunk.assert_not_called()
        self.assertEqual(reached["incremental"]["last_pk"], [1])
        self.assertEqual(reached["commit_lsn"], "110")

    def test_a_change_log_with_no_snapshot_mode_copies_incrementally_if_it_has_a_key(self):
        # Unset, a change log with a key takes incremental, as a merged table does, its copy
        # following the stream; one without a key takes initial.
        options = {"append.only.ingestion": "true"}
        source = _CopySource(random_module.Random(3), transactions=0)
        connector = self.connector(source, registration_scope="keyed-default")
        rows, offset = connector.read_table("app.orders", {}, options)
        rows = list(rows)
        self.assertTrue(offset["incremental"]["exact"])
        self.assertTrue(rows and all(row["_informix_op"] == "r" for row in rows))
        self.assertEqual(
            connector._table_snapshot_mode(Table.parse(_table(), "demo"), options), "incremental"
        )
        keyless = Table.parse(_table(primary_keys=()), "demo")
        self.assertEqual(connector._table_snapshot_mode(keyless, {}), "initial")

    def test_the_first_batch_of_an_empty_tables_copy_replays_a_finished_copy(self):
        # An empty table's copy is finished as it is seeded (no max_pk), so a spilled
        # transaction after the seed is not judged. Its first batch replayed set the copy
        # going again, done False, and the same transaction was refused (494) on every replay.
        source = _CopySource(random_module.Random(3), transactions=0)
        source.rows = []
        options = {"append.only.ingestion": "true", "snapshot.mode": "incremental"}
        connector = self.connector(source, registration_scope="empty-copy")
        rows, end = connector.read_table("app.orders", {}, options)
        self.assertEqual(list(rows), [])
        self.assertTrue(end["incremental"]["exact"] and end["incremental"]["done"])

        later = self.connector(source, registration_scope="empty-copy")
        judged = []
        real = later._read_incremental_step

        def step(table, checkpoint, step_options):
            judged.append(checkpoint["incremental"]["done"])
            return real(table, checkpoint, step_options)

        with mock.patch.object(later, "_read_incremental_step", side_effect=step):
            replayed = informix_module._replay_between_offsets(
                {}, end, lambda at: later.read_table("app.orders", at, options), options, {}
            )
            self.assertEqual(list(replayed), [])

        self.assertEqual(judged, [True])

    def test_a_keyed_change_log_accepts_incremental_and_a_keyless_one_does_not(self):
        connector = self.connector(FakeBridge())
        keyed = Table.parse(_table(), "demo")
        options = {"append.only.ingestion": "true", "snapshot.mode": "incremental"}
        connector._check_table_read_options(keyed, options)
        keyless = Table.parse(_table(primary_keys=()), "demo")
        with self.assertRaisesRegex(ValueError, "incremental when it has a key"):
            connector._check_table_read_options(keyless, {"snapshot.mode": "incremental"})

    def test_registration_refuses_a_zero_boundary_and_a_snapshot_only_migration(self):
        # Both passed registration and failed only once the pipeline ran: a boundary of 0
        # (266, as no log position), and table.migration on a table with nothing to stream
        # (208 on the first batch).
        connector = self.connector(FakeBridge())
        keyed = Table.parse(_table(), "demo")
        for value, ok in (("0", False), ("1", True)):
            with self.subTest(boundary=value):
                options = {
                    "snapshot.source": "/Volumes/main/s/v/extract",
                    "snapshot.boundary.lsn": value,
                    "snapshot.mode": "initial",
                }
                if ok:
                    connector._check_table_read_options(keyed, options)
                else:
                    with self.assertRaisesRegex(ValueError, "above 0"):
                        connector._check_table_read_options(keyed, options)
        raw = _table()
        raw["columns"].append(
            {"name": "doc", "type_name": "BLOB", "nullable": True, "cdc_supported": False}
        )
        snapshot_only = Table.parse(raw, "demo")
        self.assertFalse(informix_module._cdc_capable(snapshot_only))
        with self.assertRaisesRegex(ValueError, "table.migration requires a CDC-capable"):
            connector._check_table_read_options(snapshot_only, {"table.migration": "true"})

    def test_a_keyed_change_log_with_no_key_to_follow_by_copies_as_initial_does(self):
        # A copy that follows the stream pages by a NOT NULL key of the table's own that the
        # index-ordered snapshot can page by too. Otherwise the table takes the snapshot
        # initial takes: a cursor read here, and the key-paged one with a warning for a filter.
        options = {"append.only.ingestion": "true", "snapshot.mode": "incremental"}
        cases = (
            ((), {"snapshot.scan": "cursor"}, False),
            (("id",), {"snapshot.filter": "id > 0"}, True),
        )
        for paged, extra, warned in cases:
            source = _CopySource(random_module.Random(5), transactions=0)
            connector = self.connector(source, registration_scope=str(extra))
            with informix_modules.patched_loggers("warning") as warning:
                rows, offset = self._drain(connector, {**options, **extra})
            self.assertEqual(
                sorted(row["id"] for row in rows), sorted(row["id"] for row in source.rows)
            )
            self.assertNotIn("incremental", offset)
            self.assertEqual(source.snapshot_primary_keys, [paged])
            self.assertEqual(
                any(
                    "without following its changes" in str(call) for call in warning.call_args_list
                ),
                warned,
            )

    def test_a_keyed_change_log_copy_judges_a_spilled_transaction_as_one_in_memory(self):
        # A transaction over cdc.spill.records committed while the copy ran was refused
        # (494): its changes were on staged pages, not here to judge one by one. Its pages
        # are now judged in log order as an in-memory transaction's records are, and each
        # page's shaping leaves out what the copy holds: the same rows, and the same marks.
        connector = self.connector(FakeBridge(), registration_scope="spill-judge")
        table = Table.parse(_table(), "demo")
        copy = {
            "max_pk": [9],
            "last_pk": [3],
            "done": False,
            "boundary_lsn": "100",
            "exact": ["s" * 32, "t" * 32],
            "windows": [],
        }
        raw = [{"op": "BEGIN", "tx_id": 7, "lsn": 101}]
        for op, *rows in (
            # Keys 4 to 9 are the copy's still: changes to them are its own.
            ("INSERT", {"id": 2, "value": "a"}),
            ("INSERT", {"id": 5, "value": "a"}),
            ("UPDATE", {"id": 5, "value": "a"}, {"id": 5, "value": "b"}),
            # A key change out of the copy's keys (5 to 12), and one into them (2 to 6).
            ("UPDATE", {"id": 5, "value": "b"}, {"id": 12, "value": "b"}),
            ("UPDATE", {"id": 2, "value": "a"}, {"id": 6, "value": "a"}),
            ("DELETE", {"id": 12, "value": "b"}),
        ):
            for image, row in zip(
                ("BEFORE_UPDATE", "AFTER_UPDATE") if op == "UPDATE" else (op,), rows
            ):
                raw.append({"op": image, "tx_id": 7, "lsn": raw[-1]["lsn"] + 1, "row": row})
        raw.append({"op": "COMMIT", "tx_id": 7, "lsn": 150, "timestamp": 1_700_000_000})
        capture = informix_module._capture_descriptor(table)
        (in_memory,) = informix_module._transaction_batch(raw)[0]
        with mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2):
            spill = connector._cdc_spill([capture])
            spill.threshold = 1
            paged = _spill_poll_records(raw, spill, capture["logical_identity"])
        (spilled,) = informix_module._transaction_batch(paged)[0]
        self.assertEqual((len(spilled.records), spilled.spilled[0]["pages"]), (0, 5))
        kept, marks = connector._drop_copied_changes(table, copy, {}, [in_memory])
        judged, judged_marks = connector._drop_copied_changes(table, copy, {}, [spilled])
        self.assertEqual(judged_marks, marks)
        options = {"append.only.ingestion": "true"}
        shape = {"deletes": False, "tombstones": True, "encoding": "utf-8"}
        expected = [
            informix_module._coerce_variable_decimal_values(row, table, options)
            for row in informix_module._project_transaction(
                kept[0], table, options=options, **shape
            )
        ]
        self.assertEqual(
            [(row["id"], row["_informix_op"]) for row in expected],
            [(2, "c"), (12, "c"), (2, "d"), (12, "d")],
        )
        rows = informix_module._SpilledRows(
            connector._stream_staged_page_for,
            list(judged[0].spilled),
            judged[0],
            table,
            options,
            **shape,
        )
        self.assertEqual(list(rows), expected)
        # As executors serve it: each page's descriptor carries its own page's actions only.
        descriptors = rows.descriptors({})
        self.assertTrue(all("judged" not in descriptor["part"] for descriptor in descriptors))
        served = [
            row
            for descriptor in descriptors
            for row in informix_module._spilled_page_rows(
                connector._stream_staged_page_for,
                descriptor["part"],
                descriptor["page_index"],
                descriptor["tx"],
                table,
                options,
                judged=descriptor["judged"],
                **shape,
            )
        ]
        self.assertEqual(served, expected)
        # A finished copy with no window open leaves the stream's changes alone, pages unread.
        finished = {**copy, "done": True}
        self.assertEqual(
            connector._drop_copied_changes(table, finished, {}, [spilled])[0], [spilled]
        )

    def test_a_copy_judges_only_the_transactions_its_batch_can_take(self):
        # The stream judged every transaction its poll returned, those past the batch's bound
        # too, by the copy as the batch began: a spilled one committed after the end of the
        # batch that finished the copy failed it (494), and its every replay. One past the
        # bound goes on unjudged, its pages unread; within it, its pages are judged.
        connector = self.connector(FakeBridge())
        table = Table.parse(_table(), "demo")
        copy = {
            "max_pk": [9],
            "last_pk": [3],
            "done": False,
            "boundary_lsn": "100",
            "exact": ["s" * 32, "t" * 32],
            "windows": [],
        }
        part = {"op": "SPILLED", "identity": table.native_identity, "table": table.identity}
        later = informix_module.CommittedTransaction(7, 260, 300, 260, (), spilled=(part,))
        within = informix_module.CommittedTransaction(6, 140, 150, 140, ())
        judged = []

        def judge(read_page, tx, parts, *args):
            judged.append(tx.tx_id)
            return parts

        with (
            mock.patch.object(informix_module, "_record_matches", return_value=True),
            mock.patch.object(informix_module, "_judge_spilled_pages", side_effect=judge),
        ):
            kept, marks = connector._judge_copied_changes(table, copy, {}, [within, later], 200)
            self.assertEqual((kept, len(marks), judged), ([within, later], 2, []))
            kept, marks = connector._judge_copied_changes(table, copy, {}, [within, later], None)
        self.assertEqual((kept[0], len(marks), judged), (within, 3, [7]))
        self.assertEqual((kept[1].tx_id, kept[1].spilled), (7, (part,)))

    def test_a_copy_judges_a_staged_row_holding_a_nan_as_the_row_it_is(self):
        # NaN is not equal to itself in Python, so a staged row with a NaN fitted neither
        # image of the change that made it, and the window failed (493) once it closed.
        connector = self.connector(FakeBridge())
        raw = _table()
        raw["columns"].append({"name": "score", "type_name": "FLOAT", "nullable": True})
        table = Table.parse(raw, "demo")
        nan = float("nan")
        held = {"id": 1, "value": "a", "score": nan}
        copy = {
            "max_pk": [9],
            "last_pk": [9],
            "done": True,
            "boundary_lsn": "100",
            "exact": ["s" * 32, "t" * 32],
            "windows": [[0, None, None, "100", "300"]],
        }
        record = {
            "op": "UPDATE",
            "tx_id": 7,
            "lsn": 200,
            "table": table.identity,
            "identity": table.native_identity,
            "before": dict(held),
            "after": {"id": 1, "value": "b", "score": nan},
        }
        tx = informix_module.CommittedTransaction(7, 150, 200, 150, (record,))
        page = {"rows": informix_module._encode_snapshot_stage_value([held])}
        with (
            mock.patch.object(connector, "_read_snapshot_stage_page_record", return_value=page),
            mock.patch.object(informix_module, "_record_matches", return_value=True),
        ):
            kept, marks = connector._drop_copied_changes(table, copy, {}, [tx])
        # The chunk read the key before this change: the change is the stream's to land.
        self.assertEqual([t.records for t in kept], [(record,)])
        self.assertEqual(list(marks[-1][0].values()), [1])

    def test_a_finished_copy_judges_a_spilled_transaction_an_open_window_holds(self):
        # The copy is done but a window is still open: its chunk, read ahead of the stream,
        # holds the changes committed before the window, which the stream drops record by
        # record. A spilled transaction from before or during the window is judged so page by
        # page; one after every open window is the stream's alone, its pages unread.
        connector = self.connector(FakeBridge())
        table = Table.parse(_table(), "demo")
        copy = {
            "max_pk": [9],
            "last_pk": [9],
            "done": True,
            "boundary_lsn": "100",
            "exact": ["s" * 32, "t" * 32],
            "windows": [[0, None, None, "200", "300"]],
        }
        part = {"op": "SPILLED", "identity": table.native_identity, "table": table.identity}

        def spilled(commit_lsn):
            return informix_module.CommittedTransaction(
                7, 100, commit_lsn, 100, (), spilled=(part,)
            )

        judged = []
        with (
            mock.patch.object(informix_module, "_record_matches", return_value=True),
            mock.patch.object(
                informix_module,
                "_judge_spilled_pages",
                side_effect=lambda _read, tx, parts, *_: judged.append(tx.commit_lsn) or parts,
            ),
        ):
            for commit_lsn in (150, 200, 250, 300, 301):
                connector._drop_copied_changes(table, copy, {}, [spilled(commit_lsn)])
            after = spilled(301)
            kept, _marks = connector._drop_copied_changes(table, copy, {}, [after])
        self.assertEqual(judged, [150, 200, 250, 300])
        self.assertIs(kept[0], after)

    def test_all_dropped_and_compact_spilled_pages_avoid_descriptor_bloat_and_reads(self):
        # Fully dropped pages encode as "all", skip executor descriptors and Volume reads;
        # majority-dropped pages use a compact "keep" complement; untouched pages omit
        # "judged" completely; legacy LSN-keyed judged dicts remain readable.
        connector = self.connector(FakeBridge(), registration_scope="compact-spill")
        table = Table.parse(_table(), "demo")
        capture = informix_module._capture_descriptor(table)
        copy = {
            "max_pk": [9],
            "last_pk": [3],
            "done": False,
            "boundary_lsn": "100",
            "exact": ["s" * 32, "t" * 32],
            "windows": [],
        }
        # 1. All-dropped 6-record / 3-page transaction (keys 4..9 belong to copy).
        all_drop_raw = [{"op": "BEGIN", "tx_id": 11, "lsn": 101}]
        for idx in range(6):
            all_drop_raw.append(
                {
                    "op": "INSERT",
                    "tx_id": 11,
                    "lsn": 102 + idx,
                    "row": {"id": 4 + idx, "value": "x"},
                }
            )
        all_drop_raw.append({"op": "COMMIT", "tx_id": 11, "lsn": 120, "timestamp": 1_700_000_000})
        with mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2):
            spill = connector._cdc_spill([capture])
            spill.threshold = 1
            paged = _spill_poll_records(all_drop_raw, spill, capture["logical_identity"])
        (tx_all_drop,) = informix_module._transaction_batch(paged)[0]
        judged, _ = connector._drop_copied_changes(table, copy, {}, [tx_all_drop])
        self.assertEqual(judged[0].spilled[0]["judged"], {"0": "all", "1": "all", "2": "all"})

        reads = []
        rows = informix_module._SpilledRows(
            lambda *a, **k: reads.append(a) or connector._stream_staged_page_for(*a, **k),
            list(judged[0].spilled),
            judged[0],
            table,
            {"append.only.ingestion": "true"},
            deletes=False,
            tombstones=True,
            encoding="utf-8",
        )
        self.assertEqual(rows.descriptors({}), [])
        self.assertEqual(list(rows), [])
        self.assertEqual(reads, [])

        # 2. Untouched transaction (all keys > max_pk): no "judged" attached, tx unchanged.
        kept_raw = [
            {"op": "BEGIN", "tx_id": 12, "lsn": 130},
            {"op": "INSERT", "tx_id": 12, "lsn": 131, "row": {"id": 20, "value": "k"}},
            {"op": "INSERT", "tx_id": 12, "lsn": 132, "row": {"id": 21, "value": "k"}},
            {"op": "COMMIT", "tx_id": 12, "lsn": 135, "timestamp": 1_700_000_001},
        ]
        with mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2):
            spill2 = connector._cdc_spill([capture])
            spill2.threshold = 1
            paged2 = _spill_poll_records(kept_raw, spill2, capture["logical_identity"])
        (tx_kept,) = informix_module._transaction_batch(paged2)[0]
        judged_kept, _ = connector._drop_copied_changes(table, copy, {}, [tx_kept])
        self.assertIs(judged_kept[0], tx_kept)
        self.assertNotIn("judged", judged_kept[0].spilled[0])

        # 3. Majority-dropped page (3 of 4 dropped) uses compact "keep" complement + indices,
        # and legacy LSN-keyed judged dicts still work in _spilled_page_rows.
        mixed_raw = [
            {"op": "BEGIN", "tx_id": 13, "lsn": 140},
            {"op": "INSERT", "tx_id": 13, "lsn": 141, "row": {"id": 5, "value": "d"}},
            {"op": "INSERT", "tx_id": 13, "lsn": 142, "row": {"id": 6, "value": "d"}},
            {"op": "INSERT", "tx_id": 13, "lsn": 143, "row": {"id": 7, "value": "d"}},
            {"op": "INSERT", "tx_id": 13, "lsn": 144, "row": {"id": 20, "value": "k"}},
            {"op": "COMMIT", "tx_id": 13, "lsn": 145, "timestamp": 1_700_000_002},
        ]
        with mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 4):
            spill3 = connector._cdc_spill([capture])
            spill3.threshold = 1
            paged3 = _spill_poll_records(mixed_raw, spill3, capture["logical_identity"])
        (tx_mixed,) = informix_module._transaction_batch(paged3)[0]
        judged_mixed, _ = connector._drop_copied_changes(table, copy, {}, [tx_mixed])
        self.assertEqual(judged_mixed[0].spilled[0]["judged"]["0"], {"idx": True, "keep": [3]})
        legacy_rows = list(
            informix_module._spilled_page_rows(
                connector._stream_staged_page_for,
                tx_mixed.spilled[0],
                0,
                (13, 140, 145, 140, 1_700_000_002),
                table,
                {"append.only.ingestion": "true"},
                judged={"drop": [141, 142, 143], "insert": [], "delete": []},
                deletes=False,
                tombstones=True,
                encoding="utf-8",
            )
        )
        self.assertEqual([r["id"] for r in legacy_rows], [20])

    def test_unconsumed_spilled_transactions_are_not_judged_until_their_own_batch(self):
        # When an in-memory tx precedes two spilled transactions in one poll, batch 1 emits
        # only the in-memory tx and must NOT download/judge either spilled tx; batch 2 judges
        # only spilled tx 1; batch 3 judges only spilled tx 2.
        bridge = FakeBridge()
        bridge.now = 500
        connector = self.connector(bridge, registration_scope="lazy-spill")
        table = Table.parse(_table(), "demo")
        capture = informix_module._capture_descriptor(table)
        raw = [
            {"op": "BEGIN", "tx_id": 1, "lsn": 101},
            {"op": "INSERT", "tx_id": 1, "lsn": 102, "row": {"id": 20, "value": "m"}},
            {"op": "COMMIT", "tx_id": 1, "lsn": 110, "timestamp": 1_700_000_000},
            {"op": "BEGIN", "tx_id": 2, "lsn": 115},
            {"op": "INSERT", "tx_id": 2, "lsn": 116, "row": {"id": 5, "value": "d1"}},
            {"op": "INSERT", "tx_id": 2, "lsn": 117, "row": {"id": 21, "value": "s1"}},
            {"op": "COMMIT", "tx_id": 2, "lsn": 120, "timestamp": 1_700_000_001},
            {"op": "BEGIN", "tx_id": 3, "lsn": 125},
            {"op": "INSERT", "tx_id": 3, "lsn": 126, "row": {"id": 6, "value": "d2"}},
            {"op": "INSERT", "tx_id": 3, "lsn": 127, "row": {"id": 22, "value": "s2"}},
            {"op": "COMMIT", "tx_id": 3, "lsn": 130, "timestamp": 1_700_000_002},
            {"op": "TIMEOUT", "lsn": 140},
        ]
        with mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2):
            spill = connector._cdc_spill([capture])
            spill.threshold = 1
            bridge.changes = _spill_poll_records(raw, spill, capture["logical_identity"])
        scope = connector._pipeline_scope()
        cp = {
            **_stream_offset(100),
            "incremental": {
                "started": True,
                "scope": scope,
                "max_pk": [9],
                "last_pk": [3],
                "done": False,
                "chunks": 1,
                "boundary_lsn": "100",
                "exact": [scope, "1" * 32],
                "seed": [-1, None, None, "99", "100"],
                "windows": [],
            },
        }
        options = {"append.only.ingestion": "true"}
        real_judge = informix_module._judge_spilled_pages
        judged_txs: list[int] = []

        def tracked_judge(read_page, tx, *args, **kwargs):
            judged_txs.append(tx.tx_id)
            return real_judge(read_page, tx, *args, **kwargs)

        with mock.patch.object(informix_module, "_judge_spilled_pages", side_effect=tracked_judge):
            rows1, cp1 = connector._read_stream(table, cp, options, deletes=False)
            self.assertEqual([r["id"] for r in rows1], [20])
            self.assertEqual(judged_txs, [])

            rows2, cp2 = connector._read_stream(table, cp1, options, deletes=False)
            self.assertEqual([r["id"] for r in rows2], [21])
            self.assertEqual(judged_txs, [2])

            rows3, _cp3 = connector._read_stream(table, cp2, options, deletes=False)
            self.assertEqual([r["id"] for r in rows3], [22])
            self.assertEqual(judged_txs, [2, 3])

    def test_an_index_scan_judges_no_page_of_a_spilled_run_its_channel_skips(self):
        # During an index-ordered snapshot's tail, a run of INSERTs lands nothing on the
        # delete channel, so that channel neither reads nor judges its staged pages. The
        # upsert channel judges the same run's pages.
        bridge = FakeBridge()
        bridge.now = 500
        bridge.tables = [_table(primary_keys=())]
        connector = self.connector(bridge, registration_scope="skip-insert-spill")
        # Keyless in Informix and keyed by primary.keys: its stream follows the scan on
        # both channels.
        table = dataclasses.replace(
            Table.parse(_table(primary_keys=()), "demo"),
            primary_keys=("id",),
            key_override=True,
            key_only_from_option=True,
        )
        capture = informix_module._capture_descriptor(table)
        raw = [
            {"op": "BEGIN", "tx_id": 9, "lsn": 101},
            {"op": "INSERT", "tx_id": 9, "lsn": 102, "row": {"id": 1, "value": "a"}},
            {"op": "INSERT", "tx_id": 9, "lsn": 103, "row": {"id": 2, "value": "b"}},
            {"op": "COMMIT", "tx_id": 9, "lsn": 110, "timestamp": 1_700_000_000},
            {"op": "TIMEOUT", "lsn": 140},
        ]
        with mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2):
            spill = connector._cdc_spill([capture])
            spill.threshold = 1
            bridge.changes = _spill_poll_records(raw, spill, capture["logical_identity"])
        # The scan read its one page by LSN 95 and ended at 120: the run, committed at 110,
        # is within the scan and the stream's alone.
        connector._read_snapshot_stage_manifest = lambda *_: {
            "index_scan": {
                "keys": ["id"],
                "descending": [False],
                "pages": [[None, 90, 95]],
                "end": 120,
                "suppress": [],
                "keep": [],
                "settled": [],
                "time": None,
            }
        }
        cp = {
            **_stream_offset(100),
            "scan_scope": connector._pipeline_scope(),
            "scan_schema": "1" * 32,
        }
        judge = informix_module._judge_spilled_pages
        judged = []

        def counted(read_page, tx, *args, **kwargs):
            judged.append(tx.tx_id)
            return judge(read_page, tx, *args, **kwargs)

        with mock.patch.object(informix_module, "_judge_spilled_pages", side_effect=counted):
            rows, end = connector._read_stream(table, cp, {}, deletes=True)
            self.assertEqual(list(rows), [])
            self.assertEqual(end["commit_lsn"], "110")
            self.assertEqual(judged, [])
            rows, end = connector._read_stream(table, cp, {}, deletes=False)
            self.assertEqual([row["id"] for row in rows], [1, 2])
            self.assertEqual(end["commit_lsn"], "110")
        self.assertEqual(judged, [9])

    def test_a_spilled_transaction_judged_late_takes_the_window_states_its_batch_left(self):
        # A batch whose first transactions land nothing goes on to a spilled one, judged
        # then from the states those left the copy's open window. With tombstones off: A
        # updates key 5 to the chunk's staged row (dropped, and the key's later changes are
        # the stream's); B deletes it, which the stream keeps and nothing lands; then C,
        # spilled, inserts it again. Judged from the states the batch began with, C's insert
        # looks like one the chunk holds, and is lost.
        bridge = FakeBridge()
        bridge.now = 500
        connector = self.connector(bridge, registration_scope="late-spill-states")
        table = Table.parse(_table(), "demo")
        capture = informix_module._capture_descriptor(table)
        held = {"id": 5, "value": "held"}
        raw = [
            {"op": "BEGIN", "tx_id": 1, "lsn": 101},
            {"op": "BEFORE_UPDATE", "tx_id": 1, "lsn": 102, "row": {"id": 5, "value": "x"}},
            {"op": "AFTER_UPDATE", "tx_id": 1, "lsn": 103, "row": dict(held)},
            {"op": "COMMIT", "tx_id": 1, "lsn": 110, "timestamp": 1_700_000_000},
            {"op": "BEGIN", "tx_id": 2, "lsn": 111},
            {"op": "DELETE", "tx_id": 2, "lsn": 112, "row": dict(held)},
            {"op": "COMMIT", "tx_id": 2, "lsn": 120, "timestamp": 1_700_000_001},
            {"op": "BEGIN", "tx_id": 3, "lsn": 121},
            {"op": "INSERT", "tx_id": 3, "lsn": 122, "row": {"id": 5, "value": "new"}},
            {"op": "INSERT", "tx_id": 3, "lsn": 123, "row": {"id": 20, "value": "c"}},
            {"op": "INSERT", "tx_id": 3, "lsn": 124, "row": {"id": 21, "value": "c"}},
            {"op": "COMMIT", "tx_id": 3, "lsn": 130, "timestamp": 1_700_000_002},
            {"op": "TIMEOUT", "lsn": 140},
        ]
        with mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2):
            spill = connector._cdc_spill([capture])
            # A and B stay in memory; C spills.
            spill.threshold = 2
            bridge.changes = _spill_poll_records(raw, spill, capture["logical_identity"])
        scope = connector._pipeline_scope()
        cp = {
            **_stream_offset(100),
            "incremental": {
                "started": True,
                "scope": scope,
                "max_pk": [9],
                "last_pk": [9],
                "done": True,
                "chunks": 1,
                "boundary_lsn": "100",
                "exact": [scope, "1" * 32],
                "seed": [-1, None, None, "99", "100"],
                "windows": [[0, None, None, "100", "200"]],
            },
        }
        options = {"append.only.ingestion": "true", "append.delete.tombstones": "false"}
        page = {"rows": informix_module._encode_snapshot_stage_value([held])}
        judge = informix_module._judge_spilled_pages
        judged = []

        def counted(read_page, tx, *args, **kwargs):
            judged.append(tx.tx_id)
            return judge(read_page, tx, *args, **kwargs)

        with (
            mock.patch.object(connector, "_read_snapshot_stage_page_record", return_value=page),
            mock.patch.object(informix_module, "_judge_spilled_pages", side_effect=counted),
        ):
            rows, end = connector._read_stream(table, cp, options, deletes=False)
            ids = [row["id"] for row in rows]
        # One batch took all three, judging C's pages after A and B.
        self.assertEqual(judged, [3])
        self.assertEqual(end["commit_lsn"], "130")
        self.assertEqual(ids, [5, 20, 21])
        # The window is still open, and keeps that key 5's changes are the stream's.
        (window,) = end["incremental"]["windows"]
        self.assertEqual(window[5][informix_module._index_scan_key_text((5,))], 1)
