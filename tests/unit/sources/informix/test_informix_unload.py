"""Tests of informix_unload.py.

Snapshot sources: staged pages, .unl extract records and splits, and schema widening.
"""

from __future__ import annotations

import contextlib
import dataclasses
import gzip
import hashlib
import io
import json
import os
import pathlib
import random as random_module
import tempfile
import unittest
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
    _committed_transactions,
    _IndexScanSource,
    _schema_state,
    _spill_poll,
    _stream_offset,
    _table,
    informix_module,
    informix_modules,
)


class UnloadContractTests(LakeflowContractCase):
    """The contract suite's tests of unload: run against the in-memory bridge."""

    def test_an_extract_value_no_informix_decimal_holds_fails_by_name(self):
        # Decimal parses NaN and infinity, which no DECIMAL, NUMERIC or MONEY column holds;
        # passed through, they failed later with an error that named nothing.
        for text in ("NaN", "-Infinity", "sNaN"):
            for type_name, scale in (("DECIMAL", 2), ("MONEY", None)):
                with self.subTest(text=text, type_name=type_name):
                    with self.assertRaisesRegex(InformixError, "not a finite number"):
                        informix_module._unload_value(text, type_name, 0, scale)
        self.assertEqual(informix_module._unload_value("1.5", "DECIMAL", 0, 2), Decimal("1.50"))

    def test_the_type_aliases_the_decoders_take_unload_as_their_types(self):
        # The CDC decoders and the Spark types take INT2 and BOOL; an extract kept them text.
        self.assertEqual(informix_module._unload_value("5", "INT2"), 5)
        self.assertIs(informix_module._unload_value("t", "BOOL"), True)
        with self.assertRaisesRegex(ValueError, "invalid BOOLEAN"):
            informix_module._unload_value("maybe", "BOOL")

    def test_an_extract_value_its_decimal_column_cannot_hold_fails(self):
        # UNLOAD writes no more digits than the column holds, so more is an extract that
        # does not match the column (a scale narrowed since, a field shifted by a delimiter):
        # it was rounded to the column's scale, or kept past its precision, without a word.
        for text, type_name, precision, scale in (
            ("12.345", "DECIMAL", 5, 2),
            ("0.125", "MONEY", 16, 2),
            ("123456.00", "DECIMAL", 5, 2),
            ("1000", "DECIMAL", 3, 0),
            # Too long to quantize at all: InvalidOperation, which named nothing.
            ("1e1000", "DECIMAL", 5, 2),
            ("1e1000", "MONEY", None, 2),
        ):
            with self.subTest(text=text, precision=precision, scale=scale):
                with self.assertRaisesRegex(InformixError, "does not fit its"):
                    informix_module._unload_value(text, type_name, 0, scale, precision)
        self.assertEqual(
            informix_module._unload_value("999.9", "DECIMAL", 0, 2, 5), Decimal("999.90")
        )
        self.assertEqual(
            informix_module._unload_value("-0.00", "DECIMAL", 0, 2, 5), Decimal("-0.00")
        )
        # A whole extract: the column's precision comes from the catalog.
        bridge = FakeBridge()
        bridge.tables[0]["columns"][1] = {
            "name": "value",
            "type_name": "DECIMAL",
            "precision": 5,
            "scale": 2,
        }
        source = tempfile.mkdtemp(dir=self._shared_state.name)
        with open(os.path.join(source, "part-000.unl"), "w") as handle:
            handle.write("1|12.345|\n")
        with self.assertRaisesRegex(InformixError, "does not fit its"):
            rows, _ = self.connector(bridge).read_table(
                "app.orders", {}, {"snapshot.source": source}
            )
            list(rows)

    def test_the_stream_passes_on_the_half_of_an_index_update_the_scan_lacks(self):
        # Two pages: ids up to 5, read between 100 and 110, and the rest, read between 200
        # and 210. An UPDATE that committed at 150 moved a row between them.
        scan = {
            "index_scan": {
                "keys": ["id"],
                "descending": [False],
                "pages": [
                    [informix_module._encode_snapshot_stage_value([5]), 100, 110],
                    [None, 200, 210],
                ],
                "end": 210,
                "suppress": [],
                "keep": [],
                "settled": [],
                "time": None,
            }
        }

        def kept(table, old, new, value="b"):
            connector = self.connector(_IndexScanSource(random_module.Random(1)))
            connector._read_snapshot_stage_manifest = lambda *_: scan
            connector._offset_scopes = lambda checkpoint: ("scope", "scope")
            transactions = informix_module._transaction_batch(
                [
                    {"op": "BEGIN", "tx_id": 1, "lsn": 140},
                    {
                        "op": "BEFORE_UPDATE",
                        "tx_id": 1,
                        "lsn": 141,
                        "row": {"id": old, "value": "a"},
                    },
                    {
                        "op": "AFTER_UPDATE",
                        "tx_id": 1,
                        "lsn": 142,
                        "row": {"id": new, "value": value},
                    },
                    {"op": "COMMIT", "tx_id": 1, "lsn": 150},
                ]
            )[0]
            (tx,) = connector._drop_scanned_changes(
                table, {"commit_lsn": "90", "schema_id": "s"}, {}, transactions
            )
            return list(tx.records)

        keyless = Table.parse(_table(primary_keys=()), "demo")
        # Out of the page read earlier, into the one read later: the pages hold the row
        # twice, so its removal goes on, at the before-image's position.
        self.assertEqual(
            kept(keyless, 3, 8),
            [{"op": "DELETE", "tx_id": 1, "lsn": 141, "row": {"id": 3, "value": "a"}}],
        )
        # The other way round no page holds it: its arrival goes on.
        self.assertEqual(
            kept(keyless, 8, 3),
            [{"op": "INSERT", "tx_id": 1, "lsn": 142, "row": {"id": 3, "value": "b"}}],
        )
        # A move within the page read later is in that page whole, and one within the
        # page read earlier is in neither part of it.
        self.assertEqual(kept(keyless, 8, 9), [])
        self.assertEqual([record["op"] for record in kept(keyless, 3, 4)], ["UPDATE"])
        # One row by primary.keys cannot take a half. The scan reads such a row again, so
        # an UPDATE the stream finds with one half held is one the scan's follower never
        # got: it asks for a full refresh. An UPDATE that changes the key as well is two
        # rows, and each takes its half.
        by_id = dataclasses.replace(keyless, primary_keys=("id",), key_only_from_option=True)
        self.assertEqual([record["op"] for record in kept(by_id, 3, 8)], ["DELETE"])
        named = dataclasses.replace(keyless, primary_keys=("value",), key_only_from_option=True)
        self.assertEqual([record["op"] for record in kept(named, 3, 8)], ["DELETE"])
        for old, new in ((3, 8), (8, 3)):
            with self.assertRaisesRegex(InformixError, "run a full refresh"):
                kept(named, old, new, value="a")
        self.assertEqual([record["op"] for record in kept(named, 3, 4)], ["UPDATE"])
        self.assertEqual(kept(named, 8, 9), [])

    def test_an_unload_boolean_is_true_false_or_an_error(self):
        value = informix_module._unload_value
        self.assertIs(value("t", "BOOLEAN"), True)
        self.assertIs(value(" F ", "BOOLEAN"), False)
        self.assertIsNone(value("", "BOOLEAN"))
        for bad in ("2", "N/A", "SKU-1"):
            with self.assertRaisesRegex(ValueError, "invalid BOOLEAN"):
                value(bad, "BOOLEAN")

    def test_a_read_with_no_start_offset_is_a_first_read(self):
        # The interface passes None for the first call of the first run, and a batch
        # read always does.
        connector = self.connector(FakeBridge())
        rows, offset = connector.read_table("app.orders", None, {})
        self.assertEqual([row["id"] for row in rows], [1, 2])
        self.assertIn("phase", offset)
        deletes, _offset = self.connector(FakeBridge()).read_table_deletes("app.orders", None, {})
        self.assertEqual(list(deletes), [])

    def test_a_null_in_a_not_null_key_fails_snapshots_and_upserts_as_it_fails_deletes(self):
        # Under string.null.byte=null a key string holding a NUL byte reads as NULL: such
        # keys all merged into the one key NULL, and only a later delete failed.
        connector = self.connector(FakeBridge())
        keyed = connector._table("app.orders", {})
        self.assertEqual(keyed.primary_keys, ("id",))
        self.assertFalse(next(c for c in keyed.columns if c.name == "id").nullable)
        record = {
            "op": "INSERT",
            "lsn": 141,
            "row": {"id": None, "value": "a"},
            "table": "demo:app.orders",
            "tx_id": 7,
        }
        transaction = informix_module.CommittedTransaction(7, 100, 150, 100, (record,))
        with self.assertRaisesRegex(InformixError, "NULL in NOT NULL key column id"):
            informix_module._project_transaction(transaction, keyed, False)
        with self.assertRaisesRegex(InformixError, "NULL in NOT NULL key column id"):
            informix_module._shape_snapshot({"id": None, "value": "a"}, 100, keyed, {})
        # A nullable key column (primary.keys, allow.nullable.index) takes the NULL.
        nullable = dataclasses.replace(
            keyed,
            columns=tuple(
                dataclasses.replace(c, nullable=True) if c.name == "id" else c
                for c in keyed.columns
            ),
        )
        rows = informix_module._project_transaction(transaction, nullable, False)
        self.assertEqual([row["id"] for row in rows], [None])
        self.assertIsNone(
            informix_module._shape_snapshot({"id": None, "value": "a"}, 100, nullable, {})["id"]
        )

    def test_spilled_changes_stop_counting_toward_cdc_max_poll_bytes(self):
        # The changes a transaction held before it spilled leave the poll's records, so they
        # leave its byte count too: only what stays in memory meets cdc.max.poll.bytes.
        def change(tx_id, lsn, value):
            row = {"id": lsn, "value": value}
            return {"op": "INSERT", "tx_id": tx_id, "lsn": lsn, "label": 1, "row": row}

        def size(record):
            return len(record) + informix_module._deep_size(dict(record))

        big = "x" * 4000
        stream = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 100},
            change(7, 101, big),
            change(7, 102, big),
            change(7, 103, big),
            {"op": "BEGIN", "tx_id": 8, "lsn": 104},
            change(8, 105, "s"),
            {"op": "COMMIT", "tx_id": 8, "lsn": 106},
            change(7, 107, big),
            {"op": "COMMIT", "tx_id": 7, "lsn": 108},
        ]
        # Enough for the four records held when transaction 7 spills, and transaction 8's
        # BEGIN on top, but not for those four with the rest of transaction 8.
        bound = sum(size(record) for record in stream[:5])
        records = _spill_poll(
            stream, [self._ORDERS_CAPTURE], self._orders_spill(2), **{"cdc.max.poll.bytes": bound}
        )
        self.assertEqual(
            [(tx.tx_id, len(tx.spilled)) for tx in _committed_transactions(records)],
            [(8, 0), (7, 1)],
        )

    def test_a_poll_bound_reached_before_any_commit_spills_open_transactions_first(self):
        # Spilled, an open transaction's changes leave the poll's records and their bytes. A
        # bound reached with nothing committed failed the poll (54), for interleaved
        # transactions each below cdc.spill.records, or a wide one below it, where a spill
        # made the room.
        def change(tx_id, lsn):
            row = {"id": lsn, "value": "x" * 200}
            return {"op": "INSERT", "tx_id": tx_id, "lsn": lsn, "label": 1, "row": row}

        def size(record):
            return len(record) + informix_module._deep_size(dict(record))

        stream = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 100},
            change(7, 101),
            change(7, 102),
            {"op": "BEGIN", "tx_id": 8, "lsn": 103},
            change(8, 104),
            change(8, 105),
            change(7, 106),
            {"op": "COMMIT", "tx_id": 8, "lsn": 107},
            {"op": "COMMIT", "tx_id": 7, "lsn": 108},
        ]
        for name, bound in (
            ("cdc.max.poll.records", 6),
            ("cdc.max.poll.bytes", sum(size(record) for record in stream[:6])),
        ):
            with self.subTest(name):
                written = []
                spill = informix_module._CdcSpill(
                    100,
                    lambda native, table, run, page, rows: written.extend(rows),
                    lambda *args: None,
                    {"demo.app.orders": "layout"},
                    "scope",
                    {"demo.app.orders": "demo:app.orders"},
                )
                records = _spill_poll(stream, [self._ORDERS_CAPTURE], spill, **{name: bound})
                # Progress: transaction 8 commits, each of its changes once, in memory or on
                # the spill's pages; the poll may end at the bound after it, as before.
                committed = _committed_transactions(records)
                self.assertEqual([tx.tx_id for tx in committed][:1], [8])
                self.assertTrue(written)
                held = [r["lsn"] for r in committed[0].records if r["op"] == "INSERT"]
                spilled = [r["lsn"] for r in written if r["tx_id"] == 8]
                self.assertEqual(sorted(held + spilled), [104, 105])

    def test_snapshot_stage_typed_values_round_trip(self):
        value = {
            "decimal": Decimal("12.3400"),
            "datetime": datetime(2026, 7, 27, 12, 34, 56, 123456),
            "date": date(2026, 7, 27),
            "binary": b"\x00\xff",
            "float": float("inf"),
            "tuple": (1, "value"),
        }

        decoded = informix_module._decode_snapshot_stage_value(
            informix_module._encode_snapshot_stage_value(value)
        )

        self.assertEqual(decoded, value)

    def test_zero_snapshot_byte_bound_skips_accounting(self):
        class TransactionalTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                self.maximum = max_result_bytes
                if "sysmaster:sysdatabases" in sql:
                    return [{"is_ansi": 0}]
                if "sysmaster:syslogs" in sql:
                    return [{"uniqid": 2, "used": 3}]
                if "FIRST_ROWS" in sql:
                    return [{"id": 1}]
                return []

            def execute_command(self, sql):
                return None

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"snapshot.max.bytes": "0", "database": "demo"}
        bridge.config = {"database": "demo"}
        bridge.transport = TransactionalTransport()

        with mock.patch.object(
            informix_module, "_deep_size", side_effect=AssertionError("must not account")
        ):
            _, rows = bridge.consistent_snapshot("demo.app.orders", ["id"], ["id"], 10, 100, 0)

        self.assertEqual(rows, [{"id": 1}])
        self.assertIsNone(bridge.transport.maximum)

    def test_zero_metadata_byte_bound_skips_accounting(self):
        class MetadataTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                self.maximum = max_result_bytes
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"metadata.max.bytes": "0"}
        bridge.transport = MetadataTransport()

        with mock.patch.object(
            informix_module, "_deep_size", side_effect=AssertionError("must not account")
        ):
            self.assertEqual(bridge.list_tables(), [])
        self.assertIsNone(bridge.transport.maximum)

    def test_a_staged_page_serialises_its_body_once_to_the_same_bytes(self):
        # The digest is spliced between the fields either side of "sha256": byte for byte
        # the page that serialising the record twice produced, so pages written before and
        # after compare equal and every reader accepts them.
        encode = informix_module._encode_snapshot_stage_value
        rows = [
            {
                "id": Decimal("12.50"),
                "note": 'naïve ☃ "quoted" \\ back',
                "raw": b"\x00\xff",
                "on": date(2026, 1, 2),
                "at": datetime(2026, 1, 2, 3, 4, 5, 600000),
                "none": None,
            }
        ]
        body = {
            "lower_pk": encode(None),
            "page_index": 3,
            "pipeline_scope": "a" * 32,
            "row_count": 1,
            "rows": encode(rows),
            "schema_id": "s" * 32,
            "snapshot_lsn": "12345",
            "table": "demo:app.orders",
            "upper_pk": encode([Decimal("12.50")]),
            "version": informix_module._SNAPSHOT_STAGE_VERSION,
        }
        options = {"allow_nan": False, "separators": (",", ":"), "sort_keys": True}
        digest = hashlib.sha256(json.dumps(body, **options).encode()).hexdigest()
        twice = json.dumps({**body, "sha256": digest}, **options).encode()
        self.assertEqual(informix_module._staged_page_payload(body), (twice, digest))

    def test_retained_schema_transition_before_checkpoint_is_metadata_only(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.orders", {}, {})
        checkpoint["commit_lsn"] = "110"
        checkpoint["change_lsn"] = "110"
        checkpoint["begin_lsn"] = "110"
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 120
        table = Table.parse(bridge.tables[0], "demo")
        successor = _schema_state(
            table,
            100,
            predecessor=checkpoint["schema_id"],
        )
        connector._publish_immutable_head(
            connector._immutable_namespace(table, "schemas", checkpoint["schema_id"]),
            {
                "created_at": informix_module.time.time(),
                "schema": successor,
            },
            record_type="schema-transition",
        )
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]

        rows, transitioned = connector.read_table("app.orders", checkpoint, {})

        self.assertEqual(list(rows), [])
        self.assertEqual(transitioned["commit_lsn"], "110")
        self.assertEqual(transitioned["schema_id"], successor["id"])

    def test_conflicting_additive_schema_transition_branch_fails_closed(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.orders", {}, {})
        # The published successor adds an INTEGER column the live table has as VARCHAR:
        # no widening reconciles the two. (A different added name would not conflict --
        # dropping one nullable column and adding another is an evolution in itself.)
        conflicting_raw = json.loads(json.dumps(bridge.tables[0]))
        conflicting_raw["columns"].append(
            {"name": "branch", "type_name": "INTEGER", "nullable": True}
        )
        bridge.tables[0]["columns"].append(
            {"name": "branch", "type_name": "VARCHAR", "nullable": True, "length": 20}
        )
        bridge.now = 120
        current = Table.parse(bridge.tables[0], "demo")
        conflicting = Table.parse(conflicting_raw, "demo")
        connector._publish_immutable_head(
            connector._immutable_namespace(current, "schemas", checkpoint["schema_id"]),
            {
                "created_at": informix_module.time.time(),
                "schema": _schema_state(conflicting, 120, predecessor=checkpoint["schema_id"]),
            },
            record_type="schema-transition",
        )

        with self.assertRaisesRegex(InformixError, "changed column branch other than by widening"):
            connector.read_table("app.orders", checkpoint, {})

    def test_schema_transition_uses_checkpoint_not_schema_node_observation_lsn(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)
        table = Table.parse(_table(), "demo")
        checkpoint = _stream_offset(100)
        connector._publish_immutable_head(
            connector._immutable_namespace(table, "schema-nodes", checkpoint["schema_id"]),
            {
                "created_at": 1.0,
                "schema": _schema_state(table, 110, schema_id=checkpoint["schema_id"]),
                "scope": checkpoint["pipeline_scope"],
            },
            record_type="schema-node",
        )
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 120

        rows, transitioned = connector.read_table("app.orders", checkpoint, {})

        self.assertEqual(list(rows), [])
        self.assertNotEqual(transitioned["schema_id"], checkpoint["schema_id"])
        self.assertEqual(transitioned["commit_lsn"], checkpoint["commit_lsn"])

    def test_full_refresh_of_evolved_layout_starts_the_layouts_own_schema_node(self):
        # A schema change's node hashes the node it follows, so a full refresh of the
        # evolved layout starts the layout's own initial node rather than reusing it.
        bridge = FakeBridge()
        _, checkpoint_a = self.connector(bridge).read_table("app.orders", {}, {})
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        for row in bridge.rows:
            row["added"] = None
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        _, checkpoint_b = self.connector(bridge).read_table("app.orders", checkpoint_a, {})

        _, refreshed_b = self.connector(bridge, registration_scope="evolved-refresh").read_table(
            "app.orders", {}, {}
        )

        self.assertEqual(checkpoint_b["commit_lsn"], checkpoint_a["commit_lsn"])
        self.assertEqual(refreshed_b["commit_lsn"], "120")
        self.assertEqual(refreshed_b["schema_fingerprint"], checkpoint_b["schema_fingerprint"])
        self.assertNotEqual(refreshed_b["schema_id"], checkpoint_b["schema_id"])
        self.assertEqual(
            refreshed_b["schema_id"],
            informix_module._schema_node_id(Table.parse(bridge.tables[0], "demo")),
        )

    def test_a_full_refresh_of_a_layout_that_came_back_starts_a_node_of_its_own(self):
        # A column added, then dropped: the layout recurs. Its initial node took the
        # layout's id alone, the one the first initialization had, whose recorded
        # successor is the step the table already undid: the next change went through
        # that step's layout, or failed once the log no longer held it (301).
        bridge = FakeBridge()
        _, first = self.connector(bridge).read_table("app.orders", {}, {})
        original = list(bridge.tables[0]["columns"])
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        for row in bridge.rows:
            row["added"] = None
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        _, added = self.connector(bridge).read_table("app.orders", first, {})
        self.assertNotEqual(added["schema_id"], first["schema_id"])
        bridge.tables[0]["columns"] = original
        for row in bridge.rows:
            row.pop("added", None)
        bridge.now = 140

        _, refreshed = self.connector(bridge, registration_scope="came-back").read_table(
            "app.orders", {}, {}
        )

        self.assertEqual(refreshed["schema_fingerprint"], first["schema_fingerprint"])
        self.assertNotEqual(refreshed["schema_id"], first["schema_id"])
        # The next change steps from the refreshed node straight to the live layout.
        bridge.tables[0]["columns"].append(
            {"name": "other", "type_name": "INTEGER", "nullable": True}
        )
        for row in bridge.rows:
            row["other"] = None
        bridge.now = 160
        bridge.changes = [{"op": "TIMEOUT", "lsn": 160}]
        connector = self.connector(bridge, registration_scope="came-back")
        _, stepped = connector.read_table("app.orders", refreshed, {})
        live = Table.parse(bridge.tables[0], "demo")
        self.assertEqual(stepped["schema_fingerprint"], informix_module._schema_fingerprint(live))
        node = connector._read_immutable_head(
            connector._immutable_namespace(live, "schema-nodes", stepped["schema_id"])
        )
        self.assertEqual(node["schema"]["predecessor"], refreshed["schema_id"])

    def test_an_initialization_at_a_start_whose_node_has_a_step_takes_a_node_of_its_own(self):
        # The layout's own node taken (a step recorded from it), the start-salted one was
        # used whether or not it had a step too: the layout initialized again at the same
        # start (an extract re-run at its boundary_lsn, a full refresh on the same log page)
        # took the node whose successor is a step the table had undone.
        connector = self.connector(FakeBridge())
        table = Table.parse(_table(), "demo")
        grown_raw = _table()
        grown_raw["columns"].append({"name": "x", "type_name": "INTEGER", "nullable": True})
        grown = Table.parse(grown_raw, "demo")
        layout = informix_module._schema_node_id(table)
        salted = informix_module._schema_node_id(table, start_lsn=90)
        self.assertEqual(connector._initial_schema_id(table, 90), layout)
        self._recorded_successor(connector, layout, grown, "b" * 32, layout)
        self.assertEqual(connector._initial_schema_id(table, 90), salted)
        self._recorded_successor(connector, salted, grown, "c" * 32, salted)
        own = connector._initial_schema_id(table, 90)
        self.assertNotIn(own, (layout, salted))
        self.assertRegex(own, "^[0-9a-f]{32}$")

    def test_schema_recovery_rejects_wrong_embedded_node_id(self):
        connector = self.connector(FakeBridge())
        table = Table.parse(_table(), "demo")
        checkpoint = _stream_offset()
        connector._publish_immutable_head(
            connector._immutable_namespace(table, "schema-nodes", checkpoint["schema_id"]),
            {
                "created_at": 1.0,
                "schema": _schema_state(table, 100, schema_id="2" * 32),
                "scope": checkpoint["pipeline_scope"],
            },
            record_type="schema-node",
        )

        with self.assertRaisesRegex(InformixError, "conflicts with immutable history"):
            connector.read_table("app.orders", checkpoint, {"snapshot.mode": "recovery"})

    def test_existing_same_layout_schema_node_may_start_after_checkpoint(self):
        connector = self.connector(FakeBridge())
        table = Table.parse(_table(), "demo")
        checkpoint = _stream_offset(100)
        connector._publish_immutable_head(
            connector._immutable_namespace(table, "schema-nodes", checkpoint["schema_id"]),
            {
                "created_at": 1.0,
                "schema": _schema_state(table, 110, schema_id=checkpoint["schema_id"]),
                "scope": checkpoint["pipeline_scope"],
            },
            record_type="schema-node",
        )

        rows, end = connector.read_table("app.orders", checkpoint, {})

        self.assertEqual(list(rows), [])
        self.assertEqual(end["schema_id"], checkpoint["schema_id"])


class UnloadHelperTests(unittest.TestCase):
    """Pure-function tests for the UNLOAD parser, typed converter, and splitter."""

    @staticmethod
    def _reader(data: bytes):
        return lambda offset, length: data[offset : offset + length]

    def test_parse_unload_fields_handles_delimiter_escapes_and_terminator(self):
        parse = informix_module._parse_unload_fields
        # Trailing terminator delimiter yields no spurious field; a line without one
        # still yields its last field.
        self.assertEqual(parse("a|b|"), ["a", "b"])
        self.assertEqual(parse("a|b"), ["a", "b"])
        # Escaped delimiter and newline stay inside the field.
        self.assertEqual(parse("a\\|b|c|"), ["a|b", "c"])
        self.assertEqual(parse("x\\ny|"), ["x\ny"])
        # An empty (NULL) field is preserved as "".
        self.assertEqual(parse("|a|"), ["", "a"])

    def test_an_escaped_delimiter_or_escape_is_itself_whatever_its_letter_names(self):
        # With an n, r or t delimiter or escape, its escaped form became a control
        # character; with a space delimiter, an escaped space, the delimiter itself, was
        # taken for UNLOAD's empty value.
        parse = informix_module._parse_unload_fields
        self.assertEqual(parse("annb|", escape="n"), ["anb"])
        self.assertEqual(parse("a\\tb\tc", delimiter="t"), ["atb\tc"])
        fields = parse("a\\  b", delimiter=" ")
        self.assertEqual(fields, ["a ", "b"])
        self.assertNotIsInstance(fields[0], informix_module._UnloadEmpty)
        self.assertIsInstance(parse("\\ |x|")[0], informix_module._UnloadEmpty)

    def test_an_extract_integer_or_wide_decimal_out_of_its_types_range_fails(self):
        # int() took 1_000 and other scripts' digits, and SMALLINT's -32768, which the live
        # decoders read as NULL; a variable-scale DECIMAL took 1e400, an infinite DOUBLE.
        value = informix_module._unload_value
        for text, type_name in (
            ("1_000", "INTEGER"),
            ("١٢٣", "INTEGER"),
            ("-32768", "SMALLINT"),
            ("32768", "SMALLINT"),
            ("2147483648", "INTEGER"),
            (str(1 << 63), "BIGINT"),
        ):
            with self.subTest(text=text), self.assertRaises(InformixError):
                value(text, type_name)
        self.assertEqual(value("-32767", "SMALLINT"), -32767)
        self.assertEqual(value(str((1 << 63) - 1), "INT8"), (1 << 63) - 1)
        for text in ("1e400", "1e-200", "123456789012345678"):
            with self.subTest(text=text), self.assertRaises(InformixError):
                value(text, "DECIMAL", 0, 0xFF, 16)
        self.assertEqual(value("1.5e100", "DECIMAL", 0, 0xFF, 16), Decimal("1.5e100"))

    def test_a_wide_decimals_digits_and_range_are_judged_as_informix_holds_them(self):
        # Its digits were counted after normalize(), which rounds to 28 first: 10**32 + 1 read
        # as one digit, and DECIMAL(28) to (32) never refused a longer value. And Informix
        # holds up to 9.99...e125, which the bound refused from 1e125 up.
        value = informix_module._unload_value
        for text, precision in ((str(10**32 + 1), 1), ("1" + "0" * 30 + "1" + "0" * 3, 28)):
            with self.subTest(text=text), self.assertRaises(InformixError):
                value(text, "DECIMAL", 0, 0xFF, precision)
        self.assertEqual(value("5e125", "DECIMAL", 0, 0xFF, 16), Decimal("5e125"))
        self.assertEqual(value("9.9e125", "DECIMAL", 0, 0xFF, 16), Decimal("9.9e125"))
        with self.assertRaises(InformixError):
            value("1e126", "DECIMAL", 0, 0xFF, 16)

    def test_an_escape_its_encoding_cannot_write_is_refused_by_name(self):
        with self.assertRaisesRegex(InformixError, "single byte"):
            informix_module._unl_escape_byte("€", "iso8859-1")

    def test_parse_unload_fields_supports_hpl_custom_delimiter_and_escape(self):
        parse = informix_module._parse_unload_fields
        # HPL DELIMITED is the same shape with a job-configured delimiter/escape and no
        # trailing delimiter: a tab-delimited record with a `~` escape parses like UNLOAD.
        self.assertEqual(parse("a\tb\tc", delimiter="\t"), ["a", "b", "c"])
        self.assertEqual(parse("a~\tb\tc", delimiter="\t", escape="~"), ["a\tb", "c"])
        self.assertEqual(parse("x~ny", delimiter="\t", escape="~"), ["x\ny"])
        # `d1 d2` empty field is NULL for both writers, regardless of the delimiter.
        self.assertEqual(parse("a;;c", delimiter=";"), ["a", "", "c"])
        # An empty escape disables escape processing: a backslash is literal data.
        self.assertEqual(parse("a\\|b", escape=""), ["a\\", "b"])

    def test_a_variable_decimal_type_change_is_told_from_a_column_added(self):
        def table_of(*names):
            columns = [{"name": "id", "type_name": "INTEGER", "length": 4, "nullable": False}]
            columns += [
                {
                    "name": n,
                    "type_name": "DECIMAL",
                    "length": 32,
                    "precision": 32,
                    "scale": 255,
                    "nullable": True,
                }
                for n in names
            ]
            return Table.parse({**_table(), "columns": columns}, "demo")

        apply = informix_module._apply_decimal_targets
        changed = informix_module._decimal_types_changed
        # Leaving the default is a change: recorded as no entries, not as unknown.
        on_default = apply(table_of("v1"), {})
        self.assertTrue(
            changed(on_default, apply(table_of("v1"), {"decimal.variable.type": "string"}))
        )
        # A column added under the same options is none.
        before = apply(table_of("v1"), {"decimal.variable.type": "string"})
        after = apply(table_of("v1", "v2"), {"decimal.variable.type": "string"})
        self.assertFalse(changed(before, after))
        # Nor is one dropped, or an entry taken out with it.
        self.assertFalse(changed(after, before))
        # A schema recorded before the types were takes them up (the caller's None check).
        self.assertIsNone(table_of("v1").decimal_targets)
        # A shard refresh gives a column the table gained the table-wide type.
        carried = informix_module._carry_table_options(table_of("v1", "v2"), before)
        self.assertEqual(carried.decimal_targets, (("v1", "string"), ("v2", "string")))
        self.assertEqual(
            informix_module._schema_fingerprint(carried), informix_module._schema_fingerprint(after)
        )

    def test_an_nvl_fallback_is_judged_by_the_type_it_lands_as(self):
        columns = [
            {"name": "id", "type_name": "INTEGER", "length": 4, "nullable": False},
            {"name": "name", "type_name": "VARCHAR", "length": 20, "nullable": True},
            {"name": "qty", "type_name": "INTEGER", "length": 4, "nullable": True},
        ]
        table = Table.parse({**_table(), "columns": columns}, "demo")

        def apply(transforms):
            return informix_module._apply_column_transforms(
                table,
                informix_module._column_transforms({"transform_columns": transforms}),
                None,
            )

        # LENGTH lands as an int: a fallback past 32 bits passed, then failed a batch.
        with self.assertRaisesRegex(InformixError, "more than a INT column holds"):
            apply('{"name": "NVL(LENGTH(name), 5000000000)"}')
        # ROUND to the thousand lands as a BIGINT: a fallback past 32 bits fits.
        apply('{"qty": "NVL(ROUND(qty, -3), 2147484000)"}')
        with self.assertRaisesRegex(InformixError, "more than a INT column holds"):
            apply('{"qty": "NVL(qty, 2147484000)"}')

    def test_an_nvl_fallback_on_a_variable_decimal_is_judged_by_the_table_options(self):
        # The fallback was checked with no options, and a variable-scale DECIMAL not at
        # all: under decimal.variable.type integer 1.5 passed and was cut to 1, and a
        # fallback past the type's digits failed only when a NULL arrived.
        columns = [
            {"name": "id", "type_name": "INTEGER", "length": 4, "nullable": False},
            {"name": "vcol", "type_name": "DECIMAL", "precision": 16, "scale": 255},
        ]
        table = Table.parse({**_table(), "columns": columns}, "demo")

        def apply(transforms, options):
            return informix_module._apply_column_transforms(
                table,
                informix_module._column_transforms({"transform_columns": transforms}),
                None,
                options=options,
            )

        with self.assertRaisesRegex(InformixError, "holds whole numbers only"):
            apply('{"vcol": "NVL(vcol, 1.5)"}', {"decimal.variable.type": "integer"})
        with self.assertRaisesRegex(InformixError, "more than a DECIMAL\\(5,2\\) column"):
            apply('{"vcol": "NVL(vcol, 1000)"}', {"decimal.variable.type": "decimal(5,2)"})
        # The default DECIMAL(38,18) has 20 integer digits; ROUND to 0 places frees the
        # other 18 (DECIMAL(38,0)), so 10^20 fits the one and not the other.
        with self.assertRaisesRegex(InformixError, "more than a DECIMAL\\(38,18\\) column"):
            apply('{"vcol": "NVL(vcol, 100000000000000000000)"}', {})
        apply('{"vcol": "NVL(ROUND(vcol, 0), 100000000000000000000)"}', {})
        # A schema refresh, with no table options to go by, leaves the type unchecked.
        apply('{"vcol": "NVL(vcol, 100000000000000000000)"}', None)

    def test_a_fallback_with_many_digits_lands_on_a_null(self):
        # ROUND's places are padded in a fixed 200-digit context: a fallback within the
        # DECIMAL range but written with more digits passed registration and then raised
        # InvalidOperation on the first NULL, for good.
        columns = [
            {"name": "id", "type_name": "INTEGER", "length": 4, "nullable": False},
            {"name": "vcol", "type_name": "DECIMAL", "precision": 16, "scale": 255},
        ]
        table = Table.parse({**_table(), "columns": columns}, "demo")
        options = {"decimal.variable.type": "string"}
        literal = "1." + "0" * 250 + "1"
        transforms = informix_module._column_transforms(
            {"transform_columns": json.dumps({"vcol": f"NVL(ROUND(vcol, 2), {literal})"})}
        )
        shaped = informix_module._apply_column_transforms(table, transforms, None, options=options)
        context = {"columns": {c.name: c for c in shaped.columns}, "options": options}
        rows = informix_module._transformed_rows(
            iter([{"id": 1, "vcol": None}]), transforms, context
        )
        self.assertEqual(next(rows)["vcol"], literal)

    def test_a_fallbacks_trailing_zeros_leave_its_text_as_the_functions_values(self):
        # 12.3000 and 12.3 are one expression by their canonical text, but the fallback kept
        # the places it was written with: a NULL row's 12.3000 had another HASH digest than
        # the 12.30 ROUND writes for the same number.
        columns = [
            {"name": "id", "type_name": "INTEGER", "length": 4, "nullable": False},
            {"name": "vcol", "type_name": "DECIMAL", "precision": 16, "scale": 255},
        ]
        table = Table.parse({**_table(), "columns": columns}, "demo")
        options = {"decimal.variable.type": "string"}
        for transform, expected in (
            ("NVL(ROUND(vcol, 2), 12.3000)", "12.30"),
            ("NVL(MOD(vcol, 10), 5.00)", "5"),
            ("NVL(ROUND(vcol, 2), 12.34500)", "12.345"),
            ("NVL(ROUND(vcol, 2), 0.000)", "0.00"),
        ):
            with self.subTest(transform=transform):
                transforms = informix_module._column_transforms(
                    {"transform_columns": json.dumps({"vcol": transform})}
                )
                shaped = informix_module._apply_column_transforms(
                    table, transforms, None, options=options
                )
                context = {"columns": {c.name: c for c in shaped.columns}, "options": options}
                rows = informix_module._transformed_rows(
                    iter([{"id": 1, "vcol": None}]), transforms, context
                )
                self.assertEqual(next(rows)["vcol"], expected)

    def test_numbers_past_an_informix_decimal_are_refused_and_wide_ones_round(self):
        # Under decimal.variable.type string or double an NVL fallback had no bound:
        # ROUND(NVL(vcol, 1e250), 0) failed the first NULL rounding past 200 digits, and
        # NVL(vcol, 1e400) landed an infinite DOUBLE. NVL(ROUND(vcol, 2), 1e100), in range,
        # failed rounding at 80 digits. And a filter's 1e200, written out in full, is a
        # literal Informix can't read.
        columns = [
            {"name": "id", "type_name": "INTEGER", "length": 4, "nullable": False},
            {"name": "vcol", "type_name": "DECIMAL", "precision": 10, "scale": 255},
        ]
        table = Table.parse({**_table(), "columns": columns}, "demo")
        for transform, kind in (
            ("ROUND(NVL(vcol, 1e250), 0)", "string"),
            ("NVL(vcol, 1e400)", "double"),
            ("NVL(vcol, -1e-131)", "string"),
        ):
            with (
                self.subTest(transform=transform),
                self.assertRaisesRegex(InformixError, "Informix DECIMAL holds"),
            ):
                informix_module._apply_column_transforms(
                    table,
                    informix_module._column_transforms(
                        {"transform_columns": json.dumps({"vcol": transform})}
                    ),
                    None,
                    options={"decimal.variable.type": kind},
                )
        context = {
            "columns": {"vcol": table.columns[1]},
            "options": {"decimal.variable.type": "string"},
        }
        rounded = ("fn", "ROUND", ("vcol", ("number", Decimal(2))))
        self.assertEqual(
            informix_module._fallback_value(Decimal("1e100"), rounded, context),
            "1" + "0" * 100 + ".00",
        )
        for text in ("id < 1e200", "id > 1e-131", "id IN (1, -2e126)"):
            with (
                self.subTest(text=text),
                self.assertRaisesRegex(InformixError, "Informix DECIMAL holds"),
            ):
                informix_module._apply_row_filter(table, text)
        informix_module._apply_row_filter(table, "id < 1e125 AND id > -1e-130")

    def test_a_row_filter_written_out_past_8192_characters_is_refused_up_front(self):
        # Its canonical form, which a schema refresh checks again, is fully parenthesised
        # with its numbers written out (1e125 is 126 characters): accepted as given, a
        # filter longer that way failed the refresh.
        table = Table.parse(_table(), "demo")
        text = " OR ".join(["id = 1e125"] * 80)
        with self.assertRaisesRegex(ValueError, "8192 characters, as given or written out"):
            informix_module._apply_row_filter(table, text)
        kept = informix_module._apply_row_filter(table, " OR ".join(["id = 1e125"] * 50))
        again = informix_module._apply_row_filter(table, kept.row_filter)
        self.assertEqual(again.row_filter, kept.row_filter)

    def test_an_nvl_fallback_lands_as_the_inner_expression_does(self):
        # It was coerced to the column's own type: 10^20 for NVL(ROUND(vcol, 0), ...) went
        # into the DECIMAL(38,18) vcol is, and failed the batch, where the transform lands
        # as DECIMAL(38,0).
        column = informix_module.Column.parse(
            {"name": "vcol", "type_name": "DECIMAL", "precision": 16, "scale": 255}
        )
        context = {"columns": {"vcol": column}, "options": {}}
        operand = ("fn", "ROUND", ("vcol", ("number", Decimal(0))))
        value = informix_module._fallback_value(Decimal("1e20"), operand, context)
        self.assertEqual(value, Decimal("100000000000000000000"))
        self.assertEqual(value.as_tuple().exponent, 0)
        # The plain column keeps its own type.
        self.assertEqual(
            informix_module._fallback_value(Decimal("1.5"), "vcol", context).as_tuple().exponent,
            -18,
        )

    def test_an_equivalent_filter_rewrite_is_judged_past_28_digits(self):
        # Under the default context's 28 digits, ...890.12 and ...890.99 were one number in
        # a DECIMAL(32,2): a change moving 87 values passed as no change, without the full
        # refresh 383 asks for.
        def alike(precision, scale, op, old, new):
            column = informix_module.Column.parse(
                {"name": "amt", "type_name": "DECIMAL", "precision": precision, "scale": scale}
            )
            return informix_module._number_alike(
                column, op, ("number", Decimal(old)), ("number", Decimal(new))
            )

        big = "123456789012345678901234567890"
        self.assertFalse(alike(32, 2, ">=", f"{big}.12", f"{big}.99"))
        self.assertTrue(alike(32, 2, ">=", f"{big}.115", f"{big}.12"))
        self.assertFalse(alike(32, 0, ">=", f"{big[:-1]}1", f"{big[:-1]}4"))
        # Off the step both, at 31 digits: = matches no value either way.
        self.assertTrue(alike(32, 2, "=", f"{big[:28]}.125", f"{big[:28]}.135"))

    def test_an_nvl_fallback_rounds_a_half_away_from_zero_and_holds_the_lowest_int8(self):
        # A fallback the type can't hold exactly was rounded half-even, cut under
        # decimal(p,s), where ROUND rounds a half away from zero: NVL(ROUND(vcol, 0), 2.5)
        # landed 2 where ROUND lands 3. And an integer type holds -2^63, which was refused.
        decimal_column = informix_module.Column.parse(
            {"name": "vcol", "type_name": "DECIMAL", "precision": 16, "scale": 255}
        )
        fixed = informix_module.Column.parse(
            {"name": "fcol", "type_name": "DECIMAL", "precision": 5, "scale": 2}
        )

        def fallback(literal, operand, kind=None):
            options = {"decimal.variable.type": kind} if kind else {}
            context = {"columns": {"vcol": decimal_column, "fcol": fixed}, "options": options}
            return informix_module._fallback_value(Decimal(literal), operand, context)

        rounded = ("fn", "ROUND", ("vcol", ("number", Decimal(0))))
        self.assertEqual(fallback("2.5", rounded), Decimal("3"))
        self.assertEqual(fallback("1.005", "fcol"), Decimal("1.01"))
        self.assertEqual(fallback("1.005", "vcol", "decimal(5,2)"), Decimal("1.01"))
        self.assertEqual(fallback("-1.005", "fcol"), Decimal("-1.01"))
        # Under string, a fallback with more places than the function's keeps them.
        two = ("fn", "ROUND", ("vcol", ("number", Decimal(2))))
        self.assertEqual(fallback("12.345", two, "string"), "12.345")
        columns = [
            {"name": "id", "type_name": "INTEGER", "length": 4, "nullable": False},
            {"name": "big", "type_name": "INT8", "length": 10, "nullable": True},
            {"name": "qty", "type_name": "INTEGER", "length": 4, "nullable": True},
        ]
        table = Table.parse({**_table(), "columns": columns}, "demo")

        def apply(transforms):
            return informix_module._apply_column_transforms(
                table, informix_module._column_transforms({"transform_columns": transforms}), None
            )

        apply('{"big": "NVL(big, -9223372036854775808)"}')
        apply('{"qty": "NVL(qty, -2147483648)"}')
        # Only as the value that lands: under ABS, -2^31 became 2^31, which an INT column
        # can't hold, and failed in Spark on the first NULL.
        for transforms in (
            '{"qty": "ABS(NVL(qty, -2147483648))"}',
            '{"qty": "ROUND(ABS(NVL(qty, -2147483648)), 0)"}',
            '{"big": "ABS(NVL(big, -9223372036854775808))"}',
        ):
            with self.subTest(transforms=transforms):
                with self.assertRaisesRegex(InformixError, "more than a"):
                    apply(transforms)
        for transforms in (
            '{"big": "NVL(big, -9223372036854775809)"}',
            '{"qty": "NVL(qty, -2147483649)"}',
            '{"big": "NVL(big, 9223372036854775808)"}',
        ):
            with self.subTest(transforms=transforms):
                with self.assertRaisesRegex(InformixError, "more than a"):
                    apply(transforms)

    def test_an_nvl_fallback_over_round_lands_as_rounds_values_do(self):
        # Under decimal(5,2) ROUND(vcol, 2) lands as DECIMAL(6,2), for its carry: the
        # fallback 1000 was checked against that, then failed the first NULL against the
        # column's decimal(5,2). Under string, ROUND writes 12.30 and the fallback 12.3
        # landed as 12.3, so HASH gave the one number two digests.
        column = informix_module.Column.parse(
            {"name": "vcol", "type_name": "DECIMAL", "precision": 16, "scale": 255}
        )

        def fallback(literal, operand, kind):
            context = {"columns": {"vcol": column}, "options": {"decimal.variable.type": kind}}
            return informix_module._fallback_value(Decimal(literal), operand, context)

        def call(name, *digits):
            return ("fn", name, ("vcol", *(("number", Decimal(d)) for d in digits)))

        self.assertEqual(fallback("1000", call("ROUND", 2), "decimal(5,2)"), Decimal("1000.00"))
        rounded = informix_module._apply_function("ROUND", "12.3", [Decimal(2)], {})
        self.assertEqual(rounded, "12.30")
        self.assertEqual(fallback("12.3", call("ROUND", 2), "string"), rounded)
        self.assertEqual(fallback("12.3", call("TRUNC", 2), "string"), "12.30")
        self.assertEqual(fallback("120", call("ROUND", -1), "string"), "120")
        self.assertEqual(fallback("7", call("MOD", 5), "string"), "7")
        self.assertEqual(fallback("0", call("ROUND", 1), "string"), "0.0")
        # ABS keeps what it reads; the column alone drops trailing zeros, as its values do.
        self.assertEqual(fallback("12.3", ("fn", "ABS", (call("ROUND", 2),)), "string"), "12.30")
        self.assertEqual(fallback("12.30", ("fn", "ABS", ("vcol",)), "string"), "12.3")
        self.assertEqual(fallback("12.30", "vcol", "string"), "12.3")

    def test_a_password_login_does_not_look_up_a_pam_provider(self):
        # A provider answers PAM challenges only: a password login neither looks one up
        # nor imports its code.
        options = {
            "hostname": "h",
            "user": "u",
            "password": "p",
            "server": "s",
            "database": "demo",
            "authentication.provider": "acme-otp",
        }
        with (
            mock.patch.object(informix_module, "_pam_provider") as provider,
            self.assertLogs(informix_modules.LOGGER, "WARNING"),
        ):
            PurePythonInformixBridge(options)
        provider.assert_not_called()
        with mock.patch.object(informix_module, "_pam_provider") as provider:
            PurePythonInformixBridge({**options, "authentication.mode": "pam"})
        provider.assert_called_once()
        self.assertEqual(provider.call_args.args[0], "acme-otp")

    def test_key_text_is_ordered_as_informix_orders_it(self):
        # Informix compares CHAR and VARCHAR as if blank-padded: "a\n" before "a", "a " the
        # same as "a". Python's order put "a\n" after "a", and an incremental copy that
        # took a key for past its bound ended there with rows uncopied.
        order = informix_module._order_key
        self.assertLess(order(("a\n",), ()), order(("a",), ()))
        self.assertEqual(order(("a ", 1), ()), order(("a", 1), ()))
        self.assertLess(order(("a ", 1), ()), order(("a", 2), ()))
        self.assertGreater(order(("b",), ()), order(("a  ",), ()))
        # Descending columns too, and the index scan's order.
        self.assertGreater(order(("a\n",), (True,)), order(("a",), (True,)))
        scan = informix_module._index_scan_order
        self.assertLess(scan(("a\n",), (False,)), scan(("a",), (False,)))
        self.assertEqual(informix_module._index_scan_plain(scan(("a ",), (True,))), ["a "])

    def test_an_nchar_keyed_table_is_not_paged_in_python(self):
        # NCHAR and NVARCHAR order by the locale's collation, which a Python comparison of
        # the cursor and the bound can't follow: the copy is left to the blocking snapshot.
        connector = object.__new__(InformixLakeflowConnect)
        connector.options = {}
        table = Table.parse(
            {
                **_table(primary_keys=("code",)),
                "columns": [
                    {"name": "code", "type_name": "NVARCHAR", "length": 10, "nullable": False},
                    {"name": "value", "type_name": "VARCHAR", "length": 10, "nullable": True},
                ],
            },
            "demo",
        )
        self.assertEqual(connector._incremental_datetime_chunk_exprs(table, {}), ({}, False))

    def test_the_reserved_names_include_informixs_own_words(self):
        for word in ("true", "sitename", "dbservername", "current_role", "rownum", "cross"):
            self.assertEqual(informix_module._sql_name(word), f'"{word}"')

    def test_a_shard_refresh_keeps_a_tables_variable_decimal_types(self):
        # A catalog re-read knows nothing of table options: without the carry the types
        # went, the fingerprint changed, and every consumer read directly.
        columns = [
            {"name": "id", "type_name": "INTEGER", "length": 4, "nullable": False},
            {
                "name": "amount",
                "type_name": "DECIMAL",
                "length": 32,
                "precision": 32,
                "scale": 255,
                "nullable": True,
            },
        ]
        fresh = Table.parse({**_table(), "columns": columns}, "demo")
        previous = informix_module._apply_decimal_targets(
            fresh, {"decimal.variable.type": "string"}
        )
        carried = informix_module._carry_table_options(fresh, previous)
        self.assertEqual(carried.decimal_targets, previous.decimal_targets)
        self.assertEqual(
            informix_module._schema_fingerprint(carried),
            informix_module._schema_fingerprint(previous),
        )

    def test_the_compare_tool_unpacks_only_the_exports_files_and_directories(self):
        # Checked by name alone, a link the archive held could point anywhere, and a later
        # member write through it; a device or FIFO is no export either.
        import io as io_module
        import tarfile

        import compare_live_data_test_tool as tool

        def archive(*members):
            path = pathlib.Path(tempfile.mkdtemp()) / "run.tar.gz"
            with tarfile.open(path, "w:gz") as handle:
                for name, kind in members:
                    info = tarfile.TarInfo(name)
                    info.type = kind
                    data = b"1|a|\n" if kind == tarfile.REGTYPE else b""
                    if kind == tarfile.SYMTYPE:
                        info.linkname = "/etc"
                    info.size = len(data)
                    handle.addfile(info, io_module.BytesIO(data))
            return path

        output = pathlib.Path(tempfile.mkdtemp())
        good = archive(("r1", tarfile.DIRTYPE), ("r1/t.unl", tarfile.REGTYPE))
        tool.extract_source_archive(good, "r1", output)
        self.assertEqual((output / "r1" / "t.unl").read_bytes(), b"1|a|\n")
        for kind in (tarfile.SYMTYPE, tarfile.LNKTYPE, tarfile.FIFOTYPE, tarfile.CHRTYPE):
            with self.subTest(kind=kind):
                bad = archive(("r2", tarfile.DIRTYPE), ("r2/link", kind))
                with self.assertRaisesRegex(RuntimeError, "unsafe path"):
                    tool.extract_source_archive(bad, "r2", pathlib.Path(tempfile.mkdtemp()))
        with self.assertRaisesRegex(RuntimeError, "unsafe path"):
            tool.extract_source_archive(
                archive(("other/t.unl", tarfile.REGTYPE)), "r3", pathlib.Path(tempfile.mkdtemp())
            )

    def test_the_compare_tool_reads_partial_datetimes_and_other_locales(self):
        # A DATETIME YEAR TO MONTH lands as YEAR=2024:MONTH=05, which UNLOAD writes as
        # 2024-05: every row differed. And the files were read as Latin-1 whatever the
        # database's code set, with dbaccess run under the default locale.
        import argparse

        import compare_live_data_test_tool as tool
        from databricks.labs.community_connector.sources.informix.cdc_protocol import (
            _render_datetime,
        )

        for collength, unloaded, values, fraction in (
            (0x0602, "2024-05", {0: 2024, 2: 5}, ""),  # YEAR TO MONTH
            (0x0424, "05-12", {2: 5, 4: 12}, ""),  # MONTH TO DAY
            (0x078D, "10:30.123", {8: 10, 10: 30}, "123"),  # MINUTE TO FRACTION(3)
        ):
            with self.subTest(unloaded=unloaded):
                kind = tool.partial_datetime_type(collength)
                start, end = (collength >> 4) & 0xF, collength & 0xF
                landed = _render_datetime(values, fraction, start, max(0, end - 10), "x")
                self.assertEqual(tool.normalize(unloaded, kind), landed)
                self.assertEqual(tool.normalize(landed, kind), landed)
        # A timestamp and a time of day compare as they are.
        self.assertIsNone(tool.partial_datetime_type(0x0E0A))  # YEAR TO SECOND
        self.assertIsNone(tool.partial_datetime_type(0x066A))  # HOUR TO SECOND
        self.assertEqual(tool.locale_encoding("en_US.819"), "latin-1")
        self.assertEqual(tool.locale_encoding("en_US.utf8"), "utf-8")
        self.assertEqual(tool.locale_encoding("en_US.CP1252"), "cp1252")
        args = argparse.Namespace(
            tables=["t"],
            source_owner="informix",
            informix_server="informix",
            container="informix-cdc",
            database="testdb",
        )
        self.assertNotIn("DB_LOCALE", tool.source_export_command(args, "r"))
        args.db_locale = "en_US.utf8"
        command = tool.source_export_command(args, "r")
        self.assertIn("-e DB_LOCALE=en_US.utf8 -e CLIENT_LOCALE=en_US.utf8", command)

    def test_the_compare_tool_keys_a_table_by_its_key_columns_by_name(self):
        # The key's parts are column numbers. Taken as a count of leading columns, a key
        # on (b, d) keyed the compare on (a, b): rows sharing those collapsed, hiding
        # missing ones.
        import compare_live_data_test_tool as tool

        with tempfile.TemporaryDirectory() as folder:
            root = pathlib.Path(folder)
            (root / "primary_keys.unl").write_text("t|2|-4|0|\n", encoding="latin-1")
            (root / "key_columns.unl").write_text(
                "t|1|a|\nt|2|b|\nt|3|c|\nt|4|d|\n", encoding="latin-1"
            )
            keys = tool.primary_key_columns(root / "primary_keys.unl", root / "key_columns.unl")
            self.assertEqual(keys, {"t": ["b", "d"]})
            (root / "t.unl").write_text("1|1|x|1|\n1|1|y|2|\n", encoding="latin-1")
            columns = ["a", "b", "c", "d"]
            types = dict.fromkeys(columns, "STRING")
            destination = [{"a": "1", "b": "1", "c": "x", "d": "1"}]
            result = tool.compare_table(
                "t", root / "t.unl", destination, columns, types, keys["t"], root / "t.dest.unl"
            )
            self.assertEqual(result["missing_rows"], 1)
            # A count still means the leading columns.
            self.assertEqual(tool._key_names(columns, 2), ["a", "b"])

    def test_the_compare_tool_tells_a_destination_null_from_an_empty_string(self):
        # The CLI's query tool writes a NULL as "", as it writes an empty string, so a
        # NULL STRING read as "" and the 8,015 rows of tw901_claim_note with no client
        # (NULL in Informix too) showed as missing and again as extra.
        import argparse
        import re as re_module

        import compare_live_data_test_tool as tool

        table = [{"k": "1", "s": None}, {"k": "2", "s": ""}, {"k": "3", "s": "x"}]

        def cli(_args, statement):
            # Spark's casts and concat (a NULL in, a NULL out), then the CLI's rendering.
            items = statement.split("SELECT ", 1)[1].split(" FROM ", 1)[0]
            rendered = []
            for row in table:
                out = {}
                for item in re_module.findall(r"(.+?) AS `([^`]+)`(?:,|$)", items):
                    expression, alias = item
                    cast = r"CAST\(`(\w+)` AS STRING\)"
                    match = re_module.fullmatch(r"concat\('(.*)', " + cast + r"\)", expression)
                    if match:
                        value = row[match.group(2)]
                        value = None if value is None else match.group(1) + value
                    else:
                        value = row[re_module.fullmatch(cast, expression).group(1)]
                    out[alias] = "" if value is None else value
                rendered.append(out)
            return rendered

        args = argparse.Namespace(catalog="c", schema="s", destination_page_size=10)
        with mock.patch.object(tool, "databricks_query", cli), mock.patch.object(
            tool, "progress", lambda *_: None
        ):
            rows = tool.destination_rows(args, "t", ["k", "s"], ["k"])
        self.assertEqual(rows, table)

    def test_the_compare_tool_takes_a_whole_row_keyed_table_by_distinct_rows(self):
        # A keyless table keyed on the whole row (primary.keys "*") lands each distinct row
        # once. Compared by counts, a source row written twice read as one missing; by
        # distinct rows it matches, while a keyless change log still counts every copy.
        import compare_live_data_test_tool as tool

        # The demo lands change logs and silver keeps every copy, so no table is compared
        # by distinct rows unless --whole-row-key-tables names it.
        self.assertEqual(tool.WHOLE_ROW_KEY_TABLES, ())
        with tempfile.TemporaryDirectory() as folder:
            root = pathlib.Path(folder)
            (root / "t.unl").write_text("1|x|\n1|x|\n2|y|\n", encoding="latin-1")
            columns = ["a", "b"]
            types = dict.fromkeys(columns, "STRING")
            destination = [{"a": "1", "b": "x"}, {"a": "2", "b": "y"}]
            for whole_row_key, missing in ((True, 0), (False, 1)):
                with self.subTest(whole_row_key=whole_row_key):
                    result = tool.compare_table(
                        "t",
                        root / "t.unl",
                        destination,
                        columns,
                        types,
                        [],
                        root / "t.d.unl",
                        whole_row_key,
                    )
                    self.assertEqual((result["missing_rows"], result["extra_rows"]), (missing, 0))

    def test_the_ansi_live_test_connects_first_and_gives_its_slot_back(self):
        # Its first query went to a transport the bridge had not opened (session is not
        # open), and its teardown closed the transport alone, leaving the Lakebase slot
        # held and its heartbeat renewing it until the test process exited.
        import test_informix_ansi_live as live

        calls, bridges = [], []

        class Bridge:
            def __init__(self, options):
                del options
                self.transport = mock.Mock()
                self.transport.execute.side_effect = lambda *_: (
                    calls.append("execute") or [{"is_ansi": 1}]
                )
                self._lakebase_conn = self.state = mock.Mock()
                bridges.append(self)

            def _ensure_connected(self):
                calls.append("connect")

            def get_table(self, identity):
                del identity
                return {"columns": [{"name": "id"}], "primary_keys": ["id"]}

            def consistent_snapshot(self, *_):
                return 1, []

            def release_connection(self):
                calls.append("release")

        options = {"ansi.live.validation": "true", "ansi.test.table": "app.orders", "database": "d"}
        with (
            mock.patch.object(live, "_live_config", return_value=options),
            mock.patch.object(informix_module, "PurePythonInformixBridge", Bridge),
        ):
            result = unittest.TextTestRunner(stream=io.StringIO(), verbosity=0).run(
                live.AnsiSnapshotLiveTest("test_repeatable_read_snapshot_on_live_ansi_database")
            )

        self.assertTrue(result.wasSuccessful(), result.failures + result.errors)
        self.assertEqual(calls, ["connect", "execute", "release"])
        self.assertIsNone(bridges[0]._lakebase_conn)
        bridges[0].state.close.assert_called_once()

    def test_the_silver_generator_uses_auto_cdc_only_for_a_primary_key_or_unique_index(self):
        # AUTO CDC merges by the key, so it is only right where the source keeps the key
        # unique. A key the connector got from the table's configuration (primary.keys,
        # "*" or columns), with no primary key or unique index behind it, may name
        # duplicate rows: those tables take the count views, which keep every copy.
        import contextlib
        import importlib.util
        import io as io_module
        import json

        path = (
pathlib.Path(__file__).parent / "tools" / "cycles" / "silver_generate_test_tool.py"
        )
        spec = importlib.util.spec_from_file_location("silver_generate_under_test", path)
        tool = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(tool)
        tables = {
            # table: (connector key, unique indexes as (name, primary key's, colnos), NOT NULL)
            "t_pk": (["id"], [(" 100_1", 1, [1])], {"id"}),
            "t_uq": (["code"], [("ix_code", 0, [2])], {"id", "code"}),
            "t_uq_null": (["code"], [("ix_code", 0, [-2])], {"id"}),
            "t_override": (["id"], [], {"id"}),
            "t_star": (["id", "code"], [], set()),
            "t_none": ([], [("ix_other", 0, [2])], set()),
        }
        with tempfile.TemporaryDirectory() as folder:
            root = pathlib.Path(folder)
            catalog = root / "catalog"
            catalog.mkdir()
            (catalog / "columns.unl").write_text(
                "".join(
                    f"{t}|{n}|{c}|{int(c in nn)}|\n"
                    for t, (_, _, nn) in tables.items()
                    for n, c in ((1, "id"), (2, "code"))
                ),
                encoding="latin-1",
            )
            (catalog / "unique_indexes.unl").write_text(
                "".join(
                    f"{t}|{name}|{pk}.0|"
                    + "|".join(str(p) for p in (parts + [0] * 16)[:16])
                    + "|\n"
                    for t, (_, indexes, _) in tables.items()
                    for name, pk, parts in indexes
                ),
                encoding="latin-1",
            )
            objects = [
                {
                    "table": {
                        "source_table": t,
                        "table_configuration": {"qualified_source_table": f"informix.{t}"},
                    }
                }
                for t in tables
            ]
            (root / "ingest.py").write_text(
                f"pipeline_spec = {json.dumps({'connection_name': 'c', 'objects': objects})}\n"
            )
            (root / "keys.json").write_text(
                json.dumps([{"tableName": t, "primary_keys": k} for t, (k, _, _) in tables.items()])
            )
            (root / "columns.json").write_text(
                json.dumps(
                    [
                        {
                            "table_name": t,
                            "column_name": c,
                            "ordinal_position": n,
                            "full_data_type": "int",
                        }
                        for t in tables
                        for n, c in ((1, "id"), (2, "code"), (3, "_informix_op"))
                    ]
                )
            )
            argv = ["--spec", str(root / "ingest.py"), "--keys", str(root / "keys.json")]
            argv += ["--columns", str(root / "columns.json"), "--informix-catalog", str(catalog)]
            out = io_module.StringIO()
            with contextlib.redirect_stdout(out):
                tool.main(argv)
            sql = out.getvalue()
            blocks = {
                name.split(":")[0]: text
                for name, text in (
                    (part.split("\n", 1)[0], part) for part in ("\n" + sql).split("\n-- ")
                )
                if name.split(":")[0] in tables
            }
            self.assertIn("AS AUTO CDC INTO t_pk", blocks["t_pk"])
            self.assertIn("CONSTRAINT t_pk_pk PRIMARY KEY (id)", blocks["t_pk"])
            self.assertIn("the primary key", blocks["t_pk"])
            self.assertIn("AS AUTO CDC INTO t_uq", blocks["t_uq"])
            self.assertIn("unique index ix_code", blocks["t_uq"])
            self.assertIn("code INT NOT NULL", blocks["t_uq"])
            self.assertIn("CONSTRAINT t_uq_pk PRIMARY KEY (code)", blocks["t_uq"])
            # A nullable unique index column can hold NULL: AUTO CDC, no PRIMARY KEY.
            self.assertIn("AS AUTO CDC INTO t_uq_null", blocks["t_uq_null"])
            self.assertNotIn("CONSTRAINT", blocks["t_uq_null"])
            self.assertNotIn("NOT NULL", blocks["t_uq_null"])
            for keyless in ("t_override", "t_star", "t_none"):
                with self.subTest(table=keyless):
                    self.assertNotIn("AUTO CDC", blocks[keyless])
                    self.assertIn(f"MATERIALIZED VIEW {keyless}_counts", blocks[keyless])
            self.assertIn("from its configuration, not a primary key", blocks["t_override"])
            self.assertIn("Silver for informix-pipeline: 6 tables (3 keyed, 3 keyless)", sql)
            # An index naming a column the catalog lacks, and a table it does not hold, fail
            # rather than guessing.
            for name, expected in (
                ("columns.unl", "index ix_other of t_none names column"),
                ("unique_indexes.unl", "t_none: Informix table t_none"),
            ):
                lines = (catalog / name).read_text(encoding="latin-1").splitlines(True)
                (catalog / name).write_text(
                    "".join(line for line in lines if not line.startswith("t_none|")),
                    encoding="latin-1",
                )
                with self.assertRaisesRegex(SystemExit, expected):
                    with contextlib.redirect_stdout(io_module.StringIO()):
                        tool.main(argv)

    def test_the_count_compare_counts_a_whole_row_keyed_table_by_distinct_rows(self):
        # The cycles' count compare counted every row of a table keyed on the whole row,
        # whose destination holds each distinct row once: a row written twice at the source
        # read as a count mismatch, an extra run and a MISMATCH cycle while the data
        # compare matched.
        import argparse
        import base64
        import importlib.util
        import re

        import compare_live_data_test_tool as compare

        path = (
            pathlib.Path(__file__).parent / "tools" / "count_compare_test_tool.py"
        )
        spec = importlib.util.spec_from_file_location("count_compare_under_test", path)
        tool = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(tool)
        sent = []
        args = argparse.Namespace(
            source_owner="informix", informix_server="informix", container="c", database="db"
        )
        reply = "tbl cnt\ntw221d 3\ntw060 7\ntw900_member_tag 2\n"
        whole_row = ("tw221d", "tw900_member_tag")
        # Whole-row keyed tables by distinct rows; by default (the demo's silver keeps
        # every copy) none.
        for keyed in (whole_row, ()):
            sent.clear()
            with (
                mock.patch.object(compare, "WHOLE_ROW_KEY_TABLES", keyed),
                mock.patch.object(compare, "send_ssm", lambda _args, command: sent.append(command)),
                mock.patch.object(compare, "wait_ssm", lambda *_: reply),
            ):
                counts = tool.informix_counts(args)
            encoded = re.search(r"printf %s (\S+) \| base64 -d", sent[0]).group(1)
            statements = base64.b64decode(encoded).decode().splitlines()
            by_table = {line.split("'")[1]: line for line in statements if line.strip()}
            for table in whole_row:
                distinct = f"FROM (SELECT DISTINCT * FROM informix.{table});"
                if keyed:
                    self.assertIn(distinct, by_table[table])
                else:
                    self.assertIn(f"FROM informix.{table};", by_table[table])
            self.assertIn("FROM informix.tw060;", by_table["tw060"])
            self.assertNotIn("DISTINCT", by_table["tw060"])
            self.assertEqual(counts, {"tw221d": 3, "tw060": 7, "tw900_member_tag": 2})

    def test_a_hashed_key_column_may_have_a_name_that_needs_quoting(self):
        # HASH("date") on a key named date was refused: its canonical text quotes the name,
        # and was compared with HASH(date).
        table = Table.parse(
            {
                **_table(primary_keys=("date",)),
                "columns": [
                    {"name": "date", "type_name": "VARCHAR", "length": 10, "nullable": False},
                    {"name": "value", "type_name": "VARCHAR", "length": 10, "nullable": True},
                ],
            },
            "demo",
        )
        transforms = informix_module._column_transforms(
            {"transform_columns": '{"date": "HASH(\\"date\\")"}'}
        )
        hashed = informix_module._apply_column_transforms(table, transforms, "k" * 16)
        self.assertEqual(hashed.column_transforms, (("date", 'HASH("date")'),))
        with self.assertRaisesRegex(InformixError, "may only HASH key column"):
            informix_module._apply_column_transforms(
                table,
                informix_module._column_transforms(
                    {"transform_columns": '{"date": "UPPER(\\"date\\")"}'}
                ),
                "k" * 16,
            )

    def test_a_variable_decimal_option_names_columns_the_table_has_and_is_fingerprinted(self):
        columns = [
            {"name": "id", "type_name": "INTEGER", "length": 4, "nullable": False},
            {
                "name": "amount",
                "type_name": "DECIMAL",
                "length": 32,
                "precision": 32,
                "scale": 255,
                "nullable": True,
            },
            {
                "name": "price",
                "type_name": "DECIMAL",
                "length": 10,
                "precision": 10,
                "scale": 2,
                "nullable": True,
            },
        ]
        table = Table.parse({**_table(), "columns": columns}, "demo")
        apply = informix_module._apply_decimal_targets
        # Every type the default: recorded as none, and fingerprinted as before tracking.
        self.assertEqual(apply(table, {}).decimal_targets, ())
        self.assertEqual(
            informix_module._schema_fingerprint(apply(table, {})),
            informix_module._schema_fingerprint(table),
        )
        typed = apply(table, {"decimal.variable.type": "string"})
        self.assertEqual(typed.decimal_targets, (("amount", "string"),))
        self.assertNotEqual(
            informix_module._schema_fingerprint(typed), informix_module._schema_fingerprint(table)
        )
        # The default, written out, is no change.
        self.assertEqual(
            apply(table, {"decimal.variable.type": "decimal(38,18)"}).decimal_targets, ()
        )
        for raw, message in (
            ("amout:string", "names amout"),
            ("price:string", "names price"),
            ("amount:string,amount:double", "more than once"),
        ):
            with self.subTest(raw), self.assertRaisesRegex((InformixError, ValueError), message):
                apply(table, {"decimal.variable.column.type": raw})
        # Recorded in the schema state, and read back.
        state = informix_module._schema_state(typed, 100)
        self.assertEqual(
            Table.parse(state["table"], "demo").decimal_targets, (("amount", "string"),)
        )

    def test_catalog_names_are_quoted_in_sql_where_informix_would_read_them_otherwise(self):
        # Informix folds a bare name to lower case and reads an SQL word as SQL: a name the
        # catalog holds with upper case, or named like a keyword, went out bare.
        name = informix_module._sql_name
        self.assertEqual(name("orders"), "orders")
        for given in ("OrderID", "HCF_gbc", "order", "today", "HCF+gbc", "a.b"):
            self.assertEqual(name(given), '"' + given + '"')
        self.assertEqual(name('x"y'), '"x""y"')
        # Identity strings, which state keys and CDC names use, keep their form.
        self.assertEqual(informix_module._join_identity("HCF_gbc", "orders"), "HCF_gbc.orders")

    def test_a_lookup_names_upper_case_columns_delimited(self):
        seen = []

        class Transport:
            def execute(self, sql, parameters=()):
                seen.append(sql)
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.transport = Transport()
        bridge.options = {}
        with mock.patch.object(
            bridge, "_repeatable_read_transaction", return_value=contextlib.nullcontext()
        ):
            bridge.rows_by_values(
                "demo.SALES.Orders", ["OrderID", "date"], ["OrderID"], [(1,)], "X"
            )
        self.assertIn('"OrderID"', seen[0])
        self.assertIn('"date"', seen[0])
        self.assertIn('"SALES"."Orders"', seen[0])

    def test_a_row_filter_can_name_a_column_in_double_quotes(self):
        # A column whose name holds "+" or ".", or is a keyword of the grammar, could not
        # be named at all.
        tree = informix_module._parse_row_filter('"a+b" = 1 AND "null" IS NULL')
        text = informix_module._row_filter_text(tree)
        self.assertIn('"a+b" = 1', text)
        self.assertIn('"null" IS NULL', text)
        self.assertEqual(informix_module._parse_row_filter(text), tree)
        # A name that could be written bare keeps its text, and so its fingerprint.
        self.assertEqual(
            informix_module._row_filter_text(informix_module._parse_row_filter("upper = 1")),
            "upper = 1",
        )

    def test_round_on_a_38_digit_decimal_keeps_room_for_its_carry(self):
        DecimalType = informix_module.DecimalType

        def rounded(inner, text):
            operand = informix_module._RowFilterParser(text).parse_operand()
            with mock.patch.object(informix_module, "_spark_type", return_value=inner):
                return informix_module._transform_spark_type(operand, None, {})

        wide = DecimalType(38, 18)
        self.assertEqual(rounded(wide, "ROUND(v, 0)"), DecimalType(38, 0))
        self.assertEqual(rounded(wide, "ROUND(v)"), DecimalType(38, 0))
        self.assertEqual(rounded(wide, "ROUND(v, 2)"), DecimalType(38, 2))
        self.assertEqual(rounded(wide, "ROUND(v, -3)"), DecimalType(38, 0))
        self.assertEqual(rounded(wide, "ROUND(v, 18)"), wide)
        self.assertEqual(rounded(DecimalType(10, 2), "ROUND(v, 0)"), DecimalType(11, 2))

    def test_an_hpl_record_whose_last_value_ends_in_a_newline_keeps_it(self):
        # HPL writes no trailing delimiter, so a last value ending in a newline ends the
        # record in an escaped newline. The record splitter takes the terminator off; the
        # field parser then took the value's own newline (or carriage return) for it, and
        # the value lost it.
        parse = informix_module._parse_unload_fields
        split = informix_module._unl_split_records
        records, rest = split(b"1;hello\\\n\n2;cr\\\r\n3;crlf\\\r\\\n\n4;dos\r\n", b"\\")
        self.assertEqual(rest, b"")
        # A carriage return the escape precedes is data, one it does not is the terminator's.
        self.assertEqual(
            [parse(record.decode(), delimiter=";", fields=2) for record in records],
            [["1", "hello\n"], ["2", "cr\r"], ["3", "crlf\r\n"], ["4", "dos"]],
        )
        # A line passed with its terminator still loses only that.
        self.assertEqual(parse("1;hello\\\n\n", delimiter=";", fields=2), ["1", "hello\n"])
        # An escaped escape before the terminator is a literal backslash.
        self.assertEqual(parse("a\\\\|\n"), ["a\\"])
        # A record that ends in a lone escape is cut short: refused, not read as data.
        with self.assertRaisesRegex(InformixError, "lone escape character"):
            parse("1;hello\\", delimiter=";", fields=2)

    def test_unload_value_maps_types_and_empty_to_none(self):
        value = informix_module._unload_value
        self.assertIsNone(value("", "INTEGER"))
        self.assertEqual(value("42", "INTEGER"), 42)
        self.assertEqual(value("3.14", "DECIMAL(6,2)"), Decimal("3.14"))
        # UNLOAD writes a DECIMAL(12,2) 7.00 as 7.0; the live decoders give 7.00, which the
        # column's scale restores. A variable-scale one (0xFF) keeps what was written.
        for type_name in ("DECIMAL", "MONEY"):
            self.assertEqual(str(value("7.0", type_name, None, 2)), "7.00")
        self.assertEqual(str(value("1.5", "DECIMAL", None, 0xFF)), "1.5")
        long = "1234567890123456789012345678.5"
        self.assertEqual(str(value(long, "DECIMAL", None, 2)), long + "0")
        self.assertEqual(value("2.5", "FLOAT"), 2.5)
        self.assertEqual(value("2024-01-15", "DATE"), date(2024, 1, 15))
        self.assertEqual(
            value("2024-01-15 10:30:00", "DATETIME YEAR TO SECOND"),
            datetime(2024, 1, 15, 10, 30, 0),
        )
        self.assertTrue(value("t", "BOOLEAN"))
        self.assertFalse(value("f", "BOOLEAN"))
        self.assertEqual(value("hello", "VARCHAR"), "hello")

    def test_unload_value_renders_every_datetime_qualifier_as_the_live_decoders(self):
        # The qualifier is Column.length: start field in bits 8-11, end in bits 0-3
        # (YEAR=0, MONTH=2, DAY=4, HOUR=6, MINUTE=8, SECOND=10, FRACTION(n)=10+n).
        value = informix_module._unload_value
        self.assertEqual(
            value("2024-05-15 10:30:00.12345", "DATETIME", 0x00F),
            datetime(2024, 5, 15, 10, 30, 0, 123450),
        )
        self.assertEqual(value("2024-05-15", "DATETIME", 0x004), datetime(2024, 5, 15))
        self.assertEqual(value("10:30:00", "DATETIME", 0x60A), "10:30:00")
        self.assertEqual(value("10:30:00.123", "DATETIME", 0x60D), "10:30:00.123")
        self.assertEqual(value("2024-05", "DATETIME", 0x002), "YEAR=2024:MONTH=05")
        self.assertEqual(value("05-15", "DATETIME", 0x204), "MONTH=05:DAY=15")
        self.assertEqual(value("15 10", "DATETIME", 0x406), "DAY=15:HOUR=10")
        # Year 1 carries UTC, as the packed decoder's value does.
        self.assertEqual(
            value("0001-01-01 00:00:00", "DATETIME", 0x00A),
            datetime(1, 1, 1, tzinfo=timezone.utc),
        )
        with self.assertRaisesRegex(Exception, "does not match its 6 TO 10 qualifier"):
            value("10:30", "DATETIME", 0x60A)

    def test_unload_value_rejects_datetime_text_off_its_literal_shape(self):
        # Each field must follow its literal separator, and the fraction can't hold more
        # digits than the qualifier, as the packed decoder refuses: such text fails rather
        # than parsing as the nearest value.
        value = informix_module._unload_value
        for text, qualifier in (
            ("-2024-05-15", 0x004),
            ("2024/05/15", 0x004),
            ("2024-05-15T10:30:00", 0x00A),
            ("10-30-00", 0x60A),
            ("123-05", 0x204),
        ):
            with self.subTest(text=text):
                with self.assertRaisesRegex(Exception, "does not match its"):
                    value(text, "DATETIME", qualifier)
        with self.assertRaisesRegex(Exception, "carries more precision than its 6 TO 13"):
            value("10:30:00.1234", "DATETIME", 0x60D)
        # A shorter fraction pads with zeros, and surrounding blanks are ignored.
        self.assertEqual(value("10:30:00.1", "DATETIME", 0x60D), "10:30:00.100")
        self.assertEqual(value(" 2024-05-15 ", "DATETIME", 0x004), datetime(2024, 5, 15))

    def test_unload_value_drops_char_padding_like_the_live_decoders(self):
        value = informix_module._unload_value
        self.assertEqual(value("ab   ", "CHAR"), "ab")
        self.assertEqual(value("ab   ", "NCHAR"), "ab")
        self.assertEqual(value("ab   ", "VARCHAR"), "ab   ")

    def test_a_unl_record_applies_the_null_byte_mode_before_the_row_filter(self):
        columns = (
            informix_module.Column(name="id", type_name="INTEGER"),
            informix_module.Column(name="note", type_name="VARCHAR"),
        )
        table = informix_module.Table(
            database="demo", owner="app", name="notes", columns=columns, primary_keys=("id",)
        )
        shape = informix_module._shape_unl_record
        record = b"1|a\x00b|"
        self.assertIsNone(shape(record, table, 100, {}, "utf-8")["note"])  # default: null
        self.assertEqual(shape(record, table, 100, {}, "utf-8", null_byte="empty")["note"], "ab")
        self.assertEqual(shape(record, table, 100, {}, "utf-8", null_byte="keep")["note"], "a\x00b")

    def test_unl_byte_splits_cover_every_record_exactly_once(self):
        # The correctness gate: splits must tile [0,size) with no gap/overlap, each split
        # must end right after a newline (records never span a boundary), and their union
        # must be every record exactly once -- across empty, single, and multi-record
        # sizes, with a tiny target/chunk so boundary-snapping crosses chunks.
        for count in (0, 1, 3, 6, 7):
            data = b"".join(b"row-%03d|\n" % i for i in range(count))
            reader = self._reader(data)
            splits = informix_module._unl_byte_splits(
                reader, len(data), target_bytes=10, chunk_bytes=3
            )
            if splits:
                self.assertEqual(splits[0][0], 0)
                self.assertEqual(splits[-1][1], len(data))
                for (_, end), (start, _) in zip(splits, splits[1:]):
                    self.assertEqual(end, start)  # contiguous, no gap/overlap
                    self.assertEqual(data[end - 1 : end], b"\n")  # boundary after a newline
            records = []
            for start, end in splits:
                records.extend(informix_module._iter_unl_records(reader, start, end, chunk_bytes=4))
            self.assertEqual(records, [b"row-%03d|" % i for i in range(count)])

    def test_unl_byte_splits_target_bounds_the_split_size(self):
        # A ~10-byte target over 8-byte records ("row-NNN|\n") cuts one record per split.
        data = b"".join(b"row-%03d|\n" % i for i in range(5))
        reader = self._reader(data)
        splits = informix_module._unl_byte_splits(reader, len(data), target_bytes=1, chunk_bytes=64)
        # target=1 snaps to the very next newline, so every record is its own split.
        self.assertEqual(len(splits), 5)
        self.assertTrue(all(end - start == 9 for start, end in splits))

    def test_unl_byte_splits_include_a_trailing_unterminated_record(self):
        data = b"a|\nb|"  # second record has no trailing newline
        reader = self._reader(data)
        splits = informix_module._unl_byte_splits(reader, len(data), target_bytes=1, chunk_bytes=3)
        records = []
        for start, end in splits:
            records.extend(list(informix_module._iter_unl_records(reader, start, end)))
        self.assertEqual(records, [b"a|", b"b|"])

    # UNLOAD writes an embedded newline as backslash + newline and a literal backslash
    # as a doubled backslash. Record 2 below holds both, plus a value ending in an
    # escaped backslash right before its terminator (an even run: still a terminator).
    _ESCAPED = b"1|plain|\n2|line one\\\nline two|back\\\\slash|\n3|end\\\\|\n4|x|\n"
    _ESCAPED_RECORDS = [
        b"1|plain|",
        b"2|line one\\\nline two|back\\\\slash|",
        b"3|end\\\\|",
        b"4|x|",
    ]

    def test_iter_unl_records_keeps_an_escaped_newline_inside_the_record(self):
        # Regression: the reader split on every physical newline, so a record whose
        # value holds an escaped newline came out as two fragments with the wrong
        # field count (and the serve failed closed on it).
        for chunk_bytes in (1, 2, 3, 4, 7, 64):
            records = list(
                informix_module._iter_unl_records(
                    self._reader(self._ESCAPED), 0, len(self._ESCAPED), chunk_bytes=chunk_bytes
                )
            )
            self.assertEqual(records, self._ESCAPED_RECORDS, chunk_bytes)
        # The record parser then decodes the escaped newline back into the value.
        fields = informix_module._parse_unload_fields(self._ESCAPED_RECORDS[1].decode())
        self.assertEqual(fields, ["2", "line one\nline two", "back\\slash"])

    def test_unloads_empty_string_is_an_empty_string(self):
        # As a live server unloads them: || for a NULL, |\ | for an empty VARCHAR or
        # LVARCHAR, | | for one blank. The escaped space read as a blank, so an empty value
        # landed as " ", and as a key it matched none of the row's later changes.
        fields = informix_module._parse_unload_fields("1||\\ | |a |\\  |x\\ |\n")
        self.assertEqual(fields, ["1", "", " ", " ", "a ", "  ", "x "])
        value = informix_module._unload_value
        for type_name in ("VARCHAR", "NVARCHAR", "LVARCHAR"):
            self.assertIsNone(value(fields[1], type_name))
            self.assertEqual(value(fields[2], type_name), "")
            self.assertEqual(value(fields[3], type_name), " ")
            self.assertEqual(value(fields[5], type_name), "  ")
        # A CHAR's padding is dropped either way.
        self.assertEqual(value(fields[2], "CHAR"), "")
        self.assertEqual(value(fields[3], "CHAR"), "")

    def test_unl_byte_splits_never_cut_at_an_escaped_newline(self):
        # Every cut point must land after an *unescaped* newline, including when the
        # target lands exactly on the escaped newline (or its escape byte), so the
        # boundary finder has to look before the target to classify it.
        data = self._ESCAPED
        reader = self._reader(data)
        for target in range(1, len(data) + 1):
            for chunk_bytes in (1, 3, 64):
                splits = informix_module._unl_byte_splits(
                    reader, len(data), target_bytes=target, chunk_bytes=chunk_bytes
                )
                self.assertEqual(splits[0][0], 0)
                self.assertEqual(splits[-1][1], len(data))
                records = []
                for start, end in splits:
                    if end < len(data):
                        self.assertEqual(data[end - 1 : end], b"\n")
                        self.assertNotEqual(data[end - 2 : end], b"\\\n")
                    records.extend(
                        informix_module._iter_unl_records(
                            reader, start, end, chunk_bytes=chunk_bytes
                        )
                    )
                self.assertEqual(records, self._ESCAPED_RECORDS, (target, chunk_bytes))

    def test_unl_escape_disabled_treats_every_newline_as_a_terminator(self):
        data = b"a\\\nb|\nc|\n"
        reader = self._reader(data)
        plain = list(informix_module._iter_unl_records(reader, 0, len(data), escape=b""))
        self.assertEqual(plain, [b"a\\", b"b|", b"c|"])
        splits = informix_module._unl_byte_splits(
            reader, len(data), target_bytes=1, chunk_bytes=2, escape=b""
        )
        self.assertEqual(len(splits), 3)
        # An HPL job's own escape character is honoured the same way.
        data = b"a~\nb|\nc|\n"
        reader = self._reader(data)
        self.assertEqual(
            list(informix_module._iter_unl_records(reader, 0, len(data), escape=b"~")),
            [b"a~\nb|", b"c|"],
        )

    def test_iter_gzip_unl_records_honours_escaped_newlines(self):
        compressed = gzip.compress(self._ESCAPED)
        for chunk_bytes in (1, 4, 64):
            records = list(
                informix_module._iter_gzip_unl_records(
                    self._reader(compressed), len(compressed), chunk_bytes=chunk_bytes
                )
            )
            self.assertEqual(records, self._ESCAPED_RECORDS, chunk_bytes)

    def test_unl_escape_byte_requires_a_single_byte_in_the_extract_encoding(self):
        self.assertEqual(informix_module._unl_escape_byte("\\", "utf-8"), b"\\")
        self.assertEqual(informix_module._unl_escape_byte("", "utf-8"), b"")
        with self.assertRaisesRegex(InformixError, "single byte"):
            informix_module._unl_escape_byte("\u00e9", "utf-8")

    def test_unl_file_is_gzip_detects_magic_bytes(self):
        is_gzip = informix_module._unl_file_is_gzip
        self.assertTrue(is_gzip(self._reader(gzip.compress(b"1|a|\n"))))
        self.assertFalse(is_gzip(self._reader(b"1|a|\n")))
        self.assertFalse(is_gzip(self._reader(b"")))  # empty file is not gzip

    def test_iter_gzip_unl_records_matches_the_plain_iterator(self):
        # Round-trip: the records decompressed from a gzipped .unl equal the records the
        # plain iterator yields on the same bytes -- across a trailing unterminated record
        # and a chunk size far smaller than the payload so decompression crosses chunks.
        for data in (
            b"",
            b"1|a|\n",
            b"1|a|\n2|b|\n3|c|",
            b"".join(b"r-%03d|\n" % i for i in range(20)),
        ):
            compressed = gzip.compress(data)
            gz = list(
                informix_module._iter_gzip_unl_records(
                    self._reader(compressed), len(compressed), chunk_bytes=4
                )
            )
            plain = list(informix_module._iter_unl_records(self._reader(data), 0, len(data)))
            self.assertEqual(gz, plain, data)

    def test_iter_gzip_unl_records_decompresses_a_window_at_a_time(self):
        # A window of compressed bytes was decompressed whole and its records listed at
        # once: .unl text compresses a hundredfold and more, so one 4 MiB window held
        # hundreds of MiB, kept while a record-window batch paused between microbatches.
        data = (b"x" * 100 + b"|\n") * 20_000
        compressed = gzip.compress(data) + gzip.compress(b"tail|\n")
        split = informix_module._unl_split_records
        held: list[int] = []

        def recording_split(buffer, escape):
            held.append(len(buffer))
            return split(buffer, escape)

        with mock.patch.object(informix_module, "_unl_split_records", recording_split):
            records = list(
                informix_module._iter_gzip_unl_records(
                    self._reader(compressed), len(compressed), chunk_bytes=512
                )
            )

        self.assertEqual(records, [b"x" * 100 + b"|"] * 20_000 + [b"tail|"])
        self.assertLessEqual(max(held), 512 + 102)

    def test_iter_gzip_unl_records_handles_concatenated_members(self):
        # `cat a.gz b.gz` -> two gzip members; the reader must decode both, in order.
        compressed = gzip.compress(b"1|a|\n2|b|\n") + gzip.compress(b"3|c|\n4|d|\n")
        records = list(
            informix_module._iter_gzip_unl_records(
                self._reader(compressed), len(compressed), chunk_bytes=5
            )
        )
        self.assertEqual(records, [b"1|a|", b"2|b|", b"3|c|", b"4|d|"])

    def test_iter_gzip_unl_records_refuses_a_file_cut_inside_a_member(self):
        # zlib checks a member's CRC and length only at its trailer: a file cut before it
        # gave the rows it held and ended clean, so a short upload lost the rest silently.
        whole = gzip.compress(b"".join(b"r-%03d|\n" % i for i in range(200)))
        second = whole + gzip.compress(b"x|\n")
        for cut in (whole[:-8], whole[:-3], whole[: len(whole) // 2], second[:-4]):
            with self.subTest(size=len(cut)):
                with self.assertRaisesRegex(InformixError, "inside a compressed member"):
                    list(
                        informix_module._iter_gzip_unl_records(
                            self._reader(cut), len(cut), chunk_bytes=7, path="/x.unl.gz"
                        )
                    )

    def test_iter_gzip_unl_records_takes_zero_padding_after_a_member(self):
        # gzip itself skips NULs after a member; a fresh decompressor failed on them.
        compressed = gzip.compress(b"1|a|\n") + b"\0" * 9 + gzip.compress(b"2|b|\n") + b"\0" * 3
        for chunk_bytes in (1, 4, 64):
            records = list(
                informix_module._iter_gzip_unl_records(
                    self._reader(compressed), len(compressed), chunk_bytes=chunk_bytes
                )
            )
            self.assertEqual(records, [b"1|a|", b"2|b|"], chunk_bytes)

    def test_unl_readers_refuse_a_file_shorter_than_planned(self):
        # A read that comes back empty before the planned end: the file was replaced by a
        # shorter one, and the split's rest was dropped as if the file had ended.
        data = b"1|a|\n2|b|\n"
        compressed = gzip.compress(data)
        cases = (
            lambda: informix_module._iter_unl_records(
                self._reader(data), 0, len(data) + 5, path="/x.unl"
            ),
            lambda: informix_module._iter_gzip_unl_records(
                self._reader(compressed), len(compressed) + 5, path="/x.unl"
            ),
        )
        for case in cases:
            with self.assertRaisesRegex(InformixError, "short of the"):
                list(case())
