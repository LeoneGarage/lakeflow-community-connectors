"""Tests of informix_keys.py.

Key handling: unique-index keys, PAD SPACE and descending order, key overrides and decimal
coercion.
"""

from __future__ import annotations

import dataclasses
import json
import random as random_module
import threading
import types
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
    _bridge_config,
    _framework_value,
    _IndexScanSource,
    _KeylessIndexBridge,
    _table,
    informix_module,
)


class KeysContractTests(LakeflowContractCase):
    """The contract suite's tests of keys: run against the in-memory bridge."""

    def test_cdc_coerces_variable_scale_decimal_change_values(self):
        # Regression: a CDC change delivering a floating DECIMAL(p) value whose
        # magnitude needs more than p integer digits (114250 = 11425e1) used to
        # crash in Spark's convert_decimal via the decimal(38,38-p) mapping.
        bridge = FakeBridge()
        bridge.tables[0]["columns"].append(
            {
                "name": "agt_no",
                "type_name": "DECIMAL",
                "nullable": True,
                "precision": 5,
                "scale": 0xFF,
            }
        )
        for row in bridge.rows:
            row["agt_no"] = Decimal("1")
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.orders", {}, {})
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 101},
            {
                "op": "INSERT",
                "tx_id": 7,
                "lsn": 102,
                "row": {"id": 99, "value": "x", "agt_no": Decimal("114250")},
            },
            {"op": "COMMIT", "tx_id": 7, "lsn": 103},
        ]

        rows, _ = connector.read_table("app.orders", checkpoint, {})
        changed = next(row for row in rows if row["id"] == 99)
        self.assertEqual(changed["agt_no"], Decimal("114250.000000000000000000"))

    def test_a_year_one_timestamp_reaches_the_framework_tagged_utc(self):
        # The decoders tag year-1 DATETIMEs UTC so PySpark's time zone conversion cannot
        # overflow next to datetime.min; one the connector builds itself (a transform's
        # TIMESTAMP fallback) gets the same at the boundary. Other values keep their form.
        value = informix_module._framework_value
        self.assertEqual(value(datetime(1, 1, 1)), "0001-01-01T00:00:00+00:00")
        self.assertEqual(value(datetime(1, 1, 1, tzinfo=timezone.utc)), "0001-01-01T00:00:00+00:00")
        self.assertEqual(value(datetime(2024, 5, 15, 10, 30)), "2024-05-15T10:30:00")
        self.assertEqual(value(date(1, 1, 1)), "0001-01-01")
        self.assertEqual(value(7), 7)
        # And year 9999, next to datetime.max, which a zone behind UTC overflows.
        self.assertEqual(value(datetime(9999, 12, 31, 23, 59, 59)), "9999-12-31T23:59:59+00:00")
        self.assertEqual(value(date(9999, 12, 31)), "9999-12-31")

    def test_variable_decimal_type_integer_truncates_values(self):
        bridge = FakeBridge()
        bridge.tables[0]["columns"].append(
            {
                "name": "variable_amount",
                "type_name": "DECIMAL",
                "nullable": True,
                "precision": 5,
                "scale": 0xFF,
            }
        )
        bridge.rows[0]["variable_amount"] = Decimal("114250")
        bridge.rows[1]["variable_amount"] = Decimal("123.99")
        connector = self.connector(bridge)
        options = {"decimal.variable.type": "integer"}

        rows, _ = connector.read_table("app.orders", {}, options)
        self.assertEqual([row["variable_amount"] for row in rows], [114250, 123])

    def test_variable_decimal_value_overflowing_decimal_target_raises(self):
        bridge = FakeBridge()
        bridge.tables[0]["columns"].append(
            {
                "name": "variable_amount",
                "type_name": "DECIMAL",
                "nullable": True,
                "precision": 5,
                "scale": 0xFF,
            }
        )
        bridge.rows[0]["variable_amount"] = Decimal("114250")
        bridge.rows[1]["variable_amount"] = Decimal("1.00")
        connector = self.connector(bridge)
        options = {"decimal.variable.type": "decimal(5,2)"}

        with self.assertRaisesRegex(InformixError, "exceeds decimal"):
            connector.read_table("app.orders", {}, options)

    def test_framework_temporal_values_are_iso_strings(self):
        self.assertEqual(_framework_value(date(2008, 6, 16)), "2008-06-16")
        self.assertEqual(
            _framework_value(datetime(2026, 7, 20, 1, 2, 3, 456000)),
            "2026-07-20T01:02:03.456000",
        )

    def test_the_moved_row_index_keys_a_number_by_its_value(self):
        # As text, the 7 a scan recorded and the 7.00 of the same row after its key column
        # was widened to DECIMAL(12,2) were two keys. An integer keeps its form, so a scan
        # recorded before this reads the same.
        text = informix_module._index_scan_key_text
        self.assertEqual(text([7, "a"]), '[7, "a"]')
        self.assertEqual(text([Decimal("7.00")]), text([7]))
        self.assertEqual(text([Decimal("7.50")]), text([Decimal("7.5000")]))
        self.assertNotEqual(text([Decimal("7.5")]), text([7]))
        long = Decimal("1234567890123456789012345678901.5")
        self.assertEqual(json.loads(text([long])), ["1234567890123456789012345678901.5"])
        # The 7 an INTEGER key widened to FLOAT decodes as 7.0; a fraction keeps its form.
        self.assertEqual(text([7.0]), text([7]))
        self.assertEqual(text([7.5]), "[7.5]")
        self.assertEqual(text([float("nan")]), "[NaN]")

    def test_an_index_with_a_variable_scale_decimal_is_not_paged_by(self):
        # A DECIMAL(p) with no scale is staged as decimal.variable.type shapes it, a string
        # or a double, and the scan compares staged rows with rows as it reads them: an
        # index on such a column is passed over.
        source = _IndexScanSource(random_module.Random(1), transactions=0)
        raw = _table(primary_keys=())
        raw["columns"][0] = {"name": "id", "type_name": "DECIMAL", "precision": 10, "scale": 255}
        table = Table.parse(raw, "demo")
        self.assertTrue(informix_module._is_variable_scale_decimal(table.columns[0]))
        self.assertIsNone(self.connector(source)._scan_index(table, {}))
        raw["columns"][0] = {"name": "id", "type_name": "DECIMAL", "precision": 10, "scale": 2}
        self.assertIsNotNone(self.connector(source)._scan_index(Table.parse(raw, "demo"), {}))

    def test_a_variable_scale_decimal_lands_as_text_without_padding_zeros(self):
        # The packed form keeps the zeros of its unused digits: 0 decodes as 0E-134.
        column = Table.parse(_table(), "demo").columns[0]
        for value, text in (
            ("0E-134", "0"),
            ("5.0000", "5"),
            ("1E+2", "100"),
            ("-2.50", "-2.5"),
            ("-0.0", "0"),
            # Every digit of a DECIMAL(32): the default context keeps 28.
            ("12345678901234567890123456789012", "12345678901234567890123456789012"),
            ("0.12345678901234567890123456789012", "0.12345678901234567890123456789012"),
        ):
            self.assertEqual(
                informix_module._coerce_variable_decimal_value(
                    Decimal(value), column, ("string", None, None)
                ),
                text,
            )

    def test_a_variable_scale_decimal_keeps_its_digits_as_decimal_38_18(self):
        # Eleven integer digits at scale 18 are 29 digits, which decimal(38,18) holds and
        # the default decimal context does not.
        column = Table.parse(_table(), "demo").columns[0]
        coerce = informix_module._coerce_variable_decimal_value
        self.assertEqual(
            coerce(Decimal("10000000000"), column, ("decimal", 38, 18)),
            Decimal("10000000000.000000000000000000"),
        )
        self.assertEqual(
            coerce(Decimal("12345678901234567890.123456789012345678"), column, ("decimal", 38, 18)),
            Decimal("12345678901234567890.123456789012345678"),
        )
        with self.assertRaisesRegex(InformixError, "exceeds decimal"):
            coerce(Decimal("123456789012345678901"), column, ("decimal", 38, 18))

    def test_keys_with_a_year_one_datetime_compare_with_any_other(self):
        # A decoded year-1 DATETIME carries UTC and any other no zone; Python will not
        # compare the two, and a key column can hold both.
        early = datetime(1, 1, 1, tzinfo=timezone.utc)
        later = datetime(2026, 1, 1)
        order = informix_module._order_key
        self.assertLess(order([early], []), order([later], []))
        self.assertLess(order([later], [True]), order([early], [True]))

    def test_the_database_name_is_a_plain_identifier(self):
        # It goes into every statement unquoted, before the colon.
        base = {"hostname": "h", "user": "u", "password": "p", "server": "s"}
        for name in ("testdb", "stores_demo", "db$1"):
            self.assertEqual(
                informix_module._bridge_config({**base, "database": name})["database"], name
            )
        for name in ("a.b", "x:y", "db name", "1db", "db;drop"):
            with self.assertRaisesRegex(ValueError, "plain Informix database name"):
                informix_module._bridge_config({**base, "database": name})

    def test_a_blank_port_is_the_default_port(self):
        base = {"hostname": "h", "user": "u", "password": "p", "server": "s", "database": "d"}
        self.assertEqual(informix_module._bridge_config({**base, "port": ""})["port"], 9088)
        self.assertEqual(informix_module._bridge_config({**base, "port": "9089"})["port"], 9089)

    def test_a_snapshot_scan_names_each_column_once(self):
        self.assertIsNone(informix_module._snapshot_scan_columns("keyset(id, id)"))
        self.assertIsNone(informix_module._snapshot_scan_columns("keyset(id, ID desc)"))
        self.assertEqual(
            informix_module._snapshot_scan_columns("keyset(id, value desc)"),
            [("id", None), ("value", True)],
        )

    def test_a_snapshot_scan_names_columns_and_a_key_list_names_strings(self):
        # Anything between the parentheses passed as a column: keyset(a), keyset(b) and
        # keyset(123) failed only as the snapshot ran, as a column the table lacked or as a
        # table that has a key (432). And a JSON key list's null or number became the column
        # "None" or "123".
        for value in ("keyset(a), keyset(b)", "keyset(a;b)", "keyset(123)"):
            with self.subTest(value=value):
                self.assertIsNone(informix_module._snapshot_scan_columns(value))
                with self.assertRaisesRegex(ValueError, "must be one of"):
                    informix_module._snapshot_scan_value(value)
        for value in ('[null, "id"]', '["id", 123]'):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, "JSON array of column names"):
                    informix_module._parse_key_columns(value)
        self.assertEqual(informix_module._parse_key_columns('[" id ", "value"]'), ["id", "value"])

    def test_a_blank_table_option_is_a_setting_not_made(self):
        # A form sends "" for a field nobody filled in. The connection's empty values are
        # dropped as the connector starts; a table's must read as unset as well. One of
        # blanks is judged as given, as the constructor judges it, and fails by its name.
        connector = self.connector(FakeBridge())
        self.assertEqual(
            connector._table_int_option(
                {"snapshot.page.size": ""}, "snapshot.page.size", 7, minimum=1
            ),
            7,
        )
        with self.assertRaisesRegex(ValueError, "'snapshot.page.size' must be a whole number"):
            connector._table_int_option(
                {"snapshot.page.size": " "}, "snapshot.page.size", 7, minimum=1
            )
        # And at registration, not when the stream first reads it.
        with self.assertRaisesRegex(ValueError, "'cdc.max.records' must be <= 256"):
            connector.read_table_metadata("app.orders", {"cdc.max.records": "300"})
        with self.assertRaisesRegex(ValueError, "'snapshot.split.bytes' must be a whole number"):
            connector.read_table_metadata("app.orders", {"snapshot.split.bytes": "1MB"})
        self.assertTrue(informix_module._option_bool({"flag": ""}, "flag", True))
        self.assertFalse(informix_module._option_bool({"flag": " "}, "flag", False))
        with self.assertRaises(ValueError):
            informix_module._option_bool({"flag": "maybe"}, "flag", False)

    def test_numbers_past_eighty_digits_and_long_literals_keep_their_digits(self):
        # A DECIMAL(p) with no scale runs from 1E-130 to 1E+126: rounding one to a whole
        # number takes over a hundred digits, more than the context these ran under.
        huge = Decimal("1.234E+99")
        context = {"encoding": "utf-8", "hash_key": b""}
        self.assertEqual(informix_module._apply_function("ROUND", huge, [], context), huge)
        self.assertEqual(informix_module._apply_function("TRUNC", huge, ["2"], context), huge)
        self.assertEqual(
            informix_module._apply_function("MOD", huge, ["7"], context), Decimal(int(huge) % 7)
        )
        # A row_filter literal longer than the default context's 28 digits, and than 200.
        for literal in ("1234567890123456789012345678901234.5", "1." + "0" * 205 + "1"):
            self.assertEqual(
                informix_module._row_filter_literal_text(("number", Decimal(literal))),
                literal,
            )

    def test_pad_varchar_is_read_under_the_name_spark_hands_it_on_as(self):
        # Spark lowercases option keys. The reader's own options answer to either form,
        # but a copy into a plain dict, as a drain or shard reader gets, keeps the
        # lowercased one only.
        config = informix_module._bridge_config
        base = {"hostname": "h", "user": "u", "password": "p", "server": "s", "database": "d"}
        self.assertFalse(config(base)["pad_varchar"])
        self.assertTrue(config({**base, "padVarchar": "true"})["pad_varchar"])
        self.assertTrue(config({**base, "padvarchar": "true"})["pad_varchar"])
        with self.assertRaisesRegex(ValueError, "'padVarchar'"):
            config({**base, "padvarchar": "maybe"})

    def test_rows_read_again_are_looked_up_once_as_informix_compares_them(self):
        # Informix compares strings without their trailing spaces: lookups for 'abc' and
        # 'abc ' were two SELECTs of one statement, each returning both rows, and every row
        # came back twice (444). One lookup reads both, each under its own key.
        lookups = informix_module._index_scan_lookups(
            [(7, "abc"), (7, "abc "), (7, "abd"), (8, "abc")]
        )
        self.assertEqual(lookups, [(7, "abc"), (7, "abd"), (8, "abc")])

    def test_a_scan_read_refuses_a_changed_primary_keys_value_after_its_commit(self):
        # Through the bridge's own transaction: its COMMIT WORK comes before the scan's
        # check of the rows' primary.keys values, which the client keeps for it.
        class Transport:
            altered: set = set()

            def execute(self, sql, parameters=(), max_result_bytes=None):
                if "is_ansi" in sql:
                    self.altered = set()
                    return [{"is_ansi": 0}]
                self.altered = {"value"}
                return [{"id": 1, "value": "az"}]

            def execute_command(self, sql):
                del sql  # a command leaves the query's columns, as the client does

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.config = {"database": "demo"}
        bridge._null_byte = "empty"
        bridge.transport = Transport()
        connector = mock.Mock(_bridge=bridge)
        connector._snapshot_read_with_reconnect.side_effect = lambda read, **_: read()
        keyed = dataclasses.replace(
            Table.parse(_table(primary_keys=()), "demo"),
            primary_keys=("value",),
            key_only_from_option=True,
        )
        reads = informix_module._ScanReads(connector, keyed)
        with self.assertRaisesRegex(InformixError, "key or index column value, which"):
            reads.key_rows("demo.app.orders", ["id", "value"], ["id"], [1], "REPEATABLE READ")

    def test_the_scans_reads_check_the_keys_primary_keys_gives_the_rows(self):
        # The bridge checks the index columns it pages by; the rows' primary.keys values,
        # which find a moved row and take it out of the pages, are checked as they come.
        checked = []
        bridge = mock.Mock()
        bridge.snapshot_chunk.return_value = (5, [])
        bridge._unaltered.side_effect = lambda keys, identity: checked.append((keys, identity))
        connector = mock.Mock(_bridge=bridge)
        connector._snapshot_read_with_reconnect.side_effect = lambda read, **_: read()
        keyed = dataclasses.replace(
            Table.parse(_table(primary_keys=()), "demo"),
            primary_keys=("value",),
            key_only_from_option=True,
        )
        informix_module._ScanReads(connector, keyed).snapshot_chunk("demo.app.orders")
        self.assertEqual(checked, [(("value",), "demo.app.orders")])
        checked.clear()
        keyless = Table.parse(_table(primary_keys=()), "demo")
        informix_module._ScanReads(connector, keyless).snapshot_chunk()
        self.assertEqual(checked, [])

    def test_a_keyed_change_log_reads_its_snapshot_by_the_index_scan(self):
        # Through read_table: a table with a key of its own on the append path took the
        # consistent snapshot, which follows no changes; merged by its key it still does.
        bridge = _KeylessIndexBridge()
        bridge.tables[0]["primary_keys"] = ["id"]
        bridge.rows = [{"id": number, "value": "v"} for number in range(1, 6)]
        calls = []
        plain = bridge.consistent_snapshot

        def counted(*args, **kwargs):
            calls.append(1)
            return plain(*args, **kwargs)

        bridge.consistent_snapshot = counted
        options = {"snapshot.mode": "initial", "snapshot.page.size": "2"}
        connector = self.connector(bridge, registration_scope="keyed-change-log")
        ids, offset = self._snapshot_ids(connector, {**options, "append.only.ingestion": "true"})
        self.assertEqual(ids, [1, 2, 3, 4, 5])
        self.assertEqual(offset["phase"], "stream")
        self.assertEqual(calls, [])
        merged = self.connector(bridge, registration_scope="keyed-merged")
        ids, _offset = self._snapshot_ids(merged, options)
        self.assertEqual(ids, [1, 2, 3, 4, 5])
        self.assertEqual(calls, [1])

    def test_an_index_key_reads_the_same_from_a_row_a_staged_row_and_the_manifest(self):
        # A change's key is matched to staged rows read back from a page, and to the page
        # bounds the manifest stores as JSON: decimals, dates and padded characters must
        # come back equal to the values a source row carries.
        raw = {
            "amount": Decimal("10.50"),
            "day": date(2026, 11, 14),
            "code": "ab   ",
            "id": 7,
        }
        keys = list(raw)
        key = informix_module._index_scan_key(raw, keys)
        staged = informix_module._decode_snapshot_stage_value(
            informix_module._encode_snapshot_stage_value(informix_module._framework_row(raw))
        )
        self.assertEqual(informix_module._index_scan_key(staged, keys), key)
        descending = [False, True, False, True]
        order = informix_module._index_scan_order(key, descending)
        stored = json.loads(
            json.dumps(
                informix_module._encode_snapshot_stage_value(
                    informix_module._index_scan_plain(order)
                )
            )
        )
        self.assertEqual(tuple(informix_module._decode_snapshot_stage_value(stored)), key)
        # A descending column orders the other way.
        later = informix_module._index_scan_order((*key[:3], 8), descending)
        self.assertLess(later, order)

    def test_locale_defaults(self):
        config = _bridge_config(
            {
                "hostname": "host",
                "database": "db",
                "user": "user",
                "password": "secret",
                "server": "srv",
            }
        )
        self.assertEqual(config["db_locale"], "en_US.819")
        self.assertEqual(config["client_locale"], "en_US.utf8")

    def test_a_real_read_that_truncates_records_the_streak_in_its_checkpoint(self):
        # End-to-end through read_table, not just the helper: a read capped by
        # max.records.per.batch must leave the streak in the durable checkpoint, and
        # the next read that drains the log must clear it. Removing the recording
        # from _read_stream leaves every helper-level test passing, so this is the
        # test that actually pins the wiring.
        bridge = FakeBridge()
        connector = self.connector(bridge, **{"max.records.per.batch": "1"})
        _, checkpoint = connector.read_table("app.orders", {}, {})

        # Two committed transactions, one row each, against a budget of one row.
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 1, "lsn": 101},
            {"op": "INSERT", "tx_id": 1, "lsn": 102, "row": {"id": 91, "value": "a"}},
            {"op": "COMMIT", "tx_id": 1, "lsn": 103},
            {"op": "BEGIN", "tx_id": 2, "lsn": 104},
            {"op": "INSERT", "tx_id": 2, "lsn": 105, "row": {"id": 92, "value": "b"}},
            {"op": "COMMIT", "tx_id": 2, "lsn": 106},
            {"op": "TIMEOUT", "lsn": 107},
        ]

        rows, truncated = connector.read_table("app.orders", checkpoint, {})
        self.assertEqual(len(list(rows)), 1, "the row budget did not cap this read")
        self.assertEqual(
            truncated.get("backlog_streak"),
            1,
            "a read capped by its row budget recorded no streak",
        )

        # Draining the remainder must clear the streak: priority may not outlive
        # the backlog that earned it.
        bridge.changes = [{"op": "TIMEOUT", "lsn": 200}]
        _, drained = connector.read_table("app.orders", truncated, {})
        self.assertNotIn("backlog_streak", drained, "a drained read kept a stale backlog streak")

    def test_dropped_mount_max_retries_rejects_a_useless_bound(self):
        # Refused when the connector is built: read only when a mount drops, a bad value
        # waited for the fault to fail the read.
        for value in ("0", "x"):
            with (
                self.subTest(value=value),
                self.assertRaisesRegex(ValueError, "dropped.mount.max.retries"),
            ):
                self.connector(FakeBridge(), **{"dropped.mount.max.retries": value})

    def test_partitioned_small_embedded_batch_is_sized_in_one_call(self):
        # An embedded batch under the bound is measured with one json.dumps of the whole
        # batch, not one per row, and stays a single partition.
        connector = self._partitioned_connector()
        start = {"phase": "stream", "commit_lsn": "5"}
        end = {"phase": "stream", "commit_lsn": "6"}
        rows = [{"id": i, "value": f"v{i}"} for i in range(5)]
        with (
            mock.patch.object(connector, "_read_upserts", return_value=(iter(rows), end)),
            mock.patch.object(informix_module.json, "dumps", wraps=json.dumps) as dumps,
        ):
            connector.latest_offset("app.orders", {}, start)
            partitions = connector.get_partitions("app.orders", {}, start, end)

        serialized = [call.args[0] for call in dumps.call_args_list]
        self.assertEqual(len(partitions), 1)
        self.assertIn(rows, serialized)
        self.assertFalse([value for value in serialized if value in rows])

    def test_a_copy_in_flight_finishes_after_its_mode_changes(self):
        # A keyed table's copy went on only under incremental or auto_snapshot: under another
        # mode its cursor was dropped, or (initial_only) its stream stopped, and the rows it
        # had yet to copy were never read.
        for mode in ("initial", "cdc_only", "initial_only", "recovery"):
            with self.subTest(mode=mode):
                bridge = FakeBridge()
                bridge.rows = [{"id": i, "value": f"v{i}"} for i in (1, 2, 3)]
                opts = {"snapshot.mode": "incremental", "snapshot.page.size": "1"}
                first, offset = self.connector(bridge).read_table("app.orders", {}, opts)
                self.assertFalse(offset["incremental"]["done"])
                copied = {row["id"] for row in first}
                changed = {"snapshot.mode": mode, "snapshot.page.size": "1"}
                connector = self.connector(bridge)
                for _ in range(6):
                    rows, offset = connector.read_table("app.orders", offset, changed)
                    copied |= {row["id"] for row in rows if row.get("_informix_op") == "r"}
                    if "incremental" not in offset:
                        break

                self.assertNotIn("incremental", offset)
                self.assertEqual(copied, {1, 2, 3})

    def test_a_reader_three_steps_behind_on_a_wildcard_key_follows_each_recorded_step(self):
        # An add, a drop and an add, the pipeline run between each as the README asks. A
        # reader still at the first schema steps one recorded change at a time; the drop
        # and the add after its next step are two steps, not one change it must refuse.
        _, _, read, checkpoints = self._wildcard_history(
            [self._add("z"), self._drop("value"), self._add("y")]
        )

        step = read("lagging", checkpoints[0])

        self.assertEqual(step["schema_fingerprint"], checkpoints[1]["schema_fingerprint"])
        for expected in checkpoints[2:]:
            step = read("lagging", step)
            self.assertEqual(step["schema_fingerprint"], expected["schema_fingerprint"])

    def test_a_table_option_set_on_the_connection_is_refused(self):
        # The pipeline reads a table's metadata with its table_configuration alone, but
        # its reads with the connection's options too. primary.keys on the connection
        # keyed the stream of a table registered keyless (append, no delete flow), so its
        # deletes were dropped. Such an option is refused unless the table sets the same.
        connector, _ = self._keyless_connector(**{"primary.keys": "id"})

        with self.assertRaisesRegex(ValueError, "'primary.keys' is a table option"):
            connector.read_table_metadata("app.orders", {})
        with self.assertRaisesRegex(ValueError, "'primary.keys' is a table option"):
            connector.read_table_metadata("app.orders", {"primary.keys": "id,value"})
        metadata = connector.read_table_metadata("app.orders", {"primary.keys": "id"})
        self.assertEqual(metadata["primary_keys"], ["id"])
        # Every option the connector takes from a table's options alone.
        for name in informix_module._TABLE_ONLY_OPTIONS:
            other, _ = self._keyless_connector(**{name: "x"})
            with self.assertRaises(ValueError) as caught:
                other.read_table_metadata("app.orders", {})
            self.assertIn(f"'{name}' is a table option", str(caught.exception))

    def test_boolean_options_reject_unknown_values(self):
        required = {
            "hostname": "localhost",
            "database": "demo",
            "user": "user",
            "password": "password",
            "server": "server",
        }
        for name in ("encrypt", "padVarchar", "redirect.enabled"):
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, name):
                if name == "redirect.enabled":
                    informix_module._option_bool({name: "treu"}, name, False)
                else:
                    informix_module._bridge_config({**required, name: "treu"})


class KeyIndexDirectionsTests(unittest.TestCase):
    def test_a_lost_lease_refuses_the_read_like_every_other_bridge_operation(self):
        # Unserialized, the read raced the lease-loss shutdown and failed with a bare
        # protocol error instead of the capacity error the retry handlers expect.
        bridge = informix_module.PurePythonInformixBridge(
            {
                "hostname": "localhost",
                "database": "demo",
                "user": "informix",
                "password": "secret",
                "server": "demo_on",
            }
        )
        bridge.transport = mock.Mock()
        bridge._connection_lease_lost.set()

        with self.assertRaises(informix_module.ConnectionCapacityUnavailable):
            bridge.key_index_directions("demo.app.orders", ["id"])
        bridge.transport.execute.assert_not_called()


class UniqueIndexPrimaryKeyPromotionTests(unittest.TestCase):
    """A physically key-less table with no primary key is promoted to keyed on a UNIQUE
    index, so it takes the resumable keyed path instead of the one-shot key-less drain.
    Selection is deterministic: fewest columns, ties broken by index name ascending, and
    only all-NOT-NULL indexes qualify (a primary key must be non-null)."""

    @staticmethod
    def _uidx(name, *columns):
        # (idxname, part1..part16) as a positional row, key columns then zero padding.
        return (name, *columns) + (0,) * (16 - len(columns))

    def test_selects_a_single_not_null_index(self):
        key = informix_module._select_unique_index_key(
            [("u_a", [1, 0])], {1: "a", 2: "b"}, {"a": False, "b": False}
        )
        self.assertEqual(key, [("a", False)])

    def test_prefers_the_index_with_fewest_columns(self):
        indexes = [("u_wide", [1, 2, 0]), ("u_narrow", [3, 0])]
        key = informix_module._select_unique_index_key(
            indexes, {1: "a", 2: "b", 3: "c"}, {"a": False, "b": False, "c": False}
        )
        self.assertEqual(key, [("c", False)])

    def test_breaks_column_count_ties_on_index_name_ascending(self):
        indexes = [("u_z", [1, 0]), ("u_a", [2, 0])]  # both one column
        key = informix_module._select_unique_index_key(
            indexes, {1: "a", 2: "b"}, {"a": False, "b": False}
        )
        self.assertEqual(key, [("b", False)])  # chosen from u_a, the lexically first name

    def test_skips_an_index_with_a_nullable_column(self):
        indexes = [("u_null", [3, 0]), ("u_ok", [1, 2, 0])]
        key = informix_module._select_unique_index_key(
            indexes, {1: "a", 2: "b", 3: "n"}, {"a": False, "b": False, "n": True}
        )
        # u_null is fewer columns but nullable, so the wider all-NOT-NULL index wins.
        self.assertEqual(key, [("a", False), ("b", False)])

    def test_descending_column_is_included_by_magnitude_in_key_order(self):
        # A descending index column is a negative part; it is still part of the key,
        # and its direction is reported so paging can match the index's own order.
        key = informix_module._select_unique_index_key(
            [("u", [-2, 1, 0])], {1: "a", 2: "b"}, {"a": False, "b": False}
        )
        self.assertEqual(key, [("b", True), ("a", False)])

    def test_unknown_column_disqualifies_the_index(self):
        key = informix_module._select_unique_index_key([("u", [9, 0])], {1: "a"}, {"a": False})
        self.assertEqual(key, [])

    def test_no_unique_index_stays_key_less(self):
        self.assertEqual(informix_module._select_unique_index_key([], {1: "a"}, {"a": False}), [])

    def test_describe_promotes_unique_index_when_no_primary_key(self):
        class CatalogTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                if "syscolumns" in sql:
                    return [
                        {"colname": "id", "coltype": 258, "collength": 4, "colno": 1, "tabid": 7},
                        {"colname": "code", "coltype": 258, "collength": 8, "colno": 2, "tabid": 7},
                    ]
                if "constrtype='P'" in sql:
                    return []  # no primary-key constraint
                if "idxtype='U'" in sql:
                    return [UniqueIndexPrimaryKeyPromotionTests._uidx("u_code", 2)]
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.config = {"database": "demo"}
        bridge.transport = CatalogTransport()

        table = bridge._describe_table("app", "orders")
        self.assertEqual(table["primary_keys"], ["code"])

    def test_a_unique_index_on_a_column_no_read_can_carry_stands_in_for_no_key(self):
        # The fewest-column index held a BYTE column, which a key can't be left out for: the
        # table failed (341) where its other unique index would do. A table that reads today
        # keeps its key.
        class CatalogTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                if "syscolumns" in sql:
                    return [
                        {"colname": "id", "coltype": 258, "collength": 4, "colno": 1, "tabid": 7},
                        {"colname": "photo", "coltype": 267, "colno": 2, "tabid": 7}  # BYTE
                        | {"collength": 6},
                        {"colname": "code", "coltype": 258, "collength": 4, "colno": 3, "tabid": 7},
                    ]
                if "constrtype='P'" in sql:
                    return []
                if "idxtype='U'" in sql:
                    return [
                        UniqueIndexPrimaryKeyPromotionTests._uidx("u_photo", 2),
                        UniqueIndexPrimaryKeyPromotionTests._uidx("u_id_code", 1, 3),
                    ]
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.config = {"database": "demo"}
        bridge.transport = CatalogTransport()

        self.assertEqual(bridge._describe_table("app", "orders")["primary_keys"], ["id", "code"])

    def test_describe_stays_key_less_when_promotion_is_disabled(self):
        seen = []

        class CatalogTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                seen.append(sql)
                if "syscolumns" in sql:
                    return [
                        {"colname": "id", "coltype": 258, "collength": 4, "colno": 1, "tabid": 7}
                    ]
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"primary.key.from.unique.index": "false"}
        bridge.config = {"database": "demo"}
        bridge.transport = CatalogTransport()

        table = bridge._describe_table("app", "orders")
        self.assertEqual(table["primary_keys"], [])
        self.assertFalse(any("idxtype='U'" in sql for sql in seen))  # not even queried

    def test_discovery_promotes_unique_index_like_describe(self):
        # list_tables seeds the connector's table cache, so a table keyed only by a UNIQUE
        # index must come back keyed exactly as _describe_table keys it; a table with a
        # primary key keeps it, and the option off skips the index query.
        def parts(*colnos):
            return {f"part{i + 1}": (colnos[i] if i < len(colnos) else 0) for i in range(16)}

        seen = []

        class CatalogTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                seen.append(sql)
                if "syscolumns" in sql:
                    return [
                        {
                            "colname": column,
                            "coltype": 258,
                            "collength": 4,
                            "colno": colno,
                            "tabid": tabid,
                            "extended_id": 0,
                            "extended_name": None,
                            "extended_owner": None,
                            "owner": "app",
                            "tabname": name,
                        }
                        for tabid, name in ((7, "codes"), (8, "orders"))
                        for column, colno in (("id", 1), ("code", 2))
                    ]
                if "constrtype='P'" in sql:
                    return [{**parts(1), "owner": "app", "tabname": "orders"}]
                if "idxtype='U'" in sql:
                    return [
                        {"idxname": "u_code", **parts(2), "owner": "app", "tabname": name}
                        for name in ("codes", "orders")
                    ]
                return []

        for options, codes_key in (
            ({}, ["code"]),
            ({"primary.key.from.unique.index": "false"}, []),
        ):
            with self.subTest(options=options):
                seen.clear()
                bridge = object.__new__(PurePythonInformixBridge)
                bridge.options = options
                bridge.config = {"database": "demo"}
                bridge.transport = CatalogTransport()
                tables = {table["name"]: table for table in bridge.list_tables()}
                self.assertEqual(tables["codes"]["primary_keys"], codes_key)
                self.assertEqual(tables["orders"]["primary_keys"], ["id"])
                self.assertIs(any("idxtype='U'" in sql for sql in seen), bool(codes_key))


class NullableIndexPromotionTests(unittest.TestCase):
    """A UNIQUE index with a nullable column is normally rejected as a key. The per-table
    allow.nullable.index option lets the operator opt in when no non-null key exists."""

    @staticmethod
    def _catalog_bridge():
        class CatalogTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                del parameters, max_result_bytes
                if "syscolumns" in sql:
                    # code is nullable; the only unique index (u_code) covers it.
                    return [
                        {
                            "colname": "id",
                            "coltype": 258,
                            "collength": 4,
                            "colno": 1,
                            "tabid": 7,
                        },
                        {
                            "colname": "code",
                            "coltype": 2,
                            "collength": 8,
                            "colno": 2,
                            "tabid": 7,
                        },
                    ]
                if "constrtype='P'" in sql:
                    return []
                if "idxtype='U'" in sql:
                    return [UniqueIndexPrimaryKeyPromotionTests._uidx("u_code", 2)]
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.config = {"database": "demo"}
        bridge.transport = CatalogTransport()
        return bridge

    def test_select_allows_nullable_columns_when_requested(self):
        indexes = [("u", [1, 0])]
        # Nullable column: rejected by default, accepted when allow_nullable is set.
        self.assertEqual(
            informix_module._select_unique_index_key(indexes, {1: "a"}, {"a": True}), []
        )
        self.assertEqual(
            informix_module._select_unique_index_key(
                indexes, {1: "a"}, {"a": True}, allow_nullable=True
            ),
            [("a", False)],
        )

    def test_describe_reports_nullable_candidate_but_not_a_key(self):
        # Discovery leaves the table key-less (the only unique index has a nullable
        # column) but records the candidate for the connector to promote.
        table = self._catalog_bridge()._describe_table("app", "orders")
        self.assertEqual(table["primary_keys"], [])
        self.assertEqual(table["nullable_index_key"], [["code", False]])

    def test_promotion_off_by_default(self):
        connector = object.__new__(InformixLakeflowConnect)
        table = informix_module.Table.parse(
            self._catalog_bridge()._describe_table("app", "orders"), "demo"
        )
        promoted = connector._apply_nullable_index_promotion(table, {})
        self.assertEqual(promoted.primary_keys, ())  # still key-less
        self.assertFalse(promoted.key_from_nullable_index)

    def test_promotion_on_when_opted_in(self):
        connector = object.__new__(InformixLakeflowConnect)
        table = informix_module.Table.parse(
            self._catalog_bridge()._describe_table("app", "orders"), "demo"
        )
        promoted = connector._apply_nullable_index_promotion(
            table, {"allow.nullable.index": "true"}
        )
        self.assertEqual(promoted.primary_keys, ("code",))
        self.assertTrue(promoted.key_from_nullable_index)

    def test_explicit_primary_keys_wins_over_promotion(self):
        connector = object.__new__(InformixLakeflowConnect)
        connector._override_direction_cache = {}
        connector._bridge_instance = self._catalog_bridge()
        table = informix_module.Table.parse(
            self._catalog_bridge()._describe_table("app", "orders"), "demo"
        )
        # Both options set: primary.keys is applied last and takes precedence.
        keyed = connector._apply_key_options(
            table, {"allow.nullable.index": "true", "primary.keys": "id"}
        )
        self.assertEqual(keyed.primary_keys, ("id",))
        self.assertTrue(keyed.key_override)
        self.assertFalse(keyed.key_from_nullable_index)

    def test_refresh_preserves_nullable_promotion(self):
        connector = object.__new__(InformixLakeflowConnect)
        connector._tables = None
        connector._bridge_instance = self._catalog_bridge()
        table = informix_module.Table.parse(
            self._catalog_bridge()._describe_table("app", "orders"), "demo"
        )
        promoted = connector._apply_nullable_index_promotion(
            table, {"allow.nullable.index": "true"}
        )

        refreshed = connector._refresh_table_schema(promoted, None)

        self.assertEqual(refreshed.primary_keys, ("code",))
        self.assertTrue(refreshed.key_from_nullable_index)

    def test_refresh_sees_the_promoted_index_dropped(self):
        # The index the key was promoted from is gone: the refresh reads the table as
        # key-less, so the change is seen as the key drift it is.
        connector = object.__new__(InformixLakeflowConnect)
        connector._tables = None
        bridge = self._catalog_bridge()
        connector._bridge_instance = bridge
        table = informix_module.Table.parse(bridge._describe_table("app", "orders"), "demo")
        promoted = connector._apply_nullable_index_promotion(
            table, {"allow.nullable.index": "true"}
        )
        execute = bridge.transport.execute

        def without_unique_index(sql, parameters=(), max_result_bytes=None):
            return [] if "idxtype='U'" in sql else execute(sql, parameters, max_result_bytes)

        bridge.transport.execute = without_unique_index

        refreshed = connector._refresh_table_schema(promoted, None)

        self.assertEqual(refreshed.primary_keys, ())
        self.assertFalse(refreshed.key_from_nullable_index)

    def test_refresh_keeps_an_override_over_a_promoted_key_from_the_table(self):
        # primary.keys applied over a promoted nullable index: the key is not the option's
        # alone, so the snapshot pages by it. The catalog's re-read has no key, and the
        # refresh kept the classification rather than reading the table as keyless.
        connector = object.__new__(InformixLakeflowConnect)
        connector._tables = None
        connector._override_direction_cache = {}
        connector._bridge_instance = self._catalog_bridge()
        table = informix_module.Table.parse(
            self._catalog_bridge()._describe_table("app", "orders"), "demo"
        )
        keyed = connector._apply_key_options(
            table, {"allow.nullable.index": "true", "primary.keys": "id"}
        )
        self.assertFalse(keyed.key_only_from_option)

        refreshed = connector._refresh_table_schema(keyed, None)

        self.assertEqual(refreshed.primary_keys, ("id",))
        self.assertFalse(refreshed.key_only_from_option)
        self.assertEqual(
            informix_module._schema_fingerprint(refreshed),
            informix_module._schema_fingerprint(keyed),
        )


class MixedDirectionKeyTests(unittest.TestCase):
    """A key index with a DESC column is paged in the index's own order so a forward
    scan serves it without a sort. Directions flow from catalog discovery through the
    Table to the paging queries and the key-bound read; an all-ascending key is
    unaffected (carries no directions and behaves exactly as before)."""

    @staticmethod
    def _pk_row(*parts):
        # A sysconstraints/sysindexes key row: part1..part16, key columns then 0 pad.
        padded = list(parts) + [0] * (16 - len(parts))
        return {f"part{i + 1}": padded[i] for i in range(16)}

    def test_order_key_orders_descending_columns_in_reverse(self):
        order_key = informix_module._order_key
        desc = (False, True)  # (ASC, DESC)
        # Within one leading value, the DESC column ranks a larger value first.
        self.assertLess(order_key((1, 9), desc), order_key((1, 5), desc))
        # The ascending leading column still dominates.
        self.assertLess(order_key((1, 0), desc), order_key((2, 99), desc))
        # Equality and >= behave.
        self.assertTrue(order_key((1, 5), desc) >= order_key((1, 5), desc))
        self.assertFalse(order_key((1, 5), desc) > order_key((1, 5), desc))
        # Empty / all-ascending is the plain tuple order, untouched.
        self.assertEqual(order_key((1, 2), ()), (1, 2))
        self.assertLess(order_key((1, 5), (False, False)), order_key((1, 9), (False, False)))

    def test_primary_key_constraint_captures_column_directions(self):
        class CatalogTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                del parameters, max_result_bytes
                if "syscolumns" in sql:
                    return [
                        {"colname": "a", "coltype": 258, "collength": 4, "colno": 1, "tabid": 7},
                        {"colname": "b", "coltype": 258, "collength": 4, "colno": 2, "tabid": 7},
                    ]
                if "constrtype='P'" in sql:
                    return [MixedDirectionKeyTests._pk_row(1, -2)]  # a ASC, b DESC
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.config = {"database": "demo"}
        bridge.transport = CatalogTransport()

        table = bridge._describe_table("app", "t")
        self.assertEqual(table["primary_keys"], ["a", "b"])
        self.assertEqual(table["key_descending"], [False, True])

    def test_all_ascending_key_carries_no_directions(self):
        class CatalogTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                del parameters, max_result_bytes
                if "syscolumns" in sql:
                    return [
                        {"colname": "a", "coltype": 258, "collength": 4, "colno": 1, "tabid": 7},
                        {"colname": "b", "coltype": 258, "collength": 4, "colno": 2, "tabid": 7},
                    ]
                if "constrtype='P'" in sql:
                    return [MixedDirectionKeyTests._pk_row(1, 2)]
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.config = {"database": "demo"}
        bridge.transport = CatalogTransport()

        table = bridge._describe_table("app", "t")
        self.assertEqual(table["primary_keys"], ["a", "b"])
        self.assertEqual(table["key_descending"], [])  # normalized: nothing extra to carry

    def test_table_parse_round_trips_directions_and_checks_arity(self):
        raw = {
            "database": "demo",
            "owner": "app",
            "name": "t",
            "columns": [
                {"name": "a", "type_name": "INTEGER", "nullable": False},
                {"name": "b", "type_name": "INTEGER", "nullable": False},
            ],
            "primary_keys": ["a", "b"],
            "key_descending": [False, True],
        }
        table = informix_module.Table.parse(raw, "demo")
        self.assertEqual(table.key_descending, (False, True))
        # A directions list that does not match the key arity is rejected.
        with self.assertRaisesRegex(informix_module.InformixError, "Key direction metadata"):
            informix_module.Table.parse({**raw, "key_descending": [True]}, "demo")

    @staticmethod
    def _keyless_table(*columns):
        return informix_module.Table(
            "demo",
            "app",
            "t",
            tuple(
                informix_module.Column(name, "INTEGER", False, 4, None, None, True)
                for name in columns
            ),
            (),  # physically keyless; a primary.keys override supplies the key
        )

    @staticmethod
    def _override_connector(index_directions):
        connector = object.__new__(InformixLakeflowConnect)
        connector._override_direction_cache = {}

        class _StubBridge:
            def __init__(self):
                self.calls = 0

            def key_index_directions(self, identity, columns):
                del identity
                self.calls += 1
                return index_directions.get(tuple(columns))

        connector._bridge_instance = _StubBridge()
        return connector

    def test_override_adopts_a_matching_index_direction(self):
        # primary.keys names the columns of the (a ASC, b DESC) index; the override
        # picks up that index's directions so it pages in the index's own order.
        connector = self._override_connector({("a", "b"): [False, True]})
        table = self._keyless_table("a", "b")

        overridden = connector._apply_primary_key_override(table, {"primary.keys": "a,b"})

        self.assertEqual(overridden.primary_keys, ("a", "b"))
        self.assertEqual(overridden.key_descending, (False, True))

    def test_override_pages_ascending_when_no_index_matches(self):
        # No index matches the override columns, so paging stays all-ascending.
        connector = self._override_connector({})
        table = self._keyless_table("a", "b")

        overridden = connector._apply_primary_key_override(table, {"primary.keys": "a,b"})

        self.assertEqual(overridden.primary_keys, ("a", "b"))
        self.assertEqual(overridden.key_descending, ())

    def test_override_lookup_is_memoized_per_table_and_key(self):
        connector = self._override_connector({("a", "b"): [False, True]})
        table = self._keyless_table("a", "b")

        for _ in range(3):
            connector._apply_primary_key_override(table, {"primary.keys": "a,b"})

        self.assertEqual(connector._bridge_instance.calls, 1)  # one catalog lookup, then cached

    def test_override_restating_catalog_key_keeps_discovered_directions(self):
        # When primary.keys just restates the discovered key, its already-known
        # directions are kept and no catalog lookup happens.
        connector = self._override_connector({})  # would return None if consulted
        table = informix_module.Table(
            "demo",
            "app",
            "t",
            (
                informix_module.Column("a", "INTEGER", False, 4, None, None, True),
                informix_module.Column("b", "INTEGER", False, 4, None, None, True),
            ),
            ("a", "b"),
            key_descending=(False, True),
        )

        overridden = connector._apply_primary_key_override(table, {"primary.keys": "a,b"})

        self.assertTrue(overridden.key_override)
        self.assertEqual(overridden.key_descending, (False, True))
        self.assertEqual(connector._bridge_instance.calls, 0)  # discovered directions reused

    def test_refresh_preserves_override_directions(self):
        # A schema refresh of an overridden table must keep the adopted key-index
        # directions, or a mixed-direction override would revert to ascending
        # paging mid-copy (and trip the key-order guard).
        connector = object.__new__(InformixLakeflowConnect)
        connector._tables = None

        class _StubBridge:
            def get_table(self, identity):
                del identity
                return {
                    "database": "demo",
                    "owner": "app",
                    "name": "t",
                    "columns": [
                        {"name": "a", "type_name": "INTEGER", "nullable": False},
                        {"name": "b", "type_name": "INTEGER", "nullable": False},
                    ],
                    "primary_keys": [],  # physically keyless; the override supplies the key
                }

        connector._bridge_instance = _StubBridge()
        overridden = informix_module.Table(
            "demo",
            "app",
            "t",
            (
                informix_module.Column("a", "INTEGER", False, 4, None, None, True),
                informix_module.Column("b", "INTEGER", False, 4, None, None, True),
            ),
            ("a", "b"),
            key_override=True,
            key_descending=(False, True),
        )

        refreshed = connector._refresh_table_schema(overridden, None)

        self.assertEqual(refreshed.primary_keys, ("a", "b"))
        self.assertEqual(refreshed.key_descending, (False, True))

    def test_key_index_directions_matches_index_columns_in_order(self):
        class CatalogTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                del parameters, max_result_bytes
                if "syscolumns" in sql:
                    return [
                        {"colname": "a", "colno": 1},
                        {"colname": "b", "colno": 2},
                        {"colname": "c", "colno": 3},
                    ]
                if "sysindexes" in sql:
                    # One index on (a ASC, b DESC); b is a negative part.
                    return [MixedDirectionKeyTests._pk_row(1, -2)]
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.config = {"database": "demo"}
        bridge.transport = CatalogTransport()

        self.assertEqual(bridge.key_index_directions("demo.app.t", ["a", "b"]), [False, True])
        # A column set no index covers in that order gets no directions.
        self.assertIsNone(bridge.key_index_directions("demo.app.t", ["b", "a"]))
        self.assertIsNone(bridge.key_index_directions("demo.app.t", ["c"]))


    def test_the_catalogs_indexes_are_read_in_a_set_order(self):
        # With no ORDER BY the indexes came in the catalog's scan order: two indexes on the
        # key's columns in other directions, or tied on nunique, went by it, and a change
        # of it flipped key_descending (237 on a resumed copy) or the index a scan took.
        statements = []

        class CatalogTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                del parameters, max_result_bytes
                statements.append(sql)
                if "syscolumns" in sql:
                    return [{"colname": "a", "colno": 1}, {"colname": "b", "colno": 2}]
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.config = {"database": "demo"}
        bridge.transport = CatalogTransport()
        bridge._ensure_connected = lambda: None
        bridge.key_index_directions("demo.app.t", ["a", "b"])
        bridge.table_indexes("demo.app.t")
        reads = [sql for sql in statements if "sysindexes" in sql]
        self.assertEqual(len(reads), 2)
        for sql in reads:
            self.assertTrue(sql.endswith("ORDER BY i.idxtype DESC, i.idxname"), sql)

    def test_an_ansi_databases_operation_ends_the_transaction_its_statements_opened(self):
        # Every statement opens one there and it keeps what it read locked: a shard leader's
        # catalog and log position reads held systables through a whole catch-up. Once, by
        # the outermost operation, and only where a statement ran since the last commit.
        class Transport:
            def __init__(self, ansi):
                self.ansi, self.uncommitted, self.commands = ansi, False, []

            def execute(self, sql, parameters=(), max_result_bytes=None):
                self.uncommitted = True
                if "is_ansi" in sql:
                    return [{"is_ansi": self.ansi}]
                return [{"uniqid": 5, "used": 10}]

            def execute_command(self, sql):
                self.commands.append(sql)
                self.uncommitted = sql != "COMMIT WORK"

        @informix_module._serialized_sqli_operation
        def outer(bridge):
            return bridge.current_lsn(), bridge.transport.execute("SELECT 1")

        for ansi, commits in ((1, ["COMMIT WORK"]), (0, [])):
            with self.subTest(ansi=ansi):
                bridge = object.__new__(PurePythonInformixBridge)
                bridge.options = {}
                bridge.config = {"database": "demo"}
                bridge._operation_lock = threading.RLock()
                bridge.transport = Transport(ansi)
                bridge._connect_transport()
                self.assertEqual(bridge._is_ansi_database, bool(ansi))
                bridge.transport.commands.clear()
                outer(bridge)
                self.assertEqual(bridge.transport.commands, commits)
                bridge.transport.commands.clear()
                bridge.transport.uncommitted = False
                bridge._end_ansi_transaction()
                self.assertEqual(bridge.transport.commands, [])

    def test_an_ansi_databases_failed_operation_rolls_back_what_its_statements_opened(self):
        # An operation that failed after its statements ran (a refused value, a nonzero
        # cdc_* status) skipped the end, and the session held their locks until another
        # operation succeeded on it.
        bridge = object.__new__(PurePythonInformixBridge)
        bridge._operation_lock = threading.RLock()
        bridge._is_ansi_database = True
        bridge.transport = mock.Mock(uncommitted=True)

        @informix_module._serialized_sqli_operation
        def refused(bridge):
            raise InformixError("refused")

        with self.assertRaisesRegex(InformixError, "refused"):
            refused(bridge)

        bridge.transport.execute_command.assert_called_once_with("ROLLBACK WORK")

    def test_a_snapshot_on_a_client_that_closed_sends_no_rollback(self):
        # The client closes on a failed call, which ends the transaction with the session:
        # the rollback sent there only failed, a note on every such error.
        class ClosingTransport:
            state = types.SimpleNamespace(name="DATABASE_OPEN")

            def __init__(self):
                self.commands = []

            def execute(self, sql, parameters=(), max_result_bytes=None):
                if "sysmaster:sysdatabases" in sql:
                    return [{"is_ansi": 0}]
                if "sysmaster:syslogs" in sql:
                    return [{"uniqid": 2, "used": 3}]
                if "FIRST_ROWS" in sql:
                    self.state = types.SimpleNamespace(name="POISONED")
                    raise informix_module.SqliTransportError("SQLI connection lost")
                return []

            def execute_command(self, sql):
                self.commands.append(sql)

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"database": "demo"}
        bridge.config = {"database": "demo"}
        bridge.transport = ClosingTransport()

        with self.assertRaises(informix_module.SqliTransportError) as caught:
            bridge.consistent_snapshot("demo.app.orders", ["id"], ["id"], 10, 100, 0)

        self.assertNotIn("ROLLBACK WORK", bridge.transport.commands)
        self.assertFalse(getattr(caught.exception, "__notes__", []))

    def test_a_connect_ends_the_transaction_its_probes_opened_in_an_ansi_database(self):
        # Ended only by an operation: a caller connecting outside one (the ANSI live test)
        # held the probes' locks. And a probe no row answered was taken for a database that
        # is not ANSI, which a snapshot then never asked again (47).
        class Transport:
            def __init__(self, answer):
                self.answer, self.uncommitted, self.commands = answer, False, []

            def execute(self, sql, parameters=(), max_result_bytes=None):
                self.uncommitted = True
                return self.answer

            def execute_command(self, sql):
                self.commands.append(sql)
                self.uncommitted = sql != "COMMIT WORK"

        for answer, ansi, ended in (
            ([{"is_ansi": 1}], True, True),
            ([{"is_ansi": 0}], False, False),
            ([], None, False),
        ):
            with self.subTest(answer=answer):
                bridge = object.__new__(PurePythonInformixBridge)
                bridge.options = {}
                bridge.config = {"database": "demo"}
                bridge.transport = Transport(answer)
                bridge._connect_transport()
                self.assertIs(bridge.__dict__.get("_is_ansi_database"), ansi)
                self.assertEqual("COMMIT WORK" in bridge.transport.commands, ended)
                if ansi:
                    self.assertFalse(bridge.transport.uncommitted)

    def test_an_ansi_commit_on_a_broken_session_leaves_the_operation_standing(self):
        # A session that broke under the COMMIT WORK ended its transaction with it: the
        # error failed an operation that had read and returned, where a reset will do.
        bridge = object.__new__(PurePythonInformixBridge)
        bridge._is_ansi_database = True
        bridge.transport = mock.Mock(uncommitted=True)
        bridge.transport.execute_command.side_effect = informix_module.SqliTransportError("gone")
        bridge.reset_transport = mock.Mock()
        bridge._end_ansi_transaction()
        bridge.reset_transport.assert_called_once_with()

    def test_an_ansi_operation_on_a_lost_lease_sends_no_commit(self):
        # A lost lease closes the session, which ends its transaction: a COMMIT WORK sent
        # first held the operation lock the lease's poisoning waits for, up to 30 s more.
        bridge = object.__new__(PurePythonInformixBridge)
        bridge._is_ansi_database = True
        bridge.transport = mock.Mock(uncommitted=True)
        bridge._connection_lease_lost = threading.Event()
        bridge._connection_lease_lost.set()
        bridge._end_ansi_transaction()
        bridge.transport.execute_command.assert_not_called()

    def test_a_snapshot_whose_lease_was_lost_sends_no_commit_or_rollback(self):
        # As an operation's ANSI end: the lease's poisoning closes the session, which ends
        # the snapshot's transaction, and a COMMIT or ROLLBACK sent first, under the snapshot
        # socket timeout, held the operation lock that poisoning waits for.
        for failed in (False, True):
            with self.subTest(failed=failed):
                bridge = object.__new__(PurePythonInformixBridge)
                bridge.options, bridge.config = {}, {"database": "demo"}
                bridge._is_ansi_database = False
                bridge.transport = mock.Mock(state=None, socket_timeout=None)
                bridge._connection_lease_lost = threading.Event()
                try:
                    with bridge._repeatable_read_transaction():
                        bridge._connection_lease_lost.set()
                        if failed:
                            raise RuntimeError("the read failed")
                except RuntimeError:
                    pass
                sent = [c.args[0] for c in bridge.transport.execute_command.call_args_list]
                self.assertEqual(sent, ["SET ISOLATION TO REPEATABLE READ", "BEGIN WORK"])

    def test_a_refused_ansi_probe_is_not_asked_again_at_each_connect(self):
        # The refusal ends the session, so each later connect opened two, as the locale
        # and newline probes, which are remembered, do not.
        class Transport:
            def __init__(self):
                self.asked = 0

            def connect(self):
                pass

            def close(self):
                pass

            def execute(self, sql, parameters=()):
                self.asked += 1
                raise informix_module.SqliProtocolError("Informix SQL error -272/0")

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.config = {"database": "demo"}
        bridge._newline_refused = True
        bridge.transport = Transport()
        bridge._connect_transport()
        bridge._connect_transport()
        self.assertEqual(bridge.transport.asked, 1)
        self.assertIsNone(bridge.__dict__.get("_is_ansi_database"))

    def test_key_index_directions_reads_a_positional_row_from_its_first_column(self):
        # The index query selects part1..part16 alone, so part1 is column 0: read from
        # column 1, a tuple row lost its first column and failed a 16-column index.
        class CatalogTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                if "syscolumns" in sql:
                    return [{"colname": f"c{n}", "colno": n} for n in range(1, 17)]
                return [tuple(MixedDirectionKeyTests._pk_row(*range(1, 16), -16).values())]

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.config = {"database": "demo"}
        bridge.transport = CatalogTransport()

        columns = [f"c{n}" for n in range(1, 17)]
        self.assertEqual(bridge.key_index_directions("demo.app.t", columns), [False] * 15 + [True])


class NullByteOptionTests(unittest.TestCase):
    """The string.null.byte option resolves to null (default), empty, or keep, and the
    bridge threads the resolved mode into both decode paths."""

    def test_default_is_null(self):
        self.assertEqual(informix_module._null_byte_mode({}), "null")

    def test_explicit_modes_and_alias(self):
        self.assertEqual(informix_module._null_byte_mode({"string.null.byte": "empty"}), "empty")
        self.assertEqual(informix_module._null_byte_mode({"string.null.byte": "KEEP"}), "keep")
        self.assertEqual(
            informix_module._null_byte_mode({"string.null.byte": "empty_string"}), "empty"
        )
        self.assertEqual(informix_module._null_byte_mode({"string.null.byte": ""}), "null")

    def test_invalid_mode_raises(self):
        with self.assertRaisesRegex(ValueError, "string.null.byte"):
            informix_module._null_byte_mode({"string.null.byte": "blank"})

    def test_bridge_threads_mode_to_the_sqli_client(self):
        bridge = object.__new__(informix_module.PurePythonInformixBridge)
        options = {
            "hostname": "localhost",
            "database": "demo",
            "user": "informix",
            "password": "secret",
            "server": "demo_on",
            "string.null.byte": "empty",
        }
        informix_module.PurePythonInformixBridge.__init__(bridge, options)
        self.assertEqual(bridge._null_byte, "empty")
        self.assertEqual(bridge.transport.null_byte, "empty")
