"""Tests of informix_filters.py.

Row filters, column selection, transforms and renames, and the Spark types of Informix
columns.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import pathlib
import random
import re
import tempfile
import time
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from unittest import mock

from informix_test_support import (
    Column,
    FakeBridge,
    InformixError,
    LakeflowContractCase,
    Table,
    _catalog_column,
    _no_warnings_from_this_thread,
    _ProjectingBridge,
    _schema_fingerprint,
    _schema_state,
    _spark_type,
    _table,
    _TableOptionTestCase,
    _unsupported_bridge,
    _wide_table,
    informix_module,
    informix_modules,
)


class FiltersContractTests(LakeflowContractCase):
    """The contract suite's tests of filters: run against the in-memory bridge."""

    def test_catalog_accepts_nchar(self):
        column = _catalog_column({"colname": "code", "coltype": 15, "collength": 10, "colno": 2})
        self.assertEqual((column["type_name"], column["length"]), ("NCHAR", 10))
        self.assertTrue(column["cdc_supported"])
        raw = _table()
        raw["columns"].append({"name": "code", "type_name": "NCHAR", "length": 10})
        table = Table.parse(raw, "demo")
        self.assertEqual(informix_module._snapshot_unsupported_columns(table), ())

    def test_catalog_preserves_decimal_with_variable_scale(self):
        column = _catalog_column(
            {"colname": "prefix", "coltype": 5, "collength": 0x05FF, "colno": 1}
        )

        self.assertEqual(column["precision"], 5)
        self.assertEqual(column["scale"], 0xFF)
        # Default maps variable-scale DECIMAL(p) to decimal(38,18); p is a
        # significant-digit count with a floating exponent, so the old
        # decimal(38,38-p) mapping under-sized the integer part and overflowed.
        spark_type = _spark_type(
            Column(
                name="prefix",
                type_name="DECIMAL",
                precision=column["precision"],
                scale=column["scale"],
            )
        )
        self.assertEqual((spark_type.precision, spark_type.scale), (38, 18))

    def test_variable_decimal_type_option_selects_target_spark_type(self):
        column = Column(name="amount", type_name="DECIMAL", precision=5, scale=0xFF)
        cases = {
            "string": "StringType",
            "double": "DoubleType",
            "integer": "LongType",
            "decimal(20,4)": "DecimalType",
        }
        for spec, expected in cases.items():
            with self.subTest(spec=spec):
                spark_type = _spark_type(column, {"decimal.variable.type": spec})
                self.assertEqual(type(spark_type).__name__, expected)
        decimal_type = _spark_type(column, {"decimal.variable.type": "decimal(20,4)"})
        self.assertEqual((decimal_type.precision, decimal_type.scale), (20, 4))

    def test_variable_decimal_column_type_overrides_global(self):
        agt = Column(name="agt_no", type_name="DECIMAL", precision=5, scale=0xFF)
        other = Column(name="rate", type_name="DECIMAL", precision=5, scale=0xFF)
        options = {
            "decimal.variable.type": "string",
            "decimal.variable.column.type": "agt_no:decimal(9,0)",
        }
        agt_type = _spark_type(agt, options)
        self.assertEqual(type(agt_type).__name__, "DecimalType")
        self.assertEqual((agt_type.precision, agt_type.scale), (9, 0))
        # The global option still governs columns without an override.
        self.assertEqual(type(_spark_type(other, options)).__name__, "StringType")

    def test_variable_decimal_type_rejects_invalid_spec(self):
        column = Column(name="amount", type_name="DECIMAL", precision=5, scale=0xFF)
        for spec in ("float", "decimal(40,2)", "decimal(10,20)", "decimal()"):
            with self.subTest(spec=spec):
                with self.assertRaises(ValueError):
                    _spark_type(column, {"decimal.variable.type": spec})

    def test_fixed_scale_decimal_ignores_variable_type_option(self):
        # Explicit DECIMAL(p,s) and ANSI-mode DECIMAL(p) (which the catalog
        # reports as scale 0, not the 255 sentinel) must keep DecimalType(p,s)
        # and ignore decimal.variable.type / its default.
        options = {"decimal.variable.type": "string"}
        for label, scale in (("explicit-scale", 2), ("ansi-decimal-p", 0)):
            with self.subTest(label=label):
                column = Column(name="amount", type_name="DECIMAL", precision=5, scale=scale)
                spark_type = _spark_type(column, options)
                self.assertEqual(type(spark_type).__name__, "DecimalType")
                self.assertEqual((spark_type.precision, spark_type.scale), (5, scale))

    def test_round_to_a_negative_digit_widens_an_integer(self):
        # 2147483647 rounded to the thousand is 2147484000, past the largest INTEGER: the
        # column lands as a BIGINT. Rounding to no digit, or to decimals, cannot pass it.
        column = Table.parse(_table(), "demo").columns[0]
        kind = lambda *literals: type(  # noqa: E731
            informix_module._transform_spark_type(
                ("call", "ROUND", ["id", *[("number", value) for value in literals]]), column, {}
            )
        ).__name__
        self.assertEqual(kind(-3), "LongType")
        self.assertEqual(kind(), "IntegerType")
        self.assertEqual(kind(2), "IntegerType")

    def test_hash_reads_a_year_one_timestamp_as_it_lands(self):
        # A column's year-1 value lands as text with a UTC zone (naive, it overflows
        # PySpark's zone conversion), and HASH sees that text. One a transform makes, the
        # fallback of an NVL say, is a datetime: it must hash the same.
        text = informix_module._hash_text
        landed = informix_module._framework_value(datetime(1, 1, 1))
        self.assertEqual(landed, "0001-01-01T00:00:00+00:00")
        self.assertEqual(text(datetime(1, 1, 1)), text(landed))
        self.assertEqual(text(datetime(1, 1, 1, tzinfo=timezone.utc)), text(landed))
        self.assertEqual(text(datetime(2024, 1, 2, 3, 4, 5)), "2024-01-02T03:04:05")

    def test_a_snapshot_filter_is_written_out_in_full_with_its_own_parentheses(self):
        # In row_filter's grammar, written out in full: the filter goes into the query in
        # parentheses, joined to the paging bounds by AND, and one that closed a parenthesis
        # it did not open ended that grouping, so an OR after it read rows past the bounds.
        check = informix_module._snapshot_filter
        self.assertEqual(
            check({"snapshot.filter": "(a = 1 OR b = ')') AND c IN (1, 2)"}),
            "((a = 1) OR (b = ')')) AND (c IN (1, 2))",
        )
        for bad in ("status = 'A') OR (status = 'B'", "(a = 1", "a = 1)"):
            with self.assertRaisesRegex(ValueError, "'snapshot.filter' is not a valid filter"):
                check({"snapshot.filter": bad})

    def test_a_filter_or_transform_holding_a_nul_is_refused(self):
        # Informix SQL can't be given one: the snapshot failed on it after the stream had
        # taken the filter, and a transform could put one in a landed string.
        table = Table.parse(_table(), "demo")
        with self.assertRaisesRegex(ValueError, "NUL character"):
            informix_module._apply_row_filter(table, "value <> 'a\x00'")
        with self.assertRaisesRegex(ValueError, "NUL character"):
            informix_module._column_transforms(
                {"transform_columns": '{"value": "REPLACE(value, \'a\', \'\\u0000\')"}'}
            )

    def test_snapshot_filter_takes_row_filter_grammar_and_not_sql(self):
        # A pipeline author sets it for each table, and it ran as SQL: a subquery read
        # tables the connection's include and exclude lists leave out, and a function call
        # ran a routine, as the connection's user. Only row_filter's grammar is taken now.
        for predicate in (
            "status = 'A'; DROP TABLE orders",
            "1=1 -- all",
            "/* all */ 1=1",
            "status = 'A' { all }",
            "id > ?",
            "name = 'O''Brien",
            "EXISTS (SELECT 1 FROM other_db:owner.secret)",
            "id IN (SELECT id FROM owner.secret)",
            "syscdcv1:cdc_closesess(1) = 0",
        ):
            with (
                self.subTest(predicate=predicate),
                self.assertRaisesRegex(ValueError, "'snapshot.filter' is not a valid filter"),
            ):
                informix_module._snapshot_filter({"snapshot.filter": predicate})
        # Inside a literal, braces, a question mark and a doubled quote are just text.
        for predicate in ("note = '{draft}'", "code = 'a?b'", "name = 'O''Brien'"):
            with self.subTest(predicate=predicate):
                self.assertEqual(
                    informix_module._snapshot_filter({"snapshot.filter": predicate}), predicate
                )
        # And it reads the table's own columns, each with a literal of its kind.
        table = Table.parse(_table(), "demo")
        predicate = informix_module._snapshot_predicate
        self.assertEqual(predicate("value = 'A'", table), "value = 'A'")
        for bad, message in (
            ("missing = 1", "uses column missing"),
            ("value = 1", "compares VARCHAR column value with a number"),
        ):
            with self.subTest(bad=bad), self.assertRaisesRegex(InformixError, message):
                predicate(bad, table)

    def test_smallint_schema_uses_framework_supported_integer_type(self):
        for type_name in ("SMALLINT", "INT2"):
            spark_type = _spark_type(Column(name="flag", type_name=type_name))
            self.assertEqual(type(spark_type).__name__, "IntegerType")

    def test_money_schema_preserves_explicit_zero_scale(self):
        spark_type = _spark_type(Column(name="amount", type_name="MONEY", precision=12, scale=0))

        self.assertEqual(spark_type.precision, 12)
        self.assertEqual(spark_type.scale, 0)


class ColumnSelectionTests(_TableOptionTestCase):
    """include_columns / exclude_columns narrow what is read and landed: the reported
    schema, the snapshot SELECT, and the CDC capture all see only the selected columns."""

    INCLUDE = {"include_columns": "id,value"}

    def test_include_columns_narrows_schema_snapshot_and_capture(self):
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, self.INCLUDE)

        schema = connector.get_table_schema("app.orders", dict(self.INCLUDE))
        self.assertNotIn("extra", [field.name for field in schema.fields])
        self.assertEqual(bridge.snapshot_columns, [("id", "value")])
        bridge.now = 200
        bridge.changes = self.committed(("INSERT", {"id": 3, "value": "c", "extra": 9}))
        rows = list(connector.read_table("app.orders", checkpoint, dict(self.INCLUDE))[0])
        self.assertEqual(bridge.change_reads[-1][0][0]["columns"], ["id", "value"])
        self.assertEqual(
            [(row["id"], row["value"], "extra" in row) for row in rows], [(3, "c", False)]
        )

    def test_exclude_columns_accepts_a_json_array_and_matches_include(self):
        connector = self.connector(_ProjectingBridge())
        excluded = connector.get_table_schema("app.orders", {"exclude_columns": '["extra"]'})
        included = connector.get_table_schema("app.orders", dict(self.INCLUDE))
        self.assertEqual(
            [field.name for field in excluded.fields], [field.name for field in included.fields]
        )

    def test_excluding_an_uncapturable_column_makes_the_table_streamable(self):
        bridge = FakeBridge()
        bridge.tables = [_table(cdc=False)]
        connector = self.connector(bridge)

        self.assertEqual(
            connector.read_table_metadata("app.orders", {})["ingestion_type"], "snapshot"
        )
        metadata = connector.read_table_metadata("app.orders", {"exclude_columns": "value"})
        self.assertEqual(metadata["ingestion_type"], "cdc_with_deletes")

    def test_the_key_must_stay_selected_unless_primary_keys_replaces_it(self):
        connector = self.connector(_ProjectingBridge())
        with self.assertRaisesRegex(InformixError, "Key column.*id.*must be selected"):
            connector.read_table_metadata("app.orders", {"exclude_columns": "id"})
        metadata = connector.read_table_metadata(
            "app.orders", {"exclude_columns": "id", "primary.keys": "value"}
        )
        self.assertEqual(metadata["primary_keys"], ["value"])

    def test_invalid_selections_fail(self):
        connector = self.connector(_ProjectingBridge())
        for options, message in (
            ({"include_columns": "id,missing"}, "does not have: missing"),
            ({"exclude_columns": "nope"}, "does not have: nope"),
            ({"include_columns": "id", "exclude_columns": "extra"}, "not both"),
            ({"include_columns": "id,id"}, "duplicate"),
            ({"include_columns": " "}, "lists no columns"),
            ({"exclude_columns": "id,value,extra"}, "no columns"),
        ):
            with self.subTest(options=options):
                with self.assertRaisesRegex((InformixError, ValueError), message):
                    connector.read_table_metadata("app.orders", options)

    def test_a_wildcard_key_covers_only_the_selected_columns(self):
        connector = self.connector(_ProjectingBridge())
        metadata = connector.read_table_metadata(
            "app.orders", {"exclude_columns": "extra", "primary.keys": "*"}
        )
        self.assertEqual(metadata["primary_keys"], ["id", "value"])

    def test_changing_the_selection_on_a_running_stream_fails_closed(self):
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, self.INCLUDE)
        bridge.now = 200
        bridge.changes = [{"op": "TIMEOUT", "lsn": 200}]
        widened = {"include_columns": "id,value,extra"}
        with self.assertRaisesRegex(InformixError, "include_columns.*changed.*full refresh"):
            connector.read_table("app.orders", checkpoint, widened)

    def test_a_table_without_a_selection_keeps_its_fingerprint(self):
        # The fingerprint every existing checkpoint was written with: no selection or
        # row_filter part is appended when neither option is set.
        table = Table.parse(_wide_table(), "demo")
        legacy = repr(
            (
                table.database,
                table.owner,
                table.name,
                table.incarnation,
                table.primary_keys,
                tuple(
                    (
                        c.name,
                        c.type_name,
                        c.nullable,
                        c.length,
                        c.precision,
                        c.scale,
                        c.cdc_supported,
                    )
                    for c in table.columns
                ),
            )
        )
        self.assertEqual(_schema_fingerprint(table), hashlib.sha256(legacy.encode()).hexdigest())

    def test_selection_and_filter_survive_schema_history(self):
        connector = self.connector(_ProjectingBridge())
        table = connector._table(
            "app.orders", {"include_columns": "id,value", "row_filter": "id > 1"}
        )
        restored = informix_module._table_from_schema_state(_schema_state(table, 100), "demo")
        self.assertEqual(restored.column_selection, ("include", ("id", "value")))
        self.assertEqual(restored.row_filter, "id > 1")
        self.assertEqual(_schema_fingerprint(restored), _schema_fingerprint(table))

    def test_a_unl_record_is_matched_by_catalog_position_then_narrowed(self):
        connector = self.connector(_ProjectingBridge())
        table = connector._table(
            "app.orders", {"exclude_columns": "value", "row_filter": "extra >= 8"}
        )
        predicate = informix_module._row_filter_predicate(table, "latin-1")

        def shape(raw):
            return informix_module._shape_unl_record(
                raw, table, 100, {}, "utf-8", predicate=predicate
            )

        kept = shape(b"2|b|8|")
        self.assertEqual((kept["id"], kept["extra"], "value" in kept), (2, 8, False))
        self.assertIsNone(shape(b"1|a|7|"))
        with self.assertRaisesRegex(InformixError, "has 2 fields but the table has 3 columns"):
            shape(b"1|7|")

    def test_an_executor_unl_split_rebuilds_the_selection_and_filter(self):
        connector = self.connector(_ProjectingBridge())
        path = os.path.join(self._shared_state.name, "orders.unl")
        with open(path, "wb") as handle:
            handle.write(b"1|a|7|\n2|b|8|\n")
        partition = {
            "kind": "unl_split",
            "path": path,
            "start_byte": 0,
            "end_byte": os.path.getsize(path),
            "gzip": False,
            "columns": [
                {"name": "id", "type_name": "INTEGER"},
                {"name": "value", "type_name": "VARCHAR", "length": 20},
                {"name": "extra", "type_name": "INTEGER"},
            ],
            "selected": ["id", "extra"],
            "row_filter": "extra >= 8",
            "snapshot_lsn": 100,
            "exposed_name": "app.orders",
        }
        rows = list(connector._read_unl_split(partition, {}))
        self.assertEqual(
            [(row["id"], row["extra"], "value" in row) for row in rows], [(2, 8, False)]
        )


class UnsupportedColumnTests(_TableOptionTestCase):
    """A column of a type the connector can't read is left out, as if exclude_columns
    listed it, and the rest of the table is snapshotted and streamed with a warning."""

    def setUp(self):
        super().setUp()
        informix_module._STATE_VALIDATION_COORDINATOR.unsupported_column_warnings.clear()

    def test_it_is_left_out_of_schema_snapshot_and_capture(self):
        bridge = _unsupported_bridge()
        with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
            connector, checkpoint = self.stream(bridge, {})
        self.assertTrue(
            any("app.orders" in line and "extra (BLOB)" in line for line in logs.output)
        )

        schema = connector.get_table_schema("app.orders", {})
        self.assertNotIn("extra", schema.fieldNames())
        self.assertEqual(bridge.snapshot_columns, [("id", "value")])
        self.assertEqual(
            connector.read_table_metadata("app.orders", {})["ingestion_type"], "cdc_with_deletes"
        )
        bridge.now = 200
        bridge.changes = self.committed(("INSERT", {"id": 3, "value": "c", "extra": b"\x00"}))
        rows = list(connector.read_table("app.orders", checkpoint, {})[0])
        self.assertEqual(bridge.change_reads[-1][0][0]["columns"], ["id", "value"])
        self.assertEqual([(row["id"], "extra" in row) for row in rows], [(3, False)])

    def test_a_retyped_column_excluded_as_well_still_needs_a_full_refresh(self):
        # exclude_columns runs before unsupported columns are left out, so a column
        # retyped to one the connector can't read and excluded as well was taken for a
        # dropped one (376 without the exclusion), and a wildcard key shrank without it.
        bridge = _ProjectingBridge()
        base = {"primary.keys": "*"}
        _connector, checkpoint = self.stream(bridge, base)
        bridge.tables[0]["columns"][2] = {
            "name": "extra",
            "type_name": "TEXT",
            "nullable": True,
            "cdc_supported": False,
        }
        bridge.now = 200
        bridge.changes = [{"op": "TIMEOUT", "lsn": 200}]
        later = self.connector(bridge)  # a new update, which may shrink a wildcard key
        later.set_registration_scope(f"{uuid.UUID(int=77)}_@_{uuid.UUID(int=78)}")
        with self.assertRaisesRegex(InformixError, "can't read: extra"):
            options = {**base, "exclude_columns": "extra"}
            list(later.read_table("app.orders", checkpoint, options)[0])

    def test_every_unsupported_type_is_left_out(self):
        for type_name, length in (
            ("BYTE", None),
            ("TEXT", None),
            ("BLOB", None),
            ("CLOB", None),
            ("SET", None),
            ("MULTISET", None),
            ("LIST", None),
            ("ROW", None),
            ("UDT_VAR", None),
            ("UDT_FIXED", None),
            ("COLLECTION", None),
            ("DATETIME", 0x0105),
            ("INTERVAL", 0x0624),
        ):
            with self.subTest(type_name):
                bridge = _unsupported_bridge(type_name, length=length)
                schema = self.connector(bridge).get_table_schema("app.orders", {})
                self.assertNotIn("extra", schema.fieldNames())

    def test_a_fresh_delete_reader_checks_only_the_columns_it_reads(self):
        # Registration caches the bare catalog table, and a delete reader without a
        # checkpoint validates that cache before waiting for the upsert reader. It must
        # narrow it as the read path does, whether the connector or exclude_columns left
        # the column out, or the column fails the delete flow.
        for options in ({}, {"exclude_columns": "extra"}):
            with self.subTest(options=options):
                connector = self.connector(_unsupported_bridge("TEXT"))
                connector.get_table_schema("app.orders", dict(options))
                rows, _ = connector.read_table_deletes("app.orders", {}, dict(options))
                self.assertEqual(list(rows), [])

    def test_it_warns_once_per_table(self):
        connector = self.connector(_unsupported_bridge("CLOB"))
        with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
            for _ in range(3):
                connector.read_table_metadata("app.orders", {})
                connector.get_table_schema("app.orders", {})
        self.assertEqual(len([line for line in logs.output if "extra (CLOB)" in line]), 1)

    def test_listing_it_in_exclude_columns_draws_no_warning(self):
        connector = self.connector(_unsupported_bridge())
        with _no_warnings_from_this_thread(self):
            schema = connector.get_table_schema("app.orders", {"exclude_columns": "extra"})
        self.assertNotIn("extra", schema.fieldNames())

    def test_an_exclude_columns_entry_for_it_comes_and_goes_without_a_refresh(self):
        # It is left out either way, so listing it (to silence the warning) or taking the
        # entry out again leaves the ingested columns as they were.
        bridge = _unsupported_bridge("TEXT")
        connector, checkpoint = self.stream(bridge, {})
        for options in ({"exclude_columns": "extra"}, {}):
            with self.subTest(options=options):
                bridge.now += 50
                bridge.changes = self.committed(
                    ("INSERT", {"id": bridge.now, "value": "c", "extra": "x"}), lsn=bridge.now - 10
                )
                rows, checkpoint = connector.read_table("app.orders", checkpoint, dict(options))
                self.assertEqual(
                    [(row["id"], "extra" in row) for row in rows], [(bridge.now, False)]
                )
        with self.assertRaisesRegex(InformixError, "exclude_columns.*changed.*full refresh"):
            connector.read_table("app.orders", checkpoint, {"exclude_columns": "value"})

    def test_naming_it_in_include_columns_fails(self):
        connector = self.connector(_unsupported_bridge())
        with self.assertRaisesRegex(InformixError, r"include_columns.*can't read: extra \(BLOB\)"):
            connector.read_table_metadata("app.orders", {"include_columns": "id,extra"})
        metadata = connector.read_table_metadata("app.orders", {"include_columns": "id,value"})
        self.assertEqual(metadata["primary_keys"], ["id"])

    def test_a_key_column_of_an_unsupported_type_fails_the_table(self):
        # Rows are merged and deleted by the key, so its column can't be left out: the
        # table fails as it always did. A primary.keys list naming other columns keys the
        # table on those instead, and "*" keys it on the columns ingested.
        bridge = _unsupported_bridge("DATETIME", length=0x0105, nullable=False)
        bridge.tables[0]["primary_keys"] = ["extra"]
        connector = self.connector(bridge)
        failure = r"cannot materialize: extra \(DATETIME with an unsupported qualifier\)"
        for options in ({}, {"primary.keys": "id,extra"}):
            with self.subTest(options=options):
                with self.assertRaisesRegex(InformixError, failure):
                    connector.read_table_metadata("app.orders", dict(options))
                with self.assertRaisesRegex(InformixError, failure):
                    connector.get_table_schema("app.orders", dict(options))
        for options, key in (
            ({"primary.keys": "id"}, ["id"]),
            ({"primary.keys": "*"}, ["id", "value"]),
        ):
            with self.subTest(options=options):
                metadata = connector.read_table_metadata("app.orders", dict(options))
                self.assertEqual(metadata["primary_keys"], key)

    def test_a_malformed_primary_keys_fails_before_a_column_is_left_out(self):
        connector = self.connector(_unsupported_bridge())
        for raw, message in (
            (" ", "lists no columns"),
            ("*,id", "alone"),
            ("id,id", "duplicate"),
        ):
            with self.subTest(raw=raw):
                with _no_warnings_from_this_thread(self):
                    with self.assertRaisesRegex(ValueError, message):
                        connector.read_table_metadata("app.orders", {"primary.keys": raw})

    def test_primary_keys_naming_an_unsupported_column_fails_the_table(self):
        connector = self.connector(_unsupported_bridge())
        with self.assertRaisesRegex(InformixError, r"cannot materialize: extra \(BLOB\)"):
            connector.read_table_metadata("app.orders", {"primary.keys": "extra"})

    def test_a_promoted_nullable_index_with_an_unsupported_column_fails_the_table(self):
        bridge = _unsupported_bridge("DATETIME", length=0x0105)
        bridge.tables[0]["primary_keys"] = []
        bridge.tables[0]["nullable_index_key"] = [["value", False], ["extra", False]]
        connector = self.connector(bridge)
        with self.assertRaisesRegex(InformixError, r"cannot materialize: extra"):
            connector.read_table_metadata("app.orders", {"allow.nullable.index": "true"})
        # Not promoted, the index is no key: the column is left out of a keyless table.
        metadata = connector.read_table_metadata("app.orders", {})
        self.assertEqual(metadata["ingestion_type"], "append")

    def test_a_wildcard_key_covers_only_the_readable_columns(self):
        connector = self.connector(_unsupported_bridge())
        metadata = connector.read_table_metadata("app.orders", {"primary.keys": "*"})
        self.assertEqual(metadata["primary_keys"], ["id", "value"])

    def test_a_table_of_only_unsupported_columns_fails(self):
        bridge = FakeBridge()
        bridge.tables = [
            {
                "database": "demo",
                "owner": "app",
                "name": "orders",
                "columns": [{"name": "doc", "type_name": "BLOB", "cdc_supported": False}],
                "primary_keys": [],
            }
        ]
        with self.assertRaisesRegex(InformixError, r"no column the connector can read: doc"):
            self.connector(bridge).get_table_schema("app.orders", {})

    def test_the_fingerprint_matches_the_table_without_the_column(self):
        # So a column of an unsupported type added at the source later is left out without
        # a schema transition.
        with_column = self.connector(_unsupported_bridge())._table("app.orders", {})
        bridge = _ProjectingBridge()
        del bridge.tables[0]["columns"][2]
        without = self.connector(bridge)._table("app.orders", {})
        self.assertEqual(_schema_fingerprint(with_column), _schema_fingerprint(without))

    def test_a_unl_record_keeps_the_unsupported_field_position(self):
        connector = self.connector(_unsupported_bridge("TEXT"))
        table = connector._table("app.orders", {})
        kept = informix_module._shape_unl_record(b"2|b|some text|", table, 100, {}, "utf-8")
        self.assertEqual((kept["id"], kept["value"], "extra" in kept), (2, "b", False))
        with self.assertRaisesRegex(InformixError, "has 2 fields but the table has 3 columns"):
            informix_module._shape_unl_record(b"2|b|", table, 100, {}, "utf-8")


class RowFilterTests(_TableOptionTestCase):
    """row_filter keeps only matching rows -- in snapshot SQL and in CDC, where an update
    moving a row into the filter upserts it and one moving it out deletes it."""

    FILTER = {"row_filter": "extra >= 8"}

    def filtered_table(self, text, raw=None):
        bridge = FakeBridge()
        bridge.tables = [raw or _wide_table()]
        return self.connector(bridge)._table("app.orders", {"row_filter": text})

    def test_the_filter_is_stored_in_canonical_form(self):
        table = self.filtered_table(
            "extra>=8 and (value = 'it''s' or value is not null) AND NOT id != 1.50"
        )
        self.assertEqual(
            table.row_filter,
            "(extra >= 8) AND ((value = 'it''s') OR (value IS NOT NULL)) AND (NOT (id <> 1.5))",
        )
        self.assertEqual(self.filtered_table(table.row_filter).row_filter, table.row_filter)

    def test_a_float_literal_goes_to_informix_in_its_shortest_exponent_form(self):
        # From the filter's canonical text, 1e125 is a 126-digit whole number: sent with a
        # 126-digit mantissa, where 1e+125 says the same.
        raw = _wide_table()
        raw["columns"][2]["type_name"] = "FLOAT"
        for text, literal in (("extra > 1e125", "1e+125"), ("extra = 2000", "2e+3")):
            with self.subTest(text=text):
                sql = informix_module._row_filter_sql(self.filtered_table(text, raw))
                self.assertTrue(sql.rstrip(")").endswith(" " + literal), sql)

    def test_invalid_filters_fail(self):
        float_table = _wide_table()
        float_table["columns"][2]["type_name"] = "FLOAT"
        smallfloat_table = _wide_table()
        smallfloat_table["columns"][2]["type_name"] = "SMALLFLOAT"
        time_table = _wide_table()
        time_table["columns"][2].update(type_name="DATETIME", length=(6 << 8) | 10)
        nvarchar_table = _wide_table()
        nvarchar_table["columns"][1]["type_name"] = "NVARCHAR"
        nchar_table = _wide_table()
        nchar_table["columns"][1].update(type_name="NCHAR", length=10)
        for text, raw, message in (
            ("extra = NULL", None, "IS NULL"),
            ("extra >", None, "expected a value"),
            ("missing = 1", None, "does not have or does not select"),
            ("extra = 'x'", None, "with a string value"),
            ("extra = 1 extra", None, "unexpected"),
            ("extra ~ 1", None, "unexpected character"),
            ("extra = 1.5", time_table, "cannot filter on DATETIME"),
            ("extra = 0.123456789012345678", float_table, "more than 17 significant digits"),
            ("extra > 0." + "0" * 130 + "1", float_table, "outside what a FLOAT compares"),
            ("extra > 1" + "0" * 39, smallfloat_table, "outside what a SMALLFLOAT compares"),
            ("extra < 0." + "0" * 40 + "1", smallfloat_table, "outside what a SMALLFLOAT"),
            ("ABS(extra) > 1", float_table, "cannot apply ABS to a FLOAT value"),
            ("NVL(extra, 0) > 1", smallfloat_table, "cannot apply NVL to a SMALLFLOAT value"),
            ("extra LIKE '1%'", float_table, "only apply LIKE to a string column"),
            ("value > 'a'", nvarchar_table, "only test NVARCHAR column value for equality"),
            ("value BETWEEN 'a' AND 'b'", nchar_table, "only test NCHAR column value for"),
            ("id = DATE '2024-02-30'", None, "valid calendar"),
        ):
            with self.subTest(text):
                with self.assertRaisesRegex((InformixError, ValueError), message):
                    self.filtered_table(text, raw)

    def test_float_filters_compare_as_informix_does(self):
        # Checked on Informix 14.10 for <, <=, >, >=, =, <>, BETWEEN and IN: a FLOAT
        # compares as doubles, the literal read as one; a SMALLFLOAT in single precision,
        # the literal through a double to 32 bits. Python compared the widened value with
        # the exact decimal, so a SMALLFLOAT holding 0.1 failed "= 0.1", which Informix passes.
        for type_name, cases in (
            (
                "FLOAT",
                (
                    ("extra = 0.3", 0.1 + 0.2, False),
                    ("extra > 0.3", 0.1 + 0.2, True),
                    ("extra = 0.1", 0.1, True),
                    ("extra IN (0.1, 7)", 0.1, True),
                    ("extra BETWEEN 0.1 AND 0.3", 0.1, True),
                ),
            ),
            (
                "SMALLFLOAT",
                (
                    ("extra = 0.1", informix_module._float32(0.1), True),
                    ("extra > 0.1", informix_module._float32(0.1), False),
                    ("extra = 0.3", informix_module._float32(0.3), True),
                    ("extra = 0.33333334", informix_module._float32(1 / 3), True),
                    ("extra NOT IN (0.1)", informix_module._float32(0.1), False),
                    # A .unl file writes a SMALLFLOAT with 9 digits.
                    ("extra = 0.1", 0.100000001, True),
                    ("extra <= 0.1", 0.100000001, True),
                ),
            ),
        ):
            raw = _wide_table()
            raw["columns"][2]["type_name"] = type_name
            for text, value, expected in cases:
                with self.subTest(type_name=type_name, text=text, value=value):
                    table = self.filtered_table(text, raw)
                    predicate = informix_module._row_filter_predicate(table)
                    self.assertIs(
                        informix_module._row_filter_matches(predicate, {"extra": value}), expected
                    )
        raw = _wide_table()
        raw["columns"][2]["type_name"] = "FLOAT"
        table = self.filtered_table("extra IN (0.1, 7) OR extra BETWEEN -1.5 AND 0.3", raw)
        # In the exponent form the comparisons were checked in.
        self.assertEqual(
            informix_module._row_filter_sql(table),
            "(extra IN (1e-1, 7e+0)) OR (extra BETWEEN -1.5e+0 AND 3e-1)",
        )

    def test_a_filter_number_can_carry_an_exponent(self):
        # The README and message 481 give FLOAT bounds as 1e-130 and 1e125, which the lexer
        # refused ("unexpected 'e'"), so a small one took 130 zeros.
        raw = _wide_table()
        raw["columns"][2]["type_name"] = "FLOAT"
        table = self.filtered_table("extra > 1.5e-5 AND extra < 2E+3", raw)
        self.assertEqual(table.row_filter, "(extra > 0.000015) AND (extra < 2000)")
        predicate = informix_module._row_filter_predicate(table)
        self.assertTrue(informix_module._row_filter_matches(predicate, {"extra": 0.5}))
        with self.assertRaisesRegex(InformixError, "outside what a FLOAT compares"):
            self.filtered_table("extra > 1e-131", raw)
        for text in ("extra > 1e", "extra > 1e5x", "extra > 1e1000"):
            with self.subTest(text=text):
                with self.assertRaisesRegex((InformixError, ValueError), "unexpected"):
                    self.filtered_table(text, raw)

    def test_a_filtered_column_widened_to_float_needs_a_full_refresh_where_it_compares_otherwise(
        self,
    ):
        # A SMALLFLOAT holding 0.1 equals 0.1 in 32 bits; widened to FLOAT it holds
        # 0.10000000149011612, which doesn't, so its later changes left the filter and a
        # delete of the landed row was dropped. A number exact in both types compares alike,
        # and an integer column's whole values compare alike unless a whole number lies
        # between the number and its double.
        # The message names a number to write instead, which the rewrite then takes (see
        # test_a_filter_rewritten_to_numbers_that_answer_alike_needs_no_full_refresh).
        regraded = informix_module._float_filter_regraded
        compatible = informix_module._ensure_compatible_schema_change
        for old, text, suggested in (
            ("SMALLFLOAT", "extra = 0.1", "0.10000000149011612"),
            (
                "SMALLFLOAT",
                "extra <= 0.3 OR extra IN (7, 0.2)",
                "0.30000001192092896 for 0.3 and 0.20000000298023224 for 0.2",
            ),
            ("SMALLFLOAT", "extra = 0.5 AND extra BETWEEN -2.25 AND 3", None),
            ("INTEGER", "extra > 0.1", None),
            ("INTEGER", "extra = 2.9999999999999999", "2.5"),
            ("SMALLINT", "extra < -2.9999999999999999", "-2.5"),
            # Past any INTEGER, so it answers every one as before.
            ("INTEGER", "extra BETWEEN 1 AND 9007199254740993", None),
            ("FLOAT", "extra = 0.1", None),
        ):
            with self.subTest(old=old, text=text):
                before, after = _wide_table(), _wide_table()
                before["columns"][2]["type_name"] = old
                after["columns"][2]["type_name"] = "FLOAT"
                previous = self.filtered_table(text, before)
                current = self.filtered_table(text, after)
                found = regraded(previous, current)
                self.assertEqual(found and found[2], suggested)
                if suggested is None:
                    continue
                with self.assertRaisesRegex(
                    InformixError, f"widened extra to FLOAT.*write {suggested} there instead"
                ):
                    compatible(previous, current)
                rewritten = text
                for pair in suggested.split(" and "):
                    replacement, _, number = pair.partition(" for ")
                    rewritten = rewritten.replace(number or str(found[1]), replacement, 1)
                compatible(previous, self.filtered_table(rewritten, after))

    def test_a_filter_rewritten_to_numbers_that_answer_alike_needs_no_full_refresh(self):
        # Changing row_filter needed a full refresh even where each changed number gives every
        # value the column can hold the answer the old one gave: the rows already landed
        # still match as they did.
        alike = informix_module._filter_rewritten_alike
        for type_name, old, new, same in (
            ("INTEGER", "extra >= 8", "extra >= 7.5", True),
            ("INTEGER", "extra >= 8", "extra >= 8.5", False),
            ("INTEGER", "extra > 8", "extra > 8.9", True),
            ("INTEGER", "extra < 3", "extra < 2.1", True),
            ("INTEGER", "extra <= 3", "extra <= 2.9", False),
            ("INTEGER", "extra = 2.5", "extra = 7.5", True),
            ("INTEGER", "extra IN (1, 2.5)", "extra IN (1, 3.5)", True),
            ("INTEGER", "extra BETWEEN 1 AND 9", "extra BETWEEN 0.5 AND 9.5", True),
            ("INTEGER", "extra >= 8", "extra > 7", False),
            ("INTEGER", "extra >= 8 AND id = 1", "extra >= 7.5 AND id = 2", False),
            ("SMALLFLOAT", "extra = 0.1", "extra = 0.10000000149011612", True),
            ("SMALLFLOAT", "extra = 0.1", "extra = 0.1000001", False),
            ("FLOAT", "extra < 0.1", "extra < 0.10000000000000001", True),
            ("FLOAT", "extra < 0.1", "extra < 0.1000000000000001", False),
            ("VARCHAR", "extra = 'a'", "extra = 'b'", False),
        ):
            with self.subTest(type_name=type_name, old=old, new=new):
                raw = _wide_table()
                raw["columns"][2]["type_name"] = type_name
                previous, current = self.filtered_table(old, raw), self.filtered_table(new, raw)
                self.assertIs(alike(previous, current), same)
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, self.FILTER)
        bridge.now = 200
        bridge.changes = [{"op": "TIMEOUT", "lsn": 200}]
        list(connector.read_table("app.orders", checkpoint, {"row_filter": "extra >= 7.5"})[0])

    def test_a_smallfloat_from_a_file_is_its_32_bits(self):
        # UNLOAD writes a SMALLFLOAT with 9 digits; read as a double, 0.1 hashed apart
        # from the same value on the SQLI and CDC paths.
        unload = informix_module._unload_value
        self.assertEqual(unload("0.100000001", "SMALLFLOAT"), informix_module._float32(0.1))
        self.assertEqual(unload("0.1", "REAL"), informix_module._float32(0.1))
        self.assertEqual(unload("0.30000000000000004", "FLOAT"), 0.1 + 0.2)
        nan = unload("nan", "SMALLFLOAT")
        self.assertNotEqual(nan, nan)
        with self.assertRaisesRegex(InformixError, "not a finite number"):
            unload("1e40", "SMALLFLOAT")
        # A number past a double's range read as infinity, which passed for "inf".
        for text, type_name in (("1e400", "SMALLFLOAT"), ("-1e400", "FLOAT")):
            with self.subTest(text=text), self.assertRaisesRegex(InformixError, "not a finite"):
                unload(text, type_name)
        self.assertEqual(unload("-inf", "FLOAT"), float("-inf"))

    def test_the_compare_tool_reads_a_spark_float_in_32_bits(self):
        # Spark's FLOAT, a SMALLFLOAT's type, prints 0.1 where UNLOAD writes 0.100000001.
        import compare_live_data_test_tool as tool

        self.assertEqual(tool.normalize("0.100000001", "FLOAT"), tool.normalize("0.1", "FLOAT"))
        double = tool.normalize("0.1", "DOUBLE")
        self.assertNotEqual(double, tool.normalize("0.100000001", "DOUBLE"))
        self.assertEqual(tool.normalize("-0.0", "FLOAT"), "0")
        # And a FLOAT by its double: UNLOAD writes 17 digits, Spark as few as name it.
        self.assertEqual(tool.normalize("0.10000000000000001", "DOUBLE"), double)
        self.assertEqual(
            tool.normalize("1.0E10", "DOUBLE"), tool.normalize("10000000000", "DOUBLE")
        )
        self.assertEqual(tool.normalize("-0.0", "DOUBLE"), "0")

    def test_the_filter_renders_as_informix_sql(self):
        raw = _wide_table()
        raw["columns"] += [
            {"name": "born", "type_name": "DATE"},
            {
                "name": "seen",
                "type_name": "DATETIME",
                "length": (0 << 8) | 13,
            },  # YEAR TO FRACTION(3)
            {"name": "flag", "type_name": "BOOLEAN"},
        ]
        table = self.filtered_table(
            "value IN ('a', 'b''c') AND extra NOT BETWEEN -1 AND 2.50 AND born >= DATE '2024-01-31'"
            " AND seen < TIMESTAMP '2024-01-31 10:00:00.123' AND flag = TRUE AND id IS NULL",
            raw,
        )
        self.assertEqual(
            informix_module._row_filter_sql(table),
            "(value IN ('a', 'b''c')) AND (extra NOT BETWEEN -1 AND 2.5) AND "
            "(born >= MDY(1, 31, 2024)) AND "
            "(seen < DATETIME(2024-01-31 10:00:00.123) YEAR TO FRACTION(3)) AND "
            "(flag = 't') AND (id IS NULL)",
        )
        with self.assertRaisesRegex(InformixError, "more precise than DATETIME column seen"):
            self.filtered_table("seen = TIMESTAMP '2024-01-31 10:00:00.1234'", raw)
        # The option checked is the one named: snapshot.filter takes the same grammar.
        table = Table.parse(raw, "demo")
        tree = informix_module._parse_row_filter("seen = TIMESTAMP '2024-01-31 10:00:00.1234'")
        with self.assertRaisesRegex(InformixError, "Option 'snapshot.filter' value TIMESTAMP"):
            informix_module._check_row_filter(tree, table, "snapshot.filter")
        # A GC interval left to its default is named by its value, not by None.
        with self.assertRaisesRegex(ValueError, r"'state.gc.interval.hours' \(24"):
            informix_module._state_gc_settings({"state.gc.retention.days": "1"})

    def test_python_evaluation_follows_sql_three_valued_logic(self):
        table = self.filtered_table("value = 'a' OR extra > 5")
        predicate = informix_module._row_filter_predicate(table)
        matches = informix_module._row_filter_matches
        self.assertTrue(matches(predicate, {"value": "a", "extra": None}))  # TRUE OR NULL
        self.assertFalse(matches(predicate, {"value": "b", "extra": None}))  # FALSE OR NULL
        negated = informix_module._row_filter_predicate(self.filtered_table("NOT extra IN (1, 2)"))
        self.assertFalse(matches(negated, {"extra": None}))  # NOT NULL is NULL
        self.assertTrue(matches(negated, {"extra": 3}))
        padded = informix_module._row_filter_predicate(self.filtered_table("value = 'a'"))
        self.assertTrue(matches(padded, {"value": "a  "}))  # trailing spaces ignored

    def test_snapshots_apply_the_filter_with_snapshot_filter(self):
        bridge = _ProjectingBridge()
        options = {"row_filter": "extra >= 8", "snapshot.filter": "id > 0"}
        self.stream(bridge, options)
        self.assertIn("(id > 0) AND (extra >= 8)", bridge.snapshot_filters)

    def test_cdc_membership_follows_the_images(self):
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, self.FILTER)
        cases = (
            ("insert outside", [("INSERT", {"id": 3, "value": "c", "extra": 1})], [], []),
            ("insert inside", [("INSERT", {"id": 3, "value": "c", "extra": 9})], [(3, "c")], []),
            (
                "update stays inside",
                [
                    ("BEFORE_UPDATE", {"id": 2, "value": "b", "extra": 8}),
                    ("AFTER_UPDATE", {"id": 2, "value": "x", "extra": 9}),
                ],
                [(2, "u")],
                [],
            ),
            (
                "update moves in under a new key",
                [
                    ("BEFORE_UPDATE", {"id": 1, "value": "a", "extra": 7}),
                    ("AFTER_UPDATE", {"id": 5, "value": "a", "extra": 9}),
                ],
                [(5, "u")],
                [],
            ),
            (
                "update moves out",
                [
                    ("BEFORE_UPDATE", {"id": 2, "value": "b", "extra": 8}),
                    ("AFTER_UPDATE", {"id": 2, "value": "b", "extra": 1}),
                ],
                [],
                [(2, "d")],
            ),
            (
                "update stays outside",
                [
                    ("BEFORE_UPDATE", {"id": 1, "value": "a", "extra": 7}),
                    ("AFTER_UPDATE", {"id": 1, "value": "z", "extra": 6}),
                ],
                [],
                [],
            ),
            ("delete inside", [("DELETE", {"id": 2, "value": "b", "extra": 8})], [], [(2, "d")]),
            ("delete outside", [("DELETE", {"id": 1, "value": "a", "extra": 7})], [], []),
        )
        for name, records, upserts, deletes in cases:
            with self.subTest(name):
                self.assertEqual(
                    self.changes(connector, bridge, checkpoint, self.FILTER, *records),
                    (upserts, deletes),
                )

    def test_append_path_tombstones_a_row_leaving_the_filter(self):
        bridge = _ProjectingBridge()
        bridge.tables = [_wide_table(primary_keys=())]
        options = {"append.only.ingestion": "true", **self.FILTER}
        connector, checkpoint = self.stream(bridge, options)
        bridge.now = 200
        bridge.changes = self.committed(
            ("BEFORE_UPDATE", {"id": 2, "value": "b", "extra": 8}),
            ("AFTER_UPDATE", {"id": 2, "value": "b", "extra": 1}),
        )
        rows = list(connector.read_table("app.orders", checkpoint, options)[0])
        self.assertEqual(
            [(row["id"], row["extra"], row["_informix_op"]) for row in rows], [(2, 8, "d")]
        )

    def test_changing_the_filter_on_a_running_stream_fails_closed(self):
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, self.FILTER)
        bridge.now = 200
        bridge.changes = [{"op": "TIMEOUT", "lsn": 200}]
        list(
            connector.read_table("app.orders", checkpoint, {"row_filter": "extra>=8"})[0]
        )  # same filter
        with self.assertRaisesRegex(InformixError, "row_filter.*changed.*full refresh"):
            connector.read_table("app.orders", checkpoint, {"row_filter": "extra >= 9"})

    def test_a_filter_column_must_be_selected(self):
        with self.assertRaisesRegex(InformixError, "does not have or does not select"):
            self.connector(_ProjectingBridge())._table(
                "app.orders", {"exclude_columns": "extra", "row_filter": "extra > 1"}
            )

    def test_like_is_stored_and_rendered_with_its_escape_spelled_out(self):
        table = self.filtered_table("value like 'ab%  ' and value not like 'a!_c' escape '!'")
        canonical = "(value LIKE 'ab%' ESCAPE '\\') AND (value NOT LIKE 'a!_c' ESCAPE '!')"
        self.assertEqual(table.row_filter, canonical)
        self.assertEqual(self.filtered_table(table.row_filter).row_filter, canonical)
        self.assertEqual(informix_module._row_filter_sql(table), canonical)

    def test_like_matches_as_informix_does(self):
        # Each case was measured on Informix 14.10 against CHAR, VARCHAR, NVARCHAR, and
        # LVARCHAR columns alike (CHAR values arrive with their padding stripped).
        cases = (
            ("value LIKE 'abc'", "abc  ", True),  # the value's trailing blanks are ignored
            ("value LIKE 'abc_'", "abc  ", False),
            ("value LIKE 'abc  '", "abc", True),  # and so are the pattern's
            ("value LIKE '% '", "", True),
            ("value LIKE '%abc'", " abc", True),  # leading blanks count
            ("value LIKE 'ABC'", "abc", False),  # case-sensitive
            ("value LIKE ''", "", True),
            ("value LIKE '%_%'", "", False),
            ("value LIKE 'a_c'", "a%c", True),
            ("value LIKE 'a\\_c'", "a_c", True),  # backslash escapes by default
            ("value LIKE 'a\\_c'", "abc", False),
            ("value LIKE 'a\\bc'", "abc", True),  # an escaped ordinary character is literal
            ("value LIKE 'a\\c'", "a\\c", False),
            ("value LIKE 'a\\\\c'", "a\\c", True),
            ("value LIKE 'a!_c' ESCAPE '!'", "a_c", True),
            ("value LIKE 'a\\c' ESCAPE '!'", "a\\c", True),  # another escape frees backslash
            ("value LIKE 'a!!c' ESCAPE '!'", "a!c", True),
            ("value LIKE 'a%c'", "a\nc", True),
            ("value NOT LIKE 'a%'", "bc", True),
            ("value NOT LIKE 'a%'", None, False),  # NULL is unknown either way
            ("value LIKE '%'", None, False),
        )
        for text, value, expected in cases:
            with self.subTest(text=text, value=value):
                predicate = informix_module._row_filter_predicate(self.filtered_table(text))
                self.assertIs(
                    informix_module._row_filter_matches(predicate, {"value": value}), expected
                )

    def test_a_filter_nested_too_deep_fails_as_an_invalid_filter(self):
        # The parser descends once per parenthesis, NOT and function call: 350 parentheses
        # raised RecursionError where any other invalid filter names the option.
        for text in (
            "(" * 350 + "value = 'a'" + ")" * 350,
            "NOT " * 400 + "value = 'a'",
            "UPPER(" * 400 + "value" + ")" * 400 + " = 'A'",
        ):
            with self.subTest(text=text[:20]):
                with self.assertRaisesRegex(ValueError, "row_filter.*nests deeper than 64"):
                    self.filtered_table(text)
        table = self.filtered_table("(" * 60 + "value = 'a'" + ")" * 60)
        self.assertEqual(table.row_filter, "value = 'a'")

    def test_a_filter_whose_written_out_form_nests_too_deep_fails_when_given(self):
        # Within the cap as given, the canonical form parenthesizes each operand of NOT, AND and
        # OR and nests deeper: accepted, it failed each later parse of it, the snapshot's and
        # the stream's, and a snapshot.filter's failure named row_filter.
        for text in (
            "NOT " * 33 + "value = 'a'",
            "id = 1 AND " + "UPPER(" * 64 + "value" + ")" * 64 + " = 'A'",
        ):
            with self.subTest(text=text[:20]):
                with self.assertRaisesRegex(ValueError, "row_filter.*nests deeper than 64"):
                    self.filtered_table(text)
                with self.assertRaisesRegex(ValueError, "snapshot.filter.*nests deeper than 64"):
                    informix_module._snapshot_filter({"snapshot.filter": text})

    def test_like_takes_time_linear_in_the_value_for_any_number_of_percent_signs(self):
        # A LIKE pattern became one regex, each % a ``.*``, and a value it does not match
        # backtracked in time growing as the value's length to the count of them:
        # '%%%%%%%%%%b' took 891 s on 60 characters, '%a%a%a%a%b' 2.6 s on 200.
        for text, value in (
            ("value LIKE '%a%a%a%a%b'", "a" * 250),
            ("value LIKE '%%%%%%%%%%b'", "a" * 60),
            ("value LIKE '_%_%_%_%_%_%b_'", "a" * 400),
        ):
            with self.subTest(text=text):
                predicate = informix_module._row_filter_predicate(self.filtered_table(text))
                started = time.monotonic()
                self.assertIs(
                    informix_module._row_filter_matches(predicate, {"value": value}), False
                )
                self.assertLess(time.monotonic() - started, 0.5)

    def test_like_with_several_percent_signs_matches_as_the_whole_pattern_does(self):
        # Checked against the whole pattern as one regex, which is right, if slow, on these.
        generator = random.Random(7)
        for _ in range(3000):
            pattern = "".join(generator.choice("ab%_") for _ in range(generator.randint(0, 7)))
            pattern = pattern.rstrip(" ")
            value = "".join(generator.choice("ab") for _ in range(generator.randint(0, 9)))
            expected = re.fullmatch(
                "".join({"%": ".*", "_": "."}.get(c, re.escape(c)) for c in pattern),
                value,
                re.DOTALL,
            )
            predicate = informix_module._row_filter_predicate(
                self.filtered_table(f"value LIKE '{pattern}'")
            )
            with self.subTest(pattern=pattern, value=value):
                self.assertIs(
                    informix_module._row_filter_matches(predicate, {"value": value}),
                    expected is not None,
                )

    def test_invalid_like_filters_fail(self):
        nvarchar_table = _wide_table()
        nvarchar_table["columns"][1]["type_name"] = "NVARCHAR"
        self.filtered_table("value LIKE 'a%'", nvarchar_table)  # NVARCHAR takes LIKE
        nchar_table = _wide_table()
        nchar_table["columns"][1].update(type_name="NCHAR", length=10)
        self.filtered_table("value LIKE 'a%' OR value IN ('b', 'c')", nchar_table)
        for text, message in (
            ("extra LIKE '1%'", "only apply LIKE to a string column"),
            ("value LIKE 1", "needs a quoted pattern"),
            ("value LIKE 'ab\\'", "ends with its escape character"),
            ("value LIKE 'ab\\ '", "ends with its escape character"),
            ("value LIKE 'ab!' ESCAPE '!'", "ends with its escape character"),
            ("value LIKE 'a' ESCAPE '!!'", "must be one character"),
            ("value LIKE 'a' ESCAPE '%'", "must be one character"),
            ("value NOT = 'a'", "IN, BETWEEN, or LIKE after NOT"),
        ):
            with self.subTest(text):
                with self.assertRaisesRegex((InformixError, ValueError), message):
                    self.filtered_table(text)

    def _function_table(self):
        raw = _wide_table()
        raw["columns"] += [
            {"name": "code", "type_name": "CHAR", "length": 10},
            {
                "name": "amount",
                "type_name": "DECIMAL",
                "length": 0x0A03,
                "precision": 10,
                "scale": 3,
            },
            {"name": "born", "type_name": "DATE"},
        ]
        return raw

    def test_function_filters_render_and_reparse_canonically(self):
        table = self.filtered_table(
            "upper(trim(code)) = 'AB' and year(born) >= 2020 and coalesce(value, 'x') <> 'y'"
            " and mod(extra, 2) = 1 and round(amount, -1) between 10 and 20",
            self._function_table(),
        )
        canonical = (
            "(UPPER(TRIM(code)) = 'AB') AND (YEAR(born) >= 2020) AND "
            "(COALESCE(value, 'x') <> 'y') AND (MOD(extra, 2) = 1) AND "
            "(ROUND(amount, -1) BETWEEN 10 AND 20)"
        )
        self.assertEqual(table.row_filter, canonical)
        self.assertEqual(
            self.filtered_table(canonical, self._function_table()).row_filter, canonical
        )
        # COALESCE goes to Informix as NVL, which keeps an LVARCHAR result unpadded.
        self.assertEqual(
            informix_module._row_filter_sql(table), canonical.replace("COALESCE(", "NVL(")
        )

    def test_functions_evaluate_as_informix_was_measured_to(self):
        # Each case was measured on Informix 14.10 (2,352 function cases in all), with
        # CHAR values blank-padded to their width before a function sees them.
        raw = self._function_table()
        cases = (
            ("upper(code) = 'ABC'", {"code": "abc"}, True),
            ("upper(value) = '\u00e0B'", {"value": "\u00e0b"}, True),  # ASCII letters only
            ("char_length(code) = 10", {"code": "abc"}, True),  # padded CHAR
            ("char_length(rtrim(code)) = 3", {"code": "abc"}, True),
            ("length(value) = 3", {"value": "abc  "}, True),  # trailing blanks not counted
            ("substr(value, 4) IS NULL", {"value": "abc"}, True),  # start past the end
            ("substr(value, 1, 0) = ''", {"value": "abc"}, True),
            ("substr(code, 11) IS NULL", {"code": "abc"}, True),
            ("substr(code, 2, 3) = 'bc'", {"code": "abc"}, True),
            ("char_length(substr(code, 2, 3)) = 3", {"code": "abc"}, True),
            ("char_length(nvl(code, 'none')) = 10", {"code": None}, True),  # fallback padded
            ("lpad(value, 2, '*') = 'ab'", {"value": "abc"}, True),  # truncates
            ("rpad(value, 5, '.-') = 'ab.-.'", {"value": "ab"}, True),
            ("mod(amount, 3) = -2", {"amount": Decimal("-2.500")}, True),  # truncates first
            ("round(amount, 0) = -3", {"amount": Decimal("-2.500")}, True),  # half away from 0
            ("trunc(amount, -1) = 120", {"amount": Decimal("123.456")}, True),
            ("weekday(born) = 0", {"born": date(2023, 1, 1)}, True),  # Sunday
            ("upper(value) = 'X'", {"value": None}, False),
        )
        for text, row, expected in cases:
            with self.subTest(text):
                predicate = informix_module._row_filter_predicate(self.filtered_table(text, raw))
                self.assertIs(informix_module._row_filter_matches(predicate, row), expected)

    def test_lpad_and_rpad_fill_only_the_gap(self):
        # The fill is built from as many pad repeats as the gap takes, not the whole width's
        # worth of the pad: the same text as before for every pad, an empty one included.
        def old(name, text, width, pad):
            if len(text) >= width:
                return text[:width]
            fill = (pad * width)[: width - len(text)]
            return fill + text if name == "LPAD" else text + fill

        for name in ("LPAD", "RPAD"):
            for text, width, pad in (
                ("ab", 5, ".-"),
                ("ab", 6, ".-"),
                ("", 7, "xyz"),
                ("abc", 2, "*"),
                ("abc", 3, "*"),
                ("ab", 5, ""),
                ("ab", 32767, "\u00e0b"),
            ):
                with self.subTest(name=name, text=text, width=width, pad=pad):
                    self.assertEqual(
                        informix_module._apply_function(name, text, [str(width), pad], {}),
                        old(name, text, width, pad),
                    )

    def test_invalid_function_filters_fail(self):
        raw = self._function_table()
        for text, message in (
            ("hash(value) = 'x'", "only transform_columns applies"),
            ("upper(extra) = 'x'", "cannot apply UPPER to a number"),
            ("year(value) = 1", "cannot apply YEAR to a string"),
            ("substr(value, 0) = 'x'", "SUBSTR takes a start from 1"),
            ("mod(extra, 0) = 1", "MOD takes a whole, non-zero divisor"),
            ("round(amount, 0.5) = 1", "takes whole digits"),
            ("upper(value, 'x') = 'x'", "gives UPPER 2 argument"),
            ("nvl(extra, 'x') = 1", "gives NVL a string where it takes a number"),
            ("upper(value) > 1", "a string, with a number value"),
            ("today() = 1", "TODAY\\(\\) is not a supported function"),
        ):
            with self.subTest(text):
                with self.assertRaisesRegex((InformixError, ValueError), message):
                    self.filtered_table(text, raw)

    def test_cdc_membership_follows_a_function_filter(self):
        options = {"row_filter": "upper(value) LIKE 'B%'"}
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, options)
        moved_out = (
            ("BEFORE_UPDATE", {"id": 2, "value": "b", "extra": 8}),
            ("AFTER_UPDATE", {"id": 2, "value": "x", "extra": 8}),
        )
        self.assertEqual(
            self.changes(connector, bridge, checkpoint, options, *moved_out), ([], [(2, "d")])
        )

    def test_cdc_membership_follows_a_like_filter(self):
        options = {"row_filter": "value LIKE 'b%'"}
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, options)
        moved_out = (
            ("BEFORE_UPDATE", {"id": 2, "value": "b", "extra": 8}),
            ("AFTER_UPDATE", {"id": 2, "value": "x", "extra": 8}),
        )
        self.assertEqual(
            self.changes(connector, bridge, checkpoint, options, *moved_out), ([], [(2, "d")])
        )
        inserted = ("INSERT", {"id": 3, "value": "bob", "extra": 1})
        self.assertEqual(
            self.changes(connector, bridge, checkpoint, options, inserted), ([(3, "c")], [])
        )

    def test_a_char_operand_is_padded_to_its_byte_width(self):
        # Informix pads a CHAR(4) to four bytes: '\u00e9' is two bytes in UTF-8, so the padded
        # value is three characters, and one byte in ISO 8859-1, so four. NCHAR pads alike.
        matches = informix_module._row_filter_matches
        predicate = informix_module._row_filter_predicate
        for type_name in ("CHAR", "NCHAR"):
            with self.subTest(type_name):
                raw = _table()
                raw["columns"].append({"name": "code", "type_name": type_name, "length": 4})
                table = informix_module._apply_row_filter(
                    Table.parse(raw, "demo"), "CHAR_LENGTH(code) = 3"
                )
                self.assertTrue(matches(predicate(table, "utf-8"), {"code": "\u00e9"}))
                self.assertFalse(matches(predicate(table, "latin-1"), {"code": "\u00e9"}))

    def test_file_records_count_length_in_the_connection_database_locale(self):
        # DB_LOCALE is a connection option: an executor's filter must read it from there
        # rather than default to ISO 8859-1 while the CDC path counts UTF-8 bytes.
        path = os.path.join(self._shared_state.name, "orders.unl")
        with open(path, "wb") as handle:
            handle.write("3|caf\u00e9|9|\n4|cafe|9|\n".encode("utf-8"))
        partition = {
            "kind": "unl_split",
            "path": path,
            "start_byte": 0,
            "end_byte": os.path.getsize(path),
            "gzip": False,
            "columns": [
                {"name": "id", "type_name": "INTEGER"},
                {"name": "value", "type_name": "VARCHAR", "length": 20},
                {"name": "extra", "type_name": "INTEGER"},
            ],
            "row_filter": "LENGTH(value) = 5",
            "snapshot_lsn": 100,
            "exposed_name": "app.orders",
            "encoding": "utf-8",
        }
        utf8 = self.connector(_ProjectingBridge(), DB_LOCALE="en_US.utf8")
        self.assertEqual([row["id"] for row in utf8._read_unl_split(partition, {})], [3])
        latin1 = self.connector(_ProjectingBridge())
        self.assertEqual([row["id"] for row in latin1._read_unl_split(partition, {})], [])


class ColumnRenameTests(_TableOptionTestCase):
    """rename_columns changes only the names the connector reports -- schema, rows, and
    key -- while every other option keeps naming source columns."""

    RENAME = {"rename_columns": '{"value": "label", "extra": "amount"}'}

    def test_a_destination_name_with_a_control_character_is_refused(self):
        # Only newline and tab were refused among the control characters: a carriage
        # return, NUL or escape reached the destination's column name.
        for name in ("b\rc", "b\x00c", "b\x1bc", "b\x7fc"):
            with self.subTest(name=repr(name)), self.assertRaises(ValueError):
                informix_module._column_renames({"rename_columns": json.dumps({"value": name})})

    def test_transforms_given_as_a_json_array_are_refused(self):
        # Read as pairs, [] and {} are both empty: an array was taken for no transforms.
        with self.assertRaisesRegex(ValueError, "must map column names to expressions"):
            informix_module._column_transforms({"transform_columns": "[]"})

    def test_renames_parse_from_json_or_pairs(self):
        parse = informix_module._column_renames
        expected = (("extra", "amount"), ("value", "label"))
        self.assertEqual(parse(self.RENAME), expected)
        self.assertEqual(parse({"rename_columns": " value : label, extra:amount "}), expected)
        self.assertIsNone(parse({"rename_columns": "value:value"}))  # no-op entries drop out
        self.assertIsNone(parse({}))
        for raw, message in (
            ('{"value": "a", "value": "b"}', "renames a column twice"),
            ("value:a, value:b", "renames a column twice"),
            ('{"value": 1}', "map column names to column names"),
            ("{not json", "not a valid JSON object"),
            ("value=label", "JSON object or 'source:destination' pairs"),
            ("value:", "empty column name"),
            ("value:my label", "can't hold"),
            ("value:a(b)", "can't hold"),
        ):
            with self.subTest(raw):
                with self.assertRaisesRegex(ValueError, message):
                    parse({"rename_columns": raw})

    def test_schema_rows_and_key_use_the_destination_names(self):
        options = {"rename_columns": "id:order_id, value:label"}
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, options)

        schema = connector.get_table_schema("app.orders", dict(options))
        metadata = connector.read_table_metadata("app.orders", dict(options))
        bridge.now = 200
        bridge.changes = self.committed(
            ("INSERT", {"id": 3, "value": "c", "extra": 9}),
            ("DELETE", {"id": 1, "value": "a", "extra": 7}),
        )
        upserts = list(connector.read_table("app.orders", checkpoint, dict(options))[0])
        deletes = list(connector.read_table_deletes("app.orders", checkpoint, dict(options))[0])

        names = [field.name for field in schema.fields]
        self.assertEqual(names[:3], ["order_id", "label", "extra"])
        self.assertEqual(metadata["primary_keys"], ["order_id"])
        self.assertEqual(
            [(row["order_id"], row["label"], row["extra"]) for row in upserts], [(3, "c", 9)]
        )
        self.assertEqual([(row["order_id"], row["_informix_op"]) for row in deletes], [(1, "d")])
        self.assertFalse({"id", "value"} & (set(upserts[0]) | set(deletes[0])))
        # Internally the source names stand: the capture still asks Informix for them.
        self.assertEqual(bridge.change_reads[-1][0][0]["columns"], ["id", "value", "extra"])

    def test_snapshot_rows_and_partitions_are_renamed(self):
        bridge = _ProjectingBridge()
        connector = self.connector(bridge)
        rows, _ = connector.read_table("app.orders", {}, dict(self.RENAME))
        self.assertEqual(
            [(row["id"], row["label"], row["amount"]) for row in rows], [(1, "a", 7), (2, "b", 8)]
        )
        encoded = connector._encode_embedded_rows([{"id": 5, "value": "e", "extra": 1}])
        partition_rows = list(
            connector.read_partition(
                "app.orders", {"kind": "embedded", "rows": encoded}, dict(self.RENAME)
            )
        )
        self.assertEqual(partition_rows, [{"id": 5, "label": "e", "amount": 1}])

    def test_columns_may_swap_names_but_not_clash(self):
        connector = self.connector(_ProjectingBridge())
        swapped = connector._table("app.orders", {"rename_columns": "value:extra, extra:value"})
        self.assertEqual(swapped.column_renames, (("extra", "value"), ("value", "extra")))
        for raw, message in (
            ("value:extra", "more than one column named extra"),
            ("value:EXTRA", "more than one column named"),  # Delta ignores case
            ("value:_informix_op", "more than one column named _informix_op"),
            ("missing:x", "does not have or does not select: missing"),
        ):
            with self.subTest(raw):
                with self.assertRaisesRegex(InformixError, message):
                    connector._table("app.orders", {"rename_columns": raw})
        with self.assertRaisesRegex(InformixError, "does not select: extra"):
            connector._table(
                "app.orders", {"exclude_columns": "extra", "rename_columns": "extra:amount"}
            )

    def test_other_options_keep_naming_source_columns(self):
        options = {"rename_columns": "extra:amount", "row_filter": "extra >= 8"}
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, options)
        inserted = ("INSERT", {"id": 3, "value": "c", "extra": 9})
        self.assertEqual(
            self.changes(connector, bridge, checkpoint, options, inserted), ([(3, "c")], [])
        )

    def test_changing_the_renames_on_a_running_stream_fails_closed(self):
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, self.RENAME)
        bridge.now = 200
        bridge.changes = [{"op": "TIMEOUT", "lsn": 200}]
        reordered = {"rename_columns": "extra:amount,value:label"}
        list(connector.read_table("app.orders", checkpoint, reordered)[0])  # same renames
        with self.assertRaisesRegex(InformixError, "rename_columns.*changed.*full refresh"):
            connector.read_table("app.orders", checkpoint, {"rename_columns": "value:label"})

    def test_a_renamed_column_dropped_at_the_source_asks_for_its_entry_to_go(self):
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, self.RENAME)
        del bridge.tables[0]["columns"][2]  # ALTER TABLE ... DROP (extra)
        bridge.now = 200
        bridge.changes = [{"op": "TIMEOUT", "lsn": 200}]
        with self.assertRaisesRegex(InformixError, "does not select: extra"):
            connector.read_table("app.orders", checkpoint, dict(self.RENAME))
        edited = {"rename_columns": "value:label"}
        rows, end = connector.read_table("app.orders", checkpoint, edited)
        self.assertEqual(list(rows), [])
        self.assertNotEqual(end["schema_fingerprint"], checkpoint["schema_fingerprint"])

    def test_tables_without_renames_keep_their_fingerprint(self):
        connector = self.connector(_ProjectingBridge())
        plain = connector._table("app.orders", {})
        renamed = connector._table("app.orders", dict(self.RENAME))
        self.assertIsNone(plain.column_renames)
        self.assertNotIn("column_renames", _schema_state(plain, 1)["table"])
        self.assertNotEqual(_schema_fingerprint(plain), _schema_fingerprint(renamed))
        restored = Table.parse(_schema_state(renamed, 1)["table"], "demo")
        self.assertEqual(restored.column_renames, renamed.column_renames)
        self.assertEqual(_schema_fingerprint(restored), _schema_fingerprint(renamed))


class ColumnTransformTests(_TableOptionTestCase):
    """transform_columns replaces values as rows leave the connector, on every path, before
    renames; row_filter and the key options keep seeing source values."""

    KEY = "0123456789abcdef-test-key"
    MASKED = {"transform_columns": '{"value": "MASK(value, 1)", "extra": "NULLIFY(extra)"}'}

    def test_round_and_trunc_read_a_float_by_the_digits_it_shows(self):
        # 1.15 and 12.34 are binary 1.1499... and 12.3399... as floats; rounding those
        # would give 1.1 and 12.33, against what the value shows and the documented halves.
        apply = informix_module._apply_function
        self.assertEqual(apply("ROUND", 1.15, [1], {}), 1.2)
        self.assertEqual(apply("ROUND", -1.15, [1], {}), -1.2)
        self.assertEqual(apply("TRUNC", 12.34, [2], {}), 12.34)
        self.assertEqual(apply("ROUND", Decimal("1.15"), [1], {}), Decimal("1.2"))

    def test_a_transform_past_38_integer_digits_fails_by_name(self):
        # ROUND to a negative digit of a DECIMAL(38,0) has no digit for the carry: 38 nines
        # to the ten is 10^38, which no Spark decimal holds, and the batch failed in Spark.
        operand = ("fn", "ROUND", ("v", ("number", Decimal(-1))))
        transforms = (("v", "ROUND(v, -1)", operand),)
        context = {"encoding": "utf-8", "hash_key": b""}
        rows = informix_module._transformed_rows(
            iter([{"v": Decimal("9" * 37)}, {"v": Decimal("9" * 38)}]), transforms, context
        )
        self.assertEqual(next(rows)["v"], Decimal(10) ** 37)
        with self.assertRaisesRegex(InformixError, "more integer digits than a DECIMAL\\(38\\)"):
            next(rows)

    def test_a_fallback_on_a_wide_decimal_keeps_its_digits(self):
        # A DECIMAL(32,10) fallback holds 30 digits, past Python's default 28.
        raw = _table()
        raw["columns"].append(
            {"name": "amount", "type_name": "DECIMAL", "precision": 32, "scale": 10}
        )
        column = Table.parse(raw, "demo").columns[-1]
        value = Decimal("12345678901234567890")

        number = informix_module._number_for_column(value, column, {})

        self.assertEqual(number, value)
        self.assertEqual(number.as_tuple().exponent, -10)

    def keyed(self, bridge):
        return self.connector(bridge, **{"transform.hash.key": self.KEY})

    def stream(self, bridge, options, connector=None):
        connector = connector or self.connector(bridge)
        rows, checkpoint = connector.read_table("app.orders", {}, dict(options))
        return connector, checkpoint, list(rows)

    def test_dropping_the_only_hashed_column_takes_its_entry_out_without_a_refresh(self):
        # The HASH entry goes with its dropped column, as the README asks; the transforms
        # left use no key, which is no change of key for the rows already landed.
        bridge = _ProjectingBridge()
        hashed = {"transform_columns": '{"extra": "HASH(extra)", "value": "UPPER(value)"}'}
        connector, checkpoint, _ = self.stream(bridge, hashed, self.keyed(bridge))
        bridge.tables[0]["columns"] = [
            column for column in bridge.tables[0]["columns"] if column["name"] != "extra"
        ]
        bridge.now = 200
        bridge.changes = [{"op": "TIMEOUT", "lsn": 200}]
        left = {"transform_columns": '{"value": "UPPER(value)"}'}

        _, stepped = self.keyed(bridge).read_table("app.orders", checkpoint, dict(left))

        self.assertNotEqual(stepped["schema_fingerprint"], checkpoint["schema_fingerprint"])

    def test_transforms_parse_from_a_json_object(self):
        parse = informix_module._column_transforms
        parsed = parse({"transform_columns": '{"value": "mask( value ,1)", "id": "hash(id)"}'})
        self.assertEqual(
            [(name, text) for name, text, _ in parsed],
            [("id", "HASH(id)"), ("value", "MASK(value, 1)")],
        )
        self.assertIsNone(parse({}))
        for raw, message in (
            ("{not json", "not a valid JSON object"),
            ('{"value": 1}', "map column names to expressions"),
            ('{"value": "MASK(value)", "value": "HASH(value)"}', "transforms a column twice"),
            ('{"value": "value"}', "applies no function"),
            ('{"value": "SHA2(value)"}', "SHA2\\(\\) is not a supported function"),
            ('{"value": "MASK(value) = 1"}', "unexpected"),
        ):
            with self.subTest(raw):
                with self.assertRaisesRegex(ValueError, message):
                    parse({"transform_columns": raw})

    def test_snapshot_changes_and_schema_carry_the_transformed_values(self):
        bridge = _ProjectingBridge()
        connector, checkpoint, snapshot = self.stream(bridge, self.MASKED)
        schema = connector.get_table_schema("app.orders", dict(self.MASKED))
        bridge.now = 200
        bridge.changes = self.committed(("INSERT", {"id": 3, "value": "secret", "extra": 9}))
        upserts = list(connector.read_table("app.orders", checkpoint, dict(self.MASKED))[0])

        # A value no longer than the characters MASK keeps is masked whole.
        self.assertEqual(
            [(row["id"], row["value"], row["extra"]) for row in snapshot],
            [(1, "*", None), (2, "*", None)],
        )
        self.assertEqual(
            [(row["id"], row["value"], row["extra"]) for row in upserts], [(3, "*****t", None)]
        )
        fields = {field.name: field for field in schema.fields}
        self.assertEqual(type(fields["value"].dataType).__name__, "StringType")
        self.assertEqual(type(fields["extra"].dataType).__name__, "IntegerType")
        self.assertTrue(fields["extra"].nullable)

    def test_a_hashed_key_matches_across_snapshot_changes_and_deletes(self):
        options = {"transform_columns": '{"id": "HASH(id)", "value": "UPPER(value)"}'}
        bridge = _ProjectingBridge()
        connector, checkpoint, snapshot = self.stream(bridge, options, self.keyed(bridge))
        bridge.now = 200
        bridge.changes = self.committed(
            ("BEFORE_UPDATE", {"id": 2, "value": "b", "extra": 8}),
            ("AFTER_UPDATE", {"id": 2, "value": "z", "extra": 8}),
            ("DELETE", {"id": 1, "value": "a", "extra": 7}),
        )
        upserts = list(connector.read_table("app.orders", checkpoint, dict(options))[0])
        deletes = list(connector.read_table_deletes("app.orders", checkpoint, dict(options))[0])
        expected = {
            n: hmac.new(self.KEY.encode(), str(n).encode(), hashlib.sha256).hexdigest()
            for n in (1, 2)
        }

        self.assertEqual([row["id"] for row in snapshot], [expected[1], expected[2]])
        self.assertEqual([(row["id"], row["value"]) for row in upserts], [(expected[2], "Z")])
        self.assertEqual([row["id"] for row in deletes], [expected[1]])  # matches its row
        schema = connector.get_table_schema("app.orders", dict(options))
        self.assertEqual(type(schema.fields[0].dataType).__name__, "StringType")
        metadata = connector.read_table_metadata("app.orders", dict(options))
        self.assertEqual(metadata["primary_keys"], ["id"])

    def test_hash_needs_a_key_and_keys_only_take_hash(self):
        bridge = _ProjectingBridge()
        unkeyed = self.connector(bridge)
        with self.assertRaisesRegex(InformixError, "transform.hash.key"):
            unkeyed._table("app.orders", {"transform_columns": '{"value": "HASH(value)"}'})
        # A connection option only, as the spec has it: a table's configuration cannot carry
        # it (it is not in the allowlist), and one given there is not the key.
        with self.assertRaisesRegex(InformixError, "transform.hash.key"):
            unkeyed._table(
                "app.orders",
                {
                    "transform_columns": '{"value": "HASH(value)"}',
                    "transform.hash.key": "a-key-of-16+chars-given-per-table",
                },
            )
        short = self.connector(bridge, **{"transform.hash.key": "short"})
        with self.assertRaisesRegex(InformixError, "at least 16 characters"):
            short._table("app.orders", {"transform_columns": '{"value": "HASH(value)"}'})
        keyed = self.keyed(bridge)
        for raw, message in (
            ('{"id": "ABS(id)"}', "may only HASH key column id"),
            ('{"id": "HASH(ABS(id))"}', "may only HASH key column id"),
            ('{"value": "UPPER(extra)"}', "may only read the column it replaces"),
            ('{"missing": "MASK(missing)"}', "does not have or does not select"),
            ('{"extra": "UPPER(extra)"}', "cannot apply UPPER to a number"),
        ):
            with self.subTest(raw):
                with self.assertRaisesRegex(InformixError, message):
                    keyed._table("app.orders", {"transform_columns": raw})

    def test_a_function_on_a_column_it_cannot_take_names_the_type(self):
        # An INTEGER may widen to FLOAT, which no numeric function takes: the restart said
        # "cannot apply ABS to a other value".
        columns = {"amount": informix_module.Column("amount", "FLOAT")}
        for operand, message in (
            (("call", "ABS", ["amount"]), "cannot apply ABS to a FLOAT value"),
            (("call", "ROUND", [("call", "NULLIFY", ["amount"])]), "ROUND to a FLOAT value"),
        ):
            with self.assertRaisesRegex(InformixError, message):
                informix_module._expression_kind(
                    operand, columns, "transform_columns", "app.orders", filtering=False
                )

    def test_an_advisory_offset_with_a_bad_capacity_count_is_refused(self):
        # The other eight advisory fields were checked before the offset collapsed to {};
        # a malformed capacity_retry_count went unseen, as _validated_offset only sees {}.
        effective = informix_module.InformixLakeflowConnect._effective_start_offset
        for value in (-1, True, "2"):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    effective({"capacity_retry_count": value})
        self.assertEqual(effective({"capacity_retry_count": 2}), {})

    def test_the_connection_staging_sweep_runs_at_the_gc_interval(self):
        # The touch comes at a quarter of the retention where that is shorter; the
        # staging sweep's interval is state.gc.interval.hours, as documented.
        scope = "11111111-2222-3333-4444-555555555555_@_66666666-7777-8888-9999-000000000000"
        connector = self.connector(
            FakeBridge(), **{"state.gc.retention.days": "1", "state.gc.interval.hours": "12"}
        )
        connector.set_registration_scope(scope)
        table = connector._table("app.orders", {})
        connector._state_op_with_reconnect = lambda call, operation: 0
        with mock.patch.object(connector, "_maybe_sweep_connection_staging") as sweep:
            connector._touch_table_state(table)
        sweep.assert_called_once_with(12 * 3600)

    def test_the_compare_tool_keeps_a_lone_carriage_return_in_its_record(self):
        # read_text translated a value's \r into a record end; UNLOAD (and the connector)
        # end records on \n only.
        import compare_live_data_test_tool as tool

        with tempfile.TemporaryDirectory() as folder:
            root = pathlib.Path(folder)
            (root / "t.unl").write_bytes(b"1|a\rb|\n2|c|\n")
            columns = ["k", "v"]
            destination = [{"k": "1", "v": "a\rb"}, {"k": "2", "v": "c"}]
            result = tool.compare_table(
                "t", root / "t.unl", destination, columns, dict.fromkeys(columns, "STRING"),
                ["k"], root / "t.dest.unl",
            )
        self.assertEqual((result["missing_rows"], result.get("extra_rows")), (0, 0))

    def test_hash_digests_numbers_in_one_form(self):
        # A hashed INTEGER key widened to DECIMAL or FLOAT keeps its digest, and a
        # variable-scale DECIMAL hashes the same from a file ("1.5") and CDC ("1.50").
        text = informix_module._hash_text
        self.assertEqual({text(5), text(5.0), text(Decimal("5.00")), text(Decimal("5E+0"))}, {"5"})
        self.assertEqual({text(1.5), text(Decimal("1.5")), text(Decimal("1.50"))}, {"1.5"})
        self.assertEqual((text(Decimal("0.00")), text(Decimal("-12.340"))), ("0", "-12.34"))
        self.assertEqual((text(True), text(b"\x01")), ("true", "01"))

    def test_hash_is_detected_in_the_expression_not_its_literals(self):
        unkeyed = self.connector(_ProjectingBridge())
        table = unkeyed._table(
            "app.orders", {"transform_columns": "{\"value\": \"REPLACE(value, 'HASH(', 'x')\"}"}
        )
        self.assertIsNone(table.transform_key_id)

    def test_integer_result_functions_land_as_integers(self):
        options = {"transform_columns": '{"value": "LENGTH(value)"}'}
        connector, _, snapshot = self.stream(_ProjectingBridge(), options)
        schema = connector.get_table_schema("app.orders", dict(options))
        fields = {field.name: field for field in schema.fields}
        self.assertEqual(type(fields["value"].dataType).__name__, "IntegerType")
        self.assertEqual([row["value"] for row in snapshot], [1, 1])

    def test_a_transform_result_outside_64_bits_is_refused(self):
        # ABS of the lowest INT8, or a BIGINT rounded up past the highest: no 64-bit
        # column holds the result, and it failed far from its cause, in Spark's row
        # conversion.
        rows = [{"id": 1, "big": 5}, {"id": 2, "big": 1 << 63}]
        transforms = (("big", None, "big"),)
        with mock.patch.object(
            informix_module, "_expression_value", lambda operand, row, ctx: row["big"]
        ):
            shaped = informix_module._transformed_rows(iter(rows[:1]), transforms, {})
            self.assertEqual(list(shaped), [{"id": 1, "big": 5}])
            with self.assertRaisesRegex(InformixError, "outside the range of a 64-bit integer"):
                list(informix_module._transformed_rows(iter(rows), transforms, {}))

    def test_nvl_falls_back_in_the_column_type(self):
        options = {"transform_columns": '{"extra": "NVL(extra, 0)"}'}
        bridge = _ProjectingBridge()
        connector, checkpoint, _ = self.stream(bridge, options)
        bridge.now = 200
        bridge.changes = self.committed(("INSERT", {"id": 3, "value": "c", "extra": None}))
        upserts = list(connector.read_table("app.orders", checkpoint, dict(options))[0])
        self.assertEqual([(row["id"], row["extra"]) for row in upserts], [(3, 0)])
        self.assertIs(type(upserts[0]["extra"]), int)  # not the Decimal the literal parsed to
        with self.assertRaisesRegex(InformixError, "whole numbers only"):
            connector._table("app.orders", {"transform_columns": '{"extra": "NVL(extra, 1.5)"}'})
        # Nor one the column's type cannot hold: left to the first NULL row to show.
        with self.assertRaisesRegex(InformixError, "more than a .* column holds"):
            connector._table(
                "app.orders", {"transform_columns": '{"extra": "NVL(extra, 99999999999999999999)"}'}
            )
        connector._table("app.orders", {"transform_columns": '{"extra": "NVL(extra, 32767)"}'})
        number = informix_module._number_for_column
        column = informix_module.Column.parse
        decimal = column({"name": "p", "type_name": "DECIMAL", "precision": 10, "scale": 2})
        money = column({"name": "m", "type_name": "MONEY", "precision": 16, "scale": 2})
        self.assertEqual(number(Decimal("7"), decimal, {}), Decimal("7.00"))
        self.assertEqual(str(number(Decimal("7"), money, {})), "7.00")
        bigint = column({"name": "n", "type_name": "BIGINT"})
        self.assertIs(type(number(Decimal("7"), bigint, {})), int)

    def test_nvl_on_a_float_falls_back_as_its_values_are(self):
        # NVL and COALESCE took no FLOAT, though they only stand a literal in for a NULL:
        # the fallback lands as the column's values do, a SMALLFLOAT's in its 32 bits.
        number = informix_module._number_for_column
        column = informix_module.Column.parse
        double = number(Decimal("0.1"), column({"name": "f", "type_name": "FLOAT"}), {})
        single = number(Decimal("0.1"), column({"name": "s", "type_name": "SMALLFLOAT"}), {})
        self.assertEqual((type(double), double), (float, 0.1))
        self.assertEqual(single, informix_module._float32(0.1))
        for type_name in ("FLOAT", "SMALLFLOAT"):
            raw = _wide_table()
            raw["columns"][2]["type_name"] = type_name
            bridge = FakeBridge()
            bridge.tables = [raw]
            connector = self.connector(bridge)
            for transform in ("NVL(extra, 1.5)", "COALESCE(extra, -2)", "NULLIFY(extra)"):
                with self.subTest(type_name=type_name, transform=transform):
                    connector._table(
                        "app.orders", {"transform_columns": json.dumps({"extra": transform})}
                    )
            for transform, message in (
                ("NVL(extra, 'x')", "where it takes a number"),
                ("NVL(extra, 0.123456789012345678)", "more than 17 significant digits"),
                ("ROUND(extra, 1)", f"cannot apply ROUND to a {type_name} value"),
            ):
                with self.subTest(type_name=type_name, transform=transform):
                    with self.assertRaisesRegex(InformixError, message):
                        connector._table(
                            "app.orders", {"transform_columns": json.dumps({"extra": transform})}
                        )

    def test_numeric_transforms_return_the_type_their_column_arrives_as(self):
        # The schema keeps the column's type, so ROUND, TRUNC, ABS and MOD hand back the
        # value in the type it arrived as: a variable-scale DECIMAL delivered as a string
        # stays a fixed-point string, one delivered as a double stays a float.
        apply = informix_module._apply_function
        self.assertEqual(apply("ROUND", "12345.67", [-3], {}), "12000")
        self.assertEqual(apply("TRUNC", "0.000000123456", [9], {}), "0.000000123")
        self.assertEqual(apply("ABS", "-0.0000001", [], {}), "0.0000001")
        self.assertEqual(apply("ROUND", 2.25, [1], {}), 2.3)
        self.assertIs(type(apply("MOD", 7.5, [2], {})), float)
        self.assertEqual(apply("ROUND", 12345, [-2], {}), 12300)
        # Negative digits write the result out in full, not as 1.2E+4.
        self.assertEqual(str(apply("ROUND", Decimal("12345.67"), [-3], {})), "12000")

    def test_an_nvl_fallback_ignores_a_connection_level_decimal_type_as_the_schema_does(self):
        # decimal.variable.type is a table option: the schema and the decoded values ignore
        # a connection-level setting, so an NVL fallback must too, or it lands as a string
        # in a decimal column.
        connector = self.connector(_ProjectingBridge(), **{"decimal.variable.type": "string"})
        column = informix_module.Column.parse(
            {"name": "extra", "type_name": "DECIMAL", "precision": 16, "scale": 255}
        )
        options = {"transform_columns": '{"extra": "NVL(extra, 0)"}'}

        rows = list(connector._output_rows(iter([{"extra": None}]), options, lambda: [column]))

        self.assertIsInstance(rows[0]["extra"], Decimal)

    def test_an_executor_types_the_fallback_from_the_descriptor(self):
        options = {"transform_columns": '{"extra": "NVL(extra, 0)"}'}
        connector = self.connector(_ProjectingBridge())
        table = connector._table("app.orders", options)
        fields = connector._transform_descriptor_fields(table)
        self.assertEqual([column["name"] for column in fields["transform_columns"]], ["extra"])
        path = os.path.join(self._shared_state.name, "orders.unl")
        with open(path, "wb") as handle:
            handle.write(b"3|c||\n")
        partition = {
            "kind": "unl_split",
            "path": path,
            "start_byte": 0,
            "end_byte": os.path.getsize(path),
            "gzip": False,
            "columns": [
                {"name": "id", "type_name": "INTEGER"},
                {"name": "value", "type_name": "VARCHAR", "length": 20},
                {"name": "extra", "type_name": "INTEGER"},
            ],
            "snapshot_lsn": 100,
            "exposed_name": "app.orders",
        }
        rows = list(connector.read_partition("app.orders", partition, dict(options)))
        self.assertEqual([(row["id"], row["extra"]) for row in rows], [(3, 0)])
        self.assertIs(type(rows[0]["extra"]), int)

    def test_an_executor_split_refuses_a_null_in_a_not_null_key_as_the_driver_does(self):
        # The split's stand-in table had no key, so the NULL key check the driver's .unl
        # paths make never ran there: an empty key field landed as a NULL key.
        connector = self.connector(_ProjectingBridge())
        path = os.path.join(self._shared_state.name, "orders_keys.unl")
        with open(path, "wb") as handle:
            handle.write(b"|c||\n")
        partition = {
            "kind": "unl_split",
            "path": path,
            "start_byte": 0,
            "end_byte": os.path.getsize(path),
            "gzip": False,
            "columns": [
                {"name": "id", "type_name": "INTEGER", "nullable": False},
                {"name": "value", "type_name": "VARCHAR", "length": 20},
                {"name": "extra", "type_name": "INTEGER"},
            ],
            "snapshot_lsn": 100,
            "exposed_name": "app.orders",
            "primary_keys": ["id"],
        }
        # The table reads as app.orders, not '""."app.orders"' (owner and name split).
        with self.assertRaisesRegex(
            InformixError, r"A row of 'app\.orders' has NULL in NOT NULL key column id"
        ):
            list(connector.read_partition("app.orders", partition, {}))
        # A descriptor from before the key rode along reads as before.
        del partition["primary_keys"]
        rows = list(connector.read_partition("app.orders", partition, {}))
        self.assertEqual([row["id"] for row in rows], [None])

    def test_a_transform_keeps_a_not_null_column_not_null_unless_it_can_null(self):
        connector = self.keyed(_ProjectingBridge())
        options = {"transform_columns": '{"id": "HASH(id)", "value": "SUBSTR(value, 2)"}'}
        fields = {f.name: f for f in connector.get_table_schema("app.orders", options).fields}
        self.assertFalse(fields["id"].nullable)
        self.assertTrue(fields["value"].nullable)
        # A NOT NULL character column can land a NULL under the default
        # string.null.byte=null (a value holding a NUL byte is one), and the delete flow
        # sends a key and nothing else: the schema says so, and no more than that.
        raw = _wide_table()
        for column in raw["columns"]:
            column["nullable"] = False
        bridge = _ProjectingBridge()
        bridge.tables = [raw]

        def nullable(**extra):
            reader = self.keyed(bridge) if not extra else self.connector(bridge, **extra)
            return {f.name: f.nullable for f in reader.get_table_schema("app.orders", {}).fields}

        by_default = nullable()
        self.assertFalse(by_default["id"])
        self.assertTrue(by_default["value"])
        kept = nullable(**{"string.null.byte": "keep"})
        self.assertFalse(kept["id"] or kept["value"])
        deleted = nullable(**{"string.null.byte": "keep", "isDeleteFlow": "true"})
        self.assertFalse(deleted["id"])
        self.assertTrue(deleted["value"])
        parsed = informix_module._column_transforms(
            {
                "transform_columns": '{"a": "UPPER(MASK(a))", "b": "LOWER(SUBSTR(b, 3))", '
                '"c": "NULLIFY(c)", "d": "ABS(NVL(d, 1))"}'
            }
        )
        operands = {name: operand for name, _, operand in parsed}
        may_null = informix_module._transform_may_null
        self.assertEqual([may_null(operands[name]) for name in "abcd"], [False, True, True, False])

    def test_renames_follow_and_filters_see_source_values(self):
        options = {
            "transform_columns": '{"value": "MASK(value)"}',
            "rename_columns": "value:label",
            "row_filter": "value = 'b'",
        }
        bridge = _ProjectingBridge()
        _, _, snapshot = self.stream(bridge, options)
        self.assertEqual(bridge.snapshot_filters[-1], "value = 'b'")
        connector = self.connector(bridge)
        rows, checkpoint = connector.read_table("app.orders", {}, dict(options))
        bridge.now = 200
        bridge.changes = self.committed(
            ("INSERT", {"id": 3, "value": "b", "extra": 1}),
            ("INSERT", {"id": 4, "value": "c", "extra": 1}),
        )
        upserts = list(connector.read_table("app.orders", checkpoint, dict(options))[0])
        self.assertEqual([(row["id"], row["label"]) for row in upserts], [(3, "*")])  # 4 filtered

    def test_append_tombstones_are_transformed_too(self):
        bridge = _ProjectingBridge()
        bridge.tables = [_wide_table(primary_keys=())]
        options = {"append.only.ingestion": "true", **self.MASKED}
        connector, checkpoint, _ = self.stream(bridge, options)
        bridge.now = 200
        bridge.changes = self.committed(("DELETE", {"id": 2, "value": "bb", "extra": 8}))
        rows = list(connector.read_table("app.orders", checkpoint, options)[0])
        self.assertEqual(
            [(row["value"], row["extra"], row["_informix_op"]) for row in rows], [("*b", None, "d")]
        )

    def test_changing_transforms_or_the_key_on_a_running_stream_fails_closed(self):
        options = {"transform_columns": '{"value": "HASH(value)"}'}
        bridge = _ProjectingBridge()
        connector, checkpoint, _ = self.stream(bridge, options, self.keyed(bridge))
        bridge.now = 200
        bridge.changes = [{"op": "TIMEOUT", "lsn": 200}]
        reformatted = {"transform_columns": '{"value":"hash(value)"}'}
        list(connector.read_table("app.orders", checkpoint, reformatted)[0])  # same transform
        masked = {"transform_columns": '{"value": "MASK(value)"}'}
        with self.assertRaisesRegex(InformixError, "transform_columns.*changed.*full refresh"):
            connector.read_table("app.orders", checkpoint, masked)
        rekeyed = self.connector(bridge, **{"transform.hash.key": "another-key-of-16+chars"})
        with self.assertRaisesRegex(InformixError, "transform.hash.key.*changed"):
            rekeyed.read_table("app.orders", checkpoint, dict(options))

    def test_tables_without_transforms_keep_their_fingerprint(self):
        connector = self.keyed(_ProjectingBridge())
        plain = connector._table("app.orders", {})
        hashed = {"transform_columns": '{"value": "HASH(value)"}'}
        transformed = connector._table("app.orders", hashed)
        self.assertIsNone(plain.column_transforms)
        self.assertNotIn("column_transforms", _schema_state(plain, 1)["table"])
        self.assertNotEqual(_schema_fingerprint(plain), _schema_fingerprint(transformed))
        restored = Table.parse(_schema_state(transformed, 1)["table"], "demo")
        self.assertEqual(restored.column_transforms, (("value", "HASH(value)"),))
        self.assertEqual(_schema_fingerprint(restored), _schema_fingerprint(transformed))
        # The key id is an HMAC under the key, not the key or a plain digest of it.
        self.assertNotIn(self.KEY, json.dumps(_schema_state(transformed, 1)))
