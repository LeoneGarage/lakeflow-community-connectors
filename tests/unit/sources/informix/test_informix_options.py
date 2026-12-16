"""Tests of informix_options.py.

Connection and table options, their defaults, and the connector's numbered messages.
"""

from __future__ import annotations

import collections
import dataclasses
import errno
import hashlib
import json
import logging
import os
import pickle
import random as random_module
import struct
import sys
import threading
import time
import types
from decimal import Decimal
from unittest import mock

from informix_test_support import (
    _DEFAULT_MAX_RECORDS_PER_BATCH,
    _DEFAULT_SNAPSHOT_PAGE_SIZE,
    CURSOR,
    ConnectionCapacityUnavailable,
    FakeBridge,
    FakeCdcTransport,
    InformixError,
    InformixLakeflowConnect,
    LakeflowContractCase,
    PurePythonInformixBridge,
    RecordParser,
    Table,
    _IndexScanSource,
    _informix_available_now_base,
    _KeyedIndexScanSource,
    _KeylessIndexBridge,
    _OwnKeyIndexScanSource,
    _sortable_lsn,
    _stream_offset,
    _table,
    informix_module,
    informix_modules,
)


class OptionsContractTests(LakeflowContractCase):
    """The contract suite's tests of options: run against the in-memory bridge."""

    def test_an_ascending_key_override_has_no_directions_as_the_catalog_gives_none(self):
        # primary.keys naming an ascending index's columns kept (False, ...) where the
        # catalog's own key keeps (): compared, an incremental copy's seeded order failed
        # for nothing (237). So did a promoted nullable ascending index.
        connector = self.connector(FakeBridge())
        table = connector._table("app.orders", {})
        with mock.patch.object(connector, "_override_key_directions", return_value=[False]):
            keyed = connector._apply_primary_key_override(table, {"primary.keys": "id"})
        self.assertEqual(keyed.key_descending, ())
        promoted = dataclasses.replace(
            table,
            primary_keys=(),
            nullable_index_key=("value",),
            nullable_index_descending=(False,),
        )
        promoted = connector._apply_nullable_index_promotion(
            promoted, {"allow.nullable.index": "true"}
        )
        self.assertEqual(promoted.key_descending, ())

    def test_an_index_scan_reads_its_chunks_under_the_tables_own_byte_bound(self):
        # Left out, the connection's snapshot.max.bytes applied to every chunk, and a
        # table's own (0 for none, or a larger one) was not honoured.
        source = _IndexScanSource(random_module.Random(2), transactions=0)
        self._index_scan(source, 50, options={"snapshot.max.bytes": "123456"})
        self.assertEqual(source.chunk_max_bytes, 123456)

    def test_a_keyless_tables_delete_start_check_keys_it_by_the_option_as_its_read_does(self):
        # The read marks a key only the option gives (_apply_primary_key_override); the
        # delete flow's check did not, and failed a keyless table with primary.keys and
        # snapshot.scan=keyset(...) at once (432).
        bridge = FakeBridge()
        bridge.tables = [_table(primary_keys=())]
        connector = self.connector(bridge)
        options = {"primary.keys": "id", "snapshot.scan": "keyset(id)"}
        connector.read_table_metadata("app.orders", options)
        connector._upsert_channel_start_exists("app.orders", options)

    def test_a_promoted_nullable_index_fails_the_delete_start_check_as_its_read_does(self):
        # Only a key the primary.keys option gives is the option's (_apply_primary_key_override);
        # the check took a promoted nullable index for one too, passed snapshot.scan=keyset(...)
        # the read refuses (432), and the delete flow waited on an upsert reader that failed.
        bridge = FakeBridge()
        bridge.tables = [{**_table(primary_keys=()), "nullable_index_key": [["id", False]]}]
        connector = self.connector(bridge)
        promoted = {"allow.nullable.index": "true", "snapshot.scan": "keyset(id)"}
        # And under primary.keys too: the read promotes the index before the option keys it,
        # and the check took the key for the option's alone.
        for options in (promoted, {**promoted, "primary.keys": "id"}):
            with self.subTest(options=options):
                with self.assertRaisesRegex(InformixError, "the table has a key and pages by that"):
                    connector.read_table_metadata("app.orders", options)
                with self.assertRaisesRegex(InformixError, "the table has a key and pages by that"):
                    connector._upsert_channel_start_exists("app.orders", options)

    def test_a_replay_of_staged_snapshot_pages_deletes_none_of_them(self):
        # A replay's start is not committed: one of a batch of several pages deleted each
        # page as it read the next, and its retry found no start page (221).
        bridge = FakeBridge()
        bridge.rows.append({"id": 3, "value": "c"})
        connector = self.connector(bridge, **{"snapshot.page.size": "1"})
        rows, first = connector.read_table("app.orders", {}, {})
        list(rows)
        replay = {informix_module._REPLAY_STOP_LSN_OPTION: str(first["commit_lsn"])}
        with mock.patch.object(connector, "_cleanup_consumed_snapshot_stage_pages") as cleanup:
            rows, _ = connector.read_table("app.orders", first, replay)
            list(rows)
        cleanup.assert_not_called()
        with mock.patch.object(connector, "_cleanup_consumed_snapshot_stage_pages") as cleanup:
            rows, _ = connector.read_table("app.orders", first, {})
            list(rows)
        cleanup.assert_called()

    def test_a_retried_read_without_an_offset_is_returned_as_it_is(self):
        # set(None) failed the retry of a read that returns no offset.
        connector = self.connector(FakeBridge())
        result = (iter(()), None)
        self.assertIs(connector._retried_result(result, {}), result)

    def test_a_row_filter_keeps_a_fractional_fallback_of_an_integer_function_as_sql_does(self):
        # Informix keeps NVL(LENGTH(s), 1.5) at 1.5 for a NULL s: = 1.5 matches the row, = 1
        # none (probed on 14.10, YEAR alike). The change records' check took the fallback
        # as the integer a transform lands it as, and the two disagreed.
        table = dataclasses.replace(Table.parse(_table(), "demo"), row_filter="placeholder")
        expectations = {
            "NVL(LENGTH(value), 1.5) = 1.5": (True, False),
            "NVL(LENGTH(value), 1.5) = 1": (False, False),
            "NVL(LENGTH(value), 1.5) > 1": (True, True),
            "NVL(LENGTH(value), 1.5) < 1.2": (False, False),
        }
        for text, (for_null, for_abc) in expectations.items():
            with self.subTest(text):
                predicate = informix_module._row_filter_predicate(
                    dataclasses.replace(table, row_filter=text)
                )
                self.assertEqual(
                    [
                        informix_module._row_filter_matches(predicate, {"id": 1, "value": value})
                        for value in (None, "abc")
                    ],
                    [for_null, for_abc],
                )

    def test_a_round_past_a_decimals_scale_keeps_its_value_and_its_digits(self):
        # Quantized to more places than it has, a wide value gained trailing zeros past 38
        # digits, which Arrow's Decimal128 refused for the whole batch.
        value = Decimal("12345678901234567890.123456789012345678")
        for name in ("ROUND", "TRUNC"):
            with self.subTest(name):
                result = informix_module._apply_function(name, value, [32], {})
                self.assertEqual(result, value)
                self.assertEqual(result.as_tuple().exponent, value.as_tuple().exponent)
        rounded = informix_module._apply_function("ROUND", Decimal("2.345"), [2], {})
        self.assertEqual(rounded, Decimal("2.35"))

    def test_initial_snapshot_rejects_bridge_without_consistency_contract(self):
        bridge = FakeBridge()
        bridge.consistent_snapshot = None
        connector = self.connector(bridge)

        with self.assertRaisesRegex(InformixError, "consistent_snapshot"):
            connector.read_table("app.orders", {}, {})

        self.assertEqual(bridge.prepared_identities, [])

    def test_cdc_row_commit_time_is_null_when_commit_record_has_no_timestamp(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.orders", {}, {})
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 101},
            {"op": "INSERT", "tx_id": 7, "lsn": 102, "row": {"id": 99, "value": "x"}},
            {"op": "COMMIT", "tx_id": 7, "lsn": 103},
        ]
        rows, _ = connector.read_table("app.orders", checkpoint, {})
        changed = next(row for row in rows if row["id"] == 99)
        self.assertIsNone(changed[informix_module.COMMIT_TIME])

    def test_snapshot_row_carries_source_utc_commit_time(self):
        # Snapshot ("r") rows are stamped with the source-server UTC time captured at the
        # snapshot boundary (FakeBridge.current_utc_time), so they carry an as-of time
        # rather than NULL.
        bridge = FakeBridge()
        connector = self.connector(bridge)
        rows, _ = connector.read_table("app.orders", {}, {})
        rows = list(rows)
        self.assertTrue(rows)
        for row in rows:
            self.assertEqual(row[informix_module.OP], "r")
            self.assertEqual(
                row[informix_module.COMMIT_TIME],
                informix_module._commit_time_value(bridge.utc_now),
            )

    def test_each_message_call_matches_its_template_and_comment(self):
        # informix.py's messages live in informix_messages.json, out of the pickled source.
        # Each _m(index, ...) call passes the values its template has fields for, every
        # template is used, and the comment above the call shows that template.
        import ast
        import string

        with open(informix_module._m.path, encoding="utf-8") as handle:
            templates = json.load(handle)
        used = set()
        calls = []
        for path in informix_modules.part_files("informix"):
            source = path.read_text(encoding="utf-8")
            tree = ast.parse(source)
            statements = [node for node in ast.walk(tree) if isinstance(node, ast.stmt)]
            calls += [
                (path.name, source.splitlines(), statements, call)
                for call in ast.walk(tree)
                if isinstance(call, ast.Call) and getattr(call.func, "id", None) == "_m"
            ]
        for name, lines, statements, call in calls:
            index = call.args[0].value
            used.add(index)
            fields = [
                f for _, f, _, _ in string.Formatter().parse(templates[index]) if f is not None
            ]
            with self.subTest(index=index, module=name, line=call.lineno):
                self.assertEqual(len(call.args) - 1, len(fields))
                statement = max(
                    (s for s in statements if s.lineno <= call.lineno <= s.end_lineno),
                    key=lambda s: (s.lineno, s.col_offset),
                )
                block, number = [], statement.lineno - 2
                while lines[number].strip().startswith("#"):
                    block.insert(0, lines[number].strip()[1:].strip())
                    if block[0].startswith(f"{index}: "):
                        break
                    number -= 1
                comment = " ".join(block)
                self.assertTrue(comment.startswith(f"{index}: "), comment[:80])
                self.assertEqual(comment.split(), f"{index}: {templates[index]}".split())
        # A retired index stays in the file as null, so the others keep their numbers.
        self.assertEqual(used, {index for index, text in enumerate(templates) if text is not None})

    def test_messages_pickle_as_their_path_and_survive_a_missing_file(self):
        # A used message table pickles as its path alone, so the text never rides along with
        # the class; a table that cannot be read still describes the error it was asked for.
        messages = informix_module._m.__class__()
        unused = pickle.dumps(messages)
        messages(0, *range(10))  # loads every template
        self.assertIsNotNone(messages.templates)

        self.assertEqual(pickle.dumps(messages), unused)
        restored = pickle.loads(unused)
        self.assertIsNone(restored.templates)
        restored.path = os.path.join(self._shared_state.name, "missing.json")
        # Saying where the text was looked for: the merged file deployed without it.
        self.assertEqual(restored(7, "x"), f"Informix message 7 ('x',) ({restored.path} not found)")

    def test_messages_inside_a_zip_archive_are_read_from_it(self):
        # Code imported from a zip has its path inside the archive, where open() fails; the
        # table is read from the archive. A member or archive that is not there still falls
        # back to the numbered message.
        import zipfile

        with open(informix_module._m.path, encoding="utf-8") as handle:
            templates = json.load(handle)
        archive = os.path.join(self._shared_state.name, "sources.zip")
        inner = "databricks/labs/community_connector/sources/informix/informix_messages.json"
        with zipfile.ZipFile(archive, "w") as bundle:
            bundle.write(informix_module._m.path, inner)
        not_a_zip = os.path.join(self._shared_state.name, "plain.txt")
        with open(not_a_zip, "w", encoding="utf-8") as handle:
            handle.write("not an archive")

        cases = {
            os.path.join(archive, *inner.split("/")): templates[273].format("db.tab"),
            os.path.join(archive, "missing", "informix_messages.json"): None,
            os.path.join(not_a_zip, "informix_messages.json"): None,
        }
        for path, expected in cases.items():
            with self.subTest(path=os.path.relpath(path, self._shared_state.name)):
                messages = pickle.loads(pickle.dumps(informix_module._m.__class__()))
                messages.path = path
                restored = pickle.loads(pickle.dumps(messages))
                self.assertEqual(
                    restored(273, "db.tab"),
                    expected or f"Informix message 273 ('db.tab',) ({path} not found)",
                )

    def test_logging_calls_hand_their_values_to_the_message(self):
        # A numbered message cannot take %-style arguments: logging would fail formatting it
        # and print a "Logging error" instead. So every logging call passes its values to
        # _m, and the numbered message keeps them.
        import ast

        lazy = []
        for path in informix_modules.part_files("informix"):
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
                if (
                    isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Attribute)
                    and node.func.attr in {"debug", "info", "warning", "error", "exception"}
                    and node.args
                    and getattr(getattr(node.args[0], "func", None), "id", None) == "_m"
                    and len(node.args) > 1
                ):
                    lazy.append((path.name, node.lineno))
        self.assertEqual(lazy, [])

        messages = informix_module._m.__class__()
        messages.path = os.path.join(self._shared_state.name, "missing.json")
        with self.assertLogs("informix-message-test", "WARNING") as logs:
            logging.getLogger("informix-message-test").warning(messages(39, "boom", 1, 5, 2.0))
        self.assertEqual(
            logs.records[0].getMessage(),
            f"Informix message 39 ('boom', 1, 5, 2.0) ({messages.path} not found)",
        )

    def test_a_message_table_built_without_a_file_path_looks_in_the_working_directory(self):
        # The merged source pasted into a notebook cell, or exec'd, runs with no __file__:
        # building the message table there must not stop the connector registering.
        messages_class = informix_module._m.__class__
        init = types.FunctionType(
            messages_class.__init__.__code__, {"os": os, "__builtins__": __builtins__}
        )
        messages = messages_class.__new__(messages_class)
        init(messages)  # pylint: disable=not-callable
        self.assertEqual(messages.path, os.path.join(os.getcwd(), "informix_messages.json"))

    def test_a_message_table_from_another_version_still_describes_the_error(self):
        # A deployment can pair the code with a stale informix_messages.json: an index it
        # lacks, or a template expecting other values, falls back to the numbered message.
        messages = informix_module._m.__class__()
        messages.templates = ["takes {} and {}"]
        self.assertEqual(messages(0, "a", "b"), "takes a and b")
        self.assertEqual(messages(0, "a"), "Informix message 0 ('a',)")
        self.assertEqual(messages(5, "x"), "Informix message 5 ('x',)")

    def test_an_unreadable_message_table_is_retried_after_a_minute(self):
        # A missing table is not looked for on every message, but a file that comes back
        # (a mount that recovers) is read again once the minute has passed.
        with open(informix_module._m.path, encoding="utf-8") as handle:
            templates = json.load(handle)
        path = os.path.join(self._shared_state.name, "late.json")
        messages = informix_module._m.__class__()
        messages.path = path
        clock = [1000.0]
        with (
            mock.patch.object(informix_module.time, "monotonic", lambda: clock[0]),
            mock.patch.object(informix_module.os.path, "isfile", wraps=os.path.isfile) as looks,
        ):
            missing = f"Informix message 7 ('x',) ({path} not found)"
            self.assertEqual(messages(7, "x"), missing)
            tried = looks.call_count
            with open(path, "w", encoding="utf-8") as handle:
                json.dump(templates, handle)
            clock[0] += 59
            self.assertEqual(messages(7, "x"), missing)
            self.assertEqual(looks.call_count, tried)
            clock[0] += 2
            self.assertEqual(messages(7, "x"), templates[7].format("x"))

    def test_a_module_imported_from_a_zip_reads_its_messages(self):
        # The live test runner imports the connector from a zip of the sources: __file__, and
        # with it the message table's path, then points inside the archive.
        import subprocess
        import zipfile

        archive = os.path.join(self._shared_state.name, "informix_src.zip")
        with zipfile.ZipFile(archive, "w") as bundle:
            # The module holding the message table, informix_options, imports nothing of
            # the connector's.
            messages_module = sys.modules[type(informix_module._m).__module__]
            bundle.write(messages_module.__file__, "zipped_informix.py")
            bundle.write(informix_module._m.path, "informix_messages.json")
        with open(informix_module._m.path, encoding="utf-8") as handle:
            expected = json.load(handle)[273].format("db.tab")
        script = (
            "import sys; sys.path.insert(0, sys.argv[1]); import zipped_informix as m; "
            "print(m._m.path); print(m._m(273, 'db.tab'))"
        )
        result = subprocess.run(
            [sys.executable, "-c", script, archive],
            capture_output=True,
            text=True,
            check=True,
            timeout=120,
            env={**os.environ, "PYTHONPATH": os.pathsep.join(p for p in sys.path if p)},
        )
        path, message = result.stdout.splitlines()
        self.assertEqual(path, os.path.join(archive, "informix_messages.json"))
        self.assertEqual(message, expected)

    def test_cdc_max_records_defaults_to_the_largest_window_the_source_accepts(self):
        # Every poll pays a connection slot plus a full CDC session
        # open/activate/close, so requesting fewer records than Informix allows
        # amortises that fixed cost over less log progress. Pin the default to
        # the ceiling so it cannot regress to a smaller window unnoticed.
        self.assertEqual(informix_module._DEFAULT_CDC_MAX_RECORDS, 256)
        transport = FakeCdcTransport([[]])
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = transport
        requested: list[int] = []
        original = transport.execute

        def record(sql, parameters=()):
            if "cdc_opensess" in sql:
                requested.append(int(parameters[2]))
            return original(sql, parameters)

        transport.execute = record
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }
        connector = self.connector()
        default = connector._table_int_option({}, "cdc.max.records", 256, minimum=1, maximum=256)
        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
        ):
            bridge.read_changes([capture], 90, 1, default)

        # The window reaches Informix itself through cdc_opensess, not just the
        # connector's own loop bound.
        self.assertEqual(requested, [256])

    def test_a_keyed_change_log_pages_its_snapshot_by_its_key(self):
        # Paged by its key on the append path; merged by its key, as before (the merge
        # takes the overlap out). A key the scan cannot compare leaves the table's other
        # indexes, and with none the key-paged snapshot that does not follow, with a warning.
        source = _OwnKeyIndexScanSource(random_module.Random(1))
        connector = self.connector(source)
        table = Table.parse(_table(primary_keys=("id",)), "demo")
        append = {"append.only.ingestion": "true"}
        self.assertEqual(connector._scan_index(table, append), (["id"], [False]))
        self.assertIsNone(connector._scan_index(table, {}))
        self.assertIsNone(connector._scan_index(table, {**append, "snapshot.scan": "cursor"}))
        descending = dataclasses.replace(table, key_descending=(True,))
        self.assertEqual(connector._scan_index(descending, append), (["id"], [True]))
        with mock.patch.object(informix_module, "_INDEX_SCAN_KEY_TYPES", frozenset({"VARCHAR"})):
            source.indexes = [(["value"], [False], 3, 20)]
            self.assertEqual(connector._scan_index(table, append), (["value"], [False]))
            source.indexes = [(["id"], [False], 20, 20)]
            with self.assertLogs(informix_modules.LOGGER, "WARNING") as logged:
                self.assertIsNone(connector._scan_index(table, append))
        self.assertIn("pages by its key without following its changes", logged.output[0])

    def test_an_unproven_index_scan_end_is_taken_as_read_at_the_follow_limit(self):
        # A server whose checkpoints are further apart than the limit shows no more: the
        # idle poll is taken, as before, and not failed for a restart that would wait again.
        source = _IndexScanSource(random_module.Random(4), transactions=0, quiet=True)
        with (
            mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 10**6),
            mock.patch.object(informix_module, "_INDEX_SCAN_FOLLOW_SECONDS", 0),
        ):
            boundary, _staged, scan, _connector, _table = self._index_scan(source, 5)
        self.assertIsNotNone(boundary)
        self.assertTrue(scan["index_scan"])

    def test_moved_rows_are_read_again_by_index_value_when_a_key_is_not_comparable(self):
        # A primary.keys column of a type the scan does not compare (a DATETIME, say)
        # leaves the index value to find a moved row by. Two moved rows can share one:
        # the value is read once, and each row counts once.
        repaired = 0
        for seed in range(60):
            random = random_module.Random(13000 + seed)
            source = _KeyedIndexScanSource(random, nulls=seed % 2 == 0)
            raw = _table(primary_keys=())
            raw["columns"][0]["nullable"] = source.nulls
            raw["columns"].append({"name": "note", "type_name": "VARCHAR", "length": 20})
            table = dataclasses.replace(
                Table.parse(raw, "demo"), primary_keys=("value",), key_only_from_option=True
            )
            options = {"append.only.ingestion": "true"}
            calls = []
            read = source.rows_by_values

            def counted(identity, columns, keys, value_sets, *args, _read=read, _calls=calls):
                _calls.append((tuple(keys), len(value_sets)))
                return _read(identity, columns, keys, value_sets, *args)

            source.rows_by_values = counted
            pages: dict = {}
            with (
                mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0),
                mock.patch.object(informix_module, "_INDEX_SCAN_KEY_TYPES", frozenset({"INTEGER"})),
            ):
                boundary, _staged, scan, connector, table = self._index_scan(
                    source, random.choice([3, 5]), table=table, options=options, pages=pages
                )
            # Each query is for one index value alone.
            self.assertEqual(set(calls) - {(("id",), 1)}, set(), f"seed {seed}")
            moved = scan["index_scan"]["moved"]
            repaired += bool(moved and moved["page"] is not None)
            served = [
                row
                for index in sorted(pages)
                for row in pages[index]
                if not moved or json.dumps([row["value"]]) not in moved["pages"].get(str(index), ())
            ]
            names = collections.Counter(row["value"] for row in served)
            self.assertEqual(set(names.values()) - {1}, set(), f"seed {seed}")
        self.assertGreater(repaired, 15)

    def test_a_moved_row_lookup_cut_at_its_limit_is_refused(self):
        # Read by index value alone, an index value of more rows than the limit was cut,
        # and a row whose other copy sat past it passed for found where it was.
        source = _KeyedIndexScanSource(random_module.Random(9003), transactions=60)
        raw = _table(primary_keys=())
        raw["columns"].append({"name": "note", "type_name": "VARCHAR", "length": 20})
        table = dataclasses.replace(
            Table.parse(raw, "demo"), primary_keys=("value",), key_only_from_option=True
        )
        read = source.rows_by_values

        def padded(*args):
            rows = read(*args)
            return rows + [dict(rows[0]) for _ in range(51)] if rows else rows

        source.rows_by_values = padded
        with (
            mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0),
            mock.patch.object(informix_module, "_INDEX_SCAN_KEY_ROWS", 50),
            self.assertRaisesRegex(InformixError, "more than 50 rows under one index value"),
        ):
            self._index_scan(source, 3, table=table, options={"append.only.ingestion": "true"})

    def test_long_moved_rows_are_looked_up_a_few_to_a_query(self):
        # A lookup's values are sent as text within the statement, which Informix bounds.
        # Rows with long key values go fewer to a query, and one too long to send at all
        # is found by its index value alone.
        source = _KeyedIndexScanSource(random_module.Random(9003), transactions=60)
        raw = _table(primary_keys=())
        raw["columns"].append({"name": "note", "type_name": "VARCHAR", "length": 20})
        table = dataclasses.replace(
            Table.parse(raw, "demo"), primary_keys=("value",), key_only_from_option=True
        )
        calls = []
        read = source.rows_by_values

        def counted(identity, columns, keys, value_sets, *args):
            calls.append((tuple(keys), len(value_sets)))
            return read(identity, columns, keys, value_sets, *args)

        source.rows_by_values = counted
        with (
            mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0),
            mock.patch.object(informix_module, "_INDEX_SCAN_LOOKUP_CHARS", 230),
        ):
            self._index_scan(source, 3, table=table, options={"append.only.ingestion": "true"})
        # Each row is a SELECT of its own in the statement: about 75 characters of column
        # list and table name and 30 of values. Two to a query at most.
        self.assertTrue(calls)
        self.assertEqual({keys for keys, _count in calls}, {("id", "value")})
        self.assertLessEqual(max(count for _keys, count in calls), 2)
        calls.clear()
        source = _KeyedIndexScanSource(random_module.Random(9003), transactions=60)
        read = source.rows_by_values
        source.rows_by_values = counted
        with (
            mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0),
            mock.patch.object(informix_module, "_INDEX_SCAN_LOOKUP_CHARS", 5),
        ):
            self._index_scan(source, 3, table=table, options={"append.only.ingestion": "true"})
        self.assertEqual(set(calls), {(("id",), 1)})
        # A budget the column list alone passes, as on a very wide table, but not the
        # values: each row still goes by its key, one to a query.
        calls.clear()
        source = _KeyedIndexScanSource(random_module.Random(9003), transactions=60)
        read = source.rows_by_values
        source.rows_by_values = counted
        with (
            mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0),
            mock.patch.object(informix_module, "_INDEX_SCAN_LOOKUP_CHARS", 60),
        ):
            self._index_scan(source, 3, table=table, options={"append.only.ingestion": "true"})
        self.assertEqual(set(calls), {(("id", "value"), 1)})

    def test_a_bridge_built_directly_reads_its_options_as_the_connector_does(self):
        # Under names in another case, or left empty, a direct caller's options were read
        # as written: "Transport.Factory" passed the refusal, an empty CA file failed TLS.
        base = {"hostname": "h", "user": "u", "password": "p", "server": "s", "database": "d"}
        with self.assertRaisesRegex(ValueError, "'transport.factory' is not accepted"):
            PurePythonInformixBridge({**base, "Transport.Factory": "os:getcwd"})
        bridge = PurePythonInformixBridge({**base, "Encrypt": "true", "ssl.ca.file": ""})
        self.assertEqual(bridge.options.get("encrypt"), "true")
        self.assertNotIn("ssl.ca.file", bridge.options)

    def test_no_connection_option_names_code_to_load(self):
        # bridge.factory and transport.factory imported a module and handed its callable
        # every connection option, passwords included: whoever could set an option could
        # run code on the compute. Both are refused now; a test injects a bridge in code.
        base = {"hostname": "h", "user": "u", "password": "p", "server": "s", "database": "d"}
        with self.assertRaisesRegex(ValueError, "'transport.factory' is not accepted"):
            PurePythonInformixBridge({**base, "transport.factory": "os:getcwd"})
        connector = self.connector(FakeBridge())
        connector.options["bridge.factory"] = "os:getcwd"
        connector._bridge_instance = None
        with self.assertRaisesRegex(ValueError, "'bridge.factory' is not accepted"):
            connector._bridge  # pylint: disable=pointless-statement

    def test_what_a_process_read_of_scans_is_not_shipped_or_kept_across_registrations(self):
        # The moved rows of a manifest can be ten thousand keys, and Spark pickles the
        # data source to every worker under a size limit.
        connector = self.connector(FakeBridge())
        for name in informix_module._SCAN_CACHES:
            connector.__dict__[name] = {"filled": True}
        self.assertFalse(set(informix_module._SCAN_CACHES) & set(connector.__getstate__()))
        connector.set_registration_scope(
            "11111111-2222-3333-4444-555555555555_@_66666666-7777-8888-9999-000000000000"
        )
        self.assertFalse(set(informix_module._SCAN_CACHES) & set(connector.__dict__))

    def test_an_idle_shard_and_an_idle_drain_worker_end(self):
        # Each belongs to one update. A process kept warm over many updates kept a thread
        # for every shard and drain pool it had ever had.
        key = ("namespace", "scope-idle", "upsert", 0)
        shard = informix_module._SharedCdcShard()
        with (
            mock.patch.dict(informix_module._SHARED_CDC_SHARDS, {key: shard}),
            mock.patch.dict(informix_module._SHARED_CDC_THREADS, {key: threading.current_thread()}),
            mock.patch.object(informix_module, "_SHARED_CDC_IDLE_EXIT_SECONDS", 0),
        ):
            informix_module._run_shared_cdc_shard(shard, key)  # returns: nobody reads it
            self.assertNotIn(key, informix_module._SHARED_CDC_SHARDS)
            self.assertNotIn(key, informix_module._SHARED_CDC_THREADS)
        pool = informix_module._SnapshotDrainPool()
        with (
            mock.patch.dict(informix_module._SNAPSHOT_DRAIN_POOLS, {key: pool}),
            mock.patch.dict(informix_module._SNAPSHOT_DRAIN_THREADS, {key: []}),
            mock.patch.object(informix_module, "_SNAPSHOT_DRAIN_IDLE_EXIT_SECONDS", 0),
            mock.patch.object(informix_module, "_SNAPSHOT_DRAIN_IDLE_SECONDS", 0.01),
        ):
            worker = threading.Thread(
                target=informix_module._run_snapshot_drain_worker, args=(pool, key), daemon=True
            )
            informix_module._SNAPSHOT_DRAIN_THREADS[key].append(worker)
            worker.start()
            worker.join(5)
            self.assertFalse(worker.is_alive())
            self.assertNotIn(key, informix_module._SNAPSHOT_DRAIN_POOLS)
            self.assertNotIn(key, informix_module._SNAPSHOT_DRAIN_THREADS)

    def test_an_index_scan_refuses_a_change_whose_index_value_string_null_byte_changed(self):
        # The read placed the change by the value read, not the one Informix sorts: settled
        # as staged, or put under a later page, an insert was dropped, and a delete sent for
        # a row no page held. The pages refuse such a value (see _unaltered); so does this.
        class NulChangeSource(_IndexScanSource):
            def read_changes(self, *args, **kwargs):
                records = super().read_changes(*args, **kwargs)
                for record in records:
                    if record["op"] == "INSERT":
                        record["nul"] = ["id"]
                return records

        source = NulChangeSource(random_module.Random(3), transactions=200)
        with (
            mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0),
            self.assertRaisesRegex(InformixError, "key or index column id, which string.null"),
        ):
            self._index_scan(source, 3)

    def test_the_stream_refuses_a_change_the_scan_may_hold_whose_index_value_was_changed(self):
        # The follower refuses one it reads; one it never read (after an unproven end, or
        # through a shared shard) was placed by the value read, not the one Informix sorts.
        source = _IndexScanSource(random_module.Random(5))
        with mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0):
            boundary, _staged, scan, connector, table = self._index_scan(source, 3)
        transactions = informix_module._transaction_batch(source.history(boundary))[0]
        end = int(scan["index_scan"]["end"])
        changed = next(tx for tx in transactions if tx.commit_lsn <= end and tx.records)
        changed.records[0]["nul"] = ["id"]
        connector._read_snapshot_stage_manifest = lambda *_: scan
        connector._offset_scopes = lambda checkpoint: ("scope", "scope")
        with self.assertRaisesRegex(InformixError, "key or index column id, which"):
            connector._drop_scanned_changes(
                table, {"commit_lsn": str(boundary), "schema_id": "s"}, {}, transactions
            )

    def test_an_index_scan_refuses_too_many_moved_rows_of_a_keyed_table(self):
        source = _KeyedIndexScanSource(random_module.Random(9001), transactions=200)
        raw = _table(primary_keys=())
        raw["columns"].append({"name": "note", "type_name": "VARCHAR", "length": 20})
        table = dataclasses.replace(
            Table.parse(raw, "demo"), primary_keys=("value",), key_only_from_option=True
        )
        with (
            mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0),
            mock.patch.object(informix_module, "_INDEX_SCAN_MOVED_ROWS", 2),
            self.assertRaisesRegex(InformixError, "more than 2 rows changing index value"),
        ):
            self._index_scan(source, 3, table=table, options={"append.only.ingestion": "true"})

    def test_an_index_scan_retries_a_read_whose_connection_dropped_in_place(self):
        # A connection reset during the scan's page read or change poll: the transport is
        # reset and the same read issued again, as for the other snapshot reads, rather
        # than failing the drain and following the log from the snapshot LSN once more.
        bridge = _KeylessIndexBridge()
        bridge.rows = [{"id": number, "value": "v"} for number in range(1, 6)]
        options = {"snapshot.mode": "initial", "keyless.snapshot.page.size": "2"}
        bridge.reset_calls = 0
        bridge.reset_transport = lambda: setattr(bridge, "reset_calls", bridge.reset_calls + 1)
        dropped = []

        def dropping(read):
            def call(*args, **kwargs):
                if read.__name__ not in dropped:
                    dropped.append(read.__name__)
                    raise informix_module.SqliProtocolError("truncated SQLI stream")
                return read(*args, **kwargs)

            return call

        bridge.snapshot_chunk = dropping(bridge.snapshot_chunk)
        bridge.read_changes = dropping(bridge.read_changes)
        connector = self.connector(bridge)

        with (
            mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0),
            mock.patch.object(informix_module, "_SNAPSHOT_RECONNECT_BASE_SECONDS", 0),
        ):
            ids, _ = self._snapshot_ids(connector, options)

        self.assertEqual(ids, [1, 2, 3, 4, 5])
        self.assertEqual(sorted(dropped), ["read_changes", "snapshot_chunk"])
        self.assertEqual(bridge.reset_calls, 2)

    def test_the_stream_drops_scanned_changes_in_later_updates_too(self):
        # End to end through read_table. The snapshot's manifest says which changes the
        # scan already holds, and it is stored under the scope of the update that took the
        # snapshot. A later update stamps its own scope on the offsets it writes, so until
        # the stream is past the scan's end its offsets also name the snapshot's update:
        # without that, the second batch of a later update finds no manifest and replays
        # changes the snapshot holds.
        def insert(tx, lsn, key, seconds=0):
            # Committed that many seconds after the snapshot, by the source's clock.
            return [
                {"op": "BEGIN", "tx_id": tx, "lsn": lsn},
                {"op": "INSERT", "tx_id": tx, "lsn": lsn + 1, "row": {"id": key, "value": "x"}},
                {
                    "op": "COMMIT",
                    "tx_id": tx,
                    "lsn": lsn + 2,
                    "timestamp": 1_700_000_000 + seconds,
                },
            ]

        bridge = _KeylessIndexBridge()
        # Row 2 was inserted just after the snapshot LSN and before the page was read: the
        # snapshot holds it, and the stream is handed it again.
        bridge.changes = insert(1, 91, 2)
        options = {"snapshot.mode": "initial"}
        first = self.connector(bridge, registration_scope="update-a")
        # The log never leaves its page here, so the scan's wait for proof would run out.
        with mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0):
            rows, offset = first.read_table("app.orders", {}, options)
        self.assertEqual([(row["id"], row["_informix_op"]) for row in rows], [(1, "r"), (2, "r")])
        while offset.get("phase") != "stream":
            more, offset = first.read_table("app.orders", offset, options)
            self.assertEqual(list(more), [])
        rows, offset = first.read_table("app.orders", offset, options)
        self.assertEqual(list(rows), [])
        scope = offset["scan_scope"]
        self.assertEqual(offset["commit_lsn"], "93")

        # A later update. Its first batch: another change the page holds.
        later = self.connector(bridge, registration_scope="update-b")
        bridge.changes += insert(2, 94, 4)
        rows, offset = later.read_table("app.orders", offset, options)
        self.assertEqual(list(rows), [])
        self.assertNotEqual(offset["pipeline_scope"], scope)
        self.assertEqual(offset["scan_scope"], scope)
        # Its second batch: one more the page holds, and one from after the scan. The log
        # is still on the page the scan ended on, so that one is inside the read's window
        # by position; the source's clock says it committed after the scan.
        bridge.now = 300
        bridge.changes += insert(3, 97, 5) + insert(4, 201, 3, seconds=60)
        rows, offset = later.read_table("app.orders", offset, options)
        self.assertEqual([(row["id"], row["_informix_op"]) for row in rows], [(3, "c")])
        self.assertEqual(offset["scan_scope"], scope)
        # One that committed while the page was read, by the clock, and that the scan never
        # settled, may be in the page or not: the stream stops for a full refresh.
        bridge.changes += insert(5, 301, 6)
        with self.assertRaisesRegex(InformixError, "run a full refresh"):
            later.read_table("app.orders", offset, options)
        # Past the scan's end the offset is an ordinary one again.
        bridge.changes = bridge.changes[:-3]
        bridge.now = 9000
        bridge.changes += insert(6, 5000, 7, seconds=120)
        rows, offset = later.read_table("app.orders", offset, options)
        self.assertEqual([(row["id"], row["_informix_op"]) for row in rows], [(7, "c")])
        self.assertNotIn("scan_scope", offset)
        self.assertNotIn("scan_schema", offset)

    def test_a_transaction_left_open_does_not_hold_an_index_scan_up(self):
        # A transaction that has changed the table and stays open through the scan. The scan
        # reads committed rows only, so its changes are in no page, and it commits after the
        # scan: the stream's. Waiting for it would fail the snapshot of any table a long
        # transaction is running on.
        source = _IndexScanSource(random_module.Random(9), transactions=0)
        source.random.random = lambda: 0.99  # it does not commit while the scan runs
        sample = source.boundary_lsn

        def boundary_lsn():
            # It begins right after the snapshot LSN is taken.
            lsn = sample()
            if source.tx_id == 0:
                source.tx_id = 1
                source._write("BEGIN")
                source._write("INSERT", row={"id": 3, "value": "open"})
                source.pending.append((1, [{"id": 3, "value": "open"}]))
            return lsn

        source.boundary_lsn = boundary_lsn
        with (
            mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0),
            mock.patch.object(informix_module, "_INDEX_SCAN_FOLLOW_SECONDS", 2),
        ):
            boundary, staged, scan, connector, table = self._index_scan(source, 5)
        self.assertNotIn("open", [row["value"] for row in staged])
        transactions = informix_module._transaction_batch(source.history(boundary))[0]
        connector._read_snapshot_stage_manifest = lambda *_: scan
        connector._offset_scopes = lambda checkpoint: ("scope", "scope")
        kept = connector._drop_scanned_changes(
            table, {"commit_lsn": str(boundary), "schema_id": "s"}, {}, transactions
        )
        self.assertEqual([len(tx.records) for tx in kept], [1])

    def test_an_idle_follower_behind_an_open_transaction_is_caught_up(self):
        # A transaction left open over many changes already read: every poll starts at it
        # again, reads them all again, and goes idle with nothing new. That is a follower
        # that has caught up, however much it read again, and the scan's wait for proof
        # polls it several times.
        source = _IndexScanSource(random_module.Random(6), transactions=0)
        real, polls = source.read_changes, []
        again = [
            {"op": "BEGIN", "tx_id": 1, "lsn": 5000},
            {"op": "INSERT", "tx_id": 1, "lsn": 5001, "row": {"id": 1, "value": "open"}},
        ]

        def read_changes(captures, start, timeout, max_records, budget=None, **_):
            polls.append(start)
            return again + [{"op": "TIMEOUT", "lsn": start}]

        source.read_changes = read_changes
        with (
            mock.patch.object(informix_module, "_INDEX_SCAN_POLL_RECORDS", 2),
            mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0.05),
        ):
            boundary, staged, _scan, _connector, _table = self._index_scan(source, 50)
        self.assertEqual(len(staged), len(source.rows))
        self.assertGreaterEqual(len(polls), 2)

    def test_the_stream_fails_on_a_change_a_stalled_cdc_kept_from_the_scan(self):
        # A server whose CDC has stalled answers every poll as an idle one, and a quiet
        # table's session proves nothing until the next checkpoint. So the scan waits for
        # proof only so long, then takes the idle poll. A change that committed while its
        # key's page was read, and that the scan never got, may be in the page or not: the
        # stream fails on it, for a full refresh, instead of guessing.
        failed = 0
        for seed in range(12):
            source = _IndexScanSource(random_module.Random(seed))
            real = source.read_changes
            source.read_changes = lambda captures, start, timeout, max_records, budget=None, **_: [
                {"op": "TIMEOUT", "lsn": start}
            ]
            with mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0):
                boundary, staged, scan, connector, table = self._index_scan(source, 5)
            self.assertEqual(scan["index_scan"]["suppress"], [])
            transactions = informix_module._transaction_batch(source.history(boundary))[0]
            connector._read_snapshot_stage_manifest = lambda *_, scan=scan: scan
            connector._offset_scopes = lambda checkpoint: ("scope", "scope")
            try:
                connector._drop_scanned_changes(
                    table, {"commit_lsn": str(boundary), "schema_id": "s"}, {}, transactions
                )
            except InformixError as error:
                self.assertIn("run a full refresh", str(error))
                failed += 1
        self.assertGreater(failed, 0)

    def test_an_index_scan_refuses_an_index_value_with_too_many_rows(self):
        source = _IndexScanSource(random_module.Random(3), transactions=0)
        source.rows = [{"id": 7, "value": "a"} for _ in range(9)]
        with (
            mock.patch.object(informix_module, "_INDEX_SCAN_KEY_ROWS", 8),
            self.assertRaisesRegex(InformixError, "more than 8 rows under one index value"),
        ):
            self._index_scan(source, 3)

    def test_an_index_scan_gives_way_on_too_many_rows_with_a_null_index_value(self):
        source = _IndexScanSource(random_module.Random(3), transactions=0, nulls=True)
        source.rows = [{"id": None, "value": "a"} for _ in range(9)] + [{"id": 1, "value": "b"}]
        # They are read together, so there is a limit to them. An index the connector chose
        # is then given up, before anything is staged, for the read without index order.
        with (
            mock.patch.object(informix_module, "_INDEX_SCAN_KEY_ROWS", 8),
            self.assertLogs(informix_modules.LOGGER, "WARNING") as logs,
        ):
            boundary, staged, scan, _connector, _table_ = self._index_scan(source, 3)
        self.assertEqual((boundary, staged, scan), (None, [], {}))
        self.assertIn("because it has more than 8 rows with a NULL index value", logs.output[0])
        # Columns the option names fail instead.
        with (
            mock.patch.object(informix_module, "_INDEX_SCAN_KEY_ROWS", 8),
            self.assertRaisesRegex(InformixError, "more than 8 rows with a NULL index value"),
        ):
            self._index_scan(source, 3, options={"snapshot.scan": "keyset(id)"})
        # Within the limit they are staged as a page of their own, ahead of the rest.
        source.rows.pop(0)
        with mock.patch.object(informix_module, "_INDEX_SCAN_KEY_ROWS", 8):
            _boundary, staged, scan, _connector, _table_ = self._index_scan(source, 3)
        self.assertEqual([row["id"] for row in staged], [None] * 8 + [1])
        self.assertEqual(scan["index_scan"]["pages"][0][0], [])

    def test_an_index_scan_holds_its_null_key_page_to_snapshot_max_rows(self):
        # The NULL-key rows are read together, as a page of their own: over
        # snapshot.max.rows, the scan fails before staging them, as for any other page.
        source = _IndexScanSource(random_module.Random(3), transactions=0, nulls=True)
        source.rows = [{"id": None, "value": "a"} for _ in range(5)] + [{"id": 1, "value": "b"}]
        raw = _table(primary_keys=())
        raw["columns"][0]["nullable"] = True
        table = Table.parse(raw, "demo")
        connector = self.connector(source, registration_scope="test-pipeline")
        staged = []
        with self.assertRaisesRegex(InformixError, "exceeds snapshot.max.rows=3"):
            connector._index_scan_snapshot(
                table,
                {},
                connector._scan_index(table, {}),
                3,
                3,
                lambda lsn, index, rows: staged.append(index),
                lambda lsn, index: iter(()),
                {},
            )
        self.assertEqual(staged, [])

    def test_a_snapshot_reads_without_index_order_once_its_index_scan_gives_way(self):
        bridge = _KeylessIndexBridge()
        bridge.tables[0]["columns"][0]["nullable"] = True
        bridge.rows = [{"id": None, "value": "a"} for _ in range(3)] + [{"id": 1, "value": "b"}]
        connector = self.connector(bridge)
        with (
            mock.patch.object(informix_module, "_INDEX_SCAN_KEY_ROWS", 2),
            self.assertLogs(informix_modules.LOGGER, "WARNING") as logs,
        ):
            rows, offset = connector.read_table("app.orders", {}, {"snapshot.mode": "initial"})
            rows = list(rows)
        self.assertTrue(
            any("more than 2 rows with a NULL index value" in line for line in logs.output)
        )
        self.assertEqual(
            [(row["id"], row["_informix_op"]) for row in rows], [(None, "r")] * 3 + [(1, "r")]
        )
        # The stream then drops nothing: no scan recorded what the snapshot holds.
        options = {"snapshot.mode": "initial"}
        while offset.get("phase") != "stream":
            more, offset = connector.read_table("app.orders", offset, options)
            self.assertEqual(list(more), [])
        after = int(offset["commit_lsn"])
        bridge.now = after + 100
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 1, "lsn": after + 1},
            {"op": "INSERT", "tx_id": 1, "lsn": after + 2, "row": {"id": None, "value": "x"}},
            {"op": "COMMIT", "tx_id": 1, "lsn": after + 3, "timestamp": 1_700_000_000},
        ]
        rows, offset = connector.read_table("app.orders", offset, options)
        self.assertEqual([(row["id"], row["_informix_op"]) for row in rows], [(None, "c")])
        self.assertNotIn("scan_scope", offset)

    def test_an_index_scan_fails_when_a_key_never_stops_changing(self):
        source = _IndexScanSource(random_module.Random(2), transactions=10**9, hot_key=3)
        with (
            mock.patch.object(informix_module, "_INDEX_SCAN_SETTLE_ATTEMPTS", 3),
            self.assertRaisesRegex(InformixError, "could not settle 1 key"),
        ):
            self._index_scan(source, 5)

    def test_an_index_scans_follower_names_where_its_polls_may_stop(self):
        bridge = _KeylessIndexBridge()
        polls: list = []
        read = bridge.read_changes

        def read_changes(tables, start_lsn, timeout_seconds, max_records, **limits):
            polls.append(limits)
            return read(tables, start_lsn, timeout_seconds, max_records)

        bridge.read_changes = read_changes
        table = Table.parse(_table(primary_keys=()), "demo")
        # Every poll that returns tells the drain's liveness check so, even one that brought
        # nothing: the follower's own limit, with its own error, bounds the wait.
        progress: list = []
        connector = self.connector(bridge)
        connector._drain_progress = lambda: progress.append(len(polls))
        with (
            mock.patch.object(self, "connector", lambda *args, **kwargs: connector),
            mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0),
        ):
            self._index_scan(bridge, 50, table=table)
        self.assertTrue(polls)
        self.assertEqual(progress, list(range(1, len(polls) + 1)))
        for limits in polls:
            # The position it is reading up to, and a time after which to look up.
            self.assertEqual(limits["budget"], informix_module._INDEX_SCAN_POLL_RECORDS)
            self.assertGreaterEqual(limits["until"], bridge.now)
            self.assertEqual(limits["seconds"], informix_module._INDEX_SCAN_POLL_SECONDS)

    def test_production_bridge_requires_server_name_with_connection_options(self):
        options = {
            "hostname": "db.example",
            "database": "demo",
            "user": "alice",
            "password": "secret",
        }
        with self.assertRaisesRegex(ValueError, "server"):
            PurePythonInformixBridge(options)

    def test_max_primary_key_honors_snapshot_timeout_option(self):
        bridge = self._stepwise_bridge(
            [[{"id": 7}]], options={"snapshot.read.timeout.seconds": "900"}
        )

        bridge.max_primary_key("demo.app.orders", ["id"])

        self.assertEqual(bridge.transport.timeouts, [900.0, 30.0])

    def test_the_connector_leaves_the_callers_options_as_they_were(self):
        given = {
            "database": "demo",
            "snapshot.staging.location": self._shared_state.name,
            "lakebase.password": "test-state-password",
            "port": "",
        }
        InformixLakeflowConnect(given)
        self.assertEqual(given["port"], "")
        # A read-only mapping too: its empty values were left in, the deletes failing.
        connector = InformixLakeflowConnect(types.MappingProxyType(dict(given)))
        self.assertNotIn("port", connector.options)
        for option, value in (("encrypt", "maybe"), ("redirect.enabled", "sometimes")):
            with self.assertRaisesRegex(ValueError, option):
                InformixLakeflowConnect({**given, option: value})
        with self.assertRaisesRegex(InformixError, "kerberos"):
            InformixLakeflowConnect({**given, "authentication.mode": "kerberos"})
        with self.assertRaisesRegex(ValueError, "capacity.retry.max.retries"):
            InformixLakeflowConnect({**given, "capacity.retry.max.retries": "0"})

    def test_options_that_do_not_parse_are_named(self):
        for option, value, message in (
            ("connection.startup.jitter.seconds", "inf", "must be a number >= 0"),
            ("connection.startup.jitter.seconds", "nan", "must be a number >= 0"),
            ("port", "nine", "'port' must be a whole number"),
            (
                "authentication.login.timeout",
                "soon",
                "'authentication.login.timeout' must be a number",
            ),
            ("daemon.connection.reservation", "x", "'daemon.connection.reservation' must be"),
            ("state.gc.interval.hours", "48", "must be shorter than 'state.gc.retention.days'"),
        ):
            extra = {"state.gc.retention.days": "2"} if option.startswith("state.gc") else {}
            with (
                self.subTest(option=option, value=value),
                self.assertRaisesRegex(ValueError, message),
            ):
                self.connector(FakeBridge(), **{option: value, **extra})

    def test_options_read_only_deep_inside_a_read_are_checked_as_the_connector_starts(self):
        # Each was read only as a bridge or the Lakebase state was first made, or a table's
        # state touched: the mistake failed a running flow. A name in mixed case, as a
        # caller constructing the connector directly may write it, is the same option.
        for options, message in (
            ({"lakebase.provision.timeout.seconds": "soon"}, "must be a number"),
            ({"lakebase.provision.timeout.seconds": "0"}, "must be > 0"),
            ({"lakebase.project.id": "Not_An_Id"}, "lakebase.project.id must be"),
            # Lakebase's rule: a letter first and a letter or digit last.
            ({"lakebase.project.id": "my-project-"}, "ending with a letter or digit"),
            ({"lakebase.project.id": "7-projects"}, "starting with a letter"),
            ({"padVarchar": "maybe"}, "padVarchar"),
            ({"redirect.allowlist": "host-without-port"}, "host:numeric-port"),
            ({"bridge.factory": "module:make"}, "cannot name code to load"),
            ({"authentication.provider.factory": "module:make"}, "cannot name code to load"),
            ({"Transport.Factory": "module:make"}, "'transport.factory' is not accepted"),
            ({"state.gc.drop.unused.projects": "maybe"}, "must be true or false"),
            ({"State.GC.Drop.Unused.Projects": "True"}, "no longer deletes Lakebase projects"),
        ):
            with self.subTest(options=options), self.assertRaisesRegex(Exception, message):
                self.connector(FakeBridge(), **options)
        connector = self.connector(FakeBridge(), **{"State.GC.Drop.Unused.Projects": "False"})
        self.assertEqual(connector.options.get("state.gc.drop.unused.projects"), "False")

    def test_initial_lsn_validation_reraises_an_exhausted_primary_timeout(self):
        # If the primary calls keep timing out past the retry budget, validate_initial_lsn
        # stops retrying and re-raises so a genuinely-unreachable source fails honestly.
        class AlwaysTimeoutTransport:
            def __init__(self):
                self.socket_timeout = 30.0
                self.activate_attempts = 0

            def set_socket_timeout(self, timeout):
                self.socket_timeout = timeout

            def execute(self, sql, parameters=()):
                if "sysenv" in sql:
                    return [{"env_value": "demo_server"}]
                if "cdc_opensess" in sql:
                    return [{"session_id": 7}]
                if "cdc_activatesess" in sql:
                    self.activate_attempts += 1
                    raise TimeoutError("The read operation timed out")
                return [{"status": 0}]

        transport = AlwaysTimeoutTransport()
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.transport = transport
        bridge.options = {}
        bridge.reset_transport = lambda: None

        with (
            mock.patch.object(informix_module.time, "sleep", lambda *_: None),
            self.assertRaises(TimeoutError),
        ):
            bridge.validate_initial_lsn({"identity": "demo:app.orders", "columns": ["id"]}, 80)

        # One initial attempt plus the full retry budget, then it gives up.
        self.assertEqual(
            transport.activate_attempts, informix_module._VALIDATE_LSN_RETRY_MAX_RETRIES + 1
        )

    def test_batch_size_defaults(self):
        self.assertEqual(_DEFAULT_SNAPSHOT_PAGE_SIZE, 20000)
        self.assertEqual(informix_module._DEFAULT_KEYLESS_SNAPSHOT_PAGE_SIZE, 50000)
        self.assertEqual(informix_module._DEFAULT_SNAPSHOT_READ_TIMEOUT_SECONDS, 300)
        self.assertEqual(informix_module._DEFAULT_CDC_READ_TIMEOUT_SECONDS, 60)
        self.assertEqual(_DEFAULT_MAX_RECORDS_PER_BATCH, 10000)
        self.assertEqual(informix_module._DEFAULT_CONNECTION_WAIT_TIMEOUT_SECONDS, 600)

    def test_per_table_numeric_options_use_the_same_bounds(self):
        connector = self.connector()
        cases = (
            ("snapshot.page.size", "0", {}),
            ("cdc.timeout", "0", _stream_offset()),
            ("cdc.max.records", "257", _stream_offset()),
            ("max.records.per.batch", "0", _stream_offset()),
        )
        for name, value, offset in cases:
            with self.subTest(name=name), self.assertRaises(ValueError):
                connector.read_table("app.orders", offset, {name: value})

    def test_sql_identifier_delimits_only_when_needed(self):
        # Valid undelimited names (incl. accented under en_US.819) stay bare;
        # names with admitted-but-not-undelimited characters (e.g. "+") are
        # wrapped in double quotes, doubling any embedded quote.
        self.assertEqual(informix_module._sql_identifier("orders"), "orders")
        self.assertEqual(informix_module._sql_identifier("café"), "café")
        self.assertEqual(informix_module._sql_identifier("HCF+gbc"), '"HCF+gbc"')
        self.assertEqual(informix_module._sql_identifier('a"b'), '"a""b"')

    def test_identity_join_split_round_trips_special_characters(self):
        # A dotted "first.last" owner must survive the join/split round trip so
        # its "." is not mistaken for a component separator.
        for components in (
            ["demo", "app", "orders"],
            ["demo", "jacqueline.clarke", "orders"],
            ["demo", "a+b", "c.d"],
            ['weird"owner', "t"],
        ):
            joined = informix_module._join_identity(*components)
            self.assertEqual(informix_module._split_identity(joined), components)
        # Normal identifiers are unchanged (no gratuitous quoting).
        self.assertEqual(informix_module._join_identity("demo", "app", "orders"), "demo.app.orders")

    def test_column_defaults_reports_only_non_null_defaults(self):
        # DEFAULT NULL (type N) leaves existing rows NULL, exactly like no default.
        class CatalogTransport:
            def __init__(self):
                self.calls = []

            def execute(self, sql, parameters=(), max_result_bytes=None):
                del max_result_bytes
                self.calls.append((sql, parameters))
                return [
                    {"colname": "added", "type": "L"},
                    {"colname": "nulled", "type": "N"},
                    {"colname": "unasked", "type": "C"},
                ]

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"database": "demo"}
        bridge.config = {"database": "demo"}
        bridge.transport = CatalogTransport()

        found = bridge.column_defaults("demo.app.orders", ["added", "nulled"])

        self.assertEqual(found, ["added"])
        sql, parameters = bridge.transport.calls[-1]
        self.assertIn("JOIN sysdefaults d ON d.tabid = c.tabid AND d.colno = c.colno", sql)
        self.assertEqual(parameters, ("app", "orders"))

    def test_acquisition_budget_grows_with_backlog_rank(self):
        # A flow further behind presses harder for the same pressure, which is
        # what skews scarce slots toward the readers with the most to catch up.
        connector = self.connector()
        base = dict(_stream_offset())
        base["capacity_pressure"] = 2
        behind = dict(base)
        behind["backlog_rank"] = informix_module._CONNECTION_BACKLOG_RANK_LEVELS - 1
        # Budgets are jittered, so compare the ceilings the jitter draws from.
        with mock.patch.object(informix_module.random, "uniform", lambda low, high: high):
            self.assertGreater(
                connector._capacity_attempt_budget(behind),
                connector._capacity_attempt_budget(base),
            )

    def test_a_blocking_reader_still_publishes_its_backlog_rank(self):
        # Regression, measured in production: ranks appeared ONLY on steady-state
        # CDC offsets and streaks ONLY on blocking bulk-copy offsets, so the two
        # never met and the readers with the most outstanding work were never
        # prioritised. A blocking reader has no attempt budget by design, so the
        # rank must not be gated on one -- and its rank must be derived from the
        # streak, since only the capacity-miss path ever writes backlog_rank.
        connector = self.connector()
        # A mid-incremental-copy checkpoint: blocking (no budget), streak present,
        # backlog_rank absent -- exactly the production shape.
        start = dict(_stream_offset())
        start["incremental"] = {"done": False}
        start["backlog_streak"] = informix_module._CONNECTION_BACKLOG_TRUNCATION_LEVELS
        self.assertIsNone(
            connector._capacity_attempt_budget(start),
            "expected a blocking reader (no per-attempt budget)",
        )

        with connector._capacity_attempt(start):
            published = getattr(connector._call_state(), "attempt_rank", 0) or None
            self.assertIsNotNone(
                published, "a blocking reader published no rank, so it cannot be prioritised"
            )
            self.assertEqual(
                int(published),
                informix_module._CONNECTION_BACKLOG_RANK_LEVELS - 1,
                "a saturated streak must publish the top rank",
            )
        # Restored afterwards so it cannot leak into an unrelated later read.
        self.assertEqual(getattr(connector._call_state(), "attempt_rank", 0), 0)

    def test_a_proven_backlog_outranks_a_merely_stale_reader(self):
        # The discrimination this exists to provide, measured in production: every
        # waiter ranked identically off the global hint because all their checkpoints
        # were recent. A flow that truncates every read must rank above one that is
        # only stale, even when the stale reader's hint-derived estimate is larger.
        levels = informix_module._CONNECTION_BACKLOG_TRUNCATION_LEVELS
        stale_only = informix_module._backlog_rank(1 << 20, 0)
        proven = informix_module._backlog_rank(0, levels)
        self.assertGreater(
            proven,
            stale_only,
            "a reader with proven outstanding work must outrank a merely stale one",
        )
        self.assertEqual(proven, informix_module._CONNECTION_BACKLOG_RANK_LEVELS - 1)
        # The bands must not overlap: ANY truncating flow outranks EVERY
        # non-truncating one, whatever the hint estimate says. A maximum-based
        # combination could not guarantee this, which is why the space is banded.
        worst_estimate = max(
            informix_module._backlog_rank(1 << shift, 0) for shift in range(0, 64, 4)
        )
        self.assertGreater(informix_module._backlog_rank(0, 1), worst_estimate)

    def test_continuous_capacity_retries_are_bounded_and_then_fail(self):
        bridge = FakeBridge()
        bridge.get_table = mock.Mock(
            side_effect=ConnectionCapacityUnavailable("capacity exhausted")
        )
        connector = self.connector(bridge)
        exhausted = dict(_stream_offset())
        exhausted["capacity_retry_count"] = informix_module._CAPACITY_RETRY_MAX_RETRIES

        with (
            mock.patch.object(informix_module.time, "sleep"),
            self.assertRaisesRegex(ConnectionCapacityUnavailable, "continuous retry limit"),
        ):
            connector.read_table("app.orders", exhausted, {})

    def test_capacity_retry_max_retries_defaults_to_the_module_constant(self):
        self.assertEqual(
            self.connector()._capacity_retry_max_retries(),
            informix_module._CAPACITY_RETRY_MAX_RETRIES,
        )

    def test_default_capacity_retry_delay_is_jittered_across_its_whole_range(self):
        # The post-yield wait is what spaces a starved reader's next attempt, so at
        # the default it must spread across seconds rather than clustering at the
        # floor: dozens of readers returning in lockstep would re-storm the
        # endpoint together on the next round.
        connector = self.connector()
        slept: list[float] = []
        with mock.patch.object(informix_module.time, "sleep", side_effect=slept.append):
            for _ in range(200):
                connector._capacity_retry_offset(_stream_offset())
        floor = informix_module._CAPACITY_RETRY_MIN_DELAY_SECONDS
        ceiling = informix_module._DEFAULT_CAPACITY_RETRY_MAX_DELAY_SECONDS
        self.assertGreaterEqual(min(slept), floor)
        self.assertLessEqual(max(slept), ceiling)
        # Spread wide rather than bunched near the floor, which is what decorrelates
        # equally-aged readers instead of releasing them together.
        self.assertGreater(max(slept), ceiling * 0.6)

    def test_the_post_yield_wait_never_draws_below_its_floor(self):
        """The floor bounds the burst tail: a near-zero draw re-sweeps immediately.

        Briefly 0.5 so a reader repeatedly drawing low could not hammer the Volume
        in tight succession, which is the write-frequency pattern its FUSE daemon
        fails under. Back to 0.1 now that slots are Postgres rows: the floor still
        bounds the tail, but need not also throttle it.
        """

        connector = self.connector()
        slept: list[float] = []
        with mock.patch.object(informix_module.time, "sleep", side_effect=slept.append):
            for _ in range(300):
                connector._capacity_retry_offset(_stream_offset())

        self.assertEqual(informix_module._CAPACITY_RETRY_MIN_DELAY_SECONDS, 0.1)
        self.assertGreaterEqual(min(slept), 0.1)

    def test_a_spilled_run_is_deleted_once_both_channels_commit_past_it(self):
        # A channel marks a run in Lakebase once Spark has committed past its transaction,
        # never on a replay; the second channel to do so deletes the pages, and a poll that
        # reads the transaction again writes none.
        bridge = FakeBridge()
        connector = self.connector(bridge, registration_scope="spill-cleanup")
        table = connector._table("app.orders", {})
        changes = [
            {"op": op, "tx_id": 7, "lsn": lsn, "table": table.identity, "row": {"id": key}}
            for op, lsn, key in (("INSERT", 102, 10), ("INSERT", 103, 11), ("DELETE", 104, 10))
        ]
        _, checkpoint = connector.read_table("app.orders", {}, {})
        part, run, key = self._spilled_run(connector, table, changes)
        self.assertEqual(sorted(os.listdir(run)), ["page-00000000", "page-00000001"])
        self.assertEqual(self._spill_record(connector, key)["done"], {})
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 101},
            part,
            {"op": "COMMIT", "tx_id": 7, "lsn": 110},
        ]

        def finish(deletes):
            reader = connector.read_table_deletes if deletes else connector.read_table
            rows, end = reader("app.orders", checkpoint, {})
            self.assertTrue(list(rows))
            replay = {informix_module._REPLAY_STOP_LSN_OPTION: end["commit_lsn"]}
            reader("app.orders", end, replay)
            before = self._spill_record(connector, key)["done"]
            reader("app.orders", end, {})
            self._flush_snapshot_cleanup(connector)
            return before, self._spill_record(connector, key)

        before, record = finish(deletes=False)
        self.assertEqual((before, record["done"]), ({}, {"upsert": True}))
        self.assertEqual(record["required"], ["upsert", "delete"])
        self.assertTrue(os.path.isdir(run))
        before, record = finish(deletes=True)
        self.assertEqual(before, {"upsert": True})
        self.assertEqual(record["done"], {"upsert": True, "delete": True})
        self.assertFalse(os.path.exists(run))
        # A poll reading the transaction again names the same run and writes nothing.
        again, _, _ = self._spilled_run(connector, table, changes)
        self.assertEqual(again, part)
        self.assertFalse(os.path.exists(run))
        # Read again with its values left undecoded (decode_frame's defer_rows), it decodes
        # only the first change, which names the run, and gives the same part.
        columns = {1: (informix_module.ColumnDescriptor("id", "INTEGER"),)}
        kinds = {"INSERT": 40, "DELETE": 41}
        deferred = []
        for change in changes:
            header = struct.pack(">Qii", change["lsn"], 7, 1)
            payload = struct.pack(">i", change["row"]["id"])
            frame = struct.pack(">IIII", 16 + len(header), len(payload), 0, kinds[change["op"]])
            record = informix_module.decode_frame(
                frame + header + payload, columns, defer_rows=True
            )
            deferred.append({**record, "table": table.identity})
        decoded = []

        def decode(record):
            if informix_module.DEFERRED_ROW in record:
                decoded.append(record["lsn"])
            informix_module.decode_deferred(record)

        with mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2):
            writer = connector._cdc_spill([informix_module._capture_descriptor(table)])
            writer.decode = decode
            commits = []
            writer._commit = lambda *args: commits.append(args)
            writer.start(7, 101, deferred)
            (again,) = writer.finish(7, 110)
        self.assertEqual(again, part)
        self.assertEqual(decoded, [102])
        # Its commit is recorded already: nothing is written to Lakebase again.
        self.assertEqual(commits, [])
        self.assertEqual([informix_module.DEFERRED_ROW in r for r in deferred], [False, True, True])
        self.assertFalse(os.path.exists(run))

    def test_a_spilled_run_record_naming_a_path_outside_its_run_deletes_nothing(self):
        # Expired and listed records name the pages to delete by their table, spill scope and
        # run, so a record whose fields lack the shapes the connector writes is skipped.
        connector = self.connector(FakeBridge(), registration_scope="spill-forged")
        table = connector._table("app.orders", {})
        native = table.native_identity
        changes = [
            {"op": "INSERT", "tx_id": 7, "lsn": 102 + i, "table": table.identity, "row": {"id": i}}
            for i in range(2)
        ]
        part, _, _ = self._spilled_run(connector, table, changes)
        scope = part["pipeline_scope"]
        location = self._shared_state.name
        old = time.time() - connector._snapshot_staging_retention_seconds - 10
        run = "a" * 12 + "-1-2-" + "b" * 12

        def victim(*parts):
            page = os.path.join(location, *parts, "page-00000000", "data.json.gz")
            os.makedirs(os.path.dirname(page))
            open(page, "wb").close()
            os.utime(page, (old, old))
            return os.path.dirname(os.path.dirname(page))

        # From runs/, six levels up is the staging location.
        escape = "../" * 6
        other = os.path.join(
            connector._snapshot_stage_namespace_for(
                "demo:other.table", scope, informix_module._CDC_SPILL_SCHEMA
            ),
            "runs",
            run,
        )
        victims = [
            victim("by-run"),
            victim("by-scope", "cdc-spill", "runs", run),
            victim(*os.path.relpath(other, location).split(os.sep)),
        ]
        forged = [
            {"table": native, "spill_scope": scope, "run": escape + "by-run"},
            {"table": native, "spill_scope": "../../../by-scope", "run": run},
            {"table": "demo:other.table", "spill_scope": scope, "run": run},
        ]
        namespace = connector._lakebase_state_namespace()
        for record in forged:
            name = hashlib.sha256(repr(record).encode()).hexdigest()[:12]
            key = connector._spill_run_key(native, scope, name)
            informix_module.merge_spill_run(
                connector._lakebase_connection(),
                namespace,
                key,
                {**record, "begin_lsn": "1", "commit_lsn": "5", "done": {}},
            )
        self._lakebase.database.advance(connector._snapshot_staging_retention_seconds + 1)
        later = self.connector(FakeBridge(), registration_scope="spill-forged")
        later._settle_spilled_runs(table, {"commit_lsn": "50", "begin_lsn": "50"}, {}, False)
        self._flush_snapshot_cleanup(later)
        for path in victims:
            self.assertTrue(os.path.isdir(path), path)
        # A listed run is checked the same way before its pages are deleted.
        listed = victim("listed-1-2-x")
        key = connector._spill_run_key(native, scope, "listed")
        informix_module.merge_spill_run(
            connector._lakebase_connection(),
            namespace,
            key,
            {
                "table": native,
                "spill_scope": scope,
                "run": escape + "listed-1-2-x",
                "begin_lsn": "1",
                "commit_lsn": "5",
                "done": {},
            },
        )
        with mock.patch.object(informix_module, "_CDC_SPILL_LIST_SECONDS", 0, create=True):
            for deletes in (False, True):
                later._settle_spilled_runs(
                    table, {"commit_lsn": "50", "begin_lsn": "50"}, {}, deletes
                )
        self._flush_snapshot_cleanup(later)
        self.assertTrue(os.path.isdir(listed))

    def test_a_spilled_run_of_a_negative_transaction_id_is_listed_and_settled(self):
        # The CDC header decodes the transaction ID as a signed 32-bit value, so a run's name
        # can carry a negative ID. The listing still takes the run, and its pages go once both
        # channels finish it.
        connector = self.connector(FakeBridge(), registration_scope="spill-negative")
        table = connector._table("app.orders", {})
        changes = [
            {"op": "INSERT", "tx_id": -7, "lsn": 102 + i, "table": table.identity, "row": {"id": i}}
            for i in range(3)
        ]
        with mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2):
            writer = connector._cdc_spill([informix_module._capture_descriptor(table)])
            writer.start(-7, 101, changes)
            (part,) = writer.finish(-7, 110)
        self.assertIn("-101--7-", part["run"])
        run = os.path.join(
            connector._snapshot_stage_namespace_for(
                table.native_identity, part["pipeline_scope"], informix_module._CDC_SPILL_SCHEMA
            ),
            "runs",
            part["run"],
        )
        self.assertTrue(os.path.isdir(run))
        later = self.connector(FakeBridge(), registration_scope="spill-negative")
        for deletes in (False, True):
            later._settle_spilled_runs(
                table, {"commit_lsn": "110", "begin_lsn": "110"}, {}, deletes
            )
        self._flush_snapshot_cleanup(later)
        self.assertFalse(os.path.exists(run))

    def test_partitioned_cache_miss_replay_is_bounded_by_the_committed_end(self):
        # Regression: on a driver restart Spark re-plans the uncommitted batch through
        # partitions(start, end) with the cache empty. The recompute ignored ``end``,
        # so a fresh read that stopped short (a direct poll capped by cdc.max.records
        # while the shared daemon was not ready) served a prefix while Spark committed
        # the original ``end`` -- dropping every row in between. The recompute must now
        # carry the replay bound the simple reader's readBetweenOffsets uses.
        connector = self._partitioned_connector()
        start = {"phase": "stream", "commit_lsn": "5"}
        end = {"phase": "stream", "commit_lsn": "9"}
        seen = []

        def read_table(name, start_offset, opts):
            seen.append(dict(opts))
            return iter([{"id": 1}, {"id": 2}, {"id": 3}]), dict(end)

        with mock.patch.object(connector, "_read_upserts", side_effect=read_table):
            connector.latest_offset("app.orders", {}, start)
            connector._partition_embedded_rows.clear()  # fresh driver process
            partitions = connector.get_partitions("app.orders", {}, start, end)

        self.assertEqual(
            partitions,
            [{"kind": "embedded", "rows": [{"id": 1}, {"id": 2}, {"id": 3}], "transformed": True}],
        )
        self.assertNotIn(informix_module._REPLAY_STOP_LSN_OPTION, seen[0])  # normal read
        self.assertEqual(seen[1][informix_module._REPLAY_STOP_LSN_OPTION], "9")  # bounded replay
        self.assertIn(informix_module._REPLAY_CONNECTION_WAIT_BUDGET_OPTION, seen[1])

    def test_a_lagging_reader_refuses_a_defaulted_key_column_before_stepping_toward_it(self):
        # The delete reader is a recorded step behind; the live layout after it adds a column
        # with a default to the whole-row key. It fails there, as the upsert reader does on
        # that step, instead of committing the recorded step first.
        bridge = FakeBridge()
        options = {"primary.keys": "*", "snapshot.mode": "initial"}

        def connector(scope):
            return self.connector(bridge, registration_scope=scope)

        _, checkpoint = connector("update-a").read_table("app.orders", {}, dict(options))
        _, deletes = connector("update-a").read_table_deletes("app.orders", {}, dict(options))
        bridge.tables[0]["columns"].append({"name": "z", "type_name": "INTEGER", "nullable": True})
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        connector("update-b").read_table("app.orders", checkpoint, dict(options))
        bridge.tables[0]["columns"].append({"name": "w", "type_name": "INTEGER", "nullable": True})
        bridge.column_default_names = {"w"}
        bridge.now = 140
        bridge.changes = [{"op": "TIMEOUT", "lsn": 140}]

        with self.assertRaisesRegex(InformixError, "with a default"):
            rows, _ = connector("update-c").read_table_deletes("app.orders", deletes, dict(options))
            list(rows)

    def test_a_snapshot_only_read_is_a_snapshot_and_counts_the_rows_that_land(self):
        # It read bare: at the session's isolation and timeout, and in an ANSI database
        # with its implicit transaction left open. And snapshot.max.rows counted the rows
        # read, before a NUL byte took any out of the row_filter (see _landed_rows).
        bridge = FakeBridge()
        bridge.tables = [_table(cdc=False)]
        options = {"snapshot.max.rows": "1", "row_filter": "value = 'a'"}

        rows, _ = self.connector(bridge).read_table(
            "app.orders", {}, {**options, "snapshot.isolation": "repeatable_read"}
        )

        self.assertEqual([row["id"] for row in rows], [1])
        self.assertEqual(bridge.snapshot_isolations, ["REPEATABLE READ"])
        with self.assertRaisesRegex(InformixError, "exceeds snapshot.max.rows=1"):
            self.connector(bridge).read_table("app.orders", {}, {"snapshot.max.rows": "1"})

    def test_an_initial_snapshot_counts_the_rows_that_land_against_its_limit(self):
        # Counted as read, before the NUL byte filter, rows the row_filter left out (see
        # _landed_rows) made one too many for snapshot.max.rows, unlike a snapshot-only read.
        for rows_filter, fails in (("value = 'a'", False), ("value <> 'z'", True)):
            with self.subTest(row_filter=rows_filter):
                bridge = FakeBridge()
                connector = self.connector(
                    bridge, registration_scope=f"limit-{fails}", **{"snapshot.max.rows": "1"}
                )
                options = {"row_filter": rows_filter}
                if fails:
                    with self.assertRaisesRegex(InformixError, "snapshot.max.rows=1"):
                        list(connector.read_table("app.orders", {}, options)[0])
                    continue
                rows, _ = connector.read_table("app.orders", {}, options)
                self.assertEqual([row["id"] for row in rows], [1])

    def test_a_keyless_table_defaults_to_append_with_a_cursor(self):
        connector, _ = self._keyless_connector()

        metadata = connector.read_table_metadata("app.orders", {})

        self.assertEqual(metadata["ingestion_type"], "append")
        self.assertEqual(metadata["primary_keys"], [])
        self.assertEqual(metadata["cursor_field"], informix_module.CURSOR)

    def test_an_opted_in_keyless_table_reports_append_with_a_cursor(self):
        connector, _ = self._keyless_connector()

        metadata = connector.read_table_metadata("app.orders", dict(self.APPEND))

        self.assertEqual(metadata["ingestion_type"], "append")
        self.assertEqual(metadata["primary_keys"], [])
        # The cursor is what makes the framework stream incrementally instead of
        # re-reading the whole table into an append target every microbatch.
        self.assertEqual(metadata["cursor_field"], informix_module.CURSOR)

    def test_auto_appends_a_keyless_table(self):
        connector, _ = self._keyless_connector(**{"append.only.ingestion": "auto"})

        metadata = connector.read_table_metadata("app.orders", {})

        self.assertEqual(metadata["ingestion_type"], "append")
        self.assertEqual(metadata["cursor_field"], informix_module.CURSOR)

    def test_primary_keys_override_promotes_keyless_to_cdc(self):
        # A declared key turns a physically keyless table into a keyed CDC table,
        # and is reported so the pipeline uses it as the destination merge key too.
        connector, _ = self._keyless_connector()

        metadata = connector.read_table_metadata("app.orders", {"primary.keys": "id"})

        self.assertEqual(metadata["ingestion_type"], "cdc_with_deletes")
        self.assertEqual(metadata["primary_keys"], ["id"])
        self.assertEqual(metadata["cursor_field"], informix_module.CURSOR)

    def test_a_column_added_with_a_default_still_needs_a_full_refresh(self):
        # Existing rows would carry the default at the source but NULL in the target.
        bridge = FakeBridge()
        bridge.tables = [_table(primary_keys=())]
        bridge.column_default_names = {"added"}

        with self.assertRaisesRegex(InformixError, "with a default.*run a full refresh"):
            self._read_after_adding_a_column(dict(self.WILDCARD), restart=True, bridge=bridge)

    def test_an_excepted_column_added_with_a_default_needs_no_full_refresh(self):
        # Only a column joining the key needs existing rows to hold NULL in it.
        rows, _, _ = self._read_after_adding_a_column(
            dict(self.EXCEPT),
            restart=True,
            bridge=self._with_a_defaulted_added_column(),
            then={"primary.keys": "* except(value, added)"},
        )
        self.assertEqual(rows, [])

    def test_a_column_joining_a_wildcard_except_key_with_a_default_needs_a_full_refresh(self):
        with self.assertRaisesRegex(InformixError, "with a default.*full refresh"):
            self._read_after_adding_a_column(
                dict(self.EXCEPT), restart=True, bridge=self._with_a_defaulted_added_column()
            )

    def test_append_snapshot_backfill_fails_loudly_above_its_bound(self):
        connector, _ = self._keyless_connector()
        options = dict(
            self.APPEND,
            **{"snapshot.mode": "initial", "snapshot.max.rows": "1"},
        )

        with self.assertRaisesRegex(InformixError, "exceeds snapshot.max.rows=1"):
            connector.read_table("app.orders", {}, options)

    def test_an_append_delete_lands_as_a_full_before_image_tombstone(self):
        rows = self._append_stream({})

        self.assertEqual(self._ops(rows), [(1, "a", "c"), (1, "a", "d")])
        inserted, tombstone = rows
        # The tombstone is a complete change-log record -- every source column plus the
        # same metadata columns as the insert -- not a key-only delete.
        self.assertEqual(set(tombstone), set(inserted))
        self.assertEqual(tombstone[CURSOR], _sortable_lsn(102))
        self.assertEqual(
            tombstone[informix_module.COMMIT_LSN], inserted[informix_module.COMMIT_LSN]
        )
        self.assertEqual(tombstone[informix_module.TX_ID], 1)
        self.assertIn(informix_module.COMMIT_TIME, tombstone)

    def test_a_key_change_on_a_keyed_append_table_tombstones_the_old_key(self):
        # Updating id 1 to id 2 removes id 1 at the source. Without a tombstone a
        # consumer taking the latest row per key would keep id 1 alive forever.
        rows = self._keyed_append_stream(self._KEY_CHANGE)

        self.assertEqual(self._ops(rows), [(1, "a", "c"), (1, "a", "d"), (2, "b", "u")])
        _, tombstone, updated = rows
        self.assertEqual(set(tombstone), set(updated), "the tombstone is a full row")
        # The tombstone is sequenced at the before-image's own log position, strictly
        # below the after-image's, so ordering by the cursor is unambiguous.
        self.assertEqual(
            [row[CURSOR] for row in rows],
            [_sortable_lsn(101), _sortable_lsn(102), _sortable_lsn(103)],
        )
        self.assertLess(tombstone[CURSOR], updated[CURSOR])
        for column in (informix_module.COMMIT_LSN, informix_module.TX_ID):
            self.assertEqual(tombstone[column], updated[column])

    def test_an_append_delete_without_a_before_image_fails_clearly(self):
        changes = [
            {"op": "BEGIN", "tx_id": 1, "lsn": 100},
            {"op": "DELETE", "tx_id": 1, "lsn": 101},
            {"op": "COMMIT", "tx_id": 1, "lsn": 110},
        ]

        with self.assertRaisesRegex(InformixError, "no before image"):
            self._append_stream({}, changes=changes)

    def test_historical_and_concurrent_deletes_sort_around_snapshot_rows(self):
        snapshot_bridge = FakeBridge()
        snapshot_connector = self.connector(snapshot_bridge)
        snapshot_rows, _ = snapshot_connector.read_table("app.orders", {}, {})
        snapshot_cursor = int(list(snapshot_rows)[0][CURSOR])

        delete_bridge = FakeBridge()
        delete_bridge.changes = [
            {"op": "BEGIN", "tx_id": 1, "lsn": 40},
            {"op": "DELETE", "tx_id": 1, "lsn": 50, "row": {"id": 1, "value": "old"}},
            {"op": "COMMIT", "tx_id": 1, "lsn": 60},
            {"op": "BEGIN", "tx_id": 2, "lsn": 91},
            {"op": "DELETE", "tx_id": 2, "lsn": 95, "row": {"id": 2, "value": "new"}},
            {"op": "COMMIT", "tx_id": 2, "lsn": 100},
        ]
        delete_connector = self.connector(delete_bridge)
        deletes, _ = delete_connector.read_table_deletes("app.orders", _stream_offset(1), {})
        delete_cursors = [int(row[CURSOR]) for row in deletes]

        self.assertLess(delete_cursors[0], snapshot_cursor)
        self.assertGreater(delete_cursors[1], snapshot_cursor)

    def test_the_replay_bound_does_not_leak_into_later_reads(self):
        """A normal read after a replay must be unbounded again."""

        bridge = FakeBridge()
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.orders", {}, {})
        bridge.changes = list(self._REPLAY_CHANGES)
        reader = self._replay_reader(connector, **{"max.records.per.batch": "10"})

        list(reader.readBetweenOffsets(checkpoint, {"commit_lsn": "104"}))

        self.assertNotIn(informix_module._REPLAY_STOP_LSN_OPTION, reader.options)
        _, end = reader.read(checkpoint)
        self.assertEqual(end["commit_lsn"], "107")

    def test_an_initial_replay_advances_advisory_offsets_in_process(self):
        class TriggerBase:
            pass

        Wrapped = _informix_available_now_base(TriggerBase)

        class LakeflowStreamReader(Wrapped):
            def __init__(inner):  # pylint: disable=no-self-argument
                inner.lakeflow_connect = object()
                inner.options = {"connection.wait.timeout.seconds": "10"}
                inner.seen = []
                inner.wait_budgets = []

            def read(inner, start):  # pylint: disable=no-self-argument
                inner.seen.append(dict(start))
                inner.wait_budgets.append(
                    float(inner.options[informix_module._REPLAY_CONNECTION_WAIT_BUDGET_OPTION])
                )
                count = start.get("schema_node_fallback_retry_count", 0)
                if count < informix_module._SCHEMA_NODE_FALLBACK_RETRIES:
                    return iter(()), {"schema_node_fallback_retry_count": count + 1}
                return iter(({"id": 1},)), {"commit_lsn": "110"}

        reader = LakeflowStreamReader()
        with mock.patch.object(
            informix_module.time, "monotonic", side_effect=[100, 100, 101, 102, 103, 104]
        ):
            rows = list(
                reader.readBetweenOffsets(
                    {"schema_node_fallback_retry_count": 1}, {"commit_lsn": "100"}
                )
            )

        self.assertEqual(rows, [{"id": 1}])
        self.assertEqual(
            [offset["schema_node_fallback_retry_count"] for offset in reader.seen],
            list(range(1, informix_module._SCHEMA_NODE_FALLBACK_RETRIES + 1)),
        )
        self.assertEqual(reader.wait_budgets, [10, 9, 8, 7, 6])
        self.assertNotIn(informix_module._REPLAY_CONNECTION_WAIT_BUDGET_OPTION, reader.options)

    def test_a_replay_raises_rather_than_yielding_when_the_mount_stays_down(self):
        """The hole fix 1 exists to close.

        During a replay the caller has already committed the range's end offset, so
        an empty batch is read as proof the range held nothing and the rows are
        dropped. Failing the batch instead lets Spark retry it.
        """

        bridge = FakeBridge()
        connector = self.connector(bridge)
        options = {informix_module._REPLAY_STOP_LSN_OPTION: "104"}

        with (
            mock.patch.object(
                bridge,
                "read_changes",
                side_effect=OSError(errno.ENOTCONN, "Transport endpoint is not connected"),
            ),
            mock.patch.object(informix_module.time, "sleep"),
            self.assertRaises(InformixError) as caught,
        ):
            connector.read_table("app.orders", _stream_offset(), options)

        self.assertIn("replaying a committed", str(caught.exception))

    def test_the_bootstrap_deferral_counter_accumulates_across_retries(self):
        # Regression: _reset_retry_counts stripped this counter on every read that
        # carried it, pinning it at 1 so the fallback was never reached and the delete
        # channel stalled forever.
        delete_connector, _ = self._stale_schema_node_delete_reader()

        offset, seen = {}, []
        for _ in range(informix_module._SCHEMA_NODE_FALLBACK_RETRIES):
            _, offset = delete_connector.read_table_deletes("app.orders", offset, {})
            seen.append(offset.get("schema_node_fallback_retry_count"))

        self.assertEqual(
            seen,
            list(range(1, informix_module._SCHEMA_NODE_FALLBACK_RETRIES + 1)),
            "the deferral counter must accumulate, not reset each read",
        )

    def test_delete_reader_fails_with_the_upsert_error_for_a_defaulted_key_column(self):
        """The upsert reader rejects a column joining a wildcard key with a default before
        it publishes the transition; the delete reader must fail the same way rather
        than wait for a transition that never comes (it would hang a triggered update)."""

        options = {"primary.keys": "*"}
        bridge = FakeBridge()
        bridge.tables = [_table(primary_keys=())]
        bridge.column_default_names = {"added"}
        checkpoint = self._checkpoint_then_add_a_column(bridge, options)

        with mock.patch.object(informix_module.time, "sleep"):
            with self.assertRaisesRegex(InformixError, "with a default.*run a full refresh"):
                self.connector(bridge).read_table("app.orders", checkpoint, options)
            with self.assertRaisesRegex(
                InformixError, "upsert reader refused .*with a default.*run a full refresh"
            ):
                rows, _ = self.connector(bridge).read_table_deletes(
                    "app.orders", checkpoint, options
                )
                list(rows)

    def test_triggered_delete_reader_stops_waiting_for_a_transition_that_never_comes(self):
        """A failed upsert flow does not end a triggered update, so the delete reader's
        wait for its transition is bounded by cdc.shared.state.wait.seconds."""

        bridge = FakeBridge()
        checkpoint = self._checkpoint_then_add_a_column(bridge, {})
        delete = self.connector(bridge)
        delete.prepare_for_trigger_available_now()

        with mock.patch.object(informix_module.time, "sleep"):
            _, yielded = delete.read_table_deletes("app.orders", checkpoint, {})
            self.assertEqual(yielded["schema_transition_retry_count"], 1)
            # The upsert reader never publishes; let the wait run out.
            for key in delete._schema_transition_waits:
                delete._schema_transition_waits[key] -= informix_module._SHARED_STATE_WAIT_SECONDS
            with self.assertRaisesRegex(
                InformixError, "has not published the schema transition .* in 300 seconds"
            ):
                delete.read_table_deletes("app.orders", yielded, {})

    def test_a_reset_delete_position_waits_with_no_position(self):
        # The floor the position was seeded at was replaced, and the new one has left the
        # log: the reader starts again with no checkpoint and waits for this update's
        # upsert start. Its waits counted on the old offset, which brought back the
        # replaced position, and a replay stopped at it. They ride advisory fields alone.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        reader(2, "full_refresh").read_table("app.orders", {}, {})
        _, seeded = reader(3).read_table_deletes("app.orders", {}, {})
        bridge.now = 120
        reader(4, "full_refresh").read_table("app.orders", {}, {})
        bridge.minimum, bridge.now = 125, 130

        _, waiting = reader(5).read_table_deletes("app.orders", seeded, {})

        self.assertTrue(waiting)
        self.assertLessEqual(set(waiting), informix_module._OFFSET_ADVISORY_FIELDS)
        # An invalid seed is refused as one (469), not taken apart first.
        for bad in (123, "not a scope"):
            with self.subTest(floor_seed=bad):
                with self.assertRaisesRegex(ValueError, "invalid floor_seed"):
                    reader(5).read_table_deletes("app.orders", {**seeded, "floor_seed": bad}, {})

    def test_a_replayed_delete_batch_is_told_by_the_end_it_logged(self):
        # Whether the batch read on from its seed or started again at a floor that replaced
        # it, from the end Spark logged: read on, it carried the seed, or ended below the
        # new floor once the floor was confirmed; started again, it carried the new floor's
        # seed, or none where it began at the update's start, that floor having left the
        # log. Its LSN alone told a batch that started again at the start from one that read
        # on, so its replay read on from a position the log no longer held.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        reader(2, "full_refresh").read_table("app.orders", {}, {})
        _, seeded = reader(3).read_table_deletes("app.orders", {}, {})
        bridge.now = 120
        _, new = reader(4, "full_refresh").read_table("app.orders", {}, {})
        later = reader(5)
        table = later._table("app.orders", {})
        unmarked = {k: v for k, v in seeded.items() if k != "floor_seed"}
        stop, end_seed = (
            informix_module._REPLAY_STOP_LSN_OPTION,
            informix_module._REPLAY_END_SEED_OPTION,
        )

        def logged(seed, on_transaction=False):
            return json.dumps([seed, on_transaction])

        for options, expected in (
            ({stop: "130", end_seed: logged(seeded["floor_seed"])}, (seeded, seeded["floor_seed"])),
            ({stop: "110", end_seed: logged(None)}, (unmarked, None)),
            ({stop: "130", end_seed: logged(None)}, ({}, new["pipeline_scope"])),
            # On a transaction above the new floor's page-start boundary: it read on.
            ({stop: "130", end_seed: logged(None, True)}, (unmarked, None)),
            ({stop: "130", end_seed: logged(new["pipeline_scope"])}, ({}, new["pipeline_scope"])),
            ({}, ({}, new["pipeline_scope"])),
        ):
            with self.subTest(options=options):
                self.assertEqual(later._confirmed_floor_seed(table, seeded, options), expected)
