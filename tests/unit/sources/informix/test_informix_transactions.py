"""Tests of informix_transactions.py.

CDC transactions: buffering, spilling to the Volume, and the values a change's row falls
back to.
"""

from __future__ import annotations

import errno
import json
import os
import pickle
import random as random_module
import shutil
import tempfile
import threading
import time
from unittest import mock

from informix_test_support import (
    CommittedTransaction,
    FakeBridge,
    FakeCdcTransport,
    InformixError,
    LakeflowContractCase,
    PurePythonInformixBridge,
    RecordParser,
    Table,
    TransactionBuffer,
    _committed_transactions,
    _IndexScanSource,
    _recover,
    _sleeps_of_this_thread,
    _sortable_lsn,
    _spill_poll,
    _stream_offset,
    _table,
    informix_module,
    informix_modules,
)


class TransactionsContractTests(LakeflowContractCase):
    """The contract suite's tests of transactions: run against the in-memory bridge."""

    def test_close_discards_bridge_when_release_fails(self):
        bridge = mock.Mock()
        bridge.release_connection.side_effect = RuntimeError("close failed")
        connector = self.connector(bridge)

        with self.assertRaisesRegex(RuntimeError, "close failed"):
            connector.close()

        self.assertIsNone(connector._bridge_instance)

    def test_cdc_row_carries_commit_time_from_commit_record(self):
        # The COMMIT record's source timestamp (epoch seconds) is stamped onto every row
        # of the transaction as _informix_commit_time (a UTC datetime).
        bridge = FakeBridge()
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.orders", {}, {})
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 101, "timestamp": 1_700_000_500},
            {"op": "INSERT", "tx_id": 7, "lsn": 102, "row": {"id": 99, "value": "x"}},
            {"op": "COMMIT", "tx_id": 7, "lsn": 103, "timestamp": 1_700_000_500},
        ]
        rows, _ = connector.read_table("app.orders", checkpoint, {})
        changed = next(row for row in rows if row["id"] == 99)
        self.assertEqual(changed["_informix_op"], "c")
        self.assertEqual(
            changed[informix_module.COMMIT_TIME],
            informix_module._commit_time_value(1_700_000_500),
        )

    def test_spark_serialization_discards_live_bridge_state(self):
        connector = self.connector()
        connector._bridge_instance.unpicklable_lock = threading.Lock()
        restored = pickle.loads(pickle.dumps(connector))
        self.assertIsNone(restored._bridge_instance)
        self.assertEqual(restored.options, connector.options)

    def test_decimal_lsn_strings_preserve_numeric_order(self):
        self.assertLess(_sortable_lsn(99), _sortable_lsn(100))
        self.assertEqual(_sortable_lsn(100), "00000000000000000100")
        self.assertEqual(_sortable_lsn((1 << 64) - 1), "18446744073709551615")
        with self.assertRaisesRegex(InformixError, "unsigned 64-bit"):
            _sortable_lsn(1 << 64)

    def test_a_number_given_as_text_is_ascii_digits(self):
        # \d matches any script's digits: Arabic-Indic ones read as 9088.
        with self.assertRaisesRegex(ValueError, "must be an integer"):
            informix_module._strict_int("\u0669\u0660\u0668\u0668", "an LSN")
        self.assertEqual(informix_module._strict_int("-12", "a number"), -12)

    def test_a_redirect_allowlist_names_ipv6_in_brackets_and_hosts_in_any_case(self):
        allowlist = informix_module._redirect_allowlist(
            "IFX-HDR.Corp.Internal.:9088, [FD00:0::1]:9089, 10.0.0.5:9090"
        )
        self.assertEqual(
            allowlist,
            {("ifx-hdr.corp.internal", 9088), ("fd00::1", 9089), ("10.0.0.5", 9090)},
        )
        # Unbracketed, fd00::1:9088 could be an address with no port; brackets hold an
        # IPv6 address and nothing else.
        # A port in other digits: '\u00b2' failed int() past the message, and Arabic-Indic
        # digits were taken for 9088.
        for entry in (
            "fd00::1:9088",
            "[ifx-hdr]:9088",
            "[10.0.0.5]:9088",
            "host:",
            "host:x",
            "host:\u00b2",
            "host:\u0669\u0660\u0668\u0668",
        ):
            with self.subTest(entry=entry), self.assertRaisesRegex(ValueError, "brackets"):
                informix_module._redirect_allowlist(entry)

    def test_a_rounded_or_truncated_string_decimal_is_an_unsigned_zero(self):
        # A variable-scale DECIMAL landing as a string: -0.4 rounded or truncated to a
        # whole number was written "-0", so HASH of it differed from that of 0.4's "0".
        context = {"encoding": "utf-8", "hash_key": b""}
        for name, value in (("ROUND", "-0.4"), ("TRUNC", "-0.9"), ("ROUND", "-0.004")):
            with self.subTest(name=name, value=value):
                digits = ["2"] if value == "-0.004" else []
                result = informix_module._apply_function(name, value, digits, context)
                self.assertFalse(result.startswith("-"), result)
        self.assertEqual(informix_module._apply_function("ROUND", "-1.6", [], context), "-2")

    def test_a_snapshot_filters_a_string_as_it_lands(self):
        # Informix filters the string it holds; under string.null.byte=null one holding a
        # NUL lands as NULL, which the stream's filter, and a file snapshot's, then leave
        # out: the snapshot took the row and the stream dropped its changes.
        options = {"row_filter": "value IS NOT NULL"}
        for mode, landed in (("null", [2]), ("keep", [1, 2])):
            with self.subTest(mode=mode):
                bridge = FakeBridge()
                bridge.rows = [{"id": 1, "value": None}, {"id": 2, "value": "x"}]
                connector = self.connector(
                    bridge, registration_scope=f"landed-{mode}", **{"string.null.byte": mode}
                )
                rows, _ = connector.read_table("app.orders", {}, dict(options))
                self.assertEqual([row["id"] for row in rows], landed)
        # Pages none of whose rows pass leave no gap.
        consumed = []
        table = informix_module._apply_row_filter(Table.parse(_table(), "demo"), "value > 'a'")
        consume = informix_module._filtered_pages(
            lambda lsn, index, rows: consumed.append((index, len(rows))),
            informix_module._row_filter_predicate(table),
        )
        for index, page in enumerate(([{"id": 1, "value": None}], [{"id": 2, "value": "x"}])):
            consume(9, index, page)
        self.assertEqual(consumed, [(0, 1)])

    def test_a_filter_number_past_32_significant_digits_is_refused(self):
        # Informix reads only the first 32 (live-checked: 12345.000000000000000000000000000001
        # > 12345 is false there), where the stream's filter compares the whole number: the
        # snapshot and the stream filtered apart.
        raw = _table()
        raw["columns"].append(
            {"name": "amount", "type_name": "DECIMAL", "precision": 32, "scale": 2}
        )
        table = Table.parse(raw, "demo")
        long = "12345.000000000000000000000000000001"
        for row_filter in (f"amount > {long}", f"id IN (1, {long})", f"NVL(amount, {long}) > 1"):
            with self.subTest(row_filter=row_filter):
                with self.assertRaisesRegex(InformixError, "more than the 32 significant digits"):
                    informix_module._apply_row_filter(table, row_filter)
        informix_module._apply_row_filter(table, "amount > 123456789012345678901234567890.12")
        informix_module._apply_row_filter(table, "amount > 1.50000000000000000000000000000000000")

    def test_an_update_names_the_columns_either_image_had_changed(self):
        # The UPDATE was made from its after-image, and a before-image's changed index
        # value (see decode_frame's "nul") went unseen.
        buffer = informix_module.TransactionBuffer()
        for record in (
            {"op": "BEGIN", "tx_id": 1, "lsn": 10},
            {"op": "BEFORE_UPDATE", "tx_id": 1, "lsn": 11, "row": {"k": "az"}, "nul": ["k"]},
            {"op": "AFTER_UPDATE", "tx_id": 1, "lsn": 12, "row": {"k": "b"}},
        ):
            buffer.feed(record)
        committed = buffer.feed({"op": "COMMIT", "tx_id": 1, "lsn": 13})
        self.assertEqual(committed.records[0]["nul"], ["k"])

    def test_an_update_pair_split_by_another_change_or_table_fails(self):
        # Informix writes an UPDATE's two images together. A before-image of one table merged
        # with the after-image of another made a wrong-row UPDATE of the second, and a
        # change between the two left the before-image to pair with a later after-image.
        begin = {"op": "BEGIN", "tx_id": 1, "lsn": 10}
        before = {"op": "BEFORE_UPDATE", "tx_id": 1, "lsn": 11, "table": "a", "row": {"k": 1}}
        for between, message in (
            ({"op": "AFTER_UPDATE", "tx_id": 1, "lsn": 12, "table": "b", "row": {"k": 2}}, "of b"),
            ({"op": "INSERT", "tx_id": 1, "lsn": 12, "table": "a", "row": {"k": 3}}, "Unpaired"),
            ({"op": "DELETE", "tx_id": 1, "lsn": 12, "table": "b", "row": {"k": 4}}, "Unpaired"),
        ):
            with self.subTest(op=between["op"]):
                buffer = informix_module.TransactionBuffer()
                buffer.feed(begin)
                buffer.feed(before)
                with self.assertRaisesRegex(InformixError, message):
                    buffer.feed(between)

    def test_a_dropped_mount_listing_unl_files_reaches_the_retry(self):
        # os.path.isfile reads every OSError as False: the mount dropping after the listing
        # made every extract a missing file, and the read failed for good with "no .unl
        # files" instead of going to the mount retry.
        source = os.path.join(self._shared_state.name, "extract")
        os.makedirs(source)
        with open(os.path.join(source, "orders.unl"), "w", encoding="utf-8") as handle:
            handle.write("1|a|\n")
        os.makedirs(os.path.join(source, "nested.unl"))
        connector = self.connector(FakeBridge())
        self.assertEqual(
            connector._list_unl_files(source, "app.orders"), [os.path.join(source, "orders.unl")]
        )
        dropped = OSError(errno.ENOTCONN, "Transport endpoint is not connected")
        with mock.patch.object(informix_module.os, "stat", side_effect=dropped):
            with self.assertRaises(OSError) as raised:
                connector._list_unl_files(source, "app.orders")
        self.assertIsNotNone(informix_module._dropped_mount_error(raised.exception))
        self.assertFalse(informix_module._is_path(os.path.join(source, "missing.unl")))
        self.assertTrue(informix_module._is_path(source, directory=True))

    def test_tree_helpers_count_a_dropped_mount_as_no_answer(self):
        # A directory opened for a walk is closed when listing it fails, and a path the
        # mount cannot answer for is not taken for gone.
        dropped = OSError(errno.ENOTCONN, "Transport endpoint is not connected")
        descriptor = os.open(self._shared_state.name, os.O_RDONLY)
        with mock.patch.object(informix_module.os, "scandir", side_effect=dropped):
            with self.assertRaises(OSError):
                informix_module._scandir(descriptor)
        with self.assertRaises(OSError):
            os.fstat(descriptor)
        self.assertFalse(informix_module._path_present(os.path.join(self._shared_state.name, "x")))
        self.assertTrue(informix_module._path_present(self._shared_state.name))
        with mock.patch.object(informix_module.os, "lstat", side_effect=dropped):
            self.assertTrue(informix_module._path_present("/Volumes/a/b/c/gone"))

    def test_a_tree_removal_closes_each_directory_once(self):
        # A directory's descriptor was closed before it left the stack: when the close
        # raised (the number is released anyway), the cleanup closed it again, and by then
        # the number could be another thread's file.
        root = tempfile.mkdtemp(dir=self._shared_state.name)
        os.makedirs(os.path.join(root, "doomed", "inner"))
        real_close, closed = os.close, []

        def failing_close(descriptor):
            closed.append(descriptor)
            real_close(descriptor)
            if len(closed) == 1:
                raise OSError(errno.EIO, "Input/output error")

        parent = os.open(root, os.O_RDONLY)
        try:
            with mock.patch.object(informix_module.os, "close", side_effect=failing_close):
                with self.assertRaises(OSError):
                    informix_module._remove_candidate_tree_at(parent, "doomed")
        finally:
            real_close(parent)
        self.assertEqual(len(closed), len(set(closed)), f"closed twice: {closed}")

    def test_an_index_scan_takes_a_poll_that_ended_short_again(self):
        # A poll can end with no timeout record and nothing new without being full: a read
        # that came back empty. That is not a transaction in the way; the follower polls
        # again.
        source = _IndexScanSource(random_module.Random(6), transactions=0)
        real, polls = source.read_changes, []

        def read_changes(captures, start, timeout, max_records, budget=None, **_):
            polls.append(start)
            return [] if len(polls) < 4 else real(captures, start, timeout, max_records, budget)

        source.read_changes = read_changes
        boundary, staged, _scan, _connector, _table = self._index_scan(source, 50)
        self.assertEqual(len(staged), len(source.rows))
        self.assertGreater(len(polls), 3)

    def test_a_spill_page_ends_early_for_wide_changes(self):
        # Pages hold up to _CDC_SPILL_PAGE_RECORDS changes, fewer once their values reach
        # 32 MiB, so a table of wide text or byte columns stays inside the page bound.
        pages = []
        spill = informix_module._CdcSpill(
            1, lambda *args: pages.append(len(args[4])), lambda *args: None, {}, "s", {}
        )
        wide = {"value": "x" * (20 << 20)}
        spill.start(7, 100, [{"op": "INSERT", "tx_id": 7, "lsn": 101, "row": wide}])
        spill.add({"op": "INSERT", "tx_id": 7, "lsn": 102, "row": wide})
        spill.add({"op": "INSERT", "tx_id": 7, "lsn": 103, "row": {"value": "small"}})
        spill.finish(7)
        self.assertEqual(pages, [2, 1])

    def test_a_poll_spills_an_open_transaction_past_cdc_spill_records(self):
        # Once transaction 7 holds more than the threshold its changes, those already read
        # included, go to staged pages; the poll keeps its BEGIN, its DISCARD and its
        # COMMIT, a SPILLING record naming its table from when it spilled, and a SPILLED
        # record naming the pages ahead of the COMMIT. Transaction 8,
        # interleaved with it, stays in memory. A page never ends between an UPDATE's two
        # images, and a DISCARD drops what it covers in memory and marks the range on the
        # pages. A ROLLBACK deletes the pages and leaves no SPILLED record.
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }

        def change(op, tx_id, lsn):
            return {"op": op, "tx_id": tx_id, "lsn": lsn, "label": 1, "row": {"id": lsn}}

        def poll(records):
            writes, deletes = [], []
            bridge = object.__new__(PurePythonInformixBridge)
            bridge.options = {}
            bridge.transport = FakeCdcTransport([records])
            bridge.cdc_spill = informix_module._CdcSpill(
                2,
                lambda *args: writes.append((args[2], args[3], [r["lsn"] for r in args[4]])),
                lambda *args: deletes.append(args[1]),
                {"demo.app.orders": "layout"},
                "scope",
                {"demo.app.orders": "demo:app.orders"},
            )
            with (
                mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2),
                mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
                mock.patch.object(
                    informix_module,
                    "decode_frame",
                    side_effect=lambda frame, labels, **_: dict(frame),
                ),
            ):
                returned = bridge.read_changes([capture], 90, 1, 256)
            return returned, writes, deletes

        opening = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 100},
            change("INSERT", 7, 101),
            {"op": "BEGIN", "tx_id": 8, "lsn": 102},
            change("INSERT", 8, 103),
            change("INSERT", 7, 104),
            change("BEFORE_UPDATE", 7, 105),
            change("AFTER_UPDATE", 7, 106),
            {"op": "COMMIT", "tx_id": 8, "lsn": 107},
            change("INSERT", 7, 108),
            {"op": "DISCARD", "tx_id": 7, "lsn": 108},
            change("DELETE", 7, 109),
        ]
        records, writes, deletes = poll([*opening, {"op": "COMMIT", "tx_id": 7, "lsn": 110}])
        self.assertEqual(
            [(r["op"], r["tx_id"]) for r in records],
            [
                ("BEGIN", 7),
                ("BEGIN", 8),
                ("INSERT", 8),
                ("SPILLING", 7),
                ("COMMIT", 8),
                ("DISCARD", 7),
                ("SPILLED", 7),
                ("COMMIT", 7),
            ],
        )
        # Named by the layout, the BEGIN and the transaction, and a digest of its first change.
        run = informix_module._spill_run("layout", 100, 7, change("INSERT", 7, 101))
        self.assertRegex(run, r"^layout-100-7-[0-9a-f]{12}$")
        # 105 and 106 share a page; 108 was discarded before it reached one.
        self.assertEqual(writes, [(run, 0, [101, 104]), (run, 1, [105, 106]), (run, 2, [109])])
        (spilled,) = [record for record in records if record["op"] == "SPILLED"]
        self.assertEqual(
            {key: spilled[key] for key in ("lsn", "table", "run", "pages", "discarded")},
            {
                "lsn": 109,
                "table": "demo.app.orders",
                "run": run,
                "pages": 3,
                "discarded": [[108, 108]],
            },
        )
        self.assertEqual(deletes, [])

        records, writes, deletes = poll([*opening, {"op": "ROLLBACK", "tx_id": 7, "lsn": 110}])
        self.assertNotIn("SPILLED", [r["op"] for r in records])
        self.assertEqual(deletes, [run])

        # Informix reuses transaction IDs: an earlier transaction 7 committed in the same
        # poll keeps its records, and only what follows the latest BEGIN 7 is spilled.
        earlier = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 90},
            change("INSERT", 7, 91),
            {"op": "COMMIT", "tx_id": 7, "lsn": 92},
        ]
        records, writes, _ = poll([*earlier, *opening, {"op": "COMMIT", "tx_id": 7, "lsn": 110}])
        self.assertEqual(
            [(r["op"], r["lsn"]) for r in records[:4]],
            [("BEGIN", 90), ("INSERT", 91), ("COMMIT", 92), ("BEGIN", 100)],
        )
        self.assertEqual(
            [r["op"] for r in records[4:]],
            ["BEGIN", "INSERT", "SPILLING", "COMMIT", "DISCARD", "SPILLED", "COMMIT"],
        )
        self.assertEqual(writes, [(run, 0, [101, 104]), (run, 1, [105, 106]), (run, 2, [109])])
        committed, *_ = informix_module._transaction_batch(records)
        self.assertEqual(
            [(tx.commit_lsn, len(tx.spilled)) for tx in committed], [(92, 0), (107, 0), (110, 1)]
        )

    def test_spill_runs_taken_back_by_several_rollbacks_or_before_the_spill_go(self):
        # One discarded range had to span the run: two rollbacks that took back every change
        # between them left it named. And a change taken back before the spill was replayed
        # into it, naming a run and a SPILLING marker for a table left with none.
        deleted = []

        def change(table, lsn):
            row = {"id": lsn}
            return {"op": "INSERT", "tx_id": 7, "lsn": lsn, "table": table, "row": row}

        spill = informix_module._CdcSpill(
            1,
            lambda *args: None,
            lambda *args: deleted.append(args[1]),
            {"demo.app.orders": "layout", "demo.app.items": "layout"},
            "scope",
            {"demo.app.orders": "demo:app.orders", "demo.app.items": "demo:app.items"},
        )
        with mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 1):
            spill.start(7, 10, [change("demo.app.orders", 20)])
            spill.add(change("demo.app.items", 21))
            spill.discard(7, 15)
            spill.add(change("demo.app.orders", 31))
            spill.discard(7, 30)
            spill.add(change("demo.app.items", 33))
            spilled = spill.finish(7, 40)
        self.assertEqual([part["table"] for part in spilled], ["demo.app.items"])
        self.assertEqual(len(deleted), 1)
        spill.start(
            8,
            10,
            [
                dict(change("demo.app.orders", 11), tx_id=8),
                {"op": "DISCARD", "tx_id": 8, "lsn": 11},
                dict(change("demo.app.items", 13), tx_id=8),
            ],
        )
        self.assertEqual([part["table"] for part in spill.finish(8, 20)], ["demo.app.items"])

    def test_a_spilled_transaction_holds_open_only_the_tables_it_still_changes(self):
        # A SPILLING record stands in for a spilled table's changes. One for a table a
        # rollback to a savepoint took back, before the spill or after it, held the table
        # open (no drain, 286 at its schema transition) where its records would not have,
        # and a table changed again after that got none.
        captures = [
            self._ORDERS_CAPTURE,
            {
                **self._ORDERS_CAPTURE,
                "identity": "demo:app.items",
                "logical_identity": "demo.app.items",
            },
        ]

        def change(label, lsn):
            return {"op": "INSERT", "tx_id": 7, "lsn": lsn, "label": label, "row": {"id": lsn}}

        records = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 100},
            change(1, 101),
            {"op": "DISCARD", "tx_id": 7, "lsn": 101},
            change(2, 102),
            change(2, 103),  # spills it, the orders change taken back already
            {"op": "DISCARD", "tx_id": 7, "lsn": 102},  # and now the items changes
            change(1, 104),  # orders again
            {"op": "TIMEOUT", "lsn": 105},
        ]
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = FakeCdcTransport([records])
        bridge.cdc_spill = informix_module._CdcSpill(
            1,
            lambda *args: None,
            lambda *args: None,
            {},
            "scope",
            {c["logical_identity"]: c["identity"] for c in captures},
        )
        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
        ):
            returned = bridge.read_changes(captures, 90, 1, 256)
        buffer = informix_module.TransactionBuffer()
        for record in returned:
            buffer.feed(record)

        spilling = buffer.open[7].spilling
        self.assertEqual([(r["table"], r["lsn"]) for r in spilling], [("demo.app.orders", 104)])

    def test_a_rollback_to_a_savepoint_leaves_a_spill_part_what_is_left(self):
        # Its bytes ended later pages early, and an unflushed part's operations, a DELETE's,
        # had the delete channel read pages that hold inserts only.
        pages = []
        spill = informix_module._CdcSpill(
            1, lambda *args: pages.append(len(args[4])), lambda *args: None, {}, "s", {}
        )
        wide = {"value": "x" * (20 << 20)}
        spill.start(7, 100, [{"op": "INSERT", "tx_id": 7, "lsn": 101, "row": {"value": "a"}}])
        spill.add({"op": "DELETE", "tx_id": 7, "lsn": 102, "row": wide})
        spill.discard(7, 102)
        spill.add({"op": "INSERT", "tx_id": 7, "lsn": 103, "row": wide})
        spill.add({"op": "INSERT", "tx_id": 7, "lsn": 104, "row": {"value": "b"}})
        (part,) = spill.finish(7)
        self.assertEqual(pages, [3])
        self.assertEqual(part["ops"], ["INSERT"])

    def test_a_spill_run_pages_alike_wherever_a_channel_began_to_spill(self):
        # The other channel's pages are kept, not written again, so a run's pages must not
        # depend on when a poll began to spill: one that began after a rollback to a
        # savepoint, its rolled-back changes left out before paging, wrote other pages
        # under the same run, and read the first channel's without the rollback.
        def change(lsn):
            row = {"id": lsn}
            return {"op": "INSERT", "tx_id": 7, "lsn": lsn, "table": "demo.app.orders", "row": row}

        def channel(spilled_from):
            writes = []
            spill = informix_module._CdcSpill(
                1,
                lambda native, table, run, page, rows: writes.append(
                    (run, page, [row["lsn"] for row in rows])
                ),
                lambda *args: None,
                {"demo.app.orders": "layout"},
                "scope",
                {"demo.app.orders": "demo:app.orders"},
            )
            history = [change(20), change(61), change(62), {"op": "DISCARD", "tx_id": 7, "lsn": 60}]
            history += [change(81), change(82)]
            with mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2):
                spill.start(7, 10, history[:spilled_from])
                for record in history[spilled_from:]:
                    if record["op"] == "DISCARD":
                        spill.discard(7, record["lsn"])
                    else:
                        spill.add(record)
                parts = spill.finish(7, 90)
            return writes, [(part["run"], part["pages"], part["discarded"]) for part in parts]

        self.assertEqual(channel(1), channel(5))
        self.assertEqual(channel(1)[0][0][2], [20, 61])

    def test_a_spill_run_a_savepoint_rollback_took_back_whole_is_not_named(self):
        # Named, a table the transaction left with no change failed an index-ordered scan's
        # stream (433); its pages are deleted instead.
        deleted = []
        spill = informix_module._CdcSpill(
            1,
            lambda *args: None,
            lambda *args: deleted.append(args[1]),
            {"demo.app.orders": "layout", "demo.app.items": "layout"},
            "scope",
            {"demo.app.orders": "demo:app.orders", "demo.app.items": "demo:app.items"},
        )

        def change(table, lsn):
            row = {"id": lsn}
            return {"op": "INSERT", "tx_id": 7, "lsn": lsn, "table": table, "row": row}

        with mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 1):
            spill.start(7, 10, [change("demo.app.orders", 11)])
            spill.add(change("demo.app.items", 13))
            spill.discard(7, 12)
            spill.add(change("demo.app.orders", 15))
            spilled = spill.finish(7, 20)
        self.assertEqual([part["table"] for part in spilled], ["demo.app.orders"])
        self.assertEqual(len(deleted), 1)

    def test_interleaved_transactions_past_the_open_bound_spill_the_largest(self):
        # cdc.max.transaction.records bounds every open transaction together. Three of 2
        # changes each, none past cdc.spill.records=4 alone, pass a bound of 5 between them,
        # so the largest is spilled rather than the poll failing.
        def change(tx_id, lsn):
            return {"op": "INSERT", "tx_id": tx_id, "lsn": lsn, "label": 1, "row": {"id": lsn}}

        stream = [
            *({"op": "BEGIN", "tx_id": tx_id, "lsn": 100 + tx_id} for tx_id in (1, 2, 3)),
            *(change(tx_id, 110 + tx_id) for tx_id in (1, 2, 3)),
            *(change(tx_id, 120 + tx_id) for tx_id in (1, 2, 3)),
            *({"op": "COMMIT", "tx_id": tx_id, "lsn": 130 + tx_id} for tx_id in (1, 2, 3)),
        ]
        writes = []
        records = _spill_poll(
            stream,
            [self._ORDERS_CAPTURE],
            self._orders_spill(4, writes),
            **{"cdc.max.transaction.records": "5"},
        )
        committed = _committed_transactions(records)
        self.assertEqual(
            [(tx.tx_id, len(tx.spilled)) for tx in committed], [(1, 1), (2, 0), (3, 0)]
        )
        self.assertEqual([len(tx.records) for tx in committed], [0, 2, 2])
        self.assertEqual(len(writes), 1)

    def test_a_transaction_rolled_back_to_its_savepoint_again_and_again_spills_at_the_bound(self):
        # Each rollback to a savepoint at its start takes its changes off the transaction's
        # count, while its records stay in the poll for a spill to replay. Never past
        # cdc.spill.records, it filled the poll with a count of 0: nothing was spilled, and
        # every poll failed at the bound before any transaction completed (54).
        def change(lsn):
            return {"op": "INSERT", "tx_id": 7, "lsn": lsn, "label": 1, "row": {"id": lsn}}

        stream = [{"op": "BEGIN", "tx_id": 7, "lsn": 100}]
        for round_lsn in range(110, 170, 10):
            stream += [change(round_lsn + 1), change(round_lsn + 2)]
            stream.append({"op": "DISCARD", "tx_id": 7, "lsn": 101})
        stream += [change(200), {"op": "COMMIT", "tx_id": 7, "lsn": 210}]
        writes = []
        records = _spill_poll(
            stream,
            [self._ORDERS_CAPTURE],
            self._orders_spill(4, writes),
            **{"cdc.max.poll.records": "13"},
        )
        committed = _committed_transactions(records)
        self.assertEqual([tx.tx_id for tx in committed], [7])
        self.assertTrue(writes)

    def test_a_wide_first_change_past_the_byte_bound_spills_its_transaction(self):
        # Under cdc.max.poll.bytes the spill went by the records a transaction held, which do
        # not yet count the one being read: a first change wider than the bound left its
        # transaction at its BEGIN alone, too small to spill, and the poll failed (54).
        wide = {"op": "INSERT", "tx_id": 7, "lsn": 101, "label": 1, "row": {"id": "x" * 6000}}
        stream = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 100},
            wide,
            {"op": "INSERT", "tx_id": 7, "lsn": 102, "label": 1, "row": {"id": 2}},
            {"op": "COMMIT", "tx_id": 7, "lsn": 103},
        ]
        writes = []
        records = _spill_poll(
            stream,
            [self._ORDERS_CAPTURE],
            self._orders_spill(4, writes),
            **{"cdc.max.poll.bytes": "4000"},
        )
        committed = _committed_transactions(records)
        self.assertEqual([tx.tx_id for tx in committed], [7])
        self.assertTrue(committed[0].spilled)
        self.assertTrue(writes)

    def test_spilled_transactions_nobody_uses_leave_the_poll_as_others_do(self):
        # A spilled transaction rolled back, or committed at or below the commit the poll
        # reads past, kept its BEGIN, SPILLING, SPILLED and COMMIT records for the whole
        # poll: enough of them reached cdc.max.poll.records before anything new, and the
        # poll failed (54) at every retry.
        def stream(count, rollback=False):
            records = []
            for number in range(count):
                base, tx_id = 100 + number * 10, number + 1
                records += [
                    {"op": "BEGIN", "tx_id": tx_id, "lsn": base},
                    {"op": "INSERT", "tx_id": tx_id, "lsn": base + 1, "label": 1, "row": {"id": 1}},
                    {"op": "INSERT", "tx_id": tx_id, "lsn": base + 2, "label": 1, "row": {"id": 2}},
                    {"op": "ROLLBACK" if rollback else "COMMIT", "tx_id": tx_id, "lsn": base + 3},
                ]
            return records + [
                {"op": "BEGIN", "tx_id": 999, "lsn": 5000},
                {"op": "INSERT", "tx_id": 999, "lsn": 5001, "label": 1, "row": {"id": 9}},
                {"op": "COMMIT", "tx_id": 999, "lsn": 5002},
                {"op": "TIMEOUT", "lsn": 5010},
            ]

        for rollback, after, count in ((False, 1000, 60), (True, None, 70)):
            with self.subTest(rollback=rollback):
                bridge = object.__new__(informix_module.PurePythonInformixBridge)
                bridge.options = {"cdc.max.poll.records": "200"}
                bridge.transport = FakeCdcTransport([stream(count, rollback)])
                bridge.cdc_spill = self._orders_spill(1)
                bridge.cdc_read_after = after
                with (
                    mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2),
                    mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
                    mock.patch.object(
                        informix_module,
                        "decode_frame",
                        side_effect=lambda frame, labels, **_: dict(frame),
                    ),
                ):
                    records = bridge.read_changes([self._ORDERS_CAPTURE], 90, 1, 256)
                committed = _committed_transactions(records)
                self.assertIn(999, [tx.tx_id for tx in committed])

    def test_native_cdc_error_preserves_code_flags_and_payload(self):
        with self.assertRaisesRegex(InformixError, r"-12.*flags 5.*native detail"):
            TransactionBuffer().feed(
                {"op": "ERROR", "error": -12, "flags": 5, "payload": b"native detail"}
            )

    def test_native_cdc_rejects_negative_lsn_before_projection(self):
        with self.assertRaisesRegex(InformixError, "invalid LSN"):
            TransactionBuffer().feed({"op": "BEGIN", "tx_id": 1, "lsn": -1})

    def test_a_restart_never_lies_above_the_commit_it_follows(self):
        # Only transactions still open hold the restart below a COMMIT. One that began past
        # that commit, handed over before it, must not lift the restart above the commit: the
        # offset would carry begin_lsn > commit_lsn, which no later batch accepts.
        buffer = TransactionBuffer()
        buffer.feed({"op": "BEGIN", "tx_id": 1, "lsn": 100})
        buffer.feed({"op": "INSERT", "tx_id": 1, "lsn": 101, "row": {"id": 1}})
        buffer.feed({"op": "BEGIN", "tx_id": 2, "lsn": 200})
        committed = buffer.feed({"op": "COMMIT", "tx_id": 1, "lsn": 150})
        self.assertEqual((committed.commit_lsn, committed.restart_lsn), (150, 150))
        buffer.feed({"op": "BEGIN", "tx_id": 3, "lsn": 120})
        buffer.feed({"op": "INSERT", "tx_id": 3, "lsn": 121, "row": {"id": 3}})
        self.assertEqual(buffer.feed({"op": "COMMIT", "tx_id": 3, "lsn": 160}).restart_lsn, 160)

    def test_transaction_buffer_rejects_duplicate_begin(self):
        buffer = TransactionBuffer()
        buffer.feed({"op": "BEGIN", "tx_id": 1, "lsn": 10})
        with self.assertRaisesRegex(InformixError, "Duplicate CDC BEGIN"):
            buffer.feed({"op": "BEGIN", "tx_id": 1, "lsn": 11})

    def test_native_signed_transaction_id_is_normalized_to_uint32(self):
        transactions = _committed_transactions(
            [
                {"op": "BEGIN", "tx_id": -1, "lsn": 10},
                {"op": "INSERT", "tx_id": -1, "lsn": 11, "row": {"id": 1}},
                {"op": "COMMIT", "tx_id": -1, "lsn": 12},
                {"op": "TIMEOUT", "lsn": 12},
            ]
        )
        self.assertEqual(transactions[0].tx_id, (1 << 32) - 1)

    def test_transaction_buffer_rejects_lsn_regression(self):
        buffer = TransactionBuffer()
        buffer.feed({"op": "BEGIN", "tx_id": 1, "lsn": 10})
        buffer.feed({"op": "INSERT", "tx_id": 1, "lsn": 12, "row": {"id": 1}})
        with self.assertRaisesRegex(InformixError, "LSN regressed"):
            buffer.feed({"op": "COMMIT", "tx_id": 1, "lsn": 11})

    def test_production_bridge_reads_consistent_snapshot_in_one_transaction(self):
        class TransactionalTransport:
            def __init__(self):
                self.sql = []

            def execute(self, sql, parameters=(), max_result_bytes=None):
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
        bridge.transport = TransactionalTransport()

        lsn, rows = bridge.consistent_snapshot("demo.app.orders", ["id"], ["id"], 10, 100, 1 << 20)

        # Conservative boundary: start of the current log page (see boundary_lsn).
        self.assertEqual(lsn, (2 << 32) + (2 << 12))
        self.assertEqual(rows, [{"id": 1}])
        self.assertEqual(
            [sql for sql in bridge.transport.sql if sql.startswith("COMMAND:")][:2],
            ["COMMAND:SET ISOLATION TO REPEATABLE READ", "COMMAND:BEGIN WORK"],
        )
        self.assertEqual(bridge.transport.sql[-1], "COMMAND:COMMIT WORK")

    def test_a_key_that_cannot_be_paged_by_is_read_through_one_cursor(self):
        # A DATETIME, INTERVAL, float or BOOLEAN key has no keyset bound to render. Paging
        # it by position would run a statement a page, and at an isolation that takes no
        # locks a row deleted below the position shifts the rest down, so that the first
        # row not yet read never is. One forward-only cursor reads the table instead, and
        # no statement asks for an order or skips rows.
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
                consumer([{"at": "13:00"}, {"at": "13:01"}])
                consumer([{"at": "13:02"}])

            def execute_command(self, sql):
                self.sql.append(f"COMMAND:{sql}")

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"database": "demo"}
        bridge.config = {"database": "demo"}
        bridge.transport = TransactionalTransport()
        consumed = []
        bridge.consistent_snapshot(
            "demo.app.events",
            ["at"],
            ["at"],
            2,
            100,
            1 << 20,
            datetime_primary_key=True,
            page_consumer=lambda boundary, index, page: consumed.append(page),
            isolation="COMMITTED READ LAST COMMITTED",
        )
        self.assertEqual(consumed, [[{"at": "13:00"}, {"at": "13:01"}], [{"at": "13:02"}]])
        selects = [sql for sql in bridge.transport.sql if sql.startswith("SELECT at FROM")]
        self.assertEqual(selects, ["SELECT at FROM demo:app.events"])
        self.assertFalse(
            [sql for sql in bridge.transport.sql if "SKIP" in sql or "ORDER BY" in sql]
        )

    def test_ansi_snapshot_uses_implicit_transaction(self):
        class AnsiTransport:
            def __init__(self):
                self.commands = []

            def execute(self, sql, parameters=(), max_result_bytes=None):
                if "sysmaster:sysdatabases" in sql:
                    return [{"is_ansi": 1}]
                if "sysmaster:syslogs" in sql:
                    return [{"uniqid": 2, "used": 3}]
                if "FIRST_ROWS" in sql:
                    return []
                return []

            def execute_command(self, sql):
                self.commands.append(sql)

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"database": "demo"}
        bridge.config = {"database": "demo"}
        bridge.transport = AnsiTransport()

        bridge.consistent_snapshot("demo.app.orders", ["id"], ["id"], 10, 100, 0)

        self.assertEqual(
            bridge.transport.commands,
            ["COMMIT WORK", "SET ISOLATION TO REPEATABLE READ", "COMMIT WORK"],
        )

    def test_state_directory_open_retries_transient_permission_errors(self):
        for error_number in (errno.EPERM, errno.EACCES):
            with self.subTest(error_number=error_number), tempfile.TemporaryDirectory() as root:
                real_open = os.open
                attempts = 0

                def transient_open(path, flags, *args, **kwargs):
                    nonlocal attempts
                    attempts += 1
                    if attempts < 3:
                        raise PermissionError(error_number, os.strerror(error_number), path)
                    return real_open(path, flags, *args, **kwargs)

                with (
                    mock.patch.object(informix_module.os, "open", side_effect=transient_open),
                    mock.patch.object(informix_module.time, "sleep"),
                ):
                    descriptor = informix_module._open_state_directory(root, root)
                os.close(descriptor)
                self.assertEqual(attempts, 3)

    def test_a_dropped_mount_fails_the_flow_once_the_retry_cap_is_reached(self):
        """A mount that never returns must fail rather than yield forever.

        Production regression: all 60 flows stalled for 13 minutes with the
        pipeline reporting RUNNING, committing zero-row Delta versions every ~25s
        and logging no ERROR or WARN anywhere in the event log. The only evidence
        was the retry count inside the offset. The dropped-mount yield rides out a
        remount, which is right, but unbounded it makes an infrastructure outage
        indistinguishable from an idle source.
        """

        bridge = FakeBridge()
        connector = self.connector(bridge, **{"dropped.mount.max.retries": "3"})
        checkpoint = _stream_offset()

        with (
            mock.patch.object(
                bridge,
                "read_changes",
                side_effect=OSError(errno.ENOTCONN, "Transport endpoint is not connected"),
            ),
            mock.patch.object(informix_module.time, "sleep"),
        ):
            offset = dict(checkpoint)
            # Below the cap the reader keeps yielding, exactly as before.
            for expected in (1, 2, 3):
                rows, offset = connector.read_table("app.orders", offset, {})
                self.assertEqual(list(rows), [])
                self.assertEqual(offset["dropped_mount_retry_count"], expected)

            # The read that would take the count past the cap fails instead.
            with self.assertRaises(InformixError) as caught:
                connector.read_table("app.orders", offset, {})

        message = str(caught.exception)
        self.assertIn("3 consecutive reads", message)
        self.assertIn("Volume", message)
        # The originating errno must stay reachable for diagnosis.
        self.assertEqual(
            informix_module._dropped_mount_error(caught.exception).errno, errno.ENOTCONN
        )

    def test_a_dropped_mount_is_found_through_a_wrapped_cause(self):
        """The errno can arrive wrapped by an intermediate raise ... from error."""

        wrapped = InformixError("shared state unreachable")
        wrapped.__cause__ = OSError(errno.ENOTCONN, "Transport endpoint is not connected")

        self.assertIsNotNone(informix_module._dropped_mount_error(wrapped))
        self.assertIsNone(informix_module._dropped_mount_error(OSError(errno.EIO, "I/O error")))

    def test_dropped_mount_classification_survives_a_cyclic_cause(self):
        """A self-referential cause chain must not hang the classifier."""

        first = InformixError("a")
        second = InformixError("b")
        first.__cause__ = second
        second.__cause__ = first

        self.assertIsNone(informix_module._dropped_mount_error(first))

    def test_state_directory_open_retries_a_dropped_volume_mount(self):
        """ENOTCONN means the FUSE mount vanished, not that this entry is denied.

        Observed in production: the Volume's mount dropped and 23 flows failed
        simultaneously, every one on the shared-state root, while the mount was
        healthy again moments later. Retrying rides out the blip instead of
        failing every flow in the update.
        """

        with tempfile.TemporaryDirectory() as root:
            real_open = os.open
            attempts = 0

            def dropped_mount(path, flags, *args, **kwargs):
                nonlocal attempts
                attempts += 1
                if attempts < 3:
                    raise OSError(errno.ENOTCONN, "Transport endpoint is not connected", path)
                return real_open(path, flags, *args, **kwargs)

            with (
                mock.patch.object(informix_module.os, "open", side_effect=dropped_mount),
                mock.patch.object(informix_module.time, "sleep"),
            ):
                descriptor = informix_module._open_state_directory(root, root)
            os.close(descriptor)
            self.assertEqual(attempts, 3)

    def test_state_directory_open_does_not_retry_unrelated_error(self):
        with (
            mock.patch.object(
                informix_module.os,
                "open",
                side_effect=OSError(errno.EIO, "I/O failure"),
            ) as opened,
            self.assertRaises(OSError),
        ):
            informix_module._open_state_directory("/tmp/state", "/tmp/state")
        opened.assert_called_once()

    def test_state_directory_permission_error_on_symlink_is_immediate(self):
        with tempfile.TemporaryDirectory() as root:
            target = os.path.join(root, "target")
            link = os.path.join(root, "link")
            os.mkdir(target)
            os.symlink(target, link)
            with (
                mock.patch.object(
                    informix_module.os,
                    "open",
                    side_effect=PermissionError(errno.EPERM, "denied"),
                ) as opened,
                mock.patch.object(informix_module.time, "sleep") as sleep,
                self.assertRaisesRegex(InformixError, "traverses symlink"),
            ):
                informix_module._open_state_directory(link, link)
            opened.assert_called_once()
            sleep.assert_not_called()

    def test_a_state_path_is_normalised_before_it_is_held_to_its_root(self):
        # commonpath keeps "..": a path that climbed out of the root passed, and was walked
        # out of it a part at a time. A root given with a trailing slash refused its own
        # children.
        with tempfile.TemporaryDirectory() as parent:
            root = os.path.join(parent, "staging")
            os.makedirs(os.path.join(root, "a"))
            os.mkdir(os.path.join(parent, "other"))
            climbed = os.path.join(root, "a", "..", "..", "other")
            with self.assertRaisesRegex(InformixError, "escapes"):
                informix_module._open_state_directory(root, climbed)
            os.close(informix_module._open_state_directory(root + os.sep, os.path.join(root, "a")))
            # A file path ending in "..": split before it was normalised, it named the
            # entry ".." of the root's own directory, which is the root's parent.
            with self.assertRaisesRegex(InformixError, "escapes"):
                informix_module._open_state_file(root, os.path.join(root, ".."))

    def test_a_mount_lost_at_the_roots_stat_leaves_no_descriptor_open(self):
        # The root's stat came before the walk's cleanup: a Volume mount that dropped between
        # the open and the stat left the root open.
        with tempfile.TemporaryDirectory() as root:
            for walk in (
                lambda: informix_module._newest_created_entry_mtime(root),
                lambda: informix_module._created_since(root, 0.0),
            ):
                opened, real_open = [], os.open

                def recording_open(*args, **kwargs):
                    opened.append(real_open(*args, **kwargs))
                    return opened[-1]

                with (
                    mock.patch.object(informix_module.os, "open", recording_open),
                    mock.patch.object(
                        informix_module.os,
                        "fstat",
                        side_effect=OSError(errno.ENOTCONN, "Transport endpoint is not connected"),
                    ),
                    self.assertRaises(OSError),
                ):
                    walk()
                self.assertTrue(opened)
                for descriptor in opened:
                    with self.assertRaises(OSError):
                        os.fstat(descriptor)

    def test_a_dropped_mount_under_a_page_serve_plan_is_retried_in_place(self):
        # Planning a page-serve batch reads the boundary page off the Volume mount. Answering
        # a dropped mount with the start offset would end a triggered update early, so the
        # plan is retried in place; a mount that stays down fails the batch with the OSError
        # it is, not wrapped in an InformixError.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 6)]
        # Two pages a batch, so the batch ends mid-snapshot and reads its boundary page.
        options = {"snapshot.page.size": "1", "stream.partitioned.snapshot.pages.per.batch": "2"}
        connector = self._partitioned_connector(bridge, **options)
        first = connector.latest_offset("app.orders", {}, {})
        expected = connector.latest_offset("app.orders", {}, first)
        dropped = OSError(errno.ENOTCONN, "Transport endpoint is not connected")
        real_open = informix_module._open_state_file
        failures = [dropped, dropped]

        def flaky(*args, **kwargs):
            if failures:
                raise failures.pop()
            return real_open(*args, **kwargs)

        sleep, slept = _sleeps_of_this_thread()
        with (
            mock.patch.object(informix_module, "_open_state_file", side_effect=flaky),
            mock.patch.object(informix_module.time, "sleep", side_effect=sleep),
        ):
            self.assertEqual(connector.latest_offset("app.orders", {}, first), expected)
        self.assertEqual(len(slept), 2)

        with (
            mock.patch.object(informix_module, "_open_state_file", side_effect=dropped) as opens,
            mock.patch.object(informix_module.time, "sleep"),
            self.assertRaises(OSError) as raised,
        ):
            connector.latest_offset("app.orders", {}, first)
        self.assertIs(raised.exception, dropped)
        self.assertEqual(opens.call_count, informix_module._TRANSIENT_VOLUME_IN_PROCESS_ATTEMPTS)

    def test_the_first_read_after_restore_leaves_sparks_offset_as_it_was(self):
        # The read strips handoff_seeded from the offset it returns. The start it was given
        # is Spark's and keys the partition cache, so it keeps the marker, and get_partitions
        # finds the rows latest_offset read instead of replaying them.
        bridge = FakeBridge()
        bridge.changes = [{"op": "TIMEOUT", "lsn": 95}]
        connector = self._partitioned_connector(bridge)
        start = dict(_stream_offset(), handoff_seeded=True)
        given = json.loads(json.dumps(start))

        with mock.patch.object(connector, "_drop_orphaned_handoff_tokens") as drop:
            end = connector.latest_offset("app.orders", {}, start)

        drop.assert_called_once()
        self.assertEqual(start, given)
        self.assertNotIn("handoff_seeded", end)
        with mock.patch.object(
            connector, "_replay_embedded_range", side_effect=AssertionError("replayed")
        ):
            connector.get_partitions("app.orders", {}, start, end)

    def test_a_spilled_transaction_is_served_from_its_pages_as_the_same_rows(self):
        # A transaction whose changes went to staged pages (a SPILLED record per table)
        # yields the rows the same changes held in memory yield: on the simple reader,
        # upserts and deletes alike, and from executors on the partitioned one, after a
        # re-plan too. It is a batch of its own, so a transaction ahead of it goes first.
        bridge = FakeBridge()
        connector = self.connector(bridge, registration_scope="spill-simple")
        table = connector._table("app.orders", {})

        def change(op, lsn, key, value):
            row = {"id": key, "value": value}
            return {"op": op, "tx_id": 7, "lsn": lsn, "table": table.identity, "row": row}

        changes = [
            change("INSERT", 102, 10, "a"),
            change("INSERT", 103, 11, "b"),
            change("BEFORE_UPDATE", 104, 10, "a"),
            change("AFTER_UPDATE", 105, 10, "c"),
            change("DELETE", 106, 11, "b"),
            change("INSERT", 107, 12, "d"),
        ]
        begin = {"op": "BEGIN", "tx_id": 7, "lsn": 101}
        commit = {"op": "COMMIT", "tx_id": 7, "lsn": 110, "timestamp": 1_700_000_100}
        ahead = [
            {"op": "BEGIN", "tx_id": 6, "lsn": 95},
            {"op": "INSERT", "tx_id": 6, "lsn": 96, "row": {"id": 20, "value": "e"}},
            {"op": "COMMIT", "tx_id": 6, "lsn": 97},
        ]

        def read(start, *, deletes=False):
            reader = connector.read_table_deletes if deletes else connector.read_table
            rows, end = reader("app.orders", start, {})
            return list(rows), end

        _, checkpoint = connector.read_table("app.orders", {}, {})
        bridge.changes = [begin, *changes, commit]
        expected, expected_end = read(checkpoint)
        expected_deletes, _ = read(checkpoint, deletes=True)
        self.assertEqual([row["_informix_op"] for row in expected], ["c", "c", "u", "c"])
        self.assertEqual([row["id"] for row in expected_deletes], [11])

        with mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2):
            spill = connector._cdc_spill([informix_module._capture_descriptor(table)])
            spill.start(7, 101, changes[:3])
            for record in changes[3:]:
                spill.add(record)
            spilled = spill.finish(7)
        self.assertEqual([part["pages"] for part in spilled], [3])
        bridge.changes = [begin, *spilled, commit]
        self.assertEqual(read(checkpoint), (expected, expected_end))
        self.assertEqual(read(checkpoint, deletes=True)[0], expected_deletes)

        partitioned = self._partitioned_connector(bridge, registration_scope="spill-partitioned")
        bridge.changes = []
        start = self._drive_partitioned_snapshot(partitioned)[1][-1]
        bridge.changes = [*ahead, begin, *spilled, commit]

        def batch(start):
            end = partitioned.latest_offset("app.orders", {}, start)
            parts = json.loads(json.dumps(partitioned.get_partitions("app.orders", {}, start, end)))
            rows = [
                row for part in parts for row in partitioned.read_partition("app.orders", part, {})
            ]
            return end, parts, rows

        after_ahead, parts, rows = batch(start)
        self.assertEqual([part["kind"] for part in parts], ["embedded"])
        self.assertEqual([row["id"] for row in rows], [20])
        end, parts, rows = batch(after_ahead)
        self.assertEqual([part["kind"] for part in parts], ["spill"] * 3)
        self.assertEqual(rows, expected)
        self.assertEqual(end["commit_lsn"], expected_end["commit_lsn"])
        # A re-plan with the driver's cache gone reads the transaction again, as pages.
        partitioned._partition_embedded_rows.clear()
        replanned = partitioned.get_partitions("app.orders", {}, after_ahead, end)
        self.assertEqual(json.loads(json.dumps(replanned)), parts)
        # An executor shapes the delete channel from the same pages.
        deleted = [
            row
            for part in parts
            for row in partitioned.read_partition(
                "app.orders", {**part, "deletes": True, "tombstones": False}, {}
            )
        ]
        self.assertEqual(deleted, expected_deletes)

    def test_a_spilled_savepoint_rollback_drops_the_changes_it_covers(self):
        # A DISCARD drops what it covers both on pages already written and in memory;
        # changes after it are kept.
        connector = self.connector(FakeBridge(), registration_scope="spill-discard")
        table = connector._table("app.orders", {})

        def insert(lsn, key):
            row = {"id": key, "value": "v"}
            return {"op": "INSERT", "tx_id": 7, "lsn": lsn, "table": table.identity, "row": row}

        with mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2):
            spill = connector._cdc_spill([informix_module._capture_descriptor(table)])
            spill.start(7, 101, [insert(102, 1), insert(103, 2)])
            spill.add(insert(104, 3))
            spill.discard(7, 103)
            spill.add(insert(105, 4))
            parts = spill.finish(7)
        tx = informix_module.CommittedTransaction(7, 101, 110, 110, (), None, tuple(parts))
        rows = informix_module._SpilledRows(
            connector._stream_staged_page_for,
            parts,
            tx,
            table,
            {},
            deletes=False,
            tombstones=False,
            encoding="latin-1",
        )
        self.assertEqual([row["id"] for row in rows], [1, 4])

    def test_a_dropped_mount_does_not_fail_a_spill_written_over_rest(self):
        # Before each spilled page the writer asks the mount whether the other channel wrote
        # it already. Under REST staging, which writes the page without the mount, a dropped
        # mount failed the shard's poll there; the page is written instead. Over the mount
        # the drop still fails the poll, for the read's mount retry.
        connector = self.connector(FakeBridge(), registration_scope="spill-rest")
        table = connector._table("app.orders", {})
        capture = informix_module._capture_descriptor(table)
        changes = [
            {"op": "INSERT", "tx_id": 7, "lsn": 102 + i, "table": table.identity, "row": {"id": i}}
            for i in range(5)
        ]
        dropped = OSError(errno.ENOTCONN, "Transport endpoint is not connected")
        for transport in (object(), None):
            with self.subTest(rest=transport is not None):
                publish = mock.Mock()
                with (
                    mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2),
                    mock.patch.object(connector, "_publish_snapshot_stage_page", publish),
                    mock.patch.object(connector, "_staging_transport", return_value=transport),
                    mock.patch.object(informix_module, "_is_path", side_effect=dropped),
                ):
                    writer = connector._cdc_spill([capture])
                    if transport is None:
                        with self.assertRaises(OSError):
                            writer.start(7, 101, changes)
                        continue
                    writer.start(7, 101, changes)
                    writer.finish(7)
                self.assertEqual(publish.call_count, 3)

    def test_spilled_pages_are_named_by_pipeline_and_first_change(self):
        # A pipeline's updates share one spill scope, so a later update reading a transaction
        # again finds the pages an earlier one wrote; a scope outside a pipeline stays as it
        # is. A transaction at a position a reinitialized log reuses names other pages.
        pipeline = "f80dd5fb-882f-4690-942e-a1eeaf09335e"
        scope = informix_module._spill_scope(f"{pipeline}_@_89b3d55b-001f-44ce-9769-4b2548af1f9b")
        self.assertEqual(scope, pipeline.replace("-", ""))
        self.assertEqual(
            informix_module._spill_scope(f"{pipeline}_@_0cfb5486-66ba-481c-b708-69e8d1512858"),
            scope,
        )
        self.assertEqual(informix_module._spill_scope("a" * 32), "a" * 32)
        self.assertIsNone(informix_module._spill_scope("not a scope"))
        self.assertIsNone(informix_module._spill_scope(None))
        change = {"op": "INSERT", "lsn": 101, "row": {"id": 1}}
        self.assertNotEqual(
            informix_module._spill_run("layout", 100, 7, change),
            informix_module._spill_run("layout", 100, 7, {**change, "row": {"id": 2}}),
        )

    def test_a_poll_deletes_the_pages_it_wrote_after_its_run_finished(self):
        # A poll asks at its first page whether a run is finished. When the last channel
        # finishes the run and deletes its pages while the poll is still writing, the pages
        # the poll writes after that have no reader: at the COMMIT it finds the run finished
        # and deletes them. A run still unfinished at the COMMIT keeps its pages.
        connector = self.connector(FakeBridge(), registration_scope="spill-late")
        table = connector._table("app.orders", {})
        changes = [
            {"op": "INSERT", "tx_id": 7, "lsn": 102 + i, "table": table.identity, "row": {"id": i}}
            for i in range(4)
        ]
        _, kept, _ = self._spilled_run(
            connector,
            table,
            [{**change, "row": {"id": change["lsn"]}} for change in changes],
            commit=110,
        )
        scope = informix_module._spill_scope(connector._registration_scope)
        with mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2):
            writer = connector._cdc_spill([informix_module._capture_descriptor(table)])
            writer.start(7, 101, changes[:2])
            run = informix_module._spill_run(writer._layouts[table.identity], 101, 7, changes[0])
            path = os.path.join(
                connector._snapshot_stage_namespace_for(
                    table.native_identity, scope, informix_module._CDC_SPILL_SCHEMA
                ),
                "runs",
                run,
            )
            self.assertEqual(os.listdir(path), ["page-00000000"])
            # The last channel finishes the run and deletes its pages.
            informix_module.merge_spill_run(
                connector._lakebase_connection(),
                connector._lakebase_state_namespace(),
                connector._spill_run_key(table.native_identity, scope, run),
                {
                    "run": run,
                    "done": {"upsert": True, "delete": True},
                    "required": ["upsert", "delete"],
                },
            )
            shutil.rmtree(path)
            for change in changes[2:]:
                writer.add(change)
            self.assertEqual(os.listdir(path), ["page-00000001"])
            writer.finish(7, 110)
        self._flush_snapshot_cleanup(connector)
        self.assertFalse(os.path.exists(path))
        self.assertTrue(os.path.isdir(kept))

    def test_an_expired_run_record_takes_its_stale_pages_with_it(self):
        # The listing expires a table's records older than the staging retention, under every
        # scope; a run's pages go with its record once they are as old, so no page outlives
        # the record that names it. Pages written since keep their run.
        connector = self.connector(FakeBridge(), registration_scope="spill-expired")
        table = connector._table("app.orders", {})
        changes = [
            {"op": "INSERT", "tx_id": 7, "lsn": 102 + i, "table": table.identity, "row": {"id": i}}
            for i in range(3)
        ]
        _, stale, _ = self._spilled_run(connector, table, changes)
        _, fresh, _ = self._spilled_run(
            connector, table, [{**change, "row": {"id": change["lsn"]}} for change in changes]
        )
        retention = connector._snapshot_staging_retention_seconds
        self._lakebase.database.advance(retention + 1)
        old = time.time() - retention - 10
        for directory, _, files in os.walk(stale):
            for name in files:
                os.utime(os.path.join(directory, name), (old, old))
        later = self.connector(FakeBridge(), registration_scope="spill-expired")
        later._settle_spilled_runs(table, {"commit_lsn": "50", "begin_lsn": "50"}, {}, False)
        self._flush_snapshot_cleanup(later)
        self.assertFalse(os.path.exists(stale))
        self.assertTrue(os.path.isdir(fresh))

    def test_a_replay_whose_first_read_went_idle_keeps_a_spilled_batch_on_its_pages(self):
        # A replay that reads more than once returns a spilled transaction from its last read
        # as pages, not rows chained onto the empty reads before it, so get_partitions does
        # not shape every change on the driver.
        table = Table.parse(_table(), "demo")
        tx = informix_module.CommittedTransaction(7, 106, 110, 110, (), None, ())
        spilled = informix_module._SpilledRows(
            lambda *args: None, [], tx, table, {}, deletes=False, tombstones=False, encoding="x"
        )
        # An idle read returns iter([]), as _read_stream does.
        self.assertIs(self._replay_idle_then(iter([]), spilled), spilled)

    def test_a_replay_whose_first_read_returned_rows_chains_them_before_a_spilled_batch(self):
        # Rows from an earlier read are served with the spilled batch, whether that read
        # reports its size (a list iterator) or not (a generator, which may hold rows).
        table = Table.parse(_table(), "demo")
        tx = informix_module.CommittedTransaction(7, 106, 110, 110, (), None, ())
        spilled = informix_module._SpilledRows(
            lambda *args: None, [], tx, table, {}, deletes=False, tombstones=False, encoding="x"
        )
        row = {"id": 1}
        for earlier in (iter([row]), (item for item in [row])):
            with self.subTest(earlier=type(earlier).__name__):
                records = self._replay_idle_then(earlier, spilled)
                self.assertIsNot(records, spilled)
                self.assertEqual(list(records), [row])

    def test_post_ddl_transaction_replays_from_retained_checkpoint(self):
        bridge = FakeBridge()
        _, checkpoint = self.connector(bridge).read_table("app.orders", {}, {})
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 120
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 8, "lsn": 121},
            {
                "op": "INSERT",
                "tx_id": 8,
                "lsn": 122,
                "row": {"id": 4, "value": "d", "added": 9},
            },
            {"op": "COMMIT", "tx_id": 8, "lsn": 123},
        ]
        connector = self.connector(bridge)

        rows, end = connector.read_table("app.orders", checkpoint, {})
        self.assertEqual(list(rows)[0]["added"], 9)
        self.assertEqual(end["commit_lsn"], "123")
        capture, start_lsn = bridge.change_reads[-1]
        self.assertEqual(capture[0]["columns"], ["id", "value", "added"])
        self.assertEqual(start_lsn, int(checkpoint["begin_lsn"]))

    def test_transaction_spanning_observed_schema_change_uses_successor_projection(self):
        bridge = FakeBridge()
        _, checkpoint = self.connector(bridge).read_table("app.orders", {}, {})
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 120
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 9, "lsn": 119},
            {"op": "INSERT", "tx_id": 9, "lsn": 121, "row": {"id": 5, "value": "e"}},
            {"op": "COMMIT", "tx_id": 9, "lsn": 123},
        ]

        rows, end = self.connector(bridge).read_table("app.orders", checkpoint, {})

        self.assertNotIn("added", list(rows)[0])
        self.assertEqual(end["commit_lsn"], "123")

    def test_a_change_missing_its_image_fails_under_a_row_filter_as_without_one(self):
        # A filter is evaluated on a change's images, but a missing one is a broken record,
        # not one outside the filter: the change fails as it would with no filter set.
        connector = self.connector(FakeBridge())
        table = connector._table("app.orders", {})
        filtered = connector._table("app.orders", {"row_filter": "id > 0"})
        self.assertIsNotNone(informix_module._row_filter_predicate(filtered))
        transaction = informix_module.CommittedTransaction
        cases = (
            ("DELETE", {"op": "DELETE", "lsn": 101}, True, "no before image"),
            ("INSERT", {"op": "INSERT", "lsn": 101}, False, "image"),
            (
                "UPDATE",
                {"op": "UPDATE", "lsn": 101, "before": {"id": 1, "value": "a"}},
                False,
                "image",
            ),
        )
        for name, record, deletes, message in cases:
            with self.subTest(operation=name):
                record = dict(record, table="demo:app.orders", tx_id=7)
                tx = transaction(7, 100, 102, 100, (record,))
                for layout in (table, filtered):
                    with self.assertRaisesRegex(InformixError, message):
                        informix_module._project_transaction(tx, layout, deletes)

    def test_interleaved_transaction_recovery_is_atomic(self):
        early_record = {"op": "INSERT", "tx_id": 1, "lsn": 101, "row": {"id": 1}}
        transaction = CommittedTransaction(1, 100, 110, 110, (early_record,))
        checkpoint = _stream_offset(104)
        checkpoint["begin_lsn"] = "100"

        recovered = _recover([transaction], checkpoint)

        self.assertEqual(recovered, [transaction])
        self.assertEqual(recovered[0].records, (early_record,))

    def test_insert_update_delete_pk_change_rollback_discard_and_controls(self):
        bridge = FakeBridge()
        bridge.now = 200
        bridge.changes = [
            {"op": "METADATA"},
            {"op": "TIMEOUT", "lsn": 89},
            {"op": "BEGIN", "tx_id": 1, "lsn": 100},
            {"op": "INSERT", "tx_id": 1, "lsn": 101, "row": {"id": 1, "value": "a"}},
            {"op": "BEFORE_UPDATE", "tx_id": 1, "lsn": 102, "row": {"id": 1, "value": "a"}},
            {"op": "AFTER_UPDATE", "tx_id": 1, "lsn": 103, "row": {"id": 2, "value": "b"}},
            {"op": "DELETE", "tx_id": 1, "lsn": 104, "row": {"id": 2, "value": "b"}},
            {"op": "COMMIT", "tx_id": 1, "lsn": 110},
            {"op": "BEGIN", "tx_id": 2, "lsn": 120},
            {"op": "INSERT", "tx_id": 2, "lsn": 121, "row": {"id": 9, "value": "x"}},
            {"op": "DISCARD", "tx_id": 2, "lsn": 121},
            {"op": "COMMIT", "tx_id": 2, "lsn": 122},
            {"op": "BEGIN", "tx_id": 3, "lsn": 130},
            {"op": "INSERT", "tx_id": 3, "lsn": 131, "row": {"id": 8, "value": "x"}},
            {"op": "ROLLBACK", "tx_id": 3, "lsn": 132},
        ]
        connector = self.connector(bridge)
        changes, _ = connector.read_table("app.orders", _stream_offset(), {})
        self.assertEqual(
            [(row["id"], row["_informix_op"]) for row in changes], [(1, "c"), (2, "u")]
        )
        deletes, _ = connector.read_table_deletes("app.orders", _stream_offset(), {})
        self.assertEqual([row["id"] for row in deletes], [1, 2])

    def test_incomplete_transaction_emits_nothing_and_does_not_advance(self):
        bridge = FakeBridge()
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 100},
            {"op": "INSERT", "tx_id": 7, "lsn": 101, "row": {"id": 1, "value": "pending"}},
        ]
        start = _stream_offset()
        connector = self.connector(bridge)

        changes, end = connector.read_table("app.orders", start, {})

        self.assertEqual(list(changes), [])
        self.assertEqual(end, start)

    def test_an_open_transaction_keeps_an_idle_triggered_read_at_its_begin(self):
        open_tx = [
            {"op": "BEGIN", "tx_id": 9, "lsn": 110},
            {"op": "INSERT", "tx_id": 9, "lsn": 111, "row": {"id": 3, "value": "c"}},
            {"op": "TIMEOUT", "lsn": 120},
        ]
        bridge = self._PollBridge({100: open_tx})
        bridge.now = 150
        connector = self.connector(bridge)
        connector.prepare_for_trigger_available_now()
        start = _stream_offset(100)
        rows, end = connector.read_table("app.orders", start, {})
        self.assertEqual(list(rows), [])
        self.assertEqual((end["commit_lsn"], end["begin_lsn"]), ("100", "100"))

    def test_a_continuous_read_keeps_its_checkpoint_on_an_idle_poll(self):
        bridge = self._PollBridge({100: [{"op": "TIMEOUT", "lsn": 120}]})
        bridge.now = 150
        connector = self.connector(bridge)
        start = _stream_offset(100)
        rows, end = connector.read_table("app.orders", start, {})
        self.assertEqual(list(rows), [])
        self.assertEqual(end["commit_lsn"], "100")

    def test_an_own_start_mid_transaction_starts_again_below_its_commit(self):
        # A transaction open across the position made its begin_lsn the lowest: a start
        # at 200, above that begin and below the position's commit at 550, read as one not
        # below the position, so the reader read on from it; reading on drops what
        # committed by 550, and the deletes from 200 up to the own start were lost.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        _, seeded = self._own_start_sent_back(bridge, reader, 200)
        open_across = dict(seeded, commit_lsn="550", change_lsn="550", begin_lsn="100")
        bridge.now = 600

        with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
            _, again = reader(4).read_table_deletes("app.orders", open_across, {})

        self.assertIn("went on from a checkpoint", "\n".join(logs.output))
        self.assertEqual(again["commit_lsn"], "200")
