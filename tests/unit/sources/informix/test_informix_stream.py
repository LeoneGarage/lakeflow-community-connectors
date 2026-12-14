"""Tests of informix_stream.py.

The CDC stream: spills, shared sessions, snapshot drain workers and stream batches.
"""

from __future__ import annotations

import hashlib
import os
import struct
import tempfile
import threading
import time
import types
import unittest
from unittest import mock

from informix_test_support import (
    ConnectionCapacityUnavailable,
    FakeBridge,
    FakeCdcTransport,
    InformixError,
    InformixLakeflowConnect,
    LakeflowContractCase,
    PurePythonInformixBridge,
    RecordParser,
    SqliTransportError,
    _committed_transactions,
    _drain_snapshots_inline,
    _no_warnings_from_this_thread,
    _OfflineLakebase,
    _read_cdc_directly,
    _stream_offset,
    _table,
    informix_module,
)


class StreamContractTests(LakeflowContractCase):
    """The contract suite's tests of stream: run against the in-memory bridge."""

    def test_a_poll_stopped_at_its_record_budget_leaves_a_partial_frame_for_the_next(self):
        # cdc.max.records ends a poll at the first read that leaves every transaction
        # complete. That read can stop inside the next record; the poll returns what it
        # completed, and the next one replays the rest from the checkpoint. A read that
        # ends inside a frame for any other reason still fails.
        def frame(kind, header):
            return struct.pack(">IIII", 16 + len(header), 0, 0, kind) + header

        def begin(lsn, tx_id):
            return frame(1, struct.pack(">Qiqi", lsn, tx_id, 1_700_000_000, 0))

        def commit(lsn, tx_id):
            return frame(2, struct.pack(">Qiq", lsn, tx_id, 1_700_000_000))

        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }
        following = begin(300, 8)

        def poll(chunks, max_records):
            bridge = object.__new__(PurePythonInformixBridge)
            bridge.options = {}
            bridge.transport = FakeCdcTransport(chunks)
            return bridge.read_changes([capture], 90, 1, max_records)

        records = poll([begin(100, 7) + commit(200, 7) + following[:7]], 2)
        self.assertEqual([(r["op"], r["lsn"]) for r in records], [("BEGIN", 100), ("COMMIT", 200)])
        # Short of the budget, the loop reads on and reassembles the split frame.
        records = poll(
            [begin(100, 7) + commit(200, 7) + following[:7], following[7:] + commit(400, 8)], 10
        )
        self.assertEqual([r["lsn"] for r in records], [100, 200, 300, 400])
        # The source stops sending inside a frame before the budget is reached.
        with self.assertRaisesRegex(InformixError, "incomplete native frame"):
            poll([begin(100, 7) + commit(200, 7) + following[:7]], 10)
        # The budget is reached, but a transaction is still open when the read ends.
        with self.assertRaisesRegex(InformixError, "incomplete native frame"):
            poll([begin(100, 7) + commit(200, 7) + following + commit(400, 8)[:7]], 2)

    def test_a_spill_run_is_named_by_the_string_null_byte_it_was_decoded_under(self):
        # Decoded before it is spilled: a restart under another mode took up the pages of
        # the first, its NULLs in place of the strings.
        layouts = []
        for mode in ("null", "keep"):
            connector = self.connector(FakeBridge(), **{"string.null.byte": mode})
            spill = connector._cdc_spill([self._ORDERS_CAPTURE])
            layouts.append(spill._layouts)
        self.assertNotEqual(layouts[0], layouts[1])

    def test_daemon_readers_do_not_keep_the_backlog_rank_of_the_read_that_started_them(self):
        connector = self.connector(FakeBridge(), shared_cdc=True)
        with connector._capacity_attempt({"backlog_rank": 3}):
            self.assertEqual(connector._call_state().attempt_rank, 3)
            for factory in (
                connector._shared_cdc_reader_factory(),
                connector._snapshot_drain_reader_factory(),
            ):
                self.assertEqual(getattr(factory()._call_state(), "attempt_rank", 0), 0)

    def test_cdc_stream_accepts_interleaved_lsn_order_and_sorts_by_commit(self):
        records = [
            {"op": "BEGIN", "tx_id": 1, "lsn": 10},
            {"op": "BEGIN", "tx_id": 2, "lsn": 20},
            {"op": "INSERT", "tx_id": 2, "lsn": 40, "row": {"id": 2}},
            {"op": "INSERT", "tx_id": 1, "lsn": 30, "row": {"id": 1}},
            {"op": "COMMIT", "tx_id": 2, "lsn": 60},
            {"op": "COMMIT", "tx_id": 1, "lsn": 50},
        ]
        transactions = _committed_transactions(records)

        self.assertEqual([tx.tx_id for tx in transactions], [1, 2])
        self.assertEqual([tx.commit_lsn for tx in transactions], [50, 60])

    def test_a_new_reader_finishes_the_spilled_runs_it_finds_in_lakebase(self):
        # A reader started after the batch (a later update's) lists the table's runs from
        # Lakebase and finishes each once its commit LSN reaches the commit the poll recorded.
        # An append-only table has no delete channel, so its upsert channel alone deletes.
        connector = self.connector(FakeBridge(), registration_scope="spill-listed")
        table = connector._table("app.orders", {})
        changes = [
            {"op": "INSERT", "tx_id": 7, "lsn": 102 + i, "table": table.identity, "row": {"id": i}}
            for i in range(3)
        ]
        # A run another pipeline recorded past the staging retention expires with the listing.
        gone = connector._spill_run_key(table.native_identity, "0" * 32, "layout-1-2-abc")
        informix_module.merge_spill_run(
            connector._lakebase_connection(),
            connector._lakebase_state_namespace(),
            gone,
            {"run": "layout-1-2-abc", "begin_lsn": "1", "done": {"upsert": True}, "required": []},
        )
        self._lakebase.database.advance(connector._snapshot_staging_retention_seconds + 1)
        _, run, key = self._spilled_run(connector, table, changes, commit=110)
        later = self.connector(FakeBridge(), registration_scope="spill-listed")

        def settle(commit):
            checkpoint = {"commit_lsn": str(commit), "begin_lsn": str(commit)}
            later._settle_spilled_runs(table, checkpoint, {}, False)
            self._flush_snapshot_cleanup(later)
            return os.path.isdir(run)

        with (
            mock.patch.object(later, "_append_only_table", return_value=True),
            mock.patch.object(
                informix_module, "list_spill_runs", wraps=informix_module.list_spill_runs
            ) as listed,
        ):
            self.assertTrue(settle(100))
            self.assertTrue(settle(109))
            self.assertFalse(settle(110))
        self.assertEqual(listed.call_count, 1)
        self.assertEqual(self._spill_record(later, key)["done"], {"upsert": True})
        self.assertIsNone(self._spill_record(later, gone))

    def test_a_channel_finishing_a_run_records_the_commit_the_poll_failed_to(self):
        # A poll records a spilled run's commit in Lakebase best-effort. When that write
        # failed, the channel that served the run finished it, by the commit it served,
        # without recording it: the other channel's later reader found no commit and left
        # the run, and its pages, for the retention sweep.
        connector = self.connector(FakeBridge(), registration_scope="spill-commit-lost")
        table = connector._table("app.orders", {})
        changes = [
            {"op": "INSERT", "tx_id": 7, "lsn": 102 + i, "table": table.identity, "row": {"id": i}}
            for i in range(3)
        ]
        with mock.patch.object(
            informix_module, "merge_spill_run", side_effect=OSError("Lakebase unreachable")
        ):
            part, _, key = self._spilled_run(connector, table, changes, commit=110)
        self.assertNotIn("commit_lsn", self._spill_record(connector, key))
        connector._note_spilled_runs(
            [part], informix_module.CommittedTransaction(7, 101, 110, 101, ()), False
        )
        checkpoint = {"commit_lsn": "110", "begin_lsn": "110"}
        connector._settle_spilled_runs(table, checkpoint, {}, False)
        self.assertEqual(self._spill_record(connector, key)["commit_lsn"], "110")

        deletes = self.connector(FakeBridge(), registration_scope="spill-commit-lost")
        deletes._settle_spilled_runs(table, checkpoint, {}, True)
        self.assertEqual(self._spill_record(deletes, key)["done"], {"upsert": True, "delete": True})

    def test_a_run_both_channels_finished_is_written_again_when_they_start_below_it(self):
        # Finished by both channels, a run's pages go and its record stays, so a poll that
        # reads its transaction again writes none. A full refresh from an older extract, or a
        # delete reader sent back below a full refresh's own start, served it again: no page
        # was there (221) until the record expired, four days on.
        connector = self.connector(FakeBridge(), registration_scope="spill-rewind")
        table = connector._table("app.orders", {})
        changes = [
            {"op": "INSERT", "tx_id": 7, "lsn": 102 + i, "table": table.identity, "row": {"id": i}}
            for i in range(3)
        ]
        part, run, key = self._spilled_run(connector, table, changes, commit=110)
        tx = informix_module.CommittedTransaction(7, 101, 110, 101, ())
        checkpoint = {"commit_lsn": "110", "begin_lsn": "110"}
        for deletes in (False, True):
            connector._note_spilled_runs([part], tx, deletes)
            connector._settle_spilled_runs(table, checkpoint, {}, deletes)
        self._flush_snapshot_cleanup(connector)
        self.assertFalse(os.path.isdir(run))
        self.assertEqual(
            self._spill_record(connector, key)["done"], {"upsert": True, "delete": True}
        )
        # A run above the new start is the channels' to read again; one below it is not.
        below = connector._spill_run_key(table.native_identity, part["pipeline_scope"], "x-1-2-y")
        informix_module.merge_spill_run(
            connector._lakebase_connection(),
            connector._lakebase_state_namespace(),
            below,
            {"run": "x-1-2-y", "begin_lsn": "50", "commit_lsn": "60", "done": {"upsert": True}},
        )
        with mock.patch.object(
            connector, "_reset_spilled_runs", wraps=connector._reset_spilled_runs
        ) as reset:
            connector._publish_snapshot_boundary(
                table, "5" * 32, 100, 100, connector._pipeline_scope()
            )
        reset.assert_called_once_with(table, ["upsert", "delete"], 100)
        self.assertEqual(self._spill_record(connector, key)["done"], {})
        self.assertEqual(self._spill_record(connector, below)["done"], {"upsert": True})
        _, written, _ = self._spilled_run(connector, table, changes, commit=110)
        self.assertTrue(os.path.isdir(written))

    def test_a_queued_page_delete_keeps_a_run_reset_before_it_ran(self):
        # Finished by both channels, a run's pages are deleted on the cleanup pool, behind
        # whatever else is queued there. A reset before that delete ran, and a poll of the
        # transaction again, found its pages still there and wrote none; the delete then
        # took them, and the read of the run found none (221). The delete checks the run
        # is still finished as it goes.
        connector = self.connector(FakeBridge(), registration_scope="spill-queued")
        table = connector._table("app.orders", {})
        changes = [
            {"op": "INSERT", "tx_id": 7, "lsn": 102 + i, "table": table.identity, "row": {"id": i}}
            for i in range(3)
        ]
        part, run, key = self._spilled_run(connector, table, changes, commit=110)
        tx = informix_module.CommittedTransaction(7, 101, 110, 101, ())
        checkpoint = {"commit_lsn": "110", "begin_lsn": "110"}
        queued = []
        pool = types.SimpleNamespace(submit=lambda fn, *args: queued.append((fn, args)))
        with mock.patch.object(connector, "_snapshot_cleanup_executor", return_value=pool):
            for deletes in (False, True):
                connector._note_spilled_runs([part], tx, deletes)
                connector._settle_spilled_runs(table, checkpoint, {}, deletes)
            self.assertEqual(len(queued), 1)
            connector._reset_spilled_runs(table, ["upsert", "delete"], 100)
            _, written, _ = self._spilled_run(connector, table, changes, commit=110)
            self.assertEqual(written, run)
            pages = sorted(os.listdir(run))

            for fn, args in queued:
                fn(*args)

        self.assertEqual(sorted(os.listdir(run)), pages)

    def test_a_read_begun_before_a_reset_does_not_mark_the_run_done_again(self):
        # A new snapshot below the delete reader's checkpoint takes its finished marks off
        # the runs above it. A delete read already under way from the old checkpoint settled
        # after that and put its mark back: once the upsert channel finished the run too, its
        # pages went, and the read that started again below the run found none (221).
        connector = self.connector(
            FakeBridge(), registration_scope="spill-straddle", **{"cdc.spill.records": "2"}
        )
        table = connector._table("app.orders", {})
        _, key = self._polled_run(connector, table, {"op": "COMMIT", "tx_id": 7, "lsn": 400})
        checkpoint = {"commit_lsn": "500", "begin_lsn": "500"}
        context = connector._call_state()

        context.read_started = time.monotonic()  # the delete read begins
        connector._publish_snapshot_boundary(table, "7" * 32, 200, 200, connector._pipeline_scope())
        with mock.patch.object(informix_module, "_CDC_SPILL_LIST_SECONDS", 0):
            connector._settle_spilled_runs(table, checkpoint, {}, True)
        self.assertNotIn("delete", self._spill_record(connector, key).get("done") or {})

        # A read begun well after the reset marks it as before.
        self._lakebase.database.advance(60.0)
        context.read_started = time.monotonic()
        with mock.patch.object(informix_module, "_CDC_SPILL_LIST_SECONDS", 0):
            connector._settle_spilled_runs(table, checkpoint, {}, True)
        context.read_started = None
        self.assertEqual(self._spill_record(connector, key)["done"], {"delete": True})

    def test_a_marks_read_age_is_taken_as_each_statement_goes_out(self):
        # Taken once before the runs were marked, the age went stale as they were: one mark
        # after a slow one, or after a reconnect's backoff, told Lakebase the read began
        # later than it did, and a reset since then no longer refused it.
        connector = self.connector(
            FakeBridge(), registration_scope="spill-age", **{"cdc.spill.records": "2"}
        )
        table = connector._table("app.orders", {})
        scope = informix_module._spill_scope(connector._registration_scope)
        for run in ("a-1-2-000000000001", "a-1-2-000000000002"):
            informix_module.merge_spill_run(
                connector._lakebase_connection(),
                connector._lakebase_state_namespace(),
                connector._spill_run_key(table.native_identity, scope, run),
                {"run": run, "begin_lsn": "50", "commit_lsn": "60"},
            )
        ages = []
        real = informix_module.merge_spill_run

        def slow(connection, namespace, key, record, since=None):
            ages.append(since)
            time.sleep(0.3)
            return real(connection, namespace, key, record, since)

        connector._call_state().read_started = time.monotonic()
        with (
            mock.patch.object(informix_module, "merge_spill_run", side_effect=slow),
            mock.patch.object(informix_module, "_CDC_SPILL_LIST_SECONDS", 0),
        ):
            checkpoint = {"commit_lsn": "100", "begin_lsn": "100"}
            connector._settle_spilled_runs(table, checkpoint, {}, True)
        connector._call_state().read_started = None
        self.assertEqual(len(ages), 2)
        self.assertGreaterEqual(ages[1] - ages[0], 0.25)

    def test_a_reset_takes_a_run_whose_commit_was_never_recorded(self):
        # Its commit is written by the poll that saw it, best effort: a run with none, begun
        # at or below the new start, was neither taken off nor stamped, and a read begun
        # before the reset marked it done again from its old checkpoint.
        connector = self.connector(
            FakeBridge(), registration_scope="spill-uncommitted", **{"cdc.spill.records": "2"}
        )
        table = connector._table("app.orders", {})
        scope = informix_module._spill_scope(connector._registration_scope)
        key = connector._spill_run_key(table.native_identity, scope, "a-1-2-000000000003")
        informix_module.merge_spill_run(
            connector._lakebase_connection(),
            connector._lakebase_state_namespace(),
            key,
            {"run": "a-1-2-000000000003", "begin_lsn": "90", "done": {"delete": True}},
        )
        connector._reset_spilled_runs(table, ["delete"], 100)
        record = self._spill_record(connector, key)
        self.assertEqual(record["done"], {})
        self.assertIn("delete", record["reset_at"])

    def test_a_reads_start_is_noted_before_it_chooses_where_to_read_from(self):
        # The delete reader's floor check and the upsert reader's resnapshot come after it,
        # and a read within another keeps the outer one's start.
        connector = self.connector(FakeBridge())
        seen = []

        def noting(original):
            def attempt(*args, **kwargs):
                seen.append(getattr(connector._call_state(), "read_started", None))
                return original(*args, **kwargs)

            return attempt

        with (
            mock.patch.object(
                connector,
                "_read_table_deletes_attempt",
                side_effect=noting(connector._read_table_deletes_attempt),
            ),
            mock.patch.object(
                connector, "_read_table_attempt", side_effect=noting(connector._read_table_attempt)
            ),
        ):
            connector.read_table_deletes("app.orders", _stream_offset(), {})
            connector.read_table("app.orders", _stream_offset(), {})
        self.assertEqual(len(seen), 2)
        self.assertTrue(all(started is not None for started in seen))
        self.assertIsNone(getattr(connector._call_state(), "read_started", None))

    def test_a_snapshots_spilled_runs_are_read_again_before_its_floor_is_published(self):
        # A delete reader takes a new floor as soon as it is published: reading the runs
        # above it while their marks still said finished, it wrote no pages for them, and
        # then found none (221).
        connector = self.connector(FakeBridge(), registration_scope="spill-order")
        table = connector._table("app.orders", {})
        order = []
        with (
            mock.patch.object(
                connector, "_reset_spilled_runs", side_effect=lambda *_: order.append("reset")
            ),
            mock.patch.object(
                connector,
                "_publish_delete_snapshot_floor",
                side_effect=lambda *_, **__: order.append("floor"),
            ),
        ):
            connector._publish_snapshot_boundary(
                table, "6" * 32, 100, 100, connector._pipeline_scope()
            )
        self.assertEqual(order, ["reset", "floor"])

    def test_a_listed_spilled_run_is_finished_by_its_commit_not_its_begin(self):
        # Informix can hand a channel a transaction whose BEGIN lies below the channel's
        # restart LSN (its first captured change came later), so a run found in Lakebase
        # is finished only once the channel's commit LSN reaches the transaction's commit.
        # A rolled-back transaction leaves no record.
        connector = self.connector(
            FakeBridge(), registration_scope="spill-commit", **{"cdc.spill.records": "2"}
        )
        table = connector._table("app.orders", {})
        _, key = self._polled_run(connector, table, {"op": "COMMIT", "tx_id": 7, "lsn": 400})
        later = self.connector(FakeBridge(), registration_scope="spill-commit")

        def settle(commit):
            checkpoint = {"commit_lsn": str(commit), "begin_lsn": str(commit)}
            later._settle_spilled_runs(table, checkpoint, {}, False)
            return self._spill_record(later, key)["done"]

        self.assertEqual(settle(350), {})
        self.assertEqual(settle(400), {"upsert": True})
        _, key = self._polled_run(
            connector, table, {"op": "ROLLBACK", "tx_id": 7, "lsn": 500}, lsn=450
        )
        self.assertIsNone(self._spill_record(connector, key))

    def test_a_channel_that_read_a_transaction_in_memory_still_finishes_its_run(self):
        # The upsert shard spilled a transaction the delete shard kept in memory (it captures
        # fewer of the transaction's tables), so the delete channel never served the run from
        # pages: it lists the table's runs again later and finishes this one by its commit.
        connector = self.connector(
            FakeBridge(), registration_scope="spill-relist", **{"cdc.spill.records": "2"}
        )
        table = connector._table("app.orders", {})
        later = self.connector(FakeBridge(), registration_scope="spill-relist")
        later._settle_spilled_runs(table, {"commit_lsn": "50", "begin_lsn": "50"}, {}, True)
        _, key = self._polled_run(connector, table, {"op": "COMMIT", "tx_id": 7, "lsn": 400})
        with mock.patch.object(informix_module, "_CDC_SPILL_LIST_SECONDS", 0, create=True):
            later._settle_spilled_runs(table, {"commit_lsn": "400", "begin_lsn": "400"}, {}, True)
        self.assertEqual(self._spill_record(later, key)["done"], {"delete": True})

    def test_a_boundary_inside_an_open_spilled_transaction_keeps_its_run(self):
        # A stream that starts at a snapshot or delete-bootstrap boundary has its restart LSN at
        # the boundary, above the first change of a transaction open across it. A shared shard
        # reading from below the boundary spills that transaction and hands it to the table at
        # its COMMIT, so the run stays until a commit LSN finishes it.
        bridge = FakeBridge()
        connector = self.connector(bridge, registration_scope="spill-boundary")
        table = connector._table("app.orders", {})
        _, checkpoint = connector.read_table("app.orders", {}, {})
        boundary = {**checkpoint, "commit_lsn": "105", "change_lsn": "105", "begin_lsn": "105"}
        changes = [
            {
                "op": "INSERT",
                "tx_id": 7,
                "lsn": 102 + i,
                "table": table.identity,
                "row": {"id": i, "value": f"v{i}"},
            }
            for i in range(6)
        ]
        with mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2):
            writer = connector._cdc_spill([informix_module._capture_descriptor(table)])
            writer.start(7, 101, changes[:2])
            with mock.patch.object(informix_module, "_CDC_SPILL_LIST_SECONDS", 0, create=True):
                connector._settle_spilled_runs(table, boundary, {}, False)
                connector._settle_spilled_runs(table, boundary, {}, True)
            self._flush_snapshot_cleanup(connector)
            for change in changes[2:]:
                writer.add(change)
            (part,) = writer.finish(7, 110)
        self._flush_snapshot_cleanup(connector)
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 101},
            part,
            {"op": "COMMIT", "tx_id": 7, "lsn": 110},
        ]
        rows, end = connector.read_table("app.orders", boundary, {})
        self.assertEqual(len(list(rows)), 6)
        self.assertEqual(end["commit_lsn"], "110")
        key = connector._spill_run_key(table.native_identity, part["pipeline_scope"], part["run"])
        self.assertEqual(self._spill_record(connector, key)["done"], {})

    def test_a_run_no_poll_saw_commit_finishes_once_its_log_is_ahead_of_the_source(self):
        # A run with no commit LSN is finished only when no reader can be handed its
        # transaction again: when its first change names a logical log ahead of the source's
        # current one, the source reinitialized its log, and every checkpoint from before
        # that fails (error 284). A checkpoint whose restart LSN passes the first change
        # proves nothing (see the boundary test above), nor does a current log at or past it.
        connector = self.connector(FakeBridge(), registration_scope="spill-abandoned")
        table = connector._table("app.orders", {})
        log = 5 << 32
        changes = [
            {
                "op": "INSERT",
                "tx_id": 7,
                "lsn": log + 102 + i,
                "table": table.identity,
                "row": {"id": i},
            }
            for i in range(3)
        ]
        _, run, key = self._spilled_run(connector, table, changes)
        self.assertEqual(self._spill_record(connector, key)["first_lsn"], str(log + 102))
        later = self.connector(FakeBridge(), registration_scope="spill-abandoned")

        order = []
        listing = informix_module.list_spill_runs

        def listed(*args):
            order.append("listed")
            return listing(*args)

        def settle(current, deletes, restart=log + 500):
            checkpoint = {"commit_lsn": str(log + 500), "begin_lsn": str(restart)}

            def sample():
                order.append("sampled")
                return current

            with (
                mock.patch.object(informix_module, "_CDC_SPILL_LIST_SECONDS", 0, create=True),
                mock.patch.object(informix_module, "list_spill_runs", side_effect=listed),
            ):
                later._settle_spilled_runs(
                    table, checkpoint, {}, deletes, None if current is None else sample
                )
            self._flush_snapshot_cleanup(later)
            return self._spill_record(later, key)["done"], os.path.isdir(run)

        self.assertEqual(settle(log + 900, False), ({}, True))
        self.assertEqual(settle((6 << 32) + 1, True), ({}, True))
        # Without a sample (a read served from a shard view) the rule never applies.
        self.assertEqual(settle(None, False, restart=500), ({}, True))
        # The sample is taken after the listing, so after every listed record existed.
        del order[:]
        self.assertEqual(settle((3 << 32) + 10, False, restart=500), ({"upsert": True}, True))
        self.assertEqual(order, ["listed", "sampled"])
        self.assertEqual(
            settle((3 << 32) + 10, True, restart=500), ({"upsert": True, "delete": True}, False)
        )

    def test_an_informix_error_sampling_the_current_log_reaches_the_read(self):
        # The sample is an Informix query. Its errors, capacity loss included, propagate to the
        # read like any bridge call's, rather than being logged as a Lakebase failure (430).
        bridge = FakeBridge()
        connector = self.connector(bridge, registration_scope="spill-sample")
        table = connector._table("app.orders", {})
        _, checkpoint = connector.read_table("app.orders", {}, {})
        changes = [
            {"op": "INSERT", "tx_id": 7, "lsn": 102 + i, "table": table.identity, "row": {"id": i}}
            for i in range(3)
        ]
        with mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2):
            connector._cdc_spill([informix_module._capture_descriptor(table)]).start(
                7, 101, changes
            )
        listed = []
        listing = informix_module.list_spill_runs
        position = bridge.current_lsn

        def list_runs(*args):
            listed.append(True)
            return listing(*args)

        def current_lsn():
            if listed:
                raise InformixError("current log unavailable")
            return position()

        with (
            mock.patch.object(informix_module, "list_spill_runs", side_effect=list_runs),
            mock.patch.object(bridge, "current_lsn", side_effect=current_lsn),
            _no_warnings_from_this_thread(self),
            self.assertRaisesRegex(InformixError, "current log unavailable"),
        ):
            connector.read_table("app.orders", checkpoint, {})
        later = self.connector(FakeBridge(), registration_scope="spill-sample")
        for error in (informix_module.ConnectionCapacityUnavailable("no slot"), OSError("reset")):
            with (
                self.subTest(error=type(error).__name__),
                _no_warnings_from_this_thread(self),
                self.assertRaises(type(error)),
            ):
                later._spill_runs_listed.clear()
                later._settle_spilled_runs(
                    table,
                    {"commit_lsn": "50", "begin_lsn": "50"},
                    {},
                    False,
                    mock.Mock(side_effect=error),
                )

    def test_a_read_from_a_shard_view_gives_the_log_rule_no_current_lsn(self):
        # A shard view's current LSN was sampled before the read that published it, so a run
        # that read registered can name a later log file than the view. A read served from a
        # view therefore settles without a sample, whatever the view's current LSN.
        connector = self.connector(FakeBridge(), registration_scope="spill-view")
        table = connector._table("app.orders", {})
        _, checkpoint = connector.read_table("app.orders", {}, {})
        connector._shared_cdc_snapshot = lambda *args, **kwargs: types.SimpleNamespace(
            table=table, min_lsn=0, current_lsn=5 << 32
        )
        settled = []

        class Settled(Exception):
            pass

        def settle(*args):
            settled.append(args)
            raise Settled

        with (
            mock.patch.object(connector, "_settle_spilled_runs", side_effect=settle),
            self.assertRaises(Settled),
        ):
            connector.read_table("app.orders", checkpoint, {})
        self.assertIsNone(settled[0][4])

    def test_a_shard_daemon_spills_under_its_consumers_scope(self):
        # The daemon reader is a new connector, so it is handed the consumer's scope; a
        # reader with none keeps transactions in memory rather than failing every poll.
        connector = self.connector(FakeBridge(), registration_scope="spill-daemon")
        daemon = connector._shared_cdc_reader_factory()()
        self.assertEqual(daemon._registration_scope, connector._registration_scope)
        self.assertIsNotNone(daemon._cdc_spill([]))
        daemon._registration_scope = None
        self.assertIsNone(daemon._cdc_spill([]))

    def test_unchanged_schema_microbatch_trusts_checkpoint_without_state_read(self):
        connector = self.connector(FakeBridge())
        checkpoint = _stream_offset()

        with mock.patch.object(
            connector,
            "_read_immutable_head",
            side_effect=AssertionError("unchanged schema must use its checkpoint"),
        ):
            rows, upsert = connector.read_table("app.orders", checkpoint, {})
            deletes, delete = connector.read_table_deletes("app.orders", checkpoint, {})

        self.assertEqual(list(rows), [])
        self.assertEqual(list(deletes), [])
        self.assertEqual(upsert, checkpoint)
        self.assertEqual(delete, checkpoint)

    def test_stream_rechecks_schema_after_native_poll(self):
        bridge = FakeBridge()

        def changing_changes(*args, **kwargs):
            bridge.tables[0]["columns"].append(
                {"name": "added", "type_name": "INTEGER", "nullable": True}
            )
            return []

        bridge.read_changes = changing_changes
        connector = self.connector(bridge)

        with self.assertRaisesRegex(InformixError, "schema changed"):
            connector.read_table("app.orders", _stream_offset(), {})

    def test_a_delete_carries_null_for_a_nullable_key_column(self):
        # The pipeline's AUTO CDC delete flow matches NULL key values, so a NULL in a
        # nullable key column is passed through rather than failing the flow. Under a
        # wildcard every update changes the key, so the update's old row is deleted the
        # same way.
        update = {
            "op": "UPDATE",
            "lsn": 103,
            "before_lsn": 102,
            "before": {"id": 1, "value": None},
            "after": {"id": 1, "value": "b"},
        }
        delete = {"op": "DELETE", "lsn": 104, "row": {"id": 1, "value": None}}
        for options in (dict(self.WILDCARD), {"primary.keys": "id,value"}):
            with self.subTest(options=options):
                connector, _ = self._keyless_connector()  # `value` is nullable

                rows = self._project_deletes(connector, options, update, delete)

                self.assertEqual(
                    [(row["id"], row["value"], row["_informix_op"]) for row in rows],
                    [(1, None, "d"), (1, None, "d")],
                )

    def test_a_null_in_a_not_null_key_column_still_fails_as_a_broken_record(self):
        # A NOT NULL key column -- every real catalog primary key -- never legitimately
        # holds NULL, so a NULL there is a corrupt or incomplete before image. So is a key
        # column missing from the image, since the decoder sets every captured column.
        cases = (
            ({"id": None, "value": "a"}, "NULL in NOT NULL key column id"),
            ({"value": "a"}, "no value for key column id"),
        )
        for options in ({}, dict(self.WILDCARD)):
            for row, message in cases:
                with self.subTest(options=options, row=row):
                    if options:
                        connector, _ = self._keyless_connector()  # `id` is NOT NULL
                    else:
                        connector = self.connector(FakeBridge())  # catalog key `id`
                    delete = {"op": "DELETE", "lsn": 101, "row": row}

                    with self.assertRaisesRegex(InformixError, message):
                        self._project_deletes(connector, options, delete)

    def test_append_with_cdc_only_streams_from_now_without_history(self):
        # snapshot.mode=cdc_only, here the connection's: no rows the table held.
        connector, _ = self._keyless_connector()

        rows, offset = connector.read_table("app.orders", {}, {})

        self.assertEqual(list(rows), [], "stream backfill must not emit history")
        self.assertEqual(offset["phase"], "stream")
        # A checkpointable offset, unlike snapshot-only's None: this is what lets the
        # flow resume instead of re-reading.
        self.assertIsNotNone(offset["commit_lsn"])
        self.assertEqual(offset["commit_lsn"], offset["begin_lsn"])
        self.assertIsNone(offset["tx_id"])

    def test_append_snapshot_backfill_emits_history_then_streams(self):
        connector, bridge = self._keyless_connector()
        options = dict(self.APPEND, **{"snapshot.mode": "initial"})

        rows, offset = connector.read_table("app.orders", {}, options)

        self.assertEqual(len(list(rows)), 2, "snapshot backfill must emit existing rows")
        self.assertEqual(offset["phase"], "stream")
        self.assertEqual(
            bridge.snapshot_max_bytes,
            [0],
            "snapshot.max.bytes must default to unlimited",
        )
        self.assertEqual(
            bridge.snapshot_max_rows,
            [0],
            "snapshot.max.rows must default to unlimited",
        )

    def test_a_second_append_read_streams_rather_than_rebackfilling(self):
        connector, bridge = self._keyless_connector()
        options = dict(self.APPEND, **{"snapshot.mode": "initial"})

        _, first = connector.read_table("app.orders", {}, options)
        before = len(bridge.snapshot_max_bytes)
        list(connector.read_table("app.orders", first, options)[0])

        self.assertEqual(
            len(bridge.snapshot_max_bytes),
            before,
            "a stream-phase append read must not query the snapshot again",
        )

    def test_a_daemon_made_during_a_metadata_lookup_claims_slots(self):
        # The lookup's capacity bypass is set on the connector's options, which a daemon
        # reader's are copied from: kept, the daemon claimed no slot for as long as it lived.
        connector = self.connector(FakeBridge())
        with connector._metadata_access():
            readers = [
                connector._snapshot_drain_reader_factory()(),
                connector._shared_cdc_reader_factory()(),
            ]
        for reader in readers:
            self.assertFalse(getattr(reader._call_state(), "bypass_capacity", False))

    def test_a_replay_never_turns_capacity_exhaustion_into_an_empty_batch(self):
        connector = self.connector(FakeBridge())
        _, checkpoint = connector.read_table("app.orders", {}, {})
        reader = self._replay_reader(connector)

        with (
            mock.patch.object(
                connector,
                "_read_stream",
                side_effect=ConnectionCapacityUnavailable("capacity exhausted"),
            ),
            self.assertRaises(ConnectionCapacityUnavailable),
        ):
            # A range that moves: one that ends where it starts holds nothing to read.
            end = dict(checkpoint, commit_lsn=str(int(checkpoint["commit_lsn"]) + 10))
            list(reader.readBetweenOffsets(checkpoint, end))

    def test_continuous_stream_does_not_freeze_high_water(self):
        bridge = FakeBridge()
        bridge.now = 105
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 9, "lsn": 106},
            {"op": "INSERT", "tx_id": 9, "lsn": 107, "row": {"id": 1, "value": "later"}},
            {"op": "COMMIT", "tx_id": 9, "lsn": 110},
        ]
        connector = self.connector(bridge)

        changes, end = connector.read_table("app.orders", _stream_offset(100), {})

        self.assertEqual([row["id"] for row in changes], [1])
        self.assertEqual(end["commit_lsn"], "110")

    def test_continuous_delete_reader_keeps_yielding_for_a_transition(self):
        """A continuous update fails as a whole once a flow fails, so there the delete
        reader keeps yielding with no time bound."""

        bridge = FakeBridge()
        checkpoint = self._checkpoint_then_add_a_column(bridge, {})
        delete = self.connector(bridge)

        with mock.patch.object(informix_module.time, "sleep"):
            _, first = delete.read_table_deletes("app.orders", checkpoint, {})
            _, second = delete.read_table_deletes("app.orders", first, {})

        self.assertEqual(delete._schema_transition_waits, {})
        self.assertEqual(second["schema_transition_retry_count"], 2)

    def test_a_replay_repeats_a_batch_read_under_a_floor_replaced_since(self):
        # The batch read deletes under the floor it started at; a full refresh replaced the
        # floor before it committed. Its replay reads the same range again: started at the
        # new floor instead, it never reached the end Spark logged, on every restart. Also
        # where the new floor is the very LSN the batch ended at, which the replay took for
        # the end of a batch that had started again there.
        for floor_lsn in (120, 103):
            with self.subTest(floor_lsn=floor_lsn):
                bridge = FakeBridge()
                reader = self._floor_updates(bridge)
                reader(2, "full_refresh").read_table("app.orders", {}, {})
                delete = reader(3)
                _, seeded = delete.read_table_deletes("app.orders", {}, {})
                bridge.now = 110
                bridge.changes = [
                    {"op": "BEGIN", "tx_id": 7, "lsn": 101},
                    {"op": "DELETE", "tx_id": 7, "lsn": 102, "row": {"id": 1, "value": "a"}},
                    {"op": "COMMIT", "tx_id": 7, "lsn": 103},
                ]
                _, logged = delete.read_table_deletes("app.orders", seeded, {})
                self.assertEqual(logged["commit_lsn"], "103")
                bridge.now = floor_lsn
                _, new = reader(4, "full_refresh").read_table("app.orders", {}, {})
                self.assertEqual(new["commit_lsn"], str(floor_lsn))
                bridge.now = 120
                later = reader(5)
                later.read_table("app.orders", new, {})  # this update's upsert start
                replay_options = {}

                replayed = list(
                    informix_module._replay_between_offsets(
                        seeded,
                        logged,
                        lambda offset, later=later, replay_options=replay_options: (
                            later.read_table_deletes("app.orders", offset, replay_options)
                        ),
                        replay_options,
                        later.options,
                    )
                )

                self.assertEqual([(row["id"], row["_informix_op"]) for row in replayed], [(1, "d")])


_DATA_OPS = {"INSERT", "UPDATE", "DELETE"}


class _LogReaderBridge(FakeBridge):
    """A FakeBridge whose CDC session reads the log as Informix's does.

    ``stream`` is what one session reading the whole log hands over, in order: BEGINTX and
    COMMTX records each in begin and commit order, as IBM documents, and the changes of
    different transactions in no particular order. A session restarted at a position reads
    the log from there: a transaction comes back with only the changes logged at or after
    it (its BEGINTX too, even when it lies below, as Informix hands a channel one whose
    first change came later), and one with none there does not come back at all. A
    restart above a change of a transaction not yet processed so loses that change, which
    is why Informix says to restart at the lowest BEGINTX of the incomplete ones."""

    def __init__(self, stream, name="tw214"):
        super().__init__()
        self.stream = list(stream)
        self.tables = [_table(name=name, primary_keys=())]
        self.rows = []
        self.now = 90
        self.read_after = []

    def read_changes(self, tables, start_lsn, timeout_seconds, max_records):
        self.change_reads.append((tables, start_lsn))
        self.read_after.append(getattr(self, "cdc_read_after", None))
        later = {r["tx_id"] for r in self.stream if r["op"] in _DATA_OPS and r["lsn"] >= start_lsn}
        records = [
            dict(r)
            for r in self.stream
            if r["tx_id"] in later and (r["op"] not in _DATA_OPS or r["lsn"] >= start_lsn)
        ]
        return records + [{"op": "TIMEOUT", "lsn": self.now}]


# Transactions by name in the tests, by Informix's numeric ID in the records.
_TX_IDS = {"A": 1, "B": 2, "C": 3, "D": 4, "O": 5, "P1": 11, "P2": 12, "P3": 13}


def _logged(tx, op, lsn, row=None):
    record = {"op": op, "tx_id": _TX_IDS[tx], "lsn": lsn}
    if row is not None:
        record["row"] = row
    return record


# Four single-row transactions on a busy log. B began (110) before A committed (130), and D
# (115) too; Informix handed both over after A's COMMIT, their BEGINTX records in begin order
# and every COMMTX in commit order: A 130, D 135, B 140, C 160.
_BOUNDARY_STREAM = [
    _logged("A", "BEGIN", 100),
    _logged("A", "INSERT", 101, {"id": 1, "value": "a"}),
    _logged("A", "COMMIT", 130),
    _logged("B", "BEGIN", 110),
    _logged("D", "BEGIN", 115),
    _logged("D", "INSERT", 118, {"id": 2, "value": "d"}),
    _logged("D", "COMMIT", 135),
    _logged("B", "INSERT", 120, {"id": 3, "value": "b"}),
    _logged("B", "COMMIT", 140),
    _logged("C", "BEGIN", 150),
    _logged("C", "INSERT", 151, {"id": 4, "value": "c"}),
    _logged("C", "COMMIT", 160),
]


class StreamRestartContractTests(LakeflowContractCase):
    """Where a stream batch's end offset restarts the next read: never above a change the
    batch did not serve (Informix's restart rule), on the direct and shared paths."""

    _OPTIONS = {"append.only.ingestion": "true", "max.records.per.batch": "1"}

    def _snapshot(self, bridge, **options):
        connector = self.connector(bridge, **options)
        _, checkpoint = connector.read_table("app.tw214", {}, dict(self._OPTIONS))
        bridge.now = 200
        return connector, checkpoint

    def _read_all(self, connector, checkpoint, reads=20):
        batches = []
        for _ in range(reads):
            rows, end = connector.read_table("app.tw214", checkpoint, dict(self._OPTIONS))
            rows = list(rows)
            if end == checkpoint:
                break
            batches.append((checkpoint, end, rows))
            checkpoint = end
        return batches

    @staticmethod
    def _landed(batches):
        return [(row["id"], row["_informix_op"]) for _, _, rows in batches for row in rows]

    def test_a_batch_ended_by_its_row_budget_restarts_below_the_transactions_it_left(self):
        # tw214: the row budget ends the first batch after A. B and D, which began before A
        # committed, came after A's COMMIT, so neither was open when it was read. The end
        # restarted at A's commit: the next read was above both their INSERTs and got them
        # back from no session, though every offset was contiguous with the last.
        bridge = _LogReaderBridge(_BOUNDARY_STREAM)
        connector, checkpoint = self._snapshot(bridge)

        batches = self._read_all(connector, checkpoint)

        self.assertEqual(self._landed(batches), [(1, "c"), (2, "c"), (3, "c"), (4, "c")])
        first_end = batches[0][1]
        self.assertEqual((first_end["commit_lsn"], first_end["begin_lsn"]), ("130", "110"))
        for (_, end, _), (start, _, _) in zip(batches, batches[1:]):
            self.assertEqual(start, end)

    def test_a_replayed_batch_after_a_budget_boundary_reads_the_rows_it_read(self):
        # Spark replays a batch from the offsets it logged: from the start, bounded by the
        # end. Each must give back what its read gave, and between them every change once.
        bridge = _LogReaderBridge(_BOUNDARY_STREAM)
        connector, checkpoint = self._snapshot(bridge)
        batches = self._read_all(connector, checkpoint)

        replayer = self.connector(bridge)
        for start, end, rows in batches:
            options = dict(self._OPTIONS)
            replayed = informix_module._replay_between_offsets(
                start,
                end,
                lambda replay_start, options=options: replayer.read_table(
                    "app.tw214", replay_start, options
                ),
                options,
                replayer.options,
            )
            with self.subTest(end=end["commit_lsn"]):
                self.assertEqual([r["id"] for r in replayed], [r["id"] for r in rows])
        self.assertEqual([i for i, _ in self._landed(batches)], [1, 2, 3, 4])

    def test_a_transaction_open_at_the_polls_end_keeps_the_restart_at_its_begin(self):
        # Every committed transaction was served, but O, begun at 110 and handed over after
        # A's COMMIT, was still open when the poll went idle. Restarted at A's commit, the
        # next read got O back without its first INSERT, logged below the restart: a
        # transaction served in part, with nothing to show for it.
        stream = [
            _logged("A", "BEGIN", 100),
            _logged("A", "INSERT", 101, {"id": 1, "value": "a"}),
            _logged("A", "COMMIT", 130),
            _logged("O", "BEGIN", 110),
            _logged("O", "INSERT", 112, {"id": 5, "value": "o1"}),
        ]
        bridge = _LogReaderBridge(stream)
        connector, checkpoint = self._snapshot(bridge)
        options = {"append.only.ingestion": "true"}

        rows, first = connector.read_table("app.tw214", checkpoint, dict(options))
        self.assertEqual([r["id"] for r in rows], [1])
        self.assertEqual((first["commit_lsn"], first["begin_lsn"]), ("130", "110"))
        bridge.stream += [
            _logged("O", "INSERT", 150, {"id": 6, "value": "o2"}),
            _logged("O", "COMMIT", 160),
        ]
        rows, second = connector.read_table("app.tw214", first, dict(options))
        self.assertEqual([r["id"] for r in rows], [5, 6])
        self.assertEqual(second["commit_lsn"], "160")

    def _shard_with(self, connector, stream, table, checkpoint):
        shard = informix_module._SharedCdcShard()
        capture = informix_module._capture_descriptor(
            table, informix_module._database_encoding(connector.options)
        )
        identity = table.native_identity
        floor = int(checkpoint["begin_lsn"])
        shard.subscribe(
            identity, table, capture, int(checkpoint["commit_lsn"]), floor, connector._shard_owner
        )
        raw = [{"table": table.identity, **r} if r["op"] in _DATA_OPS else dict(r) for r in stream]
        shard.ingest(
            raw + [{"op": "TIMEOUT", "lsn": 170}],
            {identity: table},
            1,
            200,
            floor,
            {identity: capture},
        )
        return shard

    def test_a_shard_batch_left_by_its_row_budget_restarts_a_direct_read_below_what_it_left(self):
        # The shared reader: the shard's batch is served to its budget, after A. The view
        # holds B and D still, but the next poll can read directly (the shard restarted, or
        # not ready): from A's restart it lost both, as the direct path did.
        bridge = _LogReaderBridge(_BOUNDARY_STREAM)
        connector, checkpoint = self._snapshot(
            bridge, shared_cdc=True, **{"cdc.shared.session": "process"}
        )
        table = connector._table("app.tw214", dict(self._OPTIONS))
        shard = self._shard_with(connector, _BOUNDARY_STREAM, table, checkpoint)

        with mock.patch.object(informix_module, "_shared_cdc_shard", lambda *a, **k: shard):
            rows, first = connector.read_table("app.tw214", checkpoint, dict(self._OPTIONS))
        self.assertEqual([r["id"] for r in rows], [1])
        self.assertEqual(first["begin_lsn"], "110")
        _read_cdc_directly(connector)
        batches = self._read_all(connector, first)

        self.assertEqual([i for i, _ in self._landed(batches)], [2, 3, 4])

    def test_a_shard_poll_cut_inside_another_tables_change_restarts_below_its_begin(self):
        # A multi-table shard: O began (110) before tw214's A committed (130) and was handed
        # over after it, with a change to another table only, when the poll stopped. Its
        # tw214 change (115) is still to come, so tw214's restart stays at O's BEGIN, not
        # A's restart (120): a direct read from there gets it back.
        stream = [
            _logged("A", "BEGIN", 120),
            _logged("A", "INSERT", 121, {"id": 1, "value": "a"}),
            _logged("A", "COMMIT", 130),
            _logged("O", "BEGIN", 110),
            _logged("O", "INSERT", 115, {"id": 5, "value": "o"}),
            _logged("O", "COMMIT", 140),
        ]
        bridge = _LogReaderBridge(stream)
        connector, checkpoint = self._snapshot(
            bridge, shared_cdc=True, **{"cdc.shared.session": "process"}
        )
        table = connector._table("app.tw214", dict(self._OPTIONS))
        cut = [*stream[:4], {**_logged("O", "INSERT", 112, {"id": 9}), "table": "demo:app.other"}]
        shard = self._shard_with(connector, cut, table, checkpoint)
        shard_records = [r for r in cut if r.get("table") != "demo:app.other"]
        self.assertEqual(len(shard_records), 4)

        with mock.patch.object(informix_module, "_shared_cdc_shard", lambda *a, **k: shard):
            rows, first = connector.read_table("app.tw214", checkpoint, dict(self._OPTIONS))
        self.assertEqual([r["id"] for r in rows], [1])
        self.assertEqual(first["begin_lsn"], "110")
        _read_cdc_directly(connector)
        self.assertEqual([i for i, _ in self._landed(self._read_all(connector, first))], [5])

    def test_a_shard_replay_does_not_land_past_an_open_transaction_of_another_table(self):
        # The replay's original read went idle at 120 with nothing open. A transaction the
        # shard holds open since 110 has shown only another table's change so far, so it
        # may hold this table's too: the replay stays short, as for an open one of its own,
        # instead of landing on 120 past them.
        stream = [
            _logged("A", "BEGIN", 125),
            _logged("A", "INSERT", 126, {"id": 4, "value": "d"}),
            _logged("A", "COMMIT", 130),
        ]
        bridge = _LogReaderBridge(stream)
        connector, checkpoint = self._snapshot(
            bridge, shared_cdc=True, **{"cdc.shared.session": "process"}
        )
        table = connector._table("app.tw214", dict(self._OPTIONS))
        start = {**checkpoint, "commit_lsn": "100", "change_lsn": "100", "begin_lsn": "100"}
        cut = [
            _logged("O", "BEGIN", 110),
            {**_logged("O", "INSERT", 112, {"id": 9}), "table": "demo:app.other"},
            *stream,
        ]
        shard = self._shard_with(connector, cut, table, start)
        quiet_end = {**start, "commit_lsn": "120", "change_lsn": "120", "begin_lsn": "120"}
        options = dict(self._OPTIONS)
        with (
            mock.patch.object(informix_module, "_shared_cdc_shard", lambda *a, **k: shard),
            self.assertRaisesRegex(InformixError, "did not reach its committed end LSN 120"),
        ):
            list(
                informix_module._replay_between_offsets(
                    start,
                    quiet_end,
                    lambda offset: connector.read_table("app.tw214", offset, options),
                    options,
                    connector.options,
                )
            )

    def test_a_shard_counts_an_update_whose_after_image_is_still_to_come_as_open(self):
        # The poll stopped between an UPDATE's before and after images, the transaction's
        # only change to the table so far: it is the table's open transaction all the same.
        bridge = _LogReaderBridge([])
        connector, checkpoint = self._snapshot(
            bridge, shared_cdc=True, **{"cdc.shared.session": "process"}
        )
        table = connector._table("app.tw214", dict(self._OPTIONS))
        before = {**_logged("O", "BEFORE_UPDATE", 112), "before": {"id": 5, "value": "o"}}
        shard = self._shard_with(connector, [_logged("O", "BEGIN", 110), before], table, checkpoint)

        self.assertEqual(shard.open_begins[table.native_identity], 110)
        self.assertEqual(shard.open_floor, 110)

    def test_interleaved_deletes_of_a_keyless_append_table_land_across_a_budget_boundary(self):
        # tw318: only DELETEs, each landing a d tombstone. Two purges that began before the
        # first committed, handed over after its COMMIT, were left by the row budget; the
        # shard served the first, and a direct read went on from its end.
        stream = [
            _logged("P1", "BEGIN", 100),
            _logged("P1", "DELETE", 101, {"id": 1, "value": "a"}),
            _logged("P1", "COMMIT", 130),
            _logged("P2", "BEGIN", 110),
            _logged("P3", "BEGIN", 115),
            _logged("P3", "DELETE", 116, {"id": 2, "value": "b"}),
            _logged("P3", "DELETE", 118, {"id": 3, "value": "c"}),
            _logged("P3", "COMMIT", 135),
            _logged("P2", "DELETE", 120, {"id": 4, "value": "d"}),
            _logged("P2", "COMMIT", 140),
        ]
        bridge = _LogReaderBridge(stream)
        connector, checkpoint = self._snapshot(
            bridge, shared_cdc=True, **{"cdc.shared.session": "process"}
        )
        table = connector._table("app.tw214", dict(self._OPTIONS))
        shard = self._shard_with(connector, stream, table, checkpoint)

        with mock.patch.object(informix_module, "_shared_cdc_shard", lambda *a, **k: shard):
            rows, first = connector.read_table("app.tw214", checkpoint, dict(self._OPTIONS))
        landed = [(r["id"], r["_informix_op"]) for r in rows]
        _read_cdc_directly(connector)
        landed += self._landed(self._read_all(connector, first))

        self.assertEqual(landed, [(1, "d"), (2, "d"), (3, "d"), (4, "d")])

    def test_a_delete_only_keyless_append_table_lands_every_delete_from_the_shard(self):
        # The shared-reader path on its own, the shard serving every batch: a DELETE-only
        # stream of a keyless append-only table lands each DELETE as a d row, and the
        # checkpoint moves only past what it landed.
        stream = [
            _logged("P1", "BEGIN", 100),
            *(_logged("P1", "DELETE", 100 + i, {"id": i, "value": "v"}) for i in range(1, 4)),
            _logged("P1", "COMMIT", 110),
            _logged("P2", "BEGIN", 120),
            _logged("P2", "DELETE", 121, {"id": 4, "value": "v"}),
            _logged("P2", "COMMIT", 122),
        ]
        bridge = _LogReaderBridge(stream)
        connector, checkpoint = self._snapshot(
            bridge, shared_cdc=True, **{"cdc.shared.session": "process"}
        )
        table = connector._table("app.tw214", dict(self._OPTIONS))
        shard = self._shard_with(connector, stream, table, checkpoint)
        options = {"append.only.ingestion": "true"}

        with mock.patch.object(informix_module, "_shared_cdc_shard", lambda *a, **k: shard):
            rows, end = connector.read_table("app.tw214", checkpoint, dict(options))

        self.assertEqual(
            [(r["id"], r["_informix_op"]) for r in rows], [(i, "d") for i in range(1, 5)]
        )
        self.assertEqual(end["commit_lsn"], "122")

    def test_a_direct_stream_poll_reads_past_its_checkpoints_commit(self):
        # The read restarts at a BEGIN its checkpoint's commit is above; the poll is told to
        # read past that commit (cdc_read_after, for that poll only).
        bridge = _LogReaderBridge(_BOUNDARY_STREAM)
        connector, checkpoint = self._snapshot(bridge)
        start = {**checkpoint, "commit_lsn": "135", "change_lsn": "135", "begin_lsn": "110"}

        connector.read_table("app.tw214", start, dict(self._OPTIONS))

        self.assertEqual(bridge.read_after[-1], 135)
        self.assertIsNone(getattr(bridge, "cdc_read_after", None))

    def test_a_poll_ended_at_cdc_max_records_without_timeout_keeps_unseen_interleaved_txs(self):
        # Production backlog loss (tw221): cdc.max.records ends a poll on COMMIT without
        # TIMEOUT while concurrent transactions with BEGIN and INSERT below that COMMIT have
        # not yet been delivered by Informix. Without capping restart at the highest BEGIN
        # seen, both direct reads and multi-poll shared shards advance to COMMIT and skip
        # those concurrent rows permanently.
        class _BudgetedLogReaderBridge(_LogReaderBridge):
            def read_changes(self, tables, start_lsn, timeout_seconds, max_records):
                self.change_reads.append((tables, start_lsn))
                after = getattr(self, "cdc_read_after", None)
                self.read_after.append(after)
                later = {
                    r["tx_id"]
                    for r in self.stream
                    if r["op"] in _DATA_OPS and r["lsn"] >= start_lsn
                }
                records = [
                    dict(r)
                    for r in self.stream
                    if r["tx_id"] in later and (r["op"] not in _DATA_OPS or r["lsn"] >= start_lsn)
                ]
                out, open_txs, budget_used = [], set(), 0
                passed = after is None
                for record in records:
                    out.append(record)
                    op = record["op"]
                    if op == "BEGIN":
                        open_txs.add(record["tx_id"])
                    elif op == "COMMIT":
                        open_txs.discard(record["tx_id"])
                        passed = passed or record["lsn"] > after
                    if passed:
                        budget_used += 1
                    if budget_used >= max_records and not open_txs and passed:
                        return out
                return out + [{"op": "TIMEOUT", "lsn": self.now}]

        # T1..T6: T1 & T2 arrive first; T3, T4, T5 began and logged INSERTs below T2's COMMIT
        # (180), but Informix delivers them after T2's COMMIT (matching IBM CDC ordering).
        stream = [
            {"op": "BEGIN", "tx_id": 1, "lsn": 100},
            {"op": "INSERT", "tx_id": 1, "lsn": 102, "row": {"id": 1, "value": "a"}},
            {"op": "COMMIT", "tx_id": 1, "lsn": 140},
            {"op": "BEGIN", "tx_id": 2, "lsn": 110},
            {"op": "INSERT", "tx_id": 2, "lsn": 115, "row": {"id": 2, "value": "b"}},
            {"op": "COMMIT", "tx_id": 2, "lsn": 180},
            {"op": "BEGIN", "tx_id": 3, "lsn": 120},
            {"op": "INSERT", "tx_id": 3, "lsn": 125, "row": {"id": 3, "value": "c"}},
            {"op": "COMMIT", "tx_id": 3, "lsn": 185},
            {"op": "BEGIN", "tx_id": 4, "lsn": 130},
            {"op": "INSERT", "tx_id": 4, "lsn": 135, "row": {"id": 4, "value": "d"}},
            {"op": "COMMIT", "tx_id": 4, "lsn": 190},
            {"op": "BEGIN", "tx_id": 5, "lsn": 150},
            {"op": "INSERT", "tx_id": 5, "lsn": 155, "row": {"id": 5, "value": "e"}},
            {"op": "COMMIT", "tx_id": 5, "lsn": 195},
            {"op": "BEGIN", "tx_id": 6, "lsn": 182},
            {"op": "INSERT", "tx_id": 6, "lsn": 184, "row": {"id": 6, "value": "f"}},
            {"op": "COMMIT", "tx_id": 6, "lsn": 200},
        ]
        options = {
            "append.only.ingestion": "true",
            "max.records.per.batch": "1000",
            "cdc.max.records": "4",
        }

        # Direct path: poll budget cuts after T2 (commit 180) without TIMEOUT.
        bridge = _BudgetedLogReaderBridge(stream)
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.tw214", {}, dict(options))
        bridge.now = 250
        direct_rows, ends = [], []
        current = checkpoint
        for _ in range(10):
            rows, nxt = connector.read_table("app.tw214", current, dict(options))
            rows = list(rows)
            if nxt == current:
                break
            direct_rows.extend(r["id"] for r in rows)
            ends.append(nxt)
            current = nxt
        self.assertEqual(direct_rows, [1, 2, 3, 4, 5, 6])
        self.assertEqual((ends[0]["commit_lsn"], ends[0]["begin_lsn"]), ("180", "110"))

        # Shared shard path: multiple internal daemon polls before Spark consumes one batch
        # (reproducing non-boundary losses inside a single Spark micro-batch).
        shard_bridge = _BudgetedLogReaderBridge(stream)
        shard_connector = self.connector(
            shard_bridge, shared_cdc=True, **{"cdc.shared.session": "process"}
        )
        _, shard_cp = shard_connector.read_table("app.tw214", {}, dict(options))
        shard_bridge.now = 250
        table = shard_connector._table("app.tw214", dict(options))
        capture = informix_module._capture_descriptor(
            table, informix_module._database_encoding(shard_connector.options)
        )
        identity = table.native_identity
        shard = informix_module._SharedCdcShard()
        shard.subscribe(
            identity,
            table,
            capture,
            int(shard_cp["commit_lsn"]),
            int(shard_cp["begin_lsn"]),
            shard_connector._shard_owner,
        )
        for _ in range(10):
            read_start = shard.shared_restart
            shard_bridge.cdc_read_after = shard.read_after([identity])
            raw = shard_bridge.read_changes([capture], read_start, 5, 4)
            shard_bridge.cdc_read_after = None
            tagged = [
                {"table": table.identity, **r} if r["op"] in _DATA_OPS else dict(r) for r in raw
            ]
            caught_up = shard.ingest(
                tagged,
                {identity: table},
                1,
                shard_bridge.now,
                read_start,
                {identity: capture},
                after=shard.read_after([identity]),
            )
            if caught_up:
                break
        with mock.patch.object(informix_module, "_shared_cdc_shard", lambda *a, **k: shard):
            rows, _ = shard_connector.read_table("app.tw214", shard_cp, dict(options))
        self.assertEqual([r["id"] for r in rows], [1, 2, 3, 4, 5, 6])

    def test_a_replay_of_an_idle_end_lands_when_crossing_tx_began_below_replay_stop(self):
        # Original read went idle at TIMEOUT 200 (tx_id=None). Later, a transaction whose
        # BEGIN was 195 (< 200) wrote its first captured DML at 202 and committed at 205.
        # A replay halted at until=200 sees no open transaction, so unseen-begin horizon
        # (195 < 200) must not block the idle landing on 200.
        class _HaltedReplayBridge(_LogReaderBridge):
            def read_changes(self, tables, start_lsn, timeout_seconds, max_records):
                self.change_reads.append((tables, start_lsn))
                return [
                    {"op": "BEGIN", "tx_id": 1, "lsn": 180},
                    {"op": "INSERT", "tx_id": 1, "lsn": 185, "row": {"id": 1, "value": "a"}},
                    {"op": "COMMIT", "tx_id": 1, "lsn": 190},
                    {"op": "BEGIN", "tx_id": 2, "lsn": 195},
                    {"op": "INSERT", "tx_id": 2, "lsn": 202, "row": {"id": 2, "value": "b"}},
                    {"op": "COMMIT", "tx_id": 2, "lsn": 205},
                ]

        bridge = _HaltedReplayBridge([])
        connector = self.connector(bridge)
        options = {"append.only.ingestion": "true"}
        _, start = connector.read_table("app.tw214", {}, dict(options))
        bridge.now = 250
        idle_end = {
            **start,
            "begin_lsn": "200",
            "change_lsn": "200",
            "commit_lsn": "200",
            "tx_id": None,
        }
        replayed = informix_module._replay_between_offsets(
            start,
            idle_end,
            lambda replay_start: connector.read_table("app.tw214", replay_start, dict(options)),
            options,
            connector.options,
        )
        self.assertEqual([r["id"] for r in replayed], [1])


class StreamZeroRowGuardTests(LakeflowContractCase):
    """A batch that consumes a transaction holding the table's changes, each of which lands
    a row, and shapes none of them fails instead of moving its checkpoint past them."""

    def _read(self, stream, options, **connector_options):
        # A pipeline of its own for each: a row filter is another layout of the table.
        bridge = _LogReaderBridge(stream)
        scope = f"guard-{sorted(options.items())}"
        connector = self.connector(bridge, registration_scope=scope, **connector_options)
        _, checkpoint = connector.read_table("app.tw214", {}, dict(options))
        bridge.now = 200
        return connector.read_table("app.tw214", checkpoint, dict(options))

    _ONE_INSERT = [
        _logged("A", "BEGIN", 100),
        _logged("A", "INSERT", 101, {"id": 1, "value": "a"}),
        _logged("A", "COMMIT", 102),
    ]
    _ONE_DELETE = [
        _logged("A", "BEGIN", 100),
        _logged("A", "DELETE", 101, {"id": 1, "value": "a"}),
        _logged("A", "COMMIT", 102),
    ]

    def test_changes_that_shape_to_nothing_fail_the_read_with_their_range(self):
        # A shaping defect stands in for whatever drops them (a table named in a form the
        # projection does not match): the INSERT, or the DELETE of an append table with
        # tombstones on, would land nothing and the checkpoint would move past it.
        for stream in (self._ONE_INSERT, self._ONE_DELETE):
            with (
                self.subTest(op=stream[1]["op"]),
                mock.patch.object(informix_module, "_project_transaction", lambda *a, **k: []),
                self.assertRaisesRegex(
                    InformixError,
                    r"'app.tw214' consumed transaction 1 \(LSN 100 to 102\), whose 1 change "
                    r"record\(s\) of the table each land a row, and shaped none of them",
                ),
            ):
                self._read(stream, {"append.only.ingestion": "true"})

    def test_changes_that_land_nothing_by_design_pass(self):
        # A DELETE of an append table with tombstones off, and a change a row filter leaves
        # out, land nothing on purpose: the batch moves on past them.
        rows, end = self._read(
            self._ONE_DELETE,
            {"append.only.ingestion": "true", "append.delete.tombstones": "false"},
        )
        self.assertEqual((list(rows), end["commit_lsn"]), ([], "102"))
        rows, end = self._read(
            self._ONE_INSERT, {"append.only.ingestion": "true", "row_filter": "id > 5"}
        )
        self.assertEqual((list(rows), end["commit_lsn"]), ([], "102"))

    def test_a_keyed_tables_delete_on_its_upsert_channel_passes(self):
        # A keyed table's upsert channel leaves DELETEs to its delete channel.
        bridge = FakeBridge()
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 100},
            {"op": "DELETE", "tx_id": 7, "lsn": 101, "row": {"id": 1, "value": "a"}},
            {"op": "COMMIT", "tx_id": 7, "lsn": 102},
            {"op": "TIMEOUT", "lsn": 103},
        ]
        connector = self.connector(bridge)

        rows, end = connector.read_table("app.orders", _stream_offset(), {})
        deletes, _ = connector.read_table_deletes("app.orders", _stream_offset(), {})

        self.assertEqual((list(rows), end["commit_lsn"]), ([], "102"))
        self.assertEqual([row["id"] for row in deletes], [1])

    def test_landing_records_counts_what_each_channel_lands(self):
        table = informix_module.Table.parse(_table(name="tw214", primary_keys=()), "demo")
        other = informix_module.Table.parse(_table(name="other", primary_keys=()), "demo")
        records = (
            {"op": "INSERT", "lsn": 101, "table": table.identity, "row": {"id": 1}},
            {"op": "DELETE", "lsn": 102, "table": table.identity, "row": {"id": 2}},
            {"op": "INSERT", "lsn": 103, "table": other.identity, "row": {"id": 3}},
        )
        tx = informix_module.CommittedTransaction(1, 100, 110, 110, records)
        count = informix_module._landing_records

        self.assertEqual(count(tx, (table,), False, True), 2)
        self.assertEqual(count(tx, (table,), False, False), 1)
        self.assertEqual(count(tx, (table,), True, False), 1)
        self.assertEqual(count(tx, (other,), False, True), 1)
        filtered = informix_module.dataclasses.replace(table, row_filter="id > 5")
        self.assertEqual(count(tx, (table, filtered), False, True), 0)


class StreamPollPastCheckpointTests(unittest.TestCase):
    """The bridge's poll: told the commit it must read past, it does not stop short of it."""

    @staticmethod
    def _poll(records, max_records, after=None, start_lsn=90):
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        # One record per read, so the poll checks its stop rule between every two.
        bridge.transport = FakeCdcTransport([[record] for record in records])
        bridge.cdc_spill = None
        bridge.cdc_read_after = after
        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
        ):
            return bridge.read_changes([], start_lsn, 1, max_records)

    def test_a_poll_from_an_old_begin_reads_on_past_what_its_checkpoint_served(self):
        # From the BEGIN of a transaction not yet processed (100) to the checkpoint's commit
        # (105), every transaction was served already. With cdc.max.records 1 the poll ended
        # after the first of them, with nothing open: every poll from 100 did, and the
        # stream stayed where it was. Told to read past 105, it reads on to the next commit.
        records = []
        for tx_id, lsn in ((1, 100), (2, 103), (3, 106)):
            records += [
                {"op": "BEGIN", "tx_id": tx_id, "lsn": lsn},
                {"op": "INSERT", "tx_id": tx_id, "lsn": lsn + 1, "row": {"id": tx_id}},
                {"op": "COMMIT", "tx_id": tx_id, "lsn": lsn + 2},
            ]

        short = self._poll(records, 1)
        past = self._poll(records, 1, after=105)

        self.assertEqual([r["lsn"] for r in short if r["op"] == "COMMIT"], [102])
        self.assertEqual([r["lsn"] for r in past if r["op"] == "COMMIT"], [102, 105, 108])

    def test_replayed_prefix_before_after_does_not_burn_record_budget(self):
        # Already-served records before ``after`` do not count toward cdc.max.records so a
        # restart from an earlier BEGIN still reads a full budget of new records.
        records = []
        for tx_id, lsn in ((1, 100), (2, 103), (3, 106), (4, 109), (5, 112), (6, 115)):
            records += [
                {"op": "BEGIN", "tx_id": tx_id, "lsn": lsn},
                {"op": "INSERT", "tx_id": tx_id, "lsn": lsn + 1, "row": {"id": tx_id}},
                {"op": "COMMIT", "tx_id": tx_id, "lsn": lsn + 2},
            ]

        out = self._poll(records, max_records=4, after=108)

        # tx 1..3 (commits 102, 105, 108) were replayed; tx 4 flips passed on COMMIT 111
        # (budget_records=1) and tx 5 adds 3 more records (budget_records=4), stopping
        # cleanly before tx 6.
        self.assertEqual(
            [r["lsn"] for r in out if r["op"] == "COMMIT"],
            [102, 105, 108, 111, 114],
        )

    def test_single_large_tx_at_start_lsn_reads_ahead_past_start_lsn(self):
        # A single transaction starting at start_lsn=100 exceeds cdc.max.records=3. Without
        # lookahead, closing at its COMMIT would pin unseen_begin_floor at 100 and force the
        # next poll to re-read the entire transaction. Lookahead reads just to the next
        # BEGIN > 100 (on a busy stream) or TIMEOUT (on an idle stream).
        big_tx = [
            {"op": "BEGIN", "tx_id": 1, "lsn": 100},
            {"op": "INSERT", "tx_id": 1, "lsn": 101, "row": {"id": 1}},
            {"op": "INSERT", "tx_id": 1, "lsn": 102, "row": {"id": 2}},
            {"op": "INSERT", "tx_id": 1, "lsn": 103, "row": {"id": 3}},
            {"op": "COMMIT", "tx_id": 1, "lsn": 110},
        ]
        busy = big_tx + [
            {"op": "BEGIN", "tx_id": 2, "lsn": 120},
            {"op": "INSERT", "tx_id": 2, "lsn": 121, "row": {"id": 4}},
            {"op": "COMMIT", "tx_id": 2, "lsn": 125},
        ]
        idle = big_tx + [{"op": "TIMEOUT", "lsn": 150}]

        busy_out = self._poll(busy, max_records=3, start_lsn=100)
        idle_out = self._poll(idle, max_records=3, start_lsn=100)

        self.assertEqual(
            [(r["op"], r["lsn"]) for r in busy_out][-2:],
            [("COMMIT", 110), ("BEGIN", 120)],
        )
        self.assertEqual(informix_module._unseen_begin_floor(busy_out, 100, False), 120)
        self.assertEqual(
            [(r["op"], r["lsn"]) for r in idle_out][-2:],
            [("COMMIT", 110), ("TIMEOUT", 150)],
        )
        self.assertIsNone(informix_module._unseen_begin_floor(idle_out, 100, True))


class SnapshotReconnectTests(unittest.TestCase):
    """A connection dropped mid read during an incremental snapshot is reset and
    the identical read reissued in place, mirroring the CDC poll's reconnect
    path, rather than surfacing as a stream failure.

    Regression: production tw305 crash-looped on ``SqliTransportError: truncated
    SQLI stream: needed 2, got 0`` mid-chunk because the snapshot page and
    key-bound reads had no reconnect wrapper -- only the CDC poll did.
    """

    def setUp(self):
        self._shared_state = tempfile.TemporaryDirectory()
        self._lakebase = _OfflineLakebase().install(self)

    def tearDown(self):
        self._shared_state.cleanup()

    def connector(self, bridge=None, **options):
        connector = InformixLakeflowConnect(
            {
                "database": "demo",
                "snapshot.staging.location": self._shared_state.name,
                "lakebase.password": "test-state-password",
                # Inject the bridge directly; keep the daemon readers off.
                "stream.partitioned": "false",
                **options,
            }
        )
        connector.set_registration_scope(hashlib.sha256(b"reconnect-pipeline").hexdigest()[:32])
        connector._bridge_instance = bridge or FakeBridge()
        return _drain_snapshots_inline(_read_cdc_directly(connector))

    def _drain(self, connector, options):
        """Read microbatches until the incremental block clears; return all rows."""

        offset: dict = {}
        collected = []
        for _ in range(100):
            rows, offset = connector.read_table("app.orders", offset, options)
            collected.extend(rows)
            if "incremental" not in offset:
                break
        else:
            self.fail("incremental snapshot did not converge")
        return collected, offset

    def _counting_reset(self, bridge):
        bridge.reset_calls = 0
        bridge.reset_transport = lambda: setattr(bridge, "reset_calls", bridge.reset_calls + 1)

    def test_incremental_chunk_retries_in_place_after_connection_drop(self):
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": str(i)} for i in range(1, 6)]
        self._counting_reset(bridge)
        real_chunk = bridge.snapshot_chunk
        drops = {"n": 0}

        def flaky_chunk(*args, **kwargs):
            # Drop the first two chunk reads, then serve the real page. The
            # cursor has not advanced, so the reissued read is identical.
            if drops["n"] < 2:
                drops["n"] += 1
                raise SqliTransportError("truncated SQLI stream: needed 2, got 0")
            return real_chunk(*args, **kwargs)

        bridge.snapshot_chunk = flaky_chunk
        connector = self.connector(bridge)

        with mock.patch.object(time, "sleep"):
            rows, offset = self._drain(connector, {"snapshot.page.size": "2"})

        self.assertEqual(drops["n"], 2)  # two drops absorbed in place
        self.assertEqual(bridge.reset_calls, 2)  # one transport reset per drop
        self.assertEqual([row["id"] for row in rows], [1, 2, 3, 4, 5])
        self.assertNotIn("incremental", offset, "the copy must still converge")

    def test_incremental_chunk_raises_after_reconnect_retries_exhausted(self):
        # A persistent drop must fail honestly rather than loop forever.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": str(i)} for i in range(1, 6)]
        self._counting_reset(bridge)

        def always_drops(*args, **kwargs):
            raise SqliTransportError("truncated SQLI stream: needed 2, got 0")

        bridge.snapshot_chunk = always_drops
        connector = self.connector(bridge)

        with mock.patch.object(time, "sleep"):
            with self.assertRaisesRegex(SqliTransportError, "truncated SQLI stream"):
                self._drain(connector, {"snapshot.page.size": "2"})
        # One reset per failed retry, bounded by the reconnect budget.
        self.assertEqual(bridge.reset_calls, informix_module._SNAPSHOT_RECONNECT_MAX_RETRIES)

    def test_key_bound_read_retries_in_place_after_connection_drop(self):
        # The seed's max_primary_key read (where the earlier tw305 timeout also
        # surfaced) recovers from a drop the same way.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": str(i)} for i in range(1, 4)]
        self._counting_reset(bridge)
        real_max = bridge.max_primary_key
        drops = {"n": 0}

        def flaky_max(*args, **kwargs):
            if drops["n"] < 1:
                drops["n"] += 1
                raise SqliTransportError("truncated SQLI stream: needed 2, got 0")
            return real_max(*args, **kwargs)

        bridge.max_primary_key = flaky_max
        connector = self.connector(bridge)

        with mock.patch.object(time, "sleep"):
            rows, offset = self._drain(connector, {"snapshot.page.size": "2"})

        self.assertEqual(drops["n"], 1)
        self.assertEqual(bridge.reset_calls, 1)
        self.assertEqual([row["id"] for row in rows], [1, 2, 3])
        self.assertNotIn("incremental", offset)

    def test_connection_drop_during_lease_loss_is_not_retried(self):
        # A deliberate lease-loss shutdown is not a blip: it must propagate at
        # once, never reset-and-retry, exactly as the CDC path treats it.
        bridge = FakeBridge()
        bridge.rows = [{"id": 1, "value": "a"}]
        bridge._connection_lease_lost = threading.Event()
        bridge._connection_lease_lost.set()
        self._counting_reset(bridge)

        def dropping_chunk(*args, **kwargs):
            raise SqliTransportError("truncated SQLI stream: needed 2, got 0")

        bridge.snapshot_chunk = dropping_chunk
        connector = self.connector(bridge)

        with mock.patch.object(time, "sleep"):
            with self.assertRaises(SqliTransportError):
                self._drain(connector, {"snapshot.page.size": "2"})
        self.assertEqual(bridge.reset_calls, 0, "a lease-loss drop must not reset/retry")


class SharedCdcOptionTests(unittest.TestCase):
    def setUp(self):
        self._shared_state = tempfile.TemporaryDirectory()
        self._lakebase = _OfflineLakebase().install(self)

    def tearDown(self):
        self._shared_state.cleanup()

    def _connector(self, **options):
        connector = InformixLakeflowConnect(
            {
                "database": "demo",
                "snapshot.staging.location": self._shared_state.name,
                "lakebase.password": "test-state-password",
                **options,
            }
        )
        connector._bridge_instance = FakeBridge()
        return connector

    def test_thread_count_defaults_to_quarter_of_pool(self):
        # Per-channel threads default to a quarter of the pool: with both channels sharded
        # independently that keeps total daemon slot demand (2K) near half the pool,
        # leaving room for consumer bootstrap reads and the snapshot drain.
        self.assertEqual(self._connector()._shared_cdc_thread_count(), 4)  # 16 // 4

    def test_thread_count_default_tracks_max_connections(self):
        self.assertEqual(
            self._connector(**{"max.concurrent.connections": "6"})._shared_cdc_thread_count(),
            1,  # 6 // 4 -> floored, then max(1, ...)
        )

    def test_thread_count_override(self):
        self.assertEqual(
            self._connector(**{"cdc.shared.reader.threads": "4"})._shared_cdc_thread_count(), 4
        )

    def test_thread_count_override_ignores_pool_size(self):
        self.assertEqual(
            self._connector(
                **{"cdc.shared.reader.threads": "8", "max.concurrent.connections": "6"}
            )._shared_cdc_thread_count(),
            8,
        )

    def test_invalid_shared_session_value_rejected(self):
        with self.assertRaises(ValueError):
            self._connector(**{"cdc.shared.session": "maybe"})

    def test_zero_reader_threads_rejected(self):
        with self.assertRaises(ValueError):
            self._connector(**{"cdc.shared.reader.threads": "0"})

    def test_zero_buffer_rejected(self):
        with self.assertRaises(ValueError):
            self._connector(**{"cdc.shared.buffer.max.records": "0"})

    def test_negative_startup_jitter_rejected(self):
        with self.assertRaises(ValueError):
            self._connector(**{"connection.startup.jitter.seconds": "-1"})

    def test_non_numeric_startup_jitter_rejected(self):
        with self.assertRaises(ValueError):
            self._connector(**{"connection.startup.jitter.seconds": "soon"})

    def test_zero_startup_jitter_accepted(self):
        # 0 is the disabled default and must construct.
        self._connector(**{"connection.startup.jitter.seconds": "0"})


class SnapshotFairnessOptionTests(unittest.TestCase):
    """Options that select and tune the snapshot-drain fairness strategies."""

    def setUp(self):
        self._shared_state = tempfile.TemporaryDirectory()
        self._lakebase = _OfflineLakebase().install(self)

    def tearDown(self):
        self._shared_state.cleanup()

    def _connector(self, **options):
        connector = InformixLakeflowConnect(
            {
                "database": "demo",
                "snapshot.staging.location": self._shared_state.name,
                "lakebase.password": "test-state-password",
                **options,
            }
        )
        connector._bridge_instance = FakeBridge()
        return connector

    def test_reader_threads_default_is_one_below_the_daemon_reservation(self):
        # The default sits one below the CDC-daemon reservation so the snapshot-drain
        # floor never collapses to 0 -- a low slot always stays reachable by consumer
        # reads even while drains hold their slots for whole scans. Pool 6 -> reservation
        # 2 -> 1 worker; pool 16 -> reservation 5 -> 4 workers.
        self.assertEqual(
            self._connector(**{"max.concurrent.connections": "6"})._snapshot_reader_thread_count(),
            1,
        )
        self.assertEqual(
            self._connector(**{"max.concurrent.connections": "16"})._snapshot_reader_thread_count(),
            4,
        )

    def test_reader_threads_default_tracks_explicit_reservation(self):
        # An explicit daemon.connection.reservation moves the default with it (one below).
        self.assertEqual(
            self._connector(
                **{"max.concurrent.connections": "16", "daemon.connection.reservation": "8"}
            )._snapshot_reader_thread_count(),
            7,
        )

    def test_reader_threads_default_floors_at_one(self):
        # A tiny pool (reservation 1) still gets a worker rather than 0.
        self.assertEqual(
            self._connector(**{"max.concurrent.connections": "2"})._snapshot_reader_thread_count(),
            1,
        )

    def test_reader_threads_override(self):
        # An explicit value wins regardless of pool size.
        self.assertEqual(
            self._connector(
                **{"snapshot.reader.threads": "4", "max.concurrent.connections": "6"}
            )._snapshot_reader_thread_count(),
            4,
        )

    def test_zero_reader_threads_rejected(self):
        with self.assertRaises(ValueError):
            self._connector(**{"snapshot.reader.threads": "0"})


class DaemonReaderFactoryMarkerTests(unittest.TestCase):
    """Both daemon reader factories tag their reader so its slot acquisition is floored."""

    def setUp(self):
        self._shared_state = tempfile.TemporaryDirectory()
        self._lakebase = _OfflineLakebase().install(self)

    def tearDown(self):
        self._shared_state.cleanup()

    def _connector(self, **options):
        connector = InformixLakeflowConnect(
            {
                "database": "demo",
                "snapshot.staging.location": self._shared_state.name,
                "lakebase.password": "test-state-password",
                **options,
            }
        )
        connector._bridge_instance = FakeBridge()
        return connector

    def test_cdc_reader_factory_sets_daemon_marker(self):
        reader = self._connector()._shared_cdc_reader_factory()()
        self.assertEqual(reader.options.get(informix_module._DAEMON_SLOT_MARKER_OPTION), "true")

    def test_cdc_reader_factory_drops_inherited_attempt_budget(self):
        # The daemon waits on the turnover watchdog, so a short per-read consumer budget
        # inherited from the read that made it must not cap that wait and send it back to
        # the end of the queue.
        connector = self._connector()
        connector._call_state().attempt_budget = 0.8
        reader = connector._shared_cdc_reader_factory()()
        self.assertIsNone(getattr(reader._call_state(), "attempt_budget", None))

    def test_snapshot_drain_reader_factory_sets_snapshot_daemon_marker(self):
        # The drain floors one band below the CDC daemon, so it carries the snapshot-daemon
        # marker -- not the CDC daemon marker, which would confine it to the CDC-contended
        # band and let a saturated CDC daemon starve it.
        reader = self._connector()._snapshot_drain_reader_factory()()
        self.assertEqual(
            reader.options.get(informix_module._SNAPSHOT_DAEMON_SLOT_MARKER_OPTION), "true"
        )
        self.assertNotEqual(reader.options.get(informix_module._DAEMON_SLOT_MARKER_OPTION), "true")

    def test_snapshot_drain_reader_inherits_connection_wait_timeout(self):
        # The worker waits for its slot using the same connection.wait.timeout.seconds the
        # consumer uses as the drain's idle window -- one knob governs both. The factory no
        # longer overrides it (the removed snapshot.drain.wait.seconds), so it passes through.
        connector = self._connector(**{"connection.wait.timeout.seconds": "1800"})
        reader = connector._snapshot_drain_reader_factory()()
        self.assertEqual(reader.options.get("connection.wait.timeout.seconds"), "1800")

    def test_snapshot_drain_reader_does_not_inject_connection_wait_timeout(self):
        # With nothing set, the factory injects no connection.wait.timeout.seconds of its
        # own -- the worker falls back to the same default as any other reader.
        reader = self._connector()._snapshot_drain_reader_factory()()
        self.assertIsNone(reader.options.get("connection.wait.timeout.seconds"))

    def test_snapshot_drain_reader_drops_inherited_attempt_budget(self):
        # A per-read attempt budget from the consumer would cap the slot wait below the
        # idle window, so the factory clears it on the worker's copy.
        connector = self._connector()
        connector._call_state().attempt_budget = 5.0
        reader = connector._snapshot_drain_reader_factory()()
        self.assertIsNone(getattr(reader._call_state(), "attempt_budget", None))


class SnapshotDaemonSeamTests(unittest.TestCase):
    """The drain pool end to end: the consumer frees its slot, a daemon worker drains and
    stages the table, and the consumer serves the staged pages."""

    def setUp(self):
        self._shared_state = tempfile.TemporaryDirectory()
        self._lakebase = _OfflineLakebase().install(self)

    def tearDown(self):
        self._shared_state.cleanup()

    def _options(self, **extra):
        return {
            "database": "demo",
            "snapshot.staging.location": self._shared_state.name,
            "lakebase.password": "test-state-password",
            "snapshot.mode": "initial",
            "stream.partitioned": "false",
            **extra,
        }

    def test_shared_read_drains_via_daemon_and_serves_pages(self):
        # A unique scope per invocation: the drain pool is a module-global keyed by scope,
        # and these classes are re-run under two file paths in one process, so a fixed
        # scope would make the second run reuse the first's pool + torn-down state.
        scope_hex = hashlib.sha256(os.urandom(16)).hexdigest()[:32]

        def fake_factory():
            reader = InformixLakeflowConnect(self._options())
            reader.set_registration_scope(scope_hex)
            reader._bridge_instance = FakeBridge()
            return _drain_snapshots_inline(reader)

        consumer = InformixLakeflowConnect(self._options(**{"snapshot.reader.threads": "1"}))
        consumer.set_registration_scope(scope_hex)
        consumer._bridge_instance = FakeBridge()
        # Give the daemon a fake-bridge reader factory sharing this test's offline state
        # and stage, so no real connection is attempted.
        consumer._snapshot_drain_reader_factory = lambda: fake_factory

        released = []
        original_release = consumer._release_worker_connection

        def spy_release(handled=None):
            released.append(True)
            return original_release(handled)

        consumer._release_worker_connection = spy_release

        rows, offset = consumer.read_table("app.orders", {}, {})
        rows = list(rows)

        self.assertTrue(rows, "the consumer served the daemon-staged snapshot")
        self.assertTrue(released, "the consumer freed its slot before waiting on the daemon")
        # A single-page snapshot serves its only (final) page and hands straight to the
        # stream; a multi-page one stays in the snapshot phase. Either way it advanced.
        self.assertIn(offset.get("phase"), ("snapshot", "stream"))

    def test_shared_read_serves_existing_manifest_without_daemon(self):
        # When a prior drain already published the manifest, the shared-mode consumer
        # serves it directly and never enqueues a daemon job.
        scope_hex = hashlib.sha256(os.urandom(16)).hexdigest()[:32]
        # The primer drains inline to pre-publish the manifest without a daemon.
        primer = _drain_snapshots_inline(InformixLakeflowConnect(self._options()))
        primer.set_registration_scope(scope_hex)
        primer._bridge_instance = FakeBridge()
        primer.read_table("app.orders", {}, {})

        consumer = InformixLakeflowConnect(self._options())
        consumer.set_registration_scope(scope_hex)
        consumer._bridge_instance = FakeBridge()

        def _boom():
            raise AssertionError("daemon path must not run when a manifest already exists")

        consumer._drain_via_snapshot_daemon = lambda *a, **k: _boom()

        rows, _ = consumer.read_table("app.orders", {}, {})
        self.assertTrue(list(rows))

    def test_shared_read_drops_state_connection_before_waiting(self):
        # Regression: the drain consumer must not hold its Lakebase connection across the
        # wait. The manifest probe just before the wait leaves psycopg idle inside a read
        # transaction, which Lakebase reaps as an idle-in-transaction timeout over a
        # multi-minute drain; the post-wait manifest read then died with
        # IdleInTransactionSessionTimeout. The consumer now drops the cached connection
        # first, so the post-wait read reopens a fresh one.
        scope_hex = hashlib.sha256(os.urandom(16)).hexdigest()[:32]

        def fake_factory():
            reader = InformixLakeflowConnect(self._options())
            reader.set_registration_scope(scope_hex)
            reader._bridge_instance = FakeBridge()
            return _drain_snapshots_inline(reader)

        consumer = InformixLakeflowConnect(self._options(**{"snapshot.reader.threads": "1"}))
        consumer.set_registration_scope(scope_hex)
        consumer._bridge_instance = FakeBridge()
        consumer._snapshot_drain_reader_factory = lambda: fake_factory

        seen = []
        original_reset = consumer._reset_lakebase_connection

        def spy_reset(owner=None):
            # Capture the connection cached at reset time (the manifest probe opened one)
            # and confirm the reset actually closes and clears it.
            seen.append(getattr(consumer, "_lakebase_conn", None))
            return original_reset(owner)

        consumer._reset_lakebase_connection = spy_reset

        rows, _ = consumer.read_table("app.orders", {}, {})

        self.assertTrue(list(rows), "the consumer served the daemon-staged snapshot")
        self.assertTrue(seen, "the consumer reset its Lakebase connection before the drain wait")
        pre_wait_conn = seen[0]
        self.assertIsNotNone(pre_wait_conn, "the manifest probe opened a state connection")
        self.assertTrue(pre_wait_conn.closed, "the pre-wait state connection was closed")
        self.assertIsNot(
            consumer._lakebase_conn,
            pre_wait_conn,
            "the post-wait manifest read reopened a fresh connection",
        )


class SnapshotIsolationOptionTests(unittest.TestCase):
    """The snapshot.isolation table option selects the SET ISOLATION level used by the
    monolithic initial snapshot, defaulting to the non-locking COMMITTED READ LAST
    COMMITTED."""

    def setUp(self):
        self._shared_state = tempfile.TemporaryDirectory()
        self._lakebase = _OfflineLakebase().install(self)

    def tearDown(self):
        self._shared_state.cleanup()

    def _connector(self, **options):
        connector = InformixLakeflowConnect(
            {
                "database": "demo",
                "snapshot.staging.location": self._shared_state.name,
                "lakebase.password": "test-state-password",
                "snapshot.mode": "initial",
                "stream.partitioned": "false",
                **options,
            }
        )
        # Unique scope per connector: staged snapshot state is keyed by scope and these
        # classes run under two file paths in one process, so a fixed scope would collide.
        connector.set_registration_scope(hashlib.sha256(os.urandom(16)).hexdigest()[:32])
        connector._bridge_instance = FakeBridge()
        return _drain_snapshots_inline(_read_cdc_directly(connector))

    def test_defaults_to_last_committed(self):
        self.assertEqual(self._connector()._snapshot_isolation({}), "COMMITTED READ LAST COMMITTED")

    def test_repeatable_read_selectable(self):
        self.assertEqual(
            self._connector()._snapshot_isolation({"snapshot.isolation": "repeatable_read"}),
            "REPEATABLE READ",
        )

    def test_token_is_whitespace_and_case_insensitive(self):
        self.assertEqual(
            self._connector()._snapshot_isolation(
                {"snapshot.isolation": "Committed Read Last Committed"}
            ),
            "COMMITTED READ LAST COMMITTED",
        )

    def test_invalid_value_raises(self):
        with self.assertRaises(ValueError):
            self._connector()._snapshot_isolation({"snapshot.isolation": "dirty_read"})

    def test_initial_snapshot_uses_last_committed_by_default(self):
        connector = self._connector()
        connector.read_table("app.orders", {}, {})
        self.assertEqual(
            connector._bridge_instance.snapshot_isolations, ["COMMITTED READ LAST COMMITTED"]
        )

    def test_initial_snapshot_honors_repeatable_read_table_option(self):
        connector = self._connector()
        connector.read_table("app.orders", {}, {"snapshot.isolation": "repeatable_read"})
        self.assertEqual(connector._bridge_instance.snapshot_isolations, ["REPEATABLE READ"])

    def test_bridge_emits_last_committed_set_isolation(self):
        # The transaction helper interpolates the isolation into the SET statement;
        # confirm the last-committed clause reaches Informix verbatim.
        class RecordingTransport:
            def __init__(self):
                self.sql = []

            def execute(self, sql, parameters=(), max_result_bytes=None):
                del parameters, max_result_bytes
                self.sql.append(sql)
                if "sysmaster:sysdatabases" in sql:
                    return [{"is_ansi": 0}]
                return []

            def execute_command(self, sql):
                self.sql.append(f"COMMAND:{sql}")

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"database": "demo"}
        bridge.config = {"database": "demo"}
        bridge.transport = RecordingTransport()

        with bridge._repeatable_read_transaction("COMMITTED READ LAST COMMITTED"):
            pass
        self.assertIn(
            "COMMAND:SET ISOLATION TO COMMITTED READ LAST COMMITTED", bridge.transport.sql
        )

    def test_bridge_rejects_unknown_isolation(self):
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"database": "demo"}
        bridge.config = {"database": "demo"}
        with self.assertRaises(informix_module.InformixError):
            with bridge._repeatable_read_transaction("DROP TABLE users"):
                pass
