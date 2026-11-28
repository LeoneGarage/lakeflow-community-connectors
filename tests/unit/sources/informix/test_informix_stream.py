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
    SqliTransportError,
    _committed_transactions,
    _drain_snapshots_inline,
    _no_warnings_from_this_thread,
    _OfflineLakebase,
    _read_cdc_directly,
    _stream_offset,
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
            list(reader.readBetweenOffsets(checkpoint, dict(checkpoint)))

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

        def spy_release():
            released.append(True)
            return original_release()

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
