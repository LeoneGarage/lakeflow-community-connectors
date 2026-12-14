"""Tests of informix_partitions.py.

Partitions, delete reads, the retry offsets of capacity, Volume and schema waits, and key
options.
"""

from __future__ import annotations

import codecs
import errno
import json
import time
import uuid
from decimal import Decimal
from unittest import mock

from informix_test_support import (
    ConnectionCapacityUnavailable,
    FakeBridge,
    InformixError,
    InformixLakeflowConnect,
    LakeflowContractCase,
    SharedStateAccessUnavailable,
    _incremental_reader_offset,
    _stream_offset,
    _table,
    informix_module,
    informix_modules,
)


class PartitionsContractTests(LakeflowContractCase):
    """The contract suite's tests of partitions: run against the in-memory bridge."""

    def test_a_page_descriptor_names_the_moved_rows_its_page_leaves_out(self):
        # The partitioned reader's driver plans a batch of staged pages as descriptors. An
        # executor has no manifest, so the descriptor of a page that leaves moved rows out
        # names them, and the other pages' descriptors carry nothing.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 6)]
        connector = self._partitioned_connector(
            bridge,
            **{"snapshot.page.size": "1", "stream.partitioned.snapshot.pages.per.batch": "3"},
        )
        first = connector.latest_offset("app.orders", {}, {})
        second = connector.latest_offset("app.orders", {}, first)
        moved = {
            "keys": ["id"],
            "rows": {"[2]": [1, 2]},
            "pages": {"1": ["[2]"]},
            "page": 4,
        }
        real_manifest = connector._read_snapshot_stage_manifest
        reads = []

        def manifest(*args):
            reads.append(args)
            return {**real_manifest(*args), "index_scan": {"moved": moved}}

        connector._read_snapshot_stage_manifest = manifest
        connector.__dict__.pop("_moved_rows", None)
        partitions = connector.get_partitions("app.orders", {}, first, second)
        # Planning the batch reads the manifest once: the descriptors take the moved rows
        # from that read.
        self.assertEqual(len(reads), 1)
        self.assertEqual([part["page_index"] for part in partitions], [1, 2, 3])
        self.assertEqual(partitions[0]["moved"], {"keys": ["id"], "rows": ["[2]"]})
        self.assertFalse(any("moved" in part for part in partitions[1:]))
        served = [
            row["id"]
            for part in partitions
            for row in connector.read_partition("app.orders", part, {})
        ]
        # Page 1 holds id 2, which it leaves out.
        self.assertEqual(served, [3, 4])

    def test_a_replayed_batch_is_transformed_by_the_table_its_replay_read(self):
        # A re-plan's recompute reads the table again, which an ALTER since had widened;
        # the transforms took the table looked up before it, and a NULL's NVL fallback
        # had the old scale.
        def amount(precision, scale):
            raw = _table()
            raw["columns"].append(
                {
                    "name": "amt",
                    "type_name": "DECIMAL",
                    "precision": precision,
                    "scale": scale,
                    "nullable": True,
                }
            )
            return raw

        bridge = FakeBridge()
        bridge.tables = [amount(5, 2)]
        connector = self._partitioned_connector(bridge)
        options = {"transform_columns": '{"amt": "NVL(amt, 1.5)"}'}
        connector._table("app.orders", options)  # the reader's cached table
        connector._partition_embedded_rows.clear()  # a re-plan: recomputed
        bridge.tables = [amount(12, 4)]

        def replay(name, _start, _end, replay_options):
            connector._refresh_table_schema(connector._table(name, replay_options), None)
            return [{"id": 1, "amt": None}]

        with mock.patch.object(connector, "_replay_embedded_range", side_effect=replay):
            partitions = connector.get_partitions(
                "app.orders", options, _stream_offset(5), _stream_offset(9)
            )
        rows = list(connector.read_partition("app.orders", partitions[0], options))
        self.assertEqual(str(rows[0]["amt"]), "1.5000")

    def test_a_retry_count_a_read_raised_is_kept_past_the_reset(self):
        # A chunk put back for a changed layout raises schema_transition_retry_count, which
        # the reset after every served read then took away again, from 1 to none to 1.
        connector = self.connector(FakeBridge())
        start = {**_stream_offset(10), "schema_transition_retry_count": 1}
        raised = {**_stream_offset(10), "schema_transition_retry_count": 2}
        _rows, end = connector._reset_retry_counts((iter(()), raised), start)
        self.assertEqual(end["schema_transition_retry_count"], 2)
        _rows, end = connector._reset_retry_counts((iter(()), dict(start)), start)
        self.assertNotIn("schema_transition_retry_count", end)

    def test_a_tables_text_is_measured_in_the_connections_database_codeset(self):
        connector = self.connector(FakeBridge(), **{"DB_LOCALE": "en_US.819"})
        self.assertEqual(
            codecs.lookup(connector._source_encoding({"DB_LOCALE": "en_US.utf8"})).name,
            "iso8859-1",
        )

    def test_missing_backlog_rank_leaves_the_budget_unchanged(self):
        # With no usable hint the budget must match the pre-hint behaviour exactly,
        # so a deployment without hints is not silently re-tuned.
        connector = self.connector()
        offset = dict(_stream_offset())
        offset["capacity_pressure"] = 3
        with mock.patch.object(informix_module.random, "uniform", lambda low, high: high):
            without = connector._capacity_attempt_budget(offset)
            ranked = dict(offset)
            ranked["backlog_rank"] = 0
            self.assertEqual(connector._capacity_attempt_budget(ranked), without)

    def test_a_served_read_keeps_its_freshly_measured_streak(self):
        # _reset_retry_counts clears the waiting-related keys, but the streak is a
        # measurement of the source that the just-completed read produced. Popping
        # it would make a permanently backlogged flow look caught up on every read
        # that happened to win a slot.
        connector = self.connector()
        end = {"commit_lsn": "9", "backlog_streak": 3}
        start = {"capacity_retry_count": 4, "capacity_pressure": 4, "backlog_rank": 5}

        _, reset = connector._reset_retry_counts((iter(()), end), start)

        self.assertEqual(reset.get("backlog_streak"), 3, "a served read discarded its measurement")
        self.assertNotIn("backlog_rank", reset)
        self.assertNotIn("capacity_retry_count", reset)

    def test_a_streak_only_offset_is_recognised_as_a_retry_offset(self):
        # A capacity-miss offset carries only bookkeeping keys. If backlog_streak
        # were not among the recognised set, an offset holding just it would be
        # mistaken for a real checkpoint and fail validation for want of a
        # commit_lsn.
        self.assertEqual(
            InformixLakeflowConnect._effective_start_offset({"backlog_streak": 2}),
            {},
        )

    def test_zero_capacity_retry_delay_blocks_fully_but_still_yields_for_continuous(self):
        # A continuous flow with delay=0 opts into the full connection.wait.timeout
        # acquisition wait (budget None = block fully), giving each read the
        # maximum chance to claim a slot. It STILL yields rather than fails when
        # the wait exhausts -- only a triggered flow raises. And with delay=0 there
        # is no inter-read sleep before the next attempt.
        bridge = FakeBridge()
        bridge.get_table = mock.Mock(
            side_effect=ConnectionCapacityUnavailable("capacity exhausted")
        )
        connector = self.connector(bridge, **{"capacity.retry.max.delay.seconds": "0"})

        with mock.patch.object(informix_module.time, "sleep") as sleep:
            rows, offset = connector.read_table("app.orders", _stream_offset(), {})
            self.assertEqual(list(rows), [])
            self.assertEqual(offset["capacity_retry_count"], 1)
            delete_rows, delete_offset = connector.read_table_deletes(
                "app.orders", _stream_offset(), {}
            )
            self.assertEqual(list(delete_rows), [])
            self.assertEqual(delete_offset["capacity_retry_count"], 1)
        # No inter-read delay at 0.
        for call in sleep.call_args_list:
            self.assertEqual(call.args[0], 0)
        # Block-fully: no short acquisition budget is published, so the reader
        # waits out the full connection.wait.timeout.seconds before yielding.
        self.assertIsNone(connector._capacity_attempt_budget(_stream_offset()))

    def test_triggered_flow_blocks_fully_regardless_of_capacity_retry_delay(self):
        # A triggered flow drains and terminates, so it must block for the full
        # connection.wait.timeout.seconds to actually acquire a slot -- it never
        # uses the continuous yield budget. capacity.retry.max.delay.seconds
        # governs only the continuous yield/backoff and is irrelevant here, so a
        # triggered flow gets a None (block-fully) budget for EVERY value of it.
        # Regression: a positive delay (including the default 5) wrongly handed
        # triggered flows a sub-second budget, so they gave up in <1s under
        # contention and failed the update instead of waiting for a slot.
        for delay in ("0", "5", "60"):
            with self.subTest(delay=delay):
                connector = self.connector(**{"capacity.retry.max.delay.seconds": delay})
                connector.prepare_for_trigger_available_now()
                self.assertIsNone(connector._capacity_attempt_budget(_stream_offset()))

    def test_default_triggered_flow_blocks_fully(self):
        # The default capacity.retry.max.delay.seconds (5) must not leak the
        # continuous yield budget into a triggered flow.
        connector = self.connector()
        connector.prepare_for_trigger_available_now()
        self.assertIsNone(connector._capacity_attempt_budget(_stream_offset()))

    def test_capacity_delay_ignored_for_non_stream_reads(self):
        # Snapshot reads (and, by default, the in-progress incremental snapshot
        # reader phase) are bulk, latency-tolerant work, so with a positive
        # capacity.retry.max.delay.seconds they should still block the full wait
        # (budget None) rather than spend the short stream-phase budget. A first
        # read (no offset), the blocking snapshot phase, and a default incremental
        # reader offset are all non-stream for capacity.
        connector = self.connector(**{"capacity.retry.max.delay.seconds": "5"})
        snapshot = dict(_stream_offset())
        snapshot["phase"] = "snapshot"
        for label, off in (
            ("first-read", {}),
            ("snapshot", snapshot),
            ("incremental", _incremental_reader_offset()),
        ):
            with self.subTest(phase=label):
                self.assertIsNone(connector._capacity_attempt_budget(off))
                self.assertEqual(connector._effective_capacity_retry_delay(off), 0.0)

    def test_incremental_snapshot_blocking_defaults_to_true(self):
        # The incremental reader phase (phase==stream WITH an incremental block)
        # blocks for a slot by default, like the consistent snapshot -- distinct
        # from steady-state stream, which uses the yield budget.
        connector = self.connector(**{"capacity.retry.max.delay.seconds": "5"})
        incremental = _incremental_reader_offset()
        self.assertIsNone(connector._capacity_attempt_budget(incremental))
        self.assertEqual(connector._effective_capacity_retry_delay(incremental), 0.0)
        # A pure stream read (no incremental block) still uses the budget.
        self.assertIsNotNone(connector._capacity_attempt_budget(_stream_offset()))

    def test_incremental_snapshot_blocking_false_uses_yield_budget(self):
        # With snapshot.incremental.blocking=false the incremental reader phase is
        # treated as stream: a positive delay gives it the bounded yield budget
        # and the configured inter-read backoff instead of blocking fully.
        connector = self.connector(
            **{
                "capacity.retry.max.delay.seconds": "5",
                "snapshot.incremental.blocking": "false",
            }
        )
        incremental = _incremental_reader_offset()
        self.assertEqual(connector._effective_capacity_retry_delay(incremental), 5.0)
        self.assertIsNotNone(connector._capacity_attempt_budget(incremental))

    def test_incremental_snapshot_blocking_triggered_always_blocks(self):
        # A triggered flow blocks fully regardless of snapshot.incremental.blocking.
        for blocking in ("true", "false"):
            with self.subTest(blocking=blocking):
                connector = self.connector(
                    **{
                        "capacity.retry.max.delay.seconds": "5",
                        "snapshot.incremental.blocking": blocking,
                    }
                )
                connector.prepare_for_trigger_available_now()
                self.assertIsNone(connector._capacity_attempt_budget(_incremental_reader_offset()))

    def test_incremental_blocking_survives_capacity_retry_round_trip(self):
        # The blocking classification depends on the incremental block being
        # present in the start offset. A starved read yields via
        # _capacity_retry_offset, whose (bumped) offset becomes the next read's
        # start offset -- so the incremental block must survive that round trip,
        # keeping the read blocking (budget None) across consecutive misses rather
        # than silently degrading to the stream yield budget.
        connector = self.connector(**{"capacity.retry.max.delay.seconds": "5"})
        offset = _incremental_reader_offset()
        with mock.patch.object(time, "sleep"):
            for _ in range(3):
                self.assertIsNone(connector._capacity_attempt_budget(offset))
                offset = connector._capacity_retry_offset(offset)
        # The block (and thus the blocking classification) is still there.
        self.assertIn("incremental", offset)
        self.assertIsNone(connector._capacity_attempt_budget(offset))

    def test_capacity_delay_used_for_stream_reads(self):
        # The steady-state stream phase uses the configured delay: a short bounded
        # budget (not None) and the configured inter-read backoff.
        connector = self.connector(**{"capacity.retry.max.delay.seconds": "5"})
        stream = _stream_offset()
        self.assertEqual(connector._effective_capacity_retry_delay(stream), 5.0)
        self.assertIsNotNone(connector._capacity_attempt_budget(stream))

    def test_replay_blocks_for_the_full_connection_wait(self):
        connector = self.connector(**{"capacity.retry.max.delay.seconds": "5"})
        stream = _stream_offset()

        self.assertIsNotNone(connector._capacity_attempt_budget(stream))
        self.assertIsNone(connector._capacity_attempt_budget(stream, replaying=True))

        with connector._capacity_attempt(stream, replaying=True):
            self.assertIsNone(getattr(connector._call_state(), "attempt_budget", None))

    def test_zero_capacity_delay_blocks_fully_in_every_phase(self):
        # delay=0 already means "block fully in every phase", so the non-stream
        # override changes nothing there: every phase stays None / 0.
        connector = self.connector(**{"capacity.retry.max.delay.seconds": "0"})
        snapshot = dict(_stream_offset())
        snapshot["phase"] = "snapshot"
        for off in ({}, snapshot, _stream_offset()):
            self.assertIsNone(connector._capacity_attempt_budget(off))
            self.assertEqual(connector._effective_capacity_retry_delay(off), 0.0)

    def test_capacity_retry_max_retries_is_configurable(self):
        # The consecutive-miss cap that ends yielding and fails is tunable; a
        # continuous reader raises once it has missed this many times in a row.
        bridge = FakeBridge()
        bridge.get_table = mock.Mock(
            side_effect=ConnectionCapacityUnavailable("capacity exhausted")
        )
        connector = self.connector(bridge, **{"capacity.retry.max.retries": "3"})
        self.assertEqual(connector._capacity_retry_max_retries(), 3)

        # Below the cap: yields and bumps the count rather than raising.
        below = dict(_stream_offset())
        below["capacity_retry_count"] = 2
        with mock.patch.object(informix_module.time, "sleep"):
            rows, offset = connector.read_table("app.orders", below, {})
        self.assertEqual(list(rows), [])
        self.assertEqual(offset["capacity_retry_count"], 3)

        # At the cap: fails loudly.
        at_cap = dict(_stream_offset())
        at_cap["capacity_retry_count"] = 3
        with (
            mock.patch.object(informix_module.time, "sleep"),
            self.assertRaisesRegex(ConnectionCapacityUnavailable, "continuous retry limit"),
        ):
            connector.read_table("app.orders", at_cap, {})

    def test_capacity_retry_max_retries_is_validated(self):
        for value in ("0", "-1"):
            with (
                self.subTest(value=value),
                self.assertRaisesRegex(ValueError, "capacity.retry.max.retries"),
            ):
                self.connector(
                    **{"capacity.retry.max.retries": value}
                )._capacity_retry_max_retries()

    def test_capacity_retry_delay_defaults_to_five_seconds(self):
        # Briefly 8.0 to cut how often starved readers touched the shared Volume,
        # whose FUSE mount disconnects with ENOTCONN under sustained write
        # frequency (Databricks ES-1604921 / ES-1614902). Slots are Postgres rows
        # now, which absorb that sweep rate without noticing, so the narrower
        # range is restored: a freed slot no longer sits idle up to 8s before a
        # waiter re-sweeps for it.
        self.assertEqual(informix_module._DEFAULT_CAPACITY_RETRY_MAX_DELAY_SECONDS, 5.0)
        self.assertEqual(self.connector()._capacity_retry_max_delay(), 5.0)

    def test_a_zero_configured_delay_still_means_no_spacing(self):
        """`0` documents "block the full wait, no inter-read spacing".

        The floor must not invert the jitter bounds and reintroduce a pause, or
        `capacity.retry.max.delay.seconds=0` would silently stop meaning what the
        README says it means.
        """

        connector = self.connector(**{"capacity.retry.max.delay.seconds": "0"})
        slept: list[float] = []
        with mock.patch.object(informix_module.time, "sleep", side_effect=slept.append):
            connector._capacity_retry_offset(_stream_offset())

        self.assertEqual(slept, [0.0])

    def test_a_retry_only_dropped_mount_offset_is_not_mistaken_for_checkpoint_state(self):
        """A yield-only offset must still resolve to "no checkpoint yet".

        The framework may hand back an offset carrying nothing but retry
        bookkeeping. If dropped_mount_retry_count were not recognised as a retry
        field, _effective_start_offset would treat it as a real stream checkpoint
        and the reader would resume from a position that does not exist.
        """

        connector = self.connector(FakeBridge())
        self.assertEqual(connector._effective_start_offset({"dropped_mount_retry_count": 2}), {})

    def test_shared_state_checkpoint_retries_are_bounded_and_validated(self):
        connector = self.connector(FakeBridge())
        with self.assertRaisesRegex(ValueError, "shared_state_retry_count"):
            connector._effective_start_offset({"shared_state_retry_count": -1})
        checkpoint = {
            **_stream_offset(),
            "shared_state_retry_count": informix_module._SHARED_STATE_ACCESS_MAX_RETRIES,
        }
        with self.assertRaisesRegex(SharedStateAccessUnavailable, "retry limit"):
            connector._shared_state_retry_offset(checkpoint)

    def test_partitioned_pages_per_batch_must_be_positive(self):
        with self.assertRaises(ValueError):
            self._partitioned_connector(**{"stream.partitioned.snapshot.pages.per.batch": "0"})

    def test_a_replanned_snapshot_batch_refuses_a_schema_changed_since(self):
        # get_partitions re-plans an uncommitted batch after a restart with no latest_offset
        # to check drift first: it served the logged pages under the new schema, and the
        # first batch's by the fingerprint its end pinned.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 5)]
        options = {"snapshot.page.size": "1", "stream.partitioned.snapshot.pages.per.batch": "1"}
        planned = self._partitioned_connector(bridge, registration_scope="replan", **options)
        first = planned.latest_offset("app.orders", {}, {})
        second = planned.latest_offset("app.orders", {}, first)
        self.assertEqual(second["phase"], "snapshot")
        bridge.tables[0]["columns"].append({"name": "added", "type_name": "INTEGER"})
        for start, end in (({}, first), (first, second)):
            with self.subTest(start=bool(start)):
                restarted = self._partitioned_connector(
                    bridge, registration_scope="replan", **options
                )
                with self.assertRaisesRegex(InformixError, "schema changed"):
                    restarted.get_partitions("app.orders", {}, start, end)

    def test_partitioned_page_read_touches_no_bridge(self):
        # read_partition serves a staged page from identity strings only -- it must
        # make no Informix catalog call, so it is safe to run on an executor.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 6)]
        connector = self._partitioned_connector(
            bridge,
            **{"snapshot.page.size": "1", "stream.partitioned.snapshot.pages.per.batch": "3"},
        )
        first = connector.latest_offset("app.orders", {}, {})
        second = connector.latest_offset("app.orders", {}, first)
        partitions = connector.get_partitions("app.orders", {}, first, second)
        self.assertTrue(partitions and all(p["kind"] == "page" for p in partitions))

        bridge.get_table = mock.Mock(wraps=bridge.get_table)
        served = []
        for part in partitions:
            served.extend(connector.read_partition("app.orders", part, {}))

        bridge.get_table.assert_not_called()
        # Page 0 (id 1) was served by the bootstrap microbatch; this fan-out covers
        # pages 1..3, which hold ids 2, 3, 4.
        self.assertEqual([row["id"] for row in served], [2, 3, 4])

    def test_a_snapshot_only_read_after_a_retry_keeps_its_end(self):
        # A snapshot-only table's read ends with no offset. After a capacity or mount retry
        # its start carries the retry's count, and the reset of those counts took dict(None):
        # TypeError, the same offset replayed, and the flow stuck.
        connector = self._partitioned_connector()
        rows = iter([{"id": 1}])
        result = connector._reset_retry_counts((rows, None), {"capacity_retry_count": 1})
        self.assertEqual(result, (rows, None))

    def test_partition_planning_looks_the_table_up_without_waiting_for_capacity(self):
        # A re-plan after a restart reaches get_partitions with no table cached. Its catalog
        # lookup must not queue behind running reads for a slot, and the session it opened
        # must be given back even when the lookup fails.
        connector = self._partitioned_connector()
        bypass = []

        def lookup(*_args, **_kwargs):
            bypass.append(getattr(connector._call_state(), "bypass_capacity", False))
            raise ValueError("lookup failed")

        with (
            mock.patch.object(connector, "_table", side_effect=lookup),
            mock.patch.object(connector, "_release_worker_connection") as release,
            self.assertRaises(ValueError),
        ):
            connector.get_partitions("app.orders", {}, _stream_offset(90), _stream_offset(95))

        self.assertEqual(bypass, [True])
        release.assert_called_once()

    def test_a_served_snapshots_schema_check_gives_its_session_back(self):
        # A staged snapshot's batch planned again (no refresh since the driver restarted, or a
        # minute on) checks the live schema. Outside a metadata lookup it waited for a slot,
        # then kept the slot and its session for the stage, and after a last batch for good.
        connector = self._partitioned_connector()
        table = connector._table("app.orders", {})
        start = {
            "phase": "snapshot",
            "schema_fingerprint": informix_module._schema_fingerprint(table),
        }
        bypass = []

        def refresh(checked, _expected):
            bypass.append(getattr(connector._call_state(), "bypass_capacity", False))
            return checked

        connector._snapshot_schema_refreshed_at.clear()
        with (
            mock.patch.object(connector, "_refresh_table_schema", side_effect=refresh),
            mock.patch.object(connector, "_release_worker_connection") as release,
        ):
            connector._served_snapshot_table(table, start, None)

        self.assertEqual(bypass, [True])
        release.assert_called_once()

    def test_an_embedded_replay_is_not_retried_by_the_plan(self):
        # get_partitions' embedded replay is a real read with its own dropped-mount handling
        # (a replay fails rather than return fewer rows), so the plan's in-place retry,
        # meant for the staged-page and .unl serves, leaves it alone.
        connector = self._partitioned_connector()
        dropped = OSError(errno.ENOTCONN, "Transport endpoint is not connected")
        with (
            mock.patch.object(connector, "_replay_embedded_range", side_effect=dropped) as replay,
            mock.patch.object(informix_module.time, "sleep") as slept,
            self.assertRaises(OSError),
        ):
            connector.get_partitions("app.orders", {}, _stream_offset(90), _stream_offset(95))
        replay.assert_called_once()
        slept.assert_not_called()

    def test_partitioned_bootstrap_serves_page_zero_from_the_stage(self):
        # The first microbatch drains the snapshot and serves page 0. Page 0 reaches the
        # executor as a staged-page partition like every later page, not as rows embedded
        # in the descriptor, which the executor parses whole: a wide table's page passed
        # serverless's 1 GB Python limit that way. The driver keeps no decoded rows for it.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 4)]
        connector = self._partitioned_connector(bridge, **{"snapshot.page.size": "2"})

        end = connector.latest_offset("app.orders", {}, {})
        self.assertEqual((end["phase"], end["snapshot"]["page_index"]), ("snapshot", 1))
        self.assertEqual(connector._partition_embedded_rows, {})
        partitions = connector.get_partitions("app.orders", {}, {}, end)

        self.assertEqual([(p["kind"], p["page_index"]) for p in partitions], [("page", 0)])
        self.assertEqual([row["id"] for row in self._served(connector, partitions)], [1, 2])

    def test_partitioned_bootstrap_of_a_one_page_snapshot_serves_the_page(self):
        # A snapshot that fits in one page goes straight to the stream phase; that first
        # microbatch's only page is served from the stage too.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 4)]
        connector = self._partitioned_connector(bridge)

        end = connector.latest_offset("app.orders", {}, {})
        self.assertEqual(end["phase"], "stream")
        partitions = connector.get_partitions("app.orders", {}, {}, end)

        self.assertEqual([(p["kind"], p["page_index"]) for p in partitions], [("page", 0)])
        self.assertEqual([row["id"] for row in self._served(connector, partitions)], [1, 2, 3])

    def test_partitioned_bootstrap_without_a_staged_snapshot_stays_embedded(self):
        # A first microbatch that stages nothing (cdc_only starts at the current log
        # position) has no page to serve and keeps the embedded path.
        connector = self._partitioned_connector(**{"snapshot.mode": "cdc_only"})

        end = connector.latest_offset("app.orders", {}, {})
        partitions = connector.get_partitions("app.orders", {}, {}, end)

        self.assertEqual([p["kind"] for p in partitions], ["embedded"])

    def test_an_embedded_partition_carries_transformed_values_only(self):
        # The descriptor goes from the driver through Spark to an executor. It carried the
        # rows as read, so the raw values transform_columns keeps out of Spark were in it;
        # they are transformed on the driver now, and the executor does not do it again.
        connector = self._partitioned_connector()
        options = {"transform_columns": '{"value": "UPPER(value)"}'}
        start = {"phase": "stream", "commit_lsn": "5"}
        rows = [{"id": 7, "value": "secret"}]
        with mock.patch.object(
            connector,
            "_read_upserts",
            return_value=(iter(rows), {"phase": "stream", "commit_lsn": "9"}),
        ):
            end = connector.latest_offset("app.orders", options, start)
            partitions = connector.get_partitions("app.orders", options, start, end)
        self.assertNotIn("secret", json.dumps(partitions))
        out = [
            row
            for part in partitions
            for row in connector.read_partition("app.orders", part, options)
        ]
        self.assertEqual(out, [{"id": 7, "value": "SECRET"}])
        # A replay after a driver restart (cache empty) is transformed on the driver too.
        connector._partition_embedded_rows.clear()
        with mock.patch.object(
            connector,
            "_read_upserts",
            return_value=(iter(rows), {"phase": "stream", "commit_lsn": "9"}),
        ):
            replayed = connector.get_partitions("app.orders", options, start, end)
        self.assertNotIn("secret", json.dumps(replayed))

    def test_partitioned_cache_miss_replay_routes_the_delete_flow(self):
        connector = self._partitioned_connector(**{"isDeleteFlow": "true"})
        start = {"phase": "stream", "commit_lsn": "5"}
        end = {"phase": "stream", "commit_lsn": "6"}
        seen = []

        def read_table_deletes(name, start_offset, opts):
            seen.append(dict(opts))
            return iter([{"id": 1}]), dict(end)

        with (
            mock.patch.object(connector, "_read_deletes", side_effect=read_table_deletes),
            mock.patch.object(connector, "_read_upserts") as upserts,
        ):
            partitions = connector.get_partitions("app.orders", {}, start, end)
        self.assertEqual(
            partitions, [{"kind": "embedded", "rows": [{"id": 1}], "transformed": True}]
        )
        self.assertEqual(seen[0][informix_module._REPLAY_STOP_LSN_OPTION], "6")
        upserts.assert_not_called()

    def test_partitioned_batch_get_partitions_falls_back(self):
        # The 2-arg (batch) form must raise so LakeflowBatchReader falls back to a
        # single non-partitioned read_table batch.
        connector = self._partitioned_connector()
        with self.assertRaises(NotImplementedError):
            connector.get_partitions("app.orders", {})

    def test_partitioned_embedded_rows_survive_json_and_round_trip(self):
        # F1: the framework JSON-serializes every partition descriptor
        # (InputPartition(json.dumps(descriptor))). read_table rows carry native
        # Decimal / bytes, which json cannot encode, so get_partitions must emit a
        # JSON-safe descriptor and read_partition must reconstruct the exact values.
        # The other embedded tests use int/str rows and so never crossed this boundary.
        connector = self._partitioned_connector()
        start = {"phase": "stream", "commit_lsn": "5"}
        row = {"id": 1, "amount": Decimal("10.50"), "blob": b"\x00\xffdata"}
        with mock.patch.object(
            connector,
            "_read_upserts",
            return_value=(iter([dict(row)]), {"phase": "stream", "commit_lsn": "6"}),
        ):
            connector.latest_offset("app.orders", {}, start)
            partitions = connector.get_partitions(
                "app.orders", {}, start, {"phase": "stream", "commit_lsn": "6"}
            )
        # The framework serializes the descriptor with json.dumps; it must not raise.
        wire = json.dumps(partitions[0])
        restored = json.loads(wire)
        served = list(connector.read_partition("app.orders", restored, {}))
        self.assertEqual(served, [row])
        self.assertIsInstance(served[0]["amount"], Decimal)
        self.assertEqual(served[0]["blob"], b"\x00\xffdata")

    def test_an_auto_snapshot_delete_seed_reads_the_live_layout(self):
        # The resnapshot ran under the live layout; a delete reader whose cached table
        # predates a column added since still finds the boundary rather than failing on
        # the mismatch.
        bridge = FakeBridge()
        bridge.minimum = 91
        bridge.now = 150
        checkpoint = _stream_offset(90)
        checkpoint["pipeline_scope"] = "f" * 32
        options = {"snapshot.mode": "auto_snapshot"}
        deletes = self.connector(bridge)
        stale = deletes._table("app.orders", {})
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        self.connector(bridge, registration_scope="test-pipeline").read_table(
            "app.orders", checkpoint, dict(options, **{"snapshot.page.size": "1"})
        )

        with mock.patch.object(deletes, "_table", return_value=stale):
            _, seeded = deletes.read_table_deletes("app.orders", checkpoint, options)

        self.assertEqual(seeded["commit_lsn"], "150")

    def test_a_replay_of_a_copy_step_that_read_a_chunk_reads_it_after_a_later_change(self):
        # A copy batch stepped to a new schema and read a chunk under it, then another
        # column was added before the batch committed. Replayed, the step is one the live
        # layout moved past, but the batch read a chunk: the replay reads it, under the live
        # layout, to the committed cursor.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 5)]
        options = {"snapshot.mode": "incremental", "snapshot.page.size": "1"}

        def connector(scope):
            return self.connector(bridge, registration_scope=scope)

        _, start = connector("update-a").read_table("app.orders", {}, dict(options))
        bridge.tables[0]["columns"].append({"name": "b", "type_name": "INTEGER", "nullable": True})
        bridge.rows = [dict(row, b=None) for row in bridge.rows]
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        rows, end = connector("update-b").read_table("app.orders", start, dict(options))
        original = [row["id"] for row in rows]
        self.assertNotEqual(end["incremental"]["last_pk"], start["incremental"]["last_pk"])
        bridge.tables[0]["columns"].append({"name": "c", "type_name": "INTEGER", "nullable": True})
        bridge.rows = [dict(row, c=None) for row in bridge.rows]
        bridge.now = 140

        replayed = connector("update-c")._replay_embedded_range(
            "app.orders", start, end, dict(options)
        )

        self.assertEqual([row["id"] for row in replayed], original)

    def test_an_initial_copy_replay_keeps_polling_change_data_a_poll_left_short(self):
        # The copy's first batch read changes after its boundary along with chunk 0. Its
        # replay starts from no offset, and a first poll short of the logged end keeps
        # polling from where it stopped, as a replay from a position does.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 5)]
        options = {"snapshot.mode": "incremental", "snapshot.page.size": "1"}
        changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 100},
            {
                "op": "INSERT",
                "tx_id": 7,
                "lsn": 101,
                "table": "demo:app.orders",
                "row": {"id": 7, "value": "g"},
            },
            {"op": "COMMIT", "tx_id": 7, "lsn": 102},
            {"op": "BEGIN", "tx_id": 8, "lsn": 104},
            {
                "op": "INSERT",
                "tx_id": 8,
                "lsn": 105,
                "table": "demo:app.orders",
                "row": {"id": 8, "value": "h"},
            },
            {"op": "COMMIT", "tx_id": 8, "lsn": 106},
            {"op": "TIMEOUT", "lsn": 110},
        ]
        bridge.changes = changes
        connector = self.connector(bridge)
        rows, end = connector.read_table("app.orders", {}, dict(options))
        original = sorted(row["id"] for row in rows)
        self.assertEqual(end["commit_lsn"], "106")
        short = changes[:3] + [{"op": "TIMEOUT", "lsn": 103}]
        polls = []

        def read_changes(tables, start_lsn, timeout_seconds, max_records):
            polls.append(start_lsn)
            return list(short if len(polls) == 1 else changes)

        with mock.patch.object(bridge, "read_changes", side_effect=read_changes):
            replayed = list(connector._replay_embedded_range("app.orders", {}, end, dict(options)))

        self.assertEqual(sorted(row["id"] for row in replayed), original)

    def test_a_chunked_replay_keeps_polling_change_data_a_poll_left_short(self):
        # An incremental batch read its changes and a chunk. Replayed, its first change poll
        # stops short of the committed end (a direct poll caps what the shared reader had
        # delivered in one go): the replay polls on from there without reading the chunk
        # twice, and lands on the logged end.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 5)]
        options = {"snapshot.mode": "incremental", "snapshot.page.size": "1"}
        connector = self.connector(bridge)
        _, start = connector.read_table("app.orders", {}, dict(options))
        changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 100},
            {
                "op": "INSERT",
                "tx_id": 7,
                "lsn": 101,
                "table": "demo:app.orders",
                "row": {"id": 7, "value": "g"},
            },
            {"op": "COMMIT", "tx_id": 7, "lsn": 102},
            {"op": "BEGIN", "tx_id": 8, "lsn": 104},
            {
                "op": "INSERT",
                "tx_id": 8,
                "lsn": 105,
                "table": "demo:app.orders",
                "row": {"id": 8, "value": "h"},
            },
            {"op": "COMMIT", "tx_id": 8, "lsn": 106},
            {"op": "TIMEOUT", "lsn": 110},
        ]
        bridge.now = 120
        bridge.changes = changes
        rows, end = connector.read_table("app.orders", start, dict(options))
        original = sorted(row["id"] for row in rows)
        self.assertEqual(end["commit_lsn"], "106")
        short = changes[:3] + [{"op": "TIMEOUT", "lsn": 103}]
        polls = []

        def read_changes(tables, start_lsn, timeout_seconds, max_records):
            polls.append(start_lsn)
            return list(short if len(polls) == 1 else changes)

        with (
            mock.patch.object(bridge, "read_changes", side_effect=read_changes),
            mock.patch.object(bridge, "snapshot_chunk", wraps=bridge.snapshot_chunk) as chunks,
        ):
            replayed = list(
                connector._replay_embedded_range("app.orders", start, end, dict(options))
            )

        self.assertEqual(sorted(row["id"] for row in replayed), original)
        self.assertEqual(len(polls), 2)
        # The second poll starts at the committed cursor and reads no chunk.
        self.assertEqual(chunks.call_count, 1)

    def test_a_partitioned_resnapshots_first_batch_leaves_page_0_to_the_stage(self):
        # auto_snapshot replaced an expired checkpoint with a one-page blocking snapshot.
        # latest_offset read page 0 on the driver and kept its rows for get_partitions,
        # which served the page from the stage instead: read twice, and the driver's copy
        # held until the next batch. Page 0 waits for get_partitions, as an initial
        # snapshot's does.
        bridge = FakeBridge()
        bridge.rows = [{"id": 1, "value": "a"}]
        bridge.minimum = 91
        bridge.now = 150
        checkpoint = _stream_offset(90)
        checkpoint["pipeline_scope"] = "f" * 32
        options = {"snapshot.mode": "auto_snapshot", "snapshot.scan": "cursor"}
        connector = self._partitioned_connector(bridge, registration_scope="u1")

        end = connector.latest_offset("app.orders", dict(options), checkpoint)

        self.assertEqual(end["phase"], "stream")
        self.assertEqual(connector._partition_embedded_rows, {})
        partitions = connector.get_partitions("app.orders", dict(options), checkpoint, end)
        served = [
            row["id"]
            for partition in partitions
            for row in connector.read_partition("app.orders", partition, dict(options))
        ]
        self.assertEqual(served, [1])

    def test_a_range_ending_before_the_first_chunk_copies_none_on_replay(self):
        # The range's end is in the copy with no chunk copied yet (a retry yield of a seed).
        # Its stop cursor was null, which drains the copy to max_pk: the replay copied the
        # table and failed short of the cursor Spark logged. It copies no chunk.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": str(i)} for i in range(1, 6)]
        options = {"snapshot.mode": "incremental", "snapshot.page.size": "2"}
        connector = self.connector(bridge)
        _, first = connector.read_table("app.orders", {}, dict(options))
        self.assertIn("incremental", first)
        start = dict(first, incremental={**first["incremental"], "last_pk": None})
        end = dict(start, capacity_retry_count=1)

        replayed = list(connector._replay_embedded_range("app.orders", start, end, dict(options)))

        self.assertEqual(replayed, [])

    def test_a_copy_finished_in_its_first_batch_replays_to_its_bound(self):
        # The copy fitted one chunk, so its first batch finished it and neither offset
        # carries a copy block. Rows were inserted below the bound before the replay: it
        # still drains to the bound, so every row the batch copied is copied again.
        bridge = FakeBridge()
        bridge.rows = [{"id": 5, "value": "e"}, {"id": 10, "value": "j"}]
        options = {"snapshot.mode": "incremental", "snapshot.page.size": "2"}
        connector = self.connector(bridge)
        rows, end = connector.read_table("app.orders", {}, dict(options))
        self.assertEqual(sorted(row["id"] for row in rows), [5, 10])
        self.assertNotIn("incremental", end)
        bridge.rows = [{"id": 1, "value": "a"}, {"id": 2, "value": "b"}] + bridge.rows

        replayed = list(connector._replay_embedded_range("app.orders", {}, end, dict(options)))

        self.assertLessEqual({5, 10}, {row["id"] for row in replayed})

    def test_handoff_relocation_serves_staged_pages_in_partitioned_mode(self):
        # After Restore, the partitioned reader must finish a relocated blocking snapshot
        # by reading the capturing scope's staged pages via stage_scope -- exercising the
        # partitioned path's own stage_scope threading (_snapshot_page_batch page range,
        # partition descriptors, and the flow-scope/stage-scope split in the end offset).
        bridge = FakeBridge()

        # Capture under scope A: serve page 0 of a 2-page blocking snapshot, park at page 1.
        old = self.connector(bridge, **{"snapshot.page.size": "1"})
        old.set_registration_scope("a" * 32)
        _, mid = old.read_table("app.orders", {}, {})
        self.assertEqual(mid["phase"], "snapshot")
        old.read_table("app.orders", mid, {"table.migration": "true"})

        # New partitioned flow under scope B: cutover seed + committed seed (both defer to
        # the embedded record-and-stop; Fix routes handoff snapshot offsets off the serve).
        new = self._partitioned_connector(bridge, **{"snapshot.page.size": "1"})
        new.set_registration_scope("b" * 32)
        seed = new.latest_offset("app.orders", {"table.migration": "true"}, {})
        self.assertEqual(seed["stage_scope"], "a" * 32)
        self.assertEqual(seed["pipeline_scope"], "b" * 32)
        stopped = new.latest_offset("app.orders", {"table.migration": "true"}, seed)
        self.assertEqual(stopped["snapshot"]["page_index"], 1)  # no serve under handoff

        # Restore: drive the partitioned serve from the seed with handoff removed.
        served, final = [], stopped
        for _ in range(10):
            end = new.latest_offset("app.orders", {}, final)
            for part in new.get_partitions("app.orders", {}, final, end):
                served.extend(new.read_partition("app.orders", part, {}))
            final = end
            if end.get("phase") == "stream":
                break

        self.assertEqual([row["id"] for row in served], [2])  # remaining page, from scope A
        self.assertEqual(final["phase"], "stream")
        self.assertEqual(final["pipeline_scope"], "b" * 32)  # streams under its own scope
        self.assertNotIn("stage_scope", final)  # dropped at the transition
        self._flush_snapshot_cleanup(new)  # drain background page cleanup this serve queued

    def test_handoff_cutover_fails_closed_on_schema_change(self):
        # Finding 3: the parked schema_fp must be validated at cutover. If the source
        # schema drifted since capture, resuming would misread the stream -> fail closed.
        bridge = FakeBridge()
        self.connector(bridge).read_table(
            "app.orders", _stream_offset(125), {"table.migration": "true"}
        )
        self.connector(bridge).read_table_deletes(
            "app.orders", _stream_offset(125), {"table.migration": "true"}
        )
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "VARCHAR", "length": 10, "cdc_supported": True}
        )

        with self.assertRaisesRegex(InformixError, "schema changed"):
            self.connector(bridge).read_table(
                "app.orders",
                {},
                {"table.migration": "true", "append.only.ingestion": "true"},
            )

    def test_concurrent_full_refreshes_use_pipeline_scoped_snapshot_boundaries(self):
        def snapshot_connector(pipeline_id, snapshot_lsn):
            bridge = FakeBridge()

            def consistent_snapshot(*args, **kwargs):
                bridge.now = snapshot_lsn
                return snapshot_lsn, list(bridge.rows)

            bridge.consistent_snapshot = consistent_snapshot
            connector = self.connector(bridge, registration_scope=pipeline_id)
            _, offset = connector.read_table("app.orders", {}, {})
            return bridge, offset

        bridge_a, offset_a = snapshot_connector("pipeline-a", 120)
        bridge_b, offset_b = snapshot_connector("pipeline-b", 150)
        _, delete_a = self.connector(bridge_a, registration_scope="pipeline-a").read_table_deletes(
            "app.orders", {}, {}
        )
        _, delete_b = self.connector(bridge_b, registration_scope="pipeline-b").read_table_deletes(
            "app.orders", {}, {}
        )

        self.assertEqual(offset_a["commit_lsn"], delete_a["commit_lsn"])
        self.assertEqual(offset_b["commit_lsn"], delete_b["commit_lsn"])
        self.assertNotEqual(delete_a["commit_lsn"], delete_b["commit_lsn"])

    def test_delete_bootstrap_reports_when_the_floor_pulls_it_back(self):
        # The re-read can span days of log and lowers the delete shard's shared restart,
        # so the event log must show both positions.
        restart_connector, _, _ = self._drifted_upsert()
        with self.assertLogs(informix_modules.LOGGER, level="INFO") as logs:
            _, offset = restart_connector.read_table_deletes("app.orders", {}, {})
        self.assertEqual(offset["commit_lsn"], "90")
        message = "\n".join(logs.output)
        self.assertIn("snapshot floor 90", message)
        self.assertIn("resume position 120", message)

    def test_delete_bootstrap_warns_when_the_floor_has_aged_below_retention(self):
        # The floor (90) has fallen out of the retained log (minimum 100): the deletes
        # between it and the resume position are unrecoverable, so the bootstrap uses
        # the resume position and says so instead of skipping them silently.
        bridge = FakeBridge()
        bridge.minimum, bridge.now = 100, 200
        restart_connector, _, _ = self._drifted_upsert(restart_bridge=bridge)
        with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
            _, offset = restart_connector.read_table_deletes("app.orders", {}, {})
        self.assertEqual(offset["commit_lsn"], "120")
        message = "\n".join(logs.output)
        self.assertIn("floor 90", message)
        self.assertIn("precedes the minimum retained LSN 100", message)
        self.assertIn("resume position 120", message)

    def test_delete_bootstrap_ignores_another_pipelines_floor(self):
        # Concurrent full refreshes of one table land on different destinations at
        # different snapshot LSNs; a floor is per pipeline and never crosses over.
        other = "99999999-9999-9999-9999-999999999999"
        restart_connector, _, _ = self._drifted_upsert(pipeline=other)
        _, offset = restart_connector.read_table_deletes("app.orders", {}, {})
        self.assertEqual(offset["commit_lsn"], "120")

    def test_upsert_reader_rotates_expired_shared_boundary(self):
        list(self.connector(FakeBridge()).read_table("app.orders", {}, {})[0])
        replacement = FakeBridge()
        replacement.minimum = 100
        replacement.now = 120

        list(
            self.connector(replacement, registration_scope="replacement").read_table(
                "app.orders", {}, {}
            )[0]
        )
        _, delete_offset = self.connector(
            replacement, registration_scope="replacement"
        ).read_table_deletes("app.orders", {}, {})

        self.assertEqual(replacement.prepared_identities, ["demo:app.orders"])
        self.assertEqual(delete_offset["commit_lsn"], "120")

    def test_a_replay_of_a_step_reads_its_range_after_a_later_schema_change(self):
        # A batch that stepped to a new schema and read changes under it is replayed after
        # the table changed again while the pipeline was stopped. Every change in the range
        # was committed under the step's schema, so the replay reads it, and captures with
        # the live layout, instead of skipping it as a step the live schema moved past.
        bridge = FakeBridge()
        _, start = self.connector(bridge).read_table("app.orders", {}, {})
        bridge.tables[0]["columns"].append(
            {"name": "added_b", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 110
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 9, "lsn": 100},
            {
                "op": "INSERT",
                "tx_id": 9,
                "lsn": 101,
                "table": "demo:app.orders",
                "row": {"id": 9, "value": "n", "added_b": 2},
            },
            {"op": "COMMIT", "tx_id": 9, "lsn": 102},
            {"op": "TIMEOUT", "lsn": 110},
        ]
        rows, end = self.connector(bridge).read_table("app.orders", start, {})
        self.assertEqual([row["id"] for row in rows], [9])
        bridge.tables[0]["columns"].append(
            {"name": "added_c", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 130

        replayed = self.connector(bridge)._replay_embedded_range("app.orders", start, end, {})

        self.assertEqual([(row["id"], row["added_b"]) for row in replayed], [(9, 2)])

    def test_a_replay_of_a_metadata_only_step_reads_nothing(self):
        # A lagging reader stepped to a generation the live schema moved past without reading,
        # so the step ends where it started. Its replay has nothing to read either and opens
        # no capture session for it.
        bridge = FakeBridge()
        _, checkpoint_a = self.connector(bridge).read_table("app.orders", {}, {})
        bridge.tables[0]["columns"].append(
            {"name": "added_b", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        _, checkpoint_b = self.connector(bridge).read_table("app.orders", checkpoint_a, {})
        bridge.tables[0]["columns"].append(
            {"name": "added_c", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 140
        self.connector(bridge).read_table("app.orders", checkpoint_b, {})
        lagging = self.connector(bridge)
        _, step = lagging.read_table("app.orders", checkpoint_a, {})
        self.assertEqual(step["commit_lsn"], checkpoint_a["commit_lsn"])
        self.assertEqual(step["schema_fingerprint"], checkpoint_b["schema_fingerprint"])
        reads = len(bridge.change_reads)

        replayed = lagging._replay_embedded_range("app.orders", checkpoint_a, step, {})

        self.assertEqual(list(replayed), [])
        self.assertEqual(len(bridge.change_reads), reads)

    def test_a_quiet_range_replayed_after_a_schema_change_lands_on_its_end(self):
        # A triggered read went idle across a quiet log and moved its offset there. Replayed
        # after a column was added, the replay steps the schema on the way, and still lands
        # on the logged end: whether the log stayed idle or a later commit crossed it.
        for later in ([], [(115, 116, 117)]):
            with self.subTest(later_commit=bool(later)):
                bridge = FakeBridge()
                connector = self.connector(bridge, registration_scope=f"quiet-{bool(later)}")
                _, start = connector.read_table("app.orders", {}, {})
                end = dict(start, commit_lsn="110", change_lsn="110", begin_lsn="110")
                bridge.tables[0]["columns"].append(
                    {"name": "added", "type_name": "INTEGER", "nullable": True}
                )
                bridge.now = 130
                bridge.changes = []
                for begin, change, commit in later:
                    bridge.changes += [
                        {"op": "BEGIN", "tx_id": 5, "lsn": begin},
                        {
                            "op": "INSERT",
                            "tx_id": 5,
                            "lsn": change,
                            "table": "demo:app.orders",
                            "row": {"id": 5, "value": "e", "added": None},
                        },
                        {"op": "COMMIT", "tx_id": 5, "lsn": commit},
                    ]
                bridge.changes.append({"op": "TIMEOUT", "lsn": 120})

                replayed = connector._replay_embedded_range("app.orders", start, end, {})

                self.assertEqual(list(replayed), [])

    def test_a_replay_of_a_metadata_only_step_to_the_live_schema_reads_nothing(self):
        # A step straight to the live schema on an idle log ends where it started. Its replay
        # stops at its start, so no transaction can fall in it and no session is opened.
        bridge = FakeBridge()
        _, start = self.connector(bridge).read_table("app.orders", {}, {})
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        reader = self.connector(bridge)
        _, step = reader.read_table("app.orders", start, {})
        self.assertEqual(step["commit_lsn"], start["commit_lsn"])
        self.assertNotEqual(step["schema_fingerprint"], start["schema_fingerprint"])
        reads = len(bridge.change_reads)

        replayed = reader._replay_embedded_range("app.orders", start, step, {})

        self.assertEqual(list(replayed), [])
        self.assertEqual(len(bridge.change_reads), reads)

    def test_an_added_column_extends_a_restarted_wildcard_key_for_later_changes(self):
        options = dict(self.WILDCARD)
        _, _, transitioned, reader, bridge = self._add_column_and_read(options, restart=True)
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 121},
            # A row written before the ALTER: NULL in the new column on both sides.
            {"op": "DELETE", "tx_id": 7, "lsn": 122, "row": {"id": 1, "value": "a", "added": None}},
            # Setting the new column changes the key: the old row goes, the new one lands.
            {
                "op": "BEFORE_UPDATE",
                "tx_id": 7,
                "lsn": 123,
                "row": {"id": 2, "value": "b", "added": None},
            },
            {
                "op": "AFTER_UPDATE",
                "tx_id": 7,
                "lsn": 124,
                "row": {"id": 2, "value": "b", "added": 5},
            },
            {"op": "COMMIT", "tx_id": 7, "lsn": 125},
        ]

        upserts, _ = reader.read_table("app.orders", transitioned, options)
        deletes, _ = reader.read_table_deletes("app.orders", transitioned, options)

        self.assertEqual(
            [(row["id"], row["value"], row["added"], row["_informix_op"]) for row in upserts],
            [(2, "b", 5, "u")],
        )
        self.assertEqual(
            [(row["id"], row["value"], row["added"], row["_informix_op"]) for row in deletes],
            [(1, "a", None, "d"), (2, "b", None, "d")],
        )

    def test_a_malformed_replay_bound_is_rejected(self):
        """A bad bound must not silently degrade to an unbounded read."""

        connector = self.connector(FakeBridge())
        for invalid in ("not-an-lsn", "-1"):
            with self.subTest(invalid=invalid):
                with self.assertRaises(InformixError):
                    connector._replay_stop_lsn({informix_module._REPLAY_STOP_LSN_OPTION: invalid})
        self.assertIsNone(connector._replay_stop_lsn({}))
        self.assertEqual(
            connector._replay_stop_lsn({informix_module._REPLAY_STOP_LSN_OPTION: "104"}), 104
        )

    def test_delete_schema_transition_resumes_once_the_owner_publishes(self):
        bridge = FakeBridge()
        _, checkpoint = self.connector(bridge).read_table("app.orders", {}, {})
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]

        with mock.patch.object(informix_module.time, "sleep"):
            _, yielded = self.connector(bridge).read_table_deletes("app.orders", checkpoint, {})
        self.assertEqual(yielded["schema_transition_retry_count"], 1)

        # The owning upsert reader publishes the transition.
        self.connector(bridge).read_table("app.orders", checkpoint, {})

        rows, resumed = self.connector(bridge).read_table_deletes("app.orders", yielded, {})

        self.assertEqual(list(rows), [])
        # The retry counter is cleared once the reader is served, and the offset
        # advances past the transition rather than repeating the yield.
        self.assertNotIn("schema_transition_retry_count", resumed)

    def test_a_delete_reader_fails_with_the_upsert_readers_compatibility_refusal(self):
        # During an incremental copy a whole-row key may not grow, so the upsert reader
        # refuses an added column; the delete reader's offset carries no copy and would
        # accept it, then wait for a step that never comes. It fails with the refusal.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 4)]
        options = {"primary.keys": "*", "snapshot.mode": "incremental", "snapshot.page.size": "1"}
        _, copying = self.connector(bridge).read_table("app.orders", {}, dict(options))
        self.assertIn("incremental", copying)
        _, deletes = self.connector(bridge).read_table_deletes("app.orders", {}, dict(options))
        self.assertNotIn("incremental", deletes)
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        with self.assertRaisesRegex(InformixError, "primary keys"):
            self.connector(bridge).read_table("app.orders", copying, dict(options))

        with self.assertRaisesRegex(InformixError, "upsert reader refused"):
            rows, _ = self.connector(bridge).read_table_deletes(
                "app.orders", deletes, dict(options)
            )
            list(rows)

    def test_a_published_transition_wins_over_an_earlier_refusal(self):
        # An upsert retry in the same update got past what refused it the first time.
        bridge = FakeBridge()
        checkpoint = self._checkpoint_then_add_a_column(bridge, {})
        refused = InformixError("cdc_startcapture failed with Informix error -83713")
        with mock.patch.object(informix_module.time, "sleep"):
            with mock.patch.object(bridge, "validate_initial_lsn", side_effect=refused):
                with self.assertRaises(InformixError):
                    self.connector(bridge).read_table("app.orders", checkpoint, {})
            self.connector(bridge).read_table("app.orders", checkpoint, {})

            rows, resumed = self.connector(bridge).read_table_deletes("app.orders", checkpoint, {})

        self.assertEqual(list(rows), [])
        self.assertNotIn("schema_transition_retry_count", resumed)

    def test_a_transient_upsert_failure_records_no_refusal(self):
        bridge = FakeBridge()
        checkpoint = self._checkpoint_then_add_a_column(bridge, {})
        with mock.patch.object(informix_module.time, "sleep"):
            with mock.patch.object(
                bridge, "validate_initial_lsn", side_effect=TimeoutError("read timed out")
            ):
                with self.assertRaises(TimeoutError):
                    self.connector(bridge).read_table("app.orders", checkpoint, {})

            _, yielded = self.connector(bridge).read_table_deletes("app.orders", checkpoint, {})

        self.assertEqual(yielded["schema_transition_retry_count"], 1)

    def test_a_migrating_table_does_not_take_a_full_refreshs_start(self):
        # A cutover seeds the delete channel from its parked position: taking the refresh's
        # start instead skipped the deletes between that position and it.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)

        _, waiting = reader(3, "full_refresh").read_table_deletes(
            "app.orders", {}, {"table.migration": "true"}
        )

        self.assertNotIn("commit_lsn", waiting)

    def test_a_delete_reader_skips_a_floor_written_before_the_last_reset(self):
        # A full refresh emptied every target and was stopped before a snapshot of its own
        # replaced the floor. The next update's delete reader, with no checkpoint, started at
        # that floor: at deletes of rows no target held, read through whatever the source did
        # since (seen live: a database rebuilt twice failed the reads, SQ_LODATA -1). It waits
        # for this update's start instead; a floor written after the reset still stands.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        _, snapshot = reader(2, "full_refresh").read_table("app.orders", {}, {})
        written = time.time()
        for reset_at, seeded in ((written + 60, False), (written - 60, True)):
            with self.subTest(reset_at=reset_at - written):
                later = reader(4)
                later.set_update_request("continue", reset_at)
                _, start = later.read_table_deletes("app.orders", {}, {})
                if seeded:
                    self.assertEqual(start["commit_lsn"], snapshot["commit_lsn"])
                    continue
                self.assertNotIn("commit_lsn", start)
                with mock.patch.object(
                    later, "_capacity_attempt", side_effect=AssertionError("took a slot")
                ):
                    _, still = later.read_table_deletes("app.orders", start, {})
                self.assertNotIn("commit_lsn", still)

    def test_a_floor_the_delete_reader_turned_down_takes_no_connection_slot_again(self):
        # The floor is another column layout's (or out of the log): the reader can't start
        # there, and its later tries wait for the upsert reader as before, without taking a
        # connection slot to find that out again.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        reader(2, "full_refresh").read_table("app.orders", {}, {})
        bridge.tables[0]["columns"].append({"name": "extra", "type_name": "INTEGER"})
        delete = reader(3)

        _, waiting = delete.read_table_deletes("app.orders", {}, {})
        self.assertNotIn("commit_lsn", waiting)
        with mock.patch.object(
            delete, "_capacity_attempt", side_effect=AssertionError("took a slot")
        ):
            _, still = delete.read_table_deletes("app.orders", waiting, {})
        self.assertNotIn("commit_lsn", still)

    def test_an_expired_delete_reader_seeds_where_the_floor_alone_did_not(self):
        # The upsert reader resnapshotted in update 2 at 150 and goes on from the log in
        # update 3, which publishes no boundary, while the delete flow's checkpoint is still
        # past the log. The floor alone gave no seed under a selective refresh of another
        # table, under a column added since, or once it aged out (427 on every update): it
        # seeds as a delete reader with no checkpoint does, there at the upsert's start.
        for case in ("selective", "added", "aged"):
            with self.subTest(case=case):
                bridge = FakeBridge()
                bridge.minimum, bridge.now = 91, 150
                reader = self._floor_updates(bridge)
                checkpoint = _stream_offset(90)
                checkpoint["pipeline_scope"] = f"{uuid.UUID(int=21)}_@_{uuid.UUID(int=1)}"
                options = {"snapshot.mode": "auto_snapshot", "snapshot.page.size": "1"}
                upsert = dict(checkpoint)
                for _ in range(6):
                    _, upsert = reader(2).read_table("app.orders", upsert, dict(options))
                self.assertNotIn("incremental", upsert)
                if case == "added":
                    bridge.tables[0]["columns"].append(
                        {"name": "added", "type_name": "INTEGER", "nullable": True}
                    )
                bridge.now = 170
                if case == "aged":
                    bridge.changes = [
                        {"op": "BEGIN", "tx_id": 7, "lsn": 161},
                        {"op": "INSERT", "tx_id": 7, "lsn": 162, "row": {"id": 9, "value": "i"}},
                        {"op": "COMMIT", "tx_id": 7, "lsn": 165},
                        {"op": "TIMEOUT", "lsn": 165},
                    ]
                    _, upsert = reader(3).read_table("app.orders", upsert, dict(options))
                    self.assertEqual(upsert["commit_lsn"], "165")
                    bridge.minimum, bridge.now, bridge.changes = 160, 180, []
                later = reader(4, "full_refresh" if case == "selective" else "continue")
                later.read_table("app.orders", upsert, dict(options))

                _, seed = later.read_table_deletes("app.orders", dict(checkpoint), dict(options))

                self.assertEqual(seed["commit_lsn"], "165" if case == "aged" else "150")
                self.assertNotIn("trigger_boundary_retry_count", seed)
