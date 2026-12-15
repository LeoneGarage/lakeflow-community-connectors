"""Tests of informix_snapshot_restart.py.

Where the stream after a snapshot restarts: below every transaction open at its boundary, so
one begun before the boundary and committed after it reaches the stream.
"""

from __future__ import annotations

import collections
import hashlib
import json
import os
import random as random_module
import tempfile
import unittest
import uuid
from unittest import mock

from informix_test_support import (
    FakeBridge,
    InformixError,
    LakeflowContractCase,
    PurePythonInformixBridge,
    Table,
    _IndexScanSource,
    _KeylessIndexBridge,
    _table,
    informix_module,
    informix_modules,
)


class _OpenAcrossBridge(FakeBridge):
    """Informix with a transaction open across the snapshot's boundary (90): begun at 50, it
    changes the table at 95 and commits at 100. Another, begun at 55 and committed at 80, is
    in the snapshot. A CDC session hands over the transactions that begin at or after the
    position it starts at, as Informix's does."""

    def __init__(self, op="INSERT", row=None, *, committed=True):
        super().__init__()
        self.now = 90
        self.log = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 50},
            {"op": "BEGIN", "tx_id": 6, "lsn": 55},
            {"op": "INSERT", "tx_id": 6, "lsn": 56, "row": {"id": 2, "value": "b"}},
            {"op": "COMMIT", "tx_id": 6, "lsn": 80},
        ]
        if committed:
            self.log += [
                {"op": op, "tx_id": 7, "lsn": 95, "row": row or {"id": 3, "value": "c"}},
                {"op": "COMMIT", "tx_id": 7, "lsn": 100},
            ]
        self.samples = []

    def frontier_floor(self):
        # Taken before the boundary: transaction 7 is open.
        self.samples.append(self.now)
        return 50

    def read_changes(self, tables, start_lsn, timeout_seconds, max_records):
        self.change_reads.append((tables, start_lsn))
        begins = {r["tx_id"]: r["lsn"] for r in self.log if r["op"] == "BEGIN"}
        return [dict(r) for r in self.log if begins[r["tx_id"]] >= start_lsn] + [
            {"op": "TIMEOUT", "lsn": self.now}
        ]


class _OpenAcrossIndexScanSource(_IndexScanSource):
    """_IndexScanSource with a transaction open across the scan's boundary: begun, and the
    table changed, before the scan takes it, and committed some gaps later, during the scan
    or after it. Its frontier sample is at or below the BEGIN of every transaction open."""

    def __init__(self, random, **kwargs):
        super().__init__(random, **kwargs)
        self.tx_id += 1
        rows = [{"id": random.randint(1, 24), "value": "open"} for _ in range(2)]
        self._write("BEGIN")
        for row in rows:
            self._write("INSERT", row=dict(row))
        self.pending.append((self.tx_id, rows))
        # The scan's boundary leaves it open (_IndexScanSource commits it there).
        self.started = True

    def frontier_floor(self):
        begins = {r["tx_id"]: r["lsn"] for r in self.log if r["op"] == "BEGIN"}
        open_begins = [begins[tx] for tx, _ in self.pending]
        return min([self.lsn // self.PAGE * self.PAGE, *open_begins])


def _net(staged, transactions):
    # The table the staged rows and the stream's transactions add up to.
    result = collections.Counter(_IndexScanSource.text(row) for row in staged)
    for tx in transactions:
        for record in tx.records:
            before = record.get("before", record.get("row") if record["op"] == "DELETE" else None)
            after = record.get("after", record.get("row") if record["op"] == "INSERT" else None)
            if before is not None:
                result[_IndexScanSource.text(before)] -= 1
            if after is not None:
                result[_IndexScanSource.text(after)] += 1
    return result


class SnapshotRestartContractTests(LakeflowContractCase):
    """The contract suite's tests of the snapshot restart: run against the in-memory bridge."""

    def test_the_stream_after_a_snapshot_gets_a_transaction_open_across_its_boundary(self):
        # Seen 2026-12-15 on tw221d: the offset the snapshot handed over restarted at its
        # boundary, so a transaction begun before it and committed after it reached neither
        # the snapshot nor the stream, and its row was lost with every offset contiguous.
        bridge = _OpenAcrossBridge()
        connector = self.connector(bridge)

        rows, handover = connector.read_table("app.orders", {}, {})

        self.assertEqual(sorted(row["id"] for row in rows), [1, 2])
        self.assertEqual(bridge.samples, [90, 90])
        self.assertEqual(
            (handover["phase"], handover["commit_lsn"], handover["change_lsn"]),
            ("stream", "90", "90"),
        )
        self.assertEqual(handover["begin_lsn"], "50")
        bridge.now = 120
        rows, end = connector.read_table("app.orders", handover, {})
        # Transaction 6 committed before the boundary, so the snapshot holds it.
        self.assertEqual([row["id"] for row in rows], [3])
        self.assertEqual(bridge.change_reads[-1][1], 50)
        self.assertEqual(end["commit_lsn"], "100")

    def test_a_delete_seed_restarts_below_the_snapshot_boundary(self):
        # The delete channel seeds at the snapshot it goes on from too: started at the
        # boundary, it lost the delete of a transaction open across it, and the target kept
        # a row the source no longer had.
        bridge = _OpenAcrossBridge("DELETE", {"id": 1, "value": "a"})
        upsert = self.connector(bridge)
        _rows, handover = upsert.read_table("app.orders", {}, {})
        deletes = self.connector(bridge)

        _rows, seed = self._bootstrap_delete_reader(deletes)

        self.assertEqual((seed["commit_lsn"], seed["begin_lsn"]), ("90", "50"))
        bridge.now = 120
        with mock.patch.object(
            deletes,
            "_read_immutable_head",
            side_effect=AssertionError("checkpointed delete microbatch must not read state"),
        ):
            rows, _end = deletes.read_table_deletes("app.orders", seed, {})
            self.assertEqual([row["id"] for row in rows], [1])
        self.assertEqual(handover["begin_lsn"], "50")

    def test_a_replayed_first_batch_is_recognised_from_its_lowered_handover(self):
        # A one-page snapshot's first batch, replayed in a later update, is served again from
        # its stage rather than snapshotted afresh: its end restarts below its boundary now.
        bridge = _OpenAcrossBridge()
        connector = self.connector(bridge)
        _rows, handover = connector.read_table("app.orders", {}, {})

        start = self.connector(bridge)._staged_first_batch_start("app.orders", handover, {})

        self.assertIsNotNone(start)
        validated = informix_module._validated_offset(start)
        self.assertEqual(validated["phase"], "snapshot")
        self.assertEqual(
            {validated[key] for key in ("begin_lsn", "change_lsn", "commit_lsn")}, {"90"}
        )

    def test_a_batch_that_stays_at_the_handover_is_not_the_snapshots_first(self):
        # An AvailableNow batch from the hand-over of a one-page snapshot, with the open
        # transaction not yet committed, ends at the same boundary with the trigger's fields
        # added. Its restart below the boundary passed it for a resnapshot's batch reaching
        # the boundary from below: the partitioned reader served the staged page again (or
        # failed on the page the stream had cleaned up), and so did the simple reader's
        # replay of it.
        bridge = _OpenAcrossBridge(committed=False)
        connector = self.connector(bridge)
        _rows, handover = connector.read_table("app.orders", {}, {})
        table = connector._table("app.orders", {})
        idle = {**handover, "trigger_generation": "a" * 32, "trigger_high_water": "90"}

        self.assertEqual(handover["begin_lsn"], "50")
        self.assertFalse(informix_module._resnapshot_range(handover, idle))
        self.assertIsNone(connector._bootstrap_page_batch(table, handover, idle, {}))
        replay = self.connector(bridge)
        options: dict = {}
        replayed = informix_module._replay_between_offsets(
            handover,
            idle,
            lambda offset: replay.read_table("app.orders", offset, options),
            options,
            replay.options,
            lambda end: replay._staged_first_batch_start("app.orders", end, options),
        )
        self.assertEqual(list(replayed), [])
        # An expired checkpoint below a resnapshot's boundary still is one.
        expired = {**handover, "commit_lsn": "70", "change_lsn": "70", "begin_lsn": "40"}
        self.assertTrue(informix_module._resnapshot_range(expired, handover))

    def test_the_restart_outlives_the_update_that_took_the_snapshot(self):
        # The record named its update's scope as "scope", and the cleanup of earlier updates
        # deletes every record that does: two updates on, a delete reader seeded at that
        # update's floor found none, started at the boundary, and lost the deletes of a
        # transaction open across it.
        pipeline = uuid.UUID(int=301)
        scopes = [f"{pipeline}_@_{uuid.UUID(int=update)}" for update in (1, 2, 3)]
        first = self.connector(FakeBridge())
        first.set_registration_scope(scopes[0])
        table = first._table("app.orders", {})
        self.assertEqual(first._record_snapshot_restart(table, scopes[0], 90, 50), 50)
        later = self.connector(FakeBridge())
        later.set_registration_scope(scopes[2])
        later.set_update_request("continue")

        later._cleanup_previous_update_scopes(table)

        self.assertEqual(self.connector(FakeBridge())._snapshot_restart(table, scopes[0], 90), 50)

    def test_an_append_only_cdc_only_start_restarts_below_its_boundary(self):
        bridge = _OpenAcrossBridge()
        options = {informix_module._APPEND_INGESTION_OPTION: "true", "snapshot.mode": "cdc_only"}
        connector = self.connector(bridge)

        rows, handover = connector.read_table("app.orders", {}, options)

        self.assertEqual(list(rows), [])
        self.assertEqual((handover["commit_lsn"], handover["begin_lsn"]), ("90", "50"))
        bridge.now = 120
        rows, _end = connector.read_table("app.orders", handover, options)
        self.assertEqual([row["id"] for row in rows], [3])

    def test_a_replayed_exact_copy_seed_restarts_as_the_seed_did(self):
        # The replay of an exact copy's first batch made its seed again at the boundary:
        # its CDC session started there, never got the transaction open across it that the
        # batch had read, and the replay fell short of the end Spark logged, every time.
        bridge = _OpenAcrossBridge()
        options = {"snapshot.mode": "incremental", "snapshot.page.size": "1"}
        _rows, end = self.connector(bridge).read_table("app.orders", {}, dict(options))
        logged = json.loads(json.dumps(end))
        boundary = logged["incremental"]["boundary_lsn"]
        seed = [-1, None, None, boundary, boundary]
        logged["incremental"].update(exact=[end["pipeline_scope"], "a" * 32], seed=seed)
        replay = self.connector(bridge, registration_scope="replay-check")
        table = replay._table("app.orders", options)
        steps = []

        def step(table, offset, options):
            steps.append(offset)
            return iter(()), offset

        with mock.patch.object(replay, "_read_incremental_step", side_effect=step):
            replay._begin_incremental(
                table,
                None,
                {
                    **options,
                    informix_module._APPEND_INGESTION_OPTION: "true",
                    "_informix.replay.initial.end": json.dumps(logged),
                },
            )

        self.assertEqual(boundary, "90")
        self.assertEqual((steps[0]["commit_lsn"], steps[0]["begin_lsn"]), ("90", "50"))

    def test_a_scan_whose_restart_left_the_log_is_not_taken_up(self):
        # The follower of a scan taken up again reads from the restart, below the boundary:
        # with the log kept from between the two, the scan was taken up and every retry
        # failed activating CDC below the log's start.
        connector = self.connector(_KeylessIndexBridge())
        table = Table.parse(_table(primary_keys=()), "demo")
        scope = connector._pipeline_scope()
        schema_id = "a" * 32
        index = (["id"], [False])
        begin, page = connector._scan_progress_writer(table, scope, schema_id, index, 1, 90)
        begin(100)
        page(
            100,
            0,
            {"index": 0, "rows": 2, "bound": None, "before": 90, "after": 100, "cursor": None},
        )
        runs = os.path.join(
            connector._snapshot_stage_namespace(table, scope, schema_id), "runs", "100"
        )
        os.makedirs(os.path.join(runs, "page-00000000"))
        open(os.path.join(runs, "page-00000000", "data.json.gz"), "wb").close()
        connector._record_snapshot_restart(table, scope, 100, 60)
        bridge = connector._bridge

        with (
            mock.patch.object(bridge, "minimum_lsn", return_value=80),
            mock.patch.object(bridge, "current_lsn", return_value=4096),
        ):
            self.assertIsNone(connector._scan_resume_state(table, scope, schema_id, 90, index))

    def test_an_extract_restarts_below_a_boundary_the_connector_pinned(self):
        # Pinned by the connector, an extract's boundary has a restart, which the delete
        # channel's seeds took and its hand-over did not. One the operator gave has none.
        def extract():
            directory = tempfile.TemporaryDirectory()
            self.addCleanup(directory.cleanup)
            with open(os.path.join(directory.name, "part-000.unl"), "w") as handle:
                handle.write("1|a|\n2|b|\n")
            return directory.name

        for given, expected in ((None, ("90", "50")), ("60", ("60", "60"))):
            with self.subTest(given=given):
                options = {"snapshot.source": extract()}
                if given:
                    options["snapshot.boundary.lsn"] = given
                reader = self.connector(_OpenAcrossBridge(), registration_scope=f"pin-{given}")
                _rows, handover = reader.read_table("app.orders", {}, options)
                self.assertEqual((handover["commit_lsn"], handover["begin_lsn"]), expected)

    def _later_update(self, bridge, handover, number=2):
        # A reader of the pipeline's next update, the snapshot's update U1 behind it.
        pipeline = uuid.UUID(int=401)
        scope = f"{pipeline}_@_{uuid.UUID(int=number)}"
        reader = self.connector(bridge)
        reader.set_registration_scope(scope)
        reader.set_update_request("continue")
        return reader, scope

    def _snapshot_in_u1(self, bridge):
        pipeline = uuid.UUID(int=401)
        upsert = self.connector(bridge)
        upsert.set_registration_scope(f"{pipeline}_@_{uuid.UUID(int=1)}")
        _rows, handover = upsert.read_table("app.orders", {}, {})
        self.assertEqual((handover["commit_lsn"], handover["begin_lsn"]), ("90", "50"))
        return upsert, handover

    def test_a_floor_whose_restart_left_the_log_is_passed_over(self):
        # The floor's boundary still in the log and its restart not: the bootstrap took it
        # and seeded below the log, then under auto_snapshot read the expired seed as a
        # checkpoint to replace and seeded there again, forever; under initial the next read
        # failed (283). It starts at the upsert reader's start instead, saying why (525).
        for mode in ("auto_snapshot", "initial"):
            with self.subTest(mode=mode):
                bridge = _OpenAcrossBridge()
                _upsert, handover = self._snapshot_in_u1(bridge)
                bridge.now, bridge.minimum = 120, 60
                deletes, scope = self._later_update(bridge, handover)
                table = deletes._table("app.orders", {})
                deletes._publish_upsert_channel_start(
                    table, 100, handover["schema_id"], handover["schema_fingerprint"], scope
                )
                options = {"snapshot.mode": mode}

                with self.assertLogs(informix_modules.LOGGER, "WARNING") as logs:
                    _rows, seed = self._bootstrap_delete_reader(deletes, options=options)

                self.assertEqual((seed["commit_lsn"], seed["begin_lsn"]), ("100", "100"))
                self.assertTrue(any("restarts at 50" in line for line in logs.output))
                _rows, after = deletes.read_table_deletes("app.orders", seed, options)
                self.assertEqual(after["begin_lsn"], "100")

    def test_a_floor_seed_whose_restart_left_the_log_waits_for_the_upsert_reader(self):
        bridge = _OpenAcrossBridge()
        self._snapshot_in_u1(bridge)
        bridge.now, bridge.minimum = 120, 60
        deletes, _scope = self._later_update(bridge, None)
        table = deletes._table("app.orders", {})

        self.assertIsNone(deletes._delete_floor_seed(table))
        bridge.minimum = 50
        self.assertEqual(deletes._delete_floor_seed(table)["begin_lsn"], "50")

    def test_a_resnapshot_replaces_a_kept_floor_whose_restart_left_the_log(self):
        bridge = _OpenAcrossBridge()
        _upsert, handover = self._snapshot_in_u1(bridge)
        bridge.now, bridge.minimum = 250, 60
        later, scope = self._later_update(bridge, handover, number=3)
        table = later._table("app.orders", {})

        later._publish_delete_snapshot_floor(
            table, handover["schema_id"], 200, scope, resnapshot=True
        )

        self.assertEqual(later._floor_record(table)["start_lsn"], "200")

    def test_a_delete_bootstrap_after_the_upserts_first_batch_goes_on_from_the_floor(self):
        # The upsert reader's first batch from the hand-over published its start, 50, below
        # the floor. The delete channel seeded there emitted the deletes committed between
        # 50 and the snapshot's boundary, ones the snapshot already holds.
        bridge = _OpenAcrossBridge("DELETE", {"id": 1, "value": "a"}, committed=False)
        bridge.log[2] = {"op": "DELETE", "tx_id": 6, "lsn": 56, "row": {"id": 99, "value": "z"}}
        upsert = self.connector(bridge)
        _rows, handover = upsert.read_table("app.orders", {}, {})
        list(upsert.read_table("app.orders", handover, {})[0])
        bridge.log += [
            {"op": "DELETE", "tx_id": 7, "lsn": 95, "row": {"id": 1, "value": "a"}},
            {"op": "COMMIT", "tx_id": 7, "lsn": 100},
        ]
        bridge.now = 120
        deletes = self.connector(bridge)

        _rows, seed = self._bootstrap_delete_reader(deletes)

        self.assertEqual((seed["commit_lsn"], seed["begin_lsn"]), ("90", "50"))
        rows, _end = deletes.read_table_deletes("app.orders", seed, {})
        self.assertEqual([row["id"] for row in rows], [1])

    def test_a_delete_bootstrap_below_the_floors_restart_goes_on_from_the_upsert_start(self):
        # An upsert reader whose start is below the floor's restart did not go on from the
        # snapshot's hand-over, which restarts there: it resumed an older checkpoint. Seeded
        # at the floor's commit, the delete channel dropped the deletes committed between.
        bridge = _OpenAcrossBridge()
        bridge.frontier_floor = None
        bridge.now, bridge.log = 120, []
        pipeline = uuid.UUID(int=402)
        upsert = self.connector(bridge)
        upsert.set_registration_scope(f"{pipeline}_@_{uuid.UUID(int=1)}")
        _rows, handover = upsert.read_table("app.orders", {}, {})
        self.assertEqual((handover["commit_lsn"], handover["begin_lsn"]), ("120", "120"))
        deletes = self.connector(bridge)
        scope = f"{pipeline}_@_{uuid.UUID(int=2)}"
        deletes.set_registration_scope(scope)
        deletes.set_update_request("continue")
        table = deletes._table("app.orders", {})
        deletes._publish_upsert_channel_start(
            table, 60, handover["schema_id"], handover["schema_fingerprint"], scope
        )
        bridge.log = [
            {"op": "BEGIN", "tx_id": 8, "lsn": 65},
            {"op": "DELETE", "tx_id": 8, "lsn": 66, "row": {"id": 1, "value": "a"}},
            {"op": "COMMIT", "tx_id": 8, "lsn": 70},
        ]
        bridge.now = 130

        _rows, seed = self._bootstrap_delete_reader(deletes)

        self.assertEqual((seed["commit_lsn"], seed["begin_lsn"]), ("60", "60"))
        rows, _end = deletes.read_table_deletes("app.orders", seed, {})
        self.assertEqual([row["id"] for row in rows], [1])

    def test_a_snapshot_without_frontier_samples_restarts_at_its_boundary(self):
        # A bridge that takes no samples, as the suites' others do, keeps the boundary.
        bridge = FakeBridge()
        connector = self.connector(bridge)

        _rows, handover = connector.read_table("app.orders", {}, {})

        self.assertEqual(handover["begin_lsn"], handover["commit_lsn"])

    def test_the_first_record_of_a_boundary_wins_and_is_kept_per_scope(self):
        connector = self.connector(FakeBridge())
        table = connector._table("app.orders", {})
        scope = connector._pipeline_scope()
        other = hashlib.sha256(b"another update").hexdigest()[:32]

        self.assertEqual(connector._record_snapshot_restart(table, scope, 90, 50), 50)
        # A later sample of the same boundary covers no more than the first.
        self.assertEqual(connector._record_snapshot_restart(table, scope, 90, 70), 50)
        # Never above the boundary itself.
        self.assertEqual(connector._record_snapshot_restart(table, other, 90, 120), 90)
        # No sample, no record.
        self.assertEqual(connector._record_snapshot_restart(table, scope, 95, None), 95)

        fresh = self.connector(FakeBridge())
        self.assertEqual(fresh._snapshot_restart(table, scope, 90), 50)
        self.assertEqual(fresh._snapshot_restart(table, other, 90), 90)
        # An LSN no snapshot of the scope recorded, as a log reinitialized reuses them.
        self.assertEqual(fresh._snapshot_restart(table, scope, 95), 95)
        self.assertEqual(
            fresh._snapshot_restart(table, hashlib.sha256(b"x").hexdigest()[:32], 90), 90
        )

    def test_an_invalid_restart_record_fails(self):
        # Each field wrong on its own, the others as the connector writes them.
        for number, (field, value) in enumerate(
            (
                ("restart_lsn", "95"),
                ("snapshot_scope", hashlib.sha256(b"another update").hexdigest()[:32]),
                ("table", "demo:other.table"),
                ("boundary", "91"),
            )
        ):
            with self.subTest(field=field):
                connector = self.connector(FakeBridge(), registration_scope=f"invalid-{number}")
                table = connector._table("app.orders", {})
                scope = connector._pipeline_scope()
                record = {
                    "boundary": "90",
                    "created_at": 0,
                    "restart_lsn": "50",
                    "snapshot_scope": scope,
                    "table": table.native_identity,
                    field: value,
                }
                connector._publish_immutable_head(
                    connector._snapshot_restart_namespace(table, scope, 90),
                    record,
                    record_type="snapshot-restart",
                )

                with self.assertRaisesRegex(InformixError, "Invalid snapshot restart record"):
                    self.connector(FakeBridge())._snapshot_restart(table, scope, 90)

    def test_an_index_scan_and_the_stream_after_it_keep_a_transaction_open_across_it(self):
        # The index-ordered scan's follower and the stream after the scan restart below the
        # scan's boundary: a transaction open across it, which commits during the scan or
        # after it, is judged by what the pages hold, and lands once.
        lost = 0
        for seed in range(80):
            random = random_module.Random(31000 + seed)
            source = _OpenAcrossIndexScanSource(
                random, descending=seed % 3 == 0, quiet=seed % 3 == 1, nulls=seed % 2 == 0
            )
            with mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0):
                # Each its own update: a log of its own reuses the others' LSNs.
                boundary, staged, scan, connector, table = self._index_scan(
                    source, random.choice([3, 5, 50]), update=f"seed-{seed}"
                )
            # At or below the open transaction's BEGIN: one begun on the boundary's own log
            # page is above the boundary, the page's start.
            restart = connector._snapshot_restart(table, connector._pipeline_scope(), boundary)
            self.assertLessEqual(restart, boundary, f"seed {seed}")
            connector._read_snapshot_stage_manifest = lambda *_, _scan=scan: _scan
            connector._offset_scopes = lambda checkpoint: ("scope", "scope")
            checkpoint = {"commit_lsn": str(boundary), "schema_id": "s"}

            def landed(start, _source=source, _boundary=boundary, _connector=connector):
                # What the stream from ``start`` lands: what commits after the boundary
                # (_recover), less what the pages hold.
                transactions = [
                    tx
                    for tx in informix_module._transaction_batch(_source.history(start))[0]
                    if tx.commit_lsn > _boundary
                ]
                return _net(
                    staged,
                    _connector._drop_scanned_changes(table, checkpoint, {}, transactions),
                )

            result = landed(restart)
            expected = collections.Counter(source.rows_as_text())
            self.assertEqual(+result, expected, f"seed {seed}")
            self.assertFalse(-result, f"seed {seed}")
            # From the boundary, as before, the stream lost the transaction where the pages
            # do not hold it: where it committed after the scan read its keys.
            lost += landed(boundary) != expected
        self.assertGreater(lost, 3)


class FrontierFloorTests(unittest.TestCase):
    """The bridge's frontier floor fails rather than guess where systxptab can't be read."""

    def test_an_unreadable_systxptab_fails_the_boundary(self):
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.config = {"database": "demo"}
        with (
            mock.patch.object(bridge, "_ensure_connected"),
            mock.patch.object(informix_module, "_sample_bridge_frontier", return_value=None),
        ):
            with self.assertRaisesRegex(InformixError, "sysmaster:systxptab"):
                bridge.frontier_floor()

    def test_the_floor_is_the_samples_safe_lsn(self):
        bridge = object.__new__(PurePythonInformixBridge)
        sample = mock.Mock(safe_lsn=1234)
        with (
            mock.patch.object(bridge, "_ensure_connected"),
            mock.patch.object(informix_module, "_sample_bridge_frontier", return_value=sample),
        ):
            self.assertEqual(bridge.frontier_floor(), 1234)

    def test_a_dropped_session_is_sampled_again(self):
        # A sample on a session dropped while idle failed as a refused systxptab (524).
        bridge = object.__new__(PurePythonInformixBridge)
        sample = mock.Mock(safe_lsn=1234)
        with (
            mock.patch.object(bridge, "_ensure_connected") as ensure,
            mock.patch.object(
                informix_module, "_sample_bridge_frontier", side_effect=[None, sample]
            ) as sampled,
        ):
            self.assertEqual(bridge.frontier_floor(), 1234)
        self.assertEqual((ensure.call_count, sampled.call_count), (2, 2))
