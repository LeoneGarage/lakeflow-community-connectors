"""Tests of informix_deletes.py.

Snapshot modes, resnapshots, the delete channel's floors and handoffs, and the staging
transport.
"""

from __future__ import annotations

import errno
import hashlib
import json
import os
import shutil
import tempfile
import uuid
from unittest import mock

from informix_test_support import (
    FakeBridge,
    InformixError,
    InformixLakeflowConnect,
    LakeflowContractCase,
    PurePythonInformixBridge,
    Table,
    _stream_offset,
    _table,
    informix_module,
    informix_modules,
)


class DeletesContractTests(LakeflowContractCase):
    """The contract suite's tests of deletes: run against the in-memory bridge."""

    def test_a_floor_the_read_moved_to_keeps_its_own_seed(self):
        # A seeded checkpoint that expired and took up a newer resnapshot floor ended on
        # that floor's seed, which the incoming one then replaced: its replay was no longer
        # known for one emitting nothing, and once the old seed aged out it rewound (291).
        connector = self.connector(FakeBridge())
        old = f"{uuid.UUID(int=21)}_@_{uuid.UUID(int=10)}"
        new = f"{uuid.UUID(int=21)}_@_{uuid.UUID(int=11)}"
        start = {**_stream_offset(160), "floor_seed": old, "pipeline_scope": old}
        unmarked = {key: value for key, value in start.items() if key != "floor_seed"}
        moved = {**_stream_offset(170), "floor_seed": new}
        with (
            mock.patch.object(connector, "_confirmed_floor_seed", return_value=(unmarked, old)),
            mock.patch.object(
                connector, "_read_table_deletes_from", return_value=(iter(()), moved)
            ),
        ):
            _, end = connector._read_table_deletes("app.orders", start, {})
        self.assertEqual(end["floor_seed"], new)

    def test_a_staging_transport_that_failed_to_resolve_is_resolved_again(self):
        # Left resolved with no Files API after a failed first mint, every later call of the
        # reader staged over FUSE: snapshot.staging.transport=rest, which refuses FUSE, too.
        connector = self.connector(FakeBridge(), **{"snapshot.staging.transport": "rest"})
        connector._staging_transport_resolved = False
        connector._staging_files_api = None
        connector._staging_workspace_host = "https://ws.example"
        provider = mock.Mock()
        provider.bearer.side_effect = [
            informix_module.WorkspaceHttpError("busy", 503),
            "dapi-1",
        ]
        with mock.patch.object(
            connector, "_build_staging_credential_provider", return_value=provider
        ):
            with self.assertRaises(informix_module.WorkspaceHttpError):
                connector._staging_transport()
            self.assertIsNotNone(connector._staging_transport())

    def test_state_connection_key_includes_port(self):
        # The key pair identifies which Informix endpoint and table a state record
        # belongs to, so two ports must never collide while equivalent spellings
        # of one endpoint must agree.
        table = Table.parse(_table(), "demo")
        first = self.connector(FakeBridge(), port="9088")
        second = self.connector(FakeBridge(), port="9089")

        self.assertNotEqual(
            first._table_state_keys(table),
            second._table_state_keys(table),
        )
        equivalent = self.connector(FakeBridge())
        equivalent.options.update(
            hostname="EXAMPLE.COM.", port="09088", server="demo", database="demo"
        )
        canonical = self.connector(FakeBridge())
        canonical.options.update(
            hostname="example.com", port="9088", server="demo", database="demo"
        )
        self.assertEqual(
            equivalent._table_state_keys(table),
            canonical._table_state_keys(table),
        )
        distinct_case = self.connector(FakeBridge())
        distinct_case.options.update(
            hostname="example.com", port="9088", server="DEMO", database="DEMO"
        )
        self.assertNotEqual(
            distinct_case._table_state_keys(table),
            canonical._table_state_keys(table),
        )
        with self.assertRaisesRegex(ValueError, "Unity Catalog Volume"):
            InformixLakeflowConnect(
                {
                    "database": "demo",
                    "hostname": "host",
                    "snapshot.staging.location": "/Volumes/catalog-only",
                    "lakebase.password": "test-state-password",
                }
            )

    def test_a_stream_read_starts_the_staging_token_chain_and_keeps_it_fresh(self):
        # Started while the reader's starting credential is valid (it lasts about two days)
        # and refreshed on each stream read: a process first staging after that, or a
        # chain gone unused past a token's lifetime, could mint nothing and staged over FUSE.
        calls = []

        class _FilesApi:
            rejected = False

            def keep_fresh(self):
                calls.append("fresh")

        connector = self.connector(FakeBridge())
        with mock.patch.object(InformixLakeflowConnect, "_keep_staging_credential") as keep:
            connector.read_table("app.orders", {}, {})
            self.assertEqual(keep.call_count, 1)
            # A batch read stages nothing later: it starts no chain.
            self.connector(FakeBridge()).read_table("app.orders", None, {})
            self.assertEqual(keep.call_count, 1)
        with mock.patch.object(connector, "_staging_transport", return_value=_FilesApi()):
            connector._keep_staging_credential()
            connector._keep_staging_credential()
        self.assertEqual(calls, ["fresh", "fresh"])
        fuse = self.connector(FakeBridge(), **{"snapshot.staging.transport": "fuse"})
        with mock.patch.object(fuse, "_staging_transport") as transport:
            fuse._keep_staging_credential()
        transport.assert_not_called()

    def test_a_staging_token_chain_that_could_not_start_is_tried_a_minute_on(self):
        # Left to the stage that needs the transport, which resolves it again; read after
        # read, a failing mint retried its request each time.
        connector = self.connector(FakeBridge())
        now = {"t": 1000.0}
        failure = informix_module.WorkspaceHttpError("unavailable", 503)
        with (
            mock.patch.object(connector, "_staging_transport", side_effect=failure) as transport,
            mock.patch.object(informix_module.time, "monotonic", lambda: now["t"]),
        ):
            connector._keep_staging_credential()
            self.assertFalse(connector._staging_transport_resolved)
            connector._keep_staging_credential()
            self.assertEqual(transport.call_count, 1)
            now["t"] += 60.0
            connector._keep_staging_credential()
            self.assertEqual(transport.call_count, 2)

    def test_pages_staged_under_another_flows_scope_are_cleaned_from_there(self):
        # A table.migration relocation serves pages staged under the capturing flow's scope:
        # the stream offset it ends on names that scope, and the cleanup looks there.
        connector = self.connector(FakeBridge())
        table = connector._table("app.orders", {})
        other = hashlib.sha256(b"capturing flow").hexdigest()[:32]
        end = connector._naming_scan(
            {"pipeline_scope": connector._registration_scope}, table, other, "1" * 32, {}
        )
        self.assertEqual(end["staged_scope"], other)
        self.assertNotIn(
            "staged_scope",
            connector._naming_scan({"pipeline_scope": other}, table, other, "1" * 32, {}),
        )
        looked = []
        with mock.patch.object(
            connector,
            "_snapshot_stage_namespace",
            side_effect=lambda t, scope, schema: looked.append(scope) or "/nonexistent/stage",
        ):
            connector._cleanup_completed_snapshot_stage(table, {**_stream_offset(), **end})
        self.assertEqual(looked, [other])

    def test_a_dropped_mount_on_the_delete_channel_also_yields(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)
        checkpoint = _stream_offset()

        with (
            mock.patch.object(
                bridge,
                "read_changes",
                side_effect=OSError(errno.ENOTCONN, "Transport endpoint is not connected"),
            ),
            mock.patch.object(informix_module.time, "sleep"),
        ):
            rows, offset = connector.read_table_deletes("app.orders", checkpoint, {})

        self.assertEqual(list(rows), [])
        self.assertEqual(offset["dropped_mount_retry_count"], 1)

    def test_a_serve_relocated_twice_keeps_its_pages_first_scope(self):
        # A seed taken mid-snapshot points stage_scope at the scope its pages were staged
        # under. Parked again before the serve finishes, that offset already carries one,
        # and the new seed must keep it rather than point at the scope that parked it.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 6)]
        options = {"snapshot.page.size": "1", "stream.partitioned.snapshot.pages.per.batch": "2"}
        connector = self._partitioned_connector(bridge, **options)
        first = connector.latest_offset("app.orders", {}, {})
        parked = dict(first, pipeline_scope="b" * 32, stage_scope="a" * 32)
        table = connector._table("app.orders", {})

        seeded = connector._handoff_seed_from_token(table, {"offset_json": json.dumps(parked)})

        self.assertEqual(seeded["stage_scope"], "a" * 32)
        self.assertEqual(seeded["pipeline_scope"], connector._pipeline_scope())

    def test_a_restored_seed_served_from_its_pages_drops_the_cutover_tokens(self):
        # A seed taken mid-snapshot is served by the page plan after Restore, not by the
        # read path that drops the tokens the cutover left; the plan must drop them, once.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 6)]
        options = {"snapshot.page.size": "1", "stream.partitioned.snapshot.pages.per.batch": "2"}
        connector = self._partitioned_connector(bridge, **options)
        first = connector.latest_offset("app.orders", {}, {})

        with mock.patch.object(connector, "_drop_orphaned_handoff_tokens") as drop:
            end = connector.latest_offset("app.orders", {}, dict(first, handoff_seeded=True))
            connector.latest_offset("app.orders", {}, end)

        drop.assert_called_once()
        self.assertNotIn("handoff_seeded", end)

    def test_a_snapshot_finished_in_a_later_update_cleans_the_stage_it_started_in(self):
        # Offsets keep the scope that staged the pages, so the first stream read cleans that
        # stage, not one under the current update's scope, which holds nothing.
        connector = self.connector(FakeBridge(), registration_scope="later-update")
        table = connector._table("app.orders", {})
        offset = _stream_offset()  # written under the earlier update's scope
        self.assertNotEqual(offset["pipeline_scope"], connector._pipeline_scope())
        staged = connector._snapshot_stage_namespace(
            table, offset["pipeline_scope"], offset["schema_id"]
        )

        with mock.patch.object(
            informix_module.PurePythonInformixBridge, "_remove_connection_slot_tree"
        ) as remove:
            connector._cleanup_completed_snapshot_stage(table, offset)

        self.assertEqual(remove.call_args.args[0], staged)

    def test_a_volume_still_denied_after_its_retries_leaves_a_cleanup_undone_not_failed(self):
        # The removal opens the stage's directories with retries, and once they run out it
        # raises SharedStateAccessUnavailable, not the OSError these best-effort cleanups
        # caught: a page published failed in its candidate's removal, a consumed page's
        # removal failed a chunk copy, and a finished stage's failed the stream read.
        connector = self.connector(FakeBridge())
        table = connector._table("app.orders", {})
        scope, schema_id = connector._pipeline_scope(), "schema-denied"
        denied = informix_module.SharedStateAccessUnavailable("temporarily inaccessible")
        with (
            mock.patch.object(
                informix_module.PurePythonInformixBridge,
                "_remove_connection_slot_tree",
                side_effect=denied,
            ),
            self.assertLogs(informix_modules.LOGGER, "WARNING") as logs,
        ):
            connector._publish_snapshot_stage_page(
                table, scope, schema_id, 100, 0, [{"id": 1, "value": "a"}], None
            )
            connector._delete_snapshot_page(
                os.path.join(connector._snapshot_stage_namespace(table, scope, schema_id), "x")
            )
            connector._cleanup_completed_snapshot_stage(table, _stream_offset())
        self.assertEqual(len(logs.output), 3)

    def test_one_reader_per_gc_interval_sweeps_the_whole_connections_stale_staging(self):
        # The per-table sweep reaches only the tables a reader serves. Once per state GC
        # interval one reader of the connection also sweeps every table's staging, so a
        # dropped table's or a deleted pipeline's pages go too; readers that lose the claim
        # in Lakebase sweep nothing.
        location = self._shared_state.name

        def reader():
            return self._pipeline_reader(location)

        first, table = reader()
        root = os.path.join(location, first._table_state_keys_for(table.native_identity)[0])
        retention = first._snapshot_staging_retention_seconds

        def staged(table_key, age):
            return self._staged_run(root, table_key, age)

        stale, fresh = staged("a" * 24, retention + 10), staged("b" * 24, 0)
        first._touch_table_state(table)
        self._flush_snapshot_cleanup(first)
        self.assertFalse(os.path.exists(stale))
        self.assertTrue(os.path.isdir(fresh))
        second, table = reader()
        stale = staged("c" * 24, retention + 10)
        second._touch_table_state(table)
        self._flush_snapshot_cleanup(second)
        self.assertTrue(os.path.isdir(stale))
        self._lakebase.database.advance(24 * 3600)
        third, table = reader()
        third._touch_table_state(table)
        self._flush_snapshot_cleanup(third)
        self.assertFalse(os.path.exists(stale))

    def test_each_staging_location_of_a_database_is_swept_on_its_own(self):
        # Two connections to one database can stage under different locations. Each location
        # has its own claim, so a reader staging there sweeps it once per interval, whichever
        # location another reader of the database swept.
        with tempfile.TemporaryDirectory() as other:
            for location in (self._shared_state.name, other):
                connector, table = self._pipeline_reader(location)
                root = os.path.join(
                    location, connector._table_state_keys_for(table.native_identity)[0]
                )
                stale = self._staged_run(
                    root, "d" * 24, connector._snapshot_staging_retention_seconds + 10
                )
                connector._touch_table_state(table)
                self._flush_snapshot_cleanup(connector)
                self.assertFalse(os.path.exists(stale), location)

    def test_an_append_upsert_channel_with_tombstones_still_reads_delete_only_pages(self):
        # On the append path a DELETE lands on the upsert channel as a tombstone, so the
        # pages of a delete-only transaction are read there.
        options = {"append.only.ingestion": "true"}
        connector, checkpoint = self._delete_only_spill("spill-tombstones", options)
        rows, _ = connector.read_table("app.orders", checkpoint, options)
        self.assertEqual(
            sorted((row["id"], row["_informix_op"]) for row in rows),
            [(0, "d"), (1, "d"), (2, "d")],
        )

    def test_completed_snapshot_stage_is_removed_after_stream_checkpoint(self):
        bridge = FakeBridge()
        connector = self.connector(
            bridge,
            registration_scope="snapshot-stage-cleanup",
            **{"snapshot.page.size": "1"},
        )
        _, first_end = connector.read_table("app.orders", {}, {})
        _, stream_end = connector.read_table("app.orders", first_end, {})
        table = Table.parse(bridge.tables[0], "demo")
        stage = connector._snapshot_stage_namespace(
            table,
            connector._pipeline_scope(stream_end),
            str(stream_end["schema_id"]),
        )
        self.assertTrue(os.path.isdir(stage))

        connector.read_table("app.orders", stream_end, {})

        self.assertFalse(os.path.exists(stage))

    def test_completed_stage_cleanup_survives_a_concurrent_page_delete(self):
        # The serve path deletes consumed pages on a background pool, so one can vanish
        # mid-walk; the walk then stops with FileNotFoundError. The cleanup must walk
        # again rather than leave the rest of the stage behind marked as cleaned.
        bridge = FakeBridge()
        connector = self.connector(
            bridge,
            registration_scope="snapshot-stage-race",
            **{"snapshot.page.size": "1"},
        )
        _, first_end = connector.read_table("app.orders", {}, {})
        _, stream_end = connector.read_table("app.orders", first_end, {})
        table = Table.parse(bridge.tables[0], "demo")
        stage = connector._snapshot_stage_namespace(
            table, connector._pipeline_scope(stream_end), str(stream_end["schema_id"])
        )
        remove = PurePythonInformixBridge._remove_connection_slot_tree
        calls = []

        def cut_short(path):
            calls.append(path)
            if len(calls) == 1:
                os.makedirs(os.path.join(path, "late-page"), exist_ok=True)
                raise FileNotFoundError(path)
            return remove(path)

        with mock.patch.object(PurePythonInformixBridge, "_remove_connection_slot_tree", cut_short):
            connector._cleanup_completed_snapshot_stage(table, stream_end)

        self.assertGreaterEqual(len(calls), 2)
        self.assertFalse(os.path.exists(stage))
        self.assertIn(stage, connector._cleaned_snapshot_stages)

        os.makedirs(stage)
        connector._cleaned_snapshot_stages.discard(stage)
        always_cut = mock.Mock(side_effect=FileNotFoundError(stage))
        with mock.patch.object(
            PurePythonInformixBridge, "_remove_connection_slot_tree", always_cut
        ):
            connector._cleanup_completed_snapshot_stage(table, stream_end)

        self.assertTrue(os.path.exists(stage))
        self.assertNotIn(stage, connector._cleaned_snapshot_stages)  # a later read retries

    def test_snapshot_mode_initial_only_stops_after_snapshot(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)

        first_rows, checkpoint = connector.read_table(
            "app.orders", {}, {"snapshot.mode": "initial_only"}
        )
        later_rows, unchanged = connector.read_table(
            "app.orders", checkpoint, {"snapshot.mode": "initial_only"}
        )
        delete_rows, delete_offset = connector.read_table_deletes(
            "app.orders", {}, {"snapshot.mode": "initial_only"}
        )

        self.assertEqual([row["id"] for row in first_rows], [1, 2])
        self.assertEqual(list(later_rows), [])
        self.assertEqual(unchanged, checkpoint)
        self.assertEqual(list(delete_rows), [])
        self.assertEqual(delete_offset, {})

    def test_snapshot_mode_cdc_only_starts_at_current_lsn(self):
        bridge = FakeBridge()
        bridge.now = 125
        connector = self.connector(bridge)

        rows, checkpoint = connector.read_table("app.orders", {}, {"snapshot.mode": "cdc_only"})
        delete_rows, delete_checkpoint = self.connector(bridge).read_table_deletes(
            "app.orders", {}, {"snapshot.mode": "cdc_only"}
        )

        self.assertEqual(list(rows), [])
        self.assertEqual(checkpoint["phase"], "stream")
        self.assertEqual(checkpoint["commit_lsn"], "125")
        self.assertEqual(bridge.snapshot_calls, [])
        self.assertEqual(list(delete_rows), [])
        self.assertEqual(delete_checkpoint["commit_lsn"], "125")

    def test_a_full_refresh_delete_seed_reads_a_finished_spilled_run_again(self):
        # A full refresh's delete reader seeds at the update's start, a page start, and reads
        # from there in its next batch. A spilled transaction an earlier update had finished,
        # committed on that page, came back marked done: its pages were not written again, and
        # reading them failed (221) on every retry. The snapshot boundary's reset, past the
        # boundary, does not reach it.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        table = Table.parse(_table(), "demo")
        bridge.now = 135
        changes = [
            {"op": "DELETE", "tx_id": 7, "lsn": 102 + i, "table": table.identity, "row": {"id": i}}
            for i in range(3)
        ]
        with mock.patch.object(bridge, "prepare_initial_capture", return_value=128):
            prior = reader(1)
            part, run, key = self._spilled_run(prior, table, changes, commit=133)
            informix_module.merge_spill_run(
                prior._lakebase_connection(),
                prior._lakebase_state_namespace(),
                key,
                {
                    "done": {"upsert": True, "delete": True},
                    "required": ["upsert", "delete"],
                    "commit_lsn": "133",
                },
            )
            shutil.rmtree(run, ignore_errors=True)
            deletes = reader(2, "full_refresh")
            _rows, seeded = deletes.read_table_deletes("app.orders", {}, {})
            self.assertEqual(int(seeded["commit_lsn"]), 128)
            self._spilled_run(deletes, table, changes, commit=133)
            bridge.changes = [
                {"op": "BEGIN", "tx_id": 7, "lsn": 101},
                dict(part),
                {"op": "COMMIT", "tx_id": 7, "lsn": 133},
            ]
            rows, _end = deletes.read_table_deletes("app.orders", seeded, {})

            self.assertEqual(sorted(row["id"] for row in rows), [0, 1, 2])

    def test_a_resnapshot_seed_reads_the_floor_past_this_updates_boundary(self):
        # The boundary this update's full refresh started at was kept for the reader, and a
        # delete reader that resnapshotted in the same process took it back from there: below
        # the log, it ended there again and again, and a floor published past it since was
        # dropped for being newer. A reader started afresh read the floor.
        seeds = []
        for afresh in (False, True):
            bridge = FakeBridge()
            bridge.now, bridge.minimum = 100, 1
            connector = self.connector(bridge)
            connector.set_update_request("full_refresh")
            table = Table.parse(_table(), "demo")
            scope = connector._pipeline_scope()
            connector._initial_lsn(table, scope=scope)
            schema_id = connector._snapshot_schema_ids[(scope, table.identity)]
            bridge.minimum, bridge.now = 150, 250
            connector._publish_delete_snapshot_floor(table, schema_id, 200, scope, resnapshot=True)
            if afresh:
                connector = self.connector(bridge)
                connector.set_update_request("full_refresh")
                table = connector._table("app.orders", {})
            seeds.append(connector._resnapshot_delete_seed(table, scope)["commit_lsn"])

        self.assertEqual(seeds, ["200", "200"])

    def test_a_floor_written_before_the_latest_reset_seeds_no_bootstrap(self):
        # The floor a bootstrapping delete flow anchors at was taken whenever it was written:
        # one written before the pipeline's latest full refresh, refused by the other floor
        # reads, started it at deletes of rows no target held.
        import time

        bridge = FakeBridge()
        bridge.now, bridge.minimum = 120, 1
        scope = f"{uuid.UUID(int=21)}_@_{uuid.UUID(int=2)}"
        publisher = self.connector(bridge)
        publisher.set_registration_scope(scope)
        publisher.set_update_request("continue")
        table = Table.parse(_table(), "demo")
        publisher._initial_lsn(table, scope=scope)
        schema_id = publisher._snapshot_schema_ids[(scope, table.identity)]
        publisher._publish_delete_snapshot_floor(table, schema_id, 110, scope)
        fingerprint = informix_module._schema_fingerprint(table)
        reader = self.connector(bridge)
        reader.set_registration_scope(scope)
        reader.set_update_request("continue")
        self.assertEqual(reader._read_delete_snapshot_floor(table, schema_id, fingerprint)[0], 110)

        reader.set_update_request("continue", reset_at=time.time() + 60)

        self.assertIsNone(reader._delete_floor_seed(table))
        self.assertIsNone(reader._read_delete_snapshot_floor(table, schema_id, fingerprint))

    def test_a_delete_reader_started_again_below_its_checkpoint_reads_its_spilled_runs_again(self):
        # auto_snapshot started an expired delete checkpoint again at the floor or the upsert
        # reader's start, below its own commit; only a full refresh's own start (477) reset
        # its spilled runs. Both channels had finished one committed between, so its pages
        # were gone, the poll wrote none, and each read of it failed (221) for days.
        connector = self.connector(FakeBridge())
        checkpoint = {**_stream_offset(200), "begin_lsn": "80"}
        options = {"snapshot.mode": "auto_snapshot"}
        for end, replay, reset in (
            ({**_stream_offset(150)}, None, [150]),
            ({**_stream_offset(200)}, None, []),
            ({**_stream_offset(150)}, "150", []),
        ):
            with self.subTest(end=end["commit_lsn"], replay=replay):
                calls = []
                replaying = (
                    {} if replay is None else {informix_module._REPLAY_STOP_LSN_OPTION: replay}
                )
                with (
                    mock.patch.object(
                        connector, "_read_table_deletes_from", return_value=(iter(()), end)
                    ),
                    mock.patch.object(
                        connector,
                        "_reset_spilled_runs",
                        side_effect=lambda _table, channels, lsn: calls.append((channels, lsn)),
                    ),
                ):
                    connector._read_table_deletes(
                        "app.orders",
                        checkpoint,
                        {**options, **replaying},
                        snapshot_mode="auto_snapshot",
                    )
                self.assertEqual(calls, [(["delete"], lsn) for lsn in reset])

    def test_snapshot_mode_auto_snapshot_resnapshots_expired_checkpoint(self):
        bridge = FakeBridge()
        bridge.minimum = 91
        bridge.now = 150
        checkpoint = _stream_offset(90)
        checkpoint["pipeline_scope"] = "f" * 32

        rows, recovered = self.connector(bridge).read_table(
            "app.orders",
            checkpoint,
            {"snapshot.mode": "auto_snapshot", "snapshot.page.size": "1"},
        )
        delete_rows, delete_recovered = self.connector(bridge).read_table_deletes(
            "app.orders", checkpoint, {"snapshot.mode": "auto_snapshot"}
        )

        self.assertEqual([row["id"] for row in rows], [1])
        self.assertEqual(recovered["commit_lsn"], "150")
        self.assertIn("incremental", recovered)
        self.assertFalse(recovered["incremental"]["done"])
        self.assertNotEqual(recovered["pipeline_scope"], checkpoint["pipeline_scope"])
        self.assertEqual(list(delete_rows), [])
        self.assertEqual(delete_recovered["commit_lsn"], "150")
        self.assertEqual(delete_recovered["pipeline_scope"], recovered["pipeline_scope"])

    def test_an_auto_snapshot_replay_whose_end_is_past_the_log_reads_nothing(self):
        # A stream batch replayed from a start the log no longer holds resnapshots, its copy
        # drained into the one batch for its logged end. With that end past the log too, the
        # next batch resnapshots again from it: the drain was a full copy for nothing, and
        # past 64 chunks it failed the replay for good (239).
        bridge = FakeBridge()
        bridge.minimum, bridge.now = 100, 150
        start, end = _stream_offset(80), _stream_offset(90)
        start["pipeline_scope"] = end["pipeline_scope"] = "f" * 32
        options = {"snapshot.mode": "auto_snapshot", "snapshot.page.size": "1"}

        self.assertEqual(self._replay_in_a_later_update(bridge, options, start, end), [])

        # Its end still in the log, it drains the copy as before.
        bridge.minimum = 85
        self.assertEqual(self._replay_in_a_later_update(bridge, options, start, end), [1, 2])

    def test_an_auto_snapshot_delete_reader_ahead_of_the_resnapshot_waits_without_ending(self):
        # The delete reader of an expired checkpoint reads before the upsert reader has
        # published the update's resnapshot boundary. An unchanged offset would read as a
        # drained source and end a triggered update with no seed, so it yields a changed one
        # at the same position, then seeds once the boundary is published.
        bridge = FakeBridge()
        bridge.minimum = 91
        bridge.now = 150
        checkpoint = _stream_offset(90)
        checkpoint["pipeline_scope"] = "f" * 32
        options = {"snapshot.mode": "auto_snapshot"}

        _, waiting = self.connector(bridge).read_table_deletes("app.orders", checkpoint, options)

        self.assertNotEqual(waiting, checkpoint)
        self.assertEqual(waiting["commit_lsn"], checkpoint["commit_lsn"])
        self.connector(bridge).read_table("app.orders", checkpoint, dict(options))
        _, seeded = self.connector(bridge).read_table_deletes("app.orders", waiting, options)
        self.assertEqual(seeded["commit_lsn"], "150")
        self.assertNotIn("trigger_boundary_retry_count", seeded)

    def test_an_auto_snapshot_resnapshot_seeds_a_delete_flow_that_never_checkpointed(self):
        # The upsert reader published the update's channel start at its expired checkpoint
        # before auto_snapshot replaced it; the lowest start wins, so the record keeps naming
        # a position the log no longer holds. A delete flow with no checkpoint seeds at the
        # resnapshot's boundary instead of waiting on that position for the whole update.
        bridge = FakeBridge()
        bridge.minimum = 91
        bridge.now = 150
        checkpoint = _stream_offset(90)
        checkpoint["pipeline_scope"] = "f" * 32
        options = {"snapshot.mode": "auto_snapshot"}
        self.connector(bridge).read_table("app.orders", checkpoint, dict(options))

        _, seed = self.connector(bridge).read_table_deletes("app.orders", {}, options)

        self.assertEqual(seed["commit_lsn"], "150")

    def test_a_blocking_resnapshot_replayed_across_its_pages_stays_re_established(self):
        # The resnapshot fitted one page, so its batch ended in the stream phase. Rows were
        # added before the replay, which resnapshots over several pages: the range stays
        # re-established across them rather than only on the read that started it.
        bridge, options, start, _, end = self._blocking_resnapshot([{"id": 1, "value": "a"}])
        self.assertEqual(end["phase"], "stream")
        bridge.rows += [{"id": 2, "value": "b"}, {"id": 3, "value": "c"}]

        self.assertEqual(self._replay_in_a_later_update(bridge, options, start, end), [1, 2, 3])

    def test_snapshot_mode_auto_snapshot_starts_incrementally_without_checkpoint(self):
        bridge = FakeBridge()

        rows, checkpoint = self.connector(bridge).read_table(
            "app.orders",
            {},
            {"snapshot.mode": "auto_snapshot", "snapshot.page.size": "1"},
        )

        self.assertEqual([row["id"] for row in rows], [1])
        self.assertEqual(checkpoint["phase"], "stream")
        self.assertIn("incremental", checkpoint)
        self.assertFalse(checkpoint["incremental"]["done"])

    def test_snapshot_mode_recovery_rejects_new_or_changed_schema(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)
        with self.assertRaisesRegex(InformixError, "existing stream checkpoint"):
            connector.read_table("app.orders", {}, {"snapshot.mode": "recovery"})

        changed = _table()
        changed["columns"] = [
            *changed["columns"],
            {
                "name": "added",
                "type_name": "VARCHAR",
                "nullable": True,
                "cdc_supported": True,
            },
        ]
        bridge.tables[0] = changed
        with self.assertRaisesRegex(InformixError, "source schema differs"):
            self.connector(bridge).read_table(
                "app.orders", _stream_offset(), {"snapshot.mode": "recovery"}
            )

    def test_handoff_requires_a_cdc_capable_table(self):
        bridge = FakeBridge()
        bridge.tables = [_table(cdc=False)]

        with self.assertRaisesRegex(ValueError, "CDC-capable"):
            self.connector(bridge).read_table(
                "app.orders", _stream_offset(), {"table.migration": "true"}
            )

    def test_snapshot_mode_handoff_is_rejected_in_favor_of_table_migration(self):
        # snapshot.mode=handoff is gone; it points the operator at table.migration.
        bridge = FakeBridge()
        with self.assertRaisesRegex(ValueError, "table.migration"):
            self.connector(bridge).read_table(
                "app.orders", _stream_offset(125), {"snapshot.mode": "handoff"}
            )

    def test_an_append_cutover_names_the_change_position_where_the_flows_differ_by_it(self):
        # Compared by commit and change position, but named by the commit's alone: flows
        # stopped inside one commit were said to be at the same LSN.
        migration = {"table.migration": "true"}
        bridge = FakeBridge()
        capture = self.connector(bridge)
        capture.read_table("app.orders", _stream_offset(125), migration)
        inside = {**_stream_offset(125), "change_lsn": "124", "begin_lsn": "120"}
        capture.read_table_deletes("app.orders", inside, migration)

        expected = r"at LSN 125 but its delete flow at 125 \(change 124\)"
        with self.assertRaisesRegex(InformixError, expected):
            self.connector(bridge).read_table(
                "app.orders", {}, {**migration, "append.only.ingestion": "true"}
            )

    def test_handoff_cutover_without_a_parked_offset_fails_closed(self):
        bridge = FakeBridge()

        with self.assertRaisesRegex(InformixError, "no parked checkpoint"):
            self.connector(bridge).read_table(
                "app.orders",
                {},
                {"table.migration": "true", "append.only.ingestion": "true"},
            )

    def test_handoff_delete_channel_without_token_falls_back_to_upsert_boundary(self):
        # If only the upsert channel was captured, the delete cutover has no parked token;
        # it must not crash -- it falls back to the ordinary bootstrap that adopts the
        # upsert boundary published under the new scope.
        bridge = FakeBridge()
        list(self.connector(bridge).read_table("app.orders", {}, {})[0])

        rows, offset = self.connector(bridge).read_table_deletes(
            "app.orders", {}, {"table.migration": "true"}
        )

        self.assertEqual(list(rows), [])
        self.assertEqual(offset["commit_lsn"], "90")  # adopted the upsert boundary

    def test_delete_reader_uses_boundary_published_by_upsert_reader(self):
        snapshot_bridge = FakeBridge()
        snapshot_connector = self.connector(snapshot_bridge)
        list(snapshot_connector.read_table("app.orders", {}, {})[0])

        delete_bridge = FakeBridge()
        delete_bridge.now = 120
        delete_connector = self.connector(delete_bridge)
        _, offset = delete_connector.read_table_deletes("app.orders", {}, {})

        self.assertEqual(offset["commit_lsn"], "90")
        self.assertEqual(snapshot_bridge.prepared_identities, ["demo:app.orders"])
        self.assertEqual(delete_bridge.prepared_identities, [])

    def test_delete_reader_keeps_connection_maintenance_cleanup_enabled(self):
        connector = self.connector(FakeBridge())

        def read_deletes(*args, **kwargs):
            self.assertNotEqual(
                connector.options.get("_informix.connection.cleanup.enabled"),
                "false",
            )
            return iter(()), {}

        with mock.patch.object(connector, "_read_table_deletes", side_effect=read_deletes):
            rows, offset = connector.read_table_deletes("app.orders", {}, {})

        self.assertEqual(list(rows), [])
        # Carries only the advisory bootstrap retry counter -- no position, so it
        # cannot move a checkpoint.
        self.assertIsNone(offset.get("phase"))
        self.assertEqual(
            set(offset) - {"schema_node_fallback_retry_count"}, set(), f"unexpected keys: {offset}"
        )

    def test_delete_reader_retries_without_blocking_until_upsert_publishes_boundary(self):
        delete_connector = self.connector(FakeBridge())
        rows, pending = delete_connector.read_table_deletes("app.orders", {}, {})

        self.assertEqual(list(rows), [])
        self.assertIsNone(pending.get("phase"), "a declining bootstrap yields no position")

        snapshot_bridge = FakeBridge()
        list(self.connector(snapshot_bridge).read_table("app.orders", {}, {})[0])
        _, initialized = delete_connector.read_table_deletes("app.orders", pending, {})

        self.assertEqual(initialized["commit_lsn"], "90")

    def test_delete_reader_waits_for_upsert_boundary_without_opening_informix(self):
        class NoConnectionBridge(FakeBridge):
            def get_table(self, identity):
                raise AssertionError("coordination wait acquired an Informix connection")

        connector = self.connector(NoConnectionBridge())

        rows, pending = connector.read_table_deletes("app.orders", {}, {})

        self.assertEqual(list(rows), [])
        self.assertEqual(pending, {"schema_node_fallback_retry_count": 1})

    def test_a_completed_append_snapshot_stage_is_removed_once_it_streams(self):
        # An append-only table's initial snapshot stages its pages like a keyed one, so the
        # first stream read after it removes the stage instead of leaving it to the sweep.
        connector, bridge = self._keyless_connector(registration_scope="append-stage-cleanup")
        options = dict(self.APPEND, **{"snapshot.mode": "initial"})
        rows, stream_end = connector.read_table("app.orders", {}, options)
        list(rows)
        stage = connector._snapshot_stage_namespace(
            Table.parse(bridge.tables[0], "demo"),
            connector._pipeline_scope(stream_end),
            str(stream_end["schema_id"]),
        )
        self.assertTrue(os.path.isdir(stage))

        connector.read_table("app.orders", stream_end, options)

        self.assertFalse(os.path.exists(stage))

    def test_append_only_has_no_delete_channel(self):
        connector, _ = self._keyless_connector()
        # Let the default append upsert path publish its channel start. Before
        # that, an uncheckpointed delete reader deliberately avoids opening an
        # Informix connection while it waits for upsert coordination.
        connector.read_table("app.orders", {}, {})

        # An empty batch here would read as "no deletes, ever" rather than a
        # misconfiguration, so this must raise.
        with self.assertRaisesRegex(ValueError, "no delete channel"):
            connector.read_table_deletes("app.orders", {}, {})

    def test_append_only_refuses_a_delete_channel_even_with_a_primary_key(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)

        with self.assertRaisesRegex(ValueError, "no delete channel"):
            connector.read_table_deletes("app.orders", {}, dict(self.APPEND))

    def test_append_delete_tombstones_can_be_switched_off_per_table(self):
        rows = self._append_stream({"append.delete.tombstones": "false"})

        self.assertEqual(self._ops(rows), [(1, "a", "c")])

    def test_append_delete_tombstones_can_be_switched_off_connection_wide(self):
        rows = self._append_stream({}, **{"append.delete.tombstones": "false"})

        self.assertEqual(self._ops(rows), [(1, "a", "c")])

    def test_a_table_tombstone_option_overrides_the_connection_setting(self):
        rows = self._append_stream(
            {"append.delete.tombstones": "true"}, **{"append.delete.tombstones": "false"}
        )

        self.assertEqual(self._ops(rows), [(1, "a", "c"), (1, "a", "d")])

    def test_a_keyed_cdc_upsert_channel_never_emits_a_tombstone(self):
        # The pipeline applies a keyed table's deletes only through the delete flow; a
        # 'd' row on its upsert view would be merged as an upsert, so the option must
        # not leak onto the normal CDC path.
        for option in ({}, {"append.delete.tombstones": "true"}):
            with self.subTest(option=option):
                bridge = FakeBridge()  # default app.orders has a primary key
                bridge.now = 200
                bridge.changes = list(self._APPEND_DELETE_CHANGES)
                connector = self.connector(bridge)

                changes, _ = connector.read_table("app.orders", _stream_offset(), option)
                deletes, _ = connector.read_table_deletes("app.orders", _stream_offset(), option)

                self.assertEqual(self._ops(changes), [(1, "a", "c")])
                self.assertEqual([(row["id"], row["_informix_op"]) for row in deletes], [(1, "d")])

    def test_a_keyed_table_forced_to_append_emits_a_tombstone_on_delete(self):
        # The gate is the append path, not the key: a keyed table opted into append
        # (append.only.ingestion=true alongside scd_type APPEND_ONLY) streams through the
        # same upsert channel, so its DELETE lands as a full-before-image 'd' row too --
        # key columns included, so a consumer can pair the tombstone with the row it
        # removes.
        rows = self._keyed_append_stream(self._APPEND_DELETE_CHANGES)

        self.assertEqual(self._ops(rows), [(1, "a", "c"), (1, "a", "d")])
        inserted, tombstone = rows
        self.assertEqual(set(tombstone), set(inserted))
        self.assertEqual(tombstone["id"], 1, "the key column survives on the tombstone")

    def test_key_change_tombstones_follow_the_tombstone_option(self):
        rows = self._keyed_append_stream(self._KEY_CHANGE, {"append.delete.tombstones": "false"})

        self.assertEqual(self._ops(rows), [(1, "a", "c"), (2, "b", "u")])

    def test_a_keyed_cdc_upsert_channel_never_tombstones_a_key_change(self):
        # On the normal CDC path the old key is removed by the delete channel; a 'd' row
        # on the upsert view would be merged as an upsert.
        for option in ({}, {"append.delete.tombstones": "true"}):
            with self.subTest(option=option):
                bridge = FakeBridge()  # default app.orders has a primary key
                bridge.now = 200
                bridge.changes = list(self._KEY_CHANGE)
                connector = self.connector(bridge)

                changes, _ = connector.read_table("app.orders", _stream_offset(), option)
                deletes, _ = connector.read_table_deletes("app.orders", _stream_offset(), option)

                self.assertEqual(self._ops(changes), [(1, "a", "c"), (2, "b", "u")])
                self.assertEqual([(row["id"], row["_informix_op"]) for row in deletes], [(1, "d")])

    def test_an_unsupported_append_snapshot_mode_is_rejected(self):
        connector, _ = self._keyless_connector()
        options = dict(self.APPEND, **{"snapshot.mode": "incremental"})

        with self.assertRaisesRegex(ValueError, "supports only snapshot.mode"):
            connector.read_table("app.orders", {}, options)

    def test_delete_reader_fails_with_any_refusal_the_upsert_reader_records(self):
        bridge = FakeBridge()
        checkpoint = self._checkpoint_then_add_a_column(bridge, {})
        refused = InformixError("cdc_startcapture failed with Informix error -83713")

        with mock.patch.object(informix_module.time, "sleep"):
            with mock.patch.object(bridge, "validate_initial_lsn", side_effect=refused):
                with self.assertRaisesRegex(InformixError, "-83713"):
                    self.connector(bridge).read_table("app.orders", checkpoint, {})
            with self.assertRaisesRegex(
                InformixError, "upsert reader refused the schema change .*-83713"
            ):
                self.connector(bridge).read_table_deletes("app.orders", checkpoint, {})

    def test_a_delete_reader_on_its_own_start_starts_again_where_its_upsert_reader_went_on(self):
        # A table the refresh left (pipelines.reset.allowed=false) keeps its upsert
        # checkpoint, which goes on from below the update's start: a delete reader that took
        # that start skipped the deletes between. The upsert reader publishes its start with
        # no floor of this update, and the delete reader starts again as one with no
        # checkpoint, at the lower of the floor and that start.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        _, first = reader(2, "full_refresh").read_table("app.orders", {}, {})
        bridge.now = 120
        deletes = reader(3, "full_refresh")
        _, seeded = deletes.read_table_deletes("app.orders", {}, {})
        self.assertEqual(seeded["commit_lsn"], "120")
        reader(3, "full_refresh").read_table("app.orders", dict(first), {})

        with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
            _, again = deletes.read_table_deletes("app.orders", seeded, {})

        self.assertIn("went on from a checkpoint", "\n".join(logs.output))
        self.assertEqual(again["commit_lsn"], "90")
        self.assertNotIn("floor_seed", again)

    def test_an_own_start_beside_a_resnapshot_floor_keeps_its_mark(self):
        # A resnapshot's floor, with none before it, read as a later update's snapshot of the
        # emptied target (291): the own start's position was dropped for that floor's.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        bridge.now = 120
        _, seeded = reader(3, "full_refresh").read_table_deletes("app.orders", {}, {})
        table = Table.parse(_table(), "demo")
        later = reader(5)
        later._publish_delete_snapshot_floor(
            table, seeded["schema_id"], 150, later._pipeline_scope(), resnapshot=True
        )

        self.assertEqual(
            later._confirmed_floor_seed(table, seeded, {}), (seeded, seeded["floor_seed"])
        )

    def test_a_floor_seed_at_a_resnapshot_goes_on_across_the_next_one(self):
        # The second resnapshot's floor named only the last snapshot that emptied the
        # target, not the first resnapshot: a position seeded at that one read as sent
        # past by a full refresh (291) and started again, skipping the deletes between.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        table = Table.parse(_table(), "demo")
        bridge.minimum = 200
        scope = lambda update: f"{uuid.UUID(int=21)}_@_{uuid.UUID(int=update)}"  # noqa: E731
        for update, resnapshot in ((2, False), (4, True), (5, True)):
            reader(update)._publish_delete_snapshot_floor(
                table, "1" * 32, 100 + update, scope(update), resnapshot=resnapshot
            )
        seeded = dict(_stream_offset(160), floor_seed=scope(4), pipeline_scope=scope(4))

        with self.assertNoLogs(informix_modules.LOGGER, level="WARNING"):
            confirmed, _ = reader(5)._confirmed_floor_seed(table, seeded, {})

        self.assertEqual(confirmed["commit_lsn"], "160")

    def test_a_full_refreshs_own_start_needs_no_connection_extract_or_scope(self):
        # A connection's extract applies only to tables under initial or initial_only; and a
        # connector with no registration scope said so by raising from the check that runs
        # before a slot is taken.
        extract = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, extract, True)
        reader = self._floor_updates(FakeBridge())
        connector = reader(3, "full_refresh")
        connector.options["snapshot.source"] = extract
        self.assertTrue(connector._full_refresh_delete_start({}, "incremental"))
        self.assertFalse(connector._full_refresh_delete_start({}, "initial"))
        connector._registration_scope = None
        self.assertFalse(connector._full_refresh_delete_start({}, "incremental"))

    def test_a_delete_reader_seeded_at_a_replaced_floor_starts_again_at_the_new_one(self):
        # A full refresh emptied the target and ended before this table's flows ran. The
        # next update's delete flow, first again, starts at the old snapshot's floor; the
        # upsert flow then snapshots anew. The delete reader starts again at that floor:
        # its position was the old snapshot's, on a rebuilt source in another log.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        _, old = reader(2, "full_refresh").read_table("app.orders", {}, {})
        later = reader(4)
        _, seeded = later.read_table_deletes("app.orders", {}, {})
        self.assertEqual(seeded["floor_seed"], old["pipeline_scope"])

        bridge.now = 70  # the rebuilt source's log is behind the old floor
        _, new = later.read_table("app.orders", {}, {})
        self.assertEqual(new["commit_lsn"], "70")
        rows, again = later.read_table_deletes("app.orders", seeded, {})

        self.assertEqual(list(rows), [])
        self.assertEqual(again["commit_lsn"], "70")
        # Marked with the floor it starts again at, which the next batch confirms.
        self.assertEqual(again["floor_seed"], new["pipeline_scope"])
        _, on = later.read_table_deletes("app.orders", again, {})
        self.assertNotIn("floor_seed", on)
