"""Tests of informix.py.

The connector class itself: its construction, mixins, merged file and contract.
"""

from __future__ import annotations

import errno
from unittest import mock

from informix_test_support import (
    FakeBridge,
    InformixError,
    LakeflowContractCase,
    Table,
    _committed_transactions,
    _schema_state,
    _stream_offset,
    _table,
    informix_module,
)


class ConnectorContractTests(LakeflowContractCase):
    """The contract suite's tests of the connector: run against the in-memory bridge."""

    def test_cdc_max_records_matches_live_informix_boundary(self):
        self.connector(**{"cdc.max.records": "256"})
        with self.assertRaisesRegex(ValueError, "must be <= 256"):
            self.connector(**{"cdc.max.records": "257"})

    def test_a_pipeline_looks_for_no_unused_projects(self):
        # A reader listed every project in the workspace, woke each connector project's
        # endpoint and deleted the idle ones, other servers' too. The Lakebase project
        # cleanup tool does that now, on request; asked for on a pipeline, the option fails.
        with self.assertRaisesRegex(ValueError, "no longer deletes Lakebase projects"):
            self.connector(FakeBridge(), **{"state.gc.drop.unused.projects": "true"})
        scope = "11111111-2222-3333-4444-555555555555_@_66666666-7777-8888-9999-000000000000"
        connector = self.connector(FakeBridge(), **{"state.gc.drop.unused.projects": "false"})
        connector.set_registration_scope(scope)
        table = connector._table("app.orders", {})
        connector._lakebase_state = mock.Mock()
        asked = []

        def state_op(call, operation):
            asked.append(operation)
            return 0

        connector._state_op_with_reconnect = state_op
        connector._activity_touched.clear()
        connector._touch_table_state(table)
        self.assertIn("stale-state GC", asked)
        self.assertNotIn("project cleanup claim", asked)

    def test_max_primary_key_composite_resolves_stepwise(self):
        # tw305's key: hpolicy (CHAR) + clm_no (DECIMAL). The max tuple is found
        # one column at a time so each read is an index sub-range scan, never a
        # whole-table sort -- and it holds even if the index mixes ASC/DESC.
        bridge = self._stepwise_bridge([[{"hpolicy": "H9"}], [{"clm_no": 5}]])

        result = bridge.max_primary_key("demo.app.tw305", ["hpolicy", "clm_no"])

        self.assertEqual(result, ["H9", 5])
        selects = bridge.transport.selects
        self.assertEqual(len(selects), 2)
        first_sql, first_params = selects[0]
        second_sql, second_params = selects[1]
        # First column: no equality prefix, ordered DESC, directive present.
        self.assertIn("{+FIRST_ROWS(1)}", first_sql)
        self.assertIn("FIRST 1 hpolicy", first_sql)
        self.assertNotIn("WHERE", first_sql)
        self.assertTrue(first_sql.rstrip().endswith("ORDER BY hpolicy DESC"))
        self.assertEqual(first_params, ())
        # Second column: pinned to the resolved first column via a bound param.
        self.assertIn("FIRST 1 clm_no", second_sql)
        self.assertIn("WHERE hpolicy = ?", second_sql)
        self.assertTrue(second_sql.rstrip().endswith("ORDER BY clm_no DESC"))
        self.assertEqual(second_params, ("H9",))

    def test_max_primary_key_stepwise_empty_table_returns_none(self):
        bridge = self._stepwise_bridge([[]])

        self.assertIsNone(bridge.max_primary_key("demo.app.tw305", ["hpolicy", "clm_no"]))
        # No second query once the first column has no rows.
        self.assertEqual(len(bridge.transport.selects), 1)

    def test_max_primary_key_stepwise_applies_and_restores_timeout(self):
        bridge = self._stepwise_bridge([[{"id": 42}]])

        result = bridge.max_primary_key("demo.app.orders", ["id"])

        self.assertEqual(result, [42])
        self.assertEqual(bridge.transport.timeouts, [300.0, 30.0])

    def test_max_primary_key_mixed_direction_flips_the_fetch_order(self):
        # Key (hpolicy ASC, clm_no DESC). The last tuple in the index's own scan
        # order is (max hpolicy, then MIN clm_no within it), so the leading column
        # fetches DESC (its max) and the descending column fetches ASC (its min).
        bridge = self._stepwise_bridge([[{"hpolicy": "H9"}], [{"clm_no": 1}]])

        result = bridge.max_primary_key(
            "demo.app.tw305", ["hpolicy", "clm_no"], key_descending=[False, True]
        )

        self.assertEqual(result, ["H9", 1])
        first_sql, _ = bridge.transport.selects[0]
        second_sql, second_params = bridge.transport.selects[1]
        self.assertTrue(first_sql.rstrip().endswith("ORDER BY hpolicy DESC"))
        self.assertIn("WHERE hpolicy = ?", second_sql)
        self.assertTrue(second_sql.rstrip().endswith("ORDER BY clm_no ASC"))
        self.assertEqual(second_params, ("H9",))

    def test_timeout_unavailable_lsn_does_not_participate_in_ordering(self):
        transactions = _committed_transactions(
            [
                {"op": "TIMEOUT", "lsn": (1 << 64) - 1},
                {"op": "BEGIN", "tx_id": 1, "lsn": 10},
                {"op": "INSERT", "tx_id": 1, "lsn": 11, "row": {"id": 1}},
                {"op": "COMMIT", "tx_id": 1, "lsn": 12},
            ]
        )
        self.assertEqual(transactions[0].commit_lsn, 12)

    def test_a_dropped_mount_from_any_helper_yields_a_retry(self):
        """ENOTCONN must be tolerated wherever it surfaces, not only from open(2).

        Production regression: after ENOTCONN was made retryable inside
        _open_state_entry_with_retry, the very next update failed with the same
        errno raised from _validate_state_path's os.lstat -- a different call site
        with no retry. The Volume is touched from many helpers, so the read
        boundary classifies the failure instead of each site handling it.
        """

        bridge = FakeBridge()
        connector = self.connector(bridge)
        checkpoint = _stream_offset()

        # Now that state lives in Postgres, the Volume is reached only through
        # staged snapshot pages, so that is where a dropped mount surfaces. The
        # invariant under test is unchanged: ENOTCONN from *any* Volume call must
        # be classified at the read boundary rather than by each call site.
        with (
            mock.patch.object(
                bridge,
                "read_changes",
                side_effect=OSError(
                    errno.ENOTCONN, "Transport endpoint is not connected", "/Volumes/x"
                ),
            ),
            mock.patch.object(informix_module.time, "sleep"),
        ):
            rows, offset = connector.read_table("app.orders", checkpoint, {})

        self.assertEqual(list(rows), [])
        # A dropped mount carries its own counter, not the shared-state one: the
        # two retry at different cadences and so need different caps.
        self.assertEqual(offset["dropped_mount_retry_count"], 1)
        self.assertNotIn("shared_state_retry_count", offset)

    def test_a_returning_mount_resets_the_dropped_mount_failure_guard(self):
        """A flapping mount must not accumulate toward the cap across recoveries.

        The counter guards a *consecutive* run, so any read that reaches the
        Volume has to clear it. Without this a mount that drops briefly once an
        hour would eventually fail a healthy pipeline.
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
            rows, offset = connector.read_table("app.orders", checkpoint, {})
            self.assertEqual(list(rows), [])
            rows, offset = connector.read_table("app.orders", offset, {})
            self.assertEqual(offset["dropped_mount_retry_count"], 2)

        # The mount is back: this read reaches the Volume and must clear the guard.
        rows, recovered = connector.read_table("app.orders", offset, {})
        list(rows)
        self.assertNotIn("dropped_mount_retry_count", recovered)

    def test_an_unrelated_os_error_still_fails_the_read(self):
        """The boundary must not swallow genuine filesystem faults."""

        bridge = FakeBridge()
        connector = self.connector(bridge)
        checkpoint = _stream_offset()

        with (
            mock.patch.object(
                bridge,
                "read_changes",
                side_effect=OSError(errno.EIO, "I/O error"),
            ),
            self.assertRaises(OSError) as caught,
        ):
            connector.read_table("app.orders", checkpoint, {})

        self.assertEqual(caught.exception.errno, errno.EIO)

    def test_snapshot_mode_recovery_rebuilds_matching_schema_history(self):
        bridge = FakeBridge()
        checkpoint = _stream_offset()
        connector = self.connector(bridge)

        rows, recovered = connector.read_table(
            "app.orders", checkpoint, {"snapshot.mode": "recovery"}
        )

        self.assertEqual(list(rows), [])
        self.assertEqual(recovered, checkpoint)
        self.assertEqual(bridge.snapshot_calls, [])
        schema_node = connector._read_immutable_head(
            connector._immutable_namespace(
                Table.parse(_table(), "demo"), "schema-nodes", checkpoint["schema_id"]
            )
        )
        self.assertIsNotNone(schema_node)

    def test_handoff_reads_skip_obsolete_scope_cleanup(self):
        # In production, obsolete-scope cleanup runs real SQL. On a same-pipeline
        # relocation the capturing flow's scope (`{pipelineId}_@_{oldUpdate}`) looks like an
        # obsolete previous update, so an un-guarded cleanup on the cutover-*seed* read
        # (empty checkpoint -> no stage_scope yet to trigger the in-method guard) would
        # delete the snapshot manifest the Restore serve still needs. Guard it directly:
        # cleanup must not run at all while table.migration is set.
        #
        # (An end-to-end deletion test is not possible offline: the fake Postgres routes
        # `DELETE FROM state_records` to a no-op catch-all, so it never models the delete.)
        bridge = FakeBridge()
        capture_src = self.connector(bridge, **{"snapshot.page.size": "1"})
        _, mid = capture_src.read_table("app.orders", {}, {})
        capture_src.read_table("app.orders", mid, {"table.migration": "true"})

        connector = self.connector(bridge, **{"snapshot.page.size": "1"})
        with mock.patch.object(connector, "_cleanup_previous_update_scopes") as cleanup:
            # Cutover seed (empty checkpoint) then the committed seed -- both under handoff.
            _, seed = connector.read_table("app.orders", {}, {"table.migration": "true"})
            connector.read_table("app.orders", seed, {"table.migration": "true"})
        cleanup.assert_not_called()

    def test_an_append_relocation_parks_no_delete_position_and_cuts_over(self):
        # An append flow has no delete flow beside it, so its token alone is complete.
        options = {"table.migration": "true", "append.only.ingestion": "true"}
        bridge = FakeBridge()
        self.connector(bridge).read_table("app.orders", _stream_offset(125), options)

        _, seeded = self.connector(bridge).read_table("app.orders", {}, options)

        self.assertEqual(seeded["commit_lsn"], "125")
        self.assertNotIn("handoff_keyed", seeded)

    def test_context_manager_preserves_primary_error_when_close_fails(self):
        bridge = FakeBridge()
        bridge.release_connection = mock.Mock(side_effect=RuntimeError("close failed"))
        connector = self.connector(bridge)

        with self.assertRaisesRegex(ValueError, "primary") as caught:
            with connector:
                raise ValueError("primary")

        if hasattr(caught.exception, "__notes__"):
            self.assertIn("close failed", " ".join(caught.exception.__notes__))

    def test_unsupported_volume_directory_open_does_not_fail_publication(self):
        connector = self.connector(FakeBridge())
        table = Table.parse(_table(), "demo")
        namespace = connector._immutable_namespace(table, "probe", "directory-open")
        real_open = informix_module.os.open

        def volume_open(path, flags, *args, **kwargs):
            if informix_module.os.path.isdir(path) and flags == informix_module.os.O_RDONLY:
                raise OSError(errno.EACCES, "directory handles unsupported")
            return real_open(path, flags, *args, **kwargs)

        with mock.patch.object(informix_module.os, "open", side_effect=volume_open):
            connector._publish_immutable_head(namespace, {"value": 90})

        self.assertEqual(connector._read_immutable_head(namespace)["value"], 90)

    def test_a_reader_left_at_a_layout_the_table_returned_to_follows_a_later_change(self):
        # A column added and dropped again while a reader held the first schema: its layout
        # is live again, so it holds there. A later add steps it through the recorded
        # history, the add and the drop one at a time, to the newest schema.
        _, _, read, checkpoints = self._wildcard_history(
            [self._add("x"), self._drop("x"), self._add("y")]
        )
        self.assertEqual(checkpoints[0]["schema_fingerprint"], checkpoints[2]["schema_fingerprint"])

        step = read("lagging", checkpoints[0])
        for _ in range(3):
            step = read("lagging", step)

        self.assertEqual(step["schema_fingerprint"], checkpoints[3]["schema_fingerprint"])

    def test_future_immutable_schema_transition_fails_closed(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.orders", {}, {})
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        table = Table.parse(bridge.tables[0], "demo")
        future = _schema_state(
            table,
            999,
            predecessor=checkpoint["schema_id"],
        )
        connector._publish_immutable_head(
            connector._immutable_namespace(table, "schemas", checkpoint["schema_id"]),
            {
                "created_at": informix_module.time.time(),
                "schema": future,
            },
            record_type="schema-transition",
        )

        with self.assertRaisesRegex(InformixError, "outside retained/current range"):
            connector.read_table("app.orders", checkpoint, {})
        self.assertIsNone(
            connector._read_immutable_head(
                connector._immutable_namespace(table, "schema-nodes", str(future["id"]))
            )
        )

    def test_same_layout_new_table_incarnation_creates_new_generation(self):
        bridge = FakeBridge()
        bridge.tables[0]["incarnation"] = "101"
        _, first = self.connector(bridge).read_table("app.orders", {}, {})
        bridge.tables[0]["incarnation"] = "202"
        bridge.now = 200

        _, recreated = self.connector(bridge, registration_scope="incarnation-202").read_table(
            "app.orders", {}, {}
        )

        self.assertNotEqual(first["schema_fingerprint"], recreated["schema_fingerprint"])
        self.assertNotEqual(first["schema_id"], recreated["schema_id"])
        self.assertEqual(recreated["commit_lsn"], "200")

    def test_snapshot_only_applies_table_byte_limit(self):
        bridge = FakeBridge()
        bridge.tables = [_table(cdc=False)]
        connector = self.connector(bridge)

        rows, offset = connector.read_table("app.orders", {}, {"snapshot.max.bytes": "12345"})

        self.assertEqual(len(list(rows)), 2)
        self.assertIsNone(offset)
        self.assertEqual(bridge.snapshot_max_bytes, [12345])

    def test_an_added_column_transitions_an_explicitly_keyed_flow(self):
        # The contrast: an explicit key list is not tied to the column set.
        rows, checkpoint, transitioned = self._read_after_adding_a_column(
            {"primary.keys": "id,value"}, restart=True
        )

        self.assertEqual(rows, [])
        self.assertNotEqual(transitioned["schema_fingerprint"], checkpoint["schema_fingerprint"])

    def test_auto_transport_without_credentials_uses_fuse(self):
        # Offline (no ambient identity, no explicit workspace creds), auto resolves to
        # FUSE without probing for a token -- so existing pipelines are unaffected.
        connector, _ = self._keyless_connector(**{"snapshot.staging.transport": "auto"})
        options = dict(self.APPEND, **{"snapshot.mode": "initial"})

        rows, _ = connector.read_table("app.orders", {}, options)

        self.assertEqual(len(list(rows)), 2)
        self.assertTrue(connector._staging_transport_resolved)
        self.assertIsNone(connector._staging_files_api)

    def test_auto_transport_moves_to_fuse_after_an_unrecoverable_401(self):
        connector, rows = self._rejecting_transport_read("auto")

        # The rejected page and the rest were staged over FUSE.
        self.assertEqual(len(rows), 2)
        self.assertIsNone(connector._staging_files_api)

    def test_auto_transport_uses_fuse_when_the_first_mint_gets_a_401(self):
        connector, rows = self._expired_bootstrap_read("auto")

        self.assertEqual(len(rows), 2)
        self.assertIsNone(connector._staging_files_api)

    def test_resumed_snapshot_applies_table_byte_limit(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)
        options = {"snapshot.page.size": "1", "snapshot.max.bytes": "12345"}
        _, checkpoint = connector.read_table("app.orders", {}, options)
        second_rows, _ = connector.read_table("app.orders", checkpoint, options)

        self.assertEqual(len(list(second_rows)), 1)
        self.assertEqual(bridge.snapshot_max_bytes, [12345])

    def test_a_transient_mount_failure_is_retried_in_process(self):
        """A remount settles in seconds, so the read should ride it out in place.

        Yielding an empty batch is the cheaper answer for a normal read but is
        unavailable during a replay, so the retry removes the dilemma whenever the
        mount comes back at all.
        """

        bridge = FakeBridge()
        connector = self.connector(bridge)
        attempts = {"n": 0}
        real_read_changes = bridge.read_changes

        def flaky(*args, **kwargs):
            attempts["n"] += 1
            if attempts["n"] <= 3:
                raise OSError(errno.ENOTCONN, "Transport endpoint is not connected")
            return real_read_changes(*args, **kwargs)

        with (
            mock.patch.object(bridge, "read_changes", side_effect=flaky),
            mock.patch.object(informix_module.time, "sleep"),
        ):
            rows, offset = connector.read_table("app.orders", _stream_offset(), {})

        list(rows)
        # The read succeeded in place, so no retry bookkeeping is carried forward.
        self.assertNotIn("dropped_mount_retry_count", offset)
        self.assertGreater(attempts["n"], 3)

    def test_a_retried_reads_failed_release_is_raised_not_noted_on_the_mount_error(self):
        # The retry reads again inside the mount failure's handler, and the release at its
        # end took that failure for its own read's: the release error went into a note on
        # it, which the retry's result then discarded.
        bridge = FakeBridge()
        connector = self.connector(bridge)
        attempts = {"n": 0}
        real_read_changes = bridge.read_changes
        dropped = OSError(errno.ENOTCONN, "Transport endpoint is not connected")

        def flaky(*args, **kwargs):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise dropped
            return real_read_changes(*args, **kwargs)

        releases = []

        def release():
            releases.append(True)
            if len(releases) == 1:
                raise InformixError("release refused")

        with (
            mock.patch.object(bridge, "read_changes", side_effect=flaky),
            mock.patch.object(bridge, "release_connection", side_effect=release),
            mock.patch.object(informix_module.time, "sleep"),
            self.assertRaisesRegex(InformixError, "release refused"),
        ):
            rows, _ = connector.read_table("app.orders", _stream_offset(), {})
            list(rows)

        self.assertFalse(getattr(dropped, "__notes__", []))

    def test_in_process_retries_are_bounded_then_yield_for_a_normal_read(self):
        """A mount that never returns must still degrade, not fail the flow."""

        bridge = FakeBridge()
        connector = self.connector(bridge)
        attempts = {"n": 0}

        def always_down(*args, **kwargs):
            attempts["n"] += 1
            raise OSError(errno.ENOTCONN, "Transport endpoint is not connected")

        with (
            mock.patch.object(bridge, "read_changes", side_effect=always_down),
            mock.patch.object(informix_module.time, "sleep"),
        ):
            rows, offset = connector.read_table("app.orders", _stream_offset(), {})

        self.assertEqual(list(rows), [])
        self.assertEqual(offset["dropped_mount_retry_count"], 1)
        self.assertGreater(attempts["n"], 1)

    def test_the_retry_count_still_climbs_across_successive_reads(self):
        """The in-process retry must not disable the fail-loud cap.

        Regression found while building this: a nested attempt that gave up and
        yielded had its offset passed through _reset_retry_counts, stripping the
        counter. Successive reads then reported 1, absent, 1, absent -- so the cap in
        _dropped_mount_retry_offset could never be reached and a permanent outage
        would have gone back to being silent.
        """

        bridge = FakeBridge()
        connector = self.connector(bridge)
        seen = []

        with (
            mock.patch.object(
                bridge,
                "read_changes",
                side_effect=OSError(errno.ENOTCONN, "Transport endpoint is not connected"),
            ),
            mock.patch.object(informix_module.time, "sleep"),
        ):
            offset = _stream_offset()
            for _ in range(4):
                rows, offset = connector.read_table("app.orders", offset, {})
                list(rows)
                seen.append(offset.get("dropped_mount_retry_count"))

        self.assertEqual(seen, [1, 2, 3, 4])

    def test_scope_cleanup_retains_checkpoint_scope_regardless_of_phase(self):
        pipeline_id = "94368468-bc2d-4797-868d-0cb9e19a5610"
        current = f"{pipeline_id}_@_33333333-3333-4333-8333-333333333333"
        retained = f"{pipeline_id}_@_11111111-1111-4111-8111-111111111111"
        connector = self.connector(FakeBridge())
        connector.set_registration_scope(current)
        table = connector._table("app.orders", {})
        connection = object()
        connector._lakebase_connection = lambda: connection

        with mock.patch.object(
            informix_module, "delete_obsolete_scoped_state_records", return_value=1
        ) as cleanup:
            checkpoint = {"phase": "stream", "pipeline_scope": retained}
            connector._cleanup_previous_update_scopes(table, checkpoint)
            connector._cleanup_previous_update_scopes(table, checkpoint)

        cleanup.assert_called_once_with(
            connection,
            connector._lakebase_state_namespace(),
            connector._immutable_namespace(table),
            f"{pipeline_id}_@_",
            current,
            retained,
        )

    def test_immutable_head_never_replaces_winner(self):
        connector = self.connector(FakeBridge())
        table = Table.parse(_table(), "demo")
        namespace = connector._immutable_namespace(table, "probe", "stable")

        first = connector._publish_immutable_head(namespace, {"value": "first"})
        second = connector._publish_immutable_head(namespace, {"value": "second"})

        self.assertEqual(first["value"], "first")
        self.assertEqual(second, first)

    def test_immutable_header_rejects_float_version(self):
        with self.assertRaisesRegex(InformixError, "Unsupported or mismatched"):
            informix_module.InformixLakeflowConnect._validate_immutable_record_header(
                {"format_version": 1.0, "record_type": "trigger"},
                "trigger",
                "test",
            )

