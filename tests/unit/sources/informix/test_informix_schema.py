"""Tests of informix_schema.py.

Schema changes, channel starts, delete floors and immutable records in the connector's
state.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import shutil
import tempfile
import uuid
from decimal import Decimal
from unittest import mock

from informix_test_support import (
    Column,
    FakeBridge,
    InformixError,
    LakeflowContractCase,
    Table,
    _ProjectingBridge,
    _schema_fingerprint,
    _schema_state,
    _stream_offset,
    _table,
    _TableOptionTestCase,
    informix_module,
    informix_modules,
)


class SchemaContractTests(LakeflowContractCase):
    """The contract suite's tests of schema: run against the in-memory bridge."""

    def test_an_upsert_start_is_published_once_a_registration(self):
        # Before the slot and after it, every microbatch published the same start: two
        # Lakebase transactions a batch that changed nothing.
        connector = self.connector(FakeBridge())
        table = connector._table("app.orders", {})
        checkpoint = dict(_stream_offset(90), pipeline_scope=connector._pipeline_scope())
        real = informix_module.publish_minimum_lsn_state_record

        with mock.patch.object(
            informix_module, "publish_minimum_lsn_state_record", side_effect=real
        ) as published:
            for _ in range(3):
                connector._publish_checkpoint_channel_start_before_capacity(
                    "app.orders", checkpoint, {}
                )
                connector._publish_upsert_channel_start(
                    table, 90, checkpoint["schema_id"], checkpoint["schema_fingerprint"],
                    checkpoint["pipeline_scope"],
                )
            connector._publish_upsert_channel_start(
                table, 85, checkpoint["schema_id"], checkpoint["schema_fingerprint"],
                checkpoint["pipeline_scope"],
            )

        self.assertEqual(published.call_count, 2)
        start = connector._read_upsert_channel_start(table, checkpoint["pipeline_scope"])
        self.assertEqual(start[0], 85)

    def test_a_boundary_this_reader_kept_is_checked_as_a_fresh_reader_checks_it(self):
        # The owner kept its boundary for the rest of the scope: a retry on the same reader
        # after the log moved past it published it anyway, where a fresh reader refuses it
        # (310), and one after the table changed took it with the old table's schema id,
        # where a fresh reader refuses the table (316).
        bridge = FakeBridge()
        bridge.now, bridge.minimum = 100, 1
        table = Table.parse(_table(), "demo")
        first = self.connector(bridge)
        scope = first._pipeline_scope()
        self.assertEqual(first._initial_lsn(table, scope=scope), 100)
        bridge.minimum, bridge.now = 150, 200
        for reader in (self.connector(bridge), first):
            with (
                self.subTest(fresh=reader is not first),
                self.assertRaises(informix_module.LogRetentionError),
            ):
                reader._initial_lsn(table, scope=scope)
        bridge.minimum = 1
        raw = _table()
        raw["columns"][1]["length"] = 40  # ALTER between the attempts
        bridge.tables[0] = raw
        altered = Table.parse(raw, "demo")
        for reader in (self.connector(bridge), first):
            with self.subTest(fresh=reader is not first), self.assertRaises(InformixError):
                reader._initial_lsn(altered, scope=scope)

    def test_a_start_moved_at_its_position_is_checked_after_the_pre_capacity_publish(self):
        # The pre-capacity publish can't check a schema stepped at the same position (it has
        # no table); noted, it made the reader's own publish skip the check that refuses a
        # start whose schema is no successor of the one published there (312).
        bridge = FakeBridge()
        other = self.connector(bridge)
        connector = self.connector(bridge)
        table = connector._table("app.orders", {})
        checkpoint = dict(_stream_offset(90), pipeline_scope=connector._pipeline_scope())
        other._publish_upsert_channel_start(
            other._table("app.orders", {}), 90, "2" * 32, _schema_fingerprint(table),
            checkpoint["pipeline_scope"],
        )

        connector._publish_checkpoint_channel_start_before_capacity("app.orders", checkpoint, {})
        with self.assertRaisesRegex(InformixError, "Conflicting Informix upsert start"):
            connector._publish_upsert_channel_start(
                table, 90, checkpoint["schema_id"], checkpoint["schema_fingerprint"],
                checkpoint["pipeline_scope"],
            )

    def test_an_unseeded_delete_flow_waits_on_an_expired_channel_start_without_a_floor(self):
        # The channel start names the expired checkpoint auto_snapshot is replacing. With no
        # floor, the delete flow waits for the new snapshot's boundary, with a retry that
        # does not run out and end a triggered update, and no warning of an aged floor. With
        # the floor of a snapshot since (in the log, unlike the start), it starts there.
        for floored in (False, True):
            with self.subTest(floored=floored):
                bridge = FakeBridge()
                bridge.minimum = 91
                bridge.now = 150
                options = {"snapshot.mode": "auto_snapshot"}
                connector = self.connector(bridge)
                table = connector._table("app.orders", {})
                scope = connector._pipeline_scope()
                connector._publish_upsert_channel_start(
                    table, 90, "1" * 32, _schema_fingerprint(table), scope
                )
                if floored:
                    connector._publish_delete_snapshot_floor(table, "f" * 32, 150, scope)
                    _, seed = connector.read_table_deletes("app.orders", {}, options)
                    self.assertEqual(seed["commit_lsn"], "150")
                    continue
                offset = {}
                with mock.patch.object(
                    connector,
                    "_read_delete_snapshot_floor",
                    wraps=connector._read_delete_snapshot_floor,
                ) as floor:
                    for _ in range(informix_module._SCHEMA_NODE_FALLBACK_RETRIES + 2):
                        _, waited = connector.read_table_deletes("app.orders", offset, options)
                        self.assertNotEqual(waited, offset)
                        offset = waited
                floor.assert_not_called()
                self.assertNotIn("commit_lsn", offset)

    def test_delete_bootstrap_anchors_at_snapshot_floor_across_restart(self):
        # A restart (new update scope, same pipeline) publishes a fresh upsert
        # channel-start at the reader's *resume* position, which is ahead of the
        # snapshot boundary. A delete flow bootstrapping there would skip before-image
        # deletes -- e.g. a mutated-primary-key row's old-key delete -- committed between
        # the snapshot and the resume, orphaning the pre-update rows. The durable
        # per-pipeline snapshot floor must pull the bootstrap back to the snapshot
        # boundary the current destination rows were captured at.
        pid = "11111111-1111-1111-1111-111111111111"
        scope_snapshot = f"{pid}_@_22222222-2222-2222-2222-222222222222"
        scope_restart = f"{pid}_@_33333333-3333-3333-3333-333333333333"

        snapshot_connector = self.connector()
        snapshot_connector.set_registration_scope(scope_snapshot)
        list(snapshot_connector.read_table("app.orders", {}, {})[0])  # snapshot at now=90
        table = snapshot_connector._table("app.orders", {})
        schema_id = snapshot_connector._snapshot_schema_ids[(scope_snapshot, table.identity)]
        fingerprint = _schema_fingerprint(table)

        # A later update of the same pipeline resumes the upsert reader at 120 -- above
        # the 90 snapshot -- and publishes that as the new scope's channel-start.
        restart_connector = self.connector()
        restart_connector.set_registration_scope(scope_restart)
        restart_connector._publish_upsert_channel_start(
            restart_connector._table("app.orders", {}), 120, schema_id, fingerprint, scope_restart
        )

        _, offset = restart_connector.read_table_deletes("app.orders", {}, {})
        # Anchored at the snapshot floor (90), NOT the drifted upsert resume (120): the
        # deletes committed in (90, 120] stay within the delete channel's read range.
        self.assertEqual(offset["commit_lsn"], "90")

    def test_delete_snapshot_floor_only_moves_forward(self):
        # A later resnapshot advances the floor; an older or replayed publish cannot
        # lower it, so a stale writer can never pull a bootstrap below the rows the
        # destination actually holds.
        connector = self.connector()
        table = connector._table("app.orders", {})
        schema_id, scope = "a" * 32, connector._pipeline_scope()
        fingerprint = _schema_fingerprint(table)
        for lsn, expected in ((90, 90), (120, 120), (100, 120)):
            connector._publish_delete_snapshot_floor(table, schema_id, lsn, scope)
            self.assertEqual(
                connector._read_delete_snapshot_floor(table, schema_id, fingerprint)[0],
                expected,
                lsn,
            )

    def test_the_delete_channel_check_reads_append_and_key_options_as_the_read_does(self):
        # Append-only for the whole connection has no delete channel to wait for, with or
        # without a cached table, and a primary.keys naming a column the table does not
        # ingest fails at once with the read path's error, not after waiting.
        appended = self.connector(FakeBridge(), **{"append.only.ingestion": "true"})
        self.assertTrue(appended._upsert_channel_start_exists("app.orders", {}))
        keyed = self.connector(FakeBridge())
        keyed.list_tables()
        with self.assertRaisesRegex(InformixError, "names column.s. not present.*missing"):
            keyed._upsert_channel_start_exists("app.orders", {"primary.keys": "missing"})
        # So does a whole-row key excepting a column the table lacks, or every column.
        with self.assertRaisesRegex(InformixError, "excepts column.s. that .* does not have: nope"):
            keyed._upsert_channel_start_exists("app.orders", {"primary.keys": "* except(nope)"})
        with self.assertRaisesRegex(InformixError, "excepts every column"):
            keyed._upsert_channel_start_exists(
                "app.orders", {"primary.keys": "* except(id, value)"}
            )

    def test_a_keyless_table_keyed_by_an_option_waits_for_its_upsert_channel(self):
        # primary.keys gives a physically keyless table a key, and with it a delete channel:
        # its delete reader must find the upsert reader's channel start in Lakebase before
        # it takes a connection slot, as a catalog-keyed table's does. Without the option
        # the table is append-only and has no delete channel to wait for.
        bridge = FakeBridge()
        bridge.tables = [_table(primary_keys=())]
        connector = self.connector(bridge)
        connector.list_tables()  # registration caches the bare catalog table

        self.assertFalse(
            connector._upsert_channel_start_exists("app.orders", {"primary.keys": "id"})
        )
        self.assertTrue(connector._upsert_channel_start_exists("app.orders", {}))

    def test_stream_offset_rejects_schema_changes_and_legacy_offsets(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)
        legacy = _stream_offset()
        del legacy["schema_fingerprint"]
        with self.assertRaisesRegex(InformixError, "predates schema-safe offsets"):
            connector.read_table("app.orders", legacy, {})

        changed = _stream_offset()
        changed["schema_fingerprint"] = "0" * 64
        with self.assertRaisesRegex(InformixError, "Schema history.*missing"):
            connector.read_table("app.orders", changed, {})

    def test_a_recorded_boundary_the_log_lost_fails_before_a_cdc_session_is_opened(self):
        # The boundary an update recorded was checked against the CDC server before the
        # log's range: one the log had recycled past opened a session to fail with a raw
        # Informix error, not as one outside the kept log (310).
        bridge = FakeBridge()
        bridge.now, bridge.minimum = 100, 1
        table = Table.parse(_table(), "demo")
        first = self.connector(bridge)
        scope = first._pipeline_scope()
        first._initial_lsn(table, scope=scope)
        bridge.minimum, bridge.now = 150, 200
        later = self.connector(bridge)
        with (
            mock.patch.object(bridge, "validate_initial_lsn") as validated,
            self.assertRaisesRegex(informix_module.LogRetentionError, "older than minimum"),
        ):
            later._initial_lsn(table, scope=scope)
        validated.assert_not_called()

    def test_a_schema_step_recorded_long_ago_is_taken_by_a_later_update(self):
        # A step records where it was first seen, which is not where a reader replays from:
        # a reader still on the old layout once that position aged out of the log failed on
        # it (301) at every update, its own checkpoint still in the log.
        bridge = FakeBridge()
        bridge.now, bridge.minimum = 1050, 1
        _, checkpoint = self.connector(bridge, registration_scope="day-one").read_table(
            "app.orders", {}, {}
        )
        bridge.tables[0]["columns"].append({"name": "x", "type_name": "INTEGER", "nullable": True})
        bridge.changes = [{"op": "TIMEOUT", "lsn": 1050}]
        _, stepped = self.connector(bridge, registration_scope="day-one").read_table(
            "app.orders", checkpoint, {}
        )
        self.assertNotEqual(stepped["schema_id"], checkpoint["schema_id"])

        bridge.minimum, bridge.now, bridge.changes = 4000, 6000, []
        later = dict(checkpoint, commit_lsn="5000", begin_lsn="5000", change_lsn="5000")
        _, adopted = self.connector(bridge, registration_scope="day-five").read_table(
            "app.orders", later, {}
        )

        self.assertEqual(adopted["schema_id"], stepped["schema_id"])
        self.assertEqual(adopted["commit_lsn"], "5000")

    def test_two_schema_steps_at_one_position_within_one_update(self):
        # Two columns added between runs of one update while no change commits: the reader
        # steps twice without moving, so both steps publish the update's channel start at
        # the position its first schema holds. The second step's schema descends from that
        # first schema through the intermediate one.
        bridge = FakeBridge()
        _, checkpoint = self.connector(bridge).read_table("app.orders", {}, {})

        def run(now):
            bridge.now = now
            bridge.changes = [{"op": "TIMEOUT", "lsn": now}]
            return self.connector(bridge).read_table("app.orders", checkpoint, {})[1]

        first = checkpoint["schema_id"]
        bridge.tables[0]["columns"].append({"name": "x", "type_name": "INTEGER", "nullable": True})
        checkpoint = run(120)
        bridge.tables[0]["columns"].append({"name": "y", "type_name": "INTEGER", "nullable": True})
        checkpoint = run(140)
        checkpoint = run(160)
        live = informix_module._schema_fingerprint(Table.parse(bridge.tables[0], "demo"))
        self.assertEqual(checkpoint["schema_fingerprint"], live)

        # Only a recorded descendant of the channel start's schema may replace it there.
        connector = self.connector(bridge)
        table = connector._table("app.orders", {})
        newest = checkpoint["schema_id"]
        self.assertTrue(connector._schema_descends_from(table, newest, live, first))
        self.assertFalse(connector._schema_descends_from(table, newest, "0" * 32, first))
        self.assertFalse(connector._schema_descends_from(table, first, "0" * 32, newest))
        scope = connector._pipeline_scope()
        start, held, _ = connector._read_upsert_channel_start(table, scope)
        self.assertEqual(held, first)
        with self.assertRaisesRegex(InformixError, "Conflicting Informix upsert start"):
            connector._publish_upsert_channel_start(table, start, "f" * 32, live, scope)

    def test_a_refusal_two_recorded_steps_on_is_recorded_where_the_delete_reader_waits(self):
        # The upsert reader of an older layout takes the recorded steps on toward the live
        # one and refused the last: its refusal was recorded at its checkpoint's node and the
        # first step's only. Its delete reader takes every recorded step, waits at the last
        # for the next, and found no refusal there: it failed at its deadline (307), not with
        # the upsert reader's error (303).
        bridge = FakeBridge()
        _, behind = self.connector(bridge).read_table("app.orders", {}, {})

        def run(now, checkpoint):
            bridge.now = now
            bridge.changes = [{"op": "TIMEOUT", "lsn": now}]
            return self.connector(bridge).read_table("app.orders", checkpoint, {})[1]

        bridge.tables[0]["columns"].append({"name": "x", "type_name": "INTEGER", "nullable": True})
        ahead = run(120, behind)
        bridge.tables[0]["columns"].append({"name": "y", "type_name": "INTEGER", "nullable": True})
        ahead = run(140, ahead)
        steps = [behind["schema_id"], ahead["schema_id"]]
        bridge.tables[0]["columns"][1]["type_name"] = "INTEGER"  # value: no longer text
        bridge.now = 160
        bridge.changes = [{"op": "TIMEOUT", "lsn": 160}]
        lagging = self.connector(bridge)
        with self.assertRaises(InformixError):
            rows, _ = lagging.read_table("app.orders", behind, {})
            list(rows)
        table = lagging._table("app.orders", {})
        for waited_at in steps:
            self.assertIsNotNone(lagging._schema_rejection(table, waited_at), waited_at)

    def test_a_looping_recorded_history_fails_closed(self):
        # Nodes from before transition ids hashed their predecessor can loop (a column added
        # and dropped again reused the first node). No node of the loop is left without a
        # recorded successor, so a reader would step around it forever: the walk fails even
        # where the live layout is one the loop could step to.
        connector = self.connector(FakeBridge())
        first = Table.parse(_table(), "demo")
        grown_raw = _table()
        grown_raw["columns"].append({"name": "x", "type_name": "INTEGER", "nullable": True})
        grown = Table.parse(grown_raw, "demo")
        first_id, grown_id = "a" * 32, "b" * 32
        self._recorded_successor(connector, grown_id, first, first_id, grown_id)
        self._recorded_successor(connector, first_id, grown, grown_id, first_id)
        live_raw = _table()
        live_raw["columns"] += [
            {"name": "x", "type_name": "INTEGER", "nullable": True},
            {"name": "y", "type_name": "INTEGER", "nullable": True},
        ]
        live = Table.parse(live_raw, "demo")

        with self.assertRaisesRegex(InformixError, "returns to node .* full refresh"):
            connector._ensure_recorded_path_to_live(live, grown, grown_id, {})

    def test_a_corrupt_recorded_step_on_the_way_to_the_live_layout_fails(self):
        # A step record that names another predecessor is not this node's successor and
        # not an absent one either: it fails as the step itself would, not as a gap.
        connector = self.connector(FakeBridge())
        first = Table.parse(_table(), "demo")
        grown_raw = _table()
        grown_raw["columns"].append({"name": "x", "type_name": "INTEGER", "nullable": True})
        grown = Table.parse(grown_raw, "demo")
        self._recorded_successor(connector, "a" * 32, grown, "b" * 32, "c" * 32)

        with self.assertRaisesRegex(InformixError, "Invalid immutable schema identity"):
            connector._ensure_recorded_path_to_live(grown, first, "a" * 32, {})

    def test_restart_rejects_non_additive_schema_change(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.orders", {}, {})
        bridge.tables[0]["columns"][1]["type_name"] = "INTEGER"

        with self.assertRaisesRegex(
            InformixError, "changed column value other than by widening.*full refresh"
        ):
            self.connector(bridge).read_table("app.orders", checkpoint, {})

    def test_options_a_schema_change_leaves_behind_fail_as_that_change(self):
        # An INTEGER widened to a FLOAT, which no ABS reads: the refresh failed with the
        # transform's own error, about an option nobody had changed.
        bridge = FakeBridge()
        bridge.tables[0]["columns"].append({"name": "qty", "type_name": "INTEGER"})
        connector = self.connector(bridge)
        table = connector._table("app.orders", {"transform_columns": '{"qty": "ABS(qty)"}'})
        bridge.tables[0]["columns"][-1]["type_name"] = "FLOAT"
        with self.assertRaisesRegex(
            InformixError, "table 'app.orders' changed so that its table options no longer apply"
        ):
            connector._refresh_table_schema(table, None)

    def test_primary_keys_override_survives_schema_refresh(self):
        # A refresh re-reads the catalog (which reports no key); the override and
        # its fingerprint must persist rather than reverting to keyless.
        connector, _ = self._keyless_connector()
        table = connector._table("app.orders", {"primary.keys": "id"})
        self.assertEqual(table.primary_keys, ("id",))
        self.assertTrue(table.key_override)

        refreshed = connector._refresh_table_schema(table, None)

        self.assertEqual(refreshed.primary_keys, ("id",))
        self.assertTrue(refreshed.key_override)

    def test_a_schema_refresh_re_expands_a_wildcard_key(self):
        # An explicit list survives a refresh unchanged (see the test above); a wildcard
        # is every column, so it must pick up the added one.
        connector, bridge = self._keyless_connector()
        table = connector._table("app.orders", dict(self.WILDCARD))
        self.assertEqual(table.primary_keys, ("id", "value"))
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )

        refreshed = connector._refresh_table_schema(table, None)

        self.assertEqual(refreshed.primary_keys, ("id", "value", "added"))
        self.assertTrue(refreshed.key_override and refreshed.key_wildcard)

    def test_a_schema_refresh_re_expands_a_wildcard_except_key(self):
        connector, bridge = self._keyless_connector()
        table = connector._table("app.orders", dict(self.EXCEPT))
        self.assertEqual(table.primary_keys, ("id",))
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )

        refreshed = connector._refresh_table_schema(table, None)

        self.assertEqual(refreshed.primary_keys, ("id", "added"))
        self.assertEqual(refreshed.key_wildcard_except, ("value",))

    def test_a_schema_refresh_fails_when_an_excepted_column_is_dropped(self):
        connector, bridge = self._keyless_connector()
        bridge.tables[0]["columns"].append(
            {"name": "extra", "type_name": "INTEGER", "nullable": True}
        )
        table = connector._table("app.orders", {"primary.keys": "* except(extra)"})
        bridge.tables[0]["columns"].pop()

        with self.assertRaisesRegex(InformixError, "does not have: extra"):
            connector._refresh_table_schema(table, None)

    def test_a_delete_replay_under_available_now_bypasses_the_trigger_boundary(self):
        """Regression surfaced by stop/restart cycling on tw070.

        A delete-flow replay after a driver restart must NOT consult the shared trigger
        boundary. That boundary is published per update scope by the upsert (owner)
        reader; a replay planned in a fresh scope finds none for the replayed generation,
        and setting one would bound the replay by this update's boundary instead of the
        end Spark logged. The replay is bounded by its own committed end LSN, so it must
        complete without the live handshake. Patch the boundary to fail and assert the
        replay never calls it.
        """

        connector = self.connector(FakeBridge())
        connector.prepare_for_trigger_available_now()
        checkpoint = _stream_offset()
        # Replaying [checkpoint, checkpoint): the committed end equals the start, so the
        # bounded range is empty. The replay must still succeed and read no rows.
        options = {informix_module._REPLAY_STOP_LSN_OPTION: checkpoint["commit_lsn"]}
        with mock.patch.object(
            connector,
            "_shared_trigger_boundary",
            side_effect=AssertionError("a replay never consults the trigger boundary"),
        ) as boundary:
            rows, _ = connector.read_table_deletes("app.orders", checkpoint, options)
            self.assertEqual(list(rows), [])
        boundary.assert_not_called()

    def test_upsert_channel_start_converges_on_later_lower_restart_lsn(self):
        scope = "94368468-bc2d-4797-868d-0cb9e19a5610_@_22222222-2222-4222-8222-222222222222"
        table = Table.parse(_table(), "demo")
        connector = self.connector(FakeBridge())
        connector.set_registration_scope(scope)
        schema_id = "1" * 32
        fingerprint = _schema_fingerprint(table)

        connector._publish_upsert_channel_start(table, 120, schema_id, fingerprint, scope)
        connector._publish_upsert_channel_start(table, 90, schema_id, fingerprint, scope)
        connector._publish_upsert_channel_start(table, 150, schema_id, fingerprint, scope)

        self.assertEqual(
            connector._read_upsert_channel_start(table, scope),
            (90, schema_id, fingerprint),
        )

    def test_positional_checkpoint_publishes_channel_start_before_source_read(self):
        connector = self.connector(FakeBridge())
        checkpoint = _stream_offset(123)

        with (
            mock.patch.object(
                connector,
                "_read_table_attempt",
                side_effect=AssertionError("source read reached"),
            ),
            self.assertRaisesRegex(AssertionError, "source read reached"),
        ):
            connector.read_table("app.orders", checkpoint, {})

        self.assertTrue(connector._upsert_channel_start_exists("app.orders", {}))
        table = Table.parse(_table(), "demo")
        self.assertEqual(
            connector._read_upsert_channel_start(table, connector._pipeline_scope()),
            (123, checkpoint["schema_id"], checkpoint["schema_fingerprint"]),
        )

    def test_upsert_channel_start_still_rejects_schema_conflict(self):
        scope = "94368468-bc2d-4797-868d-0cb9e19a5610_@_33333333-3333-4333-8333-333333333333"
        table = Table.parse(_table(), "demo")
        connector = self.connector(FakeBridge())
        connector.set_registration_scope(scope)
        fingerprint = _schema_fingerprint(table)
        connector._publish_upsert_channel_start(table, 120, "1" * 32, fingerprint, scope)

        with self.assertRaisesRegex(InformixError, "Conflicting Informix upsert"):
            connector._publish_upsert_channel_start(table, 120, "2" * 32, fingerprint, scope)

    def test_a_stale_current_scope_channel_start_is_not_used_after_log_reset(self):
        # Even a current-update rendezvous can become stale if Informix
        # reinitializes its logical log after publication.  It must be rejected,
        # and the reader must not fall back to an inferred position.
        delete_connector, _ = self._stale_schema_node_delete_reader()

        _, offset = delete_connector.read_table_deletes("app.orders", {}, {})

        self.assertIsNone(offset.get("phase"))

    def test_delete_bootstrap_never_falls_back_from_a_stale_channel_start(self):
        # A stale boundary is not made safe by waiting.  Keep yielding until a
        # new snapshot generation publishes a usable current-update start.
        delete_connector, _ = self._stale_schema_node_delete_reader()

        _, offset = self._bootstrap_delete_reader(delete_connector)

        self.assertIsNone(offset.get("phase"))

    def test_trigger_cache_stays_frozen_for_checkpointed_generation(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.orders", {}, {})
        table = Table.parse(_table(), "demo")
        first = connector._shared_trigger_boundary(table, checkpoint)

        bridge.now = first[0] + 10
        next_checkpoint = {
            **checkpoint,
            "commit_lsn": str(first[0]),
            "change_lsn": str(first[0]),
            "begin_lsn": str(first[0]),
            "trigger_generation": first[1],
            "trigger_high_water": str(first[0]),
        }
        second = connector._shared_trigger_boundary(table, next_checkpoint)

        self.assertEqual(second, first)

    def test_a_reader_past_the_trigger_boundary_is_bounded_by_its_own_position(self):
        # The delete reader set the boundary at 100 before the upsert reader took its
        # snapshot at 101: the upsert reader has nothing to read up to the boundary, and
        # reads on from 101 in the next update. From the cache and from the record alike.
        connector = self.connector(FakeBridge())
        _, checkpoint = connector.read_table("app.orders", {}, {})
        table = Table.parse(_table(), "demo")
        first = self.connector(FakeBridge())
        first._bridge.now = 100
        _, generation = first._shared_trigger_boundary(table, checkpoint)
        checkpoint = {
            **checkpoint,
            "begin_lsn": "101",
            "change_lsn": "101",
            "commit_lsn": "101",
        }

        for _ in ("record", "cache"):
            self.assertEqual(
                connector._shared_trigger_boundary(table, checkpoint),
                (101, generation),
            )

    def test_trigger_boundary_survives_schema_transition_within_update(self):
        bridge = FakeBridge()
        bridge.now = 105
        owner = self.connector(bridge)
        _, checkpoint = owner.read_table("app.orders", {}, {})
        table = Table.parse(_table(), "demo")
        boundary = owner._shared_trigger_boundary(table, checkpoint)

        transitioned = {**checkpoint, "schema_id": "f" * 32}
        delete_reader = self.connector(FakeBridge())
        recovered = delete_reader._shared_trigger_boundary(table, transitioned)

        self.assertEqual(recovered, boundary)

    def test_malformed_initialization_winner_fails_before_use(self):
        connector = self.connector(FakeBridge())
        table = Table.parse(_table(), "demo")
        scope = connector._pipeline_scope()
        connector._publish_immutable_head(
            connector._immutable_namespace(table, "initialization", scope),
            {
                "created_at": 1.0,
                "initial_lsn": "90",
                "schema": {**_schema_state(table, 90), "id": "invalid"},
                "scope": scope,
                "table": table.native_identity,
            },
            record_type="initialization",
        )

        with self.assertRaisesRegex(InformixError, "initialization schema"):
            connector._shared_table_lsn(table, owner=True)

    def test_initialization_rejects_conflicting_schema_node_election_winner(self):
        connector = self.connector(FakeBridge())
        table = Table.parse(_table(), "demo")
        publish = connector._publish_immutable_head

        def conflicting_winner(namespace, record, *, record_type="generic"):
            winner = publish(namespace, record, record_type=record_type)
            if record_type == "schema-node":
                return {
                    **winner,
                    "schema": {**winner["schema"], "id": "f" * 32},
                }
            return winner

        with mock.patch.object(
            connector,
            "_publish_immutable_head",
            side_effect=conflicting_winner,
        ):
            with self.assertRaisesRegex(InformixError, "Conflicting immutable schema-node"):
                connector._shared_table_lsn(table, owner=True)

    def test_initialization_schema_node_is_pipeline_scope_independent(self):
        connector = self.connector(FakeBridge())
        table = Table.parse(_table(), "demo")
        _, schema_id = connector._shared_table_lsn(table, owner=True)
        node = connector._read_immutable_head(
            connector._immutable_namespace(table, "schema-nodes", schema_id)
        )
        self.assertNotIn("scope", node)

    def test_malformed_snapshot_lsn_raises_connector_error(self):
        connector = self.connector(FakeBridge())
        table = Table.parse(_table(), "demo")
        scope = connector._pipeline_scope()
        schema_id = "1" * 32
        connector._publish_immutable_head(
            connector._immutable_namespace(table, "snapshots", scope, schema_id),
            {
                "created_at": 1.0,
                "initial_lsn": "not-an-lsn",
                "scope": scope,
                "schema_id": schema_id,
                "snapshot_lsn": "90",
            },
            record_type="snapshot",
        )

        with self.assertRaisesRegex(InformixError, "Invalid initial_lsn"):
            connector._publish_snapshot_boundary(table, schema_id, 90, 90, scope)

    def test_a_snapshot_that_lost_the_boundary_leaves_the_floor_at_the_winners(self):
        # Two attempts at one snapshot in an update: the second, later, lost the election,
        # yet published its own boundary as the delete floor, the highest winning, before
        # its manifest failed (229). The destination held the first's rows, and a delete
        # reader started from the floor passed the deletes between.
        connector = self.connector(FakeBridge())
        table = Table.parse(_table(), "demo")
        scope = connector._pipeline_scope()
        schema_id = "1" * 32
        connector._publish_snapshot_boundary(table, schema_id, 90, 100, scope)
        connector._publish_snapshot_boundary(table, schema_id, 90, 150, scope)

        self.assertEqual(connector._floor_record(table)["start_lsn"], "100")
        self.assertEqual(connector._read_upsert_channel_start(table, scope)[0], 100)

    def test_a_recorded_refusal_names_its_scope_for_the_cleanup_that_finds_it(self):
        # The update's cleanup and the stale-pipeline sweep find a record by the scope in
        # it; a refusal had it in its key alone, and was kept forever.
        connector = self.connector(FakeBridge())
        table = connector._table("app.orders", {})
        connector._publish_schema_rejection(table, "1" * 32, InformixError("refused"))

        record = connector._read_immutable_head(
            connector._schema_rejection_namespace(table, "1" * 32)
        )

        self.assertEqual(record["scope"], connector._pipeline_scope())
        self.assertEqual(connector._schema_rejection(table, "1" * 32), "refused")

    def test_a_delete_reader_takes_a_whole_full_refreshs_start_itself(self):
        # A full refresh has no snapshot floor to start at, so the delete reader waited for
        # its upsert reader, and ended with nothing after five empty batches when that flow
        # was queued, or was taking a blocking snapshot: the deletes committed while the
        # refresh ran waited for the next update. In a refresh of the whole pipeline it takes
        # the update's start itself, and the upsert reader's snapshot starts there. A refresh
        # of some tables leaves the others' checkpoints, and a table read from an extract
        # starts at the operator's boundary: those wait. An update the pipelines API can't
        # describe starts at the floor.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        reader(2, "full_refresh").read_table("app.orders", {}, {})
        bridge.now = 120
        deletes = reader(3, "full_refresh")
        extract = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, extract, True)
        _, waiting = reader(3, "full_refresh").read_table_deletes(
            "app.orders", {}, {"snapshot.source": extract}
        )
        self.assertNotIn("commit_lsn", waiting)

        with self.assertLogs(informix_modules.LOGGER, level="INFO") as logs:
            _, seeded = deletes.read_table_deletes("app.orders", {}, {})

        scope = f"{uuid.UUID(int=21)}_@_{uuid.UUID(int=3)}"
        self.assertEqual((seeded["commit_lsn"], seeded["floor_seed"]), ("120", scope))
        self.assertIn("took itself", "\n".join(logs.output))
        bridge.now = 130
        upsert = reader(3, "full_refresh")
        upsert.read_table("app.orders", {}, {})
        self.assertEqual(upsert._initial_lsn(Table.parse(_table(), "demo")), 120)
        # The snapshot published its floor, then its start: the mark goes.
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 131},
            {"op": "DELETE", "tx_id": 7, "lsn": 132, "row": {"id": 1, "value": "a"}},
            {"op": "COMMIT", "tx_id": 7, "lsn": 133},
        ]
        rows, end = deletes.read_table_deletes("app.orders", seeded, {})
        self.assertEqual([row["id"] for row in rows], [1])
        self.assertNotIn("floor_seed", end)
        _, waiting = reader(5, "selective_refresh").read_table_deletes("app.orders", {}, {})
        self.assertNotIn("commit_lsn", waiting)
        _, floor = reader(6, None).read_table_deletes("app.orders", {}, {})
        self.assertEqual(floor["commit_lsn"], "130")

    def test_an_own_start_survives_a_retry_of_its_full_refresh(self):
        # The refresh failed before its snapshot published a floor, and its automatic retry
        # (read as "continue") went on: the floor, still the one before the refresh, read as
        # having replaced the seed (291), which dropped the delete position, and with that
        # floor unusable the reader waited again and ended with nothing. The position
        # stands, marked, until a snapshot publishes a floor.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        reader(2, "full_refresh").read_table("app.orders", {}, {})
        bridge.now = 120
        _, seeded = reader(3, "full_refresh").read_table_deletes("app.orders", {}, {})
        self.assertEqual(seeded["seed_floor"], f"{uuid.UUID(int=21)}_@_{uuid.UUID(int=2)}")
        retry = reader(4, "continue")

        with self.assertNoLogs(informix_modules.LOGGER, level="WARNING"):
            _, waiting = retry.read_table_deletes("app.orders", seeded, {})

        self.assertEqual(
            (waiting["commit_lsn"], waiting["floor_seed"]), ("120", seeded["floor_seed"])
        )

    def test_an_own_start_beside_its_refreshs_own_floor_reads_on(self):
        # The upsert reader published its floor, then its start, between the delete reader's
        # look for that start and its read of the floor: the seed was taken beside the
        # refresh's own floor, which then read as unchanged, and the published start sent the
        # position back to the floor (477), as if the upsert reader had gone on from a
        # checkpoint. That floor is the refresh's snapshot: the position reads on.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        bridge.now = 120
        deletes = reader(3, "full_refresh")
        _, seeded = deletes.read_table_deletes("app.orders", {}, {})
        reader(3, "full_refresh").read_table("app.orders", {}, {})
        raced = dict(seeded, seed_floor=seeded["floor_seed"])

        with self.assertNoLogs(informix_modules.LOGGER, level="WARNING"):
            _, on = deletes.read_table_deletes("app.orders", raced, {})

        self.assertEqual(on["commit_lsn"], "120")
        self.assertNotIn("floor_seed", on)

    def test_an_own_start_sent_back_after_an_update_in_between_starts_at_its_start(self):
        # The refresh failed before its upsert flow ran. In the next, triggered, update the
        # delete flow read before its upsert flow went on from a checkpoint at 90 and
        # published that start; the update after it cleaned that start up and published its
        # own, at 150. Starting again (477) then went to 150, or read on from 120: the
        # deletes from 90 were skipped. The own start's record keeps the lowest start since.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        bridge.now = 120
        _, seeded = reader(3, "full_refresh").read_table_deletes("app.orders", {}, {})
        _, waiting = reader(4).read_table_deletes("app.orders", seeded, {})
        self.assertEqual(waiting["floor_seed"], seeded["floor_seed"])
        table = Table.parse(_table(), "demo")
        later = reader(4)
        later._publish_upsert_channel_start(
            table, 90, seeded["schema_id"], _schema_fingerprint(table), later._pipeline_scope()
        )
        self._drop_upsert_start(later, table, 4)
        last = reader(5)
        last._publish_upsert_channel_start(
            table, 150, seeded["schema_id"], _schema_fingerprint(table), last._pipeline_scope()
        )

        with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
            _, again = reader(5).read_table_deletes("app.orders", waiting, {})

        self.assertIn("went on from a checkpoint", "\n".join(logs.output))
        self.assertEqual(again["commit_lsn"], "90")
        self.assertNotIn("floor_seed", again)

    def test_an_own_start_sent_back_below_the_retained_log_fails(self):
        # Sent back (477) to an upsert start the log no longer holds, the delete reader gave
        # its position back unchanged: a triggered update ended the flow at once, every time,
        # and a continuous one stalled, with nothing but a warning, while no snapshot came to
        # replace it outside auto_snapshot.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        bridge.now = 120
        _, seeded = reader(3, "full_refresh").read_table_deletes("app.orders", {}, {})
        _, waiting = reader(4).read_table_deletes("app.orders", seeded, {})
        table = Table.parse(_table(), "demo")
        later = reader(4)
        later._publish_upsert_channel_start(
            table, 90, seeded["schema_id"], _schema_fingerprint(table), later._pipeline_scope()
        )
        bridge.minimum = 100

        with self.assertRaises(informix_module.LogRetentionError):
            reader(4).read_table_deletes("app.orders", waiting, {})

    def test_an_upsert_start_published_as_the_own_start_is_taken_is_kept(self):
        # The upsert reader published its start after the delete reader looked for one and
        # before it took the update's start: neither the reader's note (no own start yet)
        # nor a later update (its cleanup removed that start) knew of it. The delete reader
        # looks again once it has announced its own start, and notes it.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        bridge.now = 120
        table = Table.parse(_table(), "demo")
        refresh = reader(3, "full_refresh")
        _, seeded = refresh.read_table_deletes("app.orders", {}, {})
        # As if the seed had not yet announced itself when the upsert reader published: the
        # announcement then replaces the start the reader wrote.
        own = refresh._immutable_namespace(
            table, "own-start", refresh._pipeline_id(seeded["floor_seed"])
        )
        self._lakebase.database.records.pop((refresh._lakebase_state_namespace(), own))
        refresh._publish_upsert_channel_start(
            table, 90, seeded["schema_id"], _schema_fingerprint(table), seeded["floor_seed"]
        )

        refresh._full_refresh_delete_seed(table, {}, "incremental")

        self._drop_upsert_start(refresh, table, 3)
        start = reader(4)._own_start_upsert_start(table, seeded["floor_seed"])
        self.assertEqual(start[0], 90)

    def test_an_own_start_restart_that_waits_keeps_its_position(self):
        # The upsert reader's start is below the retained log (202). It waited on an offset
        # of advisory fields, which lost the own start: the next batch bootstrapped as a
        # reader with no checkpoint, at a start published later and above the refresh's.
        # Then it gave its position back unchanged, which ended a triggered update's flow
        # at once, every update, while no snapshot came outside auto_snapshot: it fails,
        # its position kept, as its upsert reader would (283).
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        table, seeded = self._own_start_sent_back(bridge, reader, 30)
        bridge.minimum = 50

        with (
            self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs,
            self.assertRaises(informix_module.LogRetentionError),
        ):
            reader(4).read_table_deletes("app.orders", seeded, {})

        self.assertIn("waiting for a resnapshot", "\n".join(logs.output))

    def test_an_upsert_start_published_before_capacity_lowers_the_own_start(self):
        # A partitioned reader serving a staged snapshot publishes its start only before
        # it takes a slot: the own-start record never had it, and once a later update's
        # cleanup removed the start the delete reader sent back found none below it.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        bridge.now = 120
        _, seeded = reader(3, "full_refresh").read_table_deletes("app.orders", {}, {})
        table = Table.parse(_table(), "demo")
        upsert = reader(4)
        upsert._publish_checkpoint_channel_start_before_capacity(
            "app.orders", dict(_stream_offset(90), pipeline_scope=upsert._pipeline_scope()), {}
        )
        self._drop_upsert_start(upsert, table, 4)

        start = reader(5)._own_start_upsert_start(table, seeded["floor_seed"])

        self.assertEqual(start[0], 90)

    def test_an_auto_snapshot_own_start_restart_waits_marked_and_reads_on_above(self):
        # Under auto_snapshot the upsert reader's expired start sends it to the resnapshot's
        # boundary: until that was published it waited on an offset of advisory fields, which
        # lost the own start, and once published, above the position, it jumped there, past
        # deletes the kept destination needed. It waits marked, and then reads on.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        table, seeded = self._own_start_sent_back(bridge, reader, 30)
        bridge.minimum = 50
        options = {"snapshot.mode": "auto_snapshot"}

        _, waiting = reader(4).read_table_deletes("app.orders", seeded, options)

        # Marked, and changed by a retry count, so a triggered update goes on waiting.
        self.assertEqual(waiting.pop("trigger_boundary_retry_count"), 1)
        self.assertEqual(waiting, seeded)
        # The resnapshot has published its boundary, and not yet its floor.
        bridge.now = 150
        upsert = reader(4)
        expired = dict(
            _stream_offset(30),
            schema_id=seeded["schema_id"],
            schema_fingerprint=seeded["schema_fingerprint"],
            pipeline_scope=f"{uuid.UUID(int=21)}_@_{uuid.UUID(int=2)}",
        )
        with mock.patch.object(upsert, "_publish_delete_snapshot_floor"):
            upsert.read_table("app.orders", expired, dict(options))
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 124},
            {"op": "DELETE", "tx_id": 7, "lsn": 125, "row": {"id": 1, "value": "a"}},
            {"op": "COMMIT", "tx_id": 7, "lsn": 126},
        ]
        with self.assertNoLogs(informix_modules.LOGGER, level="WARNING"):
            rows, on = reader(4).read_table_deletes("app.orders", waiting, options)
        self.assertEqual([(row["id"], row["_informix_op"]) for row in rows], [(1, "d")])
        self.assertNotIn("floor_seed", on)

    def test_an_auto_snapshot_own_start_no_resnapshot_can_replace_fails(self):
        # A stale own start below the retained log, and this update's upsert reader reading
        # on from a retained start of its own: no resnapshot comes in this update to replace
        # the own start, and the delete reader waited for one, for good in a continuous
        # update (427 bounded a triggered one). It fails as outside auto_snapshot (283).
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        table, seeded = self._own_start_sent_back(bridge, reader, 30)
        bridge.minimum = 50
        options = {"snapshot.mode": "auto_snapshot"}
        later = reader(5)
        later._publish_upsert_channel_start(
            table, 120, seeded["schema_id"], _schema_fingerprint(table), later._pipeline_scope()
        )

        with self.assertRaisesRegex(informix_module.LogRetentionError, "resnapshot required"):
            reader(5).read_table_deletes("app.orders", seeded, options)
        # With no start of its own published yet, the upsert reader may still resnapshot.
        _, waiting = reader(6).read_table_deletes("app.orders", seeded, options)
        self.assertEqual(waiting.pop("trigger_boundary_retry_count"), 1)
        self.assertEqual(waiting, seeded)

    def test_an_own_start_read_across_its_refreshs_snapshot_is_not_sent_back(self):
        # The floor read just before the refresh's snapshot published its floor and start,
        # and the start just after: the own start was sent back (477), and the reader went
        # back from the deletes it had read to the snapshot's start (an incremental one's is
        # the refresh's).
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        options = {"snapshot.mode": "incremental"}
        reader(2, "full_refresh").read_table("app.orders", {}, dict(options))
        bridge.now = 120
        deletes = reader(3, "full_refresh")
        _, seeded = deletes.read_table_deletes("app.orders", {}, options)
        stale = self._floor(deletes)
        bridge.now = 140
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 124},
            {"op": "DELETE", "tx_id": 7, "lsn": 125, "row": {"id": 1, "value": "a"}},
            {"op": "COMMIT", "tx_id": 7, "lsn": 126},
        ]
        _, ahead = deletes.read_table_deletes("app.orders", seeded, options)
        self.assertEqual((ahead["commit_lsn"], ahead["floor_seed"]), ("126", seeded["floor_seed"]))
        reader(3, "full_refresh").read_table("app.orders", {}, dict(options))
        table = Table.parse(_table(), "demo")
        start = deletes._read_upsert_channel_start(table, seeded["floor_seed"])
        self.assertEqual(start[0], 120)

        with self._first_floor_read_stale(deletes, stale), self.assertNoLogs(
            informix_modules.LOGGER, level="WARNING"
        ):
            _, on = deletes.read_table_deletes("app.orders", ahead, options)

        self.assertEqual(on["commit_lsn"], "126")
        self.assertNotIn("floor_seed", on)

    def test_a_floor_seed_read_across_a_new_snapshot_starts_again_at_its_floor(self):
        # The floor read before a snapshot from no checkpoint published its floor and start,
        # the start after: the old floor read as confirmed, and the position, the old
        # snapshot's, read on into the new one's target.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        reader(2, "full_refresh").read_table("app.orders", {}, {})
        later = reader(4)
        _, seeded = later.read_table_deletes("app.orders", {}, {})
        stale = self._floor(later)
        bridge.now = 70
        later.read_table("app.orders", {}, {})

        with self._first_floor_read_stale(later, stale), self.assertLogs(
            informix_modules.LOGGER, level="WARNING"
        ) as logs:
            _, again = later.read_table_deletes("app.orders", seeded, {})

        self.assertIn("has since replaced", "\n".join(logs.output))
        self.assertEqual(again["commit_lsn"], "70")

    def test_a_resnapshot_floor_names_the_last_snapshot_it_replaced(self):
        # Through resnapshots in a row, each of them, and not past a snapshot that emptied
        # the target: with the last one alone, a position marked with the first resnapshot
        # read as one a full refresh had sent past (291) at the second.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        table = Table.parse(_table(), "demo")
        bridge.minimum = 200  # no floor in the log is kept
        scope = lambda update: f"{uuid.UUID(int=21)}_@_{uuid.UUID(int=update)}"  # noqa: E731
        for update, resnapshot, kept in (
            (2, False, ()),
            (4, True, (scope(2),)),
            (5, True, (scope(4), scope(2))),
            (6, False, ()),
            (7, True, (scope(6),)),
        ):
            with self.subTest(update=update):
                publisher = reader(update)
                publisher._publish_delete_snapshot_floor(
                    table, "1" * 32, 100 + update, scope(update), resnapshot=resnapshot
                )
                record = self._floor(publisher)
                self.assertEqual(publisher._floor_scopes(record), (scope(update), *kept))
                self.assertEqual(record.get("resnapshot", False), resnapshot)

    def test_an_own_start_record_is_checked_as_a_published_start_is(self):
        # A start read from the record reached the bootstrap unchecked, schema and table.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        bridge.now = 120
        deletes = reader(3, "full_refresh")
        _, seeded = deletes.read_table_deletes("app.orders", {}, {})
        table = Table.parse(_table(), "demo")
        deletes._publish_own_start(
            deletes._immutable_namespace(
                table, "own-start", deletes._pipeline_id(seeded["floor_seed"])
            ),
            table.native_identity,
            {"start_lsn": "90", "schema_id": "x", "fingerprint": "y"},
        )

        with self.assertRaisesRegex(InformixError, "Invalid Informix upsert start boundary"):
            deletes._own_start_upsert_start(table, seeded["floor_seed"])
        deletes.set_registration_scope(f"{uuid.UUID(int=21)}_@_{uuid.UUID(int=9)}")
        self.assertEqual(deletes._noted_upsert_starts, {})

    def test_an_own_start_with_no_floor_starts_again_where_its_upsert_reader_went_on(self):
        # With no floor at all (a pipeline's first refresh, a table a migration brought) the
        # mark was kept for good, the published start never looked at: a kept checkpoint's
        # deletes below the refresh's start were skipped for good.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        bridge.now = 120
        deletes = reader(3, "full_refresh")
        _, seeded = deletes.read_table_deletes("app.orders", {}, {})
        self.assertEqual(seeded["seed_floor"], "")
        upsert = reader(3, "full_refresh")
        table = Table.parse(_table(), "demo")
        upsert._publish_upsert_channel_start(
            table, 95, seeded["schema_id"], _schema_fingerprint(table), seeded["pipeline_scope"]
        )

        with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
            _, again = deletes.read_table_deletes("app.orders", seeded, {})

        self.assertIn("went on from a checkpoint", "\n".join(logs.output))
        self.assertEqual(again["commit_lsn"], "95")

    def test_a_triggered_delete_reader_sets_the_boundary_its_upsert_reader_then_shares(self):
        # A delete flow started ahead of its upsert flow does not wait for it, in a flow
        # slot that one may need: it sets the update's boundary itself and reads up to it.
        bridge = FakeBridge()
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        delete = self.connector(bridge)
        delete.prepare_for_trigger_available_now()
        checkpoint = _stream_offset()

        rows, end = delete.read_table_deletes("app.orders", checkpoint, {})

        self.assertEqual(list(rows), [])
        self.assertNotIn("trigger_boundary_retry_count", end)
        self.assertEqual(end["trigger_high_water"], "120")
        bridge.now = 130
        upsert = self.connector(bridge)
        table = Table.parse(_table(), "demo")
        self.assertEqual(
            upsert._shared_trigger_boundary(table, checkpoint),
            (120, end["trigger_generation"]),
        )

    def test_delete_trigger_retry_counter_clears_after_owner_publishes(self):
        bridge = FakeBridge()
        owner = self.connector(bridge)
        delete = self.connector(bridge)
        owner.prepare_for_trigger_available_now()
        delete.prepare_for_trigger_available_now()
        checkpoint = _stream_offset()
        table = Table.parse(_table(), "demo")

        owner._shared_trigger_boundary(table, checkpoint)
        rows, end = delete.read_table_deletes(
            "app.orders",
            {**checkpoint, "trigger_boundary_retry_count": 4},
            {},
        )

        self.assertEqual(list(rows), [])
        self.assertNotIn("trigger_boundary_retry_count", end)

    def test_schema_history_recovery_never_scans_unrelated_transitions(self):
        # Recovery must address the one record it wants by key. Scanning would make
        # an unrelated transition able to break a lookup that has nothing to do
        # with it, so an unrelated record is planted and the scan path is poisoned.
        connector = self.connector(FakeBridge())
        table = Table.parse(_table(), "demo")
        connector._publish_immutable_head(
            connector._immutable_namespace(table, "schemas", "unrelated"),
            {"schema": {"start_lsn": "1"}},
            record_type="schema",
        )

        with mock.patch.object(
            informix_module.os, "scandir", side_effect=AssertionError("must not scan")
        ):
            self.assertIsNone(connector._find_immutable_schema_record(table, "a" * 32, "b" * 32))

    def test_initial_schema_node_recovery_accepts_progressed_checkpoint(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.orders", {}, {})
        table = Table.parse(_table(), "demo")
        node_path = connector._immutable_namespace(table, "schema-nodes", checkpoint["schema_id"])
        # Drop the elected record to simulate state lost before this reader ran.
        self._lakebase.database.records.clear()
        checkpoint_lsn = min(100, bridge.now)

        replacement = self.connector(bridge)
        replacement._record_current_schema(
            table,
            checkpoint_lsn,
            checkpoint["schema_id"],
            checkpoint["schema_fingerprint"],
            checkpoint["pipeline_scope"],
            owner=True,
        )

        restored = replacement._read_immutable_head(node_path)
        self.assertLessEqual(int(restored["schema"]["start_lsn"]), checkpoint_lsn)

    def test_malformed_trigger_winner_fails_before_caching(self):
        connector = self.connector(FakeBridge())
        table = Table.parse(_table(), "demo")
        checkpoint = _stream_offset()
        scope = checkpoint["pipeline_scope"]
        connector._publish_immutable_head(
            connector._immutable_namespace(table, "triggers", "scopes", scope),
            {
                "checkpoint_lsn": checkpoint["commit_lsn"],
                "generation": "invalid",
                "high_water": "120",
                "schema_id": checkpoint["schema_id"],
                "scope": scope,
            },
            record_type="trigger",
        )

        with self.assertRaisesRegex(InformixError, "trigger generation"):
            connector._shared_trigger_boundary(table, checkpoint)
        self.assertNotIn(table.identity, connector._trigger_boundaries)

    def test_trigger_winner_rejects_wrong_scope_and_invalid_lsn(self):
        for wrong_scope, high_water, message in (
            (True, "120", "trigger identity"),
            (False, "not-an-lsn", "trigger boundary"),
        ):
            with self.subTest(wrong_scope=wrong_scope, high_water=high_water):
                connector = self.connector(FakeBridge())
                table = Table.parse(_table(), "demo")
                checkpoint = _stream_offset()
                checkpoint["pipeline_scope"] = hashlib.sha256(high_water.encode()).hexdigest()[:32]
                scope = checkpoint["pipeline_scope"]
                connector.set_registration_scope(scope)
                connector._publish_immutable_head(
                    connector._immutable_namespace(table, "triggers", "scopes", scope),
                    {
                        "checkpoint_lsn": checkpoint["commit_lsn"],
                        "generation": "a" * 32,
                        "high_water": high_water,
                        "schema_id": checkpoint["schema_id"],
                        "scope": "f" * 32 if wrong_scope else scope,
                    },
                    record_type="trigger",
                )

                with self.assertRaisesRegex(InformixError, message):
                    connector._shared_trigger_boundary(table, checkpoint)


class SchemaEvolutionTests(_TableOptionTestCase):
    """A running stream adopts widened columns and dropped non-key columns without a full
    refresh; every other change still fails closed."""

    @staticmethod
    def table(columns, keys=("id",), selection=None):
        raw = _table(primary_keys=keys)
        raw["columns"] = [dict(column) for column in columns]
        if selection is not None:
            raw["column_selection"] = selection
        return Table.parse(raw, "demo")

    ID = {"name": "id", "type_name": "INTEGER", "nullable": False}

    def column(self, name, type_name="VARCHAR", length=20, nullable=True):
        return {"name": name, "type_name": type_name, "length": length, "nullable": nullable}

    def test_compatible_changes_are_accepted(self):
        ensure = informix_module._ensure_compatible_schema_change
        base = self.table([self.ID, self.column("v"), self.column("w", "SMALLINT", 2)])
        for name, current in (
            (
                "longer VARCHAR",
                [self.ID, self.column("v", length=50), self.column("w", "SMALLINT", 2)],
            ),
            ("SMALLINT to INTEGER", [self.ID, self.column("v"), self.column("w", "INTEGER", 4)]),
            ("drop nullable", [self.ID, self.column("v")]),
            ("drop then append", [self.ID, self.column("w", "SMALLINT", 2), self.column("x")]),
            (
                "VARCHAR min length only",
                [self.ID, self.column("v", length=20 + 5 * 256), self.column("w", "SMALLINT", 2)],
            ),
            (
                "shorter VARCHAR",
                [self.ID, self.column("v", length=10), self.column("w", "SMALLINT", 2)],
            ),
        ):
            with self.subTest(name):
                ensure(base, self.table(current))
        ensure(
            self.table([self.ID, self.column("c", "NCHAR", 10)]),
            self.table([self.ID, self.column("c", "NCHAR", 20)]),
        )
        # AUTO CDC creates every target column nullable, even from a NOT NULL source, so
        # a dropped NOT NULL column just holds NULL in later rows, like a nullable one.
        ensure(
            self.table([self.ID, self.column("v"), self.column("n", nullable=False)]),
            self.table([self.ID, self.column("v")]),
        )

    def test_incompatible_changes_fail_closed(self):
        ensure = informix_module._ensure_compatible_schema_change
        base = self.table([self.ID, self.column("v"), self.column("n", nullable=False)])
        for name, current, message in (
            (
                "string retyped",
                [self.ID, self.column("v", "CHAR", 20), self.column("n", nullable=False)],
                "other than by widening it or shortening a string",
            ),
            (
                "nullability",
                [self.ID, self.column("v", nullable=False), self.column("n", nullable=False)],
                "other than by widening",
            ),
            (
                "type",
                [self.ID, self.column("v", "INTEGER", 4), self.column("n", nullable=False)],
                "other than by widening",
            ),
            ("reorder", [self.ID, self.column("n", nullable=False), self.column("v")], "reordered"),
            (
                "insert before",
                [self.ID, self.column("x"), self.column("v"), self.column("n", nullable=False)],
                "reordered",
            ),
            (
                "append NOT NULL",
                [
                    self.ID,
                    self.column("v"),
                    self.column("n", nullable=False),
                    self.column("x", nullable=False),
                ],
                "non-nullable",
            ),
        ):
            with self.subTest(name):
                with self.assertRaisesRegex(InformixError, message):
                    ensure(base, self.table(current))

    def test_numeric_widening_follows_delta_type_widening(self):
        ensure = informix_module._ensure_compatible_schema_change

        def column(type_name, precision=None, scale=None):
            return {
                "name": "n",
                "type_name": type_name,
                "nullable": True,
                "precision": precision,
                "scale": scale,
            }

        widenings = (
            (column("SMALLINT"), column("BIGINT")),
            (column("INTEGER"), column("INT8")),
            (column("SERIAL"), column("BIGINT")),
            (column("SMALLFLOAT"), column("FLOAT")),
            (column("DECIMAL", 5, 2), column("DECIMAL", 10, 4)),
            (column("DECIMAL", 5, 2), column("DECIMAL", 7, 2)),
            (column("MONEY", 8, 2), column("MONEY", 12, 2)),
            # Live Informix 14.10 returned pre-ALTER records in the new type for INTEGER
            # (key included) to DECIMAL(10,0)/(12,2) and FLOAT, SMALLINT to DECIMAL(10,0)
            # and FLOAT, INT8 to DECIMAL(20,0), and BIGINT to DECIMAL(22,2); AUTO CDC on
            # Databricks widened int to decimal(10,0)/(12,2) and double, and bigint to
            # decimal(20,0), in place.
            (column("INTEGER"), column("DECIMAL", 10, 0)),
            (column("INTEGER"), column("DECIMAL", 12, 2)),
            (column("SMALLINT"), column("DECIMAL", 10, 0)),
            (column("SERIAL"), column("MONEY", 14, 2)),
            (column("INT8"), column("DECIMAL", 20, 0)),
            (column("BIGINT"), column("DECIMAL", 22, 2)),
            (column("INTEGER"), column("FLOAT")),
            (column("SMALLINT"), column("FLOAT")),
        )
        for old, new in widenings:
            with self.subTest(f"{old['type_name']} to {new['type_name']}"):
                ensure(self.table([self.ID, old]), self.table([self.ID, new]))
        narrowings = (
            (column("BIGINT"), column("INTEGER")),
            (column("INT8"), column("BIGINT")),  # same width, different encoding
            (column("FLOAT"), column("SMALLFLOAT")),
            (column("INTEGER"), column("SMALLFLOAT")),
            (column("INT8"), column("FLOAT")),  # Delta doesn't widen LongType to DoubleType
            (column("SMALLINT"), column("DECIMAL", 5, 0)),  # Delta needs decimal(10,0)+
            (column("INTEGER"), column("DECIMAL", 11, 2)),  # nine integer digits
            (column("BIGINT"), column("DECIMAL", 19, 0)),
            (column("INTEGER"), column("DECIMAL", 16, 0xFF)),  # variable scale
            (column("DECIMAL", 10, 0), column("INTEGER")),
            (column("DECIMAL", 5, 2), column("DECIMAL", 6, 4)),  # loses an integer digit
            (column("DECIMAL", 10, 2), column("DECIMAL", 8, 2)),
            (column("DECIMAL", 30, 2), column("DECIMAL", 40, 2)),  # past DecimalType's 38
            (column("DECIMAL", 10, 0xFF), column("DECIMAL", 16, 0xFF)),  # variable scale
            (column("DECIMAL", 5, 2), column("MONEY", 8, 2)),
        )
        for old, new in narrowings:
            with self.subTest(f"{old} to {new}"):
                with self.assertRaisesRegex(InformixError, "other than by widening"):
                    ensure(self.table([self.ID, old]), self.table([self.ID, new]))

    def test_a_numeric_widening_transitions_the_stream_and_its_reported_type(self):
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, {})
        before = connector.get_table_schema("app.orders", {})
        bridge.tables[0]["columns"][2]["type_name"] = "BIGINT"  # extra: INTEGER -> BIGINT
        upserts, _ = self.changes(
            connector, bridge, checkpoint, {}, ("INSERT", {"id": 3, "value": "c", "extra": 5 << 32})
        )
        after = connector.get_table_schema("app.orders", {})

        self.assertEqual(upserts, [(3, "c")])
        types = [
            {field.name: type(field.dataType).__name__ for field in schema.fields}["extra"]
            for schema in (before, after)
        ]
        self.assertEqual(types, ["IntegerType", "LongType"])

    def test_a_selection_may_only_lose_names_of_columns_gone_from_the_source(self):
        ensure = informix_module._ensure_compatible_schema_change
        before = self.table(
            [self.ID, self.column("v"), self.column("w")], selection=["include", ["id", "v", "w"]]
        )
        after_drop = self.table([self.ID, self.column("v")], selection=["include", ["id", "v"]])
        ensure(before, after_drop)  # w was dropped at the source, then taken out of the list
        still_there = self.table([self.ID, self.column("v")], selection=["include", ["id", "v"]])
        still_there = dataclasses.replace(
            still_there, catalog_columns=still_there.columns + (Column.parse(self.column("w")),)
        )
        with self.assertRaisesRegex(InformixError, "include_columns.*changed"):
            ensure(before, still_there)

    def test_shorter_strings_are_accepted(self):
        def column(type_name, length, nullable=True):
            return Column(name="s", type_name=type_name, length=length, nullable=nullable)

        shortened = informix_module._shortened
        # Informix 14.10 shortens these in place, keeping the table's tabid.
        for type_name in ("CHAR", "NCHAR", "VARCHAR", "NVARCHAR"):
            with self.subTest(type_name):
                self.assertTrue(shortened(column(type_name, 30), column(type_name, 10)))
        for old, new in (
            # It rebuilds the table under a new tabid for an LVARCHAR change.
            (column("LVARCHAR", 100), column("LVARCHAR", 20)),
            (column("VARCHAR", 10), column("VARCHAR", 30)),  # a widening
            (column("VARCHAR", 30), column("CHAR", 10)),  # another type
            (column("VARCHAR", 30), column("VARCHAR", 10, nullable=False)),
            (Column(name="s", type_name="BIGINT"), Column(name="s", type_name="INTEGER")),
        ):
            with self.subTest(f"not {old.type_name} to {new.type_name}"):
                self.assertFalse(shortened(old, new))

    def test_a_shortened_string_transitions_a_running_stream(self):
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, {})
        bridge.tables[0]["columns"][1]["length"] = 5  # ALTER ... MODIFY (value VARCHAR(5))
        upserts, _ = self.changes(
            connector, bridge, checkpoint, {}, ("INSERT", {"id": 3, "value": "abcde", "extra": 1})
        )
        schema = connector.get_table_schema("app.orders", {})

        self.assertEqual(upserts, [(3, "c")])
        self.assertEqual(
            type({f.name: f.dataType for f in schema.fields}["value"]).__name__, "StringType"
        )

    def test_a_shortened_key_column_needs_a_full_refresh(self):
        # Informix truncates the existing keys without logging a change, so the rows
        # already landed would no longer match by key.
        ensure = informix_module._ensure_compatible_schema_change

        def code(length):
            return self.column("code", "CHAR", length, nullable=False)

        keyed = self.table([code(10), self.column("v")], keys=("code",))
        with self.assertRaisesRegex(
            InformixError, "shortened key column code: .*no longer match.*run a full refresh"
        ):
            ensure(keyed, self.table([code(5), self.column("v")], keys=("code",)))
        # A shorter non-key column of the same table carries on.
        ensure(keyed, self.table([code(10), self.column("v", length=5)], keys=("code",)))

        def whole_row(length):
            table = self.table([self.ID, self.column("v", length=length)], keys=("id", "v"))
            return dataclasses.replace(table, key_override=True, key_wildcard=True)

        with self.assertRaisesRegex(
            InformixError, "shortened key column v \\(every column is in its primary.keys='\\*'"
        ):
            ensure(whole_row(20), whole_row(5))

    def test_a_column_row_filter_reads_is_not_shortened_or_repadded_under_it(self):
        # Informix truncates the values of a shortened string, and pads a widened CHAR's
        # again, logging no change for either. A row the filter took in no longer passed it
        # by the values a later DELETE or UPDATE carries, and that change was dropped: the
        # row stayed in the destination.
        ensure = informix_module._ensure_compatible_schema_change
        apply = informix_module._apply_row_filter

        def table(code, value, text):
            columns = [self.ID, self.column("code", "CHAR", code), self.column("v", length=value)]
            return apply(self.table(columns), text)

        with self.assertRaisesRegex(InformixError, "shortened column v, which row_filter reads"):
            ensure(table(10, 20, "v = 'abc'"), table(10, 5, "v = 'abc'"))
        ensure(table(10, 20, "code = 'abc'"), table(10, 5, "code = 'abc'"))
        padded = "CHAR_LENGTH(code) = 10"
        with self.assertRaisesRegex(InformixError, "widened CHAR column code, whose padding"):
            ensure(table(10, 20, padded), table(30, 20, padded))
        # Compared as it is, a CHAR's padding counts for nothing.
        ensure(table(10, 20, "code = 'abc'"), table(30, 20, "code = 'abc'"))

    def test_a_shortened_column_of_a_whole_row_key_fails_the_read(self):
        options = {"primary.keys": "*"}
        bridge = FakeBridge()
        bridge.tables = [_table(primary_keys=())]
        _, checkpoint = self.stream(bridge, options)
        bridge.tables[0]["columns"][1]["length"] = 5  # ALTER ... MODIFY (value VARCHAR(5))
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]

        with self.assertRaisesRegex(InformixError, "shortened key column value"):
            rows, _ = self.connector(bridge).read_table("app.orders", checkpoint, options)
            list(rows)

    def test_a_shortened_string_carries_on_during_an_incremental_copy(self):
        # The copy pages by the key, which the shortened column isn't part of.
        options = {"snapshot.mode": "incremental", "snapshot.page.size": "1"}
        bridge = FakeBridge()
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.orders", {}, options)
        self.assertIn("incremental", checkpoint, "the copy must still be in progress")
        bridge.tables[0]["columns"][1]["length"] = 5
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]

        rows, resumed = self.connector(bridge).read_table("app.orders", checkpoint, options)
        list(rows)

        self.assertNotEqual(resumed["schema_id"], checkpoint["schema_id"])

    def test_a_key_widened_to_float_during_an_incremental_copy_needs_a_full_refresh(self):
        # A float key can't page the copy, so the change is refused before its schema step is
        # recorded rather than failing every batch after it. Once the copy has finished, the
        # stream carries on (an integer to FLOAT is a widening).
        options = {"snapshot.mode": "incremental", "snapshot.page.size": "1"}
        bridge = FakeBridge()
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.orders", {}, options)
        self.assertIn("incremental", checkpoint, "the copy must still be in progress")
        bridge.tables[0]["columns"][0]["type_name"] = "FLOAT"
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]

        with self.assertRaisesRegex(
            InformixError, "Key column id of .* became FLOAT .* run a full refresh"
        ):
            rows, _ = self.connector(bridge).read_table("app.orders", checkpoint, options)
            list(rows)

        copied = {**checkpoint}
        copied.pop("incremental")
        rows, resumed = self.connector(bridge).read_table("app.orders", copied, options)
        list(rows)
        self.assertNotEqual(resumed["schema_id"], checkpoint["schema_id"])

    def test_a_key_widened_to_float_is_refused_before_a_foreign_bound_is_read(self):
        # Each schema change restarts the pipeline in a new update, whose first batch
        # recaptured the copy's bound before its stream read reached the schema step: the
        # bound's query met the changed table (on a composite key it bound a float, which
        # connector SQL takes none of) and failed there, not on 468, and recorded no refusal
        # for the delete reader, which waited for one until its deadline.
        options = {"snapshot.mode": "incremental", "snapshot.page.size": "1"}
        bridge = FakeBridge()
        _, checkpoint = self.connector(bridge).read_table("app.orders", {}, options)
        self.assertIn("incremental", checkpoint, "the copy must still be in progress")
        bridge.tables[0]["columns"][0]["type_name"] = "FLOAT"
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        next_update = self.connector(bridge)
        next_update.set_registration_scope(hashlib.sha256(b"the next update").hexdigest()[:32])

        with mock.patch.object(
            bridge, "max_primary_key", side_effect=AssertionError("bound read first")
        ):
            with self.assertRaisesRegex(InformixError, "became FLOAT"):
                rows, _ = next_update.read_table("app.orders", checkpoint, options)
                list(rows)
        table = next_update._table("app.orders", options)
        self.assertIn("FLOAT", next_update._schema_rejection(table, checkpoint["schema_id"]))

    def test_a_copy_refusing_a_recorded_step_records_why_for_its_delete_reader(self):
        # A reader not copying recorded the step to a FLOAT key first. The copy's reader then
        # refused the recorded step (468) without recording why, and its delete reader, which
        # takes such a step, waited for the next one until its deadline.
        options = {"snapshot.mode": "incremental", "snapshot.page.size": "1"}
        bridge = FakeBridge()
        _, checkpoint = self.connector(bridge).read_table("app.orders", {}, options)
        self.assertIn("incremental", checkpoint)
        bridge.tables[0]["columns"][0]["type_name"] = "FLOAT"
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        copied = {k: v for k, v in checkpoint.items() if k != "incremental"}
        rows, _ = self.connector(bridge).read_table("app.orders", copied, options)
        list(rows)

        copying = self.connector(bridge)
        with self.assertRaisesRegex(InformixError, "became FLOAT"):
            rows, _ = copying.read_table("app.orders", checkpoint, options)
            list(rows)

        table = copying._table("app.orders", options)
        self.assertIn("FLOAT", copying._schema_rejection(table, checkpoint["schema_id"]))

    def test_a_widened_column_transitions_a_running_stream(self):
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, {})
        bridge.tables[0]["columns"][1]["length"] = 50
        upserts, _ = self.changes(
            connector, bridge, checkpoint, {}, ("INSERT", {"id": 3, "value": "x" * 40, "extra": 1})
        )
        self.assertEqual(upserts, [(3, "c")])

    def test_a_passing_failure_in_a_schema_step_records_no_refusal(self):
        # No connection slot, or the shared state not reached, as the upsert reader recorded
        # a valid change: both are InformixErrors, taken for a refusal and recorded, and the
        # delete flow failed on it (303) while the upsert flow's retry took the change.
        for error in (
            informix_module.ConnectionCapacityUnavailable("no slot"),
            informix_module.SharedStateAccessUnavailable("denied"),
        ):
            with self.subTest(error=type(error).__name__):
                bridge = _ProjectingBridge()
                connector = self.connector(bridge)
                connector.set_registration_scope(
                    hashlib.sha256(type(error).__name__.encode()).hexdigest()[:32]
                )
                rows, checkpoint = connector.read_table("app.orders", {}, {})
                list(rows)
                bridge.tables[0]["columns"][1]["length"] = 50
                with mock.patch.object(bridge, "validate_initial_lsn", side_effect=error):
                    # The read yields an empty batch for a retry, or raises for one.
                    try:
                        rows, reached = connector.read_table("app.orders", checkpoint, {})
                        self.assertEqual(list(rows), [])
                        self.assertEqual(reached["commit_lsn"], checkpoint["commit_lsn"])
                        self.assertEqual(reached["schema_id"], checkpoint["schema_id"])
                    except type(error):
                        pass
                table = connector._table("app.orders", {})
                self.assertIsNone(connector._schema_rejection(table, checkpoint["schema_id"]))
                upserts, _ = self.changes(
                    connector,
                    bridge,
                    checkpoint,
                    {},
                    ("INSERT", {"id": 3, "value": "x" * 40, "extra": 1}),
                )
                self.assertEqual(upserts, [(3, "c")])

    def test_a_dropped_column_transitions_a_running_stream(self):
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, {})
        del bridge.tables[0]["columns"][2]  # ALTER TABLE ... DROP (extra)
        bridge.now = 200
        bridge.changes = self.committed(("INSERT", {"id": 3, "value": "c"}))
        rows = list(connector.read_table("app.orders", checkpoint, {})[0])
        self.assertEqual([(row["id"], "extra" in row) for row in rows], [(3, False)])
        self.assertEqual(bridge.change_reads[-1][0][0]["columns"], ["id", "value"])

    def test_a_dropped_not_null_column_transitions_a_running_stream(self):
        # The destination's copy of the column is nullable whatever the source said, so
        # later rows hold NULL there as they would for a nullable column.
        bridge = _ProjectingBridge()
        bridge.tables[0]["columns"][2]["nullable"] = False
        connector, checkpoint = self.stream(bridge, {})
        del bridge.tables[0]["columns"][2]  # ALTER TABLE ... DROP (extra)
        bridge.now = 200
        bridge.changes = self.committed(("INSERT", {"id": 3, "value": "c"}))
        rows = list(connector.read_table("app.orders", checkpoint, {})[0])
        self.assertEqual([(row["id"], "extra" in row) for row in rows], [(3, False)])

    def _drain_a_dropped_column(self, options, value, column=None):
        """A change logged before ``extra`` was dropped, read with its option entry gone."""
        bridge = _ProjectingBridge()
        if column is not None:
            bridge.tables[0]["columns"][2] = dict(column)
            bridge.rows = [{"id": 1, "value": "a", "extra": None}]
        connector, checkpoint = self.stream(bridge, options)
        del bridge.tables[0]["columns"][2]  # ALTER TABLE ... DROP (extra)
        bridge.now = 120
        bridge.changes = self.committed(
            ("INSERT", {"id": 3, "value": "c", "extra": value}), lsn=100
        )
        rows, end = connector.read_table("app.orders", checkpoint, {})
        self.assertEqual(end["commit_lsn"], "102")
        return [(row["id"], row.get("extra", "absent")) for row in rows]

    # A change logged before a column was dropped, read once the column's option entry is
    # cleaned out, as the table needs. It is captured with the live layout, not the one it
    # was logged under (_read_stream_batch), so the column's value never reaches the shaping:
    # not untransformed into Spark, nor as the default decimal type its entry kept it from.

    def test_a_pre_alter_change_leaves_out_a_dropped_column_whose_transform_went(self):
        options = {"transform_columns": '{"extra": "NULLIFY(extra)"}'}
        self.assertEqual(self._drain_a_dropped_column(options, 9), [(3, "absent")])

    def test_a_pre_alter_change_leaves_out_a_dropped_column_whose_decimal_type_went(self):
        decimal = {"name": "extra", "type_name": "DECIMAL", "precision": 32, "scale": 255}
        options = {"decimal.variable.column.type": "extra:string"}
        self.assertEqual(
            self._drain_a_dropped_column(options, Decimal("1" * 30), decimal), [(3, "absent")]
        )

    def test_dropping_a_selected_column_asks_for_the_list_to_be_edited(self):
        options = {"include_columns": "id,value,extra"}
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, options)
        del bridge.tables[0]["columns"][2]
        bridge.now = 200
        bridge.changes = [{"op": "TIMEOUT", "lsn": 200}]
        with self.assertRaisesRegex(InformixError, "does not have: extra"):
            connector.read_table("app.orders", checkpoint, options)
        rows, end = connector.read_table("app.orders", checkpoint, {"include_columns": "id,value"})
        self.assertEqual(list(rows), [])
        self.assertNotEqual(end["schema_fingerprint"], checkpoint["schema_fingerprint"])

    def test_an_unsupported_column_added_to_a_running_stream_is_left_out(self):
        informix_module._STATE_VALIDATION_COORDINATOR.unsupported_column_warnings.clear()
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, {})
        bridge.tables[0]["columns"].append(  # ALTER TABLE ... ADD (doc TEXT), in place
            {"name": "doc", "type_name": "TEXT", "nullable": True, "cdc_supported": False}
        )
        bridge.now = 200
        bridge.changes = self.committed(("INSERT", {"id": 3, "value": "c", "extra": 9}))
        with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
            rows, end = connector.read_table("app.orders", checkpoint, {})
            rows = list(rows)
        self.assertTrue(any("doc (TEXT)" in line for line in logs.output))
        self.assertEqual([(row["id"], "doc" in row) for row in rows], [(3, False)])
        self.assertEqual(bridge.change_reads[-1][0][0]["columns"], ["id", "value", "extra"])
        self.assertEqual(end["schema_fingerprint"], checkpoint["schema_fingerprint"])

    def test_a_blob_column_added_with_a_rebuild_needs_a_full_refresh(self):
        # Informix 14.10 rebuilds the table under a new tabid to add a BLOB or CLOB column.
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, {})
        bridge.tables[0]["incarnation"] = "144"  # ALTER TABLE ... ADD (doc BLOB): rebuilt
        bridge.tables[0]["columns"].append(
            {"name": "doc", "type_name": "BLOB", "nullable": True, "cdc_supported": False}
        )
        bridge.now = 200
        bridge.changes = [{"op": "TIMEOUT", "lsn": 200}]
        with self.assertRaisesRegex(InformixError, "changed table identity"):
            connector.read_table("app.orders", checkpoint, {})

    def added_column_is_left_out_under(self, options, raw):
        """Stream app.orders keyed by ``options``, add a TEXT column, and check it is left out
        while the key stays ``id``."""
        informix_module._STATE_VALIDATION_COORDINATOR.unsupported_column_warnings.clear()
        bridge = _ProjectingBridge()
        bridge.tables[0].update(raw)
        connector, checkpoint = self.stream(bridge, options)
        bridge.tables[0]["columns"].append(  # ALTER TABLE ... ADD (doc TEXT)
            {"name": "doc", "type_name": "TEXT", "nullable": True, "cdc_supported": False}
        )
        bridge.now = 200
        bridge.changes = self.committed(("INSERT", {"id": 3, "value": "c", "extra": 9}))
        with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
            rows, end = connector.read_table("app.orders", checkpoint, dict(options))
            rows = list(rows)
        self.assertTrue(any("doc (TEXT)" in line for line in logs.output))
        self.assertEqual([(row["id"], "doc" in row) for row in rows], [(3, False)])
        self.assertEqual(end["schema_fingerprint"], checkpoint["schema_fingerprint"])
        metadata = connector.read_table_metadata("app.orders", dict(options))
        self.assertEqual(metadata["primary_keys"], ["id"])

    def test_a_primary_keys_override_leaves_out_an_unsupported_column_added(self):
        # The carry path's key for an override, as for the catalog key and the wildcard.
        self.added_column_is_left_out_under({"primary.keys": "id"}, {"primary_keys": []})

    def test_a_promoted_nullable_index_leaves_out_an_unsupported_column_added(self):
        # The carry path's key for a nullable-index promotion.
        self.added_column_is_left_out_under(
            {"allow.nullable.index": "true"},
            {"primary_keys": [], "nullable_index_key": [["id", False]]},
        )

    def test_a_wildcard_key_reports_a_retyped_column_before_the_key_shrinks(self):
        # Left out, the column would otherwise pass for one dropped from the whole-row key,
        # and a running update would ask for a restart before the full refresh it needs.
        ensure = informix_module._ensure_compatible_schema_change
        retyped = {
            "name": "w",
            "type_name": "DATETIME",
            "length": 0x0105,
            "nullable": True,
            "cdc_supported": False,
        }
        base = dataclasses.replace(
            self.table([self.ID, self.column("v"), self.column("w")], keys=("id", "v", "w")),
            key_override=True,
            key_wildcard=True,
            incarnation="137",
        )
        for incarnation, message in (
            ("144", "changed table identity"),
            ("137", r"type the connector can't read: w \(DATETIME with an unsupported"),
        ):
            with self.subTest(incarnation=incarnation):
                fresh = dataclasses.replace(
                    self.table([self.ID, self.column("v"), retyped], keys=()),
                    incarnation=incarnation,
                )
                current = informix_module._carry_table_options(fresh, base)
                self.assertEqual(current.primary_keys, ("id", "v"))
                for shrink in (False, True):
                    with self.assertRaisesRegex(InformixError, message):
                        ensure(base, current, extend_wildcard_key=True, shrink_wildcard_key=shrink)

    def test_a_wildcard_key_leaves_out_an_unsupported_column_added_while_streaming(self):
        informix_module._STATE_VALIDATION_COORDINATOR.unsupported_column_warnings.clear()
        options = {"primary.keys": "*"}
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, options)
        bridge.tables[0]["columns"].append(  # ALTER TABLE ... ADD (doc TEXT)
            {"name": "doc", "type_name": "TEXT", "nullable": True, "cdc_supported": False}
        )
        bridge.now = 200
        bridge.changes = self.committed(("INSERT", {"id": 3, "value": "c", "extra": 9}))
        rows, end = connector.read_table("app.orders", checkpoint, dict(options))
        self.assertEqual([(row["id"], "doc" in row) for row in rows], [(3, False)])
        self.assertEqual(end["schema_fingerprint"], checkpoint["schema_fingerprint"])
        metadata = connector.read_table_metadata("app.orders", dict(options))
        self.assertEqual(metadata["primary_keys"], ["id", "value", "extra"])

    def test_a_key_column_changed_to_an_unsupported_type_fails_the_read(self):
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, {})
        bridge.tables[0]["columns"][0] = {  # ALTER TABLE ... MODIFY (id DATETIME ...)
            "name": "id",
            "type_name": "DATETIME",
            "length": 0x0105,
            "nullable": False,
            "cdc_supported": False,
        }
        bridge.now = 200
        bridge.changes = [{"op": "TIMEOUT", "lsn": 200}]
        with self.assertRaisesRegex(InformixError, "cannot materialize: id"):
            connector.read_table("app.orders", checkpoint, {})

    def test_a_recreated_table_reports_its_new_identity_before_a_retyped_column(self):
        # Informix can't convert a column to TEXT or BYTE in place (-608), so a column that
        # comes back as TEXT came with a re-created table under a new tabid: that is the
        # change to report, not the column.
        ensure = informix_module._ensure_compatible_schema_change
        text = {"name": "w", "type_name": "TEXT", "nullable": True, "cdc_supported": False}
        base = dataclasses.replace(
            self.table([self.ID, self.column("v"), self.column("w")], keys=()), incarnation="137"
        )
        fresh = dataclasses.replace(
            self.table([self.ID, self.column("v"), text], keys=()), incarnation="144"
        )
        current = informix_module._leave_out_unsupported_columns(fresh, fresh.primary_keys)
        with self.assertRaisesRegex(InformixError, "changed table identity"):
            ensure(base, current)
        with self.assertRaisesRegex(InformixError, r"type the connector can't read: w \(TEXT\)"):
            ensure(base, dataclasses.replace(current, incarnation="137"))

    def test_a_column_recorded_with_an_unsupported_type_is_dropped_without_a_refresh(self):
        # A build that kept a TEXT column in the schema recorded it in the history. It
        # didn't change type, so leaving it out now is an ordinary drop: no full refresh,
        # and the destination keeps the column.
        ensure = informix_module._ensure_compatible_schema_change
        text = {"name": "w", "type_name": "TEXT", "nullable": True, "cdc_supported": False}
        for keys in ((), ("id",)):
            with self.subTest(keys=keys):
                base = self.table([self.ID, self.column("v"), text], keys=keys)
                current = informix_module._leave_out_unsupported_columns(
                    self.table([self.ID, self.column("v"), text], keys=keys), keys
                )
                self.assertEqual([column.name for column in current.columns], ["id", "v"])
                ensure(base, current)
        # In the key it isn't left out at all, so the table fails as it always did.
        keyed = self.table([self.ID, self.column("v"), text], keys=("id", "w"))
        kept = informix_module._leave_out_unsupported_columns(keyed, keyed.primary_keys)
        self.assertEqual([column.name for column in kept.columns], ["id", "v", "w"])
        with self.assertRaisesRegex(InformixError, "cannot materialize: w"):
            informix_module._ensure_materializable(kept)

    def test_a_column_changed_to_an_unsupported_type_needs_a_full_refresh(self):
        # Left out, it would otherwise pass as a dropped column and stop updating silently.
        bridge = _ProjectingBridge()
        connector, checkpoint = self.stream(bridge, {})
        bridge.tables[0]["columns"][2] = {  # ALTER TABLE ... MODIFY (extra TEXT)
            "name": "extra",
            "type_name": "TEXT",
            "nullable": True,
            "cdc_supported": False,
        }
        bridge.now = 200
        bridge.changes = [{"op": "TIMEOUT", "lsn": 200}]
        with self.assertRaisesRegex(
            InformixError,
            r"changed column\(s\) to a type the connector can't read: extra "
            r"\(TEXT\); run a full refresh",
        ):
            connector.read_table("app.orders", checkpoint, {})

    def test_a_dropped_key_column_fails_closed_whatever_its_nullability(self):
        # A primary.keys override or a nullable-index promotion may key on a nullable
        # column; dropping it must not pass as a dropped non-key column, or every row
        # would key on NULL.
        base = self.table([self.ID, self.column("k", "INTEGER", 4), self.column("v")], keys=("k",))
        fresh = self.table([self.ID, self.column("v")], keys=())
        for name, previous in (
            ("primary.keys override", dataclasses.replace(base, key_override=True)),
            (
                "nullable-index promotion",
                dataclasses.replace(base, key_from_nullable_index=True, nullable_index_key=("k",)),
            ),
        ):
            with self.subTest(name):
                if previous.key_override:
                    with self.assertRaisesRegex(
                        InformixError, "Key column\\(s\\) k .* no longer exist"
                    ):
                        informix_module._carry_table_options(fresh, previous)
                else:
                    # The index went with its column: the table reads as key-less again,
                    # a key change the stream refuses.
                    keyless = informix_module._carry_table_options(fresh, previous)
                    self.assertEqual(keyless.primary_keys, ())
                    with self.assertRaisesRegex(InformixError, "primary keys; run a full refresh"):
                        informix_module._ensure_compatible_schema_change(previous, keyless)
                carried = dataclasses.replace(fresh, primary_keys=("k",), key_override=True)
                with self.assertRaisesRegex(InformixError, "dropped key column k"):
                    informix_module._ensure_compatible_schema_change(previous, carried)

    def test_a_widening_is_judged_by_the_type_a_transform_lands_as(self):
        # INTEGER to DECIMAL(12,2) widens an IntegerType in place, but ROUND(qty, -3) lands
        # qty as a BIGINT, and the DECIMAL(13,2) it lands as after the change is no widening
        # of that: the update failed in the destination.
        ensure = informix_module._ensure_compatible_schema_change
        integer = self.column("qty", "INTEGER", 4)
        decimal = {
            "name": "qty",
            "type_name": "DECIMAL",
            "precision": 12,
            "scale": 2,
            "nullable": True,
        }
        for transform, accepted in (
            (None, True),
            ("ROUND(qty, -3)", False),
            ("ROUND(qty)", True),
            ("HASH(qty)", True),
        ):
            with self.subTest(transform=transform):
                before = self.table([self.ID, integer])
                after = self.table([self.ID, decimal])
                if transform is not None:
                    transforms = informix_module._column_transforms(
                        {"transform_columns": json.dumps({"qty": transform})}
                    )
                    before = informix_module._apply_column_transforms(before, transforms, "k" * 16)
                    after = dataclasses.replace(
                        after,
                        column_transforms=before.column_transforms,
                        transform_key_id=before.transform_key_id,
                    )
                if accepted:
                    ensure(before, after)
                else:
                    with self.assertRaisesRegex(
                        InformixError, "lands it as BIGINT and would now land it as DECIMAL"
                    ):
                        ensure(before, after)

    def test_a_replayed_step_is_judged_by_the_except_list_it_was_taken_under(self):
        # Under "* except(note, audit_ts)" a nullable column joined the key, then note was
        # dropped and taken out of the list, as the README asks. A reader still before the
        # first step judged it by the live list ("* except(audit_ts)"), read note as a key
        # column, and failed it as a key change.
        def wildcard(columns, keys, excepted):
            return dataclasses.replace(
                self.table(columns, keys=keys),
                key_override=True,
                key_wildcard=True,
                key_wildcard_except=excepted,
            )

        name, note, audit = self.column("name"), self.column("note"), self.column("audit_ts")
        gen0 = wildcard([self.ID, name, note, audit], ("id", "name"), ("note", "audit_ts"))
        gen1 = wildcard(
            [self.ID, name, note, audit, self.column("c")],
            ("id", "name", "c"),
            ("note", "audit_ts"),
        )
        # The except list now goes with a recorded schema, outside its fingerprint.
        state = informix_module._schema_state(gen0, 100)
        recorded = informix_module._table_from_schema_state(state, "demo")
        self.assertEqual(recorded.key_wildcard_except, ("note", "audit_ts"))
        self.assertEqual(
            informix_module._schema_fingerprint(recorded),
            informix_module._schema_fingerprint(dataclasses.replace(gen0, key_wildcard_except=())),
        )
        informix_module._ensure_compatible_schema_change(
            recorded, gen1, extend_wildcard_key=True, wildcard_except=("audit_ts",)
        )
        # A record from before the lists were kept falls back to the live one.
        state["table"].pop("key_wildcard_except")
        legacy = informix_module._table_from_schema_state(state, "demo")
        self.assertIsNone(legacy.key_wildcard_except)
        with self.assertRaisesRegex(InformixError, "changed table identity or primary keys"):
            informix_module._ensure_compatible_schema_change(
                legacy,
                dataclasses.replace(gen1, key_wildcard_except=None),
                extend_wildcard_key=True,
                wildcard_except=("audit_ts",),
            )

    def test_a_bare_wildcard_step_is_judged_by_its_own_empty_except_list(self):
        # Under a bare "*" the recorded list is empty, which read as unknown and took the
        # live one: with d dropped and back under "* except(d)", the step that dropped it
        # read d as never in the key, and failed as a key change.
        def wildcard(columns, keys, excepted):
            return dataclasses.replace(
                self.table(columns, keys=keys),
                key_override=True,
                key_wildcard=True,
                key_wildcard_except=excepted,
            )

        gen0 = wildcard([self.ID, self.column("d")], ("id", "d"), ())
        gen1 = wildcard([self.ID], ("id",), ())
        state = informix_module._schema_state(gen0, 100)
        self.assertEqual(state["table"]["key_wildcard_except"], [])
        recorded = informix_module._table_from_schema_state(state, "demo")
        self.assertEqual(recorded.key_wildcard_except, ())
        informix_module._ensure_compatible_schema_change(
            recorded,
            informix_module._table_from_schema_state(
                informix_module._schema_state(gen1, 200), "demo"
            ),
            extend_wildcard_key=True,
            shrink_wildcard_key=True,
            wildcard_except=("d",),
        )
