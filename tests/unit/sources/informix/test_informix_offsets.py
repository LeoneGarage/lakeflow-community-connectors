"""Tests of informix_offsets.py.

Offset validation, schema-change compatibility and backlog ranking.
"""

from __future__ import annotations

import json
import os

from informix_test_support import (
    FakeBridge,
    InformixError,
    LakeflowContractCase,
    Table,
    _incremental_reader_offset,
    _stream_offset,
    _table,
    _validated_offset,
    informix_module,
)


class OffsetsContractTests(LakeflowContractCase):
    """The contract suite's tests of offsets: run against the in-memory bridge."""

    def test_an_offset_naming_a_scan_must_name_it_well(self):
        connector = self.connector(FakeBridge())
        _rows, offset = connector.read_table("app.orders", {}, {})
        scope = offset["pipeline_scope"]
        good = {**offset, "scan_scope": scope, "scan_schema": "5" * 32}
        self.assertEqual(informix_module._validated_offset(good)["scan_scope"], scope)
        for bad in (
            {**offset, "scan_scope": "../elsewhere", "scan_schema": "5" * 32},
            {**offset, "scan_scope": scope, "scan_schema": "s"},
            {**offset, "scan_scope": scope},
        ):
            with self.assertRaisesRegex(ValueError, "invalid scan_scope or scan_schema"):
                informix_module._validated_offset(bad)

    def test_validating_an_offset_leaves_the_callers_offset_as_it_was(self):
        connector = self.connector(FakeBridge())
        _rows, offset = connector.read_table("app.orders", {}, {})
        nested = {**offset, "phase": "stream", "incremental": {"chunk_lsn": 5, "boundary_lsn": 9}}
        before = json.dumps(nested, sort_keys=True, default=str)
        try:
            informix_module._validated_offset(nested)
        except ValueError:
            pass
        self.assertEqual(json.dumps(nested, sort_keys=True, default=str), before)

    def test_a_copy_begun_under_an_sql_snapshot_filter_asks_for_a_full_refresh(self):
        offset = _incremental_reader_offset(90)
        offset["incremental"]["snapshot_filter"] = "id IN (SELECT id FROM owner.other)"
        with self.assertRaisesRegex(ValueError, "row_filter's grammar does not hold.*full refresh"):
            _validated_offset(offset)

    def test_a_copys_chunk_expressions_are_the_casts_the_connector_writes(self):
        # A copy pages by its checkpoint's own chunk_exprs, sent as they stand in its SELECT,
        # WHERE and ORDER BY. snapshot_filter is parsed again; these were taken as any text.
        for name, value in (
            ("ts", "CAST(ts AS CHAR(19))"),
            ("Ts", 'CAST("Ts" AS CHAR(25))'),
            ("order", 'CAST("order" AS CHAR(10))'),  # sent bare before quoted names
            ("order", "CAST(order AS CHAR(10))"),
            ("Ts", "CAST(Ts AS CHAR(19))"),
        ):
            with self.subTest(value):
                offset = _incremental_reader_offset(90)
                offset["incremental"]["chunk_exprs"] = {name: value}
                validated = _validated_offset(offset)
                self.assertEqual(validated["incremental"]["chunk_exprs"], {name: value})
        for name, value in (
            ("ts", "CAST(ts AS CHAR(19)) OR 1=1"),
            ("ts", "(SELECT FIRST 1 tabname FROM systables)"),
            ("ts", "CAST(ts AS CHAR(3))"),
            ("ts", "CAST(other AS CHAR(19))"),
            ("a+b", "CAST(a+b AS CHAR(19))"),
        ):
            with self.subTest(value):
                offset = _incremental_reader_offset(90)
                offset["incremental"]["chunk_exprs"] = {name: value}
                with self.assertRaisesRegex(ValueError, "not a cast the connector writes"):
                    _validated_offset(offset)

    def test_an_exact_copys_staged_page_fields_are_as_the_connector_writes_them(self):
        # ``exact`` names the staged pages' scope and schema, joined into their paths;
        # ``chunks`` and the windows bound the pages a cleanup deletes. Taken as given, a
        # checkpoint's could point the deletes and writes outside the staging location,
        # or queue a deletion for each of billions of pages.
        good = {
            "exact": ["e" * 32, "5" * 32],
            "chunks": 2,
            "done": False,
            "windows": [[-1, [9], None, "90", "95"], [0, None, [4], "96", "99", {"[3]": 1}]],
            "seed": [-1, [9], None, "90", "95"],
        }
        offset = _incremental_reader_offset(90)
        offset["incremental"].update(good)
        _validated_offset(offset)
        for field, value in (
            ("exact", ["../../elsewhere", "5" * 32]),
            ("exact", ["e" * 32, "/Volumes/c/s/v"]),
            ("exact", ["e" * 32]),
            ("chunks", 10_000_000_000),
            ("chunks", -1),
            ("chunks", True),
            ("done", "no"),
            ("windows", [[10_000_000_000, None, None, "90", "95"]]),
            ("windows", [[0, None, None, "x", "95"]]),
            ("windows", "[]"),
            ("seed", [-1, "9", None, "90", "95"]),
        ):
            with self.subTest(field=field, value=value):
                offset = _incremental_reader_offset(90)
                offset["incremental"].update({**good, field: value})
                with self.assertRaisesRegex(ValueError, f"field {field!r} is not as"):
                    _validated_offset(offset)

    def test_an_offsets_numbers_are_read_as_the_connector_writes_them(self):
        # Version 10.0 compared equal and passed; an int begin_lsn 0 read as no begin_lsn
        # (falsy), and "+100" matched no "100"; ["false"] read as a descending key column.
        validated = informix_module._validated_offset
        offset = _stream_offset(100)
        with self.assertRaises(ValueError):
            validated({**offset, "version": float(offset["version"])})
        normal = validated({**offset, "begin_lsn": 0, "change_lsn": "+100", "commit_lsn": 100})
        self.assertEqual(
            (normal["begin_lsn"], normal["change_lsn"], normal["commit_lsn"]), ("0", "100", "100")
        )
        copying = _incremental_reader_offset(90)
        for descending in (["false"], "ab", [0]):
            with self.subTest(descending=descending):
                copying["incremental"]["key_descending"] = descending
                with self.assertRaisesRegex(ValueError, "key_descending"):
                    validated(copying)
        copying["incremental"]["key_descending"] = [False, True]
        self.assertEqual(validated(copying)["incremental"]["key_descending"], [False, True])

    def test_backlog_rank_is_bounded_and_monotonic(self):
        # Ranks must stay bounded (cheap to compare, safe to persist) and never
        # decrease as backlog grows, or the bias would be arbitrary.
        ranks = [informix_module._backlog_rank(0)]
        for shift in range(0, 64, 4):
            ranks.append(informix_module._backlog_rank(1 << shift))
        self.assertEqual(ranks, sorted(ranks))
        self.assertEqual(ranks[0], 0)
        self.assertLessEqual(max(ranks), informix_module._CONNECTION_BACKLOG_RANK_LEVELS - 1)
        self.assertEqual(informix_module._backlog_rank(-5), 0)

    def test_a_read_that_fills_its_row_budget_records_a_backlog_streak(self):
        # First-hand proof of backlog: a read that stops because it filled its row
        # budget has established that more changes are waiting for THIS table. The
        # published hint cannot establish that -- it is a global log position, so it
        # rises for a quiet table whenever other tables are written.
        end = informix_module._with_backlog_streak({"commit_lsn": "5"}, {}, True)
        self.assertEqual(end["backlog_streak"], 1)

        # Consecutive truncations accumulate, so a sustained backlog outranks one
        # busy read.
        second = informix_module._with_backlog_streak({"commit_lsn": "6"}, end, True)
        self.assertEqual(second["backlog_streak"], 2)

        # Draining the log clears it outright: priority must not outlive the
        # backlog that earned it.
        drained = informix_module._with_backlog_streak({"commit_lsn": "7"}, second, False)
        self.assertNotIn("backlog_streak", drained)

    def test_backlog_streak_saturates(self):
        # A permanently backlogged flow persists this on every batch, so it must not
        # grow without bound inside the offset.
        offset: dict = {}
        for _ in range(50):
            offset = informix_module._with_backlog_streak({"commit_lsn": "1"}, offset, True)
        self.assertEqual(
            offset["backlog_streak"],
            informix_module._CONNECTION_BACKLOG_TRUNCATION_LEVELS,
        )

    def test_backlog_streak_discriminates_where_the_global_hint_cannot(self):
        # Two readers with IDENTICAL checkpoints and one shared hint -- the exact
        # production case that produced a single rank for every waiter. The streak
        # must separate them.
        backlog = 1 << 20
        quiet = informix_module._backlog_rank(backlog, 0)
        behind = informix_module._backlog_rank(backlog, 3)
        self.assertGreater(
            behind, quiet, "identical checkpoints must still rank differently by proven backlog"
        )

    def test_a_capacity_miss_preserves_a_backlog_streak(self):
        # A miss reads nothing, so it cannot have drained the log: the streak
        # describes the source and must survive an attempt that never connected.
        # Dropping it would let contention itself erase the evidence of backlog.
        connector = self.connector()
        connector.options.update({"hostname": "h", "user": "u", "password": "p", "server": "srv"})
        start = dict(_stream_offset())
        start["backlog_streak"] = 2

        offset = connector._capacity_retry_offset(start)

        self.assertEqual(offset.get("backlog_streak"), 2)
        self.assertEqual(offset.get("backlog_rank"), informix_module._backlog_rank(0, 2))

    def test_backlog_streak_survives_offset_validation(self):
        # The streak rides in the durable offset, so validation must accept it and
        # reject a corrupt value rather than trusting it into the rank arithmetic.
        offset = dict(_stream_offset())
        offset["backlog_streak"] = 2
        self.assertEqual(informix_module._validated_offset(offset)["backlog_streak"], 2)
        for bad in (-1, "2", True, 1.5):
            with self.subTest(bad=bad):
                corrupt = dict(_stream_offset())
                corrupt["backlog_streak"] = bad
                with self.assertRaises(ValueError):
                    informix_module._validated_offset(corrupt)

    def test_update_fingerprint_survives_offset_validation(self):
        # The update's first-read layout rides in the durable offset beside the schema
        # fingerprint, and is held to the same 64-hex form.
        offset = dict(_stream_offset())
        offset["update_fingerprint"] = offset["schema_fingerprint"]
        validated = informix_module._validated_offset(offset)
        self.assertEqual(validated["update_fingerprint"], offset["schema_fingerprint"])
        for bad in ("f" * 63, "F" * 64, 7, ["a" * 64]):
            with self.subTest(bad=bad):
                corrupt = dict(_stream_offset())
                corrupt["update_fingerprint"] = bad
                with self.assertRaisesRegex(ValueError, "invalid update_fingerprint"):
                    informix_module._validated_offset(corrupt)

    def test_an_offset_with_a_bad_staged_scope_is_refused_as_the_other_scopes_are(self):
        # A malformed staged_scope was passed over for the flow's own scope, where the
        # pages it named were not.
        offset = dict(_stream_offset())
        informix_module._validated_offset({**offset, "staged_scope": offset["pipeline_scope"]})
        for bad in ("../elsewhere", 7, ""):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "invalid staged_scope"):
                informix_module._validated_offset({**offset, "staged_scope": bad})

    def test_backlog_rank_is_dropped_once_a_read_is_served(self):
        # The rank is a per-attempt observation, not accumulated state: a read that
        # got a slot has spent whatever bias it earned while waiting.
        connector = self.connector()
        waited = dict(_stream_offset())
        waited["backlog_rank"] = 5
        rows, offset = connector.read_table("app.orders", waited, {})
        list(rows)
        self.assertNotIn("backlog_rank", offset)

    def test_a_dropped_mount_retry_count_survives_offset_validation(self):
        """The new key must round-trip, or the framework rejects the checkpoint."""

        offset = dict(_stream_offset())
        offset["dropped_mount_retry_count"] = 4
        self.assertEqual(informix_module._validated_offset(offset)["dropped_mount_retry_count"], 4)

        for invalid in (-1, True, "4", None):
            with self.subTest(invalid=invalid):
                broken = dict(_stream_offset())
                broken["dropped_mount_retry_count"] = invalid
                with self.assertRaises(ValueError):
                    informix_module._validated_offset(broken)

    def test_initial_shared_state_retry_offset_is_accepted_and_reset(self):
        connector = self.connector(FakeBridge())

        rows, end = connector.read_table("app.orders", {"shared_state_retry_count": 3}, {})

        self.assertEqual(len(list(rows)), 2)
        self.assertNotIn("shared_state_retry_count", end)

    def test_migration_on_an_append_flow_returns_its_offset_undecayed(self):
        # The record-and-stop fell through to the retry reset, which halved a busy flow's
        # capacity pressure: each batch's offset differed, and each wrote the token again.
        start = dict(_stream_offset(125), capacity_pressure=8)

        _, offset = self.connector(FakeBridge()).read_table(
            "app.orders", start, {"table.migration": "true", "append.only.ingestion": "true"}
        )

        self.assertEqual(offset, start)

    def test_stream_offset_rejects_previous_connector_format(self):
        connector = self.connector(FakeBridge())
        legacy = _stream_offset()
        del legacy["version"]

        with self.assertRaisesRegex(ValueError, "offset version.*full refresh"):
            connector.read_table("app.orders", legacy, {})

        version_three = _stream_offset()
        version_three["version"] = 3
        with self.assertRaisesRegex(ValueError, "offset version 3.*full refresh"):
            connector.read_table("app.orders", version_three, {})
        version_four = _stream_offset()
        version_four["version"] = 4
        with self.assertRaisesRegex(ValueError, "offset version 4.*full refresh"):
            connector.read_table("app.orders", version_four, {})

    def test_a_wildcard_key_may_grow_only_by_exactly_the_appended_columns(self):
        def table(columns, keys):
            raw = _table(primary_keys=keys)
            raw["columns"] = [
                {"name": name, "type_name": "INTEGER", "nullable": name != "id"} for name in columns
            ]
            return informix_module.Table.parse(raw, "demo")

        previous = table(("id", "value"), ("id", "value"))
        grown = table(("id", "value", "added"), ("id", "value", "added"))
        ensure = informix_module._ensure_compatible_schema_change

        ensure(previous, grown, extend_wildcard_key=True)
        with self.assertRaisesRegex(InformixError, "primary keys"):
            ensure(previous, grown)  # growth needs the wildcard
        for current in (
            table(("id", "value", "added"), ("id", "added", "value")),  # reordered
            table(("id", "value", "added"), ("id", "value")),  # unchanged is not growth
            table(("id", "value", "added", "more"), ("id", "value", "added")),  # partial
        ):
            with self.subTest(keys=current.primary_keys, columns=len(current.columns)):
                if current.primary_keys == previous.primary_keys:
                    continue  # an unchanged key is an ordinary additive change
                with self.assertRaisesRegex(InformixError, "primary keys"):
                    ensure(previous, current, extend_wildcard_key=True)
        explicit = table(("id", "value"), ("id",))
        with self.assertRaisesRegex(InformixError, "primary keys"):
            ensure(
                explicit, table(("id", "value", "added"), ("id", "added")), extend_wildcard_key=True
            )

    def test_a_wildcard_key_may_shrink_only_by_exactly_the_dropped_columns(self):
        def table(columns, keys, not_null=("id",)):
            raw = _table(primary_keys=keys)
            raw["columns"] = [
                {"name": name, "type_name": "INTEGER", "nullable": name not in not_null}
                for name in columns
            ]
            return informix_module.Table.parse(raw, "demo")

        previous = table(("id", "value", "extra"), ("id", "value", "extra"))
        shrunk = table(("id", "value"), ("id", "value"))
        ensure = informix_module._ensure_compatible_schema_change

        ensure(previous, shrunk, extend_wildcard_key=True, shrink_wildcard_key=True)
        # Mid-update the destination still merges on the longer key: restart, no refresh.
        with self.assertRaisesRegex(InformixError, "running update; stop and restart"):
            ensure(previous, shrunk, extend_wildcard_key=True)
        # No wildcard (or an incremental copy still running): the key change needs a refresh.
        with self.assertRaisesRegex(InformixError, "primary keys; run a full refresh"):
            ensure(previous, shrunk, shrink_wildcard_key=True)
        allowed = {"extend_wildcard_key": True, "shrink_wildcard_key": True}
        # A NOT NULL column leaves the key too: the target column is nullable regardless.
        ensure(
            table(("id", "value", "extra"), ("id", "value", "extra"), ("id", "extra")),
            shrunk,
            **allowed,
        )
        for current in (
            table(("id", "value", "added"), ("id", "value", "added")),  # drop and add at once
            table(("id", "value"), ("id",)),  # shrank by more than the dropped column
        ):
            with self.subTest(keys=current.primary_keys, columns=len(current.columns)):
                with self.assertRaisesRegex(InformixError, "primary keys"):
                    ensure(previous, current, **allowed)
        explicit = table(("id", "value", "extra"), ("id", "extra"))
        with self.assertRaisesRegex(InformixError, "primary keys"):
            ensure(explicit, table(("id", "value"), ("id",)), **allowed)

    def test_completed_trigger_boundary_may_precede_current_checkpoint(self):
        checkpoint = _stream_offset(257743573232)
        checkpoint.update(
            {
                "trigger_generation": "a" * 32,
                "trigger_high_water": "257740537856",
            }
        )

        validated = informix_module._validated_offset(checkpoint)

        self.assertEqual(validated["commit_lsn"], "257743573232")
        self.assertEqual(validated["trigger_high_water"], "257740537856")

    def test_pipeline_and_update_scope_is_valid_checkpoint_and_path_component(self):
        scope = "94368468-bc2d-4797-868d-0cb9e19a5610" "_@_5fc90c10-d5d1-489b-afce-1bd9d36544c1"
        connector = self.connector(FakeBridge())
        connector.set_registration_scope(scope)
        checkpoint = _stream_offset()
        checkpoint["pipeline_scope"] = scope

        self.assertEqual(_validated_offset(checkpoint)["pipeline_scope"], scope)
        namespace = connector._immutable_namespace(
            Table.parse(_table(), "demo"), "initialization", scope
        )
        self.assertEqual(os.path.basename(namespace), scope)

    def test_a_corrupt_bootstrap_deferral_counter_is_rejected(self):
        for bad in (-1, "3", True, 1.5):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    informix_module._schema_node_fallback_retry_count(
                        {"schema_node_fallback_retry_count": bad}
                    )

    def test_a_seeded_delete_position_is_told_superseded_by_the_floor_alone(self):
        # A full refresh since replaced the floor the position started at: the reader starts
        # again at the new floor before this update's upsert reader has read, rather than
        # read on from a position the rebuilt source may no longer hold.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        _, old = reader(2, "full_refresh").read_table("app.orders", {}, {})
        _, seeded = reader(3).read_table_deletes("app.orders", {}, {})
        self.assertEqual(seeded["floor_seed"], old["pipeline_scope"])
        bridge.now = 120
        _, new = reader(4, "full_refresh").read_table("app.orders", {}, {})
        self.assertEqual(new["commit_lsn"], "120")

        _, again = reader(5).read_table_deletes("app.orders", seeded, {})

        self.assertEqual(again["commit_lsn"], "120")
        self.assertEqual(again["floor_seed"], new["pipeline_scope"])
        with self.assertRaisesRegex(ValueError, "invalid floor_seed"):
            informix_module._validated_offset({**again, "floor_seed": "not a scope"})
