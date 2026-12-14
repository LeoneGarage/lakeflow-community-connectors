"""Tests of informix_shards.py.

Shared CDC sessions: shards, their catalog, and projecting a transaction onto a table's
rows.
"""

from __future__ import annotations

import codecs
import dataclasses
import hashlib
import json
import pickle
import random as random_module
import tempfile
import time
import types
import unittest
from decimal import Decimal
from unittest import mock

from informix_test_support import (
    Column,
    FakeBridge,
    InformixError,
    InformixLakeflowConnect,
    LakeflowContractCase,
    Table,
    _capture_descriptor,
    _catalog_table,
    _CatalogBridge,
    _IndexScanSource,
    _no_warnings_from_this_thread,
    _OfflineLakebase,
    _ProjectingBridge,
    _schema_fingerprint,
    _SharedCdcShard,
    _SharedCdcSnapshot,
    _spill_poll,
    _stream_offset,
    _table,
    _wide_table,
    informix_module,
    informix_modules,
)


class ShardsContractTests(LakeflowContractCase):
    """The contract suite's tests of shards: run against the in-memory bridge."""

    def test_an_update_whose_key_lands_unchanged_lands_no_delete(self):
        # A variable-scale DECIMAL key column lands as its target type: under integer, 12.1
        # and 12.2 are both 12. The UPDATE was taken for a key change, and the delete of
        # the old key, at the update's own LSN, tied with its upsert and could remove the
        # row. A change of the key as it lands is still one.
        connector = self.connector(FakeBridge())
        keyed = connector._table("app.orders", {})
        table = dataclasses.replace(
            keyed,
            columns=tuple(
                dataclasses.replace(c, type_name="DECIMAL", precision=5, scale=0xFF)
                if c.name == "id"
                else c
                for c in keyed.columns
            ),
        )
        options = {"decimal.variable.column.type": "id:integer"}

        def landed(after_id, deletes):
            record = {
                "op": "UPDATE",
                "lsn": 141,
                "before": {"id": Decimal("12.1"), "value": "a"},
                "after": {"id": after_id, "value": "b"},
                "table": "demo:app.orders",
                "tx_id": 7,
            }
            transaction = informix_module.CommittedTransaction(7, 100, 150, 100, (record,))
            rows = informix_module._project_transaction(
                transaction, table, deletes, options=options
            )
            return [row[informix_module.OP] for row in rows]

        self.assertEqual(landed(Decimal("12.2"), True), [])
        self.assertEqual(landed(Decimal("12.2"), False), ["u"])
        self.assertEqual(landed(Decimal("13.2"), True), ["d"])
        # The key columns alone are coerced: a delete lands no other column, and a value of
        # one past its target's range failed the delete.
        table = dataclasses.replace(
            table,
            columns=table.columns
            + (Column(name="amount", type_name="DECIMAL", precision=32, scale=0xFF),),
        )
        options["decimal.variable.column.type"] = "id:integer,amount:integer"
        record = {
            "op": "UPDATE",
            "lsn": 141,
            "before": {"id": Decimal("12.1"), "value": "a", "amount": Decimal("1E+30")},
            "after": {"id": Decimal("13.2"), "value": "b", "amount": Decimal("1")},
            "table": "demo:app.orders",
            "tx_id": 7,
        }
        transaction = informix_module.CommittedTransaction(7, 100, 150, 100, (record,))
        rows = informix_module._project_transaction(transaction, table, True, options=options)
        self.assertEqual([row[informix_module.OP] for row in rows], ["d"])

    def test_an_update_of_a_nan_key_lands_no_delete(self):
        # A FLOAT key column (primary.keys) left NaN: NaN equals nothing, itself included,
        # so the UPDATE read as a key change, and its delete tied with its upsert.
        connector = self.connector(FakeBridge())
        keyed = connector._table("app.orders", {})
        table = dataclasses.replace(
            keyed,
            columns=tuple(
                dataclasses.replace(c, type_name="FLOAT") if c.name == "id" else c
                for c in keyed.columns
            ),
        )
        record = {
            "op": "UPDATE",
            "lsn": 141,
            "before": {"id": float("nan"), "value": "a"},
            "after": {"id": float("nan"), "value": "b"},
            "table": "demo:app.orders",
            "tx_id": 7,
        }
        transaction = informix_module.CommittedTransaction(7, 100, 150, 100, (record,))
        self.assertEqual(informix_module._project_transaction(transaction, table, True), [])

    def test_half_of_an_index_update_lands_as_the_delete_or_insert_it_is(self):
        # What the stream passes on for a keyless table when the scan holds one half of
        # an UPDATE that changed an index value: a DELETE of the old row or an INSERT of
        # the new one. They land as any DELETE or INSERT does, under a row_filter too.
        connector = self.connector(FakeBridge())
        keyless = dataclasses.replace(connector._table("app.orders", {}), primary_keys=())
        filtered = dataclasses.replace(
            connector._table("app.orders", {"row_filter": "id > 5"}), primary_keys=()
        )
        transaction = informix_module.CommittedTransaction

        def landed(table, record, tombstones=True):
            record = dict(record, table="demo:app.orders", tx_id=7)
            rows = informix_module._project_transaction(
                transaction(7, 100, 150, 100, (record,)), table, False, tombstones=tombstones
            )
            return [(row["id"], row[informix_module.OP]) for row in rows]

        gone = {"op": "DELETE", "lsn": 141, "row": {"id": 3, "value": "a"}}
        come = {"op": "INSERT", "lsn": 142, "row": {"id": 8, "value": "b"}}
        self.assertEqual(landed(keyless, gone), [(3, "d")])
        self.assertEqual(landed(keyless, come), [(8, "c")])
        # Without tombstones a removal lands nothing, as any DELETE.
        self.assertEqual(landed(keyless, gone, tombstones=False), [])
        # The filter keeps the row that is in it and drops the one that is not.
        self.assertEqual(landed(filtered, gone), [])
        self.assertEqual(landed(filtered, come), [(8, "c")])

    def test_a_table_keyed_by_the_option_alone_pages_its_snapshot_by_an_index(self):
        # primary.keys on a table with no key of its own says how the target merges. The
        # snapshot need not page by those columns, which no index may cover: under keyset
        # it pages by an index, as a keyless table's does. A table with its own key is
        # read by that key, whatever primary.keys says.
        connector = self.connector(FakeBridge())
        keyless = Table.parse(_table(primary_keys=()), "demo")
        keyed = Table.parse(_table(), "demo")
        by_option = connector._apply_primary_key_override(keyless, {"primary.keys": "value"})
        self.assertEqual(by_option.primary_keys, ("value",))
        self.assertTrue(by_option.key_only_from_option)
        self.assertFalse(
            connector._apply_primary_key_override(
                keyed, {"primary.keys": "value"}
            ).key_only_from_option
        )
        self.assertFalse(keyless.key_only_from_option)
        # A schema refresh that still finds no key keeps it.
        self.assertTrue(
            informix_module._carry_key_override(keyless, by_option).key_only_from_option
        )
        self.assertFalse(informix_module._carry_key_override(keyed, by_option).key_only_from_option)

        source = _IndexScanSource(random_module.Random(1), transactions=0)
        connector = self.connector(source)
        self.assertEqual(connector._scan_index(by_option, {}), (["id"], [False]))
        self.assertEqual(
            connector._scan_index(by_option, {"snapshot.scan": "keyset(id desc)"}), (["id"], [True])
        )
        self.assertIsNone(connector._scan_index(by_option, {"snapshot.scan": "cursor"}))
        informix_module._ensure_materializable(by_option, {"snapshot.scan": "keyset(id)"})
        # Without an index it can use, a merged table pages by its key as before, quietly:
        # the merge takes the overlap out. On the append path nothing does, so it warns.
        # An index is chosen for a merged table only on statistics that show few rows to a
        # value: it can page by its key instead, and a value with too many rows would fail
        # the snapshot. Naming the columns still pages by them.
        for counts in ((0, 0), (20, 0), (2, 5_000_000)):
            source.indexes = [(["id"], [False], *counts)]
            self.assertIsNone(connector._scan_index(by_option, {}))
            self.assertEqual(
                connector._scan_index(by_option, {"snapshot.scan": "keyset(id)"}),
                (["id"], [False]),
            )
            self.assertEqual(
                connector._scan_index(Table.parse(_table(primary_keys=()), "demo"), {}),
                (["id"], [False]),
            )
        source.indexes = [(["id"], [False], 20, 60)]
        # Buffered logging matters to a scan that follows the table's changes, so not to a
        # merged table's.
        source.buffered_logging = lambda: True
        self.assertEqual(connector._scan_index(by_option, {}), (["id"], [False]))
        with self.assertLogs(informix_modules.LOGGER, "WARNING") as logs:
            self.assertIsNone(connector._scan_index(by_option, {"append.only.ingestion": "true"}))
        self.assertIn("which has no key of its own", logs.output[0])
        source.buffered_logging = lambda: False
        source.indexes = []
        with _no_warnings_from_this_thread(self):
            self.assertIsNone(connector._scan_index(by_option, {}))
        with self.assertLogs(informix_modules.LOGGER, "WARNING"):
            self.assertIsNone(connector._scan_index(by_option, {"append.only.ingestion": "true"}))

    def test_a_shard_is_shared_only_under_the_same_decoding_and_staging(self):
        # Keyed by the database alone, a flow through a connection with another
        # string.null.byte got changes decoded under the leader's; one with another user
        # read through the leader's session, and one with spilling off got its spills.
        def key(**options):
            connector = self.connector(
                FakeBridge(),
                shared_cdc=True,
                **{"cdc.shared.session": "process", "string.null.byte": "null", **options},
            )
            table = connector._table("app.orders", {})
            shard = mock.Mock()
            shard.poll.return_value = None
            with mock.patch.object(
                informix_module, "_shared_cdc_shard", return_value=shard
            ) as opened:
                connector._shared_cdc_snapshot(
                    table, _stream_offset(), {}, False, connector._pipeline_scope()
                )
            return opened.call_args.args[0]

        first = key()
        self.assertEqual(key(), first)
        for other in ({"string.null.byte": "keep"}, {"user": "reader"}, {"cdc.spill.records": "0"}):
            with self.subTest(other=other):
                self.assertNotEqual(key(**other), first)
                self.assertEqual(key(**other)[1:], first[1:])

    def test_change_records_are_decoded_in_the_database_codeset(self):
        # A change record carries text as the database holds it, whatever the session's
        # CLIENT_LOCALE (probed on 14.10), so the capture decodes in DB_LOCALE's codeset.
        connector = self.connector(
            FakeBridge(),
            shared_cdc=True,
            **{
                "DB_LOCALE": "en_US.819",
                "CLIENT_LOCALE": "en_US.utf8",
                "cdc.shared.session": "process",
            },
        )
        table = connector._table("app.orders", {})
        shard = mock.Mock()
        shard.poll.return_value = None
        with mock.patch.object(informix_module, "_shared_cdc_shard", return_value=shard):
            connector._shared_cdc_snapshot(
                table, _stream_offset(), {}, False, connector._pipeline_scope()
            )
        capture = shard.poll.call_args.args[2]
        self.assertEqual(
            {codecs.lookup(d["encoding"]).name for d in capture["descriptors"]}, {"iso8859-1"}
        )

    def test_snapshot_paging_and_independent_channel_high_water(self):
        bridge = FakeBridge()
        connector = self.connector(
            bridge,
            **{"snapshot.page.size": "1"},
        )
        first, offset = connector.read_table("app.orders", {}, {})
        self.assertEqual([row["id"] for row in first], [1])
        self.assertEqual(offset["phase"], "snapshot")
        self.assertEqual(offset["snapshot"]["page_index"], 1)
        second, end = connector.read_table("app.orders", offset, {})
        self.assertEqual([row["id"] for row in second], [2])
        self.assertEqual(end["phase"], "stream")
        deletes, delete_offset = connector.read_table_deletes("app.orders", offset, {})
        self.assertEqual(list(deletes), [])
        self.assertEqual(delete_offset["commit_lsn"], str(bridge.now))
        self.assertEqual(bridge.released_connections, 3)

    def test_partitioned_snapshot_fans_pages_out_and_preserves_order(self):
        # A staged snapshot of several one-row pages fans out k pages per microbatch,
        # each served by read_partition, and the union equals the full snapshot in
        # page (id) order -- with no page served twice.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 6)]  # 5 rows -> 5 pages
        connector = self._partitioned_connector(
            bridge,
            **{"snapshot.page.size": "1", "stream.partitioned.snapshot.pages.per.batch": "3"},
        )

        served, offsets = self._drive_partitioned_snapshot(connector)

        self.assertEqual([row["id"] for row in served], [1, 2, 3, 4, 5])
        self.assertEqual(offsets[-1]["phase"], "stream", "snapshot must transition to stream")
        # A middle microbatch fanned out more than one page (proof of parallelism).
        self.assertTrue(
            any(o.get("phase") == "snapshot" for o in offsets),
            "expected at least one non-terminal snapshot batch",
        )

    def test_a_staged_snapshot_with_pages_remaining_records_a_backlog_streak(self):
        # The staged (blocking) snapshot knows its remaining page count exactly, so
        # a reader mid-snapshot has certain outstanding work and must rank above an
        # idle one while competing for connection slots. Serving the final page
        # clears the streak, since the backlog that earned the priority is gone.
        bridge = FakeBridge()
        connector = self.connector(bridge, **{"snapshot.page.size": "1"})

        _, first = connector.read_table("app.orders", {}, {})
        self.assertEqual(first["phase"], "snapshot", "expected pages to remain")
        self.assertGreaterEqual(
            first.get("backlog_streak", 0),
            1,
            "a staged snapshot with pages remaining recorded no backlog streak",
        )

        _, final = connector.read_table("app.orders", first, {})
        self.assertEqual(final["phase"], "stream")
        self.assertNotIn(
            "backlog_streak", final, "the final snapshot page kept a stale backlog streak"
        )

    def test_snapshot_offset_primary_key_bounds_are_json_serializable(self):
        bridge = FakeBridge()
        bridge.tables[0]["columns"][0].update({"type_name": "DECIMAL", "precision": 5, "scale": 2})
        bridge.rows[0]["id"] = Decimal("1.25")
        bridge.rows[1]["id"] = Decimal("2.50")
        connector = self.connector(
            bridge,
            registration_scope="json-safe-snapshot-pk",
            **{"snapshot.page.size": "1"},
        )

        _, checkpoint = connector.read_table("app.orders", {}, {})

        json.dumps(checkpoint)
        self.assertEqual(
            checkpoint["snapshot"]["last_pk"],
            [{"$informix": "decimal", "value": "1.25"}],
        )

    def test_an_incremental_copy_two_schema_steps_behind_steps_before_copying(self):
        # A copy still in progress at the first schema, with two columns added since in
        # separate runs. Its first step goes to the middle generation, which the live
        # layout has moved past: it reads no chunk under it, keeps its copy cursor, and
        # copies again once it reaches the live schema.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 5)]
        options = {"snapshot.mode": "incremental", "snapshot.page.size": "1"}

        def read(scope, checkpoint):
            return self.connector(bridge, registration_scope=scope).read_table(
                "app.orders", checkpoint, dict(options)
            )

        _, copying = read("update-a", {})
        self.assertFalse(copying["incremental"]["done"])
        bridge.tables[0]["columns"].append({"name": "b", "type_name": "INTEGER", "nullable": True})
        bridge.rows = [dict(row, b=None) for row in bridge.rows]
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        _, middle = read("update-b", copying)
        bridge.tables[0]["columns"].append({"name": "c", "type_name": "INTEGER", "nullable": True})
        bridge.rows = [dict(row, c=None) for row in bridge.rows]
        bridge.now = 140
        bridge.changes = [{"op": "TIMEOUT", "lsn": 140}]

        rows, step = read("update-c", copying)

        self.assertEqual(list(rows), [])
        self.assertEqual(step["schema_fingerprint"], middle["schema_fingerprint"])
        self.assertEqual(step["incremental"]["last_pk"], copying["incremental"]["last_pk"])
        self.assertFalse(step["incremental"]["done"])
        rows, copied = read("update-c", step)
        live = _schema_fingerprint(Table.parse(bridge.tables[0], "demo"))
        self.assertEqual(copied["schema_fingerprint"], live)
        self.assertTrue(list(rows))

    def test_a_column_added_while_a_chunk_is_read_sends_the_chunk_back(self):
        # The layout was checked before the chunk and not after: a column added in between,
        # and a row written to it, landed the chunk without the column and stamped after the
        # write, so the merge kept the chunk's row and lost the new value.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 5)]
        options = {"snapshot.mode": "incremental", "snapshot.page.size": "1"}
        connector = self.connector(bridge, registration_scope="update-a")
        _, copying = connector.read_table("app.orders", {}, dict(options))
        self.assertFalse(copying["incremental"]["done"])
        real = connector._next_incremental_chunk

        def altered_meanwhile(*args, **kwargs):
            result = real(*args, **kwargs)
            bridge.tables[0]["columns"].append(
                {"name": "extra", "type_name": "INTEGER", "nullable": True}
            )
            bridge.rows = [dict(row, extra=99) for row in bridge.rows]
            return result

        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        with mock.patch.object(connector, "_next_incremental_chunk", side_effect=altered_meanwhile):
            rows, step = connector.read_table("app.orders", copying, dict(options))
        self.assertEqual(list(rows), [])
        self.assertEqual(step["incremental"]["last_pk"], copying["incremental"]["last_pk"])

        bridge.now = 140
        bridge.changes = [{"op": "TIMEOUT", "lsn": 140}]
        rows, copied = connector.read_table("app.orders", step, dict(options))
        rows = list(rows)
        live = _schema_fingerprint(Table.parse(bridge.tables[0], "demo"))
        self.assertEqual(copied["schema_fingerprint"], live)
        self.assertTrue(rows)
        self.assertTrue(all(row["extra"] == 99 for row in rows))

    def test_a_blocking_resnapshots_first_batch_replays_from_the_logged_snapshot(self):
        # The resnapshot's first batch served page 0 of several. Replayed in a later update,
        # it serves page 0 of the snapshot Spark logged, as an initial snapshot's first batch
        # does, rather than drain a newer one whose pages it cannot reach.
        rows = [{"id": i, "value": f"v{i}"} for i in range(1, 4)]
        bridge, options, start, served, end = self._blocking_resnapshot(rows)
        self.assertEqual(end["phase"], "snapshot")

        self.assertEqual(self._replay_in_a_later_update(bridge, options, start, end), served)

    def test_pre_ddl_batch_uses_successor_projection_with_null_added_column(self):
        bridge = FakeBridge()
        _, checkpoint = self.connector(bridge).read_table("app.orders", {}, {})
        previous_fingerprint = checkpoint["schema_fingerprint"]
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 120
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 100},
            {"op": "INSERT", "tx_id": 7, "lsn": 101, "row": {"id": 3, "value": "c"}},
            {"op": "COMMIT", "tx_id": 7, "lsn": 102},
        ]

        rows, end = self.connector(bridge).read_table("app.orders", checkpoint, {})

        self.assertNotIn("added", list(rows)[0])
        self.assertEqual(end["commit_lsn"], "102")
        self.assertNotEqual(end["schema_fingerprint"], previous_fingerprint)

    def test_a_bounded_read_takes_a_shard_view_only_when_it_shows_the_read_done(self):
        # An AvailableNow update or a replay ends at the first read that moves it nowhere.
        # A shard view with nothing for this consumer that does not show the read done --
        # its scan stopped short of the consumer, or it read before the log reached the
        # update's boundary -- would end it short of that boundary, so it reads directly
        # instead (once a wait for the shard's next read runs out, cut to nothing here).
        # A continuous read keeps the view and polls again.
        connector = self.connector(
            FakeBridge(), shared_cdc=True, **{"cdc.shared.session": "process"}
        )
        table = connector._table("app.orders", {})
        checkpoint = _stream_offset(90)
        fingerprint = checkpoint["schema_fingerprint"]

        # Past the page the shard is idle on: the boundary current_lsn names is a page end.
        current = 90 + (1 << 12) + 10

        def view(caught_up=False, reached=None, committed=(), started=None):
            return _SharedCdcSnapshot(
                table, fingerprint, 1, current, list(committed), caught_up, None, reached, started
            )

        def poll(shown, options, trigger=False):
            shard = mock.Mock()
            shard.poll.return_value = shown
            connector._trigger_available_now = trigger
            with (
                mock.patch.object(informix_module, "_shared_cdc_shard", return_value=shard),
                mock.patch.multiple(
                    informix_module,
                    _SHARED_VIEW_WAIT_TIMEOUTS=0,
                    _SHARED_VIEW_WAIT_MARGIN_SECONDS=0,
                ),
            ):
                return connector._shared_cdc_snapshot(
                    table, checkpoint, options, False, connector._pipeline_scope()
                )

        replay = {informix_module._REPLAY_STOP_LSN_OPTION: "150"}
        behind = view()
        self.assertIs(poll(behind, {}), behind)
        self.assertIsNone(poll(behind, {}, trigger=True))
        self.assertIsNone(poll(behind, replay))
        # Idle short of the consumer after moving on from where it started: a scan whose
        # timeout ran out on the log before it got here.
        self.assertIsNone(poll(view(caught_up=True, reached=80, started=70), {}, trigger=True))
        idle_past = view(caught_up=True, reached=120)
        self.assertIs(poll(idle_past, {}, trigger=True), idle_past)
        # Idle at or past the read's boundary is the read being done, not stuck: the
        # AvailableNow confirmation poll, or a replay that has reached its stop, keeps the
        # view rather than opening a session that would wait out cdc.timeout for nothing.
        at_checkpoint = view(caught_up=True, reached=90)
        done = {informix_module._REPLAY_STOP_LSN_OPTION: "90"}
        self.assertIs(poll(at_checkpoint, done), at_checkpoint)
        self.assertIsNone(poll(at_checkpoint, replay))
        # So is an AvailableNow read whose shard went idle where its read started, or short
        # of it (the log reader's position held back), from a read made once the log had
        # reached the boundary: a direct read would see no further.
        at_checkpoint = view(caught_up=True, reached=90, started=90)
        self.assertIs(poll(at_checkpoint, {}, trigger=True), at_checkpoint)
        self.assertEqual(connector._trigger_boundaries[table.identity][0], current)
        held = view(caught_up=True, reached=80, started=85)
        self.assertIs(poll(held, {}, trigger=True), held)
        # Within the boundary's page is done as well.
        scope = connector._pipeline_scope()
        connector._trigger_boundaries[table.identity] = (90, "a" * 32, scope)
        within = view(caught_up=True, reached=80, started=70)
        self.assertIs(poll(within, {}, trigger=True), within)
        # Not from a read made before the log got to the boundary, as the delete reader's
        # shard can be when the upsert reader published it from its own.
        connector._trigger_boundaries[table.identity] = (current + 1, "a" * 32, scope)
        self.assertIsNone(poll(at_checkpoint, {}, trigger=True))
        self.assertIsNone(poll(held, {}, trigger=True))

    def test_a_scan_stopped_short_does_not_end_the_read_once_the_consumer_reaches_it(self):
        # A shard read from 90 whose timeout ran out on other tables' log at 120 moves the
        # consumer on to 120 (the quiet advance). Its next poll can come before the shard's
        # next read: the same view is then idle where the consumer is, but it is the scan
        # that stopped short of the boundary, so the read waits for a scan from 120 -- one
        # the log reader holds where it started is the read done -- rather than end there.
        connector = self.connector(
            FakeBridge(), shared_cdc=True, **{"cdc.shared.session": "process"}
        )
        table = connector._table("app.orders", {})
        fingerprint = _stream_offset(90)["schema_fingerprint"]
        bound = 90 + 10 * (1 << 12)
        connector._trigger_available_now = True

        def poll(commit, reached, started):
            shown = _SharedCdcSnapshot(
                table, fingerprint, 1, bound, [], True, None, reached, started
            )
            shard = mock.Mock()
            shard.poll.return_value = shown
            with (
                mock.patch.object(informix_module, "_shared_cdc_shard", return_value=shard),
                mock.patch.multiple(
                    informix_module,
                    _SHARED_VIEW_WAIT_TIMEOUTS=0,
                    _SHARED_VIEW_WAIT_MARGIN_SECONDS=0,
                ),
            ):
                view = connector._shared_cdc_snapshot(
                    table, _stream_offset(commit), {}, False, connector._pipeline_scope()
                )
            return view is shown

        self.assertTrue(poll(90, 120, 90))
        self.assertFalse(poll(120, 120, 90))
        self.assertTrue(poll(120, 120, 120))
        # A read that started below the consumer and stopped short exactly where it is.
        self.assertFalse(poll(90, 90, 70))

    def test_a_shard_view_of_another_layout_than_the_readers_is_not_taken(self):
        # Two flows can read one source table under different options (a row_filter, say)
        # while their captures are the same; the shard keeps the first one's table. A
        # reader whose own layout differs reads directly instead of taking that table,
        # even where its checkpoint still names the view's layout.
        connector = self.connector(
            FakeBridge(), shared_cdc=True, **{"cdc.shared.session": "process"}
        )
        table = connector._table("app.orders", {"row_filter": "id > 1"})
        other = connector._table("app.orders", {})
        checkpoint = _stream_offset(90)
        checkpoint["schema_fingerprint"] = _schema_fingerprint(other)
        shown = _SharedCdcSnapshot(other, _schema_fingerprint(other), 1, 200, [], True, None, 120)
        shard = mock.Mock()
        shard.poll.return_value = shown
        with mock.patch.object(informix_module, "_shared_cdc_shard", return_value=shard):
            view = connector._shared_cdc_snapshot(
                table, checkpoint, {}, False, connector._pipeline_scope()
            )

        self.assertIsNone(view)

    def test_the_first_available_now_poll_of_an_idle_table_keeps_the_shard_view(self):
        # The first poll of an AvailableNow update has no frozen boundary in this process yet.
        # The upsert reader publishes it from the view's sample, as it does on taking the
        # view, so a table the shard went idle on where its read started keeps the view,
        # however far the log reader's position is held back; one the shard went idle behind
        # after moving on from its start (a stalled scan) still reads directly.
        def first_poll(current, minimum=1, deletes=False, reached=90, started=90):
            connector = self.connector(
                FakeBridge(),
                shared_cdc=True,
                registration_scope=f"available-now-{current}-{minimum}-{reached}",
                **{"cdc.shared.session": "process"},
            )
            table = connector._table("app.orders", {})
            checkpoint = _stream_offset(90)
            shown = _SharedCdcSnapshot(
                table,
                checkpoint["schema_fingerprint"],
                minimum,
                current,
                [],
                True,
                None,
                reached,
                started,
            )
            shard = mock.Mock()
            shard.poll.return_value = shown
            connector._trigger_available_now = True
            with (
                mock.patch.object(informix_module, "_shared_cdc_shard", return_value=shard),
                mock.patch.multiple(
                    informix_module,
                    _SHARED_VIEW_WAIT_TIMEOUTS=0,
                    _SHARED_VIEW_WAIT_MARGIN_SECONDS=0,
                ),
            ):
                view = connector._shared_cdc_snapshot(
                    table, checkpoint, {}, deletes, connector._pipeline_scope()
                )
            frozen = connector._trigger_boundaries.get(table.identity)
            return shown, view, frozen[0] if frozen else None

        for current in (90, 90 + 4000, 90 + 36 * (1 << 12)):
            shown, view, boundary = first_poll(current)
            self.assertIs(view, shown)
            self.assertEqual(boundary, current)
        far = 90 + (1 << 12) + 10
        _, view, boundary = first_poll(far, reached=80, started=70)
        self.assertIsNone(view)
        self.assertEqual(boundary, far)
        # A checkpoint the log no longer retains reads directly, which reports it, rather
        # than wait on a boundary the upsert reader (failing the same way) never publishes.
        _, view, boundary = first_poll(90, minimum=95, deletes=True)
        self.assertIsNone(view)
        self.assertIsNone(boundary)

    def test_a_bounded_read_waits_for_the_shards_next_read_rather_than_reading_directly(self):
        # A view that does not show an AvailableNow read done yet is re-taken until the
        # shard's next read does, holding no connection slot, rather than every idle flow
        # opening a session of its own; past the wait it reads directly. A replay does not
        # wait: its stop is exact, and a view short of it reads directly at once.
        connector = self.connector(
            FakeBridge(), shared_cdc=True, **{"cdc.shared.session": "process"}
        )
        table = connector._table("app.orders", {})
        checkpoint = _stream_offset(90)
        fingerprint = checkpoint["schema_fingerprint"]
        bound = 90 + 2 * (1 << 12)
        scope = connector._pipeline_scope()

        def view(current, fingerprint=fingerprint):
            return _SharedCdcSnapshot(table, fingerprint, 1, current, [], True, None, 90, 90)

        def poll(*shown, options=None, **wait):
            shard = mock.Mock()
            shard.poll.side_effect = list(shown) if len(shown) > 1 else None
            shard.poll.return_value = shown[0]
            connector._trigger_available_now = True
            connector._trigger_boundaries[table.identity] = (bound, "a" * 32, scope)
            with (
                mock.patch.object(informix_module, "_shared_cdc_shard", return_value=shard),
                mock.patch.multiple(informix_module, _SHARED_VIEW_WAIT_POLL_SECONDS=0.01, **wait),
            ):
                started = time.monotonic()
                got = connector._shared_cdc_snapshot(
                    table, checkpoint, options or {}, True, connector._pipeline_scope()
                )
            return got, shard.poll.call_count, time.monotonic() - started

        stale, fresh = view(bound - 1), view(bound)
        got, polls, _ = poll(stale, stale, fresh)
        self.assertIs(got, fresh)
        self.assertEqual(polls, 3)
        # A schema transition arriving meanwhile goes to the direct read, which owns it.
        got, polls, _ = poll(stale, view(bound, fingerprint="0" * 64))
        self.assertIsNone(got)
        self.assertEqual(polls, 2)
        got, polls, elapsed = poll(
            stale, _SHARED_VIEW_WAIT_TIMEOUTS=0, _SHARED_VIEW_WAIT_MARGIN_SECONDS=0.2
        )
        self.assertIsNone(got)
        self.assertGreater(polls, 1)
        self.assertGreaterEqual(elapsed, 0.2)
        replay = {informix_module._REPLAY_STOP_LSN_OPTION: "150"}
        got, polls, _ = poll(fresh, options=replay)
        self.assertIsNone(got)
        self.assertEqual(polls, 1)

    def test_a_schema_change_undone_then_followed_by_another_reaches_the_newest(self):
        # A column added and dropped again returns the table to its first layout. Were the
        # node id the layout alone, that return would reuse the first node, whose recorded
        # successor is the change already undone: the reader would cycle between the two
        # and never reach the third change.
        bridge = FakeBridge()
        _, checkpoint = self.connector(bridge).read_table("app.orders", {}, {})

        def run(now):
            bridge.now = now
            bridge.changes = [{"op": "TIMEOUT", "lsn": now}]
            return self.connector(bridge).read_table("app.orders", checkpoint, {})[1]

        bridge.tables[0]["columns"].append({"name": "x", "type_name": "INTEGER", "nullable": True})
        checkpoint = run(120)
        bridge.tables[0]["columns"].pop()
        checkpoint = run(140)
        bridge.tables[0]["columns"].append({"name": "y", "type_name": "INTEGER", "nullable": True})
        live = informix_module._schema_fingerprint(Table.parse(bridge.tables[0], "demo"))

        reached = []
        for now in (160, 170, 180):
            checkpoint = run(now)
            reached.append(checkpoint["schema_fingerprint"] == live)

        self.assertTrue(reached[0])

    def test_a_wildcard_except_key_cannot_shrink_to_no_columns(self):
        # "* except(id)" keys on value alone. Re-applying it to a catalog read without value
        # would leave the key empty, which the option refuses when it is set: carrying it
        # across a refresh refuses it the same way rather than stream with no key.
        options = {"primary.keys": "* except(id)"}
        connector = self.connector(FakeBridge())
        keyed = connector._table("app.orders", options)
        self.assertEqual(keyed.primary_keys, ("value",))
        raw = _table()
        raw["columns"] = [column for column in raw["columns"] if column["name"] != "value"]

        with self.assertRaisesRegex(InformixError, "excepts every column"):
            informix_module._carry_key_override(Table.parse(raw, "demo"), keyed)

    def test_snapshot_and_delete_continuations_reject_legacy_fingerprint(self):
        bridge = FakeBridge()
        connector = self.connector(bridge, **{"snapshot.page.size": "1"})
        offset = {
            **_stream_offset(),
            "phase": "snapshot",
            "snapshot_lsn": "90",
            "snapshot": {"last_pk": [1], "page_index": 1},
        }
        del offset["schema_fingerprint"]

        with self.assertRaisesRegex(InformixError, "predates schema-safe offsets"):
            connector.read_table("app.orders", offset, {})
        with self.assertRaisesRegex(InformixError, "predates schema-safe offsets"):
            connector.read_table_deletes("app.orders", offset, {})

    def test_changing_the_except_list_on_a_running_table_needs_a_full_refresh(self):
        bridge = _ProjectingBridge()
        bridge.tables[0]["primary_keys"] = []
        connector = self.connector(bridge)
        snapshot, checkpoint = connector.read_table(
            "app.orders", {}, {"primary.keys": "* except(extra)"}
        )
        list(snapshot)
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        with self.assertRaisesRegex(InformixError, "primary keys; run a full refresh"):
            rows, _ = self.connector(bridge).read_table(
                "app.orders", checkpoint, {"primary.keys": "* except(value)"}
            )
            list(rows)

    def test_an_append_only_snapshot_in_flight_finishes_whatever_the_mode_says_now(self):
        # A snapshot-phase checkpoint still has pages to serve. With snapshot.mode unset
        # since (here the connection's cdc_only applies), or a seed from a keyed capture
        # taken mid-snapshot, the read must serve them, not start CDC at the boundary.
        connector, bridge = self._keyless_connector()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 4)]
        initial = dict(
            self.APPEND, **{"snapshot.mode": "initial", "keyless.snapshot.page.size": "1"}
        )
        rows, offset = connector.read_table("app.orders", {}, initial)
        self.assertEqual([row["id"] for row in rows], [1])
        self.assertEqual(offset["phase"], "snapshot")

        served = []
        while offset["phase"] == "snapshot":
            rows, offset = connector.read_table("app.orders", offset, dict(self.APPEND))
            served.extend(row["id"] for row in rows)

        self.assertEqual(served, [2, 3])

    def test_stream_offset_relationships_and_phase_are_validated(self):
        connector = self.connector()
        invalid_offsets = []
        reversed_offset = _stream_offset(100)
        reversed_offset["begin_lsn"] = "101"
        invalid_offsets.append(reversed_offset)
        invalid_phase = _stream_offset()
        invalid_phase["phase"] = "unknown"
        invalid_offsets.append(invalid_phase)
        invalid_fingerprint = _stream_offset()
        invalid_fingerprint["schema_fingerprint"] = "not-a-hash"
        invalid_offsets.append(invalid_fingerprint)
        oversized_lsn = _stream_offset()
        oversized_lsn.update(
            {
                "begin_lsn": str(1 << 64),
                "change_lsn": str(1 << 64),
                "commit_lsn": str(1 << 64),
            }
        )
        invalid_offsets.append(oversized_lsn)
        boolean_lsn = _stream_offset()
        boolean_lsn.update(begin_lsn=True, change_lsn=True, commit_lsn=True)
        invalid_offsets.append(boolean_lsn)
        boolean_tx = _stream_offset()
        boolean_tx["tx_id"] = True
        invalid_offsets.append(boolean_tx)
        oversized_tx = _stream_offset()
        oversized_tx["tx_id"] = 1 << 32
        invalid_offsets.append(oversized_tx)
        inconsistent_snapshot = _stream_offset()
        inconsistent_snapshot.update(
            {
                "phase": "snapshot",
                "snapshot_lsn": "91",
                "snapshot": {"last_pk": [1], "page_index": 1},
            }
        )
        invalid_offsets.append(inconsistent_snapshot)
        generation_without_boundary = _stream_offset()
        generation_without_boundary["trigger_generation"] = "a" * 32
        invalid_offsets.append(generation_without_boundary)
        boundary_without_generation = _stream_offset()
        boundary_without_generation["trigger_high_water"] = "100"
        invalid_offsets.append(boundary_without_generation)
        for offset in invalid_offsets:
            with self.assertRaises(ValueError):
                connector.read_table("app.orders", offset, {})

    def test_a_delete_flow_seeds_at_the_channel_starts_schema_after_a_stopped_alter(self):
        # The pipeline stops after the snapshot but before the delete flow checkpoints, and a
        # column is added. The resumed upsert reader publishes the update's channel start at
        # its checkpoint, under the snapshot's schema, before stepping to the live one. The
        # delete flow seeds there under that schema and steps itself on its next poll.
        bridge = FakeBridge()
        _, checkpoint = self.connector(bridge, registration_scope="update-1").read_table(
            "app.orders", {}, {}
        )
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        self.connector(bridge, registration_scope="update-2").read_table(
            "app.orders", checkpoint, {}
        )

        _, seed = self.connector(bridge, registration_scope="update-2").read_table_deletes(
            "app.orders", {}, {}
        )

        self.assertEqual(seed["commit_lsn"], checkpoint["commit_lsn"])
        self.assertEqual(seed["schema_id"], checkpoint["schema_id"])
        self.assertEqual(seed["schema_fingerprint"], checkpoint["schema_fingerprint"])
        rows, stepped = self.connector(bridge, registration_scope="update-2").read_table_deletes(
            "app.orders", seed, {}
        )
        self.assertEqual(list(rows), [])
        live = _schema_fingerprint(Table.parse(bridge.tables[0], "demo"))
        self.assertEqual(stepped["schema_fingerprint"], live)


class SharedCdcShardTests(unittest.TestCase):
    """Fan-out unit tests for the sharded daemon-reader buffer (_SharedCdcShard)."""

    def setUp(self):
        self.table_a = Table.parse(_table(name="orders"), "demo")
        self.table_b = Table.parse(_table(name="audit"), "demo")
        self.id_a = self.table_a.native_identity
        self.id_b = self.table_b.native_identity

    def test_a_second_flow_of_the_same_table_is_left_to_read_directly(self):
        # Where several processes share a shard, two flows can read one table with the
        # same layout (two destinations, say). The table has one buffer, cut at one
        # checkpoint: the flow further on dropped transactions the other had yet to
        # read. The first flow keeps the table's place; the second is refused, and reads
        # directly, until the first has stopped polling.
        shard = _SharedCdcShard()
        capture = _capture_descriptor(self.table_a)
        self.assertIsNot(shard.subscribe(self.id_a, self.table_a, capture, 100, 100, "one"), False)
        self.assertIs(shard.subscribe(self.id_a, self.table_a, capture, 500, 500, "two"), False)
        self.assertEqual(shard.subscribers[self.id_a]["checkpoint"], 100)
        self.assertEqual(shard.subscribers[self.id_a]["owner"], "one")
        # The owner goes on as before, and a caller that names no flow is not refused.
        self.assertIsNot(shard.subscribe(self.id_a, self.table_a, capture, 200, 100, "one"), False)
        self.assertIsNot(shard.subscribe(self.id_a, self.table_a, capture, 200, 100), False)
        shard.subscribe(self.id_a, self.table_a, capture, 200, 100, "one")
        # Once the first has stopped polling for longer than the shard keeps it.
        shard.subscribers[self.id_a]["last_seen"] -= shard.subscriber_ttl + 1
        self.assertIsNot(shard.subscribe(self.id_a, self.table_a, capture, 500, 500, "two"), False)
        self.assertEqual(shard.subscribers[self.id_a]["owner"], "two")

    def test_a_flow_refused_its_tables_place_leaves_the_buffer_alone(self):
        # Two flows of one process reading one table: the second, refused, read directly
        # but still took a view at its own checkpoint, which cut the first one's buffer, so
        # the first skipped the transactions in between. A refusal now gives no view at all,
        # whichever way the second flow differs from the first.
        shard = _SharedCdcShard()
        capture = _capture_descriptor(self.table_a)
        self.assertTrue(shard.subscribe(self.id_a, self.table_a, capture, 0, 0, "one"))
        shard.subscribe(self.id_b, self.table_b, _capture_descriptor(self.table_b), 0, 0)
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        filtered = dataclasses.replace(self.table_a, row_filter="id > 1")
        narrowed = informix_module._apply_column_selection(self.table_a, ("include", ("id",)))

        self.assertIsNone(shard.poll(self.id_a, self.table_a, capture, 500, 500, "two"))
        # Flows that name no owner: a flow's own options don't change while it polls.
        self.assertIs(shard.subscribe(self.id_a, filtered, capture, 500, 500), False)
        self.assertIsNone(shard.poll(self.id_a, filtered, capture, 500, 500))
        self.assertIsNone(shard.poll(self.id_a, narrowed, _capture_descriptor(narrowed), 500, 500))

        view = shard.poll(self.id_a, self.table_a, capture, 0, 0, "one")
        self.assertEqual([tx.tx_id for tx in view.committed], [1])

    def test_a_flows_own_place_follows_a_change_its_capture_does_not_show(self):
        # A column made NOT NULL, or a key the table gained, changes the table but not its
        # capture. Taken for another flow's place, the flow itself read directly until the
        # place expired, and the place's buffer, its checkpoint frozen, filled to the cap.
        shard = _SharedCdcShard()
        capture = _capture_descriptor(self.table_a)
        changed = Table.parse(_table(name="orders", primary_keys=("id", "value")), "demo")
        self.assertEqual(_capture_descriptor(changed), capture)
        self.assertTrue(shard.subscribe(self.id_a, self.table_a, capture, 0, 0, "one"))
        shard.buffers[self.id_a].append(mock.Mock(commit_lsn=150))

        self.assertTrue(shard.subscribe(self.id_a, changed, capture, 100, 100, "one"))

        self.assertIs(shard.subscribers[self.id_a]["table"], changed)
        self.assertEqual(list(shard.buffers[self.id_a]), [])
        # So does one whose flow stopped polling, for the flow that reads the table now.
        shard.subscribers[self.id_a]["last_seen"] -= shard.subscriber_ttl + 1
        self.assertTrue(shard.subscribe(self.id_a, self.table_a, capture, 100, 100, "two"))
        self.assertEqual(shard.subscribers[self.id_a]["owner"], "two")

    def test_a_shard_keeps_the_shortest_timeout_and_largest_budget_asked_for(self):
        # Each poll configured the shard with its own table's cdc.timeout and
        # cdc.max.records, so the shared session flipped between them with poll order.
        shard = _SharedCdcShard()
        base = {"reader_factory": lambda: None, "buffer_cap": 10, "subscriber_ttl": 60}
        shard.configure(timeout_seconds=30, max_records=64, **base)
        self.assertEqual((shard.timeout_seconds, shard.max_records), (30, 64))
        shard.configure(timeout_seconds=5, max_records=256, **base)
        shard.configure(timeout_seconds=30, max_records=64, **base)
        self.assertEqual((shard.timeout_seconds, shard.max_records), (5, 256))

    def test_a_shard_read_reads_past_what_it_offered_every_table_already(self):
        # A shard restarts at the oldest open BEGIN, and read again every transaction that
        # committed since. Counted toward cdc.max.poll.records, they ended each read before
        # anything new once they outnumbered it: the shard stayed there for good. A read now
        # reads past what every table it captures was offered, or holds at its checkpoint.
        shard = self._shard_with_two_tables()
        self.assertEqual(shard.read_after(self._schema_map()), 0)
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        self.assertEqual(shard.read_after(self._schema_map()), 105)
        late = Table.parse(_table(name="late"), "demo")
        shard.subscribe(late.native_identity, late, _capture_descriptor(late), 50, 40)
        both = {**self._schema_map(), late.native_identity: late}
        self.assertEqual(shard.read_after(both), 50)
        # A table started over (its capture changed) is offered its history again.
        shard.subscribe(self.id_a, self.table_a, {"changed": True}, 30, 20)
        self.assertEqual(shard.read_after(self._schema_map()), 30)
        self.assertIsNone(shard.read_after({"demo:app.gone": late}))

    def test_a_floor_its_buffer_covers_keeps_the_tables_buffer(self):
        # A consumer's floor is lowered to the BEGIN of a sibling's open transaction. The
        # floor going back restarted the table though its buffer was covered from below
        # it: buffer gone, the table read directly, and back on the shard the next batch,
        # every other batch while the transaction stayed open.
        shard = _SharedCdcShard()
        capture_a, capture_b = (_capture_descriptor(t) for t in (self.table_a, self.table_b))
        shard.subscribe(self.id_a, self.table_a, capture_a, 1100, 1100, "a")
        shard.subscribe(self.id_b, self.table_b, capture_b, 2000, 2000, "b")
        raw = [
            {"op": "BEGIN", "tx_id": 1, "lsn": 1100},
            {
                "op": "INSERT",
                "tx_id": 1,
                "lsn": 1101,
                "table": self.table_a.identity,
                "row": {"id": 1, "value": "a"},
            },
            {"op": "BEGIN", "tx_id": 2, "lsn": 2090},
            {
                "op": "INSERT",
                "tx_id": 2,
                "lsn": 2095,
                "table": self.table_b.identity,
                "row": {"id": 9, "value": "z"},
            },
            {"op": "COMMIT", "tx_id": 2, "lsn": 2100},
            {"op": "BEGIN", "tx_id": 3, "lsn": 2120},
            {
                "op": "INSERT",
                "tx_id": 3,
                "lsn": 2125,
                "table": self.table_b.identity,
                "row": {"id": 10, "value": "y"},
            },
            {"op": "COMMIT", "tx_id": 3, "lsn": 2150},
            {"op": "TIMEOUT", "lsn": 2200},
        ]
        schema_map = {self.id_a: self.table_a, self.id_b: self.table_b}
        shard.ingest(raw, schema_map, 1, 2300, 1100, {self.id_a: capture_a, self.id_b: capture_b})
        view = shard.poll(self.id_b, self.table_b, capture_b, 2000, 2000, "b")
        self.assertEqual(view.open_floor, 1100)
        # Its next batch: checkpoint at the commit, floor at the sibling's open BEGIN.
        later = shard.poll(self.id_b, self.table_b, capture_b, 2100, 1100, "b")
        self.assertEqual([tx.commit_lsn for tx in later.committed], [2150])
        self.assertEqual(shard.subscribers[self.id_b]["covered_from"], 1100)
        # A floor below what the buffer covers still starts the table over.
        self.assertIsNone(shard.poll(self.id_b, self.table_b, capture_b, 2100, 1000, "b"))

    def test_a_table_started_over_after_a_read_began_gets_none_of_it(self):
        # What a read wrote and served for a table was decided as it went: a spilled run
        # another channel had finished was not written, its pages gone. Started over
        # before the read's end (its delete flow sent back below it, the runs reset), the
        # table was offered the page-less run, and every read of it failed (221).
        shard = _SharedCdcShard()
        capture = _capture_descriptor(self.table_a)
        shard.subscribe(self.id_a, self.table_a, capture, 6000, 6000)
        generations = {self.id_a: shard.generations.get(self.id_a, 0)}  # as the read begins
        shard.subscribe(self.id_a, self.table_a, capture, 1000, 1000)  # sent back meanwhile
        raw = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 1000},
            {
                "op": "INSERT",
                "tx_id": 7,
                "lsn": 4000,
                "table": self.table_a.identity,
                "row": {"id": 1, "value": "x"},
            },
            {"op": "COMMIT", "tx_id": 7, "lsn": 5000},
            {"op": "TIMEOUT", "lsn": 5100},
        ]
        shard.ingest(
            raw,
            {self.id_a: self.table_a},
            1,
            6000,
            1000,
            {self.id_a: capture},
            generations=generations,
        )
        self.assertEqual(list(shard.buffers.get(self.id_a, ())), [])
        self.assertIsNone(shard.snapshot(self.id_a, 1000))

    def test_the_daemon_takes_the_tables_places_before_its_read(self):
        # The generation a read is judged by is the one before the read: a table started
        # over during it is stale for it.
        shard = self._shard_with_two_tables()
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        capture = _capture_descriptor(self.table_a)
        shard.subscribe(self.id_a, self.table_a, capture, 200, 200)

        class Stop(BaseException):
            pass

        test = self

        class Reader:
            _bridge = types.SimpleNamespace(minimum_lsn=lambda: 1, current_lsn=lambda: 500)

            def _read_changes_with_reconnect(self, captures, restart, *_args, table, after=None):
                # The consumer of table a goes back below its checkpoint mid-read.
                shard.subscribe(test.id_a, test.table_a, capture, 50, 50)
                return [{"op": "TIMEOUT", "lsn": 200}]

            def close(self):
                pass

        shard.reader_factory = Reader
        seen = {}
        ingest = shard.ingest

        def recorded(*args, **kwargs):
            seen.update(kwargs.get("generations") or {})
            return ingest(*args, **kwargs)

        with (
            mock.patch.object(
                informix_module, "_shard_schema_map", return_value=(self._schema_map(), [])
            ),
            mock.patch.object(shard, "ingest", side_effect=recorded),
            mock.patch.object(shard.condition, "wait", side_effect=Stop),
            self.assertRaises(Stop),
        ):
            informix_module._run_shared_cdc_shard(shard, None)
        self.assertLess(seen[self.id_a], shard.generations[self.id_a])
        self.assertIsNone(shard.subscribers[self.id_a]["covered_from"])

    def test_a_table_started_over_while_a_read_past_was_in_flight_gets_none_of_it(self):
        # A read past ``after`` leaves out what committed at or below it. A table whose
        # consumer started it over meanwhile (its floor went back) needs those: offered the
        # rest of the read and covered by it, it never saw them again.
        shard = _SharedCdcShard()
        capture = _capture_descriptor(self.table_a)
        shard.subscribe(self.id_a, self.table_a, capture, 10, 10)
        schema_map = {self.id_a: self.table_a}
        shard.ingest(self._two_table_stream(), schema_map, 1, 106, 8)  # covered from 8
        after = shard.read_after(schema_map)
        self.assertEqual(after, 105)
        later = [
            {"op": "BEGIN", "tx_id": 3, "lsn": 107},
            {
                "op": "INSERT",
                "tx_id": 3,
                "lsn": 108,
                "table": self.table_a.identity,
                "row": {"id": 3, "value": "c"},
            },
            {"op": "COMMIT", "tx_id": 3, "lsn": 109},
            {"op": "TIMEOUT", "lsn": 110},
        ]
        # While the read is in flight, the consumer goes back to a floor its buffer lacks.
        shard.subscribe(self.id_a, self.table_a, capture, 10, 5)
        shard.ingest(later, schema_map, 1, 110, 0, {self.id_a: capture}, after=after)
        self.assertEqual(list(shard.buffers.get(self.id_a, ())), [])
        self.assertIsNone(shard.snapshot(self.id_a, 10))
        # The next read goes back to its checkpoint, transaction 1 included.
        self.assertEqual(shard.read_after(schema_map), 10)
        shard.ingest(
            self._two_table_stream() + later[:-1] + [{"op": "TIMEOUT", "lsn": 110}],
            schema_map,
            1,
            110,
            0,
            {self.id_a: capture},
            after=10,
        )
        self.assertEqual([tx.tx_id for tx in shard.snapshot(self.id_a, 10).committed], [1, 3])

    def test_a_floor_that_goes_lets_the_shard_restart_go_back_up(self):
        # The restart was only ever lowered by a subscriber: one whose floor was below the
        # log's minimum (an expired checkpoint) held it there after it was evicted, or
        # resnapshotted higher, and every read failed, for every table of the shard.
        shard = self._shard_with_two_tables()
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        self.assertEqual(shard.shared_restart, 106)
        late = Table.parse(_table(name="late"), "demo")
        capture = _capture_descriptor(late)
        shard.subscribe(late.native_identity, late, capture, 50, 40)
        self.assertEqual(shard.shared_restart, 40)
        # Resnapshotted above where the shard is, it no longer holds the shard back.
        shard.subscribe(late.native_identity, late, capture, 300, 300)
        self.assertEqual(shard.shared_restart, 106)
        shard.subscribe(late.native_identity, late, capture, 50, 40)
        self.assertEqual(shard.shared_restart, 40)
        shard.evict(late.native_identity)
        self.assertEqual(shard.shared_restart, 106)

    def test_a_table_changed_under_its_consumers_capture_leaves_the_shard_to_the_rest(self):
        # The read refused the capture a consumer still held (32), and so failed for every
        # table of the shard, every second, while that consumer, a delete reader waiting on
        # the upsert one, say, went on polling with it.
        class Stop(BaseException):
            pass

        class Reader:
            _bridge = types.SimpleNamespace(minimum_lsn=lambda: 1, current_lsn=lambda: 500)

            def _read_changes_with_reconnect(self, *_args, **_kwargs):
                raise InformixError(informix_module._m(32, shard_self.id_a))

            def close(self):
                pass

        shard_self = self
        shard = self._shard_with_two_tables()
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        shard.reader_factory = Reader
        with (
            mock.patch.object(
                informix_module, "_shard_schema_map", return_value=(self._schema_map(), [])
            ),
            mock.patch.object(informix_module.time, "sleep", side_effect=Stop),
            self.assertRaises(Stop),
        ):
            informix_module._run_shared_cdc_shard(shard, None)
        self.assertEqual(set(shard.subscribers), {self.id_b})
        capture = _capture_descriptor(self.table_a)
        # Refused while it brings that capture; taken with the one of its new schema.
        self.assertIs(shard.subscribe(self.id_a, self.table_a, capture, 0, 0), False)
        self.assertTrue(shard.subscribe(self.id_a, self.table_a, {"changed": True}, 0, 0))

    def test_a_capture_taken_while_the_refused_read_was_in_flight_is_not_refused(self):
        # The read failed on the capture it was given (32), and its consumer had already
        # taken the new schema's: that one was refused instead, for good, and the table read
        # directly until its capture changed again.
        class Stop(BaseException):
            pass

        new_capture = {"changed": True}

        class Reader:
            _bridge = types.SimpleNamespace(minimum_lsn=lambda: 1, current_lsn=lambda: 500)

            def _read_changes_with_reconnect(self, *_args, **_kwargs):
                shard.subscribe(shard_self.id_a, shard_self.table_a, new_capture, 0, 0)
                raise InformixError(informix_module._m(32, shard_self.id_a))

            def close(self):
                pass

        shard_self = self
        shard = self._shard_with_two_tables()
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        shard.reader_factory = Reader
        with (
            mock.patch.object(
                informix_module, "_shard_schema_map", return_value=(self._schema_map(), [])
            ),
            mock.patch.object(informix_module.time, "sleep", side_effect=Stop),
            self.assertRaises(Stop),
        ):
            informix_module._run_shared_cdc_shard(shard, None)
        self.assertNotIn(self.id_a, shard.refused)
        self.assertTrue(shard.subscribe(self.id_a, self.table_a, new_capture, 0, 0))

    def test_a_capture_naming_a_column_gone_leaves_the_shard_before_the_read(self):
        # A column dropped (or renamed) at the source: the shard read with the capture the
        # consumer subscribed with, which still names it, and Informix refused the capture,
        # failing the read for every table, every second, as long as the consumer brought
        # that capture. Only a schema-change error (32) was traced to its table.
        class Stop(BaseException):
            pass

        reads = []

        class Reader:
            _bridge = types.SimpleNamespace(minimum_lsn=lambda: 1, current_lsn=lambda: 500)

            def _read_changes_with_reconnect(self, captures, restart, *_args, table, after=None):
                reads.append([capture["identity"] for capture in captures])
                raise Stop

            def close(self):
                pass

        shard = self._shard_with_two_tables()
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        dropped = dataclasses.replace(
            self.table_a,
            columns=tuple(column for column in self.table_a.columns if column.name != "value"),
        )
        shard.reader_factory = Reader
        with (
            mock.patch.object(
                informix_module,
                "_shard_schema_map",
                return_value=({self.id_a: dropped, self.id_b: self.table_b}, []),
            ),
            self.assertRaises(Stop),
        ):
            informix_module._run_shared_cdc_shard(shard, None)
        self.assertEqual(reads, [[self.id_b]])
        capture = _capture_descriptor(self.table_a)
        self.assertIs(shard.subscribe(self.id_a, self.table_a, capture, 0, 0), False)
        self.assertTrue(shard.subscribe(self.id_a, dropped, _capture_descriptor(dropped), 0, 0))

    def test_a_table_subscribed_again_while_a_read_is_prepared_waits_for_the_next(self):
        # The subscribers were sampled before the catalog and log reads, and the tables to
        # read filtered after them by name alone: a table evicted and subscribed again in
        # between (a new capture, a new floor) was read with its old capture, which Informix
        # refuses for every table, and its new checkpoint pulled read_after back.
        class Stop(BaseException):
            pass

        reads = []
        shard = self._shard_with_two_tables()
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)

        def minimum():
            # Meanwhile, its consumer starts table a over below the shard's read.
            shard.evict(self.id_a)
            shard.subscribe(self.id_a, self.table_a, _capture_descriptor(self.table_a), 2, 2)
            return 1

        class Reader:
            _bridge = types.SimpleNamespace(minimum_lsn=minimum, current_lsn=lambda: 500)

            def _read_changes_with_reconnect(self, captures, restart, *_args, table, after=None):
                reads.append(([capture["identity"] for capture in captures], after))
                raise Stop

            def close(self):
                pass

        shard.reader_factory = Reader
        with (
            mock.patch.object(
                informix_module, "_shard_schema_map", return_value=(self._schema_map(), [])
            ),
            self.assertRaises(Stop),
        ):
            informix_module._run_shared_cdc_shard(shard, None)
        self.assertEqual(reads, [([self.id_b], 105)])

    def test_a_read_position_no_covered_table_holds_is_dropped(self):
        # Kept while any table was subscribed, the position the reads had left the covered
        # tables at held the restart below a newly subscribed table's floor (read again)
        # and, once the log no longer held it, fit_restart evicted that table as well.
        shard = self._shard_with_two_tables()
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        self.assertIsNotNone(shard.read_position)
        shard.evict(self.id_a)
        self.assertTrue(
            shard.subscribe(self.id_a, self.table_a, _capture_descriptor(self.table_a), 300, 300)
        )
        shard.evict(self.id_b)  # the last table a read covered

        self.assertIsNone(shard.read_position)
        self.assertEqual(shard.shared_restart, 300)
        self.assertEqual(shard.fit_restart(200, 500), 300)
        self.assertIn(self.id_a, shard.subscribers)

    def test_the_shard_daemon_reads_past_what_it_offered(self):
        class Stop(BaseException):
            pass

        reads = []

        class Reader:
            _bridge = types.SimpleNamespace(minimum_lsn=lambda: 1, current_lsn=lambda: 500)

            def _read_changes_with_reconnect(self, captures, restart, *_args, table, after=None):
                reads.append((restart, after))
                raise Stop

            def close(self):
                pass

        shard = self._shard_with_two_tables()
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        shard.shared_restart = 100  # held back by a transaction still open
        shard.reader_factory = Reader
        with (
            mock.patch.object(
                informix_module, "_shard_schema_map", return_value=(self._schema_map(), [])
            ),
            self.assertRaises(Stop),
        ):
            informix_module._run_shared_cdc_shard(shard, None)
        self.assertEqual(reads, [(100, 105)])

    def _daemon_reads(self, shard, minimum, current=500):
        # The restarts a daemon read is started at, against a log of these bounds.
        class Stop(BaseException):
            pass

        reads = []

        class Reader:
            _bridge = types.SimpleNamespace(
                minimum_lsn=lambda: minimum, current_lsn=lambda: current
            )

            def _read_changes_with_reconnect(self, captures, restart, *_args, table, after=None):
                reads.append(restart)
                raise Stop

            def close(self):
                pass

        shard.reader_factory = Reader
        with (
            mock.patch.object(
                informix_module, "_shard_schema_map", return_value=(self._schema_map(), [])
            ),
            mock.patch.object(shard.condition, "wait", side_effect=Stop),
            self.assertRaises(Stop),
        ):
            informix_module._run_shared_cdc_shard(shard, None)
        return reads

    def test_a_floor_the_log_no_longer_holds_does_not_hold_the_shard_below_it(self):
        # A consumer subscribes before its read checks its restart against the log's
        # minimum (283): its floor held the shard there, and every read failed, for every
        # table, while its flow retried. Its direct read reports it.
        shard = self._shard_with_two_tables()
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        late = Table.parse(_table(name="late"), "demo")
        shard.subscribe(late.native_identity, late, _capture_descriptor(late), 50, 40)
        self.assertEqual(shard.shared_restart, 40)

        self.assertEqual(self._daemon_reads(shard, minimum=100), [106])
        self.assertNotIn(late.native_identity, shard.subscribers)

    def test_a_shard_position_the_log_recycled_past_starts_its_tables_over(self):
        # Throttled or idle, the shard left its position behind as the log recycled past it:
        # every read was activated there and failed, for good.
        shard = self._shard_with_two_tables()
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        for identity, table in self._schema_map().items():
            shard.subscribe(identity, table, _capture_descriptor(table), 250, 250)
        self.assertEqual(shard.shared_restart, 106)

        # Evicted, not only started over: a host-shared follower kept what it held of a
        # table still subscribed and spliced it onto the restarted table's views, none of
        # the transactions open then beside it. Each consumer reads directly and joins
        # again, and the daemon reads from their floors.
        self.assertEqual(self._daemon_reads(shard, minimum=200), [])
        self.assertEqual(shard.subscribers, {})
        self.assertEqual(list(shard.buffers.get(self.id_a, ())), [])
        for identity, table in self._schema_map().items():
            shard.subscribe(identity, table, _capture_descriptor(table), 250, 250)
        self.assertIsNone(shard.snapshot(self.id_a, 250))
        self.assertEqual(self._daemon_reads(shard, minimum=200), [250])

    def test_the_last_subscriber_leaving_takes_the_shards_position_with_it(self):
        shard = self._shard_with_two_tables()
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        shard.evict(self.id_a)
        shard.evict(self.id_b)
        late = Table.parse(_table(name="late"), "demo")
        shard.subscribe(late.native_identity, late, _capture_descriptor(late), 300, 300)
        self.assertEqual(shard.shared_restart, 300)

    def test_a_read_that_brought_nothing_leaves_the_position_where_it_started(self):
        # It took the restart, which a table subscribing meanwhile had lowered to its floor:
        # that floor stayed the shard's position after the table went.
        shard = self._shard_with_two_tables()
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        late = Table.parse(_table(name="late"), "demo")
        shard.subscribe(late.native_identity, late, _capture_descriptor(late), 50, 40)
        shard.ingest([], self._schema_map(), 1, 106, 106)
        shard.evict(late.native_identity)
        self.assertEqual(shard.shared_restart, 106)

    def test_a_read_offers_its_transactions_only_to_the_tables_it_captured(self):
        # A table subscribed while a read was in flight, which the read did not capture,
        # was offered its transactions anyway: a record naming no table matched it.
        shard = self._shard_with_two_tables()
        stream = [
            {"op": "BEGIN", "tx_id": 1, "lsn": 100},
            {"op": "TRUNCATE", "tx_id": 1, "lsn": 101},
            {"op": "COMMIT", "tx_id": 1, "lsn": 102},
            {"op": "TIMEOUT", "lsn": 103},
        ]
        shard.ingest(stream, {self.id_a: self.table_a}, 1, 103, 0)
        self.assertEqual([tx.tx_id for tx in shard.buffers[self.id_a]], [1])
        self.assertEqual(list(shard.buffers.get(self.id_b, ())), [])

    def test_a_shard_buffer_is_capped_by_the_change_records_it_holds(self):
        # cdc.shared.buffer.max.records counted transactions: a slow reader's buffer of
        # large ones held many times the cap in rows before the shard stopped reading.
        class Throttled(BaseException):
            pass

        class Read(BaseException):
            pass

        def reader():
            raise Read

        shard = self._shard_with_two_tables()
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        large = informix_module.CommittedTransaction(
            9, 200, 210, 200, tuple({"op": "INSERT", "lsn": 201 + i} for i in range(5))
        )
        shard.buffers[self.id_a].append(large)
        self.assertEqual(shard.buffers[self.id_a].records, 6)
        shard.buffer_cap = 3
        shard.reader_factory = reader
        with (
            mock.patch.object(shard.condition, "wait", side_effect=Throttled),
            self.assertRaises(Throttled),
        ):
            informix_module._run_shared_cdc_shard(shard, None)
        # Taken by its reader, the buffer holds no more than the cap: the shard reads.
        shard.buffers[self.id_a].popleft()
        shard.buffers[self.id_a].popleft()
        self.assertEqual(shard.buffers[self.id_a].records, 0)
        with self.assertRaises(Read):
            informix_module._run_shared_cdc_shard(shard, None)

    def test_a_throttled_shard_sends_tables_it_holds_nothing_for_to_direct_reads(self):
        # One table's buffer at the cap stops the shard reading. The others' views, empty
        # and taken as authoritative, held a continuous flow where it was for as long as the
        # other did not take its own (a delete reader waiting on a schema change, say).
        shard = self._shard_with_two_tables()
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        shard.buffer_cap = 1

        self.assertIsNone(shard.snapshot(self.id_b, 105))
        # The table at the cap is served what it holds, and so drains it.
        self.assertEqual([tx.tx_id for tx in shard.snapshot(self.id_a, 0).committed], [1])
        shard.buffer_cap = 10
        self.assertEqual(shard.snapshot(self.id_b, 105).committed, [])

    def test_a_read_from_below_buffers_nothing_a_table_already_holds(self):
        # A read started low for a lagging table offered the others every transaction past
        # their cursors, those at or below their checkpoints too: a table nobody polled
        # for, a finished AvailableNow flow's, kept them until its place expired, and its
        # buffer could reach the cap and stop the shard.
        shard = _SharedCdcShard()
        shard.subscribe(self.id_a, self.table_a, _capture_descriptor(self.table_a), 0, 0)
        shard.subscribe(self.id_b, self.table_b, _capture_descriptor(self.table_b), 105, 105)
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        self.assertEqual([tx.tx_id for tx in shard.buffers[self.id_a]], [1])
        self.assertEqual(list(shard.buffers.get(self.id_b, ())), [])

    def test_a_shard_given_up_takes_no_subscriber_and_stops_reading(self):
        # A poll takes its process's shard under the endpoints lock and subscribes after
        # it. A lead given up in between left that subscriber on the shard given up, whose
        # thread lived on and read for it: a second session beside the new leader's.
        shard = self._shard_with_two_tables()
        shard.close()
        self.assertEqual(shard.subscribers, {})
        late = Table.parse(_table(name="late"), "demo")
        self.assertIsNone(shard.poll(late.native_identity, late, _capture_descriptor(late), 0, 0))
        shard.reader_factory = mock.Mock(side_effect=AssertionError("read after it was closed"))
        informix_module._run_shared_cdc_shard(shard, None)

    def test_a_read_that_timed_out_short_of_a_table_keeps_what_it_saw_open(self):
        # A read that stops before a table's cursor, a TIMEOUT mid-scan of a backlog
        # included, has not seen the open transaction the table's state names close: it
        # keeps that state. Taken for the table's whole view, it would say nothing is open
        # while transaction 9, which changes the table, can still commit.
        shard = _SharedCdcShard()
        shard.subscribe(self.id_a, self.table_a, _capture_descriptor(self.table_a), 0, 0)
        row = {"id": 1, "value": "a"}

        def insert(tx_id, lsn):
            return {
                "op": "INSERT",
                "tx_id": tx_id,
                "lsn": lsn,
                "table": self.table_a.identity,
                "row": row,
            }

        shard.ingest(
            [
                {"op": "BEGIN", "tx_id": 9, "lsn": 120},
                insert(9, 130),
                {"op": "BEGIN", "tx_id": 1, "lsn": 140},
                insert(1, 145),
                {"op": "COMMIT", "tx_id": 1, "lsn": 150},
                {"op": "TIMEOUT", "lsn": 160},
            ],
            {self.id_a: self.table_a},
            1,
            200,
            0,
        )
        shard.subscribe(self.id_b, self.table_b, _capture_descriptor(self.table_b), 50, 50)
        shard.ingest(
            [
                {"op": "BEGIN", "tx_id": 3, "lsn": 55},
                {
                    "op": "INSERT",
                    "tx_id": 3,
                    "lsn": 56,
                    "table": self.table_b.identity,
                    "row": {"id": 2, "value": "b"},
                },
                {"op": "COMMIT", "tx_id": 3, "lsn": 57},
                {"op": "TIMEOUT", "lsn": 58},
            ],
            {self.id_a: self.table_a, self.id_b: self.table_b},
            1,
            200,
            50,
        )

        self.assertEqual(shard.snapshot(self.id_a, 100).open_begin, 120)

    def test_a_catch_up_read_leaves_a_tables_open_floor_with_the_commits_it_holds(self):
        # A table joining below the shard's position sends it back over the backlog. Each
        # such read stopped short of the commits a covered table already held, yet replaced
        # what was open with what it saw: a commit at 150 went out beside "nothing open"
        # while the transaction begun at 120 was, and its checkpoint restarted above that
        # transaction's changes; or an old transaction still open at the catch-up read's end
        # sent its restart back below its checkpoint, by hours.
        shard = _SharedCdcShard()
        shard.subscribe(self.id_a, self.table_a, _capture_descriptor(self.table_a), 0, 0)
        row = {"id": 1, "value": "a"}

        def insert(tx_id, lsn, table):
            return {"op": "INSERT", "tx_id": tx_id, "lsn": lsn, "table": table.identity, "row": row}

        shard.ingest(
            [
                {"op": "BEGIN", "tx_id": 9, "lsn": 120},
                insert(9, 130, self.table_a),
                {"op": "BEGIN", "tx_id": 1, "lsn": 140},
                insert(1, 145, self.table_a),
                {"op": "COMMIT", "tx_id": 1, "lsn": 150},
            ],
            {self.id_a: self.table_a},
            1,
            200,
            0,
        )
        shard.subscribe(self.id_b, self.table_b, _capture_descriptor(self.table_b), 50, 50)
        for open_old in (False, True):
            with self.subTest(open_old=open_old):
                backlog = [
                    {"op": "BEGIN", "tx_id": 2, "lsn": 60},
                    insert(2, 61, self.table_b),
                    {"op": "COMMIT", "tx_id": 2, "lsn": 70},
                ]
                if open_old:
                    backlog.insert(0, {"op": "BEGIN", "tx_id": 3, "lsn": 55})
                shard.ingest(backlog, self._schema_map(), 1, 200, 50)
                view = shard.snapshot(self.id_a, 0)
                self.assertEqual([tx.commit_lsn for tx in view.committed], [150])
                self.assertEqual((view.open_begin, view.open_floor), (120, 120))

    def test_a_table_started_over_keeps_nothing_it_saw_open_before(self):
        # A table started over (its capture changed, or its checkpoint went back) dropped its
        # buffer and cursor but kept what the reads before had seen open for it, for its
        # views until a read with a position replaced it.
        shard = _SharedCdcShard()
        capture = _capture_descriptor(self.table_a)
        shard.subscribe(self.id_a, self.table_a, capture, 0, 0)
        shard.ingest(
            [
                {"op": "BEGIN", "tx_id": 9, "lsn": 120},
                {
                    "op": "INSERT",
                    "tx_id": 9,
                    "lsn": 130,
                    "table": self.table_a.identity,
                    "row": {"id": 1, "value": "a"},
                },
            ],
            {self.id_a: self.table_a},
            1,
            200,
            0,
        )
        self.assertEqual(shard.open_begins[self.id_a], 120)
        for restart in ("checkpoint", "capture"):
            with self.subTest(restart=restart):
                shard.open_begins[self.id_a] = shard.open_floors[self.id_a] = 120
                if restart == "checkpoint":
                    shard.subscribe(self.id_a, self.table_a, capture, -1, 0)
                else:
                    shard.subscribe(self.id_a, self.table_a, {**capture, "columns": ["id"]}, 0, 0)
                self.assertNotIn(self.id_a, shard.open_begins)
                self.assertNotIn(self.id_a, shard.open_floors)

    def test_a_consumer_past_the_shards_reach_reads_directly(self):
        # A consumer that a direct read took past the shard's last read, on the page the
        # shard was idle on, got that read's view: empty and caught up, and an AvailableNow
        # update took it for the end of the log and stopped short of the commits between.
        shard = _SharedCdcShard()
        shard.subscribe(self.id_a, self.table_a, _capture_descriptor(self.table_a), 0, 0)
        shard.ingest([{"op": "TIMEOUT", "lsn": 17000}], {self.id_a: self.table_a}, 1, 20480, 0)
        self.assertTrue(shard.caught_up)

        self.assertIsNotNone(shard.snapshot(self.id_a, 16000))
        self.assertIsNotNone(shard.snapshot(self.id_a, 17000))
        self.assertIsNone(shard.snapshot(self.id_a, 18000))

    def test_a_consumer_past_the_shards_latest_read_reads_directly(self):
        # How far an earlier read examined a table is not the latest read's reach: a table
        # joining below pulled the shard's read back, that read went nowhere, and its view,
        # empty and caught up, was served to a consumer past it, which took it for the end
        # of the log and ended an AvailableNow update short of its commits.
        shard = self._shard_with_two_tables()
        row = {"id": 1, "value": "a"}
        shard.ingest(
            [
                {"op": "BEGIN", "tx_id": 1, "lsn": 140},
                {
                    "op": "INSERT",
                    "tx_id": 1,
                    "lsn": 145,
                    "table": self.table_a.identity,
                    "row": row,
                },
                {"op": "COMMIT", "tx_id": 1, "lsn": 150},
                {"op": "TIMEOUT", "lsn": 160},
            ],
            self._schema_map(),
            1,
            200,
            0,
        )
        self.assertIsNotNone(shard.snapshot(self.id_a, 150))
        shard.ingest([{"op": "TIMEOUT", "lsn": 50}], self._schema_map(), 1, 300, 50)

        self.assertIsNone(shard.snapshot(self.id_a, 150))

    def _shard_with_two_tables(self):
        shard = _SharedCdcShard()
        shard.subscribe(self.id_a, self.table_a, _capture_descriptor(self.table_a), 0, 0)
        shard.subscribe(self.id_b, self.table_b, _capture_descriptor(self.table_b), 0, 0)
        return shard

    def _two_table_stream(self):
        return [
            {"op": "BEGIN", "tx_id": 1, "lsn": 100},
            {
                "op": "INSERT",
                "tx_id": 1,
                "lsn": 101,
                "table": self.table_a.identity,
                "row": {"id": 1, "value": "a"},
            },
            {"op": "COMMIT", "tx_id": 1, "lsn": 102},
            {"op": "BEGIN", "tx_id": 2, "lsn": 103},
            {
                "op": "INSERT",
                "tx_id": 2,
                "lsn": 104,
                "table": self.table_b.identity,
                "row": {"id": 9, "value": "z"},
            },
            {"op": "COMMIT", "tx_id": 2, "lsn": 105},
            {"op": "TIMEOUT", "lsn": 106},
        ]

    def _schema_map(self):
        return {self.id_a: self.table_a, self.id_b: self.table_b}

    def test_multiplexes_two_tables_to_their_own_buffers(self):
        shard = self._shard_with_two_tables()
        caught_up = shard.ingest(
            self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106
        )
        self.assertTrue(caught_up)
        view_a = shard.snapshot(self.id_a, 0)
        view_b = shard.snapshot(self.id_b, 0)
        self.assertEqual([tx.tx_id for tx in view_a.committed], [1])
        self.assertEqual([tx.tx_id for tx in view_b.committed], [2])
        self.assertTrue(view_a.caught_up)
        self.assertEqual((view_a.min_lsn, view_a.current_lsn), (1, 106))

    def test_an_open_spilled_transaction_holds_its_tables_open_begin(self):
        # A transaction spilled and still open when the read ends has no change records in
        # memory; its table still reports the BEGIN as open, so a replay bounded above the
        # BEGIN stays short of it. The other table has nothing open.
        capture = _capture_descriptor(self.table_b)
        spill = informix_module._CdcSpill(
            2,
            lambda *args: None,
            lambda *args: None,
            {self.table_b.identity: "layout"},
            "scope",
            {self.table_b.identity: self.id_b},
        )
        changes = [
            {"op": "INSERT", "tx_id": 3, "lsn": 101 + i, "label": 1, "row": {"id": i}}
            for i in range(3)
        ]
        records = _spill_poll(
            [{"op": "BEGIN", "tx_id": 3, "lsn": 100}, *changes, {"op": "TIMEOUT", "lsn": 120}],
            [capture],
            spill,
        )
        shard = self._shard_with_two_tables()
        shard.ingest(records, self._schema_map(), 1, 120, 0)
        self.assertEqual(shard.open_begins, {self.id_a: None, self.id_b: 100})

    def test_a_spilled_transaction_reaches_its_table_and_crosses_the_host_socket(self):
        # A transaction whose changes all went to staged pages has no change records, only
        # a SPILLED record per table: the shard still delivers it to that table alone, and
        # a host-shared view carries the SPILLED records to the follower.
        shard = self._shard_with_two_tables()
        spilled = {
            "op": "SPILLED",
            "tx_id": 3,
            "lsn": 108,
            "table": self.table_b.identity,
            "pipeline_scope": "scope",
            "run": "layout-107-3",
            "pages": 2,
            "discarded": [],
        }
        stream = self._two_table_stream()[:-1] + [
            {"op": "BEGIN", "tx_id": 3, "lsn": 107},
            spilled,
            {"op": "COMMIT", "tx_id": 3, "lsn": 109},
            {"op": "TIMEOUT", "lsn": 110},
        ]
        shard.ingest(stream, self._schema_map(), 1, 110, 0)
        view_a, view_b = shard.snapshot(self.id_a, 0), shard.snapshot(self.id_b, 0)
        self.assertEqual([tx.tx_id for tx in view_a.committed], [1])
        self.assertEqual([tx.tx_id for tx in view_b.committed], [2, 3])
        self.assertEqual(view_b.committed[-1].records, ())
        self.assertEqual(view_b.committed[-1].spilled[0]["run"], "layout-107-3")
        wired = informix_module._unwire_view(
            pickle.loads(pickle.dumps(informix_module._wire_view(view_b)))
        )
        self.assertEqual(
            [tx.spilled for tx in wired.committed], [tx.spilled for tx in view_b.committed]
        )

    def test_a_view_names_where_the_idle_read_it_comes_from_started(self):
        # A bounded read tells a scan stopped short from the log reader's end by where the
        # shard's idle read started; a read that did not go idle names no start.
        shard = self._shard_with_two_tables()
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        self.assertEqual(shard.snapshot(self.id_a, 0).read_start_lsn, 0)
        busy = [record for record in self._two_table_stream() if record["op"] != "TIMEOUT"]
        shard.ingest(busy, self._schema_map(), 1, 106, 105)
        view = shard.snapshot(self.id_a, 0)
        self.assertFalse(view.caught_up)
        self.assertIsNone(view.read_start_lsn)
        shard.ingest([{"op": "TIMEOUT", "lsn": 106}], self._schema_map(), 1, 106, 106)
        self.assertEqual(shard.snapshot(self.id_a, 0).read_start_lsn, 106)

    def test_an_idle_read_held_below_its_start_resumes_from_its_start(self):
        # On a quiet log Informix reports an idle read's TIMEOUT position held back, below
        # where the read started. The read delivered nothing short of its start, so the next
        # one resumes there rather than re-reading the log in between (and swinging back
        # and forth between the two positions as a commit in between moves it on again).
        shard = self._shard_with_two_tables()
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        self.assertEqual(shard.shared_restart, 106)

        shard.ingest([{"op": "TIMEOUT", "lsn": 80}], self._schema_map(), 1, 106, 106)

        self.assertEqual(shard.shared_restart, 106)
        view = shard.snapshot(self.id_a, 102)
        self.assertEqual((view.reached_lsn, view.read_start_lsn), (80, 106))

    def test_a_second_layout_of_a_table_does_not_take_over_its_shard_entry(self):
        # Two flows can read one source table under different options (a row_filter, say)
        # with the same capture. The shard keeps the first one's table, buffer and coverage:
        # the second one reads directly, rather than each re-subscribing over the other and
        # both losing the view (and the one behind resetting the buffer every time).
        shard = self._shard_with_two_tables()
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        filtered = dataclasses.replace(self.table_a, row_filter="id > 1")
        self.assertNotEqual(_schema_fingerprint(filtered), _schema_fingerprint(self.table_a))

        shard.subscribe(self.id_a, filtered, _capture_descriptor(self.table_a), 102, 102)

        self.assertIs(shard.subscribers[self.id_a]["table"], self.table_a)
        view = shard.snapshot(self.id_a, 0)
        self.assertEqual([tx.tx_id for tx in view.committed], [1])
        self.assertEqual(view.fingerprint, _schema_fingerprint(self.table_a))

    def test_a_second_column_selection_of_a_table_does_not_take_over_its_shard_entry(self):
        # Two flows of one pipeline can read a table with different include_columns or
        # exclude_columns, so with different captures. That looked like a schema change:
        # each flow's poll dropped the other's buffer and coverage, and neither was ever
        # served by the shard. The shard keeps the first one's, and the other reads
        # directly; a real schema change of the first flow still starts the table over.
        shard = self._shard_with_two_tables()
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        narrowed = informix_module._apply_column_selection(self.table_a, ("include", ("id",)))
        self.assertNotEqual(_capture_descriptor(narrowed), _capture_descriptor(self.table_a))

        for _poll in range(3):
            shard.subscribe(self.id_a, narrowed, _capture_descriptor(narrowed), 0, 0)
            shard.subscribe(self.id_a, self.table_a, _capture_descriptor(self.table_a), 0, 0)

        self.assertIs(shard.subscribers[self.id_a]["table"], self.table_a)
        self.assertEqual(len(shard.buffers[self.id_a]), 1)
        view = shard.snapshot(self.id_a, 0)
        self.assertEqual([tx.tx_id for tx in view.committed], [1])
        self.assertEqual(view.fingerprint, _schema_fingerprint(self.table_a))
        # The table itself changing, under the same selection, is still taken as that.
        changed = dataclasses.replace(self.table_a, columns=self.table_a.columns[:1])
        shard.subscribe(self.id_a, changed, _capture_descriptor(changed), 0, 0)
        self.assertIs(shard.subscribers[self.id_a]["table"], changed)
        self.assertFalse(shard.buffers.get(self.id_a))

    def test_per_table_cursor_blocks_reread_duplicates(self):
        shard = self._shard_with_two_tables()
        stream = self._two_table_stream()
        shard.ingest(stream, self._schema_map(), 1, 106, 0)
        shard.ingest(stream, self._schema_map(), 1, 106, 0)  # daemon re-reads from the floor
        self.assertEqual(len(shard.buffers[self.id_a]), 1)
        self.assertEqual(len(shard.buffers[self.id_b]), 1)

    def test_snapshot_peeks_without_removing_until_checkpoint_advances(self):
        shard = self._shard_with_two_tables()
        shard.ingest(self._two_table_stream(), self._schema_map(), 1, 106, 0, safe_restart=106)
        self.assertEqual([tx.tx_id for tx in shard.snapshot(self.id_a, 0).committed], [1])
        # A second poll at the same checkpoint still sees the un-consumed transaction.
        self.assertEqual([tx.tx_id for tx in shard.snapshot(self.id_a, 0).committed], [1])
        # Once the checkpoint passes its commit LSN it is trimmed.
        self.assertEqual(shard.snapshot(self.id_a, 102).committed, [])

    def test_late_subscriber_receives_history_without_duplicating_others(self):
        shard = _SharedCdcShard()
        shard.subscribe(self.id_a, self.table_a, _capture_descriptor(self.table_a), 0, 0)
        stream = self._two_table_stream()
        shard.ingest(stream, {self.id_a: self.table_a}, 1, 106, 0)
        # B subscribes late; the daemon re-reads the log and B must get its history
        # while A is not re-delivered.
        shard.subscribe(self.id_b, self.table_b, _capture_descriptor(self.table_b), 0, 0)
        shard.ingest(stream, self._schema_map(), 1, 106, 0)
        self.assertEqual([tx.tx_id for tx in shard.buffers[self.id_b]], [2])
        self.assertEqual(len(shard.buffers[self.id_a]), 1)

    def test_per_table_open_begin_isolates_tables(self):
        shard = self._shard_with_two_tables()
        stream = [
            {"op": "BEGIN", "tx_id": 3, "lsn": 200},
            {
                "op": "INSERT",
                "tx_id": 3,
                "lsn": 201,
                "table": self.table_a.identity,
                "row": {"id": 2, "value": "b"},
            },
        ]  # opened, not committed
        caught_up = shard.ingest(stream, self._schema_map(), 1, 201, 0, safe_restart=205)
        self.assertFalse(caught_up)
        self.assertEqual(shard.snapshot(self.id_a, 0).open_begin, 200)
        self.assertIsNone(shard.snapshot(self.id_b, 0).open_begin)
        self.assertEqual(shard.shared_restart, 200)  # resume from the open BEGIN

    def test_subscribe_lowers_shared_restart_to_admit_history(self):
        shard = _SharedCdcShard()
        shard.subscribe(self.id_a, self.table_a, _capture_descriptor(self.table_a), 0, 50)
        self.assertEqual(shard.shared_restart, 50)
        shard.subscribe(self.id_b, self.table_b, _capture_descriptor(self.table_b), 0, 30)
        self.assertEqual(shard.shared_restart, 30)

    def test_snapshot_is_none_until_daemon_publishes(self):
        shard = self._shard_with_two_tables()
        self.assertIsNone(shard.snapshot(self.id_a, 0))

    def _tx(self, tx_id, begin, table, commit):
        return [
            {"op": "BEGIN", "tx_id": tx_id, "lsn": begin},
            {
                "op": "INSERT",
                "tx_id": tx_id,
                "lsn": begin + 1,
                "table": table.identity,
                "row": {"id": tx_id, "value": "x"},
            },
            {"op": "COMMIT", "tx_id": tx_id, "lsn": commit},
        ]

    def test_ingest_keeps_the_floor_of_a_subscriber_that_joined_mid_read(self):
        # Regression: A is subscribed at floor 800 and the daemon activates a read at
        # 800 capturing only A. While that read is in flight B subscribes with floor
        # 600 (its checkpoint), which lowers shared_restart to 600. ingest() used to
        # overwrite shared_restart with the read's own end (900), so the daemon's next
        # activation skipped B's log in (600, 900) forever -- and B's first view then
        # advanced its checkpoint straight past that gap.
        shard = _SharedCdcShard()
        shard.subscribe(self.id_a, self.table_a, _capture_descriptor(self.table_a), 0, 800)
        read_start = shard.shared_restart  # what the in-flight read was activated at
        shard.subscribe(self.id_b, self.table_b, _capture_descriptor(self.table_b), 600, 600)
        self.assertEqual(shard.shared_restart, 600)

        raw = self._tx(1, 810, self.table_a, 850) + self._tx(2, 860, self.table_a, 900)
        raw.append({"op": "TIMEOUT", "lsn": 901})
        shard.ingest(raw, {self.id_a: self.table_a}, 1, 901, read_start)

        # The floor B lowered survives the read that did not cover B.
        self.assertEqual(shard.shared_restart, 600)
        # A was covered by a read activated at its floor: its view is authoritative.
        self.assertEqual([tx.tx_id for tx in shard.snapshot(self.id_a, 0).committed], [1, 2])
        # B is not covered yet, so no view: the consumer stays on direct reads instead
        # of trusting a buffer that never saw (600, 900).
        self.assertIsNone(shard.snapshot(self.id_b, 600))

        # The next daemon read activates at the clamped floor and captures both tables;
        # B's history is delivered and only then does B get a view.
        raw = self._tx(3, 610, self.table_b, 700) + self._tx(1, 810, self.table_a, 850)
        raw += self._tx(2, 860, self.table_a, 900) + [{"op": "TIMEOUT", "lsn": 901}]
        shard.ingest(raw, self._schema_map(), 1, 901, shard.shared_restart, safe_restart=901)
        self.assertEqual([tx.tx_id for tx in shard.snapshot(self.id_b, 600).committed], [3])
        # A's already-delivered transactions were not re-delivered.
        self.assertEqual([tx.tx_id for tx in shard.snapshot(self.id_a, 0).committed], [1, 2])
        # Idle with nothing open, so the next read resumes where the log reader stopped.
        self.assertEqual(shard.shared_restart, 901)

    def test_an_idle_read_resumes_where_the_log_reader_stopped(self):
        shard = _SharedCdcShard()
        shard.subscribe(self.id_a, self.table_a, _capture_descriptor(self.table_a), 500, 500)
        shard.ingest(
            [{"op": "TIMEOUT", "lsn": 700}],
            {self.id_a: self.table_a},
            1,
            900,
            500,
            safe_restart=700,
        )
        # Nothing open: the next read starts at 700 rather than rescanning from 500, and
        # consumers learn the log reader is only at 700 of the current 900.
        self.assertEqual(shard.shared_restart, 700)
        self.assertEqual(shard.snapshot(self.id_a, 500).reached_lsn, 700)

        open_tx = [
            {"op": "BEGIN", "tx_id": 4, "lsn": 710, "table": self.table_a.identity},
            {"op": "TIMEOUT", "lsn": 800},
        ]
        shard.ingest(open_tx, {self.id_a: self.table_a}, 1, 900, 700, safe_restart=800)
        self.assertEqual(shard.shared_restart, 710)  # back to the open BEGIN
        self.assertIsNone(shard.snapshot(self.id_a, 500).reached_lsn)

    def test_snapshot_is_none_until_a_read_activated_at_or_below_the_floor_covers_it(self):
        shard = _SharedCdcShard()
        shard.subscribe(self.id_a, self.table_a, _capture_descriptor(self.table_a), 500, 500)
        # A read that captured A but was activated above A's floor does not cover it.
        shard.ingest([{"op": "TIMEOUT", "lsn": 700}], {self.id_a: self.table_a}, 1, 700, 650)
        self.assertIsNone(shard.snapshot(self.id_a, 500))
        self.assertEqual(shard.shared_restart, 500)  # clamped back to the uncovered floor
        shard.ingest([{"op": "TIMEOUT", "lsn": 701}], {self.id_a: self.table_a}, 1, 701, 500)
        self.assertIsNotNone(shard.snapshot(self.id_a, 500))

    def test_a_checkpoint_moved_back_starts_the_table_over(self):
        # The buffer drops what a consumer has consumed and the cursor keeps a re-read from
        # landing twice. A consumer back at an earlier checkpoint needs those transactions
        # again, so it reads directly until the shard has re-read the table from its floor,
        # and then its view has them.
        shard = _SharedCdcShard()
        capture = _capture_descriptor(self.table_a)
        stream = self._two_table_stream()  # table a's only transaction commits at 102
        shard.subscribe(self.id_a, self.table_a, capture, 0, 0)
        shard.ingest(stream, {self.id_a: self.table_a}, 1, 106, 0)
        shard.subscribe(self.id_a, self.table_a, capture, 102, 102)
        self.assertEqual(shard.snapshot(self.id_a, 102).committed, [])

        shard.subscribe(self.id_a, self.table_a, capture, 0, 0)

        self.assertIsNone(shard.snapshot(self.id_a, 0))
        self.assertEqual(shard.shared_restart, 0)
        shard.ingest(stream, {self.id_a: self.table_a}, 1, 106, 0)
        self.assertEqual([tx.tx_id for tx in shard.snapshot(self.id_a, 0).committed], [1])

    def _table_a_tx(self, tx_id, lsn):
        # One transaction on table a: BEGIN at lsn, its insert, COMMIT at lsn + 2.
        return [
            {"op": "BEGIN", "tx_id": tx_id, "lsn": lsn},
            {
                "op": "INSERT",
                "tx_id": tx_id,
                "lsn": lsn + 1,
                "table": self.table_a.identity,
                "row": {"id": tx_id, "value": "a"},
            },
            {"op": "COMMIT", "tx_id": tx_id, "lsn": lsn + 2},
        ]

    def test_a_read_in_flight_when_a_table_starts_over_leaves_it_alone(self):
        # A read activated above the floor of a table that started over while it ran cannot
        # cover that table. Delivering it the read's transactions would move its cursor past
        # the older ones the covering read from its floor then brings, and lose them.
        shard = _SharedCdcShard()
        capture = _capture_descriptor(self.table_a)
        tables = {self.id_a: self.table_a}
        shard.subscribe(self.id_a, self.table_a, capture, 0, 0)
        shard.ingest(self._table_a_tx(1, 100) + [{"op": "TIMEOUT", "lsn": 110}], tables, 1, 110, 0)
        shard.subscribe(self.id_a, self.table_a, capture, 102, 102)
        shard.subscribe(self.id_a, self.table_a, capture, 0, 0)  # starts over mid-read

        shard.ingest(
            self._table_a_tx(3, 300) + [{"op": "TIMEOUT", "lsn": 310}], tables, 1, 310, 200
        )

        self.assertIsNone(shard.snapshot(self.id_a, 0))
        covering = self._table_a_tx(1, 100) + self._table_a_tx(3, 300)
        shard.ingest(covering + [{"op": "TIMEOUT", "lsn": 310}], tables, 1, 310, 0)
        self.assertEqual([tx.tx_id for tx in shard.snapshot(self.id_a, 0).committed], [1, 3])

    def test_a_floor_moved_back_starts_the_table_over(self):
        # An open transaction older than the consumer's floor may never have been
        # assembled, and the cursor would skip it once a read from the lower floor does.
        shard = _SharedCdcShard()
        capture = _capture_descriptor(self.table_a)
        shard.subscribe(self.id_a, self.table_a, capture, 102, 102)
        shard.ingest(self._table_a_tx(3, 300), {self.id_a: self.table_a}, 1, 310, 102)
        self.assertIsNotNone(shard.snapshot(self.id_a, 102))

        shard.subscribe(self.id_a, self.table_a, capture, 102, 50)

        self.assertIsNone(shard.snapshot(self.id_a, 102))
        self.assertEqual(shard.shared_restart, 50)
        # The read from the lower floor assembles transaction 2, begun at 60 and committed
        # at 250, below the cursor transaction 3 left; the consumer must get it.
        older = [
            {"op": "BEGIN", "tx_id": 2, "lsn": 60},
            {
                "op": "INSERT",
                "tx_id": 2,
                "lsn": 61,
                "table": self.table_a.identity,
                "row": {"id": 2, "value": "a"},
            },
            {"op": "COMMIT", "tx_id": 2, "lsn": 250},
        ]
        shard.ingest(older + self._table_a_tx(3, 300), {self.id_a: self.table_a}, 1, 310, 50)
        self.assertEqual([tx.tx_id for tx in shard.snapshot(self.id_a, 102).committed], [2, 3])

    def test_a_view_reports_a_log_position_no_older_than_its_commits(self):
        # The daemon samples current_lsn before its read, which can commit into the next
        # logical log. A consumer that took those commits must not read as being ahead of
        # the log (a false reinitialized-log failure), and one that moved past the shard by
        # a direct read gets no view at all.
        shard = _SharedCdcShard()
        shard.subscribe(self.id_a, self.table_a, _capture_descriptor(self.table_a), 0, 0)
        sampled, begin = (1 << 32) | 50, (2 << 32) | 10
        raw = self._table_a_tx(1, begin) + [{"op": "TIMEOUT", "lsn": begin + 5}]
        shard.ingest(raw, {self.id_a: self.table_a}, 1, sampled, 0)

        view = shard.snapshot(self.id_a, 0)

        self.assertEqual(view.current_lsn, begin + 5)
        self.assertIsNone(shard.snapshot(self.id_a, begin + 100))

    def test_a_resubscribe_trims_what_the_consumer_has_consumed(self):
        # A consumer on direct reads (here the shard is not ready) gets no view, so only its
        # re-subscribes trim its buffer; a full buffer would otherwise stop the shard reading.
        shard = _SharedCdcShard()
        capture = _capture_descriptor(self.table_a)
        shard.subscribe(self.id_a, self.table_a, capture, 0, 0)
        shard.ingest(self._two_table_stream(), {self.id_a: self.table_a}, 1, 106, 0)
        shard.mark_unready()

        shard.subscribe(self.id_a, self.table_a, capture, 102, 102)

        self.assertIsNone(shard.snapshot(self.id_a, 102))
        self.assertEqual(list(shard.buffers[self.id_a]), [])

    def _widened_capture(self):
        # The capture after the table gained a column.
        capture = _capture_descriptor(self.table_a)
        return {**capture, "columns": [*capture["columns"], "added"]}

    def test_a_new_capture_drops_what_the_old_one_buffered(self):
        # Transactions buffered under the old capture lack the new column. A consumer that
        # re-subscribes with the new capture must not be served them: the table is
        # re-read from its floor under the new capture before it gets a view again.
        shard = _SharedCdcShard()
        shard.subscribe(self.id_a, self.table_a, _capture_descriptor(self.table_a), 0, 0)
        shard.ingest(self._two_table_stream(), {self.id_a: self.table_a}, 1, 106, 0)
        self.assertEqual([tx.tx_id for tx in shard.snapshot(self.id_a, 0).committed], [1])
        shard.catalog.next_check = 60.0

        widened = self._widened_capture()
        shard.subscribe(self.id_a, self.table_a, widened, 0, 0)

        self.assertIsNone(shard.snapshot(self.id_a, 0))
        self.assertEqual((list(shard.buffers[self.id_a]), shard.shared_restart), ([], 0))
        self.assertEqual(shard.catalog.next_check, 0.0)  # its catalog entry is read next
        shard.ingest(
            self._two_table_stream(), {self.id_a: self.table_a}, 1, 106, 0, {self.id_a: widened}
        )
        self.assertEqual([tx.tx_id for tx in shard.snapshot(self.id_a, 0).committed], [1])

    def test_a_read_under_a_replaced_capture_buffers_nothing(self):
        # A read that started under the old capture and finishes after the consumer
        # re-subscribed with a new one neither buffers for it nor covers it.
        shard = _SharedCdcShard()
        old = _capture_descriptor(self.table_a)
        shard.subscribe(self.id_a, self.table_a, old, 0, 0)
        shard.subscribe(self.id_a, self.table_a, self._widened_capture(), 0, 0)

        shard.ingest(
            self._two_table_stream(), {self.id_a: self.table_a}, 1, 106, 0, {self.id_a: old}
        )

        self.assertEqual(list(shard.buffers[self.id_a]), [])
        self.assertIsNone(shard.snapshot(self.id_a, 0))

    def test_a_ttl_evicted_subscriber_must_be_covered_again(self):
        shard = _SharedCdcShard()
        shard.subscriber_ttl = 0.0
        shard.subscribe(self.id_a, self.table_a, _capture_descriptor(self.table_a), 0, 0)
        shard.ingest([{"op": "TIMEOUT", "lsn": 10}], {self.id_a: self.table_a}, 1, 10, 0)
        self.assertIsNotNone(shard.snapshot(self.id_a, 0))
        with shard.condition:
            shard.live_subscribers()  # TTL 0 -> evicted, coverage forgotten
        shard.subscribe(self.id_a, self.table_a, _capture_descriptor(self.table_a), 0, 0)
        shard.ingest([{"op": "TIMEOUT", "lsn": 11}], {self.id_a: self.table_a}, 1, 11, 5)
        self.assertIsNone(shard.snapshot(self.id_a, 0))  # read at 5 did not cover floor 0
        self.assertEqual(shard.shared_restart, 0)

    def test_a_table_whose_options_no_longer_fit_is_left_to_direct_reads(self):
        # One table's stale rename must not take every table in the shard off shared reads.
        class Bridge:
            def get_table(self, identity):
                return _wide_table()

        fit = Table.parse(_wide_table(), "demo")
        unfit = dataclasses.replace(fit, column_renames=(("gone", "label"),))
        with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
            schema_map, dropped = informix_module._shard_schema_map(
                Bridge(), [("app.a", unfit), ("app.b", fit)]
            )
        self.assertEqual((list(schema_map), dropped), (["app.b"], ["app.a"]))
        self.assertIn("app.a", logs.output[0])
        shard = _SharedCdcShard()
        shard.subscribe("app.a", unfit, {"capture": 1}, 0, 10)
        shard.subscribe("app.b", fit, {"capture": 2}, 0, 20)
        shard.evict("app.a")
        self.assertEqual(list(shard.subscribers), ["app.b"])
        self.assertNotIn("app.a", shard.buffers)


class ShardReadPositionTests(unittest.TestCase):
    """What a read leaves behind for the restart, the views and the tables it refused."""

    @staticmethod
    def _tables():
        return Table.parse(_table(name="orders"), "demo"), Table.parse(_table(name="audit"), "demo")

    def _started_over_during_a_read(self):
        # Table a, alone at floor 500, is read from 500; meanwhile its consumer starts it over
        # at 800 with a new capture, and the read ends at 600 with a stale for it.
        table, _ = self._tables()
        identity, old = table.native_identity, _capture_descriptor(table)
        shard = _SharedCdcShard()
        self.assertTrue(shard.subscribe(identity, table, old, 500, 500, "o"))
        sampled = shard.generations.get(identity, 0)
        self.assertTrue(shard.subscribe(identity, table, {"changed": True}, 800, 800, "o"))
        shard.ingest(
            [{"op": "TIMEOUT", "lsn": 600}],
            {identity: table},
            1,
            650,
            500,
            captures={identity: old},
            generations={identity: sampled},
        )
        return shard, identity

    def test_a_read_no_covered_table_took_leaves_no_position(self):
        # The read set its position and the restart from it whatever it covered: the next
        # read began at 600 with the new capture, and once the log no longer held 600 every
        # table was evicted, the one at 800 too.
        shard, identity = self._started_over_during_a_read()
        self.assertIsNone(shard.read_position)
        self.assertEqual(shard.shared_restart, 800)
        self.assertEqual(shard.fit_restart(750, 800), 800)
        self.assertIn(identity, shard.subscribers)

    def _read_with_a_transaction_open(self, current_lsn):
        table_a, table_b = self._tables()
        shard = _SharedCdcShard()
        for table in (table_a, table_b):
            shard.subscribe(table.native_identity, table, _capture_descriptor(table), 0, 0)
        raw = [
            {"op": "BEGIN", "tx_id": 2, "lsn": 900},
            {
                "op": "INSERT",
                "tx_id": 2,
                "lsn": 901,
                "table": table_b.identity,
                "row": {"id": 9, "value": "z"},
            },
            {"op": "BEGIN", "tx_id": 1, "lsn": 995},
            {
                "op": "INSERT",
                "tx_id": 1,
                "lsn": 999,
                "table": table_a.identity,
                "row": {"id": 1, "value": "a"},
            },
            {"op": "COMMIT", "tx_id": 1, "lsn": 1000},
            {"op": "TIMEOUT", "lsn": 1100},
        ]
        schema_map = {table.native_identity: table for table in (table_a, table_b)}
        shard.ingest(raw, schema_map, 1, current_lsn, 0)
        return shard, table_a

    def test_a_quiet_table_has_a_view_while_another_tables_transaction_is_open(self):
        # The open transaction pins the read position to its BEGIN (900), which the view's
        # check took for how far the read went: a table caught up at 1000 read directly, a
        # CDC session of its own each batch, for as long as that transaction stayed open.
        shard, table_a = self._read_with_a_transaction_open(current_lsn=1100)
        view = shard.snapshot(table_a.native_identity, 1000)
        self.assertIsNotNone(view)
        self.assertEqual(view.committed, [])
        # Past where the read went (a direct read took it there), still none.
        shard, table_a = self._read_with_a_transaction_open(current_lsn=1300)
        self.assertIsNone(shard.snapshot(table_a.native_identity, 1200))

    def _refused_by(self, error_text):
        table_a, table_b = self._tables()
        shard = _SharedCdcShard()
        for table in (table_a, table_b):
            shard.subscribe(table.native_identity, table, _capture_descriptor(table), 0, 0)
        schema_map = {table.native_identity: table for table in (table_a, table_b)}
        shard.ingest(
            [
                {"op": "BEGIN", "tx_id": 1, "lsn": 100},
                {"op": "COMMIT", "tx_id": 1, "lsn": 102},
                {"op": "TIMEOUT", "lsn": 106},
            ],
            schema_map,
            1,
            106,
            0,
            safe_restart=106,
        )

        class Stop(BaseException):
            pass

        class Reader:
            _bridge = types.SimpleNamespace(minimum_lsn=lambda: 1, current_lsn=lambda: 500)

            def _read_changes_with_reconnect(self, *_args, **_kwargs):
                raise InformixError(error_text)

            def close(self):
                pass

        shard.reader_factory = Reader
        with (
            mock.patch.object(
                informix_module, "_shard_schema_map", return_value=(dict(schema_map), [])
            ),
            mock.patch.object(informix_module.time, "sleep", side_effect=Stop),
            self.assertRaises(Stop),
        ):
            informix_module._run_shared_cdc_shard(shard, None)
        return set(shard.subscribers), (table_a.native_identity, table_b.native_identity)

    def test_a_tables_metadata_error_leaves_that_table_to_its_direct_read(self):
        # 56 and 57 name a capture label, not a table: neither was traced to its table,
        # which stayed subscribed, and the shard failed every read, every second, for all.
        remaining, (a, b) = self._refused_by(informix_module._m(57, 1))
        self.assertEqual(remaining, {b})
        remaining, (a, b) = self._refused_by(informix_module._m(56, 2))
        self.assertEqual(remaining, {a})


class ShardCatalogTests(unittest.TestCase):
    """A shard's daemon re-reads its tables' catalog only when systables.version says one
    changed, checked on a timer, and reads the changed tables in one batch."""

    def setUp(self):
        self.bridge = _CatalogBridge(_catalog_table("a", 11), _catalog_table("b", 12))
        self.subscribed = {
            name: Table.parse(_catalog_table(name, tabid), "demo")
            for name, tabid in (("a", 11), ("b", 12), ("c", 13))
        }
        self.catalog = informix_module._ShardCatalog()

    def tables(self, now, *names, check_seconds=30):
        names = names or ("a", "b")
        return self.catalog.tables(
            self.bridge, [(name, self.subscribed[name]) for name in names], now, check_seconds
        )

    def test_the_first_read_describes_every_table_in_one_batch(self):
        tables = self.tables(0)

        self.assertEqual(sorted(tables), ["a", "b"])
        self.assertEqual(
            self.bridge.calls,
            [("versions", (11, 12)), ("describe", ("demo.app.a", "demo.app.b"))],
        )

    def test_a_read_before_the_next_check_touches_no_catalog(self):
        first = self.tables(0)
        self.bridge.calls.clear()

        again = self.tables(29)

        self.assertEqual(self.bridge.calls, [])
        self.assertIs(again["a"], first["a"])

    def test_a_check_with_unchanged_versions_reads_nothing_else(self):
        self.tables(0)
        self.bridge.calls.clear()

        self.tables(30)

        self.assertEqual(self.bridge.calls, [("versions", (11, 12))])

    def test_a_table_the_connector_cannot_read_leaves_the_shard_alone(self):
        # Its Table.parse failed the shard's whole read, and every table of the shard went
        # to direct reads for as long as it stayed subscribed.
        self.tables(0)
        self.bridge.tables["app.b"]["unreadable"] = "unsupported Informix column type"
        self.bridge.versions[12] = 2

        tables = self.tables(30)

        self.assertEqual(sorted(name for name, table in tables.items() if table), ["a"])

    def test_a_check_re_reads_only_the_tables_whose_version_moved(self):
        self.tables(0)
        self.bridge.calls.clear()
        self.bridge.tables["app.b"]["columns"].append({"name": "added", "type_name": "INTEGER"})
        self.bridge.versions[12] = 2

        tables = self.tables(30)

        self.assertEqual(self.bridge.calls, [("versions", (11, 12)), ("describe", ("demo.app.b",))])
        self.assertEqual([column.name for column in tables["b"].columns][-1], "added")
        self.bridge.calls.clear()
        self.tables(60)
        self.assertEqual(self.bridge.calls, [("versions", (11, 12))])

    def test_a_new_subscriber_is_read_at_once_on_its_own(self):
        self.bridge.tables["app.c"] = _catalog_table("c", 13)
        self.bridge.versions[13] = 1
        self.tables(0)
        self.bridge.calls.clear()

        tables = self.tables(5, "a", "b", "c")

        self.assertEqual(sorted(tables), ["a", "b", "c"])
        self.assertEqual(self.bridge.calls, [("versions", (13,)), ("describe", ("demo.app.c",))])

    def test_a_zero_interval_checks_before_every_read(self):
        self.tables(0, check_seconds=0)
        self.bridge.calls.clear()

        self.tables(0, check_seconds=0)

        self.assertEqual(self.bridge.calls, [("versions", (11, 12))])

    def test_a_forced_check_runs_on_the_next_read(self):
        self.tables(0)
        self.bridge.calls.clear()

        self.catalog.force_check()
        self.tables(1)

        self.assertEqual(self.bridge.calls, [("versions", (11, 12))])

    def test_a_table_no_longer_in_the_catalog_is_left_to_direct_reads(self):
        self.tables(0)
        del self.bridge.tables["app.b"]
        del self.bridge.versions[12]

        with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
            schema_map, unfit = informix_module._shard_schema_map(
                self.bridge,
                [(name, self.subscribed[name]) for name in ("a", "b")],
                self.catalog,
                30,
            )

        self.assertEqual((sorted(schema_map), unfit), (["a"], ["b"]))
        self.assertIn("no longer has it", logs.output[0])

    def test_a_renamed_table_is_read_again_under_its_name(self):
        # The table ID stays, but systables names another table: the name is read again.
        self.tables(0)
        self.bridge.calls.clear()
        self.bridge.tables["app.b"]["name"] = "renamed"

        self.tables(30)

        self.assertEqual(self.bridge.calls, [("versions", (11, 12)), ("describe", ("demo.app.b",))])

    def test_a_re_created_table_is_read_again_with_its_new_version(self):
        self.tables(0)
        self.bridge.calls.clear()
        self.bridge.tables["app.b"]["incarnation"] = "40"
        del self.bridge.versions[12]
        self.bridge.versions[40] = 1

        self.assertEqual(self.tables(30)["b"].incarnation, "40")
        # Its new table ID's version wasn't asked for, so the next check reads it again.
        self.tables(60)
        self.tables(90)

        self.assertEqual(
            self.bridge.calls,
            [
                ("versions", (11, 12)),
                ("describe", ("demo.app.b",)),
                ("versions", (11, 40)),
                ("describe", ("demo.app.b",)),
                ("versions", (11, 40)),
            ],
        )

    def test_a_bridge_without_batched_reads_re_reads_every_table_at_each_check(self):
        class Bridge:
            def __init__(self, tables):
                self.tables = tables
                self.read = []

            def get_table(self, identity):
                self.read.append(identity)
                return self.tables[identity.split(".", 1)[1]]

        self.bridge = Bridge(
            _CatalogBridge(_catalog_table("a", 11), _catalog_table("b", 12)).tables
        )
        self.tables(0)
        self.tables(10)
        self.tables(30)

        self.assertEqual(self.bridge.read, ["demo.app.a", "demo.app.b"] * 2)


class SharedCdcConsumerSeamTests(unittest.TestCase):
    """The streaming consumer reads from the shard and touches Informix for nothing."""

    def setUp(self):
        self._shared_state = tempfile.TemporaryDirectory()
        self._lakebase = _OfflineLakebase().install(self)

    def tearDown(self):
        self._shared_state.cleanup()

    def _connector(self, bridge):
        connector = InformixLakeflowConnect(
            {
                "database": "demo",
                "snapshot.staging.location": self._shared_state.name,
                "lakebase.password": "test-state-password",
                "cdc.shared.session": "process",
                # The shard's captures here are UTF-8 (_capture_descriptor's default).
                "DB_LOCALE": "en_US.utf8",
            }
        )
        connector.set_registration_scope(hashlib.sha256(b"shared").hexdigest()[:32])
        connector._bridge_instance = bridge
        return connector

    def test_shared_stream_read_uses_shard_and_skips_bridge(self):
        class _RecordingBridge(FakeBridge):
            def __init__(self):
                super().__init__()
                self.calls = []

            def get_table(self, identity):
                self.calls.append("get_table")
                return super().get_table(identity)

            def minimum_lsn(self):
                self.calls.append("minimum_lsn")
                return super().minimum_lsn()

            def current_lsn(self):
                self.calls.append("current_lsn")
                return super().current_lsn()

            def read_changes(self, *args, **kwargs):
                self.calls.append("read_changes")
                return super().read_changes(*args, **kwargs)

        bridge = _RecordingBridge()
        connector = self._connector(bridge)
        table = Table.parse(_table(), "demo")
        identity = table.native_identity

        shard = _SharedCdcShard()
        shard.subscribe(identity, table, _capture_descriptor(table), 0, 0)
        shard.ingest(
            [
                {"op": "BEGIN", "tx_id": 5, "lsn": 100},
                {
                    "op": "INSERT",
                    "tx_id": 5,
                    "lsn": 101,
                    "table": table.identity,
                    "row": {"id": 7, "value": "g"},
                },
                {"op": "COMMIT", "tx_id": 5, "lsn": 102},
                {"op": "TIMEOUT", "lsn": 103},
            ],
            {identity: table},
            1,
            103,
            0,
        )

        with mock.patch.object(informix_module, "_shared_cdc_shard", lambda *a, **k: shard):
            rows, _offset = connector._read_stream(table, _stream_offset(), {}, deletes=False)
        rows = list(rows)

        self.assertEqual([row["id"] for row in rows], [7])
        # Steady-state shared read: the consumer sourced schema, LSN bounds, and change
        # records from the shard, so it never touched the Informix bridge.
        self.assertEqual(bridge.calls, [])

    def test_two_flows_of_one_table_in_one_process_do_not_share_its_buffer(self):
        # cdc.shared.session=process: two connectors (two flows) reading one table with one
        # layout in one process. The first keeps the table's place; the second reads
        # directly, and its polls, from further on, leave the first's transactions be.
        table = Table.parse(_table(), "demo")
        identity = table.native_identity
        first, second = self._connector(FakeBridge()), self._connector(FakeBridge())
        self.assertNotEqual(first._shard_owner, second._shard_owner)
        shard = _SharedCdcShard()
        shard.subscribe(identity, table, _capture_descriptor(table), 0, 0, first._shard_owner)
        shard.ingest(
            [
                {"op": "BEGIN", "tx_id": 5, "lsn": 100},
                {"op": "INSERT", "tx_id": 5, "lsn": 101, "table": table.identity, "row": {"id": 7}},
                {"op": "COMMIT", "tx_id": 5, "lsn": 102},
                {"op": "TIMEOUT", "lsn": 103},
            ],
            {identity: table},
            1,
            103,
            0,
        )
        behind = _stream_offset()
        ahead = {**behind, "commit_lsn": 102, "begin_lsn": 102}

        with mock.patch.object(informix_module, "_shared_cdc_shard", lambda *a, **k: shard):
            refused = second._shared_cdc_snapshot(table, ahead, {}, False, second._pipeline_scope())
            served = first._shared_cdc_snapshot(table, behind, {}, False, first._pipeline_scope())

        self.assertIsNone(refused)
        self.assertEqual([tx.tx_id for tx in served.committed], [5])
        # The owner goes with the connector to the process its reader runs in.
        self.assertEqual(pickle.loads(pickle.dumps(first))._shard_owner, first._shard_owner)

    def test_fingerprint_mismatch_falls_back_to_direct_read(self):
        bridge = FakeBridge()
        connector = self._connector(bridge)
        table = Table.parse(_table(), "demo")
        identity = table.native_identity

        shard = _SharedCdcShard()
        shard.subscribe(identity, table, _capture_descriptor(table), 0, 0)
        shard.ingest([{"op": "TIMEOUT", "lsn": 103}], {identity: table}, 1, 103, 0)

        checkpoint = _stream_offset()
        checkpoint["schema_fingerprint"] = "0" * 64  # simulate an in-flight transition

        with mock.patch.object(informix_module, "_shared_cdc_shard", lambda *a, **k: shard):
            view = connector._shared_cdc_snapshot(
                table, checkpoint, {}, False, connector._pipeline_scope()
            )
        self.assertIsNone(view)  # daemon view rejected -> direct-read fallback

    def test_primary_keys_override_table_shards_and_detects_pk_change(self):
        # A primary.keys override makes `value` the key. The daemon preserves that
        # override on its shard schema, so the table's fingerprint matches (no
        # fallback) and a change to `value` is detected as a key change.
        bridge = FakeBridge()
        connector = self._connector(bridge)
        base = Table.parse(_table(), "demo")
        override = informix_module.replace(base, primary_keys=("value",), key_override=True)
        identity = override.native_identity

        shard = _SharedCdcShard()
        shard.subscribe(identity, override, _capture_descriptor(override), 0, 0)
        shard.ingest(
            [
                {"op": "BEGIN", "tx_id": 6, "lsn": 100},
                {
                    "op": "BEFORE_UPDATE",
                    "tx_id": 6,
                    "lsn": 101,
                    "table": override.identity,
                    "before": {"id": 1, "value": "a"},
                },
                {
                    "op": "AFTER_UPDATE",
                    "tx_id": 6,
                    "lsn": 102,
                    "table": override.identity,
                    "after": {"id": 1, "value": "b"},
                },
                {"op": "COMMIT", "tx_id": 6, "lsn": 103},
                {"op": "TIMEOUT", "lsn": 104},
            ],
            {identity: override},  # daemon publishes schema WITH the override applied
            1,
            104,
            0,
        )

        checkpoint = _stream_offset()
        checkpoint["schema_fingerprint"] = _schema_fingerprint(override)

        with mock.patch.object(informix_module, "_shared_cdc_shard", lambda *a, **k: shard):
            snapshot = connector._shared_cdc_snapshot(
                override, checkpoint, {}, True, connector._pipeline_scope()
            )
            self.assertIsNotNone(snapshot)  # override fingerprint matches -> no fallback
            rows, _offset = connector._read_stream(override, checkpoint, {}, deletes=True)
        rows = list(rows)
        # `value` (the override key) changed a->b, so the delete channel emits the old key.
        self.assertEqual(len(rows), 1)
