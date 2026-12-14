"""Tests of informix_reader.py.

The connector's Lakeflow interface: lifecycle, discovery, read_table and the partitioned
reader's offsets.
"""

from __future__ import annotations

import errno
import glob
import hashlib
import importlib
import json
import os
import threading
import types
import uuid
from decimal import Decimal
from unittest import mock

from informix_test_support import (
    CURSOR,
    ConnectionCapacityUnavailable,
    FakeBridge,
    InformixError,
    InformixLakeflowConnect,
    LakeflowContractCase,
    PurePythonInformixBridge,
    Table,
    _informix_available_now_base,
    _KeylessIndexBridge,
    _ProjectingBridge,
    _schema_fingerprint,
    _sleeps_of_this_thread,
    _stream_offset,
    _table,
    _unsupported_bridge,
    informix_module,
    informix_modules,
)


class ReaderContractTests(LakeflowContractCase):
    """The contract suite's tests of reader: run against the in-memory bridge."""

    def test_a_new_update_forgets_the_source_names_of_the_last(self):
        # Two tables of one pipeline naming one Informix table are refused (462), by the
        # source names this connector has read. A later update's spec can rename one: the
        # names of the update before are not held against it.
        connector = self.connector(FakeBridge())
        connector.read_table_metadata("app.orders", {})
        with self.assertRaisesRegex(InformixError, "both read Informix table"):
            connector.read_table_metadata("orders_alias", {"qualified_source_table": "app.orders"})
        connector.set_registration_scope(f"{uuid.UUID(int=7)}_@_{uuid.UUID(int=8)}")
        connector.read_table_metadata("orders_alias", {"qualified_source_table": "app.orders"})

    def test_sequential_metadata_reads_bypass_capacity_and_close_connections(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)

        first = connector.read_table_metadata("app.orders", {})
        second = connector.read_table_metadata("app.orders", {})

        self.assertEqual(first, second)
        self.assertEqual(bridge.released_connections, 2)
        self.assertFalse(getattr(connector._call_state(), "bypass_capacity", False))

    def test_schema_discovery_restores_private_capacity_bypass(self):
        connector = self.connector()

        connector.get_table_schema("app.orders", {})

        self.assertFalse(getattr(connector._call_state(), "bypass_capacity", False))

    def test_registration_reads_only_the_requested_table(self):
        # Registration must resolve the one configured table with a targeted
        # lookup and never scan the whole catalog -- an unrelated unsupported
        # table elsewhere cannot then break a configured table's registration.
        bridge = FakeBridge()
        bridge.list_tables = mock.Mock(wraps=bridge.list_tables)
        bridge.get_table = mock.Mock(wraps=bridge.get_table)
        connector = self.connector(
            bridge,
            hostname="informix.example",
            server="ol_informix",
            registration_scope="targeted-read",
            **{"snapshot.staging.location": "/Volumes/test/default/informix_state"},
        )

        connector.read_table_metadata("app.orders", {})

        bridge.get_table.assert_called_once()
        bridge.list_tables.assert_not_called()

    def test_new_registration_scope_refetches_table(self):
        first_bridge = FakeBridge()
        second_bridge = FakeBridge()
        first_bridge.get_table = mock.Mock(wraps=first_bridge.get_table)
        second_bridge.get_table = mock.Mock(wraps=second_bridge.get_table)
        options = {
            "hostname": "informix.example",
            "server": "ol_informix",
            "snapshot.staging.location": "/Volumes/test/default/informix_state",
        }
        first = self.connector(first_bridge, registration_scope="schema-generation-one", **options)
        second = self.connector(
            second_bridge, registration_scope="schema-generation-two", **options
        )

        first.get_table_schema("app.orders", {})
        second.get_table_schema("app.orders", {})

        first_bridge.get_table.assert_called_once()
        second_bridge.get_table.assert_called_once()

    def test_a_left_out_table_is_selected_by_every_name_and_named_fails_its_own_way(self):
        # Its database.owner.table name, the include and exclude lists' usual form, was not
        # matched: a table so selected was left out silently, and one so excluded warned.
        # Asked for by a name too odd to look up directly, it failed as unknown.
        bridge = FakeBridge()
        bridge.tables.append({"owner": "app", "name": "bad-name", "unreadable": "odd name"})

        with self.assertLogs(informix_modules.LOGGER, "WARNING") as logs:
            selected = self.connector(bridge, **{"table.include.list": "demo.app.*"})
            self.assertEqual(selected.list_tables(), ["app.audit", "app.orders"])
        self.assertIn("odd name", "\n".join(logs.output))
        with self.assertRaisesRegex(ValueError, "odd name"):
            selected.get_table_schema('app."bad-name"', {})

        with informix_modules.patched_loggers("warning") as warn:
            # Delimited, as a Table names it.
            excluded = self.connector(bridge, **{"table.exclude.list": 'demo.app."bad-name"'})
            excluded.list_tables()
            with self.assertRaisesRegex(ValueError, "Unknown or excluded"):
                excluded.get_table_schema('app."bad-name"', {})
        warn.assert_not_called()

    def test_registration_cache_key_tracks_unique_index_promotion(self):
        # Discovery keys a table by a unique index only while this option is on, so two
        # readers that differ in it must not share a cached registration table.
        keys = set()
        for extra in ({}, {"primary.key.from.unique.index": "false"}):
            connector = self.connector(**extra)
            connector.options.update(hostname="informix.example", server="ol_informix")
            keys.add(connector._registration_table_cache_key())
        self.assertEqual(len(keys), 2)

    def test_registration_cache_key_is_the_identity_the_state_keys_hold(self):
        # Folded, a database or server name in another case shared the cached table with
        # its own database name, and the connection's lookups then differed from it; a
        # port or a switch written another way did not share one it could have.
        def key(**options):
            connector = self.connector()
            connector.options.update(
                {"hostname": "informix.example", "server": "ol_informix", "database": "demo"}
            )
            connector.options.update(options)
            return connector._registration_table_cache_key()

        self.assertNotEqual(key(database="DEMO"), key())
        self.assertNotEqual(key(server="OL_INFORMIX"), key())
        self.assertEqual(key(port="09088"), key(port="9088"))
        self.assertEqual(key(**{"primary.key.from.unique.index": "1"}), key())
        # Another user sees other tables (its own, its grants), and another locale counts a
        # column's length in another codeset: neither shares a cached table.
        self.assertNotEqual(key(user="other"), key(user="informix"))
        self.assertNotEqual(key(db_locale="en_US.utf8"), key(db_locale="en_US.819"))
        self.assertNotEqual(key(client_locale="en_US.819"), key(client_locale="en_US.utf8"))

    def test_floor_and_staged_snapshot_findings_go_with_their_registration(self):
        # Kept across a new registration, a floor turned down in one update stayed turned
        # down in the next, its options corrected or not; and they rode to every worker.
        names = {"_rejected_delete_floors", "_staged_snapshot_offsets"}
        connector = self.connector()
        for name in names:
            connector.__dict__[name] = {"key": "value"}

        self.assertFalse(names & set(connector.__getstate__()))
        connector.set_registration_scope(f"{uuid.UUID(int=21)}_@_{uuid.UUID(int=9)}")
        self.assertFalse(names & set(vars(connector)))

    def test_changing_registration_scope_clears_scope_bound_caches(self):
        connector = self.connector(FakeBridge())
        connector._snapshot_high_water["demo.app.orders"] = 90
        connector._snapshot_schema_ids["demo.app.orders"] = "a" * 32
        connector._trigger_boundaries["demo.app.orders"] = (
            100,
            "b" * 32,
            connector._registration_scope,
        )
        connector.prepare_for_trigger_available_now()
        self.assertTrue(connector._trigger_available_now)

        connector.set_registration_scope("f" * 32)

        self.assertEqual(connector._snapshot_high_water, {})
        self.assertEqual(connector._snapshot_schema_ids, {})
        self.assertEqual(connector._trigger_boundaries, {})
        self.assertFalse(connector._trigger_available_now)

    def test_new_registration_scope_does_not_retain_available_now_mode(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)
        connector.prepare_for_trigger_available_now()
        connector.set_registration_scope("e" * 32)
        _, checkpoint = connector.read_table("app.orders", {}, {})
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 8, "lsn": 101},
            {"op": "INSERT", "tx_id": 8, "lsn": 102, "row": {"id": 4, "value": "d"}},
            {"op": "COMMIT", "tx_id": 8, "lsn": 105},
        ]

        rows, end = connector.read_table("app.orders", checkpoint, {})

        self.assertEqual(len(list(rows)), 1)
        self.assertEqual(end["commit_lsn"], "105")
        self.assertIsNone(end["trigger_generation"])

    def test_a_stream_outside_a_pipeline_keeps_available_now_on_resuming(self):
        # Spark selects AvailableNow before the first read, and that read takes the scope
        # its checkpoint names. Taking a first scope cleared the mode as a new update's
        # does: the stream read on unbounded, and on a busy table never ended.
        bridge = FakeBridge()
        _, checkpoint = self.connector(bridge).read_table("app.orders", {}, {})
        standalone = self.connector(bridge)
        standalone._registration_scope = None  # no registration: outside a pipeline
        standalone.prepare_for_trigger_available_now()
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 8, "lsn": 101},
            {"op": "INSERT", "tx_id": 8, "lsn": 102, "row": {"id": 4, "value": "d"}},
            {"op": "COMMIT", "tx_id": 8, "lsn": 105},
        ]

        _, end = standalone.read_table("app.orders", checkpoint, {})

        self.assertTrue(standalone._trigger_available_now)
        self.assertIsNotNone(end["trigger_generation"])

    def test_a_connection_extract_leaves_another_modes_staged_first_batch_to_its_stage(self):
        # A connection's snapshot.source is the snapshot of the tables whose mode takes one
        # from it. Any source set, the replay of another table's one-page first batch took
        # a new snapshot, newer than the end Spark goes on from, instead of serving the
        # stage: the changes between came again on top of it.
        connector = self.connector(
            FakeBridge(), **{"snapshot.source": "/Volumes/main/informix_cdc/artifacts/x"}
        )
        end = _stream_offset(100)
        manifest = {"snapshot_lsn": "100", "page_count": 1}
        with mock.patch.object(connector, "_read_snapshot_stage_manifest", return_value=manifest):
            start = connector._staged_first_batch_start(
                "app.orders", end, {"snapshot.mode": "auto_snapshot"}
            )
            extract = connector._staged_first_batch_start(
                "app.orders", end, {"snapshot.mode": "initial"}
            )
        self.assertEqual((start or {}).get("phase"), "snapshot")
        self.assertIsNone(extract)

    def test_an_interval_column_streams_and_lands_as_a_string(self):
        bridge = FakeBridge()
        raw = _table()
        raw["columns"].append(
            {"name": "elapsed", "type_name": "INTERVAL", "length": 0x084A, "nullable": True}
        )
        bridge.tables = [raw]
        connector = self.connector(bridge)

        metadata = connector.read_table_metadata("app.orders", {})
        fields = {f.name: f.dataType for f in connector.get_table_schema("app.orders", {}).fields}

        self.assertEqual(metadata["ingestion_type"], "cdc_with_deletes")
        self.assertEqual(type(fields["elapsed"]).__name__, "StringType")
        # UNLOAD right-aligns the text; the file path lands it as the decoders do.
        self.assertEqual(informix_module._unload_value("  -5 10:30:00", "INTERVAL"), "-5 10:30:00")
        self.assertEqual(informix_module._unload_value(" .016", "INTERVAL"), ".016")

    def test_variable_decimal_default_converts_values_to_decimal(self):
        bridge = FakeBridge()
        bridge.tables[0]["columns"].append(
            {
                "name": "variable_amount",
                "type_name": "DECIMAL",
                "nullable": True,
                "precision": 5,
                "scale": 0xFF,
            }
        )
        # 114250 is 5 significant digits with a floating exponent (11425e1); the
        # old decimal(38,33) mapping crashed on exactly this shape.
        bridge.rows[0]["variable_amount"] = Decimal("114250")
        bridge.rows[1]["variable_amount"] = Decimal("0.00123")
        connector = self.connector(bridge)

        schema = connector.get_table_schema("app.orders", {})
        field = next(f for f in schema.fields if f.name == "variable_amount")
        self.assertEqual(type(field.dataType).__name__, "DecimalType")
        self.assertEqual((field.dataType.precision, field.dataType.scale), (38, 18))
        rows, _ = connector.read_table("app.orders", {}, {})
        self.assertEqual(
            [row["variable_amount"] for row in rows],
            [Decimal("114250.000000000000000000"), Decimal("0.001230000000000000")],
        )

    def test_variable_decimal_type_string_converts_values(self):
        bridge = FakeBridge()
        bridge.tables[0]["columns"].append(
            {
                "name": "variable_amount",
                "type_name": "DECIMAL",
                "nullable": True,
                "precision": 5,
                "scale": 0xFF,
            }
        )
        bridge.rows[0]["variable_amount"] = Decimal("123.45")
        bridge.rows[1]["variable_amount"] = Decimal("0.00123")
        connector = self.connector(bridge)
        options = {"decimal.variable.type": "string"}

        schema = connector.get_table_schema("app.orders", options)
        field = next(f for f in schema.fields if f.name == "variable_amount")
        self.assertEqual(type(field.dataType).__name__, "StringType")
        rows, _ = connector.read_table("app.orders", {}, options)
        self.assertEqual([row["variable_amount"] for row in rows], ["123.45", "0.00123"])

    def test_metadata_lookups_on_one_connector_take_turns(self):
        # The capacity bypass is set on options the bridge shares: two lookups at once let
        # the first one's exit close the second one's session, and the second one's put the
        # bypass back for good, every later read bypassing connection capacity.
        connector = self.connector(FakeBridge())
        inside, release, order = threading.Event(), threading.Event(), []

        def first():
            with connector._metadata_access():
                order.append("first in")
                inside.set()
                release.wait(5)
                order.append("first out")

        def second():
            with connector._metadata_access():
                order.append("second in")

        threads = [threading.Thread(target=first), threading.Thread(target=second)]
        threads[0].start()
        self.assertTrue(inside.wait(5))
        threads[1].start()
        threads[1].join(0.2)
        self.assertTrue(threads[1].is_alive())  # waits for the first lookup
        release.set()
        for thread in threads:
            thread.join(5)
        self.assertEqual(order, ["first in", "first out", "second in"])
        self.assertFalse(getattr(connector._call_state(), "bypass_capacity", False))

    def test_a_lookups_capacity_bypass_stays_on_its_own_thread(self):
        # Set on the options the connector shares with its bridge, a metadata lookup's
        # bypass reached a read on another thread, which then claimed no connection slot.
        connector = self.connector(FakeBridge())
        inside, release, seen = threading.Event(), threading.Event(), {}

        def lookup():
            with connector._metadata_access():
                seen["lookup"] = getattr(connector._bridge._call_context, "bypass_capacity", False)
                inside.set()
                release.wait(5)

        def read():
            with connector._capacity_attempt({"backlog_rank": 2}):
                seen["read"] = getattr(connector._bridge._call_context, "bypass_capacity", False)
                seen["rank"] = getattr(connector._bridge._call_context, "attempt_rank", 0)

        thread = threading.Thread(target=lookup)
        thread.start()
        self.assertTrue(inside.wait(5))
        other = threading.Thread(target=read)
        other.start()
        other.join(5)
        release.set()
        thread.join(5)
        self.assertEqual(seen, {"lookup": True, "read": False, "rank": 2})
        self.assertFalse(connector._call_state().__dict__)  # nothing left on this thread

    def test_readers_of_the_packaged_class_take_the_connectors_hooks(self):
        # The merged single file wraps the framework's readers as it defines them. The
        # packaged class hands out readers of its own with the same hooks: the scope and
        # the update's request reach the connector, a triggered run is told to it, and a
        # replay stops at the end Spark logged.
        import databricks.labs.community_connector.sources.informix as package

        scope = "11111111-2222-3333-4444-555555555555_@_66666666-7777-8888-9999-000000000000"
        module = package.informix
        connector = mock.Mock(options={})
        options = {"tableName": "app.orders"}
        with mock.patch.dict(
            module._INFORMIX_REGISTRATION_CONTEXT,
            {"scope": scope, "request": "continue", "reset_at": 1795259451.936},
        ):
            simple = package.InformixStreamReader(options, None, connector)
            partitioned = package.InformixPartitionedStreamReader(options, None, connector)
        self.assertEqual(
            connector.set_registration_scope.call_args_list, [mock.call(scope), mock.call(scope)]
        )
        connector.set_update_request.assert_called_with("continue", 1795259451.936)
        simple.prepareForTriggerAvailableNow()
        partitioned.prepareForTriggerAvailableNow()
        self.assertEqual(connector.prepare_for_trigger_available_now.call_count, 2)
        with mock.patch.object(module, "_replay_between_offsets", return_value=iter(())) as replay:
            simple.readBetweenOffsets({"a": 1}, {"a": 2})
        self.assertEqual(replay.call_args.args[:2], ({"a": 1}, {"a": 2}))
        # With the connector's hook for a staged snapshot's first batch, as the merged
        # file's reader has it.
        staged_start = replay.call_args.args[5]
        staged_start({"commit_lsn": "90"})
        connector._staged_first_batch_start.assert_called_once_with(
            "app.orders", {"commit_lsn": "90"}, options
        )
        # The data source picks the reader by whether the table is read in partitions.
        source = object.__new__(package.InformixDataSource)
        source.options, source.lakeflow_connect = options, connector
        connector.is_partitioned.return_value = True
        self.assertIsInstance(source.streamReader(None), package.InformixPartitionedStreamReader)
        self.assertIsInstance(source.simpleStreamReader(None), package.InformixStreamReader)
        connector.is_partitioned.return_value = False
        with self.assertRaises(Exception):
            source.streamReader(None)

    def test_a_delete_flow_is_told_under_the_name_spark_hands_it_on_as(self):
        # Spark lowercases option keys, and a plain-dict copy of its options, as a drain
        # or shard reader gets, keeps the lowercased one only: read by the documented
        # name alone, a delete flow's copy would take itself for the upsert flow.
        connector = self.connector(FakeBridge())
        for options, expected in (
            ({"isDeleteFlow": "true"}, True),
            ({"isdeleteflow": "true"}, True),
            ({"isdeleteflow": "false"}, False),
            ({}, False),
        ):
            connector.options = options
            self.assertEqual(connector._is_delete_flow(), expected, options)

    def test_a_later_update_takes_a_failed_index_scan_up_unless_it_is_a_full_refresh(self):
        pipeline = uuid.UUID(int=1)
        scopes = [f"{pipeline}_@_{uuid.UUID(int=number)}" for number in (2, 3, 4, 5)]
        pointers = os.path.join(self._shared_state.name, "**", "snapshot-scan", f"{pipeline}.json")

        # An update that was not started as a full refresh goes on after the pages the
        # failed one staged, under that update's scope, as a snapshot being served does.
        bridge, options, cursors = self._failed_index_scan(scopes[0])
        later = self.connector(bridge)
        later.set_registration_scope(scopes[1])
        later.set_update_request("continue")
        with self.assertLogs(informix_modules.LOGGER, "INFO") as logs:
            ids, offset = self._snapshot_ids(later, options)
        self.assertEqual(ids, [1, 2, 3, 4, 5, 6, 7])
        self.assertEqual(cursors, [[4], [6]])
        self.assertEqual(offset["pipeline_scope"], scopes[0])
        self.assertTrue(any("2 staged pages with 4 rows are kept" in line for line in logs.output))
        # The stream's first read has a committed offset to go on from: the record of the
        # scan is gone, and no update is sent back to its pages.
        later.read_table("app.orders", offset, options)
        self.assertEqual(glob.glob(pointers, recursive=True), [])

    def test_a_table_keyed_by_an_option_takes_its_scan_up_and_seeds_its_delete_reader(self):
        # primary.keys gives the table a key to merge by and a delete reader of its own.
        # The scan is taken up under the failed update's scope, where its end also publishes
        # the upsert reader's start. The delete reader of this update looks under this
        # update's scope, where there is none yet: it waits until the scan's end has
        # recorded the snapshot's floor, begins there, and has that confirmed once the
        # upsert reader's first read with a committed offset publishes this update's start.
        pipeline = uuid.UUID(int=11)
        scopes = [f"{pipeline}_@_{uuid.UUID(int=update)}" for update in (2, 3)]
        bridge, options, cursors = self._failed_index_scan(scopes[0], {"primary.keys": "id"})
        later = self.connector(bridge)
        later.set_registration_scope(scopes[1])
        later.set_update_request("continue")

        deletes, waiting = later.read_table_deletes("app.orders", {}, options)
        self.assertEqual(list(deletes), [])
        self.assertNotIn("commit_lsn", waiting)

        rows, offset = later.read_table("app.orders", {}, options)
        ids = [row["id"] for row in rows]
        self.assertEqual(cursors, [[4], [6]])
        self.assertEqual(offset["pipeline_scope"], scopes[0])
        deletes, seeded = later.read_table_deletes("app.orders", waiting, options)
        self.assertEqual(list(deletes), [])
        self.assertEqual(seeded["floor_seed"], scopes[0])

        while offset.get("phase") != "stream":
            rows, offset = later.read_table("app.orders", offset, options)
            ids += [row["id"] for row in rows]
        self.assertEqual(ids, [1, 2, 3, 4, 5, 6, 7])
        self.assertEqual(seeded["phase"], "stream")
        self.assertEqual(seeded["commit_lsn"], offset["commit_lsn"])
        later.read_table("app.orders", offset, options)
        deletes, confirmed = later.read_table_deletes("app.orders", seeded, options)
        self.assertEqual(list(deletes), [])
        self.assertNotIn("floor_seed", confirmed)

    def test_an_index_scan_that_had_read_its_last_page_only_settles_when_taken_up(self):
        # The scan failed while reading the table's changes at its end, with every page
        # staged and recorded: taken up, it reads no page again.
        pipeline = uuid.UUID(int=12)
        scopes = [f"{pipeline}_@_{uuid.UUID(int=update)}" for update in (2, 3)]
        bridge = _KeylessIndexBridge()
        bridge.rows = [{"id": number, "value": "v"} for number in range(1, 8)]
        options = {"snapshot.mode": "initial", "keyless.snapshot.page.size": "3"}
        chunk, cursors = bridge.snapshot_chunk, []
        polls, lost = bridge.read_changes, []

        def recording(identity, columns, keys, after, *args, **kwargs):
            cursors.append(after)
            return chunk(identity, columns, keys, after, *args, **kwargs)

        def failing(*args, **kwargs):
            if not lost:
                lost.append(True)
                raise RuntimeError("the connection is lost")
            return polls(*args, **kwargs)

        bridge.snapshot_chunk, bridge.read_changes = recording, failing
        first = self.connector(bridge)
        first.set_registration_scope(scopes[0])
        with (
            mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0),
            self.assertRaises(Exception),
        ):
            first.read_table("app.orders", {}, options)
        self.assertEqual(cursors, [None, [2], [4], [6]])
        del cursors[:]

        later = self.connector(bridge)
        later.set_registration_scope(scopes[1])
        later.set_update_request("continue")
        ids, offset = self._snapshot_ids(later, options)
        self.assertEqual(ids, [1, 2, 3, 4, 5, 6, 7])
        self.assertEqual(cursors, [])
        self.assertEqual(offset["pipeline_scope"], scopes[0])

    def test_a_page_staged_but_not_recorded_gives_way_when_the_scan_is_taken_up(self):
        # The failure fell between staging a page and recording it. The page is read
        # again, and what it holds by then may differ: its staged file must not stand in
        # the way of the one that replaces it, nor do the files of pages after it.
        seen: set[str] = set()
        for unrecorded, read_again in ((1, [[2], [4], [6]]), (2, [None, [2], [4], [6]])):
            with self.subTest(unrecorded=unrecorded):
                pipeline = uuid.UUID(int=13 + unrecorded * 100)
                scopes = [f"{pipeline}_@_{uuid.UUID(int=update)}" for update in (2, 3)]
                bridge, options, cursors = self._failed_index_scan(scopes[0])
                records = os.path.join(
                    self._shared_state.name, "**", "snapshot-scan", "**", "[0-9]" * 8 + ".json"
                )
                recorded = sorted(set(glob.glob(records, recursive=True)) - seen)
                seen.update(recorded)
                self.assertEqual(
                    [os.path.basename(path) for path in recorded],
                    ["00000000.json", "00000001.json"],
                )
                for path in recorded[-unrecorded:]:
                    os.remove(path)
                bridge.rows[2]["value"] = "changed since"

                later = self.connector(bridge)
                later.set_registration_scope(scopes[1])
                later.set_update_request("continue")
                with mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0):
                    rows, offset = later.read_table("app.orders", {}, options)
                    rows = list(rows)
                    while offset.get("phase") != "stream":
                        more, offset = later.read_table("app.orders", offset, options)
                        rows += list(more)
                self.assertEqual(cursors, read_again)
                self.assertEqual([row["id"] for row in rows], [1, 2, 3, 4, 5, 6, 7])
                self.assertEqual(
                    [row["value"] for row in rows if row["id"] == 3], ["changed since"]
                )

    def test_a_dropped_mount_removing_a_stray_scan_page_reaches_the_retry(self):
        # A resumed scan removes the pages staged after its last record. Ignoring errors, a
        # dropped mount left such a page, and staging it again conflicted with it (218). The
        # mount retry takes the drop instead.
        pipeline = uuid.UUID(int=140)
        scopes = [f"{pipeline}_@_{uuid.UUID(int=update)}" for update in (2, 3)]
        bridge, options, _ = self._failed_index_scan(scopes[0])
        (runs,) = glob.glob(
            os.path.join(self._shared_state.name, "**", scopes[0], "**", "runs", "*"),
            recursive=True,
        )
        os.makedirs(os.path.join(runs, "page-00000099"))
        later = self.connector(bridge)
        later.set_registration_scope(scopes[1])
        later.set_update_request("continue")
        dropped = OSError(errno.ENOTCONN, "Transport endpoint is not connected")
        sleep, _ = _sleeps_of_this_thread()
        with (
            mock.patch.object(
                PurePythonInformixBridge, "_remove_connection_slot_tree", side_effect=dropped
            ),
            mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0),
            mock.patch.object(informix_module.time, "sleep", side_effect=sleep),
        ):
            try:
                _, offset = later.read_table("app.orders", {}, options)
            except OSError as error:
                self.assertIsNotNone(informix_module._dropped_mount_error(error))
            else:
                self.assertIn("dropped_mount_retry_count", offset)

    def test_a_dropped_mount_reading_the_scan_record_keeps_the_scan_for_its_resume(self):
        # The cleanup of earlier updates' records asks which scan is on record. Swallowing
        # a dropped mount, it read none and deleted the failed update's initialization, and
        # once the mount was back the scan began again at the first row (440). It deletes
        # nothing now, and cleans up on a later read.
        pipeline = uuid.UUID(int=142)
        scopes = [f"{pipeline}_@_{uuid.UUID(int=update)}" for update in (2, 3)]
        bridge, options, cursors = self._failed_index_scan(scopes[0])
        later = self.connector(bridge)
        later.set_registration_scope(scopes[1])
        later.set_update_request("continue")
        table = later._table("app.orders", options)
        dropped = OSError(errno.ENOTCONN, "Transport endpoint is not connected")
        with mock.patch.object(later, "_read_progress_file", side_effect=dropped):
            later._cleanup_previous_update_scopes(table)
        self.assertNotIn((table.identity, scopes[1]), later._cleaned_update_scopes)

        ids, offset = self._snapshot_ids(later, options)

        self.assertEqual(ids, [1, 2, 3, 4, 5, 6, 7])
        self.assertEqual(cursors, [[4], [6]])
        self.assertEqual(offset["pipeline_scope"], scopes[0])

    def test_an_index_scan_is_taken_up_only_where_it_can_go_on_from_its_record(self):
        # A failed index-ordered scan was taken up under its update's scope whatever had
        # changed since. A changed layout then failed every restart against that update's
        # initialization (316); another index or a cursor scan started again beside the
        # pages it had staged, and on a quiet log at the same boundary met them (218). Such
        # a scan is discarded, and the snapshot runs under this update's scope.
        for number, (spoil, extra, reason) in enumerate(
            (
                ("layout", {"rename_columns": '{"value": "label"}'}, "columns or options have"),
                ("index", {"snapshot.scan": "cursor"}, "index it paged by"),
            )
        ):
            pipeline = uuid.UUID(int=120 + number)
            scopes = [f"{pipeline}_@_{uuid.UUID(int=update)}" for update in (2, 3)]
            with self.subTest(spoil=spoil):
                bridge, options, _ = self._failed_index_scan(scopes[0])
                # A quiet log: a scan started again lands on the failed one's boundary.
                bridge.now -= 3 * 4096
                later = self.connector(bridge)
                later.set_registration_scope(scopes[1])
                later.set_update_request("continue")
                with self.assertLogs(informix_modules.LOGGER, "INFO") as logs:
                    ids, offset = self._snapshot_ids(later, {**options, **extra})

                self.assertEqual(sorted(ids), list(range(1, 8)))
                self.assertEqual(offset["pipeline_scope"], scopes[1])
                self.assertTrue(any(reason in line for line in logs.output), logs.output)

    def test_a_tables_option_is_read_whatever_the_case_it_is_written_in(self):
        # Spark lower-cases a read's option names; read_table_metadata gets a table's
        # configuration as written. "Primary.Keys" keyed the stream but not the
        # registration, which then had no delete flow.
        connector, _ = self._keyless_connector()
        metadata = connector.read_table_metadata("app.orders", {"Primary.Keys": "id"})
        self.assertEqual(metadata["ingestion_type"], "cdc_with_deletes")
        self.assertEqual(metadata["primary_keys"], ["id"])

    def test_a_dropped_connection_during_the_partitioned_reader_lookup_is_retried(self):
        # On a stream runner that starts cold, a drop left the flow on the simple reader for
        # the whole update.
        connector = self._partitioned_connector()
        real = connector._registration_table
        calls = []

        def flaky(name, options):
            calls.append(name)
            if len(calls) == 1:
                raise informix_module.SqliTransportError("truncated SQLI stream")
            return real(name, options)

        connector._registration_table = flaky
        with mock.patch.object(informix_module.time, "sleep"):
            self.assertTrue(connector.is_partitioned("app.orders"))
        self.assertEqual(len(calls), 2)
        # A source that stays down fails the flow instead.
        connector._registration_table = mock.Mock(
            side_effect=informix_module.SqliTransportError("down")
        )
        with (
            mock.patch.object(informix_module.time, "sleep"),
            self.assertRaises(informix_module.SqliTransportError),
        ):
            connector.is_partitioned("app.orders")

    def test_two_pipeline_tables_reading_one_informix_table_are_refused(self):
        # Their flows would share every record and staged page kept for the Informix
        # table in an update: one served the other's differently filtered snapshot, or
        # deleted pages and spills the other had yet to read.
        connector = self.connector(FakeBridge())
        connector.read_table_metadata("orders", {"qualified_source_table": "app.orders"})
        connector.read_table_metadata("orders", {"qualified_source_table": "app.orders"})
        with self.assertRaisesRegex(
            InformixError, "Tables 'orders' and 'orders_log' of this pipeline both read"
        ):
            connector.read_table_metadata(
                "orders_log", {"qualified_source_table": "app.orders", "row_filter": "id > 1"}
            )

    def test_an_append_only_cutover_refuses_a_mode_its_restore_would_fail_on(self):
        # The cutover to append-only skipped the snapshot.mode check, recorded its seed and
        # stopped; the restore then failed at registration (274) with the table already
        # moved. The cutover fails instead, the table's mode or the connection's alike. The
        # capture, still on the keyed path, keeps its mode, and cdc_only passes.
        append = {"append.only.ingestion": "true", "table.migration": "true"}
        for where in ("table", "connection"):
            with self.subTest(where=where):
                mode = {"snapshot.mode": "auto_snapshot"}
                connector = self.connector(FakeBridge(), **(mode if where == "connection" else {}))
                table_mode = mode if where == "table" else {}
                connector.read_table_metadata(
                    "app.orders", {"table.migration": "true", **table_mode}
                )
                with self.assertRaisesRegex(ValueError, "cuts 'app.orders' over to append-only"):
                    connector.read_table_metadata("app.orders", {**append, **table_mode})
                connector.read_table_metadata("app.orders", {**append, "snapshot.mode": "cdc_only"})

    def test_a_tables_read_options_are_checked_at_registration(self):
        # Each failed only when the flow first read it, after the pipeline had started.
        connector = self.connector(FakeBridge())
        for options, message in (
            ({"snapshot.mode": "sometimes"}, "Unsupported snapshot.mode"),
            ({"table.migration": "maybe"}, "table.migration"),
            ({"snapshot.incremental.datetime.as.string": "maybe"}, "datetime.as.string"),
            ({"allow.nullable.index": "maybe"}, "allow.nullable.index"),
            ({"snapshot.isolation": "dirty"}, "snapshot.isolation"),
            ({"snapshot.filter": "id > 1; DROP TABLE x"}, "is not a valid filter"),
            ({"snapshot.filter": "missing = 1"}, "uses column missing"),
            ({"snapshot.boundary.lsn": "soon"}, "non-negative integer"),
            # Other scripts' digits ('\u00b2' failed later, Arabic-Indic read as 9088), and a
            # number past the LSN domain, passed here and failed as the extract was read.
            ({"snapshot.boundary.lsn": "\u00b2"}, "non-negative integer"),
            ({"snapshot.boundary.lsn": "\u0669\u0660\u0668\u0668"}, "non-negative integer"),
            ({"snapshot.boundary.lsn": str(1 << 64)}, "unsigned 64-bit"),
            ({"snapshot.unl.escape": "é"}, "single byte"),
        ):
            with self.subTest(options=options), self.assertRaisesRegex(Exception, message):
                connector.read_table_metadata("app.orders", options)
        connector, _ = self._keyless_connector()
        with self.assertRaisesRegex(ValueError, "supports only snapshot.mode=initial"):
            connector.read_table_metadata("app.orders", {"snapshot.mode": "incremental"})
        # And the connection's, as the connector starts.
        for options, message in (
            ({"snapshot.mode": "sometimes"}, "Unsupported snapshot.mode"),
            ({"table.migration": "maybe"}, "table.migration"),
            ({"snapshot.unl.escape": "é"}, "single byte"),
        ):
            with self.subTest(connection=options), self.assertRaisesRegex(Exception, message):
                self.connector(FakeBridge(), **options)

    def test_a_quoted_table_name_finds_the_schema_a_change_refreshed(self):
        # A table configured as '"app"."orders"' was cached under that spelling, and a
        # refreshed schema under app.orders: every later read took the table as it was
        # before the change.
        bridge = FakeBridge()
        connector = self.connector(bridge)
        quoted = '"app"."orders"'
        self.assertEqual(connector._table(quoted, {}).columns[1].length, 20)
        bridge.tables[0]["columns"][1]["length"] = 40  # VARCHAR(20) to VARCHAR(40)
        connector._refresh_table_schema(connector._table(quoted, {}), None)
        self.assertEqual(connector._table(quoted, {}).columns[1].length, 40)
        self.assertEqual(connector._table("app.orders", {}).columns[1].length, 40)

    def test_the_server_names_case_is_part_of_where_a_connections_state_lives(self):
        # The state namespace and the staging root take the server name as given, while the
        # Lakebase project and the slot pool fold its case. Folding it here too would move
        # every record and staged page of a server named in upper case, its tables then
        # starting over: pinned, so a change of the derivation is made on purpose.
        table = Table.parse(_table(), "demo")
        found = {}
        for server in ("OL_INFORMIX", "ol_informix"):
            connector = self.connector(FakeBridge(), server=server)
            found[server] = (
                connector._lakebase_state_namespace(),
                connector._table_state_keys(table)[0],
            )
        self.assertEqual(
            found["OL_INFORMIX"], ("b21e232344a1caa55c3d51cb", "b21e232344a1caa55c3d51cb")
        )
        self.assertEqual(
            found["ol_informix"], ("8ba64a274d4df7b3d669bd93", "8ba64a274d4df7b3d669bd93")
        )

    def test_a_table_named_on_the_connection_is_refused(self):
        # qualified_source_table on the connection reached the reads, which read that table,
        # while the metadata read the pipeline's source_table.
        connector, _ = self._keyless_connector(**{"qualified_source_table": "app.other"})
        with self.assertRaisesRegex(ValueError, "'qualified_source_table' is a table option"):
            connector.read_table_metadata("app.orders", {})

    def test_a_session_the_server_refused_does_not_send_a_flow_to_the_simple_reader(self):
        connector = self._partitioned_connector()
        real = connector._registration_table
        calls = []

        from databricks.labs.community_connector.sources.informix.sqli import (
            SqliSessionRejected,
        )

        def refused_once(name, options):
            calls.append(name)
            if len(calls) == 1:
                raise SqliSessionRejected("-25571")
            return real(name, options)

        connector._registration_table = refused_once
        with mock.patch.object(informix_module.time, "sleep"):
            self.assertTrue(connector.is_partitioned("app.orders"))

    def test_a_new_registration_scope_drops_the_staging_client(self):
        # Its token was minted for the update the earlier scope names, which the new
        # update revokes.
        connector = self.connector(FakeBridge())
        client = object()
        connector._staging_files_api, connector._staging_transport_resolved = client, True
        connector.set_registration_scope(connector._registration_scope)
        self.assertIs(connector._staging_files_api, client)
        connector.set_registration_scope(hashlib.sha256(b"next update").hexdigest()[:32])
        self.assertIsNone(connector._staging_files_api)
        self.assertFalse(connector._staging_transport_resolved)

    def test_metadata_refresh_describes_only_the_requested_table(self):
        bridge = FakeBridge()
        counts = {"list": 0, "get": 0}
        original_list, original_get = bridge.list_tables, bridge.get_table

        def list_tables():
            counts["list"] += 1
            return original_list()

        def get_table(identity):
            counts["get"] += 1
            return original_get(identity)

        bridge.list_tables, bridge.get_table = list_tables, get_table
        connector = self.connector(bridge)
        connector.read_table_metadata("app.orders", {})
        connector.read_table_metadata("app.audit", {})

        self.assertEqual(counts, {"list": 0, "get": 2})

    def test_complete_metadata_discovery_uses_total_byte_bound(self):
        class MetadataTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                if "syscolumns" in sql:
                    return [
                        {
                            "colname": "id",
                            "coltype": 2,
                            "collength": 4,
                            "colno": 1,
                            "tabid": 7,
                            "extended_id": 0,
                            "extended_name": None,
                            "extended_owner": None,
                            "owner": "app",
                            "tabname": "orders",
                        }
                    ]
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"metadata.max.bytes": "1"}
        bridge.config = {"database": "demo"}
        bridge.transport = MetadataTransport()

        with self.assertRaisesRegex(InformixError, "metadata.max.bytes=1"):
            bridge.list_tables()

    def test_invalid_decimal_metadata_fails_before_ingestion(self):
        bridge = FakeBridge()
        bridge.tables = [
            {
                **_table(),
                "columns": [
                    {"name": "id", "type_name": "INTEGER", "nullable": False},
                    {
                        "name": "amount",
                        "type_name": "DECIMAL",
                        "precision": 39,
                        "scale": 2,
                    },
                ],
            }
        ]
        connector = self.connector(bridge)

        with self.assertRaisesRegex(InformixError, "invalid DECIMAL metadata"):
            connector.read_table_metadata("app.orders", {})

    def test_discovery_filter_schema_and_metadata(self):
        connector = self.connector(table_include_list="ignored")
        connector.options["table.include.list"] = "app.*"
        connector.options["table.exclude.list"] = "*.audit"
        self.assertEqual(connector.list_tables(), ["app.orders"])
        schema = connector.get_table_schema("app.orders", {})
        self.assertEqual(
            [field.name for field in schema.fields][-5:],
            [
                CURSOR,
                "_informix_commit_lsn",
                "_informix_tx_id",
                "_informix_op",
                "_informix_commit_time",
            ],
        )
        self.assertEqual(
            connector.read_table_metadata("app.orders", {}),
            {
                "primary_keys": ["id"],
                "cursor_field": CURSOR,
                "ingestion_type": "cdc_with_deletes",
            },
        )

    def test_acquisition_budget_is_published_to_the_bridge_during_a_read(self):
        connector = self.connector()
        observed: list[str | None] = []

        def record(*args, **kwargs):
            observed.append(getattr(connector._call_state(), "attempt_budget", None))
            raise InformixError("stop after observing the budget")

        with mock.patch.object(connector, "_table", side_effect=record):
            with self.assertRaisesRegex(InformixError, "stop after observing"):
                connector.read_table("app.orders", _stream_offset(), {})

        self.assertEqual(len(observed), 1)
        self.assertIsNotNone(observed[0])
        self.assertGreater(float(observed[0]), 0)
        # Must not leak past the read.
        self.assertIsNone(getattr(connector._call_state(), "attempt_budget", None))

    def test_available_now_capacity_exhaustion_still_fails_rather_than_yielding(self):
        bridge = FakeBridge()
        bridge.get_table = mock.Mock(
            side_effect=ConnectionCapacityUnavailable("capacity exhausted")
        )
        connector = self.connector(bridge)
        connector.prepare_for_trigger_available_now()
        checkpoint = _stream_offset()

        with self.assertRaises(ConnectionCapacityUnavailable):
            connector.read_table("app.orders", checkpoint, {})

    def test_sys_named_and_sys_owned_tables_are_ordinary_tables(self):
        # Informix's CDC API refuses only views, temporary and non-logged tables and
        # unlogged databases, so a name or owner starting with "sys" hides nothing.
        bridge = FakeBridge()
        bridge.tables.append(_table(name="system_config"))
        connector = self.connector(bridge)

        tables = connector.list_tables()

        self.assertIn("sysadmin.jobs", tables)
        self.assertIn("app.system_config", tables)
        self.assertEqual(connector.get_table_schema("sysadmin.jobs", {}).fields[0].name, "id")
        self.assertEqual(
            connector.read_table_metadata("app.system_config", {})["primary_keys"], ["id"]
        )

    def test_qualified_source_table_maps_logical_to_owner_qualified_name(self):
        connector = self.connector()
        schema = connector.get_table_schema("orders", {"qualified_source_table": "app.orders"})
        self.assertEqual(schema.fields[0].name, "id")
        with self.assertRaisesRegex(ValueError, "Unknown or excluded"):
            connector.get_table_schema("orders", {"source_table": "app.orders"})

    def test_partitioned_reader_is_gated_by_the_option(self):
        # On for a keyed (CDC-capable) table when stream.partitioned is on; off
        # suppresses it so the framework falls back to simpleStreamReader.
        on = self._partitioned_connector()
        self.assertTrue(on.is_partitioned("app.orders"))
        off = self.connector(**{"stream.partitioned": "false"})
        self.assertFalse(off.is_partitioned("app.orders"))

    def test_a_partitioned_snapshot_read_on_refuses_a_schema_changed_since(self):
        # Its continuations carried the fingerprint on unchecked and served the rest of the
        # snapshot under the new schema; initial_only, whose stream never reads, to its end.
        for mode in ("initial", "initial_only"):
            with self.subTest(mode=mode):
                bridge = FakeBridge()
                bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 5)]
                options = {"snapshot.page.size": "1", "snapshot.mode": mode}
                scope = f"drift-{mode}"
                first = self._partitioned_connector(
                    bridge, registration_scope=scope, **options
                ).latest_offset("app.orders", {}, {})
                self.assertEqual(first["phase"], "snapshot")
                bridge.tables[0]["columns"].append({"name": "added", "type_name": "INTEGER"})
                resumed = self._partitioned_connector(bridge, registration_scope=scope, **options)
                with self.assertRaisesRegex(InformixError, "schema changed"):
                    resumed.latest_offset("app.orders", {}, first)

    def test_is_partitioned_looks_the_table_up_outside_capacity_and_releases_it(self):
        # Reader setup asks for metadata only: queued for a capacity slot among a starting
        # pipeline's flows, a wait that gave up would leave the table on the simple reader
        # for the whole stream. A lookup that fails anyway says so.
        connector = self._partitioned_connector()
        seen = []
        lookup = connector._registration_table

        def registration_table(name, options):
            seen.append(getattr(connector._call_state(), "bypass_capacity", False))
            return lookup(name, options)

        with (
            mock.patch.object(connector, "_registration_table", side_effect=registration_table),
            mock.patch.object(connector, "_release_worker_connection") as release,
        ):
            self.assertTrue(connector.is_partitioned("app.orders"))

        self.assertEqual(seen, [True])
        self.assertFalse(getattr(connector._call_state(), "bypass_capacity", False))
        release.assert_called_once_with(None)
        with (
            mock.patch.object(connector, "_registration_table", side_effect=InformixError("down")),
            self.assertLogs(informix_modules.LOGGER, level="WARNING"),
        ):
            self.assertFalse(connector.is_partitioned("app.orders"))

    def test_offset_planning_skips_the_lookup_where_nothing_is_served(self):
        # A delete flow or a stream-phase offset never page-serves, so latest_offset goes
        # straight to the embedded read: a catalog lookup there would take a connection slot
        # outside the read's capacity attempt, which a delete reader's upsert reader needs.
        cases = {
            "delete flow": ({"isDeleteFlow": "true"}, {}),
            "stream offset": ({}, _stream_offset()),
        }
        for name, (options, start) in cases.items():
            with self.subTest(name):
                connector = self._partitioned_connector(**options)
                with (
                    mock.patch.object(connector, "_table") as lookup,
                    mock.patch.object(
                        connector, "_embedded_read", return_value=([], {"commit_lsn": "1"})
                    ),
                ):
                    connector.latest_offset("app.orders", {}, start)
                lookup.assert_not_called()

    def test_a_seed_read_again_during_the_cutover_keeps_both_tokens(self):
        # Under table.migration the upsert flow reads its committed seed again (AvailableNow
        # confirming it is done). That read belongs to the record-and-stop read path; the
        # page plan must not run, or it drops the delete channel's token before the delete
        # flow, scheduled on its own, has seeded from it.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 6)]
        options = {"snapshot.page.size": "1", "stream.partitioned.snapshot.pages.per.batch": "2"}
        connector = self._partitioned_connector(bridge, **options)
        seed = dict(connector.latest_offset("app.orders", {}, {}), handoff_seeded=True)

        with (
            mock.patch.object(connector, "_drop_orphaned_handoff_tokens") as drop,
            mock.patch.object(connector, "_embedded_read", return_value=([], seed)) as read,
        ):
            connector.latest_offset("app.orders", {"table.migration": "true"}, seed)

        drop.assert_not_called()
        read.assert_called_once()

    def test_a_page_serve_plan_bypasses_capacity_and_gives_back_its_session(self):
        # The serve plans from metadata, like registration: it must not queue behind running
        # reads for a slot, and it gives the session back even when planning fails.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 6)]
        options = {"snapshot.page.size": "1", "stream.partitioned.snapshot.pages.per.batch": "2"}
        connector = self._partitioned_connector(bridge, **options)
        first = connector.latest_offset("app.orders", {}, {})
        bypass = []
        real_table = connector._table

        def lookup(*args, **kwargs):
            bypass.append(getattr(connector._call_state(), "bypass_capacity", False))
            return real_table(*args, **kwargs)

        with (
            mock.patch.object(connector, "_table", side_effect=lookup),
            mock.patch.object(
                connector, "_snapshot_page_batch_offset", side_effect=InformixError("bad page")
            ),
            mock.patch.object(connector, "_release_worker_connection") as release,
            self.assertRaises(InformixError),
        ):
            connector.latest_offset("app.orders", {}, first)

        self.assertEqual(bypass, [True])
        self.assertFalse(getattr(connector._call_state(), "bypass_capacity", False))
        release.assert_called_once()

    def test_partitioned_bootstrap_replan_serves_page_zero_without_a_read(self):
        # Spark re-plans an uncommitted first microbatch after a driver restart or a retried
        # update, including one an earlier connector version logged with page 0 embedded.
        # Its offsets alone identify the page, so a fresh reader under the new update's scope
        # serves it from the stage the offsets name, and reads nothing.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 4)]
        first = self._partitioned_connector(
            bridge, registration_scope="failed-update", **{"snapshot.page.size": "2"}
        )
        end = first.latest_offset("app.orders", {}, {})

        restarted = self._partitioned_connector(
            bridge, registration_scope="retried-update", **{"snapshot.page.size": "2"}
        )
        self.assertNotEqual(restarted._pipeline_scope(), end["pipeline_scope"])
        with mock.patch.object(restarted, "_read_upserts") as read_table:
            partitions = restarted.get_partitions("app.orders", {}, {}, end)

        read_table.assert_not_called()
        self.assertEqual([(p["kind"], p["page_index"]) for p in partitions], [("page", 0)])
        self.assertEqual([row["id"] for row in self._served(restarted, partitions)], [1, 2])

    def test_a_new_update_finishes_a_failed_first_microbatch_from_the_stage(self):
        # An update drained the whole snapshot to the stage, logged its first microbatch,
        # and failed before committing it. A later update (a new scope) re-runs that batch
        # from the logged offsets and serves every staged page without reading the source
        # table again.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 6)]
        options = {"snapshot.page.size": "2", "stream.partitioned.snapshot.pages.per.batch": "2"}
        failed = self._partitioned_connector(bridge, registration_scope="failed", **options)
        start, end = {}, failed.latest_offset("app.orders", {}, {})

        resumed = self._partitioned_connector(bridge, registration_scope="resumed", **options)
        served = []
        with mock.patch.object(
            bridge, "consistent_snapshot", wraps=bridge.consistent_snapshot
        ) as source_reads:
            for _ in range(10):
                served.extend(
                    self._served(resumed, resumed.get_partitions("app.orders", {}, start, end))
                )
                if end["phase"] == "stream":
                    break
                start, end = end, resumed.latest_offset("app.orders", {}, end)
        self._flush_snapshot_cleanup(resumed)

        source_reads.assert_not_called()
        self.assertEqual([row["id"] for row in served], [1, 2, 3, 4, 5])
        self.assertEqual(end["pipeline_scope"], failed._pipeline_scope())

    def test_partitioned_embedded_batch_is_split_into_bounded_partitions(self):
        # The executor parses an embedded descriptor whole, so a large embedded batch is
        # split across partitions of bounded row text, every row once and in order. A row
        # larger than the bound still travels, alone.
        connector = self._partitioned_connector()
        start = {"phase": "stream", "commit_lsn": "5"}
        end = {"phase": "stream", "commit_lsn": "6"}
        rows = [{"id": i, "value": "x" * 40} for i in range(7)] + [{"id": 7, "value": "y" * 400}]
        limit = 3 * len(json.dumps(rows[0]))
        with (
            mock.patch.object(informix_module, "_MAX_EMBEDDED_PARTITION_BYTES", limit),
            mock.patch.object(connector, "_read_upserts", return_value=(iter(rows), end)),
        ):
            connector.latest_offset("app.orders", {}, start)
            partitions = connector.get_partitions("app.orders", {}, start, end)

        self.assertEqual([len(p["rows"]) for p in partitions], [3, 3, 1, 1])
        self.assertEqual(self._served(connector, partitions), rows)

    def test_partitioned_embedded_path_matches_read_table(self):
        # A non-page-serve microbatch (stream phase) yields a single embedded
        # partition whose rows and offset are exactly read_table's output.
        connector = self._partitioned_connector()
        stream_start = {"phase": "stream", "commit_lsn": "5"}
        sentinel_rows = [{"id": 7, "value": "x"}]
        sentinel_end = {"phase": "stream", "commit_lsn": "9"}
        with mock.patch.object(
            connector, "_read_upserts", return_value=(iter(sentinel_rows), sentinel_end)
        ) as read_table:
            end = connector.latest_offset("app.orders", {}, stream_start)
            partitions = connector.get_partitions("app.orders", {}, stream_start, end)
            rows = [
                row
                for part in partitions
                for row in connector.read_partition("app.orders", part, {})
            ]

        self.assertEqual(end, sentinel_end)
        self.assertEqual(
            partitions, [{"kind": "embedded", "rows": sentinel_rows, "transformed": True}]
        )
        self.assertEqual(rows, sentinel_rows)
        read_table.assert_called_once()

    def test_partitioned_embedded_delete_flow_routes_to_read_table_deletes(self):
        # A delete-channel reader (isDeleteFlow) never page-serves; its embedded
        # partition comes from read_table_deletes, not read_table.
        connector = self._partitioned_connector(**{"isDeleteFlow": "true"})
        start = {"phase": "stream", "commit_lsn": "5"}
        sentinel = ([{"id": 1}], {"phase": "stream", "commit_lsn": "6"})
        with (
            mock.patch.object(
                connector, "_read_deletes", return_value=(iter(sentinel[0]), sentinel[1])
            ) as deletes,
            mock.patch.object(connector, "_read_upserts") as upserts,
        ):
            end = connector.latest_offset("app.orders", {}, start)

        self.assertEqual(end, sentinel[1])
        deletes.assert_called_once()
        upserts.assert_not_called()

    def test_partitioned_embedded_recomputes_on_cache_miss(self):
        # get_partitions rebuilds the embedded rows via read_table if the driver
        # bridge cache was dropped between latest_offset and partitions (a re-plan),
        # so correctness never depends on the cache surviving.
        connector = self._partitioned_connector()
        start = {"phase": "stream", "commit_lsn": "5"}
        with mock.patch.object(
            connector,
            "_read_upserts",
            side_effect=lambda *a, **k: (iter([{"id": 3}]), {"phase": "stream", "commit_lsn": "6"}),
        ) as read_table:
            connector.latest_offset("app.orders", {}, start)
            connector._partition_embedded_rows.clear()  # simulate a re-plan
            partitions = connector.get_partitions(
                "app.orders", {}, start, {"phase": "stream", "commit_lsn": "6"}
            )

        self.assertEqual(
            partitions, [{"kind": "embedded", "rows": [{"id": 3}], "transformed": True}]
        )
        self.assertEqual(read_table.call_count, 2)  # once in latest_offset, once on miss

    def test_partitioned_rows_are_served_for_the_end_they_were_read_to(self):
        # The rows latest_offset reads are kept by start alone: planned again from the same
        # start to a later end, the range Spark then planned to the first end was served the
        # later read's rows, and the next batch served those past the first end again.
        connector = self._partitioned_connector()
        start = {"phase": "stream", "commit_lsn": "5"}
        first, later = (
            {"phase": "stream", "commit_lsn": "6"},
            {"phase": "stream", "commit_lsn": "7"},
        )
        reads = iter(
            [
                ([{"id": 3}], first),
                ([{"id": 3}, {"id": 4}], later),
                ([{"id": 3}], first),
            ]
        )

        def read(*_args, **_kwargs):
            rows, end = next(reads)
            return iter(rows), dict(end)

        with mock.patch.object(connector, "_read_upserts", side_effect=read):
            self.assertEqual(connector.latest_offset("app.orders", {}, start), first)
            self.assertEqual(connector.latest_offset("app.orders", {}, start), later)
            partitions = connector.get_partitions("app.orders", {}, start, first)

        self.assertEqual(
            partitions, [{"kind": "embedded", "rows": [{"id": 3}], "transformed": True}]
        )

    def test_partitioned_cache_miss_replay_fails_closed_on_a_short_read(self):
        # A recompute that reaches a lower LSN than the committed end must raise rather
        # than serve a prefix: Spark would commit ``end`` and the rest would be lost. It
        # keeps reading while it makes progress, so it fails once a read stalls short.
        connector = self._partitioned_connector()
        start = {"phase": "stream", "commit_lsn": "5"}
        end = {"phase": "stream", "commit_lsn": "9"}
        short = {"phase": "stream", "commit_lsn": "6"}
        reached = iter([dict(end), dict(short), dict(short)])

        with mock.patch.object(
            connector,
            "_read_upserts",
            side_effect=lambda *a, **k: (iter([{"id": 1}]), next(reached)),
        ):
            connector.latest_offset("app.orders", {}, start)
            connector._partition_embedded_rows.clear()
            with self.assertRaisesRegex(InformixError, "did not reach its committed end LSN"):
                connector.get_partitions("app.orders", {}, start, end)

    def test_partitioned_cache_miss_replay_continues_past_an_idle_poll(self):
        # The original batch may have crossed quiet log in several reads; a recompute
        # whose first read goes idle short of the committed end reads on to reach it.
        connector = self._partitioned_connector()
        start = {"phase": "stream", "commit_lsn": "5"}
        end = {"phase": "stream", "commit_lsn": "9"}
        reads = iter(
            [
                (iter([{"id": 0}]), dict(end)),
                (iter([{"id": 1}]), {"phase": "stream", "commit_lsn": "6"}),
                (iter([{"id": 2}]), dict(end)),
            ]
        )
        starts = []

        def read(name, start_offset, options):
            starts.append(start_offset.get("commit_lsn"))
            return next(reads)

        with mock.patch.object(connector, "_read_upserts", side_effect=read):
            connector.latest_offset("app.orders", {}, start)
            connector._partition_embedded_rows.clear()
            partitions = connector.get_partitions("app.orders", {}, start, end)

        self.assertEqual(starts, ["5", "5", "6"])
        self.assertEqual(
            partitions, [{"kind": "embedded", "rows": [{"id": 1}, {"id": 2}], "transformed": True}]
        )

    def test_partitioned_malformed_snapshot_offset_falls_back_to_embedded(self):
        # A malformed snapshot-phase offset (here: missing the required `version`, so
        # `_validated_offset` rejects it) must degrade to the embedded path rather than
        # raise out of latest_offset / get_partitions.
        connector = self._partitioned_connector()
        bad = {"phase": "snapshot", "schema_id": "s1", "snapshot": {"page_index": 0}}
        with mock.patch.object(
            connector,
            "_read_upserts",
            return_value=(iter([{"id": 1}]), {"phase": "snapshot", "commit_lsn": "1"}),
        ) as read_table:
            end = connector.latest_offset("app.orders", {}, bad)
        self.assertEqual(end, {"phase": "snapshot", "commit_lsn": "1"})
        read_table.assert_called_once()

    def test_partitioned_embedded_cache_stays_bounded(self):
        # F6: repeated latest_offset calls that Spark never follows with get_partitions
        # (speculative discovery, empty batches) must not accumulate driver cache
        # entries -- only the latest microbatch is retained.
        connector = self._partitioned_connector()
        with mock.patch.object(
            connector,
            "_read_upserts",
            side_effect=lambda name, start, opts: (
                iter([{"id": 1}]),
                {"phase": "stream", "commit_lsn": str(int(start.get("commit_lsn", "0")) + 1)},
            ),
        ):
            for lsn in ("1", "2", "3"):
                connector.latest_offset("app.orders", {}, {"phase": "stream", "commit_lsn": lsn})
        self.assertLessEqual(len(connector._partition_embedded_rows), 1)

    def test_staged_snapshot_resumes_across_a_new_update_scope(self):
        # A stop/start mints a new update id, so a resumed reader's registration scope
        # differs from the one that staged the pages. It must locate the manifest by the
        # scope the checkpoint records, not its own -- otherwise it misses the staged
        # pages and (before this fix) fails "run a full refresh" mid-load.
        bridge = FakeBridge()
        staging = self.connector(
            bridge, registration_scope="update-1", **{"snapshot.page.size": "1"}
        )
        _, mid = staging.read_table("app.orders", {}, {})
        self.assertEqual(mid["phase"], "snapshot")  # page 0 served, page 1 remains
        self.assertEqual(mid["snapshot"]["page_index"], 1)
        self.assertEqual(mid["pipeline_scope"], staging._pipeline_scope())

        # New update: same durable stores (staging Volume + offline Lakebase), a fresh
        # registration scope. Resuming from the prior checkpoint must reuse the pages.
        resumed = self.connector(
            bridge, registration_scope="update-2", **{"snapshot.page.size": "1"}
        )
        self.assertNotEqual(resumed._pipeline_scope(), staging._pipeline_scope())
        rows, end = resumed.read_table("app.orders", mid, {})

        self.assertEqual([row["id"] for row in rows], [2])  # resumed at the staged page 1
        self.assertEqual(end["phase"], "stream")

    def test_full_refresh_under_a_new_scope_re_snapshots(self):
        # A full refresh clears the Spark checkpoint, so the reader arrives with no
        # offset. Even though a prior update's staged pages persist in the durable
        # stores, an empty offset must establish a fresh boundary and re-snapshot from
        # page 0 -- the update-scoped initialization record guarantees this, so the
        # resume fix above must not turn a full refresh into a stale-data reuse.
        bridge = FakeBridge()
        first_update = self.connector(
            bridge, registration_scope="update-1", **{"snapshot.page.size": "1"}
        )
        first_update.read_table("app.orders", {}, {})

        refreshed = self.connector(
            bridge, registration_scope="update-2", **{"snapshot.page.size": "1"}
        )
        rows, end = refreshed.read_table("app.orders", {}, {})

        self.assertEqual([row["id"] for row in rows], [1])  # fresh snapshot, page 0
        self.assertEqual(end["phase"], "snapshot")
        self.assertEqual(end["snapshot"]["page_index"], 1)
        self.assertEqual(end["pipeline_scope"], refreshed._pipeline_scope())

    def test_a_one_page_resnapshot_replayed_later_serves_its_stage(self):
        # The resnapshot of an expired checkpoint fitted one page, so its batch ended in the
        # stream phase, as an initial one-page snapshot's does. Replayed in a later update
        # from that checkpoint, it took another snapshot, newer than the end Spark goes on
        # from, and the rows added since came again from CDC. Both readers serve the stage
        # Spark's end names, as they do an initial range's.
        bridge, options, start, served, end = self._blocking_resnapshot([{"id": 1, "value": "a"}])
        self.assertEqual(end["phase"], "stream")
        bridge.rows += [{"id": 2, "value": "b"}, {"id": 3, "value": "c"}]
        bridge.now = 170
        snapshots = len(bridge.snapshot_calls)
        restarted = self.connector(bridge, registration_scope="u2")

        class TriggerBase:
            pass

        class LakeflowStreamReader(_informix_available_now_base(TriggerBase)):
            def __init__(inner):  # pylint: disable=no-self-argument
                inner.lakeflow_connect = restarted
                inner.options = {"tableName": "app.orders", **options}

            def read(inner, offset):  # pylint: disable=no-self-argument
                return restarted.read_table("app.orders", offset, dict(inner.options))

        replayed = [row["id"] for row in LakeflowStreamReader().readBetweenOffsets(start, end)]

        self.assertEqual(replayed, served)
        self.assertEqual(len(bridge.snapshot_calls), snapshots)
        table = restarted._table("app.orders", dict(options))
        self.assertIsNotNone(restarted._bootstrap_page_batch(table, start, end, dict(options)))
        # A range of the stream after it is no first batch.
        later = dict(end, commit_lsn="160", begin_lsn="160", change_lsn="160")
        self.assertIsNone(restarted._bootstrap_page_batch(table, end, later, dict(options)))

    def test_a_delete_cutover_without_a_token_seeds_from_the_upsert_seed_once(self):
        # Only the upsert channel was captured. The upsert cutover seeds from its token and
        # publishes the seed as this update's channel start, so the delete cutover adopts it
        # in the same update rather than waiting for the upsert reader's next read. Its seed
        # carries the cutover marker like a token's, so the next read during the migration
        # does not park it as a delete token of its own.
        migration = {"table.migration": "true"}
        for parked in ("stream", "snapshot"):
            with self.subTest(parked=parked):
                bridge = FakeBridge()
                old = self.connector(bridge, **{"snapshot.page.size": "1"})
                old.set_registration_scope("a" * 32)
                if parked == "stream":
                    old.read_table("app.orders", _stream_offset(125), migration)
                    position = "125"
                else:
                    _, mid = old.read_table("app.orders", {}, {})
                    self.assertEqual(mid["phase"], "snapshot")
                    old.read_table("app.orders", mid, migration)
                    position = mid["snapshot_lsn"]
                self._lakebase.database.handoff = {
                    key: token
                    for key, token in self._lakebase.database.handoff.items()
                    if key[2] == 0
                }
                new = self.connector(bridge, **{"snapshot.page.size": "1"})
                new.set_registration_scope("b" * 32)
                _, seeded = new.read_table("app.orders", {}, migration)
                self.assertTrue(seeded["handoff_seeded"])

                deletes = self.connector(bridge)
                deletes.set_registration_scope("b" * 32)
                _, delete_seed = deletes.read_table_deletes("app.orders", {}, migration)
                self.assertEqual(delete_seed.get("commit_lsn"), position)
                self.assertTrue(delete_seed.get("handoff_seeded"))
                _, again = deletes.read_table_deletes("app.orders", delete_seed, migration)
                self.assertEqual(again, delete_seed)
                self.assertEqual(
                    [key for key in self._lakebase.database.handoff if key[2] == 1], []
                )

    def test_a_staged_snapshot_resumed_in_a_new_update_publishes_its_channel_start(self):
        # A staged snapshot's first batch publishes its boundary as the update's upsert
        # channel start. Resumed mid-serve in a later update, the snapshot-phase checkpoint
        # names the same LSN and schema, so the upsert reader publishes it for that update
        # as it does a stream checkpoint -- read directly, or planned by the partitioned
        # reader -- and a delete reader without a checkpoint bootstraps there rather than
        # waiting for the serve to finish (a replay of its first batch would time out).
        for partitioned, (taken, resumed) in ((False, "ab"), (True, "cd")):
            with self.subTest(partitioned=partitioned):
                bridge = FakeBridge()
                first_update = self.connector(bridge, **{"snapshot.page.size": "1"})
                first_update.set_registration_scope(taken * 32)
                _, mid = first_update.read_table("app.orders", {}, {})
                self.assertEqual(mid["phase"], "snapshot")
                bridge.now = 150
                if partitioned:
                    later = self._partitioned_connector(bridge, **{"snapshot.page.size": "1"})
                    later.set_registration_scope(resumed * 32)
                    later.latest_offset("app.orders", {}, mid)
                else:
                    later = self.connector(bridge, **{"snapshot.page.size": "1"})
                    later.set_registration_scope(resumed * 32)
                    later.read_table("app.orders", mid, {})
                deletes = self.connector(bridge)
                deletes.set_registration_scope(resumed * 32)

                _, seed = deletes.read_table_deletes("app.orders", {}, {})

                self.assertEqual(seed.get("commit_lsn"), mid["snapshot_lsn"])
                self._flush_snapshot_cleanup(later)

    def test_restart_transitions_appended_nullable_column_without_snapshot(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.orders", {}, {})
        previous_fingerprint = checkpoint["schema_fingerprint"]
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]

        restarted = self.connector(bridge)
        rows, transitioned = restarted.read_table("app.orders", checkpoint, {})

        self.assertEqual(list(rows), [])
        self.assertEqual(transitioned["commit_lsn"], checkpoint["commit_lsn"])
        self.assertNotEqual(transitioned["schema_fingerprint"], previous_fingerprint)

        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 121},
            {
                "op": "INSERT",
                "tx_id": 7,
                "lsn": 122,
                "row": {"id": 3, "value": "c", "added": 42},
            },
            {"op": "COMMIT", "tx_id": 7, "lsn": 123},
        ]
        rows, end = restarted.read_table("app.orders", transitioned, {})

        self.assertEqual(list(rows)[0]["added"], 42)
        self.assertEqual(end["commit_lsn"], "123")

    def test_available_now_does_not_advance_past_frozen_transition_boundary(self):
        bridge = FakeBridge()
        _, checkpoint = self.connector(bridge).read_table("app.orders", {}, {})
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        connector = self.connector(bridge)
        connector._trigger_available_now = True
        connector._trigger_boundaries["demo.app.orders"] = (
            110,
            "a" * 32,
            checkpoint["pipeline_scope"],
        )

        _, end = connector.read_table("app.orders", checkpoint, {})

        self.assertEqual(end["commit_lsn"], checkpoint["commit_lsn"])

    def test_available_now_keeps_boundary_across_full_schema_transition(self):
        bridge = FakeBridge()
        _, old_checkpoint = self.connector(bridge).read_table("app.orders", {}, {})
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        self.connector(bridge).read_table("app.orders", old_checkpoint, {})

        bridge.now = 150
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 8, "lsn": 125},
            {
                "op": "INSERT",
                "tx_id": 8,
                "lsn": 126,
                "row": {"id": 4, "value": "d", "added": 9},
            },
            {"op": "COMMIT", "tx_id": 8, "lsn": 130},
            {"op": "TIMEOUT", "lsn": 150},
        ]
        connector = self.connector(bridge)
        connector.prepare_for_trigger_available_now()

        rows, transitioned = connector.read_table("app.orders", old_checkpoint, {})
        frozen = connector._trigger_boundaries["demo.app.orders"]
        self.assertEqual(frozen[0], 150)
        self.assertNotEqual(transitioned["schema_id"], old_checkpoint["schema_id"])
        self.assertEqual(list(rows)[0]["added"], 9)
        self.assertEqual(transitioned["trigger_generation"], frozen[1])

        bridge.now = 170
        rows, completed = connector.read_table("app.orders", transitioned, {})

        self.assertEqual(list(rows), [])
        self.assertEqual(connector._trigger_boundaries["demo.app.orders"], frozen)
        self.assertEqual(completed["trigger_generation"], frozen[1])

    def test_a_lagging_reader_keeps_the_values_of_a_column_added_after_its_next_step(self):
        # Two columns added in two runs. A reader still at the first schema steps to the
        # second without reading; reading the insert there would capture it without the
        # third schema's column, and its value would be lost once the reader moved past it.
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
        bridge.changes = [{"op": "TIMEOUT", "lsn": 140}]
        self.connector(bridge).read_table("app.orders", checkpoint_b, {})
        bridge.now = 160
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 9, "lsn": 150},
            {
                "op": "INSERT",
                "tx_id": 9,
                "lsn": 151,
                "table": "demo:app.orders",
                "row": {"id": 9, "value": "n", "added_b": 2, "added_c": 3},
            },
            {"op": "COMMIT", "tx_id": 9, "lsn": 152},
            {"op": "TIMEOUT", "lsn": 160},
        ]
        lagging = self.connector(bridge)

        rows, step = lagging.read_table("app.orders", checkpoint_a, {})

        self.assertEqual(list(rows), [])
        self.assertEqual(step["schema_fingerprint"], checkpoint_b["schema_fingerprint"])
        rows, _ = lagging.read_table("app.orders", step, {})
        self.assertEqual([(row["id"], row["added_b"], row["added_c"]) for row in rows], [(9, 2, 3)])

    def test_lagging_checkpoint_advances_one_schema_version_at_a_time(self):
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
        bridge.changes = [{"op": "TIMEOUT", "lsn": 140}]
        _, checkpoint_c = self.connector(bridge).read_table("app.orders", checkpoint_b, {})

        _, lagging_b = self.connector(bridge).read_table("app.orders", checkpoint_a, {})
        _, lagging_c = self.connector(bridge).read_table("app.orders", lagging_b, {})

        self.assertEqual(lagging_b["schema_fingerprint"], checkpoint_b["schema_fingerprint"])
        self.assertEqual(lagging_b["commit_lsn"], checkpoint_b["commit_lsn"])
        self.assertEqual(lagging_c["schema_fingerprint"], checkpoint_c["schema_fingerprint"])
        self.assertEqual(lagging_c["commit_lsn"], checkpoint_c["commit_lsn"])

    def test_incompatible_full_refresh_creates_independent_schema_generation(self):
        bridge = FakeBridge()
        _, old_checkpoint = self.connector(bridge).read_table("app.orders", {}, {})
        bridge.tables[0]["columns"][1]["type_name"] = "INTEGER"
        for index, row in enumerate(bridge.rows, start=1):
            row["value"] = index
        bridge.now = 150

        refreshed = self.connector(bridge, registration_scope="new-layout")
        _, new_checkpoint = refreshed.read_table("app.orders", {}, {})
        bridge.changes = [{"op": "TIMEOUT", "lsn": 150}]
        refreshed.read_table("app.orders", new_checkpoint, {})
        refreshed.read_table("app.orders", new_checkpoint, {})

        self.assertEqual(new_checkpoint["commit_lsn"], "150")
        self.assertEqual(bridge.prepared_identities, ["demo:app.orders"])
        with self.assertRaisesRegex(
            InformixError, "changed column value other than by widening.*full refresh"
        ):
            self.connector(bridge).read_table("app.orders", old_checkpoint, {})

    def test_repeated_layout_reuses_its_schema_node(self):
        bridge = FakeBridge()
        original = json.loads(json.dumps(bridge.tables[0]))
        _, checkpoint_a1 = self.connector(bridge).read_table("app.orders", {}, {})
        bridge.tables[0]["columns"][1]["type_name"] = "INTEGER"
        for index, row in enumerate(bridge.rows, start=1):
            row["value"] = index
        bridge.now = 150
        _, checkpoint_d = self.connector(bridge, registration_scope="layout-d").read_table(
            "app.orders", {}, {}
        )
        bridge.tables[0] = original
        for row, value in zip(bridge.rows, ("a", "b"), strict=True):
            row["value"] = value
        bridge.now = 200

        _, checkpoint_a2 = self.connector(bridge, registration_scope="layout-a2").read_table(
            "app.orders", {}, {}
        )

        self.assertEqual(checkpoint_a2["schema_fingerprint"], checkpoint_a1["schema_fingerprint"])
        self.assertEqual(checkpoint_a2["schema_id"], checkpoint_a1["schema_id"])
        self.assertNotEqual(checkpoint_a2["schema_id"], checkpoint_d["schema_id"])
        self.assertEqual(checkpoint_a2["commit_lsn"], "200")

    def test_snapshot_only_rechecks_schema_after_query(self):
        bridge = FakeBridge()
        bridge.tables = [_table(cdc=False)]
        original = bridge.consistent_snapshot

        def changing_snapshot(*args, **kwargs):
            rows = original(*args, **kwargs)
            bridge.tables[0]["columns"].append(
                {"name": "added", "type_name": "INTEGER", "nullable": True}
            )
            return rows

        bridge.consistent_snapshot = changing_snapshot
        connector = self.connector(bridge)

        with self.assertRaisesRegex(InformixError, "schema changed"):
            connector.read_table("app.orders", {}, {})

    def test_a_keyless_table_explicitly_opts_into_bounded_snapshot(self):
        connector, _ = self._keyless_connector()
        options = {"append.only.ingestion": "false", "snapshot.mode": "initial"}

        metadata = connector.read_table_metadata("app.orders", options)
        rows, offset = connector.read_table("app.orders", {}, options)

        self.assertEqual(metadata["ingestion_type"], "snapshot")
        self.assertIsNone(metadata["cursor_field"])
        self.assertEqual(len(list(rows)), 2)
        self.assertIsNone(offset)

    def test_append_ingestion_can_be_opted_in_connection_wide(self):
        connector, _ = self._keyless_connector(**{"append.only.ingestion": "true"})

        metadata = connector.read_table_metadata("app.orders", {})

        self.assertEqual(metadata["ingestion_type"], "append")

    def test_auto_leaves_a_keyed_table_on_cdc(self):
        bridge = FakeBridge()  # default app.orders has a primary key
        connector = self.connector(bridge)

        metadata = connector.read_table_metadata("app.orders", {"append.only.ingestion": "auto"})

        self.assertEqual(metadata["ingestion_type"], "cdc_with_deletes")
        self.assertTrue(metadata["primary_keys"])

    def test_primary_keys_override_accepts_multiple_columns(self):
        connector, _ = self._keyless_connector()

        metadata = connector.read_table_metadata("app.orders", {"primary.keys": "id,value"})

        self.assertEqual(metadata["ingestion_type"], "cdc_with_deletes")
        self.assertEqual(metadata["primary_keys"], ["id", "value"])

    def test_primary_keys_override_rejects_unknown_column(self):
        connector, _ = self._keyless_connector()

        with self.assertRaisesRegex(InformixError, "not present"):
            connector.read_table_metadata("app.orders", {"primary.keys": "nope"})

    def test_primary_keys_wildcard_keys_every_column_in_column_order(self):
        # `value` is nullable and joins the key anyway: like an explicit list, the
        # wildcard trusts the operator that key columns never actually hold NULL.
        for raw in ("*", " * ", '["*"]'):
            with self.subTest(raw=raw):
                connector, _ = self._keyless_connector()

                metadata = connector.read_table_metadata("app.orders", {"primary.keys": raw})

                self.assertEqual(metadata["ingestion_type"], "cdc_with_deletes")
                self.assertEqual(metadata["primary_keys"], ["id", "value"])
                table = connector._table("app.orders", {"primary.keys": raw})
                self.assertTrue(table.key_override and table.key_wildcard)

    def test_primary_keys_wildcard_must_stand_alone(self):
        connector, _ = self._keyless_connector()

        for raw in ("*,id", '["*", "id"]', "*,*"):
            with self.subTest(raw=raw), self.assertRaisesRegex(ValueError, "alone"):
                connector.read_table_metadata("app.orders", {"primary.keys": raw})

    # A whole-row key grows by an appended nullable column without a full refresh: rows
    # written before the ALTER hold NULL in it at the source and in the target, so their
    # updates and deletes still match by the longer key.
    def test_an_added_column_extends_a_running_wildcard_key(self):
        rows, checkpoint, transitioned, reader, _ = self._add_column_and_read(
            dict(self.WILDCARD), restart=False
        )

        self.assertEqual(rows, [])
        self.assertNotEqual(transitioned["schema_fingerprint"], checkpoint["schema_fingerprint"])
        metadata = reader.read_table_metadata("app.orders", dict(self.WILDCARD))
        self.assertEqual(metadata["primary_keys"], ["id", "value", "added"])

    # A whole-row key shrinks with a dropped column on the first read of a new
    # update: the destination keeps the column, and changes match by the shorter key.
    def test_a_dropped_column_shrinks_a_restarted_wildcard_key(self):
        options = dict(self.WILDCARD)
        bridge, checkpoint = self._checkpoint_then_drop_a_column(options)
        reader = self.connector(bridge, registration_scope="next-update")
        rows, transitioned = reader.read_table("app.orders", checkpoint, options)

        self.assertEqual(list(rows), [])
        self.assertNotEqual(transitioned["schema_fingerprint"], checkpoint["schema_fingerprint"])
        metadata = reader.read_table_metadata("app.orders", options)
        self.assertEqual(metadata["primary_keys"], ["id", "value"])

        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 121},
            # Logged before the drop; Informix returns it without the column.
            {"op": "DELETE", "tx_id": 7, "lsn": 122, "row": {"id": 1, "value": "a"}},
            {"op": "BEFORE_UPDATE", "tx_id": 7, "lsn": 123, "row": {"id": 2, "value": "b"}},
            {"op": "AFTER_UPDATE", "tx_id": 7, "lsn": 124, "row": {"id": 2, "value": "c"}},
            {"op": "COMMIT", "tx_id": 7, "lsn": 125},
        ]
        upserts, _ = reader.read_table("app.orders", transitioned, options)
        deletes, _ = reader.read_table_deletes("app.orders", transitioned, options)

        upserts, deletes = list(upserts), list(deletes)
        self.assertEqual(
            [(row["id"], row["value"], row["_informix_op"]) for row in upserts], [(2, "c", "u")]
        )
        self.assertEqual(
            [(row["id"], row["value"], row["_informix_op"]) for row in deletes],
            [(1, "a", "d"), (2, "b", "d")],
        )
        self.assertFalse(any("extra" in row for row in upserts + deletes))

    def test_a_dropped_column_fails_a_running_wildcard_key_until_the_pipeline_restarts(self):
        options = dict(self.WILDCARD)
        bridge, checkpoint = self._checkpoint_then_drop_a_column(options)
        with self.assertRaisesRegex(InformixError, "stop and restart the pipeline"):
            self.connector(bridge).read_table("app.orders", checkpoint, options)
        # The same checkpoint read in the next update adopts the shorter key.
        reader = self.connector(bridge, registration_scope="next-update")
        rows, _ = reader.read_table("app.orders", checkpoint, options)
        self.assertEqual(list(rows), [])
        self.assertEqual(
            reader.read_table_metadata("app.orders", options)["primary_keys"], ["id", "value"]
        )

    def test_primary_keys_wildcard_except_keys_every_other_column(self):
        for raw in (
            "* except(value)",
            "*EXCEPT(value)",
            " * Except ( value ) ",
            "* except(VALUE)",
            '["* except(value)"]',
        ):
            with self.subTest(raw=raw):
                connector, _ = self._keyless_connector()

                metadata = connector.read_table_metadata("app.orders", {"primary.keys": raw})

                self.assertEqual(metadata["ingestion_type"], "cdc_with_deletes")
                self.assertEqual(metadata["primary_keys"], ["id"])
                table = connector._table("app.orders", {"primary.keys": raw})
                self.assertTrue(table.key_override and table.key_wildcard)
                self.assertEqual([n.casefold() for n in table.key_wildcard_except], ["value"])

    def test_primary_keys_wildcard_except_must_name_columns_of_the_table(self):
        connector, _ = self._keyless_connector()
        for raw, missing in (("* except(later)", "later"), ("* except(Value, vaule)", "vaule")):
            with self.subTest(raw=raw):
                with self.assertRaisesRegex(InformixError, f"does not have: {missing}$"):
                    connector.read_table_metadata("app.orders", {"primary.keys": raw})

    def test_primary_keys_wildcard_except_rejects_malformed_values(self):
        connector, _ = self._keyless_connector()
        for raw, message in (
            ("* except()", "names no columns"),
            ("* except( , )", "names no columns"),
            ("* except(value, value)", "twice"),
            ("* except(value, VALUE)", "twice"),
            ("* except(id, value)", "leaving no key"),
            ("*, except(value)", "alone"),
        ):
            with self.subTest(raw=raw):
                with self.assertRaisesRegex((InformixError, ValueError), message):
                    connector.read_table_metadata("app.orders", {"primary.keys": raw})

    def test_an_added_column_extends_a_running_wildcard_except_key(self):
        rows, checkpoint, transitioned, reader, _ = self._add_column_and_read(
            dict(self.EXCEPT), restart=False
        )

        self.assertEqual(rows, [])
        self.assertNotEqual(transitioned["schema_fingerprint"], checkpoint["schema_fingerprint"])
        metadata = reader.read_table_metadata("app.orders", dict(self.EXCEPT))
        self.assertEqual(metadata["primary_keys"], ["id", "added"])

    def test_an_added_column_named_in_except_stays_out_of_the_key(self):
        # The column can be named once it exists, before the pipeline restarts.
        options = {"primary.keys": "* except(value, added)"}
        rows, checkpoint, transitioned, reader, _ = self._add_column_and_read(
            dict(self.EXCEPT), restart=True, then=options
        )

        self.assertEqual(rows, [])
        # The column joins the table, so the schema moves on, but not the key.
        self.assertNotEqual(transitioned["schema_fingerprint"], checkpoint["schema_fingerprint"])
        self.assertEqual(reader.read_table_metadata("app.orders", options)["primary_keys"], ["id"])
        table = reader._table("app.orders", options)
        self.assertEqual([column.name for column in table.columns], ["id", "value", "added"])

    def test_a_dropped_column_shrinks_a_restarted_wildcard_except_key(self):
        # ``extra`` is in the key and goes; ``value`` stays excepted.
        options = dict(self.EXCEPT)
        bridge, checkpoint = self._checkpoint_then_drop_a_column(options)
        with self.assertRaisesRegex(InformixError, "stop and restart the pipeline"):
            self.connector(bridge).read_table("app.orders", checkpoint, options)
        reader = self.connector(bridge, registration_scope="next-update")
        rows, transitioned = reader.read_table("app.orders", checkpoint, options)
        self.assertEqual(list(rows), [])
        self.assertNotEqual(transitioned["schema_fingerprint"], checkpoint["schema_fingerprint"])
        self.assertEqual(reader.read_table_metadata("app.orders", options)["primary_keys"], ["id"])

    def test_dropping_an_excepted_column_needs_only_its_name_taken_out(self):
        bridge, checkpoint = self._checkpoint_then_drop_a_column(
            {"primary.keys": "* except(extra)"}
        )
        with self.assertRaisesRegex(InformixError, "does not have: extra"):
            self.connector(bridge).read_table(
                "app.orders", checkpoint, {"primary.keys": "* except(extra)"}
            )
        # The key was every other column, which is the whole row now.
        options = dict(self.WILDCARD)
        reader = self.connector(bridge)
        rows, transitioned = reader.read_table("app.orders", checkpoint, options)
        self.assertEqual(list(rows), [])
        self.assertNotEqual(transitioned["schema_fingerprint"], checkpoint["schema_fingerprint"])
        self.assertEqual(
            reader.read_table_metadata("app.orders", options)["primary_keys"], ["id", "value"]
        )

    def test_a_wildcard_except_key_covers_the_selected_readable_columns(self):
        for bridge, options, key in (
            (
                _ProjectingBridge(),
                {"exclude_columns": "value", "primary.keys": "* except(extra)"},
                ["id"],
            ),
            (_unsupported_bridge("TEXT"), {"primary.keys": "* except(value)"}, ["id"]),
            # A column left out is still a column of the table, so naming it is no typo.
            (
                _ProjectingBridge(),
                {"exclude_columns": "extra", "primary.keys": "* except(extra)"},
                ["id", "value"],
            ),
            (_unsupported_bridge("TEXT"), {"primary.keys": "* except(extra)"}, ["id", "value"]),
        ):
            with self.subTest(options=options):
                metadata = self.connector(bridge).read_table_metadata("app.orders", options)
                self.assertEqual(metadata["primary_keys"], key)

    def test_a_table_with_uncapturable_columns_is_never_append(self):
        bridge = FakeBridge()
        bridge.tables = [_table(cdc=False, primary_keys=())]
        connector = self.connector(bridge)

        metadata = connector.read_table_metadata("app.orders", dict(self.APPEND))

        self.assertEqual(metadata["ingestion_type"], "snapshot")

    def test_an_append_only_table_with_no_snapshot_mode_copies_its_rows_first(self):
        # With snapshot.mode unset on the table and the connection, an append-only table
        # took cdc_only: it started at today's log and copied none of the rows the table
        # held, so its change log could not rebuild the table. It takes initial now,
        # keyless or keyed by append.only.ingestion.
        cases = (
            ("keyless", True, {}),
            ("opted-in", True, self.APPEND),
            ("keyed", False, self.APPEND),
        )
        for label, keyless, options in cases:
            with self.subTest(table=label):
                scope = f"append-default-{label}"
                if keyless:
                    connector, _ = self._keyless_connector(registration_scope=scope)
                else:
                    connector = self.connector(FakeBridge(), registration_scope=scope)
                connector.options.pop("snapshot.mode")
                self.assertEqual(
                    connector.read_table_metadata("app.orders", dict(options))["ingestion_type"],
                    "append",
                )
                rows, offset = connector.read_table("app.orders", {}, dict(options))
                self.assertEqual(sorted(r["value"] for r in rows), ["a", "b"])
                self.assertEqual(offset["phase"], "stream")

    def test_a_malformed_tombstone_option_is_rejected(self):
        connector, _ = self._keyless_connector()

        with self.assertRaisesRegex(ValueError, "append.delete.tombstones"):
            connector.read_table_metadata("app.orders", {"append.delete.tombstones": "maybe"})
        with self.assertRaisesRegex(ValueError, "append.delete.tombstones"):
            self._keyless_connector(**{"append.delete.tombstones": "maybe"})

    def test_a_malformed_append_opt_in_is_rejected(self):
        connector, _ = self._keyless_connector()

        with self.assertRaisesRegex(ValueError, "append.only.ingestion"):
            connector.read_table_metadata("app.orders", {"append.only.ingestion": "maybe"})

    def test_a_keyed_table_may_opt_into_append(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)

        metadata = connector.read_table_metadata("app.orders", dict(self.APPEND))

        self.assertEqual(metadata["ingestion_type"], "append")
        self.assertEqual(
            metadata["primary_keys"], [], "append reports no keys even when the table has one"
        )

    def test_an_unsupported_column_is_left_out_with_one_warning(self):
        # The rest of the table is ingested, and streamed, as if exclude_columns listed the
        # column; the warning names it once per process, not on every read.
        informix_module._STATE_VALIDATION_COORDINATOR.unsupported_column_warnings.clear()
        bridge = FakeBridge()
        table = _table(name="documents", cdc=False)
        table["columns"][1]["type_name"] = "TEXT"
        bridge.tables.append(table)
        connector = self.connector(bridge)

        with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
            metadata = connector.read_table_metadata("app.documents", {})
            schema = connector.get_table_schema("app.documents", {})
            connector.read_table_metadata("app.documents", {})

        self.assertEqual(metadata["ingestion_type"], "cdc_with_deletes")
        self.assertEqual(metadata["primary_keys"], ["id"])
        self.assertIn("id", schema.fieldNames())
        self.assertNotIn("value", schema.fieldNames())
        warnings = [line for line in logs.output if "app.documents" in line]
        self.assertEqual(len(warnings), 1)
        self.assertIn("value (TEXT)", warnings[0])

    def test_generated_available_now_base_installs_connector_callback(self):
        class TriggerBase:
            pass

        Wrapped = _informix_available_now_base(TriggerBase)

        class LakeflowStreamReader(Wrapped):
            def __init__(self):
                self.lakeflow_connect = mock.Mock()
                self.options = {"tableName": "members", "isDeleteFlow": "true"}

            def prepareForTriggerAvailableNow(self):
                raise AssertionError("shared no-op was not replaced")

        with self.assertLogs(informix_modules.LOGGER, level="INFO") as captured:
            reader = LakeflowStreamReader()
            second = LakeflowStreamReader()
        reader.prepareForTriggerAvailableNow()
        reader.lakeflow_connect.prepare_for_trigger_available_now.assert_called_once_with()
        first_scope = reader.lakeflow_connect.set_registration_scope.call_args.args[0]
        second_scope = second.lakeflow_connect.set_registration_scope.call_args.args[0]
        self.assertRegex(first_scope, r"^[0-9a-f]{32}$")
        self.assertEqual(first_scope, second_scope)
        self.assertEqual(len(captured.output), 2)
        for message in captured.output:
            self.assertIn(f"scope={first_scope}", message)
            self.assertIn("table=members", message)
            self.assertIn("role=delete", message)

    def test_generated_available_now_base_wraps_the_partitioned_reader(self):
        # The partitioned proxy is the default stream reader for CDC-capable tables.
        # It must get the same registration-scope setter and AvailableNow hook as the
        # simple reader; its replay goes through get_partitions, so it needs (and
        # gets) no readBetweenOffsets.
        class TriggerBase:
            pass

        Wrapped = _informix_available_now_base(TriggerBase)

        class LakeflowPartitionedStreamReader(Wrapped):
            def __init__(self):
                self.lakeflow_connect = mock.Mock()
                self.options = {"tableName": "members"}

            def prepareForTriggerAvailableNow(self):
                raise AssertionError("shared no-op was not replaced")

        reader = LakeflowPartitionedStreamReader()
        reader.prepareForTriggerAvailableNow()
        reader.lakeflow_connect.prepare_for_trigger_available_now.assert_called_once_with()
        scope = reader.lakeflow_connect.set_registration_scope.call_args.args[0]
        self.assertRegex(scope, r"^[0-9a-f]{32}$")
        self.assertFalse(hasattr(reader, "readBetweenOffsets"))

        class SomethingElse(Wrapped):
            def __init__(self):
                self.lakeflow_connect = mock.Mock()

        SomethingElse().lakeflow_connect.set_registration_scope.assert_not_called()

    def test_a_bridge_factory_set_for_the_process_makes_the_bridge(self):
        made = []

        def factory(options):
            made.append(options)
            return FakeBridge()

        informix_module.set_bridge_factory(factory)
        self.addCleanup(informix_module.set_bridge_factory, PurePythonInformixBridge)
        connector = InformixLakeflowConnect(
            {
                "database": "demo",
                "snapshot.staging.location": self._shared_state.name,
                "lakebase.password": "p",
            }
        )
        self.assertIsInstance(connector._bridge, FakeBridge)
        self.assertEqual(len(made), 1)

    def test_stream_checkpoint_migrates_to_current_update_scope(self):
        old_scope = "94368468-bc2d-4797-868d-0cb9e19a5610" "_@_11111111-1111-4111-8111-111111111111"
        current_scope = (
            "94368468-bc2d-4797-868d-0cb9e19a5610" "_@_22222222-2222-4222-8222-222222222222"
        )
        checkpoint = _stream_offset()
        checkpoint["pipeline_scope"] = old_scope
        connector = self.connector(FakeBridge())
        connector.set_registration_scope(current_scope)

        rows, migrated = connector.read_table("app.orders", checkpoint, {})

        self.assertEqual(list(rows), [])
        self.assertEqual(migrated["pipeline_scope"], current_scope)

    def test_delete_bootstrap_never_starts_ahead_of_the_data_channel(self):
        # The scope-independent fallback must resume at or behind the upsert
        # reader. Re-reading a delete is idempotent under apply_as_deletes;
        # starting ahead of the data channel would silently skip one.
        pipeline_id = "94368468-bc2d-4797-868d-0cb9e19a5610"
        first_scope = f"{pipeline_id}_@_11111111-1111-4111-8111-111111111111"
        second_scope = f"{pipeline_id}_@_22222222-2222-4222-8222-222222222222"

        upsert = self.connector(FakeBridge())
        upsert.set_registration_scope(first_scope)
        _, checkpoint = upsert.read_table("app.orders", {}, {})

        resumed = self.connector(FakeBridge())
        resumed.set_registration_scope(second_scope)
        carried = dict(checkpoint)
        carried["pipeline_scope"] = first_scope
        list(resumed.read_table("app.orders", carried, {})[0])

        delete_connector = self.connector(FakeBridge())
        delete_connector.set_registration_scope(second_scope)
        _, bootstrap = self._bootstrap_delete_reader(delete_connector)

        self.assertEqual(
            int(bootstrap["commit_lsn"]),
            int(checkpoint.get("begin_lsn") or checkpoint["commit_lsn"]),
            "delete bootstrap must use the resumed upsert's exact restart LSN",
        )

    def test_delete_bootstrap_reads_shared_state_once_not_per_microbatch(self):
        # The fallback lives on the `not start_offset` bootstrap branch, so a
        # checkpointed delete microbatch must never touch the Volume for it.
        pipeline_id = "94368468-bc2d-4797-868d-0cb9e19a5610"
        first_scope = f"{pipeline_id}_@_11111111-1111-4111-8111-111111111111"
        second_scope = f"{pipeline_id}_@_22222222-2222-4222-8222-222222222222"

        upsert = self.connector(FakeBridge())
        upsert.set_registration_scope(first_scope)
        _, checkpoint = upsert.read_table("app.orders", {}, {})
        resumed = self.connector(FakeBridge())
        resumed.set_registration_scope(second_scope)
        carried = dict(checkpoint)
        carried["pipeline_scope"] = first_scope
        list(resumed.read_table("app.orders", carried, {})[0])

        delete_connector = self.connector(FakeBridge())
        delete_connector.set_registration_scope(second_scope)
        _, offset = self._bootstrap_delete_reader(delete_connector)
        self.assertEqual(offset.get("phase"), "stream")

        with mock.patch.object(
            delete_connector,
            "_read_immutable_head",
            side_effect=AssertionError("checkpointed delete microbatch must not read state"),
        ):
            for _ in range(3):
                _, offset = delete_connector.read_table_deletes("app.orders", offset, {})

    def test_delete_bootstrap_declines_when_no_schema_node_exists(self):
        # With neither scoped records nor a schema node (genuine first run,
        # upsert still snapshotting) the reader must keep returning an empty
        # offset rather than invent a boundary.
        pipeline_id = "94368468-bc2d-4797-868d-0cb9e19a5610"
        scope = f"{pipeline_id}_@_33333333-3333-4333-8333-333333333333"
        delete_connector = self.connector(FakeBridge())
        delete_connector.set_registration_scope(scope)

        rows, offset = self._bootstrap_delete_reader(delete_connector)

        self.assertEqual(list(rows), [])
        self.assertIsNone(offset.get("phase"))

    def test_delete_bootstrap_declines_an_unretained_schema_node_boundary(self):
        # A node whose start_lsn has aged out of the logical log cannot be used:
        # advancing to the minimum retained LSN could skip deletes committed in
        # between, so the reader must decline instead.
        pipeline_id = "94368468-bc2d-4797-868d-0cb9e19a5610"
        first_scope = f"{pipeline_id}_@_11111111-1111-4111-8111-111111111111"
        second_scope = f"{pipeline_id}_@_22222222-2222-4222-8222-222222222222"

        upsert = self.connector(FakeBridge())
        upsert.set_registration_scope(first_scope)
        _, checkpoint = upsert.read_table("app.orders", {}, {})
        resumed = self.connector(FakeBridge())
        resumed.set_registration_scope(second_scope)
        carried = dict(checkpoint)
        carried["pipeline_scope"] = first_scope
        list(resumed.read_table("app.orders", carried, {})[0])

        aged = FakeBridge()
        aged.minimum = int(checkpoint["commit_lsn"]) + 1
        delete_connector = self.connector(aged)
        delete_connector.set_registration_scope(second_scope)

        rows, offset = self._bootstrap_delete_reader(delete_connector)

        self.assertEqual(list(rows), [])
        self.assertIsNone(offset.get("phase"))

    def test_registration_scope_exists_before_schema_discovery(self):
        class TriggerBase:
            pass

        previous = informix_module._INFORMIX_REGISTRATION_CONTEXT["scope"]
        try:
            _informix_available_now_base(TriggerBase)
            connector = InformixLakeflowConnect(
                {
                    "hostname": "informix.example",
                    "server": "ol_informix",
                    "database": "demo",
                    "snapshot.staging.location": "/Volumes/test/default/informix_state",
                    "lakebase.password": "test-state-password",
                }
            )

            self.assertRegex(connector._registration_scope, r"^[0-9a-f]{32}$")
            self.assertIsNotNone(connector._registration_table_cache_key())
        finally:
            informix_module._INFORMIX_REGISTRATION_CONTEXT["scope"] = previous

    def test_canonically_generated_reader_executes_available_now_callback(self):
        generated = importlib.import_module(
            "databricks.labs.community_connector.sources.informix."
            "_generated_informix_python_source"
        )

        class Registry:
            def register(self, source):
                self.source = source

        spark = types.SimpleNamespace(dataSource=Registry())
        generated.register_lakeflow_source(spark)
        # Registration can be invoked repeatedly in notebook/pipeline analysis.
        generated.register_lakeflow_source(spark)
        source = spark.dataSource.source(
            {
                "hostname": "informix.example",
                "server": "ol_informix",
                "database": "demo",
                "snapshot.staging.location": "/Volumes/test/default/informix_state",
                "lakebase.password": "test-state-password",
            }
        )
        self.assertRegex(source.lakeflow_connect._registration_scope, r"^[0-9a-f]{32}$")
        self.assertIsNotNone(source.lakeflow_connect._registration_table_cache_key())
        method = spark.dataSource.source.simpleStreamReader
        closure = dict(
            zip(method.__code__.co_freevars, (cell.cell_contents for cell in method.__closure__))
        )
        reader_type = closure["LakeflowStreamReader"]
        reader = reader_type.__new__(reader_type)
        reader.lakeflow_connect = mock.Mock()

        reader.prepareForTriggerAvailableNow()

        reader.lakeflow_connect.prepare_for_trigger_available_now.assert_called_once_with()

    def test_triggered_read_goes_on_past_an_idle_poll_short_of_its_high_water(self):
        # The log reader went idle at 120 while the update's boundary is 150: not caught
        # up. The offset moves to 120 -- so AvailableNow sees progress -- and the next
        # poll resumes there, finds the change at 130, and only a poll idle at 150
        # reaches the boundary.
        bridge = self._PollBridge(
            {
                100: [{"op": "TIMEOUT", "lsn": 120}],
                120: self._tx(9, 125, {"id": 3, "value": "c"}, 130)
                + [{"op": "TIMEOUT", "lsn": 150}],
                150: [{"op": "TIMEOUT", "lsn": 150}],
            }
        )
        bridge.now = 150
        connector = self.connector(bridge)
        connector.prepare_for_trigger_available_now()
        start = _stream_offset(100)

        rows, first = connector.read_table("app.orders", start, {})
        self.assertEqual(list(rows), [])
        self.assertEqual(
            (first["commit_lsn"], first["begin_lsn"], first["tx_id"]), ("120", "120", None)
        )
        self.assertNotIn("trigger_generation", {k for k, v in first.items() if v is not None})

        rows, second = connector.read_table("app.orders", first, {})
        self.assertEqual([row["id"] for row in list(rows)], [3])
        self.assertEqual(bridge.change_reads[-1][1], 120)
        self.assertEqual(second["commit_lsn"], "150")  # idle at the boundary: moved there
        self.assertEqual(second["trigger_high_water"], "150")

        rows, third = connector.read_table("app.orders", second, {})
        self.assertEqual(list(rows), [])
        self.assertEqual(third, second)  # unchanged: AvailableNow is drained

    def test_an_available_now_update_lands_changes_behind_an_idle_poll(self):
        # Spark ends an AvailableNow update at the first read that returns its start
        # offset. Before the fix the idle poll at 120 was taken as caught up and the
        # update ended there, leaving the change at 130 for the next update.
        bridge = self._PollBridge(
            {
                100: [{"op": "TIMEOUT", "lsn": 120}],
                120: self._tx(9, 125, {"id": 3, "value": "c"}, 130)
                + [{"op": "TIMEOUT", "lsn": 150}],
                150: [{"op": "TIMEOUT", "lsn": 150}],
            }
        )
        bridge.now = 150
        connector = self.connector(bridge)
        connector.prepare_for_trigger_available_now()
        start, landed = _stream_offset(100), []
        for _ in range(10):
            rows, end = connector.read_table("app.orders", start, {})
            landed += [row["id"] for row in rows]
            if end == start:
                break
            start = end
        self.assertEqual(landed, [3])

    def test_triggered_stream_stops_at_initial_high_water(self):
        bridge = FakeBridge()
        bridge.now = 105
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 8, "lsn": 106},
            {"op": "INSERT", "tx_id": 8, "lsn": 107, "row": {"id": 1, "value": "later"}},
            {"op": "COMMIT", "tx_id": 8, "lsn": 110},
        ]
        start = _stream_offset(100)
        connector = self.connector(bridge)
        connector.prepare_for_trigger_available_now()

        changes, end = connector.read_table("app.orders", start, {})

        self.assertEqual(list(changes), [])
        self.assertEqual(end["commit_lsn"], start["commit_lsn"])
        self.assertRegex(end["trigger_generation"], r"^[0-9a-f]{32}$")

    def test_triggered_readers_share_one_high_water(self):
        first_bridge = FakeBridge()
        first_bridge.now = 105
        second_bridge = FakeBridge()
        second_bridge.now = 110
        common = {"port": "9089", "user": "alice"}
        first = self.connector(first_bridge, **common, tableName="app.orders", isDeleteFlow="false")
        second = self.connector(
            second_bridge, **common, tableName="app.orders", isDeleteFlow="true"
        )
        _, checkpoint = first.read_table("app.orders", {}, {})
        first.prepare_for_trigger_available_now()
        first.read_table("app.orders", checkpoint, {})
        self.assertEqual(first._trigger_boundaries["demo.app.orders"][0], 105)
        second.prepare_for_trigger_available_now()
        second.read_table_deletes("app.orders", checkpoint, {})

        self.assertEqual(second._trigger_boundaries["demo.app.orders"][0], 105)
        self.assertEqual(
            second._trigger_boundaries["demo.app.orders"][1],
            first._trigger_boundaries["demo.app.orders"][1],
        )
        self.assertEqual(second_bridge.validated_initial, [])

        second_bridge.now = 120
        second.prepare_for_trigger_available_now()
        self.assertNotIn("demo.app.orders", second._trigger_boundaries)

    def test_reused_reader_captures_new_boundary_for_next_available_now_update(self):
        bridge = FakeBridge()
        bridge.now = 105
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.orders", {}, {})
        connector.prepare_for_trigger_available_now()
        _, first_end = connector.read_table("app.orders", checkpoint, {})
        first_boundary = connector._trigger_boundaries["demo.app.orders"]
        first_generation = first_boundary[1]
        next_checkpoint = {
            **first_end,
            "begin_lsn": "105",
            "change_lsn": "105",
            "commit_lsn": "105",
            "trigger_generation": first_generation,
            "trigger_high_water": str(first_boundary[0]),
        }

        bridge.now = 120
        connector.set_registration_scope("e" * 32)
        connector.prepare_for_trigger_available_now()
        connector.read_table("app.orders", next_checkpoint, {})

        self.assertEqual(connector._trigger_boundaries["demo.app.orders"][0], 120)
        self.assertNotEqual(connector._trigger_boundaries["demo.app.orders"][1], first_generation)

    def test_available_now_reuses_frozen_boundary_after_generation_is_checkpointed(self):
        bridge = FakeBridge()
        _, checkpoint = self.connector(bridge).read_table("app.orders", {}, {})
        bridge.now = 105
        connector = self.connector(bridge)
        connector.prepare_for_trigger_available_now()
        table = Table.parse(_table(), "demo")

        first = connector._shared_trigger_boundary(table, checkpoint)
        bridge.now = 125
        advanced = {
            **checkpoint,
            "trigger_generation": first[1],
            "trigger_high_water": str(first[0]),
        }
        second = connector._shared_trigger_boundary(table, advanced)

        self.assertEqual(second, first)

    def test_concurrent_pipelines_keep_trigger_boundaries_isolated(self):
        seed_bridge = FakeBridge()
        _, seed = self.connector(seed_bridge).read_table("app.orders", {}, {})
        checkpoint_a = {
            **seed,
            "trigger_generation": "a" * 32,
            "trigger_high_water": seed["commit_lsn"],
        }
        checkpoint_b = {
            **seed,
            "trigger_generation": "b" * 32,
            "trigger_high_water": seed["commit_lsn"],
        }

        upsert_a_bridge = FakeBridge()
        upsert_a_bridge.now = 105
        upsert_a = self.connector(upsert_a_bridge, registration_scope="pipeline-a")
        upsert_a.prepare_for_trigger_available_now()
        upsert_a.read_table("app.orders", checkpoint_a, {})

        upsert_b_bridge = FakeBridge()
        upsert_b_bridge.now = 110
        upsert_b = self.connector(upsert_b_bridge, registration_scope="pipeline-b")
        upsert_b.prepare_for_trigger_available_now()
        upsert_b.read_table("app.orders", checkpoint_b, {})

        delete_a = self.connector(FakeBridge(), registration_scope="pipeline-a")
        delete_a.prepare_for_trigger_available_now()
        delete_a.read_table_deletes("app.orders", checkpoint_a, {})
        delete_b = self.connector(FakeBridge(), registration_scope="pipeline-b")
        delete_b.prepare_for_trigger_available_now()
        delete_b.read_table_deletes("app.orders", checkpoint_b, {})

        self.assertEqual(delete_a._trigger_boundaries["demo.app.orders"][0], 105)
        self.assertEqual(delete_b._trigger_boundaries["demo.app.orders"][0], 110)
        self.assertNotEqual(
            delete_a._trigger_boundaries["demo.app.orders"][1],
            delete_b._trigger_boundaries["demo.app.orders"][1],
        )

    def test_trigger_boundary_allows_divergent_channel_lsns(self):
        bridge = FakeBridge()
        _, upsert_checkpoint = self.connector(bridge).read_table("app.orders", {}, {})
        delete_checkpoint = {
            **upsert_checkpoint,
            "begin_lsn": "80",
            "change_lsn": "80",
            "commit_lsn": "80",
        }
        bridge.now = 125
        upsert = self.connector(bridge)
        upsert.prepare_for_trigger_available_now()
        upsert.read_table("app.orders", upsert_checkpoint, {})
        delete = self.connector(FakeBridge())
        delete.prepare_for_trigger_available_now()
        delete.read_table_deletes("app.orders", delete_checkpoint, {})

        self.assertEqual(
            delete._trigger_boundaries["demo.app.orders"],
            upsert._trigger_boundaries["demo.app.orders"],
        )

    def test_atomic_coordination_does_not_require_runtime_pipeline_update_identity(self):
        bridge = FakeBridge()
        bridge.now = 105
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 8, "lsn": 106},
            {"op": "INSERT", "tx_id": 8, "lsn": 107, "row": {"id": 1}},
            {"op": "COMMIT", "tx_id": 8, "lsn": 110},
        ]
        connector = self.connector(bridge)
        connector.prepare_for_trigger_available_now()

        _, checkpoint = connector.read_table("app.orders", _stream_offset(), {})

        self.assertRegex(checkpoint["trigger_generation"], r"^[0-9a-f]{32}$")

    def test_a_delete_flow_bootstraps_at_a_floor_its_channel_starts_schema_descends_from(self):
        # The delete flow never checkpointed while the upsert reader stepped to a new schema
        # and read on in an earlier update. Its floor is the snapshot's, under the schema
        # before the step; the channel start's schema descends from it, so the delete flow
        # seeds at the floor under that schema and steps itself, keeping the deletes
        # committed between the snapshot and the upsert resume position.
        bridge = FakeBridge()
        updates = {
            name: f"{self._FLOOR_PIPELINE}_@_{update}"
            for name, update in (
                ("update-1", "22222222-2222-2222-2222-222222222222"),
                ("update-2", "33333333-3333-3333-3333-333333333333"),
                ("update-3", "44444444-4444-4444-4444-444444444444"),
            )
        }

        def connector(name):
            reader = self.connector(bridge)
            reader.set_registration_scope(updates[name])
            return reader

        _, snapshot = connector("update-1").read_table("app.orders", {}, {})
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 110
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 94},
            {
                "op": "DELETE",
                "tx_id": 7,
                "lsn": 95,
                "table": "demo:app.orders",
                "row": {"id": 1, "value": "a", "added": None},
            },
            {"op": "COMMIT", "tx_id": 7, "lsn": 96},
            {"op": "BEGIN", "tx_id": 8, "lsn": 100},
            {
                "op": "INSERT",
                "tx_id": 8,
                "lsn": 101,
                "table": "demo:app.orders",
                "row": {"id": 9, "value": "n", "added": 2},
            },
            {"op": "COMMIT", "tx_id": 8, "lsn": 102},
            {"op": "TIMEOUT", "lsn": 110},
        ]
        upsert = snapshot
        for _ in range(3):
            _, upsert = connector("update-2").read_table("app.orders", upsert, {})
        self.assertEqual(upsert["commit_lsn"], "102")
        connector("update-3").read_table("app.orders", upsert, {})

        _, seed = connector("update-3").read_table_deletes("app.orders", {}, {})

        self.assertEqual(seed["commit_lsn"], snapshot["commit_lsn"])
        self.assertEqual(seed["schema_id"], snapshot["schema_id"])
        rows, _ = connector("update-3").read_table_deletes("app.orders", seed, {})
        self.assertEqual([(row["id"], row["_informix_op"]) for row in rows], [(1, "d")])

    def test_a_refusal_stays_with_the_update_that_recorded_it(self):
        bridge = FakeBridge()
        checkpoint = self._checkpoint_then_add_a_column(bridge, {})
        refused = InformixError("cdc_startcapture failed with Informix error -83713")
        with mock.patch.object(informix_module.time, "sleep"):
            with mock.patch.object(bridge, "validate_initial_lsn", side_effect=refused):
                with self.assertRaises(InformixError):
                    self.connector(bridge).read_table("app.orders", checkpoint, {})
            next_update = self.connector(bridge)
            next_update.set_registration_scope(hashlib.sha256(b"next-update").hexdigest()[:32])

            _, yielded = next_update.read_table_deletes("app.orders", checkpoint, {})

        self.assertEqual(yielded["schema_transition_retry_count"], 1)

    def test_a_delete_reader_with_no_checkpoint_starts_at_the_snapshot_floor(self):
        # A triggered update ran the delete flow before its upsert flow: with no start of
        # this update to wait for, it gave up, with no checkpoint, in every update. It
        # starts at the floor of the pipeline's snapshot instead, and so gets the delete
        # made since, also when its upsert flow has yet to read in this update.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        _, snapshot = reader(2, "full_refresh").read_table("app.orders", {}, {})
        self.assertEqual(snapshot["phase"], "stream")
        bridge.now = 120
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 101},
            {"op": "DELETE", "tx_id": 7, "lsn": 102, "row": {"id": 1, "value": "a"}},
            {"op": "COMMIT", "tx_id": 7, "lsn": 103},
        ]
        later = reader(3)
        later.prepare_for_trigger_available_now()

        rows, seeded = later.read_table_deletes("app.orders", {}, {})
        self.assertEqual(list(rows), [])
        self.assertEqual(seeded["commit_lsn"], snapshot["commit_lsn"])
        self.assertEqual(seeded["floor_seed"], snapshot["pipeline_scope"])
        rows, end = later.read_table_deletes("app.orders", seeded, {})
        self.assertEqual([(row["id"], row["_informix_op"]) for row in rows], [(1, "d")])
        self.assertEqual(end["floor_seed"], snapshot["pipeline_scope"])

        # The upsert reader's start in this update leaves the floor as it was: confirmed.
        later.read_table("app.orders", snapshot, {})
        rows, confirmed = later.read_table_deletes("app.orders", end, {})
        self.assertEqual(list(rows), [])
        self.assertNotIn("floor_seed", confirmed)
        self.assertEqual(confirmed["commit_lsn"], end["commit_lsn"])

    def test_an_own_start_starts_again_at_a_later_updates_floor(self):
        # The refresh emptied the target and failed; a later update's snapshot filled it, on
        # a source since rebuilt. That floor dropped the mark and the position stood: it read
        # on at 120, past the rebuilt log's end, and missed what the new snapshot started at.
        # Another update's floor restarts it there, as a floor seed's does (291).
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        reader(2, "full_refresh").read_table("app.orders", {}, {})
        bridge.now = 120
        _, seeded = reader(3, "full_refresh").read_table_deletes("app.orders", {}, {})
        later = reader(4, "continue")
        _, waiting = later.read_table_deletes("app.orders", seeded, {})
        bridge.now = 70  # the rebuilt source's log is behind the refresh's start
        later.read_table("app.orders", {}, {})

        with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
            _, again = later.read_table_deletes("app.orders", waiting, {})

        self.assertIn("has since replaced", "\n".join(logs.output))
        self.assertEqual(again["commit_lsn"], "70")
        # Marked with the floor it starts again at, which the next batch confirms.
        self.assertEqual(again["floor_seed"], later._pipeline_scope())
        self.assertNotIn("seed_floor", again)
        _, on = later.read_table_deletes("app.orders", again, {})
        self.assertNotIn("floor_seed", on)

    def test_a_floor_seed_goes_on_across_a_resnapshot_that_replaced_its_floor(self):
        # auto_snapshot resnapshotted the upsert reader's expired checkpoint, with the floor
        # out of the log: the floor it published read as a snapshot that emptied the target
        # (291), and the position, still in the log, started again at it, past the deletes
        # between, of rows the destination kept.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        options = {"snapshot.mode": "auto_snapshot"}
        reader(2, "full_refresh").read_table("app.orders", {}, dict(options))
        later = reader(4)
        _, seeded = later.read_table_deletes("app.orders", {}, options)
        bridge.now = 130
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 124},
            {"op": "DELETE", "tx_id": 7, "lsn": 125, "row": {"id": 1, "value": "a"}},
            {"op": "COMMIT", "tx_id": 7, "lsn": 126},
            {"op": "TIMEOUT", "lsn": 126},
        ]
        _, ahead = later.read_table_deletes("app.orders", seeded, options)
        self.assertEqual((ahead["commit_lsn"], ahead["floor_seed"]), ("126", seeded["floor_seed"]))
        bridge.minimum, bridge.now, bridge.changes = 100, 150, []
        expired = dict(
            _stream_offset(50), pipeline_scope=f"{uuid.UUID(int=21)}_@_{uuid.UUID(int=2)}"
        )
        later.read_table("app.orders", expired, dict(options))
        self.assertEqual(self._floor(later)["snapshot_scope"], later._pipeline_scope())
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 8, "lsn": 134},
            {"op": "DELETE", "tx_id": 8, "lsn": 135, "row": {"id": 2, "value": "b"}},
            {"op": "COMMIT", "tx_id": 8, "lsn": 136},
        ]

        with self.assertNoLogs(informix_modules.LOGGER, level="WARNING"):
            rows, on = later.read_table_deletes("app.orders", ahead, options)

        self.assertEqual([(row["id"], row["_informix_op"]) for row in rows], [(2, "d")])
        self.assertNotIn("floor_seed", on)

    def test_an_auto_snapshot_resnapshot_keeps_a_floor_still_in_the_log(self):
        # auto_snapshot resnapshots into a destination it does not empty: the first
        # snapshot's rows stay, and the deletes after its floor still apply to them. Its
        # boundary replaced the floor, which sent a delete reader past retained deletes of
        # rows the new snapshot no longer had. The floor stays while it is in the log, also
        # in a selective refresh of other tables (the update reads as a full refresh, but
        # this table's checkpoint and rows are left); a floor that has left the log takes
        # the new boundary.
        options = {"snapshot.mode": "auto_snapshot", "snapshot.page.size": "1"}
        for number, (case, request, minimum, expected) in enumerate(
            (
                ("retained", "continue", 85, "90"),
                ("selective refresh of another table", "full_refresh", 85, "90"),
                ("aged out", "continue", 95, "150"),
            )
        ):
            with self.subTest(case=case):
                bridge = FakeBridge()
                pipeline = uuid.UUID(int=150 + number)

                def reader(update, request, bridge=bridge, pipeline=pipeline):
                    connector = self.connector(bridge)
                    connector.set_registration_scope(f"{pipeline}_@_{uuid.UUID(int=update)}")
                    connector.set_update_request(request)
                    return connector

                _, first = reader(2, "full_refresh").read_table("app.orders", {}, {})
                self.assertEqual(first["commit_lsn"], "90")
                bridge.minimum, bridge.now = minimum, 150
                checkpoint = dict(
                    _stream_offset(100), begin_lsn="80", pipeline_scope=first["pipeline_scope"]
                )
                _, end = reader(3, request).read_table("app.orders", checkpoint, dict(options))
                self.assertEqual(end["commit_lsn"], "150")

                _, seed = reader(4, "continue").read_table_deletes("app.orders", {}, dict(options))

                self.assertEqual(seed["commit_lsn"], expected)

    def test_a_resnapshots_delete_seed_keeps_the_floor_in_a_refresh_of_other_tables(self):
        # auto_snapshot resnapshotted a table a selective refresh left alone: its floor stays
        # (the destination keeps its rows), and the delete reader past the log, in that same
        # update, seeded at the resnapshot's boundary instead, skipping the deletes between,
        # since the floor was not looked at in any full refresh.
        options = {"snapshot.mode": "auto_snapshot", "snapshot.page.size": "1"}
        bridge = FakeBridge()
        pipeline = uuid.UUID(int=190)

        def reader(update, request):
            connector = self.connector(bridge)
            connector.set_registration_scope(f"{pipeline}_@_{uuid.UUID(int=update)}")
            connector.set_update_request(request)
            return connector

        _, first = reader(2, "full_refresh").read_table("app.orders", {}, {})
        self.assertEqual(first["commit_lsn"], "90")
        bridge.minimum, bridge.now = 85, 150
        checkpoint = dict(
            _stream_offset(100), begin_lsn="80", pipeline_scope=first["pipeline_scope"]
        )
        _, end = reader(3, "selective_refresh").read_table("app.orders", checkpoint, dict(options))
        self.assertEqual(end["commit_lsn"], "150")
        expired = dict(_stream_offset(84), pipeline_scope=first["pipeline_scope"])

        _, seed = reader(3, "selective_refresh").read_table_deletes(
            "app.orders", expired, dict(options)
        )

        self.assertEqual(seed["commit_lsn"], "90")

    def test_a_snapshot_from_no_checkpoint_replaces_a_retained_floor(self):
        # A snapshot from no checkpoint lands in a destination that is new or emptied. The
        # floor was kept unless the pipelines API said "full refresh": an automatic retry
        # of a failed full refresh (cause RETRY_ON_FAILURE, read as "continue") and an
        # update the API could not describe (None) kept the floor of the emptied rows, and
        # a delete reader seeded at it read deletes from before the new snapshot, on a
        # rebuilt source from a log the table was not yet logged in.
        for number, request in enumerate(("continue", None, "full_refresh")):
            with self.subTest(request=request):
                bridge = FakeBridge()
                pipeline = uuid.UUID(int=170 + number)

                def reader(update, request, bridge=bridge, pipeline=pipeline):
                    connector = self.connector(bridge)
                    connector.set_registration_scope(f"{pipeline}_@_{uuid.UUID(int=update)}")
                    connector.set_update_request(request)
                    return connector

                _, first = reader(2, "full_refresh").read_table("app.orders", {}, {})
                self.assertEqual(first["commit_lsn"], "90")
                bridge.minimum, bridge.now = 85, 150
                _, again = reader(3, request).read_table("app.orders", {}, {})
                self.assertEqual(again["commit_lsn"], "150")

                _, seed = reader(4, "continue").read_table_deletes("app.orders", {}, {})

                self.assertEqual(seed["commit_lsn"], "150")

    def test_a_delete_position_seeded_in_another_pipeline_reads_on_there(self):
        # A table.migration checkpoint carries a position another pipeline's floor seeded
        # and confirmed. This pipeline's floor says nothing of it: weighed against an old
        # floor of this pipeline's, it started the delete flow again, at this update's start
        # where that floor had left the log, and the deletes before it were lost. It reads
        # on, the mark dropped, with or without a floor here.
        for own_floor in (False, True):
            with self.subTest(own_floor=own_floor):
                bridge = FakeBridge()
                reader = self._floor_updates(bridge)
                reader(2, "full_refresh").read_table("app.orders", {}, {})
                _, seeded = reader(3).read_table_deletes("app.orders", {}, {})
                other = self.connector(bridge)
                other.set_registration_scope(f"{uuid.UUID(int=99)}_@_{uuid.UUID(int=4)}")
                other.set_update_request("continue")
                table = other._table("app.orders", {})
                if own_floor:
                    # From before: a snapshot the log no longer holds.
                    other._publish_delete_snapshot_floor(
                        table, "1" * 32, 50, f"{uuid.UUID(int=99)}_@_{uuid.UUID(int=3)}"
                    )
                    bridge.minimum = 60
                # Its upsert flow, migrated too, has read in this update, after the delete.
                other._publish_upsert_channel_start(
                    table, 104, "1" * 32, _schema_fingerprint(table), other._pipeline_scope()
                )
                bridge.now = 110
                bridge.changes = [
                    {"op": "BEGIN", "tx_id": 7, "lsn": 101},
                    {"op": "DELETE", "tx_id": 7, "lsn": 102, "row": {"id": 1, "value": "a"}},
                    {"op": "COMMIT", "tx_id": 7, "lsn": 103},
                ]

                rows, end = other.read_table_deletes("app.orders", seeded, {})

                self.assertEqual([(row["id"], row["_informix_op"]) for row in rows], [(1, "d")])
                self.assertNotIn("floor_seed", end)
