"""Tests of the collection of abandoned connection identities.

A connection whose hostname, port, server or database changes reads under new namespaces,
and nothing swept its old ones again. Once per state.gc.interval.hours, one reader of each
identity in the Lakebase project looks for the others: an identity's state namespace goes
once nothing of it shows use within state.gc.retention.days, first what it staged under the
reader's staging location, then its rows; a slot namespace's rows go once no slot, waiter,
limit or hint of it shows use.
"""

from __future__ import annotations

import os
import time
import unittest
from unittest import mock

import informix_modules
from databricks.labs.community_connector.sources.informix import lakebase_state
from informix_test_support import FakeBridge, LakeflowContractCase, informix_module

DAY = 86400.0
SCOPE = "94368468-bc2d-4797-868d-0cb9e19a5610_@_33333333-3333-4333-8333-333333333333"


class AbandonedIdentityTests(LakeflowContractCase):
    def _reader(self, **options):
        # A reader of app.orders in a pipeline update, under the identity ``options`` make.
        connector = self.connector(FakeBridge(), **options)
        connector.set_registration_scope(SCOPE)
        return connector, connector._table("app.orders", {})

    def _collect(self, connector, table):
        # A reader's touch, which collects once an interval, with its cleanup run to the end.
        connector._activity_touched.clear()
        connector._touch_table_state(table)
        self._flush_snapshot_cleanup(connector)

    def _connection(self):
        return self._lakebase._connect()

    def _advance(self, days):
        self._lakebase.database.advance(days * DAY)

    def _rows(self, namespace):
        database = self._lakebase.database
        return [key for key in database.records if key[0] == namespace] + [
            key for key in database.handoff if key[0] == namespace
        ]

    def _old_identity(self, port, *, staged_age=None):
        # A reader under ``port`` that read app.orders, and staged a run ``staged_age``
        # seconds old, then went away: its directories as old as the run. Its state
        # namespace and staging root.
        old, table = self._reader(port=str(port))
        old._touch_table_state(table)
        old._publish_immutable_head("schema/app.orders", {"columns": ["id"]})
        namespace = old._lakebase_state_namespace()
        root = os.path.join(self._shared_state.name, namespace)
        if staged_age is not None:
            self._staged_run(root, "a" * 24, staged_age)
            self._age(root, staged_age)
        self._flush_snapshot_cleanup(old)
        return namespace, root

    @staticmethod
    def _age(root, age):
        # Every file and directory under ``root``, and ``root``, ``age`` seconds old.
        moment = time.time() - age
        for path, _, files in os.walk(root, topdown=False):
            for name in files:
                os.utime(os.path.join(path, name), (moment, moment))
            os.utime(path, (moment, moment))

    def test_an_abandoned_identity_loses_its_staging_then_its_rows(self):
        namespace, root = self._old_identity(9089, staged_age=40 * DAY)
        self.assertTrue(self._rows(namespace))
        self._advance(31)
        reader, table = self._reader()
        own = reader._lakebase_state_namespace()
        self.assertNotEqual(own, namespace)
        self._collect(reader, table)
        self.assertFalse(os.path.exists(root))
        self.assertEqual(self._rows(namespace), [])
        self.assertTrue(self._rows(own))

    def test_an_identity_used_within_the_retention_is_kept(self):
        # Each sign of use, 20 days after the identity was last read: a record written, the
        # table read, a stale-state collection run, a CDC handoff parked. A collection 31
        # days after the read keeps every one of them, and takes the identity with none.
        unused, _ = self._old_identity(9090)
        record, _ = self._old_identity(9091)
        read, _ = self._old_identity(9092)
        collected, _ = self._old_identity(9093)
        handoff, _ = self._old_identity(9094)
        self._advance(20)
        connection = self._connection()
        lakebase_state.publish_state_record(connection, record, "late/record", {"v": 1})
        lakebase_state.touch_table_activity(connection, read, f"{read}/activity/p", read, "p", 0)
        lakebase_state.collect_stale_table_state(
            connection, collected, "state-gc/table-activity", 30, 24
        )
        lakebase_state.put_cdc_handoff(connection, handoff, "t", 0, "{}", "fp")
        self._advance(11)
        reader, table = self._reader()
        self._collect(reader, table)
        self.assertEqual(self._rows(unused), [])
        for namespace in (record, read, collected, handoff):
            with self.subTest(namespace=namespace):
                self.assertTrue(self._rows(namespace))

    def test_a_staged_file_newer_than_the_retention_keeps_the_identity(self):
        # A file staged since is in use, or the identity's files can't be told from one
        # that is: the files stay, and so do the rows, which are what names the namespace.
        namespace, root = self._old_identity(9089, staged_age=0)
        self._advance(31)
        reader, table = self._reader()
        self._collect(reader, table)
        self.assertTrue(os.path.isdir(root))
        self.assertTrue(self._rows(namespace))
        # Once as old as the retention, the next interval's collection takes both.
        self._age(root, 40 * DAY)
        self._advance(1.1)
        self._collect(reader, table)
        self.assertFalse(os.path.exists(root))
        self.assertEqual(self._rows(namespace), [])

    def test_the_readers_own_identity_is_never_collected(self):
        # Neither its state, untouched for the retention, nor its slots, none claimed.
        reader, table = self._reader()
        own, own_slots = reader._lakebase_state_namespace(), reader._lakebase_slot_namespace()
        connection = self._connection()
        lakebase_state.publish_state_record(connection, own, "other-table/record", {"v": 1})
        lakebase_state.publish_connection_limit(connection, own_slots, 4, 1)
        lakebase_state.seed_slots(connection, own_slots, 4)
        root = os.path.join(self._shared_state.name, own)
        self._staged_run(root, "b" * 24, 40 * DAY)
        self._advance(31)
        self._collect(reader, table)
        self.assertIn((own, "other-table/record"), self._lakebase.database.records)
        self.assertIn(own_slots, self._lakebase.database.limits)
        self.assertEqual(
            len([key for key in self._lakebase.database.slots if key[0] == own_slots]), 4
        )
        self.assertTrue(os.path.isdir(root))

    def test_an_abandoned_slot_namespace_goes_and_a_returning_bridge_seeds_it_again(self):
        options = {
            "hostname": "localhost",
            "port": "9089",
            "database": "demo",
            "user": "informix",
            "password": "secret",
            "server": "demo_on",
            "lakebase.password": "test-state-password",
            "max.concurrent.connections": "4",
        }
        bridge = informix_module.PurePythonInformixBridge(options)
        bridge._acquire_connection_slot()
        bridge._release_connection_slot()
        abandoned = bridge._lakebase_namespace()
        live = "c" * 24
        database = self._lakebase.database
        connection = self._connection()
        lakebase_state.enqueue_waiter(connection, abandoned, "gone", floor=0, ceiling=4)
        lakebase_state.publish_backlog_hint(connection, abandoned, "endpoint", 7)
        self._advance(31)
        lakebase_state.publish_connection_limit(connection, live, 4, 1)
        reader, table = self._reader()
        self._collect(reader, table)
        for table_rows in (database.slots, database.waiters, database.hints, database.progress):
            self.assertFalse([key for key in table_rows if key[0] == abandoned])
        self.assertNotIn(abandoned, database.limits)
        self.assertIn(live, database.limits)
        # The bridge comes back: it publishes its limit before it seeds, and claims a slot.
        returning = informix_module.PurePythonInformixBridge(options)
        calls = mock.Mock()
        with (
            mock.patch.object(
                informix_module,
                "publish_connection_limit",
                wraps=informix_module.publish_connection_limit,
            ) as publish,
            mock.patch.object(
                informix_module, "seed_slots", wraps=informix_module.seed_slots
            ) as seed,
        ):
            calls.attach_mock(publish, "publish")
            calls.attach_mock(seed, "seed")
            returning._acquire_connection_slot()
            self.addCleanup(returning._release_connection_slot)
        self.assertEqual([name for name, _, _ in calls.mock_calls], ["publish", "seed"])
        self.assertIn(abandoned, database.limits)

    def test_a_slot_namespace_used_within_the_retention_is_kept(self):
        database = self._lakebase.database
        connection = self._connection()
        namespaces = {
            use: f"{index:024x}"
            for index, use in enumerate(("none", "slot", "waiter", "hint", "limit"), 1)
        }
        for namespace in namespaces.values():
            lakebase_state.publish_connection_limit(connection, namespace, 4, 1)
            lakebase_state.seed_slots(connection, namespace, 4)
        self._advance(20)
        # A slot claimed, renewed or released: each stamps renewed_at.
        database.slots[(namespaces["slot"], 2)]["renewed_at"] = database.now()
        lakebase_state.enqueue_waiter(connection, namespaces["waiter"], "w", floor=0, ceiling=4)
        lakebase_state.publish_backlog_hint(connection, namespaces["hint"], "endpoint", 1)
        lakebase_state.publish_connection_limit(connection, namespaces["limit"], 4, 1)
        self._advance(11)
        reader, table = self._reader()
        self._collect(reader, table)
        self.assertNotIn(namespaces["none"], database.limits)
        for use in ("slot", "waiter", "hint", "limit"):
            with self.subTest(use=use):
                self.assertIn(namespaces[use], database.limits)
                self.assertEqual(
                    len([key for key in database.slots if key[0] == namespaces[use]]), 4
                )

    def test_a_collection_takes_ten_identities_at_most_the_longest_unused_first(self):
        connection = self._connection()
        abandoned = [f"{index:024x}" for index in range(1, 13)]
        for namespace in abandoned:
            lakebase_state.publish_state_record(connection, namespace, "record", {"v": 1})
            self._advance(0.01)
        self._advance(31)
        reader, table = self._reader()
        self._collect(reader, table)
        self.assertEqual(
            [namespace for namespace in abandoned if self._rows(namespace)], abandoned[10:]
        )
        # The next interval's takes the rest.
        self._advance(1.1)
        self._collect(reader, table)
        self.assertEqual([namespace for namespace in abandoned if self._rows(namespace)], [])

    def test_one_search_an_interval_for_the_readers_of_an_identity(self):
        found = []

        def search(*args, **kwargs):
            result = lakebase_state.find_abandoned_identities(*args, **kwargs)
            found.append(result is not None)
            return result

        with mock.patch.object(informix_module, "find_abandoned_identities", side_effect=search):
            for _ in range(2):
                reader, table = self._reader()
                self._collect(reader, table)
            self._advance(1.1)
            self._collect(reader, table)
        self.assertEqual(found, [True, False, True])

    def test_a_namespace_not_of_the_connectors_form_is_left(self):
        # Neither searched for, nor a path: it names nothing the connector staged.
        connection = self._connection()
        lakebase_state.publish_state_record(connection, "ns", "record", {"v": 1})
        self._advance(31)
        reader, table = self._reader()
        self._collect(reader, table)
        self.assertTrue(self._rows("ns"))
        for namespace in ("../" + "a" * 21, "A" * 24, "a" * 23):
            with self.subTest(namespace=namespace):
                self.assertFalse(reader._abandoned_staging_cleared(namespace, 30 * DAY))

    def test_a_staging_location_that_does_not_answer_keeps_the_rows(self):
        reader, _ = self._reader()
        namespace = "d" * 24
        root = os.path.normpath(os.path.join(self._shared_state.name, namespace))
        real = os.lstat

        def lstat(path, *args, **kwargs):
            if path == root:
                raise PermissionError(path)
            return real(path, *args, **kwargs)

        with mock.patch.object(os, "lstat", side_effect=lstat):
            self.assertFalse(reader._abandoned_staging_cleared(namespace, 30 * DAY))
        self.assertTrue(reader._abandoned_staging_cleared(namespace, 30 * DAY))

    def test_an_identity_is_kept_for_the_longer_retention_its_own_readers_recorded(self):
        # Its readers keep it 60 days; a collector keeping 30 takes it only after 60. One
        # that keeps 1 day took a continuously read identity's state before its daily touch.
        long_kept, _ = self._old_identity(9089)
        connection = self._connection()
        self._advance(1.1)
        lakebase_state.collect_stale_table_state(
            connection, long_kept, "state-gc/table-activity", 60, 24
        )
        short_kept, _ = self._old_identity(9090)
        self._advance(31)
        reader, table = self._reader()
        self._collect(reader, table)
        self.assertTrue(self._rows(long_kept))
        self.assertEqual(self._rows(short_kept), [])
        self._advance(30)
        self._collect(reader, table)
        self.assertEqual(self._rows(long_kept), [])

    def test_an_identity_being_written_is_left_alone(self):
        # A row of it held by another transaction (FOR UPDATE NOWAIT fails, 55P03): in use.
        namespace, _ = self._old_identity(9089)
        bridge = informix_module.PurePythonInformixBridge(
            {
                "hostname": "localhost",
                "port": "9091",
                "database": "demo",
                "user": "informix",
                "password": "secret",
                "server": "demo_on",
                "lakebase.password": "test-state-password",
            }
        )
        bridge._acquire_connection_slot()
        bridge._release_connection_slot()
        slots = bridge._lakebase_namespace()
        database = self._lakebase.database
        database.busy_namespaces |= {namespace, slots}
        self._advance(31)
        reader, table = self._reader()
        self._collect(reader, table)
        self.assertTrue(self._rows(namespace))
        self.assertIn(slots, database.limits)
        # No longer held, the next interval's collection takes both.
        database.busy_namespaces.clear()
        self._advance(1.1)
        self._collect(reader, table)
        self.assertEqual(self._rows(namespace), [])
        self.assertNotIn(slots, database.limits)

    def test_a_record_written_while_the_delete_ran_takes_it_back(self):
        # A reader back under the identity wrote a new key, which no lock kept out: the rows
        # it relies on stay.
        connection = mock.MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchone.side_effect = [(3,), (0,), (5,), (True,)]
        deleted = lakebase_state.delete_abandoned_state_namespace(
            connection, "e" * 24, 100 * DAY, 30 * DAY
        )
        self.assertEqual(deleted, 0)
        connection.rollback.assert_called_once()
        connection.commit.assert_not_called()
        connection.reset_mock()
        cursor.fetchone.side_effect = [(3,), (0,), (5,), (False,)]
        deleted = lakebase_state.delete_abandoned_state_namespace(
            connection, "e" * 24, 100 * DAY, 30 * DAY
        )
        self.assertEqual(deleted, 5)
        connection.commit.assert_called_once()
        connection.rollback.assert_not_called()

    def test_a_lock_error_other_than_a_held_row_fails_the_delete(self):
        connection = mock.MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        failure = RuntimeError("permission denied")
        failure.sqlstate = "42501"
        cursor.execute.side_effect = failure
        with self.assertRaises(RuntimeError):
            lakebase_state.delete_abandoned_slot_namespace(connection, "e" * 24, 0.0)
        connection.commit.assert_not_called()

    def test_a_warm_bridge_seeds_again_once_its_rows_went(self):
        # Seeded once a limit, a bridge skips seeding; collected meanwhile, its namespace had
        # no slot, and every pass found none until the deadline.
        bridge = informix_module.PurePythonInformixBridge(
            {
                "hostname": "localhost",
                "port": "9089",
                "database": "demo",
                "user": "informix",
                "password": "secret",
                "server": "demo_on",
                "lakebase.password": "test-state-password",
                "max.concurrent.connections": "4",
                "connection.wait.timeout.seconds": "1",
            }
        )
        bridge._acquire_connection_slot()
        bridge._release_connection_slot()
        namespace = bridge._lakebase_namespace()
        self._advance(31)
        removed = lakebase_state.delete_abandoned_slot_namespace(
            self._connection(), namespace, self._lakebase.database.now() - 30 * DAY
        )
        self.assertGreater(removed, 0)
        self.assertNotIn(namespace, self._lakebase.database.limits)
        bridge._acquire_connection_slot()
        self.addCleanup(bridge._release_connection_slot)
        self.assertIn(namespace, self._lakebase.database.limits)

    def test_staged_files_go_one_by_one_and_a_newer_one_stays(self):
        # By the staging sweep, each run judged again: the old run goes and the one staged
        # since stays, with the rows. Taken whole by the table, the newer run went too.
        namespace, root = self._old_identity(9089, staged_age=40 * DAY)
        table_root = os.path.join(root, "a" * 24, "snapshot-page-data")
        newer = os.path.join(table_root, "s2", "cdc-spill", "runs", "r")
        os.makedirs(os.path.join(newer, "page-00000000"))
        open(os.path.join(newer, "page-00000000", "data.json.gz"), "wb").close()
        old = os.path.join(table_root, "s", "cdc-spill", "runs", "r")
        self._advance(31)
        reader, table = self._reader()
        self._collect(reader, table)
        self.assertFalse(os.path.exists(old))
        self.assertTrue(os.path.isdir(newer))
        self.assertTrue(self._rows(namespace))

    def test_a_directory_made_since_the_retention_stays_with_the_rows(self):
        # Empty, it may be where a reader back under the identity is about to stage: only
        # directories unchanged within the retention before the sweep are pruned.
        namespace, root = self._old_identity(9089, staged_age=40 * DAY)
        old = os.path.join(root, "a" * 24, "snapshot-page-data", "s", "cdc-spill", "runs", "r")
        made = os.path.join(root, "b" * 24, "snapshot-page-data", "s3")
        os.makedirs(made)
        self._advance(31)
        reader, table = self._reader()
        self._collect(reader, table)
        self.assertFalse(os.path.exists(old))
        self.assertTrue(os.path.isdir(made))
        self.assertTrue(self._rows(namespace))

    def test_staged_files_are_judged_by_the_identitys_own_retention(self):
        # Its readers keep it 60 days: a file 45 days old is within that, though older than
        # the collector's 30, so it stays, and with it the rows.
        namespace, root = self._old_identity(9089, staged_age=45 * DAY)
        self._advance(1.1)
        lakebase_state.collect_stale_table_state(
            self._connection(), namespace, "state-gc/table-activity", 60, 24
        )
        self._advance(61)
        reader, table = self._reader()
        self._collect(reader, table)
        self.assertTrue(os.path.isdir(root))
        self.assertTrue(self._rows(namespace))

    def test_nothing_is_judged_while_the_volume_does_not_answer(self):
        reader, _ = self._reader()
        namespace = "d" * 24
        reader._snapshot_staging_location = os.path.join(self._shared_state.name, "missing")
        self.assertFalse(reader._abandoned_staging_cleared(namespace, 30 * DAY))
        reader._snapshot_staging_location = "/Volumes/no_catalog_here/schema/volume/staging"
        self.assertFalse(reader._abandoned_staging_cleared(namespace, 30 * DAY))

    def test_a_failed_search_is_logged_and_the_read_goes_on(self):
        reader, table = self._reader()
        with (
            mock.patch.object(
                informix_module, "find_abandoned_identities", side_effect=RuntimeError("down")
            ),
            informix_modules.patched_loggers("warning") as warning,
        ):
            self._collect(reader, table)
        self.assertIn(
            "Cannot look for abandoned connection identities",
            " ".join(str(call.args[0]) for call in warning.call_args_list),
        )

    def test_the_slot_namespace_is_the_bridges(self):
        # Derived from the options as the bridge derives it from its parsed config, the
        # port's default included.
        options = {
            "hostname": " Informix.Example.COM. ",
            "port": "9089",
            "database": "demo",
            "user": "informix",
            "password": "secret",
            "server": " Demo_On ",
            "lakebase.password": "test-state-password",
        }
        for case in (options, {**options, "port": ""}):
            with self.subTest(port=case["port"]):
                reader = object.__new__(informix_module.InformixLakeflowConnect)
                reader.options = case
                bridge = informix_module.PurePythonInformixBridge(case)
                self.assertEqual(reader._lakebase_slot_namespace(), bridge._lakebase_namespace())


class AbandonedIdentityStatementTests(unittest.TestCase):
    # The fake Lakebase models what the statements mean; these hold the statements to it.

    def test_each_delete_judges_its_namespace_again(self):
        state = " ".join(lakebase_state._DELETE_ABANDONED_STATE.split())
        for guard in (
            "(record->>'last_used_at')::double precision",
            "(record->>'last_run_at')::double precision",
            "extract(epoch FROM created_at)",
            "FROM cdc_handoff WHERE namespace = %(namespace)s AND created_at >=",
        ):
            with self.subTest(guard=guard):
                self.assertIn(guard, state)
        slots = " ".join(lakebase_state._DELETE_ABANDONED_SLOTS.split())
        for guard in (
            "DELETE FROM conn_limits AS limits WHERE limits.namespace = %(namespace)s",
            "limits.updated_at < to_timestamp(%(cutoff_epoch)s)",
            "slot.renewed_at >= to_timestamp(%(cutoff_epoch)s)",
            "waiter.heartbeat_at >= to_timestamp(%(cutoff_epoch)s)",
            "hint.updated_at >= to_timestamp(%(cutoff_epoch)s)",
        ):
            with self.subTest(guard=guard):
                self.assertIn(guard, slots)
        for table in (
            "conn_slots",
            "slot_progress",
            "slot_waiters",
            "slot_rr_cursor",
            "slot_rotation",
            "backlog_hints",
        ):
            with self.subTest(table=table):
                self.assertIn(
                    f"DELETE FROM {table} WHERE namespace IN (SELECT namespace FROM released)",
                    slots,
                )
        # Each row judged again as it goes, so one used since the judgment stays.
        for guard, statement in (
            ("AND created_at < to_timestamp((SELECT cutoff FROM kept))", state),
            ("< (SELECT cutoff FROM kept) RETURNING 1", state),
            ("(renewed_at IS NULL OR renewed_at < to_timestamp(%(cutoff_epoch)s))", slots),
            ("AND heartbeat_at < to_timestamp(%(cutoff_epoch)s)", slots),
            ("AND updated_at < to_timestamp(%(cutoff_epoch)s)", slots),
        ):
            with self.subTest(guard=guard):
                self.assertIn(guard, statement)

    def test_a_namespace_is_judged_by_the_retention_its_readers_recorded(self):
        claim = " ".join(lakebase_state._CLAIM_STATE_GC.split())
        self.assertIn("'retention_seconds', %(retention_seconds)s::double precision", claim)
        recorded = "(record->>'retention_seconds')::double precision"
        for statement in (
            lakebase_state._ABANDONED_STATE_NAMESPACES,
            lakebase_state._DELETE_ABANDONED_STATE,
        ):
            with self.subTest(statement=statement[:40]):
                text = " ".join(statement.split())
                self.assertIn(recorded, text)
                self.assertIn("GREATEST(%(retention_seconds)s, COALESCE(MAX(", text)

    def test_each_delete_locks_the_rows_it_judges_without_waiting(self):
        for statement, table in (
            (lakebase_state._LOCK_STATE_RECORDS, "state_records"),
            (lakebase_state._LOCK_CDC_HANDOFFS, "cdc_handoff"),
            (lakebase_state._LOCK_CONN_LIMITS, "conn_limits"),
            (lakebase_state._LOCK_CONN_SLOTS, "conn_slots"),
        ):
            with self.subTest(table=table):
                self.assertIn(
                    f"SELECT 1 FROM {table} WHERE namespace = %(namespace)s FOR UPDATE NOWAIT",
                    " ".join(statement.split()),
                )

    def test_the_searches_leave_the_readers_own_namespaces(self):
        for statement in (
            lakebase_state._ABANDONED_STATE_NAMESPACES,
            lakebase_state._ABANDONED_SLOT_NAMESPACES,
        ):
            with self.subTest(statement=statement[:40]):
                self.assertIn("namespace <> %(namespace)s", statement)
                self.assertIn("LIMIT %(limit)s", statement)
        self.assertIn("'^[0-9a-f]{24}$'", lakebase_state._ABANDONED_STATE_NAMESPACES)


if __name__ == "__main__":
    unittest.main()
