"""Tests of informix_bridge_session.py.

The bridge's sessions: connecting, connection slots, transactions and the catalog.
"""

from __future__ import annotations

import contextlib
import errno
import functools
import os
import socket
import tempfile
import threading
import time
import types
import unittest
from unittest import mock

from informix_test_support import (
    ConnectionCapacityUnavailable,
    FakeBridge,
    InformixError,
    InformixLakeflowConnect,
    LakeflowContractCase,
    PurePythonInformixBridge,
    SqliProtocolError,
    Table,
    _capture_descriptor,
    _CatalogTransport,
    _incremental_reader_offset,
    _no_warnings_from_this_thread,
    _OfflineLakebase,
    _stream_offset,
    _table,
    informix_module,
    informix_modules,
)


class BridgeSessionContractTests(LakeflowContractCase):
    """The contract suite's tests of bridge_session: run against the in-memory bridge."""

    def test_a_state_transaction_a_failed_statement_aborted_is_rolled_back_on_reuse(self):
        # A best-effort state write that failed (a lock timeout, say) left the connection's
        # transaction aborted, and the next mandatory operation on it failed with
        # InFailedSqlTransaction. A connection is rolled back before it serves again, the
        # connector's and its bridge's alike; one whose rollback fails is replaced.
        class Connection:
            closed = False

            def __init__(self, failing=False):
                self.info = types.SimpleNamespace(transaction_status=3)
                self.failing = failing
                self.rollbacks = 0

            def rollback(self):
                if self.failing:
                    raise OSError("server closed the connection")
                self.rollbacks += 1
                self.info.transaction_status = 0

            def close(self):
                self.closed = True

        connector = self.connector(FakeBridge())
        bridge = object.__new__(PurePythonInformixBridge)
        for owner in (connector, bridge):
            with self.subTest(owner=type(owner).__name__):
                connection = owner._lakebase_conn = Connection()
                self.assertIs(owner._lakebase_connection(), connection)
                self.assertIs(owner._lakebase_connection(), connection)
                self.assertEqual(connection.rollbacks, 1)
        broken = bridge._lakebase_conn = Connection(failing=True)
        fresh = Connection()
        fresh.info.transaction_status = 0
        bridge._lakebase = lambda: types.SimpleNamespace(connect=lambda: fresh)
        self.assertIs(bridge._lakebase_connection(), fresh)
        self.assertTrue(broken.closed)
        # 3 is the status both drivers report for an aborted transaction.
        with contextlib.suppress(ImportError):
            import psycopg2.extensions  # noqa: PLC0415

            self.assertEqual(psycopg2.extensions.TRANSACTION_STATUS_INERROR, 3)

    def test_close_releases_bridge_connection_and_capacity_slot(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)

        connector.close()

        self.assertEqual(bridge.released_connections, 1)
        self.assertIsNone(connector._bridge_instance)

    def test_worker_release_failure_does_not_mask_primary_error(self):
        bridge = FakeBridge()
        bridge.list_tables = mock.Mock(side_effect=ValueError("primary failure"))
        bridge.release_connection = mock.Mock(side_effect=RuntimeError("release failure"))
        connector = self.connector(bridge)

        with self.assertRaisesRegex(ValueError, "primary failure") as caught:
            connector.list_tables()

        self.assertIn("release failure", " ".join(caught.exception.__notes__))

    def test_worker_release_failure_restores_private_capacity_mode(self):
        bridge = FakeBridge()
        bridge.release_connection = mock.Mock(side_effect=RuntimeError("release failure"))
        connector = self.connector(bridge)

        with self.assertRaisesRegex(RuntimeError, "release failure"):
            connector.read_table("app.orders", {}, {})

        self.assertNotIn("_informix.nonblocking.connection.capacity", connector.options)

    def test_a_table_the_connector_cannot_read_leaves_the_list_and_warns_if_selected(self):
        bridge = FakeBridge()
        bridge.tables.append({"owner": "app", "name": "blobs", "unreadable": "unsupported type"})
        bridge.tables[2] = dict(_table(name="audit"), columns=[])  # Table.parse refuses it

        with self.assertLogs(informix_modules.LOGGER, "WARNING") as logs:
            self.assertEqual(self.connector(bridge).list_tables(), ["app.orders", "sysadmin.jobs"])
        warned = "\n".join(logs.output)
        self.assertIn("app.blobs", warned)
        self.assertIn("unsupported type", warned)
        self.assertIn("app.audit", warned)

        with informix_modules.patched_loggers("warning") as warn:
            excluded = self.connector(bridge, **{"table.exclude.list": "app.blobs,app.audit"})
            self.assertEqual(excluded.list_tables(), ["app.orders", "sysadmin.jobs"])
        warn.assert_not_called()

    def test_worker_rejects_bridge_without_release_contract(self):
        class IncompleteBridge:
            @staticmethod
            def list_tables():
                return []

        connector = self.connector(IncompleteBridge())

        with self.assertRaisesRegex(InformixError, "release_connection"):
            connector.list_tables()

    def test_missing_release_contract_does_not_mask_primary_error(self):
        class FailingIncompleteBridge:
            @staticmethod
            def list_tables():
                raise ValueError("primary failure")

        connector = self.connector(FailingIncompleteBridge())

        with self.assertRaisesRegex(ValueError, "primary failure") as caught:
            connector.list_tables()

        self.assertIn("release_connection", " ".join(caught.exception.__notes__))

    def test_worker_release_does_not_require_python_311_sys_exception(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)

        with mock.patch.object(
            informix_module.sys,
            "exception",
            side_effect=AssertionError("Python 3.11-only API used"),
            create=True,
        ):
            connector.list_tables()

        self.assertEqual(bridge.released_connections, 1)

    def test_the_state_projects_capacity_is_checked_at_construction(self):
        # Not when a worker first provisions the project.
        self.connector(
            FakeBridge(),
            **{"lakebase.autoscale.min.cu": "1", "lakebase.autoscale.max.cu": "4"},
        )
        for options, message in (
            ({"lakebase.autoscale.min.cu": "4", "lakebase.autoscale.max.cu": "1"}, "no greater"),
            ({"lakebase.autoscale.min.cu": "0"}, "positive"),
            ({"lakebase.autoscale.max.cu": "many"}, "must be numbers"),
            ({"lakebase.suspend.timeout.seconds": "-1"}, ">= 0"),
        ):
            with self.assertRaisesRegex(ValueError, message):
                self.connector(FakeBridge(), **options)

    def test_a_lost_lease_does_not_outlive_the_read_that_lost_it(self):
        # A lease shutdown that could not wait for the running operation leaves the loss
        # standing for that operation to see. If none does, releasing the connection
        # takes it down: both locks are held then, so nobody is left to see it, and the
        # next read's first operation would otherwise fail before it could claim a slot.
        bridge = object.__new__(PurePythonInformixBridge)
        bridge._operation_lock = threading.RLock()
        bridge._connect_lock = threading.RLock()
        bridge._connection_lease_lost = threading.Event()
        bridge._connection_lease_lost.set()
        bridge._lease_loss_unseen = True
        bridge._connected = False
        bridge._release_connection_slot = lambda **_: None
        bridge.release_connection()
        self.assertFalse(bridge._connection_lease_lost.is_set())
        self.assertFalse(bridge._lease_loss_unseen)

    def test_a_release_after_a_lost_lease_asks_the_server_nothing(self):
        # Its loss cleared first, a release of a lease the heartbeat had just lost published
        # the backlog hint, reading the current LSN on a session whose slot another reader
        # held by then: a query outside max.concurrent.connections.
        bridge = object.__new__(PurePythonInformixBridge)
        bridge._operation_lock = threading.RLock()
        bridge._connect_lock = threading.RLock()
        bridge._connection_lease_lost = threading.Event()
        bridge._connection_lease_lost.set()
        bridge._lease_loss_unseen = True
        bridge._connected = True
        bridge._connection_slot = "slot-0001"
        bridge.transport = mock.Mock(spec=["close"])
        bridge._release_connection_slot = lambda **_: None
        with mock.patch.object(bridge, "_publish_connection_backlog_hint") as hint:
            bridge.release_connection()
        hint.assert_not_called()
        bridge.transport.close.assert_called_once()
        self.assertFalse(bridge._connection_lease_lost.is_set())
        self.assertFalse(bridge._connected)

    def test_a_release_on_a_client_the_server_closed_asks_the_server_nothing(self):
        # A client that closed itself (poisoned, or the server's SQ_EXIT) left the bridge
        # connected: the release's backlog hint reconnected it to read the current LSN, then
        # closed it, holding the slot and the locks through a login on every failed read.
        bridge = object.__new__(PurePythonInformixBridge)
        bridge._operation_lock = threading.RLock()
        bridge._connect_lock = threading.RLock()
        bridge._connection_lease_lost = threading.Event()
        bridge._lease_loss_unseen = False
        bridge._connected = True
        bridge._connection_slot = "slot-0001"
        bridge.transport = mock.Mock(spec=["close", "state"])
        bridge.transport.state.name = "POISONED"
        bridge._release_connection_slot = lambda **_: None
        with mock.patch.object(bridge, "_publish_connection_backlog_hint") as hint:
            bridge.release_connection()
        hint.assert_not_called()
        self.assertFalse(bridge._connected)

    def test_the_bridge_reads_the_rows_with_a_null_in_an_index_column(self):
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = mock.Mock(spec=["execute"])
        bridge.transport.execute.side_effect = [[(None, "x")], [], []]
        with (
            mock.patch.object(bridge, "_ensure_connected"),
            mock.patch.object(
                bridge, "_repeatable_read_transaction", return_value=contextlib.nullcontext()
            ),
        ):
            rows = bridge.key_rows("demo.app.t", ["a", "b"], ["a", "b"], None, "X", 5, ["c"])
            bridge.key_rows("demo.app.t", ["a", "b"], ["a"], [7], "X")
            bridge.key_rows("demo.app.t", ["a"], ["a"], None, "X", 1, (), 1000)
        self.assertEqual(rows, [{"a": None, "b": "x"}])
        self.assertEqual(
            [call.args for call in bridge.transport.execute.call_args_list],
            [
                (
                    "SELECT FIRST 5 a,b FROM demo:app.t "
                    "WHERE (a IS NULL OR b IS NULL) AND c IS NOT NULL",
                    (),
                ),
                ("SELECT a,b FROM demo:app.t WHERE a = ?", (7,)),
                ("SELECT SKIP 1000 FIRST 1 a FROM demo:app.t WHERE (a IS NULL)", ()),
            ],
        )

    def test_the_bridge_reads_rows_by_several_sets_of_values_in_one_query(self):
        # The rows an index-ordered scan reads again, each by its index and key values. A
        # NULL among them is asked for as one. Each set is a SELECT of its own, joined by
        # UNION ALL: Informix finds each by the index, where one SELECT with the sets
        # joined by OR reads the whole table (probed on the demo server).
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = mock.Mock(spec=["execute"])
        bridge.transport.execute.return_value = [(7, "x", None)]
        with (
            mock.patch.object(bridge, "_ensure_connected"),
            mock.patch.object(
                bridge, "_repeatable_read_transaction", return_value=contextlib.nullcontext()
            ),
        ):
            rows = bridge.rows_by_values(
                "demo.app.t", ["a", "b", "c"], ["a", "c"], [(7, None), (8, "y")], "X", 9
            )
            self.assertEqual(bridge.rows_by_values("demo.app.t", ["a"], ["a"], [], "X"), [])
        self.assertEqual(rows, [{"a": 7, "b": "x", "c": None}])
        self.assertEqual(
            [call.args for call in bridge.transport.execute.call_args_list],
            [
                (
                    "SELECT a,b,c FROM demo:app.t WHERE (a = ? AND c IS NULL) "
                    "UNION ALL SELECT a,b,c FROM demo:app.t WHERE (a = ? AND c = ?)",
                    (7, 8, "y"),
                )
            ],
        )
        # One set alone, which may be a whole index value, takes the limit.
        with (
            mock.patch.object(bridge, "_ensure_connected"),
            mock.patch.object(
                bridge, "_repeatable_read_transaction", return_value=contextlib.nullcontext()
            ),
        ):
            bridge.transport.execute.return_value = [(7,)]
            bridge.rows_by_values("demo.app.t", ["a"], ["a"], [(7,)], "X", 9)
        self.assertEqual(
            bridge.transport.execute.call_args.args,
            ("SELECT FIRST 9 a FROM demo:app.t WHERE (a = ?)", (7,)),
        )

    def test_connection_port_range_is_validated_before_connecting(self):
        self.connector(**{"port": "1"})
        self.connector(**{"port": "65535"})
        for value in ("0", "65536", "-1"):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "port"):
                self.connector(**{"port": value})

    def test_native_metadata_rejects_catalog_layout_change_before_row_decode(self):
        bridge = object.__new__(PurePythonInformixBridge)
        changed = _table()
        changed["columns"][0] = {
            "name": "id",
            "type_name": "BIGINT",
            "nullable": False,
        }
        original = _capture_descriptor(Table.parse(_table(), "demo"), "utf-8")

        bridge._assert_capture_layout(original, "utf-8", {("app", "orders"): _table()})
        for catalog in ({("app", "orders"): changed}, {}):
            with self.subTest(catalog=catalog):
                with self.assertRaisesRegex(InformixError, "schema changed.*full refresh"):
                    bridge._assert_capture_layout(original, "utf-8", catalog)

    def test_native_poll_reads_every_captured_tables_catalog_in_one_batch(self):
        captures = [
            _capture_descriptor(Table.parse(_table(name=name), "demo"), "utf-8")
            for name in ("orders", "lines")
        ]
        bridge = self._read_with_metadata(
            captures,
            [
                {"op": "METADATA", "label": 1, "metadata": b"id integer, value varchar(20)"},
                {"op": "METADATA", "label": 2, "metadata": b"id integer, value varchar(20)"},
                {"op": "TIMEOUT", "lsn": 100},
            ],
        )

        bridge._describe_tables.assert_called_once_with({("app", "orders"), ("app", "lines")})

    def test_native_poll_without_metadata_reads_no_catalog(self):
        capture = _capture_descriptor(Table.parse(_table(), "demo"), "utf-8")
        bridge = self._read_with_metadata([capture], [{"op": "TIMEOUT", "lsn": 100}])

        bridge._describe_tables.assert_not_called()

    def test_the_backlog_hint_flag_is_parsed_as_every_flag_is(self):
        # It was compared with "false" literally, so "False", "0" and "no" left it on.
        bridge = object.__new__(PurePythonInformixBridge)
        for value, enabled in (("False", False), ("0", False), ("no", False), ("yes", True)):
            bridge.options = {"connection.backlog.hint.enabled": value}
            self.assertIs(bridge._connection_hints_enabled(), enabled, value)
        bridge.options = {}
        self.assertTrue(bridge._connection_hints_enabled())
        bridge.options = {"connection.backlog.hint.enabled": "off"}
        with self.assertRaisesRegex(ValueError, "connection.backlog.hint.enabled"):
            bridge._connection_hints_enabled()
        # Refused when the connector is built, not deep inside a running read.
        with self.assertRaisesRegex(ValueError, "connection.backlog.hint.enabled"):
            self.connector(FakeBridge(), **{"connection.backlog.hint.enabled": "off"})

    def test_a_db_locale_of_another_codeset_than_the_databases_is_refused(self):
        # The server sends text in the database's codeset and the client decodes it in that
        # of DB_LOCALE. The default en_US.819 on a UTF-8 database decoded without an error
        # and landed garbled text; the database's own locale is checked when connecting.
        class Transport:
            def __init__(self, db_locale, answer):
                self.db_locale = db_locale
                self.answer = answer
                self.sql = []
                self.connects = 0

            def connect(self):
                self.connects += 1

            def close(self):
                pass

            def execute(self, sql, parameters=()):
                self.sql.append(sql)
                if isinstance(self.answer, Exception):
                    raise self.answer
                return [{"dbs_collate": self.answer}]

        def bridge(transport):
            made = object.__new__(PurePythonInformixBridge)
            made.transport = transport
            made.options = {}
            made.config = {"database": "testdb"}
            made._newline_refused = True
            made._is_ansi_database = False  # the locale's query alone (see the ANSI probe)
            return made

        wrong = bridge(Transport("en_US.819", "en_US.utf8"))
        with self.assertRaisesRegex(
            InformixError, "DB_LOCALE is 'en_US.819' but database 'testdb'"
        ):
            wrong._connect_transport()
        # Refused at every connect, not only the first.
        with self.assertRaisesRegex(InformixError, "has the locale 'en_US.utf8'"):
            wrong._connect_transport()
        # Another name of the same codeset is the same codeset; checked once.
        alias = bridge(Transport("en_US.utf8", "en_US.57372"))
        alias._connect_transport()
        alias._connect_transport()
        self.assertEqual(len(alias.transport.sql), 1)
        # A database whose locale can't be read is decoded unchecked, with a warning: the
        # failed query ended the session, so it connects again.
        unread = bridge(Transport("en_US.819", RuntimeError("no sysmaster")))
        with self.assertLogs(informix_modules.LOGGER, "WARNING"):
            unread._connect_transport()
        self.assertEqual(unread.transport.connects, 2)
        unread._connect_transport()
        self.assertEqual(len(unread.transport.sql), 1)
        # A locale the connector has no codec for is not taken for another codeset.
        unknown = bridge(Transport("en_US.819", "ja_JP.sjis-s"))
        unknown._connect_transport()

    def test_a_session_whose_setup_fails_after_login_is_closed(self):
        # A check after the login failing left the session open on the server while its
        # slot went to another reader: release_connection skips a bridge not connected.
        class Transport:
            db_locale = "en_US.819"

            def __init__(self):
                self.closed = 0

            def connect(self):
                pass

            def close(self):
                self.closed += 1

            def execute(self, sql, parameters=()):
                return [{"dbs_collate": "en_US.utf8"}]

        bridge = self._setup_bridge(Transport())
        bridge._newline_refused = True
        bridge._connected = False
        bridge._connect_lock = threading.RLock()
        bridge._apply_startup_jitter = lambda: None
        released = []
        bridge._release_connection_slot = lambda **_: released.append(True)

        with self.assertRaisesRegex(InformixError, "DB_LOCALE is"):
            bridge._ensure_connected()

        self.assertEqual(bridge.transport.closed, 1)
        self.assertEqual(released, [True])
        self.assertFalse(bridge._connected)

    def test_a_broken_connection_during_session_setup_is_no_refusal(self):
        # A socket that broke during the locale read or ifx_allow_newline was taken for
        # the server refusing the statement: the check was off for good, and the bridge
        # connected again, even with its slot's lease lost.
        class Transport:
            db_locale = "en_US.819"

            def __init__(self, query_error=None, command_error=None, lost=None):
                self.query_error, self.command_error = query_error, command_error
                self.connects, self.lost = 0, lost

            def connect(self):
                self.connects += 1

            def close(self):
                pass

            def execute(self, sql, parameters=()):
                if self.lost is not None:
                    self.lost.set()  # the lease given up while the statement ran
                if self.query_error:
                    raise self.query_error
                return [{"dbs_collate": "en_US.819"}]

            def execute_command(self, sql):
                if self.command_error:
                    raise self.command_error

        broken = self._setup_bridge(
            Transport(query_error=informix_module.SqliTransportError("reset"))
        )
        with self.assertRaises(informix_module.SqliTransportError):
            broken._connect_transport()
        self.assertFalse(broken.__dict__.get("_database_locale_checked"))
        self.assertEqual(broken.transport.connects, 1)

        timed_out = self._setup_bridge(Transport(command_error=TimeoutError("timed out")))
        with self.assertRaises(TimeoutError):
            timed_out._connect_transport()
        self.assertFalse(timed_out.__dict__.get("_newline_refused"))

        lost = threading.Event()
        refused = self._setup_bridge(Transport(query_error=RuntimeError("-272"), lost=lost))
        refused._newline_refused = True
        refused._connection_lease_lost = lost
        with self.assertRaisesRegex(RuntimeError, "-272"):
            refused._connect_transport()
        self.assertEqual(refused.transport.connects, 1)
        # Nor is the check marked done: a lease shutdown closing the client is no refusal.
        self.assertFalse(refused.__dict__.get("_database_locale_checked"))

    def test_sysmaster_is_asked_for_the_database_by_its_folded_name(self):
        # Informix folds a database name to lower case: database "TESTDB" opened testdb,
        # and sysmaster then had no row for 'TESTDB'.
        seen = []

        class Transport:
            db_locale = "en_US.819"

            def connect(self):
                pass

            def execute(self, sql, parameters=()):
                seen.append(parameters)
                return [{"dbs_collate": "en_US.819", "is_buff_log": 0}]

        bridge = self._setup_bridge(Transport(), database="TESTDB")
        bridge._newline_refused = True
        bridge._connect_transport()
        bridge._connected = True
        self.assertFalse(bridge.buffered_logging())
        # The locale's, the ANSI probe's and the logging mode's.
        self.assertEqual(seen, [("testdb",), ("testdb",), ("testdb",)])

    def test_initial_lsn_validation_survives_teardown_timeout(self):
        # Primary (start+activate) succeeds; only cdc_endcapture teardown times out.
        # That is best-effort cleanup, so validation must not fail -- it drops the
        # transport (reset) and returns, rather than wedging the flow (tw101).
        class TeardownTimeoutTransport:
            def __init__(self):
                self.socket_timeout = 30.0

            def set_socket_timeout(self, timeout):
                self.socket_timeout = timeout

            def execute(self, sql, parameters=()):
                if "sysenv" in sql:
                    return [{"env_value": "demo_server"}]
                if "cdc_opensess" in sql:
                    return [{"session_id": 7}]
                if "cdc_startcapture" in sql or "cdc_activatesess" in sql:
                    return [{"status": 0}]
                if "cdc_endcapture" in sql:
                    raise TimeoutError("The read operation timed out")
                return [{"status": 0}]

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.transport = TeardownTimeoutTransport()
        bridge.options = {}
        reset_calls = []
        bridge.reset_transport = lambda: reset_calls.append(True)

        # Returns normally (no raise) despite the teardown timeout.
        bridge.validate_initial_lsn({"identity": "demo:app.orders", "columns": ["id"]}, 80)
        self.assertEqual(reset_calls, [True])

    def test_initial_lsn_validation_survives_a_connection_lost_during_teardown(self):
        # The session ends with the connection, as a poll's teardown takes it. Raised as 42,
        # the schema chain took it for a refused transition and recorded it as one, failing
        # the delete reader for the update.
        class ResetTransport:
            def __init__(self):
                self.state = types.SimpleNamespace(name="DATABASE_OPEN")

            def execute(self, sql, parameters=()):
                if "sysenv" in sql:
                    return [{"env_value": "demo_server"}]
                if "cdc_opensess" in sql:
                    return [{"session_id": 7}]
                if "cdc_endcapture" in sql:
                    self.state = types.SimpleNamespace(name="POISONED")
                    raise informix_module.SqliTransportError("SQLI connection lost")
                return [{"status": 0}]

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.transport = ResetTransport()
        bridge.options = {}
        reset_calls = []
        bridge.reset_transport = lambda: reset_calls.append(True)

        bridge.validate_initial_lsn({"identity": "demo:app.orders", "columns": ["id"]}, 80)

        self.assertEqual(reset_calls, [True])

    def test_initial_lsn_validation_still_fails_on_non_timeout_cleanup_error(self):
        # A non-timeout cleanup failure with a successful primary is still fatal:
        # only a *timeout* teardown is treated as benign.
        class BadCleanupTransport:
            def execute(self, sql, parameters=()):
                if "sysenv" in sql:
                    return [{"env_value": "demo_server"}]
                if "cdc_opensess" in sql:
                    return [{"session_id": 7}]
                if "cdc_startcapture" in sql or "cdc_activatesess" in sql:
                    return [{"status": 0}]
                if "cdc_endcapture" in sql:
                    return [{"status": -1}]  # non-timeout failure
                return [{"status": 0}]

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.transport = BadCleanupTransport()
        bridge.options = {}
        bridge.reset_transport = lambda: None

        with self.assertRaisesRegex(InformixError, "cleanup failed"):
            bridge.validate_initial_lsn({"identity": "demo:app.orders", "columns": ["id"]}, 80)

    def test_initial_lsn_validation_retries_a_transient_primary_timeout(self):
        # A socket-read timeout during the primary open/start/activate calls is transient
        # syscdcv1 contention under a startup storm, not a real failure: validate_initial_lsn
        # resets the transport and retries with backoff, and a later attempt succeeds. The
        # dead-socket teardown is skipped on a timed-out attempt (only the succeeding attempt
        # tears its session down), so a retry does not pay a second timeout on cleanup.
        class FlakyActivateTransport:
            def __init__(self):
                self.socket_timeout = 30.0
                self.activate_attempts = 0
                self.endcapture_calls = 0

            def set_socket_timeout(self, timeout):
                self.socket_timeout = timeout

            def execute(self, sql, parameters=()):
                if "sysenv" in sql:
                    return [{"env_value": "demo_server"}]
                if "cdc_opensess" in sql:
                    return [{"session_id": 7}]
                if "cdc_activatesess" in sql:
                    self.activate_attempts += 1
                    if self.activate_attempts <= 2:
                        raise TimeoutError("The read operation timed out")
                    return [{"status": 0}]
                if "cdc_endcapture" in sql:
                    self.endcapture_calls += 1
                return [{"status": 0}]

        transport = FlakyActivateTransport()
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.transport = transport
        bridge.options = {}
        reset_calls = []
        bridge.reset_transport = lambda: reset_calls.append(True)

        with mock.patch.object(informix_module.time, "sleep", lambda *_: None):
            bridge.validate_initial_lsn({"identity": "demo:app.orders", "columns": ["id"]}, 80)

        self.assertEqual(transport.activate_attempts, 3)  # two timeouts, then success
        self.assertEqual(reset_calls, [True, True])  # one transport reset per timed-out attempt
        self.assertEqual(transport.endcapture_calls, 1)  # teardown only on the succeeding attempt
        # A timed-out attempt still puts the timeout back; the client keeps it for every
        # later connection, so the raised one must not become the default.
        self.assertEqual(transport.socket_timeout, 30.0)

    def test_initial_lsn_validation_does_not_retry_a_non_timeout_primary_error(self):
        # A server-returned failure (nonzero cdc_startcapture) is a real error, not transient
        # contention, so it is raised on the first attempt without any retry.
        class BadStartTransport:
            def __init__(self):
                self.start_attempts = 0

            def set_socket_timeout(self, timeout):
                pass

            def execute(self, sql, parameters=()):
                if "sysenv" in sql:
                    return [{"env_value": "demo_server"}]
                if "cdc_opensess" in sql:
                    return [{"session_id": 7}]
                if "cdc_startcapture" in sql:
                    self.start_attempts += 1
                    return [{"status": -1}]  # non-timeout server failure
                return [{"status": 0}]

        transport = BadStartTransport()
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.transport = transport
        bridge.options = {}
        reset_calls = []
        bridge.reset_transport = lambda: reset_calls.append(True)

        with self.assertRaisesRegex(InformixError, "cdc_startcapture"):
            bridge.validate_initial_lsn({"identity": "demo:app.orders", "columns": ["id"]}, 80)

        self.assertEqual(transport.start_attempts, 1)  # no retry
        self.assertEqual(reset_calls, [])

    def test_snapshot_page_keeps_the_nulls_of_a_nullable_descending_key_column(self):
        # Informix sorts NULL lowest, so a descending column's NULLs come after every
        # value. A page that ended on a value went on with "clm_no < ?" (and a descending
        # leading column's seek "hpolicy <= ?"), which passed over every NULL-keyed row
        # still to read. A nullable descending column (allow.nullable.index) keeps them;
        # the ascending one doesn't need to (its NULLs were read first).
        class SnapshotTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                del max_result_bytes
                self.sql = sql
                self.parameters = parameters
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = SnapshotTransport()
        described = {
            "columns": [
                {"name": "hpolicy", "type_name": "INTEGER", "length": 4, "nullable": True},
                {"name": "clm_no", "type_name": "INTEGER", "length": 4, "nullable": True},
            ]
        }
        with mock.patch.object(bridge, "_describe_table", return_value=described):
            bridge.snapshot_page(
                "demo.app.tw305",
                ["hpolicy", "clm_no"],
                ["hpolicy", "clm_no"],
                [100, 34],
                500,
                key_descending=[False, True],
            )
            self.assertEqual(
                bridge.transport.sql,
                "SELECT {+FIRST_ROWS(500)} FIRST 500 hpolicy,clm_no FROM demo:app.tw305 "
                "WHERE hpolicy >= ? AND ((hpolicy > ?) OR "
                "(hpolicy = ? AND (clm_no < ? OR clm_no IS NULL))) "
                "ORDER BY hpolicy,clm_no DESC",
            )
            self.assertEqual(bridge.transport.parameters, (100, 100, 100, 34))

            bridge.snapshot_page(
                "demo.app.tw305",
                ["hpolicy", "clm_no"],
                ["hpolicy", "clm_no"],
                [100, 34],
                500,
                key_descending=[True, False],
            )
            self.assertEqual(
                bridge.transport.sql,
                "SELECT {+FIRST_ROWS(500)} FIRST 500 hpolicy,clm_no FROM demo:app.tw305 "
                "WHERE (hpolicy <= ? OR hpolicy IS NULL) AND "
                "(((hpolicy < ? OR hpolicy IS NULL)) OR (hpolicy = ? AND clm_no > ?)) "
                "ORDER BY hpolicy DESC,clm_no",
            )
            self.assertEqual(bridge.transport.parameters, (100, 100, 100, 34))

    def test_snapshot_pages_describe_the_table_once(self):
        # A string cursor value is checked against the key's type; describing the table
        # for it on every page cost catalog queries inside each page's transaction.
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = mock.Mock(spec=["execute"])
        bridge.transport.execute.return_value = []
        described = {"columns": [{"name": "code", "type_name": "CHAR", "length": 8}]}
        with mock.patch.object(bridge, "_describe_table", return_value=described) as describe:
            for after in (["a"], ["b"]):
                bridge.snapshot_page("demo.app.codes", ["code"], ["code"], after, 2)

        describe.assert_called_once_with("app", "codes")

    def test_a_new_session_allows_newlines_in_string_values(self):
        # By default Informix refuses a quoted string that holds a newline (-282), which
        # ends the session too, and a keyset bound or a looked-up key can hold one. Each
        # new session allows them. Probed live: the procedure must go as a command, and
        # a refusal ends the session, so the bridge connects again and asks no more.
        class Transport:
            def __init__(self, refuse=False):
                self.refuse, self.calls = refuse, []

            def connect(self):
                self.calls.append("connect")

            def close(self):
                self.calls.append("close")

            def execute_command(self, sql):
                self.calls.append(sql)
                if self.refuse:
                    raise RuntimeError("no such routine")

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.transport = Transport()
        bridge._connect_transport()
        self.assertEqual(
            bridge.transport.calls, ["connect", "EXECUTE PROCEDURE ifx_allow_newline('t')"]
        )
        bridge.transport = Transport(refuse=True)
        with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logged:
            bridge._connect_transport()
        self.assertIn("did not allow newlines", logged.output[0])
        self.assertEqual(
            bridge.transport.calls,
            ["connect", "EXECUTE PROCEDURE ifx_allow_newline('t')", "close", "connect"],
        )
        bridge.transport.calls.clear()
        bridge._connect_transport()
        self.assertEqual(bridge.transport.calls, ["connect"])

    def test_discovery_keeps_catalog_and_sys_named_tables(self):
        class MetadataTransport:
            def __init__(self):
                self.statements = []

            def execute(self, sql, parameters=(), max_result_bytes=None):
                self.statements.append(sql)
                if "syscolumns" not in sql:
                    return []
                return [
                    {
                        "colname": "tabid",
                        "coltype": 6,
                        "collength": 4,
                        "colno": 1,
                        "tabid": tabid,
                        "extended_id": 0,
                        "extended_name": None,
                        "extended_owner": None,
                        "owner": owner,
                        "tabname": name,
                    }
                    for tabid, owner, name in (
                        (1, "informix", "systables"),
                        (120, "sysadmin", "jobs"),
                    )
                ]

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.config = {"database": "demo"}
        bridge.transport = MetadataTransport()

        tables = bridge.list_tables()

        self.assertEqual(
            sorted((table["owner"], table["name"]) for table in tables),
            [("informix", "systables"), ("sysadmin", "jobs")],
        )
        self.assertFalse(any("MATCHES" in sql for sql in bridge.transport.statements))

    def test_a_table_the_connector_cannot_read_is_marked_not_the_list_failed(self):
        class MetadataTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                if "syscolumns" not in sql:
                    return []
                return [
                    {
                        "colname": "id",
                        "coltype": 2,
                        "collength": 4,
                        "colno": 1,
                        "tabid": tabid,
                        "extended_id": 0,
                        "extended_name": None,
                        "extended_owner": None,
                        "owner": "app",
                        "tabname": name,
                    }
                    for tabid, name in ((120, "orders"), (121, "blobs"))
                ]

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.config = {"database": "demo"}
        bridge.transport = MetadataTransport()
        parse = PurePythonInformixBridge._table_from_catalog_rows

        def catalog_rows(self, owner, name, *args):
            if name == "blobs":
                raise InformixError("unsupported Informix column type")
            return parse(self, owner, name, *args)

        with mock.patch.object(PurePythonInformixBridge, "_table_from_catalog_rows", catalog_rows):
            tables = {table["name"]: table for table in bridge.list_tables()}

        self.assertEqual(sorted(tables), ["blobs", "orders"])
        self.assertEqual(tables["blobs"]["unreadable"], "unsupported Informix column type")
        self.assertNotIn("unreadable", tables["orders"])

    def test_primary_key_index_join_is_constrained_by_table_id(self):
        class CatalogTransport:
            def __init__(self):
                self.sql = []

            def execute(self, sql, parameters=(), max_result_bytes=None):
                self.sql.append(sql)
                if "syscolumns" in sql:
                    return [
                        {
                            "colname": "id",
                            "coltype": 2,
                            "collength": 4,
                            "colno": 1,
                            "tabid": 42,
                        }
                    ]
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.config = {"database": "demo"}
        bridge.transport = CatalogTransport()

        bridge._describe_table("app", "orders")

        self.assertIn("x.tabid=i.tabid", bridge.transport.sql[1])
        self.assertIn("t.tabtype = 'T'", bridge.transport.sql[0])
        self.assertIn("t.tabtype='T'", bridge.transport.sql[1])

    def test_a_fresh_catalog_read_brings_the_paging_facts_up_to_date(self):
        # A bridge described a table's DATETIME and nullable columns once, for keyset pages,
        # and kept that for good: a key column altered to allow NULL, then snapshotted again on
        # the same bridge, paged descending without "OR IS NULL" and dropped every NULL row.
        class CatalogTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                if "syscolumns" in sql:
                    return [{"colname": "k", "coltype": 2, "collength": 4, "colno": 1, "tabid": 42}]
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.config = {"database": "demo"}
        bridge.transport = CatalogTransport()
        bridge._paging_column_cache = {("app", "orders"): ({}, frozenset())}

        bridge._describe_table("app", "orders")

        self.assertEqual(bridge._paging_column_facts("app", "orders"), ({}, frozenset({"k"})))

    def test_live_catalog_requires_positive_table_incarnation(self):
        class CatalogTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                if "syscolumns" in sql:
                    return [{"colname": "id", "coltype": 2, "collength": 4, "colno": 1}]
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.config = {"database": "demo"}
        bridge.transport = CatalogTransport()

        with self.assertRaisesRegex(InformixError, "missing tabid"):
            bridge._describe_table("app", "orders")

    def test_connection_slot_tree_cleanup_unlinks_root_symlink(self):
        with tempfile.TemporaryDirectory() as root:
            target = os.path.join(root, "target")
            link = os.path.join(root, "expired-" + "a" * 32)
            os.mkdir(target)
            protected = os.path.join(target, "protected")
            open(protected, "wb").close()
            os.symlink(target, link)

            PurePythonInformixBridge._remove_connection_slot_tree(link)

            self.assertFalse(os.path.lexists(link))
            self.assertTrue(os.path.isfile(protected))

    def test_acquiring_a_slot_resets_the_consecutive_miss_count(self):
        # The count measures a CURRENT run of misses. A read that gets a slot must
        # clear it (it is the fail-loud guard), so the offset carries no
        # consecutive-miss count after a served read.
        connector = self.connector()
        starved = dict(_stream_offset())
        starved["capacity_retry_count"] = 7

        rows, offset = connector.read_table("app.orders", starved, {})
        list(rows)
        self.assertNotIn("capacity_retry_count", offset)

    def test_acquiring_a_slot_decays_pressure_rather_than_resetting_it(self):
        # Pressure feeds the acquisition budget and, unlike the consecutive-miss
        # guard, DECAYS (halves) on a served read rather than resetting -- so a
        # contended-but-served flow keeps some earned patience instead of
        # snapping back to the base budget and likely re-missing immediately.
        connector = self.connector()
        contended = dict(_stream_offset())
        contended["capacity_pressure"] = 8

        rows, offset = connector.read_table("app.orders", contended, {})
        list(rows)
        self.assertEqual(offset["capacity_pressure"], 4)

        # It decays toward zero over successive served reads, and the key is
        # dropped entirely once it reaches zero so a recovered flow carries no
        # residual state.
        low = dict(_stream_offset())
        low["capacity_pressure"] = 1
        _, recovered = connector.read_table("app.orders", low, {})
        self.assertNotIn("capacity_pressure", recovered)

    def test_a_ranked_waiter_sweeps_for_slots_more_often(self):
        # The lever for a blocking waiter is cadence, not budget: it never gives up,
        # so what decides whether it wins a freed slot is how soon it looks again.
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        self.assertEqual(bridge._connection_sweep_rank_scale(), 1.0)

        top = informix_module._CONNECTION_BACKLOG_RANK_LEVELS - 1
        scales = []
        for rank in range(0, top + 1):
            bridge._call_context = types.SimpleNamespace(attempt_rank=str(rank))
            scales.append(bridge._connection_sweep_rank_scale())

        # Monotonically tighter with rank, and bounded so the metadata rate the wide
        # sweep interval exists to control cannot run away.
        self.assertEqual(scales, sorted(scales, reverse=True))
        self.assertEqual(scales[0], 1.0)
        self.assertEqual(scales[-1], informix_module._SLOT_SWEEP_RANK_FLOOR)
        self.assertGreaterEqual(min(scales), informix_module._SLOT_SWEEP_RANK_FLOOR)

    def test_a_corrupt_published_rank_leaves_the_sweep_cadence_unchanged(self):
        # Acquisition is the hot path: a malformed rank must degrade to the
        # pre-rank cadence rather than raise inside slot acquisition.
        bridge = object.__new__(PurePythonInformixBridge)
        for bad in ("", "abc", "-3", "1.5", None):
            with self.subTest(bad=bad):
                bridge._call_context = types.SimpleNamespace(
                    **({} if bad is None else {"attempt_rank": bad})
                )
                self.assertEqual(bridge._connection_sweep_rank_scale(), 1.0)

    def test_backlog_hint_is_readable_without_a_bridge(self):
        # The waiter path must not depend on bridge state of any kind, since the
        # reader that needs it is by definition the one without a connection.
        options = {
            "hostname": "h",
            "database": "d",
            "user": "u",
            "password": "p",
            "server": "srv",
        }
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = options
        with mock.patch.object(PurePythonInformixBridge, "current_lsn", return_value=555):
            bridge._publish_connection_backlog_hint()

        # Read via the classmethod with options only -- no instance involved.
        self.assertEqual(
            PurePythonInformixBridge._read_connection_backlog_hint_at(options),
            555,
        )

    def test_a_waiter_reads_hints_with_the_state_of_its_current_options(self):
        # The waiter's state was cached by the endpoint alone and kept on a failure: in a
        # warm process a changed lakebase.password failed every sweep's login until the
        # process ended.
        options = {"hostname": "h", "database": "d", "user": "u", "password": "p"}
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = options
        with mock.patch.object(PurePythonInformixBridge, "current_lsn", return_value=555):
            bridge._publish_connection_backlog_hint()
        read = PurePythonInformixBridge._read_connection_backlog_hint_at
        self.assertEqual(read(options), 555)
        self.assertEqual(read({**options, "lakebase.password": "changed"}), 555)
        self.assertEqual(len(informix_module._LAKEBASE_WAITER_STATE), 2)
        with mock.patch.object(
            informix_module, "read_backlog_hints", side_effect=OSError("connection lost")
        ):
            self.assertIsNone(read(options))
        self.assertEqual(len(informix_module._LAKEBASE_WAITER_STATE), 1)
        self.assertEqual(read(options), 555)

    def test_backlog_hint_never_regresses(self):
        # GREATEST is what lets every holder publish without electing one per
        # quantum, so a later smaller position must not overwrite a larger one.
        options = {
            "hostname": "h",
            "database": "d",
            "user": "u",
            "password": "p",
            "server": "srv",
        }
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = options
        for position in (900, 400):
            with mock.patch.object(PurePythonInformixBridge, "current_lsn", return_value=position):
                bridge._publish_connection_backlog_hint()

        self.assertEqual(
            PurePythonInformixBridge._read_connection_backlog_hint_at(options),
            900,
        )

    def test_handoff_fails_closed_without_a_hand_off_able_position(self):
        bridge = FakeBridge()

        # No checkpoint and no parked token means the flow never reached a hand-off-able
        # position (streaming, an in-flight incremental copy, or a mid-serve snapshot).
        # Handoff never snapshots, so it fails closed rather than silently starting one.
        with self.assertRaisesRegex(InformixError, "no checkpoint to record and no parked token"):
            self.connector(bridge).read_table(
                "app.orders", {}, {"table.migration": "true", "snapshot.page.size": "1"}
            )
        self.assertEqual(self._lakebase.database.handoff, {})

    def test_handoff_cutover_records_and_continues_the_copy_after_restore(self):
        # End to end: capture a table mid incremental copy, cut over to append (handoff
        # records the checkpoint and stops -- no rows, no re-snapshot), then Restore
        # (remove handoff) and confirm the copy *continues* from its cursor, losing no rows.
        bridge = FakeBridge()
        bridge.rows = [{"id": 1, "value": "a"}, {"id": 2, "value": "b"}, {"id": 3, "value": "c"}]
        opts = {"snapshot.mode": "incremental", "snapshot.page.size": "1"}
        first, mid = self.connector(bridge).read_table("app.orders", {}, opts)
        self.assertFalse(mid["incremental"]["done"])
        copied = {row["id"] for row in first}

        # Capture parks the mid-copy offset, and the delete flow's at the same position.
        self.connector(bridge).read_table("app.orders", mid, {"table.migration": "true"})
        self.connector(bridge).read_table_deletes(
            "app.orders",
            {key: value for key, value in mid.items() if key != "incremental"},
            {"table.migration": "true"},
        )

        # Cutover (handoff): seed from the token, then record-and-stop -- neither read emits
        # rows and no re-snapshot is taken.
        append_handoff = {"table.migration": "true", "append.only.ingestion": "true"}
        connector = self.connector(bridge)
        rows1, seeded = connector.read_table("app.orders", {}, append_handoff)
        self.assertEqual(list(rows1), [])  # seed emits no rows
        self.assertIn("incremental", seeded)  # seeded the in-flight copy, not a stream offset
        rows2, stopped = connector.read_table("app.orders", seeded, append_handoff)
        self.assertEqual(list(rows2), [])  # committed seed: record-and-stop, still no rows
        self.assertIn("incremental", stopped)  # copy state preserved for Restore to continue
        self.assertEqual(self._lakebase.database.handoff, {})  # token consumed

        # Restore: remove handoff and continue the copy from the recorded checkpoint.
        append = {"append.only.ingestion": "true"}
        offset = stopped
        for _ in range(6):  # drain remaining chunks to completion
            rows, offset = connector.read_table("app.orders", offset, append)
            copied |= {row["id"] for row in rows if row.get("_informix_op") == "r"}
            if "incremental" not in offset:
                break

        self.assertNotIn("incremental", offset)  # copy finished -> pure stream
        self.assertEqual(copied, {1, 2, 3})  # every existing row was emitted, none lost

    def test_handoff_capture_re_capture_is_idempotent(self):
        bridge = FakeBridge()
        checkpoint = _stream_offset(125)
        self.connector(bridge).read_table("app.orders", checkpoint, {"table.migration": "true"})
        self.connector(bridge).read_table("app.orders", checkpoint, {"table.migration": "true"})

        self.assertEqual(len(self._lakebase.database.handoff), 1)

    def test_restore_drops_a_handoff_token_the_cutover_left_behind(self):
        # Belt-and-suspenders: if a cutover committed the seed without a later same-mode
        # read to drop the token, the first post-Restore read (still carrying
        # handoff_seeded) must drop it -- otherwise it lingers (no TTL) and a future cutover
        # could adopt it. One-shot: the marker is not carried onto the output offset.
        bridge = FakeBridge()
        # Capture parks the upsert token.
        self.connector(bridge).read_table(
            "app.orders", _stream_offset(125), {"table.migration": "true"}
        )
        self.assertEqual(len(self._lakebase.database.handoff), 1)

        # Orphan scenario: a committed seed offset that still carries the marker, read
        # AFTER Restore (table.migration cleared).
        seed = dict(_stream_offset(125))
        seed["handoff_seeded"] = True
        _, offset = self.connector(bridge).read_table("app.orders", seed, {})

        self.assertEqual(self._lakebase.database.handoff, {})  # lingering token dropped
        self.assertNotIn("handoff_seeded", offset)  # one-shot: marker not carried forward

    def test_restore_drops_a_delete_channel_handoff_token_left_behind(self):
        # Same as above for the independently checkpointed delete channel (channel 1).
        bridge = FakeBridge()
        self.connector(bridge).read_table_deletes(
            "app.orders", _stream_offset(125), {"table.migration": "true"}
        )
        self.assertEqual(len(self._lakebase.database.handoff), 1)
        (_, _, channel), _token = next(iter(self._lakebase.database.handoff.items()))
        self.assertEqual(channel, 1)

        seed = dict(_stream_offset(125))
        seed["handoff_seeded"] = True
        self.connector(bridge).read_table_deletes("app.orders", seed, {})

        self.assertEqual(self._lakebase.database.handoff, {})  # delete-channel token dropped

    def test_restore_upsert_read_drops_an_orphaned_delete_token(self):
        # A keyed table's delete-channel token (channel 1) is normally dropped by the delete
        # reader -- but only when the delete offset carries handoff_seeded, which never
        # happens if the cutover delete flow arrived with a non-empty checkpoint and
        # re-parked instead of seeding. The token then lingers with no TTL. The first
        # post-Restore UPSERT read (guaranteed to fire, carrying the marker) must drop BOTH
        # channels so a keyed table's delete token cannot be orphaned. Regression: this read
        # used to add the delete channel only for append-only tables, stranding channel-1
        # tokens for keyed relocations whose delete flow never seeded from empty.
        bridge = FakeBridge()
        # Capture parks both the upsert (channel 0) and delete (channel 1) tokens.
        self.connector(bridge).read_table(
            "app.orders", _stream_offset(125), {"table.migration": "true"}
        )
        self.connector(bridge).read_table_deletes(
            "app.orders", _stream_offset(125), {"table.migration": "true"}
        )
        self.assertEqual(sorted(ch for (_, _, ch) in self._lakebase.database.handoff), [0, 1])

        # First post-Restore upsert read: the delete offset never got the marker, so the
        # delete reader would never drop channel 1 -- the upsert read must clear both.
        seed = dict(_stream_offset(125))
        seed["handoff_seeded"] = True
        _, offset = self.connector(bridge).read_table("app.orders", seed, {})

        self.assertEqual(self._lakebase.database.handoff, {})  # both channels dropped
        self.assertNotIn("handoff_seeded", offset)  # one-shot

    def test_handoff_cutover_seeds_from_parked_offset_without_snapshot(self):
        bridge = FakeBridge()
        # Capture on the still-keyed flows.
        self.connector(bridge).read_table(
            "app.orders", _stream_offset(125), {"table.migration": "true"}
        )
        self.connector(bridge).read_table_deletes(
            "app.orders", _stream_offset(125), {"table.migration": "true"}
        )

        # Cutover: a fresh append flow (empty checkpoint) seeds from the token.
        rows, seeded = self.connector(bridge).read_table(
            "app.orders",
            {},
            {"table.migration": "true", "append.only.ingestion": "true"},
        )

        self.assertEqual(list(rows), [])
        self.assertEqual(seeded["phase"], "stream")
        self.assertEqual(seeded["commit_lsn"], "125")
        self.assertEqual(bridge.snapshot_calls, [])
        # Not deleted until the seed is committed (survives a crash before commit).
        self.assertEqual(len(self._lakebase.database.handoff), 2)

    def test_handoff_cutover_drops_token_once_the_seed_is_committed(self):
        bridge = FakeBridge()
        self.connector(bridge).read_table(
            "app.orders", _stream_offset(125), {"table.migration": "true"}
        )
        self.connector(bridge).read_table_deletes(
            "app.orders", _stream_offset(125), {"table.migration": "true"}
        )
        options = {"table.migration": "true", "append.only.ingestion": "true"}
        _, seeded = self.connector(bridge).read_table("app.orders", {}, options)

        # The next read arrives with the committed (non-empty) seed -> token is dropped.
        self.connector(bridge).read_table("app.orders", seeded, options)

        self.assertEqual(self._lakebase.database.handoff, {})

    def test_an_append_cutover_refuses_flows_parked_at_different_positions(self):
        # The append stream goes on from the upsert flow's position alone: the deletes
        # between the two were lost (the delete flow behind) or sent again (ahead).
        options = {"table.migration": "true", "append.only.ingestion": "true"}
        for deletes_at, refused in ((120, True), (130, True), (125, False)):
            with self.subTest(deletes_at=deletes_at):
                self._lakebase.database.handoff.clear()
                bridge = FakeBridge()
                capture = self.connector(bridge)
                capture.read_table("app.orders", _stream_offset(125), {"table.migration": "true"})
                capture.read_table_deletes(
                    "app.orders", _stream_offset(deletes_at), {"table.migration": "true"}
                )
                cutover = self.connector(bridge)
                if refused:
                    with self.assertRaisesRegex(
                        InformixError, f"upsert flow at LSN 125 but its delete flow at {deletes_at}"
                    ):
                        cutover.read_table("app.orders", {}, options)
                    continue
                _, seeded = cutover.read_table("app.orders", {}, options)
                self.assertEqual(seeded["commit_lsn"], "125")

    def test_an_append_cutover_refuses_a_copy_or_a_delete_flow_with_no_position(self):
        # A copy parked mid-way went on past the deletes its upsert flow skips, and a delete
        # flow with no checkpoint at capture parked none, so the cutover checked nothing:
        # the append stream went on from the upsert position and lost the deletes between.
        migration = {"table.migration": "true"}
        options = {**migration, "append.only.ingestion": "true"}
        for case in ("incremental", "uncheckpointed"):
            with self.subTest(case=case):
                self._lakebase.database.handoff.clear()
                bridge = FakeBridge()
                capture = self.connector(bridge)
                if case == "incremental":
                    capture.read_table("app.orders", _incremental_reader_offset(125), migration)
                    capture.read_table_deletes("app.orders", _stream_offset(120), migration)
                    expected = "upsert flow at LSN 125 but its delete flow at 120"
                else:
                    capture.read_table("app.orders", _stream_offset(125), migration)
                    capture.read_table_deletes("app.orders", {}, migration)
                    expected = "upsert flow at LSN 125 but no position for its delete flow"
                with self.assertRaisesRegex(InformixError, expected):
                    self.connector(bridge).read_table("app.orders", {}, options)

    def test_an_append_cutover_mid_snapshot_refuses_a_delete_flow_past_its_snapshot(self):
        # Parked mid-snapshot, the append stream goes on from the snapshot's LSN once the
        # pages are served; the delete flow, streaming from there while they were, already
        # applied what came since, and those deletes were sent again.
        migration = {"table.migration": "true"}
        options = {**migration, "append.only.ingestion": "true"}
        for ahead, refused in ((5, True), (0, False)):
            with self.subTest(ahead=ahead):
                self._lakebase.database.handoff.clear()
                bridge = FakeBridge()
                capture = self.connector(bridge, **{"snapshot.page.size": "1"})
                _, mid = capture.read_table("app.orders", {}, {})
                self.assertEqual(mid["phase"], "snapshot")
                capture.read_table("app.orders", mid, migration)
                at = int(mid["snapshot_lsn"]) + ahead
                capture.read_table_deletes("app.orders", _stream_offset(at), migration)
                cutover = self.connector(bridge, **{"snapshot.page.size": "1"})
                if refused:
                    expected = f"taken at LSN {mid['snapshot_lsn']}, but its delete flow at {at}"
                    with self.assertRaisesRegex(InformixError, expected):
                        cutover.read_table("app.orders", {}, options)
                    continue
                _, seeded = cutover.read_table("app.orders", {}, options)
                self.assertEqual(seeded["phase"], "snapshot")

    def test_handoff_keyed_relocation_cutover_seeds_without_snapshot(self):
        # Finding 1: a keyed table that keeps its scd_type (a destination relocation)
        # must resume from the parked position on cutover, NOT re-snapshot. The cutover
        # flow stays keyed, so it lands in _read_handoff (not _read_append_only).
        bridge = FakeBridge()
        # Capture on the source flow.
        self.connector(bridge, registration_scope="old-flow").read_table(
            "app.orders", _stream_offset(125), {"table.migration": "true"}
        )
        self.assertEqual(len(self._lakebase.database.handoff), 1)

        # Cutover: a fresh keyed flow (new scope, empty checkpoint) seeds from the token.
        connector = self.connector(bridge, registration_scope="new-flow")
        rows, seeded = connector.read_table("app.orders", {}, {"table.migration": "true"})

        self.assertEqual(list(rows), [])
        self.assertEqual(seeded["commit_lsn"], "125")
        self.assertEqual(seeded["phase"], "stream")
        self.assertTrue(seeded["handoff_seeded"])  # one-shot cutover marker
        self.assertEqual(bridge.snapshot_calls, [])  # crucially, NO re-snapshot
        self.assertEqual(len(self._lakebase.database.handoff), 1)  # kept until committed

    def test_handoff_keyed_relocation_cutover_records_and_stops(self):
        bridge = FakeBridge()
        self.connector(bridge, registration_scope="old-flow").read_table(
            "app.orders", _stream_offset(125), {"table.migration": "true"}
        )
        connector = self.connector(bridge, registration_scope="new-flow")
        rows1, seeded = connector.read_table("app.orders", {}, {"table.migration": "true"})
        self.assertEqual(list(rows1), [])  # seed emits no rows

        # The committed seed carries the marker -> record and stop: no rows, same offset
        # back, token consumed. Handoff never streams; the marker is kept so the offset is
        # not mistaken for a fresh capture and re-parked.
        rows2, resumed = connector.read_table("app.orders", seeded, {"table.migration": "true"})
        self.assertEqual(list(rows2), [])
        self.assertEqual(resumed["commit_lsn"], "125")
        self.assertTrue(resumed["handoff_seeded"])
        self.assertEqual(self._lakebase.database.handoff, {})  # token consumed

        # A later steady-state read stays stopped -- no rows, no orphan token re-parked --
        # even with table.migration still set (operator has not run Restore yet).
        rows3, steady = connector.read_table("app.orders", resumed, {"table.migration": "true"})
        self.assertEqual(list(rows3), [])
        self.assertEqual(steady["commit_lsn"], "125")
        self.assertEqual(self._lakebase.database.handoff, {})  # no orphan token re-parked

        # Restore: clear table.migration and the flow streams normally from 125.
        _, restored = connector.read_table("app.orders", steady, {})
        self.assertEqual(restored["phase"], "stream")

    def test_handoff_delete_channel_cutover_seeds_and_drops_token(self):
        bridge = FakeBridge()
        # Capture the delete position on the source flow.
        self.connector(bridge, registration_scope="old-flow").read_table_deletes(
            "app.orders", _stream_offset(125), {"table.migration": "true"}
        )
        connector = self.connector(bridge, registration_scope="new-flow")

        # Cutover: a fresh delete flow seeds from the channel-1 token at exactly 125.
        _, seeded = connector.read_table_deletes("app.orders", {}, {"table.migration": "true"})
        self.assertEqual(seeded["commit_lsn"], "125")
        self.assertTrue(seeded["handoff_seeded"])
        self.assertEqual(len(self._lakebase.database.handoff), 1)  # kept until committed

        # Committed seed: drop the channel-1 token and record-and-stop (no rows). The
        # marker is kept so the offset is not mistaken for a fresh capture and re-parked.
        rows, resumed = connector.read_table_deletes(
            "app.orders", seeded, {"table.migration": "true"}
        )
        self.assertEqual(list(rows), [])
        self.assertTrue(resumed["handoff_seeded"])
        self.assertEqual(self._lakebase.database.handoff, {})

        # A later steady-state delete read stays stopped -- no orphan token re-parked.
        connector.read_table_deletes("app.orders", resumed, {"table.migration": "true"})
        self.assertEqual(self._lakebase.database.handoff, {})

    def test_a_migration_in_one_pipeline_starts_a_delete_flow_without_a_token_at_its_floor(self):
        # The README's runbook captures and cuts over in one pipeline. A delete flow with no
        # checkpoint at capture parks no token; the cutover's delete flow then starts at the
        # pipeline's snapshot floor, below the parked upsert position, also when it reads
        # before the upsert flow has seeded, so no delete between the two is skipped.
        migration = {"table.migration": "true"}
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        _, snapshot = reader(2, "full_refresh").read_table("app.orders", {}, {})
        floor = snapshot["commit_lsn"]
        bridge.now = 130
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 101},
            {"op": "INSERT", "tx_id": 7, "lsn": 102, "row": {"id": 9, "value": "i"}},
            {"op": "COMMIT", "tx_id": 7, "lsn": 125},
        ]
        _, upsert = reader(3).read_table("app.orders", snapshot, {})
        self.assertEqual(upsert["commit_lsn"], "125")
        capture = reader(4)
        capture.read_table("app.orders", upsert, migration)
        capture.read_table_deletes("app.orders", {}, migration)
        self.assertEqual([key[2] for key in self._lakebase.database.handoff], [0])

        cutover = reader(5)
        _, delete_seed = cutover.read_table_deletes("app.orders", {}, migration)
        _, upsert_seed = cutover.read_table("app.orders", {}, migration)

        self.assertEqual(upsert_seed["commit_lsn"], "125")
        self.assertEqual(delete_seed["commit_lsn"], floor)
        self.assertLess(int(floor), 125)

    def test_connector_context_manager_releases_connection(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)

        with connector:
            pass

        self.assertEqual(bridge.released_connections, 1)
        self.assertIsNone(connector._bridge_instance)

    def test_stream_retries_in_place_after_connection_drop(self):
        # A connection dropped mid-poll (SqliProtocolError, e.g. SQ_LODATA -1)
        # must be recovered by resetting the transport and reissuing the same
        # read under the held slot -- not surfaced as a stream failure. Verify
        # the poll eventually returns its records and the transport was reset
        # once per failed attempt.
        bridge = FakeBridge()
        bridge.reset_calls = 0
        bridge.reset_transport = lambda: setattr(bridge, "reset_calls", bridge.reset_calls + 1)
        attempts = {"n": 0}
        committed_tx = [
            {"op": "BEGIN", "tx_id": 8, "lsn": 101},
            {"op": "INSERT", "tx_id": 8, "lsn": 102, "row": {"id": 4, "value": "d"}},
            {"op": "COMMIT", "tx_id": 8, "lsn": 105},
        ]

        def flaky_changes(tables, start_lsn, timeout_seconds, max_records):
            attempts["n"] += 1
            if attempts["n"] <= 2:
                raise SqliProtocolError("SQ_LODATA server/ISAM error -1")
            return list(committed_tx)

        bridge.read_changes = flaky_changes
        connector = self.connector(bridge)

        with mock.patch.object(time, "sleep"):
            rows, offset = connector.read_table("app.orders", _stream_offset(), {})

        self.assertEqual(attempts["n"], 3)  # two drops, third succeeds
        self.assertEqual(bridge.reset_calls, 2)  # one reset per failed attempt
        self.assertGreater(len(list(rows)), 0)
        self.assertIsNotNone(offset)

    def test_stream_retries_a_reconnect_the_listener_refused(self):
        # The reconnect of an in-place retry met a listener still coming back: a refused
        # or timed-out connect is an OSError, not a protocol error, and ended the read.
        bridge = FakeBridge()
        bridge.reset_transport = lambda: None
        attempts = {"n": 0}
        real = bridge.read_changes

        def refused_then_back(*args):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise ConnectionRefusedError(111, "Connection refused")
            if attempts["n"] == 2:
                raise TimeoutError("timed out")
            return real(*args)

        bridge.read_changes = refused_then_back
        with mock.patch.object(time, "sleep"):
            _, offset = self.connector(bridge).read_table("app.orders", _stream_offset(), {})

        self.assertEqual(attempts["n"], 3)
        self.assertIsNotNone(offset)

    def test_stream_retries_a_reconnect_cut_in_its_tls_handshake_or_lookup(self):
        # A TLS handshake cut short (SSLEOFError), a failed name lookup and an unreachable
        # route are OSErrors but not ConnectionErrors: they ended the read at once. A
        # certificate that fails verification is configuration, and still does.
        import ssl

        for errors, tried in (
            (
                [
                    ssl.SSLEOFError(8, "EOF occurred in violation of protocol"),
                    socket.gaierror(-2, "Name or service not known"),
                    OSError(errno.EHOSTUNREACH, "No route to host"),
                ],
                4,
            ),
            ([ssl.SSLCertVerificationError(1, "certificate verify failed")], 1),
        ):
            with self.subTest(first=type(errors[0]).__name__, tried=tried):
                bridge = FakeBridge()
                bridge.reset_transport = lambda: None
                attempts = {"n": 0}
                real = bridge.read_changes

                def failing_then_back(*args, _errors=errors, _attempts=attempts, _real=real):
                    _attempts["n"] += 1
                    if _attempts["n"] <= len(_errors):
                        raise _errors[_attempts["n"] - 1]
                    return _real(*args)

                bridge.read_changes = failing_then_back
                with mock.patch.object(time, "sleep"):
                    if tried == 1:
                        with self.assertRaises(OSError):
                            self.connector(bridge).read_table("app.orders", _stream_offset(), {})
                    else:
                        self.connector(bridge).read_table("app.orders", _stream_offset(), {})
                self.assertEqual(attempts["n"], tried)

    def test_an_unbounded_read_is_not_reproducible_across_row_budgets(self):
        """Why a replay must be bounded: the same range can end in two places.

        An unbounded read stops at whichever transaction boundary the row budget
        falls on, so replaying a committed range without a bound can legitimately
        end early -- and the framework commits its own `end` regardless, dropping
        everything in between.
        """

        ends = {}
        for budget in ("10", "2"):
            bridge = FakeBridge()
            # A fresh state store per iteration: the staged pages live in this
            # test's temp directory, so a manifest surviving from the previous
            # iteration would point at pages that no longer exist.
            self._lakebase.database.records.clear()
            connector = self.connector(bridge)
            _, checkpoint = connector.read_table("app.orders", {}, {})
            bridge.changes = list(self._REPLAY_CHANGES)
            _, end = connector.read_table(
                "app.orders", checkpoint, {"max.records.per.batch": budget}
            )
            ends[budget] = end["commit_lsn"]

        self.assertEqual(ends["10"], "107")
        self.assertEqual(ends["2"], "104")


class ConnectionSlotLeaseLossTests(unittest.TestCase):
    """The heartbeat's lease-loss path.

    This path had no coverage, and a reference to a method the Volume removal
    deleted survived every test and the deployed bundle -- it only raises when a
    slot is actually acquired, which no offline test did. Every flow then failed
    with ``AttributeError: 'PurePythonInformixBridge' object has no attribute
    '_poison_connection_slot_lease'``.
    """

    def _bridge(self):
        bridge = object.__new__(informix_module.PurePythonInformixBridge)
        bridge.options = {}
        bridge._connected = True
        bridge._connect_lock = threading.RLock()
        bridge._operation_lock = threading.RLock()
        bridge._connection_lease_lost = threading.Event()
        bridge._connection_slot = "slot-0000"
        bridge._lakebase_slot = None
        bridge.transport = mock.Mock()
        return bridge

    def test_a_reconnect_after_the_lease_was_lost_opens_no_session(self):
        # A retry inside an operation (a CDC validation's, the clock read's) reconnects in
        # place. With the lease lost and its slot not yet given back, it opened a session
        # outside max.concurrent.connections; with the slot given back, it claimed another.
        bridge = self._bridge()
        bridge._connected = False
        bridge._lakebase_slot = object()
        bridge._connection_lease_lost.set()
        with (
            mock.patch.object(bridge, "_connect_transport") as connect,
            mock.patch.object(bridge, "_acquire_connection_slot") as claim,
            self.assertRaises(informix_module.ConnectionCapacityUnavailable),
        ):
            bridge._ensure_connected()
        connect.assert_not_called()
        claim.assert_not_called()

    def test_a_lease_lost_while_connecting_leaves_no_session_open(self):
        # The lease was checked only before the connect. Lost during it (a CA-file retry, a
        # slow login, the session's setup statements), the session it opened was taken
        # for a connected one, outside max.concurrent.connections, while the poisoning
        # waited behind the connect for the lock it holds.
        for held in (False, True):
            with self.subTest(held=held):
                bridge = self._bridge()
                bridge._connected = False
                bridge._lakebase_slot = object() if held else None
                bridge.transport.state = None

                def connect(bridge=bridge):
                    bridge._connection_lease_lost.set()  # the heartbeat gives the lease up

                with (
                    mock.patch.object(bridge, "_connect_transport", side_effect=connect),
                    mock.patch.object(bridge, "_acquire_connection_slot"),
                    mock.patch.object(bridge, "_apply_startup_jitter"),
                    mock.patch.object(bridge, "_release_connection_slot") as release,
                    self.assertRaises(informix_module.ConnectionCapacityUnavailable),
                ):
                    bridge._ensure_connected()
                self.assertFalse(bridge._connected)
                bridge.transport.close.assert_called()
                self.assertEqual(release.call_count, 0 if held else 1)

    def test_a_connect_interrupted_leaves_no_session_or_slot(self):
        # An interruption (KeyboardInterrupt, a cancelled task) during the login or setup
        # skipped the close and the slot's release, as only an Exception was caught.
        bridge = self._bridge()
        bridge._connected = False
        bridge.transport.state = None
        with (
            mock.patch.object(bridge, "_connect_transport", side_effect=KeyboardInterrupt),
            mock.patch.object(bridge, "_acquire_connection_slot"),
            mock.patch.object(bridge, "_apply_startup_jitter"),
            mock.patch.object(bridge, "_release_connection_slot") as release,
            self.assertRaises(KeyboardInterrupt),
        ):
            bridge._ensure_connected()
        bridge.transport.close.assert_called()
        release.assert_called_once()

    def test_a_setup_reconnect_after_the_lease_went_runs_no_more_setup(self):
        # A refused setup statement ends the session, and the bridge connects again for the
        # next one: with the lease lost meanwhile, on a session outside the limit.
        bridge = self._bridge()
        bridge.transport.connect.side_effect = bridge._connection_lease_lost.set
        with self.assertRaises(informix_module.ConnectionCapacityUnavailable):
            bridge._session_probe_failed(RuntimeError("-272"))
        bridge.transport.connect.assert_called_once()

    def test_a_stale_heartbeat_leaves_an_unseen_lease_loss_standing(self):
        # A heartbeat whose lease was released while it waited for the locks clears the
        # loss it published, as nothing is left to see it. A later read's lease loss,
        # published for an operation still in flight (_lease_loss_unseen), is that
        # operation's: cleared by the stale heartbeat, the operation returned a result
        # read without a slot.
        bridge = self._bridge()
        bridge._lease_signal_lock = threading.Lock()
        bridge._slot_lease_deadline = None
        stale_slot, stale_stop = object(), threading.Event()
        bridge._lakebase_slot = stale_slot
        lease = bridge._connection_lease_lost
        bridge._operation_lock.acquire()
        bridge._connect_lock.acquire()
        try:
            with mock.patch.object(informix_module, "_POISON_OPERATION_LOCK_SECONDS", 0.05):
                stale = threading.Thread(
                    target=bridge._poison_connection_slot_lease,
                    args=(stale_slot, stale_stop),
                    daemon=True,
                )
                stale.start()
                deadline = time.monotonic() + 5
                while not lease.is_set() and time.monotonic() < deadline:
                    time.sleep(0.01)
                time.sleep(0.2)  # past its operation-lock wait, now on the connect lock
                # Its lease released; a later read's poisoning published an unseen loss
                # and let that read's slot go.
                with bridge._lease_signal_lock:
                    stale_stop.set()
                bridge._lakebase_slot = None
                bridge._lease_loss_unseen = True
                lease.set()
        finally:
            bridge._connect_lock.release()
            bridge._operation_lock.release()
        stale.join(5)
        self.assertFalse(stale.is_alive())
        self.assertTrue(lease.is_set())
        self.assertTrue(bridge._lease_loss_unseen)

    def _poisoning_bridge(self):
        bridge = self._bridge()
        bridge._lease_signal_lock = threading.Lock()
        bridge._slot_lease_deadline = None
        bridge._lakebase_slot = object()
        return bridge

    def test_a_lease_lost_under_a_blocked_connect_shuts_its_socket_at_once(self):
        # A connect holds the connect lock through its login and setup statements. The
        # poisoning, its operation still in flight, waited for that lock before closing,
        # and the session stayed open past the lease until the login gave up by itself.
        bridge = self._poisoning_bridge()
        slot, stop = bridge._lakebase_slot, threading.Event()
        bridge._operation_lock.acquire()
        bridge._connect_lock.acquire()  # the connect, blocked in its login
        try:
            with mock.patch.object(informix_module, "_POISON_OPERATION_LOCK_SECONDS", 0.05):
                poisoning = threading.Thread(
                    target=bridge._poison_connection_slot_lease, args=(slot, stop), daemon=True
                )
                poisoning.start()
                deadline = time.monotonic() + 5
                while not bridge.transport.close.called and time.monotonic() < deadline:
                    time.sleep(0.01)
                bridge.transport.close.assert_called_with(abrupt=True)
                # Not marked unseen yet, without the lock: the operation woken would take the
                # loss down with the slot still held, and the next would reconnect on it.
                self.assertFalse(bridge.__dict__.get("_lease_loss_unseen"))
        finally:
            bridge._connect_lock.release()
            bridge._operation_lock.release()
        poisoning.join(5)
        self.assertFalse(poisoning.is_alive())

    def test_a_release_does_not_wait_out_its_join_on_a_poisoning_heartbeat(self):
        # The release stops the heartbeat and joins it under both locks; a heartbeat poisoning
        # the lease waited for the connect lock, and the release for the whole join (3 s).
        bridge = self._poisoning_bridge()
        slot, stop = bridge._lakebase_slot, threading.Event()
        bridge._operation_lock.acquire()
        bridge._connect_lock.acquire()
        try:
            with mock.patch.object(informix_module, "_POISON_OPERATION_LOCK_SECONDS", 0.05):
                heartbeat = threading.Thread(
                    target=bridge._poison_connection_slot_lease, args=(slot, stop), daemon=True
                )
                bridge._connection_slot_heartbeat = heartbeat
                bridge._connection_slot_heartbeat_stop = stop
                heartbeat.start()
                time.sleep(0.3)  # past its operation-lock wait, on the connect lock
                started = time.monotonic()
                bridge._release_connection_slot(release=False)
                self.assertLess(time.monotonic() - started, 1.0)
        finally:
            bridge._connect_lock.release()
            bridge._operation_lock.release()
        heartbeat.join(5)
        self.assertFalse(heartbeat.is_alive())

    def test_a_nested_operations_lease_loss_stands_for_the_outer_rollback(self):
        # The nested operation took the loss down when it saw it, and the outer one, ending
        # its ANSI transaction, sent ROLLBACK WORK over the session the lease no longer
        # covers, holding the operation lock the poisoning waits for.
        bridge = self._bridge()
        bridge._is_ansi_database = True
        bridge.transport.uncommitted = True
        lease = bridge._connection_lease_lost

        @informix_module._serialized_sqli_operation
        def inner(owner):
            lease.set()  # the poisoning, its operation in flight
            owner._lease_loss_unseen = True
            raise informix_module.SqliTransportError("socket shut by the poisoning")

        @informix_module._serialized_sqli_operation
        def outer(owner):
            inner(owner)

        with self.assertRaises(informix_module.ConnectionCapacityUnavailable):
            outer(bridge)
        bridge.transport.execute_command.assert_not_called()
        self.assertFalse(lease.is_set())  # taken down by the outermost operation

    def test_a_lost_leases_release_sends_no_release(self):
        # Its release is a no-op (reclaimed) or can't reach Lakebase, and ran under both
        # bridge locks, up to minutes in an outage.
        bridge = self._bridge()
        bridge._connected = False
        bridge._lakebase_slot = object()
        bridge._lease_signal_lock = threading.Lock()
        bridge._connection_lease_lost.set()
        with (
            mock.patch.object(bridge, "_lakebase_connection", return_value=mock.Mock()),
            mock.patch.object(informix_module, "release_slot") as release,
        ):
            bridge.release_connection()
        release.assert_not_called()
        self.assertIsNone(bridge._lakebase_slot)

    def test_a_heartbeat_released_while_it_reconnected_leaves_the_next_lease_alone(self):
        # Its reconnect outlasted the release's join: the bridge claimed another slot, and
        # the stale heartbeat took that lease's progress mark and set its own deadline.
        bridge = self._bridge()
        stop = threading.Event()
        state = mock.Mock()

        def reconnect(timeout=None):
            bridge._slot_progressed = True  # the next lease's
            bridge._slot_lease_deadline = 999.0
            stop.set()  # released meanwhile
            return mock.Mock(closed=False)

        state.connect.side_effect = reconnect
        bridge._lakebase = lambda: state
        # Two waits at most, so that a heartbeat going on renewing ends the test, not hangs it.
        waits = iter([False, False])
        stop.wait = lambda _seconds: next(waits, True)
        with mock.patch.object(informix_module, "heartbeat_slot") as renew:
            bridge._heartbeat_connection_slot(object(), stop, None)
        renew.assert_not_called()
        self.assertTrue(bridge._slot_progressed)
        self.assertEqual(bridge._slot_lease_deadline, 999.0)

    def test_a_claim_interrupted_after_it_won_gives_the_slot_back(self):
        # An interruption during the ticket's give-back, after the claim had won, left the
        # slot held and its heartbeat renewing, with no session.
        bridge = self._bridge()
        bridge._connected = False

        def claim(_budget=None):
            bridge._lakebase_slot = object()
            raise KeyboardInterrupt  # in the give-back, after the claim

        with (
            mock.patch.object(bridge, "_acquire_connection_slot", side_effect=claim),
            mock.patch.object(bridge, "_apply_startup_jitter"),
            mock.patch.object(bridge, "_release_connection_slot") as release,
            self.assertRaises(KeyboardInterrupt),
        ):
            bridge._ensure_connected()
        release.assert_called_once()

    def test_every_callback_the_heartbeat_is_handed_actually_exists(self):
        # The regression, stated directly: the acquisition path passes bound
        # methods to the heartbeat thread, and a missing one is invisible until a
        # slot is acquired at runtime.
        bridge = informix_module.PurePythonInformixBridge
        for name in (
            "_poison_connection_slot_lease",
            "_heartbeat_connection_slot",
            "_release_connection_slot",
        ):
            self.assertTrue(callable(getattr(bridge, name, None)), name)

    def test_losing_the_lease_closes_the_transport_and_releases_the_slot(self):
        bridge = self._bridge()
        released = []
        bridge._release_connection_slot = lambda **_: released.append(True)

        bridge._poison_connection_slot_lease()

        # The transport must close: the slot now belongs to another reader, so
        # continuing to use this connection would exceed the configured limit.
        bridge.transport.close.assert_called_once_with()
        self.assertFalse(bridge._connected)
        self.assertEqual(released, [True])

    def test_a_poisoned_lease_is_let_go_without_postgres(self):
        # The lease was reclaimed (its release is a no-op, by the epoch guard) or renewals
        # could not reach Lakebase (it expires within a heartbeat): a release from here
        # only ran Postgres I/O from the heartbeat thread under the bridge's locks.
        bridge = self._bridge()
        slot = object()
        bridge._lakebase_slot = slot
        bridge._connection_slot_heartbeat_stop = threading.Event()
        bridge._connection_slot_heartbeat = None
        bridge._lakebase_connection = mock.Mock(return_value=mock.Mock(closed=False))
        with mock.patch.object(informix_module, "release_slot") as release:
            bridge._poison_connection_slot_lease()
        release.assert_not_called()
        bridge._lakebase_connection.assert_not_called()
        self.assertIsNone(bridge._lakebase_slot)
        self.assertIsNone(bridge._connection_slot)
        self.assertFalse(bridge._connected)

    def test_lease_loss_is_published_then_cleared(self):
        bridge = self._bridge()
        observed = []
        bridge._release_connection_slot = lambda **_: observed.append(
            bridge._connection_lease_lost.is_set()
        )

        bridge._poison_connection_slot_lease()

        # Set while the in-flight operation is still unwinding, so its wrapper
        # discards the result, and cleared afterwards so the bridge can reconnect.
        self.assertEqual(observed, [True])
        self.assertFalse(bridge._connection_lease_lost.is_set())

    def test_a_failing_transport_close_still_releases_the_slot(self):
        bridge = self._bridge()
        bridge.transport.close.side_effect = OSError("already gone")
        released = []
        bridge._release_connection_slot = lambda **_: released.append(True)

        bridge._poison_connection_slot_lease()

        # Otherwise a broken socket would strand capacity until the lease expired.
        self.assertEqual(released, [True])

    @staticmethod
    def _held_operation_lock(clock):
        """An operation lock an operation holds throughout: each timed wait for it runs out,
        advancing ``clock``; returns the lock and the list of the waits."""
        waits = []

        def acquire(blocking=True, timeout=-1):
            if blocking:
                waits.append(timeout)
                clock[0] += timeout
            return False

        lock = mock.Mock()
        lock.acquire.side_effect = acquire
        return lock, waits

    def test_poisoning_proceeds_when_the_operation_lock_is_held(self):
        bridge = self._bridge()
        released = []
        bridge._release_connection_slot = lambda **_: released.append(True)
        # Simulate an operation that outlives the bounded wait.
        clock = [1000.0]
        bridge._operation_lock, waits = self._held_operation_lock(clock)

        with mock.patch.object(informix_module.time, "monotonic", lambda: clock[0]):
            bridge._poison_connection_slot_lease()

        # It must not wait forever: the releaser may be joining this very thread. In
        # steps, so that a release begun meanwhile ends the wait.
        self.assertAlmostEqual(sum(waits), informix_module._POISON_OPERATION_LOCK_SECONDS)
        self.assertLessEqual(max(waits), 0.1)
        self.assertEqual(released, [True])

    def test_poisoning_waits_for_the_operation_no_longer_than_the_lease_has_left(self):
        # The wait for the operation in flight was a fixed 30 s from when the lease was
        # given up: a renewal that stalled first gave it up after the lease had run out,
        # and the session went on another 30 s while Postgres had freed its slot.
        heartbeat = informix_module._CONNECTION_SLOT_HEARTBEAT_SECONDS
        lease = informix_module._CONNECTION_SLOT_LEASE_SECONDS
        for left, expected in ((-30.0, 0.0), (12.0, 12.0), (lease, None)):
            with self.subTest(left=left):
                bridge = self._bridge()
                bridge._release_connection_slot = lambda **_: None
                clock = [1000.0]
                bridge._operation_lock, waits = self._held_operation_lock(clock)
                bridge._slot_lease_deadline = clock[0] + left
                with mock.patch.object(informix_module.time, "monotonic", lambda: clock[0]):
                    bridge._poison_connection_slot_lease()
                poison = informix_module._POISON_OPERATION_LOCK_SECONDS
                self.assertAlmostEqual(sum(waits), poison if expected is None else expected)
        # The heartbeat records the deadline: a lease from the claim, then from each renewal.
        bridge = self._bridge()
        stop, clock = threading.Event(), [0.0]
        state = mock.Mock()
        state.connect.return_value = mock.Mock(closed=False)
        bridge._lakebase = lambda: state
        deadlines = []

        def wait(seconds):
            clock[0] += seconds
            deadlines.append(bridge._slot_lease_deadline)
            return len(deadlines) >= 2

        stop.wait = wait
        with (
            mock.patch.object(informix_module.time, "monotonic", lambda: clock[0]),
            mock.patch.object(informix_module, "heartbeat_slot", return_value=True),
        ):
            bridge._heartbeat_connection_slot(object(), stop, None, claimed_at=0.0)
        self.assertEqual(deadlines, [lease, heartbeat + lease])

    def test_an_operation_that_outlives_the_shutdown_still_finds_its_lease_lost(self):
        # The shutdown waits a bounded time for the operation in flight, then closes the
        # transport under it. Clearing the loss then let that operation return a result
        # read without a slot, or take the closed socket for a network drop and retry in
        # place. The loss now stands until an operation has seen it; the next connects.
        bridge = self._bridge()
        bridge._release_connection_slot = lambda **_: None
        started, proceed = threading.Event(), threading.Event()

        @informix_module._serialized_sqli_operation
        def operation(self, wait):
            if wait:
                started.set()
                proceed.wait(5)
            return "rows"

        outcome = []

        def run():
            try:
                outcome.append(operation(bridge, True))
            except Exception as error:  # the test reports what the operation got
                outcome.append(error)

        worker = threading.Thread(target=run)
        worker.start()
        self.assertTrue(started.wait(5))
        with mock.patch.object(informix_module, "_POISON_OPERATION_LOCK_SECONDS", 0.05):
            bridge._poison_connection_slot_lease()
        # Closed under the operation, and the loss still stands for it.
        bridge.transport.close.assert_called_once()
        self.assertTrue(bridge._connection_lease_lost.is_set())
        proceed.set()
        worker.join(5)
        self.assertIsInstance(outcome[0], ConnectionCapacityUnavailable)
        # Seen once: the next operation is free to connect afresh.
        self.assertFalse(bridge._connection_lease_lost.is_set())
        self.assertEqual(operation(bridge, False), "rows")

    def test_a_lease_loss_seen_after_its_slot_was_released_leaves_the_next_slot_alone(self):
        # The heartbeat's renewal failed while an operation held the lock. The read ended
        # and released its slot, and the next read claimed another and connected; the
        # shutdown, given the lock at last, closed that read's transport and freed its slot.
        bridge = self._bridge()
        first, second = object(), object()
        stop = threading.Event()
        bridge._lakebase_slot = first
        bridge._connection_slot_heartbeat_stop = stop
        bridge._connection_slot_heartbeat = None
        bridge._lakebase_connection = mock.Mock()
        later = mock.Mock()
        with mock.patch.object(informix_module, "release_slot") as release:
            bridge._operation_lock.acquire()
            poisoner = threading.Thread(
                target=bridge._poison_connection_slot_lease, args=(first, stop)
            )
            poisoner.start()
            self.assertTrue(bridge._connection_lease_lost.wait(5))
            bridge.release_connection()
            bridge._lakebase_slot, bridge.transport, bridge._connected = second, later, True
            bridge._operation_lock.release()
            poisoner.join(5)

        self.assertFalse(poisoner.is_alive())
        # The first lease was lost when the read released it: no release went out for it.
        self.assertEqual([call.args[1] for call in release.call_args_list], [])
        later.close.assert_not_called()
        self.assertIs(bridge._lakebase_slot, second)
        self.assertTrue(bridge._connected)
        self.assertFalse(bridge._connection_lease_lost.is_set())

    def test_a_lease_loss_published_while_the_release_ran_does_not_outlive_it(self):
        # The heartbeat found its lease held, then published the loss after
        # release_connection had cleared it, before the release stopped it: the loss stood
        # for the next read, whose first operation would fail on it.
        bridge = self._bridge()
        first, second = object(), object()
        stop = threading.Event()
        bridge._lakebase_slot = first
        bridge._connection_slot_heartbeat_stop = stop
        bridge._connection_slot_heartbeat = None
        bridge._lakebase_connection = mock.Mock()
        bridge._connected = True
        poisoner = threading.Thread(target=bridge._poison_connection_slot_lease, args=(first, stop))

        def close():
            # Between the release's clear and its stop: the heartbeat reports, then waits
            # for the operation lock this thread holds.
            poisoner.start()
            self.assertTrue(bridge._connection_lease_lost.wait(5))

        bridge.transport = mock.Mock(close=mock.Mock(side_effect=close))
        later = mock.Mock()
        with (
            mock.patch.object(informix_module, "release_slot"),
            mock.patch.object(bridge, "_publish_connection_backlog_hint"),
        ):
            bridge._operation_lock.acquire()
            bridge.release_connection()
            bridge._lakebase_slot, bridge.transport, bridge._connected = second, later, True
            self.assertFalse(bridge._connection_lease_lost.is_set())
            bridge._operation_lock.release()
            poisoner.join(5)

        self.assertFalse(poisoner.is_alive())
        later.close.assert_not_called()
        self.assertFalse(bridge._connection_lease_lost.is_set())

    def test_a_holders_work_is_counted_once_at_its_next_renewal(self):
        # A drain's staged pages are the pool's progress for the readers waiting for a slot
        # behind it; work done during a renewal counts at the one after.
        bridge = self._bridge()
        bridge._lakebase_slot = object()
        stop = threading.Event()
        state = mock.Mock()
        state.connect.return_value = mock.Mock(closed=False)
        bridge._lakebase = lambda: state
        renewals = []

        def renew(_connection, _slot, progressed=False):
            renewals.append(progressed)
            if len(renewals) == 1:
                bridge.note_progress()
            if len(renewals) == 3:
                stop.set()
            return True

        bridge.note_progress()
        with (
            mock.patch.object(informix_module, "heartbeat_slot", renew),
            mock.patch.object(informix_module, "_CONNECTION_SLOT_HEARTBEAT_SECONDS", 0.01),
        ):
            bridge._heartbeat_connection_slot(object(), stop, None)

        self.assertEqual(renewals, [True, True, False])

    def test_work_is_counted_at_the_renewal_that_succeeds(self):
        bridge = self._bridge()
        bridge._lakebase_slot = object()
        stop = threading.Event()
        state = mock.Mock()
        state.connect.return_value = mock.Mock(closed=False)
        bridge._lakebase = lambda: state
        renewals = []

        def renew(_connection, _slot, progressed=False):
            renewals.append(progressed)
            if len(renewals) == 1:
                raise OSError("Lakebase unreachable")
            stop.set()
            return True

        bridge.note_progress()
        with (
            mock.patch.object(informix_module, "heartbeat_slot", renew),
            mock.patch.object(informix_module, "_CONNECTION_SLOT_HEARTBEAT_SECONDS", 0.01),
        ):
            bridge._heartbeat_connection_slot(object(), stop, None)

        self.assertEqual(renewals, [True, True])

    def test_work_without_a_slot_counts_for_none(self):
        # A drain still waiting for its slot reports progress to its consumer only.
        bridge = self._bridge()
        bridge.note_progress()
        self.assertFalse(getattr(bridge, "_slot_progressed", False))

    def test_heartbeat_reports_lease_loss_when_renewal_is_rejected(self):
        bridge = self._bridge()
        reported = []
        stop = threading.Event()
        state = mock.Mock()
        state.connect.return_value = mock.Mock(closed=False)
        bridge._lakebase = lambda: state
        with mock.patch.object(informix_module, "heartbeat_slot", return_value=False):
            with mock.patch.object(informix_module, "_CONNECTION_SLOT_HEARTBEAT_SECONDS", 0.01):
                bridge._heartbeat_connection_slot(object(), stop, lambda: reported.append(True))

        self.assertEqual(reported, [True])

    def test_heartbeat_gives_the_lease_up_before_postgres_frees_it(self):
        # Postgres frees the slot a lease after its last renewal. Renewals failing from
        # then on: the lease is given up while the next renewal would still be in time,
        # not a lease after the first failure, by when another reader may hold the slot.
        # A reconnect waits no longer than the lease has left less a heartbeat, the time
        # the renewal after it may take.
        bridge = self._bridge()
        reported, timeouts, clock = [], [], [0.0]
        stop = threading.Event()
        state = mock.Mock()

        def connect(timeout=None):
            timeouts.append(timeout)
            raise OSError("Lakebase unreachable")

        state.connect.side_effect = connect
        bridge._lakebase = lambda: state

        def wait(_seconds):
            clock[0] += informix_module._CONNECTION_SLOT_HEARTBEAT_SECONDS
            return False

        stop.wait = wait
        with mock.patch.object(informix_module.time, "monotonic", lambda: clock[0]):
            bridge._heartbeat_connection_slot(object(), stop, lambda: reported.append(clock[0]))

        lease = informix_module._CONNECTION_SLOT_LEASE_SECONDS
        heartbeat = informix_module._CONNECTION_SLOT_HEARTBEAT_SECONDS
        self.assertEqual(reported, [lease - heartbeat])
        self.assertEqual(
            timeouts,
            [max(1.0, lease - heartbeat * (n + 1)) for n in range(1, len(timeouts) + 1)],
        )

    def test_a_renewal_failing_late_is_tried_again_while_still_in_time(self):
        # A renewal that failed just short of the point where the next one would come too
        # late slept a whole heartbeat: the try after it began as the lease ran out, and,
        # stalled to its socket timeout, gave the lease up half a minute after Postgres
        # could free the slot. The first renewal, too, is due a heartbeat after the claim
        # began, not after the heartbeat thread started.
        bridge = self._bridge()
        heartbeat = informix_module._CONNECTION_SLOT_HEARTBEAT_SECONDS
        lease = informix_module._CONNECTION_SLOT_LEASE_SECONDS
        reported, starts, waits, clock = [], [], [], [0.0]
        stop = threading.Event()
        state = mock.Mock()
        state.connect.return_value = mock.Mock(closed=False)
        bridge._lakebase = lambda: state

        def wait(seconds):
            waits.append(seconds)
            clock[0] += seconds
            return False

        # The claim began 10 s before the thread; renewed then at 20 s, then a renewal
        # that fails after 29 s, one that fails at once, and one that stalls 30 s.
        script = [(0.0, True), (29.0, False), (0.0, False), (30.0, False), (0.0, False)]

        def renew(_connection, _slot, **_kwargs):
            took, held = script[len(starts)]
            starts.append(clock[0])
            clock[0] += took
            if not held:
                raise OSError("Lakebase unreachable")
            return True

        stop.wait = wait
        with (
            mock.patch.object(informix_module.time, "monotonic", lambda: clock[0]),
            mock.patch.object(informix_module, "heartbeat_slot", side_effect=renew),
        ):
            bridge._heartbeat_connection_slot(
                object(), stop, lambda: reported.append(clock[0]), claimed_at=-10.0
            )
        self.assertEqual(waits[0], heartbeat - 10.0)
        renewed = starts[0]
        self.assertEqual(len(reported), 1)
        self.assertLessEqual(reported[0], renewed + lease)
        self.assertLessEqual(starts[-1], renewed + lease - heartbeat)

    def test_no_renewal_starts_too_late_to_end_within_the_lease(self):
        # A renewal that failed 89.5 s into the lease waited at least a second more, and the
        # try after it, its connect and its query (up to a heartbeat on the socket timeout),
        # ran past the lease. The last one in time starts a renewal's length before its end.
        bridge = self._bridge()
        heartbeat = informix_module._CONNECTION_SLOT_HEARTBEAT_SECONDS
        lease = informix_module._CONNECTION_SLOT_LEASE_SECONDS
        reported, starts, clock = [], [], [0.0]
        stop = threading.Event()
        state = mock.Mock()
        state.connect.return_value = mock.Mock(closed=False)
        bridge._lakebase = lambda: state

        def wait(seconds):
            clock[0] += seconds
            return False

        script = [(0.0, True), (59.5, False), (0.0, False), (0.0, False)]

        def renew(_connection, _slot, **_kwargs):
            took, held = script[len(starts)]
            starts.append(clock[0])
            clock[0] += took
            if not held:
                raise OSError("Lakebase unreachable")
            return True

        stop.wait = wait
        with (
            mock.patch.object(informix_module.time, "monotonic", lambda: clock[0]),
            mock.patch.object(informix_module, "heartbeat_slot", side_effect=renew),
        ):
            bridge._heartbeat_connection_slot(
                object(), stop, lambda: reported.append(clock[0]), claimed_at=0.0
            )
        renewed = starts[0]
        self.assertEqual(len(reported), 1)
        self.assertTrue(
            all(start <= renewed + lease - heartbeat - 1.0 for start in starts[1:]), starts
        )

    def test_a_slow_renewal_counts_the_lease_from_when_it_started(self):
        # Postgres stamps renewed_at as the renewal runs, so the lease runs from no later
        # than the renewal's start: timed from its return instead, a renewal that took 40 s
        # had the heartbeat give the lease up after Postgres could have freed the slot.
        bridge = self._bridge()
        heartbeat = informix_module._CONNECTION_SLOT_HEARTBEAT_SECONDS
        lease = informix_module._CONNECTION_SLOT_LEASE_SECONDS
        reported, starts, clock = [], [], [0.0]
        stop = threading.Event()
        state = mock.Mock()
        state.connect.return_value = mock.Mock(closed=False)
        bridge._lakebase = lambda: state

        def wait(_seconds):
            clock[0] += heartbeat
            return False

        def renew(_connection, _slot, **_kwargs):
            starts.append(clock[0])
            if len(starts) > 1:
                raise OSError("Lakebase unreachable")
            clock[0] += 40.0
            return True

        stop.wait = wait
        with (
            mock.patch.object(informix_module.time, "monotonic", lambda: clock[0]),
            mock.patch.object(informix_module, "heartbeat_slot", side_effect=renew),
        ):
            bridge._heartbeat_connection_slot(object(), stop, lambda: reported.append(clock[0]))

        self.assertEqual(len(reported), 1)
        # Before Postgres can free the slot: a lease after the successful renewal began.
        self.assertLess(reported[0], starts[0] + lease)

    def test_after_a_slow_renewal_the_next_is_due_from_when_it_began(self):
        # The lease runs from each renewal's start; the wait for the next ran a whole
        # heartbeat from its return. A renewal slower than the lease less a heartbeat had
        # the next one begin after Postgres could free the slot, its session still open.
        bridge = self._bridge()
        lease = informix_module._CONNECTION_SLOT_LEASE_SECONDS
        starts, clock = [], [0.0]
        stop = threading.Event()
        state = mock.Mock()
        state.connect.return_value = mock.Mock(closed=False)
        bridge._lakebase = lambda: state

        def wait(seconds):
            clock[0] += seconds
            return len(starts) >= 3

        def renew(_connection, _slot, **_kwargs):
            starts.append(clock[0])
            clock[0] += 95.0
            return True

        stop.wait = wait
        with (
            mock.patch.object(informix_module.time, "monotonic", lambda: clock[0]),
            mock.patch.object(informix_module, "heartbeat_slot", side_effect=renew),
        ):
            bridge._heartbeat_connection_slot(object(), stop, None)

        self.assertEqual(len(starts), 3)
        self.assertTrue(
            all(later - earlier < lease for earlier, later in zip(starts, starts[1:])), starts
        )

    def test_releasing_a_slot_stops_its_heartbeat_thread(self):
        # The regression: release freed the slot but left the heartbeat running.
        # Another reader then claimed the slot and bumped the epoch, so the stale
        # thread's next renewal was rejected -- correctly reported as a lost lease,
        # poisoning a transport whose owner had already finished. 16 flows, exactly
        # max.concurrent.connections, failed this way.
        bridge = self._bridge()
        stop = threading.Event()
        finished = threading.Event()

        def heartbeat_body():
            stop.wait(5.0)
            finished.set()

        thread = threading.Thread(target=heartbeat_body, daemon=True)
        thread.start()
        bridge._connection_slot_heartbeat_stop = stop
        bridge._connection_slot_heartbeat = thread
        bridge._lakebase_slot = object()
        bridge._lakebase_connection = lambda: mock.Mock()

        with mock.patch.object(informix_module, "release_slot", return_value=True):
            bridge._release_connection_slot()

        self.assertTrue(stop.is_set(), "release did not signal the heartbeat to stop")
        # Asserted without waiting: release must not return until the thread is
        # gone, or the slot is freed while a renewal may still be in flight.
        self.assertFalse(thread.is_alive(), "release returned before the heartbeat exited")
        self.assertTrue(finished.is_set())
        # Handles are cleared so a second release cannot signal the same thread.
        self.assertIsNone(bridge._connection_slot_heartbeat)
        self.assertIsNone(bridge._connection_slot_heartbeat_stop)

    def test_release_forgets_the_slot(self):
        # release_connection publishes a backlog hint only while a slot is held, so a
        # released bridge must not still look like it holds one.
        bridge = self._bridge()
        bridge._connection_slot_heartbeat_stop = None
        bridge._connection_slot_heartbeat = None
        bridge._lakebase_slot = object()
        bridge._lakebase_connection = lambda: mock.Mock()

        with mock.patch.object(informix_module, "release_slot", return_value=True):
            bridge._release_connection_slot()

        self.assertIsNone(bridge._connection_slot)

    def test_release_stops_the_heartbeat_even_with_no_slot_held(self):
        # Ordering matters: the thread must be stopped before the early return for
        # an already-released slot, or a poisoned release leaks it.
        bridge = self._bridge()
        stop = threading.Event()
        bridge._connection_slot_heartbeat_stop = stop
        bridge._connection_slot_heartbeat = None
        bridge._lakebase_slot = None

        bridge._release_connection_slot()

        self.assertTrue(stop.is_set())

    def test_release_from_inside_the_heartbeat_does_not_join_itself(self):
        # The poison path runs on the heartbeat thread; joining itself would hang.
        bridge = self._bridge()
        stop = threading.Event()
        bridge._lakebase_slot = object()
        bridge._lakebase_connection = lambda: mock.Mock()
        outcome = []

        def release_from_heartbeat():
            bridge._connection_slot_heartbeat_stop = stop
            bridge._connection_slot_heartbeat = threading.current_thread()
            with mock.patch.object(informix_module, "release_slot", return_value=True):
                bridge._release_connection_slot()
            outcome.append("returned")

        thread = threading.Thread(target=release_from_heartbeat, daemon=True)
        thread.start()
        thread.join(timeout=5.0)

        self.assertEqual(outcome, ["returned"], "release deadlocked joining its own thread")

    def test_heartbeat_exits_immediately_once_release_has_begun(self):
        bridge = self._bridge()
        reported = []
        stop = threading.Event()
        stop.set()

        bridge._heartbeat_connection_slot(object(), stop, lambda: reported.append(True))

        self.assertEqual(reported, [])

    def test_release_racing_a_rejected_renewal_is_not_poisoned(self):
        # The ordering that matters: renewal is rejected, but by the time it
        # returns the owner has begun releasing. A releaser sets stop then joins
        # this thread, so poisoning here would have the two wait on each other.
        bridge = self._bridge()
        reported = []
        stop = threading.Event()
        state = mock.Mock()
        state.connect.return_value = mock.Mock(closed=False)
        bridge._lakebase = lambda: state

        def reject_and_release(_connection, _slot):
            stop.set()  # the releaser wins the race while we were renewing
            return False

        with mock.patch.object(informix_module, "heartbeat_slot", reject_and_release):
            with mock.patch.object(informix_module, "_CONNECTION_SLOT_HEARTBEAT_SECONDS", 0.01):
                bridge._heartbeat_connection_slot(object(), stop, lambda: reported.append(True))

        self.assertEqual(reported, [])

    def test_a_client_the_server_closed_under_a_command_is_connected_again(self):
        # A command done and then SQ_EXIT closes the client (SQ_EXIT after SQ_DONE), which
        # the bridge, still taking itself for connected, never saw: the next query failed,
        # "session is not open", where a caller without a reconnect loop gave up.
        class Transport:
            db_locale = "en_US.819"

            def __init__(self):
                self.state = types.SimpleNamespace(name="POISONED")
                self.connects = 0

            def connect(self):
                self.connects += 1
                self.state = types.SimpleNamespace(name="DATABASE_OPEN")

            def close(self):
                pass

            def execute(self, sql, parameters=(), max_result_bytes=None):
                return [{"dbs_collate": "en_US.819"}]

            def execute_command(self, sql):
                pass

        bridge = informix_module.PurePythonInformixBridge(
            {
                "hostname": "localhost",
                "database": "demo",
                "user": "informix",
                "password": "secret",
                "server": "demo_on",
            }
        )
        bridge.transport = Transport()
        bridge._connected = True
        bridge._is_ansi_database = False
        bridge._newline_refused = True
        bridge._lakebase_slot = object()  # the slot it holds, kept
        bridge._apply_startup_jitter = lambda: None

        bridge._ensure_connected()

        self.assertEqual(bridge.transport.connects, 1)
        self.assertTrue(bridge._connected)

    def test_a_release_whose_hint_read_breaks_an_ansi_commit_returns(self):
        # The hint's log position read is an operation, so in an ANSI database it ends with
        # a COMMIT WORK, and a session broken under it resets the transport. The release
        # held the connect lock there, and the reset waited on it for good, with the
        # operation lock and the slot held.
        class Transport:
            uncommitted = False

            def __init__(self):
                self.closed = 0

            def execute(self, sql, parameters=(), max_result_bytes=None):
                self.uncommitted = True
                return [{"uniqid": 5, "used": 10}]

            def execute_command(self, sql):
                raise informix_module.SqliTransportError("gone")

            def close(self):
                self.closed += 1

        bridge = informix_module.PurePythonInformixBridge(
            {
                "hostname": "localhost",
                "database": "demo",
                "user": "informix",
                "password": "secret",
                "server": "demo_on",
            }
        )
        bridge.transport = Transport()
        bridge._connected = True
        bridge._is_ansi_database = True
        bridge._connection_slot = "slot-0000"
        bridge._lakebase_connection = lambda: object()
        bridge._lakebase_namespace = lambda: "ns"
        released = []
        bridge._release_connection_slot = lambda **_: released.append(True)
        published = []

        with mock.patch.object(
            informix_module, "publish_backlog_hint", lambda *args: published.append(args[-1])
        ):
            worker = threading.Thread(target=bridge.release_connection, daemon=True)
            worker.start()
            worker.join(5)

        self.assertFalse(worker.is_alive(), "the release waited on its own lock")
        self.assertEqual(len(published), 1)
        self.assertEqual(released, [True])
        self.assertFalse(bridge._connected)


class LeaseTeardownTests(unittest.TestCase):
    """A session's teardown and a lost lease's shutdown, against interruptions and races."""

    def _bridge(self, *, connected=True, slot=None):
        bridge = object.__new__(informix_module.PurePythonInformixBridge)
        bridge.options = {}
        bridge._connected = connected
        bridge._connect_lock = threading.RLock()
        bridge._operation_lock = threading.RLock()
        bridge._connection_lease_lost = threading.Event()
        bridge._lease_signal_lock = threading.Lock()
        bridge._connection_slot = "slot-0001" if slot is not None else None
        bridge._lakebase_slot = slot
        bridge._connection_slot_heartbeat_stop = None
        bridge._connection_slot_heartbeat = None
        bridge._slot_lease_deadline = None
        bridge.transport = mock.Mock()
        bridge.transport.state = None
        bridge._lakebase_connection = mock.Mock()
        bridge._lakebase_namespace = lambda: "ns"
        return bridge

    def test_an_interrupted_backlog_hint_still_tears_the_session_down(self):
        # The hint ran outside the teardown and caught Exception alone: a cancelled task
        # during it left the session open, the bridge connected, and its heartbeat renewing
        # the slot for good once the reader dropped the bridge.
        bridge = self._bridge(slot=object())
        stop = threading.Event()
        bridge._connection_slot_heartbeat_stop = stop
        bridge.current_lsn = mock.Mock(side_effect=KeyboardInterrupt)
        with (
            mock.patch.object(informix_module, "publish_backlog_hint"),
            mock.patch.object(informix_module, "release_slot"),
            self.assertRaises(KeyboardInterrupt),
        ):
            bridge.release_connection()
        bridge.transport.close.assert_called_once()
        self.assertTrue(stop.is_set())
        self.assertFalse(bridge._connected)
        self.assertIsNone(bridge._lakebase_slot)

    def test_a_lease_lost_during_the_backlog_hint_is_let_go_without_postgres_io(self):
        # The loss was read before the hint: one the heartbeat published during it still
        # sent the release, under both locks, to a Lakebase it may not reach.
        bridge = self._bridge(slot=object())

        def lsn():
            bridge._connection_lease_lost.set()
            return 5

        bridge.current_lsn = lsn
        with (
            mock.patch.object(bridge, "_release_connection_slot") as release,
            mock.patch.object(informix_module, "publish_backlog_hint"),
        ):
            bridge.release_connection()
        self.assertFalse(release.call_args.kwargs["release"])

    def test_an_interrupted_heartbeat_join_still_lets_the_slot_go(self):
        # Cut short at the join, the slot stayed held with no heartbeat: the next connect
        # took it for its own (held) and ran on it unrenewed.
        bridge = self._bridge(slot=object())
        bridge.current_lsn = mock.Mock(return_value=1)
        heartbeat = mock.Mock(ident=4242)
        heartbeat.join.side_effect = KeyboardInterrupt
        bridge._connection_slot_heartbeat = heartbeat
        with (
            mock.patch.object(informix_module, "publish_backlog_hint"),
            mock.patch.object(informix_module, "release_slot"),
            self.assertRaises(KeyboardInterrupt),
        ):
            bridge.release_connection()
        self.assertIsNone(bridge._lakebase_slot)

    def test_a_release_during_a_reported_loss_does_not_wait_out_its_join(self):
        # A loss the heartbeat reported during the hint: its shutdown waited for the
        # operation lock the release held, and the release waited out its join (3 s)
        # under both locks.
        slot, stop = object(), threading.Event()
        bridge = self._bridge(slot=slot)
        bridge._connection_slot_heartbeat_stop = stop
        poisoner = threading.Thread(
            target=bridge._poison_connection_slot_lease, args=(slot, stop), daemon=True
        )
        bridge._connection_slot_heartbeat = poisoner

        def lsn():
            poisoner.start()
            bridge._connection_lease_lost.wait(5)
            time.sleep(0.2)  # the shutdown now waits for the operation lock
            return 7

        bridge.current_lsn = lsn
        with (
            mock.patch.object(informix_module, "publish_backlog_hint"),
            mock.patch.object(informix_module, "release_slot"),
        ):
            started = time.monotonic()
            bridge.release_connection()
            elapsed = time.monotonic() - started
        poisoner.join(35)
        self.assertLess(elapsed, 1.5)

    def test_a_loss_during_an_operations_first_connect_does_not_stand(self):
        # The lease lost while the read's first connect logged in: the connect gave its slot
        # back, the shutdown waiting behind it returned, and nothing took the loss down.
        # Every later operation of the read failed on it (12).
        bridge = self._bridge(connected=False)
        lease = bridge._connection_lease_lost
        claims, connects = [], []

        def claim(_budget=None):
            slot, stop = object(), threading.Event()
            bridge._lakebase_slot = slot
            bridge._connection_slot = "slot-0001"
            bridge._connection_slot_heartbeat_stop = stop
            target = bridge._poison_connection_slot_lease if not claims else (lambda *_: None)
            heartbeat = threading.Thread(target=target, args=(slot, stop), daemon=True)
            claims.append(heartbeat)
            bridge._connection_slot_heartbeat = heartbeat
            heartbeat.start()

        def connect(*_args, **_kwargs):
            connects.append(True)
            if len(connects) == 1:
                self.assertTrue(lease.wait(5))
                time.sleep(0.3)  # the shutdown now waits behind the connect lock

        bridge._claim_connection_slot = claim
        bridge.transport.connect = mock.Mock(side_effect=connect)

        @informix_module._serialized_sqli_operation
        def connecting(owner):
            owner._ensure_connected()
            return "rows"

        with (
            mock.patch.object(informix_module, "_POISON_OPERATION_LOCK_SECONDS", 0.05),
            mock.patch.object(informix_module, "release_slot"),
        ):
            with self.assertRaises(ConnectionCapacityUnavailable):
                connecting(bridge)
            self.assertFalse(lease.is_set())
            self.assertEqual(connecting(bridge), "rows")

    def test_an_operation_ending_before_the_shutdown_marks_it_leaves_no_loss(self):
        # The operation ended between the shutdown giving up on the operation lock and its
        # mark: it saw the loss (13) and could not take it down, and the shutdown, taking it
        # for in flight, left it standing, so the next operation failed on it too (12).
        slot, stop = object(), threading.Event()
        bridge = self._bridge(slot=slot)
        bridge._connection_slot_heartbeat_stop = stop
        started, may_end, ended = threading.Event(), threading.Event(), threading.Event()
        results = []

        @informix_module._serialized_sqli_operation
        def operation(_owner):
            started.set()
            may_end.wait(5)
            return "rows"

        @informix_module._serialized_sqli_operation
        def later(_owner):
            return "ok"

        def run():
            try:
                results.append(operation(bridge))
            except Exception as error:  # noqa: BLE001 - what the operation got
                results.append(error)
            finally:
                ended.set()

        def warning(message, *_args, **_kwargs):
            if "operation lock" in str(message):  # 25: given up on the operation lock
                may_end.set()
                self.assertTrue(ended.wait(5))

        logger = mock.Mock()
        logger.warning.side_effect = warning
        worker = threading.Thread(target=run, daemon=True)
        worker.start()
        self.assertTrue(started.wait(5))
        with (
            mock.patch.object(informix_module, "_POISON_OPERATION_LOCK_SECONDS", 0.05),
            mock.patch("logging.getLogger", return_value=logger),
        ):
            bridge._poison_connection_slot_lease(slot, stop)
        worker.join(5)
        self.assertIsInstance(results[0], ConnectionCapacityUnavailable)
        self.assertEqual(later(bridge), "ok")

    def test_a_socket_a_connect_opens_after_the_shutdown_began_is_shut(self):
        # The shutdown shut the socket once, before the connect holding the lock had made
        # it (its CA file read, its TCP connect): the session logged in past the lease.
        class Transport:
            def __init__(self):
                self._socket, self.shut, self.state = None, [], None

            def close(self, abrupt=False):
                if abrupt and self._socket is not None:
                    self.shut.append(self._socket)
                self._socket = None

        slot, stop = object(), threading.Event()
        bridge = self._bridge(slot=slot)
        bridge._connection_slot_heartbeat_stop = stop
        transport = Transport()
        bridge.transport = transport
        bridge._operation_lock.acquire()  # an operation in flight
        bridge._connect_lock.acquire()  # its connect under way, no socket made yet
        shutter = threading.Thread(
            target=bridge._poison_connection_slot_lease, args=(slot, stop), daemon=True
        )
        try:
            with mock.patch.object(informix_module, "_POISON_OPERATION_LOCK_SECONDS", 0.05):
                shutter.start()
                time.sleep(0.3)
                transport._socket = "socket-2"  # the connect opens its socket
                time.sleep(0.5)
                self.assertIn("socket-2", transport.shut)
        finally:
            bridge._connect_lock.release()
            bridge._operation_lock.release()
            shutter.join(5)

    def test_a_rejected_renewal_waits_for_no_operation(self):
        # Rejected, the lease is another reader's already; the shutdown still waited for an
        # operation in flight as long as the local deadline said, which a frozen VM's clock
        # had kept ahead.
        slot, stop = object(), threading.Event()
        bridge = self._bridge(slot=slot)
        bridge._connection_slot_heartbeat_stop = stop
        state = mock.Mock()
        state.connect.return_value = mock.Mock(closed=False)
        bridge._lakebase = lambda: state
        waits = iter([False])
        stop.wait = lambda _seconds: next(waits, True)
        waited = []

        def acquire(blocking=True, timeout=-1):
            if blocking:
                waited.append(timeout)
            return False  # an operation is in flight

        bridge._operation_lock = mock.Mock()
        bridge._operation_lock.acquire.side_effect = acquire
        on_lost = functools.partial(bridge._poison_connection_slot_lease, slot, stop)
        with mock.patch.object(informix_module, "heartbeat_slot", return_value=False):
            bridge._heartbeat_connection_slot(slot, stop, on_lost, claimed_at=time.monotonic() - 30)
        self.assertEqual(waited, [0.0])


class BatchedCatalogReadTests(unittest.TestCase):
    """table_versions and get_tables read many tables per catalog query, and get_tables
    describes each one exactly as get_table does."""

    TABLES = {
        ("app", "keyed"): {
            "tabid": 101,
            "version": 7,
            "columns": [("id", 2 + 256, 1), ("note", 13, 2)],
            "pk": [1],
        },
        ("app", "indexed"): {
            "tabid": 102,
            "version": 9,
            "columns": [("code", 2 + 256, 1), ("name", 13, 2)],
            "unique": [("ux_code", [1])],
        },
        ("other", "keyed"): {"tabid": 103, "version": 1, "columns": [("x", 2, 1)]},
    }

    def bridge(self):
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.config = {"database": "demo"}
        bridge.transport = _CatalogTransport(self.TABLES)
        return bridge

    def test_listed_tables_carry_no_char_padding(self):
        # systables.owner is CHAR(32). Through a transport that keeps CHAR padding,
        # list_tables named its tables with the blanks, which the targeted lookups strip:
        # a table discovered by the listing was not the one a lookup described.
        class Padded(_CatalogTransport):
            def _matching(self, sql, parameters):
                if parameters:
                    return super()._matching(sql, parameters)
                return list(self.tables.items())

            def execute(self, sql, parameters=(), max_result_bytes=None):
                return [
                    {**row, "owner": row["owner"].ljust(32), "tabname": row["tabname"].ljust(18)}
                    if "owner" in row
                    else row
                    for row in super().execute(sql, parameters, max_result_bytes)
                ]

        bridge = self.bridge()
        bridge.transport = Padded(
            {key: self.TABLES[key] for key in [("app", "keyed"), ("app", "indexed")]}
        )
        bridge._connected = True
        bridge._connect_lock = threading.RLock()
        bridge._operation_lock = threading.RLock()

        listed = {(table["owner"], table["name"]): table for table in bridge.list_tables()}

        self.assertEqual(sorted(listed), [("app", "indexed"), ("app", "keyed")])
        # The key from the primary key and from the unique index, matched by the same names.
        self.assertEqual(listed[("app", "keyed")]["primary_keys"], ["id"])
        self.assertEqual(listed[("app", "indexed")]["primary_keys"], ["code"])

    def test_get_tables_describes_each_table_as_get_table_does(self):
        bridge = self.bridge()
        identities = ["demo.app.keyed", "demo.app.indexed"]

        batched = bridge.get_tables(identities + ["demo.app.gone"])

        self.assertEqual(sorted(batched), sorted(identities))
        for identity in identities:
            with self.subTest(identity=identity):
                self.assertEqual(batched[identity], self.bridge().get_table(identity))
        self.assertEqual(batched["demo.app.indexed"]["primary_keys"], ["code"])
        # Columns, keys, and the keyless table's unique indexes: three queries in all.
        self.assertEqual(len(bridge.transport.statements), 3)

    def test_one_table_the_connector_cannot_read_is_marked_not_the_batch_failed(self):
        # A shard's batch failed with it, and every table of the shard went to direct reads.
        bridge = self.bridge()
        parse = PurePythonInformixBridge._table_from_catalog_rows

        def catalog_rows(self, owner, name, *args):
            if name == "indexed":
                raise InformixError("unsupported Informix column type")
            return parse(self, owner, name, *args)

        with mock.patch.object(PurePythonInformixBridge, "_table_from_catalog_rows", catalog_rows):
            batched = bridge.get_tables(["demo.app.keyed", "demo.app.indexed"])

        self.assertNotIn("unreadable", batched["demo.app.keyed"])
        unreadable = batched["demo.app.indexed"]["unreadable"]
        self.assertEqual(unreadable, "unsupported Informix column type")
        capture = {"identity": "demo:app.indexed", "columns": [], "descriptors": []}
        with self.assertRaisesRegex(InformixError, "unsupported Informix column type"):
            bridge._assert_capture_layout(
                capture, "latin-1", {("app", "indexed"): batched["demo.app.indexed"]}
            )

    def test_get_tables_keeps_only_the_owners_asked_for(self):
        batched = self.bridge().get_tables(["demo.app.keyed"])

        self.assertEqual(
            [column["name"] for column in batched["demo.app.keyed"]["columns"]], ["id", "note"]
        )

    def test_table_versions_reads_each_tables_version_by_table_id(self):
        bridge = self.bridge()

        self.assertEqual(
            bridge.table_versions([101, 102, 999]),
            {101: ("app", "keyed", 7), 102: ("app", "indexed", 9)},
        )
        self.assertEqual(len(bridge.transport.statements), 1)

    def test_batched_reads_split_into_batches(self):
        bridge = self.bridge()
        with mock.patch.object(informix_module, "_CATALOG_BATCH", 1):
            bridge.table_versions([101, 102])
            versions_queries = len(bridge.transport.statements)
            bridge.transport.statements.clear()
            bridge.get_tables(["demo.app.keyed", "demo.app.indexed"])

        self.assertEqual(versions_queries, 2)
        # Two names, two queries each, and one unique-index query for the keyless table.
        self.assertEqual(len(bridge.transport.statements), 5)


class SnapshotDrainWorkerFloorTests(unittest.TestCase):
    """A drain-pool worker claims its slot one band below the CDC daemon's floor, so a busy
    CDC daemon cannot starve it, and every other reader drains through the pool.

    The slot floor is computed in the bridge's ``_acquire_connection_slot``, so these
    exercise a real bridge with ``acquire_slot`` stubbed to capture the floor before any
    lease is taken.
    """

    def setUp(self):
        self._shared_state = tempfile.TemporaryDirectory()
        self._lakebase = _OfflineLakebase().install(self)

    def tearDown(self):
        self._shared_state.cleanup()

    def _bridge(self, **options):
        return informix_module.PurePythonInformixBridge(
            {
                "hostname": "localhost",
                "database": "demo",
                "user": "informix",
                "password": "secret",
                "server": "demo_on",
                "lakebase.password": "test-state-password",
                "max.concurrent.connections": "8",
                **options,
            }
        )

    def _captured_floor(self, bridge):
        seen = {}

        class _StopProbe(Exception):
            pass

        def probe(*args, floor, **kwargs):
            seen["floor"] = floor
            raise _StopProbe

        with mock.patch.object(informix_module, "acquire_slot", side_effect=probe):
            with self.assertRaises(_StopProbe):
                bridge._acquire_connection_slot()
        return seen["floor"]

    def test_a_drain_worker_floors_one_band_below_the_cdc_daemon(self):
        worker = {informix_module._SNAPSHOT_DAEMON_SLOT_MARKER_OPTION: "true"}
        daemon = {informix_module._DAEMON_SLOT_MARKER_OPTION: "true"}
        for pool, worker_floor, daemon_floor in (("16", 1, 5), ("8", 1, 2)):
            with self.subTest(pool=pool):
                size = {"max.concurrent.connections": pool}
                self.assertEqual(self._captured_floor(self._bridge(**size, **worker)), worker_floor)
                self.assertEqual(self._captured_floor(self._bridge(**size, **daemon)), daemon_floor)
                self.assertEqual(self._captured_floor(self._bridge(**size)), 0)

    def test_only_a_pool_worker_drains_inline(self):
        connector = InformixLakeflowConnect(
            {
                "database": "demo",
                "snapshot.staging.location": self._shared_state.name,
                "lakebase.password": "test-state-password",
            }
        )
        worker = connector._snapshot_drain_reader_factory()()
        self.assertFalse(connector._is_snapshot_drain_worker())
        self.assertTrue(worker._is_snapshot_drain_worker())


class DaemonReservationFloorTests(unittest.TestCase):
    """A background daemon (sharded CDC, snapshot drain pool) claims its slot above the
    daemon reservation, so the low slots stay reachable by consumer bootstrap reads that
    would otherwise be starved by a daemon pinning every slot."""

    def setUp(self):
        self._shared_state = tempfile.TemporaryDirectory()
        self._lakebase = _OfflineLakebase().install(self)

    def tearDown(self):
        self._shared_state.cleanup()

    def _bridge(self, **options):
        return informix_module.PurePythonInformixBridge(
            {
                "hostname": "localhost",
                "database": "demo",
                "user": "informix",
                "password": "secret",
                "server": "demo_on",
                "lakebase.password": "test-state-password",
                "max.concurrent.connections": "6",
                **options,
            }
        )

    def _captured_floor(self, bridge):
        seen = {}

        class _StopProbe(Exception):
            pass

        def probe(*args, floor, **kwargs):
            seen["floor"] = floor
            raise _StopProbe

        with mock.patch.object(informix_module, "acquire_slot", side_effect=probe):
            with self.assertRaises(_StopProbe):
                bridge._acquire_connection_slot()
        return seen["floor"]

    def test_daemon_marker_reserves_a_third_by_default(self):
        # Pool 6, unset reservation -> floor(6 / 3) = 2 reserved for consumer reads.
        bridge = self._bridge()
        bridge.options[informix_module._DAEMON_SLOT_MARKER_OPTION] = "true"
        self.assertEqual(self._captured_floor(bridge), 2)

    def test_no_daemon_marker_keeps_zero_floor(self):
        # A consumer bootstrap read (no daemon marker) may claim any slot.
        self.assertEqual(self._captured_floor(self._bridge()), 0)

    def test_daemon_reservation_explicit_override(self):
        bridge = self._bridge(**{"daemon.connection.reservation": "1"})
        bridge.options[informix_module._DAEMON_SLOT_MARKER_OPTION] = "true"
        self.assertEqual(self._captured_floor(bridge), 1)

    def test_reservation_at_slot_count_rejected(self):
        # Eagerly validated in the connector constructor (0 <= reservation < slot_count).
        with self.assertRaises(ValueError):
            InformixLakeflowConnect(
                {
                    "database": "demo",
                    "snapshot.staging.location": self._shared_state.name,
                    "lakebase.password": "test-state-password",
                    "daemon.connection.reservation": "6",
                    "max.concurrent.connections": "6",
                }
            )

    def test_snapshot_daemon_floors_one_band_below_cdc_daemon(self):
        # Pool 6, daemon reservation 2, snapshot.reader.threads pinned to 1 -> the snapshot
        # drain floors at 2 - 1 = 1, one slot below the CDC daemon (which floors at 2). That
        # leaves slot [1, 2) reachable by the drain but NOT the CDC daemon, so a saturated
        # CDC daemon cannot starve the drain. Slot 0 stays for consumer bootstrap. (Pinned
        # to 1 because the default now scales to a third of the pool.)
        bridge = self._bridge(**{"snapshot.reader.threads": "1"})
        bridge.options[informix_module._SNAPSHOT_DAEMON_SLOT_MARKER_OPTION] = "true"
        self.assertEqual(self._captured_floor(bridge), 1)

    def test_snapshot_daemon_floor_preserves_a_consumer_slot_by_default(self):
        # The default reader-thread count is one below the daemon reservation (pool 6 ->
        # reservation 2 -> 1 worker), so the snapshot-drain floor is 2 - 1 = 1: the drains
        # never collapse the floor to 0, and slot 0 stays reachable by consumer reads even
        # while the drains hold their slots for the whole scan.
        bridge = self._bridge()
        bridge.options[informix_module._SNAPSHOT_DAEMON_SLOT_MARKER_OPTION] = "true"
        self.assertEqual(self._captured_floor(bridge), 1)

    def test_snapshot_daemon_floor_tracks_reader_threads(self):
        # More drain threads reserve a wider private band, pulling the floor further down.
        bridge = self._bridge(
            **{"daemon.connection.reservation": "3", "snapshot.reader.threads": "2"}
        )
        bridge.options[informix_module._SNAPSHOT_DAEMON_SLOT_MARKER_OPTION] = "true"
        self.assertEqual(self._captured_floor(bridge), 1)

    def test_snapshot_daemon_floor_collapses_to_zero_when_pool_cannot_spare_a_band(self):
        # When the drain threads meet or exceed the daemon reservation there is no private
        # band to carve; the floor collapses to 0, where the drain still reaches the
        # CDC-free low slots rather than being confined to the CDC-contended band.
        bridge = self._bridge(
            **{"daemon.connection.reservation": "1", "snapshot.reader.threads": "2"}
        )
        bridge.options[informix_module._SNAPSHOT_DAEMON_SLOT_MARKER_OPTION] = "true"
        self.assertEqual(self._captured_floor(bridge), 0)


class FairSlotQueueWiringTests(unittest.TestCase):
    """_acquire_connection_slot enqueues a fair-queue ticket, waits its turn, and
    always drops the ticket."""

    def setUp(self):
        self._lakebase = _OfflineLakebase().install(self)

    def _bridge(self, **options):
        return informix_module.PurePythonInformixBridge(
            {
                "hostname": "localhost",
                "database": "demo",
                "user": "informix",
                "password": "secret",
                "server": "demo_on",
                "lakebase.password": "test-state-password",
                "max.concurrent.connections": "1",
                **options,
            }
        )

    def _waiters(self, namespace):
        return sorted(ticket for (ns, ticket) in self._lakebase.database.waiters if ns == namespace)

    def _stop_heartbeat(self, bridge):
        stop = getattr(bridge, "_connection_slot_heartbeat_stop", None)
        if stop is not None:
            stop.set()

    def test_fair_queue_passes_a_ticket_to_acquire(self):
        bridge = self._bridge()
        captured = {}
        real = informix_module.acquire_slot

        def spy(*args, **kwargs):
            captured["ticket_id"] = kwargs.get("ticket_id")
            return real(*args, **kwargs)

        with mock.patch.object(informix_module, "acquire_slot", side_effect=spy):
            bridge._acquire_connection_slot()
        self.addCleanup(self._stop_heartbeat, bridge)
        self.assertIsNotNone(captured["ticket_id"])

    def test_a_slot_whose_heartbeat_cannot_start_is_given_back(self):
        # The heartbeat was recorded before it started. Its start failing (out of threads),
        # the release joined a thread never started, raised before it let the slot go, and
        # the bridge took itself for a holder: every later read connected outside the limit.
        bridge = self._bridge()
        start = threading.Thread.start

        def refuse_heartbeat(thread):
            if thread.name == "informix-lakebase-slot-heartbeat":
                raise RuntimeError("can't start new thread")
            return start(thread)

        with (
            mock.patch.object(threading.Thread, "start", refuse_heartbeat),
            self.assertRaisesRegex(RuntimeError, "can't start new thread"),
        ):
            bridge._acquire_connection_slot()

        self.assertIsNone(bridge._lakebase_slot)
        self.assertIsNone(bridge._connection_slot_heartbeat)
        self.assertTrue(all(row["owner"] is None for row in self._lakebase.database.slots.values()))
        bridge._release_connection_slot()

    def test_reaped_ticket_is_re_enqueued(self):
        # A ticket reaped during a stall can never win, so the sweep takes a fresh one and
        # drops that one when it wins.
        bridge = self._bridge()
        real_enqueue = informix_module.enqueue_waiter
        real_heartbeat = informix_module.heartbeat_waiter
        real_dequeue = informix_module.dequeue_waiter
        tickets = []

        def enqueue(*args, **kwargs):
            tickets.append(real_enqueue(*args, **kwargs))  # pylint: disable=missing-kwoa
            return tickets[-1]

        def heartbeat(connection, namespace, ticket_id, **kwargs):
            if len(tickets) == 1:
                # Another waiter's reaper dropped this ticket during a stall.
                self._lakebase.database.waiters.pop((namespace, ticket_id))
            return real_heartbeat(connection, namespace, ticket_id, **kwargs)

        with (
            mock.patch.object(informix_module, "heartbeat_waiter", side_effect=heartbeat),
            mock.patch.object(informix_module, "enqueue_waiter", side_effect=enqueue),
            mock.patch.object(
                informix_module, "dequeue_waiter", side_effect=real_dequeue
            ) as dequeue,
        ):
            bridge._acquire_connection_slot()
        self.addCleanup(self._stop_heartbeat, bridge)

        self.assertEqual(len(tickets), 2)
        self.assertIsNotNone(bridge._lakebase_slot)
        dequeue.assert_called_once()
        self.assertEqual(dequeue.call_args.args[2], tickets[1])

    def test_a_wait_whose_state_connection_dropped_gives_its_ticket_back(self):
        # The ticket was given back on the connection that had dropped, which failed: it
        # stayed live until it aged out, and the wait taken up again on a new connection
        # queued behind it, as did every waiter of its class, on a pool with slots free.
        bridge = self._bridge()

        def heartbeat(connection, namespace, ticket_id, **kwargs):
            connection.close()
            raise RuntimeError("SSL SYSCALL error: EOF detected")

        with (
            mock.patch.object(informix_module, "heartbeat_waiter", side_effect=heartbeat),
            self.assertRaisesRegex(RuntimeError, "EOF detected"),
        ):
            bridge._acquire_connection_slot()

        self.assertEqual(self._lakebase.database.waiters, {})

    def test_a_wait_whose_state_connection_dropped_is_claimed_again(self):
        # Its ticket was given back on a connection reopened as the bridge's own: the claim
        # then saw an open connection, took the drop for an error on a live one, and failed
        # the read instead of reopening and claiming again.
        bridge = self._bridge()
        bridge.transport = mock.Mock()
        lost = type("ConnectionLost", (Exception,), {})
        real_heartbeat = informix_module.heartbeat_waiter
        tickets = []

        def heartbeat(connection, namespace, ticket_id, **kwargs):
            tickets.append(ticket_id)
            if len(tickets) == 1:
                connection.close()
                raise lost("SSL SYSCALL error: EOF detected")
            return real_heartbeat(connection, namespace, ticket_id, **kwargs)

        with (
            mock.patch.object(informix_module, "heartbeat_waiter", side_effect=heartbeat),
            mock.patch.object(informix_module, "connection_lost_error_types", return_value=(lost,)),
        ):
            bridge._ensure_connected()
        self.addCleanup(self._stop_heartbeat, bridge)

        self.assertIsNotNone(bridge._lakebase_slot)
        self.assertEqual(len(set(tickets)), 2)
        self.assertEqual(self._lakebase.database.waiters, {})

    def test_a_reaped_state_connection_is_reopened_for_the_next_claim(self):
        # Lakebase reaps an idle connection, and psycopg says so only when a query fails.
        # A bridge idle between reads reopens it and claims again rather than failing the
        # read; an error on a connection that is still open is real and propagates.
        try:
            import psycopg2  # noqa: PLC0415
        except ImportError:
            self.skipTest("psycopg2 not installed in this environment")

        reaped = psycopg2.OperationalError("SSL SYSCALL error: EOF detected")
        for closed, retried in ((2, True), (0, False)):
            with self.subTest(closed=closed):
                bridge = self._bridge()
                bridge.transport = mock.Mock()
                bridge._lakebase_conn = mock.Mock(closed=closed)
                bridge._acquire_connection_slot = mock.Mock(side_effect=[reaped, None])

                if retried:
                    bridge._ensure_connected()
                    self.assertIsNone(bridge._lakebase_conn)
                else:
                    with self.assertRaises(psycopg2.OperationalError):
                        bridge._ensure_connected()

                self.assertEqual(bridge._acquire_connection_slot.call_count, 1 + retried)

    def test_a_claim_reopens_a_dropped_state_connection_within_its_wait(self):
        # Lakebase can drop the state connection more than once in a long wait for a
        # slot. Each further claim gets what is left of the wait, not the whole of it
        # again, and after a few reopenings the error stands.
        try:
            import psycopg2  # noqa: PLC0415
        except ImportError:
            self.skipTest("psycopg2 not installed in this environment")

        reaped = psycopg2.OperationalError("SSL SYSCALL error: EOF detected")
        bridge = self._bridge()
        bridge.transport = mock.Mock()
        bridge.options["connection.wait.timeout.seconds"] = "100"
        budgets = []

        def claim(budget):
            budgets.append(budget)
            bridge._lakebase_conn = mock.Mock(closed=2)
            if len(budgets) < 3:
                raise reaped

        bridge._lakebase_conn = mock.Mock(closed=2)
        bridge._acquire_connection_slot = claim
        bridge._ensure_connected()
        self.assertEqual(len(budgets), 3)
        self.assertTrue(all(budget is not None and budget <= 100 for budget in budgets[1:]))
        bridge = self._bridge()
        bridge.transport = mock.Mock()
        bridge._lakebase_conn = mock.Mock(closed=2)

        def always(budget):
            bridge._lakebase_conn = mock.Mock(closed=2)
            raise reaped

        bridge._acquire_connection_slot = mock.Mock(side_effect=always)
        with self.assertRaises(psycopg2.OperationalError):
            bridge._ensure_connected()
        self.assertEqual(
            bridge._acquire_connection_slot.call_count, informix_module._SLOT_CLAIM_RECONNECTS + 1
        )

    def test_a_state_connection_dropped_under_a_claim_is_closed_before_the_next(self):
        # Reopened for the next claim, the dropped handle was let go unclosed: it held its
        # descriptor until it was collected.
        bridge = self._bridge()
        bridge.transport = mock.Mock()
        handles = []

        def claim(budget):
            handle = mock.Mock(closed=2)
            handles.append(handle)
            bridge._lakebase_conn = handle
            if len(handles) < 3:
                raise ConnectionError("Lakebase reaped the connection")

        bridge._acquire_connection_slot = claim
        with mock.patch.object(
            informix_module, "connection_lost_error_types", return_value=(ConnectionError,)
        ):
            bridge._ensure_connected()
        self.assertEqual(len(handles), 3)
        for handle in handles[:2]:
            handle.close.assert_called_once_with()
        handles[2].close.assert_not_called()

    def test_a_daemon_claim_after_a_dropped_state_connection_keeps_its_turnover_window(self):
        # A daemon waits by turnover, its limit a window without any slot changing hands.
        # Reopened after a long wait, its claim got what was left of the limit in
        # wall-clock time, at least a second, and failed a pool that was turning over.
        try:
            import psycopg2  # noqa: PLC0415
        except ImportError:
            self.skipTest("psycopg2 not installed in this environment")

        reaped = psycopg2.OperationalError("SSL SYSCALL error: EOF detected")
        for marker in (
            informix_module._DAEMON_SLOT_MARKER_OPTION,
            informix_module._SNAPSHOT_DAEMON_SLOT_MARKER_OPTION,
        ):
            with self.subTest(marker=marker):
                bridge = self._bridge()
                bridge.transport = mock.Mock()
                bridge.options[marker] = "true"
                budgets = []

                def claim(budget, bridge=bridge, budgets=budgets):
                    budgets.append(budget)
                    bridge._lakebase_conn = mock.Mock(closed=2)
                    if len(budgets) < 2:
                        raise reaped

                bridge._lakebase_conn = mock.Mock(closed=2)
                bridge._acquire_connection_slot = claim
                bridge._ensure_connected()
                self.assertEqual(budgets, [None, None])

    def test_a_slot_is_released_over_a_reopened_state_connection(self):
        # The lease heartbeat has its own connection, so the bridge's sits idle through a
        # long read and can be reaped by the time the slot is released. The release
        # reopens it rather than leaving the slot held until its lease expires.
        try:
            import psycopg2  # noqa: PLC0415
        except ImportError:
            self.skipTest("psycopg2 not installed in this environment")

        # The advisory backlog-hint write can also leave the connection open but in a
        # failed transaction, which a release over it would fail on in the same way.
        failures = (
            (psycopg2.OperationalError("SSL SYSCALL error: EOF detected"), 2),
            (psycopg2.InternalError("current transaction is aborted"), 0),
        )
        for error, closed_after in failures:
            with self.subTest(error=type(error).__name__):
                bridge = self._bridge()
                bridge._lakebase_slot = slot = object()
                bridge._lakebase_conn = stale = mock.Mock(closed=0)
                released = []

                def release(connection, released_slot, stale=stale, error=error):
                    if connection is stale:
                        stale.closed = closed_after  # what psycopg reports after the failure
                        raise error
                    released.append(released_slot)

                with (
                    mock.patch.object(informix_module, "release_slot", side_effect=release),
                    _no_warnings_from_this_thread(self),
                ):
                    bridge._release_connection_slot()

                self.assertEqual(released, [slot])
                stale.close.assert_called_once_with()

    def test_reconnect_after_reset_keeps_the_held_slot(self):
        # reset_transport keeps the slot for an in-place retry. A reconnect that claimed
        # another would leave the first one's heartbeat renewing it until the process
        # exits, and every such retry would strand one more slot.
        bridge = self._bridge(**{"max.concurrent.connections": "2"})
        bridge.transport = mock.Mock()
        real = informix_module.acquire_slot
        with mock.patch.object(informix_module, "acquire_slot", side_effect=real) as acquire:
            bridge._ensure_connected()
            self.addCleanup(bridge._release_connection_slot)
            slot, heartbeat = bridge._lakebase_slot, bridge._connection_slot_heartbeat
            bridge.reset_transport()
            bridge._ensure_connected()

        self.assertEqual(acquire.call_count, 1)
        self.assertEqual(bridge.transport.connect.call_count, 2)
        self.assertIs(bridge._lakebase_slot, slot)
        self.assertIs(bridge._connection_slot_heartbeat, heartbeat)
        self.assertTrue(heartbeat.is_alive())

    def test_a_failed_reconnect_keeps_the_slot_it_held(self):
        # The reconnect of an in-place retry failed to connect, and released the slot
        # reset_transport had kept, so the next attempt queued for one again.
        bridge = self._bridge(**{"max.concurrent.connections": "2"})
        bridge.transport = mock.Mock()
        bridge._ensure_connected()
        self.addCleanup(bridge._release_connection_slot)
        slot = bridge._lakebase_slot
        bridge.reset_transport()
        bridge.transport.connect.side_effect = ConnectionResetError(104, "reset")

        with self.assertRaises(ConnectionResetError):
            bridge._ensure_connected()

        self.assertIs(bridge._lakebase_slot, slot)

    def test_a_bridge_seeds_its_slots_once_per_limit(self):
        bridge = self._bridge()
        with (
            mock.patch.object(
                informix_module, "seed_slots", wraps=informix_module.seed_slots
            ) as seed,
            mock.patch.object(
                informix_module,
                "publish_connection_limit",
                wraps=informix_module.publish_connection_limit,
            ) as publish,
        ):
            bridge._acquire_connection_slot()
            bridge._release_connection_slot()
            bridge._acquire_connection_slot()
            self.addCleanup(bridge._release_connection_slot)

        seed.assert_called_once()
        publish.assert_called_once()

    def test_a_project_made_again_is_seeded_again(self):
        # The project re-provisioned under another endpoint (recreated, its tables empty):
        # seeded once per limit, the new conn_slots had no rows, and every claim found none
        # free until its deadline.
        bridge = self._bridge()
        state = bridge._lakebase()
        with mock.patch.object(
            informix_module, "seed_slots", wraps=informix_module.seed_slots
        ) as seed:
            bridge._acquire_connection_slot()
            bridge._release_connection_slot()
            state._facts = {**(getattr(state, "_facts", None) or {}), "host": "recreated-host"}
            bridge._acquire_connection_slot()
            self.addCleanup(bridge._release_connection_slot)

        self.assertEqual(seed.call_count, 2)

    def test_a_failed_claim_keeps_the_seeded_limit(self):
        # Both writes commit before the claim, so a starved reader that gives up and
        # comes straight back must not pay them again.
        bridge = self._bridge(**{"connection.wait.timeout.seconds": "0"})
        with mock.patch.object(
            informix_module, "seed_slots", wraps=informix_module.seed_slots
        ) as seed:
            with (
                mock.patch.object(informix_module, "acquire_slot", return_value=None),
                self.assertRaises(informix_module.ConnectionCapacityUnavailable),
            ):
                bridge._acquire_connection_slot()
            bridge._acquire_connection_slot()
            self.addCleanup(bridge._release_connection_slot)

        seed.assert_called_once()

    def test_a_ticket_is_dropped_after_a_failed_statement_aborted_the_transaction(self):
        # A statement timeout during the sweep left the transaction aborted, so dropping the
        # ticket failed as well (swallowed) and it held younger waiters back until it aged
        # out. The transaction is rolled back first.
        bridge = self._bridge()
        namespace = bridge._lakebase_namespace()
        real_dequeue = informix_module.dequeue_waiter

        def aborting(connection, *args, **kwargs):
            connection.info = types.SimpleNamespace(transaction_status=3)

            def rollback():
                connection.info.transaction_status = 0

            connection.rollback = rollback
            raise RuntimeError("canceling statement due to statement timeout")

        def dequeue(connection, *args):
            if connection.info.transaction_status == 3:
                raise RuntimeError("current transaction is aborted")
            return real_dequeue(connection, *args)

        with (
            mock.patch.object(informix_module, "acquire_slot", side_effect=aborting),
            mock.patch.object(informix_module, "dequeue_waiter", side_effect=dequeue),
            self.assertRaisesRegex(RuntimeError, "statement timeout"),
        ):
            bridge._acquire_connection_slot()

        self.assertEqual(self._waiters(namespace), [])

    def test_successful_acquire_dequeues_its_ticket(self):
        bridge = self._bridge()
        bridge._acquire_connection_slot()
        self.addCleanup(self._stop_heartbeat, bridge)
        namespace = bridge._lakebase_namespace()
        self.assertIsNotNone(bridge._lakebase_slot)
        self.assertEqual(self._waiters(namespace), [])  # ticket dropped on success

    def test_acquire_waits_behind_an_older_ticket(self):
        from databricks.labs.community_connector.sources.informix import lakebase_state

        bridge = self._bridge()
        namespace = bridge._lakebase_namespace()
        connection = bridge._lakebase_connection()
        lakebase_state.seed_slots(connection, namespace, 1)
        # Another reader is already queued for the only slot; even though slot 0 is
        # free, this acquire must yield to the older ticket rather than jump ahead.
        older = lakebase_state.enqueue_waiter(connection, namespace, "other", floor=0, ceiling=1)

        with self.assertRaises(informix_module.ConnectionCapacityUnavailable):
            bridge._acquire_connection_slot(budget_seconds=0.01)

        # It cleaned up only its own ticket; the older waiter's is untouched.
        self.assertEqual(self._waiters(namespace), [older])
        self.assertIsNone(getattr(bridge, "_lakebase_slot", None))

    def _captured_acquire_kwargs(self, bridge):
        captured = {}
        real = informix_module.acquire_slot

        def spy(*args, **kwargs):
            captured.update(kwargs)
            return real(*args, **kwargs)

        with mock.patch.object(informix_module, "acquire_slot", side_effect=spy):
            bridge._acquire_connection_slot()
        self.addCleanup(self._stop_heartbeat, bridge)
        return captured

    def test_acquire_rotates_by_requester_class(self):
        captured = self._captured_acquire_kwargs(self._bridge())
        self.assertEqual(captured.get("waiter_class"), informix_module._SLOT_CLASS_CONSUMER)
        self.assertEqual(captured.get("num_classes"), informix_module._SLOT_CLASS_COUNT)

    def test_waiter_class_reflects_the_slot_markers(self):
        self.assertEqual(
            self._bridge()._connection_waiter_class(), informix_module._SLOT_CLASS_CONSUMER
        )
        self.assertEqual(
            self._bridge(
                **{informix_module._DAEMON_SLOT_MARKER_OPTION: "true"}
            )._connection_waiter_class(),
            informix_module._SLOT_CLASS_CDC_DAEMON,
        )
        self.assertEqual(
            self._bridge(
                **{informix_module._SNAPSHOT_DAEMON_SLOT_MARKER_OPTION: "true"}
            )._connection_waiter_class(),
            informix_module._SLOT_CLASS_SNAPSHOT_DAEMON,
        )


class CdcDaemonSlotLivenessTests(unittest.TestCase):
    """The CDC shard daemon uses the same turnover watchdog as the snapshot drain, so it
    holds its queue ticket while the pool is turning over (letting the round-robin rotation
    reach it) and only gives up -- degrading its consumers to direct reads -- when the pool
    is wedged. A consumer read (no daemon marker) keeps the plain deadline."""

    def setUp(self):
        self._lakebase = _OfflineLakebase().install(self)

    def _bridge(self, *, daemon=True, **options):
        bridge = informix_module.PurePythonInformixBridge(
            {
                "hostname": "localhost",
                "database": "demo",
                "user": "informix",
                "password": "secret",
                "server": "demo_on",
                "lakebase.password": "test-state-password",
                "max.concurrent.connections": "6",
                **options,
            }
        )
        if daemon:
            bridge.options[informix_module._DAEMON_SLOT_MARKER_OPTION] = "true"
        return bridge

    def _stop_heartbeat(self, bridge):
        stop = getattr(bridge, "_connection_slot_heartbeat_stop", None)
        if stop is not None:
            stop.set()

    def test_turnover_resets_the_deadline_and_acquires(self):
        # Pool keeps claiming slots (token climbs) for three sweeps while every slot is
        # busy, then one frees and the daemon wins. The wait must not give up meanwhile.
        bridge = self._bridge()
        real_acquire = informix_module.acquire_slot
        calls = {"n": 0}

        def acquire(*args, **kwargs):
            calls["n"] += 1
            if calls["n"] <= 3:
                return None
            return real_acquire(*args, **kwargs)

        token = {"v": 0}

        def climbing_token(*_args, **_kwargs):
            token["v"] += 1
            return token["v"]

        with (
            mock.patch.object(informix_module, "acquire_slot", side_effect=acquire),
            mock.patch.object(informix_module, "pool_progress_token", side_effect=climbing_token),
            mock.patch.object(informix_module.random, "uniform", return_value=0),
        ):
            bridge._acquire_connection_slot()
        self.addCleanup(self._stop_heartbeat, bridge)

        self.assertIsNotNone(bridge._lakebase_slot)

    def test_wedged_pool_raises_the_specific_capacity_error(self):
        bridge = self._bridge()

        with (
            mock.patch.object(informix_module, "acquire_slot", return_value=None),
            mock.patch.object(informix_module, "pool_progress_token", return_value=7),
            mock.patch.object(informix_module.random, "uniform", return_value=0),
        ):
            with self.assertRaises(informix_module.ConnectionCapacityUnavailable) as caught:
                bridge._acquire_connection_slot(budget_seconds=0.0)

        self.assertIn("wedged", str(caught.exception))


class ConnectionStartupJitterTests(unittest.TestCase):
    """A reader sleeps a one-shot jittered delay before its first connection so a pipeline
    starting dozens of flows does not open all their CDC sessions at once."""

    def _bridge(self, **options):
        return informix_module.PurePythonInformixBridge(
            {
                "hostname": "localhost",
                "database": "demo",
                "user": "informix",
                "password": "secret",
                "server": "demo_on",
                "lakebase.password": "test-state-password",
                **options,
            }
        )

    def test_jitter_sleeps_once_before_first_connect(self):
        bridge = self._bridge(**{"connection.startup.jitter.seconds": "5"})
        with (
            mock.patch.object(informix_module.random, "uniform", return_value=1.23) as unif,
            mock.patch.object(informix_module.time, "sleep") as slept,
        ):
            bridge._apply_startup_jitter()
            bridge._apply_startup_jitter()  # one-shot: the second call does nothing

        unif.assert_called_once_with(0, 5.0)
        slept.assert_called_once_with(1.23)
        self.assertTrue(bridge._startup_jitter_applied)

    def test_disabled_by_default(self):
        bridge = self._bridge()
        with mock.patch.object(informix_module.time, "sleep") as slept:
            bridge._apply_startup_jitter()
        slept.assert_not_called()
        self.assertTrue(bridge._startup_jitter_applied)  # flag still set, so no re-check

    def test_zero_does_not_sleep(self):
        bridge = self._bridge(**{"connection.startup.jitter.seconds": "0"})
        with mock.patch.object(informix_module.time, "sleep") as slept:
            bridge._apply_startup_jitter()
        slept.assert_not_called()

    def test_ensure_connected_applies_jitter_before_acquiring_a_slot(self):
        # The jitter runs inside _ensure_connected before slot acquisition, so a jittering
        # reader holds no slot while it waits. Assert ordering via a recording sequence.
        bridge = self._bridge(**{"connection.startup.jitter.seconds": "3"})
        bridge._connected = False
        order = []
        with (
            mock.patch.object(informix_module.random, "uniform", return_value=0.5),
            mock.patch.object(
                informix_module.time, "sleep", side_effect=lambda *_: order.append("jitter")
            ),
            mock.patch.object(
                bridge, "_acquire_connection_slot", side_effect=lambda *a, **k: order.append("slot")
            ),
            mock.patch.object(
                bridge, "_connect_transport", side_effect=lambda *a, **k: order.append("connect")
            ),
        ):
            bridge._ensure_connected()

        self.assertEqual(order, ["jitter", "slot", "connect"])


class SnapshotDrainSlotLivenessTests(unittest.TestCase):
    """The snapshot-drain worker's slot wait is a liveness watchdog: it resets while the
    pool is turning over (busy doing work) and only gives up when the pool is wedged.
    Every other caller keeps the plain ``connection.wait.timeout.seconds`` deadline."""

    def setUp(self):
        self._lakebase = _OfflineLakebase().install(self)

    def _bridge(self, *, drain=True, **options):
        bridge = informix_module.PurePythonInformixBridge(
            {
                "hostname": "localhost",
                "database": "demo",
                "user": "informix",
                "password": "secret",
                "server": "demo_on",
                "lakebase.password": "test-state-password",
                "max.concurrent.connections": "6",
                **options,
            }
        )
        if drain:
            bridge.options[informix_module._SNAPSHOT_DAEMON_SLOT_MARKER_OPTION] = "true"
        return bridge

    def _stop_heartbeat(self, bridge):
        stop = getattr(bridge, "_connection_slot_heartbeat_stop", None)
        if stop is not None:
            stop.set()

    def test_turnover_resets_the_deadline_and_pings_then_acquires(self):
        # Pool keeps claiming slots (token climbs) for three sweeps while our slot is
        # busy, then a slot frees and we win. The wait must not give up, and each turnover
        # must ping the consumer's liveness callback.
        bridge = self._bridge()
        pinged = mock.Mock()
        bridge._slot_wait_liveness = pinged
        real_acquire = informix_module.acquire_slot
        calls = {"n": 0}

        def acquire(*args, **kwargs):
            calls["n"] += 1
            if calls["n"] <= 3:
                return None  # slot still busy
            return real_acquire(*args, **kwargs)  # now free -- really claim it

        token = {"v": 0}

        def climbing_token(*_args, **_kwargs):
            token["v"] += 1
            return token["v"]

        with (
            mock.patch.object(informix_module, "acquire_slot", side_effect=acquire),
            mock.patch.object(informix_module, "pool_progress_token", side_effect=climbing_token),
            mock.patch.object(informix_module.random, "uniform", return_value=0),
        ):
            bridge._acquire_connection_slot()
        self.addCleanup(self._stop_heartbeat, bridge)

        self.assertIsNotNone(bridge._lakebase_slot)  # eventually won a slot
        self.assertEqual(pinged.call_count, 3)  # one ping per turnover before the win

    def test_wedged_pool_raises_the_specific_capacity_error(self):
        # Token frozen (no slot ever claimed) -> the pool is wedged, not merely busy, so
        # the worker gives up with the precise message instead of waiting forever.
        bridge = self._bridge()
        pinged = mock.Mock()
        bridge._slot_wait_liveness = pinged

        with (
            mock.patch.object(informix_module, "acquire_slot", return_value=None),
            mock.patch.object(informix_module, "pool_progress_token", return_value=7),
            mock.patch.object(informix_module.random, "uniform", return_value=0),
        ):
            with self.assertRaises(informix_module.ConnectionCapacityUnavailable) as caught:
                bridge._acquire_connection_slot(budget_seconds=0.0)

        self.assertIn("wedged", str(caught.exception))
        pinged.assert_not_called()  # no turnover -> no liveness ping

    def test_non_drain_reader_never_polls_the_token(self):
        # A consumer read (no drain marker) keeps the plain hard deadline: it must fail its
        # microbatch and retry rather than wait out a backfill.
        bridge = self._bridge(drain=False)

        with (
            mock.patch.object(informix_module, "acquire_slot", return_value=None),
            mock.patch.object(informix_module, "pool_progress_token") as token,
            mock.patch.object(informix_module.random, "uniform", return_value=0),
        ):
            with self.assertRaises(informix_module.ConnectionCapacityUnavailable) as caught:
                bridge._acquire_connection_slot(budget_seconds=0.0)

        token.assert_not_called()
        self.assertNotIn("wedged", str(caught.exception))
