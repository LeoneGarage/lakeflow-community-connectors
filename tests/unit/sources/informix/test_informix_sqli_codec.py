"""Tests of sqli_codec.py: SQLI wire values: result decoding, fetch-buffer encoding and SQL text."""

from __future__ import annotations

import time
import types
from unittest import mock

from informix_test_support import (
    FakeBridge,
    FakeCdcTransport,
    LakeflowContractCase,
    PurePythonInformixBridge,
    SqliProtocolError,
    SqliSessionRejected,
    Table,
    _KeylessIndexBridge,
    _stream_offset,
    _table,
    informix_module,
    informix_modules,
)


class SqliCodecContractTests(LakeflowContractCase):
    """The contract suite's tests of sqli_codec: run against the in-memory bridge."""

    def test_a_drop_reading_the_lsn_at_a_snapshots_end_is_retried(self):
        # The bridge's own session sat idle while the snapshot was read on another, and a
        # reset of it lost the whole staged snapshot: the end's LSN read is retried as the
        # snapshot's own reads are.
        for cdc in (True, False):
            with self.subTest(cdc=cdc):
                bridge = FakeBridge()
                bridge.tables = [_table(cdc=cdc)]
                # A snapshot-only table's read, too.
                name = "consistent_snapshot"
                original, current, armed = getattr(bridge, name), bridge.current_lsn, []

                def reading(*args, _original=original, _armed=armed, **kwargs):
                    _armed.append(True)
                    return _original(*args, **kwargs)

                def lsn(_current=current, _armed=armed):
                    if _armed == [True]:
                        _armed.append(False)
                        raise informix_module.SqliTransportError("truncated SQLI stream")
                    return _current()

                setattr(bridge, name, reading)
                bridge.current_lsn = lsn
                connector = self.connector(bridge, registration_scope=f"end-{cdc}")
                with mock.patch.object(informix_module.time, "sleep"):
                    rows, _ = connector.read_table("app.orders", {}, {})
                self.assertEqual(len(list(rows)), 2)
                self.assertEqual(armed, [True, False])

    def test_an_index_scan_asks_for_no_more_null_rows_than_it_can_take(self):
        # Whether the leading column has too many NULLs is asked of the index, without
        # their rows; the other columns' NULLs are read only as far as the limit leaves room.
        raw = _table(primary_keys=())
        raw["columns"][0]["nullable"] = True
        table = Table.parse(raw, "demo")
        for lead, others, expected in (
            # Too many in the leading column: nothing is read.
            (9, 0, [(["id"], 1, 8)]),
            # Within the limit there, over it with the other column's: its read stops there.
            (5, 9, [(["id"], 1, 8), (["id"], 9, 0), (["value"], 4, 0)]),
            # The leading column fills the limit by itself: one row of the other is asked for.
            (8, 9, [(["id"], 1, 8), (["id"], 9, 0), (["value"], 1, 0)]),
        ):
            with self.subTest(lead=lead, others=others):
                bridge = _KeylessIndexBridge()
                bridge.table_indexes = lambda identity: [(["id", "value"], [False, False], 9, 9)]
                calls: list = []

                def key_rows(
                    identity, columns, keys, values, isolation, limit=None, present=(), skip=0
                ):
                    calls.append((list(keys), limit, skip))
                    count = lead if list(keys) == ["id"] else others
                    return [{"id": None, "value": None}] * max(0, min(count - skip, limit))

                bridge.key_rows = key_rows
                with (
                    mock.patch.object(informix_module, "_INDEX_SCAN_KEY_ROWS", 8),
                    self.assertLogs(informix_modules.LOGGER, "WARNING"),
                ):
                    boundary, staged, *_rest = self._index_scan(bridge, 50, table=table)
                self.assertEqual((boundary, staged, calls), (None, [], expected))

    def test_an_index_scan_finds_the_nulls_of_its_leading_column_by_the_index(self):
        # IS NULL on an index's leading column is an index read; on another column, or on
        # several with OR, Informix scans the table. So the leading column's NULLs are read
        # apart, and the others' in one pass that leaves those out.
        raw = _table(primary_keys=())
        raw["columns"] = [
            {"name": "a", "type_name": "INTEGER"},
            {"name": "b", "type_name": "INTEGER", "nullable": False},
            {"name": "c", "type_name": "VARCHAR", "length": 20},
            {"name": "d", "type_name": "INTEGER"},
        ]
        table = Table.parse(raw, "demo")
        for index, reads, present in (
            (
                ["a", "b", "c", "d"],
                [(["a"], []), (["c", "d"], ["a"])],
                "a IS NOT NULL AND c IS NOT NULL AND d IS NOT NULL",
            ),
            (["b", "c"], [(["c"], [])], "c IS NOT NULL"),
            (["b", "a"], [(["a"], [])], "a IS NOT NULL"),
            (["a"], [(["a"], [])], "a IS NOT NULL"),
            (["b"], [], None),
        ):
            with self.subTest(index=index):
                bridge = _KeylessIndexBridge()
                bridge.table_indexes = lambda identity, index=index: [
                    (index, [False] * len(index), 9, 9)
                ]
                calls: list = []

                def key_rows(
                    identity, columns, keys, values, isolation, limit=None, present=(), skip=0
                ):
                    self.assertIsNone(values)
                    if not skip:  # past the question of whether there are too many
                        calls.append((list(keys), list(present)))
                    return []

                def snapshot_chunk(*args, snapshot_filter=None, **kwargs):
                    calls.append(snapshot_filter)
                    return bridge.now, []

                bridge.key_rows, bridge.snapshot_chunk = key_rows, snapshot_chunk
                with mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0):
                    self._index_scan(bridge, 50, table=table)
                self.assertEqual(calls, [*reads, present])

    def test_a_read_that_closed_the_client_is_not_followed_by_cleanup_calls(self):
        # A LODATA read that times out closes the SQLI connection, and the CDC session ends
        # with it. The cleanup calls after it could fail only for want of a connection,
        # burying the timeout under notes; none is made.
        class ClosingTransport(FakeCdcTransport):
            def __init__(self):
                super().__init__([])
                self.state = types.SimpleNamespace(name="DATABASE_OPEN")
                self.sql = []

            def execute(self, sql, parameters=()):
                if self.state.name != "DATABASE_OPEN":
                    raise informix_module.SqliProtocolError("SQLI database session is not open")
                self.sql.append(sql)
                return super().execute(sql, parameters)

            def read_lodata(self, descriptor, requested):
                self.state = types.SimpleNamespace(name="POISONED")
                raise TimeoutError("The read operation timed out")

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = ClosingTransport()
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }

        with self.assertRaises(TimeoutError) as caught:
            bridge.read_changes([capture, dict(capture, identity="demo:app.items")], 90, 1, 2)

        self.assertFalse(getattr(caught.exception, "__notes__", []))
        self.assertFalse(
            any("cdc_endcapture" in sql or "cdc_closesess" in sql for sql in bridge.transport.sql)
        )

    def test_the_partitioned_reader_lookup_fails_at_once_only_on_configuration(self):
        # A certificate that fails verification, a login refused, a type the client can't
        # decode fail the same way again, so they fail at once.
        import errno
        import ssl

        from databricks.labs.community_connector.sources.informix.sqli import (
            SqliDescriptorNotImplemented,
            SqliInvalidCaFile,
            SqliUnsupportedAuthentication,
            _sql_error,
        )

        for error in (
            ssl.SSLCertVerificationError(1, "certificate verify failed"),
            SqliUnsupportedAuthentication("Informix login failed"),
            SqliDescriptorNotImplemented("type 99"),
            # An ssl.ca.file path that names no file (a dropped mount's is a transport loss),
            # or one whose contents don't load.
            FileNotFoundError(2, "No such file or directory"),
            SqliInvalidCaFile("ssl.ca.file does not load"),
            # A database or privilege missing, which a new session reads the same way.
            _sql_error((-272, 0, 0, "No SELECT permission")),
        ):
            with self.subTest(error=type(error).__name__):
                connector = self._partitioned_connector()
                lookup = mock.Mock(side_effect=error)
                connector._registration_table = lookup
                with (
                    mock.patch.object(informix_module.time, "sleep"),
                    self.assertRaises(type(error)),
                ):
                    connector.is_partitioned("app.orders")
                self.assertEqual(lookup.call_count, 1)
        # A file the lookup can't read is retried as a drop is: ssl.ca.file on a Volume
        # whose FUSE mount dropped (ENOTCONN) failed a serverless update at once.
        for error in (
            OSError(errno.ENOTCONN, "Transport endpoint is not connected"),
            PermissionError(1, "Operation not permitted"),
        ):
            with self.subTest(error=str(error)):
                connector = self._partitioned_connector()
                real = connector._registration_table
                calls = []

                def flaky(name, options, error=error, calls=calls, real=real):
                    calls.append(name)
                    if len(calls) < 3:
                        raise error
                    return real(name, options)

                connector._registration_table = flaky
                with mock.patch.object(informix_module.time, "sleep"):
                    self.assertTrue(connector.is_partitioned("app.orders"))
                self.assertEqual(len(calls), 3)

    def test_initial_lsn_validation_survives_a_teardown_timeout_that_closes_the_client(self):
        # The SQLI client closes its connection when a call times out (POISONED), so the
        # cdc_closesess after a timed-out cdc_endcapture failed with "session is not open",
        # not a timeout, and the teardown timeout became fatal. Nothing is called on a
        # closed client; the validation stands.
        class ClosingTransport:
            def __init__(self):
                self.state = types.SimpleNamespace(name="DATABASE_OPEN")
                self.sql = []

            def execute(self, sql, parameters=()):
                if self.state.name != "DATABASE_OPEN":
                    raise informix_module.SqliProtocolError("SQLI database session is not open")
                self.sql.append(sql)
                if "sysenv" in sql:
                    return [{"env_value": "demo_server"}]
                if "cdc_opensess" in sql:
                    return [{"session_id": 7}]
                if "cdc_endcapture" in sql:
                    self.state = types.SimpleNamespace(name="POISONED")
                    raise TimeoutError("The read operation timed out")
                return [{"status": 0}]

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.transport = ClosingTransport()
        bridge.options = {}
        reset_calls = []
        bridge.reset_transport = lambda: reset_calls.append(True)

        bridge.validate_initial_lsn({"identity": "demo:app.orders", "columns": ["id"]}, 80)

        self.assertEqual(reset_calls, [True])
        self.assertFalse(any("cdc_closesess" in sql for sql in bridge.transport.sql))

    def test_metadata_queries_use_decoded_result_byte_bound(self):
        class MetadataTransport:
            def __init__(self):
                self.maximum = None

            def execute(self, sql, parameters=(), max_result_bytes=None):
                self.maximum = max_result_bytes
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"metadata.max.bytes": "4321"}
        bridge.transport = MetadataTransport()

        self.assertEqual(bridge.list_tables(), [])
        self.assertEqual(bridge.transport.maximum, 4321)

    def test_available_now_server_session_rejection_is_fatal(self):
        bridge = FakeBridge()
        bridge.get_table = mock.Mock(side_effect=SqliSessionRejected("session rejected"))
        connector = self.connector(bridge)
        connector.prepare_for_trigger_available_now()
        checkpoint = _stream_offset()

        with self.assertRaisesRegex(SqliSessionRejected, "rejected"):
            connector.read_table("app.orders", checkpoint, {})

    def test_stream_raises_after_connection_drop_retries_exhausted(self):
        # A persistent drop must still fail rather than loop forever. After the
        # bounded attempts are exhausted the SqliProtocolError propagates.
        bridge = FakeBridge()
        bridge.reset_transport = lambda: None

        def always_drops(*args, **kwargs):
            raise SqliProtocolError("SQ_LODATA server/ISAM error -1")

        bridge.read_changes = always_drops
        connector = self.connector(bridge)

        with mock.patch.object(time, "sleep"):
            with self.assertRaisesRegex(SqliProtocolError, "SQ_LODATA"):
                connector.read_table("app.orders", _stream_offset(), {})
