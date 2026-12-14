"""Tests of cdc_protocol.py: the Informix change-stream framing and primitive codecs."""

from __future__ import annotations

import base64
import threading
from unittest import mock

from informix_test_support import (
    FakeBridge,
    FakeCdcTransport,
    InformixError,
    LakeflowContractCase,
    PurePythonInformixBridge,
    RecordParser,
    _committed_transactions,
    informix_module,
    informix_modules,
)


class CdcProtocolContractTests(LakeflowContractCase):
    """The contract suite's tests of cdc_protocol: run against the in-memory bridge."""

    def test_a_poll_starts_with_a_small_read_and_sizes_the_next_by_how_the_last_went(self):
        # Informix returns a CDC read only when the bytes asked for have arrived, the
        # session's record cap is reached or the session has been idle for its timeout. A
        # full-size read under a steady trickle waited 25-33 s on the demo server and timed
        # the socket out. So a poll starts at 128 bytes, the smallest read Informix accepts,
        # doubles the read while reads come back full at once, up to cdc.read.bytes, and
        # goes back to the start after a read that waited: the backlog is read by then, and
        # a larger read would wait for the table's own pace again. The read that found the
        # backlog's end is still the size the backlog earned, so each read's socket timeout
        # is what its size can take: cdc.timeout for each record it may need.
        clock = [1000.0]
        # (bytes returned, seconds the read took)
        plan = [(128, 0.01), (256, 0.01), (300, 0.01), (100, 3.0), (10, 3.0), (5, 3.0)]

        class SizedTransport(FakeCdcTransport):
            def __init__(self):
                super().__init__([])
                self.requested = []
                self.socket_timeout = 30.0
                self.timeouts = []
                self.ending = []

            def set_socket_timeout(self, timeout):
                self.socket_timeout = timeout

            def execute(self, sql, parameters=()):
                if "cdc_endcapture" in sql or "cdc_closesess" in sql:
                    self.ending.append(self.socket_timeout)
                return super().execute(sql, parameters)

            def read_lodata(self, descriptor, requested):
                self.requested.append(requested)
                self.timeouts.append(self.socket_timeout)
                if not plan:
                    return b"T"
                size, seconds = plan.pop(0)
                clock[0] += seconds
                return b"x" * size

        class TimeoutOnlyParser(RecordParser):
            def feed(self, chunk):
                if chunk == b"T":
                    yield {"op": "TIMEOUT", "lsn": 100}

        transport = SizedTransport()
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"cdc.read.bytes": "300"}
        bridge.transport = transport
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }
        with (
            mock.patch.object(informix_module, "CdcFrameParser", TimeoutOnlyParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
            mock.patch.object(informix_module.time, "monotonic", side_effect=lambda: clock[0]),
        ):
            records = bridge.read_changes([capture], 90, 5, 256)

        self.assertEqual([record["op"] for record in records], ["TIMEOUT"])
        self.assertEqual(transport.requested, [128, 256, 300, 300, 128, 128, 128])
        # 5 s for each record of at least 16 bytes the read may need, and 5 s over; the
        # timeout from before the poll is back afterwards.
        self.assertEqual(transport.timeouts, [50.0, 90.0, 100.0, 100.0, 50.0, 50.0, 50.0])
        # The calls that end the session answer at once or have stalled: they run under
        # the session's own timeout, not the last read's.
        self.assertEqual(transport.ending, [30.0, 30.0])
        self.assertEqual(transport.socket_timeout, 30.0)

    def test_a_poll_with_a_budget_stops_past_the_commit_or_the_time_its_caller_names(self):
        # A table that changes about once a second never lets a CDC session go idle, so a
        # poll with a large budget ran until the budget was read: an index-ordered snapshot's
        # follower waited in it until the snapshot was taken for stalled.
        clock = [1000.0]

        def transaction(tx, lsn):
            return [
                {"op": "BEGIN", "tx_id": tx, "lsn": lsn},
                {"op": "INSERT", "tx_id": tx, "lsn": lsn + 1, "label": 1, "row": {"id": tx}},
                {"op": "COMMIT", "tx_id": tx, "lsn": lsn + 2},
            ]

        class TrickleTransport(FakeCdcTransport):
            overlapping = False

            def __init__(self):
                super().__init__([])
                self.next = 0

            def read_lodata(self, descriptor, requested):
                # One transaction a second, without end.
                self.next += 1
                clock[0] += 1.0
                if not self.overlapping:
                    return transaction(self.next, 100 * self.next)
                # Writers that overlap: each read ends with the next transaction begun, so
                # one is open at every moment.
                begin, insert, _commit = transaction(self.next, 100 * self.next)
                following = transaction(self.next + 1, 100 * (self.next + 1))[0]
                if self.next == 1:
                    return [begin, insert, following]
                commit = transaction(self.next - 1, 100 * (self.next - 1))[2]
                return [commit, insert, following]

        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }

        def poll(overlapping=False, **limits):
            bridge = object.__new__(PurePythonInformixBridge)
            bridge.options = {}
            bridge.transport = TrickleTransport()
            bridge.transport.overlapping = overlapping
            with (
                mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
                mock.patch.object(
                    informix_module,
                    "decode_frame",
                    side_effect=lambda frame, labels, **_: dict(frame),
                ),
                mock.patch.object(informix_module.time, "monotonic", side_effect=lambda: clock[0]),
            ):
                records = bridge.read_changes([capture], 90, 5, 256, budget=20_000, **limits)
            return [record["lsn"] for record in records if record["op"] == "COMMIT"]

        # Past the first commit above the position named, whole transactions only.
        self.assertEqual(poll(until=350), [102, 202, 302, 402])
        self.assertEqual(poll(until=402), [102, 202, 302, 402, 502])
        # After the seconds named.
        self.assertEqual(len(poll(seconds=10)), 11)
        # Whichever comes first.
        self.assertEqual(len(poll(until=10**9, seconds=3)), 4)
        self.assertEqual(len(poll(until=150, seconds=30)), 2)
        # Neither named: the budget alone, 20,000 records at three a transaction.
        self.assertEqual(len(poll()), 6667)
        # A transaction open at every moment does not hold either stop up, as it does the
        # budget: the caller resumes from the oldest open transaction.
        self.assertEqual(poll(overlapping=True, until=350), [102, 202, 302, 402])
        self.assertEqual(len(poll(overlapping=True, seconds=10)), 10)

    def test_a_read_size_below_the_starting_size_is_used_as_it_is(self):
        class SizedTransport(FakeCdcTransport):
            def __init__(self):
                super().__init__([])
                self.requested = []

            def read_lodata(self, descriptor, requested):
                self.requested.append(requested)
                return b"x" * requested if len(self.requested) < 3 else b""

        transport = SizedTransport()
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"cdc.read.bytes": "40"}
        bridge.transport = transport
        capture = {"identity": "demo:app.orders", "columns": ["id"], "descriptors": []}

        class NoFrames(RecordParser):
            def feed(self, chunk):
                return iter(())

        with mock.patch.object(informix_module, "CdcFrameParser", NoFrames):
            bridge.read_changes([capture], 90, 5, 256)

        self.assertEqual(transport.requested, [40, 40, 40])

    def test_native_record_target_reads_an_open_transaction_through_commit(self):
        transport = FakeCdcTransport(
            [
                [
                    {"op": "BEGIN", "tx_id": 1, "lsn": 100},
                    {"op": "INSERT", "tx_id": 1, "lsn": 101},
                ],
                [
                    {"op": "INSERT", "tx_id": 1, "lsn": 102},
                    {"op": "COMMIT", "tx_id": 1, "lsn": 103},
                ],
            ]
        )
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = transport
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }

        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
        ):
            records = bridge.read_changes([capture], 90, 1, 2)

        self.assertEqual(
            [record["op"] for record in records], ["BEGIN", "INSERT", "INSERT", "COMMIT"]
        )
        self.assertEqual(transport.reads, 2)

    def test_native_record_target_does_not_count_metadata(self):
        transport = FakeCdcTransport(
            [
                [
                    {"op": "METADATA", "label": 1, "metadata": [{"name": "id"}]},
                    {"op": "BEGIN", "tx_id": 1, "lsn": 100},
                    {"op": "INSERT", "tx_id": 1, "lsn": 101},
                    {"op": "COMMIT", "tx_id": 1, "lsn": 102},
                ]
            ]
        )
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = transport
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }

        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
            mock.patch.object(informix_module, "metadata_column_names", return_value=["id"]),
            mock.patch.object(bridge, "_describe_tables", return_value={}),
            mock.patch.object(bridge, "_assert_capture_layout"),
        ):
            records = bridge.read_changes([capture], 90, 1, 1)

        self.assertEqual(
            [record["op"] for record in records], ["METADATA", "BEGIN", "INSERT", "COMMIT"]
        )

    def test_native_poll_rejects_second_metadata_layout(self):
        transport = FakeCdcTransport(
            [
                [
                    {"op": "METADATA", "label": 1, "metadata": b"id integer"},
                    {"op": "METADATA", "label": 1, "metadata": b"id bigint"},
                ]
            ]
        )
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = transport
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER", "encoding": "utf-8"}],
        }

        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
            mock.patch.object(informix_module, "metadata_column_names", return_value=["id"]),
            mock.patch.object(bridge, "_describe_tables", return_value={}),
            mock.patch.object(bridge, "_assert_capture_layout"),
            self.assertRaisesRegex(InformixError, "second CDC metadata layout"),
        ):
            bridge.read_changes([capture], 90, 1, 64)

    def test_native_poll_temporarily_extends_socket_timeout(self):
        class TimedTransport(FakeCdcTransport):
            def __init__(self):
                super().__init__([[{"op": "TIMEOUT", "lsn": 100}]])
                self.socket_timeout = 30.0
                self.timeouts = []

            def set_socket_timeout(self, timeout):
                self.socket_timeout = timeout
                self.timeouts.append(timeout)

        transport = TimedTransport()
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = transport
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }

        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
        ):
            bridge.read_changes([capture], 90, 60, 2)

        self.assertEqual(transport.timeouts, [125.0, 30.0])

    def test_native_poll_restores_socket_timeout_after_a_lost_lease(self):
        # A lost lease skips the session teardown, but the raised timeout must still be
        # put back: the client keeps it for every later connection.
        class TimedTransport(FakeCdcTransport):
            def __init__(self):
                super().__init__([[{"op": "TIMEOUT", "lsn": 100}]])
                self.socket_timeout = 30.0
                self.timeouts = []

            def set_socket_timeout(self, timeout):
                self.socket_timeout = timeout
                self.timeouts.append(timeout)

        transport = TimedTransport()
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = transport
        bridge._connection_lease_lost = threading.Event()
        bridge._connection_lease_lost.set()
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }

        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
        ):
            bridge.read_changes([capture], 90, 60, 2)

        self.assertEqual(transport.timeouts, [125.0, 30.0])

    def test_max_primary_key_datetime_chunk_reads_in_its_own_transaction(self):
        # Bare, the sort-bound read ran at whatever isolation the session last had and, in
        # an ANSI database, left its implicit transaction (and its locks) open.
        statements = []

        class AnsiTransport:
            def execute(self, sql, parameters=()):
                statements.append(sql.split()[0] if "is_ansi" not in sql else "probe")
                return [{"is_ansi": 1}] if "is_ansi" in sql else [{"__chunk_ts": "2026-01-01"}]

            def execute_command(self, sql):
                statements.append(sql)

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.config = {"database": "demo"}
        bridge.transport = AnsiTransport()

        bridge.max_primary_key("demo.app.events", ["ts"], chunk_exprs={"ts": "TO_CHAR(ts)"})

        self.assertEqual(
            statements,
            ["probe", "COMMIT WORK", "SET ISOLATION TO REPEATABLE READ", "SELECT", "COMMIT WORK"],
        )

    def test_default_cdc_poll_byte_bound_skips_accounting(self):
        transport = FakeCdcTransport([[{"op": "TIMEOUT", "lsn": 100}]])
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = transport
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }

        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
            mock.patch.object(
                informix_module, "_deep_size", side_effect=AssertionError("must not account")
            ),
        ):
            bridge.read_changes([capture], 90, 1, 2)

    def test_a_stale_labelled_cdc_frame_fails_closed_naming_its_log_file(self):
        """A replayed foreign log record must fail loudly, not crash opaquely.

        Real frame captured from Informix 14.10: an INSERT tagged with this
        session's capture label whose payload is a syscolumns row from a reused
        logical log, so it cannot be decoded under the registered layout. It is
        neither skipped (it might be a real change) nor ingested (it is not this
        table's data) -- the poll fails with the log file named, because the fix
        is a full refresh onto a live restart position.
        """

        stale = base64.b64decode(
            "AAAAKAAAAHMAAABCAAAAKAAAAAcKnjegAAAAHwAAAAEAAAAAAAAAbwd0YWJuYW1lAAAAAQAB"
            "AA0AgIAAAACAAAAAAAAAAAAAAAAAAGxhc3MuYwAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            "AAAAAAAAAAAAAAAAnQUAAAAAAABpHn7UAAAAAP//AAAAAAAAAAAAAAAAAAAAAAA="
        )

        class RawFrameTransport(FakeCdcTransport):
            def read_lodata(self, descriptor, requested):
                self.reads += 1
                return stale if self.reads == 1 else b""

        transport = RawFrameTransport([])
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = transport
        capture = {
            "identity": "demo:app.tw316_ovhc",
            "logical_identity": "demo.app.tw316_ovhc",
            "columns": ["source_rowid", "payload"],
            "descriptors": [
                {"name": "source_rowid", "type_name": "INTEGER", "length": 4},
                {"name": "payload", "type_name": "VARCHAR", "length": 160},
            ],
        }

        with self.assertRaises(InformixError) as caught:
            bridge.read_changes([capture], 30239870976, 1, 64)

        message = str(caught.exception)
        # Names the log file the offending record came from (7) and the restart
        # position's own log file (7), so the operator can see the checkpoint sits
        # in reused territory rather than guessing from a codec error.
        self.assertIn("logical log 7", message)
        self.assertIn("30239870976", message)
        self.assertIn("full refresh", message)
        # The decode failure is preserved rather than replaced.
        self.assertIsInstance(caught.exception.__cause__, informix_module.CdcProtocolError)
        # Text that would not decode can as well be a codeset mismatch, so the message
        # names that remedy too, and the codec it decoded with.
        self.assertIsInstance(caught.exception.__cause__.__cause__, UnicodeDecodeError)
        self.assertIn("as utf-8, the codeset of DB_LOCALE", message)
        self.assertIn("not text in the database's codeset", message)

    def test_native_cdc_cleanup_rejects_nonzero_status(self):
        class FailedCleanupTransport(FakeCdcTransport):
            def execute(self, sql, parameters=()):
                if "cdc_endcapture" in sql:
                    return [{"status": -1}]
                return super().execute(sql, parameters)

        transport = FailedCleanupTransport([[{"op": "TIMEOUT", "lsn": 100}]])
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = transport
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }

        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
            self.assertRaisesRegex(InformixError, "CDC session cleanup failed"),
        ):
            bridge.read_changes([capture], 90, 1, 2)

    def test_a_poll_whose_session_teardown_drops_returns_what_it_read(self):
        # The read was whole; only ending the session lost the connection. Raised as 60,
        # which no reconnect loop retries, it failed the flow. The session ends with the
        # connection, which is reset for the next poll.
        for error in (
            informix_module.SqliTransportError("truncated SQLI stream"),
            TimeoutError("The read operation timed out"),
        ):
            with self.subTest(error=type(error).__name__):

                class DroppedCleanupTransport(FakeCdcTransport):
                    def execute(self, sql, parameters=(), error=error):
                        if "cdc_endcapture" in sql:
                            raise error
                        return super().execute(sql, parameters)

                bridge = object.__new__(PurePythonInformixBridge)
                bridge.options = {}
                bridge.transport = DroppedCleanupTransport([[{"op": "TIMEOUT", "lsn": 100}]])
                bridge.reset_transport = mock.Mock()
                capture = {
                    "identity": "demo:app.orders",
                    "logical_identity": "demo.app.orders",
                    "columns": ["id"],
                    "descriptors": [{"name": "id", "type_name": "INTEGER"}],
                }
                clean = object.__new__(PurePythonInformixBridge)
                clean.options = {}
                clean.transport = FakeCdcTransport([[{"op": "TIMEOUT", "lsn": 100}]])
                with (
                    mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
                    mock.patch.object(
                        informix_module,
                        "decode_frame",
                        side_effect=lambda frame, labels, **_: dict(frame),
                    ),
                ):
                    expected = clean.read_changes([capture], 90, 1, 2)
                    with self.assertLogs(informix_modules.LOGGER, "WARNING") as logs:
                        records = bridge.read_changes([capture], 90, 1, 2)
                self.assertEqual(records, expected)
                bridge.reset_transport.assert_called_once_with()
                self.assertIn("ending its session failed", logs.output[0])

    def test_a_poll_retried_under_an_earlier_failure_still_resets_its_dropped_teardown(self):
        # A Volume failure's retry reads again inside that failure's handler: the teardown
        # took it for the poll's own failure, noted the cleanup's on it, and left the
        # dropped connection standing for the next call.
        class DroppedCleanupTransport(FakeCdcTransport):
            def execute(self, sql, parameters=()):
                if "cdc_endcapture" in sql:
                    raise informix_module.SqliTransportError("truncated SQLI stream")
                return super().execute(sql, parameters)

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = DroppedCleanupTransport([[{"op": "TIMEOUT", "lsn": 100}]])
        bridge.reset_transport = mock.Mock()
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }
        earlier = OSError("Transport endpoint is not connected")
        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
            self.assertLogs(informix_modules.LOGGER, "WARNING"),
        ):
            try:
                raise earlier
            except OSError:
                records = bridge.read_changes([capture], 90, 1, 2)

        self.assertEqual([record["op"] for record in records], ["TIMEOUT"])
        bridge.reset_transport.assert_called_once_with()
        self.assertFalse(getattr(earlier, "__notes__", []))

    def test_native_cdc_cleanup_is_attached_to_primary_error(self):
        class FailedCleanupTransport(FakeCdcTransport):
            def execute(self, sql, parameters=()):
                if "cdc_endcapture" in sql:
                    return [{"status": -1}]
                return super().execute(sql, parameters)

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = FailedCleanupTransport([[{"op": "BROKEN"}]])
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }

        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(informix_module, "decode_frame", side_effect=ValueError("primary")),
            self.assertRaisesRegex(ValueError, "primary") as caught,
        ):
            bridge.read_changes([capture], 90, 1, 2)

        self.assertIn("cleanup also failed", " ".join(caught.exception.__notes__))

    def test_timeout_discards_later_frames_in_the_same_native_chunk(self):
        transport = FakeCdcTransport(
            [[{"op": "TIMEOUT", "lsn": 100}, {"op": "BEGIN", "tx_id": 2, "lsn": 101}]]
        )
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = transport
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }

        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
        ):
            records = bridge.read_changes([capture], 90, 1, 2)

        self.assertEqual([record["op"] for record in records], ["TIMEOUT"])

    def test_native_poll_has_a_total_record_safety_bound(self):
        transport = FakeCdcTransport([[{"op": "METADATA"}, {"op": "METADATA"}, {"op": "METADATA"}]])
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"cdc.max.poll.records": "2"}
        bridge.transport = transport
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }

        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
            self.assertRaisesRegex(InformixError, "cdc.max.poll.records=2"),
        ):
            bridge.read_changes([capture], 90, 1, 2)

    def test_native_poll_has_a_total_decoded_byte_safety_bound(self):
        transport = FakeCdcTransport([[{"op": "METADATA"}, {"op": "METADATA"}, {"op": "METADATA"}]])
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"cdc.max.poll.bytes": "2"}
        bridge.transport = transport
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }

        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
            self.assertRaisesRegex(InformixError, "cdc.max.poll.bytes=2"),
        ):
            bridge.read_changes([capture], 90, 1, 2)

    def test_poll_record_bound_truncates_instead_of_failing_once_a_transaction_commits(self):
        # A long-running interleaved transaction keeps the poll loop reading
        # well past cdc.max.records, so under a bulk load the poll bound is
        # reached routinely. Failing there strands the flow: it retries the same
        # bound forever and its LSN never advances. Returning the transactions
        # that already committed lets the checkpoint move on instead.
        chunk = [
            {"op": "BEGIN", "tx_id": 1, "lsn": 100},
            {"op": "INSERT", "tx_id": 1, "lsn": 101},
            {"op": "COMMIT", "tx_id": 1, "lsn": 102},
            {"op": "BEGIN", "tx_id": 2, "lsn": 103},
            {"op": "INSERT", "tx_id": 2, "lsn": 104},
            {"op": "INSERT", "tx_id": 2, "lsn": 105},
        ]
        transport = FakeCdcTransport([chunk])
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"cdc.max.poll.records": "5"}
        bridge.transport = transport
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }

        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
        ):
            records = bridge.read_changes([capture], 90, 1, 2)

        self.assertEqual(len(records), 5)
        # The committed transaction survives so the caller can checkpoint it,
        # and the still-open one is left to be replayed by the next poll.
        committed = _committed_transactions(records)
        self.assertEqual([tx.tx_id for tx in committed], [1])

    def test_poll_byte_bound_truncates_instead_of_failing_once_a_transaction_commits(self):
        chunk = [
            {"op": "BEGIN", "tx_id": 1, "lsn": 100},
            {"op": "COMMIT", "tx_id": 1, "lsn": 101},
            {"op": "BEGIN", "tx_id": 2, "lsn": 102},
            {"op": "INSERT", "tx_id": 2, "lsn": 103},
        ]
        transport = FakeCdcTransport([chunk])
        bridge = object.__new__(PurePythonInformixBridge)
        # Sized to trip after the first transaction commits but before the
        # second one can finish, which is the interleaving that matters here:
        # room for the first transaction and the second's BEGIN, so it trips at
        # the INSERT. Taken from the poll's own estimate, as sys.getsizeof differs
        # by Python version (a fixed 1000 tripped before the COMMIT on 3.10).
        bound = sum(len(record) + informix_module._deep_size(dict(record)) for record in chunk[:3])
        bridge.options = {"cdc.max.poll.bytes": str(bound)}
        bridge.transport = transport
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }

        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
        ):
            records = bridge.read_changes([capture], 90, 1, 2)

        self.assertEqual([tx.tx_id for tx in _committed_transactions(records)], [1])

    def test_a_truncated_operation_frame_names_no_log_file(self):
        # A frame cut short after its fixed header, whose header still declares the LSN,
        # raised struct.error where an undecodable record is attributed to its log file.
        import struct

        from databricks.labs.community_connector.sources.informix import cdc_protocol

        kind = next(iter(cdc_protocol._OP_TYPES))
        header = struct.pack(">IIII", 40, 0, 0, kind)
        for extra in (b"", b"\x00" * 7):
            with self.subTest(extra=len(extra)):
                self.assertIsNone(cdc_protocol.frame_log_file(header + extra))
        self.assertEqual(cdc_protocol.frame_log_file(header + (7 << 32).to_bytes(8, "big")), 7)

    def test_truncated_poll_tolerates_a_partial_trailing_frame(self):
        # Abandoning the rest of a chunk deliberately leaves the parser holding
        # a partial frame; that is expected, not the corruption the incomplete
        # frame guard exists to catch.
        class BufferingParser(RecordParser):
            def feed(self, chunk):
                yield from chunk
                self.buffered_bytes = 7

        chunk = [
            {"op": "BEGIN", "tx_id": 1, "lsn": 100},
            {"op": "COMMIT", "tx_id": 1, "lsn": 101},
            {"op": "BEGIN", "tx_id": 2, "lsn": 102},
            {"op": "INSERT", "tx_id": 2, "lsn": 103},
        ]
        transport = FakeCdcTransport([chunk])
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"cdc.max.poll.records": "3"}
        bridge.transport = transport
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }

        with (
            mock.patch.object(informix_module, "CdcFrameParser", BufferingParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
        ):
            records = bridge.read_changes([capture], 90, 1, 2)

        self.assertEqual([tx.tx_id for tx in _committed_transactions(records)], [1])

    def test_poll_bound_still_fails_when_a_single_transaction_cannot_fit(self):
        # With nothing committed there is no progress to checkpoint, so silently
        # returning empty would stall the flow just as permanently. Surface it.
        chunk = [
            {"op": "BEGIN", "tx_id": 1, "lsn": 100},
            {"op": "INSERT", "tx_id": 1, "lsn": 101},
            {"op": "INSERT", "tx_id": 1, "lsn": 102},
            {"op": "INSERT", "tx_id": 1, "lsn": 103},
        ]
        transport = FakeCdcTransport([chunk])
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"cdc.max.poll.records": "2"}
        bridge.transport = transport
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }

        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
            self.assertRaisesRegex(
                InformixError, "cdc.max.poll.records=2 before any transaction completed"
            ),
        ):
            bridge.read_changes([capture], 90, 1, 2)

    def test_a_poll_bound_reached_on_finished_transactions_no_one_uses_reads_on(self):
        # A stream restarts at the oldest BEGIN it has yet to process, which an open
        # transaction holds far below its checkpoint's commit: the commits in between were
        # served, and the stream drops them, as everyone drops a rolled-back one. Counted
        # as progress, a bound reached on them ended the poll with nothing to serve, at
        # every poll; not counted, it failed (54). Their records go, and the poll reads on.
        def chunk(end):
            return [
                {"op": "BEGIN", "tx_id": 1, "lsn": 100},
                {"op": "INSERT", "tx_id": 1, "lsn": 101},
                {"op": "BEGIN", "tx_id": 2, "lsn": 102},
                {"op": "INSERT", "tx_id": 2, "lsn": 103},
                {"op": end, "tx_id": 2, "lsn": 104},
                {"op": "BEGIN", "tx_id": 3, "lsn": 105},
                {"op": "INSERT", "tx_id": 3, "lsn": 106},
                {"op": "COMMIT", "tx_id": 3, "lsn": 107},
            ]

        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }

        def poll(after, bound, end="COMMIT"):
            bridge = object.__new__(PurePythonInformixBridge)
            bridge.options = {"cdc.max.poll.records": str(bound)}
            bridge.transport = FakeCdcTransport([chunk(end)])
            bridge.cdc_read_after = after
            with (
                mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
                mock.patch.object(
                    informix_module,
                    "decode_frame",
                    side_effect=lambda frame, labels, **_: dict(frame),
                ),
            ):
                records = bridge.read_changes([capture], 100, 1, 2)
            return [tx.tx_id for tx in _committed_transactions(records)]

        self.assertEqual(poll(104, 6), [3])
        self.assertEqual(poll(None, 6, end="ROLLBACK"), [3])
        # Served, but of a poll with nothing to read past: progress, and the poll ends there.
        self.assertEqual(poll(None, 6), [2])
        # Nothing finished to let go of, and nothing past the checkpoint completed.
        with self.assertRaisesRegex(
            InformixError, "cdc.max.poll.records=3 before any transaction completed"
        ):
            poll(104, 3)

    def test_finished_transactions_go_before_a_bound_fails_the_poll(self):
        # Let go of only once they are a quarter of the poll's records, finished transactions
        # fewer than that stayed, and the bound failed the poll (54) with nothing completed,
        # where dropping them let it read on to a commit.
        stream = [{"op": "BEGIN", "tx_id": 1, "lsn": 100}]
        stream += [{"op": "INSERT", "tx_id": 1, "lsn": 101 + n} for n in range(20)]
        stream += [
            {"op": "BEGIN", "tx_id": 2, "lsn": 200},
            {"op": "INSERT", "tx_id": 2, "lsn": 201},
            {"op": "ROLLBACK", "tx_id": 2, "lsn": 202},
            {"op": "BEGIN", "tx_id": 3, "lsn": 300},
            {"op": "INSERT", "tx_id": 3, "lsn": 301},
            {"op": "COMMIT", "tx_id": 3, "lsn": 302},
        ]
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"cdc.max.poll.records": "24", "cdc.spill.records": "0"}
        bridge.transport = FakeCdcTransport([stream])
        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
        ):
            records = bridge.read_changes([capture], 100, 1, 2)
        self.assertEqual([tx.tx_id for tx in _committed_transactions(records)], [3])

    def test_finished_transactions_leave_every_byte_of_theirs_under_a_byte_bound(self):
        # The records of finished transactions no one uses went, but only their changes'
        # bytes: their BEGIN, ROLLBACK and DISCARD frames stayed in cdc.max.poll.bytes, and
        # enough of them failed the poll (54) with nothing left to let go of.
        stream = [
            {"op": "BEGIN", "tx_id": 1, "lsn": 100},
            {"op": "INSERT", "tx_id": 1, "lsn": 101},
        ]
        for n in range(10):
            stream += [
                {"op": "BEGIN", "tx_id": 10 + n, "lsn": 200 + 3 * n},
                {"op": "DISCARD", "tx_id": 10 + n, "lsn": 201 + 3 * n},
                {"op": "ROLLBACK", "tx_id": 10 + n, "lsn": 202 + 3 * n},
            ]
        stream += [
            {"op": "BEGIN", "tx_id": 50, "lsn": 300},
            {"op": "INSERT", "tx_id": 50, "lsn": 301},
            {"op": "COMMIT", "tx_id": 50, "lsn": 302},
        ]
        bound = sum(len(r) + informix_module._deep_size(dict(r)) for r in stream[:8])
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"cdc.max.poll.bytes": str(bound)}
        bridge.transport = FakeCdcTransport([stream])
        capture = {
            "identity": "demo:app.orders",
            "logical_identity": "demo.app.orders",
            "columns": ["id"],
            "descriptors": [{"name": "id", "type_name": "INTEGER"}],
        }
        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
        ):
            records = bridge.read_changes([capture], 100, 1, 2)
        self.assertEqual([tx.tx_id for tx in _committed_transactions(records)], [50])

    def test_staged_serve_detects_drift_when_the_refresh_interval_elapses(self):
        # With the interval elapsed (forced to 0 = every page), a resumed snapshot re-reads
        # the live schema and still aborts on drift on a non-first page: the guard is
        # preserved, just applied periodically rather than on every microbatch.
        bridge = FakeBridge()
        bridge.rows.append({"id": 3, "value": "c"})
        connector = self.connector(bridge, **{"snapshot.page.size": "1"})
        connector._snapshot_schema_refresh_interval = 0.0
        _, o0 = connector.read_table("app.orders", {}, {})  # fresh -> page 0
        _, o1 = connector.read_table("app.orders", o0, {})  # resume -> page 1 (refresh, no drift)
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        with self.assertRaisesRegex(InformixError, "schema changed"):
            connector.read_table("app.orders", o1, {})  # resume -> page 2, refresh detects drift
