"""Tests of informix_bridge_reads.py: the bridge's reads: keys, log positions and snapshots."""

from __future__ import annotations

import contextlib
import sqlite3
import types
import unittest
from unittest import mock

from informix_test_support import (
    FakeBridge,
    InformixError,
    LakeflowContractCase,
    PurePythonInformixBridge,
    SqliProtocolError,
    _stream_offset,
    informix_module,
)


class SnapshotRowLimitTests(unittest.TestCase):
    def test_a_row_past_a_full_page_fails_the_snapshot_before_staging_it(self):
        # Each page is read with one row more than it takes. That row past a page that
        # fills snapshot.max.rows is a row past the limit: the snapshot staged the page
        # anyway, then asked again for one row, and only then failed.
        table = [{"id": n} for n in range(1, 6)]
        staged, asked = [], []

        def snapshot_page(identity, columns, keys, after, limit, max_bytes, **_):
            asked.append(limit)
            return [row for row in table if after is None or row["id"] > after[0]][:limit]

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge._connected = True
        bridge.snapshot_page = snapshot_page
        bridge.boundary_lsn = lambda: 5
        bridge._repeatable_read_transaction = lambda isolation: contextlib.nullcontext()
        with self.assertRaisesRegex(InformixError, "exceeds snapshot.max.rows=3"):
            bridge.consistent_snapshot(
                "demo.app.orders",
                ["id"],
                ["id"],
                2,
                3,
                0,
                page_consumer=lambda lsn, index, rows: staged.append([r["id"] for r in rows]),
            )
        self.assertEqual(staged, [[1, 2]])
        self.assertEqual(asked, [3, 2])


class BridgeReadsContractTests(LakeflowContractCase):
    """The contract suite's tests of bridge_reads: run against the in-memory bridge."""

    def test_initial_lsn_validation_restores_the_socket_timeout_when_no_session_opens(self):
        # A sysenv read that times out (the startup storm's stall) or a cdc_opensess that
        # fails leaves no session to tear down; the raised timeout is still put back.
        for failing, error in (("sysenv", TimeoutError), ("cdc_opensess", InformixError)):
            with self.subTest(failing=failing):

                class TimedTransport:
                    def __init__(self):
                        self.socket_timeout = 30.0
                        self.timeouts = []

                    def set_socket_timeout(self, timeout):
                        self.socket_timeout = timeout
                        self.timeouts.append(timeout)

                    def execute(self, sql, parameters=(), failing=failing):
                        if failing in sql and failing == "sysenv":
                            raise TimeoutError("The read operation timed out")
                        if "sysenv" in sql:
                            return [{"env_value": "demo_server"}]
                        if "cdc_opensess" in sql:
                            return [{"session_id": -1}]
                        return [{"status": 0}]

                transport = TimedTransport()
                bridge = object.__new__(PurePythonInformixBridge)
                bridge.transport = transport
                bridge.options = {}
                bridge._ensure_connected = lambda: None

                with self.assertRaises(error):
                    bridge._validate_initial_lsn_once(
                        {"identity": "demo:app.orders", "columns": ["id"]}, 80
                    )

                self.assertEqual(transport.timeouts, [60.0, 30.0])
                self.assertEqual(transport.socket_timeout, 30.0)

    def test_a_key_value_string_null_byte_changed_is_not_paged_on_or_looked_up(self):
        # Informix holds 'a\x00z': paging on from the 'az' string.null.byte=empty read
        # skipped every row up to it ('ab' too), descending read it again, and a lookup of
        # it found none; under null it was taken for a NULL. Another column's is no matter.
        class AlteringTransport:
            def __init__(self, altered):
                self.altered, self.next = set(), altered

            def execute(self, sql, parameters=(), max_result_bytes=None):
                self.altered = set(self.next)
                return [{"id": "az", "v": "x", "__chunk_ts": "t"}]

        def bridge(altered):
            live = object.__new__(PurePythonInformixBridge)
            live.options = {}
            live._null_byte = "empty"
            live.transport = AlteringTransport(altered)
            live._repeatable_read_transaction = lambda *_: contextlib.nullcontext()
            live.boundary_lsn = lambda: 5
            return live

        columns = ["id", "v"]
        reads = {
            "page": lambda live: live.snapshot_page("demo.app.t", columns, ["id"], None, 2),
            "chunk": lambda live: live.snapshot_chunk("demo.app.t", columns, ["id"], None, 2),
            "key rows": lambda live: live.key_rows("demo.app.t", columns, ["id"], ["az"], "RR"),
            "rows by values": lambda live: live.rows_by_values(
                "demo.app.t", columns, ["id"], [["az"]], "RR"
            ),
            "max key": lambda live: live.max_primary_key("demo.app.t", ["id"]),
            "chunked max key": lambda live: live.max_primary_key(
                "demo.app.t", ["id", "ts"], chunk_exprs={"ts": "TO_CHAR(ts)"}
            ),
        }
        for name, read in reads.items():
            with self.subTest(read=name):
                # By the table's name, as each read is called with it.
                with self.assertRaisesRegex(
                    InformixError,
                    r"table 'demo\.app\.t' holds a NUL byte in key or index column id, which "
                    "string.null.byte=empty",
                ):
                    read(bridge({"id"}))
                read(bridge({"v"}))

    def test_a_tables_snapshot_max_bytes_bounds_its_pages_over_the_connections(self):
        # The incremental copy's chunks were read with no limit of their own, so the
        # bridge took the connection's and a table's snapshot.max.bytes went unused; and
        # a blocking snapshot passed a table's 0 (no limit) as None, which took the
        # connection's limit the table had turned off.
        bridge = FakeBridge()
        connector = self.connector(
            bridge, **{"snapshot.mode": "incremental", "snapshot.max.bytes": "1234"}
        )
        connector.read_table("app.orders", {}, {"snapshot.max.bytes": "99999"})
        self.assertEqual(set(bridge.snapshot_max_bytes), {99999})

        class SnapshotTransport:
            maximum = "unset"

            def execute(self, sql, parameters=(), max_result_bytes=None):
                self.maximum = max_result_bytes
                return [{"id": 1}]

        live = object.__new__(PurePythonInformixBridge)
        live.options = {"snapshot.max.bytes": "1234"}
        live.transport = SnapshotTransport()
        live._repeatable_read_transaction = lambda isolation: contextlib.nullcontext()
        live.boundary_lsn = lambda: 5

        _, rows = live.consistent_snapshot("demo.app.orders", ["id"], ["id"], 10, 0, 0)

        self.assertEqual(rows, [{"id": 1}])
        self.assertIsNone(live.transport.maximum)

    def test_the_largest_key_steps_over_a_null_leading_value(self):
        # Resolving the largest key column by column put a NULL first column into
        # "k1 = ?", which the SQL binder refused.
        seen = []

        class Transport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                seen.append((sql, parameters))
                return [{"k1": None}] if len(seen) == 1 else [{"k2": 5}]

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = Transport()
        with mock.patch.object(
            bridge, "_repeatable_read_transaction", return_value=contextlib.nullcontext()
        ):
            found = bridge._max_key_stepwise("demo:app.orders", ["k1", "k2"], None, [])
        self.assertEqual(found, [None, 5])
        self.assertIn("k1 IS NULL", seen[1][0])
        self.assertEqual(seen[1][1], ())

    def test_a_checkpoint_marginally_past_current_lsn_still_resumes(self):
        # current_lsn takes its byte offset from syslogs.used, a sampled page
        # count, so a transaction committed between that sample and this read
        # legitimately sits slightly beyond it. That benign race must not be
        # mistaken for a log reinitialization, which is why the guard compares log
        # file numbers rather than raw LSNs.
        bridge = FakeBridge()
        connector = self.connector(bridge)
        checkpoint = dict(_stream_offset())
        # Same log file as the server, but a few pages past the sampled offset.
        current = (4 << 32) + 4096
        restart = (4 << 32) + 8192
        for key in ("commit_lsn", "change_lsn", "begin_lsn"):
            checkpoint[key] = str(restart)
        bridge.now = current
        bridge.minimum = 0
        bridge.changes = [{"op": "TIMEOUT", "lsn": restart}]

        rows, end = connector.read_table("app.orders", checkpoint, {})

        self.assertEqual(list(rows), [])
        self.assertEqual(end["commit_lsn"], str(restart), "a benign race was rejected")


class CurrentUtcTimeTests(unittest.TestCase):
    """A failed time probe poisons the SQLI client, so the bridge must reconnect after it."""

    def _bridge(self, error):
        bridge = informix_module.PurePythonInformixBridge(
            {
                "hostname": "localhost",
                "database": "demo",
                "user": "informix",
                "password": "secret",
                "server": "demo_on",
            }
        )
        bridge._call_context = types.SimpleNamespace(bypass_capacity=True)
        bridge.transport = mock.Mock()
        bridge.transport.execute.side_effect = error
        bridge._is_ansi_database = False  # the time probe's queries alone
        bridge._ensure_connected()
        return bridge

    def test_a_refused_probe_resets_the_transport_and_waits_before_asking_again(self):
        # The error may mean the source can't run the probe, or only a lock timeout, so
        # it is asked again after a while rather than never.
        bridge = self._bridge(SqliProtocolError("Informix SQL error -217/0"))
        now = {"t": 1000.0}

        with mock.patch.object(informix_module.time, "monotonic", lambda: now["t"]):
            self.assertIsNone(bridge.current_utc_time())
            self.assertFalse(bridge._connected)
            bridge.transport.close.assert_called_once()
            now["t"] += informix_module._UTC_TIME_REPROBE_SECONDS - 1
            self.assertIsNone(bridge.current_utc_time())
            bridge.transport.execute.assert_called_once()
            now["t"] += 1
            self.assertIsNone(bridge.current_utc_time())
            self.assertEqual(bridge.transport.execute.call_count, 2)

    def test_a_dropped_connection_is_asked_again_at_once(self):
        # An index-ordered scan's time of a key's last read, or of its end, was lost to one.
        drop = informix_module.SqliTransportError("truncated SQLI stream")
        bridge = self._bridge([drop, [{"utc": 1700000000}]])

        self.assertEqual(bridge.current_utc_time(), 1700000000)
        self.assertEqual(bridge.transport.execute.call_count, 2)
        # A source that stays down gives no time, and is asked again on the next probe.
        bridge = self._bridge(drop)
        self.assertIsNone(bridge.current_utc_time())
        self.assertFalse(bridge._connected)
        self.assertEqual(bridge.transport.execute.call_count, 2)
        self.assertIsNone(bridge.current_utc_time())
        self.assertEqual(bridge.transport.execute.call_count, 4)

    def test_an_index_scan_retries_its_clock_reads_on_a_drop(self):
        # Its reconnect, outside the probe's own catch, failed a scan at the finish line.
        connector = mock.Mock()
        connector._bridge.current_utc_time = mock.Mock(return_value=7)
        reads = informix_module._ScanReads(connector, mock.Mock())
        reads.current_utc_time()
        connector._snapshot_read_with_reconnect.assert_called_once()
        self.assertEqual(
            connector._snapshot_read_with_reconnect.call_args.kwargs["operation"],
            "scan current_utc_time",
        )


class BoundaryLsnTests(unittest.TestCase):
    """The capture boundary never runs ahead of the log's true write position."""

    def _bridge(self, uniqid, used):
        class Transport:
            def execute(self, sql, parameters=()):
                if "syslogs" in sql:
                    return [{"uniqid": uniqid, "used": used}]
                return [{"status": 0}]

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.config = {"database": "demo"}
        bridge.transport = Transport()
        return bridge

    def test_log_lsn_page_start_anchors_one_page_below_the_page_end(self):
        self.assertEqual(informix_module._log_lsn(7, 3), (7 << 32) + (3 << 12))
        self.assertEqual(informix_module._log_lsn(7, 3, page_start=True), (7 << 32) + (2 << 12))
        # A log with no used page yet anchors at its start either way.
        self.assertEqual(informix_module._log_lsn(7, 0, page_start=True), 7 << 32)
        self.assertEqual(informix_module._log_lsn(7, 0), 7 << 32)

    def test_boundary_lsn_is_never_ahead_of_current_lsn(self):
        bridge = self._bridge(7, 3)
        self.assertEqual(bridge.current_lsn(), (7 << 32) + (3 << 12))
        self.assertEqual(bridge.boundary_lsn(), (7 << 32) + (2 << 12))
        self.assertLess(bridge.boundary_lsn(), bridge.current_lsn())

    def test_the_minimum_skips_log_files_no_record_was_written_to(self):
        # A log file added (onparams -a, DYNAMIC_LOGS) or never used shows uniqid 0 until
        # the server switches to it: the minimum was 0, and every retention check compared
        # against it passed.
        database = sqlite3.connect(":memory:")
        database.execute("CREATE TABLE syslogs (number INT, uniqid INT, used INT)")
        database.executemany(
            "INSERT INTO syslogs VALUES (?, ?, ?)", [(1, 41, 9), (2, 42, 3), (3, 0, 0), (4, 0, 0)]
        )

        class Transport:
            def execute(self, sql, parameters=()):
                cursor = database.execute(sql.replace("sysmaster:", ""), parameters)
                names = [column[0] for column in cursor.description]
                return [dict(zip(names, row)) for row in cursor.fetchall()]

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.config = {"database": "demo"}
        bridge.transport = Transport()

        self.assertEqual(bridge.minimum_lsn(), 41 << 32)

    def test_capture_boundaries_use_the_conservative_position(self):
        # Every position a snapshot is sequenced against -- the shared initial
        # boundary, a consistent snapshot's LSN, and each incremental chunk's stamp --
        # is the conservative one; only stop bounds keep current_lsn.
        bridge = self._bridge(7, 3)
        conservative = (7 << 32) + (2 << 12)
        self.assertEqual(bridge.prepare_initial_capture(["demo:app.orders"]), conservative)
        with (
            mock.patch.object(bridge, "_repeatable_read_transaction") as tx,
            mock.patch.object(bridge, "snapshot_page", return_value=[]),
        ):
            tx.return_value.__enter__ = lambda *a: None
            tx.return_value.__exit__ = lambda *a: False
            chunk_lsn, _rows = bridge.snapshot_chunk("demo.app.orders", ["id"], ["id"], None, 10)
            snapshot_lsn, _rows = bridge.consistent_snapshot(
                "demo.app.orders", ["id"], ["id"], 10, 0, 0
            )
        self.assertEqual(chunk_lsn, conservative)
        self.assertEqual(snapshot_lsn, conservative)
