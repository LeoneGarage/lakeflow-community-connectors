"""Frontier-based CDC restart safety, persistent shard streaming, and simulator tests."""

from __future__ import annotations

import random as random_module
import threading
import time
import types
import unittest
import uuid
from unittest import mock

import informix_modules
from databricks.labs.community_connector.sources.informix.informix_bridge import (
    PurePythonInformixBridge,
)
from databricks.labs.community_connector.sources.informix.informix_frontier import (
    FrontierSample,
    _advance_lsn_by_bytes,
    _advance_lsn_by_pages,
    _frontier_covered_stats,
    _frontier_from_offset,
    _frontier_from_wire,
    _lsn_gap_description,
    _prepare_frontiers,
    _query_min_log_size_pages,
    _resolve_safe_restart,
    _sample_bridge_frontier,
    _with_frontier,
)
from databricks.labs.community_connector.sources.informix.informix_registration import Table
from databricks.labs.community_connector.sources.informix.informix_shards import (
    _run_shared_cdc_shard,
    _SharedCdcShard,
)
from databricks.labs.community_connector.sources.informix.sqli_codec import (
    SqliProtocolError,
    SqliTransportError,
)
from informix_test_support import (
    FakeBridge,
    LakeflowContractCase,
    RecordParser,
    _capture_descriptor,
    _stream_offset,
    _table,
    informix_module,
)


class _RealInformixLogSimulator:
    """In-memory Informix server modeling live-verified F1, F2, F3, and F4 semantics.

    - F1: Non-BEGIN log records arrive strictly in LSN order; each transaction's BEGIN
      arrives immediately before its first change to a captured table (out of LSN order).
    - F2: ``cdc_activatesess(session, A)`` delivers a transaction iff ``tx.begin_lsn >= A``;
      activating even 1 byte past ``BEGIN`` silently drops the entire transaction.
    - F3: ``TIMEOUT`` carries a ``reached`` LSN that can trail ``current_lsn`` by LOGBUFF
      lag or pin at a stale checkpoint during a simulated hold.
    - F4: ``sysmaster:syslogs``, ``sysmaster:systxptab``, and ``sysmaster:sysconfig``
      reflect live open transactions, page counts, LOGBUFF, and server UTC clock.
    """

    PAGE = 4096
    LOG_SIZE_PAGES = 100000

    def __init__(self, *, logbuff_kb: int = 64, timeout_lag_bytes: int = 0, utc_start: int = 1000):
        self.uniqid = 604
        self.offset = 10 * self.PAGE  # start at page 10
        self.logbuff_kb = logbuff_kb
        self.timeout_lag_bytes = timeout_lag_bytes
        self.utc_now = utc_start
        self.next_tx_id = 1
        # Open transactions: tx_id -> {begin_lsn, begintime, logbeg, logbeg_pos}
        self.open_txs: dict[int, dict] = {}
        # All transactions ever begun: tx_id -> {begin_lsn, commit_lsn, records}
        self.txs: dict[int, dict] = {}
        # Chronological log of non-BEGIN records: (lsn, tx_id, op, table, row, timestamp)
        self.log: list[dict] = []
        # Optional simulated CDC hold: if set, TIMEOUT returns this stale checkpoint LSN.
        self.hold_lsn: int | None = None
        # Optional forced systxptab failure.
        self.fail_systxptab = False
        # The log's page size as sysmaster reports it (None: no value), and whether
        # sysdatabases shows the database with buffered logging.
        self.log_page_bytes: int | None = self.PAGE
        self.buffered_log = False
        # Audit log of queries and activations.
        self.query_log: list[str] = []
        self.activations: list[int] = []

    def current_lsn_raw(self) -> int:
        return (self.uniqid << 32) | self.offset

    def used_pages(self) -> int:
        return (self.offset // self.PAGE) + 1

    def boundary_lsn(self) -> int:
        return (self.uniqid << 32) | ((self.used_pages() - 1) << 12)

    def current_lsn(self) -> int:
        return (self.uniqid << 32) | (self.used_pages() << 12)

    def _alloc(self, size: int = 128) -> int:
        lsn = self.current_lsn_raw()
        self.offset += size
        if self.offset >= self.LOG_SIZE_PAGES * self.PAGE:
            self.uniqid += 1
            self.offset = self.PAGE
        return lsn

    def begin_tx(self) -> int:
        tx_id = self.next_tx_id
        self.next_tx_id += 1
        lsn = self._alloc(64)
        entry = {
            "txid": tx_id,
            "begin_lsn": lsn,
            "logbeg": lsn >> 32,
            "logbeg_pos": lsn & 0xFFFFFFFF,
            "begintime": self.utc_now,
        }
        self.open_txs[tx_id] = entry
        self.txs[tx_id] = {"begin_lsn": lsn, "commit_lsn": None, "committed": False}
        return tx_id

    def write_uncaptured(self, tx_id: int, size: int = 512) -> int:
        lsn = self._alloc(size)
        self.log.append({"op": "UNCAPTURED", "tx_id": tx_id, "lsn": lsn, "table": "demo:app.other"})
        return lsn

    def write_captured(self, tx_id: int, table: str, row: dict, op: str = "INSERT") -> int:
        lsn = self._alloc(192)
        self.log.append({"op": op, "tx_id": tx_id, "lsn": lsn, "table": table, "row": dict(row)})
        return lsn

    def commit_tx(self, tx_id: int) -> int:
        lsn = self._alloc(64)
        self.open_txs.pop(tx_id, None)
        self.txs[tx_id]["commit_lsn"] = lsn
        self.txs[tx_id]["committed"] = True
        self.log.append({"op": "COMMIT", "tx_id": tx_id, "lsn": lsn, "timestamp": self.utc_now})
        return lsn

    def advance_clock(self, seconds: int = 1) -> None:
        self.utc_now += seconds

    def stream_from(
        self, start_lsn: int, captured_tables: set[str], *, include_timeout: bool = True
    ):
        """Produce Informix CDC records activated at ``start_lsn`` under F1 + F2 + F3."""
        # F2: only transactions whose BEGIN LSN >= start_lsn are eligible.
        eligible = {tx_id for tx_id, info in self.txs.items() if info["begin_lsn"] >= start_lsn}
        # F1: emit each tx's BEGIN immediately before its first captured change; omit txs
        # that never touched a captured table.
        began_emitted: set[int] = set()
        records: list[dict] = []
        for entry in self.log:
            tx_id = entry["tx_id"]
            if tx_id not in eligible:
                continue
            op = entry["op"]
            if op == "UNCAPTURED":
                continue
            if op == "COMMIT":
                if tx_id in began_emitted:
                    records.append(
                        {
                            "op": "COMMIT",
                            "tx_id": tx_id,
                            "lsn": entry["lsn"],
                            "timestamp": entry["timestamp"],
                        }
                    )
                continue
            if entry["table"] not in captured_tables:
                continue
            if tx_id not in began_emitted:
                began_emitted.add(tx_id)
                records.append(
                    {
                        "op": "BEGIN",
                        "tx_id": tx_id,
                        "lsn": self.txs[tx_id]["begin_lsn"],
                    }
                )
            records.append(
                {
                    "op": op,
                    "tx_id": tx_id,
                    "lsn": entry["lsn"],
                    "table": entry["table"].replace(":", "."),
                    "row": dict(entry["row"]),
                }
            )
        if include_timeout:
            if self.hold_lsn is not None:
                reached = self.hold_lsn
            else:
                lag_lsn = max(
                    (self.uniqid << 32) | max(0, self.offset - self.timeout_lag_bytes),
                    (self.uniqid << 32),
                )
                last_delivered = max((r["lsn"] for r in records), default=0)
                reached = max(lag_lsn, last_delivered) if self.timeout_lag_bytes == 0 else lag_lsn
            records.append({"op": "TIMEOUT", "lsn": reached})
        return records


class _SimulatorTransport:
    """SQLI transport backed by ``_RealInformixLogSimulator`` for real PurePythonInformixBridge."""

    def __init__(self, sim: _RealInformixLogSimulator, *, chunk_size: int = 1, emit_timeout=True):
        self.sim = sim
        self.chunk_size = chunk_size
        self.emit_timeout = emit_timeout
        self._captured: set[str] = set()
        self._queue: list[list[dict]] = []
        self._closed = False
        self.socket_timeout = 30.0

    def set_socket_timeout(self, timeout: float) -> None:
        self.socket_timeout = timeout

    def execute(self, sql: str, parameters=()):
        lower = sql.lower()
        if "syslogfil" in lower:
            self.sim.query_log.append("syslogfil")
            return [{"pagesize": self.sim.log_page_bytes}]
        if "sysdatabases" in lower:
            self.sim.query_log.append("sysdatabases")
            return [{"is_logging": 1, "is_buff_log": int(self.sim.buffered_log)}]
        if "sysconfig" in lower:
            self.sim.query_log.append("sysconfig")
            return [{"cf_effective": self.sim.logbuff_kb}]
        if "systxptab" in lower:
            self.sim.query_log.append("systxptab")
            if self.sim.fail_systxptab:
                raise SqliProtocolError("SQL error -272: no SELECT permission on systxptab")
            return [dict(v) for v in self.sim.open_txs.values()]
        if "syslogs" in lower:
            if "utc_current" in lower:
                self.sim.query_log.append("syslogs_post")
                return [
                    {
                        "uniqid": self.sim.uniqid,
                        "used": self.sim.used_pages(),
                        "size": self.sim.LOG_SIZE_PAGES,
                        "utc_now": self.sim.utc_now,
                    }
                ]
            if "min(size)" in lower:
                self.sim.query_log.append("syslogs_min_size")
                return [
                    {"min_size": getattr(self.sim, "min_log_size_pages", self.sim.LOG_SIZE_PAGES)}
                ]
            if "min(" in lower:
                self.sim.query_log.append("syslogs_min")
                return [{"uniqid": self.sim.uniqid}]
            self.sim.query_log.append("syslogs_b1")
            return [{"uniqid": self.sim.uniqid, "used": self.sim.used_pages()}]
        if "sysenv" in lower:
            return [{"env_value": "sim_server"}]
        if "cdc_opensess" in lower:
            self._captured = set()
            return [{"session_id": 7}]
        if "cdc_startcapture" in lower:
            self._captured.add(str(parameters[1]))
            return [{"status": 0}]
        if "cdc_activatesess" in lower:
            start_lsn = int(parameters[1])
            self.sim.activations.append(start_lsn)
            records = self.sim.stream_from(
                start_lsn, self._captured, include_timeout=self.emit_timeout
            )
            self._queue = [
                records[i : i + self.chunk_size] for i in range(0, len(records), self.chunk_size)
            ]
            return [{"status": 0}]
        return [{"status": 0}]

    def read_lodata(self, descriptor, requested):
        return self._queue.pop(0) if self._queue else []

    def close(self):
        self._closed = True


class _SimulatorBridge(PurePythonInformixBridge):
    """PurePythonInformixBridge running real read_changes + frontier sampling over simulator."""

    def __init__(self, sim: _RealInformixLogSimulator, *, chunk_size: int = 1, emit_timeout=True):
        self.options = {}
        self.sim = sim
        self._sim_chunk_size = chunk_size
        self._sim_emit_timeout = emit_timeout
        self.transport = _SimulatorTransport(sim, chunk_size=chunk_size, emit_timeout=emit_timeout)
        self.cdc_spill = None
        self.cdc_read_after = None
        self.cdc_pending_frontier = None
        self._connection_lease_lost = None
        self._null_byte = "keep"
        self.tables = [_table(name="tw221", primary_keys=())]
        self.rows = []

    def _ensure_connected(self):
        if self.transport is None:
            self.transport = _SimulatorTransport(
                self.sim, chunk_size=self._sim_chunk_size, emit_timeout=self._sim_emit_timeout
            )

    def reset_transport(self):
        self.transport = None

    def get_table(self, identity):
        for t in self.tables:
            if t["name"] == identity.split(".")[-1]:
                return dict(t)
        raise KeyError(identity)

    def get_tables(self, identities):
        return {ident: self.get_table(ident) for ident in identities}

    def table_versions(self, identities):
        return {ident: 1 for ident in identities}

    def minimum_lsn(self):
        return self.sim.uniqid << 32

    def current_lsn(self):
        return self.sim.current_lsn()

    def boundary_lsn(self):
        return self.sim.boundary_lsn()

    def current_utc_time(self):
        return self.sim.utc_now

    def prepare_initial_capture(self, identities):
        return self.sim.boundary_lsn()

    def validate_initial_lsn(self, capture, start_lsn):
        return None

    def consistent_snapshot(self, *args, **kwargs):
        return self.sim.boundary_lsn(), []

    def snapshot_page(self, *args, **kwargs):
        return []

    def close(self):
        return None

    def release_connection(self):
        return None


def _patch_cdc_decoder():
    return mock.patch.multiple(
        informix_module,
        CdcFrameParser=RecordParser,
        decode_frame=lambda frame, labels, **_: dict(frame),
    )


class FrontierUnitTests(unittest.TestCase):
    """Unit tests for frontier sampling order, LSN rollover, coverage witnesses, and fallbacks."""

    def test_sample_order_is_b1_then_systxptab_then_post_syslogs(self):
        sim = _RealInformixLogSimulator(logbuff_kb=64)
        tx_open = sim.begin_tx()
        sim.write_uncaptured(tx_open, size=8192)
        bridge = _SimulatorBridge(sim)

        sample = _sample_bridge_frontier(bridge)

        self.assertIsNotNone(sample)
        self.assertEqual(
            sim.query_log,
            ["syslogfil", "sysconfig", "syslogs_b1", "systxptab", "syslogs_post"],
        )
        self.assertEqual(sample.safe_lsn, sim.txs[tx_open]["begin_lsn"])
        self.assertGreater(sample.upper_lsn, sim.current_lsn())
        self.assertEqual(sample.utc_time, sim.utc_now)
        self.assertIsNotNone(sample.oldest_open)
        self.assertEqual(sample.oldest_open[0], tx_open)

    def test_advance_lsn_by_bytes_wraps_cleanly_across_log_file_size(self):
        # 10 pages left in file 604 (size 10000), adding 3 * 64 KiB = 48 pages -> file 605.
        wrapped = _advance_lsn_by_bytes(604, 9990, 10000, 3 * 64 * 1024)
        self.assertEqual(wrapped >> 32, 605)
        self.assertEqual((wrapped & 0xFFFFFFFF) >> 12, 38)

        # Within the same file: 100 + 48 = 148 pages in file 604.
        same = _advance_lsn_by_bytes(604, 100, 10000, 3 * 64 * 1024)
        self.assertEqual(same >> 32, 604)
        self.assertEqual((same & 0xFFFFFFFF) >> 12, 148)

    def test_coverage_works_purely_by_lsn_without_clock_and_by_clock_fast_path(self):
        sample = FrontierSample(safe_lsn=1000, upper_lsn=5000, utc_time=200)
        # Pure LSN via delivered non-BEGIN record >= upper_lsn (even with clock_ok=False).
        self.assertTrue(_frontier_covered_stats(sample, 5000, None, None, clock_ok=False))
        # Pure LSN via TIMEOUT reached >= upper_lsn (quiet table, 0 records).
        self.assertTrue(_frontier_covered_stats(sample, 0, None, 5000, clock_ok=False))
        # Below upper_lsn and no post-sample commit -> NOT covered.
        self.assertFalse(_frontier_covered_stats(sample, 4999, 200, 4999, clock_ok=True))
        # Fast-path: commit_time >= utc_time + 1 covers even before upper_lsn.
        self.assertTrue(_frontier_covered_stats(sample, 2000, 201, None, clock_ok=True))
        # Clock disabled (backward NTP step detected) -> clock fast-path ignored.
        self.assertFalse(_frontier_covered_stats(sample, 2000, 201, None, clock_ok=False))

    def test_backward_server_clock_step_disables_clock_witness(self):
        sim = _RealInformixLogSimulator(logbuff_kb=64, utc_start=2000)
        bridge = _SimulatorBridge(sim)
        first = _sample_bridge_frontier(bridge)
        self.assertEqual(first.utc_time, 2000)
        # Server clock jumps backwards by 5 seconds (NTP step).
        sim.utc_now = 1995
        second = _sample_bridge_frontier(bridge)
        self.assertIsNone(second.utc_time)
        self.assertFalse(getattr(bridge, "_frontier_clock_ok", True))

    def test_pending_frontier_keeps_smaller_upper_lsn_until_cleared(self):
        older = FrontierSample(safe_lsn=1000, upper_lsn=2000)
        newer = FrontierSample(safe_lsn=1500, upper_lsn=2500)
        # Neither covered at reached=1800: must keep ``older`` (smaller upper_lsn) so
        # slow-growing logs do not shift the goalposts forever.
        safe, pending = _resolve_safe_restart(500, 0, None, 1800, [older, newer])
        self.assertEqual(safe, 500)
        self.assertEqual(pending, older)
        # Once reached=2000 clears ``older``, safe jumps to 1000 and pending becomes ``newer``.
        safe2, pending2 = _resolve_safe_restart(500, 0, None, 2000, [older, newer])
        self.assertEqual(safe2, 1000)
        self.assertEqual(pending2, newer)

    def test_unreadable_systxptab_fails_closed_at_start_lsn_and_warns_once(self):
        sim = _RealInformixLogSimulator(logbuff_kb=64)
        sim.fail_systxptab = True
        tx = sim.begin_tx()
        sim.write_captured(tx, "demo:app.tw221", {"id": 1, "value": "a"})
        sim.commit_tx(tx)
        bridge = _SimulatorBridge(sim)
        capture = {
            "identity": "demo:app.tw221",
            "logical_identity": "demo.app.tw221",
            "columns": ["id", "value"],
            "descriptors": [
                {"name": "id", "type_name": "INTEGER"},
                {"name": "value", "type_name": "VARCHAR"},
            ],
        }
        start = sim.uniqid << 32
        with (
            _patch_cdc_decoder(),
            self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs,
        ):
            bridge.read_changes([capture], start, 5, 256)
            first_safe = bridge.last_safe_restart
            bridge.read_changes([capture], start, 5, 256)
            second_safe = bridge.last_safe_restart

        self.assertEqual(first_safe, start)
        self.assertEqual(second_safe, start)
        systxptab_warnings = [m for m in logs.output if "sysmaster:systxptab" in m]
        self.assertEqual(len(systxptab_warnings), 1)

    def test_held_back_warnings_emit_for_long_open_tx_and_repeated_uncovered_reads(self):
        sim = _RealInformixLogSimulator(logbuff_kb=64, utc_start=5000)
        # Long-running unrelated tx opened 120 seconds ago.
        old_tx = sim.begin_tx()
        sim.open_txs[old_tx]["begintime"] = 4880
        sim.write_uncaptured(old_tx, size=2 << 20)
        # Also a small captured tx after it so reads finish without reaching upper_lsn.
        tx2 = sim.begin_tx()
        sim.write_captured(tx2, "demo:app.tw221", {"id": 1, "value": "a"})
        sim.commit_tx(tx2)
        bridge = _SimulatorBridge(sim, emit_timeout=False)
        capture = {
            "identity": "demo:app.tw221",
            "logical_identity": "demo.app.tw221",
            "columns": ["id", "value"],
            "descriptors": [
                {"name": "id", "type_name": "INTEGER"},
                {"name": "value", "type_name": "VARCHAR"},
            ],
        }
        start = sim.uniqid << 32
        with (
            _patch_cdc_decoder(),
            self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs,
        ):
            bridge.read_changes([capture], start, 5, 3)

        self.assertTrue(any(f"open transaction {old_tx}" in m for m in logs.output))
        # Now close old_tx so sample.safe_lsn > start, and run 3 uncovered reads.
        sim.commit_tx(old_tx)
        bridge._frontier_hold_tracker["last_logged"] = 0.0
        with (
            _patch_cdc_decoder(),
            self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs2,
        ):
            for _ in range(3):
                bridge.read_changes([capture], start, 5, 3)
        self.assertTrue(any("consecutive reads without covering" in m for m in logs2.output))

    def test_a_sample_time_left_beside_a_later_sample_proves_nothing(self):
        # A version that knows only frontier_begin and frontier_until replaces them with a
        # later sample and keeps the frontier_utc it was handed. Read as the later sample's
        # time, the earlier time took a commit made before that sample for proof the read
        # had passed it, and the restart moved to the sample's safe position over
        # transactions not yet delivered.
        base = _stream_offset(100)
        first = _with_frontier(base, FrontierSample(safe_lsn=200, upper_lsn=300, utc_time=1000))
        older_version = {
            k: v for k, v in first.items() if k not in {"frontier_begin", "frontier_until"}
        }
        older_version.update(frontier_begin="400", frontier_until="500")
        carried = _frontier_from_offset(older_version)
        self.assertEqual((carried.safe_lsn, carried.utc_time), (400, None))
        # A commit at 1050 (after the first sample, before the later one) proves nothing.
        safe, _ = _resolve_safe_restart(100, 350, 1050, None, [carried])
        self.assertEqual(safe, 100)
        # A time written without the sample it names is not trusted either.
        unbound = {**first, "frontier_utc": "1000"}
        self.assertIsNone(_frontier_from_offset(unbound).utc_time)

    def test_offset_frontier_round_trip_strips_redundant_or_malformed_values(self):
        base = _stream_offset(100)
        pending = FrontierSample(safe_lsn=200, upper_lsn=300, margin_pages=48)
        attached = _with_frontier(base, pending)
        self.assertEqual((attached["frontier_begin"], attached["frontier_until"]), ("200", "300"))
        self.assertEqual(attached["frontier_pages"], "48@200@300")
        self.assertEqual(_frontier_from_offset(attached), pending)
        # Once begin_lsn >= safe_lsn, frontier fields are stripped.
        caught = _with_frontier(
            {**attached, "begin_lsn": "200", "change_lsn": "200", "commit_lsn": "200"}, pending
        )
        self.assertNotIn("frontier_begin", caught)
        self.assertNotIn("frontier_until", caught)
        self.assertNotIn("frontier_pages", caught)
        # Malformed values are ignored safely.
        self.assertIsNone(
            _frontier_from_offset({**base, "frontier_begin": "bad", "frontier_until": "300"})
        )
        self.assertIsNone(
            _frontier_from_offset({**base, "frontier_begin": "400", "frontier_until": "300"})
        )
        # frontier_utc round-trips when present and is stripped when begin_lsn catches up.
        timed = FrontierSample(safe_lsn=200, upper_lsn=300, utc_time=1700, margin_pages=48)
        with_utc = _with_frontier(base, timed)
        self.assertEqual(with_utc["frontier_utc"], "1700@200")
        self.assertEqual(_frontier_from_offset(with_utc), timed)
        caught_utc = _with_frontier(
            {**with_utc, "begin_lsn": "200", "change_lsn": "200", "commit_lsn": "200"},
            FrontierSample(safe_lsn=200, upper_lsn=300, utc_time=1700),
        )
        self.assertNotIn("frontier_utc", caught_utc)
        # Wire view preserves (safe, upper, utc, margin) and stays compatible with 2-tuples.
        table = Table.parse(_table(name="tw221", primary_keys=()), "demo")
        view4 = informix_module._SharedCdcSnapshot(
            table, "f", 1, 500, [], True, None, pending_frontier=(200, 300, 1700, 1)
        )
        self.assertEqual(
            informix_module._unwire_view(informix_module._wire_view(view4)).pending_frontier,
            (200, 300, 1700, 1),
        )
        wired2 = dict(informix_module._wire_view(view4), pending_frontier=(200, 300))
        self.assertEqual(
            informix_module._unwire_view(wired2).pending_frontier, (200, 300, None, None)
        )
        self.assertEqual(
            _frontier_from_wire([200, 300, 1700, 1]),
            FrontierSample(200, 300, 1700, margin_pages=1),
        )
        self.assertEqual(_frontier_from_wire((200, 300)), FrontierSample(200, 300))
        self.assertIsNone(_frontier_from_wire((200,)))


class FrontierMarginTests(LakeflowContractCase):
    """How far past the sampled log position a read must reach before a restart moves."""

    CAPTURE = {
        "identity": "demo:app.tw221",
        "logical_identity": "demo.app.tw221",
        "columns": ["id", "value"],
        "descriptors": [
            {"name": "id", "type_name": "INTEGER"},
            {"name": "value", "type_name": "VARCHAR"},
        ],
    }

    def _bridge(self, *, page_bytes=2048, ansi=None, unbuffered_commits=False, buffered=False):
        sim = _RealInformixLogSimulator(logbuff_kb=1024)
        sim.log_page_bytes = page_bytes
        sim.buffered_log = buffered
        bridge = _SimulatorBridge(sim)
        bridge._is_ansi_database = ansi
        bridge._frontier_unbuffered_commits = unbuffered_commits
        bridge._frontier_database_name = "demo"
        return sim, bridge

    def test_the_buffer_margin_counts_the_logs_own_pages(self):
        # syslogs.used counts only the pages written to disk, so a COMMIT made before the
        # scan can sit in the three LOGBUFF buffers above it. Counted in 4 KB pages,
        # 3 x 1 MiB came to 768: on a log of 2 KB pages, Linux's default, half the buffers.
        # A page size that can't be read is taken as the smallest, for the widest margin.
        for page_bytes, expected in ((2048, 1536), (4096, 768), (None, 1536)):
            sim, bridge = self._bridge(page_bytes=page_bytes)
            sample = _sample_bridge_frontier(bridge)
            post = (sim.uniqid << 32) | (sim.used_pages() << 12)
            self.assertEqual(sample.margin_pages, expected, page_bytes)
            self.assertEqual(sample.upper_lsn, post + (expected << 12), page_bytes)

    def test_where_commits_reach_disk_the_bound_is_one_page_past_the_scan(self):
        # An unbuffered commit is on disk before its transaction ends, so no COMMIT made
        # before the scan lies past the page after it. An ANSI database can't buffer its
        # log; a non-ANSI one only on the connection's word, and where sysdatabases shows
        # it unbuffered, as SET BUFFERED LOG buffers one session's commits unseen.
        cases = (
            # (ANSI, cdc.unbuffered.commits, buffered per sysdatabases): margin pages
            ((True, False, False), 1),
            ((None, True, False), 1),
            ((False, True, False), 1),
            ((None, True, True), 1536),
            ((False, False, False), 1536),
            ((None, False, False), 1536),
        )
        for (ansi, vouched, buffered), expected in cases:
            sim, bridge = self._bridge(ansi=ansi, unbuffered_commits=vouched, buffered=buffered)
            with self.assertNoLogs(informix_modules.LOGGER, level="ERROR"):
                sample = _sample_bridge_frontier(bridge)
            post = (sim.uniqid << 32) | (sim.used_pages() << 12)
            self.assertEqual(sample.margin_pages, expected, (ansi, vouched, buffered))
            self.assertEqual(sample.upper_lsn, post + (expected << 12))
            # sysdatabases is asked only to back the option, before the scan's three steps.
            asked = sim.query_log.count("sysdatabases")
            self.assertEqual(asked, int(vouched and ansi is not True), (ansi, vouched))
            if asked:
                self.assertLess(
                    sim.query_log.index("sysdatabases"), sim.query_log.index("syslogs_b1")
                )

    def test_the_option_on_a_buffered_database_warns_once_and_keeps_the_buffer_margin(self):
        sim, bridge = self._bridge(unbuffered_commits=True, buffered=True)
        with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
            first = _sample_bridge_frontier(bridge)
            second = _sample_bridge_frontier(bridge)
        self.assertEqual((first.margin_pages, second.margin_pages), (1536, 1536))
        warnings = [line for line in logs.output if "cdc.unbuffered.commits" in line]
        self.assertEqual(len(warnings), 1)
        self.assertIn("buffered logging", warnings[0])
        self.assertEqual(sim.query_log.count("sysdatabases"), 1)

    def test_the_option_is_read_when_the_bridge_is_built_and_checked_with_the_connector(self):
        bridge = PurePythonInformixBridge(
            {
                "hostname": "h",
                "user": "u",
                "password": "p",
                "server": "s",
                "database": "TestDB",
                "cdc.unbuffered.commits": "yes",
            }
        )
        self.assertTrue(bridge._frontier_unbuffered_commits)
        # sysdatabases holds the name Informix folded to lower case.
        self.assertEqual(bridge._frontier_database_name, "testdb")
        with self.assertRaisesRegex(ValueError, "cdc.unbuffered.commits"):
            self.connector(FakeBridge(), **{"cdc.unbuffered.commits": "sometimes"})

    def test_a_quiet_table_passes_a_burst_once_the_reader_idles_a_page_beyond_it(self):
        # A table without changes after a burst of log writes is proven only by the log
        # reader's idle position. With the buffer margin it waits for 3 x LOGBUFF more log,
        # which a quiet log takes hours to write; where commits reach disk, a page does.
        for vouched, moves in ((True, True), (False, False)):
            sim, bridge = self._bridge(unbuffered_commits=vouched)
            start = sim.boundary_lsn()
            burst = sim.begin_tx()
            sim.write_uncaptured(burst, size=8 << 20)
            sim.commit_tx(burst)
            with _patch_cdc_decoder():
                bridge.read_changes([self.CAPTURE], start, 5, 256)
                self.assertEqual(bridge.last_safe_restart, start)
                sample = bridge.last_pending_frontier
                self.assertGreater(sample.safe_lsn, sim.txs[burst]["commit_lsn"] - (1 << 12))
                # A trickle of log writes elsewhere: two pages.
                trickle = sim.begin_tx()
                sim.write_uncaptured(trickle, size=2 * sim.PAGE)
                sim.commit_tx(trickle)
                bridge.cdc_pending_frontier = sample
                bridge.read_changes([self.CAPTURE], start, 5, 256)
            expected = sample.safe_lsn if moves else start
            self.assertEqual(bridge.last_safe_restart, expected, vouched)

    def test_a_bound_written_without_its_margin_is_widened_once_with_log_rollover(self):
        # Legacy offsets lacking frontier_pages (or with a stale/malformed frontier_pages)
        # are widened inside _prepare_frontiers using the live log's page size and file size
        # rather than raw LSN subtraction (which failed open at log rollover and wildly
        # overshot across log files).
        base = _stream_offset(100)
        # 1. Near end of 25,000-page log 604 on a 2 KB buffered log (margin=1536 -> add 768):
        # 24,968 + 768 wraps cleanly into log 605 page 736 (NOT 604:page 25,736!).
        safe_604 = (604 << 32) | (24200 << 12)
        upper_604 = (604 << 32) | (24968 << 12)
        carried = _frontier_from_offset(
            {**base, "frontier_begin": str(safe_604), "frontier_until": str(upper_604)}
        )
        self.assertIsNone(carried.margin_pages)
        pre = FrontierSample(
            safe_lsn=(605 << 32) | (10 << 12),
            upper_lsn=(605 << 32) | (1546 << 12),
            margin_pages=1536,
        )
        bridge_2k = types.SimpleNamespace(
            _frontier_log_page_bytes=2048, _frontier_min_log_size_pages=25000
        )
        widened, _ = _prepare_frontiers(carried, pre, bridge_2k)
        self.assertEqual(widened.upper_lsn, (605 << 32) | (736 << 12))
        self.assertEqual(widened.margin_pages, 0)

        # Written back, frontier_pages="0@safe@widened" prevents any second widening.
        reloaded = _frontier_from_offset(_with_frontier(base, widened))
        self.assertEqual(reloaded, widened)
        widened_again, _ = _prepare_frontiers(reloaded, pre, bridge_2k)
        self.assertEqual(widened_again, widened)

        # 2. Across log files (safe in 602, upper in 604): adds only 768 pages to 604,
        # never jumping two entire log files into 606!
        cross = _frontier_from_offset(
            {
                **base,
                "frontier_begin": str((602 << 32) | (100 << 12)),
                "frontier_until": str((604 << 32) | (200 << 12)),
            }
        )
        cross_widened, _ = _prepare_frontiers(cross, pre, bridge_2k)
        self.assertEqual(cross_widened.upper_lsn, (604 << 32) | (968 << 12))

        # 3. Replaced or malformed frontier_pages resets margin_pages to None -> widened once.
        replaced = {
            **_with_frontier(base, widened),
            "frontier_begin": str((604 << 32) | (100 << 12)),
            "frontier_until": str((604 << 32) | (200 << 12)),
        }
        self.assertIsNone(_frontier_from_offset(replaced).margin_pages)
        for malformed in ("1536", "x@1500@2000", "1@1500@2000@1", 1536):
            self.assertIsNone(
                _frontier_from_offset({**replaced, "frontier_pages": malformed}).margin_pages,
                malformed,
            )

        # 4. On a 4 KB log or 1-page unbuffered margin, legacy bound needs 0 extra pages.
        bridge_4k = types.SimpleNamespace(
            _frontier_log_page_bytes=4096, _frontier_min_log_size_pages=25000
        )
        pre_4k = FrontierSample(safe_lsn=1, upper_lsn=2, margin_pages=768)
        kept_4k, _ = _prepare_frontiers(carried, pre_4k, bridge_4k)
        self.assertEqual((kept_4k.upper_lsn, kept_4k.margin_pages), (upper_604, 0))

        # 5. Without a live pre_frontier (log sizes unknown), legacy un-margined bound fails closed.
        self.assertEqual(_prepare_frontiers(carried, None, bridge_2k), [])

        # 6. Legacy bound in a smaller earlier log file (5,000 pages) while current log is
        # 32,768 pages: queries server MIN(size) (5,000) and wraps 604:4900 + 768 -> 605:668!
        sim_mixed, bridge_mixed = self._bridge(page_bytes=2048)
        sim_mixed.LOG_SIZE_PAGES = 32768
        sim_mixed.min_log_size_pages = 5000
        sim_mixed.uniqid = 605
        sim_mixed.offset = 100 * sim_mixed.PAGE
        pre_mixed = _sample_bridge_frontier(bridge_mixed)
        legacy_small = _frontier_from_offset(
            {
                **base,
                "frontier_begin": str((604 << 32) | (4000 << 12)),
                "frontier_until": str((604 << 32) | (4900 << 12)),
            }
        )
        widened_mixed, _ = _prepare_frontiers(legacy_small, pre_mixed, bridge_mixed)
        self.assertEqual(widened_mixed.upper_lsn, (605 << 32) | (668 << 12))

        # 7. When MIN(size) is unknown (0), legacy widening fails closed instead of leaving
        # an un-wrapped LSN in log 604.
        bridge_no_size = types.SimpleNamespace(
            _frontier_log_page_bytes=2048, _frontier_min_log_size_pages=0
        )
        self.assertEqual(_prepare_frontiers(legacy_small, pre, bridge_no_size), [pre])

    def test_mixed_log_file_sizes_wrap_using_smallest_log_size(self):
        # Log 604 has 5000 pages (1 page left), log 605 has 1000 pages, extra = 1536:
        # must wrap past 605 into 606:page 535, not stay at 605:page 1535!
        wrapped = _advance_lsn_by_pages(604, 4999, 5000, 1536, next_size_pages=1000)
        self.assertEqual(wrapped >> 32, 606)
        self.assertEqual((wrapped & 0xFFFFFFFF) >> 12, 535)

    def test_transient_probe_error_retries_and_does_not_permanently_cache_fallback(self):
        # A transient transport drop on the first sysmaster probe must retry once and never
        # permanently cache _frontier_database_unbuffered=False or log warning 522.
        sim, bridge = self._bridge(page_bytes=2048, unbuffered_commits=True, buffered=False)
        failures = {"sysdatabases": 1}
        orig_execute = bridge.transport.execute

        def flaky_execute(sql, parameters=()):
            if "sysdatabases" in sql.lower() and failures["sysdatabases"] > 0:
                failures["sysdatabases"] -= 1
                raise SqliTransportError("transient reset")
            return orig_execute(sql, parameters)

        bridge.transport.execute = flaky_execute
        # First call hits 1 transient error, reconnects via _ensure_connected (restoring
        # working transport), and succeeds with 1-page margin and zero warnings!
        with self.assertNoLogs(informix_modules.LOGGER, level="WARNING"):
            sample = _sample_bridge_frontier(bridge)
        self.assertEqual(sample.margin_pages, 1)
        self.assertTrue(bridge._frontier_database_unbuffered)

        # If BOTH attempts fail transiently, fallback is used for this read ONLY (not cached).
        sim2, bridge2 = self._bridge(page_bytes=2048, unbuffered_commits=True, buffered=False)
        always_drop = mock.Mock(side_effect=OSError("network blip"))
        bridge2._ensure_connected = lambda: None
        bridge2.reset_transport = lambda: None
        bridge2.transport.execute = always_drop
        with self.assertNoLogs(informix_modules.LOGGER, level="WARNING"):
            self.assertEqual(informix_module._frontier_margin_pages(bridge2), 6144)
        self.assertIsNone(getattr(bridge2, "_frontier_database_unbuffered", None))
        self.assertIsNone(getattr(bridge2, "_frontier_logbuff_bytes", None))
        self.assertIsNone(getattr(bridge2, "_frontier_log_page_bytes", None))

    def test_shard_key_separates_cdc_unbuffered_commits_modes(self):
        # Two connections differing only in cdc.unbuffered.commits must not share a shard.
        c_safe = self.connector(
            FakeBridge(), shared_cdc=True, **{"cdc.unbuffered.commits": "false"}
        )
        c_unbuf = self.connector(
            FakeBridge(), shared_cdc=True, **{"cdc.unbuffered.commits": "true"}
        )
        table = c_safe._table("app.orders", {})
        cp = _stream_offset(100)
        seen_keys: list[tuple] = []

        def record_key(key, *args, **kwargs):
            seen_keys.append(key)
            return None

        with mock.patch.object(informix_module, "_host_shard_poll", side_effect=record_key):
            c_safe._shared_cdc_snapshot(table, cp, {}, False, c_safe._pipeline_scope())
            c_unbuf._shared_cdc_snapshot(table, cp, {}, False, c_unbuf._pipeline_scope())
        self.assertEqual(len(seen_keys), 2)
        self.assertNotEqual(seen_keys[0], seen_keys[1])

    def test_the_smallest_log_size_is_read_again_once_the_current_log_changes(self):
        # Log files can be added or dropped while a pipeline runs: a size kept for good would
        # miss a smaller file added later, so it is read again after each log switch, and so
        # is one that could not be read.
        sizes = [5000, 1000]
        calls = []

        class Transport:
            def execute(self, sql, parameters=()):
                calls.append(sql)
                return [{"min_size": sizes[len(calls) - 1]}]

        bridge = types.SimpleNamespace(transport=Transport(), _frontier_current_uniqid=604)
        self.assertEqual(_query_min_log_size_pages(bridge), 5000)
        self.assertEqual(_query_min_log_size_pages(bridge), 5000)
        self.assertEqual(len(calls), 1)
        bridge._frontier_current_uniqid = 605
        self.assertEqual(_query_min_log_size_pages(bridge), 1000)
        self.assertEqual(len(calls), 2)

        class Refusing:
            def execute(self, sql, parameters=()):
                calls.append(sql)
                raise SqliProtocolError("SQL error -272: no SELECT permission on syslogs")

        refused = types.SimpleNamespace(
            transport=Refusing(),
            _frontier_current_uniqid=604,
            reset_transport=lambda: None,
            _ensure_connected=lambda: None,
        )
        calls.clear()
        self.assertEqual(_query_min_log_size_pages(refused), 0)
        self.assertEqual(_query_min_log_size_pages(refused), 0)
        self.assertEqual(len(calls), 1)
        refused._frontier_current_uniqid = 605
        self.assertEqual(_query_min_log_size_pages(refused), 0)
        self.assertEqual(len(calls), 2)

    def test_lsn_gap_description_uses_actual_log_page_bytes(self):
        lo = (604 << 32) | (10 << 12)
        hi = (604 << 32) | (20 << 12)
        self.assertEqual(_lsn_gap_description(hi, lo, page_bytes=2048), (20480, "20480 bytes"))
        self.assertEqual(_lsn_gap_description(hi, lo, page_bytes=4096), (40960, "40960 bytes"))
        # Even when commits reach disk (1-page margin, no upfront syslogfil query), an open
        # tx holding safe_lsn back resolves the log's 2 KB page size for accurate gap bytes.
        sim, bridge = self._bridge(page_bytes=2048, ansi=True)
        tx = sim.begin_tx()
        sim.write_uncaptured(tx, size=10 * sim.PAGE)
        sample = _sample_bridge_frontier(bridge)
        self.assertIsNotNone(sample.oldest_open)
        self.assertEqual(bridge._frontier_log_page_bytes, 2048)
        self.assertEqual(sample.oldest_open[3], 10 * 2048)

    def test_a_carried_sample_keeps_its_margin_when_its_time_is_dropped(self):
        carried = FrontierSample(1000, 2000, utc_time=500, margin_pages=1)
        [kept] = _prepare_frontiers(carried, None, types.SimpleNamespace())
        self.assertEqual((kept.utc_time, kept.margin_pages), (None, 1))


class RealSimulatorContractTests(LakeflowContractCase):
    """End-to-end tests against _RealInformixLogSimulator (F1 + F2 + F3 + F4)."""

    def _build_interleaved_stream(
        self, sim: _RealInformixLogSimulator, count: int = 30, seed: int = 42
    ):
        """Generate overlapping transactions writing uncaptured tables before captured tw221.

        Guarantees multiple open transactions at every COMMIT and out-of-order BEGINs
        matching HCF's observed workload.
        """
        rng = random_module.Random(seed)
        expected_ids: list[int] = []
        active: list[tuple[int, int, int]] = []  # (tx_id, row_id, uncaptured_steps_left)
        next_row = 1
        while next_row <= count or active:
            while len(active) < 3 and next_row <= count:
                tx = sim.begin_tx()
                sim.write_uncaptured(tx, size=rng.randint(512, 4096))
                active.append((tx, next_row, rng.randint(1, 3)))
                next_row += 1
            idx = rng.randrange(len(active))
            tx, row_id, steps = active[idx]
            if steps > 0:
                sim.write_uncaptured(tx, size=rng.randint(256, 2048))
                active[idx] = (tx, row_id, steps - 1)
            else:
                active.pop(idx)
                sim.write_captured(tx, "demo:app.tw221", {"id": row_id, "value": f"v{row_id}"})
                sim.commit_tx(tx)
                expected_ids.append(row_id)
                if rng.random() < 0.25:
                    sim.advance_clock(1)
        return expected_ids

    def test_simulator_models_f1_out_of_order_begins_and_f2_activation_drop(self):
        # Verify the simulator itself reproduces F1 and F2 faithfully.
        sim = _RealInformixLogSimulator()
        tx_a = sim.begin_tx()
        sim.write_uncaptured(tx_a, size=1024)
        tx_b = sim.begin_tx()
        sim.write_captured(tx_b, "demo:app.tw221", {"id": 1, "value": "b"})
        sim.commit_tx(tx_b)
        sim.write_captured(tx_a, "demo:app.tw221", {"id": 2, "value": "a"})
        sim.commit_tx(tx_a)

        full = sim.stream_from(sim.uniqid << 32, {"demo:app.tw221"})
        begins = [(r["tx_id"], r["lsn"]) for r in full if r["op"] == "BEGIN"]
        # F1: B's BEGIN arrives BEFORE A's BEGIN even though A.begin_lsn < B.begin_lsn.
        self.assertEqual([t for t, _ in begins], [tx_b, tx_a])
        self.assertLess(begins[1][1], begins[0][1])

        # F2: activating 1 byte past A's BEGIN silently drops A while keeping B.
        past_a = sim.stream_from(sim.txs[tx_a]["begin_lsn"] + 1, {"demo:app.tw221"})
        self.assertEqual([r["row"]["id"] for r in past_a if r["op"] == "INSERT"], [1])

    def test_cut_at_every_commit_without_and_with_timeout_loses_zero_rows_direct_and_shared(self):
        for with_timeout in (False, True):
            with self.subTest(with_timeout=with_timeout):
                sim = _RealInformixLogSimulator(logbuff_kb=16, timeout_lag_bytes=4096)
                expected = self._build_interleaved_stream(
                    sim, count=24, seed=101 + int(with_timeout)
                )
                bridge = _SimulatorBridge(sim, chunk_size=1, emit_timeout=with_timeout)
                # Direct path: cdc.max.records=3 cuts at EVERY single COMMIT!
                options = {
                    "append.only.ingestion": "true",
                    "max.records.per.batch": "1000",
                    "cdc.max.records": "3",
                }
                connector = self.connector(bridge)
                start_lsn = sim.uniqid << 32
                checkpoint = {
                    **_stream_offset(start_lsn),
                    "schema_fingerprint": informix_module._schema_fingerprint(
                        Table.parse(bridge.tables[0], "demo")
                    ),
                }
                landed: list[int] = []
                current = checkpoint
                with _patch_cdc_decoder():
                    for _ in range(40):
                        rows, nxt = connector.read_table("app.tw221", current, dict(options))
                        rows = list(rows)
                        self.assertLessEqual(int(nxt["begin_lsn"]), int(nxt["change_lsn"]))
                        self.assertLessEqual(int(nxt["change_lsn"]), int(nxt["commit_lsn"]))
                        if nxt == current:
                            break
                        landed.extend(r["id"] for r in rows)
                        current = nxt
                self.assertEqual(landed, expected)

                # Shared shard path cutting at every COMMIT as well.
                shard_bridge = _SimulatorBridge(sim, chunk_size=1, emit_timeout=with_timeout)
                shard_connector = self.connector(
                    shard_bridge, shared_cdc=True, **{"cdc.shared.session": "process"}
                )
                table = shard_connector._table("app.tw221", dict(options))
                capture = _capture_descriptor(
                    table, informix_module._database_encoding(shard_connector.options)
                )
                identity = table.native_identity
                shard = _SharedCdcShard()
                shard.subscribe(
                    identity, table, capture, start_lsn, start_lsn, shard_connector._shard_owner
                )
                shard_landed: list[int] = []
                current = dict(checkpoint)
                with _patch_cdc_decoder():
                    for _ in range(40):
                        rs = shard.shared_restart
                        shard_bridge.cdc_read_after = shard.read_after([identity])
                        shard_bridge.cdc_pending_frontier = shard.pending_frontier
                        raw = shard_bridge.read_changes([capture], rs, 5, 3)
                        shard_bridge.cdc_read_after = None
                        shard_bridge.cdc_pending_frontier = None
                        shard.ingest(
                            raw,
                            {identity: table},
                            sim.uniqid << 32,
                            sim.current_lsn(),
                            rs,
                            {identity: capture},
                            after=shard.read_after([identity]),
                            safe_restart=shard_bridge.last_safe_restart,
                            pending_frontier=shard_bridge.last_pending_frontier,
                        )
                        with mock.patch.object(
                            informix_module, "_shared_cdc_shard", lambda *a, **k: shard
                        ):
                            rows, nxt = shard_connector.read_table(
                                "app.tw221", current, dict(options)
                            )
                        rows = list(rows)
                        self.assertLessEqual(int(nxt["begin_lsn"]), int(nxt["change_lsn"]))
                        self.assertLessEqual(int(nxt["change_lsn"]), int(nxt["commit_lsn"]))
                        if nxt == current and len(shard_landed) == len(expected):
                            break
                        shard_landed.extend(r["id"] for r in rows)
                        current = nxt
                self.assertEqual(shard_landed, expected)

    def test_timeout_with_long_uncaptured_tx_never_drops_its_later_captured_write(self):
        # Tx X opens at t=1000 and writes uncaptured tables for > cdc.timeout while tw221
        # receives a TIMEOUT under Trigger.AvailableNow (HCF's hourly mode). The triggered
        # idle landing advances commit_lsn, but MUST keep begin_lsn <= X's BEGIN so X is
        # never dropped under F1 + F2 when X writes tw221 and commits on the next update.
        sim = _RealInformixLogSimulator(logbuff_kb=16, timeout_lag_bytes=4096, utc_start=1000)
        bridge = _SimulatorBridge(sim, chunk_size=1, emit_timeout=True)
        options = {"append.only.ingestion": "true"}
        connector = self.connector(bridge)
        connector._trigger_available_now = True
        start_lsn = sim.boundary_lsn()
        checkpoint = {
            **_stream_offset(start_lsn),
            "schema_fingerprint": informix_module._schema_fingerprint(
                Table.parse(bridge.tables[0], "demo")
            ),
        }

        # Open tx X on uncaptured table; advance log & clock past cdc.timeout (5s).
        tx_x = sim.begin_tx()
        for _ in range(40):
            sim.write_uncaptured(tx_x, size=4096)
        sim.advance_clock(10)

        # Quiet AvailableNow poll hits TIMEOUT while X is open in systxptab.
        with _patch_cdc_decoder():
            rows1, cp1 = connector.read_table("app.tw221", checkpoint, dict(options))
        self.assertEqual(list(rows1), [])
        # Triggered idle landing moved commit_lsn past X's BEGIN, while begin_lsn stayed safe.
        self.assertGreater(int(cp1["commit_lsn"]), sim.txs[tx_x]["begin_lsn"])
        self.assertLessEqual(int(cp1["begin_lsn"]), sim.txs[tx_x]["begin_lsn"])

        # Now X writes to tw221 and commits; next hourly update MUST deliver X whole.
        sim.write_captured(tx_x, "demo:app.tw221", {"id": 99, "value": "late_x"})
        sim.commit_tx(tx_x)
        bridge2 = _SimulatorBridge(sim, chunk_size=1, emit_timeout=True)
        connector2 = self.connector(bridge2, registration_scope="update-2")
        connector2._trigger_available_now = True
        with _patch_cdc_decoder():
            rows2, cp2 = connector2.read_table("app.tw221", cp1, dict(options))
        self.assertEqual([r["id"] for r in rows2], [99])
        # Subsequent traffic past the saved frontier advances begin_lsn past start_lsn.
        sim.advance_clock(2)
        for _ in range(20):
            t = sim.begin_tx()
            sim.write_uncaptured(t, size=8192)
            sim.commit_tx(t)
        tx_y = sim.begin_tx()
        sim.write_captured(tx_y, "demo:app.tw221", {"id": 100, "value": "after_x"})
        sim.commit_tx(tx_y)
        bridge3 = _SimulatorBridge(sim, chunk_size=1, emit_timeout=True)
        connector3 = self.connector(bridge3, registration_scope="update-3")
        connector3._trigger_available_now = True
        with _patch_cdc_decoder():
            rows3, cp3 = connector3.read_table("app.tw221", cp2, dict(options))
        self.assertEqual([r["id"] for r in rows3], [100])
        self.assertGreater(int(cp3["begin_lsn"]), start_lsn)

    def test_all_three_restart_sites_fail_closed_on_timeout_without_safe_restart(self):
        # Finding #1: shard ingest, direct stream read, and index-scan follower must all
        # fail closed at the activation LSN when no safe_restart is provided, even on TIMEOUT.
        table = Table.parse(_table(name="tw221", primary_keys=()), "demo")
        identity = table.native_identity
        capture = _capture_descriptor(table)

        # 1. Shard ingest without safe_restart on TIMEOUT fails closed at read_start (100).
        shard = _SharedCdcShard()
        shard.subscribe(identity, table, capture, 100, 100)
        shard.ingest(
            [
                {"op": "BEGIN", "tx_id": 1, "lsn": 110},
                {"op": "INSERT", "tx_id": 1, "lsn": 111, "table": table.identity, "row": {"id": 1}},
                {"op": "COMMIT", "tx_id": 1, "lsn": 120},
                {"op": "TIMEOUT", "lsn": 150},
            ],
            {identity: table},
            1,
            150,
            100,
        )
        self.assertEqual(shard.shared_restart, 100)
        self.assertEqual(shard.snapshot(identity, 100).restart_floor, 100)

        # 2. Direct stream read with bridge returning safe_restart=None on TIMEOUT fails closed.
        class _NullSafeBridge(FakeBridge):
            explicit_safe_restart = None

        bridge = _NullSafeBridge()
        bridge.tables = [_table(name="tw221", primary_keys=())]
        bridge.now = 150
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 1, "lsn": 110},
            {"op": "INSERT", "tx_id": 1, "lsn": 111, "row": {"id": 1, "value": "a"}},
            {"op": "COMMIT", "tx_id": 1, "lsn": 120},
            {"op": "TIMEOUT", "lsn": 150},
        ]
        connector = self.connector(bridge)
        connector._trigger_available_now = True
        cp0 = {
            **_stream_offset(100),
            "schema_fingerprint": informix_module._schema_fingerprint(table),
        }
        rows, cp1 = connector.read_table("app.tw221", cp0, {"append.only.ingestion": "true"})
        self.assertEqual([r["id"] for r in rows], [1])
        self.assertEqual((cp1["commit_lsn"], cp1["begin_lsn"]), ("150", "100"))

        # 3. Index-scan helper fails closed at activation (100) on TIMEOUT without safe_restart.
        _, safe, _ = informix_module._index_scan_read_changes(
            bridge, bridge, capture, (100, 5, 150, 0), None
        )
        self.assertEqual(safe, 100)

    def test_quiet_table_advances_begin_lsn_via_sliding_frontier_across_available_now_runs(self):
        # Quiet table receives 0 captured writes while uncaptured traffic grows the log
        # (with 1 MB LOGBUFF lag and empty systxptab at poll time). Carrying the pending
        # frontier across AvailableNow runs lets Hour 2 advance begin_lsn via reached >= U_lsn.
        sim = _RealInformixLogSimulator(logbuff_kb=16, timeout_lag_bytes=16384, utc_start=1000)
        start_lsn = sim.boundary_lsn()
        bridge1 = _SimulatorBridge(sim, chunk_size=1, emit_timeout=True)
        options = {"append.only.ingestion": "true"}
        c1 = self.connector(bridge1)
        c1._trigger_available_now = True
        cp0 = {
            **_stream_offset(start_lsn),
            "schema_fingerprint": informix_module._schema_fingerprint(
                Table.parse(bridge1.tables[0], "demo")
            ),
        }

        # Hour 1: uncaptured traffic moves the log forward; tw221 has 0 writes.
        for _ in range(10):
            t = sim.begin_tx()
            sim.write_uncaptured(t, size=8192)
            sim.commit_tx(t)
        with _patch_cdc_decoder():
            rows1, cp1 = c1.read_table("app.tw221", cp0, dict(options))
        self.assertEqual(list(rows1), [])
        # Hour 1 could not clear its own upper_lsn yet -> begin_lsn stayed safe at start_lsn,
        # commit_lsn quiet-advanced, and pending frontier was saved on the offset.
        self.assertEqual(int(cp1["begin_lsn"]), start_lsn)
        self.assertGreater(int(cp1["commit_lsn"]), start_lsn)
        self.assertIn("frontier_begin", cp1)
        self.assertIn("frontier_until", cp1)

        # Hour 2 (fresh driver): uncaptured traffic moves log well past Hour 1's frontier_until.
        for _ in range(30):
            t = sim.begin_tx()
            sim.write_uncaptured(t, size=8192)
            sim.commit_tx(t)
        bridge2 = _SimulatorBridge(sim, chunk_size=1, emit_timeout=True)
        c2 = self.connector(bridge2)
        c2._trigger_available_now = True
        with _patch_cdc_decoder():
            rows2, cp2 = c2.read_table("app.tw221", cp1, dict(options))
        self.assertEqual(list(rows2), [])
        # Hour 2 cleared Hour 1's frontier purely by LSN (0 commits, empty systxptab)!
        self.assertEqual(int(cp2["begin_lsn"]), int(cp1["frontier_begin"]))
        self.assertGreater(int(cp2["begin_lsn"]), start_lsn)

    def test_cdc_hold_timeout_below_activation_never_advances_restart(self):
        # Demo1 hold: TIMEOUT reports a stale checkpoint below activation. Must be rejected.
        sim = _RealInformixLogSimulator(logbuff_kb=16, utc_start=1000)
        stale_checkpoint = sim.boundary_lsn()
        for _ in range(20):
            t = sim.begin_tx()
            sim.write_uncaptured(t, size=4096)
            sim.commit_tx(t)
        start_lsn = sim.boundary_lsn()
        tx = sim.begin_tx()
        sim.write_captured(tx, "demo:app.tw221", {"id": 1, "value": "held"})
        sim.commit_tx(tx)
        sim.hold_lsn = stale_checkpoint

        bridge = _SimulatorBridge(sim, chunk_size=1, emit_timeout=True)
        capture = {
            "identity": "demo:app.tw221",
            "logical_identity": "demo.app.tw221",
            "columns": ["id", "value"],
            "descriptors": [
                {"name": "id", "type_name": "INTEGER"},
                {"name": "value", "type_name": "VARCHAR"},
            ],
        }
        with _patch_cdc_decoder():
            bridge.read_changes([capture], start_lsn, 5, 256)
        self.assertEqual(bridge.last_safe_restart, start_lsn)

    def test_persistent_shard_session_streams_backlog_in_one_activation(self):
        # A 150-transaction interleaved backlog with max_records=15 would take ~30
        # re-activations (O(N^2)) without persistent streaming. With on_chunk, the shard
        # daemon activates ONCE and streams the entire backlog in linear O(N) time.
        sim = _RealInformixLogSimulator(logbuff_kb=16, utc_start=1000)
        expected = self._build_interleaved_stream(sim, count=150, seed=77)
        start_lsn = sim.uniqid << 32
        bridge = _SimulatorBridge(sim, chunk_size=6, emit_timeout=True)
        connector = self.connector(bridge, shared_cdc=True, **{"cdc.shared.session": "process"})
        options = {"append.only.ingestion": "true", "cdc.max.records": "15"}
        table = connector._table("app.tw221", dict(options))
        capture = _capture_descriptor(table, informix_module._database_encoding(connector.options))
        identity = table.native_identity
        shard = _SharedCdcShard()
        shard.configure(
            reader_factory=lambda: connector,
            timeout_seconds=1,
            max_records=15,
            buffer_cap=200000,
            subscriber_ttl=60.0,
        )
        shard.subscribe(identity, table, capture, start_lsn, start_lsn, connector._shard_owner)

        # Once the open session catches up to live traffic written after activation,
        # simulate one live commit after activation so the frontier clears cleanly.
        orig_execute = bridge.transport.execute

        def _execute_with_live_tail(sql, parameters=()):
            res = orig_execute(sql, parameters)
            if "cdc_activatesess" in sql.lower() and len(sim.activations) == 1:
                sim.advance_clock(2)
                live_tx = sim.begin_tx()
                sim.write_captured(live_tx, "demo:app.tw221", {"id": 999, "value": "live"})
                sim.commit_tx(live_tx)
                expected.append(999)
                recs = sim.stream_from(
                    int(parameters[1]), bridge.transport._captured, include_timeout=True
                )
                bridge.transport._queue = [recs[i : i + 6] for i in range(0, len(recs), 6)]
            return res

        bridge.transport.execute = _execute_with_live_tail
        with _patch_cdc_decoder():
            thread = threading.Thread(target=_run_shared_cdc_shard, args=(shard,), daemon=True)
            thread.start()
            try:
                deadline = time.monotonic() + 10.0
                while time.monotonic() < deadline:
                    view = shard.snapshot(identity, start_lsn)
                    if view is not None and view.caught_up and len(view.committed) == len(expected):
                        break
                    time.sleep(0.02)
            finally:
                shard.close()
                thread.join(timeout=5.0)

        # Exactly ONE cdc_activatesess call streamed all 151 interleaved transactions!
        self.assertEqual(len(sim.activations), 1)
        self.assertEqual(sim.activations[0], start_lsn)
        landed = [
            rec["row"]["id"] for tx in view.committed for rec in tx.records if rec["op"] == "INSERT"
        ]
        self.assertEqual(landed, expected)
        # Once caught up to the frontier, shard read_position safely advanced past start_lsn.
        self.assertGreater(view.restart_floor, start_lsn)

    def test_non_idle_upsert_seeds_expired_delete_reader_at_upserts_begin_lsn(self):
        # Covers the non-idle delete-seed path: when the upsert batch ends without TIMEOUT,
        # begin_lsn stays below commit_lsn and an expired delete reader seeds at begin_lsn.
        bridge = FakeBridge()
        bridge.minimum, bridge.now = 91, 150
        reader = self._floor_updates(bridge)
        checkpoint = _stream_offset(90)
        checkpoint["pipeline_scope"] = f"{uuid.UUID(int=21)}_@_{uuid.UUID(int=1)}"
        options = {"snapshot.mode": "auto_snapshot", "snapshot.page.size": "1"}
        upsert = dict(checkpoint)
        for _ in range(6):
            _, upsert = reader(2).read_table("app.orders", upsert, dict(options))
        bridge.now = 170
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 161},
            {"op": "INSERT", "tx_id": 7, "lsn": 162, "row": {"id": 9, "value": "i"}},
            {"op": "COMMIT", "tx_id": 7, "lsn": 165},
        ]
        _, upsert = reader(3).read_table("app.orders", upsert, dict(options))
        self.assertEqual((upsert["commit_lsn"], upsert["begin_lsn"]), ("165", "150"))
        bridge.minimum, bridge.now, bridge.changes = 150, 180, []
        later = reader(4, "continue")
        later.read_table("app.orders", upsert, dict(options))
        _, seed = later.read_table_deletes("app.orders", dict(checkpoint), dict(options))
        self.assertEqual(seed["commit_lsn"], "150")

    def test_carried_frontier_utc_clears_across_available_now_runs_below_3x_logbuff(self):
        # Regression for demo1 cycle 2: LOGBUFF=1024 KiB -> 3*LOGBUFF=3 MiB, while traffic
        # between AvailableNow updates writes < 3 MiB. Saving frontier_utc on the offset
        # AND seeding it into a fresh shard lets Update 2 advance begin_lsn via
        # commit_time >= frontier_utc + 1 on BOTH direct and shared-shard paths.
        sim = _RealInformixLogSimulator(logbuff_kb=1024, timeout_lag_bytes=4096, utc_start=1000)
        start_lsn = sim.boundary_lsn()
        # Move the log 200 KB ahead before Update 1 so Update 1's frontier_begin > start_lsn.
        for _ in range(5):
            t = sim.begin_tx()
            sim.write_uncaptured(t, size=40960)
            sim.commit_tx(t)

        options = {"append.only.ingestion": "true"}
        table = Table.parse(_table(name="tw221", primary_keys=()), "demo")
        cp0 = {
            **_stream_offset(start_lsn),
            "schema_fingerprint": informix_module._schema_fingerprint(table),
        }

        # Update 1 at t=1000: quiet poll saves frontier_begin, frontier_until, frontier_utc=1000.
        bridge1 = _SimulatorBridge(sim, chunk_size=1, emit_timeout=True)
        c1 = self.connector(bridge1, registration_scope="avail-1")
        c1._trigger_available_now = True
        with _patch_cdc_decoder():
            rows1, cp1 = c1.read_table("app.tw221", cp0, dict(options))
        self.assertEqual(list(rows1), [])
        self.assertEqual(int(cp1["begin_lsn"]), start_lsn)
        self.assertEqual(cp1["frontier_utc"], f"1000@{cp1['frontier_begin']}")

        # Between updates (t=1060): 1 tiny commit (~200 bytes << 3 MiB), then clock -> 1100.
        sim.advance_clock(60)
        tx_between = sim.begin_tx()
        sim.write_captured(tx_between, "demo:app.tw221", {"id": 42, "value": "between"})
        sim.commit_tx(tx_between)
        sim.advance_clock(40)  # now t=1100 (> commit_time 1060)
        self.assertLess(sim.current_lsn(), int(cp1["frontier_until"]))

        # Direct path on Update 2: clears cp1's frontier via commit_time 1060 >= 1001.
        bridge2 = _SimulatorBridge(sim, chunk_size=1, emit_timeout=True)
        c2 = self.connector(bridge2, registration_scope="avail-2-direct")
        c2._trigger_available_now = True
        with _patch_cdc_decoder():
            rows2, cp2 = c2.read_table("app.tw221", cp1, dict(options))
        self.assertEqual([r["id"] for r in rows2], [42])
        self.assertEqual(int(cp2["begin_lsn"]), int(cp1["frontier_begin"]))
        self.assertGreater(int(cp2["begin_lsn"]), start_lsn)

        # Fresh shared shard on Update 2 (process + wired view): inherits cp1's frontier
        # through subscribe/poll and clears it for BOTH active tw221 AND a quiet sibling!
        shard_bridge = _SimulatorBridge(sim, chunk_size=4, emit_timeout=True)
        shard_bridge.tables = [
            _table(name="tw221", primary_keys=()),
            _table(name="tw316", primary_keys=()),
        ]
        shard_conn = self.connector(
            shard_bridge,
            shared_cdc=True,
            registration_scope="avail-2-shard",
            **{"cdc.shared.session": "process"},
        )
        shard_conn._trigger_available_now = True
        t_active = shard_conn._table("app.tw221", dict(options))
        t_quiet = shard_conn._table("app.tw316", dict(options))
        cap_active = _capture_descriptor(t_active)
        cap_quiet = _capture_descriptor(t_quiet)
        shard = _SharedCdcShard()
        shard.configure(
            reader_factory=lambda: shard_conn,
            timeout_seconds=1,
            max_records=64,
            buffer_cap=200000,
            subscriber_ttl=60.0,
        )
        carried = informix_module._checkpoint_frontier_tuple(cp1)
        shard.subscribe(
            t_active.native_identity,
            t_active,
            cap_active,
            int(cp1["commit_lsn"]),
            int(cp1["begin_lsn"]),
            shard_conn._shard_owner,
            pending_frontier=carried,
        )
        shard.subscribe(
            t_quiet.native_identity,
            t_quiet,
            cap_quiet,
            int(cp1["commit_lsn"]),
            int(cp1["begin_lsn"]),
            shard_conn._shard_owner,
            pending_frontier=carried,
        )
        with _patch_cdc_decoder():
            thread = threading.Thread(target=_run_shared_cdc_shard, args=(shard,), daemon=True)
            thread.start()
            try:
                deadline = time.monotonic() + 10.0
                while time.monotonic() < deadline:
                    v_active = shard.snapshot(t_active.native_identity, int(cp1["commit_lsn"]))
                    v_quiet = shard.snapshot(t_quiet.native_identity, int(cp1["commit_lsn"]))
                    if v_active is not None and v_quiet is not None and v_active.caught_up:
                        break
                    time.sleep(0.02)
            finally:
                shard.close()
                thread.join(timeout=5.0)
        # Both active and quiet sibling views advanced restart_floor to cp1's frontier_begin!
        self.assertEqual(v_active.restart_floor, int(cp1["frontier_begin"]))
        self.assertEqual(v_quiet.restart_floor, int(cp1["frontier_begin"]))

    def test_cross_update_backward_clock_step_disables_carried_frontier_utc_witness(self):
        # If the server clock stepped backwards between updates (live_utc < frontier_utc),
        # the carried frontier's utc_time witness is disabled while pure-LSN upper_lsn stays.
        sim = _RealInformixLogSimulator(logbuff_kb=1024, timeout_lag_bytes=4096, utc_start=2000)
        start_lsn = sim.boundary_lsn()
        for _ in range(5):
            t = sim.begin_tx()
            sim.write_uncaptured(t, size=40960)
            sim.commit_tx(t)
        table = Table.parse(_table(name="tw221", primary_keys=()), "demo")
        options = {"append.only.ingestion": "true"}
        cp0 = {
            **_stream_offset(start_lsn),
            "schema_fingerprint": informix_module._schema_fingerprint(table),
        }
        # Update 1 at t=2000 saves frontier_utc=2000.
        bridge1 = _SimulatorBridge(sim, chunk_size=1, emit_timeout=True)
        c1 = self.connector(bridge1, registration_scope="clock-1")
        c1._trigger_available_now = True
        with _patch_cdc_decoder():
            _, cp1 = c1.read_table("app.tw221", cp0, dict(options))
        self.assertEqual(cp1["frontier_utc"], f"2000@{cp1['frontier_begin']}")

        # A commit arrives at t=2005, then NTP steps server clock backwards to t=1990!
        sim.utc_now = 2005
        tx = sim.begin_tx()
        sim.write_captured(tx, "demo:app.tw221", {"id": 7, "value": "skew"})
        sim.commit_tx(tx)
        sim.utc_now = 1990

        bridge2 = _SimulatorBridge(sim, chunk_size=1, emit_timeout=True)
        c2 = self.connector(bridge2, registration_scope="clock-2")
        c2._trigger_available_now = True
        with _patch_cdc_decoder():
            rows2, cp2 = c2.read_table("app.tw221", cp1, dict(options))
        self.assertEqual([r["id"] for r in rows2], [7])
        # Clock regressed (1990 < 2000) and log < frontier_until -> begin_lsn stays fail-closed!
        self.assertEqual(int(cp2["begin_lsn"]), start_lsn)
