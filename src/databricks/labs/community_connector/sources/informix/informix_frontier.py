"""Server-wide CDC frontier sampling, fail-closed restart capping, and streaming helpers."""

from __future__ import annotations

import dataclasses
import hashlib
import logging
import time
from dataclasses import dataclass
from typing import Any

from databricks.labs.community_connector.sources.informix.informix_options import (
    _CDC_RECONNECT_BASE_SECONDS,
    _CDC_RECONNECT_MAX_RETRIES,
    _CDC_RECONNECT_MAX_SECONDS,
    _DEFAULT_CDC_MAX_RECORDS,
    _INDEX_SCAN_POLL_RECORDS,
    _INDEX_SCAN_POLL_SECONDS,
    _m,
)
from databricks.labs.community_connector.sources.informix.sqli_codec import (
    SqliProtocolError,
    SqliTransportError,
    reconnectable_error,
)

# Informix maintains 3 in-memory logical log buffers, each LOGBUFF KiB. syslogs.used counts
# only the pages written to disk (probed on 14.10: a transaction holding 150 pages in the
# buffer left it where it was, and its commit moved it to the COMMIT's page + 1), so a COMMIT
# written before the systxptab scan can sit up to 3 * LOGBUFF above the post-scan position.
# Advancing that position by 3 * LOGBUFF, counted in the log's own pages, bounds it.
_INFORMIX_LOG_BUFFER_COUNT = 3
_DEFAULT_LOGBUFF_BYTES = 4 << 20  # 4 MiB conservative fallback if sysconfig is unreadable
# An LSN holds a log page number above its low 12 bits, whatever the page size.
_LOG_PAGE_SIZE = 4096
_LOG_PAGE_SHIFT = 12
# Informix's smallest page size. A log whose page size can't be read is taken to use it: the
# buffers then span the most pages, so the margin is the widest.
_FALLBACK_LOG_PAGE_BYTES = 2048
# Where every commit reaches disk before its transaction ends, one page past the post-scan
# position bounds each COMMIT written before the scan (see _commits_reach_disk).
_ON_DISK_COMMIT_MARGIN_PAGES = 1
# The connection option that vouches no session buffers a non-ANSI database's commits.
_UNBUFFERED_COMMITS_OPTION = "cdc.unbuffered.commits"
_FRONTIER_HOLD_LOG_INTERVAL_SECONDS = 60.0
_FRONTIER_UNCOVERED_LOG_THRESHOLD = 3
_FRONTIER_HOLD_AGE_SECONDS = 60
_FRONTIER_HOLD_MIN_BYTES = 1 << 20
_NON_DATA_FRONTIER_OPS = frozenset({"BEGIN", "METADATA", "TIMEOUT"})


def _row_field(row: Any, key: str, index: int) -> Any:
    if isinstance(row, dict):
        return row.get(key)
    return row[index]


@dataclass(frozen=True)
class FrontierSample:
    # Docstring: One pre-activation server-wide frontier sample.
    #
    # Sampled in strict order:
    #   1. b1 = boundary_lsn() (start of current log page before systxptab)
    #   2. O  = open BEGIN LSNs from sysmaster:systxptab WHERE logbeg > 0
    #   3. (uniqid, used, size, utc_now) from sysmaster:syslogs WHERE is_current = 1
    #
    # Every transaction on the server with BEGIN < safe_lsn (= min(b1, min O)) began
    # before step 1 and was no longer open during step 2, so it finished before step 3.
    # Therefore its COMMIT LSN is strictly < upper_lsn (and its commit time <= utc_time).
    # Once the CDC reader reaches >= upper_lsn (via any delivered non-BEGIN record or a
    # TIMEOUT position) or delivers a COMMIT with timestamp >= utc_time + 1, advancing a
    # restart position up to safe_lsn is provably safe under Informix's BEGIN delivery
    # and activation semantics.

    safe_lsn: int
    upper_lsn: int
    utc_time: int | None = None
    # (txid, begin_lsn, begintime_or_None, bytes_behind_b1) when an open tx pinned safe_lsn.
    oldest_open: tuple[int, int, int | None, int] | None = None
    # Log pages upper_lsn lies past the post-scan position: _ON_DISK_COMMIT_MARGIN_PAGES
    # where commits reach disk before their transaction ends, else 3 * LOGBUFF in the log's
    # pages. 0 marks a bound read from an offset that named no margin, widened as it was read
    # (_frontier_from_offset); None one whose margin is not known, which an offset then
    # carries as such and the next read widens.
    margin_pages: int | None = None


@dataclass(frozen=True)
class CdcReadResult:
    # Docstring: Records plus proven safe restart and pending frontier returned by a read.
    #
    # Returning these alongside ``records`` avoids relying on mutable bridge attributes
    # across concurrent or nested callers.

    records: list[dict[str, Any]]
    safe_restart: int | None = None
    pending_frontier: FrontierSample | None = None


def _fail_closed_safe_restart(safe_restart: int | None, activation_lsn: int) -> int:
    # Docstring: Never fail open when a read provides no proven safe restart.

    return activation_lsn if safe_restart is None else safe_restart


def _advance_lsn_by_bytes(
    uniqid: int,
    used_pages: int,
    size_pages: int,
    extra_bytes: int,
    page_size: int = _LOG_PAGE_SIZE,
) -> int:
    # Docstring: Return an LSN at or above ``_log_lsn(uniqid, used_pages)`` plus
    # ``extra_bytes``, wrapping cleanly into subsequent log file(s) when ``size_pages`` is
    # known and positive.

    extra_pages = (max(int(extra_bytes), 0) + page_size - 1) // page_size
    return _advance_lsn_by_pages(uniqid, used_pages, size_pages, extra_pages)


def _advance_lsn_by_pages(
    uniqid: int,
    used_pages: int,
    size_pages: int,
    extra_pages: int,
    *,
    next_size_pages: int | None = None,
) -> int:
    # Docstring: The LSN of the page ``extra_pages`` past page ``used_pages`` of log
    # ``uniqid``, wrapping into the following log file(s) when ``size_pages`` is known.
    # ``next_size_pages`` bounds subsequent log files when log file sizes differ.

    total_pages = max(int(used_pages), 0) + max(int(extra_pages), 0)
    if 0 < size_pages < total_pages:
        rem = total_pages - size_pages
        step = (
            next_size_pages if (next_size_pages is not None and next_size_pages > 0) else size_pages
        )
        extra_files, rem_pages = divmod(rem - 1, step)
        return ((int(uniqid) + 1 + extra_files) << 32) + ((rem_pages + 1) << _LOG_PAGE_SHIFT)
    return (int(uniqid) << 32) + (total_pages << _LOG_PAGE_SHIFT)


def _lsn_gap_description(
    higher: int, lower: int, page_bytes: int = _LOG_PAGE_SIZE
) -> tuple[int, str]:
    # Docstring: Approximate gap between two LSNs as ``(bytes_estimate, human_label)``,
    # converting page-number deltas with the log's own ``page_bytes``.

    if higher <= lower:
        return 0, "0 bytes"
    hi_file, hi_off = higher >> 32, higher & 0xFFFFFFFF
    lo_file, lo_off = lower >> 32, lower & 0xFFFFFFFF
    if hi_file == lo_file:
        gap = max(
            0,
            ((hi_off >> _LOG_PAGE_SHIFT) - (lo_off >> _LOG_PAGE_SHIFT)) * page_bytes
            + (hi_off & 0xFFF)
            - (lo_off & 0xFFF),
        )
        return gap, f"{gap} bytes"
    files = hi_file - lo_file
    return files << 26, f"{files} logical log file(s)"


def _cap_restart(candidate: int | None, safe_restart: int | None) -> int | None:
    # Docstring: Lower ``candidate`` to ``safe_restart`` when both are present.

    if candidate is None:
        return safe_restart
    if safe_restart is None:
        return candidate
    return min(candidate, safe_restart)


def _frontier_covered_stats(
    sample: FrontierSample,
    max_non_begin_lsn: int,
    max_commit_time: int | None,
    reached: int | None,
    *,
    clock_ok: bool = True,
) -> bool:
    # Docstring: Whether the read proved it scanned past ``sample``.
    #
    # Pure-LSN check (zero clock dependency): a TIMEOUT position ``reached`` or any
    # delivered non-BEGIN record at or above ``sample.upper_lsn`` proves every transaction
    # that finished before ``sample`` was already scanned in log order. Fast-path for
    # active low-volume servers: a delivered COMMIT with server timestamp >= utc_time + 1
    # proves the same when the server clock has not stepped backwards.

    if reached is not None and reached >= sample.upper_lsn:
        return True
    if max_non_begin_lsn >= sample.upper_lsn:
        return True
    if (
        clock_ok
        and sample.utc_time is not None
        and max_commit_time is not None
        and max_commit_time >= sample.utc_time + 1
    ):
        return True
    return False


def _scan_record_progress(records) -> tuple[int, int | None, int | None]:
    # Docstring: Extract ``(max_non_begin_lsn, max_commit_time, reached)`` from raw records.

    max_non_begin = 0
    max_commit_time: int | None = None
    reached: int | None = None
    for record in records:
        op = record.get("op")
        if op == "TIMEOUT" and "lsn" in record:
            reached = int(record["lsn"])
            continue
        if op not in _NON_DATA_FRONTIER_OPS and "lsn" in record:
            max_non_begin = max(max_non_begin, int(record["lsn"]))
        if op == "COMMIT" and record.get("timestamp") is not None:
            commit_time = int(record["timestamp"])
            if max_commit_time is None or commit_time > max_commit_time:
                max_commit_time = commit_time
    return max_non_begin, max_commit_time, reached


def _resolve_safe_restart(
    start_lsn: int,
    max_non_begin_lsn: int,
    max_commit_time: int | None,
    reached: int | None,
    frontiers,
    *,
    clock_ok: bool = True,
) -> tuple[int, FrontierSample | None]:
    # Docstring: Compute ``(safe_restart, next_pending_frontier)`` from candidate frontiers.
    #
    # ``safe_restart`` starts at ``start_lsn`` and advances to the highest ``safe_lsn`` of
    # any frontier proven covered by this read. Among uncovered frontiers whose ``safe_lsn``
    # lies strictly above ``safe_restart``, keep the one with the smallest ``upper_lsn`` so
    # slow-growing logs clear an established target instead of shifting the goalposts every
    # poll.

    best_safe = start_lsn
    uncovered: list[FrontierSample] = []
    for sample in frontiers:
        if sample is None:
            continue
        if _frontier_covered_stats(
            sample, max_non_begin_lsn, max_commit_time, reached, clock_ok=clock_ok
        ):
            best_safe = max(best_safe, sample.safe_lsn)
        else:
            uncovered.append(sample)
    candidates = [sample for sample in uncovered if sample.safe_lsn > best_safe]
    next_pending = min(candidates, key=lambda item: item.upper_lsn, default=None)
    return best_safe, next_pending


def _parse_frontier_lsn(raw: Any) -> int | None:
    if isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw if raw >= 0 else None
    if isinstance(raw, str) and raw.isascii() and raw.isdigit():
        return int(raw)
    return None


def _frontier_from_offset(offset: dict[str, Any]) -> FrontierSample | None:
    # Docstring: Reconstruct an advisory pending frontier carried on a checkpoint offset.
    #
    # An offset written before ``frontier_pages`` existed (or whose ``frontier_pages`` does
    # not match its ``frontier_begin``/``frontier_until``) keeps ``margin_pages=None`` so
    # ``_prepare_frontiers`` widens its bound cleanly using the live log's page and file
    # sizes rather than raw LSN subtraction.

    safe_lsn = _parse_frontier_lsn(offset.get("frontier_begin"))
    upper_lsn = _parse_frontier_lsn(offset.get("frontier_until"))
    if safe_lsn is None or upper_lsn is None or safe_lsn > upper_lsn:
        return None
    margin = _bound_frontier_pages(offset.get("frontier_pages"), safe_lsn, upper_lsn)
    return FrontierSample(
        safe_lsn=safe_lsn,
        upper_lsn=upper_lsn,
        utc_time=_bound_frontier_utc(offset.get("frontier_utc"), safe_lsn),
        margin_pages=margin,
    )


def _bound_frontier_pages(raw: Any, safe_lsn: int, upper_lsn: int) -> int | None:
    # Docstring: The margin an offset names for its pending frontier, or None.
    #
    # Written as "<pages>@<frontier_begin>@<frontier_until>", it names the bound it was
    # written with, so one a version that doesn't write it left beside a later bound (see
    # _bound_frontier_utc) names nothing.

    if not isinstance(raw, str):
        return None
    parts = raw.split("@")
    if len(parts) != 3:
        return None
    pages, named_safe, named_upper = (_parse_frontier_lsn(part) for part in parts)
    if pages is None or named_safe != safe_lsn or named_upper != upper_lsn:
        return None
    return pages


def _bound_frontier_utc(raw: Any, safe_lsn: int) -> int | None:
    # Docstring: The sample time an offset carries for its pending frontier, or None.
    #
    # Written as "<utc>@<frontier_begin>", the time names the sample it was taken with. A
    # version that knows only frontier_begin and frontier_until replaces those with a later
    # sample and leaves this field as it was: read as that sample's time, an earlier time
    # took a commit made before the sample for proof the read had passed it, and the
    # restart moved over a transaction not yet delivered. A time naming another sample, or
    # written without one, is ignored, so the frontier is proven by LSN alone.

    if not isinstance(raw, str):
        return None
    utc, separator, named = raw.partition("@")
    if not separator or _parse_frontier_lsn(named) != safe_lsn:
        return None
    return _parse_frontier_lsn(utc)


def _frontier_wire_tuple(
    sample: FrontierSample | None,
) -> tuple[int, int, int | None, int | None] | None:
    # Docstring: Plain wire-safe tuple ``(safe_lsn, upper_lsn, utc_time, margin_pages)`` for
    # shard views/IPC.

    if sample is None:
        return None
    return (sample.safe_lsn, sample.upper_lsn, sample.utc_time, sample.margin_pages)


def _frontier_from_wire(raw: Any) -> FrontierSample | None:
    # Docstring: The sample a wire tuple carries: ``(safe_lsn, upper_lsn)``, then optionally
    # ``utc_time`` and ``margin_pages``.

    if not isinstance(raw, (tuple, list)) or len(raw) < 2:
        return None
    utc = None if len(raw) < 3 or raw[2] is None else int(raw[2])
    margin = None if len(raw) < 4 or raw[3] is None else int(raw[3])
    return FrontierSample(int(raw[0]), int(raw[1]), utc, margin_pages=margin)


def _checkpoint_frontier_tuple(
    checkpoint: dict[str, Any],
) -> tuple[int, int, int | None, int | None] | None:
    # Docstring: Extract a checkpoint's carried frontier as a wire-safe tuple, or None.

    return _frontier_wire_tuple(_frontier_from_offset(checkpoint))


def _with_frontier(offset: dict[str, Any], pending: FrontierSample | None) -> dict[str, Any]:
    # Docstring: Attach or strip advisory pending-frontier fields on a moving offset.

    cleaned = {
        k: v
        for k, v in offset.items()
        if k not in {"frontier_begin", "frontier_until", "frontier_utc", "frontier_pages"}
    }
    if pending is None:
        return cleaned
    try:
        begin_lsn = int(cleaned["begin_lsn"])
    except (KeyError, TypeError, ValueError):
        return cleaned
    if pending.safe_lsn <= begin_lsn:
        return cleaned
    cleaned["frontier_begin"] = str(pending.safe_lsn)
    cleaned["frontier_until"] = str(pending.upper_lsn)
    if pending.utc_time is not None:
        cleaned["frontier_utc"] = f"{pending.utc_time}@{pending.safe_lsn}"
    if pending.margin_pages is not None:
        cleaned["frontier_pages"] = f"{pending.margin_pages}@{pending.safe_lsn}@{pending.upper_lsn}"
    return cleaned


def _widen_legacy_frontier(
    sample: FrontierSample,
    pre_frontier: FrontierSample | None,
    bridge,
) -> FrontierSample | None:
    # Docstring: Widen a legacy offset frontier (``margin_pages is None``) using the live
    # log's page size and file size so rollover wraps cleanly across log boundaries.
    #
    # Earlier builds counted 3 * LOGBUFF in 4 KB pages (half the buffers on a 2 KB-page
    # log). Where commits reach disk or log pages are >= 4 KB, the bound already covers
    # the full margin; on a 2 KB buffered log, advance ``upper_lsn`` by half of
    # ``pre_frontier.margin_pages`` with proper log-file rollover and mark ``margin_pages=0``
    # so it is never widened again. Without a live sample (no log-size info), fail closed.

    if sample.margin_pages is not None:
        return sample
    if pre_frontier is None or pre_frontier.margin_pages is None:
        return None
    page_bytes = getattr(bridge, "_frontier_log_page_bytes", _FALLBACK_LOG_PAGE_BYTES)
    if pre_frontier.margin_pages <= _ON_DISK_COMMIT_MARGIN_PAGES or page_bytes >= _LOG_PAGE_SIZE:
        extra_pages = 0
    else:
        extra_pages = (pre_frontier.margin_pages + 1) // 2
    if extra_pages <= 0:
        return dataclasses.replace(sample, margin_pages=0)
    upper_uniqid = sample.upper_lsn >> 32
    upper_low = sample.upper_lsn & 0xFFFFFFFF
    upper_page = (upper_low >> _LOG_PAGE_SHIFT) + (1 if (upper_low & 0xFFF) else 0)
    log_size = _query_min_log_size_pages(bridge)
    if log_size <= 0:
        # Unknown server log-file size: cannot safely wrap across file boundaries.
        return None
    widened = _advance_lsn_by_pages(
        upper_uniqid, upper_page, log_size, extra_pages, next_size_pages=log_size
    )
    return dataclasses.replace(sample, upper_lsn=widened, margin_pages=0)


def _prepare_frontiers(
    pending_in: FrontierSample | tuple[FrontierSample, ...] | list[FrontierSample] | None,
    pre_frontier: FrontierSample | None,
    bridge,
) -> list[FrontierSample]:
    # Docstring: Combine carried pending frontier(s) with ``pre_frontier``, guarding
    # carried ``utc_time`` witnesses against cross-update backward server clock steps and
    # safely widening any legacy carried frontier that lacks ``margin_pages``.

    items: list[FrontierSample] = []
    if isinstance(pending_in, FrontierSample):
        raw_pending: list[FrontierSample] = [pending_in]
    elif isinstance(pending_in, (list, tuple)):
        raw_pending = [item for item in pending_in if isinstance(item, FrontierSample)]
    else:
        raw_pending = []
    live_utc = getattr(bridge, "_frontier_last_utc", None)
    if pre_frontier is not None and pre_frontier.utc_time is not None:
        live_utc = pre_frontier.utc_time
    for sample in raw_pending:
        widened = _widen_legacy_frontier(sample, pre_frontier, bridge)
        if widened is None:
            continue
        sample = widened
        if sample.utc_time is not None:
            if live_utc is None:
                # Without a live server clock sample to confirm monotonicity, rely only on
                # the carried frontier's pure-LSN upper_lsn witness.
                sample = dataclasses.replace(sample, utc_time=None)
            elif live_utc < sample.utc_time:
                # Server clock regressed since the carried frontier was recorded: disable
                # clock witnesses and fall back to pure-LSN upper_lsn.
                bridge._frontier_clock_ok = False
                sample = dataclasses.replace(sample, utc_time=None)
        items.append(sample)
    if pre_frontier is not None:
        items.append(pre_frontier)
    return items


def _seed_shard_frontier(shard, identity: str, candidate) -> None:
    # Docstring: Record a subscriber's carried checkpoint frontier on ``shard`` so a fresh
    # driver process inherits uncovered frontiers from earlier AvailableNow updates.

    if candidate is None:
        return
    if isinstance(candidate, (tuple, list)):
        candidate = _frontier_from_wire(candidate)
    if not isinstance(candidate, FrontierSample):
        return
    restart = shard.shared_restart
    if restart is not None and candidate.safe_lsn <= restart:
        return
    shard.seeded_frontiers[identity] = candidate


def _shard_pending_frontiers(shard) -> tuple[FrontierSample, ...] | None:
    # Docstring: Collect the shard's own pending frontier plus any subscriber-seeded ones.

    with shard.condition:
        items = [shard.pending_frontier] if shard.pending_frontier is not None else []
        items.extend(shard.seeded_frontiers.values())
    return tuple(items) if items else None


def _is_transient_probe_error(error: Exception) -> bool:
    return isinstance(error, (SqliTransportError, OSError))


def _query_logbuff_bytes(bridge) -> int:
    # Docstring: Read and cache Informix LOGBUFF (in bytes), falling back conservatively.
    # Transient transport drops retry once and never cache the fallback permanently.

    cached = getattr(bridge, "_frontier_logbuff_bytes", None)
    if cached is not None:
        return int(cached)
    for attempt in range(2):
        try:
            rows = bridge.transport.execute(
                "SELECT cf_effective FROM sysmaster:sysconfig WHERE cf_name = 'LOGBUFF'"
            )
            if rows and (not isinstance(rows[0], dict) or "cf_effective" in rows[0]):
                kb = int(_row_field(rows[0], "cf_effective", 0))
                if kb > 0:
                    value = kb * 1024
                    bridge._frontier_logbuff_bytes = value
                    return value
            break
        except Exception as error:  # noqa: BLE001 - fallback when sysconfig is unavailable
            _recover_from_failed_probe(bridge, error)
            if _is_transient_probe_error(error):
                if attempt == 0:
                    continue
                return _DEFAULT_LOGBUFF_BYTES
            break
    bridge._frontier_logbuff_bytes = _DEFAULT_LOGBUFF_BYTES
    return _DEFAULT_LOGBUFF_BYTES


def _recover_from_failed_probe(bridge, error: Exception) -> None:
    # Docstring: After a sysmaster probe failed with ``error``: raise it if the connection
    # lease is gone, else reconnect, as a SQL error ends the SQLI session.

    lease_lost = getattr(bridge, "_connection_lease_lost", None)
    if lease_lost is not None and lease_lost.is_set():
        raise error
    reset = getattr(bridge, "reset_transport", None)
    if reset is not None:
        reset()
    ensure = getattr(bridge, "_ensure_connected", None)
    if ensure is not None:
        ensure()


def _query_log_page_bytes(bridge) -> int:
    # Docstring: Read and cache the logical log's page size in bytes: that of the dbspaces
    # holding its files (2 KB on Linux by default, 4 KB elsewhere), the smallest if they
    # differ. Unreadable, Informix's smallest page size, which gives the widest margin.
    # Transient transport drops retry once and never cache the fallback permanently.

    cached = getattr(bridge, "_frontier_log_page_bytes", None)
    if cached is not None:
        return int(cached)
    value = _FALLBACK_LOG_PAGE_BYTES
    for attempt in range(2):
        try:
            rows = bridge.transport.execute(
                "SELECT MIN(d.pagesize) AS pagesize FROM sysmaster:syslogfil f, "
                "sysmaster:syschunks c, sysmaster:sysdbspaces d "
                "WHERE c.chknum = f.chunk AND d.dbsnum = c.dbsnum"
            )
            if rows and (not isinstance(rows[0], dict) or "pagesize" in rows[0]):
                page_bytes = int(_row_field(rows[0], "pagesize", 0) or 0)
                if page_bytes >= _FALLBACK_LOG_PAGE_BYTES:
                    value = page_bytes
            break
        except Exception as error:  # noqa: BLE001 - the widest margin when sysmaster is unavailable
            _recover_from_failed_probe(bridge, error)
            if _is_transient_probe_error(error):
                if attempt == 0:
                    continue
                return _FALLBACK_LOG_PAGE_BYTES
            break
    bridge._frontier_log_page_bytes = value
    return value


def _query_min_log_size_pages(bridge) -> int:
    # Docstring: The smallest positive log-file size (in pages) across sysmaster:syslogs,
    # for safe rollover across log files of differing sizes; 0 if unreadable. Log files can
    # be added or dropped while a pipeline runs, so it is read again once the current log
    # file changes (the last sample's, _frontier_current_uniqid), an unreadable one too.
    # Transient transport drops retry once and are not kept.

    current = getattr(bridge, "_frontier_current_uniqid", None)
    cached = getattr(bridge, "_frontier_min_log_size_pages", None)
    if cached is not None and (
        current is None or getattr(bridge, "_frontier_min_log_size_uniqid", None) == current
    ):
        return int(cached)
    transport = getattr(bridge, "transport", None)
    if transport is None:
        return 0
    for attempt in range(2):
        try:
            rows = bridge.transport.execute(
                "SELECT MIN(size) AS min_size FROM sysmaster:syslogs WHERE size > 0"
            )
            if rows and (not isinstance(rows[0], dict) or "min_size" in rows[0]):
                min_size = int(_row_field(rows[0], "min_size", 0) or 0)
                if min_size > 0:
                    bridge._frontier_min_log_size_pages = min_size
                    bridge._frontier_min_log_size_uniqid = current
                    return min_size
            break
        except Exception as error:  # noqa: BLE001 - fail closed on unknown log size
            _recover_from_failed_probe(bridge, error)
            if _is_transient_probe_error(error):
                if attempt == 0:
                    continue
                return 0
            break
    bridge._frontier_min_log_size_pages = 0
    bridge._frontier_min_log_size_uniqid = current
    return 0


def _commits_reach_disk(bridge) -> bool:
    # Docstring: Whether every transaction that writes the captured database has its COMMIT
    # on disk before it ends, so that one page past the post-scan position bounds each
    # COMMIT written before the systxptab scan.
    #
    # Under unbuffered logging "all the log information must be written to disk before the
    # transaction can be completed" (IBM), and syslogs.used then counts the COMMIT's page.
    # Probed on 14.10: of 2,500 samples taken against 4,000 commits from four sessions, 221
    # had a commit race the scan, and every COMMIT of a transaction that began below
    # safe_lsn lay below the post-scan position. An ANSI database can't buffer its log (SET
    # LOG is refused there) and can't share a transaction with a database that can (-570,
    # -571). A non-ANSI one can: SET BUFFERED LOG buffers one session's commits, which then
    # stay in the buffer after their transactions end (probed), and sysdatabases doesn't
    # show it. So only cdc.unbuffered.commits, set by whoever knows the applications,
    # vouches for one, and only where sysdatabases shows it unbuffered.

    if getattr(bridge, "_is_ansi_database", None) is True:
        return True
    if not getattr(bridge, "_frontier_unbuffered_commits", False):
        return False
    cached = getattr(bridge, "_frontier_database_unbuffered", None)
    if cached is None:
        unbuffered, detail, transient = _query_database_unbuffered(bridge)
        if transient:
            return False
        bridge._frontier_database_unbuffered = unbuffered
        if not unbuffered:
            # 522: Informix CDC option cdc.unbuffered.commits is set, but sysmaster:sysdatabases
            # does not show database {} with unbuffered logging ({}); CDC restart positions
            # keep the log-buffer margin
            logging.getLogger(__name__).warning(
                _m(522, getattr(bridge, "_frontier_database_name", None), detail)
            )
        cached = unbuffered
    return bool(cached)


def _query_database_unbuffered(bridge) -> tuple[bool, str, bool]:
    # Docstring: ``(unbuffered, detail, transient)``: whether sysdatabases shows the
    # captured database logged and unbuffered, what it showed otherwise, and whether a
    # transient transport failure prevented a conclusive check.

    name = getattr(bridge, "_frontier_database_name", None)
    if not name:
        return False, "database name unknown", False
    for attempt in range(2):
        try:
            rows = bridge.transport.execute(
                "SELECT is_logging, is_buff_log FROM sysmaster:sysdatabases WHERE name = ?",
                (name,),
            )
            if len(rows) != 1 or (isinstance(rows[0], dict) and "is_buff_log" not in rows[0]):
                return False, "no row", False
            logging_on = int(_row_field(rows[0], "is_logging", 0) or 0) == 1
            buffered = int(_row_field(rows[0], "is_buff_log", 1) or 0) == 1
            if not logging_on:
                return False, "not logged", False
            if buffered:
                return False, "buffered logging", False
            return True, "", False
        except Exception as error:  # noqa: BLE001 - keep the buffer margin when unreadable
            _recover_from_failed_probe(bridge, error)
            if _is_transient_probe_error(error):
                if attempt == 0:
                    continue
                return False, f"transient: {type(error).__name__}", True
            return False, f"unreadable: {type(error).__name__}", False
    return False, "transient", True


def _frontier_margin_pages(bridge) -> int:
    # Docstring: Log pages a sample's upper_lsn lies past the post-scan position.

    if _commits_reach_disk(bridge):
        return _ON_DISK_COMMIT_MARGIN_PAGES
    page_bytes = _query_log_page_bytes(bridge)
    buffer_bytes = _INFORMIX_LOG_BUFFER_COUNT * _query_logbuff_bytes(bridge)
    return -(-buffer_bytes // page_bytes)


def _parse_open_tx_rows(
    rows, b1: int, page_bytes: int = _LOG_PAGE_SIZE
) -> tuple[int | None, tuple[int, int, int | None, int] | None]:
    # Docstring: Return ``(min_begin_lsn, oldest_open_info)`` from systxptab rows.

    min_begin: int | None = None
    oldest: tuple[int, int, int | None, int] | None = None
    for row in rows:
        logbeg = int(_row_field(row, "logbeg", 1) or 0)
        if logbeg <= 0:
            continue
        logbeg_pos = int(_row_field(row, "logbeg_pos", 2) or 0)
        begin_lsn = (logbeg << 32) | (logbeg_pos & 0xFFFFFFFF)
        if min_begin is None or begin_lsn < min_begin:
            min_begin = begin_lsn
            txid = int(_row_field(row, "txid", 0) or 0)
            raw_time = _row_field(row, "begintime", 3)
            begintime = None if raw_time is None else int(raw_time)
            gap_bytes, _ = _lsn_gap_description(b1, begin_lsn, page_bytes=page_bytes)
            oldest = (txid, begin_lsn, begintime, gap_bytes)
    return min_begin, oldest


def _query_post_log_state(bridge) -> tuple[int, int, int, int | None]:
    # Docstring: Read ``(uniqid, used, size, utc_now)`` from sysmaster:syslogs after systxptab.

    rows = bridge.transport.execute(
        "SELECT uniqid, used, size, DBINFO('utc_current') AS utc_now "
        "FROM sysmaster:syslogs WHERE is_current = 1"
    )
    row = rows[0]
    uniqid = int(_row_field(row, "uniqid", 0))
    used = int(_row_field(row, "used", 1))
    has_size = not isinstance(row, dict) or "size" in row
    size = int(_row_field(row, "size", 2) or 0) if has_size else 0
    if isinstance(row, dict):
        raw_utc = row.get("utc_now")
    else:
        raw_utc = row[3] if len(row) > 3 else None
    utc_now = None if raw_utc is None else int(raw_utc)
    return uniqid, used, size, utc_now


def _finalize_frontier_sample(
    bridge,
    b1: int,
    min_begin: int | None,
    oldest: tuple[int, int, int | None, int] | None,
    post_state: tuple[int, int, int, int | None],
    margin_pages: int,
    cached_page: Any,
) -> FrontierSample:
    # Docstring: The sample built from the scan's three readings, after them: the oldest
    # open transaction's distance in the log's own page size (read here, once, when one
    # pins safe_lsn and the size isn't known yet), the upper bound wrapped by the smallest
    # log file where it passes the current one, and the clock witness.

    uniqid, used, size, utc_now = post_state
    bridge._frontier_current_uniqid = uniqid
    if min_begin is not None and min_begin < b1 and cached_page is None and oldest is not None:
        actual_page = _query_log_page_bytes(bridge)
        gap_bytes, _ = _lsn_gap_description(b1, oldest[1], page_bytes=actual_page)
        oldest = (oldest[0], oldest[1], oldest[2], gap_bytes)
    next_size = size
    if 0 < size < used + margin_pages:
        min_size = _query_min_log_size_pages(bridge)
        if min_size > 0:
            next_size = min(size, min_size)
    upper_lsn = _advance_lsn_by_pages(uniqid, used, size, margin_pages, next_size_pages=next_size)
    safe_lsn = b1 if min_begin is None else min(b1, min_begin)
    # Detect backward server clock steps: if utc_now regressed, disable clock witness.
    prev_utc = getattr(bridge, "_frontier_last_utc", None)
    if utc_now is not None:
        if prev_utc is not None and utc_now < prev_utc:
            bridge._frontier_clock_ok = False
        bridge._frontier_last_utc = max(prev_utc, utc_now) if prev_utc is not None else utc_now
    effective_utc = utc_now if getattr(bridge, "_frontier_clock_ok", True) else None
    pinned = oldest if (min_begin is not None and min_begin < b1) else None
    return FrontierSample(
        safe_lsn=safe_lsn,
        upper_lsn=upper_lsn,
        utc_time=effective_utc,
        oldest_open=pinned,
        margin_pages=margin_pages,
    )


def _sample_bridge_frontier(bridge) -> FrontierSample | None:
    # Docstring: Sample ``(b1, systxptab, post-syslogs + utc_current)`` on ``bridge``
    # before activating a CDC session.
    #
    # Strict query order: b1 BEFORE systxptab BEFORE post-syslogs. Never runs inside an
    # active CDC session. If systxptab cannot be read, logs once and returns None so the
    # caller fails closed at start_lsn.

    custom = getattr(bridge, "sample_frontier_override", None)
    if custom is not None:
        return custom()
    if getattr(bridge, "_frontier_systxptab_unreadable", False):
        return None
    transport = getattr(bridge, "transport", None)
    if transport is None:
        return None
    # Read before the scan's three steps, so that nothing runs between them.
    margin_pages = _frontier_margin_pages(bridge)
    try:
        b1_rows = bridge.transport.execute(
            "SELECT uniqid, used FROM sysmaster:syslogs WHERE is_current = 1"
        )
        if not b1_rows or (isinstance(b1_rows[0], dict) and "uniqid" not in b1_rows[0]):
            return None
        b1_uniqid = int(_row_field(b1_rows[0], "uniqid", 0))
        b1_used = max(int(_row_field(b1_rows[0], "used", 1)) - 1, 0)
        b1 = (b1_uniqid << 32) + (b1_used << _LOG_PAGE_SHIFT)
        tx_rows = bridge.transport.execute(
            "SELECT txid, logbeg, logbeg_pos, begintime FROM sysmaster:systxptab WHERE logbeg > 0"
        )
        if tx_rows and isinstance(tx_rows[0], dict) and "logbeg" not in tx_rows[0]:
            return None
        cached_page = getattr(bridge, "_frontier_log_page_bytes", None)
        min_begin, oldest = _parse_open_tx_rows(
            tx_rows, b1, page_bytes=int(cached_page or _LOG_PAGE_SIZE)
        )
        post_state = _query_post_log_state(bridge)
    except Exception as error:  # noqa: BLE001 - fail closed when sysmaster cannot be queried
        lease_lost = getattr(bridge, "_connection_lease_lost", None)
        if lease_lost is not None and lease_lost.is_set():
            raise
        reset = getattr(bridge, "reset_transport", None)
        if reset is not None:
            reset()
        if not getattr(bridge, "_frontier_systxptab_warned", False):
            bridge._frontier_systxptab_warned = True
            # 519: Informix CDC could not read sysmaster:systxptab ({}); keeping CDC restart
            # positions at activation LSN until readable
            logging.getLogger(__name__).warning(_m(519, error))
        return None
    return _finalize_frontier_sample(
        bridge, b1, min_begin, oldest, post_state, margin_pages, cached_page
    )


def _note_frontier_hold(
    tracker: dict[str, Any],
    start_lsn: int,
    safe_restart: int,
    sample: FrontierSample | None,
    *,
    page_bytes: int = _LOG_PAGE_SIZE,
) -> None:
    # Docstring: Rate-limited observability when restarts stay held back by an open
    # server transaction or repeated uncovered reads.

    now = time.monotonic()
    last_logged = float(tracker.get("last_logged", 0.0))
    if sample is not None and sample.oldest_open is not None:
        txid, begin_lsn, begintime, gap_bytes = sample.oldest_open
        age = (
            max(0, int(sample.utc_time) - int(begintime))
            if (sample.utc_time is not None and begintime is not None)
            else 0
        )
        if (
            age >= _FRONTIER_HOLD_AGE_SECONDS or gap_bytes >= _FRONTIER_HOLD_MIN_BYTES
        ) and now - last_logged >= _FRONTIER_HOLD_LOG_INTERVAL_SECONDS:
            _, label = _lsn_gap_description(sample.upper_lsn, begin_lsn, page_bytes=page_bytes)
            # 520: Informix CDC restart position is held back {} behind current log by open
            # transaction {} (age {}s, BEGIN LSN {})
            logging.getLogger(__name__).warning(_m(520, label, txid, age, begin_lsn))
            tracker["last_logged"] = now
    if sample is not None and safe_restart <= start_lsn < sample.safe_lsn:
        uncovered = int(tracker.get("uncovered", 0)) + 1
        tracker["uncovered"] = uncovered
        if (
            uncovered >= _FRONTIER_UNCOVERED_LOG_THRESHOLD
            and now - float(tracker.get("last_logged", 0.0)) >= _FRONTIER_HOLD_LOG_INTERVAL_SECONDS
        ):
            # 521: Informix CDC restart position stayed at activation LSN {} across {}
            # consecutive reads without covering a server frontier sample
            logging.getLogger(__name__).warning(_m(521, start_lsn, uncovered))
            tracker["last_logged"] = now
    else:
        tracker["uncovered"] = 0


def _direct_poll_budget(
    table_options: dict[str, str],
    connector_options: dict[str, str],
    max_records: int,
    max_rows: int,
) -> int | None:
    # Docstring: Soft record budget for one direct CDC poll.
    #
    # ``cdc.max.records`` (<= 256) is Informix's per-call ceiling in cdc_opensess, not how
    # many records one session may stream. When the caller did not explicitly override
    # ``cdc.max.records``, size the direct poll to serve a micro-batch in one session
    # instead of opening ~100 tiny sessions during a backlog.

    if "cdc.max.records" in table_options or "cdc.max.records" in connector_options:
        return None
    return min(max(max_records, max_rows * 4), 40000)


def _call_bridge_read_changes(
    bridge,
    captures,
    restart: int,
    timeout_seconds: int,
    max_records: int,
    *,
    after: int | None = None,
    pending_frontier: FrontierSample | None = None,
    budget: int | None = None,
    until: int | None = None,
    seconds: float | None = None,
    on_chunk=None,
) -> CdcReadResult:
    # Docstring: Invoke ``bridge`` and return a ``CdcReadResult`` directly.
    #
    # Bridges that implement ``read_changes_with_frontier`` return the safe restart and
    # pending frontier directly without relying on mutable attributes. Legacy test fakes
    # that only implement ``read_changes`` are wrapped and still return their reported
    # ``last_safe_restart`` (or None, which callers fail closed at ``restart``).

    reader = getattr(bridge, "read_changes_with_frontier", None)
    if reader is not None:
        return reader(
            captures,
            restart,
            timeout_seconds,
            max_records,
            budget=budget,
            until=until,
            seconds=seconds,
            after=after,
            pending_frontier=pending_frontier,
            on_chunk=on_chunk,
        )
    bridge.cdc_read_after = after
    bridge.cdc_pending_frontier = pending_frontier
    try:
        extra: dict[str, Any] = {}
        if budget is not None:
            extra["budget"] = budget
        if until is not None:
            extra["until"] = until
        if seconds is not None:
            extra["seconds"] = seconds
        records = bridge.read_changes(captures, restart, timeout_seconds, max_records, **extra)
        return CdcReadResult(
            records=records,
            safe_restart=getattr(bridge, "last_safe_restart", None),
            pending_frontier=getattr(bridge, "last_pending_frontier", None),
        )
    finally:
        bridge.cdc_read_after = None
        bridge.cdc_pending_frontier = None


def _reconnectable_cdc_read(
    connector,
    captures,
    restart: int,
    timeout_seconds: int,
    max_records: int,
    *,
    table,
    capacity_error_type,
    after: int | None = None,
    pending_frontier: FrontierSample | None = None,
    budget: int | None = None,
    on_chunk=None,
) -> CdcReadResult:
    # Docstring: Run one CDC read (or chunked stream) with bounded reconnect retry.

    attempt = 0
    while True:
        flushed = False

        def _wrapped_chunk(*args):
            nonlocal flushed
            flushed = True
            return on_chunk(*args)

        # A fresh spill each attempt: a retried read writes its transactions' pages again.
        connector._bridge.cdc_spill = connector._cdc_spill(captures)
        try:
            return _call_bridge_read_changes(
                connector._bridge,
                captures,
                restart,
                timeout_seconds,
                max_records,
                after=after,
                pending_frontier=pending_frontier,
                budget=budget,
                on_chunk=_wrapped_chunk if on_chunk is not None else None,
            )
        except capacity_error_type:
            raise
        # A reconnect that failed while the network or the listener recovers, too.
        except (SqliProtocolError, OSError) as error:
            if flushed or not reconnectable_error(error):
                raise
            lease_lost = getattr(connector._bridge, "_connection_lease_lost", None)
            if lease_lost is not None and lease_lost.is_set():
                # The drop is a deliberate lease-loss shutdown, not a blip.
                raise
            if attempt >= _CDC_RECONNECT_MAX_RETRIES:
                raise
            delay = min(
                _CDC_RECONNECT_BASE_SECONDS * (2**attempt),
                _CDC_RECONNECT_MAX_SECONDS,
            )
            # 277: Informix CDC poll for '{}' lost its connection ({}); resetting the transport
            # and retrying the same read (attempt {}/{}) after {:.1f}s
            logging.getLogger(__name__).warning(
                _m(
                    277,
                    table.exposed_name,
                    error,
                    attempt + 1,
                    _CDC_RECONNECT_MAX_RETRIES,
                    delay,
                ),
                exc_info=True,
            )
            reset = getattr(connector._bridge, "reset_transport", None)
            if reset is not None:
                reset()
            time.sleep(delay)
            attempt += 1
        finally:
            connector._bridge.cdc_spill = None


def _direct_stream_read(
    connector,
    capture_descriptor,
    table,
    restart: int,
    options: dict[str, str],
    max_rows: int,
    checkpoint: dict[str, Any],
) -> tuple[list[dict[str, Any]], int, FrontierSample | None]:
    # Docstring: Execute one direct CDC read and return ``(records, safe_restart, pending)``.

    pending_store = connector.__dict__.setdefault("_pending_frontiers", {})
    pending_in = pending_store.get(table.identity) or _frontier_from_offset(checkpoint)
    max_records = connector._table_int_option(
        options, "cdc.max.records", _DEFAULT_CDC_MAX_RECORDS, minimum=1, maximum=256
    )
    result = connector._read_cdc_with_reconnect(
        [capture_descriptor],
        restart,
        connector._table_int_option(options, "cdc.timeout", 5, minimum=1),
        max_records,
        table=table,
        after=int(checkpoint["commit_lsn"]),
        pending_frontier=pending_in,
        budget=_direct_poll_budget(options, connector.options, max_records, max_rows),
    )
    safe_restart = _fail_closed_safe_restart(result.safe_restart, restart)
    pending_store[table.identity] = result.pending_frontier
    return result.records, safe_restart, result.pending_frontier


def _capped_idle_offset(
    offset_fn,
    position: int,
    restart_floor: int | None,
    capture_table,
    capture_schema_id: str,
    pipeline_scope: str,
    checkpoint: dict[str, Any],
) -> dict[str, Any]:
    # Docstring: Build a stream idle-landing offset at ``position`` with ``begin_lsn``
    # capped at ``restart_floor`` (never exceeding ``position``).

    begin = position if restart_floor is None else min(position, restart_floor)
    return offset_fn(
        position,
        position,
        begin,
        None,
        "stream",
        capture_table,
        capture_schema_id,
        pipeline_scope,
        trigger_generation=checkpoint.get("trigger_generation"),
        trigger_high_water=checkpoint.get("trigger_high_water"),
    )


def _shard_key_namespace(
    namespace: str,
    options: dict[str, str],
    staging_location: Any,
    null_byte_mode: Any,
    db_encoding: str,
    promote_unique: bool,
    unbuffered_commits: bool,
    spill_option: str,
) -> str:
    # Docstring: Connection-scoped shard namespace hashing every option that affects how a
    # shard leader decodes, spills, reads the catalog, or bounds its frontier. Kept here,
    # beside the frontier it keys, as informix_stream sits at the module line limit.

    parts = [
        options.get("user"),
        options.get(spill_option),
        null_byte_mode,
        db_encoding,
        staging_location,
        options.get("lakebase.project.id"),
        options.get("lakebase.database"),
        promote_unique,
        unbuffered_commits,
    ]
    return f"{namespace}:{hashlib.sha256(repr(parts).encode()).hexdigest()[:12]}"


def _shared_view_floors(shared_view) -> tuple[int | None, int | None, FrontierSample | None]:
    # Docstring: Extract ``(open_floor, restart_floor, pending_frontier)`` from a shard view.

    open_floor = shared_view.open_floor
    restart_floor = open_floor if shared_view.restart_floor is None else shared_view.restart_floor
    return open_floor, restart_floor, _frontier_from_wire(shared_view.pending_frontier)


def _index_scan_read_changes(
    raw_bridge,
    reconnecting_bridge,
    capture,
    bounds: tuple[int, int, int, int],
    pending_frontier: FrontierSample | None,
) -> tuple[list[dict[str, Any]], int, FrontierSample | None]:
    # Docstring: Run one index-scan follower CDC poll through ``reconnecting_bridge``,
    # returning ``(records, safe_restart, next_pending)`` with fail-closed semantics.

    start, timeout, target, last_commit = bounds
    after = last_commit if last_commit > 0 else None
    if getattr(raw_bridge, "read_changes_with_frontier", None) is not None:
        result = reconnecting_bridge.read_changes_with_frontier(
            [capture],
            start,
            timeout,
            _DEFAULT_CDC_MAX_RECORDS,
            budget=_INDEX_SCAN_POLL_RECORDS,
            until=target,
            seconds=_INDEX_SCAN_POLL_SECONDS,
            after=after,
            pending_frontier=pending_frontier,
        )
        return (
            result.records,
            _fail_closed_safe_restart(result.safe_restart, start),
            result.pending_frontier,
        )
    raw_bridge.cdc_read_after = after
    raw_bridge.cdc_pending_frontier = pending_frontier
    try:
        records = reconnecting_bridge.read_changes(
            [capture],
            start,
            timeout,
            _DEFAULT_CDC_MAX_RECORDS,
            budget=_INDEX_SCAN_POLL_RECORDS,
            until=target,
            seconds=_INDEX_SCAN_POLL_SECONDS,
        )
        safe = _fail_closed_safe_restart(getattr(raw_bridge, "last_safe_restart", None), start)
        return records, safe, getattr(raw_bridge, "last_pending_frontier", pending_frontier)
    finally:
        raw_bridge.cdc_read_after = None
        raw_bridge.cdc_pending_frontier = None


def _shard_chunk_callback(
    shard,
    schema_map,
    min_lsn: int,
    current_lsn: int,
    restart: int,
    captures: dict,
    after: int | None,
    generations: dict,
    refresh_interval: float,
):
    # Docstring: Build a streaming ``on_chunk`` callback for one persistent shard CDC session.
    #
    # Keeps the CDC session open across chunks during a backlog (linear O(N) streaming
    # without re-activation), closing cleanly on TIMEOUT, subscriber/capture change,
    # prolonged buffer backpressure, or once ``refresh_interval`` elapses so catalog and
    # frontier queries always run outside an active CDC session.

    state: dict[str, Any] = {"used": False, "caught_up": False}
    expected = set(schema_map)
    session_started = time.monotonic()

    def _stable_locked() -> bool:
        live = shard.live_subscribers()
        if set(live) != expected:
            return False
        for identity, gen in generations.items():
            sub = live.get(identity)
            if sub is None or shard.generations.get(identity, 0) != gen:
                return False
            if sub.get("capture") != captures.get(identity):
                return False
        return True

    def _on_chunk(
        committed, buffer, is_timeout, reached, last_lsn, safe_restart, pending_frontier
    ) -> bool:
        state["used"] = True
        state["caught_up"] = shard.ingest_chunk(
            committed,
            buffer,
            schema_map,
            min_lsn,
            current_lsn,
            restart,
            captures=captures,
            after=after,
            generations=generations,
            timed_out=is_timeout,
            reached=reached,
            last_lsn=last_lsn or None,
            safe_restart=safe_restart,
            pending_frontier=pending_frontier,
        )
        if is_timeout or shard.closed:
            return False
        if 0 < refresh_interval <= time.monotonic() - session_started:
            return False
        with shard.condition:
            if not _stable_locked():
                return False
            if shard.throttled_locked():
                deadline = time.monotonic() + min(float(shard.timeout_seconds), 10.0)
                while shard.throttled_locked() and not shard.closed and _stable_locked():
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return False
                    shard.condition.wait(timeout=min(0.5, remaining))
                if shard.closed or not _stable_locked() or shard.throttled_locked():
                    return False
        return True

    return _on_chunk, state


# pylint: disable-next=too-many-locals
def _shard_publish_batch(
    shard,
    committed,
    buffer,
    schema_map,
    min_lsn: int,
    current_lsn: int,
    read_start: int,
    *,
    captures=None,
    after=None,
    generations=None,
    timed_out: bool = False,
    reached: int | None = None,
    last_lsn: int | None = None,
    safe_restart: int | None = None,
    pending_frontier: FrontierSample | None = None,
) -> bool:
    # Docstring: Publish one assembled batch (or streaming chunk) into ``shard`` under its lock.

    ordered = sorted(committed, key=lambda tx: (tx.commit_lsn, tx.tx_id))
    with shard.condition:
        stale = {
            identity
            for identity, capture in (captures or {}).items()
            if (shard.subscribers.get(identity) or {}).get("capture") != capture
        }
        # Started over or evicted since the read began (``generations``, see there).
        stale |= {
            identity
            for identity, generation in (generations or {}).items()
            if shard.generations.get(identity, 0) != generation
        }
        # A subscriber started over (or joined) while this read was in flight, with a
        # floor below where the read began, gets nothing from it: a partial delivery
        # would move its cursor past the transactions the covering read must add.
        stale |= {
            identity
            for identity, sub in shard.subscribers.items()
            if not shard._covered(sub) and read_start > sub["floor"]
        }
        # The read left out what committed at or below ``after`` (read_after): a table
        # started over since, now short of it, needs those, and gets none of this read.
        # Offered the rest, and covered, it lost them for good.
        if after is not None:
            stale |= {
                identity
                for identity, sub in shard.subscribers.items()
                if max(shard.examined.get(identity, 0), int(sub["checkpoint"])) < after
            }
        shard._offer_locked(ordered, schema_map, stale)
        # A subscriber is covered once a read that captured it was activated at or
        # below its floor: from then on its buffer holds everything above the floor.
        for identity in schema_map:
            entry = shard.subscribers.get(identity)
            if entry is None or identity in stale:
                continue
            previous = entry.get("covered_from")
            entry["covered_from"] = read_start if previous is None else min(previous, read_start)
        # Resume the next read from the oldest open BEGIN so open transactions are
        # recaptured; per-table cursors above dedup the resulting re-delivery. Always
        # fail closed at ``read_start`` when no proven ``safe_restart`` was supplied.
        global_open = min((item.begin_lsn for item in buffer.open.values()), default=None)
        effective_safe = _fail_closed_safe_restart(safe_restart, read_start)
        restart_floor = _cap_restart(global_open, effective_safe)
        if global_open is not None:
            advanced = global_open
        elif timed_out and reached is not None:
            # Idle with nothing open: everything the shard captures up to where the
            # log reader stopped has been delivered, so resume from there. Resuming
            # from the last commit instead rescans the same stretch of a busy log on
            # every poll and can time out before ever passing it. A position held back
            # short of where the read started (a quiet log, see _shared_cdc_snapshot)
            # resumes from the start: the read had nothing to deliver short of it.
            advanced = max(read_start, reached, ordered[-1].commit_lsn if ordered else reached)
        elif ordered:
            advanced = ordered[-1].commit_lsn
        else:
            # Nothing read: on from where the read started. The restart, which a table
            # subscribing meanwhile lowered to its floor, stayed the position after it.
            advanced = read_start
        advanced = min(advanced, effective_safe)
        # Never advance past the floor of a table this read did not cover. A
        # subscriber that joined (or re-joined after TTL eviction) while the read
        # was in flight lowered shared_restart to its floor; overwriting that here
        # left its log between the floor and this read's end unread forever, and
        # its first view then skipped that range silently.
        shard.read_position = advanced
        # The same rule as every other change of the restart: with no covered subscriber
        # left, the read's position is no one's (see _recompute_restart_locked).
        shard._recompute_restart_locked()
        shard.pending_frontier = pending_frontier
        for seeded_id in [
            ident
            for ident, sample in shard.seeded_frontiers.items()
            if sample.safe_lsn <= effective_safe
        ]:
            shard.seeded_frontiers.pop(seeded_id, None)
        # Where this read's scan got to, for the reach check in snapshot: the open
        # transactions pin read_position to their oldest BEGIN, below where the scan went.
        shard.read_reach = max(
            read_start,
            reached or 0,
            last_lsn or 0,
            ordered[-1].commit_lsn if ordered else 0,
        )
        shard._note_open_state(last_lsn, buffer, schema_map, stale, global_open, restart_floor)
        shard.schema = dict(schema_map)
        shard.min_lsn = min_lsn
        # current_lsn was sampled before the read, which can then reach further, into the
        # next logical log: a view must not report a log position older than the commits
        # it hands out, or a consumer that took them reads as being ahead of the log.
        shard.current_lsn = max(current_lsn, reached or 0, ordered[-1].commit_lsn if ordered else 0)
        shard.caught_up = timed_out and not buffer.open
        shard.reached_lsn = reached if shard.caught_up else None
        shard.read_start_lsn = read_start if shard.caught_up else None
        shard.ready = True
        shard.condition.notify_all()
    return shard.caught_up


def _shard_run_read(
    shard,
    reader,
    subscribers,
    schema_map,
    min_lsn: int,
    current_lsn: int,
    restart: int,
    captures: dict,
    after: int | None,
    generations: dict,
    refresh_interval: float,
) -> bool:
    # Docstring: Execute one shard daemon read (persistent streaming when the bridge
    # supports it, else finite read + ingest).

    table = subscribers[next(iter(schema_map))]["table"]
    pending_in = _shard_pending_frontiers(shard)
    if getattr(reader._bridge, "supports_cdc_chunking", False) and hasattr(
        reader, "_read_cdc_with_reconnect"
    ):
        on_chunk, chunk_state = _shard_chunk_callback(
            shard,
            schema_map,
            min_lsn,
            current_lsn,
            restart,
            captures,
            after,
            generations,
            refresh_interval,
        )
        result = reader._read_cdc_with_reconnect(
            list(captures.values()),
            restart,
            shard.timeout_seconds,
            shard.max_records,
            table=table,
            after=after,
            pending_frontier=pending_in,
            on_chunk=on_chunk,
        )
        if chunk_state["used"]:
            return chunk_state["caught_up"]
        return shard.ingest(
            result.records,
            schema_map,
            min_lsn,
            current_lsn,
            restart,
            captures,
            after=after,
            generations=generations,
            safe_restart=result.safe_restart,
            pending_frontier=result.pending_frontier,
        )
    reader._bridge.cdc_pending_frontier = pending_in
    try:
        raw = reader._read_changes_with_reconnect(
            list(captures.values()),
            restart,
            shard.timeout_seconds,
            shard.max_records,
            table=table,
            after=after,
        )
    finally:
        reader._bridge.cdc_pending_frontier = None
    if isinstance(raw, CdcReadResult):
        records, safe, pending = raw.records, raw.safe_restart, raw.pending_frontier
    else:
        records = raw
        safe = getattr(reader._bridge, "last_safe_restart", None)
        pending = getattr(reader._bridge, "last_pending_frontier", None)
    return shard.ingest(
        records,
        schema_map,
        min_lsn,
        current_lsn,
        restart,
        captures,
        after=after,
        generations=generations,
        safe_restart=safe,
        pending_frontier=pending,
    )
