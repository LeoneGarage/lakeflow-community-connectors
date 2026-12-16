"""The pure-Python SQLI/CDC bridge to an Informix server, and its change reads."""

from __future__ import annotations

import importlib.metadata
import logging
import threading
import time
from typing import Any, Callable

from databricks.labs.community_connector.sources.informix.cdc_protocol import (
    DEFERRED_ROW,
    CdcFrameParser,
    CdcProtocolError,
    ColumnDescriptor,
    OpenTransactionRecords,
    cdc_routine,
    decode_deferred,
    decode_frame,
    metadata_column_names,
)
from databricks.labs.community_connector.sources.informix.informix_bridge_catalog import (
    _BridgeCatalogMixin,
)
from databricks.labs.community_connector.sources.informix.informix_bridge_reads import (
    _BridgeReadMixin,
)
from databricks.labs.community_connector.sources.informix.informix_bridge_session import (
    _BridgeSessionMixin,
)
from databricks.labs.community_connector.sources.informix.informix_frontier import (
    _LOG_PAGE_SIZE,
    _NON_DATA_FRONTIER_OPS,
    _UNBUFFERED_COMMITS_OPTION,
    CdcReadResult,
    _note_frontier_hold,
    _prepare_frontiers,
    _resolve_safe_restart,
    _sample_bridge_frontier,
)
from databricks.labs.community_connector.sources.informix.informix_host_sharing import (
    _column_descriptor,
    _expect_zero,
    _field,
    _is_timeout_error,
    _options_set,
    _refuse_code_loading_options,
    _sysmaster_database_name,
    _transport_closed,
)
from databricks.labs.community_connector.sources.informix.informix_keys import (
    _bridge_config,
    _null_byte_mode,
    _option_bool,
    _serialized_sqli_operation,
)
from databricks.labs.community_connector.sources.informix.informix_options import (
    _CDC_READ_GROW_SECONDS,
    _CDC_READ_SHRINK_SECONDS,
    _CDC_READ_START_BYTES,
    _CDC_RECORD_MIN_BYTES,
    _DATA_OPS,
    InformixError,
    _m,
)
from databricks.labs.community_connector.sources.informix.informix_registration import (
    _CREDENTIAL_OPTION_PREFIX,
    _cdc_text_error,
    _stale_capture_label_error,
)
from databricks.labs.community_connector.sources.informix.informix_transactions import (
    TransactionBuffer,
    _redirect_allowlist,
)
from databricks.labs.community_connector.sources.informix.informix_unload import _deep_size
from databricks.labs.community_connector.sources.informix.sqli import InformixSqliClient
from databricks.labs.community_connector.sources.informix.sqli_codec import (
    PasswordAuthenticationProvider,
    add_informix_exception_note,
    reconnectable_error,
)

# The entry-point group an installed package registers a PAM response provider in, under
# the name authentication.provider gives (see _pam_provider and the README).
_PAM_PROVIDER_GROUP = "lakeflow_informix.pam_providers"
_PAM_PROVIDER_OPTION_PREFIX = _CREDENTIAL_OPTION_PREFIX
# What a provider is handed besides its own options, which may not replace these.
_PAM_PROVIDER_SETTINGS = ("username", "password", "pam.echo.response")


def _pam_provider(name: str, options: dict[str, str], config: dict[str, Any]) -> Any:
    # Docstring: The PAM response provider an installed package registers as ``name``.
    #
    # A connection option can only pick a provider by name: the code comes from a package
    # installed in the pipeline's environment, which declares it in its metadata under
    # _PAM_PROVIDER_GROUP, and nothing else is imported. The provider's factory is handed
    # what a PAM exchange needs and nothing more: the login's username and password, the
    # echo-on response if set, and its own authentication.provider.option.<name> options
    # (keyed by <name>, lowercased as every option name is), never the Lakebase password,
    # workspace credentials, hash keys or other options.
    registered = list(importlib.metadata.entry_points(group=_PAM_PROVIDER_GROUP))
    # One package seen on two import paths registers the same target twice: one provider.
    found = {entry.value: entry for entry in registered if entry.name == name}
    if not found:
        installed = ", ".join(sorted({entry.name for entry in registered})) or "none"
        # 495: authentication.provider {!r} is not an installed PAM provider; installed
        # providers: {}
        raise InformixError(_m(495, name, installed))
    if len(found) > 1:
        # 496: authentication.provider {!r} is registered by more than one installed
        # package: {}
        raise InformixError(_m(496, name, ", ".join(sorted(found))))
    settings = {"username": config["user"], "password": config["password"]}
    echo = options.get("authentication.pam.echo.response")
    if echo is not None:
        settings["pam.echo.response"] = echo
    for option, value in options.items():
        if isinstance(option, str) and option.startswith(_PAM_PROVIDER_OPTION_PREFIX):
            setting = option[len(_PAM_PROVIDER_OPTION_PREFIX) :]
            if not setting or setting in _PAM_PROVIDER_SETTINGS:
                # 497: Option {!r} is not accepted: a provider option needs a name of its
                # own, not username, password or pam.echo.response
                raise ValueError(_m(497, option))
            settings[setting] = value
    provider = next(iter(found.values())).load()(settings)
    if not callable(getattr(provider, "respond", None)):
        # 498: authentication.provider {!r} made a {}, which has no respond(style,
        # challenge)
        raise TypeError(_m(498, name, type(provider).__name__))
    return provider


class PurePythonInformixBridge(
    _BridgeSessionMixin,
    _BridgeCatalogMixin,
    _BridgeReadMixin,
):
    # Docstring: Pure-Python SQLI/CDC bridge validated against disposable Informix 15.
    #
    # A test gives it a transport of its own by setting ``transport`` on an instance, or
    # replaces the bridge with set_bridge_factory: no connection option names code to load.

    def __init__(self, options: dict[str, str]) -> None:
        # As the connector reads them: a bridge built directly (the ANSI live test) read
        # "Encrypt" or "Bridge.Factory" as unset, and an empty "port" as a number.
        self.options = options = _options_set(options)
        authentication = options.get("authentication.mode", "password").lower()
        if authentication not in {"password", "pam"}:
            # 14: Authentication mode {!r} is unsupported; use password or pam.
            raise InformixError(_m(14, authentication))
        self.config = _bridge_config(options)
        # Resolved once and applied in both decode paths: the CDC decode via decode_frame
        # (see read_changes) and the snapshot/query decode inside the SQLI client.
        self._null_byte = _null_byte_mode(options)
        _refuse_code_loading_options(options)
        provider_name = options.get("authentication.provider")
        if provider_name and authentication != "pam":
            # A provider answers PAM challenges only, which a password login never gets:
            # it is not looked up, and its code not imported.
            # 499: Option 'authentication.provider' is ignored: it is for authentication.mode
            # pam
            logging.getLogger(__name__).warning(_m(499))
            provider_name = None
        provider = (
            _pam_provider(provider_name, options, self.config)
            if provider_name
            else PasswordAuthenticationProvider(
                self.config["password"], options.get("authentication.pam.echo.response")
            )
        )
        self.transport = InformixSqliClient(
            self.config["hostname"],
            self.config["port"],
            self.config["database"],
            self.config["user"],
            self.config["password"],
            server_name=self.config["server"],
            db_locale=self.config["db_locale"],
            client_locale=self.config["client_locale"],
            tls=self.config["tls"],
            ca_file=self.config["ca_file"],
            pad_varchar=self.config["pad_varchar"],
            null_byte=self._null_byte,
            authentication_mode=authentication,
            authentication_provider=provider,
            pam_max_rounds=int(options.get("authentication.pam.max.rounds", "16")),
            login_timeout=float(options.get("authentication.login.timeout", "30")),
            redirect_enabled=_option_bool(options, "redirect.enabled", False),
            redirect_allowlist=_redirect_allowlist(options.get("redirect.allowlist", "")),
            redirect_max=int(options.get("redirect.max", "3")),
        )
        self._connected = False
        # What a frontier sample's margin rests on (_commits_reach_disk): whether the
        # connection vouches that no session buffers the database's commits, and the name
        # sysdatabases holds the database under.
        self._frontier_unbuffered_commits = _option_bool(options, _UNBUFFERED_COMMITS_OPTION, False)
        self._frontier_database_name = _sysmaster_database_name(self.config["database"])
        # Reentrant: release_connection reads the backlog hint's log position under it, and
        # in an ANSI database a session broken under that read's COMMIT WORK resets the
        # transport, which takes it again on the same thread.
        self._connect_lock = threading.RLock()
        self._operation_lock = threading.RLock()
        self._connection_lease_lost = threading.Event()
        # Orders a heartbeat's report of a lost lease against a release stopping it: held
        # for those flag and event updates alone, never across I/O or a join.
        self._lease_signal_lock = threading.Lock()
        self._connection_slot: str | None = None
        self._connection_slot_heartbeat_stop: threading.Event | None = None
        self._connection_slot_heartbeat: threading.Thread | None = None
        # Optional callback the snapshot-drain reader installs so a worker blocked in
        # ``_acquire_connection_slot`` can report "still alive, pool is turning over" up to
        # the waiting consumer's liveness watchdog. None (the default) for every other read.
        self._slot_wait_liveness: Callable[[], None] | None = None
        # Set when the slot's holder did work since the lease's last renewal (note_progress).
        self._slot_progressed = False
        # Startup jitter is one-shot: set once the first connection has applied its delay so
        # steady-state polls and reconnects are never delayed.
        self._startup_jitter_applied = False

    supports_cdc_chunking = True

    def read_changes(
        self,
        tables,
        start_lsn,
        timeout_seconds,
        max_records,
        budget=None,
        until=None,
        seconds=None,
        on_chunk=None,
    ):
        return self.read_changes_with_frontier(
            tables,
            start_lsn,
            timeout_seconds,
            max_records,
            budget=budget,
            until=until,
            seconds=seconds,
            on_chunk=on_chunk,
        ).records

    @_serialized_sqli_operation
    # pylint: disable-next=too-many-branches,too-many-locals,too-many-statements
    def read_changes_with_frontier(
        self,
        tables,
        start_lsn,
        timeout_seconds,
        max_records,
        budget=None,
        until=None,
        seconds=None,
        after=None,
        pending_frontier=None,
        on_chunk=None,
    ) -> CdcReadResult:
        # ``max_records`` is Informix's cap on one read, and the records a poll stops at;
        # ``budget`` raises the latter, for a caller that wants a backlog in one session.
        # Such a caller names where the poll stops sooner: at a commit above ``until``, or
        # after ``seconds``. A table that changes steadily never lets the session go idle,
        # so without them the poll would run until the budget is read. Unlike the budget,
        # these stop it with transactions still open, as a table with writers that overlap
        # always has: the caller resumes from the oldest of them. When ``on_chunk`` is set,
        # the session stays open across chunks and yields committed transactions in O(N)
        # linear time without re-activating until TIMEOUT or ``on_chunk`` returns False.
        budget = budget or max_records
        poll_started = time.monotonic()
        self._ensure_connected()
        pre_frontier = _sample_bridge_frontier(self)
        # Reconnect cleanly if probing sysmaster encountered a SQL error and reset SQLI.
        self._ensure_connected()
        pending_in = (
            pending_frontier
            if pending_frontier is not None
            else getattr(self, "cdc_pending_frontier", None)
        )
        frontiers = _prepare_frontiers(pending_in, pre_frontier, self)
        set_socket_timeout = getattr(self.transport, "set_socket_timeout", None)
        previous_socket_timeout = getattr(self.transport, "socket_timeout", None)
        server_row = self.transport.execute(
            "SELECT env_value FROM sysmaster:sysenv WHERE env_name='INFORMIXSERVER'"
        )[0]
        server = str(_field(server_row, "env_value", 0))
        session_row = self.transport.execute(
            f"EXECUTE FUNCTION {cdc_routine('cdc_opensess')}(?, 0, ?, ?, 1, 1)",
            (server, timeout_seconds, max_records),
        )[0]
        session = int(_field(session_row, "session_id", 0))
        if session < 0:
            # 40: cdc_opensess failed with Informix error {}
            raise InformixError(_m(40, session))
        labels: dict[int, tuple[ColumnDescriptor, ...]] = {}
        captures = []
        # The socket timeout in force: the session's own for its calls, and for each
        # read what its size can take.
        socket_timeout = session_timeout = None
        # This poll's own failure, taken where it is raised: sys.exc_info() in the teardown
        # also sees one a caller is handling, as a Volume failure's retry reads again
        # inside that failure's handler.
        active_error: BaseException | None = None
        try:
            if set_socket_timeout is not None:
                socket_timeout = session_timeout = max(
                    float(previous_socket_timeout or 30), 2 * timeout_seconds + 5.0
                )
                set_socket_timeout(socket_timeout)
            for label, capture in enumerate(tables, 1):
                native = capture["identity"]
                columns = tuple(capture["columns"])
                _expect_zero(
                    self.transport.execute(
                        f"EXECUTE FUNCTION {cdc_routine('cdc_set_fullrowlogging')}(?, 1)",
                        (native,),
                    ),
                    "cdc_set_fullrowlogging",
                )
                _expect_zero(
                    self.transport.execute(
                        f"EXECUTE FUNCTION {cdc_routine('cdc_startcapture')}(?, 0, ?, ?, ?)",
                        (session, native, ",".join(columns), label),
                    ),
                    "cdc_startcapture",
                )
                captures.append(native)
                labels[label] = tuple(_column_descriptor(c) for c in capture["descriptors"])
            _expect_zero(
                self.transport.execute(
                    f"EXECUTE FUNCTION {cdc_routine('cdc_activatesess')}(?, ?)",
                    (session, start_lsn),
                ),
                "cdc_activatesess",
            )
            parser = CdcFrameParser(int(self.options.get("cdc.max.frame.bytes", str(16 << 20))))
            # Set by the connector for one poll (_read_changes_with_reconnect), else None.
            spill = getattr(self, "cdc_spill", None)
            # The commit a stream's poll must read past, also set for one poll: its
            # checkpoint's. A stream restarts at the oldest BEGIN it has yet to process,
            # which can lie far below that commit, and the changes in between were all
            # served already. Counted against cdc.max.records, they ended the poll at a
            # moment with nothing open short of the checkpoint, every time: the reader got
            # nothing it could serve and stayed where it was for good. Such a poll reads on
            # until a later commit, or until the log goes idle, a poll bound stopping it as
            # before.
            after = after if after is not None else getattr(self, "cdc_read_after", None)
            passed = after is None
            # Such a poll leaves its changes' values undecoded until their COMMIT: one at or
            # below ``after`` ends a transaction served already, which the poll drops whole,
            # and decoding the values was most of what reading it again cost. By transaction,
            # in the order they came; decoded at a COMMIT above ``after``, or as the poll
            # ends with the transaction still open.
            defer = after is not None
            deferred: dict[int, list[dict[str, Any]]] = {}
            records = []
            budget_records = 0
            halted = False
            max_non_begin_lsn = 0
            max_commit_time: int | None = None
            reached: int | None = None
            last_lsn = 0
            safe_restart = start_lsn
            next_pending = pending_in
            chunk_buffer = TransactionBuffer() if on_chunk is not None else None
            chunk_committed: list[Any] = []
            chunk_flushed_timeout = False
            # Whether a chunk went to ``on_chunk``: then nothing reads this poll's records.
            chunk_flushed = False
            open_transactions = OpenTransactionRecords()
            max_transaction_records = int(self.options.get("cdc.max.transaction.records", "100000"))
            max_poll_records = int(self.options.get("cdc.max.poll.records", "200000"))
            max_poll_bytes = int(self.options.get("cdc.max.poll.bytes", "0"))
            read_bytes = int(self.options.get("cdc.read.bytes", "32000"))
            requested = min(read_bytes, _CDC_READ_START_BYTES)
            empty_reads = 0
            timed_out = False
            retained_bytes = 0
            # What each open transaction's changes add to retained_bytes, which they leave
            # when it spills.
            held_bytes: dict[int, int] = {}
            truncated = False
            completed_transactions = 0
            # Finished transactions no caller can use: rolled back, or committed at or below
            # ``after``, which the stream served already. Each by its BEGIN's LSN, as
            # Informix reuses transaction IDs; their records go once they are a good share
            # of the poll's (_compact_finished).
            begins: dict[int, int] = {}
            # Each transaction's records in ``records`` and what they add to retained_bytes,
            # every one of them (its BEGIN, a DISCARD and the rest), since its latest BEGIN.
            tx_records: dict[int, int] = {}
            tx_bytes: dict[int, int] = {}
            finished: set[tuple[int, int]] = set()
            finished_records = 0
            finished_bytes = 0
            metadata_labels: set[int] = set()
            # Every captured table's catalog entry, read in one batch when the first
            # metadata record arrives. Full-row logging is on for each of them by then, so
            # Informix rejects an ALTER TABLE, and the batch sees what each table's own
            # metadata record describes, as reading each table at its record did.
            capture_catalog: dict[tuple[str, str], dict[str, Any]] | None = None

            def _decode(record: dict[str, Any]) -> None:
                # A change's values, decoded where they were left undecoded (decode_frame's
                # defer_rows), with a failure named by its frame as decode_frame's is.
                frame = (record.get(DEFERRED_ROW) or (None,))[0]
                try:
                    decode_deferred(record)
                except CdcProtocolError as error:
                    if isinstance(error.__cause__, UnicodeDecodeError):
                        raise _cdc_text_error(frame, error, start_lsn) from error
                    raise _stale_capture_label_error(frame, error, start_lsn) from error

            if spill is not None:
                spill.decode = _decode

            def _spill_open(tx_id: int) -> None:
                # Its changes, and any DISCARD among them, go to the spill in order; its
                # BEGIN stays here for the transaction buffer, with a SPILLING record per
                # table so that it still shows which tables it holds open. Informix reuses
                # transaction IDs, so only what follows its latest BEGIN is its own: an
                # earlier transaction with this ID stays as it was.
                nonlocal retained_bytes
                # Its changes go to the spill, which decodes those it keeps.
                deferred.pop(tx_id, None)
                begin = max(
                    (
                        index
                        for index, r in enumerate(records)
                        if r.get("tx_id") == tx_id and r["op"] == "BEGIN"
                    ),
                    default=-1,
                )
                later = records[begin + 1 :]
                records[begin + 1 :] = [r for r in later if r.get("tx_id") != tx_id]
                own = [r for r in later if r.get("tx_id") == tx_id]
                begin_lsn = int((records[begin] if begin >= 0 else own[0])["lsn"])
                marks = [
                    {"op": "SPILLING", "tx_id": tx_id, "lsn": live, "table": table}
                    for table, live in spill.start(tx_id, begin_lsn, own).items()
                ]
                records.extend(marks)
                open_tx = None if chunk_buffer is None else chunk_buffer.transaction(tx_id)
                if open_tx is not None:
                    open_tx.records.clear()
                    open_tx.pending_before = None
                    for mark in marks:
                        chunk_buffer.feed(mark)
                # What is left of its counts: its BEGIN, and the SPILLING records, which
                # compaction drops with it as it does the transaction's other records.
                held_popped = held_bytes.pop(tx_id, 0)
                retained_bytes -= held_popped
                tx_bytes[tx_id] = max(0, tx_bytes.get(tx_id, 0) - held_popped)
                tx_records[tx_id] = (1 if begin >= 0 else 0) + len(marks)
                open_transactions.release(tx_id)

            def _stop_at_poll_bound(bound: str) -> None:
                # The poll bounds cap what one poll may retain, not how much the
                # stream may contain. An interleaved long-running transaction
                # keeps this loop reading far past cdc.max.records, so under a
                # bulk load the bound is reached routinely rather than
                # exceptionally. End the poll and return the transactions that
                # already completed: they advance the checkpoint, and the next
                # poll resumes from the oldest still-open BEGIN.
                if not completed_transactions:
                    # Nothing completed, so there is no progress to checkpoint.
                    # Returning empty would leave the flow retrying the same
                    # bound forever, so surface the stall instead.
                    # 54: A CDC poll exceeded {} before any transaction completed
                    raise InformixError(_m(54, bound))
                # 55: Informix CDC poll reached {} after {} completed transactions; ending the poll
                # early and resuming from the oldest open transaction
                logging.getLogger(__name__).warning(
                    _m(55, bound, completed_transactions),
                )

            def _spill_to_bound(over: Callable[[], bool], by_bytes: bool = False) -> None:
                # A bound reached before any transaction completed would fail the poll (54)
                # where a spill makes room: spilled, an open transaction's changes leave
                # this poll's records and their bytes. Largest first by the records it holds
                # here, its changes rolled back to a savepoint too, which stay for the spill
                # to replay: by its count of live changes, one rolled back to its start
                # again and again held 0, filled the poll, and was never spilled. Once one
                # has completed, the poll ends there as before. Under the byte bound by its
                # bytes, the record being read among them: counted by records, a wide first
                # change, not yet in them, left its transaction at its BEGIN alone (54).
                def held(tx_id: int) -> int:
                    return held_bytes.get(tx_id, 0) if by_bytes else tx_records.get(tx_id, 0) - 1

                while not completed_transactions and spill is not None and over():
                    largest = max(
                        (tx_id for tx_id in begins if not spill.holds(tx_id)),
                        key=held,
                        default=None,
                    )
                    if largest is None or held(largest) <= 0:  # its BEGIN alone
                        return
                    _spill_open(largest)

            def _compact_finished(force: bool = False) -> None:
                # A poll restarted at an old open BEGIN reads again every transaction the
                # stream served since, and a rolled-back one serves nobody. Kept, their
                # records reached a poll bound before anything new: the poll ended there,
                # or failed (54), at every poll, and a shared shard, which re-reads from
                # the same BEGIN, never got past them again. They go before a bound
                # ends the poll, once they are a quarter of what it holds, so that a pass
                # over the records always frees a good part of them; or ``force``d, before
                # a bound fails the poll (54) that what they hold may let it read on.
                nonlocal retained_bytes, finished_records, finished_bytes
                if not finished or (
                    not force
                    and finished_records * 4 < len(records)
                    and not (max_poll_bytes and finished_bytes * 4 >= retained_bytes)
                ):
                    return
                dropping: dict[int, bool] = {}
                kept = []
                for item in records:
                    if "tx_id" not in item:
                        kept.append(item)
                        continue
                    owner = int(item.get("tx_id") or 0)
                    if item["op"] == "BEGIN":
                        dropping[owner] = (owner, int(item["lsn"])) in finished
                    if not dropping.get(owner):
                        kept.append(item)
                    elif item["op"] in {"COMMIT", "ROLLBACK"}:
                        dropping[owner] = False
                records[:] = kept
                retained_bytes -= finished_bytes
                finished.clear()
                finished_records = finished_bytes = 0

            def _flush_stream_chunk(is_timeout: bool) -> bool:
                nonlocal budget_records, safe_restart, next_pending, chunk_flushed_timeout
                nonlocal chunk_flushed
                chunk_flushed = True
                clock_ok = getattr(self, "_frontier_clock_ok", True)
                safe_restart, next_pending = _resolve_safe_restart(
                    safe_restart,
                    max_non_begin_lsn,
                    max_commit_time,
                    reached if is_timeout else None,
                    frontiers,
                    clock_ok=clock_ok,
                )
                _compact_finished(force=True)
                to_emit = list(chunk_committed)
                chunk_committed.clear()
                budget_records = 0
                if is_timeout:
                    chunk_flushed_timeout = True
                return bool(
                    on_chunk(
                        to_emit,
                        chunk_buffer,
                        is_timeout,
                        reached if is_timeout else None,
                        last_lsn,
                        safe_restart,
                        next_pending,
                    )
                )

            # cdc.max.records is a soft boundary: once crossed, finish every
            # transaction already observed so a transaction larger than the
            # native boundary can make progress. An idle open transaction is
            # still bounded by Informix's TIMEOUT control frame.
            while (
                (on_chunk is not None or budget_records < budget or open_transactions or not passed)
                and not halted
                and empty_reads < 1
                and not timed_out
                and not truncated
            ):
                if socket_timeout is not None:
                    # As long as this read can take: cdc.timeout for each record it needs.
                    needed = min(max_records, requested // _CDC_RECORD_MIN_BYTES + 1)
                    wanted = max(
                        float(previous_socket_timeout or 30), timeout_seconds * needed + 5.0
                    )
                    if wanted != socket_timeout:
                        socket_timeout = wanted
                        set_socket_timeout(wanted)
                read_started = time.monotonic()
                chunk = self.transport.read_lodata(session, requested)
                read_seconds = time.monotonic() - read_started
                if len(chunk) >= requested and read_seconds < _CDC_READ_GROW_SECONDS:
                    requested = min(read_bytes, requested * 2)
                elif read_seconds > _CDC_READ_SHRINK_SECONDS:
                    # The backlog is read: what comes now comes at the table's own pace,
                    # and a read any larger than the start waits for it again.
                    requested = min(read_bytes, _CDC_READ_START_BYTES)
                if not chunk:
                    empty_reads += 1
                    continue
                empty_reads = 0
                for frame in parser.feed(chunk):
                    try:
                        record = decode_frame(
                            frame,
                            labels,
                            null_byte=getattr(self, "_null_byte", "keep"),
                            defer_rows=defer,
                        )
                    except CdcProtocolError as error:
                        if isinstance(error.__cause__, UnicodeDecodeError):
                            raise _cdc_text_error(frame, error, start_lsn) from error
                        raise _stale_capture_label_error(frame, error, start_lsn) from error
                    size = 0
                    if max_poll_bytes and not (
                        # A spilled transaction's changes are not retained.
                        spill is not None
                        and record["op"] in _DATA_OPS
                        and spill.holds(int(record.get("tx_id") or 0))
                    ):
                        # Not its values left undecoded: the frame is counted, and the layout
                        # is every change's of the table (as ``seen``, it is not walked).
                        size = len(frame) + _deep_size(
                            record, {id(record[DEFERRED_ROW])} if DEFERRED_ROW in record else None
                        )
                        retained_bytes += size
                        # A DISCARD goes with the changes when the transaction spills.
                        if record["op"] in _DATA_OPS or record["op"] == "DISCARD":
                            held = int(record.get("tx_id") or 0)
                            held_bytes[held] = held_bytes.get(held, 0) + size
                    if max_poll_bytes and retained_bytes > max_poll_bytes:
                        _compact_finished()
                        _spill_to_bound(lambda: retained_bytes > max_poll_bytes, by_bytes=True)
                        if retained_bytes > max_poll_bytes:
                            _compact_finished(force=not completed_transactions)
                    if max_poll_bytes and retained_bytes > max_poll_bytes:
                        _stop_at_poll_bound(f"cdc.max.poll.bytes={max_poll_bytes}")
                        truncated = True
                        break
                    if record["op"] == "TIMEOUT":
                        # Informix represents an idle CDC timeout as a real,
                        # non-empty protocol frame. Treat it as the terminal
                        # condition for this finite poll instead of waiting for
                        # max_records timeout frames.
                        timed_out = True
                        if "lsn" in record:
                            reached = int(record["lsn"])
                    if "lsn" in record:
                        rec_lsn = int(record["lsn"])
                        last_lsn = max(last_lsn, rec_lsn)
                        if record["op"] not in _NON_DATA_FRONTIER_OPS:
                            max_non_begin_lsn = max(max_non_begin_lsn, rec_lsn)
                    label = record.get("label", record.get("capture_label"))
                    if record["op"] == "METADATA" and label in labels:
                        if label in metadata_labels:
                            # 56: Informix emitted a second CDC metadata layout for capture label
                            # {}; run a full refresh before continuing
                            raise InformixError(_m(56, label))
                        descriptors = {column.name: column for column in labels[label]}
                        encoding = next(iter(descriptors.values())).encoding
                        names = metadata_column_names(record["metadata"], encoding)
                        if set(names) != set(descriptors):
                            # 57: CDC metadata for capture label {} does not match the requested
                            # columns
                            raise InformixError(_m(57, label))
                        if capture_catalog is None:
                            capture_catalog = self._describe_tables(
                                {self._capture_table(capture)[1:] for capture in tables}
                            )
                        self._assert_capture_layout(tables[label - 1], encoding, capture_catalog)
                        labels[label] = tuple(descriptors[name] for name in names)
                        metadata_labels.add(label)
                    if label and 1 <= label <= len(tables):
                        record["table"] = tables[label - 1]["logical_identity"]
                    if len(records) >= max_poll_records:
                        _compact_finished()
                        _spill_to_bound(lambda: len(records) >= max_poll_records)
                        if len(records) >= max_poll_records:
                            _compact_finished(force=not completed_transactions)
                    if len(records) >= max_poll_records:
                        _stop_at_poll_bound(f"cdc.max.poll.records={max_poll_records}")
                        truncated = True
                        break
                    # A transaction that outgrew cdc.spill.records keeps its changes on
                    # the staging Volume (see _CdcSpill), not in this poll's records.
                    tx_id = int(record.get("tx_id") or 0)
                    spilling = spill is not None and spill.holds(tx_id)
                    if spilling and record["op"] in _DATA_OPS:
                        if spill.add(record):
                            mark = {
                                "op": "SPILLING",
                                "tx_id": tx_id,
                                "lsn": int(record["lsn"]),
                                "table": record.get("table"),
                            }
                            records.append(mark)
                            if chunk_buffer is not None:
                                chunk_buffer.feed(mark)
                    else:
                        records.append(record)
                        if "tx_id" in record:
                            tx_records[tx_id] = tx_records.get(tx_id, 0) + 1
                            tx_bytes[tx_id] = tx_bytes.get(tx_id, 0) + size
                        if DEFERRED_ROW in record:
                            deferred.setdefault(tx_id, []).append(record)
                        if chunk_buffer is not None and record["op"] != "COMMIT":
                            chunk_buffer.feed(record)
                    if record["op"] == "COMMIT":
                        if record.get("timestamp") is not None:
                            ts = int(record["timestamp"])
                            max_commit_time = (
                                ts if max_commit_time is None else max(max_commit_time, ts)
                            )
                        # Progress is a commit past the one the poll must read past: those
                        # at or below it were served, and the stream drops them. Counted,
                        # a bound reached on them ended the poll with nothing it could
                        # serve, and the stream returned its start for good, as if caught up.
                        if after is None or int(record["lsn"]) > after:
                            completed_transactions += 1
                        passed = passed or int(record["lsn"]) > after
                        if until is not None and int(record["lsn"]) > until:
                            halted = True
                    # Count only work past ``after`` toward the soft record budget so a
                    # restart from an earlier BEGIN does not burn the budget on already-
                    # served records and stop after a single new transaction.
                    if passed and record["op"] not in {"METADATA", "TIMEOUT"}:
                        budget_records += 1
                    if record["op"] == "BEGIN":
                        # A new transaction under a reused ID: none of the last one's changes.
                        deferred.pop(tx_id, None)
                        open_transactions.begin(tx_id)
                        held_bytes.pop(tx_id, None)
                        begins[tx_id] = int(record["lsn"])
                        # A new transaction under a reused ID: only its BEGIN so far.
                        tx_records[tx_id], tx_bytes[tx_id] = 1, size
                    elif record["op"] in _DATA_OPS and not spilling:
                        open_transactions.append(tx_id, int(record["lsn"]))
                        if spill is not None and open_transactions.held(tx_id) > spill.threshold:
                            _spill_open(tx_id)
                    elif record["op"] == "DISCARD":
                        open_transactions.discard(tx_id, int(record["lsn"]))
                        if spilling:
                            spill.discard(tx_id, int(record["lsn"]))
                        if tx_id in deferred:
                            # Taken back, they are never decoded: the transaction buffer drops
                            # them, and what is left undecoded goes from the records.
                            deferred[tx_id] = [
                                item
                                for item in deferred[tx_id]
                                if int(item["lsn"]) < int(record["lsn"])
                            ]
                    elif record["op"] in {"COMMIT", "ROLLBACK"}:
                        pending = deferred.pop(tx_id, ())
                        if record["op"] == "COMMIT" and (
                            after is None or int(record["lsn"]) > after
                        ):
                            for item in pending:
                                _decode(item)
                            if pending and max_poll_bytes:
                                # Counted as a decoded change is, and with its transaction, so
                                # that compacting it takes them off again.
                                added = sum(_deep_size(item["row"]) for item in pending)
                                retained_bytes += added
                                tx_bytes[tx_id] = tx_bytes.get(tx_id, 0) + added
                            if pending and chunk_buffer is not None:
                                chunk_buffer.resolve(tx_id)
                        elif pending and chunk_buffer is not None:
                            # Served already: it goes as a commit with no changes, which nothing
                            # takes (read_after), their values never decoded.
                            chunk_buffer.strip(tx_id)
                        open_transactions.finish(tx_id)
                        held_bytes.pop(tx_id, None)
                        begin = begins.pop(tx_id, None)
                        held = tx_records.pop(tx_id, 0)
                        freed = tx_bytes.pop(tx_id, 0)
                        if spilling and record["op"] == "ROLLBACK":
                            spill.drop(tx_id)
                        elif spilling:
                            # Ahead of the COMMIT, so the transaction carries its pages.
                            pages = spill.finish(tx_id, int(record["lsn"]))
                            records[-1:-1] = pages
                            held += len(pages)
                            if chunk_buffer is not None:
                                for page in pages:
                                    chunk_buffer.feed(page)
                        if chunk_buffer is not None and record["op"] == "COMMIT":
                            done = chunk_buffer.feed(record)
                            if done is not None:
                                chunk_committed.append(done)
                        # A spilled transaction finishes the same way: nobody uses it.
                        if begin is not None and (
                            chunk_buffer is not None
                            or record["op"] == "ROLLBACK"
                            or (after is not None and int(record["lsn"]) <= after)
                        ):
                            finished.add((tx_id, begin))
                            finished_records += held
                            finished_bytes += freed
                    while (
                        spill is not None
                        and open_transactions.buffered > max_transaction_records
                        and open_transactions.held(open_transactions.largest())
                    ):
                        # Interleaved transactions, none past cdc.spill.records alone, hold
                        # more than the bound between them: spill the largest.
                        _spill_open(open_transactions.largest())
                    if open_transactions.buffered > max_transaction_records:
                        # 58: An open CDC transaction exceeded cdc.max.transaction.records={}
                        raise InformixError(_m(58, max_transaction_records))
                    if timed_out:
                        # Ignore anything following the terminal timeout in this
                        # session. The checkpoint remains at the last complete
                        # transaction, so a later poll safely replays it.
                        break
                    if halted:
                        # As far as the caller asked: what follows is the next poll's.
                        break
                halted = halted or (
                    passed and seconds is not None and time.monotonic() - poll_started > seconds
                )
                if on_chunk is not None:
                    if timed_out:
                        _flush_stream_chunk(True)
                    elif (
                        budget_records >= budget
                        and passed
                        and chunk_committed
                        and not (halted or truncated)
                    ):
                        if not _flush_stream_chunk(False):
                            halted = True
            # The transactions still open: their changes are decoded, as they would have been
            # as they came, for a caller that reads the poll's records. A shard's session that
            # hands its transactions over (on_chunk), as it has or does below, takes only the
            # tables of those still open (_note_open_state), and reads them again whole once
            # they commit. What is left undecoded is changes of transactions served already,
            # which go as compaction drops them.
            handed_over = on_chunk is not None and (
                chunk_flushed or (not chunk_flushed_timeout and (chunk_committed or timed_out))
            )
            for tx_id, pending in () if handed_over else deferred.items():
                for item in pending:
                    _decode(item)
                if chunk_buffer is not None:
                    chunk_buffer.resolve(tx_id)
            deferred.clear()
            if defer:
                records[:] = [item for item in records if DEFERRED_ROW not in item]
            safe_restart, next_pending = _resolve_safe_restart(
                safe_restart,
                max_non_begin_lsn,
                max_commit_time,
                reached if timed_out else None,
                frontiers,
                clock_ok=getattr(self, "_frontier_clock_ok", True),
            )
            if (
                on_chunk is not None
                and not chunk_flushed_timeout
                and (chunk_committed or timed_out)
            ):
                _flush_stream_chunk(timed_out)
            self.last_safe_restart = safe_restart
            self.last_pending_frontier = next_pending
            _note_frontier_hold(
                self.__dict__.setdefault("_frontier_hold_tracker", {}),
                start_lsn,
                safe_restart,
                pre_frontier,
                page_bytes=int(
                    getattr(self, "_frontier_log_page_bytes", _LOG_PAGE_SIZE) or _LOG_PAGE_SIZE
                ),
            )
            # A poll that reached cdc.max.records with every transaction complete stops on
            # purpose, so its last cdc.read.bytes read can end inside the next record. Like a
            # truncated poll, it leaves that partial frame for the next poll, which
            # replays from the last complete transaction.
            stopped_at_budget = (budget_records >= budget and not open_transactions and passed) or (
                on_chunk is not None and halted
            )
            if parser.buffered_bytes and not (
                timed_out or truncated or stopped_at_budget or halted
            ):
                # 59: CDC read ended with an incomplete native frame
                raise InformixError(_m(59))
            return CdcReadResult(
                records=records,
                safe_restart=safe_restart,
                pending_frontier=next_pending,
            )
        except BaseException as error:
            active_error = error
            raise
        finally:
            cleanup_errors = []
            if set_socket_timeout is not None and socket_timeout != session_timeout:
                # A large read's timeout is not for the calls that end the session: they
                # answer at once or have stalled.
                try:
                    set_socket_timeout(session_timeout)
                except Exception as error:
                    cleanup_errors.append(error)
            lease_lost = getattr(self, "_connection_lease_lost", None)
            if lease_lost is None or not lease_lost.is_set():
                for native in captures:
                    if _transport_closed(self.transport):
                        # A failed call closed the connection, and the CDC session with
                        # it: the calls left could fail only for want of a connection.
                        break
                    try:
                        _expect_zero(
                            self.transport.execute(
                                f"EXECUTE FUNCTION {cdc_routine('cdc_endcapture')}(?, 0, ?)",
                                (session, native),
                            ),
                            "cdc_endcapture",
                        )
                    except Exception as error:  # preserve an active CDC failure
                        cleanup_errors.append(error)
                if not _transport_closed(self.transport):
                    try:
                        _expect_zero(
                            self.transport.execute(
                                f"EXECUTE FUNCTION {cdc_routine('cdc_closesess')}(?)",
                                (session,),
                            ),
                            "cdc_closesess",
                        )
                    except Exception as error:  # preserve an active CDC failure
                        cleanup_errors.append(error)
            # Put the timeout back after a lost lease too: the client keeps it for every
            # later connection, so a skipped restore made it the new default.
            if set_socket_timeout is not None and previous_socket_timeout is not None:
                try:
                    set_socket_timeout(float(previous_socket_timeout))
                except Exception as error:
                    cleanup_errors.append(error)
            if cleanup_errors:
                self._settle_poll_cleanup(cleanup_errors, active_error)

    def _settle_poll_cleanup(
        self, cleanup_errors: list[BaseException], active_error: BaseException | None
    ) -> None:
        # Docstring: What a CDC poll's failed session teardown comes to: a note on the
        # poll's own failure, or after a whole read a failure of its own (60) -- unless the
        # connection dropped or stalled, which no reconnect loop retried (the 60 failed the
        # flow). The session ends with the connection: it is dropped, keeping the slot, so
        # the next poll reconnects, as a validation's teardown does (41), and the poll
        # returns what it read.

        if active_error is not None:
            for error in cleanup_errors:
                add_informix_exception_note(
                    active_error, f"Informix CDC cleanup also failed: {error}"
                )
            return
        if not all(_is_timeout_error(e) or reconnectable_error(e) for e in cleanup_errors):
            # 60: Informix CDC session cleanup failed
            raise InformixError(_m(60)) from cleanup_errors[0]
        self.reset_transport()
        # 483: Informix CDC poll read its changes, but ending its session failed on a
        # dropped or stalled connection; resetting the transport, which ends the session
        logging.getLogger(__name__).warning(_m(483), exc_info=cleanup_errors[0])
