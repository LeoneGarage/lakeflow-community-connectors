"""The bridge's sessions: connecting, connection slots, transactions and the catalog."""

from __future__ import annotations

import codecs
import contextlib
import functools
import hashlib
import logging
import os
import random
import secrets
import stat
import tempfile
import threading
import time
from typing import Any, Callable

from databricks.labs.community_connector.sources.informix.informix_host_sharing import (
    _field,
    _sysmaster_database_name,
    _transport_closed,
)
from databricks.labs.community_connector.sources.informix.informix_keys import (
    _option_bool,
    _resolve_daemon_reservation,
    _resolve_snapshot_reader_threads,
)
from databricks.labs.community_connector.sources.informix.informix_options import (
    _CONNECTION_BACKLOG_RANK_LEVELS,
    _CONNECTION_HINT_MAX_AGE_SECONDS,
    _CONNECTION_LIMIT_CONFIG_VERSION,
    _CONNECTION_SLOT_HEARTBEAT_SECONDS,
    _CONNECTION_SLOT_JOIN_SECONDS,
    _CONNECTION_SLOT_LEASE_SECONDS,
    _CONNECTION_STARTUP_JITTER_OPTION,
    _DAEMON_RESERVATION_OPTION,
    _DAEMON_SLOT_MARKER_OPTION,
    _DEFAULT_CONNECTION_WAIT_TIMEOUT_SECONDS,
    _DEFAULT_DAEMON_CONNECTION_RESERVATION,
    _DEFAULT_MAX_CONCURRENT_CONNECTIONS,
    _LAKEBASE_ENDPOINT_HINT_KEY,
    _LAKEBASE_SWEEP_MAX_SECONDS,
    _LAKEBASE_SWEEP_MIN_SECONDS,
    _LAKEBASE_WAITER_CONNECTION,
    _LAKEBASE_WAITER_STATE,
    _LAKEBASE_WAITER_TTL_SECONDS,
    _POISON_OPERATION_LOCK_SECONDS,
    _SLOT_CLAIM_RECONNECTS,
    _SLOT_CLASS_CDC_DAEMON,
    _SLOT_CLASS_CONSUMER,
    _SLOT_CLASS_COUNT,
    _SLOT_CLASS_SNAPSHOT_DAEMON,
    _SNAPSHOT_DAEMON_SLOT_MARKER_OPTION,
    InformixError,
    _lakebase_waiter_lock,
    _m,
)
from databricks.labs.community_connector.sources.informix.informix_registration import (
    _SLOT_SWEEP_RANK_FLOOR,
    ConnectionCapacityUnavailable,
    _open_state_connection,
)
from databricks.labs.community_connector.sources.informix.informix_transactions import (
    _open_state_directory,
    _remove_candidate_tree_at,
)
from databricks.labs.community_connector.sources.informix.lakebase_state import (
    connection_lost_error_types,
)
from databricks.labs.community_connector.sources.informix.lakebase_state_store import (
    LakebaseState,
    acquire_slot,
    dequeue_waiter,
    enqueue_waiter,
    heartbeat_slot,
    heartbeat_waiter,
    pool_progress_token,
    publish_backlog_hint,
    publish_connection_limit,
    read_backlog_hints,
    read_connection_limit,
    release_slot,
)
from databricks.labs.community_connector.sources.informix.lakebase_workspace import seed_slots
from databricks.labs.community_connector.sources.informix.sqli_codec import (
    SqliProtocolError,
    SqliTransportError,
    add_informix_exception_note,
    informix_locale_encoding,
)

try:
    import fcntl
except ImportError:  # no flock: catalog lookups go uncapped (_take_lookup_permit)
    fcntl = None  # type: ignore[assignment]

# A catalog lookup's connect refused is tried this many times more, the wait doubling from
# about this many seconds (_connect_lookup_transport).
_LOOKUP_REFUSED_RETRIES = 3
_LOOKUP_REFUSED_BACKOFF_SECONDS = 1.0
# How long a lookup waiting for one of the host's permits sleeps between looks.
_LOOKUP_PERMIT_POLL_SECONDS = (0.1, 0.4)
# Whether this process said already that it can't cap its lookups.
_LOOKUP_PERMITS_UNAVAILABLE: list[bool] = []


def _lookup_permit_directory() -> str:
    # Docstring: The directory of this host's catalog-lookup permits, made if it is missing:
    # this user's alone, as the CDC host-sharing endpoints' is.

    directory = os.path.join(tempfile.gettempdir(), f"informix-connect-permits-{os.getuid()}")
    os.makedirs(directory, mode=0o700, exist_ok=True)
    info = os.lstat(directory)
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        # 143: {} is not a directory only this user can access
        raise PermissionError(_m(143, directory))
    return directory


def _free_lookup_permit(directory: str, key: str, count: int) -> int | None:
    # Docstring: A descriptor holding one of the endpoint's ``count`` permits, or None when
    # every one is held. A permit is an exclusive flock on its file, which its process
    # loses as it ends, however it ends. Looked at in a random order, so the waiters don't
    # all try the first.

    flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    for index in random.sample(range(count), count):
        descriptor = os.open(os.path.join(directory, f"{key}.{index}.lock"), flags, 0o600)
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(descriptor)
            continue
        except BaseException:
            os.close(descriptor)
            raise
        return descriptor
    return None


def _acquire_unless(lock, wait: float, superseded: Callable[[], bool]) -> bool | None:
    # Docstring: Take ``lock`` within ``wait`` seconds, in steps: True once taken, False once
    # the wait ran out, None once ``superseded``.

    deadline = time.monotonic() + wait
    while True:
        if lock.acquire(timeout=max(0.0, min(0.1, deadline - time.monotonic()))):
            return True
        if superseded():
            return None
        if time.monotonic() >= deadline:
            return False


class _BridgeSessionMixin:
    # Docstring: The bridge's sessions: connecting, connection slots and transactions (the
    # catalog reads are _BridgeCatalogMixin's).

    def _call_flag(self, name: str, default: Any = None) -> Any:
        # Docstring: What the connector's call under way set for this thread: a capacity
        # bypass, a slot-wait budget, a backlog rank (the connector's _call_context).
        return getattr(getattr(self, "_call_context", None), name, default)

    def _apply_startup_jitter(self) -> None:
        # Docstring: Sleep a one-time jittered delay before this reader's first connection.
        #
        # Spreads a pipeline's startup connection/CDC-session opens over a window so dozens of
        # flows do not hit syscdcv1 simultaneously. One-shot per reader instance: the flag is
        # set before sleeping, so a failed connect that retries does not re-delay, and every
        # connection after the first is immediate.

        if getattr(self, "_startup_jitter_applied", True):
            return
        self._startup_jitter_applied = True
        try:
            jitter = float(self.options.get(_CONNECTION_STARTUP_JITTER_OPTION, "0") or 0)
        except (TypeError, ValueError):
            jitter = 0.0
        if jitter > 0:
            time.sleep(random.uniform(0, jitter))

    def _ensure_connected(self) -> None:
        # Tests and injected bridges built with ``object.__new__`` already
        # supply a ready transport and intentionally bypass ``__init__``.
        if getattr(self, "_connected", True):
            transport = getattr(self, "transport", None)
            if not (self.__dict__.get("_connected") and _transport_closed(transport)):
                return
            # The client closed itself under a call that returned: a command done and then
            # SQ_EXIT, the server ending the session. Taken for connected, the next query
            # failed, "session is not open", where a caller without a reconnect loop gave up.
            # Connected again, the slot kept, as after reset_transport.
            self.reset_transport()
        with self._connect_lock:
            if self._connected:
                return
            lease_lost = self.__dict__.get("_connection_lease_lost")
            if lease_lost is not None and lease_lost.is_set():
                # A retry reconnecting in place inside an operation: with the slot not yet
                # given back, its session was outside max.concurrent.connections, and with
                # it given back, it claimed another for a result the operation discards.
                # 12: Informix connection-capacity lease was lost before the SQLI operation
                raise ConnectionCapacityUnavailable(_m(12))
            # Before acquiring a slot -- a jittering reader holds nothing while it waits.
            self._apply_startup_jitter()
            bypass_capacity = bool(self._call_flag("bypass_capacity", False))
            # A reconnect after reset_transport still holds its slot and heartbeat; claiming
            # another would strand the first, renewed until the process exits. Its connect
            # failing keeps it too, for the retry: release_connection frees it in the end.
            held = getattr(self, "_lakebase_slot", None) is not None
            if not bypass_capacity and not held:
                # A lookup's permit left from a session reset in place: a read on the
                # bridge holds its slot alone.
                self._give_back_lookup_permit()
                self._claim_connection_slot()
            elif not held:
                self._take_lookup_permit()
            try:
                if bypass_capacity and not held:
                    self._connect_lookup_transport()
                else:
                    self._connect_transport()
                if _transport_closed(self.transport):
                    # A setup command the server ended the session after (SQ_EXIT): a lost
                    # connection, not one ready.
                    raise SqliTransportError("Informix ended the SQLI session during setup")
                if lease_lost is not None and lease_lost.is_set():
                    # Lost while it connected: the session it opened is outside
                    # max.concurrent.connections, and the poisoning waited behind this lock.
                    # 12: Informix connection-capacity lease was lost before the SQLI operation
                    raise ConnectionCapacityUnavailable(_m(12))
                self._connected = True
            except BaseException:  # interrupted too: the socket and slot go as for a failure
                # The session may be open already: a check after the login failed. Not
                # closed, it stayed open on the server while its slot went to another
                # reader, outside max.concurrent.connections, and release_connection
                # skips a bridge that is not connected.
                close = getattr(self.transport, "close", None)
                if callable(close):
                    with contextlib.suppress(Exception):
                        close()
                if not held:
                    # No Postgres I/O for a lease already lost: its release is a no-op.
                    self._release_connection_slot(
                        release=not (lease_lost is not None and lease_lost.is_set())
                    )
                    self._settle_released_lease_loss()
                raise

    def _take_lookup_permit(self) -> None:
        # Docstring: Hold one of this host's max.concurrent.connections permits for a catalog
        # lookup's session, until the session is given back (_release_connection_slot).
        #
        # Lookups take no Lakebase slot, so a pipeline's startup is never queued behind
        # running reads; with nothing in their place, every flow's schema lookup connected
        # at once, three connections a table, and a path that turns a burst away refused
        # them all. The permits are kept per endpoint, as the slots are. One kept across a
        # reconnect in place is the session's still. Without flock or a directory to keep
        # them in, the lookups go uncapped rather than fail. Held as a file, which closes,
        # and so gives the permit back, with a bridge dropped unreleased.

        if self.__dict__.get("_lookup_permit") is not None or fcntl is None:
            return
        count = int(
            self.options.get("max.concurrent.connections", str(_DEFAULT_MAX_CONCURRENT_CONNECTIONS))
        )
        timeout = float(
            self.options.get(
                "connection.wait.timeout.seconds", str(_DEFAULT_CONNECTION_WAIT_TIMEOUT_SECONDS)
            )
        )
        key = hashlib.sha256(self._connection_identity().encode()).hexdigest()[:24]
        deadline = time.monotonic() + timeout
        try:
            directory = _lookup_permit_directory()
            while True:
                descriptor = _free_lookup_permit(directory, key, count)
                if descriptor is not None:
                    self._lookup_permit = os.fdopen(descriptor, "r+b", buffering=0)
                    return
                if time.monotonic() >= deadline:
                    # 529: Timed out after {:g} seconds waiting for one of this host's {}
                    # Informix connections for catalog lookups: other lookups held them all.
                    # Raise connection.wait.timeout.seconds or max.concurrent.connections
                    raise ConnectionCapacityUnavailable(_m(529, timeout, count))
                pause = random.uniform(*_LOOKUP_PERMIT_POLL_SECONDS)
                time.sleep(min(pause, max(0.0, deadline - time.monotonic())))
        except OSError:
            if not _LOOKUP_PERMITS_UNAVAILABLE:
                _LOOKUP_PERMITS_UNAVAILABLE.append(True)
                # 530: Cannot keep this host's Informix catalog-lookup permits; the lookups'
                # connections on this host are not capped
                logging.getLogger(__name__).warning(_m(530), exc_info=True)

    def _give_back_lookup_permit(self) -> None:
        permit = self.__dict__.pop("_lookup_permit", None)
        if permit is not None:
            with contextlib.suppress(OSError):
                permit.close()

    def _connect_lookup_transport(self) -> None:
        # Docstring: Connect a catalog lookup's session, trying a refused connect again
        # (_LOOKUP_REFUSED_RETRIES, the wait doubling, jittered), the permit held, so a
        # path that turned a burst away takes it once the burst has passed. Only refused:
        # a timeout, TLS, login or name failure fails as before.

        started = time.monotonic()
        for attempt in range(_LOOKUP_REFUSED_RETRIES + 1):
            try:
                self._connect_transport()
                return
            except ConnectionRefusedError as error:
                if attempt == _LOOKUP_REFUSED_RETRIES:
                    # 531: The connect was refused on each of {} attempts over {:.1f} s
                    add_informix_exception_note(
                        error, _m(531, attempt + 1, time.monotonic() - started)
                    )
                    raise
                close = getattr(self.transport, "close", None)
                if callable(close):
                    with contextlib.suppress(Exception):
                        close()
                time.sleep(_LOOKUP_REFUSED_BACKOFF_SECONDS * 2**attempt * random.uniform(0.5, 1.5))

    def _claim_connection_slot(self) -> None:
        # Docstring: Claim a connection slot for _ensure_connected, within the read's wait.

        budget = self._call_flag("attempt_budget")
        budget = float(budget) if budget else None
        # Lakebase can reap the state connection while this bridge sits idle
        # between reads, or drop it during a long wait for a slot, which psycopg
        # reports only once a query fails: reopen it and claim again. A live
        # connection's error is real. The wait as a whole keeps its limit: each
        # further claim gets what is left of it, not the whole of it again.
        limit = float(
            self.options.get(
                "connection.wait.timeout.seconds",
                str(_DEFAULT_CONNECTION_WAIT_TIMEOUT_SECONDS),
            )
        )
        limit = limit if budget is None else min(limit, budget)
        started, remaining = time.monotonic(), budget
        # A daemon with no budget of its own waits by turnover: its limit is a
        # window without any slot changing hands, begun again at each claim (see
        # _acquire_connection_slot), not a span of wall-clock time to share out.
        # Given what was left of that time, at least a second, a claim after a
        # long wait on a pool turning over failed within that second.
        turnover = budget is None and any(
            self.options.get(marker) == "true"
            for marker in (_DAEMON_SLOT_MARKER_OPTION, _SNAPSHOT_DAEMON_SLOT_MARKER_OPTION)
        )
        try:
            for attempt in range(_SLOT_CLAIM_RECONNECTS + 1):
                try:
                    self._acquire_connection_slot(remaining)
                    break
                except connection_lost_error_types():
                    connection = getattr(self, "_lakebase_conn", None)
                    if connection is not None and not connection.closed:
                        raise
                    if attempt >= _SLOT_CLAIM_RECONNECTS:
                        raise
                    # Closed by the client, it still held its descriptor until collected.
                    if connection is not None:
                        with contextlib.suppress(Exception):
                            connection.close()
                    self._lakebase_conn = None
                    remaining = None if turnover else max(limit - (time.monotonic() - started), 1.0)
        except BaseException:
            # Interrupted after the claim (its ticket's give-back, a cancelled
            # task): the slot and its heartbeat go, as a failed connect's do.
            if getattr(self, "_lakebase_slot", None) is not None:
                self._release_connection_slot()
            raise

    def _session_probe_failed(self, error: BaseException) -> None:
        # Docstring: After a session setup statement failed: raise if the connection broke or
        # its slot's lease was lost; otherwise connect again, since a refused statement ends
        # the SQLI session. A broken connection is not taken for a refusal: the caller
        # retries, and the probe runs again on the next connection.

        if isinstance(error, (SqliTransportError, OSError)):
            raise error
        lease_lost = getattr(self, "_connection_lease_lost", None)
        if lease_lost is not None and lease_lost.is_set():
            raise error
        close = getattr(self.transport, "close", None)
        if callable(close):
            with contextlib.suppress(Exception):
                close()
        connect = getattr(self.transport, "connect", None)
        if callable(connect):
            connect()
            if lease_lost is not None and lease_lost.is_set():
                # Lost while it connected again: no further setup on a session outside
                # max.concurrent.connections (_ensure_connected closes it).
                # 12: Informix connection-capacity lease was lost before the SQLI operation
                raise ConnectionCapacityUnavailable(_m(12))

    def _end_ansi_transaction(self, *, rollback: bool = False) -> None:
        # Docstring: End the transaction an operation's statements opened in an ANSI database,
        # where every statement opens one and it keeps what it read locked until a COMMIT
        # WORK. Left open, a CDC shard leader's catalog and log position reads held their
        # locks on systables and the rest through a whole catch-up, and DDL on the tables
        # waited. A snapshot's transaction ends itself (_repeatable_read_transaction). A
        # failed operation's is rolled back.

        lost = self.__dict__.get("_connection_lease_lost")
        if lost is not None and lost.is_set():
            # The lease's poisoning closes the session, which ends the transaction: a COMMIT
            # sent first held the operation lock that poisoning waits for, up to 30 s more.
            return
        if self.__dict__.get("_is_ansi_database") and getattr(self.transport, "uncommitted", False):
            try:
                self.transport.execute_command("ROLLBACK WORK" if rollback else "COMMIT WORK")
            except (SqliProtocolError, OSError):
                # A session that broke under it ended its transaction, and the operation
                # stands: it read and returned. The next one connects again.
                self.reset_transport()

    def _connect_transport(self) -> None:
        connect = getattr(self.transport, "connect", None)
        if connect:
            connect()
        lease_lost = self.__dict__.get("_connection_lease_lost")
        if lease_lost is not None and lease_lost.is_set():
            # The lease went while the login ran: no setup statement on a session outside
            # max.concurrent.connections (_ensure_connected closes it).
            # 12: Informix connection-capacity lease was lost before the SQLI operation
            raise ConnectionCapacityUnavailable(_m(12))
        self._check_database_locale()
        # Whether each operation's transaction is the bridge's to end (_end_ansi_transaction):
        # known only to a snapshot's before, which a shard leader's reader never reads.
        execute = getattr(self.transport, "execute", None)
        if (
            self.__dict__.get("_is_ansi_database") is None
            and not self.__dict__.get("_ansi_probe_refused")
            and callable(execute)
        ):
            try:
                rows = execute(
                    "SELECT is_ansi FROM sysmaster:sysdatabases WHERE name = ?",
                    (_sysmaster_database_name(self.config["database"]),),
                )
                # Unknown where no row says (a restricted view of sysmaster): left for the
                # snapshot to ask, which fails on it (47), not taken for a database without.
                if len(rows) == 1:
                    self._is_ansi_database = bool(int(_field(rows[0], "is_ansi", 0)))
            except (SqliProtocolError, OSError) as error:
                self._session_probe_failed(error)
                # Refused, not asked again: the refusal ended the session, and each later
                # connect opened two, as the locale and newline probes don't.
                self._ansi_probe_refused = True
            except (AttributeError, KeyError, TypeError, ValueError):
                pass  # left to the first snapshot to find out, as before
        # Informix takes a string value as a quoted literal within the statement, and by
        # default (ALLOW_NEWLINE 0) refuses one that holds a newline with -282, which
        # also ends the session. A keyset bound or a looked-up key can hold one. The
        # procedure allows them for this session (probed on 14.10: it must be sent as a
        # command, and a value with a newline then compares as any other).
        command = getattr(self.transport, "execute_command", None)
        if not callable(command):
            return
        if not self.__dict__.get("_newline_refused"):
            try:
                command("EXECUTE PROCEDURE ifx_allow_newline('t')")
            except Exception as error:  # pylint: disable=broad-except
                # A refusal ends the session: connect again, and do not ask a second time.
                # A broken connection or a lost lease is no refusal: _session_probe_failed
                # raises for those, before anything is marked (a lease shutdown closing the
                # client shows as "session is not open", which is neither).
                self._session_probe_failed(error)
                self._newline_refused = True
                # 446: Informix did not allow newlines in quoted strings for this session
                # ({}); a string value that holds a newline fails with SQL error -282
                logging.getLogger(__name__).warning(_m(446, error))
        # In an ANSI database the probes opened a transaction: ended here, as an operation's
        # is, so that one connecting outside an operation does not hold its locks. A failure
        # fails the connect.
        if self.__dict__.get("_is_ansi_database") and getattr(self.transport, "uncommitted", False):
            command("COMMIT WORK")

    def _check_database_locale(self) -> None:
        # Docstring: Fail a DB_LOCALE whose codeset is not the database's.
        #
        # The server sends every text in the database's codeset, and the client decodes it
        # in that of its DB_LOCALE (InformixSqliClient._text_encoding). The default
        # en_US.819 on a UTF-8 database decodes without an error, every byte being a
        # Latin-1 character, and lands garbled text. The database's own locale is in
        # sysmaster. Checked once per bridge; a client without a DB_LOCALE has nothing to
        # check.

        if self.__dict__.get("_database_locale_checked"):
            return
        configured = getattr(self.transport, "db_locale", None)
        database = (getattr(self, "config", None) or {}).get("database")
        execute = getattr(self.transport, "execute", None)
        if not isinstance(configured, str) or not database or not callable(execute):
            return
        try:
            rows = execute(
                "SELECT dbs_collate FROM sysmaster:sysdbslocale WHERE dbs_dbsname = ?",
                (_sysmaster_database_name(database),),
            )
        except Exception as error:  # pylint: disable=broad-except
            # A refusal ends the session: connect again, and do not ask a second time.
            # A broken connection or a lost lease raises first (see above).
            self._session_probe_failed(error)
            self._database_locale_checked = True
            # 456: Could not read the locale of the database from sysmaster ({}); its
            # text is decoded in the codeset of DB_LOCALE without that check
            logging.getLogger(__name__).warning(_m(456, error))
            return
        row = rows[0] if isinstance(rows, list) and rows else {}
        actual = str((row.get("dbs_collate") if isinstance(row, dict) else "") or "").strip()
        if actual:
            try:
                same = (
                    codecs.lookup(informix_locale_encoding(actual)).name
                    == codecs.lookup(informix_locale_encoding(configured)).name
                )
            except (LookupError, ValueError, SqliProtocolError):
                # A locale name the connector has no codec for: no telling whether it is
                # DB_LOCALE's codeset under another name, so it is not refused.
                same = True
            if not same:
                # 455: DB_LOCALE is '{}' but database '{}' has the locale '{}': set DB_LOCALE
                # to it, since Informix sends the database's text in its codeset
                raise InformixError(_m(455, configured, database, actual))
        self._database_locale_checked = True

    @staticmethod
    def _connection_identity_from(source: dict[str, Any]) -> str:
        # Docstring: Identify the Informix endpoint whose capacity is being shared.
        #
        # Deliberately excludes the database name: capacity is a property of the
        # server process, so every database on one server draws from one pool.
        #
        # Takes the mapping so a holder (which has a parsed ``config``) and a waiter
        # (which has only ``options``) derive the *same* identity. They must: the
        # holder publishes the backlog hint and the waiter reads it, so a divergence
        # here would leave every hint silently unreadable rather than failing
        # loudly.

        return "\0".join(
            (
                str(source.get("hostname", "")).strip().rstrip(".").casefold(),
                str(int(source.get("port", 9088) or 9088)),
                str(source.get("server", "")).strip().casefold(),
            )
        )

    def _connection_identity(self) -> str:
        return self._connection_identity_from(getattr(self, "config", None) or self.options)

    def _lakebase(self) -> Any:
        # Docstring: Return this process's Lakebase state handle, provisioning on first use.

        existing = getattr(self, "_lakebase_state", None)
        if existing is not None:
            return existing
        state = LakebaseState(self.options, self._connection_identity())
        state.provision()
        self._lakebase_state = state
        return state

    def _lakebase_connection(self) -> Any:
        # Docstring: Return a per-bridge Postgres connection, reconnecting if it has died.
        #
        # One connection per bridge rather than a pool: a bridge serves a single
        # table's reads sequentially, and the endpoint permits 450 connections
        # (measured), which is ample for a pipeline's flows.

        connection = _open_state_connection(getattr(self, "_lakebase_conn", None))
        if connection is not None:
            return connection
        connection = self._lakebase().connect()
        self._lakebase_conn = connection
        return connection

    def _lakebase_namespace(self) -> str:
        # Docstring: Namespace every row by the Informix endpoint sharing the capacity.

        return hashlib.sha256(self._connection_identity().encode()).hexdigest()[:24]

    def _connection_hints_enabled(self) -> bool:
        # Parsed as every other flag is: "False", "0" and "no" turned it off too.
        return _option_bool(self.options, "connection.backlog.hint.enabled", True)

    def _publish_connection_backlog_hint(self) -> None:
        # Docstring: Record the endpoint's current log position for waiters to read.
        #
        # Called by a reader that still holds a slot, which is the only participant
        # able to ask the server anything. One monotonic upsert: ``GREATEST`` makes
        # concurrent publications converge, so every holder may publish and the
        # value can never regress -- no per-quantum election is needed.
        #
        # Advisory. Every failure is swallowed, because a missing hint only degrades
        # waiters to the unprioritised behaviour they had before hints existed and
        # must never fail a read that otherwise succeeded.

        if not self._connection_hints_enabled():
            return
        try:
            publish_backlog_hint(
                self._lakebase_connection(),
                self._lakebase_namespace(),
                _LAKEBASE_ENDPOINT_HINT_KEY,
                self.current_lsn(),
            )
        except Exception:
            # 15: Informix backlog hint publication failed
            logging.getLogger(__name__).debug(_m(15), exc_info=True)

    @classmethod
    def _read_connection_backlog_hint_at(cls, options: dict[str, str]) -> int | None:
        # Docstring: Return the published endpoint log position from Postgres, or None.
        #
        # Called by a *waiter*, which holds no slot and has no bridge, so it cannot
        # reuse a bridge's connection. The handle is cached per process and keyed by
        # endpoint identity; a waiter reads once per sweep, so one shared connection
        # per process is enough.
        #
        # Advisory, so every failure yields None and the caller falls back to
        # unprioritised waiting rather than failing.

        identity = cls._connection_identity_from(options)
        namespace = hashlib.sha256(identity.encode()).hexdigest()[:24]
        key = None
        try:
            with _lakebase_waiter_lock():
                # Keyed by the endpoint and what the state was provisioned for: the
                # project, database and a digest of the password. By the endpoint alone a
                # warm process kept the state of an old lakebase.password or project, and
                # every sweep failed its login until the process ended.
                fresh = LakebaseState(options, identity)
                key = (namespace, *fresh._provision_key())
                state = _LAKEBASE_WAITER_STATE.get(key)
                if state is None:
                    state = fresh
                    state.provision()
                    _LAKEBASE_WAITER_STATE[key] = state
                connection = _open_state_connection(_LAKEBASE_WAITER_CONNECTION.get(key))
                if connection is None:
                    connection = state.connect()
                    _LAKEBASE_WAITER_CONNECTION[key] = connection
                hints = read_backlog_hints(
                    connection, namespace, max_age_seconds=_CONNECTION_HINT_MAX_AGE_SECONDS
                )
            return hints.get(_LAKEBASE_ENDPOINT_HINT_KEY)
        except Exception:
            with _lakebase_waiter_lock():
                # Drop a connection that may be broken so the next read reopens, and the
                # state it came from: the next one provisions again, from the process's
                # cache when nothing changed.
                broken = _LAKEBASE_WAITER_CONNECTION.pop(key, None)
                _LAKEBASE_WAITER_STATE.pop(key, None)
            if broken is not None:
                with contextlib.suppress(Exception):
                    broken.close()
            # 16: Informix Lakebase backlog hint read failed
            logging.getLogger(__name__).debug(_m(16), exc_info=True)
            return None

    def _daemon_connection_reservation(self, slot_count: int) -> int:
        reservation = int(
            self.options.get(
                _DAEMON_RESERVATION_OPTION,
                str(_DEFAULT_DAEMON_CONNECTION_RESERVATION),
            )
        )
        if not 0 <= reservation < slot_count:
            # At slot_count a daemon could never claim a slot at all, stranding the
            # sharded CDC session and the snapshot drain permanently.
            # 17: Option '{}' must be >= 0 and < max.concurrent.connections ({})
            raise ValueError(_m(17, _DAEMON_RESERVATION_OPTION, slot_count))
        # A 0 (unset) reservation reserves a third of the pool by default (rounded up to
        # at least 1 whenever the pool has 2+ slots, 0 only for a single-slot pool), so a
        # fresh consumer bootstrap read always has slots the daemons cannot pin. Set a
        # positive value to give the daemons more of the pool (down to reserving a single
        # slot); a single-slot pool reserves nothing because it cannot spare one. Resolved
        # through the shared helper so the snapshot-reader-thread default tracks the same value.
        return _resolve_daemon_reservation(self.options, slot_count)

    def _snapshot_daemon_connection_reservation(self, slot_count: int) -> int:
        # Docstring: Floor for the snapshot-drain daemon: one band below the CDC daemon.
        #
        # The CDC daemon is deferrable and floored at ``daemon.connection.reservation``;
        # a drain is bootstrap work that must make progress, so it sits ``snapshot.reader
        # .threads`` slots lower, giving it that many slots the CDC daemon cannot claim.
        # The band below it (``daemon.connection.reservation - snapshot.reader.threads``
        # slots) stays reachable only by consumer bootstrap reads at floor 0. When the
        # pool cannot spare a private drain band the floor collapses to 0, where the drain
        # still reaches the CDC-free low slots (consumer reads release per microbatch, so
        # those slots churn) -- it simply loses its dedicated headroom.

        daemon_reservation = self._daemon_connection_reservation(slot_count)
        # Reserve a band exactly as wide as the number of drain workers the pool will
        # actually spawn -- resolved through the same module helper the connector's
        # _snapshot_reader_thread_count uses, so a pool-relative default
        # (max.concurrent.connections // 3) and an explicit override both stay in lockstep
        # with the reservation. A flat constant here would under-reserve once the default
        # scales with the pool.
        threads = _resolve_snapshot_reader_threads(self.options)
        return max(0, daemon_reservation - threads)

    def _connection_sweep_rank_scale(self) -> float:
        # Docstring: Shrink the gap between acquisition sweeps for a further-behind reader.
        #
        # The connector publishes the rank alongside the attempt budget, so this
        # needs no offset access of its own. Returns 1.0 when no rank is present,
        # which leaves the cadence byte-identical to the pre-rank behaviour.
        #
        # Linear between 1.0 (unranked) and ``_SLOT_SWEEP_RANK_FLOOR`` (top rank).
        # Bounded deliberately: a freed slot goes to whoever sweeps next, so halving
        # the gap is enough to bias that race, while an unbounded shrink would
        # reintroduce exactly the metadata storm the wide interval exists to prevent.

        raw = self._call_flag("attempt_rank", 0)
        if not raw:
            return 1.0
        try:
            rank = int(raw)
        except (TypeError, ValueError):
            return 1.0
        top = _CONNECTION_BACKLOG_RANK_LEVELS - 1
        if rank <= 0 or top <= 0:
            return 1.0
        fraction = min(1.0, rank / top)
        return 1.0 - (1.0 - _SLOT_SWEEP_RANK_FLOOR) * fraction

    def _connection_waiter_class(self) -> int:
        # Docstring: The requester class this reader enqueues under for the round-robin policy.
        #
        # Derived from the private slot markers already on the reader's options, checked
        # daemon-first so a daemon reader is never misclassified as a plain consumer. The
        # class only interleaves the queue; it does not change which slots a reader may
        # claim (that is the reservation ``floor``).

        if self.options.get(_SNAPSHOT_DAEMON_SLOT_MARKER_OPTION) == "true":
            return _SLOT_CLASS_SNAPSHOT_DAEMON
        if self.options.get(_DAEMON_SLOT_MARKER_OPTION) == "true":
            return _SLOT_CLASS_CDC_DAEMON
        return _SLOT_CLASS_CONSUMER

    @staticmethod
    def _seed_connection_limit(connection: Any, namespace: str, slot_count: int) -> None:
        # Docstring: Publish a namespace's capacity limit, then seed its slots. The limit
        # first: another identity's collection deletes an unused namespace's rows from its
        # limit row on (delete_abandoned_slot_namespace), so the row written first keeps the
        # slots seeded after it, and a delete it waited on is over before they are.

        publish_connection_limit(
            connection, namespace, slot_count, _CONNECTION_LIMIT_CONFIG_VERSION
        )
        seed_slots(connection, namespace, slot_count)

    # pylint: disable-next=too-many-statements,too-many-locals
    def _acquire_connection_slot(self, budget_seconds: float | None = None) -> None:
        # Docstring: Claim a capacity slot from Postgres.
        #
        # Structurally the same wait loop as the Volume path -- the same timeout,
        # the same rank-scaled cadence, the same reservation floor -- but each pass
        # is a single atomic statement instead of a per-slot ``mkdir`` sweep, so
        # there is no fence to check afterwards and no partial claim to unwind.

        namespace = self._lakebase_namespace()
        slot_count = int(
            self.options.get(
                "max.concurrent.connections",
                str(_DEFAULT_MAX_CONCURRENT_CONNECTIONS),
            )
        )
        floor = 0
        # The sharded CDC daemon draws from the same pool but, unlike a consumer read,
        # never releases per microbatch: a busy CDC shard re-reads in a tight loop. With
        # ``cdc.shared.reader.threads`` threads on each of two channels, it can pin every
        # slot and starve a fresh consumer bootstrap read (which then times out and fails
        # the query). Floor it above the daemon reservation so those low slots stay
        # reachable by consumer reads.
        is_cdc_daemon = self.options.get(_DAEMON_SLOT_MARKER_OPTION) == "true"
        if is_cdc_daemon:
            floor = max(floor, self._daemon_connection_reservation(slot_count))
        # The snapshot-drain daemon also holds its slot for the whole scan, but it is
        # bootstrap work that must finish to unblock its consumer -- so it floors *below*
        # the CDC daemon into a band the CDC daemon cannot claim, rather than sharing the
        # CDC floor and being starved by a saturated CDC daemon.
        is_snapshot_daemon = self.options.get(_SNAPSHOT_DAEMON_SLOT_MARKER_OPTION) == "true"
        if is_snapshot_daemon:
            floor = max(floor, self._snapshot_daemon_connection_reservation(slot_count))
        connection_wait_timeout = float(
            self.options.get(
                "connection.wait.timeout.seconds",
                str(_DEFAULT_CONNECTION_WAIT_TIMEOUT_SECONDS),
            )
        )
        if budget_seconds is not None:
            connection_wait_timeout = min(connection_wait_timeout, budget_seconds)
        sweep_scale = self._connection_sweep_rank_scale()
        sweep_min = _LAKEBASE_SWEEP_MIN_SECONDS * sweep_scale
        sweep_max = _LAKEBASE_SWEEP_MAX_SECONDS * sweep_scale
        connection = self._lakebase_connection()
        # Capacity is the row count, so the rows must exist before the first
        # claim. Seeding is idempotent and only ever adds rows, and both writes change
        # nothing until the limit does, so a bridge makes them once per limit rather
        # than on every claim. Both commit before the claim, so a claim that gives up
        # leaves them in place. Per endpoint too: a project made again since starts with no
        # rows, and every claim found none free until its deadline.
        facts = getattr(self._lakebase(), "_facts", None) or {}
        seeded = (namespace, slot_count, facts.get("host"))
        # A bridge that seeded before checks its limit row once, when its first pass finds
        # no slot: unused for the retention, the namespace's rows can have gone since, and
        # every pass found none until the deadline.
        limit_checked = getattr(self, "_seeded_connection_limit", None) != seeded
        if limit_checked:
            self._seed_connection_limit(connection, namespace, slot_count)
            self._seeded_connection_limit = seeded
        owner = secrets.token_hex(16)
        deadline = time.monotonic() + connection_wait_timeout
        # Slot-wait liveness (the two daemon roles). A daemon is not a consumer microbatch: it must
        # not fail merely because the pool is *full* -- only when it is *wedged*. So its deadline is
        # a liveness watchdog keyed on the pool's progress token: as long as slots keep being
        # claimed, or the snapshot drains holding them keep staging pages (the token advances --
        # other work is going on and will recycle capacity), reset the deadline; give up only
        # after a whole window with neither. The snapshot drain additionally pings its
        # waiting consumer each turnover. The CDC shard daemon uses the same watchdog so it holds
        # its queue ticket long enough for the round-robin rotation to reach it -- a round is paid
        # in turnover, not wall-clock -- rather than failing fast on a short budget and re-queuing
        # at the back; on a genuine wedge it gives up and its consumers degrade to direct reads.
        # Other callers keep the plain deadline (a consumer that cannot get a slot should fail its
        # microbatch and retry, not wait out a backfill).
        liveness = is_snapshot_daemon or is_cdc_daemon
        progress_token = pool_progress_token(connection, namespace) if liveness else None
        # Fair queue: enqueue a ticket so acquisition waits its turn instead of a raw race,
        # then heartbeat it each sweep and drop it the moment we win or give up. The ticket
        # carries this reader's requester class so the round-robin policy can interleave
        # classes.
        ticket_id = enqueue_waiter(
            connection,
            namespace,
            owner,
            floor=floor,
            ceiling=slot_count,
            waiter_class=self._connection_waiter_class(),
        )
        try:
            while True:
                # Renew our place and reap any crashed/timed-out waiters so a dead ticket
                # cannot block us; a lost state connection here is transient, so let it
                # surface and be retried by the normal reconnect path. If our own ticket
                # was reaped (a stall longer than the waiter TTL between two sweeps), take
                # a fresh one: acquisition grants only to a live ticket, so sweeping on with
                # a dead one could never win. The new ticket joins the back of its class's
                # rotation, which is the fair outcome for a waiter that went dark.
                if not heartbeat_waiter(
                    connection, namespace, ticket_id, waiter_ttl=_LAKEBASE_WAITER_TTL_SECONDS
                ):
                    # 18: Informix connection-slot waiter ticket {} was reaped; re-enqueuing
                    logging.getLogger(__name__).warning(
                        _m(18, ticket_id),
                    )
                    ticket_id = enqueue_waiter(
                        connection,
                        namespace,
                        owner,
                        floor=floor,
                        ceiling=slot_count,
                        waiter_class=self._connection_waiter_class(),
                    )
                # The lease runs from the claim's renewed_at, no earlier than this.
                claimed_at = time.monotonic()
                slot = acquire_slot(
                    connection,
                    namespace,
                    owner,
                    slot_count=slot_count,
                    floor=floor,
                    lease_seconds=_CONNECTION_SLOT_LEASE_SECONDS,
                    ticket_id=ticket_id,
                    waiter_ttl=_LAKEBASE_WAITER_TTL_SECONDS,
                    waiter_class=self._connection_waiter_class(),
                    num_classes=_SLOT_CLASS_COUNT,
                )
                if slot is not None:
                    self._connection_slot = f"slot-{slot.slot_id:04d}"
                    self._lakebase_slot = slot
                    # Work counts for the lease it was done under (note_progress).
                    self._slot_progressed = False
                    stop = threading.Event()
                    # Told which lease it was: a later read's is not this heartbeat's to end.
                    lost = functools.partial(self._poison_connection_slot_lease, slot, stop)
                    heartbeat = threading.Thread(
                        target=self._heartbeat_connection_slot,
                        args=(slot, stop, lost, claimed_at),
                        daemon=True,
                        name="informix-lakebase-slot-heartbeat",
                    )
                    self._connection_slot_heartbeat_stop = stop
                    self._connection_slot_heartbeat = heartbeat
                    try:
                        heartbeat.start()
                    except BaseException:
                        # Not started (out of threads or memory): the slot goes back now,
                        # not with a lease no one renews while the bridge takes itself for
                        # its holder and connects outside the limit.
                        self._release_connection_slot()
                        raise
                    return
                if not limit_checked:
                    limit_checked = True
                    if read_connection_limit(connection, namespace) is None:
                        self._seed_connection_limit(connection, namespace, slot_count)
                        continue
                if liveness:
                    # Poll the turnover token: if any slot was claimed, or a drain holding one
                    # did work, since the last sweep the pool is busy and will free capacity,
                    # so extend the window and tell the consumer's watchdog the drain is still
                    # live. If it is frozen, fall through to the deadline check -- the pool is
                    # genuinely wedged.
                    token = pool_progress_token(connection, namespace)
                    if token != progress_token:
                        progress_token = token
                        deadline = time.monotonic() + connection_wait_timeout
                        if self._slot_wait_liveness is not None:
                            self._slot_wait_liveness()
                if time.monotonic() >= deadline:
                    if liveness:
                        # 19: Timed out waiting for an Informix connection-capacity slot: the pool
                        # made no progress for {:g}s (no slot was claimed, and no snapshot drain
                        # holding one staged a page or read its table's changes), so capacity is
                        # wedged rather than merely busy. Raise connection.wait.timeout.seconds or
                        # max.concurrent.connections, or reduce concurrent daemon/consumer load.
                        raise ConnectionCapacityUnavailable(_m(19, connection_wait_timeout))
                    # 20: Timed out waiting for an Informix connection-capacity slot after {:g}
                    # seconds
                    raise ConnectionCapacityUnavailable(_m(20, connection_wait_timeout))
                time.sleep(random.uniform(sweep_min, sweep_max))
        finally:
            # Drop our ticket whether we won, timed out, or errored -- a lingering ticket
            # would wrongly hold back younger waiters until it aged out. Best-effort: a
            # dequeue failure must never mask a successful acquire or the real timeout.
            # A statement that failed left the transaction aborted, so the dequeue failed
            # too and the ticket held younger waiters back until it aged out: roll back.
            try:
                self._give_back_ticket(connection, namespace, ticket_id)
            except Exception:  # noqa: BLE001 - ticket ages out via the reaper anyway
                # 21: snapshot slot waiter dequeue failed
                logging.getLogger(__name__).debug(_m(21), exc_info=True)

    def _give_back_ticket(self, connection: Any, namespace: str, ticket_id: int) -> None:
        # Docstring: Dequeue a slot waiter's ticket, on a connection of its own when the
        # wait's dropped: given back on that, the ticket stayed live until it aged out, and
        # the wait taken up again queued behind it, as did every waiter of its class. Not
        # the bridge's: reopened as that, the claim took the drop for an error on a live
        # connection, and failed the read instead of claiming again.

        live = _open_state_connection(connection)
        if live is not None:
            dequeue_waiter(live, namespace, ticket_id)
            return
        spare = self._lakebase().connect()
        try:
            dequeue_waiter(spare, namespace, ticket_id)
        finally:
            with contextlib.suppress(Exception):
                spare.close()

    def note_progress(self) -> None:
        # Docstring: Count work done holding this bridge's slot as the pool's progress, at
        # the lease's next renewal (see _POOL_PROGRESS_TOKEN): a reader waiting for a slot
        # behind a long snapshot drain then sees a busy pool, not a wedged one.

        if getattr(self, "_lakebase_slot", None) is not None:
            self._slot_progressed = True

    def _heartbeat_connection_slot(
        self,
        slot: Any,
        stop: threading.Event,
        on_lease_lost: Callable[[], None] | None = None,
        claimed_at: float | None = None,
    ) -> None:
        # Docstring: Renew a Postgres lease until released, poisoning it if renewal fails.
        #
        # Uses its own connection: the bridge's connection is busy serving reads,
        # and psycopg connections are not safe to share across threads.

        def report_lease_lost() -> None:
            # Mirrors the Volume heartbeat: a lease whose owner is already
            # releasing must not be poisoned, or the releaser (which sets ``stop``
            # then joins this thread) and the poisoner (which wants the owner's
            # operation lock) would wait on each other.
            if stop.is_set() or on_lease_lost is None:
                return
            on_lease_lost()

        connection: Any = None
        # The lease runs from its last renewal: Postgres frees the slot for another
        # reader that long after renewed_at. Timed from the first failed renewal instead,
        # at least a heartbeat later, the transport outlived the lease by up to a minute.
        # Each renewal counts from when it began: Postgres stamps renewed_at as it runs, so
        # timed from its return, a slow one overstated the lease left by its round trip.
        # The first from the claim's start (``claimed_at``), else from here.
        renewed = time.monotonic() if claimed_at is None else claimed_at
        # Where the lease runs out, for the poisoning's wait (_poison_connection_slot_lease).
        self._slot_lease_deadline = renewed + _CONNECTION_SLOT_LEASE_SECONDS
        # The first a heartbeat after the claim began, as each later one is timed.
        wait = max(0.0, renewed + _CONNECTION_SLOT_HEARTBEAT_SECONDS - time.monotonic())
        try:
            while not stop.wait(wait):
                wait = _CONNECTION_SLOT_HEARTBEAT_SECONDS
                try:
                    if connection is None or connection.closed:
                        # No longer than the lease has left less the renewal's own time,
                        # up to a heartbeat (its socket timeout), or a connect waiting out
                        # its timeout and the renewal after it outlived the lease.
                        left = _CONNECTION_SLOT_LEASE_SECONDS - (time.monotonic() - renewed)
                        connection = self._lakebase().connect(
                            timeout=max(1.0, left - _CONNECTION_SLOT_HEARTBEAT_SECONDS)
                        )
                    if stop.is_set():
                        # Released while it connected, past the release's join: the progress
                        # mark and the deadline are the next lease's now.
                        return
                    # Taken before the renewal, so work done during it counts at the next.
                    progressed = getattr(self, "_slot_progressed", False)
                    self._slot_progressed = False
                    attempt = time.monotonic()
                    try:
                        held = (
                            heartbeat_slot(connection, slot, progressed=True)
                            if progressed
                            else heartbeat_slot(connection, slot)
                        )
                    except BaseException:
                        # Counted at the renewal that succeeds.
                        self._slot_progressed = self._slot_progressed or progressed
                        raise
                    if not held:
                        # The guard rejected us: the lease was reclaimed and now
                        # belongs to someone else. Nothing to retry, and no lease left:
                        # kept, the deadline (a clock a frozen VM stopped) held the
                        # poisoning's wait for an operation still on the socket.
                        self._slot_lease_deadline = 0.0
                        report_lease_lost()
                        return
                    if stop.is_set():
                        return  # released while it renewed: the deadline is the next lease's
                    renewed = attempt
                    self._slot_lease_deadline = renewed + _CONNECTION_SLOT_LEASE_SECONDS
                    # The next due from when this one began, as the lease counts: a whole
                    # heartbeat from a slow renewal's return began the next after Postgres
                    # could free the slot.
                    wait = max(0.0, renewed + _CONNECTION_SLOT_HEARTBEAT_SECONDS - time.monotonic())
                except Exception:
                    now = time.monotonic()
                    try:
                        if connection is not None:
                            connection.close()
                    except Exception:
                        pass
                    connection = None
                    # A transient error must not drop a healthy lease, but once the next
                    # renewal would come after the lease has run out, another reader may
                    # reclaim the slot first, so the transport has to go now. The last one in
                    # time starts a renewal's length (its connect, a second at least, and its
                    # query, up to a heartbeat on the socket timeout) before the lease's end.
                    last = (
                        renewed
                        + _CONNECTION_SLOT_LEASE_SECONDS
                        - _CONNECTION_SLOT_HEARTBEAT_SECONDS
                        - 1.0
                    )
                    if now >= last:
                        # 22: Informix Lakebase slot not renewed for {:.0f}s, and its lease runs
                        # out before the next renewal; treating the lease as lost: {}
                        logging.getLogger(__name__).warning(
                            _m(22, now - renewed, slot),
                            exc_info=True,
                        )
                        report_lease_lost()
                        return
                    # Again no later than that last renewal still in time: a failure just
                    # short of it slept a whole heartbeat, and the try after it began as the
                    # lease ran out; held to a second at least, it began past it.
                    wait = min(_CONNECTION_SLOT_HEARTBEAT_SECONDS, last - now)
                    # 23: Informix Lakebase slot renewal failed; will retry
                    logging.getLogger(__name__).debug(_m(23), exc_info=True)
        finally:
            if connection is not None:
                try:
                    connection.close()
                except Exception:
                    pass

    def _release_connection_slot(self, *, release: bool = True) -> None:
        # Docstring: Free a Postgres lease, tolerating a lease already reclaimed.
        #
        # ``release=False`` only lets the lease go here: a poisoned one, which another
        # reader reclaimed (its release is a no-op, by the epoch guard) or which renewals
        # could no longer reach (it expires within a heartbeat). A catalog lookup's permit
        # goes here too: wherever a session is given back, its slot or its permit is.

        self._give_back_lookup_permit()
        slot = getattr(self, "_lakebase_slot", None)
        # Stop the heartbeat before releasing, and clear the handles first so a
        # re-entrant release cannot signal the same thread twice. Without this the
        # thread outlives the lease it was renewing: the slot is freed, another
        # reader claims it and bumps the epoch, and the stale heartbeat's next
        # renewal is rejected -- which it correctly reports as a lost lease,
        # poisoning a transport whose owner had already finished with it.
        stop = getattr(self, "_connection_slot_heartbeat_stop", None)
        heartbeat = getattr(self, "_connection_slot_heartbeat", None)
        self._connection_slot_heartbeat_stop = None
        self._connection_slot_heartbeat = None
        if slot is not None:
            # Before the join: interrupted there, the slot stayed held with no heartbeat,
            # and the next connect took it for its own and ran on it unrenewed.
            self._lakebase_slot = None
            # release_connection publishes a backlog hint only while a slot is held.
            self._connection_slot = None
        if stop is not None:
            # Under the lock a heartbeat reports a lost lease with: once set, it reports none.
            with getattr(self, "_lease_signal_lock", None) or contextlib.nullcontext():
                stop.set()
        if (
            heartbeat is not None
            and heartbeat is not threading.current_thread()
            and heartbeat.ident is not None
        ):
            # Returns as soon as the thread exits, so an ordinary release pays
            # nothing. The bound matters only if a renewal is mid-flight, and the
            # epoch guard makes a late renewal harmless anyway. One never started is
            # not joined: that raised, before the slot was let go.
            heartbeat.join(timeout=_CONNECTION_SLOT_JOIN_SECONDS)
        if slot is None:
            return
        if not release:
            return
        try:
            try:
                release_slot(self._lakebase_connection(), slot)
            except Exception:  # pylint: disable=broad-except
                # Reaped while the read ran (the lease heartbeat has its own connection), or
                # left in a failed transaction by the advisory backlog-hint write: release
                # over a fresh one.
                stale, self._lakebase_conn = getattr(self, "_lakebase_conn", None), None
                with contextlib.suppress(Exception):
                    stale.close()
                release_slot(self._lakebase_connection(), slot)
        except Exception:
            # Releasing is best effort: the lease expires on its own, so a failed
            # release costs one slot for one lease period rather than a stranded
            # slot as it did on the Volume.
            # 24: Informix could not release Lakebase connection slot {}; its lease will expire
            # instead
            logging.getLogger(__name__).warning(
                _m(24, slot),
                exc_info=True,
            )

    def _poison_connection_slot_lease(
        self, slot: Any = None, stop: threading.Event | None = None
    ) -> None:
        # Docstring: Abandon a lease that can no longer be renewed, closing the transport.
        #
        # Called from the heartbeat when renewal is rejected or fails persistently.
        # The reader has provably lost its capacity slot, so continuing to use the
        # SQLI connection would exceed the configured concurrency: another reader
        # already owns the slot. Nothing here is Volume-specific -- it is about the
        # Informix transport and the operation in flight on it. ``slot`` and ``stop`` are
        # the heartbeat's: a slot released meanwhile is left alone, and so is one claimed
        # since, which is another read's.

        def superseded() -> bool:
            held = getattr(self, "_lakebase_slot", None)
            return slot is not None and ((stop is not None and stop.is_set()) or held is not slot)

        lease_lost = getattr(self, "_connection_lease_lost", None)
        # Checked and published as one, against a release stopping this heartbeat: one
        # that checked first and published after release_connection had cleared the loss
        # left it standing for the next read, whose first operation then failed on it.
        with getattr(self, "_lease_signal_lock", None) or contextlib.nullcontext():
            if superseded():
                return
            if lease_lost is not None:
                # Publish loss before waiting. The active operation can finish its
                # bounded socket work, but its wrapper must discard the result.
                lease_lost.set()
        operation_lock = getattr(self, "_operation_lock", None)
        context = contextlib.ExitStack()
        # Whether an operation is still in flight when the transport is closed under it.
        in_flight = False
        if operation_lock is not None:
            # Bound the wait for the active operation. The lease is already
            # published as lost, so the operation's wrapper will discard its result
            # regardless; what remains is closing the transport and freeing the
            # slot. Waiting without a bound risks pairing with a releaser that is
            # joining this thread. The guard in the heartbeat covers the ordinary
            # release, and this covers the residue: a reader whose operation
            # outlives the lease still gets its transport closed and slot freed
            # here rather than leaving the lease poisoned indefinitely.
            # No longer than the lease has left, where the heartbeat recorded it: a renewal
            # that stalled first gave the lease up after it ran out, and the session went
            # on for the whole wait while Postgres had freed the slot.
            wait = _POISON_OPERATION_LOCK_SECONDS
            deadline = self.__dict__.get("_slot_lease_deadline")
            if deadline is not None:
                wait = max(0.0, min(wait, deadline - time.monotonic()))
            # In steps, given up once released: a release_connection holding the lock
            # stopped this heartbeat and waited out its join (3 s) under both locks.
            acquired = _acquire_unless(operation_lock, wait, superseded)
            if acquired is None:
                return  # released while it waited: the release clears the loss
            if acquired:
                context.callback(operation_lock.release)
            else:
                in_flight = True
                # 25: Informix connection-slot lease loss could not take the operation lock within
                # {:.0f}s; closing the transport while an operation is still in flight: {}
                logging.getLogger(__name__).warning(
                    _m(25, wait, getattr(self, "_connection_slot", None)),
                )
        with context:
            with self._poisoning_connect_lock(superseded, in_flight) as locked:
                if not locked:
                    return  # released while it waited: the release clears the loss
                if superseded():
                    # Released while this waited for the operation lock: release_connection
                    # closed the transport and cleared the loss, unless it ran before the loss
                    # was set. A slot held now is a later read's, its transport too. A loss
                    # an operation in flight has yet to see is a later lease's (see below).
                    self._clear_loss_of_released_lease(lease_lost)
                    return
                if in_flight and operation_lock.acquire(blocking=False):
                    # The operation ended while this waited for the connect lock, before
                    # the mark below: none is in flight, and the loss it saw goes with the
                    # close. Left, the next operation failed on it too (12).
                    context.callback(operation_lock.release)
                    in_flight = False
                # 26: Informix connection-slot lease renewal failed persistently; closing SQLI
                # transport after the active operation exits
                logging.getLogger(__name__).error(_m(26))
                self._connected = False
                if in_flight and lease_lost is not None:
                    # The operation still running must find the lease lost when it ends,
                    # or it would return a result read without a slot, or take the closed
                    # socket for a network drop and retry in place. Said before the
                    # close: the close is what wakes that operation, and it looks at once.
                    self._lease_loss_unseen = True
                try:
                    close = getattr(self.transport, "close", None)
                    if close is not None and in_flight:
                        # Under an operation still reading: the socket is shut down
                        # first, which is what wakes it (see InformixSqliClient.close).
                        try:
                            close(abrupt=True)
                        except TypeError:  # a transport whose close takes no such word
                            close()
                    elif close is not None:
                        close()
                except Exception:
                    # 27: Failed to close SQLI transport after connection-slot lease loss
                    logging.getLogger(__name__).warning(
                        _m(27),
                        exc_info=True,
                    )
                finally:
                    # Let go without Postgres I/O: a release of this lease is a no-op or
                    # can't reach Lakebase, and here it ran under the bridge's locks.
                    self._release_connection_slot(release=False)
                    # With an operation in flight the loss stands until one has seen it.
                    if lease_lost is not None and not in_flight:
                        lease_lost.clear()

    @contextlib.contextmanager
    def _poisoning_connect_lock(self, superseded: Callable[[], bool], in_flight: bool):
        # Docstring: The connect lock for a lease's poisoning; yields False, unlocked, once
        # the lease was released while it waited.
        #
        # Held by a connect (a login or a setup statement blocked), the session's socket is
        # shut first, as the close under the lock would only once the connect returned,
        # past the lease (see InformixSqliClient.close). Waited for in steps: a release
        # begun meanwhile joins this thread under the lock, and waited out its join (3 s).

        if not self._connect_lock.acquire(blocking=False):
            while True:
                if in_flight and not superseded() and not _transport_closed(self.transport):
                    # Not marked unseen here, unlocked: the operation woken would take the
                    # loss down while the slot was still held, and the next reconnect on it.
                    # At each step: a socket the connect opened since (its CA file read,
                    # its TCP connect, a redirect's next hop) logged in past the lease.
                    self._shut_transport()
                if self._connect_lock.acquire(timeout=0.1):
                    break
                if superseded():
                    yield False
                    return
        try:
            yield True
        finally:
            self._connect_lock.release()

    def _shut_transport(self) -> None:
        # Docstring: Shut the transport's socket under whatever is using it, best effort.

        close = getattr(self.transport, "close", None)
        with contextlib.suppress(Exception):
            if close is not None:
                try:
                    close(abrupt=True)
                except TypeError:  # a transport whose close takes no such word
                    close()

    @classmethod
    def _remove_connection_slot_tree(cls, path: str, *, empty_only: bool = False) -> None:
        # ``empty_only``: a directory only if it is empty (ENOTEMPTY otherwise).
        parent, name = os.path.split(path)
        parts = os.path.normpath(path).split(os.sep)
        if len(parts) >= 5 and parts[1] == "Volumes":
            root = os.path.join(os.sep, *parts[1:5])
            descriptor = _open_state_directory(root, parent)
        else:
            flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
            descriptor = os.open(parent or ".", flags)
        try:
            info = os.stat(name, dir_fd=descriptor, follow_symlinks=False)
            if not stat.S_ISDIR(info.st_mode):
                os.unlink(name, dir_fd=descriptor)
                return
            if not empty_only:
                _remove_candidate_tree_at(descriptor, name)
            os.rmdir(name, dir_fd=descriptor)
        finally:
            os.close(descriptor)

    def release_connection(self) -> None:
        # Docstring: Release a finite worker poll's SQLI session without discarding metadata.

        operation_lock = getattr(self, "_operation_lock", None)
        context = operation_lock if operation_lock is not None else contextlib.nullcontext()
        with context:
            with self._connect_lock:
                # Both locks held: no operation runs and no lease shutdown is under way,
                # so a lost lease left standing has nobody left to see it. Taken down
                # here, or the next read's first operation would fail on it before it
                # could claim a slot.
                lease_lost = getattr(self, "_connection_lease_lost", None)
                lost = lease_lost is not None and lease_lost.is_set()
                if lease_lost is not None:
                    lease_lost.clear()
                self._lease_loss_unseen = False
                if not self._connected:
                    self._release_connection_slot(release=not lost)
                    self._clear_released_lease_loss()
                    return
                # Publish the backlog hint here: this is the last point at which
                # the connection is still live *and* the slot is still held, which
                # is exactly the position a waiter cannot reach. Advisory, so it
                # must never turn a completed read into a failed one. Not with the lease
                # lost: the slot is another reader's, and the hint's read of the current
                # LSN was a query outside max.concurrent.connections. Nor on a client that
                # closed itself: the read reconnected it, a login to close at once, holding
                # the slot and both locks, on every failed read of an outage.
                # Inside the teardown: interrupted (a cancelled task), the hint left the
                # session open, the bridge connected and its heartbeat renewing for good.
                try:
                    slot = getattr(self, "_connection_slot", None)
                    if slot is not None and not lost and not _transport_closed(self.transport):
                        self._publish_connection_backlog_hint()
                finally:
                    try:
                        close = getattr(self.transport, "close", None)
                        if close:
                            close()
                    finally:
                        self._connected = False
                        # A lost lease's release is a no-op or can't reach Lakebase (as the
                        # poisoning's): not tried under both locks, a loss the heartbeat
                        # published during the hint too.
                        lost = lost or (lease_lost is not None and lease_lost.is_set())
                        self._release_connection_slot(release=not lost)
                        self._clear_released_lease_loss()

    def _clear_loss_of_released_lease(self, lease_lost) -> None:
        # Docstring: Clear a loss once no slot is held and no operation has yet to see it.
        with getattr(self, "_lease_signal_lock", None) or contextlib.nullcontext():
            if (
                lease_lost is not None
                and getattr(self, "_lakebase_slot", None) is None
                and not self.__dict__.get("_lease_loss_unseen")
            ):
                lease_lost.clear()

    def _settle_released_lease_loss(self) -> None:
        # Docstring: After a connect gave its own slot back: a loss its heartbeat published
        # stands for the operation it ran in, marked for that one to take down; with none,
        # it goes. The heartbeat is stopped, and its poisoning returned without either:
        # the loss stood, and every later operation of the read failed on it (12).

        lease_lost = self.__dict__.get("_connection_lease_lost")
        with getattr(self, "_lease_signal_lock", None) or contextlib.nullcontext():
            if lease_lost is not None and lease_lost.is_set():
                if self.__dict__.get("_operation_depth", 0) > 0:
                    self._lease_loss_unseen = True
                else:
                    lease_lost.clear()

    def _clear_released_lease_loss(self) -> None:
        # Docstring: Clear a lost lease a heartbeat published before the release stopped it.
        #
        # release_connection clears the loss on entry, but the heartbeat it then stops
        # may have published one in between. Once the stop is set (under the same lock)
        # it publishes none, so clearing after the release leaves nothing standing.

        lease_lost = getattr(self, "_connection_lease_lost", None)
        with getattr(self, "_lease_signal_lock", None) or contextlib.nullcontext():
            if lease_lost is not None:
                lease_lost.clear()
            self._lease_loss_unseen = False

    def reset_transport(self) -> None:
        # Docstring: Drop a dead SQLI transport but keep the connection slot held.
        #
        # Used to recover from a mid-read connection drop: close the (already
        # broken) transport and mark the bridge disconnected so the next
        # ``_ensure_connected`` reconnects, *without* releasing and re-acquiring
        # the connection slot. Releasing the slot here would reintroduce capacity
        # contention on what is a transient network blip, and the caller is
        # retrying the same read in place under the slot it already owns.

        operation_lock = getattr(self, "_operation_lock", None)
        context = operation_lock if operation_lock is not None else contextlib.nullcontext()
        with context:
            with self._connect_lock:
                if not self._connected:
                    return
                try:
                    close = getattr(self.transport, "close", None)
                    if close:
                        close()
                except Exception:
                    # 28: Failed to close SQLI transport during reset; reconnecting anyway
                    logging.getLogger(__name__).warning(
                        _m(28),
                        exc_info=True,
                    )
                finally:
                    self._connected = False
