"""Lakebase-backed connection slots and shared CDC state for the Informix connector.

Replaces the UC Volume implementation of connection capacity slots, backlog
hints, connection limits, and immutable per-table state records. Snapshot page
*payloads* deliberately stay on a Volume: they are large gzip blobs that suit
object storage, and only their metadata lives here.

Why this exists at all. The Volume implementation had to synthesise atomicity
from directory operations -- ``mkdir`` as a lock, marker files as ownership
proof, and a three-stage rename fence to reclaim a dead lease. That machinery
was correct only under FUSE semantics that a UC Volume does not reliably give:
``st_size``/``st_mtime_ns``/``st_mode`` writes are silently dropped, so a
filename was the only channel that round-tripped, and a mount whose goofys
daemon dies returns ``ENOTCONN`` for every path at once. Postgres supplies the
one primitive all of it was emulating -- an atomic compare-and-swap -- so a
single ``UPDATE ... FOR UPDATE SKIP LOCKED`` replaces the whole protocol.

Provisioning is self-contained and idempotent. The first reader to need state
creates a Lakebase Autoscaling project, branch, compute endpoint, and schema;
every later reader in every later update finds them and proceeds. Nothing is
pre-created by hand.

Two identities, with different lifetimes and different rights:

* The **state** role, :data:`STATE_ROLE` with ``lakebase.password``, does all
  ordinary state access. It is long-lived, so no control-plane call sits in the
  steady-state path and nothing expires mid-stream, and it needs no rights beyond
  its own tables. The role name is fixed and only the password is configured:
  every pipeline sharing an endpoint must agree on the role that owns the tables,
  so naming it per connection could only misconfigure that.
* The **admin** role, ``lakebase.admin_user``/``lakebase.admin_password``, is used
  only to provision the state role -- create it, or reset its password to the
  configured value. It needs CREATEROLE. When no admin password is configured it
  authenticates with a short-lived OAuth credential minted for the pipeline's own
  workspace identity, which is what makes that the zero-configuration case.

Separating them keeps the credential distributed to every reader process from
being one that can create roles. ``lakebase.password`` is therefore required:
without it there is no long-lived credential for state access at all.

Verified against the workspace API (2026-08-08), because several details are not
what the public shape suggests:

* Autoscaling lives under ``/api/2.0/postgres`` (projects/branches/endpoints),
  *not* ``/api/2.0/database/instances``. The latter offers only fixed CU_1..CU_8
  and has no auto-suspend at all, so it cannot scale to zero.
* ``suspend_timeout_duration`` is settable only through a project's
  ``default_endpoint_settings``, and only takes effect for endpoints created
  afterwards. Patching ``spec.suspend_timeout_duration`` on an existing endpoint
  is rejected (``Unknown field path in update_mask``), and a project's default
  is *not* retroactively applied to its already-created ``primary``. Both values
  must therefore be supplied at project-creation time, which is what
  :func:`ensure_project` does.
* A branch permits exactly one read-write endpoint ("read_write endpoint already
  exists"), so the auto-created ``primary`` is the endpoint to use rather than
  one to add alongside.
* ``POST /api/2.0/postgres/credentials`` takes ``{"endpoint": ...}`` alone. The
  documented ``claims`` array is rejected here ("Unsupported permission set"),
  so it is deliberately not sent.
* Writable fields live under ``spec``; ``status`` is the read-back view. Sending
  ``default_endpoint_settings`` at the top level, or nested under ``status``, is
  accepted with HTTP 200 and *silently ignored* -- the endpoint then comes up at
  the 1/1 CU, 86400s defaults.
* Password logins require ``spec.enable_pg_native_login``, which defaults to
  false. It is set at project creation, alongside the endpoint defaults.
* There is no API for setting a role's password: no field on the role spec and no
  ``:resetPassword``-style method anywhere in the surface. A password can only be
  set in SQL, and only for a role created in SQL -- an API-created role cannot be
  altered by this identity ("permission denied to alter role"), because the
  control plane owns it.
* Postgres reports an absent role and a wrong password with the same message and
  no SQLSTATE, so a failed login cannot be classified from the error. Deciding
  between creating a role and resetting its password requires querying
  ``pg_roles`` as the OAuth identity.
"""

from __future__ import annotations

import importlib
import json
from typing import Any

from databricks.labs.community_connector.sources.informix.lakebase_state_store import (
    _CLAIM_STATE_GC,
    _CONNECTION_LOST_ERROR_TYPES,
    _DELETE_EXPIRED_STAGING_SWEEPS,
    _DELETE_OBSOLETE_SCOPED_RECORDS,
    _DELETE_STALE_ACTIVITY,
    _DELETE_STALE_PIPELINE_STATE,
    _DELETE_UNUSED_TABLE_STATE,
    _INSERT_RECORD,
    _PUBLISH_MAXIMUM_LSN_RECORD,
    _PUBLISH_MINIMUM_LSN_RECORD,
    _PUBLISH_OWN_START_RECORD,
    _SELECT_RECORD,
    _TOUCH_TABLE_ACTIVITY,
    _sql,
)
from databricks.labs.community_connector.sources.informix.lakebase_workspace import (
    LakebaseStateError,
)


def connection_lost_error_types() -> tuple[type[BaseException], ...]:
    # Docstring: Return the driver exception types raised when a connection is severed.
    #
    # A Lakebase (Postgres) connection left idle -- e.g. across a long wait for
    # connection capacity -- is reaped by the server, and the next query on it
    # fails with ``OperationalError`` ("SSL SYSCALL error: EOF detected", "server
    # closed the connection unexpectedly") or ``InterfaceError`` ("connection
    # already closed"). Callers catch these to reconnect and retry an idempotent
    # state operation. Resolved once against whichever driver is installed
    # (``psycopg2`` or ``psycopg`` v3); an empty tuple when neither is importable
    # so the caller simply never matches and propagates.

    cached = _CONNECTION_LOST_ERROR_TYPES.get("types")
    if cached is not None:
        return cached
    types: list[type[BaseException]] = []
    for module_name in ("psycopg2", "psycopg"):
        try:
            module = importlib.import_module(module_name)
        except ImportError:
            continue
        for attribute in ("OperationalError", "InterfaceError"):
            error_type = getattr(module, attribute, None)
            if isinstance(error_type, type) and issubclass(error_type, BaseException):
                types.append(error_type)
    # setdefault resolves the race: concurrent callers may each resolve the tuple,
    # but every one returns whichever landed first.
    return _CONNECTION_LOST_ERROR_TYPES.setdefault("types", tuple(types))


def _as_dict(value: Any) -> dict[str, Any]:
    # Docstring: Normalise a jsonb column, which drivers return as dict or as text.

    if isinstance(value, dict):
        return value
    decoded = json.loads(value)
    if not isinstance(decoded, dict):
        raise LakebaseStateError("state record is not a JSON object")
    return decoded


def publish_state_record(
    connection: Any,
    namespace: str,
    record_key: str,
    record: dict[str, Any],
    *,
    record_type: str = "generic",
) -> dict[str, Any]:
    # Docstring: Elect exactly one record for a key and return the elected value.
    #
    # Always returns the *winning* record, which may be another writer's. Callers
    # depend on that: a record is the shared truth for a key, so a loser must adopt
    # the winner rather than assume its own value took effect.

    payload = json.dumps(record, sort_keys=True)
    with connection.cursor() as cursor:
        cursor.execute(
            _INSERT_RECORD,
            {
                "namespace": namespace,
                "record_key": record_key,
                "record": payload,
                "record_type": record_type,
            },
        )
        row = cursor.fetchone()
        if row is None:
            cursor.execute(_SELECT_RECORD, {"namespace": namespace, "record_key": record_key})
            row = cursor.fetchone()
    connection.commit()
    if row is None:
        # The row existed for the conflict yet vanished before the re-read. Only
        # an external deletion can do this, and silently returning the caller's
        # own unelected value would let two readers disagree about shared truth.
        raise LakebaseStateError(f"state record {namespace}/{record_key} vanished during election")
    return _as_dict(row[0])


def _publish_conditional_record(
    connection: Any,
    statement: str,
    namespace: str,
    record_key: str,
    record: dict[str, Any],
    record_type: str,
    what: str,
) -> dict[str, Any]:
    # Docstring: Publish a record by an ON CONFLICT ... DO UPDATE ... WHERE statement and
    # return the elected value, the stored one where the condition kept it.

    parameters = {
        "namespace": namespace,
        "record_key": record_key,
        "record": json.dumps(record, sort_keys=True),
        "record_type": record_type,
    }
    with connection.cursor() as cursor:
        cursor.execute(statement, parameters)
        row = cursor.fetchone()
        if row is None:
            cursor.execute(_SELECT_RECORD, parameters)
            row = cursor.fetchone()
    connection.commit()
    if row is None:
        raise LakebaseStateError(f"state record {namespace}/{record_key} vanished during {what}")
    return _as_dict(row[0])


def publish_minimum_lsn_state_record(
    connection: Any,
    namespace: str,
    record_key: str,
    record: dict[str, Any],
    *,
    record_type: str,
) -> dict[str, Any]:
    # Docstring: Atomically publish the lowest compatible ``start_lsn`` for one key.
    #
    # A later CDC poll can discover an older still-open transaction, moving its
    # effective restart position backwards. PostgreSQL serializes the conflict
    # update so concurrent upsert workers converge on the minimum. Incompatible
    # identity metadata prevents the update; schema metadata travels with the
    # winning minimum because schema transitions can legitimately occur later in
    # the same update.

    return _publish_conditional_record(
        connection,
        _PUBLISH_MINIMUM_LSN_RECORD,
        namespace,
        record_key,
        record,
        record_type,
        "minimum-LSN publication",
    )


def publish_maximum_lsn_state_record(
    connection: Any,
    namespace: str,
    record_key: str,
    record: dict[str, Any],
    *,
    record_type: str,
) -> dict[str, Any]:
    # Docstring: Atomically publish the highest compatible ``start_lsn`` for one key.
    #
    # The scope-independent counterpart of :func:`publish_minimum_lsn_state_record`,
    # used for the delete-bootstrap snapshot floor: within an update the highest boundary
    # wins, and a record whose ``snapshot_scope`` differs (a later update's snapshot,
    # which the destination now holds) replaces it whatever its LSN; it stays put
    # otherwise. PostgreSQL serializes the conflict update so concurrent publishers
    # converge.

    return _publish_conditional_record(
        connection,
        _PUBLISH_MAXIMUM_LSN_RECORD,
        namespace,
        record_key,
        record,
        record_type,
        "maximum-LSN publication",
    )


def publish_own_start_state_record(
    connection: Any, namespace: str, record_key: str, record: dict[str, Any]
) -> dict[str, Any]:
    # Docstring: Publish a full refresh's own start, or a start after it (see
    # _PUBLISH_OWN_START_RECORD).

    return _publish_conditional_record(
        connection,
        _PUBLISH_OWN_START_RECORD,
        namespace,
        record_key,
        record,
        "own-start",
        "own-start publication",
    )


def read_state_record(connection: Any, namespace: str, record_key: str) -> dict[str, Any] | None:
    # Docstring: Return an elected record, or ``None`` when the key is unwritten.

    with connection.cursor() as cursor:
        cursor.execute(_SELECT_RECORD, {"namespace": namespace, "record_key": record_key})
        row = cursor.fetchone()
    # End the implicit transaction a bare SELECT opens. Without this the connection
    # is left "idle in transaction" and Lakebase reaps it after
    # idle_in_transaction_session_timeout -- fatal when a caller interleaves a slow
    # non-Lakebase step (a full-table snapshot scan) before its next state write.
    connection.rollback()
    if row is None:
        return None
    return _as_dict(row[0])


def delete_obsolete_scoped_state_records(
    connection: Any,
    namespace: str,
    record_key_prefix: str,
    pipeline_scope_prefix: str,
    current_scope: str,
    retained_scope: str | None = None,
) -> int:
    # Docstring: Delete old update scopes while preserving the scope in Spark's checkpoint.

    with connection.cursor() as cursor:
        cursor.execute(
            _DELETE_OBSOLETE_SCOPED_RECORDS,
            {
                "namespace": namespace,
                "record_key_pattern": f"{record_key_prefix}/%",
                "pipeline_scope_pattern": f"{pipeline_scope_prefix}%",
                "current_scope": current_scope,
                "retained_scope": retained_scope,
            },
        )
        deleted = len(cursor.fetchall())
    connection.commit()
    return deleted


# --- spilled CDC runs ------------------------------------------------------
#
# One record per spilled run per pipeline: its transaction's commit LSN once a poll saw
# the COMMIT, and the channels that have committed past it. An update merges its fields in
# and reads the record back in one statement, so of two channels finishing together
# exactly one sees the set complete (Postgres serializes the conflicting update on the
# row) and deletes the pages. The record has no ``scope`` field, so the obsolete-update
# cleanup leaves it alone; the table-state GC removes it with the table.
#
# A channel's ``done`` mark is refused where ``reset_at`` (see _RESET_SPILL_RUNS) records that
# channel taken off the run ``since`` seconds ago or less: the read marking it began before the
# reset, from a checkpoint that predates it. Both times are Postgres's own, so no worker clock
# is compared with another. No ``since``, or no ``reset_at`` (a record from before it existed),
# refuses nothing.
_MERGE_SPILL_RUN = _sql(
    """
INSERT INTO state_records (namespace, record_key, record, record_type)
VALUES (%(namespace)s, %(record_key)s, %(record)s::jsonb, 'cdc-spill-run')
ON CONFLICT (namespace, record_key) DO UPDATE
SET record = state_records.record || (EXCLUDED.record - 'done' - 'reset_at') || jsonb_build_object(
  'done', COALESCE(state_records.record->'done', '{}'::jsonb)
    || CASE WHEN EXISTS (
      SELECT 1 FROM jsonb_object_keys(COALESCE(EXCLUDED.record->'done', '{}'::jsonb)) AS channel
      WHERE (state_records.record->'reset_at'->>channel)::double precision
        >= extract(epoch FROM now()) - %(since)s::double precision
    ) THEN '{}'::jsonb ELSE COALESCE(EXCLUDED.record->'done', '{}'::jsonb) END
)
WHERE state_records.record_type = 'cdc-spill-run'
RETURNING record
"""
)

_DELETE_SPILL_RUN = _sql(
    """
DELETE FROM state_records
WHERE namespace = %(namespace)s AND record_key = %(record_key)s
  AND record_type = 'cdc-spill-run'
"""
)

_DELETE_EXPIRED_SPILL_RUNS = _sql(
    """
DELETE FROM state_records
WHERE namespace = %(namespace)s
  AND record_type = 'cdc-spill-run'
  AND record_key LIKE %(record_key_pattern)s
  AND created_at < now() - make_interval(secs => %(retention_seconds)s)
RETURNING record
"""
)

_SELECT_SPILL_RUNS = _sql(
    """
SELECT record FROM state_records
WHERE namespace = %(namespace)s
  AND record_type = 'cdc-spill-run'
  AND record_key LIKE %(record_key_pattern)s
  AND NOT (COALESCE(record->'done', '{}'::jsonb) ? %(channel)s)
"""
)


# Each channel taken off is stamped with when, in ``reset_at``, for _MERGE_SPILL_RUN to refuse
# the mark of a read that began before it.
_RESET_SPILL_RUNS = _sql(
    """
UPDATE state_records
SET record = jsonb_set(
  jsonb_set(record, '{done}', COALESCE(record->'done', '{}'::jsonb) - %(channels)s::text[]),
  '{reset_at}',
  COALESCE(record->'reset_at', '{}'::jsonb) || (
    SELECT jsonb_object_agg(channel, extract(epoch FROM now()))
    FROM unnest(%(channels)s::text[]) AS channel
  )
)
WHERE namespace = %(namespace)s
  AND record_type = 'cdc-spill-run'
  AND record_key LIKE %(record_key_pattern)s
  AND (record->>'commit_lsn' IS NULL OR (record->>'commit_lsn')::numeric > %(start_lsn)s)
RETURNING record_key
"""
)


def reset_spill_runs(
    connection: Any, namespace: str, runs_prefix: str, channels: list[str], start_lsn: int
) -> int:
    # Docstring: Take ``channels`` off as finished for the spilled runs under ``runs_prefix``
    # (a table's spill prefix and scope) that committed above ``start_lsn``, or whose commit
    # was never recorded (the poll writes it best effort: one begun at or below the start may
    # have committed past it); return how many.
    #
    # A channel started again below a run it had finished (a full refresh from an older
    # extract, a delete reader sent back below a full refresh's own start) reads the run's
    # transaction again. Marked finished by every channel, its pages were deleted and a poll
    # writes none: the read found no page (221) until the record expired.

    if not channels:
        return 0  # none to take off: an empty list made the record NULL, its column NOT NULL
    with connection.cursor() as cursor:
        cursor.execute(
            _RESET_SPILL_RUNS,
            {
                "namespace": namespace,
                "record_key_pattern": f"{runs_prefix}/%",
                "channels": list(channels),
                "start_lsn": int(start_lsn),
            },
        )
        count = len(cursor.fetchall())
    connection.commit()
    return count


def merge_spill_run(
    connection: Any,
    namespace: str,
    record_key: str,
    record: dict[str, Any],
    since: float | None = None,
) -> dict[str, Any]:
    # Docstring: Merge ``record`` into a spilled run's record, ``done`` channel by channel;
    # return the record as stored. ``since``: how many seconds ago the read marking a channel
    # done began, which refuses the mark of a channel reset since (see _MERGE_SPILL_RUN).

    with connection.cursor() as cursor:
        cursor.execute(
            _MERGE_SPILL_RUN,
            {
                "namespace": namespace,
                "record_key": record_key,
                "record": json.dumps(record, sort_keys=True),
                "since": since,
            },
        )
        row = cursor.fetchone()
    connection.commit()
    if row is None:
        raise LakebaseStateError(f"state record {namespace}/{record_key} is not a spilled run")
    return _as_dict(row[0])


def delete_spill_run(connection: Any, namespace: str, record_key: str) -> None:
    # Docstring: Remove a spilled run's record (its transaction rolled back). Idempotent.

    with connection.cursor() as cursor:
        cursor.execute(_DELETE_SPILL_RUN, {"namespace": namespace, "record_key": record_key})
    connection.commit()


def list_spill_runs(
    connection: Any,
    namespace: str,
    spill_prefix: str,
    scope: str,
    channel: str,
    retention_seconds: float,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    # Docstring: A table's spilled-run records under one scope that ``channel`` has not
    # finished, and the records this call expired.
    #
    # Records older than ``retention_seconds`` go first, under every scope of the table, and
    # come back so the caller can delete their pages: a pipeline that no longer runs has no
    # reader left to expire its own. 0 keeps them.

    expired: list[dict[str, Any]] = []
    with connection.cursor() as cursor:
        if retention_seconds > 0:
            cursor.execute(
                _DELETE_EXPIRED_SPILL_RUNS,
                {
                    "namespace": namespace,
                    "record_key_pattern": f"{spill_prefix}/%",
                    "retention_seconds": float(retention_seconds),
                },
            )
            expired = [_as_dict(row[0]) for row in cursor.fetchall()]
        cursor.execute(
            _SELECT_SPILL_RUNS,
            {
                "namespace": namespace,
                "record_key_pattern": f"{spill_prefix}/{scope}/%",
                "channel": channel,
            },
        )
        rows = cursor.fetchall()
    connection.commit()
    return [_as_dict(row[0]) for row in rows], expired


# One row per staging root: when its next sweep of every table staged there is due. A
# reader takes it once the time has passed, so of the readers staging there one sweeps
# per interval.
_CLAIM_STAGING_SWEEP = _sql(
    """
INSERT INTO state_records (namespace, record_key, record, record_type)
VALUES (
  %(namespace)s, %(record_key)s,
  jsonb_build_object(
    'format_version', 1,
    'next_run_at', extract(epoch FROM clock_timestamp()) + %(interval_seconds)s
  ),
  'staging-sweep'
)
ON CONFLICT (namespace, record_key) DO UPDATE
SET record = EXCLUDED.record
WHERE state_records.record_type = 'staging-sweep'
  AND (state_records.record->>'next_run_at')::double precision
      <= extract(epoch FROM clock_timestamp())
RETURNING record
"""
)


def claim_staging_sweep(
    connection: Any, namespace: str, record_key: str, interval_seconds: float
) -> bool:
    # Docstring: Whether this caller runs the staging sweep due under ``record_key``.

    with connection.cursor() as cursor:
        cursor.execute(
            _CLAIM_STAGING_SWEEP,
            {
                "namespace": namespace,
                "record_key": record_key,
                "interval_seconds": float(interval_seconds),
            },
        )
        claimed = cursor.fetchone() is not None
    connection.commit()
    return claimed


def touch_table_activity(
    connection: Any,
    namespace: str,
    record_key: str,
    table_prefix: str,
    pipeline_id: str,
    touch_interval_seconds: float,
) -> bool:
    # Docstring: Refresh one table/pipeline activity record when its write interval elapsed.

    with connection.cursor() as cursor:
        cursor.execute(
            _TOUCH_TABLE_ACTIVITY,
            {
                "namespace": namespace,
                "record_key": record_key,
                "table_prefix": table_prefix,
                "pipeline_id": pipeline_id,
                "touch_interval_seconds": touch_interval_seconds,
            },
        )
        touched = cursor.fetchone() is not None
    connection.commit()
    return touched


def collect_stale_table_state(
    connection: Any,
    namespace: str,
    gc_record_key: str,
    retention_days: int,
    gc_interval_hours: float,
) -> int:
    # Docstring: Run at most one database-scoped table-state collection per interval.

    with connection.cursor() as cursor:
        cursor.execute(
            _CLAIM_STATE_GC,
            {
                "namespace": namespace,
                "record_key": gc_record_key,
                "gc_interval_seconds": gc_interval_hours * 3600,
                "retention_seconds": retention_days * 86400.0,
            },
        )
        if cursor.fetchone() is None:
            connection.commit()
            return 0
        cursor.execute("SELECT extract(epoch FROM clock_timestamp())")
        cutoff_epoch = float(cursor.fetchone()[0]) - retention_days * 86400
        parameters = {"namespace": namespace, "cutoff_epoch": cutoff_epoch}
        deleted = 0
        for statement in (
            _DELETE_STALE_PIPELINE_STATE,
            _DELETE_UNUSED_TABLE_STATE,
            _DELETE_STALE_ACTIVITY,
            _DELETE_EXPIRED_STAGING_SWEEPS,
        ):
            cursor.execute(statement, parameters)
            deleted += len(cursor.fetchall())
    connection.commit()
    return deleted


# --- abandoned connection identities ----------------------------------------
#
# A connection whose hostname, port, server or database changes reads under new namespaces,
# and nothing swept its old ones again: the stale-state collection and the staging sweeps
# reach only the namespace their reader uses. Another identity's namespace in the project
# goes once nothing of it shows use within the retention.

# The latest use a state row shows: its creation, or for the two rows readers update in
# place, the table read (table-activity) or the collection run (state-gc). CASE, so no row's
# JSON is cast as another type's. A staging sweep's claim counts by its creation: an update's
# is a row of its own, and its next_run_at is 30 days on; the connection-wide one is taken
# again with the state-gc claim, at the same interval.
_STATE_ROW_SEEN = (
    "GREATEST(extract(epoch FROM created_at)::double precision, CASE record_type"
    " WHEN 'table-activity' THEN (record->>'last_used_at')::double precision"
    " WHEN 'state-gc' THEN (record->>'last_run_at')::double precision END)"
)

# The retention a namespace's own readers keep it for, recorded with each collection they
# run (_CLAIM_STATE_GC). A namespace is kept unused for the longer of that and the
# collecting reader's: a connection with a shorter one never takes another's state sooner
# than that one keeps it itself.
_STATE_ROW_RETENTION = (
    "CASE WHEN record_type = 'state-gc'"
    " THEN (record->>'retention_seconds')::double precision END"
)

# Other state namespaces, the longest unused first: those of the connector's own form (a
# Volume key too) with no row or parked CDC handoff used within their retention, and that
# retention, which their staged files are judged by too.
_ABANDONED_STATE_NAMESPACES = _sql(
    f"""
SELECT namespace, GREATEST(%(retention_seconds)s, COALESCE(MAX(kept), 0)) FROM (
  SELECT namespace, MAX({_STATE_ROW_SEEN}) AS seen, MAX({_STATE_ROW_RETENTION}) AS kept
  FROM state_records WHERE namespace <> %(namespace)s GROUP BY namespace
  UNION ALL
  SELECT namespace, MAX(extract(epoch FROM created_at))::double precision, NULL
  FROM cdc_handoff WHERE namespace <> %(namespace)s GROUP BY namespace
) AS identities
WHERE namespace ~ '^[0-9a-f]{{24}}$'
GROUP BY namespace
HAVING MAX(seen) < %(now_epoch)s - GREATEST(%(retention_seconds)s, COALESCE(MAX(kept), 0))
ORDER BY MAX(seen), namespace
LIMIT %(limit)s
"""
)

# Every existing row of a namespace, locked by the delete that follows in the transaction,
# or the error 55P03 at once when another transaction holds one: a namespace written to now
# is in use. Counted, so the rows don't travel.
_LOCK_STATE_RECORDS = _sql(
    """
SELECT COUNT(*) FROM (
  SELECT 1 FROM state_records WHERE namespace = %(namespace)s FOR UPDATE NOWAIT
) AS locked
"""
)
_LOCK_CDC_HANDOFFS = _sql(
    """
SELECT COUNT(*) FROM (
  SELECT 1 FROM cdc_handoff WHERE namespace = %(namespace)s FOR UPDATE NOWAIT
) AS locked
"""
)
_LOCK_CONN_LIMITS = _sql(
    """
SELECT COUNT(*) FROM (
  SELECT 1 FROM conn_limits WHERE namespace = %(namespace)s FOR UPDATE NOWAIT
) AS locked
"""
)
_LOCK_CONN_SLOTS = _sql(
    """
SELECT COUNT(*) FROM (
  SELECT 1 FROM conn_slots WHERE namespace = %(namespace)s FOR UPDATE NOWAIT
) AS locked
"""
)
_LOCK_NOT_AVAILABLE = "55P03"

# One namespace's rows, judged again in the statement that deletes them, after its rows were
# locked: a reader back under the identity since the search keeps them. Each delete judges
# its rows again too.
_DELETE_ABANDONED_STATE = _sql(
    f"""
WITH kept AS (
  SELECT %(now_epoch)s - GREATEST(%(retention_seconds)s, COALESCE(MAX({_STATE_ROW_RETENTION}), 0))
    AS cutoff
  FROM state_records WHERE namespace = %(namespace)s
),
abandoned AS (
  SELECT NOT EXISTS (
    SELECT 1 FROM state_records
    WHERE namespace = %(namespace)s AND {_STATE_ROW_SEEN} >= (SELECT cutoff FROM kept)
  ) AND NOT EXISTS (
    SELECT 1 FROM cdc_handoff
    WHERE namespace = %(namespace)s AND created_at >= to_timestamp((SELECT cutoff FROM kept))
  ) AS gone
),
handoffs AS (
  DELETE FROM cdc_handoff
  WHERE namespace = %(namespace)s AND (SELECT gone FROM abandoned)
    AND created_at < to_timestamp((SELECT cutoff FROM kept))
  RETURNING 1
),
records AS (
  DELETE FROM state_records
  WHERE namespace = %(namespace)s AND (SELECT gone FROM abandoned)
    AND {_STATE_ROW_SEEN} < (SELECT cutoff FROM kept)
  RETURNING 1
)
SELECT (SELECT COUNT(*) FROM handoffs) + (SELECT COUNT(*) FROM records)
"""
)

# Whether a namespace still holds a row: after its delete, one a reader back under it wrote
# meanwhile, a new key, which no lock kept out.
_STATE_NAMESPACE_LEFT = _sql(
    """
SELECT EXISTS (SELECT 1 FROM state_records WHERE namespace = %(namespace)s)
  OR EXISTS (SELECT 1 FROM cdc_handoff WHERE namespace = %(namespace)s)
"""
)

# A slot namespace is in use while a slot of it was claimed, renewed or released, a reader
# waited for one, a holder published its backlog hint, or a bridge its limit since the cutoff.
_SLOT_NAMESPACE_UNUSED = """limits.updated_at < to_timestamp(%(cutoff_epoch)s)
  AND NOT EXISTS (
    SELECT 1 FROM conn_slots AS slot WHERE slot.namespace = limits.namespace
      AND slot.renewed_at >= to_timestamp(%(cutoff_epoch)s))
  AND NOT EXISTS (
    SELECT 1 FROM slot_waiters AS waiter WHERE waiter.namespace = limits.namespace
      AND waiter.heartbeat_at >= to_timestamp(%(cutoff_epoch)s))
  AND NOT EXISTS (
    SELECT 1 FROM backlog_hints AS hint WHERE hint.namespace = limits.namespace
      AND hint.updated_at >= to_timestamp(%(cutoff_epoch)s))"""

# Other slot namespaces, by their limit row, which every bridge publishes before it seeds
# its slots.
_ABANDONED_SLOT_NAMESPACES = _sql(
    f"""
SELECT limits.namespace FROM conn_limits AS limits
WHERE limits.namespace <> %(namespace)s
  AND {_SLOT_NAMESPACE_UNUSED}
ORDER BY limits.updated_at, limits.namespace
LIMIT %(limit)s
"""
)

# One slot namespace's rows, after its limit and slot rows were locked, the limit row first,
# each judged again as it is deleted. A bridge publishes the limit before it seeds the slots
# (_acquire_connection_slot): one publishing now waits on the lock and writes the row again
# after the delete, then seeds slots of its own; a claim or heartbeat holding a slot row
# leaves the namespace alone (55P03).
_DELETE_ABANDONED_SLOTS = _sql(
    f"""
WITH released AS (
  DELETE FROM conn_limits AS limits
  WHERE limits.namespace = %(namespace)s
    AND {_SLOT_NAMESPACE_UNUSED}
  RETURNING limits.namespace
),
slots AS (
  DELETE FROM conn_slots WHERE namespace IN (SELECT namespace FROM released)
    AND (renewed_at IS NULL OR renewed_at < to_timestamp(%(cutoff_epoch)s))
  RETURNING 1
),
progress AS (
  DELETE FROM slot_progress WHERE namespace IN (SELECT namespace FROM released) RETURNING 1
),
waiters AS (
  DELETE FROM slot_waiters WHERE namespace IN (SELECT namespace FROM released)
    AND heartbeat_at < to_timestamp(%(cutoff_epoch)s)
  RETURNING 1
),
cursors AS (
  DELETE FROM slot_rr_cursor WHERE namespace IN (SELECT namespace FROM released) RETURNING 1
),
rotation AS (
  DELETE FROM slot_rotation WHERE namespace IN (SELECT namespace FROM released) RETURNING 1
),
hints AS (
  DELETE FROM backlog_hints WHERE namespace IN (SELECT namespace FROM released)
    AND updated_at < to_timestamp(%(cutoff_epoch)s)
  RETURNING 1
)
SELECT (SELECT COUNT(*) FROM released) + (SELECT COUNT(*) FROM slots)
  + (SELECT COUNT(*) FROM progress) + (SELECT COUNT(*) FROM waiters)
  + (SELECT COUNT(*) FROM cursors) + (SELECT COUNT(*) FROM rotation)
  + (SELECT COUNT(*) FROM hints)
"""
)


def find_abandoned_identities(
    connection: Any,
    namespace: str,
    slot_namespace: str,
    gc_record_key: str,
    retention_days: int,
    gc_interval_hours: float,
    limit: int,
) -> tuple[float, list[tuple[str, float]], list[str]] | None:
    # Docstring: At most once per interval (under ``gc_record_key``): the time it ran, up to
    # ``limit`` state namespaces other than ``namespace`` unused within their retention, each
    # with that retention in seconds, and up to ``limit`` slot namespaces other than
    # ``slot_namespace``. None when another reader of the namespace took the interval's claim.

    retention_seconds = retention_days * 86400.0
    with connection.cursor() as cursor:
        cursor.execute(
            _CLAIM_STATE_GC,
            {
                "namespace": namespace,
                "record_key": gc_record_key,
                "gc_interval_seconds": gc_interval_hours * 3600,
                "retention_seconds": retention_seconds,
            },
        )
        if cursor.fetchone() is None:
            connection.commit()
            return None
        cursor.execute("SELECT extract(epoch FROM clock_timestamp())")
        now_epoch = float(cursor.fetchone()[0])
        cursor.execute(
            _ABANDONED_STATE_NAMESPACES,
            {
                "namespace": namespace,
                "now_epoch": now_epoch,
                "retention_seconds": retention_seconds,
                "limit": int(limit),
            },
        )
        states = [(str(row[0]), float(row[1])) for row in cursor.fetchall()]
        cursor.execute(
            _ABANDONED_SLOT_NAMESPACES,
            {
                "namespace": slot_namespace,
                "cutoff_epoch": now_epoch - retention_seconds,
                "limit": int(limit),
            },
        )
        slots = [str(row[0]) for row in cursor.fetchall()]
    connection.commit()
    return now_epoch, states, slots


def _locked_namespace_rows(cursor: Any, statements: tuple[str, ...], namespace: str) -> bool:
    # Docstring: Lock a namespace's rows by ``statements``; False when another transaction
    # holds one of them (55P03), which the caller rolls back.

    try:
        for statement in statements:
            cursor.execute(statement, {"namespace": namespace})
            cursor.fetchone()
    except Exception as error:  # pylint: disable=broad-except
        code = getattr(error, "sqlstate", None) or getattr(error, "pgcode", None)
        if code == _LOCK_NOT_AVAILABLE:
            return False
        raise
    return True


def delete_abandoned_state_namespace(
    connection: Any, namespace: str, now_epoch: float, retention_seconds: float
) -> int:
    # Docstring: Delete a state namespace's records and CDC handoffs, unless any shows use
    # within its retention (as of ``now_epoch``), a row of it is being written, or a reader
    # wrote one while they went; how many rows went.

    with connection.cursor() as cursor:
        if not _locked_namespace_rows(cursor, (_LOCK_STATE_RECORDS, _LOCK_CDC_HANDOFFS), namespace):
            connection.rollback()
            return 0
        cursor.execute(
            _DELETE_ABANDONED_STATE,
            {
                "namespace": namespace,
                "now_epoch": now_epoch,
                "retention_seconds": retention_seconds,
            },
        )
        row = cursor.fetchone()
        deleted = int(row[0]) if row else 0
        if deleted:
            cursor.execute(_STATE_NAMESPACE_LEFT, {"namespace": namespace})
            left = cursor.fetchone()
            if left and left[0]:
                # A reader back under the identity, whose rows it relies on would go.
                connection.rollback()
                return 0
    connection.commit()
    return deleted


def delete_abandoned_slot_namespace(connection: Any, namespace: str, cutoff_epoch: float) -> int:
    # Docstring: Delete a slot namespace's limit, slots, waiters, rotation and hints, unless
    # any shows use since ``cutoff_epoch`` or a slot of it is being claimed; how many rows
    # went.

    with connection.cursor() as cursor:
        if not _locked_namespace_rows(cursor, (_LOCK_CONN_LIMITS, _LOCK_CONN_SLOTS), namespace):
            connection.rollback()
            return 0
        cursor.execute(
            _DELETE_ABANDONED_SLOTS, {"namespace": namespace, "cutoff_epoch": cutoff_epoch}
        )
        row = cursor.fetchone()
    connection.commit()
    return int(row[0]) if row else 0
