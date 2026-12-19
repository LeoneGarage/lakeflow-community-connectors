"""Offline regressions for the Lakebase-backed slot and state implementation.

Runs against an in-process fake Postgres, so simulate mode needs no credentials,
no network, and no provisioned endpoint. The fake implements only the statements
this connector issues, but it implements the parts that carry the invariants --
``FOR UPDATE SKIP LOCKED`` row selection, the ``(owner, epoch)`` guards,
``GREATEST`` on hint upserts, and ``ON CONFLICT DO NOTHING RETURNING`` -- because
those are exactly what these tests exercise.

Every behaviour asserted here was first confirmed against a live Lakebase
endpoint; this module is the offline guard that keeps it from regressing.

Importing ``informix_test_support`` first installs its PySpark stubs, which the connector's
imports require and which there is no reason to duplicate.
"""

from __future__ import annotations

import concurrent.futures
import hashlib
import http.client
import io
import json
import math
import os
import re
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest import mock

import informix_modules
import informix_test_support as _pyspark_stubs  # noqa: F401
from databricks.labs.community_connector.sources.informix import lakebase_state
from informix_test_support import (  # noqa: E402
    FakeBridge,
    InformixLakeflowConnect,
    LakeflowContractCase,
    _drain_snapshots_inline,
    _OfflineLakebase,
    _read_cdc_directly,
    informix_module,
)


class _LockNotAvailable(Exception):
    # What the driver raises for FOR UPDATE NOWAIT on a row another transaction holds.
    sqlstate = "55P03"


class _FakeCursor:
    """Executes the connector's statements against dictionaries.

    Dispatch is by distinctive substring rather than by parsing SQL: the point is
    to model the *semantics* the real statements rely on, and a parser would add
    surface without adding fidelity. An unrecognised statement raises so a new
    query cannot silently pass its tests.
    """

    def __init__(self, database: "_FakeDatabase", connection: "_FakeConnection") -> None:
        self._database = database
        self._connection = connection
        self._result: list[tuple] = []

    def __enter__(self) -> "_FakeCursor":
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def close(self) -> None:
        return None

    def fetchone(self) -> tuple | None:
        return self._result[0] if self._result else None

    def fetchall(self) -> list[tuple]:
        return list(self._result)

    def execute(self, statement: str, parameters: dict | tuple | None = None) -> None:
        text = " ".join(statement.split())
        args = parameters or {}
        self._result = []
        if (
            text.startswith("CREATE TABLE")
            or text.startswith("CREATE INDEX")
            or text.startswith("ALTER TABLE")
            or text.startswith("DO $$")
        ):
            # DDL / the guarded waiter_class migration DO block: the fake always models
            # the column as present (see _enqueue_waiter), so the migration is a no-op here.
            return
        # Abandoned connection identities: ahead of the statements they share a table with.
        if "FOR UPDATE NOWAIT" in text:
            self._lock_namespace_rows(args, text)
            return
        if "AS identities" in text and "FROM state_records" in text:
            self._abandoned_states(args)
            return
        if text.startswith("WITH kept AS"):
            self._delete_abandoned_state(args)
            return
        if text.startswith("SELECT EXISTS (SELECT 1 FROM state_records WHERE namespace"):
            with self._database.lock:
                self._result = [
                    (
                        any(key[0] == args["namespace"] for key in self._database.records)
                        or any(key[0] == args["namespace"] for key in self._database.handoff),
                    )
                ]
            return
        if text.startswith("SELECT limits.namespace FROM conn_limits AS limits"):
            self._abandoned_slots(args)
            return
        if text.startswith("WITH released AS"):
            self._delete_abandoned_slots(args)
            return
        if "INSERT INTO conn_slots" in text:
            self._seed_slots(args)
            return
        # Acquisition leads with a CTE; _acquire honours the statement's own ordering
        # clauses.
        if text.startswith("WITH live AS"):
            self._acquire(args, text)
            return
        if "INSERT INTO slot_rotation" in text:
            self._advance_rr_cursor(args)
            return
        if "UPDATE conn_slots SET renewed_at = now()" in text:
            self._heartbeat(args, text)
            return
        if "UPDATE conn_slots SET owner = NULL" in text:
            self._release(args, text)
            return
        if "SUM(epoch) FROM conn_slots" in text and "SUM(progress) FROM slot_progress" in text:
            with self._database.lock:
                total = sum(
                    row["epoch"]
                    for (namespace, _slot_id), row in self._database.slots.items()
                    if namespace == args["namespace"]
                ) + sum(
                    count
                    for (namespace, _slot_id), count in self._database.progress.items()
                    if namespace == args["namespace"]
                )
            self._result = [(total,)]
            return
        if "INSERT INTO slot_progress" in text:
            with self._database.lock:
                key = (args["namespace"], args["slot_id"])
                self._database.progress[key] = self._database.progress.get(key, 0) + 1
            return
        if "INSERT INTO slot_waiters" in text:
            self._enqueue_waiter(args)
            return
        if "UPDATE slot_waiters SET heartbeat_at = now()" in text:
            self._heartbeat_waiter(args)
            return
        if "DELETE FROM slot_waiters" in text:
            self._delete_waiter(args, text)
            return
        if "INSERT INTO backlog_hints" in text:
            self._write_hint(args, text)
            return
        if "SELECT table_name, lsn FROM backlog_hints" in text:
            self._read_hints(args, text)
            return
        if "INSERT INTO cdc_handoff" in text:
            self._put_handoff(args)
            return
        if "FROM cdc_handoff" in text and text.startswith("SELECT"):
            self._get_handoff(args)
            return
        if text.startswith("DELETE FROM cdc_handoff"):
            self._delete_handoff(args)
            return
        if "INSERT INTO conn_limits" in text:
            self._write_limit(args)
            return
        if "FROM conn_limits" in text:
            self._read_limit(args)
            return
        if "'cdc-spill-run'" in text and "INSERT INTO state_records" in text:
            self._merge_spill_run(args)
            return
        if "'cdc-spill-run'" in text and text.startswith("DELETE FROM state_records"):
            if "created_at" in text:
                self._delete_expired_spill_runs(args)
            else:
                self._delete_spill_run(args)
            return
        if "'cdc-spill-run'" in text and text.startswith("SELECT record FROM state_records"):
            self._select_spill_runs(args)
            return
        if "'cdc-spill-run'" in text and text.startswith("UPDATE state_records"):
            self._reset_spill_runs(args)
            return
        if "'table-activity'" in text and "INSERT INTO state_records" in text:
            self._touch_activity(args)
            return
        if "'state-gc'" in text and "INSERT INTO state_records" in text:
            self._claim_state_gc(args)
            return
        if "'staging-sweep'" in text and "INSERT INTO state_records" in text:
            self._claim_staging_sweep(args)
            return
        if text.startswith("SELECT extract(epoch FROM clock_timestamp())"):
            self._result = [(self._database.now(),)]
            return
        if "INSERT INTO state_records" in text:
            self._insert_record(args, text)
            return
        if "SELECT record FROM state_records" in text:
            self._select_record(args)
            return
        if (
            text.startswith("DELETE FROM state_records")
            and isinstance(args, dict)
            and "pipeline_scope_pattern" in args
        ):
            self._delete_obsolete_scopes(args)
            return
        if text.startswith("DELETE FROM"):
            self._result = []
            return
        if text.startswith("SELECT quote_ident"):
            # Model the server's quoting well enough to prove the connector routes
            # identifiers through it: quote and double any embedded quote.
            name = args[0] if isinstance(args, tuple) else args["name"]
            self._result = [('"' + str(name).replace('"', '""') + '"',)]
            return
        if text.startswith("SELECT quote_literal"):
            value = args[0] if isinstance(args, tuple) else args["value"]
            self._result = [("'" + str(value).replace("'", "''") + "'",)]
            return
        if text.startswith("SELECT pg_advisory_xact_lock"):
            self._connection.acquire_role_advisory_lock()
            return
        if text.startswith("SELECT 1 FROM pg_roles WHERE rolname"):
            name = args[0] if isinstance(args, tuple) else args["name"]
            self._result = [(1,)] if name in self._database.roles else []
            return
        if text.startswith("CREATE ROLE") or text.startswith("ALTER ROLE"):
            self._role_password(text, args)
            return
        if text.startswith("SELECT has_schema_privilege('public', 'CREATE')"):
            self._result = [(self._database.public_create,)]
            return
        if text.startswith("GRANT "):
            if "ON SCHEMA public" in text:
                self._database.public_create = True
            # Both the role and the database reach this statement as identifiers,
            # and both come from connection options, so both must be quoted.
            for identifier in text.replace(" TO ", " ON ").split(" ON ")[1:]:
                word = identifier.replace("DATABASE ", "").replace("SCHEMA ", "").strip()
                if word in ("public",) or word.startswith('"'):
                    continue
                raise AssertionError(
                    f"GRANT identifier was not quoted by the server: {word!r}. "
                    "Route it through quote_ident rather than interpolating it."
                )
            return
        raise AssertionError(f"fake Postgres received an unmodelled statement: {text[:120]}")

    def _role_password(self, text: str, args: dict | tuple) -> None:
        """Apply CREATE/ALTER ROLE, recording the password and login flag."""

        # The role name is an identifier in the statement text, not a parameter,
        # so recover it the same way the server would -- by unquoting it. An
        # unquoted identifier is rejected rather than tolerated: a real server
        # folds it to lower case and fails outright on a name containing a quote
        # or a hyphen, so accepting it here would hide exactly the injection and
        # case-folding bugs that routing through ``quote_ident`` prevents.
        head = text.split(" ROLE ", 1)[1].split(" WITH ", 1)[0].strip()
        if not (head.startswith('"') and head.endswith('"')):
            raise AssertionError(
                f"role identifier was not quoted by the server: {head!r}. "
                "Route it through quote_ident rather than interpolating it."
            )
        name = head[1:-1].replace('""', '"')
        # Utility statements take no bind parameters under psycopg 3's server-side
        # binding ("syntax error at or near $1"), so the password must arrive as a
        # literal the server quoted.
        if args:
            raise AssertionError("CREATE/ALTER ROLE was sent bind parameters")
        literal = text.split(" PASSWORD ", 1)[1].strip()
        if not (literal.startswith("'") and literal.endswith("'")):
            raise AssertionError(f"role password was not quoted by the server: {literal!r}")
        password = literal[1:-1].replace("''", "'")
        creating = text.startswith("CREATE ROLE")
        with self._database.lock:
            if creating and name in self._database.roles:
                raise AssertionError(f"CREATE ROLE for existing role {name}")
            if not creating and name not in self._database.roles:
                raise AssertionError(f"ALTER ROLE for absent role {name}")
            self._database.roles[name] = {
                "password": password,
                "can_login": "LOGIN" in text,
            }

    # -- conn_slots ---------------------------------------------------------

    def _seed_slots(self, args: dict) -> None:
        namespace, count = args if isinstance(args, tuple) else (args["ns"], args["n"])
        with self._database.lock:
            for slot_id in range(int(count)):
                self._database.slots.setdefault(
                    (namespace, slot_id),
                    {"owner": None, "epoch": 0, "scope": None, "renewed_at": None},
                )

    def _acquire(self, args: dict, text: str) -> None:
        # Honour the statement's own predicates rather than assuming them, so a
        # dropped clause changes behaviour here exactly as it would in Postgres.
        bounded_below = "slot_id >= %(floor)s" in text
        bounded_above = "slot_id < %(ceiling)s" in text
        expires = "renewed_at < now() - make_interval(secs => %(lease)s)" in text
        # The queue's NOT EXISTS over the live waiters, ranked by the rotation cursor:
        # a slot is eligible only when no waiter ranked ahead is also eligible for it.
        queued = "slot_rotation" in text
        now = self._database.now()
        with self._database.lock:
            eligible = sorted(
                slot_id
                for (namespace, slot_id), row in self._database.slots.items()
                if namespace == args["namespace"]
                and (not bounded_below or slot_id >= args["floor"])
                and (not bounded_above or slot_id < args["ceiling"])
                and (
                    row["owner"] is None
                    or (
                        expires
                        and (row["renewed_at"] is None or now - row["renewed_at"] > args["lease"])
                    )
                )
            )
            if queued:
                eligible = self._round_robin_eligible(args, eligible, now)
            if not eligible:
                return
            # SKIP LOCKED semantics: the lock is held for the whole claim, so a
            # concurrent acquirer never observes this row mid-update and moves on
            # to the next eligible one instead of blocking.
            slot_id = eligible[0]
            row = self._database.slots[(args["namespace"], slot_id)]
            row["owner"] = args["owner"]
            if "epoch = epoch + 1" in text:
                row["epoch"] += 1
            row["scope"] = args["scope"]
            row["renewed_at"] = now
            self._result = [(slot_id, row["epoch"])]

    def _round_robin_eligible(self, args: dict, eligible: list, now: float) -> list:
        """Filter ``eligible`` to the slots this ticket may claim under round-robin.

        Mirrors _ACQUIRE_SLOT: read each slot's rotation cursor (``last_class``, default
        -1), rank each live waiter's class by cyclic distance after it -- rot = (class -
        last - 1) mod N -- key it (rot, ticket), and keep a slot only when no live waiter
        with a *lower* key has a band covering it. So the class next in the slot's
        rotation is served first, wrapping, one class per grant. Called under the
        database lock.
        """

        ttl = float(args["waiter_ttl"])
        num_classes = int(args["num_classes"])
        live = {
            ticket: waiter
            for (ns, ticket), waiter in self._database.waiters.items()
            if ns == args["namespace"] and now - waiter["heartbeat_at"] <= ttl
        }

        def rr_key(ticket: int, slot_id: int) -> tuple:
            last_class = self._database.rr_cursor.get((args["namespace"], slot_id), -1)
            waiter_class = live[ticket].get("waiter_class", 0)
            rot = (waiter_class - last_class - 1 + num_classes) % num_classes
            return (rot, ticket)

        me_ticket = args["ticket_id"]
        if me_ticket not in live:
            # A reaped/stale ticket wins nothing until it heartbeats again -- the CROSS
            # JOIN me produces no row.
            return []
        return [
            slot_id
            for slot_id in eligible
            if not any(
                waiter["floor"] <= slot_id < waiter["ceiling"]
                and rr_key(ticket, slot_id) < rr_key(me_ticket, slot_id)
                for ticket, waiter in live.items()
            )
        ]

    def _advance_rr_cursor(self, args: dict) -> None:
        with self._database.lock:
            key = (args["namespace"], int(args["slot_id"]))
            self._database.rr_cursor[key] = int(args["waiter_class"])

    def _guarded(self, args: dict, text: str) -> dict | None:
        # Apply only the guards the statement actually carries: dropping
        # "epoch = %(epoch)s" must let a stale caller through here, just as it
        # would in Postgres.
        row = self._database.slots.get((args["namespace"], args["slot_id"]))
        if row is None:
            return None
        if "owner = %(owner)s" in text and row["owner"] != args["owner"]:
            return None
        if "epoch = %(epoch)s" in text and row["epoch"] != args["epoch"]:
            return None
        return row

    def _heartbeat(self, args: dict, text: str) -> None:
        with self._database.lock:
            row = self._guarded(args, text)
            if row is None:
                return
            row["renewed_at"] = self._database.now()
            self._result = [(args["slot_id"],)]

    def _release(self, args: dict, text: str) -> None:
        with self._database.lock:
            row = self._guarded(args, text)
            if row is None:
                return
            row["owner"] = None
            row["scope"] = None
            row["renewed_at"] = self._database.now()
            self._result = [(args["slot_id"],)]

    # -- slot_waiters -------------------------------------------------------

    def _enqueue_waiter(self, args: dict) -> None:
        with self._database.lock:
            # bigserial: a single monotonic sequence, so a later enqueue always
            # gets a strictly larger ticket than an earlier one.
            self._database.waiter_seq += 1
            ticket_id = self._database.waiter_seq
            self._database.waiters[(args["namespace"], ticket_id)] = {
                "owner": args["owner"],
                "floor": int(args["floor"]),
                "ceiling": int(args["ceiling"]),
                "waiter_class": int(args.get("waiter_class", 0)),
                "heartbeat_at": self._database.now(),
            }
            self._result = [(ticket_id,)]

    def _heartbeat_waiter(self, args: dict) -> None:
        with self._database.lock:
            waiter = self._database.waiters.get((args["namespace"], args["ticket_id"]))
            if waiter is None:
                return
            waiter["heartbeat_at"] = self._database.now()
            self._result = [(args["ticket_id"],)]

    def _delete_waiter(self, args: dict, text: str) -> None:
        now = self._database.now()
        with self._database.lock:
            if "heartbeat_at <" in text:
                # Reap: drop every ticket in the namespace whose owner stopped
                # heartbeating past the TTL.
                ttl = float(args["waiter_ttl"])
                stale = [
                    key
                    for key, waiter in self._database.waiters.items()
                    if key[0] == args["namespace"] and now - waiter["heartbeat_at"] > ttl
                ]
                for key in stale:
                    del self._database.waiters[key]
            else:
                # Dequeue one ticket by id.
                self._database.waiters.pop((args["namespace"], args["ticket_id"]), None)

    # -- backlog_hints ------------------------------------------------------

    def _write_hint(self, args: dict, text: str) -> None:
        key = (args["namespace"], args["table_name"])
        monotonic = "GREATEST(backlog_hints.lsn, EXCLUDED.lsn)" in text
        with self._database.lock:
            existing = self._database.hints.get(key)
            lsn = int(args["lsn"])
            if monotonic and existing is not None:
                lsn = max(int(existing["lsn"]), lsn)
            self._database.hints[key] = {"lsn": lsn, "updated_at": self._database.now()}

    def _read_hints(self, args: dict, text: str) -> None:
        fresh_only = "updated_at > now() - make_interval(secs => %(max_age)s)" in text
        now = self._database.now()
        with self._database.lock:
            self._result = [
                (table_name, row["lsn"])
                for (namespace, table_name), row in self._database.hints.items()
                if namespace == args["namespace"]
                and (not fresh_only or now - row["updated_at"] < float(args["max_age"]))
            ]

    # -- cdc_handoff --------------------------------------------------------

    def _put_handoff(self, args: dict) -> None:
        key = (args["namespace"], args["table_key"], int(args["channel"]))
        with self._database.lock:
            self._database.handoff[key] = {
                "offset_json": args["offset_json"],
                "schema_fp": args["schema_fp"],
                "created_at": self._database.now(),
            }

    def _get_handoff(self, args: dict) -> None:
        key = (args["namespace"], args["table_key"], int(args["channel"]))
        with self._database.lock:
            row = self._database.handoff.get(key)
            if row is not None:
                self._result = [(row["offset_json"], row["schema_fp"])]

    def _delete_handoff(self, args: dict) -> None:
        key = (args["namespace"], args["table_key"], int(args["channel"]))
        with self._database.lock:
            self._database.handoff.pop(key, None)

    # -- conn_limits --------------------------------------------------------

    def _write_limit(self, args: dict) -> None:
        with self._database.lock:
            self._database.limits[args["namespace"]] = {
                "max_connections": int(args["max_connections"]),
                "version": int(args["version"]),
                "updated_at": self._database.now(),
            }

    def _read_limit(self, args: dict) -> None:
        with self._database.lock:
            row = self._database.limits.get(args["namespace"])
            if row is not None:
                self._result = [(row["max_connections"], row["version"])]

    # -- state_records ------------------------------------------------------

    def _insert_record(self, args: dict, text: str) -> None:
        key = (args["namespace"], args["record_key"])
        immutable = "DO NOTHING" in text
        # The two LSN publishers differ only in the comparison direction of their
        # ON CONFLICT ... WHERE (and the minimum one also matches on scope), so tell them
        # apart by that operator rather than by the shared start_lsn reference.
        minimum_lsn = "::numeric > (EXCLUDED.record->>'start_lsn')" in text
        maximum_lsn = "::numeric < (EXCLUDED.record->>'start_lsn')" in text
        own_start = "record->>'own_start' IS DISTINCT FROM" in text
        with self._database.lock:
            if key in self._database.records and immutable:
                return  # ON CONFLICT DO NOTHING: no row returned
            if key in self._database.records and own_start:
                existing = json.loads(self._database.records[key])
                candidate = json.loads(args["record"])
                if self._database.record_types.get(key) != args.get(
                    "record_type"
                ) or existing.get("table") != candidate.get("table"):
                    return
                if "own_start" in candidate:
                    if existing.get("own_start") == candidate["own_start"]:
                        return
                elif "start_lsn" in existing and int(existing["start_lsn"]) <= int(
                    candidate["start_lsn"]
                ):
                    return
                else:
                    candidate = {**existing, **candidate}
                self._database.records[key] = json.dumps(candidate)
                self._result = [(self._database.records[key],)]
                return
            if key in self._database.records and (minimum_lsn or maximum_lsn):
                existing = json.loads(self._database.records[key])
                candidate = json.loads(args["record"])
                fields = ("format_version", "table")
                if minimum_lsn:
                    fields = ("format_version", "scope", "table")
                compatible = all(existing.get(field) == candidate.get(field) for field in fields)
                if not compatible:
                    return
                current, proposed = int(existing["start_lsn"]), int(candidate["start_lsn"])
                if minimum_lsn and current <= proposed:
                    return
                another_update = (
                    "snapshot_scope" in candidate
                    and existing.get("snapshot_scope") != candidate["snapshot_scope"]
                )
                if maximum_lsn and current >= proposed and not another_update:
                    return
            self._database.records[key] = args["record"]
            self._database.record_types.setdefault(key, args.get("record_type", "generic"))
            self._database.record_created.setdefault(key, self._database.now())
            self._result = [(args["record"],)]

    def _merge_spill_run(self, args: dict) -> None:
        # ON CONFLICT takes the candidate's fields over the stored record's and merges
        # ``done`` channel by channel; another type's row is left.
        key = (args["namespace"], args["record_key"])
        candidate = json.loads(args["record"])
        with self._database.lock:
            stored = self._database.records.get(key)
            if stored is None:
                record = candidate
                self._database.record_types[key] = "cdc-spill-run"
                self._database.record_created[key] = self._database.now()
            elif self._database.record_types.get(key) != "cdc-spill-run":
                return
            else:
                stored = json.loads(stored)
                # A channel reset ``since`` seconds ago or less is not marked done again, and
                # ``reset_at`` is the reset's alone, as in _MERGE_SPILL_RUN.
                marks = candidate.get("done") or {}
                since = args.get("since")
                reset_at = stored.get("reset_at") or {}
                if since is not None and any(
                    channel in reset_at and reset_at[channel] >= self._database.now() - since
                    for channel in marks
                ):
                    marks = {}
                done = {**(stored.get("done") or {}), **marks}
                fields = {k: v for k, v in candidate.items() if k not in ("done", "reset_at")}
                record = {**stored, **fields, "done": done}
            raw = json.dumps(record)
            self._database.records[key] = raw
            self._result = [(raw,)]

    def _spill_run_keys(self, args: dict) -> list[tuple[str, str]]:
        prefix = args["record_key_pattern"].removesuffix("%")
        return [
            key
            for key in self._database.records
            if key[0] == args["namespace"]
            and key[1].startswith(prefix)
            and self._database.record_types.get(key) == "cdc-spill-run"
        ]

    def _delete_obsolete_scopes(self, args: dict) -> None:
        # The records under a key prefix whose scope is another update of the pipeline:
        # neither the current one nor the one retained.
        prefix = args["record_key_pattern"].removesuffix("%")
        updates = args["pipeline_scope_pattern"].removesuffix("%")
        deleted = []
        with self._database.lock:
            for key, raw in list(self._database.records.items()):
                if key[0] != args["namespace"] or not key[1].startswith(prefix):
                    continue
                try:
                    scope = json.loads(raw).get("scope")
                except (TypeError, ValueError, AttributeError):
                    continue
                if (
                    isinstance(scope, str)
                    and scope.startswith(updates)
                    and scope != args["current_scope"]
                    and scope != args["retained_scope"]
                ):
                    self._forget_record(key)
                    deleted.append((key[1],))
        self._result = deleted

    def _forget_record(self, key: tuple[str, str]) -> None:
        self._database.records.pop(key, None)
        self._database.record_types.pop(key, None)
        self._database.record_created.pop(key, None)

    def _reset_spill_runs(self, args: dict) -> None:
        # The runs above the start lose the channels' done marks; RETURNING their keys.
        self._result = []
        with self._database.lock:
            for key in self._spill_run_keys(args):
                record = json.loads(self._database.records[key])
                committed = record.get("commit_lsn")
                if committed is not None and int(committed) <= int(args["start_lsn"]):
                    continue
                done = {
                    channel: mark
                    for channel, mark in (record.get("done") or {}).items()
                    if channel not in args["channels"]
                }
                reset_at = {
                    **(record.get("reset_at") or {}),
                    **{channel: self._database.now() for channel in args["channels"]},
                }
                self._database.records[key] = json.dumps(
                    {**record, "done": done, "reset_at": reset_at}
                )
                self._result.append((key[1],))

    def _delete_spill_run(self, args: dict) -> None:
        key = (args["namespace"], args["record_key"])
        with self._database.lock:
            if self._database.record_types.get(key) == "cdc-spill-run":
                self._forget_record(key)

    def _delete_expired_spill_runs(self, args: dict) -> None:
        # RETURNING record: the deleted records come back.
        cutoff = self._database.now() - float(args["retention_seconds"])
        self._result = []
        with self._database.lock:
            for key in self._spill_run_keys(args):
                if self._database.record_created.get(key, cutoff) < cutoff:
                    self._result.append((self._database.records[key],))
                    self._forget_record(key)

    def _select_spill_runs(self, args: dict) -> None:
        with self._database.lock:
            self._result = [
                (self._database.records[key],)
                for key in self._spill_run_keys(args)
                if args["channel"]
                not in (json.loads(self._database.records[key]).get("done") or {})
            ]

    def _touch_activity(self, args: dict) -> None:
        key = (args["namespace"], args["record_key"])
        now = self._database.now()
        with self._database.lock:
            existing = self._database.records.get(key)
            if existing is not None:
                last_used = float(json.loads(existing)["last_used_at"])
                if last_used > now - float(args["touch_interval_seconds"]):
                    return
            record = {
                "format_version": 1,
                "pipeline_id": args["pipeline_id"],
                "table_prefix": args["table_prefix"],
                "last_used_at": now,
            }
            raw = json.dumps(record)
            self._database.records[key] = raw
            self._database.record_types.setdefault(key, "table-activity")
            self._database.record_created.setdefault(key, now)
            self._result = [(raw,)]

    def _claim_state_gc(self, args: dict) -> None:
        key = (args["namespace"], args["record_key"])
        now = self._database.now()
        with self._database.lock:
            existing = self._database.records.get(key)
            if existing is not None and float(json.loads(existing)["next_run_at"]) > now:
                return
            record = {
                "format_version": 1,
                "last_run_at": now,
                "next_run_at": now + float(args["gc_interval_seconds"]),
            }
            if "retention_seconds" in args:
                record["retention_seconds"] = float(args["retention_seconds"])
            raw = json.dumps(record)
            self._database.records[key] = raw
            self._database.record_types.setdefault(key, "state-gc")
            self._database.record_created.setdefault(key, now)
            self._result = [(raw,)]

    def _claim_staging_sweep(self, args: dict) -> None:
        # Inserted, or taken over once next_run_at has passed; another type's row is left.
        key = (args["namespace"], args["record_key"])
        now = self._database.now()
        with self._database.lock:
            existing = self._database.records.get(key)
            if existing is not None and (
                self._database.record_types.get(key) != "staging-sweep"
                or float(json.loads(existing)["next_run_at"]) > now
            ):
                return
            raw = json.dumps(
                {"format_version": 1, "next_run_at": now + float(args["interval_seconds"])}
            )
            self._database.records[key] = raw
            self._database.record_types[key] = "staging-sweep"
            self._database.record_created.setdefault(key, now)
            self._result = [(raw,)]

    # -- abandoned connection identities ------------------------------------

    _IN_PLACE_USE = {"table-activity": "last_used_at", "state-gc": "last_run_at"}

    def _row_seen(self, key: tuple[str, str]) -> float:
        # _STATE_ROW_SEEN of one record: its creation, or its in-place use by type.
        seen = self._database.record_created.get(key, -math.inf)
        field = self._IN_PLACE_USE.get(self._database.record_types.get(key))
        value = json.loads(self._database.records[key]).get(field) if field else None
        return max(seen, float(value)) if value is not None else seen

    def _namespace_seen(self, namespace: str) -> float:
        # The latest use any of a namespace's records or handoffs shows.
        seen = [self._row_seen(key) for key in self._database.records if key[0] == namespace]
        seen += [
            row.get("created_at", math.inf)
            for key, row in self._database.handoff.items()
            if key[0] == namespace
        ]
        return max(seen, default=-math.inf)

    def _namespace_kept(self, namespace: str, args: dict) -> float:
        # _STATE_ROW_RETENTION: kept for the longer of the collector's retention and the one
        # its own readers recorded with their collections.
        recorded = [
            float(json.loads(raw).get("retention_seconds") or 0)
            for key, raw in self._database.records.items()
            if key[0] == namespace and self._database.record_types.get(key) == "state-gc"
        ]
        return max([float(args["retention_seconds"]), *recorded])

    def _namespace_cutoff(self, namespace: str, args: dict) -> float:
        return float(args["now_epoch"]) - self._namespace_kept(namespace, args)

    def _lock_namespace_rows(self, args: dict, text: str) -> None:
        # FOR UPDATE NOWAIT: a namespace another transaction writes to is busy (55P03).
        namespace = args["namespace"]
        if namespace in self._database.busy_namespaces:
            raise _LockNotAvailable(f"could not obtain lock on a row of {namespace}")
        table = {
            "FROM state_records": self._database.records,
            "FROM cdc_handoff": self._database.handoff,
            "FROM conn_limits": {(key,): row for key, row in self._database.limits.items()},
            "FROM conn_slots": self._database.slots,
        }
        rows = next(rows for name, rows in table.items() if name in text)
        with self._database.lock:
            self._result = [(sum(1 for key in rows if key[0] == namespace),)]

    def _abandoned_states(self, args: dict) -> None:
        with self._database.lock:
            namespaces = {key[0] for key in self._database.records}
            namespaces |= {key[0] for key in self._database.handoff}
            found = sorted(
                (self._namespace_seen(namespace), namespace)
                for namespace in namespaces
                if namespace != args["namespace"]
                and re.fullmatch("[0-9a-f]{24}", namespace)
                and self._namespace_seen(namespace) < self._namespace_cutoff(namespace, args)
            )
            self._result = [
                (namespace, self._namespace_kept(namespace, args))
                for _, namespace in found[: int(args["limit"])]
            ]

    def _delete_abandoned_state(self, args: dict) -> None:
        namespace = args["namespace"]
        with self._database.lock:
            cutoff = self._namespace_cutoff(namespace, args)
            if self._namespace_seen(namespace) >= cutoff:
                self._result = [(0,)]
                return
            records = [
                key
                for key in self._database.records
                if key[0] == namespace and self._row_seen(key) < cutoff
            ]
            handoffs = [
                key
                for key, row in self._database.handoff.items()
                if key[0] == namespace and row.get("created_at", math.inf) < cutoff
            ]
            for key in records:
                self._forget_record(key)
            for key in handoffs:
                del self._database.handoff[key]
        self._result = [(len(records) + len(handoffs),)]

    def _slot_namespace_unused(self, namespace: str, cutoff: float) -> bool:
        # _SLOT_NAMESPACE_UNUSED: its limit row, and no slot, waiter or hint, used since.
        limit = self._database.limits.get(namespace)
        if limit is None or limit.get("updated_at", math.inf) >= cutoff:
            return False
        renewed = [
            row["renewed_at"]
            for key, row in self._database.slots.items()
            if key[0] == namespace and row["renewed_at"] is not None
        ]
        waited = [
            row["heartbeat_at"]
            for key, row in self._database.waiters.items()
            if key[0] == namespace
        ]
        hinted = [
            row["updated_at"] for key, row in self._database.hints.items() if key[0] == namespace
        ]
        return all(moment < cutoff for moment in (*renewed, *waited, *hinted))

    def _abandoned_slots(self, args: dict) -> None:
        cutoff = float(args["cutoff_epoch"])
        with self._database.lock:
            found = sorted(
                (row.get("updated_at", math.inf), namespace)
                for namespace, row in self._database.limits.items()
                if namespace != args["namespace"] and self._slot_namespace_unused(namespace, cutoff)
            )
        self._result = [(namespace,) for _, namespace in found[: int(args["limit"])]]

    def _delete_abandoned_slots(self, args: dict) -> None:
        namespace = args["namespace"]
        with self._database.lock:
            if not self._slot_namespace_unused(namespace, float(args["cutoff_epoch"])):
                self._result = [(0,)]
                return
            del self._database.limits[namespace]
            removed = 1
            cutoff = float(args["cutoff_epoch"])
            # Each with the statement's own guard: a row used since the judgment stays.
            for table, used in (
                (self._database.slots, lambda row: (row["renewed_at"] or -math.inf) >= cutoff),
                (self._database.progress, lambda row: False),
                (self._database.waiters, lambda row: row["heartbeat_at"] >= cutoff),
                (self._database.rr_cursor, lambda row: False),
                (self._database.hints, lambda row: row["updated_at"] >= cutoff),
            ):
                keys = [key for key, row in table.items() if key[0] == namespace and not used(row)]
                for key in keys:
                    del table[key]
                removed += len(keys)
        self._result = [(removed,)]

    def _select_record(self, args: dict) -> None:
        key = (args["namespace"], args["record_key"])
        with self._database.lock:
            stored = self._database.records.get(key)
            if stored is not None:
                self._result = [(stored,)]


class _FakeDatabase:
    """Shared state behind every fake connection, with a controllable clock."""

    def __init__(self) -> None:
        self.slots: dict[tuple[str, int], dict] = {}
        # slot_progress: the work each slot's holders counted, keyed (namespace, slot_id).
        self.progress: dict[tuple[str, int], int] = {}
        # Fair-queue tickets, keyed (namespace, ticket_id); waiter_seq is the
        # bigserial sequence behind ticket_id.
        self.waiters: dict[tuple[str, int], dict] = {}
        self.waiter_seq: int = 0
        # Round-robin rotation cursors: (namespace, slot_id) -> class the slot served last.
        self.rr_cursor: dict[tuple[str, int], int] = {}
        self.hints: dict[tuple[str, str], dict] = {}
        self.limits: dict[str, dict] = {}
        self.records: dict[tuple[str, str], str] = {}
        # Each record's record_type and created_at (on the fake clock), set on first insert.
        self.record_types: dict[tuple[str, str], str] = {}
        self.record_created: dict[tuple[str, str], float] = {}
        # Checkpoint-handoff tokens, keyed (namespace, table_key, channel).
        self.handoff: dict[tuple[str, str, int], dict] = {}
        # Namespaces another transaction holds a row of: locking them FOR UPDATE NOWAIT fails.
        self.busy_namespaces: set[str] = set()
        # Postgres roles, so password provisioning and validation are testable
        # without a live endpoint.
        self.roles: dict[str, dict] = {}
        # Whether the state role may create in this database's public schema (granted
        # per database: none by default from PostgreSQL 15 on).
        self.public_create = True
        self.role_advisory_lock = threading.Lock()
        self.lock = threading.RLock()
        self.offset = 0.0

    def now(self) -> float:
        return time.monotonic() + self.offset

    def advance(self, seconds: float) -> None:
        """Move the clock forward so lease expiry is testable without sleeping."""

        self.offset += seconds


class _FakeConnection:
    def __init__(self, database: _FakeDatabase) -> None:
        self._database = database
        self.closed = False
        self.commits = 0
        self.rollbacks = 0
        self._holds_role_advisory_lock = False

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self._database, self)

    def acquire_role_advisory_lock(self) -> None:
        if not self._holds_role_advisory_lock:
            self._database.role_advisory_lock.acquire()
            self._holds_role_advisory_lock = True

    def _release_role_advisory_lock(self) -> None:
        if self._holds_role_advisory_lock:
            self._holds_role_advisory_lock = False
            self._database.role_advisory_lock.release()

    def commit(self) -> None:
        self.commits += 1
        self._release_role_advisory_lock()

    def rollback(self) -> None:
        self.rollbacks += 1
        self._release_role_advisory_lock()

    def close(self) -> None:
        self._release_role_advisory_lock()
        self.closed = True


class LakebaseSlotTests(unittest.TestCase):
    def setUp(self) -> None:
        self.database = _FakeDatabase()
        self.connection = _FakeConnection(self.database)
        lakebase_state.ensure_schema(self.connection)
        lakebase_state.seed_slots(self.connection, "ns", 16)

    def acquire(self, owner: str, **kwargs):
        # Claim as the connector does: queue a ticket, try once, then drop the ticket so
        # it cannot hold back the next claim.
        parameters = {"slot_count": 16, "lease_seconds": 120.0}
        parameters.update(kwargs)
        ticket = lakebase_state.enqueue_waiter(
            self.connection,
            "ns",
            owner,
            floor=parameters.get("floor", 0),
            ceiling=parameters["slot_count"],
        )
        try:
            return lakebase_state.acquire_slot(
                self.connection, "ns", owner, ticket_id=ticket, **parameters
            )
        finally:
            lakebase_state.dequeue_waiter(self.connection, "ns", ticket)

    def test_schema_indexes_state_gc_access_paths(self):
        schema = "\n".join(lakebase_state._SCHEMA_STATEMENTS)

        self.assertIn(
            "state_records_type_idx\n        ON state_records (namespace, record_type)",
            schema,
        )
        self.assertIn("state_records_activity_age_idx", schema)
        self.assertIn("(record->>'last_used_at')::double precision", schema)
        self.assertIn("WHERE record_type = 'table-activity'", schema)

    def test_slot_progress_is_a_table_of_its_own(self):
        # Added to a deployment with no ALTER of conn_slots, which every claim writes: an
        # ALTER takes an ACCESS EXCLUSIVE lock and would queue every claim behind it.
        schema = "\n".join(lakebase_state._SCHEMA_STATEMENTS)
        self.assertIn("CREATE TABLE IF NOT EXISTS slot_progress", schema)
        self.assertNotIn("ALTER TABLE conn_slots", schema)

    def test_waiter_class_migration_is_lock_guarded(self):
        # The waiter_class migration MUST NOT be a bare ALTER TABLE ... ADD COLUMN: that
        # takes an ACCESS EXCLUSIVE lock on slot_waiters every time ensure_schema runs (even
        # when the column exists) and deadlocks against concurrent acquire_slot transactions.
        # It must be guarded by an existence check so the ALTER only fires when migrating.
        schema = "\n".join(lakebase_state._SCHEMA_STATEMENTS)
        self.assertNotIn("ALTER TABLE slot_waiters ADD COLUMN IF NOT EXISTS waiter_class", schema)
        migration = next(
            s
            for s in lakebase_state._SCHEMA_STATEMENTS
            if "waiter_class" in s and "ALTER TABLE slot_waiters" in s
        )
        self.assertIn("information_schema.columns", migration)
        self.assertIn("IF NOT EXISTS (", migration)

    def test_ensure_schema_locks_before_creating_tables(self):
        # CREATE TABLE IF NOT EXISTS races on the catalog insert when several workers
        # create a brand-new table at once, so schema creation must sit behind an
        # advisory lock. Assert the lock is taken before the first CREATE.
        executed: list[str] = []

        class _RecordingCursor:
            def __init__(self, inner):
                self._inner = inner

            def __enter__(self):
                self._inner.__enter__()
                return self

            def __exit__(self, *exc):
                return self._inner.__exit__(*exc)

            def execute(self, statement, parameters=None):
                executed.append(" ".join(statement.split()))
                return self._inner.execute(statement, parameters)

            def fetchone(self):
                return self._inner.fetchone()

        connection = _FakeConnection(_FakeDatabase())
        connection.cursor = lambda inner=connection.cursor: _RecordingCursor(inner())

        lakebase_state.ensure_schema(connection)

        lock_at = next(i for i, s in enumerate(executed) if "pg_advisory_xact_lock" in s)
        create_at = next(i for i, s in enumerate(executed) if s.startswith("CREATE TABLE"))
        self.assertLess(lock_at, create_at)

    def test_capacity_is_never_exceeded(self):
        held = [self.acquire(f"o{index}") for index in range(20)]
        issued = [slot for slot in held if slot is not None]

        self.assertEqual(len(issued), 16)
        self.assertEqual(len({slot.slot_id for slot in issued}), 16)

    def test_seeding_is_idempotent(self):
        lakebase_state.seed_slots(self.connection, "ns", 16)

        self.assertEqual(len([key for key in self.database.slots if key[0] == "ns"]), 16)

    def test_pool_progress_token_advances_on_every_claim(self):
        # The drain's slot-wait liveness leans on this: a claim must move the token so a
        # waiter can tell the pool is turning over, and a mere pause (no claim) must not.
        start = lakebase_state.pool_progress_token(self.connection, "ns")

        self.acquire("first")
        after_one = lakebase_state.pool_progress_token(self.connection, "ns")
        self.assertGreater(after_one, start)

        self.acquire("second")
        after_two = lakebase_state.pool_progress_token(self.connection, "ns")
        self.assertGreater(after_two, after_one)

        # No acquisition between reads -> frozen token (the "wedged pool" signal).
        self.assertEqual(lakebase_state.pool_progress_token(self.connection, "ns"), after_two)

    def test_pool_progress_token_is_namespace_scoped(self):
        lakebase_state.seed_slots(self.connection, "other", 4)
        self.acquire("first")

        self.assertGreater(lakebase_state.pool_progress_token(self.connection, "ns"), 0)
        self.assertEqual(lakebase_state.pool_progress_token(self.connection, "other"), 0)

    def test_pool_progress_token_counts_a_holders_work_at_its_renewal(self):
        # A snapshot drain holds its slot for its whole scan. Counting claims alone, a pool
        # whose every slot such a drain held looked wedged to the readers waiting for one,
        # which gave up (19) although every drain was staging pages.
        lakebase_state.seed_slots(self.connection, "other", 4)
        slot = self.acquire("drain")
        start = lakebase_state.pool_progress_token(self.connection, "ns")

        # A renewal with no work done: a slot merely held is no progress.
        self.assertTrue(lakebase_state.heartbeat_slot(self.connection, slot))
        self.assertEqual(lakebase_state.pool_progress_token(self.connection, "ns"), start)

        self.assertTrue(lakebase_state.heartbeat_slot(self.connection, slot, progressed=True))
        after = lakebase_state.pool_progress_token(self.connection, "ns")
        self.assertGreater(after, start)
        self.assertTrue(lakebase_state.heartbeat_slot(self.connection, slot, progressed=True))
        self.assertGreater(lakebase_state.pool_progress_token(self.connection, "ns"), after)
        self.assertEqual(lakebase_state.pool_progress_token(self.connection, "other"), 0)

    def test_a_lease_lost_counts_no_work(self):
        stale = self.acquire("zombie")
        self.database.advance(200.0)
        self.acquire("successor")
        start = lakebase_state.pool_progress_token(self.connection, "ns")

        self.assertFalse(lakebase_state.heartbeat_slot(self.connection, stale, progressed=True))
        self.assertEqual(lakebase_state.pool_progress_token(self.connection, "ns"), start)

    def test_expired_lease_is_reclaimed_by_a_new_owner(self):
        original = self.acquire("first")
        self.database.advance(200.0)

        successor = self.acquire("second")

        self.assertEqual(successor.slot_id, original.slot_id)
        self.assertEqual(successor.epoch, original.epoch + 1)

    def test_fresh_lease_is_not_reclaimed(self):
        self.acquire("first")
        self.database.advance(60.0)  # inside the 120s lease

        # Every other slot is free, so a reclaim would show up as a *reused* id.
        second = self.acquire("second")

        self.assertNotEqual(second.slot_id, 0)

    def test_zombie_heartbeat_is_rejected_after_reclaim(self):
        stale = self.acquire("zombie")
        self.database.advance(200.0)
        self.acquire("successor")

        self.assertFalse(lakebase_state.heartbeat_slot(self.connection, stale))

    def test_zombie_release_cannot_free_a_successors_slot(self):
        # The sharpest invariant: a late release from a dead owner must not free
        # the slot its successor now holds, which would over-issue capacity.
        stale = self.acquire("zombie")
        self.database.advance(200.0)
        successor = self.acquire("successor")

        self.assertFalse(lakebase_state.release_slot(self.connection, stale))
        row = self.database.slots[("ns", successor.slot_id)]
        self.assertEqual(row["owner"], "successor")

    def test_stale_handle_is_fenced_when_the_same_owner_reacquires(self):
        # ABA: the owner guard alone cannot catch this, because the owner string
        # matches. Only the epoch distinguishes the stale handle from the live
        # claim, so this is what makes the epoch load-bearing rather than
        # decorative. Reusing an owner is realistic on retry paths and after a
        # process re-registers under a recycled identity.
        first = self.acquire("same-owner")
        self.database.advance(200.0)
        second = self.acquire("same-owner")

        self.assertEqual(second.slot_id, first.slot_id)
        self.assertNotEqual(second.epoch, first.epoch)
        self.assertFalse(lakebase_state.heartbeat_slot(self.connection, first))
        self.assertFalse(lakebase_state.release_slot(self.connection, first))
        # The live claim must survive both stale calls untouched.
        self.assertEqual(self.database.slots[("ns", second.slot_id)]["owner"], "same-owner")
        self.assertEqual(self.database.slots[("ns", second.slot_id)]["epoch"], second.epoch)
        self.assertIsNotNone(self.database.slots[("ns", second.slot_id)]["renewed_at"])

    def test_holder_can_renew_and_release(self):
        slot = self.acquire("holder")

        self.assertTrue(lakebase_state.heartbeat_slot(self.connection, slot))
        self.assertTrue(lakebase_state.release_slot(self.connection, slot))
        self.assertIsNone(self.database.slots[("ns", slot.slot_id)]["owner"])

    def test_a_released_slot_keeps_the_time_of_its_release_and_is_free(self):
        # Set to NULL on release, renewed_at said nothing of a stream between microbatches,
        # and the unused-project sweep, which reads it as activity, could drop the project
        # of one running outside a pipeline. The free slot is claimed by its NULL owner.
        slot = self.acquire("holder")
        lakebase_state.release_slot(self.connection, slot)
        row = self.database.slots[("ns", slot.slot_id)]
        self.assertIsNone(row["owner"])
        self.assertIsNotNone(row["renewed_at"])
        self.assertIn("renewed_at = now()", lakebase_state._RELEASE_SLOT)
        self.assertIsNotNone(self.acquire("next"))

    def test_release_is_not_repeatable(self):
        slot = self.acquire("holder")
        lakebase_state.release_slot(self.connection, slot)

        self.assertFalse(lakebase_state.release_slot(self.connection, slot))

    def test_reservation_floor_excludes_low_slots(self):
        issued = [self.acquire(f"d{index}", floor=4) for index in range(16)]
        got = [slot for slot in issued if slot is not None]

        self.assertEqual(len(got), 12)
        self.assertTrue(all(slot.slot_id >= 4 for slot in got))

    def test_lowered_ceiling_takes_effect_without_removing_rows(self):
        issued = [self.acquire(f"f{index}", slot_count=3) for index in range(6)]
        got = [slot for slot in issued if slot is not None]

        self.assertEqual(len(got), 3)
        self.assertTrue(all(slot.slot_id < 3 for slot in got))

    def test_concurrent_acquirers_never_double_issue(self):
        held: set[int] = set()
        peak = [0]
        violations: list[str] = []
        guard = threading.Lock()

        def worker(index: int) -> None:
            for _ in range(8):
                slot = self.acquire(f"w{index}")
                if slot is None:
                    continue
                with guard:
                    if slot.slot_id in held:
                        violations.append(f"double-issue slot {slot.slot_id}")
                    held.add(slot.slot_id)
                    peak[0] = max(peak[0], len(held))
                with guard:
                    held.discard(slot.slot_id)
                lakebase_state.release_slot(self.connection, slot)

        with concurrent.futures.ThreadPoolExecutor(max_workers=40) as pool:
            list(pool.map(worker, range(40)))

        self.assertEqual(violations, [])
        self.assertLessEqual(peak[0], 16)

    def test_scope_is_recorded_with_the_claim(self):
        self.acquire("holder", scope="pipe_@_update")

        self.assertEqual(self.database.slots[("ns", 0)]["scope"], "pipe_@_update")


class LakebaseHintTests(unittest.TestCase):
    def setUp(self) -> None:
        self.database = _FakeDatabase()
        self.connection = _FakeConnection(self.database)
        lakebase_state.ensure_schema(self.connection)

    def test_hint_never_regresses(self):
        lakebase_state.publish_backlog_hint(self.connection, "ns", "tw316", 500)
        lakebase_state.publish_backlog_hint(self.connection, "ns", "tw316", 900)
        lakebase_state.publish_backlog_hint(self.connection, "ns", "tw316", 700)

        hints = lakebase_state.read_backlog_hints(self.connection, "ns")

        self.assertEqual(hints["tw316"], 900)

    def test_every_table_is_read_in_one_query(self):
        lakebase_state.publish_backlog_hint(self.connection, "ns", "tw316", 1)
        lakebase_state.publish_backlog_hint(self.connection, "ns", "tw221", 2)

        self.assertEqual(
            lakebase_state.read_backlog_hints(self.connection, "ns"),
            {"tw316": 1, "tw221": 2},
        )

    def test_stale_hints_are_filtered_by_age(self):
        lakebase_state.publish_backlog_hint(self.connection, "ns", "tw316", 1)
        self.database.advance(60.0)

        self.assertEqual(
            lakebase_state.read_backlog_hints(self.connection, "ns", max_age_seconds=45.0),
            {},
        )

    def test_namespaces_are_isolated(self):
        lakebase_state.publish_backlog_hint(self.connection, "a", "tw316", 1)
        lakebase_state.publish_backlog_hint(self.connection, "b", "tw316", 2)

        self.assertEqual(lakebase_state.read_backlog_hints(self.connection, "a"), {"tw316": 1})


class LakebaseLimitTests(unittest.TestCase):
    def setUp(self) -> None:
        self.database = _FakeDatabase()
        self.connection = _FakeConnection(self.database)
        lakebase_state.ensure_schema(self.connection)

    def test_limit_round_trips(self):
        lakebase_state.publish_connection_limit(self.connection, "ns", 16, 1)

        self.assertEqual(
            lakebase_state.read_connection_limit(self.connection, "ns"),
            {"max_connections": 16, "version": 1},
        )

    def test_absent_limit_is_none(self):
        self.assertIsNone(lakebase_state.read_connection_limit(self.connection, "ns"))

    def test_republished_limit_replaces_the_previous_value(self):
        lakebase_state.publish_connection_limit(self.connection, "ns", 16, 1)
        lakebase_state.publish_connection_limit(self.connection, "ns", 8, 1)

        self.assertEqual(
            lakebase_state.read_connection_limit(self.connection, "ns"),
            {"max_connections": 8, "version": 1},
        )


class LakebaseStateRecordTests(unittest.TestCase):
    def setUp(self) -> None:
        self.database = _FakeDatabase()
        self.connection = _FakeConnection(self.database)
        lakebase_state.ensure_schema(self.connection)

    def test_absent_record_is_none(self):
        self.assertIsNone(lakebase_state.read_state_record(self.connection, "ns", "key"))

    def test_record_round_trips(self):
        lakebase_state.publish_state_record(self.connection, "ns", "key", {"start_lsn": 7})

        self.assertEqual(
            lakebase_state.read_state_record(self.connection, "ns", "key"), {"start_lsn": 7}
        )

    def test_read_ends_its_transaction(self):
        # Regression: a bare SELECT must not leave the connection idle-in-transaction.
        # Lakebase reaps such connections after idle_in_transaction_session_timeout, which
        # killed the snapshot-drain worker between its scan and its boundary write.
        before = self.connection.rollbacks
        lakebase_state.read_state_record(self.connection, "ns", "absent")
        self.assertEqual(self.connection.rollbacks, before + 1)

        lakebase_state.publish_state_record(self.connection, "ns", "key", {"start_lsn": 7})
        before = self.connection.rollbacks
        lakebase_state.read_state_record(self.connection, "ns", "key")
        self.assertEqual(self.connection.rollbacks, before + 1)

    def test_second_writer_adopts_the_elected_record(self):
        first = lakebase_state.publish_state_record(self.connection, "ns", "key", {"v": 1})
        second = lakebase_state.publish_state_record(self.connection, "ns", "key", {"v": 2})

        self.assertEqual(first, {"v": 1})
        self.assertEqual(second, {"v": 1})

    def test_concurrent_writers_elect_exactly_one_record(self):
        winners: list[int] = []
        guard = threading.Lock()

        def worker(index: int) -> None:
            elected = lakebase_state.publish_state_record(
                self.connection, "ns", "contended", {"writer": index}
            )
            with guard:
                winners.append(elected["writer"])

        with concurrent.futures.ThreadPoolExecutor(max_workers=25) as pool:
            list(pool.map(worker, range(25)))

        self.assertEqual(len(winners), 25)
        self.assertEqual(len(set(winners)), 1)

    @staticmethod
    def _channel_record(lsn: int, *, schema_id: str = "schema") -> dict:
        return {
            "fingerprint": "fingerprint",
            "format_version": 1,
            "record_type": "channel-start",
            "schema_id": schema_id,
            "scope": "update",
            "start_lsn": str(lsn),
            "table": "demo:app.orders",
        }

    def test_minimum_lsn_record_can_only_move_backwards(self):
        publish = lakebase_state.publish_minimum_lsn_state_record

        self.assertEqual(
            publish(
                self.connection,
                "ns",
                "minimum",
                self._channel_record(120),
                record_type="channel-start",
            )["start_lsn"],
            "120",
        )
        self.assertEqual(
            publish(
                self.connection,
                "ns",
                "minimum",
                self._channel_record(90),
                record_type="channel-start",
            )["start_lsn"],
            "90",
        )
        self.assertEqual(
            publish(
                self.connection,
                "ns",
                "minimum",
                self._channel_record(150),
                record_type="channel-start",
            )["start_lsn"],
            "90",
        )

    def test_concurrent_minimum_lsn_publishers_converge_on_lowest(self):
        values = [150, 90, 120, 80, 110] * 5

        def publish(lsn: int) -> None:
            lakebase_state.publish_minimum_lsn_state_record(
                self.connection,
                "ns",
                "contended-minimum",
                self._channel_record(lsn),
                record_type="channel-start",
            )

        with concurrent.futures.ThreadPoolExecutor(max_workers=25) as pool:
            list(pool.map(publish, values))

        self.assertEqual(
            lakebase_state.read_state_record(self.connection, "ns", "contended-minimum")[
                "start_lsn"
            ],
            "80",
        )

    def test_minimum_lsn_record_carries_schema_of_lower_boundary(self):
        publish = lakebase_state.publish_minimum_lsn_state_record
        publish(
            self.connection,
            "ns",
            "schema-minimum",
            self._channel_record(120),
            record_type="channel-start",
        )

        winner = publish(
            self.connection,
            "ns",
            "schema-minimum",
            self._channel_record(90, schema_id="other"),
            record_type="channel-start",
        )

        self.assertEqual(winner, self._channel_record(90, schema_id="other"))

    @staticmethod
    def _floor_record(
        lsn: int, *, table: str = "demo:app.orders", schema_id: str = "schema"
    ) -> dict:
        return {
            "fingerprint": f"fingerprint-{schema_id}",
            "format_version": 1,
            "record_type": "delete-floor",
            "schema_id": schema_id,
            "start_lsn": str(lsn),
            "table": table,
        }

    def test_maximum_lsn_record_can_only_move_forwards(self):
        publish = lakebase_state.publish_maximum_lsn_state_record
        for lsn, expected in ((90, "90"), (120, "120"), (100, "120"), (120, "120")):
            winner = publish(
                self.connection,
                "ns",
                "maximum",
                self._floor_record(lsn),
                record_type="delete-floor",
            )
            self.assertEqual(winner["start_lsn"], expected, lsn)

    def test_a_later_update_replaces_the_floor_whatever_its_lsn(self):
        # A full refresh after the source reinitialized its log, or from an older extract,
        # snapshots at a lower boundary: kept at the earlier, higher floor, a delete flow
        # bootstrapping later started past deletes it had to apply. Within one update the
        # publishers still converge on the highest.
        publish = lakebase_state.publish_maximum_lsn_state_record
        for scope, lsn, expected in (
            ("update-1", 120, "120"),
            ("update-2", 100, "100"),
            ("update-2", 90, "100"),
            ("update-2", 110, "110"),
        ):
            winner = publish(
                self.connection,
                "ns",
                "floor",
                {**self._floor_record(lsn), "snapshot_scope": scope},
                record_type="delete-floor",
            )
            self.assertEqual(
                (winner["start_lsn"], winner["snapshot_scope"]),
                (expected, "update-2" if expected != "120" else "update-1"),
            )
        self.assertIn(
            "EXCLUDED.record ? 'snapshot_scope'", lakebase_state._PUBLISH_MAXIMUM_LSN_RECORD
        )

    def test_maximum_lsn_record_compares_numerically(self):
        # LSNs are stored as strings; "1000" must beat "999" (lexicographically it would not).
        publish = lakebase_state.publish_maximum_lsn_state_record
        publish(
            self.connection, "ns", "numeric", self._floor_record(999), record_type="delete-floor"
        )
        winner = publish(
            self.connection, "ns", "numeric", self._floor_record(1000), record_type="delete-floor"
        )
        self.assertEqual(winner["start_lsn"], "1000")

    def test_concurrent_maximum_lsn_publishers_converge_on_highest(self):
        values = [150, 90, 120, 80, 110] * 5

        def publish(lsn: int) -> None:
            lakebase_state.publish_maximum_lsn_state_record(
                self.connection,
                "ns",
                "contended-maximum",
                self._floor_record(lsn),
                record_type="delete-floor",
            )

        with concurrent.futures.ThreadPoolExecutor(max_workers=25) as pool:
            list(pool.map(publish, values))

        self.assertEqual(
            lakebase_state.read_state_record(self.connection, "ns", "contended-maximum")[
                "start_lsn"
            ],
            "150",
        )

    def test_maximum_lsn_record_refuses_a_different_table(self):
        publish = lakebase_state.publish_maximum_lsn_state_record
        publish(
            self.connection, "ns", "table-max", self._floor_record(90), record_type="delete-floor"
        )
        winner = publish(
            self.connection,
            "ns",
            "table-max",
            self._floor_record(200, table="demo:app.other"),
            record_type="delete-floor",
        )
        # Incompatible identity: the higher LSN is refused and the elected record returned.
        self.assertEqual(winner, self._floor_record(90))

    def test_maximum_lsn_record_adopts_the_schema_of_the_higher_boundary(self):
        # A resnapshot under a new schema generation must replace the floor wholesale:
        # the schema generation rides inside the record, not in the key.
        publish = lakebase_state.publish_maximum_lsn_state_record
        publish(
            self.connection, "ns", "schema-max", self._floor_record(90), record_type="delete-floor"
        )
        winner = publish(
            self.connection,
            "ns",
            "schema-max",
            self._floor_record(120, schema_id="successor"),
            record_type="delete-floor",
        )
        self.assertEqual(winner, self._floor_record(120, schema_id="successor"))

    def test_an_own_start_record_keeps_the_lowest_start_since_its_own_start(self):
        # A start lowers whichever own start the record holds, and only lowers; another own
        # start replaces it, the same one leaves it.
        record = {"format_version": 1, "record_type": "own-start", "table": "demo:app.orders"}

        def announce(own_start):
            return lakebase_state.publish_own_start_state_record(
                self.connection, "ns", "own", {**record, "own_start": own_start}
            )

        def lower(lsn):
            lakebase_state.publish_own_start_state_record(
                self.connection, "ns", "own", {**record, "start_lsn": str(lsn), "schema_id": "s"}
            )
            stored = lakebase_state.read_state_record(self.connection, "ns", "own")
            return stored.get("own_start"), stored.get("start_lsn")

        # With no record a start is written alone, of no own start; the own start replaces it.
        self.assertEqual(lower(90), (None, "90"))
        self.assertNotIn("start_lsn", announce("update-3"))
        self.assertEqual(lower(1000), ("update-3", "1000"))
        self.assertEqual(lower(90), ("update-3", "90"))
        self.assertEqual(lower(150), ("update-3", "90"))
        self.assertEqual(announce("update-3")["start_lsn"], "90")
        self.assertNotIn("start_lsn", announce("update-7"))
        self.assertEqual(lower(200), ("update-7", "200"))
        other = lakebase_state.publish_own_start_state_record(
            self.connection, "ns", "own", {**record, "table": "demo:app.other", "own_start": "x"}
        )
        self.assertEqual(other["own_start"], "update-7")

    def test_vanished_record_raises_rather_than_returning_an_unelected_value(self):
        # Returning the caller's own value here would let two readers disagree
        # about shared truth, which is worse than failing the read.
        lakebase_state.publish_state_record(self.connection, "ns", "key", {"v": 1})
        self.database.records.clear()
        original = _FakeCursor._insert_record

        def insert_then_vanish(cursor, args, text):
            cursor._result = []  # conflict: no row returned
            self.database.records.clear()  # and then removed externally

        _FakeCursor._insert_record = insert_then_vanish
        try:
            with self.assertRaises(lakebase_state.LakebaseStateError):
                lakebase_state.publish_state_record(self.connection, "ns", "key", {"v": 2})
        finally:
            _FakeCursor._insert_record = original

    def _spill_run(self, channel, run="run-1", required=("upsert", "delete")):
        return {
            "format_version": 1,
            "run": run,
            "begin_lsn": "100",
            "done": {channel: True},
            "required": list(required),
        }

    def test_a_spilled_run_is_complete_for_the_channel_that_marks_it_last(self):
        # Each channel adds itself and reads the set back in one statement, keeping the
        # fields a writer registered; only the second channel sees it complete.
        lakebase_state.publish_state_record(
            self.connection,
            "ns",
            "t/cdc-spill/s/run-1",
            {"run": "run-1", "begin_lsn": "100", "table": "demo:app.orders", "done": {}},
            record_type="cdc-spill-run",
        )
        first = lakebase_state.merge_spill_run(
            self.connection, "ns", "t/cdc-spill/s/run-1", self._spill_run("upsert")
        )
        self.assertEqual(first["done"], {"upsert": True})
        self.assertEqual(first["table"], "demo:app.orders")
        second = lakebase_state.merge_spill_run(
            self.connection, "ns", "t/cdc-spill/s/run-1", self._spill_run("delete")
        )
        self.assertEqual(second["done"], {"upsert": True, "delete": True})
        self.assertEqual(second["required"], ["upsert", "delete"])
        # A key that some other state owns is never taken over.
        lakebase_state.publish_state_record(self.connection, "ns", "other", {"v": 1})
        with self.assertRaises(lakebase_state.LakebaseStateError):
            lakebase_state.merge_spill_run(
                self.connection, "ns", "other", self._spill_run("upsert")
            )
        self.assertEqual(lakebase_state.read_state_record(self.connection, "ns", "other"), {"v": 1})

    def test_a_reset_of_no_channel_changes_no_run(self):
        # An empty channel list made each matching record NULL (jsonb_object_agg of
        # nothing), which its NOT NULL column refuses.
        connection = mock.MagicMock()
        self.assertEqual(lakebase_state.reset_spill_runs(connection, "ns", "prefix", [], 10), 0)
        connection.cursor.assert_not_called()

    def test_a_spilled_runs_commit_merges_in_and_a_rollback_deletes_it(self):
        # The poll that sees the COMMIT adds its LSN without touching the channels already
        # marked; a ROLLBACK deletes the run's record, and only a spilled run's.
        key = "t/cdc-spill/s/run-1"
        lakebase_state.merge_spill_run(self.connection, "ns", key, self._spill_run("upsert"))
        merged = lakebase_state.merge_spill_run(
            self.connection, "ns", key, {"run": "run-1", "commit_lsn": "400", "done": {}}
        )
        self.assertEqual(merged["done"], {"upsert": True})
        self.assertEqual((merged["commit_lsn"], merged["required"]), ("400", ["upsert", "delete"]))
        lakebase_state.publish_state_record(self.connection, "ns", "other", {"v": 1})
        lakebase_state.delete_spill_run(self.connection, "ns", key)
        lakebase_state.delete_spill_run(self.connection, "ns", "other")
        lakebase_state.delete_spill_run(self.connection, "ns", key)
        self.assertIsNone(lakebase_state.read_state_record(self.connection, "ns", key))
        self.assertEqual(lakebase_state.read_state_record(self.connection, "ns", "other"), {"v": 1})

    def test_spilled_runs_are_listed_per_channel_and_expire_with_the_staging_retention(self):
        # A reader lists its own pipeline's runs of a table, and expires every pipeline's:
        # one that no longer runs has no reader left to expire its own.
        for key in ("t/cdc-spill/s/run-1", "t/cdc-spill/s/run-2", "t/cdc-spill/gone/run-3"):
            run = key.rsplit("/", 1)[1]
            lakebase_state.merge_spill_run(
                self.connection, "ns", key, self._spill_run("upsert", run)
            )
        lakebase_state.merge_spill_run(
            self.connection, "ns", "u/cdc-spill/s/run-4", self._spill_run("upsert", "run-4")
        )
        lakebase_state.publish_state_record(self.connection, "ns", "t/cdc-spill/s/x", {"v": 1})
        expired = []

        def listed(channel, retention=3600.0):
            records, gone = lakebase_state.list_spill_runs(
                self.connection, "ns", "t/cdc-spill", "s", channel, retention
            )
            expired.extend(sorted(record["run"] for record in gone))
            return sorted(record["run"] for record in records)

        def stored(key):
            return lakebase_state.read_state_record(self.connection, "ns", key)

        self.assertEqual(listed("delete"), ["run-1", "run-2"])
        self.assertEqual(listed("upsert"), [])
        self.database.advance(3601.0)
        self.assertEqual(listed("delete", retention=0), ["run-1", "run-2"])
        self.assertIsNotNone(stored("t/cdc-spill/gone/run-3"))
        self.assertEqual(listed("delete"), [])
        self.assertIsNone(stored("t/cdc-spill/gone/run-3"))
        # The expired records come back, so the reader can take their pages with them.
        self.assertEqual(expired, ["run-1", "run-2", "run-3"])
        # Only the table's spilled-run records expire.
        self.assertEqual(stored("t/cdc-spill/s/x"), {"v": 1})
        self.assertIsNotNone(stored("u/cdc-spill/s/run-4"))

    def test_one_staging_sweep_is_claimed_per_interval(self):
        # Every reader of a connection asks; one wins each interval. A key some other state
        # owns is never taken over.
        def claim(key="c/staging-sweep", interval=3600.0):
            return lakebase_state.claim_staging_sweep(self.connection, "ns", key, interval)

        self.assertTrue(claim())
        self.assertFalse(claim())
        self.database.advance(3599.0)
        self.assertFalse(claim())
        self.database.advance(2.0)
        self.assertTrue(claim())
        lakebase_state.publish_state_record(self.connection, "ns", "other", {"v": 1})
        self.assertFalse(claim("other", 0.0))
        self.assertEqual(lakebase_state.read_state_record(self.connection, "ns", "other"), {"v": 1})

    def test_jsonb_text_and_dict_shapes_both_decode(self):
        # Drivers differ: psycopg2 returns jsonb as str, psycopg 3 as dict.
        self.assertEqual(lakebase_state._as_dict({"a": 1}), {"a": 1})
        self.assertEqual(lakebase_state._as_dict(json.dumps({"a": 1})), {"a": 1})
        with self.assertRaises(lakebase_state.LakebaseStateError):
            lakebase_state._as_dict("[1, 2]")

    def test_table_activity_touch_is_an_atomic_conditional_upsert(self):
        connection = mock.MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = ({"last_used_at": 1},)

        touched = lakebase_state.touch_table_activity(
            connection, "ns", "table/activity/pipeline", "table", "pipeline", 86400
        )

        self.assertTrue(touched)
        self.assertIn("ON CONFLICT", cursor.execute.call_args.args[0])
        self.assertEqual(cursor.execute.call_args.args[1]["touch_interval_seconds"], 86400)
        connection.commit.assert_called_once()

    def test_state_gc_loser_does_no_deletion(self):
        connection = mock.MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = None

        deleted = lakebase_state.collect_stale_table_state(
            connection, "ns", "state-gc/table-activity", 30, 24
        )

        self.assertEqual(deleted, 0)
        self.assertEqual(cursor.execute.call_count, 1)
        connection.commit.assert_called_once()

    def test_state_gc_winner_uses_thirty_day_cutoff_and_four_cleanup_steps(self):
        # The fourth: an update's staging-sweep claim, one a pipeline update, written and
        # never deleted (L1). Taken once it has been due for the retention.
        connection = mock.MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchone.side_effect = [({"next_run_at": 1},), (3_000_000.0,)]
        cursor.fetchall.side_effect = [[("a",)], [("b",), ("c",)], [("d",)], [("e",)]]

        deleted = lakebase_state.collect_stale_table_state(
            connection, "ns", "state-gc/table-activity", 30, 24
        )

        self.assertEqual(deleted, 5)
        self.assertEqual(cursor.execute.call_count, 6)
        cleanup_args = cursor.execute.call_args_list[2].args[1]
        self.assertEqual(cleanup_args["cutoff_epoch"], 3_000_000 - 30 * 86400)
        sweeps = " ".join(cursor.execute.call_args_list[5].args[0].split())
        self.assertIn("record_type = 'staging-sweep'", sweeps)
        self.assertIn("(record->>'next_run_at')::double precision < %(cutoff_epoch)s", sweeps)

    def test_obsolete_scope_delete_casts_nullable_retained_scope(self):
        # Regression: retained_scope defaults to None, which psycopg sends with an
        # unknown type OID. Without an explicit cast, `%(retained_scope)s IS NULL`
        # left Postgres unable to infer the parameter type and raised
        # AmbiguousParameter ("could not determine data type of parameter $5").
        connection = mock.MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = [("channels/old",)]

        deleted = lakebase_state.delete_obsolete_scoped_state_records(
            connection, "ns", "channels", "pipe_@_", "pipe_@_new", retained_scope=None
        )

        self.assertEqual(deleted, 1)
        sql, params = cursor.execute.call_args.args
        normalized = " ".join(sql.split())
        self.assertIn("%(retained_scope)s::text IS NULL", normalized)
        self.assertNotIn("%(retained_scope)s IS NULL", normalized)
        self.assertIsNone(params["retained_scope"])
        connection.commit.assert_called_once()

    def test_touch_activity_casts_jsonb_value_parameters(self):
        # Regression: params used as jsonb_build_object values sit in "any"-typed
        # positions, so without an explicit cast the server cannot determine their
        # type when the statement is prepared (IndeterminateDatatype: parameter $3).
        connection = mock.MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = ({"record": 1},)

        touched = lakebase_state.touch_table_activity(
            connection, "ns", "state-gc/table-activity", "prefix", "pipe", 30
        )

        self.assertTrue(touched)
        normalized = " ".join(cursor.execute.call_args.args[0].split())
        self.assertIn("%(pipeline_id)s::text", normalized)
        self.assertIn("%(table_prefix)s::text", normalized)
        connection.commit.assert_called_once()


def _answer_sweep_queries(cursor, recent=(False, False, False, False, False)):
    """Answer a project sweep's two queries: table activity long ago, then whether anything
    else moved within the retention (nothing, unless ``recent`` says so)."""

    def fetchone():
        sql = str(cursor.execute.call_args.args[0]) if cursor.execute.call_args else ""
        return tuple(recent) if "EXISTS" in sql else (1, 1, 1.0)

    cursor.fetchone.side_effect = fetchone


class LakebaseProjectNamingTests(unittest.TestCase):
    def test_project_id_is_stable_and_dns_compliant(self):
        first = lakebase_state.project_id_for_connection("host\x009088\x00server")
        second = lakebase_state.project_id_for_connection("host\x009088\x00server")

        self.assertEqual(first, second)
        self.assertRegex(first, r"^[a-z][a-z0-9-]{0,62}$")

    def test_different_connections_get_different_projects(self):
        self.assertNotEqual(
            lakebase_state.project_id_for_connection("host-a\x009088\x00s"),
            lakebase_state.project_id_for_connection("host-b\x009088\x00s"),
        )

    def test_provisioning_lock_wait_is_bounded(self):
        state = lakebase_state.LakebaseState(
            {"lakebase.provision.timeout.seconds": "0.25"}, "identity"
        )
        lock = mock.MagicMock()
        lock.acquire.return_value = False

        with mock.patch.object(lakebase_state.LakebaseState, "_lock", return_value=lock):
            with self.assertRaisesRegex(
                lakebase_state.LakebaseStateError,
                "timed out after 0.25s waiting for the provisioning lock",
            ):
                state.provision()

        lock.acquire.assert_called_once_with(timeout=0.25)
        lock.release.assert_not_called()

    def test_provisioning_is_redone_for_another_database_or_password(self):
        # Provisioning runs once per process, and was cached by project alone: a second
        # connection on the project with another lakebase.database, or a changed
        # lakebase.password in a warm process, found it done, and never set up its schema or
        # repaired the role, so every connect failed.
        lakebase_state.LakebaseState._provisioned.clear()
        self.addCleanup(lakebase_state.LakebaseState._provisioned.clear)
        logins, schemas = [], []

        def state(**options):
            made = lakebase_state.LakebaseState(
                {"lakebase.project.id": "shared", "lakebase.password": "pw", **options}, "id"
            )
            made._api_client = mock.Mock()
            made._ensure_password_login = lambda facts, *_: logins.append(made._password)
            made._open = mock.Mock(return_value=mock.MagicMock())
            return made

        with (
            mock.patch.object(lakebase_state, "ensure_project", return_value={"host": "h"}),
            mock.patch.object(
                lakebase_state, "ensure_schema", side_effect=lambda c: schemas.append(c)
            ),
        ):
            state().provision()
            state().provision()
            state(**{"lakebase.database": "other"}).provision()
            state(**{"lakebase.password": "rotated"}).provision()
            # A project of the same id in another workspace is another project.
            state(
                **{
                    "lakebase.workspace.host": "https://other.example",
                    "lakebase.workspace.token": "t",
                }
            ).provision()

        self.assertEqual(logins, ["pw", "pw", "rotated", "pw"])
        self.assertEqual(len(schemas), 4)
        # The cache holds the password only as a digest.
        self.assertNotIn("rotated", repr(lakebase_state.LakebaseState._provisioned))

    def test_a_provisioning_that_fails_part_way_leaves_nothing_to_connect_with(self):
        # The project's facts were kept once found: a schema setup that then failed left a
        # later connect() reaching a database without the state's tables.
        lakebase_state.LakebaseState._provisioned.clear()
        self.addCleanup(lakebase_state.LakebaseState._provisioned.clear)
        state = lakebase_state.LakebaseState(
            {"lakebase.project.id": "shared", "lakebase.password": "pw"}, "id"
        )
        state._api_client = mock.Mock()
        state._ensure_password_login = mock.Mock()
        state._open = mock.Mock(return_value=mock.MagicMock())
        failures = [RuntimeError("could not create table"), None]

        def setup(connection):
            failure = failures.pop(0)
            if failure is not None:
                raise failure

        with (
            mock.patch.object(lakebase_state, "ensure_project", return_value={"host": "h"}),
            mock.patch.object(lakebase_state, "ensure_schema", side_effect=setup),
        ):
            with self.assertRaisesRegex(RuntimeError, "could not create table"):
                state.provision()
            self.assertIsNone(state._facts)
            self.assertEqual(lakebase_state.LakebaseState._provisioned, {})
            state.connect()
        self.assertEqual(failures, [])
        self.assertEqual(state._facts, {"host": "h"})

    def test_a_connect_the_provisioning_no_longer_fits_provisions_again(self):
        # A rejected password or a host that no longer resolves means the cached provisioning
        # is stale: it is dropped, so the next connect repairs it. Any other failure keeps
        # it, since provisioning again needs workspace credentials a plain retry does not.
        lakebase_state.LakebaseState._provisioned.clear()
        self.addCleanup(lakebase_state.LakebaseState._provisioned.clear)
        state = lakebase_state.LakebaseState(
            {"lakebase.project.id": "shared", "lakebase.password": "pw"}, "id"
        )
        facts = {"host": "h"}
        lakebase_state.LakebaseState._provisioned[state._provision_key()] = facts

        state._open = mock.Mock(side_effect=RuntimeError("timeout expired"))
        with self.assertRaises(RuntimeError):
            state.connect()
        self.assertIs(lakebase_state.LakebaseState._provisioned[state._provision_key()], facts)

        state._open = mock.Mock(
            side_effect=RuntimeError('password authentication failed for user "informix_state"')
        )
        with self.assertRaises(RuntimeError):
            state.connect()
        self.assertNotIn(state._provision_key(), lakebase_state.LakebaseState._provisioned)
        self.assertIsNone(state._facts)

    def test_a_connect_with_little_time_left_provisions_within_it(self):
        # A heartbeat's reconnect after a DNS error, which forgets the provisioning, ran a
        # provisioning of up to lakebase.provision.timeout.seconds (180 s), longer than the
        # whole lease it was renewing.
        state = lakebase_state.LakebaseState({}, "identity")
        state._facts = None
        with (
            mock.patch.object(state, "provision", return_value={"host": "h"}) as provision,
            mock.patch.object(state, "_open", return_value=mock.Mock()),
        ):
            state.connect(timeout=5.0)
        provision.assert_called_once_with(5.0)
        held = threading.Lock()
        held.acquire()  # another thread provisioning
        try:
            with mock.patch.object(lakebase_state.LakebaseState, "_lock", return_value=held):
                started = time.monotonic()
                with self.assertRaisesRegex(lakebase_state.LakebaseStateError, "timed out"):
                    lakebase_state.LakebaseState({}, "identity").provision(timeout=0.1)
                self.assertLess(time.monotonic() - started, 5)
        finally:
            held.release()

    def test_provisioning_timeout_must_be_positive(self):
        with self.assertRaisesRegex(ValueError, "lakebase.provision.timeout.seconds"):
            lakebase_state.LakebaseState({"lakebase.provision.timeout.seconds": "0"}, "identity")

    def test_explicit_project_is_never_auto_deleted(self):
        state = lakebase_state.LakebaseState({"lakebase.project.id": "shared-project"}, "identity")
        state._api_client = mock.Mock(side_effect=AssertionError("must not list projects"))

        self.assertEqual(len(lakebase_state.unused_projects(state, 90, delete=True)), 0)

    def test_a_delete_the_server_failed_is_no_project_deleted(self):
        # The delete's operation finished with an error: taken for one still going on past
        # the wait, the project was reported deleted, there with its state.
        state = lakebase_state.LakebaseState({}, "current")
        api = mock.MagicMock()
        api.request.side_effect = [
            {"projects": [{"name": "projects/informix-state-old"}]},
            {"name": "operations/delete"},
        ]
        api.await_operation.side_effect = lakebase_state.LakebaseOperationFailed(
            "operation failed: quota exceeded"
        )
        state._api_client = mock.Mock(return_value=api)
        connection = mock.MagicMock()
        _answer_sweep_queries(connection.cursor.return_value.__enter__.return_value)
        state._open = mock.Mock(return_value=connection)
        state._admin_user = mock.Mock(return_value="admin")
        with (
            mock.patch.object(
                lakebase_state,
                "_endpoint_facts",
                return_value={"endpoint": "endpoint", "host": "host"},
            ),
            mock.patch.object(lakebase_state, "generate_credential", return_value="token"),
            mock.patch.object(lakebase_state.time, "time", return_value=100_000_000),
        ):
            self.assertEqual(lakebase_state.unused_projects(state, 90, delete=True), [])

    def test_a_project_listing_that_fails_fails_the_sweep(self):
        # Run by the cleanup tool, which says so, rather than skipped as on a reader's path.
        state = lakebase_state.LakebaseState({}, "current")
        api = mock.MagicMock()
        api.request.side_effect = RuntimeError("401 Unauthorized")
        state._api_client = mock.Mock(return_value=api)

        with self.assertRaisesRegex(RuntimeError, "401"):
            lakebase_state.unused_projects(state, 90, delete=True)

    def test_a_dry_run_names_an_inactive_project_and_deletes_none(self):
        # The cleanup tool lists first: the same checks, no DELETE.
        state = lakebase_state.LakebaseState({}, "current")
        api = mock.MagicMock()
        api.request.side_effect = [{"projects": [{"name": "projects/informix-state-old"}]}]
        state._api_client = mock.Mock(return_value=api)
        connection = mock.MagicMock()
        _answer_sweep_queries(connection.cursor.return_value.__enter__.return_value)
        state._open = mock.Mock(return_value=connection)
        state._admin_user = mock.Mock(return_value="admin")

        with (
            mock.patch.object(
                lakebase_state,
                "_endpoint_facts",
                return_value={"endpoint": "endpoint", "host": "host"},
            ),
            mock.patch.object(lakebase_state, "generate_credential", return_value="token"),
            mock.patch.object(lakebase_state.time, "time", return_value=100_000_000),
        ):
            found = lakebase_state.unused_projects(state, 90)

        self.assertEqual(found, ["informix-state-old"])
        self.assertEqual(api.request.call_count, 1)
        api.await_operation.assert_not_called()

    def test_owned_inactive_project_is_deleted_after_retention(self):
        state = lakebase_state.LakebaseState({}, "current")
        api = mock.MagicMock()
        api.request.side_effect = [
            {"projects": [{"name": "projects/informix-state-old"}]},
            {"name": "operations/delete"},
        ]
        state._api_client = mock.Mock(return_value=api)
        connection = mock.MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        _answer_sweep_queries(cursor)
        state._open = mock.Mock(return_value=connection)
        state._admin_user = mock.Mock(return_value="admin")

        with (
            mock.patch.object(
                lakebase_state,
                "_endpoint_facts",
                return_value={"endpoint": "endpoint", "host": "host"},
            ),
            mock.patch.object(lakebase_state, "generate_credential", return_value="token"),
            mock.patch.object(lakebase_state.time, "time", return_value=100_000_000),
        ):
            deleted = len(lakebase_state.unused_projects(state, 90, delete=True))

        self.assertEqual(deleted, 1)
        api.request.assert_any_call("DELETE", "/api/2.0/postgres/projects/informix-state-old")
        connection.close.assert_called_once()

    def test_a_project_still_being_deleted_past_the_wait_is_forgotten_by_the_process(self):
        # The delete goes on at the server after the minute it is given: the process kept
        # the endpoint it had provisioned in that project, and its later connects failed.
        state = lakebase_state.LakebaseState({}, "current")
        api = mock.MagicMock()
        api.request.side_effect = [
            {"projects": [{"name": "projects/informix-state-old"}]},
            {"name": "operations/delete"},
        ]
        api.await_operation.side_effect = lakebase_state.LakebaseStateError("timed out")
        state._api_client = mock.Mock(return_value=api)
        connection = mock.MagicMock()
        _answer_sweep_queries(connection.cursor.return_value.__enter__.return_value)
        state._open = mock.Mock(return_value=connection)
        state._admin_user = mock.Mock(return_value="admin")
        key = ("informix-state-old", "elsewhere")
        lakebase_state.LakebaseState._provisioned[key] = {"host": "gone"}
        self.addCleanup(lakebase_state.LakebaseState._provisioned.pop, key, None)

        with (
            mock.patch.object(
                lakebase_state,
                "_endpoint_facts",
                return_value={"endpoint": "endpoint", "host": "host"},
            ),
            mock.patch.object(lakebase_state, "generate_credential", return_value="token"),
            mock.patch.object(lakebase_state.time, "time", return_value=100_000_000),
        ):
            self.assertEqual(len(lakebase_state.unused_projects(state, 90, delete=True)), 1)

        self.assertNotIn(key, lakebase_state.LakebaseState._provisioned)

    def test_the_admin_password_is_taken_as_given(self):
        # It signs in an admin role set up outside, as the Informix password does: stripped,
        # one beginning or ending with a blank failed provisioning's sign-in.
        state = lakebase_state.LakebaseState({"lakebase.admin_password": " pw\t"}, "current")
        self.assertEqual(state._admin_password, " pw\t")
        self.assertEqual(lakebase_state.LakebaseState({}, "current")._admin_password, "")

    def test_a_stale_pipelines_own_records_go_with_its_scoped_ones(self):
        # Keyed by the pipeline, not scoped to an update, its delete-floor and own-start
        # records for a table outlived it while another pipeline read the table, and stayed
        # when its other records went (run on a local PostgreSQL 16: those two are deleted
        # now, the other pipeline's and other tables' kept).
        sql = lakebase_state._DELETE_STALE_PIPELINE_STATE
        for kind in ("delete-floor", "own-start"):
            self.assertIn(f"'/{kind}/' || (activity.record->>'pipeline_id')", sql)

    def test_a_stale_pipelines_snapshot_restarts_go_with_it(self):
        # A snapshot restart names its update as snapshot_scope, which outlives the update's
        # cleanup: it went only once no pipeline read the table any more.
        sql = lakebase_state._DELETE_STALE_PIPELINE_STATE
        self.assertIn(
            "target.record->>'snapshot_scope' LIKE activity.record->>'pipeline_id' || '_@_%%'", sql
        )

    def test_an_unused_project_is_swept_with_the_admin_password_where_one_is_set(self):
        # Provisioning connects with lakebase.admin_password where one is set; the sweep
        # minted an OAuth token instead and gave it as that role's password, so where
        # no token can be minted, or the role takes a password, it never deleted one.
        state = lakebase_state.LakebaseState({"lakebase.admin_password": "secret"}, "current")
        api = mock.MagicMock()
        api.request.side_effect = [
            {"projects": [{"name": "projects/informix-state-old"}]},
            {"name": "operations/delete"},
        ]
        state._api_client = mock.Mock(return_value=api)
        connection = mock.MagicMock()
        _answer_sweep_queries(connection.cursor.return_value.__enter__.return_value)
        state._open = mock.Mock(return_value=connection)
        state._admin_user = mock.Mock(return_value="admin")

        with (
            mock.patch.object(
                lakebase_state,
                "_endpoint_facts",
                return_value={"endpoint": "endpoint", "host": "host"},
            ),
            mock.patch.object(
                lakebase_state, "generate_credential", side_effect=AssertionError("minted")
            ),
            mock.patch.object(lakebase_state.time, "time", return_value=100_000_000),
        ):
            deleted = len(lakebase_state.unused_projects(state, 90, delete=True))

        self.assertEqual(deleted, 1)
        self.assertEqual({call.args[2] for call in state._open.call_args_list}, {"secret"})
        # A workspace client for the listing and one for each project: one can take many
        # minutes, and a token taken up once ran out partway through the sweep.
        self.assertEqual(state._api_client.call_count, 2)

    def test_a_candidate_project_is_read_in_the_database_its_state_is_in(self):
        # Opened in this connection's lakebase.database alone, a project another connection
        # kept on the default database was never swept; one in neither is left alone.
        for databases, deleted in (({"custom": False, "databricks_postgres": True}, 1), ({}, 0)):
            with self.subTest(databases=databases):
                state = lakebase_state.LakebaseState({"lakebase.database": "custom"}, "current")
                api = mock.MagicMock()
                api.request.side_effect = [
                    {"projects": [{"name": "projects/informix-state-old"}]},
                    {"name": "operations/delete"},
                ]
                state._api_client = mock.Mock(return_value=api)
                opened = []

                def open_database(facts, user, token, database=None, databases=databases):
                    opened.append(database)
                    if database not in databases:
                        raise RuntimeError(f'database "{database}" does not exist')
                    connection = mock.MagicMock()
                    cursor = connection.cursor.return_value.__enter__.return_value
                    _answer_sweep_queries(cursor)
                    if not databases[database]:
                        cursor.fetchone.side_effect = None
                        cursor.fetchone.return_value = (False,)
                    return connection

                state._open = open_database
                state._admin_user = mock.Mock(return_value="admin")
                with (
                    mock.patch.object(
                        lakebase_state,
                        "_endpoint_facts",
                        return_value={"endpoint": "endpoint", "host": "host"},
                    ),
                    mock.patch.object(lakebase_state, "generate_credential", return_value="token"),
                    mock.patch.object(lakebase_state.time, "time", return_value=100_000_000),
                ):
                    self.assertEqual(
                        len(lakebase_state.unused_projects(state, 90, delete=True)), deleted
                    )
                self.assertEqual(opened, ["custom", "databricks_postgres"])

    def test_a_project_without_connector_state_is_left_quietly(self):
        # A sweeping connection on a custom lakebase.database, which another server's
        # project lacks, then read its default database and found no state: the failed open
        # was raised, a warning for every such project on every sweep. And a probe whose
        # connection dropped mid-query left it open when the rollback failed too.
        state = lakebase_state.LakebaseState({"lakebase.database": "custom"}, "current")
        state._admin_user = mock.Mock(return_value="admin")
        clean = mock.MagicMock()
        clean.cursor.return_value.__enter__.return_value.fetchone.return_value = (0,)

        def open_database(facts, user, token, database=None):
            if database == "custom":
                raise RuntimeError('database "custom" does not exist')
            return clean

        state._open = open_database
        self.assertEqual(
            lakebase_state._open_state_database(state, {"host": "h"}, "token"), (None, None)
        )
        clean.close.assert_called_once()

        dropped = mock.MagicMock()
        dropped.cursor.return_value.__enter__.return_value.execute.side_effect = OSError("gone")
        dropped.rollback.side_effect = OSError("gone")
        state._open = mock.Mock(return_value=dropped)
        with self.assertRaises(OSError):
            lakebase_state._state_database(state, {"host": "h"}, "token", "databricks_postgres")
        dropped.close.assert_called_once()

    def test_a_project_another_of_whose_databases_holds_state_is_kept(self):
        # A project is named by the server alone. Its connections moved to a custom
        # lakebase.database and left the default one's records behind: judged by those,
        # the project was deleted with the state the custom database still holds. One whose
        # other databases hold none goes; one that cannot be read keeps it.
        for others, deleted in (
            ({"custom": True, "postgres": False}, 0),
            ({"postgres": False}, 1),
            ({"custom": None}, 0),
        ):
            with self.subTest(others=others):
                state = lakebase_state.LakebaseState({}, "current")
                api = mock.MagicMock()
                api.request.side_effect = [
                    {"projects": [{"name": "projects/informix-state-old"}]},
                    {"name": "operations/delete"},
                ]
                state._api_client = mock.Mock(return_value=api)
                opened = []

                def open_database(facts, user, token, database=None, others=others):
                    opened.append(database)
                    connection = mock.MagicMock()
                    cursor = connection.cursor.return_value.__enter__.return_value
                    if database == "databricks_postgres":
                        _answer_sweep_queries(cursor)
                        cursor.fetchall.return_value = [
                            ("databricks_postgres",),
                            *((name,) for name in others),
                        ]
                        return connection
                    if others[database] is None:
                        raise RuntimeError("permission denied for database")
                    cursor.fetchone.return_value = (int(others[database]),)
                    return connection

                state._open = open_database
                state._admin_user = mock.Mock(return_value="admin")
                with (
                    mock.patch.object(
                        lakebase_state,
                        "_endpoint_facts",
                        return_value={"endpoint": "endpoint", "host": "host"},
                    ),
                    mock.patch.object(lakebase_state, "generate_credential", return_value="token"),
                    mock.patch.object(lakebase_state.time, "time", return_value=100_000_000),
                ):
                    self.assertEqual(
                        len(lakebase_state.unused_projects(state, 90, delete=True)), deleted
                    )
                self.assertEqual(opened[0], "databricks_postgres")
                self.assertEqual(
                    mock.call("DELETE", "/api/2.0/postgres/projects/informix-state-old")
                    in api.request.call_args_list,
                    bool(deleted),
                )

    def test_a_project_with_recent_activity_of_another_kind_is_kept(self):
        # Table activity alone said a project was idle while a reader used it: a stream
        # outside a pipeline records none, and a pipeline resumed after a long stop waits
        # for a slot first. A renewed lease, a waiting reader, a backlog hint, a new state
        # record or a parked CDC handoff within the retention keeps it.
        for recent in (
            (True, False, False, False, False),
            (False, True, False, False, False),
            (False, False, True, False, False),
            (False, False, False, True, False),
            (False, False, False, False, True),
        ):
            with self.subTest(recent=recent):
                state = lakebase_state.LakebaseState({}, "current")
                api = mock.MagicMock()
                api.request.side_effect = [{"projects": [{"name": "projects/informix-state-old"}]}]
                state._api_client = mock.Mock(return_value=api)
                connection = mock.MagicMock()
                _answer_sweep_queries(connection.cursor.return_value.__enter__.return_value, recent)
                state._open = mock.Mock(return_value=connection)
                state._admin_user = mock.Mock(return_value="admin")
                with (
                    mock.patch.object(
                        lakebase_state,
                        "_endpoint_facts",
                        return_value={"endpoint": "endpoint", "host": "host"},
                    ),
                    mock.patch.object(lakebase_state, "generate_credential", return_value="token"),
                    mock.patch.object(lakebase_state.time, "time", return_value=100_000_000),
                ):
                    self.assertEqual(len(lakebase_state.unused_projects(state, 90, delete=True)), 0)
                self.assertNotIn(
                    mock.call("DELETE", "/api/2.0/postgres/projects/informix-state-old"),
                    api.request.call_args_list,
                )

    def test_the_project_sweep_reads_every_page_and_as_the_state_role(self):
        # The listing comes in pages, and the records belong to the state role: the
        # provisioning identity takes that role to read them, granting it to itself first
        # where it must.
        state = lakebase_state.LakebaseState({}, "current")
        api = mock.MagicMock()
        api.request.side_effect = [
            {"projects": [{"name": "projects/other"}], "next_page_token": "p/2"},
            {"projects": [{"name": "projects/informix-state-old"}]},
            {"name": "operations/delete"},
        ]
        state._api_client = mock.Mock(return_value=api)
        connection = mock.MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        _answer_sweep_queries(cursor)
        refused = [True]

        def execute(statement, *args):
            if statement == "SET ROLE informix_state_user" and refused:
                refused.clear()
                raise RuntimeError("permission denied to set role")

        cursor.execute.side_effect = execute
        state._open = mock.Mock(return_value=connection)
        state._admin_user = mock.Mock(return_value="admin")
        with (
            mock.patch.object(
                lakebase_state,
                "_endpoint_facts",
                return_value={"endpoint": "endpoint", "host": "host"},
            ),
            mock.patch.object(lakebase_state, "generate_credential", return_value="token"),
            mock.patch.object(lakebase_state.time, "time", return_value=100_000_000),
        ):
            self.assertEqual(len(lakebase_state.unused_projects(state, 90, delete=True)), 1)
        self.assertEqual(
            [call.args[:2] for call in api.request.call_args_list[:2]],
            [
                ("GET", "/api/2.0/postgres/projects"),
                ("GET", "/api/2.0/postgres/projects?page_token=p%2F2"),
            ],
        )
        statements = [
            call.args[0] for call in cursor.execute.call_args_list if "pg_class" not in call.args[0]
        ][:3]
        self.assertEqual(
            statements,
            [
                "SET ROLE informix_state_user",
                "GRANT informix_state_user TO CURRENT_USER",
                "SET ROLE informix_state_user",
            ],
        )
        connection.rollback.assert_called_once()

    def test_a_project_whose_state_role_cannot_be_taken_is_left_alone(self):
        # Another identity's project: neither taking the state role nor granting it works.
        # Its state is then not read as some other role, which would fail with a warning
        # on every sweep, and nothing is deleted.
        state = lakebase_state.LakebaseState({}, "current")
        api = mock.MagicMock()
        api.request.side_effect = [{"projects": [{"name": "projects/informix-state-other"}]}]
        state._api_client = mock.Mock(return_value=api)
        connection = mock.MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.execute.side_effect = RuntimeError("permission denied")
        state._open = mock.Mock(return_value=connection)
        state._admin_user = mock.Mock(return_value="admin")
        with (
            mock.patch.object(
                lakebase_state,
                "_endpoint_facts",
                return_value={"endpoint": "endpoint", "host": "host"},
            ),
            mock.patch.object(lakebase_state, "generate_credential", return_value="token"),
            self.assertNoLogs(informix_modules.LOGGER, level="WARNING"),
        ):
            self.assertEqual(len(lakebase_state.unused_projects(state, 90, delete=True)), 0)
        statements = [call.args[0] for call in cursor.execute.call_args_list]
        # The catalog probe for the state's table aside, which reads no record.
        self.assertFalse(
            [text for text in statements if "state_records" in text and "pg_class" not in text]
        )
        self.assertEqual(api.request.call_count, 1)
        connection.commit.assert_not_called()
        connection.close.assert_called_once()

    def test_a_deleted_project_is_skipped_and_a_failed_delete_does_not_fail_the_read(self):
        # A deleted project lingers in the list with no endpoint; waiting for one would block
        # the read that runs the GC. A delete that fails is skipped like any other candidate.
        state = lakebase_state.LakebaseState({}, "current")
        api = mock.MagicMock()
        api.request.side_effect = [
            {
                "projects": [
                    {"name": "projects/informix-state-gone", "delete_time": "2026-11-01T00:00:00Z"},
                    {"name": "projects/informix-state-old"},
                ]
            },
            RuntimeError("delete refused"),
        ]
        state._api_client = mock.Mock(return_value=api)
        connection = mock.MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        _answer_sweep_queries(cursor)
        state._open = mock.Mock(return_value=connection)
        state._admin_user = mock.Mock(return_value="admin")

        with (
            mock.patch.object(
                lakebase_state,
                "_endpoint_facts",
                return_value={"endpoint": "endpoint", "host": "host"},
            ) as facts,
            mock.patch.object(lakebase_state, "generate_credential", return_value="token"),
            mock.patch.object(lakebase_state.time, "time", return_value=100_000_000),
            self.assertLogs(informix_modules.LOGGER, level="WARNING"),
        ):
            deleted = len(lakebase_state.unused_projects(state, 90, delete=True))

        self.assertEqual(deleted, 0)
        self.assertEqual([call.args[1] for call in facts.call_args_list], ["informix-state-old"])
        connection.close.assert_called_once()


class LakebaseLoginRoleTests(unittest.TestCase):
    """Provisioning of the static password role.

    ``ensure_login_role`` resets rather than drops-and-recreates because a drop is
    impossible once the role owns the state tables: plain ``DROP ROLE`` fails with
    ``DependentObjectsStillExist`` and the forced route needs superuser. These
    tests pin the resulting contract.
    """

    def setUp(self) -> None:
        self.database = _FakeDatabase()
        self.connection = _FakeConnection(self.database)

    def test_absent_role_is_created_with_login_and_password(self):
        action = lakebase_state.ensure_login_role(
            self.connection, "databricks_postgres", lakebase_state.STATE_ROLE, "pw-1"
        )

        self.assertEqual(action, "created")
        self.assertEqual(self.database.roles[lakebase_state.STATE_ROLE]["password"], "pw-1")
        self.assertTrue(self.database.roles[lakebase_state.STATE_ROLE]["can_login"])

    def test_existing_role_has_its_password_reset_and_is_never_dropped(self):
        self.database.roles[lakebase_state.STATE_ROLE] = {"password": "stale", "can_login": True}

        action = lakebase_state.ensure_login_role(
            self.connection, "databricks_postgres", lakebase_state.STATE_ROLE, "pw-2"
        )

        self.assertEqual(action, "reset")
        self.assertEqual(self.database.roles[lakebase_state.STATE_ROLE]["password"], "pw-2")
        # Still present: dropping it would discard the CDC state it owns.
        self.assertIn(lakebase_state.STATE_ROLE, self.database.roles)

    def test_existing_role_without_login_regains_it(self):
        # A role that cannot log in fails validation with an error that looks
        # exactly like a wrong password, so repair must restore LOGIN too.
        self.database.roles[lakebase_state.STATE_ROLE] = {"password": "pw", "can_login": False}

        lakebase_state.ensure_login_role(
            self.connection, "databricks_postgres", lakebase_state.STATE_ROLE, "pw"
        )
        self.assertTrue(self.database.roles[lakebase_state.STATE_ROLE]["can_login"])

    def test_concurrent_role_creation_converges_with_alter(self):
        class DuplicateRoleError(Exception):
            sqlstate = "23505"
            diag = type("Diag", (), {"constraint_name": "pg_authid_rolname_index"})()

        connection = mock.MagicMock()
        initial = mock.MagicMock()
        grants = mock.MagicMock()
        connection.cursor.side_effect = [
            initial,
            grants,
        ]
        initial.__enter__.return_value.fetchone.return_value = None
        initial.__enter__.return_value.execute.side_effect = [
            None,
            None,
            DuplicateRoleError(),
        ]

        with (
            mock.patch.object(
                lakebase_state, "_quoted_identifier", side_effect=['"informix_state_user"', '"db"']
            ),
            mock.patch.object(lakebase_state, "_quoted_literal", return_value="'pw'"),
        ):
            action = lakebase_state.ensure_login_role(connection, "db", "informix_state_user", "pw")

        self.assertEqual(action, "reset")
        self.assertIn(
            "pg_advisory_xact_lock",
            initial.__enter__.return_value.execute.call_args_list[0].args[0],
        )
        connection.rollback.assert_called_once_with()
        # The lock again, which the rollback let go, then the two grants.
        self.assertEqual(grants.__enter__.return_value.execute.call_count, 3)
        connection.commit.assert_called_once_with()

    def test_a_role_another_database_created_first_converges_and_grants_under_the_lock(self):
        # Under the advisory lock of another database (it is per database), the role can be
        # created first and the CREATE refused as "role already exists" (42710), not only as
        # the unique-index race (23505): it failed provisioning. And the rollback that ends
        # the race let the lock go, so the grants ran outside it.
        for sqlstate, diag in (("42710", None), ("23505", "pg_authid_rolname_index")):
            with self.subTest(sqlstate=sqlstate):

                class AlreadyThere(Exception):
                    pass

                AlreadyThere.sqlstate = sqlstate
                AlreadyThere.diag = type("Diag", (), {"constraint_name": diag})()
                connection = mock.MagicMock()
                initial, grants = mock.MagicMock(), mock.MagicMock()
                connection.cursor.side_effect = [initial, grants]
                initial.__enter__.return_value.fetchone.return_value = None
                initial.__enter__.return_value.execute.side_effect = [None, None, AlreadyThere()]
                with (
                    mock.patch.object(
                        lakebase_state,
                        "_quoted_identifier",
                        side_effect=['"informix_state_user"', '"db"'],
                    ),
                    mock.patch.object(lakebase_state, "_quoted_literal", return_value="'pw'"),
                ):
                    action = lakebase_state.ensure_login_role(
                        connection, "db", "informix_state_user", "pw"
                    )
                self.assertEqual(action, "reset")
                statements = [
                    c.args[0] for c in grants.__enter__.return_value.execute.call_args_list
                ]
                self.assertIn("pg_advisory_xact_lock", statements[0])
                self.assertEqual(sum("GRANT" in statement for statement in statements), 2)

    def test_an_alter_beside_another_databases_converges_and_grants_under_the_lock(self):
        # Two databases' provisioners each hold their own database's advisory lock, so both
        # reset the role at once: the loser's ALTER failed with "tuple concurrently updated"
        # (XX000) and failed provisioning. The winner set the same password.
        class Concurrent(Exception):
            sqlstate = "XX000"

        connection = mock.MagicMock()
        initial, grants = mock.MagicMock(), mock.MagicMock()
        connection.cursor.side_effect = [initial, grants]
        initial.__enter__.return_value.fetchone.return_value = (1,)
        initial.__enter__.return_value.execute.side_effect = [
            None,
            None,
            Concurrent("tuple concurrently updated"),
        ]
        with (
            mock.patch.object(
                lakebase_state, "_quoted_identifier", side_effect=['"informix_state_user"', '"db"']
            ),
            mock.patch.object(lakebase_state, "_quoted_literal", return_value="'pw'"),
        ):
            action = lakebase_state.ensure_login_role(connection, "db", "informix_state_user", "pw")
        self.assertEqual(action, "reset")
        connection.rollback.assert_called_once_with()
        statements = [c.args[0] for c in grants.__enter__.return_value.execute.call_args_list]
        self.assertIn("pg_advisory_xact_lock", statements[0])
        self.assertEqual(sum("GRANT" in statement for statement in statements), 2)
        # Any other failure of the ALTER still fails.
        connection = mock.MagicMock()
        initial = mock.MagicMock()
        connection.cursor.side_effect = [initial]
        initial.__enter__.return_value.fetchone.return_value = (1,)
        initial.__enter__.return_value.execute.side_effect = [None, None, Concurrent("other")]
        with (
            mock.patch.object(
                lakebase_state, "_quoted_identifier", side_effect=['"informix_state_user"', '"db"']
            ),
            mock.patch.object(lakebase_state, "_quoted_literal", return_value="'pw'"),
            self.assertRaises(Concurrent),
        ):
            lakebase_state.ensure_login_role(connection, "db", "informix_state_user", "pw")

    def test_advisory_lock_serializes_role_provisioning_across_connections(self):
        def provision(_: int) -> str:
            return lakebase_state.ensure_login_role(
                _FakeConnection(self.database),
                "databricks_postgres",
                lakebase_state.STATE_ROLE,
                "shared-password",
            )

        with concurrent.futures.ThreadPoolExecutor(max_workers=20) as pool:
            actions = list(pool.map(provision, range(40)))

        self.assertEqual(actions.count("created"), 1)
        self.assertEqual(actions.count("reset"), 39)
        self.assertEqual(
            self.database.roles[lakebase_state.STATE_ROLE]["password"],
            "shared-password",
        )

    def test_password_is_quoted_by_the_server_not_bound(self):
        lakebase_state.ensure_login_role(
            self.connection, "databricks_postgres", lakebase_state.STATE_ROLE, "it's-%s-$1"
        )

        self.assertEqual(self.database.roles[lakebase_state.STATE_ROLE]["password"], "it's-%s-$1")

    def test_role_name_is_quoted_by_the_server_not_interpolated(self):
        lakebase_state.ensure_login_role(self.connection, "databricks_postgres", 'weird"name', "pw")

        self.assertIn('weird"name', self.database.roles)

    def test_provisioning_commits_so_the_password_survives_the_connection(self):
        lakebase_state.ensure_login_role(
            self.connection, "databricks_postgres", lakebase_state.STATE_ROLE, "pw"
        )

        self.assertEqual(self.connection.commits, 1)


class LakebasePasswordValidationTests(unittest.TestCase):
    """The validate-then-repair path in ``LakebaseState``."""

    def setUp(self) -> None:
        self.database = _FakeDatabase()
        self.facts = {"endpoint": "projects/p/branches/b/endpoints/e", "host": "h"}
        self.admin_password = "admin-pw"

    def _state(self, **options):
        merged = {"lakebase.admin_user": "admin@example.com", **options}
        state = lakebase_state.LakebaseState(merged, "identity")
        state._facts = self.facts
        # Stand in for the network: record who connected with which credential and
        # honour the fake role table when deciding whether a login succeeds.
        self.attempts: list[tuple[str, str]] = []

        def open_connection(_facts, user, password, **_kwargs):
            self.attempts.append((user, password))
            if user == "admin@example.com":
                # The admin may authenticate with an OAuth credential or with its
                # own configured password, and nothing else.
                if password not in ("oauth-token", self.admin_password):
                    raise RuntimeError(f"password authentication failed for user '{user}'")
                return _FakeConnection(self.database)
            role = self.database.roles.get(user)
            if not role or not role["can_login"] or role["password"] != password:
                raise RuntimeError(f"password authentication failed for user '{user}'")
            return _FakeConnection(self.database)

        state._open = open_connection  # type: ignore[method-assign]
        state._credential = lambda *_: "oauth-token"  # type: ignore[method-assign]
        return state

    def test_valid_password_is_accepted_without_touching_oauth(self):
        self.database.roles[lakebase_state.STATE_ROLE] = {"password": "pw", "can_login": True}
        state = self._state(**{"lakebase.password": "pw"})

        state._ensure_password_login(self.facts)

        # Exactly one attempt, as the configured role. No admin connection, so no
        # control-plane credential was needed for an already-working login.
        self.assertEqual(self.attempts, [(lakebase_state.STATE_ROLE, "pw")])

    def test_a_login_that_cannot_create_in_public_is_granted_it(self):
        # The role is the project's, CREATE on public the database's: a second
        # lakebase.database logged in as the role and then failed on every CREATE TABLE
        # of the state schema, its grants never made.
        self.database.roles[lakebase_state.STATE_ROLE] = {"password": "pw", "can_login": True}
        self.database.public_create = False
        state = self._state(**{"lakebase.password": "pw"})

        state._ensure_password_login(self.facts)

        self.assertTrue(self.database.public_create)
        self.assertIn(("admin@example.com", "oauth-token"), self.attempts)

    def test_provisioning_publishes_its_facts_only_once_they_are_set_up(self):
        # Published before the role and schema were set up, another thread's connect()
        # took them as provisioned, and one that failed on the role being made cleared
        # them: the provisioning thread then provisioned again under the lock it held.
        state = self._state(**{"lakebase.password": "pw"})
        state._facts = None
        seen = []

        def ensure_login(facts, *_):
            seen.append(state._facts)
            self.database.roles[lakebase_state.STATE_ROLE] = {"password": "pw", "can_login": True}

        state._ensure_password_login = ensure_login
        state._api_client = mock.Mock
        key = state._provision_key()
        self.addCleanup(lakebase_state.LakebaseState._provisioned.pop, key, None)
        with mock.patch.object(lakebase_state, "ensure_project", return_value=self.facts):
            self.assertEqual(state.provision(), self.facts)
        self.assertEqual(seen, [None])
        self.assertIs(state._facts, self.facts)

    def test_a_timed_provisioning_and_connect_keep_to_one_deadline(self):
        # provision(timeout) bounded the project's calls only: the role's repair and the
        # schema's connects took their own limits after it. connect(timeout) then gave the
        # connect the whole timeout again. And 0 became the default, a negative wait held
        # the provisioning lock for good, and NaN failed int().
        state = self._state(**{"lakebase.password": "pw"})
        state._facts = None
        state._api_client = mock.Mock
        self.database.roles[lakebase_state.STATE_ROLE] = {"password": "pw", "can_login": True}
        clock = [1000.0]
        opened = []

        def project(*_args, **_kwargs):
            clock[0] += 7.0  # the project's calls take most of the time
            return self.facts

        def open_connection(_facts, user, password, **kwargs):
            opened.append(kwargs.get("timeout"))
            return _FakeConnection(self.database)

        state._open = open_connection
        key = state._provision_key()
        self.addCleanup(lakebase_state.LakebaseState._provisioned.pop, key, None)
        with (
            mock.patch.object(lakebase_state.time, "monotonic", side_effect=lambda: clock[0]),
            mock.patch.object(lakebase_state, "ensure_project", side_effect=project),
        ):
            state.connect(timeout=10.0)
        # The login check, the schema's connect and the connect itself: 3 s left for each.
        self.assertEqual(len(opened), 3)
        self.assertTrue(all(timeout is not None and timeout <= 3.0 for timeout in opened))
        for bad in (0, -1.0, float("nan"), float("inf")):
            with self.subTest(timeout=bad):
                lakebase_state.LakebaseState._provisioned.pop(key, None)
                state._facts = None
                with self.assertRaisesRegex(lakebase_state.LakebaseStateError, "positive"):
                    state.connect(timeout=bad)

    def test_a_provisioning_found_stale_drops_its_admin_credential_too(self):
        # A project made again under the same id: its old endpoint's credential, minted
        # within 45 minutes, was sent to the new one for the rest of them.
        state = self._state(**{"lakebase.password": "pw"})
        state._token, state._token_minted_at = "old-endpoint-token", time.monotonic()

        def refuse(_facts, _user, _password, **_):
            raise RuntimeError("password authentication failed for user 'informix_state_user'")

        state._open = refuse
        with self.assertRaises(RuntimeError):
            state.connect()
        self.assertIsNone(state._facts)
        self.assertIsNone(state._token)

    def test_a_stale_provisioning_keeps_what_a_peer_thread_provisioned_since(self):
        # The heartbeat's thread and the reader's share the state handle: one whose connect
        # failed on the old project's facts cleared the new facts and token another thread
        # had just provisioned, which then provisioned or minted again.
        state = self._state(**{"lakebase.password": "pw"})
        fresh = {**self.facts, "host": "new-host"}

        def refuse(_facts, _user, _password, **_):
            state._facts, state._token = fresh, "new-endpoint-token"
            raise RuntimeError("password authentication failed for user 'informix_state_user'")

        state._open = refuse
        with self.assertRaises(RuntimeError):
            state.connect()
        self.assertIs(state._facts, fresh)
        self.assertEqual(state._token, "new-endpoint-token")

    def test_state_gc_keeps_records_made_since_its_cutoff(self):
        # A table of a pipeline back after a pause longer than the retention publishes its
        # records before it marks its activity; another table's collection, first, deleted
        # them with the table's old state.
        for sql in (
            lakebase_state._DELETE_STALE_PIPELINE_STATE,
            lakebase_state._DELETE_UNUSED_TABLE_STATE,
        ):
            self.assertIn("target.created_at < to_timestamp(%(cutoff_epoch)s)", sql)

    def test_state_gc_keeps_an_activity_while_records_it_covers_are_newer_than_its_cutoff(self):
        # Activity is touched at most once a touch interval, so a pipeline's records of its last
        # day can be newer than its last touch. A collection whose cutoff fell between the two
        # kept those records and deleted the activity, and with it every later collection's way
        # to them. Checked on PostgreSQL 16 (activity_gc_check.py): the activity stays until a
        # later collection takes the records, then goes with them.
        sql = " ".join(lakebase_state._DELETE_STALE_ACTIVITY.split())
        self.assertIn("AND NOT EXISTS ( SELECT 1 FROM state_records AS target", sql)
        self.assertIn("target.created_at >= to_timestamp(%(cutoff_epoch)s)", sql)

    def test_absent_role_is_provisioned_then_revalidated(self):
        state = self._state(**{"lakebase.password": "pw"})

        state._ensure_password_login(self.facts)

        self.assertEqual(self.database.roles[lakebase_state.STATE_ROLE]["password"], "pw")
        # Probe, admin repair, then a re-validation probe that must now succeed.
        self.assertEqual(
            self.attempts,
            [
                (lakebase_state.STATE_ROLE, "pw"),
                ("admin@example.com", "oauth-token"),
                (lakebase_state.STATE_ROLE, "pw"),
            ],
        )

    def test_wrong_password_is_repaired_to_match_the_configured_value(self):
        self.database.roles[lakebase_state.STATE_ROLE] = {"password": "stale", "can_login": True}
        state = self._state(**{"lakebase.password": "fresh"})

        state._ensure_password_login(self.facts)

        self.assertEqual(self.database.roles[lakebase_state.STATE_ROLE]["password"], "fresh")

    def test_repair_that_does_not_take_effect_raises_rather_than_proceeding(self):
        state = self._state(**{"lakebase.password": "pw"})
        # Simulate a repair that reports success but leaves login broken, which is
        # what a project without native login enabled would look like.
        self.database.roles[lakebase_state.STATE_ROLE] = {"password": "pw", "can_login": False}
        original = _FakeCursor._role_password
        _FakeCursor._role_password = lambda *args, **kwargs: None
        try:
            with self.assertRaises(lakebase_state.LakebaseStateError) as caught:
                state._ensure_password_login(self.facts)
        finally:
            _FakeCursor._role_password = original

        self.assertIn("native Postgres login", str(caught.exception))

    def test_missing_password_is_refused_rather_than_provisioning_without_one(self):
        # There is no OAuth fallback for state access any more, so a missing
        # password must fail loudly instead of creating a passwordless role.
        state = self._state()

        with self.assertRaises(lakebase_state.LakebaseStateError) as caught:
            state._ensure_password_login(self.facts)

        self.assertIn("lakebase.password", str(caught.exception))
        self.assertEqual(self.attempts, [])
        self.assertEqual(self.database.roles, {})

    def test_state_role_name_is_fixed_and_not_taken_from_options(self):
        # An option that used to name the role must no longer have any effect.
        state = self._state(**{"lakebase.password": "pw", "lakebase.user_id": "attacker"})

        state._ensure_password_login(self.facts)

        self.assertIn(lakebase_state.STATE_ROLE, self.database.roles)
        self.assertNotIn("attacker", self.database.roles)
        self.assertEqual(lakebase_state.STATE_ROLE, "informix_state_user")

    def test_connect_always_uses_the_state_role_never_the_admin(self):
        self.database.roles[lakebase_state.STATE_ROLE] = {"password": "pw", "can_login": True}
        state = self._state(**{"lakebase.password": "pw"})

        state.connect()

        self.assertEqual(self.attempts, [(lakebase_state.STATE_ROLE, "pw")])

    def test_admin_password_is_used_for_provisioning_when_configured(self):
        state = self._state(
            **{
                "lakebase.password": "data-pw",
                "lakebase.admin_password": self.admin_password,
            }
        )

        state._ensure_password_login(self.facts)

        # The admin connects with its own password, never the data role's, and
        # never a minted token.
        self.assertEqual(
            self.attempts,
            [
                (lakebase_state.STATE_ROLE, "data-pw"),
                ("admin@example.com", self.admin_password),
                (lakebase_state.STATE_ROLE, "data-pw"),
            ],
        )

    def test_admin_password_is_not_reused_as_the_data_password(self):
        state = self._state(
            **{
                "lakebase.password": "data-pw",
                "lakebase.admin_password": self.admin_password,
            }
        )

        state._ensure_password_login(self.facts)

        # The provisioned role must carry the data password, not the admin one:
        # conflating the two would hand provisioning rights to every reader.
        self.assertEqual(self.database.roles[lakebase_state.STATE_ROLE]["password"], "data-pw")

    def test_data_connections_never_use_the_admin_credential(self):
        self.database.roles[lakebase_state.STATE_ROLE] = {"password": "data-pw", "can_login": True}
        state = self._state(
            **{
                "lakebase.password": "data-pw",
                "lakebase.admin_password": self.admin_password,
            }
        )

        state.connect()

        self.assertEqual(self.attempts, [(lakebase_state.STATE_ROLE, "data-pw")])

    def test_oauth_is_still_used_when_only_the_data_password_is_configured(self):
        state = self._state(**{"lakebase.password": "data-pw"})

        state._ensure_password_login(self.facts)

        self.assertIn(("admin@example.com", "oauth-token"), self.attempts)

    def test_admin_prefers_its_configured_password_over_minting_a_token(self):
        state = self._state(**{"lakebase.admin_password": self.admin_password})

        state._connect_as_admin(self.facts)

        self.assertEqual(self.attempts, [("admin@example.com", self.admin_password)])

    def test_admin_mints_a_token_when_no_admin_password_is_configured(self):
        state = self._state()

        state._connect_as_admin(self.facts)

        self.assertEqual(self.attempts, [("admin@example.com", "oauth-token")])


class LakebaseConnectionParameterTests(unittest.TestCase):
    """What ``_open`` passes to the driver.

    Every pipeline flow failed with ``could not open certificate file
    "/root/.postgresql/postgresql.crt": Permission denied``. libpq probes for a
    default client certificate and treats EACCES on it as fatal, and the reader
    processes run with an untraversable ``HOME=/root``.
    """

    def setUp(self) -> None:
        self.state = lakebase_state.LakebaseState({"lakebase.password": "pw"}, "identity")
        self.captured: dict = {}
        module = type(sys)("psycopg2")
        module.connect = lambda **kwargs: self.captured.update(kwargs) or object()
        patch = mock.patch.dict(sys.modules, {"psycopg2": module})
        patch.start()
        self.addCleanup(patch.stop)

    def _open(self):
        self.state._open({"host": "ep.example"}, "someone", "secret")
        return self.captured

    def test_client_certificate_lookup_is_pointed_at_a_missing_path(self):
        parameters = self._open()

        # Must be absent, not empty: an empty sslcert falls back to the default
        # location and fails again, and /dev/null is read and rejected.
        for key in ("sslcert", "sslkey"):
            self.assertTrue(parameters[key].startswith("/nonexistent/"), parameters[key])
            self.assertFalse(os.path.exists(parameters[key]))

    def test_tls_is_still_required(self):
        # The certificate override must not weaken transport security.
        self.assertEqual(self._open()["sslmode"], "require")

    def test_credentials_and_target_are_passed_through(self):
        parameters = self._open()

        self.assertEqual(parameters["host"], "ep.example")
        self.assertEqual(parameters["user"], "someone")
        self.assertEqual(parameters["password"], "secret")
        self.assertEqual(parameters["dbname"], "databricks_postgres")

    def test_an_open_connection_detects_a_dead_peer_within_the_slot_lease(self):
        # Without these an open connection on a path dropping packets blocked a slot
        # heartbeat for the OS retransmission time, past the 120 s lease.
        parameters = self._open()

        self.assertEqual(parameters["keepalives"], 1)
        self.assertLessEqual(
            parameters["keepalives_idle"]
            + parameters["keepalives_interval"] * parameters["keepalives_count"],
            60,
        )
        self.assertLessEqual(parameters["tcp_user_timeout"], 60000)

    def test_connect_timeout_allows_a_suspended_endpoint_to_wake(self):
        # Resuming from IDLE measured ~3.2s; the bound must be well clear of that.
        self.assertGreaterEqual(self._open()["connect_timeout"], 60)


class _FakeApi:
    """Records control-plane requests and serves canned project/endpoint reads."""

    def __init__(self, existing: bool = False) -> None:
        self.requests: list[tuple[str, str, dict | None]] = []
        self._existing = existing

    def request(self, method, path, body=None, tolerate_missing=False):
        self.requests.append((method, path, body))
        if path.endswith("/endpoints/primary"):
            return {
                "status": {
                    "hosts": {"host": "ep.example"},
                    "current_state": "ACTIVE",
                    "autoscaling_limit_min_cu": 0.5,
                    "autoscaling_limit_max_cu": 2,
                    "suspend_timeout_duration": "60s",
                }
            }
        if method == "GET":
            return {"project_id": "p"} if self._existing else None
        return {"done": True}

    def await_operation(self, response):
        return response

    def created_body(self):
        for method, path, body in self.requests:
            if method == "POST" and "/projects?project_id=" in path:
                return body
        return None


class LakebaseProjectCreationTests(unittest.TestCase):
    """The project-creation request body.

    Every setting here is verified to be honoured *only* at creation: the API
    accepts these fields nested elsewhere with HTTP 200 and silently ignores them,
    so the exact shape is the contract.
    """

    def test_creation_requests_autoscaling_suspend_and_native_login_together(self):
        api = _FakeApi(existing=False)

        lakebase_state.ensure_project(api, "proj", min_cu=0.5, max_cu=2, suspend_seconds=60)

        body = api.created_body()
        self.assertIsNotNone(body, "no project creation request was issued")
        spec = body["spec"]
        self.assertEqual(
            spec["default_endpoint_settings"],
            {
                "autoscaling_limit_min_cu": 0.5,
                "autoscaling_limit_max_cu": 2,
                "suspend_timeout_duration": "60s",
            },
        )
        # Without this, SCRAM password logins are refused outright.
        self.assertIs(spec["enable_pg_native_login"], True)

    def test_settings_are_sent_under_spec_not_at_the_top_level(self):
        # Sending them anywhere else is accepted and ignored, leaving the endpoint
        # at the 1/1 CU, 86400s defaults, so this pins the nesting.
        api = _FakeApi(existing=False)

        lakebase_state.ensure_project(api, "proj")

        body = api.created_body()
        self.assertNotIn("default_endpoint_settings", body)
        self.assertNotIn("enable_pg_native_login", body)
        self.assertNotIn("status", body)

    def test_existing_project_is_not_reconfigured(self):
        api = _FakeApi(existing=True)

        lakebase_state.ensure_project(api, "proj")

        self.assertIsNone(api.created_body())

    def test_deleted_project_is_purged_before_recreation(self):
        api = mock.MagicMock()
        api.request.side_effect = [
            {"name": "projects/proj", "delete_time": "2026-08-10T06:51:32Z"},
            {"name": "operations/purge"},
            None,
            {"done": True},
        ]

        with mock.patch.object(
            lakebase_state,
            "_endpoint_facts",
            return_value={"endpoint": "endpoint", "host": "host"},
        ):
            lakebase_state.ensure_project(api, "proj")

        self.assertEqual(
            api.request.call_args_list,
            [
                mock.call(
                    "GET",
                    "/api/2.0/postgres/projects/proj",
                    tolerate_missing=True,
                ),
                mock.call(
                    "DELETE",
                    "/api/2.0/postgres/projects/proj?purge=true",
                    tolerate_missing=True,
                    attempts=1,
                ),
                mock.call(
                    "GET",
                    "/api/2.0/postgres/projects/proj",
                    tolerate_missing=True,
                ),
                mock.call(
                    "POST",
                    "/api/2.0/postgres/projects?project_id=proj",
                    mock.ANY,
                ),
            ],
        )
        api.await_operation.assert_has_calls(
            [mock.call({"name": "operations/purge"}), mock.call({"done": True})]
        )

    def test_a_tombstones_purge_is_sent_once(self):
        # A purge sent again (after a timeout, the first may have done its work; or at each
        # poll while the tombstone stayed) went out by when another process could have
        # purged the tombstone and made the project again: DELETE ?purge=true then took
        # that live project, and every state record in it, with it.
        sent = []
        tombstone = {"name": "projects/proj", "delete_time": "2026-08-10T06:51:32Z"}
        gets = iter([tombstone, tombstone, {"name": "projects/proj"}])

        class Response(io.BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *_):
                return False

        def urlopen(request, timeout):
            sent.append(request.get_method())
            if request.get_method() == "DELETE":
                raise TimeoutError("timed out")
            return Response(json.dumps(next(gets)).encode())

        api = lakebase_state._WorkspaceApi("https://workspace.example", "t")
        with (
            mock.patch.object(lakebase_state.urllib.request, "urlopen", side_effect=urlopen),
            mock.patch.object(lakebase_state.time, "sleep"),
            mock.patch.object(
                lakebase_state,
                "_endpoint_facts",
                return_value={"endpoint": "endpoint", "host": "host"},
            ),
        ):
            lakebase_state.ensure_project(api, "proj")
        # The one DELETE right after the GET that showed the tombstone; then only polls.
        self.assertEqual(sent, ["GET", "DELETE", "GET", "GET"])

    def test_an_operation_polled_with_an_answer_that_names_none_is_polled_again(self):
        # Each poll took the operation's name from the answer before it: one answered empty,
        # or without the name, failed the next poll with KeyError 'name'.
        api = lakebase_state._WorkspaceApi("https://workspace.example", "t")
        polls = iter([{}, {"done": False}, {"done": True, "response": {"uid": "p"}}])
        paths = []

        def request(method, path, body=None, **kwargs):
            paths.append((method, path))
            return next(polls)

        with (
            mock.patch.object(api, "request", side_effect=request),
            mock.patch.object(lakebase_state.time, "sleep"),
        ):
            result = api.await_operation({"name": "projects/p/operations/o1", "done": False})
        self.assertEqual(result, {"uid": "p"})
        self.assertEqual(
            {path for _, path in paths}, {"/api/2.0/postgres/projects/p/operations/o1"}
        )

    def test_a_project_made_again_while_a_tombstone_is_polled_is_not_purged(self):
        # Another process's purge done and its project made between this one's polls: a
        # purge sent at each poll landed on that live project.
        sent, project = [], {"state": "tombstone"}
        tombstone = {"name": "projects/proj", "delete_time": "2026-08-10T06:51:32Z"}

        def request(method, path, **_kwargs):
            sent.append(method)
            if method == "DELETE":
                raise AssertionError(f"purge sent while polling: {project['state']}")
            if project["state"] == "tombstone":
                project["state"] = "live"  # made again before the next request
                return tombstone
            return {"name": "projects/proj"}

        api = mock.Mock(request=mock.Mock(side_effect=request))
        with mock.patch.object(lakebase_state.time, "sleep"):
            self.assertEqual(
                lakebase_state._purged_project(api, "proj", None), {"name": "projects/proj"}
            )
        self.assertEqual(sent, ["GET", "GET"])

    def test_a_failed_creation_is_not_taken_for_a_concurrent_one(self):
        # The creation's operation failed while the project it left is visible: its error,
        # not the endpoint wait's timeout, is what the caller gets.
        api = mock.MagicMock()
        api.request.side_effect = [None, {"name": "operations/create"}, {"name": "projects/p"}]
        api.await_operation.side_effect = lakebase_state.LakebaseStateError(
            "operation failed: quota exceeded"
        )

        with (
            mock.patch.object(lakebase_state, "_endpoint_facts") as facts,
            self.assertRaisesRegex(lakebase_state.LakebaseStateError, "quota exceeded"),
        ):
            lakebase_state.ensure_project(api, "proj")
        facts.assert_not_called()

    def test_a_creation_conflict_goes_on_with_the_project_another_worker_created(self):
        api = mock.MagicMock()
        api.request.side_effect = [
            None,
            lakebase_state.LakebaseStateError("ALREADY_EXISTS"),
            {"name": "projects/proj"},
        ]

        with mock.patch.object(
            lakebase_state, "_endpoint_facts", return_value={"host": "host"}
        ) as facts:
            self.assertEqual(lakebase_state.ensure_project(api, "proj"), {"host": "host"})
        facts.assert_called_once()
        api.await_operation.assert_not_called()
        # A deleted project's tombstone is no such project.
        api.request.side_effect = [
            None,
            lakebase_state.LakebaseStateError("ALREADY_EXISTS"),
            {"name": "projects/proj", "delete_time": "2026-08-10T06:51:32Z"},
        ]
        with self.assertRaisesRegex(lakebase_state.LakebaseStateError, "ALREADY_EXISTS"):
            lakebase_state.ensure_project(api, "proj")

    def test_deleted_project_must_disappear_after_purge(self):
        api = mock.MagicMock()
        tombstone = {"name": "projects/proj", "delete_time": "2026-08-10T06:51:32Z"}
        api.request.side_effect = [tombstone, {"done": True}, tombstone]

        with (
            mock.patch.object(lakebase_state, "_OPERATION_TIMEOUT_SECONDS", 0),
            self.assertRaisesRegex(lakebase_state.LakebaseStateError, "is still visible"),
        ):
            lakebase_state.ensure_project(api, "proj")

    def test_a_purge_the_workspace_refuses_fails_at_once(self):
        # A 403 on the purge was waited out as a conflict, and failed 15 minutes later as
        # a project still visible, the refusal hidden.
        api = mock.MagicMock()
        tombstone = {"name": "projects/proj", "delete_time": "2026-08-10T06:51:32Z"}
        api.request.side_effect = [tombstone, lakebase_state.WorkspaceHttpError("denied", 403)]
        with self.assertRaisesRegex(lakebase_state.WorkspaceHttpError, "denied"):
            lakebase_state.ensure_project(api, "proj")
        self.assertEqual(api.request.call_count, 2)

    def test_a_tombstone_another_process_purges_is_waited_out_not_a_failure(self):
        # Every flow's process provisions on its own: the purge another process had done
        # (404) or had under way (a conflict) failed this one, and so did the project that
        # process made from it, taken for the tombstone still there.
        tombstone = {"name": "projects/proj", "delete_time": "2026-08-10T06:51:32Z"}
        for purge, after, created in (
            (lakebase_state.LakebaseStateError("conflict"), [tombstone, {"name": "p"}], False),
            (None, [None], True),
        ):
            with self.subTest(purge=purge):
                api = mock.MagicMock()
                api.request.side_effect = [tombstone, purge, *after, {"name": "operations/c"}]
                with (
                    mock.patch.object(lakebase_state, "_PURGE_POLL_SECONDS", 0),
                    mock.patch.object(
                        lakebase_state, "_endpoint_facts", return_value={"host": "host"}
                    ),
                ):
                    self.assertEqual(lakebase_state.ensure_project(api, "proj"), {"host": "host"})
                posted = [call for call in api.request.call_args_list if call.args[0] == "POST"]
                self.assertEqual(bool(posted), created)
                api.await_operation.assert_has_calls(
                    [mock.call({"name": "operations/c"})] if created else []
                )


class LakebaseAdminIdentityTests(unittest.TestCase):
    """Resolving the provisioning role without any configuration.

    The process that needs this name cannot construct a ``WorkspaceClient``, so
    resolution goes through the driver-captured credential instead. Without this,
    a first run on a fresh project fails before it can create the login role,
    which would make ``lakebase.admin_user`` mandatory in practice.
    """

    def setUp(self) -> None:
        lakebase_state._CAPTURED_WORKSPACE.clear()
        self.addCleanup(lakebase_state._CAPTURED_WORKSPACE.clear)
        lakebase_state._CAPTURED_WORKSPACE.update(
            {"host": "https://ws.example", "token": "driver-token"}
        )
        self.responses: list[dict | None] = [{"userName": "user@example.com"}]
        self.paths: list[str] = []
        original = lakebase_state._WorkspaceApi.request

        def fake_request(_self, method, path, body=None, tolerate_missing=False, **_kwargs):
            self.paths.append(path)
            return self.responses.pop(0) if self.responses else None

        lakebase_state._WorkspaceApi.request = fake_request
        self.addCleanup(setattr, lakebase_state._WorkspaceApi, "request", original)

    def _state(self, **options):
        return lakebase_state.LakebaseState(dict(options), "identity")

    def test_identity_is_resolved_from_the_captured_credential(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertEqual(self._state()._admin_user(), "user@example.com")
        self.assertEqual(self.paths, ["/api/2.0/preview/scim/v2/Me"])

    def test_service_principal_without_a_user_name_falls_back_to_its_id(self):
        self.responses = [{"id": "sp-client-id"}]
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertEqual(self._state()._admin_user(), "sp-client-id")

    def test_explicit_option_wins_and_makes_no_request(self):
        # The workspace would answer with a different name, so returning "chosen"
        # is only possible if the option short-circuits the lookup entirely.
        self.responses = [{"userName": "someone-else@example.com"}]

        self.assertEqual(self._state(**{"lakebase.admin_user": "chosen"})._admin_user(), "chosen")
        self.assertEqual(self.paths, [])

    def test_client_id_environment_wins_over_a_workspace_lookup(self):
        with mock.patch.dict(os.environ, {"DATABRICKS_CLIENT_ID": "env-sp"}, clear=True):
            self.assertEqual(self._state()._admin_user(), "env-sp")
        self.assertEqual(self.paths, [])

    def test_an_explicit_token_names_its_own_identity_over_the_client_id_environment(self):
        # The admin's OAuth credential is minted through lakebase.workspace.token, so it is
        # that token's identity's: logged in as DATABRICKS_CLIENT_ID's role instead, another
        # principal's, provisioning failed authentication.
        self.responses = [{"userName": "token-owner@example.com"}]
        with mock.patch.dict(os.environ, {"DATABRICKS_CLIENT_ID": "env-sp"}, clear=True):
            state = self._state(**{"lakebase.workspace.token": "explicit-token"})
            self.assertEqual(state._admin_user(), "token-owner@example.com")
        self.assertEqual(self.paths, ["/api/2.0/preview/scim/v2/Me"])

    def test_an_explicit_token_whose_identity_cannot_be_asked_names_no_other_one(self):
        # The workspace not answering for lakebase.workspace.token's identity, the role fell
        # back to DATABRICKS_CLIENT_ID's, another principal's, and the admin's login failed
        # as a bad credential rather than as the identity that could not be asked.
        self.responses = [None]
        with mock.patch.dict(os.environ, {"DATABRICKS_CLIENT_ID": "env-sp"}, clear=True):
            state = self._state(**{"lakebase.workspace.token": "explicit-token"})
            with self.assertRaisesRegex(
                lakebase_state.LakebaseStateError, "lakebase.workspace.token.*admin_user"
            ):
                state._admin_user()

    def test_the_identity_lookup_keeps_to_the_provisioning_deadline(self):
        # Asked with no deadline, it could take its retries' whole time after a project
        # that had used up the provisioning's.
        deadlines = []

        def request(_self, method, path, body=None, tolerate_missing=False, deadline=None):
            deadlines.append(deadline)
            return {"userName": "user@example.com"}

        with (
            mock.patch.dict(os.environ, {}, clear=True),
            mock.patch.object(lakebase_state._WorkspaceApi, "request", request),
        ):
            self.assertEqual(self._state()._admin_user(123.0), "user@example.com")
        self.assertEqual(deadlines, [123.0])

    def test_unresolvable_identity_names_the_option_that_fixes_it(self):
        self.responses = [None]
        with mock.patch.dict(os.environ, {}, clear=True):
            with mock.patch.dict(sys.modules, {"databricks.sdk": None}):
                with self.assertRaises(lakebase_state.LakebaseStateError) as caught:
                    self._state()._admin_user()

        self.assertIn("lakebase.admin_user", str(caught.exception))

    def test_first_run_reaches_repair_without_admin_user_configured(self):
        # The regression: resolving the admin role used to raise here, so a fresh
        # project could never have its login role created.
        state = self._state(**{"lakebase.password": "pw"})
        facts = {"host": "h", "endpoint": "e"}
        state._facts = facts
        attempted: list[str] = []

        class Connection:
            def cursor(self):
                raise AssertionError("reached the admin connection")

            def close(self):
                return None

        def opener(_facts, user, _password, **_kwargs):
            attempted.append(user)
            if user == lakebase_state.STATE_ROLE:
                raise RuntimeError("password authentication failed")
            return Connection()

        state._open = opener  # type: ignore[method-assign]
        state._credential = lambda *_: "token"  # type: ignore[method-assign]
        with mock.patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(AssertionError):
                state._ensure_password_login(facts)

        self.assertEqual(attempted, [lakebase_state.STATE_ROLE, "user@example.com"])


class LakebaseCredentialCaptureTests(unittest.TestCase):
    def setUp(self) -> None:
        lakebase_state._CAPTURED_WORKSPACE.clear()
        self.addCleanup(lakebase_state._CAPTURED_WORKSPACE.clear)

    def test_capture_is_skipped_outside_a_databricks_runtime(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertEqual(lakebase_state.capture_workspace_credentials(), {})

    def test_only_a_bearer_token_is_captured(self):
        # The value of any Authorization header was kept, a Basic one included, and later
        # sent as a bearer token.
        for header, captured in (
            ("Basic dXNlcjpwYXNz", {}),
            ("Bearer driver-token", {"host": "https://ws.example", "token": "driver-token"}),
        ):
            with self.subTest(header=header.split()[0]):
                lakebase_state._CAPTURED_WORKSPACE.clear()
                client = mock.Mock()
                client.config.host = "https://ws.example"
                client.config.authenticate.return_value = {"Authorization": header}
                sdk = types.ModuleType("databricks.sdk")
                sdk.WorkspaceClient = mock.Mock(return_value=client)
                with (
                    mock.patch.dict(os.environ, {"DATABRICKS_RUNTIME_VERSION": "16.4"}),
                    mock.patch.dict(sys.modules, {"databricks.sdk": sdk}),
                ):
                    self.assertEqual(lakebase_state.capture_workspace_credentials(), captured)

    def test_captured_credentials_are_preferred_over_ambient_resolution(self):
        lakebase_state._CAPTURED_WORKSPACE.update(
            {"host": "https://captured.example", "token": "captured-token"}
        )

        host, token = lakebase_state._workspace_credentials({})

        self.assertEqual(host, "https://captured.example")
        self.assertEqual(token, "captured-token")

    def test_a_workspace_host_is_refused_with_anything_but_a_host_name(self):
        # An empty query or fragment, a tab or newline, port 0: each was taken, and went
        # into every URL built on the host. Refused, the message showed credentials in it.
        for host in (
            "https://h.example.com?",
            "https://h.example.com#",
            "https://h.example.com:0",
            "https://h.exa\nmple.com",
        ):
            with self.subTest(host=host):
                with self.assertRaises(lakebase_state.LakebaseStateError):
                    lakebase_state._https_host(host)
        with self.assertRaises(lakebase_state.LakebaseStateError) as refused:
            lakebase_state._https_host("https://user:secret@h.example.com/path")
        self.assertNotIn("secret", str(refused.exception))
        self.assertEqual(
            lakebase_state._https_host("https://h.example.com/"), "https://h.example.com"
        )
        # A host name that starts with "http" is a host name.
        self.assertEqual(
            lakebase_state._normalized_host("httpbin.example.com"), "https://httpbin.example.com"
        )

    def test_a_provisioning_identity_with_no_user_name_is_refused(self):
        # A service principal can have no user name: taken as given, the role was None.
        sdk = types.ModuleType("databricks.sdk")
        sdk.WorkspaceClient = lambda: types.SimpleNamespace(
            current_user=types.SimpleNamespace(me=lambda: types.SimpleNamespace(user_name=None))
        )
        with (
            mock.patch.dict(sys.modules, {"databricks.sdk": sdk}),
            mock.patch.dict(os.environ, {}, clear=True),
            mock.patch.object(
                lakebase_state, "_current_user_from_captured_credential", return_value=None
            ),
            self.assertRaisesRegex(lakebase_state.LakebaseStateError, "lakebase.admin_user"),
        ):
            lakebase_state._default_user({})

    def test_a_host_with_an_upper_case_scheme_keeps_it(self):
        # The scheme check was case-sensitive, so "HTTPS://h" became "https://HTTPS://h".
        host, _ = lakebase_state._workspace_credentials(
            {"lakebase.workspace.host": "HTTPS://upper.example", "lakebase.workspace.token": "t"}
        )

        self.assertEqual(host, "HTTPS://upper.example")
        self.assertEqual(lakebase_state._https_host(host), host)

    def test_explicit_options_still_win_over_a_captured_credential(self):
        lakebase_state._CAPTURED_WORKSPACE.update({"host": "https://c", "token": "ct"})

        host, token = lakebase_state._workspace_credentials(
            {
                "lakebase.workspace.host": "explicit.example",
                "lakebase.workspace.token": "explicit-token",
            }
        )

        self.assertEqual(host, "https://explicit.example")
        self.assertEqual(token, "explicit-token")

    def test_a_host_option_alone_names_the_pipelines_own_workspace(self):
        # The captured credential is the pipeline identity's: a connection naming another
        # host without a token of its own was sent it.
        lakebase_state._CAPTURED_WORKSPACE.update(
            {"host": "https://ws.example", "token": "captured-token"}
        )
        with self.assertRaisesRegex(lakebase_state.LakebaseStateError, "lakebase.workspace.token"):
            lakebase_state._workspace_credentials(
                {"lakebase.workspace.host": "https://other.example"}
            )
        for same in ("ws.example", "https://WS.example/", "https://ws.example:443"):
            with self.subTest(host=same):
                self.assertEqual(
                    lakebase_state._workspace_credentials({"lakebase.workspace.host": same}),
                    ("https://ws.example", "captured-token"),
                )


class LakebaseWaiterQueueTests(unittest.TestCase):
    """The fair slot queue with one requester class: per slot, waiters are served by age."""

    def setUp(self) -> None:
        self.database = _FakeDatabase()
        self.connection = _FakeConnection(self.database)
        lakebase_state.ensure_schema(self.connection)

    def _seed(self, namespace: str, count: int) -> None:
        lakebase_state.seed_slots(self.connection, namespace, count)

    def _occupy(self, namespace: str, count: int, *, floor: int = 0, slot_count: int) -> None:
        for index in range(count):
            owner = f"filler{index}"
            ticket = self._enqueue(namespace, owner, floor=floor, ceiling=slot_count)
            slot = self._fair_acquire(namespace, owner, ticket, slot_count=slot_count, floor=floor)
            lakebase_state.dequeue_waiter(self.connection, namespace, ticket)
            self.assertIsNotNone(slot)

    def _enqueue(self, namespace: str, owner: str, *, floor: int, ceiling: int) -> int:
        return lakebase_state.enqueue_waiter(
            self.connection, namespace, owner, floor=floor, ceiling=ceiling
        )

    def _fair_acquire(self, namespace: str, owner: str, ticket_id: int, *, slot_count, floor=0):
        return lakebase_state.acquire_slot(
            self.connection,
            namespace,
            owner,
            slot_count=slot_count,
            floor=floor,
            ticket_id=ticket_id,
        )

    def test_enqueue_returns_monotonic_tickets(self):
        first = self._enqueue("ns", "a", floor=0, ceiling=4)
        second = self._enqueue("ns", "b", floor=0, ceiling=4)

        self.assertLess(first, second)

    def test_older_waiter_wins_the_free_slot_in_its_band(self):
        # One free slot, two same-band waiters: the younger must not jump ahead of
        # the older while the older is still queued and live.
        self._seed("ns", 1)
        older = self._enqueue("ns", "older", floor=0, ceiling=1)
        younger = self._enqueue("ns", "younger", floor=0, ceiling=1)

        self.assertIsNone(self._fair_acquire("ns", "younger", younger, slot_count=1))
        self.assertIsNotNone(self._fair_acquire("ns", "older", older, slot_count=1))

    def test_younger_waiter_takes_a_low_slot_the_older_cannot_use(self):
        # Cross-band: an older waiter reserved to slot >= 2 must not block a younger one
        # from the only free low slot (0) it could use.
        self._seed("ns", 3)
        self._occupy("ns", 2, floor=1, slot_count=3)  # take slots 1 and 2, leave 0 free
        older_high = self._enqueue("ns", "delete", floor=2, ceiling=3)
        younger_low = self._enqueue("ns", "consumer", floor=0, ceiling=3)

        self.assertIsNone(self._fair_acquire("ns", "delete", older_high, slot_count=3, floor=2))
        slot = self._fair_acquire("ns", "consumer", younger_low, slot_count=3)
        self.assertIsNotNone(slot)
        self.assertEqual(slot.slot_id, 0)

    def test_stale_waiter_ticket_stops_blocking(self):
        # An older waiter that stopped heartbeating past the TTL is ignored, so a live
        # younger waiter that kept heartbeating is not starved by a crashed predecessor.
        self._seed("ns", 1)
        self._enqueue("ns", "dead", floor=0, ceiling=1)
        younger = self._enqueue("ns", "live", floor=0, ceiling=1)
        self.database.advance(lakebase_state._DEFAULT_WAITER_TTL_SECONDS + 1.0)
        self.assertTrue(
            lakebase_state.heartbeat_waiter(
                self.connection,
                "ns",
                younger,
                waiter_ttl=lakebase_state._DEFAULT_WAITER_TTL_SECONDS,
            )
        )

        self.assertIsNotNone(self._fair_acquire("ns", "live", younger, slot_count=1))

    def test_heartbeat_reports_a_reaped_ticket(self):
        # A ticket reaped after a stall past the TTL is gone: its heartbeat says so, and
        # it can no longer win even a free slot -- the case the connector re-enqueues for.
        self._seed("ns", 1)
        ttl = lakebase_state._DEFAULT_WAITER_TTL_SECONDS
        stalled = self._enqueue("ns", "a", floor=0, ceiling=1)
        self.database.advance(ttl + 1.0)
        live = self._enqueue("ns", "b", floor=0, ceiling=1)
        self.assertTrue(
            lakebase_state.heartbeat_waiter(self.connection, "ns", live, waiter_ttl=ttl)
        )  # reaps ``stalled``

        self.assertFalse(
            lakebase_state.heartbeat_waiter(self.connection, "ns", stalled, waiter_ttl=ttl)
        )
        lakebase_state.dequeue_waiter(self.connection, "ns", live)
        self.assertIsNone(self._fair_acquire("ns", "a", stalled, slot_count=1))

    def test_heartbeat_reaps_stale_tickets(self):
        self._seed("ns", 1)
        stale = self._enqueue("ns", "dead", floor=0, ceiling=1)
        live = self._enqueue("ns", "live", floor=0, ceiling=1)
        self.database.advance(lakebase_state._DEFAULT_WAITER_TTL_SECONDS + 1.0)

        lakebase_state.heartbeat_waiter(
            self.connection, "ns", live, waiter_ttl=lakebase_state._DEFAULT_WAITER_TTL_SECONDS
        )

        self.assertNotIn(("ns", stale), self.database.waiters)
        self.assertIn(("ns", live), self.database.waiters)

    def test_a_waiters_heartbeat_is_committed_before_it_reaps_others(self):
        # Two waiters past the TTL heartbeat at once: each renewal locks its own row, and in
        # one transaction each reap then waits on the other's stale-looking row, a deadlock
        # (40P01) that rolled one renewal back and let the other reap that live ticket
        # (shown on PostgreSQL 16). Committed first, a heartbeat holds no row while it reaps,
        # and the reap skips a row another waiter is renewing.
        self._seed("ns", 1)
        ticket = self._enqueue("ns", "live", floor=0, ceiling=1)
        log: list[str] = []
        execute, commit = _FakeCursor.execute, self.connection.commit

        def logged_execute(cursor, statement, parameters=None):
            log.append(" ".join(statement.split()))
            return execute(cursor, statement, parameters)

        def logged_commit():
            log.append("COMMIT")
            commit()

        with (
            mock.patch.object(_FakeCursor, "execute", logged_execute),
            mock.patch.object(self.connection, "commit", logged_commit),
        ):
            lakebase_state.heartbeat_waiter(self.connection, "ns", ticket, waiter_ttl=15.0)

        renew = next(i for i, text in enumerate(log) if text.startswith("UPDATE slot_waiters"))
        reap = next(i for i, text in enumerate(log) if text.startswith("DELETE FROM slot_waiters"))
        self.assertIn("COMMIT", log[renew + 1 : reap])
        self.assertIn("FOR UPDATE SKIP LOCKED", log[reap])

    def test_dequeue_unblocks_a_younger_waiter(self):
        # Once the older waiter gives up (dequeues), the younger may claim the slot.
        self._seed("ns", 1)
        older = self._enqueue("ns", "older", floor=0, ceiling=1)
        younger = self._enqueue("ns", "younger", floor=0, ceiling=1)
        self.assertIsNone(self._fair_acquire("ns", "younger", younger, slot_count=1))

        lakebase_state.dequeue_waiter(self.connection, "ns", older)

        self.assertIsNotNone(self._fair_acquire("ns", "younger", younger, slot_count=1))

    def test_capacity_is_never_exceeded_with_tickets(self):
        # Fairness must not weaken the capacity guarantee: N ticketed acquirers on an
        # N-slot pool get N distinct slots and no more.
        self._seed("ns", 4)
        held = []
        for index in range(6):
            ticket = self._enqueue("ns", f"o{index}", floor=0, ceiling=4)
            slot = self._fair_acquire("ns", f"o{index}", ticket, slot_count=4)
            held.append(slot)
            if slot is not None:
                # A winner dequeues its ticket, exactly as the connector does, so it
                # does not linger and block the next acquirer.
                lakebase_state.dequeue_waiter(self.connection, "ns", ticket)
        issued = [slot for slot in held if slot is not None]

        self.assertEqual(len(issued), 4)
        self.assertEqual(len({slot.slot_id for slot in issued}), 4)


class LakebaseRoundRobinQueueTests(unittest.TestCase):
    """Service rotates across requester classes so a high-volume class cannot crowd out a
    low-volume one by ticket count."""

    CONSUMER = 0
    SNAPSHOT_DAEMON = 1
    CDC_DAEMON = 2
    NUM_CLASSES = 4

    def setUp(self) -> None:
        self.database = _FakeDatabase()
        self.connection = _FakeConnection(self.database)
        lakebase_state.ensure_schema(self.connection)

    def _seed(self, count: int) -> None:
        lakebase_state.seed_slots(self.connection, "ns", count)

    def _enqueue(self, owner: str, waiter_class: int, *, floor: int = 0, ceiling: int = 4) -> int:
        return lakebase_state.enqueue_waiter(
            self.connection, "ns", owner, floor=floor, ceiling=ceiling, waiter_class=waiter_class
        )

    def _rr_acquire(self, owner: str, ticket_id: int, waiter_class: int, *, slot_count, floor=0):
        return lakebase_state.acquire_slot(
            self.connection,
            "ns",
            owner,
            slot_count=slot_count,
            floor=floor,
            ticket_id=ticket_id,
            waiter_class=waiter_class,
            num_classes=self.NUM_CLASSES,
        )

    def test_daemon_is_not_crowded_out_by_consumer_ticket_volume(self):
        # The headline guarantee. One slot, five consumer tickets, one CDC-daemon
        # ticket: the daemon must be served after a single consumer, not after all
        # five, because the rotation cursor moves past the consumer class once served.
        self._seed(1)
        consumers = [self._enqueue(f"c{i}", self.CONSUMER, ceiling=1) for i in range(5)]
        daemon = self._enqueue("daemon", self.CDC_DAEMON, ceiling=1)

        # While a consumer is at the head of the rotation, the daemon cannot jump it.
        self.assertIsNone(self._rr_acquire("daemon", daemon, self.CDC_DAEMON, slot_count=1))
        # The first consumer wins and frees the slot (dequeue + release, as the connector does).
        first = self._rr_acquire("c0", consumers[0], self.CONSUMER, slot_count=1)
        self.assertIsNotNone(first)
        lakebase_state.dequeue_waiter(self.connection, "ns", consumers[0])
        lakebase_state.release_slot(self.connection, first)

        # Now the daemon wins even though four consumer tickets are still queued ahead
        # of it by arrival: the rotation has moved to the next class.
        self.assertIsNotNone(self._rr_acquire("daemon", daemon, self.CDC_DAEMON, slot_count=1))

    def test_service_rotates_across_classes(self):
        # One ticket each in three classes, one slot recycled between grants: the grant
        # order follows the rotation 0 -> 1 -> 2, not arrival or class number ties.
        self._seed(1)
        tickets = {
            self.CONSUMER: self._enqueue("consumer", self.CONSUMER, ceiling=1),
            self.SNAPSHOT_DAEMON: self._enqueue("snap", self.SNAPSHOT_DAEMON, ceiling=1),
            self.CDC_DAEMON: self._enqueue("cdc", self.CDC_DAEMON, ceiling=1),
        }
        served = []
        for _ in range(3):
            for waiter_class, ticket in tickets.items():
                if ticket in served:
                    continue
                slot = self._rr_acquire(f"o{waiter_class}", ticket, waiter_class, slot_count=1)
                if slot is not None:
                    served.append(ticket)
                    lakebase_state.dequeue_waiter(self.connection, "ns", ticket)
                    lakebase_state.release_slot(self.connection, slot)
                    break

        self.assertEqual(
            served,
            [tickets[self.CONSUMER], tickets[self.SNAPSHOT_DAEMON], tickets[self.CDC_DAEMON]],
        )

    def test_cursor_advances_past_the_served_class(self):
        # After a CDC-daemon win the cursor sits on class 2, so a subsequent contest
        # between a consumer and another daemon ticket goes to the consumer -- the
        # rotation has moved past the daemon class.
        self._seed(1)
        daemon = self._enqueue("daemon", self.CDC_DAEMON, ceiling=1)
        slot = self._rr_acquire("daemon", daemon, self.CDC_DAEMON, slot_count=1)
        self.assertIsNotNone(slot)
        lakebase_state.dequeue_waiter(self.connection, "ns", daemon)
        lakebase_state.release_slot(self.connection, slot)
        self.assertEqual(self.database.rr_cursor[("ns", slot.slot_id)], self.CDC_DAEMON)

        consumer = self._enqueue("consumer", self.CONSUMER, ceiling=1)
        daemon2 = self._enqueue("daemon2", self.CDC_DAEMON, ceiling=1)
        self.assertIsNone(self._rr_acquire("daemon2", daemon2, self.CDC_DAEMON, slot_count=1))
        self.assertIsNotNone(self._rr_acquire("consumer", consumer, self.CONSUMER, slot_count=1))

    def test_oldest_ticket_wins_within_a_class(self):
        # Two consumer tickets, no other class: within a class the rotation degenerates
        # to FIFO, so the older ticket wins.
        self._seed(1)
        older = self._enqueue("older", self.CONSUMER, ceiling=1)
        younger = self._enqueue("younger", self.CONSUMER, ceiling=1)

        self.assertIsNone(self._rr_acquire("younger", younger, self.CONSUMER, slot_count=1))
        self.assertIsNotNone(self._rr_acquire("older", older, self.CONSUMER, slot_count=1))

    def test_stale_lower_class_ticket_does_not_block(self):
        # A consumer ticket that stopped heartbeating is ignored, so the daemon is not
        # held behind a dead predecessor even though class 0 would otherwise rotate first.
        self._seed(1)
        self._enqueue("dead", self.CONSUMER, ceiling=1)
        # Age the consumer past the TTL, then enqueue the daemon so only the daemon is live.
        self.database.advance(lakebase_state._DEFAULT_WAITER_TTL_SECONDS + 1.0)
        daemon = self._enqueue("daemon", self.CDC_DAEMON, ceiling=1)

        self.assertIsNotNone(self._rr_acquire("daemon", daemon, self.CDC_DAEMON, slot_count=1))

    def test_a_consumer_claim_on_a_slot_only_consumers_use_keeps_the_daemons_rotation(self):
        # Slot 0 is the consumers' alone; slot 1 every class's. The snapshot daemon is served
        # slot 1, so the CDC daemon is next there. A consumer then claimed slot 0, uncontested,
        # and moved the one cursor back to class 0, so the second snapshot ticket, younger
        # than the CDC daemon's, was ahead again: a CDC daemon lost each turn while drains
        # queued. The rotation is now kept per slot.
        self._seed(2)
        first = self._enqueue("k0", self.CONSUMER, ceiling=2)
        low = self._rr_acquire("k0", first, self.CONSUMER, slot_count=2)
        lakebase_state.dequeue_waiter(self.connection, "ns", first)
        holder = self._enqueue("holder", self.CONSUMER, ceiling=2)
        high = self._rr_acquire("holder", holder, self.CONSUMER, slot_count=2)
        lakebase_state.dequeue_waiter(self.connection, "ns", holder)
        self.assertEqual((low.slot_id, high.slot_id), (0, 1))
        snap = self._enqueue("snap", self.SNAPSHOT_DAEMON, floor=1, ceiling=2)
        cdc = self._enqueue("cdc", self.CDC_DAEMON, floor=1, ceiling=2)
        snap2 = self._enqueue("snap2", self.SNAPSHOT_DAEMON, floor=1, ceiling=2)

        lakebase_state.release_slot(self.connection, high)
        served = self._rr_acquire("snap", snap, self.SNAPSHOT_DAEMON, slot_count=2, floor=1)
        self.assertIsNotNone(served)
        lakebase_state.dequeue_waiter(self.connection, "ns", snap)
        lakebase_state.release_slot(self.connection, low)
        consumer = self._enqueue("k1", self.CONSUMER, ceiling=2)
        self.assertEqual(self._rr_acquire("k1", consumer, self.CONSUMER, slot_count=2).slot_id, 0)
        lakebase_state.dequeue_waiter(self.connection, "ns", consumer)
        lakebase_state.release_slot(self.connection, served)

        self.assertIsNone(
            self._rr_acquire("snap2", snap2, self.SNAPSHOT_DAEMON, slot_count=2, floor=1)
        )
        self.assertIsNotNone(self._rr_acquire("cdc", cdc, self.CDC_DAEMON, slot_count=2, floor=1))

    def test_capacity_is_never_exceeded_under_round_robin(self):
        # Fairness must not weaken the capacity guarantee: N round-robin acquirers on an
        # N-slot pool get N distinct slots and no more.
        self._seed(4)
        held = []
        for index in range(6):
            waiter_class = index % self.NUM_CLASSES
            ticket = self._enqueue(f"o{index}", waiter_class, ceiling=4)
            slot = self._rr_acquire(f"o{index}", ticket, waiter_class, slot_count=4)
            held.append(slot)
            if slot is not None:
                lakebase_state.dequeue_waiter(self.connection, "ns", ticket)
        issued = [slot for slot in held if slot is not None]

        self.assertEqual(len(issued), 4)
        self.assertEqual(len({slot.slot_id for slot in issued}), 4)


class _StagingTokenApi:
    """Records token/secret control-plane calls for staging-auth tests."""

    def __init__(self):
        self.calls: list[tuple[str, str, dict | None]] = []
        self.token_infos: list[dict] = []
        self.deleted: list[str] = []
        self.secrets: list[tuple[str, str, str]] = []
        self.scopes: list[str] = []
        self._next_id = 0
        self.create_error: int | None = None
        # An HTTP status for bearer creates alone; the minting token's still succeeds.
        self.bearer_create_error: int | None = None
        # Credentials that have expired or been revoked: a mint through one gets a 401.
        self.dead_credentials: set[str] = set()
        self.list_error = False
        # Set by the test's _WorkspaceApi factory to the bearer token this client
        # was built with, so create-token calls can be attributed to a credential.
        self.auth_token: str | None = None
        self.create_tokens: list[str | None] = []
        # The credential each minting token was minted with, and their count.
        self.minter_tokens: list[str | None] = []
        self._next_minter = 0
        # The lifetime the workspace grants, as token_info creation/expiry times; None
        # leaves them out, as a response may.
        self.granted_seconds: int | None = None

    def request(self, method, path, body=None, tolerate_missing=False):
        self.calls.append((method, path, body))
        if path == "/api/2.0/token/create":
            if self.create_error is not None:
                raise lakebase_state.WorkspaceHttpError("nope", self.create_error)
            if self.auth_token in self.dead_credentials:
                raise lakebase_state.WorkspaceHttpError("expired", 401)
            info = {}
            if self.granted_seconds is not None:
                info["creation_time"] = 1_700_000_000_000
                info["expiry_time"] = 1_700_000_000_000 + self.granted_seconds * 1000
            if (body or {}).get("scopes") == ["authentication"]:
                # A provider's minting token, numbered apart from the bearers.
                self.minter_tokens.append(self.auth_token)
                self._next_minter += 1
                info["token_id"] = f"mid-{self._next_minter}"
                return {"token_value": f"mint-{self._next_minter}", "token_info": info}
            if self.bearer_create_error is not None:
                raise lakebase_state.WorkspaceHttpError("nope", self.bearer_create_error)
            self.create_tokens.append(self.auth_token)
            self._next_id += 1
            info["token_id"] = f"tid-{self._next_id}"
            return {"token_value": f"dapi-{self._next_id}", "token_info": info}
        if path == "/api/2.0/token/list":
            if self.list_error:
                raise lakebase_state.LakebaseStateError("list failed")
            return {"token_infos": list(self.token_infos)}
        if path == "/api/2.0/token/delete":
            self.deleted.append(body["token_id"])
            return {}
        if path == "/api/2.0/secrets/scopes/create":
            self.scopes.append(body["scope"])
            return {}
        if path == "/api/2.0/secrets/put":
            self.secrets.append((body["scope"], body["key"], body["string_value"]))
            return {}
        return {}


class StagingTokenTests(unittest.TestCase):
    def test_mint_sends_tagged_comment_and_lifetime(self):
        api = _StagingTokenApi()
        value, token_id, granted = lakebase_state.mint_staging_token(api, "pipe-1", 86400)
        self.assertEqual(value, "dapi-1")
        self.assertEqual(token_id, "tid-1")
        self.assertIsNone(granted)
        method, path, body = api.calls[0]
        self.assertEqual((method, path), ("POST", "/api/2.0/token/create"))
        self.assertEqual(body["comment"], "informix-snapshot-staging:pipe-1")
        self.assertEqual(body["lifetime_seconds"], 86400)
        # The File Management APIs alone: leaked, it calls no other workspace API.
        self.assertEqual(body["scopes"], ["files"])

    def test_mint_maps_forbidden_to_unavailable(self):
        for code in (400, 403):
            api = _StagingTokenApi()
            api.create_error = code
            with self.assertRaises(lakebase_state.StagingTokenUnavailable):
                lakebase_state.mint_staging_token(api, "pipe-1", 86400)

    def test_mint_reraises_other_http_errors(self):
        api = _StagingTokenApi()
        api.create_error = 500  # not a "disabled" signal
        with self.assertRaises(lakebase_state.WorkspaceHttpError):
            lakebase_state.mint_staging_token(api, "pipe-1", 86400)

    def test_mint_reports_the_lifetime_the_workspace_granted(self):
        api = _StagingTokenApi()
        api.granted_seconds = 3600  # a maximum-lifetime policy capped the request
        _, _, granted = lakebase_state.mint_staging_token(api, "pipe-1", 86400)
        self.assertEqual(granted, 3600.0)

    def test_mint_tags_the_token_with_its_update(self):
        api = _StagingTokenApi()
        lakebase_state.mint_staging_token(api, "pipe-1", 86400, update_id="upd-2")
        self.assertEqual(api.calls[0][2]["comment"], "informix-snapshot-staging:pipe-1:upd-2")

    def test_revoke_removes_earlier_updates_and_the_predecessor_only(self):
        # Every flow process of an update holds its own token under the update's
        # comment; revoking those failed the siblings' next Files-API call with a 401.
        api = _StagingTokenApi()
        api.token_infos = [
            {"token_id": "mine", "comment": "informix-snapshot-staging:pipe-1:upd-2"},
            {"token_id": "previous", "comment": "informix-snapshot-staging:pipe-1:upd-2"},
            {"token_id": "sibling", "comment": "informix-snapshot-staging:pipe-1:upd-2"},
            {"token_id": "earlier", "comment": "informix-snapshot-staging:pipe-1:upd-1"},
            {"token_id": "untagged", "comment": "informix-snapshot-staging:pipe-1"},
            {"token_id": "other-pipeline", "comment": "informix-snapshot-staging:pipe-2:upd-1"},
            {"token_id": "prefix-pipeline", "comment": "informix-snapshot-staging:pipe-10:upd-1"},
            {"token_id": "unrelated", "comment": "someone else"},
        ]
        lakebase_state.revoke_stale_staging_tokens(
            api, "pipe-1", "upd-2", predecessor_id="previous"
        )
        self.assertEqual(api.deleted, ["previous", "earlier", "untagged"])

    def test_revoke_without_an_update_removes_only_the_predecessor(self):
        # With no update id the update's own tokens can't be told from earlier ones.
        api = _StagingTokenApi()
        api.token_infos = [
            {"token_id": "previous", "comment": "informix-snapshot-staging:pipe-1"},
            {"token_id": "sibling", "comment": "informix-snapshot-staging:pipe-1"},
        ]
        lakebase_state.revoke_stale_staging_tokens(api, "pipe-1", "", predecessor_id="previous")
        self.assertEqual(api.deleted, ["previous"])
        # By its id: a refresh no longer lists every token in the workspace to find it.
        self.assertNotIn("GET", [call[0] for call in api.calls])

    def test_revoke_swallows_list_failure(self):
        api = _StagingTokenApi()
        api.list_error = True
        lakebase_state.revoke_stale_staging_tokens(api, "pipe-1", "upd-2", predecessor_id="x")
        self.assertEqual(api.deleted, [])


class StagingCredentialProviderTests(unittest.TestCase):
    def _provider(self, api, clock, **kwargs):
        # Route the provider's internally-built _WorkspaceApi(host, token) to the
        # shared fake, recording which token each mint authenticated with.
        used_tokens: list[str] = []

        def fake_api(host, token):
            used_tokens.append(token)
            api.auth_token = token
            return api

        patcher = mock.patch.object(lakebase_state, "_WorkspaceApi", fake_api)
        patcher.start()
        self.addCleanup(patcher.stop)
        provider = lakebase_state.StagingCredentialProvider(
            "https://ws", "bootstrap-token", "pipe-1", clock=clock, **kwargs
        )
        return provider, used_tokens

    def test_first_bearer_mints_with_bootstrap_token(self):
        api = _StagingTokenApi()
        provider, used = self._provider(api, clock=lambda: 0.0, lifetime_seconds=86400)
        self.assertEqual(provider.bearer(), "dapi-1")
        # The very first mint authenticates with the carried bootstrap credential.
        self.assertEqual(used[0], "bootstrap-token")

    def test_refresh_at_half_life_mints_through_the_minting_token(self):
        # The bearer has only the files scope, which can't mint its successor or revoke a
        # token. The bootstrap credential mints the first minting token; each minting
        # token mints its bearer and its own successor, and the bootstrap isn't used again.
        api = _StagingTokenApi()
        now = {"t": 0.0}
        provider, used = self._provider(api, clock=lambda: now["t"], lifetime_seconds=1000)
        self.assertEqual(provider.bearer(), "dapi-1")
        now["t"] = 400.0  # below half-life: no refresh
        self.assertEqual(provider.bearer(), "dapi-1")
        now["t"] = 500.0  # at half-life: refresh
        provider.take_bootstrap("bootstrap-later")
        self.assertEqual(provider.bearer(), "dapi-2")
        self.assertEqual(api.minter_tokens, ["bootstrap-token", "mint-1"])
        self.assertEqual(api.create_tokens, ["mint-1", "mint-2"])
        self.assertNotIn("bootstrap-later", used)

    def test_the_chain_outlives_the_bootstrap_credential(self):
        # The captured credential lasts about two days; a reader running longer keeps
        # minting its bearers through the minting tokens, and stays on REST.
        api = _StagingTokenApi()
        now = {"t": 0.0}
        provider, _ = self._provider(api, clock=lambda: now["t"], lifetime_seconds=1000)
        self.assertEqual(provider.bearer(), "dapi-1")
        api.dead_credentials.add("bootstrap-token")
        for rotation in range(1, 201):
            now["t"] = 500.0 * rotation
            self.assertEqual(provider.bearer(), f"dapi-{rotation + 1}")
        self.assertFalse(provider.rejected)
        self.assertEqual(api.minter_tokens.count("bootstrap-token"), 1)
        # Each minting token went as soon as its successor was minted; none is left
        # but the one in use.
        revoked = {token for token in api.deleted if token.startswith("mid-")}
        self.assertEqual(revoked, {f"mid-{n}" for n in range(1, 201)})
        # A rejected bearer is replaced through the chain too.
        self.assertEqual(provider.refresh("dapi-201"), "dapi-202")
        self.assertFalse(provider.rejected)

    def test_refresh_follows_a_shorter_granted_lifetime(self):
        # Scheduled from the requested 86400 s, the refresh would come 11 hours after a
        # one-hour token had expired.
        api = _StagingTokenApi()
        api.granted_seconds = 3600
        now = {"t": 0.0}
        provider, _ = self._provider(api, clock=lambda: now["t"], lifetime_seconds=86400)
        self.assertEqual(provider.bearer(), "dapi-1")
        now["t"] = 1799.0
        self.assertEqual(provider.bearer(), "dapi-1")
        now["t"] = 1800.0
        self.assertEqual(provider.bearer(), "dapi-2")

    def test_a_token_past_its_lifetime_is_not_handed_out_when_its_refresh_fails(self):
        # A failed refresh kept the current token, which is right while it lasts: past its
        # lifetime it went on being handed out, into split descriptors whose executors
        # cannot refresh it, and every read of them was refused (401), retries included.
        api = _StagingTokenApi()
        now = {"t": 0.0}
        provider, _ = self._provider(api, clock=lambda: now["t"], lifetime_seconds=1000)
        self.assertEqual(provider.bearer(), "dapi-1")
        api.dead_credentials.update({"mint-1", "bootstrap-token"})
        now["t"] = 600.0
        self.assertEqual(provider.bearer(), "dapi-1")
        now["t"] = 1001.0
        with self.assertRaises(lakebase_state.WorkspaceHttpError) as raised:
            provider.bearer()
        self.assertEqual(raised.exception.status_code, 401)
        self.assertTrue(provider.rejected)

    def test_a_token_past_its_lifetime_is_refreshed_whatever_its_retry_wait(self):
        # A refresh that failed within a minute of the token's end put the next try past
        # it. Until then the token was handed out run out, and then refused unrejected,
        # so the Files API raised its 401 as is and an auto transport never moved to FUSE.
        # Now it is tried at once: replaced if it can be, else dropped and rejected, and
        # asked again a minute on, not at every call.
        for recovered in (False, True):
            with self.subTest(recovered=recovered):
                api = _StagingTokenApi()
                now = {"t": 0.0}
                provider, _ = self._provider(api, clock=lambda: now["t"], lifetime_seconds=1000)
                self.assertEqual(provider.bearer(), "dapi-1")
                api.dead_credentials.update({"mint-1", "bootstrap-token"})
                now["t"] = 980.0
                self.assertEqual(provider.bearer(), "dapi-1")  # still in its lifetime
                if recovered:
                    api.dead_credentials.clear()

                def tries():
                    return sum(path == "/api/2.0/token/create" for _, path, _ in api.calls)

                before = tries()
                now["t"] = 1001.0
                if recovered:
                    self.assertEqual(provider.bearer(), "dapi-2")
                    self.assertFalse(provider.rejected)
                    continue
                with self.assertRaises(lakebase_state.WorkspaceHttpError) as raised:
                    provider.bearer()
                self.assertEqual(raised.exception.status_code, 401)
                self.assertTrue(provider.rejected)
                self.assertGreater(tries(), before)  # tried at once, whatever the wait
                before = tries()
                now["t"] = 1002.0
                with self.assertRaises(lakebase_state.WorkspaceHttpError):
                    provider.bearer()
                self.assertEqual(tries(), before)

    def test_a_rejected_token_is_replaced_through_the_minting_token(self):
        api = _StagingTokenApi()
        provider, _ = self._provider(api, clock=lambda: 0.0)
        self.assertEqual(provider.bearer(), "dapi-1")

        self.assertEqual(provider.refresh("dapi-1"), "dapi-2")
        # A rejected bearer couldn't mint its successor even if it were valid.
        self.assertEqual(api.minter_tokens, ["bootstrap-token", "mint-1"])
        self.assertEqual(api.create_tokens, ["mint-1", "mint-2"])
        # Another thread's rejection of the token already replaced mints nothing more.
        self.assertEqual(provider.refresh("dapi-1"), "dapi-2")
        self.assertEqual(len(api.create_tokens), 2)

    def test_a_revoked_minting_token_falls_back_to_the_bootstrap_credential(self):
        api = _StagingTokenApi()
        provider, _ = self._provider(api, clock=lambda: 0.0)
        self.assertEqual(provider.bearer(), "dapi-1")
        api.dead_credentials.add("mint-1")  # revoked under the reader
        provider.take_bootstrap("bootstrap-later")

        self.assertEqual(provider.refresh("dapi-1"), "dapi-2")
        self.assertEqual(api.minter_tokens, ["bootstrap-token", "bootstrap-later"])
        self.assertEqual(api.create_tokens, ["mint-1", "mint-2"])
        self.assertFalse(provider.rejected)

    def test_a_token_nothing_can_replace_is_dropped_and_reported(self):
        # The starting credential lasts about two days; after that a rejected token can't
        # be replaced, and resending it would only repeat the 401.
        api = _StagingTokenApi()
        now = {"t": 0.0}
        provider, _ = self._provider(api, clock=lambda: now["t"])
        self.assertEqual(provider.bearer(), "dapi-1")
        api.create_error = 401  # the bootstrap credential has expired too

        with self.assertRaises(lakebase_state.WorkspaceHttpError):
            provider.refresh("dapi-1")
        self.assertTrue(provider.rejected)
        self.assertTrue(lakebase_state.WorkspaceFilesApi("https://ws", provider).rejected)

        api.create_error = None
        calls = len(api.calls)
        with self.assertRaises(lakebase_state.WorkspaceHttpError):  # within the minute
            provider.bearer()
        self.assertEqual(len(api.calls), calls)
        now["t"] = 61.0
        self.assertEqual(provider.bearer(), "dapi-2")  # a fresh mint, not the old token
        self.assertFalse(provider.rejected)

    def test_a_failed_replacement_mints_through_the_chain_once_it_recovers(self):
        # Past the bootstrap credential's two days, a 401 met a passing control-plane
        # failure: the replacement failed and dropped the token. The next bearer() minted
        # through the expired bootstrap credential alone, every time, while the minting
        # token it still held was good: the reader stayed off REST for good.
        api = _StagingTokenApi()
        now = {"t": 0.0}
        provider, _ = self._provider(api, clock=lambda: now["t"])
        self.assertEqual(provider.bearer(), "dapi-1")
        api.dead_credentials.add("bootstrap-token")
        api.create_error = 503
        with self.assertRaises(lakebase_state.WorkspaceHttpError):
            provider.refresh("dapi-1")
        self.assertTrue(provider.rejected)

        api.create_error = None
        now["t"] = 61.0  # asked again a minute on, not at the next call
        self.assertEqual(provider.bearer(), "dapi-2")
        self.assertEqual(api.minter_tokens, ["bootstrap-token", "mint-1"])
        self.assertFalse(provider.rejected)

    def test_a_refresh_that_fails_past_the_tokens_end_does_not_hand_it_out(self):
        # The clock was read before a proactive refresh: one begun before the token's end
        # and failing after it (its retries take minutes) kept the run-out token and handed
        # it out, into split descriptors, and set its next try in the past.
        api = _StagingTokenApi()
        now = {"t": 0.0}
        provider, _ = self._provider(api, clock=lambda: now["t"], lifetime_seconds=1000)
        self.assertEqual(provider.bearer(), "dapi-1")
        real = api.request

        def slow(method, path, body=None, tolerate_missing=False):
            if path == "/api/2.0/token/create":
                now["t"] += 400.0  # the chain's retries outlast the token
                raise lakebase_state.WorkspaceHttpError("unavailable", 503)
            return real(method, path, body, tolerate_missing)

        api.request = slow
        now["t"] = 700.0
        with self.assertRaisesRegex(lakebase_state.WorkspaceHttpError, "expired"):
            provider.bearer()
        self.assertTrue(provider.rejected)
        calls = len(api.calls)
        now["t"] += 30.0  # within the minute from the failure's end
        with self.assertRaises(lakebase_state.WorkspaceHttpError):
            provider.bearer()
        self.assertEqual(len(api.calls), calls)

    def test_a_dropped_token_asked_for_again_fails_as_its_401_and_waits(self):
        # Past the minute, the mint for a dropped token ran unguarded: a 503 escaped as itself,
        # not the 401 an auto transport falls back on, and with no next try set every later
        # call made the whole chain's requests again.
        api = _StagingTokenApi()
        now = {"t": 0.0}
        provider, _ = self._provider(api, clock=lambda: now["t"])
        self.assertEqual(provider.bearer(), "dapi-1")
        api.create_error = 401
        with self.assertRaises(lakebase_state.WorkspaceHttpError):
            provider.refresh("dapi-1")
        api.create_error = 503
        now["t"] = 61.0
        with self.assertRaises(lakebase_state.WorkspaceHttpError) as raised:
            provider.bearer()
        self.assertEqual(raised.exception.status_code, 401)
        calls = len(api.calls)
        now["t"] = 90.0
        with self.assertRaises(lakebase_state.WorkspaceHttpError):
            provider.bearer()
        self.assertEqual(len(api.calls), calls)

    def test_a_new_starting_credential_is_tried_at_once_for_a_dropped_token(self):
        # A reader taking up a newer starting credential met the minute's wait the failed
        # refresh set (401), and moved to FUSE for good, its credential never tried.
        api = _StagingTokenApi()
        now = {"t": 0.0}
        provider, _ = self._provider(api, clock=lambda: now["t"], lifetime_seconds=1000)
        self.assertEqual(provider.bearer(), "dapi-1")
        api.dead_credentials.update({"bootstrap-token", "mint-1"})
        now["t"] = 1001.0  # run out, and nothing can replace it: dropped, asked again in 60 s
        with self.assertRaises(lakebase_state.WorkspaceHttpError):
            provider.bearer()
        self.assertTrue(provider.rejected)
        now["t"] = 1010.0
        provider.take_bootstrap("bootstrap-new")
        self.assertEqual(provider.bearer(), "dapi-2")
        self.assertFalse(provider.rejected)

    def _files_401(self, provider, script):
        # A Files API client whose urlopen answers by ``script(call, bearer)``: True for a
        # body, False for a 401.
        sent = []

        def urlopen(request, timeout=None):
            bearer = request.unredirected_hdrs["Authorization"].removeprefix("Bearer ")
            sent.append(bearer)
            if script(len(sent), bearer):
                return _FakeHttpResponse(b"body")
            raise lakebase_state.urllib.error.HTTPError(
                request.full_url, 401, "refused", {}, io.BytesIO(b"expired")
            )

        return lakebase_state.WorkspaceFilesApi("https://ws", provider), urlopen, sent

    def test_a_replaced_token_the_files_api_refuses_too_marks_the_credential_rejected(self):
        # A freshly minted token refused as well (401) was raised with the credential not
        # marked rejected: an auto transport never fell back to FUSE.
        api = _StagingTokenApi()
        provider, _ = self._provider(api, clock=lambda: 0.0)
        client, urlopen, sent = self._files_401(provider, lambda call, bearer: False)
        with mock.patch.object(lakebase_state.urllib.request, "urlopen", urlopen):
            with self.assertRaises(lakebase_state.WorkspaceHttpError) as raised:
                client.get("/Volumes/c/s/v/x")
        self.assertEqual(raised.exception.status_code, 401)
        self.assertEqual(sent, ["dapi-1", "dapi-2"])
        self.assertTrue(provider.rejected)
        self.assertTrue(client.rejected)

    def test_a_401_on_a_token_another_request_replaced_keeps_its_one_replacement(self):
        # Another request replaced the token while this one was in flight: this one's
        # refresh returned that token without minting and spent its one replacement, and a
        # 401 on it then stood.
        api = _StagingTokenApi()
        provider, _ = self._provider(api, clock=lambda: 0.0)

        def script(call, bearer):
            if call == 1:
                provider.refresh("dapi-1")  # another request's, meanwhile: dapi-2
            return bearer == "dapi-3"  # dapi-2 is refused as well, its successor is not

        client, urlopen, sent = self._files_401(provider, script)
        with mock.patch.object(lakebase_state.urllib.request, "urlopen", urlopen):
            self.assertEqual(client.get("/Volumes/c/s/v/x"), b"body")
        self.assertEqual(sent, ["dapi-1", "dapi-2", "dapi-3"])
        self.assertFalse(provider.rejected)

    def test_a_refresh_whose_minting_token_is_refused_mints_through_the_starting_one(self):
        # The minting token expired over an idle gap: the proactive refresh failed every
        # minute, the bearer ran out, and split descriptors carried it to executors.
        api = _StagingTokenApi()
        now = {"t": 0.0}
        provider, _ = self._provider(api, clock=lambda: now["t"], lifetime_seconds=1000)
        self.assertEqual(provider.bearer(), "dapi-1")
        api.dead_credentials.add("mint-1")
        now["t"] = 600.0
        self.assertEqual(provider.bearer(), "dapi-2")
        self.assertEqual(api.minter_tokens, ["bootstrap-token", "bootstrap-token"])

    def test_refresh_failure_keeps_the_current_token(self):
        api = _StagingTokenApi()
        now = {"t": 0.0}
        provider, _ = self._provider(api, clock=lambda: now["t"], lifetime_seconds=1000)
        self.assertEqual(provider.bearer(), "dapi-1")
        api.create_error = 500  # refresh mint fails
        now["t"] = 600.0
        self.assertEqual(provider.bearer(), "dapi-1", "a failed refresh must keep the live token")

    def test_a_failed_refresh_is_tried_again_a_minute_on_not_at_every_call(self):
        # Every Files API request asks for the bearer. After a failed refresh each asked for
        # another token, every 4 MiB chunk of a read, with a warning, for the half of the
        # token's lifetime that was left.
        api = _StagingTokenApi()
        now = {"t": 0.0}
        provider, _ = self._provider(api, clock=lambda: now["t"], lifetime_seconds=1000)
        provider.bearer()
        api.create_error = 500

        def creates():
            return sum(1 for _, path, _ in api.calls if path == "/api/2.0/token/create")

        now["t"] = 600.0
        with self.assertLogs(informix_modules.LOGGER, "WARNING"):
            provider.bearer()
        tried = creates()
        for step in range(5):
            now["t"] = 600.0 + step * 10
            self.assertEqual(provider.bearer(), "dapi-1")
        self.assertEqual(creates(), tried)
        api.create_error = None
        now["t"] = 661.0
        self.assertEqual(provider.bearer(), "dapi-2")

    def test_first_mint_unavailable_propagates(self):
        api = _StagingTokenApi()
        api.create_error = 403
        provider, _ = self._provider(api, clock=lambda: 0.0)
        with self.assertRaises(lakebase_state.StagingTokenUnavailable):
            provider.bearer()

    def test_a_failed_first_bearer_mint_revokes_the_minting_token_made_for_it(self):
        # Held only by the provider, which never took it up, it would live out its
        # lifetime.
        api = _StagingTokenApi()
        api.bearer_create_error = 403
        provider, used = self._provider(api, clock=lambda: 0.0)
        with self.assertRaises(lakebase_state.StagingTokenUnavailable):
            provider.bearer()
        self.assertEqual(api.deleted, ["mid-1"])
        # Through the credential that made it.
        self.assertEqual(used[-1], "bootstrap-token")

    def test_a_failed_bearer_refresh_revokes_its_minting_token_and_keeps_the_pair(self):
        # Retried a minute on, a refresh whose bearer mint failed left a minting token
        # behind each time.
        api = _StagingTokenApi()
        now = {"t": 0.0}
        provider, used = self._provider(api, clock=lambda: now["t"], lifetime_seconds=1000)
        self.assertEqual(provider.bearer(), "dapi-1")
        api.bearer_create_error = 500
        for attempt in range(3):
            now["t"] = 600.0 + attempt * 61
            with self.assertLogs(informix_modules.LOGGER, "WARNING"):
                self.assertEqual(provider.bearer(), "dapi-1")
        self.assertEqual(api.deleted, ["mid-2", "mid-3", "mid-4"])
        self.assertEqual(used[-1], "mint-1")
        # The pair in use is kept: the next refresh mints through the same minting token.
        api.bearer_create_error = None
        now["t"] = 800.0
        self.assertEqual(provider.bearer(), "dapi-2")
        self.assertEqual(api.minter_tokens[-1], "mint-1")
        self.assertIn("mid-1", api.deleted)
        self.assertNotIn("mid-5", api.deleted)

    def test_mint_revokes_earlier_updates_and_stores_the_token_nowhere(self):
        # The token lives in the process that minted it. Nothing reads a stored copy, so
        # none is written: no secret scope is created and no secret put.
        api = _StagingTokenApi()
        api.token_infos = [
            {"token_id": "old", "comment": "informix-snapshot-staging:pipe-1:upd-1"},
            {"token_id": "sibling", "comment": "informix-snapshot-staging:pipe-1:upd-2"},
        ]
        provider, _ = self._provider(api, clock=lambda: 0.0, update_id="upd-2")
        provider.bearer()
        self.assertEqual(api.deleted, ["old"])
        self.assertEqual((api.scopes, api.secrets), ([], []))
        self.assertFalse([path for _method, path, _body in api.calls if "/secrets/" in path])

    def test_one_process_an_update_revokes_the_earlier_updates_tokens(self):
        # Every flow process of an update mints at once. Each used to list the tokens and
        # delete every earlier update's, the same ones as its siblings. The one that
        # takes the update's claim does it now; the others leave them.
        earlier = [
            {"token_id": "old", "comment": "informix-snapshot-staging:pipe-1:upd-1"},
            {"token_id": "sibling", "comment": "informix-snapshot-staging:pipe-1:upd-2"},
        ]
        for claimed, deleted in ((True, ["old"]), (False, [])):
            api = _StagingTokenApi()
            api.token_infos = list(earlier)
            asked = []
            provider, _ = self._provider(
                api,
                clock=lambda: 0.0,
                update_id="upd-2",
                sweeps_earlier_updates=lambda claimed=claimed: asked.append(1) or claimed,
            )
            provider.bearer()
            self.assertEqual((asked, api.deleted), ([1], deleted))
        # A claim that cannot be asked is taken as held: a token left behind lives a day.
        api = _StagingTokenApi()
        api.token_infos = list(earlier)

        def broken():
            raise RuntimeError("Lakebase is away")

        provider, _ = self._provider(
            api, clock=lambda: 0.0, update_id="upd-2", sweeps_earlier_updates=broken
        )
        provider.bearer()
        self.assertEqual(api.deleted, ["old"])

    def test_refresh_revokes_its_own_previous_token_but_no_sibling(self):
        api = _StagingTokenApi()
        now = {"t": 0.0}
        provider, _ = self._provider(
            api, clock=lambda: now["t"], lifetime_seconds=1000, update_id="upd-2"
        )
        provider.bearer()
        api.token_infos = [
            {"token_id": "tid-1", "comment": "informix-snapshot-staging:pipe-1:upd-2"},
            {"token_id": "sibling", "comment": "informix-snapshot-staging:pipe-1:upd-2"},
        ]
        now["t"] = 500.0
        self.assertEqual(provider.bearer(), "dapi-2")
        # The bearer is kept for one more rotation: split descriptors carried it to
        # executors. The minting token it replaced goes at once: none carried that.
        self.assertEqual(api.deleted, ["mid-1"])
        now["t"] = 1000.0
        self.assertEqual(provider.bearer(), "dapi-3")
        self.assertEqual(api.deleted, ["mid-1", "tid-1", "mid-2"])

    def test_a_rejected_token_is_revoked_at_once(self):
        api = _StagingTokenApi()
        provider, _ = self._provider(api, clock=lambda: 0.0, lifetime_seconds=1000)
        first = provider.bearer()

        self.assertEqual(provider.refresh(first), "dapi-2")

        self.assertEqual(api.deleted, ["tid-1", "mid-1"])


class _FakeHttpResponse:
    def __init__(self, body=b"", status=206):
        self._body = body
        self.status = status

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def read(self, size=-1):
        return self._body if size < 0 else self._body[:size]


class WorkspaceApiClientTests(unittest.TestCase):
    def test_a_state_takes_the_current_workspace_token_each_time(self):
        # The client was kept with the token it was made with, which lasts about two days:
        # credential rotation, re-provisioning and project GC then failed with it.
        state = lakebase_state.LakebaseState({}, "conn")
        with mock.patch.dict(lakebase_state._CAPTURED_WORKSPACE, {"host": "ws", "token": "a"}):
            self.assertEqual(state._api_client()._token, "a")
            lakebase_state._CAPTURED_WORKSPACE["token"] = "b"
            self.assertEqual(state._api_client()._token, "b")

    def test_a_client_refuses_a_host_that_is_not_https(self):
        # A bearer token went to an http:// host in clear text.
        provider = mock.Mock()
        for make in (
            lambda host: lakebase_state._WorkspaceApi(host, "t"),
            lambda host: lakebase_state.WorkspaceFilesApi(host, provider),
        ):
            with self.assertRaisesRegex(lakebase_state.LakebaseStateError, "https"):
                make("http://ws.example.com")
            self.assertEqual(make("https://ws.example.com/")._host, "https://ws.example.com")

    def test_a_client_refuses_a_host_with_more_than_a_host_name(self):
        # A path, query or fragment became part of every URL built on the host, and
        # credentials in it went along too.
        for host in (
            "https://ws.example/evil",
            "https://ws.example/evil?",
            "https://ws.example?x=1",
            "https://ws.example#f",
            "https://user:pw@ws.example",
            "https://",
            "https://ws.example:notaport",
        ):
            with self.subTest(host=host):
                with self.assertRaisesRegex(lakebase_state.LakebaseStateError, "host name alone"):
                    lakebase_state._WorkspaceApi(host, "t")
        api = lakebase_state._WorkspaceApi("https://ws.example:8443", "t")
        self.assertEqual(api._host, "https://ws.example:8443")

    def test_a_redirect_does_not_carry_the_bearer(self):
        # urllib follows a redirect and copies the request's headers onto it: the bearer
        # went wherever the answer pointed.
        seen = []

        def fake_urlopen(request, timeout=None):
            seen.append(request)
            return _FakeHttpResponse(b"{}", status=200)

        provider = mock.Mock()
        provider.bearer.return_value = "files-bearer"
        with mock.patch.object(lakebase_state.urllib.request, "urlopen", fake_urlopen):
            lakebase_state._WorkspaceApi("https://ws.example", "api-token").request(
                "GET", "/api/2.0/x"
            )
            lakebase_state.WorkspaceFilesApi("https://ws.example", provider).get("/Volumes/a/b")
        handler = lakebase_state.urllib.request.HTTPRedirectHandler()
        for request, bearer in zip(seen, ("api-token", "files-bearer")):
            self.assertEqual(request.get_header("Authorization"), f"Bearer {bearer}")
            moved = handler.redirect_request(
                request, None, 302, "Found", {}, "https://elsewhere.example/x"
            )
            self.assertIsNone(moved.get_header("Authorization"))

    def test_an_operation_done_with_a_null_error_succeeded(self):
        api = lakebase_state._WorkspaceApi("https://ws", "t")
        envelope = {"name": "projects/p/operations/1", "done": True, "error": None}
        envelope["response"] = {"name": "projects/p"}
        self.assertEqual(api.await_operation(envelope), {"name": "projects/p"})
        with self.assertRaises(lakebase_state.LakebaseStateError):
            api.await_operation({**envelope, "error": {"message": "quota"}})


class WorkspaceFilesApiTests(unittest.TestCase):
    def _client(self):
        provider = mock.Mock()
        provider.bearer.return_value = "dapi-token"
        return lakebase_state.WorkspaceFilesApi("https://ws", provider), []

    def test_put_issues_overwrite_octet_stream(self):
        captured = {}

        def fake_urlopen(request, timeout=None):
            captured["url"] = request.full_url
            captured["method"] = request.get_method()
            captured["data"] = request.data
            captured["auth"] = request.get_header("Authorization")
            captured["ctype"] = request.headers.get("Content-type")
            return _FakeHttpResponse(b"")

        client, _ = self._client()
        with mock.patch.object(lakebase_state.urllib.request, "urlopen", fake_urlopen):
            client.put("/Volumes/c/s/v/runs/1/page-00000000/data.json.gz", b"payload")
        self.assertEqual(captured["method"], "PUT")
        self.assertTrue(
            captured["url"].endswith(
                "/api/2.0/fs/files/Volumes/c/s/v/runs/1/page-00000000/data.json.gz?overwrite=true"
            ),
            captured["url"],
        )
        self.assertEqual(captured["data"], b"payload")
        self.assertEqual(captured["auth"], "Bearer dapi-token")
        self.assertEqual(captured["ctype"], "application/octet-stream")

    def test_a_connection_lost_reading_the_answer_is_retried(self):
        # urllib wraps an OSError raised while it sends a request, not one raised while it
        # reads the answer: a reset or a TLS error mid-body, or a server that closed the
        # connection, escaped the retries and failed the read at once.
        import http.client  # noqa: PLC0415
        import ssl  # noqa: PLC0415

        for error in (
            ConnectionResetError(104, "Connection reset by peer"),
            ssl.SSLEOFError(8, "EOF occurred in violation of protocol"),
            http.client.RemoteDisconnected("Remote end closed connection without response"),
        ):
            with self.subTest(error=type(error).__name__):
                outcomes = [error]

                def fake_urlopen(request, timeout=None, outcomes=outcomes):
                    if outcomes:
                        raise outcomes.pop()
                    return _FakeHttpResponse(b"body")

                client, _ = self._client()
                with (
                    mock.patch.object(lakebase_state.urllib.request, "urlopen", fake_urlopen),
                    mock.patch.object(lakebase_state.time, "sleep"),
                ):
                    self.assertEqual(client.get("/Volumes/c/s/v/x"), b"body")

    def test_client_error_raises_workspace_http_error(self):
        def fake_urlopen(request, timeout=None):
            raise lakebase_state.urllib.error.HTTPError(
                request.full_url, 403, "forbidden", {}, io.BytesIO(b"denied")
            )

        client, _ = self._client()
        with mock.patch.object(lakebase_state.urllib.request, "urlopen", fake_urlopen):
            with self.assertRaises(lakebase_state.WorkspaceHttpError) as ctx:
                client.put("/Volumes/c/s/v/x", b"data")
        self.assertEqual(ctx.exception.status_code, 403)

    def _unauthorized_then(self, outcomes):
        # urlopen answering 401 for each "401" in outcomes, then a body for "ok".
        calls = []

        def fake_urlopen(request, timeout=None):
            calls.append(request.get_header("Authorization"))
            outcome = outcomes[len(calls) - 1]
            if outcome in ("401", "503"):
                raise lakebase_state.urllib.error.HTTPError(
                    request.full_url, int(outcome), "refused", {}, io.BytesIO(b"expired")
                )
            return _FakeHttpResponse(b"body")

        return fake_urlopen, calls

    def test_a_401_replaces_the_token_once_and_retries(self):
        provider = mock.Mock()
        provider.bearer.side_effect = ["dapi-old", "dapi-new"]
        client = lakebase_state.WorkspaceFilesApi("https://ws", provider)
        fake_urlopen, calls = self._unauthorized_then(["401", "ok"])
        with mock.patch.object(lakebase_state.urllib.request, "urlopen", fake_urlopen):
            self.assertEqual(client.get("/Volumes/c/s/v/x"), b"body")
        provider.refresh.assert_called_once_with("dapi-old")
        self.assertEqual(calls, ["Bearer dapi-old", "Bearer dapi-new"])

    def test_a_401_on_the_last_attempt_is_retried_with_the_replaced_token(self):
        # The one retry with a replaced token took an attempt of its own: on the last one
        # it ended the loop unsent, and the request failed as the 503s before it.
        provider = mock.Mock()
        provider.bearer.side_effect = ["dapi-old"] * 4 + ["dapi-new"]
        client = lakebase_state.WorkspaceFilesApi("https://ws", provider)
        fake_urlopen, calls = self._unauthorized_then(["503", "503", "503", "401", "ok"])
        with (
            mock.patch.object(lakebase_state.urllib.request, "urlopen", fake_urlopen),
            mock.patch.object(lakebase_state.time, "sleep"),
        ):
            self.assertEqual(client.get("/Volumes/c/s/v/x"), b"body")
        provider.refresh.assert_called_once_with("dapi-old")
        self.assertEqual(calls[-1], "Bearer dapi-new")

    def test_a_401_whose_token_another_request_failed_to_replace_stands(self):
        # Another request's refresh of the same token had failed and dropped it: this one's
        # refresh returned no token and raised nothing, was taken for replaced, and the
        # retry minted again, a second failed mint chain per request refused at once.
        provider = mock.Mock()
        provider.bearer.return_value = "dapi-old"
        provider.refresh.return_value = ""
        client = lakebase_state.WorkspaceFilesApi("https://ws", provider)
        fake_urlopen, calls = self._unauthorized_then(["401", "ok"])
        with mock.patch.object(lakebase_state.urllib.request, "urlopen", fake_urlopen):
            with self.assertRaises(lakebase_state.WorkspaceHttpError) as ctx:
                client.get("/Volumes/c/s/v/x")
        self.assertEqual(ctx.exception.status_code, 401)
        self.assertEqual(len(calls), 1)

    def test_a_second_401_stands(self):
        provider = mock.Mock()
        provider.bearer.return_value = "dapi-token"
        client = lakebase_state.WorkspaceFilesApi("https://ws", provider)
        fake_urlopen, calls = self._unauthorized_then(["401", "401"])
        with mock.patch.object(lakebase_state.urllib.request, "urlopen", fake_urlopen):
            with self.assertRaises(lakebase_state.WorkspaceHttpError) as ctx:
                client.get("/Volumes/c/s/v/x")
        self.assertEqual(ctx.exception.status_code, 401)
        provider.refresh.assert_called_once()
        self.assertEqual(len(calls), 2)

    def test_a_token_another_request_lost_reads_as_its_401(self):
        # Another request's refresh failed and dropped the token, and token creation is
        # disabled: this request's bearer() raised StagingTokenUnavailable, which the
        # callers do not take for the 401 they fall back to FUSE on. A credential not yet
        # rejected still raises what it raised.
        unavailable = lakebase_state.StagingTokenUnavailable("token creation is disabled")
        for rejected in (True, False):
            with self.subTest(rejected=rejected):
                provider = mock.Mock(rejected=rejected)
                provider.bearer.side_effect = unavailable
                client = lakebase_state.WorkspaceFilesApi("https://ws", provider)
                if rejected:
                    with self.assertRaises(lakebase_state.WorkspaceHttpError) as ctx:
                        client.get("/Volumes/c/s/v/x")
                    self.assertEqual(ctx.exception.status_code, 401)
                else:
                    with self.assertRaises(lakebase_state.StagingTokenUnavailable):
                        client.get("/Volumes/c/s/v/x")

    def test_a_401_on_a_token_replaced_since_is_retried_even_on_the_last_attempt(self):
        # Sent again with the newer token, the catch-up took an attempt: on the last one it
        # ended the loop unsent, as a bare LakebaseStateError, which no caller takes for a
        # 401. And one replaced again and again ended there too.
        tokens = ["dapi-old"] * 4 + ["dapi-new"]
        credential = types.SimpleNamespace(
            bearer=lambda: tokens.pop(0) if len(tokens) > 1 else tokens[0],
            superseded=lambda sent: sent == "dapi-old",
            refresh=lambda rejected: "dapi-new",
            rejected=False,
        )
        client = lakebase_state.WorkspaceFilesApi("https://ws", credential)
        fake_urlopen, calls = self._unauthorized_then(["503", "503", "503", "401", "ok"])
        with (
            mock.patch.object(lakebase_state.urllib.request, "urlopen", fake_urlopen),
            mock.patch.object(lakebase_state.time, "sleep"),
        ):
            self.assertEqual(client.get("/Volumes/c/s/v/x"), b"body")
        self.assertEqual(calls[-1], "Bearer dapi-new")
        credential = types.SimpleNamespace(
            bearer=lambda: "dapi-old",
            superseded=lambda sent: True,
            refresh=lambda rejected: "dapi-old",
            rejected=False,
        )
        client = lakebase_state.WorkspaceFilesApi("https://ws", credential)
        fake_urlopen, calls = self._unauthorized_then(["401"] * 20)
        with (
            mock.patch.object(lakebase_state.urllib.request, "urlopen", fake_urlopen),
            mock.patch.object(lakebase_state.time, "sleep"),
            self.assertRaises(lakebase_state.WorkspaceHttpError) as raised,
        ):
            client.get("/Volumes/c/s/v/x")
        self.assertEqual(raised.exception.status_code, 401)

    def test_a_fixed_bearer_does_not_retry_a_401(self):
        # An executor gets one bearer per batch and can't mint; the driver's next
        # batch carries a fresh one.
        credential = types.SimpleNamespace(bearer=lambda: "dapi-token")
        client = lakebase_state.WorkspaceFilesApi("https://ws", credential)
        fake_urlopen, calls = self._unauthorized_then(["401"])
        with mock.patch.object(lakebase_state.urllib.request, "urlopen", fake_urlopen):
            with self.assertRaises(lakebase_state.WorkspaceHttpError):
                client.get("/Volumes/c/s/v/x")
        self.assertEqual(len(calls), 1)

    def test_get_range_sends_inclusive_byte_range_header(self):
        captured = {}

        def fake_urlopen(request, timeout=None):
            captured["method"] = request.get_method()
            captured["range"] = request.headers.get("Range")
            captured["url"] = request.full_url
            return _FakeHttpResponse(b"partial-body")

        client, _ = self._client()
        with mock.patch.object(lakebase_state.urllib.request, "urlopen", fake_urlopen):
            data = client.get_range("/Volumes/c/s/v/extract.unl", 10, 30)
        self.assertEqual(data, b"partial-body")
        self.assertEqual(captured["method"], "GET")
        # Half-open [10, 30) -> inclusive HTTP range bytes=10-29 (RFC 9110).
        self.assertEqual(captured["range"], "bytes=10-29")
        self.assertTrue(captured["url"].endswith("/api/2.0/fs/files/Volumes/c/s/v/extract.unl"))

    def test_get_range_refuses_a_response_that_ignored_the_range(self):
        # A server that ignores Range answers 200 with the whole file: every split of a
        # file then served all of it, or the read exhausted the memory.
        for response in (
            _FakeHttpResponse(b"the-whole-file", status=200),
            _FakeHttpResponse(b"more-than-asked-for", status=206),
        ):
            with self.subTest(status=response.status):
                client, _ = self._client()
                with mock.patch.object(
                    lakebase_state.urllib.request, "urlopen", lambda request, timeout=None: response
                ):
                    with self.assertRaisesRegex(lakebase_state.LakebaseStateError, "byte range"):
                        client.get_range("/Volumes/c/s/v/extract.unl", 10, 14)

    def test_get_range_returns_empty_without_a_request_when_empty(self):
        def fake_urlopen(request, timeout=None):
            raise AssertionError("an empty range must not issue an HTTP request")

        client, _ = self._client()
        with mock.patch.object(lakebase_state.urllib.request, "urlopen", fake_urlopen):
            self.assertEqual(client.get_range("/Volumes/c/s/v/x.unl", 5, 5), b"")

    def test_get_range_retries_a_truncated_body_transfer(self):
        # A 206 whose body transfer is cut short surfaces as http.client.IncompleteRead,
        # which is not a URLError/HTTPError. Without it in the retry set the read would
        # escape the loop and kill the flow; the ranged GET is idempotent, so a retry
        # must recover the full body.
        attempts = {"n": 0}

        def fake_urlopen(request, timeout=None):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise http.client.IncompleteRead(b"2703360-bytes", 1490944)
            return _FakeHttpResponse(b"whole-range-body")

        client, _ = self._client()
        with mock.patch.object(lakebase_state.urllib.request, "urlopen", fake_urlopen):
            with mock.patch.object(lakebase_state.time, "sleep", lambda _s: None):
                data = client.get_range("/Volumes/c/s/v/extract.unl", 0, 4 << 20)
        self.assertEqual(data, b"whole-range-body")
        self.assertEqual(attempts["n"], 2)

    def test_get_range_retries_a_body_cut_short_of_its_content_length(self):
        # http.client's read(amt) returns the bytes that came before the connection dropped
        # and raises nothing; read() alone checks Content-Length. The split took the bytes
        # it got for the end of its range, and a cut right after the headers read as b"".
        class _Socket:
            def __init__(self, raw):
                self._raw = raw

            def makefile(self, *_args, **_kwargs):
                return io.BytesIO(self._raw)

        def response(body, length):
            head = f"HTTP/1.1 206 Partial Content\r\nContent-Length: {length}\r\n\r\n"
            answer = http.client.HTTPResponse(_Socket(head.encode() + body))
            answer.begin()
            return answer

        for cut in (b"", b"0123"):
            with self.subTest(cut=cut):
                attempts = []

                def fake_urlopen(request, timeout=None, _cut=cut, _attempts=attempts):
                    _attempts.append(request)
                    return response(_cut if len(_attempts) == 1 else b"0123456789", 10)

                client, _ = self._client()
                with mock.patch.object(lakebase_state.urllib.request, "urlopen", fake_urlopen):
                    with mock.patch.object(lakebase_state.time, "sleep", lambda _s: None):
                        data = client.get_range("/Volumes/c/s/v/extract.unl", 0, 10)
                self.assertEqual(data, b"0123456789")
                self.assertEqual(len(attempts), 2)

    def test_get_range_exhausts_attempts_on_persistent_truncation(self):
        def fake_urlopen(request, timeout=None):
            raise http.client.IncompleteRead(b"short", 99)

        client, _ = self._client()
        with mock.patch.object(lakebase_state.urllib.request, "urlopen", fake_urlopen):
            with mock.patch.object(lakebase_state.time, "sleep", lambda _s: None):
                with self.assertRaises(lakebase_state.LakebaseStateError):
                    client.get_range("/Volumes/c/s/v/extract.unl", 0, 4 << 20)


if __name__ == "__main__":
    unittest.main()


class LakebaseStateContractTests(LakeflowContractCase):
    """The contract suite's tests of lakebase_state: run against the in-memory bridge."""

    def test_a_failed_state_operation_rolls_its_transaction_back(self):
        # An error raised after a statement ran (a result that fails to parse, say) left
        # the transaction open, holding its locks, and the next operation's commit
        # committed it; a failure on a live connection left it aborted. The thread that ran
        # the operation rolls it back; a connection lost is reconnected as before.
        class Connection:
            closed = False

            def __init__(self):
                self.rollbacks = 0

            def rollback(self):
                self.rollbacks += 1

        connector = self.connector(FakeBridge())
        with mock.patch.object(
            informix_module, "connection_lost_error_types", return_value=(ConnectionError,)
        ):
            for error in (ValueError("unexpected row"), ConnectionError("serialization")):
                with self.subTest(error=type(error).__name__):
                    connection = connector._lakebase_conn = Connection()

                    def thunk(error=error):
                        raise error

                    with self.assertRaises(type(error)):
                        connector._state_op_with_reconnect(thunk, operation="test")
                    self.assertEqual(connection.rollbacks, 1)

    def test_an_initial_snapshot_replay_in_a_new_update_keeps_the_logged_manifest(self):
        # The first batch of a staged snapshot is replayed after a restart. A replay starts
        # from no offset, so it looks like a fresh read and would clean up the earlier
        # update's state, but Spark goes on from the end it logged, whose pages live there.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 4)]
        pipeline = "11111111-1111-1111-1111-111111111111"

        def connector(update):
            reader = self.connector(bridge, **{"snapshot.page.size": "1"})
            reader.set_registration_scope(f"{pipeline}_@_{update}")
            return reader

        first = connector("22222222-2222-2222-2222-222222222222")
        _, end = first.read_table("app.orders", {}, {})
        self.assertEqual(end["phase"], "snapshot")
        restarted = connector("33333333-3333-3333-3333-333333333333")
        replay_options = {}
        cleanup = informix_module.delete_obsolete_scoped_state_records
        with mock.patch.object(
            informix_module, "delete_obsolete_scoped_state_records", wraps=cleanup
        ) as deletes:
            list(
                informix_module._replay_between_offsets(
                    {},
                    end,
                    lambda offset: restarted.read_table("app.orders", offset, replay_options),
                    replay_options,
                    restarted.options,
                )
            )
            # Every cleanup keeps the scope Spark's logged end names.
            for call in deletes.call_args_list:
                self.assertEqual(call.args[5], end["pipeline_scope"])
            rows, _ = restarted.read_table("app.orders", end, {})

        self.assertEqual([row["id"] for row in rows], [2])

    def test_table_activity_is_rate_limited_and_runs_gc(self):
        pipeline_id = "94368468-bc2d-4797-868d-0cb9e19a5610"
        current = f"{pipeline_id}_@_33333333-3333-4333-8333-333333333333"
        connector = self.connector(FakeBridge())
        connector.set_registration_scope(current)
        table = connector._table("app.orders", {})
        connection = object()
        connector._lakebase_connection = lambda: connection

        with (
            mock.patch.object(informix_module, "touch_table_activity", return_value=True) as touch,
            mock.patch.object(informix_module, "collect_stale_table_state", return_value=0) as gc,
            mock.patch.object(informix_module, "claim_staging_sweep", return_value=False) as sweep,
        ):
            connector._touch_table_state(table)
            connector._touch_table_state(table)

        self.assertEqual(touch.call_count, 1)
        self.assertEqual(gc.call_count, 1)
        self.assertEqual(gc.call_args.args[-2:], (30, 24.0))
        self.assertEqual(sweep.call_count, 1)
        self.assertEqual(sweep.call_args.args[-1], 24 * 3600.0)


class LakebaseStateReconnectTests(unittest.TestCase):
    """A Lakebase (Postgres) state connection reaped while idle is dropped and the
    identical, idempotent state operation reissued on a fresh connection, rather
    than surfacing as a stream failure.

    Regression: production tw305 crash-looped on
    ``psycopg2.OperationalError: SSL SYSCALL error: EOF detected`` from
    ``publish_minimum_lsn_state_record`` -- the connector held its state
    connection idle across a long wait for capacity (``backlog_streak`` 4), the
    server reaped it, psycopg left ``.closed`` False so ``_lakebase_connection``
    handed the dead handle back, and the state path had no reconnect wrapper
    (only the Informix SQLI reads did).
    """

    class _FakeConnLost(Exception):
        """Stands in for psycopg's OperationalError/InterfaceError."""

    def setUp(self):
        self._shared_state = tempfile.TemporaryDirectory()
        self._lakebase = _OfflineLakebase().install(self)

    def tearDown(self):
        self._shared_state.cleanup()

    def _connector(self):
        connector = InformixLakeflowConnect(
            {
                "database": "demo",
                "snapshot.staging.location": self._shared_state.name,
                "lakebase.password": "test-state-password",
                "stream.partitioned": "false",
            }
        )
        connector.set_registration_scope(hashlib.sha256(b"lakebase-reconnect").hexdigest()[:32])
        return _drain_snapshots_inline(_read_cdc_directly(connector))

    def _instrument(self, connector, *, closed_after_drop=True):
        """Wire a counting reset that mimics the real one (drops the handle)."""

        resets = {"n": 0}

        def fake_reset(_owner=None):
            resets["n"] += 1
            connector._lakebase_conn = None

        connector._reset_lakebase_connection = fake_reset
        # The handle the loop inspects after a drop: closed => a genuine reap that
        # is safe to reconnect; open => a live-connection error left as-is.
        connector._lakebase_conn = types.SimpleNamespace(closed=closed_after_drop)
        return resets

    def test_state_op_reconnects_and_retries_after_dropped_connection(self):
        connector = self._connector()
        resets = self._instrument(connector)
        drops = {"n": 0}

        def flaky():
            if drops["n"] < 2:
                drops["n"] += 1
                # A drop leaves the cached handle closed, as psycopg does once a
                # query fails on a reaped socket.
                connector._lakebase_conn = types.SimpleNamespace(closed=True)
                raise self._FakeConnLost("SSL SYSCALL error: EOF detected")
            return "elected"

        with (
            mock.patch.object(
                informix_module,
                "connection_lost_error_types",
                return_value=(self._FakeConnLost,),
            ),
            mock.patch.object(time, "sleep"),
        ):
            result = connector._state_op_with_reconnect(flaky, operation="unit publish")

        self.assertEqual(result, "elected")
        self.assertEqual(drops["n"], 2)  # two reaps absorbed in place
        self.assertEqual(resets["n"], 2)  # one reconnect per reap

    def test_state_op_does_not_retry_a_live_connection_error(self):
        # A failure on a still-open connection (e.g. a serialization conflict,
        # also an OperationalError subclass) is not a drop: propagate at once,
        # never reconnect.
        connector = self._connector()
        resets = self._instrument(connector, closed_after_drop=False)

        def live_error():
            connector._lakebase_conn = types.SimpleNamespace(closed=False)
            raise self._FakeConnLost("could not serialize access")

        with (
            mock.patch.object(
                informix_module,
                "connection_lost_error_types",
                return_value=(self._FakeConnLost,),
            ),
            mock.patch.object(time, "sleep"),
        ):
            with self.assertRaisesRegex(self._FakeConnLost, "serialize"):
                connector._state_op_with_reconnect(live_error, operation="unit publish")
        self.assertEqual(resets["n"], 0, "a live-connection error must not reconnect")

    def test_state_op_raises_after_reconnect_retries_exhausted(self):
        connector = self._connector()
        resets = self._instrument(connector)

        def always_drops():
            connector._lakebase_conn = types.SimpleNamespace(closed=True)
            raise self._FakeConnLost("server closed the connection unexpectedly")

        with (
            mock.patch.object(
                informix_module,
                "connection_lost_error_types",
                return_value=(self._FakeConnLost,),
            ),
            mock.patch.object(time, "sleep"),
        ):
            with self.assertRaisesRegex(self._FakeConnLost, "server closed"):
                connector._state_op_with_reconnect(always_drops, operation="unit publish")
        self.assertEqual(resets["n"], informix_module._LAKEBASE_RECONNECT_MAX_RETRIES)

    def test_state_op_passes_through_when_driver_reports_no_error_types(self):
        # Neither psycopg2 nor psycopg importable => no types to catch => the
        # operation runs once and any error propagates unwrapped.
        connector = self._connector()
        resets = self._instrument(connector)

        with mock.patch.object(informix_module, "connection_lost_error_types", return_value=()):
            self.assertEqual(
                connector._state_op_with_reconnect(lambda: "ok", operation="unit"),
                "ok",
            )
            with self.assertRaises(self._FakeConnLost):
                connector._state_op_with_reconnect(self._raise_conn_lost, operation="unit")
        self.assertEqual(resets["n"], 0)

    def _raise_conn_lost(self):
        raise self._FakeConnLost("boom")

    def test_connection_lost_error_types_are_resolved_from_the_driver(self):
        from databricks.labs.community_connector.sources.informix import lakebase_state

        lakebase_state._CONNECTION_LOST_ERROR_TYPES.clear()
        try:
            types_tuple = lakebase_state.connection_lost_error_types()
        finally:
            lakebase_state._CONNECTION_LOST_ERROR_TYPES.clear()
        self.assertIsInstance(types_tuple, tuple)
        for error_type in types_tuple:
            self.assertTrue(issubclass(error_type, BaseException))
        try:
            import psycopg2  # noqa: PLC0415
        except ImportError:
            self.skipTest("psycopg2 not installed in this environment")
        self.assertIn(psycopg2.OperationalError, types_tuple)
        self.assertIn(psycopg2.InterfaceError, types_tuple)
