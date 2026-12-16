"""Spilled CDC transactions: the writer that pages a large open transaction out to the staging
Volume, and the Lakebase records that say when every channel is past a run, so its pages go.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import math
import os
import time
import types
from typing import Any, Sequence

from databricks.labs.community_connector.sources.informix.cdc_protocol import (
    DEFERRED_ROW,
    decode_deferred,
)
from databricks.labs.community_connector.sources.informix.informix_bridge import (
    PurePythonInformixBridge,
)
from databricks.labs.community_connector.sources.informix.informix_keys import _null_byte_mode
from databricks.labs.community_connector.sources.informix.informix_options import (
    _CDC_SPILL_LIST_SECONDS,
    _CDC_SPILL_PAGE_RECORDS,
    _CDC_SPILL_RECORD_TYPE,
    _CDC_SPILL_RECORDS_OPTION,
    _CDC_SPILL_SCHEMA,
    _DEFAULT_CDC_SPILL_RECORDS,
    _PIPELINE_SCOPE,
    _SPILL_RUN_NAME,
    _m,
)
from databricks.labs.community_connector.sources.informix.informix_registration import (
    SharedStateAccessUnavailable,
    Table,
)
from databricks.labs.community_connector.sources.informix.informix_transactions import (
    CommittedTransaction,
    _is_path,
)
from databricks.labs.community_connector.sources.informix.lakebase_state import (
    delete_spill_run,
    list_spill_runs,
    merge_spill_run,
    publish_state_record,
    read_state_record,
    reset_spill_runs,
)

# Added to how long ago a read began where its spilled-run marks are checked against a
# reset (_settle_spilled_runs).
_SPILL_RESET_MARGIN_SECONDS = 10.0


def _spill_scope(scope: Any) -> str | None:
    # Docstring: The scope spilled pages are named under, or None without a valid scope.
    #
    # The pipeline's, not the update's: a later update reading a transaction again finds the
    # pages and the Lakebase record an earlier one left, so a cancelled update leaves no copy
    # behind. A scope outside a pipeline (random per registration) stays as it is.

    if not isinstance(scope, str) or _PIPELINE_SCOPE.fullmatch(scope) is None:
        return None
    pipeline, separator, _update = scope.partition("_@_")
    return pipeline.replace("-", "") if separator else scope


def _spill_run(layout: str, begin: int, tx_id: int, record: dict[str, Any]) -> str:
    # Docstring: A run's name: its table's capture layout, its transaction's BEGIN LSN and ID,
    # and a digest of the table's first change in it. A reinitialized log reuses positions, so
    # the digest keeps a later transaction from taking an earlier one's pages or record.

    first = json.dumps(
        [record.get("lsn"), record.get("op"), record.get("row")], sort_keys=True, default=str
    )
    return f"{layout}-{begin}-{tx_id}-{hashlib.sha256(first.encode()).hexdigest()[:12]}"


def _spill_bytes(record: dict[str, Any]) -> int:
    # Docstring: A change's weight on its page: wide text or byte columns end a page early,
    # well inside the staged-page bound.

    return 64 + sum(
        len(value) if isinstance(value, (str, bytes, bytearray)) else 16
        for value in (record.get("row") or {}).values()
    )


def _spill_run_consumed(record: dict[str, Any]) -> bool:
    # Docstring: Whether every channel a run's record requires has committed past it.

    required, done = record.get("required"), record.get("done") or {}
    return isinstance(required, list) and bool(required) and all(done.get(c) for c in required)


class _CdcSpill:
    # Docstring: One poll's writer for open transactions that outgrow cdc.spill.records.
    #
    # Once an open transaction holds more changes than ``threshold``, those changes and
    # every later one go to staged pages of up to _CDC_SPILL_PAGE_RECORDS, a run per table,
    # instead of the poll's records. A page never ends between an UPDATE's before- and
    # after-image, so each page shapes on its own. At COMMIT the transaction gets one
    # SPILLED record per table naming its run, which the transaction buffer keeps in place
    # of the changes; a ROLLBACK deletes the runs. A DISCARD (rollback to a savepoint) drops
    # the changes it covers still in memory and records the LSN range for the pages, which
    # readers skip. A table's run is named by its capture layout, the BEGIN LSN, the
    # transaction and its first change (see _spill_run), so a poll that reads the
    # transaction again, the other channel's, or a later update's, names the same pages.

    def __init__(
        self, threshold, write, delete, layouts, scope, natives, commit=None, consumed=None
    ) -> None:
        self.threshold = threshold
        self._write = write  # (native identity, table, run, page index, records)
        self._delete = delete  # (native identity, run)
        self._commit = commit  # (native identity, run, commit LSN), or None
        # (native identity, run): whether every channel is past the run already, or None.
        self._consumed = consumed
        # Decodes a change's values left undecoded (decode_frame's defer_rows) in place; the
        # poll sets its own, which names the frame a failure is in.
        self.decode = decode_deferred
        self._layouts = layouts  # logical identity -> capture layout hash
        self._scope = scope
        self._natives = natives  # logical identity -> native identity
        self._open: dict[int, tuple[int, dict[str, dict[str, Any]]]] = {}

    def holds(self, tx_id: int) -> bool:
        return tx_id in self._open

    def start(self, tx_id: int, begin_lsn: int, records: list[dict[str, Any]]) -> dict[str, int]:
        # Docstring: Start spilling a transaction with the changes it holds; return the tables
        # with a change left, each at the earliest.

        self._open[tx_id] = (begin_lsn, {})
        # In order, a DISCARD where it came: a run's pages are its table's changes paged
        # alike in every poll and channel that spills the transaction, wherever each began
        # to, as the other channel's pages are kept, not written again. Rolled-back
        # changes left out before paging gave one run two layouts, and a channel read the
        # other's pages without the rollback (a run left with no change is deleted).
        for record in records:
            if record["op"] == "DISCARD":
                self.discard(tx_id, int(record["lsn"]))
            else:
                self.add(record)
        return {t: p["live"] for t, p in self._open[tx_id][1].items() if p["live"] is not None}

    def add(self, record: dict[str, Any]) -> bool:
        # Docstring: Add one change; return whether it is its table's earliest left, so its
        # run's first or the first after rollbacks took back the rest.

        tx_id = int(record.get("tx_id") or 0)
        begin, parts = self._open[tx_id]
        table = str(record.get("table") or "")
        part = parts.get(table)
        if part is None:
            # Named by its first change's values, so those are decoded whatever comes next.
            self.decode(record)
            run = _spill_run(self._layouts.get(table, ""), begin, tx_id, record)
            native = self._natives.get(table, table)
            part = parts[table] = {
                "run": run,
                "pages": 0,
                "rows": [],
                "bytes": 0,
                # The earliest change no rollback has taken back, or None.
                "live": None,
                "last": 0,
                "discarded": [],
                "ops": set(),
                # Every channel is past the run (a poll reading the transaction again): the
                # writer writes none of its pages, which no batch reads, so its changes'
                # values are not decoded.
                "consumed": self._consumed is not None and self._consumed(native, run),
            }
        elif not part["consumed"]:
            self.decode(record)
        # A capture label is the table's place in one shard's capture list: the other
        # channel's shard can list it elsewhere, and both write the same pages. A TRUNCATE's
        # user_id is its label too: its header carries the label where a change's carries
        # the user.
        dropped = ("label", "capture_label", "user_id" if record["op"] == "TRUNCATE" else "")
        if part["consumed"]:
            # Never written, it keeps each change without its values only to count its pages
            # and take back what rollbacks do, as a run written does.
            dropped = (*dropped, DEFERRED_ROW)
        part["rows"].append({key: value for key, value in record.items() if key not in dropped})
        part["ops"].add(record["op"])
        part["last"] = int(record["lsn"])
        began = part["live"] is None
        if began:
            part["live"] = part["last"]
        part["bytes"] += _spill_bytes(record)
        if record["op"] != "BEFORE_UPDATE" and (
            len(part["rows"]) >= _CDC_SPILL_PAGE_RECORDS or part["bytes"] >= 32 << 20
        ):
            self._flush(table, part)
        return began

    def _flush(self, table: str, part: dict[str, Any]) -> None:
        native = self._natives.get(table, table)
        self._write(native, table, part["run"], part["pages"], part["rows"])
        part["pages"] += 1
        part["rows"] = []
        part["bytes"] = 0

    def discard(self, tx_id: int, lsn: int) -> None:
        for part in self._open[tx_id][1].values():
            part["rows"] = [record for record in part["rows"] if int(record["lsn"]) < lsn]
            # Of what is left: the taken back ended a page early, and named operations, a
            # DELETE's, that a channel then read the pages for.
            part["bytes"] = sum(map(_spill_bytes, part["rows"]))
            if not part["pages"]:
                part["ops"] = {record["op"] for record in part["rows"]}
            if part["pages"] and part["last"] >= lsn:
                part["discarded"].append([lsn, part["last"]])
            # A rollback takes back everything from its savepoint on, and changes come in
            # LSN order: one at or before the earliest left leaves none.
            if part["live"] is not None and part["live"] >= lsn:
                part["live"] = None

    def drop(self, tx_id: int) -> None:
        _begin, parts = self._open.pop(tx_id)
        for table, part in parts.items():
            if part["pages"]:
                self._delete(self._natives.get(table, table), part["run"])

    def finish(self, tx_id: int, commit_lsn: int | None = None) -> list[dict[str, Any]]:
        # Docstring: The SPILLED records of a transaction at its COMMIT (``commit_lsn``), which
        # each run's record also learns.

        _begin, parts = self._open.pop(tx_id)
        spilled = []
        for table, part in parts.items():
            native = self._natives.get(table, table)
            if part["live"] is None:
                # Rollbacks to savepoints took back every change of the run, in one or in
                # several: named, a table with none failed an index-ordered scan's stream.
                if part["pages"]:
                    self._delete(native, part["run"])
                continue
            if part["rows"]:
                self._flush(table, part)
            if part["pages"]:
                # A consumed run's commit is recorded already, and its pages gone.
                if self._commit is not None and commit_lsn is not None and not part["consumed"]:
                    self._commit(native, part["run"], commit_lsn)
                spilled.append(
                    {
                        "op": "SPILLED",
                        "tx_id": tx_id,
                        "lsn": part["last"],
                        "table": table,
                        "native_identity": native,
                        "pipeline_scope": self._scope,
                        "run": part["run"],
                        "pages": part["pages"],
                        "discarded": part["discarded"],
                        "ops": sorted(part["ops"]),
                    }
                )
        return spilled


class _SpillMixin:
    # Docstring: Spilled CDC runs: the poll's spill writer, the runs' Lakebase records, and
    # settling and deleting a run once every channel has committed past it.

    def _cdc_spill(self, captures: Sequence[dict[str, Any]]) -> _CdcSpill | None:
        # Docstring: The spill writer for one poll over ``captures``, or None when
        # cdc.spill.records is 0. Pages go to the staging Volume under the pipeline's spill
        # scope (see _spill_scope), in a "cdc-spill" stage the stale-stage sweep also clears.

        threshold = int(self.options.get(_CDC_SPILL_RECORDS_OPTION, _DEFAULT_CDC_SPILL_RECORDS))
        scope = _spill_scope(getattr(self, "_registration_scope", None))
        if (
            threshold <= 0
            or not getattr(self, "_snapshot_staging_location", None)
            # A reader without a scope can't name pages another process finds: it keeps
            # every transaction in memory instead of failing the read.
            or scope is None
        ):
            return None
        natives = {str(c["logical_identity"]): str(c["identity"]) for c in captures}
        # Each table's run is named by its own capture, so the upsert and delete channels,
        # whose shards capture different sets of tables, name the same pages.
        # And by string.null.byte, applied before a change is spilled: a restart under
        # another one took up the pages of the first.
        null_byte = _null_byte_mode(self.options)
        layouts = {
            str(c["logical_identity"]): hashlib.sha256(
                json.dumps([c, null_byte], sort_keys=True, default=str).encode("utf-8")
            ).hexdigest()[:12]
            for c in captures
        }
        # Whether each run this poll writes is consumed already, asked once per run.
        consumed: dict[str, bool] = {}

        def write(native: str, name: str, run: str, page_index: int, records: list) -> None:
            target = types.SimpleNamespace(
                native_identity=native, exposed_name=name, primary_keys=()
            )
            self._maybe_sweep_stale_snapshot_stages(target)
            if run not in consumed:
                # A poll writes a run from its first page, whose first record is the
                # table's first change in the transaction.
                first = records[0]["lsn"] if page_index == 0 and records else None
                consumed[run] = self._register_spill_run(native, scope, run, first)
            if consumed[run]:
                # Every channel has committed past this transaction, so no batch reads these
                # pages: a poll that reads it again (a shard reading below it for another
                # table) writes none.
                return
            # The upsert and delete channels read the same transaction under the same
            # capture and scope, so they name the same pages with the same contents: a page
            # the other channel has written already is kept, not encoded and written again.
            # Both are written atomically, so one that exists is whole.
            namespace = self._snapshot_stage_namespace_for(native, scope, _CDC_SPILL_SCHEMA)
            page = f"page-{page_index:08d}"
            try:
                if _is_path(os.path.join(namespace, "runs", run, page, "data.json.gz")):
                    return
            except OSError:
                # Written over REST, the page needs no mount, which only says whether it
                # is there already: a dropped one failed the shard's poll. It is written
                # again, with the same contents.
                if self._staging_transport() is None:
                    raise
            self._publish_snapshot_stage_page(
                target, scope, _CDC_SPILL_SCHEMA, run, page_index, records, None
            )

        def delete(native: str, run: str) -> None:
            # A rolled-back transaction: its pages and its record go.
            path = os.path.join(
                self._snapshot_stage_namespace_for(native, scope, _CDC_SPILL_SCHEMA), "runs", run
            )
            # The removal's directory opens raise SharedStateAccessUnavailable once their
            # retries of a denied or dropped Volume run out.
            with contextlib.suppress(OSError, SharedStateAccessUnavailable):
                PurePythonInformixBridge._remove_connection_slot_tree(path)
            key = self._spill_run_key(native, scope, run)
            self._spill_run_state(
                run,
                lambda: delete_spill_run(
                    self._lakebase_connection(), self._lakebase_state_namespace(), key
                ),
            )

        def commit(native: str, run: str, commit_lsn: int) -> None:
            # The commit LSN finishes the run for each channel whose checkpoint reaches it.
            record = {**self._spill_run_record(native, scope, run), "commit_lsn": str(commit_lsn)}
            key = self._spill_run_key(native, scope, run)
            merged = self._spill_run_state(
                run,
                lambda: merge_spill_run(
                    self._lakebase_connection(), self._lakebase_state_namespace(), key, record
                ),
            )
            if merged is not None and _spill_run_consumed(merged):
                # The last channel finished the run while this poll wrote it (it asked at
                # its first page), so the pages written since have no reader.
                path = os.path.join(
                    self._snapshot_stage_namespace_for(native, scope, _CDC_SPILL_SCHEMA),
                    "runs",
                    run,
                )
                self._snapshot_cleanup_executor().submit(self._delete_spill_pages, path, key)

        def finished(native: str, run: str) -> bool:
            # Whether every channel is past the run already, read when a poll starts it: a
            # poll reading the transaction again then decodes none of its changes (see
            # _CdcSpill.add), and writes none of its pages, as consumed holds it from here.
            # Read only, so a run that is not is recorded at its first page, as ever;
            # unreadable, it is not.
            key = self._spill_run_key(native, scope, run)
            record = self._spill_run_state(
                run,
                lambda: read_state_record(
                    self._lakebase_connection(), self._lakebase_state_namespace(), key
                ),
            )
            if record is not None and _spill_run_consumed(record):
                consumed[run] = True
            return consumed.get(run) is True

        return _CdcSpill(
            threshold, write, delete, layouts, scope, natives, commit, consumed=finished
        )

    def _reset_spilled_runs(self, table: Table, channels: list[str], start_lsn: int) -> None:
        # Docstring: Before ``channels`` read the table again from ``start_lsn``: its spilled
        # runs above it are not finished for them (see reset_spill_runs), so a poll writes
        # their pages again.

        scope = _spill_scope(getattr(self, "_registration_scope", None))
        if scope is None or not getattr(self, "_snapshot_staging_location", None):
            return
        native = table.native_identity
        self._state(
            reset_spill_runs,
            self._lakebase_state_namespace(),
            "/".join((*self._table_state_keys_for(native), _CDC_SPILL_SCHEMA, scope)),
            channels,
            start_lsn,
            operation="spilled-run reset",
        )
        # This process's own pending runs go with them, listed again at the next settlement.
        for channel in channels:
            self._spill_runs.pop((native, channel), None)
            self._spill_runs_listed.pop((native, channel), None)

    def _spill_run_key(self, native_identity: str, scope: str, run: str) -> str:
        # Docstring: A run's Lakebase record key, under its table's state prefix so the
        # table-state GC removes it with the table.

        return "/".join(
            (*self._table_state_keys_for(native_identity), _CDC_SPILL_SCHEMA, scope, run)
        )

    @staticmethod
    def _spill_run_record(native_identity: str, scope: str, run: str) -> dict[str, Any]:
        return {
            "format_version": 1,
            "table": native_identity,
            "spill_scope": scope,
            "run": run,
            "begin_lsn": run.split("-")[1],
            "done": {},
        }

    def _spill_run_state(self, run: str, thunk):
        # Docstring: One Lakebase update of a run's record, or None when it fails.
        #
        # Best-effort: without the record the pages are written all the same, and only their
        # cleanup falls to the retention sweep.

        try:
            return self._state_op_with_reconnect(thunk, operation="spilled-run record")
        except Exception:  # pylint: disable=broad-except
            # 429: Cannot update spilled CDC run {} in Lakebase; its pages are left for the
            # retention sweep
            logging.getLogger(__name__).warning(_m(429, run), exc_info=True)
            return None

    def _register_spill_run(self, native_identity: str, scope: str, run: str, first=None) -> bool:
        # Docstring: Record a run a poll writes in Lakebase, with the LSN of its first change
        # when known; report whether it is consumed.

        record = self._spill_run_record(native_identity, scope, run)
        if first is not None:
            record["first_lsn"] = str(first)
        key = self._spill_run_key(native_identity, scope, run)
        elected = self._spill_run_state(
            run,
            lambda: publish_state_record(
                self._lakebase_connection(),
                self._lakebase_state_namespace(),
                key,
                record,
                record_type=_CDC_SPILL_RECORD_TYPE,
            ),
        )
        return elected is not None and _spill_run_consumed(elected)

    def _note_spilled_runs(self, spilled, tx: CommittedTransaction, deletes: bool) -> None:
        # Docstring: Remember the runs of a spilled transaction this channel serves, by commit.

        channel = "delete" if deletes else "upsert"
        for part in spilled:
            runs = self._spill_runs.setdefault((str(part["native_identity"]), channel), {})
            entry = (str(part["pipeline_scope"]), tx.begin_lsn, tx.commit_lsn, None)
            runs[str(part["run"])] = entry

    # pylint: disable-next=too-many-locals
    def _settle_spilled_runs(
        self, table: Table, checkpoint: dict, options, deletes: bool, current_lsn=None
    ) -> None:
        # Docstring: Mark the spilled runs this channel has committed past, in Lakebase, and
        # delete the pages of each run whose last channel this is.
        #
        # Spark gives a reader only a start it has committed, and _recover never serves a
        # transaction at or below it, so a run is finished for this channel once the start's
        # commit LSN reaches its transaction's commit: the commit of a run this reader served,
        # or the commit LSN a poll recorded at the COMMIT. The restart LSN proves nothing, past
        # the BEGIN or the first change alike: Informix hands a channel a transaction whose
        # BEGIN is below it when the first captured change came later, and a stream started at
        # a snapshot or delete-bootstrap boundary restarts at the boundary while a shared shard
        # reading from below it still hands over a transaction open across it. So a run no
        # poll saw commit (an update stopped inside it) waits for a later COMMIT or ROLLBACK,
        # or for its record to expire, unless its first change names a logical log ahead of
        # the source's current one: the source reinitialized its log, and every checkpoint
        # from before that fails (error 284). ``current_lsn`` samples that position, and is
        # called only after a listing, so after every listed record existed: an earlier
        # sample can name an older log than a live run's first change. A read served from a
        # shard view passes none, since the view's position predates the read that published
        # it, so there such a run waits for a direct read or its expiry. Runs are listed from
        # Lakebase at the first read and every _CDC_SPILL_LIST_SECONDS, which also expires the
        # table's old records of every pipeline, their stale pages with them, so a channel that
        # read a transaction in memory finishes the other shard's run too. Not called on a replay,
        # whose later polls start at positions Spark has not committed. The table's channels
        # are the upsert one and, unless it is append-only, the delete one: the connector
        # already serves one of each per table per pipeline.

        scope = _spill_scope(getattr(self, "_registration_scope", None))
        if scope is None or not getattr(self, "_snapshot_staging_location", None):
            return
        native = table.native_identity
        channel = "delete" if deletes else "upsert"
        pending = self._spill_runs.setdefault((native, channel), {})
        now = time.monotonic()
        due = now - self._spill_runs_listed.get((native, channel), -math.inf)
        due = due >= _CDC_SPILL_LIST_SECONDS
        if not due and not pending:
            return
        namespace = self._lakebase_state_namespace()
        # Set while the sampler runs: it is an Informix query, so its errors (a lost capacity
        # lease included) go to the read like any bridge call's, not to the Lakebase handler.
        sampling = False
        try:
            if due:
                prefix = "/".join((*self._table_state_keys_for(native), _CDC_SPILL_SCHEMA))
                retention = self._snapshot_staging_retention_seconds
                listed, expired = self._state(
                    list_spill_runs,
                    namespace,
                    prefix,
                    scope,
                    channel,
                    retention,
                    operation="spilled-run listing",
                )
                self._spill_runs_listed[(native, channel)] = now
                for record in expired:
                    # Only a record of this table, with a scope and run of the shapes the
                    # connector writes, names pages to delete.
                    run_scope, run = str(record.get("spill_scope")), str(record.get("run"))
                    if (
                        record.get("table") == native
                        and _PIPELINE_SCOPE.fullmatch(run_scope)
                        and _SPILL_RUN_NAME.fullmatch(run)
                    ):
                        path = os.path.join(
                            self._snapshot_stage_namespace_for(
                                native, run_scope, _CDC_SPILL_SCHEMA
                            ),
                            "runs",
                            run,
                        )
                        self._snapshot_cleanup_executor().submit(
                            self._remove_stale_stage_run, path, time.time() - retention
                        )
                runs = {
                    str(record["run"]): (
                        scope,
                        int(record["begin_lsn"]),
                        int(record["commit_lsn"]) if record.get("commit_lsn") else None,
                        int(record["first_lsn"]) if record.get("first_lsn") else None,
                    )
                    for record in listed
                    if _SPILL_RUN_NAME.fullmatch(str(record.get("run")))
                }
                for run, entry in list(pending.items()):
                    # A listed run gone since (rolled back, finished, expired) is dropped; a
                    # served one keeps the commit it was served with.
                    if entry[2] is None and run not in runs:
                        del pending[run]
                for run, entry in runs.items():
                    if run not in pending or pending[run][2] is None:
                        pending[run] = entry
            commit = int(checkpoint["commit_lsn"])
            log = None
            if (
                due
                and current_lsn is not None
                and any(entry[2] is None and entry[3] is not None for entry in pending.values())
            ):
                sampling = True
                log = int(current_lsn()) >> 32
                sampling = False
            finished = [
                (run, entry)
                for run, entry in pending.items()
                if (entry[2] is not None and entry[2] <= commit)
                or (entry[2] is None and None not in (entry[3], log) and entry[3] >> 32 > log)
            ]
            if not finished:
                return
            required = (
                ["upsert"] if self._append_only_table(table, options) else ["upsert", "delete"]
            )
            for run, (run_scope, _begin, commit_lsn, _first) in finished:
                record = {
                    **self._spill_run_record(native, run_scope, run),
                    "done": {channel: True},
                    "required": required,
                }
                if commit_lsn is not None:
                    # The commit this channel knows, served or listed: the poll's own write
                    # of it is best-effort, and a channel that never served the run (a
                    # reader started since) finishes it by the record's commit alone.
                    record["commit_lsn"] = str(commit_lsn)
                key = self._spill_run_key(native, run_scope, run)
                marked = self._state(
                    self._merge_spill_mark,
                    namespace,
                    key,
                    record,
                    operation="spilled-run settlement",
                )
                del pending[run]
                if _spill_run_consumed(marked):
                    path = os.path.join(
                        self._snapshot_stage_namespace_for(native, run_scope, _CDC_SPILL_SCHEMA),
                        "runs",
                        run,
                    )
                    self._snapshot_cleanup_executor().submit(self._delete_spill_pages, path, key)
        except Exception:  # pylint: disable=broad-except
            if sampling:
                raise
            # 430: Cannot update the spilled CDC runs of '{}' in Lakebase; trying again on the
            # next batch
            logging.getLogger(__name__).warning(_m(430, table.exposed_name), exc_info=True)

    def _merge_spill_mark(self, connection, namespace: str, key: str, record: dict) -> dict:
        # Docstring: merge_spill_run with the read's age taken as the statement goes out, on
        # each attempt: taken once before the runs were marked, it went stale as they were (a
        # slow mark, a reconnect's backoff) and told Lakebase the read began later than it
        # did, so a reset since then no longer refused the mark.

        return merge_spill_run(connection, namespace, key, record, self._spill_mark_since())

    def _spill_mark_since(self) -> float:
        # Docstring: How many seconds ago this read began, before it chose where to read from
        # (_marks_read_start), plus a margin for the statement's own way to Lakebase.
        #
        # A channel taken off a run since (_reset_spilled_runs, a new snapshot below this
        # read's checkpoint) is not marked done again from that checkpoint (_MERGE_SPILL_RUN).
        # Read on from it, it put the mark back; the run's pages went once the other channel
        # finished, and the read that started again below the run found none (221). A mark
        # refused waits for a later read.

        started = getattr(self._call_state(), "read_started", None)
        elapsed = time.monotonic() - started if started is not None else 0.0
        return _SPILL_RESET_MARGIN_SECONDS + elapsed

    def _delete_spill_pages(self, path: str, key: str | None = None) -> None:
        # Docstring: Delete a consumed run's pages, then the run once nothing else is in it.
        #
        # A candidate page another writer is still renaming into place keeps the run, for
        # the retention sweep. With the run's record ``key``, each page goes only while the
        # record still says every channel finished the run: queued on the cleanup pool
        # behind other work, the delete ran after a reset had taken the run off a channel
        # (_reset_spilled_runs) and a poll had found the pages there and written none, and
        # the read of the run found none (221). A run that is not, or whose record can't be
        # read, keeps its pages for the retention sweep. The record is read on a connection
        # of the delete's own: the pool's thread is not the read's, and a psycopg connection
        # can't be shared between threads.

        try:
            names = sorted(os.listdir(path))
        except OSError:
            return
        connection, namespace = None, ""
        try:
            if key is not None:
                state = getattr(self, "_lakebase_state", None)
                if state is None:
                    return
                connection = state.connect()
                namespace = self._lakebase_state_namespace()
            for name in names:
                if not name.startswith("page-"):
                    continue
                if connection is not None:
                    record = read_state_record(connection, namespace, key)
                    if record is None or not _spill_run_consumed(record):
                        return
                self._delete_snapshot_page(os.path.join(path, name))
        except Exception:  # pylint: disable=broad-except
            return
        finally:
            if connection is not None:
                with contextlib.suppress(Exception):
                    connection.close()
        with contextlib.suppress(OSError):
            os.rmdir(path)
