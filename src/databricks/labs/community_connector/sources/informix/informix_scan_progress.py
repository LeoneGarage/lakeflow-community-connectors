"""The progress an index-ordered scan records, and how a later attempt or update goes on from it."""

from __future__ import annotations

import contextlib
import json
import logging
import os
import secrets
import time
from typing import Any

from databricks.labs.community_connector.sources.informix.informix_bridge import (
    PurePythonInformixBridge,
)
from databricks.labs.community_connector.sources.informix.informix_options import (
    _PIPELINE_SCOPE,
    COMMIT_TIME,
    _m,
    _scan_pointer_names,
)
from databricks.labs.community_connector.sources.informix.informix_registration import (
    _SCAN_PROGRESS_VERSION,
    _SCAN_RESUME_SECONDS,
    Table,
)
from databricks.labs.community_connector.sources.informix.informix_scan import _NOT_STAGED
from databricks.labs.community_connector.sources.informix.informix_shards import (
    _schema_fingerprint,
)
from databricks.labs.community_connector.sources.informix.informix_transactions import (
    _dropped_mount_error,
    _is_path,
    _remove_tree,
)


class _ScanProgressMixin:
    # Docstring: What an index-ordered snapshot records as it pages (snapshot-scan/), and how a
    # later attempt or update of the pipeline goes on from it.

    def _scan_progress_root(self, table) -> str:
        connection_key, table_key = self._table_state_keys(table)
        return os.path.join(
            self._snapshot_staging_location, connection_key, table_key, "snapshot-scan"
        )

    def _scan_pointer_path(self, table, scope: str) -> str:
        return os.path.join(self._scan_progress_root(table), f"{scope.partition('_@_')[0]}.json")

    def _scan_progress_directory(self, table, scope: str, schema_id: str, boundary: int) -> str:
        return os.path.join(self._scan_progress_root(table), scope, schema_id, str(boundary))

    @staticmethod
    def _read_progress_file(path: str) -> dict[str, Any] | None:
        # A dropped mount is not a missing record: read as one, it discarded a scan's
        # progress or cut its resume short. It goes to the read's mount retry instead.
        try:
            with open(path, encoding="utf-8") as handle:
                value = json.load(handle)
        except (OSError, ValueError) as error:
            if _dropped_mount_error(error) is not None:
                raise
            return None
        return value if isinstance(value, dict) else None

    @staticmethod
    def _progress_file_exists(path: str) -> bool:
        # Not os.path.exists, which reads a dropped mount as a missing file.
        try:
            os.stat(path)
        except FileNotFoundError:
            return False
        return True

    @classmethod
    def _latest_progress_file(cls, directory: str) -> str:
        # Docstring: The file of the last page recorded in ``directory``, else its head.
        #
        # Pages are recorded in order with no gaps, so the last is found by probing: a
        # scan of thousands of pages costs a few dozen lookups on the Volume, not one for
        # every file.

        def page(number: int) -> str:
            return os.path.join(directory, f"{number:08d}.json")

        exists = cls._progress_file_exists
        if not exists(page(0)):
            return os.path.join(directory, "head.json")
        low, high = 0, 1
        while exists(page(high)):
            low, high = high, high * 2
        while high - low > 1:
            middle = (low + high) // 2
            if exists(page(middle)):
                low = middle
            else:
                high = middle
        return page(low)

    @staticmethod
    def _write_progress_file(path: str, value: dict[str, Any]) -> None:
        # Its directory is made when the scan begins: a page then costs a write and a rename.
        candidate = f"{path}.{secrets.token_hex(8)}"
        try:
            with open(candidate, "w", encoding="utf-8") as handle:
                json.dump(value, handle, sort_keys=True)
            os.replace(candidate, path)
        except BaseException:
            # Not left behind: no sweep takes a name the record's own isn't.
            with contextlib.suppress(OSError):
                os.remove(candidate)
            raise

    def _discard_scan_progress(self, table, scope: str, why: str | None = None) -> None:
        # Docstring: Remove the record of the scan under way for this pipeline, with its
        # pages' records, so that no update takes it up.

        path = self._scan_pointer_path(table, scope)
        pointer = self._read_progress_file(path)
        if pointer is None:
            return
        recorded = pointer.get("scope")
        # Missing alone counts as removed: under a dropped mount the record stayed for a
        # later update to take up, so the failure goes to the caller.
        # Only this pipeline's: a corrupt record naming another's took its scan's progress.
        if (
            isinstance(recorded, str)
            and _PIPELINE_SCOPE.fullmatch(recorded) is not None
            and recorded.partition("_@_")[0] == scope.partition("_@_")[0]
        ):
            _remove_tree(os.path.join(self._scan_progress_root(table), recorded))
        with contextlib.suppress(FileNotFoundError):
            os.remove(path)
        if why:
            # 440: Informix snapshot of '{}' discards the index-ordered scan an
            # earlier update of this pipeline began ({}); its staged pages are not
            # used
            logging.getLogger(__name__).info(_m(440, table.exposed_name, why))

    def _adopted_scan_scope(self, table, scope: str, options: dict[str, str]) -> str:
        # Docstring: The scope a snapshot with no checkpoint runs under: that of an earlier
        # update of this pipeline whose index-ordered scan it continues, else its own.
        #
        # Taken only where the scan can go on from what it recorded: under that scope the
        # snapshot reads that update's initialization, which names the table's layout then,
        # so a changed layout failed every restart (316); and a scan that cannot resume
        # (another index, a cursor scan, a byte limit) started again beside the pages that
        # one staged, and on a quiet log at the same boundary met them (218).

        pointer = self._read_progress_file(self._scan_pointer_path(table, scope))
        recorded = None if pointer is None else pointer.get("scope")
        if pointer is None or recorded == scope:
            return scope
        directory = None
        why = None
        if self._update_request is None:
            why = "the pipelines API does not say what this update was started for"
        elif self._update_request != "continue":
            why = "this update is a full refresh"
        elif (
            pointer.get("version") != _SCAN_PROGRESS_VERSION
            or pointer.get("table") != table.native_identity
            # Its names make a path: checked first, the recorded scope among them.
            or _scan_pointer_names(pointer) is None
            or recorded.partition("_@_")[0] != scope.partition("_@_")[0]
        ):
            why = "its record is not one this version reads"
        else:
            try:
                directory = self._scan_progress_directory(
                    table, recorded, str(pointer["schema_id"]), int(pointer["boundary"])
                )
                touched = os.path.getmtime(self._latest_progress_file(directory))
                head = self._read_progress_file(os.path.join(directory, "head.json")) or {}
                initialization = self._read_immutable_head(
                    self._immutable_namespace(table, "initialization", recorded)
                )
                layout = ((initialization or {}).get("schema") or {}).get("fingerprint")
                index = self._scan_index(table, options)
                if layout != _schema_fingerprint(table):
                    why = "the table's columns or options have changed since"
                elif index is None or [head.get("keys"), head.get("descending")] != [
                    list(part) for part in index
                ]:
                    why = "the index it paged by is not the one this snapshot pages by"
                elif self._table_int_option(options, "snapshot.max.bytes", 0, minimum=0):
                    why = "a snapshot with snapshot.max.bytes set does not go on from one"
                elif time.time() - touched > min(
                    _SCAN_RESUME_SECONDS,
                    # Within half the staging retention: the sweep takes pages older than
                    # it, and at one day took those of a scan being taken up.
                    self._snapshot_staging_retention_seconds / 2
                    if self._snapshot_staging_retention_seconds > 0
                    else _SCAN_RESUME_SECONDS,
                ):
                    why = "it was last written to too long ago"
                elif self._bridge.minimum_lsn() > min(
                    int(pointer["initial"]),
                    self._snapshot_restart(table, recorded, int(pointer["boundary"])),
                ):
                    # That update's capture began there, and its changes are read again from
                    # below every transaction open at the boundary (informix_snapshot_restart).
                    why = "the log it began in is no longer kept"
                elif int(pointer["boundary"]) > self._bridge.current_lsn():
                    # Past the log's end: reinitialized since, its positions numbered anew.
                    why = "the log it began in was reinitialized since"
                elif self._scan_pages_missing(
                    table, recorded, str(pointer["schema_id"]), int(pointer["boundary"]), directory
                ):
                    # Taken up, the resume refused it, and the scan began again under that
                    # scope beside the pages left there, which a quiet log's same boundary
                    # met (218).
                    why = "pages it staged are gone"
                elif not (self._recorded_scan_pages(directory) or ((),))[0]:
                    why = "it recorded no page"
            except (KeyError, OSError, TypeError, ValueError) as error:
                # A record gone or malformed. Not another OSError: the check also asks the
                # source (its log minimum, the index) and stats the Volume, and a reset
                # connection or a denied Volume, read as a record that cannot be read, threw
                # the scan's progress away. Those go to the read's retry, as a dropped mount.
                if isinstance(error, OSError) and (
                    _dropped_mount_error(error) is not None
                    or not isinstance(error, FileNotFoundError)
                ):
                    raise
                why = "its record cannot be read"
        if why is None:
            return recorded
        self._discard_scan_progress(table, scope, why)
        return scope

    def _scan_resume_state(self, table, scope, schema_id, high_water, index):
        # Docstring: What an index-ordered scan under ``scope`` has recorded, for the scan to
        # go on from, or None when there is nothing it can go on from.

        pointer = self._read_progress_file(self._scan_pointer_path(table, scope))
        if (
            pointer is None
            or pointer.get("version") != _SCAN_PROGRESS_VERSION
            or pointer.get("scope") != scope
            or pointer.get("schema_id") != schema_id
            or pointer.get("table") != table.native_identity
        ):
            return None
        names = _scan_pointer_names(pointer)
        if names is None:
            return None
        boundary = names[2]
        directory = self._scan_progress_directory(table, scope, schema_id, boundary)
        try:
            head = self._read_progress_file(os.path.join(directory, "head.json")) or {}
            keys, descending = index
            recorded = (
                None
                if (
                    boundary < high_water
                    or head.get("keys") != list(keys)
                    or head.get("descending") != list(descending)
                    # The changes since the snapshot LSN are read again, from its restart:
                    # they must still be there; and the log not reinitialized since, numbered
                    # anew below it.
                    or self._bridge.minimum_lsn() > self._snapshot_restart(table, scope, boundary)
                    or boundary > self._bridge.current_lsn()
                )
                else self._recorded_scan_pages(directory)
            )
        except (KeyError, TypeError, ValueError):
            recorded = None
        if recorded is None or not recorded[0]:
            # Refused (another index, a corrupt head, the log gone; or begun and no page
            # recorded, the scan given way to a plain snapshot or failed before its first):
            # its records and pages go with it. Left, the next scan at the same boundary
            # (a quiet log) met them: the pages conflicted (218), and the records, beside
            # another attempt's pages, were taken for their own.
            self._refuse_scan_progress(table, scope, schema_id, boundary, directory)
            return None
        pages, staged, rows = recorded
        # A page staged after the last one recorded is read again: its file gives way, and
        # so do any after it, or staging that page again conflicted with what was there.
        runs = os.path.join(
            self._snapshot_stage_namespace(table, scope, schema_id), "runs", str(boundary)
        )
        try:
            names = os.listdir(runs)
        except FileNotFoundError:
            names = []
        # And every page the records name is there: a keyless table's serve never opens its
        # first and last pages, so it published a manifest of pages that were gone (221).
        # Else the scan begins again, and the pages left give way as well.
        missing = self._scan_pages_missing(table, scope, schema_id, boundary, staged=staged)
        for name in names:
            if (
                name.startswith("page-")
                and name[5:].isascii()
                and name[5:].isdigit()
                and (missing or int(name[5:]) >= staged)
            ):
                # Not shutil.rmtree ignoring errors, which left the page on a dropped mount,
                # and staging it again then conflicted (218): the mount retry takes it.
                with contextlib.suppress(FileNotFoundError):
                    PurePythonInformixBridge._remove_connection_slot_tree(os.path.join(runs, name))
        if missing:
            _remove_tree(directory)
            return None
        # 439: Informix snapshot of '{}' continues the index-ordered scan an earlier
        # update of this pipeline began: {} staged pages with {} rows are kept
        logging.getLogger(__name__).info(_m(439, table.exposed_name, staged, rows))
        return {
            "boundary": boundary,
            "commit_time": head.get("commit_time"),
            "pages": pages,
            "staged": staged,
            "rows": rows,
        }

    def _refuse_scan_progress(self, table, scope, schema_id, boundary, directory) -> None:
        # Docstring: Remove a refused scan's records and the pages it staged at ``boundary``.
        # A dropped mount raises, for the read's retry: kept, they met the next scan.

        runs = os.path.join(
            self._snapshot_stage_namespace(table, scope, schema_id), "runs", str(boundary)
        )
        try:
            names = os.listdir(runs)
        except FileNotFoundError:
            names = []
        for name in names:
            if name.startswith("page-"):
                with contextlib.suppress(FileNotFoundError):
                    PurePythonInformixBridge._remove_connection_slot_tree(os.path.join(runs, name))
        _remove_tree(directory)

    def _recorded_scan_pages(self, directory: str) -> tuple[list, int, int] | None:
        # Docstring: The page notes a scan's progress ``directory`` holds, how many name a
        # staged page, and their rows; None when the notes skip a page.

        pages: list = []
        staged = rows = 0
        while True:
            entry = self._read_progress_file(os.path.join(directory, f"{len(pages):08d}.json"))
            if entry is None:
                return pages, staged, rows
            if entry["index"] is not None:
                if int(entry["index"]) != staged:
                    return None
                staged += 1
            rows += int(entry["rows"])
            pages.append(entry)
            if entry["bound"] is None:
                return pages, staged, rows

    def _scan_pages_missing(self, table, scope, schema_id, boundary, directory=None, staged=None):
        # Docstring: Whether a page a scan's notes (in ``directory``, or ``staged`` of them)
        # say it staged at ``boundary`` is gone.

        if staged is None:
            recorded = self._recorded_scan_pages(directory)
            if recorded is None:
                return True
            staged = recorded[1]
        runs = os.path.join(
            self._snapshot_stage_namespace(table, scope, schema_id), "runs", str(boundary)
        )
        return any(
            not _is_path(os.path.join(runs, f"page-{index:08d}", "data.json.gz"))
            for index in range(staged)
        )

    def _staged_page_commit_time(
        self, table: Table, pipeline_scope: str, schema_id: str, snapshot_lsn: int
    ) -> Any:
        # Docstring: The commit time (epoch seconds, or None) of the rows page 0 at this
        # snapshot holds, staged by an earlier attempt, or _NOT_STAGED where none is there.

        page = os.path.join(
            self._snapshot_stage_namespace(table, pipeline_scope, schema_id),
            "runs",
            str(snapshot_lsn),
            "page-00000000",
            "data.json.gz",
        )
        if not _is_path(page):
            return _NOT_STAGED
        # The first row alone: read whole, the page was parsed, written out again for its
        # digest and every row decoded, for one value, up to 256 MiB on a 1 GB worker.
        _header, rows = self._stream_staged_page(table, pipeline_scope, schema_id, snapshot_lsn, 0)
        first = next(iter(rows), None)
        value = first.get(COMMIT_TIME) if first else None
        return None if value is None else int(value.timestamp())

    def _scan_progress_writer(self, table, scope, schema_id, index, commit_time, initial):
        # Docstring: ``(begin, page)``: record that a scan under ``scope`` began at a
        # snapshot LSN, and each page it has read. A failure to record costs the scan
        # nothing but its restart point, and is reported once.

        keys, descending = index
        failed = []

        def record(path, value):
            if failed:
                return
            try:
                self._write_progress_file(path, value)
            except OSError as error:
                failed.append(error)
                # 441: Cannot record the progress of the index-ordered snapshot of
                # '{}' ({}); a restart reads the table from its first row again
                logging.getLogger(__name__).warning(_m(441, table.exposed_name, error))

        def begin(boundary: int) -> None:
            directory = self._scan_progress_directory(table, scope, schema_id, boundary)
            # Not taken for a scan recording no progress: the records left, beside this
            # scan's pages (staged over REST, the mount down), a resume took for its own.
            # Raised, a dropped mount goes to the read's retry.
            _remove_tree(directory)
            try:
                os.makedirs(directory, mode=0o700, exist_ok=True)
            except OSError:
                pass  # the write below reports it
            record(
                os.path.join(directory, "head.json"),
                {
                    "commit_time": commit_time,
                    "descending": list(descending),
                    "keys": list(keys),
                    "table": table.native_identity,
                },
            )
            record(
                self._scan_pointer_path(table, scope),
                {
                    "boundary": boundary,
                    "initial": initial,
                    "schema_id": schema_id,
                    "scope": scope,
                    "table": table.native_identity,
                    "version": _SCAN_PROGRESS_VERSION,
                },
            )

        def page(boundary: int, position: int, entry: dict[str, Any]) -> None:
            directory = self._scan_progress_directory(table, scope, schema_id, boundary)
            record(os.path.join(directory, f"{position:08d}.json"), entry)

        return begin, page
