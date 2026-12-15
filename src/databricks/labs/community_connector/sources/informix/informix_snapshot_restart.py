"""Where the stream from a snapshot restarts: below every transaction open at its boundary."""

from __future__ import annotations

import logging
import time
from typing import Any

from databricks.labs.community_connector.sources.informix.informix_offsets import (
    InformixError,
    _m,
)
from databricks.labs.community_connector.sources.informix.informix_unload import _offset

# A snapshot's boundary is the log position its rows are as of: the stream goes on with the
# transactions that commit after it. Informix CDC hands a session only the transactions that
# begin at or after the position it starts at, so one open across the boundary, begun before
# it and writing the table after it, reached neither the snapshot nor a stream started at the
# boundary: lost, with nothing to show it (seen 2026-12-15 on tw221d with the concurrent
# workload). The offset a snapshot hands over to the stream keeps the boundary as the commit
# it goes on from, which _recover leaves out what the snapshot holds by, and restarts, as its
# begin_lsn, at or below the BEGIN of every transaction open when the boundary was taken: a
# frontier sample's safe_lsn, sampled just before it. The restart is recorded once per
# snapshot, under the update scope that took it (LSNs come back after a log is
# reinitialized), the first record winning, for every offset built from that boundary later:
# the snapshot's own, a replay's, and the delete channel's seeds, in later updates too. The
# scope is the record's "snapshot_scope", as the delete floor's is: a record with a "scope"
# goes with its update's cleanup.
#
# An extract's boundary (snapshot.source) supplied by the operator was taken when the extract
# was: no sample now can vouch for what was open then, so the stream from it starts at the
# boundary. A boundary the connector pins itself for an extract restarts as a snapshot's.
_RECORD_TYPE = "snapshot-restart"


class _SnapshotRestartMixin:
    def _frontier_restart(self) -> int | None:
        # Docstring: A frontier sample's safe_lsn taken now: at or below the BEGIN of every
        # transaction open at a boundary taken after it. None for a bridge that takes none.

        sample = getattr(self._bridge, "frontier_floor", None)
        return None if sample is None else int(sample())

    def _record_snapshot_restart(
        self, table, scope: str, boundary: int, restart: int | None
    ) -> int:
        # Docstring: Record and return where the stream from a snapshot at ``boundary``,
        # taken by ``scope``, restarts: ``restart``, a frontier sample taken before the
        # boundary was. The first record wins: a sample covers every transaction open at
        # any time after it, so an earlier one covers a later attempt's boundary too. The
        # boundary itself where the bridge takes no samples.

        if restart is None:
            return int(boundary)
        winner = self._publish_immutable_head(
            self._snapshot_restart_namespace(table, scope, boundary),
            {
                "boundary": str(boundary),
                "created_at": time.time(),
                "restart_lsn": str(min(int(restart), int(boundary))),
                "snapshot_scope": scope,
                "table": table.native_identity,
            },
            record_type=_RECORD_TYPE,
        )
        return self._checked_snapshot_restart(table, scope, boundary, winner)

    def _snapshot_restart(self, table, scope: str, boundary: int) -> int:
        # Docstring: Where the stream from ``scope``'s snapshot at ``boundary`` restarts: its
        # recorded restart, or the boundary for a position no snapshot recorded one for.

        cache = self.__dict__.setdefault("_snapshot_restarts", {})
        key = (table.native_identity, scope, int(boundary))
        if key not in cache:
            record = self._read_immutable_head(
                self._snapshot_restart_namespace(table, scope, boundary)
            )
            cache[key] = (
                int(boundary)
                if record is None
                else self._checked_snapshot_restart(table, scope, boundary, record)
            )
        return cache[key]

    def _snapshot_restart_namespace(self, table, scope: str, boundary: int) -> str:
        return self._immutable_namespace(table, "snapshot-restarts", scope, str(int(boundary)))

    def _checked_snapshot_restart(
        self, table, scope: str, boundary: int, record: dict[str, Any]
    ) -> int:
        self._validate_immutable_record_header(record, _RECORD_TYPE, table.exposed_name)
        restart = self._immutable_lsn(record, "restart_lsn", table.exposed_name)
        if (
            record.get("table") != table.native_identity
            or record.get("snapshot_scope") != scope
            or self._immutable_lsn(record, "boundary", table.exposed_name) != int(boundary)
            or restart > int(boundary)
        ):
            # 523: Invalid snapshot restart record for '{}' at boundary {}
            raise InformixError(_m(523, table.exposed_name, boundary))
        self.__dict__.setdefault("_snapshot_restarts", {})[
            (table.native_identity, scope, int(boundary))
        ] = restart
        return restart

    def _handover_restart(self, table, lsn: int, *snapshot_scopes) -> int:
        # Docstring: Where the stream from a snapshot at ``lsn`` restarts: the lowest restart
        # any of ``snapshot_scopes``, the updates whose snapshot it may be, recorded there.

        scopes = dict.fromkeys(filter(None, snapshot_scopes))
        return min((self._snapshot_restart(table, each, lsn) for each in scopes), default=lsn)

    def _handover_offset(
        self, lsn: int, table, schema_id: str, scope: str, *snapshot_scopes, restart=None, **fields
    ) -> dict[str, Any]:
        # Docstring: The stream offset that goes on from a snapshot at ``lsn``: every LSN at
        # it but the restart, ``restart`` or the one recorded under ``snapshot_scopes``
        # (``scope`` by default).

        if restart is None:
            restart = self._handover_restart(table, lsn, *(snapshot_scopes or (scope,)))
        restart = min(int(restart), int(lsn))
        return _offset(lsn, lsn, restart, None, "stream", table, schema_id, scope, **fields)

    def _seed_position(self, table, start, floor_state, restart_from, minimum: int):
        # Docstring: Where a delete bootstrap starts and restarts, (lsn, schema_id,
        # fingerprint, restart): at the upsert reader's ``start`` (lsn, schema_id,
        # fingerprint) or at the snapshot floor ``floor_state`` (the same, or None), each
        # restarting below every transaction open at its snapshot's boundary.

        high_water = start[0]
        scopes = (self._pipeline_scope(), (restart_from or {}).get("floor_seed"))
        restart = self._handover_restart(table, high_water, *scopes)
        if floor_state is None:
            return (*start, restart)
        floor = floor_state[0]
        floor_restart = self._handover_restart(
            table, floor, self._floor_snapshot_scope(table), *scopes
        )
        if floor < minimum:
            # The floor has aged below the retained log, so the upsert channel-start
            # is the only boundary left. Deletes committed between the two are gone
            # from the source and cannot be replicated: say so, loudly, rather than
            # bootstrapping ahead of them in silence.
            # 200: Informix delete snapshot floor {} for '{}' precedes the minimum retained LSN
            # {}; bootstrapping the delete channel at the upsert resume position {} instead, so
            # deletes committed between the floor and it can no longer be replicated. Run a full
            # refresh if the destination must match the source exactly
            logging.getLogger(__name__).warning(
                _m(200, floor, table.exposed_name, minimum, high_water),
            )
            return (*start, restart)
        if floor_restart < minimum:
            # 525: Informix delete snapshot floor {} for '{}' restarts at {}, below the minimum
            # retained LSN {}: a transaction open across its boundary is no longer in the log.
            # Bootstrapping the delete channel at the upsert resume position {} instead, so that
            # transaction's deletes, and those committed between the floor and it, can no longer
            # be replicated. Run a full refresh if the destination must match the source exactly
            logging.getLogger(__name__).warning(
                _m(525, floor, table.exposed_name, floor_restart, minimum, high_water)
            )
            return (*start, restart)
        if floor < high_water:
            # The range between them was never consumed by a delete checkpoint, so it
            # is re-read from the floor. Visible in the event log because it can be
            # long (days of log after a stalled bootstrap) and lowers the delete
            # shard's shared restart under the sharded daemon.
            # Under the floor's own schema, which the channel start's can descend from.
            # 201: Informix delete channel for '{}' bootstraps at the snapshot floor {} rather
            # than the upsert resume position {}: no delete checkpoint has consumed that range
            # yet, so it is re-read (idempotent for the target)
            logging.getLogger(__name__).info(
                _m(201, table.exposed_name, floor, high_water),
            )
            return (*floor_state, floor_restart)
        # Above the start of an upsert reader gone on from the snapshot's hand-over, which
        # restarts below the boundary, at or above the floor's restart: from the floor's
        # commit, as the snapshot holds what committed before it, restarting below both.
        if floor_restart <= high_water < floor:
            return (*floor_state, min(restart, floor_restart))
        if floor == high_water:
            return (*start, min(restart, floor_restart))
        # Below that, the upsert reader goes on from a checkpoint older than the snapshot (a
        # table.migration seed, a full refresh's own start it was sent back from): from there.
        return (*start, restart)

    def _floor_restart(self, table, record: dict[str, Any]) -> int:
        # Docstring: Where a delete reader from the snapshot floor ``record`` restarts.

        floor = self._immutable_lsn(record, "start_lsn", table.exposed_name)
        scope = record.get("snapshot_scope")
        return self._snapshot_restart(table, scope, floor) if isinstance(scope, str) else floor

    def _floor_snapshot_scope(self, table) -> str | None:
        # Docstring: The update scope whose snapshot the pipeline's delete floor is.

        return (self._floor_record(table) or {}).get("snapshot_scope")

    def _restarted_handover(self, end: dict[str, Any], table, scope: str) -> dict[str, Any]:
        # Docstring: ``end``, the offset a snapshot staged under ``scope`` ends on, restarting
        # where the stream from its boundary does.

        if end.get("commit_lsn") is None:
            return end
        restart = self._snapshot_restart(table, scope, int(end["commit_lsn"]))
        if restart < int(end["begin_lsn"]):
            end["begin_lsn"] = str(restart)
        return end
