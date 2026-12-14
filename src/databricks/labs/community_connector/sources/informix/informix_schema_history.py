"""The recorded schema history a reader steps through, and the node an initialization starts."""

from __future__ import annotations

import re
import secrets
from typing import Any

from databricks.labs.community_connector.sources.informix.informix_offsets import (
    _ensure_compatible_schema_change,
)
from databricks.labs.community_connector.sources.informix.informix_options import (
    InformixError,
    _m,
)
from databricks.labs.community_connector.sources.informix.informix_registration import (
    _MAX_SCHEMA_DESCENT,
    Table,
)
from databricks.labs.community_connector.sources.informix.informix_shards import (
    _schema_fingerprint,
)
from databricks.labs.community_connector.sources.informix.informix_unload import (
    _refuse_float_key_mid_copy,
    _schema_node_id,
    _table_from_schema_state,
)


class _SchemaHistoryMixin:
    # Docstring: The recorded schema history a reader steps through, and the node an
    # initialization starts; part of _SchemaMixin.

    def _ensure_recorded_path_to_live(
        self,
        table: Table,
        node_table: Table,
        node_id: str,
        rules: dict[str, Any],
        *,
        copying: bool = False,
        walked: list[str] | None = None,
    ) -> None:
        # Docstring: Check the steps a reader takes from a step's target on to the live layout.
        #
        # A reader that steps to a generation the live schema has moved past takes the rest
        # one recorded step at a time, so they are checked that way here: a whole-row key
        # may make only a drop or an add in one step, and the target and the live layout can
        # differ by both. Where the recorded history ends short of the live layout, the
        # owner records the rest as one step, so the last node is checked against it, with
        # the default check that step gets when a column joins the key. A record that is
        # not a valid successor fails as the step would, and so does history that loops
        # (layout-only ids recorded before transition ids hashed their predecessor); one
        # running past the bound is checked against the live layout from where it stopped.
        # ``walked`` gets each node stepped to: a delete reader takes the steps, and waits
        # at the one this check refuses, for the refusal recorded there.

        live = _schema_fingerprint(table)
        seen: set[str] = set()
        while _schema_fingerprint(node_table) != live:
            if node_id in seen:
                # No node of a loop is left without a recorded successor, so a reader steps
                # around it forever and never reaches the live layout.
                # 425: Informix schema history for '{}' returns to node {} without reaching the
                # live layout; run a full refresh
                raise InformixError(_m(425, table.exposed_name, node_id))
            if len(seen) >= _MAX_SCHEMA_DESCENT:
                break
            seen.add(node_id)
            record = self._read_immutable_head(self._immutable_namespace(table, "schemas", node_id))
            successor = None
            if record is not None:
                self._validate_immutable_record_header(
                    record, "schema-transition", table.exposed_name
                )
                successor = record.get("schema")
                if not isinstance(successor, dict):
                    # 300: Invalid immutable Informix schema transition
                    raise InformixError(_m(300))
                if (
                    not re.fullmatch(r"[0-9a-f]{32}", str(successor.get("id")))
                    or successor.get("predecessor") != node_id
                ):
                    # 302: Invalid immutable schema identity for '{}'
                    raise InformixError(_m(302, table.exposed_name))
            following = (
                None if successor is None else _table_from_schema_state(successor, table.database)
            )
            # rules: the wildcard-key growth and shrink the caller allows.
            _ensure_compatible_schema_change(
                node_table, following or table, wildcard_except=table.key_wildcard_except, **rules
            )
            if copying:
                # Each step: one to a float key taken later failed only on the next batch.
                _refuse_float_key_mid_copy(node_table, following or table)
            if following is None:
                if set(table.primary_keys) - set(node_table.primary_keys):
                    self._ensure_added_key_columns_have_no_default(node_table, table)
                return
            node_table, node_id = following, str(successor["id"])
            if walked is not None:
                walked.append(node_id)
        else:
            return
        _ensure_compatible_schema_change(
            node_table, table, wildcard_except=table.key_wildcard_except, **rules
        )
        if copying:
            _refuse_float_key_mid_copy(node_table, table)
        if set(table.primary_keys) - set(node_table.primary_keys):
            self._ensure_added_key_columns_have_no_default(node_table, table)

    def _initial_schema_id(self, table: Table, start_lsn: int) -> str:
        # Docstring: The id of the schema node an initialization at ``start_lsn`` starts.
        #
        # The layout's own, which every initialization of it shares, unless a step was
        # already recorded from that node: schema records are the table's, not a
        # pipeline's, so a layout that came back (a column added, then dropped) and was
        # initialized again (a full refresh, another pipeline) took the node whose recorded
        # successor is the step the table already undid. The next change then went through
        # a layout the table no longer had, or failed once the log no longer held that step
        # (301). Such an initialization's node hashes its start too, and where that one has
        # a step recorded as well (the layout initialized again at the same start, an extract
        # re-run at its boundary_lsn), a random one. Every reader takes the id from the
        # initialization record it elected, never from the layout.

        for candidate in (_schema_node_id(table), _schema_node_id(table, start_lsn=start_lsn)):
            namespace = self._immutable_namespace(table, "schemas", candidate)
            if self._read_immutable_head(namespace) is None:
                return candidate
        return secrets.token_hex(16)
