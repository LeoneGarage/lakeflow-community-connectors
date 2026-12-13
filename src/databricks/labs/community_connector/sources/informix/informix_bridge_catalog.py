"""The bridge's catalog: tables, their columns, and the capture layouts they are read under."""

from __future__ import annotations

from typing import Any, Iterable, Sequence

from databricks.labs.community_connector.sources.informix.informix_filters import (
    _unsupported_column,
)
from databricks.labs.community_connector.sources.informix.informix_host_sharing import (
    _capture_descriptor,
    _catalog_column,
    _field,
)
from databricks.labs.community_connector.sources.informix.informix_keys import (
    _PROMOTE_UNIQUE_INDEX_OPTION,
    _option_bool,
    _select_unique_index_key,
    _serialized_sqli_operation,
)
from databricks.labs.community_connector.sources.informix.informix_options import (
    _CATALOG_BATCH,
    _CATALOG_COLUMNS_SQL,
    _IDENTIFIER,
    _PRIMARY_KEY_SQL,
    _UNIQUE_INDEX_SQL,
    InformixError,
    _m,
    _split_identity,
)
from databricks.labs.community_connector.sources.informix.informix_registration import (
    Column,
    Table,
)
from databricks.labs.community_connector.sources.informix.informix_unload import _deep_size


class _BridgeCatalogMixin:
    # Docstring: The bridge's catalog reads: listing and describing tables, the capture
    # layout a table is read under, and column defaults.

    def _metadata_max_bytes(self) -> int | None:
        # Docstring: ``metadata.max.bytes`` as a catalog query's result bound; ``0`` is unbounded.

        return int(self.options.get("metadata.max.bytes", str(64 << 20))) or None

    @_serialized_sqli_operation
    def list_tables(self) -> list[dict[str, Any]]:
        self._ensure_connected()
        maximum = self._metadata_max_bytes()
        # Every base table, the system catalog's included. Informix's CDC API refuses only
        # views, temporary and non-logged tables and unlogged databases, so nothing else is
        # left out by name or owner; tabtype 'T' already leaves views and synonyms out.
        columns = self.transport.execute(
            _CATALOG_COLUMNS_SQL.format(", t.owner, t.tabname")
            + " ORDER BY t.owner, t.tabname, c.colno",
            max_result_bytes=maximum,
        )
        keys = self.transport.execute(
            _PRIMARY_KEY_SQL.format(",t.owner,t.tabname") + " ORDER BY t.owner,t.tabname",
            max_result_bytes=maximum,
        )
        columns_by_table: dict[tuple[str, str], list[Any]] = {}
        for row in columns:
            # Without trailing blanks, as the targeted lookups key them (_describe_tables):
            # systables.owner is CHAR(32), so a transport that keeps CHAR padding listed
            # identities those lookups never matched.
            identity = (
                str(_field(row, "owner", 8)).rstrip(" "),
                str(_field(row, "tabname", 9)).rstrip(" "),
            )
            columns_by_table.setdefault(identity, []).append(row)
        keys_by_table = {
            (
                str(_field(row, "owner", 16)).rstrip(" "),
                str(_field(row, "tabname", 17)).rstrip(" "),
            ): [row]
            for row in keys
        }
        # A table without a primary key is keyed by a UNIQUE index here too, as
        # _describe_table keys it: the connector caches these tables, so a later read of
        # one must see the key a direct lookup would.
        unique_by_table: dict[tuple[str, str], list[Any]] = {}
        if _option_bool(self.options, _PROMOTE_UNIQUE_INDEX_OPTION, True) and any(
            table not in keys_by_table for table in columns_by_table
        ):
            for row in self.transport.execute(
                _UNIQUE_INDEX_SQL.format(",t.owner,t.tabname") + " ORDER BY t.owner,t.tabname",
                max_result_bytes=maximum,
            ):
                table = (
                    str(_field(row, "owner", 17)).rstrip(" "),
                    str(_field(row, "tabname", 18)).rstrip(" "),
                )
                if table not in keys_by_table:
                    unique_by_table.setdefault(table, []).append(row)
        result = []
        retained_bytes = (
            _deep_size(result)
            + _deep_size(columns)
            + _deep_size(keys)
            + _deep_size(unique_by_table)
            if maximum
            else 0
        )
        for (owner, name), table_columns in columns_by_table.items():
            try:
                table = self._table_from_catalog_rows(
                    owner,
                    name,
                    table_columns,
                    keys_by_table.get((owner, name), []),
                    unique_by_table.get((owner, name), []),
                )
            except InformixError as error:
                # Not the whole list for one table (see _table_map).
                table = {"owner": owner, "name": name, "unreadable": str(error)}
            if maximum:
                retained_bytes += _deep_size(table)
            if maximum and retained_bytes > maximum:
                # 29: Informix metadata discovery exceeded metadata.max.bytes={}
                raise InformixError(_m(29, maximum))
            result.append(table)
        return result

    @_serialized_sqli_operation
    def get_table(self, identity: str) -> dict[str, Any]:
        self._ensure_connected()
        parts = _split_identity(identity)
        if len(parts) != 3:
            # 30: Invalid logical table identity {!r}
            raise InformixError(_m(30, identity))
        return self._describe_table(parts[1], parts[2])

    @_serialized_sqli_operation
    def table_versions(self, tabids: Sequence[int]) -> dict[int, tuple[str, str, int]]:
        # Docstring: ``systables.version`` of the tables with these IDs, as table ID ->
        # (owner, name, version), in one catalog query per _CATALOG_BATCH IDs.
        #
        # Informix bumps the version on every change to a table's definition -- a column
        # added, changed, dropped, or renamed, an index or constraint created or dropped, a
        # default changed, the table renamed -- and on UPDATE STATISTICS. An ID missing from
        # the result no longer names a table.

        self._ensure_connected()
        maximum = self._metadata_max_bytes()
        wanted = sorted({int(tabid) for tabid in tabids})
        versions: dict[int, tuple[str, str, int]] = {}
        for start in range(0, len(wanted), _CATALOG_BATCH):
            batch = wanted[start : start + _CATALOG_BATCH]
            rows = self.transport.execute(
                "SELECT tabid, owner, tabname, version FROM systables "
                f"WHERE tabtype = 'T' AND tabid IN ({', '.join('?' * len(batch))})",
                tuple(batch),
                max_result_bytes=maximum,
            )
            for row in rows:
                versions[int(_field(row, "tabid", 0))] = (
                    # The padding of a CHAR column only: a delimited name can begin
                    # with a space.
                    str(_field(row, "owner", 1)).rstrip(" "),
                    str(_field(row, "tabname", 2)).rstrip(" "),
                    int(_field(row, "version", 3)),
                )
        return versions

    @_serialized_sqli_operation
    def get_tables(self, identities: Sequence[str]) -> dict[str, dict[str, Any]]:
        # Docstring: Describe several tables as get_table does, as identity -> table, in
        # two or three catalog queries per _CATALOG_BATCH tables rather than per table; an
        # identity missing from the result names no table. See _describe_tables.

        self._ensure_connected()
        wanted: dict[tuple[str, str], str] = {}
        for identity in identities:
            parts = _split_identity(identity)
            if len(parts) != 3:
                # 30: Invalid logical table identity {!r}
                raise InformixError(_m(30, identity))
            wanted[(parts[1], parts[2])] = identity
        described = self._describe_tables(wanted)
        return {wanted[table]: raw for table, raw in described.items()}

    def _describe_tables(
        self, tables: Iterable[tuple[str, str]]
    ) -> dict[tuple[str, str], dict[str, Any]]:
        # Docstring: _describe_table for several (owner, name) tables at once, as
        # (owner, name) -> table; a table missing from the result doesn't exist.
        #
        # The queries select by table name and keep the owners asked for, so a same-named
        # table of another owner is read and dropped. The UNIQUE-index query runs only for
        # the tables without a primary key, as in _describe_table.

        maximum = self._metadata_max_bytes()
        wanted = set(tables)
        names = sorted({name for _, name in wanted})
        columns: dict[tuple[str, str], list[Any]] = {}
        keys: dict[tuple[str, str], list[Any]] = {}
        unique_indexes: dict[tuple[str, str], list[Any]] = {}

        def rows_by_table(sql: str, batch: list[str], owner_at: int, into: dict) -> None:
            for row in self.transport.execute(
                sql + f" AND t.tabname IN ({', '.join('?' * len(batch))})",
                tuple(batch),
                max_result_bytes=maximum,
            ):
                table = (
                    str(_field(row, "owner", owner_at)).rstrip(" "),
                    str(_field(row, "tabname", owner_at + 1)).rstrip(" "),
                )
                if table in wanted:
                    into.setdefault(table, []).append(row)

        for start in range(0, len(names), _CATALOG_BATCH):
            batch = names[start : start + _CATALOG_BATCH]
            rows_by_table(
                _CATALOG_COLUMNS_SQL.format(", t.owner, t.tabname"),
                batch,
                8,
                columns,
            )
            rows_by_table(
                _PRIMARY_KEY_SQL.format(",t.owner,t.tabname"),
                batch,
                16,
                keys,
            )
        keyless = sorted({table[1] for table in wanted if table in columns and table not in keys})
        if keyless and _option_bool(self.options, _PROMOTE_UNIQUE_INDEX_OPTION, True):
            for start in range(0, len(keyless), _CATALOG_BATCH):
                rows_by_table(
                    _UNIQUE_INDEX_SQL.format(",t.owner,t.tabname"),
                    keyless[start : start + _CATALOG_BATCH],
                    17,
                    unique_indexes,
                )
        described: dict[tuple[str, str], dict[str, Any]] = {}
        for table in wanted:
            if table not in columns:
                continue
            ordered = sorted(columns[table], key=lambda row: int(_field(row, "colno", 3)))
            try:
                described[table] = self._table_from_catalog_rows(
                    table[0],
                    table[1],
                    ordered,
                    keys.get(table, [])[:1],
                    unique_indexes.get(table, []),
                )
            except InformixError as error:
                # Its own, as list_tables marks one: a shard's batch failed with it, and every
                # table of the shard went to direct reads (see _ShardCatalog).
                described[table] = {"owner": table[0], "name": table[1], "unreadable": str(error)}
        return described

    @staticmethod
    def _capture_table(capture: dict[str, Any]) -> tuple[str, str, str]:
        # Docstring: A capture's native identity as (database, owner, name).

        native = str(capture["identity"])
        try:
            database, qualified = native.split(":", 1)
            owner, name = _split_identity(qualified)
        except ValueError as error:
            # 31: Invalid native table identity {!r}
            raise InformixError(_m(31, native)) from error
        return database, owner, name

    def _assert_capture_layout(
        self,
        capture: dict[str, Any],
        encoding: str,
        catalog: dict[tuple[str, str], dict[str, Any]],
    ) -> None:
        # Docstring: Fail before decoding rows when catalog metadata changed mid-session.
        #
        # ``catalog`` is the read's captured tables as _describe_tables read them, once,
        # when the first CDC metadata record arrived (see read_changes).

        native = str(capture["identity"])
        database, owner, name = self._capture_table(capture)
        described = catalog.get((owner, name))
        if described is None:
            # 32: Informix schema changed for {!r} during CDC; run a full refresh before decoding
            # additional records
            raise InformixError(_m(32, native))
        if described.get("unreadable"):
            raise InformixError(described["unreadable"])
        refreshed = _capture_descriptor(Table.parse(described, database), encoding)

        def layout(value: dict[str, Any]) -> dict[str, tuple[Any, ...]]:
            return {
                str(column["name"]): (
                    str(column["type_name"]),
                    int(column.get("length") or 0),
                    column.get("precision"),
                    column.get("scale"),
                    str(column.get("encoding") or "utf-8"),
                )
                for column in value["descriptors"]
            }

        # Every captured column must still exist with the layout it is decoded by. Matched
        # by name, not position: a column selection captures a subset of the catalog, and
        # the CDC metadata record already fixes the order rows arrive in.
        refreshed_layout = layout(refreshed)
        capture_layout = layout(capture)
        captured_unchanged = all(
            refreshed_layout.get(column) == capture_layout[column] for column in capture["columns"]
        )
        if not captured_unchanged:
            # 32: Informix schema changed for {!r} during CDC; run a full refresh before decoding
            # additional records
            raise InformixError(_m(32, native))

    def _describe_table(self, owner: str, name: str) -> dict[str, Any]:
        columns = self.transport.execute(
            _CATALOG_COLUMNS_SQL.format("") + " AND t.owner = ? AND t.tabname = ? ORDER BY c.colno",
            (owner, name),
            max_result_bytes=self._metadata_max_bytes(),
        )
        keys = self.transport.execute(
            _PRIMARY_KEY_SQL.format("") + " AND t.owner=? AND t.tabname=?",
            (owner, name),
            max_result_bytes=self._metadata_max_bytes(),
        )
        unique_indexes: list[Any] = []
        # No primary key: fall back to a UNIQUE index (see _select_unique_index_key). Only
        # queried when the table is physically key-less and the feature is enabled, so a
        # normal keyed table pays nothing extra. The index name is fetched so the selection
        # can break ties on it deterministically.
        if not keys and _option_bool(self.options, _PROMOTE_UNIQUE_INDEX_OPTION, True):
            unique_indexes = self.transport.execute(
                _UNIQUE_INDEX_SQL.format("") + " AND t.owner=? AND t.tabname=?",
                (owner, name),
                max_result_bytes=self._metadata_max_bytes(),
            )
        return self._table_from_catalog_rows(owner, name, columns, keys, unique_indexes)

    def _table_from_catalog_rows(
        self,
        owner: str,
        name: str,
        columns: list[Any],
        keys: list[Any],
        unique_indexes: list[Any] | None = None,
    ) -> dict[str, Any]:
        parsed_columns = [_catalog_column(row) for row in columns]
        for column in parsed_columns:
            if column["type_name"] in {"INT8", "SERIAL8"}:
                column["cdc_supported"] = True
            if column["type_name"] == "DATETIME":
                start, end = (column["length"] >> 8) & 0xF, column["length"] & 0xF
                column["cdc_supported"] = (
                    start in {0, 2, 4, 6, 8, 10}
                    and end in {0, 2, 4, 6, 8, 10, 11, 12, 13, 14, 15}
                    and end >= start
                )
        by_number = {
            int(_field(row, "colno", 3)): str(_field(row, "colname", 0)) for row in columns
        }
        primary_keys = []
        # Per-column index direction, parallel to primary_keys: True == the column
        # is stored DESC in the key index (a negative catalog part number). Kept so
        # a mixed-direction key can be paged in the index's own order instead of
        # forcing an all-ascending sort. Normalized to [] when every column is ASC
        # so the common case carries no extra state and behaves exactly as before.
        key_descending: list[bool] = []
        # A UNIQUE index with nullable column(s) that could stand in as the key only if the
        # per-table allow.nullable.index option is set. Reported as a catalog fact (columns
        # + directions); the connector promotes it, since that option is table-level.
        nullable_index_key: list[tuple[str, bool]] = []
        if keys:
            for position in range(16):
                column_number = int(_field(keys[0], f"part{position + 1}", position))
                if column_number != 0:
                    primary_keys.append(by_number[abs(column_number)])
                    key_descending.append(column_number < 0)
        elif unique_indexes:
            # No primary-key constraint: stand a UNIQUE index in for it (deterministically
            # chosen -- see _select_unique_index_key). The resulting key is catalog-derived,
            # so a schema refresh re-derives it; an explicit primary.keys option still
            # overrides it downstream in _apply_primary_key_override.
            nullable_by_name = {
                column["name"]: bool(column["nullable"]) for column in parsed_columns
            }
            index_parts = [
                (
                    str(_field(index, "idxname", 0)),
                    [
                        int(_field(index, f"part{position + 1}", position + 1))
                        for position in range(16)
                    ],
                )
                for index in unique_indexes
            ]
            # Only a table whose chosen index holds such a column keys differently: one that
            # reads today keeps its key.
            unusable = frozenset(
                column["name"]
                for column in parsed_columns
                if _unsupported_column(Column.parse(column))
            )
            selected = _select_unique_index_key(
                index_parts, by_number, nullable_by_name, unusable=unusable
            )
            primary_keys = [name for name, _ in selected]
            key_descending = [is_desc for _, is_desc in selected]
            if not primary_keys:
                # No all-NOT-NULL unique index qualified. Offer the nullable-relaxed
                # candidate for the connector to promote when allow.nullable.index is set.
                nullable_index_key = _select_unique_index_key(
                    index_parts, by_number, nullable_by_name, allow_nullable=True, unusable=unusable
                )
        try:
            tabid = int(_field(columns[0], "tabid", 4))
        except (IndexError, KeyError, TypeError, ValueError) as error:
            # 33: Informix catalog metadata for {}.{} is missing tabid
            raise InformixError(_m(33, owner, name)) from error
        if tabid <= 0:
            # 34: Informix catalog metadata for {}.{} has invalid tabid {}
            raise InformixError(_m(34, owner, name, tabid))
        table = {
            "database": self.config["database"],
            "owner": owner,
            "name": name,
            "columns": parsed_columns,
            "primary_keys": primary_keys,
            # Only carry directions for a genuinely mixed/descending key; an
            # all-ascending key stays [] so nothing downstream changes for it.
            "key_descending": key_descending if any(key_descending) else [],
            # The nullable-relaxed unique-index candidate as [[name, descending], ...],
            # promotable only when the table sets allow.nullable.index.
            "nullable_index_key": [[name, is_desc] for name, is_desc in nullable_index_key],
            "incarnation": str(tabid),
        }
        self._refresh_paging_facts(owner, name, table)
        return table

    @_serialized_sqli_operation
    def column_defaults(self, identity, columns):
        # Docstring: Return which of ``columns`` have a non-NULL default in the catalog.
        #
        # ``sysdefaults`` holds one row per column with an explicit default; type ``N`` is
        # ``DEFAULT NULL``, which leaves existing rows NULL like no default at all, so it is
        # not reported.

        self._ensure_connected()
        database, owner, name = _split_identity(identity)
        for identifier in (database, owner, name, *columns):
            if not _IDENTIFIER.fullmatch(identifier):
                # 35: Unsafe column-default identifier {!r}
                raise InformixError(_m(35, identifier))
        rows = self.transport.execute(
            "SELECT c.colname, d.type FROM systables t "
            "JOIN syscolumns c ON t.tabid = c.tabid "
            "JOIN sysdefaults d ON d.tabid = c.tabid AND d.colno = c.colno "
            "WHERE t.tabtype = 'T' AND t.owner = ? AND t.tabname = ?",
            (owner, name),
            max_result_bytes=self._metadata_max_bytes(),
        )
        wanted = set(columns)
        return sorted(
            {
                str(_field(row, "colname", 0)).rstrip(" ")
                for row in rows
                if str(_field(row, "colname", 0)).rstrip(" ") in wanted
                and str(_field(row, "type", 1)).strip().upper() != "N"
            }
        )
