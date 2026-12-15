"""A transaction projected onto a table's rows; a table's options carried across a refresh."""

from __future__ import annotations

import dataclasses
import math
from dataclasses import replace
from typing import Any, Iterable, Sequence

from databricks.labs.community_connector.sources.informix.informix_filters import (
    _TRANSFORM_COLUMNS_OPTION,
    _apply_column_renames,
    _apply_column_selection,
    _apply_column_transforms,
    _ensure_selected_keys,
    _leave_out_unsupported_columns,
    _RowFilterParser,
)
from databricks.labs.community_connector.sources.informix.informix_keys import (
    _NULL_BYTE_OPTION,
    _PRIMARY_KEYS_OPTION,
    _coerce_variable_decimal_values,
    _framework_value,
    _is_variable_scale_decimal,
)
from databricks.labs.community_connector.sources.informix.informix_options import (
    _CDC_SPILL_SCHEMA,
    COMMIT_LSN,
    COMMIT_TIME,
    CURSOR,
    OP,
    TX_ID,
    InformixError,
    _m,
)
from databricks.labs.community_connector.sources.informix.informix_registration import (
    Column,
    Table,
    UnsupportedChangeError,
)
from databricks.labs.community_connector.sources.informix.informix_transactions import (
    CommittedTransaction,
    Transaction,
    _apply_row_filter,
    _before_lsn,
    _commit_time_value,
    _key,
    _lsn,
    _normalise_record,
    _operation,
    _record_matches,
    _refuse_null_key,
    _row_filter_matches,
    _row_filter_predicate,
    _shape_change,
    _shape_tombstone,
    _sortable_lsn,
)


def _shape_delete(row, table, record, tx):
    # Docstring: Shape a delete-channel row: the key values, with every other column NULL.
    #
    # A NULL key value passes through when its column is declared nullable. Such a key can
    # only come from a ``primary.keys`` override (the wildcard included) or a nullable-index
    # promotion, and the pipeline's AUTO CDC delete flow matches NULL key values, for SCD1
    # and SCD2 alike.
    #
    # A NOT NULL key column -- every real catalog primary key -- can never legitimately
    # hold NULL, so a NULL there still fails closed as a corrupt or incomplete before-image.
    # So does a key column missing from the image entirely: the CDC decoder sets every
    # captured column, using None for a SQL NULL, so an absent column is never a NULL.

    if row is None:
        # 352: CDC delete has no before image; full-row logging is required
        raise InformixError(_m(352))
    result = {column.name: None for column in table.columns}
    nullable: set[str] | None = None
    for pk in table.primary_keys:
        if pk not in row:
            # 353: CDC delete on '{}' has no value for key column {}; the before image is incomplete
            raise InformixError(_m(353, table.exposed_name, pk))
        value = row[pk]
        if value is None:
            if nullable is None:
                nullable = {column.name for column in table.columns if column.nullable}
            if pk not in nullable:
                # 354: CDC delete on '{}' has NULL in NOT NULL key column {}; the before image is
                # corrupt or incomplete, or '{}=null' turned a string holding a NUL byte into NULL
                raise InformixError(_m(354, table.exposed_name, pk, _NULL_BYTE_OPTION))
        result[pk] = _framework_value(value)
    result.update(
        {
            CURSOR: _sortable_lsn(_lsn(record)),
            COMMIT_LSN: _sortable_lsn(tx.commit_lsn),
            TX_ID: tx.tx_id,
            OP: "d",
            COMMIT_TIME: _commit_time_value(tx.commit_time),
        }
    )
    return result


def _project_transaction(
    tx: CommittedTransaction,
    table: Table,
    deletes: bool,
    tombstones: bool = False,
    encoding: str = "latin-1",
    options: dict[str, str] | None = None,
) -> list[dict[str, Any]]:
    # Docstring: Project one committed transaction onto one output channel.
    #
    # ``deletes`` selects the delete channel: key-only ``d`` rows for DELETEs and for the
    # old key of a key-changing UPDATE. Otherwise this is the upsert channel, which emits
    # INSERT/UPDATE after-images as ``c``/``u``. On the keyed CDC path the upsert channel
    # deliberately skips DELETEs -- the pipeline applies deletes only through the
    # separate delete flow, and a ``d`` row on the upsert view would be merged as an
    # upsert. ``tombstones`` (the append path with ``append.delete.tombstones`` on) adds
    # each DELETE's full before-image as a ``d`` row instead: the append destination
    # lands rows as-is and never reads ``_informix_op``, so the delete stays in the
    # change log rather than vanishing. On a keyed table forced onto the append path, a
    # key-changing UPDATE is a delete of the old key too: with ``tombstones`` on it lands
    # the before-image as a ``d`` row ahead of the new key's ``u`` row, sequenced at the
    # before-image's own log position so the two never tie on the cursor. A keyless table
    # has no key to tell which row an UPDATE replaced, so with ``tombstones`` on every
    # UPDATE of one lands its before-image as a ``d`` row the same way, also when nothing
    # changed: the log then nets to the table, an update being one row out and one in.
    # Without ``tombstones`` its UPDATEs land only their after-image. TRUNCATE is
    # unrepresentable on either channel.

    #
    # With a row_filter, membership comes from the images: a change whose rows never match
    # is dropped, an UPDATE that moves a row out of the filter is a delete of its
    # before-image, and one that moves a row in is an upsert of its after-image alone --
    # its old key was never landed, so there is no old key to delete.
    #
    # An UPDATE changes the key as the key lands: a variable-scale DECIMAL key column is
    # coerced to its target type (``options``), which can round 12.1 and 12.2 to one 12,
    # and a delete of the old key at the update's LSN then tied with its upsert and could
    # remove the row.

    predicate = _row_filter_predicate(table, encoding)
    coerced = any(
        _is_variable_scale_decimal(column)
        for column in table.columns
        if column.name in table.primary_keys
    )

    def landed_key(row):
        if coerced and row is not None:
            # The key columns alone: another column's value, which a delete never lands,
            # could fail its coercion.
            row = _coerce_variable_decimal_values(
                {name: row.get(name) for name in table.primary_keys}, table, options or {}
            )
        # NaN equals nothing, itself included: a FLOAT key left NaN read as changed, and its
        # delete tied with its upsert. The target's merge takes NaN for NaN.
        return tuple(
            "NaN" if isinstance(value, float) and math.isnan(value) else value
            for value in _key(row, table)
        )

    output = []
    for record in tx.records:
        if not _record_matches(record, table):
            continue
        op = _operation(record)
        if op == "TRUNCATE":
            # 348: TRUNCATE on {} cannot be represented as keyed Lakeflow deletes
            raise UnsupportedChangeError(_m(348, table.exposed_name))
        before = record.get("before", record.get("row") if op == "DELETE" else None)
        after = record.get("after", record.get("row") if op == "INSERT" else None)
        entered = False
        if predicate is not None:
            # A missing image counts as in the filter, so the record reaches the shaping
            # that fails closed on it, as it does without a filter, instead of dropping or
            # reclassifying the change.
            was_in = op in {"UPDATE", "DELETE"} and (
                before is None or _row_filter_matches(predicate, before)
            )
            is_in = op in {"INSERT", "UPDATE"} and (
                after is None or _row_filter_matches(predicate, after)
            )
            if not (was_in or is_in):
                continue
            if op == "UPDATE" and not is_in:
                op = "DELETE"
            entered = op == "UPDATE" and not was_in
        key_changed = op == "UPDATE" and not entered and landed_key(before) != landed_key(after)
        if deletes:
            if op == "DELETE" or key_changed:
                output.append(_shape_delete(before, table, record, tx))
        elif op in {"INSERT", "UPDATE"}:
            if tombstones and (
                key_changed or (op == "UPDATE" and not entered and not table.primary_keys)
            ):
                output.append(_shape_tombstone(before, table, record, tx, lsn=_before_lsn(record)))
            if after is not None and table.primary_keys:
                _refuse_null_key(after, table)
            output.append(_shape_change(after, record, tx, "u" if op == "UPDATE" else "c"))
        elif op == "DELETE" and tombstones:
            output.append(_shape_tombstone(before, table, record, tx))
    return output


def _landing_records(
    tx: CommittedTransaction, tables: Sequence[Table], deletes: bool, tombstones: bool
) -> int:
    # Docstring: How many of ``tx``'s change records for the table each land a row on this
    # channel, whatever _project_transaction shapes them into: a DELETE on the delete
    # channel; an INSERT or UPDATE on the upsert channel, and a DELETE there with
    # tombstones on. ``tables`` are the forms of the table its records can name (the
    # read's own, and the layout it shapes by). A row filter can leave any change out, so a
    # filtered table has none it is sure of.

    if any(table.row_filter is not None for table in tables):
        return 0
    if deletes:
        ops = {"DELETE"}
    else:
        ops = {"INSERT", "UPDATE", *(("DELETE",) if tombstones else ())}
    return sum(
        1
        for record in tx.records
        if _operation(record) in ops and any(_record_matches(record, table) for table in tables)
    )


def _spilled_page_records(read_page, part, page_index, tx_id, begin_lsn):
    # Docstring: One spilled page's change records as a transaction buffer holds them:
    # without the ranges rollbacks to savepoints took back, each UPDATE's images paired.
    # What both the page's shaping and a copy or scan that judges it read.

    _header, records = read_page(
        part["native_identity"],
        part["table"],
        part["pipeline_scope"],
        _CDC_SPILL_SCHEMA,
        part["run"],
        page_index,
    )
    discarded = part["discarded"]
    buffer = Transaction(int(tx_id), int(begin_lsn))
    for record in records:
        record = _normalise_record(record)
        if not any(low <= record["lsn"] <= high for low, high in discarded):
            buffer.append(record)
    if buffer.pending_before is not None:
        # A page never ends between an UPDATE's images, so this transaction committed with
        # one unpaired, as an in-memory one fails at its COMMIT.
        # 141: Transaction {} committed with unpaired BEFORE_UPDATE
        raise InformixError(_m(141, buffer.tx_id))
    return tuple(buffer.records)


# What a judge (the copy's or an index-ordered snapshot's) leaves of a change it judged:
# nothing, or of an UPDATE that moved its row from one key to another, the half the pages
# don't hold, as the INSERT or the DELETE it is to that key. None keeps it whole.
_JUDGED_ACTIONS = ("drop", "insert", "delete")


def _judged_record(record, action):
    # Docstring: ``record`` as a judge left it, or None where it dropped it (see
    # _JUDGED_ACTIONS).

    if action is None:
        return record
    if action == "drop":
        return None
    half = {
        name: value
        for name, value in record.items()
        if name not in {"before", "after", "before_lsn"}
    }
    if action == "insert":
        half.update(op="INSERT", row=record["after"])
    else:
        half.update(op="DELETE", row=record["before"], lsn=_before_lsn(record))
    return half


def _encode_judged_page(
    record_count: int, drops: list[int], inserts: list[int], deletes: list[int]
):
    # Docstring: Compact JSON-safe representation of a judged page's per-record actions.
    #
    # - None: every record kept as-is (omit page entry).
    # - "all": every record dropped (skip page completely in _SpilledRows & descriptors).
    # - {"idx": True, ...}: 0-based page record indices (using a "keep" complement when
    #   more than half the page is dropped so descriptors stay small on bulk transactions).

    if not (drops or inserts or deletes):
        return None
    if record_count > 0 and len(drops) == record_count and not (inserts or deletes):
        return "all"
    entry: dict[str, Any] = {"idx": True}
    if len(drops) > record_count // 2:
        drop_set = set(drops)
        entry["keep"] = [index for index in range(record_count) if index not in drop_set]
    elif drops:
        entry["drop"] = drops
    if inserts:
        entry["insert"] = inserts
    if deletes:
        entry["delete"] = deletes
    return entry


def _apply_judged_page(records, judged):
    # Docstring: Apply one page's ``judged`` actions (compact index form, "all", or legacy
    # LSN-keyed dict) to ``records``.

    if not judged:
        return records
    if judged == "all":
        return ()
    if isinstance(judged, dict) and judged.get("idx"):
        inserts = set(judged.get("insert") or ())
        deletes = set(judged.get("delete") or ())
        keep = set(judged["keep"]) if "keep" in judged else None
        drops = set(judged.get("drop") or ()) if keep is None else None
        out = []
        for index, record in enumerate(records):
            if (keep is not None and index not in keep) or (drops is not None and index in drops):
                continue
            action = "insert" if index in inserts else "delete" if index in deletes else None
            shaped = _judged_record(record, action)
            if shaped is not None:
                out.append(shaped)
        return tuple(out)
    actions = {
        int(lsn): action for action in _JUDGED_ACTIONS for lsn in (judged or {}).get(action, ())
    }
    if not actions:
        return records
    return tuple(
        record
        for record in (_judged_record(record, actions.get(_lsn(record))) for record in records)
        if record is not None
    )


def _judge_spilled_pages(read_page, tx, parts, table, decide, on_page=None):
    # Docstring: ``tx``'s SPILLED ``parts``, each of ``table``'s with what ``decide`` (a
    # judge's, one record to an action of _JUDGED_ACTIONS or None) made of its records,
    # page by page in log order, as the judge goes through an in-memory transaction's:
    # compact per-page decisions under "judged", for its shaping (_spilled_page_rows).
    # ``on_page`` sees each page's records first, for the checks the judge makes of a
    # transaction's. Parts with no dropped or halved records are returned unchanged.

    judged_parts = []
    for part in parts:
        if not _record_matches(part, table):
            judged_parts.append(part)
            continue
        pages = {}
        for page in range(int(part["pages"])):
            records = _spilled_page_records(read_page, part, page, tx.tx_id, tx.begin_lsn)
            if on_page is not None:
                on_page(records)
            drops: list[int] = []
            inserts: list[int] = []
            deletes: list[int] = []
            for index, record in enumerate(records):
                action = decide(record)
                if action == "drop":
                    drops.append(index)
                elif action == "insert":
                    inserts.append(index)
                elif action == "delete":
                    deletes.append(index)
            encoded = _encode_judged_page(len(records), drops, inserts, deletes)
            if encoded is not None:
                pages[str(page)] = encoded
        judged_parts.append({**part, "judged": pages} if pages else part)
    return tuple(judged_parts)


def _spilled_page_rows(read_page, part, page_index, tx, table, options, judged=None, **shape):
    # Docstring: One spilled page's rows on one channel, shaped as _read_stream shapes an
    # in-memory transaction. ``tx`` is (tx_id, begin, commit, restart, commit time), ``shape``
    # the deletes, tombstones and encoding _project_transaction takes, ``judged`` the page's
    # records a copy or scan judged (see _judge_spilled_pages).

    if judged == "all":
        return
    records = _apply_judged_page(
        _spilled_page_records(read_page, part, page_index, tx[0], tx[1]), judged
    )
    if not records:
        return
    committed = CommittedTransaction(int(tx[0]), int(tx[1]), int(tx[2]), int(tx[3]), records, tx[4])
    for row in _project_transaction(committed, table, **shape, options=options):
        yield _coerce_variable_decimal_values(row, table, options)


_HOST_SHARD_TABLE_COLUMN_FIELDS = ("columns", "catalog_columns", "unsupported_columns")


def _wire_table(table: Table) -> dict[str, Any]:
    # Docstring: ``table`` as plain data. The merged deployment defines Table inside a
    # function, so it can't be pickled by name between processes; Table(**fields) rebuilds it.

    data = {}
    for item in dataclasses.fields(table):
        value = getattr(table, item.name)
        if item.name in _HOST_SHARD_TABLE_COLUMN_FIELDS:
            value = [dataclasses.asdict(column) for column in value]
        data[item.name] = value
    return data


def _ensure_key_columns_exist(table: Table) -> None:
    # Docstring: Fail when a carried key names a column the catalog no longer has.
    #
    # A primary.keys override or a nullable-index promotion is carried as listed, so a
    # key column dropped at the source would otherwise outlive the refresh and every row
    # would then key on NULL.

    known = {column.name for column in table.columns}
    missing = [key for key in table.primary_keys if key not in known]
    if missing:
        # 373: Key column(s) {} of '{}' no longer exist at the source; run a full refresh
        raise InformixError(_m(373, (", ".join(missing)), table.exposed_name))


def _wildcard_key(columns: Iterable[Column], excepted: Iterable[str]) -> list[str]:
    # Docstring: The names of ``columns`` a wildcard key covers: all of them, in order, but
    # the ``excepted`` ones of a "* except(...)" key.
    #
    # Matched ignoring case, as Informix folds an undelimited identifier to lower case, so
    # "* except(Note)" leaves out a column catalogued as ``note``.

    folded = {name.casefold() for name in excepted or ()}
    return [column.name for column in columns if column.name.casefold() not in folded]


def _ensure_excepted_columns_exist(table: Table, excepted: Iterable[str]) -> None:
    # Docstring: Fail when a "* except(...)" key names a column the table doesn't have.
    #
    # Checked against every catalog column, those the column selection or an unsupported
    # type leaves out included, and ignoring case as _wildcard_key matches, so a typo fails
    # instead of quietly keeping the column it meant in the key. After a named column is
    # dropped at the source, take it out of the list: the key stays as it was, so the
    # schema transition accepts that edit. A column still to be added can't be named
    # ahead; add it to the list once it exists, before the pipeline restarts.

    known = {column.name.casefold() for column in table.catalog_columns or table.columns}
    missing = [name for name in excepted or () if name.casefold() not in known]
    if missing:
        # 374: Option '{}' excepts column(s) that '{}' does not have: {}
        raise InformixError(_m(374, _PRIMARY_KEYS_OPTION, table.exposed_name, (", ".join(missing))))


def _carry_key_override(fresh: Table, overridden: Table) -> Table:
    # Docstring: Carry a ``primary.keys`` override from ``overridden`` onto a re-read ``fresh``
    # table.
    #
    # An explicit key list is preserved as-is, with its adopted key-index directions. A
    # wildcard key is re-expanded to ``fresh``'s columns, less any its except(...) names,
    # keeping the directions only when the key is unchanged. A name whose column was
    # dropped fails, as it does when the option is applied.

    keys = overridden.primary_keys
    descending = overridden.key_descending
    if overridden.key_wildcard:
        _ensure_excepted_columns_exist(fresh, overridden.key_wildcard_except)
        keys = tuple(_wildcard_key(fresh.columns, overridden.key_wildcard_except))
        if not keys:
            # 192: Option '{}' excepts every column of '{}', leaving no key
            raise InformixError(_m(192, _PRIMARY_KEYS_OPTION, fresh.exposed_name))
        if keys != overridden.primary_keys:
            descending = ()
    return replace(
        fresh,
        primary_keys=keys,
        key_override=True,
        key_wildcard=overridden.key_wildcard,
        key_wildcard_except=overridden.key_wildcard_except,
        key_descending=descending,
        # As the option was applied: a key a nullable index gave the table before it,
        # which the catalog's re-read no longer has, still makes the option's key not its
        # only one.
        key_only_from_option=overridden.key_only_from_option and not fresh.primary_keys,
    )


def _recorded_transforms(recorded: tuple | None) -> tuple | None:
    # Docstring: Parse recorded (column, canonical) transforms back to (column, text, operand).

    if recorded is None:
        return None
    return tuple(
        (
            name,
            canonical,
            _RowFilterParser(canonical, _TRANSFORM_COLUMNS_OPTION, "transform").parse_expression(),
        )
        for name, canonical in recorded
    )


def _carry_table_options(fresh: Table, previous: Table) -> Table:
    # Docstring: Re-apply ``previous``'s option-derived state to ``fresh``, re-read from
    # the catalog.
    #
    # A catalog read knows nothing of table options, so without this a refresh would
    # revert a column selection, a primary.keys override, a nullable-index promotion, or a
    # row_filter, change the fingerprint, and read as drift. The selection runs first so a
    # wildcard key re-expands over the selected columns only.

    fresh = _apply_column_selection(fresh, previous.column_selection)
    # The key the carry below gives ``fresh``: the override or promotion carried, else
    # the catalog's; a wildcard keys on whatever is ingested.
    if previous.key_wildcard:
        key = None
    elif previous.key_override or previous.key_from_nullable_index:
        key = previous.primary_keys
    else:
        key = fresh.primary_keys
    fresh = _leave_out_unsupported_columns(fresh, key)
    if previous.key_override:
        # A wildcard key is re-expanded to the fresh columns instead of kept as listed.
        fresh = _carry_key_override(fresh, previous)
    elif previous.key_from_nullable_index and not fresh.primary_keys and fresh.nullable_index_key:
        # The catalog re-derives the table as key-less (no all-NOT-NULL index), so without
        # this the promoted key -- and its directions -- would be dropped and the
        # key-order guard would trip mid-copy. Promoted again from this read, as the
        # option does: copied from the earlier one, an index dropped or replaced since, or
        # a primary key added, read as no change, and the key drift went unseen.
        fresh = replace(
            fresh,
            primary_keys=fresh.nullable_index_key,
            key_descending=fresh.nullable_index_descending,
            key_from_nullable_index=True,
        )
    _ensure_key_columns_exist(fresh)
    _ensure_selected_keys(fresh)
    fresh = _apply_row_filter(fresh, previous.row_filter)
    fresh = _apply_column_renames(fresh, previous.column_renames)
    if previous.decimal_targets is not None:
        # Those of the columns still there: a dropped column takes its entry with it, and
        # one the table gained takes the table-wide type, which the catalog doesn't know.
        known = {column.name for column in previous.columns}
        entries = dict(previous.decimal_targets)
        targets = []
        for column in fresh.columns:
            if not _is_variable_scale_decimal(column):
                continue
            if column.name in entries:
                targets.append((column.name, entries[column.name]))
            elif column.name not in known and previous.decimal_default is not None:
                targets.append((column.name, previous.decimal_default))
        fresh = replace(
            fresh, decimal_targets=tuple(sorted(targets)), decimal_default=previous.decimal_default
        )
    carried = _recorded_transforms(previous.column_transforms)
    return _apply_column_transforms(fresh, carried, None, key_id=previous.transform_key_id)
