"""The changes an incremental copy that follows the stream holds, judged out of the stream."""

from __future__ import annotations

import math
from dataclasses import replace

from databricks.labs.community_connector.sources.informix.informix_keys import (
    _coerce_variable_decimal_values,
    _framework_row,
    _index_scan_key,
    _index_scan_key_text,
    _index_scan_order,
)
from databricks.labs.community_connector.sources.informix.informix_options import (
    _SPILL_DELETE_OPS,
    COMMIT_LSN,
    COMMIT_TIME,
    CURSOR,
    OP,
    TX_ID,
)
from databricks.labs.community_connector.sources.informix.informix_table_rows import (
    _judge_spilled_pages,
    _judged_record,
)
from databricks.labs.community_connector.sources.informix.informix_transactions import (
    _operation,
    _record_matches,
    _refuse_altered_changes,
)
from databricks.labs.community_connector.sources.informix.informix_unload import (
    _decode_snapshot_stage_value,
)


def _channel_spilled_parts(tx, shape_table, deletes: bool, tombstones: bool):
    # Docstring: ``(matching, active)`` SPILLED parts of ``tx`` for ``shape_table``.
    #
    # ``matching`` names every run belonging to the table (so _note_spilled_runs registers
    # the channel); ``active`` drops runs whose ops cannot land a row on this channel
    # (INSERT-only runs on the delete channel, DELETE-only runs without tombstones).

    matching = [part for part in tx.spilled if _record_matches(part, shape_table)]
    if deletes:
        active = [
            part
            for part in matching
            if part.get("ops") is None or _SPILL_DELETE_OPS.intersection(part["ops"])
        ]
    elif not tombstones:
        active = [part for part in matching if part.get("ops") != ["DELETE"]]
    else:
        active = matching
    return matching, active


def _copy_with_states(copy: dict, states: dict) -> dict:
    # Docstring: ``copy`` with each window's judged key states replaced by ``states``.

    windows = [
        [*window[:5], states[window[0]]] if states.get(window[0]) else window[:5]
        for window in copy["windows"]
    ]
    return {**copy, "windows": windows}


class _CopyJudgeMixin:
    def _judge_stream_prefix(
        self,
        table,
        shape_table,
        checkpoint,
        copy,
        options,
        recovered,
        reached,
        stop_lsn,
        deletes: bool,
        tombstones: bool,
    ):
        # Docstring: Judge only the in-memory prefix of ``recovered`` ahead of the first
        # active spilled transaction (or ``stop_lsn``), deferring spilled-page Volume reads
        # until the consumption loop actually consumes a spilled transaction.

        prefix_end = len(recovered)
        for index, tx in enumerate(recovered):
            if stop_lsn is not None and tx.commit_lsn > stop_lsn:
                prefix_end = index
                break
            _, active = _channel_spilled_parts(tx, shape_table, deletes, tombstones)
            if active:
                prefix_end = index
                break
        prefix = self._drop_scanned_changes(
            table,
            checkpoint,
            options,
            recovered[:prefix_end],
            reached,
            bound=stop_lsn,
            judge_spilled=False,
            all_transactions=recovered,
        )
        marks = None
        if not deletes and isinstance(copy, dict) and copy.get("exact"):
            prefix, marks = self._judge_copied_changes(table, copy, options, prefix, stop_lsn)
        return [*prefix, *recovered[prefix_end:]], marks, prefix_end

    def _judge_one_spilled_tx(
        self, table, checkpoint, copy, options, recovered, index: int, reached, stop_lsn, marks
    ):
        # Docstring: Lazily judge ``recovered[index]``, the spilled transaction the batch is
        # about to consume, updating ``marks`` for ``index + 1``.
        #
        # The batch consumed every transaction before it, so ``marks[index]`` holds what the
        # prefix left the copy's windows. The scan's state is read over all of ``recovered``,
        # as the prefix's call read it.

        (tx,) = self._drop_scanned_changes(
            table,
            checkpoint,
            options,
            [recovered[index]],
            reached,
            bound=stop_lsn,
            judge_spilled=True,
            all_transactions=recovered,
        )
        if marks is not None and isinstance(copy, dict) and copy.get("exact"):
            seeded = _copy_with_states(copy, marks[index])
            (tx,), tx_marks = self._judge_copied_changes(table, seeded, options, [tx], stop_lsn)
            marks = [*marks[: index + 1], tx_marks[1]]
        return tx, marks

    def _judge_copied_changes(self, table, copy, options, transactions, bound):
        # Docstring: _drop_copied_changes over the transactions a batch can take, those that
        # committed at or below its ``bound``; the rest follow unjudged, for the batch to stop
        # at, as the copy that judges them is the one the batch began with.

        within = len(transactions)
        if bound is not None:
            within = next(
                (index for index, tx in enumerate(transactions) if tx.commit_lsn > bound), within
            )
        kept, marks = self._drop_copied_changes(table, copy, options, transactions[:within])
        return [*kept, *transactions[within:]], marks

    # pylint: disable-next=too-many-locals,too-many-statements
    def _drop_copied_changes(self, table, copy, options, transactions):
        # Docstring: ``transactions`` without the changes an incremental copy that follows the
        # stream holds or will hold (see _copy_chunk), and what each window of its chunks has
        # judged before each of them and after the last.
        #
        # On the append path nothing merges what the copy and the stream both hold. A change
        # to a key the copy has yet to read is the chunk's that will read it, and one to a key
        # above the copy's bound the stream's alone. A chunk holds each change to its keys
        # that committed before its window and none that committed after it. Of those that
        # committed during it, it read each key once, so it holds the key's first changes in
        # commit order, up to the first whose image before or after is the key's staged row;
        # the rest are the stream's. What a window has judged rides in the offset, so a batch
        # can end inside one; a key the staged row fits none of fails it once it closes.

        keys = list(table.primary_keys)
        descending = (
            list(table.key_descending)
            if len(table.key_descending) == len(keys)
            else [False] * len(keys)
        )
        scope, schema_id = copy["exact"]

        def order(row):
            return _index_scan_order(_index_scan_key(row, keys), descending)

        def cursor(value):
            return order(dict(zip(keys, _decode_snapshot_stage_value(value))))

        # No top for a table empty at its bound: every key is above it.
        top = copy["max_pk"] and cursor(copy["max_pk"])
        at = copy["last_pk"] and cursor(copy["last_pk"])
        windows = [
            (
                window[0],
                window[1] and cursor(window[1]),
                window[2] and cursor(window[2]),
                *map(int, window[3:5]),
            )
            for window in copy["windows"]
        ]
        pages: dict[int, dict] = {}
        states = {window[0]: dict(window[5] if window[5:] else {}) for window in copy["windows"]}
        marks = [states]
        connector_columns = {CURSOR, COMMIT_LSN, TX_ID, OP, COMMIT_TIME}

        def same(image, row) -> bool:
            # Whether a change's image is a staged row, shaped alike, by the columns of both.
            if image is None or row is None:
                return image is row
            shaped = _framework_row(_coerce_variable_decimal_values(image, table, options))
            # A NaN is its own value here, as the staged and landed keys take it: unequal to
            # itself, a staged row with one fitted neither image of the change that made it.
            return all(
                shaped[name] == value
                or (
                    isinstance(value, float)
                    and isinstance(shaped[name], float)
                    and math.isnan(value)
                    and math.isnan(shaped[name])
                )
                for name, value in row.items()
                if name in shaped and name not in connector_columns
            )

        def dropped(tx, row, old, new) -> bool:
            # Whether the copy holds the change of ``row``'s key from ``old`` to ``new``.
            nonlocal states
            point = order(row)
            if top is not None and point <= top and not copy["done"] and (at is None or point > at):
                return True
            for number, low, high, before, after in windows:
                if (low is None or point > low) and (high is None or point <= high):
                    break
            else:
                return False
            if not before < tx.commit_lsn <= after:
                return tx.commit_lsn <= before
            if number not in pages:
                # The bound's window (-1) holds no row.
                pages[number] = {
                    _index_scan_key(item, keys): item
                    for item in _decode_snapshot_stage_value(
                        self._read_snapshot_stage_page_record(
                            table, scope, schema_id, int(copy["boundary_lsn"]), number
                        )["rows"]
                        if number >= 0
                        else []
                    )
                }
            held = pages[number].get(_index_scan_key(row, keys))
            key = _index_scan_key_text(_index_scan_key(row, keys))
            if states is marks[-1]:
                states = {number: dict(state) for number, state in states.items()}
            state = states[number]
            if state.get(key) or same(old, held):
                state[key] = 1
                return False
            state[key] = int(same(new, held))
            return True

        def decide(tx, record):
            # What the copy holds of ``record``: nothing (None), all of it ("drop"), or of an
            # UPDATE that moved its row from one key to another, all but the half it goes on
            # as ("insert" or "delete": see _judged_record).
            op = _operation(record)
            old = record.get("before", record.get("row") if op == "DELETE" else None)
            new = record.get("after", record.get("row") if op == "INSERT" else None)
            if not _record_matches(record, table) or old is new is None:
                return None
            if None in (old, new) or _index_scan_key(old, keys) == _index_scan_key(new, keys):
                return "drop" if dropped(tx, old or new, old, new) else None
            # A key-changing UPDATE: each half by its own key, as the DELETE or the INSERT
            # it is to that key.
            gone, come = dropped(tx, old, old, None), dropped(tx, new, None, new)
            if gone and come:
                return "drop"
            return "insert" if gone else "delete" if come else None

        kept = []
        for tx in transactions:
            _refuse_altered_changes(tx.records, keys, table, self.options)
            records, changed = [], False
            for record in tx.records:
                action = decide(tx, record)
                changed = changed or action is not None
                judged = _judged_record(record, action)
                if judged is not None:
                    records.append(judged)
            spilled = tx.spilled
            # A spilled transaction's changes are on its staged pages: judged page by page,
            # in log order as these are, while the copy runs or a window it committed before
            # the end of is open, as a chunk holds the changes that committed before its
            # window as well as some of those during it. One after every open window is the
            # stream's alone.
            if any(_record_matches(part, table) for part in tx.spilled) and (
                not copy["done"] or any(tx.commit_lsn <= w[4] for w in windows)
            ):
                spilled = _judge_spilled_pages(
                    self._stream_staged_page_for,
                    tx,
                    tx.spilled,
                    table,
                    lambda record, tx=tx: decide(tx, record),
                    lambda page: _refuse_altered_changes(page, keys, table, self.options),
                )
                changed = changed or spilled != tx.spilled
            kept.append(replace(tx, records=tuple(records), spilled=spilled) if changed else tx)
            marks.append(states)
        return kept, marks
