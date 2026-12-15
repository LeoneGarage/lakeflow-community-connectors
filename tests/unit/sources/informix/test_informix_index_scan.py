"""Tests of informix_index_scan.py.

The index-ordered snapshot scan and the copy's change filters.
"""

from __future__ import annotations

import collections
import dataclasses
import hashlib
import json
import os
import random as random_module
import tempfile
import unittest
from unittest import mock

from informix_test_support import (
    FakeBridge,
    InformixError,
    InformixLakeflowConnect,
    LakeflowContractCase,
    PurePythonInformixBridge,
    Table,
    _drain_snapshots_inline,
    _IndexScanSource,
    _KeyedIndexScanSource,
    _KeylessIndexBridge,
    _LaggingIndexScanSource,
    _OfflineLakebase,
    _OwnKeyIndexScanSource,
    _read_cdc_directly,
    _schema_fingerprint,
    _ScriptedEndSource,
    _spill_poll_records,
    _stream_offset,
    _table,
    informix_module,
)


class IndexScanContractTests(LakeflowContractCase):
    """The contract suite's tests of index_scan: run against the in-memory bridge."""

    def test_the_keys_read_again_at_the_end_each_show_the_drain_is_live(self):
        # The rows of each key in doubt are read again, a query a key, with no word to the
        # drain's watchdog: many keys outlasted a short connection.wait.timeout.seconds, and
        # the drain was failed as hung (280).
        read_keys = 0
        for seed in range(12):
            events: list[str] = []
            source = _IndexScanSource(random_module.Random(seed))
            key_rows = source.key_rows

            def recording_key_rows(*args, _key_rows=key_rows, _events=events, **kwargs):
                _events.append("key")
                return _key_rows(*args, **kwargs)

            source.key_rows = recording_key_rows
            make = self.connector

            def connector(*args, _make=make, _events=events, **kwargs):
                made = _make(*args, **kwargs)
                made._drain_progress = lambda: _events.append("ping")
                return made

            with mock.patch.object(self, "connector", connector):
                self._index_scan(source, 8)
            read_keys += events.count("key")
            with self.subTest(seed=seed):
                self.assertNotIn("key key", " ".join(events))
        self.assertGreater(read_keys, 1)

    def test_a_keyed_change_log_snapshot_and_the_stream_after_it_add_up_to_the_table(self):
        # A table with a key of its own on the append path took the plain key-paged
        # snapshot, and its stream started at the snapshot's page-start LSN unfiltered: a
        # change on that page, or one to a key whose page had been read before it
        # committed, was in its change log twice. It now takes the index-ordered snapshot by
        # its key, which follows the table's changes, and the stream drops those the pages
        # hold. The source commits at random between the scan's calls; the staged rows and
        # the changes the stream keeps must give the final table.
        def net(staged, transactions):
            result = collections.Counter(_IndexScanSource.text(row) for row in staged)
            for tx in transactions:
                for record in tx.records:
                    before = record.get(
                        "before", record.get("row") if record["op"] == "DELETE" else None
                    )
                    after = record.get(
                        "after", record.get("row") if record["op"] == "INSERT" else None
                    )
                    if before is not None:
                        result[_IndexScanSource.text(before)] -= 1
                    if after is not None:
                        result[_IndexScanSource.text(after)] += 1
            return result

        overlapped = settled = 0
        options = {"append.only.ingestion": "true"}
        for seed in range(80):
            random = random_module.Random(7000 + seed)
            source = _OwnKeyIndexScanSource(random, quiet=seed % 3 == 1)
            table = Table.parse(_table(primary_keys=("id",)), "demo")
            with mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0):
                boundary, staged, scan, connector, table = self._index_scan(
                    source, random.choice([3, 5]), table=table, options=options
                )
            self.assertEqual(scan["index_scan"]["keys"], ["id"], f"seed {seed}")
            settled += bool(scan["index_scan"]["suppress"])
            transactions = informix_module._transaction_batch(source.history(boundary))[0]
            connector._read_snapshot_stage_manifest = lambda *_, _scan=scan: _scan
            connector._offset_scopes = lambda checkpoint: ("scope", "scope")
            kept = connector._drop_scanned_changes(
                table, {"commit_lsn": str(boundary), "schema_id": "s"}, options, transactions
            )
            expected = collections.Counter(source.rows_as_text())
            result = net(staged, kept)
            self.assertEqual(+result, expected, f"seed {seed}")
            self.assertFalse(-result, f"seed {seed}")
            # The stream's every change from the snapshot LSN on, unfiltered, as before.
            overlapped += net(staged, transactions) != expected
        self.assertGreater(overlapped, 10)
        self.assertGreater(settled, 5)

    def test_an_index_scan_judges_a_spilled_transaction_as_one_in_memory(self):
        # A transaction over cdc.spill.records that committed during the scan was refused
        # (433): its changes were on staged pages, not here to judge one by one. Its pages are
        # now judged in log order as an in-memory transaction's records are. The seeded scans
        # of the tests below, keyless and keyed by the table's own key, with every
        # transaction of two changes or more spilled over pages of two records: each keeps,
        # page by page, what it kept in memory.
        def left(connector, tx):
            # ``tx``'s changes as the stream lands them: its records, then its pages'.
            records = list(tx.records)
            for part in tx.spilled:
                for page in range(part["pages"]):
                    judged = (part.get("judged") or {}).get(str(page)) or {}
                    actions = {
                        int(lsn): action
                        for action in informix_module._JUDGED_ACTIONS
                        for lsn in judged.get(action, ())
                    }
                    for record in informix_module._spilled_page_records(
                        connector._stream_staged_page_for, part, page, tx.tx_id, tx.begin_lsn
                    ):
                        record = informix_module._judged_record(
                            record, actions.get(int(record["lsn"]))
                        )
                        if record is not None:
                            records.append(record)
            return [{name: value for name, value in r.items() if name != "table"} for r in records]

        spilled = 0
        for seed in range(80):
            keyed = seed % 2 == 1
            if keyed:
                random = random_module.Random(7000 + seed)
                source = _OwnKeyIndexScanSource(random, quiet=seed % 3 == 1)
                table = Table.parse(_table(primary_keys=("id",)), "demo")
                options, sizes = {"append.only.ingestion": "true"}, [3, 5]
            else:
                random = random_module.Random(seed)
                source = _IndexScanSource(
                    random, descending=seed % 3 == 0, quiet=seed % 3 == 1, nulls=seed % 2 == 0
                )
                table, options, sizes = None, {}, [3, 5, 50]
            with mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0):
                boundary, _staged, scan, connector, table = self._index_scan(
                    source, random.choice(sizes), table=table, options=options
                )
            records = source.history(boundary)
            connector._read_snapshot_stage_manifest = lambda *_, _scan=scan: _scan
            connector._offset_scopes = lambda checkpoint: ("scope", "scope")
            checkpoint = {"commit_lsn": str(boundary), "schema_id": "s"}
            in_memory = connector._drop_scanned_changes(
                table, checkpoint, options, informix_module._transaction_batch(records)[0]
            )
            capture = informix_module._capture_descriptor(table)
            with mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2):
                spill = connector._cdc_spill([capture])
                spill.threshold = 1
                paged = _spill_poll_records(records, spill, capture["logical_identity"])
            judged = connector._drop_scanned_changes(
                table, checkpoint, options, informix_module._transaction_batch(paged)[0]
            )
            self.assertEqual(len(judged), len(in_memory), f"seed {seed}")
            for memory_tx, paged_tx in zip(in_memory, judged):
                self.assertEqual(left(connector, paged_tx), list(memory_tx.records), f"seed {seed}")
                spilled += bool(paged_tx.spilled)
        self.assertGreater(spilled, 100)

    def test_an_index_scan_and_the_stream_after_it_add_up_to_the_table(self):
        # snapshot.scan=index: a keyless change log's snapshot and the stream that replays
        # every commit after its snapshot LSN must not overlap, or the log holds duplicate
        # or missing rows. The source here commits transactions at random between every
        # call the scan makes, and reports its log position to the page only, as Informix
        # does. Whatever the interleaving, the staged rows plus the changes the stream keeps
        # must give the final table, duplicates included.
        dropped = settled_nulls = 0
        for seed in range(120):
            random = random_module.Random(seed)
            # A third of them on a quiet log, where no poll proves anything: the scan's
            # waits for proof run out, and it settles its keys on idle polls.
            quiet = seed % 3 == 1
            # Half of them with rows that have no value in the index column.
            source = _IndexScanSource(
                random, descending=seed % 3 == 0, quiet=quiet, nulls=seed % 2 == 0
            )
            with mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0):
                boundary, staged, scan, connector, table = self._index_scan(
                    source, random.choice([3, 5, 50])
                )
            records = source.history(boundary)
            transactions = informix_module._transaction_batch(records)[0]
            connector._read_snapshot_stage_manifest = lambda *_: scan
            connector._offset_scopes = lambda checkpoint: ("scope", "scope")
            kept = connector._drop_scanned_changes(
                table,
                {"commit_lsn": str(boundary), "schema_id": "s"},
                {},
                transactions,
            )
            self.assertEqual([tx.commit_lsn for tx in kept], [tx.commit_lsn for tx in transactions])
            result = collections.Counter(_IndexScanSource.text(row) for row in staged)
            for tx in kept:
                for record in tx.records:
                    before = record.get(
                        "before", record.get("row") if record["op"] == "DELETE" else None
                    )
                    after = record.get(
                        "after", record.get("row") if record["op"] == "INSERT" else None
                    )
                    if before is not None:
                        result[_IndexScanSource.text(before)] -= 1
                    if after is not None:
                        result[_IndexScanSource.text(after)] += 1
            dropped += sum(len(tx.records) for tx in transactions) - sum(
                len(tx.records) for tx in kept
            )
            self.assertEqual(+result, collections.Counter(source.rows_as_text()), f"seed {seed}")
            self.assertFalse(-result, f"seed {seed}")
            # The rows with no id are read once, and again when they changed meanwhile.
            self.assertEqual(bool(getattr(source, "null_reads", 0)), source.nulls)
            settled_nulls += getattr(source, "null_reads", 0) > 1
        # The interleavings do overlap: without the dropped changes the sums are wrong.
        self.assertGreater(dropped, 100)
        self.assertGreater(settled_nulls, 5)

    def test_an_index_scan_waits_for_changes_informix_cdc_hands_over_late(self):
        # Waited for only 30 s, a change the scan's pages may hold that Informix CDC handed
        # over later reached the stream alone, which failed for a full refresh (438). On a
        # log written to since, the scan waits until CDC shows it has read past its end.
        for seed in range(40):
            random = random_module.Random(21000 + seed)
            source = _LaggingIndexScanSource(random, 3, nulls=seed % 2 == 0)
            with mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0):
                boundary, staged, scan, connector, table = self._index_scan(
                    source, random.choice([3, 5, 50])
                )
            transactions = informix_module._transaction_batch(source.history(boundary))[0]
            connector._read_snapshot_stage_manifest = lambda *_: scan
            connector._offset_scopes = lambda checkpoint: ("scope", "scope")
            kept = connector._drop_scanned_changes(
                table, {"commit_lsn": str(boundary), "schema_id": "s"}, {}, transactions
            )
            result = collections.Counter(_IndexScanSource.text(row) for row in staged)
            for tx in kept:
                for record in tx.records:
                    op, row = record["op"], record.get("row")
                    for image, sign in (
                        (record.get("before", row if op == "DELETE" else None), -1),
                        (record.get("after", row if op == "INSERT" else None), 1),
                    ):
                        if image is not None:
                            result[_IndexScanSource.text(image)] += sign
            self.assertEqual(+result, collections.Counter(source.rows_as_text()), f"seed {seed}")
            self.assertFalse(-result, f"seed {seed}")

    def test_an_index_scan_waits_out_idleness_after_a_backlog_on_a_quiet_log(self):
        # The wait on a log nothing has written to ran from the first idle poll, not from
        # the last that brought changes: after a backlog read over more than the proof
        # interval, the next idle poll ended it, and a change Informix CDC handed over
        # after that reached the stream alone (438).
        clock = [0.0]
        source = _ScriptedEndSource(clock)
        with mock.patch.object(informix_module.time, "monotonic", lambda: clock[0]):
            boundary, staged, scan, connector, table = self._index_scan(source, 3)
        self.assertGreater(source.polls, 5)
        transactions = informix_module._transaction_batch(source.history(boundary))[0]
        connector._read_snapshot_stage_manifest = lambda *_: scan
        connector._offset_scopes = lambda checkpoint: ("scope", "scope")
        kept = connector._drop_scanned_changes(
            table, {"commit_lsn": str(boundary), "schema_id": "s"}, {}, transactions
        )
        result = collections.Counter(_IndexScanSource.text(row) for row in staged)
        for tx in kept:
            for record in tx.records:
                result[_IndexScanSource.text(record["row"])] += 1
        self.assertEqual(result, collections.Counter(source.rows_as_text()))

    def test_an_index_scan_adds_up_when_updates_change_the_index_value(self):
        # An UPDATE of the index column takes a row out of one key and puts it into another.
        # The scan may have read either key before the update and the other after it: the
        # row is then in two pages, or in none. Each key settles its own half, and the
        # stream passes on the half the pages do not hold, as a DELETE or an INSERT.
        halves = collections.Counter()
        for seed in range(160):
            random = random_module.Random(5000 + seed)
            source = _IndexScanSource(
                random,
                descending=seed % 3 == 0,
                quiet=seed % 3 == 1,
                nulls=seed % 2 == 0,
                moves=True,
            )
            with mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0):
                boundary, staged, scan, connector, table = self._index_scan(
                    source, random.choice([3, 5, 50])
                )
            transactions = informix_module._transaction_batch(source.history(boundary))[0]
            connector._read_snapshot_stage_manifest = lambda *_: scan
            connector._offset_scopes = lambda checkpoint: ("scope", "scope")
            kept = connector._drop_scanned_changes(
                table, {"commit_lsn": str(boundary), "schema_id": "s"}, {}, transactions
            )
            moved = {
                position
                for tx in transactions
                for record in tx.records
                if record["op"] == "UPDATE" and record["before"]["id"] != record["after"]["id"]
                for position in (record["lsn"], record["before_lsn"])
            }
            result = collections.Counter(_IndexScanSource.text(row) for row in staged)
            for tx in kept:
                for record in tx.records:
                    if record["op"] == "UPDATE":
                        result[_IndexScanSource.text(record["before"])] -= 1
                        result[_IndexScanSource.text(record["after"])] += 1
                        continue
                    self.assertNotIn("before_lsn", record)
                    result[_IndexScanSource.text(record["row"])] += (
                        1 if record["op"] == "INSERT" else -1
                    )
                    halves[record["op"]] += record["lsn"] in moved
            self.assertEqual(+result, collections.Counter(source.rows_as_text()), f"seed {seed}")
            self.assertFalse(-result, f"seed {seed}")
        # Both halves do go on alone: the removal from a key read early, and the arrival
        # in one read early.
        self.assertGreater(halves["DELETE"], 10)
        self.assertGreater(halves["INSERT"], 10)

    def test_another_tables_changes_in_a_shared_transaction_are_left_to_the_projection(self):
        # A shared shard hands each table the whole transaction. Read as this table's, the
        # other table's row, without the index column, failed with a KeyError (and one with
        # it named a change the manifest did not, for a full refresh).
        scan = {
            "index_scan": {
                "keys": ["id"],
                "descending": [False],
                "pages": [[None, 100, 110]],
                "end": 210,
                "suppress": [],
                "keep": [],
                "settled": [],
                "time": None,
            }
        }
        connector = self.connector(_IndexScanSource(random_module.Random(1)))
        connector._read_snapshot_stage_manifest = lambda *_: scan
        connector._offset_scopes = lambda checkpoint: ("scope", "scope")
        keyless = Table.parse(_table(primary_keys=()), "demo")
        other = {
            "op": "INSERT",
            "tx_id": 1,
            "lsn": 151,
            "table": "demo.app.audit",
            "row": {"note": "x"},
        }
        transactions = informix_module._transaction_batch(
            [
                {"op": "BEGIN", "tx_id": 1, "lsn": 150},
                other,
                {"op": "COMMIT", "tx_id": 1, "lsn": 152},
            ]
        )[0]
        (tx,) = connector._drop_scanned_changes(
            keyless, {"commit_lsn": "90", "schema_id": "s"}, {}, transactions
        )
        self.assertEqual(list(tx.records), [other])

    def test_an_index_scan_reads_a_moved_row_of_a_keyed_table_once_more(self):
        # A table keyed by primary.keys on the append path follows its changes during the
        # scan too, and its rows are told apart by that key. An UPDATE of the index column
        # can leave one row in two pages, or in a page that already holds a later change
        # to it, and no half of the UPDATE puts that right. Every copy of such a row is
        # left out of the pages, the row is read once more at the end into a page of its
        # own, and the stream keeps its changes from that read on. The snapshot then holds
        # each row once, and with the stream it nets to the table exactly.
        repaired = moved_rows = 0
        for seed in range(200):
            random = random_module.Random(9000 + seed)
            source = _KeyedIndexScanSource(
                random, descending=seed % 3 == 0, quiet=seed % 3 == 1, nulls=seed % 2 == 0
            )
            raw = _table(primary_keys=())
            raw["columns"][0]["nullable"] = source.nulls
            raw["columns"].append({"name": "note", "type_name": "VARCHAR", "length": 20})
            table = dataclasses.replace(
                Table.parse(raw, "demo"), primary_keys=("value",), key_only_from_option=True
            )
            options = {"append.only.ingestion": "true"}
            pages: dict = {}
            with mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0):
                boundary, _staged, scan, connector, table = self._index_scan(
                    source, random.choice([3, 5, 50]), table=table, options=options, pages=pages
                )
            moved = scan["index_scan"]["moved"]
            served = [
                row
                for index in sorted(pages)
                for row in pages[index]
                if not moved or json.dumps([row["value"]]) not in moved["pages"].get(str(index), ())
            ]
            # The page they were read into again holds them, and leaves none of them out.
            self.assertTrue(not moved or str(moved["page"]) not in moved["pages"])
            # The scan says how many staged copies the pages leave out, so that the
            # snapshot's row count is that of the rows served.
            staged_count = sum(len(rows) for rows in pages.values())
            self.assertEqual(
                staged_count - scan.get("left_out_rows", 0), len(served), f"seed {seed}"
            )
            names = collections.Counter(row["value"] for row in served)
            self.assertEqual(set(names.values()) - {1}, set(), f"seed {seed}")
            repaired += bool(moved and moved["page"] is not None)
            moved_rows += len(moved["rows"]) if moved else 0
            transactions = informix_module._transaction_batch(source.history(boundary))[0]
            connector._read_snapshot_stage_manifest = lambda *_: scan
            connector._offset_scopes = lambda checkpoint: ("scope", "scope")
            kept = connector._drop_scanned_changes(
                table, {"commit_lsn": str(boundary), "schema_id": "s"}, options, transactions
            )
            result = collections.Counter(source.text(row) for row in served)
            for tx in kept:
                for record in tx.records:
                    before = record.get(
                        "before", record.get("row") if record["op"] == "DELETE" else None
                    )
                    after = record.get(
                        "after", record.get("row") if record["op"] == "INSERT" else None
                    )
                    if before is not None:
                        result[source.text(before)] -= 1
                    if after is not None:
                        result[source.text(after)] += 1
            self.assertEqual(+result, collections.Counter(source.rows_as_text()), f"seed {seed}")
            self.assertFalse(-result, f"seed {seed}")
        self.assertGreater(repaired, 50)
        self.assertGreater(moved_rows, 200)

    def test_an_index_scan_of_a_keyed_table_ends_while_its_rows_keep_moving(self):
        # A table whose rows never stop changing index value. Only a move the pages may
        # hold makes a row one to read again: a row that moves after the last page was
        # read is in the pages once, as it was, and the stream brings the move. Counting
        # those too, every round of reads ended with rows that had just moved, and the
        # snapshot failed after twenty (seen live on a table under a steady workload).
        for seed in range(6):
            random = random_module.Random(15000 + seed)
            # Many rows, so that there is always one that has not moved yet.
            source = _KeyedIndexScanSource(
                random,
                rows=600,
                transactions=6000,
                descending=seed % 3 == 0,
                nulls=seed % 2 == 0,
            )
            raw = _table(primary_keys=())
            raw["columns"][0]["nullable"] = source.nulls
            raw["columns"].append({"name": "note", "type_name": "VARCHAR", "length": 20})
            table = dataclasses.replace(
                Table.parse(raw, "demo"), primary_keys=("value",), key_only_from_option=True
            )
            options = {"append.only.ingestion": "true"}
            pages: dict = {}
            with mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0):
                boundary, _staged, scan, connector, table = self._index_scan(
                    source, 100, table=table, options=options, pages=pages
                )
            # The workload was still going when the scan ended.
            self.assertGreater(source.left, 1000, f"seed {seed}")
            moved = scan["index_scan"]["moved"]
            served = [
                row
                for index in sorted(pages)
                for row in pages[index]
                if not moved or json.dumps([row["value"]]) not in moved["pages"].get(str(index), ())
            ]
            names = collections.Counter(row["value"] for row in served)
            self.assertEqual(set(names.values()) - {1}, set(), f"seed {seed}")
            transactions = informix_module._transaction_batch(source.history(boundary))[0]
            connector._read_snapshot_stage_manifest = lambda *_, _scan=scan: _scan
            connector._offset_scopes = lambda checkpoint: ("scope", "scope")
            kept = connector._drop_scanned_changes(
                table, {"commit_lsn": str(boundary), "schema_id": "s"}, options, transactions
            )
            result = collections.Counter(source.text(row) for row in served)
            for tx in kept:
                for record in tx.records:
                    before = record.get(
                        "before", record.get("row") if record["op"] == "DELETE" else None
                    )
                    after = record.get(
                        "after", record.get("row") if record["op"] == "INSERT" else None
                    )
                    if before is not None:
                        result[source.text(before)] -= 1
                    if after is not None:
                        result[source.text(after)] += 1
            self.assertEqual(+result, collections.Counter(source.rows_as_text()), f"seed {seed}")
            self.assertFalse(-result, f"seed {seed}")

    def test_an_index_scan_taken_up_after_a_failure_reads_its_moved_rows_again(self):
        # A scan of a keyed table that fails, while paging or while reading rows again at
        # its end, is taken up from its recorded pages. The follower reads the changes
        # from the snapshot LSN once more, so it finds the rows that changed index value
        # again, and reads them into their page anew.
        resumed = repaired = 0
        for seed in range(80):
            random = random_module.Random(11000 + seed)
            source = _KeyedIndexScanSource(random, descending=seed % 3 == 0, nulls=seed % 2 == 0)
            source.minimum_lsn = lambda: 0
            raw = _table(primary_keys=())
            raw["columns"][0]["nullable"] = source.nulls
            raw["columns"].append({"name": "note", "type_name": "VARCHAR", "length": 20})
            table = dataclasses.replace(
                Table.parse(raw, "demo"), primary_keys=("value",), key_only_from_option=True
            )
            options = {"append.only.ingestion": "true"}
            page_size = random.choice([3, 5])
            # Half fail on a page read, half on a read of single rows after the pages.
            name = "snapshot_chunk" if seed % 2 else "rows_by_values"
            read, calls = getattr(source, name), []
            fail_at = random.randint(2, 6) if seed % 2 else random.randint(1, 2)

            def failing(*args, _read=read, _calls=calls, _fail_at=fail_at, **kwargs):
                _calls.append(1)
                if len(_calls) == _fail_at:
                    raise RuntimeError("the connection is lost")
                return _read(*args, **kwargs)

            setattr(source, name, failing)
            pages: dict = {}
            with mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0):
                try:
                    self._index_scan(
                        source,
                        page_size,
                        table=table,
                        options=options,
                        pages=pages,
                        resumable=f"keyed-{seed}",
                    )
                    continue
                except RuntimeError:
                    pass
                first = dict(pages)
                boundary, _staged, scan, connector, table = self._index_scan(
                    source,
                    page_size,
                    table=table,
                    options=options,
                    pages=pages,
                    resumable=f"keyed-{seed}",
                )
            resumed += bool(first)
            for index, rows in first.items():
                self.assertEqual(pages[index], rows, f"seed {seed}")
            moved = scan["index_scan"]["moved"]
            repaired += bool(moved and moved["page"] is not None)
            served = [
                row
                for index in sorted(pages)
                for row in pages[index]
                if not moved or json.dumps([row["value"]]) not in moved["pages"].get(str(index), ())
            ]
            names = collections.Counter(row["value"] for row in served)
            self.assertEqual(set(names.values()) - {1}, set(), f"seed {seed}")
            transactions = informix_module._transaction_batch(source.history(boundary))[0]
            connector._read_snapshot_stage_manifest = lambda *_, _scan=scan: _scan
            connector._offset_scopes = lambda checkpoint: ("scope", "scope")
            kept = connector._drop_scanned_changes(
                table, {"commit_lsn": str(boundary), "schema_id": "s"}, options, transactions
            )
            result = collections.Counter(source.text(row) for row in served)
            for tx in kept:
                for record in tx.records:
                    before = record.get(
                        "before", record.get("row") if record["op"] == "DELETE" else None
                    )
                    after = record.get(
                        "after", record.get("row") if record["op"] == "INSERT" else None
                    )
                    if before is not None:
                        result[source.text(before)] -= 1
                    if after is not None:
                        result[source.text(after)] += 1
            self.assertEqual(+result, collections.Counter(source.rows_as_text()), f"seed {seed}")
            self.assertFalse(-result, f"seed {seed}")
        self.assertGreater(resumed, 20)
        self.assertGreater(repaired, 10)

    def test_a_snapshot_source_is_held_to_a_volume_path_without_traversal(self):
        # A pipeline author sets snapshot.source per table. It is read as files, on the
        # mount or through the Files API, so it gets the staging location's rule: a path
        # that steps out with ".." could name a file of the compute's own, or another
        # workspace API under the caller's token.
        connector = self.connector(FakeBridge())
        for bad in (
            "/Volumes/../../api/2.0/token/list",
            "/Volumes/main/s/v/../../../x",
            "relative/x",
        ):
            with self.assertRaises(ValueError):
                connector._table_snapshot_source({"snapshot.source": bad})
            with self.assertRaises(ValueError):
                type(connector)._validate_unl_source_options({"snapshot.source": bad})
        self.assertEqual(
            connector._table_snapshot_source({"snapshot.source": "/Volumes/main/s/v/extract/"}),
            "/Volumes/main/s/v/extract",
        )
        self.assertIsNone(connector._table_snapshot_source({}))
        with self.assertRaises(ValueError):
            informix_module._unl_split_read_chunk({"path": "/Volumes/main/s/v/../x.unl"})

    def test_a_parameter_left_blank_is_one_not_set(self):
        # A form sends "" for a field nobody filled in. A number or a flag read from it
        # would fail at once or, later, on a worker. The escape character too: its blank
        # was kept as "no escape processing", which a connection form's unfilled field
        # then gave every load (an empty VARCHAR read as a backslash).
        blank = {
            "port": "",
            "cdc.timeout": "",
            "padVarchar": "",
            "lakebase.database": "",
            "snapshot.unl.escape": "",
        }
        connector = self.connector(FakeBridge(), **blank)
        for name in blank:
            self.assertNotIn(name, connector.options)
        self.assertEqual(connector._unl_field_format({}), ("|", "\\"))
        connector = self.connector(FakeBridge(), **{"snapshot.unl.escape": "None"})
        self.assertEqual(connector._unl_field_format({}), ("|", ""))
        with self.assertRaisesRegex(ValueError, "lakebase.password"):
            self.connector(FakeBridge(), **{"lakebase.password": ""})
        # Blanks are something typed, judged as given, as in a table's options: a number
        # of blanks is no number. A tab is still a delimiter.
        with self.assertRaisesRegex(ValueError, "'cdc.timeout' must be a whole number"):
            self.connector(FakeBridge(), **{"cdc.timeout": " "})
        tabbed = self.connector(FakeBridge(), **{"snapshot.unl.delimiter": "\t"})
        self.assertEqual(tabbed.options["snapshot.unl.delimiter"], "\t")
        for value, message in (("-1", "must be > 0"), ("soon", "must be a number")):
            with self.assertRaisesRegex(ValueError, f"cdc.read.timeout.seconds' {message}"):
                self.connector(FakeBridge(), **{"cdc.read.timeout.seconds": value})

    def test_an_index_scan_refuses_a_change_whose_primary_keys_value_was_changed(self):
        # primary.keys names the rows a moved row is found by and taken out of the pages:
        # read changed, the value found another row, and both left the pages.
        class NulKeySource(_KeyedIndexScanSource):
            def read_changes(self, *args, **kwargs):
                records = super().read_changes(*args, **kwargs)
                for record in records:
                    if record["op"] == "INSERT":
                        record["nul"] = ["value"]
                return records

        raw = _table(primary_keys=())
        raw["columns"].append({"name": "note", "type_name": "VARCHAR", "length": 20})
        table = dataclasses.replace(
            Table.parse(raw, "demo"), primary_keys=("value",), key_only_from_option=True
        )
        with (
            mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0),
            self.assertRaisesRegex(InformixError, "key or index column value, which"),
        ):
            self._index_scan(
                NulKeySource(random_module.Random(9001), transactions=200),
                3,
                table=table,
                options={"append.only.ingestion": "true"},
            )

    def test_an_index_scan_taken_up_after_a_failure_still_adds_up_to_the_table(self):
        # The scan records each page it has read. A second attempt goes on after the last
        # one, under the same snapshot LSN, and reads the table's changes from that LSN
        # again: the pages of both attempts and the stream must still give the table, with
        # the source changing all the while.
        resumed = 0
        for seed in range(60):
            random = random_module.Random(1000 + seed)
            source = _IndexScanSource(random, descending=seed % 3 == 0, nulls=seed % 2 == 0)
            source.minimum_lsn = lambda: 0
            page_size = random.choice([3, 5])
            fail_at = random.randint(2, 6)
            chunk, calls = source.snapshot_chunk, []

            def failing(*args, _chunk=chunk, _calls=calls, _fail_at=fail_at, **kwargs):
                _calls.append(1)
                if len(_calls) == _fail_at:
                    raise RuntimeError("the connection is lost")
                return _chunk(*args, **kwargs)

            source.snapshot_chunk = failing
            pages: dict = {}
            failed = False
            with mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0):
                try:
                    self._index_scan(source, page_size, pages=pages, resumable=f"update-{seed}")
                except RuntimeError:
                    failed = True
                first = dict(pages)
                if failed:
                    # A page staged but not recorded gives way to the second attempt's.
                    boundary, staged, scan, connector, table = self._index_scan(
                        source, page_size, pages=pages, resumable=f"update-{seed}"
                    )
                else:
                    continue
            resumed += bool(first)
            # The pages of the first attempt are kept as they were.
            for index, rows in first.items():
                self.assertEqual(pages[index], rows, f"seed {seed}")
            records = source.history(boundary)
            transactions = informix_module._transaction_batch(records)[0]
            connector._read_snapshot_stage_manifest = lambda *_, _scan=scan: _scan
            connector._offset_scopes = lambda checkpoint: ("scope", "scope")
            kept = connector._drop_scanned_changes(
                table, {"commit_lsn": str(boundary), "schema_id": "s"}, {}, transactions
            )
            result = collections.Counter(_IndexScanSource.text(row) for row in staged)
            for tx in kept:
                for record in tx.records:
                    before = record.get(
                        "before", record.get("row") if record["op"] == "DELETE" else None
                    )
                    after = record.get(
                        "after", record.get("row") if record["op"] == "INSERT" else None
                    )
                    if before is not None:
                        result[_IndexScanSource.text(before)] -= 1
                    if after is not None:
                        result[_IndexScanSource.text(after)] += 1
            self.assertEqual(+result, collections.Counter(source.rows_as_text()), f"seed {seed}")
            self.assertFalse(-result, f"seed {seed}")
        # Most attempts had staged pages to go on from.
        self.assertGreater(resumed, 20)

    def test_the_stream_keeps_every_change_once_past_an_index_scans_end(self):
        source = _IndexScanSource(random_module.Random(7))
        boundary, _staged, scan, connector, table = self._index_scan(source, 5)
        end = scan["index_scan"]["end"]
        transactions = informix_module._transaction_batch(
            [
                {"op": "BEGIN", "tx_id": 1, "lsn": end + 1},
                {"op": "INSERT", "tx_id": 1, "lsn": end + 2, "row": {"id": 1, "value": "a"}},
                {"op": "COMMIT", "tx_id": 1, "lsn": end + 3},
            ]
        )[0]
        connector._read_snapshot_stage_manifest = lambda *_: scan
        connector._offset_scopes = lambda checkpoint: ("scope", "scope")
        kept = connector._drop_scanned_changes(
            table,
            {"commit_lsn": str(boundary), "schema_id": "s"},
            {},
            transactions,
        )
        self.assertEqual(kept, transactions)
        # A table read through the cursor, or one with a key, asks for no manifest.
        connector._read_snapshot_stage_manifest = None
        self.assertIs(
            connector._drop_scanned_changes(
                table, {"commit_lsn": "1"}, {"snapshot.scan": "cursor"}, transactions
            ),
            transactions,
        )
        self.assertIs(
            connector._drop_scanned_changes(
                Table.parse(_table(), "demo"), {"commit_lsn": "1"}, {}, transactions
            ),
            transactions,
        )

    def test_a_scan_that_recorded_no_page_is_not_gone_on_from(self):
        # The scan's record is begun before its first page: one that gave way to a plain
        # snapshot (over a million NULL index rows) or failed first left a record of no
        # page, taken up as progress, its boundary and commit time those of a snapshot
        # that read none of it.
        connector = self.connector(_KeylessIndexBridge())
        table = Table.parse(_table(primary_keys=()), "demo")
        scope = connector._pipeline_scope()
        schema_id = "a" * 32
        index = (["id"], [False])
        begin, _page = connector._scan_progress_writer(table, scope, schema_id, index, 1, 90)
        begin(95)
        self.assertIsNone(connector._scan_resume_state(table, scope, schema_id, 90, index))

    def test_a_stray_directory_beside_a_scans_pages_is_left_alone(self):
        # Its name taken for a page by isdigit(), "page-²" failed int() and the resume.
        connector = self.connector(_KeylessIndexBridge())
        table = Table.parse(_table(primary_keys=()), "demo")
        scope = connector._pipeline_scope()
        schema_id = "a" * 32
        index = (["id"], [False])
        begin, page = connector._scan_progress_writer(table, scope, schema_id, index, 1, 90)
        begin(100)
        page(
            100,
            0,
            {"index": 0, "rows": 2, "bound": None, "before": 90, "after": 100, "cursor": None},
        )
        runs = os.path.join(
            connector._snapshot_stage_namespace(table, scope, schema_id), "runs", "100"
        )
        for name in ("page-00000000", "page-²"):
            os.makedirs(os.path.join(runs, name))
            open(os.path.join(runs, name, "data.json.gz"), "wb").close()
        resume = connector._scan_resume_state(table, scope, schema_id, 90, index)
        self.assertEqual(resume["staged"], 1)
        self.assertTrue(os.path.isdir(os.path.join(runs, "page-²")))

    def test_a_scan_whose_staged_pages_are_gone_starts_again(self):
        # The scan's records were kept while the pages they name were not (removed by hand,
        # or a sweep that kept one and not the other): resumed, a keyless table never opens
        # its first and last pages, so it published a manifest of pages that are not there,
        # and every serve failed (221) until a full refresh.
        connector = self.connector(_KeylessIndexBridge())
        table = Table.parse(_table(primary_keys=()), "demo")
        scope = connector._pipeline_scope()
        schema_id = "a" * 32
        index = (["id"], [False])
        runs = os.path.join(
            connector._snapshot_stage_namespace(table, scope, schema_id), "runs", "100"
        )
        for staged in ((), (1,), (0, 1)):
            with self.subTest(pages_there=staged):
                begin, page = connector._scan_progress_writer(table, scope, schema_id, index, 1, 90)
                begin(100)
                page(
                    100,
                    0,
                    {
                        "index": 0,
                        "rows": 2,
                        "bound": [1],
                        "before": 90,
                        "after": 100,
                        "cursor": None,
                    },
                )
                page(
                    100,
                    1,
                    {
                        "index": 1,
                        "rows": 2,
                        "bound": None,
                        "before": 100,
                        "after": 100,
                        "cursor": None,
                    },
                )
                for number in staged:
                    os.makedirs(os.path.join(runs, f"page-{number:08d}"))
                    with open(os.path.join(runs, f"page-{number:08d}", "data.json.gz"), "wb"):
                        pass
                resume = connector._scan_resume_state(table, scope, schema_id, 90, index)
                if len(staged) < 2:
                    self.assertIsNone(resume)
                    # The scan begins again, and the pages left give way as well, with
                    # the records that named them.
                    self.assertEqual(os.listdir(runs) if os.path.isdir(runs) else [], [])
                    self.assertIsNone(
                        connector._scan_resume_state(table, scope, schema_id, 90, index)
                    )
                else:
                    self.assertEqual(resume["staged"], 2)

    def test_a_refused_scan_resume_takes_its_records_and_pages_with_it(self):
        # Refused for another index, a corrupt head, the log no longer kept or reinitialized
        # since, or no page recorded, the records and the pages staged at the boundary
        # stayed: on a quiet log the next scan took the same boundary, its first page
        # conflicted with the one left (218) on every retry, and the records, beside
        # another attempt's pages, were taken for its own.
        connector = self.connector(_KeylessIndexBridge())
        table = Table.parse(_table(primary_keys=()), "demo")
        scope = connector._pipeline_scope()
        schema_id = "a" * 32
        index = (["id"], [False])
        runs = os.path.join(
            connector._snapshot_stage_namespace(table, scope, schema_id), "runs", "100"
        )
        directory = connector._scan_progress_directory(table, scope, schema_id, 100)
        bridge = connector._bridge
        for refusal in ("index", "head", "log kept", "log reinitialized", "no page"):
            with self.subTest(refusal=refusal):
                begin, page = connector._scan_progress_writer(table, scope, schema_id, index, 1, 90)
                begin(100)
                if refusal != "no page":
                    page(
                        100,
                        0,
                        {
                            "index": 0,
                            "rows": 2,
                            "bound": None,
                            "before": 90,
                            "after": 100,
                            "cursor": None,
                        },
                    )
                os.makedirs(os.path.join(runs, "page-00000000"), exist_ok=True)
                with open(os.path.join(runs, "page-00000000", "data.json.gz"), "wb"):
                    pass
                if refusal == "head":
                    with open(os.path.join(directory, "head.json"), "w", encoding="utf-8") as h:
                        h.write("{")
                with (
                    mock.patch.object(
                        bridge, "minimum_lsn", return_value=101 if refusal == "log kept" else 0
                    ),
                    mock.patch.object(
                        bridge,
                        "current_lsn",
                        return_value=99 if refusal == "log reinitialized" else 4096,
                    ),
                ):
                    resume = connector._scan_resume_state(
                        table,
                        scope,
                        schema_id,
                        90,
                        (["id"], [True]) if refusal == "index" else index,
                    )
                self.assertIsNone(resume)
                self.assertEqual(os.listdir(runs), [])
                self.assertFalse(os.path.exists(directory))
        # The same records, not refused, are taken up: the cleanup is the refusal's only.
        begin, page = connector._scan_progress_writer(table, scope, schema_id, index, 1, 90)
        begin(100)
        page(
            100,
            0,
            {"index": 0, "rows": 2, "bound": None, "before": 90, "after": 100, "cursor": None},
        )
        os.makedirs(os.path.join(runs, "page-00000000"), exist_ok=True)
        with open(os.path.join(runs, "page-00000000", "data.json.gz"), "wb"):
            pass
        self.assertEqual(
            connector._scan_resume_state(table, scope, schema_id, 90, index)["staged"], 1
        )

    def test_a_scan_taken_by_index_is_still_dropped_from_under_a_cursor_scan_set_since(self):
        # snapshot.scan says how the next snapshot reads, not how this one did. Set to
        # cursor before the stream was past the scan's end, the offset lost the scan's name
        # and the stream replayed the changes the pages hold, twice in an append table.
        bridge = _KeylessIndexBridge()
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 1, "lsn": 91},
            {"op": "INSERT", "tx_id": 1, "lsn": 92, "row": {"id": 2, "value": "x"}},
            {"op": "COMMIT", "tx_id": 1, "lsn": 93, "timestamp": 1_700_000_000},
        ]
        options = {"snapshot.mode": "initial"}
        first = self.connector(bridge, registration_scope="update-a")
        with mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0):
            rows, offset = first.read_table("app.orders", {}, options)
        self.assertEqual([row["id"] for row in rows], [1, 2])
        while offset.get("phase") != "stream":
            _, offset = first.read_table("app.orders", offset, options)
        scope = offset["scan_scope"]

        later = self.connector(bridge, registration_scope="update-b")
        cursor = {**options, "snapshot.scan": "cursor"}
        rows, offset = later.read_table("app.orders", offset, cursor)

        self.assertEqual(list(rows), [])
        self.assertEqual(offset["scan_scope"], scope)

    def test_a_stream_naming_a_scan_whose_manifest_is_gone_fails(self):
        # An offset names the scan until the stream is past its end. With the manifest gone
        # (staging swept while the flow was stopped, the state project made again), it was
        # taken for no scan, and the changes the pages hold were replayed into the target.
        bridge = _KeylessIndexBridge()
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 1, "lsn": 91},
            {"op": "INSERT", "tx_id": 1, "lsn": 92, "row": {"id": 2, "value": "x"}},
            {"op": "COMMIT", "tx_id": 1, "lsn": 93, "timestamp": 1_700_000_000},
        ]
        options = {"snapshot.mode": "initial"}
        first = self.connector(bridge, registration_scope="update-a")
        with mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0):
            _rows, offset = first.read_table("app.orders", {}, options)
        while offset.get("phase") != "stream":
            _, offset = first.read_table("app.orders", offset, options)
        self.assertIn("scan_scope", offset)

        later = self.connector(bridge, registration_scope="update-b")
        with (
            mock.patch.object(later, "_read_snapshot_stage_manifest", return_value=None),
            self.assertRaisesRegex(InformixError, "index-ordered snapshot .* has no manifest"),
        ):
            later.read_table("app.orders", offset, options)

    def test_an_index_scan_fails_on_keys_that_do_not_come_in_the_order_it_assumes(self):
        # A change's key is looked up among the pages by order, so the keys must sort for
        # the connector as they do for Informix. A collation that disagrees shows as a page
        # whose keys are out of order.
        source = _IndexScanSource(random_module.Random(3), transactions=0)
        source.indexes = [(["id"], [True], 20)]  # the source still returns ascending rows
        source.key_index_directions = lambda identity, columns: [True]
        chunk = source.snapshot_chunk
        source.snapshot_chunk = lambda *args, key_descending=None, **kwargs: chunk(
            *args, key_descending=[False], **kwargs
        )
        with self.assertRaisesRegex(InformixError, "does not sort by their characters"):
            self._index_scan(source, 50)

    def test_an_index_scan_fails_on_a_value_the_connector_reads_as_null(self):
        # A string holding a NUL byte is NULL to the connector under string.null.byte=null,
        # and no NULL to Informix: paging on from it would lose the rows after it.
        source = _IndexScanSource(random_module.Random(3), transactions=0)
        chunk = source.snapshot_chunk

        def with_null(*args, **kwargs):
            boundary, rows = chunk(*args, **kwargs)
            return boundary, [{"id": None, "value": "x"}, *rows]

        source.snapshot_chunk = with_null
        with self.assertRaisesRegex(InformixError, "an index value read as NULL"):
            self._index_scan(source, 50)

    def test_a_snapshot_time_that_finds_no_slot_is_not_taken_for_none(self):
        # Taken for a time the source could not tell, a lost lease was cleared unseen, or
        # the snapshot then waited the whole connection wait a second time.
        connector = self.connector(FakeBridge())
        connector._bridge_instance.current_utc_time = mock.Mock(
            side_effect=informix_module.ConnectionCapacityUnavailable("no slot")
        )
        with self.assertRaises(informix_module.ConnectionCapacityUnavailable):
            connector._source_utc_time()
        connector._bridge_instance.current_utc_time = mock.Mock(side_effect=RuntimeError("-201"))
        self.assertIsNone(connector._source_utc_time())

    def test_snapshot_page_mixed_direction_pages_in_index_order(self):
        # Key (hpolicy ASC, clm_no DESC): the ORDER BY matches the index so a
        # forward scan serves it without a sort, and the keyset comparison flips
        # to "<" for the DESC column ("next in scan order" is a smaller clm_no).
        class SnapshotTransport:
            def execute(self, sql, parameters=(), max_result_bytes=None):
                del max_result_bytes
                self.sql = sql
                self.parameters = parameters
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = SnapshotTransport()
        # Both key columns NOT NULL: no DATETIME column, nothing nullable.
        bridge._paging_column_cache = {("app", "tw305"): ({}, frozenset())}

        bridge.snapshot_page(
            "demo.app.tw305",
            ["hpolicy", "clm_no"],
            ["hpolicy", "clm_no"],
            [100, 34],
            500,
            key_descending=[False, True],
        )

        # Leading hpolicy is ASC, so the seek bound stays ">=" while the DESC
        # trailing column keeps its flipped "<" in the OR-form -- the seek bound
        # reuses is_descending(0) and does not disturb the index-direction order.
        self.assertEqual(
            bridge.transport.sql,
            "SELECT {+FIRST_ROWS(500)} FIRST 500 hpolicy,clm_no FROM demo:app.tw305 "
            "WHERE hpolicy >= ? AND ((hpolicy > ?) OR (hpolicy = ? AND clm_no < ?)) "
            "ORDER BY hpolicy,clm_no DESC",
        )
        self.assertEqual(bridge.transport.parameters, (100, 100, 100, 34))

    def test_snapshot_page_combines_filter_with_keyset_predicate(self):
        class SnapshotTransport:
            def __init__(self):
                self.sql = None

            def execute(self, sql, parameters=(), max_result_bytes=None):
                self.sql = sql
                self.parameters = parameters
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = SnapshotTransport()

        bridge.snapshot_page(
            "demo.app.orders",
            ["id"],
            ["id"],
            [10],
            20,
            snapshot_filter="status = 'A'",
        )

        self.assertEqual(
            bridge.transport.sql,
            "SELECT {+FIRST_ROWS(20)} FIRST 20 id FROM demo:app.orders "
            "WHERE (status = 'A') AND id >= ? AND ((id > ?)) ORDER BY id",
        )
        self.assertEqual(bridge.transport.parameters, (10, 10))

    def test_handoff_captures_stream_offset_and_stops(self):
        bridge = FakeBridge()
        checkpoint = _stream_offset(125)

        rows, returned = self.connector(bridge).read_table(
            "app.orders", checkpoint, {"table.migration": "true"}
        )

        # No rows, same offset back -> the flow freezes at exactly this position.
        self.assertEqual(list(rows), [])
        self.assertEqual(returned, checkpoint)
        self.assertEqual(bridge.snapshot_calls, [])
        # The offset is parked in Lakebase for a later flow to resume from.
        self.assertEqual(len(self._lakebase.database.handoff), 1)
        (_, _, channel), token = next(iter(self._lakebase.database.handoff.items()))
        self.assertEqual(channel, 0)
        self.assertEqual(json.loads(token["offset_json"])["commit_lsn"], "125")

    def test_handoff_captures_an_in_flight_incremental_copy(self):
        # phase=="stream" with the PK-chunked copy still in flight (an "incremental"
        # block present). This is a resumable position, so capture parks it and freezes
        # -- the cutover continues the copy from its cursor.
        bridge = FakeBridge()
        bridge.rows = [{"id": 1, "value": "a"}, {"id": 2, "value": "b"}, {"id": 3, "value": "c"}]
        _, mid = self.connector(bridge).read_table(
            "app.orders", {}, {"snapshot.mode": "incremental", "snapshot.page.size": "1"}
        )
        self.assertIn("incremental", mid)
        self.assertFalse(mid["incremental"]["done"])

        rows, offset = self.connector(bridge).read_table(
            "app.orders", mid, {"table.migration": "true", "snapshot.page.size": "1"}
        )

        # Parked and frozen: no rows, same offset back, one token holding the mid-copy state.
        self.assertEqual(list(rows), [])
        self.assertEqual(offset, mid)
        self.assertEqual(len(self._lakebase.database.handoff), 1)
        (_, _, channel), token = next(iter(self._lakebase.database.handoff.items()))
        self.assertEqual(channel, 0)
        self.assertIn("incremental", json.loads(token["offset_json"]))

    def test_handoff_relocates_a_blocking_snapshot_by_reference(self):
        # A blocking `initial` snapshot parked mid-serve carries phase=="snapshot" (unlike
        # an incremental copy, whose in-flight state is phase=="stream"). Capture parks
        # that offset as the token and stops -- no rows, no ride-out. The cutover under a
        # *new* scope records the capturing scope on stage_scope so the new flow reads the
        # staged pages in place, and after Restore finishes the snapshot from the parked
        # page_index before streaming under its own scope. The pages are referenced, never
        # copied.
        bridge = FakeBridge()

        # Old flow (scope A) serves page 0 of a 2-page blocking snapshot, parking at page 1.
        old = self.connector(
            bridge, registration_scope="old-location", **{"snapshot.page.size": "1"}
        )
        _, mid = old.read_table("app.orders", {}, {})
        self.assertEqual(mid["phase"], "snapshot")
        stage_scope = mid["pipeline_scope"]

        # Capture: park the snapshot-phase offset and stop -- no rows, same offset back.
        rows, parked = old.read_table("app.orders", mid, {"table.migration": "true"})
        self.assertEqual(list(rows), [])
        self.assertEqual(parked, mid)
        self.assertEqual(len(self._lakebase.database.handoff), 1)
        (_, _, channel), token = next(iter(self._lakebase.database.handoff.items()))
        self.assertEqual(channel, 0)
        self.assertEqual(json.loads(token["offset_json"])["phase"], "snapshot")

        # Cutover on a NEW scope: the seed records stage_scope=A / pipeline_scope=B, stops.
        new = self.connector(
            bridge, registration_scope="new-location", **{"snapshot.page.size": "1"}
        )
        rows1, seed = new.read_table("app.orders", {}, {"table.migration": "true"})
        self.assertEqual(list(rows1), [])
        self.assertEqual(seed["phase"], "snapshot")
        self.assertEqual(seed["stage_scope"], stage_scope)  # references the old pages
        self.assertNotEqual(seed["pipeline_scope"], stage_scope)  # owns a fresh scope

        # Seed committed: drop the token, still no rows, marker + stage_scope kept.
        rows2, stopped = new.read_table("app.orders", seed, {"table.migration": "true"})
        self.assertEqual(list(rows2), [])
        self.assertEqual(stopped["stage_scope"], stage_scope)
        self.assertEqual(self._lakebase.database.handoff, {})  # token consumed

        # Restore: finish the snapshot from the parked page against the old scope's pages,
        # then transition to stream under the NEW scope with stage_scope dropped.
        rows3, done = new.read_table("app.orders", stopped, {})
        self.assertEqual([row["id"] for row in rows3], [2])  # remaining page served
        self.assertEqual(done["phase"], "stream")
        self.assertNotIn("stage_scope", done)  # dropped at the transition
        self.assertEqual(done["pipeline_scope"], seed["pipeline_scope"])

    def test_a_capture_stops_at_once_and_parks_the_position_alone(self):
        # A busy flow's offset carries capacity pressure. The capture halved it batch by
        # batch, each an extra batch that wrote the token again, and parked it for the new
        # flow's seed. It stops at the offset it was given and parks the position.
        bridge = FakeBridge()
        old = self.connector(bridge, registration_scope="busy", **{"snapshot.page.size": "1"})
        _, mid = old.read_table("app.orders", {}, {})
        busy = {**mid, "capacity_pressure": 4}

        _, parked = old.read_table("app.orders", busy, {"table.migration": "true"})

        self.assertEqual(parked, busy)
        ((_, token),) = self._lakebase.database.handoff.items()
        self.assertNotIn("capacity_pressure", json.loads(token["offset_json"]))

    def test_handoff_capture_defers_to_embedded_in_partitioned_mode(self):
        # Partitioned mode intercepts snapshot-phase offsets in _snapshot_page_batch before
        # the embedded read. Under handoff that must defer to _read_handoff (park +
        # record-and-stop) instead of serving pages -- otherwise capture never parks its
        # token and the committed seed never drops it.
        bridge = FakeBridge()
        seed_connector = self._partitioned_connector(bridge, **{"snapshot.page.size": "1"})
        mid = seed_connector.latest_offset("app.orders", {}, {})
        self.assertEqual(mid["phase"], "snapshot")

        capture = self._partitioned_connector(bridge, **{"snapshot.page.size": "1"})
        parked = capture.latest_offset("app.orders", {"table.migration": "true"}, mid)

        # Record-and-stop: the page index did not advance (no serve), and the snapshot-phase
        # offset was parked as the token.
        self.assertEqual(parked["phase"], "snapshot")
        self.assertEqual(parked["snapshot"]["page_index"], mid["snapshot"]["page_index"])
        self.assertEqual(len(self._lakebase.database.handoff), 1)
        (_, _, _channel), token = next(iter(self._lakebase.database.handoff.items()))
        self.assertEqual(json.loads(token["offset_json"])["phase"], "snapshot")

    def test_migration_capture_on_an_append_flow_parks_the_token(self):
        # Relocating an already-append table: the capture side is itself an append flow, so
        # it must PARK its stream offset -- not drop it, as the SCD1->append cutover-commit
        # does. Capture vs committed-seed is told apart by the handoff_seeded marker (absent
        # on capture). Regression: the append+stream branch used to drop unconditionally, so
        # capturing an append table parked nothing and the cutover then found no token.
        bridge = FakeBridge()
        append_migrate = {"table.migration": "true", "append.only.ingestion": "true"}

        rows, offset = self.connector(bridge).read_table(
            "app.orders", _stream_offset(125), append_migrate
        )
        # Record-and-stop: no rows, same offset, token parked on the upsert channel.
        self.assertEqual(list(rows), [])
        self.assertEqual(offset["commit_lsn"], "125")
        self.assertEqual(len(self._lakebase.database.handoff), 1)
        (_, _, channel), token = next(iter(self._lakebase.database.handoff.items()))
        self.assertEqual(channel, 0)
        self.assertEqual(json.loads(token["offset_json"])["commit_lsn"], "125")

        # Cutover: a fresh append flow (new destination, empty checkpoint) seeds from it.
        rows2, seed = self.connector(bridge).read_table("app.orders", {}, append_migrate)
        self.assertEqual(list(rows2), [])
        self.assertEqual(seed["phase"], "stream")
        self.assertEqual(seed["commit_lsn"], "125")
        self.assertTrue(seed.get("handoff_seeded"))

    def test_migration_on_an_append_flow_mid_snapshot_records_and_stops(self):
        # Under table.migration an append flow records and stops whatever its phase: a keyed
        # capture can park mid-snapshot, so its cutover seed is a snapshot-phase offset.
        # Capturing one parks it, and once the seed has committed the token is dropped.
        bridge = FakeBridge()
        _, mid = self.connector(bridge, **{"snapshot.page.size": "1"}).read_table(
            "app.orders", {}, {}
        )
        self.assertEqual(mid["phase"], "snapshot")
        append_migrate = {"table.migration": "true", "append.only.ingestion": "true"}

        rows, parked = self.connector(bridge).read_table("app.orders", mid, append_migrate)

        self.assertEqual(list(rows), [])
        self.assertEqual(parked["snapshot"], mid["snapshot"])
        ((_, token),) = self._lakebase.database.handoff.items()
        self.assertEqual(json.loads(token["offset_json"])["phase"], "snapshot")
        seed = dict(parked, handoff_seeded=True)
        self.connector(bridge).read_table("app.orders", seed, append_migrate)
        self.assertEqual(self._lakebase.database.handoff, {})

    def test_handoff_delete_channel_captures_and_freezes(self):
        # Finding 2: the delete channel is handed off on its own token (channel 1), so a
        # keyed relocation carries the delete position across the seam. Capture parks and
        # freezes, exactly like the upsert channel.
        bridge = FakeBridge()

        rows, offset = self.connector(bridge).read_table_deletes(
            "app.orders", _stream_offset(125), {"table.migration": "true"}
        )

        self.assertEqual(list(rows), [])
        self.assertEqual(dict(offset), _stream_offset(125))
        self.assertEqual(len(self._lakebase.database.handoff), 1)
        (_, _, channel), token = next(iter(self._lakebase.database.handoff.items()))
        self.assertEqual(channel, 1)  # the delete channel, distinct from the upsert token
        self.assertEqual(json.loads(token["offset_json"])["commit_lsn"], "125")

    def test_a_lagging_reader_reads_changes_only_under_the_live_layout(self):
        # A delete reader two generations behind steps to the first without reading: its
        # columns are not the live ones, so a change read under them would miss the column
        # the whole-row key gained since. The step to the live schema then reads from the
        # same position with the live layout, and the delete carries that column.
        bridge = FakeBridge()
        bridge.tables[0]["columns"].append(
            {"name": "dropped", "type_name": "INTEGER", "nullable": True}
        )
        bridge.rows = [dict(row, dropped=None) for row in bridge.rows]
        options = {"primary.keys": "*", "snapshot.mode": "initial"}

        def connector(scope):
            return self.connector(bridge, registration_scope=scope)

        _, checkpoint_a = connector("update-a").read_table("app.orders", {}, dict(options))
        bridge.tables[0]["columns"].pop()
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        _, checkpoint_b = connector("update-b").read_table("app.orders", checkpoint_a, options)
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 140
        bridge.changes = [{"op": "TIMEOUT", "lsn": 140}]
        connector("update-c").read_table("app.orders", checkpoint_b, dict(options))
        bridge.now = 160
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 150},
            {
                "op": "DELETE",
                "tx_id": 7,
                "lsn": 151,
                "table": "demo:app.orders",
                "row": {"id": 1, "value": "a", "added": None},
            },
            {"op": "COMMIT", "tx_id": 7, "lsn": 152},
            {"op": "TIMEOUT", "lsn": 160},
        ]
        deletes = connector("update-d")

        rows, step = deletes.read_table_deletes("app.orders", checkpoint_a, options)

        self.assertEqual(list(rows), [])
        self.assertEqual(step["schema_fingerprint"], checkpoint_b["schema_fingerprint"])
        self.assertEqual(step["commit_lsn"], checkpoint_a["commit_lsn"])
        rows, _ = deletes.read_table_deletes("app.orders", step, options)
        self.assertEqual(
            [(row["id"], row["added"], row["_informix_op"]) for row in rows], [(1, None, "d")]
        )

    def test_a_lagging_wildcard_key_reader_takes_a_drop_and_an_add_one_step_at_a_time(self):
        # The README's rule for a whole-row key: drop one column, run the pipeline, then add
        # another. A reader still at the first generation must follow the recorded steps,
        # each one change, rather than be refused because the two together are both.
        bridge = FakeBridge()
        bridge.tables[0]["columns"].append(
            {"name": "dropped", "type_name": "INTEGER", "nullable": True}
        )
        bridge.rows = [dict(row, dropped=None) for row in bridge.rows]
        options = {"primary.keys": "*", "snapshot.mode": "initial"}

        def read(scope, checkpoint):
            connector = self.connector(bridge, registration_scope=scope)
            return connector.read_table("app.orders", checkpoint, dict(options))[1]

        checkpoint_a = read("update-a", {})
        bridge.tables[0]["columns"].pop()
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        checkpoint_b = read("update-b", checkpoint_a)
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 140
        bridge.changes = [{"op": "TIMEOUT", "lsn": 140}]
        read("update-c", checkpoint_b)

        lagging = read("update-d", checkpoint_a)

        self.assertEqual(lagging["schema_fingerprint"], checkpoint_b["schema_fingerprint"])

    def test_a_lagging_wildcard_key_reader_takes_an_add_and_then_a_drop_within_one_update(self):
        # The reverse of the drop-then-add order: the add is stepped metadata-only on the
        # update's first read, so the drop is stepped on its second, from an offset this
        # update wrote. The drop still predates the update, whose destination merges on the
        # shorter key, so the key shrinks there.
        bridge = FakeBridge()
        bridge.tables[0]["columns"].append(
            {"name": "dropped", "type_name": "INTEGER", "nullable": True}
        )
        bridge.rows = [dict(row, dropped=None) for row in bridge.rows]
        options = {"primary.keys": "*", "snapshot.mode": "initial"}

        def read(scope, checkpoint, connector=None):
            connector = connector or self.connector(bridge, registration_scope=scope)
            return connector.read_table("app.orders", checkpoint, dict(options))[1]

        checkpoint_a = read("update-a", {})
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        checkpoint_b = read("update-b", checkpoint_a)
        bridge.tables[0]["columns"] = [
            column for column in bridge.tables[0]["columns"] if column["name"] != "dropped"
        ]
        bridge.now = 140
        bridge.changes = [{"op": "TIMEOUT", "lsn": 140}]
        read("update-c", checkpoint_b)
        live = _schema_fingerprint(
            self.connector(bridge, registration_scope="probe")._table("app.orders", options)
        )

        lagging = self.connector(bridge, registration_scope="update-d")
        step = read("update-d", checkpoint_a, lagging)
        self.assertEqual(step["schema_fingerprint"], checkpoint_b["schema_fingerprint"])
        stepped = read("update-d", step, lagging)

        self.assertEqual(stepped["schema_fingerprint"], live)

    def test_a_delete_flow_seeded_before_a_stopped_wildcard_key_drop_takes_the_drop(self):
        # A whole-row key column is dropped while the pipeline is stopped, before the delete
        # flow ever checkpointed. It seeds at the channel start's pre-drop schema in the
        # resumed update, and its next poll steps the drop: the update merges on the
        # shorter key from its start, so the key shrinks there.
        bridge = FakeBridge()
        bridge.tables[0]["columns"].append(
            {"name": "dropped", "type_name": "INTEGER", "nullable": True}
        )
        bridge.rows = [dict(row, dropped=None) for row in bridge.rows]
        options = {"primary.keys": "*", "snapshot.mode": "initial"}

        def connector(scope):
            return self.connector(bridge, registration_scope=scope)

        _, checkpoint = connector("update-1").read_table("app.orders", {}, dict(options))
        bridge.tables[0]["columns"] = [
            column for column in bridge.tables[0]["columns"] if column["name"] != "dropped"
        ]
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        _, upsert = connector("update-2").read_table("app.orders", checkpoint, dict(options))
        _, seed = connector("update-2").read_table_deletes("app.orders", {}, dict(options))
        self.assertEqual(seed["schema_id"], checkpoint["schema_id"])

        rows, stepped = connector("update-2").read_table_deletes("app.orders", seed, dict(options))

        self.assertEqual(list(rows), [])
        self.assertEqual(stepped["schema_fingerprint"], upsert["schema_fingerprint"])

    def test_a_wildcard_key_drop_made_during_a_running_update_waits_for_a_restart(self):
        # The update has read under the longer key, so its destination merges on it: a drop
        # made while it runs fails the read until the pipeline restarts, with no refresh.
        bridge = FakeBridge()
        bridge.tables[0]["columns"].append(
            {"name": "dropped", "type_name": "INTEGER", "nullable": True}
        )
        bridge.rows = [dict(row, dropped=None) for row in bridge.rows]
        options = {"primary.keys": "*", "snapshot.mode": "initial"}

        def read(scope, checkpoint):
            connector = self.connector(bridge, registration_scope=scope)
            return connector.read_table("app.orders", checkpoint, dict(options))[1]

        checkpoint = read("update-a", {})
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        running = read("update-b", checkpoint)
        bridge.tables[0]["columns"] = [
            column for column in bridge.tables[0]["columns"] if column["name"] != "dropped"
        ]
        bridge.now = 140
        bridge.changes = [{"op": "TIMEOUT", "lsn": 140}]

        with self.assertRaisesRegex(InformixError, "running update; stop and restart"):
            read("update-b", running)
        restarted = read("update-c", running)
        self.assertNotEqual(restarted["schema_fingerprint"], running["schema_fingerprint"])

    def test_a_wildcard_except_key_grows_only_by_the_appended_columns_it_doesnt_except(self):
        def table(columns, keys):
            raw = _table(primary_keys=keys)
            raw["columns"] = [
                {"name": name, "type_name": "INTEGER", "nullable": name != "id"} for name in columns
            ]
            return informix_module.Table.parse(raw, "demo")

        ensure = informix_module._ensure_compatible_schema_change
        previous = table(("id", "note", "value"), ("id", "value"))
        grown = table(("id", "note", "value", "added", "memo"), ("id", "value", "added"))
        allowed = {"extend_wildcard_key": True, "wildcard_except": ("note", "memo")}

        ensure(previous, grown, **allowed)
        for current, why in (
            (grown, "the except list differs"),
            (
                table(("id", "note", "value", "added", "memo"), ("id", "value", "added", "memo")),
                "an excepted column joined",
            ),
        ):
            with self.subTest(why):
                options = (
                    {"extend_wildcard_key": True, "wildcard_except": ("note",)}
                    if (why == "the except list differs")
                    else allowed
                )
                with self.assertRaisesRegex(InformixError, "primary keys"):
                    ensure(previous, current, **options)

    def test_a_keyless_append_update_lands_the_row_it_replaced_as_a_tombstone(self):
        # With no key, nothing says which row an update replaced: `UPDATE ... WHERE
        # order_id = n` on four rows would add four rows to the log and take none away. So
        # each update lands its before-image as a 'd' row ahead of its 'u' row, and the log
        # nets to the table.
        rows = self._append_stream({}, changes=self._KEY_CHANGE)

        self.assertEqual(self._ops(rows), [(1, "a", "c"), (1, "a", "d"), (2, "b", "u")])
        tombstone, updated = rows[1], rows[2]
        self.assertLess(tombstone["_informix_change_lsn"], updated["_informix_change_lsn"])

        # An update that changes nothing does too: one row out, the same row in.
        same = [dict(record) for record in self._KEY_CHANGE]
        same[3]["row"] = dict(same[2]["row"])
        rows = self._append_stream({}, changes=same)
        self.assertEqual(self._ops(rows), [(1, "a", "c"), (1, "a", "d"), (1, "a", "u")])

        # Without tombstones an update is only its after-image, as a delete is nothing.
        rows = self._append_stream({"append.delete.tombstones": "false"}, changes=self._KEY_CHANGE)
        self.assertEqual(self._ops(rows), [(1, "a", "c"), (2, "b", "u")])


class SnapshotScanOptionTests(unittest.TestCase):
    """snapshot.scan=cursor reads a keyed table's one-pass snapshot through the unordered
    keyless cursor instead of key-ordered keyset pages, while the key still drives the
    destination merge and the delete channel."""

    def setUp(self):
        self._shared_state = tempfile.TemporaryDirectory()
        self._lakebase = _OfflineLakebase().install(self)

    def tearDown(self):
        self._shared_state.cleanup()

    def _connector(self, bridge=None, **options):
        connector = InformixLakeflowConnect(
            {
                "database": "demo",
                "snapshot.staging.location": self._shared_state.name,
                "lakebase.password": "test-state-password",
                "snapshot.mode": "initial",
                "stream.partitioned": "false",
                **options,
            }
        )
        # Unique scope per connector so staged snapshot state never leaks between cases.
        connector.set_registration_scope(hashlib.sha256(os.urandom(16)).hexdigest()[:32])
        connector._bridge_instance = bridge or FakeBridge()
        return _drain_snapshots_inline(_read_cdc_directly(connector))

    @staticmethod
    def _keyless_bridge():
        bridge = FakeBridge()
        bridge.tables = [_table(primary_keys=())]
        return bridge

    def test_keyset_is_the_default(self):
        connector = self._connector()

        connector.read_table("app.orders", {}, {})

        self.assertEqual(connector._bridge_instance.snapshot_primary_keys, [("id",)])

    def test_cursor_drains_a_catalog_keyed_table_without_key_order(self):
        connector = self._connector()

        rows, _ = connector.read_table("app.orders", {}, {"snapshot.scan": "cursor"})

        bridge = connector._bridge_instance
        self.assertEqual(bridge.snapshot_primary_keys, [()])
        self.assertEqual(
            bridge.snapshot_page_sizes, [informix_module._DEFAULT_KEYLESS_SNAPSHOT_PAGE_SIZE]
        )
        self.assertEqual(sorted(row["id"] for row in rows), [1, 2])

    def test_cursor_keeps_an_overridden_key_for_the_merge(self):
        # The point of the option: a primary.keys override on a keyless table snapshots
        # without a per-page sort, yet still reports and merges on its key.
        for options in ({"primary.keys": "id"}, {"primary.keys": "*"}):
            with self.subTest(options=options):
                connector = self._connector(self._keyless_bridge())
                table_options = {**options, "snapshot.scan": "cursor"}

                metadata = connector.read_table_metadata("app.orders", table_options)
                connector.read_table("app.orders", {}, table_options)

                self.assertEqual(metadata["ingestion_type"], "cdc_with_deletes")
                self.assertTrue(metadata["primary_keys"])
                self.assertEqual(connector._bridge_instance.snapshot_primary_keys, [()])

    def test_connection_scope_applies_and_the_table_option_wins(self):
        connector = self._connector(**{"snapshot.scan": "cursor"})
        connector.read_table("app.orders", {}, {})
        self.assertEqual(connector._bridge_instance.snapshot_primary_keys, [()])

        connector = self._connector(**{"snapshot.scan": "cursor"})
        connector.read_table("app.orders", {}, {"snapshot.scan": "keyset"})
        self.assertEqual(connector._bridge_instance.snapshot_primary_keys, [("id",)])

    def test_incremental_mode_falls_back_to_the_cursor_consistent_snapshot(self):
        # A cursor scan has no key ranges to chunk by, so a fresh incremental snapshot
        # takes the one-pass consistent snapshot, as an unchunkable DATETIME key does.
        connector = self._connector()

        _, offset = connector.read_table(
            "app.orders", {}, {"snapshot.mode": "incremental", "snapshot.scan": "cursor"}
        )

        self.assertEqual(connector._bridge_instance.snapshot_primary_keys, [()])
        self.assertNotIn("incremental", offset)

        # Without the option the same mode chunks by key and never calls the drain.
        connector = self._connector()
        connector.read_table("app.orders", {}, {"snapshot.mode": "incremental"})
        self.assertEqual(connector._bridge_instance.snapshot_primary_keys, [])

    def test_a_cursor_scan_pipelines_its_rest_staging_like_a_keyless_drain(self):
        # The drain, not the key, decides the overlap: a keyed table read through the
        # cursor stages its pages through the same background uploader a keyless table
        # uses on the REST transport, while its keyset drain stays synchronous.
        built: list = []
        real_pipeline = informix_module._AsyncStagePipeline

        class _RecordingPipeline(real_pipeline):
            def __init__(self, *args, **kwargs):
                built.append(self)
                super().__init__(*args, **kwargs)

        class _FakeFilesApi:
            def keep_fresh(self):
                pass

            def __init__(self, host, provider):
                pass

            def put(self, path, data):
                os.makedirs(os.path.dirname(path), mode=0o700, exist_ok=True)
                with open(path, "wb") as handle:
                    handle.write(data)

        def _fake_provider(*_a, **_k):
            provider = mock.Mock()
            provider.bearer.return_value = "tok"
            return provider

        rest = {
            "snapshot.staging.transport": "rest",
            "lakebase.workspace.host": "https://ws",
            "lakebase.workspace.token": "boot",
        }
        with (
            mock.patch.object(informix_module, "_AsyncStagePipeline", _RecordingPipeline),
            mock.patch.object(informix_module, "WorkspaceFilesApi", _FakeFilesApi),
            mock.patch.object(informix_module, "StagingCredentialProvider", _fake_provider),
        ):
            for scan, pipelines in (("cursor", 1), ("keyset", 0)):
                with self.subTest(scan=scan):
                    del built[:]
                    bridge = FakeBridge()
                    bridge.rows = [{"id": i, "value": str(i)} for i in range(10)]
                    connector = self._connector(bridge, **rest)

                    connector.read_table(
                        "app.orders",
                        {},
                        {"snapshot.scan": scan, "keyless.snapshot.page.size": "3"},
                    )

                    self.assertEqual(len(built), pipelines)

    def test_a_malformed_scan_value_is_rejected_at_registration_and_construction(self):
        # Like append.delete.tombstones: a typo fails when the table is registered or
        # the connector is built, not on the first snapshot read.
        with self.assertRaisesRegex(ValueError, "snapshot.scan"):
            self._connector().read_table_metadata("app.orders", {"snapshot.scan": "sorted"})
        with self.assertRaisesRegex(ValueError, "snapshot.scan"):
            self._connector(**{"snapshot.scan": "sorted"})
