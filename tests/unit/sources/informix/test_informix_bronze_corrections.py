"""changes_sql: the corrections a bronze full refresh needs, so the changes table's whole
log (the old log, the corrections and the new snapshot) folds to the new snapshot.

The SQL runs on a local Spark session, with temporary views for the bronze table's
versions; without one (PySpark 4 needs Java 17 or later: set JAVA_HOME), those tests skip.
The name handling and the silver SQL parsing need no Spark.
"""

from __future__ import annotations

import collections
import json
import os
import pathlib
import random
import re
import sys
import unittest
from datetime import datetime

from cycles import changes_sql
from cycles import silver_generate_test_tool as generator

_TOOLS = pathlib.Path(__file__).resolve().parent / "tools"
REFRESH = "TIMESTAMP'2026-12-07 02:28:00'"
_SPARK = None
_SPARK_ERROR = None


def _spark():
    global _SPARK, _SPARK_ERROR  # pylint: disable=global-statement
    if _SPARK is None and _SPARK_ERROR is None:
        try:
            from pyspark.sql import SparkSession  # pylint: disable=import-outside-toplevel

            # The workers must run this interpreter: another minor version refuses the rows.
            os.environ["PYSPARK_PYTHON"] = sys.executable
            _SPARK = (
                SparkSession.builder.master("local[2]")
                .appName("bronze-corrections-tests")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.shuffle.partitions", "2")
                .config("spark.sql.session.timeZone", "UTC")
                .getOrCreate()
            )
        except Exception as error:  # noqa: BLE001 - no JVM, or one too old: skip
            _SPARK_ERROR = error
    if _SPARK is None:
        raise unittest.SkipTest(f"no local Spark session: {_SPARK_ERROR}")
    return _SPARK


def tearDownModule():  # pylint: disable=invalid-name
    if _SPARK is not None:
        _SPARK.stop()


def refresh_time():
    # The refresh time as collected: PySpark returns timestamps in the local time zone.
    return _spark().sql(f"SELECT {REFRESH}").first()[0]


def lsn(number: int) -> str:
    return f"{number:020d}"


CONNECTOR = (
    "_informix_change_lsn STRING, _informix_commit_lsn STRING, _informix_tx_id BIGINT, "
    "_informix_op STRING, _informix_commit_time TIMESTAMP"
)


def frame(columns: str, rows):
    # Rows are (data..., op, lsn number, commit time): one LSN for commit and change.
    data = [(*row[:-3], lsn(row[-2]), lsn(row[-2]), None, row[-3], row[-1]) for row in rows]
    return _spark().createDataFrame(data, f"{columns}, {CONNECTOR}")


def at(minute: int) -> datetime:
    return datetime(2026, 12, 7, 1, minute, 0)


def columns_of(data_frame) -> list[tuple[str, str]]:
    return [(field.name, field.dataType.simpleString()) for field in data_frame.schema.fields]


EPOCH = 1_765_074_480_000_000


def corrections(old, new, keys, target_types=None):
    old.createOrReplaceTempView("old_version")
    new.createOrReplaceTempView("new_version")
    sql = changes_sql.corrections_sql(
        "old_version",
        "new_version",
        columns_of(old),
        columns_of(new),
        target_types or {},
        keys,
        REFRESH,
        "t",
        EPOCH,
    )
    return _spark().sql(sql)


def collected(rows, *columns):
    return sorted((tuple(row[c] for c in columns) for row in rows.collect()), key=repr)


def sequence(epoch, row) -> str:
    # changes_sql.sequence_sql() in Python: what silver's AUTO CDC sequences by.
    return f"E{epoch or 0:020d}.{row['_informix_change_lsn']}"


def keyed_state(parts, key, by_epoch=True):
    # Silver's SCD 1 fold of (epoch, rows) parts: each key's last row, unless a delete. By
    # the epoch, then the LSN; by_epoch=False folds by the LSN alone, as silver did before.
    last = {}
    for epoch, rows in parts:
        for row in rows:
            order = sequence(epoch, row) if by_epoch else row["_informix_change_lsn"]
            known = last.get(row[key])
            if known is None or order > known[0]:
                last[row[key]] = (order, row)
    return {k: row["v"] for k, (_, row) in last.items() if row["_informix_op"] != "d"}


class NamesTests(unittest.TestCase):
    def test_a_changes_table_is_named_without_the_bronze_suffix(self):
        self.assertEqual(changes_sql.changes_name("tw201"), "tw201_changes")
        self.assertEqual(changes_sql.changes_name("tw201_log", "_log"), "tw201_changes")
        self.assertEqual(changes_sql.bronze_name("tw201_changes"), "tw201")
        self.assertEqual(changes_sql.bronze_name("tw201_changes", "_log"), "tw201_log")
        with self.assertRaisesRegex(ValueError, "does not end in _changes"):
            changes_sql.bronze_name("tw201")

    def test_the_cycles_silver_reads_32_changes_tables_29_keyed(self):
        sql = (_TOOLS / "cycles" / "informix_silver.sql").read_text()
        tables = changes_sql.silver_tables(sql)
        self.assertEqual(len(tables), 32)
        self.assertTrue(all(name.endswith("_changes") for name in tables))
        self.assertEqual(
            sorted(name for name, keys in tables.items() if keys is None),
            ["tw221d_changes", "tw900_member_tag_changes", "tw901_claim_note_changes"],
        )
        self.assertEqual(tables["tw060_changes"], ("user_id",))

    def test_bronze_lands_each_table_as_its_log_which_the_changes_pipeline_reads(self):
        # informix_pipeline_test_ingest.py names each bronze table <table>_log, the changes
        # pipeline strips that suffix (changes.bronze_suffix), and silver reads <table>_changes.
        spec = generator.pipeline_spec(str(_TOOLS / "cycles" / "informix_pipeline_test_ingest.py"))
        bronze = {
            o["table"]["source_table"]: o["table"].get("destination_table") for o in spec["objects"]
        }
        self.assertEqual(bronze, {table: f"{table}_log" for table in bronze})
        settings = json.loads((_TOOLS / "cycles" / "informix_changes_pipeline.json").read_text())
        suffix = settings["configuration"]["changes.bronze_suffix"]
        self.assertEqual(suffix, "_log")
        silver = changes_sql.silver_tables((_TOOLS / "cycles" / "informix_silver.sql").read_text())
        self.assertEqual(
            sorted(changes_sql.bronze_name(name, suffix) for name in silver),
            sorted(bronze.values()),
        )
        notebook = (_TOOLS / "informix_cycles_job_test_tool.py").read_text()
        self.assertIn('BRONZE_SUFFIX = "_log"', notebook)

    def test_a_flow_from_bronze_starts_from_its_snapshot_not_a_version(self):
        # Replaying bronze's log from a version re-reads files OPTIMIZE compacted and VACUUM
        # deleted (DELTA_FILE_NOT_FOUND on newhealth): a new flow starts from bronze's
        # snapshot, which holds the rows since the latest refresh.
        source = (_TOOLS / "cycles" / "informix_changes.py").read_text()
        code = "\n".join(line.split("#")[0] for line in source.splitlines())
        self.assertIn('option("skipChangeCommits", "true")', code)
        self.assertNotIn("startingVersion", code)
        self.assertNotIn("startingTimestamp", code)

    def test_several_silver_files_merge_their_tables_keyed_wherever_keyed(self):
        keyed = "FROM STREAM(${bronze_schema}.a_changes)\nKEYS (k)\n"
        keyless = "FROM ${bronze_schema}.b_changes\nFROM ${bronze_schema}.a_changes\n"
        self.assertEqual(
            changes_sql.silver_tables_of([keyless, keyed]), {"a_changes": ("k",), "b_changes": None}
        )
        other = "FROM STREAM(${bronze_schema}.a_changes)\nKEYS (j)\n"
        with self.assertRaisesRegex(ValueError, "two sets of keys"):
            changes_sql.silver_tables_of([keyed, other])

    def test_flows_reading_one_table_must_agree_on_its_keys(self):
        clash = (
            "FROM STREAM(${bronze_schema}.t)\nKEYS (a)\n"
            "FROM STREAM(${bronze_schema}.t)\nKEYS (a, b)\n"
        )
        with self.assertRaisesRegex(ValueError, "two sets of keys"):
            changes_sql.silver_tables(clash)

    def test_a_dropped_column_stays_and_the_changes_table_types_win(self):
        space = changes_sql.column_space(
            [("k", "string"), ("v", "string"), ("n", "int")],
            [("k", "string"), ("n", "int"), ("w", "string")],
            {"n": "bigint"},
        )
        self.assertEqual(
            space, [("k", "string"), ("n", "bigint"), ("w", "string"), ("v", "string")]
        )


class CorrectionsTests(unittest.TestCase):
    keyed = "k STRING, v STRING"
    keyless = "a STRING, b INT"

    def test_a_key_deleted_while_no_change_was_read_is_deleted_at_the_epochs_start(self):
        old = frame(
            self.keyed,
            [
                ("A", "a1", "r", 1, at(0)),
                ("A", "a2", "u", 5, at(5)),
                ("B", "b1", "r", 1, at(0)),
                ("B", "b1", "d", 6, at(6)),
                ("C", "c1", "r", 2, at(0)),
                (None, "n1", "r", 3, at(0)),
            ],
        )
        new = frame(self.keyed, [("A", "a3", "r", 100, at(30)), ("D", "d1", "r", 100, at(30))])
        rows = corrections(old, new, ("k",))
        # C and the NULL key were live at the end of the old log and have no new row; A has
        # one, and B was deleted already. Each is deleted at the start of the refresh's
        # epoch, at the refresh's time, with its last values.
        self.assertEqual(
            collected(
                rows,
                "k",
                "v",
                "_informix_op",
                "_informix_change_lsn",
                "_informix_commit_lsn",
                "_informix_commit_time",
                changes_sql.EPOCH_COLUMN,
            ),
            sorted(
                [
                    ("C", "c1", "d", lsn(0), lsn(0), refresh_time(), EPOCH),
                    (None, "n1", "d", lsn(0), lsn(0), refresh_time(), EPOCH),
                ],
                key=repr,
            ),
        )
        self.assertEqual(dict(columns_of(rows))[changes_sql.EPOCH_COLUMN], "bigint")
        whole = [(0, old.collect()), (EPOCH, rows.collect()), (EPOCH, new.collect())]
        self.assertEqual(keyed_state(whole, "k"), keyed_state([(EPOCH, new.collect())], "k"))

    def test_a_keyless_rows_old_copies_net_against_its_snapshot_rows(self):
        old = frame(
            self.keyless,
            [
                ("x", 1, "r", 1, at(0)),
                ("x", 1, "r", 1, at(0)),
                ("y", 2, "r", 1, at(0)),
                ("y", 2, "d", 4, at(4)),
                ("z", None, "c", 3, at(3)),
                ("w", 4, "r", 1, at(0)),
            ],
        )
        new = frame(
            self.keyless,
            [
                ("x", 1, "r", 100, at(30)),
                ("x", 1, "r", 100, at(30)),
                ("x", 1, "r", 100, at(30)),
                ("w", 4, "r", 101, at(31)),
                ("v", 5, "c", 102, at(32)),
            ],
        )
        rows = corrections(old, new, None)
        self.assertEqual(
            collected(rows, "a", "_informix_op", "_informix_commit_lsn", "_informix_commit_time"),
            sorted(
                [("x", "d", lsn(100), at(30))] * 2
                + [("w", "d", lsn(101), at(31)), ("z", "d", lsn(0), refresh_time())],
                key=repr,
            ),
        )
        whole = old.unionByName(rows.drop(changes_sql.EPOCH_COLUMN)).unionByName(new)
        # Grouped by commit as the count histories group, x's snapshot commit nets to one
        # copy more: its two old copies are taken away there, not before it.
        net = whole.where(f"a = 'x' AND _informix_commit_lsn = '{lsn(100)}'").selectExpr(
            "sum(CASE WHEN _informix_op = 'd' THEN -1 ELSE 1 END)"
        )
        self.assertEqual(net.first()[0], 1)
        # The whole log's copies are the new snapshot's: x 3, w 1, v 1, and no y or z.
        copies = whole.groupBy("a").agg(
            _functions()
            .sum(_functions().when(_functions().col("_informix_op") == "d", -1).otherwise(1))
            .alias("n")
        )
        self.assertEqual(
            {row["a"]: row["n"] for row in copies.collect() if row["n"]},
            {"x": 3, "w": 1, "v": 1},
        )

    def test_a_new_log_whose_lsns_went_back_is_corrected_in_its_own_epoch(self):
        # A point-in-time restore, or another instance: the new log's LSNs are below the old
        # log's. By the epoch first, silver still folds the whole log to the new snapshot;
        # by the LSN alone it would keep A's old value and B's deleted row.
        old = frame(
            self.keyed,
            [("A", "a1", "r", 50, at(0)), ("B", "b1", "r", 60, at(0)), ("C", "c1", "r", 70, at(0))],
        )
        new = frame(
            self.keyed,
            [
                ("A", "a2", "r", 10, at(30)),
                ("C", "c1", "r", 11, at(30)),
                ("D", "d1", "c", 12, at(31)),
            ],
        )
        rows = corrections(old, new, ("k",))
        self.assertEqual(
            collected(rows, "k", "_informix_op", "_informix_change_lsn"), [("B", "d", lsn(0))]
        )
        whole = [(0, old.collect()), (EPOCH, rows.collect()), (EPOCH, new.collect())]
        target = keyed_state([(EPOCH, new.collect())], "k")
        self.assertEqual(target, {"A": "a2", "C": "c1", "D": "d1"})
        self.assertEqual(keyed_state(whole, "k"), target)
        self.assertNotEqual(keyed_state(whole, "k", by_epoch=False), target)
        keyless_old = frame(self.keyless, [("x", 1, "r", 50, at(0)), ("y", 2, "r", 51, at(0))])
        keyless_new = frame(self.keyless, [("x", 1, "r", 10, at(30))])
        self.assertEqual(
            collected(corrections(keyless_old, keyless_new, None), "a", "_informix_commit_lsn"),
            [("x", lsn(10)), ("y", lsn(0))],
        )

    def test_an_old_log_that_does_not_fold_fails(self):
        old = frame(self.keyless, [("x", 1, "d", 1, at(0))])
        new = frame(self.keyless, [("x", 1, "r", 100, at(30))])
        with self.assertRaisesRegex(Exception, "do not fold"):
            corrections(old, new, None).collect()

    def test_an_lsn_that_is_not_20_digits_fails(self):
        old = frame(self.keyed, [("A", "a1", "r", 1, at(0))]).withColumn(
            "_informix_commit_lsn", _functions().lit("123")
        )
        new = frame(self.keyed, [("A", "a2", "r", 100, at(30))])
        with self.assertRaisesRegex(Exception, "LSNs are not 20 digits"):
            corrections(old, new, ("k",)).collect()

    def test_a_dropped_column_keeps_its_old_values_in_the_corrections(self):
        old = frame(
            f"{self.keyed}, gone STRING",
            [("A", "a1", "x1", "r", 1, at(0)), ("C", "c1", "x3", "r", 1, at(0))],
        )
        new = frame(self.keyed, [("A", "a2", "r", 100, at(30))])
        rows = corrections(old, new, ("k",))
        self.assertIn("gone", rows.columns)
        self.assertEqual(collected(rows, "k", "gone", "_informix_op"), [("C", "x3", "d")])

    def test_a_widened_column_takes_the_changes_tables_type(self):
        old = frame("k STRING, n INT", [("A", 1, "r", 1, at(0)), ("C", 3, "r", 1, at(0))])
        new = frame("k STRING, n BIGINT", [("A", 2, "r", 100, at(30))])
        rows = corrections(old, new, ("k",), {"n": "bigint"})
        self.assertEqual(dict(columns_of(rows))["n"], "bigint")
        self.assertEqual(collected(rows, "k", "n"), [("C", 3)])

    def test_an_empty_new_log_deletes_every_live_key(self):
        old = frame(self.keyed, [("A", "a1", "r", 1, at(0)), ("B", "b1", "r", 2, at(0))])
        new = frame(self.keyed, [])
        self.assertEqual(collected(corrections(old, new, ("k",)), "k"), [("A",), ("B",)])

    def test_the_corrections_columns_are_known_without_reading_the_query(self):
        old = frame(self.keyed, [("A", "a1", "r", 1, at(0))])
        new = frame("k STRING, w STRING", [("B", "b1", "r", 100, at(30))])
        rows = corrections(old, new, ("k",), {"v": "string"})
        self.assertEqual(
            rows.columns,
            changes_sql.corrections_columns(columns_of(old), columns_of(new), {"v": "string"}),
        )

    def test_an_unchanged_table_needs_no_keyed_corrections(self):
        old = frame(self.keyed, [("A", "a1", "r", 1, at(0))])
        new = frame(self.keyed, [("A", "a1", "r", 100, at(30))])
        self.assertEqual(corrections(old, new, ("k",)).count(), 0)


class SilverSequenceTests(unittest.TestCase):
    def test_the_generator_and_the_cycles_silver_sequence_by_the_epoch_then_the_lsn(self):
        self.assertEqual(generator.SEQUENCE, changes_sql.sequence_sql())
        self.assertEqual(generator.EPOCH_COLUMN, changes_sql.EPOCH_COLUMN)
        sql = (_TOOLS / "cycles" / "informix_silver.sql").read_text()
        self.assertTrue(sql.startswith(generator.HEADER.format(count=32, keyed=29, keyless=3)))
        sequences = re.findall(r"^SEQUENCE BY (.*)$", sql, flags=re.MULTILINE)
        self.assertEqual(sequences, [changes_sql.sequence_sql()] * 29)
        excepts = [
            e for e in re.findall(r"\* EXCEPT \(([^)]*)\)", sql) if e != "copies, other_changes"
        ]
        self.assertEqual(excepts, [generator.EXCEPT] * 32)
        self.assertIn(changes_sql.EPOCH_COLUMN, generator.EXCEPT)

    def test_the_sequence_orders_by_epoch_then_lsn_and_after_every_plain_lsn(self):
        rows = [
            (None, lsn(500)),
            (0, lsn(600)),
            (2_000, lsn(10)),
            (2_000, lsn(20)),
            (3_000, lsn(5)),
        ]
        frame_ = _spark().createDataFrame(
            rows, f"{changes_sql.EPOCH_COLUMN} BIGINT, _informix_change_lsn STRING"
        )
        values = [r[0] for r in frame_.selectExpr(changes_sql.sequence_sql()).collect()]
        self.assertEqual(values, sorted(values))
        self.assertEqual(values[0], f"E{0:020d}.{lsn(500)}")
        # A silver target sequenced by the plain LSN holds such values already: every new
        # one sorts after them.
        self.assertTrue(all(value > "9" * 20 for value in values))


def refresh(version: int, update: str, micros: int) -> changes_sql.Refresh:
    return changes_sql.Refresh(version, f"{update}-0000-0000-0000-000000000000", micros)


class PlanEpochTests(unittest.TestCase):
    CUTOFF = 1_000

    def plan(self, refreshes, states=None, corrected=(), completions=None):
        return changes_sql.plan_epoch(
            refreshes, states or {}, completions or {}, {r.tag for r in corrected}, self.CUTOFF
        )

    def test_a_table_never_refreshed_reads_from_version_0(self):
        plan = self.plan([])
        self.assertEqual(
            (plan.action, plan.start_version, plan.tag, plan.epoch), ("start", 0, "start", 0)
        )

    def test_a_completed_refresh_is_corrected_against_the_version_before_it(self):
        r1 = refresh(15, "aaaaaaaa", 2_000)
        plan = self.plan([r1], {r1.update_id: "COMPLETED"})
        self.assertEqual(
            (plan.action, plan.start_version, plan.tag, plan.old_version),
            ("correct", 15, "aaaaaaaa", 14),
        )
        self.assertEqual(plan.first_uncorrected, r1)
        # The epoch is the refresh's commit time, which only grows, even for a recreated
        # bronze table whose versions start over.
        self.assertEqual(plan.epoch, 2_000)

    def test_a_corrected_refresh_or_one_before_the_cutoff_reads_on(self):
        r1 = refresh(15, "aaaaaaaa", 2_000)
        self.assertEqual(self.plan([r1], {r1.update_id: "COMPLETED"}, [r1]).action, "steady")
        old = refresh(9, "bbbbbbbb", 500)
        plan = self.plan([old], {})
        # A refresh before the cutoff is the epoch the changes table starts in: epoch 0, so
        # its snapshot rows are the initial snapshot's.
        self.assertEqual(
            (plan.action, plan.start_version, plan.tag, plan.epoch), ("steady", 9, "bbbbbbbb", 0)
        )
        self.assertEqual(self.plan([r1], {r1.update_id: "COMPLETED"}, [r1]).epoch, 2_000)

    def test_a_running_or_unknown_refresh_waits(self):
        r1 = refresh(15, "aaaaaaaa", 2_000)
        self.assertEqual(self.plan([r1], {r1.update_id: "RUNNING"}).action, "wait")
        plan = self.plan([r1], {})
        self.assertEqual(plan.action, "wait")
        self.assertIn("not in the bronze event log", plan.note)

    def test_a_failed_refresh_is_held_and_the_next_corrected_against_the_log_before_it(self):
        # A failed or cancelled refresh leaves a partial snapshot: no flow reads it, and the
        # refresh that completes after it is corrected against the old log, not the partial
        # snapshot (the version before the failed refresh, not before the completed one).
        done = refresh(10, "cccccccc", 1_500)
        failed = refresh(15, "aaaaaaaa", 2_000)
        later = refresh(22, "dddddddd", 3_000)
        states = {failed.update_id: "CANCELED", later.update_id: "COMPLETED"}
        held = self.plan([done, failed], states, [done])
        self.assertEqual((held.action, held.first_uncorrected), ("hold", failed))
        self.assertIn("CANCELED", held.note)
        plan = self.plan([done, failed, later], states, [done])
        self.assertEqual(
            (plan.action, plan.start_version, plan.tag, plan.old_version, plan.epoch),
            ("correct", 22, "dddddddd", 14, 3_000),
        )
        self.assertEqual(plan.first_uncorrected, failed)
        # Once the completed one is corrected, the failed one before it needs nothing.
        self.assertEqual(self.plan([done, failed, later], states, [done, later]).action, "steady")

    def test_a_stopped_refresh_a_later_update_took_up_is_corrected(self):
        # The cycles' resume test stops a full refresh part-way; the triggered update after
        # it resumes the snapshot and completes. Its snapshot is then whole: corrected
        # against the log before the stopped refresh, the flow reading from the refresh.
        done = refresh(10, "cccccccc", 1_500)
        stopped = refresh(15, "aaaaaaaa", 2_000)
        states = {stopped.update_id: "CANCELED"}
        before = {"u1": 1_200}
        self.assertEqual(self.plan([done, stopped], states, [done], before).action, "hold")
        plan = self.plan([done, stopped], states, [done], {**before, "u2": 2_500})
        self.assertEqual(
            (plan.action, plan.start_version, plan.tag, plan.old_version),
            ("correct", 15, "aaaaaaaa", 14),
        )

    def test_a_failed_refresh_stays_held_through_updates_of_other_tables_only(self):
        # A full refresh of tw060_log is cancelled part-way; a full refresh of tw201_log alone
        # then completes. Its update never read tw060_log (its flow EXCLUDED), so tw060's
        # partial snapshot is still held; an update that reads tw060 to the end takes it up.
        flows = [
            flow("whole", 1_200, "members.b.tw060_log", "RUNNING", "COMPLETED"),
            flow("whole", 1_200, "members.b.tw201_log", "RUNNING", "COMPLETED"),
            flow("cancelled", 1_900, "members.b.tw060_log", "QUEUED", "SKIPPED"),
            flow("cancelled", 1_900, "members.b.tw201_log", "EXCLUDED"),
            flow("other", 2_500, "members.b.tw060_log", "EXCLUDED"),
            flow("other", 2_500, "members.b.tw201_log", "RUNNING", "COMPLETED"),
            flow("other", 2_500, "source_tw060_append", "EXCLUDED"),
            flow("other", 2_500, None, "RUNNING"),
        ]
        states = {"whole": "COMPLETED", "cancelled": "CANCELED", "other": "COMPLETED"}
        completions = changes_sql.table_completions(flows, states)
        self.assertEqual(completions["members.b.tw060_log"], {"whole": 1_200})
        self.assertEqual(completions["members.b.tw201_log"], {"whole": 1_200, "other": 2_500})
        cancelled = changes_sql.Refresh(15, "cancelled", 2_000)
        held = self.plan([cancelled], states, (), completions["members.b.tw060_log"])
        self.assertEqual(held.action, "hold")
        # The next whole update: tw060's flow runs, reports no COMPLETED of its own (a
        # streaming flow needn't), and the update completes.
        flows.append(flow("next", 3_000, "members.b.tw060_log", "STARTING", "RUNNING"))
        later = changes_sql.table_completions(flows, {**states, "next": "COMPLETED"})
        plan = self.plan(
            [cancelled], {**states, "next": "COMPLETED"}, (), later["members.b.tw060_log"]
        )
        self.assertEqual((plan.action, plan.old_version), ("correct", 14))

    def test_a_flow_that_ran_counts_only_if_it_or_its_update_completed(self):
        flows = [
            # The refresh failed on another table; tw060_log's flow completed in it.
            flow("refresh", 1_900, "`members`.`b`.`TW060_log`", "RUNNING", "COMPLETED"),
            flow("refresh", 1_900, "members.b.tw201_log", "RUNNING", "FAILED"),
            # A failed update in which tw060's flow ran but didn't complete.
            flow("broken", 2_100, "members.b.tw060_log", "RUNNING"),
            # Two flows writing one table: both must have run.
            flow("pair", 2_200, "members.b.t", "RUNNING", "COMPLETED"),
            flow("pair", 2_200, "members.b.t", "QUEUED", "EXCLUDED"),
        ]
        states = {"refresh": "FAILED", "broken": "FAILED", "pair": "COMPLETED"}
        completions = changes_sql.table_completions(flows, states)
        self.assertEqual(completions, {"members.b.tw060_log": {"refresh": 1_900}})
        r1 = changes_sql.Refresh(15, "refresh", 2_000)
        plan = self.plan([r1], states, (), completions["members.b.tw060_log"])
        self.assertEqual(plan.action, "correct")


def definitions(plan, conf, changes="t_changes", update="u1", defined=5_000):
    # A changes table's flow definitions as this pipeline's event log keeps them, for a plan
    # whose flows carry ``conf`` (changes_sql.plan_conf; empty for flows from before).
    kinds = ["hold"] if plan.action == "hold" else ["from"]
    if plan.action == "correct":
        kinds.append("corrections")
    pairs = [{"key": "spark.pipelines.flow.isResetting", "value": "false"}]
    pairs += [{"key": key, "value": value} for key, value in conf.items()]
    return [
        {
            "target": f"members.b.{changes}",
            "flow": f"members.b.{changes}_{kind}_{plan.tag}",
            "update_id": update,
            "defined_micros": defined,
            "spark_conf": json.dumps(pairs),
            "explain_text": (
                "'Project [unresolvedstarwithcolumns(_changes_epoch, "
                f"cast({plan.epoch} as bigint), None)]"
                if kind == "from"
                else ""
            ),
        }
        for kind in kinds
    ]


def summary(plan):
    return (
        plan.action,
        plan.tag,
        plan.epoch,
        plan.start_version,
        plan.old_version,
        plan.first_uncorrected,
    )


class RecordedPlanTests(unittest.TestCase):
    CUTOFF = 1_000

    def test_a_plan_from_its_record_and_the_refreshes_since_is_the_whole_historys(self):
        # Updates one after another, each planning a table from what the last update that
        # defined its flows recorded on them and from the refreshes bronze shows since,
        # decide as the whole history does: completed, failed, cancelled and running
        # refreshes, held tables taken up, corrections that complete or don't, and refreshes
        # before the cutoff. An update whose plan waits fails, recording nothing. Planning
        # from the record sees only the corrections completed since it: the record carries
        # the rest, should this pipeline's event log no longer show them.
        actions = collections.Counter()
        for seed in range(300):
            rng = random.Random(seed)
            history, states, corrected, completions = [], {}, set(), {}
            record, since, recent = None, [], set()
            version, micros = 0, 400
            for step in range(14):
                version += rng.randint(1, 30)
                micros += rng.randint(50, 600)
                for update, state in list(states.items()):
                    if state == "RUNNING" and rng.random() < 0.7:
                        states[update] = rng.choice(["COMPLETED", "FAILED", "CANCELED"])
                if rng.random() < 0.45:
                    update = f"{rng.getrandbits(32):08x}-0000-0000-0000-{seed:012d}"
                    refresh = changes_sql.Refresh(version, update, micros)
                    history.append(refresh)
                    since.append(refresh)
                    states[update] = rng.choice(
                        ["COMPLETED", "COMPLETED", "FAILED", "CANCELED", "RUNNING"]
                    )
                if rng.random() < 0.3:
                    # A bronze update that read the table to the end.
                    completions[f"read-{step}"] = micros + 1
                whole = changes_sql.plan_epoch(history, states, completions, corrected, self.CUTOFF)
                if record is None:
                    refreshes, kept = list(history), set()
                else:
                    refreshes, kept = changes_sql.planned_refreshes(record, since, self.CUTOFF)
                seen = (corrected if record is None else recent) | kept
                planned = changes_sql.plan_epoch(refreshes, states, completions, seen, self.CUTOFF)
                self.assertEqual(summary(planned), summary(whole), f"seed {seed} step {step}")
                actions[whole.action] += 1
                if whole.action == "wait":
                    continue
                conf = changes_sql.plan_conf(planned, refreshes, seen, self.CUTOFF)
                rows = definitions(planned, conf, update=f"u{step}", defined=micros)
                record = changes_sql.recorded_plans(rows)["t_changes"]
                self.assertEqual((record.action, record.tag), (planned.action, planned.tag))
                since, recent = [], set()
                if planned.action == "correct" and rng.random() < 0.8:
                    corrected.add(planned.tag)
                    recent.add(planned.tag)
        self.assertTrue(all(actions[a] > 50 for a in ("start", "steady", "correct", "hold")))
        self.assertGreater(actions["wait"], 50)

    def test_a_record_keeps_only_the_refreshes_its_plan_depends_on(self):
        done = changes_sql.Refresh(10, "cccccccc-0", 1_500)
        failed = changes_sql.Refresh(15, "aaaaaaaa-0", 2_000)
        later = changes_sql.Refresh(22, "dddddddd-0", 3_000)
        old = changes_sql.Refresh(3, "eeeeeeee-0", 900)
        kept = changes_sql.kept_refreshes([later, old, failed, done], {"cccccccc"}, self.CUTOFF)
        self.assertEqual(kept, [done, failed, later])
        self.assertEqual(changes_sql.kept_refreshes([failed], set(), self.CUTOFF), [failed])
        self.assertEqual(changes_sql.kept_refreshes([old, done], set(), self.CUTOFF), [old, done])

    def test_a_flow_from_before_plans_were_recorded_reads_on_from_its_name_and_epoch(self):
        rows = definitions(
            changes_sql.EpochPlan("steady", 0, "821301f1", epoch=1_797_325_363_000_000), {}
        )
        recorded = changes_sql.recorded_plans(rows)["t_changes"]
        self.assertEqual(
            (recorded.action, recorded.tag, recorded.epoch, recorded.kinds),
            (None, "821301f1", 1_797_325_363_000_000, frozenset({"from"})),
        )
        # Its refresh has aged out of bronze's history: the plan reads on, named as before.
        refreshes, corrected = changes_sql.planned_refreshes(recorded, [], self.CUTOFF)
        plan = changes_sql.plan_epoch(refreshes, {}, {}, corrected, self.CUTOFF)
        self.assertEqual(
            (plan.action, plan.tag, plan.epoch), ("steady", "821301f1", 1_797_325_363_000_000)
        )
        # The whole history without it plans a start: the rename the record prevents.
        self.assertEqual(changes_sql.plan_epoch([], {}, {}, set(), self.CUTOFF).tag, "start")
        # A refresh since is corrected against the version before it, in its own epoch.
        new = changes_sql.Refresh(40, "aaaaaaaa-0000", 1_797_400_000_000_000)
        refreshes, corrected = changes_sql.planned_refreshes(recorded, [new], self.CUTOFF)
        plan = changes_sql.plan_epoch(
            refreshes, {new.update_id: "COMPLETED"}, {}, corrected, self.CUTOFF
        )
        self.assertEqual(
            (plan.action, plan.tag, plan.old_version, plan.epoch),
            ("correct", "aaaaaaaa", 39, new.micros),
        )
        # One before the cutoff (its epoch 0), and one from a table never refreshed.
        zero = changes_sql.recorded_plans(
            definitions(changes_sql.EpochPlan("steady", 0, "bbbbbbbb", epoch=0), {})
        )["t_changes"]
        refreshes, corrected = changes_sql.planned_refreshes(zero, [], self.CUTOFF)
        plan = changes_sql.plan_epoch(refreshes, {}, {}, corrected, self.CUTOFF)
        self.assertEqual((plan.action, plan.tag, plan.epoch), ("steady", "bbbbbbbb", 0))
        start = changes_sql.recorded_plans(definitions(changes_sql.EpochPlan("start"), {}))
        refreshes, corrected = changes_sql.planned_refreshes(start["t_changes"], [], 1_000)
        self.assertEqual(changes_sql.plan_epoch(refreshes, {}, {}, corrected, 1_000).tag, "start")

    def test_the_whole_history_is_read_when_the_record_cannot_stand_for_it(self):
        failed = changes_sql.Refresh(15, "aaaaaaaa-0", 2_000)
        held = changes_sql.EpochPlan("hold", 15, "aaaaaaaa", latest=failed, epoch=2_000)
        # Flows from before plans were recorded that hold or correct a refresh.
        old_hold = changes_sql.recorded_plans(definitions(held, {}))["t_changes"]
        self.assertIsNone(changes_sql.planned_refreshes(old_hold, [], self.CUTOFF))
        correct = changes_sql.EpochPlan("correct", 15, "aaaaaaaa", 14, failed, failed, epoch=2_000)
        old_correct = changes_sql.recorded_plans(definitions(correct, {}))["t_changes"]
        self.assertIsNone(changes_sql.planned_refreshes(old_correct, [], self.CUTOFF))
        # A cutoff moved earlier than the one the record was made with.
        conf = changes_sql.plan_conf(held, [failed], set(), self.CUTOFF)
        recorded = changes_sql.recorded_plans(definitions(held, conf))["t_changes"]
        self.assertIsNotNone(changes_sql.planned_refreshes(recorded, [], self.CUTOFF))
        self.assertIsNotNone(changes_sql.planned_refreshes(recorded, [], self.CUTOFF + 1))
        self.assertIsNone(changes_sql.planned_refreshes(recorded, [], self.CUTOFF - 1))

    def test_only_resets_of_its_bronze_the_record_does_not_know_are_read(self):
        known = changes_sql.Refresh(10, "aaaaaaaa-0000-0000-0000-000000000001", 2_000)
        plan = changes_sql.EpochPlan("steady", 10, "aaaaaaaa", latest=known, epoch=2_000)
        conf = changes_sql.plan_conf(plan, [known], {"aaaaaaaa"}, self.CUTOFF)
        recorded = changes_sql.recorded_plans(definitions(plan, conf))["t_changes"]
        resets = [
            {"update_id": known.update_id, "target": "members.b.t_log"},
            {
                "update_id": "bbbbbbbb-0000-0000-0000-000000000002",
                "target": "`members`.`b`.`T_log`",
            },
            {"update_id": "cccccccc-0000-0000-0000-000000000003", "target": "members.b.other_log"},
            {"update_id": "aaaaaaaa-0000-0000-0000-000000000009", "target": "members.b.t_log"},
        ]
        self.assertEqual(
            changes_sql.reset_updates(resets, "members.b.t_log", recorded),
            {"bbbbbbbb-0000-0000-0000-000000000002"},
        )

    def test_a_tables_last_flows_must_name_one_refresh_of_one_update(self):
        rows = definitions(changes_sql.EpochPlan("steady", 0, "aaaaaaaa"), {})
        rows += definitions(changes_sql.EpochPlan("hold", 0, "bbbbbbbb"), {})
        with self.assertRaisesRegex(ValueError, "name refreshes"):
            changes_sql.recorded_plans(rows)

    def test_every_flow_records_its_plan(self):
        source = (_TOOLS / "cycles" / "informix_changes.py").read_text()
        calls = re.findall(r"@dp\.append_flow\((.*?)\)\n", source, re.S)
        self.assertEqual(len(calls), 3)
        self.assertTrue(all("spark_conf=conf" in call for call in calls), calls)


def flow(update_id, started, target, *statuses):
    return {
        "update_id": update_id,
        "started_micros": started,
        "target": target,
        "statuses": list(statuses),
    }


def _functions():
    from pyspark.sql import functions  # pylint: disable=import-outside-toplevel

    return functions


if __name__ == "__main__":
    unittest.main()
