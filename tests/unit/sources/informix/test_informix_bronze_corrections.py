"""changes_sql: the corrections a bronze full refresh needs, so the changes table's whole
log (the old log, the corrections and the new snapshot) folds to the new snapshot.

The SQL runs on a local Spark session, with temporary views for the bronze table's
versions; without one (PySpark 4 needs Java 17 or later: set JAVA_HOME), those tests skip.
The name handling and the silver SQL parsing need no Spark.
"""

from __future__ import annotations

import os
import pathlib
import sys
import unittest
from datetime import datetime

from cycles import changes_sql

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
    )
    return _spark().sql(sql)


def collected(rows, *columns):
    return sorted((tuple(row[c] for c in columns) for row in rows.collect()), key=repr)


def keyed_state(rows, key):
    # Silver's SCD 1 fold: each key's row with the highest change LSN, unless a delete.
    last = {}
    for row in rows:
        known = last.get(row[key])
        if known is None or row["_informix_change_lsn"] > known["_informix_change_lsn"]:
            last[row[key]] = row
    return {k: row["v"] for k, row in last.items() if row["_informix_op"] != "d"}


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

    def test_a_key_deleted_while_no_change_was_read_is_deleted_at_the_boundary(self):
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
        # one, and B was deleted already. Each is deleted one past the old log's highest LSN,
        # at the refresh's time, with its last values.
        self.assertEqual(
            collected(
                rows,
                "k",
                "v",
                "_informix_op",
                "_informix_change_lsn",
                "_informix_commit_lsn",
                "_informix_commit_time",
            ),
            sorted(
                [
                    ("C", "c1", "d", lsn(7), lsn(7), refresh_time()),
                    (None, "n1", "d", lsn(7), lsn(7), refresh_time()),
                ],
                key=repr,
            ),
        )
        whole = old.collect() + rows.collect() + new.collect()
        self.assertEqual(keyed_state(whole, "k"), keyed_state(new.collect(), "k"))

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
                + [("w", "d", lsn(101), at(31)), ("z", "d", lsn(5), refresh_time())],
                key=repr,
            ),
        )
        whole = old.unionByName(rows).unionByName(new)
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

    def test_a_new_log_that_does_not_sort_after_the_old_one_fails(self):
        # A rebuilt Informix instance starts its logs over: silver would order the old rows
        # after the new ones.
        old = frame(self.keyed, [("A", "a1", "r", 50, at(0))])
        new = frame(self.keyed, [("A", "a2", "r", 10, at(30))])
        with self.assertRaisesRegex(Exception, "does not sort after the old one"):
            corrections(old, new, ("k",)).collect()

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

    def test_an_unchanged_table_needs_no_keyed_corrections(self):
        old = frame(self.keyed, [("A", "a1", "r", 1, at(0))])
        new = frame(self.keyed, [("A", "a1", "r", 100, at(30))])
        self.assertEqual(corrections(old, new, ("k",)).count(), 0)


def refresh(version: int, update: str, micros: int) -> changes_sql.Refresh:
    return changes_sql.Refresh(version, f"{update}-0000-0000-0000-000000000000", micros)


class PlanEpochTests(unittest.TestCase):
    CUTOFF = 1_000

    def plan(self, refreshes, states=None, corrected=(), completed_starts=()):
        return changes_sql.plan_epoch(
            refreshes, states or {}, list(completed_starts), {r.tag for r in corrected}, self.CUTOFF
        )

    def test_a_table_never_refreshed_reads_from_version_0(self):
        plan = self.plan([])
        self.assertEqual((plan.action, plan.start_version, plan.tag), ("start", 0, "start"))

    def test_a_completed_refresh_is_corrected_against_the_version_before_it(self):
        r1 = refresh(15, "aaaaaaaa", 2_000)
        plan = self.plan([r1], {r1.update_id: "COMPLETED"})
        self.assertEqual(
            (plan.action, plan.start_version, plan.tag, plan.old_version),
            ("correct", 15, "aaaaaaaa", 14),
        )
        self.assertEqual(plan.first_uncorrected, r1)

    def test_a_corrected_refresh_or_one_before_the_cutoff_reads_on(self):
        r1 = refresh(15, "aaaaaaaa", 2_000)
        self.assertEqual(self.plan([r1], {r1.update_id: "COMPLETED"}, [r1]).action, "steady")
        old = refresh(9, "bbbbbbbb", 500)
        plan = self.plan([old], {})
        self.assertEqual((plan.action, plan.start_version, plan.tag), ("steady", 9, "bbbbbbbb"))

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
            (plan.action, plan.start_version, plan.tag, plan.old_version),
            ("correct", 22, "dddddddd", 14),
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
        self.assertEqual(self.plan([done, stopped], states, [done], [1_200]).action, "hold")
        plan = self.plan([done, stopped], states, [done], [1_200, 2_500])
        self.assertEqual(
            (plan.action, plan.start_version, plan.tag, plan.old_version),
            ("correct", 15, "aaaaaaaa", 14),
        )


def _functions():
    from pyspark.sql import functions  # pylint: disable=import-outside-toplevel

    return functions


if __name__ == "__main__":
    unittest.main()
