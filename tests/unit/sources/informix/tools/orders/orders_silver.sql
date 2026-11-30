-- Silver for the orders / order_items test. Reads the append-only bronze change logs,
-- orders_log and order_items_log. ${bronze_schema} is the bronze pipeline's catalog.schema,
-- set in this pipeline's configuration (see orders_silver_pipeline.json).

-- orders has a key, so AUTO CDC rebuilds its current rows from the change log.
CREATE OR REFRESH STREAMING TABLE orders;

CREATE FLOW orders_cdc AS AUTO CDC INTO orders
FROM STREAM(${bronze_schema}.orders_log)
KEYS (id)
APPLY AS DELETE WHEN _informix_op = 'd'
SEQUENCE BY _informix_change_lsn
COLUMNS * EXCEPT (_informix_op, _informix_change_lsn, _informix_commit_lsn, _informix_tx_id, _informix_commit_time)
STORED AS SCD TYPE 1;

-- orders history (SCD type 2), by AUTO CDC from the same change log: a version per change,
-- from the one that wrote it to the one that replaced or deleted it. __START_AT and
-- __END_AT (NULL for a version current now) are structs, as in order_items_history: the
-- commit's commit_lsn and commit_time (the source commit time, to the second), so the two
-- line up by either. The versions are in commit order, and within one transaction in
-- change order (change_lsn): a key's changes commit in the order they're made, its row
-- lock seeing to that, so this is the order orders is sequenced by. A version a
-- transaction replaced before committing was never seen: it starts and ends at the same
-- commit_lsn.
CREATE OR REFRESH STREAMING TABLE orders_history;

CREATE FLOW orders_history_cdc AS AUTO CDC INTO orders_history
FROM STREAM(${bronze_schema}.orders_log)
KEYS (id)
APPLY AS DELETE WHEN _informix_op = 'd'
SEQUENCE BY STRUCT(_informix_commit_lsn AS commit_lsn, _informix_change_lsn AS change_lsn,
                   _informix_commit_time AS commit_time)
COLUMNS * EXCEPT (_informix_op, _informix_change_lsn, _informix_commit_lsn, _informix_tx_id, _informix_commit_time)
STORED AS SCD TYPE 2;

-- order_items has no key and can hold identical rows.
-- How many copies of each distinct row exist now: +1 per snapshot (r), insert (c) or
-- updated (u) row, -1 per delete (d) row. An UPDATE of a keyless table lands as a d row
-- with the old values followed by a u row with the new ones.
-- A distinct row is all of the source's columns: * takes them and GROUP BY ALL groups by
-- them, so a column added to the source comes through without an edit (both views are
-- then computed again in full). That includes updated_at: the source's UPDATE and DELETE
-- statements never match on it, but a change record carries the whole row, so the d row
-- of a delete, or of an update's old values, holds the updated_at it replaced and nets
-- against exactly the row it removed.
-- EXCEPT names every column the connector adds. Each differs from one change to the next,
-- so one missing from the list would keep every d row from netting, and no_orphan_deletes
-- would fail the update.
-- Private: only order_items below reads it, so it is not published to the catalog.
-- orders_silver_test_delta_sink.py takes the same counts for its Delta table: keep the
-- two in step.
-- The columns it adds are named __copies and __other_changes, so neither clashes with a
-- source column.
CREATE OR REFRESH PRIVATE MATERIALIZED VIEW order_items_counts (
  -- An operation this view does not know can't be netted, so the refresh fails instead.
  CONSTRAINT known_changes_only EXPECT (__other_changes = 0) ON VIOLATION FAIL UPDATE,
  -- A delete with no matching insert means bronze is missing history.
  CONSTRAINT no_orphan_deletes EXPECT (__copies >= 0) ON VIOLATION FAIL UPDATE
)
AS SELECT
  * EXCEPT (_informix_op, _informix_change_lsn, _informix_commit_lsn, _informix_tx_id, _informix_commit_time),
  sum(CASE WHEN _informix_op IN ('r', 'c', 'u') THEN 1 WHEN _informix_op = 'd' THEN -1 ELSE 0 END) AS __copies,
  sum(CASE WHEN _informix_op IN ('r', 'c', 'u', 'd') THEN 0 ELSE 1 END) AS __other_changes
FROM ${bronze_schema}.order_items_log
GROUP BY ALL
HAVING __copies <> 0 OR __other_changes <> 0;

-- order_items as it is in the source, every column: each row repeated once per copy.
CREATE OR REFRESH MATERIALIZED VIEW order_items
AS SELECT inline(array_repeat(struct(* EXCEPT (__copies, __other_changes)), CAST(__copies AS INT)))
FROM order_items_counts
WHERE __copies > 0;

-- order_items history (SCD type 2) in two steps: each distinct row's number of copies over
-- time, then one row per copy (order_items_history). __START_AT and __END_AT (NULL for a
-- version current now) are structs, as in orders_history: the commit's commit_lsn, which
-- orders the versions, and commit_time (the source commit time, to the second), and
-- change_lsn, the transaction's last change to the row, as a version orders_history shows
-- committed is its transaction's last change to the key. __END_AT is the next version's
-- __START_AT. Commit order, not change order: with no key, two transactions can each
-- insert an identical row at once, and their change LSNs needn't follow their commit
-- order. A keyless table has no identity across an UPDATE: one ends a copy of the old
-- values' row and starts a copy of the new values' row.
-- A distinct row is __row, a struct of every source column, as order_items_counts groups
-- by them: the windows partition by it, and order_items_history unpacks it, so a column
-- added to the source comes through without an edit (both views are then computed again
-- in full). Every column the views add is named __..., so none clashes with a source column.
-- REFRESH POLICY INCREMENTAL on both: under the default AUTO policy the cost model
-- recomputed the count history in full on every refresh of the orders test
-- (CHANGESET_SIZE_THRESHOLD_EXCEEDED, at changesets down to 3% of the change log), where
-- an incremental refresh recomputes only the distinct rows that had new changes, their
-- windows being partitioned by them (WINDOW_FUNCTION).

-- Each distinct row's every number of copies, and from when to when. Private: only
-- order_items_history below reads it, so it is not published to the catalog.
CREATE OR REFRESH PRIVATE MATERIALIZED VIEW order_items_count_history (
  -- A delete with no matching insert means bronze is missing history.
  CONSTRAINT no_orphan_deletes EXPECT (__copies > 0) ON VIOLATION FAIL UPDATE
)
REFRESH POLICY INCREMENTAL
AS WITH per_commit AS (
  -- One net change per distinct row per transaction: changes within one transaction
  -- that cancel out (a delete and re-insert of the same values) leave no version.
  SELECT
    struct(* EXCEPT (_informix_op, _informix_change_lsn, _informix_commit_lsn, _informix_tx_id, _informix_commit_time)) AS __row,
    struct(_informix_commit_lsn AS commit_lsn, max(_informix_change_lsn) AS change_lsn,
           _informix_commit_time AS commit_time) AS __commit,
    sum(CASE WHEN _informix_op = 'd' THEN -1 ELSE 1 END) AS __delta
  FROM ${bronze_schema}.order_items_log
  GROUP BY __row, _informix_commit_lsn, _informix_commit_time
  HAVING __delta <> 0
),
running AS (
  -- __version_no counts the row's versions, those with no copies too, for
  -- order_items_history to find each copy's consecutive ones by.
  SELECT *,
         sum(__delta) OVER w AS __copies,
         lead(__commit) OVER w AS __next_commit,
         row_number() OVER w AS __version_no
  FROM per_commit
  WINDOW w AS (PARTITION BY __row ORDER BY __commit.commit_lsn)
)
SELECT __row, __copies, __version_no, __commit AS __START_AT, __next_commit AS __END_AT
FROM running
WHERE __copies <> 0;

-- order_items history, one row per copy: the rows current now are order_items. Copy n of
-- a distinct row exists while the row has at least n copies, from when it reached n to
-- when it fell below, so a change ends or starts only the copies it removes or adds and
-- the others stay current across it. The copy numbers (__copy) are labels: the source
-- can't tell identical copies apart, and the highest-numbered copies end first.
CREATE OR REFRESH MATERIALIZED VIEW order_items_history
REFRESH POLICY INCREMENTAL
AS WITH copy_versions AS (
  -- Copy n in each version holding at least n copies.
  SELECT h.*, __copy
  FROM order_items_count_history h
  LATERAL VIEW explode(sequence(1, CAST(__copies AS INT))) c AS __copy
),
runs AS (
  -- A copy's consecutive versions are one stretch of its life: along a stretch the row's
  -- version number less the copy's own count of versions stays the same, and a version
  -- without the copy (fewer copies, or none) starts another. One window: the incremental
  -- planner refused a second one in a subquery ("All windows must share the same
  -- partitionSpec") and recomputed the view in full.
  SELECT *,
         __version_no - row_number() OVER (PARTITION BY __row, __copy ORDER BY __version_no) AS __run
  FROM copy_versions
),
stretches AS (
  SELECT __row, __copy,
         min_by(__START_AT, __version_no) AS __START_AT, max_by(__END_AT, __version_no) AS __END_AT
  FROM runs
  GROUP BY __row, __copy, __run
)
SELECT __row.*, __copy, __START_AT, __END_AT
FROM stretches;
