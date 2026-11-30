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
CREATE OR REFRESH PRIVATE MATERIALIZED VIEW order_items_counts (
  -- An operation this view does not know can't be netted, so the refresh fails instead.
  CONSTRAINT known_changes_only EXPECT (other_changes = 0) ON VIOLATION FAIL UPDATE,
  -- A delete with no matching insert means bronze is missing history.
  CONSTRAINT no_orphan_deletes EXPECT (copies >= 0) ON VIOLATION FAIL UPDATE
)
AS SELECT
  * EXCEPT (_informix_op, _informix_change_lsn, _informix_commit_lsn, _informix_tx_id, _informix_commit_time),
  sum(CASE WHEN _informix_op IN ('r', 'c', 'u') THEN 1 WHEN _informix_op = 'd' THEN -1 ELSE 0 END) AS copies,
  sum(CASE WHEN _informix_op IN ('r', 'c', 'u', 'd') THEN 0 ELSE 1 END) AS other_changes
FROM ${bronze_schema}.order_items_log
GROUP BY ALL
HAVING copies <> 0 OR other_changes <> 0;

-- order_items as it is in the source, every column: each row repeated once per copy.
CREATE OR REFRESH MATERIALIZED VIEW order_items
AS SELECT inline(array_repeat(struct(* EXCEPT (copies, other_changes)), CAST(copies AS INT)))
FROM order_items_counts
WHERE copies > 0;

-- order_items history (SCD type 2): for each distinct row, every number of copies it has
-- had, and from when to when; __END_AT is NULL for the current version. A keyless table
-- has no identity across an UPDATE, so one ends a version of the old values' row and
-- starts one of the new values' row. The versions current now, each repeated once per
-- copy, are order_items. __START_AT and __END_AT are source commit times, to the second;
-- __START_LSN and __END_LSN order commits within one second. The windows partition by
-- every source column, so a column added to the source must be added to them (that
-- recomputes the view in full). REFRESH POLICY INCREMENTAL: under the default AUTO policy
-- the cost model recomputed this view in full on every refresh of the orders test
-- (CHANGESET_SIZE_THRESHOLD_EXCEEDED, at changesets down to 3% of the change log), where
-- an incremental refresh recomputes only the distinct rows that had new changes, their
-- windows being partitioned by them (WINDOW_FUNCTION).
CREATE OR REFRESH MATERIALIZED VIEW order_items_history (
  -- A delete with no matching insert means bronze is missing history.
  CONSTRAINT no_orphan_deletes EXPECT (copies > 0) ON VIOLATION FAIL UPDATE
)
REFRESH POLICY INCREMENTAL
AS WITH per_commit AS (
  -- One net change per distinct row per transaction: changes within one transaction
  -- that cancel out (a delete and re-insert of the same values) leave no version.
  SELECT order_id, sku, qty, price, note, updated_at,
         _informix_commit_lsn AS commit_lsn,
         max(_informix_commit_time) AS committed_at,
         sum(CASE WHEN _informix_op = 'd' THEN -1 ELSE 1 END) AS delta
  FROM ${bronze_schema}.order_items_log
  GROUP BY ALL
  HAVING delta <> 0
),
running AS (
  SELECT *,
         sum(delta) OVER w AS copies,
         lead(committed_at) OVER w AS ended_at,
         lead(commit_lsn) OVER w AS ended_lsn
  FROM per_commit
  WINDOW w AS (PARTITION BY order_id, sku, qty, price, note, updated_at ORDER BY commit_lsn)
)
SELECT order_id, sku, qty, price, note, updated_at, copies,
       committed_at AS __START_AT, ended_at AS __END_AT,
       commit_lsn AS __START_LSN, ended_lsn AS __END_LSN
FROM running
WHERE copies <> 0;
