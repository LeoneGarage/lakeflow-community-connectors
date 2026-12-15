# Informix connector — analysis & observability tooling

Operational tooling for validating and monitoring a live Informix ingestion
pipeline. **None of this is connector runtime code**: it lives here, outside the
connector package, so neither the generated `_generated_informix_python_source.py`
nor the prebuilt wheel carries any of it. The suites in the directory above import
these tools by name (its `conftest.py` puts this directory on `sys.path`), as the
tools import each other. Run them from the repository root.

## Files

| File | Purpose |
| --- | --- |
| `count_compare_test_tool.py` | Row-count comparison, Informix (SSM→dbaccess) vs pipeline tables: by default the tables of informix-silver-pipeline (bronze holds change logs), or `--pipeline-id <id>`'s. `--json-out <path>` emits per-table counts for dashboard ingestion; `--warehouse-id <id>` picks the SQL warehouse for the pipeline-side counts (default: the workspace's only warehouse, or its Serverless Starter Warehouse) and `--profile` the Databricks CLI profile (default `demo1`). |
| `phase_switch_test_tool.py` | Snapshot→stream timing: pipeline start → last incremental-snapshot chunk write, per table. `--run-start <utc>` (default: the pipeline's newest update), `--pipeline-id <id>` (default: the pipeline named informix-pipeline), `--warehouse-id <id>` and `--profile`, defaulting as in the count compare. Uses the count compare's table list. |
| `informix_cycles_job_test_tool.py` | Databricks **Job notebook** behind the demo1 job `Informix cycles`: each cycle restarts the demo Informix container, runs informix-pipeline in triggered updates only (a full refresh, then one update after another, each to its end, until `triggered_minutes`, default 35, after the incremental workload started, and one more if none started after the workload ended and at least 33 minutes after it started, the workload running 30), then compares counts and data. informix-pipeline lands append-only change logs, informix-changes-pipeline (`changes_pipeline_name`) keeps them whole across bronze's full refreshes (see `cycles/informix_changes.py` below), and informix-silver-pipeline (`silver_pipeline_name`) builds the current tables from those: the compares read silver. The pipelines run one at a time, in the order the `Informix bronze` job runs them: a changes update first (`catch-up`, so the changes tables hold every row before bronze's full refresh empties it), then a changes update after every bronze update, including run 1's full refresh when the resume test stopped it part-way (that one holds every table, since the snapshot is partial, and the next one takes the resumed snapshot up), and one silver update after the cycle's last bronze run, never a full refresh; the extra and restart runs are bronze, changes, silver. Unlike the job, a cycle runs no bronze update before the full refresh: the container restart has rebuilt testdb by then, so the refresh's corrections carry the whole difference between the previous cycle's end and the rebuilt testdb, as the job's do when its catch-up fails. The changes and silver updates show in the events under the label of the bronze run they follow, with `changes` or `silver` in the update type. With no continuous run to catch a flow up before the compares, a flow that ends a triggered update early shows as a difference. Results land in `main.informix_cycles.events` and `main.informix_cycles.cycles`. A cycle that ends in MISMATCH cancels the remaining cycles, leaving the container and the stopped pipeline as they are for diagnosis (`stop_on_mismatch=false` runs them all). Counts that differ are checked for a CDC stall of the demo server: a bronze update that counts as after the workload (and the extra run's) samples the server's CDC sessions twice, 15 s apart, while it runs, and it is a stall when that update wrote no rows and no activated session had returned anything past the highest commit bronze holds (a session that starts below bronze's position, as a restart held back to where no transaction was open does, returns what bronze already holds before anything new: on 2026-12-15 11 of 12 sessions of a stalled extra run had returned records, each up to the last commit bronze held for its tables). The sessions' counts of log records examined are recorded but not required to agree: most stalls freeze them at one count, but on 2026-12-11 they differed and the engine restart still cleared the stall. A connector that lost changes can look the same; nothing below brings them back, so its cycle still ends MISMATCH. The cycle's final update is checked first, as soon as the counts differ, and otherwise the extra run's update once its counts still differ. A stall is met with the least that may release it, each step followed by a compare: the extra run alone; then a no-op update of one row of `tw241_ovhc` (`sect_no = sect_no`, as the workload's own updates of it) and one more triggered update of each pipeline (`no-op update run`), since on 2026-10-24 a single new captured change released a quiet log's held-back tail; then a restart of the Informix engine (`onmode -kuy`, `oninit -w`; testdb stays, no workload starts) and one more triggered update of each pipeline (`restart run`). The cycle's result and details name the step that left the targets equal (`released_by`), or say the stall was not released; a cycle still differing after the last step is a MISMATCH as before. `restart_on_stall=false` takes every step but the restart. A cycle that still differs without a stall is checked for stuck reads in bronze's last update (the extra run's, else the cycle's last): tables whose reads ended where the update started them while another table of the same update read on past that position. Each table starts an update where the last left it, so such a table had changes it never got to and the update reported it done short of its boundary; the cycle then ends `STUCK READS` instead of `MISMATCH`, its event (`stuck`) and result naming the tables, where they stopped and how far the others got. With `concurrent_workload=true` (default false) each cycle also starts `concurrent_cdc_workload.sh` (below) inside the container once the NewHealth workload is running, staged from the notebook's folder with the two compare tools, and the end-of-workload check waits for both; with it false the cycles run the NewHealth workload alone, as before. `smoke=true` checks everything without restarting the container or running the pipelines. It finds the pipelines by name (`pipeline_name`, default informix-pipeline) and compares the catalog and schema that pipeline writes to, so a recreated pipeline or workspace needs no edit. With `resume_test=true` (the default) the full refresh is stopped on purpose once the index-ordered snapshot of `tw901_claim_note` has recorded a few pages on the staging Volume (`staging_location`), and the triggered update after it must go on from the last page: the snapshot rows' commit time, which is when their scan began, shows whether it did. A cycle whose data matches but whose snapshot was read again from the first row ends `NO RESUME`. A pipeline update that ends FAILED, in any run of a cycle, fails the whole run: the cycle is recorded as `PIPELINE FAILED` with the update's error, the pipeline is stopped, and the notebook raises. |
| `concurrent_cdc_workload.sh` | Optional second workload for the cycles job (`concurrent_workload=true`). The NewHealth workload commits one statement at a time from one session, so no transaction is ever open while another commits; this one runs `CONCURRENT_CDC_WORKERS` sessions (default 3, at most 9: the ids are seven digits) of explicit transactions for `CONCURRENT_CDC_DURATION_MINUTES` (default 30): most write `claim_lines`, which no pipeline captures, before two captured tables (so Informix delivers their BEGIN late and out of LSN order), some stay open 8-20 s before their captured write (a TIMEOUT while they are open) and a few one to two minutes (open across a batch or an update's boundary), with quiet stretches between bursts. Each session inserts under ids of its own (7,000,000 + worker × 100,000) and updates and deletes only those, and every transaction ends before the duration does. Staged with the notebook in `/Users/leon.eller@databricks.com/informix-cycles/`. For a dry run, `CONCURRENT_CDC_DBACCESS` names the command each transaction is piped to, `CONCURRENT_CDC_SLEEP` the pause command and `CONCURRENT_CDC_MAX_TRANSACTIONS` a limit per session. |
| `cycles_dashboard.json` | Serialized AI/BI dashboard definition over the two cycles tables: the latest run's status, cycle results and pipeline updates, and a page across all runs. |
| `cycles/` | The pipelines the cycles job runs. `informix_pipeline_test_ingest.py` is the bronze source: the 32 demo tables, each landing as an append-only change log named `<table>_log` (`destination_table`, the newhealth bronze's naming), and their table options; `informix_pipeline.json` holds the settings to fill in and create it with. It has no `root_path`: the pipeline installs the framework's and the connector's wheels from the repository copy's `wheelhouse/` as its environment dependencies, and the cycles job points them at the wheels there before its runs, since a version bump renames the connector's wheel. The source file registers the connector by its class (`spark.dataSource.register(InformixDataSource)`). `informix_silver.sql` is the silver pipeline (`informix_silver_pipeline.json`), reading each table's `<table>_changes` (see below): AUTO CDC into a streaming table with a `PRIMARY KEY` for each table whose key is a primary key or unique index of the Informix table, count views for every other table (no key, or a key only its configuration gives, such as `primary.keys`). It is generated by `silver_generate_test_tool.py` from the tables' keys, which `silver_keys_job_test_tool.py` reads from the connector's `_community_table_metadata` as a one-time serverless job (environment 5, with the pipeline's two wheels as its environment's dependencies), from the bronze column types, and from the Informix catalog's unique indexes and column nullability (`--informix-catalog`, unloaded by dbaccess with the statements `--catalog-sql` prints); regenerate it when a table's columns, key or indexes change. The job sets `continuous` to false before its runs. On demo1 both pipelines run these files from the Git folder. |
| `cycles/informix_changes.py`, `cycles/changes_sql.py`, `cycles/informix_changes_pipeline.json`, `cycles/informix_bronze_job.json`, `cycles/bronze_refresh_test_tool.py`, `cycles/pipeline_mode_test_tool.py`, `cycles/bronze_corrections_test_tool.py` | Keeps each bronze change log whole across bronze full refreshes, so silver's histories carry on instead of being rebuilt. The changes pipeline (`informix_changes.py`, settings in `informix_changes_pipeline.json`) keeps a `<table>_changes` streaming table next to each bronze `<table>_log` (`changes.bronze_suffix` `_log`), in the bronze schema, with `pipelines.reset.allowed = false`; silver reads those. Its flow from each bronze table is one per bronze epoch: named after the latest `DLT REFRESH`, starting from bronze's snapshot when it first runs (the rows since that refresh, or all rows before any) with `skipChangeCommits`, so a refresh's truncate is skipped and a refresh that drops a column or changes a type starts a fresh stream. It doesn't replay bronze's log from a version: OPTIMIZE and VACUUM remove the files of old versions, and the replay fails with `DELTA_FILE_NOT_FOUND` (seen on newhealth). For a refresh after `changes.correct_refreshes_after` it adds a run-once flow of corrections (`changes_sql.corrections_sql`), from the bronze version before the refresh and the table now: a `d` row for each key of a keyed table (silver's AUTO CDC `KEYS`) live at the end of the old log with no new row, at the start of the refresh's epoch (both LSNs zero) and the refresh's time; for a keyless table, each distinct row's old copies as `d` rows at its first new commit, or at the epoch's start. Every row the pipeline writes carries `_changes_epoch`: 0 for the epoch the changes table starts in (before any refresh, or from one before `changes.correct_refreshes_after`), so an epoch-0 snapshot row is the initial snapshot's; then each later refresh's commit time in microseconds. Silver sequences by `E`, the epoch zero-padded, `.` and the LSN (`changes_sql.sequence_sql()`), so a refresh's rows sort after every earlier epoch's even when the source's LSNs went back (a point-in-time restore, another instance), and a bronze full refresh is all such a rewind needs; rows from before the column read as epoch 0. Silver's SQL names the column, so a changes update must add it before silver's next update, as the job's order does. The query fails (`raise_error`) when the old log doesn't fold, an LSN is malformed, or the result doesn't fold to the new snapshot. Each table's plan (`changes_sql.plan_epoch`) comes from bronze's refreshes and event log. Each update records its plan on its flows' `spark_conf` (`changes_sql.plan_conf`), and the next plans from their latest definitions in this pipeline's event log (`changes_sql.recorded_plans`), reading bronze's history only for a table a full refresh reset since (the bronze event log's flow definitions say `isResetting`), newest commits first, back to that refresh: Delta keeps history for 30 days by default (`delta.logRetentionDuration`), and a refresh that had aged out of it read as none, renaming the flow and appending bronze's whole snapshot again; reading all 32 tables' histories also took about three minutes of every update's graph build (measured 2026-12-15). A table with no record, or flows from before plans were recorded that hold or correct a refresh, reads its whole history once; a changes table without flow definitions in the event log, or a plan that would rename a flow with no refresh since, fails the update. From the refreshes: a refresh still running fails the update; one that failed or was cancelled holds the table, its flow from bronze replaced by a run-once flow that appends nothing (SDP refuses a streaming table without a flow), so its partial snapshot is never read, until a bronze update reads the table to the end (the stopped snapshot resumed) or another refresh completes; that one is corrected against the log before the first uncorrected refresh. A bronze update read a table to the end when its flows ran in it and it completed, or when they reported COMPLETED in it (`changes_sql.table_completions`, from the flows' definitions and progress events): an update of other selected tables only, where the table's flows are EXCLUDED, doesn't take up its partial snapshot. Before corrections, the pipeline checks from its event log that a changes update started after bronze's last commit before that first uncorrected refresh and completed. The job `Informix bronze` (`informix_bronze_job.json`) runs bronze, changes and silver updates; with `full_refresh=true` it runs a bronze update and a changes update first, then the bronze full refresh, a changes update (which adds the corrections) and a silver update. `full_refresh` can instead name the tables to fully refresh, comma- or space-separated, as the Informix table (`tw060`) or its bronze table (`tw060_log`): the same steps, with a full refresh of those tables only (the update's `full_refresh_selection`; the other tables' flows are EXCLUDED from it), and the changes update corrects each refreshed table on its own. Any value but `false` takes the full refresh path. The full refresh is a serverless script task, `bronze_refresh_test_tool.py`, since a job's pipeline task takes only a fixed table list: it refuses a name that isn't a table of the bronze pipeline (or a value mixing `true` with names) before starting anything, starts one bronze update, and fails unless it completes. Cancelling the job run asks it to stop that update, best effort (not tested live): check the bronze pipeline, and stop it there if it still runs. The bronze catch-up is best effort (the changes catch-up has `run_if: ALL_DONE`), since broken source CDC is what a full refresh mends; the run then ends Succeeded with failures. It is the same script (`--catch-up`): one triggered update of every bronze table but each table the refresh covers whose last full refresh ended FAILED or CANCELED with no update completed since. Such a refresh left a partial snapshot, which the catch-up would resume and finish, only for the refresh to snapshot the table again and the changes pipeline to correct it twice; left out, it is never read, and the refresh snapshots it once, from the start. Every other table catches up as before, an interrupted one the refresh leaves alone too (its catch-up finishes it); with nothing left, no update starts. The updates' records tell which tables a refresh covered, so a refresh that ended short counts for all of them. The job's `mode` parameter is `triggered` (the default), `streaming` or `stopped`. Every run first stops streaming (`pipeline_mode_test_tool.py --phase stop`, a serverless script task): each of the three pipelines is set to triggered (its continuous setting false), a continuous update still running is stopped and a triggered one waited for, until each is idle. With `mode=stopped` that stop is the whole run: nothing else runs, and the pipelines are left triggered and idle; a `full_refresh` other than `false` with it is refused before anything changes. A full refresh then runs its steps above in triggered or streaming mode, as triggered updates: it needs streaming stopped, since the changes pipeline's running flow would otherwise read bronze's refreshed snapshot as more of the old epoch. Without one, the stop decides whether the triggered updates run (task value `run_triggered`, read by the `is_triggered` condition): always in triggered mode, never in stopped mode; in streaming mode only when a table the pipelines read is missing, as on a first run or for a table added to silver. For each table silver's SQL names (`changes.silver_sql` of the changes pipeline, parsed as `changes_sql` does) those are bronze's `<table>_log` and `<table>_changes`, in `bronze_schema`: started together, a pipeline would start before the one it reads had made its tables, so the updates run once in order first. With `mode=streaming` the run ends by starting streaming (`--phase start`): straight after the stop, or after the triggered updates or the full refresh's silver update. Each pipeline is set to continuous and started, bronze first, and the task waits until each update is RUNNING, failing if one ends first. The pipelines stream on after the run, retrying failures as production pipelines do, until the next run stops them; run the job with `mode=triggered` to go back to triggered updates. Each streaming run thus restarts the pipelines, which also takes up new code or wheels. Continuous updates never complete, so a table the changes pipeline holds after a failed or cancelled refresh is released only by a completed bronze update: a triggered run's, or a full refresh's. Any other `mode` value fails the run before anything changes. Silver needs no full refresh; one from the changes tables gives the same tables. `bronze_corrections_test_tool.py` (with `--bronze-suffix _log`) is a read-only dry run of the same corrections. `changes.silver_sql` (and the dry run's `--silver-sql`) takes one silver SQL file or several of one pipeline, comma-separated, as newhealth's three are: a table keyed in any of them is keyed. Tests: `test_informix_bronze_corrections.py`, on a local Spark session (PySpark 4 needs `JAVA_HOME` at Java 17 or later; they skip otherwise), `test_informix_bronze_refresh.py` (the script, with a fake API client) and `test_informix_pipeline_mode.py` (the mode script, with a fake pipelines API, and the job's task graph). |
| `lakebase_project_gc_test_tool.py` | Lists the connector's unused Lakebase projects and, with `--delete`, deletes them (see the connector README's *Deleting unused Lakebase projects*). |
| `keyless_star_probe_test_tool.py` | Live end-to-end probe of keyless tables keyed with `primary.keys: "*"`: SCD1, SCD2 and change-log destinations through DML and schema changes (see below). |
| `orders/` | Live test of a keyless one-to-many child table that holds identical rows: Informix tables and workload, an append-only bronze pipeline, a silver pipeline that rebuilds the table from its change log, and a comparison with the source (see below). |

## Keyless whole-row-key probe

`keyless_star_probe_test_tool.py` creates fresh run-suffixed keyless tables in the
demo `testdb`, ingests them with a throwaway serverless pipeline that installs this
checkout's framework and connector wheels from `wheelhouse/` (rebuild the connector's with
`tools/scripts/build_wheelhouse.py informix` after changing it), and checks every
destination against a model of the README's semantics after each step:

- `<run>_s1` SCD type 1, `<run>_s2` SCD type 2, `<run>_log` a change log keyed with
  `"*"` (`append.only.ingestion: "true"`), all `snapshot.mode: initial` with
  `snapshot.scan: cursor`;
- `<run>_hb`, a keyed heartbeat updated before every update, whose value shows the
  update read to the end of the log.

Phases: 1 initial snapshot with duplicates and NULLs; 2 inserts, key-changing and
no-op updates, deletes, one duplicate copy, a transaction; 3 a nullable column added
(the key grows); 4 INTEGER widened to BIGINT; 5 a nullable column dropped (the key
shrinks; rows that differed only in it collide, then one copy is deleted); 6 a NOT
NULL column dropped; 7 a drop and an add in one step (must fail, then a full refresh
recovers); 8 a column added with a default (same); 9 a column dropped while a
continuous update runs (must fail asking for a restart; the restarted update adopts
the shorter key); 10 exact copies (two inserted collapse to one row, updating one copy
removes the shared row, a row updated into a copy of another, one copy of it deleted);
11 widenings (VARCHAR(20) to VARCHAR(40), INTEGER to DECIMAL(12,2), DECIMAL(12,2) to
DECIMAL(14,2), each with a key change on a row from before it); 12 a narrowing,
DECIMAL(14,2) to DECIMAL(10,2) (must fail, then a full refresh recovers).

```bash
.venv/bin/python tests/unit/sources/informix/tools/keyless_star_probe_test_tool.py \
  [--warehouse-id <id>] \
  [--mode continuous|triggered] [--start-phase N] [--end-phase N] [--keep] \
  [--report out.json]
```

`--mode continuous` (the default) keeps one continuous update running and has each
step wait for its changes to arrive. Informix refuses DDL on a table while a CDC
session captures it (`cdc_set_fullrowlogging` returns -83710, `ALTER` fails with
19816), so a DDL step stops the pipeline first and retries the DDL until Informix has
closed the sessions, a few seconds later; the next step starts a new update, which is
also what a key that shrank needs. `--mode triggered` runs a triggered update per step
instead. `--start-phase N` replays phases 1..N-1 on the model alone, builds the tables
in that state, checks a full refresh of them, and starts at phase N. `--keep` leaves
the pipeline (and its event log) in place; without it the pipeline, its destination
tables and the workspace folder are deleted at the end. Informix tables are never
dropped.

Two behaviours of the demo server shape the probe:

- **Late delivery.** Informix's CDC log reader can sit at a checkpoint for minutes
  before it passes on changes. A triggered update then ends after one empty batch per
  flow. Each step waits up to 15 minutes for the heartbeat: continuous mode on its one
  running update, triggered mode by running more updates, which typically took 2-6.
  Lateness is reported as `lagged`. Each table's upsert and delete flows checkpoint on
  their own, so the heartbeat proves only its own flow caught up: a check that finds a
  destination short re-checks (continuous) or runs more updates (triggered) within the
  same budget before it fails. Wrong rows stay wrong; late ones settle and are reported.
- **Server-wide CDC stalls.** If the heartbeat never arrives, CDC has stopped
  delivering for every session on the server; only restarting Informix clears it. The
  probe records the stall with the server's CDC state (`stalls` in the report),
  restarts the Informix engine inside the container (`onmode -kuy`, then `oninit -w`),
  which keeps `testdb` and every table, resets the probe tables to the rows the stalled
  phase found, checks a full refresh, and reruns that phase, at most three times per
  run. If the phase had already changed the tables' DDL, the probe restarts the
  container instead, which rebuilds `testdb` (dropping every table on the server) and
  starts the demo workload, and recreates its tables as the phase found them.

Phase 9 retries its DDL until it lands between two polls of the running update. If
none of 40 tries gets through, the drop is applied with the pipeline stopped, the
restart check still runs, and the run lists the guard as not reached (`skipped`).

Live results, 2026-10-24:

- **Informix 14.10.FC9W1DE, triggered mode.** Every phase was run, some with
  `--start-phase`. All checks pass except phase 8's "the update ends as FAILED" (fixed
  since, below). Four stalls hit; the probe recovered three by restarting the
  container.
- **14.10.FC13W10DE, continuous mode** (runs 15-18, 21:36-23:07). Every phase passes
  except phase 12's error check, which originally looked only for the connector's
  message (below); phase 8 passes too. No stall or long hold. DML arrived in about
  0.4 minutes, a step after DDL in 2-6 minutes including the new update's start, and
  the settling check matched a lagging destination once. The same server held one
  triggered run's changes for 9 minutes at a checkpoint.

Findings:

- **SCD2 collision (phase 5).** Deleting one of two rows that collided after a drop
  closes every SCD2 version tied for newest. Rows loaded by one snapshot share a start
  position, so both close; the probe models this, and the connector README now says
  so (it said SCD2 "closes only the newest version").
- **Hang on a defaulted key column (phase 8, triggered mode; fixed).** The upsert flows
  failed with the expected "added … with a default … run a full refresh", but each
  table's delete flow waited for the upsert reader's schema-transition record, which
  was never published, and kept running empty batches, so a triggered update never
  ended (a continuous update failed as a whole within two minutes). The delete reader
  now runs the same default check and fails with the same error, and a triggered delete
  reader stops waiting after `cdc.shared.state.wait.seconds`. Rerun live: the triggered
  update fails within two minutes, every flow with the default error.
- **A narrowing fails before the connector sees it (phase 12).** The update fails at
  its start with the pipeline's `CANNOT_UPDATE_TABLE_SCHEMA` ("Failed to merge the
  current and new schemas") for the change-log destination: the narrower type the
  connector reports can't merge into the existing column, and the connector's own
  "changed column … other than by widening it; run a full refresh" never appears. The
  data is safe and a full refresh recovers; the connector README now names this error.
  The probe accepts either.
- **Exact copies (phase 10)** behave as documented: they collapse to one row, and a
  change to one copy at the source removes the shared row from the target while the
  other copy stays at the source.

## Orders test (keyless child table with identical rows)

`orders/` checks that a keyless table's change log and the silver table rebuilt from it
hold every source row the right number of times, while the source changes during the
snapshot. `orders` has a primary key; `order_items` has none, has a non-unique index on
`order_id`, and holds exact duplicates. The workload deletes all of an order's items and
inserts new ones, in one transaction or several, inserts without deleting, and updates
an order's items by `order_id`: all of them, those of one sku, or to the values they
already have. No update changes `order_id`, the column the snapshot pages by.

| File | Purpose |
| --- | --- |
| `orders_setup.sh`, `orders_lib.sh` | Create and seed the two tables in `testdb` (300 orders, about a third of the item rows written two or three times). |
| `orders_workload.sh` | The workload, one transaction a second for the given minutes (default 15). |
| `orders_fingerprint.sh` | Source side of the comparison: `order_items` summed up in 25 buckets, then every distinct row with its number of copies. |
| `orders_bronze_test_ingest.py` | Bronze pipeline source: both tables append-only, as `orders_log` and `order_items_log`; `order_items` with `snapshot.scan: keyset`, under which the connector picks the index on `order_id`. |
| `orders_silver.sql` | Silver pipeline source: `orders` by AUTO CDC, and its history, `orders_history`, by AUTO CDC as SCD type 2 from the same change log. `orders_history`'s `__START_AT`/`__END_AT` are structs of the commit's `commit_lsn` and `commit_time`, as `order_items_history`'s are, so the two line up by either, and of `change_lsn`, which orders a key's changes within one transaction; a version replaced before its transaction committed starts and ends at the same `commit_lsn`. `order_items` is each distinct row's current number of copies (+1 for `r`, `c` and `u` rows, -1 for `d`) expanded back into rows, read from the private count history below. `order_items_history` is SCD type 2 of `order_items`, one row per copy: copy n of a distinct row lasts from when the row reached n copies to when it fell below (`__START_AT`/`__END_AT`, NULL for a copy current now, structs of the commit's `commit_lsn`, which orders the versions, and `commit_time`; commit, not change, LSNs, as two transactions can insert identical keyless rows at once), so a change ends or starts only the copies it removes or adds; its current rows are `order_items`. It is built from a private view, kept out of the catalog, `order_items_count_history`: each distinct row's number of copies over time, which fails the update on an operation other than `r`, `c`, `u` or `d`, or a delete with no matching insert. Both history views are refreshed with `REFRESH POLICY INCREMENTAL`, which plans them as `WINDOW_FUNCTION` and `GENERIC_AGGREGATE`, recomputing only the distinct rows with new changes: under the default policy the cost model recomputed the count history in full on every refresh. No view lists the source columns: they group by `* EXCEPT` the connector's columns, and the history views carry a distinct row as one struct, so a column added to the source comes through without an edit. The columns the views add are named `__...`, so none clashes with a source column. |
| `orders_silver_test_delta_sink.py` | Second silver example in the same pipeline: the same `order_items` kept in a standard Delta table (the pipeline configuration's `order_items_delta_table`, which must be set; the settings file names it `order_items_delta`) by a foreachBatch sink, so it has history and time travel. Each batch rebuilds the orders it touches from the bronze change log and swaps their rows in with `replaceWhere` writes, 10,000 orders to a write and the whole table above 50,000. The first batch of a stream, `batch_id` 0, comes on the first update and on every full refresh, and replaces the whole table, so a full refresh clears what was there; so does a batch that finds a table this stream did not write, which a table property tells; when bronze is empty, so that no batch would run, the table is emptied as the pipeline starts. |
| `orders_bronze_pipeline.json`, `orders_silver_pipeline.json` | Pipeline settings to fill in and create the two pipelines with. Bronze has no `root_path`: it installs the framework's and the connector's wheels, and `orders_run.sh` points its dependencies at those in the `wheelhouse/` of the repository copy its source file is in before its first update. |
| `orders_run.sh` | Points bronze's dependencies at the Git folder's wheels (see the pipeline settings below), then a silver run after every bronze run: bronze full refresh during the workload and a silver full refresh after it, then bronze and silver updates in turn until the workload has ended and two more of each to drain it, so that silver ends incremental. The silver full refresh finds the Delta table holding the previous run's rows. |
| `orders_compare_test_tool.py` | Compares both silver tables, `order_items` and `order_items_delta`, with the fingerprint: the bucket sums (`MATCH` or `MISMATCH`), then row by row, every column and the number of copies (`ROWS MATCH` or `ROWS MISMATCH`, listing the rows that differ). Prints `ERROR` for a table it cannot read, and exits 1 on any of these. |

Steps:

1. Copy `orders_lib.sh`, `orders_setup.sh`, `orders_workload.sh` and `orders_fingerprint.sh`
   into the Informix container and run `orders_setup.sh` there.
2. Use `orders_bronze_test_ingest.py`, `orders_silver.sql` and
   `orders_silver_test_delta_sink.py` from a Git folder of this repository (`orders_run.sh`
   finds bronze's wheels in its `wheelhouse/`), fill in the two pipeline JSON files and
   create the pipelines
   (`databricks pipelines create --json @orders_bronze_pipeline.json`).
3. Start `orders_workload.sh 15` in the container and, while it runs,
   `orders_run.sh <bronze id> <silver id> <workload end, UTC HHMMSS> [profile]`.
4. After the workload has ended, save the output of `orders_fingerprint.sh` to a file and
   run `orders_compare_test_tool.py <file> --warehouse-id <id> --silver <catalog>.orders_silver
   --bronze <catalog>.orders_bronze`.

The tables are captured by CDC once the bronze pipeline has run; a restart of the demo
container rebuilds `testdb` without them.
