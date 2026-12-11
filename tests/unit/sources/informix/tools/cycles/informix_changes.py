"""The changes pipeline: each bronze change log kept whole across bronze full refreshes.

A bronze full refresh truncates the bronze table (a DLT REFRESH commit) and lands a new
snapshot. This pipeline keeps <table>_changes next to each bronze table, in the bronze
schema, and never truncates it (pipelines.reset.allowed = false): silver reads the change
log from it, so its histories carry on across a refresh instead of being rebuilt.

For each table silver reads (its SQL file names them, and the keys it folds them by):
- <table>_changes, a streaming table that only ever gets appends.
- One flow from the bronze table per bronze epoch, named after the latest DLT REFRESH and
  starting from bronze's snapshot when the flow first runs (the rows since that refresh,
  or all rows before any), with skipChangeCommits: the truncate is skipped. A new flow,
  with a new checkpoint, for each refresh: an existing stream fails on a refresh that
  drops a column or changes a type, where a new one reads only the new schema.
  Between refreshes an added column or a widened type flows through
  (pipelines.enableTypeWidening and allowSourceColumnTypeChange on this pipeline). Each
  row it writes carries _changes_epoch (changes_sql.EPOCH_COLUMN): 0 for the epoch the
  changes table starts in, then each later refresh's commit time in microseconds. Silver
  sequences by the epoch, then the LSN (changes_sql.sequence_sql), so a refresh's rows come
  after every earlier epoch's, even when the source's LSNs went back (a point-in-time
  restore, another instance).
- For a refresh not yet corrected (after changes.correct_refreshes_after, and whose
  corrections flow hasn't completed), a run-once flow that appends the corrections
  (changes_sql.corrections_sql), from the bronze version before the first refresh not yet
  corrected and the bronze table now: the whole log then folds to the new snapshot. Run
  once per refresh, by its name; SDP runs it again only after a full refresh of its
  target, which never happens here.

changes_sql.plan_epoch decides, for each table, from bronze's history and event log:
- a refresh whose update failed or was cancelled, with no bronze update since that read
  the table to the end (every flow writing it completed: a bronze update of other selected
  tables doesn't count), leaves a partial snapshot: the table is held, its flow from bronze
  replaced by a run-once flow that appends nothing (SDP refuses a streaming table without a
  flow), so nothing reads the partial snapshot. Whatever then completes it, a triggered
  update that resumes the stopped snapshot or another refresh, is corrected against the
  log before the failed refresh;
- a refresh still running fails the update: its snapshot isn't whole yet.
Before a refresh's corrections, a changes update must have started after the bronze
table's last commit before the first uncorrected refresh and completed (this pipeline's
event log): the previous flow read every row of the old log, as a triggered update reads
everything its source had when it began. The Informix bronze job runs one just before every
bronze full refresh; a bronze catch-up before it is best effort, as broken source CDC is
what a full refresh mends. A check failing fails the update before any flow runs.

Every flow casts to the changes table's current column types, read from
information_schema: a pipeline's own tables can't be read while its graph builds.
Silver must not update between a bronze full refresh and the changes update after it: it
would read the new snapshot without its corrections.

Configuration (pipeline parameters):
- bronze_schema: catalog.schema of the bronze tables; the changes tables go there too.
- changes.silver_sql: the silver pipeline's SQL file, as a /Workspace path, or several of
  them comma-separated (a table keyed in any is keyed).
- changes.bronze_suffix: what the bronze table names end in beyond the table's own
  (_log on demo1, as in newhealth: tw201_log's changes table is tw201_changes).
- changes.bronze_event_log: the bronze pipeline's event log table.
- changes.event_log: this pipeline's event log table.
- changes.correct_refreshes_after: an ISO timestamp. A refresh before it gets no
  corrections: it was corrected otherwise, or came before this pipeline.

Run with root_path set to this folder, which puts changes_sql on the path. Named without
_test, like changes_sql; it lives under tests/, so the connector's merge and wheel leave it
out.
"""

import collections
import concurrent.futures
from dataclasses import dataclass

import changes_sql
from pyspark import pipelines as dp
from pyspark.sql import functions

# spark is the pipeline's session, which SDP provides to a pipeline source file.
_conf = spark.conf.get  # noqa: F821

BRONZE = _conf("bronze_schema")
SILVER_SQL = _conf("changes.silver_sql")
SUFFIX = _conf("changes.bronze_suffix", "")
BRONZE_EVENT_LOG = _conf("changes.bronze_event_log")
OWN_EVENT_LOG = _conf("changes.event_log", "")
CORRECT_AFTER = _conf("changes.correct_refreshes_after")
CATALOG, SCHEMA = BRONZE.split(".")


@dataclass
class Bronze:
    """A bronze table's full refreshes, and the commit time of each of its versions."""

    table: str
    refreshes: list
    commit_times: dict


def _sql(text: str):
    return spark.sql(text)  # noqa: F821


def _rows_or_none(text: str):
    # This pipeline's own event log only exists once it has run an update.
    try:
        return _sql(text).collect()
    except Exception as error:  # noqa: BLE001 - a missing table reads as no rows
        if "TABLE_OR_VIEW_NOT_FOUND" in str(error):
            return []
        raise


def _bronze(changes: str) -> Bronze:
    table = f"{BRONZE}.{changes_sql.bronze_name(changes, SUFFIX)}"
    history = _sql(
        "SELECT version, timestamp, unix_micros(timestamp) AS micros, operation, "
        f"operationParameters FROM (DESCRIBE HISTORY {table})"
    ).collect()
    refreshes = [
        changes_sql.Refresh(row["version"], row["operationParameters"]["updateId"], row["micros"])
        for row in history
        if row["operation"] == "DLT REFRESH"
    ]
    return Bronze(table, refreshes, {row["version"]: row["timestamp"] for row in history})


def _target_types() -> dict[str, dict[str, str]]:
    names = ", ".join(f"'{name}'" for name in TABLES)
    rows = _sql(
        "SELECT table_name, column_name, full_data_type FROM "
        f"{CATALOG}.information_schema.columns "
        f"WHERE table_schema = '{SCHEMA}' AND table_name IN ({names})"
    ).collect()
    types: dict[str, dict[str, str]] = collections.defaultdict(dict)
    for row in rows:
        types[row["table_name"]][row["column_name"]] = row["full_data_type"]
    return types


def _cast(frame, types: dict[str, str]):
    return frame.select(
        [frame[c].cast(types[c]).alias(c) if c in types else frame[c] for c in frame.columns]
    )


def _nothing(types: dict[str, str], bronze_table: str):
    # No rows, in the changes table's columns; in bronze's for a table not yet created.
    if not types:
        return spark.read.table(bronze_table).limit(0)  # noqa: F821
    columns = ", ".join(
        f"CAST(NULL AS {kind}) AS {changes_sql.quote(name)}" for name, kind in types.items()
    )
    return _sql(f"SELECT {columns} LIMIT 0")


def _updates(event_log: str) -> list:
    return _rows_or_none(
        "SELECT origin.update_id AS update_id, min(timestamp) AS started, "
        "unix_micros(min(timestamp)) AS started_micros, "
        "max_by(details:update_progress.state, timestamp) AS final "
        f"FROM {event_log} WHERE event_type = 'update_progress' GROUP BY 1"
    )


def _flows(event_log: str) -> list:
    # Every status each flow reported in each update, with its output table and when the
    # update began: changes_sql.table_completions folds them into the updates that read a
    # table to the end. A flow's definition names its output table.
    return _rows_or_none(
        "WITH starts AS (SELECT origin.update_id AS update_id, "
        "unix_micros(min(timestamp)) AS started_micros "
        f"FROM {event_log} WHERE event_type = 'update_progress' GROUP BY 1), "
        "targets AS (SELECT DISTINCT origin.update_id AS update_id, origin.flow_name AS flow, "
        "CAST(details:flow_definition.output_dataset AS STRING) AS target "
        f"FROM {event_log} WHERE event_type = 'flow_definition'), "
        "ends AS (SELECT origin.update_id AS update_id, origin.flow_name AS flow, "
        "collect_set(CAST(details:flow_progress.status AS STRING)) AS statuses "
        f"FROM {event_log} WHERE event_type = 'flow_progress' "
        "AND details:flow_progress.status IS NOT NULL GROUP BY 1, 2) "
        "SELECT targets.target, ends.update_id, starts.started_micros, ends.statuses FROM ends "
        "JOIN targets USING (update_id, flow) JOIN starts USING (update_id)"
    )


def _corrected_tags() -> dict[str, set[str]]:
    # The refreshes each table's corrections flow has completed for, by the flow's name:
    # <table>_changes_corrections_<tag>.
    tags: dict[str, set[str]] = collections.defaultdict(set)
    for row in _rows_or_none(
        "SELECT DISTINCT origin.flow_name AS flow FROM "
        f"{OWN_EVENT_LOG} WHERE event_type = 'flow_progress' "
        "AND details:flow_progress.status = 'COMPLETED' AND origin.flow_name LIKE '%_corrections_%'"
    ):
        changes, _, tag = row["flow"].split(".")[-1].rpartition("_corrections_")
        tags[changes].add(tag)
    return tags


def _check_caught_up(changes: str, bronze: Bronze, plan, own_updates) -> None:
    # The flow before the first uncorrected refresh read every row of the old log: some
    # changes update began after bronze's last commit before that refresh, and completed.
    before = plan.first_uncorrected.version - 1
    last_old_commit = bronze.commit_times.get(before)
    if last_old_commit is not None and not any(
        row["final"] == "COMPLETED" and row["started"] > last_old_commit for row in own_updates
    ):
        raise RuntimeError(
            f"{changes}: no changes update completed after {bronze.table}'s last commit before "
            f"its full refresh {plan.first_uncorrected.update_id} (version {before}, "
            f"{last_old_commit}), so rows of the old log may be missing. Run a changes update "
            "before every bronze full refresh."
        )


def _define(changes: str, keys, bronze: Bronze, plan, types: dict[str, str]) -> None:
    target = f"{BRONZE}.{changes}"
    dp.create_streaming_table(
        name=target,
        comment=f"The change log of {bronze.table}, kept across its full refreshes.",
        table_properties={"pipelines.reset.allowed": "false"},
    )
    if plan.action == "hold":
        # SDP refuses a streaming table without a flow, and a table dropped from the graph
        # can be dropped from the catalog: a run-once flow that appends nothing keeps it.
        print(f"{changes}: held, nothing read from bronze: {plan.note}")

        @dp.append_flow(target=target, name=f"{changes}_hold_{plan.tag}", once=True)
        def _hold():
            return _nothing(types, bronze.table)

        return

    @dp.append_flow(target=target, name=f"{changes}_from_{plan.tag}")
    def _from_bronze():
        # No startingVersion: a new flow starts from bronze's current snapshot, which holds
        # exactly the rows since the latest refresh (or all rows before any). Replaying the
        # log from plan.start_version re-reads files that OPTIMIZE compacted and VACUUM
        # deleted, and fails with DELTA_FILE_NOT_FOUND.
        stream = spark.readStream.option("skipChangeCommits", "true").table(bronze.table)  # noqa: F821
        return _cast(stream, types).withColumn(
            changes_sql.EPOCH_COLUMN, functions.lit(plan.epoch).cast("bigint")
        )

    if plan.action != "correct":
        return
    old_source = f"{bronze.table} VERSION AS OF {plan.old_version}"
    old_columns = [
        (f.name, f.dataType.simpleString())
        for f in _sql(f"SELECT * FROM {old_source}").schema.fields
    ]
    new_columns = [
        (f.name, f.dataType.simpleString())
        for f in spark.table(bronze.table).schema.fields  # noqa: F821
    ]
    query = changes_sql.corrections_sql(
        old_source,
        bronze.table,
        old_columns,
        new_columns,
        types,
        keys,
        f"timestamp_micros({plan.latest.micros})",
        changes,
        plan.epoch,
    )

    @dp.append_flow(target=target, name=f"{changes}_corrections_{plan.tag}", once=True)
    def _corrections():
        return _cast(_sql(query), types)


# One silver SQL file, or several of one pipeline, comma-separated (newhealth's).
_silver_sqls = []
for _path in (path.strip() for path in SILVER_SQL.split(",") if path.strip()):
    with open(_path, encoding="utf-8") as handle:
        _silver_sqls.append(handle.read())
TABLES = changes_sql.silver_tables_of(_silver_sqls)
with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
    BRONZES = dict(zip(TABLES, pool.map(_bronze, TABLES)))
TYPES = _target_types()
correct_after = _sql(f"SELECT unix_micros(TIMESTAMP'{CORRECT_AFTER}') AS m").first()["m"]
bronze_updates = _updates(BRONZE_EVENT_LOG)
states = {row["update_id"]: row["final"] for row in bronze_updates}
completions = changes_sql.table_completions(_flows(BRONZE_EVENT_LOG), states)
corrected = _corrected_tags() if OWN_EVENT_LOG else {}
PLANS = {
    changes: changes_sql.plan_epoch(
        BRONZES[changes].refreshes,
        states,
        completions.get(changes_sql.normalized_name(BRONZES[changes].table), {}),
        corrected.get(changes, set()),
        correct_after,
    )
    for changes in TABLES
}
waiting = sorted(
    f"{changes}: {plan.note}" for changes, plan in PLANS.items() if plan.action == "wait"
)
if waiting:
    raise RuntimeError("a bronze full refresh hasn't finished: " + "; ".join(waiting))
if any(plan.action == "correct" for plan in PLANS.values()):
    if not OWN_EVENT_LOG:
        raise RuntimeError("changes.event_log is not set: bronze refreshes can't be checked")
    own_updates = _updates(OWN_EVENT_LOG)
    for changes, plan in sorted(PLANS.items()):
        if plan.action == "correct":
            _check_caught_up(changes, BRONZES[changes], plan, own_updates)
for changes, keys in TABLES.items():
    _define(changes, keys, BRONZES[changes], PLANS[changes], TYPES.get(changes, {}))
