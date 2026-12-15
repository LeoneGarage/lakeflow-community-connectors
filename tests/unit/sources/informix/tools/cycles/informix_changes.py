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

The refreshes a plan comes from: each update records its plan on every flow of a table
(append_flow's spark_conf, changes_sql.plan_conf), and the next plans from those flows'
latest definitions in this pipeline's event log (changes_sql.recorded_plans), not from
bronze's whole history. Delta keeps a table's history for delta.logRetentionDuration (30
days by default): a refresh that had aged out of it read as none, which renamed the flow
from bronze and appended bronze's whole snapshot again; and listing and reading every
table's history was most of the time an update spent building its graph. Bronze's history
is read only for a table whose flows a bronze full refresh reset since the record (their
definitions in the bronze event log say isResetting, however the refresh was started), from
its newest commits back to that refresh. It is read whole for a table with no record yet
(a new changes table), or one its record can't stand in for: flows from before plans were
recorded that hold or correct a refresh (a flow from bronze alone is planned from its name
and the epoch its definition shows), or a changes.correct_refreshes_after earlier than the
one the record was made with. The update fails, before any flow runs, when a changes table
exists without flow definitions in this pipeline's event log, or when a plan would rename a
table's flow with no bronze refresh since the record.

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
# How many of a bronze table's newest commits a read of its recent history takes, widening
# until it finds what it needs (None: the whole history).
HISTORY_LIMITS = (64, 1024, None)
# How long before a recorded plan's definition a refresh's flows may have been defined and
# its truncate still be one the plan didn't see.
RESET_MARGIN_MICROS = 3600 * 1_000_000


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


def _history(table: str, limit: int | None = None) -> list:
    # Bronze's history, newest first: all of it, or its last ``limit`` commits.
    clause = f" LIMIT {int(limit)}" if limit else ""
    return _sql(
        "SELECT version, timestamp, unix_micros(timestamp) AS micros, operation, "
        f"operationParameters FROM (DESCRIBE HISTORY {table}{clause})"
    ).collect()


def _refreshes_in(rows, updates=None) -> list:
    # The DLT REFRESH commits among history rows, those of ``updates`` when given.
    return [
        changes_sql.Refresh(row["version"], row["operationParameters"]["updateId"], row["micros"])
        for row in rows
        if row["operation"] == "DLT REFRESH"
        and (updates is None or row["operationParameters"]["updateId"] in updates)
    ]


def _bronze(changes: str) -> Bronze:
    # The table's whole history: for a table with no recorded plan to start from, or one
    # its record can't stand in for (changes_sql.planned_refreshes).
    table = f"{BRONZE}.{changes_sql.bronze_name(changes, SUFFIX)}"
    history = _history(table)
    commit_times = {row["version"]: row["timestamp"] for row in history}
    return Bronze(table, _refreshes_in(history), commit_times)


def _recent_history(table: str, enough) -> list:
    # Bronze's newest commits, more of them until ``enough`` says they reach back far enough
    # or there are no more. Listing and reading a table's whole history took up to a minute
    # and a half each, for tables of a thousand versions.
    for limit in HISTORY_LIMITS:
        rows = _history(table, limit)
        if limit is None or len(rows) < limit or enough(rows):
            return rows
    return rows


def _columns() -> tuple[dict[str, dict[str, str]], dict[str, list[str]]]:
    # The changes tables' column types, and each bronze table's columns in order (for the
    # flows' casts, which then need no round trip to read a frame's columns).
    bronze_of = {changes_sql.bronze_name(name, SUFFIX): name for name in TABLES}
    names = ", ".join(f"'{name}'" for name in [*TABLES, *bronze_of])
    rows = _sql(
        "SELECT table_name, column_name, full_data_type, ordinal_position FROM "
        f"{CATALOG}.information_schema.columns "
        f"WHERE table_schema = '{SCHEMA}' AND table_name IN ({names})"
    ).collect()
    types: dict[str, dict[str, str]] = collections.defaultdict(dict)
    bronze: dict[str, list[str]] = collections.defaultdict(list)
    for row in sorted(rows, key=lambda r: (r["table_name"], r["ordinal_position"])):
        if row["table_name"] in TABLES:
            types[row["table_name"]][row["column_name"]] = row["full_data_type"]
        if row["table_name"] in bronze_of:
            bronze[bronze_of[row["table_name"]]].append(row["column_name"])
    return types, bronze


def _cast(frame, types: dict[str, str], columns=None):
    # ``columns``: the frame's, when known; reading them from the frame is a round trip.
    return frame.select(
        [
            frame[c].cast(types[c]).alias(c) if c in types else frame[c]
            for c in (columns or frame.columns)
        ]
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


def _recorded_flows() -> list:
    # Each changes table's flows as this pipeline's last update that defined them recorded
    # them, with the plan on their spark_conf (changes_sql.recorded_plans).
    return _rows_or_none(
        "WITH defs AS (SELECT origin.update_id AS update_id, timestamp, "
        "origin.flow_name AS flow, "
        "CAST(details:flow_definition.output_dataset AS STRING) AS target, "
        "CAST(details:flow_definition.spark_conf AS STRING) AS spark_conf, "
        "CAST(details:flow_definition.explain_text AS STRING) AS explain_text "
        f"FROM {OWN_EVENT_LOG} WHERE event_type = 'flow_definition'), "
        "latest AS (SELECT target, max_by(update_id, timestamp) AS update_id, "
        "unix_micros(max(timestamp)) AS defined_micros FROM defs GROUP BY target) "
        "SELECT defs.target, defs.flow, defs.update_id, latest.defined_micros, "
        "defs.spark_conf, defs.explain_text FROM defs JOIN latest USING (target, update_id)"
    )


def _resets(since_micros: int) -> list:
    # The bronze flows a full refresh reset since then, however the refresh was started (all
    # tables, selected ones, from a job or by hand): their definitions say so.
    return _sql(
        "SELECT DISTINCT origin.update_id AS update_id, "
        "CAST(details:flow_definition.output_dataset AS STRING) AS target "
        f"FROM {BRONZE_EVENT_LOG} WHERE event_type = 'flow_definition' "
        f"AND timestamp >= timestamp_micros({int(since_micros)}) AND exists("
        "from_json(CAST(details:flow_definition.spark_conf AS STRING), "
        "'array<struct<key:string,value:string>>'), "
        "c -> c.key = 'spark.pipelines.flow.isResetting' AND c.value = 'true')"
    ).collect()


def _planned(changes: str):
    # The table's bronze as the plan sees it, the corrected tags its record carries, and the
    # refreshes found since the record (None: read from the whole history).
    table = f"{BRONZE}.{changes_sql.bronze_name(changes, SUFFIX)}"
    recorded = RECORDED.get(changes)
    if recorded is None:
        if OWN_EVENT_LOG and changes in TYPES:
            # The table exists, but nothing says which refresh its flow reads from. Planned
            # from bronze's history, a refresh that aged out of it would read as none: the
            # flow renamed, bronze's whole snapshot appended again.
            raise RuntimeError(
                f"{changes} exists, but {OWN_EVENT_LOG} has no definition of its flows: "
                "the pipeline can't tell which bronze refresh it reads from. Check that "
                "changes.event_log names this pipeline's event log."
            )
        return _bronze(changes), set(), None
    updates = changes_sql.reset_updates(RESETS, table, recorded)
    rows, found = [], []
    if updates:
        top = max((refresh.version for refresh in recorded.refreshes), default=-1)

        def enough(history):
            seen = {r.update_id for r in _refreshes_in(history, updates)}
            return updates <= seen or (top >= 0 and min(r["version"] for r in history) <= top)

        rows = _recent_history(table, enough)
        found = _refreshes_in(rows, updates)
    planned = changes_sql.planned_refreshes(recorded, found, correct_after)
    if planned is None:
        return _bronze(changes), set(), None
    refreshes, corrected = planned
    commit_times = {row["version"]: row["timestamp"] for row in rows}
    return Bronze(table, refreshes, commit_times), corrected, found


def _commit_time_of(bronze: Bronze, version: int) -> None:
    # Bronze's commit time of ``version`` (for _check_caught_up), read back as far as needed.
    if version >= 0 and version not in bronze.commit_times:
        rows = _recent_history(bronze.table, lambda h: min(r["version"] for r in h) <= version)
        bronze.commit_times.update({row["version"]: row["timestamp"] for row in rows})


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


def _define(
    changes: str,
    keys,
    bronze: Bronze,
    plan,
    types: dict[str, str],
    conf: dict[str, str],
    corrections=None,
) -> None:
    # ``conf``: the plan every flow records (changes_sql.plan_conf), for the next update to
    # plan from. ``corrections``: the bronze columns before the refresh and now, for a plan
    # that corrects.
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

        @dp.append_flow(
            target=target, name=f"{changes}_hold_{plan.tag}", once=True, spark_conf=conf
        )
        def _hold():
            return _nothing(types, bronze.table)

        return

    @dp.append_flow(target=target, name=f"{changes}_from_{plan.tag}", spark_conf=conf)
    def _from_bronze():
        # No startingVersion: a new flow starts from bronze's current snapshot, which holds
        # exactly the rows since the latest refresh (or all rows before any). Replaying the
        # log from plan.start_version re-reads files that OPTIMIZE compacted and VACUUM
        # deleted, and fails with DELTA_FILE_NOT_FOUND.
        stream = spark.readStream.option("skipChangeCommits", "true").table(bronze.table)  # noqa: F821
        return _cast(stream, types, BRONZE_COLUMNS.get(changes)).withColumn(
            changes_sql.EPOCH_COLUMN, functions.lit(plan.epoch).cast("bigint")
        )

    if plan.action != "correct":
        return
    old_source = f"{bronze.table} VERSION AS OF {plan.old_version}"
    old_columns, new_columns = corrections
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

    output = changes_sql.corrections_columns(old_columns, new_columns, types)

    @dp.append_flow(
        target=target, name=f"{changes}_corrections_{plan.tag}", once=True, spark_conf=conf
    )
    def _corrections():
        return _cast(_sql(query), types, output)


def _correction_columns(changes: str):
    # A correcting table's bronze columns before its first uncorrected refresh and now.
    bronze, plan = BRONZES[changes], PLANS[changes]
    old = _sql(f"SELECT * FROM {bronze.table} VERSION AS OF {plan.old_version}").schema
    new = spark.table(bronze.table).schema  # noqa: F821
    return (
        [(f.name, f.dataType.simpleString()) for f in old.fields],
        [(f.name, f.dataType.simpleString()) for f in new.fields],
    )


# One silver SQL file, or several of one pipeline, comma-separated (newhealth's).
_silver_sqls = []
for _path in (path.strip() for path in SILVER_SQL.split(",") if path.strip()):
    with open(_path, encoding="utf-8") as handle:
        _silver_sqls.append(handle.read())
TABLES = changes_sql.silver_tables_of(_silver_sqls)
TYPES, BRONZE_COLUMNS = _columns()
correct_after = _sql(f"SELECT unix_micros(TIMESTAMP'{CORRECT_AFTER}') AS m").first()["m"]
# Each table's plan as the last update recorded it on its flows, and the refreshes bronze's
# event log shows since: only a table a refresh reset reads its recent history.
RECORDED = changes_sql.recorded_plans(_recorded_flows()) if OWN_EVENT_LOG else {}
_since = min((plan.defined_micros for plan in RECORDED.values()), default=None)
RESETS = _resets(_since - RESET_MARGIN_MICROS) if _since is not None else []
with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
    PLANNED = dict(zip(TABLES, pool.map(_planned, TABLES)))
BRONZES = {changes: planned[0] for changes, planned in PLANNED.items()}
bronze_updates = _updates(BRONZE_EVENT_LOG)
states = {row["update_id"]: row["final"] for row in bronze_updates}
completions = changes_sql.table_completions(_flows(BRONZE_EVENT_LOG), states)
corrected = _corrected_tags() if OWN_EVENT_LOG else {}
CORRECTED = {changes: corrected.get(changes, set()) | PLANNED[changes][1] for changes in TABLES}
PLANS = {
    changes: changes_sql.plan_epoch(
        BRONZES[changes].refreshes,
        states,
        completions.get(changes_sql.normalized_name(BRONZES[changes].table), {}),
        CORRECTED[changes],
        correct_after,
    )
    for changes in TABLES
}
for changes, plan in sorted(PLANS.items()):
    # No refresh since the record, yet another plan; or one from the whole history that
    # starts a table whose flows read from a refresh: the refresh aged out of the history.
    recorded, found = RECORDED.get(changes), PLANNED[changes][2]
    if recorded is not None and plan.tag != recorded.tag and (plan.tag == "start" or found == []):
        raise RuntimeError(
            f"{changes}: planned from refresh {plan.tag}, but its flows read from refresh "
            f"{recorded.tag} (update {recorded.update_id}) and bronze shows no refresh since. "
            "A changes update doesn't rename a table's flow without a new bronze refresh."
        )
waiting = sorted(
    f"{changes}: {plan.note}" for changes, plan in PLANS.items() if plan.action == "wait"
)
if waiting:
    raise RuntimeError("a bronze full refresh hasn't finished: " + "; ".join(waiting))
if any(plan.action == "correct" for plan in PLANS.values()):
    if not OWN_EVENT_LOG:
        raise RuntimeError("changes.event_log is not set: bronze refreshes can't be checked")
    own_updates = _updates(OWN_EVENT_LOG)
    correcting = sorted(changes for changes, plan in PLANS.items() if plan.action == "correct")
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        list(
            pool.map(
                lambda c: _commit_time_of(BRONZES[c], PLANS[c].first_uncorrected.version - 1),
                correcting,
            )
        )
        CORRECTIONS = dict(zip(correcting, pool.map(_correction_columns, correcting)))
    for changes in correcting:
        _check_caught_up(changes, BRONZES[changes], PLANS[changes], own_updates)
else:
    CORRECTIONS = {}
for changes, keys in TABLES.items():
    _define(
        changes,
        keys,
        BRONZES[changes],
        PLANS[changes],
        TYPES.get(changes, {}),
        changes_sql.plan_conf(
            PLANS[changes], BRONZES[changes].refreshes, CORRECTED[changes], correct_after
        ),
        CORRECTIONS.get(changes),
    )
