"""SQL for the changes pipeline (informix_changes.py): a bronze full refresh's corrections.

Pure string builders, no Spark, shared by the pipeline, the dry run
(bronze_corrections_test_tool.py) and the tests. Named without _test so nothing marks it
as a test module; it lives under tests/, so the connector's merge and wheel leave it out.

Each bronze change log has a <table>_changes table in the bronze schema that keeps the
log across bronze full refreshes. A full refresh truncates the bronze table and lands a
new snapshot, so the changes table gets the new snapshot on top of the old log. The
corrections make that whole log fold, as silver folds it, to what the new snapshot holds:

- a keyed table (silver's AUTO CDC KEYS): a d row for each key still live at the end of
  the old log with no row in the new one, deleted while no change was read. It carries the
  key's last values, at the start of the refresh's epoch (both LSNs LSN_DIGITS zeros) and
  the refresh's commit time. A key with a new row needs none: that row supersedes the old
  one, being in a later epoch.
- a keyless table (silver's counts): the old copies of each distinct row, taken away as d
  rows at the row's first commit in the new log when it has one, so they net there against
  its snapshot rows, and at the epoch's start otherwise.

Epochs: every row the changes pipeline writes carries EPOCH_COLUMN, the bronze epoch it
came from (EpochPlan.epoch): 0 for the epoch a changes table starts in, before any full
refresh or from one before changes.correct_refreshes_after, so an epoch-0 snapshot row is
the initial snapshot's; then each later refresh's commit time in microseconds, which a
recreated bronze table can't take back the way its Delta versions start over. Silver
sequences by sequence_sql(): the epoch, then the LSN. A
refresh's rows then sort after every earlier epoch's even when Informix's LSNs went back,
after a point-in-time restore or on another instance, and a bronze full refresh is all
such a rewind needs. Within an epoch, LSNs still order the rows: a rewind bronze resumed
across, without a full refresh, isn't caught here. Rows written before the column existed
read NULL, taken as 0: until then each epoch sorted after the one before it by LSN alone,
as the corrections refused one that didn't.

corrections_sql builds one query for a table. It returns the correction rows, and fails
with raise_error when:
- an LSN is not LSN_DIGITS digits (they sort as numbers only then);
- the old log does not fold (an unknown operation, or more deletes than copies);
- the old log, the corrections and the new log together do not fold to the new log's
  state.
"""

import collections
import re
from dataclasses import dataclass

CONNECTOR_COLUMNS = (
    "_informix_op",
    "_informix_change_lsn",
    "_informix_commit_lsn",
    "_informix_tx_id",
    "_informix_commit_time",
)
CHANGES_SUFFIX = "_changes"
LSN_DIGITS = 20
EPOCH_COLUMN = "_changes_epoch"
EPOCH_DIGITS = 20
EPOCH_START = "0" * LSN_DIGITS

_DELTA = (
    "CASE WHEN _informix_op IN ('r', 'c', 'u') THEN 1 WHEN _informix_op = 'd' THEN -1 ELSE 0 END"
)
_OTHER = "CASE WHEN _informix_op IN ('r', 'c', 'u', 'd') THEN 0 ELSE 1 END"


def quote(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def sequence_sql(lsn_column: str = "_informix_change_lsn") -> str:
    """Silver's SEQUENCE BY over a <table>_changes: E, the epoch zero-padded, a dot, the LSN.

    A string, as the LSN alone was, so an AUTO CDC target sequenced by the LSN takes it
    without a full refresh, and the values it already holds (plain LSNs, all digits) sort
    below every one of these, which begin with a letter."""

    epoch = f"lpad(CAST(coalesce({EPOCH_COLUMN}, 0) AS STRING), {EPOCH_DIGITS}, '0')"
    return f"concat('E', {epoch}, '.', {lsn_column})"


def changes_name(bronze_table: str, bronze_suffix: str = "") -> str:
    """The changes table of a bronze table: <table>_changes, the table named without
    ``bronze_suffix`` (newhealth's bronze tables end in _log)."""

    if bronze_suffix and bronze_table.endswith(bronze_suffix):
        bronze_table = bronze_table[: -len(bronze_suffix)]
    return bronze_table + CHANGES_SUFFIX


def bronze_name(changes_table: str, bronze_suffix: str = "") -> str:
    if not changes_table.endswith(CHANGES_SUFFIX):
        raise ValueError(f"{changes_table} does not end in {CHANGES_SUFFIX}")
    return changes_table[: -len(CHANGES_SUFFIX)] + bronze_suffix


def silver_tables_of(sqls: list[str]) -> dict[str, tuple[str, ...] | None]:
    """silver_tables over several files of one silver pipeline (newhealth's keyed tables
    are in one file, its keyless count histories in another): a table keyed in any file is
    keyed, by the same keys wherever it is."""

    merged: dict[str, tuple[str, ...] | None] = {}
    for sql in sqls:
        for table, keys in silver_tables(sql).items():
            known = merged.get(table)
            if keys is not None and known is not None and known != keys:
                raise ValueError(f"{table} is read by two sets of keys: {known} and {keys}")
            merged[table] = known if keys is None else keys
    return dict(sorted(merged.items()))


def silver_tables(sql: str) -> dict[str, tuple[str, ...] | None]:
    """Each table the silver SQL reads from ${bronze_schema}, with the keys its AUTO CDC
    flows read it by, or None for a table silver folds without a key."""

    keyed: dict[str, tuple[str, ...]] = {}
    for table, keys in re.findall(
        r"FROM STREAM\(\$\{bronze_schema\}\.(\w+)\)\s*\n\s*KEYS \(([^)]*)\)", sql
    ):
        columns = tuple(column.strip().strip("`") for column in keys.split(","))
        if keyed.setdefault(table, columns) != columns:
            raise ValueError(f"{table} is read by two sets of keys: {keyed[table]} and {columns}")
    tables = set(re.findall(r"\$\{bronze_schema\}\.(\w+)", sql))
    return {table: keyed.get(table) for table in sorted(tables)}


@dataclass(frozen=True)
class Refresh:
    """A bronze table's full refresh: its DLT REFRESH commit and the update that made it."""

    version: int
    update_id: str
    micros: int

    @property
    def tag(self) -> str:
        return self.update_id.replace("-", "")[:8]


@dataclass(frozen=True)
class EpochPlan:
    """What the changes pipeline does with one table in an update.

    ``action`` is one of:
    - ``start``: never refreshed; the flow from bronze reads from version 0.
    - ``steady``: the latest refresh is corrected (or came before
      changes.correct_refreshes_after); its flow reads on.
    - ``correct``: the latest refresh completed and isn't corrected. A new flow reads from
      it, and a run-once flow adds the corrections, computed against ``old_version``: the
      bronze version before the first refresh not yet corrected, which a failed refresh
      before the latest leaves earlier than the latest's own predecessor.
    - ``hold``: the latest refresh failed or was cancelled and no bronze update has read
      the table to the end since, so bronze holds a partial snapshot. No flow reads it.
      Whatever completes it, a later triggered update that takes the stopped snapshot up
      (the connector resumes it) or another refresh, is corrected against the log before
      this refresh.
    - ``wait``: the latest refresh is still running, or its update is unknown: the update
      must not go on.

    ``epoch`` is what the flow from bronze and the corrections write in EPOCH_COLUMN: 0
    before any refresh, or when the latest came before changes.correct_refreshes_after (the
    epoch the changes table starts in); else the latest refresh's commit time in
    microseconds.
    """

    action: str
    start_version: int = 0
    tag: str = "start"
    old_version: int | None = None
    latest: Refresh | None = None
    first_uncorrected: Refresh | None = None
    note: str = ""
    epoch: int = 0


def normalized_name(name: str) -> str:
    """A table name as compared here: lower case, without backquotes."""
    return name.replace("`", "").lower()


# A flow's statuses that show it didn't run in an update: left out of a selected-table
# update, or not started before the update stopped.
NOT_RUN = frozenset({"QUEUED", "EXCLUDED", "SKIPPED"})


def table_completions(flows, update_states: dict[str, str]) -> dict[str, dict[str, int]]:
    """For each table, the bronze updates that read it to the end: {update ID: when the
    update began, in microseconds}.

    ``flows`` has one entry per flow and update (from the bronze event log), each with
    ``target`` (the flow's output table), ``update_id``, ``started_micros`` and
    ``statuses`` (every status the flow reported in the update); ``update_states`` is each
    update's final state. An update read a table to the end when every flow writing the
    table ran in it and the update completed (a triggered update completes only once each
    flow it ran has read everything; such a flow need not report COMPLETED itself), or when
    every such flow reported COMPLETED (an update that failed on another table). A flow
    that only reported QUEUED, EXCLUDED or SKIPPED didn't run: an update of other selected
    tables, or one stopped before it started, leaves this table as it was. The flows are
    what count: a retried update's event doesn't record the selection."""

    found: dict[tuple[str, str], list[set[str]]] = collections.defaultdict(list)
    starts: dict[str, int] = {}
    for flow in flows:
        if not flow["target"]:
            continue
        key = (normalized_name(flow["target"]), flow["update_id"])
        found[key].append(set(flow["statuses"] or ()))
        starts[flow["update_id"]] = flow["started_micros"]
    completions: dict[str, dict[str, int]] = collections.defaultdict(dict)
    for (target, update_id), statuses in found.items():
        ran = all(status - NOT_RUN for status in statuses)
        completed = all("COMPLETED" in status for status in statuses)
        if statuses and (completed or (ran and update_states.get(update_id) == "COMPLETED")):
            completions[target][update_id] = starts[update_id]
    return dict(completions)


def plan_epoch(
    refreshes: list[Refresh],
    update_states: dict[str, str],
    completions: dict[str, int],
    corrected_tags: set[str],
    correct_after_micros: int,
) -> EpochPlan:
    """The plan for a table from its refreshes, the final state of each bronze update
    (``update_states``, from the bronze event log), the bronze updates that read this table
    to the end and when each began (``completions``, from table_completions), the tags of
    the refreshes whose corrections flow completed (from the changes pipeline's event log),
    and the time before which a refresh needs none.

    The latest refresh's snapshot is whole when its update completed, or read this table to
    the end, or when a bronze update that began after it read this table to the end: a
    triggered update's flow ends only once it has read everything, a stopped snapshot
    included. Only an update that read this table counts: one that refreshed other tables
    only (a selected-table refresh) leaves a failed refresh's partial snapshot as it was.
    (A continuous bronze update never completes, so a failed refresh holds its table until
    the update stops.)"""

    if not refreshes:
        return EpochPlan("start")
    ordered = sorted(refreshes, key=lambda refresh: refresh.version)
    latest = ordered[-1]
    done = [
        r.version for r in ordered if r.micros <= correct_after_micros or r.tag in corrected_tags
    ]
    pending = [r for r in ordered if r.version > max(done, default=-1)]
    epoch = latest.micros if latest.micros > correct_after_micros else 0
    if not pending:
        return EpochPlan("steady", latest.version, latest.tag, latest=latest, epoch=epoch)
    state = update_states.get(latest.update_id)
    if (
        state == "COMPLETED"
        or latest.update_id in completions
        or any(start > latest.micros for start in completions.values())
    ):
        return EpochPlan(
            "correct",
            latest.version,
            latest.tag,
            old_version=pending[0].version - 1,
            latest=latest,
            first_uncorrected=pending[0],
            epoch=epoch,
        )
    if state in ("FAILED", "CANCELED"):
        return EpochPlan(
            "hold",
            latest.version,
            latest.tag,
            latest=latest,
            first_uncorrected=pending[0],
            note=f"the refresh {latest.update_id} is {state}: its partial snapshot is not read",
            epoch=epoch,
        )
    return EpochPlan(
        "wait",
        latest.version,
        latest.tag,
        latest=latest,
        first_uncorrected=pending[0],
        note=f"the refresh {latest.update_id} is {state or 'not in the bronze event log'}",
        epoch=epoch,
    )


def column_space(
    old_columns: list[tuple[str, str]],
    new_columns: list[tuple[str, str]],
    target_types: dict[str, str],
) -> list[tuple[str, str]]:
    """The columns the whole log has once the new rows land: the new log's, then those
    only the old log has (a column the refresh dropped, which the changes table keeps).
    Each takes the changes table's type when it has the column, else the log's."""

    new_types, old_types = dict(new_columns), dict(old_columns)
    names = [name for name, _ in new_columns] + [
        name for name, _ in old_columns if name not in new_types
    ]
    return [
        (name, target_types.get(name) or new_types.get(name) or old_types[name]) for name in names
    ]


def _aligned(source: str, source_columns: list[tuple[str, str]], space) -> str:
    present = {name for name, _ in source_columns}
    columns = ", ".join(
        f"CAST({quote(name) if name in present else 'NULL'} AS {kind}) AS {quote(name)}"
        for name, kind in space
    )
    return f"SELECT {columns} FROM {source}"


def _keyed_state(log: str, keys, data) -> str:
    # Silver's fold of a log with an __epoch column: each key's last row, by epoch, then LSN.
    row = ", ".join(quote(c) for c in [*data, "_informix_op"])
    group = ", ".join(quote(k) for k in keys)
    picked = ", ".join(f"__last.row.{quote(c)} AS {quote(c)}" for c in data)
    return (
        f"SELECT {picked} FROM (SELECT max(struct(__epoch AS epoch, _informix_change_lsn AS "
        f"sequence, struct({row}) AS row)) AS __last FROM {log} GROUP BY {group}) AS __s "
        "WHERE __last.row._informix_op <> 'd'"
    )


def _keyless_state(log: str, data) -> str:
    row = ", ".join(quote(c) for c in data)
    return (
        f"SELECT struct({row}) AS __row, sum({_DELTA}) AS __copies FROM {log} "
        "GROUP BY 1 HAVING __copies <> 0"
    )


def corrections_sql(
    old_source: str,
    new_source: str,
    old_columns: list[tuple[str, str]],
    new_columns: list[tuple[str, str]],
    target_types: dict[str, str],
    keys: tuple[str, ...] | None,
    refresh_time_sql: str,
    label: str,
    epoch: int,
) -> str:
    """One table's correction rows, in ``column_space``'s columns and EPOCH_COLUMN.

    ``old_source`` is the bronze table before the refresh (``t VERSION AS OF v``),
    ``new_source`` the table now; ``*_columns`` are their (name, SQL type) pairs and
    ``target_types`` the changes table's. ``keys`` is None for a keyless table.
    ``refresh_time_sql``, a SQL timestamp expression (the pipeline passes
    ``timestamp_micros(n)``, which no session time zone changes), stamps the corrections
    that have no commit of their own in the new log; ``label`` names the table in the
    errors. ``epoch`` is the refresh's (EpochPlan.epoch), the epoch of the new log: the
    corrections are its first rows, and the old log's epoch is an earlier one.
    """

    space = [
        (name, kind)
        for name, kind in column_space(old_columns, new_columns, target_types)
        if name != EPOCH_COLUMN
    ]
    names = [name for name, _ in space]
    missing = [c for c in CONNECTOR_COLUMNS if c not in names]
    if missing:
        raise ValueError(f"{label}: the log has no {missing}")
    data = [name for name in names if name not in CONNECTOR_COLUMNS]
    if keys is not None:
        absent = [k for k in keys if k not in data]
        if absent:
            raise ValueError(f"{label}: key columns {absent} are not in the log")
    types = dict(space)
    when = refresh_time_sql
    pattern = f"^[0-9]{{{LSN_DIGITS}}}$"
    start = f"'{EPOCH_START}'"

    def stamped(values: dict[str, str]) -> str:
        return ", ".join(
            [f"CAST({values[name]} AS {types[name]}) AS {quote(name)}" for name in names]
            + [f"CAST({int(epoch)} AS BIGINT) AS {quote(EPOCH_COLUMN)}"]
        )

    ctes = [
        f"__old AS ({_aligned(old_source, old_columns, space)})",
        f"__new AS ({_aligned(new_source, new_columns, space)})",
        "__bounds AS (SELECT "
        f"(SELECT count_if(NOT (_informix_commit_lsn RLIKE '{pattern}' AND "
        f"_informix_change_lsn RLIKE '{pattern}')) FROM (SELECT * FROM __old UNION ALL "
        "SELECT * FROM __new) AS __both) AS malformed)",
        "__tagged AS (SELECT *, 0 AS __src FROM __old UNION ALL SELECT *, 1 AS __src FROM __new)",
    ]
    if keys is None:
        row = ", ".join(quote(c) for c in data)
        ctes.append(
            f"__rows AS (SELECT struct({row}) AS __row, "
            f"sum(CASE WHEN __src = 0 THEN {_DELTA} END) AS __old_copies, "
            f"sum(CASE WHEN __src = 0 THEN {_OTHER} END) AS __old_other, "
            "min(CASE WHEN __src = 1 THEN struct(_informix_commit_lsn AS commit_lsn, "
            "_informix_commit_time AS commit_time, _informix_change_lsn AS change_lsn) END) "
            "AS __first FROM __tagged GROUP BY 1)"
        )
        values = {name: f"__row.{quote(name)}" for name in data}
        values.update(
            _informix_op="'d'",
            _informix_commit_lsn=f"coalesce(__first.commit_lsn, {start})",
            _informix_change_lsn=f"coalesce(__first.change_lsn, {start})",
            _informix_commit_time=f"coalesce(__first.commit_time, {when})",
            _informix_tx_id="NULL",
        )
        ctes.append(
            f"__corrections AS (SELECT {stamped(values)} FROM __rows "
            "LATERAL VIEW explode(sequence(CAST(1 AS BIGINT), __old_copies)) __exploded AS __copy "
            "WHERE __old_copies > 0)"
        )
        unfolded = "(SELECT count_if(__old_copies < 0 OR __old_other > 0) FROM __rows)"
        state = lambda log: _keyless_state(log, data)  # noqa: E731
    else:
        group = ", ".join(quote(k) for k in keys)
        row = ", ".join(quote(c) for c in names)
        ctes.append(
            f"__keys AS (SELECT max(CASE WHEN __src = 0 THEN struct(_informix_change_lsn AS "
            f"sequence, struct({row}) AS row) END) AS __last, max(__src) AS __has_new "
            f"FROM __tagged GROUP BY {group})"
        )
        values = {name: f"__last.row.{quote(name)}" for name in data}
        values.update(
            _informix_op="'d'",
            _informix_commit_lsn=start,
            _informix_change_lsn=start,
            _informix_commit_time=when,
            _informix_tx_id="NULL",
        )
        ctes.append(
            f"__corrections AS (SELECT {stamped(values)} FROM __keys "
            "WHERE __last IS NOT NULL AND __last.row._informix_op <> 'd' AND __has_new = 0)"
        )
        unfolded = "0"
        state = lambda log: _keyed_state(log, keys, data)  # noqa: E731
    # The whole log as silver sequences it: the old log's epoch before the new one's, whose
    # first rows are the corrections.
    listed = ", ".join(quote(name) for name in names)
    whole = (
        f"(SELECT {listed}, 0 AS __epoch FROM __old UNION ALL "
        f"SELECT {listed}, 1 AS __epoch FROM __corrections UNION ALL "
        f"SELECT {listed}, 1 AS __epoch FROM __new) AS __whole"
    )
    new = f"(SELECT {listed}, 1 AS __epoch FROM __new) AS __n"
    ctes.append(
        "__check AS (SELECT CASE "
        f"WHEN malformed > 0 THEN concat('{label}: ', malformed, "
        f"' LSNs are not {LSN_DIGITS} digits') "
        f"WHEN {unfolded} > 0 THEN concat('{label}: ', {unfolded}, ' rows of the old log do "
        "not fold') "
        f"WHEN (SELECT count(*) FROM ({state(whole)} EXCEPT ALL {state(new)}) AS __extra) + "
        f"(SELECT count(*) FROM ({state(new)} EXCEPT ALL {state(whole)}) AS __short) > 0 "
        f"THEN '{label}: the corrected log does not fold to the new state' END AS problem "
        "FROM __bounds)"
    )
    nothing = ", ".join(
        [f"CAST(NULL AS {types[name]}) AS {quote(name)}" for name in names]
        + [f"CAST(NULL AS BIGINT) AS {quote(EPOCH_COLUMN)}"]
    )
    return (
        "WITH "
        + ",\n".join(ctes)
        + "\nSELECT * FROM __corrections\nUNION ALL\n"
        + f"SELECT {nothing} FROM __check "
        + "WHERE CASE WHEN problem IS NOT NULL THEN raise_error(problem) IS NULL ELSE false END"
    )
