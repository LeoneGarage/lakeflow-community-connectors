"""The bronze job's mode: every run stops streaming first, a streaming run starts it again.

    pipeline_mode_test_tool.py --mode <triggered|streaming|stopped> --phase <stop|start>
                               --bronze-pipeline-id <id> --changes-pipeline-id <id>
                               --silver-pipeline-id <id> [--full-refresh <value>] [--dry-run]

``--mode`` is the bronze job's mode parameter. With ``triggered`` (the default) the job runs
as it always has: its updates run to their end and the run is over. With ``streaming`` it
leaves its pipelines streaming: each runs a continuous update after the job run has ended,
retrying failures as a production pipeline does, until the next job run. With ``stopped``
it only stops streaming: the stop below is the whole run, and the pipelines are left
triggered and idle. A full refresh with it (``--full-refresh``, the job's full_refresh
parameter: anything but ``false``, as the job's condition reads it) is refused before
anything changes.

Every run first stops streaming (``--phase stop``, before anything else): each pipeline is
set to triggered (its continuous setting false), a continuous update still running is
stopped, and a triggered one is waited for, until each pipeline is idle. A full refresh,
in triggered or streaming mode, then runs its triggered steps: it needs streaming stopped,
since the changes pipeline's running flow would read bronze's refreshed snapshot as more of
the old epoch, instead of the next update starting the new epoch's flow and its
corrections.

The stop also tells the job whether its triggered updates run (task value
``run_triggered``, ``true`` or ``false``, which the job's is_triggered condition reads):
always in triggered mode, never in stopped mode; in streaming mode only when a table the
pipelines read is missing. The changes pipeline reads, for each table silver's SQL names
(``changes.silver_sql``, parsed as changes_sql does), bronze's ``<table><suffix>``, and keeps
``<table>_changes``, which silver reads; all in ``bronze_schema``. Started together, a
pipeline would start before the one it reads had made its tables, as on a first run or for
a table added to silver: its updates then run once in order, bronze, changes and silver,
before streaming starts. Otherwise streaming starts straight after the stop.

With mode=streaming the run ends by starting streaming (``--phase start``): after the stop,
the triggered updates, or the full refresh's silver update. Each pipeline is set to
continuous and starts an update where none runs, bronze first, and the task waits until
each update is RUNNING. It fails if one ends first, or is not RUNNING within the wait.
Setting a pipeline continuous starts its update, and setting it back to triggered cancels
it (seen on demo1, 2026-12-12); the start and stop here do it either way.

Run by the bronze job (informix_bronze_job.json) as a serverless spark_python_task from the
folder that holds changes_sql.py, under an identity that can manage the three pipelines (it
edits their settings) and read the bronze schema's tables and silver's SQL file.
``--dry-run`` prints what would change and changes nothing. Exits non-zero only on a
failure: a serverless task fails on any SystemExit.
"""

import argparse
import base64
import sys
import time

try:
    import changes_sql  # run as the job's script: its folder is on the path
except ImportError:  # imported as cycles.pipeline_mode_test_tool, by the tests
    from cycles import changes_sql

MODES = ("triggered", "streaming", "stopped")
FINAL_STATES = ("COMPLETED", "FAILED", "CANCELED")
POLL_SECONDS = 15
POLL_ERRORS = 10
# A triggered update a run waits for ends by itself; a continuous one stopped ends in
# minutes; a continuous update reaches RUNNING after its environment and setup.
IDLE_WAIT_SECONDS = 3600
RUNNING_WAIT_SECONDS = 1800
TASK_VALUE = "run_triggered"


def _now() -> str:
    return time.strftime("%H:%M:%S", time.gmtime())


def _get(client, path: str, query=None):
    # A lookup that failed is asked again, a few times, before the task fails.
    errors = 0
    while True:
        try:
            if query is None:
                return client.do("GET", path)
            return client.do("GET", path, query=query)
        except Exception as error:  # noqa: BLE001 - retried, then raised
            errors += 1
            if errors >= POLL_ERRORS:
                raise
            print(f"lookup failed ({errors}/{POLL_ERRORS}): {str(error).splitlines()[0][:200]}")
            time.sleep(POLL_SECONDS)


def active_update(client, pipeline_id: str):
    """The pipeline's update still running, as its update record, or None."""
    latest = _get(client, f"/api/2.0/pipelines/{pipeline_id}").get("latest_updates") or []
    if not latest or latest[0].get("state") in FINAL_STATES:
        return None
    update_id = latest[0]["update_id"]
    return _get(client, f"/api/2.0/pipelines/{pipeline_id}/updates/{update_id}")["update"]


def is_continuous(update) -> bool:
    # An update's own mode field reads DEFAULT either way: its settings say which it is.
    return bool((update.get("config") or {}).get("continuous"))


def set_continuous(client, pipeline_id: str, continuous: bool, dry_run: bool) -> str:
    """Sets the pipeline's continuous setting; its name, for the log."""
    spec = _get(client, f"/api/2.0/pipelines/{pipeline_id}")["spec"]
    name = spec.get("name", pipeline_id)
    if bool(spec.get("continuous")) == continuous:
        print(f"{_now()} {name}: already {'continuous' if continuous else 'triggered'}")
        return name
    print(f"{_now()} {name}: set to {'continuous' if continuous else 'triggered'}")
    if not dry_run:
        # A pipeline's settings are replaced whole: everything else goes back as it was.
        client.do(
            "PUT", f"/api/2.0/pipelines/{pipeline_id}", body={**spec, "continuous": continuous}
        )
    return name


def wait_idle(client, pipeline_id: str, name: str):
    deadline = time.time() + IDLE_WAIT_SECONDS
    while active_update(client, pipeline_id) is not None:
        if time.time() > deadline:
            raise RuntimeError(f"{name} still runs an update after {IDLE_WAIT_SECONDS // 60} min")
        time.sleep(POLL_SECONDS)
    print(f"{_now()} {name}: idle")


def stop(client, pipeline_ids, dry_run: bool):
    # Triggered first, so that nothing starts a continuous update again; then each pipeline
    # idle, its continuous update stopped and a triggered one run to its end.
    names = {pid: set_continuous(client, pid, False, dry_run) for pid in pipeline_ids}
    for pid in pipeline_ids:
        update = active_update(client, pid)
        if update is None:
            print(f"{_now()} {names[pid]}: no update running")
            continue
        if is_continuous(update):
            print(f"{_now()} {names[pid]}: stopping continuous update {update['update_id']}")
            if dry_run:
                continue
            client.do("POST", f"/api/2.0/pipelines/{pid}/stop")
        else:
            print(
                f"{_now()} {names[pid]}: waiting for triggered update {update['update_id']} "
                f"({update.get('state')}) to end"
            )
            if dry_run:
                continue
        wait_idle(client, pid, names[pid])


def _workspace_file(client, path: str) -> str:
    exported = _get(
        client,
        "/api/2.0/workspace/export",
        query={"path": path.removeprefix("/Workspace"), "format": "AUTO"},
    )
    return base64.b64decode(exported["content"]).decode("utf-8")


def _schema_tables(client, catalog: str, schema: str) -> set[str]:
    names, token = set(), None
    while True:
        query = {"catalog_name": catalog, "schema_name": schema, "max_results": 1000}
        query.update({"omit_columns": "true", "omit_properties": "true"})
        if token:
            query["page_token"] = token
        page = _get(client, "/api/2.1/unity-catalog/tables", query=query)
        names.update(table["name"] for table in page.get("tables") or ())
        # A page can come back empty with more to follow.
        token = page.get("next_page_token")
        if not token:
            return names


def missing_tables(client, changes_pipeline_id: str) -> list[str]:
    """The tables the changes and silver pipelines read that don't exist yet."""
    configuration = _get(client, f"/api/2.0/pipelines/{changes_pipeline_id}")["spec"].get(
        "configuration", {}
    )
    paths = [p.strip() for p in configuration["changes.silver_sql"].split(",") if p.strip()]
    suffix = configuration.get("changes.bronze_suffix", "")
    catalog, schema = configuration["bronze_schema"].split(".")
    tables = changes_sql.silver_tables_of([_workspace_file(client, p) for p in paths])
    if not tables:
        raise RuntimeError(f"silver's SQL ({', '.join(paths)}) names no table")
    existing = _schema_tables(client, catalog, schema)
    needed = []
    for changes in tables:
        needed += [changes_sql.bronze_name(changes, suffix), changes]
    return [f"{catalog}.{schema}.{name}" for name in needed if name not in existing]


def run_triggered(client, mode: str, changes_pipeline_id: str) -> bool:
    """Whether the job's triggered updates run before anything streams."""
    if mode == "triggered":
        print(f"{_now()} triggered mode: the triggered updates run")
        return True
    if mode == "stopped":
        print(f"{_now()} stopped mode: nothing runs after the stop")
        return False
    missing = missing_tables(client, changes_pipeline_id)
    if missing:
        shown = ", ".join(missing[:10]) + (
            f" and {len(missing) - 10} more" if len(missing) > 10 else ""
        )
        print(
            f"{_now()} {len(missing)} table(s) the pipelines read don't exist yet ({shown}): "
            "the triggered updates run first, in order"
        )
        return True
    print(f"{_now()} every table the pipelines read exists: streaming starts straight away")
    return False


def start(client, pipeline_ids, dry_run: bool):
    names = {pid: set_continuous(client, pid, True, dry_run) for pid in pipeline_ids}
    updates = {}
    for pid in pipeline_ids:
        update = active_update(client, pid)
        if update is not None and is_continuous(update):
            print(f"{_now()} {names[pid]}: continuous update {update['update_id']} runs already")
            updates[pid] = update["update_id"]
            continue
        if update is not None:
            print(f"{_now()} {names[pid]}: waiting for triggered update {update['update_id']}")
            if not dry_run:
                wait_idle(client, pid, names[pid])
        print(f"{_now()} {names[pid]}: starting a continuous update")
        if dry_run:
            continue
        try:
            updates[pid] = client.do("POST", f"/api/2.0/pipelines/{pid}/updates", body={})[
                "update_id"
            ]
        except Exception:  # noqa: BLE001 - one already started is as good
            update = active_update(client, pid)
            if update is None or not is_continuous(update):
                raise
            updates[pid] = update["update_id"]
        print(f"{_now()} {names[pid]}: update {updates[pid]}")
    for pid, update_id in updates.items():
        wait_running(client, pid, update_id, names[pid])


def wait_running(client, pipeline_id: str, update_id: str, name: str):
    deadline, state = time.time() + RUNNING_WAIT_SECONDS, None
    while True:
        now = _get(client, f"/api/2.0/pipelines/{pipeline_id}/updates/{update_id}")["update"][
            "state"
        ]
        if now != state:
            print(f"{_now()} {name}: update {update_id} {now}")
            state = now
        if state == "RUNNING":
            return
        if state in FINAL_STATES:
            raise RuntimeError(f"{name}: continuous update {update_id} ended {state}")
        if time.time() > deadline:
            raise RuntimeError(
                f"{name}: continuous update {update_id} not RUNNING after "
                f"{RUNNING_WAIT_SECONDS // 60} min ({state})"
            )
        time.sleep(POLL_SECONDS)


def _set_task_value(key: str, value: str):
    # The job's condition reads it as {{tasks.stop_streaming.values.run_triggered}}.
    from databricks.sdk.runtime import dbutils  # pylint: disable=import-outside-toplevel

    dbutils.jobs.taskValues.set(key=key, value=value)


def main(argv=None, client=None, set_task_value=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--mode", required=True)
    parser.add_argument("--phase", required=True, choices=("stop", "start"))
    parser.add_argument("--bronze-pipeline-id", required=True)
    parser.add_argument("--changes-pipeline-id", required=True)
    parser.add_argument("--silver-pipeline-id", required=True)
    parser.add_argument("--full-refresh", default="false")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    # Exactly as the job's condition compares it: a value it would not match is refused.
    if args.mode not in MODES:
        print(f"refused: mode {args.mode!r}: give triggered, streaming or stopped")
        return 1
    # As the job's is_full_refresh condition reads it: anything but false is a full refresh.
    if args.mode == "stopped" and args.full_refresh != "false":
        print(
            f"refused: mode stopped runs nothing, but full_refresh is {args.full_refresh!r}: "
            "give full_refresh false, or mode triggered or streaming"
        )
        return 1
    if args.phase == "start" and args.mode != "streaming":
        print(f"refused: mode {args.mode}: nothing streams")
        return 1
    if client is None:
        from databricks.sdk import WorkspaceClient  # pylint: disable=import-outside-toplevel

        client = WorkspaceClient().api_client
    pipeline_ids = [args.bronze_pipeline_id, args.changes_pipeline_id, args.silver_pipeline_id]
    try:
        if args.phase == "stop":
            stop(client, pipeline_ids, args.dry_run)
            triggered = run_triggered(client, args.mode, args.changes_pipeline_id)
            if not args.dry_run:
                (set_task_value or _set_task_value)(TASK_VALUE, str(triggered).lower())
        else:
            start(client, pipeline_ids, args.dry_run)
    except RuntimeError as error:
        print(f"failed: {error}")
        return 1
    if args.dry_run:
        print("dry run: nothing changed")
    elif args.phase == "stop":
        print(
            "streaming stopped: every pipeline is triggered and idle; "
            f"{TASK_VALUE}={str(triggered).lower()}"
            + ("; nothing else runs" if args.mode == "stopped" else "")
        )
    else:
        print("streaming: every pipeline runs a continuous update")
    return 0


if __name__ == "__main__":
    # Exits only on a failure: a serverless spark_python_task fails on any SystemExit.
    if main():
        sys.exit(1)
