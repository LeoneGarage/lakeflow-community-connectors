"""The bronze job's full refresh: of every bronze table, or of selected ones only.

    bronze_refresh_test_tool.py --pipeline-id <bronze pipeline id> --tables <value>
                                [--suffix _log] [--catch-up] [--dry-run]

``--tables`` is the job's full_refresh parameter: ``true`` (or ``all``) fully refreshes the
whole bronze pipeline; otherwise it names the tables to fully refresh, separated by commas
or spaces, each as the Informix table (tw318) or as its bronze table (tw318_log), in any
case. Every name must be a table of the bronze pipeline, or nothing is started. The other
tables are left alone: the update runs only the selected tables' flows (a pipeline update's
full_refresh_selection).

Starts one bronze update and waits for it; the task fails unless it completes. A job
pipeline task can take only a fixed table list, so the selection is made here. Stopping the
job run stops the update as well, when the run lets this task finish (best effort: the
update otherwise runs on; stop it in the pipeline).

The changes pipeline then corrects each refreshed table on its own (its DLT REFRESH commit)
and leaves the others reading on, so a selected-table refresh needs nothing else of it.

With ``--catch-up`` it runs the job's bronze catch-up before the refresh instead: one
triggered update of every bronze table but those of ``--tables`` whose latest full refresh
ended FAILED or CANCELED with no update completed since that read them. Such a refresh left
a partial snapshot, which the next update of the table would resume and finish: the job's
refresh would then snapshot the table again, and the changes pipeline correct it twice. Left
out, the partial snapshot is never read, and the refresh snapshots the table once, from the
start. Every other table catches up as before, an interrupted one this refresh leaves alone
too (its catch-up is what finishes it). With every table left out, nothing starts. The
updates' own records tell which tables a refresh covered: a refresh that ended FAILED or
CANCELED counts for all of them, a table whose snapshot it finished included.

Run by the bronze job (informix_bronze_job.json, and newhealth's bundle) as a serverless
spark_python_task, under an identity that can run the bronze pipeline and read its tables'
metadata. Exits non-zero only on a failure: a serverless task fails on any SystemExit.
"""

import argparse
import re
import signal
import sys
import time

WHOLE = ("true", "all")
FINAL_STATES = ("COMPLETED", "FAILED", "CANCELED")
ENDED_SHORT = ("FAILED", "CANCELED")
POLL_SECONDS = 30
POLL_ERRORS = 10
# How far back the catch-up looks for a table's latest full refresh: pages of 100 updates.
UPDATE_PAGES = 20


def selection(value: str, suffix: str) -> list[str] | None:
    """The bronze tables to fully refresh, or None for the whole pipeline."""
    names = [name for name in re.split(r"[\s,]+", value.strip().lower()) if name]
    if not names:
        raise ValueError("no tables to fully refresh: give true for every table, or table names")
    if names == ["false"]:
        raise ValueError("full_refresh is false: there is nothing to fully refresh")
    if len(names) == 1 and names[0] in WHOLE:
        return None
    if any(name in WHOLE or name == "false" for name in names):
        raise ValueError(f"{value!r}: give false, true, or table names alone")
    tables = []
    for name in names:
        name = name.replace("`", "").split(".")[-1]
        table = name if name.endswith(suffix) else f"{name}{suffix}"
        if table not in tables:
            tables.append(table)
    return tables


def check_tables(client, pipeline_id: str, catalog: str, schema: str, tables: list[str]):
    """Refuse any name that isn't a table of the bronze pipeline."""
    unknown = []
    for table in tables:
        name = f"{catalog}.{schema}.{table}"
        try:
            info = client.do("GET", f"/api/2.1/unity-catalog/tables/{name}")
        except Exception as error:  # noqa: BLE001 - reported with the others
            unknown.append(f"{name} ({str(error).splitlines()[0][:120]})")
            continue
        if info.get("pipeline_id") != pipeline_id:
            unknown.append(f"{name} (not a table of pipeline {pipeline_id})")
    if unknown:
        raise ValueError("not fully refreshing anything: " + "; ".join(unknown))


def bronze_tables(client, pipeline_id: str, catalog: str, schema: str) -> list[str]:
    """The bronze pipeline's tables: its schema's tables that Unity Catalog gives it."""
    names, token = [], None
    while True:
        query = {"catalog_name": catalog, "schema_name": schema, "max_results": 1000}
        query.update({"omit_columns": "true", "omit_properties": "true"})
        if token:
            query["page_token"] = token
        page = client.do("GET", "/api/2.1/unity-catalog/tables", query=query)
        names += [
            t["name"] for t in page.get("tables") or () if t.get("pipeline_id") == pipeline_id
        ]
        # A page can come back empty with more to follow.
        token = page.get("next_page_token")
        if not token:
            return sorted(names)


def interrupted(client, pipeline_id: str, tables: list[str]) -> list[str]:
    """Of ``tables``, those whose latest full refresh ended FAILED or CANCELED with no
    update completed since that read them: a partial snapshot, which the next update of the
    table would resume."""
    pending, read, found, token = set(tables), set(), set(), None
    for _ in range(UPDATE_PAGES):
        query = {"max_results": 100, **({"page_token": token} if token else {})}
        page = client.do("GET", f"/api/2.0/pipelines/{pipeline_id}/updates", query=query)
        for update in page.get("updates") or ():  # newest first
            if update.get("validate_only") or update.get("state") not in FINAL_STATES:
                continue
            refreshed = set(update.get("full_refresh_selection") or ())
            if update.get("full_refresh"):
                refreshed = set(pending)
            # Its latest full refresh, for each table it refreshed that a newer one didn't.
            for table in refreshed & pending:
                if update["state"] in ENDED_SHORT and table not in read:
                    found.add(table)
            pending -= refreshed
            if update["state"] == "COMPLETED":
                # A completed triggered update read each table it ran to the end: every
                # table, unless it selected some.
                ran = refreshed | set(update.get("refresh_selection") or ())
                read |= ran or set(pending)
            if pending <= read:
                return sorted(found)
        token = page.get("next_page_token")
        if not token:
            break
    return sorted(found)


def wait(client, pipeline_id: str, update_id: str) -> str:
    state, errors = None, 0
    while True:
        try:
            update = client.do("GET", f"/api/2.0/pipelines/{pipeline_id}/updates/{update_id}")
            errors = 0
        except Exception as error:  # noqa: BLE001 - a lookup that failed is asked again
            errors += 1
            if errors >= POLL_ERRORS:
                raise
            print(f"lookup failed ({errors}/{POLL_ERRORS}): {str(error).splitlines()[0][:200]}")
            time.sleep(POLL_SECONDS)
            continue
        now = update["update"]["state"]
        if now != state:
            print(f"{time.strftime('%H:%M:%S', time.gmtime())} UTC update {update_id}: {now}")
            state = now
        if state in FINAL_STATES:
            return state
        time.sleep(POLL_SECONDS)


def _stop_on_term(signum, frame):  # pylint: disable=unused-argument
    raise SystemExit(f"stopped by signal {signum}")


def main(argv=None, client=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--pipeline-id", required=True)
    parser.add_argument("--tables", required=True)
    parser.add_argument("--suffix", default="_log")
    parser.add_argument("--catch-up", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if client is None:
        from databricks.sdk import WorkspaceClient  # pylint: disable=import-outside-toplevel

        client = WorkspaceClient().api_client
    try:
        tables = selection(args.tables, args.suffix)
        spec = client.do("GET", f"/api/2.0/pipelines/{args.pipeline_id}")["spec"]
        if tables is not None:
            check_tables(client, args.pipeline_id, spec["catalog"], spec["schema"], tables)
    except ValueError as error:
        print(f"refused: {error}")
        return 1
    name = f"bronze pipeline {args.pipeline_id} ({spec.get('name')})"
    if args.catch_up:
        every = bronze_tables(client, args.pipeline_id, spec["catalog"], spec["schema"])
        left = interrupted(client, args.pipeline_id, every if tables is None else tables)
        rest = [table for table in every if table not in left]
        if left:
            print(
                f"{name}: left out of the catch-up, their last full refresh interrupted "
                f"and refreshed from the start next: {', '.join(left)}"
            )
        if not rest:
            print("nothing to catch up")
            return 0
        body = {} if len(rest) == len(every) else {"refresh_selection": rest}
        what = "every table" if not body else ", ".join(rest)
        print(f"{name}: catch-up of {what}")
        done = "catch-up"
    else:
        body = {"full_refresh": True} if tables is None else {"full_refresh_selection": tables}
        what = "every table" if tables is None else ", ".join(tables)
        print(f"{name}: full refresh of {what}")
        done = "full refresh"
    if args.dry_run:
        print("dry run: nothing started")
        return 0
    return _run(client, args.pipeline_id, body, done)


def _run(client, pipeline_id: str, body: dict, done: str) -> int:
    update_id = client.do("POST", f"/api/2.0/pipelines/{pipeline_id}/updates", body=body)[
        "update_id"
    ]
    print(f"started update {update_id}")
    try:
        previous = signal.signal(signal.SIGTERM, _stop_on_term)
    except ValueError:  # not the main thread: a cancelled run interrupts it instead
        previous = None
    try:
        state = wait(client, pipeline_id, update_id)
    except (KeyboardInterrupt, SystemExit):
        # The run was cancelled: stop the update, as a pipeline task would, rather than
        # leave a refresh running that nothing waits for. (An update this can no longer
        # look up is left running: the next job run's changes update corrects it.)
        print(f"stopping the bronze pipeline (update {update_id})")
        try:
            client.do("POST", f"/api/2.0/pipelines/{pipeline_id}/stop")
        except Exception as error:  # noqa: BLE001 - the cancellation is what's raised
            print(f"stop failed: {error}")
        raise
    finally:
        if previous is not None:
            signal.signal(signal.SIGTERM, previous)
    if state != "COMPLETED":
        print(f"the {done} {update_id} is {state}")
        return 1
    print(f"{done} completed")
    return 0


if __name__ == "__main__":
    # Exits only on a failure: a serverless spark_python_task fails on any SystemExit.
    if main():
        sys.exit(1)
