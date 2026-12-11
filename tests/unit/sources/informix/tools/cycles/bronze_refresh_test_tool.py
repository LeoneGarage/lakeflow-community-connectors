"""The bronze job's full refresh: of every bronze table, or of selected ones only.

    bronze_refresh_test_tool.py --pipeline-id <bronze pipeline id> --tables <value>
                                [--suffix _log] [--dry-run]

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
POLL_SECONDS = 30
POLL_ERRORS = 10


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
    body = {"full_refresh": True} if tables is None else {"full_refresh_selection": tables}
    what = "every table" if tables is None else ", ".join(tables)
    print(f"bronze pipeline {args.pipeline_id} ({spec.get('name')}): full refresh of {what}")
    if args.dry_run:
        print("dry run: nothing started")
        return 0
    update_id = client.do("POST", f"/api/2.0/pipelines/{args.pipeline_id}/updates", body=body)[
        "update_id"
    ]
    print(f"started update {update_id}")
    try:
        previous = signal.signal(signal.SIGTERM, _stop_on_term)
    except ValueError:  # not the main thread: a cancelled run interrupts it instead
        previous = None
    try:
        state = wait(client, args.pipeline_id, update_id)
    except (KeyboardInterrupt, SystemExit):
        # The run was cancelled: stop the update, as a pipeline task would, rather than
        # leave a refresh running that nothing waits for. (An update this can no longer
        # look up is left running: the next job run's changes update corrects it.)
        print(f"stopping the bronze pipeline (update {update_id})")
        try:
            client.do("POST", f"/api/2.0/pipelines/{args.pipeline_id}/stop")
        except Exception as error:  # noqa: BLE001 - the cancellation is what's raised
            print(f"stop failed: {error}")
        raise
    finally:
        if previous is not None:
            signal.signal(signal.SIGTERM, previous)
    if state != "COMPLETED":
        print(f"the full refresh {update_id} is {state}")
        return 1
    print("full refresh completed")
    return 0


if __name__ == "__main__":
    # Exits only on a failure: a serverless spark_python_task fails on any SystemExit.
    if main():
        sys.exit(1)
