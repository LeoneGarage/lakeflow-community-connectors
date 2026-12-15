# Databricks notebook source
# Informix restart/run/compare cycles as a Databricks Job (serverless), so they run with no
# laptop attached. Each cycle: restart the demo Informix container and wait for its CDC
# workload; run informix-pipeline in triggered updates only, a full refresh and then one
# update after another, each to its end, until TRIGGERED_MINUTES have passed since the
# workload started and one of them started after the workload had ended, at least 33
# minutes after it started (the workload runs 30); compare counts, and if they differ run
# one more triggered update and compare again; then compare the data. No update is
# continuous: a triggered update ends once each flow has read up to the position the update
# began at, so a flow that gives up early, or waits for another, shows as a difference
# instead of being caught up by a continuous run before the compares.
#
# informix-pipeline lands append-only change logs (bronze). informix-changes-pipeline
# (cycles/informix_changes.py) keeps each whole across bronze full refreshes, as
# <table>_changes with each refresh's corrections, and informix-silver-pipeline
# (cycles/informix_silver.sql) builds the current tables from those; the compares read
# silver. They run in the order of the Informix bronze job (cycles/informix_bronze_job.json),
# one at a time: a changes update at the start of each cycle, so that it has read everything
# bronze holds before bronze's full refresh empties it, and after every bronze update; and
# silver updates only, never a full refresh, after the cycle's last bronze run and after the
# extra run. Their updates go to the events with the label of the bronze run they follow.
# Unlike the job, a cycle runs no bronze update before the full refresh: the container
# restart has rebuilt testdb by then, so the refresh's corrections carry the whole
# difference between the previous cycle's end and the rebuilt testdb, as the job's do when
# its catch-up fails.
#
# With resume_test=true (the default) the full refresh is stopped on purpose, part-way
# through the index-ordered snapshot of RESUME_TABLE: as soon as that scan has recorded a few
# pages on the staging Volume. The triggered update after it must go on from the last page
# instead of reading the table again. Whether it did shows in the target: a snapshot row
# carries the time its scan began, which is before the second update started only if that
# update took the first one's scan up. The outcome is part of the cycle's verdict (NO RESUME
# when the second update started the scan over), next to the compares, which show that the
# resumed snapshot and the stream still add up. The changes update after the stopped refresh
# holds every table, reading nothing of its partial snapshot; the one after the update that
# resumed it adds the snapshot and the refresh's corrections.
#
# Every pipeline start and end, each cycle's verdict and the final summary go to the run's
# output and to main.informix_cycles.events / main.informix_cycles.cycles. The Informix side
# goes through AWS SSM on the demo host, with keys from the informix-cycles secret scope;
# the compare tools staged next to this notebook do the Informix work exactly as on a laptop.
#
# A pipeline update that ends FAILED, in any run of a cycle, fails the whole run. A failed
# full refresh resets nothing, so the targets and checkpoints of the cycle before would meet
# a rebuilt source; and a later update's failure is a finding of its own, which the runs
# after it would only bury. The cycle is recorded as PIPELINE FAILED with the update's
# error, the pipeline is stopped (which also ends the retry it starts by itself), and the
# notebook raises.
#
# A cycle that ends in MISMATCH or NO RESUME cancels the cycles after it: the next cycle
# would restart the container, which rebuilds testdb and loses the source state the
# mismatch has to be diagnosed against. The pipeline is already stopped for the compares
# and stays stopped. The notebook still exits normally, since a failed task is retried as a
# fresh run that restarts the container. stop_on_mismatch=false runs every cycle regardless.
#
# Targets that differ are checked for a CDC stall: the counts, or where they match the data
# (compare_targets), since a stall that held back only updates leaves the counts equal. Seen
# 2026-12-14: counts exact, four rows of two tables without their last update, the reader
# frozen through the cycle's last two bronze updates until a checkpoint at the second's
# start. The data is compared once in a cycle that matches, as before. The demo server's
# shared CDC log reader can stop, and then no session gets anything, however many updates
# run, until the engine restarts. Each bronze update that counts as after the workload
# (above), the extra run's too, samples the server's CDC sessions while it runs, twice
# CDC_SAMPLE_SECONDS apart. It is a stall when that update wrote no rows although the
# targets differ, and in both samples no activated session had returned anything past the
# highest commit bronze holds: no session got anything new from the server's CDC reader.
# Sessions may have returned records: one that starts below bronze's position (a restart
# held back to where no transaction was open) returns what bronze already holds before it
# reaches anything new. Seen 2026-12-15 with the concurrent workload: 11 of 12 sessions had
# returned records, each up to the last commit bronze held for its tables, and the engine
# restart delivered the rest. The cycle's final update is checked first, as soon as the targets
# differ; otherwise the extra run's update is checked once its targets still differ. Seen on
# 2026-12-11 and 12-12: the reader stopped at the workload's tail in almost every cycle, and an
# update started after it had ended got nothing. Most stalls also show every session at the
# one same count of log records examined, the reader having read nothing in between; on
# 2026-12-11 the counts differed (cycle 4: 24 sessions at one activation position, three
# counts) and the engine restart still cleared it, so the counts are recorded but not
# required. A stall is met with the least that may release it, each step then compared, the
# first that leaves the targets equal named in the result as what released it: the extra run
# alone (a reader that only lagged); then a no-op update of one row of NUDGE_TABLE and one
# more triggered update of each pipeline (on 2026-10-24 one new captured change released a
# held-back tail of a quiet log, which the workload's end leaves); then the engine restart
# inside the container (testdb stays and no workload starts) and one more triggered update.
# The verdict comes from the last compare: still differing, the cycle is a MISMATCH and
# cancels the cycles after it, as above. A connector that lost changes can look the same, its
# sessions finding nothing past a checkpoint beyond them; nothing here brings them back, so
# its cycle still ends MISMATCH. A connector that stopped short shows no stall, as its
# sessions read on and the next update writes rows. restart_on_stall=false takes every step
# but the restart.
#
# A cycle that still differs without a stall is checked for stuck reads in bronze's last
# update (the extra run's, else the cycle's last): tables whose reads ended where the update
# started them while another table of the same update read on past that position. Each
# table starts an update where the last left it, so such a table had changes or log it never
# got to, and the update reported it done short of its boundary; a quiet table goes on to the
# boundary with the rest. The cycle then ends STUCK READS instead of MISMATCH, its event and
# result naming the tables, where they stopped and how far the others got, and cancels the
# cycles after it as a MISMATCH does. Seen on 2026-12-11: 25 of 32 tables stopped at one
# position in the last two bronze updates of a cycle, the next update read them all on.
#
# Before anything else the notebook points informix-pipeline's environment at the connector
# and framework wheels in the wheelhouse/ of the repository copy its source file is in (the
# Git folder on demo1): the pipeline installs the connector from them, and a version bump
# renames the connector's wheel. Smoke runs do it too.
#
# Parameters: cycles, triggered_minutes (default 35, counted from the workload's start; the
# workload runs 30), pipeline_name (default informix-pipeline), changes_pipeline_name
# (default informix-changes-pipeline), silver_pipeline_name (default
# informix-silver-pipeline), stop_on_mismatch (default true), restart_on_stall (default true),
# resume_test (default true), staging_location (the connection's snapshot.staging.location,
# where the scan's progress is read from; without access to it the resume test is skipped),
# concurrent_workload (default false: true also runs concurrent_cdc_workload.sh, staged beside
# this notebook, inside the container next to the NewHealth workload, for overlapping
# transactions; see that script), and smoke=true, which checks AWS, SSM, the pipeline API,
# both compares and the event
# tables without restarting the container or running the pipelines. The pipelines are found
# by name and their tables in the catalog and schema each writes to, so a recreated pipeline
# or workspace needs no edit.

# COMMAND ----------
import base64
import datetime as dt
import json
import os
import pathlib
import shutil
import subprocess
import sys
import time

dbutils.widgets.text("cycles", "5")
dbutils.widgets.text("triggered_minutes", "35")
dbutils.widgets.dropdown("smoke", "false", ["false", "true"])
dbutils.widgets.text("pipeline_name", "informix-pipeline")
dbutils.widgets.text("changes_pipeline_name", "informix-changes-pipeline")
dbutils.widgets.text("silver_pipeline_name", "informix-silver-pipeline")
dbutils.widgets.dropdown("stop_on_mismatch", "true", ["true", "false"])
dbutils.widgets.dropdown("restart_on_stall", "true", ["true", "false"])
dbutils.widgets.dropdown("resume_test", "true", ["true", "false"])
dbutils.widgets.text("staging_location", "/Volumes/members/connector_bronze/informix_cdc_state")
dbutils.widgets.dropdown("concurrent_workload", "false", ["false", "true"])
CYCLES = int(dbutils.widgets.get("cycles"))
TRIGGERED_SECONDS = int(float(dbutils.widgets.get("triggered_minutes")) * 60)
# A triggered update ends by itself; one still running after this long is stopped, and the
# compares show what it left undone.
UPDATE_CAP_SECONDS = 3600
# The workload runs 30 minutes. An update counts as started after it only once its process
# has gone and this long has passed since it started; one started sooner is followed by one
# more, so the cycle's final update reads a workload that has completed. The process check
# alone let the final one start at 30.0 minutes, and 31 minutes still left the cycles one
# update short on 2026-12-12.
FINAL_RUN_SECONDS = 33 * 60
SMOKE = dbutils.widgets.get("smoke") == "true"
PIPELINE_NAME = dbutils.widgets.get("pipeline_name")
CHANGES_PIPELINE_NAME = dbutils.widgets.get("changes_pipeline_name")
SILVER_PIPELINE_NAME = dbutils.widgets.get("silver_pipeline_name")
STOP_ON_MISMATCH = dbutils.widgets.get("stop_on_mismatch") == "true"
RESTART_ON_STALL = dbutils.widgets.get("restart_on_stall") == "true"
RESUME_TEST = dbutils.widgets.get("resume_test") == "true"
STAGING = dbutils.widgets.get("staging_location").rstrip("/")
CONCURRENT_WORKLOAD = dbutils.widgets.get("concurrent_workload") == "true"
# The concurrent workload's script, staged beside this notebook, and how many sessions it runs.
CONCURRENT_SCRIPT = "concurrent_cdc_workload.sh"
CONCURRENT_WORKERS = 3
# Both workloads' processes, as the restart and the end-of-workload checks count them.
WORKLOAD_PROCESSES = "newhealth_cdc_workload|concurrent_cdc_workload"

SCOPE = "informix-cycles"
SCHEMA = "main.informix_cycles"
EVENTS = f"{SCHEMA}.events"
RESULTS = f"{SCHEMA}.cycles"
TERMINAL = {"COMPLETED", "FAILED", "CANCELED"}
# Keyless tables whose one-pass snapshot restarts from its first row if the full-refresh
# run stops mid-drain; the resume test checks one of them has not drained yet when it stops.
DRAIN_TABLES = ("tw900_member_tag", "tw901_claim_note")
# Bronze lands each source table as <table>_log (informix_pipeline_test_ingest.py).
BRONZE_SUFFIX = "_log"
# The resume test's table: keyless with a non-unique index, so its snapshot pages by that
# index and records each page it stages; the demo seeds it large enough to take several.
# The full refresh is stopped once this many pages are recorded.
RESUME_TABLE = "tw901_claim_note"
RESUME_PAGES = 2
# What each cycle's resume test found, for its verdict.
RESUME_RESULTS = {}
RUN_ID = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")

spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA} COMMENT 'Informix cycle runs (job)'")
spark.sql(
    f"CREATE TABLE IF NOT EXISTS {EVENTS} "
    "(run_id STRING, at TIMESTAMP, cycle INT, kind STRING, message STRING)"
)
spark.sql(
    f"CREATE TABLE IF NOT EXISTS {RESULTS} (run_id STRING, at TIMESTAMP, cycle INT, "
    "verdict STRING, first_count STRING, extra_run BOOLEAN, final_count STRING, "
    "data_compare STRING, details STRING)"
)


def event(cycle, kind, message):
    now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    print(f"{now:%H:%M:%S} [cycle {cycle}] {kind}: {message}", flush=True)
    try:
        spark.createDataFrame(
            [(RUN_ID, now, cycle, kind, message)],
            "run_id string, at timestamp, cycle int, kind string, message string",
        ).write.mode("append").saveAsTable(EVENTS)
    except Exception as error:  # noqa: BLE001 - the run log still has it
        print(f"event write failed: {error!r}", flush=True)


event(
    0,
    "start",
    f"run {RUN_ID}: {CYCLES} cycles, triggered updates only, until "
    f"{TRIGGERED_SECONDS // 60} min after the workload starts, smoke={SMOKE}, "
    f"stop_on_mismatch={STOP_ON_MISMATCH}, resume_test={RESUME_TEST}, "
    f"restart_on_stall={RESTART_ON_STALL}, concurrent_workload={CONCURRENT_WORKLOAD}",
)

# COMMAND ----------
# AWS: the keys from the secret scope, and the v1 CLI the compare tools shell out to.
AWS_KEY = dbutils.secrets.get(SCOPE, "aws_access_key_id").strip()
AWS_SECRET = dbutils.secrets.get(SCOPE, "aws_secret_access_key").strip()
os.environ.update(
    AWS_ACCESS_KEY_ID=AWS_KEY, AWS_SECRET_ACCESS_KEY=AWS_SECRET, AWS_DEFAULT_REGION="us-east-1"
)
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "awscli"], check=True)
os.environ["PATH"] = os.path.dirname(sys.executable) + os.pathsep + os.environ.get("PATH", "")

# A job notebook runs in its own workspace folder, where the two tools are staged.
sys.path.insert(0, os.getcwd())
import compare_live_data_test_tool as CMP  # noqa: E402
import count_compare_test_tool as CC  # noqa: E402

# The count tool must drive SSM through the same module object the patches below land on,
# whichever compare_live_data_test_tool it managed to import.
CC.C = CMP

# Ambient keys, no profile: the tools' --profile flags name laptop profiles.
CMP.aws = lambda a, *command: CMP.run(["aws", *command, "--region", a.aws_region])
# The tool presigns the export upload from `aws configure export-credentials`, a CLI v2
# command; pip installs v1, so hand it the keys directly (static IAM keys, no token).
CMP.exported_credentials = lambda _a: {"AccessKeyId": AWS_KEY, "SecretAccessKey": AWS_SECRET}


# The tools read the destination with the `databricks` CLI, which a job does not have;
# this driver has a Spark session, so they query through it.
def _spark_rows(_args, statement):
    return [row.asDict() for row in spark.sql(statement).collect()]


def _destination_rows(args, table, columns, key_count):
    # One query per table rather than the CLI's OFFSET pages: same rows, same casts.
    del key_count

    def quote(column):
        return "`" + column.replace("`", "``") + "`"

    projection = ",".join(f"CAST({quote(c)} AS STRING) AS {quote(c)}" for c in columns)
    catalog, schema = CMP.validate_identifier(args.catalog), CMP.validate_identifier(args.schema)
    return _spark_rows(args, f"SELECT {projection} FROM {catalog}.{schema}.{quote(table)}")


CMP.databricks_query = _spark_rows
CMP.destination_rows = _destination_rows

HOST = CC.make_args(None)
HOST.instance_id = CMP.resolve_instance_id(HOST)
identity = json.loads(CMP.aws(HOST, "sts", "get-caller-identity", "--output", "json"))
event(0, "aws", f"AWS identity {identity['Arn']}; Informix host {HOST.instance_id}")


def ssm(command, timeout=600):
    return CMP.wait_ssm(HOST, CMP.send_ssm(HOST, command, timeout), timeout)


def container_shell(script, timeout=600):
    # A shell script run inside the container as its informix user, from a file, so nothing
    # needs quoting through SSM, docker and sh.
    encoded = base64.b64encode(script.encode()).decode()
    return ssm(
        f"printf %s {encoded} | base64 -d > /tmp/informix-cycles.sh; "
        "docker cp /tmp/informix-cycles.sh informix-cdc:/tmp/informix-cycles.sh; "
        "docker exec informix-cdc sh /tmp/informix-cycles.sh 2>&1; true",
        timeout,
    )


# COMMAND ----------
# The pipelines, through the REST API as this job's run-as user.
from databricks.sdk import WorkspaceClient  # noqa: E402

WORKSPACE = WorkspaceClient()
API = WORKSPACE.api_client


def _pipeline(name):
    named = [
        p.pipeline_id
        for p in WORKSPACE.pipelines.list_pipelines(filter=f"name LIKE '{name}'")
        if p.name == name
    ]
    if len(named) != 1:
        raise RuntimeError(f"expected one pipeline named {name}, found {len(named)}")
    base = f"/api/2.0/pipelines/{named[0]}"
    spec = API.do("GET", base)["spec"]
    # The destination the pipeline writes to; older pipelines name the schema `target`.
    target = f"{spec['catalog']}.{spec.get('schema') or spec['target']}"
    event(0, "pipeline", f"pipeline {name} {named[0]} writes to {target}")
    return {"name": name, "id": named[0], "base": base, "target": target}


# Bronze lands the change logs and holds the resume test's snapshot rows; changes keeps
# them across bronze's full refreshes; silver builds the current tables from those, which
# the compares read. The helpers below take a pipeline (p) and default to bronze.
BRONZE = _pipeline(PIPELINE_NAME)
CHANGES = _pipeline(CHANGES_PIPELINE_NAME)
SILVER = _pipeline(SILVER_PIPELINE_NAME)
PIPELINE_ID, BASE, TARGET = BRONZE["id"], BRONZE["base"], BRONZE["target"]


def _call(method, path, body=None, attempts=6, delay=10):
    # A transient API error must not end a multi-hour unattended run; the pollers call
    # this every 10-15 s, so a minute of retries is nothing. Only idempotent calls go
    # through here (reads, the spec edit, stop); update starts keep their own loop.
    for attempt in range(1, attempts + 1):
        try:
            return API.do(method, path, body=body)
        except Exception as error:  # noqa: BLE001
            if attempt == attempts:
                raise
            print(f"{method} {path} failed (attempt {attempt}): {error}"[:300], flush=True)
            time.sleep(delay)


def _get(path):
    return _call("GET", path)


def pipeline_state(p=None):
    return _get((p or BRONZE)["base"])


def update_info(update_id, p=None):
    return _get(f"{(p or BRONZE)['base']}/updates/{update_id}")["update"]


def latest_update():
    updates = pipeline_state().get("latest_updates") or []
    return updates[0]["update_id"] if updates else None


def set_continuous(cycle, continuous, p=None):
    p = p or BRONZE
    spec = pipeline_state(p)["spec"]
    spec["continuous"] = continuous
    _call("PUT", p["base"], body=spec)
    event(cycle, "pipeline", f"pipeline {p['name']} set to continuous={str(continuous).lower()}")


# Bronze's source file, by its path in a copy of this repository (the Git folder on demo1).
_INGEST_SUFFIX = "/tests/unit/sources/informix/tools/cycles/informix_pipeline_test_ingest.py"


def install_built_wheels():
    # Bronze installs the connector and the framework from the wheels built into the
    # wheelhouse/ of the repository copy its source file is in, and each change to the
    # connector bumps its version, which renames its wheel: a dependency on the wheel it
    # replaced would fail the next update's environment install. Point the pipeline's
    # environment at the wheels there now, before any update installs it.
    spec = pipeline_state()["spec"]
    sources = [lib["file"]["path"] for lib in spec.get("libraries") or () if "file" in lib]
    roots = [path[: -len(_INGEST_SUFFIX)] for path in sources if path.endswith(_INGEST_SUFFIX)]
    if len(roots) != 1:
        raise RuntimeError(f"pipeline {PIPELINE_NAME} runs {sources}, not {_INGEST_SUFFIX[1:]}")
    root = roots[0].removeprefix("/Workspace")
    wheels = []
    for folder in ("_framework", "informix"):
        found = sorted(
            entry.path
            for entry in WORKSPACE.workspace.list(f"{root}/wheelhouse/{folder}")
            if entry.path.endswith(".whl")
        )
        if len(found) != 1:
            raise RuntimeError(f"expected one wheel in {root}/wheelhouse/{folder}, found {found}")
        wheels.append("/Workspace" + found[0].removeprefix("/Workspace"))
    names = ", ".join(wheel.rsplit("/", 1)[1] for wheel in wheels)
    if (spec.get("environment") or {}).get("dependencies") == wheels:
        event(0, "pipeline", f"pipeline {PIPELINE_NAME} installs {names}")
        return
    spec["environment"] = {**(spec.get("environment") or {}), "dependencies": wheels}
    _call("PUT", BASE, body=spec)
    event(0, "pipeline", f"pipeline {PIPELINE_NAME} set to install {names}")


def stop_and_wait(timeout=1200, p=None):
    p = p or BRONZE
    _call("POST", f"{p['base']}/stop")
    deadline = time.time() + timeout
    state = None
    while time.time() < deadline:
        state = pipeline_state(p).get("state")
        if state == "IDLE":
            return
        time.sleep(10)
    # Restarting Informix under a live update would fail it and blame the connector.
    event(0, "stop", f"pipeline {p['name']} still {state} {timeout}s after stop; aborting the run")
    raise RuntimeError(f"pipeline {p['name']} did not reach IDLE within {timeout}s ({state})")


def stop_all():
    stop_and_wait(p=BRONZE)
    stop_and_wait(p=CHANGES)
    stop_and_wait(p=SILVER)


def start_update(cycle, label, full_refresh=False, p=None):
    p = p or BRONZE
    # A start refused while a failed update is still being retried: stop and try again.
    for attempt in range(1, 6):
        try:
            return API.do("POST", f"{p['base']}/updates", body={"full_refresh": full_refresh})[
                "update_id"
            ]
        except Exception as error:  # noqa: BLE001
            event(cycle, "refused", f"{label}: start refused (attempt {attempt}): {error}"[:500])
            stop_and_wait(p=p)
            time.sleep(20)
    raise RuntimeError(f"{label}: could not start an update of {p['name']}")


def stop_update(cycle, label, update_id, p=None):
    p = p or BRONZE
    # Retry until the update has really ended: one failed stop would leave a continuous
    # update running far past its time.
    state = None
    for attempt in range(1, 21):
        try:
            API.do("POST", f"{p['base']}/stop")
        except Exception as error:  # noqa: BLE001
            event(cycle, "stop", f"{label}: stop attempt {attempt} failed: {error}"[:500])
        for _ in range(60):
            state = update_info(update_id, p)["state"]
            if state in TERMINAL:
                return state
            time.sleep(10)
        event(cycle, "stop", f"{label}: update {update_id} still {state} after a stop; retrying")
    return state


def undrained():
    # A full refresh empties every target before the update runs, and a drained table's
    # pages are served only after its drain finishes, so a target with rows has drained.
    pending = []
    for table in DRAIN_TABLES:
        try:
            query = f"SELECT COUNT(*) c FROM {TARGET}.`{table}{BRONZE_SUFFIX}`"
            rows = spark.sql(query).first()["c"]
        except Exception:  # noqa: BLE001 - a target not created yet has not drained
            rows = 0
        if not rows:
            pending.append(table)
    return pending


def run_for(cycle, label, update_id, seconds, from_creation=True, p=None):
    p = p or BRONZE
    info = update_info(update_id, p)
    start = int(info["creation_time"]) / 1000 if from_creation else time.time()
    deadline = start + seconds
    state = info["state"]
    while time.time() < deadline and state not in TERMINAL:
        time.sleep(15)
        state = update_info(update_id, p)["state"]
    minutes = round((time.time() - start) / 60, 1)
    if state in TERMINAL:
        # "ended before" marks an end before the cap, as every triggered update should.
        when = f"before {seconds // 60}" if time.time() < deadline else f"after {minutes}"
        event(cycle, "ended", f"{label}: update {update_id} ended {when} minutes: {state}")
        if state == "FAILED":
            fail_pipeline(cycle, label, update_id, p)
        return state
    event(
        cycle, "stopping", f"{label}: stopping update {update_id} after {minutes} minutes ({state})"
    )
    state = stop_update(cycle, label, update_id, p)
    event(cycle, "ended", f"{label}: update {update_id} final state {state}")
    if state == "FAILED":
        fail_pipeline(cycle, label, update_id, p)
    return state


def silver_run(cycle, label):
    # One silver update to its end, while bronze and changes are stopped (see the top). The
    # events carry the label of the bronze run it follows; "silver" in the update type tells
    # them apart. Never a full refresh: silver reads the changes tables, which keep the
    # change logs across bronze's full refreshes.
    event(cycle, "starting", f"{label}: starting triggered silver update")
    update_id = start_update(cycle, label, p=SILVER)
    event(cycle, "started", f"{label}: started triggered silver update {update_id}")
    run_for(cycle, label, update_id, UPDATE_CAP_SECONDS, p=SILVER)


def changes_run(cycle, label):
    # One changes update to its end, after the bronze run it follows (see the top); "changes"
    # in the update type tells it apart.
    event(cycle, "starting", f"{label}: starting triggered changes update")
    update_id = start_update(cycle, label, p=CHANGES)
    event(cycle, "started", f"{label}: started triggered changes update {update_id}")
    run_for(cycle, label, update_id, UPDATE_CAP_SECONDS, p=CHANGES)


# COMMAND ----------
# The resume test: stop the full refresh part-way through RESUME_TABLE's snapshot, and see
# whether the update after it took that snapshot up.
import glob  # noqa: E402

_SCAN_POINTER = []


def _scan_progress():
    # (pointer, pages recorded) of the scan of RESUME_TABLE under way for this pipeline, or
    # (None, 0). The connector keeps, on the staging Volume, snapshot-scan/<pipeline>.json
    # naming the update whose scan it is, and one file per page read beside it.
    if not _SCAN_POINTER:
        for path in glob.glob(f"{STAGING}/*/*/snapshot-scan/{PIPELINE_ID}.json"):
            try:
                if RESUME_TABLE in pathlib.Path(path).read_text():
                    _SCAN_POINTER.append(path)
            except OSError:
                # Another table's scan ended between the listing and the read.
                continue
    for path in _SCAN_POINTER[:1]:
        try:
            pointer = json.loads(pathlib.Path(path).read_text())
            directory = os.path.join(
                os.path.dirname(path),
                pointer["scope"],
                pointer["schema_id"],
                str(pointer["boundary"]),
            )
            return pointer, sum(1 for name in os.listdir(directory) if name[:8].isdigit())
        except (OSError, ValueError, KeyError):
            # Gone, or being rewritten: the scan ended, or another has just begun.
            del _SCAN_POINTER[:]
    return None, 0


def stop_part_way(cycle, label, update_id):
    # Stop the update once RESUME_TABLE's scan, begun by it, has recorded RESUME_PAGES
    # pages. Returns what the resume check needs, or None when there was nothing to stop
    # part-way (the update goes on as a run that was never stopped).
    if not os.path.isdir(STAGING):
        event(cycle, "resume", f"SKIPPED: cannot read the staging location {STAGING}")
        return None
    del _SCAN_POINTER[:]
    while True:
        state = update_info(update_id)["state"]
        if state in TERMINAL:
            event(cycle, "resume", f"SKIPPED: {label} ended ({state}) before its scan was seen")
            return None
        # Only once the update runs: until then the targets still hold the rows of the run
        # before, which the full refresh has not reset yet, and would pass for a drain.
        if state == "RUNNING" and RESUME_TABLE not in undrained():
            event(cycle, "resume", f"SKIPPED: {RESUME_TABLE} drained before it could be stopped")
            return None
        pointer, pages = _scan_progress()
        if pointer and str(pointer.get("scope", "")).endswith(update_id) and pages >= RESUME_PAGES:
            break
        time.sleep(5)
    state = stop_update(cycle, label, update_id)
    _, pages = _scan_progress()
    event(
        cycle,
        "resume",
        f"{label}: stopped update {update_id} ({state}) with {pages} pages of "
        f"{RESUME_TABLE} recorded",
    )
    # As run_for ends one: without it the dashboard showed the update RUNNING for good.
    event(cycle, "ended", f"{label}: update {update_id} final state {state}")
    return {"pages": pages, "update": update_id, "state": state}


def resume_check(cycle, stopped, update_id):
    # Did the update after the stop take the scan up? Its snapshot rows carry the source's
    # time when their scan began: before this update was created if it went on with the
    # stopped one's scan, after it if it read the table from its first row again.
    created = dt.datetime.fromtimestamp(
        int(update_info(update_id)["creation_time"]) / 1000, dt.timezone.utc
    ).replace(tzinfo=None)
    try:
        row = spark.sql(
            f"SELECT COUNT(*) n, MIN(_informix_commit_time) first, "
            f"MAX(_informix_commit_time) last FROM {TARGET}.`{RESUME_TABLE}{BRONZE_SUFFIX}` "
            f"WHERE _informix_op = 'r'"
        ).first()
    except Exception as error:  # noqa: BLE001
        result = f"UNKNOWN: cannot read the snapshot rows of {RESUME_TABLE}: {error}"[:300]
        event(cycle, "resume", result)
        return result
    if not row["n"]:
        result = f"UNKNOWN: {RESUME_TABLE} has no snapshot rows yet"
    elif row["last"] < created:
        result = (
            f"PASS: {row['n']} snapshot rows from the scan begun at {row['first']:%H:%M:%S}, "
            f"stopped after {stopped['pages']} pages and taken up by the update created at "
            f"{created:%H:%M:%S}"
        )
    else:
        result = (
            f"FAIL: the update created at {created:%H:%M:%S} read {RESUME_TABLE} from its "
            f"first row again (snapshot rows from a scan begun at {row['last']:%H:%M:%S}), "
            f"although {stopped['pages']} pages were recorded when the full refresh stopped"
        )
    event(cycle, "resume", result)
    return result


# COMMAND ----------
# The CDC stall check, and the engine restart that clears a stall (see the top).
CDC_SAMPLE_SECONDS = 15
# Every CDC session on the server, twice, then the current logical log's line.
CDC_SESSIONS = r"""
export APP_VENDOR_DIR=ibm
. /opt/ibm/scripts/informix_inf.env
for sample in 1 2; do
  echo "__SAMPLE=$sample"
  for id in $(onstat -g cdc | awk '/CDC session id:/ {print $4}' | head -12); do
    echo "__SESSION=$id"
    onstat -g cdc "$id" long | grep -e 'State:' -e 'Activate Sequence Number:' \
      -e 'Last Sequence Number returned to client:' -e 'Total number records examined:'
  done
  [ "$sample" = 1 ] && sleep GAP
done
echo __LOG
onstat -l | awk '$3 ~ /^U/ && $3 ~ /C/'
""".replace("GAP", str(CDC_SAMPLE_SECONDS))
# What informix_stop.sh and informix_online.sh run, waiting for On-Line (onstat - says so).
ENGINE_RESTART = r"""
export APP_VENDOR_DIR=ibm
. /opt/ibm/scripts/informix_inf.env
timeout 60 onmode -kuy; echo "__ONMODE=$?"
oninit -w 300 </dev/null; echo "__ONINIT=$?"
onstat - | sed -n 2p
"""
# A captured, keyed table the NewHealth workload already updates in place (sect_no=sect_no):
# an update of one of its rows to itself is a new captured change that leaves every target as
# it was. Informix refuses a subquery on the table an UPDATE changes, so its key is unloaded.
NUDGE_TABLE = "tw241_ovhc"
NUDGE = rf"""
export APP_VENDOR_DIR=ibm
. /opt/ibm/scripts/informix_inf.env
f=/tmp/informix-cycles-nudge.unl
rm -f $f
echo "UNLOAD TO '$f' SELECT FIRST 1 agt_no, sect_no FROM {NUDGE_TABLE} ORDER BY 1, 2;" | \
    dbaccess testdb - >/dev/null 2>&1
key=$(head -n 1 $f 2>/dev/null); agt=${{key%%|*}}; rest=${{key#*|}}; sect=${{rest%%|*}}
if [ -z "$agt" ] || [ -z "$sect" ]; then echo "__NUDGE=none"; exit 0; fi
echo "UPDATE {NUDGE_TABLE} SET sect_no = sect_no WHERE agt_no = $agt AND sect_no = $sect;" | \
    dbaccess testdb - 2>&1 | grep -i -E "row\(s\) updated|error|^ *-?[0-9]+:"
echo "__NUDGE=agt_no $agt, sect_no $sect"
"""
EXAMINED = "Total number records examined"
RETURNED = "Last Sequence Number returned to client"
ACTIVATE = "Activate Sequence Number"


def cdc_sessions():
    # The two samples of the server's CDC sessions, each {session id: {field: value}}, and
    # the current logical log's line.
    samples, session, log, in_log = [], None, [], False
    for line in container_shell(CDC_SESSIONS, 300).splitlines():
        line = line.strip()
        if line.startswith("__SAMPLE="):
            samples.append({})
            session = None
        elif line.startswith("__SESSION=") and samples:
            session = samples[-1].setdefault(line[len("__SESSION=") :], {})
        elif line == "__LOG":
            session, in_log = None, True
        elif in_log:
            log.append(line)
        elif session is not None and ":" in line:
            name, _, value = line.partition(":")
            session[name.strip()] = value.strip()
    return samples, " ".join(log)


def activated(sample):
    return [s for s in sample.values() if s.get("State", "").startswith("ACTIVATED")]


def returned(session):
    # The log position of the last record a session returned to its client (0 for none),
    # or None when the sample doesn't say.
    try:
        return int(session.get(RETURNED), 16)
    except (TypeError, ValueError):
        return None


def reader_stopped(samples, high_water):
    # True when the server's CDC reader gave no session anything new: in both samples every
    # activated session's last record returned to its client is at or below high_water, the
    # highest commit bronze holds (none returned, 0x0, included), whatever count of records
    # examined each reports (see the top). A session that starts below bronze's position
    # returns what bronze already holds before it reaches anything new, so having returned
    # records is no sign the reader is moving. None when a sample has no activated session
    # to judge by or doesn't say what one returned.
    if len(samples) != 2 or not all(activated(sample) for sample in samples):
        return None
    positions = [returned(s) for sample in samples for s in activated(sample)]
    if None in positions:
        return None
    return all(position <= high_water for position in positions)


def watch_cdc(cycle, label, update_id):
    # Samples the server's CDC sessions while the update runs, until a sample finds
    # activated sessions to judge by. What it found, or None when the update ended first
    # or no sample found any.
    deadline, taken = time.time() + 15 * 60, 0
    while time.time() < deadline and taken < 6:
        state = update_info(update_id)["state"]
        if state in TERMINAL:
            break
        if state == "RUNNING":
            taken += 1
            try:
                samples, log = cdc_sessions()
            except Exception as error:  # noqa: BLE001 - the stall check goes without it
                event(cycle, "stall", f"{label}: could not sample the CDC sessions: {error}"[:500])
                return None
            if len(samples) == 2 and all(activated(sample) for sample in samples):
                return {"samples": samples, "log": log}
        time.sleep(10)
    return None


def rows_written(update_id, p=None):
    # The rows an update's flows wrote, from its event log.
    row = spark.sql(
        f"SELECT coalesce(sum(details:flow_progress:metrics:num_output_rows::bigint), 0) n "
        f"FROM event_log('{(p or BRONZE)['id']}') "
        f"WHERE origin.update_id = '{update_id}' AND event_type = 'flow_progress'"
    ).first()
    return int(row["n"])


def bronze_high_water():
    # The highest commit LSN bronze holds over every table's change log: what the server's
    # CDC had delivered by the time an update that wrote nothing ended (see stall_check).
    # None when a table can't be read.
    parts = " UNION ALL ".join(
        f"SELECT MAX(_informix_commit_lsn) c FROM {TARGET}.`{table}{BRONZE_SUFFIX}`"
        for table in CC.TABLES
    )
    try:
        row = spark.sql(f"SELECT MAX(c) c FROM ({parts})").first()
    except Exception:  # noqa: BLE001 - the stall check goes without it
        return None
    return int(row["c"]) if row and row["c"] else 0


def stall_check(cycle, update_id, cdc, label="the extra run"):
    # A CDC stall (see the top): a bronze update (label: the final run's or the extra run's)
    # wrote no rows although the targets differ, and its sample of the server's CDC sessions
    # found the reader stopped. What was found, for the cycle's result, or None.
    written = rows_written(update_id)
    if written:
        event(cycle, "stall", f"no stall: {label} wrote {written} rows")
        return None
    if cdc is None:
        event(
            cycle,
            "stall",
            f"not established: {label} wrote no rows, but no activated CDC session was "
            "found to sample while it ran",
        )
        return None
    high_water = bronze_high_water()
    if high_water is None:
        event(
            cycle,
            "stall",
            f"not established: {label} wrote no rows, but bronze's highest commit could not "
            "be read to judge the CDC sessions by",
        )
        return None
    sessions = activated(cdc["samples"][0]) + activated(cdc["samples"][1])
    examined = {s.get(EXAMINED) for s in sessions}
    found = (
        f"{len(activated(cdc['samples'][0]))} and {len(activated(cdc['samples'][1]))} "
        f"activated sessions {CDC_SAMPLE_SECONDS} s apart; {ACTIVATE.lower()} "
        f"{sorted({s.get(ACTIVATE) for s in sessions}, key=str)}, records examined "
        f"{sorted(examined, key=str)}, last returned "
        f"{sorted({s.get(RETURNED) for s in sessions}, key=str)}; bronze's highest commit "
        f"0x{high_water:x}; current log: {cdc['log']}"
    )[:1200]
    if not reader_stopped(cdc["samples"], high_water):
        event(
            cycle,
            "stall",
            f"no stall: {label} wrote no rows, but a CDC session returned records past "
            f"bronze's highest commit: {found}",
        )
        return None
    how = (
        "the server's CDC reader has stopped"
        if len(examined) == 1 and None not in examined
        else "no CDC session got anything past bronze's highest commit (records examined "
        "differ)"
    )
    event(cycle, "stall", f"CDC stall: {label} wrote no rows and {how}: {found}")
    return found


def _position(lsn):
    return f"{lsn >> 32}:0x{lsn & 0xFFFFFFFF:08X}"


def stuck_in(flows):
    # Of ``flows`` (table, where its first batch started, where its last batch ended: the
    # commit LSNs of one bronze update), the tables that ended where they started while
    # another table of the update read on past that position, and how far the others got.
    # Each table of the update starts where the last left it, so a table that ends there
    # while another reads on past it had changes or log it never got to: the update
    # reported done with it short of its boundary. (A quiet table goes on to the boundary
    # with the rest.) None when no table did.
    moved_to = max((end for _, start, end in flows if end > start), default=None)
    if moved_to is None:
        return None
    stuck = sorted((table, start) for table, start, end in flows if end == start < moved_to)
    if not stuck:
        return None
    return {
        "tables": [table for table, _ in stuck],
        "positions": sorted({_position(start) for _, start in stuck}),
        "moved": sorted(table for table, start, end in flows if end > start),
        "moved_to": _position(moved_to),
    }


def stuck_reads(cycle, update_id):
    # Stuck reads in a bronze update (see stuck_in), from its event log. What was found,
    # for the cycle's result, or None.
    first, last = {}, {}
    for row in spark.sql(
        "SELECT origin.flow_name f, CAST(details:stream_progress AS STRING) p "
        f"FROM event_log('{BRONZE['id']}') "
        f"WHERE origin.update_id = '{update_id}' AND event_type = 'stream_progress' "
        "ORDER BY timestamp"
    ).collect():
        progress = json.loads(json.loads(row["p"])["progress_json"])
        source = progress["sources"][0]
        start = int((source.get("startOffset") or {}).get("commit_lsn") or 0)
        end = int((source.get("endOffset") or {}).get("commit_lsn") or 0)
        table = row["f"].split(".")[-1].removeprefix("source_").removesuffix("_append_flow")
        first.setdefault(table, start)
        last[table] = end
    found = stuck_in([(table, first[table], last[table]) for table in first])
    if found:
        event(
            cycle,
            "stuck",
            f"stuck reads: {len(found['tables'])} table(s) ended bronze update {update_id} where "
            f"it started them ({', '.join(found['positions'])}) while "
            f"{len(found['moved'])} read on to {found['moved_to']}: " + ", ".join(found["tables"]),
        )
    return found


def restart_engine(cycle):
    # Every Informix connection drops, so both pipelines are stopped first (the main loop).
    event(
        cycle,
        "restart",
        "restarting the Informix engine inside the container; testdb stays and no workload "
        "starts",
    )
    out = container_shell(ENGINE_RESTART, 600)
    online = out.split("__ONINIT=")[-1].strip()
    if "On-Line" not in online:
        event(cycle, "restart", f"the Informix engine did not come back On-Line: {out[-800:]}")
        event(0, "summary", f"run failed in cycle {cycle}: the engine restart failed")
        raise RuntimeError(f"the Informix engine did not come back On-Line:\n{out[-2000:]}")
    event(cycle, "restart", f"engine back: {online.splitlines()[-1][:200]}")


def nudge_log(cycle):
    # A no-op update of one row of NUDGE_TABLE (see the top): the new captured change a stall
    # that only holds back a quiet log's tail waits for. Raises when no row could be updated.
    out = container_shell(NUDGE, 300)
    found = out.split("__NUDGE=")[-1].strip()
    if "__NUDGE=" not in out or found == "none" or "updated" not in out.lower():
        event(cycle, "nudge", f"the no-op update of {NUDGE_TABLE} failed: {out[-600:]}")
        event(0, "summary", f"run failed in cycle {cycle}: the no-op update failed")
        raise RuntimeError(f"the no-op update of {NUDGE_TABLE} failed:\n{out[-2000:]}")
    event(cycle, "nudge", f"updated {NUDGE_TABLE} row {found.splitlines()[0]} to itself")


# COMMAND ----------
# The cycle's steps.
def save_result(cycle, verdict, first="", extra=False, final="", line="", details=()):
    spark.createDataFrame(
        [
            (
                RUN_ID,
                dt.datetime.now(dt.timezone.utc).replace(tzinfo=None),
                cycle,
                verdict,
                first,
                extra,
                final,
                line,
                json.dumps(details, default=str)[:20000],
            )
        ],
        "run_id string, at timestamp, cycle int, verdict string, first_count string, "
        "extra_run boolean, final_count string, data_compare string, details string",
    ).write.mode("append").saveAsTable(RESULTS)


class PipelineFailed(RuntimeError):
    pass


def fail_pipeline(cycle, label, update_id, p=None):
    p = p or BRONZE
    # An update ended FAILED: record it with its error and fail the run (see the top).
    # The update's own error, for the record: the first exception its event log holds. A
    # flow's exception is on the WARN event of each failed attempt; the ERROR event that
    # ends the update carries none, and is taken only when no event has one.
    try:
        row = spark.sql(
            f"SELECT message, error.exceptions[0].message AS cause "
            f"FROM event_log('{p['id']}') "
            f"WHERE origin.update_id = '{update_id}' AND level IN ('ERROR', 'WARN') "
            f"AND (error IS NOT NULL OR level = 'ERROR') "
            f"ORDER BY error IS NULL, timestamp LIMIT 1"
        ).first()
        cause = "" if row is None else f"{row['message']} {(row['cause'] or '')[-600:]}"
    except Exception as error:  # noqa: BLE001 - the failure is reported either way
        cause = f"(its error could not be read: {error})"
    message = f"{label}: {p['name']} update {update_id} FAILED; failing the run. {cause}"[:2000]
    event(cycle, "failed", message)
    save_result(cycle, "PIPELINE FAILED", line=message)
    # Also ends the retry the pipeline starts by itself.
    stop_and_wait(p=p)
    event(0, "summary", f"run failed in cycle {cycle}: {label}: a pipeline update failed")
    raise PipelineFailed(message)


def restart_container(cycle):
    event(cycle, "restart", "restarting the Informix container")
    status = ssm(
        "docker restart informix-cdc && docker ps --filter name=informix-cdc --format '{{.Status}}'"
    )
    event(cycle, "restart", f"container: {status.strip()[:200]}")
    deadline = time.time() + 1500
    while time.time() < deadline:
        out = ssm(
            "docker exec informix-cdc sh -c "
            f"'ps -ef | grep -v grep | grep -c -E \"{WORKLOAD_PROCESSES}\"; true' 2>&1; true",
            120,
        )
        count = out.strip().splitlines()[-1] if out.strip() else "?"
        if count.isdigit() and int(count) > 0:
            event(cycle, "restart", f"incremental workload running ({count} processes)")
            started = time.time()
            if CONCURRENT_WORKLOAD:
                start_concurrent_workload(cycle)
            return started
        time.sleep(30)
    raise RuntimeError("the Informix workload did not start within 25 minutes")


def start_concurrent_workload(cycle):
    # The concurrent workload beside the NewHealth one, for as long (see the script): staged
    # from this notebook's folder into the container, run detached, and confirmed running.
    # The container's next restart ends it with everything else.
    script = (pathlib.Path(os.getcwd()) / CONCURRENT_SCRIPT).read_text()
    encoded = base64.b64encode(script.encode()).decode()
    env = (
        "-e INFORMIXDIR=/opt/ibm/informix -e INFORMIXSERVER=informix_tcp "
        f"-e CONCURRENT_CDC_WORKERS={CONCURRENT_WORKERS} -e CONCURRENT_CDC_DURATION_MINUTES=30"
    )
    out = ssm(
        f"printf %s {encoded} | base64 -d > /tmp/{CONCURRENT_SCRIPT}; "
        f"docker cp /tmp/{CONCURRENT_SCRIPT} informix-cdc:/tmp/{CONCURRENT_SCRIPT}; "
        f"docker exec -d {env} informix-cdc bash -c "
        f"'bash /tmp/{CONCURRENT_SCRIPT} > /tmp/concurrent_cdc_workload.log 2>&1'; "
        "sleep 10; docker exec informix-cdc sh -c "
        "'ps -ef | grep -v grep | grep -c concurrent_cdc_workload; true' 2>&1; true",
        120,
    )
    count = out.strip().splitlines()[-1] if out.strip() else "?"
    if not (count.isdigit() and int(count) > 0):
        raise RuntimeError(f"the concurrent workload did not start: {out.strip()[-300:]}")
    event(
        cycle,
        "restart",
        f"concurrent workload running ({CONCURRENT_WORKERS} sessions, {count} processes)",
    )


def workload_running():
    out = ssm(
        "docker exec informix-cdc sh -c "
        f"'ps -ef | grep -v grep | grep -c -E \"{WORKLOAD_PROCESSES}\"; true' 2>&1; true",
        120,
    )
    count = out.strip().splitlines()[-1] if out.strip() else "?"
    # Unknown counts as running: only an update started once it has ended reads its last
    # changes.
    return not (count.isdigit() and int(count) == 0)


def pipeline_runs(cycle, workload_started):
    # Triggered updates only: the full refresh, then one update after another, each to its
    # end, until TRIGGERED_MINUTES have passed since the workload started and one of them
    # started after the workload had ended (it alone reads the workload's last changes) and
    # at least FINAL_RUN_SECONDS after it started. Each update that counts as after the
    # workload samples the server's CDC sessions while it runs (the stall check's evidence,
    # see the top). The final bronze update and what its sample found.
    event(cycle, "cycle", "pipeline runs starting")
    set_continuous(cycle, False)
    set_continuous(cycle, False, p=CHANGES)
    set_continuous(cycle, False, p=SILVER)
    # Before bronze's full refresh empties the change logs, the changes pipeline must have
    # read every row they hold; it refuses the refresh's corrections otherwise.
    changes_run(cycle, "catch-up")
    deadline = workload_started + TRIGGERED_SECONDS
    stopped = None
    after_workload = False
    final = (None, None)
    run = 1
    while run <= 2 or time.time() < deadline or not after_workload:
        full_refresh = run == 1
        kind = "triggered full-refresh" if full_refresh else "triggered"
        ended = not workload_running()
        elapsed = (time.time() - workload_started) / 60
        # Started sooner than FINAL_RUN_SECONDS after the workload, an update does not count
        # as after it, whatever the process check says, and one more follows (see there).
        early = elapsed * 60 < FINAL_RUN_SECONDS
        event(
            cycle,
            "starting",
            f"run {run}: starting {kind} update, {elapsed:.1f} min after the workload started"
            + (", which has ended" if ended else "")
            + (
                f", under {FINAL_RUN_SECONDS // 60} min after it started, so one more follows"
                if ended and early and not after_workload
                else ""
            ),
        )
        ended = ended and not early
        update_id = start_update(cycle, f"run {run}", full_refresh)
        after_workload = after_workload or ended
        event(cycle, "started", f"run {run}: started {kind} update {update_id}")
        if full_refresh and RESUME_TEST:
            stopped = stop_part_way(cycle, f"run {run}", update_id)
            if stopped:
                if stopped["state"] == "FAILED":
                    fail_pipeline(cycle, f"run {run}", update_id)
                # Holds every table: the stopped refresh's snapshot is partial.
                changes_run(cycle, f"run {run}")
                run += 1
                continue
        cdc = watch_cdc(cycle, f"run {run}", update_id) if ended else None
        run_for(cycle, f"run {run}", update_id, UPDATE_CAP_SECONDS)
        final = (update_id, cdc)
        if stopped and run == 2:
            RESUME_RESULTS[cycle] = resume_check(cycle, stopped, update_id)
        changes_run(cycle, f"run {run}")
        run += 1
    silver_run(cycle, f"run {run - 1}")
    return final


def extra_run(cycle, label="extra run"):
    # One more triggered update of each pipeline, to its end, sampling the server's CDC
    # sessions while bronze's runs (the stall check's evidence). An update that fails fails
    # the run. The bronze update and what the sample found.
    event(cycle, "starting", f"{label}: starting triggered update")
    update_id = start_update(cycle, label)
    event(cycle, "started", f"{label}: started triggered update {update_id}")
    cdc = watch_cdc(cycle, label, update_id)
    run_for(cycle, label, update_id, UPDATE_CAP_SECONDS)
    changes_run(cycle, label)
    silver_run(cycle, label)
    return update_id, cdc


def restart_run(cycle):
    # After an engine restart: one more triggered update of each pipeline, to its end.
    event(cycle, "starting", "restart run: starting triggered update")
    update_id = start_update(cycle, "restart run")
    event(cycle, "started", f"restart run: started triggered update {update_id}")
    run_for(cycle, "restart run", update_id, UPDATE_CAP_SECONDS)
    changes_run(cycle, "restart run")
    silver_run(cycle, "restart run")


def count_compare(cycle):
    # Silver's tables: bronze holds change logs, several rows to a key.
    informix = CC.informix_counts(HOST)
    pipeline = {}
    target = SILVER["target"]
    for table in CC.TABLES:
        try:
            pipeline[table] = spark.sql(f"SELECT COUNT(*) c FROM {target}.`{table}`").first()["c"]
        except Exception:  # noqa: BLE001 - a missing target table counts as a difference
            pipeline[table] = None
    differing = [
        f"{t} {informix.get(t)} {pipeline.get(t)}"
        for t in CC.TABLES
        if informix.get(t) is None or informix.get(t) != pipeline.get(t)
    ]
    source = sum(v for v in informix.values() if v is not None)
    target = sum(v for v in pipeline.values() if v is not None)
    total = f"TOTAL {source} {target} {target - source:+d} {len(differing)} table(s) not matching"
    event(cycle, "counts", total + (f"; differing: {'; '.join(differing)}" if differing else ""))
    return total, not differing, differing


def data_compare(cycle):
    output = pathlib.Path(f"/tmp/informix-cycles/{RUN_ID}/c{cycle}")
    output.mkdir(parents=True, exist_ok=True)
    argv = sys.argv
    catalog, schema = SILVER["target"].split(".")
    sys.argv = [
        "compare_live_data_test_tool",
        "--output",
        str(output),
        "--catalog",
        catalog,
        "--schema",
        schema,
    ]
    try:
        CMP.main()
    finally:
        sys.argv = argv
    rows = json.loads((output / "comparison.json").read_text())
    # The dumps of every table, a cycle's worth each, on the driver's disk: kept, five
    # cycles of them filled it. The comparison is all the run reads of them.
    for path in output.iterdir():
        if path.is_dir():
            shutil.rmtree(path)
        elif path.name != "comparison.json":
            path.unlink()
    keys = (
        "missing_rows",
        "extra_rows",
        "mismatched_rows",
        "duplicate_source_keys",
        "duplicate_destination_keys",
    )
    totals = {k: sum(r.get(k, 0) for r in rows) for k in keys}
    bad = [r["table"] for r in rows if any(r.get(k, 0) for k in keys)]
    line = (
        f"data compare: {len(rows)} tables, source {sum(r['source_rows'] for r in rows)} rows, "
        f"destination {sum(r['destination_rows'] for r in rows)} rows, "
        + ", ".join(f"{k}={v}" for k, v in totals.items())
        + (f", tables with differences: {' '.join(bad)}" if bad else "")
    )
    event(cycle, "data", line)
    details = [
        {
            k: r.get(k)
            for k in ("table", "missing_key_examples", "extra_key_examples", "mismatch_examples")
        }
        for r in rows
        if r["table"] in bad
    ]
    return line, not bad, details


def compare_targets(cycle, label="comparing counts"):
    # The counts, then, where they match, the data: counts can match while rows differ, a
    # stall that held back only updates (2026-12-14). The count line, whether the counts
    # match, and the data compare's (line, clean, details) where it ran, else None.
    event(cycle, "counts", label)
    total, counts_ok, _ = count_compare(cycle)
    if not counts_ok:
        return total, False, None
    event(cycle, "data", "comparing data")
    return total, True, data_compare(cycle)


def differ(counts_ok, compared):
    # Whether the targets differ from the source, by compare_targets' answer.
    return not (counts_ok and compared and compared[1])


# COMMAND ----------
install_built_wheels()
if SMOKE:
    event(0, "smoke", f"SSM: {ssm('echo ok').strip()}")
    for each in (BRONZE, CHANGES, SILVER):
        state = pipeline_state(each)
        event(
            0,
            "smoke",
            f"pipeline {state.get('name')} {state.get('state')} "
            f"continuous={state['spec'].get('continuous')}",
        )
    event(
        0,
        "smoke",
        f"staging location {STAGING}: "
        + ("readable" if os.path.isdir(STAGING) else "not readable, the resume test would skip"),
    )
    samples, log = cdc_sessions()
    event(
        0,
        "smoke",
        f"CDC sessions: {[len(sample) for sample in samples]} in the two samples; "
        f"current log: {log}",
    )
    total, counts_ok, _ = count_compare(0)
    line, data_ok, _ = data_compare(0)
    event(
        0,
        "summary",
        f"smoke done: counts {'match' if counts_ok else 'differ'}, "
        f"data {'clean' if data_ok else 'differs'}",
    )
    dbutils.notebook.exit(
        json.dumps({"run_id": RUN_ID, "smoke": True, "counts": total, "data": line})
    )

# COMMAND ----------
summary = []
restarted = []
for cycle in range(1, CYCLES + 1):
    event(cycle, "cycle", f"cycle {cycle} of {CYCLES} starting")
    stop_all()
    workload_started = restart_container(cycle)
    final_id, final_cdc = pipeline_runs(cycle, workload_started)
    stop_all()
    first, counts_ok, compared = compare_targets(cycle)
    final, extra, stall, restart, stuck = first, False, None, False, None
    extra_id, stall_at, released_by = None, None, None
    if differ(counts_ok, compared):
        # A stall is met with the least that may release it (see the top); the pipelines
        # are stopped.
        stall = stall_check(cycle, final_id, final_cdc, "the final run")
        if stall:
            stall_at = "final run"
        found = f"counts differ: {first}" if compared is None else f"rows differ: {compared[0]}"
        event(cycle, "counts", found + "; one more triggered run")
        extra = True
        extra_id, cdc = extra_run(cycle)
        stop_all()
        final, counts_ok, compared = compare_targets(cycle, "comparing counts after the extra run")
        if not differ(counts_ok, compared) and stall:
            released_by = "the extra run"
        elif differ(counts_ok, compared):
            if not stall:
                stall = stall_check(cycle, extra_id, cdc)
                if stall:
                    stall_at = "extra run"
            if stall:
                nudge_log(cycle)
                extra_run(cycle, "no-op update run")
                stop_all()
                final, counts_ok, compared = compare_targets(
                    cycle, "comparing counts after the no-op update"
                )
                if not differ(counts_ok, compared):
                    released_by = f"a no-op update of {NUDGE_TABLE}"
                elif RESTART_ON_STALL:
                    restart = True
                    restarted.append(cycle)
                    restart_engine(cycle)
                    restart_run(cycle)
                    stop_all()
                    final, counts_ok, compared = compare_targets(
                        cycle, "comparing counts after the engine restart"
                    )
                    if not differ(counts_ok, compared):
                        released_by = "the engine restart"
    if compared is None:
        # Counts that differ: the data compare names the rows.
        event(cycle, "data", "comparing data")
        compared = data_compare(cycle)
    line, data_ok, details = compared
    if stall:
        details = [
            *details,
            {
                "cdc_stall": stall,
                "found_in": stall_at,
                "engine_restarted": restart,
                "released_by": released_by,
            },
        ]
    if not (counts_ok and data_ok) and not stall:
        # Tables bronze's last update ended where it started them while others read on
        # (see the top): the extra run's, else the cycle's last.
        stuck = stuck_reads(cycle, extra_id or latest_update())
    if stuck:
        details = [*details, {"stuck_reads": stuck}]
    resume = RESUME_RESULTS.get(cycle)
    if not (counts_ok and data_ok):
        verdict = "STUCK READS" if stuck else "MISMATCH"
    elif resume and resume.startswith("FAIL"):
        # The data is right, but the stopped snapshot was read again from its first row.
        verdict = "NO RESUME"
    else:
        verdict = "MATCH"
    message = (
        f"CYCLE {cycle} {verdict} | first count: {first}"
        + (" | extra triggered run, then" if extra else "")
        + (
            f" | CDC stall in the {stall_at}: "
            + (f"released by {released_by}" if released_by else "not released")
            + (" (engine restarted)" if restart else "")
            + ", then"
            if stall
            else ""
        )
        + (
            f" | stuck reads: {len(stuck['tables'])} table(s) ended bronze's last update where "
            f"it started them while {len(stuck['moved'])} read on to {stuck['moved_to']}"
            if stuck
            else ""
        )
        + f" | count compare: {final} | {line}"
        + (f" | resume: {resume}" if resume else "")
    )
    event(cycle, "result", message)
    save_result(cycle, verdict, first, extra, final, line, details)
    summary.append((cycle, verdict))
    if verdict != "MATCH" and STOP_ON_MISMATCH and cycle < CYCLES:
        event(
            cycle,
            "cancel",
            f"cycle {cycle} {verdict}: cancelling cycles {cycle + 1}-{CYCLES} so it can be "
            f"diagnosed; the container is not restarted and pipelines {PIPELINE_NAME}, "
            f"{CHANGES_PIPELINE_NAME} and {SILVER_PIPELINE_NAME} stay stopped"
            + (
                " (the engine was restarted for a CDC stall before the last compare)"
                if restart
                else ""
            )
            + f". The differing tables and key examples are in this cycle's row in "
            f"{RESULTS} (details); a NO RESUME cycle's resume event says what was found.",
        )
        break

mismatched = [c for c, v in summary if v != "MATCH"]
cancelled = len(summary) < CYCLES
event(
    0,
    "summary",
    (
        f"stopped after cycle {len(summary)} of {CYCLES} (not MATCH): "
        if cancelled
        else "all cycles done: "
    )
    + ", ".join(f"cycle {c} {v}" for c, v in summary)
    + (
        f"; cycles that did not end MATCH: {mismatched}"
        if mismatched
        else "; every cycle ended MATCH"
    )
    + (f"; engine restarted for a CDC stall in cycles {restarted}" if restarted else ""),
)
dbutils.notebook.exit(
    json.dumps(
        {
            "run_id": RUN_ID,
            "cycles": summary,
            "mismatched": mismatched,
            "engine_restarts": restarted,
            "cancelled_after": summary[-1][0] if cancelled else None,
        }
    )
)
