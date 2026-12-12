"""pipeline_mode_test_tool: the bronze job's triggered or streaming mode.

A fake pipelines, workspace and Unity Catalog API stands in for the workspace: no network,
no Spark.
"""

from __future__ import annotations

import base64
import io
import json
import pathlib
import unittest
from contextlib import redirect_stdout
from unittest import mock

from cycles import pipeline_mode_test_tool as tool

_TOOLS = pathlib.Path(__file__).resolve().parent / "tools"
BRONZE, CHANGES, SILVER = "p-bronze", "p-changes", "p-silver"
IDS = [
    "--bronze-pipeline-id", BRONZE,
    "--changes-pipeline-id", CHANGES,
    "--silver-pipeline-id", SILVER,
]  # fmt: skip
SILVER_SQL = "/Workspace/Users/me/silver.sql"
# Silver reads tw060 by its key and tw900 without one.
SQL = """CREATE FLOW f AS AUTO CDC INTO tw060
FROM STREAM(${bronze_schema}.tw060_changes)
KEYS (id)
SEQUENCE BY s;
CREATE MATERIALIZED VIEW tw900 AS SELECT * FROM ${bronze_schema}.tw900_changes;
"""
EVERY_TABLE = ("tw060_log", "tw060_changes", "tw900_log", "tw900_changes")


def update(update_id, continuous, *states):
    return {"id": update_id, "continuous": continuous, "states": list(states)}


class FakeClient:
    """Three pipelines and the bronze schema. Each update's states run on one step per
    lookup of it."""

    def __init__(
        self,
        pipelines,
        start_states=("INITIALIZING", "RUNNING"),
        refuse_start=(),
        tables=EVERY_TABLE,
        pages=1,
        sql=SQL,
    ):
        self.pipelines = {
            pid: {"continuous": False, "update": None, **settings}
            for pid, settings in pipelines.items()
        }
        self.start_states = start_states
        self.refuse_start = set(refuse_start)
        self.tables, self.pages, self.sql = list(tables), pages, sql
        self.calls = []
        self.started = 0

    @staticmethod
    def _state(item):
        state = item["states"][0]
        if len(item["states"]) > 1:
            item["states"].pop(0)
        return state

    def do(self, method, path, query=None, body=None):
        self.calls.append((method, path, query or body))
        if path == "/api/2.0/workspace/export":
            assert query == {"path": "/Users/me/silver.sql", "format": "AUTO"}, query
            return {"content": base64.b64encode(self.sql.encode()).decode()}
        if path == "/api/2.1/unity-catalog/tables":
            assert (query["catalog_name"], query["schema_name"]) == ("members", "bronze")
            # Pages, the first empty, as Unity Catalog can return them.
            page = int(query.get("page_token") or 0)
            names = [] if page == 0 and self.pages > 1 else self.tables
            more = page + 1 < self.pages
            return {
                "tables": [{"name": name} for name in names] if page in (0, self.pages - 1) else [],
                **({"next_page_token": str(page + 1)} if more else {}),
            }
        parts = path.split("/")[4:]
        pipeline = self.pipelines[parts[0]]
        item = pipeline["update"]
        if method == "GET" and len(parts) == 1:
            latest = [{"update_id": item["id"], "state": self._state(item)}] if item else []
            spec = {
                "name": f"name-{parts[0]}",
                "catalog": "c",
                "continuous": pipeline["continuous"],
            }
            if parts[0] == CHANGES:
                spec["configuration"] = {
                    "bronze_schema": "members.bronze",
                    "changes.silver_sql": SILVER_SQL,
                    "changes.bronze_suffix": "_log",
                }
            return {"spec": spec, "latest_updates": latest}
        if method == "PUT":
            # The settings go back whole.
            assert body["catalog"] == "c" and body["name"] == f"name-{parts[0]}", body
            pipeline["continuous"] = body["continuous"]
            return {}
        if method == "GET" and parts[1] == "updates":
            assert item["id"] == parts[2]
            state = self._state(item)
            return {
                "update": {
                    "update_id": item["id"],
                    "state": state,
                    "config": {"continuous": item["continuous"]},
                }
            }
        if method == "POST" and parts[1:] == ["stop"]:
            item["states"] = ["STOPPING", "CANCELED"]
            return {}
        if method == "POST" and parts[1:] == ["updates"]:
            assert body == {}, body
            if item and item["states"][0] not in tool.FINAL_STATES:
                raise RuntimeError("an update is active")
            if parts[0] in self.refuse_start:
                # Started by the platform as the settings changed: the start is refused.
                pipeline["update"] = update("auto", pipeline["continuous"], "RUNNING")
                raise RuntimeError("an update is active")
            self.started += 1
            pipeline["update"] = update(
                f"u{self.started}", pipeline["continuous"], *self.start_states
            )
            return {"update_id": f"u{self.started}"}
        raise AssertionError(f"unexpected call {method} {path}")

    def posts(self, suffix):
        return [
            path.split("/")[4]
            for method, path, _ in self.calls
            if method == "POST" and path.endswith(suffix)
        ]

    def puts(self):
        return [
            (path.split("/")[4], body["continuous"])
            for method, path, body in self.calls
            if method == "PUT"
        ]

    def looked_up(self, path):
        return any(called == path for _, called, _ in self.calls)


def run(client, *argv):
    out, values = io.StringIO(), {}
    with mock.patch.object(tool.time, "sleep"), redirect_stdout(out):
        code = tool.main(list(argv), client=client, set_task_value=values.__setitem__)
    return code, out.getvalue(), values


def idle():
    return FakeClient({BRONZE: {}, CHANGES: {}, SILVER: {}})


class StopTests(unittest.TestCase):
    def test_streaming_pipelines_go_back_to_triggered_and_idle(self):
        client = FakeClient({
            BRONZE: {"continuous": True, "update": update("b1", True, "RUNNING")},
            CHANGES: {"continuous": True, "update": update("c1", True, "RUNNING")},
            SILVER: {"continuous": True, "update": update("s1", True, "RUNNING")},
        })  # fmt: skip
        code, out, _ = run(client, "--mode", "triggered", "--phase", "stop", *IDS)
        self.assertEqual(code, 0, out)
        self.assertEqual(client.puts(), [(BRONZE, False), (CHANGES, False), (SILVER, False)])
        self.assertEqual(client.posts("/stop"), [BRONZE, CHANGES, SILVER])
        self.assertTrue(all(not p["continuous"] for p in client.pipelines.values()))
        self.assertTrue(
            all(p["update"]["states"] == ["CANCELED"] for p in client.pipelines.values())
        )

    def test_a_streaming_run_stops_streaming_first_too(self):
        client = FakeClient({
            BRONZE: {"continuous": True, "update": update("b1", True, "RUNNING")},
            CHANGES: {}, SILVER: {},
        })  # fmt: skip
        code, out, _ = run(client, "--mode", "streaming", "--phase", "stop", *IDS)
        self.assertEqual(code, 0, out)
        self.assertEqual(client.puts(), [(BRONZE, False)])
        self.assertEqual(client.posts("/stop"), [BRONZE])

    def test_a_triggered_update_is_waited_for_not_stopped(self):
        client = FakeClient({
            BRONZE: {"update": update("b1", False, "RUNNING", "RUNNING", "RUNNING", "COMPLETED")},
            CHANGES: {}, SILVER: {"update": update("s0", False, "COMPLETED")},
        })  # fmt: skip
        code, out, _ = run(client, "--mode", "triggered", "--phase", "stop", *IDS)
        self.assertEqual(code, 0, out)
        self.assertEqual(client.puts(), [])
        self.assertEqual(client.posts("/stop"), [])
        self.assertEqual(client.pipelines[BRONZE]["update"]["states"], ["COMPLETED"])
        self.assertIn("waiting for triggered update b1", out)

    def test_a_continuous_update_left_by_a_changed_setting_is_stopped(self):
        # Set back to triggered by hand, its continuous update still running.
        client = FakeClient({BRONZE: {"update": update("b1", True, "RUNNING")}, CHANGES: {},
                             SILVER: {}})  # fmt: skip
        code, out, _ = run(client, "--mode", "triggered", "--phase", "stop", *IDS)
        self.assertEqual(code, 0, out)
        self.assertEqual(client.posts("/stop"), [BRONZE])

    def test_a_pipeline_that_never_goes_idle_fails_the_task(self):
        client = FakeClient({BRONZE: {"update": update("b1", False, "RUNNING")}, CHANGES: {},
                             SILVER: {}})  # fmt: skip
        with mock.patch.object(tool, "IDLE_WAIT_SECONDS", -1):
            code, out, values = run(client, "--mode", "triggered", "--phase", "stop", *IDS)
        self.assertEqual(code, 1)
        self.assertIn("still runs an update", out)
        self.assertEqual(values, {})


class RunTriggeredTests(unittest.TestCase):
    def test_triggered_mode_always_runs_the_triggered_updates(self):
        client = idle()
        code, out, values = run(client, "--mode", "triggered", "--phase", "stop", *IDS)
        self.assertEqual(code, 0, out)
        self.assertEqual(values, {"run_triggered": "true"})
        self.assertFalse(client.looked_up("/api/2.1/unity-catalog/tables"))

    def test_stopped_mode_stops_streaming_and_runs_nothing_else(self):
        client = FakeClient({
            BRONZE: {"continuous": True, "update": update("b1", True, "RUNNING")},
            CHANGES: {"continuous": True, "update": update("c1", True, "RUNNING")},
            SILVER: {},
        })  # fmt: skip
        code, out, values = run(
            client, "--mode", "stopped", "--phase", "stop", *IDS, "--full-refresh", "false"
        )
        self.assertEqual(code, 0, out)
        self.assertEqual(values, {"run_triggered": "false"})
        self.assertEqual(client.posts("/stop"), [BRONZE, CHANGES])
        self.assertTrue(all(not p["continuous"] for p in client.pipelines.values()))
        self.assertFalse(client.looked_up("/api/2.1/unity-catalog/tables"))
        self.assertIn("nothing else runs", out)

    def test_stopped_mode_with_a_full_refresh_is_refused_before_anything_changes(self):
        # Anything but false, as the job's is_full_refresh condition reads it.
        for value in ("true", "tw060", "False", ""):
            client = FakeClient({BRONZE: {"continuous": True,
                                          "update": update("b1", True, "RUNNING")},
                                 CHANGES: {}, SILVER: {}})  # fmt: skip
            code, out, values = run(
                client, "--mode", "stopped", "--phase", "stop", *IDS, "--full-refresh", value
            )
            self.assertEqual(code, 1, value)
            self.assertIn("refused: mode stopped runs nothing", out)
            self.assertEqual((client.calls, values), ([], {}))

    def test_streaming_starts_straight_away_when_every_table_exists(self):
        client = idle()
        code, out, values = run(client, "--mode", "streaming", "--phase", "stop", *IDS)
        self.assertEqual(code, 0, out)
        self.assertEqual(values, {"run_triggered": "false"})
        self.assertIn("streaming starts straight away", out)

    def test_a_missing_bronze_or_changes_table_runs_the_triggered_updates_first(self):
        for missing in ("tw060_log", "tw900_changes"):
            client = FakeClient(
                {BRONZE: {}, CHANGES: {}, SILVER: {}},
                tables=[t for t in EVERY_TABLE if t != missing],
            )
            code, out, values = run(client, "--mode", "streaming", "--phase", "stop", *IDS)
            self.assertEqual(code, 0, out)
            self.assertEqual(values, {"run_triggered": "true"}, missing)
            self.assertIn(f"members.bronze.{missing}", out)

    def test_a_first_run_with_no_tables_runs_the_triggered_updates_first(self):
        client = FakeClient({BRONZE: {}, CHANGES: {}, SILVER: {}}, tables=())
        code, out, values = run(client, "--mode", "streaming", "--phase", "stop", *IDS)
        self.assertEqual(code, 0, out)
        self.assertEqual(values, {"run_triggered": "true"})
        self.assertIn("4 table(s) the pipelines read don't exist yet", out)

    def test_every_page_of_the_schema_is_read(self):
        client = FakeClient({BRONZE: {}, CHANGES: {}, SILVER: {}}, pages=3)
        code, out, values = run(client, "--mode", "streaming", "--phase", "stop", *IDS)
        self.assertEqual(code, 0, out)
        self.assertEqual(values, {"run_triggered": "false"})

    def test_silver_sql_naming_no_table_fails_the_task(self):
        client = FakeClient({BRONZE: {}, CHANGES: {}, SILVER: {}}, sql="SELECT 1")
        code, out, values = run(client, "--mode", "streaming", "--phase", "stop", *IDS)
        self.assertEqual(code, 1)
        self.assertIn("names no table", out)
        self.assertEqual(values, {})


class StartTests(unittest.TestCase):
    def test_each_pipeline_is_set_continuous_and_started_bronze_first(self):
        client = idle()
        code, out, _ = run(client, "--mode", "streaming", "--phase", "start", *IDS)
        self.assertEqual(code, 0, out)
        self.assertEqual(client.puts(), [(BRONZE, True), (CHANGES, True), (SILVER, True)])
        self.assertEqual(client.posts("/updates"), [BRONZE, CHANGES, SILVER])
        self.assertTrue(
            all(
                p["update"]["continuous"] and p["update"]["states"] == ["RUNNING"]
                for p in client.pipelines.values()
            )
        )
        self.assertIn("every pipeline runs a continuous update", out)

    def test_a_continuous_update_already_running_is_kept(self):
        client = FakeClient({
            BRONZE: {"continuous": True, "update": update("b1", True, "RUNNING")},
            CHANGES: {}, SILVER: {},
        })  # fmt: skip
        code, out, _ = run(client, "--mode", "streaming", "--phase", "start", *IDS)
        self.assertEqual(code, 0, out)
        self.assertEqual(client.posts("/updates"), [CHANGES, SILVER])
        self.assertIn("continuous update b1 runs already", out)

    def test_an_update_the_platform_started_is_taken(self):
        client = FakeClient({BRONZE: {}, CHANGES: {}, SILVER: {}}, refuse_start=[CHANGES])
        code, out, _ = run(client, "--mode", "streaming", "--phase", "start", *IDS)
        self.assertEqual(code, 0, out)
        self.assertIn(f"name-{CHANGES}: update auto", out)

    def test_a_triggered_update_running_is_waited_for_then_streaming_starts(self):
        client = FakeClient({
            SILVER: {"update": update("s1", False, "RUNNING", "COMPLETED")},
            BRONZE: {}, CHANGES: {},
        })  # fmt: skip
        code, out, _ = run(client, "--mode", "streaming", "--phase", "start", *IDS)
        self.assertEqual(code, 0, out)
        self.assertEqual(client.posts("/updates"), [BRONZE, CHANGES, SILVER])

    def test_an_update_that_fails_before_running_fails_the_task(self):
        client = FakeClient(
            {BRONZE: {}, CHANGES: {}, SILVER: {}}, start_states=("INITIALIZING", "FAILED")
        )
        code, out, _ = run(client, "--mode", "streaming", "--phase", "start", *IDS)
        self.assertEqual(code, 1)
        self.assertIn("ended FAILED", out)

    def test_an_update_not_running_within_the_wait_fails_the_task(self):
        client = FakeClient({BRONZE: {}, CHANGES: {}, SILVER: {}}, start_states=("INITIALIZING",))
        with mock.patch.object(tool, "RUNNING_WAIT_SECONDS", -1):
            code, out, _ = run(client, "--mode", "streaming", "--phase", "start", *IDS)
        self.assertEqual(code, 1)
        self.assertIn("not RUNNING after", out)


class ArgumentTests(unittest.TestCase):
    def test_a_mode_the_job_condition_would_not_match_is_refused(self):
        for mode in ("Streaming", "continuous", "", " streaming", "Stopped", "stop"):
            client = idle()
            code, out, values = run(client, "--mode", mode, "--phase", "stop", *IDS)
            self.assertEqual(code, 1, mode)
            self.assertIn("refused", out)
            self.assertEqual((client.calls, values), ([], {}))

    def test_start_in_triggered_or_stopped_mode_is_refused(self):
        for mode in ("triggered", "stopped"):
            client = idle()
            code, out, _ = run(client, "--mode", mode, "--phase", "start", *IDS)
            self.assertEqual(code, 1, mode)
            self.assertEqual(client.calls, [])

    def test_a_dry_run_changes_nothing(self):
        for phase, mode, pipelines in (
            ("stop", "streaming", {BRONZE: {"continuous": True,
                                            "update": update("b1", True, "RUNNING")}}),
            ("start", "streaming", {BRONZE: {}}),
        ):  # fmt: skip
            client = FakeClient({**{CHANGES: {}, SILVER: {}}, **pipelines})
            code, out, values = run(client, "--mode", mode, "--phase", phase, *IDS, "--dry-run")
            self.assertEqual(code, 0, out)
            self.assertEqual([c for c in client.calls if c[0] != "GET"], [])
            self.assertEqual(values, {})
            self.assertIn("dry run: nothing changed", out)


class JobTests(unittest.TestCase):
    def setUp(self):
        job = json.loads((_TOOLS / "cycles" / "informix_bronze_job.json").read_text())
        self.job = job
        self.tasks = {task["task_key"]: task for task in job["tasks"]}

    def condition(self, key):
        condition = self.tasks[key]["condition_task"]
        return tuple(condition[k] for k in ("op", "left", "right"))

    def test_the_mode_parameter_defaults_to_triggered(self):
        self.assertIn({"name": "mode", "default": "triggered"}, self.job["parameters"])

    def test_every_run_stops_streaming_before_anything_else(self):
        self.assertNotIn("depends_on", self.tasks["stop_streaming"])
        self.assertEqual(
            self.tasks["is_full_refresh"]["depends_on"], [{"task_key": "stop_streaming"}]
        )
        roots = [key for key, task in self.tasks.items() if not task.get("depends_on")]
        self.assertEqual(roots, ["stop_streaming"])

    def test_triggered_updates_run_when_the_stop_says_so_without_a_full_refresh(self):
        self.assertEqual(
            self.tasks["is_triggered"]["depends_on"],
            [{"task_key": "is_full_refresh", "outcome": "false"}],
        )
        self.assertEqual(
            self.condition("is_triggered"),
            ("EQUAL_TO", f"{{{{tasks.stop_streaming.values.{tool.TASK_VALUE}}}}}", "true"),
        )
        self.assertEqual(
            self.tasks["bronze_update"]["depends_on"],
            [{"task_key": "is_triggered", "outcome": "true"}],
        )

    def test_streaming_starts_after_whichever_path_ran_in_streaming_mode_only(self):
        # Straight after the stop, after the triggered updates, or after the full refresh's
        # silver update. An excluded dependency excludes a task under the default run_if
        # (seen live 2026-12-12), so one dependency met is enough.
        self.assertEqual(
            self.tasks["is_streaming"]["depends_on"],
            [
                {"task_key": "is_triggered", "outcome": "false"},
                {"task_key": "silver_update"},
                {"task_key": "silver_after_refresh"},
            ],
        )
        self.assertEqual(self.tasks["is_streaming"]["run_if"], "AT_LEAST_ONE_SUCCESS")
        self.assertEqual(
            self.condition("is_streaming"), ("EQUAL_TO", "{{job.parameters.mode}}", "streaming")
        )
        self.assertEqual(
            self.tasks["start_streaming"]["depends_on"],
            [{"task_key": "is_streaming", "outcome": "true"}],
        )

    def test_both_mode_tasks_run_the_tool_on_the_job_pipelines(self):
        pipelines = {
            flag: self.tasks[key]["pipeline_task"]["pipeline_id"]
            for flag, key in (
                ("--bronze-pipeline-id", "bronze_update"),
                ("--changes-pipeline-id", "changes_update"),
                ("--silver-pipeline-id", "silver_update"),
            )
        }
        for key, phase in (("stop_streaming", "stop"), ("start_streaming", "start")):
            task = self.tasks[key]
            self.assertEqual(task["environment_key"], "default")
            python = task["spark_python_task"]
            self.assertTrue(python["python_file"].endswith("cycles/pipeline_mode_test_tool.py"))
            args = python["parameters"]
            self.assertEqual(args[args.index("--mode") + 1], "{{job.parameters.mode}}")
            self.assertEqual(args[args.index("--phase") + 1], phase)
            for flag, pipeline in pipelines.items():
                self.assertEqual(args[args.index(flag) + 1], pipeline)
        # The stop refuses stopped mode with a full refresh, reading the same value.
        stop = self.tasks["stop_streaming"]["spark_python_task"]["parameters"]
        self.assertEqual(
            stop[stop.index("--full-refresh") + 1],
            self.condition("is_full_refresh")[1],
        )


if __name__ == "__main__":
    unittest.main()
