"""bronze_refresh_test_tool: the bronze job's full refresh, of every table or selected ones.

A fake API client stands in for the workspace: no network, no Spark.
"""

from __future__ import annotations

import io
import json
import pathlib
import unittest
from contextlib import redirect_stdout
from unittest import mock

from cycles import bronze_refresh_test_tool as tool

_TOOLS = pathlib.Path(__file__).resolve().parent / "tools"
PIPELINE = "0c24c9ad-ed73-4c9c-9c05-69be12d61aff"


class FakeClient:
    def __init__(self, tables=("tw060_log", "tw201_log"), states=("RUNNING", "COMPLETED")):
        self.tables = set(tables)
        self.states = list(states)
        self.calls = []

    def do(self, method, path, body=None):
        self.calls.append((method, path, body))
        if path == f"/api/2.0/pipelines/{PIPELINE}":
            return {"spec": {"name": "informix-pipeline", "catalog": "members", "schema": "b"}}
        if path.startswith("/api/2.1/unity-catalog/tables/"):
            name = path.rsplit("/", 1)[1]
            if name.split(".")[-1] not in self.tables:
                raise RuntimeError(f"TABLE_DOES_NOT_EXIST: {name}")
            return {"full_name": name, "pipeline_id": PIPELINE}
        if method == "POST" and path.endswith("/updates"):
            return {"update_id": "u1"}
        if path.endswith("/updates/u1"):
            return {"update": {"state": self.states.pop(0)}}
        if path.endswith("/stop"):
            return {}
        raise AssertionError(f"unexpected call {method} {path}")

    def started(self):
        return [body for method, path, body in self.calls if path.endswith("/updates")]


def run(client, tables, *extra):
    out = io.StringIO()
    with redirect_stdout(out), mock.patch.object(tool, "POLL_SECONDS", 0):
        code = tool.main(["--pipeline-id", PIPELINE, "--tables", tables, *extra], client)
    return code, out.getvalue()


class SelectionTests(unittest.TestCase):
    def test_true_or_all_is_every_table(self):
        self.assertIsNone(tool.selection("true", "_log"))
        self.assertIsNone(tool.selection(" ALL ", "_log"))

    def test_names_are_bronze_tables_in_order_once(self):
        self.assertEqual(
            tool.selection("tw318, TW060_log whics.tw318\n`tw201`", "_log"),
            ["tw318_log", "tw060_log", "tw201_log"],
        )

    def test_false_empty_and_mixed_values_are_refused(self):
        for value in ("false", "", " , ", "true,tw318", "tw318 false"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                tool.selection(value, "_log")


class MainTests(unittest.TestCase):
    def test_true_fully_refreshes_the_whole_pipeline(self):
        client = FakeClient()
        code, out = run(client, "true")
        self.assertEqual(code, 0)
        self.assertEqual(client.started(), [{"full_refresh": True}])
        self.assertIn("full refresh completed", out)

    def test_selected_tables_only_are_fully_refreshed(self):
        client = FakeClient()
        code, _ = run(client, "tw060,tw201")
        self.assertEqual(code, 0)
        self.assertEqual(client.started(), [{"full_refresh_selection": ["tw060_log", "tw201_log"]}])

    def test_an_unknown_table_starts_nothing(self):
        client = FakeClient()
        code, out = run(client, "tw060,tw999")
        self.assertEqual(code, 1)
        self.assertEqual(client.started(), [])
        self.assertIn("members.b.tw999_log", out)

    def test_a_table_of_another_pipeline_starts_nothing(self):
        client = FakeClient()
        original = client.do

        def other(method, path, body=None):
            got = original(method, path, body)
            if path.startswith("/api/2.1/unity-catalog/tables/"):
                got = {**got, "pipeline_id": "another"}
            return got

        client.do = other
        code, out = run(client, "tw060")
        self.assertEqual((code, client.started()), (1, []))
        self.assertIn("not a table of pipeline", out)

    def test_a_failed_refresh_fails_the_task(self):
        client = FakeClient(states=("RUNNING", "FAILED"))
        code, out = run(client, "tw060")
        self.assertEqual(code, 1)
        self.assertIn("is FAILED", out)

    def test_a_dry_run_starts_nothing(self):
        client = FakeClient()
        code, out = run(client, "tw060", "--dry-run")
        self.assertEqual((code, client.started()), (0, []))
        self.assertIn("full refresh of tw060_log", out)

    def test_a_cancelled_run_stops_the_update(self):
        client = FakeClient()
        with (
            mock.patch.object(tool, "wait", side_effect=KeyboardInterrupt),
            self.assertRaises(KeyboardInterrupt),
        ):
            run(client, "tw060")
        self.assertIn(("POST", f"/api/2.0/pipelines/{PIPELINE}/stop", None), client.calls)

    def test_a_lookup_that_keeps_failing_leaves_the_update_running(self):
        client = FakeClient()
        with (
            mock.patch.object(tool, "wait", side_effect=RuntimeError("503")),
            self.assertRaises(RuntimeError),
        ):
            run(client, "tw060")
        self.assertFalse([call for call in client.calls if call[1].endswith("/stop")])


class JobTests(unittest.TestCase):
    def test_the_bronze_job_runs_the_full_refresh_through_the_tool(self):
        job = json.loads((_TOOLS / "cycles" / "informix_bronze_job.json").read_text())
        tasks = {task["task_key"]: task for task in job["tasks"]}
        condition = tasks["is_full_refresh"]["condition_task"]
        # Anything but false takes the refresh path; the tool refuses a value it can't use.
        self.assertEqual(
            (condition["op"], condition["left"], condition["right"]),
            ("NOT_EQUAL", "{{job.parameters.full_refresh}}", "false"),
        )
        task = tasks["bronze_full_refresh"]["spark_python_task"]
        self.assertTrue(task["python_file"].endswith("cycles/bronze_refresh_test_tool.py"))
        parameters = task["parameters"]
        self.assertEqual(
            parameters[parameters.index("--tables") + 1], "{{job.parameters.full_refresh}}"
        )
        self.assertEqual(tasks["bronze_full_refresh"]["environment_key"], "default")
        self.assertEqual([env["environment_key"] for env in job["environments"]], ["default"])


if __name__ == "__main__":
    unittest.main()
