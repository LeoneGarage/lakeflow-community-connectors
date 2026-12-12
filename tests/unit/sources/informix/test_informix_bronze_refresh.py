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
        return [
            body
            for method, path, body in self.calls
            if method == "POST" and path.endswith("/updates")
        ]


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


ALL = ["tw060_log", "tw201_log", "tw318_log"]


def refresh(state, tables=None, **more):
    """An update record: a full refresh of every table, or of ``tables``."""
    if tables is None:
        return {"state": state, "full_refresh": True, **more}
    return {"state": state, "full_refresh": False, "full_refresh_selection": tables, **more}


def triggered(state, tables=None):
    """An update record: a triggered update of every table, or of ``tables``."""
    update = {"state": state, "full_refresh": False}
    return {**update, "refresh_selection": tables} if tables else update


class CatchUpClient(FakeClient):
    """Adds the pipeline's updates, newest first, in pages, and its schema's tables."""

    def __init__(self, updates=(), page=100, **kwargs):
        super().__init__(tables=ALL, **kwargs)
        self.updates, self.page = list(updates), page

    def do(self, method, path, body=None, query=None):
        if path == "/api/2.1/unity-catalog/tables":
            self.calls.append((method, path, query))
            other = [{"name": "tw060_changes", "pipeline_id": "changes"}]
            return {"tables": [{"name": t, "pipeline_id": PIPELINE} for t in ALL] + other}
        if method == "GET" and path == f"/api/2.0/pipelines/{PIPELINE}/updates":
            self.calls.append((method, path, query))
            start = int(query.get("page_token") or 0)
            chunk = self.updates[start : start + self.page]
            more = start + self.page < len(self.updates)
            return {
                "updates": chunk,
                **({"next_page_token": str(start + self.page)} if more else {}),
            }
        return super().do(method, path, body)


def catch_up(client, tables, *extra):
    return run(client, tables, "--catch-up", *extra)


class CatchUpTests(unittest.TestCase):
    def test_no_interrupted_refresh_catches_up_every_table(self):
        client = CatchUpClient([triggered("COMPLETED"), refresh("COMPLETED")])
        code, out = catch_up(client, "true")
        self.assertEqual(code, 0, out)
        self.assertEqual(client.started(), [{}])
        self.assertIn("catch-up completed", out)

    def test_a_cancelled_whole_refresh_rerun_whole_catches_up_nothing(self):
        client = CatchUpClient([refresh("CANCELED"), triggered("COMPLETED")])
        code, out = catch_up(client, "true")
        self.assertEqual((code, client.started()), (0, []))
        self.assertIn("nothing to catch up", out)
        self.assertIn("tw060_log, tw201_log, tw318_log", out)

    def test_an_interrupted_table_this_run_refreshes_is_left_out(self):
        client = CatchUpClient([refresh("CANCELED", ["tw060_log"])])
        code, out = catch_up(client, "true")
        self.assertEqual(code, 0, out)
        self.assertEqual(client.started(), [{"refresh_selection": ["tw201_log", "tw318_log"]}])

    def test_an_interrupted_table_this_run_leaves_alone_still_catches_up(self):
        # Its catch-up is what finishes it: this run refreshes tw060 only.
        client = CatchUpClient([refresh("CANCELED")])
        code, out = catch_up(client, "tw060")
        self.assertEqual(code, 0, out)
        self.assertEqual(client.started(), [{"refresh_selection": ["tw201_log", "tw318_log"]}])

    def test_a_failed_refresh_counts_as_interrupted(self):
        client = CatchUpClient([refresh("FAILED", ["tw201_log"])])
        code, _ = catch_up(client, "tw201")
        self.assertEqual(client.started(), [{"refresh_selection": ["tw060_log", "tw318_log"]}])
        self.assertEqual(code, 0)

    def test_an_update_completed_since_finished_the_snapshot(self):
        for since in (triggered("COMPLETED"), triggered("COMPLETED", ["tw060_log"])):
            client = CatchUpClient([since, refresh("CANCELED", ["tw060_log"])])
            code, out = catch_up(client, "true")
            self.assertEqual((code, client.started()), (0, [{}]), out)

    def test_an_update_since_that_did_not_complete_or_ran_others_did_not(self):
        for since in (triggered("CANCELED"), triggered("FAILED"),
                      triggered("COMPLETED", ["tw201_log"])):  # fmt: skip
            client = CatchUpClient([since, refresh("CANCELED", ["tw060_log"])])
            code, out = catch_up(client, "true")
            self.assertEqual(code, 0, out)
            self.assertEqual(client.started(), [{"refresh_selection": ["tw201_log", "tw318_log"]}])

    def test_a_later_completed_refresh_supersedes_an_interrupted_one(self):
        client = CatchUpClient([refresh("COMPLETED", ["tw060_log"]), refresh("CANCELED")])
        code, out = catch_up(client, "true")
        self.assertEqual(code, 0, out)
        self.assertEqual(client.started(), [{"refresh_selection": ["tw060_log"]}])

    def test_validation_and_running_updates_are_not_refreshes(self):
        client = CatchUpClient([
            refresh("RUNNING"), refresh("CANCELED", validate_only=True), refresh("COMPLETED"),
        ])  # fmt: skip
        code, _ = catch_up(client, "true")
        self.assertEqual((code, client.started()), (0, [{}]))

    def test_an_interrupted_refresh_pages_back_is_found(self):
        updates = [triggered("CANCELED")] * 250 + [refresh("CANCELED", ["tw318_log"])]
        client = CatchUpClient(updates)
        code, _ = catch_up(client, "true")
        self.assertEqual(code, 0)
        self.assertEqual(client.started(), [{"refresh_selection": ["tw060_log", "tw201_log"]}])

    def test_the_search_stops_once_every_table_was_read_since(self):
        client = CatchUpClient([triggered("COMPLETED")] + [refresh("CANCELED")] * 300, page=10)
        catch_up(client, "true")
        lists = [c for c in client.calls if c[1].endswith("/updates") and c[0] == "GET"]
        self.assertEqual(len(lists), 1)

    def test_a_catch_up_that_does_not_complete_fails_the_task(self):
        client = CatchUpClient([], states=("RUNNING", "FAILED"))
        code, out = catch_up(client, "true")
        self.assertEqual(code, 1)
        self.assertIn("the catch-up u1 is FAILED", out)

    def test_an_unknown_table_starts_no_catch_up(self):
        client = CatchUpClient([])
        code, out = catch_up(client, "tw999")
        self.assertEqual((code, client.started()), (1, []))
        self.assertIn("refused", out)

    def test_a_dry_run_starts_no_catch_up(self):
        client = CatchUpClient([refresh("CANCELED", ["tw060_log"])])
        code, out = catch_up(client, "true", "--dry-run")
        self.assertEqual((code, client.started()), (0, []))
        self.assertIn("catch-up of tw201_log, tw318_log", out)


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

    def test_the_bronze_catch_up_runs_through_the_tool_on_the_same_tables(self):
        job = json.loads((_TOOLS / "cycles" / "informix_bronze_job.json").read_text())
        tasks = {task["task_key"]: task for task in job["tasks"]}
        catch_up = tasks["catch_up_bronze"]
        self.assertEqual(
            catch_up["depends_on"], [{"task_key": "is_full_refresh", "outcome": "true"}]
        )
        self.assertEqual(catch_up["environment_key"], "default")
        python = catch_up["spark_python_task"]
        refresh = tasks["bronze_full_refresh"]["spark_python_task"]
        self.assertEqual(python["python_file"], refresh["python_file"])
        self.assertEqual(python["parameters"], [*refresh["parameters"], "--catch-up"])
        # Best effort: the changes catch-up runs whatever became of it.
        self.assertEqual(tasks["catch_up_changes"]["run_if"], "ALL_DONE")


if __name__ == "__main__":
    unittest.main()
