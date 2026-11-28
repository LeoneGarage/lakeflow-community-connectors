"""Tests of informix_bridge.py: the pure-Python SQLI/CDC bridge and its change reads."""

from __future__ import annotations

from informix_test_support import (
    InformixError,
    LakeflowContractCase,
    PurePythonInformixBridge,
)


class BridgeContractTests(LakeflowContractCase):
    """The contract suite's tests of bridge: run against the in-memory bridge."""

    def test_partial_preparation_reports_tables_left_enabled(self):
        class PartialTransport:
            def execute(self, sql, parameters=()):
                if "cdc_set_fullrowlogging" in sql:
                    return [{"status": 0 if parameters[0].endswith(".orders") else -1}]
                raise AssertionError(sql)

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.transport = PartialTransport()
        bridge.options = {}

        with self.assertRaisesRegex(InformixError, r"partially applied.*demo:app.orders"):
            bridge.prepare_initial_capture(["demo:app.orders", "demo:app.customers"])

    def test_snapshot_bridge_supports_positional_pagination(self):
        class SnapshotTransport:
            def __init__(self):
                self.sql = None

            def execute(self, sql, parameters=(), max_result_bytes=None):
                self.sql = sql
                return [{"event_time": "13:03:36"}]

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = SnapshotTransport()

        rows = bridge.snapshot_page(
            "demo.app.events", ["event_time"], ["event_time"], None, 2, skip=10000
        )

        self.assertEqual(rows, [{"event_time": "13:03:36"}])
        self.assertEqual(
            bridge.transport.sql,
            "SELECT {+FIRST_ROWS(2)} SKIP 10000 FIRST 2 event_time FROM demo:app.events "
            "ORDER BY event_time",
        )

    def test_snapshot_bridge_delimits_column_and_key_names_that_need_it(self):
        # "+" and "." pass validation but are not undelimited identifiers: sent bare,
        # "a.b" would read column b of a table a.
        class SnapshotTransport:
            def __init__(self):
                self.sql = None

            def execute(self, sql, parameters=(), max_result_bytes=None):
                self.sql = sql
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = SnapshotTransport()

        bridge.snapshot_page("demo.app.events", ["a.b", "c+d"], ["a.b"], [7], 2)

        self.assertEqual(
            bridge.transport.sql,
            'SELECT {+FIRST_ROWS(2)} FIRST 2 "a.b","c+d" FROM demo:app.events '
            'WHERE "a.b" >= ? AND (("a.b" > ?)) ORDER BY "a.b"',
        )

    def test_snapshot_bridge_reads_dotted_owner_via_quoted_identity(self):
        class SnapshotTransport:
            def __init__(self):
                self.sql = None

            def execute(self, sql, parameters=(), max_result_bytes=None):
                self.sql = sql
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = SnapshotTransport()

        bridge.snapshot_page('demo."jacqueline.clarke".orders', ["id"], ["id"], None, 5)

        self.assertEqual(
            bridge.transport.sql,
            'SELECT {+FIRST_ROWS(5)} FIRST 5 id FROM demo:"jacqueline.clarke".orders ORDER BY id',
        )

    def test_snapshot_bridge_delimits_special_character_identifiers(self):
        class SnapshotTransport:
            def __init__(self):
                self.sql = None

            def execute(self, sql, parameters=(), max_result_bytes=None):
                self.sql = sql
                return []

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = SnapshotTransport()

        bridge.snapshot_page("demo.HCF+gbc.a+b", ["event_time"], ["event_time"], None, 2)

        self.assertEqual(
            bridge.transport.sql,
            'SELECT {+FIRST_ROWS(2)} FIRST 2 event_time FROM demo:"HCF+gbc"."a+b" ORDER BY event_time',
        )

    def test_ansi_snapshot_rolls_back_after_query_failure(self):
        class FailingAnsiTransport:
            def __init__(self):
                self.commands = []

            def execute(self, sql, parameters=(), max_result_bytes=None):
                if "sysmaster:sysdatabases" in sql:
                    self.ansi_parameters = parameters
                    return [{"is_ansi": 1}]
                if "sysmaster:syslogs" in sql:
                    return [{"uniqid": 2, "used": 3}]
                if "FIRST_ROWS" in sql:
                    raise RuntimeError("snapshot failed")
                return []

            def execute_command(self, sql):
                self.commands.append(sql)

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {"database": "demo"}
        bridge.config = {"database": "demo"}
        bridge.transport = FailingAnsiTransport()

        with self.assertRaisesRegex(RuntimeError, "snapshot failed"):
            bridge.consistent_snapshot("demo.app.orders", ["id"], ["id"], 10, 100, 0)

        self.assertEqual(bridge.transport.ansi_parameters, ("demo",))
        self.assertEqual(
            bridge.transport.commands,
            ["COMMIT WORK", "SET ISOLATION TO REPEATABLE READ", "ROLLBACK WORK"],
        )
