"""Tests of informix_bridge.py: the pure-Python SQLI/CDC bridge and its change reads."""

from __future__ import annotations

import unittest
from unittest import mock

from informix_test_support import (
    InformixError,
    LakeflowContractCase,
    PurePythonInformixBridge,
    informix_module,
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


    def test_a_snapshot_whose_session_ended_on_its_setup_reads_nothing(self):
        # Informix can end a session on a statement it answered: the client then closes
        # without raising. After SET ISOLATION (ANSI) or BEGIN WORK, the snapshot read on a
        # session opened afresh, with neither: at the database's isolation, outside any
        # transaction.
        for ansi, ending in ((True, "SET ISOLATION TO REPEATABLE READ"), (False, "BEGIN WORK")):
            with self.subTest(ansi=ansi):

                class EndingTransport:
                    def __init__(self):
                        self.commands, self.queries = [], []
                        self.state = None

                    def execute(self, sql, parameters=(), max_result_bytes=None):
                        if "sysmaster:sysdatabases" in sql:
                            return [{"is_ansi": int(ansi)}]
                        self.queries.append(sql)
                        return []

                    def execute_command(self, sql):
                        self.commands.append(sql)
                        if sql == ending:
                            self.state = mock.Mock()
                            self.state.name = "POISONED"

                bridge = object.__new__(PurePythonInformixBridge)
                bridge.options = {"database": "demo"}
                bridge.config = {"database": "demo"}
                bridge.transport = EndingTransport()

                def ensure_connected(transport=bridge.transport):
                    # The connection made before the snapshot, not one after its session ended.
                    if transport.state is not None:
                        raise AssertionError("reconnected")

                bridge._ensure_connected = ensure_connected

                with self.assertRaises(informix_module.SqliTransportError):
                    bridge.consistent_snapshot("demo.app.orders", ["id"], ["id"], 10, 100, 0)
                self.assertEqual(bridge.transport.queries, [])


class _EntryPoint:
    # As importlib.metadata.EntryPoint: a name, the target it names, and load().
    def __init__(self, name, value, target):
        self.name, self.value, self._target = name, value, target

    def load(self):
        return self._target


class NamedPamProviderTests(unittest.TestCase):
    """authentication.provider names a PAM provider that an installed package registers."""

    BASE = {
        "hostname": "h",
        "user": "u",
        "password": "p",
        "server": "s",
        "database": "d",
        "authentication.mode": "pam",
    }

    def bridge(self, entries, **options):
        def entry_points(*, group):
            return entries if group == "lakeflow_informix.pam_providers" else []

        with mock.patch("importlib.metadata.entry_points", entry_points):
            return PurePythonInformixBridge({**self.BASE, **options})

    def test_the_named_provider_is_handed_only_what_a_pam_exchange_needs(self):
        made = []

        class Provider:
            def respond(self, style, challenge):
                return "answer"

        def factory(settings):
            made.append(settings)
            return Provider()

        bridge = self.bridge(
            [_EntryPoint("acme-otp", "acme:make", factory)],
            **{
                "authentication.provider": "acme-otp",
                "authentication.pam.echo.response": "e",
                "authentication.provider.option.OTP.Seed": "s",
                "lakebase.password": "lp",
                "transform.hash.key": "k",
            },
        )
        self.assertIsInstance(bridge.transport.authentication_provider, Provider)
        # Its own option by its name, lowercased as every option name is; no other secret.
        self.assertEqual(
            made, [{"username": "u", "password": "p", "pam.echo.response": "e", "otp.seed": "s"}]
        )

    def test_an_unknown_provider_fails_with_the_installed_names(self):
        installed = [_EntryPoint("b", "b:make", None), _EntryPoint("acme-otp", "a:make", None)]
        with self.assertRaisesRegex(
            InformixError,
            "'nope' is not an installed PAM provider; installed providers: acme-otp, b",
        ):
            self.bridge(installed, **{"authentication.provider": "nope"})
        with self.assertRaisesRegex(InformixError, "installed providers: none"):
            self.bridge([], **{"authentication.provider": "nope"})

    def test_a_name_two_packages_register_fails(self):
        provider = mock.Mock()
        # One package seen on two import paths registers one target: one provider.
        twice = [_EntryPoint("otp", "acme:make", lambda settings: provider)] * 2
        bridge = self.bridge(twice, **{"authentication.provider": "otp"})
        self.assertIs(bridge.transport.authentication_provider, provider)
        other = _EntryPoint("otp", "other:make", lambda settings: provider)
        with self.assertRaisesRegex(
            InformixError, "more than one installed package: acme:make, other:make"
        ):
            self.bridge([twice[0], other], **{"authentication.provider": "otp"})

    def test_a_provider_option_cannot_replace_a_login_setting(self):
        entries = [_EntryPoint("otp", "acme:make", lambda settings: mock.Mock())]
        for name in ("password", "username", "pam.echo.response", ""):
            option = {f"authentication.provider.option.{name}": "x"}
            with (
                self.subTest(name=name),
                self.assertRaisesRegex(ValueError, "needs a name of its own"),
            ):
                self.bridge(entries, **{"authentication.provider": "otp", **option})

    def test_a_factory_that_makes_no_responder_fails(self):
        with self.assertRaisesRegex(TypeError, "'otp' made a str, which has no respond"):
            self.bridge(
                [_EntryPoint("otp", "acme:make", lambda settings: "text")],
                **{"authentication.provider": "otp"},
            )

    def test_the_provider_factory_option_names_code_and_is_refused(self):
        # It imported any module:callable and handed it every option, secrets included.
        with self.assertRaisesRegex(
            ValueError, "'authentication.provider.factory' is not accepted"
        ):
            self.bridge([], **{"authentication.provider.factory": "os:getcwd"})
