"""Tests of lakebase_state_store.py.

The Lakebase state store: its connection, connection slots and their wait queue.
"""

from __future__ import annotations

import importlib
import logging
import sys
import types
from unittest import mock

from informix_test_support import (
    LakeflowContractCase,
    _BlockImport,
    informix_module,
    informix_modules,
)


class LakebaseStateStoreContractTests(LakeflowContractCase):
    """The contract suite's tests of lakebase_state_store: run against the in-memory bridge."""

    def test_missing_lakebase_password_fails_at_construction(self):
        # State access has no fallback credential, so this must fail while the
        # pipeline is being set up rather than on the first microbatch that needs
        # state -- by which point the update is already running.
        with self.assertRaisesRegex(ValueError, "Missing required Informix option: lakebase"):
            self.connector(**{"lakebase.password": ""})

    def test_blank_lakebase_password_is_not_accepted_as_a_password(self):
        with self.assertRaisesRegex(ValueError, "Missing required Informix option: lakebase"):
            self.connector(**{"lakebase.password": "   "})

    def test_state_role_is_not_configurable_from_connection_options(self):
        # The role name is fixed: every pipeline sharing an endpoint must agree on
        # which role owns the state tables, so an option could only misconfigure it.
        connector = self.connector(**{"lakebase.user_id": "someone-else"})

        state = informix_module.LakebaseState(connector.options, "identity")

        self.assertEqual(state._user_id, "informix_state_user")

    def test_generated_source_resolves_module_globals_from_inside_the_wrapper(self):
        """The merged bundle must reach its module-level names at call time.

        ``merge_python_source`` nests this whole module inside
        ``register_lakeflow_source``, which demotes every module global to a local
        of that function. Two things broke in production because of it: a helper
        that rebound a global with ``global`` raised ``NameError`` (the ``global``
        declaration addresses real module globals, which the merge never assigns),
        and ``sys.modules[__name__]`` could not serve as a fallback namespace for
        the inlined Lakebase functions because they are locals too, not module
        attributes. Registering the source does not catch either -- both only fire
        when a method actually runs -- so this test calls through to them.
        """

        generated = importlib.import_module(
            "databricks.labs.community_connector.sources.informix."
            "_generated_informix_python_source"
        )

        # Recover the wrapper's namespace: the definitions live in its frame, so
        # there is no other way to assert on them as the merged code sees them.
        namespace = {}

        def capture(frame, event, _arg):
            if frame.f_code.co_name != "register_lakeflow_source":
                return None
            if event == "call":
                return capture
            if event == "return":
                namespace.update(frame.f_locals)
            return None

        spark = types.SimpleNamespace(dataSource=mock.Mock())
        sys.settrace(capture)
        try:
            generated.register_lakeflow_source(spark)
        finally:
            sys.settrace(None)
        self.assertTrue(namespace, "did not capture the wrapper's namespace")

        # Every Lakebase symbol the connector calls must be inlined and bound.
        for name in (
            "LakebaseState",
            "acquire_slot",
            "heartbeat_slot",
            "release_slot",
            "seed_slots",
            "publish_backlog_hint",
            "read_backlog_hints",
            "publish_connection_limit",
            "publish_state_record",
            "read_state_record",
        ):
            self.assertIn(name, namespace, f"{name} is unreachable in the merged bundle")

        # The lock helper is the exact call that raised NameError. It must return a
        # usable lock, and the same one every time, or the waiter caches it guards
        # would not actually be serialised.
        lock = namespace["_lakebase_waiter_lock"]()
        self.assertIs(lock, namespace["_lakebase_waiter_lock"]())
        with lock:
            pass

        # Drive the full waiter path that failed in the pipeline. It is advisory and
        # swallows everything, so assert on the swallowed exception: a NameError
        # here is the regression, while a credentials error means the code ran.
        swallowed = []

        class Collect(logging.Handler):
            def emit(self, record):
                if record.exc_info:
                    swallowed.append(record.exc_info[0])

        handler = Collect()
        logger = logging.getLogger(informix_modules.LOGGER)
        root = logging.getLogger()
        for target in (logger, root):
            target.addHandler(handler)
            self.addCleanup(target.removeHandler, handler)
        previous = root.level
        root.setLevel(logging.DEBUG)
        self.addCleanup(root.setLevel, previous)

        bridge = namespace["PurePythonInformixBridge"]
        # Force the credential resolver down its fast fail-open branch. Without a
        # workspace host/token the connector falls back to constructing a real
        # ``databricks.sdk.WorkspaceClient``, which — when the SDK happens to be
        # installed — blocks for minutes on network host-metadata resolution with
        # retry/backoff before the advisory path finally swallows the error. The
        # SDK is absent on CI (it is not in ``requirements/sources.txt``), so there
        # the lazy import already raises ``ImportError`` instantly; block it here
        # too so the test is fast and deterministic in either environment. This is
        # exactly the path the assertions below verify: the code runs far enough to
        # resolve its module globals, then fails on credentials rather than a
        # ``NameError``.
        blocker = _BlockImport("databricks.sdk")
        # A finder is only consulted for modules not already in sys.modules, so
        # evict any cached databricks.sdk* first, then restore them afterward.
        cached_sdk = {
            name: module
            for name, module in list(sys.modules.items())
            if name == "databricks.sdk" or name.startswith("databricks.sdk.")
        }
        for name in cached_sdk:
            del sys.modules[name]
        sys.meta_path.insert(0, blocker)
        try:
            hint = bridge._read_connection_backlog_hint_at(
                {"hostname": "informix.example", "port": "9089", "server": "ol_informix"}
            )
        finally:
            sys.meta_path.remove(blocker)
            sys.modules.update(cached_sdk)

        self.assertIsNone(hint)
        self.assertNotIn(NameError, swallowed)
