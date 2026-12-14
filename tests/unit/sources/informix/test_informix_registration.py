"""Tests of informix_registration.py.

Pipeline registration: reader hooks, replay ranges and the driver's captured context.
"""

from __future__ import annotations

import errno
import glob
import importlib
import json
import os
import pickle
import shutil
import tempfile
import threading
import types
import uuid
from unittest import mock

from informix_test_support import (
    ConnectionCapacityUnavailable,
    FakeBridge,
    InformixError,
    LakeflowContractCase,
    LogRetentionError,
    PurePythonInformixBridge,
    SharedStateAccessUnavailable,
    Table,
    UnsupportedChangeError,
    _informix_available_now_base,
    _schema_fingerprint,
    _sleeps_of_this_thread,
    _stream_offset,
    _table,
    informix_module,
    informix_modules,
)


class RegistrationContractTests(LakeflowContractCase):
    """The contract suite's tests of registration: run against the in-memory bridge."""

    def test_a_connector_with_no_registration_resumes_under_its_checkpoints_scope(self):
        # Used outside a pipeline, a connector has no registration scope. A few steps of a
        # read fell back to the checkpoint's, and the ones before them failed the read with
        # 168. The whole read runs under the checkpoint's scope; with none to resume, the
        # read still fails.
        bridge = FakeBridge()
        _, offset = self.connector(bridge).read_table("app.orders", {}, {})
        self.assertEqual(offset["phase"], "stream")
        resumed = self.connector(bridge)
        resumed._registration_scope = None
        bridge.now = 110
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 101},
            {"op": "INSERT", "tx_id": 7, "lsn": 102, "row": {"id": 9, "value": "i"}},
            {"op": "COMMIT", "tx_id": 7, "lsn": 103},
        ]

        rows, end = resumed.read_table("app.orders", offset, {})

        self.assertEqual([row["id"] for row in rows], [9])
        self.assertEqual(end["pipeline_scope"], offset["pipeline_scope"])
        fresh = self.connector(bridge)
        fresh._registration_scope = None
        with self.assertRaisesRegex(InformixError, "no registration or checkpoint scope"):
            fresh.read_table("app.orders", {}, {})

    def test_a_connector_with_no_registration_replays_a_first_batch_under_its_ends_scope(self):
        # A replayed first batch has no checkpoint to take a scope from, only the end Spark
        # logged: the simple reader's replay, and the partitioned reader's re-plan of a
        # first batch, failed with 168 outside a pipeline.
        bridge = FakeBridge()
        _, end = self.connector(bridge).read_table("app.orders", {}, {})
        replaying = self.connector(bridge)
        replaying._registration_scope = None
        options = {}
        replayed = list(
            informix_module._replay_between_offsets(
                {},
                end,
                lambda offset: replaying.read_table("app.orders", offset, options),
                options,
                replaying.options,
            )
        )
        self.assertEqual(sorted(row["id"] for row in replayed), [1, 2])
        self.assertEqual(replaying._registration_scope, end["pipeline_scope"])

        source = self.connector(bridge, registration_scope="partitioned")
        logged = source.latest_offset("app.orders", {}, {})
        replanning = self.connector(bridge)
        replanning._registration_scope = None
        replanning.get_partitions("app.orders", {}, {}, logged)
        self.assertEqual(replanning._registration_scope, logged["pipeline_scope"])

    def test_a_replayed_first_batch_from_a_retry_count_takes_its_ends_scope(self):
        # A first batch that began from an offset of advisory fields alone (a retry count)
        # has a start, but no scope in it: the fallback to the end's never ran, and the
        # replay failed with 168 outside a pipeline.
        bridge = FakeBridge()
        _, end = self.connector(bridge).read_table("app.orders", {}, {})
        replaying = self.connector(bridge)
        replaying._registration_scope = None
        options = {}
        replayed = list(
            informix_module._replay_between_offsets(
                {"schema_node_fallback_retry_count": 1},
                end,
                lambda offset: replaying.read_table("app.orders", offset, options),
                options,
                replaying.options,
            )
        )
        self.assertEqual(sorted(row["id"] for row in replayed), [1, 2])
        self.assertEqual(replaying._registration_scope, end["pipeline_scope"])

    def test_a_registration_outside_a_pipeline_is_a_run_of_its_own(self):
        # Outside a pipeline the scope stayed the first registration's: a second
        # registration and availableNow run on the driver took its frozen trigger boundary
        # and its snapshot. A pipeline's update still decides, gathered once.
        import databricks.labs.community_connector.sources.informix as package

        context = informix_module._INFORMIX_REGISTRATION_CONTEXT
        self.addCleanup(context.update, dict(context))
        outside = mock.Mock()
        outside.conf.get.side_effect = Exception(
            "[CONFIG_NOT_AVAILABLE.WITHOUT_SUGGESTION] spark.pipelines.pipelineId"
        )
        pipeline = mock.Mock()
        pipeline.conf.get.side_effect = lambda name, default=None: {
            "spark.pipelines.pipelineId": "11111111-1111-1111-1111-111111111111",
            "spark.pipelines.updateId": "22222222-2222-2222-2222-222222222222",
        }.get(name, default)
        context.update({"scope": None, "request": None, "reset_at": None})
        with mock.patch.object(informix_module, "capture_workspace_credentials"):
            scopes = []
            for session in (outside, outside, pipeline, pipeline):
                with mock.patch.object(package, "_active_spark_session", return_value=session):
                    state = package._pickled_source(package.InformixDataSource)[1][0]
                scopes.append(state["scope"])
            # A connector pickled for a worker, with no session, keeps the one minted.
            self.assertEqual(informix_module._driver_registration(None)["scope"], scopes[-1])
        self.assertNotEqual(scopes[0], scopes[1])
        self.assertEqual(scopes[2], scopes[3])
        self.assertEqual(
            scopes[2],
            "11111111-1111-1111-1111-111111111111_@_22222222-2222-2222-2222-222222222222",
        )

    def test_an_expired_copys_replayed_batch_lands_on_its_end_cursor_or_not(self):
        # auto_snapshot, a copy's batch replayed once the log no longer holds its start or
        # its end: one ending mid-copy, or the one finishing the copy, drained the whole copy
        # in one replay, and past 64 chunk fetches failed for good (239). The next batch
        # resnapshots from that end either way.
        options = {"snapshot.mode": "auto_snapshot", "snapshot.page.size": "1"}
        bridge = FakeBridge()
        bridge.rows = [{"id": number, "value": str(number)} for number in range(1, 67)]
        bridge.minimum = 0
        forward = self.connector(bridge, registration_scope="copying")
        offsets, offset = [], {}
        for batch in range(68):
            bridge.now = 100 + batch
            _, offset = forward.read_table("app.orders", offset, dict(options))
            offsets.append(offset)
        finished = next(at for at, end in enumerate(offsets) if "incremental" not in end)
        self.assertGreater(finished, 64)
        bridge.minimum = 1000
        bridge.now = 1100
        for start, end in ((offsets[63], offsets[64]), (offsets[finished - 1], offsets[finished])):
            with self.subTest(copy_left="incremental" in end):
                replaying = self.connector(bridge, registration_scope="replaying")
                replay_options = dict(options)
                replayed = list(
                    informix_module._replay_between_offsets(
                        start,
                        end,
                        lambda at, reader=replaying: reader.read_table(
                            "app.orders", at, replay_options
                        ),
                        replay_options,
                        replaying.options,
                    )
                )
                self.assertEqual(replayed, [])
                # Read on from that end, it takes the snapshot again.
                rows, _ = replaying.read_table("app.orders", end, dict(options))
                self.assertTrue(list(rows))

    def test_a_replay_takes_a_blank_connection_wait_as_unset(self):
        # A simple reader's options come from the read as given, where a form leaves a field
        # nobody filled in as "". The replay read the wait itself, float(""), and failed
        # where every other read takes the value as unset (_options_set).
        end = {"phase": "stream", "commit_lsn": "110", "begin_lsn": "110", "tx_id": None}
        start = {"phase": "stream", "commit_lsn": "100", "begin_lsn": "100", "tx_id": None}
        for options, connector_options in (
            ({"connection.wait.timeout.seconds": ""}, {}),
            ({"connection.wait.timeout.seconds": ""}, {"connection.wait.timeout.seconds": ""}),
            ({}, {"connection.wait.timeout.seconds": ""}),
        ):
            with self.subTest(options=options, connector_options=connector_options):
                records = informix_module._replay_between_offsets(
                    start, end, lambda _start: ([], dict(end)), dict(options), connector_options
                )

                self.assertEqual(list(records), [])

    def test_invalid_consistent_snapshot_results_are_not_published(self):
        cases = (
            ("invalid-lsn", lambda bridge: ("invalid", list(bridge.rows)), {}, "snapshot LSN"),
            ("old-lsn", lambda bridge: (bridge.now - 1, list(bridge.rows)), {}, "precedes"),
            (
                "future-lsn",
                lambda bridge: (bridge.now + 1, list(bridge.rows)),
                {},
                "exceeds current",
            ),
            (
                "too-many-rows",
                lambda bridge: (bridge.now, list(bridge.rows)),
                {"snapshot.max.rows": "1"},
                "snapshot.max.rows",
            ),
            (
                "wrong-shape",
                lambda bridge: (bridge.now, [{"id": 1}]),
                {},
                "exactly match",
            ),
            (
                "too-many-bytes",
                lambda bridge: (bridge.now, list(bridge.rows)),
                {"snapshot.max.bytes": "1"},
                "snapshot.max.bytes",
            ),
        )
        for label, result, options, message in cases:
            with self.subTest(label=label):
                bridge = FakeBridge()
                bridge.consistent_snapshot = lambda *args, _bridge=bridge, **kwargs: result(_bridge)
                connector = self.connector(bridge, registration_scope=label)

                with self.assertRaisesRegex(InformixError, message):
                    connector.read_table("app.orders", {}, options)

                table = Table.parse(bridge.tables[0], "demo")
                schema_id = connector._snapshot_schema_ids[
                    (connector._pipeline_scope(), table.identity)
                ]
                self.assertIsNone(
                    connector._read_immutable_head(
                        connector._immutable_namespace(
                            table,
                            "snapshots",
                            connector._pipeline_scope(),
                            schema_id,
                        )
                    )
                )

    def test_snapshot_materialization_failure_is_not_published(self):
        bridge = FakeBridge()
        bridge.tables[0]["columns"].append(
            {
                "name": "amount",
                "type_name": "DECIMAL",
                "nullable": True,
                "precision": 5,
                "scale": 0xFF,
            }
        )
        for row in bridge.rows:
            row["amount"] = object()
        connector = self.connector(bridge, registration_scope="bad-materialization")

        with self.assertRaisesRegex(InformixError, "is not a valid decimal"):
            connector.read_table("app.orders", {}, {})

        table = Table.parse(bridge.tables[0], "demo")
        schema_id = connector._snapshot_schema_ids[(connector._pipeline_scope(), table.identity)]
        self.assertIsNone(
            connector._read_immutable_head(
                connector._immutable_namespace(
                    table,
                    "snapshots",
                    connector._pipeline_scope(),
                    schema_id,
                )
            )
        )

    def test_snapshot_rejects_values_that_cannot_be_staged_safely(self):
        bridge = FakeBridge()
        bridge.rows[0]["id"] = object()
        connector = self.connector(bridge, registration_scope="bad-spark-type")

        with self.assertRaisesRegex(InformixError, "cannot be staged safely"):
            connector.read_table("app.orders", {}, {})

        table = Table.parse(bridge.tables[0], "demo")
        schema_id = connector._snapshot_schema_ids[(connector._pipeline_scope(), table.identity)]
        self.assertIsNone(
            connector._read_immutable_head(
                connector._immutable_namespace(
                    table,
                    "snapshots",
                    connector._pipeline_scope(),
                    schema_id,
                )
            )
        )

    def test_shaped_snapshot_memory_is_included_in_byte_limit(self):
        bridge = FakeBridge()
        connector = self.connector(bridge, registration_scope="shaped-byte-limit")
        raw_size = informix_module._deep_size(bridge.rows)

        with self.assertRaisesRegex(InformixError, "shaped snapshot exceeds"):
            connector.read_table("app.orders", {}, {"snapshot.max.bytes": str(raw_size)})

        table = Table.parse(bridge.tables[0], "demo")
        schema_id = connector._snapshot_schema_ids[(connector._pipeline_scope(), table.identity)]
        self.assertIsNone(
            connector._read_immutable_head(
                connector._immutable_namespace(
                    table,
                    "snapshots",
                    connector._pipeline_scope(),
                    schema_id,
                )
            )
        )

    def test_shared_state_backoff_never_sleeps_past_deadline(self):
        with (
            mock.patch.object(informix_module.time, "monotonic", return_value=9.75),
            mock.patch.object(informix_module.random, "uniform", return_value=1.2),
            mock.patch.object(informix_module.time, "sleep") as sleep,
        ):
            next_delay = informix_module._sleep_with_backoff(10.0, 2.0)

        sleep.assert_called_once_with(0.25)
        self.assertEqual(next_delay, 2.0)

    def test_a_used_connector_pickles_and_close_drops_its_lakebase_connections(self):
        # Spark may serialize a reader after it touched Lakebase: the live connection and
        # the provisioned state hold sockets and locks, so neither travels. close(), run
        # for every discarded private reader, closes the connector's connection and its
        # bridge's.
        connector = self.connector()
        connector.read_table("app.orders", {}, {})
        own = connector._lakebase_conn
        bridge = connector._bridge
        bridge._lakebase_conn = bridge_connection = mock.Mock(closed=False)

        restored = pickle.loads(pickle.dumps(connector))

        self.assertIsNotNone(own)
        self.assertIsNone(restored._lakebase_state)
        self.assertIsNone(connector._lakebase_conn)
        self.assertTrue(own.closed)
        bridge_connection.close.assert_called_once_with()

    def test_shared_state_validation_module_state_is_pickle_safe(self):
        coordinator = informix_module._STATE_VALIDATION_COORDINATOR
        restored = pickle.loads(pickle.dumps(coordinator))

        self.assertFalse(restored.table_caches)
        self.assertFalse(restored.unsupported_column_warnings)

    def test_generated_source_class_survives_cloudpickle_when_available(self):
        try:
            from pyspark import cloudpickle
        except ImportError:
            try:
                import cloudpickle
            except ImportError:
                self.skipTest("cloudpickle is not installed in the unit environment")
        generated = importlib.import_module(
            "databricks.labs.community_connector.sources.informix."
            "_generated_informix_python_source"
        )
        self.assertIsInstance(generated.datetime, type)

        registry = mock.Mock()
        spark = types.SimpleNamespace(dataSource=registry)
        generated.register_lakeflow_source(spark)
        source_class = registry.register.call_args.args[0]

        cloudpickle.loads(cloudpickle.dumps(source_class))

    def test_generated_state_op_reconnect_resolves_connection_lost_types(self):
        # Regression: connection_lost_error_types cached via a `global` rebind
        # crashed with NameError in the single-file merged deployment, where the
        # whole module is nested inside register_lakeflow_source() so its module
        # globals become that function's locals and `global` addresses a name
        # nothing ever assigns. The standalone-module unit tests import the real
        # module (where the global exists) and could not catch it -- this drives
        # the merged form the pipeline actually runs.
        generated = importlib.import_module(
            "databricks.labs.community_connector.sources.informix."
            "_generated_informix_python_source"
        )
        registry = mock.Mock()
        spark = types.SimpleNamespace(dataSource=registry)
        generated.register_lakeflow_source(spark)
        source_class = registry.register.call_args.args[0]

        with tempfile.TemporaryDirectory() as staging:
            source = source_class(
                {
                    "database": "demo",
                    "snapshot.staging.location": staging,
                    "lakebase.password": "test-state-password",
                    "stream.partitioned": "false",
                }
            )
            connector = source.lakeflow_connect
            sentinel = object()
            # Exercises the merge-nested connection_lost_error_types() closure that
            # raised NameError in production; the trivial thunk touches no Lakebase
            # connection, so this stays offline.
            result = connector._state_op_with_reconnect(lambda: sentinel, operation="probe")
        self.assertIs(result, sentinel)

    def test_the_class_registered_from_the_package_carries_what_the_driver_knows(self):
        # spark.dataSource.register(InformixDataSource): Spark pickles a class from a
        # package by name, and each process imports the connector afresh. Only the driver
        # knows the pipeline and update and holds workspace credentials, so pickling the
        # class gathers them, and unpickling it installs them where they are missing.
        import databricks.labs.community_connector.sources.informix as package

        try:
            from pyspark.serializers import CloudPickleSerializer
        except ImportError:  # no PySpark here: the standard pickler takes the same path
            CloudPickleSerializer = lambda: pickle  # noqa: E731

        scope = "11111111-2222-3333-4444-555555555555_@_66666666-7777-8888-9999-000000000000"

        class Conf:
            def get(self, key, default=None):
                pipeline, update = scope.split("_@_")
                return {
                    "spark.pipelines.pipelineId": pipeline,
                    "spark.pipelines.updateId": update,
                }.get(key, default)

        session = mock.Mock(conf=Conf())
        module = package.informix
        context, workspace = module._INFORMIX_REGISTRATION_CONTEXT, module._CAPTURED_WORKSPACE

        def capture():
            workspace.update(host="https://ws", token="driver-token")

        with (
            mock.patch.dict(context, {"scope": None, "request": None, "reset_at": None}),
            mock.patch.dict(workspace, {}, clear=True),
            mock.patch.object(package, "_active_spark_session", return_value=session),
            mock.patch.object(module, "_update_request", return_value="full_refresh") as asked,
            mock.patch.object(module, "_last_reset", return_value=1795259451.936) as reset,
            mock.patch.object(module, "capture_workspace_credentials", side_effect=capture),
        ):
            data = CloudPickleSerializer().dumps(package.InformixDataSource)
            # By name, with none of the connector's code: by value, as the merged single
            # file ships it, it is past the 1 MiB the serverless planner accepts.
            self.assertLess(len(data), 4096)
            asked.assert_called_once_with(*scope.split("_@_"))
            reset.assert_called_once_with(scope.split("_@_")[0])
            # Another process: nothing gathered yet.
            context.update(scope=None, request=None, reset_at=None)
            workspace.clear()
            self.assertIs(CloudPickleSerializer().loads(data), package.InformixDataSource)
            self.assertEqual(
                context, {"scope": scope, "request": "full_refresh", "reset_at": 1795259451.936}
            )
            self.assertEqual(workspace, {"host": "https://ws", "token": "driver-token"})
            # A process that was handed them hands the same on, and asks nothing again.
            again = CloudPickleSerializer().dumps(package.InformixDataSource)
            asked.assert_called_once()
            context.update(scope=None, request=None, reset_at=None)
            CloudPickleSerializer().loads(again)
            self.assertEqual(context["scope"], scope)
            # A driver kept warm registers again under the next update: gathered anew.
            later = scope[:-1] + "1"
            session.conf = mock.Mock(
                get=lambda key, default=None: dict(
                    zip(
                        ("spark.pipelines.pipelineId", "spark.pipelines.updateId"),
                        later.split("_@_"),
                    )
                ).get(key, default)
            )
            asked.return_value = "continue"
            reset.return_value = None
            workspace.update(token="stale-token")
            capture_later = mock.Mock(side_effect=lambda: workspace.update(token="fresh-token"))
            with mock.patch.object(module, "capture_workspace_credentials", capture_later):
                data = CloudPickleSerializer().dumps(package.InformixDataSource)
            self.assertEqual(asked.call_count, 2)
            capture_later.assert_called_once()
            # A worker Spark kept from the earlier update takes the new update's up.
            context.update(scope=scope, request="full_refresh", reset_at=1795259451.936)
            workspace.update(token="stale-token")
            CloudPickleSerializer().loads(data)
            self.assertEqual(context, {"scope": later, "request": "continue", "reset_at": None})
            self.assertEqual(workspace["token"], "fresh-token")
        # The lookup by source name still finds the class.
        from databricks.labs.community_connector.sparkpds import find_data_source

        self.assertIs(find_data_source("informix"), package.InformixDataSource)

    def test_registration_outside_a_pipeline_on_serverless_takes_a_random_scope(self):
        # A serverless (Spark Connect) session outside a pipeline raises
        # CONFIG_NOT_AVAILABLE for spark.pipelines.*, default or not, and register()
        # failed in a serverless job. Any other failure still raises: a pipeline given a
        # random scope for a passing one would not find its update's state.
        class SparkError(Exception):
            def __init__(self, condition):
                super().__init__(f"[{condition}] Configuration spark.pipelines.pipelineId")
                self.condition = condition

            def getCondition(self):  # noqa: N802 - PySpark's name
                return self.condition

        def session(error):
            asker = mock.Mock()
            asker.conf.get.side_effect = error
            return asker

        context = informix_module._INFORMIX_REGISTRATION_CONTEXT
        self.addCleanup(context.update, dict(context))
        self.addCleanup(informix_module._CREDENTIAL_CAPTURED.clear)
        unset = {"scope": None, "request": None, "reset_at": None}
        missing = SparkError("CONFIG_NOT_AVAILABLE.WITHOUT_SUGGESTION")
        with mock.patch.object(informix_module, "_update_request") as request:
            with mock.patch.object(informix_module, "_last_reset") as reset:
                scope, update_request, reset_at = informix_module._registration_identity(
                    session(missing)
                )
        request.assert_not_called()
        reset.assert_not_called()
        self.assertRegex(scope, r"^[0-9a-f]{32}$")
        self.assertEqual((update_request, reset_at), (None, None))
        context.update(unset)
        with mock.patch.object(informix_module, "capture_workspace_credentials"):
            informix_module._driver_registration(session(missing))
        self.assertRegex(context["scope"], r"^[0-9a-f]{32}$")
        # A PySpark without getCondition says it in the message.
        older = Exception("[CONFIG_NOT_AVAILABLE.WITHOUT_SUGGESTION] Configuration x")
        self.assertEqual(informix_module._pipeline_update(session(older)), (None, None))
        for error in (SparkError("INTERNAL_ERROR"), ConnectionError("channel closed")):
            with self.subTest(error=str(error)):
                with self.assertRaises(type(error)):
                    informix_module._registration_identity(session(error))
                context.update(unset)
                with mock.patch.object(informix_module, "capture_workspace_credentials"):
                    with self.assertRaises(type(error)):
                        informix_module._driver_registration(session(error))

    def test_a_registration_replaces_the_workspace_credentials_it_finds(self):
        # Merged in, an earlier update's token stayed on a warm worker where this update
        # carried none.
        module = informix_module
        with (
            mock.patch.dict(module._INFORMIX_REGISTRATION_CONTEXT, {"scope": None}),
            mock.patch.dict(
                module._CAPTURED_WORKSPACE, {"host": "https://old", "token": "old"}, clear=True
            ),
        ):
            module._install_registration({"scope": "b" * 32, "request": None, "workspace": {}})
            self.assertEqual(module._CAPTURED_WORKSPACE, {})
            module._install_registration(
                {"scope": "b" * 32, "workspace": {"host": "https://ws", "token": "t"}}
            )
            self.assertEqual(module._CAPTURED_WORKSPACE, {"host": "https://ws", "token": "t"})

    def test_a_registration_never_leaves_the_credentials_empty_while_it_replaces_them(self):
        # Unpickled on a worker thread while another reads the credentials: emptied and
        # then filled, they read as none in between, and that reader fell back to the SDK's
        # own, which serverless workers lack.
        install = informix_module._install_registration
        seen = []

        class Watched(dict):
            def _saw(self):
                seen.append(dict(self))

            def clear(self):
                super().clear()
                self._saw()

            def update(self, *args, **kwargs):
                super().update(*args, **kwargs)
                self._saw()

            def pop(self, *args):
                value = super().pop(*args)
                self._saw()
                return value

            def __setitem__(self, key, value):
                super().__setitem__(key, value)
                self._saw()

            def __delitem__(self, key):
                super().__delitem__(key)
                self._saw()

        watched = Watched(host="https://ws", token="old", extra="x")
        with (
            mock.patch.dict(informix_module._INFORMIX_REGISTRATION_CONTEXT, {"scope": None}),
            mock.patch.dict(install.__globals__, {"_CAPTURED_WORKSPACE": watched}),
        ):
            install({"scope": "b" * 32, "workspace": {"host": "https://ws", "token": "new"}})

        self.assertEqual(dict(watched), {"host": "https://ws", "token": "new"})
        self.assertTrue(seen)
        self.assertTrue(all(state.get("host") and state.get("token") for state in seen), seen)

    def test_a_connector_from_the_package_carries_the_registration_to_executors(self):
        # A planner, or a simple reader's executor, is handed readers, not the class, and
        # imports the module afresh: the connector's pickled state brings what the driver
        # gathered. A partitioned reader's executors get none of it (below).
        connector = self.connector(FakeBridge())
        module = informix_module
        scope = connector._pipeline_scope()
        with (
            mock.patch.dict(
                module._INFORMIX_REGISTRATION_CONTEXT, {"scope": scope, "request": None}
            ),
            mock.patch.dict(
                module._CAPTURED_WORKSPACE, {"host": "https://ws", "token": "t"}, clear=True
            ),
        ):
            state = connector.__getstate__()
            self.assertEqual(state["_driver_registration"]["scope"], scope)
            module._INFORMIX_REGISTRATION_CONTEXT.update(scope=None)
            module._CAPTURED_WORKSPACE.clear()
            restored = object.__new__(type(connector))
            restored.__setstate__(dict(state))
            self.assertEqual(module._INFORMIX_REGISTRATION_CONTEXT["scope"], scope)
            self.assertEqual(module._CAPTURED_WORKSPACE, {"host": "https://ws", "token": "t"})
            self.assertNotIn("_driver_registration", restored.__dict__)
        # With no registration to carry, nothing is added.
        with mock.patch.dict(
            module._INFORMIX_REGISTRATION_CONTEXT, {"scope": None, "request": None}
        ):
            self.assertNotIn("_driver_registration", connector.__getstate__())

    def test_a_partitioned_readers_executors_get_no_registration_or_credentials(self):
        # The plan worker pickles the partitioned reader and its data source into the read
        # function every executor runs (PySpark's plan_data_source_read). The executors
        # read partition descriptors only, yet they were sent the registration, with the
        # driver's unscoped workspace token, and every credential option. A source not yet
        # asked for that reader, as the creation worker pickles it for the planners, and a
        # simple reader, whose executors replay a batch with a full read, still carry
        # them.
        import databricks.labs.community_connector.sources.informix as package

        try:
            from pyspark.serializers import CloudPickleSerializer
        except ImportError:  # no PySpark here: the standard pickler takes the same path
            CloudPickleSerializer = lambda: pickle  # noqa: E731

        secrets = {
            "password": "informix-secret",
            "authentication.pam.echo.response": "echo-secret",
            "lakebase.admin_password": "admin-secret",
            # An authentication provider's own options: its secrets among them.
            "authentication.provider.option.otp.seed": "seed-secret",
        }
        connector = self.connector(FakeBridge(), **secrets, **{"transform.hash.key": "hash-secret"})
        secrets["lakebase.password"] = connector.options["lakebase.password"]
        options = {"tableName": "app.orders", **connector.options}
        scope = connector._pipeline_scope()
        context, workspace = (
            informix_module._INFORMIX_REGISTRATION_CONTEXT,
            informix_module._CAPTURED_WORKSPACE,
        )

        def source():
            made = object.__new__(package.InformixDataSource)
            made.options, made.lakeflow_connect = dict(options), connector
            return made

        def carried(data):
            return [
                value for value in (*secrets.values(), "driver-token") if value.encode() in data
            ]

        with (
            mock.patch.dict(context, {"scope": scope, "request": None, "reset_at": None}),
            mock.patch.dict(workspace, {"host": "https://ws", "token": "driver-token"}, clear=True),
            mock.patch.object(type(connector), "is_partitioned", return_value=True),
        ):
            # The creation worker's pickle, for the planners: everything goes.
            for_planners = CloudPickleSerializer().dumps(source())
            self.assertEqual(len(carried(for_planners)), len(secrets) + 1)
            simple = source().simpleStreamReader(None)
            self.assertEqual(len(carried(CloudPickleSerializer().dumps(simple))), len(secrets) + 1)
            # The plan worker's, for the executors of a partitioned read.
            partitioned_source = source()
            reader = partitioned_source.streamReader(None)
            self.assertIsInstance(reader, package.InformixPartitionedStreamReader)
            for_executors = CloudPickleSerializer().dumps((reader, partitioned_source))
            self.assertEqual(carried(for_executors), [])
            self.assertIn(b"hash-secret", for_executors)  # executors hash with it
            # An executor: nothing installed, and it reads a descriptor.
            context.update(scope=None, request=None, reset_at=None)
            workspace.clear()
            executor_reader, executor_source = CloudPickleSerializer().loads(for_executors)
            self.assertEqual(workspace, {})
            self.assertIsNone(context["scope"])
            self.assertIsInstance(executor_source, package.InformixDataSource)
            self.assertIs(executor_source.lakeflow_connect, executor_reader.lakeflow_connect)
            for held in (
                executor_reader.options,
                executor_reader.table_options,
                executor_reader.lakeflow_connect.options,
                executor_source.options,
            ):
                self.assertFalse(set(secrets) & set(held), held)
            self.assertEqual(
                executor_reader.lakeflow_connect.options["transform.hash.key"], "hash-secret"
            )
            rows = [{"id": 1, "value": "a"}]
            descriptor = connector._embedded_descriptor(None, connector._encode_embedded_rows(rows))
            self.assertEqual(
                list(executor_reader.lakeflow_connect.read_partition("app.orders", descriptor, {})),
                rows,
            )
            # The planners' copy installs what the driver gathered, as before.
            CloudPickleSerializer().loads(for_planners)
            self.assertEqual(context["scope"], scope)
            self.assertEqual(workspace["token"], "driver-token")

    def test_a_replayed_resnapshot_seed_from_an_expired_checkpoint_emits_nothing(self):
        # An expired delete checkpoint, positional and unseeded, started again at the
        # resnapshot floor: the batch emitted nothing and ended on the floor's seed. Its
        # replay read again, with a data-loss warning, as the start's missing seed was
        # taken for the end's own.
        seed = f"{uuid.UUID(int=1)}_@_{uuid.UUID(int=2)}"
        self.assertTrue(
            informix_module._range_emits_nothing(
                _stream_offset(100), {**_stream_offset(150), "floor_seed": seed}
            )
        )

    def test_an_index_scan_whose_staged_pages_are_gone_is_not_taken_up(self):
        # Its record was taken up while a page it names was gone: the resume then refused it
        # and the scan began again under the earlier update's scope, beside the pages left
        # there, and on a quiet log at the same boundary staging met them (218).
        pipeline = uuid.UUID(int=95)
        scopes = [f"{pipeline}_@_{uuid.UUID(int=update)}" for update in (2, 3)]
        bridge, options, _cursors = self._failed_index_scan(scopes[0])
        pages = glob.glob(
            os.path.join(self._shared_state.name, "**", "page-00000000"), recursive=True
        )
        self.assertEqual(len(pages), 1)
        shutil.rmtree(pages[0])
        later = self.connector(bridge)
        later.set_registration_scope(scopes[1])
        later.set_update_request("continue")
        table = Table.parse(bridge.tables[0], "demo")

        with self.assertLogs(informix_modules.LOGGER, "INFO") as logs:
            self.assertEqual(later._adopted_scan_scope(table, scopes[1], options), scopes[1])
        self.assertIn("pages it staged are gone", "\n".join(logs.output))
        ids, offset = self._snapshot_ids(later, options)
        self.assertEqual(sorted(ids), list(range(1, 8)))
        self.assertEqual(offset["pipeline_scope"], scopes[1])

    def test_an_index_scan_is_taken_up_only_while_its_record_is_recent_and_its_log_kept(self):
        for number, (spoil, reason) in enumerate(
            (
                ("old", "it was last written to too long ago"),
                ("log", "the log it began in is no longer kept"),
                # Taken up for a day under a one-day staging retention, its pages were the
                # sweep's to take meanwhile: within half the retention only.
                ("retention", "it was last written to too long ago"),
            )
        ):
            pipeline = uuid.UUID(int=90 + number)
            scopes = [f"{pipeline}_@_{uuid.UUID(int=update)}" for update in (2, 3)]
            with self.subTest(spoil=spoil):
                bridge, options, cursors = self._failed_index_scan(scopes[0])
                later = self.connector(bridge)
                later.set_registration_scope(scopes[1])
                later.set_update_request("continue")
                if spoil in ("log", "retention"):
                    if spoil == "log":
                        bridge.minimum = bridge.now + 10_000
                    else:
                        later._snapshot_staging_retention_seconds = 0.001
                    table = Table.parse(bridge.tables[0], "demo")
                    with self.assertLogs(informix_modules.LOGGER, "INFO") as logs:
                        self.assertEqual(
                            later._adopted_scan_scope(table, scopes[1], options), scopes[1]
                        )
                else:
                    with (
                        mock.patch.object(informix_module, "_SCAN_RESUME_SECONDS", -1),
                        self.assertLogs(informix_modules.LOGGER, "INFO") as logs,
                    ):
                        ids, offset = self._snapshot_ids(later, options)
                    self.assertEqual(cursors, [None, [2], [4], [6]])
                    self.assertEqual(offset["pipeline_scope"], scopes[1])
                self.assertTrue(any(reason in line for line in logs.output))

    def test_initial_lsn_validation_activates_without_reading_lodata(self):
        class ActivationTransport:
            def __init__(self):
                self.sql = []

            def execute(self, sql, parameters=()):
                self.sql.append(sql)
                if "sysenv" in sql:
                    return [{"env_value": "demo_server"}]
                if "cdc_opensess" in sql:
                    return [{"session_id": 7}]
                return [{"status": 0}]

            def read_lodata(self, descriptor, requested):
                raise AssertionError("activation-only validation must not read LODATA")

        transport = ActivationTransport()
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.transport = transport
        bridge.options = {}
        capture = {
            "identity": "demo:app.orders",
            "columns": ["id"],
        }

        bridge.validate_initial_lsn(capture, 80)

        self.assertTrue(any("cdc_activatesess" in sql for sql in transport.sql))
        self.assertTrue(any("cdc_opensess(?, 0, 1, 1, 1, 1)" in sql for sql in transport.sql))

    def test_initial_lsn_validation_attaches_cleanup_failure_to_primary_error(self):
        class FailedValidationTransport:
            def execute(self, sql, parameters=()):
                if "sysenv" in sql:
                    return [{"env_value": "demo_server"}]
                if "cdc_opensess" in sql:
                    return [{"session_id": 7}]
                if "cdc_startcapture" in sql:
                    return [{"status": 0}]
                if "cdc_activatesess" in sql:
                    raise ValueError("primary")
                return [{"status": -1}]

        bridge = object.__new__(PurePythonInformixBridge)
        bridge.transport = FailedValidationTransport()
        bridge.options = {}

        with self.assertRaisesRegex(ValueError, "primary") as caught:
            bridge.validate_initial_lsn({"identity": "demo:app.orders", "columns": ["id"]}, 80)

        self.assertIn("validation cleanup also failed", " ".join(caught.exception.__notes__))

    def test_initial_lsn_validation_extends_and_restores_socket_timeout(self):
        class TimedTransport:
            def __init__(self):
                self.socket_timeout = 30.0
                self.timeouts = []

            def set_socket_timeout(self, timeout):
                self.socket_timeout = timeout
                self.timeouts.append(timeout)

            def execute(self, sql, parameters=()):
                if "sysenv" in sql:
                    return [{"env_value": "demo_server"}]
                if "cdc_opensess" in sql:
                    return [{"session_id": 7}]
                return [{"status": 0}]

        transport = TimedTransport()
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.transport = transport
        bridge.options = {}

        bridge.validate_initial_lsn({"identity": "demo:app.orders", "columns": ["id"]}, 80)

        # Raised to the 60s CDC default for the control-plane calls, then restored.
        self.assertEqual(transport.timeouts, [60.0, 30.0])

    def test_initial_lsn_validation_on_a_lost_lease_tears_nothing_down(self):
        # A lease lost while the validation ran: its teardown still ended the capture and
        # closed the CDC session, two calls on a session whose slot another reader held.
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge._connection_lease_lost = threading.Event()
        calls = []

        def execute(sql, parameters=()):
            calls.append(sql.split("(")[0].split()[-1])
            if "sysenv" in sql:
                return [{"env_value": "demo_server"}]
            if "cdc_opensess" in sql:
                return [{"session_id": 7}]
            if "cdc_activatesess" in sql:
                bridge._connection_lease_lost.set()
            return [{"status": 0}]

        bridge.transport = mock.Mock(spec=["execute"], execute=execute)
        bridge._validate_initial_lsn_once({"identity": "demo:app.orders", "columns": ["id"]}, 80)

        routines = [call.rsplit(".", 1)[-1] for call in calls]
        self.assertIn("cdc_activatesess", routines)
        self.assertNotIn("cdc_endcapture", routines)
        self.assertNotIn("cdc_closesess", routines)

    def test_a_socket_timeout_that_fails_to_set_is_put_back(self):
        # Set before the try that puts it back: a call that failed (its socket closed under
        # it) left the CDC timeout on the client for every later connection, and a snapshot
        # transaction's BEGIN WORK open.
        class FailingTransport:
            def __init__(self):
                self.socket_timeout = 30.0
                self.commands = []

            def set_socket_timeout(self, timeout):
                previous, self.socket_timeout = self.socket_timeout, timeout
                if previous == 30.0:
                    raise OSError(9, "Bad file descriptor")

            def execute(self, sql, parameters=()):
                return [{"is_ansi": 0}]

            def execute_command(self, sql):
                self.commands.append(sql)

        transport = FailingTransport()
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.transport = transport
        bridge.options = {}
        capture = {"identity": "demo:app.orders", "columns": ["id"]}
        with self.assertRaises(OSError):
            bridge._validate_initial_lsn_once(capture, 80)
        self.assertEqual(transport.socket_timeout, 30.0)

        transport = FailingTransport()
        bridge.transport, bridge.config = transport, {"database": "testdb"}
        with self.assertRaises(OSError):
            with bridge._repeatable_read_transaction():
                pass
        self.assertEqual(transport.socket_timeout, 30.0)
        self.assertEqual(transport.commands[-2:], ["BEGIN WORK", "ROLLBACK WORK"])

    def test_initial_lsn_validation_honors_cdc_read_timeout_option(self):
        class TimedTransport:
            def __init__(self):
                self.socket_timeout = 30.0
                self.timeouts = []

            def set_socket_timeout(self, timeout):
                self.socket_timeout = timeout
                self.timeouts.append(timeout)

            def execute(self, sql, parameters=()):
                if "sysenv" in sql:
                    return [{"env_value": "demo_server"}]
                if "cdc_opensess" in sql:
                    return [{"session_id": 7}]
                return [{"status": 0}]

        transport = TimedTransport()
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.transport = transport
        bridge.options = {"cdc.read.timeout.seconds": "180"}

        bridge.validate_initial_lsn({"identity": "demo:app.orders", "columns": ["id"]}, 80)

        self.assertEqual(transport.timeouts, [180.0, 30.0])

    def test_table_metadata_rejects_unsafe_and_duplicate_columns(self):
        raw = _table()
        for columns, message in (
            ([*raw["columns"], {"name": "bad-name", "type_name": "INTEGER"}], "Unsafe"),
            ([raw["columns"][0], raw["columns"][0]], "Duplicate column"),
        ):
            with self.subTest(message=message), self.assertRaisesRegex(InformixError, message):
                Table.parse({**raw, "columns": columns}, "demo")

    def test_table_metadata_accepts_locale_letter_identifiers(self):
        # Under the default en_US.819 (Latin-1) DB_LOCALE the identifier "letter"
        # class includes accented letters, so an accented owner/table/column name
        # is a valid undelimited identifier and must not be rejected.
        table = Table.parse(
            {
                "database": "demo",
                "owner": "café",
                "name": "señor",
                "columns": [
                    {"name": "größe", "type_name": "INTEGER", "nullable": False},
                    {"name": "value", "type_name": "VARCHAR", "length": 20},
                ],
                "primary_keys": ["größe"],
            },
            "demo",
        )
        self.assertEqual(table.owner, "café")
        self.assertEqual(table.name, "señor")
        self.assertEqual(table.columns[0].name, "größe")

    def test_table_metadata_still_rejects_sql_unsafe_identifiers(self):
        # Widening the identifier class must not admit injection-unsafe characters.
        for bad in ("a b", 'a"b', "a;b", "a-b"):
            with self.subTest(bad=bad), self.assertRaisesRegex(InformixError, "Unsafe"):
                Table.parse({**_table(), "name": bad}, "demo")

    def test_table_metadata_accepts_special_character_identifiers(self):
        # "." appears in "first.last" login owners and "+" in some names; both are
        # permitted and rendered as delimited identifiers in identity strings.
        table = Table.parse({**_table(), "owner": "jacqueline.clarke", "name": "orders"}, "demo")
        self.assertEqual(table.owner, "jacqueline.clarke")
        self.assertEqual(table.exposed_name, '"jacqueline.clarke".orders')
        self.assertEqual(table.identity, 'demo."jacqueline.clarke".orders')
        self.assertEqual(table.native_identity, 'demo:"jacqueline.clarke".orders')
        plus = Table.parse({**_table(), "owner": "HCF+gbc", "name": "orders"}, "demo")
        self.assertEqual(plus.exposed_name, '"HCF+gbc".orders')

    def test_table_metadata_rejects_casefold_and_reserved_column_collisions(self):
        raw = _table()
        cases = (
            [
                {"name": "Value", "type_name": "INTEGER"},
                {"name": "value", "type_name": "INTEGER"},
            ],
            [
                *raw["columns"],
                {"name": "_INFORMIX_CHANGE_LSN", "type_name": "INTEGER"},
            ],
        )
        for columns in cases:
            with self.subTest(columns=columns), self.assertRaises(InformixError):
                Table.parse({**raw, "columns": columns, "primary_keys": []}, "demo")

    def test_table_metadata_rejects_duplicate_primary_key_columns(self):
        raw = _table()
        with self.assertRaisesRegex(InformixError, "Duplicate primary-key"):
            Table.parse({**raw, "primary_keys": ["id", "id"]}, "demo")

    def test_continuous_reads_yield_and_count_consecutive_capacity_misses(self):
        bridge = FakeBridge()
        bridge.get_table = mock.Mock(
            side_effect=ConnectionCapacityUnavailable("capacity exhausted")
        )
        connector = self.connector(bridge)
        checkpoint = _stream_offset()

        with mock.patch.object(informix_module.time, "sleep"):
            rows, offset = connector.read_table("app.orders", checkpoint, {})
            self.assertEqual(list(rows), [])
            self.assertEqual(offset["capacity_retry_count"], 1)
            # A miss also raises the decaying acquisition-pressure signal.
            self.assertEqual(offset["capacity_pressure"], 1)
            # The offset must CHANGE or the framework treats the stream as
            # exhausted and stops calling the reader.
            self.assertNotEqual(offset, checkpoint)

            delete_rows, delete_offset = connector.read_table_deletes("app.orders", checkpoint, {})
            self.assertEqual(list(delete_rows), [])
            self.assertEqual(delete_offset["capacity_retry_count"], 1)

            # Misses accumulate across successive starved reads.
            _, second = connector.read_table("app.orders", offset, {})
            self.assertEqual(second["capacity_retry_count"], 2)
            self.assertEqual(second["capacity_pressure"], 2)

        self.assertEqual(bridge.released_connections, 3)

    def test_acquisition_budget_grows_with_pressure(self):
        # A reader under more acquisition pressure presses hardest, which is what
        # makes yielding fair rather than merely non-blocking. The budget scales
        # with capacity_pressure (which decays on success) rather than the
        # consecutive-miss failure guard.
        connector = self.connector()
        fresh = connector._capacity_attempt_budget(_stream_offset())
        pressured = dict(_stream_offset())
        pressured["capacity_pressure"] = 20
        aged = connector._capacity_attempt_budget(pressured)
        self.assertIsNotNone(fresh)
        self.assertIsNotNone(aged)
        self.assertGreater(aged, fresh)

        # The consecutive-miss counter must NOT drive the budget: only pressure
        # does, so a reader with a stale retry count but zero pressure stays at
        # the base budget (drawn from uniform(base/2, base), hence <= base).
        retry_only = dict(_stream_offset())
        retry_only["capacity_retry_count"] = 20
        self.assertLessEqual(
            connector._capacity_attempt_budget(retry_only),
            informix_module._CAPACITY_ATTEMPT_BASE_SECONDS,
        )

        # Bounded, so a long-lived pressured reader cannot block indefinitely.
        pinned = dict(_stream_offset())
        pinned["capacity_pressure"] = 10_000
        self.assertLessEqual(
            connector._capacity_attempt_budget(pinned),
            informix_module._CAPACITY_ATTEMPT_MAX_SECONDS,
        )
        # Randomised, so equally-aged readers do not converge on one give-up
        # instant and re-storm the Volume together.
        samples = {connector._capacity_attempt_budget(pressured) for _ in range(20)}
        self.assertGreater(len(samples), 1)

    def test_a_batch_read_raises_on_a_capacity_or_volume_failure_instead_of_reading_nothing(self):
        # A batch read (no offset) has no checkpoint to try again from. Its empty batch,
        # read by apply_changes_from_snapshot for a snapshot-only table, deleted every
        # row of the target.
        for error in (
            ConnectionCapacityUnavailable("capacity exhausted"),
            informix_module.SharedStateAccessUnavailable("staging unavailable"),
        ):
            with self.subTest(error=type(error).__name__):
                bridge = FakeBridge()
                bridge.get_table = mock.Mock(side_effect=error)
                connector = self.connector(bridge)
                with (
                    mock.patch.object(informix_module.time, "sleep"),
                    self.assertRaises(type(error)),
                ):
                    connector.read_table("app.orders", None, {})
                # A stream still yields and tries again from its checkpoint.
                with mock.patch.object(informix_module.time, "sleep"):
                    rows, offset = connector.read_table("app.orders", _stream_offset(), {})
                self.assertEqual(list(rows), [])

    def test_a_dropped_mount_behind_the_open_retry_is_still_a_dropped_mount(self):
        # The state-file open retries ENOTCONN itself and, once that runs out, reports it as
        # SharedStateAccessUnavailable. The read still treats it as the dropped mount it is:
        # its counter, dropped.mount.max.retries, and the warning that names the Volume.
        def unavailable(*_args, **_kwargs):
            try:
                raise OSError(errno.ENOTCONN, "Transport endpoint is not connected")
            except OSError as error:
                raise SharedStateAccessUnavailable("inaccessible") from error

        for channel in ("read_table", "read_table_deletes"):
            with self.subTest(channel=channel):
                bridge = FakeBridge()
                connector = self.connector(bridge)
                with (
                    mock.patch.object(bridge, "read_changes", side_effect=unavailable),
                    mock.patch.object(informix_module.time, "sleep"),
                    self.assertLogs(informix_modules.LOGGER, "WARNING") as logs,
                ):
                    rows, offset = getattr(connector, channel)("app.orders", _stream_offset(), {})

                self.assertEqual(list(rows), [])
                self.assertEqual(offset["dropped_mount_retry_count"], 1)
                self.assertNotIn("shared_state_retry_count", offset)
                self.assertTrue(any("mount is not connected" in line for line in logs.output))

    def test_dropped_mount_retry_does_not_stat_the_absent_filesystem(self):
        """The symlink check disambiguates EPERM only; it cannot stat a gone mount.

        Running it under ENOTCONN would consult a filesystem that is not there,
        and a failure to stat must not be mistaken for evidence about the path.
        """

        with (
            mock.patch.object(
                informix_module.os,
                "open",
                side_effect=OSError(errno.ENOTCONN, "Transport endpoint is not connected"),
            ),
            mock.patch.object(informix_module.os, "stat") as stat_call,
            mock.patch.object(informix_module.time, "sleep"),
            self.assertRaisesRegex(SharedStateAccessUnavailable, "temporarily inaccessible"),
        ):
            informix_module._open_state_directory("/tmp/state", "/tmp/state")
        stat_call.assert_not_called()

    def test_dropped_mount_backs_off_further_than_a_permission_blip(self):
        """A remount settles in seconds; a denied entry in milliseconds."""

        delays = []
        with (
            mock.patch.object(
                informix_module.os,
                "open",
                side_effect=OSError(errno.ENOTCONN, "Transport endpoint is not connected"),
            ),
            mock.patch.object(
                informix_module.time, "sleep", side_effect=lambda value: delays.append(value)
            ),
            self.assertRaises(SharedStateAccessUnavailable),
        ):
            informix_module._open_state_directory("/tmp/state", "/tmp/state")

        self.assertEqual(len(delays), informix_module._SHARED_STATE_OPEN_ATTEMPTS - 1)
        # Bounded by the mount ceiling, and materially slower than the 0.25s
        # ceiling the permission path uses.
        self.assertLessEqual(max(delays), informix_module._SHARED_STATE_MOUNT_RETRY_MAX_SECONDS)
        self.assertGreater(max(delays), 0.25)

    def test_state_directory_open_exhaustion_is_transient_error(self):
        with (
            mock.patch.object(
                informix_module.os,
                "open",
                side_effect=PermissionError(errno.EPERM, "denied"),
            ),
            mock.patch.object(informix_module.time, "sleep") as sleep,
            self.assertRaisesRegex(SharedStateAccessUnavailable, "temporarily inaccessible"),
        ):
            informix_module._open_state_directory("/tmp/state", "/tmp/state")
        self.assertEqual(sleep.call_count, informix_module._SHARED_STATE_OPEN_ATTEMPTS - 1)

    def test_reads_checkpoint_transient_shared_state_failures(self):
        bridge = FakeBridge()
        bridge.get_table = mock.Mock(side_effect=SharedStateAccessUnavailable("volume unavailable"))
        connector = self.connector(bridge)
        checkpoint = _stream_offset()

        with mock.patch.object(informix_module.time, "sleep"):
            rows, upsert = connector.read_table("app.orders", checkpoint, {})
            deletes, delete = connector.read_table_deletes("app.orders", checkpoint, {})

        self.assertEqual(list(rows), [])
        self.assertEqual(list(deletes), [])
        self.assertEqual(upsert["shared_state_retry_count"], 1)
        self.assertEqual(delete["shared_state_retry_count"], 1)
        self.assertEqual(
            {key: value for key, value in upsert.items() if key != "shared_state_retry_count"},
            checkpoint,
        )

    def test_a_replanned_page_batch_serves_the_pages_spark_logged(self):
        # get_partitions re-plans an uncommitted batch after a restart with no latest_offset
        # to share its window. pages.per.batch changed since: the batch still serves the
        # pages between the logged start and end, none dropped and none served twice.
        for planned, replanned in (("3", "1"), ("1", "3")):
            with self.subTest(planned=planned, replanned=replanned):
                bridge = FakeBridge()
                bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 7)]
                scope = f"replan-{planned}-{replanned}"
                connector = self._partitioned_connector(
                    bridge,
                    registration_scope=scope,
                    **{
                        "snapshot.page.size": "1",
                        "stream.partitioned.snapshot.pages.per.batch": planned,
                    },
                )
                first = connector.latest_offset("app.orders", {}, {})
                second = connector.latest_offset("app.orders", {}, first)
                logged = range(first["snapshot"]["page_index"], second["snapshot"]["page_index"])
                restarted = self._partitioned_connector(
                    bridge,
                    registration_scope=scope,
                    **{
                        "snapshot.page.size": "1",
                        "stream.partitioned.snapshot.pages.per.batch": replanned,
                    },
                )

                partitions = restarted.get_partitions("app.orders", {}, first, second)

                self.assertEqual([p["page_index"] for p in partitions], list(logged))

    def test_a_copy_replay_whose_last_transaction_spills_reads_its_chunk_after(self):
        # A batch of a copy read its changes to the end and then its chunk. Replayed by the
        # shared reader, the transaction at the end spilled, which hands back its pages and
        # leaves the chunk to the next read: at the end already, the replay stopped there,
        # failed (7) from a checkpoint, and from no position dropped the chunk's rows.
        stop = 500

        def offset(commit, last_pk):
            return {
                "commit_lsn": str(commit),
                "change_lsn": str(commit),
                "begin_lsn": "480",
                "tx_id": "7",
                "phase": "stream",
                "schema_id": "s" * 32,
                "schema_fingerprint": "f",
                "pipeline_scope": "p" * 32,
                "incremental": {
                    "last_pk": last_pk,
                    "max_pk": [900],
                    "done": False,
                    "chunks": 2,
                    "boundary_lsn": "100",
                    "windows": [],
                    "exact": None,
                    "scope": "p" * 32,
                    "chunk_exprs": {},
                },
            }

        for start in ({}, offset(100, [500])):
            with self.subTest(start=bool(start)):
                reads = []

                def read(at, reads=reads):
                    reads.append(at)
                    if len(reads) == 1:
                        return iter([{"id": 1}]), offset(stop, [500])
                    return iter([{"id": 2}]), offset(stop, [600])

                replayed = informix_module._replay_between_offsets(
                    start, offset(stop, [600]), read, {}, {}
                )

                self.assertEqual([row["id"] for row in replayed], [1, 2])
                self.assertEqual(len(reads), 2)

    def test_an_initial_snapshot_replay_serves_the_logged_snapshot(self):
        # The first batch of a staged snapshot, replayed in a later update by the simple
        # reader, serves page 0 of the snapshot Spark logged rather than draining a newer
        # one: the pages after it come from that snapshot.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 4)]
        pipeline = "11111111-1111-1111-1111-111111111111"

        def connector(update):
            reader = self.connector(bridge, **{"snapshot.page.size": "1"})
            reader.set_registration_scope(f"{pipeline}_@_{update}")
            return reader

        _, end = connector("22222222-2222-2222-2222-222222222222").read_table("app.orders", {}, {})
        bridge.now = 110
        restarted = connector("33333333-3333-3333-3333-333333333333")
        replay_options = {}

        replayed = list(
            informix_module._replay_between_offsets(
                {},
                end,
                lambda offset: restarted.read_table("app.orders", offset, replay_options),
                replay_options,
                restarted.options,
            )
        )

        self.assertEqual([row["id"] for row in replayed], [1])
        self.assertEqual(
            {row[informix_module.COMMIT_LSN] for row in replayed},
            {informix_module._sortable_lsn(int(end["snapshot_lsn"]))},
        )

    def test_a_simple_reader_replay_of_a_one_page_or_empty_snapshot_serves_its_stage(self):
        # A staged snapshot of one page or none ends its first batch in the stream phase.
        # Replayed in a later update by the simple reader, it serves the stage Spark's end
        # names, not a newer snapshot: the rows inserted since come from CDC alone.
        for pipeline, seeded in (
            ("11111111-1111-1111-1111-111111111111", []),
            ("44444444-4444-4444-4444-444444444444", [1, 2, 3]),
        ):
            with self.subTest(rows=len(seeded)):
                bridge = FakeBridge()
                bridge.rows = [{"id": i, "value": f"v{i}"} for i in seeded]

                def connector(update, bridge=bridge, pipeline=pipeline):
                    reader = self.connector(bridge)
                    reader.set_registration_scope(f"{pipeline}_@_{update}")
                    return reader

                first = connector("22222222-2222-2222-2222-222222222222")
                _, end = first.read_table("app.orders", {}, {})
                self.assertEqual(end["phase"], "stream")
                bridge.rows.append({"id": 9, "value": "late"})
                bridge.now = 110
                snapshots = len(bridge.snapshot_calls)
                restarted = connector("33333333-3333-3333-3333-333333333333")

                class TriggerBase:
                    pass

                class LakeflowStreamReader(_informix_available_now_base(TriggerBase)):
                    def __init__(inner):  # pylint: disable=no-self-argument
                        inner.lakeflow_connect = restarted
                        inner.options = {"tableName": "app.orders"}

                    def read(inner, start):  # pylint: disable=no-self-argument
                        return restarted.read_table("app.orders", start, dict(inner.options))

                replayed = list(LakeflowStreamReader().readBetweenOffsets({}, end))

                self.assertEqual([row["id"] for row in replayed], seeded)
                self.assertEqual(len(bridge.snapshot_calls), snapshots)

    def test_a_simple_reader_replay_of_a_multi_page_batch_serves_every_page(self):
        # stream.partitioned switched off while a batch of several staged pages is
        # uncommitted: the simple reader replays it a page per read, so the replay keeps
        # reading until it reaches the page Spark logged instead of stopping after one.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 7)]
        options = {"snapshot.page.size": "1", "stream.partitioned.snapshot.pages.per.batch": "3"}
        partitioned = self._partitioned_connector(bridge, registration_scope="toggle", **options)
        first = partitioned.latest_offset("app.orders", {}, {})
        second = partitioned.latest_offset("app.orders", {}, first)
        logged = range(first["snapshot"]["page_index"], second["snapshot"]["page_index"])
        simple = self.connector(bridge, registration_scope="toggle", **{"snapshot.page.size": "1"})
        replay_options = {}

        replayed = list(
            informix_module._replay_between_offsets(
                first,
                second,
                lambda offset: simple.read_table("app.orders", offset, replay_options),
                replay_options,
                simple.options,
            )
        )

        self.assertEqual([row["id"] for row in replayed], [page + 1 for page in logged])

    def test_a_replanned_first_batch_of_an_empty_table_serves_nothing_new(self):
        # The drain of an empty table publishes a page_count 0 manifest and a stream end. A
        # batch re-planned with no cache, in the same update or a retried one, is that
        # manifest's empty serve: not a replay, which in a new update would snapshot rows
        # inserted since afresh while CDC from the boundary delivers them as well.
        for scope in ("failed-update", "retried-update"):
            with self.subTest(scope=scope):
                empty = FakeBridge()
                empty.rows = []
                first = self._partitioned_connector(empty, registration_scope="failed-update")
                end = first.latest_offset("app.orders", {}, {})
                self.assertEqual(end["phase"], "stream")
                bridge = FakeBridge()
                bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 8)]
                restarted = self._partitioned_connector(
                    bridge, registration_scope=scope, **{"snapshot.page.size": "2"}
                )

                partitions = restarted.get_partitions("app.orders", {}, {}, end)

                self.assertEqual(partitions, [])
                self.assertEqual(bridge.snapshot_calls, [])

    def test_a_triggered_delete_reader_waits_for_a_resnapshot_boundary_only_so_long(self):
        # A triggered update ends only when every flow has. A delete reader of an expired
        # checkpoint waiting for a resnapshot boundary that never comes (the upsert flow
        # failed, or its own checkpoint is still retained) fails once the wait passes
        # cdc.shared.state.wait.seconds rather than yield forever.
        bridge = FakeBridge()
        bridge.minimum = 91
        bridge.now = 150
        checkpoint = _stream_offset(90)
        checkpoint["pipeline_scope"] = "f" * 32
        connector = self.connector(bridge, **{"cdc.shared.state.wait.seconds": "5"})
        connector._trigger_available_now = True
        options = {"snapshot.mode": "auto_snapshot"}
        _, waiting = connector.read_table_deletes("app.orders", checkpoint, options)
        self.assertEqual(waiting["commit_lsn"], checkpoint["commit_lsn"])
        table = connector._table("app.orders", {})
        connector._schema_transition_waits[(table.identity, "resnapshot")] -= 10

        with self.assertRaisesRegex(InformixError, "resnapshot boundary for .* in 5 seconds"):
            connector.read_table_deletes("app.orders", waiting, options)

    def test_a_resnapshot_wait_counts_up_and_each_range_replays_as_empty(self):
        # A resnapshot wait returns its retry offset, not raises it past the reset that
        # clears counters after a read: the count went 1, absent, 1, and from a start of
        # advisory fields alone the end was {}, a range a replay can't take (message 1).
        bridge = FakeBridge()
        bridge.minimum = 91
        bridge.now = 150
        options = {"snapshot.mode": "auto_snapshot"}
        connector = self.connector(bridge)
        table = connector._table("app.orders", {})
        connector._publish_upsert_channel_start(
            table, 90, "1" * 32, _schema_fingerprint(table), connector._pipeline_scope()
        )
        offset, counts = {}, []
        for _ in range(3):
            _, waited = connector.read_table_deletes("app.orders", offset, options)
            self.assertTrue(waited)
            self.assertTrue(informix_module._range_emits_nothing(offset, waited))
            counts.append(waited.get("trigger_boundary_retry_count"))
            offset = waited
        self.assertEqual(counts, [1, 2, 3])

        # A wait entered with another advisory field keeps its count, and drops that field.
        checkpoint = {**_stream_offset(90), "pipeline_scope": "f" * 32, "capacity_retry_count": 1}
        _, waiting = self.connector(bridge).read_table_deletes("app.orders", checkpoint, options)
        self.assertEqual(waiting.get("trigger_boundary_retry_count"), 1)
        self.assertNotIn("capacity_retry_count", waiting)

    def test_an_auto_snapshot_delete_reseed_replayed_in_a_later_update_lands_on_its_end(self):
        # The delete reader moved its expired checkpoint to the resnapshot boundary, and the
        # pipeline stopped before that batch committed. The next update replays it: the
        # boundary is under the earlier update's scope, where a lookup from this update never
        # looks, so the replay lands on the logged end without reading, and says so.
        bridge = FakeBridge()
        bridge.minimum = 91
        bridge.now = 150
        checkpoint = _stream_offset(90)
        checkpoint["pipeline_scope"] = "f" * 32
        options = {"snapshot.mode": "auto_snapshot", "snapshot.page.size": "1"}
        _, upsert = self.connector(bridge, registration_scope="u1").read_table(
            "app.orders", checkpoint, dict(options)
        )
        _, seed = self.connector(bridge, registration_scope="u1").read_table_deletes(
            "app.orders", checkpoint, dict(options)
        )
        self.assertEqual(seed["commit_lsn"], "150")
        bridge.now = 170
        self.connector(bridge, registration_scope="u2").read_table(
            "app.orders", upsert, dict(options)
        )
        replaying = self.connector(bridge, registration_scope="u2")
        replay_options = dict(options)

        with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
            rows = list(
                informix_module._replay_between_offsets(
                    checkpoint,
                    seed,
                    lambda offset: replaying.read_table_deletes(
                        "app.orders", offset, replay_options
                    ),
                    replay_options,
                    replaying.options,
                )
            )

        self.assertEqual(rows, [])
        self.assertTrue(any("landing on its logged end 150" in line for line in logs.output))
        _, after = replaying.read_table_deletes("app.orders", seed, dict(options))
        self.assertEqual(after["commit_lsn"], "150")

    def test_a_delete_batch_read_before_the_log_expired_replays_by_landing(self):
        # A delete batch read a transaction, then the pipeline stopped and the log expired
        # past its start. Its replay lands on the logged end, whose transaction is gone from
        # the log, rather than failing for want of it.
        bridge = FakeBridge()
        options = {"snapshot.mode": "auto_snapshot"}
        start = _stream_offset(90)
        bridge.now = 110
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 93},
            {
                "op": "DELETE",
                "tx_id": 7,
                "lsn": 94,
                "table": "demo:app.orders",
                "row": {"id": 1, "value": "a"},
            },
            {"op": "COMMIT", "tx_id": 7, "lsn": 95},
            {"op": "TIMEOUT", "lsn": 110},
        ]
        rows, end = self.connector(bridge).read_table_deletes("app.orders", start, options)
        self.assertEqual((end["commit_lsn"], end["tx_id"]), ("95", 7))
        bridge.minimum = 96
        bridge.now = 170
        replaying = self.connector(bridge, registration_scope="later")
        replay_options = dict(options)

        with self.assertLogs(informix_modules.LOGGER, level="WARNING"):
            replayed = list(
                informix_module._replay_between_offsets(
                    start,
                    end,
                    lambda offset: replaying.read_table_deletes(
                        "app.orders", offset, replay_options
                    ),
                    replay_options,
                    replaying.options,
                )
            )

        self.assertEqual(replayed, [])

    def test_an_upsert_resnapshot_batch_replayed_in_a_later_update_resnapshots(self):
        # auto_snapshot replaced an expired checkpoint with a snapshot, and the batch was
        # replayed after a restart. The log no longer holds its start, so the replay cannot
        # reproduce it: it resnapshots at a later boundary, as an initial range does.
        bridge = FakeBridge()
        bridge.minimum = 91
        bridge.now = 150
        checkpoint = _stream_offset(90)
        checkpoint["pipeline_scope"] = "f" * 32
        options = {"snapshot.mode": "auto_snapshot", "snapshot.page.size": "1"}
        _, end = self.connector(bridge, registration_scope="u1").read_table(
            "app.orders", checkpoint, dict(options)
        )
        self.assertEqual(end["commit_lsn"], "150")
        bridge.now = 170
        replaying = self.connector(bridge, registration_scope="u2")
        replay_options = dict(options)

        replayed = list(
            informix_module._replay_between_offsets(
                checkpoint,
                end,
                lambda offset: replaying.read_table("app.orders", offset, replay_options),
                replay_options,
                replaying.options,
            )
        )

        self.assertEqual([row["id"] for row in replayed], [1])

    def test_a_resnapshot_finished_in_one_chunk_replays_the_whole_copy(self):
        # auto_snapshot's resnapshot fitted one chunk, so its batch logged no copy cursor.
        # Replayed after a restart from the expired start, the replay resnapshots; Spark goes
        # on from the logged end, so the new copy is drained in full rather than one page.
        bridge = FakeBridge()
        bridge.rows = [{"id": 5, "value": "e"}, {"id": 10, "value": "j"}]
        bridge.minimum = 91
        bridge.now = 150
        checkpoint = _stream_offset(90)
        checkpoint["pipeline_scope"] = "f" * 32
        options = {"snapshot.mode": "auto_snapshot", "snapshot.page.size": "2"}
        _, end = self.connector(bridge, registration_scope="u1").read_table(
            "app.orders", checkpoint, dict(options)
        )
        self.assertNotIn("incremental", end)
        bridge.rows = [{"id": 1, "value": "a"}, {"id": 2, "value": "b"}] + bridge.rows
        bridge.now = 170
        replaying = self.connector(bridge, registration_scope="u2")
        replay_options = dict(options)

        replayed = list(
            informix_module._replay_between_offsets(
                checkpoint,
                end,
                lambda offset: replaying.read_table("app.orders", offset, replay_options),
                replay_options,
                replaying.options,
            )
        )

        self.assertEqual(sorted(row["id"] for row in replayed), [1, 2, 5, 10])

    def test_a_snapshot_replay_left_in_the_snapshot_short_of_a_stream_end_fails(self):
        # The logged end left the snapshot for the stream; a replay still in the snapshot
        # when it stops making progress falls short of it.
        start = dict(_stream_offset(90), phase="snapshot", snapshot_lsn="90")
        start["snapshot"] = {"page_index": 1, "last_pk": [1]}
        end = _stream_offset(90)

        with self.assertRaisesRegex(InformixError, "snapshot position"):
            list(
                informix_module._replay_between_offsets(
                    start, end, lambda offset: (iter(()), dict(start)), {}, {}
                )
            )

    def test_a_resnapshot_range_is_told_from_where_its_start_restarts(self):
        # A checkpoint inside a transaction that began before the log kept restarts at that
        # begin, while its commit can be at or past the new snapshot's boundary.
        end = dict(_stream_offset(150), begin_lsn="150", change_lsn="150", tx_id=None)
        open_at = dict(_stream_offset(160), begin_lsn="80")
        self.assertTrue(informix_module._resnapshot_range(open_at, end))
        self.assertTrue(informix_module._resnapshot_range(_stream_offset(90), end))
        self.assertFalse(informix_module._resnapshot_range(_stream_offset(160), end))

    def test_a_snapshot_replay_that_stops_short_of_its_page_fails(self):
        # Every page of a snapshot shares its LSN, so landing on the LSN does not show the
        # replay reached its page: one that stops short fails instead of passing.
        start = dict(_stream_offset(90), phase="snapshot", snapshot_lsn="90")
        start["snapshot"] = {"page_index": 1, "last_pk": [1]}
        end = dict(start, snapshot={"page_index": 3, "last_pk": [3]})

        with self.assertRaisesRegex(InformixError, "snapshot position"):
            list(
                informix_module._replay_between_offsets(
                    start, end, lambda offset: (iter(()), dict(start)), {}, {}
                )
            )

    def test_a_checkpoint_from_a_reinitialized_log_fails_instead_of_stalling(self):
        # Observed in production: the source reinitialized its logical log, so a
        # resuming reader's checkpoint named a log file the server no longer has.
        # _read_stream validated only the LOWER bound, so the reader activated CDC
        # at an unreachable LSN, returned nothing on every poll, and re-returned the
        # same checkpoint forever -- reporting RUNNING while replicating no rows.
        # This is the resume-path twin of the bootstrap case: distinct code, same
        # silent stall, and it must fail loudly instead.
        for deletes in (False, True):
            with self.subTest(deletes=deletes):
                bridge = FakeBridge()
                connector = self.connector(bridge)
                # Checkpoint in log file 12; the source is back at file 4.
                checkpoint = dict(_stream_offset())
                restart = (12 << 32) + 4096
                for key in ("commit_lsn", "change_lsn", "begin_lsn"):
                    checkpoint[key] = str(restart)
                bridge.now = (4 << 32) + 8192
                bridge.minimum = 0

                read = connector.read_table_deletes if deletes else connector.read_table
                with self.assertRaises(informix_module.LogRetentionError) as caught:
                    rows, _ = read("app.orders", checkpoint, {})
                    list(rows)

                message = str(caught.exception)
                self.assertIn("reinitialized its logical log", message)
                self.assertIn("full refresh", message)

    def test_a_replayed_cutover_seed_emits_nothing_and_keeps_the_token(self):
        # The seed of a table parked mid-snapshot was replayed before Spark committed it.
        # Served from page 0 of the position it names, the replay was taken for the
        # committed seed and dropped the token, then failed short of the parked page; with
        # table.migration cleared first, it served pages. A seed emits no rows, replayed too.
        for migrating in (True, False):
            with self.subTest(migrating=migrating):
                bridge = FakeBridge()
                old = self.connector(
                    bridge, registration_scope=f"old-{migrating}", **{"snapshot.page.size": "1"}
                )
                _, mid = old.read_table("app.orders", {}, {})
                old.read_table("app.orders", mid, {"table.migration": "true"})
                new = self.connector(
                    bridge, registration_scope=f"new-{migrating}", **{"snapshot.page.size": "1"}
                )
                _, seed = new.read_table("app.orders", {}, {"table.migration": "true"})
                self.assertTrue(seed["handoff_seeded"])
                options = {"table.migration": "true"} if migrating else {}

                replayed = list(
                    informix_module._replay_between_offsets(
                        {},
                        seed,
                        lambda offset, options=options: new.read_table(
                            "app.orders", offset, options
                        ),
                        options,
                        new.options,
                    )
                )

                self.assertEqual(replayed, [])
                self.assertEqual(len(self._lakebase.database.handoff), 1)
                self._lakebase.database.handoff.clear()

    def test_delete_bootstrap_warns_when_the_floor_belongs_to_an_earlier_schema(self):
        # A floor captured under a superseded schema generation cannot seed a bootstrap
        # offset that names the current layout; the resume position is used and the
        # skipped range is reported rather than silently dropped.
        restart_connector, schema_id, _ = self._drifted_upsert()
        table = restart_connector._table("app.orders", {})
        stale_generation = "f" * 32
        # Published by a full refresh under that generation: outside one, the floor the
        # upsert reader's snapshot published stays (see _publish_delete_snapshot_floor).
        with mock.patch.object(restart_connector, "_update_request", "full_refresh"):
            restart_connector._publish_delete_snapshot_floor(
                table, stale_generation, 95, restart_connector._pipeline_scope()
            )
        with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
            _, offset = restart_connector.read_table_deletes("app.orders", {}, {})
        self.assertEqual(offset["commit_lsn"], "120")
        message = "\n".join(logs.output)
        self.assertIn(f"generation {stale_generation}", message)
        self.assertIn(f"now runs generation {schema_id}", message)

    def test_a_delete_replay_after_a_wildcard_key_column_drop_keys_by_the_live_layout(self):
        # A delete batch read under a whole-row key that still held a column is replayed
        # once that column is dropped. The live capture cannot return it, and the update
        # replaying the batch keys its destination without it, so the delete is keyed by
        # the live layout instead of failing on the absent column.
        bridge = FakeBridge()
        bridge.tables[0]["columns"].append(
            {"name": "dropped", "type_name": "INTEGER", "nullable": True}
        )
        bridge.rows = [dict(row, dropped=None) for row in bridge.rows]
        options = {"primary.keys": "*", "snapshot.mode": "initial"}

        def connector(scope):
            return self.connector(bridge, registration_scope=scope)

        _, checkpoint = connector("update-a").read_table("app.orders", {}, dict(options))
        _, start = connector("update-a").read_table_deletes("app.orders", {}, dict(options))
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 110
        bridge.changes = [{"op": "TIMEOUT", "lsn": 110}]
        connector("update-b").read_table("app.orders", checkpoint, dict(options))
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 9, "lsn": 100},
            {
                "op": "DELETE",
                "tx_id": 9,
                "lsn": 101,
                "table": "demo:app.orders",
                "row": {"id": 1, "value": "a", "dropped": 5, "added": None},
            },
            {"op": "COMMIT", "tx_id": 9, "lsn": 102},
            {"op": "TIMEOUT", "lsn": 110},
        ]
        rows, end = connector("update-b").read_table_deletes("app.orders", start, dict(options))
        self.assertEqual([(row["id"], row["dropped"]) for row in rows], [(1, 5)])
        bridge.tables[0]["columns"] = [
            column for column in bridge.tables[0]["columns"] if column["name"] != "dropped"
        ]
        bridge.now = 130
        bridge.changes[1] = dict(bridge.changes[1], row={"id": 1, "value": "a", "added": None})
        replaying = connector("update-c")
        replay_options = dict(options)

        replayed = informix_module._replay_between_offsets(
            start,
            end,
            lambda offset: replaying.read_table_deletes("app.orders", offset, replay_options),
            replay_options,
            replaying.options,
        )

        self.assertEqual(
            [(row["id"], row["value"], row["added"], row["_informix_op"]) for row in replayed],
            [(1, "a", None, "d")],
        )

    def test_a_delete_replay_waits_for_the_schema_step_its_range_needs(self):
        # A delete batch read under one schema is replayed in an update that started after a
        # column was added. Its range needs the step the upsert reader records on its own
        # read; a replay cannot yield for it, so it waits in place until that is recorded.
        bridge = FakeBridge()

        def connector(scope):
            return self.connector(bridge, registration_scope=scope)

        _, checkpoint = connector("update-1").read_table("app.orders", {}, {})
        _, start = connector("update-1").read_table_deletes("app.orders", {}, {})
        bridge.now = 110
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 9, "lsn": 100},
            {
                "op": "DELETE",
                "tx_id": 9,
                "lsn": 101,
                "table": "demo:app.orders",
                "row": {"id": 1, "value": "a"},
            },
            {"op": "COMMIT", "tx_id": 9, "lsn": 102},
            {"op": "TIMEOUT", "lsn": 110},
        ]
        _, end = connector("update-1").read_table_deletes("app.orders", start, {})
        self.assertEqual(end["schema_id"], start["schema_id"])
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 130
        bridge.changes[1] = dict(bridge.changes[1], row={"id": 1, "value": "a", "added": None})
        replaying = connector("update-2")
        replay_options = {}
        waits = []

        def upsert_reads_meanwhile(seconds):
            waits.append(seconds)
            if len(waits) == 1:
                connector("update-2").read_table("app.orders", checkpoint, {})

        with mock.patch.object(informix_module.time, "sleep", side_effect=upsert_reads_meanwhile):
            replayed = list(
                informix_module._replay_between_offsets(
                    start,
                    end,
                    lambda offset: replaying.read_table_deletes(
                        "app.orders", offset, replay_options
                    ),
                    replay_options,
                    replaying.options,
                )
            )

        self.assertEqual([(row["id"], row["_informix_op"]) for row in replayed], [(1, "d")])
        self.assertTrue(waits)

    def test_a_refresh_leaves_out_an_unsupported_column(self):
        informix_module._STATE_VALIDATION_COORDINATOR.unsupported_column_warnings.clear()
        bridge = FakeBridge()
        original = bridge.get_table

        def refreshed_with_unsupported_column(identity):
            raw = original(identity)
            return {
                **raw,
                "columns": [
                    *raw["columns"],
                    {
                        "name": "payload",
                        "type_name": "TEXT",
                        "nullable": True,
                        "cdc_supported": False,
                    },
                ],
            }

        bridge.get_table = refreshed_with_unsupported_column
        connector = self.connector(bridge)

        with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
            rows, _ = connector.read_table("app.orders", {}, {})
            rows = list(rows)
        self.assertEqual(sorted(row["id"] for row in rows), [1, 2])
        self.assertTrue(all("payload" not in row for row in rows))
        self.assertTrue(any("payload (TEXT)" in line for line in logs.output))

    def test_initial_refresh_reclassifies_a_keyless_table_as_append_cdc(self):
        bridge = FakeBridge()
        original = bridge.get_table

        def refreshed_without_primary_key(identity):
            return {**original(identity), "primary_keys": []}

        bridge.get_table = refreshed_without_primary_key
        connector = self.connector(bridge, **{"snapshot.mode": "cdc_only"})

        rows, offset = connector.read_table("app.orders", {}, {})
        self.assertEqual(list(rows), [])
        self.assertEqual(offset["phase"], "stream")
        self.assertIsNotNone(offset["commit_lsn"])

    def test_a_partition_carrying_a_token_prints_it_redacted(self):
        # A .unl split's descriptor carries the staging bearer token for its executor's
        # ranged reads, and Spark prints a partition in a failed task's diagnostics.
        from pyspark.sql.datasource import InputPartition

        split = {"kind": "unl_split", "path": "/Volumes/a/b.unl", "token": "dapi-secret"}
        page = {"kind": "staged_page", "page": 3}

        class TriggerBase:
            pass

        class LakeflowPartitionedStreamReader(_informix_available_now_base(TriggerBase)):
            def __init__(self):
                self.lakeflow_connect = mock.Mock()
                self.options = {"tableName": "members"}

            def partitions(self, start, end):
                return [InputPartition(json.dumps(split)), InputPartition(json.dumps(page))]

        packaged = importlib.import_module("databricks.labs.community_connector.sources.informix")
        for reader_partitions in (
            LakeflowPartitionedStreamReader().partitions({}, {}),
            informix_module._redacted_partitions(
                [InputPartition(json.dumps(split)), InputPartition(json.dumps(page))]
            ),
        ):
            redacted, untouched = reader_partitions
            for shown in (repr(redacted), str(redacted)):
                self.assertNotIn("dapi-secret", shown)
                self.assertIn("<redacted>", shown)
            self.assertEqual(json.loads(redacted.value), split)  # the executor still reads it
            self.assertEqual(json.loads(pickle.loads(pickle.dumps(redacted)).value), split)
            self.assertEqual(json.loads(untouched.value), page)
        self.assertTrue(
            hasattr(packaged.InformixPartitionedStreamReader, "partitions")
        )

    def test_a_partition_carrying_rows_prints_their_count(self):
        # An embedded batch's descriptor carries source rows, up to 16 MiB of them, and
        # Spark prints a partition in a failed task's diagnostics: the log got the rows.
        from pyspark.sql.datasource import InputPartition

        batch = {
            "kind": "embedded",
            "rows": [{"id": 1, "ssn": "123-45-6789"}] * 3,
            "transformed": True,
        }
        page = {"kind": "staged_page", "page": 3}

        redacted, untouched = informix_module._redacted_partitions(
            [InputPartition(json.dumps(batch)), InputPartition(json.dumps(page))]
        )

        for shown in (repr(redacted), str(redacted)):
            self.assertNotIn("123-45-6789", shown)
            self.assertIn("<3 rows redacted>", shown)
            self.assertIn("embedded", shown)
        self.assertEqual(json.loads(redacted.value), batch)  # the executor still reads them
        self.assertEqual(json.loads(pickle.loads(pickle.dumps(redacted)).value), batch)
        self.assertIs(type(untouched), InputPartition)

    def test_a_bounded_replay_reproduces_the_committed_range(self):
        """The fix: the replay reads to `end` and stops, ignoring the row budget.

        The replaying reader carries a budget that would have stopped it at LSN 104,
        which is exactly the shortfall seen in production on 'tw241'. Bounded, it
        must still deliver the whole committed range.
        """

        bridge = FakeBridge()
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.orders", {}, {})
        bridge.changes = list(self._REPLAY_CHANGES)
        original, end = connector.read_table(
            "app.orders", checkpoint, {"max.records.per.batch": "10"}
        )
        original = list(original)

        replay_bridge = FakeBridge()
        replay_bridge.changes = list(self._REPLAY_CHANGES)
        replay_connector = self.connector(replay_bridge)
        reader = self._replay_reader(replay_connector, **{"max.records.per.batch": "2"})

        replayed = list(reader.readBetweenOffsets(checkpoint, end))

        self.assertEqual(len(replayed), len(original))
        self.assertEqual([row["id"] for row in replayed], [1, 2, 3])

    def test_a_bounded_replay_fails_if_the_source_returns_before_its_end(self):
        bridge = FakeBridge()
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.orders", {}, {})
        bridge.changes = list(self._REPLAY_CHANGES[:4])
        reader = self._replay_reader(connector)

        with self.assertRaisesRegex(InformixError, "did not reach its committed end LSN"):
            list(reader.readBetweenOffsets(checkpoint, {**checkpoint, "commit_lsn": "107"}))

    def test_a_delete_replay_never_yields_on_capacity_exhaustion(self):
        connector = self.connector(FakeBridge())
        checkpoint = _stream_offset()
        options = {informix_module._REPLAY_STOP_LSN_OPTION: checkpoint["commit_lsn"]}

        with (
            mock.patch.object(
                connector,
                "_read_stream",
                side_effect=ConnectionCapacityUnavailable("capacity exhausted"),
            ),
            self.assertRaises(ConnectionCapacityUnavailable),
        ):
            connector.read_table_deletes("app.orders", checkpoint, options)

    def test_a_caught_up_contended_replay_does_not_fail(self):
        """The regression that took production down twice.

        A caught-up flow replays a range holding nothing new while carrying
        per-attempt bookkeeping. Two earlier attempts compared offsets here and
        raised, failing flows on 'tw070', 'tw101', 'tw303' and others. Bounding the
        read has no opinion about offset equality, so this must simply return empty.
        """

        connector = self.connector(FakeBridge())
        _, checkpoint = connector.read_table("app.orders", {}, {})
        reader = self._replay_reader(connector)
        contended = dict(checkpoint)
        contended["capacity_pressure"] = 3
        contended["backlog_rank"] = 2
        contended["capacity_retry_count"] = 1

        self.assertEqual(list(reader.readBetweenOffsets(contended, dict(checkpoint))), [])

    def test_a_replay_under_a_new_pipeline_scope_does_not_fail(self):
        """pipeline_scope is per-update, and a replay usually follows a restart."""

        connector = self.connector(FakeBridge())
        _, checkpoint = connector.read_table("app.orders", {}, {})
        reader = self._replay_reader(connector)
        restarted = dict(checkpoint)
        restarted["pipeline_scope"] = "f" * 32

        self.assertEqual(list(reader.readBetweenOffsets(restarted, dict(checkpoint))), [])

    def test_a_replay_without_an_end_position_fails_closed(self):
        """Spark must supply the position the replay is required to reach."""

        bridge = FakeBridge()
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.orders", {}, {})
        bridge.changes = list(self._REPLAY_CHANGES)
        reader = self._replay_reader(connector, **{"max.records.per.batch": "10"})

        with self.assertRaisesRegex(InformixError, "end has no commit_lsn"):
            list(reader.readBetweenOffsets(checkpoint, {}))

    def test_an_advisory_only_range_replays_as_empty(self):
        """Bootstrap bookkeeping advances no source position and has no rows."""

        class TriggerBase:
            pass

        Wrapped = _informix_available_now_base(TriggerBase)

        class LakeflowStreamReader(Wrapped):
            def __init__(inner):  # pylint: disable=no-self-argument
                inner.lakeflow_connect = object()
                inner.options = {}

            def read(inner, start):  # pylint: disable=no-self-argument
                raise AssertionError("an advisory-only range must not read Informix")

        reader = LakeflowStreamReader()

        self.assertEqual(
            list(reader.readBetweenOffsets({}, {"schema_node_fallback_retry_count": 1})),
            [],
        )

    def test_an_initial_replay_fails_if_advisory_progress_stalls(self):
        class TriggerBase:
            pass

        Wrapped = _informix_available_now_base(TriggerBase)

        class LakeflowStreamReader(Wrapped):
            def __init__(inner):  # pylint: disable=no-self-argument
                inner.lakeflow_connect = object()
                inner.options = {"connection.wait.timeout.seconds": "1"}

            def read(inner, start):  # pylint: disable=no-self-argument
                return iter(()), dict(start)

        with (
            mock.patch.object(informix_module.time, "monotonic", side_effect=[100, 100, 101]),
            mock.patch.object(informix_module.time, "sleep"),
            self.assertRaisesRegex(InformixError, "connection wait deadline"),
        ):
            list(
                LakeflowStreamReader().readBetweenOffsets(
                    {"schema_node_fallback_retry_count": 5}, {"commit_lsn": "100"}
                )
            )

    def test_max_schema_fallback_waits_for_upsert_publication(self):
        class TriggerBase:
            pass

        Wrapped = _informix_available_now_base(TriggerBase)

        class LakeflowStreamReader(Wrapped):
            def __init__(inner):  # pylint: disable=no-self-argument
                inner.lakeflow_connect = object()
                inner.options = {"connection.wait.timeout.seconds": "10"}
                inner.calls = 0

            def read(inner, start):  # pylint: disable=no-self-argument
                inner.calls += 1
                if inner.calls < 3:
                    return iter(()), dict(start)
                return iter(({"id": 1},)), {"commit_lsn": "110"}

        reader = LakeflowStreamReader()
        sleep, slept = _sleeps_of_this_thread()
        with (
            mock.patch.object(
                informix_module.time,
                "monotonic",
                side_effect=[100, 100, 100, 100, 100, 100],
            ),
            mock.patch.object(informix_module.time, "sleep", side_effect=sleep),
        ):
            rows = list(
                reader.readBetweenOffsets(
                    {"schema_node_fallback_retry_count": 5}, {"commit_lsn": "100"}
                )
            )

        self.assertEqual(rows, [{"id": 1}])
        self.assertEqual(reader.calls, 3)
        self.assertEqual(len(slept), 2)

    def test_registration_scope_uses_driver_pipeline_and_update_ids(self):
        class TriggerBase:
            pass

        values = {
            "spark.pipelines.pipelineId": "94368468-bc2d-4797-868d-0cb9e19a5610",
            "spark.pipelines.updateId": "5fc90c10-d5d1-489b-afce-1bd9d36544c1",
        }
        spark = types.SimpleNamespace(
            conf=types.SimpleNamespace(get=lambda key, default=None: values.get(key, default))
        )
        Wrapped = _informix_available_now_base(TriggerBase, spark)

        class LakeflowStreamReader(Wrapped):
            def __init__(self):
                self.lakeflow_connect = mock.Mock()
                self.options = {}

        reader = LakeflowStreamReader()
        scope = reader.lakeflow_connect.set_registration_scope.call_args.args[0]
        self.assertEqual(
            scope,
            "94368468-bc2d-4797-868d-0cb9e19a5610" "_@_5fc90c10-d5d1-489b-afce-1bd9d36544c1",
        )

    def test_registration_scope_rejects_malformed_driver_ids(self):
        class TriggerBase:
            pass

        spark = types.SimpleNamespace(
            conf=types.SimpleNamespace(get=lambda key, default=None: "not-a-uuid")
        )
        with self.assertRaisesRegex(ValueError, "canonical UUID"):
            _informix_available_now_base(TriggerBase, spark)

    def test_each_reader_registration_gets_a_fresh_scope(self):
        class TriggerBase:
            pass

        def reader_type(base):
            class LakeflowStreamReader(base):
                def __init__(self):
                    self.lakeflow_connect = mock.Mock()
                    self.options = {}

            return LakeflowStreamReader

        first_type = reader_type(_informix_available_now_base(TriggerBase))
        second_type = reader_type(_informix_available_now_base(first_type.__bases__[0]))
        first = first_type()
        second = second_type()

        first_scope = first.lakeflow_connect.set_registration_scope.call_args.args[0]
        second_scope = second.lakeflow_connect.set_registration_scope.call_args.args[0]
        self.assertRegex(first_scope, r"^[0-9a-f]{32}$")
        self.assertRegex(second_scope, r"^[0-9a-f]{32}$")
        self.assertNotEqual(first_scope, second_scope)

    def test_retention_and_truncate_fail_explicitly(self):
        bridge = FakeBridge()
        bridge.minimum = 91
        connector = self.connector(bridge)
        with self.assertRaises(LogRetentionError):
            connector.read_table("app.orders", _stream_offset(), {})
        bridge.minimum = 1
        bridge.now = 200
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 1, "lsn": 100},
            {"op": "TRUNCATE", "tx_id": 1, "lsn": 101, "table": "app.orders"},
            {"op": "COMMIT", "tx_id": 1, "lsn": 102},
        ]
        connector = self.connector(bridge)
        with self.assertRaises(UnsupportedChangeError):
            connector.read_table("app.orders", _stream_offset(), {})

    def test_a_replay_lands_on_a_quiet_end_once_the_log_reader_passes_it(self):
        bridge = self._PollBridge({100: [{"op": "TIMEOUT", "lsn": 140}]})
        bridge.now = 150
        connector = self.connector(bridge)
        start = _stream_offset(100)
        quiet_end = {**start, "commit_lsn": "120", "change_lsn": "120", "begin_lsn": "120"}
        rows = informix_module._replay_between_offsets(
            start,
            quiet_end,
            lambda offset: connector.read_table("app.orders", offset, options),
            options := {},
            connector.options,
        )
        self.assertEqual(list(rows), [])

    def test_a_replay_lands_on_a_quiet_end_with_later_commits_in_the_log(self):
        # Regression (cycle 4, tw241): a triggered read went idle with nothing open and
        # moved its offset to where the log reader stopped, 120, past its last commit,
        # 105; the update was cancelled before Spark committed that batch. By the replay
        # the log held a later commit, 130, so the poll crossed the replay's bound
        # instead of going idle -- and the replay ended at 105 on every attempt, short of
        # 120. Crossing the bound proves every transaction up to it was delivered.
        bridge = self._PollBridge(
            {
                100: self._tx(8, 101, {"id": 3, "value": "c"}, 105)
                + self._tx(9, 125, {"id": 4, "value": "d"}, 130)
                + [{"op": "TIMEOUT", "lsn": 150}],
            }
        )
        bridge.now = 150
        connector = self.connector(bridge)
        start = _stream_offset(100)
        quiet_end = {**start, "commit_lsn": "120", "change_lsn": "120", "begin_lsn": "120"}
        rows = informix_module._replay_between_offsets(
            start,
            quiet_end,
            lambda offset: connector.read_table("app.orders", offset, options),
            options := {},
            connector.options,
        )
        self.assertEqual([row["id"] for row in rows], [3])

    def test_a_replay_still_fails_short_of_its_end_while_a_transaction_is_open(self):
        # The original read went idle at 120 with nothing open, so a transaction open
        # with its BEGIN below 120 is one the replay cannot account for: fail closed.
        bridge = self._PollBridge(
            {
                100: [
                    {"op": "BEGIN", "tx_id": 8, "lsn": 110},
                    {"op": "INSERT", "tx_id": 8, "lsn": 111, "row": {"id": 3, "value": "c"}},
                ]
                + self._tx(9, 125, {"id": 4, "value": "d"}, 130)
                + [{"op": "TIMEOUT", "lsn": 150}],
            }
        )
        bridge.now = 150
        connector = self.connector(bridge)
        start = _stream_offset(100)
        quiet_end = {**start, "commit_lsn": "120", "change_lsn": "120", "begin_lsn": "120"}
        with self.assertRaisesRegex(InformixError, "did not reach its committed end LSN 120"):
            list(
                informix_module._replay_between_offsets(
                    start,
                    quiet_end,
                    lambda offset: connector.read_table("app.orders", offset, options),
                    options := {},
                    connector.options,
                )
            )

    def test_a_replay_fails_when_its_end_transaction_never_arrives(self):
        # The committed end is transaction 7's commit at 120, but the log the replay
        # reads has no such transaction: landing on 120 would drop its rows.
        bridge = self._PollBridge(
            {
                100: self._tx(8, 101, {"id": 3, "value": "c"}, 105)
                + self._tx(9, 125, {"id": 4, "value": "d"}, 130)
                + [{"op": "TIMEOUT", "lsn": 150}],
            }
        )
        bridge.now = 150
        connector = self.connector(bridge)
        start = _stream_offset(100)
        tx_end = {**start, "commit_lsn": "120", "change_lsn": "120", "begin_lsn": "115", "tx_id": 7}
        with self.assertRaisesRegex(InformixError, "did not reach its committed end transaction 7"):
            list(
                informix_module._replay_between_offsets(
                    start,
                    tx_end,
                    lambda offset: connector.read_table("app.orders", offset, options),
                    options := {},
                    connector.options,
                )
            )

    def test_the_first_reader_takes_the_trigger_boundary_it_elected_at_once(self):
        # The publish returns the elected record: no pause and second read to learn it.
        connector = self.connector(FakeBridge())
        _, checkpoint = connector.read_table("app.orders", {}, {})
        table = Table.parse(_table(), "demo")
        with (
            mock.patch.object(
                informix_module, "_sleep_with_backoff", side_effect=AssertionError("slept")
            ),
            mock.patch.object(
                connector, "_read_immutable_head", wraps=connector._read_immutable_head
            ) as reads,
        ):
            high_water, generation = connector._shared_trigger_boundary(table, checkpoint)
        self.assertEqual(high_water, 90)
        self.assertRegex(generation, "^[0-9a-f]{32}$")
        self.assertEqual(reads.call_count, 1)

    def test_divergent_trigger_predecessors_share_current_update_boundary(self):
        bridge = FakeBridge()
        _, seed = self.connector(bridge).read_table("app.orders", {}, {})
        upsert_checkpoint = {
            **seed,
            "trigger_generation": "a" * 32,
            "trigger_high_water": seed["commit_lsn"],
        }
        delete_checkpoint = {
            **seed,
            "trigger_generation": "b" * 32,
            "trigger_high_water": seed["commit_lsn"],
        }
        bridge.now = 125
        upsert = self.connector(bridge)
        upsert.prepare_for_trigger_available_now()
        upsert.read_table("app.orders", upsert_checkpoint, {})
        delete = self.connector(FakeBridge())
        table = Table.parse(_table(), "demo")
        recovered = delete._shared_trigger_boundary(table, delete_checkpoint)

        self.assertEqual(recovered, upsert._trigger_boundaries[table.identity][:2])

    def test_delete_schema_transition_yields_without_holding_a_slot(self):
        """A delete reader must not sleep on a held slot waiting for the upsert reader.

        Reaching _schema_transition has already acquired a connection slot (the
        schema refresh in _read_stream connects first), and the upsert reader that
        must publish the transition needs a slot of its own. Because both channels
        can claim every slot at the default reservation of 0, waiting here while
        holding one is a genuine deadlock. The reader must yield instead.
        """

        class SlotTrackingBridge(FakeBridge):
            def __init__(self):
                super().__init__()
                self.slot_held = False
                self.slot_held_while_waiting = []

            def _connect(self):
                self.slot_held = True

            def get_table(self, identity):
                self._connect()
                return super().get_table(identity)

            def current_lsn(self):
                self._connect()
                return super().current_lsn()

            def minimum_lsn(self):
                self._connect()
                return super().minimum_lsn()

            def release_connection(self):
                self.slot_held = False
                return super().release_connection()

        bridge = SlotTrackingBridge()
        _, checkpoint = self.connector(bridge).read_table("app.orders", {}, {})
        # Evolve the schema so the delete reader takes the transition path.
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 120
        delete = self.connector(bridge)

        def record_wait(deadline, delay):
            bridge.slot_held_while_waiting.append(bridge.slot_held)
            raise AssertionError("the delete channel must not wait for a schema transition")

        with mock.patch.object(informix_module, "_sleep_with_backoff", record_wait):
            with mock.patch.object(informix_module.time, "sleep"):
                rows, offset = delete.read_table_deletes("app.orders", checkpoint, {})

        self.assertEqual(list(rows), [])
        self.assertEqual(bridge.slot_held_while_waiting, [])
        self.assertFalse(bridge.slot_held)
        self.assertEqual(offset["schema_transition_retry_count"], 1)
        self.assertEqual(
            {key: value for key, value in offset.items() if key != "schema_transition_retry_count"},
            checkpoint,
        )

    def test_upsert_schema_transition_still_waits_for_its_own_publication(self):
        """The owner keeps its retry loop: it is the writer, not a waiter."""

        bridge = FakeBridge()
        connector = self.connector(bridge)
        table = Table.parse(_table(), "demo")
        _, checkpoint = connector.read_table("app.orders", {}, {})
        waits = []

        original = informix_module._sleep_with_backoff

        def spy(deadline, delay):
            waits.append(delay)
            return original(deadline, delay)

        # An owner whose publication keeps losing to a concurrent writer must
        # still retry rather than yield; only the non-owner path fast-outs.
        with mock.patch.object(informix_module, "_sleep_with_backoff", spy):
            with mock.patch.object(connector, "_read_immutable_head", return_value=None):
                with self.assertRaisesRegex(InformixError, "Schema history .* is missing"):
                    connector._schema_transition(table, checkpoint["schema_id"], 100, owner=True)

    def test_a_replayed_first_batch_on_a_full_refreshs_own_start_lands_on_its_end(self):
        # Spark replays the batch that took the update's start, in the same update after a
        # driver restart or in the next one: it lands at or past the end it logged.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        reader(2, "full_refresh").read_table("app.orders", {}, {})
        bridge.now = 120
        _, seeded = reader(3, "full_refresh").read_table_deletes("app.orders", {}, {})
        self.assertEqual(seeded["commit_lsn"], "120")
        reader(3, "full_refresh").read_table("app.orders", {}, {})
        for update, request in ((3, "full_refresh"), (4, "continue")):
            with self.subTest(update=update):
                replaying = reader(update, request)
                options: dict[str, str] = {}

                rows = informix_module._replay_between_offsets(
                    {},
                    seeded,
                    lambda offset, replaying=replaying, options=options: (
                        replaying.read_table_deletes("app.orders", offset, options)
                    ),
                    options,
                    replaying.options,
                )

                self.assertEqual(list(rows), [])

    def test_an_own_start_sent_back_above_its_position_reads_on(self):
        # With no floor, the upsert reader's start sent the position back (477) to that
        # start, above it: the deletes between were skipped, and a replay of the batch, which
        # read nothing, could not be told from one that read on, once a later update's floor
        # had replaced the one beside the seed. No start below the position is known, so it
        # reads on, and so do its replays.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        _, seeded = self._own_start_sent_back(bridge, reader, 130)
        bridge.now = 140
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 124},
            {"op": "DELETE", "tx_id": 7, "lsn": 125, "row": {"id": 1, "value": "a"}},
            {"op": "COMMIT", "tx_id": 7, "lsn": 126},
        ]

        with self.assertNoLogs(informix_modules.LOGGER, level="WARNING"):
            rows, on = reader(4).read_table_deletes("app.orders", seeded, {})

        self.assertEqual([(row["id"], row["_informix_op"]) for row in rows], [(1, "d")])
        self.assertNotIn("floor_seed", on)
        self.assertNotIn("seed_floor", on)
        bridge.now = 200
        for update in (4, 5, 7):
            if update == 7:
                # A later update's snapshot publishes a floor before the replay.
                reader(6, "full_refresh").read_table("app.orders", {}, {})
            with self.subTest(update=update):
                replaying = reader(update)
                options: dict[str, str] = {}

                rows = informix_module._replay_between_offsets(
                    seeded,
                    on,
                    lambda offset, replaying=replaying, options=options: (
                        replaying.read_table_deletes("app.orders", offset, options)
                    ),
                    options,
                    replaying.options,
                )

                self.assertEqual([(row["id"], row["_informix_op"]) for row in rows], [(1, "d")])

    def test_a_floor_seed_started_again_above_its_position_is_not_read_in_a_replay(self):
        # The new floor's update had published its start, so the reader started again at
        # it, above the position and unmarked; a replay took that for a read on once a
        # third floor had come, and read the deletes after the old position again.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        reader(2, "full_refresh").read_table("app.orders", {}, {})
        _, seeded = reader(4).read_table_deletes("app.orders", {}, {})
        bridge.now = 150
        reader(5, "full_refresh").read_table("app.orders", {}, {})
        later = reader(5)
        _, again = later.read_table_deletes("app.orders", seeded, {})
        self.assertEqual(again["commit_lsn"], "150")
        bridge.now = 200
        reader(6, "full_refresh").read_table("app.orders", {}, {})
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 104},
            {"op": "DELETE", "tx_id": 7, "lsn": 105, "row": {"id": 1, "value": "a"}},
            {"op": "COMMIT", "tx_id": 7, "lsn": 106},
        ]
        replaying = reader(7)
        options: dict[str, str] = {}

        rows = informix_module._replay_between_offsets(
            seeded,
            again,
            lambda offset: replaying.read_table_deletes("app.orders", offset, options),
            options,
            replaying.options,
        )

        self.assertEqual(list(rows), [])

    def test_a_replayed_seed_or_restart_batch_reads_nothing(self):
        # A seed batch, replayed before the upsert reader had published, read again: from no
        # position in the next update it waited until its deadline (2), or read on from an
        # older floor and emitted deletes its batch never had; and a batch that started
        # again below its seeded position fell short of its end (5).
        for start, end in (
            ({}, dict(_stream_offset(120), floor_seed=f"{uuid.UUID(int=1)}_@_{uuid.UUID(int=3)}")),
            (
                dict(_stream_offset(120), floor_seed=f"{uuid.UUID(int=1)}_@_{uuid.UUID(int=3)}"),
                _stream_offset(85),
            ),
            # One that started again and seeded at another floor, above its position.
            (
                dict(_stream_offset(120), floor_seed=f"{uuid.UUID(int=1)}_@_{uuid.UUID(int=3)}"),
                dict(_stream_offset(150), floor_seed=f"{uuid.UUID(int=1)}_@_{uuid.UUID(int=5)}"),
            ),
        ):
            with self.subTest(start=start.get("commit_lsn"), end=end["commit_lsn"]):
                calls = []

                def read(offset, calls=calls):
                    calls.append(offset)
                    raise AssertionError("a batch with no rows is not read again")

                rows = informix_module._replay_between_offsets(start, end, read, {}, {})

                self.assertEqual((list(rows), calls), ([], []))

    def test_a_replay_of_a_reset_delete_position_waits_for_its_start(self):
        # Replayed, a floor-seeded position whose floor was replaced starts again and may
        # wait for the upsert start before it reaches the end Spark logged. A wait with no
        # position was taken for a replay that had lost its own.
        start = dict(_stream_offset(100), floor_seed=f"{uuid.UUID(int=1)}_@_{uuid.UUID(int=2)}")
        end = _stream_offset(130)
        reads = [({}, {"schema_node_fallback_retry_count": 1}), ({}, _stream_offset(130))]

        def read(offset):
            rows, reached = reads.pop(0)
            return iter([rows] if rows else []), dict(reached)

        self.assertEqual(
            list(informix_module._replay_between_offsets(start, end, read, {}, {})), []
        )
        self.assertEqual(reads, [])

    def test_a_delete_reader_past_the_log_starts_at_the_resnapshots_floor(self):
        # auto_snapshot resnapshotted the upsert flow's expired checkpoint in update 2, at
        # 150. The delete flow, expired too, took only its own update's boundary: none, where
        # the upsert reader had committed the resnapshot in update 2 and resumed from it, so
        # it waited (427) every update; or a newer one, where update 3 replayed the batch,
        # while Spark went on from 150 and the deletes between were skipped. It starts at
        # the floor.
        for replayed in (False, True):
            with self.subTest(replayed=replayed):
                bridge = FakeBridge()
                bridge.minimum, bridge.now = 91, 150
                reader = self._floor_updates(bridge)
                checkpoint = _stream_offset(90)
                checkpoint["pipeline_scope"] = f"{uuid.UUID(int=21)}_@_{uuid.UUID(int=1)}"
                options = {"snapshot.mode": "auto_snapshot", "snapshot.page.size": "1"}
                _, end = reader(2).read_table("app.orders", dict(checkpoint), dict(options))
                self.assertEqual(end["commit_lsn"], "150")
                bridge.now = 170
                later = reader(3)
                if replayed:
                    replay_options = dict(options)
                    list(
                        informix_module._replay_between_offsets(
                            checkpoint,
                            end,
                            lambda offset, later=later, replay_options=replay_options: (
                                later.read_table("app.orders", offset, replay_options)
                            ),
                            replay_options,
                            later.options,
                        )
                    )

                _, seed = later.read_table_deletes("app.orders", dict(checkpoint), dict(options))

                self.assertEqual(seed["commit_lsn"], "150")

    def test_a_replayed_delete_move_below_the_expired_commit_lands(self):
        # An open transaction's begin expired while the checkpoint's commit, 140, is still
        # in the log, and the reader moved to the floor at 120, below it. Replayed, that
        # move read as a wait, which stays at 140 and so never reached its end (5).
        bridge = FakeBridge()
        bridge.minimum, bridge.now = 91, 170
        start = dict(_stream_offset(140), begin_lsn="90")
        end = _stream_offset(120)
        options = {"snapshot.mode": "auto_snapshot"}
        replaying = self.connector(bridge)

        with self.assertLogs(informix_modules.LOGGER, level="WARNING"):
            replayed = list(
                informix_module._replay_between_offsets(
                    start,
                    end,
                    lambda offset: replaying.read_table_deletes("app.orders", offset, options),
                    options,
                    replaying.options,
                )
            )

        self.assertEqual(replayed, [])

    def test_a_retry_yields_range_replays_as_nothing(self):
        # A yield for capacity or a dropped mount ends where it starts, a retry count apart.
        # Replayed, it read from the start, and with the log recycled past it since,
        # auto_snapshot snapshotted the table again for a batch that held no rows.
        start = _stream_offset(100)
        for field in ("capacity_retry_count", "dropped_mount_retry_count"):
            with self.subTest(field):
                end = {**start, field: 2}
                self.assertTrue(informix_module._range_emits_nothing(start, end))
                self.assertTrue(informix_module._range_emits_nothing({**start, field: 1}, end))

                def read(offset):
                    raise AssertionError("nothing to read")

                self.assertEqual(
                    list(informix_module._replay_between_offsets(start, end, read, {}, {})), []
                )
        moved = {**_stream_offset(120), "capacity_retry_count": 1}
        self.assertFalse(informix_module._range_emits_nothing(start, moved))

    def test_a_reset_delete_positions_wait_replays_as_nothing(self):
        # The floor replaced, a floor-seeded position starts again and waits on advisory
        # fields alone. Spark logs that range from the positional start; replayed or planned
        # again, its end has no position to reach (1). It held no rows.
        seed = f"{uuid.UUID(int=1)}_@_{uuid.UUID(int=2)}"
        start = dict(_stream_offset(100), floor_seed=seed)
        wait = {"schema_node_fallback_retry_count": 1}
        self.assertTrue(informix_module._range_emits_nothing(start, wait))
        self.assertFalse(informix_module._range_emits_nothing(_stream_offset(100), wait))

        def read(offset):
            raise AssertionError("nothing to read")

        self.assertEqual(
            list(informix_module._replay_between_offsets(start, wait, read, {}, {})), []
        )
