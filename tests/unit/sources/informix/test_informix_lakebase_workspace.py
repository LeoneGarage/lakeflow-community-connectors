"""Tests of lakebase_workspace.py.

The workspace API calls the connector's state needs: provisioning, roles, the Files API and
tokens.
"""

from __future__ import annotations

import glob
import json
import os
import uuid
from unittest import mock

from informix_test_support import (
    FakeBridge,
    LakeflowContractCase,
    _schema_fingerprint,
    _stream_offset,
    _table,
    informix_module,
    informix_modules,
)


class LakebaseWorkspaceContractTests(LakeflowContractCase):
    """The contract suite's tests of lakebase_workspace: run against the in-memory bridge."""

    def test_a_staging_provider_is_one_explicit_token_and_takes_new_bootstraps_up(self):
        # Another explicit token is another identity: its own provider and minted token.
        # The same identity's provider takes up the bootstrap credential the reader has now,
        # so a token the Files API rejects is replaced through a credential still valid.
        options = {"lakebase.workspace.host": "https://ws", "lakebase.workspace.token": "t1"}
        first = self.connector(FakeBridge(), **options)
        provider = first._build_staging_credential_provider(required=True)
        other = self.connector(FakeBridge(), **{**options, "lakebase.workspace.token": "t2"})
        self.assertIsNot(other._build_staging_credential_provider(required=True), provider)

        self.assertIs(
            self.connector(FakeBridge(), **options)._build_staging_credential_provider(
                required=True
            ),
            provider,
        )

        def runtime(token):
            return mock.patch.object(
                informix_module, "_workspace_credentials", return_value=("https://ws", token)
            )

        with runtime("captured-first"):
            ambient = self.connector(FakeBridge())._build_staging_credential_provider(required=True)
        with runtime("captured-since"):
            again = self.connector(FakeBridge())._build_staging_credential_provider(required=True)
        self.assertIs(again, ambient)
        self.assertEqual(ambient._bootstrap_token, "captured-since")

    def test_an_explicit_token_without_a_host_is_an_identity_of_its_own(self):
        # A token is explicit with the host left to the runtime too: taken for the runtime's
        # own credential, it shared that provider, and the first connection's token minted
        # for the second.
        def runtime(token):
            return mock.patch.object(
                informix_module, "_workspace_credentials", return_value=("https://ws", token)
            )

        with runtime("ambient"):
            ambient = self.connector(FakeBridge())._build_staging_credential_provider(required=True)
        with runtime("t1"):
            explicit = self.connector(
                FakeBridge(), **{"lakebase.workspace.token": "t1"}
            )._build_staging_credential_provider(required=True)
        self.assertIsNot(explicit, ambient)

    def test_a_delete_streams_reads_keep_the_staging_token_chain_fresh(self):
        # A delete reader stages its spilled transactions' pages through the same transport,
        # but only an upsert read kept the chain going: begun after the starting credential
        # had lapsed, its first mint was refused, and it staged over FUSE from then on.
        connector = self.connector(FakeBridge())
        with mock.patch.object(connector, "_keep_staging_credential") as keep:
            connector.read_table_deletes("app.orders", _stream_offset(), {})
        keep.assert_called_once_with()

    def test_a_staging_provider_asks_through_the_reader_that_last_took_it_up(self):
        # One provider a process and update outlives the reader that made it. What it
        # keeps of a reader is replaced by each reader that takes it up, so it never asks
        # through one closed since.
        provider = informix_module.StagingCredentialProvider("https://ws", "token", "pipe")
        first, second = (lambda: True), (lambda: False)
        provider.sweep_claim(first)
        provider.sweep_claim(second)
        self.assertIs(provider._sweeps_earlier_updates, second)
        provider.sweep_claim(None)
        self.assertIsNone(provider._sweeps_earlier_updates)

    def test_the_driver_captures_its_workspace_credential_again_once_it_is_old(self):
        # Captured once per update, or once per session outside a pipeline: the ambient
        # token lasts about two days, and a process first reaching the control plane after
        # that (a restarted flow, say) was handed the expired one. Also when a connector is
        # pickled for a worker, which asks with no session. A process that was handed the
        # credentials has no capture time, and hands the same on.
        session = mock.Mock()
        session.conf.get.return_value = None
        saved = dict(informix_module._INFORMIX_REGISTRATION_CONTEXT)
        self.addCleanup(informix_module._INFORMIX_REGISTRATION_CONTEXT.update, saved)
        self.addCleanup(informix_module._CREDENTIAL_CAPTURED.clear)
        informix_module._INFORMIX_REGISTRATION_CONTEXT.update({"scope": "a" * 32, "request": None})
        for asker in (session, None):
            with self.subTest(session=asker is not None):
                informix_module._CREDENTIAL_CAPTURED.update(at=1000.0, pid=os.getpid())
                with mock.patch.object(informix_module, "capture_workspace_credentials") as capture:
                    with mock.patch.object(informix_module.time, "monotonic", return_value=1500.0):
                        informix_module._driver_registration(asker)
                    capture.assert_not_called()
                    with mock.patch.object(informix_module.time, "monotonic", return_value=1900.0):
                        informix_module._driver_registration(asker)
                    capture.assert_called_once()
                self.assertEqual(informix_module._CREDENTIAL_CAPTURED["at"], 1900.0)
        self.assertEqual(informix_module._INFORMIX_REGISTRATION_CONTEXT["scope"], "a" * 32)
        informix_module._CREDENTIAL_CAPTURED.clear()
        with mock.patch.object(informix_module, "capture_workspace_credentials") as capture:
            with mock.patch.object(informix_module.time, "monotonic", return_value=9000.0):
                informix_module._driver_registration(None)
        capture.assert_not_called()
        # The merged file's globals carry the capture time to every process with its code:
        # only the process that captured captures again, a worker has no identity to.
        informix_module._CREDENTIAL_CAPTURED.update(at=1000.0, pid=os.getpid() + 1)
        with mock.patch.object(informix_module, "capture_workspace_credentials") as capture:
            with mock.patch.object(informix_module.time, "monotonic", return_value=9000.0):
                informix_module._driver_registration(None)
        capture.assert_not_called()

    def test_a_merged_connector_captures_its_credential_again_when_pickled(self):
        # The merged file's globals carry the registration; it was never captured again,
        # as it had no capture time, and a worker first reaching the control plane after
        # the token's hour was handed the expired one.
        connector = self.connector(FakeBridge())
        module = informix_module
        self.addCleanup(module._CREDENTIAL_CAPTURED.clear)
        module._CREDENTIAL_CAPTURED.update(at=1000.0, pid=os.getpid())
        with (
            mock.patch.object(module, "_GENERATED_TRIGGER_BASE", object()),
            mock.patch.dict(
                module._INFORMIX_REGISTRATION_CONTEXT, {"scope": "a" * 32, "request": None}
            ),
            mock.patch.object(module, "capture_workspace_credentials") as capture,
            mock.patch.object(module.time, "monotonic", return_value=9000.0),
        ):
            state = connector.__getstate__()
        capture.assert_called_once()
        self.assertNotIn("_driver_registration", state)

    def test_the_pipelines_api_is_asked_about_an_update_with_the_captured_credentials(self):
        from databricks.labs.community_connector.sources.informix import lakebase_state

        captured = {"host": "https://workspace.invalid", "token": "captured-for-the-test"}
        with mock.patch.object(lakebase_state, "capture_workspace_credentials", return_value={}):
            self.assertIsNone(lakebase_state.pipeline_update("p", "u"))
        with (
            mock.patch.object(
                lakebase_state, "capture_workspace_credentials", return_value=captured
            ),
            mock.patch.object(lakebase_state._WorkspaceApi, "request", autospec=True) as request,
        ):
            request.return_value = {"update": {"full_refresh": True, "cause": "API_CALL"}}
            self.assertEqual(
                lakebase_state.pipeline_update("p", "u"),
                {"full_refresh": True, "cause": "API_CALL"},
            )
            self.assertEqual(request.call_args.args[1:], ("GET", "/api/2.0/pipelines/p/updates/u"))
            # Anything but an update, and any failure, is "cannot say": never an error.
            request.return_value = {"error": "no"}
            self.assertIsNone(lakebase_state.pipeline_update("p", "u"))
            request.return_value = None
            self.assertIsNone(lakebase_state.pipeline_update("p", "u"))
            request.side_effect = lakebase_state.WorkspaceHttpError("forbidden", 403)
            self.assertIsNone(lakebase_state.pipeline_update("p", "u"))

    def test_a_full_refresh_discards_a_failed_index_scan(self):
        for number, (request, reason) in enumerate(
            (
                ("full_refresh", "this update is a full refresh"),
                (None, "the pipelines API does not say what this update was started for"),
            )
        ):
            # A pipeline of its own each time: the state store outlives the staged files.
            pipeline = uuid.UUID(int=70 + number)
            scopes = [f"{pipeline}_@_{uuid.UUID(int=update)}" for update in (2, 3)]
            pointers = os.path.join(
                self._shared_state.name, "**", "snapshot-scan", f"{pipeline}.json"
            )
            with self.subTest(request=request):
                bridge, options, cursors = self._failed_index_scan(scopes[0])
                (pointer,) = glob.glob(pointers, recursive=True)
                with open(pointer, encoding="utf-8") as handle:
                    self.assertEqual(json.load(handle)["scope"], scopes[0])
                refresh = self.connector(bridge)
                refresh.set_registration_scope(scopes[1])
                refresh.set_update_request(request)
                with self.assertLogs(informix_modules.LOGGER, "INFO") as logs:
                    ids, offset = self._snapshot_ids(refresh, options)
                # It reads the table from its first row, under its own scope. Once its
                # snapshot is being served no record is left: the earlier pages, and its
                # own, are no one's to take up.
                self.assertEqual(ids, [1, 2, 3, 4, 5, 6, 7])
                self.assertEqual(cursors, [None, [2], [4], [6]])
                self.assertEqual(offset["pipeline_scope"], scopes[1])
                self.assertTrue(
                    any(
                        f"scan an earlier update of this pipeline began ({reason})" in line
                        for line in logs.output
                    )
                )
                self.assertEqual(glob.glob(pointers, recursive=True), [])

    def test_what_an_update_was_started_for_comes_from_the_pipelines_api(self):
        # Spark gives an update no setting that says it is a full refresh (probed on
        # serverless: only spark.pipelines.updateId differs). The pipelines API does, and an
        # automatic retry of a failed full refresh still carries the flag, with its cause. A
        # selective refresh is told apart: the tables it does not name keep their
        # checkpoints, so a delete reader takes an update's start only in a whole one.
        for update, expected in (
            ({"full_refresh": True, "cause": "API_CALL"}, "full_refresh"),
            ({"full_refresh": True, "cause": "USER_ACTION"}, "full_refresh"),
            ({"full_refresh": True, "cause": "RETRY_ON_FAILURE"}, "continue"),
            (
                {"full_refresh": False, "full_refresh_selection": ["t"], "cause": "API_CALL"},
                "selective_refresh",
            ),
            (
                {
                    "full_refresh": False,
                    "full_refresh_selection": ["t"],
                    "cause": "RETRY_ON_FAILURE",
                },
                "continue",
            ),
            ({"full_refresh": False, "cause": "API_CALL"}, "continue"),
            # By source file, from an editor's "run file with full refresh".
            (
                {"full_refresh": False, "full_refresh_selection_by_path": ["f.py"]},
                "selective_refresh",
            ),
            # A full refresh with a selection resets only some tables.
            ({"full_refresh": True, "full_refresh_selection": ["t"]}, "selective_refresh"),
            ({"full_refresh": True, "refresh_selection": ["t"]}, "selective_refresh"),
            ({"refresh_selection": ["t"]}, "continue"),
            ({"refresh_selection_by_path": ["f.py"]}, "continue"),
            ({}, "continue"),
            (None, None),
        ):
            with mock.patch.object(informix_module, "pipeline_update", return_value=update) as ask:
                self.assertEqual(informix_module._update_request("p", "u"), expected)
            ask.assert_called_once_with("p", "u")

    def test_rest_transport_writes_pages_via_files_api(self):
        created: list = []

        class _FakeFilesApi:
            def keep_fresh(self):
                pass

            def __init__(self, host, provider):
                self.puts: list = []
                created.append(self)

            def put(self, path, data):
                # Persist to the staging path so the connector's FUSE read-back finds
                # it -- mirroring production, where a REST write and a FUSE read address
                # the same Volume file.
                self.puts.append((path, data))
                os.makedirs(os.path.dirname(path), mode=0o700, exist_ok=True)
                with open(path, "wb") as handle:
                    handle.write(data)

        def _fake_provider(*_a, **_k):
            provider = mock.Mock()
            provider.bearer.return_value = "tok"
            return provider

        with (
            mock.patch.object(informix_module, "WorkspaceFilesApi", _FakeFilesApi),
            mock.patch.object(informix_module, "StagingCredentialProvider", _fake_provider),
        ):
            connector, _ = self._keyless_connector(
                **{
                    "snapshot.staging.transport": "rest",
                    "lakebase.workspace.host": "https://ws",
                    "lakebase.workspace.token": "boot",
                }
            )
            options = dict(self.APPEND, **{"snapshot.mode": "initial"})
            connector.read_table("app.orders", {}, options)

        self.assertTrue(created, "the REST files client was never built")
        self.assertTrue(created[0].puts, "no snapshot page was written via the Files API")
        path, data = created[0].puts[0]
        self.assertTrue(path.endswith("/data.json.gz"), path)
        self.assertEqual(data[:2], b"\x1f\x8b", "staged page must be gzip")

    def test_auto_transport_falls_back_to_fuse_when_token_unavailable(self):
        def _unavailable_provider(*_a, **_k):
            provider = mock.Mock()
            provider.bearer.side_effect = informix_module.StagingTokenUnavailable("disabled")
            return provider

        with mock.patch.object(informix_module, "StagingCredentialProvider", _unavailable_provider):
            connector, _ = self._keyless_connector(
                **{
                    "snapshot.staging.transport": "auto",
                    "lakebase.workspace.host": "https://ws",
                    "lakebase.workspace.token": "boot",
                }
            )
            options = dict(self.APPEND, **{"snapshot.mode": "initial"})
            rows, _ = connector.read_table("app.orders", {}, options)

        # Fell back to FUSE and still staged the history successfully.
        self.assertEqual(len(list(rows)), 2)
        self.assertIsNone(connector._staging_files_api)

    def test_rest_transport_keeps_failing_on_an_unrecoverable_401(self):
        with self.assertRaises(informix_module.WorkspaceHttpError):
            self._rejecting_transport_read("rest")

    def test_rest_transport_fails_when_the_first_mint_gets_a_401(self):
        with self.assertRaises(informix_module.WorkspaceHttpError):
            self._expired_bootstrap_read("rest")

    def test_rest_transport_hard_fails_when_token_unavailable(self):
        def _unavailable_provider(*_a, **_k):
            provider = mock.Mock()
            provider.bearer.side_effect = informix_module.StagingTokenUnavailable("disabled")
            return provider

        with mock.patch.object(informix_module, "StagingCredentialProvider", _unavailable_provider):
            connector, _ = self._keyless_connector(
                **{
                    "snapshot.staging.transport": "rest",
                    "lakebase.workspace.host": "https://ws",
                    "lakebase.workspace.token": "boot",
                }
            )
            options = dict(self.APPEND, **{"snapshot.mode": "initial"})
            with self.assertRaises(informix_module.StagingTokenUnavailable):
                connector.read_table("app.orders", {}, options)

    def test_pipelining_engages_only_for_keyless_rest_drains(self):
        # The gate is the drain's scan keys, not the table's key: () is a positional
        # drain (a keyless table, or a keyed one on snapshot.scan=cursor).
        keyless = ()
        keyed = ("id",)

        def _fake_provider(*_a, **_k):
            provider = mock.Mock()
            provider.bearer.return_value = "tok"
            return provider

        class _FakeFilesApi:
            def keep_fresh(self):
                pass

            def __init__(self, host, provider):
                pass

            def put(self, path, data):
                pass

        rest_opts = {
            "snapshot.staging.transport": "rest",
            "lakebase.workspace.host": "https://ws",
            "lakebase.workspace.token": "boot",
        }
        with (
            mock.patch.object(informix_module, "StagingCredentialProvider", _fake_provider),
            mock.patch.object(informix_module, "WorkspaceFilesApi", _FakeFilesApi),
        ):
            rest, _ = self._keyless_connector(**rest_opts)
            self.assertTrue(
                rest._should_pipeline_staging(keyless), "keyless REST drain should pipeline"
            )
            self.assertFalse(rest._should_pipeline_staging(keyed), "keyset drains are out of scope")

            off, _ = self._keyless_connector(
                **dict(rest_opts, **{"snapshot.staging.pipeline": "false"})
            )
            self.assertFalse(off._should_pipeline_staging(keyless), "the option must disable it")

        fuse, _ = self._keyless_connector(**{"snapshot.staging.transport": "fuse"})
        self.assertFalse(
            fuse._should_pipeline_staging(keyless),
            "pipelining FUSE writes would worsen the very issue REST avoids",
        )

    def test_rest_keyless_drain_pipelines_multiple_pages_without_loss(self):
        created: list = []

        class _FakeFilesApi:
            def keep_fresh(self):
                pass

            def __init__(self, host, provider):
                self.puts: list = []
                created.append(self)

            def put(self, path, data):
                self.puts.append(path)
                os.makedirs(os.path.dirname(path), mode=0o700, exist_ok=True)
                with open(path, "wb") as handle:
                    handle.write(data)

        def _fake_provider(*_a, **_k):
            provider = mock.Mock()
            provider.bearer.return_value = "tok"
            return provider

        with (
            mock.patch.object(informix_module, "WorkspaceFilesApi", _FakeFilesApi),
            mock.patch.object(informix_module, "StagingCredentialProvider", _fake_provider),
        ):
            bridge = FakeBridge()
            bridge.tables = [_table(primary_keys=())]
            bridge.rows = [{"id": i, "value": str(i)} for i in range(10)]
            connector = self.connector(
                bridge,
                **{
                    "snapshot.staging.transport": "rest",
                    "lakebase.workspace.host": "https://ws",
                    "lakebase.workspace.token": "boot",
                },
            )
            options = dict(
                self.APPEND, **{"snapshot.mode": "initial", "keyless.snapshot.page.size": "3"}
            )
            collected = []
            offset: dict = {}
            for _ in range(50):
                rows, offset = connector.read_table("app.orders", offset, options)
                collected.extend(rows)
                if offset.get("phase") == "stream":
                    break
            else:
                self.fail("append-only initial drain did not converge to the stream phase")

        self.assertEqual(len(collected), 10, "every row must survive the pipelined drain")
        self.assertGreater(len(created[0].puts), 1, "expected the drain to stage several pages")

    def test_an_own_start_sent_back_in_a_later_update_starts_at_the_refreshs_start(self):
        # The refreshing update's upsert reader went on from a checkpoint at 90 and
        # published that start, and the delete reader read no batch after it in that update.
        # In the next one, starting again (477) went to that update's start, and with
        # none yet seeded at the refresh's own start again, or above both: the deletes
        # from 90 were skipped.
        bridge = FakeBridge()
        reader = self._floor_updates(bridge)
        table, seeded = self._own_start_sent_back(bridge, reader, 130)
        refresh = reader(3, "full_refresh")
        refresh._publish_upsert_channel_start(
            table, 90, seeded["schema_id"], _schema_fingerprint(table), seeded["pipeline_scope"]
        )
        for update, request in ((4, "continue"), (5, "full_refresh")):
            with self.subTest(update=update):
                with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
                    _, again = reader(update, request).read_table_deletes(
                        "app.orders", seeded, {}
                    )

                self.assertIn("went on from a checkpoint", "\n".join(logs.output))
                self.assertEqual(again["commit_lsn"], "90")
                self.assertNotIn("floor_seed", again)
                # Ending below its start, the batch is not read again in a replay.
                self.assertTrue(informix_module._range_emits_nothing(seeded, again))

    def test_the_last_reset_is_the_latest_whole_refresh_past_resetting(self):
        # The pipelines API keeps no stage of an update: one cancelled before RESETTING
        # emptied nothing and is passed over, as is the retry of a failed one, which goes on
        # with what it began.
        def update(uid, created, *, full=True, state="CANCELED", cause="USER_ACTION"):
            return {
                "update_id": uid,
                "creation_time": created,
                "start_time": f"2026-11-21T11:{created:02d}:00.000Z",
                "full_refresh": full,
                "state": state,
                "cause": cause,
            }

        def progress(uid, state):
            return {
                "origin": {"update_id": uid},
                "event_type": "update_progress",
                "details": {"update_progress": {"state": state}},
            }

        updates = [
            update("now", 50, full=False, state="RUNNING", cause="JOB_TASK"),
            update("retry", 40, cause="RETRY_ON_FAILURE", state="FAILED"),
            update("early", 30),
            update("reset", 20),
            update("done", 10, state="COMPLETED"),
        ]
        events = {
            "early": [progress("early", "INITIALIZING"), progress("early", "CANCELED")],
            "reset": [
                progress("other", "RUNNING"),
                progress("reset", "RESETTING"),
                progress("reset", "SETTING_UP_TABLES"),
            ],
        }
        started = {u["start_time"]: u["update_id"] for u in updates}
        with (
            mock.patch.object(informix_module, "pipeline_updates", return_value=updates),
            mock.patch.object(
                informix_module,
                "pipeline_events",
                side_effect=lambda pipeline, since: events.get(started[since], []),
            ),
        ):
            self.assertEqual(informix_module._last_reset("p"), 0.02)
            # A retry that went on from what the refresh it retried began never shows
            # RESETTING; one of a refresh that failed before it does, and emptied the
            # targets itself (cause RETRY_ON_FAILURE alone passed it over).
            events["retry"] = [progress("retry", "RUNNING"), progress("retry", "FAILED")]
            self.assertEqual(informix_module._last_reset("p"), 0.02)
            events["retry"] = [
                progress("retry", "RESETTING"),
                progress("retry", "SETTING_UP_TABLES"),
                progress("retry", "FAILED"),
            ]
            self.assertEqual(informix_module._last_reset("p"), 0.04)
            del events["retry"]
            updates.remove(updates[3])
            self.assertEqual(informix_module._last_reset("p"), 0.01)
        with mock.patch.object(informix_module, "pipeline_updates", return_value=None):
            self.assertIsNone(informix_module._last_reset("p"))
        # An update that never started has no events to ask for: asked from 'None', the
        # events API refused the filter.
        never = {**update("never", 60), "start_time": None}
        with (
            mock.patch.object(informix_module, "pipeline_updates", return_value=[never]),
            mock.patch.object(
                informix_module, "pipeline_events", side_effect=AssertionError("asked")
            ),
        ):
            self.assertIsNone(informix_module._last_reset("p"))
