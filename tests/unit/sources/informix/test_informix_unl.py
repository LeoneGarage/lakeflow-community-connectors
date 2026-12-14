"""Tests of informix_unl.py.

Snapshots from .unl extracts, and append-only and snapshot-only reads.
"""

from __future__ import annotations

import errno
import gzip
import json
import os
import tempfile
from unittest import mock

from informix_test_support import (
    FakeBridge,
    InformixError,
    LakeflowContractCase,
    Table,
    _MountFilesApi,
    _schema_fingerprint,
    _sleeps_of_this_thread,
    _stream_offset,
    _table,
    informix_module,
    informix_modules,
)


class UnloadSnapshotSourceTests(LakeflowContractCase):
    """End-to-end serial serve of a `.unl` snapshot source (offline, FakeBridge)."""

    def _source(self, *lines: str) -> str:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        for index, content in enumerate(lines):
            with open(os.path.join(directory.name, f"part-{index:03d}.unl"), "w") as handle:
                handle.write(content)
        return directory.name

    def _gzip_source(self, *files: str) -> str:
        """A source dir whose `.unl.gz` files hold the given (already-joined) contents."""
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        for index, content in enumerate(files):
            path = os.path.join(directory.name, f"part-{index:03d}.unl.gz")
            with open(path, "wb") as handle:
                handle.write(gzip.compress(content.encode()))
        return directory.name

    def _write_manifest(self, source: str, **fields) -> None:
        with open(os.path.join(source, "_manifest.json"), "w") as handle:
            json.dump(fields, handle)

    def test_a_manifest_that_is_not_an_object_fails_closed(self):
        # Valid JSON that is no object was taken for no manifest at all: the snapshot
        # pinned itself instead of the boundary the manifest was there to give.
        for content in ("[]", "null", '"boundary"'):
            with self.subTest(content):
                source = self._source("1|alpha|\n")
                with open(os.path.join(source, "_manifest.json"), "w") as handle:
                    handle.write(content)
                with self.assertRaisesRegex(InformixError, "unreadable _manifest.json"):
                    rows, _ = self.connector(FakeBridge()).read_table(
                        "app.orders", {}, {"snapshot.source": source}
                    )
                    list(rows)

    def test_unl_row_commit_time_from_manifest_boundary_time(self):
        # A file-source snapshot has no live boundary to query, so `r` rows take their
        # commit time from the extract's _manifest.json boundary_time (epoch seconds).
        source = self._source("1|alpha|\n2|beta|\n")
        self._write_manifest(source, boundary_time=1_700_000_000)
        options = {"snapshot.source": source}
        rows, _ = self.connector(FakeBridge()).read_table("app.orders", {}, options)
        rows = list(rows)
        self.assertTrue(rows)
        for row in rows:
            self.assertEqual(
                row[informix_module.COMMIT_TIME],
                informix_module._commit_time_value(1_700_000_000),
            )

    def test_a_replayed_first_batch_of_a_file_snapshot_keeps_its_boundary(self):
        # The simple reader replays a file snapshot's first batch in a later update. With a
        # self-pinned boundary, that update pinned a newer one: the rows were stamped with
        # it, past the changes Spark goes on from, and the delete floor moved up. It serves
        # the extract again at the boundary the logged end names, checked against its pin.
        source = self._source("1|alpha|\n2|beta|\n")
        options = {"snapshot.source": source}
        bridge = FakeBridge()
        pipeline = "11111111-1111-1111-1111-111111111111"

        def reader(update):
            connector = self.connector(bridge)
            connector.set_registration_scope(f"{pipeline}_@_{update}")
            return connector

        _, end = reader("22222222-2222-2222-2222-222222222222").read_table(
            "app.orders", {}, dict(options)
        )
        self.assertEqual(end["commit_lsn"], "90")
        bridge.now = 120
        later = reader("33333333-3333-3333-3333-333333333333")
        replay_options = dict(options)

        replayed = list(
            informix_module._replay_between_offsets(
                {},
                end,
                lambda offset: later.read_table("app.orders", offset, replay_options),
                replay_options,
                later.options,
            )
        )

        self.assertEqual([row["id"] for row in replayed], [1, 2])
        self.assertEqual(
            {row[informix_module.CURSOR] for row in replayed},
            {informix_module._sortable_lsn(90)},
        )
        table = Table.parse(_table(), "demo")
        floor = later._read_immutable_head(
            later._immutable_namespace(table, "delete-floor", pipeline)
        )
        self.assertEqual(floor["start_lsn"], "90")
        self.assertNotIn(informix_module._REPLAY_INITIAL_END_OPTION, replay_options)
        # The extract changed since its pin: the replay fails closed.
        with open(os.path.join(source, "part-000.unl"), "a") as handle:
            handle.write("3|gamma|\n")
        with self.assertRaises(InformixError):
            list(
                informix_module._replay_between_offsets(
                    {},
                    end,
                    lambda offset: later.read_table("app.orders", offset, replay_options),
                    replay_options,
                    later.options,
                )
            )

    def test_unl_row_commit_time_null_without_manifest_boundary_time(self):
        # No manifest boundary_time -> NULL commit time (no fabricated value).
        source = self._source("1|alpha|\n2|beta|\n")
        rows, _ = self.connector(FakeBridge()).read_table(
            "app.orders", {}, {"snapshot.source": source}
        )
        self.assertTrue(all(row[informix_module.COMMIT_TIME] is None for row in rows))

    def test_a_manifest_boundary_time_is_whole_seconds_within_a_timestamps_range(self):
        # int() took true for 1 and a float for its whole part, and milliseconds passed the
        # driver to fail on the executors, row by row, past year 9999.
        connector = self.connector(FakeBridge())
        for value, message in (
            (True, "non-integer"),
            (1.9e9, "non-integer"),
            (1_700_000_000_000, "past year 9999"),
        ):
            with self.subTest(value=value):
                source = self._source("1|a|\n")
                self._write_manifest(source, boundary_time=value)
                with self.assertRaisesRegex(InformixError, message):
                    connector._resolve_unl_commit_time(source)
        source = self._source("1|a|\n")
        self._write_manifest(source, boundary_time="1700000000")
        self.assertEqual(connector._resolve_unl_commit_time(source), 1_700_000_000)

    def test_unl_manifest_boundary_time_rides_partitioned_descriptors(self):
        # The manifest boundary_time reaches the executor path via the unl_split descriptor,
        # so the partitioned fan-out stamps the same commit time as the serial serve.
        source = self._source("1|a|\n2|b|\n3|c|\n")
        self._write_manifest(source, boundary_lsn="42", boundary_time=1_700_000_000)
        options = {"snapshot.source": source}
        connector = self.connector(FakeBridge())
        offset = connector.latest_offset("app.orders", options, {})
        partitions = connector.get_partitions("app.orders", options, {}, offset)
        self.assertTrue(all(p.get("commit_time") == 1_700_000_000 for p in partitions))
        fanned = [
            row
            for partition in partitions
            for row in connector.read_partition("app.orders", partition, options)
        ]
        self.assertTrue(fanned)
        for row in fanned:
            self.assertEqual(
                row[informix_module.COMMIT_TIME],
                informix_module._commit_time_value(1_700_000_000),
            )

    def test_a_split_plan_whose_staging_token_is_gone_reads_the_mount_under_auto(self):
        # The transport was resolved, then another thread's refresh failed and dropped the
        # token: asking the credential for it raised, and the batch failed instead of
        # sending its executors to the mount as auto does. Under rest the failure stands.
        source = self._source("1|a|\n2|b|\n")
        options = {"snapshot.source": source}
        gone = informix_module.StagingTokenUnavailable("the staging token was dropped")
        for required in (False, True):
            with self.subTest(rest_required=required):
                connector = self.connector(FakeBridge(), registration_scope=f"gone-{required}")
                offset = connector.latest_offset("app.orders", options, {})
                files_api = mock.Mock(_host="https://ws")
                files_api.get.side_effect = informix_module.WorkspaceHttpError("no manifest", 404)
                files_api._credential.bearer.side_effect = gone
                connector._staging_rest_required = required
                with mock.patch.object(connector, "_staging_transport", return_value=files_api):
                    if required:
                        with self.assertRaises(informix_module.StagingTokenUnavailable):
                            connector.get_partitions("app.orders", options, {}, offset)
                        continue
                    partitions = connector.get_partitions("app.orders", options, {}, offset)
                splits = [p for p in partitions if p.get("kind") == "unl_split"]
                self.assertTrue(splits)
                self.assertTrue(all(split.get("token") is None for split in splits))
                rows = [
                    row
                    for partition in partitions
                    for row in connector.read_partition("app.orders", partition, options)
                ]
                self.assertEqual(sorted(row["id"] for row in rows), [1, 2])

    def test_unl_partitions_skip_a_field_of_an_unsupported_type(self):
        # The extract holds the TEXT column's field; the descriptor names the columns
        # ingested so the executor drops it, as under exclude_columns.
        bridge = FakeBridge()
        bridge.tables[0]["columns"].insert(
            1, {"name": "note", "type_name": "TEXT", "nullable": True, "cdc_supported": False}
        )
        source = self._source("1|first note|a|\n2|second|b|\n")
        options = {"snapshot.source": source}
        connector = self.connector(bridge)
        offset = connector.latest_offset("app.orders", options, {})
        partitions = connector.get_partitions("app.orders", options, {}, offset)
        splits = [partition for partition in partitions if partition.get("kind") == "unl_split"]
        self.assertTrue(splits)
        self.assertTrue(all(split["selected"] == ["id", "value"] for split in splits))
        fanned = [
            row
            for partition in partitions
            for row in connector.read_partition("app.orders", partition, options)
        ]
        self.assertEqual(
            sorted((row["id"], row["value"], "note" in row) for row in fanned),
            [(1, "a", False), (2, "b", False)],
        )
        rows, _ = self.connector(bridge).read_table("app.orders", {}, options)
        self.assertEqual(
            sorted((row["id"], row["value"], "note" in row) for row in rows),
            [(1, "a", False), (2, "b", False)],
        )

    def test_unl_manifest_rejects_a_non_integer_boundary_time(self):
        source = self._source("1|a|\n")
        self._write_manifest(source, boundary_time="not-a-number")
        with self.assertRaisesRegex(InformixError, "boundary_time"):
            rows, _ = self.connector(FakeBridge()).read_table(
                "app.orders", {}, {"snapshot.source": source}
            )
            list(rows)

    def test_unl_source_serves_shaped_rows_and_transitions_to_stream(self):
        source = self._source("1|alpha|\n2|beta|\n")
        rows, offset = self.connector(FakeBridge()).read_table(
            "app.orders", {}, {"snapshot.source": source}
        )
        rows = list(rows)
        # Straight to the stream phase at the connector-pinned boundary (FakeBridge
        # current_lsn = 90), exactly like a completed live snapshot.
        self.assertEqual(offset["phase"], "stream")
        self.assertEqual(offset["commit_lsn"], "90")
        self.assertEqual([(row["id"], row["value"]) for row in rows], [(1, "alpha"), (2, "beta")])
        for row in rows:
            self.assertEqual(row[informix_module.OP], "r")
            self.assertIsNone(row[informix_module.TX_ID])
            self.assertEqual(row[informix_module.COMMIT_LSN], informix_module._sortable_lsn(90))
            self.assertEqual(row[informix_module.CURSOR], informix_module._sortable_lsn(90))

    def test_unl_source_moves_to_fuse_after_an_unrecoverable_401(self):
        # Revoked token, expired starting credential: the ranged GETs and the manifest
        # read redo themselves locally in the same serve rather than failing it.
        source = self._source("1|alpha|\n2|beta|\n")

        class _RejectedFilesApi:
            def keep_fresh(self):
                pass

            rejected = False

            def __init__(self, host, provider):
                pass

            def _reject(self, path):
                self.rejected = True
                raise informix_module.WorkspaceHttpError(f"GET {path} failed with HTTP 401", 401)

            def get(self, path):
                self._reject(path)

            def get_range(self, path, start, end):
                self._reject(path)

        def _fake_provider(*_a, **_k):
            provider = mock.Mock()
            provider.bearer.return_value = "tok"
            return provider

        with (
            mock.patch.object(informix_module, "WorkspaceFilesApi", _RejectedFilesApi),
            mock.patch.object(informix_module, "StagingCredentialProvider", _fake_provider),
        ):
            connector = self.connector(
                FakeBridge(),
                **{
                    "snapshot.staging.transport": "auto",
                    "lakebase.workspace.host": "https://ws",
                    "lakebase.workspace.token": "boot",
                },
            )
            rows, _ = connector.read_table("app.orders", {}, {"snapshot.source": source})
            rows = list(rows)

        self.assertEqual([(row["id"], row["value"]) for row in rows], [(1, "alpha"), (2, "beta")])
        self.assertIsNone(connector._staging_files_api)

    def test_an_extract_not_there_yet_publishes_no_start(self):
        # The boundary, the delete floor and the upsert start were published before the
        # extract was found missing: the delete flow took that start and checkpointed past it,
        # and the extract uploaded next with an earlier boundary_lsn lost every delete between.
        for manifest in (False, True):
            with self.subTest(manifest=manifest):
                source = self._source()
                if manifest:
                    with open(os.path.join(source, "_manifest.json"), "w") as handle:
                        json.dump({"boundary_lsn": "80"}, handle)
                connector = self.connector(FakeBridge(), registration_scope=f"empty-{manifest}")
                with self.assertRaisesRegex(InformixError, "no .unl files"):
                    connector.read_table("app.orders", {}, {"snapshot.source": source})
                table = connector._table("app.orders", {})

                self.assertIsNone(
                    connector._read_upsert_channel_start(table, connector._pipeline_scope())
                )
                self.assertFalse(connector._delete_floor_recorded("app.orders", {}))

    def test_a_manifest_time_that_cannot_be_read_publishes_no_start(self):
        # The manifest's boundary_time was first read as rows were shaped, after the boundary,
        # the delete floor and the upsert start were published: its delete flow took the start
        # and checkpointed past it while the read failed. With snapshot.boundary.lsn set, the
        # manifest was not read at all before then.
        for boundary_option in (False, True):
            with self.subTest(boundary_option=boundary_option):
                source = self._source("1|alpha|\n2|beta|\n")
                with open(os.path.join(source, "_manifest.json"), "w") as handle:
                    json.dump({"boundary_time": "2026-12-14T10:00:00Z"}, handle)
                options = {"snapshot.source": source}
                if boundary_option:
                    options["snapshot.boundary.lsn"] = "90"
                connector = self.connector(
                    FakeBridge(), registration_scope=f"bad-time-{boundary_option}"
                )
                with self.assertRaisesRegex(InformixError, "boundary_time"):
                    rows, _ = connector.read_table("app.orders", {}, options)
                    list(rows)
                table = connector._table("app.orders", options)
                self.assertIsNone(
                    connector._read_upsert_channel_start(table, connector._pipeline_scope())
                )
                self.assertFalse(connector._delete_floor_recorded("app.orders", options))

    def test_a_manifest_time_changed_while_an_extract_is_served_fails(self):
        # Each window read boundary_time from the manifest as it was then: edited mid-serve,
        # the extract's rows landed under two commit times.
        source = self._source("1|a|\n2|b|\n3|c|\n4|d|\n")
        manifest = os.path.join(source, "_manifest.json")
        with open(manifest, "w") as handle:
            json.dump({"boundary_time": 1700000000}, handle)
        options = {"snapshot.source": source, "snapshot.split.bytes": "1"}
        connector = self.connector(
            FakeBridge(), **{"stream.partitioned.snapshot.pages.per.batch": "1"}
        )
        first = connector.latest_offset("app.orders", options, {})
        self.assertEqual(first["phase"], "snapshot")
        with open(manifest, "w") as handle:
            json.dump({"boundary_time": 1800000000}, handle)
        with self.assertRaisesRegex(InformixError, "boundary_time.*1700000000"):
            connector.latest_offset("app.orders", options, first)
        with self.assertRaisesRegex(InformixError, "boundary_time.*1700000000"):
            connector.get_partitions("app.orders", options, {}, first)

    def test_a_served_window_marks_its_table_in_use(self):
        # The partitioned reader serves a file snapshot's windows, and a staged snapshot's
        # pages, without the read that marks a table in use: a table served for longer than
        # the state retention, or after an idle spell, had its state taken by a sibling's
        # sweep mid-serve, and the staging-token chain went unkept.
        source = self._source("1|a|\n2|b|\n3|c|\n4|d|\n")
        options = {"snapshot.source": source, "snapshot.split.bytes": "1"}
        connector = self.connector(
            FakeBridge(), **{"stream.partitioned.snapshot.pages.per.batch": "1"}
        )
        order = []
        lookup = connector._table

        def table(*args, **kwargs):
            order.append("table")
            return lookup(*args, **kwargs)

        with (
            mock.patch.object(connector, "_touch_table_state") as touched,
            mock.patch.object(
                connector, "_keep_staging_credential", side_effect=lambda: order.append("kept")
            ) as kept,
            mock.patch.object(connector, "_table", side_effect=table),
        ):
            first = connector.latest_offset("app.orders", options, {})
            connector.latest_offset("app.orders", options, first)

        self.assertEqual(touched.call_count, 2)
        self.assertEqual(kept.call_count, 2)
        # Before the lookup, which can hold an Informix slot: the credential's calls to the
        # workspace held it meanwhile.
        self.assertEqual(order[0], "kept")
        self.assertLess(order.index("kept", 1), order.index("table", order.index("kept", 1)))

    def test_unl_source_reads_files_in_name_order(self):
        source = self._source("1|alpha|\n", "2|beta|\n")
        rows, _ = self.connector(FakeBridge()).read_table(
            "app.orders", {}, {"snapshot.source": source}
        )
        self.assertEqual([row["id"] for row in rows], [1, 2])

    def test_unl_gzip_source_serves_shaped_rows(self):
        # A gzip-compressed .unl.gz extract shapes to the same rows as a plain one and
        # transitions to the stream phase at the pinned boundary.
        source = self._gzip_source("1|alpha|\n2|beta|\n")
        rows, offset = self.connector(FakeBridge()).read_table(
            "app.orders", {}, {"snapshot.source": source}
        )
        rows = list(rows)
        self.assertEqual(offset["phase"], "stream")
        self.assertEqual([(r["id"], r["value"]) for r in rows], [(1, "alpha"), (2, "beta")])
        for row in rows:
            self.assertEqual(row[informix_module.OP], "r")

    def test_unl_all_splits_flags_gzip_whole_file_and_byte_splits_plain(self):
        # A mixed directory: the gzip file is one non-splittable whole-file split
        # (gzip=True, spanning [0, size)); the plain file byte-splits (gzip=False).
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        with open(os.path.join(directory.name, "a.unl"), "wb") as handle:
            handle.write(b"1|a|\n2|b|\n3|c|\n")
        gz_path = os.path.join(directory.name, "b.unl.gz")
        with open(gz_path, "wb") as handle:
            handle.write(gzip.compress(b"4|d|\n5|e|\n"))

        connector = self.connector(FakeBridge())
        table = connector._table("app.orders", {})
        options = {"snapshot.source": directory.name, "snapshot.split.bytes": "1"}
        splits = connector._unl_all_splits(table, options)
        gzip_splits = [s for s in splits if s[0] == gz_path]
        plain_splits = [s for s in splits if s[0] != gz_path]
        self.assertEqual(len(gzip_splits), 1)
        self.assertTrue(gzip_splits[0][3])  # gzip flag
        self.assertEqual(gzip_splits[0][1], 0)
        self.assertEqual(gzip_splits[0][2], os.path.getsize(gz_path))
        self.assertEqual(len(plain_splits), 3)  # target=1 -> one split per record
        self.assertTrue(all(not s[3] for s in plain_splits))

    def test_unl_gzip_partitioned_fan_out_matches_serial(self):
        # A gzip file fans out as a single unl_split (gzip=True) whose read_partition
        # output equals the serial serve, row-for-row.
        source = self._gzip_source("1|a|\n2|b|\n3|c|\n")
        options = {"snapshot.source": source}
        serial = list(self.connector(FakeBridge()).read_table("app.orders", {}, options)[0])

        connector = self.connector(FakeBridge())
        offset = connector.latest_offset("app.orders", options, {})
        partitions = connector.get_partitions("app.orders", options, {}, offset)
        self.assertEqual([p["kind"] for p in partitions], ["unl_split"])
        self.assertTrue(partitions[0]["gzip"])
        fanned = [
            row
            for partition in partitions
            for row in connector.read_partition("app.orders", partition, options)
        ]
        self.assertEqual(fanned, serial)

    # --- gzip record windows (snapshot.gzip.records.per.batch) -----------------------

    _FIVE_RECORDS = "1|a|\n2|b|\n3|c|\n4|d|\n5|e|\n"

    def _serve(self, connector, options, start=None, max_batches=20):
        """Drive the partitioned file serve batch by batch until the stream phase.

        Returns every served row, each batch's (partition kinds, end offset), and the
        final offset."""
        start = start or {}
        rows, batches = [], []
        for _ in range(max_batches):
            end = connector.latest_offset("app.orders", options, start)
            partitions = connector.get_partitions("app.orders", options, start, end)
            batches.append(([p["kind"] for p in partitions], end))
            for partition in partitions:
                rows.extend(connector.read_partition("app.orders", partition, options))
            start = end
            if end["phase"] == "stream":
                return rows, batches, end
        self.fail("file serve did not reach the stream phase")

    @staticmethod
    def _position(offset):
        snapshot = offset.get("snapshot") or {}
        return offset["phase"], snapshot.get("page_index"), snapshot.get("record_index", 0)

    def test_gzip_record_windows_serve_the_file_across_batches(self):
        source = self._gzip_source(self._FIVE_RECORDS)
        options = {"snapshot.source": source, "snapshot.gzip.records.per.batch": "2"}
        serial = list(self.connector(FakeBridge()).read_table("app.orders", {}, options)[0])

        rows, batches, _ = self._serve(self.connector(FakeBridge()), options)

        self.assertEqual(rows, serial)
        self.assertEqual([kinds for kinds, _ in batches], [["embedded"]] * 3)
        self.assertEqual(
            [self._position(end) for _, end in batches],
            [("snapshot", 0, 2), ("snapshot", 0, 4), ("stream", None, 0)],
        )

    def test_a_gzip_window_replanned_after_its_file_went_fails_as_a_changed_extract(self):
        # A record window of the extract's last file, planned again after that file was
        # removed, indexed past the splits (IndexError) before the check against the pinned
        # extract that says to run a full refresh (269).
        source = self._gzip_source("1|a|\n", self._FIVE_RECORDS.replace("1|a|\n", ""))
        options = {"snapshot.source": source, "snapshot.gzip.records.per.batch": "2"}
        connector = self.connector(FakeBridge())
        start = {}
        while True:
            end = connector.latest_offset("app.orders", options, start)
            connector.get_partitions("app.orders", options, start, end)
            if end["phase"] != "snapshot" or end["snapshot"]["page_index"] >= 1:
                break
            start = end
        self.assertEqual(self._position(end)[:2], ("snapshot", 1))
        os.remove(os.path.join(source, "part-001.unl.gz"))

        with self.assertRaisesRegex(InformixError, "full refresh"):
            self.connector(FakeBridge()).get_partitions(
                "app.orders",
                options,
                end,
                dict(end, snapshot={**end["snapshot"], "record_index": 4}),
            )

    def test_gzip_record_windows_advance_by_records_read_under_a_row_filter(self):
        # A row_filter drops records, so a window can hold fewer rows than it read, or none.
        # The next window starts after every record this one read: none is served twice,
        # and a window the filter empties still moves the serve on rather than ending it.
        source = self._gzip_source(self._FIVE_RECORDS)
        for row_filter, expected in (("id <> 2", [1, 3, 4, 5]), ("id > 2", [3, 4, 5])):
            with self.subTest(row_filter=row_filter):
                options = {
                    "snapshot.source": source,
                    "snapshot.gzip.records.per.batch": "2",
                    "row_filter": row_filter,
                }

                # Its own scope: the filter is part of the schema the scope's records pin.
                connector = self.connector(FakeBridge(), registration_scope=row_filter)
                rows, batches, _ = self._serve(connector, options)

                self.assertEqual([row["id"] for row in rows], expected)
                self.assertEqual(
                    [self._position(end) for _, end in batches],
                    [("snapshot", 0, 2), ("snapshot", 0, 4), ("stream", None, 0)],
                )

    def test_a_snapshot_filter_keeps_only_its_rows_from_an_extract(self):
        # snapshot.filter, accepted with snapshot.source, filtered no .unl serve: an extract
        # landed every row, those the filter leaves out too. Each path applies it as it
        # applies row_filter, the executor's from the split's descriptor.
        plain, packed = self._source(self._FIVE_RECORDS), self._gzip_source(self._FIVE_RECORDS)
        windows = {"snapshot.source": packed, "snapshot.gzip.records.per.batch": "2"}
        for name, options, executors in (
            ("serial", {"snapshot.source": plain}, False),
            ("splits", {"snapshot.source": plain, "snapshot.split.bytes": "6"}, True),
            ("gzip windows", windows, True),
        ):
            with self.subTest(name):
                options = {**options, "snapshot.filter": "id > 2 AND id <> 4"}
                # Its own scope: each pins its own split layout.
                connector = self.connector(FakeBridge(), registration_scope=name)
                if executors:
                    rows, _batches, _end = self._serve(connector, options)
                else:
                    rows = list(connector.read_table("app.orders", {}, options)[0])

                self.assertEqual([row["id"] for row in rows], [3, 5])

    def test_a_snapshot_filter_an_extract_takes_is_checked_against_the_table(self):
        # The SQL snapshot checks snapshot.filter against the table's columns and types; a
        # .unl serve took it as parsed: id = 'abc' compared an integer with text in Python and
        # landed no row, and a column the table leaves out failed executors with KeyError.
        source = self._source(self._FIVE_RECORDS)
        for snapshot_filter, message in (
            ("id = 'abc'", "snapshot.filter"),
            ("missing = 1", "does not have or does not select"),
        ):
            with self.subTest(snapshot_filter=snapshot_filter):
                connector = self.connector(FakeBridge(), registration_scope=snapshot_filter)
                options = {"snapshot.source": source, "snapshot.filter": snapshot_filter}
                with self.assertRaisesRegex((InformixError, ValueError), message):
                    list(connector.read_table("app.orders", {}, options)[0])

    def test_a_snapshot_filter_the_table_refuses_fails_before_the_boundary_is_published(self):
        # Checked only as an extract's splits were planned: the boundary, the delete floor
        # and the upsert start were published first, for a read that could not run.
        source = self._source(self._FIVE_RECORDS)
        connector = self.connector(FakeBridge(), registration_scope="filter-before-pin")
        options = {"snapshot.source": source, "snapshot.filter": "missing = 1"}
        table = connector._table("app.orders", options)
        with (
            mock.patch.object(connector, "_publish_snapshot_boundary") as published,
            self.assertRaisesRegex((InformixError, ValueError), "does not have or does not"),
        ):
            connector._pin_unl_boundary(table, options, connector._pipeline_scope())
        published.assert_not_called()

    def test_a_file_snapshot_checks_its_layout_and_extract_before_it_publishes(self):
        # A self-pinned boundary published the initialization before the table was
        # refreshed and the options checked (316 on a stale layout; 265 once the options
        # were fixed with a boundary LSN). And both ways the boundary, the delete floor and
        # the upsert start were published before the extract was pinned and checked
        # against a manifest pinned before. snapshot.split.bytes and
        # snapshot.gzip.records.per.batch were not checked at all until the splits.
        source = self._source(self._FIVE_RECORDS)
        for name, value in (
            ("snapshot.split.bytes", "0"),
            ("snapshot.gzip.records.per.batch", "-1"),
            ("snapshot.split.bytes", "lots"),
        ):
            with self.subTest(option=name, value=value):
                connector = self.connector(FakeBridge(), registration_scope=f"opt-{value}")
                options = {"snapshot.source": source, name: value}
                table = connector._table("app.orders", options)
                with (
                    mock.patch.object(connector, "_initial_lsn") as initial,
                    mock.patch.object(connector, "_publish_snapshot_boundary") as published,
                    self.assertRaisesRegex((InformixError, ValueError), name),
                ):
                    connector._pin_unl_boundary(table, options, connector._pipeline_scope())
                initial.assert_not_called()
                published.assert_not_called()
        for boundary in (None, "90"):
            with self.subTest(boundary=boundary):
                connector = self.connector(FakeBridge(), registration_scope=f"pin-{boundary}")
                options = {"snapshot.source": source}
                if boundary:
                    options["snapshot.boundary.lsn"] = boundary
                table = connector._table("app.orders", options)
                order = []
                refresh, initial = connector._refresh_table_schema, connector._initial_lsn

                def refreshed(*args, **kwargs):
                    order.append("refresh")
                    return refresh(*args, **kwargs)

                def initialized(*args, **kwargs):
                    order.append("initial")
                    return initial(*args, **kwargs)

                with (
                    mock.patch.object(connector, "_refresh_table_schema", side_effect=refreshed),
                    mock.patch.object(connector, "_initial_lsn", side_effect=initialized),
                    mock.patch.object(
                        connector,
                        "_compare_unl_extract",
                        side_effect=InformixError("the extract changed"),
                    ),
                    mock.patch.object(connector, "_publish_snapshot_boundary") as published,
                    self.assertRaisesRegex(InformixError, "the extract changed"),
                ):
                    connector._pin_unl_boundary(table, options, connector._pipeline_scope())
                published.assert_not_called()
                if boundary is None:
                    self.assertEqual(order[:2], ["refresh", "initial"])

    def test_a_snapshot_filter_changed_while_an_extract_is_served_fails(self):
        # Each batch of an extract applies snapshot.filter as the options name it then: one
        # changed while the extract was served landed its rows partly under each, silently.
        source = self._gzip_source(self._FIVE_RECORDS)
        options = {
            "snapshot.source": source,
            "snapshot.gzip.records.per.batch": "2",
            "snapshot.filter": "id > 1",
        }
        connector = self.connector(FakeBridge(), registration_scope="filter-changed")
        end = connector.latest_offset("app.orders", options, {})
        self.assertEqual(end["phase"], "snapshot")

        with self.assertRaisesRegex(InformixError, "snapshot.filter.*changed from"):
            connector.latest_offset("app.orders", {**options, "snapshot.filter": "id > 2"}, end)

    def test_a_replayed_gzip_window_counts_the_records_a_filter_dropped(self):
        # Replaying records [0, 2) under a filter that drops one returns the one row left;
        # only a file holding fewer records than the window fails closed.
        source = self._gzip_source(self._FIVE_RECORDS)
        options = {"snapshot.source": source, "row_filter": "id <> 2"}
        connector = self.connector(FakeBridge())
        table = connector._table("app.orders", options)
        split = connector._unl_all_splits(table, options)[0]

        rows = connector._replay_unl_gzip_window(table, options, 90, split, 0, stop_record=2)

        self.assertEqual([row["id"] for row in rows], [1])

    def test_a_part_served_file_snapshot_finishes_after_its_mode_changes(self):
        # snapshot.mode chooses how a snapshot starts. Changed while a file serve is part-way
        # through, the serve finishes from its split position, as a staged one does.
        source = self._source("1|a|\n", "2|b|\n")
        started = {"snapshot.source": source}
        connector = self.connector(
            FakeBridge(), **{"stream.partitioned.snapshot.pages.per.batch": "1"}
        )
        first = connector.latest_offset("app.orders", started, {})
        self.assertEqual(first["phase"], "snapshot")
        changed = dict(started, **{"snapshot.mode": "incremental"})

        end = connector.latest_offset("app.orders", changed, first)
        partitions = connector.get_partitions("app.orders", changed, first, end)
        rows = [
            row
            for partition in partitions
            for row in connector.read_partition("app.orders", partition, changed)
        ]

        self.assertEqual(end["phase"], "stream")
        self.assertEqual([row["id"] for row in rows], [2])

    def test_a_replayed_first_file_batch_serves_the_extract_under_a_changed_mode(self):
        # snapshot.mode changed from initial to incremental before the first batch of a file
        # snapshot committed: the replay of that batch took the mode as it is now and opened
        # a live copy at the extract's boundary (one window), or failed (423), on both the
        # partitioned reader's re-plan and the simple reader's replay.
        source = self._source("7|alpha|\n8|beta|\n")
        options = {"snapshot.source": source}
        changed = {**options, "snapshot.mode": "incremental"}
        end = self.connector(FakeBridge()).latest_offset("app.orders", options, {})
        restarted = self.connector(FakeBridge())
        partitions = restarted.get_partitions("app.orders", changed, {}, end)
        rows = [
            row
            for partition in partitions
            for row in restarted.read_partition("app.orders", partition, changed)
        ]
        self.assertEqual(sorted(row["id"] for row in rows), [7, 8])

        bridge = FakeBridge()
        _, end = self.connector(bridge, registration_scope="simple").read_table(
            "app.orders", {}, dict(options)
        )
        bridge.now = 120
        later = self.connector(bridge, registration_scope="simple")
        replay_options = dict(changed)
        replayed = list(
            informix_module._replay_between_offsets(
                {},
                end,
                lambda offset: later.read_table("app.orders", offset, replay_options),
                replay_options,
                later.options,
            )
        )
        self.assertEqual([row["id"] for row in replayed], [7, 8])

    def test_a_replanned_file_window_follows_the_window_spark_logged(self):
        # The window an uncommitted batch logged decides how its re-plan serves it, not the
        # gzip record-window option after a restart: a record window cleared of the option
        # keeps its records, and a window of whole files set to it keeps every file.
        source = self._gzip_source(self._FIVE_RECORDS)
        windowed = {"snapshot.source": source, "snapshot.gzip.records.per.batch": "2"}
        end = self.connector(FakeBridge()).latest_offset("app.orders", windowed, {})
        self.assertEqual(self._position(end), ("snapshot", 0, 2))
        cleared = {"snapshot.source": source}
        restarted = self.connector(FakeBridge())
        partitions = restarted.get_partitions("app.orders", cleared, {}, end)
        rows = [
            row
            for partition in partitions
            for row in restarted.read_partition("app.orders", partition, cleared)
        ]
        self.assertEqual([row["id"] for row in rows], [1, 2])

        mixed = self._gzip_source("1|a|\n2|b|\n")
        with open(os.path.join(mixed, "part-001.unl"), "w") as handle:
            handle.write("3|c|\n4|d|\n")
        whole = {"snapshot.source": mixed}
        end = self.connector(FakeBridge(), registration_scope="whole").latest_offset(
            "app.orders", whole, {}
        )
        set_now = dict(whole, **{"snapshot.gzip.records.per.batch": "2"})
        restarted = self.connector(FakeBridge(), registration_scope="whole")
        partitions = restarted.get_partitions("app.orders", set_now, {}, end)
        rows = [
            row
            for partition in partitions
            for row in restarted.read_partition("app.orders", partition, set_now)
        ]
        self.assertEqual(sorted(row["id"] for row in rows), [1, 2, 3, 4])

    def test_gzip_record_windows_keep_one_decompressor_across_batches(self):
        source = self._gzip_source(self._FIVE_RECORDS)
        options = {"snapshot.source": source, "snapshot.gzip.records.per.batch": "2"}
        connector = self.connector(FakeBridge())
        with mock.patch.object(
            connector, "_open_unl_gzip_records", wraps=connector._open_unl_gzip_records
        ) as opened:
            self._serve(connector, options)

        self.assertEqual(opened.call_count, 1, "normal progress is one pass over the file")

    def test_a_restart_resumes_mid_file_from_the_recorded_record(self):
        # A fresh connector stands in for a restarted driver: it has no open
        # decompressor, so it reopens the file and skips the records already served.
        source = self._gzip_source(self._FIVE_RECORDS)
        options = {"snapshot.source": source, "snapshot.gzip.records.per.batch": "2"}
        serial = list(self.connector(FakeBridge()).read_table("app.orders", {}, options)[0])
        first = self.connector(FakeBridge())
        end = first.latest_offset("app.orders", options, {})
        partitions = first.get_partitions("app.orders", options, {}, end)
        served = [row for p in partitions for row in first.read_partition("app.orders", p, options)]

        restarted = self.connector(FakeBridge())
        rest, _, _ = self._serve(restarted, options, start=end)

        self.assertEqual([row["id"] for row in served], [1, 2])
        self.assertEqual(served + rest, serial, "no record re-ingested or lost")

    def test_a_lost_window_replays_exactly_its_logged_records(self):
        # Re-planning an uncommitted batch on a fresh driver: get_partitions without the
        # latest_offset that cached its rows must replay exactly [start, end).
        source = self._gzip_source(self._FIVE_RECORDS)
        options = {"snapshot.source": source, "snapshot.gzip.records.per.batch": "2"}
        planner = self.connector(FakeBridge())
        start = planner.latest_offset("app.orders", options, {})
        end = planner.latest_offset("app.orders", options, start)
        last = planner.latest_offset("app.orders", options, end)

        for window_start, window_end, ids in ((start, end, [3, 4]), (end, last, [5])):
            with self.subTest(ids=ids):
                replayer = self.connector(FakeBridge())
                partitions = replayer.get_partitions(
                    "app.orders", options, window_start, window_end
                )
                rows = [
                    row
                    for p in partitions
                    for row in replayer.read_partition("app.orders", p, options)
                ]
                self.assertEqual([row["id"] for row in rows], ids)

    def test_a_repeated_latest_offset_does_not_advance_the_window(self):
        source = self._gzip_source(self._FIVE_RECORDS)
        options = {"snapshot.source": source, "snapshot.gzip.records.per.batch": "2"}
        connector = self.connector(FakeBridge())

        first = connector.latest_offset("app.orders", options, {})
        again = connector.latest_offset("app.orders", options, {})
        partitions = connector.get_partitions("app.orders", options, {}, again)
        rows = [
            row for p in partitions for row in connector.read_partition("app.orders", p, options)
        ]

        self.assertEqual(first, again)
        self.assertEqual([row["id"] for row in rows], [1, 2])

    def test_executor_windows_stop_before_a_gzip_file_served_in_record_windows(self):
        # Plain files still fan out to executors; a gzip file gets its own driver windows.
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        with open(os.path.join(directory.name, "a.unl"), "w") as handle:
            handle.write("1|a|\n2|b|\n")
        with open(os.path.join(directory.name, "b.unl.gz"), "wb") as handle:
            handle.write(gzip.compress(b"3|c|\n4|d|\n5|e|\n"))
        with open(os.path.join(directory.name, "c.unl"), "w") as handle:
            handle.write("6|f|\n")
        options = {
            "snapshot.source": directory.name,
            "snapshot.gzip.records.per.batch": "2",
            "snapshot.split.bytes": "1",
        }
        serial = list(self.connector(FakeBridge()).read_table("app.orders", {}, options)[0])

        rows, batches, _ = self._serve(self.connector(FakeBridge()), options)

        self.assertEqual(rows, serial)
        self.assertEqual(
            [kinds for kinds, _ in batches],
            [["unl_split", "unl_split"], ["embedded"], ["embedded"], ["unl_split"]],
        )

    def test_clearing_the_option_mid_file_finishes_it_without_re_reading(self):
        source = self._gzip_source(self._FIVE_RECORDS)
        windowed = {"snapshot.source": source, "snapshot.gzip.records.per.batch": "2"}
        connector = self.connector(FakeBridge())
        end = connector.latest_offset("app.orders", windowed, {})
        connector.get_partitions("app.orders", windowed, {}, end)

        plain = {"snapshot.source": source}
        rows, batches, _ = self._serve(self.connector(FakeBridge()), plain, start=end)

        self.assertEqual([row["id"] for row in rows], [3, 4, 5])
        self.assertEqual([kinds for kinds, _ in batches], [["embedded"]])

    def test_a_shrunken_gzip_file_fails_closed_on_resume(self):
        source = self._gzip_source(self._FIVE_RECORDS)
        options = {"snapshot.source": source, "snapshot.gzip.records.per.batch": "2"}
        connector = self.connector(FakeBridge())
        offset = connector.latest_offset("app.orders", options, {})
        offset = connector.latest_offset("app.orders", options, offset)  # record_index 4
        with open(os.path.join(source, "part-000.unl.gz"), "wb") as handle:
            handle.write(gzip.compress(b"1|a|\n2|b|\n"))

        with self.assertRaisesRegex(InformixError, "part-000.unl.gz changed size"):
            self.connector(FakeBridge()).latest_offset("app.orders", options, offset)

    def test_a_gzip_window_whose_shaping_failed_reads_the_same_records_again(self):
        # Shaping reads the manifest, so a dropped mount can fail it after the window's
        # records were taken from the open file; the plan is then retried in place
        # (_plan_with_mount_retry), and must read that window again, not the next one.
        source = self._gzip_source(self._FIVE_RECORDS)
        options = {"snapshot.source": source}
        connector = self.connector(FakeBridge())
        table = connector._table("app.orders", options)
        split = connector._unl_all_splits(table, options)[0]
        first, _, _ = connector._read_unl_gzip_window(table, options, 90, split, 0, 2)

        with (
            mock.patch.object(
                connector, "_shape_unl_records", side_effect=OSError("transport endpoint")
            ),
            self.assertRaises(OSError),
        ):
            connector._read_unl_gzip_window(table, options, 90, split, 2, 2)
        second, exhausted, read = connector._read_unl_gzip_window(table, options, 90, split, 2, 2)

        self.assertEqual([row["id"] for row in first + second], [1, 2, 3, 4])
        self.assertEqual((exhausted, read), (False, 2))

    def test_a_gzip_skip_past_the_end_of_the_file_fails_closed(self):
        # Backstop beneath the manifest: the reopen-and-skip never serves past a file
        # that holds fewer records than the checkpoint has served.
        source = self._gzip_source(self._FIVE_RECORDS)
        options = {"snapshot.source": source}
        connector = self.connector(FakeBridge())
        table = connector._table("app.orders", options)
        split = connector._unl_all_splits(table, options)[0]

        with self.assertRaisesRegex(InformixError, "fewer than the 10"):
            connector._read_unl_gzip_window(table, options, 90, split, 10, 2)

    # --- extract manifest: a file changed after the snapshot started ------------------

    _THREE_RECORDS = "1|a|\n2|b|\n3|c|\n"

    def _first_batch(self, options):
        """Serve one single-split batch of a three-record plain file; return its end."""
        connector = self.connector(
            FakeBridge(), **{"stream.partitioned.snapshot.pages.per.batch": "1"}
        )
        end = connector.latest_offset("app.orders", options, {})
        connector.get_partitions("app.orders", options, {}, end)
        self.assertEqual(end["phase"], "snapshot")
        return end

    def _resume(self, options, offset):
        return self.connector(
            FakeBridge(), **{"stream.partitioned.snapshot.pages.per.batch": "1"}
        ).latest_offset("app.orders", options, offset)

    @staticmethod
    def _rewrite_keeping_mtime(path, content):
        info = os.stat(path)
        with open(path, "w") as handle:
            handle.write(content)
        os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns))

    def test_a_same_size_content_change_is_caught_on_resume(self):
        source = self._source(self._THREE_RECORDS)
        options = {"snapshot.source": source, "snapshot.split.bytes": "1"}
        end = self._first_batch(options)
        self._rewrite_keeping_mtime(os.path.join(source, "part-000.unl"), "1|a|\n2|z|\n3|c|\n")

        with self.assertRaisesRegex(InformixError, "part-000.unl has different content"):
            self._resume(options, end)

    def test_a_touched_file_is_caught_on_resume(self):
        source = self._source(self._THREE_RECORDS)
        options = {"snapshot.source": source, "snapshot.split.bytes": "1"}
        end = self._first_batch(options)
        path = os.path.join(source, "part-000.unl")
        info = os.stat(path)
        os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns + 3600 * 10**9))

        with self.assertRaisesRegex(InformixError, "different modification time"):
            self._resume(options, end)

    def test_an_mtime_shift_within_tolerance_is_accepted(self):
        # A Volume reports an unsettled mtime for a few seconds after a write, so a small
        # shift with unchanged content must not fail the resume.
        source = self._source(self._THREE_RECORDS)
        options = {"snapshot.source": source, "snapshot.split.bytes": "1"}
        end = self._first_batch(options)
        path = os.path.join(source, "part-000.unl")
        info = os.stat(path)
        os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns + 2 * 10**9))

        resumed = self._resume(options, end)

        self.assertEqual(resumed["snapshot"]["page_index"], 2)

    # Added and removed files are separate tests: each needs its own pinned manifest, and
    # cases within one test share the pipeline scope the manifest is keyed by.
    def test_a_serve_in_split_windows_asks_for_the_partitioned_reader_back(self):
        # The simple reader serves an extract only whole, so it cannot continue a serve the
        # partitioned reader left part-way; it says so instead of asking for a full refresh.
        source = self._source(self._THREE_RECORDS)
        options = {"snapshot.source": source, "snapshot.split.bytes": "1"}
        end = self._first_batch(options)
        simple = self.connector(FakeBridge(), **{"stream.partitioned": "false"})

        with self.assertRaisesRegex(InformixError, "only stream.partitioned=true can continue"):
            simple.read_table("app.orders", end, options)

    def test_a_file_added_before_a_later_update_resumes_is_caught(self):
        # A pipeline stopped mid-serve resumes in a new update, with a new registration
        # scope. The extract pin lives under the scope the serve started in, so the check
        # looks there instead of re-pinning whatever files are there now.
        source = self._source(self._THREE_RECORDS)
        options = {"snapshot.source": source, "snapshot.split.bytes": "1"}
        end = self._first_batch(options)
        with open(os.path.join(source, "part-001.unl"), "w") as handle:
            handle.write("4|d|\n")
        resumed = self.connector(
            FakeBridge(),
            registration_scope="next-update",
            **{"stream.partitioned.snapshot.pages.per.batch": "1"},
        )

        with self.assertRaisesRegex(InformixError, "added part-001.unl"):
            resumed.latest_offset("app.orders", options, end)

    def test_an_added_file_is_caught_on_resume(self):
        source = self._source(self._THREE_RECORDS)
        options = {"snapshot.source": source, "snapshot.split.bytes": "1"}
        end = self._first_batch(options)
        with open(os.path.join(source, "part-001.unl"), "w") as handle:
            handle.write("4|d|\n")

        with self.assertRaisesRegex(InformixError, "added part-001.unl"):
            self._resume(options, end)

    def test_a_removed_file_is_caught_on_resume(self):
        source = self._source(self._THREE_RECORDS, "4|d|\n")
        options = {"snapshot.source": source, "snapshot.split.bytes": "1"}
        end = self._first_batch(options)
        os.remove(os.path.join(source, "part-001.unl"))

        with self.assertRaisesRegex(InformixError, "removed part-001.unl"):
            self._resume(options, end)

    def test_a_replaced_file_is_caught_on_a_replanned_batch(self):
        # A batch re-planned after a restart reaches get_partitions without its
        # latest_offset, so the check must run there too.
        source = self._gzip_source(self._FIVE_RECORDS)
        options = {"snapshot.source": source, "snapshot.gzip.records.per.batch": "2"}
        planner = self.connector(FakeBridge())
        start = planner.latest_offset("app.orders", options, {})
        end = planner.latest_offset("app.orders", options, start)
        with open(os.path.join(source, "part-000.unl.gz"), "wb") as handle:
            handle.write(gzip.compress(b"9|x|\n8|y|\n7|z|\n6|w|\n5|v|\n"))

        with self.assertRaisesRegex(InformixError, "changed after its snapshot started"):
            self.connector(FakeBridge()).get_partitions("app.orders", options, start, end)

    def test_a_snapshot_without_a_manifest_pins_one_on_its_next_read(self):
        # A snapshot that began before manifests existed is pinned on its next read, which
        # then guards the rest of its serve.
        source = self._source(self._THREE_RECORDS)
        options = {"snapshot.source": source}
        connector = self.connector(FakeBridge())
        table = connector._table("app.orders", options)
        legacy_schema_id = "f" * 32

        connector._verify_unl_extract(table, options, "legacy-scope", legacy_schema_id, 90, set())
        self._rewrite_keeping_mtime(os.path.join(source, "part-000.unl"), "1|a|\n2|z|\n3|c|\n")
        path = os.path.join(source, "part-000.unl")

        with self.assertRaisesRegex(InformixError, "different content"):
            self.connector(FakeBridge())._verify_unl_extract(
                table, options, "legacy-scope", legacy_schema_id, 90, {path}
            )

    def test_the_fingerprint_samples_the_head_and_tail_of_a_large_file(self):
        # With a 4-byte sample, a 15-byte file is fingerprinted by its first and last 4
        # bytes: a same-size edit there is caught, one confined to the middle is not.
        source = self._source(self._THREE_RECORDS)
        options = {"snapshot.source": source}
        path = os.path.join(source, "part-000.unl")
        with mock.patch.object(informix_module, "_UNL_FINGERPRINT_SAMPLE_BYTES", 4):
            connector = self.connector(FakeBridge())
            table = connector._table("app.orders", options)
            connector._verify_unl_extract(table, options, "sample-scope", "e" * 32, 90, set())

            self._rewrite_keeping_mtime(path, "1|a|\n2|z|\n3|c|\n")
            self.connector(FakeBridge())._verify_unl_extract(
                table, options, "sample-scope", "e" * 32, 90, {path}
            )

            self._rewrite_keeping_mtime(path, "9|a|\n2|z|\n3|c|\n")
            with self.assertRaisesRegex(InformixError, "different content"):
                self.connector(FakeBridge())._verify_unl_extract(
                    table, options, "sample-scope", "e" * 32, 90, {path}
                )

    def test_an_invalid_record_index_is_rejected(self):
        source = self._gzip_source(self._FIVE_RECORDS)
        options = {"snapshot.source": source, "snapshot.gzip.records.per.batch": "2"}
        offset = self.connector(FakeBridge()).latest_offset("app.orders", options, {})
        for bad in (-1, True, "2"):
            with self.subTest(record_index=bad):
                broken = json.loads(json.dumps(offset))
                broken["snapshot"]["record_index"] = bad
                with self.assertRaisesRegex(ValueError, "record_index"):
                    informix_module._validated_offset(broken)

    def test_unl_hpl_custom_delimiter_serves_shaped_rows(self):
        # An HPL DELIMITED extract: tab-delimited, no trailing delimiter. With the
        # matching snapshot.unl.delimiter it shapes to the same rows as an UNLOAD extract
        # and transitions to the stream phase at the pinned boundary.
        source = self._source("1\talpha\n2\tbeta\n")
        options = {"snapshot.source": source, "snapshot.unl.delimiter": "\t"}
        rows, offset = self.connector(FakeBridge()).read_table("app.orders", {}, options)
        rows = list(rows)
        self.assertEqual(offset["phase"], "stream")
        self.assertEqual([(r["id"], r["value"]) for r in rows], [(1, "alpha"), (2, "beta")])
        for row in rows:
            self.assertEqual(row[informix_module.OP], "r")

    def test_unl_hpl_record_with_a_null_last_column_keeps_it(self):
        # HPL writes no trailing delimiter, so a NULL last column leaves the record ending in
        # the delimiter, as an UNLOAD record always does. With HPL's own delimiter that is
        # the empty field; with UNLOAD's, a record one field short still fails closed.
        source = self._source("1\talpha\n2\t\n")
        options = {"snapshot.source": source, "snapshot.unl.delimiter": "\t"}
        rows, _ = self.connector(FakeBridge()).read_table("app.orders", {}, options)
        self.assertEqual([(r["id"], r["value"]) for r in rows], [(1, "alpha"), (2, None)])
        unload = {"snapshot.source": self._source("1|alpha|\n2|\n")}
        connector = self.connector(FakeBridge(), registration_scope="unload-short-record")
        with self.assertRaisesRegex(InformixError, "has 1 fields but the table has 2"):
            list(connector.read_table("app.orders", {}, unload)[0])

    def test_a_unl_serve_gives_back_the_session_its_boundary_pin_opened(self):
        # The file serve plans its batches without a read, so it must give back the session
        # the first batch's boundary pin opened rather than hold its slot to the stream phase.
        connector = self.connector(FakeBridge())
        options = {"snapshot.source": self._source("1|alpha|\n2|beta|\n")}
        with mock.patch.object(connector, "_release_worker_connection") as release:
            end = connector.latest_offset("app.orders", options, {})
            self.assertEqual(release.call_count, 1)
            connector.get_partitions("app.orders", options, {}, end)
        # Its table lookup's, and its served snapshot's schema check's, which kept its
        # session when it was no lookup of its own.
        self.assertEqual(release.call_count, 3)

    def test_a_range_that_emitted_nothing_plans_no_partitions(self):
        # A re-plan of an advisory-only yield from no position, or of a table.migration
        # cutover seed, went to the .unl serve before the replay that emits nothing for
        # them: the first failed on its missing commit_lsn, and the seed, planned after
        # Restore, served the extract for a batch that held no rows.
        connector = self.connector(FakeBridge())
        options = {"snapshot.source": self._source("1|alpha|\n2|beta|\n")}
        advisory = {"dropped_mount_retry_count": 1}
        self.assertEqual(connector.get_partitions("app.orders", options, {}, advisory), [])
        end = connector.latest_offset("app.orders", options, {})
        seed = dict(end, handoff_seeded=True)
        self.assertEqual(connector.get_partitions("app.orders", options, {}, seed), [])
        self.assertTrue(connector.get_partitions("app.orders", options, {}, end))

    def test_a_dropped_mount_under_a_unl_partition_plan_is_retried_in_place(self):
        # get_partitions lists and splits the extract off the Volume mount. Spark has logged
        # the batch's end, so a dropped mount is retried in place, and one that stays down
        # fails the batch with the OSError it is, for Spark to plan again.
        connector = self.connector(FakeBridge())
        options = {"snapshot.source": self._source("1|alpha|\n2|beta|\n")}
        end = connector.latest_offset("app.orders", options, {})
        expected = connector.get_partitions("app.orders", options, {}, end)
        dropped = OSError(errno.ENOTCONN, "Transport endpoint is not connected")
        real_list = connector._list_unl_files
        failures = [dropped, dropped]

        def flaky(*args, **kwargs):
            if failures:
                raise failures.pop()
            return real_list(*args, **kwargs)

        sleep, slept = _sleeps_of_this_thread()
        with (
            mock.patch.object(connector, "_list_unl_files", side_effect=flaky),
            mock.patch.object(informix_module.time, "sleep", side_effect=sleep),
        ):
            self.assertEqual(connector.get_partitions("app.orders", options, {}, end), expected)
        self.assertEqual(len(slept), 2)

        with (
            mock.patch.object(connector, "_list_unl_files", side_effect=dropped) as listed,
            mock.patch.object(informix_module.time, "sleep"),
            self.assertRaises(OSError) as raised,
        ):
            connector.get_partitions("app.orders", options, {}, end)
        self.assertIs(raised.exception, dropped)
        self.assertEqual(listed.call_count, informix_module._TRANSIENT_VOLUME_IN_PROCESS_ATTEMPTS)

    def test_a_unl_serve_that_fails_to_plan_still_gives_back_its_session(self):
        # The boundary pin has opened a session by the time a bad extract fails the plan; the
        # failure must not strand that session and its slot.
        connector = self.connector(FakeBridge())
        options = {"snapshot.source": self._source("1|alpha|\n2|beta|\n")}
        with (
            mock.patch.object(
                connector, "_unl_snapshot_offset", side_effect=InformixError("bad extract")
            ),
            mock.patch.object(connector, "_release_worker_connection") as release,
            self.assertRaises(InformixError),
        ):
            connector.latest_offset("app.orders", options, {})
        release.assert_called_once()

    def test_a_unl_first_window_pins_its_boundary_under_a_connection_slot(self):
        # The pin opens CDC sessions on the source. Planned as metadata it bypassed
        # max.concurrent.connections, so the first windows of a pipeline's .unl tables
        # opened sessions all at once, past it. It takes a slot as a read does: a continuous
        # flow that gets none yields a retry, a triggered one fails.
        connector = self.connector(FakeBridge())
        options = {"snapshot.source": self._source("1|alpha|\n2|beta|\n")}
        bypass = []
        real_pin = connector._pin_unl_boundary

        def pin(*args, **kwargs):
            bypass.append(getattr(connector._call_state(), "bypass_capacity", False))
            return real_pin(*args, **kwargs)

        with mock.patch.object(connector, "_pin_unl_boundary", side_effect=pin):
            end = connector.latest_offset("app.orders", options, {})
        self.assertEqual(bypass, [False])
        self.assertIn("commit_lsn", end)
        unavailable = informix_module.ConnectionCapacityUnavailable("no slot")
        with mock.patch.object(connector, "_pin_unl_boundary", side_effect=unavailable):
            retry = connector.latest_offset("app.orders", options, {})
        self.assertNotIn("commit_lsn", retry)
        self.assertEqual(informix_module._capacity_retry_count(retry), 1)
        connector._trigger_available_now = True
        with (
            mock.patch.object(connector, "_pin_unl_boundary", side_effect=unavailable),
            self.assertRaises(informix_module.ConnectionCapacityUnavailable),
        ):
            connector.latest_offset("app.orders", options, {})

    def test_a_unl_cutover_seeds_from_the_token_not_the_extract(self):
        # Under table.migration the partitioned reader must not serve the .unl extract: the
        # cutover seeds from the parked token, as a staged snapshot's does.
        connector = self.connector(FakeBridge())
        options = {"snapshot.source": self._source("1|alpha|\n"), "snapshot.mode": "initial"}
        self.assertTrue(connector._unl_snapshot_serve(options, {}))
        self.assertFalse(connector._unl_snapshot_serve({**options, "table.migration": "true"}, {}))

    def test_unl_hpl_custom_delimiter_partitioned_fan_out_matches_serial(self):
        # The delimiter rides each unl_split descriptor, so the executor path parses an
        # HPL extract identically to the serial driver path -- row-for-row, no dup/loss.
        source = self._source("1\ta\n2\tb\n3\tc\n")
        options = {"snapshot.source": source, "snapshot.unl.delimiter": "\t"}
        serial = list(self.connector(FakeBridge()).read_table("app.orders", {}, options)[0])

        # Another snapshot, as a full refresh takes one: its own update's scope.
        connector = self.connector(FakeBridge(), registration_scope="fanned")
        with mock.patch.object(informix_module, "_UNL_SPLIT_TARGET_BYTES", 1):
            offset = connector.latest_offset("app.orders", options, {})
            partitions = connector.get_partitions("app.orders", options, {}, offset)
            fanned = [
                row
                for partition in partitions
                for row in connector.read_partition("app.orders", partition, options)
            ]
        self.assertTrue(partitions)
        self.assertTrue(all(p.get("delimiter") == "\t" for p in partitions))
        self.assertEqual(fanned, serial)

    def test_unl_hpl_escape_disabled_treats_backslash_as_literal_data(self):
        # snapshot.unl.escape=none disables escape processing (an HPL job that writes no
        # escapes): a backslash in a VARCHAR is literal rather than starting an escape.
        source = self._source("1|a\\b|\n")
        options = {"snapshot.source": source, "snapshot.unl.escape": "none"}
        rows, _ = self.connector(FakeBridge()).read_table("app.orders", {}, options)
        rows = list(rows)
        self.assertEqual(rows[0]["value"], "a\\b")

    def test_unl_delimiter_option_rejects_a_multi_character_value(self):
        with self.assertRaises(ValueError):
            self.connector(FakeBridge(), **{"snapshot.unl.delimiter": "||"})

    def test_a_line_break_is_neither_a_delimiter_nor_an_escape(self):
        # Records end at a newline whatever the options say: as the escape, "\n" took a
        # one-column NULL (an empty line) for an escaped newline and the row was lost, and
        # "\r" merged two records; as the delimiter, "\r" was taken too.
        for name in ("snapshot.unl.delimiter", "snapshot.unl.escape"):
            for char in ("\n", "\r"):
                with self.subTest(option=name, char=char):
                    with self.assertRaisesRegex(ValueError, "line break"):
                        self.connector(FakeBridge(), **{name: char})
                    with self.assertRaisesRegex(ValueError, "line break"):
                        self.connector(FakeBridge()).read_table_metadata(
                            "app.orders", {"snapshot.source": self._source("1|a|\n"), name: char}
                        )

    def test_unl_escape_equal_to_delimiter_is_rejected(self):
        with self.assertRaises(ValueError):
            self.connector(
                FakeBridge(),
                **{"snapshot.unl.delimiter": ",", "snapshot.unl.escape": ","},
            )

    def test_unl_source_null_field_becomes_none(self):
        source = self._source("1||\n")
        rows, _ = self.connector(FakeBridge()).read_table(
            "app.orders", {}, {"snapshot.source": source}
        )
        rows = list(rows)
        self.assertEqual(rows[0]["id"], 1)
        self.assertIsNone(rows[0]["value"])

    def test_unl_source_column_count_mismatch_fails_closed(self):
        source = self._source("1|a|extra|\n")
        rows, _ = self.connector(FakeBridge()).read_table(
            "app.orders", {}, {"snapshot.source": source}
        )
        with self.assertRaisesRegex(InformixError, "fields but the table has"):
            list(rows)

    def test_unl_source_missing_path_fails_closed(self):
        with self.assertRaisesRegex(InformixError, "not readable"):
            rows, _ = self.connector(FakeBridge()).read_table(
                "app.orders", {}, {"snapshot.source": "/no/such/unl/dir"}
            )
            list(rows)

    def test_unl_source_empty_directory_fails_closed(self):
        source = self._source()  # no files
        with self.assertRaisesRegex(InformixError, "no .unl files"):
            rows, _ = self.connector(FakeBridge()).read_table(
                "app.orders", {}, {"snapshot.source": source}
            )
            list(rows)

    def test_unl_partitioned_fan_out_matches_serial_and_covers_all_rows(self):
        # The fan-out gate: latest_offset pins the boundary, get_partitions emits one
        # unl_split per ~target-byte split (target forced to 8B here to split a single
        # 5-record file into 3 pieces), and the UNION of read_partition over every
        # descriptor equals the serial serve output row-for-row -- no dup, no loss,
        # identical shaping.
        source = self._source("1|a|\n2|b|\n3|c|\n4|d|\n5|e|\n")
        options = {"snapshot.source": source}
        serial = list(self.connector(FakeBridge()).read_table("app.orders", {}, options)[0])

        # Another snapshot, as a full refresh takes one: its own update's scope.
        connector = self.connector(FakeBridge(), registration_scope="fanned")
        with mock.patch.object(informix_module, "_UNL_SPLIT_TARGET_BYTES", 8):
            offset = connector.latest_offset("app.orders", options, {})
            partitions = connector.get_partitions("app.orders", options, {}, offset)
            fanned = [
                row
                for partition in partitions
                for row in connector.read_partition("app.orders", partition, options)
            ]
        # Boundary offset transitions straight to the stream phase at the pinned LSN.
        self.assertEqual(offset["phase"], "stream")
        self.assertEqual(offset["commit_lsn"], "90")
        # One 25B file at an 8B target -> 3 splits, all unl_split at the boundary LSN.
        self.assertEqual([p["kind"] for p in partitions], ["unl_split"] * 3)
        self.assertEqual({p["snapshot_lsn"] for p in partitions}, {90})
        # Splits tile the file contiguously (no gap/overlap).
        self.assertEqual(partitions[0]["start_byte"], 0)
        for earlier, later in zip(partitions, partitions[1:]):
            self.assertEqual(earlier["end_byte"], later["start_byte"])
        self.assertEqual(fanned, serial)
        self.assertEqual(
            [(r["id"], r["value"]) for r in fanned],
            [(i, c) for i, c in [(1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e")]],
        )

    def test_unl_split_bytes_option_controls_the_split_count(self):
        # The snapshot.split.bytes table option flows through to the byte target: a huge
        # target yields one split, a tiny one splits per record -- both serve every row.
        source = self._source("1|a|\n2|b|\n3|c|\n4|d|\n5|e|\n")
        base = {"snapshot.source": source}
        expected = [(1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e")]

        for target, want_splits in (("1000000", 1), ("1", 5)):
            options = {**base, "snapshot.split.bytes": target}
            connector = self.connector(FakeBridge(), registration_scope=f"split-{target}")
            offset = connector.latest_offset("app.orders", options, {})
            partitions = connector.get_partitions("app.orders", options, {}, offset)
            self.assertEqual(len(partitions), want_splits, target)
            fanned = [
                row
                for partition in partitions
                for row in connector.read_partition("app.orders", partition, options)
            ]
            self.assertEqual([(r["id"], r["value"]) for r in fanned], expected, target)

    def test_an_extracts_split_plan_is_probed_once_while_its_files_stand(self):
        # Each read planned every split of every file again, probing each boundary with a
        # ranged read: the offset once and the partitions twice, window after window.
        source = self._source("1|a|\n2|b|\n3|c|\n4|d|\n5|e|\n")
        options = {"snapshot.source": source, "snapshot.split.bytes": "1"}
        connector = self.connector(FakeBridge())
        planned = mock.Mock(side_effect=informix_module._unl_byte_splits)

        with mock.patch.object(informix_module, "_unl_byte_splits", planned):
            offset = connector.latest_offset("app.orders", options, {})
            connector.get_partitions("app.orders", options, {}, offset)
            connector.get_partitions("app.orders", options, {}, offset)
            self.assertEqual(planned.call_count, 1)
            path = next(iter(connector._list_unl_files(source, "app.orders")))
            os.utime(path, ns=(1, 1))
            connector._unl_all_splits(connector._table("app.orders", options), options)

        self.assertEqual(planned.call_count, 2)
        state = connector.__getstate__()
        self.assertNotIn("_unl_split_plans", state)

    def test_unl_split_bytes_option_rejects_a_non_positive_value(self):
        with self.assertRaises(ValueError):
            self.connector(FakeBridge(), **{"snapshot.split.bytes": "0"})

    def _drain_unl_windows(self, connector, options):
        """Drive the windowed partitioned serve to completion; return (rows, offsets)."""
        start: dict = {}
        rows: list[dict] = []
        offsets: list[dict] = []
        for _ in range(50):
            end = connector.latest_offset("app.orders", options, start)
            partitions = connector.get_partitions("app.orders", options, start, end)
            for partition in partitions:
                rows.extend(connector.read_partition("app.orders", partition, options))
            offsets.append(end)
            if end["phase"] == "stream":
                break
            start = end
        else:
            self.fail("windowed .unl serve did not reach the stream phase")
        return rows, offsets

    def test_unl_snapshot_windows_across_microbatches(self):
        # The windowing gate: with pages.per.batch=2 and a byte target that makes each
        # record its own split (5 splits), the serve runs 3 microbatches (2+2+1). Their
        # union equals the serial serve row-for-row -- no dup, no loss -- the split index
        # advances 2 -> 4, and only the final microbatch transitions to the stream phase.
        source = self._source("1|a|\n2|b|\n3|c|\n4|d|\n5|e|\n")
        options = {"snapshot.source": source, "snapshot.split.bytes": "1"}
        serial = list(self.connector(FakeBridge()).read_table("app.orders", {}, options)[0])

        connector = self.connector(
            FakeBridge(), **{"stream.partitioned.snapshot.pages.per.batch": "2"}
        )
        rows, offsets = self._drain_unl_windows(connector, options)

        self.assertEqual(len(offsets), 3)
        self.assertEqual([o["phase"] for o in offsets], ["snapshot", "snapshot", "stream"])
        # Non-terminal offsets advance the split index; all pin the same boundary LSN.
        self.assertEqual(offsets[0]["snapshot"]["page_index"], 2)
        self.assertEqual(offsets[1]["snapshot"]["page_index"], 4)
        self.assertEqual({o["commit_lsn"] for o in offsets}, {"90"})
        self.assertEqual(rows, serial)
        self.assertEqual(
            [(r["id"], r["value"]) for r in rows],
            [(i, c) for i, c in [(1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e")]],
        )

    def test_unl_snapshot_resumes_from_a_mid_snapshot_offset(self):
        # Resume: a snapshot-phase offset at split index 2 serves exactly splits [2,4) and
        # advances the index to 4 -- so a restart mid-snapshot neither repeats nor skips.
        source = self._source("1|a|\n2|b|\n3|c|\n4|d|\n5|e|\n")
        options = {"snapshot.source": source, "snapshot.split.bytes": "1"}
        connector = self.connector(
            FakeBridge(), **{"stream.partitioned.snapshot.pages.per.batch": "2"}
        )
        first = connector.latest_offset("app.orders", options, {})
        self.assertEqual(first["snapshot"]["page_index"], 2)

        resumed = connector.latest_offset("app.orders", options, first)
        self.assertEqual(resumed["snapshot"]["page_index"], 4)
        partitions = connector.get_partitions("app.orders", options, first, resumed)
        rows = [
            row
            for partition in partitions
            for row in connector.read_partition("app.orders", partition, options)
        ]
        self.assertEqual([(r["id"], r["value"]) for r in rows], [(3, "c"), (4, "d")])

    def test_a_unl_snapshot_refuses_a_split_size_or_field_format_changed_mid_way(self):
        # Its position is a split index into the plan these options give, and a record index
        # counted by the delimiter and escape: changed mid-snapshot, the same index named
        # other bytes, and rows were skipped or repeated while the files themselves matched.
        source = self._source("1|a|\n2|b|\n3|c|\n4|d|\n5|e|\n")
        options = {"snapshot.source": source, "snapshot.split.bytes": "1"}
        for name, value in (
            ("snapshot.split.bytes", "1000000"),
            ("snapshot.unl.escape", "none"),
            ("snapshot.unl.delimiter", ","),
        ):
            with self.subTest(option=name):
                connector = self.connector(
                    FakeBridge(), **{"stream.partitioned.snapshot.pages.per.batch": "2"}
                )
                first = connector.latest_offset("app.orders", options, {})
                self.assertEqual(first["phase"], "snapshot")
                changed = {**options, name: value}
                with self.assertRaisesRegex(InformixError, f"Option '{name}'.*changed from"):
                    connector.latest_offset("app.orders", changed, first)
                with self.assertRaisesRegex(InformixError, f"Option '{name}'.*changed from"):
                    connector.get_partitions("app.orders", changed, {}, first)
                # As it was, the snapshot goes on.
                self.assertEqual(
                    connector.latest_offset("app.orders", options, first)["snapshot"]["page_index"],
                    4,
                )

    def test_a_split_size_changed_inside_a_gzip_window_names_the_option(self):
        # The plan was made before the option was checked: inside a gzip file's record
        # window, the new plan put a plain file's split at the position, and the snapshot
        # failed for an extract changed (270), where the files had not, instead of saying
        # which option to set back (490).
        source = self._source("1|a|\n2|b|\n3|c|\n4|d|\n5|e|\n")
        with gzip.open(os.path.join(source, "part-001.unl.gz"), "wt") as handle:
            handle.write("6|f|\n7|g|\n8|h|\n9|i|\n10|j|\n")
        options = {
            "snapshot.source": source,
            "snapshot.split.bytes": "1",
            "snapshot.gzip.records.per.batch": "2",
        }
        connector = self.connector(
            FakeBridge(), **{"stream.partitioned.snapshot.pages.per.batch": "2"}
        )
        previous, offset = {}, connector.latest_offset("app.orders", options, {})
        for _ in range(20):
            if offset["phase"] != "snapshot" or self._position(offset)[2]:
                break
            previous, offset = offset, connector.latest_offset("app.orders", options, offset)
        self.assertTrue(self._position(offset)[2], "the serve reached a gzip record window")
        changed = {**options, "snapshot.split.bytes": "1000000"}
        with self.assertRaisesRegex(InformixError, "Option 'snapshot.split.bytes'.*changed from"):
            connector.latest_offset("app.orders", changed, offset)
        # A batch re-planned after a restart planned the splits first in the same way, and
        # the window that finishes the gzip file failed there (270).
        batches = [(previous, offset)]
        while batches[-1][1]["phase"] == "snapshot":
            start = batches[-1][1]
            batches.append((start, connector.latest_offset("app.orders", options, start)))
        for start, end in batches:
            restarted = self.connector(
                FakeBridge(), **{"stream.partitioned.snapshot.pages.per.batch": "2"}
            )
            with self.subTest(start=self._position(start) if start else None):
                with self.assertRaisesRegex(
                    InformixError, "Option 'snapshot.split.bytes'.*changed from"
                ):
                    restarted.get_partitions("app.orders", changed, start, end)

    def test_a_replanned_unl_window_refuses_a_schema_changed_since(self):
        # A window re-planned after a restart had no latest_offset to check drift first:
        # it served the extract's records under the new schema.
        source = self._source("1|a|\n2|b|\n3|c|\n4|d|\n5|e|\n")
        options = {"snapshot.source": source, "snapshot.split.bytes": "1"}
        bridge = FakeBridge()
        batch = {"stream.partitioned.snapshot.pages.per.batch": "2"}
        planned = self.connector(bridge, **batch)
        first = planned.latest_offset("app.orders", options, {})
        second = planned.latest_offset("app.orders", options, first)
        bridge.tables[0]["columns"].append({"name": "added", "type_name": "INTEGER"})
        for start, end in (({}, first), (first, second)):
            with self.subTest(start=bool(start)):
                restarted = self.connector(bridge, **batch)
                with self.assertRaisesRegex(InformixError, "schema changed"):
                    restarted.get_partitions("app.orders", options, start, end)

    def test_unl_read_partition_shapes_without_a_live_table(self):
        # A descriptor carries the column metadata, so the executor shapes rows with no
        # Table and no connection; local fallback reads (no token/host).
        source = self._source("7|hi|\n")
        path = os.path.join(source, "part-000.unl")
        partition = {
            "kind": "unl_split",
            "path": path,
            "start_byte": 0,
            "end_byte": os.path.getsize(path),
            "columns": [
                {"name": "id", "type_name": "INTEGER"},
                {"name": "value", "type_name": "VARCHAR"},
            ],
            "snapshot_lsn": 90,
            "exposed_name": "app.orders",
            "encoding": "iso8859-1",
        }
        rows = list(self.connector(FakeBridge()).read_partition("app.orders", partition, {}))
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0]["id"], rows[0]["value"]), (7, "hi"))
        self.assertEqual(rows[0][informix_module.OP], "r")
        self.assertIsNone(rows[0][informix_module.TX_ID])
        self.assertEqual(rows[0][informix_module.COMMIT_LSN], informix_module._sortable_lsn(90))

    def test_unl_read_partition_ranged_rest_read(self):
        # A descriptor with token+host reads via a Files-API ranged GET; the fake HTTP
        # layer honours the inclusive Range header, so the executor pulls exactly its
        # split's bytes without a local file.
        payload = b"3|x|\n4|y|\n"

        class _RangeResponse:
            status = 206

            def __init__(self, body):
                self._body = body

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def read(self, size=-1):
                return self._body if size < 0 else self._body[:size]

        def fake_urlopen(request, timeout=None):
            header = request.headers.get("Range")
            span = header.split("=", 1)[1]
            start, end = (int(part) for part in span.split("-"))
            return _RangeResponse(payload[start : end + 1])

        partition = {
            "kind": "unl_split",
            "path": "/Volumes/c/s/v/extract.unl",
            "start_byte": 0,
            "end_byte": len(payload),
            "columns": [
                {"name": "id", "type_name": "INTEGER"},
                {"name": "value", "type_name": "VARCHAR"},
            ],
            "snapshot_lsn": 90,
            "exposed_name": "app.orders",
            "encoding": "iso8859-1",
            "token": "dapi-batch-token",
            "host": "https://ws",
        }
        from databricks.labs.community_connector.sources.informix import lakebase_state

        with mock.patch.object(lakebase_state.urllib.request, "urlopen", fake_urlopen):
            rows = list(self.connector(FakeBridge()).read_partition("app.orders", partition, {}))
        self.assertEqual([(r["id"], r["value"]) for r in rows], [(3, "x"), (4, "y")])

    def _rejected_split(self, fuse_fallback: bool | None) -> tuple[dict, list]:
        # A split whose batch token the Files API now rejects (HTTP 401); the file is also
        # on the mount, as a Volume is. ``calls`` records each REST attempt.
        import io
        import urllib.error

        source = self._source("7|hi|\n8|yo|\n")
        path = os.path.join(source, "part-000.unl")
        partition = {
            "kind": "unl_split",
            "path": path,
            "start_byte": 0,
            "end_byte": os.path.getsize(path),
            "columns": [
                {"name": "id", "type_name": "INTEGER"},
                {"name": "value", "type_name": "VARCHAR"},
            ],
            "snapshot_lsn": 90,
            "exposed_name": "app.orders",
            "encoding": "iso8859-1",
            "token": "dapi-revoked-token",
            "host": "https://ws",
        }
        if fuse_fallback is not None:
            partition["fuse_fallback"] = fuse_fallback
        calls: list = []

        def rejecting_urlopen(request, timeout=None):
            calls.append(request.get_header("Range"))
            raise urllib.error.HTTPError(
                request.full_url, 401, "Unauthorized", {}, io.BytesIO(b"expired")
            )

        from databricks.labs.community_connector.sources.informix import lakebase_state

        patcher = mock.patch.object(lakebase_state.urllib.request, "urlopen", rejecting_urlopen)
        patcher.start()
        self.addCleanup(patcher.stop)
        return partition, calls

    def test_unl_split_reads_through_the_mount_after_a_401_under_auto(self):
        # The batch token can be revoked or expire after planning, and an executor can't
        # replace it: under ``auto`` the split's reads move to the mount after one try.
        partition, calls = self._rejected_split(fuse_fallback=True)
        with self.assertLogs(informix_modules.LOGGER, "WARNING") as logs:
            rows = list(self.connector(FakeBridge()).read_partition("app.orders", partition, {}))
        self.assertEqual([(r["id"], r["value"]) for r in rows], [(7, "hi"), (8, "yo")])
        self.assertEqual(len(calls), 1)
        self.assertIn("reading the split through the FUSE mount", "\n".join(logs.output))

    def test_unl_split_401_fails_under_rest_and_without_the_flag(self):
        # ``rest`` keeps its transport, and a descriptor without the flag stays strict.
        for fuse_fallback in (False, None):
            with self.subTest(fuse_fallback=fuse_fallback):
                partition, _calls = self._rejected_split(fuse_fallback)
                with self.assertRaisesRegex(Exception, "HTTP 401"):
                    list(self.connector(FakeBridge()).read_partition("app.orders", partition, {}))

    def test_unl_split_descriptors_flag_the_fuse_fallback_by_transport_mode(self):
        # The driver records whether the executor may fall back: yes under ``auto``, no
        # under ``rest``; with no token there is nothing to fall back from.
        source = self._source("1|a|\n2|b|\n")
        options = {"snapshot.source": source}

        for required, expected in ((False, True), (True, False)):
            with self.subTest(rest_required=required):
                connector = self.connector(FakeBridge())
                table = connector._table("app.orders", options)
                connector._staging_rest_required = required
                with mock.patch.object(
                    connector, "_staging_transport", return_value=_MountFilesApi()
                ):
                    descriptors = connector._unl_split_descriptors(
                        table, options, 90, start_split=0, window=8
                    )
                self.assertTrue(descriptors)
                self.assertTrue(all(d["fuse_fallback"] is expected for d in descriptors))
        connector = self.connector(FakeBridge())
        table = connector._table("app.orders", options)
        with mock.patch.object(connector, "_staging_transport", return_value=None):
            descriptors = connector._unl_split_descriptors(
                table, options, 90, start_split=0, window=8
            )
        self.assertTrue(descriptors)
        self.assertFalse(any("fuse_fallback" in d or "token" in d for d in descriptors))

    def test_unl_split_descriptors_drop_a_token_the_manifest_read_found_rejected(self):
        # The manifest read can find the token rejected and move ``auto`` to the mount; the
        # descriptors built after it then carry no token for the executors to retry.
        source = self._source("1|a|\n")
        options = {"snapshot.source": source}
        files = _MountFilesApi()
        transport = {"api": files}

        def rejecting_get(path):
            transport["api"] = None  # as _staging_transport does once nothing can replace it
            raise informix_module.WorkspaceHttpError("token rejected", 401)

        files.get = rejecting_get
        connector = self.connector(FakeBridge())
        table = connector._table("app.orders", options)
        with mock.patch.object(
            connector, "_staging_transport", side_effect=lambda: transport["api"]
        ):
            descriptors = connector._unl_split_descriptors(
                table, options, 90, start_split=0, window=8
            )
        self.assertTrue(descriptors)
        self.assertFalse(any("token" in d for d in descriptors))

    def test_unl_empty_files_are_skipped_without_a_ranged_read(self):
        # An empty table unloads to an empty file, and a ranged GET of an empty object is
        # refused (416): the serial serve and the split plan both skip it unread.
        source = self._source("", "1|a|\n2|b|\n")
        options = {"snapshot.source": source}
        connector = self.connector(FakeBridge())
        with mock.patch.object(connector, "_staging_transport", return_value=_MountFilesApi()):
            rows, _offset = connector.read_table("app.orders", {}, options)
            served = [(row["id"], row["value"]) for row in rows]
            splits = connector._unl_all_splits(connector._table("app.orders", options), options)
        self.assertEqual(served, [(1, "a"), (2, "b")])
        self.assertEqual([os.path.basename(split[0]) for split in splits], ["part-001.unl"])

    def test_unl_snapshot_serve_gate_excludes_delete_flow(self):
        options = {"snapshot.source": "/vol/x"}
        upsert = self.connector(FakeBridge())
        self.assertTrue(upsert._unl_snapshot_serve(options, {}))
        # A snapshot-phase offset is a continuation window -> still the file serve.
        self.assertTrue(upsert._unl_snapshot_serve(options, {"phase": "snapshot"}))
        # A committed (stream) offset means the snapshot finished -> ordinary CDC path.
        self.assertFalse(upsert._unl_snapshot_serve(options, _stream_offset()))
        # The delete channel never serves the file snapshot.
        deletes = self.connector(FakeBridge(), **{"isDeleteFlow": "true"})
        self.assertFalse(deletes._unl_snapshot_serve(options, {}))

    def test_initial_only_serves_its_extract_through_the_partitioned_reader(self):
        # Only snapshot.mode=initial took the partitioned file serve. initial_only fell
        # through to the embedded driver read, which holds a whole extract on the driver.
        options = {"snapshot.source": "/vol/x"}
        for mode, served in (("initial", True), ("initial_only", True), ("incremental", False)):
            with self.subTest(mode=mode):
                connector = self.connector(FakeBridge(), **{"snapshot.mode": mode})
                self.assertIs(connector._unl_snapshot_serve(options, {}), served)

    def test_a_table_snapshot_source_its_mode_never_reads_is_refused(self):
        # Set with a mode that takes no snapshot from it, the extract was ignored: a keyed
        # table's incremental copied the live table from today's position, a keyless
        # table's cdc_only skipped it, and a boundary with no extract did nothing. A keyless
        # table with no mode set takes initial, which reads it.
        source = self._source("1|a|\n")
        keyless = FakeBridge()
        keyless.tables = [_table(primary_keys=())]
        cases = (
            ("incremental", FakeBridge(), {"snapshot.source": source}, "snapshot.mode=incremental"),
            ("auto_snapshot", FakeBridge(), {"snapshot.source": source}, "auto_snapshot takes"),
            ("cdc_only", FakeBridge(), {"snapshot.source": source}, "cdc_only takes no"),
            ("cdc_only", keyless, {"snapshot.source": source}, "cdc_only reads no snapshot"),
            (None, FakeBridge(), {"snapshot.source": source}, "snapshot.mode=incremental"),
            # A keyed change log with none set takes incremental too.
            (
                None,
                FakeBridge(),
                {"snapshot.source": source, "append.only.ingestion": "true"},
                "snapshot.mode=incremental",
            ),
            ("initial", FakeBridge(), {"snapshot.boundary.lsn": "50"}, "has no snapshot.source"),
        )
        for mode, bridge, table_options, reason in cases:
            with self.subTest(mode=mode, options=sorted(table_options)):
                connector = self.connector(bridge)
                connector.options.pop("snapshot.mode")
                if mode is not None:
                    connector.options["snapshot.mode"] = mode
                with self.assertRaisesRegex(ValueError, f"is never read: .*{reason}"):
                    connector.read_table_metadata("app.orders", dict(table_options))
        accepted = (
            ("initial", FakeBridge(), {"snapshot.source": source}),
            ("initial_only", FakeBridge(), {"snapshot.source": source}),
            ("initial", keyless, {"snapshot.source": source}),
            (None, keyless, {"snapshot.source": source}),
        )
        for mode, bridge, table_options in accepted:
            with self.subTest(mode=mode, accepted=True):
                connector = self.connector(bridge)
                connector.options.pop("snapshot.mode")
                if mode is not None:
                    connector.options["snapshot.mode"] = mode
                connector.read_table_metadata("app.orders", dict(table_options))
        # A boundary for the connection's extract.
        connector = self.connector(FakeBridge(), **{"snapshot.source": source})
        connector.read_table_metadata("app.orders", {"snapshot.boundary.lsn": "50"})

    def test_an_append_only_table_with_no_snapshot_mode_loads_its_extract(self):
        # With no snapshot.mode set, an append-only table took cdc_only: its snapshot.source
        # was refused at registration, and its first read started at today's log. It
        # takes initial now: the extract is served, as the partitioned reader plans it. A
        # keyed table's unset mode is still incremental, which takes no extract.
        source = self._source("1|alpha|\n2|beta|\n")
        options = {"snapshot.source": source}
        bridge = FakeBridge()
        bridge.tables = [_table(primary_keys=())]
        connector = self.connector(bridge, registration_scope="append-default-extract")
        connector.options.pop("snapshot.mode")
        connector.read_table_metadata("app.orders", dict(options))
        self.assertTrue(connector._unl_snapshot_serve(dict(options), {}, "app.orders"))
        rows, offset = connector.read_table("app.orders", {}, dict(options))
        self.assertEqual(sorted(r["value"] for r in rows), ["alpha", "beta"])
        self.assertEqual(offset["phase"], "stream")
        keyed = self.connector(FakeBridge(), registration_scope="keyed-default-extract")
        keyed.options.pop("snapshot.mode")
        self.assertFalse(keyed._unl_snapshot_serve(dict(options), {}, "app.orders"))
        cdc_only = self.connector(bridge, **{"snapshot.mode": "cdc_only"})
        self.assertFalse(cdc_only._unl_snapshot_serve(dict(options), {}, "app.orders"))

    def test_an_append_only_cdc_only_start_reads_its_spilled_runs_again(self):
        # Every other start publishes its boundary and clears the marks of the spilled
        # runs at or past it; an append-only table's cdc_only start did not. A full refresh
        # on the page an earlier update's spilled transaction committed on read it again,
        # found it marked done, wrote no pages, and failed to read them (221) on every retry.
        bridge = FakeBridge()
        bridge.tables = [_table(primary_keys=())]
        connector = self.connector(
            bridge, registration_scope="append-cdc-only", **{"snapshot.mode": "cdc_only"}
        )
        calls = []
        with mock.patch.object(
            connector,
            "_reset_spilled_runs",
            side_effect=lambda _table, channels, lsn: calls.append((channels, lsn)),
        ):
            _rows, offset = connector.read_table(
                "app.orders", {}, {"append.only.ingestion": "true"}
            )

        self.assertEqual(offset["phase"], "stream")
        self.assertEqual(calls, [(["upsert"], int(offset["commit_lsn"]))])

    def test_a_staged_snapshot_beside_a_connection_extract_serves_its_own_pages(self):
        # incremental's blocking fallback (a cursor scan here) stages several pages of the
        # live table. Its next batch's offset, phase snapshot, read as a split window of
        # the connection's extract: the window past the extract's one split ended the
        # snapshot, and the staged pages after the first were never served.
        bridge = FakeBridge()
        bridge.rows = [{"id": i, "value": f"v{i}"} for i in range(1, 6)]
        connector = self._partitioned_connector(
            bridge,
            **{
                "snapshot.source": self._source("7|from-the-extract|\n"),
                "snapshot.mode": "incremental",
                "keyless.snapshot.page.size": "1",
                "stream.partitioned.snapshot.pages.per.batch": "1",
            },
        )

        served, offsets = self._drive_partitioned_snapshot(
            connector, options={"snapshot.scan": "cursor"}
        )

        self.assertEqual(sorted(row["id"] for row in served), [1, 2, 3, 4, 5])
        self.assertEqual(offsets[-1]["phase"], "stream")
        self.assertGreater(len(offsets), 2)

    def test_a_fallback_snapshot_of_another_mode_reads_the_table_not_the_extract(self):
        # With snapshot.source on the connection, incremental's blocking fallback (a cursor
        # scan, a DATETIME key) served the extract on the driver, an auto_snapshot
        # resnapshot an old one, while a chunked copy read the live table.
        source = self._source("7|from-the-extract|\n")
        connector = self.connector(
            FakeBridge(), **{"snapshot.source": source, "snapshot.mode": "incremental"}
        )

        rows, _ = connector.read_table("app.orders", {}, {"snapshot.scan": "cursor"})

        self.assertEqual(sorted(row["id"] for row in rows), [1, 2])

    def _manifest(self, source: str, boundary) -> None:
        with open(os.path.join(source, "_manifest.json"), "w") as handle:
            json.dump({"boundary_lsn": boundary, "note": "ignored key"}, handle)

    def test_unl_boundary_lsn_option_sets_the_boundary(self):
        # FakeBridge: minimum_lsn=1, current_lsn=90. An operator LSN of 50 is used as
        # the authoritative boundary instead of the connector self-pinning at 90.
        source = self._source("1|a|\n2|b|\n")
        rows, offset = self.connector(FakeBridge()).read_table(
            "app.orders", {}, {"snapshot.source": source, "snapshot.boundary.lsn": "50"}
        )
        rows = list(rows)
        self.assertEqual(offset["phase"], "stream")
        self.assertEqual(offset["commit_lsn"], "50")
        for row in rows:
            self.assertEqual(row[informix_module.OP], "r")
            self.assertEqual(row[informix_module.COMMIT_LSN], informix_module._sortable_lsn(50))

    def test_an_operator_boundary_records_its_schema_for_a_later_schema_change(self):
        # An operator-supplied boundary initializes the table under a schema node the
        # reader's history starts from, as a self-pinned one does, so a column added once
        # the snapshot is served steps the stream instead of failing on missing history.
        source = self._source("1|a|\n2|b|\n")
        bridge = FakeBridge()
        options = {"snapshot.source": source, "snapshot.boundary.lsn": "50"}
        _, offset = self.connector(bridge).read_table("app.orders", {}, dict(options))
        self.assertEqual(offset["phase"], "stream")
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]

        _, stepped = self.connector(bridge).read_table("app.orders", offset, dict(options))

        live = _schema_fingerprint(Table.parse(bridge.tables[0], "demo"))
        self.assertEqual(stepped["schema_fingerprint"], live)

    def test_unl_boundary_lsn_from_manifest(self):
        source = self._source("1|a|\n")
        self._manifest(source, "55")
        _, offset = self.connector(FakeBridge()).read_table(
            "app.orders", {}, {"snapshot.source": source}
        )
        self.assertEqual(offset["commit_lsn"], "55")

    def test_unl_boundary_lsn_option_wins_over_manifest(self):
        source = self._source("1|a|\n")
        self._manifest(source, "55")
        _, offset = self.connector(FakeBridge()).read_table(
            "app.orders", {}, {"snapshot.source": source, "snapshot.boundary.lsn": "50"}
        )
        self.assertEqual(offset["commit_lsn"], "50")

    def test_unl_boundary_lsn_absent_self_pins(self):
        source = self._source("1|a|\n")
        _, offset = self.connector(FakeBridge()).read_table(
            "app.orders", {}, {"snapshot.source": source}
        )
        # No option, no manifest -> self-pin at the bridge high_water (90).
        self.assertEqual(offset["commit_lsn"], "90")

    def test_unl_boundary_lsn_below_minimum_fails_closed(self):
        bridge = FakeBridge()
        bridge.minimum = 60  # log recycled past 50 -> gap
        source = self._source("1|a|\n")
        with self.assertRaisesRegex(InformixError, "retained/current log range"):
            rows, _ = self.connector(bridge).read_table(
                "app.orders", {}, {"snapshot.source": source, "snapshot.boundary.lsn": "50"}
            )
            list(rows)

    def test_unl_boundary_is_named_where_it_was_given_and_not_kept_for_initial_only(self):
        # Message 266 named snapshot.boundary.lsn for a manifest's boundary. initial_only
        # reads no log after the extract, so a boundary the log recycled past failed it
        # for nothing; and an append-only table refuses initial_only, read directly too.
        bridge = FakeBridge()
        bridge.minimum = 60
        source = self._source("1|a|\n")
        self._manifest(source, "55")
        with self.assertRaisesRegex(InformixError, "_manifest.json boundary_lsn=55"):
            rows, _ = self.connector(bridge).read_table(
                "app.orders", {}, {"snapshot.source": source}
            )
            list(rows)
        # A blank option is none: the boundary is the manifest's, and named as it.
        connector = self.connector(bridge, registration_scope="blank-boundary")
        options = {"snapshot.source": source, "snapshot.boundary.lsn": "   "}
        with self.assertRaisesRegex(InformixError, "_manifest.json boundary_lsn=55"):
            connector._pin_unl_boundary(
                connector._table("app.orders", options), options, connector._pipeline_scope()
            )
        options = {"snapshot.source": source, "snapshot.mode": "initial_only"}
        # The server refuses a CDC session below its log's minimum (-83713, probed on
        # 14.10): checked there, initial_only's exemption failed all the same.
        with mock.patch.object(
            bridge, "validate_initial_lsn", side_effect=InformixError("cdc_activatesess -83713")
        ):
            rows, offset = self.connector(bridge).read_table("app.orders", {}, dict(options))
        self.assertEqual([row["id"] for row in rows], [1])
        self.assertEqual(offset["commit_lsn"], "55")
        # A boundary of 0 starts no schema node, in any mode.
        with self.assertRaisesRegex(InformixError, "retained/current log range"):
            self.connector(bridge).read_table(
                "app.orders", {}, {**options, "snapshot.boundary.lsn": "0"}
            )
        connector = self.connector(FakeBridge())
        table = connector._table("app.orders", {})
        with self.assertRaisesRegex(ValueError, "supports only snapshot.mode=initial"):
            connector._pin_unl_boundary(
                table, {**options, "append.only.ingestion": "true"}, connector._pipeline_scope()
            )

    def test_unl_boundary_lsn_above_current_fails_closed(self):
        source = self._source("1|a|\n")
        with self.assertRaisesRegex(InformixError, "retained/current log range"):
            rows, _ = self.connector(FakeBridge()).read_table(
                "app.orders", {}, {"snapshot.source": source, "snapshot.boundary.lsn": "95"}
            )
            list(rows)

    def test_unl_boundary_lsn_non_integer_option_fails_closed(self):
        source = self._source("1|a|\n")
        with self.assertRaises(InformixError):
            rows, _ = self.connector(FakeBridge()).read_table(
                "app.orders", {}, {"snapshot.source": source, "snapshot.boundary.lsn": "abc"}
            )
            list(rows)

    def test_unl_boundary_lsn_non_integer_manifest_fails_closed(self):
        source = self._source("1|a|\n")
        self._manifest(source, "not-a-number")
        with self.assertRaises(InformixError):
            rows, _ = self.connector(FakeBridge()).read_table(
                "app.orders", {}, {"snapshot.source": source}
            )
            list(rows)

    def test_unl_boundary_lsn_connection_option_validated_at_construction(self):
        with self.assertRaisesRegex(ValueError, "snapshot.boundary.lsn"):
            self.connector(FakeBridge(), **{"snapshot.boundary.lsn": "-3"})

    def test_unl_boundary_lsn_idempotent_across_latest_offset_calls(self):
        source = self._source("1|a|\n")
        options = {"snapshot.source": source, "snapshot.boundary.lsn": "50"}
        connector = self.connector(FakeBridge())
        first = connector.latest_offset("app.orders", options, {})
        second = connector.latest_offset("app.orders", options, {})
        self.assertEqual(first["commit_lsn"], "50")
        self.assertEqual(first, second)
