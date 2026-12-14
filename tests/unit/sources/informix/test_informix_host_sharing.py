"""Tests of informix_host_sharing.py.

Sharing CDC shards between a host's flow processes, and the snapshot drain pool.
"""

from __future__ import annotations

import contextlib
import dataclasses
import errno
import fcntl
import hashlib
import multiprocessing.connection
import os
import pickle
import random as random_module
import shutil
import socket
import stat
import tempfile
import threading
import time
import types
import unittest
from datetime import date, datetime
from decimal import Decimal
from unittest import mock

from informix_test_support import (
    Column,
    CommittedTransaction,
    FakeBridge,
    InformixError,
    InformixLakeflowConnect,
    LakeflowContractCase,
    Table,
    _bridge_config,
    _capture_descriptor,
    _catalog_column,
    _IndexScanSource,
    _OfflineLakebase,
    _schema_fingerprint,
    _SharedCdcShard,
    _SnapshotDrainPool,
    _stream_offset,
    _table,
    informix_module,
    informix_modules,
)


class HostSharingContractTests(LakeflowContractCase):
    """The contract suite's tests of host_sharing: run against the in-memory bridge."""

    def test_registration_table_is_shared_across_schema_instances(self):
        first_bridge = FakeBridge()
        second_bridge = FakeBridge()
        first_bridge.get_table = mock.Mock(wraps=first_bridge.get_table)
        second_bridge.get_table = mock.Mock(wraps=second_bridge.get_table)
        first_bridge.list_tables = mock.Mock(wraps=first_bridge.list_tables)
        options = {
            "hostname": "informix.example",
            "server": "ol_informix",
            "snapshot.staging.location": "/Volumes/test/default/informix_state",
            "registration_scope": "shared-schema-catalog",
        }
        first = self.connector(first_bridge, **options)
        second = self.connector(second_bridge, **options)

        first_schema = first.get_table_schema("app.orders", {})
        second_schema = second.get_table_schema("app.orders", {})

        self.assertEqual(
            [field.name for field in first_schema.fields],
            [field.name for field in second_schema.fields],
        )
        # One targeted lookup, shared across instances via the coordinator cache;
        # the catalog is never scanned wholesale.
        first_bridge.get_table.assert_called_once()
        second_bridge.get_table.assert_not_called()
        first_bridge.list_tables.assert_not_called()

    def test_live_catalog_datetime_qualifier_is_normalized_for_cdc(self):
        column = _catalog_column(
            {"colname": "updated_at", "coltype": 10, "collength": 0x130F, "colno": 2}
        )
        self.assertEqual(column["length"], 0x000F)
        self.assertTrue(column["cdc_supported"])

        unsupported = _catalog_column(
            {"colname": "invalid", "coltype": 10, "collength": 0x1314, "colno": 3}
        )
        self.assertFalse(unsupported["cdc_supported"])

    def test_catalog_accepts_interval_qualifiers(self):
        column = _catalog_column(
            {"colname": "elapsed", "coltype": 14, "collength": 0x0C4D, "colno": 2}
        )  # DAY(3) TO FRACTION(3), kept in the collength layout the decoder reads
        self.assertEqual((column["type_name"], column["length"]), ("INTERVAL", 0x0C4D))
        self.assertTrue(column["cdc_supported"])
        mixed = _catalog_column({"colname": "bad", "coltype": 14, "collength": 0x0624, "colno": 3})
        self.assertFalse(mixed["cdc_supported"])
        fraction = _catalog_column(
            {"colname": "jitter", "coltype": 14, "collength": 0x03CD, "colno": 4}
        )  # FRACTION TO FRACTION(3)
        self.assertTrue(fraction["cdc_supported"])

    def test_catalog_names_blob_and_clob_columns(self):
        # A live catalog reports both as fixed-length opaque types (coltype 41) named by
        # their extended type; any other opaque type keeps its generic name.
        for extended, expected in (("blob", "BLOB"), ("clob", "CLOB"), ("point", "UDT_FIXED")):
            with self.subTest(extended):
                column = _catalog_column(
                    {
                        "colname": "doc",
                        "coltype": 41,
                        "collength": 72,
                        "colno": 2,
                        "extended_name": extended,
                        "extended_owner": "informix",
                    }
                )
                self.assertEqual(column["type_name"], expected)
                self.assertFalse(column["cdc_supported"])

    def test_an_interval_key_is_copied_by_the_blocking_snapshot(self):
        raw = _table()
        raw["columns"][0] = {"name": "id", "type_name": "INTERVAL", "length": 0x084A}
        table = Table.parse(raw, "demo")
        connector = self.connector(FakeBridge())
        self.assertEqual(connector._incremental_datetime_chunk_exprs(table, {}), ({}, False))
        self.assertIn("INTERVAL", informix_module._LITERAL_UNSAFE_KEY_TYPES)

    def test_a_float_key_is_copied_by_the_blocking_snapshot(self):
        # A keyset bound renders the last key into SQL, and a float has no exact literal
        # (the renderer raises TypeError on one), so a float key pages by position, under
        # any of its names: DOUBLE, DOUBLE PRECISION and REAL passed the guard and failed.
        for type_name in ("FLOAT", "SMALLFLOAT", "DOUBLE", "DOUBLE PRECISION", "REAL"):
            with self.subTest(type_name=type_name):
                raw = _table()
                raw["columns"][0] = {"name": "id", "type_name": type_name}
                table = Table.parse(raw, "demo")
                connector = self.connector(FakeBridge())
                self.assertEqual(
                    connector._incremental_datetime_chunk_exprs(table, {}), ({}, False)
                )
                self.assertIn(type_name, informix_module._LITERAL_UNSAFE_KEY_TYPES)

    def test_a_boolean_key_is_copied_by_the_blocking_snapshot(self):
        # Informix compares a BOOLEAN for equality only and writes it 't' or 'f', so a key
        # with one has no keyset bound to render: it pages by position.
        for type_name in ("BOOLEAN", "BOOL"):
            with self.subTest(type_name=type_name):
                raw = _table()
                raw["columns"][0] = {"name": "id", "type_name": type_name}
                table = Table.parse(raw, "demo")
                connector = self.connector(FakeBridge())
                self.assertEqual(
                    connector._incremental_datetime_chunk_exprs(table, {}), ({}, False)
                )
                self.assertIn(type_name, informix_module._LITERAL_UNSAFE_KEY_TYPES)

    def test_catalog_enables_implemented_scalar_cdc_types(self):
        for type_id in (17, 18, 43):
            with self.subTest(type_id=type_id):
                column = _catalog_column(
                    {"colname": "value", "coltype": type_id, "collength": 100, "colno": 1}
                )
                self.assertTrue(column["cdc_supported"])

    def test_a_schema_is_nullable_only_where_a_null_can_land(self):
        # Under string.null.byte=null every string column was nullable, though only a
        # character value can hold a NUL byte; and NVL or COALESCE outermost, which
        # replace any NULL, left a nullable column nullable.
        bridge = FakeBridge()
        bridge.tables[0]["columns"] += [
            {"name": "code", "type_name": "VARCHAR", "length": 8, "nullable": False},
            {
                "name": "amount",
                "type_name": "DECIMAL",
                "nullable": False,
                "precision": 5,
                "scale": 0xFF,
            },
        ]
        options = {
            "decimal.variable.type": "string",
            "transform_columns": '{"value": "NVL(value, \'none\')"}',
        }

        schema = self.connector(bridge).get_table_schema("app.orders", options)

        nullable = {field.name: field.nullable for field in schema.fields}
        self.assertEqual(
            {name: nullable[name] for name in ("id", "value", "code", "amount")},
            {"id": False, "value": False, "code": True, "amount": False},
        )

    def test_catalog_native_type_ids_are_not_confused_with_complex_types(self):
        expected = {
            19: "SET",
            20: "MULTISET",
            21: "LIST",
            22: "ROW",
            23: "COLLECTION",
            40: "UDT_VAR",
            41: "UDT_FIXED",
            43: "LVARCHAR",
            45: "BOOLEAN",
            52: "BIGINT",
            53: "BIGSERIAL",
            101: "BLOB",
            102: "CLOB",
        }
        for type_id, type_name in expected.items():
            with self.subTest(type_id=type_id):
                column = _catalog_column(
                    {"colname": "value", "coltype": type_id, "collength": 8, "colno": 1}
                )
                self.assertEqual(column["type_name"], type_name)

    def test_catalog_resolves_builtin_extended_scalar_types(self):
        lvarchar = _catalog_column(
            {
                "colname": "value",
                "coltype": 40,
                "collength": 16,
                "colno": 1,
                "tabid": 100,
                "extended_id": 1,
                "extended_name": "lvarchar",
                "extended_owner": "informix",
            }
        )
        boolean = _catalog_column(
            {
                "colname": "enabled",
                "coltype": 41,
                "collength": 1,
                "colno": 2,
                "tabid": 100,
                "extended_id": 5,
                "extended_name": "boolean",
                "extended_owner": "informix",
            }
        )

        self.assertEqual(lvarchar["type_name"], "LVARCHAR")
        self.assertTrue(lvarchar["cdc_supported"])
        self.assertEqual(boolean["type_name"], "BOOLEAN")
        self.assertTrue(boolean["cdc_supported"])

    def test_catalog_does_not_promote_user_defined_builtin_names(self):
        for coltype, extended_name, expected in (
            (40, "lvarchar", "UDT_VAR"),
            (41, "boolean", "UDT_FIXED"),
        ):
            with self.subTest(extended_name=extended_name):
                column = _catalog_column(
                    {
                        "colname": "value",
                        "coltype": coltype,
                        "collength": 16,
                        "extended_name": extended_name,
                        "extended_owner": "application",
                    }
                )

                self.assertEqual(column["type_name"], expected)
                self.assertFalse(column["cdc_supported"])

    def test_cdc_descriptors_use_client_locale_encoding(self):
        connector = self.connector(**{"CLIENT_LOCALE": "en_US.819"})
        table = connector._table("app.orders", {})
        descriptor = _capture_descriptor(table, informix_module._client_encoding(connector.options))
        self.assertEqual(
            {column["encoding"] for column in descriptor["descriptors"]},
            {"iso8859-1"},
        )

    def test_an_unload_line_loses_only_its_terminator(self):
        # A carriage return before the line's own end may be the last column's data.
        fields = informix_module._parse_unload_fields
        self.assertEqual(fields("1|x\r\r\n", delimiter="|", escape="\\"), ["1", "x\r"])
        self.assertEqual(fields("1|x|\r\n", delimiter="|", escape="\\"), ["1", "x"])
        self.assertEqual(fields("1|x|\n", delimiter="|", escape="\\"), ["1", "x"])

    def test_a_table_option_left_empty_is_one_not_set(self):
        # A form sends "" for a field nobody filled in. Read as set, an empty table
        # option shadowed the connection's value with the default, or failed as an
        # invalid one. Only "" counts: blanks are something typed. The escape is no
        # exception: it takes "none" to disable escaping.
        clean = informix_module._options_set
        options = {
            "snapshot.mode": "",
            "snapshot.unl.escape": "",
            "snapshot.unl.delimiter": "\t",
            "primary.keys": " ",
            "x": "1",
        }
        self.assertEqual(
            clean(options),
            {
                "snapshot.unl.delimiter": "\t",
                "primary.keys": " ",
                "x": "1",
            },
        )
        same = {"x": "1"}
        self.assertIs(clean(same), same)
        self.assertIsNone(clean(None))
        connector = self.connector(FakeBridge(), **{"append.delete.tombstones": "false"})
        self.assertFalse(connector._append_delete_tombstones({}))
        metadata = connector.read_table_metadata(
            "app.orders", {"append.delete.tombstones": "", "snapshot.mode": "", "snapshot.scan": ""}
        )
        self.assertEqual(metadata["primary_keys"], ["id"])
        # A tab is a delimiter, at the connection too.
        tabbed = self.connector(FakeBridge(), **{"snapshot.unl.delimiter": "\t"})
        self.assertEqual(tabbed.options["snapshot.unl.delimiter"], "\t")

    def test_a_drain_is_handed_to_this_updates_pool_whichever_scope_it_stages_under(self):
        connector = self.connector(FakeBridge())
        current = connector._pipeline_scope()
        table = Table.parse(_table(), "demo")
        handed = {}

        class _Pool:
            def submit(self, job_key, **job):
                handed["job"] = job
                raise RuntimeError("handed over")

        def pool_for(key, submit=None, **_):
            handed["pool"] = key
            pool = _Pool()
            submit(pool)
            return pool

        with (
            mock.patch.object(informix_module, "_snapshot_drain_pool", pool_for),
            self.assertRaisesRegex(RuntimeError, "handed over"),
        ):
            connector._drain_via_snapshot_daemon(table, {}, "e" * 32, "5" * 32, False)
        self.assertEqual(handed["pool"][1], current)
        self.assertEqual(handed["job"]["pipeline_scope"], "e" * 32)
        self.assertEqual(handed["job"]["registration_scope"], current)

    def test_a_keyless_snapshot_pages_by_its_most_selective_index_unless_told_not_to(self):
        table = Table.parse(_table(primary_keys=()), "demo")
        source = _IndexScanSource(random_module.Random(1))
        source.indexes = [(["id"], [True], 5), (["id", "ratio"], [False, False], 9)]
        connector = self.connector(source)
        # ratio is not ingested, so only the index on id will do, in its own direction.
        self.assertEqual(connector._scan_index(table, {}), (["id"], [True]))
        self.assertEqual(
            connector._scan_index(table, {"snapshot.scan": "keyset"}), (["id"], [True])
        )
        # A nullable column is no obstacle: its NULL rows are read as a group of their own.
        source.indexes.append((["value", "id"], [False, True], 7))
        self.assertEqual(connector._scan_index(table, {}), (["value", "id"], [False, True]))
        source.indexes = source.indexes[:2]
        self.assertIsNone(connector._scan_index(table, {"snapshot.scan": "cursor"}))
        # A keyed table pages by its key, and columns named for it are a mistake.
        keyed = Table.parse(_table(), "demo")
        self.assertIsNone(connector._scan_index(keyed, {}))
        with self.assertRaisesRegex(InformixError, "has a key and pages by that"):
            informix_module._ensure_materializable(keyed, {"snapshot.scan": "keyset(id)"})
        informix_module._ensure_materializable(keyed, {"snapshot.scan": "keyset"})
        informix_module._ensure_materializable(table, {"snapshot.scan": "keyset(id)"})
        # Set on the connection, it is refused the same way; a table's own value wins.
        on_connection = self.connector(FakeBridge(), **{"snapshot.scan": "keyset(id)"})
        with self.assertRaisesRegex(InformixError, "has a key and pages by that"):
            on_connection.read_table_metadata("app.orders", {})
        on_connection.read_table_metadata("app.orders", {"snapshot.scan": "keyset"})

    def test_locale_honors_spark_lowercased_keys(self):
        # Spark hands option keys to the Python Data Source lowercased, so a
        # user's ``CLIENT_LOCALE`` / ``DB_LOCALE`` arrive as ``client_locale`` /
        # ``db_locale``. The bridge config must pick those up, not fall back to
        # the utf8 default (which produced 0xa0 decode failures against a
        # Latin-1 source).
        config = _bridge_config(
            {
                "hostname": "host",
                "database": "db",
                "user": "user",
                "password": "secret",
                "server": "srv",
                "client_locale": "en_US.819",
                "db_locale": "en_US.819",
            }
        )
        self.assertEqual(config["client_locale"], "en_US.819")
        self.assertEqual(config["db_locale"], "en_US.819")
        self.assertEqual(
            informix_module._client_encoding({"client_locale": "en_US.819"}),
            "iso8859-1",
        )

    def test_cdc_streamable_does_not_require_a_primary_key(self):
        # The split that makes all of this possible: cdc_startcapture takes no key,
        # so capture capability and merge capability are different questions.
        columns = (
            informix_module.Column(name="id", type_name="INTEGER", nullable=False),
            informix_module.Column(name="value", type_name="VARCHAR", length=20),
        )
        keyless = informix_module.Table(
            database="demo", owner="app", name="orders", columns=columns, primary_keys=()
        )
        keyed = informix_module.Table(
            database="demo", owner="app", name="orders", columns=columns, primary_keys=("id",)
        )
        uncapturable = informix_module.Table(
            database="demo",
            owner="app",
            name="orders",
            columns=(informix_module.Column(name="id", type_name="INTEGER", cdc_supported=False),),
            primary_keys=(),
        )

        self.assertTrue(informix_module._cdc_streamable(keyless))
        self.assertFalse(informix_module._cdc_capable(keyless))
        self.assertTrue(informix_module._cdc_capable(keyed))
        self.assertFalse(informix_module._cdc_streamable(uncapturable))


class HostShardEndpointPathTests(unittest.TestCase):
    """The shard's socket path must fit AF_UNIX's sun_path, even under a long TMPDIR."""

    def _paths(self, temp_dir):
        private = os.stat_result((stat.S_IFDIR | 0o700, 0, 0, 0, os.getuid(), 0, 0, 0, 0, 0))
        with (
            mock.patch.object(informix_module.tempfile, "gettempdir", return_value=temp_dir),
            mock.patch.object(informix_module.os, "makedirs"),
            mock.patch.object(informix_module.os, "lstat", return_value=private),
        ):
            return informix_module._HostShardEndpoints().paths(("ns", "scope", "upsert", 0))

    def test_a_platform_without_posix_locks_shares_within_the_process(self):
        # Without fcntl, a user id or O_NOFOLLOW (Windows) the ImportError or AttributeError
        # failed the read, where an unusable directory turns host sharing off.
        for missing in ("getuid", "O_NOFOLLOW"):
            with self.subTest(missing=missing):
                endpoints = informix_module._HostShardEndpoints()
                if missing == "O_NOFOLLOW":
                    endpoints.directory = tempfile.mkdtemp()
                original = getattr(informix_module.os, missing)
                delattr(informix_module.os, missing)
                try:
                    with self.assertLogs(informix_modules.LOGGER, "WARNING"):
                        led = informix_module._host_shard_try_lead(
                            endpoints, ("ns", "scope", "upsert", 0), lambda: None, {}
                        )
                finally:
                    setattr(informix_module.os, missing, original)
                self.assertFalse(led)
                self.assertIn("AttributeError", endpoints.unavailable)

    def test_a_passing_failure_to_lead_leaves_sharing_on_and_no_key_file_behind(self):
        # Out of descriptors, disk space, or a socket name still bound: every later poll of
        # the process shared within it, beside the leader another process became, for good,
        # and a key file staged and not moved into place stayed.
        import multiprocessing.connection

        key = ("ns", "passing-scope", "upsert", 0)
        for failure in (
            {"Listener": OSError(errno.EADDRINUSE, "Address already in use")},
            {"replace": OSError(errno.ENOSPC, "No space left on device")},
            {"Listener": OSError(errno.EMFILE, "Too many open files")},
        ):
            with self.subTest(failure):
                directory = tempfile.mkdtemp(dir="/tmp")
                self.addCleanup(shutil.rmtree, directory, True)
                endpoints = informix_module._HostShardEndpoints(directory)
                patches = [
                    mock.patch.object(multiprocessing.connection, name, side_effect=error)
                    if name == "Listener"
                    else mock.patch.object(informix_module.os, name, side_effect=error)
                    for name, error in failure.items()
                ]
                with contextlib.ExitStack() as stack:
                    for patch in patches:
                        stack.enter_context(patch)
                    stack.enter_context(self.assertLogs(informix_modules.LOGGER, "WARNING"))
                    led = informix_module._host_shard_try_lead(endpoints, key, lambda: None, {})
                self.assertFalse(led)
                self.assertFalse(endpoints.unavailable)
                _lock, _socket, key_path = endpoints.paths(key)
                staged = os.path.basename(key_path) + "."
                left = os.listdir(os.path.dirname(key_path))
                self.assertFalse([name for name in left if name.startswith(staged)])
        # Read-only, the directory will not serve: sharing goes within the process.
        endpoints = informix_module._HostShardEndpoints(tempfile.mkdtemp(dir="/tmp"))
        self.addCleanup(shutil.rmtree, endpoints.directory, True)
        with (
            mock.patch.object(
                multiprocessing.connection,
                "Listener",
                side_effect=OSError(errno.EROFS, "Read-only file system"),
            ),
            self.assertLogs(informix_modules.LOGGER, "WARNING"),
        ):
            self.assertFalse(informix_module._host_shard_try_lead(endpoints, key, lambda: None, {}))
        self.assertIn("OSError", endpoints.unavailable)

    def test_a_short_temp_directory_is_used(self):
        _, socket_path, _ = self._paths("/tmp")
        self.assertTrue(socket_path.startswith(f"/tmp/informix-cdc-shards-{os.getuid()}/"))

    def test_a_long_temp_directory_falls_back_to_tmp(self):
        _, socket_path, _ = self._paths("/var/folders/" + "x" * 70 + "/T")
        self.assertTrue(socket_path.startswith(f"/tmp/informix-cdc-shards-{os.getuid()}/"))
        self.assertLessEqual(len(os.fsencode(socket_path)), 100)


class HostShardRetireRaceTests(unittest.TestCase):
    KEY = ("namespace", "retire-race-scope", "upsert", 0)
    CONFIG = {"timeout_seconds": 5, "max_records": 256, "buffer_cap": 10, "subscriber_ttl": 300.0}

    def test_a_poll_while_an_idle_shard_retires_leaves_no_shard_it_does_not_lead(self):
        # An idle shard left the registry under the registry lock and gave its lead up after
        # it. A poll in between still found this process leading, made a new shard and
        # reader thread, and the lead went: another process could then lock and lead the
        # shard too, two sessions reading its tables.
        directory = tempfile.mkdtemp(dir="/tmp")
        self.addCleanup(shutil.rmtree, directory, True)
        endpoints = informix_module._HostShardEndpoints(directory)
        table = Table.parse(_table(), "demo")
        real_lock = informix_module._shared_cdc_registry_lock()
        armed, threads = [], []

        def poll():
            informix_module._host_shard_poll(
                self.KEY,
                lambda: None,
                self.CONFIG,
                table.native_identity,
                table,
                _capture_descriptor(table),
                0,
                0,
                endpoints,
            )

        class Hooked:
            def __enter__(self):
                real_lock.acquire()
                return self

            def __exit__(self, *exc):
                real_lock.release()
                if armed and len(threads) < 1:
                    thread = threading.Thread(target=poll, daemon=True)
                    threads.append(thread)
                    thread.start()
                    thread.join(0.5)
                return False

        hooked = Hooked()

        def cleanup():
            informix_module._SHARED_CDC_SHARDS.pop(self.KEY, None)
            informix_module._SHARED_CDC_THREADS.pop(self.KEY, None)
            informix_module._host_shard_stop_leading(endpoints, self.KEY)

        self.addCleanup(cleanup)
        with (
            mock.patch.object(informix_module, "_HOST_SHARD_ENDPOINTS", endpoints),
            mock.patch.object(informix_module, "_shared_cdc_registry_lock", lambda: hooked),
            mock.patch.object(informix_module, "_run_shared_cdc_shard", lambda *_: None),
        ):
            self.assertTrue(
                informix_module._host_shard_try_lead(endpoints, self.KEY, lambda: None, self.CONFIG)
            )
            shard = informix_module._SHARED_CDC_SHARDS[self.KEY]
            armed.append(True)
            self.assertTrue(informix_module._retire_shared_cdc_shard(self.KEY, shard))
            armed.clear()
            for thread in threads:
                thread.join(5)

            self.assertEqual(len(threads), 1)
            self.assertEqual(
                self.KEY in informix_module._SHARED_CDC_SHARDS, self.KEY in endpoints.leading
            )

    def test_taking_the_lead_drops_the_connection_to_the_old_leader_and_makes_none_to_itself(self):
        # Two polls of one process failed over at once: one took the lead, and the other,
        # with no connection left, connected to the socket again, now this process's own
        # listener. That connection, and the thread serving it, stayed for good; so did one
        # held to the old leader before.
        directory = tempfile.mkdtemp(dir="/tmp")
        self.addCleanup(shutil.rmtree, directory, True)
        endpoints = informix_module._HostShardEndpoints(directory)

        def cleanup():
            informix_module._SHARED_CDC_SHARDS.pop(self.KEY, None)
            informix_module._SHARED_CDC_THREADS.pop(self.KEY, None)
            informix_module._host_shard_stop_leading(endpoints, self.KEY)

        self.addCleanup(cleanup)
        old = mock.Mock()
        endpoints.clients[self.KEY] = old
        with mock.patch.object(informix_module, "_run_shared_cdc_shard", lambda *_: None):
            self.assertTrue(
                informix_module._host_shard_try_lead(endpoints, self.KEY, lambda: None, self.CONFIG)
            )
        old.close.assert_called_once_with()
        self.assertNotIn(self.KEY, endpoints.clients)
        with (
            mock.patch.object(socket.socket, "connect", side_effect=AssertionError("connected")),
            self.assertRaises(ConnectionRefusedError),
        ):
            informix_module._host_shard_request(endpoints, self.KEY, {})
        self.assertNotIn(self.KEY, endpoints.clients)

    def test_taking_the_lead_wakes_a_poll_still_on_the_old_connection(self):
        # The lead closed the connection to the old leader while another thread's poll of
        # this process was waiting on it, under its own lock: the poll waited out the whole
        # reply timeout (60 s), and the descriptor closed under it could be reused.
        directory = tempfile.mkdtemp(dir="/tmp")
        self.addCleanup(shutil.rmtree, directory, True)
        endpoints = informix_module._HostShardEndpoints(directory)
        _lock_path, socket_path, key_path = endpoints.paths(self.KEY)
        authkey = os.urandom(32)
        with open(key_path, "wb") as handle:
            handle.write(authkey)
        listener = multiprocessing.connection.Listener(socket_path, family="AF_UNIX")
        peers = []

        def serve():  # accepts and shakes hands, and never answers a poll
            connection = listener.accept()
            multiprocessing.connection.deliver_challenge(connection, authkey)
            multiprocessing.connection.answer_challenge(connection, authkey)
            peers.append(connection)

        threading.Thread(target=serve, daemon=True).start()

        def cleanup():
            informix_module._SHARED_CDC_SHARDS.pop(self.KEY, None)
            informix_module._SHARED_CDC_THREADS.pop(self.KEY, None)
            informix_module._host_shard_stop_leading(endpoints, self.KEY)
            for peer in peers:
                peer.close()
            with contextlib.suppress(OSError):
                listener.close()

        self.addCleanup(cleanup)
        result = {}

        def follow():
            started = time.monotonic()
            with contextlib.suppress(Exception):
                informix_module._host_shard_request(endpoints, self.KEY, {"poll": 1})
            result["seconds"] = time.monotonic() - started

        with mock.patch.object(informix_module, "_HOST_SHARD_REPLY_SECONDS", 4.0):
            follower = threading.Thread(target=follow, daemon=True)
            follower.start()
            deadline = time.monotonic() + 5
            while self.KEY not in endpoints.clients and time.monotonic() < deadline:
                time.sleep(0.01)
            connection = endpoints.clients[self.KEY]
            time.sleep(0.2)  # the poll now waits for the leader's reply
            with mock.patch.object(informix_module, "_run_shared_cdc_shard", lambda *_: None):
                self.assertTrue(
                    informix_module._host_shard_try_lead(
                        endpoints, self.KEY, lambda: None, self.CONFIG
                    )
                )
            time.sleep(0.3)
            for peer in peers:
                peer.close()  # the old leader goes
            follower.join(10)
        self.assertLess(result["seconds"], 2.0)
        self.assertTrue(connection.closed)

    def test_a_lead_whose_thread_cannot_start_gives_the_lead_back(self):
        # Out of threads, the accept thread's start raised after the lead was recorded: this
        # process kept the lock and a listener nobody accepted on, took itself for the
        # leader at every later poll, and each follower waited out its timeout each poll.
        directory = tempfile.mkdtemp(dir="/tmp")
        self.addCleanup(shutil.rmtree, directory, True)
        endpoints = informix_module._HostShardEndpoints(directory)

        def cleanup():
            informix_module._SHARED_CDC_SHARDS.pop(self.KEY, None)
            informix_module._SHARED_CDC_THREADS.pop(self.KEY, None)
            informix_module._host_shard_stop_leading(endpoints, self.KEY)

        self.addCleanup(cleanup)
        start = threading.Thread.start

        def refuse_accept(thread):
            if thread.name.startswith("informix-host-shard-"):
                raise RuntimeError("can't start new thread")
            return start(thread)

        with (
            mock.patch.object(informix_module, "_HOST_SHARD_ENDPOINTS", endpoints),
            mock.patch.object(informix_module, "_run_shared_cdc_shard", lambda *_: None),
            mock.patch.object(threading.Thread, "start", refuse_accept),
            self.assertLogs(informix_modules.LOGGER, "WARNING") as logs,
        ):
            led = informix_module._host_shard_try_lead(
                endpoints, self.KEY, lambda: None, self.CONFIG
            )

        # Raised, it failed the read instead of sending it direct, and the shard it had made
        # stayed in the registry with no lead.
        self.assertFalse(led)
        self.assertIn("could not lead host-shared CDC shard", logs.output[-1])
        self.assertNotIn(self.KEY, informix_module._SHARED_CDC_SHARDS)
        self.assertNotIn(self.KEY, endpoints.leading)
        lock_path, socket_path, _ = endpoints.paths(self.KEY)
        self.assertFalse(os.path.lexists(socket_path))
        descriptor = os.open(lock_path, os.O_RDWR)
        self.addCleanup(os.close, descriptor)
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def test_a_lead_given_back_takes_the_shard_a_sibling_made_for_it(self):
        # Whether the lead made its shard was asked after the lock that recorded the lead was
        # let go: a sibling thread's poll, seeing the key led, made the shard in between, and
        # a lead given back when its thread could not start left that shard reading with no
        # lead, beside the leader another process became.
        directory = tempfile.mkdtemp(dir="/tmp")
        self.addCleanup(shutil.rmtree, directory, True)
        endpoints = informix_module._HostShardEndpoints(directory)

        def cleanup():
            informix_module._SHARED_CDC_SHARDS.pop(self.KEY, None)
            informix_module._SHARED_CDC_THREADS.pop(self.KEY, None)
            informix_module._host_shard_stop_leading(endpoints, self.KEY)

        self.addCleanup(cleanup)
        config = self.CONFIG

        class SiblingPolls(dict):
            # The sibling's poll, at the moment the lead is recorded.
            def __setitem__(self, key, value):
                super().__setitem__(key, value)
                informix_module._shared_cdc_shard(key, reader_factory=lambda: None, **config)

        endpoints.leading = SiblingPolls()
        start = threading.Thread.start

        def refuse_accept(thread):
            if thread.name.startswith("informix-host-shard-"):
                raise RuntimeError("can't start new thread")
            return start(thread)

        with (
            mock.patch.object(informix_module, "_HOST_SHARD_ENDPOINTS", endpoints),
            mock.patch.object(informix_module, "_run_shared_cdc_shard", lambda *_: None),
            mock.patch.object(threading.Thread, "start", refuse_accept),
            self.assertLogs(informix_modules.LOGGER, "WARNING"),
        ):
            led = informix_module._host_shard_try_lead(
                endpoints, self.KEY, lambda: None, self.CONFIG
            )

        self.assertFalse(led)
        self.assertNotIn(self.KEY, informix_module._SHARED_CDC_SHARDS)

    def test_a_given_up_shard_retiring_later_leaves_a_newer_lead_alone(self):
        # A shard given up leaves the registry and its thread idles out. Retiring then, it
        # gave up the key's lead whatever shard held it: the one this process had led the
        # key with again since.
        directory = tempfile.mkdtemp(dir="/tmp")
        self.addCleanup(shutil.rmtree, directory, True)
        endpoints = informix_module._HostShardEndpoints(directory)

        def cleanup():
            informix_module._SHARED_CDC_SHARDS.pop(self.KEY, None)
            informix_module._SHARED_CDC_THREADS.pop(self.KEY, None)
            informix_module._host_shard_stop_leading(endpoints, self.KEY)

        self.addCleanup(cleanup)
        with (
            mock.patch.object(informix_module, "_HOST_SHARD_ENDPOINTS", endpoints),
            mock.patch.object(informix_module, "_run_shared_cdc_shard", lambda *_: None),
        ):
            self.assertTrue(
                informix_module._host_shard_try_lead(endpoints, self.KEY, lambda: None, self.CONFIG)
            )
            given_up = informix_module._SHARED_CDC_SHARDS.pop(self.KEY)
            informix_module._host_shard_stop_leading(endpoints, self.KEY)
            self.assertTrue(
                informix_module._host_shard_try_lead(endpoints, self.KEY, lambda: None, self.CONFIG)
            )

            self.assertTrue(informix_module._retire_shared_cdc_shard(self.KEY, given_up))

            self.assertIn(self.KEY, endpoints.leading)
            self.assertIsNot(informix_module._SHARED_CDC_SHARDS[self.KEY], given_up)


class HostShardLeakTests(unittest.TestCase):
    """What a warm worker kept of an earlier update's host-shared shards."""

    KEY = ("namespace", "leak-scope", "upsert", 0)
    CONFIG = {"timeout_seconds": 5, "max_records": 256, "buffer_cap": 10, "subscriber_ttl": 300.0}

    def test_giving_up_a_lead_shuts_the_listening_socket_down_before_closing_it(self):
        # On Linux, closing a socket does not wake a thread blocked in its accept(), and
        # each lead given up left its accept thread and listening socket in a warm worker;
        # a shutdown does wake it.
        directory = tempfile.mkdtemp(dir="/tmp")
        self.addCleanup(shutil.rmtree, directory, True)
        endpoints = informix_module._HostShardEndpoints(directory)
        calls = mock.Mock()
        listener = types.SimpleNamespace(
            _listener=types.SimpleNamespace(_socket=calls.socket), close=calls.close
        )
        endpoints.leading[self.KEY] = {"listener": listener, "connections": set(), "lock_fd": -1}

        informix_module._host_shard_stop_leading(endpoints, self.KEY)

        self.assertEqual([call[0] for call in calls.mock_calls], ["socket.shutdown", "close"])

    def test_giving_up_a_lead_ends_the_threads_serving_its_followers(self):
        # A follower accepted is served by a thread waiting for its next poll, without a
        # bound; the lead given up closed only the listener, so a follower that never polled
        # again kept that thread and both ends of its connection for good.
        import multiprocessing.connection

        directory = tempfile.mkdtemp(dir="/tmp")
        self.addCleanup(shutil.rmtree, directory, True)
        endpoints = informix_module._HostShardEndpoints(directory)

        def cleanup():
            informix_module._SHARED_CDC_SHARDS.pop(self.KEY, None)
            informix_module._SHARED_CDC_THREADS.pop(self.KEY, None)
            informix_module._host_shard_stop_leading(endpoints, self.KEY)

        self.addCleanup(cleanup)
        with mock.patch.object(informix_module, "_run_shared_cdc_shard", lambda *_: None):
            self.assertTrue(
                informix_module._host_shard_try_lead(endpoints, self.KEY, lambda: None, self.CONFIG)
            )
        _lock_path, socket_path, key_path = endpoints.paths(self.KEY)
        with open(key_path, "rb") as handle:
            authkey = handle.read()
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            sock.connect(socket_path)
            follower = multiprocessing.connection.Connection(sock.detach())
        self.addCleanup(follower.close)
        multiprocessing.connection.answer_challenge(follower, authkey)
        multiprocessing.connection.deliver_challenge(follower, authkey)
        deadline = time.monotonic() + 5
        while not endpoints.leading[self.KEY].get("connections") and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(len(endpoints.leading[self.KEY]["connections"]), 1)

        informix_module._host_shard_stop_leading(endpoints, self.KEY)

        # The serving thread woke and hung up: the follower reads the end of its stream.
        self.assertTrue(follower.poll(5))
        with self.assertRaises(EOFError):
            follower.recv()

    def test_a_poll_changes_the_shared_mirrors_only_under_the_endpoints_lock(self):
        # Every poll looks the mirrors over under the lock for an earlier update's
        # (_host_shard_forget_other_scopes): one on another thread changing them outside it
        # failed that look, "dictionary changed size during iteration".
        endpoints = informix_module._HostShardEndpoints()
        held = []

        class Watched(dict):
            def pop(self, *args):
                held.append(endpoints.lock.locked())
                return super().pop(*args)

            def __setitem__(self, key, value):
                held.append(endpoints.lock.locked())
                super().__setitem__(key, value)

        endpoints.mirrors = Watched()
        table = Table.parse(_table(), "demo")
        view = informix_module._SharedCdcSnapshot(table, "f", 0, 10, [], True, None)
        with (
            mock.patch.object(informix_module, "_host_shard_try_lead", return_value=False),
            mock.patch.object(
                informix_module, "_host_shard_request", return_value=("ok", "payload")
            ),
            mock.patch.object(informix_module, "_unwire_view", return_value=view),
            mock.patch.object(informix_module, "_wire_table", return_value={}),
        ):
            for _ in range(2):
                informix_module._host_shard_poll(
                    self.KEY,
                    lambda: None,
                    self.CONFIG,
                    table.native_identity,
                    table,
                    {},
                    0,
                    0,
                    endpoints,
                    "o",
                )
        self.assertEqual(held, [True, True, True, True])

    def test_an_accept_thread_of_a_lead_given_up_leaves_the_next_lead_alone(self):
        # A lead given up and taken again by this process before its old accept thread saw
        # it: the thread found the key led still, failed accept on the closed listener until
        # it gave the new lead up, its followers with it.
        endpoints = informix_module._HostShardEndpoints()
        old = mock.Mock()
        old.accept.side_effect = OSError(errno.EBADF, "Bad file descriptor")
        successor = {"listener": mock.Mock(), "lock_fd": -1}
        endpoints.leading[self.KEY] = successor
        with mock.patch.object(informix_module.time, "sleep"):
            informix_module._host_shard_accept(endpoints, self.KEY, old, b"k")
        self.assertEqual(old.accept.call_count, 1)
        self.assertIs(endpoints.leading[self.KEY], successor)
        successor["listener"].close.assert_not_called()

    def test_two_scopes_polling_in_one_process_keep_each_others_connections(self):
        # Two streams of one process on the same database, each with its scope: each poll
        # tore down the other's connections and mirrors, one in use included. Only a scope
        # no poll has used for a subscriber's TTL goes.
        endpoints = informix_module._HostShardEndpoints()
        one, two = ("namespace", "one", "upsert", 0), ("namespace", "two", "upsert", 0)
        clients = {one: mock.Mock(), two: mock.Mock()}
        endpoints.clients.update(clients)
        now = [1000.0]
        # Each has polled: a connection is made by a poll of its scope.
        endpoints.scope_seen.update({("namespace", "one"): 1000.0, ("namespace", "two"): 1000.0})
        with mock.patch.object(informix_module.time, "monotonic", side_effect=lambda: now[0]):
            informix_module._host_shard_forget_other_scopes(endpoints, one, 300)
            informix_module._host_shard_forget_other_scopes(endpoints, two, 300)
            now[0] += 200
            informix_module._host_shard_forget_other_scopes(endpoints, one, 300)
            self.assertEqual(set(endpoints.clients), {one, two})
            now[0] += 301  # two has not polled for 501 s
            informix_module._host_shard_forget_other_scopes(endpoints, one, 300)
        self.assertEqual(set(endpoints.clients), {one})
        clients[two].close.assert_called_once_with()
        clients[one].close.assert_not_called()

    def test_a_request_lock_evicted_while_waited_on_still_orders_its_requests(self):
        # Another scope's cleanup took a key's lock out while a request waited on it: the
        # waiter went on under the lock taken out, and the next request made a lock of its
        # own, the two sending and receiving on one socket at once, each able to read the
        # other's reply.
        endpoints = informix_module._HostShardEndpoints()
        key = ("namespace", "evicted", "upsert", 0)
        active, peak = [0], [0]
        entered, release = threading.Event(), threading.Event()

        class Connection:
            def send(self, request):
                active[0] += 1
                peak[0] = max(peak[0], active[0])
                entered.set()
                release.wait(2)

            def poll(self, seconds):
                return True

            def recv(self):
                active[0] -= 1
                return ("ok", None)

            def close(self):
                pass

        endpoints.clients[key] = Connection()
        first = endpoints.client_locks.setdefault(key, threading.Lock())
        first.acquire()  # a request in flight
        waiting = threading.Thread(
            target=informix_module._host_shard_request, args=(endpoints, key, {}), daemon=True
        )
        waiting.start()
        time.sleep(0.1)  # waiting on the lock
        endpoints.client_locks.pop(key)  # taken out by another scope's cleanup
        first.release()
        self.assertTrue(entered.wait(2))
        later = threading.Thread(
            target=informix_module._host_shard_request, args=(endpoints, key, {}), daemon=True
        )
        later.start()
        time.sleep(0.2)
        release.set()
        waiting.join(2)
        later.join(2)
        self.assertEqual(peak[0], 1)

    def test_a_reply_for_another_table_is_not_mirrored(self):
        # A reply read by the wrong request was kept as the asking table's mirror, whose last
        # commit the next poll told the leader it held: that table's own commits below it
        # never came.
        endpoints = informix_module._HostShardEndpoints()
        other = Table.parse(_table(name="other"), "demo")
        view = informix_module._SharedCdcSnapshot(other, "f", 0, 10, [], True, None)
        with (
            mock.patch.object(informix_module, "_host_shard_try_lead", return_value=False),
            mock.patch.object(
                informix_module, "_host_shard_request", return_value=("ok", "payload")
            ),
            mock.patch.object(informix_module, "_unwire_view", return_value=view),
            mock.patch.object(informix_module, "_wire_table", return_value={}),
        ):
            table = Table.parse(_table(), "demo")
            polled = informix_module._host_shard_poll(
                ("namespace", "mirror", "upsert", 0),
                lambda: None,
                {"subscriber_ttl": 300.0},
                table.native_identity,
                table,
                {},
                0,
                0,
                endpoints,
                "o",
            )
        self.assertIsNone(polled)
        self.assertEqual(dict(endpoints.mirrors), {})

    def test_a_scope_with_a_request_in_flight_keeps_its_connection(self):
        # A scope counts as idle from when its last poll began, and a follower's request
        # waits up to a minute on its leader: under a shared-state wait shorter than that,
        # another scope's poll closed the connection the request was waiting on.
        endpoints = informix_module._HostShardEndpoints()
        one, two = ("namespace", "one", "upsert", 0), ("namespace", "two", "upsert", 0)
        connection = mock.Mock()
        endpoints.clients[two] = connection
        in_flight = endpoints.client_locks.setdefault(two, threading.Lock())
        in_flight.acquire()
        endpoints.scope_seen[("namespace", "two")] = 0.0
        informix_module._host_shard_forget_other_scopes(endpoints, one, 1)
        self.assertIs(endpoints.clients.get(two), connection)
        connection.close.assert_not_called()
        in_flight.release()
        informix_module._host_shard_forget_other_scopes(endpoints, one, 1)
        self.assertNotIn(two, endpoints.clients)
        self.assertNotIn(two, endpoints.client_locks)
        connection.close.assert_called_once_with()

    def test_a_drain_is_submitted_while_no_worker_can_retire(self):
        # The pool was found, then the job submitted: between the two the last idle worker
        # could retire and take the pool out of the registry, and the job waited on a pool
        # with no worker until its consumer's watchdog failed it (280).
        held = []
        key = ("namespace", "submit-scope")
        self.addCleanup(informix_module._SNAPSHOT_DRAIN_POOLS.pop, key, None)
        self.addCleanup(informix_module._SNAPSHOT_DRAIN_THREADS.pop, key, None)
        with mock.patch.object(informix_module, "_run_snapshot_drain_worker", lambda *_: None):
            informix_module._snapshot_drain_pool(
                key,
                reader_factory=lambda: None,
                thread_count=1,
                submit=lambda pool: held.append(
                    informix_module._snapshot_drain_registry_lock().locked()
                ),
            )
        self.assertEqual(held, [True])

    def test_a_new_update_drops_what_this_process_held_for_the_last_ones_shards(self):
        # A warm worker's next update polls shards under another scope: the last update's
        # mirrors, connections and locks went nowhere. Another endpoint's are its own.
        endpoints = informix_module._HostShardEndpoints()
        old, new = ("namespace", "old", "upsert", 0), ("namespace", "new", "upsert", 0)
        other = ("another", "old", "upsert", 0)
        clients = {old: mock.Mock(), other: mock.Mock()}
        endpoints.clients.update(clients)
        endpoints.client_locks.update({old: threading.Lock(), other: threading.Lock()})
        endpoints.mirrors.update(
            {(old, "t", "o"): (0, 0, {}, ()), (other, "t", "o"): (0, 0, {}, ())}
        )

        informix_module._host_shard_forget_other_scopes(endpoints, new)

        self.assertEqual(list(endpoints.clients), [other])
        self.assertEqual(list(endpoints.client_locks), [other])
        self.assertEqual(list(endpoints.mirrors), [(other, "t", "o")])
        clients[old].close.assert_called_once_with()
        clients[other].close.assert_not_called()
        # The current scope's own are kept.
        current = mock.Mock()
        endpoints.clients[new] = current
        informix_module._host_shard_forget_other_scopes(endpoints, new)
        self.assertIs(endpoints.clients[new], current)
        current.close.assert_not_called()


class HostSharedCdcTests(unittest.TestCase):
    """cdc.shared.session=host (the default): the flow processes on one host share each
    shard through a leader process, reached over a Unix socket and elected by a lock."""

    KEY = ("namespace", "scope", "upsert", 0)
    CONFIG = {"timeout_seconds": 5, "max_records": 256, "buffer_cap": 10, "subscriber_ttl": 300.0}

    def setUp(self):
        self._shared_state = tempfile.TemporaryDirectory()
        self._lakebase = _OfflineLakebase().install(self)
        self.directory = tempfile.mkdtemp(dir="/tmp")
        self.addCleanup(shutil.rmtree, self.directory, True)
        self.endpoints = []
        self.addCleanup(self._close_endpoints)
        self.table = Table.parse(_table(), "demo")
        self.identity = self.table.native_identity
        self.capture = _capture_descriptor(self.table)
        self.shard = _SharedCdcShard()
        patcher = mock.patch.object(
            informix_module, "_shared_cdc_shard", lambda *a, **k: self.shard
        )
        patcher.start()
        self.addCleanup(patcher.stop)

    def tearDown(self):
        self._shared_state.cleanup()

    def _close_endpoints(self):
        for endpoints in self.endpoints:
            self._die(endpoints)

    def process(self):
        endpoints = informix_module._HostShardEndpoints(self.directory)
        self.endpoints.append(endpoints)
        return endpoints

    def test_a_leader_gives_an_idle_shard_up(self):
        # A shard belongs to one update of a pipeline. A process kept warm over many
        # updates held a lock, a listening socket and two files for every shard it had
        # ever led. Once a shard has no reader the leader lets go of them, and whoever
        # polls next leads it.
        leader = self.process()
        self.assertTrue(
            informix_module._host_shard_try_lead(leader, self.KEY, lambda: None, self.CONFIG)
        )
        _lock_path, socket_path, key_path = leader.paths(self.KEY)
        self.assertTrue(os.path.exists(socket_path) and os.path.exists(key_path))
        informix_module._host_shard_stop_leading(leader, self.KEY)
        self.assertNotIn(self.KEY, leader.leading)
        self.assertFalse(os.path.exists(socket_path) or os.path.exists(key_path))
        informix_module._host_shard_stop_leading(leader, self.KEY)  # again: nothing to do
        other = self.process()
        self.assertTrue(
            informix_module._host_shard_try_lead(other, self.KEY, lambda: None, self.CONFIG)
        )

    @staticmethod
    def _die(endpoints):
        """What a leader process's exit does: its lock and listener go away, leaving the
        socket file behind, as a killed process does; its serve threads hang up."""
        for key, leading in list(endpoints.leading.items()):
            del endpoints.leading[key]
            socket_path = endpoints.paths(key)[1]
            kept = socket_path + ".kept"
            if os.path.exists(socket_path):
                os.rename(socket_path, kept)
            try:
                leading["listener"].close()  # its finalizer would unlink the socket file
            except OSError:
                pass
            if os.path.exists(kept):
                os.rename(kept, socket_path)
            os.close(leading["lock_fd"])
        for connection in endpoints.clients.values():
            connection.close()
        endpoints.clients.clear()

    def poll(self, endpoints, commit=0, floor=0):
        return informix_module._host_shard_poll(
            self.KEY,
            lambda: None,
            dict(self.CONFIG),
            self.identity,
            self.table,
            self.capture,
            commit,
            floor,
            endpoints=endpoints,
        )

    def cover(self, read_start=0, tx_id=5, lsn=100):
        self.shard.ingest(
            [
                {"op": "BEGIN", "tx_id": tx_id, "lsn": lsn},
                {
                    "op": "INSERT",
                    "tx_id": tx_id,
                    "lsn": lsn + 1,
                    "table": self.table.identity,
                    "row": {"id": 7, "value": "g"},
                },
                {"op": "COMMIT", "tx_id": tx_id, "lsn": lsn + 2},
                {"op": "TIMEOUT", "lsn": lsn + 3},
            ],
            {self.identity: self.table},
            1,
            lsn + 3,
            read_start,
        )

    def requests(self):
        """Record each follower poll's request and the transactions its reply carried."""
        sent = []
        original = informix_module._host_shard_request

        def record(endpoints, key, request):
            status, payload = original(endpoints, key, request)
            carried = None if payload is None else [tx[0] for tx in payload["committed"]]
            sent.append((request["after"], carried))
            return status, payload

        patcher = mock.patch.object(informix_module, "_host_shard_request", side_effect=record)
        patcher.start()
        self.addCleanup(patcher.stop)
        return sent

    def test_the_option_is_host_by_default_or_process(self):
        mode = informix_module._shared_cdc_mode
        self.assertEqual(mode({}), "host")
        for value, expected in (
            ("host", "host"),
            (" HOST ", "host"),
            ("process", "process"),
            ("Process", "process"),
        ):
            with self.subTest(value=value):
                self.assertEqual(mode({"cdc.shared.session": value}), expected)
        for value in ("false", "true", "maybe"):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, "must be 'host' or 'process'"):
                    mode({"cdc.shared.session": value})

    def test_an_unknown_mode_fails_the_connector(self):
        options = {
            "database": "demo",
            "snapshot.staging.location": self._shared_state.name,
            "lakebase.password": "test-state-password",
        }
        InformixLakeflowConnect(dict(options))  # partitioned by default, shared by host
        with self.assertRaisesRegex(ValueError, "must be 'host' or 'process'"):
            InformixLakeflowConnect({**options, "cdc.shared.session": "false"})

    def test_a_view_crosses_processes_as_plain_data(self):
        table = informix_module.replace(
            self.table,
            key_override=True,
            key_wildcard=True,
            key_wildcard_except=("value",),
            column_selection=("exclude", ("extra",)),
            column_renames=(("value", "label"),),
            catalog_columns=self.table.columns,
            unsupported_columns=(Column("doc", "TEXT"),),
        )
        record = {
            "op": "INSERT",
            "tx_id": 1,
            "lsn": 11,
            "table": table.identity,
            "row": {
                "id": 1,
                "amount": Decimal("1.50"),
                "day": date(2026, 1, 2),
                "at": datetime(2026, 1, 2, 3, 4, 5),
                "raw": b"x",
                "none": None,
                "flag": True,
                "ratio": 0.5,
            },
        }
        view = informix_module._SharedCdcSnapshot(
            table=table,
            fingerprint="f" * 64,
            min_lsn=1,
            current_lsn=20,
            committed=[CommittedTransaction(1, 10, 12, 10, (record,), 1700000000)],
            caught_up=True,
            open_begin=None,
            reached_lsn=13,
            read_start_lsn=9,
        )
        wired = pickle.loads(pickle.dumps(informix_module._wire_view(view)))
        back = informix_module._unwire_view(wired)
        for item in dataclasses.fields(table):
            self.assertEqual(getattr(back.table, item.name), getattr(table, item.name), item.name)
        self.assertEqual(_schema_fingerprint(back.table), _schema_fingerprint(table))
        self.assertEqual(back.committed[0].records, (record,))
        self.assertEqual(
            (back.caught_up, back.reached_lsn, back.read_start_lsn, back.committed[0].commit_time),
            (True, 13, 9, 1700000000),
        )

    def test_the_first_process_leads_and_the_next_one_polls_it(self):
        leader, follower = self.process(), self.process()

        self.assertIsNone(self.poll(leader))
        self.assertIn(self.KEY, leader.leading)
        self.assertIsNone(self.poll(follower))  # subscribed remotely; not covered yet
        self.assertNotIn(self.KEY, follower.leading)
        self.assertIn(self.identity, self.shard.subscribers)
        self.cover()

        view = self.poll(follower)

        self.assertEqual([tx.tx_id for tx in view.committed], [5])
        self.assertEqual(view.committed[0].records[0]["row"], {"id": 7, "value": "g"})
        self.assertEqual(view.fingerprint, _schema_fingerprint(self.table))
        self.assertEqual(_schema_fingerprint(view.table), _schema_fingerprint(self.table))
        self.assertTrue(view.caught_up)

    def test_a_follower_takes_over_when_the_leader_process_is_gone(self):
        leader, follower = self.process(), self.process()
        self.poll(leader)
        self.poll(follower)
        self.cover()
        self._die(leader)

        view = self.poll(follower)

        self.assertIn(self.KEY, follower.leading)
        self.assertEqual([tx.tx_id for tx in view.committed], [5])
        # And a third process now follows the new leader.
        self.assertEqual([tx.tx_id for tx in self.poll(self.process()).committed], [5])

    def test_an_unreachable_live_leader_leaves_the_follower_reading_directly(self):
        leader, follower = self.process(), self.process()
        self.poll(leader)
        self.cover()
        os.unlink(leader.paths(self.KEY)[1])

        self.assertIsNone(self.poll(follower))
        self.assertNotIn(self.KEY, follower.leading)

    def test_a_poll_the_leader_refuses_is_read_directly(self):
        leader, follower = self.process(), self.process()
        self.poll(leader)
        self.poll(follower)
        self.cover()
        with mock.patch.object(self.shard, "snapshot", side_effect=RuntimeError("boom")):
            with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
                self.assertIsNone(self.poll(follower))
        self.assertIn("refused a poll", logs.output[0])
        self.assertIsNotNone(self.poll(follower))  # the connection survives a refusal

    def test_a_host_that_cannot_lock_shares_within_the_process(self):
        endpoints = self.process()
        with mock.patch("fcntl.flock", side_effect=PermissionError("flock not permitted")):
            with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
                self.assertIsNone(self.poll(endpoints))
        # Among the warnings: a shard thread an earlier test left running can log too.
        self.assertTrue(any("sharing within the process" in line for line in logs.output))
        self.cover()
        self.assertEqual([tx.tx_id for tx in self.poll(endpoints).committed], [5])
        self.assertNotIn(self.KEY, endpoints.leading)

    def test_an_unusable_shard_directory_shares_within_the_process(self):
        permissive = tempfile.mkdtemp(dir="/tmp")
        self.addCleanup(shutil.rmtree, permissive, True)
        os.chmod(permissive, 0o755)
        for directory in ("/dev/null/informix-shards", permissive):
            with self.subTest(directory=directory):
                self.shard = _SharedCdcShard()
                endpoints = informix_module._HostShardEndpoints(directory)
                with self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs:
                    self.assertIsNone(self.poll(endpoints))
                self.assertTrue(any("sharing within the process" in line for line in logs.output))
                self.assertFalse(endpoints.leading)
                self.cover()
                self.assertEqual([tx.tx_id for tx in self.poll(endpoints).committed], [5])

    def test_a_leader_that_stops_serving_cannot_hang_a_follower(self):
        # A live process holds the lock and listens, but never accepts or handshakes.
        import fcntl
        import socket

        follower = self.process()
        lock_path, socket_path, key_path = follower.paths(self.KEY)
        lock = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        self.addCleanup(os.close, lock)
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with open(key_path, "wb") as out:
            out.write(b"k" * 32)
        silent = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.addCleanup(silent.close)
        silent.bind(socket_path)
        silent.listen(8)

        with mock.patch.object(informix_module, "_HOST_SHARD_REPLY_SECONDS", 0.3):
            started = time.monotonic()
            self.assertIsNone(self.poll(follower))
            self.assertLess(time.monotonic() - started, 5)
        self.assertFalse(follower.leading)
        self.assertFalse(follower.clients)

    def test_a_follower_is_sent_only_the_transactions_it_does_not_hold(self):
        leader, follower = self.process(), self.process()
        self.poll(leader)
        self.poll(follower)
        sent = self.requests()
        self.cover()
        self.assertEqual([tx.tx_id for tx in self.poll(follower).committed], [5])
        self.cover(tx_id=6, lsn=110)

        self.assertEqual([tx.tx_id for tx in self.poll(follower).committed], [5, 6])
        self.assertEqual([tx.tx_id for tx in self.poll(follower, commit=102).committed], [6])
        # A checkpoint moved back past what was consumed starts the table over: the leader's
        # buffer has dropped transaction 5, so the follower reads directly until the shard
        # has re-read the table from its floor, and then gets both again.
        self.assertIsNone(self.poll(follower, commit=0))
        self.cover()
        self.cover(tx_id=6, lsn=110)
        self.assertEqual([tx.tx_id for tx in self.poll(follower, commit=0).committed], [5, 6])

        self.assertEqual(sent, [(None, [5]), (102, [6]), (112, []), (None, None), (None, [5, 6])])

    def test_a_follower_drops_what_it_holds_when_its_floor_moves_back(self):
        # A floor moved back means an open transaction older than the old floor, which the
        # view the follower's transactions came from never assembled. It may commit below
        # the newest one held, so the follower must not tell the leader to skip up to that.
        leader, follower = self.process(), self.process()
        self.poll(leader)
        self.poll(follower, floor=5)
        sent = self.requests()
        self.cover()
        self.assertEqual([tx.tx_id for tx in self.poll(follower, floor=5).committed], [5])

        self.poll(follower, floor=2)

        self.assertEqual([after for after, _ in sent], [None, None])

    def test_a_follower_drops_what_it_holds_when_its_capture_changes(self):
        # What a follower holds was decoded under the capture it polled with. After a schema
        # transition it polls under a new capture, and the leader must send the whole buffer
        # again instead of skipping the transactions the follower decoded the old way.
        leader, follower = self.process(), self.process()
        self.poll(leader)
        self.poll(follower)
        sent = self.requests()
        self.cover()
        self.assertEqual([tx.tx_id for tx in self.poll(follower).committed], [5])
        changed = {
            **self.capture,
            "descriptors": [dict(d, encoding="latin-1") for d in self.capture["descriptors"]],
        }

        informix_module._host_shard_poll(
            self.KEY,
            lambda: None,
            dict(self.CONFIG),
            self.identity,
            self.table,
            changed,
            0,
            0,
            endpoints=follower,
        )

        self.assertEqual([after for after, _ in sent], [None, None])

    def test_a_reply_that_cannot_be_sent_ends_the_serve_thread_quietly(self):
        self.shard.subscribe(self.identity, self.table, self.capture, 0, 0)
        self.cover()
        leader = self.process()
        leader.leading[self.KEY] = {"reader_factory": lambda: None}
        self.addCleanup(leader.leading.pop, self.KEY, None)
        ends = socket.socketpair(socket.AF_UNIX)
        self.addCleanup(lambda: [end.close() for end in ends])
        connection = mock.Mock()
        connection.fileno.return_value = ends[0].fileno()
        request = {
            "config": dict(self.CONFIG),
            "identity": self.identity,
            "table": informix_module._wire_table(self.table),
            "capture": self.capture,
            "commit": 0,
            "floor": 0,
            "after": None,
        }
        connection.recv.side_effect = [request]
        connection.send.side_effect = [TypeError("cannot pickle"), BrokenPipeError()]
        with (
            mock.patch("multiprocessing.connection.deliver_challenge"),
            mock.patch("multiprocessing.connection.answer_challenge"),
        ):
            informix_module._host_shard_serve(leader, self.KEY, connection, b"k")
        self.assertEqual(connection.send.call_args.args[0][0], "error")
        connection.close.assert_called_once()

    def test_a_malformed_poll_gets_an_error_reply_and_the_connection_stays(self):
        leader = self.process()
        leader.leading[self.KEY] = {"reader_factory": lambda: None}
        self.addCleanup(leader.leading.pop, self.KEY, None)
        ends = socket.socketpair(socket.AF_UNIX)
        self.addCleanup(lambda: [end.close() for end in ends])
        connection = mock.Mock()
        connection.fileno.return_value = ends[0].fileno()
        connection.recv.side_effect = [{}, EOFError()]
        with (
            mock.patch("multiprocessing.connection.deliver_challenge"),
            mock.patch("multiprocessing.connection.answer_challenge"),
        ):
            informix_module._host_shard_serve(leader, self.KEY, connection, b"k")
        self.assertEqual(connection.send.call_args.args[0][0], "error")
        self.assertEqual(connection.recv.call_count, 2)

    def test_a_follower_that_stalls_cannot_pin_a_serve_thread(self):
        import multiprocessing.connection

        def serve(peer_writes):
            ends = socket.socketpair(socket.AF_UNIX)
            self.addCleanup(lambda: [end.close() for end in ends])
            ends[1].sendall(peer_writes)
            connection = multiprocessing.connection.Connection(os.dup(ends[0].fileno()))
            thread = threading.Thread(
                target=informix_module._host_shard_serve,
                args=(leader, self.KEY, connection, b"k" * 32),
                daemon=True,
            )
            thread.start()
            thread.join(2)
            return thread

        leader = self.process()
        leader.leading[self.KEY] = {"reader_factory": lambda: None}
        self.addCleanup(leader.leading.pop, self.KEY, None)
        with mock.patch.object(informix_module, "_HOST_SHARD_REPLY_SECONDS", 0.3):
            # Connected, then never answers the handshake.
            self.assertFalse(serve(b"").is_alive())
            with (
                mock.patch("multiprocessing.connection.deliver_challenge"),
                mock.patch("multiprocessing.connection.answer_challenge"),
            ):
                # Stalled half-way through sending a poll.
                self.assertFalse(serve(b"\x00\x00").is_alive())
                # Merely idle between polls: the connection is kept.
                self.assertTrue(serve(b"").is_alive())

    def test_a_leader_that_cannot_start_serve_threads_gives_the_shard_up(self):
        # A serve thread's start was outside the accept's handling: out of threads, it ended
        # the accept thread while the lead and its listener stayed, and each follower's poll
        # waited out its reply timeout for the life of the leader.
        leader = self.process()
        self.poll(leader)
        accepted = [mock.Mock() for _ in range(informix_module._HOST_SHARD_ACCEPT_FAILURES)]
        listener = mock.Mock()
        listener.accept.side_effect = accepted
        real = leader.leading[self.KEY]["listener"]

        def close_real():
            # Its socket file went with the lead.
            with contextlib.suppress(OSError):
                real.close()

        self.addCleanup(close_real)
        leader.leading[self.KEY]["listener"] = listener
        start = threading.Thread.start

        def refuse_serve(thread):
            if thread.name.startswith("informix-host-shard-serve-"):
                raise RuntimeError("can't start new thread")
            return start(thread)

        with (
            mock.patch.dict(informix_module._SHARED_CDC_SHARDS, {self.KEY: self.shard}),
            mock.patch.object(informix_module.time, "sleep"),
            mock.patch.object(threading.Thread, "start", refuse_serve),
            self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs,
        ):
            informix_module._host_shard_accept(leader, self.KEY, listener, b"k")

        self.assertIn("gave up", logs.output[-1])
        for connection in accepted:
            connection.close.assert_called()
        self.assertNotIn(self.KEY, leader.leading)

    def test_a_leader_that_keeps_failing_to_accept_gives_the_shard_up(self):
        leader, follower = self.process(), self.process()
        self.poll(leader)
        followed = "demo:informix.followed"
        informix_module._host_shard_poll(
            self.KEY,
            lambda: None,
            dict(self.CONFIG),
            followed,
            self.table,
            self.capture,
            0,
            0,
            endpoints=follower,
        )
        self.assertEqual(set(self.shard.subscribers), {self.identity, followed})
        broken = mock.Mock()
        broken.accept.side_effect = OSError(errno.EMFILE, "Too many open files")
        # The lead's own listener failing: a thread of another acts for no lead.
        self.addCleanup(leader.leading[self.KEY]["listener"].close)
        leader.leading[self.KEY]["listener"] = broken
        with (
            mock.patch.dict(informix_module._SHARED_CDC_SHARDS, {self.KEY: self.shard}),
            mock.patch.object(informix_module.time, "sleep"),
            self.assertLogs(informix_modules.LOGGER, level="WARNING") as logs,
        ):
            informix_module._host_shard_accept(leader, self.KEY, broken, b"k")
            # The shard goes with the lead. Kept, it read on for the leader's own
            # subscriber, which no poll of this process reads any more, beside the
            # successor's session until the TTL.
            self.assertNotIn(self.KEY, informix_module._SHARED_CDC_SHARDS)
        self.assertIn("gave up", logs.output[-1])
        self.assertEqual(broken.accept.call_count, informix_module._HOST_SHARD_ACCEPT_FAILURES)
        self.assertNotIn(self.KEY, leader.leading)
        self.assertEqual(self.shard.subscribers, {})
        # Its files went before its lock, as when it stops leading.
        _lock_path, socket_path, key_path = leader.paths(self.KEY)
        self.assertFalse(os.path.exists(socket_path) or os.path.exists(key_path))
        successor = self.process()
        self.poll(successor)
        self.assertIn(self.KEY, successor.leading)

    def test_endpoints_never_serialize_their_locks_or_sockets(self):
        leader = self.process()
        self.poll(leader)
        copy = pickle.loads(pickle.dumps(leader))
        self.assertEqual((copy.leading, copy.clients, copy.unavailable), ({}, {}, None))

    def test_a_consumer_reads_through_another_processes_leader(self):
        bridge = FakeBridge()
        connector = InformixLakeflowConnect(
            {
                "database": "demo",
                "snapshot.staging.location": self._shared_state.name,
                "lakebase.password": "test-state-password",
                "stream.partitioned": "false",
                # The shard's captures here are UTF-8 (_capture_descriptor's default).
                "DB_LOCALE": "en_US.utf8",
            }
        )
        connector.set_registration_scope(hashlib.sha256(b"host").hexdigest()[:32])
        connector._bridge_instance = bridge
        leader, follower = self.process(), self.process()
        with mock.patch.object(informix_module, "_HOST_SHARD_ENDPOINTS", leader):
            self.assertIsNone(
                connector._shared_cdc_snapshot(
                    self.table, _stream_offset(), {}, False, connector._pipeline_scope()
                )
            )
        self.assertTrue(leader.leading)
        self.shard.subscribe(self.identity, self.table, self.capture, 0, 0)
        self.cover()
        before = list(bridge.changes)

        with mock.patch.object(informix_module, "_HOST_SHARD_ENDPOINTS", follower):
            rows, _offset = connector._read_stream(self.table, _stream_offset(), {}, deletes=False)
            rows = list(rows)

        self.assertFalse(follower.leading)
        self.assertEqual([row["id"] for row in rows], [7])
        self.assertEqual(bridge.change_reads, [])
        self.assertEqual(bridge.changes, before)


class SnapshotDrainPoolTests(unittest.TestCase):
    """The bounded pool that runs snapshot drains off the microbatch thread."""

    def test_submit_dedups_and_queues_once(self):
        pool = _SnapshotDrainPool()
        pool.submit(("k",), table=None, options={}, pipeline_scope="s", allow_keyless=False)
        pool.submit(("k",), table=None, options={}, pipeline_scope="s", allow_keyless=False)
        self.assertEqual(list(pool.queue), [("k",)])
        self.assertIn(("k",), pool.pending)

    def test_wait_returns_true_on_success(self):
        pool = _SnapshotDrainPool()
        pool.submit(("k",), table=None, options={}, pipeline_scope="s", allow_keyless=False)
        with pool.condition:
            pool.queue.clear()
            pool.pending.discard(("k",))
            pool.results[("k",)] = None
            pool.condition.notify_all()
        self.assertTrue(pool.wait(("k",), 1.0))

    def test_wait_reraises_failure(self):
        pool = _SnapshotDrainPool()
        pool.submit(("k",), table=None, options={}, pipeline_scope="s", allow_keyless=False)
        with pool.condition:
            pool.pending.discard(("k",))
            pool.results[("k",)] = InformixError("boom")
            pool.condition.notify_all()
        with self.assertRaisesRegex(InformixError, "boom"):
            pool.wait(("k",), 1.0)

    def test_wait_times_out_when_never_completed(self):
        pool = _SnapshotDrainPool()
        pool.submit(("k",), table=None, options={}, pipeline_scope="s", allow_keyless=False)
        self.assertFalse(pool.wait(("k",), 0.05))

    def test_progress_resets_the_idle_window(self):
        # The wait is a liveness watchdog: reported progress resets the idle window, so a
        # job that keeps making progress does not trip even past several idle windows.
        pool = _SnapshotDrainPool()
        pool.submit(("k",), table=None, options={}, pipeline_scope="s", allow_keyless=False)

        def drive():
            for _ in range(6):  # 6 * 0.05s = 0.3s, well past the 0.1s idle window
                time.sleep(0.05)
                pool.report_progress(("k",))
            with pool.condition:
                pool.pending.discard(("k",))
                pool.progress.pop(("k",), None)
                pool.results[("k",)] = None
                pool.condition.notify_all()

        driver = threading.Thread(target=drive, daemon=True)
        driver.start()
        self.assertTrue(pool.wait(("k",), 0.1))
        driver.join(timeout=2)

    def test_wait_trips_after_progress_then_stalls(self):
        # Progress advances the window once, but once it stops the watchdog still trips.
        pool = _SnapshotDrainPool()
        pool.submit(("k",), table=None, options={}, pipeline_scope="s", allow_keyless=False)
        pool.report_progress(("k",))
        self.assertFalse(pool.wait(("k",), 0.05))

    def test_worker_progress_keeps_a_slow_drain_alive(self):
        # End to end: a drain that stages pages slower than the idle window still completes,
        # because the worker wires each staged page through report_progress.
        pool = _SnapshotDrainPool()

        class _SlowReader:
            _drain_progress = None

            def set_registration_scope(self, scope):
                pass

            def _read_snapshot(self, *args, **kwargs):
                for _ in range(6):  # 0.3s total, longer than the 0.1s idle window
                    time.sleep(0.05)
                    if self._drain_progress is not None:
                        self._drain_progress()

            def close(self):
                pass

        pool.configure(reader_factory=_SlowReader, thread_count=1)
        worker = threading.Thread(
            target=informix_module._run_snapshot_drain_worker, args=(pool,), daemon=True
        )
        worker.start()
        pool.submit(("k",), table="T", options={}, pipeline_scope="scope", allow_keyless=False)
        self.assertTrue(pool.wait(("k",), 0.1))

    def test_a_drains_work_is_counted_on_its_slot(self):
        # Readers waiting behind a long drain for a slot see its work as the pool's progress,
        # and its consumer's watchdog is reset as before.
        pool = _SnapshotDrainPool()
        noted = []

        class _Bridge:
            def note_progress(self):
                noted.append(True)

        class _Reader:
            _drain_progress = None
            _bridge_instance = _Bridge()

            def set_registration_scope(self, scope):
                pass

            def _read_snapshot(self, *args, **kwargs):
                self._drain_progress()
                self._drain_progress()

            def close(self):
                pass

        pool.configure(reader_factory=_Reader, thread_count=1)
        worker = threading.Thread(
            target=informix_module._run_snapshot_drain_worker, args=(pool,), daemon=True
        )
        worker.start()
        pool.submit(("k",), table="T", options={}, pipeline_scope="scope", allow_keyless=False)
        self.assertTrue(pool.wait(("k",), 5))
        self.assertEqual(noted, [True, True])

    def test_worker_runs_job_and_closes_reader(self):
        pool = _SnapshotDrainPool()
        calls = {}

        class _FakeReader:
            def set_registration_scope(self, scope):
                calls["scope"] = scope

            def _read_snapshot(
                self, table, start, options, *, pipeline_scope_override, allow_keyless
            ):
                calls["read"] = (table, start, pipeline_scope_override, allow_keyless)
                # The drain's own staging (token, stage paths) resolves the job's scope.
                calls["scope_at_read"] = calls.get("scope")

            def close(self):
                calls["closed"] = True

        pool.configure(reader_factory=_FakeReader, thread_count=1)
        worker = threading.Thread(
            target=informix_module._run_snapshot_drain_worker, args=(pool,), daemon=True
        )
        worker.start()
        pool.submit(
            ("k",), table="T", options={"a": "b"}, pipeline_scope="scope", allow_keyless=True
        )
        self.assertTrue(pool.wait(("k",), 2.0))
        self.assertEqual(calls["read"], ("T", None, "scope", True))
        self.assertEqual(calls["scope_at_read"], "scope")
        self.assertTrue(calls["closed"])

    def test_each_drain_job_runs_on_a_reader_of_the_flow_that_submitted_it(self):
        # The pool kept the first flow's reader factory, and every later job ran on a reader
        # built from that flow's options, its table configuration included: a table that
        # left an option unset took the first flow's value of it.
        pool = _SnapshotDrainPool()
        built = []

        def factory(name):
            class _Reader:
                def set_registration_scope(self, scope):
                    pass

                def _read_snapshot(self, table, *args, **kwargs):
                    built.append((name, table))

                def close(self):
                    pass

            return _Reader

        pool.configure(reader_factory=factory("first"), thread_count=1)
        pool.configure(reader_factory=factory("second"), thread_count=1)
        worker = threading.Thread(
            target=informix_module._run_snapshot_drain_worker, args=(pool,), daemon=True
        )
        worker.start()
        for key, name in ((("a",), "first"), (("b",), "second")):
            pool.submit(
                key,
                table=name,
                options={},
                pipeline_scope="scope",
                allow_keyless=False,
                reader_factory=factory(name),
            )
            self.assertTrue(pool.wait(key, 2.0))

        self.assertEqual(built, [("first", "first"), ("second", "second")])

    def test_worker_of_a_scan_taken_up_runs_as_the_consumers_update(self):
        # A scan taken up from an earlier update is staged under that update's scope, but
        # the worker is of this update: its staging token is minted under this update, or
        # minting it would revoke the tokens of every other reader of the pipeline.
        pool = _SnapshotDrainPool()
        calls = {}

        class _FakeReader:
            def set_registration_scope(self, scope):
                calls["identity"] = scope

            def _read_snapshot(
                self, table, start, options, *, pipeline_scope_override, allow_keyless
            ):
                calls["staged_under"] = pipeline_scope_override

            def close(self):
                pass

        pool.configure(reader_factory=_FakeReader, thread_count=1)
        worker = threading.Thread(
            target=informix_module._run_snapshot_drain_worker, args=(pool,), daemon=True
        )
        worker.start()
        pool.submit(
            ("k",),
            table="T",
            options={},
            pipeline_scope="earlier",
            allow_keyless=True,
            registration_scope="current",
        )
        self.assertTrue(pool.wait(("k",), 2.0))
        self.assertEqual(calls, {"identity": "current", "staged_under": "earlier"})

    def test_worker_surfaces_failure_to_waiter(self):
        pool = _SnapshotDrainPool()

        class _BoomReader:
            def set_registration_scope(self, scope):
                pass

            def _read_snapshot(self, *args, **kwargs):
                raise InformixError("drain failed")

            def close(self):
                pass

        pool.configure(reader_factory=_BoomReader, thread_count=1)
        worker = threading.Thread(
            target=informix_module._run_snapshot_drain_worker, args=(pool,), daemon=True
        )
        worker.start()
        pool.submit(("k",), table="T", options={}, pipeline_scope="scope", allow_keyless=False)
        with self.assertRaisesRegex(InformixError, "drain failed"):
            pool.wait(("k",), 2.0)

    def test_queued_job_waits_while_the_pool_makes_progress(self):
        # A queued job (no worker yet) must not time out while another drain is healthily
        # progressing ahead of it -- it waits its turn rather than failing behind a big drain.
        pool = _SnapshotDrainPool()
        pool.submit(("A",), table=None, options={}, pipeline_scope="s", allow_keyless=False)
        pool.mark_running(("A",))  # A is draining
        pool.submit(("B",), table=None, options={}, pipeline_scope="s", allow_keyless=False)

        def drive():
            for _ in range(6):  # 0.3s of pool progress, well past B's 0.1s idle window
                time.sleep(0.05)
                pool.report_progress(("A",))
            with pool.condition:  # A finishes, B is served
                pool.pending.discard(("B",))
                pool.running.discard(("B",))
                pool.progress.pop(("B",), None)
                pool.results[("B",)] = None
                pool.condition.notify_all()

        driver = threading.Thread(target=drive, daemon=True)
        driver.start()
        self.assertTrue(pool.wait(("B",), 0.1))  # B rode out A's drain, never tripped
        driver.join(timeout=2)

    def test_running_job_trips_on_its_own_stall_even_while_pool_progresses(self):
        # A running job is measured from its OWN progress: a hung fetch on its worker
        # trips even though another worker keeps the pool clock fresh.
        pool = _SnapshotDrainPool()
        pool.submit(("A",), table=None, options={}, pipeline_scope="s", allow_keyless=False)
        pool.mark_running(("A",))  # picked up, then stalls -- never reports again
        stop = threading.Event()

        def other_worker():
            while not stop.is_set():
                pool.report_progress(("B",))  # another worker advancing the pool clock
                time.sleep(0.02)

        noise = threading.Thread(target=other_worker, daemon=True)
        noise.start()
        try:
            self.assertFalse(pool.wait(("A",), 0.1))  # own stall trips despite pool activity
        finally:
            stop.set()
            noise.join(timeout=2)

    def test_queued_job_trips_when_the_whole_pool_is_quiet(self):
        # With nothing running and no progress anywhere, a queued job still times out.
        pool = _SnapshotDrainPool()
        pool.submit(("B",), table=None, options={}, pipeline_scope="s", allow_keyless=False)
        self.assertFalse(pool.wait(("B",), 0.05))


class AsyncStagePipelineTests(unittest.TestCase):
    """The background uploader that overlaps page fetch with page upload."""

    def test_preserves_page_order(self):
        seen: list[int] = []
        pipeline = informix_module._AsyncStagePipeline(
            lambda _lsn, index, _rows: seen.append(index)
        )
        for index in range(6):
            pipeline.submit(10, index, [{"id": index}])
        pipeline.close()
        self.assertEqual(seen, [0, 1, 2, 3, 4, 5], "a single worker must keep page order")

    def test_close_reraises_a_worker_error(self):
        def boom(_lsn, _index, _rows):
            raise InformixError("upload failed")

        pipeline = informix_module._AsyncStagePipeline(boom)
        with self.assertRaisesRegex(InformixError, "upload failed"):
            for index in range(10):
                pipeline.submit(10, index, [{"id": index}])
            pipeline.close()

    def test_shutdown_swallows_the_worker_error(self):
        def boom(_lsn, _index, _rows):
            raise InformixError("upload failed")

        pipeline = informix_module._AsyncStagePipeline(boom)
        pipeline.submit(10, 0, [{"id": 0}])
        pipeline.shutdown()  # must join without raising, so a primary error can win

    def test_a_shutdown_after_a_close_that_raised_or_another_shutdown_returns(self):
        # A close that raises the worker's error is followed by a shutdown on the way out
        # (_stage_snapshot_pages). Each sent the joined worker an end it never took: a
        # third had no room in the queue of one, and waited for good.
        def boom(_lsn, _index, _rows):
            raise InformixError("upload failed")

        pipeline = informix_module._AsyncStagePipeline(boom)
        pipeline.submit(10, 0, [{"id": 0}])
        with self.assertRaisesRegex(InformixError, "upload failed"):
            pipeline.close()
        done = threading.Event()

        def again():
            pipeline.shutdown()
            pipeline.shutdown()
            done.set()

        threading.Thread(target=again, daemon=True).start()
        self.assertTrue(done.wait(5), "a repeated shutdown waited for good")

    def test_shutdown_uploads_no_page_still_queued(self):
        # The fetch failed with page 0 uploading and page 1 queued: page 1 is not uploaded
        # while the caller waits, holding the snapshot's transaction and slot.
        import threading as _threading

        release, started, seen = _threading.Event(), _threading.Event(), []

        def slow(_lsn, index, _rows):
            if index == 0:
                started.set()
                release.wait(2.0)
            seen.append(index)

        pipeline = informix_module._AsyncStagePipeline(slow, queue_size=1)
        pipeline.submit(10, 0, [{"id": 0}])
        self.assertTrue(started.wait(2.0))
        pipeline.submit(10, 1, [{"id": 1}])
        _threading.Timer(0.2, release.set).start()

        pipeline.shutdown()

        self.assertEqual(seen, [0])

    def test_close_without_any_submit_is_a_noop(self):
        pipeline = informix_module._AsyncStagePipeline(lambda *_a: None)
        pipeline.close()  # worker never started; nothing to join or raise

    def test_a_worker_that_cannot_start_leaves_the_error_that_stopped_it(self):
        # Marked started before its thread was: when the start raised, the caller's
        # shutdown joined a thread never started and its RuntimeError replaced the real one.
        pipeline = informix_module._AsyncStagePipeline(lambda *_a: None)
        refused = RuntimeError("can't start new thread")
        with mock.patch.object(pipeline._thread, "start", side_effect=refused):
            with self.assertRaises(RuntimeError) as raised:
                pipeline.submit(90, 0, [])
        self.assertIs(raised.exception, refused)
        pipeline.shutdown()
        pipeline.close()

    def test_backpressure_bounds_resident_pages(self):
        # With a depth-1 queue and a slow worker, submit must block rather than let
        # the producer race ahead and hold every page in memory at once.
        import threading as _threading

        release = _threading.Event()
        started = _threading.Event()

        def slow(_lsn, index, _rows):
            if index == 0:
                started.set()
                release.wait(2.0)

        pipeline = informix_module._AsyncStagePipeline(slow, queue_size=1)
        pipeline.submit(10, 0, [{"id": 0}])  # worker picks this up and blocks
        self.assertTrue(started.wait(2.0))
        pipeline.submit(10, 1, [{"id": 1}])  # fills the depth-1 queue

        blocked = _threading.Event()

        def third():
            pipeline.submit(10, 2, [{"id": 2}])  # must block until the worker drains
            blocked.set()

        producer = _threading.Thread(target=third)
        producer.start()
        self.assertFalse(blocked.wait(0.3), "submit should block while the queue is full")
        release.set()
        producer.join(2.0)
        self.assertTrue(blocked.is_set(), "submit should unblock once the worker drains")
        pipeline.close()
