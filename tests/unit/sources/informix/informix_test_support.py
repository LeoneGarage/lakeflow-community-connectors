"""Shared setup of the Informix connector's test files.

The PySpark stand-in, the test namespace of the connector's split modules, and the fakes
and fixture bases the test files share. Every test file imports from here before anything
imports the connector, so the stand-in is in place first; the connector's names are
re-exported for the same reason. No test is defined here: a class with tests imported into
a test file would run there too.
"""

from __future__ import annotations

import collections
import contextlib
import hashlib
import json
import logging
import os
import random as random_module
import sys
import tempfile
import threading
import time
import types
import unittest
import uuid
from unittest import mock


def _real_pyspark() -> bool:
    # Whether PySpark with the Python data source API is installed (4.0 on). One without
    # it (3.5) imports pyspark.sql before failing on its datasource module: that half is
    # dropped, so the stand-in below replaces all of it rather than meeting it.
    try:
        import pyspark.sql.datasource  # noqa: F401
        import pyspark.sql.streaming.datasource  # noqa: F401
    except ImportError:
        for loaded in [m for m in sys.modules if m == "pyspark" or m.startswith("pyspark.")]:
            del sys.modules[loaded]
        return False
    return True


# The connector's production API uses PySpark type objects, but protocol/unit
# environments intentionally do not install the large PySpark distribution.
if not _real_pyspark():
    pyspark = types.ModuleType("pyspark")
    sql = types.ModuleType("pyspark.sql")
    datasource = types.ModuleType("pyspark.sql.datasource")
    streaming = types.ModuleType("pyspark.sql.streaming")
    streaming_datasource = types.ModuleType("pyspark.sql.streaming.datasource")
    spark_types = types.ModuleType("pyspark.sql.types")

    # PySpark's own simpleString() names, for the types the connector maps to.
    _SIMPLE_NAMES = {
        "BinaryType": "binary",
        "BooleanType": "boolean",
        "DateType": "date",
        "DoubleType": "double",
        "FloatType": "float",
        "IntegerType": "int",
        "LongType": "bigint",
        "ShortType": "smallint",
        "StringType": "string",
        "TimestampType": "timestamp",
        "VariantType": "variant",
    }

    class _Type:
        # Equal by type and parameters, as PySpark's data types are.
        def simpleString(self):
            name = type(self).__name__
            return _SIMPLE_NAMES.get(name, name.removesuffix("Type").lower())

        def __eq__(self, other):
            return type(self) is type(other) and vars(self) == vars(other)

        def __hash__(self):
            return hash((type(self).__name__, tuple(sorted(vars(self).items()))))

        def __repr__(self):
            return f"{type(self).__name__}()"

    class StructField:
        def __init__(self, name, data_type, nullable=True):
            self.name, self.dataType, self.nullable = name, data_type, nullable

        def __eq__(self, other):
            return isinstance(other, StructField) and vars(self) == vars(other)

        def __repr__(self):
            return f"StructField({self.name!r}, {self.dataType!r}, {self.nullable})"

    class StructType:
        def __init__(self, fields=()):
            self.fields = list(fields)

        def fieldNames(self):
            return [field.name for field in self.fields]

        def __iter__(self):
            return iter(self.fields)

        def __len__(self):
            return len(self.fields)

        def __eq__(self, other):
            return isinstance(other, StructType) and self.fields == other.fields

        def __repr__(self):
            return f"StructType({self.fields!r})"

    class InputPartition:
        # As PySpark's: the value an executor reads, shown with the class's name.
        def __init__(self, value=None):
            self.value = value

        def __repr__(self):
            shown = ", ".join(f"{key}={item!r}" for key, item in vars(self).items())
            return f"{type(self).__name__}({shown})"

    class Row(dict):
        def __init__(self, **kwargs):
            super().__init__(kwargs)

    class _DataSource:
        pass

    class _SupportsTriggerAvailableNow:
        pass

    sql.Row = Row
    # The connector's package registers its data source through the framework, which
    # imports the session class by name.
    sql.SparkSession = type("SparkSession", (), {"getActiveSession": staticmethod(lambda: None)})
    for name in (
        "DataSource",
        "DataSourceReader",
        "DataSourceStreamReader",
        "SimpleDataSourceStreamReader",
    ):
        setattr(datasource, name, type(name, (_DataSource,), {}))
    datasource.InputPartition = InputPartition
    streaming_datasource.ReadAllAvailable = type("ReadAllAvailable", (), {})
    streaming_datasource.SupportsTriggerAvailableNow = _SupportsTriggerAvailableNow

    for name in (
        "BinaryType",
        "BooleanType",
        "DateType",
        "DoubleType",
        "FloatType",
        "IntegerType",
        "LongType",
        "ShortType",
        "StringType",
        "TimestampType",
        "ArrayType",
        "DataType",
        "MapType",
        "VariantType",
        "VariantVal",
    ):
        setattr(spark_types, name, type(name, (_Type,), {}))

    class DecimalType(_Type):
        def __init__(self, precision=10, scale=0):
            self.precision, self.scale = precision, scale

        def simpleString(self):
            return f"decimal({self.precision},{self.scale})"

        def __repr__(self):
            return f"DecimalType({self.precision},{self.scale})"

    spark_types.DecimalType = DecimalType
    spark_types.StructField = StructField
    spark_types.StructType = StructType
    sys.modules.update(
        {
            "pyspark": pyspark,
            "pyspark.sql": sql,
            "pyspark.sql.datasource": datasource,
            "pyspark.sql.streaming": streaming,
            "pyspark.sql.streaming.datasource": streaming_datasource,
            "pyspark.sql.types": spark_types,
        }
    )

import informix_modules  # noqa: E402

informix_modules.install()  # after the stub above, when it is in use (see conftest)

from databricks.labs.community_connector.sources.informix import (  # noqa: E402
    informix as informix_module,
)
from databricks.labs.community_connector.sources.informix.informix import (  # noqa: E402
    _DEFAULT_MAX_RECORDS_PER_BATCH,
    _DEFAULT_SNAPSHOT_PAGE_SIZE,
    _OFFSET_VERSION,
    CURSOR,
    Column,
    CommittedTransaction,
    ConnectionCapacityUnavailable,
    InformixError,
    InformixLakeflowConnect,
    LogRetentionError,
    PurePythonInformixBridge,
    SharedStateAccessUnavailable,
    Table,
    TransactionBuffer,
    UnsupportedChangeError,
    _bridge_config,
    _capture_descriptor,
    _catalog_column,
    _framework_value,
    _informix_available_now_base,
    _recover,
    _schema_fingerprint,
    _schema_state,
    _SharedCdcShard,
    _SharedCdcSnapshot,
    _SnapshotDrainPool,
    _sortable_lsn,
    _spark_type,
    _validated_offset,
)
from databricks.labs.community_connector.sources.informix.sqli import (  # noqa: E402
    SqliProtocolError,
    SqliSessionRejected,
    SqliTransportError,
)


class _BlockImport:
    """Meta-path finder that makes importing a module (and its submodules) raise.

    Used to pin credential resolution onto its fail-open ``ImportError`` branch
    so a test never constructs a real ``databricks.sdk.WorkspaceClient`` and
    blocks on network host-metadata resolution. Only blocks imports not already
    in ``sys.modules``; remove it from ``sys.meta_path`` when done.
    """

    def __init__(self, prefix: str):
        self._prefix = prefix

    def find_spec(self, name, path, target=None):  # noqa: D401 - finder protocol
        if name == self._prefix or name.startswith(self._prefix + "."):
            raise ImportError(f"import of {name!r} blocked for test isolation")
        return None


def _table(owner="app", name="orders", cdc=True, primary_keys=("id",)):
    return {
        "database": "demo",
        "owner": owner,
        "name": name,
        "columns": [
            {"name": "id", "type_name": "INTEGER", "nullable": False},
            {"name": "value", "type_name": "VARCHAR", "length": 20, "cdc_supported": cdc},
        ],
        "primary_keys": list(primary_keys),
    }


def _fake_safe_restart(start_lsn: int, records) -> int:
    # A FakeBridge poll that ended on TIMEOUT had no invisible uncaptured transactions, so
    # it explicitly reports its reached/max LSN as safe_restart; a non-TIMEOUT poll stays
    # at start_lsn (fail closed).
    reached = [int(r["lsn"]) for r in records if r.get("op") == "TIMEOUT" and "lsn" in r]
    if not reached:
        return start_lsn
    return max([start_lsn, *reached, *(int(r["lsn"]) for r in records if "lsn" in r)])


class FakeBridge:
    def __init__(self):
        self.tables = [_table(), _table("sysadmin", "jobs"), _table(name="audit")]
        self.rows = [{"id": 1, "value": "a"}, {"id": 2, "value": "b"}]
        self.changes = []
        self.now, self.minimum = 90, 1
        self.utc_now = 1_700_000_000  # source UTC epoch seconds for snapshot commit-time
        self.snapshot_calls = []
        self.snapshot_max_bytes = []
        self.snapshot_max_rows = []
        self.snapshot_page_sizes = []
        self.snapshot_filters = []
        self.snapshot_isolations = []
        # The key columns each consistent_snapshot call was asked to page by; () is the
        # unordered cursor scan a keyless table, or snapshot.scan=cursor, takes.
        self.snapshot_primary_keys = []
        # Column names the fake catalog reports as having a non-NULL default.
        self.column_default_names = set()
        self.prepared_identities = []
        self.validated_initial = []
        self.change_reads = []
        self.released_connections = 0
        # Optional {(col, ...): [descending, ...]} for key_index_directions,
        # simulating an index whose columns match a primary.keys override.
        self.index_directions = {}
        # Renders the "__chunk_<key>" ordering string for keys chunked by
        # expression; identity by default, overridden to simulate a
        # DATETIME-to-string cast.
        self.chunk_key_fn = lambda key, value: value

    def list_tables(self):
        return self.tables

    def get_table(self, identity):
        return next(t for t in self.tables if identity.endswith(f".{t['owner']}.{t['name']}"))

    def column_defaults(self, identity, columns):
        del identity
        return sorted(column for column in columns if column in self.column_default_names)

    def key_index_directions(self, identity, columns):
        # Directions of an index matching the override columns; configured per
        # test via index_directions {(col, ...): [desc, ...]}. Default: no match.
        del identity
        return self.index_directions.get(tuple(columns))

    def current_lsn(self):
        return self.now

    def minimum_lsn(self):
        return self.minimum

    def current_utc_time(self):
        # Fixed source UTC epoch seconds (2023-11-14T22:13:20Z) for snapshot commit-time.
        return self.utc_now

    def prepare_initial_capture(self, identities):
        self.prepared_identities = list(identities)
        return self.now

    def validate_initial_lsn(self, capture, start_lsn):
        self.validated_initial.append((capture["identity"], start_lsn))

    def snapshot_page(
        self,
        identity,
        columns,
        primary_keys,
        after,
        limit,
        max_bytes=None,
        skip=0,
        chunk_exprs=None,
        snapshot_filter=None,
        key_descending=None,
    ):
        self.snapshot_max_bytes.append(max_bytes)
        self.snapshot_filters.append(snapshot_filter)
        self.snapshot_calls.append((identity, tuple(columns), tuple(primary_keys), after, limit))
        chunk_exprs = dict(chunk_exprs or {})
        # Mirror the real bridge: page in the key index's own order, so a
        # mixed-direction key sorts DESC columns descending. Chunked keys and
        # all-ascending keys keep the plain lexicographic order.
        descending = () if chunk_exprs else tuple(key_descending or ())

        def cursor_value(row, key):
            # Simulate the "__chunk_<key>" alias: chunk_key_fn renders the
            # order-preserving string form for keys chunked by expression.
            if key in chunk_exprs:
                return self.chunk_key_fn(key, row[key])
            return row[key]

        def order_key(row):
            return informix_module._order_key(
                tuple(cursor_value(row, key) for key in primary_keys), descending
            )

        ordered = sorted(self.rows, key=order_key)
        if after is not None:
            if len(after) != len(primary_keys):
                raise AssertionError("snapshot continuation arity changed")
            after_order = informix_module._order_key(tuple(after), descending)
            ordered = [row for row in ordered if order_key(row) > after_order]
        page = ordered[:limit]
        result = []
        for row in page:
            enriched = dict(row)
            for key in chunk_exprs:
                enriched[f"__chunk_{key}"] = cursor_value(row, key)
            result.append(enriched)
        return result

    def consistent_snapshot(
        self,
        identity,
        columns,
        primary_keys,
        page_size,
        max_rows,
        max_bytes,
        datetime_primary_key=False,
        page_consumer=None,
        snapshot_filter=None,
        isolation="REPEATABLE READ",
    ):
        del identity, columns, datetime_primary_key
        self.snapshot_primary_keys.append(tuple(primary_keys))
        self.snapshot_max_bytes.append(max_bytes)
        self.snapshot_max_rows.append(max_rows)
        self.snapshot_page_sizes.append(page_size)
        self.snapshot_filters.append(snapshot_filter)
        self.snapshot_isolations.append(isolation)
        if max_rows and len(self.rows) > max_rows:
            raise InformixError(f"Initial snapshot exceeds snapshot.max.rows={max_rows}")
        if page_consumer is not None:
            for page_index, start in enumerate(range(0, len(self.rows), page_size)):
                page_consumer(
                    self.now,
                    page_index,
                    list(self.rows[start : start + page_size]),
                )
            return self.now, []
        return self.now, list(self.rows)

    def snapshot_chunk(
        self,
        identity,
        columns,
        primary_keys,
        after,
        limit,
        max_bytes=None,
        chunk_exprs=None,
        snapshot_filter=None,
        key_descending=None,
    ):
        rows = self.snapshot_page(
            identity,
            columns,
            primary_keys,
            after,
            limit,
            max_bytes,
            chunk_exprs=chunk_exprs,
            snapshot_filter=snapshot_filter,
            key_descending=key_descending,
        )
        return self.now, rows

    def max_primary_key(
        self, identity, primary_keys, chunk_exprs=None, snapshot_filter=None, key_descending=None
    ):
        self.snapshot_filters.append(snapshot_filter)
        if not self.rows:
            return None
        chunk_exprs = dict(chunk_exprs or {})
        descending = () if chunk_exprs else tuple(key_descending or ())

        def cursor_value(row, key):
            if key in chunk_exprs:
                return self.chunk_key_fn(key, row[key])
            return row[key]

        # The "maximum" is the last tuple in the key's own paging order.
        top = max(
            self.rows,
            key=lambda row: informix_module._order_key(
                tuple(cursor_value(row, key) for key in primary_keys), descending
            ),
        )
        return [cursor_value(top, key) for key in primary_keys]

    def read_changes(self, tables, start_lsn, timeout_seconds, max_records):
        self.change_reads.append((tables, start_lsn))
        return list(self.changes)

    def read_changes_with_frontier(
        self,
        tables,
        start_lsn,
        timeout_seconds,
        max_records,
        *,
        budget=None,
        until=None,
        seconds=None,
        after=None,
        pending_frontier=None,
        on_chunk=None,
    ):
        del pending_frontier, on_chunk
        self.cdc_read_after = after
        try:
            import inspect

            params = (
                {}
                if isinstance(self.read_changes, mock.Mock)
                else inspect.signature(self.read_changes).parameters
            )
            has_kwargs = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
            extra = {
                name: value
                for name, value in (("budget", budget), ("until", until), ("seconds", seconds))
                if value is not None and (has_kwargs or name in params)
            }
            records = self.read_changes(tables, start_lsn, timeout_seconds, max_records, **extra)
        finally:
            self.cdc_read_after = None
        safe = (
            self.explicit_safe_restart
            if hasattr(self, "explicit_safe_restart")
            else _fake_safe_restart(start_lsn, records)
        )
        return informix_module.CdcReadResult(records=records, safe_restart=safe)

    def release_connection(self):
        self.released_connections += 1


class FakeCdcTransport:
    def __init__(self, chunks):
        self.chunks = list(chunks)
        self.reads = 0

    def execute(self, sql, parameters=()):
        if "sysenv" in sql:
            return [{"env_value": "demo_server"}]
        if "cdc_opensess" in sql:
            return [{"session_id": 4}]
        return [{"status": 0}]

    def read_lodata(self, descriptor, requested):
        self.reads += 1
        return self.chunks.pop(0) if self.chunks else []


class RecordParser:
    def __init__(self, maximum):
        self.buffered_bytes = 0

    def feed(self, chunk):
        yield from chunk


def _stream_offset(lsn=90):
    return {
        "version": _OFFSET_VERSION,
        "commit_lsn": str(lsn),
        "change_lsn": str(lsn),
        "begin_lsn": str(lsn),
        "tx_id": None,
        "phase": "stream",
        "schema_fingerprint": _schema_fingerprint(Table.parse(_table(), "demo")),
        "schema_id": "1" * 32,
        "pipeline_scope": hashlib.sha256(b"test-pipeline").hexdigest()[:32],
    }


def _incremental_reader_offset(lsn=90):
    """An in-progress incremental snapshot offset: phase==stream WITH an
    ``incremental`` block. This is the reader phase governed by
    ``snapshot.incremental.blocking`` (the block is dropped once the snapshot
    completes and the reader becomes pure stream)."""
    offset = _stream_offset(lsn)
    offset["incremental"] = {"started": True, "last_pk": None, "max_pk": None}
    return offset


class _OfflineLakebase:
    """Stands in for a provisioned Lakebase endpoint.

    Connection slots and shared state live in Postgres, so without this every
    contract test would need credentials and a network round trip. Substituting at
    the ``LakebaseState`` boundary keeps the connector's own code paths -- the
    statements, the epoch guards, the election -- fully exercised, while the
    storage behind them is the in-process fake that ``test_informix_lakebase_state``
    already mutation-tests.
    """

    def __init__(self, database=None):
        import test_informix_lakebase_state as fake

        self._fake = fake
        self.database = database if database is not None else fake._FakeDatabase()
        self.connections = []

    def install(self, test_case):
        """Patch LakebaseState so provisioning and connect never touch a network."""

        from databricks.labs.community_connector.sources.informix import lakebase_state

        # A process keeps one staging credential provider an update; each test is its own.
        informix_module._STAGING_PROVIDERS.clear()

        facts = {
            "endpoint": "projects/offline/branches/production/endpoints/primary",
            "host": "offline.invalid",
            "state": "ACTIVE",
        }
        patch_provision = mock.patch.object(
            lakebase_state.LakebaseState, "provision", autospec=True, return_value=facts
        )
        patch_connect = mock.patch.object(
            lakebase_state.LakebaseState, "connect", autospec=True, side_effect=self._connect
        )
        test_case.addCleanup(patch_provision.stop)
        test_case.addCleanup(patch_connect.stop)
        patch_provision.start()
        patch_connect.start()
        # A fresh process cache per test: otherwise one test's state handle would
        # leak into the next and hide a provisioning bug.
        lakebase_state.LakebaseState._provisioned.clear()
        informix_module._LAKEBASE_WAITER_STATE.clear()
        informix_module._LAKEBASE_WAITER_CONNECTION.clear()
        # The state-validation coordinator memoizes resolved tables and leases by
        # (scope, identity) for the life of the process. Reset it per test too: without
        # this, a test asserting a cold-cache lookup (get_table called once) fails when
        # a prior test -- e.g. the same class re-collected via the tests/unit re-export
        # module -- already warmed the same hardcoded scope. Clearing it here is a
        # between-tests reset, so tests that rely on cross-instance sharing within a
        # single test are unaffected.
        coordinator = informix_module._STATE_VALIDATION_COORDINATOR
        coordinator.table_caches.clear()
        return self

    def _connect(self, _state=None, timeout=None):
        connection = self._fake._FakeConnection(self.database)
        self.connections.append(connection)
        return connection

    def seed(self, namespace, slot_count):
        from databricks.labs.community_connector.sources.informix import lakebase_state

        lakebase_state.seed_slots(self._connect(), namespace, slot_count)


@contextlib.contextmanager
def _no_warnings_from_this_thread(test):
    """assertNoLogs for the connector's logger, counting this thread's records only. A shard
    or drain thread that an earlier test left running logs there too, at its own pace."""
    thread, records = threading.get_ident(), []

    class Handler(logging.Handler):
        def emit(self, record):
            if record.thread == thread:
                records.append(record.getMessage())

    handler = Handler(level=logging.WARNING)
    logger = logging.getLogger(informix_modules.LOGGER)
    logger.addHandler(handler)
    try:
        yield
    finally:
        logger.removeHandler(handler)
    test.assertEqual(records, [])


def _sleeps_of_this_thread():
    """A stand-in for time.sleep and the list of this thread's calls to it: time is one
    module for every thread, and one left running by an earlier test sleeps too."""
    thread, calls = threading.get_ident(), []

    def sleep(seconds):
        if threading.get_ident() == thread:
            calls.append(seconds)

    return sleep, calls


def _committed_transactions(records):
    """The committed transactions of one poll's records."""
    return informix_module._transaction_batch(records)[0]


def _spill_poll(records, captures, spill, **options):
    """One bridge poll over ``records`` (each its own frame) with ``spill`` as its spill
    writer and pages of 2 changes; returns the records the poll keeps."""
    bridge = object.__new__(PurePythonInformixBridge)
    bridge.options = dict(options)
    bridge.transport = FakeCdcTransport([records])
    bridge.cdc_spill = spill
    with (
        mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2),
        mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
        mock.patch.object(
            informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
        ),
    ):
        return bridge.read_changes(captures, 90, 1, 256)


def _spill_poll_records(records, spill, table_identity):
    """``records`` (one poll's) with each committed transaction that holds more changes than
    ``spill.threshold`` spilled as the bridge spills it: its changes on staged pages, named
    as ``table_identity``'s, and its SPILLED records just ahead of its COMMIT."""
    changes, begins, committed = collections.defaultdict(list), {}, set()
    for record in records:
        tx = record.get("tx_id")
        if record["op"] == "BEGIN":
            begins[tx] = int(record["lsn"])
        elif record["op"] == "COMMIT":
            committed.add(tx)
        elif record["op"] not in {"ROLLBACK", "TIMEOUT"}:
            changes[tx].append(record)
    spilled = {tx for tx in committed if tx in begins and len(changes[tx]) > spill.threshold}
    out = []
    for record in records:
        tx = record.get("tx_id")
        if tx in spilled and record["op"] not in {"BEGIN", "COMMIT"}:
            continue
        if tx in spilled and record["op"] == "COMMIT":
            spill.start(tx, begins[tx], [{**c, "table": table_identity} for c in changes[tx]])
            out.extend(spill.finish(tx, int(record["lsn"])))
        out.append(record)
    return out


def _no_shared_cdc_view(*_args, **_kwargs):
    """Stand-in for _shared_cdc_snapshot: the shard has no view, so the poll reads directly."""
    return None


def _read_cdc_directly(connector):
    """Keep a connector's CDC polls off the shared shards, whose daemon would build its own
    bridge: each poll reads directly through the injected one, as a poll does while its
    shard has no view yet."""
    connector._shared_cdc_snapshot = _no_shared_cdc_view
    return connector


def _snapshot_drain_worker_stand_in():
    """Stand-in for _is_snapshot_drain_worker: this connector drains its own snapshots."""
    return True


def _drain_snapshots_inline(connector):
    """Drain a connector's snapshots on the connector itself, through its injected bridge,
    as a drain-pool worker does, instead of handing them to a pool worker that would build
    its own bridge."""
    connector._is_snapshot_drain_worker = _snapshot_drain_worker_stand_in
    return connector


def _track_cleanup_pools(test_case):
    """Collect every background page-cleanup pool a connector starts during a test.

    A page deletion still running when the next test starts opens state directories under
    that test's process-wide ``os.open`` and ``time.sleep`` patches, and its calls count as
    the next test's own. The test's tearDown waits for the pools instead.
    """

    pools = []
    original = InformixLakeflowConnect._snapshot_cleanup_executor

    def tracked(connector):
        pool = original(connector)
        if not any(pool is known for known in pools):
            pools.append(pool)
        return pool

    patcher = mock.patch.object(InformixLakeflowConnect, "_snapshot_cleanup_executor", tracked)
    patcher.start()
    test_case.addCleanup(patcher.stop)
    return pools


class _IndexScanSource:
    """A keyless table (id, value) with an index on id, for snapshot.scan=index: it commits
    random transactions between the calls a scan makes and reports its log position to the
    page, the start of the page as the boundary and its end as the current position."""

    PAGE = 64

    def __init__(
        self,
        random,
        *,
        transactions=40,
        hot_key=None,
        descending=False,
        quiet=False,
        nulls=False,
        moves=False,
    ):
        self.random = random
        # Some transactions change the id of a key's rows: an UPDATE of the index column.
        self.moves = moves
        # Some rows have no id: the index column is nullable.
        self.nulls = nulls
        # A quiet log: nothing but the table's own changes moves it, so it stays on one
        # page for long, and the source's clock is what tells a later change from an
        # earlier one there.
        self.quiet = quiet
        self.clock = 1_700_000_000
        self.pending: list[tuple[int, list[dict]]] = []
        self.started = False
        self.left = transactions
        self.hot_key = hot_key
        self.descending = descending
        self.indexes = [(["id"], [descending], 20, 60)]
        self.lsn = 1000
        self.tx_id = 0
        self.log: list[dict] = []
        self.rows = [
            {"id": key, "value": random.choice("ab")}
            for key in range(1, 21)
            for _ in range(random.randint(0, 3))
        ]

    @staticmethod
    def text(row):
        return f"{row['id']}|{row['value']}"

    def _key(self):
        if self.nulls and self.random.random() < 0.15:
            return None
        return self.hot_key or self.random.randint(1, 24)

    def rows_as_text(self):
        return [self.text(row) for row in self.rows]

    def log_changes(self):
        # Each change with its transaction's BEGIN position: a session started at an LSN
        # hands over the transactions that begin after it, whole.
        begins = {r["tx_id"]: r["lsn"] for r in self.log if r["op"] == "BEGIN"}
        for record in self.log:
            if record["op"] in {"INSERT", "DELETE"}:
                sign = 1 if record["op"] == "INSERT" else -1
                yield begins[record["tx_id"]], sign, self.text(record["row"])

    def _write(self, op, tx=None, **fields):
        self.lsn += self.random.randint(1, 3) if self.quiet else self.random.randint(8, 40)
        if op == "COMMIT":
            fields["timestamp"] = self.clock
        self.log.append({"op": op, "tx_id": tx or self.tx_id, "lsn": self.lsn, **fields})

    def current_utc_time(self):
        # Every later commit is later by the clock.
        self.clock += 2
        return self.clock - 1

    def _tick(self):
        # A transaction left open commits some gaps later: its rows show only then.
        if self.pending and self.random.random() < 0.3:
            tx, rows = self.pending.pop()
            self.rows.extend(rows)
            self._write("COMMIT", tx=tx)
        elif not self.pending and not self.hot_key and self.left > 0 and self.random.random() < 0.1:
            self.left -= 1
            self.tx_id += 1
            rows = [{"id": self.random.randint(1, 24), "value": "open"} for _ in range(2)]
            self._write("BEGIN")
            for row in rows:
                self._write("INSERT", row=dict(row))
            self.pending.append((self.tx_id, rows))
        # Maybe commit a transaction: replace a key's rows, or add to them.
        # A hot key changes once in every gap.
        once = iter([True])
        while self.left > 0 and (next(once, False) if self.hot_key else self.random.random() < 0.6):
            self.left -= 1
            self.tx_id += 1
            key = self._key()
            self._write("BEGIN")
            kind = self.random.random()
            if self.moves and kind < 0.3:
                # UPDATE ... SET id = other WHERE id = key, for some of the key's rows.
                other = self._key()
                for row in [row for row in self.rows if row["id"] == key]:
                    if self.random.random() < 0.7:
                        self._write("BEFORE_UPDATE", row=dict(row))
                        row["id"], row["value"] = other, self.random.choice("abc")
                        self._write("AFTER_UPDATE", row=dict(row))
                self._write("COMMIT")
                continue
            if kind < 0.2 and not self.hot_key:
                # UPDATE ... WHERE id = key: every row of the key, some to the value it has.
                for row in [row for row in self.rows if row["id"] == key]:
                    self._write("BEFORE_UPDATE", row=dict(row))
                    row["value"] = self.random.choice("abc")
                    self._write("AFTER_UPDATE", row=dict(row))
                self._write("COMMIT")
                continue
            if kind < 0.7:
                for row in [row for row in self.rows if row["id"] == key]:
                    self.rows.remove(row)
                    self._write("DELETE", row=dict(row))
            for _ in range(self.random.randint(0, 3)):
                row = {"id": key, "value": self.random.choice("ab")}
                self.rows.insert(self.random.randint(0, len(self.rows)), row)
                self._write("INSERT", row=dict(row))
            self._write("COMMIT")

    def boundary_lsn(self):
        self._tick()
        if not self.started:
            # The snapshot LSN: nothing is open across it. A transaction that is, and that
            # has already changed the table, is one the snapshot does not reconcile.
            self.started = True
            while self.pending:
                tx, rows = self.pending.pop()
                self.rows.extend(rows)
                self._write("COMMIT", tx=tx)
        return self.lsn // self.PAGE * self.PAGE

    def current_lsn(self):
        lsn = (self.lsn // self.PAGE + 1) * self.PAGE
        self._tick()
        return lsn

    def table_indexes(self, identity):
        return self.indexes

    def snapshot_chunk(
        self,
        identity,
        columns,
        keys,
        after,
        limit,
        max_bytes=None,
        snapshot_filter=None,
        key_descending=None,
        isolation=None,
    ):
        self.chunk_max_bytes = max_bytes
        assert isolation == "COMMITTED READ LAST COMMITTED" and list(keys) == ["id"]
        assert list(key_descending) == [self.descending]
        # Rows with no id are asked for apart, by key_rows: a NULL takes no part in the order.
        assert snapshot_filter == ("id IS NOT NULL" if self.nulls else None)
        boundary = self.boundary_lsn()
        self._tick()
        ordered = sorted(
            (row for row in self.rows if row["id"] is not None),
            key=lambda row: row["id"],
            reverse=self.descending,
        )
        if after is not None:
            ordered = [
                row
                for row in ordered
                if (row["id"] < after[0] if self.descending else row["id"] > after[0])
            ]
        rows = [dict(row) for row in ordered[:limit]]
        self._tick()
        return boundary, rows

    def key_rows(self, identity, columns, keys, values, isolation, limit=None, present=(), skip=0):
        self._tick()
        assert list(keys)[0] == "id" and not present
        # A read past the first ``skip`` rows only asks whether there are more than that.
        self.null_reads = getattr(self, "null_reads", 0) + (values is None and not skip)
        # Every key column equal to its value, or, with no values, a NULL in any of them.
        rows = [
            dict(row)
            for row in self.rows
            if (
                any(row[key] is None for key in keys)
                if values is None
                else all(row[key] == value for key, value in zip(keys, values))
            )
        ][skip:]
        self._tick()
        return rows

    def rows_by_values(self, identity, columns, keys, value_sets, isolation, limit=None):
        self._tick()
        assert list(keys)[0] == "id" and value_sets
        rows = [
            dict(row)
            for row in self.rows
            if any(
                all(row[key] == value for key, value in zip(keys, values)) for values in value_sets
            )
        ]
        self._tick()
        return rows

    def read_changes(
        self, captures, start, timeout, max_records, budget=None, until=None, seconds=None
    ):
        self._tick()
        # A session started at an LSN hands over the transactions that begin at or after
        # it, whole, and those still open as far as they have got.
        begins = {r["tx_id"]: r["lsn"] for r in self.log if r["op"] == "BEGIN"}
        records = [dict(record) for record in self.log if begins[record["tx_id"]] >= start]
        # A backlog: the poll fills its budget and goes on in the next one. It stops only
        # where no transaction it has read is open, as a poll past its budget reads on
        # until then.
        after = getattr(self, "cdc_read_after", None)
        take, open_now = self.random.randint(1, 4), set()
        for at, record in enumerate(records[:-1]):
            if record["op"] == "BEGIN":
                open_now.add(record["tx_id"])
            elif record["op"] == "COMMIT":
                open_now.discard(record["tx_id"])
                if after is None or record["lsn"] > after:
                    take -= 1
                if take <= 0 and not open_now and not self.pending:
                    return records[: at + 1]
        # An idle session reports the last checkpoint's position; one happens here, unless
        # the log is quiet.
        self.lsn += 0 if self.quiet else self.PAGE
        return records + [{"op": "TIMEOUT", "lsn": self.lsn}]

    def buffered_logging(self):
        return False

    def history(self, start):
        """Every change from ``start`` on, once the transaction left open has committed."""
        self.left = 0
        while self.pending:
            tx, rows = self.pending.pop()
            self.rows.extend(rows)
            self._write("COMMIT", tx=tx)
        begins = {r["tx_id"]: r["lsn"] for r in self.log if r["op"] == "BEGIN"}
        return [dict(record) for record in self.log if begins[record["tx_id"]] >= start]


class _LaggingIndexScanSource(_IndexScanSource):
    """CDC hands a transaction over only some polls after it committed, and an idle session
    reports no further than what it has handed over, as the demo server's does: its
    triggered lag runs to minutes."""

    def __init__(self, random, delay, busy=True, clock=None, **kwargs):
        super().__init__(random, **kwargs)
        self.delay, self.polls, self.shows_at = delay, 0, {}
        # A busy server: other tables' writes move the log on between polls. ``clock``, a
        # list, has its time moved on by each poll.
        self.busy, self.ticks = busy, clock

    def read_changes(
        self, captures, start, timeout, max_records, budget=None, until=None, seconds=None
    ):
        self.polls += 1
        if self.ticks is not None:
            self.ticks[0] += 10
        records = super().read_changes(captures, start, timeout, max_records, budget, until)
        self.lsn += self.PAGE if self.busy else 0
        for record in self.log:
            if record["op"] == "COMMIT":
                self.shows_at.setdefault(record["tx_id"], self.polls + self.delay)
        late = {tx for tx, at in self.shows_at.items() if at > self.polls}
        for at, record in enumerate(records):
            if record.get("tx_id") in late and record["op"] != "TIMEOUT":
                return records[:at] + [{"op": "TIMEOUT", "lsn": record["lsn"] - 1}]
        return records


class _OwnKeyIndexScanSource(_IndexScanSource):
    """A table (id, value) whose primary key is id, one row to a key, for a change log's
    snapshot paged by that key: between the calls a scan makes it updates a row's value,
    moves a row to another id, deletes a row or inserts one, under ids anywhere in the
    order, and leaves an insert open some gaps."""

    def __init__(self, random, **kwargs):
        super().__init__(random, **kwargs)
        self.rows = [{"id": key, "value": random.choice("ab")} for key in range(1, 21)]
        self.indexes = [(["id"], [False], 20, 20)]

    def _fresh(self):
        used = {row["id"] for row in self.rows} | {
            row["id"] for _tx, rows in self.pending for row in rows
        }
        return self.random.choice([key for key in range(1, 81) if key not in used])

    def _tick(self):
        if self.pending and self.random.random() < 0.3:
            tx, rows = self.pending.pop()
            self.rows.extend(rows)
            self._write("COMMIT", tx=tx)
        elif not self.pending and self.left > 0 and self.random.random() < 0.1:
            self.left -= 1
            self.tx_id += 1
            rows = [{"id": self._fresh(), "value": "open"}]
            self._write("BEGIN")
            for row in rows:
                self._write("INSERT", row=dict(row))
            self.pending.append((self.tx_id, rows))
        while self.left > 0 and self.random.random() < 0.6:
            self.left -= 1
            self.tx_id += 1
            self._write("BEGIN")
            kind = self.random.random()
            row = self.random.choice(self.rows) if self.rows else None
            if row is not None and kind < 0.35:
                self._write("BEFORE_UPDATE", row=dict(row))
                row["value"] = self.random.choice("abc")
                self._write("AFTER_UPDATE", row=dict(row))
            elif row is not None and kind < 0.5:
                # UPDATE ... SET id = other: the key changes.
                self._write("BEFORE_UPDATE", row=dict(row))
                row["id"] = self._fresh()
                self._write("AFTER_UPDATE", row=dict(row))
            elif row is not None and kind < 0.75:
                self.rows.remove(row)
                self._write("DELETE", row=dict(row))
            else:
                new = {"id": self._fresh(), "value": self.random.choice("ab")}
                self.rows.insert(self.random.randint(0, len(self.rows)), new)
                self._write("INSERT", row=dict(new))
            self._write("COMMIT")


class _ScriptedEndSource(_IndexScanSource):
    """A keyless table on a log nothing else writes to, with a change committed while its
    first page is read that Informix CDC hands over late: the scan's end gets an idle poll,
    then three polls that read to their limit (10 s each), another idle one, and only then
    the change."""

    def __init__(self, clock):
        super().__init__(random_module.Random(7), transactions=0, quiet=True)
        self.ticks, self.polls, self.late = clock, 0, None

    def snapshot_chunk(self, *args, **kwargs):
        before, rows = super().snapshot_chunk(*args, **kwargs)
        if self.late is None:
            self.tx_id += 1
            self.late = self.tx_id
            self._write("BEGIN")
            self.rows.append({"id": 1, "value": "late"})
            self._write("INSERT", row={"id": 1, "value": "late"})
            self._write("COMMIT")
        return before, rows

    def read_changes(
        self, captures, start, timeout, max_records, budget=None, until=None, seconds=None
    ):
        self.ticks[0] += 10
        self.polls += 1
        if self.polls in (1, 5):
            first = min(r["lsn"] for r in self.log if r["tx_id"] == self.late)
            return [{"op": "TIMEOUT", "lsn": first - 1}]
        if self.polls <= 4:
            return []
        return super().read_changes(captures, start, timeout, max_records, budget, until)


class _KeyedIndexScanSource(_IndexScanSource):
    """The same table with a third column: ``value`` names each row, as a primary.keys
    option says, ``id`` is still the indexed column and ``note`` the rest of the row. Its
    transactions insert, delete and update single rows; an update can change the index
    value, the name, the note, or several of them."""

    def __init__(self, random, rows=30, **kwargs):
        super().__init__(random, **kwargs)
        self.names = 0
        self.freed: list[str] = []
        self.rows = [
            {"id": random.randint(1, 20), "value": self._name(), "note": random.choice("ab")}
            for _ in range(rows)
        ]

    def _name(self):
        # Now and then the name of a row deleted earlier, which may be in a page still.
        if self.freed and self.random.random() < 0.5:
            return self.freed.pop(self.random.randrange(len(self.freed)))
        self.names += 1
        return f"r{self.names}"

    @staticmethod
    def text(row):
        return f"{row['id']}|{row['value']}|{row['note']}"

    def rows_as_text(self):
        return [self.text(row) for row in self.rows]

    def _tick(self):
        while self.left > 0 and self.random.random() < 0.6:
            self.left -= 1
            self.tx_id += 1
            self._write("BEGIN")
            kind = self.random.random()
            row = self.random.choice(self.rows) if self.rows else None
            if row is None or kind < 0.15:
                row = {"id": self._key(), "value": self._name(), "note": self.random.choice("ab")}
                self.rows.insert(self.random.randint(0, len(self.rows)), row)
                self._write("INSERT", row=dict(row))
            elif kind < 0.3:
                self.rows.remove(row)
                self.freed.append(row["value"])
                self._write("DELETE", row=dict(row))
            else:
                self._write("BEFORE_UPDATE", row=dict(row))
                if kind < 0.8:
                    row["id"] = self._key()
                if kind < 0.4 or kind > 0.9:
                    self.freed.append(row["value"])
                    row["value"] = self._name()
                row["note"] = self.random.choice("abc")
                self._write("AFTER_UPDATE", row=dict(row))
            self._write("COMMIT")


class _KeylessIndexBridge(FakeBridge):
    """A FakeBridge whose app.orders has no key and an index on id, with a log position
    known to the page only, for snapshots that page by an index."""

    def __init__(self):
        super().__init__()
        self.tables[0]["primary_keys"] = []
        self.rows = [{"id": 1, "value": "a"}, {"id": 2, "value": "b"}]

    def table_indexes(self, identity):
        return [(["id"], [False], 2, 2)]

    def buffered_logging(self):
        return False

    def boundary_lsn(self):
        # The snapshot LSN is 90; the page is read once the log is at 100.
        lsn, self.now = self.now, max(self.now, 100)
        return lsn

    def current_lsn(self):
        # To the log page only, as Informix reports it: its end.
        return (self.now // 4096 + 1) * 4096

    def current_utc_time(self):
        return self.utc_now

    def snapshot_chunk(self, *args, isolation=None, **kwargs):
        return super().snapshot_chunk(*args, **kwargs)

    def key_rows(self, identity, columns, keys, values, isolation, limit=None, present=(), skip=0):
        wanted = None if values is None else values[0]
        return [dict(row) for row in self.rows if row["id"] == wanted][skip:][:limit]

    def read_changes(
        self, tables, start_lsn, timeout_seconds, max_records, budget=None, until=None, seconds=None
    ):
        self.polls = getattr(self, "polls", 0) + 1
        return list(self.changes) + [{"op": "TIMEOUT", "lsn": self.now}]


class _CopySource(FakeBridge):
    """app.orders (id, value) keyed by id, for an incremental copy that lands as a change log.
    It commits random transactions between the calls the copy and the stream make, and while a
    chunk reads its rows one at a time, and gives its log position to the page, as Informix
    does. A chunk reads under repeatable read: the rows it has read stay as they are until it
    ends, and a row an open transaction inserted is read once that transaction commits."""

    PAGE = 64

    def __init__(self, random, transactions=60):
        super().__init__()
        self.random, self.left = random, transactions
        self.lsn, self.tx_id, self.log, self.pending, self.held = 1000, 0, [], [], set()
        self.clock = 1_700_000_000
        self.rows = [
            {"id": key, "value": random.choice("ab")}
            for key in range(1, 31)
            if random.random() < 0.8
        ]

    def table_indexes(self, identity):
        return [(["id"], [False], 30, 30)]

    def buffered_logging(self):
        return False

    def _write(self, op, tx=None, **fields):
        self.lsn += self.random.randint(8, 40)
        if op == "COMMIT":
            self.clock += 1
            fields["timestamp"] = self.clock
        self.log.append({"op": op, "tx_id": tx or self.tx_id, "lsn": self.lsn, **fields})

    def _fresh(self):
        used = {row["id"] for row in self.rows} | {row["id"] for _tx, row in self.pending}
        return self.random.choice([key for key in range(1, 61) if key not in used])

    def _commit_open(self):
        tx, row = self.pending.pop()
        self.rows.append(row)
        self._write("COMMIT", tx=tx)

    def _tick(self, chance=0.6):
        if self.pending and self.random.random() < 0.3:
            self._commit_open()
        elif not self.pending and self.left > 0 and self.random.random() < 0.1:
            self.left -= 1
            self.tx_id += 1
            row = {"id": self._fresh(), "value": "open"}
            self._write("BEGIN")
            self._write("INSERT", row=dict(row))
            self.pending.append((self.tx_id, row))
        while self.left > 0 and self.random.random() < chance:
            self.left -= 1
            self.tx_id += 1
            self._write("BEGIN")
            # One change, or now and then two in one transaction (to one row or two).
            for _ in range(1 + (self.random.random() < 0.2)):
                free = [row for row in self.rows if row["id"] not in self.held]
                row, kind = (self.random.choice(free) if free else None), self.random.random()
                if row is not None and kind < 0.35:
                    self._write("BEFORE_UPDATE", row=dict(row))
                    row["value"] = self.random.choice("abc")
                    self._write("AFTER_UPDATE", row=dict(row))
                elif row is not None and kind < 0.5:
                    # UPDATE ... SET id = other: the key changes.
                    self._write("BEFORE_UPDATE", row=dict(row))
                    row["id"] = self._fresh()
                    self._write("AFTER_UPDATE", row=dict(row))
                elif row is not None and kind < 0.75:
                    self.rows.remove(row)
                    self._write("DELETE", row=dict(row))
                else:
                    new = {"id": self._fresh(), "value": self.random.choice("ab")}
                    self.rows.append(new)
                    self._write("INSERT", row=dict(new))
            self._write("COMMIT")

    def prepare_initial_capture(self, identities):
        self.prepared_identities = list(identities)
        return self.boundary_lsn()

    def boundary_lsn(self):
        self._tick()
        return self.lsn // self.PAGE * self.PAGE

    def current_lsn(self):
        lsn = (self.lsn // self.PAGE + 1) * self.PAGE
        self._tick()
        return lsn

    def current_utc_time(self):
        return self.clock

    def max_primary_key(self, identity, primary_keys, **kwargs):
        self._tick()
        # The read waits for an open insert above the highest key, as for a lock.
        while self.pending and self.pending[-1][1]["id"] > max(row["id"] for row in self.rows):
            self._commit_open()
        return [max(row["id"] for row in self.rows)] if self.rows else None

    def consistent_snapshot(self, *args, **kwargs):
        self.now = self.boundary_lsn()
        return super().consistent_snapshot(*args, **kwargs)

    def snapshot_chunk(self, identity, columns, primary_keys, after, limit, *args, **kwargs):
        stamp = self.boundary_lsn()
        self._tick()
        rows, position = [], None if after is None else after[0]
        while len(rows) < limit:
            later = [row for row in self.rows if position is None or row["id"] > position]
            opened = [row for _tx, row in self.pending if position is None or row["id"] > position]
            first = min(later, key=lambda row: row["id"], default=None)
            if opened and (first is None or min(row["id"] for row in opened) < first["id"]):
                self._commit_open()  # the read waits for the open insert's lock
                continue
            if first is None:
                break
            rows.append(dict(first))
            self.held.add(first["id"])
            position = first["id"]
            self._tick(0.3)
        self.held = set()
        return stamp, rows

    def read_changes(self, captures, start, timeout, max_records, *args, **kwargs):
        self._tick()
        begins = {r["tx_id"]: r["lsn"] for r in self.log if r["op"] == "BEGIN"}
        records = [dict(record) for record in self.log if begins[record["tx_id"]] >= start]
        after = getattr(self, "cdc_read_after", None)
        take, open_now = self.random.randint(1, 4), set()
        for at, record in enumerate(records[:-1]):
            if record["op"] == "BEGIN":
                open_now.add(record["tx_id"])
            elif record["op"] == "COMMIT":
                open_now.discard(record["tx_id"])
                if after is None or record["lsn"] > after:
                    take -= 1
                if take <= 0 and not open_now and not self.pending:
                    return self._spilled(records[: at + 1], captures)
        # An idle session reports the last checkpoint's position; one happens here.
        self.lsn += self.PAGE
        return self._spilled(records + [{"op": "TIMEOUT", "lsn": self.lsn}], captures)

    def _spilled(self, records, captures):
        # With the connector's spill writer (cdc.spill.records), as the bridge's poll.
        spill = getattr(self, "cdc_spill", None)
        if spill is None:
            return records
        return _spill_poll_records(records, spill, str(captures[0]["logical_identity"]))


class LakeflowContractCase(unittest.TestCase):
    def setUp(self):
        self._shared_state = tempfile.TemporaryDirectory()
        self._lakebase = _OfflineLakebase().install(self)
        self._cleanup_pools = _track_cleanup_pools(self)

    def tearDown(self):
        for pool in self._cleanup_pools:
            pool.shutdown(wait=True)
        self._shared_state.cleanup()

    def connector(self, bridge=None, *, shared_cdc=False, **options):
        scope_label = str(options.pop("registration_scope", "test-pipeline"))
        connector = InformixLakeflowConnect(
            {
                "database": "demo",
                "snapshot.staging.location": self._shared_state.name,
                # Required, and never reaches a real endpoint here: the offline
                # Lakebase stands in for provisioning and connecting.
                "lakebase.password": "test-state-password",
                # Most contract tests target the blocking consistent-snapshot
                # strategy. Incremental is the production default; tests that
                # exercise it override snapshot.mode explicitly.
                "snapshot.mode": "initial",
                # Sharded CDC and the snapshot-drain pool are always on, but these
                # per-table contract tests inject a bridge directly and must not spawn a
                # background daemon (which builds its own bridge and would attempt a real
                # connection): snapshots drain on this connector (see
                # _drain_snapshots_inline) and CDC polls read directly (see
                # _read_cdc_directly). Shared-CDC tests opt in explicitly.
                # Partitioned-reader tests opt in explicitly.
                "stream.partitioned": "false",
                **options,
            }
        )
        connector.set_registration_scope(hashlib.sha256(scope_label.encode()).hexdigest()[:32])
        connector._bridge_instance = bridge or FakeBridge()
        _drain_snapshots_inline(connector)
        return connector if shared_cdc else _read_cdc_directly(connector)

    def _index_scan(
        self, source, page_size, table=None, options=None, pages=None, resumable=None, update=None
    ):
        """Run snapshot.scan=index over ``source``: (snapshot LSN, staged rows, what the scan
        recorded for the stream, the connector). Pages go through the staging codec, as the
        rows read back for a key in doubt do. ``update`` names the update scope it runs in."""
        if table is None:
            raw = _table(primary_keys=())
            raw["columns"][0]["nullable"] = bool(getattr(source, "nulls", False))
            table = Table.parse(raw, "demo")
        options = options or {}
        connector = self.connector(
            source, registration_scope=resumable or update or "test-pipeline"
        )
        # ``pages`` carries the staged pages of an earlier attempt, for a scan that goes on
        # from its recorded progress (``resumable``, the name of its update).
        pages = {} if pages is None else pages
        scan: dict = {}
        resume = progress = None
        if resumable:
            scope, schema, index = connector._pipeline_scope(), "5" * 32, None
            index = connector._scan_index(table, options)
            resume = connector._scan_resume_state(table, scope, schema, 0, index)
            progress = connector._scan_progress_writer(table, scope, schema, index, None, 0)

        def stage_page(lsn, index, rows):
            self.assertEqual(index, len(pages))
            if resumable:
                # Where the connector stages it: a scan goes on only from pages still there.
                staged_at = os.path.join(
                    connector._snapshot_stage_namespace(table, scope, schema),
                    "runs",
                    str(lsn),
                    f"page-{index:08d}",
                )
                os.makedirs(staged_at, exist_ok=True)
                with open(os.path.join(staged_at, "data.json.gz"), "wb"):
                    pass
            pages[index] = [
                informix_module._decode_snapshot_stage_value(
                    informix_module._encode_snapshot_stage_value(
                        informix_module._shape_snapshot(row, lsn, table, {})
                    )
                )
                for row in rows
            ]

        boundary = connector._index_scan_snapshot(
            table,
            options,
            connector._scan_index(table, options),
            page_size,
            0,
            stage_page,
            lambda lsn, index: iter(pages[index]),
            scan,
            resume,
            progress,
            connector._pipeline_scope(),
        )
        staged = [row for index in sorted(pages) for row in pages[index]]
        return boundary, staged, scan, connector, table

    def _failed_index_scan(self, scope, extra=None):
        """A keyless table of seven rows whose index-ordered snapshot, under ``scope``, has
        staged two pages (ids 1-4) and then lost its connection: (bridge, options, the
        cursors its later page reads start after)."""
        bridge = _KeylessIndexBridge()
        bridge.rows = [{"id": number, "value": "v"} for number in range(1, 8)]
        # Three rows a read, the last left to the next page: 1-2, 3-4, 5-6, 7.
        options = {
            "snapshot.mode": "initial",
            "keyless.snapshot.page.size": "3",
            "snapshot.page.size": "3",
            **(extra or {}),
        }
        chunk, cursors, lost = bridge.snapshot_chunk, [], []

        def failing(identity, columns, keys, after, *args, **kwargs):
            if len(cursors) == 2 and not lost:
                # Once: the third read of the first attempt.
                lost.append(True)
                cursors.append("failed")
                raise RuntimeError("the connection is lost")
            cursors.append(after)
            return chunk(identity, columns, keys, after, *args, **kwargs)

        bridge.snapshot_chunk = failing
        first = self.connector(bridge)
        first.set_registration_scope(scope)
        with (
            mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0),
            self.assertRaisesRegex(Exception, "the connection is lost"),
        ):
            first.read_table("app.orders", {}, options)
        self.assertEqual(cursors, [None, [2], "failed"])
        del cursors[:]
        # The log has moved on by the time the next update reads: a starting position
        # taken afresh would be past the snapshot LSN of the scan that failed.
        bridge.now += 3 * 4096
        return bridge, options, cursors

    def _snapshot_ids(self, connector, options):
        with mock.patch.object(informix_module, "_INDEX_SCAN_PROOF_SECONDS", 0):
            rows, offset = connector.read_table("app.orders", {}, options)
            ids = [row["id"] for row in rows]
            while offset.get("phase") != "stream":
                rows, offset = connector.read_table("app.orders", offset, options)
                ids += [row["id"] for row in rows]
        return ids, offset

    _ORDERS_CAPTURE = {
        "identity": "demo:app.orders",
        "logical_identity": "demo.app.orders",
        "columns": ["id"],
        "descriptors": [{"name": "id", "type_name": "INTEGER"}],
    }

    def _orders_spill(self, threshold, writes=None):
        return informix_module._CdcSpill(
            threshold,
            lambda *args: (writes if writes is not None else []).append(args[2]),
            lambda *args: None,
            {"demo.app.orders": "layout"},
            "scope",
            {"demo.app.orders": "demo:app.orders"},
        )

    def _read_with_metadata(self, captures, records):
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = {}
        bridge.transport = FakeCdcTransport([records])
        bridge._describe_table = mock.Mock(side_effect=AssertionError("read one table"))
        bridge._describe_tables = mock.Mock(
            return_value={("app", "orders"): _table(), ("app", "lines"): _table(name="lines")}
        )
        with (
            mock.patch.object(informix_module, "CdcFrameParser", RecordParser),
            mock.patch.object(
                informix_module, "decode_frame", side_effect=lambda frame, labels, **_: dict(frame)
            ),
            mock.patch.object(
                informix_module, "metadata_column_names", return_value=["id", "value"]
            ),
        ):
            bridge.read_changes(captures, 90, 1, 64)
        return bridge

    @staticmethod
    def _stepwise_bridge(answers, options=None):
        # A plain-column key resolves stepwise inside a REPEATABLE READ view, so
        # the transport must answer the is_ansi probe and accept BEGIN/COMMIT.
        class StepwiseTransport:
            def __init__(self):
                self.socket_timeout = 30.0
                self.timeouts = []
                self.selects = []
                self._index = 0

            def set_socket_timeout(self, timeout):
                self.socket_timeout = timeout
                self.timeouts.append(timeout)

            def execute(self, sql, parameters=()):
                if "sysmaster:sysdatabases" in sql:
                    return [{"is_ansi": 0}]
                if sql.startswith("SELECT"):
                    # The read must run under the extended budget, not the default.
                    assert self.socket_timeout == options_dict_timeout
                    self.selects.append((sql, tuple(parameters)))
                    rows = answers[self._index]
                    self._index += 1
                    return rows
                return []

            def execute_command(self, sql):
                del sql

        options_dict = dict(options or {})
        options_dict_timeout = float(options_dict.get("snapshot.read.timeout.seconds", "300"))
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.options = options_dict
        bridge.config = {"database": "demo"}
        bridge.transport = StepwiseTransport()
        return bridge

    def _setup_bridge(self, transport, database="testdb"):
        bridge = object.__new__(PurePythonInformixBridge)
        bridge.transport = transport
        bridge.options = {}
        bridge._call_context = types.SimpleNamespace(bypass_capacity=True)
        bridge.config = {"database": database}
        return bridge

    def _flush_snapshot_cleanup(self, connector):
        # Force the background cleanup pool to finish, then drop it so the next
        # cleanup call lazily starts a fresh one -- makes async deletion deterministic
        # to assert in tests.
        executor = connector._snapshot_cleanup_executor_instance
        if executor is not None:
            executor.shutdown(wait=True)
            connector._snapshot_cleanup_executor_instance = None

    # ------------------------------------------------------------------
    # Partitioned snapshot-page reader (SupportsPartitionedStream)
    # ------------------------------------------------------------------

    def _partitioned_connector(self, bridge=None, **options):
        """A connector configured for the partitioned reader, with its CDC polls going
        through process-local shards, which leave no files behind (the base connector
        reads directly). The shards get no reader to build: the daemon's would connect to
        no source, and it failed every second for minutes after the test, so polls read
        directly as they did then."""
        opts = {"stream.partitioned": "true", "cdc.shared.session": "process", **options}
        connector = self.connector(bridge, shared_cdc=True, **opts)
        connector._shared_cdc_reader_factory = lambda: None
        return connector

    def _drive_partitioned_snapshot(self, connector, table_name="app.orders", options=None):
        """Drive the partitioned reader through the snapshot, mirroring Spark's cycle.

        Each iteration: latest_offset(start) -> partitions(start,end) -> read each
        partition, then advance. Stops when the stream phase is reached. Returns the
        (served_rows, offsets) collected, so a test can assert fan-out, order, and
        the snapshot->stream transition.
        """

        options = options or {}
        served: list[dict] = []
        offsets: list[dict] = []
        start: dict = {}
        for _ in range(1000):  # safety bound
            end = connector.latest_offset(table_name, options, start)
            for part in connector.get_partitions(table_name, options, start, end):
                served.extend(connector.read_partition(table_name, part, options))
            offsets.append(end)
            start = end
            if end.get("phase") == "stream":
                break
        self._flush_snapshot_cleanup(connector)
        return served, offsets

    def _served(self, connector, partitions):
        # Each descriptor crosses to the executor as JSON, as the framework sends it.
        return [
            row
            for part in partitions
            for row in connector.read_partition("app.orders", json.loads(json.dumps(part)), {})
        ]

    def _bootstrap_end(self, connector):
        # The first microbatch's end offset, counting the staged pages read meanwhile.
        with mock.patch.object(
            connector,
            "_read_staged_page_payload_for",
            wraps=connector._read_staged_page_payload_for,
        ) as page_reads:
            end = connector.latest_offset("app.orders", {}, {})
            partitions = connector.get_partitions("app.orders", {}, {}, end)
        return end, partitions, page_reads.call_count

    def _serial_bootstrap_end(self, bridge):
        # The simple reader's first end offset over the same staged snapshot (same scope).
        serial = self.connector(bridge, registration_scope="shared", **{"snapshot.page.size": "2"})
        return serial.read_table("app.orders", {}, {})[1]

    def _spilled_run(self, connector, table, changes, captures=None, commit=None):
        # Spill transaction 7 (BEGIN 101) over pages of 2 changes, committed at ``commit``;
        # return its SPILLED part, its run directory, and its Lakebase record key.
        with mock.patch.object(informix_module, "_CDC_SPILL_PAGE_RECORDS", 2):
            writer = connector._cdc_spill(captures or [informix_module._capture_descriptor(table)])
            writer.start(7, 101, changes)
            (part,) = writer.finish(7, commit)
        namespace = connector._snapshot_stage_namespace_for(
            table.native_identity, part["pipeline_scope"], informix_module._CDC_SPILL_SCHEMA
        )
        key = connector._spill_run_key(table.native_identity, part["pipeline_scope"], part["run"])
        return part, os.path.join(namespace, "runs", part["run"]), key

    def _spill_record(self, connector, key):
        return informix_module.read_state_record(
            connector._lakebase_connection(), connector._lakebase_state_namespace(), key
        )

    def _polled_run(self, connector, table, end, *, lsn=300):
        # Spill transaction 7 (BEGIN 100) through a bridge poll ending in ``end`` (a COMMIT or
        # ROLLBACK record); return the poll's records and the run's Lakebase record key.
        capture = informix_module._capture_descriptor(table)
        changes = [
            {"op": "INSERT", "tx_id": 7, "lsn": lsn + i, "label": 1, "row": {"id": i}}
            for i in range(3)
        ]
        records = _spill_poll(
            [{"op": "BEGIN", "tx_id": 7, "lsn": 100}, *changes, end],
            [capture],
            connector._cdc_spill([capture]),
        )
        layout = connector._cdc_spill([capture])._layouts[table.identity]
        run = informix_module._spill_run(layout, 100, 7, changes[0])
        scope = informix_module._spill_scope(connector._registration_scope)
        return records, connector._spill_run_key(table.native_identity, scope, run)

    def _pipeline_reader(self, location):
        # A reader of app.orders in a pipeline update, staging under ``location``.
        connector = self.connector(FakeBridge(), **{"snapshot.staging.location": location})
        connector.set_registration_scope(
            "94368468-bc2d-4797-868d-0cb9e19a5610_@_33333333-3333-4333-8333-333333333333"
        )
        return connector, connector._table("app.orders", {})

    @staticmethod
    def _staged_run(root, table_key, age):
        # A spilled run with one page, ``age`` seconds old, under a table's staging in ``root``.
        run = os.path.join(root, table_key, "snapshot-page-data", "s", "cdc-spill", "runs", "r")
        os.makedirs(os.path.join(run, "page-00000000"))
        page = os.path.join(run, "page-00000000", "data.json.gz")
        open(page, "wb").close()
        moment = time.time() - age
        os.utime(page, (moment, moment))
        return run

    def _delete_only_spill(self, scope, table_options):
        # A connector whose next poll returns transaction 7 spilled with three DELETEs,
        # and the checkpoint that poll starts from.
        bridge = FakeBridge()
        connector = self.connector(bridge, registration_scope=scope)
        table = connector._table("app.orders", table_options)
        _, checkpoint = connector.read_table("app.orders", {}, table_options)
        changes = [
            {
                "op": "DELETE",
                "tx_id": 7,
                "lsn": 102 + i,
                "table": table.identity,
                "row": {"id": i, "value": f"v{i}"},
            }
            for i in range(3)
        ]
        part, _, _ = self._spilled_run(connector, table, changes)
        bridge.changes = [
            {"op": "BEGIN", "tx_id": 7, "lsn": 101},
            part,
            {"op": "COMMIT", "tx_id": 7, "lsn": 110},
        ]
        return connector, checkpoint

    @staticmethod
    def _replay_idle_then(first, spilled):
        # Replay [100, 110) over two reads: ``first`` up to LSN 105, then ``spilled``.
        reads = iter(
            [
                (
                    first,
                    {"phase": "stream", "commit_lsn": "105", "begin_lsn": "105", "tx_id": None},
                ),
                (spilled, {"phase": "stream", "commit_lsn": "110", "begin_lsn": "110", "tx_id": 7}),
            ]
        )
        start = {"phase": "stream", "commit_lsn": "100", "begin_lsn": "100", "tx_id": 5}
        end = {"phase": "stream", "commit_lsn": "110", "begin_lsn": "110", "tx_id": 7}
        return informix_module._replay_between_offsets(
            start, end, lambda _start: next(reads), {}, {}
        )

    def _blocking_resnapshot(self, rows):
        # auto_snapshot replacing an expired checkpoint with a blocking staged snapshot (a
        # cursor scan cannot be chunked), one row per page, in update u1.
        bridge = FakeBridge()
        bridge.rows = rows
        bridge.minimum = 91
        bridge.now = 150
        checkpoint = _stream_offset(90)
        checkpoint["pipeline_scope"] = "f" * 32
        options = {
            "snapshot.mode": "auto_snapshot",
            "snapshot.scan": "cursor",
            "keyless.snapshot.page.size": "1",
        }
        rows, end = self.connector(bridge, registration_scope="u1").read_table(
            "app.orders", checkpoint, dict(options)
        )
        return bridge, options, checkpoint, [row["id"] for row in rows], end

    def _replay_in_a_later_update(self, bridge, options, start, end):
        bridge.now = 170
        replaying = self.connector(bridge, registration_scope="u2")
        replay_options = dict(options)
        return [
            row["id"]
            for row in informix_module._replay_between_offsets(
                start,
                end,
                lambda offset: replaying.read_table("app.orders", offset, replay_options),
                replay_options,
                replaying.options,
            )
        ]

    _FLOOR_PIPELINE = "11111111-1111-1111-1111-111111111111"

    def _drifted_upsert(self, *, pipeline=_FLOOR_PIPELINE, restart_bridge=None):
        """Snapshot at LSN 90 in one update scope, then a later update of ``pipeline``
        that resumed its upsert reader at 120 and published that as its channel-start.
        Returns the restart-scope connector plus the snapshot's schema id/fingerprint."""

        scope_snapshot = f"{self._FLOOR_PIPELINE}_@_22222222-2222-2222-2222-222222222222"
        scope_restart = f"{pipeline}_@_33333333-3333-3333-3333-333333333333"
        snapshot_connector = self.connector()
        snapshot_connector.set_registration_scope(scope_snapshot)
        list(snapshot_connector.read_table("app.orders", {}, {})[0])  # snapshot at now=90
        table = snapshot_connector._table("app.orders", {})
        schema_id = snapshot_connector._snapshot_schema_ids[(scope_snapshot, table.identity)]
        fingerprint = _schema_fingerprint(table)
        restart_connector = self.connector(restart_bridge)
        restart_connector.set_registration_scope(scope_restart)
        restart_connector._publish_upsert_channel_start(
            restart_connector._table("app.orders", {}), 120, schema_id, fingerprint, scope_restart
        )
        return restart_connector, schema_id, fingerprint

    def _wildcard_history(self, steps):
        # A whole-row key table run through ``steps`` (callables changing the columns), the
        # pipeline reading once in its own update after each. Returns the bridge, the
        # options, a reader factory and every checkpoint, the first being the snapshot's.
        bridge = FakeBridge()
        options = {"primary.keys": "*", "snapshot.mode": "initial"}

        def read(scope, checkpoint):
            connector = self.connector(bridge, registration_scope=scope)
            return connector.read_table("app.orders", checkpoint, dict(options))[1]

        checkpoints = [read("history-0", {})]
        for number, step in enumerate(steps, start=1):
            step(bridge.tables[0]["columns"])
            bridge.now = 100 + 20 * number
            bridge.changes = [{"op": "TIMEOUT", "lsn": bridge.now}]
            checkpoints.append(read(f"history-{number}", checkpoints[-1]))
        return bridge, options, read, checkpoints

    @staticmethod
    def _add(name):
        return lambda columns: columns.append(
            {"name": name, "type_name": "INTEGER", "nullable": True}
        )

    @staticmethod
    def _drop(name):
        return lambda columns: columns.remove(
            next(column for column in columns if column["name"] == name)
        )

    def _recorded_successor(self, connector, of_id, layout, schema_id, predecessor):
        # Record ``layout`` under ``schema_id`` as the step after node ``of_id``.
        node = _schema_state(layout, 100, predecessor=predecessor, schema_id=schema_id)
        connector._publish_immutable_head(
            connector._immutable_namespace(layout, "schemas", of_id),
            {"created_at": informix_module.time.time(), "schema": node},
            record_type="schema-transition",
        )

    APPEND = {"append.only.ingestion": "true"}

    def _keyless_connector(self, **options):
        bridge = FakeBridge()
        bridge.tables = [_table(primary_keys=())]
        options.setdefault("snapshot.mode", "cdc_only")
        return self.connector(bridge, **options), bridge

    WILDCARD = {"primary.keys": "*"}

    def _project_deletes(self, connector, table_options, *records):
        """Project ``records`` onto app.orders' delete channel as one transaction."""
        table = connector._table("app.orders", dict(table_options))
        tx = informix_module.CommittedTransaction(1, 100, 110, 110, tuple(records))
        return informix_module._project_transaction(tx, table, deletes=True)

    def _read_after_adding_a_column(self, options, *, restart, bridge=None, then=None):
        """Checkpoint app.orders, append a nullable column at the source, then read on
        from that checkpoint with the same connector or a restarted one, under ``then``'s
        options when given."""
        rows, checkpoint, end, _reader, _bridge = self._add_column_and_read(
            options, restart=restart, bridge=bridge, then=then
        )
        return rows, checkpoint, end

    def _add_column_and_read(self, options, *, restart, bridge=None, then=None):
        bridge = bridge or FakeBridge()
        if bridge.tables == FakeBridge().tables:
            bridge.tables = [_table(primary_keys=())]
        connector = self.connector(bridge)
        _, checkpoint = connector.read_table("app.orders", {}, options)
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        reader = self.connector(bridge) if restart else connector
        rows, end = reader.read_table("app.orders", checkpoint, options if then is None else then)
        return list(rows), checkpoint, end, reader, bridge

    def _checkpoint_then_drop_a_column(self, options):
        """Checkpoint app.orders with a nullable ``extra`` column, then drop it at the
        source: ``(bridge, checkpoint)``."""
        bridge = FakeBridge()
        bridge.tables = [_table(primary_keys=())]
        bridge.tables[0]["columns"].append(
            {"name": "extra", "type_name": "INTEGER", "nullable": True}
        )
        bridge.rows = [{**row, "extra": index} for index, row in enumerate(bridge.rows)]
        snapshot, checkpoint = self.connector(bridge).read_table("app.orders", {}, options)
        list(snapshot)  # Spark consumes a batch before it commits the offset
        bridge.tables[0]["columns"].pop()
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        return bridge, checkpoint

    # primary.keys "* except(...)": every column but the named ones, following the schema
    # as the bare wildcard does.
    EXCEPT = {"primary.keys": "* except(value)"}

    def _with_a_defaulted_added_column(self):
        bridge = FakeBridge()
        bridge.tables = [_table(primary_keys=())]
        bridge.column_default_names = {"added"}
        return bridge

    def _rejecting_transport_read(self, transport):
        # A keyless initial read whose first page PUT gets a 401 nothing can recover.
        class _RejectedFilesApi:
            def keep_fresh(self):
                pass

            rejected = False

            def __init__(self, host, provider):
                pass

            def put(self, path, data):
                self.rejected = True  # revoked, and the starting credential expired
                raise informix_module.WorkspaceHttpError("PUT failed with HTTP 401", 401)

        def _fake_provider(*_a, **_k):
            provider = mock.Mock()
            provider.bearer.return_value = "tok"
            return provider

        with (
            mock.patch.object(informix_module, "WorkspaceFilesApi", _RejectedFilesApi),
            mock.patch.object(informix_module, "StagingCredentialProvider", _fake_provider),
        ):
            connector, _ = self._keyless_connector(
                **{
                    "snapshot.staging.transport": transport,
                    "lakebase.workspace.host": "https://ws",
                    "lakebase.workspace.token": "boot",
                }
            )
            options = dict(self.APPEND, **{"snapshot.mode": "initial"})
            rows, _ = connector.read_table("app.orders", {}, options)
            return connector, list(rows)

    def _expired_bootstrap_read(self, transport):
        # A keyless initial read whose very first token mint answers 401: the reader's
        # starting credential expired, as it does about two days into an update.
        def _expired_provider(*_a, **_k):
            provider = mock.Mock()
            provider.bearer.side_effect = informix_module.WorkspaceHttpError(
                "POST token/create failed with HTTP 401", 401
            )
            return provider

        with mock.patch.object(informix_module, "StagingCredentialProvider", _expired_provider):
            connector, _ = self._keyless_connector(
                **{
                    "snapshot.staging.transport": transport,
                    "lakebase.workspace.host": "https://ws",
                    "lakebase.workspace.token": "boot",
                }
            )
            options = dict(self.APPEND, **{"snapshot.mode": "initial"})
            rows, _ = connector.read_table("app.orders", {}, options)
            return connector, list(rows)

    # One committed transaction: an insert followed by a delete of the same row. On the
    # append path the delete has no key to pair with, so it can only survive as a row.
    _APPEND_DELETE_CHANGES = [
        {"op": "BEGIN", "tx_id": 1, "lsn": 100},
        {"op": "INSERT", "tx_id": 1, "lsn": 101, "row": {"id": 1, "value": "a"}},
        {"op": "DELETE", "tx_id": 1, "lsn": 102, "row": {"id": 1, "value": "a"}},
        {"op": "COMMIT", "tx_id": 1, "lsn": 110},
    ]

    def _append_stream(self, table_options, changes=None, **connection_options):
        """Bootstrap a keyless append flow at its cdc_only boundary, then stream one
        batch of ``changes`` through its upsert channel."""
        connector, bridge = self._keyless_connector(**connection_options)
        _, offset = connector.read_table("app.orders", {}, table_options)
        bridge.changes = list(self._APPEND_DELETE_CHANGES if changes is None else changes)
        rows, _ = connector.read_table("app.orders", offset, table_options)
        return list(rows)

    @staticmethod
    def _ops(rows):
        return [(row["id"], row["value"], row["_informix_op"]) for row in rows]

    def _keyed_append_stream(self, changes, table_options=None):
        """Bootstrap a keyed table forced to append at its cdc_only boundary, then stream
        one batch of ``changes`` through its upsert channel."""
        bridge = FakeBridge()  # default app.orders has a primary key
        connector = self.connector(bridge, **{"snapshot.mode": "cdc_only"})
        options = {**self.APPEND, **(table_options or {})}
        _, offset = connector.read_table("app.orders", {}, options)
        bridge.changes = list(changes)
        rows, _ = connector.read_table("app.orders", offset, options)
        return list(rows)

    # One committed transaction: insert id 1, then update it to id 2. The before- and
    # after-images are separate log records at their own positions, as Informix logs them.
    _KEY_CHANGE = [
        {"op": "BEGIN", "tx_id": 1, "lsn": 100},
        {"op": "INSERT", "tx_id": 1, "lsn": 101, "row": {"id": 1, "value": "a"}},
        {"op": "BEFORE_UPDATE", "tx_id": 1, "lsn": 102, "row": {"id": 1, "value": "a"}},
        {"op": "AFTER_UPDATE", "tx_id": 1, "lsn": 103, "row": {"id": 2, "value": "b"}},
        {"op": "COMMIT", "tx_id": 1, "lsn": 110},
    ]

    def _replay_reader(self, connector, **options):
        """A real LakeflowStreamReader over ``connector``, with the installed patch."""

        class TriggerBase:
            pass

        Wrapped = _informix_available_now_base(TriggerBase)

        class LakeflowStreamReader(Wrapped):
            def __init__(inner):  # pylint: disable=no-self-argument
                inner.lakeflow_connect = connector
                inner.options = {"tableName": "app.orders", **options}

            def read(inner, start):  # pylint: disable=no-self-argument
                return connector.read_table(inner.options["tableName"], start, dict(inner.options))

        return LakeflowStreamReader()

    _REPLAY_CHANGES = (
        {"op": "BEGIN", "tx_id": 7, "lsn": 101},
        {"op": "INSERT", "tx_id": 7, "lsn": 102, "row": {"id": 1, "value": "a"}},
        {"op": "INSERT", "tx_id": 7, "lsn": 103, "row": {"id": 2, "value": "b"}},
        {"op": "COMMIT", "tx_id": 7, "lsn": 104},
        {"op": "BEGIN", "tx_id": 8, "lsn": 105},
        {"op": "INSERT", "tx_id": 8, "lsn": 106, "row": {"id": 3, "value": "c"}},
        {"op": "COMMIT", "tx_id": 8, "lsn": 107},
    )

    def _stale_schema_node_delete_reader(self):
        """Build a delete reader whose only boundary is a schema node from a
        *previous log incarnation* -- the production failure: a node recorded at
        uniqid 22 while the source's reinitialized log had reached only uniqid 10."""

        pipeline_id = "94368468-bc2d-4797-868d-0cb9e19a5610"
        first_scope = f"{pipeline_id}_@_11111111-1111-4111-8111-111111111111"
        second_scope = f"{pipeline_id}_@_22222222-2222-4222-8222-222222222222"
        bridge = FakeBridge()
        # Publish the schema node at uniqid 22 of the *pre-reset* log.
        bridge.now = 22 << 32
        bridge.minimum = 20 << 32
        upsert = self.connector(bridge)
        upsert.set_registration_scope(first_scope)
        _, checkpoint = upsert.read_table("app.orders", {}, {})
        resumed = self.connector(bridge)
        resumed.set_registration_scope(second_scope)
        carried = dict(checkpoint)
        carried["pipeline_scope"] = first_scope
        list(resumed.read_table("app.orders", carried, {})[0])

        # The source's log is reinitialized: it has reached only uniqid 10 while the
        # durable schema node still names uniqid 22, i.e. a boundary ahead of the
        # server's current position -- unreachable, and not merely aged out.
        reset = FakeBridge()
        reset.now = 10 << 32
        reset.minimum = 3 << 32
        delete_connector = self.connector(reset)
        delete_connector.set_registration_scope(second_scope)
        return delete_connector, reset

    def _bootstrap_delete_reader(self, connector, table="app.orders", options=None):
        """Drive a delete reader's bootstrap until it yields a boundary or gives up.

        The scope-independent schema-node fallback is deliberately deferred: a reader
        with no offset prefers *this* update's scoped record for
        _SCHEMA_NODE_FALLBACK_RETRIES reads, because a bootstrap with no offset is
        exactly what a full refresh produces and the schema node may carry a boundary
        from a previous log incarnation. Tests that exercise the fallback therefore have
        to spend those retries first.

        Returns the final ``(rows, offset)``.
        """

        offset: dict = {}
        rows: object = iter(())
        # Reads 1..N spend the deferral (each returns count=1..N), and the read that
        # *observes* count==N is the first eligible to use the fallback -- so N+2 reads
        # are needed in the worst case, not N+1.
        for _ in range(informix_module._SCHEMA_NODE_FALLBACK_RETRIES + 2):
            rows, offset = connector.read_table_deletes(table, offset, options or {})
            if offset.get("phase") is not None:
                break
        return rows, offset

    class _PollBridge(FakeBridge):
        """A FakeBridge whose CDC poll depends on where it starts, as Informix's log
        reader does on a busy log: a poll scans from its start and goes idle a fixed
        distance on, so re-polling from the same LSN goes idle at the same place.
        ``polls`` maps a start LSN to what a poll from there (or any later start below
        the next key) returns."""

        def __init__(self, polls):
            super().__init__()
            self.polls = dict(polls)

        def read_changes(self, tables, start_lsn, timeout_seconds, max_records):
            self.change_reads.append((tables, start_lsn))
            key = max(lsn for lsn in self.polls if lsn <= start_lsn)
            return list(self.polls[key])

    @staticmethod
    def _tx(tx_id, begin, row, commit, op="INSERT"):
        return [
            {"op": "BEGIN", "tx_id": tx_id, "lsn": begin},
            {"op": op, "tx_id": tx_id, "lsn": begin + 1, "row": row},
            {"op": "COMMIT", "tx_id": tx_id, "lsn": commit},
        ]

    def _checkpoint_then_add_a_column(self, bridge, options):
        _, checkpoint = self.connector(bridge).read_table("app.orders", {}, options)
        bridge.tables[0]["columns"].append(
            {"name": "added", "type_name": "INTEGER", "nullable": True}
        )
        bridge.now = 120
        bridge.changes = [{"op": "TIMEOUT", "lsn": 120}]
        return checkpoint

    def _floor_updates(self, bridge):
        # Readers of one pipeline's updates by number, each update a "continue" one unless
        # said otherwise.
        pipeline = uuid.UUID(int=21)

        def reader(update, request="continue"):
            connector = self.connector(bridge)
            connector.set_registration_scope(f"{pipeline}_@_{uuid.UUID(int=update)}")
            connector.set_update_request(request)
            return connector

        return reader

    def _own_start_sent_back(self, bridge, reader, later_start):
        # A delete reader on update 3's own start, at 120, with no floor; update 4's upsert
        # reader publishes its start at ``later_start``.
        bridge.now = 120
        _, seeded = reader(3, "full_refresh").read_table_deletes("app.orders", {}, {})
        table = Table.parse(_table(), "demo")
        upsert = reader(4)
        upsert._publish_upsert_channel_start(
            table, later_start, seeded["schema_id"], _schema_fingerprint(table),
            upsert._pipeline_scope(),
        )
        return table, seeded

    def _drop_upsert_start(self, connector, table, update):
        # What a later update's cleanup of update ``update``'s records does to its start.
        records = self._lakebase.database.records
        key = connector._immutable_namespace(
            table, "channel-starts", f"{uuid.UUID(int=21)}_@_{uuid.UUID(int=update)}", "upsert"
        )
        self.assertIsNotNone(records.pop((connector._lakebase_state_namespace(), key), None))

    def _floor(self, connector):
        table = Table.parse(_table(), "demo")
        return connector._read_immutable_head(
            connector._immutable_namespace(
                table, "delete-floor", connector._pipeline_id(connector._pipeline_scope())
            )
        )

    def _first_floor_read_stale(self, connector, stale):
        # The floor as read before a snapshot published its floor, then its start.
        real, floors = connector._read_immutable_head, []

        def read(namespace):
            if "/delete-floor/" in namespace and not floors:
                floors.append(namespace)
                return stale
            return real(namespace)

        return mock.patch.object(connector, "_read_immutable_head", side_effect=read)


class _CatalogTransport:
    """Answers the bridge's catalog queries from per-table catalog facts, as Informix would:
    ``tables`` maps (owner, name) to {tabid, version, columns: [(name, coltype, colno)],
    pk: [colno, ...], unique: [(idxname, [colno, ...])]}."""

    def __init__(self, tables):
        self.tables = tables
        self.statements = []

    def _matching(self, sql, parameters):
        values = list(parameters)
        if "t.owner = ?" in sql or "t.owner=?" in sql:
            return [(key, facts) for key, facts in self.tables.items() if key == tuple(values)]
        return [(key, facts) for key, facts in self.tables.items() if key[1] in values]

    @staticmethod
    def _parts(colnos):
        return {
            f"part{index + 1}": (colnos[index] if index < len(colnos) else 0) for index in range(16)
        }

    def execute(self, sql, parameters=(), max_result_bytes=None):
        self.statements.append(sql)
        if "SELECT tabid, owner, tabname, version" in sql:
            return [
                {
                    "tabid": facts["tabid"],
                    "owner": owner + "  ",
                    "tabname": name,
                    "version": facts["version"],
                }
                for (owner, name), facts in self.tables.items()
                if facts["tabid"] in parameters
            ]
        rows = []
        for (owner, name), facts in self._matching(sql, parameters):
            where = {"owner": owner, "tabname": name}
            if "syscolumns" in sql:
                # Without an ORDER BY the rows come in no particular order.
                columns = facts["columns"] if "ORDER BY" in sql else reversed(facts["columns"])
                rows += [
                    {
                        "colname": column,
                        "coltype": coltype,
                        "collength": 4,
                        "colno": colno,
                        "tabid": facts["tabid"],
                        "extended_id": 0,
                        "extended_name": None,
                        "extended_owner": None,
                        **where,
                    }
                    for column, coltype, colno in columns
                ]
            elif "constrtype" in sql and facts.get("pk"):
                rows.append({**self._parts(facts["pk"]), **where})
            elif "idxtype='U'" in sql:
                rows += [
                    {"idxname": index, **self._parts(colnos), **where}
                    for index, colnos in facts.get("unique", [])
                ]
        return rows


class _CatalogBridge:
    """A shard bridge with batched catalog reads that records each one. ``versions`` holds
    systables.version per table ID; ``tables`` the described tables by owner.name."""

    def __init__(self, *tables):
        self.tables = {f"{t['owner']}.{t['name']}": t for t in tables}
        self.versions = {int(t["incarnation"]): 1 for t in tables}
        self.calls = []

    def table_versions(self, tabids):
        self.calls.append(("versions", tuple(sorted(tabids))))
        return {
            int(t["incarnation"]): (t["owner"], t["name"], self.versions[int(t["incarnation"])])
            for t in self.tables.values()
            if int(t["incarnation"]) in tabids
        }

    def get_tables(self, identities):
        self.calls.append(("describe", tuple(identities)))
        return {
            identity: json.loads(json.dumps(self.tables[identity.split(".", 1)[1]]))
            for identity in identities
            if identity.split(".", 1)[1] in self.tables
        }


def _catalog_table(name, tabid):
    return {**_table(name=name), "incarnation": str(tabid)}


class _MountFilesApi:
    """A Files REST client serving the mount's bytes, as the staging transport would. A
    ranged read of an empty file is refused (416), as object storage refuses it."""

    _host = "https://ws"
    rejected = False

    class _credential:
        @staticmethod
        def bearer():
            return "dapi-batch-token"

    def keep_fresh(self):
        pass

    def get(self, path):
        if not os.path.exists(path):
            raise informix_module.WorkspaceHttpError(f"{path} missing", 404)
        with open(path, "rb") as handle:
            return handle.read()

    def get_range(self, path, start, end):
        if not os.path.getsize(path):
            raise informix_module.WorkspaceHttpError(f"{path}: range not satisfiable", 416)
        with open(path, "rb") as handle:
            handle.seek(start)
            return handle.read(end - start)


def _wide_table(primary_keys=("id",)):
    raw = _table(primary_keys=primary_keys)
    raw["columns"].append({"name": "extra", "type_name": "INTEGER", "nullable": True})
    return raw


def _project(row, columns):
    return {name: row[name] for name in columns if name in row}


class _ProjectingBridge(FakeBridge):
    """A FakeBridge whose snapshots and CDC images carry only the requested columns, as
    Informix's do, so a column selection shows in what the connector emits."""

    def __init__(self):
        super().__init__()
        self.tables = [_wide_table()]
        self.rows = [{"id": 1, "value": "a", "extra": 7}, {"id": 2, "value": "b", "extra": 8}]
        self.snapshot_columns = []

    def consistent_snapshot(self, identity, columns, *args, **kwargs):
        self.snapshot_columns.append(tuple(columns))
        consumer = kwargs.get("page_consumer")
        if consumer is not None:
            kwargs["page_consumer"] = lambda lsn, index, rows: consumer(
                lsn, index, [_project(row, columns) for row in rows]
            )
        lsn, rows = super().consistent_snapshot(identity, columns, *args, **kwargs)
        return lsn, [_project(row, columns) for row in rows]

    def read_changes(self, tables, start_lsn, timeout_seconds, max_records):
        records = super().read_changes(tables, start_lsn, timeout_seconds, max_records)
        captured = tables[0]["columns"] if tables else []
        return [
            dict(record, row=_project(record["row"], captured))
            if isinstance(record.get("row"), dict)
            else record
            for record in records
        ]


class _TableOptionTestCase(unittest.TestCase):
    def setUp(self):
        self._shared_state = tempfile.TemporaryDirectory()
        self._lakebase = _OfflineLakebase().install(self)

    def tearDown(self):
        self._shared_state.cleanup()

    def connector(self, bridge, **extra):
        connector = InformixLakeflowConnect(
            {
                "database": "demo",
                "snapshot.staging.location": self._shared_state.name,
                "lakebase.password": "test-state-password",
                "snapshot.mode": "initial",
                "stream.partitioned": "false",
                **extra,
            }
        )
        connector.set_registration_scope(hashlib.sha256(b"test-pipeline").hexdigest()[:32])
        connector._bridge_instance = bridge
        return _drain_snapshots_inline(_read_cdc_directly(connector))

    def stream(self, bridge, options):
        """Snapshot app.orders and return the connector with its stream checkpoint."""
        connector = self.connector(bridge)
        rows, checkpoint = connector.read_table("app.orders", {}, dict(options))
        list(rows)
        return connector, checkpoint

    @staticmethod
    def committed(*records, tx_id=7, lsn=121):
        """``(op, row)`` records as one committed transaction, LSNs numbered from ``lsn``."""
        out = [{"op": "BEGIN", "tx_id": tx_id, "lsn": lsn}]
        for offset, (op, row) in enumerate(records, start=1):
            out.append({"op": op, "tx_id": tx_id, "lsn": lsn + offset, "row": row})
        out.append({"op": "COMMIT", "tx_id": tx_id, "lsn": lsn + len(records) + 1})
        return out

    def changes(self, connector, bridge, checkpoint, options, *records):
        """Feed one transaction and return ``(upserts, deletes)`` as (id, op) pairs."""
        bridge.now = 200
        bridge.changes = self.committed(*records)
        upserts, _ = connector.read_table("app.orders", checkpoint, dict(options))
        deletes, _ = connector.read_table_deletes("app.orders", checkpoint, dict(options))
        return (
            [(row["id"], row["_informix_op"]) for row in upserts],
            [(row["id"], row["_informix_op"]) for row in deletes],
        )


def _unsupported_bridge(type_name="BLOB", **column):
    """A _ProjectingBridge whose ``extra`` column has a type the connector can't read."""
    bridge = _ProjectingBridge()
    bridge.tables[0]["columns"][2] = {
        "name": "extra",
        "type_name": type_name,
        "nullable": True,
        "cdc_supported": False,
        **column,
    }
    return bridge


__all__ = [
    "CURSOR",
    "Column",
    "CommittedTransaction",
    "ConnectionCapacityUnavailable",
    "FakeBridge",
    "FakeCdcTransport",
    "InformixError",
    "InformixLakeflowConnect",
    "LakeflowContractCase",
    "LogRetentionError",
    "PurePythonInformixBridge",
    "RecordParser",
    "SharedStateAccessUnavailable",
    "SqliProtocolError",
    "SqliSessionRejected",
    "SqliTransportError",
    "Table",
    "TransactionBuffer",
    "UnsupportedChangeError",
    "_BlockImport",
    "_CatalogBridge",
    "_CatalogTransport",
    "_CopySource",
    "_DEFAULT_MAX_RECORDS_PER_BATCH",
    "_DEFAULT_SNAPSHOT_PAGE_SIZE",
    "_IndexScanSource",
    "_KeyedIndexScanSource",
    "_KeylessIndexBridge",
    "_LaggingIndexScanSource",
    "_MountFilesApi",
    "_OFFSET_VERSION",
    "_OfflineLakebase",
    "_OwnKeyIndexScanSource",
    "_ProjectingBridge",
    "_ScriptedEndSource",
    "_SharedCdcShard",
    "_SharedCdcSnapshot",
    "_SnapshotDrainPool",
    "_TableOptionTestCase",
    "_bridge_config",
    "_capture_descriptor",
    "_catalog_column",
    "_catalog_table",
    "_committed_transactions",
    "_drain_snapshots_inline",
    "_framework_value",
    "_incremental_reader_offset",
    "_informix_available_now_base",
    "_no_shared_cdc_view",
    "_no_warnings_from_this_thread",
    "_project",
    "_read_cdc_directly",
    "_recover",
    "_schema_fingerprint",
    "_schema_state",
    "_sleeps_of_this_thread",
    "_snapshot_drain_worker_stand_in",
    "_sortable_lsn",
    "_spark_type",
    "_spill_poll",
    "_stream_offset",
    "_table",
    "_track_cleanup_pools",
    "_unsupported_bridge",
    "_validated_offset",
    "_wide_table",
    "informix_module",
    "informix_modules",
]
