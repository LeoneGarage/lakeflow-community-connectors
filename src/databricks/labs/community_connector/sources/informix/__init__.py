"""Informix source connector."""

import copyreg
import logging

from databricks.labs.community_connector.sources.informix.informix import (
    InformixLakeflowConnect,
)
from databricks.labs.community_connector.sources.informix.informix_options import (
    _m,
)
from databricks.labs.community_connector.sources.informix.informix_registration import (
    _INFORMIX_REGISTRATION_CONTEXT,
    _driver_registration,
    _install_registration,
    _redacted_partitions,
    _replay_reader_range,
    _without_credentials,
)
from databricks.labs.community_connector.sparkpds import LakeflowSource
from databricks.labs.community_connector.sparkpds.lakeflow_datasource import (
    TABLE_NAME,
    LakeflowPartitionedStreamReader,
    LakeflowStreamReader,
)


def _take_up_registration(reader) -> None:
    # What the merged single file does to the framework's readers as it defines them:
    # each reader's connector takes the registration's scope and what the update was
    # started for.
    scope = _INFORMIX_REGISTRATION_CONTEXT["scope"]
    if scope is None:
        return
    reader.lakeflow_connect.set_registration_scope(scope)
    reader.lakeflow_connect.set_update_request(
        _INFORMIX_REGISTRATION_CONTEXT["request"], _INFORMIX_REGISTRATION_CONTEXT.get("reset_at")
    )
    role = "delete" if reader.lakeflow_connect._is_delete_flow() else "upsert"
    # 10: Informix CDC reader initialized: scope={} table={} role={}
    table = reader.options.get(TABLE_NAME, "<unknown>")
    logging.getLogger(__name__).info(_m(10, scope, table, role))


# PySpark's DataSource API requires camelCase method names.
# pylint: disable=invalid-name
class InformixStreamReader(LakeflowStreamReader):
    """The framework's simple stream reader with the connector's hooks: a triggered run
    is told to the connector, and a replay stops at the end Spark logged for it."""

    def __init__(self, options, schema, lakeflow_connect):
        super().__init__(options, schema, lakeflow_connect)
        _take_up_registration(self)

    def prepareForTriggerAvailableNow(self) -> None:
        self.lakeflow_connect.prepare_for_trigger_available_now()

    def readBetweenOffsets(self, start: dict, end: dict):
        # The framework's replay is an unbounded read whose end is thrown away, while
        # Spark commits its own: a fresh read that stops sooner would drop what lies
        # between. A staged snapshot's first batch is served from its stage, as in the
        # merged file (_replay_reader_range).
        return _replay_reader_range(self, start, end)


class InformixPartitionedStreamReader(LakeflowPartitionedStreamReader):
    """The framework's partitioned stream reader with the connector's hooks. Its replay
    goes through get_partitions(start, end), which the connector bounds itself."""

    def __init__(self, options, schema, lakeflow_connect):
        super().__init__(options, schema, lakeflow_connect)
        _take_up_registration(self)

    def prepareForTriggerAvailableNow(self) -> None:
        self.lakeflow_connect.prepare_for_trigger_available_now()

    def __getstate__(self):
        # Pickled only into the read function its executors run (PySpark's
        # plan_data_source_read), which reads partition descriptors: without the
        # credentials (see InformixDataSource.streamReader).
        state = self.__dict__.copy()
        state["options"] = _without_credentials(self.options)
        state["table_options"] = _without_credentials(self.table_options)
        return state

    def partitions(self, start, end):
        # A .unl split's descriptor carries the staging bearer token: printed, it shows it
        # redacted (_RedactedPartition).
        return _redacted_partitions(super().partitions(start, end))


class _InformixSourceType(type(LakeflowSource)):
    """The type of InformixDataSource, so that pickling the class can be told from
    pickling any other (see _pickled_source)."""


class InformixDataSource(LakeflowSource, metaclass=_InformixSourceType):
    """The connector as a Spark data source, registered by class from the installed
    package: ``spark.dataSource.register(InformixDataSource)``.

    Spark pickles a class from a package by name, and every process that uses it imports
    the connector afresh. Only the driver can tell which pipeline and update this is and
    hold workspace credentials, so pickling the class there gathers them and sends them
    along; unpickling it installs them (see _pickled_source). A partitioned reader's
    executors are sent neither them nor the connection's credentials (see streamReader).
    """

    _lakeflow_connect_cls = InformixLakeflowConnect
    # Override the Spark format name with the source name once this no
    # longer relies on UC connection-option injection. Kept as the default
    # "lakeflow_connect" for now so existing pipelines keep working.
    # _format_name = "informix"

    def streamReader(self, schema):
        if self.lakeflow_connect.is_partitioned(self.options[TABLE_NAME]):
            # Pickled from now on, this source and its connector go only to the reader's
            # executors: the plan worker pickles them into the read function they run, and
            # no other process pickles a source after asking it for this reader. They read
            # partition descriptors -- staged pages, embedded rows, .unl splits with their
            # own files-scoped token -- and connect to neither Informix nor Lakebase, so
            # the registration, which brings the driver's workspace token, and the
            # credentials stay here (see __reduce_ex__).
            self._partition_reads_only = True
            self.lakeflow_connect._partition_reads_only = True
            return InformixPartitionedStreamReader(self.options, schema, self.lakeflow_connect)
        # Not partitioned: the base raises, and Spark asks for the simple reader.
        return super(LakeflowSource, self).streamReader(schema)

    def simpleStreamReader(self, schema):
        # Not marked as streamReader marks a partitioned reader's source: a simple reader's
        # executor replays a batch Spark has no prefetched rows for with a full read.
        return InformixStreamReader(self.options, schema, self.lakeflow_connect)

    def __reduce_ex__(self, protocol):
        if not self.__dict__.get("_partition_reads_only"):
            return super().__reduce_ex__(protocol)
        # For a partitioned reader's executors (see streamReader): by a function of this
        # module, not by the class, whose pickle brings the registration (_pickled_source).
        return _partition_reading_source, (
            _without_credentials(self.options),
            self.lakeflow_connect,
        )


def _active_spark_session():
    try:
        from pyspark.sql import SparkSession  # noqa: PLC0415

        # getActiveSession is the calling thread's own; active() falls back to the
        # process's session, and raises where there is none (a worker).
        return SparkSession.getActiveSession() or SparkSession.active()
    except Exception:  # pylint: disable=broad-except
        return None


def _partition_reading_source(options, lakeflow_connect):
    # A partitioned reader's source as its executors get it (see __reduce_ex__).
    source = InformixDataSource.__new__(InformixDataSource)
    source.options, source.lakeflow_connect = options, lakeflow_connect
    source._partition_reads_only = True
    return source


def _restored_source(state):
    _install_registration(state)
    return InformixDataSource


def _pickled_source(cls):
    # Called when Spark pickles the class: on the driver at registration, where the
    # session and the credentials are, and in any process that passes the class on. A
    # subclass defined elsewhere is pickled by its name, as any class is.
    if cls is not InformixDataSource:
        return cls.__qualname__
    session = _active_spark_session()
    return _restored_source, (_driver_registration(session, fresh=session is not None),)


# Through copyreg, not a __reduce_ex__ on _InformixSourceType: pickle saves a class by its
# name without asking the class's type, and consults only a reducer in the dispatch table
# first -- the C and pure-Python picklers and PySpark's cloudpickle alike. The table gains
# this one private type, so no other type pickles differently.
copyreg.pickle(_InformixSourceType, _pickled_source)


__all__ = [
    "InformixLakeflowConnect",
    "InformixDataSource",
    "InformixStreamReader",
    "InformixPartitionedStreamReader",
]
