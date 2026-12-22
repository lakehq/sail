# SPDX-License-Identifier: Apache-2.0

"""
Tests for Python DataSource integration.

These tests verify the Python DataSource API works correctly with Sail,
including both Arrow RecordBatch and tuple-based paths.
"""

import json
import os
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from uuid import uuid4

import pyarrow as pa
import pytest

from pysail.testing.spark.session import spark_session_factory
from pysail.testing.spark.utils.common import pyspark_version
from pysail.testing.spark.utils.sql import escape_sql_string_literal

pytestmark = pytest.mark.spark(version=">=4.1", reason="Uses Python DataSource filter pushdown")


def _read_test_state(path: str | Path) -> dict[str, Any]:
    path = Path(path)
    if not path.exists():
        return {}
    text = path.read_text(encoding="utf-8")
    return json.loads(text) if text else {}


def _update_test_state(path: str, **updates: Any) -> None:
    state = _read_test_state(path)
    state.update(updates)
    Path(path).write_text(json.dumps(state, default=str), encoding="utf-8")


# ============================================================================
# RangeDataSource - Example datasource that generates sequential integers
# ============================================================================


def test_python_range_datasource_api():
    """Test RangeDataSource API without server."""
    from pysail.testing._dev.spark.datasource import RangeDataSource

    # Test with default PyArrow schema
    ds = RangeDataSource(options={"start": "0", "end": "10", "numPartitions": "2"})
    assert ds.name() == "range"
    schema = ds.schema()
    assert isinstance(schema, pa.Schema)
    assert schema.names == ["id"]

    # Test with DDL string schema
    ds_ddl = RangeDataSource(options={"start": "0", "end": "10", "use_ddl_schema": "true"})
    schema_ddl = ds_ddl.schema()
    assert isinstance(schema_ddl, str)
    assert schema_ddl == "id BIGINT"

    reader = ds.reader(schema)
    partitions = reader.partitions()
    assert len(partitions) == 2

    # Read from first partition
    rows = list(reader.read(partitions[0]))
    assert len(rows) > 0


# ============================================================================
# Python DataSource integration tests
# ============================================================================


def test_python_arrow_datasource(spark):
    """Test zero-copy Arrow RecordBatch path."""
    import pyarrow as pa
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

    class ArrowRangeDataSource(DataSource):
        """DataSource yielding Arrow RecordBatches (zero-copy path)."""

        @classmethod
        def name(cls) -> str:
            return "arrow_range_test"

        def schema(self):
            return pa.schema(
                [
                    ("id", pa.int64()),
                    ("value", pa.float64()),
                ]
            )

        def reader(self, schema):  # noqa: ARG002
            return ArrowRangeReader()

    class ArrowRangeReader(DataSourceReader):
        """Reader that yields Arrow RecordBatches."""

        def partitions(self):
            return [InputPartition(0)]

        def read(self, partition):  # noqa: ARG002
            ids = list(range(100))
            values = [float(i) * 1.5 for i in ids]
            batch = pa.RecordBatch.from_pydict(
                {"id": ids, "value": values}, schema=pa.schema([("id", pa.int64()), ("value", pa.float64())])
            )
            yield batch

    # Register and read
    spark.dataSource.register(ArrowRangeDataSource)
    df = spark.read.format("arrow_range_test").load()

    rows = df.collect()
    assert len(rows) == 100
    assert rows[0].id == 0
    assert rows[0].value == 0.0

    # Test filter query (filter is applied post-read by DataFusion in MVP)
    filtered = df.filter("value > 50.0").collect()
    # ids 34+ have value > 50 (34 * 1.5 = 51)
    assert len(filtered) == 66  # ids 34-99 have value > 50


def test_python_tuple_datasource(spark):
    """Test row-based tuple fallback path with data integrity verification."""
    import pyarrow as pa
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

    class TupleDataSource(DataSource):
        """DataSource yielding tuples (row-based fallback path)."""

        @classmethod
        def name(cls) -> str:
            return "tuple_range_test"

        def schema(self):
            return pa.schema(
                [
                    ("id", pa.int64()),
                    ("square", pa.int64()),
                ]
            )

        def reader(self, schema):  # noqa: ARG002
            return TupleReader()

    class TupleReader(DataSourceReader):
        """Reader that yields many tuples to test batching."""

        def partitions(self):
            return [InputPartition(0)]

        def read(self, partition):  # noqa: ARG002
            # Yield 1000 tuples to test batching behavior
            for i in range(1000):
                yield (i, i * i)

    spark.dataSource.register(TupleDataSource)
    df = spark.read.format("tuple_range_test").load()

    rows = df.collect()
    assert len(rows) == 1000

    # Verify data integrity: check that squares are correct
    # Find row with id=100, should have square=10000
    sample = df.filter("id = 100").collect()
    assert len(sample) == 1
    assert sample[0].square == 10000  # 100² = 10000


def test_python_multi_partition(spark):
    """Test parallel partition reading."""
    import pyarrow as pa
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

    class MultiPartitionDataSource(DataSource):
        """DataSource with multiple partitions."""

        @classmethod
        def name(cls) -> str:
            return "multi_partition_test"

        def schema(self):
            return pa.schema(
                [
                    ("partition_id", pa.int32()),
                    ("row_id", pa.int32()),
                ]
            )

        def reader(self, schema):  # noqa: ARG002
            return MultiPartitionReader()

    class MultiPartitionReader(DataSourceReader):
        """Reader with 4 partitions."""

        def partitions(self):
            return [InputPartition(i) for i in range(4)]

        def read(self, partition):
            partition_ids = [partition.value] * 25
            row_ids = list(range(25))
            batch = pa.RecordBatch.from_pydict(
                {"partition_id": partition_ids, "row_id": row_ids},
                schema=pa.schema([("partition_id", pa.int32()), ("row_id", pa.int32())]),
            )
            yield batch

    spark.dataSource.register(MultiPartitionDataSource)
    df = spark.read.format("multi_partition_test").load()

    rows = df.collect()
    # 4 partitions * 25 rows each = 100 total
    assert len(rows) == 100


def test_python_partition_failure(spark):
    """Test that partition failure errors include partition context."""
    import pyarrow as pa
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

    class FailingPartitionDataSource(DataSource):
        """DataSource where partition 2 fails."""

        @classmethod
        def name(cls) -> str:
            return "failing_partition_test"

        def schema(self):
            return pa.schema([("id", pa.int32())])

        def reader(self, schema):  # noqa: ARG002
            return FailingPartitionReader()

    class FailingPartitionReader(DataSourceReader):
        def partitions(self):
            return [InputPartition(i) for i in range(4)]

        def read(self, partition):
            pid = partition.value
            if pid == 2:
                msg = f"Deliberate failure in partition {pid}!"
                raise ValueError(msg)

            schema = pa.schema([("id", pa.int32())])
            batch = pa.RecordBatch.from_pydict({"id": [pid]}, schema=schema)
            yield batch

    spark.dataSource.register(FailingPartitionDataSource)
    df = spark.read.format("failing_partition_test").load()

    with pytest.raises(Exception, match=r"[Dd]eliberate failure"):
        df.collect()


def test_python_empty_partitions(spark):
    """Test that zero partitions returns empty DataFrame without crashing."""
    import pyarrow as pa
    from pyspark.sql.datasource import DataSource, DataSourceReader

    class EmptyPartitionsDataSource(DataSource):
        """DataSource that returns zero partitions."""

        @classmethod
        def name(cls) -> str:
            return "empty_partitions_test"

        def schema(self):
            return pa.schema(
                [
                    ("id", pa.int32()),
                    ("name", pa.string()),
                ]
            )

        def reader(self, schema):  # noqa: ARG002
            return EmptyPartitionsReader()

    class EmptyPartitionsReader(DataSourceReader):
        def partitions(self):
            return []  # No partitions

        def read(self, partition):  # noqa: ARG002
            msg = "read() should not be called with 0 partitions!"
            raise RuntimeError(msg)

    spark.dataSource.register(EmptyPartitionsDataSource)
    df = spark.read.format("empty_partitions_test").load()

    rows = df.collect()
    assert len(rows) == 0


def test_python_default_single_partition(spark):
    """Test that missing partitions() defaults to a single partition."""
    import pyarrow as pa
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

    class DefaultPartitionDataSource(DataSource):
        """DataSource that relies on the default partitions()."""

        @classmethod
        def name(cls) -> str:
            return "default_partition_test"

        def schema(self):
            return pa.schema([("id", pa.int32())])

        def reader(self, schema):  # noqa: ARG002
            return DefaultPartitionReader()

    class DefaultPartitionReader(DataSourceReader):
        def read(self, partition):
            if pyspark_version() >= (4, 2):
                is_default_partition = isinstance(partition, InputPartition) and partition.value is None
            else:
                is_default_partition = partition is None
            if not is_default_partition:
                msg = f"Expected default partition, got {partition!r}"
                raise ValueError(msg)
            batch = pa.RecordBatch.from_pydict({"id": [1, 2, 3]}, schema=pa.schema([("id", pa.int32())]))
            yield batch

    spark.dataSource.register(DefaultPartitionDataSource)
    df = spark.read.format("default_partition_test").load()

    rows = df.collect()
    assert [row.id for row in rows] == [1, 2, 3]


def test_python_schema_mismatch(spark):
    """Test that schema mismatch between declared and returned schema is handled."""
    import pyarrow as pa
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

    class SchemaMismatchDataSource(DataSource):
        """DataSource that declares one schema but returns another."""

        @classmethod
        def name(cls) -> str:
            return "schema_mismatch_test"

        def schema(self):
            # Declare schema with int32 id
            return pa.schema(
                [
                    ("id", pa.int32()),
                    ("name", pa.string()),
                ]
            )

        def reader(self, schema):  # noqa: ARG002
            return SchemaMismatchReader()

    class SchemaMismatchReader(DataSourceReader):
        def partitions(self):
            return [InputPartition(0)]

        def read(self, partition):  # noqa: ARG002
            # Return batch with int64 id instead of int32 - schema mismatch!
            wrong_schema = pa.schema(
                [
                    ("id", pa.int64()),  # Wrong type!
                    ("name", pa.string()),
                ]
            )
            batch = pa.RecordBatch.from_pydict(
                {
                    "id": [1, 2, 3],
                    "name": ["a", "b", "c"],
                },
                schema=wrong_schema,
            )
            yield batch

    spark.dataSource.register(SchemaMismatchDataSource)
    df = spark.read.format("schema_mismatch_test").load()

    # Should either succeed with coercion or fail with schema error
    # The important thing is it doesn't crash unexpectedly
    try:
        rows = df.collect()
        # If it succeeds, verify data is present
        assert len(rows) == 3
    except Exception as e:  # noqa: BLE001
        # If it fails, error should mention schema/type issue
        error_msg = str(e).lower()
        assert "schema" in error_msg or "type" in error_msg or "mismatch" in error_msg


def test_python_exception_handling(spark):
    """Test that Python exceptions are properly propagated with traceback."""
    import pyarrow as pa
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

    class ExceptionDataSource(DataSource):
        """DataSource whose reader throws an exception."""

        @classmethod
        def name(cls) -> str:
            return "exception_test"

        def schema(self):
            return pa.schema(
                [
                    ("id", pa.int32()),
                    ("value", pa.string()),
                ]
            )

        def reader(self, schema):  # noqa: ARG002
            return ExceptionReader()

    class ExceptionReader(DataSourceReader):
        def partitions(self):
            return [InputPartition(0)]

        def read(self, partition):  # noqa: ARG002
            msg = "This is a deliberate test exception!"
            raise ValueError(msg)

    spark.dataSource.register(ExceptionDataSource)
    df = spark.read.format("exception_test").load()

    with pytest.raises(Exception, match=r"[Dd]eliberate test exception"):
        df.collect()


def test_python_session_isolation(remote: str):
    """Test that datasources registered in one session are not visible in another.

    This test creates two separate SparkSessions with unique session IDs
    and verifies that a datasource registered in Session A cannot be
    accessed from Session B.
    """
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

    class SessionIsolationDataSource(DataSource):
        """DataSource for testing session isolation."""

        @classmethod
        def name(cls) -> str:
            return "session_isolation_test"

        def schema(self):
            return pa.schema([("id", pa.int32()), ("msg", pa.string())])

        def reader(self, schema):  # noqa: ARG002
            return SessionIsolationReader()

    class SessionIsolationReader(DataSourceReader):
        def partitions(self):
            return [InputPartition(0)]

        def read(self, partition):  # noqa: ARG002
            batch = pa.RecordBatch.from_pydict(
                {
                    "id": [1, 2, 3],
                    "msg": ["hello", "from", "session_a"],
                },
                schema=pa.schema([("id", pa.int32()), ("msg", pa.string())]),
            )
            yield batch

    with spark_session_factory(remote) as sessions:
        # Session A: Register the datasource
        spark_a = sessions.create()
        spark_a.dataSource.register(SessionIsolationDataSource)

        # Verify Session A can read from it
        df_a = spark_a.read.format("session_isolation_test").load()
        rows_a = df_a.collect()
        assert len(rows_a) == 3

        # Session B: Create a completely independent session
        spark_b = sessions.create()

        # Session B should NOT be able to access the datasource from Session A
        # because datasources are registered per-session
        with pytest.raises(Exception, match=r"session_isolation_test|not found|unknown"):
            spark_b.read.format("session_isolation_test").load().collect()


@pytest.mark.spark(skip_if_jvm=True, reason="Starts a Sail server in a subprocess")
def test_python_datasource_backpressure_with_python_udf():
    """Test that a reader with a full output channel does not block a downstream Python UDF."""
    # The query runs in a subprocess since a reader that holds the GIL while waiting
    # for the channel would block all Python threads, including the pytest timeout.
    code = """
import runpy
import sys
from pysail.testing.spark.session import spark_connect_server, spark_session_factory
checks = runpy.run_path(sys.argv[1])
with spark_connect_server() as server, spark_session_factory(server.remote) as sessions:
    checks["_check_backpressure_with_python_udf"](sessions.create())
"""
    env = {**os.environ}
    env.pop("SPARK_REMOTE", None)
    result = subprocess.run(
        [sys.executable, "-c", code, __file__],
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def _check_backpressure_with_python_udf(spark):
    from pyspark.sql.datasource import DataSource, DataSourceReader

    num_batches = 1000

    class BackpressureDataSource(DataSource):
        @classmethod
        def name(cls):
            return "backpressure_test"

        def schema(self):
            return "id long"

        def reader(self, schema):  # noqa: ARG002
            return BackpressureReader()

    class BackpressureReader(DataSourceReader):
        def read(self, partition):  # noqa: ARG002
            for i in range(num_batches):
                yield pa.RecordBatch.from_pydict({"id": [i]})

    spark.dataSource.register(BackpressureDataSource)
    df = spark.read.format("backpressure_test").load()
    assert len(df.mapInArrow(lambda batches: batches, "id long").collect()) == num_batches


# ============================================================================
# Filter pushdown tests
# ============================================================================


def test_python_filter_pushdown_equality(spark):
    """Test that equality filters (WHERE id = X) are pushed to Python reader.

    Note: We verify pushFilters is called by checking that the reader
    actually applies the filter (returns only matching rows). Due to
    cloudpickle serialization, we can't track state across the boundary.
    """
    import pyarrow as pa
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

    class FilterApplyingDataSource(DataSource):
        """DataSource that applies pushed filters during read."""

        @classmethod
        def name(cls) -> str:
            return "filter_applying_test"

        def schema(self):
            return pa.schema(
                [
                    ("id", pa.int64()),
                    ("value", pa.string()),
                ]
            )

        def reader(self, schema):  # noqa: ARG002
            return FilterApplyingReader()

    class FilterApplyingReader(DataSourceReader):
        def __init__(self):
            self.accepted_filters = []

        def pushFilters(self, filters):  # noqa: N802
            """Accept EqualTo filters and track them."""
            for f in filters:
                filter_name = type(f).__name__
                if filter_name == "EqualTo":
                    self.accepted_filters.append(f)
                else:
                    yield f  # Reject non-equality filters

        def partitions(self):
            return [InputPartition(0)]

        def read(self, partition):  # noqa: ARG002
            # Full dataset
            all_data = {"id": [1, 2, 3, 4, 5], "value": ["a", "b", "c", "d", "e"]}

            # Apply accepted filters
            if self.accepted_filters:
                for f in self.accepted_filters:
                    # EqualTo filter has references to column tuple and value
                    # Access the filter value (it's stored as an attribute)
                    filter_val = getattr(f, "value", None)
                    if filter_val is not None:
                        # Filter rows where id matches
                        filtered_ids = []
                        filtered_values = []
                        for i, id_val in enumerate(all_data["id"]):
                            if id_val == filter_val:
                                filtered_ids.append(id_val)
                                filtered_values.append(all_data["value"][i])
                        all_data = {"id": filtered_ids, "value": filtered_values}

            batch = pa.RecordBatch.from_pydict(all_data, schema=pa.schema([("id", pa.int64()), ("value", pa.string())]))
            yield batch

    spark.dataSource.register(FilterApplyingDataSource)

    # Execute a query with a filter
    df = spark.read.format("filter_applying_test").load()

    # Query without filter should return all 5 rows
    all_rows = df.collect()
    assert len(all_rows) == 5, f"Expected 5 rows, got {len(all_rows)}"

    # Query WITH filter - if pushFilters works, Python reader applies it
    filtered_rows = df.filter("id = 3").collect()

    # Should get exactly 1 row
    assert len(filtered_rows) == 1, f"Expected 1 row, got {len(filtered_rows)}"
    assert filtered_rows[0].id == 3


def test_python_filter_pushdown_reader_without_push_filters(spark):
    """A reader that does not implement pushFilters must still filter correctly.

    `DataSourceReader.pushFilters` was added in PySpark 4.1, so on 4.0 no reader
    has one and calling it unconditionally fails every filtered scan. The reader
    below omits the method entirely to stand in for that, which also covers any
    duck-typed reader that is not a `DataSourceReader` subclass.

    Filters are reported to DataFusion as `Inexact`, so the predicate stays in
    the plan and is applied above the scan; the rows must come back filtered
    even though nothing was pushed.
    """
    import pyarrow as pa
    from pyspark.sql.datasource import DataSource, InputPartition

    table_schema = pa.schema([("id", pa.int64()), ("value", pa.string())])

    class NoPushFiltersReader:
        """Deliberately not a DataSourceReader, so it has no pushFilters."""

        def partitions(self):
            return [InputPartition(0)]

        def read(self, partition):  # noqa: ARG002
            yield pa.RecordBatch.from_pydict(
                {"id": [1, 2, 3, 4, 5], "value": ["a", "b", "c", "d", "e"]}, schema=table_schema
            )

    class NoPushFiltersDataSource(DataSource):
        @classmethod
        def name(cls) -> str:
            return "no_push_filters_test"

        def schema(self):
            return table_schema

        def reader(self, schema):  # noqa: ARG002
            return NoPushFiltersReader()

    assert not hasattr(NoPushFiltersReader, "pushFilters")

    spark.dataSource.register(NoPushFiltersDataSource)
    df = spark.read.format("no_push_filters_test").load()

    assert len(df.collect()) == 5

    filtered_rows = df.filter("id = 3").collect()
    assert len(filtered_rows) == 1
    assert filtered_rows[0].id == 3


def test_python_filter_pushdown_reader_with_non_callable_push_filters(spark):
    """A non-callable `pushFilters` attribute must not break a filtered scan.

    `hasattr` alone would report the attribute as present and then fail at the
    call site, reintroducing the very failure this guard prevents. Treat a
    non-callable the same as an absent one and filter above the scan.
    """
    import pyarrow as pa
    from pyspark.sql.datasource import DataSource, InputPartition

    table_schema = pa.schema([("id", pa.int64()), ("value", pa.string())])

    class NonCallablePushFiltersReader:
        # Present, but not a method — e.g. a stub someone left behind.
        pushFilters = None  # noqa: N815

        def partitions(self):
            return [InputPartition(0)]

        def read(self, partition):  # noqa: ARG002
            yield pa.RecordBatch.from_pydict(
                {"id": [1, 2, 3, 4, 5], "value": ["a", "b", "c", "d", "e"]}, schema=table_schema
            )

    class NonCallablePushFiltersDataSource(DataSource):
        @classmethod
        def name(cls) -> str:
            return "non_callable_push_filters_test"

        def schema(self):
            return table_schema

        def reader(self, schema):  # noqa: ARG002
            return NonCallablePushFiltersReader()

    assert hasattr(NonCallablePushFiltersReader, "pushFilters")
    assert not callable(NonCallablePushFiltersReader.pushFilters)

    spark.dataSource.register(NonCallablePushFiltersDataSource)
    df = spark.read.format("non_callable_push_filters_test").load()

    assert len(df.collect()) == 5

    filtered_rows = df.filter("id = 3").collect()
    assert len(filtered_rows) == 1
    assert filtered_rows[0].id == 3


def test_python_ddl_schema_fallback(spark):
    """Test that DDL string schema is correctly parsed and used."""
    from pysail.testing._dev.spark.datasource import RangeDataSource

    spark.dataSource.register(RangeDataSource)

    # This uses the option we added to RangeDataSource to force DDL schema return
    df = spark.read.format("range").option("use_ddl_schema", "true").option("end", "10").load()

    # Verify schema
    assert df.schema.fields[0].name == "id"
    # In Spark, BIGINT maps to LongType (int64)
    from pyspark.sql.types import LongType

    assert df.schema.fields[0].dataType == LongType()

    # Verify data read works
    rows = df.collect()
    assert len(rows) == 10
    # Sort by ID to ensure deterministic check
    rows.sort(key=lambda r: r.id)
    assert rows[0].id == 0


@pytest.mark.parametrize("struct_schema", [False, True])
def test_python_ddl_schema_complex_types(spark, struct_schema):
    from pyspark.sql import Row
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

    ddl = "payload STRUCT<values: ARRAY<INT> NOT NULL, labels: MAP<STRING, STRING>> NOT NULL"
    if struct_schema:
        ddl = f"STRUCT<{ddl}>"
    schema = pa.schema(
        [
            pa.field(
                "payload",
                pa.struct(
                    [
                        pa.field("values", pa.list_(pa.int32()), nullable=False),
                        pa.field("labels", pa.map_(pa.string(), pa.string())),
                    ]
                ),
                nullable=False,
            )
        ]
    )

    class ComplexDDLDataSource(DataSource):
        @classmethod
        def name(cls):
            return "complex_ddl_test"

        def schema(self):
            return ddl

        def reader(self, schema):  # noqa: ARG002
            return ComplexDDLReader()

    class ComplexDDLReader(DataSourceReader):
        def partitions(self):
            return [InputPartition(0)]

        def read(self, partition):  # noqa: ARG002
            yield pa.RecordBatch.from_pydict(
                {"payload": [{"values": [1, None], "labels": {"a": "b", "c": None}}]}, schema=schema
            )

    spark.dataSource.register(ComplexDDLDataSource)
    df = spark.read.format("complex_ddl_test").load()
    assert df.schema.simpleString() == "struct<payload:struct<values:array<int>,labels:map<string,string>>>"
    assert not df.schema["payload"].nullable
    assert not df.schema["payload"].dataType["values"].nullable
    assert df.collect() == [Row(payload=Row(values=[1, None], labels={"a": "b", "c": None}))]


@pytest.mark.parametrize(
    "row_format",
    [
        "datetime",
        pytest.param(
            "microseconds",
            marks=pytest.mark.spark(skip_if_jvm=True, reason="Sail accepts epoch microseconds in timestamp tuples"),
        ),
    ],
)
def test_python_ddl_schema_timestamp_types(spark, row_format):
    from datetime import datetime, timedelta, timezone

    from pyspark.sql import Row
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition
    from pyspark.sql.types import StructField, StructType, TimestampNTZType, TimestampType

    wall_time = datetime(2024, 1, 2, 3, 4, 5, 123456)  # noqa: DTZ001
    before_epoch = datetime(1969, 12, 31, 23, 59, 59, 999999)  # noqa: DTZ001
    expected = [
        Row(default_time=None, local_time=None, wall_time=None),
        Row(default_time=-1, local_time=-1, wall_time=before_epoch),
        Row(default_time=1704144845123456, local_time=1704144845123456, wall_time=wall_time),
    ]
    if row_format == "microseconds":
        epoch = datetime(1970, 1, 1)  # noqa: DTZ001
        rows = [
            (
                row.default_time,
                row.local_time,
                (row.wall_time - epoch) // timedelta(microseconds=1) if row.wall_time else None,
            )
            for row in expected
        ]
    else:
        offset_time = wall_time.replace(tzinfo=timezone(timedelta(hours=5, minutes=30)))
        before_epoch_utc = before_epoch.replace(tzinfo=timezone.utc)
        rows = [
            (None, None, None),
            (before_epoch_utc, before_epoch_utc, before_epoch),
            (offset_time, offset_time, wall_time),
        ]

    class TimestampDDLDataSource(DataSource):
        @classmethod
        def name(cls):
            return "timestamp_ddl_test"

        def schema(self):
            return "default_time TIMESTAMP, local_time TIMESTAMP_LTZ, wall_time TIMESTAMP_NTZ"

        def reader(self, schema):  # noqa: ARG002
            return TimestampDDLReader()

    class TimestampDDLReader(DataSourceReader):
        def partitions(self):
            return [InputPartition(0)]

        def read(self, partition):  # noqa: ARG002
            yield from rows

    spark.dataSource.register(TimestampDDLDataSource)
    df = spark.read.format("timestamp_ddl_test").load()
    assert df.schema == StructType(
        [
            StructField("default_time", TimestampType()),
            StructField("local_time", TimestampType()),
            StructField("wall_time", TimestampNTZType()),
        ]
    )
    # Compare instants independently of the client machine timezone used by collect().
    assert (
        df.selectExpr("unix_micros(default_time) AS default_time", "unix_micros(local_time) AS local_time", "wall_time")
        .orderBy("wall_time")
        .collect()
        == expected
    )


def test_python_datasource_options_are_case_insensitive(spark):
    from pysail.testing._dev.spark.datasource import RangeDataSource

    spark.dataSource.register(RangeDataSource)

    rows = spark.read.format("range").option("END", "2").load().collect()

    assert sorted(row.id for row in rows) == [0, 1]


def test_python_filter_pushdown_comparison(spark):
    """Test that comparison filters (>, <, >=, <=) work correctly.

    We verify that query results are correct when using comparison filters.
    DataFusion post-filters ensure correctness even if pushdown isn't applied.
    """
    import pyarrow as pa
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

    class SimpleRangeDataSource(DataSource):
        @classmethod
        def name(cls) -> str:
            return "simple_range_test"

        def schema(self):
            return pa.schema([("id", pa.int64())])

        def reader(self, schema):  # noqa: ARG002
            return SimpleRangeReader()

    class SimpleRangeReader(DataSourceReader):
        def pushFilters(self, filters):  # noqa: ARG002, N802
            # Accept all filters (don't actually apply - let DataFusion post-filter)
            return iter([])

        def partitions(self):
            return [InputPartition(0)]

        def read(self, partition):  # noqa: ARG002
            batch = pa.RecordBatch.from_pydict(
                {"id": list(range(10))},  # 0-9
                schema=pa.schema([("id", pa.int64())]),
            )
            yield batch

    spark.dataSource.register(SimpleRangeDataSource)
    df = spark.read.format("simple_range_test").load()

    # Test greater than
    rows = df.filter("id > 5").collect()
    assert len(rows) == 4, f"Expected 4 rows (6,7,8,9), got {len(rows)}"
    assert all(r.id > 5 for r in rows)


def test_python_filter_pushdown_rejection(spark):
    """Test that when reader rejects filters, DataFusion post-filters correctly."""
    import pyarrow as pa
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

    class RejectAllFiltersDataSource(DataSource):
        @classmethod
        def name(cls) -> str:
            return "reject_all_filters_test"

        def schema(self):
            return pa.schema([("id", pa.int64())])

        def reader(self, schema):  # noqa: ARG002
            return RejectAllFiltersReader()

    class RejectAllFiltersReader(DataSourceReader):
        def pushFilters(self, filters):  # noqa: N802
            # Reject all filters by yielding them back
            yield from filters

        def partitions(self):
            return [InputPartition(0)]

        def read(self, partition):  # noqa: ARG002
            batch = pa.RecordBatch.from_pydict({"id": [1, 2, 3, 4, 5]}, schema=pa.schema([("id", pa.int64())]))
            yield batch

    spark.dataSource.register(RejectAllFiltersDataSource)
    df = spark.read.format("reject_all_filters_test").load()

    # Even though reader rejects filters, query should still work
    # DataFusion will post-filter the results
    rows = df.filter("id = 3").collect()
    assert len(rows) == 1
    assert rows[0].id == 3


def test_python_filter_pushdown_complex_and(spark):
    """Test that complex AND filters are pushed to Python reader.

    Verifies that multiple filters combined with AND are sent as a list
    to pushFilters and can be tracked/applied by the reader.
    """
    import pyarrow as pa
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

    class FilterTrackingDataSource(DataSource):
        """DataSource that tracks pushed filters in the output."""

        @classmethod
        def name(cls) -> str:
            return "filter_tracking_and_test"

        def schema(self):
            return pa.schema(
                [
                    ("id", pa.int32()),
                    ("name", pa.string()),
                    ("value", pa.int32()),
                ]
            )

        def reader(self, schema):  # noqa: ARG002
            return FilterTrackingReader()

    class FilterTrackingReader(DataSourceReader):
        def __init__(self):
            self.pushed_filters = []

        def partitions(self):
            return [InputPartition(0)]

        def read(self, partition):  # noqa: ARG002
            # Encode pushed filters into the 'name' column so test can verify
            filters_str = str(self.pushed_filters)
            data = {
                "id": [1, 2, 3],
                "name": [filters_str, filters_str, filters_str],
                "value": [10, 20, 30],
            }
            schema = pa.schema(
                [
                    ("id", pa.int32()),
                    ("name", pa.string()),
                    ("value", pa.int32()),
                ]
            )
            batch = pa.RecordBatch.from_pydict(data, schema=schema)
            yield batch

        def pushFilters(self, filters):  # noqa: N802
            # Store string representations of pushed filters
            self.pushed_filters = [str(f) for f in filters]
            # Accept all filters (return empty to indicate all handled)
            return []

    spark.dataSource.register(FilterTrackingDataSource)

    # Query with complex AND filter
    df = spark.read.format("filter_tracking_and_test").load()
    filtered_df = df.filter("value > 15 AND id < 3")

    rows = filtered_df.collect()
    assert len(rows) > 0

    # The 'name' column contains the string representation of pushed filters
    pushed_filters_str = rows[0].name

    # Should see both GreaterThan and LessThan filters in the list
    assert "GreaterThan" in pushed_filters_str or "LessThan" in pushed_filters_str
    assert "value" in pushed_filters_str or "id" in pushed_filters_str


# ============================================================================
# Write Support Tests
# ============================================================================


def _create_writable_test_datasource():
    """Create a writable datasource class with per-test local commit state."""
    from pyspark.sql.datasource import (
        DataSource,
        DataSourceArrowWriter,
        DataSourceReader,
        DataSourceWriter,
        InputPartition,
    )

    datasource_name = f"writable_test_{uuid4().hex}"

    class InMemoryWriter(DataSourceWriter):
        """Row-based writer for testing."""

        def __init__(self, schema, overwrite, state_path):
            self.schema = schema
            self.overwrite = overwrite
            self.state_path = state_path
            self.data = []
            self.committed = False
            self.aborted = False
            self.commit_messages = []

        def write(self, iterator):
            """Write rows and return commit message."""
            for row in iterator:
                # Convert Row to dict for storage
                self.data.append(dict(row.asDict()))
            return {"partition_data": self.data, "count": len(self.data)}

        def commit(self, messages):
            """Commit the write."""
            self.committed = True
            self.commit_messages = messages
            _update_test_state(self.state_path, row_commit_messages=messages)

        def abort(self, messages):
            """Abort the write."""
            self.aborted = True
            self.commit_messages = messages

    class InMemoryArrowWriter(DataSourceArrowWriter):
        """Arrow-based writer for testing."""

        def __init__(self, schema, overwrite, state_path):
            self.schema = schema
            self.overwrite = overwrite
            self.state_path = state_path
            self.batches = []
            self.committed = False
            self.aborted = False
            self.commit_messages = []

        def write(self, iterator):
            """Write Arrow RecordBatches and return commit message."""
            batch_count = 0
            total_rows = 0
            for batch in iterator:
                self.batches.append(batch)
                batch_count += 1
                total_rows += batch.num_rows
            return {"batch_count": batch_count, "total_rows": total_rows}

        def commit(self, messages):
            """Commit the write."""
            self.committed = True
            self.commit_messages = messages
            _update_test_state(self.state_path, arrow_commit_messages=messages)

        def abort(self, messages):
            """Abort the write."""
            self.aborted = True
            self.commit_messages = messages

    class WritableDataSource(DataSource):
        """DataSource that supports both reading and writing."""

        def __init__(self, options):
            self.options = options
            self.writer_type = options.get("writer_type", "row")
            self.state_path = options["state_path"]

        @classmethod
        def name(cls):
            return datasource_name

        def schema(self):
            return "id INT, value STRING"

        def reader(self, schema):  # noqa: ARG002
            # Simple reader for testing
            class SimpleReader(DataSourceReader):
                def partitions(self):
                    return [InputPartition(0)]

                def read(self, partition):  # noqa: ARG002
                    data = {"id": [1, 2, 3], "value": ["a", "b", "c"]}
                    reader_schema = pa.schema([("id", pa.int32()), ("value", pa.string())])
                    batch = pa.RecordBatch.from_pydict(data, schema=reader_schema)
                    yield batch

            return SimpleReader()

        def writer(self, schema, overwrite):
            """Return writer based on configuration."""
            if self.writer_type == "arrow":
                return InMemoryArrowWriter(schema, overwrite, self.state_path)
            return InMemoryWriter(schema, overwrite, self.state_path)

    return WritableDataSource, datasource_name


def test_python_basic_write(spark, tmp_path):
    """Test basic Row-based write."""
    state_path = tmp_path / "basic_write_state.json"
    writable_test_ds, datasource_name = _create_writable_test_datasource()
    spark.dataSource.register(writable_test_ds)

    # Create test DataFrame
    df = spark.createDataFrame([(1, "a"), (2, "b"), (3, "c")], ["id", "value"])

    # Write data
    df.write.format(datasource_name).option("writer_type", "row").option("state_path", str(state_path)).mode(
        "append"
    ).save()

    # Verify commit was called
    row_messages = _read_test_state(state_path).get("row_commit_messages")
    assert row_messages is not None
    assert len(row_messages) > 0


def test_python_arrow_write(spark, tmp_path):
    """Test Arrow-based write."""
    state_path = tmp_path / "arrow_write_state.json"
    writable_test_ds, datasource_name = _create_writable_test_datasource()
    spark.dataSource.register(writable_test_ds)

    # Create test DataFrame
    df = spark.createDataFrame([(1, "x"), (2, "y")], ["id", "value"])

    # Write data using Arrow writer
    df.write.format(datasource_name).option("writer_type", "arrow").option("state_path", str(state_path)).mode(
        "append"
    ).save()

    # Verify commit was called
    arrow_messages = _read_test_state(state_path).get("arrow_commit_messages")
    assert arrow_messages is not None
    assert len(arrow_messages) > 0


def test_python_write_overwrite_mode(spark, tmp_path):
    """Test that overwrite mode is passed correctly."""
    from pyspark.sql.datasource import DataSource, DataSourceWriter

    state_path = tmp_path / "overwrite_state.json"

    class OverwriteCheckWriter(DataSourceWriter):
        def __init__(self, schema, overwrite, state_path):  # noqa: ARG002
            self.overwrite = overwrite
            self.state_path = state_path
            self.data = []

        def write(self, iterator):
            for row in iterator:
                self.data.append(dict(row.asDict()))
            return {}

        def commit(self, messages):  # noqa: ARG002
            # Store overwrite flag for verification
            _update_test_state(self.state_path, last_overwrite=self.overwrite)

    class OverwriteCheckDataSource(DataSource):
        def __init__(self, options):
            super().__init__(options)

        @classmethod
        def name(cls):
            return "overwrite_check"

        def schema(self):
            return "id INT"

        def writer(self, schema, overwrite):
            return OverwriteCheckWriter(schema, overwrite, self.options["state_path"])

    spark.dataSource.register(OverwriteCheckDataSource)

    df = spark.createDataFrame([(1,), (2,)], ["id"])
    df.write.format("overwrite_check").option("state_path", str(state_path)).mode("overwrite").save()

    assert _read_test_state(state_path).get("last_overwrite") is True


def test_python_write_append_mode(spark, tmp_path):
    """Test that append mode is passed correctly."""
    from pyspark.sql.datasource import DataSource, DataSourceWriter

    state_path = tmp_path / "append_state.json"

    class AppendCheckWriter(DataSourceWriter):
        def __init__(self, schema, overwrite, state_path):  # noqa: ARG002
            self.overwrite = overwrite
            self.state_path = state_path
            self.data = []

        def write(self, iterator):
            for row in iterator:
                self.data.append(dict(row.asDict()))
            return {}

        def commit(self, messages):  # noqa: ARG002
            _update_test_state(self.state_path, last_overwrite=self.overwrite)

    class AppendCheckDataSource(DataSource):
        def __init__(self, options):
            super().__init__(options)

        @classmethod
        def name(cls):
            return "append_check"

        def schema(self):
            return "id INT"

        def writer(self, schema, overwrite):
            return AppendCheckWriter(schema, overwrite, self.options["state_path"])

    spark.dataSource.register(AppendCheckDataSource)

    df = spark.createDataFrame([(1,), (2,)], ["id"])
    df.write.format("append_check").option("state_path", str(state_path)).mode("append").save()

    assert _read_test_state(state_path).get("last_overwrite") is False


def test_python_write_commit(spark, tmp_path):
    """Test that commit is called with all partition messages."""
    from pyspark.sql.datasource import DataSource, DataSourceWriter

    state_path = tmp_path / "commit_state.json"

    class CommitTrackingWriter(DataSourceWriter):
        def __init__(self, schema, overwrite, state_path):  # noqa: ARG002
            self.state_path = state_path
            self.data = []

        def write(self, iterator):
            count = sum(1 for _ in iterator)
            return {"count": count}

        def commit(self, messages):
            _update_test_state(self.state_path, commit_messages=messages)

    class CommitTrackingDataSource(DataSource):
        def __init__(self, options):
            super().__init__(options)

        @classmethod
        def name(cls):
            return "commit_tracking"

        def schema(self):
            return "id INT"

        def writer(self, schema, overwrite):
            return CommitTrackingWriter(schema, overwrite, self.options["state_path"])

    spark.dataSource.register(CommitTrackingDataSource)

    df = spark.createDataFrame([(1,), (2,), (3,)], ["id"])
    df.write.format("commit_tracking").option("state_path", str(state_path)).save()

    # Verify commit was called with messages
    commit_messages = _read_test_state(state_path).get("commit_messages")
    assert commit_messages is not None
    assert len(commit_messages) > 0


def test_python_write_empty_dataframe(spark, tmp_path):
    """Test writing an empty DataFrame."""
    state_path = tmp_path / "empty_write_state.json"
    writable_test_ds, datasource_name = _create_writable_test_datasource()
    spark.dataSource.register(writable_test_ds)

    # Create empty DataFrame
    df = spark.createDataFrame([], "id INT, value STRING")

    # Write should succeed even with empty data
    df.write.format(datasource_name).option("writer_type", "row").option("state_path", str(state_path)).save()

    # Verify commit was called
    row_messages = _read_test_state(state_path).get("row_commit_messages")
    assert row_messages is not None


def test_python_write_no_writer_implemented(spark):
    """Test error when writer() is not implemented."""
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

    class ReadOnlyDataSource(DataSource):
        def __init__(self, options):
            pass

        @classmethod
        def name(cls):
            return "readonly"

        def schema(self):
            return "id INT"

        def reader(self, schema):  # noqa: ARG002
            class SimpleReader(DataSourceReader):
                def partitions(self):
                    return [InputPartition(0)]

                def read(self, partition):  # noqa: ARG002
                    data = {"id": [1, 2, 3]}
                    reader_schema = pa.schema([("id", pa.int32())])
                    batch = pa.RecordBatch.from_pydict(data, schema=reader_schema)
                    yield batch

            return SimpleReader()

        # Note: writer() not implemented

    spark.dataSource.register(ReadOnlyDataSource)

    df = spark.createDataFrame([(1,), (2,)], ["id"])

    # Writing should fail - DataSource doesn't implement writer()
    with pytest.raises(Exception, match=r"(?i)writer|not implemented|unsupported"):
        df.write.format("readonly").save()


def test_python_write_abort_on_failure(spark, tmp_path):
    """Test that abort is called when writer.write() raises an exception."""
    from pyspark.sql.datasource import DataSource, DataSourceWriter

    state_path = tmp_path / "abort_on_failure_state.json"

    class FailingWriter(DataSourceWriter):
        def __init__(self, schema, overwrite, state_path):  # noqa: ARG002
            self.state_path = state_path

        def write(self, iterator):  # noqa: ARG002
            msg = "Intentional write failure for testing"
            raise RuntimeError(msg)

        def commit(self, messages):  # noqa: ARG002
            # Should never be called
            msg = "commit() should not be called on failure"
            raise AssertionError(msg)

        def abort(self, messages):
            _update_test_state(self.state_path, abort_called=True, abort_messages=messages)

    class FailingWriteDataSource(DataSource):
        def __init__(self, options):
            super().__init__(options)

        @classmethod
        def name(cls):
            return "failing_write"

        def schema(self):
            return "id INT"

        def writer(self, schema, overwrite):
            return FailingWriter(schema, overwrite, self.options["state_path"])

    spark.dataSource.register(FailingWriteDataSource)

    df = spark.createDataFrame([(1,), (2,)], ["id"])

    # Write should fail
    with pytest.raises(Exception, match=r"(?i)write failure|error"):
        df.write.format("failing_write").option("state_path", str(state_path)).save()

    # Verify abort was called
    assert _read_test_state(state_path).get("abort_called"), "abort() should have been called on write failure"


def test_python_write_save_path_passed(spark, tmp_path):
    """Test that .save("/my/path") passes the path to DataSource via options["path"]."""
    from pyspark.sql.datasource import DataSource, DataSourceWriter

    state_path = tmp_path / "save_path_state.json"

    class PathCheckWriter(DataSourceWriter):
        def __init__(self, schema, overwrite):
            pass

        def write(self, iterator):
            for _ in iterator:
                pass
            return {}

        def commit(self, messages):
            pass

    class PathCheckDataSource(DataSource):
        def __init__(self, options):
            self.options = options
            # Capture the path option for test verification
            _update_test_state(options["state_path"], received_options=dict(options))

        @classmethod
        def name(cls):
            return "path_check"

        def schema(self):
            return "id INT"

        def writer(self, schema, overwrite):
            return PathCheckWriter(schema, overwrite)

    spark.dataSource.register(PathCheckDataSource)

    df = spark.createDataFrame([(1,), (2,)], ["id"])
    df.write.format("path_check").option("state_path", str(state_path)).mode("append").save("/my/test/path")

    # Verify the path was passed through options
    received_options = _read_test_state(state_path).get("received_options", {})
    assert "path" in received_options, "Save path should be passed to DataSource via options['path']"
    assert received_options["path"] == "/my/test/path"


def test_python_read_load_path_passed(spark):
    """Test that `.load("/my/path")` passes the path to DataSource via options["path"]."""
    import pyarrow as pa
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

    class LoadPathReader(DataSourceReader):
        def __init__(self, seen):
            self.seen = seen

        def partitions(self):
            return [InputPartition(0)]

        def read(self, partition):  # noqa: ARG002
            yield pa.RecordBatch.from_pydict({"path": [self.seen]}, schema=pa.schema([("path", pa.string())]))

    class LoadPathDataSource(DataSource):
        @classmethod
        def name(cls):
            return "load_path_check"

        def schema(self):
            return pa.schema([("path", pa.string())])

        def reader(self, schema):  # noqa: ARG002
            return LoadPathReader(self.options.get("path", "<missing>"))

    spark.dataSource.register(LoadPathDataSource)

    rows = spark.read.format("load_path_check").load("/my/test/path").collect()
    assert [row.path for row in rows] == ["/my/test/path"]

    # An explicit option keeps precedence over the positional path.
    rows = spark.read.format("load_path_check").option("path", "/explicit").load("/positional").collect()
    assert [row.path for row in rows] == ["/explicit"]


def test_python_write_commit_failure_triggers_abort(spark, tmp_path):
    """Test that abort is called when commit() raises an exception."""
    from pyspark.sql.datasource import DataSource, DataSourceWriter

    state_path = tmp_path / "commit_failure_state.json"

    class CommitFailWriter(DataSourceWriter):
        def __init__(self, schema, overwrite, state_path):  # noqa: ARG002
            self.state_path = state_path

        def write(self, iterator):
            count = sum(1 for _ in iterator)
            return {"count": count}

        def commit(self, messages):  # noqa: ARG002
            msg = "Intentional commit failure for testing"
            raise RuntimeError(msg)

        def abort(self, messages):
            _update_test_state(self.state_path, abort_called=True, abort_messages=messages)

    class CommitFailDataSource(DataSource):
        def __init__(self, options):
            super().__init__(options)

        @classmethod
        def name(cls):
            return "commit_fail"

        def schema(self):
            return "id INT"

        def writer(self, schema, overwrite):
            return CommitFailWriter(schema, overwrite, self.options["state_path"])

    spark.dataSource.register(CommitFailDataSource)

    df = spark.createDataFrame([(1,), (2,)], ["id"])

    # Write should fail because commit fails
    with pytest.raises(Exception, match=r"(?i)commit failure|error"):
        df.write.format("commit_fail").option("state_path", str(state_path)).save()

    # Verify abort was called after commit failure
    assert _read_test_state(state_path).get("abort_called"), "abort() should have been called after commit failure"


def test_python_write_null_values(spark, tmp_path):
    """Test writing data that contains null values."""
    state_path = tmp_path / "null_values_state.json"
    writable_test_ds, datasource_name = _create_writable_test_datasource()
    spark.dataSource.register(writable_test_ds)

    # Create DataFrame with null values
    df = spark.createDataFrame(
        [(1, "a"), (2, None), (None, "c")],
        "id INT, value STRING",
    )

    # Test row-based write with nulls
    df.write.format(datasource_name).option("writer_type", "row").option("state_path", str(state_path)).mode(
        "append"
    ).save()
    row_messages = _read_test_state(state_path).get("row_commit_messages")
    assert row_messages is not None
    assert len(row_messages) > 0

    # Test Arrow-based write with nulls
    df.write.format(datasource_name).option("writer_type", "arrow").option("state_path", str(state_path)).mode(
        "append"
    ).save()
    arrow_messages = _read_test_state(state_path).get("arrow_commit_messages")
    assert arrow_messages is not None
    assert len(arrow_messages) > 0


def test_python_write_none_commit_message(spark, tmp_path):
    """Test that writer returning None as commit message is handled correctly."""
    from pyspark.sql.datasource import DataSource, DataSourceWriter

    state_path = tmp_path / "none_commit_message_state.json"

    class NoneMessageWriter(DataSourceWriter):
        def __init__(self, schema, overwrite, state_path):  # noqa: ARG002
            self.state_path = state_path

        def write(self, iterator):
            for _ in iterator:
                pass
            # Explicitly return None (no commit message)

        def commit(self, messages):
            _update_test_state(self.state_path, commit_messages=messages)

    class NoneMessageDataSource(DataSource):
        def __init__(self, options):
            super().__init__(options)

        @classmethod
        def name(cls):
            return "none_message"

        def schema(self):
            return "id INT"

        def writer(self, schema, overwrite):
            return NoneMessageWriter(schema, overwrite, self.options["state_path"])

    spark.dataSource.register(NoneMessageDataSource)

    df = spark.createDataFrame([(1,), (2,)], ["id"])
    df.write.format("none_message").option("state_path", str(state_path)).save()

    # Verify commit was called — messages list should contain the None message
    commit_messages = _read_test_state(state_path).get("commit_messages")
    assert commit_messages is not None
    assert len(commit_messages) > 0


# ============================================================================
# SQL tests (CREATE TABLE ... USING)
# ============================================================================


def test_python_sql_create_table_and_select(spark):
    """Test CREATE TABLE ... USING with a tuple-based Python data source."""
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition
    from pyspark.sql.types import IntegerType, StringType, StructField, StructType

    table_name = f"sql_simple_{uuid4().hex[:8]}"

    class SQLSimpleDataSource(DataSource):
        @classmethod
        def name(cls) -> str:
            return table_name

        def schema(self) -> StructType:
            return StructType(
                [
                    StructField("name", StringType()),
                    StructField("age", IntegerType()),
                ]
            )

        def reader(self, schema: StructType) -> DataSourceReader:  # noqa: ARG002
            return SQLSimpleReader()

    class SQLSimpleReader(DataSourceReader):
        def read(self, partition: InputPartition) -> Iterator[tuple]:  # noqa: ARG002
            yield ("Alice", 20)
            yield ("Bob", 30)

    spark.dataSource.register(SQLSimpleDataSource)
    spark.sql(f"CREATE TABLE {table_name} USING {table_name}")

    try:
        rows = spark.sql(f"SELECT * FROM {table_name}").collect()  # noqa: S608
        assert len(rows) == 2
        names = sorted(row.name for row in rows)
        ages = sorted(row.age for row in rows)
        assert names == ["Alice", "Bob"]
        assert ages == [20, 30]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_python_sql_create_table_and_select_with_filter(spark):
    """Test SQL queries with WHERE clause on a Python data source table."""
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition
    from pyspark.sql.types import IntegerType, StringType, StructField, StructType

    table_name = f"sql_filter_{uuid4().hex[:8]}"

    class SQLFilterDataSource(DataSource):
        @classmethod
        def name(cls) -> str:
            return table_name

        def schema(self) -> StructType:
            return StructType(
                [
                    StructField("name", StringType()),
                    StructField("age", IntegerType()),
                ]
            )

        def reader(self, schema: StructType) -> DataSourceReader:  # noqa: ARG002
            return SQLFilterReader()

    class SQLFilterReader(DataSourceReader):
        def read(self, partition: InputPartition) -> Iterator[tuple]:  # noqa: ARG002
            yield ("Alice", 20)
            yield ("Bob", 30)
            yield ("Charlie", 25)

    spark.dataSource.register(SQLFilterDataSource)
    spark.sql(f"CREATE TABLE {table_name} USING {table_name}")

    try:
        rows = spark.sql(f"SELECT name FROM {table_name} WHERE age > 22").collect()  # noqa: S608
        names = sorted(row.name for row in rows)
        assert names == ["Bob", "Charlie"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_python_sql_create_table_arrow_datasource(spark):
    """Test CREATE TABLE ... USING with an Arrow-based Python data source."""
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

    table_name = f"sql_arrow_{uuid4().hex[:8]}"

    class SQLArrowDataSource(DataSource):
        @classmethod
        def name(cls) -> str:
            return table_name

        def schema(self):
            return pa.schema(
                [
                    ("id", pa.int32()),
                    ("value", pa.string()),
                ]
            )

        def reader(self, schema) -> DataSourceReader:  # noqa: ARG002
            return SQLArrowReader()

    class SQLArrowReader(DataSourceReader):
        def partitions(self):
            return [InputPartition(0)]

        def read(self, partition):  # noqa: ARG002
            batch = pa.RecordBatch.from_pydict(
                {"id": [1, 2, 3], "value": ["a", "b", "c"]},
                schema=pa.schema([("id", pa.int32()), ("value", pa.string())]),
            )
            yield batch

    spark.dataSource.register(SQLArrowDataSource)
    spark.sql(f"CREATE TABLE {table_name} USING {table_name}")

    try:
        rows = spark.sql(f"SELECT * FROM {table_name} ORDER BY id").collect()  # noqa: S608
        assert len(rows) == 3
        assert [(r.id, r.value) for r in rows] == [(1, "a"), (2, "b"), (3, "c")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_python_sql_insert_into_python_datasource(spark, tmp_path):
    """Test INSERT INTO on a Python data source table."""
    from pyspark.sql.datasource import DataSource, DataSourceReader, DataSourceWriter, InputPartition

    table_name = f"sql_insert_{uuid4().hex[:8]}"
    state_path = tmp_path / "sql_insert_state.json"

    class SQLInsertWriter(DataSourceWriter):
        def __init__(self, schema, overwrite, state_path):  # noqa: ARG002
            self.state_path = state_path
            self.data = []

        def write(self, iterator):
            for row in iterator:
                self.data.append(dict(row.asDict()))
            return {"count": len(self.data)}

        def commit(self, messages):
            _update_test_state(self.state_path, commit_messages=messages)

    class SQLInsertDataSource(DataSource):
        @classmethod
        def name(cls) -> str:
            return table_name

        def schema(self):
            return pa.schema([("id", pa.int32()), ("value", pa.string())])

        def reader(self, schema) -> DataSourceReader:  # noqa: ARG002
            return SQLInsertReader()

        def writer(self, schema, overwrite):
            return SQLInsertWriter(schema, overwrite, self.options["state_path"])

    class SQLInsertReader(DataSourceReader):
        def partitions(self):
            return [InputPartition(0)]

        def read(self, partition):  # noqa: ARG002
            batch = pa.RecordBatch.from_pydict(
                {"id": [1], "value": ["existing"]},
                schema=pa.schema([("id", pa.int32()), ("value", pa.string())]),
            )
            yield batch

    spark.dataSource.register(SQLInsertDataSource)
    spark.sql(
        f"CREATE TABLE {table_name} USING {table_name} "
        f"OPTIONS (state_path '{escape_sql_string_literal(str(state_path))}')"
    )

    try:
        # Read should work
        rows = spark.sql(f"SELECT * FROM {table_name}").collect()  # noqa: S608
        assert len(rows) == 1
        assert rows[0].value == "existing"

        # INSERT INTO should trigger the writer
        spark.sql(f"INSERT INTO {table_name} VALUES (2, 'new'), (3, 'another')")  # noqa: S608
        commit_messages = _read_test_state(state_path).get("commit_messages")
        assert commit_messages is not None
        assert len(commit_messages) > 0
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize(
    ("session_timezone", "expected_offset_secs", "expected_arrow_tz", "expected_epoch_us", "expected_neg1_iso"),
    [
        (
            "America/New_York",
            -5 * 3600,
            "America/New_York",
            1_705_330_800_123_456,
            "1969-12-31T18:59:59.999999-05:00",
        ),
        (
            "+05:30",
            5 * 3600 + 30 * 60,
            "+05:30",
            1_705_293_000_123_456,
            "1970-01-01T05:29:59.999999+05:30",
        ),
        pytest.param(
            "+05:30:45",
            5 * 3600 + 30 * 60 + 45,
            "UTC",
            1_705_292_955_123_456,
            "1970-01-01T05:30:44.999999+05:30:45",
            marks=pytest.mark.spark(skip_if_jvm=True, reason="Sail sub-minute offset Python DataSource TZ handling"),
        ),
        pytest.param(
            "SystemV/PST8PDT",
            -8 * 3600,
            "UTC",
            1_705_341_600_123_456,
            "1969-12-31T15:59:59.999999-08:00",
            marks=pytest.mark.spark(skip_if_jvm=True, reason="Sail SystemV Python DataSource TZ handling"),
        ),
    ],
    indirect=["session_timezone"],
)
@pytest.mark.usefixtures("session_timezone")
def test_python_write_timestamp_uses_session_timezone(
    spark,
    tmp_path,
    request,
    expected_offset_secs: int,
    expected_arrow_tz: str,
    expected_epoch_us: int,
    expected_neg1_iso: str,
):
    """Both row-based DataSourceWriter (LTZ aware + NTZ naive, fractional us + pre-1970 -1us)
    and DataSourceArrowWriter (top-level + nested STRUCT<ts: TIMESTAMP>) honor the active session
    timezone without float rounding or zoneinfo crashes (Bug B5 & Group 7)."""
    from pyspark.sql.datasource import DataSource, DataSourceArrowWriter, DataSourceWriter

    tz_name = request.node.callspec.params["session_timezone"]
    state_path = tmp_path / f"ts_write_{uuid4().hex[:8]}.json"
    ds_name = f"ts_tz_write_{uuid4().hex[:8]}"

    class TsRowWriter(DataSourceWriter):
        def __init__(self, path):
            self.path = path

        def write(self, iterator):
            captured = []
            for row in iterator:
                ltz = row["ts_ltz"]
                ntz = row["ts_ntz"]
                captured.append(
                    {
                        "id": row["id"],
                        "ltz_iso": ltz.isoformat(),
                        "ltz_offset_secs": int(ltz.utcoffset().total_seconds())
                        if ltz.utcoffset() is not None
                        else None,
                        "ltz_tz_key": getattr(ltz.tzinfo, "key", None),
                        "ntz_iso": ntz.isoformat(),
                        "ntz_tzinfo": None if ntz.tzinfo is None else str(ntz.tzinfo),
                    }
                )
            return captured

        def commit(self, messages):
            _update_test_state(self.path, row_records=[rec for msg in messages for rec in msg])

    class TsArrowWriter(DataSourceArrowWriter):
        def __init__(self, path):
            self.path = path

        def write(self, iterator):
            captured = []
            for batch in iterator:
                ltz_field = batch.schema.field("ts_ltz")
                ntz_field = batch.schema.field("ts_ntz")
                nested_ts_field = batch.schema.field("nested").type.field("ts")
                captured.append(
                    {
                        "ids": batch.column("id").to_pylist(),
                        "ltz_tz": ltz_field.type.tz,
                        "ltz_ticks": batch.column("ts_ltz").cast(pa.int64()).to_pylist(),
                        "ntz_tz": ntz_field.type.tz,
                        "ntz_ticks": batch.column("ts_ntz").cast(pa.int64()).to_pylist(),
                        "nested_ts_tz": nested_ts_field.type.tz,
                        "nested_ts_ticks": batch.column("nested").field("ts").cast(pa.int64()).to_pylist(),
                    }
                )
            return captured

        def commit(self, messages):
            _update_test_state(self.path, arrow_records=[rec for msg in messages for rec in msg])

    class TsWriteDataSource(DataSource):
        @classmethod
        def name(cls):
            return ds_name

        def schema(self):
            return "id INT, ts_ltz TIMESTAMP, ts_ntz TIMESTAMP_NTZ"

        def writer(self, schema, overwrite):  # noqa: ARG002
            if self.options.get("writer_type") == "arrow":
                return TsArrowWriter(self.options["state_path"])
            return TsRowWriter(self.options["state_path"])

    spark.dataSource.register(TsWriteDataSource)
    df = spark.sql(
        """
        SELECT id, ts_ltz, ts_ntz FROM VALUES
          (1, TIMESTAMP '2024-01-15 10:00:00.123456', TIMESTAMP_NTZ '2024-01-15 10:00:00.123456'),
          (2, timestamp_micros(-1),                   TIMESTAMP_NTZ '1969-12-31 23:59:59.999999')
        AS t(id, ts_ltz, ts_ntz)
        """
    )

    df.write.format(ds_name).option("writer_type", "row").option("state_path", str(state_path)).mode("append").save()
    row_records = sorted(_read_test_state(state_path)["row_records"], key=lambda r: r["id"])
    assert len(row_records) == 2
    assert row_records[0]["ltz_iso"].startswith("2024-01-15T10:00:00.123456")
    assert row_records[0]["ltz_offset_secs"] == expected_offset_secs
    if tz_name == "America/New_York":
        assert row_records[0]["ltz_tz_key"] == "America/New_York"
    assert row_records[0]["ntz_iso"] == "2024-01-15T10:00:00.123456"
    assert row_records[0]["ntz_tzinfo"] is None
    assert row_records[1]["ltz_iso"] == expected_neg1_iso
    assert row_records[1]["ntz_iso"] == "1969-12-31T23:59:59.999999"

    arrow_df = df.selectExpr("id", "ts_ltz", "ts_ntz", "named_struct('ts', ts_ltz) AS nested")
    (
        arrow_df.write.format(ds_name)
        .option("writer_type", "arrow")
        .option("state_path", str(state_path))
        .mode("append")
        .save()
    )
    arrow_records = _read_test_state(state_path)["arrow_records"]
    by_id = {}
    for rec in arrow_records:
        assert rec["ltz_tz"] == expected_arrow_tz
        assert rec["ntz_tz"] is None
        assert rec["nested_ts_tz"] == expected_arrow_tz
        for idx, row_id in enumerate(rec["ids"]):
            by_id[row_id] = (rec["ltz_ticks"][idx], rec["ntz_ticks"][idx], rec["nested_ts_ticks"][idx])
    assert by_id == {
        1: (expected_epoch_us, 1_705_312_800_123_456, expected_epoch_us),
        2: (-1, -1, -1),
    }


@pytest.mark.parametrize("session_timezone", ["Asia/Tokyo"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_python_reader_timestamp_normalizes_to_utc(spark) -> None:
    """DataSourceReader yielding Arrow RecordBatches with non-UTC Timestamp(tz=...) preserves exact
    UTC instants and renders accurately in the active session timezone."""
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

    ds_name = f"ts_tz_read_{uuid4().hex[:8]}"
    arrow_schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False),
            pa.field("ts", pa.timestamp("us", tz="America/New_York")),
        ]
    )

    class TsArrowReader(DataSourceReader):
        def partitions(self):
            return [InputPartition(0)]

        def read(self, partition):  # noqa: ARG002
            yield pa.RecordBatch.from_arrays(
                [
                    pa.array([1, 2], type=pa.int32()),
                    pa.array([1_705_330_800_123_456, -1], type=pa.timestamp("us", tz="America/New_York")),
                ],
                schema=arrow_schema,
            )

    class TsReadDataSource(DataSource):
        @classmethod
        def name(cls):
            return ds_name

        def schema(self):
            return arrow_schema

        def reader(self, schema):  # noqa: ARG002
            return TsArrowReader()

    spark.dataSource.register(TsReadDataSource)
    rows = (
        spark.read.format(ds_name)
        .load()
        .selectExpr("id", "unix_micros(ts) AS us", "CAST(ts AS STRING) AS wall")
        .orderBy("id")
        .collect()
    )
    assert [(r.id, r.us, r.wall) for r in rows] == [
        (1, 1_705_330_800_123_456, "2024-01-16 00:00:00.123456"),
        (2, -1, "1970-01-01 08:59:59.999999"),
    ]
