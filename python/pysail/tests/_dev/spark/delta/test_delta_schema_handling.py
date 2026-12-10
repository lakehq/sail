# SPDX-License-Identifier: Apache-2.0

"""
Test Delta Lake schema handling (mergeSchema, overwriteSchema, evolution) in Sail.
"""

import json
import math
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.errors import PySparkException
from pyspark.sql.types import (
    ArrayType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    MapType,
    Row,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from pysail.testing.spark.utils.sql import escape_sql_string_literal


@pytest.fixture
def write_target(spark, tmp_path):
    name = "delta_write_schema"
    path = tmp_path / "table"
    try:
        yield name, path
    finally:
        spark.sql("DROP VIEW IF EXISTS delta_write_schema_source")
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def _create_write_target(spark, target, *, default=False):
    name, path = target
    spark.sql(
        f"CREATE TABLE {name} (a INT, b INT) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        "TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported')"
    )
    if default:
        spark.sql(f"ALTER TABLE {name} ALTER COLUMN b SET DEFAULT 42")
    spark.sql(f"INSERT INTO {name} VALUES (1, 2)")  # noqa: S608


def _write_files(path):
    return {file.relative_to(path): file.read_bytes() for file in path.rglob("*") if file.is_file()}


def _assert_write_rows_and_schema(frame, expected):
    schema = StructType([StructField(name, IntegerType(), True) for name in ("a", "b")])
    assert [(f.name, f.dataType, f.nullable) for f in frame.schema] == [
        (f.name, f.dataType, f.nullable) for f in schema
    ]
    assert [tuple(row) for row in frame.orderBy(*schema.fieldNames()).collect()] == sorted(expected)


def _append_write_target(spark, target, source, api):
    name, path = target
    if api in ("sql_name", "sql_position"):
        source.createOrReplaceTempView("delta_write_schema_source")
        clause = " BY NAME" if api == "sql_name" else ""
        spark.sql(f"INSERT INTO {name}{clause} SELECT * FROM delta_write_schema_source").collect()  # noqa: S608
    elif api == "insert_into":
        source.write.mode("append").insertInto(name)
    elif api == "save_table":
        source.write.format("delta").mode("append").option("path", str(path)).saveAsTable(name)
    else:
        assert api == "v2"
        source.writeTo(name).append()


@pytest.mark.parametrize("api", ["sql_name", "save_table", "v2"])
@pytest.mark.parametrize("source_schema", ["a INT, c INT", "a INT, b INT, c INT"])
def test_delta_defaults_do_not_discard_unknown_write_columns(spark, write_target, api, source_schema):
    # The extended name-matching path is shared with Delta default columns.
    _create_write_target(spark, write_target, default=True)
    name, path = write_target
    before = _write_files(path)
    source = spark.createDataFrame([tuple(range(10, 10 + len(source_schema.split(","))))], source_schema)
    with pytest.raises(PySparkException, match="column not found in target table: c"):
        _append_write_target(spark, write_target, source, api)
    assert _write_files(path) == before
    _assert_write_rows_and_schema(spark.table(name), [(1, 2)])
    _append_write_target(spark, write_target, spark.createDataFrame([(10,)], "a INT"), api)
    _assert_write_rows_and_schema(spark.table(name), [(1, 2), (10, 42)])


@pytest.mark.parametrize("api", ["sql_name", "save_table", "v2"])
def test_delta_nullable_omission_policy_is_unchanged(spark, write_target, api):
    # Iceberg's nullable-only omission rule must not widen Delta's fast path.
    _create_write_target(spark, write_target)
    name, path = write_target
    before = _write_files(path)
    source = spark.createDataFrame([(10,)], "a INT")
    with pytest.raises(PySparkException, match="input schema for INSERT has 1 fields"):
        _append_write_target(spark, write_target, source, api)
    assert _write_files(path) == before
    _assert_write_rows_and_schema(spark.table(name), [(1, 2)])


@pytest.mark.parametrize("api", ["sql_position", "insert_into"])
def test_delta_positional_default_omission_is_unchanged(spark, write_target, api):
    _create_write_target(spark, write_target, default=True)
    source = spark.createDataFrame([(10,)], "a INT")
    _append_write_target(spark, write_target, source, api)
    _assert_write_rows_and_schema(spark.table(write_target[0]), [(1, 2), (10, 42)])


def _as_utc(dt: datetime) -> datetime:
    """Return a timezone-aware datetime in UTC for comparison purposes."""
    if dt.tzinfo is None:
        # Treat naive datetimes as local timestamps and normalize to UTC.
        return datetime.fromtimestamp(dt.timestamp(), tz=timezone.utc)
    return dt.astimezone(timezone.utc)


def _latest_delta_schema(delta_path):
    schema = None
    for log_file in sorted((delta_path / "_delta_log").glob("*.json")):
        with log_file.open(encoding="utf-8") as f:
            for line in f:
                action = json.loads(line)
                metadata = action.get("metaData")
                if metadata is not None:
                    schema = json.loads(metadata["schemaString"])
    assert schema is not None
    return schema


def _delta_log_actions(delta_path):
    actions = []
    for log_file in sorted((delta_path / "_delta_log").glob("*.json")):
        with log_file.open(encoding="utf-8") as f:
            actions.extend(json.loads(line) for line in f)
    return actions


def _delta_field(schema, name):
    for field in schema["fields"]:
        if field["name"] == name:
            return field
    msg = f"field {name!r} not found in Delta schema"
    raise AssertionError(msg)


def _catalog_nullability_schema(shape, nullable):
    array_type = ArrayType(StringType(), containsNull=nullable)
    payload_type = {
        "array": array_type,
        "struct": StructType([StructField("items", array_type, nullable)]),
        "map": MapType(StringType(), array_type, valueContainsNull=nullable),
    }[shape]
    return StructType([StructField("id", IntegerType(), False), StructField("payload", payload_type, True)])


def _catalog_nullability_rows(shape):
    populated, empty, nested_null, null_child = {
        "array": (["a"], [], [None, "b"], None),
        "struct": (Row(items=["a"]), Row(items=[]), Row(items=[None, "b"]), Row(items=None)),
        "map": ({"items": ["a"]}, {}, {"items": [None, "b"]}, {"items": None}),
    }[shape]
    return [(0, populated)], [(1, populated), (2, empty)], [(3, nested_null), (4, null_child), (5, None)]


def _assert_catalog_nullability(spark, table_name, delta_path, expected_type, expected_rows):
    logged_payload = _delta_field(_latest_delta_schema(delta_path), "payload")
    if isinstance(expected_type, StructType):
        # Spark field metadata has a separate encoding in Sail's log schema.
        assert logged_payload["type"]["type"] == "struct"
        [logged_items] = logged_payload["type"]["fields"]
        assert logged_items["name"] == "items"
        assert logged_items["nullable"] == expected_type["items"].nullable
        assert logged_items["type"] == expected_type["items"].dataType.jsonValue()
    else:
        assert logged_payload["type"] == expected_type.jsonValue()
    assert logged_payload["nullable"] is True
    named = spark.table(table_name)
    by_path = spark.read.format("delta").load(str(delta_path))
    assert named.schema == by_path.schema
    assert named.schema["payload"].dataType == expected_type
    assert named.schema["payload"].nullable is True
    for frame in (named, by_path):
        rows = sorted(frame.collect(), key=lambda row: row.id)
        assert [(row.id, row.payload) for row in rows] == expected_rows


def _exercise_catalog_nullability(
    spark, table_name, delta_path, creation, mode, shape, initial_nullable, *, use_insert_into=False
):
    initial_schema = _catalog_nullability_schema(shape, initial_nullable)
    initial_rows, strict_rows, nullable_rows = _catalog_nullability_rows(shape)
    initial = spark.createDataFrame(initial_rows, initial_schema)
    if creation == "ddl":
        spark.sql(
            f"CREATE TABLE {table_name} (id INT, payload {initial_schema['payload'].dataType.simpleString()}) "
            f"USING DELTA LOCATION '{escape_sql_string_literal(str(delta_path))}'"
        ).collect()
        initial.write.format("delta").mode("append").saveAsTable(table_name)
    else:
        initial.write.format("delta").option("path", str(delta_path)).saveAsTable(table_name)
    effective_nullable = True if creation == "dataframe" else initial_nullable
    expected_type = _catalog_nullability_schema(shape, effective_nullable)["payload"].dataType
    _assert_catalog_nullability(spark, table_name, delta_path, expected_type, initial_rows)

    strict = spark.createDataFrame(strict_rows, _catalog_nullability_schema(shape, False))
    if use_insert_into:
        strict.write.insertInto(table_name, overwrite=mode == "overwrite")
    else:
        strict.write.format("delta").mode(mode).saveAsTable(table_name)
    expected_rows = (initial_rows if mode == "append" else []) + strict_rows
    _assert_catalog_nullability(spark, table_name, delta_path, expected_type, expected_rows)

    if effective_nullable:
        nullable = spark.createDataFrame(nullable_rows, _catalog_nullability_schema(shape, True))
        nullable.write.format("delta").mode("append").saveAsTable(table_name)
        _assert_catalog_nullability(spark, table_name, delta_path, expected_type, expected_rows + nullable_rows)


@pytest.mark.parametrize(
    ("creation", "mode", "shape", "initial_nullable"),
    [
        pytest.param("ddl", "overwrite", "array", True, id="ddl-array"),
        pytest.param("dataframe", "overwrite", "array", True, id="dataframe-array"),
        pytest.param("dataframe", "append", "array", True, id="append-array"),
        pytest.param("dataframe", "overwrite", "array", False, id="always-strict-array"),
        pytest.param("dataframe", "overwrite", "struct", True, id="nested-struct"),
        pytest.param("dataframe", "overwrite", "map", True, id="nested-map"),
    ],
)
def test_delta_catalog_uses_snapshot_nullability(spark, tmp_path, creation, mode, shape, initial_nullable):
    table_name = "delta_catalog_nullability"
    spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()
    try:
        _exercise_catalog_nullability(spark, table_name, tmp_path / "table", creation, mode, shape, initial_nullable)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()


@pytest.mark.integration
@pytest.mark.parametrize(
    ("creation", "shape"),
    [("ddl", "array"), ("dataframe", "array"), ("dataframe", "struct"), ("dataframe", "map")],
)
def test_delta_catalog_nullability_delta_spark(spark, delta_jvm_spark, tmp_path, creation, shape):
    """Reference lifecycle, then alternate Sail and Delta-Spark writes to the same log."""
    delta_path = tmp_path / "table"
    sail_table = "delta_catalog_nullability_sail"
    jvm_table = "delta_catalog_nullability_jvm"
    spark.sql(f"DROP TABLE IF EXISTS {sail_table}").collect()
    delta_jvm_spark.sql(f"DROP TABLE IF EXISTS {jvm_table}").collect()
    try:
        # Delta 3.3 staged table replacements do not advertise truncate support.
        # Insert into the existing table to exercise named overwrites on Spark 3.5.
        _exercise_catalog_nullability(
            delta_jvm_spark, jvm_table, delta_path, creation, "overwrite", shape, True, use_insert_into=True
        )
        spark.sql(
            f"CREATE TABLE {sail_table} USING DELTA LOCATION '{escape_sql_string_literal(str(delta_path))}'"
        ).collect()
        _, strict_rows, nullable_rows = _catalog_nullability_rows(shape)
        expected_type = _catalog_nullability_schema(shape, True)["payload"].dataType
        _assert_catalog_nullability(spark, sail_table, delta_path, expected_type, strict_rows + nullable_rows)

        strict = spark.createDataFrame(strict_rows, _catalog_nullability_schema(shape, False))
        strict.write.format("delta").mode("overwrite").saveAsTable(sail_table)
        for engine, table in ((spark, sail_table), (delta_jvm_spark, jvm_table)):
            _assert_catalog_nullability(engine, table, delta_path, expected_type, strict_rows)

        nullable = delta_jvm_spark.createDataFrame(nullable_rows, _catalog_nullability_schema(shape, True))
        nullable.write.format("delta").mode("append").save(str(delta_path))
        for engine, table in ((spark, sail_table), (delta_jvm_spark, jvm_table)):
            _assert_catalog_nullability(engine, table, delta_path, expected_type, strict_rows + nullable_rows)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {sail_table}").collect()
        delta_jvm_spark.sql(f"DROP TABLE IF EXISTS {jvm_table}").collect()


def test_delta_schema_read_with_custom_schema(spark, tmp_path):
    """Test with a custom schema and filter conditions."""
    delta_path = tmp_path / "delta_custom_schema"
    delta_table_path = f"{delta_path}"

    schema = StructType(
        [
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("score", IntegerType(), True),
        ]
    )

    data = [(1, "Alice", 90), (2, "Bob", None), (3, "Charlie", 85)]
    spark.createDataFrame(data, schema=schema).write.format("delta").mode("overwrite").save(str(delta_path))

    result_df = spark.read.format("delta").load(delta_table_path).filter("name IS NOT NULL AND score > 80")
    result = result_df.collect()
    assert len(result) == 2
    assert {row.name for row in result} == {"Alice", "Charlie"}

    expected_schema = StructType(
        [
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("score", IntegerType(), True),
        ]
    )
    loaded_schema = result_df.schema
    assert loaded_schema == expected_schema, f"Schema mismatch: expected {expected_schema}, got {loaded_schema}"


def test_delta_schema_evolution_with_merge_schema(spark, tmp_path):
    """Test mergeSchema=true allows adding new columns during append."""
    delta_path = tmp_path / "delta_merge_schema"

    initial_data = [
        Row(id=1, name="Alice"),
        Row(id=2, name="Bob"),
    ]
    df1 = spark.createDataFrame(initial_data)
    df1.write.format("delta").mode("overwrite").save(str(delta_path))

    # Append data with additional column using mergeSchema
    extended_data = [
        Row(id=3, name="Charlie", age=30),
        Row(id=4, name="Diana", age=25),
    ]
    df2 = spark.createDataFrame(extended_data)
    df2.write.format("delta").mode("append").option("mergeSchema", "true").save(str(delta_path))

    # Verify the merged schema and data
    result_df = spark.read.format("delta").load(str(delta_path)).sort("id")
    result_pandas = result_df.toPandas()

    expected_data = pd.DataFrame(
        {"id": [1, 2, 3, 4], "name": ["Alice", "Bob", "Charlie", "Diana"], "age": [None, None, 30, 25]}
    ).astype({"id": "int32", "name": "string", "age": "Int32"})

    pd.testing.assert_frame_equal(
        result_pandas.sort_values("id").reset_index(drop=True), expected_data, check_dtype=False
    )


def test_delta_schema_enforcement_without_merge_schema(spark, tmp_path):
    """Test that mergeSchema=false (default) rejects new columns."""
    delta_path = tmp_path / "delta_no_merge_schema"

    initial_data = [Row(id=1, name="Alice")]
    df1 = spark.createDataFrame(initial_data)
    df1.write.format("delta").mode("overwrite").save(str(delta_path))

    # Try to append data with additional column without mergeSchema
    extended_data = [Row(id=2, name="Bob", age=30)]
    df2 = spark.createDataFrame(extended_data)

    with pytest.raises(Exception, match=r"(?i)(schema|field)"):
        df2.write.format("delta").mode("append").save(str(delta_path))


def test_delta_schema_allows_safe_cast_without_merge(spark, tmp_path):
    """Appending columns that can be safely widened should succeed without mergeSchema."""
    delta_path = tmp_path / "delta_safe_cast"

    table_schema = StructType(
        [
            StructField("id", LongType(), False),
            StructField("score", LongType(), True),
        ]
    )
    initial_data = [Row(id=1, score=100)]
    spark.createDataFrame(initial_data, schema=table_schema).write.format("delta").mode("overwrite").save(
        str(delta_path)
    )

    append_schema = StructType(
        [
            StructField("id", IntegerType(), False),
            StructField("score", IntegerType(), True),
        ]
    )
    new_data = [Row(id=2, score=200)]
    spark.createDataFrame(new_data, schema=append_schema).write.format("delta").mode("append").save(str(delta_path))

    result_df = spark.read.format("delta").load(str(delta_path)).sort("id")
    assert result_df.schema["id"].dataType == LongType()
    assert result_df.schema["score"].dataType == LongType()
    assert [(row.id, row.score) for row in result_df.collect()] == [(1, 100), (2, 200)]


@pytest.mark.parametrize("session_timezone", ["UTC"], indirect=True)
def test_delta_schema_handles_timezone_timestamps(spark, tmp_path, session_timezone):
    """Ensure timezone-aware inputs are stored as UTC TimestampType values."""
    _ = session_timezone
    delta_path = tmp_path / "delta_timezone_timestamps"

    schema = StructType(
        [
            StructField("id", IntegerType(), False),
            StructField("event_time", TimestampType(), True),
        ]
    )
    df = spark.createDataFrame(
        [
            Row(id=1, event_time=datetime(2024, 5, 1, 12, 0, tzinfo=timezone.utc)),
            Row(
                id=2,
                event_time=datetime(2024, 5, 1, 11, 0, tzinfo=timezone(timedelta(hours=2))),
            ),
        ],
        schema=schema,
    ).orderBy("id")

    df.write.format("delta").mode("overwrite").save(str(delta_path))

    result_df = spark.read.format("delta").load(str(delta_path)).orderBy("id")
    assert isinstance(result_df.schema["event_time"].dataType, TimestampType)

    result = [(row.id, _as_utc(row.event_time)) for row in result_df.collect()]
    assert result == [
        (1, datetime(2024, 5, 1, 12, 0, tzinfo=timezone.utc)),
        (2, datetime(2024, 5, 1, 9, 0, tzinfo=timezone.utc)),
    ]


@pytest.mark.parametrize("session_timezone", ["UTC"], indirect=True)
def test_delta_schema_timestamp_ntz_cast(spark, tmp_path, session_timezone):
    """Appending TimestampNTZType data to a TimestampType table should not require mergeSchema."""
    _ = session_timezone
    delta_path = tmp_path / "delta_timestamp_ntz_cast"

    base_schema = StructType(
        [
            StructField("id", IntegerType(), False),
            StructField("event_time", TimestampType(), True),
        ]
    )
    base_data = [Row(id=1, event_time=datetime(2024, 5, 1, 12, 0, tzinfo=timezone.utc))]
    spark.createDataFrame(base_data, schema=base_schema).write.format("delta").mode("overwrite").save(str(delta_path))

    ntz_schema = StructType(
        [
            StructField("id", IntegerType(), False),
            StructField("event_time", TimestampNTZType(), True),
        ]
    )
    # TimestampNTZType columns expect naive datetimes from the Python client
    ntz_wall_clock = datetime(2024, 5, 2, 7, 30, tzinfo=timezone.utc).replace(tzinfo=None)
    ntz_data = [Row(id=2, event_time=ntz_wall_clock)]
    spark.createDataFrame(ntz_data, schema=ntz_schema).write.format("delta").mode("append").save(str(delta_path))

    result_df = spark.read.format("delta").load(str(delta_path)).orderBy("id")
    assert isinstance(result_df.schema["event_time"].dataType, TimestampType)

    # Base TimestampType rows are interpreted relative to the session timezone
    assert [(row.id, _as_utc(row.event_time)) for row in result_df.collect()] == [
        (1, datetime(2024, 5, 1, 12, 0, tzinfo=timezone.utc)),
        (2, datetime(2024, 5, 2, 7, 30, tzinfo=timezone.utc)),
    ]


@pytest.mark.parametrize("session_timezone", ["America/Los_Angeles"], indirect=True)
def test_delta_schema_timestamp_ntz_write_artifacts(spark, tmp_path, session_timezone):
    """TimestampNTZ partition values, stats, and Parquet metadata preserve wall-clock time."""
    _ = session_timezone
    delta_path = tmp_path / "delta_timestamp_ntz_write_artifacts"
    table_name = "delta_timestamp_ntz_write_artifacts_table"
    partition_time = "2024-01-15 10:30:00.123456"
    event_time = "2024-07-01 23:45:12.654321"
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")

    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id INT,
              event_time TIMESTAMP_NTZ,
              partition_time TIMESTAMP_NTZ
            )
            USING DELTA
            PARTITIONED BY (partition_time)
            LOCATION '{escape_sql_string_literal(str(delta_path))}'
            """
        )
        spark.sql(
            f"""
            INSERT INTO {table_name} VALUES (
              1,
              CAST('{event_time}' AS TIMESTAMP_NTZ),
              CAST('{partition_time}' AS TIMESTAMP_NTZ)
            )
            """  # noqa: S608
        )

        data_files = sorted(path for path in delta_path.rglob("*.parquet") if "_delta_log" not in path.parts)
        assert len(data_files) == 1
        assert data_files[0].parent.relative_to(delta_path).as_posix() == (
            "partition_time=2024-01-15%2010%3A30%3A00.123456"
        )

        add = next(action["add"] for action in reversed(_delta_log_actions(delta_path)) if "add" in action)
        assert add["partitionValues"] == {"partition_time": partition_time}
        stats = json.loads(add["stats"])
        expected_stat = "2024-07-01T23:45:12.654"
        assert stats["minValues"]["event_time"] == expected_stat
        assert stats["maxValues"]["event_time"] == expected_stat
        assert not stats["minValues"]["event_time"].endswith("Z")
        assert not stats["maxValues"]["event_time"].endswith("Z")

        parquet_schema = pq.ParquetFile(data_files[0]).schema
        event_time_column = next(
            parquet_schema.column(index)
            for index in range(len(parquet_schema))
            if parquet_schema.column(index).name == "event_time"
        )
        logical_type = str(event_time_column.logical_type)
        assert "Timestamp(" in logical_type
        assert "isAdjustedToUTC=false" in logical_type
        arrow_type = parquet_schema.to_arrow_schema().field("event_time").type
        assert pa.types.is_timestamp(arrow_type)
        assert arrow_type.tz is None
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize(
    ("timestamp_type", "sql_type", "expected_stat", "expected_protocol"),
    [
        (
            TimestampType(),
            "TIMESTAMP",
            "2024-07-01T23:45:12.654Z",
            {"minReaderVersion": 1, "minWriterVersion": 2},
        ),
        (
            TimestampNTZType(),
            "TIMESTAMP_NTZ",
            "2024-07-01T23:45:12.654",
            {
                "minReaderVersion": 3,
                "minWriterVersion": 7,
                "readerFeatures": ["timestampNtz"],
                "writerFeatures": ["timestampNtz", "appendOnly", "invariants"],
            },
        ),
    ],
    ids=["timestamp", "timestamp_ntz"],
)
@pytest.mark.parametrize("session_timezone", ["UTC"], indirect=True)
def test_delta_timestamp_stats_do_not_replace_or_prune_microseconds(
    spark,
    tmp_path,
    session_timezone,
    timestamp_type,
    sql_type,
    expected_stat,
    expected_protocol,
):
    """Millisecond JSON stats remain conservative for driver and metadata reads."""
    _ = session_timezone
    suffix = "timestamp_ntz" if isinstance(timestamp_type, TimestampNTZType) else "timestamp"
    delta_path = tmp_path / f"delta_timestamp_stats_{suffix}"
    table_name = f"delta_timestamp_stats_{suffix}_table"
    location = escape_sql_string_literal(str(delta_path))
    expected = datetime(2024, 7, 1, 23, 45, 12, 654321)  # noqa: DTZ001
    if isinstance(timestamp_type, TimestampType):
        expected = expected.replace(tzinfo=timezone.utc)
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")

    def normalized(value):
        if isinstance(timestamp_type, TimestampType):
            return _as_utc(value)
        return value

    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (id INT, event_time {sql_type})
            USING DELTA
            LOCATION '{location}'
            TBLPROPERTIES (
              'delta.checkpointInterval' = '1',
              'delta.checkpoint.writeStatsAsStruct' = 'true'
            )
            """
        ).collect()
        protocol = next(action["protocol"] for action in _delta_log_actions(delta_path) if "protocol" in action)
        assert protocol == expected_protocol
        spark.sql(
            f"""
            INSERT INTO {table_name}
            VALUES (1, CAST('2024-07-01 23:45:12.654321' AS {sql_type}))
            """  # noqa: S608
        )

        add = next(action["add"] for action in reversed(_delta_log_actions(delta_path)) if "add" in action)
        stats = json.loads(add["stats"])
        assert stats["minValues"]["event_time"] == expected_stat
        assert stats["maxValues"]["event_time"] == expected_stat
        assert list((delta_path / "_delta_log").glob("00000000000000000001.checkpoint*.parquet"))

        driver_read = spark.read.format("delta").load(str(delta_path))
        driver_value = driver_read.select("event_time").first().event_time
        assert normalized(driver_value) == expected
        bounds = driver_read.selectExpr("min(event_time) AS min_value", "max(event_time) AS max_value").first()
        assert normalized(bounds.min_value) == expected
        assert normalized(bounds.max_value) == expected

        metadata_read = spark.read.format("delta").option("metadataAsDataRead", "true").load(str(delta_path))
        filtered = metadata_read.where(f"event_time > CAST('2024-07-01 23:45:12.654100' AS {sql_type})").collect()
        assert len(filtered) == 1
        assert normalized(filtered[0].event_time) == expected
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()


@pytest.mark.parametrize(
    ("session_timezone", "local_timezone"),
    [("America/Los_Angeles", "America/Los_Angeles")],
    indirect=True,
)
def test_delta_schema_timestamp_partition_with_session_timezone(spark, tmp_path, session_timezone, local_timezone):
    """Writing TimestampType partition columns should convert to UTC inside the engine."""
    _ = session_timezone
    _ = local_timezone
    delta_path = tmp_path / "delta_timestamp_partition_session_tz"

    df = spark.createDataFrame(
        [
            Row(id=1, some_ts=datetime(2025, 11, 27, 1, 2, 3, 987654)),  # noqa: DTZ001
            Row(id=2, some_ts=datetime(1990, 11, 27, 1, 2, 3, 987654)),  # noqa: DTZ001
        ]
    )

    df.write.format("delta").mode("overwrite").partitionBy("some_ts").save(str(delta_path))

    result_df = spark.read.format("delta").load(str(delta_path)).orderBy("id")
    assert isinstance(result_df.schema["some_ts"].dataType, TimestampType)
    assert [(row.id, _as_utc(row.some_ts)) for row in result_df.collect()] == [
        (1, datetime(2025, 11, 27, 9, 2, 3, 987654, tzinfo=timezone.utc)),
        (2, datetime(1990, 11, 27, 9, 2, 3, 987654, tzinfo=timezone.utc)),
    ]


def test_delta_schema_overwrite_with_overwrite_schema(spark, tmp_path):
    """Test overwriteSchema=true with overwrite mode."""
    delta_path = tmp_path / "delta_overwrite_schema"

    initial_data = [
        Row(id=1, name="Alice", score=95.5),
        Row(id=2, name="Bob", score=87.2),
    ]
    df1 = spark.createDataFrame(initial_data)
    df1.write.format("delta").mode("overwrite").save(str(delta_path))

    # Overwrite with completely different schema
    new_data = [
        Row(user_id=101, username="charlie", active=True),
        Row(user_id=102, username="diana", active=False),
    ]
    df2 = spark.createDataFrame(new_data)
    df2.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(str(delta_path))

    # Verify the new schema and data
    result_df = spark.read.format("delta").load(str(delta_path)).sort("user_id")
    result_pandas = result_df.toPandas()

    expected_data = pd.DataFrame(
        {"user_id": [101, 102], "username": ["charlie", "diana"], "active": [True, False]}
    ).astype({"user_id": "int32", "username": "string", "active": "bool"})

    pd.testing.assert_frame_equal(
        result_pandas.sort_values("user_id").reset_index(drop=True), expected_data, check_dtype=False
    )


def test_delta_schema_overwrite_fails_with_append_mode(spark, tmp_path):
    """Test that overwriteSchema=true fails with append mode."""
    delta_path = tmp_path / "delta_overwrite_schema_append"

    initial_data = [Row(id=1, name="Alice")]
    df1 = spark.createDataFrame(initial_data)
    df1.write.format("delta").mode("overwrite").save(str(delta_path))

    # Try to use overwriteSchema with append mode (should fail)
    new_data = [Row(user_id=101, username="charlie")]
    df2 = spark.createDataFrame(new_data)

    with pytest.raises(Exception, match=r"(?i)overwrite.*(?:mode|schema)"):
        df2.write.format("delta").mode("append").option("overwriteSchema", "true").save(str(delta_path))


def test_delta_schema_merge_and_overwrite_fails_together(spark, tmp_path):
    """Test that specifying both mergeSchema and overwriteSchema fails."""
    delta_path = tmp_path / "delta_both_options"

    initial_data = [Row(id=1, name="Alice")]
    df1 = spark.createDataFrame(initial_data)
    df1.write.format("delta").mode("overwrite").save(str(delta_path))

    # Try to use both options (should fail)
    new_data = [Row(id=2, name="Bob")]
    df2 = spark.createDataFrame(new_data)

    with pytest.raises(Exception, match=r"(?i).*merge.*overwrite.*"):
        df2.write.format("delta").mode("append").option("mergeSchema", "true").option("overwriteSchema", "true").save(
            str(delta_path)
        )


def test_delta_schema_merge_with_compatible_types(spark, tmp_path):
    """Test mergeSchema behavior with compatible type changes."""
    delta_path = tmp_path / "delta_merge_type_changes"

    initial_schema = StructType([StructField("id", LongType(), True), StructField("value", IntegerType(), True)])
    initial_data = [Row(id=1, value=100)]
    df1 = spark.createDataFrame(initial_data, schema=initial_schema)
    df1.createOrReplaceTempView("_tw_merge_compat_initial")
    spark.sql("DROP TABLE IF EXISTS delta_merge_with_compatible_types_tbl")
    spark.sql(
        f"""
        CREATE TABLE delta_merge_with_compatible_types_tbl
        USING DELTA
        LOCATION '{escape_sql_string_literal(str(delta_path))}'
        TBLPROPERTIES ('delta.enableTypeWidening' = 'true')
        AS SELECT * FROM _tw_merge_compat_initial
        """  # noqa: S608
    )

    initial_table_schema = spark.read.format("delta").load(str(delta_path)).schema
    assert initial_table_schema["value"].dataType == IntegerType()

    new_schema = StructType([StructField("id", LongType(), True), StructField("value", LongType(), True)])
    new_data = [Row(id=2, value=200)]
    df2 = spark.createDataFrame(new_data, schema=new_schema)

    df2.write.format("delta").mode("append").option("mergeSchema", "true").save(str(delta_path))

    result_df = spark.read.format("delta").load(str(delta_path))

    final_schema = result_df.schema

    assert final_schema["value"].dataType == LongType()

    result_pandas = result_df.sort("id").toPandas()

    expected_data = pd.DataFrame({"id": [1, 2], "value": [100, 200]})

    expected_data = expected_data.astype({"id": "int64", "value": "int64"})

    pd.testing.assert_frame_equal(
        result_pandas.sort_values("id").reset_index(drop=True), expected_data, check_dtype=True
    )

    value_field = _delta_field(_latest_delta_schema(delta_path), "value")
    type_changes = value_field["metadata"]["delta.typeChanges"]
    assert type_changes[-1]["fromType"] == "integer"
    assert type_changes[-1]["toType"] == "long"
    assert "fieldPath" not in type_changes[-1]


def test_delta_schema_merge_float_promotion(spark, tmp_path):
    """Test mergeSchema with Float32 to Float64 promotion."""
    delta_path = tmp_path / "delta_float_promotion"

    # Create table with Float32 and type widening enabled
    initial_schema = StructType([StructField("id", IntegerType(), True), StructField("value", FloatType(), True)])
    initial_data = [Row(id=1, value=1.5)]
    df1 = spark.createDataFrame(initial_data, schema=initial_schema)
    df1.createOrReplaceTempView("_tw_float_promo_initial")
    spark.sql("DROP TABLE IF EXISTS delta_merge_float_promotion_tbl")
    spark.sql(
        f"""
        CREATE TABLE delta_merge_float_promotion_tbl
        USING DELTA
        LOCATION '{escape_sql_string_literal(str(delta_path))}'
        TBLPROPERTIES ('delta.enableTypeWidening' = 'true')
        AS SELECT * FROM _tw_float_promo_initial
        """  # noqa: S608
    )

    # Append data with Float64
    new_schema = StructType([StructField("id", IntegerType(), True), StructField("value", DoubleType(), True)])
    new_data = [Row(id=2, value=2.5)]
    df2 = spark.createDataFrame(new_data, schema=new_schema)
    df2.write.format("delta").mode("append").option("mergeSchema", "true").save(str(delta_path))

    # Verify schema was promoted to Float64
    result_df = spark.read.format("delta").load(str(delta_path))
    final_schema = result_df.schema
    assert final_schema["value"].dataType == DoubleType()

    # Verify data integrity
    result_pandas = result_df.sort("id").toPandas()
    expected_data = pd.DataFrame({"id": [1, 2], "value": [1.5, 2.5]})
    expected_data = expected_data.astype({"id": "int32", "value": "float64"})
    pd.testing.assert_frame_equal(
        result_pandas.sort_values("id").reset_index(drop=True), expected_data, check_dtype=True
    )

    value_field = _delta_field(_latest_delta_schema(delta_path), "value")
    type_changes = value_field["metadata"]["delta.typeChanges"]
    assert type_changes[-1]["fromType"] == "float"
    assert type_changes[-1]["toType"] == "double"


def test_delta_schema_merge_decimal_type_widening(spark, tmp_path):
    """mergeSchema widens decimal precision and scale when type widening is enabled."""
    delta_path = tmp_path / "delta_invoice_decimal_widening"

    initial_schema = StructType(
        [
            StructField("invoice_id", IntegerType(), True),
            StructField("amount", DecimalType(8, 2), True),
        ]
    )
    initial_rows = [
        Row(invoice_id=10, amount=Decimal("12.30")),
        Row(invoice_id=20, amount=Decimal("0.05")),
    ]
    df1 = spark.createDataFrame(initial_rows, schema=initial_schema)
    df1.createOrReplaceTempView("_tw_decimal_initial")
    spark.sql("DROP TABLE IF EXISTS delta_merge_decimal_type_widening_tbl")
    spark.sql(
        f"""
        CREATE TABLE delta_merge_decimal_type_widening_tbl
        USING DELTA
        LOCATION '{escape_sql_string_literal(str(delta_path))}'
        TBLPROPERTIES ('delta.enableTypeWidening' = 'true')
        AS SELECT * FROM _tw_decimal_initial
        """  # noqa: S608
    )

    widened_schema = StructType(
        [
            StructField("invoice_id", IntegerType(), True),
            StructField("amount", DecimalType(12, 4), True),
        ]
    )
    widened_rows = [
        Row(invoice_id=30, amount=Decimal("3456.7890")),
        Row(invoice_id=40, amount=Decimal("-7.5001")),
    ]
    spark.createDataFrame(widened_rows, schema=widened_schema).write.format("delta").mode("append").option(
        "mergeSchema", "true"
    ).save(str(delta_path))

    result_df = spark.read.format("delta").load(str(delta_path)).orderBy("invoice_id")
    assert result_df.schema["amount"].dataType == DecimalType(12, 4)
    assert [(row.invoice_id, row.amount) for row in result_df.collect()] == [
        (10, Decimal("12.3000")),
        (20, Decimal("0.0500")),
        (30, Decimal("3456.7890")),
        (40, Decimal("-7.5001")),
    ]

    amount_field = _delta_field(_latest_delta_schema(delta_path), "amount")
    type_changes = amount_field["metadata"]["delta.typeChanges"]
    assert type_changes[-1]["fromType"] == "decimal(8,2)"
    assert type_changes[-1]["toType"] == "decimal(12,4)"


def test_delta_schema_merge_integral_to_fractional_type_widening(spark, tmp_path):
    """mergeSchema follows default automatic widening for integral targets."""
    cases = [
        (
            "double",
            DoubleType(),
            Row(sensor_id=2, reading=17.25),
            DoubleType(),
            [(1, "17.0"), (2, "17.25")],
            "double",
        ),
        (
            "decimal",
            DecimalType(11, 1),
            Row(sensor_id=2, reading=Decimal("17.5")),
            DecimalType(11, 1),
            [(1, "17.0"), (2, "17.5")],
            "decimal(11,1)",
        ),
    ]

    for suffix, target_type, widened_row, expected_type, expected_rows, expected_to_type in cases:
        delta_path = tmp_path / f"delta_integral_to_{suffix}_widening"
        table_name = f"delta_merge_integral_to_{suffix}_widening_tbl"
        view_name = f"_tw_integral_to_{suffix}_initial"

        initial_schema = StructType(
            [
                StructField("sensor_id", IntegerType(), True),
                StructField("reading", IntegerType(), True),
            ]
        )
        df1 = spark.createDataFrame([Row(sensor_id=1, reading=17)], schema=initial_schema)
        df1.createOrReplaceTempView(view_name)
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        spark.sql(
            f"""
            CREATE TABLE {table_name}
            USING DELTA
            LOCATION '{escape_sql_string_literal(str(delta_path))}'
            TBLPROPERTIES ('delta.enableTypeWidening' = 'true')
            AS SELECT * FROM {view_name}
            """  # noqa: S608
        )

        widened_schema = StructType(
            [
                StructField("sensor_id", IntegerType(), True),
                StructField("reading", target_type, True),
            ]
        )
        widened_df = spark.createDataFrame([widened_row], schema=widened_schema)

        widened_df.write.format("delta").mode("append").option("mergeSchema", "true").save(str(delta_path))

        result_df = spark.read.format("delta").load(str(delta_path)).orderBy("sensor_id")
        assert result_df.schema["reading"].dataType == expected_type
        assert [(row.sensor_id, str(row.reading)) for row in result_df.collect()] == expected_rows

        reading_field = _delta_field(_latest_delta_schema(delta_path), "reading")
        type_changes = reading_field["metadata"]["delta.typeChanges"]
        assert type_changes[-1]["fromType"] == "integer"
        assert type_changes[-1]["toType"] == expected_to_type


def test_delta_schema_merge_map_key_type_widening(spark, tmp_path):
    """mergeSchema records type widening metadata for map key promotion."""
    delta_path = tmp_path / "delta_map_key_type_widening"

    initial_schema = StructType([StructField("attrs", MapType(IntegerType(), StringType()), True)])
    initial_data = [Row(attrs={1: "one"})]
    df1 = spark.createDataFrame(initial_data, schema=initial_schema)
    df1.createOrReplaceTempView("_tw_map_key_initial")
    spark.sql("DROP TABLE IF EXISTS delta_merge_map_key_type_widening_tbl")
    spark.sql(
        f"""
        CREATE TABLE delta_merge_map_key_type_widening_tbl
        USING DELTA
        LOCATION '{escape_sql_string_literal(str(delta_path))}'
        TBLPROPERTIES ('delta.enableTypeWidening' = 'true')
        AS SELECT * FROM _tw_map_key_initial
        """  # noqa: S608
    )

    widened_schema = StructType([StructField("attrs", MapType(LongType(), StringType()), True)])
    widened_data = [Row(attrs={2147483648: "wide"})]
    spark.createDataFrame(widened_data, schema=widened_schema).write.format("delta").mode("append").option(
        "mergeSchema", "true"
    ).save(str(delta_path))

    result_df = spark.read.format("delta").load(str(delta_path))
    assert result_df.schema["attrs"].dataType == MapType(LongType(), StringType())
    assert {tuple(row.attrs.items()) for row in result_df.collect()} == {
        ((1, "one"),),
        ((2147483648, "wide"),),
    }

    attrs_field = _delta_field(_latest_delta_schema(delta_path), "attrs")
    type_changes = attrs_field["metadata"]["delta.typeChanges"]
    assert type_changes[-1]["fromType"] == "integer"
    assert type_changes[-1]["toType"] == "long"
    assert type_changes[-1]["fieldPath"] == "key"


def test_delta_schema_merge_array_element_type_widening(spark, tmp_path):
    """mergeSchema records type widening metadata for array element promotion."""
    delta_path = tmp_path / "delta_array_element_type_widening"

    initial_schema = StructType(
        [
            StructField("batch_id", IntegerType(), True),
            StructField("readings", ArrayType(IntegerType()), True),
        ]
    )
    initial_data = [
        Row(batch_id=1, readings=[3, 5, 8]),
        Row(batch_id=2, readings=[13]),
    ]
    df1 = spark.createDataFrame(initial_data, schema=initial_schema)
    df1.createOrReplaceTempView("_tw_array_element_initial")
    spark.sql("DROP TABLE IF EXISTS delta_merge_array_element_type_widening_tbl")
    spark.sql(
        f"""
        CREATE TABLE delta_merge_array_element_type_widening_tbl
        USING DELTA
        LOCATION '{escape_sql_string_literal(str(delta_path))}'
        TBLPROPERTIES ('delta.enableTypeWidening' = 'true')
        AS SELECT * FROM _tw_array_element_initial
        """  # noqa: S608
    )

    widened_schema = StructType(
        [
            StructField("batch_id", IntegerType(), True),
            StructField("readings", ArrayType(LongType()), True),
        ]
    )
    widened_data = [Row(batch_id=3, readings=[2147483648, -2147483649])]
    spark.createDataFrame(widened_data, schema=widened_schema).write.format("delta").mode("append").option(
        "mergeSchema", "true"
    ).save(str(delta_path))

    result_df = spark.read.format("delta").load(str(delta_path)).orderBy("batch_id")
    assert result_df.schema["readings"].dataType == ArrayType(LongType())
    assert [(row.batch_id, row.readings) for row in result_df.collect()] == [
        (1, [3, 5, 8]),
        (2, [13]),
        (3, [2147483648, -2147483649]),
    ]

    readings_field = _delta_field(_latest_delta_schema(delta_path), "readings")
    type_changes = readings_field["metadata"]["delta.typeChanges"]
    assert type_changes[-1]["fromType"] == "integer"
    assert type_changes[-1]["toType"] == "long"
    assert type_changes[-1]["fieldPath"] == "element"


def test_delta_schema_merge_type_widening_requires_table_property(spark, tmp_path):
    """mergeSchema rejects widening existing columns unless type widening is enabled."""
    delta_path = tmp_path / "delta_type_widening_disabled"

    initial_schema = StructType([StructField("id", IntegerType(), True)])
    spark.createDataFrame([Row(id=1)], schema=initial_schema).write.format("delta").mode("overwrite").save(
        str(delta_path)
    )

    widened_schema = StructType([StructField("id", LongType(), True)])
    widened_df = spark.createDataFrame([Row(id=2)], schema=widened_schema)
    with pytest.raises(Exception, match=r"(?i)(type widening|enableTypeWidening|schema)"):
        widened_df.write.format("delta").mode("append").option("mergeSchema", "true").save(str(delta_path))


@pytest.mark.parametrize("session_timezone", ["America/Los_Angeles"], indirect=True)
@pytest.mark.parametrize("enable_type_widening", [False, True], ids=["widening_off", "widening_on"])
def test_delta_schema_merge_rejects_timestamp_ntz_ltz_mismatch(spark, tmp_path, session_timezone, enable_type_widening):
    """mergeSchema must reject TIMESTAMP_NTZ <-> TIMESTAMP writes in both directions and nested structs."""
    _ = session_timezone
    tbl_props = "TBLPROPERTIES ('delta.enableTypeWidening' = 'true')" if enable_type_widening else ""
    cases = [
        (
            "ntz_into_ltz",
            "ts TIMESTAMP",
            "SELECT TIMESTAMP_NTZ '2025-01-15 12:00:00' AS ts",
        ),
        (
            "ltz_into_ntz",
            "ts TIMESTAMP_NTZ",
            "SELECT TIMESTAMP '2025-01-15 12:00:00+00:00' AS ts",
        ),
        (
            "nested_ntz_into_ltz",
            "payload STRUCT<ts: TIMESTAMP>",
            "SELECT named_struct('ts', TIMESTAMP_NTZ '2025-01-15 12:00:00') AS payload",
        ),
        (
            "nested_ltz_into_ntz",
            "payload STRUCT<ts: TIMESTAMP_NTZ>",
            "SELECT named_struct('ts', TIMESTAMP '2025-01-15 12:00:00+00:00') AS payload",
        ),
    ]

    for suffix, ddl, input_sql in cases:
        delta_path = tmp_path / f"delta_ts_mismatch_{suffix}_{enable_type_widening}"
        table_name = f"delta_ts_mismatch_{suffix}_{'on' if enable_type_widening else 'off'}"
        spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()
        try:
            spark.sql(
                f"CREATE TABLE {table_name} ({ddl}) USING DELTA "
                f"LOCATION '{escape_sql_string_literal(str(delta_path))}' {tbl_props}"
            ).collect()
            with pytest.raises(Exception, match=r"(?i)(incompatible|schema evolution|cannot merge)"):
                spark.sql(input_sql).write.format("delta").mode("append").option("mergeSchema", "true").save(
                    str(delta_path)
                )
            assert [p.name for p in sorted((delta_path / "_delta_log").glob("*.json"))] == [
                "00000000000000000000.json"
            ], suffix
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()


@pytest.mark.parametrize("session_timezone", ["America/Los_Angeles"], indirect=True)
def test_delta_schema_merge_same_kind_timestamps_and_date_widening(spark, tmp_path, session_timezone):
    """Same-kind timestamp merges and enabled DATE -> TIMESTAMP_NTZ widening continue to succeed."""
    _ = session_timezone

    # 1. Same-kind TIMESTAMP -> TIMESTAMP with mergeSchema succeeds.
    ltz_path = tmp_path / "delta_same_kind_ltz"
    ltz_table = "delta_same_kind_ltz_tbl"
    spark.sql(f"DROP TABLE IF EXISTS {ltz_table}").collect()
    try:
        spark.sql(
            f"CREATE TABLE {ltz_table} (id INT, ts TIMESTAMP) USING DELTA "
            f"LOCATION '{escape_sql_string_literal(str(ltz_path))}'"
        ).collect()
        spark.sql(f"INSERT INTO {ltz_table} VALUES (1, TIMESTAMP '2025-01-15 12:00:00+00:00')").collect()  # noqa: S608
        spark.sql("SELECT 2 AS id, TIMESTAMP '2025-01-16 12:00:00+00:00' AS ts").write.format("delta").mode(
            "append"
        ).option("mergeSchema", "true").save(str(ltz_path))

        ltz_df = spark.read.format("delta").load(str(ltz_path)).orderBy("id")
        assert isinstance(ltz_df.schema["ts"].dataType, TimestampType)
        assert [
            (row.id, row.ts_epoch) for row in ltz_df.selectExpr("id", "unix_timestamp(ts) AS ts_epoch").collect()
        ] == [
            (1, int(datetime(2025, 1, 15, 12, 0, tzinfo=timezone.utc).timestamp())),
            (2, int(datetime(2025, 1, 16, 12, 0, tzinfo=timezone.utc).timestamp())),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {ltz_table}").collect()

    # 2. Same-kind TIMESTAMP_NTZ -> TIMESTAMP_NTZ with mergeSchema succeeds.
    ntz_path = tmp_path / "delta_same_kind_ntz"
    ntz_table = "delta_same_kind_ntz_tbl"
    spark.sql(f"DROP TABLE IF EXISTS {ntz_table}").collect()
    try:
        spark.sql(
            f"CREATE TABLE {ntz_table} (id INT, ts TIMESTAMP_NTZ) USING DELTA "
            f"LOCATION '{escape_sql_string_literal(str(ntz_path))}'"
        ).collect()
        spark.sql(f"INSERT INTO {ntz_table} VALUES (1, TIMESTAMP_NTZ '2025-01-15 12:00:00')").collect()  # noqa: S608
        spark.sql("SELECT 2 AS id, TIMESTAMP_NTZ '2025-01-16 13:30:00' AS ts").write.format("delta").mode(
            "append"
        ).option("mergeSchema", "true").save(str(ntz_path))

        ntz_df = spark.read.format("delta").load(str(ntz_path)).orderBy("id")
        assert isinstance(ntz_df.schema["ts"].dataType, TimestampNTZType)
        assert [(row.id, row.ts) for row in ntz_df.collect()] == [
            (1, datetime(2025, 1, 15, 12, 0)),  # noqa: DTZ001
            (2, datetime(2025, 1, 16, 13, 30)),  # noqa: DTZ001
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {ntz_table}").collect()

    # 3. DATE -> TIMESTAMP_NTZ widens when delta.enableTypeWidening=true (and timestampNtz supported),
    # while DATE -> TIMESTAMP (LTZ) is rejected.
    date_path = tmp_path / "delta_date_to_ntz_widening"
    date_table = "delta_date_to_ntz_widening_tbl"
    spark.sql(f"DROP TABLE IF EXISTS {date_table}").collect()
    try:
        spark.sql(
            f"""
            CREATE TABLE {date_table} (id INT, d DATE)
            USING DELTA
            LOCATION '{escape_sql_string_literal(str(date_path))}'
            TBLPROPERTIES (
              'delta.enableTypeWidening' = 'true',
              'delta.feature.timestampNtz' = 'supported'
            )
            """
        ).collect()
        spark.sql(f"INSERT INTO {date_table} VALUES (1, DATE '2025-01-10')").collect()  # noqa: S608

        with pytest.raises(Exception, match=r"(?i)(incompatible|schema evolution|cannot merge)"):
            spark.sql("SELECT 2 AS id, TIMESTAMP '2025-01-15 12:00:00+00:00' AS d").write.format("delta").mode(
                "append"
            ).option("mergeSchema", "true").save(str(date_path))

        spark.sql("SELECT 2 AS id, TIMESTAMP_NTZ '2025-01-15 12:30:00' AS d").write.format("delta").mode(
            "append"
        ).option("mergeSchema", "true").save(str(date_path))

        widened_df = spark.read.format("delta").load(str(date_path)).orderBy("id")
        assert isinstance(widened_df.schema["d"].dataType, TimestampNTZType)
        assert [(row.id, row.d) for row in widened_df.collect()] == [
            (1, datetime(2025, 1, 10, 0, 0)),  # noqa: DTZ001
            (2, datetime(2025, 1, 15, 12, 30)),  # noqa: DTZ001
        ]
        d_field = _delta_field(_latest_delta_schema(date_path), "d")
        type_changes = d_field["metadata"]["delta.typeChanges"]
        assert type_changes[-1]["fromType"] == "date"
        assert type_changes[-1]["toType"] == "timestamp_ntz"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {date_table}").collect()

    # 4. DATE -> TIMESTAMP_NTZ is rejected when delta.enableTypeWidening is not enabled.
    date_no_tw_path = tmp_path / "delta_date_to_ntz_no_widening"
    date_no_tw_table = "delta_date_to_ntz_no_widening_tbl"
    spark.sql(f"DROP TABLE IF EXISTS {date_no_tw_table}").collect()
    try:
        spark.sql(
            f"CREATE TABLE {date_no_tw_table} (id INT, d DATE) USING DELTA "
            f"LOCATION '{escape_sql_string_literal(str(date_no_tw_path))}'"
        ).collect()
        with pytest.raises(Exception, match=r"(?i)(type widening|enableTypeWidening|schema)"):
            spark.sql("SELECT 2 AS id, TIMESTAMP_NTZ '2025-01-15 12:30:00' AS d").write.format("delta").mode(
                "append"
            ).option("mergeSchema", "true").save(str(date_no_tw_path))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {date_no_tw_table}").collect()


def test_delta_partition_by_case_preservation_and_locale_root(spark, tmp_path):
    """DataFrameWriter.partitionBy matches case-insensitively, preserves canonical schema casing
    in metaData.partitionColumns across create and append, and keeps Locale.ROOT (i/U+0130, I/U+0131, S/U+017F) distinct."""
    delta_path = tmp_path / "delta_part_case_preserve"
    df_init = spark.createDataFrame([(1, "north"), (2, "south")], ["Id", "ÉclairPart"])
    df_init.write.format("delta").partitionBy("éclairpart").save(str(delta_path))

    latest_meta = next(a["metaData"] for a in reversed(_delta_log_actions(delta_path)) if "metaData" in a)
    assert latest_meta["partitionColumns"] == ["ÉclairPart"]

    # Subsequent append specifying lowercase `éclairpart` preserves canonical `ÉclairPart`,
    # and appending uppercase `ÉCLAIRPART` without `.partitionBy(...)` also preserves `ÉclairPart`.
    df_append = spark.createDataFrame([(3, "east")], ["id", "éclairpart"])
    df_append.write.format("delta").mode("append").partitionBy("éclairpart").save(str(delta_path))
    df_no_part_opt = spark.createDataFrame([(4, "west")], ["ID", "ÉCLAIRPART"])
    df_no_part_opt.write.format("delta").mode("append").save(str(delta_path))
    latest_meta_after = next(a["metaData"] for a in reversed(_delta_log_actions(delta_path)) if "metaData" in a)
    assert latest_meta_after["partitionColumns"] == ["ÉclairPart"]
    rows = spark.read.format("delta").load(str(delta_path)).orderBy("Id").collect()
    assert [(r.Id, r["ÉclairPart"]) for r in rows] == [(1, "north"), (2, "south"), (3, "east"), (4, "west")]

    # Under `spark.sql.caseSensitive = true`, Delta DataFrame `.partitionBy` and `.mode("append")`
    # still use Delta's `Locale.ROOT` case-insensitive column matching (`SchemaUtils` / `ImplicitMetadataOperation`).
    cs_prev = spark.conf.get("spark.sql.caseSensitive")
    cs_path = tmp_path / "delta_cs_true_df_write"
    try:
        spark.conf.set("spark.sql.caseSensitive", "true")
        spark.createDataFrame([(1, "v1")], ["Foo", "Bar"]).write.format("delta").partitionBy("foo").save(str(cs_path))
        spark.createDataFrame([(2, "v2")], ["foo", "BAR"]).write.format("delta").mode("append").save(str(cs_path))
        cs_rows = spark.read.format("delta").load(str(cs_path)).orderBy("Foo").collect()
        assert [(r.Foo, r.Bar) for r in cs_rows] == [(1, "v1"), (2, "v2")]
    finally:
        spark.conf.set("spark.sql.caseSensitive", cs_prev)

    # Negative `Locale.ROOT` DataFrame write & `ARRAY<STRUCT>` checks: Turkish dotless-i (`\u0131`),
    # Turkish dotted-I (`\u0130`), and Latin long-s (`\u017f`) must NOT match ASCII `i`/`I`/`s`/`S`.
    cm_locale_path = tmp_path / "delta_cm_locale_negative"
    (
        spark.createDataFrame([(1, 10, [Row(Id=100)])], "Id INT, Score INT, Arr ARRAY<STRUCT<Id: INT>>")
        .write.format("delta")
        .option("delta.columnMapping.mode", "name")
        .save(str(cm_locale_path))
    )
    for bad_df in (
        spark.createDataFrame([(2, 20)], "\u0131d INT, Score INT"),
        spark.createDataFrame([(2, 20)], "\u0130d INT, Score INT"),
        spark.createDataFrame([(2, 20)], "Id INT, \u017fcore INT"),
        spark.createDataFrame(
            [(2, 20, [(200,)])],
            "Id INT, Score INT, Arr ARRAY<STRUCT<\u0131d: INT>>",
        ),
    ):
        with pytest.raises(Exception, match=r"(?i)(schema|column|mismatch|cannot)"):
            bad_df.write.format("delta").mode("append").save(str(cm_locale_path))

    # With `mergeSchema=true`, `\u0131d` is added as a distinct column alongside `Id`.
    (
        spark.createDataFrame([(3, 30, 300)], "Id INT, Score INT, \u0131d INT")
        .write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(str(cm_locale_path))
    )
    cm_evolved = _latest_delta_schema(cm_locale_path)
    assert [f["name"] for f in cm_evolved["fields"]] == ["Id", "Score", "Arr", "\u0131d"]

    # With `overwriteSchema=true`, `(Id, \u0131d)` assigns distinct `delta.columnMapping.id` values.
    ow_locale_path = tmp_path / "delta_ow_locale_ids"
    (
        spark.createDataFrame([(1,)], "Id INT")
        .write.format("delta")
        .option("delta.columnMapping.mode", "name")
        .save(str(ow_locale_path))
    )
    (
        spark.createDataFrame([(10, 20)], "Id INT, \u0131d INT")
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(ow_locale_path))
    )
    ow_fields = _latest_delta_schema(ow_locale_path)["fields"]
    assert len(ow_fields) == 2
    assert ow_fields[0]["metadata"]["delta.columnMapping.id"] != ow_fields[1]["metadata"]["delta.columnMapping.id"]

    # `'delta.columnMapping.mode' = 'id'` preserves column IDs across case-insensitive top-level and nested writes.
    id_mode_path = tmp_path / "delta_id_mode_ci"
    (
        spark.createDataFrame([(1, Row(Alpha="a1", Beta=10))], "Id INT, Info STRUCT<Alpha: STRING, Beta: INT>")
        .write.format("delta")
        .option("delta.columnMapping.mode", "id")
        .save(str(id_mode_path))
    )
    id_before = _latest_delta_schema(id_mode_path)
    (
        spark.createDataFrame([(2, Row(BETA=20, ALPHA="a2"))], "id INT, info STRUCT<BETA: INT, ALPHA: STRING>")
        .write.format("delta")
        .mode("append")
        .save(str(id_mode_path))
    )
    id_after = _latest_delta_schema(id_mode_path)
    assert id_after == id_before
    id_rows = spark.read.format("delta").load(str(id_mode_path)).orderBy("Id").collect()
    assert [(r.Id, r.Info.Alpha, r.Info.Beta) for r in id_rows] == [(1, "a1", 10), (2, "a2", 20)]

    # Locale.ROOT distinct pairs (`i` vs U+0130) remain distinct under checkColumnNameDuplication,
    # while DELTA_COL_RESOLVER (`equalsIgnoreCase`) detects ambiguity when both exist and rejects
    # post-Unicode-13.0 Vithkuqi cross-case partition references on OpenJDK 17.
    locale_path = tmp_path / "delta_part_locale_root"
    df_locale = spark.createDataFrame([(1, 2, "a")], ["i", "\u0130", "v"])
    with pytest.raises(Exception, match=r"(?i)ambiguous"):
        (
            df_locale.write.format("delta")
            .option("delta.columnMapping.mode", "name")
            .partitionBy("\u0130")
            .save(str(locale_path))
        )

    vithkuqi_path = tmp_path / "delta_part_vithkuqi"
    df_vithkuqi = spark.createDataFrame([(1, "a")], ["\U00010570", "v"])
    with pytest.raises(Exception, match=r"(?i)(partition|not present|not found|missing)"):
        df_vithkuqi.write.format("delta").partitionBy("\U00010597").save(str(vithkuqi_path))


def test_delta_as_nullable_keeps_map_keys_non_null_and_overwrite_schema_hygiene(spark, tmp_path):
    """overwriteSchema=true strips stale column-level features, retains & enforces delta.constraints.*,
    reuses column-mapping IDs/physicalNames only for unchanged-type columns with monotonic maxColumnId,
    does not auto-upgrade timestampNtz, and syncs non-UC catalog columns & non-trailing partition order."""
    delta_path = tmp_path / "delta_overwrite_hygiene"
    table_name = "delta_overwrite_hygiene_tbl"
    spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              p STRING NOT NULL,
              keep_id INT NOT NULL DEFAULT 7,
              retype_col INT,
              gen INT GENERATED ALWAYS AS (keep_id + 1),
              nested STRUCT<unchanged: STRING, changed: INT>
            )
            USING DELTA
            PARTITIONED BY (p)
            LOCATION '{escape_sql_string_literal(str(delta_path))}'
            TBLPROPERTIES (
              'delta.columnMapping.mode' = 'name',
              'delta.feature.allowColumnDefaults' = 'supported',
              'delta.constraints.keep_positive' = 'keep_id > 0'
            )
            """
        ).collect()
        spark.sql(
            f"INSERT INTO {table_name} (p, keep_id, retype_col, nested) "  # noqa: S608
            "VALUES ('a', 10, 1, named_struct('unchanged', 'u1', 'changed', 5))"
        ).collect()

        before_schema = _latest_delta_schema(delta_path)
        before_keep = _delta_field(before_schema, "keep_id")
        before_retype = _delta_field(before_schema, "retype_col")
        before_nested_unchanged = _delta_field(_delta_field(before_schema, "nested")["type"], "unchanged")
        before_nested_changed = _delta_field(_delta_field(before_schema, "nested")["type"], "changed")
        before_meta = next(a["metaData"] for a in reversed(_delta_log_actions(delta_path)) if "metaData" in a)
        before_max_id = int(before_meta["configuration"]["delta.columnMapping.maxColumnId"])

        # Overwrite schema with non-trailing partition column `(p, keep_id, retype_col, mp, nested)`:
        # - `keep_id` keeps INT -> reuses (id, physicalName), loses DEFAULT 7 and NOT NULL
        # - `retype_col` changes INT -> STRING -> gets fresh (id, physicalName) > before_max_id
        # - `nested.unchanged` keeps STRING -> reuses nested (id, physicalName) even though `nested.changed` became BIGINT
        # - `mp` MAP<STRING, STRUCT<k: INT>> has non-null map key and nullable nested struct child
        overwrite_schema = StructType(
            [
                StructField("p", StringType(), False),
                StructField("keep_id", IntegerType(), False),
                StructField("retype_col", StringType(), False),
                StructField(
                    "mp",
                    MapType(
                        StringType(),
                        StructType([StructField("k", IntegerType(), False)]),
                        valueContainsNull=False,
                    ),
                    False,
                ),
                StructField(
                    "nested",
                    StructType(
                        [
                            StructField("unchanged", StringType(), False),
                            StructField("changed", LongType(), False),
                        ]
                    ),
                    False,
                ),
            ]
        )

        # Retained CHECK constraint `keep_id > 0` must still reject violating rows during overwriteSchema=true!
        bad_df = spark.createDataFrame(
            [("b", 0, "bad", {"x": Row(k=1)}, Row(unchanged="u", changed=9))],
            schema=overwrite_schema,
        )
        with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
            bad_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy(
                "p"
            ).saveAsTable(table_name)

        good_df = spark.createDataFrame(
            [("b", 25, "now_str", {"x": Row(k=1)}, Row(unchanged="u2", changed=99))],
            schema=overwrite_schema,
        )
        good_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("p").saveAsTable(
            table_name
        )

        after_schema = _latest_delta_schema(delta_path)
        after_keep = _delta_field(after_schema, "keep_id")
        after_retype = _delta_field(after_schema, "retype_col")
        after_mp = _delta_field(after_schema, "mp")
        after_nested_unchanged = _delta_field(_delta_field(after_schema, "nested")["type"], "unchanged")
        after_nested_changed = _delta_field(_delta_field(after_schema, "nested")["type"], "changed")
        after_meta = next(a["metaData"] for a in reversed(_delta_log_actions(delta_path)) if "metaData" in a)
        after_max_id = int(after_meta["configuration"]["delta.columnMapping.maxColumnId"])

        assert after_keep["nullable"] is True
        assert "CURRENT_DEFAULT" not in after_keep["metadata"]
        assert after_keep["metadata"]["delta.columnMapping.id"] == before_keep["metadata"]["delta.columnMapping.id"]
        assert (
            after_keep["metadata"]["delta.columnMapping.physicalName"]
            == before_keep["metadata"]["delta.columnMapping.physicalName"]
        )

        assert after_retype["metadata"]["delta.columnMapping.id"] > before_max_id
        assert (
            after_retype["metadata"]["delta.columnMapping.physicalName"]
            != before_retype["metadata"]["delta.columnMapping.physicalName"]
        )
        assert (
            after_nested_unchanged["metadata"]["delta.columnMapping.id"]
            == before_nested_unchanged["metadata"]["delta.columnMapping.id"]
        )
        assert (
            after_nested_changed["metadata"]["delta.columnMapping.id"]
            != before_nested_changed["metadata"]["delta.columnMapping.id"]
        )
        assert after_max_id > before_max_id

        # Map valueContainsNull and nested struct child became nullable while Map keyType remains string.
        assert after_mp["type"]["keyType"] == "string"
        assert after_mp["type"]["valueContainsNull"] is True
        assert after_mp["type"]["valueType"]["fields"][0]["nullable"] is True

        # Post-commit non-UC catalog sync preserves exact non-trailing partition column order `(p, keep_id, ...)`.
        assert spark.table(table_name).columns == ["p", "keep_id", "retype_col", "mp", "nested"]

        # overwriteSchema with TIMESTAMP_NTZ on a legacy (1, 2) table without timestampNtz
        # does NOT auto-upgrade protocol to (3, 7) timestampNtz.
        legacy_path = tmp_path / "delta_no_auto_ntz_upgrade"
        spark.createDataFrame([(1, "a")], ["id", "name"]).write.format("delta").save(str(legacy_path))
        ntz_df = spark.sql("SELECT 1 AS id, TIMESTAMP_NTZ '2025-01-01 00:00:00' AS ts")
        with pytest.raises(Exception, match=r"(?i)timestampNtz"):
            ntz_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(str(legacy_path))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()


def test_delta_replace_where_with_merge_schema_and_type_widening(spark, tmp_path):
    """replaceWhere + mergeSchema=true evolves widened columns and newly added columns before
    compiling the predicate and unioning surviving rows."""
    delta_path = tmp_path / "delta_replace_where_evolve"
    table_name = "delta_replace_where_evolve_tbl"
    spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id INT,
              grp STRING
            )
            USING DELTA
            LOCATION '{escape_sql_string_literal(str(delta_path))}'
            TBLPROPERTIES (
              'delta.columnMapping.mode' = 'name',
              'delta.enableTypeWidening' = 'true',
              'delta.enableChangeDataFeed' = 'true'
            )
            """
        ).collect()
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'keep'), (2, 'replace')").collect()  # noqa: S608

        replacement = spark.sql("SELECT CAST(3000000000 AS BIGINT) AS ID, 'replace' AS GRP, 'brand_new' AS extra")
        (
            replacement.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", "grp = 'replace'")
            .option("mergeSchema", "true")
            .save(str(delta_path))
        )

        rows = spark.read.format("delta").load(str(delta_path)).orderBy("id").collect()
        assert [(r.id, r.grp, r.extra) for r in rows] == [
            (1, "keep", None),
            (3000000000, "replace", "brand_new"),
        ]

        # Change Data Feed at version 2 records the `replaceWhere` delete + insert cleanly.
        cdf_sql = (
            f"SELECT id, grp, extra, _change_type FROM table_changes('{table_name}', 2) "  # noqa: S608
            "ORDER BY _change_type, id"
        )
        cdf_rows = spark.sql(cdf_sql).collect()
        assert [(r.id, r.grp, r.extra, r["_change_type"]) for r in cdf_rows] == [
            (2, "replace", None, "delete"),
            (3000000000, "replace", "brand_new", "insert"),
        ]

        # `replaceWhere` on a column-mapped table containing `MAP<STRING, STRUCT<a: BIGINT>>`
        # aligns physical nested struct metadata across surviving and replacement rows.
        map_rw_path = tmp_path / "delta_replace_where_cm_map_struct"
        map_rw_tbl = "delta_replace_where_cm_map_struct_tbl"
        spark.sql(f"DROP TABLE IF EXISTS {map_rw_tbl}").collect()
        try:
            spark.sql(
                f"""
                CREATE TABLE {map_rw_tbl} (
                  grp STRING,
                  m MAP<STRING, STRUCT<a: BIGINT>>
                )
                USING DELTA
                LOCATION '{escape_sql_string_literal(str(map_rw_path))}'
                TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
                """
            ).collect()
            spark.sql(
                f"""
                INSERT INTO {map_rw_tbl} VALUES
                  ('keep', map('k1', named_struct('a', 10L))),
                  ('swap', map('k2', named_struct('a', 20L)))
                """  # noqa: S608
            ).collect()
            (
                spark.sql("SELECT 'swap' AS grp, map('k3', named_struct('a', 30L)) AS m")
                .write.format("delta")
                .mode("overwrite")
                .option("replaceWhere", "grp = 'swap'")
                .save(str(map_rw_path))
            )
            map_rows = spark.sql(f"SELECT grp, m FROM {map_rw_tbl} ORDER BY grp").collect()  # noqa: S608
            assert map_rows == [
                Row(grp="keep", m={"k1": Row(a=10)}),
                Row(grp="swap", m={"k3": Row(a=30)}),
            ]
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {map_rw_tbl}").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()


def test_delta_mixed_non_float_and_float_parquet_filter_preserves_nan_and_neg_zero(spark, tmp_path):
    """Mixed non-float + float filters prune non-float Parquet row groups while preserving
    Spark IEEE 754 `-0.0 == 0.0`, `-0.0` sign bit, and `NaN > finite` total-order semantics."""
    flt_path = tmp_path / "delta_float_safe_parquet_scan"
    for grp, rows_sql in (
        (
            "skip_grp",
            "(100, CAST('NaN' AS DOUBLE), named_struct('f', CAST('NaN' AS FLOAT)))",
        ),
        (
            "target",
            "(1, CAST('-0.0' AS DOUBLE), named_struct('f', CAST('-0.0' AS FLOAT))), "
            "(2, CAST('0.0' AS DOUBLE), named_struct('f', CAST('1.5' AS FLOAT))), "
            "(3, CAST('5.0' AS DOUBLE), named_struct('f', CAST('2.5' AS FLOAT))), "
            "(4, CAST('NaN' AS DOUBLE), named_struct('f', CAST('NaN' AS FLOAT)))",
        ),
    ):
        (
            spark.sql(f"SELECT '{grp}' AS grp, * FROM VALUES {rows_sql} AS t(k, d, s)")  # noqa: S608
            .coalesce(1)
            .write.format("delta")
            .mode("append")
            .save(str(flt_path))
        )

    zero_rows = (
        spark.read.format("delta")
        .load(str(flt_path))
        .where("grp = 'target' AND k <= 2 AND d = 0.0D")
        .select("k", "d")
        .orderBy("k")
        .collect()
    )
    assert [(r.k, math.copysign(1.0, r.d)) for r in zero_rows] == [(1, -1.0), (2, 1.0)]

    gt_rows = (
        spark.read.format("delta")
        .load(str(flt_path))
        .where("grp = 'target' AND k >= 2 AND d > 1.0D")
        .orderBy("k")
        .collect()
    )
    assert [r.k for r in gt_rows] == [3, 4]
    assert gt_rows[0].d == 5.0
    assert math.isnan(gt_rows[1].d)

    nested_nan = (
        spark.read.format("delta").load(str(flt_path)).where("grp = 'target' AND s.f = CAST('NaN' AS FLOAT)").collect()
    )
    assert [r.k for r in nested_nan] == [4]
    assert math.isnan(nested_nan[0].s.f)

    empty_rows = spark.read.format("delta").load(str(flt_path)).where("grp = 'nonexistent' AND d > 0.0D").collect()
    assert empty_rows == []


def test_delta_merge_schema_rejects_dependent_expressions_and_variant_struct_aliasing(spark, tmp_path):
    """mergeSchema=true rejects widening CHECK-referenced columns, generated-column base columns,
    and generated columns themselves with exact Delta error classes, and rejects evolving
    VARIANT <-> STRUCT<metadata: BINARY, value: BINARY>."""
    dep_path = tmp_path / "delta_merge_dep_errors"
    dep_tbl = "delta_merge_dep_errors_tbl"
    var_path = tmp_path / "delta_merge_variant_struct_reject"
    var_tbl = "delta_merge_variant_struct_reject_tbl"
    spark.sql(f"DROP TABLE IF EXISTS {dep_tbl}").collect()
    spark.sql(f"DROP TABLE IF EXISTS {var_tbl}").collect()
    try:
        spark.sql(
            f"""
            CREATE TABLE {dep_tbl} (
              checked_col INT,
              base_col INT,
              gen_col INT GENERATED ALWAYS AS (base_col + 1)
            )
            USING DELTA
            LOCATION '{escape_sql_string_literal(str(dep_path))}'
            TBLPROPERTIES (
              'delta.enableTypeWidening' = 'true',
              'delta.constraints.chk_pos' = 'checked_col > 0'
            )
            """
        ).collect()

        with pytest.raises(Exception, match="DELTA_CONSTRAINT_DATA_TYPE_MISMATCH"):
            (
                spark.sql("SELECT CAST(10 AS BIGINT) AS checked_col, 1 AS base_col")
                .write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .save(str(dep_path))
            )

        with pytest.raises(Exception, match="DELTA_GENERATED_COLUMNS_DATA_TYPE_MISMATCH"):
            (
                spark.sql("SELECT 1 AS checked_col, CAST(10 AS BIGINT) AS base_col")
                .write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .save(str(dep_path))
            )

        with pytest.raises(Exception, match="DELTA_GENERATED_COLUMNS_EXPR_TYPE_MISMATCH"):
            (
                spark.sql("SELECT 1 AS checked_col, 1 AS base_col, CAST(2 AS BIGINT) AS gen_col")
                .write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .save(str(dep_path))
            )

        spark.sql(
            f"""
            CREATE TABLE {var_tbl} (
              id INT,
              v VARIANT,
              s STRUCT<metadata: BINARY, value: BINARY>
            )
            USING DELTA
            LOCATION '{escape_sql_string_literal(str(var_path))}'
            """
        ).collect()

        with pytest.raises(Exception, match=r"(?i)(variant|incompatible|cannot)"):
            (
                spark.sql(
                    "SELECT 1 AS id, named_struct('metadata', X'01', 'value', X'00') AS v, "
                    "named_struct('metadata', X'01', 'value', X'00') AS s"
                )
                .write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .save(str(var_path))
            )

        with pytest.raises(Exception, match=r"(?i)(variant|incompatible|cannot)"):
            (
                spark.sql("SELECT 1 AS id, parse_json('1') AS v, parse_json('1') AS s")
                .write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .save(str(var_path))
            )
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {dep_tbl}").collect()
        spark.sql(f"DROP TABLE IF EXISTS {var_tbl}").collect()


def test_delta_replace_where_from_json_map_columns(spark, tmp_path):
    """Regression test for #3242: replaceWhere with map columns produced by from_json."""
    delta_path = tmp_path / "delta_replace_where_from_json_maps"
    schema_ddl = (
        "STRUCT<id: INT, m: MAP<STRING, STRING>, "
        "nested_m: MAP<STRING, MAP<STRING, STRING>>, "
        "arr_m: ARRAY<MAP<STRING, STRING>>, dt: STRING>"
    )

    def from_json_df(rows_json: list[str]):
        values = ", ".join(f"('{escape_sql_string_literal(raw)}')" for raw in rows_json)
        return spark.sql(
            f"""
            SELECT p.id, p.m, p.nested_m, p.arr_m, p.dt
            FROM (
                SELECT from_json(raw, '{schema_ddl}') AS p
                FROM VALUES {values} AS t(raw)
            )
            """  # noqa: S608
        )

    initial_df = from_json_df(
        [
            json.dumps(
                {
                    "id": 1,
                    "m": {"k": "old1"},
                    "nested_m": {"outer": {"inner": "old1"}},
                    "arr_m": [{"a": "old1"}],
                    "dt": "2026-12-02",
                }
            ),
            json.dumps(
                {
                    "id": 2,
                    "m": {"k": None},
                    "nested_m": {"outer": {"inner": None}},
                    "arr_m": [{"a": None}],
                    "dt": "2026-12-02",
                }
            ),
            json.dumps(
                {
                    "id": 3,
                    "m": {"k": "old3"},
                    "nested_m": {"outer": {"inner": "old3"}},
                    "arr_m": [{"a": "old3"}],
                    "dt": "2026-12-03",
                }
            ),
        ]
    )
    initial_df.write.format("delta").mode("append").partitionBy("dt").save(str(delta_path))

    # Whole-partition replaceWhere where maps come from from_json ("entries" vs Delta "key_value").
    whole_partition_df = from_json_df(
        [
            json.dumps(
                {
                    "id": 3,
                    "m": {"k": "new3"},
                    "nested_m": {"outer": {"inner": "new3"}},
                    "arr_m": [{"a": "new3"}, {"b": "extra"}],
                    "dt": "2026-12-03",
                }
            )
        ]
    )
    (
        whole_partition_df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", "dt = '2026-12-03'")
        .partitionBy("dt")
        .save(str(delta_path))
    )

    # Partial-partition replaceWhere so surviving rows (including null map values) are unioned with new rows.
    partial_partition_df = from_json_df(
        [
            json.dumps(
                {
                    "id": 1,
                    "m": {"k": "new1"},
                    "nested_m": {"outer": {"inner": "new1"}},
                    "arr_m": [{"a": "new1"}],
                    "dt": "2026-12-02",
                }
            )
        ]
    )
    (
        partial_partition_df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", "dt = '2026-12-02' AND id = 1")
        .partitionBy("dt")
        .save(str(delta_path))
    )

    result = spark.read.format("delta").load(str(delta_path)).orderBy("id").collect()
    assert [(r.id, r.m, r.nested_m, r.arr_m, r.dt) for r in result] == [
        (1, {"k": "new1"}, {"outer": {"inner": "new1"}}, [{"a": "new1"}], "2026-12-02"),
        (2, {"k": None}, {"outer": {"inner": None}}, [{"a": None}], "2026-12-02"),
        (3, {"k": "new3"}, {"outer": {"inner": "new3"}}, [{"a": "new3"}, {"b": "extra"}], "2026-12-03"),
    ]


@pytest.mark.parametrize("session_timezone", ["America/Los_Angeles"], indirect=True)
def test_delta_replace_where_preserves_session_timezone_for_timestamp_cast(spark, tmp_path, session_timezone):
    """replaceWhere casting NTZ -> UTC TIMESTAMP respects the active session timezone."""
    _ = session_timezone
    delta_path = tmp_path / "delta_replace_where_ntz_to_ltz_tz"

    base_schema = StructType(
        [
            StructField("id", IntegerType(), True),
            StructField("event_time", TimestampType(), True),
        ]
    )
    base_data = [
        Row(id=1, event_time=datetime(2024, 1, 15, 12, 0, tzinfo=timezone.utc)),
        Row(id=2, event_time=datetime(2024, 1, 15, 15, 0, tzinfo=timezone.utc)),
    ]
    spark.createDataFrame(base_data, schema=base_schema).write.format("delta").mode("overwrite").save(str(delta_path))

    ntz_schema = StructType(
        [
            StructField("id", IntegerType(), True),
            StructField("event_time", TimestampNTZType(), True),
        ]
    )
    # 2024-01-15 10:00:00 in America/Los_Angeles (UTC-8) == 2024-01-15 18:00:00 UTC.
    ntz_wall_clock = datetime(2024, 1, 15, 10, 0)  # noqa: DTZ001
    (
        spark.createDataFrame([Row(id=1, event_time=ntz_wall_clock)], schema=ntz_schema)
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", "id = 1")
        .save(str(delta_path))
    )

    result_df = spark.read.format("delta").load(str(delta_path)).orderBy("id")
    assert [(row.id, _as_utc(row.event_time)) for row in result_df.collect()] == [
        (1, datetime(2024, 1, 15, 18, 0, tzinfo=timezone.utc)),
        (2, datetime(2024, 1, 15, 15, 0, tzinfo=timezone.utc)),
    ]
