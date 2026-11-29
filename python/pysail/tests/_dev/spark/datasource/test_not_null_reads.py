# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: S608

from __future__ import annotations

import json
import uuid
from contextlib import contextmanager
from datetime import UTC, datetime
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyiceberg.avro.file import AvroOutputFile
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.schema import Schema as IcebergSchema
from pyiceberg.typedef import Record
from pyiceberg.types import IntegerType as IcebergIntegerType
from pyiceberg.types import NestedField
from pyiceberg.types import StructType as IcebergStructType
from pyspark.sql import Row
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    DataType,
    DecimalType,
    IntegerType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from pysail.testing.spark.utils.sql import escape_sql_string_literal

_TS_1 = datetime(2025, 1, 2, 3, 4, 5, tzinfo=UTC)
_TS_2 = datetime(2025, 6, 7, 8, 9, 10, tzinfo=UTC)
_TS_1_MICROS = int(_TS_1.timestamp() * 1_000_000)
_TS_2_MICROS = int(_TS_2.timestamp() * 1_000_000)


def _assert_all_nullable(dtype: DataType) -> None:
    if isinstance(dtype, StructType):
        for field in dtype.fields:
            assert field.nullable is True, f"expected nullable field {field.name!r}, got {field}"
            _assert_all_nullable(field.dataType)
    elif isinstance(dtype, ArrayType):
        assert dtype.containsNull is True, f"expected nullable array element, got {dtype}"
        _assert_all_nullable(dtype.elementType)
    elif isinstance(dtype, MapType):
        assert dtype.valueContainsNull is True, f"expected nullable map value, got {dtype}"
        _assert_all_nullable(dtype.keyType)
        _assert_all_nullable(dtype.valueType)


@contextmanager
def _temp_table(spark, prefix: str, ddl_template: str):
    name = f"{prefix}_{uuid.uuid4().hex[:8]}"
    spark.sql(ddl_template.format(name=name)).collect()
    try:
        yield name
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


@contextmanager
def _temp_view(spark, prefix: str, query: str):
    name = f"{prefix}_{uuid.uuid4().hex[:8]}"
    spark.sql(f"CREATE VIEW {name} AS {query}").collect()
    try:
        yield name
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {name}").collect()


def _write_arrow_ipc(path, table: pa.Table) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with pa.OSFile(str(path), "wb") as sink, pa.ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)


def _write_avro(path, schema: IcebergSchema, rows: list[Record]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with AvroOutputFile(PyArrowFileIO().new_output(str(path)), schema, "row") as writer:
        writer.write_block(rows)


def _assert_six_row_null_queries(spark, df, relation_name: str | None = None) -> None:
    """Assert Spark semantics on the 6-row dataset with 2 nulls in column `c`."""
    _assert_all_nullable(df.schema)

    if relation_name is None:
        view_name = f"nn_path_view_{uuid.uuid4().hex[:8]}"
        df.createOrReplaceTempView(view_name)
        rel = view_name
        drop_temp = True
    else:
        rel = relation_name
        drop_temp = False

    try:
        assert spark.sql(f"SELECT count(c) AS cnt FROM {rel}").collect() == [Row(cnt=4)]
        assert spark.sql(f"SELECT count(*) AS cnt FROM {rel} WHERE c IS NULL").collect() == [Row(cnt=2)]
        assert spark.sql(f"SELECT k, c = c AS eq FROM {rel} ORDER BY k").collect() == [
            Row(k=1, eq=True),
            Row(k=2, eq=None),
            Row(k=3, eq=True),
            Row(k=4, eq=None),
            Row(k=5, eq=True),
            Row(k=6, eq=True),
        ]
        assert df.na.drop().count() == 4
        assert [
            row.asDict(recursive=True) for row in spark.sql(f"SELECT k, struct(c) AS s FROM {rel} ORDER BY k").collect()
        ] == [
            {"k": 1, "s": {"c": 10}},
            {"k": 2, "s": {"c": None}},
            {"k": 3, "s": {"c": 30}},
            {"k": 4, "s": {"c": None}},
            {"k": 5, "s": {"c": 50}},
            {"k": 6, "s": {"c": 60}},
        ]
        assert df.na.fill({"c": -1}).orderBy("k").select("k", "c").collect() == [
            Row(k=1, c=10),
            Row(k=2, c=-1),
            Row(k=3, c=30),
            Row(k=4, c=-1),
            Row(k=5, c=50),
            Row(k=6, c=60),
        ]
        assert spark.sql(f"SELECT k, coalesce(c, -1) AS v FROM {rel} ORDER BY k").collect() == [
            Row(k=1, v=10),
            Row(k=2, v=-1),
            Row(k=3, v=30),
            Row(k=4, v=-1),
            Row(k=5, v=50),
            Row(k=6, v=60),
        ]
        grouped = {row.c: row.cnt for row in spark.sql(f"SELECT c, count(*) AS cnt FROM {rel} GROUP BY c").collect()}
        assert grouped == {10: 1, 30: 1, 50: 1, 60: 1, None: 2}
        agg = spark.sql(f"SELECT collect_list(c) AS lst, collect_set(c) AS st FROM {rel}").collect()[0]
        assert sorted(agg.lst) == [10, 30, 50, 60]
        assert sorted(agg.st) == [10, 30, 50, 60]
    finally:
        if drop_temp:
            spark.catalog.dropTempView(rel)


# ---------------------------------------------------------------------------
# Type conversions on non-null data backed by nullable files
# ---------------------------------------------------------------------------

_CONVERSION_READ_SCHEMA = StructType(
    [
        StructField("k", IntegerType(), False),
        StructField("w", LongType(), False),
        StructField("d", DecimalType(18, 2), False),
        StructField(
            "c",
            StructType([StructField("y", TimestampType(), False), StructField("z", LongType(), False)]),
            False,
        ),
        StructField("arr", ArrayType(LongType(), containsNull=False), False),
        StructField("mp", MapType(StringType(), LongType(), valueContainsNull=False), False),
    ]
)

_CONVERSION_EXPECTED_ROWS = [
    Row(k=1, w=100, d=Decimal("12.34"), us=_TS_1_MICROS, z=10, arr=[1, 2], mp={"a": 7}),
    Row(k=2, w=200, d=Decimal("56.78"), us=_TS_2_MICROS, z=20, arr=[3], mp={"b": 8}),
]


def _build_conversion_arrow_table() -> pa.Table:
    arrow_schema = pa.schema(
        [
            pa.field("k", pa.int32(), nullable=True),
            pa.field("w", pa.int32(), nullable=True),
            pa.field("d", pa.decimal128(5, 2), nullable=True),
            pa.field(
                "c",
                pa.struct(
                    [
                        pa.field("y", pa.timestamp("us", tz="UTC"), nullable=True),
                        pa.field("z", pa.int32(), nullable=True),
                    ]
                ),
                nullable=True,
            ),
            pa.field("arr", pa.list_(pa.field("item", pa.int32(), nullable=True)), nullable=True),
            pa.field("mp", pa.map_(pa.string(), pa.field("value", pa.int32(), nullable=True)), nullable=True),
        ]
    )
    return pa.Table.from_pylist(
        [
            {"k": 1, "w": 100, "d": Decimal("12.34"), "c": {"y": _TS_1, "z": 10}, "arr": [1, 2], "mp": {"a": 7}},
            {"k": 2, "w": 200, "d": Decimal("56.78"), "c": {"y": _TS_2, "z": 20}, "arr": [3], "mp": {"b": 8}},
        ],
        schema=arrow_schema,
    )


def _assert_conversion_reads(spark, fmt: str, path, prefix: str) -> None:
    path_df = spark.read.format(fmt).schema(_CONVERSION_READ_SCHEMA).load(str(path))
    _assert_all_nullable(path_df.schema)
    assert (
        path_df.selectExpr("k", "w", "d", "unix_micros(c.y) AS us", "c.z AS z", "arr", "mp").orderBy("k").collect()
        == _CONVERSION_EXPECTED_ROWS
    )

    loc = escape_sql_string_literal(str(path))
    with _temp_table(
        spark,
        prefix,
        (
            "CREATE TABLE {name} ("
            "k INT NOT NULL, "
            "w BIGINT NOT NULL, "
            "d DECIMAL(18, 2) NOT NULL, "
            "c STRUCT<y: TIMESTAMP NOT NULL, z: BIGINT NOT NULL> NOT NULL, "
            "arr ARRAY<BIGINT> NOT NULL, "
            "mp MAP<STRING, BIGINT> NOT NULL"
            f") USING {fmt} LOCATION '{loc}'"
        ),
    ) as name:
        _assert_all_nullable(spark.table(name).schema)
        assert (
            spark.sql(f"SELECT k, w, d, unix_micros(c.y) AS us, c.z AS z, arr, mp FROM {name} ORDER BY k").collect()
            == _CONVERSION_EXPECTED_ROWS
        )


def test_parquet_struct_timestamp_not_null_conversion(spark, tmp_path):
    """Nullable Parquet struct with TIMESTAMP read via NOT NULL table DDL."""
    path = tmp_path / "parquet_struct_ts_not_null"
    write_schema = StructType(
        [
            StructField("k", IntegerType(), True),
            StructField(
                "c",
                StructType([StructField("y", TimestampType(), True), StructField("z", IntegerType(), True)]),
                True,
            ),
        ]
    )
    spark.createDataFrame(
        [(1, Row(y=_TS_1, z=10)), (2, Row(y=_TS_2, z=20))],
        schema=write_schema,
    ).write.parquet(str(path))

    loc = escape_sql_string_literal(str(path))
    with _temp_table(
        spark,
        "nn_pq_struct_ts",
        f"CREATE TABLE {{name}} (k INT, c STRUCT<y: TIMESTAMP, z: INT> NOT NULL) USING parquet LOCATION '{loc}'",
    ) as table:
        df = spark.table(table)
        _assert_all_nullable(df.schema)

        rows = spark.sql(f"SELECT k, c FROM {table} ORDER BY k").collect()
        assert len(rows) == 2
        assert [row.k for row in rows] == [1, 2]
        assert [row.c.z for row in rows] == [10, 20]
        assert spark.sql(f"SELECT k, unix_micros(c.y) AS us, c.z AS z FROM {table} ORDER BY k").collect() == [
            Row(k=1, us=_TS_1_MICROS, z=10),
            Row(k=2, us=_TS_2_MICROS, z=20),
        ]


def test_parquet_not_null_type_conversions_and_nested_types(spark, tmp_path):
    """Parquet INT->BIGINT, DECIMAL(5,2)->DECIMAL(18,2), and nested STRUCT/ARRAY/MAP NOT NULL."""
    path = tmp_path / "parquet_not_null_conversions"
    path.mkdir()
    pq.write_table(_build_conversion_arrow_table(), path / "part-0.parquet")
    _assert_conversion_reads(spark, "parquet", path, "nn_pq_conv")


def test_csv_and_json_not_null_type_conversions(spark, tmp_path):
    """CSV and JSON tables + path reads with NOT NULL schema conversions."""
    csv_dir = tmp_path / "csv_not_null_conv"
    csv_dir.mkdir()
    (csv_dir / "data.csv").write_text("1,100,12.34\n2,200,56.78\n", encoding="utf-8")

    csv_schema = StructType(
        [
            StructField("k", IntegerType(), False),
            StructField("w", LongType(), False),
            StructField("d", DecimalType(18, 2), False),
        ]
    )
    csv_path_df = spark.read.schema(csv_schema).csv(str(csv_dir))
    _assert_all_nullable(csv_path_df.schema)
    expected_csv = [Row(k=1, w=100, d=Decimal("12.34")), Row(k=2, w=200, d=Decimal("56.78"))]
    assert csv_path_df.orderBy("k").collect() == expected_csv

    csv_loc = escape_sql_string_literal(str(csv_dir))
    with _temp_table(
        spark,
        "nn_csv_conv",
        f"CREATE TABLE {{name}} (k INT NOT NULL, w BIGINT NOT NULL, d DECIMAL(18, 2) NOT NULL) USING csv LOCATION '{csv_loc}'",
    ) as name:
        _assert_all_nullable(spark.table(name).schema)
        assert spark.sql(f"SELECT k, w, d FROM {name} ORDER BY k").collect() == expected_csv

    json_dir = tmp_path / "json_not_null_conv"
    json_dir.mkdir()
    records = [
        {"k": 1, "w": 100, "d": "12.34", "c": {"y": "2025-01-02T03:04:05Z", "z": 10}, "arr": [1, 2], "mp": {"a": 7}},
        {"k": 2, "w": 200, "d": "56.78", "c": {"y": "2025-06-07T08:09:10Z", "z": 20}, "arr": [3], "mp": {"b": 8}},
    ]
    (json_dir / "data.json").write_text("\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8")
    _assert_conversion_reads(spark, "json", json_dir, "nn_json_conv")


@pytest.mark.spark(skip_if_jvm=True, reason="Arrow IPC format is a Sail extension")
def test_arrow_ipc_not_null_type_conversions(spark, tmp_path):
    """Arrow IPC files with nullable types read via NOT NULL schema conversions."""
    arrow_dir = tmp_path / "arrow_not_null_conv"
    _write_arrow_ipc(arrow_dir / "part-0.arrow", _build_conversion_arrow_table())
    _assert_conversion_reads(spark, "arrow", arrow_dir, "nn_arrow_conv")


@pytest.mark.spark(skip_if_jvm=True, reason="spark-avro module is not configured on default JVM Spark")
def test_avro_not_null_type_conversions(spark, tmp_path):
    """Avro files with nullable types read via NOT NULL schema conversions."""
    avro_dir = tmp_path / "avro_not_null_conv"
    write_schema = StructType(
        [
            StructField("k", IntegerType(), True),
            StructField("w", IntegerType(), True),
            StructField("d", DecimalType(5, 2), True),
            StructField(
                "c",
                StructType([StructField("y", TimestampType(), True), StructField("z", IntegerType(), True)]),
                True,
            ),
            StructField("arr", ArrayType(IntegerType(), containsNull=True), True),
            StructField("mp", MapType(StringType(), IntegerType(), valueContainsNull=True), True),
        ]
    )
    spark.createDataFrame(
        [
            (1, 100, Decimal("12.34"), Row(y=_TS_1, z=10), [1, 2], {"a": 7}),
            (2, 200, Decimal("56.78"), Row(y=_TS_2, z=20), [3], {"b": 8}),
        ],
        schema=write_schema,
    ).write.format("avro").save(str(avro_dir))
    _assert_conversion_reads(spark, "avro", avro_dir, "nn_avro_conv")


# ---------------------------------------------------------------------------
# Null values in columns declared NOT NULL
# ---------------------------------------------------------------------------


def test_parquet_nulls_in_not_null_column_and_view(spark, tmp_path):
    """6-row (2 nulls) table over Parquet, plus a view."""
    path = tmp_path / "parquet_nulls_six_rows"
    path.mkdir()
    table_data = pa.table(
        {
            "k": pa.array([1, 2, 3, 4, 5, 6], type=pa.int32()),
            "c": pa.array([10, None, 30, None, 50, 60], type=pa.int32()),
        }
    )
    pq.write_table(table_data, path / "part-0.parquet")

    non_null_schema = StructType([StructField("k", IntegerType(), False), StructField("c", IntegerType(), False)])
    _assert_six_row_null_queries(spark, spark.read.schema(non_null_schema).parquet(str(path)))

    loc = escape_sql_string_literal(str(path))
    with _temp_table(
        spark,
        "nn_pq_nulls",
        f"CREATE TABLE {{name}} (k INT NOT NULL, c INT NOT NULL) USING parquet LOCATION '{loc}'",
    ) as table:
        _assert_six_row_null_queries(spark, spark.table(table), table)

        with _temp_view(spark, "nn_pq_nulls_view", f"SELECT k, c FROM {table}") as view:
            _assert_six_row_null_queries(spark, spark.table(view), view)


def test_csv_and_json_nulls_in_not_null_column(spark, tmp_path):
    """6-row (2 nulls) dataset across CSV and JSON tables and path reads."""
    non_null_schema = StructType([StructField("k", IntegerType(), False), StructField("c", IntegerType(), False)])

    csv_dir = tmp_path / "csv_nulls"
    csv_dir.mkdir()
    (csv_dir / "data.csv").write_text("1,10\n2,\n3,30\n4,\n5,50\n6,60\n", encoding="utf-8")
    _assert_six_row_null_queries(spark, spark.read.schema(non_null_schema).csv(str(csv_dir)))

    csv_loc = escape_sql_string_literal(str(csv_dir))
    with _temp_table(
        spark,
        "nn_csv_nulls",
        f"CREATE TABLE {{name}} (k INT NOT NULL, c INT NOT NULL) USING csv LOCATION '{csv_loc}'",
    ) as name:
        _assert_six_row_null_queries(spark, spark.table(name), name)

    json_dir = tmp_path / "json_nulls"
    json_dir.mkdir()
    rows = [{"k": 1, "c": 10}, {"k": 2, "c": None}, {"k": 3, "c": 30}, {"k": 4}, {"k": 5, "c": 50}, {"k": 6, "c": 60}]
    (json_dir / "data.json").write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
    _assert_six_row_null_queries(spark, spark.read.schema(non_null_schema).json(str(json_dir)))

    json_loc = escape_sql_string_literal(str(json_dir))
    with _temp_table(
        spark,
        "nn_json_nulls",
        f"CREATE TABLE {{name}} (k INT NOT NULL, c INT NOT NULL) USING json LOCATION '{json_loc}'",
    ) as name:
        _assert_six_row_null_queries(spark, spark.table(name), name)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Sail preserves declared NOT NULL column metadata in catalog listColumns on file tables",
)
def test_catalog_list_columns_preserves_declared_not_null_metadata(spark, tmp_path):
    """Catalog listColumns keeps declared NOT NULL metadata while scan schemas widen to nullable."""
    pq_dir = tmp_path / "pq_meta"
    pq_dir.mkdir()
    pq.write_table(
        pa.table(
            {
                "k": pa.array([1], type=pa.int32()),
                "c": pa.array(
                    [{"y": _TS_1, "z": 10}], type=pa.struct([("y", pa.timestamp("us", tz="UTC")), ("z", pa.int32())])
                ),
            }
        ),
        pq_dir / "part-0.parquet",
    )
    pq_loc = escape_sql_string_literal(str(pq_dir))
    with _temp_table(
        spark,
        "nn_pq_meta",
        f"CREATE TABLE {{name}} (k INT NOT NULL, c STRUCT<y: TIMESTAMP, z: INT> NOT NULL) USING parquet LOCATION '{pq_loc}'",
    ) as table:
        cols = {col.name: col for col in spark.catalog.listColumns(table)}
        assert cols["k"].nullable is False
        assert cols["c"].nullable is False
        _assert_all_nullable(spark.table(table).schema)

    csv_dir = tmp_path / "csv_meta"
    csv_dir.mkdir()
    (csv_dir / "data.csv").write_text("1,10\n", encoding="utf-8")
    csv_loc = escape_sql_string_literal(str(csv_dir))
    with _temp_table(
        spark,
        "nn_csv_meta",
        f"CREATE TABLE {{name}} (k INT NOT NULL, c INT NOT NULL) USING csv LOCATION '{csv_loc}'",
    ) as table:
        cols = {col.name: col for col in spark.catalog.listColumns(table)}
        assert cols["k"].nullable is False
        assert cols["c"].nullable is False
        _assert_all_nullable(spark.table(table).schema)

    json_dir = tmp_path / "json_meta"
    json_dir.mkdir()
    (json_dir / "data.json").write_text('{"k": 1, "c": 10}\n', encoding="utf-8")
    json_loc = escape_sql_string_literal(str(json_dir))
    with _temp_table(
        spark,
        "nn_json_meta",
        f"CREATE TABLE {{name}} (k INT NOT NULL, c INT NOT NULL) USING json LOCATION '{json_loc}'",
    ) as table:
        cols = {col.name: col for col in spark.catalog.listColumns(table)}
        assert cols["k"].nullable is False
        assert cols["c"].nullable is False
        _assert_all_nullable(spark.table(table).schema)


@pytest.mark.spark(skip_if_jvm=True, reason="Arrow IPC format is a Sail extension")
def test_arrow_ipc_nulls_in_not_null_column(spark, tmp_path):
    """6-row (2 nulls) dataset over Arrow IPC table and path read."""
    arrow_dir = tmp_path / "arrow_nulls"
    table_data = pa.table(
        {
            "k": pa.array([1, 2, 3, 4, 5, 6], type=pa.int32()),
            "c": pa.array([10, None, 30, None, 50, 60], type=pa.int32()),
        }
    )
    _write_arrow_ipc(arrow_dir / "part-0.arrow", table_data)

    non_null_schema = StructType([StructField("k", IntegerType(), False), StructField("c", IntegerType(), False)])
    _assert_six_row_null_queries(spark, spark.read.format("arrow").schema(non_null_schema).load(str(arrow_dir)))

    loc = escape_sql_string_literal(str(arrow_dir))
    with _temp_table(
        spark,
        "nn_arrow_nulls",
        f"CREATE TABLE {{name}} (k INT NOT NULL, c INT NOT NULL) USING arrow LOCATION '{loc}'",
    ) as name:
        _assert_six_row_null_queries(spark, spark.table(name), name)


@pytest.mark.spark(skip_if_jvm=True, reason="spark-avro module is not configured on default JVM Spark")
def test_avro_nulls_in_not_null_column(spark, tmp_path):
    """6-row (2 nulls) dataset over Avro table and path read."""
    avro_dir = tmp_path / "avro_nulls"
    avro_schema = IcebergSchema(
        NestedField(1, "k", IcebergIntegerType(), required=False),
        NestedField(2, "c", IcebergIntegerType(), required=False),
    )
    _write_avro(
        avro_dir / "part-0.avro",
        avro_schema,
        [Record(1, 10), Record(2, None), Record(3, 30), Record(4, None), Record(5, 50), Record(6, 60)],
    )

    non_null_schema = StructType([StructField("k", IntegerType(), False), StructField("c", IntegerType(), False)])
    _assert_six_row_null_queries(spark, spark.read.format("avro").schema(non_null_schema).load(str(avro_dir)))

    loc = escape_sql_string_literal(str(avro_dir))
    with _temp_table(
        spark,
        "nn_avro_nulls",
        f"CREATE TABLE {{name}} (k INT NOT NULL, c INT NOT NULL) USING avro LOCATION '{loc}'",
    ) as name:
        _assert_six_row_null_queries(spark, spark.table(name), name)


def test_text_and_binary_file_not_null_schema_widened(spark, tmp_path):
    """Text and binaryFile sources widen NOT NULL schemas to nullable and read cleanly."""
    text_dir = tmp_path / "text_nn"
    text_dir.mkdir()
    (text_dir / "lines.txt").write_text("alpha\nbeta\n", encoding="utf-8")

    text_schema = StructType([StructField("value", StringType(), False)])
    text_df = spark.read.schema(text_schema).text(str(text_dir))
    _assert_all_nullable(text_df.schema)
    assert sorted(row.value for row in text_df.collect()) == ["alpha", "beta"]

    text_loc = escape_sql_string_literal(str(text_dir))
    with _temp_table(
        spark,
        "nn_text",
        f"CREATE TABLE {{name}} (value STRING NOT NULL) USING text LOCATION '{text_loc}'",
    ) as name:
        _assert_all_nullable(spark.table(name).schema)
        assert sorted(row.value for row in spark.sql(f"SELECT value FROM {name}").collect()) == ["alpha", "beta"]

    bin_dir = tmp_path / "binary_nn"
    bin_dir.mkdir()
    (bin_dir / "a.bin").write_bytes(b"hello")
    bin_schema = StructType(
        [
            StructField("path", StringType(), False),
            StructField("modificationTime", TimestampType(), False),
            StructField("length", LongType(), False),
            StructField("content", BinaryType(), False),
        ]
    )
    bin_df = spark.read.format("binaryFile").schema(bin_schema).load(str(bin_dir))
    _assert_all_nullable(bin_df.schema)
    bin_rows = bin_df.select("length", "content").collect()
    assert bin_rows == [Row(length=5, content=bytearray(b"hello"))] or bin_rows == [Row(length=5, content=b"hello")]

    bin_loc = escape_sql_string_literal(str(bin_dir))
    with _temp_table(
        spark,
        "nn_binary",
        (
            "CREATE TABLE {name} ("
            "path STRING NOT NULL, modificationTime TIMESTAMP NOT NULL, length BIGINT NOT NULL, content BINARY NOT NULL"
            f") USING binaryFile LOCATION '{bin_loc}'"
        ),
    ) as name:
        _assert_all_nullable(spark.table(name).schema)
        rows = spark.sql(f"SELECT length, content FROM {name}").collect()
        assert len(rows) == 1
        assert rows[0].length == 5
        assert bytes(rows[0].content) == b"hello"


def test_parquet_nested_nulls_and_missing_not_null_columns(spark, tmp_path):
    """Nested nulls inside STRUCT/ARRAY/MAP and missing NOT NULL columns return NULL cleanly."""
    path = tmp_path / "parquet_nested_and_missing"
    path.mkdir()
    arrow_schema = pa.schema(
        [
            pa.field("k", pa.int32(), nullable=True),
            pa.field(
                "s",
                pa.struct([pa.field("a", pa.int32(), nullable=True), pa.field("b", pa.string(), nullable=True)]),
                nullable=True,
            ),
            pa.field("arr", pa.list_(pa.field("item", pa.int32(), nullable=True)), nullable=True),
            pa.field("mp", pa.map_(pa.string(), pa.field("value", pa.int32(), nullable=True)), nullable=True),
        ]
    )
    table_data = pa.Table.from_pylist(
        [
            {"k": 1, "s": {"a": 10, "b": "ok"}, "arr": [1, None, 3], "mp": {"x": 1, "y": None}},
            {"k": 2, "s": {"a": None, "b": None}, "arr": [None], "mp": {"z": None}},
            {"k": 3, "s": None, "arr": None, "mp": None},
        ],
        schema=arrow_schema,
    )
    pq.write_table(table_data, path / "part-0.parquet")

    loc = escape_sql_string_literal(str(path))
    with _temp_table(
        spark,
        "nn_nested_missing",
        (
            "CREATE TABLE {name} ("
            "k INT NOT NULL, "
            "s STRUCT<a: INT NOT NULL, b: STRING NOT NULL> NOT NULL, "
            "arr ARRAY<INT> NOT NULL, "
            "mp MAP<STRING, INT> NOT NULL, "
            "missing_col INT NOT NULL, "
            "missing_struct STRUCT<x: INT NOT NULL> NOT NULL"
            f") USING parquet LOCATION '{loc}'"
        ),
    ) as name:
        df = spark.table(name)
        _assert_all_nullable(df.schema)

        rows = [row.asDict(recursive=True) for row in spark.sql(f"SELECT * FROM {name} ORDER BY k").collect()]
        assert rows == [
            {
                "k": 1,
                "s": {"a": 10, "b": "ok"},
                "arr": [1, None, 3],
                "mp": {"x": 1, "y": None},
                "missing_col": None,
                "missing_struct": None,
            },
            {
                "k": 2,
                "s": {"a": None, "b": None},
                "arr": [None],
                "mp": {"z": None},
                "missing_col": None,
                "missing_struct": None,
            },
            {
                "k": 3,
                "s": None,
                "arr": None,
                "mp": None,
                "missing_col": None,
                "missing_struct": None,
            },
        ]
        assert spark.sql(f"SELECT count(s.a) AS sa, count(missing_col) AS mc FROM {name}").collect() == [
            Row(sa=1, mc=0)
        ]
        assert spark.sql(f"SELECT count(*) AS cnt FROM {name} WHERE s.a IS NULL").collect() == [Row(cnt=2)]
        assert spark.sql(f"SELECT count(*) AS cnt FROM {name} WHERE missing_col IS NULL").collect() == [Row(cnt=3)]
        assert [
            row.asDict(recursive=True)
            for row in spark.sql(f"SELECT k, struct(s, missing_col) AS wrapped FROM {name} ORDER BY k").collect()
        ] == [
            {"k": 1, "wrapped": {"s": {"a": 10, "b": "ok"}, "missing_col": None}},
            {"k": 2, "wrapped": {"s": {"a": None, "b": None}, "missing_col": None}},
            {"k": 3, "wrapped": {"s": None, "missing_col": None}},
        ]


def _write_hive_default_partition_parquet(root) -> None:
    (root / "p=10").mkdir(parents=True)
    (root / "p=__HIVE_DEFAULT_PARTITION__").mkdir(parents=True)
    pq.write_table(pa.table({"k": pa.array([1, 3, 5, 6], type=pa.int32())}), root / "p=10" / "part-0.parquet")
    pq.write_table(
        pa.table({"k": pa.array([2, 4], type=pa.int32())}), root / "p=__HIVE_DEFAULT_PARTITION__" / "part-0.parquet"
    )


def test_parquet_hive_default_partition_not_null(spark, tmp_path):
    """Path read over __HIVE_DEFAULT_PARTITION__ with a NOT NULL partition column."""
    root = tmp_path / "hive_default_part"
    _write_hive_default_partition_parquet(root)

    non_null_schema = StructType([StructField("k", IntegerType(), False), StructField("p", IntegerType(), False)])
    path_df = spark.read.schema(non_null_schema).parquet(str(root))
    _assert_all_nullable(path_df.schema)
    assert path_df.filter("p IS NULL").orderBy("k").collect() == [Row(k=2, p=None), Row(k=4, p=None)]
    assert path_df.na.drop().count() == 4


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Sail widens NOT NULL partition columns and auto-discovers Hive partitions at LOCATION",
)
def test_parquet_hive_default_partition_not_null_catalog_table(spark, tmp_path):
    """Catalog partitioned table with __HIVE_DEFAULT_PARTITION__ on a NOT NULL partition column."""
    root = tmp_path / "hive_default_part_table"
    _write_hive_default_partition_parquet(root)

    loc = escape_sql_string_literal(str(root))
    with _temp_table(
        spark,
        "nn_hive_part",
        f"CREATE TABLE {{name}} (k INT NOT NULL, p INT NOT NULL) USING parquet PARTITIONED BY (p) LOCATION '{loc}'",
    ) as name:
        df = spark.table(name)
        _assert_all_nullable(df.schema)

        assert spark.sql(f"SELECT count(p) AS cnt FROM {name}").collect() == [Row(cnt=4)]
        assert spark.sql(f"SELECT count(*) AS cnt FROM {name} WHERE p IS NULL").collect() == [Row(cnt=2)]
        assert spark.sql(f"SELECT k, p = p AS eq FROM {name} ORDER BY k").collect() == [
            Row(k=1, eq=True),
            Row(k=2, eq=None),
            Row(k=3, eq=True),
            Row(k=4, eq=None),
            Row(k=5, eq=True),
            Row(k=6, eq=True),
        ]
        assert df.na.drop().count() == 4
        assert [
            row.asDict(recursive=True)
            for row in spark.sql(f"SELECT k, struct(p) AS s FROM {name} ORDER BY k").collect()
        ] == [
            {"k": 1, "s": {"p": 10}},
            {"k": 2, "s": {"p": None}},
            {"k": 3, "s": {"p": 10}},
            {"k": 4, "s": {"p": None}},
            {"k": 5, "s": {"p": 10}},
            {"k": 6, "s": {"p": 10}},
        ]


@pytest.mark.spark(skip_if_jvm=True, reason="Arrow IPC and spark-avro are Sail-tested extensions")
def test_arrow_and_avro_inferred_mixed_case_multi_file_reads(spark, tmp_path):
    """Multi-file mixed-case top-level and nested-struct Avro & Arrow reads honor caseSensitive."""
    arrow_dir = tmp_path / "arrow_mixed_case"
    f1_arrow = pa.table(
        {
            "k": pa.array([1], type=pa.int32()),
            "a": pa.array([10], type=pa.int32()),
            "s": pa.array([{"x": 10}], type=pa.struct([pa.field("x", pa.int32())])),
        }
    )
    f2_arrow = pa.table(
        {
            "k": pa.array([2], type=pa.int32()),
            "A": pa.array([20], type=pa.int32()),
            "s": pa.array([{"X": 20}], type=pa.struct([pa.field("X", pa.int32())])),
        }
    )
    _write_arrow_ipc(arrow_dir / "f1.arrow", f1_arrow)
    _write_arrow_ipc(arrow_dir / "f2.arrow", f2_arrow)

    avro_dir = tmp_path / "avro_mixed_case"
    avro_s1 = IcebergSchema(
        NestedField(1, "k", IcebergIntegerType(), required=False),
        NestedField(2, "a", IcebergIntegerType(), required=False),
        NestedField(
            3,
            "s",
            IcebergStructType(NestedField(4, "x", IcebergIntegerType(), required=False)),
            required=False,
        ),
    )
    avro_s2 = IcebergSchema(
        NestedField(1, "k", IcebergIntegerType(), required=False),
        NestedField(2, "A", IcebergIntegerType(), required=False),
        NestedField(
            3,
            "s",
            IcebergStructType(NestedField(4, "X", IcebergIntegerType(), required=False)),
            required=False,
        ),
    )
    _write_avro(avro_dir / "f1.avro", avro_s1, [Record(1, 10, Record(10))])
    _write_avro(avro_dir / "f2.avro", avro_s2, [Record(2, 20, Record(20))])

    prev_cs = spark.conf.get("spark.sql.caseSensitive")
    try:
        # caseSensitive=false: merges `a`/`A` and nested `s.x`/`s.X` into single fields without duplication.
        spark.conf.set("spark.sql.caseSensitive", "false")
        for fmt, directory in [("arrow", arrow_dir), ("avro", avro_dir)]:
            df = spark.read.format(fmt).load(str(directory))
            assert len(df.schema.fields) == 3, f"{fmt}: unexpected schema {df.schema}"
            s_field = next(f for f in df.schema.fields if f.name.lower() == "s")
            assert len(s_field.dataType.fields) == 1, f"{fmt}: duplicated struct fields {s_field}"
            assert df.selectExpr("k", "a", "s.x AS x").orderBy("k").collect() == [
                Row(k=1, a=10, x=10),
                Row(k=2, a=20, x=20),
            ]

        # caseSensitive=true: preserves distinct top-level and nested struct casings.
        spark.conf.set("spark.sql.caseSensitive", "true")
        for fmt, directory in [("arrow", arrow_dir), ("avro", avro_dir)]:
            df = spark.read.format(fmt).load(str(directory))
            assert len(df.schema.fields) == 4, f"{fmt}: unexpected cs schema {df.schema}"
            s_field = next(f for f in df.schema.fields if f.name == "s")
            assert {f.name for f in s_field.dataType.fields} == {"x", "X"}
            rows = [r.asDict(recursive=True) for r in df.orderBy("k").collect()]
            assert rows == [
                {"k": 1, "a": 10, "A": None, "s": {"x": 10, "X": None}},
                {"k": 2, "a": None, "A": 20, "s": {"x": None, "X": 20}},
            ]
    finally:
        spark.conf.set("spark.sql.caseSensitive", prev_cs)


@pytest.mark.spark(skip_if_jvm=True, reason="Arrow IPC format is a Sail extension")
def test_arrow_ipc_list_view_and_run_end_encoded_struct_reads(spark, tmp_path):
    """Arrow IPC ListView, LargeListView, and RunEndEncoded(Struct) cast cleanly to Spark types."""
    arrow_dir = tmp_path / "arrow_lv_ree"
    lv_arr = pa.array([[1, 2], [3]], type=pa.list_view(pa.int32()))
    llv_arr = pa.array([[4], [5, 6]], type=pa.large_list_view(pa.int32()))
    s_lv_arr = pa.StructArray.from_arrays([lv_arr], names=["arr"])
    ree_vals = pa.array([{"a": 10}, {"a": 20}], type=pa.struct([pa.field("a", pa.int32())]))
    ree_arr = pa.RunEndEncodedArray.from_arrays(pa.array([1, 2], type=pa.int32()), ree_vals)

    table = pa.table(
        {
            "k": pa.array([1, 2], type=pa.int32()),
            "lv": lv_arr,
            "llv": llv_arr,
            "s_lv": s_lv_arr,
            "ree_s": ree_arr,
        }
    )
    _write_arrow_ipc(arrow_dir / "part-0.arrow", table)

    schema = StructType(
        [
            StructField("k", IntegerType(), False),
            StructField("lv", ArrayType(LongType(), containsNull=False), False),
            StructField("llv", ArrayType(LongType(), containsNull=False), False),
            StructField(
                "s_lv",
                StructType([StructField("arr", ArrayType(LongType(), containsNull=False), False)]),
                False,
            ),
            StructField("ree_s", StructType([StructField("a", LongType(), False)]), False),
        ]
    )
    df = spark.read.format("arrow").schema(schema).load(str(arrow_dir))
    _assert_all_nullable(df.schema)
    rows = [r.asDict(recursive=True) for r in df.orderBy("k").collect()]
    assert rows == [
        {"k": 1, "lv": [1, 2], "llv": [4], "s_lv": {"arr": [1, 2]}, "ree_s": {"a": 10}},
        {"k": 2, "lv": [3], "llv": [5, 6], "s_lv": {"arr": [3]}, "ree_s": {"a": 20}},
    ]


def _assert_vector_udt_arrow_storage(pa_type: pa.DataType) -> None:
    assert pa.types.is_struct(pa_type), f"expected struct storage for VectorUDT, got {pa_type}"
    by_name = {pa_type.field(i).name: pa_type.field(i) for i in range(pa_type.num_fields)}
    assert by_name["type"].nullable is False, f"VectorUDT.type must stay non-nullable: {pa_type}"
    assert by_name["indices"].type.value_field.nullable is False, (
        f"VectorUDT.indices element must stay non-nullable: {pa_type}"
    )
    assert by_name["values"].type.value_field.nullable is False, (
        f"VectorUDT.values element must stay non-nullable: {pa_type}"
    )


def _assert_vector_udt_spark_metadata(udt_json: dict) -> None:
    assert udt_json["type"] == "udt"
    sql_type = udt_json["sqlType"]
    by_name = {f["name"]: f for f in sql_type["fields"]}
    assert by_name["type"]["nullable"] is False
    assert by_name["indices"]["type"]["containsNull"] is False
    assert by_name["values"]["type"]["containsNull"] is False


def test_spark_udt_not_null_reads_preserve_internal_sql_type(spark, tmp_path):
    """Explicit-schema Spark UDT reads widen outer nullability while keeping sqlType intact."""
    from pyspark.ml.linalg import Vectors, VectorUDT

    # 1. Top-level VectorUDT Parquet read with NOT NULL schema + top-level null.
    pq_src = tmp_path / "udt_top_src"
    write_schema = StructType([StructField("k", IntegerType(), True), StructField("v", VectorUDT(), True)])
    dense = Vectors.dense([1.0, 2.0])
    sparse = Vectors.sparse(3, [0, 2], [4.0, 5.0])
    spark.createDataFrame([(1, dense), (2, None), (3, sparse)], schema=write_schema).write.parquet(str(pq_src))

    read_schema = StructType([StructField("k", IntegerType(), False), StructField("v", VectorUDT(), False)])
    df = spark.read.schema(read_schema).parquet(str(pq_src))
    assert df.schema["k"].nullable is True
    assert df.schema["v"].nullable is True
    assert isinstance(df.schema["v"].dataType, VectorUDT)
    assert df.orderBy("k").collect() == [Row(k=1, v=dense), Row(k=2, v=None), Row(k=3, v=sparse)]

    view_name = f"nn_udt_view_{uuid.uuid4().hex[:8]}"
    df.createOrReplaceTempView(view_name)
    try:
        assert spark.sql(f"SELECT count(v) AS cnt FROM {view_name}").collect() == [Row(cnt=2)]
        assert spark.sql(f"SELECT count(*) AS cnt FROM {view_name} WHERE v IS NULL").collect() == [Row(cnt=1)]
        assert df.na.drop().count() == 2
    finally:
        spark.catalog.dropTempView(view_name)

    pq_out = tmp_path / "udt_top_out"
    df.write.parquet(str(pq_out))
    out_files = list(pq_out.glob("*.parquet"))
    assert out_files
    out_arrow_schema = pq.read_schema(out_files[0])
    assert out_arrow_schema.field("v").nullable is True
    _assert_vector_udt_arrow_storage(out_arrow_schema.field("v").type)
    spark_meta_raw = pq.read_metadata(out_files[0]).metadata.get(b"org.apache.spark.sql.parquet.row.metadata")
    if spark_meta_raw is not None:
        spark_meta = json.loads(spark_meta_raw.decode("utf-8"))
        v_meta = next(f for f in spark_meta["fields"] if f["name"] == "v")
        assert v_meta["nullable"] is True
        _assert_vector_udt_spark_metadata(v_meta["type"])

    # 2. Nested VectorUDT inside Struct, Array, and Map.
    nested_src = tmp_path / "udt_nested_src"
    nested_write_schema = StructType(
        [
            StructField("k", IntegerType(), True),
            StructField("s", StructType([StructField("v", VectorUDT(), True)]), True),
            StructField("arr", ArrayType(VectorUDT(), containsNull=True), True),
            StructField("mp", MapType(StringType(), VectorUDT(), valueContainsNull=True), True),
        ]
    )
    spark.createDataFrame(
        [(1, Row(v=dense), [dense, None], {"a": dense, "b": None}), (2, None, None, None)],
        schema=nested_write_schema,
    ).write.parquet(str(nested_src))

    nested_read_schema = StructType(
        [
            StructField("k", IntegerType(), False),
            StructField("s", StructType([StructField("v", VectorUDT(), False)]), False),
            StructField("arr", ArrayType(VectorUDT(), containsNull=False), False),
            StructField("mp", MapType(StringType(), VectorUDT(), valueContainsNull=False), False),
        ]
    )
    nested_df = spark.read.schema(nested_read_schema).parquet(str(nested_src))
    assert nested_df.schema["s"].nullable is True
    assert nested_df.schema["s"].dataType["v"].nullable is True
    assert nested_df.schema["arr"].nullable is True
    assert nested_df.schema["arr"].dataType.containsNull is True
    assert nested_df.schema["mp"].nullable is True
    assert nested_df.schema["mp"].dataType.valueContainsNull is True
    assert nested_df.orderBy("k").collect() == [
        Row(k=1, s=Row(v=dense), arr=[dense, None], mp={"a": dense, "b": None}),
        Row(k=2, s=None, arr=None, mp=None),
    ]

    nested_out = tmp_path / "udt_nested_out"
    nested_df.write.parquet(str(nested_out))
    nested_out_files = list(nested_out.glob("*.parquet"))
    assert nested_out_files
    nested_arrow_schema = pq.read_schema(nested_out_files[0])
    _assert_vector_udt_arrow_storage(nested_arrow_schema.field("s").type.field("v").type)
    _assert_vector_udt_arrow_storage(nested_arrow_schema.field("arr").type.value_field.type)
    _assert_vector_udt_arrow_storage(nested_arrow_schema.field("mp").type.item_type)

    # 3. JSON read with explicit VectorUDT schema: clean data succeeds.
    clean_json = tmp_path / "udt_json_clean"
    clean_json.mkdir()
    (clean_json / "data.json").write_text(
        json.dumps({"k": 1, "v": {"type": 1, "size": None, "indices": None, "values": [1.0, 2.0]}}) + "\n",
        encoding="utf-8",
    )
    assert spark.read.schema(read_schema).json(str(clean_json)).collect() == [Row(k=1, v=dense)]


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Sail JSON reader rejects nulls inside non-nullable VectorUDT internal sqlType fields",
)
def test_spark_udt_not_null_json_rejects_internal_null(spark, tmp_path):
    """JSON read with VectorUDT schema rejects nulls inside non-nullable internal values array."""
    from pyspark.ml.linalg import VectorUDT

    read_schema = StructType([StructField("k", IntegerType(), False), StructField("v", VectorUDT(), False)])
    dirty_json = tmp_path / "udt_json_dirty"
    dirty_json.mkdir()
    (dirty_json / "data.json").write_text(
        json.dumps({"k": 1, "v": {"type": 1, "size": None, "indices": None, "values": [1.0, None]}}) + "\n",
        encoding="utf-8",
    )
    with pytest.raises(Exception, match=r"(?i)null"):
        spark.read.schema(read_schema).json(str(dirty_json)).collect()


@pytest.mark.spark(skip_if_jvm=True, reason="Delta Lake is not configured on default JVM Spark")
def test_spark_udt_not_null_read_delta_write_back_preserves_sql_type(spark, tmp_path):
    """Delta write-back after a NOT NULL VectorUDT Parquet read preserves internal sqlType nullability."""
    from pyspark.ml.linalg import Vectors, VectorUDT

    pq_src = tmp_path / "udt_delta_src"
    dense = Vectors.dense([3.0, 4.0])
    spark.createDataFrame(
        [(1, dense), (2, None)],
        schema=StructType([StructField("k", IntegerType(), True), StructField("v", VectorUDT(), True)]),
    ).write.parquet(str(pq_src))

    read_schema = StructType([StructField("k", IntegerType(), False), StructField("v", VectorUDT(), False)])
    df = spark.read.schema(read_schema).parquet(str(pq_src))

    delta_out = tmp_path / "udt_delta_out"
    df.write.format("delta").save(str(delta_out))
    out_files = list(delta_out.glob("*.parquet"))
    assert out_files
    _assert_vector_udt_arrow_storage(pq.read_schema(out_files[0]).field("v").type)
    assert spark.read.format("delta").load(str(delta_out)).orderBy("k").collect() == [
        Row(k=1, v=dense),
        Row(k=2, v=None),
    ]


@pytest.mark.spark(skip_if_jvm=True, reason="Arrow IPC format is a Sail extension")
def test_arrow_ipc_duplicate_column_names_case_insensitive(spark, tmp_path):
    """Arrow IPC files with duplicate exact column names merge cleanly under caseSensitive=false."""
    from pyarrow import ipc

    dup_schema = pa.schema(
        [
            pa.field("a", pa.int32()),
            pa.field("a", pa.int32()),
            pa.field("b", pa.int32()),
        ]
    )
    dup_batch = pa.record_batch(
        [pa.array([1], pa.int32()), pa.array([2], pa.int32()), pa.array([3], pa.int32())],
        schema=dup_schema,
    )

    # 1. Single Arrow IPC file with duplicate identical-type columns [a, a, b].
    single_file_dir = tmp_path / "arrow_dup_single_file"
    single_file_dir.mkdir()
    with (single_file_dir / "part-0.arrow").open("wb") as f, ipc.new_file(f, dup_schema) as w:
        w.write_batch(dup_batch)

    # 2. Single Arrow IPC stream with duplicate identical-type columns [a, a, b].
    single_stream_dir = tmp_path / "arrow_dup_single_stream"
    single_stream_dir.mkdir()
    with (single_stream_dir / "part-0.arrows").open("wb") as f, ipc.new_stream(f, dup_schema) as w:
        w.write_batch(dup_batch)

    # 3. Single Arrow IPC file with conflicting duplicate column types [a: int32, a: string, b: int32].
    conflict_schema = pa.schema(
        [
            pa.field("a", pa.int32()),
            pa.field("a", pa.string()),
            pa.field("b", pa.int32()),
        ]
    )
    conflict_batch = pa.record_batch(
        [pa.array([1], pa.int32()), pa.array(["two"], pa.string()), pa.array([3], pa.int32())],
        schema=conflict_schema,
    )
    conflict_dir = tmp_path / "arrow_dup_conflict"
    conflict_dir.mkdir()
    with (conflict_dir / "part-0.arrow").open("wb") as f, ipc.new_file(f, conflict_schema) as w:
        w.write_batch(conflict_batch)

    # 4. Two Arrow IPC files: [a, a, b] + [a, b].
    two_file_dir = tmp_path / "arrow_dup_two_files"
    two_file_dir.mkdir()
    with (two_file_dir / "part-0.arrow").open("wb") as f, ipc.new_file(f, dup_schema) as w:
        w.write_batch(dup_batch)
    clean_schema = pa.schema([pa.field("a", pa.int32()), pa.field("b", pa.int32())])
    clean_batch = pa.record_batch(
        [pa.array([10], pa.int32()), pa.array([20], pa.int32())],
        schema=clean_schema,
    )
    with (two_file_dir / "part-1.arrow").open("wb") as f, ipc.new_file(f, clean_schema) as w:
        w.write_batch(clean_batch)

    prev_cs = spark.conf.get("spark.sql.caseSensitive")
    try:
        spark.conf.set("spark.sql.caseSensitive", "false")
        for directory in (single_file_dir, single_stream_dir):
            df = spark.read.format("arrow").load(str(directory))
            assert df.count() == 1
            assert df.select("b").collect() == [Row(b=3)]

        with pytest.raises(Exception, match="Fail to merge schema field 'a'"):
            spark.read.format("arrow").load(str(conflict_dir)).select("b").collect()

        df_two = spark.read.format("arrow").load(str(two_file_dir))
        assert df_two.count() == 2
        assert df_two.select("b").orderBy("b").collect() == [Row(b=3), Row(b=20)]
    finally:
        spark.conf.set("spark.sql.caseSensitive", prev_cs)


@pytest.mark.spark(skip_if_jvm=True, reason="Arrow IPC format is a Sail extension")
def test_arrow_ipc_overlapping_list_view_map_no_compaction_overflow(spark, tmp_path):
    """Overlapping ListView<Map<Int32 NOT NULL, Int32> NOT NULL> reads without offset overflow."""
    from pyarrow import ipc
    from pyspark.sql import functions

    shared_len = 2_147_484
    num_rows = 1_001
    map_offsets = pa.array([0] * (shared_len + 1), type=pa.int32())
    map_keys = pa.array([], type=pa.int32())
    map_items = pa.array([], type=pa.int32())
    map_arr = pa.MapArray.from_arrays(map_offsets, map_keys, map_items)
    lv_type = pa.list_view(pa.field("item", map_arr.type, nullable=False))
    lv_arr = pa.Array.from_buffers(
        lv_type,
        num_rows,
        [
            None,
            pa.array([0] * num_rows, type=pa.int32()).buffers()[1],
            pa.array([shared_len] * num_rows, type=pa.int32()).buffers()[1],
        ],
        children=[map_arr],
    )
    batch = pa.record_batch(
        [pa.array(range(num_rows), type=pa.int32()), lv_arr],
        schema=pa.schema([pa.field("id", pa.int32()), pa.field("lv", lv_type)]),
    )
    arrow_dir = tmp_path / "arrow_overlapping_lv_map"
    arrow_dir.mkdir()
    with (arrow_dir / "part-0.arrow").open("wb") as f, ipc.new_file(f, batch.schema) as w:
        w.write_batch(batch)

    rows = (
        spark.read.format("arrow")
        .load(str(arrow_dir))
        .filter("id = 0")
        .select("id", functions.size("lv").alias("sz"))
        .collect()
    )
    assert rows == [Row(id=0, sz=shared_len)]
