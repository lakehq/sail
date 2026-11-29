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
# Situation 1: No nulls + type conversion
# ---------------------------------------------------------------------------


def test_parquet_prompt_repro_struct_timestamp_not_null(spark, tmp_path):
    """Exact prompt repro: nullable Parquet struct with TIMESTAMP read via NOT NULL table DDL."""
    path = tmp_path / "prompt_repro_struct_ts"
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
        "nn_prompt_repro",
        f"CREATE TABLE {{name}} (k INT, c STRUCT<y: TIMESTAMP, z: INT> NOT NULL) USING parquet LOCATION '{loc}'",
    ) as table:
        df = spark.table(table)
        _assert_all_nullable(df.schema)

        cols = {col.name: col for col in spark.catalog.listColumns(table)}
        assert cols["c"].nullable is False

        rows = spark.sql(f"SELECT k, c FROM {table} ORDER BY k").collect()
        assert len(rows) == 2
        assert [row.k for row in rows] == [1, 2]
        assert [row.c.z for row in rows] == [10, 20]
        assert spark.sql(f"SELECT k, unix_micros(c.y) AS us, c.z AS z FROM {table} ORDER BY k").collect() == [
            Row(k=1, us=_TS_1_MICROS, z=10),
            Row(k=2, us=_TS_2_MICROS, z=20),
        ]


def test_parquet_situation1_type_conversions_and_nested_not_null(spark, tmp_path):
    """Parquet INT->BIGINT, DECIMAL(5,2)->DECIMAL(18,2), and nested STRUCT/ARRAY/MAP NOT NULL."""
    path = tmp_path / "parquet_s1_conversions"
    path.mkdir()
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
    table_data = pa.Table.from_pylist(
        [
            {"k": 1, "w": 100, "d": Decimal("12.34"), "c": {"y": _TS_1, "z": 10}, "arr": [1, 2], "mp": {"a": 7}},
            {"k": 2, "w": 200, "d": Decimal("56.78"), "c": {"y": _TS_2, "z": 20}, "arr": [3], "mp": {"b": 8}},
        ],
        schema=arrow_schema,
    )
    pq.write_table(table_data, path / "part-0.parquet")

    read_schema = StructType(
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

    # Path read with non-nullable user schema.
    path_df = spark.read.schema(read_schema).parquet(str(path))
    _assert_all_nullable(path_df.schema)
    path_rows = (
        path_df.selectExpr("k", "w", "d", "unix_micros(c.y) AS us", "c.z AS z", "arr", "mp").orderBy("k").collect()
    )
    assert path_rows == [
        Row(k=1, w=100, d=Decimal("12.34"), us=_TS_1_MICROS, z=10, arr=[1, 2], mp={"a": 7}),
        Row(k=2, w=200, d=Decimal("56.78"), us=_TS_2_MICROS, z=20, arr=[3], mp={"b": 8}),
    ]

    # Catalog table DDL with NOT NULL declarations.
    loc = escape_sql_string_literal(str(path))
    with _temp_table(
        spark,
        "nn_pq_s1",
        (
            "CREATE TABLE {name} ("
            "k INT NOT NULL, "
            "w BIGINT NOT NULL, "
            "d DECIMAL(18, 2) NOT NULL, "
            "c STRUCT<y: TIMESTAMP NOT NULL, z: BIGINT NOT NULL> NOT NULL, "
            "arr ARRAY<BIGINT> NOT NULL, "
            "mp MAP<STRING, BIGINT> NOT NULL"
            f") USING parquet LOCATION '{loc}'"
        ),
    ) as name:
        df = spark.table(name)
        _assert_all_nullable(df.schema)
        rows = spark.sql(f"SELECT k, w, d, unix_micros(c.y) AS us, c.z AS z, arr, mp FROM {name} ORDER BY k").collect()
        assert rows == path_rows


def test_csv_and_json_situation1_conversions(spark, tmp_path):
    """CSV and JSON tables + path reads with NOT NULL schema conversions."""
    csv_dir = tmp_path / "csv_s1"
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
        "nn_csv_s1",
        f"CREATE TABLE {{name}} (k INT NOT NULL, w BIGINT NOT NULL, d DECIMAL(18, 2) NOT NULL) USING csv LOCATION '{csv_loc}'",
    ) as name:
        _assert_all_nullable(spark.table(name).schema)
        assert spark.sql(f"SELECT k, w, d FROM {name} ORDER BY k").collect() == expected_csv

    json_dir = tmp_path / "json_s1"
    json_dir.mkdir()
    records = [
        {"k": 1, "w": 100, "d": "12.34", "c": {"y": "2025-01-02T03:04:05Z", "z": 10}, "arr": [1, 2], "mp": {"a": 7}},
        {"k": 2, "w": 200, "d": "56.78", "c": {"y": "2025-06-07T08:09:10Z", "z": 20}, "arr": [3], "mp": {"b": 8}},
    ]
    (json_dir / "data.json").write_text("\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8")

    json_schema = StructType(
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
    json_path_df = spark.read.schema(json_schema).json(str(json_dir))
    _assert_all_nullable(json_path_df.schema)
    expected_json = [
        Row(k=1, w=100, d=Decimal("12.34"), us=_TS_1_MICROS, z=10, arr=[1, 2], mp={"a": 7}),
        Row(k=2, w=200, d=Decimal("56.78"), us=_TS_2_MICROS, z=20, arr=[3], mp={"b": 8}),
    ]
    assert (
        json_path_df.selectExpr("k", "w", "d", "unix_micros(c.y) AS us", "c.z AS z", "arr", "mp").orderBy("k").collect()
        == expected_json
    )

    json_loc = escape_sql_string_literal(str(json_dir))
    with _temp_table(
        spark,
        "nn_json_s1",
        (
            "CREATE TABLE {name} ("
            "k INT NOT NULL, "
            "w BIGINT NOT NULL, "
            "d DECIMAL(18, 2) NOT NULL, "
            "c STRUCT<y: TIMESTAMP NOT NULL, z: BIGINT NOT NULL> NOT NULL, "
            "arr ARRAY<BIGINT> NOT NULL, "
            "mp MAP<STRING, BIGINT> NOT NULL"
            f") USING json LOCATION '{json_loc}'"
        ),
    ) as name:
        _assert_all_nullable(spark.table(name).schema)
        assert (
            spark.sql(f"SELECT k, w, d, unix_micros(c.y) AS us, c.z AS z, arr, mp FROM {name} ORDER BY k").collect()
            == expected_json
        )


@pytest.mark.spark(skip_if_jvm=True, reason="Arrow IPC format is a Sail extension")
def test_arrow_ipc_situation1_conversions(spark, tmp_path):
    """Arrow IPC files with nullable types read via NOT NULL schema conversions."""
    arrow_dir = tmp_path / "arrow_s1"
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
    table_data = pa.Table.from_pylist(
        [
            {"k": 1, "w": 100, "d": Decimal("12.34"), "c": {"y": _TS_1, "z": 10}, "arr": [1, 2], "mp": {"a": 7}},
            {"k": 2, "w": 200, "d": Decimal("56.78"), "c": {"y": _TS_2, "z": 20}, "arr": [3], "mp": {"b": 8}},
        ],
        schema=arrow_schema,
    )
    _write_arrow_ipc(arrow_dir / "part-0.arrow", table_data)

    read_schema = StructType(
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
    expected = [
        Row(k=1, w=100, d=Decimal("12.34"), us=_TS_1_MICROS, z=10, arr=[1, 2], mp={"a": 7}),
        Row(k=2, w=200, d=Decimal("56.78"), us=_TS_2_MICROS, z=20, arr=[3], mp={"b": 8}),
    ]
    path_df = spark.read.format("arrow").schema(read_schema).load(str(arrow_dir))
    _assert_all_nullable(path_df.schema)
    assert (
        path_df.selectExpr("k", "w", "d", "unix_micros(c.y) AS us", "c.z AS z", "arr", "mp").orderBy("k").collect()
        == expected
    )

    loc = escape_sql_string_literal(str(arrow_dir))
    with _temp_table(
        spark,
        "nn_arrow_s1",
        (
            "CREATE TABLE {name} ("
            "k INT NOT NULL, "
            "w BIGINT NOT NULL, "
            "d DECIMAL(18, 2) NOT NULL, "
            "c STRUCT<y: TIMESTAMP NOT NULL, z: BIGINT NOT NULL> NOT NULL, "
            "arr ARRAY<BIGINT> NOT NULL, "
            "mp MAP<STRING, BIGINT> NOT NULL"
            f") USING arrow LOCATION '{loc}'"
        ),
    ) as name:
        _assert_all_nullable(spark.table(name).schema)
        assert (
            spark.sql(f"SELECT k, w, d, unix_micros(c.y) AS us, c.z AS z, arr, mp FROM {name} ORDER BY k").collect()
            == expected
        )


@pytest.mark.spark(skip_if_jvm=True, reason="spark-avro module is not configured on default JVM Spark")
def test_avro_situation1_conversions(spark, tmp_path):
    """Avro files with nullable types read via NOT NULL schema conversions."""
    avro_dir = tmp_path / "avro_s1"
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

    read_schema = StructType(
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
    expected = [
        Row(k=1, w=100, d=Decimal("12.34"), us=_TS_1_MICROS, z=10, arr=[1, 2], mp={"a": 7}),
        Row(k=2, w=200, d=Decimal("56.78"), us=_TS_2_MICROS, z=20, arr=[3], mp={"b": 8}),
    ]
    path_df = spark.read.format("avro").schema(read_schema).load(str(avro_dir))
    _assert_all_nullable(path_df.schema)
    assert (
        path_df.selectExpr("k", "w", "d", "unix_micros(c.y) AS us", "c.z AS z", "arr", "mp").orderBy("k").collect()
        == expected
    )

    loc = escape_sql_string_literal(str(avro_dir))
    with _temp_table(
        spark,
        "nn_avro_s1",
        (
            "CREATE TABLE {name} ("
            "k INT NOT NULL, "
            "w BIGINT NOT NULL, "
            "d DECIMAL(18, 2) NOT NULL, "
            "c STRUCT<y: TIMESTAMP NOT NULL, z: BIGINT NOT NULL> NOT NULL, "
            "arr ARRAY<BIGINT> NOT NULL, "
            "mp MAP<STRING, BIGINT> NOT NULL"
            f") USING avro LOCATION '{loc}'"
        ),
    ) as name:
        _assert_all_nullable(spark.table(name).schema)
        assert (
            spark.sql(f"SELECT k, w, d, unix_micros(c.y) AS us, c.z AS z, arr, mp FROM {name} ORDER BY k").collect()
            == expected
        )


# ---------------------------------------------------------------------------
# Situation 2: Files contain nulls in NOT NULL column
# ---------------------------------------------------------------------------


def test_parquet_prompt_repro_nulls_and_view(spark, tmp_path):
    """Exact prompt 6-row (2 nulls) table over Parquet, plus a view and catalog listColumns check."""
    path = tmp_path / "parquet_s2_six_rows"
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
        "nn_pq_s2",
        f"CREATE TABLE {{name}} (k INT NOT NULL, c INT NOT NULL) USING parquet LOCATION '{loc}'",
    ) as table:
        cols = {col.name: col for col in spark.catalog.listColumns(table)}
        assert cols["k"].nullable is False
        assert cols["c"].nullable is False

        _assert_six_row_null_queries(spark, spark.table(table), table)

        with _temp_view(spark, "nn_pq_s2_view", f"SELECT k, c FROM {table}") as view:
            _assert_six_row_null_queries(spark, spark.table(view), view)


def test_csv_and_json_situation2_nulls(spark, tmp_path):
    """6-row (2 nulls) dataset across CSV and JSON tables and path reads."""
    non_null_schema = StructType([StructField("k", IntegerType(), False), StructField("c", IntegerType(), False)])

    csv_dir = tmp_path / "csv_s2"
    csv_dir.mkdir()
    (csv_dir / "data.csv").write_text("1,10\n2,\n3,30\n4,\n5,50\n6,60\n", encoding="utf-8")
    _assert_six_row_null_queries(spark, spark.read.schema(non_null_schema).csv(str(csv_dir)))

    csv_loc = escape_sql_string_literal(str(csv_dir))
    with _temp_table(
        spark,
        "nn_csv_s2",
        f"CREATE TABLE {{name}} (k INT NOT NULL, c INT NOT NULL) USING csv LOCATION '{csv_loc}'",
    ) as name:
        cols = {col.name: col for col in spark.catalog.listColumns(name)}
        assert cols["c"].nullable is False
        _assert_six_row_null_queries(spark, spark.table(name), name)

    json_dir = tmp_path / "json_s2"
    json_dir.mkdir()
    rows = [{"k": 1, "c": 10}, {"k": 2, "c": None}, {"k": 3, "c": 30}, {"k": 4}, {"k": 5, "c": 50}, {"k": 6, "c": 60}]
    (json_dir / "data.json").write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
    _assert_six_row_null_queries(spark, spark.read.schema(non_null_schema).json(str(json_dir)))

    json_loc = escape_sql_string_literal(str(json_dir))
    with _temp_table(
        spark,
        "nn_json_s2",
        f"CREATE TABLE {{name}} (k INT NOT NULL, c INT NOT NULL) USING json LOCATION '{json_loc}'",
    ) as name:
        cols = {col.name: col for col in spark.catalog.listColumns(name)}
        assert cols["c"].nullable is False
        _assert_six_row_null_queries(spark, spark.table(name), name)


@pytest.mark.spark(skip_if_jvm=True, reason="Arrow IPC format is a Sail extension")
def test_arrow_ipc_situation2_nulls(spark, tmp_path):
    """6-row (2 nulls) dataset over Arrow IPC table and path read."""
    arrow_dir = tmp_path / "arrow_s2"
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
        "nn_arrow_s2",
        f"CREATE TABLE {{name}} (k INT NOT NULL, c INT NOT NULL) USING arrow LOCATION '{loc}'",
    ) as name:
        _assert_six_row_null_queries(spark, spark.table(name), name)


@pytest.mark.spark(skip_if_jvm=True, reason="spark-avro module is not configured on default JVM Spark")
def test_avro_situation2_nulls(spark, tmp_path):
    """6-row (2 nulls) dataset over Avro table and path read."""
    avro_dir = tmp_path / "avro_s2"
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
        "nn_avro_s2",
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


def test_situation2_nested_nulls_and_missing_not_null_columns(spark, tmp_path):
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


def test_situation2_hive_default_partition_not_null(spark, tmp_path):
    """Partitioned table with __HIVE_DEFAULT_PARTITION__ on a NOT NULL partition column."""
    root = tmp_path / "hive_default_part"
    (root / "p=10").mkdir(parents=True)
    (root / "p=__HIVE_DEFAULT_PARTITION__").mkdir(parents=True)
    pq.write_table(pa.table({"k": pa.array([1, 3, 5, 6], type=pa.int32())}), root / "p=10" / "part-0.parquet")
    pq.write_table(
        pa.table({"k": pa.array([2, 4], type=pa.int32())}), root / "p=__HIVE_DEFAULT_PARTITION__" / "part-0.parquet"
    )

    # Path read with non-nullable schema including partition column.
    non_null_schema = StructType([StructField("k", IntegerType(), False), StructField("p", IntegerType(), False)])
    path_df = spark.read.schema(non_null_schema).parquet(str(root))
    _assert_all_nullable(path_df.schema)
    assert path_df.filter("p IS NULL").orderBy("k").collect() == [Row(k=2, p=None), Row(k=4, p=None)]
    assert path_df.na.drop().count() == 4

    # Catalog partitioned table with NOT NULL partition column.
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
