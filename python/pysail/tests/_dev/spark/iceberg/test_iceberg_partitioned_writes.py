# SPDX-License-Identifier: Apache-2.0

import datetime as dt
import math
import platform
import uuid
from decimal import Decimal
from pathlib import Path
from typing import List, Tuple  # noqa: UP035

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyiceberg.manifest import DataFile, DataFileContent, FileFormat
from pyiceberg.partitioning import (
    BucketTransform,
    DayTransform,
    HourTransform,
    IdentityTransform,
    MonthTransform,
    PartitionField,
    PartitionSpec,
    TruncateTransform,
    YearTransform,
)
from pyiceberg.schema import Schema
from pyiceberg.table import StaticTable
from pyiceberg.typedef import Record
from pyiceberg.types import (
    DateType,
    DecimalType,
    FixedType,
    IntegerType,
    NestedField,
    StringType,
    TimestampType,
    TimeType,
    UUIDType,
)

from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.iceberg.utils import create_sql_catalog, pyiceberg_to_pandas


def _common_schema() -> Schema:
    return Schema(
        NestedField(1, "number", IntegerType(), required=True),
        NestedField(2, "letter", StringType(), required=False),
        NestedField(3, "ts", TimestampType(), required=False),
        NestedField(4, "dt", DateType(), required=False),
    )


def _build_sample_rows() -> List[Tuple[int, str, dt.datetime, dt.date]]:  # noqa: UP006
    start_date = dt.date(2023, 3, 1)
    start_ts = dt.datetime(2023, 3, 1, 0, 0, 0, tzinfo=dt.timezone.utc)
    letters = [
        "a",
        "b",
        "c",
        "d",
        "e",
        "f",
        "g",
        "h",
        "i",
        "j",
        "k",
        "l",
    ]
    rows: List[Tuple[int, str, dt.datetime, dt.date]] = []  # noqa: UP006
    for i in range(12):
        rows.append((i + 1, letters[i], start_ts + dt.timedelta(days=i), start_date + dt.timedelta(days=i)))  # noqa: PERF401
    return rows


@pytest.mark.parametrize("data_type", ["FLOAT", "DOUBLE"])
def test_identity_partition_preserves_signed_zero(spark, tmp_path, data_type):
    path = tmp_path / "signed_zero"
    frame = spark.createDataFrame([(1, -0.0), (2, 0.0)], f"id INT, d {data_type}")
    frame.coalesce(1).write.format("iceberg").partitionBy("d").save(str(path))

    # Iceberg readers can substitute the manifest partition value for the entire file.
    table = StaticTable.from_metadata(path.as_uri())
    files = [task.file for task in table.scan().plan_files()]
    assert len(files) == 2
    signs = {}
    for file in files:
        value = file.partition[0]
        assert file.record_count == 1
        assert value == 0.0
        assert Path(file.file_path).parent.name == f"d={value}"
        (row,) = pq.ParquetFile(file.file_path).read().to_pylist()
        assert math.copysign(1, row["d"]) == math.copysign(1, value)
        signs[row["id"]] = math.copysign(1, value)
    assert signs == {1: -1, 2: 1}


@pytest.mark.skipif(platform.system() == "Windows", reason="Hadoop absolute paths without a URI scheme")
def test_absolute_partition_path_preserves_percent_escapes(spark, tmp_path, sql_catalog):
    table = sql_catalog.create_table(
        "default.escaped_partition",
        schema=Schema(NestedField(1, "id", IntegerType()), NestedField(2, "d", StringType())),
        partition_spec=PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "d")),
    )
    try:
        # HadoopCatalog can record the absolute path with a literal %2F in the directory name.
        path = tmp_path / "d=a%2Fb" / "part.parquet"
        path.parent.mkdir()
        schema = pa.schema(
            [
                pa.field("id", pa.int32(), metadata={b"PARQUET:field_id": b"1"}),
                pa.field("d", pa.string(), metadata={b"PARQUET:field_id": b"2"}),
            ]
        )
        pq.write_table(pa.table({"id": [1, 2], "d": ["a/b", "a/b"]}, schema=schema), path)
        with table.transaction() as tx, tx.update_snapshot().fast_append() as append:
            append.append_data_file(
                DataFile.from_args(
                    content=DataFileContent.DATA,
                    file_path=str(path),
                    file_format=FileFormat.PARQUET,
                    partition=Record("a/b"),
                    record_count=2,
                    file_size_in_bytes=path.stat().st_size,
                    spec_id=table.spec().spec_id,
                )
            )
        rows = spark.read.format("iceberg").load(table.location()).orderBy("id").collect()
        assert [(row.id, row.d) for row in rows] == [(1, "a/b"), (2, "a/b")]
    finally:
        sql_catalog.drop_table("default.escaped_partition")


@pytest.mark.skipif(platform.system() == "Windows", reason="may not work on Windows")
def test_binary_identity_partition_dataframe_write_keeps_typed_values(spark, tmp_path):
    table_path = tmp_path / "binary_identity_dataframe"
    frame = spark.createDataFrame(
        [
            (1, bytes.fromhex("fbff")),
            (2, bytes.fromhex("010203")),
            (3, None),
        ],
        schema="id INT, payload BINARY",
    )

    frame.write.format("iceberg").mode("overwrite").partitionBy("payload").save(table_path.as_uri())

    result = spark.read.format("iceberg").load(table_path.as_uri())
    rows = [(row.id, bytes(row.payload) if row.payload is not None else None) for row in result.orderBy("id").collect()]
    assert rows == [
        (1, bytes.fromhex("fbff")),
        (2, bytes.fromhex("010203")),
        (3, None),
    ]
    filtered_ids = [row.id for row in result.filter("payload = X'FBFF'").collect()]
    assert filtered_ids == [1]

    table = StaticTable.from_metadata(table_path.as_uri())
    manifest_partitions = {
        bytes(task.file.partition[0]) if task.file.partition[0] is not None else None
        for task in table.scan().plan_files()
    }
    assert manifest_partitions == {bytes.fromhex("fbff"), bytes.fromhex("010203"), None}

    partition_directories = {path.name for path in (table_path / "data").iterdir() if path.is_dir()}
    assert partition_directories == {
        "payload=%2B%2F8%3D",
        "payload=AQID",
        "payload=null",
    }


@pytest.mark.skipif(platform.system() == "Windows", reason="may not work on Windows")
def test_fixed_identity_partition_dataframe_write_uses_base64_path(spark, tmp_path):
    catalog = create_sql_catalog(tmp_path)
    table_name = "default.fixed_identity_dataframe"
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "fixed_value", FixedType(3), required=False),
    )
    spec = PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "fixed_value"))
    table = catalog.create_table(identifier=table_name, schema=schema, partition_spec=spec)
    try:
        spark.createDataFrame(
            [(1, bytes.fromhex("010203")), (2, None)],
            schema="id INT, fixed_value BINARY",
        ).write.format("iceberg").mode("append").save(table.location())

        rows = spark.read.format("iceberg").load(table.location()).orderBy("id").collect()
        assert [(row.id, bytes(row.fixed_value) if row.fixed_value is not None else None) for row in rows] == [
            (1, bytes.fromhex("010203")),
            (2, None),
        ]

        table_path = Path(table.location().removeprefix("file://"))
        partition_directories = {path.name for path in (table_path / "data").iterdir() if path.is_dir()}
        assert partition_directories == {"fixed_value=AQID", "fixed_value=null"}
    finally:
        catalog.drop_table(table_name)


@pytest.mark.skipif(platform.system() == "Windows", reason="may not work on Windows")
def test_logical_identity_partitions_use_jvm_manifest_values_and_paths(spark, tmp_path):
    catalog = create_sql_catalog(tmp_path)
    table_name = "default.logical_identity_partitions"
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "decimal_value", DecimalType(9, 2), required=False),
        NestedField(3, "uuid_value", UUIDType(), required=False),
        NestedField(4, "time_value", TimeType(), required=False),
    )
    spec = PartitionSpec(
        PartitionField(2, 1000, IdentityTransform(), "decimal_value"),
        PartitionField(3, 1001, IdentityTransform(), "uuid_value"),
        PartitionField(4, 1002, IdentityTransform(), "time_value"),
    )
    table = catalog.create_table(identifier=table_name, schema=schema, partition_spec=spec)
    expected_uuid = uuid.UUID("00112233-4455-6677-8899-aabbccddeeff")
    expected_time = dt.time(10, 12, 55, 38_194)
    try:
        # PySpark clients before 4.1 cannot deserialize Spark Connect TIME schemas.
        frame = spark.createDataFrame(
            [(1, Decimal("12.34"), expected_uuid.bytes, expected_time.isoformat())],
            schema="id INT, decimal_value DECIMAL(9, 2), uuid_value BINARY, time_text STRING",
        ).selectExpr(
            "id",
            "decimal_value",
            "uuid_value",
            "CAST(time_text AS TIME(6)) AS time_value",
        )
        frame.write.format("iceberg").mode("append").save(table.location())

        rows = spark.read.format("iceberg").load(table.location()).select("id").collect()
        assert [row.id for row in rows] == [1]

        reloaded = StaticTable.from_metadata(table.location())
        manifest_partition = next(iter(reloaded.scan().plan_files())).file.partition
        assert manifest_partition[0] == Decimal("12.34")
        assert manifest_partition[1] == expected_uuid
        assert manifest_partition[2] == 36_775_038_194

        table_path = Path(table.location().removeprefix("file://"))
        data_files = list(
            (
                table_path
                / "data"
                / "decimal_value=12.34"
                / "uuid_value=00112233-4455-6677-8899-aabbccddeeff"
                / "time_value=10%3A12%3A55.038194"
            ).glob("*.parquet")
        )
        assert len(data_files) == 1
    finally:
        catalog.drop_table(table_name)


@pytest.mark.skipif(platform.system() == "Windows", reason="may not work on Windows")
def test_identity_partition_name_and_value_use_jvm_encoding(spark, tmp_path):
    catalog = create_sql_catalog(tmp_path)
    table_name = "default.identity_partition_form_encoding"
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "value", StringType(), required=False),
    )
    spec = PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "part/name"))
    table = catalog.create_table(identifier=table_name, schema=schema, partition_spec=spec)
    try:
        spark.createDataFrame([(1, "a b/c+")], schema="id INT, value STRING").write.format("iceberg").mode(
            "append"
        ).save(table.location())

        rows = spark.read.format("iceberg").load(table.location()).collect()
        assert [(row.id, row.value) for row in rows] == [(1, "a b/c+")]

        table_path = Path(table.location().removeprefix("file://"))
        partition_directories = {path.name for path in (table_path / "data").iterdir() if path.is_dir()}
        assert partition_directories == {"part%2Fname=a+b%2Fc%2B"}
    finally:
        catalog.drop_table(table_name)


@pytest.mark.parametrize(
    ("table_name", "spec", "predicate_column", "predicate_value", "expected_numbers"),
    [
        (
            "default.write_partition_identity",
            PartitionSpec(PartitionField(3, 1001, IdentityTransform(), "ts")),
            "ts",
            "'2023-03-05T00:00:00+00:00'",
            {5, 6, 7, 8, 9, 10, 11, 12},
        ),
        (
            "default.write_partition_year",
            PartitionSpec(PartitionField(4, 1002, YearTransform(), "dt_year")),
            "dt",
            "'2023-03-05'",
            {5, 6, 7, 8, 9, 10, 11, 12},
        ),
        (
            "default.write_partition_month",
            PartitionSpec(PartitionField(4, 1003, MonthTransform(), "dt_month")),
            "dt",
            "'2023-03-05'",
            {5, 6, 7, 8, 9, 10, 11, 12},
        ),
        (
            "default.write_partition_day",
            PartitionSpec(PartitionField(3, 1004, DayTransform(), "ts_day")),
            "ts",
            "'2023-03-05T00:00:00+00:00'",
            {5, 6, 7, 8, 9, 10, 11, 12},
        ),
        (
            "default.write_partition_hour",
            PartitionSpec(PartitionField(3, 1005, HourTransform(), "ts_hour")),
            "ts",
            "'2023-03-05T00:00:00+00:00'",
            {5, 6, 7, 8, 9, 10, 11, 12},
        ),
        (
            "default.write_partition_trunc",
            PartitionSpec(PartitionField(2, 1006, TruncateTransform(1), "letter_trunc")),
            "letter",
            "'e'",
            {5, 6, 7, 8, 9, 10, 11, 12},
        ),
        (
            "default.write_partition_bucket",
            PartitionSpec(PartitionField(1, 1007, BucketTransform(8), "number_bucket")),
            "number",
            "5",
            {5, 6, 7, 8, 9, 10, 11, 12},
        ),
    ],
)
@pytest.mark.skipif(platform.system() == "Windows", reason="may not work on Windows")
def test_partitioned_write_then_sail_read(
    spark, tmp_path, table_name, spec, predicate_column, predicate_value, expected_numbers
):
    catalog = create_sql_catalog(tmp_path)
    schema = _common_schema()
    table = catalog.create_table(identifier=table_name, schema=schema, partition_spec=spec)
    try:
        rows = _build_sample_rows()
        df = spark.createDataFrame(rows, schema="number INT, letter STRING, ts TIMESTAMP, dt DATE")
        df.write.format("iceberg").mode("overwrite").save(table.location())

        predicate = f"{predicate_column} >= {predicate_value}"
        out_df = spark.read.format("iceberg").load(table.location()).filter(predicate).select("number")
        result = {r[0] for r in out_df.collect()}
        assert result == expected_numbers
    finally:
        catalog.drop_table(table_name)


@pytest.mark.parametrize(
    ("table_name", "spec"),
    [
        (
            "default.write_partition_identity_all",
            PartitionSpec(PartitionField(3, 1001, IdentityTransform(), "ts")),
        ),
        (
            "default.write_partition_year_all",
            PartitionSpec(PartitionField(4, 1002, YearTransform(), "dt_year")),
        ),
        (
            "default.write_partition_month_all",
            PartitionSpec(PartitionField(4, 1003, MonthTransform(), "dt_month")),
        ),
        (
            "default.write_partition_day_all",
            PartitionSpec(PartitionField(3, 1004, DayTransform(), "ts_day")),
        ),
        (
            "default.write_partition_hour_all",
            PartitionSpec(PartitionField(3, 1005, HourTransform(), "ts_hour")),
        ),
        (
            "default.write_partition_trunc_all",
            PartitionSpec(PartitionField(2, 1006, TruncateTransform(1), "letter_trunc")),
        ),
        (
            "default.write_partition_bucket_all",
            PartitionSpec(PartitionField(1, 1007, BucketTransform(8), "number_bucket")),
        ),
    ],
)
@pytest.mark.skipif(platform.system() == "Windows", reason="may not work on Windows")
def test_partitioned_write_then_pyiceberg_read_all(spark, tmp_path, table_name, spec):
    catalog = create_sql_catalog(tmp_path)
    schema = _common_schema()
    table = catalog.create_table(identifier=table_name, schema=schema, partition_spec=spec)
    try:
        rows = _build_sample_rows()
        df = spark.createDataFrame(rows, schema="number INT, letter STRING, ts TIMESTAMP, dt DATE")
        df.write.format("iceberg").mode("overwrite").save(table.location())

        py_tbl = StaticTable.from_metadata(table.location())
        actual = pyiceberg_to_pandas(py_tbl, sort_by="number")

        expected_letters = [
            "a",
            "b",
            "c",
            "d",
            "e",
            "f",
            "g",
            "h",
            "i",
            "j",
            "k",
            "l",
        ]
        assert len(actual) == 12
        assert list(actual["number"]) == list(range(1, 13))
        assert list(actual["letter"]) == expected_letters
    finally:
        catalog.drop_table(table_name)


@pytest.mark.skipif(platform.system() == "Windows", reason="may not work on Windows")
def test_iceberg_partition_writes_sql(spark, tmp_path):
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    path_single = (warehouse / "ice_single").as_uri()
    spark.sql(
        f"""
        CREATE TABLE tmp_ice_single (
            id INT,
            event STRING,
            score INT
        ) USING iceberg
        PARTITIONED BY (id)
        LOCATION '{escape_sql_string_literal(path_single)}'
        """
    )
    try:
        df_single = spark.createDataFrame(
            [(10, "A", 1), (11, "B", 2), (12, "A", 3)], schema="id INT, event STRING, score INT"
        )
        df_single.write.format("iceberg").mode("append").save(path_single)
        out_single = spark.read.format("iceberg").load(path_single).sort("id")
        assert [r[0] for r in out_single.select("id").collect()] == [10, 11, 12]
    finally:
        spark.sql("DROP TABLE IF EXISTS tmp_ice_single")

    path_multi = (warehouse / "ice_multi").as_uri()
    spark.sql(
        f"""
        CREATE TABLE tmp_ice_multi (
            id INT,
            region INT,
            category INT,
            value INT
        ) USING iceberg
        PARTITIONED BY (region, category)
        LOCATION '{escape_sql_string_literal(path_multi)}'
        """
    )
    try:
        df_multi = spark.createDataFrame(
            [(1, 1, 1, 100), (2, 1, 2, 200), (3, 2, 1, 300), (4, 2, 2, 400)],
            schema="id INT, region INT, category INT, value INT",
        )
        df_multi.write.format("iceberg").mode("append").save(path_multi)
        parts = spark.read.format("iceberg").load(path_multi).select("region", "category").distinct()
        actual = {f"region={r[0]}/category={r[1]}" for r in parts.collect()}
        assert actual == {"region=1/category=1", "region=1/category=2", "region=2/category=1", "region=2/category=2"}
    finally:
        spark.sql("DROP TABLE IF EXISTS tmp_ice_multi")


@pytest.mark.skipif(platform.system() == "Windows", reason="may not work on Windows")
def test_identity_partition_distinguishes_null_from_null_string(spark, tmp_path):
    table_name = "iceberg_partition_null_identity"
    table_path = tmp_path / table_name
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id INT,
              part STRING
            )
            USING iceberg
            PARTITIONED BY (part)
            LOCATION '{escape_sql_string_literal(table_path.as_uri())}'
            """
        )
        partition_rows_insert_sql = (
            f"INSERT INTO {table_name} VALUES "  # noqa: S608
            "(1, NULL), "
            "(2, 'null')"
        )
        spark.sql(partition_rows_insert_sql)

        null_partition_rows_sql = f"SELECT id FROM {table_name} WHERE part IS NULL"  # noqa: S608
        literal_null_partition_rows_sql = f"SELECT id FROM {table_name} WHERE part = 'null'"  # noqa: S608
        null_rows = [row.id for row in spark.sql(null_partition_rows_sql).collect()]
        string_rows = [row.id for row in spark.sql(literal_null_partition_rows_sql).collect()]
        assert null_rows == [1]
        assert string_rows == [2]

        partition_files = list((table_path / "data" / "part=null").glob("*.parquet"))
        assert len(partition_files) == 2
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.skipif(platform.system() == "Windows", reason="may not work on Windows")
def test_partitioned_append_infers_spec_from_metadata(spark, tmp_path):
    catalog = create_sql_catalog(tmp_path)
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "category", StringType(), required=False),
        NestedField(3, "value", IntegerType(), required=False),
    )
    spec = PartitionSpec(PartitionField(2, 2008, IdentityTransform(), "category"))
    table_name = "default.partitioned_append_metadata"
    table = catalog.create_table(identifier=table_name, schema=schema, partition_spec=spec)
    try:
        schema_str = "id INT, category STRING, value INT"
        initial_rows = [
            (1, "A", 10),
            (2, "B", 20),
        ]
        append_rows = [
            (3, "A", 30),
            (4, "C", 40),
        ]

        spark.createDataFrame(initial_rows, schema=schema_str).write.format("iceberg").mode("append").save(
            table.location()
        )
        spark.createDataFrame(append_rows, schema=schema_str).write.format("iceberg").mode("append").save(
            table.location()
        )

        result = {
            (row.id, row.category, row.value) for row in spark.read.format("iceberg").load(table.location()).collect()
        }
        assert result == {(1, "A", 10), (2, "B", 20), (3, "A", 30), (4, "C", 40)}

        table_path = Path(table.location().removeprefix("file://"))
        data_dir = table_path / "data"
        partition_dirs = {p.name for p in data_dir.iterdir() if p.is_dir()}
        assert partition_dirs == {"category=A", "category=B", "category=C"}

        def count_parquet_files(partition: str) -> int:
            return len(list((data_dir / partition).glob("*.parquet")))

        expected_file_counts = {"category=A": 2, "category=B": 1, "category=C": 1}
        for partition, expected_count in expected_file_counts.items():
            assert count_parquet_files(partition) == expected_count

        root_files = list(data_dir.glob("*.parquet"))
        assert not root_files, "Partitioned Iceberg tables should not place files directly under data/"
    finally:
        catalog.drop_table(table_name)
