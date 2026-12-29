# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: S608

from __future__ import annotations

import datetime
import gzip
import time
from contextlib import contextmanager
from decimal import Decimal

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.errors import PySparkException

_PARTITION_OVERWRITE_MODE = "spark.sql.sources.partitionOverwriteMode"
_GLUE_FORMAT_DEFAULTS: dict[str, tuple[str, str, str]] = {
    "parquet": (
        "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
        "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
        "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
    ),
    "csv": (
        "org.apache.hadoop.mapred.TextInputFormat",
        "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
        "org.apache.hadoop.hive.serde2.OpenCSVSerde",
    ),
    "json": (
        "org.apache.hadoop.mapred.TextInputFormat",
        "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
        "org.openx.data.jsonserde.JsonSerDe",
    ),
}


def _glue_client(endpoint: str):
    return boto3.client("glue", region_name="us-east-1", endpoint_url=endpoint)


def _list_glue_partitions(glue, table_name: str) -> list[dict]:
    response = glue.get_partitions(DatabaseName="test_db", TableName=table_name)
    return response.get("Partitions", [])


def _partition_values(glue, table_name: str) -> set[tuple[str, ...]]:
    return {tuple(p["Values"]) for p in _list_glue_partitions(glue, table_name)}


def _data_files(directory):
    return [p for p in directory.iterdir() if p.is_file() and not p.name.startswith((".", "_"))]


def _row_sort_key(row):
    return tuple((v is None, 0 if v is None else v) for v in row)


def _glue_columns(columns: list[tuple[str, str]]) -> list[dict[str, str]]:
    return [{"Name": col_name, "Type": col_type} for col_name, col_type in columns]


def _storage_descriptor(
    *,
    fmt: str | None = None,
    columns: list[tuple[str, str]] | None = None,
    location: str | None = None,
    serde_lib: str | None = None,
    serde_params: dict[str, str] | None = None,
) -> dict[str, object]:
    sd: dict[str, object] = {}
    if columns is not None:
        sd["Columns"] = _glue_columns(columns)
    if location is not None:
        sd["Location"] = location
    if fmt is not None:
        input_fmt, output_fmt, default_serde = _GLUE_FORMAT_DEFAULTS[fmt]
        sd["InputFormat"] = input_fmt
        sd["OutputFormat"] = output_fmt
        serde_info: dict[str, object] = {"SerializationLibrary": serde_lib or default_serde}
        if serde_params is not None:
            serde_info["Parameters"] = serde_params
        sd["SerdeInfo"] = serde_info
    elif serde_lib is not None or serde_params is not None:
        serde_info = {}
        if serde_lib is not None:
            serde_info["SerializationLibrary"] = serde_lib
        if serde_params is not None:
            serde_info["Parameters"] = serde_params
        sd["SerdeInfo"] = serde_info
    return sd


def _create_glue_table(
    glue,
    name: str,
    *,
    fmt: str,
    columns: list[tuple[str, str]],
    location: str | None = None,
    partition_keys: list[tuple[str, str]] | None = None,
    parameters: dict[str, str] | None = None,
    serde_lib: str | None = None,
    serde_params: dict[str, str] | None = None,
    table_type: str = "EXTERNAL_TABLE",
) -> None:
    table_input: dict[str, object] = {
        "Name": name,
        "TableType": table_type,
        "Parameters": parameters if parameters is not None else {"classification": fmt},
        "StorageDescriptor": _storage_descriptor(
            fmt=fmt,
            columns=columns,
            location=location,
            serde_lib=serde_lib,
            serde_params=serde_params,
        ),
    }
    if partition_keys is not None:
        table_input["PartitionKeys"] = _glue_columns(partition_keys)
    glue.create_table(DatabaseName="test_db", TableInput=table_input)


def _create_glue_partition(
    glue,
    table_name: str,
    values: list[str],
    *,
    location: str | None = None,
    fmt: str | None = None,
    columns: list[tuple[str, str]] | None = None,
    serde_lib: str | None = None,
    serde_params: dict[str, str] | None = None,
    storage_descriptor: dict[str, object] | None = None,
) -> None:
    if storage_descriptor is not None:
        sd = dict(storage_descriptor)
        if location is not None:
            sd["Location"] = location
    else:
        sd = _storage_descriptor(
            fmt=fmt,
            columns=columns,
            location=location,
            serde_lib=serde_lib,
            serde_params=serde_params,
        )
    glue.create_partition(
        DatabaseName="test_db",
        TableName=table_name,
        PartitionInput={"Values": values, "StorageDescriptor": sd},
    )


@contextmanager
def _drop_table_after(spark, table: str):
    try:
        yield
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@contextmanager
def _spark_conf(spark, key: str, value: str | None = None, *, default: str | None = None):
    previous = spark.conf.get(key) if default is None else spark.conf.get(key, default)
    try:
        if value is not None:
            spark.conf.set(key, value)
        yield
    finally:
        spark.conf.set(key, previous)


@pytest.mark.parametrize("file_format", ["parquet", "csv", "json", "text"])
def test_insert_into_and_read_roundtrip_formats(spark, moto_endpoint, tmp_path, file_format):
    glue = _glue_client(moto_endpoint)
    name = f"roundtrip_{file_format}"
    table = f"test_db.{name}"
    location = tmp_path / name

    if file_format == "text":
        ddl = "(value STRING, p STRING)"
        first_values = "('hello', 'a'), ('world', 'b')"
        second_values = "('again', 'b'), ('third', 'c')"
        expected_first = [("hello", "a"), ("world", "b")]
        filter_expr, expected_filtered = "p = 'b'", [("world", "b")]
        expected_second = [("again", "b"), ("hello", "a"), ("third", "c"), ("world", "b")]
    else:
        ddl = "(id INT, label STRING, p STRING)"
        first_values = "(1, 'one', 'a'), (2, 'two', 'b')"
        second_values = "(3, 'three', 'b'), (4, 'four', 'c')"
        expected_first = [(1, "one", "a"), (2, "two", "b")]
        filter_expr, expected_filtered = "p = 'a'", [(1, "one", "a")]
        expected_second = [(1, "one", "a"), (2, "two", "b"), (3, "three", "b"), (4, "four", "c")]

    spark.sql(f"CREATE TABLE {table} {ddl} USING {file_format} PARTITIONED BY (p) LOCATION '{location.as_uri()}'")
    with _drop_table_after(spark, table):
        spark.sql(f"INSERT INTO {table} VALUES {first_values}")
        assert _partition_values(glue, name) == {("a",), ("b",)}
        assert sorted(spark.table(table).collect()) == expected_first
        assert spark.table(table).where(filter_expr).collect() == expected_filtered

        spark.sql(f"INSERT INTO {table} VALUES {second_values}")
        assert _partition_values(glue, name) == {("a",), ("b",), ("c",)}
        assert sorted(spark.table(table).collect()) == expected_second


def test_registered_timestamp_partition_uses_table_time_zone(spark, moto_endpoint, tmp_path):
    table = "test_db.partition_time_zone"
    spark.sql(
        f"CREATE TABLE {table} USING parquet OPTIONS (timeZone 'Asia/Tokyo') "
        f"PARTITIONED BY (k) LOCATION '{tmp_path.as_uri()}' AS SELECT 1 AS id, timestamp_micros(0) AS k"
    )
    with _drop_table_after(spark, table):
        assert _partition_values(_glue_client(moto_endpoint), "partition_time_zone") == {("1970-01-01 09:00:00",)}
        # Glue exposes Hive timestamp columns as timestamp_ntz.
        assert spark.table(table).selectExpr("CAST(k AS STRING)").collect() == [("1970-01-01 09:00:00",)]


def test_multi_column_partition_order_differs_from_schema_order(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "reordered_part_keys"
    table = f"test_db.{name}"
    location = tmp_path / name

    spark.sql(
        f"CREATE TABLE {table} (p1 INT, val STRING, p2 STRING) USING parquet "
        f"PARTITIONED BY (p2, p1) LOCATION '{location.as_uri()}'"
    )
    with _drop_table_after(spark, table):
        stored = glue.get_table(DatabaseName="test_db", Name=name)["Table"]
        assert [c["Name"] for c in stored["PartitionKeys"]] == ["p2", "p1"]

        spark.sql(f"INSERT INTO {table} VALUES ('v1', 'a', 1), ('v2', 'b', 2)")
        assert _partition_values(glue, name) == {("a", "1"), ("b", "2")}
        assert sorted(spark.table(table).collect()) == [("v1", "a", 1), ("v2", "b", 2)]
        assert spark.table(table).where("p2 = 'b' AND p1 = 2").collect() == [("v2", "b", 2)]

        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p2='a', p1) VALUES ('v3', 3)")
        assert _partition_values(glue, name) == {("a", "3"), ("b", "2")}
        assert sorted(spark.table(table).collect()) == [("v2", "b", 2), ("v3", "a", 3)]


@pytest.mark.parametrize(
    ("clause", "partitioning"), [("", ""), ("IF NOT EXISTS", "PARTITIONED BY (sensor)")], ids=["plain", "if_not_exists"]
)
def test_ctas_registers_only_after_success(spark, moto_endpoint, tmp_path, clause, partitioning):
    glue = _glue_client(moto_endpoint)
    name = "ctas_readings"
    table = f"test_db.{name}"
    root = tmp_path / name
    source = tmp_path / "readings.parquet"
    pq.write_table(pa.table({"sensor": ["a", "b", "a"], "raw": ["12", "missing", "7"]}), source)
    create = f"CREATE TABLE {clause} {table} USING parquet {partitioning} LOCATION '{root.as_uri()}' AS"
    with _drop_table_after(spark, table), _spark_conf(spark, "spark.sql.ansi.enabled", "true"):
        with pytest.raises(PySparkException, match="Cannot cast string 'missing'"):
            spark.sql(f"{create} SELECT CAST(raw AS INT) AS reading, sensor FROM parquet.`{source.as_uri()}`")
        with pytest.raises(glue.exceptions.EntityNotFoundException):
            glue.get_table(DatabaseName="test_db", Name=name)
        assert not list(root.rglob("*.parquet"))

        root.mkdir(exist_ok=True)
        spark.sql(f"{create} SELECT TRY_CAST(raw AS INT) AS reading, sensor FROM parquet.`{source.as_uri()}`")
        stored = glue.get_table(DatabaseName="test_db", Name=name)["Table"]
        assert stored["StorageDescriptor"]["Location"].rstrip("/") == root.as_uri()
        if partitioning:
            assert _partition_values(glue, name) == {("a",), ("b",)}
        assert spark.table(table).orderBy("sensor", "reading").collect() == [(7, "a"), (12, "a"), (None, "b")]


@pytest.mark.parametrize("kind", ["TABLE", "VIEW"])
def test_ctas_checks_existing_name_before_writing(spark, tmp_path, kind):
    table = "test_db.ctas_existing"
    root = tmp_path / "unused"
    if kind == "VIEW":
        spark.sql(f"CREATE VIEW {table} AS SELECT 1 AS id")
    else:
        spark.sql(f"CREATE TABLE {table} (id INT) USING parquet LOCATION '{(tmp_path / 'existing').as_uri()}'")
        spark.sql(f"INSERT INTO {table} VALUES (1)")
    try:
        target = f"{table} USING parquet LOCATION '{root.as_uri()}' AS SELECT id FROM range(3)"
        with pytest.raises(PySparkException, match="already exists"):
            spark.sql(f"CREATE TABLE {target}")
        spark.sql(f"CREATE TABLE IF NOT EXISTS {target}")
        assert not root.exists()
        assert spark.table(table).collect() == [(1,)]
    finally:
        spark.sql(f"DROP {kind} {table}")


def test_ctas_view_conflict_precedes_managed_location_check(spark, tmp_path):
    spark.sql(f"CREATE DATABASE view_db LOCATION '{tmp_path.as_uri()}'")
    try:
        spark.sql("CREATE VIEW view_db.v AS SELECT 1 AS id")
        sentinel = tmp_path / "v" / "sentinel"
        sentinel.parent.mkdir(exist_ok=True)
        sentinel.write_text("keep")
        target = "view_db.v USING parquet AS SELECT id FROM range(3)"
        with pytest.raises(PySparkException, match="View already exists"):
            spark.sql(f"CREATE TABLE {target}")
        spark.sql(f"CREATE TABLE IF NOT EXISTS {target}")
        assert spark.table("view_db.v").collect() == [(1,)]
        assert list(sentinel.parent.iterdir()) == [sentinel]
        assert sentinel.read_text() == "keep"
    finally:
        spark.sql("DROP DATABASE view_db CASCADE")


def test_ctas_and_save_as_table_modes(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    ctas_name = "ctas_partitioned"
    ctas_table = f"test_db.{ctas_name}"
    ctas_loc = tmp_path / ctas_name
    spark.sql(
        f"CREATE TABLE {ctas_table} USING parquet PARTITIONED BY (p) LOCATION '{ctas_loc.as_uri()}' "
        f"AS SELECT id, CAST(id % 2 AS STRING) AS p FROM VALUES (1), (2), (3) AS t(id)"
    )
    with _drop_table_after(spark, ctas_table):
        assert _partition_values(glue, ctas_name) == {("0",), ("1",)}
        assert sorted(spark.table(ctas_table).collect()) == [(1, "1"), (2, "0"), (3, "1")]

    sat_name = "save_as_table_modes"
    sat_table = f"test_db.{sat_name}"
    sat_loc = tmp_path / sat_name
    df1 = spark.createDataFrame([(1, "x"), (2, "y")], "id INT, p STRING")
    with _drop_table_after(spark, sat_table):
        # Overwrite mode when table does not exist yet creates and registers partitions.
        df1.write.format("parquet").mode("overwrite").partitionBy("P").option("path", sat_loc.as_uri()).saveAsTable(
            sat_table
        )
        assert _partition_values(glue, sat_name) == {("x",), ("y",)}
        assert sorted(spark.table(sat_table).collect()) == [(1, "x"), (2, "y")]

        # Ignore mode leaves existing table and partitions intact.
        df_ignore = spark.createDataFrame([(99, "ignored")], "id INT, p STRING")
        df_ignore.write.format("parquet").mode("ignore").partitionBy("p").option("path", sat_loc.as_uri()).saveAsTable(
            sat_table
        )
        assert sorted(spark.table(sat_table).collect()) == [(1, "x"), (2, "y")]

        # Append mode registers new partitions and retains old ones.
        df2 = spark.createDataFrame([(3, "z")], "id INT, p STRING")
        df2.write.format("parquet").mode("append").partitionBy("p").saveAsTable(sat_table)
        assert _partition_values(glue, sat_name) == {("x",), ("y",), ("z",)}
        assert sorted(spark.table(sat_table).collect()) == [(1, "x"), (2, "y"), (3, "z")]

        # Overwrite mode replaces schema, partition columns, and Glue partitions.
        df3 = spark.createDataFrame([(10, "new_val", 2025)], "k INT, label STRING, yr INT")
        df3.write.format("parquet").mode("overwrite").partitionBy("yr").option("path", sat_loc.as_uri()).saveAsTable(
            sat_table
        )
        assert _partition_values(glue, sat_name) == {("2025",)}
        assert spark.table(sat_table).collect() == [(10, "new_val", 2025)]


def test_insert_into_api_and_write_to_v2(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "write_to_v2_part"
    table = f"test_db.{name}"
    location = tmp_path / name

    with _drop_table_after(spark, table):
        df1 = spark.createDataFrame([(1, "a"), (2, "b")], "id INT, p STRING")
        df1.writeTo(table).using("parquet").partitionedBy("p").option("path", location.as_uri()).create()
        assert _partition_values(glue, name) == {("a",), ("b",)}
        assert sorted(spark.table(table).collect()) == [(1, "a"), (2, "b")]

        df2 = spark.createDataFrame([(3, "c")], "id INT, p STRING")
        df2.writeTo(table).append()
        assert _partition_values(glue, name) == {("a",), ("b",), ("c",)}

        df3 = spark.createDataFrame([(20, "b"), (40, "d")], "id INT, p STRING")
        df3.writeTo(table).overwritePartitions()
        assert _partition_values(glue, name) == {("a",), ("b",), ("c",), ("d",)}
        assert sorted(spark.table(table).collect()) == [(1, "a"), (3, "c"), (20, "b"), (40, "d")]

        df4 = spark.createDataFrame([(50, "e")], "id INT, p STRING")
        df4.write.insertInto(table, overwrite=False)
        assert sorted(spark.table(table).collect()) == [(1, "a"), (3, "c"), (20, "b"), (40, "d"), (50, "e")]

        df5 = spark.createDataFrame([(60, "f")], "id INT, p STRING")
        df5.write.insertInto(table, overwrite=True)
        assert _partition_values(glue, name) == {("f",)}
        assert spark.table(table).collect() == [(60, "f")]


def test_static_and_mixed_partition_insert_and_overwrite(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "static_mixed_part"
    table = f"test_db.{name}"
    location = tmp_path / name

    spark.sql(
        f"CREATE TABLE {table} (id INT, p1 INT, p2 STRING) USING parquet "
        f"PARTITIONED BY (p1, p2) LOCATION '{location.as_uri()}'"
    )
    with _drop_table_after(spark, table):
        spark.sql(f"INSERT INTO {table} PARTITION (p1=1, p2='a') VALUES (10)")
        spark.sql(f"INSERT INTO {table} PARTITION (p1=1, p2) VALUES (11, 'b'), (12, 'c')")
        spark.sql(f"INSERT INTO {table} PARTITION (p1=2, p2='x') VALUES (20)")
        assert _partition_values(glue, name) == {("1", "a"), ("1", "b"), ("1", "c"), ("2", "x")}

        # Overwrite a single full static partition.
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p1=1, p2='a') VALUES (100)")
        assert sorted(spark.table(table).collect()) == [
            (11, 1, "b"),
            (12, 1, "c"),
            (20, 2, "x"),
            (100, 1, "a"),
        ]

        # Overwrite a static prefix with a dynamic tail.
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p1=1, p2) VALUES (30, 'd')")
        assert _partition_values(glue, name) == {("1", "d"), ("2", "x")}
        assert sorted(spark.table(table).collect()) == [(20, 2, "x"), (30, 1, "d")]

        # Empty full-static overwrite clears rows while keeping the static partition registered.
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p1=1, p2='d') SELECT 1 WHERE false")
        assert _partition_values(glue, name) == {("1", "d"), ("2", "x")}
        assert sorted(spark.table(table).collect()) == [(20, 2, "x")]

        # Empty full-static append registers the empty static partition in Glue.
        spark.sql(f"INSERT INTO {table} PARTITION (p1=3, p2='empty_append') SELECT 1 WHERE false")
        assert _partition_values(glue, name) == {("1", "d"), ("2", "x"), ("3", "empty_append")}
        assert sorted(spark.table(table).collect()) == [(20, 2, "x")]

        # Empty full-table overwrite drops all partitions from Glue.
        spark.sql(f"INSERT OVERWRITE {table} SELECT 1 AS id, 1 AS p1, 'x' AS p2 WHERE false")
        assert _list_glue_partitions(glue, name) == []
        assert spark.table(table).collect() == []

        # Static partition validation errors.
        with pytest.raises(Exception, match="cannot follow a dynamic partition"):
            spark.sql(f"INSERT INTO {table} PARTITION (p1, p2='a') VALUES (1, 1)")
        with pytest.raises(Exception, match="must specify all 2 partition columns"):
            spark.sql(f"INSERT INTO {table} PARTITION (p1=1) VALUES (1, 'a')")
        with pytest.raises(Exception, match="empty string"):
            spark.sql(f"INSERT INTO {table} PARTITION (p1=1, p2='') VALUES (1)")


@pytest.mark.parametrize("file_format", ["parquet", "csv", "json"])
def test_dynamic_partition_overwrite_modes(spark, moto_endpoint, tmp_path, file_format):
    glue = _glue_client(moto_endpoint)
    name = f"dynamic_overwrite_{file_format}"
    table = f"test_db.{name}"
    location = tmp_path / name

    spark.sql(
        f"CREATE TABLE {table} (id INT, p STRING) USING {file_format} PARTITIONED BY (p) LOCATION '{location.as_uri()}'"
    )
    with _drop_table_after(spark, table), _spark_conf(spark, _PARTITION_OVERWRITE_MODE):
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
        spark.conf.set(_PARTITION_OVERWRITE_MODE, "dynamic")

        # Dynamic overwrite replaces only touched partition 'b' and adds 'c', preserving 'a'.
        spark.sql(f"INSERT OVERWRITE {table} VALUES (20, 'b'), (30, 'c')")
        assert _partition_values(glue, name) == {("a",), ("b",), ("c",)}
        assert sorted(spark.table(table).collect()) == [(1, "a"), (20, "b"), (30, "c")]

        # Empty dynamic overwrite keeps all existing partitions intact.
        spark.sql(f"INSERT OVERWRITE {table} SELECT 1, 'a' WHERE false")
        assert _partition_values(glue, name) == {("a",), ("b",), ("c",)}
        assert sorted(spark.table(table).collect()) == [(1, "a"), (20, "b"), (30, "c")]

        # Full-static overwrite remains static even in dynamic mode (empties 'a').
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p='a') SELECT 1 WHERE false")
        assert _partition_values(glue, name) == {("a",), ("b",), ("c",)}
        assert sorted(spark.table(table).collect()) == [(20, "b"), (30, "c")]

        # insertInto follows the session overwrite mode even when a writer option specifies static.
        df_opt = spark.createDataFrame([(200, "b"), (400, "d")], "id INT, p STRING")
        df_opt.write.option("partitionOverwriteMode", "static").insertInto(table, overwrite=True)
        assert _partition_values(glue, name) == {("a",), ("b",), ("c",), ("d",)}
        assert sorted(spark.table(table).collect()) == [(30, "c"), (200, "b"), (400, "d")]

        # With session config set to static, insertInto performs a static overwrite even with dynamic option.
        spark.conf.set(_PARTITION_OVERWRITE_MODE, "static")
        df_static = spark.createDataFrame([(500, "e")], "id INT, p STRING")
        df_static.write.option("partitionOverwriteMode", "dynamic").insertInto(table, overwrite=True)
        assert _partition_values(glue, name) == {("e",)}
        assert spark.table(table).collect() == [(500, "e")]

        # Explicit partitionOverwriteMode option still overrides static session config for path writes.
        ds_dir = tmp_path / f"ds_dynamic_{file_format}"
        spark.createDataFrame([(1, "a"), (2, "b")], "id INT, p STRING").write.format(file_format).partitionBy("p").save(
            ds_dir.as_uri()
        )
        spark.createDataFrame([(20, "b"), (30, "c")], "id INT, p STRING").write.format(file_format).mode(
            "overwrite"
        ).option("partitionOverwriteMode", "dynamic").partitionBy("p").save(ds_dir.as_uri())
        assert sorted(spark.read.format(file_format).schema("id INT, p STRING").load(ds_dir.as_uri()).collect()) == [
            (1, "a"),
            (20, "b"),
            (30, "c"),
        ]


def test_partition_value_edge_cases_roundtrip(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "edge_case_partitions"
    table = f"test_db.{name}"
    location = tmp_path / name

    spark.sql(
        f"CREATE TABLE {table} (id INT, s STRING, d DATE, dec DECIMAL(10, 2), flag BOOLEAN) "
        f"USING parquet PARTITIONED BY (s, d, dec, flag) LOCATION '{location.as_uri()}'"
    )
    with _drop_table_after(spark, table):
        rows = [
            (1, "a/b", datetime.date(2024, 2, 29), Decimal("1.50"), True),
            (2, "50%", datetime.date(2024, 1, 1), Decimal("-0.05"), False),
            (3, "a b", datetime.date(2024, 1, 2), Decimal("0.00"), True),
            (4, "é", datetime.date(2024, 1, 3), Decimal("10.25"), False),
            (5, "a%2Fb", datetime.date(2024, 1, 4), Decimal("2.00"), True),
            (6, "a=b", datetime.date(2024, 1, 5), Decimal("3.00"), False),
            (7, None, None, None, None),
            (8, "", datetime.date(2024, 1, 6), Decimal("4.00"), True),
        ]
        df = spark.createDataFrame(rows, "id INT, s STRING, d DATE, dec DECIMAL(10, 2), flag BOOLEAN")
        df.write.insertInto(table, overwrite=False)

        glue_values = _partition_values(glue, name)
        assert ("a/b", "2024-02-29", "1.50", "true") in glue_values
        assert ("50%", "2024-01-01", "-0.05", "false") in glue_values
        assert ("a%2Fb", "2024-01-04", "2.00", "true") in glue_values
        assert (
            "__HIVE_DEFAULT_PARTITION__",
            "__HIVE_DEFAULT_PARTITION__",
            "__HIVE_DEFAULT_PARTITION__",
            "__HIVE_DEFAULT_PARTITION__",
        ) in glue_values

        expected = [
            (1, "a/b", datetime.date(2024, 2, 29), Decimal("1.50"), True),
            (2, "50%", datetime.date(2024, 1, 1), Decimal("-0.05"), False),
            (3, "a b", datetime.date(2024, 1, 2), Decimal("0.00"), True),
            (4, "é", datetime.date(2024, 1, 3), Decimal("10.25"), False),
            (5, "a%2Fb", datetime.date(2024, 1, 4), Decimal("2.00"), True),
            (6, "a=b", datetime.date(2024, 1, 5), Decimal("3.00"), False),
            (7, None, None, None, None),
            (8, None, datetime.date(2024, 1, 6), Decimal("4.00"), True),
        ]
        actual = sorted(spark.table(table).collect(), key=lambda r: r.id)
        assert actual == expected
        assert spark.table(table).where("s = 'a/b'").select("id").collect() == [(1,)]
        assert spark.table(table).where("s = 'a%2Fb'").select("id").collect() == [(5,)]
        assert sorted(r.id for r in spark.table(table).where("s IS NULL").collect()) == [7, 8]


def test_custom_partition_locations_append_and_overwrite(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "custom_loc_part"
    table = f"test_db.{name}"
    table_root = tmp_path / "table_root"
    custom_dir = tmp_path / "external_custom_p1"
    custom_dir.mkdir(parents=True)
    pq.write_table(pa.table({"id": pa.array([1], type=pa.int32())}), custom_dir / "initial.parquet")

    spark.sql(f"CREATE TABLE {table} (id INT, p INT) USING parquet PARTITIONED BY (p) LOCATION '{table_root.as_uri()}'")
    with _drop_table_after(spark, table), _spark_conf(spark, _PARTITION_OVERWRITE_MODE):
        _create_glue_partition(glue, name, ["1"], location=custom_dir.as_uri())

        # Append merges into the existing custom partition location without changing it in Glue.
        spark.sql(f"INSERT INTO {table} VALUES (2, 1), (3, 2)")
        by_val = {tuple(p["Values"]): p["StorageDescriptor"]["Location"] for p in _list_glue_partitions(glue, name)}
        assert by_val[("1",)] == custom_dir.as_uri()
        assert sorted(spark.table(table).collect()) == [(1, 1), (2, 1), (3, 2)]

        # Dynamic overwrite replaces data inside the custom location while keeping it in Glue.
        spark.conf.set(_PARTITION_OVERWRITE_MODE, "dynamic")
        spark.sql(f"INSERT OVERWRITE {table} VALUES (10, 1)")
        by_val = {tuple(p["Values"]): p["StorageDescriptor"]["Location"] for p in _list_glue_partitions(glue, name)}
        assert by_val[("1",)] == custom_dir.as_uri()
        assert sorted(spark.table(table).collect()) == [(3, 2), (10, 1)]

        # Static full overwrite without p=1 drops p=1 from Glue and cleans its custom directory.
        spark.conf.set(_PARTITION_OVERWRITE_MODE, "static")
        spark.sql(f"INSERT OVERWRITE {table} VALUES (99, 9)")
        assert _partition_values(glue, name) == {("9",)}
        assert spark.table(table).collect() == [(99, 9)]
        assert list(custom_dir.glob("*.parquet")) == []


@pytest.mark.parametrize("file_format", ["parquet", "json"])
def test_custom_location_collision_and_nested_stale_files_dynamic_overwrite(
    spark, moto_endpoint, tmp_path, file_format
):
    glue = _glue_client(moto_endpoint)
    name = f"custom_collision_{file_format}"
    table = f"test_db.{name}"
    root = tmp_path / name
    dir_pb = root / "p=b"
    dir_custom_b = tmp_path / f"custom_b_{file_format}"
    nested_stale = dir_custom_b / "nested"
    dir_pb.mkdir(parents=True)
    nested_stale.mkdir(parents=True)

    if file_format == "parquet":
        pq.write_table(pa.table({"id": pa.array([1], type=pa.int32())}), dir_pb / "a.parquet")
        pq.write_table(pa.table({"id": pa.array([2], type=pa.int32())}), dir_custom_b / "b.parquet")
        pq.write_table(pa.table({"id": pa.array([99], type=pa.int32())}), nested_stale / "old.parquet")
    else:
        (dir_pb / "a.json").write_text('{"id":1}\n')
        (dir_custom_b / "b.json").write_text('{"id":2}\n')
        (nested_stale / "old.json").write_text('{"id":99}\n')

    spark.sql(
        f"CREATE TABLE {table} (id INT, p STRING) USING {file_format} PARTITIONED BY (p) LOCATION '{root.as_uri()}'"
    )
    with _drop_table_after(spark, table), _spark_conf(spark, _PARTITION_OVERWRITE_MODE, "dynamic"):
        # Partition 'a' lives at root/p=b and partition 'b' lives at a separate custom location.
        _create_glue_partition(glue, name, ["a"], location=f"file://{dir_pb}")
        _create_glue_partition(glue, name, ["b"], location=f"file://{dir_custom_b}")
        spark.sql(f"INSERT OVERWRITE {table} VALUES (20, 'b')")

        # Partition 'a' at root/p=b must remain intact, while nested stale files under 'b' are removed.
        assert sorted(spark.table(table).collect()) == [(1, "a"), (20, "b")]
        assert list(nested_stale.glob("*")) == []


def test_staged_overwrite_preserves_old_files_on_publish_failure(spark, tmp_path):
    name = "staged_rollback_json"
    table = f"test_db.{name}"
    root = tmp_path / name

    spark.sql(f"CREATE TABLE {table} (id INT, p STRING) USING json PARTITIONED BY (p) LOCATION '{root.as_uri()}'")
    with _drop_table_after(spark, table), _spark_conf(spark, _PARTITION_OVERWRITE_MODE):
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
        dir_b = root / "p=b"
        orig_mode = dir_b.stat().st_mode
        dir_b.chmod(0o555)
        try:
            probe = dir_b / ".perm_probe"
            try:
                probe.write_text("x")
            except PermissionError:
                pass
            else:
                probe.unlink(missing_ok=True)
                pytest.skip("filesystem permissions not enforced (running as root)")
            spark.conf.set(_PARTITION_OVERWRITE_MODE, "dynamic")
            with pytest.raises(Exception, match=r"(?i)permission|denied|unable"):
                spark.sql(f"INSERT OVERWRITE {table} VALUES (10, 'a'), (20, 'b')")
        finally:
            dir_b.chmod(orig_mode)
        # Original files in both 'a' and 'b' must remain intact after the failed publish.
        assert sorted(spark.table(table).collect()) == [(1, "a"), (2, "b")]


def test_save_as_table_overwrite_preserves_existing_table_on_runtime_error(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "replace_runtime_error"
    table = f"test_db.{name}"
    location = tmp_path / name

    df1 = spark.createDataFrame([(1, "a")], "id INT, p STRING")
    df1.write.format("parquet").mode("overwrite").partitionBy("p").option("path", location.as_uri()).saveAsTable(table)
    with _drop_table_after(spark, table):
        bad_df = spark.sql(
            "SELECT CASE WHEN id = 1 THEN raise_error('boom') ELSE id END AS id, 'b' AS p FROM VALUES (1) AS t(id)"
        )
        with pytest.raises(Exception, match="boom"):
            bad_df.write.format("parquet").mode("overwrite").partitionBy("p").option(
                "path", location.as_uri()
            ).saveAsTable(table)

        assert _partition_values(glue, name) == {("a",)}
        assert spark.table(table).collect() == [(1, "a")]


def test_reject_incompatible_existing_partition_format(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "mixed_format_guard"
    table = f"test_db.{name}"
    root = tmp_path / name
    json_dir = tmp_path / "json_p1"
    json_dir.mkdir()
    (json_dir / "data.json").write_text('{"id":1}\n')

    spark.sql(f"CREATE TABLE {table} (id INT, p INT) USING parquet PARTITIONED BY (p) LOCATION '{root.as_uri()}'")
    with _drop_table_after(spark, table):
        _create_glue_partition(glue, name, ["1"], fmt="json", location=json_dir.as_uri())
        with pytest.raises(Exception, match="incompatible format"):
            spark.sql(f"INSERT INTO {table} VALUES (2, 1)")
        assert spark.table(table).collect() == [(1, 1)]
        assert list(json_dir.glob("*.parquet")) == []


def test_crawler_csv_table_write_uses_delimiter_and_header(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "crawler_csv_write"
    part_a = tmp_path / "p=alpha"
    part_a.mkdir(parents=True)
    (part_a / "data.csv").write_text("id|label\n1|first\n")

    _create_glue_table(
        glue,
        name,
        fmt="csv",
        columns=[("id", "int"), ("label", "string")],
        partition_keys=[("p", "string")],
        parameters={
            "spark.sql.sources.provider": "hive",
            "classification": "csv",
            "skip.header.line.count": "1",
        },
        serde_params={"separatorChar": "|", "path": tmp_path.as_uri()},
    )
    try:
        _create_glue_partition(glue, name, ["alpha"], location=f"file://{part_a}")
        spark.sql(f"INSERT INTO test_db.{name} VALUES (3, 'three', 'beta')")
        written_files = list((tmp_path / "p=beta").glob("*.csv"))
        assert len(written_files) == 1
        assert written_files[0].read_text().splitlines() == ["id|label", "3|three"]
        assert spark.table(f"test_db.{name}").orderBy("id").collect() == [
            (1, "first", "alpha"),
            (3, "three", "beta"),
        ]
    finally:
        glue.delete_table(DatabaseName="test_db", Name=name)


def test_partition_column_name_with_equals_and_case_sensitive_resolution(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "equals_col_name"
    table = f"test_db.{name}"
    location = tmp_path / name

    spark.sql(
        f"CREATE TABLE {table} (id INT, `a=b` STRING) USING parquet "
        f"PARTITIONED BY (`a=b`) LOCATION '{location.as_uri()}'"
    )
    with _drop_table_after(spark, table):
        spark.sql(f"INSERT INTO {table} VALUES (1, 'west')")
        assert _partition_values(glue, name) == {("west",)}
        assert spark.table(table).collect() == [(1, "west")]

    with _spark_conf(spark, "spark.sql.caseSensitive", "true"), _drop_table_after(spark, "test_db.case_sens_tbl"):
        df = spark.createDataFrame([(1, "x")], "id INT, p STRING")
        with pytest.raises(Exception, match="does not exist"):
            df.write.format("parquet").partitionBy("P").save((tmp_path / "case_sens_path").as_uri())
        with pytest.raises(Exception, match="does not exist"):
            df.write.format("parquet").mode("overwrite").partitionBy("P").option(
                "path", (tmp_path / "case_sens_tbl").as_uri()
            ).saveAsTable("test_db.case_sens_tbl")


@pytest.mark.parametrize("file_format", ["parquet", "json"])
def test_reject_destination_owned_by_another_partition(spark, moto_endpoint, tmp_path, file_format):
    glue = _glue_client(moto_endpoint)
    name = f"dest_owner_guard_{file_format}"
    table = f"test_db.{name}"
    root = tmp_path / name
    dir_pb = root / "p=b"
    dir_pb.mkdir(parents=True)
    if file_format == "parquet":
        pq.write_table(pa.table({"id": pa.array([1], type=pa.int32())}), dir_pb / "a.parquet")
    else:
        (dir_pb / "a.json").write_text('{"id":1}\n')

    spark.sql(
        f"CREATE TABLE {table} (id INT, p STRING) USING {file_format} PARTITIONED BY (p) LOCATION '{root.as_uri()}'"
    )
    with _drop_table_after(spark, table), _spark_conf(spark, _PARTITION_OVERWRITE_MODE, "dynamic"):
        # Partition 'a' owns the default path for unregistered partition 'b'.
        _create_glue_partition(glue, name, ["a"], location=f"file://{dir_pb}")
        with pytest.raises(Exception, match="already owned by partition"):
            spark.sql(f"INSERT OVERWRITE {table} VALUES (20, 'b')")
        with pytest.raises(Exception, match="already owned by partition"):
            spark.sql(f"INSERT INTO {table} VALUES (20, 'b')")
        assert spark.table(table).collect() == [(1, "a")]
        assert _partition_values(glue, name) == {("a",)}


def test_multi_partition_json_append_with_unavailable_store_rolls_back(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "unavailable_store_json"
    table = f"test_db.{name}"
    root = tmp_path / name
    dir_a = root / "p=a"
    dir_a.mkdir(parents=True)
    (dir_a / "initial.json").write_text('{"id":1}\n')

    spark.sql(f"CREATE TABLE {table} (id INT, p STRING) USING json PARTITIONED BY (p) LOCATION '{root.as_uri()}'")
    with _drop_table_after(spark, table):
        _create_glue_partition(glue, name, ["a"], location=f"file://{dir_a}")
        _create_glue_partition(glue, name, ["b"], location="unavailable://missing-bucket/p=b")
        with pytest.raises(Exception, match="unavailable"):
            spark.sql(f"INSERT INTO {table} VALUES (2, 'a'), (3, 'b')")
        # Partition 'a' must remain untouched because all destination stores are resolved up front.
        assert spark.table(table).where("p = 'a'").collect() == [(1, "a")]
        assert [p.name for p in dir_a.glob("*.json")] == ["initial.json"]


def test_reject_incompatible_csv_partition_options(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "csv_partition_opt_guard"
    table = f"test_db.{name}"
    root = tmp_path / name
    part_dir = root / "p=1"
    part_dir.mkdir(parents=True)
    (part_dir / "data.csv").write_text("1|old\n")

    spark.sql(
        f"CREATE TABLE {table} (id INT, label STRING, p INT) USING csv PARTITIONED BY (p) LOCATION '{root.as_uri()}'"
    )
    with _drop_table_after(spark, table):
        _create_glue_partition(
            glue,
            name,
            ["1"],
            location=f"file://{part_dir}",
            serde_lib="org.apache.hadoop.hive.serde2.OpenCSVSerde",
            serde_params={"separatorChar": "|"},
        )
        assert spark.table(table).collect() == [(1, "old", 1)]
        with pytest.raises(Exception, match="incompatible option 'delimiter'"):
            spark.sql(f"INSERT INTO {table} VALUES (2, 'new', 1)")
        assert spark.table(table).collect() == [(1, "old", 1)]
        assert [p.name for p in part_dir.glob("*.csv")] == ["data.csv"]


def test_reject_existing_partition_with_missing_location(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "missing_part_loc"
    table = f"test_db.{name}"
    root = tmp_path / name

    spark.sql(f"CREATE TABLE {table} (id INT, p INT) USING parquet PARTITIONED BY (p) LOCATION '{root.as_uri()}'")
    with _drop_table_after(spark, table):
        _create_glue_partition(glue, name, ["1"])
        with pytest.raises(Exception, match="storage location is missing"):
            spark.sql(f"INSERT INTO {table} VALUES (10, 1)")
        assert not (root / "p=1").exists()


def test_replace_table_changes_partition_arity_in_place(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "replace_arity"
    table = f"test_db.{name}"
    loc = tmp_path / name

    df1 = spark.createDataFrame([(1, "x"), (2, "y")], "id INT, p STRING")
    with _drop_table_after(spark, table):
        df1.write.format("parquet").mode("overwrite").partitionBy("p").option("path", loc.as_uri()).saveAsTable(table)
        assert _partition_values(glue, name) == {("x",), ("y",)}

        df2 = spark.createDataFrame([(10, 2025, 1), (20, 2025, 2)], "k INT, yr INT, mo INT")
        df2.write.format("parquet").mode("overwrite").partitionBy("yr", "mo").option("path", loc.as_uri()).saveAsTable(
            table
        )
        assert _partition_values(glue, name) == {("2025", "1"), ("2025", "2")}
        assert sorted(spark.table(table).collect()) == [(10, 2025, 1), (20, 2025, 2)]


def test_static_overwrite_preserves_files_shared_with_untouched_partition(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "shared_dir_static_overwrite"
    table = f"test_db.{name}"
    root = tmp_path / name
    shared_dir = tmp_path / "shared_part_dir"
    shared_dir.mkdir(parents=True)
    pq.write_table(pa.table({"id": pa.array([42], type=pa.int32())}), shared_dir / "shared.parquet")

    spark.sql(
        f"CREATE TABLE {table} (id INT, p1 INT, p2 INT) USING parquet "
        f"PARTITIONED BY (p1, p2) LOCATION '{root.as_uri()}'"
    )
    with _drop_table_after(spark, table):
        for values in (["1", "1"], ["2", "1"]):
            _create_glue_partition(glue, name, values, location=shared_dir.as_uri())
        # Empty static-prefix overwrite drops (1, 1) while retaining (2, 1) and the shared file.
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p1=1, p2) SELECT 1 AS id, 1 AS p2 WHERE false")
        assert _partition_values(glue, name) == {("2", "1")}
        assert list(shared_dir.glob("*.parquet")) == [shared_dir / "shared.parquet"]
        assert spark.table(table).collect() == [(42, 2, 1)]


def test_reject_delta_replace_preserves_existing_glue_table_and_partitions(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "delta_replace_rejected"
    table = f"test_db.{name}"
    loc = tmp_path / name

    spark.sql(f"CREATE TABLE {table} (id INT, p STRING) USING parquet PARTITIONED BY (p) LOCATION '{loc.as_uri()}'")
    with _drop_table_after(spark, table):
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a')")
        assert _partition_values(glue, name) == {("a",)}

        bad_df = spark.sql(
            "SELECT CASE WHEN id = 1 THEN raise_error('boom') ELSE id END AS id, 'b' AS p FROM VALUES (1) AS t(id)"
        )
        with pytest.raises(Exception, match="does not support REPLACE"):
            bad_df.write.format("delta").mode("overwrite").option("path", loc.as_uri()).saveAsTable(table)

        assert _partition_values(glue, name) == {("a",)}
        assert spark.table(table).collect() == [(1, "a")]


def test_reject_incompatible_inherited_csv_options(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "csv_inherited_opt_guard"
    table = f"test_db.{name}"
    root = tmp_path / name
    part_dir = root / "p=1"
    part_dir.mkdir(parents=True)
    (part_dir / "data.csv").write_text("1,one\n")

    spark.sql(
        f"CREATE TABLE {table} (id INT, label STRING, p INT) USING csv PARTITIONED BY (p) LOCATION '{root.as_uri()}'"
    )
    with _drop_table_after(spark, table):
        # Partition has no explicit SerDe options and inherits the comma-delimited table defaults.
        _create_glue_partition(glue, name, ["1"], location=f"file://{part_dir}")
        assert spark.table(table).collect() == [(1, "one", 1)]

        df_existing = spark.createDataFrame([(2, "two", 1)], "id INT, label STRING, p INT")
        with pytest.raises(Exception, match="incompatible option 'delimiter'"):
            df_existing.write.format("csv").option("delimiter", "|").mode("append").insertInto(table)

        df_new = spark.createDataFrame([(3, "three", 2)], "id INT, label STRING, p INT")
        with pytest.raises(Exception, match="incompatible option 'delimiter'"):
            df_new.write.format("csv").option("delimiter", "|").mode("append").insertInto(table)

        assert spark.table(table).collect() == [(1, "one", 1)]
        assert _partition_values(glue, name) == {("1",)}


def test_spark_datasource_placeholder_location_uses_serde_path(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "spark_placeholder_loc"
    table = f"test_db.{name}"
    placeholder = tmp_path / f"{name}-__PLACEHOLDER__"
    real_dir = tmp_path / "real_table_data"
    real_dir.mkdir(parents=True)

    _create_glue_table(
        glue,
        name,
        fmt="parquet",
        columns=[("id", "int")],
        location=placeholder.as_uri(),
        partition_keys=[("p", "string")],
        parameters={"spark.sql.sources.provider": "parquet"},
        serde_params={"path": real_dir.as_uri()},
    )
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a')")
        partitions = _list_glue_partitions(glue, name)
        assert len(partitions) == 1
        assert partitions[0]["StorageDescriptor"]["Location"] == f"file://{real_dir / 'p=a'}"
        assert not placeholder.exists()
        assert spark.table(table).collect() == [(1, "a")]
    finally:
        glue.delete_table(DatabaseName="test_db", Name=name)


def test_ctas_rejects_conflicting_read_options_before_publish(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "conflicting_read_options"
    table = f"test_db.{name}"
    root = tmp_path / name

    def create(options):
        spark.sql(
            f"CREATE TABLE {table} USING json OPTIONS ({options}) PARTITIONED BY (p) "
            f"LOCATION '{root.as_uri()}' AS SELECT 42 AS id, 1 AS p"
        )

    with _drop_table_after(spark, table):
        with pytest.raises(PySparkException, match="invalid or conflicting read options"):
            create("pathGlobFilter '*', path_glob_filter '*.json'")
        with pytest.raises(glue.exceptions.EntityNotFoundException):
            glue.get_table(DatabaseName="test_db", Name=name)
        assert not list(root.rglob("*"))

        create("compression 'gzip', codec 'GZ'")
        assert spark.table(table).collect() == [(42, 1)]


@pytest.mark.parametrize(
    ("file_format", "lookup", "change"),
    [
        ("csv", 1, "delimiter"),
        ("csv", 1, "serde"),
        ("csv", 2, "location"),
        ("csv", 2, "schema"),
        ("csv", 2, "delimiter"),
        ("csv", 2, "ownership"),
        ("csv", 2, "equivalent"),
        ("json", 1, "compression"),
        ("json", 2, "codec"),
        ("json", 2, "equivalent"),
        ("json", 2, "invalid_codec"),
        ("text", 2, "lineSep"),
        ("text", 2, "wholeText"),
        ("json", 2, "glob"),
        ("json", 2, "ambiguous_glob"),
        ("json", 2, "invalid_records"),
        ("parquet", 2, "invalid_int96"),
    ],
)
def test_ctas_checks_table_before_partition_registration(moto_endpoint, tmp_path, file_format, lookup, change):
    import json
    from http.server import BaseHTTPRequestHandler
    from urllib.parse import urlsplit

    from pysail.testing._dev.containers.cloud_storage import forward_http_request, read_request_body, serve_local_http
    from pysail.testing.spark.session import spark_connect_server, spark_session_factory

    glue = _glue_client(moto_endpoint)
    upstream = urlsplit(moto_endpoint)
    name = f"partition_guard_{file_format}_{lookup}_{change}"
    root = tmp_path / name
    create_request = None
    # GetTable runs once after CreateTable and again under the partition registration lock.
    lookups = 0
    registered = False

    class SwapTable(BaseHTTPRequestHandler):
        def do_POST(self):
            nonlocal create_request, lookups, registered
            body = read_request_body(self)
            target = self.headers.get("X-Amz-Target")
            if target == "AWSGlue.CreateTable":
                create_request = json.loads(body)
            elif target == "AWSGlue.BatchCreatePartition":
                registered = True
            elif target == "AWSGlue.GetTable" and create_request is not None:
                lookups += 1
                if lookups == lookup:
                    table_input = create_request["TableInput"]
                    storage = table_input["StorageDescriptor"]
                    params = table_input.setdefault("Parameters", {})
                    if change == "location":
                        storage["Location"] = (tmp_path / "other").as_uri()
                    elif change == "ownership":
                        table_input["TableType"] = "EXTERNAL_TABLE"
                    elif change == "schema":
                        storage["Columns"][0]["Name"] = "other"
                    elif change == "delimiter":
                        params["option.delimiter"] = "|"
                    elif change == "serde":
                        storage["SerdeInfo"].setdefault("Parameters", {})["separatorChar"] = "|"
                    elif change in ("compression", "codec"):
                        params[f"option.{change}"] = "gzip"
                    elif change == "invalid_codec":
                        params["option.compression"] = " gzip "
                    elif change == "lineSep":
                        params["option.line_sep"] = "|"
                    elif change == "wholeText":
                        params["option.wholeText"] = "true"
                    elif change == "invalid_int96":
                        params["option.coerceInt96"] = "invalid"
                    elif change == "invalid_records":
                        params["option.schemaInferMaxRecords"] = "invalid"
                    elif change in ("glob", "ambiguous_glob"):
                        serde = storage["SerdeInfo"].setdefault("Parameters", {})
                        serde["pathGlobFilter"] = "*.missing"
                        if change == "ambiguous_glob":
                            serde["path_glob_filter"] = ""
                    elif file_format == "json":
                        params.pop("option.compression")
                        params["option.codec"] = "GZ"
                    else:
                        # An explicit table option overrides the SerDe's separator.
                        params["option.sep"] = params.pop("option.delimiter")
                        storage["SerdeInfo"].setdefault("Parameters", {})["separatorChar"] = "|"
                    glue.delete_table(DatabaseName="guard_db", Name=name)
                    glue.create_table(**create_request)
            forward_http_request(self, upstream.hostname, upstream.port, body)

    with serve_local_http(SwapTable) as endpoint:
        config = (
            f'[{{name="sail", type="glue", catalog_id="123456789012", region="us-east-1", endpoint_url="{endpoint}"}}]'
        )
        with (
            spark_connect_server(
                envs={"SAIL_CATALOG__LIST": config, "AWS_ACCESS_KEY_ID": "testing", "AWS_SECRET_ACCESS_KEY": "testing"}
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            table = f"guard_db.{name}"
            command = "CREATE OR REPLACE" if change == "ownership" else "CREATE"
            options = ""
            query = "SELECT 'left' AS a, 'right' AS b, 1 AS p"
            if file_format == "csv" and change != "serde":
                options = "OPTIONS (delimiter ';')"
            elif file_format == "json" and change in ("equivalent", "invalid_codec"):
                options = "OPTIONS (compression 'gzip')"
            elif file_format == "text":
                query = "SELECT 'left' AS value, 1 AS p"
            create = f"{command} TABLE {table} USING {file_format} {options} PARTITIONED BY (p) AS {query}"
            spark.sql(f"CREATE DATABASE guard_db LOCATION '{tmp_path.as_uri()}'")
            try:
                if change == "equivalent":
                    spark.sql(create)
                    assert registered
                    assert lookups == lookup
                    assert spark.table(table).collect() == [("left", "right", 1)]
                else:
                    with pytest.raises(PySparkException, match="changed before partition registration"):
                        spark.sql(create)
                    assert lookups == lookup
                    assert not registered
                    assert not glue.get_partitions(DatabaseName="guard_db", TableName=name)["Partitions"]
                [data] = _data_files(root / "p=1")
                if file_format == "json":
                    content = data.read_bytes()
                    if change in ("equivalent", "invalid_codec"):
                        content = gzip.decompress(content)
                    assert json.loads(content) == {"a": "left", "b": "right"}
                elif file_format == "parquet":
                    assert pq.ParquetFile(data).read().to_pylist() == [{"a": "left", "b": "right"}]
                elif file_format == "text":
                    assert data.read_text().splitlines() == ["left"]
                else:
                    assert data.read_text().splitlines() == ["left,right" if change == "serde" else "left;right"]
            finally:
                spark.sql("DROP DATABASE guard_db CASCADE")


def test_glue_proxy_concurrent_partition_conflict_and_post_commit_lookup_failure(moto_endpoint, tmp_path):
    import http.client
    import http.server
    import json
    import threading
    from urllib.parse import urlsplit

    from pysail.testing.spark.session import spark_connect_server, spark_session_factory

    glue = _glue_client(moto_endpoint)
    parsed_moto = urlsplit(moto_endpoint)
    state_lock = threading.Lock()
    state: dict[str, object] = {
        "inject_conflict_table": None,
        "conflict_location": None,
        "conflict_serde": None,
        "conflict_params": None,
        "fail_lookup_after": None,
        "fail_lookup": False,
        "fail_lookup_once": False,
        "reject_next": None,
        "delayed_creates": None,
        "replace_after_create": None,
        "recorded_ops": [],
    }

    @contextmanager
    def fail_lookup_after(operation, *, once=False):
        with state_lock:
            state["fail_lookup_after"] = operation
            state["fail_lookup_once"] = once
        try:
            yield
        finally:
            with state_lock:
                state["fail_lookup_after"] = None
                state["fail_lookup"] = False

    class GlueFaultProxy(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length)
            target = self.headers.get("X-Amz-Target", "")
            conflict_spec = None
            rejection = None
            inject_get_table_failure = False
            with state_lock:
                recorded = state["recorded_ops"]
                assert isinstance(recorded, list)
                recorded.append(target)

                if target == "AWSGlue.BatchCreatePartition" and state["inject_conflict_table"]:
                    conflict_spec = (
                        state["inject_conflict_table"],
                        state["conflict_location"],
                        state["conflict_serde"],
                        state["conflict_params"],
                    )
                    state["inject_conflict_table"] = None
                    state["conflict_serde"] = None
                    state["conflict_params"] = None

                delayed = state["delayed_creates"]
                if target == "AWSGlue.CreateTable" and isinstance(delayed, list):
                    delayed.append(json.loads(body))
                    self.close_connection = True
                    return

                reject_next = state["reject_next"]
                if isinstance(reject_next, tuple) and target == reject_next[0]:
                    _, rejection = reject_next
                    state["reject_next"] = None

                if target == "AWSGlue.GetTable" and state["fail_lookup"]:
                    if state["fail_lookup_once"]:
                        # A 400 bypasses the SDK's automatic retries.
                        state["fail_lookup"] = False
                        rejection = "InvalidInputException"
                    else:
                        inject_get_table_failure = True

            if conflict_spec is not None:
                table_name, conflict_loc, conflict_serde, conflict_params = conflict_spec
                sd: dict[str, object] = {"Location": conflict_loc}
                if conflict_serde is not None:
                    sd["SerdeInfo"] = conflict_serde
                partition_input: dict[str, object] = {"Values": ["1"], "StorageDescriptor": sd}
                if conflict_params is not None:
                    partition_input["Parameters"] = conflict_params
                glue.create_partition(
                    DatabaseName="test_db",
                    TableName=table_name,
                    PartitionInput=partition_input,
                )

            if rejection:
                payload = json.dumps({"__type": rejection, "message": "injected invalid request"}).encode()
                self.send_response(403 if rejection == "AccessDenied" else 400)
                self.send_header("Content-Type", "application/x-amz-json-1.1")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return

            if inject_get_table_failure:
                payload = b'{"__type":"InternalServiceException","message":"injected lookup failure"}'
                self.send_response(500)
                self.send_header("Content-Type", "application/x-amz-json-1.1")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return

            conn = http.client.HTTPConnection(parsed_moto.hostname, parsed_moto.port)
            try:
                conn.request(
                    "POST",
                    self.path,
                    body=body,
                    headers={k: v for k, v in self.headers.items() if k.lower() not in {"host", "content-length"}},
                )
                resp = conn.getresponse()
                resp_body = resp.read()
                status = resp.status
                content_type = resp.getheader("Content-Type", "application/x-amz-json-1.1")
            finally:
                conn.close()

            with state_lock:
                if target == state["fail_lookup_after"] and status == 200:
                    state["fail_lookup"] = True
                change = state["replace_after_create"]
                if target == "AWSGlue.CreateTable" and status == 200 and change:
                    state["replace_after_create"] = None
                    request = json.loads(body)
                    table_input = request["TableInput"]
                    descriptor = table_input["StorageDescriptor"]
                    if change == "schema":
                        descriptor["Columns"][0]["Name"] = "other"
                    else:
                        descriptor["Location"] = (tmp_path / "replacement").as_uri()
                    glue.delete_table(DatabaseName=request["DatabaseName"], Name=table_input["Name"])
                    glue.create_table(**request)

            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(resp_body)))
            self.end_headers()
            self.wfile.write(resp_body)

        def log_message(self, _fmt, *_args):
            return

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), GlueFaultProxy)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    proxy_endpoint = f"http://127.0.0.1:{port}"
    catalog_config = f'[{{name="sail", type="glue", catalog_id="123456789012", region="us-east-1", endpoint_url="{proxy_endpoint}"}}]'
    try:
        with (
            spark_connect_server(
                envs={
                    "SAIL_CATALOG__LIST": catalog_config,
                    "AWS_ACCESS_KEY_ID": "testing",
                    "AWS_SECRET_ACCESS_KEY": "testing",
                },
            ) as sail_server,
            spark_session_factory(sail_server.remote) as sessions,
        ):
            proxy_spark = sessions.create()
            proxy_spark.sql("CREATE DATABASE IF NOT EXISTS test_db")

            # 1. Concurrent partition creation at a different location must fail rather than report success.
            conflict_name = "concurrent_part_conflict"
            conflict_table = f"test_db.{conflict_name}"
            conflict_root = tmp_path / conflict_name
            other_dir = tmp_path / "other_custom_loc"
            other_dir.mkdir(parents=True)
            proxy_spark.sql(
                f"CREATE TABLE {conflict_table} (id INT, p INT) USING parquet "
                f"PARTITIONED BY (p) LOCATION '{conflict_root.as_uri()}'"
            )
            with _drop_table_after(proxy_spark, conflict_table):
                with state_lock:
                    state["inject_conflict_table"] = conflict_name
                    state["conflict_location"] = other_dir.as_uri()
                with pytest.raises(Exception, match="registered at"):
                    proxy_spark.sql(f"INSERT INTO {conflict_table} VALUES (10, 1)")

            # The service can finish a create after the client loses the connection.
            table = "test_db.late_create"
            create = (
                f"CREATE TABLE IF NOT EXISTS {table} USING parquet "
                f"LOCATION '{(tmp_path / 'late_create').as_uri()}' AS SELECT id FROM range(4)"
            )
            with _drop_table_after(proxy_spark, table):
                delayed = []
                with state_lock:
                    state["delayed_creates"] = delayed
                with pytest.raises(PySparkException, match="Could not confirm Glue table creation"):
                    proxy_spark.sql(create)
                with state_lock:
                    state["delayed_creates"] = None
                assert len(delayed) == 1
                glue.create_table(**delayed[0])
                proxy_spark.sql(create)
                assert sorted(proxy_spark.table(table).collect()) == [(i,) for i in range(4)]

            # A lookup failure after CreateTable must not empty the newly registered table.
            create_table = "test_db.create_lookup_failure"
            create_root = tmp_path / "create_lookup_failure"
            with _drop_table_after(proxy_spark, create_table):
                with (
                    fail_lookup_after("AWSGlue.CreateTable"),
                    pytest.raises(PySparkException, match="post-creation lookup failed"),
                ):
                    proxy_spark.sql(
                        f"CREATE TABLE {create_table} USING parquet LOCATION '{create_root.as_uri()}' AS SELECT 1 AS id"
                    )
                assert proxy_spark.table(create_table).collect() == [(1,)]

            # A transient lookup failure must not prevent partition registration.
            name = "create_partitioned_lookup_failure"
            table = f"test_db.{name}"
            create = (
                f"CREATE TABLE IF NOT EXISTS {table} USING parquet PARTITIONED BY (p) "
                f"LOCATION '{(tmp_path / name).as_uri()}' AS SELECT id, id % 2 AS p FROM range(4)"
            )
            with _drop_table_after(proxy_spark, table):
                with fail_lookup_after("AWSGlue.CreateTable", once=True):
                    proxy_spark.sql(create)
                assert _partition_values(glue, name) == {("0",), ("1",)}
                proxy_spark.sql(create)
                assert sorted(proxy_spark.table(table).collect()) == [(i, i % 2) for i in range(4)]

            # Neither the first lookup nor a retry may attach partitions to a changed table.
            for change in ("location", "schema"):
                name = f"concurrent_replace_{change}"
                table = f"test_db.{name}"
                root = tmp_path / name
                with _drop_table_after(proxy_spark, table):
                    with state_lock:
                        state["replace_after_create"] = change
                    with (
                        fail_lookup_after("AWSGlue.CreateTable" if change == "schema" else None, once=True),
                        pytest.raises(PySparkException, match="changed before partition registration"),
                    ):
                        proxy_spark.sql(
                            f"CREATE TABLE {table} USING parquet PARTITIONED BY (p) LOCATION '{root.as_uri()}' "
                            "AS SELECT id, id % 2 AS p FROM range(4)"
                        )
                    assert not _partition_values(glue, name)
                    assert sorted(pq.read_table(root).column("id").to_pylist()) == list(range(4))

            # A rejected managed create must leave the location reusable for both writers.
            warehouse = tmp_path / "managed"
            proxy_spark.sql(f"CREATE DATABASE retry_db LOCATION '{warehouse.as_uri()}'")
            try:
                query = "SELECT id, id % 2 AS p, id % 3 AS q FROM range(10)"

                def create_managed(table, fmt, command):
                    if command == "overwrite":
                        writer = proxy_spark.sql(query).write.format(fmt).mode("overwrite")
                        writer.partitionBy("p", "q").saveAsTable(table)
                    else:
                        proxy_spark.sql(f"{command} TABLE {table} USING {fmt} PARTITIONED BY (p, q) AS {query}")

                for fmt, command, rejection in (
                    ("parquet", "CREATE", "ValidationException"),
                    ("csv", "CREATE", "AccessDenied"),
                    ("parquet", "CREATE OR REPLACE", "ValidationException"),
                    ("csv", "overwrite", "ValidationException"),
                ):
                    name = f"retry_{fmt}_{command.lower().replace(' ', '_')}"
                    table = f"retry_db.{name}"
                    with state_lock:
                        state["reject_next"] = ("AWSGlue.CreateTable", rejection)
                    with pytest.raises(PySparkException, match="injected invalid request"):
                        create_managed(table, fmt, command)
                    with pytest.raises(glue.exceptions.EntityNotFoundException):
                        glue.get_table(DatabaseName="retry_db", Name=name)
                    assert not list((warehouse / name).glob("*"))
                    create_managed(table, fmt, command)
                    rows = proxy_spark.table(table).collect()
                    assert sorted(rows) == [(i, i % 2, i % 3) for i in range(10)]

                # Replacing an existing managed table must preserve pre-existing empty directories.
                table = "retry_db.retry_parquet_create"
                empty = warehouse / "retry_parquet_create" / "p=7" / "q=8"
                empty.mkdir(parents=True)
                with state_lock:
                    state["reject_next"] = ("AWSGlue.UpdateTable", "ValidationException")
                with pytest.raises(PySparkException, match="injected invalid request"):
                    proxy_spark.sql(
                        f"CREATE OR REPLACE TABLE {table} USING parquet PARTITIONED BY (p, q) "
                        "AS SELECT 42L AS id, 7L AS p, 8L AS q"
                    )
                assert empty.is_dir()
                assert not list(empty.iterdir())
                assert sorted(proxy_spark.table(table).collect()) == [(i, i % 2, i % 3) for i in range(10)]
            finally:
                proxy_spark.sql("DROP DATABASE retry_db CASCADE")

            # 2. A post-UpdateTable GetTable failure must not roll back newly published files.
            replace_name = "replace_lookup_failure"
            replace_table = f"test_db.{replace_name}"
            replace_root = tmp_path / replace_name
            df1 = proxy_spark.createDataFrame([(1, "a")], "id INT, p STRING")
            df1.write.format("parquet").mode("overwrite").partitionBy("p").option(
                "path", replace_root.as_uri()
            ).saveAsTable(replace_table)
            with _drop_table_after(proxy_spark, replace_table):
                df2 = proxy_spark.createDataFrame([(2, "b")], "k INT, p STRING")
                with (
                    fail_lookup_after("AWSGlue.UpdateTable"),
                    pytest.raises(PySparkException, match="post-replacement lookup failed"),
                ):
                    df2.write.format("parquet").mode("overwrite").partitionBy("p").option(
                        "path", replace_root.as_uri()
                    ).saveAsTable(replace_table)
                # Newly published files for partition 'b' must remain intact on disk.
                assert list((replace_root / "p=b").glob("*.parquet")) != []

            # 3. Concurrent CSV partition creation at the same location with incompatible options must fail.
            csv_conflict_name = "concurrent_csv_opt_conflict"
            csv_conflict_table = f"test_db.{csv_conflict_name}"
            csv_conflict_root = tmp_path / csv_conflict_name
            proxy_spark.sql(
                f"CREATE TABLE {csv_conflict_table} (id INT, label STRING, p INT) USING csv "
                f"PARTITIONED BY (p) LOCATION '{csv_conflict_root.as_uri()}'"
            )
            with _drop_table_after(proxy_spark, csv_conflict_table):
                with state_lock:
                    state["inject_conflict_table"] = csv_conflict_name
                    state["conflict_location"] = (csv_conflict_root / "p=1").as_uri()
                    state["conflict_serde"] = {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": "|"},
                    }
                with pytest.raises(Exception, match="incompatible option 'delimiter'"):
                    proxy_spark.sql(f"INSERT INTO {csv_conflict_table} VALUES (1, 'one', 1)")

            # 4. Changing partition arity drops old partitions before UpdateTable and restores them if rejected.
            arity_name = "replace_arity_order_and_restore"
            arity_table = f"test_db.{arity_name}"
            arity_root = tmp_path / arity_name
            df_old = proxy_spark.createDataFrame([(1, "x")], "id INT, p STRING")
            df_old.write.format("parquet").mode("overwrite").partitionBy("p").option(
                "path", arity_root.as_uri()
            ).saveAsTable(arity_table)
            with _drop_table_after(proxy_spark, arity_table):
                with state_lock:
                    state["recorded_ops"] = []
                    state["reject_next"] = ("AWSGlue.UpdateTable", "InvalidInputException")
                df_new = proxy_spark.createDataFrame([(10, 2025, 1)], "k INT, yr INT, mo INT")
                with pytest.raises(Exception, match="injected invalid request"):
                    df_new.write.format("parquet").mode("overwrite").partitionBy("yr", "mo").option(
                        "path", arity_root.as_uri()
                    ).saveAsTable(arity_table)
                with state_lock:
                    recorded = state["recorded_ops"]
                    assert isinstance(recorded, list)
                    ops = list(recorded)
                assert ops.index("AWSGlue.BatchDeletePartition") < ops.index("AWSGlue.UpdateTable")
                # Old partition and data must be restored after UpdateTable rejection.
                assert _partition_values(glue, arity_name) == {("x",)}
                assert proxy_spark.table(arity_table).collect() == [(1, "x")]
    finally:
        server.shutdown()
        server.server_close()


def test_partition_values_with_hash_and_question_mark_roundtrip(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "hash_query_partitions"
    table = f"test_db.{name}"
    location = tmp_path / "dir#1"

    spark.sql(
        f"CREATE TABLE {table} (id INT, s STRING) USING parquet PARTITIONED BY (s) LOCATION '{location.as_uri()}'"
    )
    with _drop_table_after(spark, table):
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a#b'), (2, 'a?b')")
        assert _partition_values(glue, name) == {("a#b",), ("a?b",)}
        assert sorted(spark.table(table).collect()) == [(1, "a#b"), (2, "a?b")]

        # A second append into the same partitions must resolve their registered locations cleanly.
        spark.sql(f"INSERT INTO {table} VALUES (3, 'a#b'), (4, 'a?b')")
        assert sorted(spark.table(table).collect()) == [(1, "a#b"), (2, "a?b"), (3, "a#b"), (4, "a?b")]


def test_save_as_table_append_checks_existing_partition_before_publishing(spark, tmp_path):
    table = "test_db.append_existing_files"
    root = tmp_path / "append"
    existing = root / "p=1" / "old.csv.gz"
    existing.parent.mkdir(parents=True)
    original = gzip.compress(b"42\n")
    existing.write_bytes(original)
    df = spark.sql("SELECT 13L AS id, 1L AS p")
    with _drop_table_after(spark, table):
        with pytest.raises(PySparkException, match="incompatible option 'compression'"):
            df.write.format("csv").mode("append").partitionBy("p").option("path", root.as_uri()).saveAsTable(table)
        assert list(existing.parent.iterdir()) == [existing]
        assert existing.read_bytes() == original


@pytest.mark.parametrize("file_format", ["csv", "json"])
def test_reject_incompatible_compression_append(spark, tmp_path, file_format):
    name = f"mixed_compression_{file_format}"
    table = f"test_db.{name}"
    location = tmp_path / name

    spark.sql(
        f"CREATE TABLE {table} (id INT, label STRING, p INT) USING {file_format} "
        f"PARTITIONED BY (p) LOCATION '{location.as_uri()}'"
    )
    with _drop_table_after(spark, table):
        spark.sql(f"INSERT INTO {table} VALUES (1, 'one', 1)")
        df = spark.createDataFrame([(2, "two", 1)], "id INT, label STRING, p INT")
        with pytest.raises(Exception, match="incompatible option 'compression'"):
            df.write.format(file_format).option("compression", "gzip").mode("append").insertInto(table)
        # Table remains readable without mixed-compression errors.
        assert spark.table(table).collect() == [(1, "one", 1)]

        # Overwriting the partition with gzip succeeds because no uncompressed files remain.
        df.write.format(file_format).option("compression", "gzip").mode("overwrite").insertInto(table)
        assert spark.table(table).collect() == [(2, "two", 1)]

        # Appending gzip into the now-gzip partition succeeds, while uncompressed append is rejected.
        df_more = spark.createDataFrame([(3, "three", 1)], "id INT, label STRING, p INT")
        df_more.write.format(file_format).option("compression", "gzip").mode("append").insertInto(table)
        assert sorted(spark.table(table).collect()) == [(2, "two", 1), (3, "three", 1)]
        with pytest.raises(Exception, match="incompatible option 'compression'"):
            df_more.write.format(file_format).mode("append").insertInto(table)


def test_replace_table_with_spark_provider_alias_and_unpartitioned_replacement(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "replace_provider_alias"
    table = f"test_db.{name}"
    location = tmp_path / name

    df1 = spark.createDataFrame([(1, "a"), (2, "b")], "id INT, p STRING")
    with _drop_table_after(spark, table):
        df1.write.format("org.apache.spark.sql.parquet").mode("overwrite").partitionBy("p").option(
            "path", location.as_uri()
        ).saveAsTable(table)
        assert sorted(spark.table(table).collect()) == [(1, "a"), (2, "b")]
        assert _partition_values(glue, name) == {("a",), ("b",)}

        # Replace partitioned table with an unpartitioned table while partitionOverwriteMode=dynamic.
        with _spark_conf(spark, _PARTITION_OVERWRITE_MODE, "dynamic"):
            df2 = spark.createDataFrame([(10, "x")], "id INT, label STRING")
            df2.write.format("org.apache.spark.sql.parquet").mode("overwrite").option(
                "path", location.as_uri()
            ).saveAsTable(table)
            assert spark.table(table).collect() == [(10, "x")]
            assert _list_glue_partitions(glue, name) == []


def test_partial_static_overwrite_in_dynamic_mode(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "partial_static_dynamic"
    table = f"test_db.{name}"
    location = tmp_path / name

    spark.sql(
        f"CREATE TABLE {table} (id INT, p1 INT, p2 STRING) USING parquet "
        f"PARTITIONED BY (p1, p2) LOCATION '{location.as_uri()}'"
    )
    with _drop_table_after(spark, table), _spark_conf(spark, _PARTITION_OVERWRITE_MODE):
        spark.sql(f"INSERT INTO {table} VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'a')")
        spark.conf.set(_PARTITION_OVERWRITE_MODE, "dynamic")
        # Only touched partition (1, 'a') is replaced. (1, 'b') and (2, 'a') remain intact.
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p1 = 1, p2) VALUES (10, 'a')")
        assert sorted(spark.table(table).collect()) == [(2, 1, "b"), (3, 2, "a"), (10, 1, "a")]
        assert _partition_values(glue, name) == {("1", "a"), ("1", "b"), ("2", "a")}
        # Empty write in dynamic mode leaves all existing partitions untouched.
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p1 = 1, p2) SELECT 0, 'a' WHERE false")
        assert sorted(spark.table(table).collect()) == [(2, 1, "b"), (3, 2, "a"), (10, 1, "a")]


def test_empty_binary_partition_value_and_static_rejection(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "empty_binary_partition"
    table = f"test_db.{name}"
    location = tmp_path / name

    spark.sql(
        f"CREATE TABLE {table} (id INT, b BINARY) USING parquet PARTITIONED BY (b) LOCATION '{location.as_uri()}'"
    )
    with _drop_table_after(spark, table):
        spark.sql(f"INSERT INTO {table} VALUES (1, X''), (2, X'6162')")
        assert _partition_values(glue, name) == {("__HIVE_DEFAULT_PARTITION__",), ("ab",)}
        rows = sorted(
            ((r.id, bytes(r.b) if r.b is not None else None) for r in spark.table(table).collect()),
            key=lambda x: x[0],
        )
        assert rows == [(1, None), (2, b"ab")]

        with pytest.raises(Exception, match="empty string"):
            spark.sql(f"INSERT INTO {table} PARTITION (b = '') VALUES (3)")


def test_full_overwrite_stages_aside_blocking_regular_file(spark, tmp_path):
    name = "blocking_file_overwrite"
    table = f"test_db.{name}"
    location = tmp_path / name
    location.mkdir(parents=True)
    # Regular file at `p=1` blocks creating `p=1/part-*.parquet` unless staged aside.
    (location / "p=1").write_text("stale")

    spark.sql(f"CREATE TABLE {table} (id INT, p INT) USING parquet PARTITIONED BY (p) LOCATION '{location.as_uri()}'")
    with _drop_table_after(spark, table):
        spark.sql(f"INSERT OVERWRITE {table} VALUES (1, 1)")
        assert spark.table(table).collect() == [(1, 1)]


def test_csv_table_and_partition_line_sep_incompatibility_rejected(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    cols = [("id", "int"), ("label", "string")]
    serde_params = {"separatorChar": ",", "lineSep": ";"}

    table_name = "csv_linesep_table"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name
    part_dir = table_dir / "p=1"
    part_dir.mkdir(parents=True)
    (part_dir / "data.csv").write_text("1,alpha;2,beta;", encoding="utf-8")

    with _drop_table_after(spark, table):
        _create_glue_table(
            glue,
            table_name,
            fmt="csv",
            columns=cols,
            location=f"file://{table_dir}",
            partition_keys=[("p", "int")],
            serde_params=serde_params,
        )
        _create_glue_partition(
            glue, table_name, ["1"], fmt="csv", columns=cols, location=f"file://{part_dir}", serde_params=serde_params
        )
        assert sorted(spark.table(table).collect()) == [(1, "alpha", 1), (2, "beta", 1)]
        with pytest.raises(Exception, match="incompatible option 'lineSep'"):
            spark.sql(f"INSERT INTO {table} VALUES (3, 'gamma', 2)")
        assert not (table_dir / "p=2").exists()
        assert _partition_values(glue, table_name) == {("1",)}
        assert sorted(spark.table(table).collect()) == [(1, "alpha", 1), (2, "beta", 1)]

    # Partition-level SerDe lineSep override must also be rejected when table uses default lineSep.
    part_table_name = "csv_linesep_partition"
    part_table = f"test_db.{part_table_name}"
    part_table_dir = tmp_path / part_table_name
    p1_dir = part_table_dir / "p=1"
    p1_dir.mkdir(parents=True)
    (p1_dir / "data.csv").write_text("1,alpha;2,beta;", encoding="utf-8")

    with _drop_table_after(spark, part_table):
        spark.sql(
            f"CREATE TABLE {part_table} (id INT, label STRING, p INT) USING csv "
            f"PARTITIONED BY (p) LOCATION '{part_table_dir.as_uri()}'"
        )
        _create_glue_partition(
            glue,
            part_table_name,
            ["1"],
            fmt="csv",
            columns=cols,
            location=f"file://{p1_dir}",
            serde_params=serde_params,
        )
        with pytest.raises(Exception, match="incompatible option 'lineSep'"):
            spark.sql(f"INSERT INTO {part_table} VALUES (3, 'gamma', 1)")
        assert sorted(p.name for p in p1_dir.iterdir()) == ["data.csv"]
        assert sorted(spark.table(part_table).collect()) == [(1, "alpha", 1), (2, "beta", 1)]

    # Unpartitioned CSV tables with a custom lineSep must also reject writes before publication.
    unpart_name = "csv_linesep_unpartitioned"
    unpart_table = f"test_db.{unpart_name}"
    unpart_dir = tmp_path / unpart_name
    unpart_dir.mkdir(parents=True)
    (unpart_dir / "data.csv").write_text("1,alpha;2,beta;", encoding="utf-8")

    with _drop_table_after(spark, unpart_table):
        _create_glue_table(
            glue, unpart_name, fmt="csv", columns=cols, location=f"file://{unpart_dir}", serde_params=serde_params
        )
        assert sorted(spark.table(unpart_table).collect()) == [(1, "alpha"), (2, "beta")]
        before_entries = sorted(p.name for p in unpart_dir.iterdir())
        with pytest.raises(Exception, match="incompatible option 'lineSep'"):
            spark.sql(f"INSERT INTO {unpart_table} VALUES (3, 'gamma')")
        # Cluster jobs remove shared staging directories asynchronously after workers close.
        entries = sorted(p.name for p in unpart_dir.iterdir())
        assert [name for name in entries if not name.startswith("._sail_staging_")] == before_entries
        deadline = time.monotonic() + 10
        while entries != before_entries and time.monotonic() < deadline:
            time.sleep(0.05)
            entries = sorted(p.name for p in unpart_dir.iterdir())
        assert entries == before_entries
        assert sorted(spark.table(unpart_table).collect()) == [(1, "alpha"), (2, "beta")]


@pytest.mark.parametrize("file_format", ["csv", "json", "text"])
def test_reject_mixed_compression_across_untouched_partitions(spark, moto_endpoint, tmp_path, file_format):
    glue = _glue_client(moto_endpoint)
    name = f"mixed_compression_dynamic_{file_format}"
    table = f"test_db.{name}"
    location = tmp_path / name

    if file_format == "text":
        ddl = "(label STRING, p STRING)"
        schema = "label STRING, p STRING"
        init_sql = f"INSERT INTO {table} VALUES ('one', 'a'), ('two', 'b')"
        row_a, row_b, row_c = [("ten", "a")], [("twenty", "b")], [("thirty", "c")]
        expected_init = [("one", "a"), ("two", "b")]
        expected_all = [("ten", "a"), ("twenty", "b")]
        static_insert_a = f"INSERT OVERWRITE {table} PARTITION (p = 'a') VALUES ('plain')"
    else:
        ddl = "(id INT, label STRING, p STRING)"
        schema = "id INT, label STRING, p STRING"
        init_sql = f"INSERT INTO {table} VALUES (1, 'one', 'a'), (2, 'two', 'b')"
        row_a, row_b, row_c = [(10, "ten", "a")], [(20, "twenty", "b")], [(30, "thirty", "c")]
        expected_init = [(1, "one", "a"), (2, "two", "b")]
        expected_all = [(10, "ten", "a"), (20, "twenty", "b")]
        static_insert_a = f"INSERT OVERWRITE {table} PARTITION (p = 'a') VALUES (11, 'plain')"

    with _drop_table_after(spark, table), _spark_conf(spark, _PARTITION_OVERWRITE_MODE):
        spark.sql(f"CREATE TABLE {table} {ddl} USING {file_format} PARTITIONED BY (p) LOCATION '{location.as_uri()}'")
        spark.sql(init_sql)
        df_a = spark.createDataFrame(row_a, schema)
        df_c = spark.createDataFrame(row_c, schema)

        # Dynamic overwrite changing only partition `p=a` to gzip leaves `p=b` uncompressed.
        spark.conf.set(_PARTITION_OVERWRITE_MODE, "dynamic")
        with pytest.raises(Exception, match="incompatible option 'compression'"):
            df_a.write.format(file_format).option("compression", "gzip").mode("overwrite").insertInto(table)
        assert sorted(spark.table(table).collect()) == expected_init

        # Appending a new gzip partition `p=c` while `p=a` and `p=b` are uncompressed is also rejected.
        with pytest.raises(Exception, match="incompatible option 'compression'"):
            df_c.write.format(file_format).option("compression", "gzip").mode("append").insertInto(table)
        assert not (location / "p=c").exists()
        assert _partition_values(glue, name) == {("a",), ("b",)}
        assert sorted(spark.table(table).collect()) == expected_init

        # Dynamic overwrite covering every existing partition switches the whole scan group to gzip.
        df_all = spark.createDataFrame(row_a + row_b, schema)
        df_all.write.format(file_format).option("compression", "gzip").mode("overwrite").insertInto(table)
        assert sorted(spark.table(table).collect()) == expected_all
        for part in ("p=a", "p=b"):
            files = _data_files(location / part)
            assert files
            assert all(f.name.endswith(".gz") for f in files)

        # Partial dynamic overwrite with uncompressed data is now rejected while `p=b` remains gzip.
        with pytest.raises(Exception, match="incompatible option 'compression'"):
            df_a.write.format(file_format).mode("overwrite").insertInto(table)
        assert sorted(spark.table(table).collect()) == expected_all

        # Partial static overwrite of only `p=a` with uncompressed data is rejected while `p=b` remains gzip.
        spark.conf.set(_PARTITION_OVERWRITE_MODE, "static")
        with pytest.raises(Exception, match="incompatible option 'compression'"):
            spark.sql(static_insert_a)
        assert sorted(spark.table(table).collect()) == expected_all

        # Full static overwrite replaces the whole table (`p=b` is dropped), so switching codecs succeeds.
        df_a.write.format(file_format).mode("overwrite").insertInto(table)
        assert sorted(spark.table(table).collect()) == row_a
        assert _partition_values(glue, name) == {("a",)}
        files_a = _data_files(location / "p=a")
        assert files_a
        assert all(not f.name.endswith(".gz") for f in files_a)


@pytest.mark.parametrize("file_format", ["csv", "json", "text"])
def test_reject_mixed_compression_unpartitioned_table(spark, tmp_path, file_format):
    name = f"mixed_compression_unpart_{file_format}"
    table = f"test_db.{name}"
    location = tmp_path / name

    if file_format == "text":
        ddl = "(label STRING)"
        schema = "label STRING"
        init_sql = f"INSERT INTO {table} VALUES ('one')"
        row_more = [("two",)]
        expected_init = [("one",)]
    else:
        ddl = "(id INT, label STRING)"
        schema = "id INT, label STRING"
        init_sql = f"INSERT INTO {table} VALUES (1, 'one')"
        row_more = [(2, "two")]
        expected_init = [(1, "one")]

    with _drop_table_after(spark, table):
        spark.sql(f"CREATE TABLE {table} {ddl} USING {file_format} LOCATION '{location.as_uri()}'")
        spark.sql(init_sql)
        df_more = spark.createDataFrame(row_more, schema)

        with pytest.raises(Exception, match="incompatible option 'compression'"):
            df_more.write.format(file_format).option("compression", "gzip").mode("append").insertInto(table)
        assert sorted(spark.table(table).collect()) == expected_init

        # Full overwrite switches the unpartitioned table to gzip.
        df_more.write.format(file_format).option("compression", "gzip").mode("overwrite").insertInto(table)
        assert sorted(spark.table(table).collect()) == row_more
        files = _data_files(location)
        assert files
        assert all(f.name.endswith(".gz") for f in files)

        # Subsequent uncompressed append into the gzip table is rejected.
        with pytest.raises(Exception, match="incompatible option 'compression'"):
            df_more.write.format(file_format).mode("append").insertInto(table)
        assert sorted(spark.table(table).collect()) == row_more


def test_unicode_case_insensitive_partition_by_column_resolution(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "unicode_partition_col"
    table = f"test_db.{name}"
    location = tmp_path / name
    cs_key = "spark.sql.caseSensitive"

    with _drop_table_after(spark, table), _spark_conf(spark, cs_key, "false"):
        df = spark.createDataFrame([(1, "x"), (2, "y")], ["id", "\u00c9"])
        (
            df.write.format("parquet")
            .partitionBy("\u00e9")
            .option("path", location.as_uri())
            .mode("overwrite")
            .saveAsTable(table)
        )
        glue_table = glue.get_table(DatabaseName="test_db", Name=name)["Table"]
        assert [c["Name"] for c in glue_table["PartitionKeys"]] == ["\u00c9"]
        assert _partition_values(glue, name) == {("x",), ("y",)}
        rows = sorted((r.id, r["\u00c9"]) for r in spark.table(table).collect())
        assert rows == [(1, "x"), (2, "y")]

        # Appending with the same Unicode case-insensitive partitionBy name must also resolve cleanly.
        df_more = spark.createDataFrame([(3, "z")], ["id", "\u00c9"])
        df_more.write.format("parquet").partitionBy("\u00e9").mode("append").saveAsTable(table)
        assert _partition_values(glue, name) == {("x",), ("y",), ("z",)}
        rows = sorted((r.id, r["\u00c9"]) for r in spark.table(table).collect())
        assert rows == [(1, "x"), (2, "y"), (3, "z")]

        # Duplicate Unicode partition columns under caseSensitive=false are rejected.
        with pytest.raises(Exception, match="duplicate partition column"):
            df.write.format("parquet").partitionBy("\u00c9", "\u00e9").mode("overwrite").save(str(tmp_path / "dup"))

        # Ambiguous Unicode schema columns under caseSensitive=false are rejected.
        spark.conf.set(cs_key, "true")
        ambiguous_df = spark.createDataFrame([(1, "x", "y")], ["id", "\u00c9", "\u00e9"])
        spark.conf.set(cs_key, "false")
        with pytest.raises(Exception, match="ambiguous partition column"):
            ambiguous_df.write.format("parquet").partitionBy("\u00e9").mode("overwrite").save(str(tmp_path / "ambig"))

        # Under caseSensitive=true, mismatched Unicode case is rejected for both save and append.
        spark.conf.set(cs_key, "true")
        with pytest.raises(Exception, match=r"partition column .* does not exist"):
            df.write.format("parquet").partitionBy("\u00e9").mode("overwrite").save(str(tmp_path / "cs"))
        with pytest.raises(Exception, match="different partitioning"):
            df_more.write.format("parquet").partitionBy("\u00e9").mode("append").saveAsTable(table)
        assert _partition_values(glue, name) == {("x",), ("y",), ("z",)}
        rows = sorted((r.id, r["\u00c9"]) for r in spark.table(table).collect())
        assert rows == [(1, "x"), (2, "y"), (3, "z")]


def test_csv_comment_option_incompatibility_rejected(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    cols = [("label", "string"), ("id", "int")]
    serde_params = {"separatorChar": ",", "comment": "#"}

    table_name = "csv_comment_table"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name
    part_dir = table_dir / "p=1"
    part_dir.mkdir(parents=True)
    (part_dir / "data.csv").write_text("#skipped,0\nalpha,1\n", encoding="utf-8")

    with _drop_table_after(spark, table):
        _create_glue_table(
            glue,
            table_name,
            fmt="csv",
            columns=cols,
            location=f"file://{table_dir}",
            partition_keys=[("p", "int")],
            serde_params=serde_params,
        )
        _create_glue_partition(
            glue, table_name, ["1"], fmt="csv", columns=cols, location=f"file://{part_dir}", serde_params=serde_params
        )
        assert sorted(spark.table(table).collect()) == [("alpha", 1, 1)]
        with pytest.raises(Exception, match="incompatible option 'comment'"):
            spark.sql(f"INSERT INTO {table} VALUES ('#new', 2, 2)")
        assert not (table_dir / "p=2").exists()
        assert _partition_values(glue, table_name) == {("1",)}
        assert sorted(spark.table(table).collect()) == [("alpha", 1, 1)]

    # Partition-level SerDe comment override must also be rejected when table has no comment marker.
    part_table_name = "csv_comment_partition"
    part_table = f"test_db.{part_table_name}"
    part_table_dir = tmp_path / part_table_name
    p1_dir = part_table_dir / "p=1"
    p1_dir.mkdir(parents=True)
    (p1_dir / "data.csv").write_text("#ignored,0\nbeta,2\n", encoding="utf-8")

    with _drop_table_after(spark, part_table):
        spark.sql(
            f"CREATE TABLE {part_table} (label STRING, id INT, p INT) USING csv "
            f"PARTITIONED BY (p) LOCATION '{part_table_dir.as_uri()}'"
        )
        _create_glue_partition(
            glue,
            part_table_name,
            ["1"],
            fmt="csv",
            columns=cols,
            location=f"file://{p1_dir}",
            serde_params=serde_params,
        )
        with pytest.raises(Exception, match="incompatible option 'comment'"):
            spark.sql(f"INSERT INTO {part_table} VALUES ('#new', 3, 1)")
        assert sorted(p.name for p in p1_dir.iterdir()) == ["data.csv"]
        assert sorted(spark.table(part_table).collect()) == [("beta", 2, 1)]


def test_csv_replace_and_create_rejects_unsupported_line_sep_and_comment(spark, tmp_path):
    table_name = "csv_replace_validate"
    table = f"test_db.{table_name}"
    location = tmp_path / table_name

    with _drop_table_after(spark, table):
        spark.sql(
            f"CREATE TABLE {table} (id INT, label STRING, p INT) USING csv "
            f"PARTITIONED BY (p) LOCATION '{location.as_uri()}'"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 'alpha', 1)")
        df = spark.createDataFrame([(2, "beta", 1)], "id INT, label STRING, p INT")

        with pytest.raises(Exception, match="incompatible option 'lineSep'"):
            (
                df.write.format("csv")
                .partitionBy("p")
                .option("path", location.as_uri())
                .option("lineSep", "|")
                .mode("overwrite")
                .saveAsTable(table)
            )
        assert sorted(spark.table(table).collect()) == [(1, "alpha", 1)]

        with pytest.raises(Exception, match="incompatible option 'comment'"):
            (
                df.write.format("csv")
                .partitionBy("p")
                .option("path", location.as_uri())
                .option("comment", "#")
                .mode("overwrite")
                .saveAsTable(table)
            )
        assert sorted(spark.table(table).collect()) == [(1, "alpha", 1)]

    new_name = "csv_ctas_linesep_rejected"
    new_table = f"test_db.{new_name}"
    new_location = tmp_path / new_name
    with _drop_table_after(spark, new_table):
        df = spark.createDataFrame([(1, "alpha")], "id INT, label STRING")
        with pytest.raises(Exception, match="incompatible option 'lineSep'"):
            (
                df.write.format("csv")
                .option("path", new_location.as_uri())
                .option("lineSep", "|")
                .mode("error")
                .saveAsTable(new_table)
            )
        assert not new_location.exists()


def test_static_overwrite_clears_default_dir_for_custom_partition_location(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "static_overwrite_custom_default_clear"
    table = f"test_db.{name}"
    table_dir = tmp_path / name
    custom_p1 = tmp_path / f"{name}_custom_p1"
    default_p1 = table_dir / "p=1"
    custom_p1.mkdir(parents=True)
    default_p1.mkdir(parents=True)
    pq.write_table(pa.table({"id": pa.array([1], type=pa.int32())}), custom_p1 / "old_custom.parquet")
    pq.write_table(pa.table({"id": pa.array([99], type=pa.int32())}), default_p1 / "stale_default.parquet")

    with _drop_table_after(spark, table):
        spark.sql(
            f"CREATE TABLE {table} (id INT, p INT) USING parquet PARTITIONED BY (p) LOCATION '{table_dir.as_uri()}'"
        )
        _create_glue_partition(
            glue, name, ["1"], fmt="parquet", columns=[("id", "int")], location=f"file://{custom_p1}"
        )

        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p = 1) VALUES (10)")
        assert sorted(spark.table(table).collect()) == [(10, 1)]
        assert not (custom_p1 / "old_custom.parquet").exists()
        assert not (default_p1 / "stale_default.parquet").exists()

    # An untouched partition registered at the default `p=1` directory must still be protected.
    protected_name = "static_overwrite_custom_protected_default"
    protected_table = f"test_db.{protected_name}"
    protected_dir = tmp_path / protected_name
    custom_p1_b = tmp_path / f"{protected_name}_custom_p1"
    owned_by_p2 = protected_dir / "p=1"
    custom_p1_b.mkdir(parents=True)
    owned_by_p2.mkdir(parents=True)
    pq.write_table(pa.table({"id": pa.array([1], type=pa.int32())}), custom_p1_b / "old_p1.parquet")
    pq.write_table(pa.table({"id": pa.array([2], type=pa.int32())}), owned_by_p2 / "keep_p2.parquet")

    with _drop_table_after(spark, protected_table):
        spark.sql(
            f"CREATE TABLE {protected_table} (id INT, p INT) USING parquet "
            f"PARTITIONED BY (p) LOCATION '{protected_dir.as_uri()}'"
        )
        for val, loc in [("1", custom_p1_b), ("2", owned_by_p2)]:
            _create_glue_partition(
                glue, protected_name, [val], fmt="parquet", columns=[("id", "int")], location=f"file://{loc}"
            )
        spark.sql(f"INSERT OVERWRITE {protected_table} PARTITION (p = 1) VALUES (10)")
        assert (owned_by_p2 / "keep_p2.parquet").exists()
        assert sorted(spark.table(protected_table).collect()) == [(2, 2), (10, 1)]


def test_compression_validation_honors_path_glob_filter(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "csv_path_glob_filter_compression"
    table = f"test_db.{name}"
    table_dir = tmp_path / name
    p1_dir = table_dir / "p=1"
    p1_dir.mkdir(parents=True)
    (p1_dir / "data.csv.gz").write_bytes(gzip.compress(b"1,alpha\n"))
    (p1_dir / "notes.txt").write_text("ignored uncompressed note\n", encoding="utf-8")
    cols = [("id", "int"), ("label", "string")]

    with _drop_table_after(spark, table):
        _create_glue_table(
            glue,
            name,
            fmt="csv",
            columns=cols,
            location=f"file://{table_dir}",
            partition_keys=[("p", "int")],
            serde_params={"separatorChar": ",", "pathGlobFilter": "*.csv.gz"},
        )
        _create_glue_partition(
            glue, name, ["1"], fmt="csv", columns=cols, location=f"file://{p1_dir}", serde_params={"separatorChar": ","}
        )
        assert sorted(spark.table(table).collect()) == [(1, "alpha", 1)]

        df_same = spark.createDataFrame([(2, "beta", 1)], "id INT, label STRING, p INT")
        df_same.write.format("csv").option("compression", "gzip").mode("append").insertInto(table)
        df_new = spark.createDataFrame([(3, "gamma", 2)], "id INT, label STRING, p INT")
        df_new.write.format("csv").option("compression", "gzip").mode("append").insertInto(table)
        assert sorted(spark.table(table).collect()) == [(1, "alpha", 1), (2, "beta", 1), (3, "gamma", 2)]


def test_csv_null_value_round_trip_string_and_typed(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    serde_params = {"separatorChar": ",", "nullValue": "NA"}

    typed_name = "csv_null_value_typed"
    typed_table = f"test_db.{typed_name}"
    typed_dir = tmp_path / typed_name
    typed_p1 = typed_dir / "p=1"
    typed_p1.mkdir(parents=True)
    (typed_p1 / "data.csv").write_text("1,BANANA\nNA,NA\n", encoding="utf-8")
    typed_cols = [("id", "int"), ("label", "string")]

    with _drop_table_after(spark, typed_table):
        _create_glue_table(
            glue,
            typed_name,
            fmt="csv",
            columns=typed_cols,
            location=f"file://{typed_dir}",
            partition_keys=[("p", "int")],
            serde_params=serde_params,
        )
        _create_glue_partition(
            glue,
            typed_name,
            ["1"],
            fmt="csv",
            columns=typed_cols,
            location=f"file://{typed_p1}",
            serde_params=serde_params,
        )
        assert sorted(spark.table(typed_table).collect(), key=_row_sort_key) == sorted(
            [(1, "BANANA", 1), (None, None, 1)],
            key=_row_sort_key,
        )

        spark.sql(f"INSERT INTO {typed_table} VALUES (2, NULL, 1), (NULL, 'OK', 2)")
        assert sorted(spark.table(typed_table).collect(), key=_row_sort_key) == sorted(
            [(1, "BANANA", 1), (2, None, 1), (None, None, 1), (None, "OK", 2)],
            key=_row_sort_key,
        )

    str_name = "csv_null_value_all_string"
    str_table = f"test_db.{str_name}"
    str_dir = tmp_path / str_name
    str_p1 = str_dir / "p=1"
    str_p1.mkdir(parents=True)
    (str_p1 / "data.csv").write_text("a,BANANA\nNA,NA\n", encoding="utf-8")
    str_cols = [("k", "string"), ("v", "string")]

    with _drop_table_after(spark, str_table):
        _create_glue_table(
            glue,
            str_name,
            fmt="csv",
            columns=str_cols,
            location=f"file://{str_dir}",
            partition_keys=[("p", "string")],
            serde_params=serde_params,
        )
        _create_glue_partition(
            glue,
            str_name,
            ["1"],
            fmt="csv",
            columns=str_cols,
            location=f"file://{str_p1}",
            serde_params=serde_params,
        )
        assert sorted(spark.table(str_table).collect(), key=_row_sort_key) == sorted(
            [("a", "BANANA", "1"), (None, None, "1")],
            key=_row_sort_key,
        )

        spark.sql(f"INSERT INTO {str_table} VALUES ('b', NULL, '1'), (NULL, 'c', '2')")
        assert sorted(spark.table(str_table).collect(), key=_row_sort_key) == sorted(
            [("a", "BANANA", "1"), ("b", None, "1"), (None, None, "1"), (None, "c", "2")],
            key=_row_sort_key,
        )


def test_csv_null_regex_write_compatibility(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    cols = [("k", "string"), ("v", "string")]

    # 1. Table with option.nullRegex='^NA$' rejects default writer nullValue='' before publishing.
    table_name = "csv_null_regex_table"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name
    p1_dir = table_dir / "p=1"
    p1_dir.mkdir(parents=True)
    (p1_dir / "data.csv").write_text("a,NA\n", encoding="utf-8")

    with _drop_table_after(spark, table):
        _create_glue_table(
            glue,
            table_name,
            fmt="csv",
            columns=cols,
            location=f"file://{table_dir}",
            partition_keys=[("p", "string")],
            parameters={"classification": "csv", "option.nullRegex": "^NA$"},
            serde_params={"separatorChar": ","},
        )
        _create_glue_partition(
            glue,
            table_name,
            ["1"],
            fmt="csv",
            columns=cols,
            location=f"file://{p1_dir}",
            serde_params={"separatorChar": ","},
        )
        assert spark.table(table).collect() == [("a", None, "1")]

        with pytest.raises(Exception, match="nullRegex"):
            spark.sql(f"INSERT INTO {table} VALUES ('b', NULL, '1')")
        with pytest.raises(Exception, match="nullRegex"):
            spark.sql(f"INSERT INTO {table} VALUES ('b', NULL, '2')")

        # No files were published to existing or new partition directories.
        assert sorted(p.name for p in p1_dir.iterdir()) == ["data.csv"]
        assert not (table_dir / "p=2").exists()
        assert spark.table(table).collect() == [("a", None, "1")]

    # 2. Partition-level SerDe nullRegex='^NA$' rejects writes to that partition only.
    part_name = "csv_null_regex_partition"
    part_table = f"test_db.{part_name}"
    part_dir = tmp_path / part_name
    part_p1 = part_dir / "p=1"
    part_p2 = part_dir / "p=2"
    part_p1.mkdir(parents=True)
    part_p2.mkdir(parents=True)
    (part_p1 / "data.csv").write_text("a,NA\n", encoding="utf-8")
    (part_p2 / "data.csv").write_text("b,\n", encoding="utf-8")

    with _drop_table_after(spark, part_table):
        _create_glue_table(
            glue,
            part_name,
            fmt="csv",
            columns=cols,
            location=f"file://{part_dir}",
            partition_keys=[("p", "string")],
            serde_params={"separatorChar": ","},
        )
        _create_glue_partition(
            glue,
            part_name,
            ["1"],
            fmt="csv",
            columns=cols,
            location=f"file://{part_p1}",
            serde_params={"separatorChar": ",", "nullRegex": "^NA$"},
        )
        _create_glue_partition(
            glue,
            part_name,
            ["2"],
            fmt="csv",
            columns=cols,
            location=f"file://{part_p2}",
            serde_params={"separatorChar": ","},
        )
        with pytest.raises(Exception, match="nullRegex"):
            spark.sql(f"INSERT INTO {part_table} VALUES ('x', NULL, '1')")
        assert sorted(p.name for p in part_p1.iterdir()) == ["data.csv"]

        spark.sql(f"INSERT INTO {part_table} VALUES ('c', NULL, '2')")
        assert sorted(spark.table(part_table).collect(), key=_row_sort_key) == sorted(
            [("a", None, "1"), ("b", None, "2"), ("c", None, "2")],
            key=_row_sort_key,
        )

    # 3. Table with nullRegex matching empty string allows writes and reads NULL back as None.
    compat_name = "csv_null_regex_empty_compat"
    compat_table = f"test_db.{compat_name}"
    compat_dir = tmp_path / compat_name
    with _drop_table_after(spark, compat_table):
        spark.sql(
            f"CREATE TABLE {compat_table} (k STRING, v STRING) USING csv "
            f"OPTIONS (nullRegex '^$|^NA$') LOCATION '{compat_dir}'"
        )
        spark.sql(f"INSERT INTO {compat_table} VALUES ('a', NULL), ('b', 'ok')")
        assert sorted(spark.table(compat_table).collect(), key=_row_sort_key) == sorted(
            [("a", None), ("b", "ok")],
            key=_row_sort_key,
        )

    # 4. CTAS with incompatible nullRegex is rejected before publishing files.
    ctas_name = "csv_null_regex_ctas_reject"
    ctas_table = f"test_db.{ctas_name}"
    ctas_dir = tmp_path / ctas_name
    with _drop_table_after(spark, ctas_table):
        with pytest.raises(Exception, match="nullRegex"):
            spark.sql(
                f"CREATE TABLE {ctas_table} USING csv OPTIONS (nullRegex '^NA$') "
                f"LOCATION '{ctas_dir}' AS SELECT 'a' AS k, CAST(NULL AS STRING) AS v"
            )
        assert not ctas_dir.exists()


def test_typed_glue_partition_matching_with_non_canonical_keys(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    cols = [("id", "bigint")]

    # 1. Single INT partition registered as '007': static overwrite, append, and dynamic overwrite.
    table_name = "typed_int_partition_007"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name
    p007_dir = table_dir / "p=007"
    p008_dir = table_dir / "p=008"
    p007_dir.mkdir(parents=True)
    p008_dir.mkdir(parents=True)
    spark.createDataFrame([(1,)], ["id"]).write.mode("overwrite").parquet(str(p007_dir))
    spark.createDataFrame([(100,)], ["id"]).write.mode("overwrite").parquet(str(p008_dir))

    with _drop_table_after(spark, table):
        _create_glue_table(
            glue,
            table_name,
            fmt="parquet",
            columns=cols,
            location=f"file://{table_dir}",
            partition_keys=[("p", "int")],
        )
        _create_glue_partition(glue, table_name, ["007"], fmt="parquet", columns=cols, location=f"file://{p007_dir}")
        _create_glue_partition(glue, table_name, ["008"], fmt="parquet", columns=cols, location=f"file://{p008_dir}")

        assert sorted(spark.sql(f"SELECT id, p FROM {table} WHERE p = 7").collect()) == [(1, 7)]

        # The registered strings identify distinct physical partitions even though both read as 7.
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p = 7) VALUES (2)")
        assert sorted(spark.sql(f"SELECT id, p FROM {table} WHERE p = 7").collect()) == [(1, 7), (2, 7)]
        assert _partition_values(glue, table_name) == {("007",), ("008",), ("7",)}

        spark.sql(f"INSERT INTO {table} VALUES (3, 7)")
        assert sorted(spark.sql(f"SELECT id, p FROM {table} WHERE p = 7").collect()) == [(1, 7), (2, 7), (3, 7)]

        with _spark_conf(spark, _PARTITION_OVERWRITE_MODE, "dynamic", default="static"):
            spark.sql(f"INSERT OVERWRITE {table} VALUES (4, 7)")
        assert sorted(spark.sql(f"SELECT id, p FROM {table}").collect()) == [(1, 7), (4, 7), (100, 8)]

        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p = 7) VALUES (5)")
        assert sorted(spark.sql(f"SELECT id, p FROM {table}").collect()) == [(1, 7), (5, 7), (100, 8)]
        assert _partition_values(glue, table_name) == {("007",), ("008",), ("7",)}
        assert any(p.suffix == ".parquet" for p in p007_dir.iterdir())

    # A partial static overwrite also matches the exact leading partition spec.
    comp_name = "typed_composite_partition_007"
    comp_table = f"test_db.{comp_name}"
    comp_dir = tmp_path / comp_name
    p007_a = comp_dir / "p=007" / "q=a"
    p007_b = comp_dir / "p=007" / "q=b"
    p008_a = comp_dir / "p=008" / "q=a"
    for d, val in [(p007_a, 1), (p007_b, 2), (p008_a, 3)]:
        d.mkdir(parents=True)
        spark.createDataFrame([(val,)], ["id"]).write.mode("overwrite").parquet(str(d))

    with _drop_table_after(spark, comp_table):
        _create_glue_table(
            glue,
            comp_name,
            fmt="parquet",
            columns=cols,
            location=f"file://{comp_dir}",
            partition_keys=[("p", "int"), ("q", "string")],
        )
        for vals, loc in [(["007", "a"], p007_a), (["007", "b"], p007_b), (["008", "a"], p008_a)]:
            _create_glue_partition(glue, comp_name, vals, fmt="parquet", columns=cols, location=f"file://{loc}")

        spark.sql(f"INSERT OVERWRITE {comp_table} PARTITION (p = 7, q) VALUES (10, 'c')")
        assert sorted(spark.sql(f"SELECT id, p, q FROM {comp_table}").collect()) == [
            (1, 7, "a"),
            (2, 7, "b"),
            (3, 8, "a"),
            (10, 7, "c"),
        ]
        assert _partition_values(glue, comp_name) == {("007", "a"), ("007", "b"), ("008", "a"), ("7", "c")}
        assert all(any(d.glob("*.parquet")) for d in [p007_a, p007_b])


def test_unpartitioned_glue_table_literal_percent_location_roundtrip(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    for fmt, loc_prefix in [("json", "file:"), ("json", "file://"), ("parquet", "file:")]:
        table_name = f"literal_pct_{fmt}_{len(loc_prefix)}"
        table = f"test_db.{table_name}"
        table_dir = tmp_path / f"{table_name}_has%20pct"
        table_dir.mkdir(parents=True)
        _create_glue_table(
            glue,
            table_name,
            fmt=fmt,
            columns=[("id", "int"), ("label", "string")],
            location=f"{loc_prefix}{table_dir}",
        )
        with _drop_table_after(spark, table):
            spark.sql(f"INSERT INTO {table} VALUES (1, 'one')")
            assert any(table_dir.iterdir())
            assert spark.table(table).collect() == [(1, "one")]


def test_unregistered_partition_dir_mixed_compression_rejected(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    table_name = "unregistered_dir_mixed_comp"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name
    part_dir = table_dir / "p=a"
    part_dir.mkdir(parents=True)
    with gzip.open(part_dir / "existing.json.gz", "wt", encoding="utf-8") as f:
        f.write('{"id": 1}\n')

    _create_glue_table(
        glue,
        table_name,
        fmt="json",
        columns=[("id", "int")],
        location=f"file://{table_dir}",
        partition_keys=[("p", "string")],
    )
    with _drop_table_after(spark, table):
        with pytest.raises(Exception, match="incompatible option 'compression'"):
            spark.sql(f"INSERT INTO {table} VALUES (2, 'a')")
        assert [p.name for p in part_dir.iterdir()] == ["existing.json.gz"]
        assert _list_glue_partitions(glue, table_name) == []


def test_open_csv_partition_records_effective_delimiter_override(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    table_name = "open_csv_effective_delim"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name
    table_dir.mkdir(parents=True)

    _create_glue_table(
        glue,
        table_name,
        fmt="csv",
        columns=[("a", "string"), ("b", "string")],
        location=f"file://{table_dir}",
        partition_keys=[("p", "string")],
        parameters={"classification": "csv", "option.delimiter": ";"},
        serde_params={"separatorChar": "|"},
    )
    with _drop_table_after(spark, table):
        spark.sql(f"INSERT INTO {table} VALUES ('one', 'two', 'k')")
        part = glue.get_partition(DatabaseName="test_db", TableName=table_name, PartitionValues=["k"])["Partition"]
        assert part["StorageDescriptor"]["SerdeInfo"]["Parameters"]["separatorChar"] == ";"
        assert spark.table(table).collect() == [("one", "two", "k")]


def test_replace_partitioned_external_table_without_location(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "external_partitioned"
    table = f"test_db.{name}"
    spark.sql(f"CREATE TABLE {table} (id INT, p INT) USING parquet PARTITIONED BY (p) LOCATION '{tmp_path.as_uri()}'")
    with _drop_table_after(spark, table):
        spark.sql(f"INSERT INTO {table} VALUES (1, 1)")
        spark.sql(f"CREATE OR REPLACE TABLE {table} USING parquet PARTITIONED BY (p) AS SELECT 2 AS id, 2 AS p")
        assert glue.get_table(DatabaseName="test_db", Name=name)["Table"]["TableType"] == "EXTERNAL_TABLE"
        assert spark.table(table).collect() == [(2, 2)]


def test_save_as_table_overwrite_preserves_table_type(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    table_name = "preserve_external_table_type"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name
    table_dir.mkdir(parents=True)

    _create_glue_table(
        glue,
        table_name,
        fmt="parquet",
        columns=[("id", "int")],
        location=f"file://{table_dir}",
        partition_keys=[("p", "string")],
    )
    with _drop_table_after(spark, table):
        df = spark.createDataFrame([(1, "a")], ["id", "p"])
        df.write.format("parquet").partitionBy("p").mode("overwrite").saveAsTable(table)
        updated = glue.get_table(DatabaseName="test_db", Name=table_name)["Table"]
        assert updated.get("TableType") == "EXTERNAL_TABLE"
        assert spark.table(table).collect() == [(1, "a")]


def test_glue_write_resolves_literal_braces_in_location(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    table_name = "literal_braces_table"
    table = f"test_db.{table_name}"
    target_dir = tmp_path / "{literal}"
    sibling_dir = tmp_path / "literal"
    target_dir.mkdir(parents=True)
    sibling_dir.mkdir(parents=True)
    unrelated_file = sibling_dir / "keep.txt"
    unrelated_file.write_text("preserve me", encoding="utf-8")

    _create_glue_table(glue, table_name, fmt="parquet", columns=[("id", "int")], location=str(target_dir))
    with _drop_table_after(spark, table):
        spark.sql(f"INSERT OVERWRITE {table} VALUES (42)")
        assert unrelated_file.read_text(encoding="utf-8") == "preserve me"
        assert spark.table(table).collect() == [(42,)]


def test_reject_parquet_overwrite_of_external_glue_delta_table(spark, tmp_path):
    table_name = "delta_no_parquet_replace"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name

    spark.sql(f"CREATE TABLE {table} (id INT) USING delta LOCATION '{table_dir.as_uri()}'")
    with _drop_table_after(spark, table):
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        delta_commits_before = sorted(p.name for p in (table_dir / "_delta_log").glob("*.json"))
        assert delta_commits_before

        df = spark.createDataFrame([(2,)], ["id"])
        with pytest.raises(Exception, match="replacing existing 'delta' table"):
            df.write.format("parquet").mode("overwrite").saveAsTable(table)

        delta_commits_after = sorted(p.name for p in (table_dir / "_delta_log").glob("*.json"))
        assert delta_commits_after == delta_commits_before
        assert spark.table(table).collect() == [(1,)]


def test_table_level_dynamic_partition_overwrite_mode_overrides_static_session(spark, tmp_path):
    table_name = "table_opt_dynamic_overwrite"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name

    spark.sql(
        f"CREATE TABLE {table} (id INT, p INT) USING parquet PARTITIONED BY (p) "
        f"OPTIONS (partitionOverwriteMode 'dynamic') LOCATION '{table_dir.as_uri()}'"
    )
    with _drop_table_after(spark, table), _spark_conf(spark, _PARTITION_OVERWRITE_MODE, "static"):
        spark.sql(f"INSERT INTO {table} VALUES (10, 1), (20, 2)")
        spark.sql(f"INSERT OVERWRITE {table} VALUES (22, 2)")
        assert sorted(spark.table(table).collect()) == [(10, 1), (22, 2)]


def test_reject_symlink_aliased_partition_overwrite(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    table_name = "symlink_partition_overlap"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name
    real_dir = tmp_path / "shared_real_p1"
    link_dir = tmp_path / "shared_link_p2"
    table_dir.mkdir(parents=True)
    real_dir.mkdir(parents=True)
    link_dir.symlink_to(real_dir)

    spark.sql(f"CREATE TABLE {table} (id INT, p INT) USING parquet PARTITIONED BY (p) LOCATION '{table_dir.as_uri()}'")
    with _drop_table_after(spark, table):
        base_sd = glue.get_table(DatabaseName="test_db", Name=table_name)["Table"]["StorageDescriptor"]
        _create_glue_partition(glue, table_name, ["1"], location=f"file://{real_dir}", storage_descriptor=base_sd)
        spark.sql(f"INSERT INTO {table} VALUES (5, 1)")
        _create_glue_partition(glue, table_name, ["2"], location=f"file://{link_dir}", storage_descriptor=base_sd)
        assert sorted(spark.table(table).collect()) == [(5, 1), (5, 2)]

        with pytest.raises(Exception, match="already owned by partition"):
            spark.sql(f"INSERT OVERWRITE {table} PARTITION (p = 1) VALUES (12)")

        assert sorted(spark.table(table).collect()) == [(5, 1), (5, 2)]


def test_save_as_table_overwrite_preserves_raw_glue_percent_location(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    table_name = "literal_percent_replace"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / "literal%20root"
    table_dir.mkdir(parents=True)
    raw_location = f"file://{table_dir}"

    _create_glue_table(glue, table_name, fmt="parquet", columns=[("id", "int")], location=raw_location)
    with _drop_table_after(spark, table):
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        assert spark.table(table).collect() == [(1,)]

        df = spark.createDataFrame([(2,)], ["id"])
        df.write.format("parquet").mode("overwrite").saveAsTable(table)
        stored = glue.get_table(DatabaseName="test_db", Name=table_name)["Table"]["StorageDescriptor"]["Location"]
        assert stored == raw_location
        assert spark.table(table).collect() == [(2,)]


def test_spark_csv_placeholder_serde_with_classification_roundtrip(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    table_name = "spark_csv_placeholder_classification"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name
    table_dir.mkdir(parents=True)

    _create_glue_table(
        glue,
        table_name,
        fmt="csv",
        columns=[("id", "int"), ("label", "string")],
        location=f"file://{table_dir}",
        partition_keys=[("p", "int")],
        parameters={"spark.sql.sources.provider": "csv", "classification": "csv"},
        serde_lib="org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
        serde_params={"path": f"file://{table_dir}"},
    )
    with _drop_table_after(spark, table):
        spark.sql(f"INSERT INTO {table} VALUES (1, 'one', 1)")
        assert spark.table(table).collect() == [(1, "one", 1)]


def test_unpartitioned_recursive_json_append_validates_nested_compression(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    table_name = "recursive_json_nested_gzip"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name
    nested_dir = table_dir / "nested"
    nested_dir.mkdir(parents=True)
    with gzip.open(nested_dir / "existing.json.gz", "wt", encoding="utf-8") as f:
        f.write('{"id": 1}\n')

    _create_glue_table(
        glue,
        table_name,
        fmt="json",
        columns=[("id", "int")],
        location=f"file://{table_dir}",
        parameters={"classification": "json", "option.recursiveFileLookup": "true"},
    )
    with _drop_table_after(spark, table):
        assert spark.table(table).collect() == [(1,)]
        with pytest.raises(Exception, match="incompatible option 'compression'"):
            spark.sql(f"INSERT INTO {table} VALUES (2)")
        assert spark.table(table).collect() == [(1,)]


def test_ctas_and_ddl_with_percent_encoded_space_and_literal_percent_locations(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)

    space_dir = tmp_path / "space here"
    space_uri = space_dir.as_uri()
    assert space_uri.endswith("space%20here")
    unpart_table = "test_db.ctas_space_uri"
    with _drop_table_after(spark, unpart_table):
        spark.sql(f"CREATE TABLE {unpart_table} USING parquet LOCATION '{space_uri}' AS SELECT 1 AS id")
        assert any(space_dir.glob("*.parquet"))
        assert spark.table(unpart_table).collect() == [(1,)]

        spark.sql(f"INSERT INTO {unpart_table} VALUES (2)")
        assert sorted(spark.table(unpart_table).collect()) == [(1,), (2,)]

        spark.createDataFrame([(3,)], ["id"]).write.format("parquet").mode("overwrite").saveAsTable(unpart_table)
        assert spark.table(unpart_table).collect() == [(3,)]

    part_space_dir = tmp_path / "part space here"
    part_space_uri = part_space_dir.as_uri()
    assert part_space_uri.endswith("part%20space%20here")
    part_table = "test_db.ctas_part_space_uri"
    with _drop_table_after(spark, part_table):
        spark.sql(
            f"CREATE TABLE {part_table} USING parquet PARTITIONED BY (p) LOCATION '{part_space_uri}' "
            f"AS SELECT 1 AS id, 'a' AS p"
        )
        assert any((part_space_dir / "p=a").glob("*.parquet"))
        assert spark.table(part_table).collect() == [(1, "a")]

        spark.sql(f"INSERT INTO {part_table} VALUES (2, 'b')")
        assert any((part_space_dir / "p=b").glob("*.parquet"))
        assert sorted(spark.table(part_table).collect()) == [(1, "a"), (2, "b")]

    literal_pct_dir = tmp_path / "literal%20here"
    literal_pct_uri = literal_pct_dir.as_uri()
    assert literal_pct_uri.endswith("literal%2520here")
    literal_table = "test_db.ctas_literal_pct_uri"
    with _drop_table_after(spark, literal_table):
        spark.sql(f"CREATE TABLE {literal_table} USING parquet LOCATION '{literal_pct_uri}' AS SELECT 7 AS id")
        assert any(literal_pct_dir.glob("*.parquet"))
        assert spark.table(literal_table).collect() == [(7,)]
        stored = glue.get_table(DatabaseName="test_db", Name="ctas_literal_pct_uri")["Table"]
        assert stored["StorageDescriptor"]["Location"].endswith("literal%20here")

    init_dir = tmp_path / "set_loc_initial"
    moved_dir = tmp_path / "moved space here"
    moved_uri = moved_dir.as_uri()
    assert moved_uri.endswith("moved%20space%20here")
    moved_table = "test_db.set_location_space_uri"
    with _drop_table_after(spark, moved_table):
        spark.sql(f"CREATE TABLE {moved_table} (id INT) USING parquet LOCATION '{init_dir.as_uri()}'")
        spark.sql(f"ALTER TABLE {moved_table} SET LOCATION '{moved_uri}'")
        spark.sql(f"INSERT INTO {moved_table} VALUES (9)")
        assert any(moved_dir.glob("*.parquet"))
        assert spark.table(moved_table).collect() == [(9,)]
