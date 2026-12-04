# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: S608

from __future__ import annotations

import datetime
from decimal import Decimal

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pytest


def _glue_client(endpoint: str):
    return boto3.client("glue", region_name="us-east-1", endpoint_url=endpoint)


def _list_glue_partitions(glue, table_name: str) -> list[dict]:
    response = glue.get_partitions(DatabaseName="test_db", TableName=table_name)
    return response.get("Partitions", [])


@pytest.mark.parametrize("file_format", ["parquet", "csv", "json", "text"])
def test_insert_into_and_read_roundtrip_formats(spark, moto_endpoint, tmp_path, file_format):
    glue = _glue_client(moto_endpoint)
    name = f"roundtrip_{file_format}"
    table = f"test_db.{name}"
    location = tmp_path / name

    if file_format == "text":
        spark.sql(
            f"CREATE TABLE {table} (value STRING, p STRING) USING {file_format} "
            f"PARTITIONED BY (p) LOCATION '{location.as_uri()}'"
        )
        try:
            spark.sql(f"INSERT INTO {table} VALUES ('hello', 'a'), ('world', 'b')")
            partitions = {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)}
            assert partitions == {("a",), ("b",)}
            assert sorted(spark.table(table).collect()) == [("hello", "a"), ("world", "b")]
            assert spark.table(table).where("p = 'b'").collect() == [("world", "b")]

            spark.sql(f"INSERT INTO {table} VALUES ('again', 'b'), ('third', 'c')")
            partitions = {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)}
            assert partitions == {("a",), ("b",), ("c",)}
            assert sorted(spark.table(table).collect()) == [
                ("again", "b"),
                ("hello", "a"),
                ("third", "c"),
                ("world", "b"),
            ]
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {table}")
    else:
        spark.sql(
            f"CREATE TABLE {table} (id INT, label STRING, p STRING) USING {file_format} "
            f"PARTITIONED BY (p) LOCATION '{location.as_uri()}'"
        )
        try:
            spark.sql(f"INSERT INTO {table} VALUES (1, 'one', 'a'), (2, 'two', 'b')")
            partitions = {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)}
            assert partitions == {("a",), ("b",)}
            assert sorted(spark.table(table).collect()) == [(1, "one", "a"), (2, "two", "b")]
            assert spark.table(table).where("p = 'a'").collect() == [(1, "one", "a")]

            spark.sql(f"INSERT INTO {table} VALUES (3, 'three', 'b'), (4, 'four', 'c')")
            partitions = {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)}
            assert partitions == {("a",), ("b",), ("c",)}
            assert sorted(spark.table(table).collect()) == [
                (1, "one", "a"),
                (2, "two", "b"),
                (3, "three", "b"),
                (4, "four", "c"),
            ]
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_multi_column_partition_order_differs_from_schema_order(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "reordered_part_keys"
    table = f"test_db.{name}"
    location = tmp_path / name

    spark.sql(
        f"CREATE TABLE {table} (p1 INT, val STRING, p2 STRING) USING parquet "
        f"PARTITIONED BY (p2, p1) LOCATION '{location.as_uri()}'"
    )
    try:
        stored = glue.get_table(DatabaseName="test_db", Name=name)["Table"]
        assert [c["Name"] for c in stored["PartitionKeys"]] == ["p2", "p1"]

        spark.sql(f"INSERT INTO {table} VALUES ('v1', 'a', 1), ('v2', 'b', 2)")
        partitions = {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)}
        assert partitions == {("a", "1"), ("b", "2")}
        assert sorted(spark.table(table).collect()) == [("v1", "a", 1), ("v2", "b", 2)]
        assert spark.table(table).where("p2 = 'b' AND p1 = 2").collect() == [("v2", "b", 2)]

        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p2='a', p1) VALUES ('v3', 3)")
        partitions = {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)}
        assert partitions == {("a", "3"), ("b", "2")}
        assert sorted(spark.table(table).collect()) == [("v2", "b", 2), ("v3", "a", 3)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_ctas_and_save_as_table_modes(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    ctas_name = "ctas_partitioned"
    ctas_table = f"test_db.{ctas_name}"
    ctas_loc = tmp_path / ctas_name
    spark.sql(
        f"CREATE TABLE {ctas_table} USING parquet PARTITIONED BY (p) LOCATION '{ctas_loc.as_uri()}' "
        f"AS SELECT id, CAST(id % 2 AS STRING) AS p FROM VALUES (1), (2), (3) AS t(id)"
    )
    try:
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, ctas_name)} == {("0",), ("1",)}
        assert sorted(spark.table(ctas_table).collect()) == [(1, "1"), (2, "0"), (3, "1")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {ctas_table}")

    sat_name = "save_as_table_modes"
    sat_table = f"test_db.{sat_name}"
    sat_loc = tmp_path / sat_name
    df1 = spark.createDataFrame([(1, "x"), (2, "y")], "id INT, p STRING")
    try:
        # Overwrite mode when table does not exist yet creates and registers partitions.
        df1.write.format("parquet").mode("overwrite").partitionBy("P").option("path", sat_loc.as_uri()).saveAsTable(
            sat_table
        )
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, sat_name)} == {("x",), ("y",)}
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
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, sat_name)} == {("x",), ("y",), ("z",)}
        assert sorted(spark.table(sat_table).collect()) == [(1, "x"), (2, "y"), (3, "z")]

        # Overwrite mode replaces schema, partition columns, and Glue partitions.
        df3 = spark.createDataFrame([(10, "new_val", 2025)], "k INT, label STRING, yr INT")
        df3.write.format("parquet").mode("overwrite").partitionBy("yr").option("path", sat_loc.as_uri()).saveAsTable(
            sat_table
        )
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, sat_name)} == {("2025",)}
        assert spark.table(sat_table).collect() == [(10, "new_val", 2025)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {sat_table}")


def test_insert_into_api_and_write_to_v2(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "write_to_v2_part"
    table = f"test_db.{name}"
    location = tmp_path / name

    try:
        df1 = spark.createDataFrame([(1, "a"), (2, "b")], "id INT, p STRING")
        df1.writeTo(table).using("parquet").partitionedBy("p").option("path", location.as_uri()).create()
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("a",), ("b",)}
        assert sorted(spark.table(table).collect()) == [(1, "a"), (2, "b")]

        df2 = spark.createDataFrame([(3, "c")], "id INT, p STRING")
        df2.writeTo(table).append()
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("a",), ("b",), ("c",)}

        df3 = spark.createDataFrame([(20, "b"), (40, "d")], "id INT, p STRING")
        df3.writeTo(table).overwritePartitions()
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("a",), ("b",), ("c",), ("d",)}
        assert sorted(spark.table(table).collect()) == [(1, "a"), (3, "c"), (20, "b"), (40, "d")]

        df4 = spark.createDataFrame([(50, "e")], "id INT, p STRING")
        df4.write.insertInto(table, overwrite=False)
        assert sorted(spark.table(table).collect()) == [(1, "a"), (3, "c"), (20, "b"), (40, "d"), (50, "e")]

        df5 = spark.createDataFrame([(60, "f")], "id INT, p STRING")
        df5.write.insertInto(table, overwrite=True)
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("f",)}
        assert spark.table(table).collect() == [(60, "f")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_static_and_mixed_partition_insert_and_overwrite(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "static_mixed_part"
    table = f"test_db.{name}"
    location = tmp_path / name

    spark.sql(
        f"CREATE TABLE {table} (id INT, p1 INT, p2 STRING) USING parquet "
        f"PARTITIONED BY (p1, p2) LOCATION '{location.as_uri()}'"
    )
    try:
        spark.sql(f"INSERT INTO {table} PARTITION (p1=1, p2='a') VALUES (10)")
        spark.sql(f"INSERT INTO {table} PARTITION (p1=1, p2) VALUES (11, 'b'), (12, 'c')")
        spark.sql(f"INSERT INTO {table} PARTITION (p1=2, p2='x') VALUES (20)")
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {
            ("1", "a"),
            ("1", "b"),
            ("1", "c"),
            ("2", "x"),
        }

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
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("1", "d"), ("2", "x")}
        assert sorted(spark.table(table).collect()) == [(20, 2, "x"), (30, 1, "d")]

        # Empty full-static overwrite clears rows while keeping the static partition registered.
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p1=1, p2='d') SELECT 1 WHERE false")
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("1", "d"), ("2", "x")}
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
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("file_format", ["parquet", "csv", "json"])
def test_dynamic_partition_overwrite_modes(spark, moto_endpoint, tmp_path, file_format):
    glue = _glue_client(moto_endpoint)
    name = f"dynamic_overwrite_{file_format}"
    table = f"test_db.{name}"
    location = tmp_path / name

    spark.sql(
        f"CREATE TABLE {table} (id INT, p STRING) USING {file_format} PARTITIONED BY (p) LOCATION '{location.as_uri()}'"
    )
    conf_key = "spark.sql.sources.partitionOverwriteMode"
    previous = spark.conf.get(conf_key)
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
        spark.conf.set(conf_key, "dynamic")

        # Dynamic overwrite replaces only touched partition 'b' and adds 'c', preserving 'a'.
        spark.sql(f"INSERT OVERWRITE {table} VALUES (20, 'b'), (30, 'c')")
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("a",), ("b",), ("c",)}
        assert sorted(spark.table(table).collect()) == [(1, "a"), (20, "b"), (30, "c")]

        # Empty dynamic overwrite keeps all existing partitions intact.
        spark.sql(f"INSERT OVERWRITE {table} SELECT 1, 'a' WHERE false")
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("a",), ("b",), ("c",)}
        assert sorted(spark.table(table).collect()) == [(1, "a"), (20, "b"), (30, "c")]

        # Full-static overwrite remains static even in dynamic mode (empties 'a').
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p='a') SELECT 1 WHERE false")
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("a",), ("b",), ("c",)}
        assert sorted(spark.table(table).collect()) == [(20, "b"), (30, "c")]

        # Explicit write option overrides static session config.
        spark.conf.set(conf_key, "static")
        df_opt = spark.createDataFrame([(200, "b"), (400, "d")], "id INT, p STRING")
        df_opt.write.option("partitionOverwriteMode", "dynamic").insertInto(table, overwrite=True)
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("a",), ("b",), ("c",), ("d",)}
        assert sorted(spark.table(table).collect()) == [(30, "c"), (200, "b"), (400, "d")]
    finally:
        spark.conf.set(conf_key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_partition_value_edge_cases_roundtrip(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "edge_case_partitions"
    table = f"test_db.{name}"
    location = tmp_path / name

    spark.sql(
        f"CREATE TABLE {table} (id INT, s STRING, d DATE, dec DECIMAL(10, 2), flag BOOLEAN) "
        f"USING parquet PARTITIONED BY (s, d, dec, flag) LOCATION '{location.as_uri()}'"
    )
    try:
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

        glue_values = {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)}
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
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_custom_partition_locations_append_and_overwrite(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "custom_loc_part"
    table = f"test_db.{name}"
    table_root = tmp_path / "table_root"
    custom_dir = tmp_path / "external_custom_p1"
    custom_dir.mkdir(parents=True)
    pq.write_table(pa.table({"id": pa.array([1], type=pa.int32())}), custom_dir / "initial.parquet")

    spark.sql(f"CREATE TABLE {table} (id INT, p INT) USING parquet PARTITIONED BY (p) LOCATION '{table_root.as_uri()}'")
    conf_key = "spark.sql.sources.partitionOverwriteMode"
    previous = spark.conf.get(conf_key)
    try:
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={
                "Values": ["1"],
                "StorageDescriptor": {"Location": custom_dir.as_uri()},
            },
        )
        # Append merges into the existing custom partition location without changing it in Glue.
        spark.sql(f"INSERT INTO {table} VALUES (2, 1), (3, 2)")
        by_val = {tuple(p["Values"]): p["StorageDescriptor"]["Location"] for p in _list_glue_partitions(glue, name)}
        assert by_val[("1",)] == custom_dir.as_uri()
        assert sorted(spark.table(table).collect()) == [(1, 1), (2, 1), (3, 2)]

        # Dynamic overwrite replaces data inside the custom location while keeping it in Glue.
        spark.conf.set(conf_key, "dynamic")
        spark.sql(f"INSERT OVERWRITE {table} VALUES (10, 1)")
        by_val = {tuple(p["Values"]): p["StorageDescriptor"]["Location"] for p in _list_glue_partitions(glue, name)}
        assert by_val[("1",)] == custom_dir.as_uri()
        assert sorted(spark.table(table).collect()) == [(3, 2), (10, 1)]

        # Static full overwrite without p=1 drops p=1 from Glue and cleans its custom directory.
        spark.conf.set(conf_key, "static")
        spark.sql(f"INSERT OVERWRITE {table} VALUES (99, 9)")
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("9",)}
        assert spark.table(table).collect() == [(99, 9)]
        assert list(custom_dir.glob("*.parquet")) == []
    finally:
        spark.conf.set(conf_key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")
