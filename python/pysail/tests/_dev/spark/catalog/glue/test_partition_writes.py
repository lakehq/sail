# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: S608

from __future__ import annotations

import datetime
import gzip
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

        # Empty full-static append registers the empty static partition in Glue.
        spark.sql(f"INSERT INTO {table} PARTITION (p1=3, p2='empty_append') SELECT 1 WHERE false")
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {
            ("1", "d"),
            ("2", "x"),
            ("3", "empty_append"),
        }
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

        # insertInto follows the session overwrite mode even when a writer option specifies static.
        df_opt = spark.createDataFrame([(200, "b"), (400, "d")], "id INT, p STRING")
        df_opt.write.option("partitionOverwriteMode", "static").insertInto(table, overwrite=True)
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("a",), ("b",), ("c",), ("d",)}
        assert sorted(spark.table(table).collect()) == [(30, "c"), (200, "b"), (400, "d")]

        # With session config set to static, insertInto performs a static overwrite even with dynamic option.
        spark.conf.set(conf_key, "static")
        df_static = spark.createDataFrame([(500, "e")], "id INT, p STRING")
        df_static.write.option("partitionOverwriteMode", "dynamic").insertInto(table, overwrite=True)
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("e",)}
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
    conf_key = "spark.sql.sources.partitionOverwriteMode"
    previous = spark.conf.get(conf_key)
    try:
        # Partition 'a' lives at root/p=b and partition 'b' lives at a separate custom location.
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={"Values": ["a"], "StorageDescriptor": {"Location": f"file://{dir_pb}"}},
        )
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={"Values": ["b"], "StorageDescriptor": {"Location": f"file://{dir_custom_b}"}},
        )
        spark.conf.set(conf_key, "dynamic")
        spark.sql(f"INSERT OVERWRITE {table} VALUES (20, 'b')")

        # Partition 'a' at root/p=b must remain intact, while nested stale files under 'b' are removed.
        assert sorted(spark.table(table).collect()) == [(1, "a"), (20, "b")]
        assert list(nested_stale.glob("*")) == []
    finally:
        spark.conf.set(conf_key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_staged_overwrite_preserves_old_files_on_publish_failure(spark, tmp_path):
    name = "staged_rollback_json"
    table = f"test_db.{name}"
    root = tmp_path / name

    spark.sql(f"CREATE TABLE {table} (id INT, p STRING) USING json PARTITIONED BY (p) LOCATION '{root.as_uri()}'")
    conf_key = "spark.sql.sources.partitionOverwriteMode"
    previous = spark.conf.get(conf_key)
    try:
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
            spark.conf.set(conf_key, "dynamic")
            with pytest.raises(Exception, match=r"(?i)permission|denied|unable"):
                spark.sql(f"INSERT OVERWRITE {table} VALUES (10, 'a'), (20, 'b')")
        finally:
            dir_b.chmod(orig_mode)
        # Original files in both 'a' and 'b' must remain intact after the failed publish.
        assert sorted(spark.table(table).collect()) == [(1, "a"), (2, "b")]
    finally:
        spark.conf.set(conf_key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_save_as_table_overwrite_preserves_existing_table_on_runtime_error(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "replace_runtime_error"
    table = f"test_db.{name}"
    location = tmp_path / name

    df1 = spark.createDataFrame([(1, "a")], "id INT, p STRING")
    df1.write.format("parquet").mode("overwrite").partitionBy("p").option("path", location.as_uri()).saveAsTable(table)
    try:
        bad_df = spark.sql(
            "SELECT CASE WHEN id = 1 THEN raise_error('boom') ELSE id END AS id, 'b' AS p FROM VALUES (1) AS t(id)"
        )
        with pytest.raises(Exception, match="boom"):
            bad_df.write.format("parquet").mode("overwrite").partitionBy("p").option(
                "path", location.as_uri()
            ).saveAsTable(table)

        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("a",)}
        assert spark.table(table).collect() == [(1, "a")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_reject_incompatible_existing_partition_format(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "mixed_format_guard"
    table = f"test_db.{name}"
    root = tmp_path / name
    json_dir = tmp_path / "json_p1"
    json_dir.mkdir()
    (json_dir / "data.json").write_text('{"id":1}\n')

    spark.sql(f"CREATE TABLE {table} (id INT, p INT) USING parquet PARTITIONED BY (p) LOCATION '{root.as_uri()}'")
    try:
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={
                "Values": ["1"],
                "StorageDescriptor": {
                    "Location": json_dir.as_uri(),
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "SerdeInfo": {"SerializationLibrary": "org.openx.data.jsonserde.JsonSerDe"},
                },
            },
        )
        with pytest.raises(Exception, match="incompatible format"):
            spark.sql(f"INSERT INTO {table} VALUES (2, 1)")
        assert spark.table(table).collect() == [(1, 1)]
        assert list(json_dir.glob("*.parquet")) == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_crawler_csv_table_write_uses_delimiter_and_header(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "crawler_csv_write"
    part_a = tmp_path / "p=alpha"
    part_a.mkdir(parents=True)
    (part_a / "data.csv").write_text("id|label\n1|first\n")

    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {
                "spark.sql.sources.provider": "hive",
                "classification": "csv",
                "skip.header.line.count": "1",
            },
            "StorageDescriptor": {
                "Columns": [
                    {"Name": "id", "Type": "int"},
                    {"Name": "label", "Type": "string"},
                ],
                "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                "SerdeInfo": {
                    "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                    "Parameters": {
                        "separatorChar": "|",
                        "path": tmp_path.as_uri(),
                    },
                },
            },
            "PartitionKeys": [{"Name": "p", "Type": "string"}],
        },
    )
    try:
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={
                "Values": ["alpha"],
                "StorageDescriptor": {"Location": f"file://{part_a}"},
            },
        )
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
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1, 'west')")
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("west",)}
        assert spark.table(table).collect() == [(1, "west")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")

    cs_key = "spark.sql.caseSensitive"
    prev_cs = spark.conf.get(cs_key)
    try:
        spark.conf.set(cs_key, "true")
        df = spark.createDataFrame([(1, "x")], "id INT, p STRING")
        with pytest.raises(Exception, match="does not exist"):
            df.write.format("parquet").partitionBy("P").save((tmp_path / "case_sens_path").as_uri())
        with pytest.raises(Exception, match="does not exist"):
            df.write.format("parquet").mode("overwrite").partitionBy("P").option(
                "path", (tmp_path / "case_sens_tbl").as_uri()
            ).saveAsTable("test_db.case_sens_tbl")
    finally:
        spark.conf.set(cs_key, prev_cs)
        spark.sql("DROP TABLE IF EXISTS test_db.case_sens_tbl")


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
    conf_key = "spark.sql.sources.partitionOverwriteMode"
    previous = spark.conf.get(conf_key)
    try:
        # Partition 'a' owns the default path for unregistered partition 'b'.
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={"Values": ["a"], "StorageDescriptor": {"Location": f"file://{dir_pb}"}},
        )
        spark.conf.set(conf_key, "dynamic")
        with pytest.raises(Exception, match="already owned by partition"):
            spark.sql(f"INSERT OVERWRITE {table} VALUES (20, 'b')")
        with pytest.raises(Exception, match="already owned by partition"):
            spark.sql(f"INSERT INTO {table} VALUES (20, 'b')")
        assert spark.table(table).collect() == [(1, "a")]
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("a",)}
    finally:
        spark.conf.set(conf_key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_multi_partition_json_append_with_unavailable_store_rolls_back(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "unavailable_store_json"
    table = f"test_db.{name}"
    root = tmp_path / name
    dir_a = root / "p=a"
    dir_a.mkdir(parents=True)
    (dir_a / "initial.json").write_text('{"id":1}\n')

    spark.sql(f"CREATE TABLE {table} (id INT, p STRING) USING json PARTITIONED BY (p) LOCATION '{root.as_uri()}'")
    try:
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={"Values": ["a"], "StorageDescriptor": {"Location": f"file://{dir_a}"}},
        )
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={
                "Values": ["b"],
                "StorageDescriptor": {"Location": "unavailable://missing-bucket/p=b"},
            },
        )
        with pytest.raises(Exception, match="unavailable"):
            spark.sql(f"INSERT INTO {table} VALUES (2, 'a'), (3, 'b')")
        # Partition 'a' must remain untouched because all destination stores are resolved up front.
        assert spark.table(table).where("p = 'a'").collect() == [(1, "a")]
        assert [p.name for p in dir_a.glob("*.json")] == ["initial.json"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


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
    try:
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={
                "Values": ["1"],
                "StorageDescriptor": {
                    "Location": f"file://{part_dir}",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": "|"},
                    },
                },
            },
        )
        assert spark.table(table).collect() == [(1, "old", 1)]
        with pytest.raises(Exception, match="incompatible option 'delimiter'"):
            spark.sql(f"INSERT INTO {table} VALUES (2, 'new', 1)")
        assert spark.table(table).collect() == [(1, "old", 1)]
        assert [p.name for p in part_dir.glob("*.csv")] == ["data.csv"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_reject_existing_partition_with_missing_location(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "missing_part_loc"
    table = f"test_db.{name}"
    root = tmp_path / name

    spark.sql(f"CREATE TABLE {table} (id INT, p INT) USING parquet PARTITIONED BY (p) LOCATION '{root.as_uri()}'")
    try:
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={"Values": ["1"], "StorageDescriptor": {}},
        )
        with pytest.raises(Exception, match="storage location is missing"):
            spark.sql(f"INSERT INTO {table} VALUES (10, 1)")
        assert not (root / "p=1").exists()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_replace_table_changes_partition_arity_in_place(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "replace_arity"
    table = f"test_db.{name}"
    loc = tmp_path / name

    df1 = spark.createDataFrame([(1, "x"), (2, "y")], "id INT, p STRING")
    try:
        df1.write.format("parquet").mode("overwrite").partitionBy("p").option("path", loc.as_uri()).saveAsTable(table)
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("x",), ("y",)}

        df2 = spark.createDataFrame([(10, 2025, 1), (20, 2025, 2)], "k INT, yr INT, mo INT")
        df2.write.format("parquet").mode("overwrite").partitionBy("yr", "mo").option("path", loc.as_uri()).saveAsTable(
            table
        )
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("2025", "1"), ("2025", "2")}
        assert sorted(spark.table(table).collect()) == [(10, 2025, 1), (20, 2025, 2)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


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
    try:
        for values in (["1", "1"], ["2", "1"]):
            glue.create_partition(
                DatabaseName="test_db",
                TableName=name,
                PartitionInput={
                    "Values": values,
                    "StorageDescriptor": {"Location": shared_dir.as_uri()},
                },
            )
        # Empty static-prefix overwrite drops (1, 1) while retaining (2, 1) and the shared file.
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p1=1, p2) SELECT 1 AS id, 1 AS p2 WHERE false")
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("2", "1")}
        assert list(shared_dir.glob("*.parquet")) == [shared_dir / "shared.parquet"]
        assert spark.table(table).collect() == [(42, 2, 1)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_reject_delta_replace_preserves_existing_glue_table_and_partitions(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "delta_replace_rejected"
    table = f"test_db.{name}"
    loc = tmp_path / name

    spark.sql(f"CREATE TABLE {table} (id INT, p STRING) USING parquet PARTITIONED BY (p) LOCATION '{loc.as_uri()}'")
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a')")
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("a",)}

        bad_df = spark.sql(
            "SELECT CASE WHEN id = 1 THEN raise_error('boom') ELSE id END AS id, 'b' AS p FROM VALUES (1) AS t(id)"
        )
        with pytest.raises(Exception, match="does not support REPLACE"):
            bad_df.write.format("delta").mode("overwrite").option("path", loc.as_uri()).saveAsTable(table)

        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("a",)}
        assert spark.table(table).collect() == [(1, "a")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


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
    try:
        # Partition has no explicit SerDe options and inherits the comma-delimited table defaults.
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={"Values": ["1"], "StorageDescriptor": {"Location": f"file://{part_dir}"}},
        )
        assert spark.table(table).collect() == [(1, "one", 1)]

        df_existing = spark.createDataFrame([(2, "two", 1)], "id INT, label STRING, p INT")
        with pytest.raises(Exception, match="incompatible option 'delimiter'"):
            df_existing.write.format("csv").option("delimiter", "|").mode("append").insertInto(table)

        df_new = spark.createDataFrame([(3, "three", 2)], "id INT, label STRING, p INT")
        with pytest.raises(Exception, match="incompatible option 'delimiter'"):
            df_new.write.format("csv").option("delimiter", "|").mode("append").insertInto(table)

        assert spark.table(table).collect() == [(1, "one", 1)]
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("1",)}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_spark_datasource_placeholder_location_uses_serde_path(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "spark_placeholder_loc"
    table = f"test_db.{name}"
    placeholder = tmp_path / f"{name}-__PLACEHOLDER__"
    real_dir = tmp_path / "real_table_data"
    real_dir.mkdir(parents=True)

    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"spark.sql.sources.provider": "parquet"},
            "StorageDescriptor": {
                "Columns": [{"Name": "id", "Type": "int"}],
                "Location": placeholder.as_uri(),
                "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                "SerdeInfo": {
                    "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                    "Parameters": {"path": real_dir.as_uri()},
                },
            },
            "PartitionKeys": [{"Name": "p", "Type": "string"}],
        },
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


def test_glue_proxy_concurrent_partition_conflict_and_post_replace_lookup_failure(moto_endpoint, tmp_path):
    import http.client
    import http.server
    import threading
    from urllib.parse import urlsplit

    from pyspark.sql import SparkSession

    from pysail.testing.spark.session import spark_connect_server

    glue = _glue_client(moto_endpoint)
    parsed_moto = urlsplit(moto_endpoint)
    state: dict[str, object] = {
        "inject_conflict_table": None,
        "conflict_location": None,
        "conflict_serde": None,
        "conflict_params": None,
        "fail_next_get_table_after_update": False,
        "saw_update_table": False,
        "fail_next_update_table_invalid": False,
        "recorded_ops": [],
    }

    class GlueFaultProxy(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length)
            target = self.headers.get("X-Amz-Target", "")
            recorded = state["recorded_ops"]
            assert isinstance(recorded, list)
            recorded.append(target)

            if target == "AWSGlue.BatchCreatePartition" and state["inject_conflict_table"]:
                table_name = state["inject_conflict_table"]
                conflict_loc = state["conflict_location"]
                conflict_serde = state["conflict_serde"]
                conflict_params = state["conflict_params"]
                state["inject_conflict_table"] = None
                state["conflict_serde"] = None
                state["conflict_params"] = None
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

            if target == "AWSGlue.UpdateTable" and state["fail_next_update_table_invalid"]:
                state["fail_next_update_table_invalid"] = False
                payload = b'{"__type":"InvalidInputException","message":"injected invalid update"}'
                self.send_response(400)
                self.send_header("Content-Type", "application/x-amz-json-1.1")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return

            if target == "AWSGlue.GetTable" and state["fail_next_get_table_after_update"] and state["saw_update_table"]:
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

            if target == "AWSGlue.UpdateTable" and status == 200:
                state["saw_update_table"] = True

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
        with spark_connect_server(
            envs={
                "SAIL_CATALOG__LIST": catalog_config,
                "AWS_ACCESS_KEY_ID": "testing",
                "AWS_SECRET_ACCESS_KEY": "testing",
            },
        ) as sail_server:
            proxy_spark = SparkSession.builder.remote(sail_server.remote).create()
            try:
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
                try:
                    state["inject_conflict_table"] = conflict_name
                    state["conflict_location"] = other_dir.as_uri()
                    with pytest.raises(Exception, match="registered at"):
                        proxy_spark.sql(f"INSERT INTO {conflict_table} VALUES (10, 1)")
                finally:
                    proxy_spark.sql(f"DROP TABLE IF EXISTS {conflict_table}")

                # 2. A post-UpdateTable GetTable failure must not roll back newly published files.
                replace_name = "replace_lookup_failure"
                replace_table = f"test_db.{replace_name}"
                replace_root = tmp_path / replace_name
                df1 = proxy_spark.createDataFrame([(1, "a")], "id INT, p STRING")
                df1.write.format("parquet").mode("overwrite").partitionBy("p").option(
                    "path", replace_root.as_uri()
                ).saveAsTable(replace_table)
                try:
                    state["saw_update_table"] = False
                    state["fail_next_get_table_after_update"] = True
                    df2 = proxy_spark.createDataFrame([(2, "b")], "k INT, p STRING")
                    try:
                        with pytest.raises(Exception, match="post-replacement lookup failed"):
                            df2.write.format("parquet").mode("overwrite").partitionBy("p").option(
                                "path", replace_root.as_uri()
                            ).saveAsTable(replace_table)
                    finally:
                        state["fail_next_get_table_after_update"] = False
                    # Newly published files for partition 'b' must remain intact on disk.
                    assert list((replace_root / "p=b").glob("*.parquet")) != []
                finally:
                    proxy_spark.sql(f"DROP TABLE IF EXISTS {replace_table}")

                # 3. Concurrent CSV partition creation at the same location with incompatible options must fail.
                csv_conflict_name = "concurrent_csv_opt_conflict"
                csv_conflict_table = f"test_db.{csv_conflict_name}"
                csv_conflict_root = tmp_path / csv_conflict_name
                proxy_spark.sql(
                    f"CREATE TABLE {csv_conflict_table} (id INT, label STRING, p INT) USING csv "
                    f"PARTITIONED BY (p) LOCATION '{csv_conflict_root.as_uri()}'"
                )
                try:
                    state["inject_conflict_table"] = csv_conflict_name
                    state["conflict_location"] = (csv_conflict_root / "p=1").as_uri()
                    state["conflict_serde"] = {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": "|"},
                    }
                    with pytest.raises(Exception, match="incompatible option 'delimiter'"):
                        proxy_spark.sql(f"INSERT INTO {csv_conflict_table} VALUES (1, 'one', 1)")
                finally:
                    proxy_spark.sql(f"DROP TABLE IF EXISTS {csv_conflict_table}")

                # 4. Changing partition arity drops old partitions before UpdateTable and restores them if rejected.
                arity_name = "replace_arity_order_and_restore"
                arity_table = f"test_db.{arity_name}"
                arity_root = tmp_path / arity_name
                df_old = proxy_spark.createDataFrame([(1, "x")], "id INT, p STRING")
                df_old.write.format("parquet").mode("overwrite").partitionBy("p").option(
                    "path", arity_root.as_uri()
                ).saveAsTable(arity_table)
                try:
                    state["recorded_ops"] = []
                    state["fail_next_update_table_invalid"] = True
                    df_new = proxy_spark.createDataFrame([(10, 2025, 1)], "k INT, yr INT, mo INT")
                    with pytest.raises(Exception, match="injected invalid update"):
                        df_new.write.format("parquet").mode("overwrite").partitionBy("yr", "mo").option(
                            "path", arity_root.as_uri()
                        ).saveAsTable(arity_table)
                    ops = state["recorded_ops"]
                    assert isinstance(ops, list)
                    assert ops.index("AWSGlue.BatchDeletePartition") < ops.index("AWSGlue.UpdateTable")
                    # Old partition and data must be restored after UpdateTable rejection.
                    assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, arity_name)} == {("x",)}
                    assert proxy_spark.table(arity_table).collect() == [(1, "x")]
                finally:
                    proxy_spark.sql(f"DROP TABLE IF EXISTS {arity_table}")
            finally:
                proxy_spark.stop()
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
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a#b'), (2, 'a?b')")
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("a#b",), ("a?b",)}
        assert sorted(spark.table(table).collect()) == [(1, "a#b"), (2, "a?b")]

        # A second append into the same partitions must resolve their registered locations cleanly.
        spark.sql(f"INSERT INTO {table} VALUES (3, 'a#b'), (4, 'a?b')")
        assert sorted(spark.table(table).collect()) == [
            (1, "a#b"),
            (2, "a?b"),
            (3, "a#b"),
            (4, "a?b"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("file_format", ["csv", "json"])
def test_reject_incompatible_compression_append(spark, tmp_path, file_format):
    name = f"mixed_compression_{file_format}"
    table = f"test_db.{name}"
    location = tmp_path / name

    spark.sql(
        f"CREATE TABLE {table} (id INT, label STRING, p INT) USING {file_format} "
        f"PARTITIONED BY (p) LOCATION '{location.as_uri()}'"
    )
    try:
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
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_replace_table_with_spark_provider_alias_and_unpartitioned_replacement(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "replace_provider_alias"
    table = f"test_db.{name}"
    location = tmp_path / name

    df1 = spark.createDataFrame([(1, "a"), (2, "b")], "id INT, p STRING")
    try:
        df1.write.format("org.apache.spark.sql.parquet").mode("overwrite").partitionBy("p").option(
            "path", location.as_uri()
        ).saveAsTable(table)
        assert sorted(spark.table(table).collect()) == [(1, "a"), (2, "b")]
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("a",), ("b",)}

        # Replace partitioned table with an unpartitioned table while partitionOverwriteMode=dynamic.
        conf_key = "spark.sql.sources.partitionOverwriteMode"
        previous = spark.conf.get(conf_key)
        try:
            spark.conf.set(conf_key, "dynamic")
            df2 = spark.createDataFrame([(10, "x")], "id INT, label STRING")
            df2.write.format("org.apache.spark.sql.parquet").mode("overwrite").option(
                "path", location.as_uri()
            ).saveAsTable(table)
            assert spark.table(table).collect() == [(10, "x")]
            assert _list_glue_partitions(glue, name) == []
        finally:
            spark.conf.set(conf_key, previous)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_partial_static_overwrite_in_dynamic_mode(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "partial_static_dynamic"
    table = f"test_db.{name}"
    location = tmp_path / name

    spark.sql(
        f"CREATE TABLE {table} (id INT, p1 INT, p2 STRING) USING parquet "
        f"PARTITIONED BY (p1, p2) LOCATION '{location.as_uri()}'"
    )
    conf_key = "spark.sql.sources.partitionOverwriteMode"
    previous = spark.conf.get(conf_key)
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'a')")
        spark.conf.set(conf_key, "dynamic")
        # Only touched partition (1, 'a') is replaced. (1, 'b') and (2, 'a') remain intact.
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p1 = 1, p2) VALUES (10, 'a')")
        assert sorted(spark.table(table).collect()) == [(2, 1, "b"), (3, 2, "a"), (10, 1, "a")]
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {
            ("1", "a"),
            ("1", "b"),
            ("2", "a"),
        }
        # Empty write in dynamic mode leaves all existing partitions untouched.
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p1 = 1, p2) SELECT 0, 'a' WHERE false")
        assert sorted(spark.table(table).collect()) == [(2, 1, "b"), (3, 2, "a"), (10, 1, "a")]
    finally:
        spark.conf.set(conf_key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_empty_binary_partition_value_and_static_rejection(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "empty_binary_partition"
    table = f"test_db.{name}"
    location = tmp_path / name

    spark.sql(
        f"CREATE TABLE {table} (id INT, b BINARY) USING parquet PARTITIONED BY (b) LOCATION '{location.as_uri()}'"
    )
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1, X''), (2, X'6162')")
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {
            ("__HIVE_DEFAULT_PARTITION__",),
            ("ab",),
        }
        rows = sorted(
            ((r.id, bytes(r.b) if r.b is not None else None) for r in spark.table(table).collect()),
            key=lambda x: x[0],
        )
        assert rows == [(1, None), (2, b"ab")]

        with pytest.raises(Exception, match="empty string"):
            spark.sql(f"INSERT INTO {table} PARTITION (b = '') VALUES (3)")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_full_overwrite_stages_aside_blocking_regular_file(spark, tmp_path):
    name = "blocking_file_overwrite"
    table = f"test_db.{name}"
    location = tmp_path / name
    location.mkdir(parents=True)
    # Regular file at `p=1` blocks creating `p=1/part-*.parquet` unless staged aside.
    (location / "p=1").write_text("stale")

    spark.sql(f"CREATE TABLE {table} (id INT, p INT) USING parquet PARTITIONED BY (p) LOCATION '{location.as_uri()}'")
    try:
        spark.sql(f"INSERT OVERWRITE {table} VALUES (1, 1)")
        assert spark.table(table).collect() == [(1, 1)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_csv_table_and_partition_line_sep_incompatibility_rejected(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    table_name = "csv_linesep_table"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name
    part_dir = table_dir / "p=1"
    part_dir.mkdir(parents=True)
    (part_dir / "data.csv").write_text("1,alpha;2,beta;", encoding="utf-8")

    try:
        glue.create_table(
            DatabaseName="test_db",
            TableInput={
                "Name": table_name,
                "TableType": "EXTERNAL_TABLE",
                "Parameters": {"classification": "csv"},
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "id", "Type": "int"},
                        {"Name": "label", "Type": "string"},
                    ],
                    "Location": f"file://{table_dir}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": ",", "lineSep": ";"},
                    },
                },
                "PartitionKeys": [{"Name": "p", "Type": "int"}],
            },
        )
        glue.create_partition(
            DatabaseName="test_db",
            TableName=table_name,
            PartitionInput={
                "Values": ["1"],
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "id", "Type": "int"},
                        {"Name": "label", "Type": "string"},
                    ],
                    "Location": f"file://{part_dir}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": ",", "lineSep": ";"},
                    },
                },
            },
        )
        assert sorted(spark.table(table).collect()) == [(1, "alpha", 1), (2, "beta", 1)]
        with pytest.raises(Exception, match="incompatible option 'lineSep'"):
            spark.sql(f"INSERT INTO {table} VALUES (3, 'gamma', 2)")
        assert not (table_dir / "p=2").exists()
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, table_name)} == {("1",)}
        assert sorted(spark.table(table).collect()) == [(1, "alpha", 1), (2, "beta", 1)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")

    # Partition-level SerDe lineSep override must also be rejected when table uses default lineSep.
    part_table_name = "csv_linesep_partition"
    part_table = f"test_db.{part_table_name}"
    part_table_dir = tmp_path / part_table_name
    p1_dir = part_table_dir / "p=1"
    p1_dir.mkdir(parents=True)
    (p1_dir / "data.csv").write_text("1,alpha;2,beta;", encoding="utf-8")

    try:
        spark.sql(
            f"CREATE TABLE {part_table} (id INT, label STRING, p INT) USING csv "
            f"PARTITIONED BY (p) LOCATION '{part_table_dir.as_uri()}'"
        )
        glue.create_partition(
            DatabaseName="test_db",
            TableName=part_table_name,
            PartitionInput={
                "Values": ["1"],
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "id", "Type": "int"},
                        {"Name": "label", "Type": "string"},
                    ],
                    "Location": f"file://{p1_dir}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": ",", "lineSep": ";"},
                    },
                },
            },
        )
        with pytest.raises(Exception, match="incompatible option 'lineSep'"):
            spark.sql(f"INSERT INTO {part_table} VALUES (3, 'gamma', 1)")
        assert sorted(p.name for p in p1_dir.iterdir()) == ["data.csv"]
        assert sorted(spark.table(part_table).collect()) == [(1, "alpha", 1), (2, "beta", 1)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {part_table}")

    # Unpartitioned CSV tables with a custom lineSep must also reject writes before publication.
    unpart_name = "csv_linesep_unpartitioned"
    unpart_table = f"test_db.{unpart_name}"
    unpart_dir = tmp_path / unpart_name
    unpart_dir.mkdir(parents=True)
    (unpart_dir / "data.csv").write_text("1,alpha;2,beta;", encoding="utf-8")

    try:
        glue.create_table(
            DatabaseName="test_db",
            TableInput={
                "Name": unpart_name,
                "TableType": "EXTERNAL_TABLE",
                "Parameters": {"classification": "csv"},
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "id", "Type": "int"},
                        {"Name": "label", "Type": "string"},
                    ],
                    "Location": f"file://{unpart_dir}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": ",", "lineSep": ";"},
                    },
                },
            },
        )
        assert sorted(spark.table(unpart_table).collect()) == [(1, "alpha"), (2, "beta")]
        before_entries = sorted(p.name for p in unpart_dir.iterdir())
        with pytest.raises(Exception, match="incompatible option 'lineSep'"):
            spark.sql(f"INSERT INTO {unpart_table} VALUES (3, 'gamma')")
        assert sorted(p.name for p in unpart_dir.iterdir()) == before_entries
        assert sorted(spark.table(unpart_table).collect()) == [(1, "alpha"), (2, "beta")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {unpart_table}")


def _data_files(directory):
    return [p for p in directory.iterdir() if p.is_file() and not p.name.startswith((".", "_"))]


@pytest.mark.parametrize("file_format", ["csv", "json", "text"])
def test_reject_mixed_compression_across_untouched_partitions(spark, moto_endpoint, tmp_path, file_format):
    glue = _glue_client(moto_endpoint)
    name = f"mixed_compression_dynamic_{file_format}"
    table = f"test_db.{name}"
    location = tmp_path / name
    conf_key = "spark.sql.sources.partitionOverwriteMode"
    previous = spark.conf.get(conf_key)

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

    try:
        spark.sql(f"CREATE TABLE {table} {ddl} USING {file_format} PARTITIONED BY (p) LOCATION '{location.as_uri()}'")
        spark.sql(init_sql)
        df_a = spark.createDataFrame(row_a, schema)
        df_c = spark.createDataFrame(row_c, schema)

        # Dynamic overwrite changing only partition `p=a` to gzip leaves `p=b` uncompressed.
        spark.conf.set(conf_key, "dynamic")
        with pytest.raises(Exception, match="incompatible option 'compression'"):
            df_a.write.format(file_format).option("compression", "gzip").mode("overwrite").insertInto(table)
        assert sorted(spark.table(table).collect()) == expected_init

        # Appending a new gzip partition `p=c` while `p=a` and `p=b` are uncompressed is also rejected.
        with pytest.raises(Exception, match="incompatible option 'compression'"):
            df_c.write.format(file_format).option("compression", "gzip").mode("append").insertInto(table)
        assert not (location / "p=c").exists()
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("a",), ("b",)}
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
        spark.conf.set(conf_key, "static")
        with pytest.raises(Exception, match="incompatible option 'compression'"):
            spark.sql(static_insert_a)
        assert sorted(spark.table(table).collect()) == expected_all

        # Full static overwrite replaces the whole table (`p=b` is dropped), so switching codecs succeeds.
        df_a.write.format(file_format).mode("overwrite").insertInto(table)
        assert sorted(spark.table(table).collect()) == row_a
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("a",)}
        files_a = _data_files(location / "p=a")
        assert files_a
        assert all(not f.name.endswith(".gz") for f in files_a)
    finally:
        spark.conf.set(conf_key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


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

    try:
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
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_unicode_case_insensitive_partition_by_column_resolution(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "unicode_partition_col"
    table = f"test_db.{name}"
    location = tmp_path / name
    conf_key = "spark.sql.caseSensitive"
    previous = spark.conf.get(conf_key)

    try:
        spark.conf.set(conf_key, "false")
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
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("x",), ("y",)}
        rows = sorted((r.id, r["\u00c9"]) for r in spark.table(table).collect())
        assert rows == [(1, "x"), (2, "y")]

        # Appending with the same Unicode case-insensitive partitionBy name must also resolve cleanly.
        df_more = spark.createDataFrame([(3, "z")], ["id", "\u00c9"])
        df_more.write.format("parquet").partitionBy("\u00e9").mode("append").saveAsTable(table)
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("x",), ("y",), ("z",)}
        rows = sorted((r.id, r["\u00c9"]) for r in spark.table(table).collect())
        assert rows == [(1, "x"), (2, "y"), (3, "z")]

        # Duplicate Unicode partition columns under caseSensitive=false are rejected.
        with pytest.raises(Exception, match="duplicate partition column"):
            df.write.format("parquet").partitionBy("\u00c9", "\u00e9").mode("overwrite").save(str(tmp_path / "dup"))

        # Ambiguous Unicode schema columns under caseSensitive=false are rejected.
        spark.conf.set(conf_key, "true")
        ambiguous_df = spark.createDataFrame([(1, "x", "y")], ["id", "\u00c9", "\u00e9"])
        spark.conf.set(conf_key, "false")
        with pytest.raises(Exception, match="ambiguous partition column"):
            ambiguous_df.write.format("parquet").partitionBy("\u00e9").mode("overwrite").save(str(tmp_path / "ambig"))

        # Under caseSensitive=true, mismatched Unicode case is rejected for both save and append.
        spark.conf.set(conf_key, "true")
        with pytest.raises(Exception, match=r"partition column .* does not exist"):
            df.write.format("parquet").partitionBy("\u00e9").mode("overwrite").save(str(tmp_path / "cs"))
        with pytest.raises(Exception, match="different partitioning"):
            df_more.write.format("parquet").partitionBy("\u00e9").mode("append").saveAsTable(table)
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, name)} == {("x",), ("y",), ("z",)}
        rows = sorted((r.id, r["\u00c9"]) for r in spark.table(table).collect())
        assert rows == [(1, "x"), (2, "y"), (3, "z")]
    finally:
        spark.conf.set(conf_key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_csv_comment_option_incompatibility_rejected(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    table_name = "csv_comment_table"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name
    part_dir = table_dir / "p=1"
    part_dir.mkdir(parents=True)
    (part_dir / "data.csv").write_text("#skipped,0\nalpha,1\n", encoding="utf-8")

    try:
        glue.create_table(
            DatabaseName="test_db",
            TableInput={
                "Name": table_name,
                "TableType": "EXTERNAL_TABLE",
                "Parameters": {"classification": "csv"},
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "label", "Type": "string"},
                        {"Name": "id", "Type": "int"},
                    ],
                    "Location": f"file://{table_dir}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": ",", "comment": "#"},
                    },
                },
                "PartitionKeys": [{"Name": "p", "Type": "int"}],
            },
        )
        glue.create_partition(
            DatabaseName="test_db",
            TableName=table_name,
            PartitionInput={
                "Values": ["1"],
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "label", "Type": "string"},
                        {"Name": "id", "Type": "int"},
                    ],
                    "Location": f"file://{part_dir}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": ",", "comment": "#"},
                    },
                },
            },
        )
        assert sorted(spark.table(table).collect()) == [("alpha", 1, 1)]
        with pytest.raises(Exception, match="incompatible option 'comment'"):
            spark.sql(f"INSERT INTO {table} VALUES ('#new', 2, 2)")
        assert not (table_dir / "p=2").exists()
        assert {tuple(p["Values"]) for p in _list_glue_partitions(glue, table_name)} == {("1",)}
        assert sorted(spark.table(table).collect()) == [("alpha", 1, 1)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")

    # Partition-level SerDe comment override must also be rejected when table has no comment marker.
    part_table_name = "csv_comment_partition"
    part_table = f"test_db.{part_table_name}"
    part_table_dir = tmp_path / part_table_name
    p1_dir = part_table_dir / "p=1"
    p1_dir.mkdir(parents=True)
    (p1_dir / "data.csv").write_text("#ignored,0\nbeta,2\n", encoding="utf-8")

    try:
        spark.sql(
            f"CREATE TABLE {part_table} (label STRING, id INT, p INT) USING csv "
            f"PARTITIONED BY (p) LOCATION '{part_table_dir.as_uri()}'"
        )
        glue.create_partition(
            DatabaseName="test_db",
            TableName=part_table_name,
            PartitionInput={
                "Values": ["1"],
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "label", "Type": "string"},
                        {"Name": "id", "Type": "int"},
                    ],
                    "Location": f"file://{p1_dir}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": ",", "comment": "#"},
                    },
                },
            },
        )
        with pytest.raises(Exception, match="incompatible option 'comment'"):
            spark.sql(f"INSERT INTO {part_table} VALUES ('#new', 3, 1)")
        assert sorted(p.name for p in p1_dir.iterdir()) == ["data.csv"]
        assert sorted(spark.table(part_table).collect()) == [("beta", 2, 1)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {part_table}")


def test_csv_replace_and_create_rejects_unsupported_line_sep_and_comment(spark, tmp_path):
    table_name = "csv_replace_validate"
    table = f"test_db.{table_name}"
    location = tmp_path / table_name

    try:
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
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")

    new_name = "csv_ctas_linesep_rejected"
    new_table = f"test_db.{new_name}"
    new_location = tmp_path / new_name
    try:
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
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {new_table}")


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

    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, p INT) USING parquet PARTITIONED BY (p) LOCATION '{table_dir.as_uri()}'"
        )
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={
                "Values": ["1"],
                "StorageDescriptor": {
                    "Columns": [{"Name": "id", "Type": "int"}],
                    "Location": f"file://{custom_p1}",
                    "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                    },
                },
            },
        )

        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p = 1) VALUES (10)")
        assert sorted(spark.table(table).collect()) == [(10, 1)]
        assert not (custom_p1 / "old_custom.parquet").exists()
        assert not (default_p1 / "stale_default.parquet").exists()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")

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

    try:
        spark.sql(
            f"CREATE TABLE {protected_table} (id INT, p INT) USING parquet "
            f"PARTITIONED BY (p) LOCATION '{protected_dir.as_uri()}'"
        )
        for val, loc in [("1", custom_p1_b), ("2", owned_by_p2)]:
            glue.create_partition(
                DatabaseName="test_db",
                TableName=protected_name,
                PartitionInput={
                    "Values": [val],
                    "StorageDescriptor": {
                        "Columns": [{"Name": "id", "Type": "int"}],
                        "Location": f"file://{loc}",
                        "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                        "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                        "SerdeInfo": {
                            "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                        },
                    },
                },
            )
        spark.sql(f"INSERT OVERWRITE {protected_table} PARTITION (p = 1) VALUES (10)")
        assert (owned_by_p2 / "keep_p2.parquet").exists()
        assert sorted(spark.table(protected_table).collect()) == [(2, 2), (10, 1)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {protected_table}")


def test_compression_validation_honors_path_glob_filter(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    name = "csv_path_glob_filter_compression"
    table = f"test_db.{name}"
    table_dir = tmp_path / name
    p1_dir = table_dir / "p=1"
    p1_dir.mkdir(parents=True)
    (p1_dir / "data.csv.gz").write_bytes(gzip.compress(b"1,alpha\n"))
    (p1_dir / "notes.txt").write_text("ignored uncompressed note\n", encoding="utf-8")

    try:
        glue.create_table(
            DatabaseName="test_db",
            TableInput={
                "Name": name,
                "TableType": "EXTERNAL_TABLE",
                "Parameters": {"classification": "csv"},
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "id", "Type": "int"},
                        {"Name": "label", "Type": "string"},
                    ],
                    "Location": f"file://{table_dir}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": ",", "pathGlobFilter": "*.csv.gz"},
                    },
                },
                "PartitionKeys": [{"Name": "p", "Type": "int"}],
            },
        )
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={
                "Values": ["1"],
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "id", "Type": "int"},
                        {"Name": "label", "Type": "string"},
                    ],
                    "Location": f"file://{p1_dir}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": ","},
                    },
                },
            },
        )
        assert sorted(spark.table(table).collect()) == [(1, "alpha", 1)]

        df_same = spark.createDataFrame([(2, "beta", 1)], "id INT, label STRING, p INT")
        df_same.write.format("csv").option("compression", "gzip").mode("append").insertInto(table)
        df_new = spark.createDataFrame([(3, "gamma", 2)], "id INT, label STRING, p INT")
        df_new.write.format("csv").option("compression", "gzip").mode("append").insertInto(table)
        assert sorted(spark.table(table).collect()) == [(1, "alpha", 1), (2, "beta", 1), (3, "gamma", 2)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_csv_null_value_round_trip_string_and_typed(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)

    def _row_sort_key(row):
        return tuple((v is None, 0 if v is None else v) for v in row)

    typed_name = "csv_null_value_typed"
    typed_table = f"test_db.{typed_name}"
    typed_dir = tmp_path / typed_name
    typed_p1 = typed_dir / "p=1"
    typed_p1.mkdir(parents=True)
    (typed_p1 / "data.csv").write_text("1,BANANA\nNA,NA\n", encoding="utf-8")

    try:
        glue.create_table(
            DatabaseName="test_db",
            TableInput={
                "Name": typed_name,
                "TableType": "EXTERNAL_TABLE",
                "Parameters": {"classification": "csv"},
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "id", "Type": "int"},
                        {"Name": "label", "Type": "string"},
                    ],
                    "Location": f"file://{typed_dir}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": ",", "nullValue": "NA"},
                    },
                },
                "PartitionKeys": [{"Name": "p", "Type": "int"}],
            },
        )
        glue.create_partition(
            DatabaseName="test_db",
            TableName=typed_name,
            PartitionInput={
                "Values": ["1"],
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "id", "Type": "int"},
                        {"Name": "label", "Type": "string"},
                    ],
                    "Location": f"file://{typed_p1}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": ",", "nullValue": "NA"},
                    },
                },
            },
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
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {typed_table}")

    str_name = "csv_null_value_all_string"
    str_table = f"test_db.{str_name}"
    str_dir = tmp_path / str_name
    str_p1 = str_dir / "p=1"
    str_p1.mkdir(parents=True)
    (str_p1 / "data.csv").write_text("a,BANANA\nNA,NA\n", encoding="utf-8")

    try:
        glue.create_table(
            DatabaseName="test_db",
            TableInput={
                "Name": str_name,
                "TableType": "EXTERNAL_TABLE",
                "Parameters": {"classification": "csv"},
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "k", "Type": "string"},
                        {"Name": "v", "Type": "string"},
                    ],
                    "Location": f"file://{str_dir}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": ",", "nullValue": "NA"},
                    },
                },
                "PartitionKeys": [{"Name": "p", "Type": "string"}],
            },
        )
        glue.create_partition(
            DatabaseName="test_db",
            TableName=str_name,
            PartitionInput={
                "Values": ["1"],
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "k", "Type": "string"},
                        {"Name": "v", "Type": "string"},
                    ],
                    "Location": f"file://{str_p1}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": ",", "nullValue": "NA"},
                    },
                },
            },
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
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {str_table}")


def test_csv_null_regex_write_compatibility(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)

    def _row_sort_key(row):
        return tuple((v is None, "" if v is None else v) for v in row)

    # 1. Table with option.nullRegex='^NA$' rejects default writer nullValue='' before publishing.
    table_name = "csv_null_regex_table"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name
    p1_dir = table_dir / "p=1"
    p1_dir.mkdir(parents=True)
    (p1_dir / "data.csv").write_text("a,NA\n", encoding="utf-8")

    try:
        glue.create_table(
            DatabaseName="test_db",
            TableInput={
                "Name": table_name,
                "TableType": "EXTERNAL_TABLE",
                "Parameters": {
                    "classification": "csv",
                    "option.nullRegex": "^NA$",
                },
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "k", "Type": "string"},
                        {"Name": "v", "Type": "string"},
                    ],
                    "Location": f"file://{table_dir}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": ","},
                    },
                },
                "PartitionKeys": [{"Name": "p", "Type": "string"}],
            },
        )
        glue.create_partition(
            DatabaseName="test_db",
            TableName=table_name,
            PartitionInput={
                "Values": ["1"],
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "k", "Type": "string"},
                        {"Name": "v", "Type": "string"},
                    ],
                    "Location": f"file://{p1_dir}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": ","},
                    },
                },
            },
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
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")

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

    try:
        glue.create_table(
            DatabaseName="test_db",
            TableInput={
                "Name": part_name,
                "TableType": "EXTERNAL_TABLE",
                "Parameters": {"classification": "csv"},
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "k", "Type": "string"},
                        {"Name": "v", "Type": "string"},
                    ],
                    "Location": f"file://{part_dir}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": ","},
                    },
                },
                "PartitionKeys": [{"Name": "p", "Type": "string"}],
            },
        )
        glue.create_partition(
            DatabaseName="test_db",
            TableName=part_name,
            PartitionInput={
                "Values": ["1"],
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "k", "Type": "string"},
                        {"Name": "v", "Type": "string"},
                    ],
                    "Location": f"file://{part_p1}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": ",", "nullRegex": "^NA$"},
                    },
                },
            },
        )
        glue.create_partition(
            DatabaseName="test_db",
            TableName=part_name,
            PartitionInput={
                "Values": ["2"],
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "k", "Type": "string"},
                        {"Name": "v", "Type": "string"},
                    ],
                    "Location": f"file://{part_p2}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": ","},
                    },
                },
            },
        )

        with pytest.raises(Exception, match="nullRegex"):
            spark.sql(f"INSERT INTO {part_table} VALUES ('x', NULL, '1')")
        assert sorted(p.name for p in part_p1.iterdir()) == ["data.csv"]

        spark.sql(f"INSERT INTO {part_table} VALUES ('c', NULL, '2')")
        assert sorted(spark.table(part_table).collect(), key=_row_sort_key) == sorted(
            [("a", None, "1"), ("b", None, "2"), ("c", None, "2")],
            key=_row_sort_key,
        )
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {part_table}")

    # 3. Table with nullRegex matching empty string allows writes and reads NULL back as None.
    compat_name = "csv_null_regex_empty_compat"
    compat_table = f"test_db.{compat_name}"
    compat_dir = tmp_path / compat_name
    try:
        spark.sql(
            f"CREATE TABLE {compat_table} (k STRING, v STRING) USING csv "
            f"OPTIONS (nullRegex '^$|^NA$') LOCATION '{compat_dir}'"
        )
        spark.sql(f"INSERT INTO {compat_table} VALUES ('a', NULL), ('b', 'ok')")
        assert sorted(spark.table(compat_table).collect(), key=_row_sort_key) == sorted(
            [("a", None), ("b", "ok")],
            key=_row_sort_key,
        )
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {compat_table}")

    # 4. CTAS with incompatible nullRegex is rejected before publishing files.
    ctas_name = "csv_null_regex_ctas_reject"
    ctas_table = f"test_db.{ctas_name}"
    ctas_dir = tmp_path / ctas_name
    try:
        with pytest.raises(Exception, match="nullRegex"):
            spark.sql(
                f"CREATE TABLE {ctas_table} USING csv OPTIONS (nullRegex '^NA$') "
                f"LOCATION '{ctas_dir}' AS SELECT 'a' AS k, CAST(NULL AS STRING) AS v"
            )
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {ctas_table}")


def test_typed_glue_partition_matching_with_non_canonical_keys(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)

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

    def _register_parquet_partition(tbl_name, values, loc):
        glue.create_partition(
            DatabaseName="test_db",
            TableName=tbl_name,
            PartitionInput={
                "Values": values,
                "StorageDescriptor": {
                    "Columns": [{"Name": "id", "Type": "bigint"}],
                    "Location": f"file://{loc}",
                    "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                    },
                },
            },
        )

    try:
        glue.create_table(
            DatabaseName="test_db",
            TableInput={
                "Name": table_name,
                "TableType": "EXTERNAL_TABLE",
                "Parameters": {"classification": "parquet"},
                "StorageDescriptor": {
                    "Columns": [{"Name": "id", "Type": "bigint"}],
                    "Location": f"file://{table_dir}",
                    "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                    },
                },
                "PartitionKeys": [{"Name": "p", "Type": "int"}],
            },
        )
        _register_parquet_partition(table_name, ["007"], p007_dir)
        _register_parquet_partition(table_name, ["008"], p008_dir)

        assert sorted(spark.sql(f"SELECT id, p FROM {table} WHERE p = 7").collect()) == [(1, 7)]

        # Static overwrite replaces p=007 in place without creating a duplicate '7' partition.
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p = 7) VALUES (2)")
        assert sorted(spark.sql(f"SELECT id, p FROM {table} WHERE p = 7").collect()) == [(2, 7)]
        assert sorted(spark.sql(f"SELECT id, p FROM {table}").collect()) == [(2, 7), (100, 8)]
        parts = sorted(
            p["Values"] for p in glue.get_partitions(DatabaseName="test_db", TableName=table_name)["Partitions"]
        )
        assert parts == [["007"], ["008"]]

        # Append into p=7 reuses '007' without creating a duplicate '7' partition.
        spark.sql(f"INSERT INTO {table} VALUES (3, 7)")
        assert sorted(spark.sql(f"SELECT id, p FROM {table} WHERE p = 7").collect()) == [
            (2, 7),
            (3, 7),
        ]
        parts = sorted(
            p["Values"] for p in glue.get_partitions(DatabaseName="test_db", TableName=table_name)["Partitions"]
        )
        assert parts == [["007"], ["008"]]

        # Dynamic overwrite replaces p=007 and leaves p=008 untouched.
        prev_mode = spark.conf.get("spark.sql.sources.partitionOverwriteMode", "static")
        try:
            spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
            spark.sql(f"INSERT OVERWRITE {table} VALUES (4, 7)")
        finally:
            spark.conf.set("spark.sql.sources.partitionOverwriteMode", prev_mode)
        assert sorted(spark.sql(f"SELECT id, p FROM {table}").collect()) == [(4, 7), (100, 8)]

        # If duplicate normalized aliases ('007' and '7') both exist, overwrite drops the duplicate.
        p7_dup_dir = table_dir / "p=7_dup"
        p7_dup_dir.mkdir(parents=True)
        spark.createDataFrame([(999,)], ["id"]).write.mode("overwrite").parquet(str(p7_dup_dir))
        _register_parquet_partition(table_name, ["7"], p7_dup_dir)
        assert sorted(spark.sql(f"SELECT id, p FROM {table} WHERE p = 7").collect()) == [
            (4, 7),
            (999, 7),
        ]

        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p = 7) VALUES (5)")
        assert sorted(spark.sql(f"SELECT id, p FROM {table} WHERE p = 7").collect()) == [(5, 7)]
        assert sorted(spark.sql(f"SELECT id, p FROM {table}").collect()) == [(5, 7), (100, 8)]
        parts = sorted(
            p["Values"] for p in glue.get_partitions(DatabaseName="test_db", TableName=table_name)["Partitions"]
        )
        assert parts == [["008"], ["7"]]
        assert not [p for p in p007_dir.iterdir() if p.suffix == ".parquet"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")

    # 2. Composite (p INT, q STRING): partial static overwrite drops non-canonical '007' subpartitions.
    comp_name = "typed_composite_partition_007"
    comp_table = f"test_db.{comp_name}"
    comp_dir = tmp_path / comp_name
    p007_a = comp_dir / "p=007" / "q=a"
    p007_b = comp_dir / "p=007" / "q=b"
    p008_a = comp_dir / "p=008" / "q=a"
    for d, val in [(p007_a, 1), (p007_b, 2), (p008_a, 3)]:
        d.mkdir(parents=True)
        spark.createDataFrame([(val,)], ["id"]).write.mode("overwrite").parquet(str(d))

    try:
        glue.create_table(
            DatabaseName="test_db",
            TableInput={
                "Name": comp_name,
                "TableType": "EXTERNAL_TABLE",
                "Parameters": {"classification": "parquet"},
                "StorageDescriptor": {
                    "Columns": [{"Name": "id", "Type": "bigint"}],
                    "Location": f"file://{comp_dir}",
                    "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                    },
                },
                "PartitionKeys": [
                    {"Name": "p", "Type": "int"},
                    {"Name": "q", "Type": "string"},
                ],
            },
        )
        _register_parquet_partition(comp_name, ["007", "a"], p007_a)
        _register_parquet_partition(comp_name, ["007", "b"], p007_b)
        _register_parquet_partition(comp_name, ["008", "a"], p008_a)

        spark.sql(f"INSERT OVERWRITE {comp_table} PARTITION (p = 7, q) VALUES (10, 'c')")
        assert sorted(spark.sql(f"SELECT id, p, q FROM {comp_table}").collect()) == [
            (3, 8, "a"),
            (10, 7, "c"),
        ]
        parts = sorted(
            p["Values"] for p in glue.get_partitions(DatabaseName="test_db", TableName=comp_name)["Partitions"]
        )
        assert parts == [["008", "a"], ["7", "c"]]
        assert not [p for p in p007_a.iterdir() if p.suffix == ".parquet"]
        assert not [p for p in p007_b.iterdir() if p.suffix == ".parquet"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {comp_table}")


def test_unpartitioned_glue_table_literal_percent_location_roundtrip(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    for fmt, serde_lib, loc_prefix in [
        ("json", "org.openx.data.jsonserde.JsonSerDe", "file:"),
        ("json", "org.openx.data.jsonserde.JsonSerDe", "file://"),
        ("parquet", "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe", "file:"),
    ]:
        table_name = f"literal_pct_{fmt}_{len(loc_prefix)}"
        table = f"test_db.{table_name}"
        table_dir = tmp_path / f"{table_name}_has%20pct"
        table_dir.mkdir(parents=True)
        glue.create_table(
            DatabaseName="test_db",
            TableInput={
                "Name": table_name,
                "TableType": "EXTERNAL_TABLE",
                "Parameters": {"classification": fmt},
                "StorageDescriptor": {
                    "Columns": [{"Name": "id", "Type": "int"}, {"Name": "label", "Type": "string"}],
                    "Location": f"{loc_prefix}{table_dir}",
                    "InputFormat": (
                        "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
                        if fmt == "parquet"
                        else "org.apache.hadoop.mapred.TextInputFormat"
                    ),
                    "OutputFormat": (
                        "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
                        if fmt == "parquet"
                        else "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"
                    ),
                    "SerdeInfo": {"SerializationLibrary": serde_lib},
                },
            },
        )
        try:
            spark.sql(f"INSERT INTO {table} VALUES (1, 'one')")
            assert any(table_dir.iterdir())
            assert spark.table(table).collect() == [(1, "one")]
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_unregistered_partition_dir_mixed_compression_rejected(spark, moto_endpoint, tmp_path):
    import gzip

    glue = _glue_client(moto_endpoint)
    table_name = "unregistered_dir_mixed_comp"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name
    part_dir = table_dir / "p=a"
    part_dir.mkdir(parents=True)
    with gzip.open(part_dir / "existing.json.gz", "wt", encoding="utf-8") as f:
        f.write('{"id": 1}\n')

    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": table_name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"classification": "json"},
            "StorageDescriptor": {
                "Columns": [{"Name": "id", "Type": "int"}],
                "Location": f"file://{table_dir}",
                "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                "SerdeInfo": {"SerializationLibrary": "org.openx.data.jsonserde.JsonSerDe"},
            },
            "PartitionKeys": [{"Name": "p", "Type": "string"}],
        },
    )
    try:
        with pytest.raises(Exception, match="incompatible option 'compression'"):
            spark.sql(f"INSERT INTO {table} VALUES (2, 'a')")
        assert [p.name for p in part_dir.iterdir()] == ["existing.json.gz"]
        assert glue.get_partitions(DatabaseName="test_db", TableName=table_name)["Partitions"] == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_open_csv_partition_records_effective_delimiter_override(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    table_name = "open_csv_effective_delim"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name
    table_dir.mkdir(parents=True)

    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": table_name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {
                "classification": "csv",
                "option.delimiter": ";",
            },
            "StorageDescriptor": {
                "Columns": [
                    {"Name": "a", "Type": "string"},
                    {"Name": "b", "Type": "string"},
                ],
                "Location": f"file://{table_dir}",
                "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                "SerdeInfo": {
                    "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                    "Parameters": {"separatorChar": "|"},
                },
            },
            "PartitionKeys": [{"Name": "p", "Type": "string"}],
        },
    )
    try:
        spark.sql(f"INSERT INTO {table} VALUES ('one', 'two', 'k')")
        part = glue.get_partition(DatabaseName="test_db", TableName=table_name, PartitionValues=["k"])["Partition"]
        assert part["StorageDescriptor"]["SerdeInfo"]["Parameters"]["separatorChar"] == ";"
        assert spark.table(table).collect() == [("one", "two", "k")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_save_as_table_overwrite_preserves_table_type(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    table_name = "preserve_external_table_type"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name
    table_dir.mkdir(parents=True)

    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": table_name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"classification": "parquet"},
            "StorageDescriptor": {
                "Columns": [{"Name": "id", "Type": "int"}],
                "Location": f"file://{table_dir}",
                "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                "SerdeInfo": {
                    "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                },
            },
            "PartitionKeys": [{"Name": "p", "Type": "string"}],
        },
    )
    try:
        df = spark.createDataFrame([(1, "a")], ["id", "p"])
        df.write.format("parquet").partitionBy("p").mode("overwrite").saveAsTable(table)
        updated = glue.get_table(DatabaseName="test_db", Name=table_name)["Table"]
        assert updated.get("TableType") == "EXTERNAL_TABLE"
        assert spark.table(table).collect() == [(1, "a")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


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

    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": table_name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"classification": "parquet"},
            "StorageDescriptor": {
                "Columns": [{"Name": "id", "Type": "int"}],
                "Location": str(target_dir),
                "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                "SerdeInfo": {
                    "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                },
            },
        },
    )
    try:
        spark.sql(f"INSERT OVERWRITE {table} VALUES (42)")
        assert unrelated_file.read_text(encoding="utf-8") == "preserve me"
        assert spark.table(table).collect() == [(42,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_reject_parquet_overwrite_of_external_glue_delta_table(spark, tmp_path):
    table_name = "delta_no_parquet_replace"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name

    spark.sql(f"CREATE TABLE {table} (id INT) USING delta LOCATION '{table_dir.as_uri()}'")
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        delta_commits_before = sorted(p.name for p in (table_dir / "_delta_log").glob("*.json"))
        assert delta_commits_before

        df = spark.createDataFrame([(2,)], ["id"])
        with pytest.raises(Exception, match="replacing existing 'delta' table"):
            df.write.format("parquet").mode("overwrite").saveAsTable(table)

        delta_commits_after = sorted(p.name for p in (table_dir / "_delta_log").glob("*.json"))
        assert delta_commits_after == delta_commits_before
        assert spark.table(table).collect() == [(1,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_table_level_dynamic_partition_overwrite_mode_overrides_static_session(spark, tmp_path):
    table_name = "table_opt_dynamic_overwrite"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name
    conf_key = "spark.sql.sources.partitionOverwriteMode"
    previous = spark.conf.get(conf_key)

    spark.sql(
        f"CREATE TABLE {table} (id INT, p INT) USING parquet PARTITIONED BY (p) "
        f"OPTIONS (partitionOverwriteMode 'dynamic') LOCATION '{table_dir.as_uri()}'"
    )
    try:
        spark.conf.set(conf_key, "static")
        spark.sql(f"INSERT INTO {table} VALUES (10, 1), (20, 2)")
        spark.sql(f"INSERT OVERWRITE {table} VALUES (22, 2)")
        assert sorted(spark.table(table).collect()) == [(10, 1), (22, 2)]
    finally:
        spark.conf.set(conf_key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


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
    try:
        base_sd = glue.get_table(DatabaseName="test_db", Name=table_name)["Table"]["StorageDescriptor"]
        glue.create_partition(
            DatabaseName="test_db",
            TableName=table_name,
            PartitionInput={"Values": ["1"], "StorageDescriptor": {**base_sd, "Location": f"file://{real_dir}"}},
        )
        spark.sql(f"INSERT INTO {table} VALUES (5, 1)")
        glue.create_partition(
            DatabaseName="test_db",
            TableName=table_name,
            PartitionInput={"Values": ["2"], "StorageDescriptor": {**base_sd, "Location": f"file://{link_dir}"}},
        )
        assert sorted(spark.table(table).collect()) == [(5, 1), (5, 2)]

        with pytest.raises(Exception, match="already owned by partition"):
            spark.sql(f"INSERT OVERWRITE {table} PARTITION (p = 1) VALUES (12)")

        assert sorted(spark.table(table).collect()) == [(5, 1), (5, 2)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_save_as_table_overwrite_preserves_raw_glue_percent_location(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    table_name = "literal_percent_replace"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / "literal%20root"
    table_dir.mkdir(parents=True)
    raw_location = f"file://{table_dir}"

    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": table_name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"classification": "parquet"},
            "StorageDescriptor": {
                "Columns": [{"Name": "id", "Type": "int"}],
                "Location": raw_location,
                "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                "SerdeInfo": {
                    "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                },
            },
        },
    )
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        assert spark.table(table).collect() == [(1,)]

        df = spark.createDataFrame([(2,)], ["id"])
        df.write.format("parquet").mode("overwrite").saveAsTable(table)
        stored = glue.get_table(DatabaseName="test_db", Name=table_name)["Table"]["StorageDescriptor"]["Location"]
        assert stored == raw_location
        assert spark.table(table).collect() == [(2,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_spark_csv_placeholder_serde_with_classification_roundtrip(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    table_name = "spark_csv_placeholder_classification"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name
    table_dir.mkdir(parents=True)

    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": table_name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {
                "spark.sql.sources.provider": "csv",
                "classification": "csv",
            },
            "StorageDescriptor": {
                "Columns": [
                    {"Name": "id", "Type": "int"},
                    {"Name": "label", "Type": "string"},
                ],
                "Location": f"file://{table_dir}",
                "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                "SerdeInfo": {
                    "SerializationLibrary": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                    "Parameters": {"path": f"file://{table_dir}"},
                },
            },
            "PartitionKeys": [{"Name": "p", "Type": "int"}],
        },
    )
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1, 'one', 1)")
        assert spark.table(table).collect() == [(1, "one", 1)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_unpartitioned_recursive_json_append_validates_nested_compression(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)
    table_name = "recursive_json_nested_gzip"
    table = f"test_db.{table_name}"
    table_dir = tmp_path / table_name
    nested_dir = table_dir / "nested"
    nested_dir.mkdir(parents=True)
    with gzip.open(nested_dir / "existing.json.gz", "wt", encoding="utf-8") as f:
        f.write('{"id": 1}\n')

    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": table_name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {
                "classification": "json",
                "option.recursiveFileLookup": "true",
            },
            "StorageDescriptor": {
                "Columns": [{"Name": "id", "Type": "int"}],
                "Location": f"file://{table_dir}",
                "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                "SerdeInfo": {"SerializationLibrary": "org.openx.data.jsonserde.JsonSerDe"},
            },
        },
    )
    try:
        assert spark.table(table).collect() == [(1,)]
        with pytest.raises(Exception, match="incompatible option 'compression'"):
            spark.sql(f"INSERT INTO {table} VALUES (2)")
        assert spark.table(table).collect() == [(1,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_ctas_and_ddl_with_percent_encoded_space_and_literal_percent_locations(spark, moto_endpoint, tmp_path):
    glue = _glue_client(moto_endpoint)

    space_dir = tmp_path / "space here"
    space_uri = space_dir.as_uri()
    assert space_uri.endswith("space%20here")
    unpart_table = "test_db.ctas_space_uri"
    try:
        spark.sql(f"CREATE TABLE {unpart_table} USING parquet LOCATION '{space_uri}' AS SELECT 1 AS id")
        assert any(space_dir.glob("*.parquet"))
        assert spark.table(unpart_table).collect() == [(1,)]

        spark.sql(f"INSERT INTO {unpart_table} VALUES (2)")
        assert sorted(spark.table(unpart_table).collect()) == [(1,), (2,)]

        spark.createDataFrame([(3,)], ["id"]).write.format("parquet").mode("overwrite").saveAsTable(unpart_table)
        assert spark.table(unpart_table).collect() == [(3,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {unpart_table}")

    part_space_dir = tmp_path / "part space here"
    part_space_uri = part_space_dir.as_uri()
    assert part_space_uri.endswith("part%20space%20here")
    part_table = "test_db.ctas_part_space_uri"
    try:
        spark.sql(
            f"CREATE TABLE {part_table} USING parquet PARTITIONED BY (p) LOCATION '{part_space_uri}' "
            f"AS SELECT 1 AS id, 'a' AS p"
        )
        assert any((part_space_dir / "p=a").glob("*.parquet"))
        assert spark.table(part_table).collect() == [(1, "a")]

        spark.sql(f"INSERT INTO {part_table} VALUES (2, 'b')")
        assert any((part_space_dir / "p=b").glob("*.parquet"))
        assert sorted(spark.table(part_table).collect()) == [(1, "a"), (2, "b")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {part_table}")

    literal_pct_dir = tmp_path / "literal%20here"
    literal_pct_uri = literal_pct_dir.as_uri()
    assert literal_pct_uri.endswith("literal%2520here")
    literal_table = "test_db.ctas_literal_pct_uri"
    try:
        spark.sql(f"CREATE TABLE {literal_table} USING parquet LOCATION '{literal_pct_uri}' AS SELECT 7 AS id")
        assert any(literal_pct_dir.glob("*.parquet"))
        assert spark.table(literal_table).collect() == [(7,)]
        stored = glue.get_table(DatabaseName="test_db", Name="ctas_literal_pct_uri")["Table"]
        assert stored["StorageDescriptor"]["Location"].endswith("literal%20here")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {literal_table}")

    init_dir = tmp_path / "set_loc_initial"
    moved_dir = tmp_path / "moved space here"
    moved_uri = moved_dir.as_uri()
    assert moved_uri.endswith("moved%20space%20here")
    moved_table = "test_db.set_location_space_uri"
    try:
        spark.sql(f"CREATE TABLE {moved_table} (id INT) USING parquet LOCATION '{init_dir.as_uri()}'")
        spark.sql(f"ALTER TABLE {moved_table} SET LOCATION '{moved_uri}'")
        spark.sql(f"INSERT INTO {moved_table} VALUES (9)")
        assert any(moved_dir.glob("*.parquet"))
        assert spark.table(moved_table).collect() == [(9,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {moved_table}")
