# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Lakehouse DDL with Glue schema and metadata-pointer verification."""

import pytest
from pyiceberg.table import StaticTable

from pysail.testing._dev.spark.ddl import exercise_lakehouse_alter
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.catalog.glue.test_iceberg_commit import _glue_client


def test_glue_identifier_fields(spark, tmp_path, moto_endpoint):
    from pysail.testing._dev.spark.ddl import exercise_iceberg_identifier_fields

    table = "identifiers"
    name = f"test_db.{table}"
    try:
        spark.sql(
            f"CREATE TABLE {name} (id INT NOT NULL, key INT NOT NULL, value STRING) "
            f"USING iceberg LOCATION '{tmp_path.as_uri()}'"
        )
        exercise_iceberg_identifier_fields(spark, name)
        stored = _glue_client(moto_endpoint).get_table(DatabaseName="test_db", Name=table)["Table"]
        reference = StaticTable.from_metadata(stored["Parameters"]["metadata_location"])
        assert reference.schema().identifier_field_ids == [reference.schema().find_field("renamed").field_id]
        assert reference.scan().to_arrow().num_rows == 2
        spark.sql(f"ALTER TABLE {name} DROP IDENTIFIER FIELDS renamed")
        stored = _glue_client(moto_endpoint).get_table(DatabaseName="test_db", Name=table)["Table"]
        assert not StaticTable.from_metadata(stored["Parameters"]["metadata_location"]).schema().identifier_field_ids
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_glue_lakehouse_ddl(spark, tmp_path, moto_endpoint, fmt):
    table = f"ddl_{fmt}"
    name = f"test_db.{table}"
    location = (tmp_path / fmt).as_uri()
    properties = "'format-version'='3'" if fmt == "iceberg" else "'delta.enableTypeWidening'='true'"
    try:
        spark.sql(
            f"CREATE TABLE {name} (id INT, value STRING, part STRING) USING {fmt} "
            f"PARTITIONED BY (part) LOCATION '{location}' TBLPROPERTIES ({properties})"
        )
        exercise_lakehouse_alter(spark, name)
        stored = _glue_client(moto_endpoint).get_table(DatabaseName="test_db", Name=table)["Table"]
        assert next(c["Type"] for c in stored["StorageDescriptor"]["Columns"] if c["Name"] == "id") == "bigint"
        assert "custom" not in stored["Parameters"]
        if fmt == "iceberg":
            assert stored.get("PartitionKeys", []) == []
            reference = StaticTable.from_metadata(stored["Parameters"]["metadata_location"])
            assert str(reference.schema().find_field("id").field_type) == "long"
            assert sorted(reference.scan().to_arrow().to_pylist(), key=lambda r: r["id"]) == [
                {"id": 1, "value": "one", "part": "a"},
                {"id": 2, "value": "fallback", "part": "b"},
                {"id": 3, "value": None, "part": "c"},
            ]
        spark.sql(f"DROP TABLE {name}")
        spark.sql(f"CREATE TABLE {name} USING {fmt} LOCATION '{location}'")
        assert spark.table(name).count() == 3
        assert [r.col_name for r in spark.sql(f"DESCRIBE TABLE {name}").collect()][:3] == ["id", "value", "part"]
        spark.sql(f"DROP TABLE {name}")
        ctas_location = (tmp_path / f"ctas_{fmt}").as_uri()
        spark.sql(f"CREATE TABLE {name} USING {fmt} LOCATION '{ctas_location}' AS SELECT 4 AS id")
        assert spark.table(name).first().id == 4
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_glue_column_changes(spark, tmp_path, moto_endpoint, fmt):
    from pysail.testing._dev.spark.ddl import exercise_lakehouse_column_changes

    table = f"columns_{fmt}"
    name = f"test_db.{table}"
    properties = "TBLPROPERTIES ('delta.columnMapping.mode'='name')" if fmt == "delta" else ""
    try:
        spark.sql(f"CREATE TABLE {name} (id INT, value STRING) USING {fmt} LOCATION '{tmp_path.as_uri()}' {properties}")
        exercise_lakehouse_column_changes(spark, name)
        stored = _glue_client(moto_endpoint).get_table(DatabaseName="test_db", Name=table)["Table"]
        columns = stored["StorageDescriptor"]["Columns"]
        if fmt == "iceberg":
            assert [c["Name"] for c in columns] == ["renamed", "id", "value", "extra"]
            assert [c["Parameters"]["iceberg.field.current"] for c in columns] == ["true", "true", "false", "false"]
        else:
            assert [c["Name"] for c in columns] == ["renamed", "id"]
        assert stored["StorageDescriptor"]["Columns"][0]["Comment"] == "renamed column"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_glue_replace_columns(spark, tmp_path, moto_endpoint, fmt):
    from pysail.testing._dev.spark.ddl import exercise_lakehouse_replace_columns

    table = f"replace_{fmt}"
    name = f"test_db.{table}"
    properties = "TBLPROPERTIES ('delta.columnMapping.mode'='name')" if fmt == "delta" else ""
    try:
        spark.sql(f"CREATE TABLE {name} (id INT, value STRING) USING {fmt} LOCATION '{tmp_path.as_uri()}' {properties}")
        exercise_lakehouse_replace_columns(spark, name, fmt)
        stored = _glue_client(moto_endpoint).get_table(DatabaseName="test_db", Name=table)["Table"]
        assert [c["Name"] for c in stored["StorageDescriptor"]["Columns"]] == ["value", "id", "extra"]
        assert stored["StorageDescriptor"]["Columns"][0]["Comment"] == "123"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_glue_iceberg_set_location(spark, tmp_path, moto_endpoint):
    table = "test_db.location_table"
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING iceberg LOCATION '{(tmp_path / 'original').as_uri()}'")
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        location = (tmp_path / "moved").as_uri()
        spark.sql(f"ALTER TABLE {table} SET LOCATION '{location}'")
        spark.sql(f"INSERT INTO {table} VALUES (2)")
        stored = _glue_client(moto_endpoint).get_table(DatabaseName="test_db", Name="location_table")["Table"]
        assert stored["StorageDescriptor"]["Location"] == location
        reference = StaticTable.from_metadata(stored["Parameters"]["metadata_location"])
        assert reference.location() == location
        assert sorted(reference.scan().to_arrow()["id"].to_pylist()) == [1, 2]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_glue_iceberg_partition_evolution(spark, tmp_path, moto_endpoint):
    from pysail.testing._dev.spark.ddl import exercise_iceberg_partition_evolution

    table = "test_db.partition_evolution"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, part STRING) USING iceberg PARTITIONED BY (part) LOCATION '{tmp_path.as_uri()}'"
        )
        exercise_iceberg_partition_evolution(spark, table)
        stored = _glue_client(moto_endpoint).get_table(DatabaseName="test_db", Name="partition_evolution")["Table"]
        assert stored.get("PartitionKeys", []) == []
        reference = StaticTable.from_metadata(stored["Parameters"]["metadata_location"])
        assert reference.spec().fields[0].name == "part_prefix"
        assert sorted(reference.scan().to_arrow()["id"].to_pylist()) == [1, 3, 4]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_glue_rename_preserves_table_and_files(spark, tmp_path, moto_endpoint, fmt):
    client = _glue_client(moto_endpoint)
    source, target = f"rename_src_{fmt}", f"rename_dst_{fmt}"

    def files():
        return {p.relative_to(tmp_path): p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}

    try:
        spark.sql(
            f"CREATE TABLE test_db.{source} (id INT) USING {fmt} LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
        )
        spark.sql(f"INSERT INTO test_db.{source} VALUES (1)")
        assert spark.table(f"test_db.{source}").first().id == 1
        before = client.get_table(DatabaseName="test_db", Name=source)["Table"]
        original_files = files()
        assert original_files

        spark.sql(f"ALTER TABLE test_db.{source} RENAME TO {target}")
        with pytest.raises(client.exceptions.EntityNotFoundException):
            client.get_table(DatabaseName="test_db", Name=source)
        after = client.get_table(DatabaseName="test_db", Name=target)["Table"]
        assert after["StorageDescriptor"] == before["StorageDescriptor"]
        assert after["Parameters"] == before["Parameters"]
        assert files() == original_files

        spark.sql(f"INSERT INTO test_db.{target} VALUES (2)")
        assert [row.id for row in spark.table(f"test_db.{target}").orderBy("id").collect()] == [1, 2]
    finally:
        for name in (source, target):
            spark.sql(f"DROP TABLE IF EXISTS test_db.{name}")


def test_glue_rename_protects_registered_partitions(spark, tmp_path, moto_endpoint):
    client = _glue_client(moto_endpoint)
    source, target = "partitioned_delta_src", "partitioned_delta_dst"
    try:
        spark.sql(
            f"CREATE TABLE test_db.{source} (id INT, p STRING) USING delta PARTITIONED BY (p) "
            f"LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
        )
        spark.sql(f"INSERT INTO test_db.{source} VALUES (1, 'west')")
        before = client.get_table(DatabaseName="test_db", Name=source)["Table"]
        assert [col["Name"] for col in before["PartitionKeys"]] == ["p"]
        args = {"DatabaseName": "test_db", "TableName": source}
        partition = {
            "Values": ["west"],
            "StorageDescriptor": {**before["StorageDescriptor"], "Location": (tmp_path / "p=west").as_uri()},
            "Parameters": {"custom": "keep"},
        }
        client.create_partition(**args, PartitionInput=partition)
        registered = client.get_partitions(**args)["Partitions"]
        with pytest.raises(Exception, match="registered partitions"):
            spark.sql(f"ALTER TABLE test_db.{source} RENAME TO {target}").collect()
        assert client.get_partitions(**args)["Partitions"] == registered
        with pytest.raises(client.exceptions.EntityNotFoundException):
            client.get_table(DatabaseName="test_db", Name=target)

        client.delete_partition(**args, PartitionValues=["west"])
        spark.sql(f"ALTER TABLE test_db.{source} RENAME TO {target}")
        after = client.get_table(DatabaseName="test_db", Name=target)["Table"]
        assert after["PartitionKeys"] == before["PartitionKeys"]
        assert [tuple(row) for row in spark.table(f"test_db.{target}").collect()] == [(1, "west")]
    finally:
        for name in (source, target):
            spark.sql(f"DROP TABLE IF EXISTS test_db.{name}")


def test_glue_rename_protects_occupied_default_location(spark, tmp_path, moto_endpoint):
    client = _glue_client(moto_endpoint)
    database = "rename_delta_db"
    source = f"{database}.src"
    target = f"{database}.dst"
    spark.sql(f"CREATE DATABASE {database} LOCATION '{tmp_path.as_uri()}'")
    try:
        spark.sql(f"CREATE TABLE {source} (id INT) USING delta")
        spark.sql(f"INSERT INTO {source} VALUES (1)")
        spark.sql(f"CREATE TABLE IF NOT EXISTS {source} (id INT) USING delta")
        location = client.get_table(DatabaseName=database, Name="src")["Table"]["StorageDescriptor"]["Location"]
        spark.sql(f"ALTER TABLE {source} RENAME TO dst")
        for query in (
            f"CREATE TABLE {source} (id INT) USING delta",
            f"CREATE OR REPLACE TABLE {source} (id INT) USING delta",
            f"CREATE TABLE {source} USING delta AS SELECT 2 AS id",
            f"CREATE OR REPLACE TABLE {source} USING delta AS SELECT 3 AS id",
        ):
            with pytest.raises(Exception, match="LOCATION_ALREADY_EXISTS"):
                spark.sql(query).collect()
            with pytest.raises(client.exceptions.EntityNotFoundException):
                client.get_table(DatabaseName=database, Name="src")
            assert [row.id for row in spark.table(target).collect()] == [1]

        # Replacing a renamed Iceberg table via DDL without LOCATION must reuse its retained
        # storage location and table identity rather than redirecting to db/ice_dst.
        ice_source = f"{database}.ice_src"
        ice_target = f"{database}.ice_dst"
        spark.sql(f"CREATE TABLE {ice_source} (id INT) USING iceberg")
        spark.sql(f"INSERT INTO {ice_source} VALUES (1)")
        ice_location = client.get_table(DatabaseName=database, Name="ice_src")["Table"]["StorageDescriptor"]["Location"]
        spark.sql(f"ALTER TABLE {ice_source} RENAME TO ice_dst")
        spark.sql(f"CREATE OR REPLACE TABLE {ice_target} (id INT, label STRING) USING iceberg")
        ice_replaced_location = client.get_table(DatabaseName=database, Name="ice_dst")["Table"]["StorageDescriptor"][
            "Location"
        ]
        assert ice_replaced_location == ice_location
        assert not (tmp_path / "ice_dst").exists()

        # Explicit registration still permits two names for the same Delta log.
        spark.sql(f"CREATE TABLE {source} USING delta LOCATION '{escape_sql_string_literal(location)}'")
        assert [row.id for row in spark.table(source).collect()] == [1]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {source}")
        spark.sql(f"DROP TABLE IF EXISTS {target}")
        spark.sql(f"DROP TABLE IF EXISTS {database}.ice_src")
        spark.sql(f"DROP TABLE IF EXISTS {database}.ice_dst")
        spark.sql(f"DROP DATABASE IF EXISTS {database}")


@pytest.mark.parametrize("stored_type", ["struct<n:int,label:varchar(8)>", None])
def test_glue_delta_nested_type_sync(spark, tmp_path, moto_endpoint, stored_type):
    table = "nested_type_sync"
    name = f"test_db.{table}"
    client = _glue_client(moto_endpoint)
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.sql(
            f"CREATE TABLE {name} (s STRUCT<n: INT, label: STRING>) USING delta LOCATION '{location}' "
            "TBLPROPERTIES ('delta.enableTypeWidening'='true')"
        )
        spark.sql(f"INSERT INTO {name} SELECT named_struct('n', 1, 'label', 'old')")
        stored = client.get_table(DatabaseName="test_db", Name=table)["Table"]
        column = stored["StorageDescriptor"]["Columns"][0]
        if stored_type is None:
            del column["Type"]
        else:
            column["Type"] = stored_type
        keys = ("Name", "Parameters", "StorageDescriptor", "PartitionKeys", "TableType")
        client.update_table(DatabaseName="test_db", TableInput={k: stored[k] for k in keys if k in stored})

        spark.sql(f"ALTER TABLE {name} ALTER COLUMN s.n TYPE BIGINT")
        updated = client.get_table(DatabaseName="test_db", Name=table)["Table"]
        expected = "struct<n:bigint,label:varchar(8)>" if stored_type else None
        assert updated["StorageDescriptor"]["Columns"][0].get("Type") == expected
        assert spark.table(name).schema["s"].dataType.simpleString() == "struct<n:bigint,label:string>"
        spark.sql(f"INSERT INTO {name} SELECT named_struct('n', 3000000000L, 'label', 'new')")
        assert sorted(tuple(row.s) for row in spark.table(name).collect()) == [(1, "old"), (3000000000, "new")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_glue_parquet_rejects_nested_type_changes(spark, tmp_path, moto_endpoint):
    table = "parquet_nested_type"
    name = f"test_db.{table}"
    client = _glue_client(moto_endpoint)
    try:
        spark.sql(f"CREATE TABLE {name} (s STRUCT<x: BIGINT>) USING parquet LOCATION '{tmp_path.as_uri()}'")
        spark.sql(f"INSERT INTO {name} SELECT named_struct('x', 4000000000L)")
        for target in ["INT", "ARRAY<INT>"]:
            with pytest.raises(Exception, match="Nested ALTER COLUMN TYPE requires"):
                spark.sql(f"ALTER TABLE {name} ALTER COLUMN s.x TYPE {target}")
            stored = client.get_table(DatabaseName="test_db", Name=table)["Table"]
            assert stored["StorageDescriptor"]["Columns"][0]["Type"] == "struct<x:bigint>"
            assert spark.table(name).first().s.x == 4000000000
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_glue_delta_retry_synchronizes_primitive_types(spark, tmp_path, moto_endpoint):
    table = "retry_type_sync"
    name = f"test_db.{table}"
    client = _glue_client(moto_endpoint)
    try:
        spark.sql(
            f"CREATE TABLE {name} (s STRUCT<x: INT>, y INT) USING delta LOCATION '{tmp_path.as_uri()}' "
            "TBLPROPERTIES ('delta.enableTypeWidening'='true')"
        )
        original = client.get_table(DatabaseName="test_db", Name=table)["Table"]
        for column in ["s.x", "y"]:
            spark.sql(f"ALTER TABLE {name} ALTER COLUMN {column} TYPE BIGINT")
        versions = set((tmp_path / "_delta_log").glob("*.json"))
        assert len(versions) == 3

        # Reproduce a failed Glue update after the Delta commits.
        keys = ("Name", "Parameters", "StorageDescriptor", "PartitionKeys", "TableType")
        client.update_table(DatabaseName="test_db", TableInput={k: original[k] for k in keys if k in original})
        for column in ["s.x", "y"]:
            spark.sql(f"ALTER TABLE {name} ALTER COLUMN {column} TYPE BIGINT")
        stored = client.get_table(DatabaseName="test_db", Name=table)["Table"]
        assert [c["Type"] for c in stored["StorageDescriptor"]["Columns"]] == ["struct<x:bigint>", "bigint"]
        assert set((tmp_path / "_delta_log").glob("*.json")) == versions
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_glue_delta_nested_type_change_uses_resolved_field(spark, tmp_path, moto_endpoint):
    table = "resolved_type"
    name = f"test_db.{table}"
    alias = "test_db.other_registration"
    client = _glue_client(moto_endpoint)
    key = "spark.sql.caseSensitive"
    previous = spark.conf.get(key)
    try:
        spark.conf.set(key, "true")
        spark.sql(
            f"CREATE TABLE {name} (s STRUCT<i: INT, `\u0131`: STRING>) USING delta LOCATION '{tmp_path.as_uri()}' "
            "TBLPROPERTIES ('delta.enableTypeWidening'='true', 'delta.columnMapping.mode'='name')"
        )
        spark.sql(f"CREATE TABLE {alias} USING delta LOCATION '{tmp_path.as_uri()}'")
        spark.sql(f"ALTER TABLE {alias} DROP COLUMN s.`\u0131`")
        spark.conf.set(key, "false")
        # The spelling in the SQL still exists in this registration's stale
        # descriptor. Only i remains in the authoritative schema.
        for _ in range(2):
            spark.sql(f"ALTER TABLE {name} ALTER COLUMN s.`\u0131` TYPE BIGINT")
            assert spark.table(name).schema["s"].dataType.simpleString() == "struct<i:bigint>"
            stored = client.get_table(DatabaseName="test_db", Name=table)["Table"]
            assert stored["StorageDescriptor"]["Columns"][0]["Type"] == "struct<i:bigint,\u0131:string>"
    finally:
        spark.conf.set(key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {alias}")
        spark.sql(f"DROP TABLE IF EXISTS {name}")
