# SPDX-License-Identifier: Apache-2.0

"""DDL on managed Delta and external lakehouse registrations in Unity."""

import json

import pytest

from pysail.testing._dev.spark.ddl import exercise_lakehouse_alter
from pysail.tests._dev.spark.catalog.unity.conftest import (
    _location_to_path,
    _table_location,
    _unique_database,
    _unity_delta_commit_info,
    _unity_table_info,
)


def test_unity_managed_delta_ddl(spark, unity_rest_url):
    database = _unique_database("managed_ddl")
    table = f"{database}.t"
    spark.sql(f"CREATE SCHEMA {database}")
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, value STRING, part STRING) USING delta PARTITIONED BY (part) "
            "TBLPROPERTIES ('delta.enableTypeWidening'='true')"
        )
        exercise_lakehouse_alter(spark, table)
        info = _unity_table_info(unity_rest_url, table)
        assert next(c["type_name"] for c in info["columns"] if c["name"] == "id") == "LONG"
        assert "custom" not in info["properties"]
        # Hide the last published commit: ALTER must read the ratified catalog state.
        location = _location_to_path(_table_location(spark, table))
        published = sorted((location / "_delta_log").glob("[0-9]*.json"))[-1]
        version = int(published.stem)
        assert _unity_delta_commit_info(unity_rest_url, table, version)
        published.unlink()
        assert [tuple(r) for r in spark.sql(f"SHOW TBLPROPERTIES {table} ('delta.enableTypeWidening')").collect()] == [
            ("delta.enableTypeWidening", "true")
        ]
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('after-unpublished'='true')")
        assert _unity_delta_commit_info(unity_rest_url, table, version + 1)
        info = _unity_table_info(unity_rest_url, table)
        assert info["properties"]["after-unpublished"] == "true"
        assert [tuple(r) for r in spark.sql(f"SHOW TBLPROPERTIES {table} ('after-unpublished')").collect()] == [
            ("after-unpublished", "true")
        ]
        assert spark.table(table).count() == 3
        with pytest.raises(Exception, match="coordination properties"):
            spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES ('io.unitycatalog.tableId')")
        assert json.loads(next(c["type_json"] for c in info["columns"] if c["name"] == "id"))["type"] == "long"
    finally:
        spark.sql(f"DROP SCHEMA {database} CASCADE")


@pytest.mark.parametrize("fmt", ["delta"])
def test_unity_external_lakehouse_ddl(spark, unity_storage_root, fmt):
    database = _unique_database(f"external_ddl_{fmt}")
    table = f"{database}.t"
    location = (unity_storage_root / database).as_uri()
    properties = "'format-version'='3'" if fmt == "iceberg" else "'delta.enableTypeWidening'='true'"
    spark.sql(f"CREATE SCHEMA {database}")
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, value STRING, part STRING) USING {fmt} "
            f"PARTITIONED BY (part) LOCATION '{location}' TBLPROPERTIES ({properties})"
        )
        exercise_lakehouse_alter(spark, table)
        spark.sql(f"DROP TABLE {table}")
        spark.sql(f"CREATE TABLE {table} USING {fmt} LOCATION '{location}'")
        assert spark.table(table).count() == 3
        assert spark.table(table).schema["id"].dataType.simpleString() == "bigint"
    finally:
        spark.sql(f"DROP SCHEMA {database} CASCADE")


def test_unity_native_iceberg_create_rejected_before_storage(spark, unity_storage_root):
    database = _unique_database("unsupported_iceberg_ddl")
    location = unity_storage_root / database
    spark.sql(f"CREATE SCHEMA {database}")
    try:
        with pytest.raises(Exception, match="Iceberg REST"):
            spark.sql(f"CREATE TABLE {database}.t (id INT) USING iceberg LOCATION '{location.as_uri()}'")
        assert not location.exists()
    finally:
        spark.sql(f"DROP SCHEMA {database} CASCADE")


def test_iceberg_stats_on_unity_delta(spark, unity_rest_url):
    database = "stats_catalog"
    table = f"{database}.items"
    spark.sql(f"CREATE SCHEMA {database}")
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
        before = _unity_table_info(unity_rest_url, table)
        for procedure in ("compute_table_stats", "compute_partition_stats"):
            with pytest.raises(Exception, match=r"(?i)(iceberg|procedure|format)"):
                spark.sql(f"CALL system.{procedure}('{table}')").collect()
        assert _unity_table_info(unity_rest_url, table) == before
    finally:
        spark.sql(f"DROP SCHEMA IF EXISTS {database} CASCADE")


def test_snapshot_procedures_reject_delta_table(spark, unity_rest_url):
    database = "unity_snapshot_procedures"
    table = f"{database}.items"
    spark.sql(f"CREATE SCHEMA {database}")
    try:
        spark.sql(f"CREATE TABLE {table} (id BIGINT) USING delta")
        before = _unity_table_info(unity_rest_url, table)
        for name, argument in [("cherrypick_snapshot", "1"), ("publish_changes", "'audit'")]:
            with pytest.raises(Exception, match=r"cannot target table.*format 'delta'"):
                spark.sql(f"CALL system.{name}('{table}', {argument})").collect()
        assert _unity_table_info(unity_rest_url, table) == before
    finally:
        spark.sql(f"DROP SCHEMA {database} CASCADE")
