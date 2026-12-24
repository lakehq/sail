# SPDX-License-Identifier: Apache-2.0

"""DDL on managed Delta and external lakehouse registrations in Unity."""

import json

import pytest

from pysail.testing._dev.spark.ddl import exercise_lakehouse_alter
from pysail.testing.spark.session import spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.catalog.unity.conftest import (
    _assert_published_unity_commit,
    _delta_api_table,
    _location_to_path,
    _rows,
    _table_location,
    _unique_database,
    _unity_delta_commit_info,
    _unity_table_info,
)
from pysail.tests._dev.spark.delta.utils import _effective, _tree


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


@pytest.mark.parametrize("kind", ["MANAGED", "EXTERNAL"])
def test_unity_show_delta_partitions(spark, remote, unity_rest_url, unity_storage_root, database, kind):
    table = f"{database}.partitions"
    location = ""
    if kind == "EXTERNAL":
        location = f"LOCATION '{escape_sql_string_literal(str(unity_storage_root / database / 'partitions'))}'"
    spark.sql(f"CREATE TABLE {table} (id INT, p INT, k STRING) USING delta PARTITIONED BY (p, k) {location}")
    spark.sql(f"INSERT INTO {table} VALUES (1,1,'a/b'), (2,2,NULL)")  # noqa: S608
    spark.sql(f"INSERT INTO {table} VALUES (3,1,'a/b'), (4,3,'x')")  # noqa: S608
    info = _unity_table_info(unity_rest_url, table)
    assert info["table_type"] == kind
    path = _location_to_path(info["storage_location"])
    if kind == "MANAGED":
        # The ratified commit is available through the catalog before JSON publication.
        _assert_published_unity_commit(unity_rest_url, table, path, 2)
        (path / "_delta_log" / f"{2:020}.json").unlink()
    with spark_session_factory(remote) as sessions:
        fresh = sessions.create()
        result = fresh.sql(f"SHOW PARTITIONS {table}")
        assert result.schema.simpleString() == "struct<p:int,k:string>"
        assert result.orderBy("p").collect() == [(1, "a/b"), (2, None), (3, "x")]
        assert _rows(fresh, f"SHOW PARTITIONS {table} PARTITION (k=NULL)") == [(2, None)]
        assert _rows(fresh, f"SHOW PARTITIONS {table} PARTITION (p=3)") == [(3, "x")]


def test_unity_managed_delta_replace_omitted_comments(spark, unity_rest_url, unity_uses_delta_api, database):
    table = f"{database}.orders"
    spark.sql(f"CREATE TABLE {table} (id INT COMMENT 'identifier', p INT) USING delta COMMENT 'orders'")
    spark.sql(f"INSERT INTO {table} VALUES (1,2)")  # noqa: S608
    info = _unity_table_info(unity_rest_url, table)
    path = _location_to_path(info["storage_location"])
    before = _tree(path)
    replace = f"CREATE OR REPLACE TABLE {table} (id BIGINT, p INT) USING delta"
    with pytest.raises(Exception, match="DELTA_NON_BOOLEAN_CHECK_CONSTRAINT"):
        spark.sql(f"{replace} TBLPROPERTIES ('delta.constraints.c'='id+1')").collect()
    with pytest.raises(Exception, match="DELTA_CANNOT_MODIFY_TABLE_PROPERTY"):
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.inCommitTimestampEnablementVersion'='9')").collect()
    assert _tree(path) == before
    assert _unity_table_info(unity_rest_url, table) == info
    assert spark.table(table).collect() == [(1, 2)]

    spark.sql(replace)
    _assert_published_unity_commit(unity_rest_url, table, path, 2)
    metadata = _effective(path, "metaData")
    assert metadata["description"] == "orders"
    assert json.loads(metadata["schemaString"])["fields"][0]["metadata"]["comment"] == "identifier"
    assert spark.table(table).collect() == []
    replaced = _unity_table_info(unity_rest_url, table)
    assert replaced["table_id"] == info["table_id"]
    if unity_uses_delta_api:
        assert replaced["comment"] == "orders"
        state = _delta_api_table(unity_rest_url, table)
        assert state["latest-table-version"] == 2
        assert state["metadata"]["columns"]["fields"][0]["metadata"]["comment"] == "identifier"


def test_unity_managed_delta_cdf_partition_changes(spark, unity_rest_url, database):
    table = f"{database}.changes"
    for column in ["a", "b", "a"]:
        spark.sql(
            f"CREATE OR REPLACE TABLE {table} (a INT, b INT) USING delta PARTITIONED BY ({column}) "
            "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
        )
    path = _location_to_path(_unity_table_info(unity_rest_url, table)["storage_location"])
    _assert_published_unity_commit(unity_rest_url, table, path, 2)
    with pytest.raises(Exception, match="incompatible partition schema at version 1"):
        spark.sql(f"SELECT * FROM table_changes('{table}', 0, 2)").collect()  # noqa: S608
    assert _rows(spark, f"SELECT * FROM table_changes('{table}', 2, 2)") == []  # noqa: S608

    # Start exactly at the replacement commit. Its inferred deletes still
    # depend on the previous version's partition layout in the managed log.
    spark.sql(f"INSERT INTO {table} VALUES (22, 33)")  # noqa: S608
    spark.sql(
        f"CREATE OR REPLACE TABLE {table} (a INT, b INT) USING delta PARTITIONED BY (b) "
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    _assert_published_unity_commit(unity_rest_url, table, path, 4)
    with pytest.raises(Exception, match="incompatible partition schema at version 3"):
        spark.sql(f"SELECT * FROM table_changes('{table}', 4, 4)").collect()  # noqa: S608
    assert spark.table(table).collect() == []


def test_unity_external_delta_register_nested_order(spark, unity_rest_url, unity_storage_root, database):
    table = f"{database}.ordered"
    path = unity_storage_root / database / "ordered"
    location = escape_sql_string_literal(str(path))
    schema = "id INT, s STRUCT<a:INT,b:INT>"
    spark.createDataFrame([(1, (2, 3))], schema).write.format("delta").save(str(path))
    before = _tree(path)
    with pytest.raises(Exception, match="DELTA_CREATE_TABLE_SCHEME_MISMATCH"):
        spark.sql(f"CREATE TABLE {table} (id INT, s STRUCT<b:INT,a:INT>) USING delta LOCATION '{location}'").collect()
    assert not spark.catalog.tableExists(table)
    assert _tree(path) == before
    spark.sql(f"CREATE TABLE {table} ({schema}) USING delta LOCATION '{location}'")
    assert _unity_table_info(unity_rest_url, table)["table_type"] == "EXTERNAL"
    assert spark.table(table).collect() == [(1, (2, 3))]


def test_unity_managed_delta_drop_clustered_struct(spark, unity_rest_url, database):
    table = f"{database}.clustered"
    spark.sql(
        f"CREATE TABLE {table} (id INT, s STRUCT<a:INT,b:INT>) USING delta CLUSTER BY (s.a) "
        "TBLPROPERTIES ('delta.columnMapping.mode'='name')"
    )
    info = _unity_table_info(unity_rest_url, table)
    path = _location_to_path(info["storage_location"])
    before = _tree(path)
    with pytest.raises(Exception, match=r"DELTA_UNSUPPORTED_DROP_CLUSTERING_COLUMN.*s\.a"):
        spark.sql(f"ALTER TABLE {table} DROP COLUMNS (s)").collect()
    assert _tree(path) == before
    assert _unity_table_info(unity_rest_url, table) == info
    spark.sql(f"ALTER TABLE {table} CLUSTER BY NONE")
    spark.sql(f"ALTER TABLE {table} DROP COLUMNS (s)")
    assert spark.table(table).columns == ["id"]
    assert [col["name"] for col in _unity_table_info(unity_rest_url, table)["columns"]] == ["id"]
