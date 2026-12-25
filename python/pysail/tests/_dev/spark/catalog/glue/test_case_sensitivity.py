# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Case-insensitive and case-sensitive resolution on AWS Glue catalogs."""

from __future__ import annotations

import boto3
import pytest
from pyspark.errors.exceptions.connect import AnalysisException

from pysail.testing.spark.session import spark_connect_server, spark_session_factory


def test_glue_case_insensitive_and_sensitive_resolution(spark, tmp_path):
    db = "glue_cs_db"
    loc = (tmp_path / "orders").as_uri()
    try:
        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql(f"CREATE DATABASE {db}")
        spark.sql(f"CREATE TABLE {db}.orders (id INT) USING parquet LOCATION '{loc}'")
        spark.sql(f"INSERT INTO {db}.orders VALUES (42)")

        # Case-insensitive reads, metadata checks, and DML
        assert spark.catalog.databaseExists(db.upper())
        assert spark.catalog.tableExists(f"{db.upper()}.ORDERS")
        assert spark.sql(f"SELECT id FROM {db.upper()}.ORDERS").collect() == [(42,)]
        assert spark.sql(f"DESCRIBE {db.upper()}.ORDERS").collect()

        spark.sql(f"INSERT INTO {db.upper()}.ORDERS VALUES (43)")
        rows = spark.sql(f"SELECT id FROM {db}.orders ORDER BY id").collect()
        assert [r.id for r in rows] == [42, 43]

        # Toggle to caseSensitive=true: uppercase lookup must fail, exact case succeeds
        spark.conf.set("spark.sql.caseSensitive", "true")
        assert not spark.catalog.databaseExists(db.upper())
        assert not spark.catalog.tableExists(f"{db.upper()}.ORDERS")
        with pytest.raises(AnalysisException):
            spark.sql(f"SELECT id FROM {db.upper()}.ORDERS").collect()
        assert [r.id for r in spark.sql(f"SELECT id FROM {db}.orders ORDER BY id").collect()] == [42, 43]

        # Toggle back to false and drop using uppercase
        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql(f"DROP TABLE {db.upper()}.ORDERS")
        assert not spark.catalog.tableExists(f"{db}.orders")
        spark.sql(f"DROP DATABASE {db.upper()}")
        assert not spark.catalog.databaseExists(db)
    finally:
        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql(f"DROP TABLE IF EXISTS {db}.orders")
        spark.sql(f"DROP DATABASE IF EXISTS {db}")


def test_glue_case_insensitive_iceberg_create_and_partitioned_tables(spark, tmp_path):
    db = "glue_cs_ice_part_db"
    ice_loc = (tmp_path / "ice_tbl").as_uri()
    part_ctas_loc = (tmp_path / "part_ctas").as_uri()
    part_src_loc = (tmp_path / "part_src").as_uri()
    ice_wild_loc = (tmp_path / "ice_wild").as_uri()
    ice_filt_loc = (tmp_path / "ice_filt").as_uri()
    try:
        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql(f"CREATE DATABASE {db}")

        # Non-CTAS Iceberg CREATE TABLE + IF NOT EXISTS into case-mismatched Glue database
        spark.sql(f"CREATE TABLE {db.upper()}.ice_tbl (id INT) USING iceberg LOCATION '{ice_loc}'")
        spark.sql(f"CREATE TABLE IF NOT EXISTS {db.upper()}.ICE_TBL (id INT) USING iceberg LOCATION '{ice_loc}'")
        spark.sql(f"INSERT INTO {db.upper()}.ICE_TBL VALUES (1), (2)")
        assert [r.id for r in spark.sql(f"SELECT id FROM {db}.ice_tbl ORDER BY id").collect()] == [1, 2]

        # Partitioned Parquet CTAS + INSERT OVERWRITE (drops old partition 'a' and adds 'b')
        spark.sql(
            f"CREATE TABLE {db.upper()}.part_ctas USING parquet PARTITIONED BY (p) "
            f"LOCATION '{part_ctas_loc}' AS SELECT 1 AS id, 'a' AS p"
        )
        assert [(r.id, r.p) for r in spark.sql(f"SELECT id, p FROM {db}.part_ctas").collect()] == [(1, "a")]
        spark.sql(f"INSERT OVERWRITE {db.upper()}.PART_CTAS VALUES (2, 'b')")
        assert [(r.id, r.p) for r in spark.sql(f"SELECT id, p FROM {db}.part_ctas").collect()] == [(2, "b")]

        # Glue partitioned source table imported via add_files (both wildcard and exact partition_filter)
        spark.sql(
            f"CREATE TABLE {db}.part_src (id INT, p STRING) USING parquet PARTITIONED BY (p) LOCATION '{part_src_loc}'"
        )
        spark.sql(f"INSERT INTO {db}.part_src VALUES (1, 'a'), (2, 'b')")

        spark.sql(
            f"CREATE TABLE {db}.ice_wild (id INT, p STRING) USING iceberg PARTITIONED BY (p) LOCATION '{ice_wild_loc}'"
        )
        spark.sql(
            f"CALL sail.system.add_files(table => '{db}.ice_wild', source_table => '{db.upper()}.PART_SRC')"
        ).collect()
        assert [(r.id, r.p) for r in spark.sql(f"SELECT id, p FROM {db}.ice_wild ORDER BY id").collect()] == [
            (1, "a"),
            (2, "b"),
        ]

        spark.sql(
            f"CREATE TABLE {db}.ice_filt (id INT, p STRING) USING iceberg PARTITIONED BY (p) LOCATION '{ice_filt_loc}'"
        )
        spark.sql(
            f"CALL sail.system.add_files("
            f"table => '{db}.ice_filt', "
            f"source_table => '{db.upper()}.PART_SRC', "
            f"partition_filter => map('p', 'b'))"
        ).collect()
        assert [(r.id, r.p) for r in spark.sql(f"SELECT id, p FROM {db}.ice_filt ORDER BY id").collect()] == [
            (2, "b"),
        ]
    finally:
        spark.conf.set("spark.sql.caseSensitive", "false")
        for tbl in ("ice_tbl", "part_ctas", "part_src", "ice_wild", "ice_filt"):
            spark.sql(f"DROP TABLE IF EXISTS {db}.{tbl}")
        spark.sql(f"DROP DATABASE IF EXISTS {db}")


def test_unified_planner_respects_catalog_case_sensitivity(spark, tmp_path):
    # The unified planner can query an existing catalog table but does not support CREATE TABLE.
    table = "test_db.unified_orders"
    spark.sql(f"CREATE TABLE {table} (id INT) USING parquet LOCATION '{tmp_path.as_uri()}'")
    try:
        spark.sql(f"INSERT INTO {table} VALUES (42)")
        with (
            spark_connect_server(envs={"SAIL_PLANNER": "unified"}) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            reader = sessions.create()
            reader.conf.set("spark.sql.caseSensitive", "true")
            assert reader.table(table).collect() == [(42,)]
            with pytest.raises(AnalysisException, match="TABLE_OR_VIEW_NOT_FOUND"):
                reader.table(table.upper()).collect()
            reader.conf.unset("spark.sql.caseSensitive")
            assert reader.sql(f"SELECT id FROM {table.upper()}").collect() == [(42,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_glue_view_preserves_dependency_in_case_sensitive_catalog(moto_endpoint):
    config = (
        '[{name="mem", type="memory", initial_database=["default"]},'
        f'{{name="glue", type="glue", catalog_id="123456789012", region="us-east-1", endpoint_url="{moto_endpoint}"}}]'
    )
    envs = {
        "SAIL_CATALOG__LIST": config,
        "SAIL_CATALOG__DEFAULT_CATALOG": "mem",
        "AWS_ACCESS_KEY_ID": "testing",
        "AWS_SECRET_ACCESS_KEY": "testing",
    }
    with spark_connect_server(envs=envs) as server, spark_session_factory(server.remote) as sessions:
        spark = sessions.create()
        spark.sql("CREATE DATABASE glue.cs_bindings")
        try:
            spark.conf.set("spark.sql.caseSensitive", "true")
            spark.sql("CREATE VIEW mem.default.Source AS SELECT 11 AS id")
            spark.sql("CREATE VIEW mem.default.source AS SELECT 22 AS id")
            spark.sql("CREATE VIEW glue.cs_bindings.bound_v AS SELECT * FROM mem.default.Source")
            assert spark.table("glue.cs_bindings.bound_v").collect() == [(11,)]
            spark.sql("DROP VIEW mem.default.Source")
            spark.conf.set("spark.sql.caseSensitive", "false")
            with pytest.raises(AnalysisException, match="TABLE_OR_VIEW_NOT_FOUND"):
                spark.table("glue.cs_bindings.bound_v").collect()
            assert spark.table("mem.default.source").collect() == [(22,)]
        finally:
            spark.sql("DROP DATABASE IF EXISTS glue.cs_bindings CASCADE")


def test_glue_name_lookup_is_independent_of_other_view_definitions(spark, moto_endpoint, tmp_path):
    db = "glue_name_lookup"
    client = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)
    spark.sql(f"CREATE DATABASE {db}")
    try:
        client.create_table(
            DatabaseName=db,
            TableInput={
                "Name": "external_view",
                "TableType": "VIRTUAL_VIEW",
                "ViewExpandedText": "SELECT 11 AS id",
                "StorageDescriptor": {"Columns": [{"Name": "id", "Type": "int"}]},
            },
        )
        spark.sql(f"CREATE TABLE {db}.orders USING parquet LOCATION '{tmp_path.as_uri()}' AS SELECT 42 AS id")
        spark.sql(f"CREATE VIEW {db}.recent AS SELECT * FROM {db.upper()}.ORDERS")
        assert spark.table(f"{db}.RECENT").collect() == [(42,)]
        with pytest.raises(AnalysisException, match="View has no definition"):
            spark.table(f"{db}.EXTERNAL_VIEW").collect()
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
