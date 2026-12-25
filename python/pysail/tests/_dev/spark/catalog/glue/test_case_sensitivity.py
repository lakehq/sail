# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Case-insensitive and case-sensitive resolution on AWS Glue catalogs."""

from __future__ import annotations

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
