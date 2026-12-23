# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

import pytest
from pyspark.errors.exceptions.connect import AnalysisException, IllegalArgumentException


@pytest.fixture(autouse=True)
def reset_case_sensitive(spark):
    spark.conf.set("spark.sql.caseSensitive", "false")
    spark.sql("USE CATALOG sail")
    spark.sql("USE DATABASE default")
    yield
    spark.conf.set("spark.sql.caseSensitive", "false")
    spark.sql("USE CATALOG sail")
    spark.sql("USE DATABASE default")


def test_database_case_insensitive_and_sensitive_resolution(spark):
    try:
        spark.sql("CREATE DATABASE cs_mixed_db")
        # Duplicate case variant is rejected when caseSensitive=false
        with pytest.raises(AnalysisException):
            spark.sql("CREATE DATABASE CS_MIXED_DB").collect()
        # IF NOT EXISTS succeeds without creating a second database
        spark.sql("CREATE DATABASE IF NOT EXISTS CS_MIXED_DB")

        assert spark.catalog.databaseExists("CS_MIXED_DB")
        assert spark.catalog.databaseExists("Cs_Mixed_Db")

        spark.sql("USE CS_MIXED_DB")
        assert spark.sql("SELECT current_database()").collect()[0][0] == "cs_mixed_db"

        desc = spark.sql("DESCRIBE DATABASE CS_MIXED_DB").collect()
        assert any("cs_mixed_db" in str(r[1]) for r in desc)

        # Toggle to caseSensitive=true: uppercase no longer matches
        spark.conf.set("spark.sql.caseSensitive", "true")
        assert not spark.catalog.databaseExists("CS_MIXED_DB")
        assert spark.catalog.databaseExists("cs_mixed_db")
        with pytest.raises(AnalysisException):
            spark.sql("USE CS_MIXED_DB").collect()

        # Toggle back to false via SQL RESET and drop using uppercase
        spark.sql("RESET spark.sql.caseSensitive")
        spark.sql("USE default")
        spark.sql("DROP DATABASE CS_MIXED_DB")
        assert not spark.catalog.databaseExists("cs_mixed_db")
    finally:
        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql("USE default")
        spark.sql("DROP DATABASE IF EXISTS cs_mixed_db CASCADE")


@pytest.mark.parametrize("fmt", ["parquet", "delta", "iceberg"])
def test_table_case_insensitive_lifecycle(spark, tmp_path, fmt):
    db = f"cs_tbl_db_{fmt}"
    loc1 = str(tmp_path / f"{fmt}_orders")
    try:
        spark.sql(f"CREATE DATABASE {db}")
        spark.sql(f"CREATE TABLE {db}.orders (id INT, name STRING) USING {fmt} LOCATION '{loc1}'")

        # Case-insensitive CREATE conflict & IF NOT EXISTS
        with pytest.raises(AnalysisException):
            spark.sql(f"CREATE TABLE {db.upper()}.ORDERS (id INT) USING {fmt}").collect()
        spark.sql(f"CREATE TABLE IF NOT EXISTS {db.upper()}.ORDERS (id INT) USING {fmt}")

        # Case-insensitive INSERT, SELECT, DESCRIBE, SHOW TABLES, spark.catalog APIs
        spark.sql(f"INSERT INTO {db.upper()}.ORDERS VALUES (1, 'alice'), (2, 'bob')")
        rows = spark.sql(f"SELECT id, name FROM {db.upper()}.Orders ORDER BY id").collect()
        assert [(r[0], r[1]) for r in rows] == [(1, "alice"), (2, "bob")]

        assert spark.catalog.tableExists(f"{db.upper()}.ORDERS")
        tbl = spark.catalog.getTable(f"{db.upper()}.ORDERS")
        assert tbl.name == "orders"

        desc = spark.sql(f"DESCRIBE TABLE {db.upper()}.ORDERS").collect()
        assert any(r[0] == "id" for r in desc)

        if fmt in ("delta", "iceberg"):
            spark.sql(f"UPDATE {db.upper()}.ORDERS SET name = 'bob2' WHERE id = 2")
            spark.sql(f"DELETE FROM {db.upper()}.ORDERS WHERE id = 1")
            spark.sql(f"ALTER TABLE {db.upper()}.ORDERS ADD COLUMNS (note STRING)")
            spark.sql(f"INSERT INTO {db.upper()}.ORDERS VALUES (3, 'carol', 'ok')")
            rows = spark.sql(f"SELECT id, name, note FROM {db}.orders ORDER BY id").collect()
            assert [(r[0], r[1], r[2]) for r in rows] == [(2, "bob2", None), (3, "carol", "ok")]

        # Toggle to caseSensitive=true: uppercase lookup fails, exact case succeeds
        spark.conf.set("spark.sql.caseSensitive", "true")
        assert not spark.catalog.tableExists(f"{db.upper()}.ORDERS")
        with pytest.raises(AnalysisException):
            spark.sql(f"SELECT * FROM {db.upper()}.ORDERS").collect()
        assert spark.sql(f"SELECT COUNT(*) FROM {db}.orders").collect()[0][0] == 2

        # Toggle back to false: case-insensitive RENAME and DROP
        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql(f"ALTER TABLE {db.upper()}.ORDERS RENAME TO orders_renamed")
        assert spark.sql(f"SELECT COUNT(*) FROM {db.upper()}.ORDERS_RENAMED").collect()[0][0] == 2

        spark.sql(f"DROP TABLE {db.upper()}.ORDERS_RENAMED")
        assert not spark.catalog.tableExists(f"{db}.orders_renamed")
        spark.sql(f"DROP TABLE IF EXISTS {db.upper()}.ORDERS_RENAMED")
    finally:
        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


def test_views_and_global_temp_case_sensitivity(spark):
    db = "cs_view_db"
    try:
        spark.sql(f"CREATE DATABASE {db}")
        spark.sql(f"CREATE VIEW {db}.my_view AS SELECT 1 AS v")
        assert spark.sql(f"SELECT v FROM {db.upper()}.MY_VIEW").collect()[0][0] == 1

        spark.sql("CREATE TEMP VIEW my_temp_view AS SELECT 2 AS v")
        assert spark.sql("SELECT v FROM MY_TEMP_VIEW").collect()[0][0] == 2

        spark.sql("CREATE GLOBAL TEMP VIEW my_global_view AS SELECT 3 AS v")
        assert spark.sql("SELECT v FROM GLOBAL_TEMP.MY_GLOBAL_VIEW").collect()[0][0] == 3

        spark.conf.set("spark.sql.caseSensitive", "true")
        with pytest.raises(AnalysisException):
            spark.sql(f"SELECT v FROM {db.upper()}.MY_VIEW").collect()
        with pytest.raises(AnalysisException):
            spark.sql("SELECT v FROM MY_TEMP_VIEW").collect()
        # `global_temp` namespace itself stays case-insensitive even under caseSensitive=true
        assert spark.sql("SELECT v FROM GLOBAL_TEMP.my_global_view").collect()[0][0] == 3
        with pytest.raises(AnalysisException):
            spark.sql("SELECT v FROM GLOBAL_TEMP.MY_GLOBAL_VIEW").collect()

        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql(f"DROP VIEW {db.upper()}.MY_VIEW")
        spark.sql("DROP VIEW MY_TEMP_VIEW")
        spark.sql("DROP VIEW GLOBAL_TEMP.MY_GLOBAL_VIEW")
    finally:
        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql("DROP VIEW IF EXISTS my_temp_view")
        spark.sql("DROP VIEW IF EXISTS global_temp.my_global_view")
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


def test_case_insensitive_ambiguity_and_exact_tie_break(spark, tmp_path):
    db = "cs_ambig_db"
    try:
        spark.sql(f"CREATE DATABASE {db}")
        # Create two case-distinct tables while caseSensitive=true
        spark.conf.set("spark.sql.caseSensitive", "true")
        spark.sql(f"CREATE TABLE {db}.Foo USING parquet LOCATION '{tmp_path}/foo1' AS SELECT 1 AS v")
        spark.sql(f"CREATE TABLE {db}.FOO USING parquet LOCATION '{tmp_path}/foo2' AS SELECT 2 AS v")

        spark.conf.set("spark.sql.caseSensitive", "false")
        # Exact spellings still resolve unambiguously
        assert spark.sql(f"SELECT v FROM {db}.Foo").collect()[0][0] == 1
        assert spark.sql(f"SELECT v FROM {db}.FOO").collect()[0][0] == 2
        # A third casing that matches both is reported as ambiguous
        with pytest.raises((AnalysisException, IllegalArgumentException), match=r"(?i)ambiguous"):
            spark.sql(f"SELECT v FROM {db}.foo").collect()
    finally:
        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
