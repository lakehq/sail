# SPDX-License-Identifier: Apache-2.0

"""Tests for Spark Catalog API field names.

PySpark maps tableName from the server to name in the client Table namedtuple.
The camelCase fields (tableType, isTemporary) are passed through directly.
"""

import os
import shutil
import uuid
from pathlib import Path

import pytest
from pyspark.errors.exceptions.connect import IllegalArgumentException
from pyspark.sql.types import LongType, StructField, StructType

from pysail.testing.spark.utils.common import is_jvm_spark
from pysail.testing.spark.utils.sql import escape_sql_string_literal


@pytest.fixture(scope="module", autouse=True)
def setup_view(spark):
    """Create a temporary view for testing."""
    spark.sql("SELECT 1 AS col").createOrReplaceTempView("test_view")
    yield
    spark.catalog.dropTempView("test_view")


def test_list_tables_returns_name(spark):
    """listTables returns table with 'name' field (mapped from tableName)."""
    tables = spark.catalog.listTables()
    table_names = [t.name for t in tables]
    assert "test_view" in table_names


def test_list_tables_returns_table_type(spark):
    """listTables returns tableType in camelCase."""
    tables = spark.catalog.listTables()
    test_table = next(t for t in tables if t.name == "test_view")
    assert test_table.tableType == "TEMPORARY"


def test_list_tables_returns_is_temporary(spark):
    """listTables returns isTemporary in camelCase."""
    tables = spark.catalog.listTables()
    test_table = next(t for t in tables if t.name == "test_view")
    assert test_table.isTemporary is True


def test_show_tables_returns_spark_sql_shape(spark):
    """SHOW TABLES returns the Spark SQL 3-column output shape."""
    tables = spark.sql("SHOW TABLES")
    assert tables.columns == ["database", "tableName", "isTemporary"]

    test_table = next(row for row in tables.collect() if row.tableName == "test_view")
    assert test_table.isTemporary is True


def test_show_table_extended_returns_spark_sql_shape(spark):
    """SHOW TABLE EXTENDED returns the Spark SQL 4-column output shape."""
    tables = spark.sql("SHOW TABLE EXTENDED LIKE 'test_view'")
    assert tables.columns == ["database", "tableName", "isTemporary", "information"]

    test_table = next(row for row in tables.collect() if row.tableName == "test_view")
    assert test_table.isTemporary is True
    assert "Type: TEMPORARY" in test_table.information
    assert "Schema: root" in test_table.information
    assert " |-- col: int (nullable = " in test_table.information


@pytest.mark.parametrize(
    "sql",
    [
        "DESCRIBE TABLE EXTENDED test_view",
        "DESCRIBE EXTENDED test_view",
    ],
)
def test_describe_extended_accepts_long_and_short_forms(spark, sql):
    """DESCRIBE EXTENDED accepts both Spark table forms."""
    describe = spark.sql(sql)
    assert describe.columns == ["col_name", "data_type", "comment"]

    rows = describe.collect()
    column_row = next(row for row in rows if row.col_name == "col")
    assert column_row.data_type == "int"

    metadata_marker = next(row for row in rows if row.col_name == "# Detailed Table Information")
    assert metadata_marker.data_type == ""


@pytest.mark.integration
def test_persistent_table_defaults_to_managed(spark):
    """Persistent tables without an explicit location are managed."""
    table_name = "test_external_default"
    try:
        spark.sql(f"CREATE TABLE {table_name} (id INT) USING PARQUET")

        table = spark.catalog.getTable(table_name)
        assert table.tableType == "MANAGED"

        show_rows = spark.sql(f"SHOW TABLE EXTENDED LIKE '{table_name}'").collect()
        show_row = next(row for row in show_rows if row.tableName == table_name)
        assert "Type: MANAGED" in show_row.information

        describe_rows = spark.sql(f"DESCRIBE EXTENDED {table_name}").collect()
        type_row = next(row for row in describe_rows if row.col_name == "Type")
        assert type_row.data_type == "MANAGED"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.integration
def test_persistent_table_with_location_is_external(spark, tmp_path):
    """Persistent table created with LOCATION surfaces EXTERNAL type."""
    table_name = "test_external_with_location"
    location = str(tmp_path / table_name)
    Path(location).mkdir(parents=True, exist_ok=True)
    try:
        spark.sql(f"CREATE TABLE {table_name} (id INT) USING PARQUET LOCATION '{escape_sql_string_literal(location)}'")

        table = spark.catalog.getTable(table_name)
        assert table.tableType == "EXTERNAL"

        show_rows = spark.sql(f"SHOW TABLE EXTENDED LIKE '{table_name}'").collect()
        show_row = next(row for row in show_rows if row.tableName == table_name)
        assert "Type: EXTERNAL" in show_row.information

        describe_rows = spark.sql(f"DESCRIBE EXTENDED {table_name}").collect()
        type_row = next(row for row in describe_rows if row.col_name == "Type")
        assert type_row.data_type == "EXTERNAL"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.fixture(params=[False, True], ids=["managed", "external"])
def created_table(spark, tmp_path, request):
    name = f"create_table_{uuid.uuid4().hex}"
    schema = StructType([StructField("id", LongType())])
    external = request.param
    options = {"path": str(tmp_path / "data")} if external else {}
    try:
        result = spark.catalog.createTable(name, schema=schema, source="parquet", **options)
        yield name, schema, external, result
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
    assert not spark.catalog.tableExists(name)


# Ported from Spark 3 (3.5.9): pyspark/sql/catalog.py, Catalog.createTable doctest.
# Uses unique managed/external table names and deterministic cleanup.
def test_catalog_create_table(spark, created_table):
    name, schema, external, _ = created_table
    assert spark.table(name).schema == schema
    assert spark.table(name).collect() == []
    assert spark.catalog.getTable(name).tableType == ("EXTERNAL" if external else "MANAGED")


# Regression extending Spark 3 (3.5.9): pyspark/sql/catalog.py, Catalog.createTable doctest.
# Also verify that the returned DataFrame reads the created table.
@pytest.mark.xfail(
    not is_jvm_spark(),
    reason="Catalog.createTable returns an unqueryable catalog command relation instead of the created table",
    raises=IllegalArgumentException,
    strict=True,
)
def test_create_table_returns_readable_dataframe(created_table):
    _, schema, _, result = created_table
    assert result.schema == schema
    assert result.collect() == []


@pytest.mark.parametrize(("name", "argument"), [("cherrypick_snapshot", "1"), ("publish_changes", "'audit'")])
def test_system_table_rejects_snapshot_procedure(spark, name, argument):
    with pytest.raises(Exception, match="procedure target is not a table"):
        spark.sql(f"CALL system.system.{name}('system.session.options', {argument})").collect()


def test_drop_managed_table_deletes_directory(spark, tmp_path):
    db_name = f"drop_managed_db_{uuid.uuid4().hex}"
    db_dir = tmp_path / db_name
    db_dir.mkdir(parents=True, exist_ok=True)
    table_name = f"{db_name}.managed_tbl"
    table_dir = db_dir / "managed_tbl"
    try:
        spark.sql(f"CREATE DATABASE {db_name} LOCATION '{escape_sql_string_literal(str(db_dir))}'")
        spark.sql(f"CREATE TABLE {table_name} (id INT, p STRING) USING PARQUET PARTITIONED BY (p)")
        spark.createDataFrame([(1, "a"), (2, "b")], ["id", "p"]).write.insertInto(table_name)
        assert table_dir.exists()

        spark.sql(f"DROP TABLE {table_name}")
        assert not table_dir.exists()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        spark.sql(f"DROP DATABASE IF EXISTS {db_name} CASCADE")


def test_drop_external_table_preserves_directory(spark, tmp_path):
    table_name = f"drop_external_tbl_{uuid.uuid4().hex}"
    table_dir = tmp_path / table_name
    try:
        spark.sql(
            f"CREATE TABLE {table_name} (id INT) USING PARQUET LOCATION '{escape_sql_string_literal(str(table_dir))}'"
        )
        spark.createDataFrame([(1,)], ["id"]).write.insertInto(table_name)
        assert table_dir.exists()

        spark.sql(f"DROP TABLE {table_name}")
        assert table_dir.exists()
        assert any(table_dir.iterdir())
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("table_format", ["delta", "iceberg"])
def test_drop_lakehouse_managed_and_replaced_external_table(spark, tmp_path, table_format):
    db_name = f"drop_lh_db_{uuid.uuid4().hex}"
    db_dir = tmp_path / db_name
    db_dir.mkdir(parents=True, exist_ok=True)
    managed_tbl = f"{db_name}.managed_{table_format}"
    external_tbl = f"{db_name}.external_{table_format}"
    managed_dir = db_dir / f"managed_{table_format}"
    external_dir = tmp_path / f"external_{table_format}_{uuid.uuid4().hex}"
    try:
        spark.sql(f"CREATE DATABASE {db_name} LOCATION '{escape_sql_string_literal(str(db_dir))}'")
        spark.sql(f"CREATE TABLE {managed_tbl} (id INT) USING {table_format}")
        spark.createDataFrame([(1,)], ["id"]).write.insertInto(managed_tbl)
        assert managed_dir.exists()
        spark.sql(f"DROP TABLE {managed_tbl}")
        assert not managed_dir.exists()

        ext_loc = escape_sql_string_literal(str(external_dir))
        spark.sql(f"CREATE TABLE {external_tbl} (id INT) USING {table_format} LOCATION '{ext_loc}'")
        spark.createDataFrame([(1,)], ["id"]).write.insertInto(external_tbl)
        spark.sql(f"CREATE OR REPLACE TABLE {external_tbl} (id INT) USING {table_format} LOCATION '{ext_loc}'")
        spark.createDataFrame([(2,)], ["id"]).write.insertInto(external_tbl)
        spark.sql(f"DROP TABLE {external_tbl}")
        assert external_dir.exists()
        assert any(external_dir.iterdir())
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {managed_tbl}")
        spark.sql(f"DROP TABLE IF EXISTS {external_tbl}")
        spark.sql(f"DROP DATABASE IF EXISTS {db_name} CASCADE")


def test_drop_table_ctas_save_as_table_and_purge(spark, tmp_path):
    db_name = f"drop_modes_db_{uuid.uuid4().hex}"
    db_dir = tmp_path / db_name
    db_dir.mkdir(parents=True, exist_ok=True)
    ext_ctas_dir = tmp_path / f"ext_ctas_{uuid.uuid4().hex}"
    ext_save_dir = tmp_path / f"ext_save_{uuid.uuid4().hex}"
    ext_purge_dir = tmp_path / f"ext_purge_{uuid.uuid4().hex}"
    try:
        spark.sql(f"CREATE DATABASE {db_name} LOCATION '{escape_sql_string_literal(str(db_dir))}'")

        spark.sql(f"CREATE TABLE {db_name}.ctas_m USING PARQUET AS SELECT 1 AS id")
        assert (db_dir / "ctas_m").exists()
        spark.sql(f"DROP TABLE {db_name}.ctas_m")
        assert not (db_dir / "ctas_m").exists()

        spark.sql(
            f"CREATE TABLE {db_name}.ctas_e USING PARQUET "
            f"OPTIONS (path '{escape_sql_string_literal(str(ext_ctas_dir))}') AS SELECT 1 AS id"
        )
        assert ext_ctas_dir.exists()
        spark.sql(f"DROP TABLE {db_name}.ctas_e")
        assert ext_ctas_dir.exists()

        spark.createDataFrame([(1,)], ["id"]).write.format("parquet").saveAsTable(f"{db_name}.save_m")
        assert (db_dir / "save_m").exists()
        spark.sql(f"DROP TABLE {db_name}.save_m PURGE")
        assert not (db_dir / "save_m").exists()

        spark.createDataFrame([(1,)], ["id"]).write.format("parquet").option("path", str(ext_save_dir)).saveAsTable(
            f"{db_name}.save_e"
        )
        spark.createDataFrame([(2,)], ["id"]).write.mode("overwrite").format("parquet").option(
            "path", str(ext_save_dir)
        ).saveAsTable(f"{db_name}.save_e")
        spark.sql(f"DROP TABLE {db_name}.save_e PURGE")
        assert ext_save_dir.exists()

        spark.sql(
            f"CREATE TABLE {db_name}.purge_e (id INT) USING PARQUET "
            f"LOCATION '{escape_sql_string_literal(str(ext_purge_dir))}'"
        )
        spark.createDataFrame([(1,)], ["id"]).write.insertInto(f"{db_name}.purge_e")
        spark.sql(f"DROP TABLE {db_name}.purge_e PURGE")
        assert ext_purge_dir.exists()
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {db_name} CASCADE")


def test_drop_managed_table_after_set_location_and_rename_recreate(spark, tmp_path):
    # Upstream Spark DDLSuite: "SET LOCATION for managed table" + rename/recreate safety.
    db_name = f"drop_loc_db_{uuid.uuid4().hex}"
    db_dir = tmp_path / db_name
    db_dir.mkdir(parents=True, exist_ok=True)
    relocated_dir = tmp_path / f"relocated_{uuid.uuid4().hex}"
    relocated_dir.mkdir(parents=True, exist_ok=True)
    try:
        spark.sql(f"CREATE DATABASE {db_name} LOCATION '{escape_sql_string_literal(str(db_dir))}'")
        spark.sql(f"CREATE TABLE {db_name}.m (id INT) USING PARQUET")
        spark.createDataFrame([(1,)], ["id"]).write.insertInto(f"{db_name}.m")
        old_dir = db_dir / "m"
        assert old_dir.exists()

        spark.sql(f"ALTER TABLE {db_name}.m SET LOCATION '{escape_sql_string_literal(str(relocated_dir))}'")
        spark.createDataFrame([(2,)], ["id"]).write.insertInto(f"{db_name}.m")
        spark.sql(f"DROP TABLE {db_name}.m")
        assert old_dir.exists()
        assert not relocated_dir.exists()

        spark.sql(f"CREATE TABLE {db_name}.r (id INT) USING PARQUET")
        spark.createDataFrame([(10,)], ["id"]).write.insertInto(f"{db_name}.r")
        spark.sql(f"ALTER TABLE {db_name}.r RENAME TO {db_name}.u")
        spark.sql(f"CREATE TABLE {db_name}.r (id INT) USING PARQUET")
        spark.sql(f"DROP TABLE {db_name}.r")
        assert (db_dir / "r").exists()
        assert [row.id for row in spark.table(f"{db_name}.u").select("id").collect()] == [10]
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {db_name} CASCADE")


def test_drop_managed_table_does_not_delete_symlink_target(spark, tmp_path):
    db_name = f"drop_symlink_db_{uuid.uuid4().hex}"
    db_dir = tmp_path / db_name
    db_dir.mkdir(parents=True, exist_ok=True)
    external_target = tmp_path / f"external_target_{uuid.uuid4().hex}"
    external_target.mkdir(parents=True, exist_ok=True)
    sentinel = external_target / "precious.txt"
    sentinel.write_text("keep")
    try:
        spark.sql(f"CREATE DATABASE {db_name} LOCATION '{escape_sql_string_literal(str(db_dir))}'")
        spark.sql(f"CREATE TABLE {db_name}.t (id INT) USING PARQUET")
        table_path = db_dir / "t"
        if table_path.exists():
            shutil.rmtree(table_path)
        os.symlink(external_target, table_path)

        spark.sql(f"DROP TABLE {db_name}.t")
        assert external_target.exists()
        assert sentinel.exists()
        assert not table_path.is_symlink()
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {db_name} CASCADE")


def test_drop_managed_table_preserves_overlapping_ancestor_and_descendant_tables(spark, tmp_path):
    db_name = f"drop_overlap_db_{uuid.uuid4().hex}"
    db_dir = tmp_path / db_name
    db_dir.mkdir(parents=True, exist_ok=True)
    parent_dir = tmp_path / f"shared_parent_{uuid.uuid4().hex}"
    child_dir = parent_dir / "child_tbl"
    child_dir.mkdir(parents=True, exist_ok=True)
    outer_dir = tmp_path / f"outer_ext_{uuid.uuid4().hex}"
    outer_dir.mkdir(parents=True, exist_ok=True)
    try:
        spark.sql(f"CREATE DATABASE {db_name} LOCATION '{escape_sql_string_literal(str(db_dir))}'")

        # Ancestor managed table must not delete descendant external table.
        spark.sql(f"CREATE TABLE {db_name}.parent_t (id INT) USING PARQUET")
        spark.sql(f"ALTER TABLE {db_name}.parent_t SET LOCATION '{escape_sql_string_literal(str(parent_dir))}'")
        spark.sql(
            f"CREATE TABLE {db_name}.child_t (id INT) USING PARQUET "
            f"LOCATION '{escape_sql_string_literal(str(child_dir))}'"
        )
        spark.createDataFrame([(42,)], ["id"]).write.insertInto(f"{db_name}.child_t")
        spark.sql(f"DROP TABLE {db_name}.parent_t")
        assert child_dir.exists()
        assert [row.id for row in spark.table(f"{db_name}.child_t").select("id").collect()] == [42]

        # Descendant managed table must not delete a partition directory of an outer table.
        spark.sql(
            f"CREATE TABLE {db_name}.outer_t (id INT, p INT) USING PARQUET PARTITIONED BY (p) "
            f"LOCATION '{escape_sql_string_literal(str(outer_dir))}'"
        )
        spark.createDataFrame([(1, 1), (2, 2)], ["id", "p"]).write.insertInto(f"{db_name}.outer_t")
        inner_part = outer_dir / "p=1"
        spark.sql(f"CREATE TABLE {db_name}.inner_t (id INT) USING PARQUET")
        spark.sql(f"ALTER TABLE {db_name}.inner_t SET LOCATION '{escape_sql_string_literal(str(inner_part))}'")
        spark.sql(f"DROP TABLE {db_name}.inner_t")
        assert inner_part.exists()
        assert sorted(row.id for row in spark.table(f"{db_name}.outer_t").select("id").collect()) == [1, 2]
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {db_name} CASCADE")


def test_drop_table_resolves_temp_view_before_managed_table(spark, tmp_path):
    # Upstream Spark DropTableSuiteBase: SPARK-33174.
    db_name = f"drop_shadow_db_{uuid.uuid4().hex}"
    db_dir = tmp_path / db_name
    db_dir.mkdir(parents=True, exist_ok=True)
    table_dir = db_dir / "shadowed"
    try:
        spark.sql(f"CREATE DATABASE {db_name} LOCATION '{escape_sql_string_literal(str(db_dir))}'")
        spark.sql(f"CREATE TABLE {db_name}.shadowed (id INT) USING PARQUET")
        spark.createDataFrame([(7,)], ["id"]).write.insertInto(f"{db_name}.shadowed")
        spark.sql(f"USE {db_name}")
        spark.sql("CREATE TEMPORARY VIEW shadowed AS SELECT 99 AS id")
        spark.sql("DROP TABLE shadowed")
        assert table_dir.exists()
        assert [row.id for row in spark.table(f"{db_name}.shadowed").select("id").collect()] == [7]
    finally:
        spark.sql("USE default")
        spark.sql("DROP VIEW IF EXISTS shadowed")
        spark.sql(f"DROP DATABASE IF EXISTS {db_name} CASCADE")


def test_drop_managed_table_at_regular_file_location(spark, tmp_path):
    db_name = f"drop_file_db_{uuid.uuid4().hex}"
    db_dir = tmp_path / db_name
    db_dir.mkdir(parents=True, exist_ok=True)
    single_file = tmp_path / f"single_{uuid.uuid4().hex}.parquet"
    single_file.write_bytes(b"placeholder")
    try:
        spark.sql(f"CREATE DATABASE {db_name} LOCATION '{escape_sql_string_literal(str(db_dir))}'")
        spark.sql(f"CREATE TABLE {db_name}.f (id INT) USING PARQUET")
        spark.sql(f"ALTER TABLE {db_name}.f SET LOCATION '{escape_sql_string_literal(str(single_file))}'")
        spark.sql(f"DROP TABLE {db_name}.f")
        assert not spark.catalog.tableExists(f"{db_name}.f")
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {db_name} CASCADE")
