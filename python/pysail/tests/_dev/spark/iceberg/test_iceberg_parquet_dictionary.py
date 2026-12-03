# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

from __future__ import annotations

import uuid
from contextlib import contextmanager

import pyarrow as pa
import pytest
from pyiceberg.schema import Schema
from pyiceberg.types import BooleanType, LongType, NestedField, StringType, StructType

from pysail.testing._dev.spark.parquet_dictionary import (
    NARROW_KEYS,
    assert_hinted_view_dictionary_scan,
    assert_narrow_and_special_dictionary_scan,
    write_field_id_narrow_dictionary_parquet,
    write_hinted_view_dictionary_parquet,
    write_narrow_and_special_dictionary_parquet,
)
from pysail.testing.spark.utils.sql import escape_sql_string_literal

_NARROW_TABLE_COLUMNS = (
    "id BIGINT, "
    "s STRING, "
    "ls STRING, "
    "b BINARY, "
    "fsb BINARY, "
    "flag BOOLEAN, "
    "i64 BIGINT, "
    "dec DECIMAL(10, 2), "
    "ts TIMESTAMP, "
    "st STRUCT<x: STRING, y: BOOLEAN>, "
    "lst ARRAY<STRING>, "
    "llst ARRAY<STRING>, "
    "fsl ARRAY<STRING>, "
    "mp MAP<STRING, BIGINT>"
)


@contextmanager
def _temp_iceberg_table(spark, prefix: str, ddl_template: str):
    name = f"{prefix}_{uuid.uuid4().hex[:8]}"
    spark.sql(ddl_template.format(name=name)).collect()
    try:
        yield name
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


@pytest.mark.parametrize("key_name", NARROW_KEYS.keys())
def test_iceberg_scan_pyarrow_narrow_and_special_dictionaries(spark, tmp_path, key_name):
    """Apache Iceberg scans over imported PyArrow Parquet files sanitize narrow (<32-bit)
    and non-byte-array ARROW:schema dictionaries across scalar and nested columns.
    """
    source_dir = tmp_path / f"pq_src_{key_name}"
    source_dir.mkdir(parents=True, exist_ok=True)
    write_narrow_and_special_dictionary_parquet(source_dir / "part-00000.parquet", NARROW_KEYS[key_name])

    loc = escape_sql_string_literal(str(tmp_path / f"iceberg_tbl_{key_name}"))
    src = escape_sql_string_literal(str(source_dir))
    ddl = f"CREATE TABLE {{name}} ({_NARROW_TABLE_COLUMNS}) USING iceberg LOCATION '{loc}'"
    with _temp_iceberg_table(spark, f"iceberg_dict_{key_name}", ddl) as table:
        spark.sql(f"CALL system.add_files(table => '{table}', source_table => 'parquet.`{src}`')").collect()
        for df in (spark.table(table), spark.read.format("iceberg").load(str(tmp_path / f"iceberg_tbl_{key_name}"))):
            assert_narrow_and_special_dictionary_scan(df)


def test_iceberg_scan_hinted_view_and_list_view_dictionaries(spark, tmp_path):
    """Apache Iceberg scans handle ARROW:schema hints with Utf8View, BinaryView, ListView,
    LargeListView, and RunEndEncoded wrapping narrow Int8 dictionaries.
    """
    source_dir = tmp_path / "pq_view_src"
    source_dir.mkdir(parents=True, exist_ok=True)
    write_hinted_view_dictionary_parquet(source_dir / "part-00000.parquet")

    loc = escape_sql_string_literal(str(tmp_path / "iceberg_view_tbl"))
    src = escape_sql_string_literal(str(source_dir))
    ddl = (
        "CREATE TABLE {name} ("
        "id BIGINT, "
        "sv STRING, "
        "bv BINARY, "
        "lv ARRAY<STRING>, "
        "llv ARRAY<STRING>, "
        "ree STRING"
        f") USING iceberg LOCATION '{loc}'"
    )
    with _temp_iceberg_table(spark, "iceberg_view_dict", ddl) as table:
        spark.sql(f"CALL system.add_files(table => '{table}', source_table => 'parquet.`{src}`')").collect()
        assert_hinted_view_dictionary_scan(spark.table(table))


def test_iceberg_cow_dml_and_rewrite_data_files_with_narrow_dictionaries(spark, tmp_path):
    """Iceberg copy-on-write DELETE/UPDATE and CALL system.rewrite_data_files sanitize
    ARROW:schema dictionaries even when scans skip plan-time metadata prefetch.
    """
    cow_src = tmp_path / "cow_src"
    cow_src.mkdir(parents=True, exist_ok=True)
    write_narrow_and_special_dictionary_parquet(cow_src / "part-00000.parquet", pa.int8())

    cow_loc = escape_sql_string_literal(str(tmp_path / "iceberg_cow_tbl"))
    cow_src_sql = escape_sql_string_literal(str(cow_src))
    cow_ddl = (
        f"CREATE TABLE {{name}} ({_NARROW_TABLE_COLUMNS}) USING iceberg LOCATION '{cow_loc}' "
        "TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='copy-on-write', 'write.update.mode'='copy-on-write')"
    )
    with _temp_iceberg_table(spark, "iceberg_cow_dict", cow_ddl) as table:
        spark.sql(f"CALL system.add_files(table => '{table}', source_table => 'parquet.`{cow_src_sql}`')").collect()
        spark.sql(f"DELETE FROM {table} WHERE id = 5").collect()
        assert spark.table(table).selectExpr("count(*)", "count(distinct s)").collect() == [(299, 299)]
        assert spark.table(table).where("id = 5").count() == 0

        spark.sql(f"UPDATE {table} SET s = 'updated_10' WHERE id = 10").collect()
        assert spark.table(table).where("id = 10").select("s").collect() == [("updated_10",)]

    rewrite_src = tmp_path / "rewrite_src"
    rewrite_src.mkdir(parents=True, exist_ok=True)
    write_narrow_and_special_dictionary_parquet(rewrite_src / "part-00000.parquet", pa.int8())

    rewrite_loc = escape_sql_string_literal(str(tmp_path / "iceberg_rewrite_tbl"))
    rewrite_src_sql = escape_sql_string_literal(str(rewrite_src))
    rewrite_ddl = (
        f"CREATE TABLE {{name}} ({_NARROW_TABLE_COLUMNS}) USING iceberg LOCATION '{rewrite_loc}' "
        "TBLPROPERTIES ('format-version'='2')"
    )
    with _temp_iceberg_table(spark, "iceberg_rewrite_dict", rewrite_ddl) as table:
        spark.sql(f"CALL system.add_files(table => '{table}', source_table => 'parquet.`{rewrite_src_sql}`')").collect()
        result = spark.sql(
            f"CALL system.rewrite_data_files("
            f"'{table}', options => map('rewrite-all', 'true', 'target-file-size-bytes', '1048576'))"
        ).first()
        assert result.rewritten_data_files_count == 1
        assert result.added_data_files_count == 1
        assert result.failed_data_files_count == 0
        assert_narrow_and_special_dictionary_scan(spark.table(table))


@pytest.mark.parametrize("format_version", [2, 3])
def test_iceberg_mor_delete_and_rewrite_with_narrow_dictionaries(spark, tmp_path, format_version):
    """Iceberg merge-on-read dirty-unit scans (V2 positional deletes & V3 deletion vectors)
    and subsequent rewrite_data_files sanitize narrow ARROW:schema dictionaries.
    """
    src_dir = tmp_path / f"mor_src_v{format_version}"
    src_dir.mkdir(parents=True, exist_ok=True)
    write_narrow_and_special_dictionary_parquet(src_dir / "part-00000.parquet", pa.int8())

    loc = escape_sql_string_literal(str(tmp_path / f"iceberg_mor_v{format_version}"))
    src_sql = escape_sql_string_literal(str(src_dir))
    ddl = (
        f"CREATE TABLE {{name}} ({_NARROW_TABLE_COLUMNS}) USING iceberg LOCATION '{loc}' "
        f"TBLPROPERTIES ('format-version'='{format_version}', 'write.delete.mode'='merge-on-read')"
    )
    with _temp_iceberg_table(spark, f"iceberg_mor_v{format_version}_dict", ddl) as table:
        spark.sql(f"CALL system.add_files(table => '{table}', source_table => 'parquet.`{src_sql}`')").collect()
        spark.sql(f"DELETE FROM {table} WHERE id < 50").collect()

        # Scan with pending row-level deletes exercises dirty-unit scan path.
        assert spark.table(table).selectExpr("count(*)", "count(distinct s)").collect() == [(250, 250)]
        assert spark.table(table).where("id = 250").selectExpr("s", "st.x").collect() == [("s_250", "s_250")]

        # Compacting the dirty file exercises build_rewrite_scan with pending deletes.
        result = spark.sql(
            f"CALL system.rewrite_data_files("
            f"'{table}', options => map('rewrite-all', 'true', 'target-file-size-bytes', '1048576'))"
        ).first()
        assert result.rewritten_data_files_count == 1
        assert result.failed_data_files_count == 0
        assert spark.table(table).selectExpr("count(*)", "count(distinct s)").collect() == [(250, 250)]


def test_iceberg_field_id_column_rename_with_narrow_dictionaries(spark, sql_catalog, tmp_path):
    """Iceberg field-id resolution preserves PARQUET:field_id across sanitized narrow scalar
    and nested struct dictionary columns after schema evolution renames.
    """
    identifier = f"default.iceberg_dict_rename_{uuid.uuid4().hex[:8]}"
    table = sql_catalog.create_table(
        identifier,
        Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "s", StringType(), required=False),
            NestedField(
                3,
                "st",
                StructType(
                    NestedField(4, "x", StringType(), required=False),
                    NestedField(5, "y", BooleanType(), required=False),
                ),
                required=False,
            ),
        ),
    )
    try:
        imported = tmp_path / "field_id_dict.parquet"
        write_field_id_narrow_dictionary_parquet(
            imported,
            id_name="id",
            str_name="s",
            struct_name="st",
            inner_str_name="x",
            inner_bool_name="y",
            prefix="fid",
        )
        table.add_files([imported.as_uri()])
        with table.update_schema() as update:
            update.rename_column("s", "s_renamed")
            update.rename_column(("st", "x"), "x_renamed")

        df = spark.read.format("iceberg").load(table.location())
        assert df.selectExpr(
            "count(*)",
            "count(distinct s_renamed)",
            "sum(CASE WHEN st.y THEN 1 ELSE 0 END)",
        ).collect() == [(300, 300, 150)]
        assert df.where("id = 250").selectExpr("s_renamed", "st.x_renamed").collect() == [("fid_250", "fid_250")]
    finally:
        sql_catalog.drop_table(identifier)
