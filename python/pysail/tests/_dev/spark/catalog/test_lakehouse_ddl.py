# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Delta and Iceberg DDL in the default memory catalog."""

import datetime as dt
from decimal import Decimal

import pytest

from pysail.testing._dev.spark.ddl import exercise_lakehouse_alter
from pysail.testing._dev.spark.steps.iceberg import _find_latest_metadata
from pysail.testing.spark.utils.sql import escape_sql_string_literal


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_memory_lakehouse_ddl(spark, tmp_path, fmt):
    spark.conf.set("spark.sql.warehouse.dir", str(tmp_path / "warehouse"))
    table = f"default.ddl_{fmt}"
    location = escape_sql_string_literal(str(tmp_path / fmt))
    properties = "'format-version'='3'" if fmt == "iceberg" else "'delta.enableTypeWidening'='true'"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, value STRING, part STRING) USING {fmt} "
            f"PARTITIONED BY (part) LOCATION '{location}' TBLPROPERTIES ({properties})"
        )
        exercise_lakehouse_alter(spark, table)
        assert (
            next(r.data_type for r in spark.sql(f"DESCRIBE TABLE {table}").collect() if r.col_name == "id") == "bigint"
        )
        spark.sql(f"DROP TABLE {table}")
        spark.sql(f"CREATE TABLE {table} USING {fmt} LOCATION '{location}'")
        assert spark.table(table).count() == 3
        assert spark.table(table).schema["id"].dataType.simpleString() == "bigint"
        spark.sql(f"DROP TABLE {table}")
        spark.sql(f"CREATE TABLE {table} USING {fmt} AS SELECT 4 AS id, 'ctas' AS value")
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table} (other INT) USING {fmt}")
        assert [tuple(r) for r in spark.table(table).collect()] == [(4, "ctas")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("alteration", ["SET DEFAULT 7", "DROP DEFAULT"])
def test_delta_nested_default_rejection_preserves_metadata(spark, tmp_path, alteration):
    table = "default.nested_default_rejection"
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.sql(f"CREATE TABLE {table} (id INT, payload STRUCT<value:INT>) USING delta LOCATION '{location}'")
        spark.sql(f"INSERT INTO {table} VALUES (1, named_struct('value', 2))")
        delta_log = tmp_path / "_delta_log"
        before = {path.name: path.read_bytes() for path in delta_log.iterdir() if path.is_file()}
        with pytest.raises(Exception, match="only supports top-level columns"):
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN payload.value {alteration}")
        after = {path.name: path.read_bytes() for path in delta_log.iterdir() if path.is_file()}
        assert after == before, "Rejected nested defaults must not commit Delta metadata or protocol changes"
        assert [(row.id, row.payload.value) for row in spark.table(table).collect()] == [(1, 2)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(("alteration", "data_type"), [("TYPE BIGINT", "bigint"), ("SET DEFAULT 7", "int")])
def test_iceberg_alter_column_after_schema_merge(spark, tmp_path, alteration, data_type):
    table = "default.alter_merged_column"
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT NOT NULL COMMENT 'identifier') USING iceberg LOCATION '{location}' "
            "TBLPROPERTIES ('format-version'='3')"
        )
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN id SET DEFAULT 11")
        (
            spark.createDataFrame([(1, 2, 3)], "id INT NOT NULL, added INT, other INT")
            .write.format("iceberg")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(table)
        )
        assert spark.table(table).schema["added"].dataType.simpleString() == "int"
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN added {alteration}")
        assert spark.table(table).schema["added"].dataType.simpleString() == data_type
        columns = {column.name: column for column in spark.catalog.listColumns(table)}
        assert list(columns) == ["id", "added", "other"]
        assert columns["added"].dataType == data_type
        assert columns["other"].dataType == "int"
        assert columns["id"].description == "identifier"
        assert not columns["id"].nullable
        assert [tuple(row) for row in spark.table(table).collect()] == [(1, 2, 3)]
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN added SET DEFAULT 7")
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('synced'='true')")
        spark.sql(f"INSERT INTO {table} (other) VALUES (4)")
        assert [tuple(row) for row in spark.table(table).orderBy("id").collect()] == [(1, 2, 3), (11, 7, 4)]
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN added DROP DEFAULT")
        spark.sql(f"INSERT INTO {table} (id, other) VALUES (12, 5)")
        assert [tuple(row) for row in spark.table(table).orderBy("id").collect()] == [
            (1, 2, 3),
            (11, 7, 4),
            (12, None, 5),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("data_type", "expression", "expected"),
    [
        ("DECIMAL(9, 2)", "1", "1.00"),
        ("DECIMAL(9, 2)", "1.2", "1.20"),
        ("DECIMAL(9, 2)", "1.234", "1.23"),
        ("DECIMAL(9, 2)", "1.235", "1.24"),
        ("DECIMAL(9, 2)", "-1.235", "-1.24"),
        ("DECIMAL(9, 2)", "1e-3", "0.00"),
        ("DECIMAL(38, 2)", "12345678901234567890123456789012345.6", "12345678901234567890123456789012345.60"),
    ],
)
def test_iceberg_decimal_defaults(spark, tmp_path, data_type, expression, expected):
    table = "default.decimal_defaults"
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, value {data_type}) USING iceberg "
            f"LOCATION '{location}' TBLPROPERTIES ('format-version'='3')"
        )
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN value SET DEFAULT {expression}")
        metadata = _find_latest_metadata(tmp_path)
        schema = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
        assert schema["fields"][1]["write-default"] == expected
        spark.sql(f"INSERT INTO {table} (id) VALUES (1)")
        spark.sql(f"INSERT INTO {table} VALUES (2, DEFAULT)")
        assert [tuple(r) for r in spark.table(table).orderBy("id").collect()] == [
            (1, Decimal(expected)),
            (2, Decimal(expected)),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_iceberg_decimal_default_overflow_preserves_metadata(spark, tmp_path):
    table = "default.decimal_default_overflow"
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, value DECIMAL(5, 2)) USING iceberg "
            f"LOCATION '{location}' TBLPROPERTIES ('format-version'='3')"
        )
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN value SET DEFAULT 12.34")
        metadata_dir = tmp_path / "metadata"
        before = {p.name: p.read_bytes() for p in metadata_dir.iterdir() if p.is_file()}
        for expression in ["1000", "-1000", "100000", "999.995", "-999.995", "99999999999999999999999999999999999999"]:
            with pytest.raises(Exception, match="Decimal literal cannot be represented"):
                spark.sql(f"ALTER TABLE {table} ALTER COLUMN value SET DEFAULT {expression}")
            assert {p.name: p.read_bytes() for p in metadata_dir.iterdir() if p.is_file()} == before
        spark.sql(f"INSERT INTO {table} (id) VALUES (1)")
        assert [tuple(r) for r in spark.table(table).collect()] == [(1, Decimal("12.34"))]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("data_type", "expression", "expected", "stored"),
    [
        ("DATE", "DATE '2026-01-02'", dt.date(2026, 1, 2), "2026-01-02"),
        ("DATE", "'2026-01-02'", dt.date(2026, 1, 2), "2026-01-02"),
        (
            "TIMESTAMP",
            "TIMESTAMP '2026-01-02 03:04:05.123456+00:00'",
            dt.datetime.fromisoformat("2026-01-02T03:04:05.123456"),
            "2026-01-02T03:04:05.123456+00:00",
        ),
        (
            "TIMESTAMP",
            "'2026-01-02 03:04:05.123456+00:00'",
            dt.datetime.fromisoformat("2026-01-02T03:04:05.123456"),
            "2026-01-02T03:04:05.123456+00:00",
        ),
        (
            "TIMESTAMP_NTZ",
            "TIMESTAMP_NTZ '2026-01-02 03:04:05.123456'",
            dt.datetime.fromisoformat("2026-01-02T03:04:05.123456"),
            "2026-01-02T03:04:05.123456",
        ),
    ],
)
@pytest.mark.parametrize("local_timezone", ["UTC"], indirect=True)
@pytest.mark.usefixtures("local_timezone")
def test_iceberg_temporal_defaults(spark, tmp_path, data_type, expression, expected, stored):
    table = "default.temporal_defaults"
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, value {data_type}) USING iceberg "
            f"LOCATION '{location}' TBLPROPERTIES ('format-version'='3')"
        )
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN value SET DEFAULT {expression}")
        metadata = _find_latest_metadata(tmp_path)
        schema = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
        assert schema["fields"][1]["write-default"] == stored
        spark.sql(f"INSERT INTO {table} (id) VALUES (1)")
        spark.sql(f"INSERT INTO {table} VALUES (2, DEFAULT)")
        assert [tuple(r) for r in spark.table(table).orderBy("id").collect()] == [(1, expected), (2, expected)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("fmt", ["parquet", "delta", "iceberg"])
def test_create_table_layout_column_validation_and_case_sensitivity(spark, tmp_path, fmt):
    key = "spark.sql.caseSensitive"
    previous = spark.conf.get(key)
    spark.conf.set("spark.sql.warehouse.dir", str(tmp_path / "warehouse"))
    try:
        spark.conf.set(key, "false")
        ok_dir = tmp_path / f"ok_{fmt}"
        ok_loc = escape_sql_string_literal(str(ok_dir))
        spark.sql(
            f"CREATE TABLE default.ok_{fmt} (s STRING, id INT) USING {fmt} PARTITIONED BY (ID) LOCATION '{ok_loc}'"
        )
        spark.sql(f"INSERT INTO default.ok_{fmt} VALUES ('a', 1)")
        assert [tuple(r) for r in spark.sql(f"SELECT id, s FROM default.ok_{fmt}").collect()] == [(1, "a")]
        if fmt == "parquet":
            assert (ok_dir / "id=1").is_dir()

        for clause in ["PARTITIONED BY (nope)", "PARTITIONED BY (id, ID)"]:
            bad_loc = escape_sql_string_literal(str(tmp_path / f"bad_{fmt}"))
            with pytest.raises(Exception, match=r"(?i)not found|duplicate"):
                spark.sql(
                    f"CREATE TABLE default.bad_{fmt} (id INT, s STRING) USING {fmt} {clause} LOCATION '{bad_loc}'"
                )

        with pytest.raises(Exception, match=r"(?i)not found"):
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS default.ok_{fmt} (id INT, s STRING) USING {fmt} PARTITIONED BY (nope)"
            )

        if fmt == "parquet":
            frame = spark.createDataFrame([(1, "a")], schema="id INT, s STRING")
            with pytest.raises(Exception, match=r"(?i)duplicate"):
                frame.write.format("parquet").bucketBy(4, "id", "ID").saveAsTable("default.dup_bucket")
            with pytest.raises(Exception, match=r"(?i)duplicate"):
                frame.write.format("parquet").bucketBy(4, "id").sortBy("s", "S").saveAsTable("default.dup_sort")

        spark.conf.set(key, "true")
        cs_loc = escape_sql_string_literal(str(tmp_path / f"cs_{fmt}"))
        with pytest.raises(Exception, match=r"(?i)not found"):
            spark.sql(
                f"CREATE TABLE default.cs_{fmt} (id INT, s STRING) USING {fmt} PARTITIONED BY (ID) LOCATION '{cs_loc}'"
            )
    finally:
        spark.conf.set(key, previous)
        for name in (f"ok_{fmt}", f"bad_{fmt}", f"cs_{fmt}", "dup_bucket", "dup_sort"):
            spark.sql(f"DROP TABLE IF EXISTS default.{name}")


def test_writer_sort_by_preserves_ascending_nulls_first(spark, tmp_path):
    import pyarrow.parquet as pq

    spark.conf.set("spark.sql.warehouse.dir", str(tmp_path / "warehouse"))
    out_dir = tmp_path / "sorted_parquet"
    tbl_dir = tmp_path / "sorted_table"
    try:
        frame = spark.createDataFrame([(2,), (None,), (1,)], schema="v INT")
        frame.coalesce(1).write.sortBy("v").parquet(str(out_dir))
        parquet_files = sorted(out_dir.glob("*.parquet"))
        assert len(parquet_files) == 1
        assert pq.read_table(parquet_files[0]).column("v").to_pylist() == [None, 1, 2]

        frame.coalesce(1).write.format("parquet").option("path", str(tbl_dir)).sortBy("v").saveAsTable(
            "default.sorted_tbl"
        )
        tbl_files = sorted(tbl_dir.glob("*.parquet"))
        assert len(tbl_files) == 1
        assert pq.read_table(tbl_files[0]).column("v").to_pylist() == [None, 1, 2]
    finally:
        spark.sql("DROP TABLE IF EXISTS default.sorted_tbl")


def test_iceberg_create_table_distinguishes_dotted_column_from_nested_struct_field(spark, tmp_path):
    dot_dir = tmp_path / "iceberg_dot"
    nested_dir = tmp_path / "iceberg_nested"
    dot_loc = escape_sql_string_literal(str(dot_dir))
    nested_loc = escape_sql_string_literal(str(nested_dir))
    try:
        spark.sql(
            f"CREATE TABLE default.iceberg_dot (`p.x` INT, p STRUCT<x: INT>) USING iceberg "
            f"PARTITIONED BY (`p.x`) LOCATION '{dot_loc}'"
        )
        dot_meta = _find_latest_metadata(dot_dir)
        dot_schema = next(s for s in dot_meta["schemas"] if s["schema-id"] == dot_meta["current-schema-id"])
        top_id = next(f["id"] for f in dot_schema["fields"] if f["name"] == "p.x")
        nested_id = next(f for f in dot_schema["fields"] if f["name"] == "p")["type"]["fields"][0]["id"]
        dot_spec = next(s for s in dot_meta["partition-specs"] if s["spec-id"] == dot_meta["default-spec-id"])
        assert [f["source-id"] for f in dot_spec["fields"]] == [top_id]

        spark.sql(
            f"CREATE TABLE default.iceberg_nested (`p.x` INT, p STRUCT<x: INT>) USING iceberg "
            f"PARTITIONED BY (p.x) LOCATION '{nested_loc}'"
        )
        nested_meta = _find_latest_metadata(nested_dir)
        nested_spec = next(s for s in nested_meta["partition-specs"] if s["spec-id"] == nested_meta["default-spec-id"])
        assert [f["source-id"] for f in nested_spec["fields"]] == [nested_id]
        dot_ddl = spark.sql("SHOW CREATE TABLE default.iceberg_dot").first().createtab_stmt
        nested_ddl = spark.sql("SHOW CREATE TABLE default.iceberg_nested").first().createtab_stmt
        assert "PARTITIONED BY (`p.x`)" in dot_ddl
        assert "PARTITIONED BY (`p`.`x`)" in nested_ddl

        dup_loc = escape_sql_string_literal(str(tmp_path / "iceberg_dup"))
        with pytest.raises(Exception, match=r"(?i)duplicate partition field"):
            spark.sql(
                f"CREATE TABLE default.iceberg_dup (`p.x` INT, p STRUCT<x: INT>) USING iceberg "
                f"PARTITIONED BY (`p.x`, p.x) LOCATION '{dup_loc}'"
            )
        with pytest.raises(Exception, match=r"(?i)duplicate partition field"):
            spark.sql(
                "CREATE TABLE IF NOT EXISTS default.iceberg_dot (`p.x` INT, p STRUCT<x: INT>) USING iceberg "
                "PARTITIONED BY (`p.x`, p.x)"
            )
        with pytest.raises(Exception, match=r"(?i)duplicate partition field"):
            spark.sql(
                f"CREATE TABLE default.iceberg_dup_ctas USING iceberg PARTITIONED BY (`p.x`, p.x) "
                f"LOCATION '{dup_loc}' AS SELECT 1 AS `p.x`, named_struct('x', 2) AS p"
            )
    finally:
        for name in ("iceberg_dot", "iceberg_nested", "iceberg_dup", "iceberg_dup_ctas"):
            spark.sql(f"DROP TABLE IF EXISTS default.{name}")


@pytest.mark.parametrize("fmt", ["parquet", "delta", "iceberg"])
def test_ignore_mode_skips_missing_layout_columns_only_when_target_exists(spark, tmp_path, fmt):
    key = "spark.sql.caseSensitive"
    prev_case = spark.conf.get(key)
    existing_dir = tmp_path / f"existing_{fmt}"
    new_bad_dir = tmp_path / f"new_bad_{fmt}"
    new_case_dir = tmp_path / f"new_case_{fmt}"
    new_cs_bad_dir = tmp_path / f"new_cs_bad_{fmt}"
    tbl_dir = tmp_path / f"existing_tbl_{fmt}"
    try:
        spark.conf.set(key, "false")
        df1 = spark.createDataFrame([(1, "a")], schema="id INT, s STRING")
        df1.write.format(fmt).mode("overwrite").save(str(existing_dir))
        df1.write.format(fmt).mode("overwrite").option("path", str(tbl_dir)).saveAsTable(f"default.ign_{fmt}")

        df2 = spark.createDataFrame([(2, "b")], schema="id INT, s STRING")
        df2.write.format(fmt).mode("ignore").partitionBy("missing").save(str(existing_dir))
        df2.write.format(fmt).mode("ignore").sortBy("missing").save(str(existing_dir))
        df2.write.format(fmt).mode("ignore").partitionBy("missing").saveAsTable(f"default.ign_{fmt}")
        assert [tuple(r) for r in spark.read.format(fmt).load(str(existing_dir)).select("id", "s").collect()] == [
            (1, "a")
        ]

        with pytest.raises(Exception, match=r"(?i)duplicate partition column"):
            df2.write.format(fmt).mode("ignore").partitionBy("id", "ID").save(str(existing_dir))
        with pytest.raises(Exception, match=r"(?i)duplicate partition column"):
            df2.write.format(fmt).mode("ignore").partitionBy("id", "ID").saveAsTable(f"default.ign_{fmt}")

        with pytest.raises(Exception, match=r"(?i)partition column not found"):
            df2.write.format(fmt).mode("ignore").partitionBy("missing").save(str(new_bad_dir))

        df2.write.format(fmt).mode("ignore").partitionBy("ID").save(str(new_case_dir))
        if fmt == "parquet":
            assert (new_case_dir / "id=2").is_dir()
        assert [
            tuple(r)
            for r in spark.read.format(fmt).load(str(new_case_dir)).selectExpr("CAST(id AS INT) AS id", "s").collect()
        ] == [(2, "b")]

        spark.conf.set(key, "true")
        df2.write.format(fmt).mode("ignore").partitionBy("ID").save(str(existing_dir))
        with pytest.raises(Exception, match=r"(?i)partition column not found"):
            df2.write.format(fmt).mode("ignore").partitionBy("ID").save(str(new_cs_bad_dir))
    finally:
        spark.conf.set(key, prev_case)
        spark.sql(f"DROP TABLE IF EXISTS default.ign_{fmt}")
