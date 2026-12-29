# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Atomic Delta table replacement tests in the default memory catalog."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

import pytest
from pyspark.errors import PySparkException
from pyspark.sql import functions
from pyspark.sql.types import IntegerType

from pysail.testing.spark.utils.sql import escape_sql_string_literal

if TYPE_CHECKING:
    from pathlib import Path

    from pyspark.sql import SparkSession


def _delta_log_commits(table_dir: Path) -> list[tuple[int, list[dict]]]:
    log_dir = table_dir / "_delta_log"
    commits: list[tuple[int, list[dict]]] = []
    for path in sorted(log_dir.glob("*.json")):
        if not path.stem.isdigit():
            continue
        version = int(path.stem)
        actions = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
        commits.append((version, actions))
    return commits


def _latest_metadata(table_dir: Path) -> dict:
    latest = None
    for _, actions in _delta_log_commits(table_dir):
        for action in actions:
            if "metaData" in action:
                latest = action["metaData"]
    assert latest is not None, f"No metaData found in {table_dir}"
    return latest


def _describe_table_comments(spark: SparkSession, table: str) -> dict[str, str | None]:
    result: dict[str, str | None] = {}
    for row in spark.sql(f"DESCRIBE TABLE {table}").collect():
        col_name = (row.col_name or "").strip()
        if not col_name or col_name.startswith("#"):
            break
        result[col_name] = row.comment
    return result


def _describe_extended_map(spark: SparkSession, table: str) -> dict[str, str]:
    result: dict[str, str] = {}
    for row in spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect():
        key = (row.col_name or "").strip()
        if key:
            result[key] = row.data_type
    return result


def test_memory_delta_empty_create_or_replace_and_replace(spark: SparkSession, tmp_path: Path) -> None:
    table = "default.delta_empty_replace"
    table_dir = tmp_path / "delta_empty_replace"
    location = escape_sql_string_literal(str(table_dir))
    try:
        # 1. CREATE OR REPLACE TABLE (cols) on missing table creates v0
        spark.sql(
            f"""
            CREATE OR REPLACE TABLE {table} (id INT, name STRING)
            USING delta
            LOCATION '{location}'
            TBLPROPERTIES ('custom.prop' = 'v1')
            """
        )
        assert spark.table(table).collect() == []
        v0_meta = _latest_metadata(table_dir)
        assert [v for v, _ in _delta_log_commits(table_dir)] == [0]

        spark.sql(f"INSERT INTO {table} VALUES (1, 'one'), (2, 'two')")
        assert [(r.id, r.name) for r in spark.table(table).orderBy("id").collect()] == [(1, "one"), (2, "two")]

        # 2. CREATE OR REPLACE TABLE (cols) on existing table truncates, replaces schema/partitions/properties,
        # assigns a new non-catalog-managed metaData.id, and advances _delta_log monotonically.
        spark.sql(
            f"""
            CREATE OR REPLACE TABLE {table} (k BIGINT NOT NULL, p STRING)
            USING delta
            PARTITIONED BY (p)
            LOCATION '{location}'
            TBLPROPERTIES ('custom.prop' = 'v2')
            """
        )
        assert spark.table(table).collect() == []
        v2_meta = _latest_metadata(table_dir)
        assert v2_meta["id"] != v0_meta["id"]
        assert v2_meta["partitionColumns"] == ["p"]
        assert [v for v, _ in _delta_log_commits(table_dir)] == [0, 1, 2]
        assert {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}["custom.prop"] == "v2"
        assert [(r.col_name, r.data_type) for r in spark.sql(f"DESCRIBE TABLE {table}").collect()[:2]] == [
            ("k", "bigint"),
            ("p", "string"),
        ]

        spark.sql(f"INSERT INTO {table} VALUES (10, 'p1')")
        assert [(r.k, r.p) for r in spark.table(table).collect()] == [(10, "p1")]

        # 3. REPLACE TABLE (cols) on existing table truncates again
        spark.sql(f"REPLACE TABLE {table} (z INT) USING delta LOCATION '{location}'")
        assert spark.table(table).collect() == []
        v4_meta = _latest_metadata(table_dir)
        assert v4_meta["id"] != v2_meta["id"]
        assert v4_meta["partitionColumns"] == []
        assert [v for v, _ in _delta_log_commits(table_dir)] == [0, 1, 2, 3, 4]
        assert "custom.prop" not in {r.key for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}

        # 4. REPLACE TABLE on missing table fails without creating catalog or log state
        missing = "default.delta_missing_empty_replace"
        missing_dir = tmp_path / "missing_empty_replace"
        with pytest.raises(PySparkException):
            spark.sql(
                f"REPLACE TABLE {missing} (id INT) USING delta LOCATION '{escape_sql_string_literal(str(missing_dir))}'"
            ).collect()
        assert not spark.catalog.tableExists(missing)
        assert not missing_dir.exists()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_memory_delta_rtas_empty_query_dataframe_v2_and_failure_atomicity(spark: SparkSession, tmp_path: Path) -> None:
    table = "default.delta_rtas_replace"
    table_dir = tmp_path / "delta_rtas_replace"
    location = escape_sql_string_literal(str(table_dir))
    empty_missing = "default.delta_rtas_empty_missing"
    empty_missing_dir = tmp_path / "delta_rtas_empty_missing"
    try:
        # 1. CREATE OR REPLACE TABLE ... AS SELECT on missing table
        spark.sql(
            f"""
            CREATE OR REPLACE TABLE {table}
            USING delta
            LOCATION '{location}'
            TBLPROPERTIES ('custom.stage' = 'one')
            AS SELECT 1 AS id, 'a' AS name
            """
        )
        assert [(r.id, r.name) for r in spark.table(table).collect()] == [(1, "a")]
        v0_meta = _latest_metadata(table_dir)

        # 2. Failed RTAS leaves existing table data, schema, log version, and catalog completely intact
        with pytest.raises(PySparkException, match="boom"):
            spark.sql(
                f"""
                REPLACE TABLE {table}
                USING delta
                LOCATION '{location}'
                TBLPROPERTIES ('custom.stage' = 'broken')
                AS SELECT CASE WHEN id = 1 THEN raise_error('boom') ELSE id END AS k
                FROM (SELECT 1 AS id)
                """
            ).collect()
        assert [v for v, _ in _delta_log_commits(table_dir)] == [0]
        assert [(r.id, r.name) for r in spark.table(table).collect()] == [(1, "a")]
        assert {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}["custom.stage"] == "one"

        # 3. REPLACE TABLE ... AS SELECT with schema and partition replacement
        spark.sql(
            f"""
            REPLACE TABLE {table}
            USING delta
            PARTITIONED BY (p)
            LOCATION '{location}'
            TBLPROPERTIES ('custom.stage' = 'two')
            AS SELECT 2 AS k, 'x' AS p, 'hello' AS label
            """
        )
        assert [(r.k, r.p, r.label) for r in spark.table(table).collect()] == [(2, "x", "hello")]
        v1_meta = _latest_metadata(table_dir)
        assert v1_meta["id"] != v0_meta["id"]
        assert v1_meta["partitionColumns"] == ["p"]
        assert [v for v, _ in _delta_log_commits(table_dir)] == [0, 1]

        # 4. Empty 0-row RTAS on existing table replaces schema and clears rows
        spark.sql(
            f"""
            REPLACE TABLE {table}
            USING delta
            LOCATION '{location}'
            AS SELECT CAST(1 AS BIGINT) AS empty_col WHERE 1 = 0
            """
        )
        assert spark.table(table).collect() == []
        assert spark.table(table).columns == ["empty_col"]
        assert [v for v, _ in _delta_log_commits(table_dir)] == [0, 1, 2]

        # 5. Empty 0-row CREATE OR REPLACE TABLE ... AS SELECT on missing table commits v0 and registers
        spark.sql(
            f"""
            CREATE OR REPLACE TABLE {empty_missing}
            USING delta
            LOCATION '{escape_sql_string_literal(str(empty_missing_dir))}'
            AS SELECT CAST(1 AS INT) AS a, 'x' AS b WHERE 1 = 0
            """
        )
        assert spark.catalog.tableExists(empty_missing)
        assert spark.table(empty_missing).collect() == []
        assert spark.table(empty_missing).columns == ["a", "b"]
        assert [v for v, _ in _delta_log_commits(empty_missing_dir)] == [0]

        # 6. DataFrameWriterV2 replace() and createOrReplace()
        spark.createDataFrame([(10, "df_v2")], "id INT, tag STRING").writeTo(table).using("delta").replace()
        assert [(r.id, r.tag) for r in spark.table(table).collect()] == [(10, "df_v2")]

        spark.createDataFrame([(20, "cor")], "n INT, info STRING").writeTo(table).using("delta").createOrReplace()
        assert [(r.n, r.info) for r in spark.table(table).collect()] == [(20, "cor")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        spark.sql(f"DROP TABLE IF EXISTS {empty_missing}")


def test_memory_delta_replace_preserves_unspecified_comments_3351(spark: SparkSession, tmp_path: Path) -> None:
    """Delta 4.5.0 (#3351): unspecified table and column comments are preserved across replace."""
    table = "default.delta_comment_replace"
    table_dir = tmp_path / "delta_comment_replace"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"""
            CREATE TABLE {table} (
              id INT COMMENT 'primary key',
              info STRUCT<a: INT COMMENT 'nested a', b: STRING COMMENT 'nested b'> COMMENT 'struct comment',
              dropped STRING COMMENT 'gone'
            )
            USING delta
            COMMENT 'table comment v1'
            LOCATION '{location}'
            """
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, named_struct('a', 10, 'b', 'hi'), 'old')")

        # 1. Empty REPLACE omitting table and column comments preserves matching comments (case-insensitive + nested)
        spark.sql(
            f"""
            REPLACE TABLE {table} (
              ID BIGINT,
              info STRUCT<A: INT, b: STRING, c: INT COMMENT 'new nested'>,
              extra STRING
            )
            USING delta
            LOCATION '{location}'
            """
        )
        meta = _latest_metadata(table_dir)
        assert meta.get("description") == "table comment v1"
        schema_json = json.loads(meta["schemaString"])
        fields = {f["name"]: f for f in schema_json["fields"]}
        assert fields["ID"]["metadata"].get("comment") == "primary key"
        assert fields["info"]["metadata"].get("comment") == "struct comment"
        nested_fields = {f["name"]: f for f in fields["info"]["type"]["fields"]}
        assert nested_fields["A"]["metadata"].get("comment") == "nested a"
        assert nested_fields["b"]["metadata"].get("comment") == "nested b"
        assert nested_fields["c"]["metadata"].get("comment") == "new nested"
        assert "comment" not in fields["extra"]["metadata"]
        # Catalog metadata stays synchronized with _delta_log
        cat_comments = _describe_table_comments(spark, table)
        assert cat_comments["ID"] == "primary key"
        assert cat_comments["info"] == "struct comment"
        assert _describe_extended_map(spark, table).get("Comment") == "table comment v1"

        # 2. RTAS omitting table comment preserves both table comment and column comments
        spark.sql(
            f"""
            CREATE OR REPLACE TABLE {table}
            USING delta
            LOCATION '{location}'
            AS SELECT 2 AS id, named_struct('a', 20, 'b', 'yo') AS info
            """
        )
        meta2 = _latest_metadata(table_dir)
        assert meta2.get("description") == "table comment v1"
        fields2 = {f["name"]: f for f in json.loads(meta2["schemaString"])["fields"]}
        assert fields2["id"]["metadata"].get("comment") == "primary key"
        assert fields2["info"]["metadata"].get("comment") == "struct comment"
        nested2 = {f["name"]: f for f in fields2["info"]["type"]["fields"]}
        assert nested2["a"]["metadata"].get("comment") == "nested a"
        assert nested2["b"]["metadata"].get("comment") == "nested b"
        assert _describe_table_comments(spark, table)["id"] == "primary key"

        # 3. Explicit COMMENT overrides table comment; OPTIONS ('overwriteSchema'='true') drops column comments
        spark.sql(
            f"""
            REPLACE TABLE {table}
            USING delta
            OPTIONS ('overwriteSchema' = 'true')
            LOCATION '{location}'
            AS SELECT 3 AS id, 'fresh' AS label
            """
        )
        meta3 = _latest_metadata(table_dir)
        assert meta3.get("description") == "table comment v1"
        fields3 = {f["name"]: f for f in json.loads(meta3["schemaString"])["fields"]}
        assert "comment" not in fields3["id"]["metadata"]

        spark.sql(
            f"""
            REPLACE TABLE {table} (id INT COMMENT 'new id comment')
            USING delta
            COMMENT 'table comment v2'
            LOCATION '{location}'
            """
        )
        meta4 = _latest_metadata(table_dir)
        assert meta4.get("description") == "table comment v2"
        assert _describe_extended_map(spark, table).get("Comment") == "table comment v2"
        assert _describe_table_comments(spark, table)["id"] == "new id comment"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_memory_delta_replace_rejects_mismatched_format_view_and_relocation(
    spark: SparkSession, tmp_path: Path
) -> None:
    parquet_table = "default.delta_replace_parquet_target"
    view_name = "default.delta_replace_view_target"
    delta_table = "default.delta_replace_relocate_target"
    parquet_dir = tmp_path / "parquet_target"
    delta_dir = tmp_path / "delta_target"
    other_dir = tmp_path / "delta_other"
    try:
        spark.sql(
            f"CREATE TABLE {parquet_table} USING parquet LOCATION '{escape_sql_string_literal(str(parquet_dir))}' "
            "AS SELECT 1 AS id"
        )
        spark.sql(f"CREATE VIEW {view_name} AS SELECT 1 AS id")
        spark.sql(
            f"CREATE TABLE {delta_table} USING delta LOCATION '{escape_sql_string_literal(str(delta_dir))}' "
            "AS SELECT 1 AS id"
        )

        # Replacing a Parquet table with Delta must fail without dropping or corrupting it
        with pytest.raises(PySparkException):
            spark.sql(
                f"CREATE OR REPLACE TABLE {parquet_table} (id INT) USING delta "
                f"LOCATION '{escape_sql_string_literal(str(parquet_dir))}'"
            ).collect()
        with pytest.raises(PySparkException):
            spark.sql(
                f"CREATE OR REPLACE TABLE {parquet_table} USING delta "
                f"LOCATION '{escape_sql_string_literal(str(parquet_dir))}' AS SELECT 2 AS id"
            ).collect()
        assert [(r.id,) for r in spark.table(parquet_table).collect()] == [(1,)]

        # Replacing a View with Delta must fail without dropping the View
        with pytest.raises(PySparkException):
            spark.sql(
                f"CREATE OR REPLACE TABLE {view_name} (id INT) USING delta "
                f"LOCATION '{escape_sql_string_literal(str(other_dir))}'"
            ).collect()
        assert [(r.id,) for r in spark.table(view_name).collect()] == [(1,)]

        # Relocating an existing Delta table must fail without mutating the original table
        with pytest.raises(PySparkException):
            spark.sql(
                f"REPLACE TABLE {delta_table} (id INT) USING delta "
                f"LOCATION '{escape_sql_string_literal(str(other_dir))}'"
            ).collect()
        with pytest.raises(PySparkException):
            spark.sql(
                f"REPLACE TABLE {delta_table} USING delta "
                f"LOCATION '{escape_sql_string_literal(str(other_dir))}' AS SELECT 2 AS id"
            ).collect()
        assert [(r.id,) for r in spark.table(delta_table).collect()] == [(1,)]
        assert not other_dir.exists()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {parquet_table}")
        spark.sql(f"DROP VIEW IF EXISTS {view_name}")
        spark.sql(f"DROP TABLE IF EXISTS {delta_table}")


def test_memory_delta_replace_cluster_by_and_column_features(spark: SparkSession, tmp_path: Path) -> None:
    table = "default.delta_replace_features"
    table_dir = tmp_path / "delta_replace_features"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta LOCATION '{location}'")
        spark.sql(f"INSERT INTO {table} VALUES (1)")

        spark.sql(
            f"""
            REPLACE TABLE {table} (
              id BIGINT GENERATED ALWAYS AS IDENTITY,
              k INT,
              v STRING DEFAULT 'fallback'
            )
            USING delta
            CLUSTER BY (k)
            LOCATION '{location}'
            TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')
            """
        )
        spark.sql(f"INSERT INTO {table} (k) VALUES (10), (20)")
        rows = [(r.id, r.k, r.v) for r in spark.table(table).orderBy("k").collect()]
        assert len(rows) == 2
        assert [(r[1], r[2]) for r in rows] == [(10, "fallback"), (20, "fallback")]
        assert rows[0][0] != rows[1][0]

        spark.sql(f"REPLACE TABLE {table} (a INT) USING delta CLUSTER BY NONE LOCATION '{location}'")
        assert spark.table(table).collect() == []
        spark.sql(f"INSERT INTO {table} VALUES (7)")
        assert [(r.a,) for r in spark.table(table).collect()] == [(7,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_memory_delta_replace_concurrent_write_conflict(spark: SparkSession, tmp_path: Path) -> None:
    """A concurrent Delta commit during RTAS must raise an OCC conflict and leave the committed data intact."""
    table = "default.delta_replace_conflict"
    table_dir = tmp_path / "delta_replace_conflict"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(f"CREATE TABLE {table} (id INT, label STRING) USING delta LOCATION '{location}'")
        spark.sql(f"INSERT INTO {table} VALUES (1, 'initial')")
        assert [v for v, _ in _delta_log_commits(table_dir)] == [0, 1]

        # Simulate a concurrent writer committing version 2 to _delta_log while RTAS is running its query.
        log_dir = table_dir / "_delta_log"
        v1_text = (log_dir / "00000000000000000001.json").read_text(encoding="utf-8")

        @functions.udf(IntegerType())
        def inject_concurrent_commit(val: int) -> int:
            v2_path = log_dir / "00000000000000000002.json"
            if not v2_path.exists():
                v2_path.write_text(v1_text, encoding="utf-8")
            return val

        spark.range(1).select(
            inject_concurrent_commit(functions.col("id").cast("int")).alias("id"),
            functions.lit("from_replace").alias("label"),
        ).createOrReplaceTempView("conflict_source")

        with pytest.raises(PySparkException):
            spark.sql(
                f"""
                REPLACE TABLE {table}
                USING delta
                LOCATION '{location}'
                AS SELECT id, label FROM conflict_source
                """
            ).collect()

        # The conflicting replace did NOT commit version 3 or alter the schema.
        assert [v for v, _ in _delta_log_commits(table_dir)] == [0, 1, 2]
        assert spark.table(table).columns == ["id", "label"]
    finally:
        spark.catalog.dropTempView("conflict_source")
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("mode", ["empty_replace", "rtas_replace", "df_v2_replace"])
def test_memory_delta_replace_preserves_external_table_type_and_survives_purge(
    spark: SparkSession, tmp_path: Path, mode: str
) -> None:
    """Replacing an EXTERNAL Delta table without LOCATION must keep Type=EXTERNAL and survive DROP TABLE PURGE."""
    table = f"default.delta_ext_preserve_{mode}"
    table_dir = tmp_path / f"delta_ext_preserve_{mode}"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta LOCATION '{location}'")
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        assert _describe_extended_map(spark, table).get("Type") == "EXTERNAL"

        if mode == "empty_replace":
            spark.sql(f"REPLACE TABLE {table} (id BIGINT) USING delta")
            assert spark.table(table).collect() == []
        elif mode == "rtas_replace":
            spark.sql(f"REPLACE TABLE {table} USING delta AS SELECT CAST(2 AS BIGINT) AS id")
            assert [(r.id,) for r in spark.table(table).collect()] == [(2,)]
        else:
            spark.createDataFrame([(3,)], "id BIGINT").writeTo(table).using("delta").replace()
            assert [(r.id,) for r in spark.table(table).collect()] == [(3,)]

        assert _describe_extended_map(spark, table).get("Type") == "EXTERNAL"
        spark.sql(f"DROP TABLE {table} PURGE")
        assert not spark.catalog.tableExists(table)
        assert table_dir.exists()
        assert (table_dir / "_delta_log").exists()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_memory_delta_replace_preserves_managed_table_type_with_same_location(
    spark: SparkSession, tmp_path: Path
) -> None:
    """Replacing a MANAGED Delta table while repeating its same LOCATION must keep Type=MANAGED."""
    db = "delta_managed_preserve_db"
    table = f"{db}.delta_managed_preserve_type"
    db_location = escape_sql_string_literal(str(tmp_path / "managed_db"))
    try:
        spark.sql(f"CREATE DATABASE {db} LOCATION '{db_location}'")
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        info = _describe_extended_map(spark, table)
        assert info.get("Type") == "MANAGED"
        managed_location = info["Location"]
        escaped_location = escape_sql_string_literal(managed_location)

        spark.sql(f"REPLACE TABLE {table} (id BIGINT) USING delta LOCATION '{escaped_location}'")
        assert _describe_extended_map(spark, table).get("Type") == "MANAGED"
        assert spark.table(table).collect() == []

        spark.sql(f"REPLACE TABLE {table} USING delta LOCATION '{escaped_location}' AS SELECT CAST(42 AS BIGINT) AS id")
        assert _describe_extended_map(spark, table).get("Type") == "MANAGED"
        assert [(r.id,) for r in spark.table(table).collect()] == [(42,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
        spark.sql(f"DROP DATABASE IF EXISTS {db}")


def test_memory_delta_empty_replace_accepts_equivalent_locations(spark: SparkSession, tmp_path: Path) -> None:
    """Empty REPLACE TABLE must accept trailing-slash and file:// URI forms of the same table location."""
    table = "default.delta_equiv_location_replace"
    table_dir = tmp_path / "delta_equiv_location_replace"
    raw_location = escape_sql_string_literal(str(table_dir))
    trailing_slash_location = escape_sql_string_literal(f"{table_dir}/")
    file_uri_location = escape_sql_string_literal(table_dir.as_uri())
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta LOCATION '{raw_location}'")
        spark.sql(f"INSERT INTO {table} VALUES (1)")

        spark.sql(f"REPLACE TABLE {table} (id BIGINT) USING delta LOCATION '{trailing_slash_location}'")
        assert spark.table(table).collect() == []
        assert [(r.col_name, r.data_type) for r in spark.sql(f"DESCRIBE TABLE {table}").collect()[:1]] == [
            ("id", "bigint")
        ]
        assert _describe_extended_map(spark, table).get("Type") == "EXTERNAL"

        spark.sql(f"REPLACE TABLE {table} (label STRING) USING delta LOCATION '{file_uri_location}'")
        assert spark.table(table).collect() == []
        assert [(r.col_name, r.data_type) for r in spark.sql(f"DESCRIBE TABLE {table}").collect()[:1]] == [
            ("label", "string")
        ]
        assert _describe_extended_map(spark, table).get("Type") == "EXTERNAL"
        assert [v for v, _ in _delta_log_commits(table_dir)] == [0, 1, 2, 3]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("statement", ["REPLACE", "CREATE OR REPLACE"])
@pytest.mark.parametrize("kind", ["ddl", "rtas"])
def test_memory_delta_replace_requires_existing_log(
    spark: SparkSession, tmp_path: Path, statement: str, kind: str
) -> None:
    table = "default.delta_replace_missing_log"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta LOCATION '{location}'")
        spark.sql(f"INSERT INTO {table} VALUES (42)")
        backup = table_dir.rename(tmp_path / "backup")
        if kind == "ddl":
            sql = f"{statement} TABLE {table} (label STRING) USING delta LOCATION '{location}'"
        else:
            sql = f"{statement} TABLE {table} USING delta LOCATION '{location}' AS SELECT 'x' AS label"
        with pytest.raises(PySparkException, match="DELTA_METADATA_ABSENT_EXISTING_CATALOG_TABLE"):
            spark.sql(sql).collect()
        assert not table_dir.exists()
        backup.rename(table_dir)
        assert spark.table(table).columns == ["id"]
        assert [row.id for row in spark.table(table).collect()] == [42]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("kind", ["ddl", "rtas"])
def test_memory_delta_create_or_replace_requires_empty_or_delta_location(
    spark: SparkSession, tmp_path: Path, kind: str
) -> None:
    table = "default.delta_replace_occupied"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    table_dir.mkdir()
    original = table_dir / "data.txt"
    original.write_text("original", encoding="utf-8")
    try:
        if kind == "ddl":
            sql = f"CREATE OR REPLACE TABLE {table} (id INT) USING delta LOCATION '{location}'"
        else:
            sql = f"CREATE OR REPLACE TABLE {table} USING delta LOCATION '{location}' AS SELECT 7 AS id"
        with pytest.raises(PySparkException, match="DELTA_CREATE_TABLE_WITH_NON_EMPTY_LOCATION"):
            spark.sql(sql).collect()
        assert not spark.catalog.tableExists(table)
        assert list(table_dir.iterdir()) == [original]
        assert original.read_text(encoding="utf-8") == "original"

        original.unlink()
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta LOCATION '{location}'")
        spark.sql(f"INSERT INTO {table} VALUES (42)")
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)
        spark.sql(sql).collect()
        if kind == "ddl":
            assert _delta_log_commits(table_dir) == commits
            assert [row.id for row in spark.table(table).collect()] == [42]
        else:
            assert len(_delta_log_commits(table_dir)) == len(commits) + 1
            assert [row.id for row in spark.table(table).collect()] == [7]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_memory_delta_save_as_table_overwrite_unregistered_location(spark: SparkSession, tmp_path: Path) -> None:
    table = "default.delta_overwrite_existing_storage"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT) USING delta LOCATION '{location}' TBLPROPERTIES ('custom.keep'='yes')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        spark.sql(f"DROP TABLE {table}")
        before = _delta_log_commits(table_dir)
        metadata = _latest_metadata(table_dir)

        writer = spark.sql("SELECT 2 AS other").write.format("delta").mode("overwrite").option("path", str(table_dir))
        with pytest.raises(PySparkException, match="not found in table schema"):
            writer.saveAsTable(table)
        assert not spark.catalog.tableExists(table)
        assert _delta_log_commits(table_dir) == before
        assert [row.id for row in spark.read.format("delta").load(str(table_dir)).collect()] == [1]

        (
            spark.sql("SELECT 3 AS id")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
            .option("overwriteSchema", "false")
            .saveAsTable(table)
        )
        assert [row.id for row in spark.table(table).collect()] == [3]
        assert _latest_metadata(table_dir) == metadata
        props = {row.key: row.value for row in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
        assert props["custom.keep"] == "yes"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("api", "option", "value"),
    [
        ("sql", "replaceWhere", "id = 1"),
        ("sql", "replace_where", "id = 1"),
        ("v2", "replaceWhere", "id = 1"),
        ("ddl", "replaceWhere", "id = 1"),
        ("ddl", "replace_where", "id = 1"),
        ("sql", "replaceUsing", "id"),
        ("sql", "replaceOn", "target.id = source.id"),
        ("ddl", "replaceUsing", "id"),
        ("ddl", "replaceOn", "true"),
    ],
)
def test_memory_delta_staged_replace_rejects_ignored_predicate(
    spark: SparkSession, tmp_path: Path, api: str, option: str, value: str
) -> None:
    table = "default.delta_replace_where"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta LOCATION '{location}'")
        spark.sql(f"INSERT INTO {table} VALUES (1), (2)")
        before = _delta_log_commits(table_dir)
        error = (
            "replaceWhere"
            if option.lower() in {"replacewhere", "replace_where"}
            else "DELTA_DFV2_CREATE_REPLACE_INCOMPATIBLE_REPLACE_ON_OR_USING"
        )
        if api != "v2":
            definition = "(id INT)" if api == "ddl" else ""
            query = "" if api == "ddl" else "AS SELECT 1 AS id"
            sql = f"REPLACE TABLE {table} {definition} USING delta OPTIONS ({option}='{value}') {query}"
            with pytest.raises(PySparkException, match=error):
                spark.sql(sql).collect()
        else:
            writer = spark.sql("SELECT 1 AS id").writeTo(table).using("delta").option(option, value)
            with pytest.raises(PySparkException, match=error):
                writer.replace()
        assert _delta_log_commits(table_dir) == before
        assert [row.id for row in spark.table(table).orderBy("id").collect()] == [1, 2]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("kind", "option", "value"),
    [
        ("ddl", "replaceWhere", "id = 1"),
        ("ddl", "replace_where", "id = 1"),
        ("rtas", "replaceWhere", "id = 1"),
        ("rtas", "replace_where", "id = 1"),
        ("ddl", "replaceOn", "true"),
        ("ddl", "replaceUsing", "id"),
        ("rtas", "replaceOn", "target.id = source.id"),
        ("rtas", "replaceUsing", "id"),
    ],
)
def test_memory_delta_create_or_replace_missing_table_rejects_predicate_options(
    spark: SparkSession, tmp_path: Path, kind: str, option: str, value: str
) -> None:
    table = "default.delta_replace_missing_predicate_option"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    try:
        error = (
            "replaceWhere"
            if option.lower() in {"replacewhere", "replace_where"}
            else "DELTA_DFV2_CREATE_REPLACE_INCOMPATIBLE_REPLACE_ON_OR_USING"
        )
        if kind == "ddl":
            sql = (
                f"CREATE OR REPLACE TABLE {table} (id INT) USING delta "
                f"LOCATION '{location}' OPTIONS ({option}='{value}')"
            )
        else:
            sql = (
                f"CREATE OR REPLACE TABLE {table} USING delta "
                f"LOCATION '{location}' OPTIONS ({option}='{value}') AS SELECT 1 AS id"
            )
        with pytest.raises(PySparkException, match=error):
            spark.sql(sql).collect()
        assert not spark.catalog.tableExists(table)
        assert not table_dir.exists()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("kind", ["ddl", "rtas"])
def test_memory_delta_replace_enabling_in_commit_timestamps_syncs_catalog_properties(
    spark: SparkSession, tmp_path: Path, kind: str
) -> None:
    table = f"default.delta_replace_ict_sync_{kind}"
    table_dir = tmp_path / f"target_{kind}"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta LOCATION '{location}'")
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        if kind == "ddl":
            spark.sql(
                f"REPLACE TABLE {table} (id BIGINT) USING delta "
                "TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'true')"
            ).collect()
        else:
            spark.sql(
                f"REPLACE TABLE {table} USING delta "
                "TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'true') "
                "AS SELECT CAST(2 AS BIGINT) AS id"
            ).collect()

        log_config = _latest_metadata(table_dir)["configuration"]
        enablement_version = log_config["delta.inCommitTimestampEnablementVersion"]
        enablement_timestamp = log_config["delta.inCommitTimestampEnablementTimestamp"]
        assert enablement_version == "2"

        table_props = _describe_extended_map(spark, table)["Table Properties"]
        assert "delta.enableInCommitTimestamps=true" in table_props
        assert f"delta.inCommitTimestampEnablementVersion={enablement_version}" in table_props
        assert f"delta.inCommitTimestampEnablementTimestamp={enablement_timestamp}" in table_props

        # A subsequent replacement keeping ICT enabled retains the original enablement metadata in the catalog.
        if kind == "ddl":
            spark.sql(
                f"REPLACE TABLE {table} (k STRING) USING delta "
                "TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'true')"
            ).collect()
        else:
            spark.sql(
                f"REPLACE TABLE {table} USING delta "
                "TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'true') "
                "AS SELECT 'ok' AS k"
            ).collect()

        log_config_after = _latest_metadata(table_dir)["configuration"]
        assert log_config_after["delta.inCommitTimestampEnablementVersion"] == enablement_version
        assert log_config_after["delta.inCommitTimestampEnablementTimestamp"] == enablement_timestamp
        table_props_after = _describe_extended_map(spark, table)["Table Properties"]
        assert f"delta.inCommitTimestampEnablementVersion={enablement_version}" in table_props_after
        assert f"delta.inCommitTimestampEnablementTimestamp={enablement_timestamp}" in table_props_after
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("statement", ["REPLACE", "CREATE OR REPLACE"])
def test_memory_delta_replace_query_columns_are_nullable(spark: SparkSession, tmp_path: Path, statement: str) -> None:
    table = "default.delta_replace_nullable"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    try:
        if statement == "REPLACE":
            spark.sql(f"CREATE TABLE {table} (id INT NOT NULL) USING delta LOCATION '{location}'")
        spark.sql(
            f"{statement} TABLE {table} USING delta LOCATION '{location}' "
            "AS SELECT 1 AS k, named_struct('x', 2) AS nested"
        )
        fields = json.loads(_latest_metadata(table_dir)["schemaString"])["fields"]
        assert [field["nullable"] for field in fields] == [True, True]
        assert fields[1]["type"]["fields"][0]["nullable"] is True
        spark.sql(f"INSERT INTO {table} SELECT CAST(NULL AS INT), named_struct('x', CAST(NULL AS INT))")
        spark.sql(f"INSERT INTO {table} VALUES (3, NULL)")
        rows = spark.table(table).orderBy("k").collect()
        assert [row.k for row in rows] == [None, 1, 3]
        assert rows[0].nested.x is None
        assert rows[1].nested.x == 2
        assert rows[2].nested is None
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("schema", "query", "overwrite_schema", "error"),
    [
        ("k INT", "-1 AS k", False, "DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"),
        ("k INT", "-1 AS k", True, "DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"),
        ("k INT, z INT GENERATED ALWAYS AS (k + 1)", "7 AS k, 9 AS z", False, "DELTA_GENERATED_COLUMNS_VALUE_MISMATCH"),
        (
            "k BIGINT GENERATED ALWAYS AS IDENTITY, z INT",
            "CAST(5 AS BIGINT) AS k, 3 AS z",
            False,
            "GENERATED ALWAYS AS IDENTITY",
        ),
        (
            "k BIGINT GENERATED ALWAYS AS IDENTITY, z INT",
            "CAST(5 AS BIGINT) AS k, 3 AS z",
            True,
            "GENERATED ALWAYS AS IDENTITY",
        ),
    ],
)
def test_memory_delta_overwrite_unregistered_table_constraints(
    spark: SparkSession, tmp_path: Path, *, schema: str, query: str, overwrite_schema: bool, error: str
) -> None:
    table = "default.delta_overwrite_constrained"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    properties = "TBLPROPERTIES ('delta.constraints.positive' = 'k > 0')" if schema == "k INT" else ""
    try:
        spark.sql(f"CREATE TABLE {table} ({schema}) USING delta LOCATION '{location}' {properties}")
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        original = spark.table(table).collect()
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)

        writer = spark.sql(f"SELECT {query}").write.format("delta").mode("overwrite").option("path", str(table_dir))
        if overwrite_schema:
            writer = writer.option("overwriteSchema", "true")
        with pytest.raises(PySparkException, match=error):
            writer.saveAsTable(table)
        assert not spark.catalog.tableExists(table)
        assert _delta_log_commits(table_dir) == commits
        assert spark.read.format("delta").load(str(table_dir)).collect() == original
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_memory_delta_overwrite_unregistered_table_schema(spark: SparkSession, tmp_path: Path) -> None:
    table = "default.delta_overwrite_schema"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(f"CREATE TABLE {table} (k INT, z INT GENERATED ALWAYS AS (k + 1)) USING delta LOCATION '{location}'")
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        spark.sql(f"DROP TABLE {table}")
        (
            spark.sql("SELECT 7 AS k, 9 AS z")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
            .option("overwriteSchema", "true")
            .saveAsTable(table)
        )
        fields = json.loads(_latest_metadata(table_dir)["schemaString"])["fields"]
        assert [field["nullable"] for field in fields] == [True, True]
        assert "delta.generationExpression" not in fields[1]["metadata"]
        spark.sql(f"INSERT INTO {table} VALUES (8, NULL)")
        assert [row.z for row in spark.table(table).orderBy("k").collect()] == [9, None]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("override", [None, "static"])
def test_memory_delta_overwrite_unregistered_partition_mode(
    spark: SparkSession, tmp_path: Path, override: str | None
) -> None:
    table = "default.delta_overwrite_partition_mode"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    setting = "spark.sql.sources.partitionOverwriteMode"
    previous = spark.conf.get(setting)
    try:
        spark.sql(f"CREATE TABLE {table} (k INT, p INT) USING delta PARTITIONED BY (p) LOCATION '{location}'")
        spark.sql(f"INSERT INTO {table} VALUES (1, 1), (2, 2)")
        spark.sql(f"DROP TABLE {table}")
        spark.conf.set(setting, "DYNAMIC")
        writer = (
            spark.sql("SELECT 9 AS k, 1 AS p")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
            .partitionBy("p")
        )
        if override:
            writer = writer.option("partitionOverwriteMode", override)
        writer.saveAsTable(table)
        expected = [(9, 1), (2, 2)] if override is None else [(9, 1)]
        assert [(row.k, row.p) for row in spark.table(table).orderBy("p").collect()] == expected
    finally:
        spark.conf.set(setting, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("feature", "definition", "provided", "expected"),
    [
        ("generated", "p INT GENERATED ALWAYS AS (k + 1)", "", 10),
        ("generated", "p INT GENERATED ALWAYS AS (k + 1)", ", 10 AS p", 10),
        ("identity", "p BIGINT GENERATED ALWAYS AS IDENTITY", "", 3),
        ("default", "p INT DEFAULT 7", "", 7),
    ],
)
def test_memory_delta_overwrite_unregistered_merge_schema(
    spark: SparkSession, tmp_path: Path, feature: str, definition: str, provided: str, expected: int
) -> None:
    table = "default.delta_merge_features"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    properties = "TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported')" if feature == "default" else ""
    try:
        spark.sql(f"CREATE TABLE {table} (k INT, {definition}) USING delta LOCATION '{location}' {properties}")
        spark.sql(f"INSERT INTO {table} (k) VALUES (1), (2)")
        spark.sql(f"DROP TABLE {table}")
        (
            spark.sql(f"SELECT 9 AS k{provided}, 5 AS extra")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
            .option("mergeSchema", "true")
            .saveAsTable(table)
        )
        fields = json.loads(_latest_metadata(table_dir)["schemaString"])["fields"]
        assert [field["name"] for field in fields] == ["k", "p", "extra"]
        assert fields[2]["nullable"] is True
        spark.sql(f"INSERT INTO {table} (k) VALUES (11)")
        next_value = {"generated": 12, "identity": 4, "default": 7}[feature]
        assert [(row.k, row.p, row.extra) for row in spark.table(table).orderBy("k").collect()] == [
            (9, expected, 5),
            (11, next_value, None),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("mode", ["static", "dynamic"])
def test_memory_delta_empty_overwrite_registers_existing_log(spark: SparkSession, tmp_path: Path, mode: str) -> None:
    table = "default.delta_empty_overwrite"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    partitioning = "PARTITIONED BY (p)" if mode == "dynamic" else ""
    try:
        spark.sql(
            f"CREATE TABLE {table} (k INT, p INT) USING delta {partitioning} LOCATION '{location}' "
            "TBLPROPERTIES ('custom.keep'='yes')"
        )
        if mode == "dynamic":
            spark.sql(f"INSERT INTO {table} VALUES (1, 2), (2, 3)")
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)
        (
            spark.sql("SELECT 1 AS k, 8 AS p WHERE false")
            .write.format("delta")
            .mode("overwrite")
            .option("partitionOverwriteMode", mode)
            .option("path", str(table_dir))
            .saveAsTable(table)
        )
        assert _delta_log_commits(table_dir) == commits
        assert spark.table(table).columns == ["k", "p"]
        expected = [(1, 2), (2, 3)] if mode == "dynamic" else []
        assert [(row.k, row.p) for row in spark.table(table).orderBy("k").collect()] == expected
        props = {row.key: row.value for row in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
        assert props["custom.keep"] == "yes"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("definition", "query", "merge_schema"),
    [
        ("p INT GENERATED ALWAYS AS (k + 1)", "CAST(1.6 AS DOUBLE) AS k, 4 AS extra", True),
        ("p INT GENERATED ALWAYS AS (k + 1)", "'123' AS k", True),
        ("p INT GENERATED ALWAYS AS (k + 1)", "CAST(7 AS BIGINT) AS k", False),
        ("p INT DEFAULT 7", "CAST(1.6 AS DOUBLE) AS k", False),
        ("p BIGINT GENERATED ALWAYS AS IDENTITY", "CAST(1.6 AS DOUBLE) AS k", True),
    ],
)
def test_memory_delta_overwrite_rejects_incompatible_column_types(
    spark: SparkSession, tmp_path: Path, *, definition: str, query: str, merge_schema: bool
) -> None:
    table = "default.delta_overwrite_types"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    properties = "TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported')" if "DEFAULT" in definition else ""
    try:
        spark.sql(f"CREATE TABLE {table} (k INT, {definition}) USING delta LOCATION '{location}' {properties}")
        spark.sql(f"INSERT INTO {table} (k) VALUES (5)")
        original = spark.table(table).collect()
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)
        writer = spark.sql(f"SELECT {query}").write.format("delta").mode("overwrite").option("path", str(table_dir))
        error = (
            "DELTA_GENERATED_COLUMNS_DATA_TYPE_MISMATCH" if "AS (k" in definition else "DELTA_FAILED_TO_MERGE_FIELDS"
        )
        with pytest.raises(PySparkException, match=error):
            writer.option("mergeSchema", merge_schema).saveAsTable(table)
        assert not spark.catalog.tableExists(table)
        assert _delta_log_commits(table_dir) == commits
        assert spark.read.format("delta").load(str(table_dir)).collect() == original
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_memory_delta_overwrite_check_constraint_with_omitted_column(spark: SparkSession, tmp_path: Path) -> None:
    table = "default.delta_overwrite_check"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"CREATE TABLE {table} (k INT, p INT) USING delta LOCATION '{location}' "
            "TBLPROPERTIES ('delta.constraints.positive'='k > 0')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 2)")
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)
        writer = (
            spark.sql("SELECT CAST(9.6 AS DOUBLE) AS k, 2 AS p")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
        )
        with pytest.raises(PySparkException, match="DELTA_CONSTRAINT_DATA_TYPE_MISMATCH"):
            writer.saveAsTable(table)
        assert not spark.catalog.tableExists(table)
        assert _delta_log_commits(table_dir) == commits
        spark.sql("SELECT 9 AS k").write.format("delta").mode("overwrite").option("path", str(table_dir)).saveAsTable(
            table
        )
        assert [(row.k, row.p) for row in spark.table(table).collect()] == [(9, None)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("definition", "query", "expected"),
    [
        ("DEFAULT 7", "named_struct('B', 13, 'a', 11)", 7),
        ("GENERATED ALWAYS AS (k.b + 2)", "named_struct('A', 11, 'B', 13)", 15),
    ],
)
def test_memory_delta_overwrite_normalizes_nested_names_before_column_expressions(
    spark: SparkSession, tmp_path: Path, definition: str, query: str, expected: int
) -> None:
    table = "default.delta_overwrite_nested"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    properties = "TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported')" if "DEFAULT" in definition else ""
    try:
        spark.sql(
            f"CREATE TABLE {table} (k STRUCT<a:INT,b:INT>, v INT {definition}) USING delta "
            f"LOCATION '{location}' {properties}"
        )
        spark.sql(f"INSERT INTO {table} VALUES (named_struct('a', 2, 'b', 4), 6)")
        spark.sql(f"DROP TABLE {table}")
        (
            spark.sql(f"SELECT {query} AS k")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
            .saveAsTable(table)
        )
        assert [(row.k.a, row.k.b, row.v) for row in spark.table(table).collect()] == [(11, 13, expected)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("name", "supplied", "case_sensitive", "accepted"),
    [("é", "É", False, False), ("id", "ID", True, True), ("id", "id", True, False)],
)
def test_memory_delta_overwrite_schema_identity_name_resolution(
    spark: SparkSession, tmp_path: Path, *, name: str, supplied: str, case_sensitive: bool, accepted: bool
) -> None:
    table = "default.delta_overwrite_identity_names"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    setting = "spark.sql.caseSensitive"
    previous = spark.conf.get(setting)
    try:
        spark.conf.set(setting, str(case_sensitive).lower())
        spark.sql(
            f"CREATE TABLE {table} (`{name}` BIGINT GENERATED ALWAYS AS IDENTITY, k INT) "
            f"USING delta LOCATION '{location}'"
        )
        spark.sql(f"INSERT INTO {table} (k) VALUES (5)")
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)
        writer = (
            spark.sql(f"SELECT CAST(9 AS BIGINT) AS `{supplied}`, 8 AS k")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
            .option("overwriteSchema", "true")
        )
        if accepted:
            writer.saveAsTable(table)
            assert spark.table(table).columns == [supplied, "k"]
            assert [tuple(row) for row in spark.table(table).collect()] == [(9, 8)]
        else:
            with pytest.raises(PySparkException, match="DELTA_IDENTITY_COLUMNS_EXPLICIT_INSERT_NOT_SUPPORTED"):
                writer.saveAsTable(table)
            assert not spark.catalog.tableExists(table)
            assert _delta_log_commits(table_dir) == commits
            assert [tuple(row) for row in spark.read.format("delta").load(str(table_dir)).collect()] == [(1, 5)]
    finally:
        spark.conf.set(setting, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("data_type", "value", "key"),
    [
        ("ARRAY<STRUCT<a:INT,b:INT>>", "array(named_struct('B',13))", 0),
        ("MAP<STRING,STRUCT<a:INT,b:INT>>", "map('x',named_struct('B',13))", "x"),
    ],
)
def test_memory_delta_overwrite_omitted_nested_fields_in_collections(
    spark: SparkSession, tmp_path: Path, data_type: str, value: str, key: str | int
) -> None:
    table = "default.delta_overwrite_collections"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"CREATE TABLE {table} (k {data_type}, v INT DEFAULT 7) USING delta LOCATION '{location}' "
            "TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (NULL, 4)")
        spark.sql(f"DROP TABLE {table}")
        (
            spark.sql(f"SELECT {value} AS k")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
            .saveAsTable(table)
        )
        assert [(row.k[key].a, row.k[key].b, row.v) for row in spark.table(table).collect()] == [(None, 13, 7)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(("mode", "merge_schema"), [("static", False), ("dynamic", True)])
def test_memory_delta_overwrite_requires_partition_column_before_defaults(
    spark: SparkSession, tmp_path: Path, *, mode: str, merge_schema: bool
) -> None:
    table = "default.delta_overwrite_partition_required"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"CREATE TABLE {table} (k INT, p INT, v INT DEFAULT 7) USING delta "
            f"PARTITIONED BY (p) LOCATION '{location}' TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 1, 7), (2, 2, 7)")
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)
        writer = (
            spark.sql("SELECT 11 AS k")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
            .option("partitionOverwriteMode", mode)
            .option("mergeSchema", merge_schema)
        )
        with pytest.raises(PySparkException, match="DELTA_PARTITION_COLUMN_NOT_FOUND"):
            writer.saveAsTable(table)
        assert not spark.catalog.tableExists(table)
        assert _delta_log_commits(table_dir) == commits
        rows = spark.read.format("delta").load(str(table_dir)).orderBy("k").collect()
        assert [(r.k, r.p, r.v) for r in rows] == [(1, 1, 7), (2, 2, 7)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(("expression", "expected"), [("DEFAULT 42", 42), ("GENERATED ALWAYS AS (k + 1)", 12)])
def test_memory_delta_overwrite_computes_partition_column(
    spark: SparkSession, tmp_path: Path, expression: str, expected: int
) -> None:
    table = "default.delta_overwrite_partition_expression"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    properties = "TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported')" if "DEFAULT" in expression else ""
    try:
        spark.sql(
            f"CREATE TABLE {table} (k INT, p INT {expression}, v INT) USING delta "
            f"PARTITIONED BY (p) LOCATION '{location}' {properties}"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 2, 7)")
        spark.sql(f"DROP TABLE {table}")
        (
            spark.sql("SELECT 11 AS k, 14 AS v")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
            .saveAsTable(table)
        )
        assert [(r.k, r.p, r.v) for r in spark.table(table).collect()] == [(11, expected, 14)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_memory_delta_overwrite_merge_schema_unicode_name(spark: SparkSession, tmp_path: Path) -> None:
    table = "default.delta_overwrite_unicode"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"CREATE TABLE {table} (`é` STRING, v INT DEFAULT 7) USING delta LOCATION '{location}' "
            "TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported')"
        )
        spark.sql(f"INSERT INTO {table} VALUES ('old', 4)")
        spark.sql(f"DROP TABLE {table}")
        (
            spark.sql("SELECT 'abc' AS `É`, 42 AS temp")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
            .option("mergeSchema", "true")
            .saveAsTable(table)
        )
        assert spark.table(table).columns == ["é", "v", "temp"]
        assert [tuple(row) for row in spark.table(table).collect()] == [("abc", 7, 42)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("definition", "query", "partitioned", "error", "expected"),
    [
        ("k INT, p INT", "3 AS k, NULL AS p", True, "DELTA_PARTITION_COLUMN_NOT_FOUND", None),
        ("k INT, p INT", "NULL AS k, 3 AS p", True, "DELTA_NON_PARTITION_COLUMN_ABSENT", None),
        ("k INT, p INT", "3 AS p", True, "DELTA_NON_PARTITION_COLUMN_ABSENT", None),
        ("k INT, p INT", "NULL AS k, NULL AS p", False, "Cannot write a schema with an empty group", None),
        ("k INT, p INT", "3 AS k, CAST(NULL AS INT) AS p", True, None, (3, None)),
        ("k INT, p INT DEFAULT 7", "3 AS k, NULL AS p", True, "DELTA_PARTITION_COLUMN_NOT_FOUND", None),
        (
            "k INT, p INT GENERATED ALWAYS AS (k)",
            "3 AS k, NULL AS p",
            True,
            "DELTA_PARTITION_COLUMN_NOT_FOUND",
            None,
        ),
        (
            "k INT DEFAULT 7, p INT",
            "NULL AS k, 3 AS p",
            True,
            "DELTA_NON_PARTITION_COLUMN_ABSENT.NULL_TYPE_COLUMNS_DROPPED",
            None,
        ),
        ("k INT DEFAULT 7, p INT", "NULL AS k, NULL AS p", False, "Cannot write a schema with an empty group", None),
        ("k INT, p INT DEFAULT 7", "3 AS k, CAST(NULL AS INT) AS p", True, None, (3, None)),
        ("k INT DEFAULT 7, p INT", "CAST(NULL AS INT) AS k, 3 AS p", True, None, (None, 3)),
        ("k INT DEFAULT 7, p INT", "3 AS p", True, None, (7, 3)),
    ],
)
def test_memory_delta_overwrite_distinguishes_null_type_from_omission(
    spark: SparkSession,
    tmp_path: Path,
    *,
    definition: str,
    query: str,
    partitioned: bool,
    error: str | None,
    expected: tuple[int | None, int | None] | None,
) -> None:
    table = "default.delta_overwrite_null_type"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    partitioning = "PARTITIONED BY (p)" if partitioned else ""
    properties = "TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported')" if "DEFAULT" in definition else ""
    try:
        spark.sql(f"CREATE TABLE {table} ({definition}) USING delta {partitioning} LOCATION '{location}' {properties}")
        spark.sql(f"INSERT INTO {table} VALUES (1, 1), (2, 2)")
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)
        writer = spark.sql(f"SELECT {query}").write.format("delta").mode("overwrite").option("path", str(table_dir))
        if error:
            with pytest.raises(PySparkException, match=error):
                writer.saveAsTable(table)
            assert not spark.catalog.tableExists(table)
            assert _delta_log_commits(table_dir) == commits
            rows = spark.read.format("delta").load(str(table_dir)).orderBy("k").collect()
            assert [(r.k, r.p) for r in rows] == [(1, 1), (2, 2)]
        else:
            writer.saveAsTable(table)
            assert [(r.k, r.p) for r in spark.table(table).collect()] == [expected]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("definition", "values", "query", "merge_schema", "expected"),
    [
        (
            "k STRUCT<a:INT,b:INT>, v INT GENERATED ALWAYS AS (k.a + 1)",
            "NULL, NULL",
            "named_struct('B',13) AS k",
            False,
            None,
        ),
        (
            "k STRUCT<a:INT,b:INT>, v INT GENERATED ALWAYS AS (k.b + 1)",
            "NULL, NULL",
            "named_struct('B',13) AS k",
            False,
            14,
        ),
        ("k INT, a INT, v INT GENERATED ALWAYS AS (k + a)", "1, 2, 3", "11 AS k", False, None),
        ("k INT, a INT, v INT GENERATED ALWAYS AS (k + a)", "1, 2, 3", "11 AS k", True, None),
        ("k INT, a INT DEFAULT 7, v INT GENERATED ALWAYS AS (k + a)", "1, 2, 3", "11 AS k", True, 18),
    ],
)
def test_memory_delta_overwrite_checks_generated_dependencies_before_padding(
    spark: SparkSession,
    tmp_path: Path,
    *,
    definition: str,
    values: str,
    query: str,
    merge_schema: bool,
    expected: int | None,
) -> None:
    table = "default.delta_overwrite_dependency"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    properties = "TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported')" if "DEFAULT" in definition else ""
    try:
        spark.sql(f"CREATE TABLE {table} ({definition}) USING delta LOCATION '{location}' {properties}")
        spark.sql(f"INSERT INTO {table} VALUES ({values})")
        original = spark.table(table).collect()
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)
        writer = (
            spark.sql(f"SELECT {query}")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
            .option("mergeSchema", merge_schema)
        )
        if expected is None:
            with pytest.raises(PySparkException, match="missing from the schema"):
                writer.saveAsTable(table)
            assert not spark.catalog.tableExists(table)
            assert _delta_log_commits(table_dir) == commits
            assert spark.read.format("delta").load(str(table_dir)).collect() == original
        else:
            writer.saveAsTable(table)
            assert [row.v for row in spark.table(table).collect()] == [expected]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("data_type", "query", "merge_schema"),
    [
        ("STRUCT<a:INT,b:INT>", "named_struct('a',NULL) AS k", False),
        ("STRUCT<a:INT,b:INT>", "named_struct('a',NULL) AS k", True),
        ("STRUCT<a:INT,b:INT>", "named_struct('a',NULL) AS k, 5 AS v", False),
        ("STRUCT<a:INT,b:INT>", "named_struct('a',NULL,'b',NULL) AS k, 5 AS v", True),
        ("STRUCT<a:STRUCT<c:INT>,b:INT>", "named_struct('a',named_struct('c',NULL),'b',3) AS k", False),
    ],
)
def test_memory_delta_overwrite_rejects_nested_empty_group(
    spark: SparkSession, tmp_path: Path, *, data_type: str, query: str, merge_schema: bool
) -> None:
    table = "default.delta_overwrite_nested_empty"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    default = "" if "AS v" in query else "DEFAULT 7"
    properties = "TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported')" if default else ""
    try:
        spark.sql(
            f"CREATE TABLE {table} (k {data_type}, v INT {default}) USING delta LOCATION '{location}' {properties}"
        )
        spark.sql(f"INSERT INTO {table} VALUES (NULL, 4)")
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)
        writer = (
            spark.sql(f"SELECT {query}")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
            .option("mergeSchema", merge_schema)
        )
        with pytest.raises(PySparkException, match="Cannot write a schema with an empty group"):
            writer.saveAsTable(table)
        assert not spark.catalog.tableExists(table)
        assert _delta_log_commits(table_dir) == commits
        rows = spark.read.format("delta").load(str(table_dir)).collect()
        assert [(row.k, row.v) for row in rows] == [(None, 4)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("named_struct('a', CAST(NULL AS INT))", (None, None)),
        ("named_struct('a', NULL, 'b', 2)", (None, 2)),
        ("NULL", None),
    ],
)
def test_memory_delta_overwrite_accepts_nested_nulls(
    spark: SparkSession, tmp_path: Path, value: str, expected: tuple[None, int | None] | None
) -> None:
    table = "default.delta_overwrite_nested_null"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"CREATE TABLE {table} (k STRUCT<a:INT,b:INT>, v INT DEFAULT 7) USING delta LOCATION '{location}' "
            "TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported')"
        )
        spark.sql(f"DROP TABLE {table}")
        (
            spark.sql(f"SELECT {value} AS k")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
            .saveAsTable(table)
        )
        assert [(tuple(row.k) if row.k is not None else None, row.v) for row in spark.table(table).collect()] == [
            (expected, 7)
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("query", "merge_schema", "error"),
    [
        ("CAST(2 AS SMALLINT) AS k, 3 AS z", False, "DELTA_GENERATED_COLUMNS_DATA_TYPE_MISMATCH"),
        ("CAST(2 AS TINYINT) AS k, 3 AS v, 3 AS z", True, "DELTA_GENERATED_COLUMNS_DATA_TYPE_MISMATCH"),
        ("NULL AS k, CAST(NULL AS INT) AS v, 3 AS z", False, "DELTA_GENERATED_COLUMNS_DATA_TYPE_MISMATCH"),
        ("2 AS k, CAST(3 AS SMALLINT) AS z", False, None),
        ("2 AS k, CAST(3 AS SMALLINT) AS v, 3 AS z", True, None),
    ],
)
def test_memory_delta_overwrite_type_changes_on_generated_dependencies(
    spark: SparkSession, tmp_path: Path, *, query: str, merge_schema: bool, error: str | None
) -> None:
    table = "default.delta_overwrite_generated_dependency_type"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"CREATE TABLE {table} (k INT, v INT GENERATED ALWAYS AS (k + 1), z INT) USING delta LOCATION '{location}'"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 2, 3)")
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)
        writer = (
            spark.sql(f"SELECT {query}")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
            .option("mergeSchema", merge_schema)
        )
        if error:
            with pytest.raises(PySparkException, match=error):
                writer.saveAsTable(table)
            assert not spark.catalog.tableExists(table)
            assert _delta_log_commits(table_dir) == commits
            rows = spark.read.format("delta").load(str(table_dir)).collect()
            assert [tuple(row) for row in rows] == [(1, 2, 3)]
        else:
            writer.saveAsTable(table)
            assert [tuple(row) for row in spark.table(table).collect()] == [(2, 3, 3)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(("merge_schema", "with_default"), [(False, False), (True, True)])
def test_memory_delta_overwrite_type_changes_on_check_dependencies(
    spark: SparkSession, tmp_path: Path, *, merge_schema: bool, with_default: bool
) -> None:
    table = "default.delta_overwrite_check_dependency_type"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    default = ", v INT DEFAULT 9" if with_default else ""
    feature = ", 'delta.feature.allowColumnDefaults'='supported'" if with_default else ""
    try:
        spark.sql(
            f"CREATE TABLE {table} (k STRUCT<a:INT,b:INT>{default}) USING delta LOCATION '{location}' "
            f"TBLPROPERTIES ('delta.constraints.positive'='k.a > 0'{feature})"
        )
        spark.sql(f"INSERT INTO {table} (k) VALUES (named_struct('a',1,'b',2))")
        original = spark.table(table).collect()
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)

        def overwrite(a: str, b: str) -> None:
            (
                spark.sql(f"SELECT named_struct('a',{a},'b',{b}) AS k")
                .write.format("delta")
                .mode("overwrite")
                .option("path", str(table_dir))
                .option("mergeSchema", merge_schema)
                .saveAsTable(table)
            )

        with pytest.raises(PySparkException, match="DELTA_CONSTRAINT_DATA_TYPE_MISMATCH"):
            overwrite("CAST(3 AS SMALLINT)", "4")
        assert not spark.catalog.tableExists(table)
        assert _delta_log_commits(table_dir) == commits
        assert spark.read.format("delta").load(str(table_dir)).collect() == original
        overwrite("3", "CAST(4 AS SMALLINT)")
        assert [(row.k.a, row.k.b) for row in spark.table(table).collect()] == [(3, 4)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("data_type", "access", "value"),
    [
        ("STRUCT<x:INT,y:INT>", "a['x']", "{}"),
        ("ARRAY<STRUCT<x:INT,y:INT>>", "a[0].x", "array({})"),
        ("MAP<STRING,STRUCT<x:INT,y:INT>>", "a['foo'].x", "map('foo',{})"),
        ("MAP<STRING,STRUCT<x:INT,y:INT>>", "a.foo.x", "map('foo',{})"),
    ],
)
def test_memory_delta_overwrite_type_changes_on_extracted_fields(
    spark: SparkSession, tmp_path: Path, data_type: str, access: str, value: str
) -> None:
    table = "default.delta_overwrite_extracted_dependency"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"CREATE TABLE {table} (a {data_type}) USING delta LOCATION '{location}' "
            f'TBLPROPERTIES ("delta.constraints.positive"="{access} > 0")'
        )
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)

        def overwrite(x: str, y: str) -> None:
            expr = value.format(f"named_struct('x',{x},'y',{y})")
            (
                spark.sql(f"SELECT {expr} AS a")
                .write.format("delta")
                .mode("overwrite")
                .option("path", str(table_dir))
                .saveAsTable(table)
            )

        with pytest.raises(PySparkException, match="DELTA_CONSTRAINT_DATA_TYPE_MISMATCH"):
            overwrite("CAST(3 AS SMALLINT)", "4")
        assert not spark.catalog.tableExists(table)
        assert _delta_log_commits(table_dir) == commits
        overwrite("3", "CAST(4 AS SMALLINT)")
        assert spark.table(table).count() == 1
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(("expression", "captured"), [("x -> x < k", True), ("k -> k > 0", False)])
def test_memory_delta_overwrite_lambda_dependency(
    spark: SparkSession, tmp_path: Path, *, expression: str, captured: bool
) -> None:
    table = "default.delta_overwrite_lambda_dependency"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"CREATE TABLE {table} (k INT, arr ARRAY<INT>) USING delta LOCATION '{location}' "
            f"TBLPROPERTIES ('delta.constraints.good'='forall(arr, {expression})')"
        )
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)
        writer = (
            spark.sql("SELECT CAST(4 AS SMALLINT) AS k, ARRAY(1,2) AS arr")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
        )
        if captured:
            with pytest.raises(PySparkException, match="DELTA_CONSTRAINT_DATA_TYPE_MISMATCH"):
                writer.saveAsTable(table)
            assert not spark.catalog.tableExists(table)
            assert _delta_log_commits(table_dir) == commits
        else:
            writer.saveAsTable(table)
            assert [(r.k, r.arr) for r in spark.table(table).collect()] == [(4, [1, 2])]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("merge_schema", [True, False])
def test_delta_path_overwrite_retry_after_partition_change(
    spark: SparkSession, tmp_path: Path, *, merge_schema: bool
) -> None:
    table_dir = tmp_path / "target"

    def overwrite(app: str | None, version: int) -> None:
        writer = spark.sql("SELECT 1 AS k").write.format("delta").mode("overwrite").option("mergeSchema", merge_schema)
        if app is not None:
            writer = writer.option("txnAppId", app).option("txnVersion", version)
        writer.save(str(table_dir))

    overwrite("original", 1)
    spark.sql("SELECT 2 AS k, 5 AS p").write.format("delta").mode("overwrite").option(
        "overwriteSchema", True
    ).partitionBy("p").save(str(table_dir))
    commits = _delta_log_commits(table_dir)
    errors = []
    for app, version in [(None, 1), ("other", 1), ("original", 2)]:
        with pytest.raises(PySparkException, match="DELTA_PARTITION_COLUMN_NOT_FOUND") as exc:
            overwrite(app, version)
        errors.append((type(exc.value), str(exc.value)))
        assert _delta_log_commits(table_dir) == commits
    assert errors[0] == errors[1] == errors[2]
    for version in [1, 0]:
        overwrite("original", version)
        assert _delta_log_commits(table_dir) == commits
        assert spark.read.format("delta").load(str(table_dir)).collect() == [(2, 5)]


def test_memory_delta_overwrite_retry_after_adding_check_constraint(spark: SparkSession, tmp_path: Path) -> None:
    table = "default.delta_overwrite_retry_after_check"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))

    def overwrite(app: str | None, version: int) -> None:
        writer = (
            spark.sql("SELECT CAST(1 AS SMALLINT) AS k, 7 AS v")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
        )
        if app is not None:
            writer = writer.option("txnAppId", app).option("txnVersion", version)
        writer.saveAsTable(table)

    try:
        spark.sql(f"CREATE TABLE {table} (k INT, v INT) USING delta LOCATION '{location}'")
        spark.sql(f"DROP TABLE {table}")
        overwrite("first", 1)
        spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT pos CHECK (k > 0)")
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)
        errors = []
        for app, version in [(None, 1), ("other", 1), ("first", 2)]:
            with pytest.raises(PySparkException, match="DELTA_CONSTRAINT_DATA_TYPE_MISMATCH") as exc:
                overwrite(app, version)
            errors.append((type(exc.value), str(exc.value)))
            assert not spark.catalog.tableExists(table)
            assert _delta_log_commits(table_dir) == commits
        assert errors[0] == errors[1] == errors[2]
        overwrite("first", 1)
        assert [tuple(row) for row in spark.table(table).collect()] == [(1, 7)]
        assert _delta_log_commits(table_dir) == commits
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("definition", "query", "overwrite_schema", "columns"),
    [
        ("(k BIGINT GENERATED ALWAYS AS IDENTITY, v INT) USING delta", "1L k, 7 v", False, ["k", "v"]),
        (
            "(j INT DEFAULT 2, v INT) USING delta TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported')",
            "1 k, 7 v",
            False,
            ["j", "v"],
        ),
        ("(j INT, v INT GENERATED ALWAYS AS (j + 1), b INT) USING delta", "7 b", False, ["j", "v", "b"]),
        ("(j INT, b INT) USING delta TBLPROPERTIES ('delta.constraints.pos'='j > 0')", "7 b", True, ["j", "b"]),
    ],
)
def test_memory_delta_overwrite_retry_after_definition_change(
    spark: SparkSession, tmp_path: Path, *, definition: str, query: str, overwrite_schema: bool, columns: list[str]
) -> None:
    table = "default.delta_overwrite_retry_definition"
    table_dir = tmp_path / "target"

    def overwrite(app: str | None, version: int) -> None:
        writer = (
            spark.sql(f"SELECT {query}")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
            .option("overwriteSchema", overwrite_schema)
        )
        if app is not None:
            writer = writer.option("txnAppId", app).option("txnVersion", version)
        writer.saveAsTable(table)

    try:
        overwrite("original", 1)
        spark.sql(f"REPLACE TABLE {table} {definition}")
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)
        errors = []
        for app, version in [(None, 1), ("other", 1), ("original", 2)]:
            with pytest.raises(PySparkException) as exc:
                overwrite(app, version)
            errors.append((type(exc.value), str(exc.value)))
            assert not spark.catalog.tableExists(table)
            assert _delta_log_commits(table_dir) == commits
        assert errors[0] == errors[1] == errors[2]
        overwrite("original", 1)
        assert spark.table(table).columns == columns
        assert spark.table(table).collect() == []
        assert _delta_log_commits(table_dir) == commits
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("query", "constraint", "merge_schema", "default", "expected"),
    [
        ("named_struct('Y', 1) a, 5 b", "a.x IS NULL", False, "", ((None, 1), 5)),
        ("named_struct('Y', 1, 'Z', 13) a, 5 b", "a.x IS NULL", True, "", ((None, 1, 13), 5)),
        ("named_struct('Y', 1, 'Z', 13) a", "a.x IS NULL", True, "DEFAULT 9", ((None, 1, 13), 9)),
        ("named_struct('y', 1) a, 5 b", "a.x IS NOT NULL", True, "", "DELTA_VIOLATE_CONSTRAINT"),
        ("named_struct('y', 1) a, 5 b", "a['x'] IS NULL", True, "", "DELTA_INVALID_CHECK_CONSTRAINT_REFERENCES"),
        ("named_struct('y', 1) a", "a['x'] IS NULL", False, "DEFAULT 9", "DELTA_INVALID_CHECK_CONSTRAINT_REFERENCES"),
    ],
)
def test_memory_delta_overwrite_check_missing_struct_field(
    spark: SparkSession,
    tmp_path: Path,
    *,
    query: str,
    constraint: str,
    merge_schema: bool,
    default: str,
    expected: tuple | str,
) -> None:
    table = "default.delta_overwrite_nested_check"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(f"CREATE TABLE {table} (a STRUCT<x:INT,y:INT>, b INT {default}) USING delta LOCATION '{location}'")
        spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT pos CHECK ({constraint})")
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)
        writer = (
            spark.sql(f"SELECT {query}")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
            .option("mergeSchema", merge_schema)
        )
        if isinstance(expected, str):
            with pytest.raises(PySparkException, match=expected):
                writer.saveAsTable(table)
            assert not spark.catalog.tableExists(table)
            assert _delta_log_commits(table_dir) == commits
        else:
            writer.saveAsTable(table)
            assert spark.table(table).collect() == [expected]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(("stored", "supplied", "strict"), [("É", "é", False), ("K", "k", True)])
@pytest.mark.parametrize("nested", [False, True])
def test_memory_delta_overwrite_binds_check_to_supplied_case_variant(
    spark: SparkSession, tmp_path: Path, *, stored: str, supplied: str, strict: bool, nested: bool
) -> None:
    table = "default.delta_overwrite_check_case"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    definition = f"a STRUCT<`{stored}`:INT,y:INT>" if nested else f"`{stored}` INT"
    reference = f"a.`{stored}`" if nested else f"`{stored}`"
    previous = spark.conf.get("spark.sql.caseSensitive")

    def overwrite(value: int, *, merge: bool) -> None:
        projection = f"named_struct('{supplied}', {value}) a" if nested else f"{value} `{supplied}`"
        (
            spark.sql(f"SELECT {projection}, 5 b")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
            .option("mergeSchema", merge)
            .saveAsTable(table)
        )

    try:
        spark.conf.set("spark.sql.caseSensitive", strict)
        spark.sql(f"CREATE TABLE {table} ({definition}, b INT) USING delta LOCATION '{location}'")
        spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT pos CHECK ({reference} IS NULL OR {reference} > 0)")
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)
        for merge in (False, True):
            with pytest.raises(PySparkException, match="DELTA_VIOLATE_CONSTRAINT"):
                overwrite(-1, merge=merge)
            assert not spark.catalog.tableExists(table)
            assert _delta_log_commits(table_dir) == commits
        overwrite(1, merge=False)
        assert spark.table(table).collect() == [((1, None), 5) if nested else (1, 5)]
    finally:
        spark.conf.set("spark.sql.caseSensitive", previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("merge_schema", [False, True])
def test_memory_delta_overwrite_binds_nested_generation_in_strict_session(
    spark: SparkSession, tmp_path: Path, *, merge_schema: bool
) -> None:
    table = "default.delta_overwrite_nested_generation"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    previous = spark.conf.get("spark.sql.caseSensitive")
    try:
        spark.conf.set("spark.sql.caseSensitive", True)
        spark.sql(
            f"CREATE TABLE {table} (K STRUCT<X:INT,Y:INT>, b INT GENERATED ALWAYS AS (K.X + 1)) "
            f"USING delta LOCATION '{location}'"
        )
        spark.sql(f"DROP TABLE {table}")
        fields = "'x', 1, 'y', 2, 'z', 3" if merge_schema else "'x', 1, 'y', 2"
        (
            spark.sql(f"SELECT named_struct({fields}) k")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
            .option("mergeSchema", merge_schema)
            .saveAsTable(table)
        )
        (row,) = spark.table(table).collect()
        assert row.K.asDict() == ({"X": 1, "Y": 2, "z": 3} if merge_schema else {"X": 1, "Y": 2})
        assert row.b == 2
    finally:
        spark.conf.set("spark.sql.caseSensitive", previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("with_check", [False, True])
def test_memory_delta_overwrite_supplied_generation_with_omitted_struct_field(
    spark: SparkSession, tmp_path: Path, *, with_check: bool
) -> None:
    table = "default.delta_overwrite_supplied_generation"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))

    def overwrite(value: str) -> None:
        (
            spark.sql(f"SELECT named_struct('y', 1) a, {value} b, 5 c")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(table_dir))
            .option("mergeSchema", not with_check)
            .saveAsTable(table)
        )

    try:
        spark.sql(
            f"CREATE TABLE {table} (a STRUCT<x:INT,y:INT>, b INT GENERATED ALWAYS AS (a.x + 1), c INT) "
            f"USING delta LOCATION '{location}'"
        )
        if with_check:
            spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT pos CHECK (c > 0)")
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)
        with pytest.raises(PySparkException, match="DELTA_GENERATED_COLUMNS_VALUE_MISMATCH"):
            overwrite("4")
        assert not spark.catalog.tableExists(table)
        assert _delta_log_commits(table_dir) == commits
        overwrite("CAST(NULL AS INT)")
        assert spark.table(table).collect() == [((None, 1), None, 5)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("generated", [True, False])
def test_memory_delta_overwrite_compares_original_dependency_field_names(
    spark: SparkSession, tmp_path: Path, *, generated: bool
) -> None:
    table = "default.delta_overwrite_original_dependency_names"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    definition = "K STRUCT<X:INT>, b INT GENERATED ALWAYS AS (K.X + 1)" if generated else "K INT, b INT"

    def overwrite(name: str, expression: str) -> None:
        query = f"named_struct('{name}', {expression}) K" if generated else f"{expression} {name}, 2 b"
        spark.sql(f"SELECT {query}").write.format("delta").mode("overwrite").option("path", str(table_dir)).saveAsTable(
            table
        )

    try:
        spark.sql(f"CREATE TABLE {table} ({definition}) USING delta LOCATION '{location}'")
        if not generated:
            spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT pos CHECK (K > 0)")
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)
        name = "X" if generated else "K"
        with pytest.raises(PySparkException, match="DATA_TYPE_MISMATCH"):
            overwrite(name, "CAST(1 AS SMALLINT)")
        with pytest.raises(PySparkException):
            overwrite(name.lower(), "CAST(1.6 AS DOUBLE)")
        if not generated:
            with pytest.raises(PySparkException, match="DELTA_VIOLATE_CONSTRAINT"):
                overwrite("k", "CAST(-1 AS SMALLINT)")
        assert not spark.catalog.tableExists(table)
        assert _delta_log_commits(table_dir) == commits
        overwrite(name.lower(), "CAST(1 AS SMALLINT)")
        assert spark.table(table).collect() == [((1,), 2) if generated else (1, 2)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("data_type", "access", "wrap"),
    [
        ("STRUCT<x:INT,y:INT>", "a['x']", "{}"),
        ("ARRAY<STRUCT<x:INT,y:INT>>", "a[0].x", "array({})"),
    ],
)
def test_memory_delta_overwrite_rejects_missing_subscript_in_supplied_generation(
    spark: SparkSession, tmp_path: Path, data_type: str, access: str, wrap: str
) -> None:
    table = "default.delta_overwrite_supplied_subscript"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"CREATE TABLE {table} (a {data_type}, b INT GENERATED ALWAYS AS ({access} + 1), c INT) "
            f"USING delta LOCATION '{location}'"
        )
        seed = wrap.format("named_struct('x', 2, 'y', 3)")
        spark.sql(f"INSERT INTO {table} VALUES ({seed}, 3, 4)")
        original = spark.table(table).collect()
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)
        value = wrap.format("named_struct('y', 1)")
        with pytest.raises(PySparkException, match="missing or ambiguous field: x"):
            (
                spark.sql(f"SELECT {value} a, CAST(NULL AS INT) b, 5 c")
                .write.format("delta")
                .mode("overwrite")
                .option("path", str(table_dir))
                .saveAsTable(table)
            )
        assert not spark.catalog.tableExists(table)
        assert _delta_log_commits(table_dir) == commits
        assert spark.read.format("delta").load(str(table_dir)).collect() == original
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("projection", "expression", "check", "expected"),
    [
        ("named_struct('x', NULL, 'y', 3) A, 1 c", "coalesce(A.X, 2)", False, ((None, 3), 1, 2)),
        ("NULL a, 1 c", "coalesce(A.X, 2)", False, (None, 1, 2)),
        ("named_struct('x', NULL, 'y', 3) A, 1 c, 2 b", "coalesce(A['X'], 2)", False, None),
        ("named_struct('x', NULL, 'y', 3) A, 1 c", "A['X'] IS NULL", True, None),
        ("NULL a, 1 c", "A['X'] IS NULL", True, (None, 1)),
    ],
)
def test_memory_delta_overwrite_drops_untyped_fields_after_generation_before_checks(
    spark: SparkSession, tmp_path: Path, *, projection: str, expression: str, check: bool, expected: tuple | None
) -> None:
    table = "default.delta_overwrite_generation_null"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    generation = "" if check else f", b INT GENERATED ALWAYS AS ({expression})"
    try:
        spark.sql(f"CREATE TABLE {table} (A STRUCT<X:INT,Y:INT>, c INT{generation}) USING delta LOCATION '{location}'")
        if check:
            spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT pos CHECK ({expression})")
        seed = "" if check else ", 2"
        spark.sql(f"INSERT INTO {table} VALUES (named_struct('X',CAST(NULL AS INT),'Y',2), 4{seed})")
        original = spark.table(table).collect()
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)
        writer = (
            spark.sql(f"SELECT {projection}").write.format("delta").mode("overwrite").option("path", str(table_dir))
        )
        if expected is None:
            with pytest.raises(PySparkException, match="missing or ambiguous field: X"):
                writer.saveAsTable(table)
            assert not spark.catalog.tableExists(table)
            assert _delta_log_commits(table_dir) == commits
            assert spark.read.format("delta").load(str(table_dir)).collect() == original
        else:
            writer.saveAsTable(table)
            assert spark.table(table).collect() == [expected]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("source", "supplied", "merge_schema", "register"),
    [
        ("'x', 1, 'y', 2", "'x', 1", False, False),
        ("'x', 1, 'y', 2", "'x', 1", False, True),
        ("'x', 1, 'y', 2", "'y', 2", True, True),
        ("'x', 1", "'x', 1, 'y', CAST(NULL AS INT)", False, True),
        ("'x', 1, 'y', 2", "'x', 1, 'y', 2, 'z', 3", True, True),
        ("'x', 1, 'y', 2, 'z', 3", None, True, True),
        ("'x', 1, 'y', 2", "'y', 1, 'x', 2", False, True),
    ],
)
def test_memory_delta_overwrite_rejects_lossy_generated_struct(
    spark: SparkSession, tmp_path: Path, *, source: str, supplied: str | None, merge_schema: bool, register: bool
) -> None:
    table = "default.delta_overwrite_generated_struct"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"CREATE TABLE {table} (a STRUCT<x:INT,y:INT>, b STRUCT<x:INT,y:INT> GENERATED ALWAYS AS (a)) "
            f"USING delta LOCATION '{location}'"
        )
        spark.sql(f"INSERT INTO {table} SELECT named_struct('x', 7, 'y', 8) a, named_struct('x', 7, 'y', 8) b")
        spark.sql(f"DROP TABLE {table}")
        commits = _delta_log_commits(table_dir)
        suffix = f", named_struct({supplied}) b" if supplied else ""
        writer = (
            spark.sql(f"SELECT named_struct({source}) a{suffix}")
            .write.format("delta")
            .mode("overwrite")
            .option("mergeSchema", merge_schema)
        )
        error = "BINARY_OP_DIFF_TYPES|DELTA_GENERATED_COLUMNS_EXPR_TYPE_MISMATCH|DELTA_GENERATED_COLUMNS_VALUE_MISMATCH"
        if register:
            with pytest.raises(PySparkException, match=error):
                writer.option("path", str(table_dir)).saveAsTable(table)
        else:
            with pytest.raises(PySparkException, match=error):
                writer.save(str(table_dir))
        assert not spark.catalog.tableExists(table)
        assert _delta_log_commits(table_dir) == commits
        assert spark.read.format("delta").load(str(table_dir)).collect() == [((7, 8), (7, 8))]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("data_type", "query", "expected"),
    [
        ("STRUCT<x:INT,y:INT>", "named_struct('x', 1) a, named_struct('x', 1) b", (1, None)),
        ("STRUCT<x:INT,y:INT>", "named_struct('x', 1) a", (1, None)),
        ("STRUCT<x:INT,y:INT>", "named_struct('x', 1, 'y', 2) a, named_struct('Y', 2, 'X', 1) b", (1, 2)),
        ("ARRAY<STRUCT<x:INT,y:INT>>", "array(named_struct('x', 1)) a", [(1, None)]),
    ],
)
def test_memory_delta_overwrite_preserves_matching_generated_structs(
    spark: SparkSession, tmp_path: Path, data_type: str, query: str, expected: tuple | list
) -> None:
    table = "default.delta_overwrite_matching_struct"
    table_dir = tmp_path / "target"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"CREATE TABLE {table} (a {data_type}, b {data_type} GENERATED ALWAYS AS (a)) "
            f"USING delta LOCATION '{location}'"
        )
        spark.sql(f"DROP TABLE {table}")
        spark.sql(f"SELECT {query}").write.format("delta").mode("overwrite").option("path", str(table_dir)).saveAsTable(
            table
        )
        assert spark.table(table).collect() == [(expected, expected)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
