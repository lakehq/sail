# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
from __future__ import annotations

import datetime
import json
import uuid
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.errors import PySparkException

from pysail.testing.spark.utils.sql import escape_sql_identifier, escape_sql_string_literal

if TYPE_CHECKING:
    from pathlib import Path


def _parquet_identifier(path: Path) -> str:
    return f"parquet.`{escape_sql_identifier(str(path))}`"


def _delta_identifier(path: Path) -> str:
    return f"delta.`{escape_sql_identifier(str(path))}`"


def _actions(path: Path) -> list[dict]:
    return [
        json.loads(line)
        for log in sorted((path / "_delta_log").glob("*.json"))
        for line in log.read_text().splitlines()
    ]


def _logs(path: Path) -> dict[str, bytes]:
    return {log.name: log.read_bytes() for log in (path / "_delta_log").glob("*.json")}


def test_convert_unpartitioned_parquet_path(spark, tmp_path):
    table_path = tmp_path / "unpartitioned_parquet"
    df = spark.createDataFrame(
        [(1, "a", 10.5), (2, "b", 20.0), (3, None, 30.25)], "id BIGINT, name STRING, score DOUBLE"
    )
    df.write.format("parquet").mode("overwrite").save(str(table_path))

    # Add hidden/metadata files that should be ignored during conversion.
    (table_path / "_SUCCESS").write_text("")
    (table_path / ".hidden.parquet").write_text("not parquet")
    tmp_dir = table_path / "_temporary"
    tmp_dir.mkdir()
    (tmp_dir / "ignored.parquet").write_text("not parquet")

    result = spark.sql(f"CONVERT TO DELTA {_parquet_identifier(table_path)}").collect()
    assert result == []

    # Verify Delta log contents.
    actions = _actions(table_path)
    adds = [a["add"] for a in actions if "add" in a]
    assert len(adds) >= 1
    assert all(add.get("stats") is not None for add in adds)
    stats_total_rows = sum(json.loads(add["stats"])["numRecords"] for add in adds)
    assert stats_total_rows == 3

    commit_info = next(a["commitInfo"] for a in actions if "commitInfo" in a)
    assert commit_info["operation"] == "CONVERT"
    assert commit_info["operationParameters"]["numFiles"] == str(len(adds))
    assert commit_info["operationMetrics"]["numConvertedFiles"] == str(len(adds))

    # Verify reading as Delta table.
    rows = [
        tuple(r)
        for r in spark.sql(f"SELECT id, name, score FROM {_delta_identifier(table_path)} ORDER BY id").collect()
    ]
    assert rows == [(1, "a", 10.5), (2, "b", 20.0), (3, None, 30.25)]

    # Verify Delta DML works after conversion (append, UPDATE, DELETE, time travel).
    spark.createDataFrame([(4, "d", 40.0)], "id BIGINT, name STRING, score DOUBLE").write.format("delta").mode(
        "append"
    ).save(str(table_path))
    spark.sql(f"UPDATE {_delta_identifier(table_path)} SET name = 'updated' WHERE id = 2")
    spark.sql(f"DELETE FROM {_delta_identifier(table_path)} WHERE id = 1")

    rows_after = [
        tuple(r)
        for r in spark.sql(f"SELECT id, name, score FROM {_delta_identifier(table_path)} ORDER BY id").collect()
    ]
    assert rows_after == [(2, "updated", 20.0), (3, None, 30.25), (4, "d", 40.0)]

    # Time travel back to version 0 (converted snapshot).
    rows_v0 = [
        tuple(r)
        for r in spark.read.format("delta").option("versionAsOf", 0).load(str(table_path)).orderBy("id").collect()
    ]
    assert [tuple(r) for r in rows_v0] == [(1, "a", 10.5), (2, "b", 20.0), (3, None, 30.25)]

    # Idempotency: converting an already-Delta directory is a no-op.
    logs_before = _logs(table_path)
    assert spark.sql(f"CONVERT TO DELTA {_parquet_identifier(table_path)}").collect() == []
    assert _logs(table_path) == logs_before


def test_convert_partitioned_parquet_path(spark, tmp_path):
    table_path = tmp_path / "partitioned_parquet"
    rows = [
        (1, 10, "alpha", datetime.date(2025, 1, 15)),
        (2, 10, "hello world", datetime.date(2025, 1, 15)),
        (3, 20, "a/b%c", datetime.date(2025, 2, 20)),
        (4, None, None, None),
    ]
    df = spark.createDataFrame(rows, "id BIGINT, p_int INT, p_str STRING, p_date DATE")
    df.write.format("parquet").partitionBy("p_int", "p_str", "p_date").mode("overwrite").save(str(table_path))

    result = spark.sql(
        f"CONVERT TO DELTA {_parquet_identifier(table_path)} PARTITIONED BY (p_int INT, p_str STRING, p_date DATE)"
    ).collect()
    assert result == []

    metadata = next(a["metaData"] for a in _actions(table_path) if "metaData" in a)
    assert metadata["partitionColumns"] == ["p_int", "p_str", "p_date"]

    actual = [
        tuple(r)
        for r in spark.sql(
            f"SELECT id, p_int, p_str, p_date FROM {_delta_identifier(table_path)} ORDER BY id"
        ).collect()
    ]
    assert actual == rows

    # Partition pruning query should work on converted Delta table.
    filtered = [
        tuple(r) for r in spark.sql(f"SELECT id, p_str FROM {_delta_identifier(table_path)} WHERE p_int = 20").collect()
    ]
    assert filtered == [(3, "a/b%c")]


def test_convert_no_statistics(spark, tmp_path):
    table_path = tmp_path / "no_stats_parquet"
    df = spark.createDataFrame([(1, "x"), (2, "y")], "id BIGINT, p STRING")
    df.write.format("parquet").partitionBy("p").mode("overwrite").save(str(table_path))

    result = spark.sql(
        f"CONVERT TO DELTA {_parquet_identifier(table_path)} NO STATISTICS PARTITIONED BY (p STRING)"
    ).collect()
    assert result == []

    actions = _actions(table_path)
    adds = [a["add"] for a in actions if "add" in a]
    assert len(adds) == 2
    assert all("stats" not in add or add["stats"] is None for add in adds)

    commit_info = next(a["commitInfo"] for a in actions if "commitInfo" in a)
    assert commit_info["operationParameters"]["collectStats"] == "false"

    actual = [tuple(r) for r in spark.sql(f"SELECT id, p FROM {_delta_identifier(table_path)} ORDER BY id").collect()]
    assert actual == [(1, "x"), (2, "y")]


def test_convert_schema_merge_across_files(spark, tmp_path):
    table_path = tmp_path / "schema_merge"
    table_path.mkdir()
    pq.write_table(pa.table({"id": pa.array([1, 2], type=pa.int64()), "a": ["x", "y"]}), table_path / "part-0.parquet")
    pq.write_table(
        pa.table({"id": pa.array([3], type=pa.int64()), "b": pa.array([100], type=pa.int32())}),
        table_path / "part-1.parquet",
    )

    spark.sql(f"CONVERT TO DELTA {_parquet_identifier(table_path)}")
    actual = [
        tuple(r) for r in spark.sql(f"SELECT id, a, b FROM {_delta_identifier(table_path)} ORDER BY id").collect()
    ]
    assert actual == [(1, "x", None), (2, "y", None), (3, None, 100)]


@pytest.mark.parametrize("partitioned", [False, True], ids=["unpartitioned", "partitioned"])
def test_convert_catalog_parquet_table(spark, tmp_path, partitioned):
    table_name = f"convert_cat_{uuid.uuid4().hex}"
    table_path = tmp_path / table_name
    location = escape_sql_string_literal(str(table_path))
    part_clause = " PARTITIONED BY (p)" if partitioned else ""

    try:
        spark.sql(f"CREATE TABLE {table_name} (id BIGINT, p STRING) USING PARQUET{part_clause} LOCATION '{location}'")
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a'), (2, 'b')")

        assert spark.sql(f"CONVERT TO DELTA {table_name}").collect() == []

        # Verify Delta log was created and table is now readable & mutable as Delta via catalog name.
        assert (table_path / "_delta_log" / "00000000000000000000.json").exists()
        assert [tuple(r) for r in spark.sql(f"SELECT id, p FROM {table_name} ORDER BY id").collect()] == [
            (1, "a"),
            (2, "b"),
        ]

        spark.sql(f"UPDATE {table_name} SET p = 'updated' WHERE id = 1")
        assert [tuple(r) for r in spark.sql(f"SELECT id, p FROM {table_name} ORDER BY id").collect()] == [
            (1, "updated"),
            (2, "b"),
        ]

        # Idempotent on already-converted catalog Delta table.
        logs_before = _logs(table_path)
        assert spark.sql(f"CONVERT TO DELTA {table_name}").collect() == []
        assert _logs(table_path) == logs_before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_convert_empty_catalog_parquet_table(spark, tmp_path):
    table_name = f"convert_empty_{uuid.uuid4().hex}"
    table_path = tmp_path / table_name
    location = escape_sql_string_literal(str(table_path))

    try:
        spark.sql(f"CREATE TABLE {table_name} (id BIGINT, name STRING) USING PARQUET LOCATION '{location}'")
        table_path.mkdir(parents=True, exist_ok=True)
        spark.sql(f"CONVERT TO DELTA {table_name}")
        assert (table_path / "_delta_log" / "00000000000000000000.json").exists()
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'hello')")
        assert [tuple(r) for r in spark.sql(f"SELECT id, name FROM {table_name}").collect()] == [(1, "hello")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_convert_errors(spark, tmp_path):
    # 1. Missing PARTITIONED BY on partitioned directory
    part_path = tmp_path / "missing_part"
    spark.createDataFrame([(1, "a")], "id BIGINT, p STRING").write.format("parquet").partitionBy("p").save(
        str(part_path)
    )
    with pytest.raises(PySparkException, match="PARTITIONED BY"):
        spark.sql(f"CONVERT TO DELTA {_parquet_identifier(part_path)}")

    # 2. Wrong partition column name
    with pytest.raises(PySparkException, match="Partition column mismatch"):
        spark.sql(f"CONVERT TO DELTA {_parquet_identifier(part_path)} PARTITIONED BY (wrong_col STRING)")

    # 3. Invalid partition value cast
    with pytest.raises(PySparkException, match="Failed to cast partition value"):
        spark.sql(f"CONVERT TO DELTA {_parquet_identifier(part_path)} PARTITIONED BY (p INT)")

    # 4. Duplicate partition columns
    with pytest.raises(PySparkException, match="Duplicate partition column"):
        spark.sql(f"CONVERT TO DELTA {_parquet_identifier(part_path)} PARTITIONED BY (p STRING, p STRING)")

    # 5. Non-existent path
    missing_path = tmp_path / "does_not_exist"
    with pytest.raises(PySparkException, match="does not exist"):
        spark.sql(f"CONVERT TO DELTA {_parquet_identifier(missing_path)}")

    # 6. Empty directory (path-based)
    empty_path = tmp_path / "empty_dir"
    empty_path.mkdir()
    with pytest.raises(PySparkException, match="No Parquet files found"):
        spark.sql(f"CONVERT TO DELTA {_parquet_identifier(empty_path)}")

    # 7. Corrupt / non-Parquet file
    bad_path = tmp_path / "bad_parquet"
    bad_path.mkdir()
    (bad_path / "data.txt").write_text("this is not a parquet file")
    with pytest.raises(PySparkException, match="Failed to read Parquet metadata"):
        spark.sql(f"CONVERT TO DELTA {_parquet_identifier(bad_path)}")

    # 8. Unsupported format path target
    with pytest.raises(PySparkException, match="only supports Parquet"):
        spark.sql(f"CONVERT TO DELTA csv.`{escape_sql_identifier(str(empty_path))}`")

    # 9. Specifying PARTITIONED BY on a catalog table
    cat_table = f"convert_err_{uuid.uuid4().hex}"
    cat_path = tmp_path / cat_table
    try:
        spark.sql(
            f"CREATE TABLE {cat_table} (id BIGINT, p STRING) USING PARQUET PARTITIONED BY (p) "
            f"LOCATION '{escape_sql_string_literal(str(cat_path))}'"
        )
        spark.sql(f"INSERT INTO {cat_table} VALUES (1, 'a')")
        with pytest.raises(PySparkException, match="Partition schema cannot be specified"):
            spark.sql(f"CONVERT TO DELTA {cat_table} PARTITIONED BY (p STRING)")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {cat_table}")


def test_convert_empty_catalog_table_without_directory(spark, tmp_path):
    table_name = f"convert_empty_nodir_{uuid.uuid4().hex}"
    table_path = tmp_path / table_name
    location = escape_sql_string_literal(str(table_path))
    assert not table_path.exists()

    try:
        spark.sql(f"CREATE TABLE {table_name} (id BIGINT, name STRING) USING PARQUET LOCATION '{location}'")
        assert not table_path.exists()

        spark.sql(f"CONVERT TO DELTA {table_name}").collect()
        assert (table_path / "_delta_log" / "00000000000000000000.json").exists()
        assert spark.sql(f"SELECT * FROM {table_name}").collect() == []

        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a')")
        assert [tuple(r) for r in spark.sql(f"SELECT id, name FROM {table_name}").collect()] == [(1, "a")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_convert_escaped_partition_column_name(spark, tmp_path):
    table_path = tmp_path / "escaped_part_key"
    df = spark.createDataFrame([(1, "v1"), (2, "v2")], "id BIGINT, `p%key` STRING")
    df.write.format("parquet").partitionBy("p%key").mode("overwrite").save(str(table_path))

    spark.sql(f"CONVERT TO DELTA {_parquet_identifier(table_path)} PARTITIONED BY (`p%key` STRING)").collect()
    actual = [
        tuple(r) for r in spark.sql(f"SELECT id, `p%key` FROM {_delta_identifier(table_path)} ORDER BY id").collect()
    ]
    assert actual == [(1, "v1"), (2, "v2")]


def test_convert_rejects_unsupported_catalog_table_features(spark, tmp_path):
    # 1. Filtered Parquet table (option.pathGlobFilter)
    filtered_table = f"convert_filtered_{uuid.uuid4().hex}"
    filtered_path = tmp_path / filtered_table
    try:
        spark.sql(
            f"CREATE TABLE {filtered_table} (id BIGINT) USING PARQUET "
            f"LOCATION '{escape_sql_string_literal(str(filtered_path))}' "
            f"TBLPROPERTIES ('option.pathGlobFilter' = '*.parquet')"
        )
        with pytest.raises(PySparkException, match="pathGlobFilter"):
            spark.sql(f"CONVERT TO DELTA {filtered_table}").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {filtered_table}")

    # 2. Column with DEFAULT value
    default_table = f"convert_default_{uuid.uuid4().hex}"
    default_path = tmp_path / default_table
    try:
        spark.sql(
            f"CREATE TABLE {default_table} (id BIGINT, val INT DEFAULT 7) USING PARQUET "
            f"LOCATION '{escape_sql_string_literal(str(default_path))}'"
        )
        with pytest.raises(PySparkException, match="default"):
            spark.sql(f"CONVERT TO DELTA {default_table}").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {default_table}")

    # 3. Table with delta.columnMapping.mode enabled
    cm_table = f"convert_cm_{uuid.uuid4().hex}"
    cm_path = tmp_path / cm_table
    try:
        spark.sql(
            f"CREATE TABLE {cm_table} (id BIGINT) USING PARQUET "
            f"LOCATION '{escape_sql_string_literal(str(cm_path))}' "
            f"TBLPROPERTIES ('delta.columnMapping.mode' = 'name')"
        )
        with pytest.raises(PySparkException, match=r"delta\.columnMapping\.mode"):
            spark.sql(f"CONVERT TO DELTA {cm_table}").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {cm_table}")
