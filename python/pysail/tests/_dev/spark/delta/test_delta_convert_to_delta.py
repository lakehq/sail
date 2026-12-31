# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
from __future__ import annotations

import datetime
import json
import uuid
from decimal import Decimal
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.errors import PySparkException

from pysail.testing.spark.utils.sql import escape_sql_identifier, escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _settings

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

    # 4. Catalog schema case mismatch vs physical Parquet field name (ASCII and Unicode)
    case_table = f"convert_case_{uuid.uuid4().hex}"
    case_path = tmp_path / case_table
    case_path.mkdir()
    pq.write_table(pa.table({"id": pa.array([1, 2], type=pa.int64())}), case_path / "part-0.parquet")
    try:
        spark.sql(
            f"CREATE TABLE {case_table} (ID BIGINT) USING PARQUET "
            f"LOCATION '{escape_sql_string_literal(str(case_path))}'"
        )
        with pytest.raises(PySparkException, match="differs in case"):
            spark.sql(f"CONVERT TO DELTA {case_table}").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {case_table}")

    unicode_table = f"convert_unicode_{uuid.uuid4().hex}"
    unicode_path = tmp_path / unicode_table
    unicode_path.mkdir()
    pq.write_table(pa.table({"é": pa.array([1], type=pa.int64())}), unicode_path / "part-0.parquet")
    try:
        spark.sql(
            f"CREATE TABLE {unicode_table} (`É` BIGINT) USING PARQUET "
            f"LOCATION '{escape_sql_string_literal(str(unicode_path))}'"
        )
        with pytest.raises(PySparkException, match="differs in case"):
            spark.sql(f"CONVERT TO DELTA {unicode_table}").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {unicode_table}")

    # 5. Catalog schema type mismatch vs physical Parquet field type
    type_table = f"convert_type_{uuid.uuid4().hex}"
    type_path = tmp_path / type_table
    type_path.mkdir()
    pq.write_table(pa.table({"c": pa.array([2, 10], type=pa.int64())}), type_path / "part-0.parquet")
    try:
        spark.sql(
            f"CREATE TABLE {type_table} (c STRING) USING PARQUET LOCATION '{escape_sql_string_literal(str(type_path))}'"
        )
        with pytest.raises(PySparkException, match="incompatible with catalog type"):
            spark.sql(f"CONVERT TO DELTA {type_table}").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {type_table}")

    # 6. Table with delta.constraints.* CHECK constraint property
    check_table = f"convert_check_{uuid.uuid4().hex}"
    check_path = tmp_path / check_table
    try:
        spark.sql(
            f"CREATE TABLE {check_table} (id BIGINT) USING PARQUET "
            f"LOCATION '{escape_sql_string_literal(str(check_path))}' "
            f"TBLPROPERTIES ('delta.constraints.positive' = 'id > 0')"
        )
        with pytest.raises(PySparkException, match="CHECK constraint"):
            spark.sql(f"CONVERT TO DELTA {check_table}").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {check_table}")


def test_convert_schema_edge_cases(spark, tmp_path):
    # 1. Required (non-nullable) field present in only one Parquet file becomes nullable in Delta
    nullable_path = tmp_path / "required_in_one_file"
    nullable_path.mkdir()
    pq.write_table(
        pa.table(
            {"id": pa.array([1], type=pa.int64()), "req": pa.array(["x"], type=pa.string())},
            schema=pa.schema(
                [pa.field("id", pa.int64(), nullable=False), pa.field("req", pa.string(), nullable=False)]
            ),
        ),
        nullable_path / "part-0.parquet",
    )
    pq.write_table(
        pa.table(
            {"id": pa.array([2], type=pa.int64())},
            schema=pa.schema([pa.field("id", pa.int64(), nullable=False)]),
        ),
        nullable_path / "part-1.parquet",
    )
    spark.sql(f"CONVERT TO DELTA {_parquet_identifier(nullable_path)}").collect()
    actual = [
        tuple(r) for r in spark.sql(f"SELECT id, req FROM {_delta_identifier(nullable_path)} ORDER BY id").collect()
    ]
    assert actual == [(1, "x"), (2, None)]

    # 2. Multiple Parquet files with differing Spark footer metadata
    spark_meta_path = tmp_path / "spark_footer_meta"
    spark_meta_path.mkdir()
    t1 = pa.table(
        {"id": pa.array([1], type=pa.int64()), "a": pa.array(["x"], type=pa.string())}
    ).replace_schema_metadata(
        {
            b"org.apache.spark.sql.parquet.row.metadata": b'{"type":"struct","fields":[{"name":"id","type":"long"},{"name":"a","type":"string"}]}'
        }
    )
    t2 = pa.table({"id": pa.array([2], type=pa.int64()), "b": pa.array([10], type=pa.int64())}).replace_schema_metadata(
        {
            b"org.apache.spark.sql.parquet.row.metadata": b'{"type":"struct","fields":[{"name":"id","type":"long"},{"name":"b","type":"long"}]}'
        }
    )
    pq.write_table(t1, spark_meta_path / "part-0.parquet")
    pq.write_table(t2, spark_meta_path / "part-1.parquet")
    (spark_meta_path / "empty.parquet").write_bytes(b"")
    spark.sql(f"CONVERT TO DELTA {_parquet_identifier(spark_meta_path)}").collect()
    actual = [
        tuple(r) for r in spark.sql(f"SELECT id, a, b FROM {_delta_identifier(spark_meta_path)} ORDER BY id").collect()
    ]
    assert actual == [(1, "x", None), (2, None, 10)]

    # 3. Spark legacy INT96 Parquet timestamps
    int96_path = tmp_path / "int96_timestamps"
    int96_path.mkdir()
    ts = datetime.datetime(2025, 1, 15, 12, 30, 0, tzinfo=datetime.timezone.utc)
    pq.write_table(
        pa.table({"id": pa.array([1], type=pa.int64()), "ts": pa.array([ts], type=pa.timestamp("us", tz="UTC"))}),
        int96_path / "part-0.parquet",
        use_deprecated_int96_timestamps=True,
    )
    spark.sql(f"CONVERT TO DELTA {_parquet_identifier(int96_path)}").collect()
    rows = spark.sql(f"SELECT id, ts FROM {_delta_identifier(int96_path)}").collect()
    assert len(rows) == 1
    assert rows[0]["id"] == 1
    assert rows[0]["ts"] is not None

    # 4. Unsigned integer Parquet files are rejected
    uint_path = tmp_path / "unsigned_ints"
    uint_path.mkdir()
    pq.write_table(
        pa.table({"id": pa.array([3_000_000_000], type=pa.uint32())}),
        uint_path / "part-0.parquet",
    )
    with pytest.raises(PySparkException, match="unsigned integer"):
        spark.sql(f"CONVERT TO DELTA {_parquet_identifier(uint_path)}").collect()

    # 5. Nanosecond-annotated Parquet timestamps are rejected (unlike legacy INT96)
    nanos_path = tmp_path / "nanos_timestamps"
    nanos_path.mkdir()
    pq.write_table(
        pa.table({"ts": pa.array([1_700_000_000_123_456_789], type=pa.timestamp("ns", tz="UTC"))}),
        nanos_path / "part-0.parquet",
    )
    with pytest.raises(PySparkException, match="nanosecond timestamp"):
        spark.sql(f"CONVERT TO DELTA {_parquet_identifier(nanos_path)}").collect()

    # 6. Duplicate case-insensitive column names and invalid unmapped column names are rejected
    dup_path = tmp_path / "dup_case_cols"
    dup_path.mkdir()
    pq.write_table(
        pa.table({"id": pa.array([1], type=pa.int64()), "ID": pa.array([2], type=pa.int64())}),
        dup_path / "part-0.parquet",
    )
    with pytest.raises(PySparkException, match="already exists"):
        spark.sql(f"CONVERT TO DELTA {_parquet_identifier(dup_path)}").collect()

    invalid_name_path = tmp_path / "invalid_col_name"
    invalid_name_path.mkdir()
    pq.write_table(
        pa.table({"a b": pa.array([1], type=pa.int64())}),
        invalid_name_path / "part-0.parquet",
    )
    with pytest.raises(PySparkException, match="Invalid Delta column name"):
        spark.sql(f"CONVERT TO DELTA {_parquet_identifier(invalid_name_path)}").collect()

    # 7. Catalog TIMESTAMP_NTZ backed by Parquet millisecond timestamps
    ms_table = f"convert_ms_ntz_{uuid.uuid4().hex}"
    ms_path = tmp_path / ms_table
    ms_path.mkdir()
    pq.write_table(
        pa.table({"id": pa.array([1], type=pa.int64()), "ts": pa.array([1_700_000_000_123], type=pa.timestamp("ms"))}),
        ms_path / "part-0.parquet",
    )
    try:
        spark.sql(
            f"CREATE TABLE {ms_table} (id BIGINT, ts TIMESTAMP_NTZ) USING PARQUET "
            f"LOCATION '{escape_sql_string_literal(str(ms_path))}'"
        )
        spark.sql(f"CONVERT TO DELTA {ms_table}").collect()
        rows = spark.sql(f"SELECT id, ts FROM {ms_table}").collect()
        assert len(rows) == 1
        assert rows[0]["id"] == 1
        assert rows[0]["ts"] is not None
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {ms_table}")

    # 8. Binary partition preserves raw directory token (matching Parquet reader)
    bin_path = tmp_path / "binary_part"
    part_dir = bin_path / "k=a%3Ab"
    part_dir.mkdir(parents=True)
    pq.write_table(pa.table({"id": pa.array([1], type=pa.int64())}), part_dir / "part-0.parquet")
    spark.sql(f"CONVERT TO DELTA {_parquet_identifier(bin_path)} PARTITIONED BY (k BINARY)").collect()
    bin_add = next(a["add"] for a in _actions(bin_path) if "add" in a)
    # Encoded bytes should be 'a%3Ab' (0x61 0x25 0x33 0x41 0x62), not percent-decoded 'a:b'.
    assert bin_add["partitionValues"]["k"] == r"\u0061\u0025\u0033\u0041\u0062"

    # 9. Catalog NOT NULL column with existing NULL in Parquet is widened to nullable
    nn_table = f"convert_nn_{uuid.uuid4().hex}"
    nn_path = tmp_path / nn_table
    nn_path.mkdir()
    pq.write_table(
        pa.table({"id": pa.array([1, None], type=pa.int64())}),
        nn_path / "part-0.parquet",
    )
    try:
        spark.sql(
            f"CREATE TABLE {nn_table} (id BIGINT NOT NULL) USING PARQUET "
            f"LOCATION '{escape_sql_string_literal(str(nn_path))}'"
        )
        spark.sql(f"CONVERT TO DELTA {nn_table}").collect()
        assert [r["id"] for r in spark.sql(f"SELECT id FROM {nn_table} ORDER BY id NULLS LAST").collect()] == [
            1,
            None,
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {nn_table}")

    # 10. Timestamp partition respects catalog option.timeZone
    tz_table = f"convert_tz_{uuid.uuid4().hex}"
    tz_path = tmp_path / tz_table
    tz_part_dir = tz_path / "k=1970-01-01 09%3A00%3A00"
    tz_part_dir.mkdir(parents=True)
    pq.write_table(pa.table({"id": pa.array([1], type=pa.int64())}), tz_part_dir / "part-0.parquet")
    try:
        spark.sql(
            f"CREATE TABLE {tz_table} (id BIGINT, k TIMESTAMP) USING PARQUET PARTITIONED BY (k) "
            f"OPTIONS (timeZone 'Asia/Tokyo') "
            f"LOCATION '{escape_sql_string_literal(str(tz_path))}'"
        )
        expected_ts = spark.sql(f"SELECT UNIX_TIMESTAMP(k) AS ts FROM {tz_table}").collect()[0]["ts"]
        spark.sql(f"CONVERT TO DELTA {tz_table}").collect()
        actual_ts = spark.sql(f"SELECT UNIX_TIMESTAMP(k) AS ts FROM {tz_table}").collect()[0]["ts"]
        assert actual_ts == expected_ts == 0
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {tz_table}")


def test_convert_to_delta_strips_protocol_properties_and_respects_stats_config(spark, tmp_path):
    # 1. Protocol directives are applied to protocol action and stripped from metaData.configuration,
    #    while delta.dataSkippingNumIndexedCols limits collected per-file statistics.
    num_table = f"convert_proto_stats_{uuid.uuid4().hex}"
    num_path = tmp_path / num_table
    num_path.mkdir()
    pq.write_table(
        pa.table(
            {
                "a": pa.array([1, 10], type=pa.int64()),
                "b": pa.array([20, 30], type=pa.int64()),
                "c": pa.array(["x", "z"], type=pa.string()),
            }
        ),
        num_path / "part-0.parquet",
    )
    try:
        spark.sql(
            f"CREATE TABLE {num_table} (a BIGINT, b BIGINT, c STRING) USING PARQUET "
            f"LOCATION '{escape_sql_string_literal(str(num_path))}' "
            f"TBLPROPERTIES ("
            f"'delta.minReaderVersion' = '1', "
            f"'delta.minWriterVersion' = '7', "
            f"'delta.feature.domainMetadata' = 'supported', "
            f"'delta.dataSkippingNumIndexedCols' = '1'"
            f")"
        )
        spark.sql(f"CONVERT TO DELTA {num_table}").collect()

        actions = _actions(num_path)
        protocol = next(a["protocol"] for a in actions if "protocol" in a)
        metadata = next(a["metaData"] for a in actions if "metaData" in a)
        add = next(a["add"] for a in actions if "add" in a)

        assert protocol["minWriterVersion"] == 7
        assert "domainMetadata" in protocol.get("writerFeatures", [])
        config = metadata["configuration"]
        assert "delta.minReaderVersion" not in config
        assert "delta.minWriterVersion" not in config
        assert "delta.feature.domainMetadata" not in config
        assert config["delta.dataSkippingNumIndexedCols"] == "1"

        detail = spark.sql(f"DESCRIBE DETAIL {num_table}").first()
        assert detail.minReaderVersion == 1
        assert detail.minWriterVersion == 7
        assert "domainMetadata" in detail.tableFeatures
        assert detail.properties == {"delta.dataSkippingNumIndexedCols": "1"}

        shown_props = {row.key: row.value for row in spark.sql(f"SHOW TBLPROPERTIES {num_table}").collect()}
        assert shown_props.get("delta.dataSkippingNumIndexedCols") == "1"
        assert shown_props.get("delta.minReaderVersion") == "1"
        assert shown_props.get("delta.minWriterVersion") == "7"
        assert shown_props.get("delta.feature.domainMetadata") == "supported"

        stats = json.loads(add["stats"])
        assert set(stats["minValues"].keys()) == {"a"}
        assert set(stats["maxValues"].keys()) == {"a"}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {num_table}")

    # 2. delta.dataSkippingStatsColumns overrides delta.dataSkippingNumIndexedCols during conversion.
    cols_table = f"convert_stats_cols_{uuid.uuid4().hex}"
    cols_path = tmp_path / cols_table
    cols_path.mkdir()
    pq.write_table(
        pa.table(
            {
                "a": pa.array([1, 10], type=pa.int64()),
                "b": pa.array([20, 30], type=pa.int64()),
                "c": pa.array(["x", "z"], type=pa.string()),
            }
        ),
        cols_path / "part-0.parquet",
    )
    try:
        spark.sql(
            f"CREATE TABLE {cols_table} (a BIGINT, b BIGINT, c STRING) USING PARQUET "
            f"LOCATION '{escape_sql_string_literal(str(cols_path))}' "
            f"TBLPROPERTIES ("
            f"'delta.dataSkippingNumIndexedCols' = '1', "
            f"'delta.dataSkippingStatsColumns' = 'b'"
            f")"
        )
        spark.sql(f"CONVERT TO DELTA {cols_table}").collect()

        add = next(a["add"] for a in _actions(cols_path) if "add" in a)
        stats = json.loads(add["stats"])
        assert set(stats["minValues"].keys()) == {"b"}
        assert set(stats["maxValues"].keys()) == {"b"}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {cols_table}")

    # 3. Reordered Parquet columns (b, a) with catalog schema (a, b) and numIndexedCols = '1'
    #    collects stats for `a` (table schema order), not `b` (Parquet file order).
    reordered_table = f"convert_reordered_{uuid.uuid4().hex}"
    reordered_path = tmp_path / reordered_table
    reordered_path.mkdir()
    pq.write_table(
        pa.table(
            {
                "b": pa.array([20, 30], type=pa.int64()),
                "a": pa.array([1, 10], type=pa.int64()),
            }
        ),
        reordered_path / "part-0.parquet",
    )
    try:
        spark.sql(
            f"CREATE TABLE {reordered_table} (a BIGINT, b BIGINT) USING PARQUET "
            f"LOCATION '{escape_sql_string_literal(str(reordered_path))}' "
            f"TBLPROPERTIES ('delta.dataSkippingNumIndexedCols' = '1')"
        )
        spark.sql(f"CONVERT TO DELTA {reordered_table}").collect()

        add = next(a["add"] for a in _actions(reordered_path) if "add" in a)
        stats = json.loads(add["stats"])
        assert set(stats["minValues"].keys()) == {"a"}
        assert set(stats["maxValues"].keys()) == {"a"}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {reordered_table}")

    # 4. MAP<STRING, INT> counts as 1 Delta column slot (not 2 Parquet leaf columns),
    #    so with numIndexedCols = '2' on (m MAP<STRING, INT>, b BIGINT), `b` still gets stats.
    map_table = f"convert_map_slot_{uuid.uuid4().hex}"
    map_path = tmp_path / map_table
    map_path.mkdir()
    pq.write_table(
        pa.table(
            {
                "m": pa.array(
                    [[("k1", 1)], [("k2", 2)]],
                    type=pa.map_(pa.string(), pa.int32()),
                ),
                "b": pa.array([100, 200], type=pa.int64()),
            }
        ),
        map_path / "part-0.parquet",
    )
    try:
        spark.sql(
            f"CREATE TABLE {map_table} (m MAP<STRING, INT>, b BIGINT) USING PARQUET "
            f"LOCATION '{escape_sql_string_literal(str(map_path))}' "
            f"TBLPROPERTIES ('delta.dataSkippingNumIndexedCols' = '2')"
        )
        spark.sql(f"CONVERT TO DELTA {map_table}").collect()

        add = next(a["add"] for a in _actions(map_path) if "add" in a)
        stats = json.loads(add["stats"])
        assert stats["minValues"].get("b") == 100
        assert stats["maxValues"].get("b") == 200
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {map_table}")


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/iceberg/src/test/scala/org/apache/spark/sql/delta/ConvertIcebergToDeltaSuite.scala
@pytest.mark.parametrize("collect_stats", [True, False])
def test_convert_iceberg_snapshot(spark, tmp_path, collect_stats):
    from urllib.parse import unquote

    path = tmp_path / "source"
    source = f"iceberg.`{escape_sql_identifier(str(path))}`"
    target = _delta_identifier(path)
    table = f"ice_{uuid.uuid4().hex}"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id BIGINT, name STRING COMMENT 'description', p STRING) "
            f"USING iceberg PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(path))}' "
            "TBLPROPERTIES ('owner_note'='keep')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (0, 'old', 'x')")
        old = set(path.rglob("*.parquet"))
        spark.sql(f"INSERT OVERWRITE {table} VALUES (1, 'a', 'x'), (2, 'b', NULL), (3, 'c', 'a/b')")
        spark.sql(f"ALTER TABLE {table} RENAME COLUMN name TO label")
        live = set(path.rglob("*.parquet")) - old
        assert old
        assert live
        (path / "data" / "orphan.parquet").write_bytes(b"orphan")
        before = {f: f.read_bytes() for f in path.rglob("*") if f.is_file()}
        statement = f"CONVERT TO DELTA {source}" + ("" if collect_stats else " NO STATISTICS")
        assert spark.sql(statement).collect() == []
        assert {f: f.read_bytes() for f in path.rglob("*") if f.is_file() and "_delta_log" not in f.parts} == before
        actions = _actions(path)
        commit = next(a["commitInfo"] for a in actions if "commitInfo" in a)
        assert commit["operation"] == "CONVERT"
        assert commit["operationParameters"]["sourceFormat"] == "iceberg"
        assert int(commit["operationMetrics"]["numConvertedFiles"]) == len(live)
        metadata = next(a["metaData"] for a in actions if "metaData" in a)
        assert metadata["partitionColumns"] == ["p"]
        assert metadata["configuration"]["delta.columnMapping.mode"] == "id"
        assert metadata["configuration"]["owner_note"] == "keep"
        fields = json.loads(metadata["schemaString"])["fields"]
        assert [(f["name"], f["metadata"]["delta.columnMapping.id"]) for f in fields] == [
            ("id", 1),
            ("label", 2),
            ("p", 3),
        ]
        assert fields[1]["metadata"]["comment"] == "description"
        adds = [a["add"] for a in actions if "add" in a]
        assert {path / unquote(a["path"]) for a in adds} == live
        assert {a["partitionValues"]["p"] for a in adds} == {"x", None, "a/b"}
        if collect_stats:
            assert sum(json.loads(a["stats"])["numRecords"] for a in adds) == 3
        else:
            assert all(a.get("stats") is None for a in adds)
        assert spark.sql(f"SELECT * FROM {target} ORDER BY id").collect() == [
            (1, "a", "x"),
            (2, "b", None),
            (3, "c", "a/b"),
        ]
        logs = _logs(path)
        assert spark.sql(statement).collect() == []
        assert _logs(path) == logs
        spark.sql(f"INSERT INTO {target} VALUES (4, 'd', 'x')")
        assert spark.sql(f"SELECT label FROM {target} WHERE p = 'x' ORDER BY id").collect() == [("a",), ("d",)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetEnd


def test_convert_iceberg_evolved_struct_stats(spark, tmp_path):
    table = f"ice_{uuid.uuid4().hex}"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, r STRUCT<metadata: STRING, v: INT, tag: INT>) "
            f"USING iceberg LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, named_struct('metadata', CAST(NULL AS STRING), 'v', 12, 'tag', 22))")
        spark.sql(f"ALTER TABLE {table} RENAME COLUMN r.tag TO TAG")
        spark.sql(f"ALTER TABLE {table} ADD COLUMN r.extra STRING")
        assert spark.sql(f"SELECT * FROM {table}").collect() == [(1, (None, 12, 22, None))]
        spark.sql(f"CONVERT TO DELTA {table}").collect()
        (stats,) = [json.loads(a["add"]["stats"]) for a in _actions(tmp_path) if "add" in a]
        # A null metadata child does not imply a null struct. Only unchanged paths have footer stats.
        assert stats["nullCount"]["r"] == {"metadata": 1, "v": 0}
        assert stats["minValues"]["r"] == stats["maxValues"]["r"] == {"v": 12}
        assert spark.sql(f"SELECT * FROM {table} WHERE r IS NOT NULL").collect() == [(1, (None, 12, 22, None))]
        assert spark.sql(f"SELECT r.v FROM {table} WHERE r.metadata IS NULL").collect() == [(12,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/test/scala/org/apache/spark/sql/delta/ConvertToDeltaSuiteBase.scala#L255-L276
def test_convert_iceberg_float_bounds_do_not_skip_nan(spark, tmp_path):
    table = f"ice_{uuid.uuid4().hex}"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, f FLOAT, d DOUBLE, s STRUCT<x: DOUBLE, n: INT>) "
            f"USING iceberg LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
        )
        spark.sql(
            f"INSERT INTO {table} SELECT /*+ COALESCE(1) */ * FROM VALUES "
            "(1, float('NaN'), double('NaN'), named_struct('x', double('NaN'), 'n', 10)), "
            "(2, float(1.1), double(1.1), named_struct('x', double(1.1), 'n', 20))"
        )
        spark.sql(f"CONVERT TO DELTA {table}").collect()
        (stats,) = [json.loads(a["add"]["stats"]) for a in _actions(tmp_path) if "add" in a]
        assert stats["numRecords"] == 2
        assert stats["minValues"] == {"id": 1, "s": {"n": 10}}
        assert stats["maxValues"] == {"id": 2, "s": {"n": 20}}
        assert stats["nullCount"] == {"id": 0, "f": 0, "d": 0, "s": {"x": 0, "n": 0}}
        for column, kind in [("f", "float"), ("d", "double"), ("s.x", "double")]:
            for predicate in (f"{column} > 100", f"{column} = {kind}('NaN')"):
                assert spark.sql(f"SELECT id FROM {table} WHERE {predicate}").collect() == [(1,)], predicate
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetEnd


@pytest.mark.parametrize("collect_stats", [True, False])
def test_convert_iceberg_timestamp_partitions(spark, tmp_path, collect_stats):
    table = f"ice_{uuid.uuid4().hex}"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, ts TIMESTAMP, ntz TIMESTAMP_NTZ) USING iceberg "
            f"PARTITIONED BY (ts, ntz) LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
        )
        spark.sql(
            f"INSERT INTO {table} VALUES "
            "(1, TIMESTAMP '1970-01-01 00:03:01.111111+00:00', TIMESTAMP_NTZ '1969-12-31 23:45:17.111119'), "
            "(2, NULL, NULL)"
        )
        spark.sql(f"CONVERT TO DELTA {table}" + ("" if collect_stats else " NO STATISTICS")).collect()
        partitions = [a["add"]["partitionValues"] for a in _actions(tmp_path) if "add" in a]
        assert {(p["ts"], p["ntz"]) for p in partitions} == {
            ("1970-01-01T00:03:01.111111Z", "1969-12-31 23:45:17.111119"),
            (None, None),
        }
        assert spark.sql(f"SELECT id, unix_micros(ts), ntz FROM {table} ORDER BY id").collect() == [
            (1, 181_111_111, datetime.datetime.fromisoformat("1969-12-31 23:45:17.111119")),
            (2, None, None),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("empty", [True, False])
def test_convert_iceberg_catalog(spark, tmp_path, empty):
    path = tmp_path / "ice"
    table = f"ice_{uuid.uuid4().hex}"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, info STRUCT<v: STRING>) USING iceberg "
            f"LOCATION '{escape_sql_string_literal(str(path))}'"
        )
        if not empty:
            spark.sql(f"INSERT INTO {table} VALUES (1, named_struct('v', 'one'))")
        assert spark.sql(f"CONVERT TO DELTA {table}").collect() == []
        assert spark.sql(f"CONVERT TO DELTA {table}").collect() == []
        assert len(_logs(path)) == 1
        spark.sql(f"INSERT INTO {table} VALUES (2, named_struct('v', 'two'))")
        expected = [(2, "two")] if empty else [(1, "one"), (2, "two")]
        for identifier in (table, _delta_identifier(path)):
            assert spark.sql(f"SELECT id, info.v FROM {identifier} ORDER BY id").collect() == expected
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/3fabf2a2421062cf45b7822adfd3b6d874d1a5db/spark/v4.1/spark/src/test/java/org/apache/iceberg/spark/data/vectorized/parquet/TestParquetVectorizedReads.java#L536-L560
@pytest.mark.parametrize(
    ("original", "value", "column", "promoted", "expected"),
    [
        ("INT", "7", "renamed", "BIGINT", 7),
        ("STRUCT<x: FLOAT>", "named_struct('x', float(7.5))", "renamed.x", "DOUBLE", (7.5,)),
        ("DECIMAL(8,2)", "7.25", "renamed", "DECIMAL(12,2)", Decimal("7.25")),
        ("ARRAY<INT>", "array(7)", "renamed.element", "BIGINT", [7]),
        ("MAP<STRING, INT>", "map('k', 7)", "renamed.value", "BIGINT", {"k": 7}),
    ],
)
def test_convert_iceberg_requires_rewrite_after_promotion(spark, tmp_path, original, value, column, promoted, expected):
    table = f"ice_{uuid.uuid4().hex}"
    try:
        spark.sql(
            f"CREATE TABLE {table} (v {original}) USING iceberg LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
        )
        spark.sql(f"INSERT INTO {table} VALUES ({value})")
        spark.sql(f"ALTER TABLE {table} RENAME COLUMN v TO renamed")
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN {column} TYPE {promoted}")
        schema = spark.table(table).schema.simpleString()
        with pytest.raises(PySparkException, match="Rewrite the data files with the current schema"):
            spark.sql(f"CONVERT TO DELTA {table} NO STATISTICS").collect()
        assert not _logs(tmp_path)
        assert spark.table(table).collect() == [(expected,)]

        spark.sql(f"INSERT OVERWRITE {table} VALUES ({value})")
        spark.sql(f"CONVERT TO DELTA {table}").collect()
        converted = spark.sql(f"SELECT * FROM {_delta_identifier(tmp_path)}")
        assert converted.schema.simpleString() == schema
        assert converted.collect() == [(expected,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetEnd


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/iceberg/src/test/scala/org/apache/spark/sql/delta/ConvertIcebergToDeltaSuite.scala#L918-L951
def test_convert_iceberg_rejects_deletes(spark, tmp_path):
    path = tmp_path / "mor"
    table = f"ice_{uuid.uuid4().hex}"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}' "
            "TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1), (2)")
        spark.sql(f"DELETE FROM {table} WHERE id = 1")
        source = f"iceberg.`{escape_sql_identifier(str(path))}`"
        with pytest.raises(PySparkException, match="Partition schema cannot be specified"):
            spark.sql(f"CONVERT TO DELTA {source} PARTITIONED BY (id INT)").collect()
        with pytest.raises(PySparkException, match="row-level deletes"):
            spark.sql(f"CONVERT TO DELTA {table}").collect()
        assert not _logs(path)
        assert spark.sql(f"SELECT * FROM {table}").collect() == [(2,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetEnd


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/iceberg/src/test/scala/org/apache/spark/sql/delta/ConvertIcebergToDeltaSuite.scala#L569-L596
@pytest.mark.parametrize("evolved", [True, False])
def test_convert_iceberg_rejects_unsupported_partitions(spark, tmp_path, evolved):
    table = f"ice_{uuid.uuid4().hex}"
    partitioning = "" if evolved else "PARTITIONED BY (bucket(4, id))"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, data STRING) USING iceberg {partitioning} "
            f"LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a')")
        if evolved:
            spark.sql(f"ALTER TABLE {table} ADD PARTITION FIELD data")
        with pytest.raises(PySparkException, match="partition evolution" if evolved else "identity Iceberg partitions"):
            spark.sql(f"CONVERT TO DELTA iceberg.`{escape_sql_identifier(str(tmp_path))}`").collect()
        assert not _logs(tmp_path)
        assert spark.sql(f"SELECT * FROM {table}").collect() == [(1, "a")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetEnd


@pytest.mark.integration
def test_convert_iceberg_delta_spark_interoperability(spark, delta_jvm_spark, tmp_path):
    path = tmp_path / "ice"
    table = f"ice_{uuid.uuid4().hex}"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, old_name STRING, v STRING, p STRING, ts TIMESTAMP) USING iceberg "
            f"PARTITIONED BY (p, ts) LOCATION '{escape_sql_string_literal(str(path))}'"
        )
        spark.sql(
            f"INSERT INTO {table} VALUES (1, 'one', 'original', 'a/b', TIMESTAMP '1970-01-01 00:03:01.111111+00:00')"
        )
        spark.sql(f"ALTER TABLE {table} RENAME COLUMN old_name TO label")
        spark.sql(f"ALTER TABLE {table} DROP COLUMN v")
        spark.sql(f"ALTER TABLE {table} ADD COLUMN v STRING")
        spark.sql(f"CONVERT TO DELTA {table}").collect()
        target = _delta_identifier(path)
        with _settings(delta_jvm_spark, **{"spark.sql.session.timeZone": "America/Los_Angeles"}):
            assert delta_jvm_spark.sql(f"SELECT id, label, p, unix_micros(ts) FROM {target}").collect() == [
                (1, "one", "a/b", 181_111_111)
            ]
        # The Parquet predicate must not be pushed into the dropped, non-null v.
        assert delta_jvm_spark.sql(f"SELECT id, v FROM {target} WHERE v IS NULL").collect() == [(1, None)]
        delta_jvm_spark.sql(
            f"INSERT INTO {target} (id, label, p, ts, v) VALUES (2, 'two', NULL, NULL, 'new')"
        ).collect()
        assert delta_jvm_spark.sql(f"SELECT id FROM {target} WHERE v IS NULL").collect() == [(1,)]
        assert spark.sql(f"SELECT id, label, p, unix_micros(ts), v FROM {table} ORDER BY id").collect() == [
            (1, "one", "a/b", 181_111_111, None),
            (2, "two", None, None, "new"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_convert_iceberg_does_not_reuse_dropped_ids_or_stats(spark, tmp_path):
    table = f"ice_{uuid.uuid4().hex}"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, v STRING) USING iceberg "
            f"LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 'one')")
        spark.sql(f"ALTER TABLE {table} RENAME COLUMN v TO label")
        spark.sql(f"ALTER TABLE {table} ADD COLUMN v STRING")
        spark.sql(f"ALTER TABLE {table} ADD COLUMN unused STRING")
        spark.sql(f"ALTER TABLE {table} DROP COLUMN unused")
        spark.sql(f"CONVERT TO DELTA {table}").collect()
        actions = _actions(tmp_path)
        metadata = next(a["metaData"] for a in actions if "metaData" in a)
        assert metadata["configuration"]["delta.columnMapping.maxColumnId"] == "4"
        fields = json.loads(metadata["schemaString"])["fields"]
        physical = {f["name"]: f["metadata"]["delta.columnMapping.physicalName"] for f in fields}
        assert physical["id"] == "id"
        assert physical["label"] == "label"
        assert physical["v"].startswith("col-")
        assert uuid.UUID(physical["v"][4:]).version == 4
        stats = json.loads(next(a["add"]["stats"] for a in actions if "add" in a))
        for key in ("minValues", "maxValues", "nullCount"):
            assert set(stats[key]) == {"id"}
        assert spark.sql(f"SELECT label, v FROM {table} WHERE v IS NULL").collect() == [("one", None)]
        before = set(tmp_path.rglob("*.parquet"))
        spark.sql(f"INSERT INTO {table} VALUES (2, 'two', 'new')")
        (appended,) = set(tmp_path.rglob("*.parquet")) - before
        assert pq.ParquetFile(appended).read().to_pylist() == [{"id": 2, "label": "two", physical["v"]: "new"}]
        assert spark.sql(f"SELECT id FROM {table} WHERE v IS NULL").collect() == [(1,)]
        assert spark.sql(f"SELECT id FROM {table} WHERE v = 'new'").collect() == [(2,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("collect_stats", [True, False])
def test_convert_iceberg_reused_nested_and_partition_names(spark, tmp_path, collect_stats):
    table = f"ice_{uuid.uuid4().hex}"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, r STRUCT<x: STRING>, v STRING, p STRING) USING iceberg "
            f"PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, named_struct('x', 'one'), 'old', 'part')")
        spark.sql(f"ALTER TABLE {table} RENAME COLUMN r.x TO label")
        spark.sql(f"ALTER TABLE {table} ADD COLUMN r.X STRING")
        spark.sql(f"ALTER TABLE {table} DROP COLUMN v")
        spark.sql(f"ALTER TABLE {table} RENAME COLUMN p TO v")
        spark.sql(f"CONVERT TO DELTA {table}" + ("" if collect_stats else " NO STATISTICS")).collect()
        actions = _actions(tmp_path)
        metadata = next(a["metaData"] for a in actions if "metaData" in a)
        assert metadata["partitionColumns"] == ["v"]
        fields = json.loads(metadata["schemaString"])["fields"]
        physical = {f["name"]: f["metadata"]["delta.columnMapping.physicalName"] for f in fields}
        assert physical["r"].startswith("col-")
        assert physical["v"].startswith("col-")
        assert physical["r"] != physical["v"]
        (add,) = [a["add"] for a in actions if "add" in a]
        assert add["partitionValues"] == {physical["v"]: "part"}
        spark.sql(f"INSERT INTO {table} VALUES (2, named_struct('label', 'two', 'X', 'extra'), 'new')")
        target = _delta_identifier(tmp_path)
        assert spark.sql(f"SELECT id, r.label FROM {target} WHERE r.X IS NULL AND v = 'part'").collect() == [(1, "one")]
        assert spark.sql(f"SELECT id, r.X FROM {target} WHERE v = 'new'").collect() == [(2, "extra")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
