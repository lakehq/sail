# SPDX-License-Identifier: Apache-2.0

import json
import struct
import threading
import urllib.parse
from datetime import date
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pyarrow as pa
import pytest
from pyiceberg.avro.file import AvroFile
from pyiceberg.manifest import DataFile as PyIcebergDataFile
from pyiceberg.manifest import write_manifest
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import StaticTable
from pyiceberg.transforms import IdentityTransform
from pyiceberg.typedef import Record
from pyiceberg.types import BooleanType, FloatType, IntegerType, LongType, NestedField, StringType, StructType
from pyspark.sql import functions as F  # noqa: N812

from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.iceberg.test_iceberg_equality_delete import (
    _append_equality_delete_snapshot,
)
from pysail.tests._dev.spark.iceberg.utils import pyiceberg_file_io_properties


def _create_partitioned_table(spark, table_name: str, location: Path, value_type: str = "BIGINT") -> None:
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, category STRING, value {value_type})
        USING iceberg
        PARTITIONED BY (category)
        LOCATION '{escaped_location}'
        """
    )


def _rows(spark, table_name: str) -> list[tuple[int, str, int]]:
    rows = spark.table(table_name).select("id", "category", "value").orderBy("id")
    return [tuple(row) for row in rows.collect()]


def _live_data_file_paths(location: Path) -> set[str]:
    table = StaticTable.from_metadata(
        location.as_uri(),
        properties=pyiceberg_file_io_properties(),
    )
    return {str(task.file.file_path) for task in table.scan().plan_files()}


def _metadata_file_count(location: Path) -> int:
    return len(list((location / "metadata").glob("*.metadata.json")))


def _publish_injected_metadata(location: Path) -> None:
    metadata_dir = location / "metadata"
    injected = max(metadata_dir.glob("[0-9]*-*.metadata.json"))
    version = int(injected.name.split("-", maxsplit=1)[0])
    destination = metadata_dir / f"v{version}.metadata.json"
    if destination.exists():
        msg = f"Injected metadata destination already exists: {destination}"
        raise FileExistsError(msg)
    injected.rename(destination)
    (metadata_dir / "version-hint.text").write_text(str(version))


def test_iceberg_predicate_overwrite_rewrites_only_candidate_partition(spark, tmp_path):
    table_name = "iceberg_predicate_overwrite"
    location = tmp_path / table_name
    # A required non-partition column must not stop the overwrite from choosing files.
    _create_partitioned_table(spark, table_name, location, value_type="BIGINT NOT NULL")
    try:
        schema = "id BIGINT, category STRING, value BIGINT NOT NULL"
        spark.createDataFrame(
            [(1, "A", 10), (2, "B", 20), (3, "A", 30), (4, "B", 40)],
            schema=schema,
        ).writeTo(table_name).append()
        initial_live_files = _live_data_file_paths(location)

        spark.createDataFrame(
            [(5, "A", 100), (6, "A", 200)],
            schema=schema,
        ).writeTo(table_name).overwrite(F.col("category") == "A")

        assert _rows(spark, table_name) == [
            (2, "B", 20),
            (4, "B", 40),
            (5, "A", 100),
            (6, "A", 200),
        ]
        assert initial_live_files & _live_data_file_paths(location)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize(
    ("id_type", "condition", "remaining"),
    [
        ("INT", "id = 1.0D", [None, -2, -1, 0, 2]),
        ("INT", "id = -0.0D", [None, -2, -1, 1, 2]),
        ("INT", "id < 1.5D", [None, 2]),
        ("INT", "-1.5D <= id", [None, -2]),
        ("INT", "id > -1.5", [None, -2]),
        ("INT", "id <= -1.5", [None, -1, 0, 1, 2]),
        ("BIGINT", "id < -1.5", [None, -1, 0, 1, 2]),
        ("BIGINT", "1.5 > id", [None, 2]),
        ("BIGINT", "id <= 0.0000000001", [None, 1, 2]),
        ("DECIMAL(9,2)", "id < -0.999", [None, 0, 1, 2]),
        ("DECIMAL(9,2)", "id <= -0.001", [None, 0, 1, 2]),
        ("DECIMAL(9,2)", "0.001 > id", [None, 1, 2]),
        ("FLOAT", "id < 1.00000001D", [None, 2]),
        ("FLOAT", "id > -1.00000001D", [None, -2]),
        ("FLOAT", "1.00000001D <= id", [None, -2, -1, 0, 1]),
        ("FLOAT", "id <= -1.00000001D", [None, -1, 0, 1, 2]),
        ("INT", "id <=> 1.2D", [None, -2, -1, 0, 1, 2]),
        ("INT", "NOT (id <=> -1.5)", []),
        ("INT", "id <=> 99999999999L", [None, -2, -1, 0, 1, 2]),
        ("BIGINT", "id <=> -1.5", [None, -2, -1, 0, 1, 2]),
        ("BIGINT", "id <=> 9223372036854775808.0", [None, -2, -1, 0, 1, 2]),
        ("DECIMAL(9,2)", "id <=> 1.001", [None, -2, -1, 0, 1, 2]),
        ("FLOAT", "NOT (id <=> 1.00000001D)", []),
        ("FLOAT", "id <=> 1.0D", [None, -2, -1, 0, 2]),
        ("INT", "NOT (id <=> 1.0D)", [1]),
        ("INT", "id IN (1, 1.5, 2)", [None, -2, -1, 0]),
        ("INT", "id IN (1, 1.5, NULL)", [None, -2, -1, 0, 2]),
        ("INT", "CAST(id AS BIGINT) IN (1, 1.5, NULL)", [None, -2, -1, 0, 2]),
        ("INT", "CAST(id AS BIGINT) < 1.5", [None, 2]),
        ("INT", "CAST(id AS DECIMAL(11,1)) < 1.25", [None, 2]),
        ("BIGINT", "CAST(id AS DECIMAL(21,1)) < 1.25", [None, 2]),
        ("INT", "id NOT IN (1, 1.5, NULL)", [None, -2, -1, 0, 1, 2]),
        ("BIGINT", "id NOT IN (1, 1.5, 2)", [None, 1, 2]),
        ("FLOAT", "id IN (1.00000001D, 2.0D)", [None, -2, -1, 0, 1]),
        ("DECIMAL(9,2)", "id NOT IN (1.001, -1.00)", [None, -1]),
        # Preserve SQL null semantics even when Spark Iceberg cannot translate the simplified comparison.
        ("INT", "id = 1.2D", [None, -2, -1, 0, 1, 2]),
        ("INT", "id <> 1.2D", [None]),
        ("INT", "(id = 1.2D) IS NULL", [-2, -1, 0, 1, 2]),
        ("INT", "id NOT IN (1.2D, 1.3D)", [None]),
        ("INT", "2147483648.0 > id", [None]),
        ("INT", "id < -2147483649.0", [None, -2, -1, 0, 1, 2]),
        ("BIGINT", "id >= 9223372036854775808.0", [None, -2, -1, 0, 1, 2]),
        ("BIGINT", "id > -9223372036854775809.0", [None]),
        ("DECIMAL(9,2)", "id < 10000000.00", [None]),
        ("DECIMAL(9,2)", "id < -10000000.00", [None, -2, -1, 0, 1, 2]),
    ],
)
def test_iceberg_predicate_overwrite_widened_numeric(spark, tmp_path, id_type, condition, remaining):
    table = "iceberg_predicate_overwrite_numeric"
    location = escape_sql_string_literal(str(tmp_path / table))
    spark.sql(f"CREATE TABLE {table} (id {id_type}) USING iceberg PARTITIONED BY (id) LOCATION '{location}'")
    try:
        id_column = F.col("id").cast(id_type).alias("id")
        data = spark.createDataFrame([(-2,), (-1,), (0,), (1,), (2,), (None,)], schema="id INT")
        data.select(id_column).writeTo(table).append()
        spark.range(3, 4).select(id_column).writeTo(table).overwrite(F.expr(condition))
        assert [row.id for row in spark.table(table).orderBy("id").collect()] == [*remaining, 3]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_iceberg_predicate_overwrite_supports_date_identity_partition(spark, tmp_path):
    table_name = "iceberg_predicate_overwrite_date_partition"
    location = tmp_path / table_name
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, event_date DATE, value BIGINT)
        USING iceberg
        PARTITIONED BY (event_date)
        LOCATION '{escaped_location}'
        """
    )
    try:
        schema = "id BIGINT, event_date DATE, value BIGINT"
        first_day = date(2026, 1, 1)
        second_day = date(2026, 1, 2)
        spark.createDataFrame(
            [(1, first_day, 10), (2, second_day, 20), (3, first_day, 30)],
            schema=schema,
        ).writeTo(table_name).append()
        initial_live_files = _live_data_file_paths(location)

        spark.createDataFrame(
            [(4, first_day, 100)],
            schema=schema,
        ).writeTo(table_name).overwrite(F.col("event_date") == first_day)

        rows = spark.table(table_name).select("id", "event_date", "value").orderBy("id")
        assert [tuple(row) for row in rows.collect()] == [
            (2, second_day, 20),
            (4, first_day, 100),
        ]
        assert initial_live_files & _live_data_file_paths(location)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_iceberg_predicate_overwrite_data_column_strict_and_partial(spark, tmp_path):
    table_name = "iceberg_predicate_overwrite_non_partition"
    location = tmp_path / table_name
    _create_partitioned_table(spark, table_name, location)
    try:
        schema = "id BIGINT, category STRING, value BIGINT"
        spark.createDataFrame([(1, "A", 10), (3, "A", None)], schema=schema).coalesce(1).writeTo(table_name).append()
        spark.createDataFrame([(4, "B", 40)], schema=schema).writeTo(table_name).append()
        metadata_before = _metadata_file_count(location)
        replacement = spark.createDataFrame([(2, "A", 20)], schema=schema)

        # Partial match on file containing both non-null and NULL fails without modifying the table.
        with pytest.raises(Exception, match="some, but not all, rows match"):
            replacement.writeTo(table_name).overwrite(F.col("value").isNotNull())
        assert _rows(spark, table_name) == [(1, "A", 10), (3, "A", None), (4, "B", 40)]
        assert _metadata_file_count(location) == metadata_before

        # Strict match on file in partition B (value = 40, no nulls) succeeds and preserves partition A.
        spark.createDataFrame([(5, "B", 50)], schema=schema).writeTo(table_name).overwrite(
            (F.col("category") == "B") & F.col("value").isNotNull()
        )
        assert _rows(spark, table_name) == [(1, "A", 10), (3, "A", None), (5, "B", 50)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_iceberg_predicate_overwrite_unpartitioned_strict_partial_and_unsupported(spark, tmp_path):
    table_name = "iceberg_predicate_overwrite_unpart"
    location = tmp_path / table_name
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val STRING)
        USING iceberg
        LOCATION '{escaped_location}'
        """
    )
    try:
        schema = "id BIGINT, val STRING"
        # Unsupported predicate fails even on an empty table.
        with pytest.raises(Exception, match="Cannot convert overwrite condition"):
            spark.createDataFrame([(1, "a")], schema=schema).writeTo(table_name).overwrite(F.col("id") + 1 < 5)

        # Non-boolean condition fails cleanly.
        with pytest.raises(Exception, match="must evaluate to boolean"):
            spark.createDataFrame([(1, "a")], schema=schema).writeTo(table_name).overwrite(F.col("id"))

        # Equality and compound comparisons with SQL NULL fail cleanly (matches Spark Iceberg).
        for bad_cond in [
            F.col("val") == F.lit(None),
            F.col("val") != F.lit(None),
            F.col("id") < F.lit(None),
            (F.col("id") == 1) & (F.col("val") == F.lit(None)),
            (F.col("id") == 1) | (F.col("val") == F.lit(None)),
            (F.col("id") == 1) & (F.col("id") < F.lit(None)),
            (F.col("id") == 1) | (F.col("val") == F.expr("try_cast(NULL AS STRING)")),
            (F.col("id") == 1) & (F.col("val") == F.expr("try_cast(NULL AS STRING)")),
            (F.col("id") == 1) | (F.col("val") == F.expr("CASE WHEN FALSE THEN 'a' ELSE NULL END")),
            F.col("val").isin(None, None),
        ]:
            with pytest.raises(Exception, match="Cannot convert overwrite condition"):
                spark.createDataFrame([(1, "a")], schema=schema).writeTo(table_name).overwrite(bad_cond)

        spark.createDataFrame([(1, "a"), (2, "b"), (3, "c")], schema=schema).coalesce(1).writeTo(table_name).append()
        file_1_to_3 = _live_data_file_paths(location)
        spark.createDataFrame([(10, "x"), (11, "y")], schema=schema).coalesce(1).writeTo(table_name).append()

        # Partial match on [1, 3] fails and preserves all rows.
        metadata_before = _metadata_file_count(location)
        with pytest.raises(Exception, match="some, but not all, rows match"):
            spark.createDataFrame([(99, "z")], schema=schema).writeTo(table_name).overwrite(F.col("id") < 3)
        assert _metadata_file_count(location) == metadata_before

        # Strict match on [10, 11] replaces only that file and preserves [1, 3].
        spark.createDataFrame([(20, "new")], schema=schema).writeTo(table_name).overwrite(F.col("id") >= 10)
        rows = [(r.id, r.val) for r in spark.table(table_name).orderBy("id").collect()]
        assert rows == [(1, "a"), (2, "b"), (3, "c"), (20, "new")]
        assert file_1_to_3 <= _live_data_file_paths(location)

        # Non-matching predicate appends replacement while keeping existing files.
        spark.createDataFrame([(30, "extra")], schema=schema).writeTo(table_name).overwrite(F.col("id") > 100)
        rows = [(r.id, r.val) for r in spark.table(table_name).orderBy("id").collect()]
        assert rows == [(1, "a"), (2, "b"), (3, "c"), (20, "new"), (30, "extra")]

        # lit(False) replaces nothing; lit(True) replaces all files.
        spark.createDataFrame([(40, "keep")], schema=schema).writeTo(table_name).overwrite(F.lit(False))
        assert len(spark.table(table_name).collect()) == 6

        # Constant-folded NULL predicates: lit(None).isNotNull() / False & (val == NULL) replace nothing,
        # while lit(None).isNull() / True | (val == NULL) replace all files (matches Spark Iceberg).
        spark.createDataFrame([(41, "keep2")], schema=schema).writeTo(table_name).overwrite(F.lit(None).isNotNull())
        spark.createDataFrame([(42, "keep3")], schema=schema).writeTo(table_name).overwrite(
            F.lit(False) & (F.col("val") == F.lit(None))
        )
        assert len(spark.table(table_name).collect()) == 8

        spark.createDataFrame([(90, "fold_true")], schema=schema).writeTo(table_name).overwrite(F.lit(None).isNull())
        assert [(r.id, r.val) for r in spark.table(table_name).orderBy("id").collect()] == [(90, "fold_true")]

        spark.createDataFrame([(95, "or_true")], schema=schema).writeTo(table_name).overwrite(
            F.lit(True) | (F.col("val") == F.lit(None))
        )
        assert [(r.id, r.val) for r in spark.table(table_name).orderBy("id").collect()] == [(95, "or_true")]

        spark.createDataFrame([(100, "only")], schema=schema).writeTo(table_name).overwrite(F.lit(True))
        rows = [(r.id, r.val) for r in spark.table(table_name).orderBy("id").collect()]
        assert rows == [(100, "only")]

        # Reopen with independent PyIceberg reader.
        external = StaticTable.from_metadata(location.as_uri(), properties=pyiceberg_file_io_properties())
        assert [(r["id"], r["val"]) for r in external.scan().to_arrow().to_pylist()] == [(100, "only")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_iceberg_predicate_overwrite_transformed_partitions(spark, tmp_path):
    # 1. Integer truncate(3, id) — mirrors Apache Iceberg PartitionedWritesTestBase.testDataFrameV2Overwrite.
    trunc_table = "iceberg_pred_ow_trunc_int"
    trunc_loc = tmp_path / trunc_table
    spark.sql(f"DROP TABLE IF EXISTS {trunc_table}")
    spark.sql(
        f"""
        CREATE TABLE {trunc_table} (id BIGINT, data STRING)
        USING iceberg
        PARTITIONED BY (truncate(3, id))
        LOCATION '{escape_sql_string_literal(str(trunc_loc))}'
        """
    )
    try:
        schema = "id BIGINT, data STRING"
        spark.createDataFrame([(1, "a"), (2, "b"), (3, "c")], schema=schema).writeTo(trunc_table).append()
        # Partial match inside partition 0 ([1, 2]) must fail.
        with pytest.raises(Exception, match="some, but not all, rows match"):
            spark.createDataFrame([(4, "d")], schema=schema).writeTo(trunc_table).overwrite(F.col("id") < 2)
        # Strict match on partition 0 (id < 3) replaces [1, 2] and preserves [3].
        spark.createDataFrame([(4, "d"), (5, "e")], schema=schema).writeTo(trunc_table).overwrite(F.col("id") < 3)
        assert [(r.id, r.data) for r in spark.table(trunc_table).orderBy("id").collect()] == [
            (3, "c"),
            (4, "d"),
            (5, "e"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {trunc_table}")

    # 2. String truncate(3, cat) with startsWith and LIKE prefix.
    str_table = "iceberg_pred_ow_trunc_str"
    str_loc = tmp_path / str_table
    spark.sql(f"DROP TABLE IF EXISTS {str_table}")
    spark.sql(
        f"""
        CREATE TABLE {str_table} (id INT, cat STRING)
        USING iceberg
        PARTITIONED BY (truncate(3, cat))
        LOCATION '{escape_sql_string_literal(str(str_loc))}'
        """
    )
    try:
        schema = "id INT, cat STRING"
        spark.createDataFrame([(1, "abc1"), (2, "abc2"), (3, "xyz1")], schema=schema).writeTo(str_table).append()
        with pytest.raises(Exception, match="some, but not all, rows match"):
            spark.createDataFrame([(9, "abc1")], schema=schema).writeTo(str_table).overwrite(
                F.col("cat").startswith("abc1")
            )
        spark.createDataFrame([(10, "abc9")], schema=schema).writeTo(str_table).overwrite(
            F.col("cat").startswith("abc")
        )
        assert [(r.id, r.cat) for r in spark.table(str_table).orderBy("id").collect()] == [
            (3, "xyz1"),
            (10, "abc9"),
        ]
        spark.createDataFrame([(11, "abc8")], schema=schema).writeTo(str_table).append()
        spark.createDataFrame([(20, "abc0")], schema=schema).writeTo(str_table).overwrite(F.col("cat").like("abc%"))
        assert [(r.id, r.cat) for r in spark.table(str_table).orderBy("id").collect()] == [
            (3, "xyz1"),
            (20, "abc0"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {str_table}")

    # 3. Temporal transforms: years(ts) on DATE and hours(ts) on TIMESTAMP.
    year_table = "iceberg_pred_ow_years"
    year_loc = tmp_path / year_table
    spark.sql(f"DROP TABLE IF EXISTS {year_table}")
    spark.sql(
        f"""
        CREATE TABLE {year_table} (id INT, d DATE)
        USING iceberg
        PARTITIONED BY (years(d))
        LOCATION '{escape_sql_string_literal(str(year_loc))}'
        """
    )
    try:
        schema = "id INT, d DATE"
        spark.createDataFrame(
            [(1, date(2024, 1, 15)), (2, date(2024, 11, 20)), (3, date(2025, 2, 10))],
            schema=schema,
        ).writeTo(year_table).append()
        with pytest.raises(Exception, match="some, but not all, rows match"):
            spark.createDataFrame([(10, date(2024, 3, 1))], schema=schema).writeTo(year_table).overwrite(
                F.col("d") < F.lit(date(2024, 6, 1))
            )
        spark.createDataFrame([(10, date(2024, 3, 1))], schema=schema).writeTo(year_table).overwrite(
            F.col("d") < F.lit(date(2025, 1, 1))
        )
        assert [(r.id, r.d) for r in spark.table(year_table).orderBy("id").collect()] == [
            (3, date(2025, 2, 10)),
            (10, date(2024, 3, 1)),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {year_table}")

    hour_table = "iceberg_pred_ow_hours"
    hour_loc = tmp_path / hour_table
    spark.sql(f"DROP TABLE IF EXISTS {hour_table}")
    spark.sql(
        f"""
        CREATE TABLE {hour_table} (id INT, ts TIMESTAMP)
        USING iceberg
        PARTITIONED BY (hours(ts))
        LOCATION '{escape_sql_string_literal(str(hour_loc))}'
        """
    )
    try:
        spark.sql(
            """
            SELECT * FROM VALUES
              (1, TIMESTAMP '2025-01-01 00:15:00+00:00'),
              (2, TIMESTAMP '2025-01-01 00:45:00+00:00'),
              (3, TIMESTAMP '2025-01-01 01:15:00+00:00')
            AS t(id, ts)
            """
        ).writeTo(hour_table).append()
        with pytest.raises(Exception, match="some, but not all, rows match"):
            spark.sql("SELECT 9 AS id, TIMESTAMP '2025-01-01 00:10:00+00:00' AS ts").writeTo(hour_table).overwrite(
                F.col("ts") < F.lit("2025-01-01 00:30:00+00:00").cast("timestamp")
            )
        spark.sql("SELECT 10 AS id, TIMESTAMP '2025-01-01 00:20:00+00:00' AS ts").writeTo(hour_table).overwrite(
            F.col("ts") < F.lit("2025-01-01 01:00:00+00:00").cast("timestamp")
        )
        ids = [r.id for r in spark.table(hour_table).orderBy("id").collect()]
        assert ids == [3, 10]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {hour_table}")

    # 4. Bucket transform: bucket(4, id) — strict single-value file succeeds, multi-value fails, NULL partition succeeds.
    bkt_table = "iceberg_pred_ow_bucket"
    bkt_loc = tmp_path / bkt_table
    spark.sql(f"DROP TABLE IF EXISTS {bkt_table}")
    spark.sql(
        f"""
        CREATE TABLE {bkt_table} (id INT, val STRING)
        USING iceberg
        PARTITIONED BY (bucket(4, id))
        LOCATION '{escape_sql_string_literal(str(bkt_loc))}'
        """
    )
    try:
        schema = "id INT, val STRING"
        spark.createDataFrame([(1, "only_one")], schema=schema).writeTo(bkt_table).append()
        spark.createDataFrame([(2, "two"), (3, "three")], schema=schema).writeTo(bkt_table).append()
        spark.createDataFrame([(None, "null_row")], schema=schema).writeTo(bkt_table).append()

        # Single-value file (id=1) matches strictly via metrics while other buckets are pruned.
        spark.createDataFrame([(1, "replaced")], schema=schema).writeTo(bkt_table).overwrite(F.col("id") == 1)
        assert [(r.id, r.val) for r in spark.table(bkt_table).orderBy(F.col("id").asc_nulls_last()).collect()] == [
            (1, "replaced"),
            (2, "two"),
            (3, "three"),
            (None, "null_row"),
        ]

        # NULL partition matched strictly by isNull().
        spark.createDataFrame([(None, "new_null")], schema=schema).writeTo(bkt_table).overwrite(F.col("id").isNull())
        assert [(r.id, r.val) for r in spark.table(bkt_table).orderBy(F.col("id").asc_nulls_last()).collect()] == [
            (1, "replaced"),
            (2, "two"),
            (3, "three"),
            (None, "new_null"),
        ]

        # Multi-value file in same bucket fails partial match.
        # Add two values that hash to the same bucket as id=1 by writing them together in one file.
        spark.createDataFrame([(1, "a"), (100, "b")], schema=schema).coalesce(1).writeTo(bkt_table).append()
        # Even if 1 and 100 land in different buckets, find two values with the same bucket(4, id) or test a file with 2 values.
        # Overwriting id=1 when a file has id=1 and another value in the same bucket triggers partial match:
        same_bucket_rows = [(i, f"v{i}") for i in range(10, 22)]
        spark.createDataFrame(same_bucket_rows, schema=schema).writeTo(bkt_table).append()
        with pytest.raises(Exception, match="some, but not all, rows match"):
            spark.createDataFrame([(10, "x")], schema=schema).writeTo(bkt_table).overwrite(F.col("id") == 10)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {bkt_table}")


def test_iceberg_predicate_overwrite_partition_evolution(spark, tmp_path):
    # 1. Spec 0: PARTITIONED BY (p1) -> Spec 1: ADD PARTITION FIELD p2.
    evo_table = "iceberg_pred_ow_evo"
    evo_loc = tmp_path / evo_table
    spark.sql(f"DROP TABLE IF EXISTS {evo_table}")
    spark.sql(
        f"""
        CREATE TABLE {evo_table} (id INT, p1 STRING, p2 STRING)
        USING iceberg
        PARTITIONED BY (p1)
        LOCATION '{escape_sql_string_literal(str(evo_loc))}'
        """
    )
    try:
        schema = "id INT, p1 STRING, p2 STRING"
        spark.createDataFrame([(1, "A", "x"), (2, "B", "y")], schema=schema).writeTo(evo_table).append()
        spark.sql(f"ALTER TABLE {evo_table} ADD PARTITION FIELD p2")
        spark.createDataFrame([(3, "A", "z"), (4, "B", "w")], schema=schema).writeTo(evo_table).append()

        spark.createDataFrame([(5, "A", "new")], schema=schema).writeTo(evo_table).overwrite(F.col("p1") == "A")
        assert [(r.id, r.p1, r.p2) for r in spark.table(evo_table).orderBy("id").collect()] == [
            (2, "B", "y"),
            (4, "B", "w"),
            (5, "A", "new"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {evo_table}")

    # 2. Unpartitioned -> ADD PARTITION FIELD cat -> DROP PARTITION FIELD cat (void).
    void_table = "iceberg_pred_ow_evo_void"
    void_loc = tmp_path / void_table
    spark.sql(f"DROP TABLE IF EXISTS {void_table}")
    spark.sql(
        f"""
        CREATE TABLE {void_table} (id INT, cat STRING)
        USING iceberg
        LOCATION '{escape_sql_string_literal(str(void_loc))}'
        """
    )
    try:
        schema = "id INT, cat STRING"
        spark.createDataFrame([(1, "A")], schema=schema).writeTo(void_table).append()
        spark.sql(f"ALTER TABLE {void_table} ADD PARTITION FIELD cat")
        spark.createDataFrame([(2, "A"), (3, "B")], schema=schema).writeTo(void_table).append()

        # Spec 0 unpartitioned file (only 'A') + Spec 1 partitioned file ('A') both strictly match.
        spark.createDataFrame([(4, "A")], schema=schema).writeTo(void_table).overwrite(F.col("cat") == "A")
        assert [(r.id, r.cat) for r in spark.table(void_table).orderBy("id").collect()] == [(3, "B"), (4, "A")]

        # Drop partition field (void transform in spec 2) and insert another 'B' file.
        spark.sql(f"ALTER TABLE {void_table} DROP PARTITION FIELD cat")
        spark.createDataFrame([(5, "B")], schema=schema).writeTo(void_table).append()
        spark.createDataFrame([(6, "B")], schema=schema).writeTo(void_table).overwrite(F.col("cat") == "B")
        assert [(r.id, r.cat) for r in spark.table(void_table).orderBy("id").collect()] == [(4, "A"), (6, "B")]

        # Unpartitioned/void file with mixed values must fail partial match.
        spark.createDataFrame([(7, "A"), (8, "B")], schema=schema).coalesce(1).writeTo(void_table).append()
        with pytest.raises(Exception, match="some, but not all, rows match"):
            spark.createDataFrame([(9, "A")], schema=schema).writeTo(void_table).overwrite(F.col("cat") == "A")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {void_table}")

    # 3. Replace partition field: days(ts) -> hours(ts).
    repl_table = "iceberg_pred_ow_evo_replace"
    repl_loc = tmp_path / repl_table
    spark.sql(f"DROP TABLE IF EXISTS {repl_table}")
    spark.sql(
        f"""
        CREATE TABLE {repl_table} (id INT, ts TIMESTAMP)
        USING iceberg
        PARTITIONED BY (days(ts))
        LOCATION '{escape_sql_string_literal(str(repl_loc))}'
        """
    )
    try:
        spark.sql(
            """
            SELECT * FROM VALUES
              (1, TIMESTAMP '2025-01-01 05:00:00+00:00'),
              (2, TIMESTAMP '2025-01-02 05:00:00+00:00')
            AS t(id, ts)
            """
        ).writeTo(repl_table).append()
        spark.sql(f"ALTER TABLE {repl_table} REPLACE PARTITION FIELD days(ts) WITH hours(ts)")
        spark.sql(
            """
            SELECT * FROM VALUES
              (3, TIMESTAMP '2025-01-01 10:00:00+00:00'),
              (4, TIMESTAMP '2025-01-02 10:00:00+00:00')
            AS t(id, ts)
            """
        ).writeTo(repl_table).append()
        spark.sql("SELECT 5 AS id, TIMESTAMP '2025-01-01 12:00:00+00:00' AS ts").writeTo(repl_table).overwrite(
            F.col("ts") < F.lit("2025-01-02 00:00:00+00:00").cast("timestamp")
        )
        assert [r.id for r in spark.table(repl_table).orderBy("id").collect()] == [2, 4, 5]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {repl_table}")


def test_iceberg_predicate_overwrite_compound_casts_schema_evo_and_nulls(spark, tmp_path):
    table_name = "iceberg_pred_ow_compound"
    location = tmp_path / table_name
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id INT, cat STRING, val STRING)
        USING iceberg
        PARTITIONED BY (cat)
        LOCATION '{escape_sql_string_literal(str(location))}'
        """
    )
    try:
        schema = "id INT, cat STRING, val STRING"
        spark.createDataFrame(
            [(1, "A", "x"), (2, "B", "y"), (3, "C", "z"), (4, None, "n")],
            schema=schema,
        ).writeTo(table_name).append()

        # Case-insensitive column name + IN predicate (including NULL element) replaces A and B, preserves C and NULL.
        spark.createDataFrame([(10, "A", "new_a")], schema=schema).writeTo(table_name).overwrite(
            F.col("CAT").isin("A", "B", None)
        )
        assert [(r.id, r.cat, r.val) for r in spark.table(table_name).orderBy("id").collect()] == [
            (3, "C", "z"),
            (4, None, "n"),
            (10, "A", "new_a"),
        ]

        # NOT IN preserves NULL partition (SQL 3-valued logic: NULL NOT IN ('A') is NULL, not TRUE).
        spark.createDataFrame([(20, "D", "new_d")], schema=schema).writeTo(table_name).overwrite(
            ~F.col("cat").isin("A")
        )
        assert [(r.id, r.cat, r.val) for r in spark.table(table_name).orderBy("id").collect()] == [
            (4, None, "n"),
            (10, "A", "new_a"),
            (20, "D", "new_d"),
        ]

        # eqNullSafe (<=> None) matches NULL partition.
        spark.createDataFrame([(30, None, "new_n")], schema=schema).writeTo(table_name).overwrite(
            F.col("cat").eqNullSafe(None)
        )
        assert [(r.id, r.cat, r.val) for r in spark.table(table_name).orderBy("id").collect()] == [
            (10, "A", "new_a"),
            (20, "D", "new_d"),
            (30, None, "new_n"),
        ]

        # Widened cast: INT column compared with BIGINT literal.
        spark.createDataFrame([(40, "A", "casted")], schema=schema).writeTo(table_name).overwrite(
            (F.col("cat") == "A") & (F.col("id") <= F.lit(15).cast("bigint"))
        )
        assert [(r.id, r.cat, r.val) for r in spark.table(table_name).orderBy("id").collect()] == [
            (20, "D", "new_d"),
            (30, None, "new_n"),
            (40, "A", "casted"),
        ]

        # Schema evolution: rename partition column, promote INT -> BIGINT, add column.
        spark.sql(f"ALTER TABLE {table_name} RENAME COLUMN cat TO category")
        spark.sql(f"ALTER TABLE {table_name} ALTER COLUMN id TYPE BIGINT")
        spark.sql(f"ALTER TABLE {table_name} ADD COLUMN extra STRING")

        spark.createDataFrame(
            [(50, "D", "evolved", "hi")],
            schema="id BIGINT, category STRING, val STRING, extra STRING",
        ).writeTo(table_name).overwrite(F.col("category") == "D")
        assert [(r.id, r.category, r.val, r.extra) for r in spark.table(table_name).orderBy("id").collect()] == [
            (30, None, "new_n", None),
            (40, "A", "casted", None),
            (50, "D", "evolved", "hi"),
        ]

        # Added column missing stats in older files cannot prove all_match for isNull().
        with pytest.raises(Exception, match="some, but not all, rows match"):
            spark.createDataFrame(
                [(60, "A", "x", "y")],
                schema="id BIGINT, category STRING, val STRING, extra STRING",
            ).writeTo(table_name).overwrite(F.col("extra").isNull())
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_iceberg_predicate_overwrite_nested_struct_fields(spark, tmp_path):
    # Unpartitioned nested struct: strict metrics do not prove all_match (matches Spark Iceberg).
    unpart_table = "iceberg_pred_ow_struct_unpart"
    unpart_loc = tmp_path / unpart_table
    spark.sql(f"DROP TABLE IF EXISTS {unpart_table}")
    spark.sql(
        f"""
        CREATE TABLE {unpart_table} (id INT, s STRUCT<a: INT>)
        USING iceberg
        LOCATION '{escape_sql_string_literal(str(unpart_loc))}'
        """
    )
    try:
        spark.sql("SELECT * FROM VALUES (1, named_struct('a', 1)), (2, named_struct('a', 1)) AS t(id, s)").writeTo(
            unpart_table
        ).append()
        with pytest.raises(Exception, match="some, but not all, rows match"):
            spark.sql("SELECT 3 AS id, named_struct('a', 1) AS s").writeTo(unpart_table).overwrite(F.col("s.a") == 1)
        # Disjoint nested metric prunes the file safely.
        spark.sql("SELECT 3 AS id, named_struct('a', 99) AS s").writeTo(unpart_table).overwrite(F.col("s.a") == 99)
        assert [(r.id, r.s.a) for r in spark.table(unpart_table).orderBy("id").collect()] == [(1, 1), (2, 1), (3, 99)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {unpart_table}")

    # Partitioned by nested struct field: partition value proves all_match.
    part_table = "iceberg_pred_ow_struct_part"
    part_loc = tmp_path / part_table
    spark.sql(f"DROP TABLE IF EXISTS {part_table}")
    spark.sql(
        f"""
        CREATE TABLE {part_table} (id INT, s STRUCT<a: INT>)
        USING iceberg
        PARTITIONED BY (s.a)
        LOCATION '{escape_sql_string_literal(str(part_loc))}'
        """
    )
    try:
        spark.sql("SELECT * FROM VALUES (1, named_struct('a', 1)), (2, named_struct('a', 2)) AS t(id, s)").writeTo(
            part_table
        ).append()
        spark.sql("SELECT 3 AS id, named_struct('a', 1) AS s").writeTo(part_table).overwrite(F.col("s.a") == 1)
        assert [(r.id, r.s.a) for r in spark.table(part_table).orderBy("id").collect()] == [(2, 2), (3, 1)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {part_table}")

    # Partitioned by nested boolean struct field: bare F.col("s.flag") and ~F.col("s.flag") work.
    bool_table = "iceberg_pred_ow_struct_bool"
    bool_loc = tmp_path / bool_table
    spark.sql(f"DROP TABLE IF EXISTS {bool_table}")
    spark.sql(
        f"""
        CREATE TABLE {bool_table} (id INT, s STRUCT<flag: BOOLEAN>)
        USING iceberg
        PARTITIONED BY (s.flag)
        LOCATION '{escape_sql_string_literal(str(bool_loc))}'
        """
    )
    try:
        spark.sql(
            "SELECT * FROM VALUES (1, named_struct('flag', true)), (2, named_struct('flag', false)) AS t(id, s)"
        ).writeTo(bool_table).append()
        spark.sql("SELECT 3 AS id, named_struct('flag', true) AS s").writeTo(bool_table).overwrite(F.col("s.flag"))
        assert [(r.id, r.s.flag) for r in spark.table(bool_table).orderBy("id").collect()] == [
            (2, False),
            (3, True),
        ]
        spark.sql("SELECT 4 AS id, named_struct('flag', false) AS s").writeTo(bool_table).overwrite(~F.col("s.flag"))
        assert [(r.id, r.s.flag) for r in spark.table(bool_table).orderBy("id").collect()] == [
            (3, True),
            (4, False),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {bool_table}")

    # Dotted top-level column `s.a` must not bind to nested struct field s.a.
    dotted_table = "iceberg_pred_ow_dotted_top"
    dotted_loc = tmp_path / dotted_table
    spark.sql(f"DROP TABLE IF EXISTS {dotted_table}")
    spark.sql(
        f"""
        CREATE TABLE {dotted_table} (`s.a` INT, s STRUCT<a: INT>)
        USING iceberg
        PARTITIONED BY (s.a)
        LOCATION '{escape_sql_string_literal(str(dotted_loc))}'
        """
    )
    try:
        spark.sql("SELECT 10 AS `s.a`, named_struct('a', 1) AS s").writeTo(dotted_table).append()
        spark.sql("SELECT 20 AS `s.a`, named_struct('a', 2) AS s").writeTo(dotted_table).append()
        # Top-level `s.a` values are 10 and 20, so `s.a` == 1 matches nothing and must preserve both rows.
        spark.sql("SELECT 99 AS `s.a`, named_struct('a', 1) AS s").writeTo(dotted_table).overwrite(F.col("`s.a`") == 1)
        assert [(r["s.a"], r.s.a) for r in spark.table(dotted_table).orderBy("`s.a`").collect()] == [
            (10, 1),
            (20, 2),
            (99, 1),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {dotted_table}")

    # Multi-level nested struct fields (s.inner.b and bare boolean s.inner.flag).
    deep_table = "iceberg_pred_ow_struct_deep"
    deep_loc = tmp_path / deep_table
    spark.sql(f"DROP TABLE IF EXISTS {deep_table}")
    spark.sql(
        f"""
        CREATE TABLE {deep_table} (id INT, s STRUCT<inner: STRUCT<b: STRING, flag: BOOLEAN>>)
        USING iceberg
        PARTITIONED BY (s.inner.b, s.inner.flag)
        LOCATION '{escape_sql_string_literal(str(deep_loc))}'
        """
    )
    try:
        spark.sql(
            """
            SELECT * FROM VALUES
              (1, named_struct('inner', named_struct('b', 'x', 'flag', true))),
              (2, named_struct('inner', named_struct('b', 'y', 'flag', false)))
            AS t(id, s)
            """
        ).writeTo(deep_table).append()
        spark.sql("SELECT 3 AS id, named_struct('inner', named_struct('b', 'x', 'flag', false)) AS s").writeTo(
            deep_table
        ).overwrite(F.col("s.inner.b") == "x")
        assert [(r.id, r.s.inner.b, r.s.inner.flag) for r in spark.table(deep_table).orderBy("id").collect()] == [
            (2, "y", False),
            (3, "x", False),
        ]
        spark.sql("SELECT 4 AS id, named_struct('inner', named_struct('b', 'z', 'flag', true)) AS s").writeTo(
            deep_table
        ).overwrite(~F.col("s.inner.flag"))
        assert [(r.id, r.s.inner.b, r.s.inner.flag) for r in spark.table(deep_table).orderBy("id").collect()] == [
            (4, "z", True),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {deep_table}")


def test_iceberg_nested_struct_scan_and_overwrite_with_partial_value_counts(spark, sql_catalog):
    identifier = "default.nested_partial_value_counts"
    table_name = "iceberg_nested_partial_value_counts"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(1, "id", IntegerType(), required=False),
            NestedField(
                2,
                "s",
                StructType(
                    NestedField(
                        3,
                        "inner",
                        StructType(
                            NestedField(4, "b", StringType(), required=False),
                            NestedField(5, "flag", BooleanType(), required=False),
                        ),
                        required=False,
                    )
                ),
                required=False,
            ),
        ),
    )
    try:
        inner_type = pa.struct([("b", pa.string()), ("flag", pa.bool_())])
        struct_type = pa.struct([("inner", inner_type)])
        table.append(
            pa.table(
                {
                    "id": pa.array([1, 2], type=pa.int32()),
                    "s": pa.array([None, {"inner": {"b": "x", "flag": True}}], type=struct_type),
                }
            )
        )
        # Simulate non-Dremel / optional-parent-struct metrics where child value_counts only
        # cover non-null parent structs (value_counts < record_count, null_value_counts = 0).
        snap = table.current_snapshot()
        mf = snap.manifests(table.io)[0]
        entry = mf.fetch_manifest_entry(table.io)[0]
        old = entry.data_file
        entry.data_file = PyIcebergDataFile.from_args(
            content=old.content,
            file_path=old.file_path,
            file_format=old.file_format,
            partition=old.partition,
            record_count=old.record_count,
            file_size_in_bytes=old.file_size_in_bytes,
            column_sizes=dict(old.column_sizes or {}),
            value_counts={1: 2, 4: 1, 5: 1},
            null_value_counts={1: 0, 4: 0, 5: 0},
            nan_value_counts=dict(old.nan_value_counts or {}),
            lower_bounds=dict(old.lower_bounds or {}),
            upper_bounds=dict(old.upper_bounds or {}),
            key_metadata=old.key_metadata,
            split_offsets=old.split_offsets,
            equality_ids=old.equality_ids,
            sort_order_id=old.sort_order_id,
            spec_id=old.spec_id,
        )
        with write_manifest(
            format_version=2,
            spec=table.spec(),
            schema=table.schema(),
            output_file=table.io.new_output(mf.manifest_path),
            snapshot_id=snap.snapshot_id,
            avro_compression="deflate",
        ) as writer:
            writer.add_entry(entry)

        location = escape_sql_string_literal(table.location())
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        spark.sql(f"CREATE TABLE {table_name} USING iceberg LOCATION '{location}'")

        df = spark.table(table_name)
        assert [r.id for r in df.filter(F.col("s.inner.b") == "x").select("id").orderBy("id").collect()] == [2]
        assert df.filter(F.col("s.inner.b") == "x").count() == 1
        assert [r.id for r in df.filter(F.col("s.inner.flag")).select("id").orderBy("id").collect()] == [2]
        assert [r.id for r in df.filter(F.col("s.inner.b").isNull()).select("id").orderBy("id").collect()] == [1]

        with pytest.raises(Exception, match="some, but not all, rows match"):
            spark.sql("SELECT 3 AS id, named_struct('inner', named_struct('b', 'y', 'flag', false)) AS s").writeTo(
                table_name
            ).overwrite(F.col("s.inner.b").isNull())
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        sql_catalog.drop_table(identifier)


def test_iceberg_predicate_overwrite_all_null_float_file(spark, tmp_path):
    table_name = "iceberg_pred_ow_all_null_double"
    location = tmp_path / table_name
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id INT, d DOUBLE)
        USING iceberg
        LOCATION '{escape_sql_string_literal(str(location))}'
        """
    )
    try:
        schema = "id INT, d DOUBLE"
        spark.createDataFrame([(1, None), (2, None)], schema=schema).coalesce(1).writeTo(table_name).append()
        spark.createDataFrame([(3, 3.5)], schema=schema).coalesce(1).writeTo(table_name).append()
        spark.createDataFrame([(9, 9.0)], schema=schema).writeTo(table_name).overwrite(F.col("d").isNull())
        assert [(r.id, r.d) for r in spark.table(table_name).orderBy("id").collect()] == [
            (3, 3.5),
            (9, 9.0),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_iceberg_float_widened_negative_nan_scan_and_overwrite(spark, sql_catalog):
    identifier = "default.float_widened_neg_nan"
    table_name = "iceberg_float_widened_neg_nan"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(1, "id", IntegerType(), required=False),
            NestedField(2, "f", FloatType(), required=False),
        ),
    )
    try:
        table.append(
            pa.table(
                {
                    "id": pa.array([1, 2], type=pa.int32()),
                    "f": pa.array([1.0, 2.0], type=pa.float32()),
                }
            )
        )
        snap = table.current_snapshot()
        mf = snap.manifests(table.io)[0]
        entry = mf.fetch_manifest_entry(table.io)[0]
        old = entry.data_file
        entry.data_file = PyIcebergDataFile.from_args(
            content=old.content,
            file_path=old.file_path,
            file_format=old.file_format,
            partition=old.partition,
            record_count=old.record_count,
            file_size_in_bytes=old.file_size_in_bytes,
            column_sizes=dict(old.column_sizes or {}),
            value_counts=dict(old.value_counts or {}),
            null_value_counts=dict(old.null_value_counts or {}),
            nan_value_counts={2: 0},
            lower_bounds=dict(old.lower_bounds or {}),
            upper_bounds=dict(old.upper_bounds or {}),
            key_metadata=old.key_metadata,
            split_offsets=old.split_offsets,
            equality_ids=old.equality_ids,
            sort_order_id=old.sort_order_id,
            spec_id=old.spec_id,
        )
        with write_manifest(
            format_version=2,
            spec=table.spec(),
            schema=table.schema(),
            output_file=table.io.new_output(mf.manifest_path),
            snapshot_id=snap.snapshot_id,
            avro_compression="deflate",
        ) as writer:
            writer.add_entry(entry)

        location = escape_sql_string_literal(table.location())
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        spark.sql(f"CREATE TABLE {table_name} USING iceberg LOCATION '{location}'")

        neg_nan = struct.unpack(">d", bytes.fromhex("fff8000000000000"))[0]
        pos_nan = float("nan")
        df = spark.table(table_name)

        assert [r.id for r in df.filter(F.col("f") < F.lit(neg_nan)).orderBy("id").collect()] == []
        assert df.filter(F.col("f") < F.lit(neg_nan)).count() == 0
        assert [r.id for r in df.filter(F.col("f") > F.lit(neg_nan)).orderBy("id").collect()] == [1, 2]
        assert df.filter(F.col("f") > F.lit(neg_nan)).count() == 2
        assert [r.id for r in df.filter(F.col("f") < F.lit(pos_nan)).orderBy("id").collect()] == [1, 2]
        assert [r.id for r in df.filter(F.col("f") > F.lit(pos_nan)).orderBy("id").collect()] == []

        # f < -NaN matches 0 rows and must preserve existing rows when appending replacement.
        spark.createDataFrame([(3, 3.0)], schema="id INT, f FLOAT").writeTo(table_name).overwrite(
            F.col("f") < F.lit(neg_nan)
        )
        assert [r.id for r in spark.table(table_name).orderBy("id").collect()] == [1, 2, 3]

        # f > -NaN matches all finite rows in the first file (nan_value_counts = 0),
        # while the Sail-written second file has unknown nan_value_counts and fails partial match
        # until we filter strictly to the first file's range.
        spark.createDataFrame([(4, 4.0)], schema="id INT, f FLOAT").writeTo(table_name).overwrite(
            (F.col("f") > F.lit(neg_nan)) & (F.col("id") <= 2)
        )
        assert [r.id for r in spark.table(table_name).orderBy("id").collect()] == [3, 4]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        sql_catalog.drop_table(identifier)


def test_iceberg_predicate_overwrite_preserves_null_rows_on_not_equal(spark, tmp_path):
    table_name = "iceberg_pred_ow_null_neq"
    location = tmp_path / table_name
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id INT, val STRING)
        USING iceberg
        LOCATION '{escape_sql_string_literal(str(location))}'
        """
    )
    try:
        schema = "id INT, val STRING"
        spark.createDataFrame([(1, None), (2, "b")], schema=schema).coalesce(1).writeTo(table_name).append()
        # NULL != 'a' evaluates to NULL (not TRUE), so deleting this file would lose row (1, NULL).
        with pytest.raises(Exception, match="some, but not all, rows match"):
            spark.createDataFrame([(9, "z")], schema=schema).writeTo(table_name).overwrite(F.col("val") != "a")
        assert [(r.id, r.val) for r in spark.table(table_name).orderBy("id").collect()] == [(1, None), (2, "b")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("mode", ["predicate", "dynamic"])
def test_iceberg_scoped_overwrite_assigns_v3_lineage(spark, tmp_path, mode):
    table_name = f"iceberg_scoped_overwrite_v3_{mode}"
    location = tmp_path / table_name
    _create_partitioned_table(spark, table_name, location)
    try:
        spark.sql(f"ALTER TABLE {table_name} SET TBLPROPERTIES ('format-version' = '3')")
        schema = "id BIGINT, category STRING, value BIGINT"
        replacement = spark.createDataFrame([(2, "A", 20)], schema=schema)
        writer = replacement.writeTo(table_name)

        def overwrite():
            if mode == "predicate":
                writer.overwrite(F.col("category") == "A")
            else:
                writer.overwritePartitions()

        overwrite()
        from pysail.testing._dev.spark.steps.iceberg import _current_row_lineage, _find_latest_metadata

        lineage = _current_row_lineage(location)
        assert set(lineage) == {2}
        assert lineage[2][1] == _find_latest_metadata(location)["last-sequence-number"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def _latest_metadata(location: Path) -> dict:
    from pysail.testing._dev.spark.steps.iceberg import _find_latest_metadata

    return _find_latest_metadata(location)


def _live_delete_rows(spark, table_name: str) -> list[tuple[int, str, int]]:
    rows = (
        spark.sql(f"SELECT content, file_path, record_count FROM {table_name}.files WHERE content != 0")  # noqa: S608
        .orderBy("content", "file_path")
        .collect()
    )
    return [(int(row["content"]), str(row["file_path"]), int(row["record_count"])) for row in rows]


def _run_scoped_overwrite(spark, table_name: str, replacement_df, mode: str, category_value: str) -> None:
    if mode == "predicate":
        replacement_df.writeTo(table_name).overwrite(F.col("category") == category_value)
    elif mode == "dynamic":
        replacement_df.writeTo(table_name).overwritePartitions()
    elif mode == "sql_dynamic":
        view = f"tmp_view_{table_name}_{mode}"
        replacement_df.createOrReplaceTempView(view)
        previous = spark.conf.get("spark.sql.sources.partitionOverwriteMode", "static")
        try:
            spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
            spark.sql(f"INSERT OVERWRITE TABLE {table_name} SELECT id, category, value FROM {view}")  # noqa: S608
        finally:
            spark.conf.set("spark.sql.sources.partitionOverwriteMode", previous)
            spark.catalog.dropTempView(view)
    else:
        msg = f"unsupported mode: {mode}"
        raise ValueError(msg)


@pytest.mark.parametrize("granularity", ["file", "partition"])
@pytest.mark.parametrize("mode", ["predicate", "dynamic", "sql_dynamic"])
def test_iceberg_scoped_overwrite_v2_position_deletes(spark, tmp_path, granularity, mode):
    table_name = f"iceberg_ow_v2_pos_{granularity}_{mode}"
    location = tmp_path / table_name
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, category STRING, value BIGINT)
        USING iceberg
        PARTITIONED BY (category)
        LOCATION '{escaped_location}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.granularity' = '{granularity}'
        )
        """
    )
    try:
        schema = "id BIGINT, category STRING, value BIGINT"
        # Two separate appends create two files per partition, each with both deleted and surviving rows
        # so MoR writes real position delete files (2 per partition for file granularity, 1 per partition for partition).
        spark.createDataFrame(
            [(1, "A", 10), (11, "A", 110), (2, "B", 20), (12, "B", 120)],
            schema=schema,
        ).writeTo(table_name).append()
        spark.createDataFrame(
            [(3, "A", 30), (13, "A", 130), (4, "B", 40), (14, "B", 140)],
            schema=schema,
        ).writeTo(table_name).append()
        spark.sql(f"DELETE FROM {table_name} WHERE id IN (1, 2, 3, 4)")  # noqa: S608

        expected_before = [(11, "A", 110), (12, "B", 120), (13, "A", 130), (14, "B", 140)]
        assert _rows(spark, table_name) == expected_before
        deletes_before = _live_delete_rows(spark, table_name)
        expected_per_partition = 2 if granularity == "file" else 1
        assert len(deletes_before) == expected_per_partition * 2
        assert all(content == 1 for content, _, _ in deletes_before)
        pre_overwrite_snapshot_id = _latest_metadata(location)["current-snapshot-id"]

        # Re-inserting id=1 in partition A must not be masked by removed deletes; partition B deletes remain active.
        replacement_a = spark.createDataFrame([(1, "A", 111), (5, "A", 500)], schema=schema)
        _run_scoped_overwrite(spark, table_name, replacement_a, mode, "A")

        assert _rows(spark, table_name) == [(1, "A", 111), (5, "A", 500), (12, "B", 120), (14, "B", 140)]
        deletes_after_a = _live_delete_rows(spark, table_name)
        assert len(deletes_after_a) == expected_per_partition
        meta_a = _latest_metadata(location)
        summary_a = meta_a["snapshots"][-1]["summary"]
        assert summary_a["operation"] == "overwrite"
        assert summary_a["removed-delete-files"] == str(expected_per_partition)
        assert summary_a["removed-position-delete-files"] == str(expected_per_partition)
        assert summary_a["removed-position-deletes"] == "2"
        assert summary_a["total-delete-files"] == str(expected_per_partition)
        assert summary_a["total-position-deletes"] == "2"
        assert summary_a["total-equality-deletes"] == "0"

        # Time travel to the pre-overwrite snapshot still reads the original rows with all deletes applied.
        historical = (
            spark.read.format("iceberg")
            .option("snapshot-id", str(pre_overwrite_snapshot_id))
            .load(str(location))
            .select("id", "category", "value")
            .orderBy("id")
        )
        assert [tuple(r) for r in historical.collect()] == expected_before

        # Overwriting partition B removes the remaining position delete file(s).
        replacement_b = spark.createDataFrame([(2, "B", 222)], schema=schema)
        _run_scoped_overwrite(spark, table_name, replacement_b, mode, "B")

        assert _rows(spark, table_name) == [(1, "A", 111), (2, "B", 222), (5, "A", 500)]
        assert _live_delete_rows(spark, table_name) == []
        summary_b = _latest_metadata(location)["snapshots"][-1]["summary"]
        assert summary_b["removed-delete-files"] == str(expected_per_partition)
        assert summary_b["removed-position-delete-files"] == str(expected_per_partition)
        assert summary_b["removed-position-deletes"] == "2"
        assert summary_b["total-delete-files"] == "0"
        assert summary_b["total-position-deletes"] == "0"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("mode", ["predicate", "dynamic", "sql_dynamic"])
def test_iceberg_scoped_overwrite_partition_equality_deletes(spark, tmp_path, mode):
    table_name = f"iceberg_ow_eq_part_{mode}"
    location = tmp_path / table_name
    _create_partitioned_table(spark, table_name, location)
    try:
        schema = "id BIGINT, category STRING, value BIGINT"
        spark.createDataFrame(
            [(1, "A", 10), (2, "B", 20), (3, "A", 30), (4, "B", 40)],
            schema=schema,
        ).writeTo(table_name).append()
        table = StaticTable.from_metadata(location.as_uri(), properties=pyiceberg_file_io_properties())
        _append_equality_delete_snapshot(table, pa.table({"id": [1]}), [1], partition=Record("A"))
        _publish_injected_metadata(location)
        table = StaticTable.from_metadata(location.as_uri(), properties=pyiceberg_file_io_properties())
        _append_equality_delete_snapshot(table, pa.table({"id": [2]}), [1], partition=Record("B"))
        _publish_injected_metadata(location)

        spark.sql(f"DROP TABLE {table_name}")
        escaped_location = escape_sql_string_literal(str(location))
        spark.sql(f"CREATE TABLE {table_name} USING iceberg LOCATION '{escaped_location}'")
        assert _rows(spark, table_name) == [(3, "A", 30), (4, "B", 40)]
        assert len(_live_delete_rows(spark, table_name)) == 2

        # Overwrite partition A re-introducing id=1; partition B equality delete must remain effective.
        replacement_a = spark.createDataFrame([(1, "A", 111), (5, "A", 500)], schema=schema)
        _run_scoped_overwrite(spark, table_name, replacement_a, mode, "A")

        assert _rows(spark, table_name) == [(1, "A", 111), (4, "B", 40), (5, "A", 500)]
        remaining = _live_delete_rows(spark, table_name)
        assert len(remaining) == 1
        assert remaining[0][0] == 2
        summary = _latest_metadata(location)["snapshots"][-1]["summary"]
        assert summary["removed-delete-files"] == "1"
        assert summary["removed-equality-delete-files"] == "1"
        assert summary["removed-equality-deletes"] == "1"
        assert "removed-position-deletes" not in summary
        assert summary["total-delete-files"] == "1"

        # Overwrite partition B drops the remaining equality delete file.
        replacement_b = spark.createDataFrame([(2, "B", 222)], schema=schema)
        _run_scoped_overwrite(spark, table_name, replacement_b, mode, "B")
        assert _rows(spark, table_name) == [(1, "A", 111), (2, "B", 222), (5, "A", 500)]
        assert _live_delete_rows(spark, table_name) == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("mode", ["predicate", "dynamic"])
def test_iceberg_scoped_overwrite_global_equality_delete_on_partitioned_table(spark, tmp_path, mode):
    table_name = f"iceberg_ow_global_eq_{mode}"
    location = tmp_path / table_name
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    # Start unpartitioned (spec 0) then add partition field (spec 1) so spec 0 is registered for global equality deletes.
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, category STRING, value BIGINT)
        USING iceberg
        LOCATION '{escaped_location}'
        """
    )
    spark.sql(f"ALTER TABLE {table_name} ADD PARTITION FIELD category")
    try:
        schema = "id BIGINT, category STRING, value BIGINT"
        spark.createDataFrame(
            [(1, "A", 10), (3, "A", 30), (1, "B", 20), (4, "B", 40)],
            schema=schema,
        ).writeTo(table_name).append()

        table = StaticTable.from_metadata(location.as_uri(), properties=pyiceberg_file_io_properties())
        _append_equality_delete_snapshot(
            table,
            pa.table({"id": [1]}),
            [1],
            partition=Record(),
            partition_spec=PartitionSpec(spec_id=0),
        )
        _publish_injected_metadata(location)

        spark.sql(f"DROP TABLE {table_name}")
        spark.sql(f"CREATE TABLE {table_name} USING iceberg LOCATION '{escaped_location}'")
        assert _rows(spark, table_name) == [(3, "A", 30), (4, "B", 40)]
        assert len(_live_delete_rows(spark, table_name)) == 1

        # Overwrite A: new (1, 'A', 100) has higher sequence number than global eq delete, while B retains it.
        replacement_a = spark.createDataFrame([(1, "A", 100), (5, "A", 500)], schema=schema)
        _run_scoped_overwrite(spark, table_name, replacement_a, mode, "A")
        assert _rows(spark, table_name) == [(1, "A", 100), (4, "B", 40), (5, "A", 500)]
        assert len(_live_delete_rows(spark, table_name)) == 1

        # Overwrite B: no surviving data file is older than the global eq delete, so it is dropped as obsolete.
        replacement_b = spark.createDataFrame([(1, "B", 200)], schema=schema)
        _run_scoped_overwrite(spark, table_name, replacement_b, mode, "B")
        assert sorted(tuple(r) for r in spark.table(table_name).select("id", "category", "value").collect()) == [
            (1, "A", 100),
            (1, "B", 200),
            (5, "A", 500),
        ]
        assert _live_delete_rows(spark, table_name) == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("mode", ["predicate", "dynamic", "empty_predicate"])
def test_iceberg_scoped_overwrite_v3_deletion_vectors(spark, tmp_path, mode):
    table_name = f"iceberg_ow_v3_dv_{mode}"
    location = tmp_path / table_name
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, category STRING, value BIGINT)
        USING iceberg
        PARTITIONED BY (category)
        LOCATION '{escaped_location}'
        TBLPROPERTIES (
            'format-version' = '3',
            'write.delete.mode' = 'merge-on-read'
        )
        """
    )
    try:
        schema = "id BIGINT, category STRING, value BIGINT"
        spark.createDataFrame(
            [(1, "A", 10), (3, "A", 30), (2, "B", 20), (4, "B", 40)],
            schema=schema,
        ).writeTo(table_name).append()
        spark.sql(f"DELETE FROM {table_name} WHERE id IN (1, 2)")  # noqa: S608
        assert _rows(spark, table_name) == [(3, "A", 30), (4, "B", 40)]
        assert len(_live_delete_rows(spark, table_name)) == 2

        if mode == "empty_predicate":
            spark.createDataFrame([], schema=schema).writeTo(table_name).overwrite(F.col("category") == "A")
            assert _rows(spark, table_name) == [(4, "B", 40)]
            summary = _latest_metadata(location)["snapshots"][-1]["summary"]
            assert summary["operation"] == "delete"
        else:
            replacement_a = spark.createDataFrame([(1, "A", 111), (5, "A", 500)], schema=schema)
            _run_scoped_overwrite(spark, table_name, replacement_a, mode, "A")
            assert _rows(spark, table_name) == [(1, "A", 111), (4, "B", 40), (5, "A", 500)]
            summary = _latest_metadata(location)["snapshots"][-1]["summary"]
            assert summary["operation"] == "overwrite"

        assert summary["removed-delete-files"] == "1"
        assert summary["removed-dvs"] == "1"
        assert summary["removed-position-deletes"] == "1"
        assert summary["total-delete-files"] == "1"
        assert summary["total-position-deletes"] == "1"
        assert len(_live_delete_rows(spark, table_name)) == 1

        # Empty dynamic overwrite must remain a no-op and leave B's DV intact.
        meta_count_before = _metadata_file_count(location)
        spark.createDataFrame([], schema=schema).writeTo(table_name).overwritePartitions()
        assert _metadata_file_count(location) == meta_count_before
        assert len(_live_delete_rows(spark, table_name)) == 1

        # Overwrite partition B drops B's DV too.
        spark.createDataFrame([(2, "B", 222)], schema=schema).writeTo(table_name).overwritePartitions()
        assert _live_delete_rows(spark, table_name) == []
        summary_b = _latest_metadata(location)["snapshots"][-1]["summary"]
        assert summary_b["removed-dvs"] == "1"
        assert summary_b["total-delete-files"] == "0"
        assert summary_b["total-position-deletes"] == "0"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("format_version", ["2", "3"])
def test_iceberg_unpartitioned_overwrites_with_active_deletes(spark, tmp_path, format_version):
    table_name = f"iceberg_unpart_ow_v{format_version}"
    location = tmp_path / table_name
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, value BIGINT)
        USING iceberg
        LOCATION '{escaped_location}'
        TBLPROPERTIES (
            'format-version' = '{format_version}',
            'write.delete.mode' = 'merge-on-read'
        )
        """
    )
    try:
        schema = "id BIGINT, value BIGINT"
        # 1. Self-overwrite via full INSERT OVERWRITE applies active deletes and drops them.
        spark.createDataFrame([(1, 10), (2, 20), (3, 30)], schema=schema).writeTo(table_name).append()
        spark.sql(f"DELETE FROM {table_name} WHERE id = 1")  # noqa: S608
        assert len(_live_delete_rows(spark, table_name)) == 1
        spark.sql(f"INSERT OVERWRITE TABLE {table_name} SELECT id, value FROM {table_name}")  # noqa: S608
        assert sorted(tuple(r) for r in spark.table(table_name).collect()) == [(2, 20), (3, 30)]
        assert _live_delete_rows(spark, table_name) == []

        # 2. Unpartitioned overwritePartitions() replaces all data and removes active deletes.
        spark.sql(f"DELETE FROM {table_name} WHERE id = 2")  # noqa: S608
        assert len(_live_delete_rows(spark, table_name)) == 1
        spark.createDataFrame([(2, 200), (4, 400)], schema=schema).writeTo(table_name).overwritePartitions()
        assert sorted(tuple(r) for r in spark.table(table_name).collect()) == [(2, 200), (4, 400)]
        assert _live_delete_rows(spark, table_name) == []

        # 3. Unpartitioned predicate overwrite(lit(True)) replaces all data and removes active deletes.
        spark.sql(f"DELETE FROM {table_name} WHERE id = 4")  # noqa: S608
        assert len(_live_delete_rows(spark, table_name)) == 1
        spark.createDataFrame([(4, 444)], schema=schema).writeTo(table_name).overwrite(F.lit(True))
        assert sorted(tuple(r) for r in spark.table(table_name).collect()) == [(4, 444)]
        assert _live_delete_rows(spark, table_name) == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("mode", ["predicate", "dynamic"])
def test_iceberg_scoped_overwrite_null_partition_with_active_deletes(spark, tmp_path, mode):
    table_name = f"iceberg_ow_null_part_deletes_{mode}"
    location = tmp_path / table_name
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, category STRING, value BIGINT)
        USING iceberg
        PARTITIONED BY (category)
        LOCATION '{escaped_location}'
        TBLPROPERTIES ('format-version' = '3', 'write.delete.mode' = 'merge-on-read')
        """
    )
    try:
        schema = "id BIGINT, category STRING, value BIGINT"
        spark.createDataFrame(
            [(1, None, 10), (2, None, 20), (3, "B", 30), (4, "B", 40)],
            schema=schema,
        ).writeTo(table_name).append()
        spark.sql(f"DELETE FROM {table_name} WHERE id IN (1, 3)")  # noqa: S608
        assert _rows(spark, table_name) == [(2, None, 20), (4, "B", 40)]
        assert len(_live_delete_rows(spark, table_name)) == 2

        replacement = spark.createDataFrame([(1, None, 111), (5, None, 500)], schema=schema)
        if mode == "predicate":
            replacement.writeTo(table_name).overwrite(F.col("category").isNull())
        else:
            replacement.writeTo(table_name).overwritePartitions()

        assert _rows(spark, table_name) == [(1, None, 111), (4, "B", 40), (5, None, 500)]
        assert len(_live_delete_rows(spark, table_name)) == 1
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("mode", ["predicate", "dynamic"])
def test_iceberg_scoped_overwrite_after_spec_evolution_with_historical_deletes(spark, tmp_path, mode):
    table_name = f"iceberg_ow_hist_spec_del_{mode}"
    location = tmp_path / table_name
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, category STRING, value BIGINT)
        USING iceberg
        LOCATION '{escaped_location}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.granularity' = 'partition'
        )
        """
    )
    try:
        schema = "id BIGINT, category STRING, value BIGINT"
        # Seed two unpartitioned (spec 0) data files, evolve to spec 1, append spec-1 data, then
        # create a partition-scoped spec-0 position delete covering both spec-0 files so
        # rewrite_data_files(remove-dangling-deletes=false) leaves a live spec-0 delete file.
        spark.createDataFrame([(1, "A", 10), (2, "A", 20)], schema=schema).writeTo(table_name).append()
        spark.createDataFrame([(3, "A", 30), (4, "A", 40)], schema=schema).writeTo(table_name).append()
        spark.sql(f"ALTER TABLE {table_name} ADD PARTITION FIELD category")
        spark.createDataFrame([(10, "A", 100), (20, "B", 200)], schema=schema).writeTo(table_name).append()
        spark.sql(f"DELETE FROM {table_name} WHERE id IN (1, 3)")  # noqa: S608
        spark.sql(
            f"CALL system.rewrite_position_delete_files(table => '{table_name}', options => map('rewrite-all', 'true'))"
        ).collect()
        spark.sql(
            f"CALL system.rewrite_data_files(table => '{table_name}', where => 'id < 10', "
            "options => map('rewrite-all', 'true', 'remove-dangling-deletes', 'false'))"
        ).collect()
        live_deletes = spark.sql(
            f"SELECT spec_id FROM {table_name}.files WHERE content != 0"  # noqa: S608
        ).collect()
        assert [int(r["spec_id"]) for r in live_deletes] == [0]

        # All live data files use spec 1; overwriting A succeeds and retains the newer spec-0 delete.
        _run_scoped_overwrite(
            spark,
            table_name,
            spark.createDataFrame([(99, "A", 999)], schema=schema),
            mode,
            "A",
        )
        assert _rows(spark, table_name) == [(20, "B", 200), (99, "A", 999)]
        assert len(_live_delete_rows(spark, table_name)) == 1

        # Overwriting B leaves only data files newer than the spec-0 delete, dropping it as obsolete.
        _run_scoped_overwrite(
            spark,
            table_name,
            spark.createDataFrame([(88, "B", 888)], schema=schema),
            mode,
            "B",
        )
        assert _rows(spark, table_name) == [(88, "B", 888), (99, "A", 999)]
        assert _live_delete_rows(spark, table_name) == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_iceberg_dynamic_partition_overwrite_preserves_untouched_partitions(spark, tmp_path):
    table_name = "iceberg_dynamic_partition_overwrite"
    location = tmp_path / table_name
    _create_partitioned_table(spark, table_name, location)
    try:
        schema = "id BIGINT, category STRING, value BIGINT"
        spark.createDataFrame(
            [(1, "A", 10), (2, "B", 20), (3, "A", 30), (4, "B", 40)],
            schema=schema,
        ).writeTo(table_name).append()

        spark.createDataFrame(
            [(5, "A", 100), (6, "A", 200)],
            schema=schema,
        ).writeTo(table_name).overwritePartitions()
        assert _rows(spark, table_name) == [
            (2, "B", 20),
            (4, "B", 40),
            (5, "A", 100),
            (6, "A", 200),
        ]

        spark.createDataFrame(
            [(7, "C", 300)],
            schema=schema,
        ).writeTo(table_name).overwritePartitions()
        assert _rows(spark, table_name) == [
            (2, "B", 20),
            (4, "B", 40),
            (5, "A", 100),
            (6, "A", 200),
            (7, "C", 300),
        ]

        metadata_files_before = _metadata_file_count(location)
        spark.createDataFrame([], schema=schema).writeTo(table_name).overwritePartitions()
        assert _metadata_file_count(location) == metadata_files_before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_iceberg_dynamic_overwrite_matches_promoted_partition_values(spark, sql_catalog):
    identifier = "default.dynamic_overwrite_promoted_partition"
    table_name = "iceberg_dynamic_overwrite_promoted_partition"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "part", IntegerType(), required=False),
            NestedField(3, "value", StringType(), required=False),
        ),
        partition_spec=PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "part")),
    )
    try:
        table.append(
            pa.table(
                {
                    "id": pa.array([1, 2], type=pa.int64()),
                    "part": pa.array([7, 8], type=pa.int32()),
                    "value": pa.array(["replace", "keep"], type=pa.string()),
                }
            )
        )
        table.update_schema().update_column("part", LongType()).commit()

        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        location = escape_sql_string_literal(table.location())
        spark.sql(f"CREATE TABLE {table_name} USING iceberg LOCATION '{location}'")
        spark.createDataFrame(
            [(3, 7, "replacement")],
            schema="id BIGINT, part BIGINT, value STRING",
        ).writeTo(table_name).overwritePartitions()

        rows = spark.table(table_name).select("id", "part", "value").orderBy("id").collect()
        assert [tuple(row) for row in rows] == [
            (2, 8, "keep"),
            (3, 7, "replacement"),
        ]
        external_table = StaticTable.from_metadata(
            table.location(),
            properties=pyiceberg_file_io_properties(),
        )
        rewritten_manifest = next(
            manifest
            for manifest in external_table.current_snapshot().manifests(external_table.io)
            if manifest.deleted_files_count
        )
        with AvroFile(external_table.io.new_input(rewritten_manifest.manifest_path)) as manifest:
            manifest_schema = json.loads(manifest.header.meta["schema"])
        part_field = next(field for field in manifest_schema["fields"] if field["name"] == "part")
        assert part_field["type"] == "long"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        sql_catalog.drop_table(identifier)


def test_iceberg_v1_dynamic_overwrite_writes_v1_metadata_shapes(spark, tmp_path):
    table_name = "iceberg_v1_dynamic_partition_overwrite"
    location = tmp_path / table_name
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, category STRING, value BIGINT)
        USING iceberg
        PARTITIONED BY (category)
        LOCATION '{escaped_location}'
        TBLPROPERTIES ('format-version' = '1')
        """
    )
    try:
        schema = "id BIGINT, category STRING, value BIGINT"
        spark.createDataFrame(
            [(1, "A", 10), (2, "B", 20), (3, "A", 30)],
            schema=schema,
        ).writeTo(table_name).append()
        spark.createDataFrame([(4, "A", 40)], schema=schema).writeTo(table_name).overwritePartitions()

        assert _rows(spark, table_name) == [(2, "B", 20), (4, "A", 40)]
        assert len(_live_data_file_paths(location)) == 2

        metadata_dir = location / "metadata"
        version = int((metadata_dir / "version-hint.text").read_text(encoding="utf-8"))
        metadata = json.loads((metadata_dir / f"v{version}.metadata.json").read_text(encoding="utf-8"))
        assert metadata["format-version"] == 1
        assert metadata["schema"]["schema-id"] == 0
        assert metadata["partition-spec"] == [
            {"source-id": 2, "field-id": 1000, "name": "category", "transform": "identity"}
        ]
        assert metadata["table-uuid"]
        assert "last-sequence-number" not in metadata
        assert metadata["refs"]["main"]["snapshot-id"] == metadata["current-snapshot-id"]
        assert all("sequence-number" not in snapshot for snapshot in metadata["snapshots"])
        assert metadata["snapshots"][-1]["summary"]["operation"] == "overwrite"

        external_table = StaticTable.from_metadata(
            location.as_uri(),
            properties=pyiceberg_file_io_properties(),
        )
        current_snapshot = external_table.current_snapshot()
        with AvroFile(external_table.io.new_input(current_snapshot.manifest_list)) as manifest_list:
            manifest_list_schema = json.loads(manifest_list.header.meta["avro.schema"])
        assert [field["name"] for field in manifest_list_schema["fields"]] == [
            "manifest_path",
            "manifest_length",
            "partition_spec_id",
            "added_snapshot_id",
            "added_files_count",
            "existing_files_count",
            "deleted_files_count",
            "added_rows_count",
            "existing_rows_count",
            "deleted_rows_count",
            "partitions",
            "key_metadata",
        ]

        manifest_path = current_snapshot.manifests(external_table.io)[0].manifest_path
        with AvroFile(external_table.io.new_input(manifest_path)) as manifest:
            manifest_schema = json.loads(manifest.header.meta["avro.schema"])
        snapshot_id = next(field for field in manifest_schema["fields"] if field["name"] == "snapshot_id")
        assert snapshot_id["type"] == ["null", "long"]
        data_file = next(field for field in manifest_schema["fields"] if field["name"] == "data_file")
        assert [field["name"] for field in data_file["type"]["fields"]] == [
            "file_path",
            "file_format",
            "partition",
            "record_count",
            "file_size_in_bytes",
            "block_size_in_bytes",
            "column_sizes",
            "value_counts",
            "null_value_counts",
            "nan_value_counts",
            "lower_bounds",
            "upper_bounds",
            "key_metadata",
            "split_offsets",
            "sort_order_id",
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_iceberg_appends_after_legacy_v1_metadata(spark, sql_catalog):
    identifier = "default.legacy_v1_append"
    table_name = "iceberg_legacy_v1_append"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "value", StringType(), required=False),
        ),
        properties={"format-version": "1"},
    )
    try:
        table.append(
            pa.table(
                {
                    "id": pa.array([1], type=pa.int64()),
                    "value": pa.array(["first"], type=pa.string()),
                }
            )
        )
        with table.io.new_input(table.metadata_location).open() as stream:
            metadata = json.load(stream)
        for field in (
            "schemas",
            "current-schema-id",
            "partition-specs",
            "default-spec-id",
            "last-partition-id",
            "refs",
        ):
            metadata.pop(field, None)
        metadata["schema"].pop("schema-id", None)
        with table.io.new_output(table.metadata_location).create(overwrite=True) as stream:
            stream.write(json.dumps(metadata).encode())

        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        location = escape_sql_string_literal(table.location())
        spark.sql(f"CREATE TABLE {table_name} USING iceberg LOCATION '{location}'")
        spark.createDataFrame(
            [(2, "second")],
            schema="id BIGINT, value STRING",
        ).writeTo(table_name).append()

        rows = spark.table(table_name).select("id", "value").orderBy("id").collect()
        assert [tuple(row) for row in rows] == [(1, "first"), (2, "second")]
        external_table = StaticTable.from_metadata(
            table.location(),
            properties=pyiceberg_file_io_properties(),
        )
        external_rows = sorted((row["id"], row["value"]) for row in external_table.scan().to_arrow().to_pylist())
        assert external_rows == [(1, "first"), (2, "second")]
        assert external_table.metadata.format_version == 1
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        sql_catalog.drop_table(identifier)


def test_iceberg_v1_append_preserves_non_main_snapshot_ref(spark, sql_catalog):
    identifier = "default.v1_snapshot_ref"
    table_name = "iceberg_v1_snapshot_ref"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(NestedField(1, "id", LongType(), required=False)),
        properties={"format-version": "1"},
    )
    try:
        table.append(pa.table({"id": pa.array([1], type=pa.int64())}))
        branch_snapshot_id = table.current_snapshot().snapshot_id
        table.manage_snapshots().create_branch(branch_snapshot_id, "audit").commit()

        location = escape_sql_string_literal(table.location())
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        spark.sql(f"CREATE TABLE {table_name} USING iceberg LOCATION '{location}'")
        spark.createDataFrame([(2,)], schema="id BIGINT").writeTo(table_name).append()

        external_table = StaticTable.from_metadata(
            table.location(),
            properties=pyiceberg_file_io_properties(),
        )
        assert external_table.snapshot_by_name("audit").snapshot_id == branch_snapshot_id
        assert external_table.current_snapshot().snapshot_id != branch_snapshot_id
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        sql_catalog.drop_table(identifier)


def test_iceberg_dynamic_overwrite_option_preserves_other_partitions(spark, tmp_path):
    table_name = "iceberg_dynamic_overwrite_option"
    location = tmp_path / table_name
    _create_partitioned_table(spark, table_name, location)
    try:
        spark.createDataFrame([(1, "A", 10), (2, "B", 20)], "id BIGINT, category STRING, value BIGINT").writeTo(
            table_name
        ).append()
        original_files = _live_data_file_paths(location)
        spark.createDataFrame([(3, "A", 30)], "id BIGINT, category STRING, value BIGINT").writeTo(table_name).option(
            "overwrite-mode", "dynamic"
        ).overwrite(F.lit(True))
        assert _rows(spark, table_name) == [(2, "B", 20), (3, "A", 30)]
        assert original_files & _live_data_file_paths(location)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_iceberg_rest_nested_partition_sort_identifier_and_void_transforms(tmp_path):
    table_dir = tmp_path / "nested_rest"
    meta_dir = table_dir / "metadata"
    meta_dir.mkdir(parents=True)
    metadata = {
        "format-version": 2,
        "table-uuid": "11111111-1111-1111-1111-111111111111",
        "location": table_dir.as_uri(),
        "last-sequence-number": 0,
        "last-updated-ms": 1700000000000,
        "last-column-id": 5,
        "current-schema-id": 0,
        "schemas": [
            {
                "type": "struct",
                "schema-id": 0,
                "identifier-field-ids": [1, 4],
                "fields": [
                    {"id": 1, "name": "id", "required": True, "type": "int"},
                    {
                        "id": 2,
                        "name": "s",
                        "required": True,
                        "type": {
                            "type": "struct",
                            "fields": [
                                {
                                    "id": 3,
                                    "name": "inner",
                                    "required": True,
                                    "type": {
                                        "type": "struct",
                                        "fields": [
                                            {"id": 4, "name": "b", "required": True, "type": "string"},
                                            {"id": 5, "name": "flag", "required": False, "type": "boolean"},
                                        ],
                                    },
                                }
                            ],
                        },
                    },
                ],
            }
        ],
        "default-spec-id": 1,
        "partition-specs": [
            {
                "spec-id": 1,
                "fields": [
                    {"source-id": 99, "field-id": 1000, "name": "dropped_col", "transform": "void"},
                    {"source-id": 4, "field-id": 1001, "name": "s.inner.b", "transform": "identity"},
                ],
            }
        ],
        "last-partition-id": 1001,
        "default-sort-order-id": 1,
        "sort-orders": [
            {"order-id": 0, "fields": []},
            {
                "order-id": 1,
                "fields": [{"source-id": 4, "transform": "identity", "direction": "desc", "null-order": "nulls-last"}],
            },
        ],
        "properties": {},
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
    }
    meta_path = meta_dir / "v1.metadata.json"
    meta_path.write_text(json.dumps(metadata), encoding="utf-8")
    state = {"metadata": metadata, "location": meta_path.as_uri()}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            pass

        def _send(self, code: int, payload: dict) -> None:
            body = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            path = self.path.split("?", 1)[0]
            if path == "/v1/config":
                return self._send(200, {"defaults": {}, "overrides": {}})
            if path == "/v1/namespaces":
                return self._send(200, {"namespaces": [["db1"]]})
            if path == "/v1/namespaces/db1":
                return self._send(200, {"namespace": ["db1"], "properties": {}})
            if path.startswith("/v1/namespaces/db1/tables/"):
                name = urllib.parse.unquote(path.rsplit("/", 1)[-1])
                if name == "nested_tbl":
                    return self._send(
                        200,
                        {"metadata-location": state["location"], "metadata": state["metadata"]},
                    )
            return self._send(
                404,
                {"error": {"message": f"not found: {path}", "type": "NoSuchTableException", "code": 404}},
            )

        def do_POST(self) -> None:
            path = self.path.split("?", 1)[0]
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            req = json.loads(raw) if raw else {}
            if path.startswith("/v1/namespaces/db1/tables/"):
                name = urllib.parse.unquote(path.rsplit("/", 1)[-1])
                if name == "nested_tbl":
                    meta = state["metadata"]
                    for upd in req.get("updates", []):
                        action = upd.get("action")
                        if action == "add-snapshot":
                            meta["snapshots"].append(upd["snapshot"])
                            meta["last-sequence-number"] = upd["snapshot"].get("sequence-number", 1)
                        elif action == "set-snapshot-ref":
                            meta["current-snapshot-id"] = upd["snapshot-id"]
                    ver = len(meta["snapshots"]) + 1
                    next_path = meta_dir / f"v{ver}.metadata.json"
                    next_path.write_text(json.dumps(meta), encoding="utf-8")
                    state["location"] = next_path.as_uri()
                    return self._send(
                        200,
                        {"metadata-location": state["location"], "metadata": meta},
                    )
            return self._send(
                404,
                {"error": {"message": f"not found: {path}", "type": "NoSuchTableException", "code": 404}},
            )

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        envs = {
            "SAIL_CATALOG__LIST": f'[{{name="rest", type="iceberg-rest", uri="http://127.0.0.1:{port}"}}]',
            "SAIL_CATALOG__DEFAULT_CATALOG": "rest",
        }
        with spark_connect_server(envs=envs) as handle, spark_session_factory(handle.remote) as sessions:
            spark = sessions.create()
            assert spark.sql("SELECT * FROM rest.db1.nested_tbl").collect() == []

            desc = {row[0]: row[1] for row in spark.sql("DESCRIBE EXTENDED rest.db1.nested_tbl").collect()}
            assert desc["id"] == "int"
            assert desc["s"] == "struct<inner:struct<b:string,flag:boolean>>"
            props = desc.get("Table Properties", "")
            assert "metadata.default-spec-id=1" in props
            assert "metadata.default-sort-order-id=1" in props

            spark.sql(
                """
                INSERT INTO rest.db1.nested_tbl VALUES
                  (1, named_struct('inner', named_struct('b', 'x', 'flag', true))),
                  (2, named_struct('inner', named_struct('b', 'y', 'flag', false)))
                """
            )
            spark.sql("SELECT 3 AS id, named_struct('inner', named_struct('b', 'x', 'flag', false)) AS s").writeTo(
                "rest.db1.nested_tbl"
            ).overwrite(F.col("s.inner.b") == "x")

            rows = [
                (row.id, row.s.inner.b, row.s.inner.flag)
                for row in spark.sql("SELECT id, s FROM rest.db1.nested_tbl ORDER BY id").collect()
            ]
            assert rows == [(2, "y", False), (3, "x", False)]
    finally:
        server.shutdown()
        server.server_close()


def test_iceberg_predicate_overwrite_data_column_with_active_deletes(spark, tmp_path):
    table_name = "iceberg_pred_ow_data_col_deletes"
    location = tmp_path / table_name
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, value BIGINT)
        USING iceberg
        LOCATION '{escaped_location}'
        TBLPROPERTIES ('format-version' = '3', 'write.delete.mode' = 'merge-on-read')
        """
    )
    try:
        schema = "id BIGINT, value BIGINT"
        spark.createDataFrame([(1, 10), (2, 20)], schema=schema).writeTo(table_name).append()
        spark.createDataFrame([(10, 100), (11, 110), (12, 120)], schema=schema).writeTo(table_name).append()
        spark.sql(f"DELETE FROM {table_name} WHERE id IN (1, 10)")  # noqa: S608
        table = StaticTable.from_metadata(location.as_uri(), properties=pyiceberg_file_io_properties())
        _append_equality_delete_snapshot(table, pa.table({"id": [11]}), [1], partition=None)
        assert sorted(tuple(r) for r in spark.table(table_name).collect()) == [(2, 20), (12, 120)]
        assert len(_live_delete_rows(spark, table_name)) == 3

        # Partial file match on surviving file still fails without modifying data or deletes.
        with pytest.raises(Exception, match="some, but not all"):
            spark.createDataFrame([(10, 999)], schema=schema).writeTo(table_name).overwrite(F.col("id") <= 10)
        assert sorted(tuple(r) for r in spark.table(table_name).collect()) == [(2, 20), (12, 120)]
        assert len(_live_delete_rows(spark, table_name)) == 3

        # Strict match on first file drops its DV while retaining the sibling DV and global equality delete.
        spark.createDataFrame([(1, 1000), (2, 2000)], schema=schema).writeTo(table_name).overwrite(F.col("id") <= 2)
        assert sorted(tuple(r) for r in spark.table(table_name).collect()) == [(1, 1000), (2, 2000), (12, 120)]
        assert len(_live_delete_rows(spark, table_name)) == 2

        # Overwriting the remaining older file drops its DV and retires the now-obsolete global equality delete.
        spark.createDataFrame([(11, 1100)], schema=schema).writeTo(table_name).overwrite(F.col("id") >= 10)
        assert sorted(tuple(r) for r in spark.table(table_name).collect()) == [(1, 1000), (2, 2000), (11, 1100)]
        assert _live_delete_rows(spark, table_name) == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_iceberg_predicate_overwrite_transformed_partition_with_active_deletes(spark, tmp_path):
    table_name = "iceberg_pred_ow_trunc_deletes"
    location = tmp_path / table_name
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, value BIGINT)
        USING iceberg
        PARTITIONED BY (truncate(3, id))
        LOCATION '{escaped_location}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.granularity' = 'partition'
        )
        """
    )
    try:
        schema = "id BIGINT, value BIGINT"
        # Two separate files in truncate(3, id) = 0 plus one file in truncate(3, id) = 3.
        spark.createDataFrame([(0, 10), (1, 11)], schema=schema).writeTo(table_name).append()
        spark.createDataFrame([(2, 12)], schema=schema).writeTo(table_name).append()
        spark.createDataFrame([(3, 13), (4, 14)], schema=schema).writeTo(table_name).append()
        spark.sql(f"DELETE FROM {table_name} WHERE id IN (2, 3)")  # noqa: S608
        table = StaticTable.from_metadata(location.as_uri(), properties=pyiceberg_file_io_properties())
        _append_equality_delete_snapshot(table, pa.table({"id": [2]}), [1], partition=Record(0))
        assert sorted(tuple(r) for r in spark.table(table_name).collect()) == [(0, 10), (1, 11), (4, 14)]

        # Predicate id < 2 matches only file (0, 1), not the full truncate(3, id) = 0 partition;
        # partition-scoped deletes in bucket 0 MUST remain active so id = 2 stays deleted.
        spark.createDataFrame([(0, 100), (1, 101)], schema=schema).writeTo(table_name).overwrite(F.col("id") < 2)
        assert sorted(tuple(r) for r in spark.table(table_name).collect()) == [(0, 100), (1, 101), (4, 14)]
        assert len(_live_delete_rows(spark, table_name)) == 3

        # Predicate id < 3 proves the entire truncate(3, id) = 0 partition matches, dropping its deletes
        # while preserving the delete in truncate(3, id) = 3.
        spark.createDataFrame([(2, 200)], schema=schema).writeTo(table_name).overwrite(F.col("id") < 3)
        assert sorted(tuple(r) for r in spark.table(table_name).collect()) == [(2, 200), (4, 14)]
        assert len(_live_delete_rows(spark, table_name)) == 1
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_iceberg_predicate_overwrite_evolved_multi_spec_with_active_deletes(spark, tmp_path):
    table_name = "iceberg_pred_ow_multispec_deletes"
    location = tmp_path / table_name
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, category STRING, value BIGINT)
        USING iceberg
        LOCATION '{escaped_location}'
        TBLPROPERTIES ('format-version' = '3', 'write.delete.mode' = 'merge-on-read')
        """
    )
    try:
        schema = "id BIGINT, category STRING, value BIGINT"
        # Spec 0 (unpartitioned): separate single-category files with active DVs.
        spark.createDataFrame([(1, "A", 10), (2, "A", 20)], schema=schema).writeTo(table_name).append()
        spark.createDataFrame([(3, "B", 30), (4, "B", 40)], schema=schema).writeTo(table_name).append()
        spark.sql(f"DELETE FROM {table_name} WHERE id IN (1, 3)")  # noqa: S608

        # Evolve to spec 1 (partitioned by category) and add data + active DVs.
        spark.sql(f"ALTER TABLE {table_name} ADD PARTITION FIELD category")
        spark.createDataFrame([(5, "A", 50), (6, "A", 60), (7, "B", 70), (8, "B", 80)], schema=schema).writeTo(
            table_name
        ).append()
        spark.sql(f"DELETE FROM {table_name} WHERE id IN (5, 7)")  # noqa: S608
        assert _rows(spark, table_name) == [(2, "A", 20), (4, "B", 40), (6, "A", 60), (8, "B", 80)]
        assert len(_live_delete_rows(spark, table_name)) == 4

        # Overwrite category = 'A' across both spec 0 and spec 1, dropping both 'A' DVs and keeping both 'B' DVs.
        spark.createDataFrame([(9, "A", 90)], schema=schema).writeTo(table_name).overwrite(F.col("category") == "A")
        assert _rows(spark, table_name) == [(4, "B", 40), (8, "B", 80), (9, "A", 90)]
        assert len(_live_delete_rows(spark, table_name)) == 2
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
