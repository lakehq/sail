# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F  # noqa: N812

from pysail.testing.spark.utils.sql import escape_sql_string_literal

if TYPE_CHECKING:
    from pathlib import Path


def _new_session(remote: str, *, dynamic_overwrite: bool = False) -> SparkSession:
    session = SparkSession.builder.remote(remote).create()
    if dynamic_overwrite:
        session.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    return session


def test_concurrent_dynamic_partition_overwrite_disjoint_path_table(remote: str, tmp_path: Path) -> None:
    """Issue #3161: 8 concurrent dynamic partition overwrites to distinct partitions all commit."""
    writers = 8
    location = str(tmp_path / "concurrent_dynamic_path")

    setup = _new_session(remote, dynamic_overwrite=True)
    try:
        setup.range(0).withColumn("part", F.lit("")).write.format("iceberg").partitionBy("part").save(location)
    finally:
        setup.stop()

    def write(part: str) -> str | None:
        session = _new_session(remote, dynamic_overwrite=True)
        try:
            df = session.range(100).withColumn("part", F.lit(part))
            df.write.format("iceberg").mode("overwrite").save(location)
            return None
        except Exception as error:  # noqa: BLE001
            return f"{part}: {error}"
        finally:
            session.stop()

    parts = [f"p{i}" for i in range(writers)]
    with ThreadPoolExecutor(max_workers=writers) as pool:
        errors = [err for err in pool.map(write, parts) if err is not None]

    assert not errors, f"Concurrent disjoint dynamic overwrites failed: {errors}"

    check = _new_session(remote)
    try:
        result = check.read.format("iceberg").load(location)
        assert result.count() == writers * 100
        observed_parts = sorted(row["part"] for row in result.select("part").distinct().collect())
        assert observed_parts == parts
    finally:
        check.stop()


def test_concurrent_dynamic_partition_overwrite_same_partition_conflicts(remote: str, tmp_path: Path) -> None:
    """Concurrent dynamic overwrites targeting the same partition must detect a conflict."""
    writers = 4
    location = str(tmp_path / "concurrent_dynamic_same_part")

    setup = _new_session(remote, dynamic_overwrite=True)
    try:
        setup.range(10).withColumn("part", F.lit("shared")).write.format("iceberg").partitionBy("part").save(location)
    finally:
        setup.stop()

    def write(writer_id: int) -> str | None:
        session = _new_session(remote, dynamic_overwrite=True)
        try:
            df = session.range(2000).withColumn("writer", F.lit(writer_id)).withColumn("part", F.lit("shared"))
            df.select("id", "part").write.format("iceberg").mode("overwrite").save(location)
            return None
        except Exception as error:  # noqa: BLE001
            return str(error)
        finally:
            session.stop()

    with ThreadPoolExecutor(max_workers=writers) as pool:
        results = list(pool.map(write, range(writers)))

    successes = [r for r in results if r is None]
    failures = [r for r in results if r is not None]
    assert len(successes) >= 1
    assert len(failures) >= 1, "Expected at least one conflict when overwriting the same partition concurrently"
    assert all("conflict" in err.lower() for err in failures), failures

    check = _new_session(remote)
    try:
        assert check.read.format("iceberg").load(location).count() == 2000
    finally:
        check.stop()


def test_concurrent_dynamic_partition_overwrite_catalog_table(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """Concurrent writeTo().overwritePartitions() on a catalog table across 8 threads."""
    writers = 8
    table_name = "iceberg_concurrent_dyn_catalog"
    location = escape_sql_string_literal(str(tmp_path / table_name))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, part STRING)
        USING iceberg
        PARTITIONED BY (part)
        LOCATION '{location}'
        """
    )
    try:
        def write(part: str) -> str | None:
            try:
                df = spark.range(50).withColumn("part", F.lit(part))
                df.writeTo(table_name).overwritePartitions()
                return None
            except Exception as error:  # noqa: BLE001
                return f"{part}: {error}"

        parts = [f"p{i}" for i in range(writers)]
        with ThreadPoolExecutor(max_workers=writers) as pool:
            errors = [err for err in pool.map(write, parts) if err is not None]

        assert not errors, f"Concurrent catalog overwritePartitions failed: {errors}"
        result = spark.table(table_name)
        assert result.count() == writers * 50
        observed_parts = sorted(row["part"] for row in result.select("part").distinct().collect())
        assert observed_parts == parts
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_concurrent_predicate_overwrite_disjoint_partitions(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """Concurrent static predicate overwrites (writeTo().overwrite(cond)) on disjoint partitions all commit."""
    writers = 6
    table_name = "iceberg_concurrent_pred_overwrite"
    location = escape_sql_string_literal(str(tmp_path / table_name))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, part STRING)
        USING iceberg
        PARTITIONED BY (part)
        LOCATION '{location}'
        """
    )
    try:
        # Seed initial data for all partitions
        seed_rows = [(i, f"p{i}") for i in range(writers)]
        spark.createDataFrame(seed_rows, schema="id BIGINT, part STRING").writeTo(table_name).append()

        def write(part: str) -> str | None:
            try:
                df = spark.range(25).withColumn("part", F.lit(part))
                df.writeTo(table_name).overwrite(F.col("part") == part)
                return None
            except Exception as error:  # noqa: BLE001
                return f"{part}: {error}"

        parts = [f"p{i}" for i in range(writers)]
        with ThreadPoolExecutor(max_workers=writers) as pool:
            errors = [err for err in pool.map(write, parts) if err is not None]

        assert not errors, f"Concurrent disjoint predicate overwrites failed: {errors}"
        result = spark.table(table_name)
        assert result.count() == writers * 25
        observed_parts = sorted(row["part"] for row in result.select("part").distinct().collect())
        assert observed_parts == parts
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_concurrent_appends_from_empty_table(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """Concurrent appends to a newly created empty Iceberg table all commit cleanly."""
    writers = 8
    table_name = "iceberg_concurrent_append_empty"
    location = escape_sql_string_literal(str(tmp_path / table_name))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, writer BIGINT)
        USING iceberg
        LOCATION '{location}'
        """
    )
    try:
        def append(writer_id: int) -> str | None:
            try:
                df = spark.range(20).withColumn("writer", F.lit(writer_id))
                df.writeTo(table_name).append()
                return None
            except Exception as error:  # noqa: BLE001
                return f"writer-{writer_id}: {error}"

        with ThreadPoolExecutor(max_workers=writers) as pool:
            errors = [err for err in pool.map(append, range(writers)) if err is not None]

        assert not errors, f"Concurrent appends from empty table failed: {errors}"
        result = spark.table(table_name)
        assert result.count() == writers * 20
        observed_writers = sorted(row["writer"] for row in result.select("writer").distinct().collect())
        assert observed_writers == list(range(writers))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_concurrent_dynamic_overwrite_null_and_non_null_partitions(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """Dynamic overwrites to NULL and non-NULL partitions are disjoint and both commit."""
    table_name = "iceberg_concurrent_null_part"
    location = escape_sql_string_literal(str(tmp_path / table_name))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, part STRING)
        USING iceberg
        PARTITIONED BY (part)
        LOCATION '{location}'
        """
    )
    try:
        spark.createDataFrame([(1, None), (2, "a")], schema="id BIGINT, part STRING").writeTo(table_name).append()

        def write(part: str | None) -> str | None:
            try:
                rows = [(10, part), (11, part)] if part is None else [(20, part), (21, part)]
                spark.createDataFrame(rows, schema="id BIGINT, part STRING").writeTo(table_name).overwritePartitions()
                return None
            except Exception as error:  # noqa: BLE001
                return f"{part!r}: {error}"

        with ThreadPoolExecutor(max_workers=2) as pool:
            errors = [err for err in pool.map(write, [None, "a"]) if err is not None]

        assert not errors, errors
        rows = sorted(
            (row["id"], row["part"]) for row in spark.table(table_name).collect()
        )
        assert rows == [(10, None), (11, None), (20, "a"), (21, "a")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
