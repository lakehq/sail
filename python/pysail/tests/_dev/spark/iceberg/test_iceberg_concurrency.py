# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING

import pytest
from pyspark.sql import functions as F  # noqa: N812

from pysail.testing.spark.session import spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal

if TYPE_CHECKING:
    from pathlib import Path

    from pyspark.sql import SparkSession


def _new_session(sessions, *, dynamic_overwrite: bool = False) -> SparkSession:
    session = sessions.create()
    if dynamic_overwrite:
        session.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    return session


def test_concurrent_dynamic_partition_overwrite_disjoint_path_table(remote: str, tmp_path: Path) -> None:
    """Issue #3161: 8 concurrent dynamic partition overwrites to distinct partitions all commit."""
    writers = 8
    location = str(tmp_path / "concurrent_dynamic_path")

    with spark_session_factory(remote) as sessions:
        setup = _new_session(sessions, dynamic_overwrite=True)
        setup.range(0).withColumn("part", F.lit("")).write.format("iceberg").partitionBy("part").save(location)

        parts = [f"p{i}" for i in range(writers)]
        writer_sessions = [_new_session(sessions, dynamic_overwrite=True) for _ in parts]

        def write(args: tuple[SparkSession, str]) -> str | None:
            session, part = args
            try:
                df = session.range(100).withColumn("part", F.lit(part))
                df.write.format("iceberg").mode("overwrite").save(location)
            except Exception as error:  # noqa: BLE001
                return f"{part}: {error}"
            else:
                return None

        with ThreadPoolExecutor(max_workers=writers) as pool:
            errors = [err for err in pool.map(write, zip(writer_sessions, parts, strict=True)) if err is not None]

        assert not errors, f"Concurrent disjoint dynamic overwrites failed: {errors}"

        check = _new_session(sessions)
        result = check.read.format("iceberg").load(location)
        assert result.count() == writers * 100
        observed_parts = sorted(row["part"] for row in result.select("part").distinct().collect())
        assert observed_parts == parts


def test_concurrent_dynamic_partition_overwrite_same_partition_conflicts(remote: str, tmp_path: Path) -> None:
    """Concurrent dynamic overwrites targeting the same partition must deterministically detect a conflict."""
    import time
    from pathlib import Path as StdPath

    from pyspark.sql.types import LongType

    location = str(tmp_path / "concurrent_dynamic_same_part")
    gate_arrived = str(tmp_path / "gate_arrived")
    gate_release = str(tmp_path / "gate_release")

    with spark_session_factory(remote) as sessions:
        setup = _new_session(sessions, dynamic_overwrite=True)
        setup.range(10).withColumn("part", F.lit("shared")).write.format("iceberg").partitionBy("part").save(location)

        slow_session = _new_session(sessions, dynamic_overwrite=True)
        fast = _new_session(sessions, dynamic_overwrite=True)

        def gated_slow_write() -> None:
            @F.udf(LongType())
            def gate_udf(val: int) -> int:
                arrived_path = StdPath(gate_arrived)
                release_path = StdPath(gate_release)
                arrived_path.write_text("arrived", encoding="utf-8")
                deadline = time.monotonic() + 30.0
                while not release_path.exists():
                    if time.monotonic() > deadline:
                        msg = "timed out waiting for release gate"
                        raise TimeoutError(msg)
                    time.sleep(0.02)
                return val

            # The UDF executes after Iceberg write planning has captured the base snapshot,
            # guaranteeing that this writer overlaps with the fast commit below.
            df = slow_session.range(1).select(gate_udf(F.col("id")).alias("id"), F.lit("shared").alias("part"))
            df.write.format("iceberg").mode("overwrite").save(location)

        with ThreadPoolExecutor(max_workers=1) as pool:
            slow_future = pool.submit(gated_slow_write)
            try:
                arrived_path = StdPath(gate_arrived)
                deadline = time.monotonic() + 30.0
                while not arrived_path.exists():
                    if slow_future.done():
                        slow_future.result()
                        pytest.fail("slow writer finished before reaching the execution gate")
                    if time.monotonic() > deadline:
                        pytest.fail("timed out waiting for slow writer to reach the execution gate")
                    time.sleep(0.02)

                # Fast writer commits a new snapshot touching the same partition while slow writer is paused.
                fast.range(200).withColumn("part", F.lit("shared")).write.format("iceberg").mode("overwrite").save(
                    location
                )
            finally:
                StdPath(gate_release).write_text("release", encoding="utf-8")

            with pytest.raises(Exception, match=r"(?i)conflict"):
                slow_future.result(timeout=30)

        check = _new_session(sessions)
        assert check.read.format("iceberg").load(location).count() == 200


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
            except Exception as error:  # noqa: BLE001
                return f"{part}: {error}"
            else:
                return None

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
            except Exception as error:  # noqa: BLE001
                return f"{part}: {error}"
            else:
                return None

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
            except Exception as error:  # noqa: BLE001
                return f"writer-{writer_id}: {error}"
            else:
                return None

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
            except Exception as error:  # noqa: BLE001
                return f"{part!r}: {error}"
            else:
                return None

        with ThreadPoolExecutor(max_workers=2) as pool:
            errors = [err for err in pool.map(write, [None, "a"]) if err is not None]

        assert not errors, errors
        rows = sorted((row["id"], row["part"]) for row in spark.table(table_name).collect())
        assert rows == [(10, None), (11, None), (20, "a"), (21, "a")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
