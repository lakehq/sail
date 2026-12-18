# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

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


def test_concurrent_predicate_overwrite_transformed_and_evolved_specs(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """Concurrent predicate overwrites on disjoint transformed partitions and evolved specs all commit."""
    table_name = "iceberg_concurrent_pred_ow_evolved"
    location = escape_sql_string_literal(str(tmp_path / table_name))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, p1 STRING, p2 STRING)
        USING iceberg
        PARTITIONED BY (truncate(3, id))
        LOCATION '{location}'
        """
    )
    try:
        # Seed under spec 0 (truncate(3, id)) across disjoint ranges [0, 3), [3, 6), [6, 9), [9, 12).
        seed_rows = [(i * 3, f"g{i}", "old") for i in range(4)]
        spark.createDataFrame(seed_rows, schema="id BIGINT, p1 STRING, p2 STRING").writeTo(table_name).append()

        # Evolve partition spec to also partition by p1, then seed more rows under spec 1.
        spark.sql(f"ALTER TABLE {table_name} ADD PARTITION FIELD p1")
        seed_rows_v2 = [(i * 3 + 1, f"g{i}", "v2") for i in range(4)]
        spark.createDataFrame(seed_rows_v2, schema="id BIGINT, p1 STRING, p2 STRING").writeTo(table_name).append()

        def write(group: int) -> str | None:
            try:
                low = group * 3
                high = low + 3
                df = spark.createDataFrame(
                    [(low, f"g{group}", "replaced"), (low + 2, f"g{group}", "replaced")],
                    schema="id BIGINT, p1 STRING, p2 STRING",
                )
                df.writeTo(table_name).overwrite((F.col("id") >= low) & (F.col("id") < high))
            except Exception as error:  # noqa: BLE001
                return f"group-{group}: {error}"
            else:
                return None

        with ThreadPoolExecutor(max_workers=4) as pool:
            errors = [err for err in pool.map(write, range(4)) if err is not None]

        assert not errors, f"Concurrent evolved predicate overwrites failed: {errors}"
        rows = [(r.id, r.p1, r.p2) for r in spark.table(table_name).orderBy("id").collect()]
        assert rows == [
            (0, "g0", "replaced"),
            (2, "g0", "replaced"),
            (3, "g1", "replaced"),
            (5, "g1", "replaced"),
            (6, "g2", "replaced"),
            (8, "g2", "replaced"),
            (9, "g3", "replaced"),
            (11, "g3", "replaced"),
        ]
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


def _register_gate_udf(session: SparkSession, name: str, gate_arrived: str, gate_release: str) -> None:
    import time
    from pathlib import Path as StdPath

    from pyspark.sql.types import LongType

    def gate_fn(val: int | None) -> int | None:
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

    session.udf.register(name, gate_fn, LongType())


def _run_gated_concurrent_sql(
    slow_fn,
    fast_fn,
    gate_arrived: Path,
    gate_release: Path,
) -> Exception | None:
    import time

    with ThreadPoolExecutor(max_workers=1) as pool:
        slow_future = pool.submit(slow_fn)
        try:
            deadline = time.monotonic() + 30.0
            while not gate_arrived.exists():
                if slow_future.done():
                    slow_future.result()
                    pytest.fail("slow writer finished before reaching the execution gate")
                if time.monotonic() > deadline:
                    pytest.fail("timed out waiting for slow writer to reach the execution gate")
                time.sleep(0.02)
            fast_fn()
        finally:
            gate_release.write_text("release", encoding="utf-8")

        try:
            slow_future.result(timeout=30)
        except Exception as error:  # noqa: BLE001
            return error
        return None


@pytest.mark.parametrize("mode", ["copy-on-write", "merge-on-read"])
@pytest.mark.parametrize("isolation", ["snapshot", "serializable"])
def test_row_level_update_vs_concurrent_insert_isolation_levels(
    spark: SparkSession,
    tmp_path: Path,
    mode: str,
    isolation: str,
) -> None:
    """Concurrent INSERT into the same partition rebases UPDATE under snapshot, conflicts under serializable."""
    table_name = f"iceberg_upd_iso_{mode.replace('-', '_')}_{isolation}"
    location = escape_sql_string_literal(str(tmp_path / table_name))
    gate_arrived = tmp_path / f"{table_name}_arrived"
    gate_release = tmp_path / f"{table_name}_release"
    udf_name = f"gate_{table_name}"
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val BIGINT, part STRING)
        USING iceberg
        PARTITIONED BY (part)
        LOCATION '{location}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.update.mode' = '{mode}',
            'write.update.isolation-level' = '{isolation}'
        )
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 10, 'p1'), (2, 20, 'p2')")
        _register_gate_udf(spark, udf_name, str(gate_arrived), str(gate_release))

        error = _run_gated_concurrent_sql(
            lambda: spark.sql(f"UPDATE {table_name} SET val = {udf_name}(val) + 1 WHERE part = 'p1'").collect(),
            lambda: spark.sql(f"INSERT INTO {table_name} VALUES (3, 30, 'p1')").collect(),
            gate_arrived,
            gate_release,
        )

        rows = sorted((r["id"], r["val"], r["part"]) for r in spark.table(table_name).collect())
        if isolation == "snapshot":
            assert error is None, f"UPDATE under snapshot isolation should rebase, got: {error}"
            assert rows == [(1, 11, "p1"), (2, 20, "p2"), (3, 30, "p1")]
        else:
            assert error is not None, "UPDATE under serializable isolation should conflict"
            assert "conflict" in str(error).lower(), f"unexpected error: {error}"
            assert rows == [(1, 10, "p1"), (2, 20, "p2"), (3, 30, "p1")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("mode", ["copy-on-write", "merge-on-read"])
def test_row_level_update_serializable_disjoint_partition_rebases(
    spark: SparkSession,
    tmp_path: Path,
    mode: str,
) -> None:
    """Concurrent INSERT into a disjoint partition rebases UPDATE even under default serializable isolation."""
    table_name = f"iceberg_upd_ser_disjoint_{mode.replace('-', '_')}"
    location = escape_sql_string_literal(str(tmp_path / table_name))
    gate_arrived = tmp_path / f"{table_name}_arrived"
    gate_release = tmp_path / f"{table_name}_release"
    udf_name = f"gate_{table_name}"
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val BIGINT, part STRING)
        USING iceberg
        PARTITIONED BY (part)
        LOCATION '{location}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.update.mode' = '{mode}'
        )
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 10, 'p1'), (2, 20, 'p2')")
        _register_gate_udf(spark, udf_name, str(gate_arrived), str(gate_release))

        error = _run_gated_concurrent_sql(
            lambda: spark.sql(f"UPDATE {table_name} SET val = {udf_name}(val) + 1 WHERE part = 'p1'").collect(),
            lambda: spark.sql(f"INSERT INTO {table_name} VALUES (3, 30, 'p2')").collect(),
            gate_arrived,
            gate_release,
        )

        assert error is None, f"Disjoint-partition UPDATE under serializable should rebase, got: {error}"
        rows = sorted((r["id"], r["val"], r["part"]) for r in spark.table(table_name).collect())
        assert rows == [(1, 11, "p1"), (2, 20, "p2"), (3, 30, "p2")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("mode", ["copy-on-write", "merge-on-read"])
@pytest.mark.parametrize("isolation", ["snapshot", "serializable"])
def test_row_level_delete_vs_concurrent_insert_isolation_levels(
    spark: SparkSession,
    tmp_path: Path,
    mode: str,
    isolation: str,
) -> None:
    """Concurrent INSERT into the same partition rebases DELETE under snapshot, conflicts under serializable."""
    table_name = f"iceberg_del_iso_{mode.replace('-', '_')}_{isolation}"
    location = escape_sql_string_literal(str(tmp_path / table_name))
    gate_arrived = tmp_path / f"{table_name}_arrived"
    gate_release = tmp_path / f"{table_name}_release"
    udf_name = f"gate_{table_name}"
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val BIGINT, part STRING)
        USING iceberg
        PARTITIONED BY (part)
        LOCATION '{location}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = '{mode}',
            'write.delete.isolation-level' = '{isolation}'
        )
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 10, 'p1'), (2, 20, 'p2')")
        _register_gate_udf(spark, udf_name, str(gate_arrived), str(gate_release))

        error = _run_gated_concurrent_sql(
            lambda: spark.sql(f"DELETE FROM {table_name} WHERE part = 'p1' AND {udf_name}(id) = 1").collect(),
            lambda: spark.sql(f"INSERT INTO {table_name} VALUES (3, 30, 'p1')").collect(),
            gate_arrived,
            gate_release,
        )

        rows = sorted((r["id"], r["val"], r["part"]) for r in spark.table(table_name).collect())
        if isolation == "snapshot":
            assert error is None, f"DELETE under snapshot isolation should rebase, got: {error}"
            assert rows == [(2, 20, "p2"), (3, 30, "p1")]
        else:
            assert error is not None, "DELETE under serializable isolation should conflict"
            assert "conflict" in str(error).lower(), f"unexpected error: {error}"
            assert rows == [(1, 10, "p1"), (2, 20, "p2"), (3, 30, "p1")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("isolation", ["snapshot", "serializable"])
def test_row_level_merge_vs_concurrent_insert_isolation_levels(
    spark: SparkSession,
    tmp_path: Path,
    isolation: str,
) -> None:
    """Concurrent INSERT rebases MERGE under snapshot isolation and conflicts under serializable isolation."""
    table_name = f"iceberg_merge_iso_{isolation}"
    location = escape_sql_string_literal(str(tmp_path / table_name))
    gate_arrived = tmp_path / f"{table_name}_arrived"
    gate_release = tmp_path / f"{table_name}_release"
    udf_name = f"gate_{table_name}"
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val BIGINT, part STRING)
        USING iceberg
        PARTITIONED BY (part)
        LOCATION '{location}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.merge.isolation-level' = '{isolation}'
        )
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 10, 'p1'), (2, 20, 'p2')")
        _register_gate_udf(spark, udf_name, str(gate_arrived), str(gate_release))

        merge_sql = f"""
            MERGE INTO {table_name} AS t
            USING (SELECT 1L AS id, {udf_name}(100L) AS val) AS s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET t.val = s.val
        """
        error = _run_gated_concurrent_sql(
            lambda: spark.sql(merge_sql).collect(),
            lambda: spark.sql(f"INSERT INTO {table_name} VALUES (3, 30, 'p1')").collect(),
            gate_arrived,
            gate_release,
        )

        rows = sorted((r["id"], r["val"], r["part"]) for r in spark.table(table_name).collect())
        if isolation == "snapshot":
            assert error is None, f"MERGE under snapshot isolation should rebase, got: {error}"
            assert rows == [(1, 100, "p1"), (2, 20, "p2"), (3, 30, "p1")]
        else:
            assert error is not None, "MERGE under serializable isolation should conflict"
            assert "conflict" in str(error).lower(), f"unexpected error: {error}"
            assert rows == [(1, 10, "p1"), (2, 20, "p2"), (3, 30, "p1")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("isolation", ["snapshot", "serializable"])
def test_row_level_concurrent_updates_same_file_conflict(
    spark: SparkSession,
    tmp_path: Path,
    isolation: str,
) -> None:
    """Concurrent UPDATEs rewriting the same data file must conflict under both snapshot and serializable."""
    table_name = f"iceberg_upd_same_file_{isolation}"
    location = escape_sql_string_literal(str(tmp_path / table_name))
    gate_arrived = tmp_path / f"{table_name}_arrived"
    gate_release = tmp_path / f"{table_name}_release"
    udf_name = f"gate_{table_name}"
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val BIGINT, part STRING)
        USING iceberg
        PARTITIONED BY (part)
        LOCATION '{location}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.update.isolation-level' = '{isolation}'
        )
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 10, 'p1'), (2, 20, 'p1')")
        _register_gate_udf(spark, udf_name, str(gate_arrived), str(gate_release))

        error = _run_gated_concurrent_sql(
            lambda: spark.sql(f"UPDATE {table_name} SET val = {udf_name}(val) + 1 WHERE id = 1").collect(),
            lambda: spark.sql(f"UPDATE {table_name} SET val = 99 WHERE id = 2").collect(),
            gate_arrived,
            gate_release,
        )

        assert error is not None, f"Concurrent UPDATEs on same data file must conflict under {isolation}"
        assert "conflict" in str(error).lower(), f"unexpected error: {error}"
        rows = sorted((r["id"], r["val"], r["part"]) for r in spark.table(table_name).collect())
        assert rows == [(1, 10, "p1"), (2, 99, "p1")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_row_level_concurrent_inserts_and_disjoint_updates_snapshot_isolation(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """Concurrent scheduled INSERTs + disjoint-partition UPDATEs under snapshot isolation all commit."""
    table_name = "iceberg_concurrent_ins_and_upd_snapshot"
    location = escape_sql_string_literal(str(tmp_path / table_name))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val BIGINT, part STRING)
        USING iceberg
        PARTITIONED BY (part)
        LOCATION '{location}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.update.isolation-level' = 'snapshot'
        )
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 10, 'p0'), (2, 20, 'p1'), (3, 30, 'p2'), (4, 40, 'p3')")

        def run_op(idx: int) -> str | None:
            try:
                if idx < 4:
                    spark.sql(f"UPDATE {table_name} SET val = val + 1 WHERE part = 'p{idx}' AND id < 100").collect()
                else:
                    p = idx - 4
                    spark.sql(f"INSERT INTO {table_name} VALUES ({100 + p}, {1000 + p}, 'p{p}')").collect()
            except Exception as error:  # noqa: BLE001
                return f"op-{idx}: {error}"
            else:
                return None

        with ThreadPoolExecutor(max_workers=8) as pool:
            errors = [err for err in pool.map(run_op, range(8)) if err is not None]

        assert not errors, f"Concurrent INSERTs + disjoint UPDATEs failed: {errors}"
        rows = sorted((r["id"], r["val"], r["part"]) for r in spark.table(table_name).collect())
        assert rows == [
            (1, 11, "p0"),
            (2, 21, "p1"),
            (3, 31, "p2"),
            (4, 41, "p3"),
            (100, 1000, "p0"),
            (101, 1001, "p1"),
            (102, 1002, "p2"),
            (103, 1003, "p3"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_row_level_mor_update_rebases_over_concurrent_rewrite_position_delete_files(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """Concurrent rewrite_position_delete_files (Operation::Replace) does not conflict with MoR UPDATE."""
    table_name = "iceberg_mor_upd_vs_rewrite_pos_deletes"
    location = escape_sql_string_literal(str(tmp_path / table_name))
    gate_arrived = tmp_path / f"{table_name}_arrived"
    gate_release = tmp_path / f"{table_name}_release"
    udf_name = f"gate_{table_name}"
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val BIGINT, part STRING)
        USING iceberg
        PARTITIONED BY (part)
        LOCATION '{location}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.update.mode' = 'merge-on-read',
            'write.update.isolation-level' = 'snapshot'
        )
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 10, 'p1'), (2, 20, 'p1'), (3, 30, 'p1'), (4, 40, 'p1')")
        # Produce two position delete files so rewrite_position_delete_files compacts them via Operation::Replace.
        spark.sql(f"DELETE FROM {table_name} WHERE id = 2")
        spark.sql(f"DELETE FROM {table_name} WHERE id = 3")
        _register_gate_udf(spark, udf_name, str(gate_arrived), str(gate_release))

        error = _run_gated_concurrent_sql(
            lambda: spark.sql(f"UPDATE {table_name} SET val = {udf_name}(val) + 1 WHERE id = 1").collect(),
            lambda: spark.sql(
                f"CALL system.rewrite_position_delete_files(table => '{table_name}', "
                "options => map('rewrite-all', 'true'))"
            ).collect(),
            gate_arrived,
            gate_release,
        )

        assert error is None, f"MoR UPDATE should rebase over rewrite_position_delete_files, got: {error}"
        rows = sorted((r["id"], r["val"], r["part"]) for r in spark.table(table_name).collect())
        assert rows == [(1, 11, "p1"), (4, 40, "p1")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_row_level_mor_update_conflicts_with_concurrent_full_overwrite(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """Stale MoR UPDATE under snapshot isolation must conflict with a concurrent full-table INSERT OVERWRITE."""
    table_name = "iceberg_mor_upd_vs_full_overwrite"
    location = escape_sql_string_literal(str(tmp_path / table_name))
    gate_arrived = tmp_path / f"{table_name}_arrived"
    gate_release = tmp_path / f"{table_name}_release"
    udf_name = f"gate_{table_name}"
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val BIGINT, part STRING)
        USING iceberg
        PARTITIONED BY (part)
        LOCATION '{location}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.update.mode' = 'merge-on-read',
            'write.update.isolation-level' = 'snapshot'
        )
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 10, 'p1'), (2, 20, 'p2')")
        _register_gate_udf(spark, udf_name, str(gate_arrived), str(gate_release))

        error = _run_gated_concurrent_sql(
            lambda: spark.sql(f"UPDATE {table_name} SET val = {udf_name}(val) + 1 WHERE part = 'p1'").collect(),
            lambda: spark.sql(f"INSERT OVERWRITE {table_name} VALUES (99, 999, 'p9')").collect(),
            gate_arrived,
            gate_release,
        )

        assert error is not None, "Stale MoR UPDATE must conflict with concurrent full-table INSERT OVERWRITE"
        assert "conflict" in str(error).lower(), f"unexpected error: {error}"
        rows = sorted((r["id"], r["val"], r["part"]) for r in spark.table(table_name).collect())
        assert rows == [(99, 999, "p9")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_row_level_serializable_update_not_downgraded_by_concurrent_alter_property(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """A planned serializable UPDATE must keep serializable isolation even if table properties change mid-flight."""
    table_name = "iceberg_upd_iso_captured_at_plan"
    location = escape_sql_string_literal(str(tmp_path / table_name))
    gate_arrived = tmp_path / f"{table_name}_arrived"
    gate_release = tmp_path / f"{table_name}_release"
    udf_name = f"gate_{table_name}"
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val BIGINT, part STRING)
        USING iceberg
        PARTITIONED BY (part)
        LOCATION '{location}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.update.isolation-level' = 'serializable'
        )
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 10, 'p1')")
        _register_gate_udf(spark, udf_name, str(gate_arrived), str(gate_release))

        def alter_and_insert() -> None:
            spark.sql(f"ALTER TABLE {table_name} SET TBLPROPERTIES ('write.update.isolation-level' = 'snapshot')")
            spark.sql(f"INSERT INTO {table_name} VALUES (2, 20, 'p1')")

        error = _run_gated_concurrent_sql(
            lambda: spark.sql(f"UPDATE {table_name} SET val = {udf_name}(val) + 1 WHERE part = 'p1'").collect(),
            alter_and_insert,
            gate_arrived,
            gate_release,
        )

        assert error is not None, "Planned serializable UPDATE must not downgrade after concurrent ALTER TABLE"
        assert "conflict" in str(error).lower(), f"unexpected error: {error}"
        rows = sorted((r["id"], r["val"], r["part"]) for r in spark.table(table_name).collect())
        assert rows == [(1, 10, "p1"), (2, 20, "p1")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_row_level_serializable_insert_only_merge_conflicts_with_concurrent_delete(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """Under serializable isolation, an insert-only MERGE must conflict with a concurrent DELETE."""
    table_name = "iceberg_merge_insert_only_vs_delete"
    location = escape_sql_string_literal(str(tmp_path / table_name))
    gate_arrived = tmp_path / f"{table_name}_arrived"
    gate_release = tmp_path / f"{table_name}_release"
    udf_name = f"gate_{table_name}"
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT)
        USING iceberg
        LOCATION '{location}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.merge.isolation-level' = 'serializable'
        )
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1)")
        _register_gate_udf(spark, udf_name, str(gate_arrived), str(gate_release))

        merge_sql = f"""
            MERGE INTO {table_name} AS t
            USING (SELECT {udf_name}(1L) AS id UNION ALL SELECT 2L AS id) AS s
            ON t.id = s.id
            WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)
        """
        error = _run_gated_concurrent_sql(
            lambda: spark.sql(merge_sql).collect(),
            lambda: spark.sql(f"DELETE FROM {table_name} WHERE id IN (1, 2)").collect(),
            gate_arrived,
            gate_release,
        )

        assert error is not None, "Insert-only MERGE under serializable isolation must conflict with concurrent DELETE"
        assert "conflict" in str(error).lower(), f"unexpected error: {error}"
        rows = sorted(r["id"] for r in spark.table(table_name).collect())
        assert rows == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("format_version", ["2", "3"])
@pytest.mark.parametrize("mode", ["dynamic", "predicate"])
def test_concurrent_scoped_overwrite_with_active_deletes_disjoint_and_conflict(
    spark: SparkSession,
    tmp_path: Path,
    format_version: str,
    mode: str,
) -> None:
    """Scoped overwrites on tables with active deletes rebase over disjoint MoR deletes and conflict on overlap."""
    table_name = f"iceberg_conc_ow_del_v{format_version}_{mode}"
    location = escape_sql_string_literal(str(tmp_path / table_name))
    gate_arrived = tmp_path / f"{table_name}_disjoint_arrived"
    gate_release = tmp_path / f"{table_name}_disjoint_release"
    udf_disjoint = f"gate_disjoint_{table_name}"
    conflict_arrived = tmp_path / f"{table_name}_conflict_arrived"
    conflict_release = tmp_path / f"{table_name}_conflict_release"
    udf_conflict = f"gate_conflict_{table_name}"
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val BIGINT, part STRING)
        USING iceberg
        PARTITIONED BY (part)
        LOCATION '{location}'
        TBLPROPERTIES (
            'format-version' = '{format_version}',
            'write.delete.mode' = 'merge-on-read'
        )
        """
    )
    try:
        spark.sql(
            f"""
            INSERT INTO {table_name} VALUES
                (1, 10, 'p1'), (2, 20, 'p1'),
                (3, 30, 'p2'), (4, 40, 'p2'),
                (5, 50, 'p3'), (6, 60, 'p3')
            """
        )
        # Seed active deletes in p1 and p3 before starting concurrent operations.
        spark.sql(f"DELETE FROM {table_name} WHERE id IN (1, 5)")
        _register_gate_udf(spark, udf_disjoint, str(gate_arrived), str(gate_release))

        def gated_overwrite_p1(udf: str) -> None:
            # Use range(1) so the UDF executes at runtime after write planning captures the base snapshot.
            df = (
                spark.range(1)
                .select(
                    F.expr(f"{udf}(id + 1)").alias("id"),
                    F.lit(111).cast("bigint").alias("val"),
                    F.lit("p1").alias("part"),
                )
                .union(
                    spark.range(1).select(
                        F.lit(10).cast("bigint").alias("id"),
                        F.lit(100).cast("bigint").alias("val"),
                        F.lit("p1").alias("part"),
                    )
                )
            )
            if mode == "dynamic":
                df.writeTo(table_name).overwritePartitions()
            else:
                df.writeTo(table_name).overwrite(F.col("part") == "p1")

        # 1. Slow overwrite of p1 rebases over a concurrent MoR DELETE on disjoint partition p2.
        error = _run_gated_concurrent_sql(
            lambda: gated_overwrite_p1(udf_disjoint),
            lambda: spark.sql(f"DELETE FROM {table_name} WHERE id = 3").collect(),
            gate_arrived,
            gate_release,
        )
        assert error is None, f"Disjoint overwrite must rebase over concurrent MoR DELETE: {error}"
        rows = sorted((r["id"], r["val"], r["part"]) for r in spark.table(table_name).collect())
        assert rows == [(1, 111, "p1"), (4, 40, "p2"), (6, 60, "p3"), (10, 100, "p1")]
        # Exactly 2 delete files remain (p2's concurrent delete and p3's untouched original delete).
        live_deletes = spark.sql(f"SELECT file_path FROM {table_name}.files WHERE content != 0").collect()
        assert len(live_deletes) == 2

        # 2. Slow overwrite of p1 MUST conflict with a concurrent MoR DELETE on the same partition p1.
        _register_gate_udf(spark, udf_conflict, str(conflict_arrived), str(conflict_release))
        conflict_error = _run_gated_concurrent_sql(
            lambda: gated_overwrite_p1(udf_conflict),
            lambda: spark.sql(f"DELETE FROM {table_name} WHERE id = 10").collect(),
            conflict_arrived,
            conflict_release,
        )
        assert conflict_error is not None, "Overwrite on p1 must conflict with concurrent MoR DELETE on p1"
        assert "conflict" in str(conflict_error).lower(), f"unexpected error: {conflict_error}"
        rows_after_conflict = sorted((r["id"], r["val"], r["part"]) for r in spark.table(table_name).collect())
        assert rows_after_conflict == [(1, 111, "p1"), (4, 40, "p2"), (6, 60, "p3")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
