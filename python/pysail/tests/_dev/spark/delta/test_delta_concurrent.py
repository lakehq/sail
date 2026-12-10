# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: S608

import json
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql.types import IntegerType

from pysail.testing.spark.session import spark_session_factory


def test_delta_concurrent_initial_consistent_metadata(remote, spark, tmp_path):
    """Concurrent creation with consistent metadata in append mode lands as create + clean appends."""

    delta_path = tmp_path / "delta_concurrent_initial"
    table_uri = str(delta_path)
    num_writers = 5
    errors = []

    with spark_session_factory(remote) as sessions:
        writer_sessions = [sessions.create() for _ in range(num_writers)]

        def write_partition(idx: int):
            s = writer_sessions[idx]
            df = s.createDataFrame([(idx, f"value-{idx}")], ["p", "v"])
            df.write.format("delta").mode("append").partitionBy("p").save(table_uri)

        with ThreadPoolExecutor(max_workers=num_writers) as pool:
            futures = {pool.submit(write_partition, i): i for i in range(num_writers)}
            for future, idx in futures.items():
                try:
                    future.result()
                except Exception as exc:  # noqa: BLE001
                    errors.append((idx, exc))

    assert errors == [], f"Concurrent writers failed during initial creation: {errors}"

    df = spark.read.format("delta").load(table_uri)
    assert df.count() == num_writers
    assert df.select("p").distinct().count() == num_writers

    log_dir = Path(delta_path) / "_delta_log"
    log_files = sorted(p.name for p in log_dir.glob("*.json"))
    assert log_files, "Expected delta logs to be written"
    assert log_files == [f"{i:020}.json" for i in range(num_writers)], f"Non-contiguous log files: {log_files}"

    protocol_count = 0
    metadata_count = 0
    for idx, log_file in enumerate(log_files):
        with open(log_dir / log_file, encoding="utf-8") as fh:
            for line in fh:
                action = json.loads(line)
                if "protocol" in action:
                    protocol_count += 1
                    assert idx == 0, "Protocol action should only be in version 0"
                if "metaData" in action:
                    metadata_count += 1
                    assert idx == 0, "Metadata action should only be in version 0"
    assert protocol_count == 1, f"Expected exactly one protocol action, got {protocol_count}"
    assert metadata_count == 1, f"Expected exactly one metadata action, got {metadata_count}"


def test_delta_concurrent_initial_metadata_mismatch_errors(remote, spark, tmp_path):
    """Mismatched metadata during concurrent append-create surfaces as protocol/metadata conflict."""

    delta_path = tmp_path / "delta_concurrent_initial_mismatch"
    barrier_dir = tmp_path / "mismatch_barrier"
    barrier_dir.mkdir(parents=True, exist_ok=True)
    table_uri = str(delta_path)
    errors = []

    def make_barrier_udf(barrier_path: str, v0_log_path: str):
        def sync(writer_id: int) -> int:
            bdir = Path(barrier_path)
            (bdir / f"arrived_{writer_id}").touch()
            deadline = time.monotonic() + 15.0
            while not ((bdir / "arrived_0").exists() and (bdir / "arrived_1").exists()):
                if time.monotonic() > deadline:
                    msg = "Timed out waiting for concurrent writer at planning barrier"
                    raise TimeoutError(msg)
                time.sleep(0.01)
            if writer_id == 1:
                v0 = Path(v0_log_path)
                while not v0.exists():
                    if time.monotonic() > deadline:
                        msg = "Timed out waiting for writer 0 to commit v0"
                        raise TimeoutError(msg)
                    time.sleep(0.01)
            return writer_id

        return F.udf(sync, IntegerType())

    v0_file = str(delta_path / "_delta_log" / "00000000000000000000.json")
    sync_udf = make_barrier_udf(str(barrier_dir), v0_file)

    with spark_session_factory(remote) as sessions:
        s0 = sessions.create()
        s1 = sessions.create()

        def write(writer_id: int):
            if writer_id == 0:
                df = s0.range(1).select(sync_udf(F.col("id").cast("int")).alias("p"), F.lit("b").alias("v"))
            else:
                df = s1.range(1).select(
                    sync_udf(F.col("id").cast("int") + F.lit(1)).alias("p"),
                    F.lit("a").alias("v"),
                    F.lit("x").alias("w"),
                )
            df.write.format("delta").mode("append").partitionBy("p").save(table_uri)

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = {pool.submit(write, wid): wid for wid in (0, 1)}
            for future, wid in futures.items():
                try:
                    future.result()
                except Exception as exc:  # noqa: BLE001
                    errors.append((wid, exc))

    assert len(errors) == 1, f"Expected loser to fail due to metadata mismatch, got: {errors}"
    assert errors[0][0] == 1
    assert "Protocol changed" in str(errors[0][1]) or "Metadata changed" in str(errors[0][1])

    df = spark.read.format("delta").load(table_uri)
    assert df.count() == 1


def test_delta_concurrent_blind_append_succeeds(remote, spark, tmp_path):
    """Blind append on an existing table allows concurrent writers without conflicts."""

    delta_path = tmp_path / "delta_concurrent_blind_append"
    table_uri = str(delta_path)

    spark.createDataFrame([(0, "init")], ["p", "v"]).write.format("delta").mode("append").partitionBy("p").save(
        table_uri
    )

    num_writers = 5
    errors = []

    with spark_session_factory(remote) as sessions:
        writer_sessions = [sessions.create() for _ in range(num_writers)]

        def write_partition(idx: int):
            pv = idx + 1
            s = writer_sessions[idx]
            df = s.createDataFrame([(pv, f"value-{pv}")], ["p", "v"])
            df.write.format("delta").mode("append").partitionBy("p").save(table_uri)

        with ThreadPoolExecutor(max_workers=num_writers) as pool:
            futures = {pool.submit(write_partition, i): i for i in range(num_writers)}
            for future, idx in futures.items():
                try:
                    future.result()
                except Exception as exc:  # noqa: BLE001
                    errors.append((idx, exc))

    assert errors == [], f"Unexpected append failures: {errors}"

    df = spark.read.format("delta").load(table_uri)
    assert df.count() == num_writers + 1
    assert df.select("p").distinct().count() == num_writers + 1

    log_dir = Path(delta_path) / "_delta_log"
    log_files = sorted(p.name for p in log_dir.glob("*.json"))
    assert len(log_files) == num_writers + 1


@pytest.mark.parametrize(
    ("save_mode", "expected_loser_error", "expected_ids", "expected_versions"),
    [
        ("append", None, [0, 1], ["00000000000000000000.json", "00000000000000000001.json"]),
        ("error", "DELTA_TABLE_ALREADY_EXISTS", [0], ["00000000000000000000.json"]),
        ("ignore", None, [0], ["00000000000000000000.json"]),
        ("overwrite", "Metadata changed", [0], ["00000000000000000000.json"]),
    ],
)
def test_delta_concurrent_v0_creation_race_by_save_mode(
    remote,
    spark,
    tmp_path,
    save_mode: str,
    expected_loser_error: str | None,
    expected_ids: list[int],
    expected_versions: list[str],
):
    """Deterministic 2-session OCC v0 creation race across Append, ErrorIfExists, Ignore, and Overwrite."""
    delta_path = tmp_path / f"delta_v0_race_{save_mode}"
    barrier_dir = tmp_path / f"barrier_{save_mode}"
    barrier_dir.mkdir(parents=True, exist_ok=True)
    table_uri = str(delta_path)
    v0_file = str(delta_path / "_delta_log" / "00000000000000000000.json")

    def sync(writer_id: int) -> int:
        bdir = Path(str(barrier_dir))
        (bdir / f"arrived_{writer_id}").touch()
        deadline = time.monotonic() + 15.0
        while not ((bdir / "arrived_0").exists() and (bdir / "arrived_1").exists()):
            if time.monotonic() > deadline:
                msg = "Timed out waiting for concurrent writer at planning barrier"
                raise TimeoutError(msg)
            time.sleep(0.01)
        if writer_id == 1:
            v0 = Path(v0_file)
            while not v0.exists():
                if time.monotonic() > deadline:
                    msg = "Timed out waiting for writer 0 to commit v0"
                    raise TimeoutError(msg)
                time.sleep(0.01)
        return writer_id

    sync_udf = F.udf(sync, IntegerType())
    errors: dict[int, Exception] = {}

    with spark_session_factory(remote) as sessions:
        s0 = sessions.create()
        s1 = sessions.create()

        def run_writer(writer_id: int):
            sess = s0 if writer_id == 0 else s1
            df = sess.range(1).select(sync_udf(F.col("id").cast("int") + F.lit(writer_id)).alias("id"))
            df.write.format("delta").mode(save_mode).save(table_uri)

        with ThreadPoolExecutor(max_workers=2) as pool:
            f0 = pool.submit(run_writer, 0)
            f1 = pool.submit(run_writer, 1)
            for wid, fut in ((0, f0), (1, f1)):
                try:
                    fut.result()
                except Exception as exc:  # noqa: BLE001
                    errors[wid] = exc

    assert 0 not in errors, f"Winner writer 0 failed unexpectedly: {errors.get(0)}"
    if expected_loser_error is None:
        assert 1 not in errors, f"Loser writer 1 failed unexpectedly in mode {save_mode}: {errors.get(1)}"
    else:
        assert 1 in errors, f"Expected loser writer 1 to fail in mode {save_mode}"
        assert expected_loser_error in str(errors[1]), f"Expected {expected_loser_error!r} in {errors[1]}"

    log_dir = delta_path / "_delta_log"
    actual_versions = sorted(p.name for p in log_dir.glob("*.json"))
    assert actual_versions == expected_versions

    actual_ids = [r.id for r in spark.read.format("delta").load(table_uri).orderBy("id").collect()]
    assert actual_ids == expected_ids

    if save_mode == "ignore":
        data_parquets = [p for p in delta_path.rglob("*.parquet") if "_delta_log" not in p.parts]
        assert len(data_parquets) == 1, f"Expected loser Ignore writer to clean up orphan parquet: {data_parquets}"


def test_delta_concurrent_disjoint_partition_deletes_succeed(spark, tmp_path):
    """Concurrent DELETE statements targeting disjoint partitions should both succeed."""

    delta_path = tmp_path / "delta_concurrent_disjoint_deletes"
    table_name = "delta_concurrent_disjoint_deletes_t"
    location = str(delta_path).replace("'", "''")

    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id INT, p INT)
        USING delta
        PARTITIONED BY (p)
        LOCATION '{location}'
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 1), (2, 1), (3, 2), (4, 2), (5, 3)")

        errors = []

        def delete_partition(p_val: int):
            spark.sql(f"DELETE FROM {table_name} WHERE p = {p_val}")

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = {pool.submit(delete_partition, p): p for p in (1, 2)}
            for future, p_val in futures.items():
                try:
                    future.result()
                except Exception as exc:  # noqa: BLE001
                    errors.append((p_val, exc))

        assert errors == [], f"Disjoint partition DELETEs failed: {errors}"
        rows = spark.sql(f"SELECT id, p FROM {table_name} ORDER BY id").collect()
        assert [(r.id, r.p) for r in rows] == [(5, 3)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_delta_commit_info_records_isolation_level_and_read_version(spark, tmp_path):
    """Delta commits should record readVersion and isolationLevel in commitInfo."""

    delta_path = tmp_path / "delta_isolation_commit_info"
    table_name = "delta_isolation_commit_info_t"
    location = str(delta_path).replace("'", "''")

    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id INT, p INT)
        USING delta
        PARTITIONED BY (p)
        LOCATION '{location}'
        TBLPROPERTIES ('delta.isolationLevel' = 'WriteSerializable')
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 1), (2, 2)")
        log_file = Path(delta_path) / "_delta_log" / "00000000000000000001.json"
        actions = [json.loads(line) for line in log_file.read_text(encoding="utf-8").splitlines()]
        commit_info = next(a["commitInfo"] for a in actions if "commitInfo" in a)
        assert commit_info["readVersion"] == 0
        assert commit_info["isolationLevel"] == "WriteSerializable"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
