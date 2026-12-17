# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: S608

import json
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def test_delta_concurrent_initial_consistent_metadata(spark, tmp_path):
    """Concurrent creation with consistent metadata should land as create + clean appends."""

    delta_path = tmp_path / "delta_concurrent_initial"
    table_uri = str(delta_path)
    num_writers = 5
    errors = []

    def write_partition(partition_value: int):
        df = spark.createDataFrame([(partition_value, f"value-{partition_value}")], ["p", "v"])
        # Writing in append mode should create the table when it does not exist yet.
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
    assert log_files[0] == "00000000000000000000.json"
    # All versions should be contiguous starting at 0 (one per successful writer).
    assert log_files == [f"{i:020}.json" for i in range(num_writers)], f"Non-contiguous log files: {log_files}"

    # Protocol/Metadata should appear exactly once (creation only).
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


def test_delta_concurrent_initial_metadata_mismatch_errors(spark, tmp_path):
    """Ensure mismatched metadata during concurrent create rejects the conflicting writer."""

    delta_path = tmp_path / "delta_concurrent_initial_mismatch"
    table_uri = str(delta_path)
    errors = []
    barrier = threading.Barrier(2)

    def write(*, use_first_schema: bool):
        if use_first_schema:
            df = spark.createDataFrame([(1, "a", "x")], ["p", "v", "a"])
        else:
            df = spark.createDataFrame([(2, "b", "y")], ["p", "v", "b"])
        barrier.wait(timeout=30)
        df.write.format("delta").mode("append").partitionBy("p").save(table_uri)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = {pool.submit(write, use_first_schema=flag): flag for flag in (False, True)}
        for future, flag in futures.items():
            try:
                future.result()
            except Exception as exc:  # noqa: BLE001
                errors.append((flag, exc))

    # Exactly one writer should succeed and the other should fail with either a concurrent
    # protocol/metadata conflict (if both raced on version 0) or a schema mismatch (if one
    # committed version 0 before the other loaded the table).
    assert len(errors) == 1, f"Expected exactly one failure due to metadata mismatch, got: {errors}"
    err_msg = str(errors[0][1])
    assert any(
        expected in err_msg
        for expected in ("Protocol changed", "Metadata changed", "not found in table schema", "Schema mismatch")
    ), f"Unexpected error: {err_msg}"

    df = spark.read.format("delta").load(table_uri)
    assert df.count() == 1
    log_files = sorted(p.name for p in (Path(delta_path) / "_delta_log").glob("*.json"))
    assert log_files == ["00000000000000000000.json"]


def test_delta_concurrent_blind_append_succeeds(spark, tmp_path):
    """Blind append on an existing table should allow concurrent writers without conflicts."""

    delta_path = tmp_path / "delta_concurrent_blind_append"
    table_uri = str(delta_path)

    # Create the table first with a single write (version 0).
    spark.createDataFrame([(0, "init")], ["p", "v"]).write.format("delta").mode("append").partitionBy("p").save(
        table_uri
    )

    num_writers = 5
    errors = []

    def write_partition(partition_value: int):
        df = spark.createDataFrame([(partition_value, f"value-{partition_value}")], ["p", "v"])
        df.write.format("delta").mode("append").partitionBy("p").save(table_uri)

    with ThreadPoolExecutor(max_workers=num_writers) as pool:
        futures = {pool.submit(write_partition, i + 1): i for i in range(num_writers)}
        for future, idx in futures.items():
            try:
                future.result()
            except Exception as exc:  # noqa: BLE001
                errors.append((idx, exc))

    # All writers should succeed because blind append retries are allowed.
    assert errors == [], f"Unexpected append failures: {errors}"

    df = spark.read.format("delta").load(table_uri)
    assert df.count() == num_writers + 1
    assert df.select("p").distinct().count() == num_writers + 1

    log_dir = Path(delta_path) / "_delta_log"
    log_files = sorted(p.name for p in log_dir.glob("*.json"))
    # Expect one log per successful commit (initial create + each writer).
    assert len(log_files) == num_writers + 1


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
