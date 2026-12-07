# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Concurrency and isolation tests for Unity Catalog managed Delta tables."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING

import pytest
import requests

from pysail.tests._dev.spark.catalog.unity.conftest import (
    _location_to_path,
    _unity_delta_commit_info,
    _unity_table_info,
)

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def _unity_latest_table_version(unity_rest_url: str, table_name: str) -> int:
    table_info = _unity_table_info(unity_rest_url, table_name)
    response = requests.get(
        f"{unity_rest_url}/delta/preview/commits",
        json={
            "table_id": table_info["table_id"],
            "table_uri": table_info["storage_location"],
            "start_version": 1,
        },
        timeout=10,
    )
    response.raise_for_status()
    return int(response.json()["latest_table_version"])


def test_unity_managed_delta_concurrent_blind_appends(
    spark: SparkSession,
    unity_rest_url: str,
) -> None:
    """Concurrent blind appends to a UC-managed Delta table should all ratify cleanly."""
    database = "unity_concurrency_append_test"
    table_fqn = f"{database}.concurrent_appends"
    num_writers = 5

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {database}")
    try:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(
            f"""
            CREATE TABLE {table_fqn} (
              id INT,
              p INT,
              v STRING
            )
            USING delta
            PARTITIONED BY (p)
            """
        )

        errors: list[tuple[int, Exception]] = []

        def append_row(idx: int) -> None:
            spark.sql(f"INSERT INTO {table_fqn} VALUES ({idx}, {idx}, 'val-{idx}')")

        with ThreadPoolExecutor(max_workers=num_writers) as pool:
            futures = {pool.submit(append_row, i): i for i in range(num_writers)}
            for future, idx in futures.items():
                try:
                    future.result()
                except Exception as exc:  # noqa: BLE001
                    errors.append((idx, exc))

        assert errors == [], f"Concurrent UC managed appends failed: {errors}"

        rows = spark.sql(f"SELECT id, p, v FROM {table_fqn} ORDER BY id").collect()
        assert [(r.id, r.p, r.v) for r in rows] == [(i, i, f"val-{i}") for i in range(num_writers)]

        # Unity Catalog should have ratified all num_writers commits contiguously.
        assert _unity_latest_table_version(unity_rest_url, table_fqn) == num_writers
        assert _unity_delta_commit_info(unity_rest_url, table_fqn, num_writers)

        table_path = _location_to_path(_unity_table_info(unity_rest_url, table_fqn)["storage_location"])
        published = sorted(p.name for p in (table_path / "_delta_log").glob("*.json"))
        assert published == [f"{v:020}.json" for v in range(num_writers + 1)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(f"DROP SCHEMA IF EXISTS {database} CASCADE")


def test_unity_managed_delta_concurrent_disjoint_partition_deletes(
    spark: SparkSession,
    unity_rest_url: str,
) -> None:
    """Concurrent DELETEs on disjoint partitions of a UC-managed Delta table should both succeed."""
    database = "unity_concurrency_delete_test"
    table_fqn = f"{database}.disjoint_deletes"

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {database}")
    try:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(
            f"""
            CREATE TABLE {table_fqn} (
              id INT,
              p INT
            )
            USING delta
            PARTITIONED BY (p)
            """
        )
        spark.sql(f"INSERT INTO {table_fqn} VALUES (1, 1), (2, 1), (3, 2), (4, 2), (5, 3)")

        errors: list[tuple[int, Exception]] = []

        def delete_partition(p_val: int) -> None:
            spark.sql(f"DELETE FROM {table_fqn} WHERE p = {p_val}")

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = {pool.submit(delete_partition, p): p for p in (1, 2)}
            for future, p_val in futures.items():
                try:
                    future.result()
                except Exception as exc:  # noqa: BLE001
                    errors.append((p_val, exc))

        assert errors == [], f"Concurrent disjoint UC DELETEs failed: {errors}"

        rows = spark.sql(f"SELECT id, p FROM {table_fqn} ORDER BY id").collect()
        assert [(r.id, r.p) for r in rows] == [(5, 3)]

        # Initial insert (v1) + two disjoint deletes (v2, v3).
        assert _unity_latest_table_version(unity_rest_url, table_fqn) == 3
        assert _unity_delta_commit_info(unity_rest_url, table_fqn, 3)

        table_path = _location_to_path(_unity_table_info(unity_rest_url, table_fqn)["storage_location"])
        published = sorted(p.name for p in (table_path / "_delta_log").glob("*.json"))
        assert published == [f"{v:020}.json" for v in range(4)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(f"DROP SCHEMA IF EXISTS {database} CASCADE")


@pytest.mark.parametrize("isolation", ["Serializable", "WriteSerializable", "SnapshotIsolation"])
def test_unity_managed_delta_isolation_level_property_and_writes(
    spark: SparkSession,
    unity_rest_url: str,
    isolation: str,
) -> None:
    """UC-managed Delta tables should honor delta.isolationLevel across concurrent writes."""
    database = f"unity_isolation_{isolation.lower()}_test"
    table_fqn = f"{database}.isolated_t"

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {database}")
    try:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(
            f"""
            CREATE TABLE {table_fqn} (
              id INT,
              p INT
            )
            USING delta
            PARTITIONED BY (p)
            TBLPROPERTIES ('delta.isolationLevel' = '{isolation}')
            """
        )
        spark.sql(f"INSERT INTO {table_fqn} VALUES (1, 1), (2, 2)")

        errors: list[tuple[str, Exception]] = []

        def run_op(label: str, sql: str) -> None:
            spark.sql(sql)

        # Disjoint operations (DELETE on p=1 vs INSERT into p=3) must succeed under all isolation levels.
        ops = [
            ("delete_p1", f"DELETE FROM {table_fqn} WHERE p = 1"),
            ("insert_p3", f"INSERT INTO {table_fqn} VALUES (3, 3)"),
        ]
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = {pool.submit(run_op, label, sql): label for label, sql in ops}
            for future, label in futures.items():
                try:
                    future.result()
                except Exception as exc:  # noqa: BLE001
                    errors.append((label, exc))

        assert errors == [], f"Disjoint ops failed under {isolation}: {errors}"
        rows = spark.sql(f"SELECT id, p FROM {table_fqn} ORDER BY id").collect()
        assert [(r.id, r.p) for r in rows] == [(2, 2), (3, 3)]
        assert _unity_delta_commit_info(unity_rest_url, table_fqn, 3)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(f"DROP SCHEMA IF EXISTS {database} CASCADE")
