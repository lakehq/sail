# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""OPTIMIZE support for managed and external Delta tables in Unity Catalog."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from pysail.tests._dev.spark.catalog.unity.conftest import (
    _location_to_path,
    _table_location,
    _unity_delta_commit_info,
)

if TYPE_CHECKING:
    from pathlib import Path

    from pyspark.sql import SparkSession


def test_unity_managed_delta_optimize(
    spark: SparkSession, unity_rest_url: str, database: str
) -> None:
    table = f"{database}.managed_optimize"
    spark.sql(f"CREATE TABLE {table} (id INT, val STRING) USING delta")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
    spark.sql(f"INSERT INTO {table} VALUES (3, 'c'), (4, 'd')")
    spark.sql(f"INSERT INTO {table} VALUES (5, 'e')")

    # Hide the last published commit to verify OPTIMIZE reads ratified catalog state.
    location = _location_to_path(_table_location(spark, table))
    published = sorted((location / "_delta_log").glob("[0-9]*.json"))[-1]
    latest_version = int(published.stem)
    assert _unity_delta_commit_info(unity_rest_url, table, latest_version)
    published.unlink()

    metrics = spark.sql(f"OPTIMIZE {table}").collect()[0]["metrics"]
    assert metrics["numFilesRemoved"] == 3
    assert metrics["numFilesAdded"] == 1
    assert metrics["partitionsOptimized"] == 1
    assert _unity_delta_commit_info(unity_rest_url, table, latest_version + 1)

    rows = [tuple(r) for r in spark.sql(f"SELECT id, val FROM {table} ORDER BY id").collect()]
    assert rows == [(1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e")]

    history = spark.sql(f"DESCRIBE HISTORY {table}").collect()
    assert history[0]["operation"] == "OPTIMIZE"
    assert history[0]["version"] == latest_version + 1

    # Re-running OPTIMIZE on an already compacted table is a no-op.
    noop = spark.sql(f"OPTIMIZE {table}").collect()[0]["metrics"]
    assert noop["numFilesRemoved"] == 0
    assert noop["numFilesAdded"] == 0


def test_unity_managed_delta_optimize_partitioned_where(
    spark: SparkSession, unity_rest_url: str, database: str
) -> None:
    table = f"{database}.managed_part"
    spark.sql(f"CREATE TABLE {table} (id INT, p STRING) USING delta PARTITIONED BY (p)")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'x')")
    spark.sql(f"INSERT INTO {table} VALUES (2, 'x')")
    spark.sql(f"INSERT INTO {table} VALUES (3, 'y')")
    spark.sql(f"INSERT INTO {table} VALUES (4, 'y')")

    metrics = spark.sql(f"OPTIMIZE {table} WHERE p = 'x'").collect()[0]["metrics"]
    assert metrics["numFilesRemoved"] == 2
    assert metrics["numFilesAdded"] == 1
    assert metrics["partitionsOptimized"] == 1

    history = spark.sql(f"DESCRIBE HISTORY {table}").collect()
    assert history[0]["operation"] == "OPTIMIZE"
    assert _unity_delta_commit_info(unity_rest_url, table, history[0]["version"])

    rows = [tuple(r) for r in spark.sql(f"SELECT id, p FROM {table} ORDER BY id").collect()]
    assert rows == [(1, "x"), (2, "x"), (3, "y"), (4, "y")]


def test_unity_managed_delta_optimize_deletion_vectors(
    spark: SparkSession, unity_rest_url: str, database: str
) -> None:
    table = f"{database}.managed_dv"
    spark.sql(
        f"CREATE TABLE {table} (id INT, val STRING) USING delta "
        "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
    )
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    spark.sql(f"DELETE FROM {table} WHERE id = 2")

    metrics = spark.sql(f"OPTIMIZE {table}").collect()[0]["metrics"]
    assert metrics["numFilesRemoved"] == 1
    assert metrics["numFilesAdded"] == 1
    assert metrics["deletionVectorStats"] is not None
    assert metrics["deletionVectorStats"]["numDeletionVectorsRemoved"] == 1
    assert metrics["deletionVectorStats"]["numDeletionVectorRowsRemoved"] == 1

    history = spark.sql(f"DESCRIBE HISTORY {table}").collect()
    assert history[0]["operation"] == "OPTIMIZE"
    assert _unity_delta_commit_info(unity_rest_url, table, history[0]["version"])

    rows = [tuple(r) for r in spark.sql(f"SELECT id, val FROM {table} ORDER BY id").collect()]
    assert rows == [(1, "a"), (3, "c")]


def test_unity_managed_delta_optimize_liquid_clustering(
    spark: SparkSession, unity_rest_url: str, database: str
) -> None:
    table = f"{database}.managed_clustered"
    spark.sql(f"CREATE TABLE {table} (id INT, name STRING) USING delta CLUSTER BY (id)")
    spark.sql(f"INSERT INTO {table} VALUES (10, 'j'), (1, 'a')")
    spark.sql(f"INSERT INTO {table} VALUES (5, 'e'), (2, 'b')")

    metrics = spark.sql(f"OPTIMIZE {table}").collect()[0]["metrics"]
    assert metrics["numFilesRemoved"] == 2
    assert metrics["numFilesAdded"] == 1
    assert metrics["clusteringStats"] is not None

    history = spark.sql(f"DESCRIBE HISTORY {table}").collect()
    assert history[0]["operation"] == "OPTIMIZE"
    assert _unity_delta_commit_info(unity_rest_url, table, history[0]["version"])

    full_metrics = spark.sql(f"OPTIMIZE {table} FULL").collect()[0]["metrics"]
    assert full_metrics["numFilesRemoved"] == 1
    assert full_metrics["numFilesAdded"] == 1

    rows = [tuple(r) for r in spark.sql(f"SELECT id, name FROM {table} ORDER BY id").collect()]
    assert rows == [(1, "a"), (2, "b"), (5, "e"), (10, "j")]


def test_unity_managed_delta_optimize_path_rejected_and_vacuum_unsupported(
    spark: SparkSession, database: str
) -> None:
    table = f"{database}.managed_guard"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    spark.sql(f"INSERT INTO {table} VALUES (2)")

    location = _table_location(spark, table)
    with pytest.raises(Exception, match="managed catalog table reference"):
        spark.sql(f"OPTIMIZE delta.`{location}`").collect()

    with pytest.raises(Exception, match="Delta vacuum is not supported for catalog-managed tables"):
        spark.sql(f"VACUUM {table} DRY RUN").collect()


def test_unity_external_delta_optimize(
    spark: SparkSession, unity_storage_root: Path, database: str
) -> None:
    table = f"{database}.external_optimize"
    location = (unity_storage_root / database / "external_optimize").as_uri()
    spark.sql(f"CREATE TABLE {table} (id INT, val STRING) USING delta LOCATION '{location}'")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a')")
    spark.sql(f"INSERT INTO {table} VALUES (2, 'b')")

    metrics = spark.sql(f"OPTIMIZE {table}").collect()[0]["metrics"]
    assert metrics["numFilesRemoved"] == 2
    assert metrics["numFilesAdded"] == 1

    rows = [tuple(r) for r in spark.sql(f"SELECT id, val FROM {table} ORDER BY id").collect()]
    assert rows == [(1, "a"), (2, "b")]
