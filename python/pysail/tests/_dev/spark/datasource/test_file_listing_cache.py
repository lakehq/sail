# SPDX-License-Identifier: Apache-2.0

"""Listing cache invalidation on listing-table commits."""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING

import pytest

from pysail.testing.spark.session import spark_connect_server, spark_session_factory

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from pyspark.sql import SparkSession

    from pysail.testing.spark.session import _SparkSessionFactory

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail file listing cache")


@pytest.fixture(scope="module")
def global_cache_sessions() -> Iterator[_SparkSessionFactory]:
    with (
        spark_connect_server(envs={"SAIL_EXECUTION__FILE_LISTING_CACHE__TYPE": "global"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        yield sessions


@pytest.fixture(scope="module")
def global_cache_spark(global_cache_sessions: _SparkSessionFactory) -> SparkSession:
    return global_cache_sessions.create()


@pytest.fixture(scope="module")
def session_cache_spark() -> Iterator[SparkSession]:
    with (
        spark_connect_server(envs={"SAIL_EXECUTION__FILE_LISTING_CACHE__TYPE": "session"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        yield sessions.create()


@pytest.fixture(scope="module")
def local_cluster_global_cache_spark() -> Iterator[SparkSession]:
    with (
        spark_connect_server(
            envs={
                "SAIL_MODE": "local-cluster",
                "SAIL_EXECUTION__FILE_LISTING_CACHE__TYPE": "global",
            }
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        yield sessions.create()


def _target(path: Path, *, use_uri: bool) -> str:
    return path.as_uri() if use_uri else str(path)


def _sorted_ids(spark: SparkSession, location: str, *, schema: str | None = None) -> list[int]:
    reader = spark.read.schema(schema) if schema is not None else spark.read
    return sorted(row.id for row in reader.parquet(location).collect())


@pytest.mark.parametrize("use_uri", [False, True], ids=["path", "file_uri"])
def test_global_cache_parquet_overwrite_after_read(
    global_cache_spark: SparkSession, tmp_path: Path, *, use_uri: bool
) -> None:
    location = _target(tmp_path / "overwrite_table", use_uri=use_uri)

    global_cache_spark.range(0, 5).write.mode("overwrite").parquet(location)
    assert _sorted_ids(global_cache_spark, location) == [0, 1, 2, 3, 4]

    global_cache_spark.range(10, 13).write.mode("overwrite").parquet(location)
    assert _sorted_ids(global_cache_spark, location) == [10, 11, 12]


def test_global_cache_parquet_append_after_read(global_cache_spark: SparkSession, tmp_path: Path) -> None:
    location = str(tmp_path / "append_table")

    global_cache_spark.range(0, 3).write.mode("overwrite").parquet(location)
    assert _sorted_ids(global_cache_spark, location) == [0, 1, 2]

    global_cache_spark.range(3, 6).write.mode("append").parquet(location)
    assert _sorted_ids(global_cache_spark, location) == [0, 1, 2, 3, 4, 5]


def test_global_cache_parquet_overwrite_schema_change(global_cache_spark: SparkSession, tmp_path: Path) -> None:
    location = str(tmp_path / "schema_change_table")

    v1 = global_cache_spark.createDataFrame([(1,), (2,)], schema="id INT")
    v1.write.mode("overwrite").parquet(location)
    assert sorted(row.id for row in global_cache_spark.read.parquet(location).collect()) == [1, 2]

    v2 = global_cache_spark.createDataFrame([(10, "a"), (20, "b")], schema="id INT, label STRING")
    v2.write.mode("overwrite").parquet(location)
    df = global_cache_spark.read.parquet(location)
    assert df.columns == ["id", "label"]
    assert sorted((row.id, row.label) for row in df.collect()) == [(10, "a"), (20, "b")]


def test_global_cache_parquet_empty_overwrite(global_cache_spark: SparkSession, tmp_path: Path) -> None:
    location = str(tmp_path / "empty_overwrite_table")

    global_cache_spark.createDataFrame([(1,), (2,), (3,)], schema="id INT").write.mode("overwrite").parquet(location)
    assert _sorted_ids(global_cache_spark, location) == [1, 2, 3]

    empty = global_cache_spark.createDataFrame([], schema="id INT")
    empty.write.mode("overwrite").parquet(location)
    assert _sorted_ids(global_cache_spark, location, schema="id INT") == []


def test_global_cache_input_files_reflect_overwrite_and_append(
    global_cache_spark: SparkSession, tmp_path: Path
) -> None:
    location = str(tmp_path / "input_files_table")

    global_cache_spark.range(0, 2).coalesce(1).write.mode("overwrite").parquet(location)
    files_v1 = set(global_cache_spark.read.parquet(location).inputFiles())
    assert len(files_v1) == 1

    global_cache_spark.range(10, 12).coalesce(1).write.mode("overwrite").parquet(location)
    files_v2 = set(global_cache_spark.read.parquet(location).inputFiles())
    assert len(files_v2) == 1
    assert files_v2.isdisjoint(files_v1)

    global_cache_spark.range(20, 22).coalesce(1).write.mode("append").parquet(location)
    files_v3 = set(global_cache_spark.read.parquet(location).inputFiles())
    assert files_v2 < files_v3
    assert len(files_v3) == 2


def test_global_cache_partitioned_pruned_read_and_full_overwrite(
    global_cache_spark: SparkSession, tmp_path: Path
) -> None:
    location = str(tmp_path / "partitioned_full_overwrite")

    v1 = global_cache_spark.createDataFrame([(1, 1), (2, 1), (3, 2)], schema="id INT, p INT")
    v1.write.mode("overwrite").partitionBy("p").parquet(location)
    assert sorted(row.id for row in global_cache_spark.read.parquet(location).filter("p = 1").collect()) == [1, 2]

    v2 = global_cache_spark.createDataFrame([(10, 1), (20, 2), (30, 3)], schema="id INT, p INT")
    v2.write.mode("overwrite").partitionBy("p").parquet(location)
    assert sorted(row.id for row in global_cache_spark.read.parquet(location).filter("p = 1").collect()) == [10]
    assert sorted((row.id, int(row.p)) for row in global_cache_spark.read.parquet(location).collect()) == [
        (10, 1),
        (20, 2),
        (30, 3),
    ]


def test_global_cache_partitioned_parent_read_and_child_partition_writes(
    global_cache_spark: SparkSession, tmp_path: Path
) -> None:
    table_dir = tmp_path / "partitioned_child_writes"
    location = str(table_dir)
    part_location = str(table_dir / "p=1")

    v1 = global_cache_spark.createDataFrame([(1, 1), (2, 2)], schema="id INT, p INT")
    v1.write.mode("overwrite").partitionBy("p").parquet(location)
    assert sorted((row.id, int(row.p)) for row in global_cache_spark.read.parquet(location).collect()) == [
        (1, 1),
        (2, 2),
    ]

    # Overwrite child partition directory directly while parent listing is cached.
    global_cache_spark.createDataFrame([(10,)], schema="id INT").write.mode("overwrite").parquet(part_location)
    assert sorted((row.id, int(row.p)) for row in global_cache_spark.read.parquet(location).collect()) == [
        (2, 2),
        (10, 1),
    ]

    # Append to child partition directory while parent listing is cached.
    global_cache_spark.createDataFrame([(11,)], schema="id INT").write.mode("append").parquet(part_location)
    assert sorted((row.id, int(row.p)) for row in global_cache_spark.read.parquet(location).collect()) == [
        (2, 2),
        (10, 1),
        (11, 1),
    ]


def test_global_cache_cross_session_visibility(global_cache_sessions: _SparkSessionFactory, tmp_path: Path) -> None:
    session_a = global_cache_sessions.create()
    session_b = global_cache_sessions.create()
    location = str(tmp_path / "cross_session_table")

    session_a.range(0, 3).write.mode("overwrite").parquet(location)
    assert _sorted_ids(session_a, location) == [0, 1, 2]

    session_b.range(10, 12).write.mode("overwrite").parquet(location)
    assert _sorted_ids(session_a, location) == [10, 11]

    session_b.range(20, 22).write.mode("append").parquet(location)
    assert _sorted_ids(session_a, location) == [10, 11, 20, 21]


def test_global_cache_sql_catalog_table_dml(global_cache_spark: SparkSession, tmp_path: Path) -> None:
    table = f"listing_cache_tbl_{uuid.uuid4().hex[:8]}"
    location = str(tmp_path / table)

    try:
        (
            global_cache_spark.createDataFrame([(1,), (2,)], schema="id INT")
            .write.format("parquet")
            .mode("overwrite")
            .option("path", location)
            .saveAsTable(table)
        )
        assert sorted(row.id for row in global_cache_spark.sql(f"SELECT id FROM {table}").collect()) == [1, 2]

        global_cache_spark.sql(f"INSERT INTO {table} VALUES (3), (4)")
        assert sorted(row.id for row in global_cache_spark.sql(f"SELECT id FROM {table}").collect()) == [1, 2, 3, 4]

        global_cache_spark.sql(f"INSERT OVERWRITE {table} VALUES (10), (20)")
        assert sorted(row.id for row in global_cache_spark.sql(f"SELECT id FROM {table}").collect()) == [10, 20]
    finally:
        global_cache_spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_session_cache_overwrite_append_and_partitioned_overwrite(
    session_cache_spark: SparkSession, tmp_path: Path
) -> None:
    location = str(tmp_path / "session_table")
    session_cache_spark.range(0, 3).write.mode("overwrite").parquet(location)
    assert _sorted_ids(session_cache_spark, location) == [0, 1, 2]

    session_cache_spark.range(10, 12).write.mode("overwrite").parquet(location)
    assert _sorted_ids(session_cache_spark, location) == [10, 11]

    session_cache_spark.range(12, 14).write.mode("append").parquet(location)
    assert _sorted_ids(session_cache_spark, location) == [10, 11, 12, 13]

    part_location = str(tmp_path / "session_partitioned")
    session_cache_spark.createDataFrame([(1, 1), (2, 2)], schema="id INT, p INT").write.mode("overwrite").partitionBy(
        "p"
    ).parquet(part_location)
    assert sorted(row.id for row in session_cache_spark.read.parquet(part_location).filter("p = 1").collect()) == [1]

    session_cache_spark.createDataFrame([(10, 1), (20, 2)], schema="id INT, p INT").write.mode("overwrite").partitionBy(
        "p"
    ).parquet(part_location)
    assert sorted((row.id, int(row.p)) for row in session_cache_spark.read.parquet(part_location).collect()) == [
        (10, 1),
        (20, 2),
    ]


def test_local_cluster_global_cache_overwrite_append_and_partitioned_overwrite(
    local_cluster_global_cache_spark: SparkSession, tmp_path: Path
) -> None:
    location = str(tmp_path / "cluster_table")
    local_cluster_global_cache_spark.range(0, 4).write.mode("overwrite").parquet(location)
    assert _sorted_ids(local_cluster_global_cache_spark, location) == [0, 1, 2, 3]

    local_cluster_global_cache_spark.range(10, 13).write.mode("overwrite").parquet(location)
    assert _sorted_ids(local_cluster_global_cache_spark, location) == [10, 11, 12]

    local_cluster_global_cache_spark.range(13, 15).write.mode("append").parquet(location)
    assert _sorted_ids(local_cluster_global_cache_spark, location) == [10, 11, 12, 13, 14]

    part_location = str(tmp_path / "cluster_partitioned")
    local_cluster_global_cache_spark.createDataFrame([(1, 1), (2, 2)], schema="id INT, p INT").write.mode(
        "overwrite"
    ).partitionBy("p").parquet(part_location)
    assert sorted(
        row.id for row in local_cluster_global_cache_spark.read.parquet(part_location).filter("p = 1").collect()
    ) == [1]

    local_cluster_global_cache_spark.createDataFrame([(10, 1), (20, 2)], schema="id INT, p INT").write.mode(
        "overwrite"
    ).partitionBy("p").parquet(part_location)
    assert sorted(
        (row.id, int(row.p)) for row in local_cluster_global_cache_spark.read.parquet(part_location).collect()
    ) == [(10, 1), (20, 2)]
