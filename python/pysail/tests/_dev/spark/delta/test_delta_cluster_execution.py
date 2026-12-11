# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import pytest

from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail local-cluster mode only")


@pytest.fixture(scope="module", params=["flight", "storage"])
def shuffle_backend(request):
    return request.param


@pytest.fixture(scope="module")
def cluster_remote(shuffle_backend, tmp_path_factory):
    envs = {
        "SAIL_MODE": "local-cluster",
        "SAIL_OPTIMIZER__SHARE_CTE_DEFINITIONS": "true",
    }
    if shuffle_backend == "storage":
        shuffle_path = tmp_path_factory.mktemp("delta_cluster_shuffle")
        envs.update(
            {
                "SAIL_CLUSTER__SHUFFLE_BACKEND__TYPE": "storage",
                "SAIL_CLUSTER__SHUFFLE_BACKEND__STORAGE__PATH": shuffle_path.as_uri(),
                "SAIL_CLUSTER__SHUFFLE_BACKEND__STORAGE__COMPRESSION": "lz4",
            }
        )
    with spark_connect_server(envs=envs) as server:
        yield server.remote


@pytest.fixture
def cluster_sessions(cluster_remote):
    with spark_session_factory(cluster_remote) as sessions:
        yield sessions


@pytest.fixture
def cluster_spark(cluster_sessions):
    return cluster_sessions.create()


@pytest.fixture
def observer_spark(cluster_sessions):
    # Query `system.execution.*` from a separate observer session so observation
    # queries do not register jobs inside the session under test.
    return cluster_sessions.create()


def _server_session_id(observer, target_spark) -> str:
    rows = observer.sql(
        "SELECT session_id FROM system.session.sessions WHERE client_session_id = :id",
        args={"id": target_spark.session_id},
    ).collect()
    assert len(rows) == 1
    return rows[0].session_id


def _max_job_id(spark, session_id: str) -> int:
    row = spark.sql(
        "SELECT COALESCE(MAX(CAST(job_id AS BIGINT)), -1) AS max_job FROM system.execution.jobs WHERE session_id = :id",
        args={"id": session_id},
    ).first()
    return int(row.max_job)


def _jobs_since(spark, session_id: str, prev_job_id: int):
    stages = spark.sql(
        """
        SELECT CAST(job_id AS BIGINT) AS job_id,
               CAST(stage AS BIGINT) AS stage,
               CAST(partitions AS BIGINT) AS partitions,
               placement,
               mode,
               transform(inputs, input -> CAST(input.stage AS BIGINT)) AS input_stages
        FROM system.execution.stages
        WHERE session_id = :id AND CAST(job_id AS BIGINT) > :prev
        ORDER BY job_id, stage
        """,
        args={"id": session_id, "prev": prev_job_id},
    ).collect()
    tasks = spark.sql(
        """
        SELECT CAST(job_id AS BIGINT) AS job_id,
               CAST(stage AS BIGINT) AS stage,
               CAST(partition AS BIGINT) AS partition,
               status,
               created_at,
               stopped_at
        FROM system.execution.tasks
        WHERE session_id = :id AND CAST(job_id AS BIGINT) > :prev
        ORDER BY job_id, stage, partition
        """,
        args={"id": session_id, "prev": prev_job_id},
    ).collect()
    return stages, tasks


def test_single_partition_delta_and_iceberg_writes_separate_worker_and_driver_stages(
    cluster_spark, observer_spark, shuffle_backend, tmp_path
):
    """Single-partition Delta and Iceberg writes execute writers on workers and
    commits on the driver without double-shuffling existing 1-partition exchanges."""
    spark = cluster_spark
    session_id = _server_session_id(observer_spark, spark)

    delta_loc = escape_sql_string_literal((tmp_path / "delta_1p").as_uri())
    spark.sql(f"CREATE TABLE delta_1p (id BIGINT) USING delta LOCATION '{delta_loc}'")
    try:
        before_delta = _max_job_id(observer_spark, session_id)
        spark.sql("INSERT INTO delta_1p VALUES (42)")
        stages, tasks = _jobs_since(observer_spark, session_id, before_delta)
        write_job = max(s.job_id for s in stages)
        job_stages = [s for s in stages if s.job_id == write_job]
        placements = [s.placement for s in job_stages]
        assert "Worker" in placements, job_stages
        assert placements[-1] == "Driver", job_stages
        if shuffle_backend == "flight":
            assert placements == ["Worker", "Driver"], job_stages
        assert all(t.status == "SUCCEEDED" for t in tasks if t.job_id == write_job)

        # Verify coalesce(1) and repartition(1) separate worker writer and driver commit
        # without adding any redundant extra shuffle stage.
        for op_sql in [
            "INSERT INTO delta_1p SELECT /*+ COALESCE(1) */ id FROM range(0, 8, 1, 4)",
            "INSERT INTO delta_1p SELECT /*+ REPARTITION(1) */ id + 100 FROM range(0, 8, 1, 4)",
        ]:
            before_op = _max_job_id(observer_spark, session_id)
            spark.sql(op_sql)
            op_stages, op_tasks = _jobs_since(observer_spark, session_id, before_op)
            op_job = max(s.job_id for s in op_stages)
            op_job_stages = [s for s in op_stages if s.job_id == op_job]
            op_placements = [s.placement for s in op_job_stages]
            assert "Worker" in op_placements, op_job_stages
            assert op_placements[-1] == "Driver", op_job_stages
            if shuffle_backend == "flight":
                assert op_placements == ["Worker", "Worker", "Driver"], op_job_stages
            assert all(t.status == "SUCCEEDED" for t in op_tasks if t.job_id == op_job)

        rows = [r.id for r in spark.sql("SELECT id FROM delta_1p ORDER BY id").collect()]
        assert rows == [0, 1, 2, 3, 4, 5, 6, 7, 42, 100, 101, 102, 103, 104, 105, 106, 107]
    finally:
        spark.sql("DROP TABLE IF EXISTS delta_1p")

    iceberg_loc = escape_sql_string_literal((tmp_path / "iceberg_1p").as_uri())
    spark.sql(f"CREATE TABLE iceberg_1p (id BIGINT) USING iceberg LOCATION '{iceberg_loc}'")
    try:
        before_iceberg = _max_job_id(observer_spark, session_id)
        spark.sql("INSERT INTO iceberg_1p VALUES (7)")
        stages, tasks = _jobs_since(observer_spark, session_id, before_iceberg)
        write_job = max(s.job_id for s in stages)
        job_stages = [s for s in stages if s.job_id == write_job]
        placements = [s.placement for s in job_stages]
        assert "Worker" in placements, job_stages
        assert placements[-1] == "Driver", job_stages
        if shuffle_backend == "flight":
            assert placements == ["Worker", "Driver"], job_stages
        assert all(t.status == "SUCCEEDED" for t in tasks if t.job_id == write_job)
        assert spark.sql("SELECT id FROM iceberg_1p").collect() == [(7,)]
    finally:
        spark.sql("DROP TABLE IF EXISTS iceberg_1p")
