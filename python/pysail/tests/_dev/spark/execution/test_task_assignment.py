# SPDX-License-Identifier: Apache-2.0

import threading
import time

import pytest
from pyspark.errors import PySparkException

from pysail.testing.spark.session import spark_connect_server, spark_session_factory

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail local-cluster mode only")


@pytest.fixture(scope="module", params=[1, 32])
def worker_task_slots(request):
    return request.param


@pytest.fixture(scope="module")
def remote(worker_task_slots):
    envs = {
        "SAIL_MODE": "local-cluster",
        "SAIL_EXECUTION__DEFAULT_PARALLELISM": "1",
        "SAIL_CLUSTER__WORKER_INITIAL_COUNT": "1",
        "SAIL_CLUSTER__WORKER_MAX_COUNT": "1",
        "SAIL_CLUSTER__WORKER_TASK_SLOTS": str(worker_task_slots),
        # An impossible region must fail well before this timeout, including retries.
        "SAIL_CLUSTER__TASK_LAUNCH_TIMEOUT_SECS": "120",
    }
    with spark_connect_server(envs=envs) as server:
        yield server.remote


@pytest.mark.timeout(30)
def test_task_region_capacity(spark, worker_task_slots):
    query = spark.range(20, numPartitions=4).repartition(4, "id")
    if worker_task_slots == 1:
        with pytest.raises(
            PySparkException,
            match=r"task region requires \d+ worker task slots, but the configured maximum is 1",
        ):
            query.collect()
        # Failure should leave the session usable for regions that fit.
        assert spark.range(20, numPartitions=1).count() == 20
    else:
        assert sorted(row.id for row in query.collect()) == list(range(20))


@pytest.mark.timeout(30)
def test_partition_regions_run_with_partial_worker_capacity(spark):
    # Only one region fits when worker_task_slots=1. The remaining partitions
    # must make progress in later scheduling snapshots.
    rows = spark.range(80, numPartitions=8).selectExpr("id", "id * 2 AS doubled").collect()
    assert sorted((row.id, row.doubled) for row in rows) == [(i, i * 2) for i in range(80)]


@pytest.mark.timeout(30)
def test_partition_regions_preserve_union_input_partition_indices(spark):
    left = spark.range(0, 40, numPartitions=4)
    right = spark.range(40, 100, numPartitions=6)
    rows = left.union(right).selectExpr("id + 1 AS value").collect()
    assert sorted(row.value for row in rows) == list(range(1, 101))


@pytest.mark.timeout(30)
def test_task_batch_failure_leaves_session_usable(spark, worker_task_slots):
    if worker_task_slots < 4:
        pytest.skip("the shuffle region needs four slots")
    query = (
        spark.range(64, numPartitions=4)
        .repartition(4, "id")
        .selectExpr("IF(id = 0, raise_error('task batch failure'), id) AS value")
    )
    # A concurrent partition can publish output before the driver observes the
    # failure. In that case the existing retry guard reports the region failure.
    with pytest.raises(
        PySparkException,
        match=r"task batch failure|a different attempt has already produced job output",
    ):
        query.collect()
    assert sorted(row.id for row in spark.range(64, numPartitions=4).collect()) == list(range(64))


@pytest.mark.timeout(60)
@pytest.mark.parametrize(
    ("slots", "max_attempts", "launch_timeout_secs"),
    [
        pytest.param(1, 1, 2, id="single-slot-no-retry"),
        pytest.param(4, 4, 1, id="multi-slot-default-retries"),
    ],
)
def test_scheduling_timeout_releases_queued_tasks_without_slot_leak(tmp_path, slots, max_attempts, launch_timeout_secs):
    envs = {
        "SAIL_MODE": "local-cluster",
        "SAIL_EXECUTION__DEFAULT_PARALLELISM": "1",
        "SAIL_CLUSTER__WORKER_INITIAL_COUNT": "1",
        "SAIL_CLUSTER__WORKER_MAX_COUNT": "1",
        "SAIL_CLUSTER__WORKER_TASK_SLOTS": str(slots),
        "SAIL_CLUSTER__TASK_LAUNCH_TIMEOUT_SECS": str(launch_timeout_secs),
        "SAIL_CLUSTER__TASK_MAX_ATTEMPTS": str(max_attempts),
    }
    started_dir = tmp_path / "started"
    started_dir.mkdir()
    release_file = tmp_path / "release"

    with spark_connect_server(envs=envs) as server, spark_session_factory(server.remote) as sessions:
        session = sessions.create()
        assert [row.id for row in session.range(1, numPartitions=1).collect()] == [0]

        def hold_slot(batches):
            for batch in batches:
                values = batch.column(0).to_pylist()
                if values:
                    (started_dir / f"p_{values[0]}").touch()
                deadline = time.time() + 30
                while not release_file.exists() and time.time() < deadline:
                    time.sleep(0.05)
                yield batch

        busy_result: dict[str, object] = {}

        def run_busy_job():
            try:
                rows = session.range(slots, numPartitions=slots).mapInArrow(hold_slot, "id long").collect()
                busy_result["rows"] = sorted(row.id for row in rows)
            except Exception as exc:  # noqa: BLE001
                busy_result["error"] = exc

        thread = threading.Thread(target=run_busy_job, daemon=True)
        thread.start()
        try:
            deadline = time.time() + 20
            while len(list(started_dir.iterdir())) < slots and time.time() < deadline:
                time.sleep(0.05)
            assert len(list(started_dir.iterdir())) == slots, f"busy job did not fill slots: {busy_result}"

            with pytest.raises(PySparkException, match="task scheduling timeout"):
                session.range(10, numPartitions=1).selectExpr("id * 2 AS v").collect()
        finally:
            release_file.touch()
            thread.join(timeout=20)

        assert busy_result.get("rows") == list(range(slots)), f"busy job failed: {busy_result}"

        # Once the busy job finishes, worker slots must be free for follow-up queries.
        rows = session.range(5, numPartitions=1).collect()
        assert [row.id for row in rows] == list(range(5))
