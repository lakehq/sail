# SPDX-License-Identifier: Apache-2.0

import time

import pytest
from pyspark.sql import Row
from pyspark.sql.functions import udf
from pyspark.sql.types import LongType

from pysail.testing.spark.session import spark_connect_server, spark_session_factory

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail local-cluster mode only")


@pytest.fixture(scope="module")
def remote():
    envs = {
        "SAIL_MODE": "local-cluster",
        "SAIL_EXECUTION__DEFAULT_PARALLELISM": "1",
        "SAIL_CLUSTER__WORKER_INITIAL_COUNT": "1",
        "SAIL_CLUSTER__WORKER_MAX_COUNT": "4",
        "SAIL_CLUSTER__WORKER_TASK_SLOTS": "4",
        "SAIL_CLUSTER__WORKER_MAX_IDLE_TIME_SECS": "3",
        "SAIL_CLUSTER__WORKER_HEARTBEAT_INTERVAL_SECS": "1",
        "SAIL_CLUSTER__WORKER_HEARTBEAT_TIMEOUT_SECS": "10",
    }
    with spark_connect_server(envs=envs) as server:
        yield server.remote


def _list_workers(observer, session_id):
    rows = observer.sql(
        f"SELECT CAST(worker_id AS BIGINT) AS worker_id, status "  # noqa: S608
        f"FROM system.cluster.workers WHERE session_id = '{session_id}' "
        f"ORDER BY worker_id"
    ).collect()
    return [(r.worker_id, r.status) for r in rows]


@pytest.mark.timeout(60)
def test_worker_reused_after_long_task_and_stopped_after_idle_timeout(remote):
    with spark_session_factory(remote) as sessions:
        observer = sessions.create()
        existing_sessions = {
            r.session_id for r in observer.sql("SELECT DISTINCT session_id FROM system.cluster.workers").collect()
        }

        spark = sessions.create()

        @udf(LongType())
        def slow_udf(x):
            time.sleep(3.5)
            return x

        assert spark.range(4, numPartitions=2).repartition(2, "id").count() == 4
        new_sessions = {
            r.session_id for r in observer.sql("SELECT DISTINCT session_id FROM system.cluster.workers").collect()
        } - existing_sessions
        assert len(new_sessions) == 1
        session_id = next(iter(new_sessions))
        assert _list_workers(observer, session_id) == [(1, "RUNNING")]

        # A worker task lasting longer than worker_max_idle_time_secs must still get a full
        # idle window once its local streams are released on job cleanup.
        result = spark.range(1, numPartitions=1).repartition(1).select(slow_udf("id").alias("id")).collect()
        assert result == [Row(id=0)]

        time.sleep(0.2)
        assert spark.range(4, numPartitions=2).repartition(2, "id").count() == 4
        assert _list_workers(observer, session_id) == [(1, "RUNNING")]

        # Once truly idle for worker_max_idle_time_secs, the worker still shuts down cleanly.
        deadline = time.monotonic() + 8.0
        workers = []
        while time.monotonic() < deadline:
            workers = _list_workers(observer, session_id)
            if workers == [(1, "COMPLETED")]:
                break
            time.sleep(0.5)

        assert workers == [(1, "COMPLETED")]
