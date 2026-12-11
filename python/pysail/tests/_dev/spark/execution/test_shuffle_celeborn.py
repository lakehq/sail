# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import json
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING
from urllib.request import urlopen

import pyspark.sql.functions as F  # noqa: N812
import pytest
from pyspark.errors import PySparkException
from pyspark.sql.types import LongType, Row

from pysail.testing._dev.containers.celeborn import CelebornFrame, CelebornMessageType
from pysail.testing._dev.utils.proxy import (
    ConnectionClosed,
    ConnectionOpened,
    Discard,
    FrameReceived,
    FrameRule,
    ReplaceMany,
)
from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.common import shares_deterministic_ctes
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.execution.cluster_write_utils import (
    LAKEHOUSE_FORMATS,
    NON_LAKEHOUSE_FORMATS,
    assert_causal_stage_ordering,
    assert_failed_precondition_gated_stages,
    ctas_stage_preconditions,
    ctas_write_topology,
    max_job_id,
    parse_distributed_plan,
    read_ids,
    server_session_id,
    single_stage_write_topology,
    stages_and_tasks_since,
    verify_write_execution,
)

if TYPE_CHECKING:
    from collections.abc import Generator

    from pyspark.sql import SparkSession

    from pysail.testing._dev.containers.celeborn import MasterService, WorkerService
    from pysail.testing._dev.utils.proxy import EndpointProxy

pytestmark = [
    pytest.mark.integration,
    pytest.mark.spark(skip_if_jvm=True, reason="Sail local-cluster mode only"),
]


@pytest.fixture(scope="module")
def remote(
    celeborn_master: MasterService,
    celeborn_workers: dict[str, WorkerService],
) -> Generator[str, None, None]:
    """Run Spark Connect with a Celeborn shuffle backend."""
    with spark_connect_server(envs=_celeborn_envs(celeborn_master, celeborn_workers)) as server:
        yield server.remote


@pytest.fixture(scope="module")
def observer_spark(remote: str) -> Generator[SparkSession, None, None]:
    # Query `system.execution.*` from a separate observer session so observation
    # queries do not register jobs inside the session under test.
    with spark_session_factory(remote) as sessions:
        yield sessions.create()


@pytest.fixture(scope="module")
def session_id(observer_spark: SparkSession, spark: SparkSession) -> str:
    return server_session_id(observer_spark, spark)


def _celeborn_envs(
    master: MasterService,
    workers: dict[str, WorkerService],
    fetch_proxies: dict[str, EndpointProxy] | None = None,
) -> dict[str, str]:
    endpoint_overrides = "[{}]".format(
        ", ".join(
            f'{{ internal = "{hostname}:{port}", external = "{host}:{mapped_port}" }}'
            for hostname, worker in workers.items()
            for port, host, mapped_port in [
                (12000, worker.host, worker.rpc_port),
                (12001, worker.host, worker.push_port),
                (
                    12002,
                    fetch_proxies[hostname].host if fetch_proxies else worker.host,
                    fetch_proxies[hostname].port if fetch_proxies else worker.fetch_port,
                ),
                (12003, worker.host, worker.replicate_port),
            ]
        )
    )
    return {
        "SAIL_MODE": "local-cluster",
        "SAIL_CLUSTER__SHUFFLE_BACKEND__TYPE": "celeborn",
        "SAIL_CLUSTER__SHUFFLE_BACKEND__CELEBORN__MASTER_ENDPOINTS": f'["{master.host}:{master.port}"]',
        "SAIL_CLUSTER__SHUFFLE_BACKEND__CELEBORN__ENDPOINT_OVERRIDES": endpoint_overrides,
    }


def test_cancelled_chunk_fetch_does_not_leave_its_reply(
    celeborn_master: MasterService,
    celeborn_workers: dict[str, WorkerService],
    celeborn_fetch_proxies: dict[str, EndpointProxy],
) -> None:
    held: list[FrameReceived[CelebornFrame]] = []
    received = threading.Event()

    def hold_chunk(event: FrameReceived[CelebornFrame]) -> Discard:
        held.append(event)
        received.set()
        return Discard()

    def is_later_reply(event: FrameReceived[CelebornFrame]) -> bool:
        return (
            received.is_set()
            and event.direction == "server_to_client"
            and event.frame.message_type == CelebornMessageType.RPC_RESPONSE
            and event.attributes["endpoint"] == held[0].attributes["endpoint"]
            and event.connection_id == held[0].connection_id
        )

    hold = FrameRule(
        frame_type=CelebornFrame,
        condition=lambda event: (
            event.direction == "server_to_client"
            and event.frame.message_type == CelebornMessageType.CHUNK_FETCH_SUCCESS
        ),
        action=hold_chunk,
    )
    # Deliver the withheld chunk before the next RPC reply only if the abandoned
    # socket is reused. This avoids depending on a fixed network delay.
    replay = FrameRule(
        frame_type=CelebornFrame,
        condition=is_later_reply,
        action=lambda event: ReplaceMany((held[0].frame, event.frame)),
    )
    for proxy in celeborn_fetch_proxies.values():
        proxy.rules.add(hold)
        proxy.rules.add(replay)

    envs = _celeborn_envs(celeborn_master, celeborn_workers, celeborn_fetch_proxies)
    envs.update(
        {
            "SAIL_CLUSTER__WORKER_INITIAL_COUNT": "1",
            "SAIL_CLUSTER__WORKER_MAX_COUNT": "1",
            "SAIL_CLUSTER__TASK_MAX_ATTEMPTS": "1",
        }
    )
    with spark_connect_server(envs=envs) as server, spark_session_factory(server.remote) as sessions:
        spark = sessions.create()

        def collect():
            return spark.range(100, numPartitions=2).repartition(2).collect()

        with ThreadPoolExecutor(max_workers=1) as executor:
            result = executor.submit(collect)
            try:
                assert received.wait(timeout=10), "the query never fetched a chunk"
                assert spark.interruptAll()
                assert result.exception(timeout=10) is not None
                rows = executor.submit(collect).result(timeout=10)
                assert sorted(row.id for row in rows) == list(range(100))
            finally:
                spark.interruptAll()

        abandoned = held[0]
        proxy = next(
            proxy for proxy in celeborn_fetch_proxies.values() if proxy.name == abandoned.attributes["endpoint"]
        )
        deadline = time.monotonic() + 5
        while (closed := proxy.events.count(ConnectionClosed, connection_id=abandoned.connection_id)) == 0:
            if time.monotonic() >= deadline:
                break
            time.sleep(0.05)
        assert closed == 1, "the proxy did not record closure of the abandoned fetch connection"
        # The canceled fetch and its replacement.
        assert proxy.events.count(ConnectionOpened) == 2


def _server_session_id(spark: SparkSession) -> str:
    rows = spark.sql(
        "select session_id from system.session.sessions where client_session_id = :id",
        args={"id": spark.session_id},
    ).collect()
    assert len(rows) == 1
    return rows[0].session_id


def _master_shuffle_ids(master: MasterService) -> list[str]:
    with urlopen(f"http://{master.host}:{master.http_port}/api/v1/shuffles", timeout=5) as response:
        return json.load(response)["shuffleIds"]


def _application_shuffle_ids(master: MasterService, session_id: str) -> list[str]:
    prefix = f"sail-session-{session_id}-"
    return [shuffle_id for shuffle_id in _master_shuffle_ids(master) if shuffle_id.startswith(prefix)]


def test_repartition_collect_with_celeborn_shuffle(remote):
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        rows = (
            spark.createDataFrame([Row(id=i, group=i % 3) for i in range(30)])
            .repartition(6, "group")
            .groupBy("group")
            .count()
            .orderBy("group")
            .collect()
        )

    assert rows == [
        Row(group=0, count=10),
        Row(group=1, count=10),
        Row(group=2, count=10),
    ]


def test_range_repartition_with_celeborn_shuffle(spark):
    # The range shuffle routes rows by a channel column that it does not write.
    df = (
        spark.range(0, 24, 1, 4)
        .withColumn("v", F.concat(F.lit("v"), F.col("id").cast("string")))
        .repartitionByRange(3, "id")
        .select("id", "v", F.spark_partition_id().alias("pid"))
    )
    assert sorted((row.id, row.v, row.pid) for row in df.collect()) == [(i, f"v{i}", i // 8) for i in range(24)]


@pytest.mark.spark(cross_version=True)
def test_consumed_celeborn_shuffle_data_is_removed(spark, celeborn_master: MasterService):
    @F.udf("long")
    def identity(value):
        time.sleep(2)
        return value

    session_id = _server_session_id(spark)
    assert _application_shuffle_ids(celeborn_master, session_id) == []

    with ThreadPoolExecutor(max_workers=1) as executor:
        # Sum needs the range values even when its row count is known exactly.
        result = executor.submit(
            lambda: (
                spark.range(2)
                .repartition(2)
                .groupBy()
                .agg(F.sum("id").alias("total"))
                .select(identity("total").alias("total"))
                .collect()
            )
        )
        deadline = time.monotonic() + 2
        while not (shuffle_ids := _application_shuffle_ids(celeborn_master, session_id)):
            if result.done() or time.monotonic() >= deadline:
                break
            time.sleep(0.05)

        assert shuffle_ids, "the shuffle was never registered with the Celeborn master"
        assert result.result() == [Row(total=1)]

    deadline = time.monotonic() + 5
    while shuffle_ids := _application_shuffle_ids(celeborn_master, session_id):
        if time.monotonic() >= deadline:
            break
        time.sleep(0.05)

    assert shuffle_ids == [], "the Celeborn shuffle was not removed after the query completed"


_SHARED_CTE = "c AS (SELECT id % 7 AS k, count(*) AS n FROM range(1000) GROUP BY 1)"


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        (f"WITH {_SHARED_CTE} SELECT count(*), sum(a.n + b.n) FROM c a JOIN c b ON a.k = b.k", [(7, 2000)]),  # noqa: S608
        (f"WITH {_SHARED_CTE} SELECT count(*), sum(n) FROM (SELECT * FROM c UNION ALL SELECT * FROM c)", [(14, 2000)]),  # noqa: S608
        (
            f"WITH {_SHARED_CTE} SELECT count(*) FROM (SELECT id FROM range(10) WHERE id < 0) e "  # noqa: S608
            "JOIN c a ON e.id = a.k JOIN c b ON a.k = b.k",
            [(0,)],
        ),
        (f"WITH {_SHARED_CTE} SELECT a.k FROM c a JOIN c b ON a.k = b.k ORDER BY 1 LIMIT 3", [(0,), (1,), (2,)]),  # noqa: S608
        # The output of the shared CTE is empty in most partitions.
        (
            "WITH c AS (SELECT id % 2 AS k, count(*) AS n FROM range(100) GROUP BY 1) "
            "SELECT count(*), sum(a.n + b.n) FROM c a JOIN c b ON a.k = b.k",
            [(2, 200)],
        ),
        # The output of the shared CTE is empty in every partition.
        (
            "WITH a AS (SELECT sum(id) AS q FROM range(0, 12, 1, 3) HAVING sum(id) < 0) "
            "SELECT count(*) FROM a x JOIN a y ON x.q = y.q",
            [(0,)],
        ),
        (
            "WITH a AS (SELECT max(id) AS p, count(*) AS q FROM range(0, 12, 1, 3)) "
            "SELECT x.q FROM (SELECT * FROM a WHERE p IN (1, 2)) x JOIN (SELECT * FROM a WHERE p IN (1, 2)) y "
            "ON x.q = y.q",
            [],
        ),
    ],
)
def test_shared_cte_with_celeborn_shuffle(spark, query, expected):
    assert [tuple(row) for row in spark.sql(query).collect()] == expected
    assert ("SharedCteExec" in spark.sql(f"EXPLAIN {query}").collect()[0][0]) == shares_deterministic_ctes(
        {"SAIL_MODE": "local-cluster"}
    )


def test_shared_cte_error_with_celeborn_shuffle(spark):
    cte = "c AS (SELECT id % 7 AS k, max(100 DIV (id - 3)) AS q FROM range(1000) GROUP BY 1)"
    query = f"WITH {cte} SELECT sum(a.q + b.q) FROM c a JOIN c b ON a.k = b.k"  # noqa: S608
    with pytest.raises(PySparkException, match=r"(?i)divi"):
        spark.sql(query).collect()


def test_celeborn_shuffle_is_usable_after_a_shared_cte_without_output(spark):
    query = (
        "WITH a AS (SELECT sum(id) AS q FROM range(0, 12, 1, 3) HAVING sum(id) < 0) "
        "SELECT count(*) FROM a x JOIN a y ON x.q = y.q"
    )
    for _ in range(2):
        assert [tuple(row) for row in spark.sql(query).collect()] == [(0,)]
        query_with_output = f"WITH {_SHARED_CTE} SELECT count(*), sum(a.n + b.n) FROM c a JOIN c b ON a.k = b.k"  # noqa: S608
        assert [tuple(row) for row in spark.sql(query_with_output).collect()] == [(7, 2000)]


def test_zero_tail_does_not_run_shuffle_producers(spark):
    df = (
        spark.range(0, 10, 1, 4)
        .selectExpr("id", "raise_error(concat('tail input evaluated: ', cast(id as string))) AS value")
        .repartition(3)
    )
    assert df.tail(0) == []
    with pytest.raises(PySparkException, match="tail input evaluated"):
        df.tail(1)


def test_sorted_tail_with_shuffle(spark):
    df = spark.range(0, 100, 1, 4).repartition(3).orderBy("id", ascending=False)
    assert [row.id for row in df.tail(7)] == list(range(6, -1, -1))
    assert [row.id for row in df.tail(101)] == list(range(99, -1, -1))
    projected = df.selectExpr("concat('row-', cast(id as string)) AS payload")
    assert [row.payload for row in projected.tail(7)] == [f"row-{i}" for i in range(6, -1, -1)]
    assert [row.payload for row in projected.tail(101)] == [f"row-{i}" for i in range(99, -1, -1)]


@LAKEHOUSE_FORMATS
def test_celeborn_lakehouse_writes_separate_worker_and_driver_stages(
    spark, observer_spark, session_id, tmp_path, table_format, writer_op, commit_op
):
    table = f"celeborn_{table_format}_writes"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING {table_format} LOCATION '{loc}'")
    try:
        for sql in [
            f"INSERT INTO {table} VALUES (42)",  # noqa: S608
            f"INSERT INTO {table} SELECT CAST(1 AS BIGINT) AS id WHERE false",
        ]:
            verify_write_execution(
                spark,
                observer_spark,
                session_id,
                sql,
                writer_op=writer_op,
                commit_op=commit_op,
                expected_stages=single_stage_write_topology("celeborn", 1),
            )

        verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"INSERT INTO {table} SELECT id FROM range(0, 8, 1, 4)",  # noqa: S608
            writer_op=writer_op,
            commit_op=commit_op,
            expected_stages=single_stage_write_topology("celeborn", 4),
        )
        assert read_ids(spark, table) == [0, 1, 2, 3, 4, 5, 6, 7, 42]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@LAKEHOUSE_FORMATS
def test_celeborn_single_partition_lakehouse_ctas(
    spark, observer_spark, session_id, tmp_path, table_format, writer_op, commit_op
):
    table = f"celeborn_{table_format}_ctas"
    conflict_view = f"celeborn_{table_format}_ctas_conflict_view"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    bad_dir = tmp_path / f"{table}_bad"
    bad_loc = escape_sql_string_literal(bad_dir.as_uri())
    marker_file = tmp_path / f"{table}_marker"
    udf_name = f"celeborn_marker_{table_format}_{uuid.uuid4().hex[:8]}"

    def mark(val: int) -> int:
        marker_file.write_text(str(val))
        return val

    spark.udf.register(udf_name, F.udf(mark, LongType()))
    spark.sql(f"CREATE VIEW {conflict_view} AS SELECT 1 AS id")
    try:
        planned = verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"CREATE TABLE {table} USING {table_format} LOCATION '{loc}' AS SELECT 1 AS id",
            writer_op=writer_op,
            commit_op=commit_op,
            expected_stages=ctas_write_topology("celeborn"),
            expected_preconditions=ctas_stage_preconditions("celeborn"),
        )
        assert "CatalogCommandExec" in planned[0].body
        assert planned[0].preconditions == []
        assert planned[1].preconditions == [0]
        assert planned[2].preconditions == [0]
        assert "BarrierExec" in planned[-1].body
        assert read_ids(spark, table) == [1]

        fail_sql = (
            f"CREATE TABLE {conflict_view} USING {table_format} LOCATION '{bad_loc}' "  # noqa: S608
            f"AS SELECT {udf_name}(id) AS id, 100 DIV id AS bad FROM range(0, 4, 1, 2)"
        )
        fail_planned = parse_distributed_plan(spark.sql(f"EXPLAIN CODEGEN {fail_sql}").first().plan)
        before_fail = max_job_id(observer_spark, session_id)
        with pytest.raises(PySparkException, match=r"(?i)already exists") as exc_info:
            spark.sql(fail_sql)
        lowered = str(exc_info.value).lower()
        assert "divide" not in lowered, exc_info.value
        assert "by zero" not in lowered, exc_info.value
        assert_failed_precondition_gated_stages(
            observer_spark,
            session_id,
            before_fail,
            precondition_stage_ids=0,
            gated_stages=[s.stage_id for s in fail_planned if s.stage_id != 0],
        )
        assert not marker_file.exists()
        assert not bad_dir.exists() or not any(bad_dir.rglob("*"))
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {conflict_view}")
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_celeborn_delta_add_constraint_worker_precondition_gates_driver_alter(
    spark, observer_spark, session_id, tmp_path
):
    table = "celeborn_delta_add_constraint_barrier"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    alter_sql = f"ALTER TABLE {table} ADD CONSTRAINT positive_id CHECK (id > 0)"

    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING delta LOCATION '{loc}'")
    try:
        spark.sql(f"INSERT INTO {table} SELECT id - 1 FROM range(0, 4, 1, 4)")  # noqa: S608

        explain = spark.sql(f"EXPLAIN CODEGEN {alter_sql}").first().plan
        planned = parse_distributed_plan(explain)
        driver_stage = planned[-1]
        assert driver_stage.placement == "Driver", explain
        assert "CatalogCommandExec" in driver_stage.body, explain
        assert len(driver_stage.preconditions) == 1, explain
        pre_stage_id = driver_stage.preconditions[0]
        pre_stage = planned[pre_stage_id]
        assert pre_stage.placement == "Worker", explain
        assert pre_stage.mode == "Blocking", explain

        precondition_stages = [s.stage_id for s in planned if not s.preconditions]
        assert pre_stage_id in precondition_stages, explain
        assert [s.stage_id for s in planned if s.preconditions] == [driver_stage.stage_id], explain

        before_fail = max_job_id(observer_spark, session_id)
        with pytest.raises(PySparkException, match="DELTA_NEW_CHECK_CONSTRAINT_VIOLATION"):
            spark.sql(alter_sql)
        assert_failed_precondition_gated_stages(
            observer_spark,
            session_id,
            before_fail,
            precondition_stage_ids=precondition_stages,
            gated_stages=[driver_stage.stage_id],
        )

        spark.sql(f"INSERT OVERWRITE {table} SELECT id + 1 FROM range(0, 4, 1, 4)")  # noqa: S608
        before_ok = max_job_id(observer_spark, session_id)
        spark.sql(alter_sql)
        _stages, ok_tasks = stages_and_tasks_since(observer_spark, session_id, before_ok)
        alter_job = max(t.job_id for t in ok_tasks)
        job_tasks = [t for t in ok_tasks if t.job_id == alter_job]
        assert all(t.status == "SUCCEEDED" for t in job_tasks), job_tasks
        assert_causal_stage_ordering(job_tasks, {driver_stage.stage_id: [pre_stage_id]})

        with pytest.raises(PySparkException, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
            spark.sql(f"INSERT INTO {table} VALUES (0)")  # noqa: S608
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_celeborn_iceberg_metadata_only_commits_stay_on_driver(spark, observer_spark, session_id, tmp_path):
    table = "celeborn_iceberg_metadata_driver_commits"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING iceberg LOCATION '{loc}'")
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1), (2)")  # noqa: S608

        verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"DELETE FROM {table} WHERE false",  # noqa: S608
            writer_op="IcebergWriterExec",
            commit_op="IcebergCommitExec",
            expected_stages=[("Driver", "Pipelined", 1, [])],
            expect_writer=False,
        )
        assert read_ids(spark, table) == [1, 2]

        verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"TRUNCATE TABLE {table}",
            writer_op="IcebergWriterExec",
            commit_op="IcebergCommitExec",
            expected_stages=[
                ("Driver", "Pipelined", 1, []),
                ("Worker", "Pipelined", 1, [0]),
            ],
            expected_preconditions=[[], [0]],
            expect_writer=False,
            commit_stage_index=0,
        )
        assert read_ids(spark, table) == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@NON_LAKEHOUSE_FORMATS
def test_celeborn_single_partition_non_lakehouse_writes_separate_worker_and_driver_stages(
    spark, observer_spark, session_id, tmp_path, case
):
    table = f"celeborn_{case.table_format}_single_partition_writes"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    spark.sql(
        f"CREATE TABLE {table} ({case.schema_ddl}) USING {case.table_format} {case.partition_clause} LOCATION '{loc}'"
    )
    try:
        for insert_sql in [case.insert_row_sql, case.insert_empty_sql]:
            verify_write_execution(
                spark,
                observer_spark,
                session_id,
                f"INSERT INTO {table} {insert_sql}",
                writer_op=case.writer_op,
                commit_op=case.commit_op,
                expected_stages=single_stage_write_topology("celeborn", 1),
            )
        assert read_ids(spark, table) == [42]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
