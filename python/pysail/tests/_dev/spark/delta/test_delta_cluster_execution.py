# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from datetime import datetime, timezone

import pyarrow as pa
import pyspark.sql.functions as F  # noqa: N812
import pytest
from pyspark.errors import PySparkException

from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.common import write_arrow_file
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


def test_stage_barrier_orders_preconditions_before_dependent_stages(cluster_spark, observer_spark, tmp_path):
    """Precondition stages complete strictly before dependent stages start, and a
    failed precondition prevents dependent worker stages from being scheduled."""
    spark = cluster_spark
    session_id = _server_session_id(observer_spark, spark)

    ctas_loc = escape_sql_string_literal((tmp_path / "barrier_ctas").as_uri())
    try:
        before_ok = _max_job_id(observer_spark, session_id)
        spark.sql(
            f"""
            CREATE TABLE barrier_ctas USING parquet LOCATION '{ctas_loc}' AS
            WITH shared AS (
                SELECT id % 5 AS k, COUNT(*) AS n
                FROM range(0, 500, 1, 4)
                GROUP BY id % 5
            )
            SELECT a.k, a.n + b.n AS total
            FROM shared a
            JOIN shared b ON a.k = b.k
            """  # noqa: S608
        )
        stages, tasks = _jobs_since(observer_spark, session_id, before_ok)
        ctas_job = max(
            s.job_id for s in stages if any(st.placement == "Driver" for st in stages if st.job_id == s.job_id)
        )
        job_stages = {s.stage: s for s in stages if s.job_id == ctas_job}
        job_tasks = [t for t in tasks if t.job_id == ctas_job]

        # Stage 0 is the Driver CatalogCommandExec precondition; final stage is Driver commit;
        # intermediate stages are dependent Worker stages.
        driver_pre_stages = [
            s.stage for s in job_stages.values() if s.placement == "Driver" and s.stage < max(job_stages)
        ]
        worker_dep_stages = [s.stage for s in job_stages.values() if s.placement == "Worker"]
        assert driver_pre_stages, job_stages
        assert worker_dep_stages, job_stages

        pre_stopped = max(t.stopped_at for t in job_tasks if t.stage in driver_pre_stages)
        dep_created = min(t.created_at for t in job_tasks if t.stage in worker_dep_stages)
        assert pre_stopped <= dep_created, (pre_stopped, dep_created, job_tasks)
        assert spark.sql("SELECT COUNT(*), SUM(total) FROM barrier_ctas").collect() == [(5, 1000)]

        # Creating a CTAS table inside a non-existent schema passes plan resolution and fails
        # at runtime inside the Driver CatalogCommandExec precondition stage; StageBarrier
        # must keep all dependent Worker stages unscheduled and write zero output files.
        fail_dir = tmp_path / "barrier_ctas_missing_ns"
        fail_loc = escape_sql_string_literal(fail_dir.as_uri())
        before_fail = _max_job_id(observer_spark, session_id)
        with pytest.raises(PySparkException):
            spark.sql(
                f"""
                CREATE TABLE missing_barrier_schema.barrier_ctas
                USING parquet LOCATION '{fail_loc}' AS
                SELECT id % 17 AS k, COUNT(*) AS v
                FROM range(0, 200, 1, 4)
                GROUP BY id % 17
                """  # noqa: S608
            )
        fail_stages, fail_tasks = _jobs_since(observer_spark, session_id, before_fail)
        assert fail_stages
        failed_job = max(s.job_id for s in fail_stages)
        failed_worker_stages = {s.stage for s in fail_stages if s.job_id == failed_job and s.placement == "Worker"}
        assert failed_worker_stages, fail_stages
        scheduled_worker_tasks = [t for t in fail_tasks if t.job_id == failed_job and t.stage in failed_worker_stages]
        assert scheduled_worker_tasks == []
        assert not fail_dir.exists() or list(fail_dir.iterdir()) == []

        # Also verify a failing precondition on a `USING delta` CTAS keeps dependent Worker
        # stages unscheduled and creates neither data files nor `_delta_log`.
        fail_delta_dir = tmp_path / "barrier_delta_ctas_missing_ns"
        fail_delta_loc = escape_sql_string_literal(fail_delta_dir.as_uri())
        before_delta_fail = _max_job_id(observer_spark, session_id)
        with pytest.raises(PySparkException, match=r"(?i)(missing_barrier_schema|schema|database|not found)"):
            spark.sql(
                f"""
                CREATE TABLE missing_barrier_schema.barrier_delta_ctas
                USING delta LOCATION '{fail_delta_loc}' AS
                SELECT id % 13 AS k, COUNT(*) AS v
                FROM range(0, 200, 1, 4)
                GROUP BY id % 13
                """  # noqa: S608
            )
        delta_fail_stages, delta_fail_tasks = _jobs_since(observer_spark, session_id, before_delta_fail)
        if delta_fail_stages:
            failed_delta_job = max(s.job_id for s in delta_fail_stages)
            failed_delta_workers = {
                s.stage for s in delta_fail_stages if s.job_id == failed_delta_job and s.placement == "Worker"
            }
            scheduled_delta_tasks = [
                t for t in delta_fail_tasks if t.job_id == failed_delta_job and t.stage in failed_delta_workers
            ]
            assert scheduled_delta_tasks == []
        assert not fail_delta_dir.exists() or list(fail_delta_dir.iterdir()) == []
    finally:
        spark.sql("DROP TABLE IF EXISTS barrier_ctas")


def test_stage_barrier_delta_constraints_truncate_and_shared_cte_siblings(cluster_spark, tmp_path):
    """Delta ADD CONSTRAINT validation barrier, TRUNCATE barrier, and
    shared CTEs consumed across sibling branches execute cleanly in local-cluster."""
    spark = cluster_spark
    loc = escape_sql_string_literal((tmp_path / "delta_barrier_ops").as_uri())
    spark.sql(f"CREATE TABLE delta_barrier_ops (id BIGINT, v BIGINT) USING delta LOCATION '{loc}'")
    try:
        spark.sql(
            """
            INSERT INTO delta_barrier_ops
            WITH c AS (SELECT id, id * 10 AS v FROM range(1, 21, 1, 4))
            SELECT a.id, a.v + b.v
            FROM c a
            JOIN c b ON a.id = b.id
            """
        )
        # Sibling consumers reading a shared CTE alongside the Delta table.
        res = spark.sql(
            """
            WITH shared_t AS (
                SELECT id % 4 AS g, SUM(v) AS sv
                FROM delta_barrier_ops
                GROUP BY id % 4
            )
            SELECT COUNT(*), SUM(x.sv + y.sv)
            FROM shared_t x
            JOIN shared_t y ON x.g = y.g
            """
        ).collect()
        assert res == [(4, 8400)]

        # Valid ADD CONSTRAINT runs multi-partition scan precondition before driver DeltaCommitExec.
        spark.sql("ALTER TABLE delta_barrier_ops ADD CONSTRAINT positive_v CHECK (v > 0)")
        with pytest.raises(PySparkException):
            spark.sql("ALTER TABLE delta_barrier_ops ADD CONSTRAINT impossible_v CHECK (v < 0)")

        # Constraint impossible_v must NOT have been committed when validation failed.
        spark.sql("INSERT INTO delta_barrier_ops VALUES (21, 100)")
        assert spark.sql("SELECT COUNT(*) FROM delta_barrier_ops").collect() == [(21,)]

        spark.sql("TRUNCATE TABLE delta_barrier_ops")
        assert spark.sql("SELECT COUNT(*) FROM delta_barrier_ops").collect() == [(0,)]
    finally:
        spark.sql("DROP TABLE IF EXISTS delta_barrier_ops")


def test_distributed_write_container_align_udf_replace_where_and_arrow_containers(cluster_spark, tmp_path):
    """WriteContainerAlignUdf serializes over execution plan protobuf to cluster workers
    for evolved replaceWhere writes and nested Arrow container alignment."""
    spark = cluster_spark
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
    loc = tmp_path / "delta_cluster_align"
    loc_sql = escape_sql_string_literal(loc.as_uri())
    spark.sql(
        f"""
        CREATE TABLE delta_cluster_align (
            p INT,
            info STRUCT<a: INT NOT NULL, ts_ntz: TIMESTAMP_NTZ>,
            tags ARRAY<STRING>,
            attrs MAP<STRING, INT>
        )
        USING delta
        PARTITIONED BY (p)
        LOCATION '{loc_sql}'
        TBLPROPERTIES ('delta.enableTypeWidening' = 'true')
        """
    )
    try:
        spark.sql(
            """
            INSERT INTO delta_cluster_align VALUES
                (1, named_struct('a', 10, 'ts_ntz', TIMESTAMP_NTZ '2025-03-01 08:00:00'), array('x'), map('k', 1)),
                (2, named_struct('a', 20, 'ts_ntz', TIMESTAMP_NTZ '2025-03-01 09:00:00'), array('y'), map('k', 2))
            """
        )

        # 1) Evolve nested struct field (`extra`) and widen `a: INT -> BIGINT` via `mergeSchema=true`
        #    with same-kind NTZ timestamp across workers.
        ntz_wall = datetime(2025, 3, 1, 9, 0, 0)  # noqa: DTZ001
        evolve_info_array = pa.StructArray.from_arrays(
            [
                pa.array(["seed_1", "seed_2"], type=pa.string()),
                pa.array([10_000_000_000, 20_000_000_000], type=pa.int64()),
                pa.array([ntz_wall, ntz_wall], type=pa.timestamp("us")),
            ],
            fields=[
                pa.field("EXTRA", pa.string(), nullable=True),
                pa.field("A", pa.int64(), nullable=False),
                pa.field("TS_NTZ", pa.timestamp("us"), nullable=True),
            ],
        )
        tags_fsl = pa.FixedSizeListArray.from_arrays(
            pa.DictionaryArray.from_arrays(
                pa.array([0, 1, 1, 0], type=pa.int8()),
                pa.array(["alpha", "beta"], type=pa.string()),
            ),
            2,
        )
        custom_map_type = pa.map_(
            pa.field("custom_k", pa.string(), nullable=False),
            pa.field("custom_v", pa.int32(), nullable=True),
        )
        attrs_map = pa.MapArray.from_arrays(
            pa.array([0, 1, 2], type=pa.int32()),
            pa.array(["m1", "m2"], type=pa.string()),
            pa.array([7, 9], type=pa.int32()),
            type=custom_map_type,
        )
        evolve_table = pa.Table.from_arrays(
            [
                pa.array([1, 1], type=pa.int32()),
                evolve_info_array,
                tags_fsl,
                attrs_map,
            ],
            schema=pa.schema(
                [
                    pa.field("p", pa.int32()),
                    pa.field("info", evolve_info_array.type),
                    pa.field("tags", tags_fsl.type),
                    pa.field("attrs", custom_map_type),
                ]
            ),
        )
        evolve_src = write_arrow_file(tmp_path / "arrow_cluster_evolve", evolve_table)
        (
            spark.read.format("arrow")
            .load(str(evolve_src))
            .repartition(2)
            .write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", "p = 1")
            .option("mergeSchema", "true")
            .save(str(loc))
        )

        # 2) Write PyArrow FixedSizeList(Dictionary), custom-entry-name MapArray, and nested
        #    TIMESTAMP (UTC) -> TIMESTAMP_NTZ in America/Los_Angeles (-08:00:
        #    2025-03-01T18:30:00Z == 2025-03-01 10:30:00 local wall clock) across workers.
        utc_instant = datetime(2025, 3, 1, 18, 30, 0, tzinfo=timezone.utc)
        info_array = pa.StructArray.from_arrays(
            [
                pa.array(["extra_val", "extra_val_2"], type=pa.string()),
                pa.array([100_000_000_000, 200_000_000_000], type=pa.int64()),
                pa.array([utc_instant, utc_instant], type=pa.timestamp("us", tz="UTC")),
            ],
            fields=[
                pa.field("EXTRA", pa.string(), nullable=True),
                pa.field("A", pa.int64(), nullable=False),
                pa.field("TS_NTZ", pa.timestamp("us", tz="UTC"), nullable=True),
            ],
        )
        pa_table = pa.Table.from_arrays(
            [
                pa.array([1, 1], type=pa.int32()),
                info_array,
                tags_fsl,
                attrs_map,
            ],
            schema=pa.schema(
                [
                    pa.field("p", pa.int32()),
                    pa.field("info", info_array.type),
                    pa.field("tags", tags_fsl.type),
                    pa.field("attrs", custom_map_type),
                ]
            ),
        )
        arrow_src = write_arrow_file(tmp_path / "arrow_cluster_align", pa_table)

        (
            spark.read.format("arrow")
            .load(str(arrow_src))
            .repartition(2)
            .write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", "p = 1")
            .save(str(loc))
        )

        rows = (
            spark.table("delta_cluster_align")
            .select(
                "p",
                F.col("info.a").alias("a"),
                F.col("info.ts_ntz").cast("string").alias("ts_ntz"),
                F.col("info.extra").alias("extra"),
                "tags",
                "attrs",
            )
            .orderBy("p", "a")
            .collect()
        )
        assert len(rows) == 3
        assert (rows[0].p, rows[0].a, rows[0].ts_ntz, rows[0].extra, rows[0].tags, rows[0].attrs) == (
            1,
            100_000_000_000,
            "2025-03-01 10:30:00",
            "extra_val",
            ["alpha", "beta"],
            {"m1": 7},
        )
        assert (rows[1].p, rows[1].a, rows[1].ts_ntz, rows[1].extra, rows[1].tags, rows[1].attrs) == (
            1,
            200_000_000_000,
            "2025-03-01 10:30:00",
            "extra_val_2",
            ["beta", "alpha"],
            {"m2": 9},
        )
        assert (rows[2].p, rows[2].a, rows[2].ts_ntz, rows[2].extra, rows[2].tags, rows[2].attrs) == (
            2,
            20,
            "2025-03-01 09:00:00",
            None,
            ["y"],
            {"k": 2},
        )
    finally:
        spark.sql("DROP TABLE IF EXISTS delta_cluster_align")
        spark.conf.set("spark.sql.session.timeZone", prev_tz)
