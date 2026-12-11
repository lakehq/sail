# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

from __future__ import annotations

import contextlib
import socket
import threading
import uuid
from typing import TYPE_CHECKING

import pyspark.sql.functions as F  # noqa: N812
import pytest
from pyspark.errors import PySparkException
from pyspark.sql.types import LongType

from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.execution.cluster_write_utils import (
    LAKEHOUSE_FORMATS,
    NON_LAKEHOUSE_FORMATS,
    assert_causal_stage_ordering,
    assert_failed_precondition_gated_stages,
    ctas_stage_preconditions,
    ctas_write_topology,
    job_and_task_attempts_since,
    max_job_id,
    parse_distributed_plan,
    read_ids,
    server_session_id,
    single_stage_write_topology,
    stages_and_tasks_since,
    verify_write_execution,
)

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail local-cluster mode only")


@pytest.fixture(scope="module", params=["flight", "storage"])
def shuffle_backend(request):
    return request.param


@pytest.fixture(scope="module")
def remote(shuffle_backend, tmp_path_factory):
    envs = {"SAIL_MODE": "local-cluster"}
    if shuffle_backend == "storage":
        shuffle_path = tmp_path_factory.mktemp("lakehouse_cluster_shuffle")
        envs.update(
            {
                "SAIL_CLUSTER__SHUFFLE_BACKEND__TYPE": "storage",
                "SAIL_CLUSTER__SHUFFLE_BACKEND__STORAGE__PATH": shuffle_path.as_uri(),
                "SAIL_CLUSTER__SHUFFLE_BACKEND__STORAGE__COMPRESSION": "lz4",
            }
        )
    with spark_connect_server(envs=envs) as server:
        yield server.remote


@pytest.fixture(scope="module")
def observer_spark(remote):
    # Query `system.execution.*` from a separate observer session so observation
    # queries do not register jobs inside the session under test.
    with spark_session_factory(remote) as sessions:
        yield sessions.create()


@pytest.fixture(scope="module")
def session_id(observer_spark, spark) -> str:
    return server_session_id(observer_spark, spark)


@LAKEHOUSE_FORMATS
def test_single_partition_lakehouse_writes_separate_worker_and_driver_stages(
    spark, observer_spark, session_id, shuffle_backend, tmp_path, table_format, writer_op, commit_op
):
    table = f"{table_format}_single_partition_writes"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING {table_format} LOCATION '{loc}'")
    try:
        for sql in [
            f"INSERT INTO {table} VALUES (42)",
            f"INSERT INTO {table} SELECT CAST(1 AS BIGINT) AS id WHERE false",
        ]:
            verify_write_execution(
                spark,
                observer_spark,
                session_id,
                sql,
                writer_op=writer_op,
                commit_op=commit_op,
                expected_stages=single_stage_write_topology(shuffle_backend, 1),
            )
        assert read_ids(spark, table) == [42]

        repartition_1p_expected = (
            [
                ("Worker", "Pipelined", 4, []),
                ("Worker", "Blocking", 1, [0]),
                ("Worker", "Pipelined", 1, [1]),
                ("Worker", "Blocking", 1, [2]),
                ("Driver", "Pipelined", 1, [3]),
            ]
            if shuffle_backend == "storage"
            else [
                ("Worker", "Pipelined", 4, []),
                ("Worker", "Pipelined", 1, [0]),
                ("Driver", "Pipelined", 1, [1]),
            ]
        )
        for op_sql in [
            f"INSERT INTO {table} SELECT /*+ COALESCE(1) */ id FROM range(0, 8, 1, 4)",
            f"INSERT INTO {table} SELECT /*+ REPARTITION(1) */ id + 100 FROM range(0, 8, 1, 4)",
        ]:
            verify_write_execution(
                spark,
                observer_spark,
                session_id,
                op_sql,
                writer_op=writer_op,
                commit_op=commit_op,
                expected_stages=repartition_1p_expected,
            )

        assert read_ids(spark, table) == [0, 1, 2, 3, 4, 5, 6, 7, 42, 100, 101, 102, 103, 104, 105, 106, 107]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_iceberg_metadata_only_commits_stay_on_driver(spark, observer_spark, session_id, tmp_path):
    table = "iceberg_metadata_driver_commits"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING iceberg LOCATION '{loc}'")
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1), (2)")

        verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"DELETE FROM {table} WHERE false",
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


@LAKEHOUSE_FORMATS
def test_single_partition_ctas_and_insert_overwrite(
    spark, observer_spark, session_id, shuffle_backend, tmp_path, table_format, writer_op, commit_op
):
    table = f"{table_format}_single_partition_ctas"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    try:
        planned = verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"CREATE TABLE {table} USING {table_format} LOCATION '{loc}' AS SELECT 1 AS id",
            writer_op=writer_op,
            commit_op=commit_op,
            expected_stages=ctas_write_topology(shuffle_backend),
            expected_preconditions=ctas_stage_preconditions(shuffle_backend),
        )
        assert "CatalogCommandExec" in planned[0].body
        assert "BarrierExec" in planned[-1].body
        assert read_ids(spark, table) == [1]

        verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"INSERT OVERWRITE {table} VALUES (99)",
            writer_op=writer_op,
            commit_op=commit_op,
        )
        assert read_ids(spark, table) == [99]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@LAKEHOUSE_FORMATS
def test_single_partition_row_level_dml_separates_worker_and_driver(
    spark, observer_spark, session_id, tmp_path, table_format, writer_op, commit_op
):
    table = f"{table_format}_single_partition_dml"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING {table_format} LOCATION '{loc}'")
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1), (2), (3)")

        verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"UPDATE {table} SET id = id + 10 WHERE id = 2",
            writer_op=writer_op,
            commit_op=commit_op,
        )
        assert read_ids(spark, table) == [1, 3, 12]

        verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"DELETE FROM {table} WHERE id = 1",
            writer_op=writer_op,
            commit_op=commit_op,
        )
        assert read_ids(spark, table) == [3, 12]

        verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"""
            MERGE INTO {table} t
            USING (SELECT 3 AS id UNION ALL SELECT 4 AS id) s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET id = 30
            WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)
            """,
            writer_op=writer_op,
            commit_op=commit_op,
        )
        assert read_ids(spark, table) == [4, 12, 30]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@LAKEHOUSE_FORMATS
def test_multi_partition_lakehouse_writes_keep_exact_stage_topology(
    spark, observer_spark, session_id, shuffle_backend, tmp_path, table_format, writer_op, commit_op
):
    table = f"{table_format}_multi_partition_writes"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING {table_format} LOCATION '{loc}'")
    try:
        verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"INSERT INTO {table} SELECT id FROM range(0, 8, 1, 4)",
            writer_op=writer_op,
            commit_op=commit_op,
            expected_stages=single_stage_write_topology(shuffle_backend, 4),
        )
        assert read_ids(spark, table) == list(range(8))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@NON_LAKEHOUSE_FORMATS
def test_single_partition_non_lakehouse_writes_separate_worker_and_driver_stages(
    spark, observer_spark, session_id, shuffle_backend, tmp_path, case
):
    table = f"{case.table_format}_single_partition_writes"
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
                expected_stages=single_stage_write_topology(shuffle_backend, 1),
            )
        assert read_ids(spark, table) == [42]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def _register_call_recording_udf(spark, prefix: str, calls_dir: Path, *, nondeterministic: bool = False) -> str:
    calls_dir.mkdir(parents=True, exist_ok=True)
    name = f"{prefix}_{uuid.uuid4().hex[:8]}"

    def record(val: int | None) -> int | None:
        if val is not None:
            (calls_dir / f"{val}_{uuid.uuid4().hex}").write_text(str(val))
        return val

    fn = F.udf(record, LongType())
    if nondeterministic:
        fn = fn.asNondeterministic()
    spark.udf.register(name, fn)
    return name


def _assert_single_driver_precondition_and_ordering(
    observer_spark,
    session_id: str,
    before_job: int,
    planned_stages,
    *,
    create_stage_id: int = 0,
):
    stages, tasks = stages_and_tasks_since(observer_spark, session_id, before_job)
    assert stages, "Expected recorded stages"
    write_job = max(s.job_id for s in stages)
    job_stages = [s for s in stages if s.job_id == write_job]
    job_tasks = [t for t in tasks if t.job_id == write_job]

    assert len(job_stages) == len(planned_stages), (job_stages, planned_stages)
    assert all(t.status == "SUCCEEDED" for t in job_tasks), job_tasks

    create_attempts = [(t.partition, t.attempt, t.status) for t in job_tasks if t.stage == create_stage_id]
    assert create_attempts == [(0, 0, "SUCCEEDED")], create_attempts

    preconditions_by_stage = {s.stage_id: s.preconditions for s in planned_stages if s.preconditions}
    assert preconditions_by_stage, planned_stages
    assert_causal_stage_ordering(job_tasks, preconditions_by_stage)
    return job_stages, job_tasks


def _verify_failed_ctas_query(
    spark,
    observer_spark,
    session_id: str,
    sql: str,
    *,
    expected_error_re: str,
    calls_dir: Path,
    target_dir: Path,
) -> None:
    explain_text = spark.sql(f"EXPLAIN CODEGEN {sql}").first().plan
    planned = parse_distributed_plan(explain_text)
    create_stages = [s.stage_id for s in planned if "CatalogCommandExec" in s.body]
    assert len(create_stages) == 1, explain_text
    create_stage = create_stages[0]
    gated_stages = [s.stage_id for s in planned if s.stage_id != create_stage]
    for stage in planned:
        if stage.stage_id != create_stage:
            assert create_stage in stage.preconditions, (stage, explain_text)

    before_job = max_job_id(observer_spark, session_id)
    with pytest.raises(PySparkException, match=expected_error_re) as exc_info:
        spark.sql(sql)
    lowered = str(exc_info.value).lower()
    assert "divide" not in lowered, exc_info.value
    assert "by zero" not in lowered, exc_info.value

    assert_failed_precondition_gated_stages(
        observer_spark,
        session_id,
        before_job,
        precondition_stage_ids=create_stage,
        gated_stages=gated_stages,
    )
    assert list(calls_dir.iterdir()) == []
    assert not target_dir.exists() or not any(target_dir.rglob("*"))


@pytest.mark.parametrize(
    ("table_format", "partition_clause", "writer_op", "commit_op", "select_4p", "select_range"),
    [
        (
            "delta",
            "",
            "DeltaWriterExec",
            "DeltaCommitExec",
            "SELECT id FROM range(0, 8, 1, 4)",
            "SELECT /*+ REPARTITION_BY_RANGE(4, id) */ id FROM range(0, 2, 1, 4)",
        ),
        (
            "iceberg",
            "",
            "IcebergWriterExec",
            "IcebergCommitExec",
            "SELECT id FROM range(0, 8, 1, 4)",
            "SELECT /*+ REPARTITION_BY_RANGE(4, id) */ id FROM range(0, 2, 1, 4)",
        ),
        (
            "parquet",
            "",
            "ParquetWriteExec",
            "FileWriteCommitExec",
            "SELECT id FROM range(0, 8, 1, 4)",
            "SELECT /*+ REPARTITION_BY_RANGE(4, id) */ id FROM range(0, 2, 1, 4)",
        ),
        (
            "csv",
            "PARTITIONED BY (p)",
            "StagedFileWriteExec",
            "StagedFileWriteCommitExec",
            "SELECT id, CAST(id % 2 AS INT) AS p FROM range(0, 8, 1, 4)",
            "SELECT /*+ REPARTITION_BY_RANGE(4, id) */ id, CAST(id % 2 AS INT) AS p FROM range(0, 2, 1, 4)",
        ),
    ],
)
def test_ctas_precondition_ordering_and_range_shrink_across_formats(
    spark,
    observer_spark,
    session_id,
    tmp_path,
    table_format,
    partition_clause,
    writer_op,
    commit_op,
    select_4p,
    select_range,
):
    tbl_4p = f"t1_{table_format}_4p"
    tbl_range = f"t1_{table_format}_range"
    tbl_df = f"t1_{table_format}_df_range"
    loc_4p = escape_sql_string_literal((tmp_path / tbl_4p).as_uri())
    loc_range = escape_sql_string_literal((tmp_path / tbl_range).as_uri())
    path_df = (tmp_path / tbl_df).as_uri()

    try:
        sql_4p = f"CREATE TABLE {tbl_4p} USING {table_format} {partition_clause} LOCATION '{loc_4p}' AS {select_4p}"
        planned_4p = verify_write_execution(
            spark,
            observer_spark,
            session_id,
            sql_4p,
            writer_op=writer_op,
            commit_op=commit_op,
        )
        assert planned_4p[0].preconditions == []
        assert all(s.preconditions == [0] for s in planned_4p[1:]), planned_4p
        assert read_ids(spark, tbl_4p) == list(range(8))

        sql_range = (
            f"CREATE TABLE {tbl_range} USING {table_format} {partition_clause} LOCATION '{loc_range}' AS {select_range}"
        )
        explain_range = spark.sql(f"EXPLAIN CODEGEN {sql_range}").first().plan
        planned_range = parse_distributed_plan(explain_range)
        assert any("RangeSplitPointsExec" in s.body for s in planned_range), explain_range
        assert planned_range[0].preconditions == []
        assert all(s.preconditions == [0] for s in planned_range[1:]), explain_range
        planned_writer = next(s for s in planned_range if writer_op in s.body)
        if table_format == "csv":
            assert planned_writer.partitions == 1, planned_range
        else:
            assert planned_writer.partitions == 4, planned_range

        before_range = max_job_id(observer_spark, session_id)
        spark.sql(sql_range)
        job_stages, _ = _assert_single_driver_precondition_and_ordering(
            observer_spark, session_id, before_range, planned_range
        )
        actual_writer = next(s for s in job_stages if s.stage == planned_writer.stage_id)
        if table_format == "csv":
            assert actual_writer.partitions == 1, job_stages
            shrunk_stages = [
                actual
                for planned, actual in zip(planned_range, job_stages, strict=True)
                if planned.partitions == 4 and actual.partitions == 2
            ]
            assert shrunk_stages, (planned_range, job_stages)
        else:
            assert actual_writer.partitions == 2, job_stages
        assert read_ids(spark, tbl_range) == [0, 1]

        before_df = max_job_id(observer_spark, session_id)
        df = spark.range(0, 2, 1, 4)
        if partition_clause:
            df = df.withColumn("p", (F.col("id") % 2).cast("int"))
        writer = df.repartitionByRange(4, "id").write.format(table_format).option("path", path_df)
        if partition_clause:
            writer = writer.partitionBy("p")
        writer.saveAsTable(tbl_df)
        df_stages, df_tasks = stages_and_tasks_since(observer_spark, session_id, before_df)
        df_job = max(s.job_id for s in df_stages)
        df_job_tasks = [t for t in df_tasks if t.job_id == df_job]
        assert_causal_stage_ordering(
            df_job_tasks,
            {s.stage: [0] for s in df_stages if s.job_id == df_job and s.stage > 0},
        )
        assert read_ids(spark, tbl_df) == [0, 1]
    finally:
        for tbl in (tbl_4p, tbl_range, tbl_df):
            spark.sql(f"DROP TABLE IF EXISTS {tbl}")


def test_ctas_noop_multi_partition_range_shrink_and_nested_loop_join_shrink(spark, observer_spark, session_id):
    tbl_1p = "t1_noop_1p"
    tbl_4p = "t1_noop_4p"
    tbl_range = "t1_noop_range"
    tbl_df_range = "t1_noop_df_range"
    tbl_nlj = "t1_noop_nlj"

    try:
        for tbl, num_parts in ((tbl_1p, 1), (tbl_4p, 4)):
            sql = f"CREATE TABLE {tbl} USING noop AS SELECT id FROM range(0, 8, 1, {num_parts})"
            explain = spark.sql(f"EXPLAIN CODEGEN {sql}").first().plan
            planned = parse_distributed_plan(explain)
            assert [(s.placement, s.partitions, s.preconditions) for s in planned] == [
                ("Driver", 1, []),
                ("Worker", num_parts, [0]),
            ], explain
            assert "CatalogCommandExec" in planned[0].body
            assert "BarrierExec" in planned[1].body
            assert "NoopSinkExec" in planned[1].body
            before = max_job_id(observer_spark, session_id)
            spark.sql(sql)
            _assert_single_driver_precondition_and_ordering(observer_spark, session_id, before, planned)
            assert spark.catalog.tableExists(tbl)

        sql_range = f"CREATE TABLE {tbl_range} USING noop AS SELECT /*+ REPARTITION_BY_RANGE(4, id) */ id FROM range(0, 2, 1, 4)"
        explain_range = spark.sql(f"EXPLAIN CODEGEN {sql_range}").first().plan
        planned_range = parse_distributed_plan(explain_range)
        assert planned_range[0].placement == "Driver"
        assert planned_range[0].preconditions == []
        assert all(s.preconditions == [0] for s in planned_range[1:]), explain_range
        assert "NoopSinkExec" in planned_range[-1].body
        assert planned_range[-1].partitions == 4
        assert not any("RepartitionExec: partitioning=RoundRobinBatch(4)" in s.body for s in planned_range), (
            explain_range
        )
        before_range = max_job_id(observer_spark, session_id)
        spark.sql(sql_range)
        range_stages, _ = _assert_single_driver_precondition_and_ordering(
            observer_spark, session_id, before_range, planned_range
        )
        assert range_stages[-1].partitions == 2, range_stages
        assert spark.catalog.tableExists(tbl_range)

        before_df = max_job_id(observer_spark, session_id)
        spark.range(0, 2, 1, 4).repartitionByRange(4, "id").write.format("noop").saveAsTable(tbl_df_range)
        df_stages, df_tasks = stages_and_tasks_since(observer_spark, session_id, before_df)
        df_job = max(s.job_id for s in df_stages)
        df_job_stages = [s for s in df_stages if s.job_id == df_job]
        assert df_job_stages[-1].partitions == 2, df_job_stages
        assert_causal_stage_ordering(
            [t for t in df_tasks if t.job_id == df_job],
            {s.stage: [0] for s in df_job_stages if s.stage > 0},
        )
        assert spark.catalog.tableExists(tbl_df_range)

        sql_nlj = (
            f"CREATE TABLE {tbl_nlj} USING noop AS "
            "SELECT l.id AS lid, r.id AS rid "
            "FROM range(0, 2, 1, 2) l LEFT JOIN range(0, 8, 1, 4) r ON (l.id + r.id) % 3 = 0"
        )
        explain_nlj = spark.sql(f"EXPLAIN CODEGEN {sql_nlj}").first().plan
        planned_nlj = parse_distributed_plan(explain_nlj)
        assert "NestedLoopJoinExec" in explain_nlj, explain_nlj
        assert planned_nlj[0].placement == "Driver"
        assert planned_nlj[0].preconditions == []
        assert all(s.preconditions == [0] for s in planned_nlj[1:]), explain_nlj
        assert "NoopSinkExec" in planned_nlj[-1].body
        assert planned_nlj[-1].partitions == 1, explain_nlj
        before_nlj = max_job_id(observer_spark, session_id)
        spark.sql(sql_nlj)
        nlj_stages, _ = _assert_single_driver_precondition_and_ordering(
            observer_spark, session_id, before_nlj, planned_nlj
        )
        assert [s.stage for s in nlj_stages if 0 in s.input_stages] == [planned_nlj[-1].stage_id], nlj_stages
        assert spark.catalog.tableExists(tbl_nlj)
    finally:
        for tbl in (tbl_1p, tbl_4p, tbl_range, tbl_df_range, tbl_nlj):
            spark.sql(f"DROP TABLE IF EXISTS {tbl}")


def test_ctas_live_catalog_handshake_before_worker_completion(spark, observer_spark, session_id, tmp_path):
    table = "t1_live_catalog_handshake"
    table_dir = tmp_path / table
    loc = escape_sql_string_literal(table_dir.as_uri())
    udf_name = f"handshake_udf_{uuid.uuid4().hex[:8]}"

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as srv:
        srv.bind(("127.0.0.1", 0))
        srv.listen(1)
        srv.settimeout(30.0)
        port = srv.getsockname()[1]

        def handshake(val: int) -> int:
            if val == 0:
                with socket.create_connection(("127.0.0.1", port), timeout=30.0) as client:
                    client.sendall(b"R")
                    reply = client.recv(1)
                    if reply != b"G":
                        msg = f"expected release byte b'G', got {reply!r}"
                        raise RuntimeError(msg)
            return val

        spark.udf.register(udf_name, F.udf(handshake, LongType()))

        before_job = max_job_id(observer_spark, session_id)
        errors: list[BaseException] = []

        def run_ctas() -> None:
            try:
                spark.sql(
                    f"CREATE TABLE {table} USING delta LOCATION '{loc}' "
                    f"AS SELECT {udf_name}(id) AS id FROM range(0, 4, 1, 2)"
                )
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        worker_thread = threading.Thread(target=run_ctas, daemon=True)
        conn: socket.socket | None = None
        released = False
        try:
            worker_thread.start()
            conn, _ = srv.accept()
            conn.settimeout(30.0)
            assert conn.recv(1) == b"R"

            # While worker Stage 1 is paused mid-flight (before DeltaCommitExec commits),
            # Stage 0 (`CatalogCommandExec(CreateTable)`) has already completed and registered
            # the table in the Driver catalog.
            shown = [row.tableName for row in spark.sql(f"SHOW TABLES IN default LIKE '{table}'").collect()]
            assert shown == [table]
            assert not (table_dir / "_delta_log" / "00000000000000000000.json").exists()

            mid_stages, mid_tasks = stages_and_tasks_since(observer_spark, session_id, before_job)
            assert mid_stages
            ctas_job_id = min(s.job_id for s in mid_stages)
            stage0_mid = [t for t in mid_tasks if t.job_id == ctas_job_id and t.stage == 0]
            assert stage0_mid, mid_tasks
            assert all(t.status == "SUCCEEDED" for t in stage0_mid), stage0_mid

            conn.sendall(b"G")
            released = True
        finally:
            if conn is not None:
                if not released:
                    with contextlib.suppress(OSError):
                        conn.sendall(b"G")
                conn.close()
            worker_thread.join(timeout=30.0)
            assert not worker_thread.is_alive(), "Background CTAS thread did not terminate"
            try:
                if not errors:
                    assert read_ids(spark, table) == [0, 1, 2, 3]
            finally:
                spark.sql(f"DROP TABLE IF EXISTS {table}")

        if errors:
            raise errors[0]


def test_ctas_failing_precondition_runs_zero_worker_tasks_and_leaves_zero_files(
    spark, observer_spark, session_id, tmp_path
):
    conflict_view = "t2_existing_conflict_view"
    calls_dir = tmp_path / "t2_calls"
    marker_udf = _register_call_recording_udf(spark, "t2_marker", calls_dir)

    spark.sql(f"CREATE VIEW {conflict_view} AS SELECT 1 AS id")
    try:
        select_shapes = [
            (
                "1p_delta",
                "delta",
                f"SELECT {marker_udf}(id) AS id, 100 DIV id AS bad FROM range(0, 1, 1, 1)",
            ),
            (
                "4p_delta",
                "delta",
                f"SELECT {marker_udf}(id) AS id, 100 DIV id AS bad FROM range(0, 8, 1, 4)",
            ),
            ("4p_noop", "noop", f"SELECT {marker_udf}(id) AS id, 100 DIV id AS bad FROM range(0, 8, 1, 4)"),
            (
                "join_delta",
                "delta",
                f"SELECT a.id, 100 DIV a.id AS bad "
                f"FROM (SELECT /*+ REPARTITION(2, id) */ {marker_udf}(id) AS id FROM range(0, 4, 1, 2)) a "
                f"JOIN (SELECT /*+ REPARTITION(2, id) */ {marker_udf}(id) AS id FROM range(0, 4, 1, 2)) b "
                f"ON a.id = b.id",
            ),
            (
                "range_delta",
                "delta",
                f"SELECT /*+ REPARTITION_BY_RANGE(4, id) */ {marker_udf}(id) AS id, 100 DIV id AS bad "
                f"FROM range(0, 8, 1, 4)",
            ),
            (
                "range_noop",
                "noop",
                f"SELECT /*+ REPARTITION_BY_RANGE(4, id) */ {marker_udf}(id) AS id, 100 DIV id AS bad "
                f"FROM range(0, 8, 1, 4)",
            ),
            (
                "subquery_delta",
                "delta",
                f"SELECT (SELECT {marker_udf}(max(id)) + max(100 DIV id) FROM range(0, 4, 1, 2)) AS x "
                f"FROM range(0, 4, 1, 2)",
            ),
            (
                "subquery_noop",
                "noop",
                f"SELECT (SELECT {marker_udf}(max(id)) + max(100 DIV id) FROM range(0, 4, 1, 2)) AS x "
                f"FROM range(0, 4, 1, 2)",
            ),
        ]

        for label, fmt, select_sql in select_shapes:
            view_dir = tmp_path / f"t2_view_{label}"
            view_loc = f"LOCATION '{escape_sql_string_literal(view_dir.as_uri())}'" if fmt != "noop" else ""
            _verify_failed_ctas_query(
                spark,
                observer_spark,
                session_id,
                f"CREATE TABLE {conflict_view} USING {fmt} {view_loc} AS {select_sql}",
                expected_error_re=r"(?i)already exists",
                calls_dir=calls_dir,
                target_dir=view_dir,
            )

            db_dir = tmp_path / f"t2_missing_db_{label}"
            db_loc = escape_sql_string_literal(db_dir.as_uri())
            _verify_failed_ctas_query(
                spark,
                observer_spark,
                session_id,
                f"CREATE TABLE missing_t2_db.tbl_{label} USING {fmt} LOCATION '{db_loc}' AS {select_sql}",
                expected_error_re=r"(?i)not found",
                calls_dir=calls_dir,
                target_dir=db_dir,
            )
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {conflict_view}")


@pytest.mark.parametrize(
    ("label", "table_format", "num_rows", "num_partitions"),
    [
        ("noop_1p_forward", "noop", 1, 1),
        ("noop_4p_broadcast", "noop", 8, 4),
        ("delta_4p_commit", "delta", 8, 4),
        ("parquet_4p_commit", "parquet", 8, 4),
    ],
)
def test_ctas_worker_retry_preserves_single_driver_precondition_and_stream_replicas(
    spark, observer_spark, session_id, tmp_path, label, table_format, num_rows, num_partitions
):
    table = f"t3_retry_{label}"
    target_dir = tmp_path / table
    sentinel = tmp_path / f"t3_sentinel_{label}"
    udf_name = f"fail_once_{label}_{uuid.uuid4().hex[:8]}"

    def fail_once(val: int) -> int:
        if val == 0:
            try:
                with sentinel.open("x") as f:
                    f.write("1")
            except FileExistsError:
                return val
            msg = f"transient worker failure for {label}"
            raise RuntimeError(msg)
        return val

    spark.udf.register(udf_name, F.udf(fail_once, LongType()))
    loc_clause = f"LOCATION '{escape_sql_string_literal(target_dir.as_uri())}'" if table_format != "noop" else ""
    sql = (
        f"CREATE TABLE {table} USING {table_format} {loc_clause} "
        f"AS SELECT {udf_name}(id) AS id FROM range(0, {num_rows}, 1, {num_partitions})"
    )

    try:
        before_job = max_job_id(observer_spark, session_id)
        spark.sql(sql)
        assert sentinel.exists()

        jobs, _stages, tasks = job_and_task_attempts_since(observer_spark, session_id, before_job)
        ctas_job = jobs[-1]
        assert ctas_job.status == "SUCCEEDED", jobs
        job_tasks = [t for t in tasks if t.job_id == ctas_job.job_id]

        stage0_attempts = [(t.partition, t.attempt, t.status) for t in job_tasks if t.stage == 0]
        assert stage0_attempts == [(0, 0, "SUCCEEDED")], stage0_attempts

        failed_attempts = [t for t in job_tasks if t.status == "FAILED"]
        assert len(failed_attempts) == 1, job_tasks
        failed_task = failed_attempts[0]
        assert failed_task.stage > 0
        assert failed_task.attempt == 0

        retried_history = [
            (t.attempt, t.status)
            for t in job_tasks
            if t.stage == failed_task.stage and t.partition == failed_task.partition
        ]
        assert retried_history == [(0, "FAILED"), (1, "SUCCEEDED")], job_tasks

        if table_format == "noop":
            assert spark.catalog.tableExists(table)
            if num_partitions == 4:
                other_histories = [
                    (t.partition, t.attempt, t.status)
                    for t in job_tasks
                    if t.stage == failed_task.stage and t.partition != failed_task.partition
                ]
                assert len(other_histories) == 3, other_histories
                assert all(attempt == 0 and status == "SUCCEEDED" for _, attempt, status in other_histories)
        else:
            assert read_ids(spark, table) == list(range(num_rows))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_nested_barrier_csv_replace_ordering_and_data_loss_prevention(spark, observer_spark, session_id, tmp_path):
    conflict_view = "t4_csv_conflict_view"
    table = "t4_csv_replace_table"
    table_dir = tmp_path / "t4_csv_dir"
    table_dir.mkdir(parents=True, exist_ok=True)
    preexisting = table_dir / "preexisting.csv"
    preexisting.write_text("999\n")
    loc = escape_sql_string_literal(table_dir.as_uri())

    fail_calls_dir = tmp_path / "t4_fail_calls"
    marker_udf = _register_call_recording_udf(spark, "t4_marker", fail_calls_dir)

    ok_calls_dir = tmp_path / "t4_ok_calls"
    ok_calls_dir.mkdir(parents=True, exist_ok=True)
    assert_deleted_name = f"t4_assert_deleted_{uuid.uuid4().hex[:8]}"

    def assert_deleted(val: int | None) -> int | None:
        if preexisting.exists():
            msg = f"Expected FileDeleteExec to remove {preexisting} before worker execution"
            raise AssertionError(msg)
        if val is not None:
            (ok_calls_dir / f"{val}_{uuid.uuid4().hex}").write_text(str(val))
        return val

    spark.udf.register(assert_deleted_name, F.udf(assert_deleted, LongType()))

    spark.sql(f"CREATE VIEW {conflict_view} AS SELECT 1 AS id")
    try:
        fail_sql = (
            f"CREATE OR REPLACE TABLE {conflict_view} USING csv LOCATION '{loc}' "
            f"AS SELECT {marker_udf}(id) AS id, 100 DIV id AS bad FROM range(0, 4, 1, 2)"
        )
        fail_explain = spark.sql(f"EXPLAIN CODEGEN {fail_sql}").first().plan
        fail_planned = parse_distributed_plan(fail_explain)
        assert "CatalogCommandExec" in fail_planned[0].body
        assert fail_planned[0].preconditions == []
        assert "FileDeleteExec" in fail_planned[1].body
        assert fail_planned[1].preconditions == [0]
        assert all(s.preconditions == [0, 1] for s in fail_planned[2:]), fail_explain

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
        assert preexisting.read_text() == "999\n"
        assert list(fail_calls_dir.iterdir()) == []

        ok_sql = (
            f"CREATE OR REPLACE TABLE {table} USING csv LOCATION '{loc}' "
            f"AS SELECT {assert_deleted_name}(id) AS id, "
            f"(SELECT {assert_deleted_name}(max(x)) FROM range(0, 4, 1, 2) AS s(x)) AS mx "
            f"FROM range(0, 4, 1, 2)"
        )
        ok_explain = spark.sql(f"EXPLAIN CODEGEN {ok_sql}").first().plan
        ok_planned = parse_distributed_plan(ok_explain)
        assert ok_planned[0].preconditions == []
        assert ok_planned[1].preconditions == [0]
        assert all(s.preconditions == [0, 1] for s in ok_planned[2:]), ok_explain

        before_ok = max_job_id(observer_spark, session_id)
        spark.sql(ok_sql)
        _assert_single_driver_precondition_and_ordering(observer_spark, session_id, before_ok, ok_planned)
        assert not preexisting.exists()
        assert sorted(int(p.read_text()) for p in ok_calls_dir.iterdir()) == [0, 1, 2, 3, 3]

        rows = spark.sql(
            f"SELECT CAST(id AS BIGINT) AS id, CAST(mx AS BIGINT) AS mx FROM {table} ORDER BY id"
        ).collect()
        assert [(r.id, r.mx) for r in rows] == [(0, 3), (1, 3), (2, 3), (3, 3)]
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {conflict_view}")
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_ctas_with_volatile_shared_cte_and_single_scalar_subquery(spark, observer_spark, session_id, tmp_path):
    conflict_view = "t5_cte_conflict_view"
    cte_table = "t5_cte_ctas"
    sub_table = "t5_sub_ctas"
    cte_calls = tmp_path / "t5_cte_calls"
    sub_calls = tmp_path / "t5_sub_calls"
    nondet_udf = _register_call_recording_udf(spark, "t5_nondet", cte_calls, nondeterministic=True)
    sub_udf = _register_call_recording_udf(spark, "t5_sub_nondet", sub_calls, nondeterministic=True)

    spark.sql(f"CREATE VIEW {conflict_view} AS SELECT 1 AS id")
    try:
        cte_fail_dir = tmp_path / "t5_cte_fail"
        cte_fail_loc = escape_sql_string_literal(cte_fail_dir.as_uri())
        cte_fail_sql = (
            f"CREATE TABLE {conflict_view} USING delta LOCATION '{cte_fail_loc}' AS "
            f"WITH cte AS ("
            f"SELECT {nondet_udf}(id) + (100 DIV id) AS id "
            f"FROM (SELECT /*+ REPARTITION_BY_RANGE(4, id) */ id FROM range(0, 4, 1, 2))"
            f") SELECT * FROM cte UNION ALL SELECT * FROM cte"
        )
        _verify_failed_ctas_query(
            spark,
            observer_spark,
            session_id,
            cte_fail_sql,
            expected_error_re=r"(?i)already exists",
            calls_dir=cte_calls,
            target_dir=cte_fail_dir,
        )

        cte_loc = escape_sql_string_literal((tmp_path / cte_table).as_uri())
        cte_ok_sql = (
            f"CREATE TABLE {cte_table} USING delta LOCATION '{cte_loc}' AS "
            f"WITH cte AS ("
            f"SELECT {nondet_udf}(id) AS id "
            f"FROM (SELECT /*+ REPARTITION_BY_RANGE(4, id) */ id FROM range(0, 4, 1, 2))"
            f") SELECT * FROM cte UNION ALL SELECT * FROM cte"
        )
        cte_explain = spark.sql(f"EXPLAIN CODEGEN {cte_ok_sql}").first().plan
        cte_planned = parse_distributed_plan(cte_explain)
        create_stage = next(s.stage_id for s in cte_planned if "CatalogCommandExec" in s.body)
        assert create_stage > 0, cte_explain
        assert cte_planned[create_stage].preconditions == []
        assert all(s.preconditions == [create_stage] for s in cte_planned if s.stage_id != create_stage), cte_explain

        before_cte = max_job_id(observer_spark, session_id)
        spark.sql(cte_ok_sql)
        _assert_single_driver_precondition_and_ordering(
            observer_spark,
            session_id,
            before_cte,
            cte_planned,
            create_stage_id=create_stage,
        )
        assert sorted(int(p.read_text()) for p in cte_calls.iterdir()) == [0, 1, 2, 3]
        assert read_ids(spark, cte_table) == [0, 0, 1, 1, 2, 2, 3, 3]

        sub_fail_dir = tmp_path / "t5_sub_fail"
        sub_fail_loc = escape_sql_string_literal(sub_fail_dir.as_uri())
        sub_fail_sql = (
            f"CREATE TABLE {conflict_view} USING delta LOCATION '{sub_fail_loc}' AS "
            f"SELECT id, (SELECT max({sub_udf}(x)) + max(100 DIV x) FROM range(0, 4, 1, 2) AS t(x)) AS sub "
            f"FROM range(0, 4, 1, 2)"
        )
        _verify_failed_ctas_query(
            spark,
            observer_spark,
            session_id,
            sub_fail_sql,
            expected_error_re=r"(?i)already exists",
            calls_dir=sub_calls,
            target_dir=sub_fail_dir,
        )

        sub_loc = escape_sql_string_literal((tmp_path / sub_table).as_uri())
        sub_ok_sql = (
            f"CREATE TABLE {sub_table} USING delta LOCATION '{sub_loc}' AS "
            f"SELECT id, (SELECT max({sub_udf}(x)) FROM range(0, 4, 1, 2) AS t(x)) AS sub "
            f"FROM range(0, 4, 1, 2)"
        )
        sub_explain = spark.sql(f"EXPLAIN CODEGEN {sub_ok_sql}").first().plan
        sub_planned = parse_distributed_plan(sub_explain)
        sub_create = next(s.stage_id for s in sub_planned if "CatalogCommandExec" in s.body)
        assert all(s.preconditions == [sub_create] for s in sub_planned if s.stage_id != sub_create), sub_explain

        before_sub = max_job_id(observer_spark, session_id)
        spark.sql(sub_ok_sql)
        _assert_single_driver_precondition_and_ordering(
            observer_spark,
            session_id,
            before_sub,
            sub_planned,
            create_stage_id=sub_create,
        )
        assert sorted(int(p.read_text()) for p in sub_calls.iterdir()) == [0, 1, 2, 3]
        assert sorted((r.id, r.sub) for r in spark.table(sub_table).collect()) == [
            (0, 3),
            (1, 3),
            (2, 3),
            (3, 3),
        ]
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {conflict_view}")
        spark.sql(f"DROP TABLE IF EXISTS {cte_table}")
        spark.sql(f"DROP TABLE IF EXISTS {sub_table}")


def test_ctas_with_partially_and_fully_eliminated_scalar_subqueries(spark, observer_spark, session_id, tmp_path):
    conflict_view = "t5_elim_conflict_view"
    p_t2_one = "t5_parquet_t2_one"
    p_t2_two = "t5_parquet_t2_two"
    partial_tbl = "t5_partial_elim_ctas"
    all_elim_tbl = "t5_all_elim_ctas"
    card_fail_tbl = "t5_card_fail_ctas"

    def loc(name: str) -> str:
        return escape_sql_string_literal((tmp_path / name).as_uri())

    def physical_elim_from_clause(subquery_table: str) -> str:
        # `/*+ REPARTITION(2, z) */` keeps `z` live past logical `OptimizeProjections` so
        # `ScalarSubqueryExec` is built in `initial_physical_plan`, and physical
        # `AggregateStatistics` then folds `count(*)` over exact `RangeExec(0..2)` stats,
        # eliminating `ExplicitRepartitionExec` and the `ScalarSubqueryExpr` projection.
        return f"(SELECT /*+ REPARTITION(2, z) */ z FROM (SELECT (SELECT y FROM {subquery_table}) AS z FROM range(0, 2, 1, 1)))"

    spark.sql(f"CREATE VIEW {conflict_view} AS SELECT 1 AS id")
    try:
        spark.sql(f"CREATE TABLE {p_t2_one} USING parquet LOCATION '{loc(p_t2_one)}' AS SELECT 10 AS y")
        spark.sql(
            f"CREATE TABLE {p_t2_two} USING parquet LOCATION '{loc(p_t2_two)}' "
            f"AS SELECT id + 10 AS y FROM range(0, 2, 1, 1)"
        )

        partial_sql = (
            f"CREATE TABLE {partial_tbl} USING delta LOCATION '{loc(partial_tbl)}' AS "
            f"SELECT (SELECT max(x) FROM range(0, 4, 1, 2) AS s1(x)) + count(*) AS a "
            f"FROM {physical_elim_from_clause(p_t2_one)}"
        )
        partial_explain = spark.sql(f"EXPLAIN CODEGEN {partial_sql}").first().plan
        assert "ScalarSubqueryExec" in partial_explain, partial_explain
        partial_planned = parse_distributed_plan(partial_explain)
        assert any(p_t2_one in s.body for s in partial_planned), partial_explain
        assert not any("RangeExec: start=0, end=2" in s.body for s in partial_planned), partial_explain
        partial_create = next(s.stage_id for s in partial_planned if "CatalogCommandExec" in s.body)
        assert all(s.preconditions == [partial_create] for s in partial_planned if s.stage_id != partial_create)
        before_partial = max_job_id(observer_spark, session_id)
        spark.sql(partial_sql)
        _assert_single_driver_precondition_and_ordering(
            observer_spark, session_id, before_partial, partial_planned, create_stage_id=partial_create
        )
        assert [r.a for r in spark.table(partial_tbl).collect()] == [5]

        all_elim_sql = (
            f"CREATE TABLE {all_elim_tbl} USING delta LOCATION '{loc(all_elim_tbl)}' AS "
            f"SELECT count(*) AS a FROM {physical_elim_from_clause(p_t2_one)}"
        )
        all_explain = spark.sql(f"EXPLAIN CODEGEN {all_elim_sql}").first().plan
        assert "ScalarSubqueryExec" in all_explain, all_explain
        all_planned = parse_distributed_plan(all_explain)
        assert any(p_t2_one in s.body for s in all_planned), all_explain
        assert not any("RangeExec: start=0, end=2" in s.body for s in all_planned), all_explain
        all_create = next(s.stage_id for s in all_planned if "CatalogCommandExec" in s.body)
        assert all(s.preconditions == [all_create] for s in all_planned if s.stage_id != all_create)
        before_all = max_job_id(observer_spark, session_id)
        spark.sql(all_elim_sql)
        _assert_single_driver_precondition_and_ordering(
            observer_spark, session_id, before_all, all_planned, create_stage_id=all_create
        )
        assert [r.a for r in spark.table(all_elim_tbl).collect()] == [2]

        calls_dir = tmp_path / "t5_elim_calls"
        calls_dir.mkdir(parents=True, exist_ok=True)
        card_bad_dir = tmp_path / "t5_card_bad"
        _verify_failed_ctas_query(
            spark,
            observer_spark,
            session_id,
            f"CREATE TABLE {conflict_view} USING delta LOCATION '{escape_sql_string_literal(card_bad_dir.as_uri())}' AS "
            f"SELECT count(*) AS a FROM {physical_elim_from_clause(p_t2_two)}",
            expected_error_re=r"(?i)already exists",
            calls_dir=calls_dir,
            target_dir=card_bad_dir,
        )

        card_fail_sql = (
            f"CREATE TABLE {card_fail_tbl} USING delta LOCATION '{loc(card_fail_tbl)}' AS "
            f"SELECT count(*) AS a FROM {physical_elim_from_clause(p_t2_two)}"
        )
        card_planned = parse_distributed_plan(spark.sql(f"EXPLAIN CODEGEN {card_fail_sql}").first().plan)
        card_create = next(s.stage_id for s in card_planned if "CatalogCommandExec" in s.body)
        before_card = max_job_id(observer_spark, session_id)
        with pytest.raises(PySparkException, match=r"(?i)(SCALAR_SUBQUERY_TOO_MANY_ROWS|more than one row)"):
            spark.sql(card_fail_sql)
        card_jobs, _stages, all_card_tasks = job_and_task_attempts_since(observer_spark, session_id, before_card)
        assert card_jobs, "Expected failed CTAS job to be recorded"
        card_job = card_jobs[-1]
        assert card_job.status == "FAILED", card_jobs
        card_tasks = [t for t in all_card_tasks if t.job_id == card_job.job_id]
        create_tasks = [t for t in card_tasks if t.stage == card_create]
        sub_tasks = [t for t in card_tasks if t.stage != card_create]
        assert create_tasks, card_tasks
        assert all(t.status == "SUCCEEDED" for t in create_tasks), create_tasks
        assert sub_tasks, card_tasks
        assert max(t.stopped_at for t in create_tasks) <= min(t.created_at for t in sub_tasks), card_tasks
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {conflict_view}")
        for tbl in (p_t2_one, p_t2_two, partial_tbl, all_elim_tbl, card_fail_tbl):
            spark.sql(f"DROP TABLE IF EXISTS {tbl}")


@pytest.mark.parametrize("num_partitions", [1, 4])
def test_delta_add_constraint_worker_precondition_gates_driver_alter(
    spark, observer_spark, session_id, shuffle_backend, tmp_path, num_partitions
):
    table = f"t6_delta_constraint_{num_partitions}p"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    alter_sql = f"ALTER TABLE {table} ADD CONSTRAINT positive_id CHECK (id > 0)"

    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING delta LOCATION '{loc}'")
    try:
        spark.sql(f"INSERT INTO {table} SELECT id - 1 FROM range(0, 4, 1, {num_partitions})")

        explain = spark.sql(f"EXPLAIN CODEGEN {alter_sql}").first().plan
        planned = parse_distributed_plan(explain)
        driver_stage = planned[-1]
        assert driver_stage.placement == "Driver", explain
        assert "CatalogCommandExec" in driver_stage.body, explain
        assert len(driver_stage.preconditions) == 1, explain
        pre_stage_id = driver_stage.preconditions[0]
        pre_stage = planned[pre_stage_id]
        assert pre_stage.placement == "Worker", explain
        if shuffle_backend == "storage":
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
        props_after_fail = {row.key for row in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
        assert "delta.constraints.positive_id" not in props_after_fail

        spark.sql(f"INSERT OVERWRITE {table} SELECT id + 1 FROM range(0, 4, 1, {num_partitions})")
        before_ok = max_job_id(observer_spark, session_id)
        spark.sql(alter_sql)
        _stages, ok_tasks = stages_and_tasks_since(observer_spark, session_id, before_ok)
        alter_job = max(t.job_id for t in ok_tasks)
        job_tasks = [t for t in ok_tasks if t.job_id == alter_job]
        assert all(t.status == "SUCCEEDED" for t in job_tasks), job_tasks
        assert_causal_stage_ordering(job_tasks, {driver_stage.stage_id: [pre_stage_id]})

        props_after_ok = {row.key for row in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
        assert "delta.constraints.positive_id" in props_after_ok
        with pytest.raises(PySparkException, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
            spark.sql(f"INSERT INTO {table} VALUES (0)")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@LAKEHOUSE_FORMATS
def test_lakehouse_truncate_table_distributed_barrier_ordering(
    spark, observer_spark, session_id, tmp_path, table_format, writer_op, commit_op
):
    table = f"t7_{table_format}_truncate_barrier"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING {table_format} LOCATION '{loc}'")
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1), (2), (3)")
        truncate_sql = f"TRUNCATE TABLE {table}"
        truncate_explain = spark.sql(f"EXPLAIN CODEGEN {truncate_sql}").first().plan
        planned_truncate = parse_distributed_plan(truncate_explain)
        assert len(planned_truncate) >= 2, truncate_explain
        expected_preconditions = [[] for _ in range(len(planned_truncate) - 1)] + [[len(planned_truncate) - 2]]
        expected_stages = (
            [
                ("Driver", "Pipelined", 1, []),
                ("Worker", "Pipelined", 1, [0]),
            ]
            if table_format == "iceberg"
            else None
        )
        verify_write_execution(
            spark,
            observer_spark,
            session_id,
            truncate_sql,
            writer_op=writer_op,
            commit_op=commit_op,
            expected_stages=expected_stages,
            expected_preconditions=expected_preconditions,
            expect_writer=False,
            commit_stage_index=-2,
        )
        assert read_ids(spark, table) == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
