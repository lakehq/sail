# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import re
from dataclasses import dataclass

import pytest

from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail local-cluster mode only")

_STAGE_HEADER_RE = re.compile(r"^=== stage (\d+) ===$", re.MULTILINE)


@dataclass(frozen=True)
class PlannedStage:
    stage_id: int
    placement: str
    mode: str
    partitions: int
    body: str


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
    rows = observer_spark.sql(
        "SELECT session_id FROM system.session.sessions WHERE client_session_id = :id",
        args={"id": spark.session_id},
    ).collect()
    assert len(rows) == 1
    return rows[0].session_id


def _max_job_id(observer_spark, session_id: str) -> int:
    row = observer_spark.sql(
        "SELECT COALESCE(MAX(CAST(job_id AS BIGINT)), -1) AS max_job FROM system.execution.jobs WHERE session_id = :id",
        args={"id": session_id},
    ).first()
    return int(row.max_job)


def _stages_and_tasks_since(observer_spark, session_id: str, prev_job_id: int):
    stages = observer_spark.sql(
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
    tasks = observer_spark.sql(
        """
        SELECT CAST(job_id AS BIGINT) AS job_id,
               CAST(stage AS BIGINT) AS stage,
               status
        FROM system.execution.tasks
        WHERE session_id = :id AND CAST(job_id AS BIGINT) > :prev
        ORDER BY job_id, stage
        """,
        args={"id": session_id, "prev": prev_job_id},
    ).collect()
    return stages, tasks


def _parse_distributed_plan(explain_text: str) -> list[PlannedStage]:
    marker = "== Distributed Plan =="
    assert marker in explain_text, f"Missing {marker!r} in EXPLAIN CODEGEN output:\n{explain_text}"
    distributed = explain_text.split(marker, maxsplit=1)[1]
    matches = list(_STAGE_HEADER_RE.finditer(distributed))
    assert matches, f"No stage headers found in Distributed Plan:\n{distributed}"

    stages: list[PlannedStage] = []
    for idx, match in enumerate(matches):
        stage_id = int(match.group(1))
        start = match.end()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(distributed)
        lines = [line for line in distributed[start:end].splitlines() if line.strip()]

        headers: dict[str, str] = {}
        body_start = 0
        for line_idx, line in enumerate(lines):
            if "=" in line and not line.startswith(" "):
                key, value = line.split("=", maxsplit=1)
                if key in {"inputs", "group", "mode", "partitions", "distribution", "placement"}:
                    headers[key] = value.strip()
                    body_start = line_idx + 1
                    continue
            break

        stages.append(
            PlannedStage(
                stage_id=stage_id,
                placement=headers["placement"],
                mode=headers["mode"],
                partitions=int(headers["partitions"]),
                body="\n".join(lines[body_start:]),
            )
        )

    assert [s.stage_id for s in stages] == list(range(len(stages))), stages
    return stages


def _verify_write_execution(
    spark,
    observer_spark,
    session_id: str,
    sql: str,
    *,
    writer_op: str,
    commit_op: str,
    expected_stages: list[tuple[str, str, int, list[int]]] | None = None,
    expect_writer: bool = True,
    commit_stage_index: int = -1,
) -> tuple[list[PlannedStage], list]:
    explain_text = spark.sql(f"EXPLAIN CODEGEN {sql}").first().plan
    planned_stages = _parse_distributed_plan(explain_text)

    writer_stages = [s for s in planned_stages if writer_op in s.body]
    if expect_writer:
        assert writer_stages, f"Expected {writer_op} in Worker stage:\n{explain_text}"
        assert all(s.placement == "Worker" for s in writer_stages), explain_text
        assert not any(writer_op in s.body for s in planned_stages if s.placement == "Driver"), explain_text
    else:
        assert not writer_stages, f"Unexpected {writer_op} in plan:\n{explain_text}"

    expected_commit_stage = planned_stages[commit_stage_index]
    commit_stages = [s for s in planned_stages if commit_op in s.body]
    assert [s.stage_id for s in commit_stages] == [expected_commit_stage.stage_id], explain_text
    assert expected_commit_stage.placement == "Driver", explain_text

    before_job = _max_job_id(observer_spark, session_id)
    spark.sql(sql)
    stages, tasks = _stages_and_tasks_since(observer_spark, session_id, before_job)
    assert stages, f"No execution stages recorded for SQL: {sql}"

    write_job = max(s.job_id for s in stages)
    job_stages = [s for s in stages if s.job_id == write_job]
    job_tasks = [t for t in tasks if t.job_id == write_job]

    assert len(job_stages) == len(planned_stages), (job_stages, planned_stages)
    for actual, planned in zip(job_stages, planned_stages, strict=True):
        assert (actual.stage, actual.placement, actual.mode, actual.partitions) == (
            planned.stage_id,
            planned.placement,
            planned.mode,
            planned.partitions,
        ), (job_stages, planned_stages)

    assert job_tasks, f"No execution tasks recorded for job {write_job}"
    assert all(t.status == "SUCCEEDED" for t in job_tasks), job_tasks

    if expected_stages is not None:
        actual_topology = [(s.placement, s.mode, s.partitions, list(s.input_stages)) for s in job_stages]
        assert actual_topology == expected_stages, (actual_topology, explain_text)

    return planned_stages, job_stages


def _single_stage_write_topology(shuffle_backend: str, writer_partitions: int) -> list[tuple[str, str, int, list[int]]]:
    if shuffle_backend == "storage":
        return [
            ("Worker", "Pipelined", writer_partitions, []),
            ("Worker", "Blocking", 1, [0]),
            ("Driver", "Pipelined", 1, [1]),
        ]
    return [
        ("Worker", "Pipelined", writer_partitions, []),
        ("Driver", "Pipelined", 1, [0]),
    ]


@pytest.mark.parametrize(
    ("table_format", "writer_op", "commit_op"),
    [
        ("delta", "DeltaWriterExec", "DeltaCommitExec"),
        ("iceberg", "IcebergWriterExec", "IcebergCommitExec"),
    ],
)
def test_single_partition_lakehouse_writes_separate_worker_and_driver_stages(
    spark, observer_spark, session_id, shuffle_backend, tmp_path, table_format, writer_op, commit_op
):
    table = f"{table_format}_single_partition_writes"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING {table_format} LOCATION '{loc}'")
    try:
        _verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"INSERT INTO {table} VALUES (42)",
            writer_op=writer_op,
            commit_op=commit_op,
            expected_stages=_single_stage_write_topology(shuffle_backend, 1),
        )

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
            _verify_write_execution(
                spark,
                observer_spark,
                session_id,
                op_sql,
                writer_op=writer_op,
                commit_op=commit_op,
                expected_stages=repartition_1p_expected,
            )

        rows = [r.id for r in spark.sql(f"SELECT id FROM {table} ORDER BY id").collect()]
        assert rows == [0, 1, 2, 3, 4, 5, 6, 7, 42, 100, 101, 102, 103, 104, 105, 106, 107]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_iceberg_metadata_only_commits_stay_on_driver(spark, observer_spark, session_id, tmp_path):
    table = "iceberg_metadata_driver_commits"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING iceberg LOCATION '{loc}'")
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1), (2)")

        _verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"DELETE FROM {table} WHERE false",
            writer_op="IcebergWriterExec",
            commit_op="IcebergCommitExec",
            expected_stages=[("Driver", "Pipelined", 1, [])],
            expect_writer=False,
        )
        assert [r.id for r in spark.sql(f"SELECT id FROM {table} ORDER BY id").collect()] == [1, 2]

        _verify_write_execution(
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
            expect_writer=False,
            commit_stage_index=0,
        )
        assert spark.sql(f"SELECT id FROM {table}").collect() == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("table_format", "writer_op", "commit_op"),
    [
        ("delta", "DeltaWriterExec", "DeltaCommitExec"),
        ("iceberg", "IcebergWriterExec", "IcebergCommitExec"),
    ],
)
def test_single_partition_ctas_and_insert_overwrite(
    spark, observer_spark, session_id, tmp_path, table_format, writer_op, commit_op
):
    table = f"{table_format}_single_partition_ctas"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    try:
        _verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"CREATE TABLE {table} USING {table_format} LOCATION '{loc}' AS SELECT 1 AS id",
            writer_op=writer_op,
            commit_op=commit_op,
        )
        assert [r.id for r in spark.sql(f"SELECT id FROM {table} ORDER BY id").collect()] == [1]

        _verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"INSERT OVERWRITE {table} VALUES (99)",
            writer_op=writer_op,
            commit_op=commit_op,
        )
        assert [r.id for r in spark.sql(f"SELECT id FROM {table} ORDER BY id").collect()] == [99]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("table_format", "writer_op", "commit_op"),
    [
        ("delta", "DeltaWriterExec", "DeltaCommitExec"),
        ("iceberg", "IcebergWriterExec", "IcebergCommitExec"),
    ],
)
def test_single_partition_row_level_dml_separates_worker_and_driver(
    spark, observer_spark, session_id, tmp_path, table_format, writer_op, commit_op
):
    table = f"{table_format}_single_partition_dml"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING {table_format} LOCATION '{loc}'")
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1), (2), (3)")

        _verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"UPDATE {table} SET id = id + 10 WHERE id = 2",
            writer_op=writer_op,
            commit_op=commit_op,
        )
        assert [r.id for r in spark.sql(f"SELECT id FROM {table} ORDER BY id").collect()] == [
            1,
            3,
            12,
        ]

        _verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"DELETE FROM {table} WHERE id = 1",
            writer_op=writer_op,
            commit_op=commit_op,
        )
        assert [r.id for r in spark.sql(f"SELECT id FROM {table} ORDER BY id").collect()] == [3, 12]

        _verify_write_execution(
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
        assert [r.id for r in spark.sql(f"SELECT id FROM {table} ORDER BY id").collect()] == [
            4,
            12,
            30,
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("table_format", "writer_op", "commit_op"),
    [
        ("delta", "DeltaWriterExec", "DeltaCommitExec"),
        ("iceberg", "IcebergWriterExec", "IcebergCommitExec"),
    ],
)
def test_multi_partition_lakehouse_writes_keep_exact_stage_topology(
    spark, observer_spark, session_id, shuffle_backend, tmp_path, table_format, writer_op, commit_op
):
    table = f"{table_format}_multi_partition_writes"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING {table_format} LOCATION '{loc}'")
    try:
        _verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"INSERT INTO {table} SELECT id FROM range(0, 8, 1, 4)",
            writer_op=writer_op,
            commit_op=commit_op,
            expected_stages=_single_stage_write_topology(shuffle_backend, 4),
        )
        rows = [r.id for r in spark.sql(f"SELECT id FROM {table} ORDER BY id").collect()]
        assert rows == list(range(8))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
