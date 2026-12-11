# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

from __future__ import annotations

import re
from dataclasses import dataclass

import pytest

_STAGE_HEADER_RE = re.compile(r"^=== stage (\d+) ===$", re.MULTILINE)

LAKEHOUSE_FORMATS = pytest.mark.parametrize(
    ("table_format", "writer_op", "commit_op"),
    [
        ("delta", "DeltaWriterExec", "DeltaCommitExec"),
        ("iceberg", "IcebergWriterExec", "IcebergCommitExec"),
    ],
)


@dataclass(frozen=True)
class NonLakehouseWriteCase:
    table_format: str
    schema_ddl: str
    partition_clause: str
    insert_row_sql: str
    insert_empty_sql: str
    writer_op: str
    commit_op: str


NON_LAKEHOUSE_FORMATS = pytest.mark.parametrize(
    "case",
    [
        pytest.param(
            NonLakehouseWriteCase(
                table_format="parquet",
                schema_ddl="id BIGINT",
                partition_clause="",
                insert_row_sql="VALUES (42)",
                insert_empty_sql="SELECT CAST(1 AS BIGINT) AS id WHERE false",
                writer_op="ParquetWriteExec",
                commit_op="FileWriteCommitExec",
            ),
            id="parquet",
        ),
        pytest.param(
            NonLakehouseWriteCase(
                table_format="csv",
                schema_ddl="id BIGINT, p INT",
                partition_clause="PARTITIONED BY (p)",
                insert_row_sql="VALUES (42, 1)",
                insert_empty_sql="SELECT CAST(1 AS BIGINT) AS id, CAST(1 AS INT) AS p WHERE false",
                writer_op="StagedFileWriteExec",
                commit_op="StagedFileWriteCommitExec",
            ),
            id="csv",
        ),
    ],
)


@dataclass(frozen=True)
class PlannedStage:
    stage_id: int
    placement: str
    mode: str
    partitions: int
    body: str


def server_session_id(observer_spark, spark) -> str:
    rows = observer_spark.sql(
        "SELECT session_id FROM system.session.sessions WHERE client_session_id = :id",
        args={"id": spark.session_id},
    ).collect()
    assert len(rows) == 1
    return rows[0].session_id


def max_job_id(observer_spark, session_id: str) -> int:
    row = observer_spark.sql(
        "SELECT COALESCE(MAX(CAST(job_id AS BIGINT)), -1) AS max_job FROM system.execution.jobs WHERE session_id = :id",
        args={"id": session_id},
    ).first()
    return int(row.max_job)


def stages_and_tasks_since(observer_spark, session_id: str, prev_job_id: int):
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


def parse_distributed_plan(explain_text: str) -> list[PlannedStage]:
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


def verify_write_execution(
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
) -> list[PlannedStage]:
    explain_text = spark.sql(f"EXPLAIN CODEGEN {sql}").first().plan
    planned_stages = parse_distributed_plan(explain_text)

    writer_stages = [s for s in planned_stages if writer_op in s.body]
    if expect_writer:
        assert writer_stages, f"Expected {writer_op} in Worker stage:\n{explain_text}"
        assert all(s.placement == "Worker" for s in writer_stages), explain_text
    else:
        assert not writer_stages, f"Unexpected {writer_op} in plan:\n{explain_text}"

    expected_commit_stage = planned_stages[commit_stage_index]
    commit_stages = [s for s in planned_stages if commit_op in s.body]
    assert [s.stage_id for s in commit_stages] == [expected_commit_stage.stage_id], explain_text
    assert expected_commit_stage.placement == "Driver", explain_text

    before_job = max_job_id(observer_spark, session_id)
    spark.sql(sql)
    stages, tasks = stages_and_tasks_since(observer_spark, session_id, before_job)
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

    return planned_stages


def read_ids(spark, table: str) -> list[int]:
    return [r.id for r in spark.sql(f"SELECT id FROM {table} ORDER BY id").collect()]


def single_stage_write_topology(shuffle_backend: str, writer_partitions: int) -> list[tuple[str, str, int, list[int]]]:
    if shuffle_backend == "storage":
        return [
            ("Worker", "Pipelined", writer_partitions, []),
            ("Worker", "Blocking", 1, [0]),
            ("Driver", "Pipelined", 1, [1]),
        ]
    if shuffle_backend == "celeborn":
        return [
            ("Worker", "Blocking", writer_partitions, []),
            ("Driver", "Pipelined", 1, [0]),
        ]
    if shuffle_backend == "flight":
        return [
            ("Worker", "Pipelined", writer_partitions, []),
            ("Driver", "Pipelined", 1, [0]),
        ]
    msg = f"unsupported shuffle backend: {shuffle_backend}"
    raise ValueError(msg)


def ctas_write_topology(shuffle_backend: str) -> list[tuple[str, str, int, list[int]]]:
    if shuffle_backend == "storage":
        return [
            ("Driver", "Pipelined", 1, []),
            ("Worker", "Pipelined", 1, []),
            ("Worker", "Blocking", 1, [1]),
            ("Driver", "Pipelined", 1, [0, 2]),
        ]
    if shuffle_backend == "celeborn":
        return [
            ("Driver", "Pipelined", 1, []),
            ("Worker", "Blocking", 1, []),
            ("Driver", "Pipelined", 1, [0, 1]),
        ]
    if shuffle_backend == "flight":
        return [
            ("Driver", "Pipelined", 1, []),
            ("Worker", "Pipelined", 1, []),
            ("Driver", "Pipelined", 1, [0, 1]),
        ]
    msg = f"unsupported shuffle backend: {shuffle_backend}"
    raise ValueError(msg)
