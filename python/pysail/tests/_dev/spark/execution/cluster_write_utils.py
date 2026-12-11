# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from collections.abc import Iterable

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
    preconditions: list[int] = field(default_factory=list)


def _parse_int_list(raw: str | None) -> list[int]:
    if raw is None:
        return []
    assert raw.startswith("["), f"Expected bracketed stage list, got {raw!r}"
    assert raw.endswith("]"), f"Expected bracketed stage list, got {raw!r}"
    inner = raw[1:-1].strip()
    if not inner:
        return []
    return [int(item.strip()) for item in inner.split(",")]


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
               CAST(partition AS BIGINT) AS partition,
               CAST(attempt AS BIGINT) AS attempt,
               status,
               created_at,
               stopped_at
        FROM system.execution.tasks
        WHERE session_id = :id AND CAST(job_id AS BIGINT) > :prev
        ORDER BY job_id, stage, partition, attempt
        """,
        args={"id": session_id, "prev": prev_job_id},
    ).collect()
    return stages, tasks


def job_and_task_attempts_since(observer_spark, session_id: str, prev_job_id: int):
    jobs = observer_spark.sql(
        """
        SELECT CAST(job_id AS BIGINT) AS job_id,
               status,
               created_at,
               stopped_at
        FROM system.execution.jobs
        WHERE session_id = :id AND CAST(job_id AS BIGINT) > :prev
        ORDER BY job_id
        """,
        args={"id": session_id, "prev": prev_job_id},
    ).collect()
    stages, tasks = stages_and_tasks_since(observer_spark, session_id, prev_job_id)
    return jobs, stages, tasks


def assert_causal_stage_ordering(tasks, preconditions_by_stage: dict[int, list[int]]) -> None:
    for stage_id, preconditions in preconditions_by_stage.items():
        if not preconditions:
            continue
        dep_tasks = [t for t in tasks if t.stage == stage_id]
        assert dep_tasks, f"Expected task rows for dependent stage {stage_id}, got {tasks}"
        min_dep_created = min(t.created_at for t in dep_tasks)
        for pre_stage in preconditions:
            pre_tasks = [t for t in tasks if t.stage == pre_stage]
            assert pre_tasks, f"Expected task rows for precondition stage {pre_stage}, got {tasks}"
            assert all(t.stopped_at is not None for t in pre_tasks), pre_tasks
            max_pre_stopped = max(t.stopped_at for t in pre_tasks)
            assert max_pre_stopped <= min_dep_created, (
                f"Precondition stage {pre_stage} stopped at {max_pre_stopped}, "
                f"after dependent stage {stage_id} created at {min_dep_created}: {tasks}"
            )


def assert_failed_precondition_gated_stages(
    observer_spark,
    session_id: str,
    prev_job_id: int,
    *,
    precondition_stage_ids: int | Iterable[int],
    gated_stages: list[int],
) -> None:
    pre_stages = {precondition_stage_ids} if isinstance(precondition_stage_ids, int) else set(precondition_stage_ids)
    assert pre_stages, "Expected at least one precondition stage"

    jobs, _stages, tasks = job_and_task_attempts_since(observer_spark, session_id, prev_job_id)
    assert jobs, f"Expected admitted runtime job after {prev_job_id}, but zero jobs were recorded"
    failed_job = jobs[-1]
    assert failed_job.job_id > prev_job_id, jobs
    assert failed_job.status == "FAILED", jobs

    job_tasks = [t for t in tasks if t.job_id == failed_job.job_id]
    pre_tasks = [t for t in job_tasks if t.stage in pre_stages]
    assert pre_tasks, f"Expected precondition stage {sorted(pre_stages)} task row(s), got {job_tasks}"
    assert any(t.status == "FAILED" for t in pre_tasks), pre_tasks

    assert gated_stages, "Expected at least one gated downstream stage"
    for stage_id in gated_stages:
        stage_tasks = [t for t in job_tasks if t.stage == stage_id]
        assert stage_tasks == [], f"Expected 0 task rows for gated stage {stage_id}, got {stage_tasks}"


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
                if key in {
                    "inputs",
                    "preconditions",
                    "group",
                    "mode",
                    "partitions",
                    "distribution",
                    "placement",
                }:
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
                preconditions=_parse_int_list(headers.get("preconditions")),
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
    expected_preconditions: list[list[int]] | None = None,
    expect_writer: bool = True,
    commit_stage_index: int = -1,
) -> list[PlannedStage]:
    explain_text = spark.sql(f"EXPLAIN CODEGEN {sql}").first().plan
    planned_stages = parse_distributed_plan(explain_text)

    if expected_preconditions is not None:
        actual_preconditions = [s.preconditions for s in planned_stages]
        assert actual_preconditions == expected_preconditions, (actual_preconditions, explain_text)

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

    preconditions_by_stage = {s.stage_id: s.preconditions for s in planned_stages if s.preconditions}
    if preconditions_by_stage:
        assert_causal_stage_ordering(job_tasks, preconditions_by_stage)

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


def ctas_stage_preconditions(shuffle_backend: str) -> list[list[int]]:
    if shuffle_backend == "storage":
        return [[], [0], [0], [0]]
    if shuffle_backend in {"celeborn", "flight"}:
        return [[], [0], [0]]
    msg = f"unsupported shuffle backend: {shuffle_backend}"
    raise ValueError(msg)
