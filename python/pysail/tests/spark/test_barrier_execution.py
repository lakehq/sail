# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING

import pyspark.sql.functions as F  # noqa: N812
import pytest
from pyspark.errors import PySparkException
from pyspark.sql.types import LongType

from pysail.testing.spark.utils.sql import escape_sql_string_literal

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Tests Sail local-mode BarrierExec execution ordering")


def _register_recording_udf(spark, prefix: str, calls_dir: Path, *, nondeterministic: bool = False) -> str:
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


def test_local_failing_precondition_prevents_range_sampling_subqueries_ctes_and_file_delete(spark, tmp_path):
    suffix = uuid.uuid4().hex[:8]
    conflict_view = f"local_barrier_conflict_view_{suffix}"
    csv_dir = tmp_path / "local_csv_fail_dir"
    csv_dir.mkdir(parents=True, exist_ok=True)
    preexisting = csv_dir / "preexisting.csv"
    preexisting.write_text("999\n")
    csv_loc = escape_sql_string_literal(csv_dir.as_uri())

    delta_dir = tmp_path / "local_delta_fail_dir"
    delta_loc = escape_sql_string_literal(delta_dir.as_uri())

    calls_dir = tmp_path / "local_fail_calls"
    marker_udf = _register_recording_udf(spark, "local_marker", calls_dir)
    nondet_udf = _register_recording_udf(spark, "local_nondet", calls_dir, nondeterministic=True)

    spark.sql(f"CREATE VIEW {conflict_view} AS SELECT 1 AS id")
    try:
        failing_queries = [
            (
                f"CREATE OR REPLACE TABLE {conflict_view} USING csv LOCATION '{csv_loc}' "
                f"AS SELECT /*+ REPARTITION_BY_RANGE(4, id) */ {marker_udf}(id) AS id, "
                f"100 DIV id AS bad FROM range(0, 8, 1, 4)"
            ),
            (
                f"CREATE OR REPLACE TABLE {conflict_view} USING csv LOCATION '{csv_loc}' "
                f"AS SELECT {marker_udf}(id) AS id, 100 DIV id AS bad FROM range(0, 8, 1, 4)"
            ),
            (
                f"CREATE OR REPLACE TABLE {conflict_view} USING csv LOCATION '{csv_loc}' "
                f"AS SELECT /*+ REPARTITION_BY_RANGE(4, x) */ * FROM ("
                f"SELECT (SELECT {marker_udf}(max(id)) + max(100 DIV id) FROM range(0, 4, 1, 2)) AS x "
                f"FROM range(0, 4, 1, 2))"
            ),
            (
                f"CREATE OR REPLACE TABLE {conflict_view} USING csv LOCATION '{csv_loc}' "
                f"AS SELECT * FROM ("
                f"SELECT (SELECT {marker_udf}(max(id)) + max(100 DIV id) FROM range(0, 4, 1, 2)) AS x "
                f"FROM range(0, 4, 1, 2))"
            ),
            (
                f"CREATE TABLE {conflict_view} USING delta LOCATION '{delta_loc}' AS "
                f"WITH cte AS ("
                f"SELECT {nondet_udf}(id) AS id, "
                f"(SELECT {marker_udf}(max(x)) FROM range(0, 4, 1, 2) AS s(x)) AS sub, "
                f"100 DIV id AS bad "
                f"FROM (SELECT /*+ REPARTITION_BY_RANGE(4, id) */ {marker_udf}(id) AS id FROM range(0, 8, 1, 4))"
                f") SELECT * FROM cte UNION ALL SELECT * FROM cte"
            ),
        ]

        for sql in failing_queries:
            with pytest.raises(PySparkException, match=r"(?i)already exists") as exc_info:
                spark.sql(sql)
            lowered = str(exc_info.value).lower()
            assert "divide" not in lowered, exc_info.value
            assert "by zero" not in lowered, exc_info.value
            assert preexisting.read_text() == "999\n"
            assert list(calls_dir.iterdir()) == []
            assert not delta_dir.exists() or not any(delta_dir.rglob("*"))
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {conflict_view}")


def test_local_csv_replace_deletes_before_subquery_and_range_sampling(spark, tmp_path):
    suffix = uuid.uuid4().hex[:8]
    table = f"local_csv_replace_barrier_{suffix}"
    csv_dir = tmp_path / "local_csv_ok_dir"
    csv_dir.mkdir(parents=True, exist_ok=True)
    preexisting = csv_dir / "preexisting.csv"
    preexisting.write_text("999\n")
    csv_loc = escape_sql_string_literal(csv_dir.as_uri())

    calls_dir = tmp_path / "local_csv_ok_calls"
    calls_dir.mkdir(parents=True, exist_ok=True)
    udf_name = f"local_assert_deleted_{uuid.uuid4().hex[:8]}"

    def assert_deleted(val: int | None) -> int | None:
        if preexisting.exists():
            msg = f"Expected FileDeleteExec to delete {preexisting} before subquery and range sampling"
            raise AssertionError(msg)
        if val is not None:
            (calls_dir / f"{val}_{uuid.uuid4().hex}").write_text(str(val))
        return val

    spark.udf.register(udf_name, F.udf(assert_deleted, LongType()))
    try:
        spark.sql(
            f"CREATE OR REPLACE TABLE {table} USING csv LOCATION '{csv_loc}' "
            f"AS SELECT /*+ REPARTITION_BY_RANGE(4, id) */ {udf_name}(id) AS id, "
            f"(SELECT {udf_name}(max(x)) FROM range(0, 4, 1, 2) AS s(x)) AS m "
            f"FROM range(0, 4, 1, 4)"
        )
        assert not preexisting.exists()
        assert len(list(calls_dir.iterdir())) >= 5

        rows = spark.sql(f"SELECT CAST(id AS BIGINT) AS id, CAST(m AS BIGINT) AS m FROM {table} ORDER BY id").collect()
        assert [(r.id, r.m) for r in rows] == [(0, 3), (1, 3), (2, 3), (3, 3)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_local_shared_cte_with_inner_and_outer_range_repartition_and_subquery(spark, tmp_path):
    suffix = uuid.uuid4().hex[:8]
    t_inner = f"local_cte_range_inner_{suffix}"
    t_both = f"local_cte_range_both_{suffix}"
    inner_loc = escape_sql_string_literal((tmp_path / t_inner).as_uri())
    both_loc = escape_sql_string_literal((tmp_path / t_both).as_uri())

    inner_calls = tmp_path / "local_cte_inner_calls"
    both_calls = tmp_path / "local_cte_both_calls"
    inner_udf = _register_recording_udf(spark, "local_cte_inner_nondet", inner_calls, nondeterministic=True)
    both_udf = _register_recording_udf(spark, "local_cte_both_nondet", both_calls, nondeterministic=True)

    try:
        spark.sql(
            f"CREATE TABLE {t_inner} USING delta LOCATION '{inner_loc}' AS "
            f"WITH cte AS ("
            f"SELECT {inner_udf}(id) AS id, (SELECT max(x) FROM range(0, 4, 1, 2) AS s(x)) AS m "
            f"FROM (SELECT /*+ REPARTITION_BY_RANGE(4, id) */ id FROM range(0, 2, 1, 4))"
            f") SELECT * FROM cte UNION ALL SELECT * FROM cte"
        )
        assert sorted(int(p.read_text()) for p in inner_calls.iterdir()) == [0, 1]
        assert sorted((r.id, r.m) for r in spark.table(t_inner).collect()) == [
            (0, 3),
            (0, 3),
            (1, 3),
            (1, 3),
        ]

        spark.sql(
            f"CREATE TABLE {t_both} USING delta LOCATION '{both_loc}' AS "
            f"WITH cte AS ("
            f"SELECT {both_udf}(id) AS id, (SELECT max(x) FROM range(0, 4, 1, 2) AS s(x)) AS m "
            f"FROM (SELECT /*+ REPARTITION_BY_RANGE(4, id) */ id FROM range(0, 2, 1, 4))"
            f") SELECT /*+ REPARTITION_BY_RANGE(3, id) */ id, m "
            f"FROM (SELECT * FROM cte UNION ALL SELECT * FROM cte)"
        )
        assert sorted(int(p.read_text()) for p in both_calls.iterdir()) == [0, 1]
        assert sorted((r.id, r.m) for r in spark.table(t_both).collect()) == [
            (0, 3),
            (0, 3),
            (1, 3),
            (1, 3),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {t_inner}")
        spark.sql(f"DROP TABLE IF EXISTS {t_both}")


def test_local_multi_partition_noop_range_repartition_shrink(spark):
    suffix = uuid.uuid4().hex[:8]
    t_sql = f"local_noop_range_sql_{suffix}"
    t_df = f"local_noop_range_df_{suffix}"
    try:
        spark.sql(
            f"CREATE TABLE {t_sql} USING noop AS SELECT /*+ REPARTITION_BY_RANGE(4, id) */ id FROM range(0, 2, 1, 4)"
        )
        assert spark.catalog.tableExists(t_sql)

        spark.range(0, 2, 1, 4).repartitionByRange(4, "id").write.format("noop").saveAsTable(t_df)
        assert spark.catalog.tableExists(t_df)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {t_sql}")
        spark.sql(f"DROP TABLE IF EXISTS {t_df}")
