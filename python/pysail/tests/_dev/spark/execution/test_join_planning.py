# SPDX-License-Identifier: Apache-2.0

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import Row
from pyspark.sql.types import LongType, StructField, StructType

from pysail.testing.spark.session import spark_connect_server
from pysail.testing.spark.utils.plan import normalize_plan_text

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail physical optimizer configuration")


@pytest.fixture(scope="module")
def remote():
    with spark_connect_server(
        envs={"SAIL_MODE": "local-cluster", "SAIL_OPTIMIZER__PREFER_HASH_JOIN": "false"}
    ) as server:
        yield server.remote


@pytest.mark.timeout(30)
@pytest.mark.yamlsnapshot(group="plan")
def test_explain_prepares_sort_merge_join_inputs(spark, snapshot):
    left = spark.range(0, 4, 1, 4).withColumnRenamed("id", "left_key")
    right = spark.range(0, 4, 2, 4).withColumnRenamed("id", "right_key")
    query = left.join(right, left.left_key == right.right_key, "left").orderBy("left_key")

    assert query.collect() == [
        Row(left_key=0, right_key=0),
        Row(left_key=1, right_key=None),
        Row(left_key=2, right_key=2),
        Row(left_key=3, right_key=None),
    ]
    assert query.schema == StructType(
        [StructField("left_key", LongType(), False), StructField("right_key", LongType(), True)]
    )
    assert normalize_plan_text(query._explain_string()) == snapshot  # noqa: SLF001


@pytest.mark.timeout(60)
@pytest.mark.parametrize("ansi", ["true", "false"])
def test_sort_merge_join_projected_short_circuit_predicates(spark, tmp_path, ansi):
    left_path = tmp_path / f"smj_l_{ansi}.parquet"
    right_path = tmp_path / f"smj_r_{ansi}.parquet"
    pq.write_table(
        pa.table(
            {
                "id": pa.array([1, 2, 3, 4], type=pa.int32()),
                "k": pa.array([1, 2, 3, 4], type=pa.int32()),
                "ok": pa.array([True, True, False, True], type=pa.bool_()),
            }
        ),
        left_path,
    )
    pq.write_table(
        pa.table(
            {
                "id": pa.array([1, 2, 3, 4], type=pa.int32()),
                "k": pa.array([1, 2, 3, 4], type=pa.int32()),
                "ok_null": pa.array([False, True, False, True], type=pa.bool_()),
                "s": pa.array(["bad", "2", "bad", "4"], type=pa.string()),
            }
        ),
        right_path,
    )

    old_ansi = spark.conf.get("spark.sql.ansi.enabled")
    spark.conf.set("spark.sql.ansi.enabled", ansi)
    spark.read.parquet(str(left_path)).createOrReplaceTempView("smj_sc_l")
    spark.read.parquet(str(right_path)).createOrReplaceTempView("smj_sc_r")
    try:
        or_query = (
            "SELECT l.id AS lid, r.id AS rid "
            "FROM smj_sc_l l LEFT JOIN smj_sc_r r "
            "ON l.k = r.k AND ((NOT r.ok_null) OR CAST(r.s AS INT) > 0) "
            "ORDER BY lid"
        )
        assert "SortMergeJoinExec" in spark.sql(f"EXPLAIN {or_query}").first()[0]
        assert [(r.lid, r.rid) for r in spark.sql(or_query).collect()] == [
            (1, 1),
            (2, 2),
            (3, 3),
            (4, 4),
        ]

        volatile_query = (
            "SELECT l.id AS lid, r.id AS rid "
            "FROM smj_sc_l l LEFT JOIN smj_sc_r r "
            "ON l.k = r.k AND (l.ok AND rand() >= 0.0) "
            "ORDER BY lid"
        )
        assert "SortMergeJoinExec" in spark.sql(f"EXPLAIN {volatile_query}").first()[0]
        assert [(r.lid, r.rid) for r in spark.sql(volatile_query).collect()] == [
            (1, 1),
            (2, 2),
            (3, None),
            (4, 4),
        ]

        # Distributed local-cluster round-trip of ShortCircuitCaseExpr preserving non-nullability.
        case_df = spark.sql(
            "SELECT id, CASE WHEN ok_null AND CAST(s AS INT) > 0 THEN CAST(s AS INT) ELSE -1 END AS r "
            "FROM smj_sc_r ORDER BY id"
        )
        assert [(r.id, r.r) for r in case_df.collect()] == [(1, -1), (2, 2), (3, -1), (4, 4)]
        assert case_df.schema["r"].nullable is False
    finally:
        spark.conf.set("spark.sql.ansi.enabled", old_ansi)
        spark.catalog.dropTempView("smj_sc_l")
        spark.catalog.dropTempView("smj_sc_r")
