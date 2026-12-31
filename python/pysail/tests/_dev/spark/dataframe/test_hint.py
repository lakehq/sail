# SPDX-License-Identifier: Apache-2.0

import uuid

import pyspark.sql.functions as F  # noqa: N812
import pytest
from pyspark.errors import AnalysisException, IllegalArgumentException, ParseException
from pyspark.sql import Row
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from pysail.testing.spark.utils.common import is_jvm_spark
from pysail.testing.spark.utils.plan import normalize_plan_text


@pytest.fixture
def hint_config(spark):
    values = {
        "spark.sql.shuffle.partitions": "3",
        "spark.sql.adaptive.enabled": "false",
        "spark.sql.autoBroadcastJoinThreshold": "-1",
    }
    previous = {key: spark.conf.get(key) for key in values}
    for key, value in values.items():
        spark.conf.set(key, value)
    try:
        yield
    finally:
        for key, value in previous.items():
            spark.conf.set(key, value)


@pytest.fixture
def hint_tables(spark, hint_config):  # noqa: ARG001
    left = spark.range(0, 12, 1, 3).selectExpr("id AS a", "id % 4 AS k")
    right = spark.range(0, 4, 1, 2).selectExpr("id AS b")
    left.createOrReplaceTempView("hint_left")
    right.createOrReplaceTempView("hint_right")
    try:
        yield left, right
    finally:
        spark.catalog.dropTempView("hint_left")
        spark.catalog.dropTempView("hint_right")


# Ported from Spark 3 (3.5.9): pyspark/sql/tests/connect/test_parity_dataframe.py,
# DataFrameParityTests.test_extended_hint_types; checks the API without Catalyst plan text.
@pytest.mark.parametrize(
    "parameters", [(1.2345,), ("what",), (["itworks1", "itworks2"],), (1.2345, "what", ["itworks"])]
)
def test_unknown_hint_accepts_parameters_and_preserves_rows(spark, parameters):
    df = spark.range(12)
    hinted = df.hint("my awesome hint", *parameters)
    assert isinstance(hinted, type(df))
    assert hinted.schema == df.schema
    assert hinted.orderBy("id").collect() == df.orderBy("id").collect()


# Ported from Spark 3 (3.5.9): pyspark/sql/tests/connect/test_parity_dataframe.py,
# DataFrameParityTests.test_extended_hint_types; checks the API without Catalyst plan text.
@pytest.mark.parametrize("parameters", [[], ["foo", "bar"]])
def test_hint_accepts_list_parameters(spark, parameters):
    df = spark.range(12)
    assert isinstance(df.hint("broadcast", parameters), type(df))


@pytest.mark.parametrize(
    "hint",
    [
        "BROADCAST",
        "broadcastjoin",
        "MapJoin",
        "MERGE",
        "mergejoin",
        "SHUFFLE_MERGE",
        "SHUFFLE_HASH",
    ],
)
@pytest.mark.parametrize("sql", [False, True])
def test_join_hints_preserve_results_and_schema(spark, hint_tables, hint, sql):
    left, right = hint_tables
    expected = left.join(right, (left.k == right.b) & (left.a > right.b))
    if sql:
        result = spark.sql(f"SELECT /*+ {hint}(l) */ * FROM hint_left l JOIN hint_right r ON l.k = r.b AND l.a > r.b")  # noqa: S608
    else:
        result = left.hint(hint).join(right, (left.k == right.b) & (left.a > right.b))
    assert result.schema == expected.schema
    assert sorted(result.collect()) == sorted(expected.collect())
    aliases = {"BROADCASTJOIN": "BROADCAST", "MAPJOIN": "BROADCAST", "MERGEJOIN": "MERGE", "SHUFFLE_MERGE": "MERGE"}
    if not is_jvm_spark() and (canonical := aliases.get(hint.upper())):
        if sql:
            canonical_result = spark.sql(
                f"SELECT /*+ {canonical}(l) */ * FROM hint_left l JOIN hint_right r ON l.k = r.b AND l.a > r.b"  # noqa: S608
            )
        else:
            canonical_result = left.hint(canonical).join(right, (left.k == right.b) & (left.a > right.b))
        assert normalize_plan_text(result._explain_string()) == normalize_plan_text(canonical_result._explain_string())  # noqa: SLF001


@pytest.mark.parametrize("hint", ["BROADCAST", "MERGE", "SHUFFLE_HASH"])
@pytest.mark.parametrize("how", ["left", "right", "full", "left_semi", "left_anti"])
def test_join_hints_with_outer_and_existence_joins(spark, hint_config, hint, how):  # noqa: ARG001
    left = spark.createDataFrame([(None,), (1,), (2,), (2,)], "k int")
    right = spark.createDataFrame([(None,), (2,), (3,)], "k int")
    expected = left.join(right, "k", how)
    result = left.join(right.hint(hint), "k", how)
    assert result.schema == expected.schema
    assert sorted(result.collect(), key=repr) == sorted(expected.collect(), key=repr)


@pytest.mark.parametrize("hint", ["BROADCAST", "MERGE", "SHUFFLE_HASH"])
def test_join_hints_non_equi_and_null_safe(spark, hint_config, hint):  # noqa: ARG001
    left = spark.createDataFrame([(None,), (1,), (2,)], "a int")
    right = spark.createDataFrame([(None,), (2,), (3,)], "b int")
    for condition in [left.a < right.b, left.a.eqNullSafe(right.b)]:
        expected = left.join(right, condition)
        result = left.hint(hint).join(right, condition)
        assert result.schema == expected.schema
        assert sorted(result.collect(), key=repr) == sorted(expected.collect(), key=repr)


@pytest.mark.parametrize("hint", ["BROADCAST", "MERGE", "SHUFFLE_HASH"])
def test_join_hint_preserves_duplicate_matches_and_unmatched_rows(spark, hint_config, hint):  # noqa: ARG001
    result = spark.sql(
        f"""
        SELECT /*+ {hint}(r) */ l.x, r.y
        FROM VALUES (NULL, 1), (1, 2), (1, 2), (1, 6), (2, 7) l(k, x)
        LEFT JOIN VALUES (NULL, 3), (1, 4), (1, 5), (1, 0) r(k, y)
        ON l.k <=> r.k AND l.x < r.y
        ORDER BY l.x, r.y
        """  # noqa: S608
    )
    assert result.schema == StructType([StructField("x", IntegerType(), False), StructField("y", IntegerType(), True)])
    assert result.collect() == [(1, 3), (2, 4), (2, 4), (2, 5), (2, 5), (6, None), (7, None)]


@pytest.mark.parametrize("parameter", [1, 1.5, True, [1, 2]])
def test_join_hint_rejects_non_relation_parameters(spark, parameter):
    with pytest.raises(AnalysisException):
        spark.range(4).hint("broadcast", parameter).collect()


@pytest.mark.skipif(is_jvm_spark(), reason="Sail physical plans")
@pytest.mark.yamlsnapshot(group="plan")
def test_join_hint_strategy_precedence_and_scope(spark, hint_tables, snapshot):  # noqa: ARG001
    hints = [
        "BROADCAST(l)",
        "BROADCAST(r)",
        "BROADCAST(l, r)",
        "MERGE(l)",
        "SHUFFLE_HASH(l)",
        "SHUFFLE_HASH(r)",
        "MERGE(l), BROADCAST(r)",
        "SHUFFLE_HASH(l), MERGE(r)",
        "MERGE(l), BROADCAST(l)",
        "BROADCAST(l), MERGE(l)",
        "BROADCAST(hint_left)",
        "BROADCAST(missing)",
    ]
    plans = {}
    for hint in hints:
        query = spark.sql(f"SELECT /*+ {hint} */ l.a, r.b FROM hint_left l JOIN hint_right r ON l.k = r.b")  # noqa: S608
        assert len(query.collect()) == 12
        plans[hint] = normalize_plan_text(query._explain_string())  # noqa: SLF001
    for relation in ["c", "hint_left"]:
        query = spark.sql(
            f"WITH c AS (SELECT * FROM hint_left) SELECT /*+ BROADCAST({relation}) */ c.a, r.b FROM c JOIN hint_right r ON c.k = r.b"  # noqa: S608
        )
        plans[f"cte: {relation}"] = normalize_plan_text(query._explain_string())  # noqa: SLF001
    query = spark.sql("SELECT /*+ MERGE(hint_left) */ a, b FROM hint_left JOIN hint_right ON k = b")
    assert sorted(query.collect()) == [Row(a=i, b=i % 4) for i in range(12)]
    plans["unaliased temporary view"] = normalize_plan_text(query._explain_string())  # noqa: SLF001
    assert plans == snapshot


@pytest.mark.skipif(is_jvm_spark(), reason="Sail physical plans")
@pytest.mark.yamlsnapshot(group="plan")
def test_dataframe_join_hint_survives_unary_operators(spark, hint_tables, snapshot):  # noqa: ARG001
    left, right = hint_tables
    plans = {}
    for hint in ["BROADCAST", "MERGE", "SHUFFLE_HASH"]:
        hinted = left.hint("BROADCAST").filter("a > 2").hint(hint).select("k", "a")
        result = hinted.join(right, hinted.k == right.b).select("a", "b")
        assert sorted(result.collect()) == [Row(a=i, b=i % 4) for i in range(3, 12)]
        plans[hint] = normalize_plan_text(result._explain_string())  # noqa: SLF001
    assert plans == snapshot


@pytest.mark.parametrize("sql", [False, True])
@pytest.mark.parametrize("with_count", [False, True])
def test_range_hint_orders_partition_boundaries(spark, hint_config, sql, with_count):  # noqa: ARG001
    source = spark.range(0, 48, 1, 4).selectExpr("id", "id % 12 AS k")
    if sql:
        source.createOrReplaceTempView("range_hint_source")
        try:
            count = "3, " if with_count else ""
            result = spark.sql(f"SELECT /*+ REPARTITION_BY_RANGE({count}k) */ * FROM range_hint_source")  # noqa: S608
            schema = result.schema
            rows = result.select("id", "k", F.spark_partition_id().alias("pid")).collect()
        finally:
            spark.catalog.dropTempView("range_hint_source")
    else:
        result = source.hint("REPARTITION_BY_RANGE", *([3, "k"] if with_count else ["k"]))
        schema = result.schema
        rows = result.select("id", "k", F.spark_partition_id().alias("pid")).collect()
    assert schema == source.schema
    assert sorted(row.id for row in rows) == list(range(48))
    groups = {pid: [row.k for row in rows if row.pid == pid] for pid in range(3)}
    assert all(groups.values())
    assert max(groups[0]) < min(groups[1]) <= max(groups[1]) < min(groups[2])


def test_range_hint_recovers_columns_and_keeps_null_peers_together(spark, hint_config):  # noqa: ARG001
    source = spark.createDataFrame(
        [(None, "a", 0), (None, "a", 1), (1, "b", 2), (1, "c", 3), (2, "a", 4)], "k int, s string, v int"
    )
    result = source.select("v").hint("REPARTITION_BY_RANGE", 3, "k", "s")
    rows = result.select("v", F.spark_partition_id().alias("pid")).collect()
    assert result.columns == ["v"]
    assert sorted(row.v for row in rows) == list(range(5))
    pids = {row.v: row.pid for row in rows}
    assert pids[0] == pids[1]
    assert [pids[i] for i in range(5)] == sorted(pids.values())


@pytest.mark.parametrize("count", [0, 1, 7])
def test_range_hint_empty_and_equal_keys(spark, hint_config, count):  # noqa: ARG001
    source = spark.range(count).selectExpr("id", "CAST(NULL AS STRING) AS k")
    result = source.hint("REPARTITION_BY_RANGE", 3, "k")
    assert result.schema == source.schema
    rows = result.select("id", F.spark_partition_id().alias("pid")).collect()
    assert sorted(row.id for row in rows) == list(range(count))
    assert len({row.pid for row in rows}) <= 1


@pytest.mark.parametrize("how", ["left", "right", "full", "left_semi", "left_anti"])
def test_merge_hint_with_residual_filter(spark, hint_config, how):  # noqa: ARG001
    left = spark.createDataFrame([(1, 4), (1, 8), (2, 0), (None, 3)], "a int, x int")
    right = spark.createDataFrame([(1, 6), (2, 1), (3, 0)], "b int, y int")
    condition = (left.a == right.b) & (left.x > right.y)
    result = left.hint("MERGE").join(right, condition, how)
    expected = left.join(right, condition, how)
    assert result.schema == expected.schema
    assert sorted(result.collect(), key=repr) == sorted(expected.collect(), key=repr)


@pytest.mark.parametrize("hint", ["REPARTITION_BY_RANGE", "REBALANCE"])
@pytest.mark.parametrize("parameters", [(0, "id"), (-1, "id"), (1.5,), (3, 5), (True,), ("missing",)])
def test_partition_hint_invalid_parameters(spark, hint_config, hint, parameters):  # noqa: ARG001
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    # Spark uses IllegalArgumentException for non-positive counts and AnalysisException for columns.
    with pytest.raises((AnalysisException, IllegalArgumentException)):
        spark.range(12).hint(hint, *parameters).collect()


@pytest.mark.parametrize("parameters", [(), (3,), ("id",), (3, "id")])
def test_rebalance_hint_preserves_rows(spark, hint_config, parameters):  # noqa: ARG001
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    source = spark.range(0, 24, 1, 4)
    result = source.hint("REBALANCE", *parameters)
    assert result.schema == source.schema
    assert sorted(result.collect()) == [Row(id=i) for i in range(24)]


def test_disabled_rebalance_ignores_even_invalid_parameters(spark, hint_config):  # noqa: ARG001
    source = spark.range(0, 12, 1, 3)
    result = source.hint("REBALANCE", "missing", -1)
    assert result.schema == source.schema
    assert sorted(result.collect()) == sorted(source.collect())


def test_disable_hints_skips_resolution(spark, hint_config):  # noqa: ARG001
    old = spark.conf.get("spark.sql.optimizer.disableHints")
    try:
        spark.conf.set("spark.sql.optimizer.disableHints", "true")
        for hint in ["BROADCAST", "REPARTITION", "COALESCE", "REPARTITION_BY_RANGE", "REBALANCE"]:
            assert sorted(spark.range(3).hint(hint, "missing", -1).collect()) == [Row(id=i) for i in range(3)]
    finally:
        spark.conf.set("spark.sql.optimizer.disableHints", old)


def test_join_hint_preserves_sorted_aggregate_and_window_input(spark):
    source = spark.range(0, 5, 1, 1).orderBy(F.desc("id")).hint("BROADCAST")
    assert source.agg(F.first("id"), F.last("id")).first() == (4, 0)
    window = source.selectExpr("id", "first(id) OVER (PARTITION BY 1) AS first_id")
    assert sorted(window.collect()) == [(i, 4) for i in range(5)]


@pytest.mark.parametrize(
    "definition",
    [
        "SELECT /*+ BROADCAST */ id, uuid() AS u FROM range(5)",
        "SELECT /*+ MERGE(r) */ l.id, uuid() AS u FROM range(5) l JOIN range(5) r ON l.id = r.id",
    ],
)
def test_join_hint_preserves_volatile_cte_values(spark, definition):
    rows = spark.sql(f"WITH t AS ({definition}) SELECT a.id FROM t a JOIN t b ON a.u = b.u").collect()  # noqa: S608
    assert sorted(rows) == [(i,) for i in range(5)]


@pytest.mark.parametrize(
    ("expression", "values"),
    [
        ("EXISTS (SELECT /*+ BROADCAST */ 1 FROM range(3) r WHERE r.id = l.id)", [True, True, True, False]),
        ("EXISTS (SELECT /*+ BROADCAST */ count(*) FROM range(3) r WHERE r.id = l.id)", [True] * 4),
        ("l.id IN (SELECT /*+ BROADCAST */ r.id FROM range(3) r WHERE r.id = l.id)", [True, True, True, False]),
        (
            "l.id IN (SELECT /*+ BROADCAST */ count(*) FROM range(3) r WHERE r.id = l.id AND l.id > 0)",
            [True, True, False, False],
        ),
        ("(SELECT /*+ BROADCAST */ max(r.id) FROM range(3) r WHERE r.id = l.id)", [0, 1, 2, None]),
    ],
)
def test_join_hint_preserves_correlated_subquery_results(spark, expression, values):
    rows = spark.sql(f"SELECT l.id, {expression} FROM range(4) l ORDER BY l.id").collect()  # noqa: S608
    assert rows == list(enumerate(values))


def test_join_hint_preserves_filter_exists(spark):
    rows = spark.sql("""
        SELECT id FROM range(4) l
        WHERE EXISTS (SELECT /*+ BROADCAST */ 1 FROM range(3) r WHERE r.id = l.id)
        ORDER BY id
    """).collect()
    assert rows == [(0,), (1,), (2,)]


@pytest.mark.skipif(is_jvm_spark(), reason="Sail physical plans")
@pytest.mark.yamlsnapshot(group="plan")
def test_correlated_exists_hint_targets_the_mark_join(spark, hint_config, snapshot):  # noqa: ARG001
    query = spark.sql("""
        SELECT l.id, EXISTS (
            SELECT /*+ MERGE */ 1 FROM range(3) r
            WHERE r.id = l.id AND r.id IN (SELECT id FROM range(2))
        ) AS matched FROM range(4) l
    """)
    assert sorted(query.collect()) == [(0, True), (1, True), (2, False), (3, False)]
    assert normalize_plan_text(query._explain_string()) == snapshot  # noqa: SLF001


def test_join_hint_allows_predicate_pushdown_and_equijoin_extraction(spark, hint_config, tmp_path):  # noqa: ARG001
    left = spark.range(0, 6).selectExpr("id AS a")
    right = spark.range(2, 8).selectExpr("id AS b")
    equi = left.crossJoin(right).hint("BROADCAST").filter("a = b")
    assert sorted(equi.collect()) == [Row(a=i, b=i) for i in range(2, 6)]
    if not is_jvm_spark():
        plan = equi._explain_string()  # noqa: SLF001
        assert "HashJoinExec" in plan
        assert "CrossJoinExec" not in plan
        assert "NestedLoopJoinExec" not in plan

    path = str(tmp_path / "partitioned_hint_table")
    spark.range(0, 100).selectExpr("id", "id % 5 AS p", "id % 10 AS k").write.partitionBy("p").parquet(path)
    pq_left = spark.read.parquet(path)
    pq_right = spark.range(0, 10).selectExpr("id AS k", "id AS rid")
    pq_left.createOrReplaceTempView("hint_pq_left")
    pq_right.createOrReplaceTempView("hint_pq_right")
    try:
        query = spark.sql("""
            SELECT /*+ BROADCAST(l) */ l.id, r.rid
            FROM hint_pq_left l JOIN hint_pq_right r ON l.k = r.k
            WHERE l.p = 1 AND l.id > 50
        """)
        expected = [Row(id=i, rid=i % 10) for i in range(51, 100) if i % 5 == 1]
        assert sorted(query.collect()) == expected
        if not is_jvm_spark():
            plan = query._explain_string()  # noqa: SLF001
            assert "p=1/" in plan
            for part in [0, 2, 3, 4]:
                assert f"p={part}/" not in plan
    finally:
        spark.catalog.dropTempView("hint_pq_left")
        spark.catalog.dropTempView("hint_pq_right")


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        (
            "SELECT l.id, s.x FROM range(3) l, LATERAL (SELECT /*+ BROADCAST */ l.id + 1 AS x) s ORDER BY l.id",
            [Row(id=0, x=1), Row(id=1, x=2), Row(id=2, x=3)],
        ),
        (
            "SELECT /*+ BROADCAST(s) */ l.id, s.x FROM range(3) l, LATERAL (SELECT l.id + 1 AS x) s ORDER BY l.id",
            [Row(id=0, x=1), Row(id=1, x=2), Row(id=2, x=3)],
        ),
        (
            "SELECT l.id, s.rid FROM range(3) l, LATERAL (SELECT /*+ BROADCAST */ r.id AS rid FROM range(3) r WHERE r.id = l.id) s ORDER BY l.id",
            [Row(id=0, rid=0), Row(id=1, rid=1), Row(id=2, rid=2)],
        ),
        (
            "SELECT /*+ BROADCAST(s) */ l.id, s.rid FROM range(3) l, LATERAL (SELECT r.id AS rid FROM range(3) r WHERE r.id = l.id) s ORDER BY l.id",
            [Row(id=0, rid=0), Row(id=1, rid=1), Row(id=2, rid=2)],
        ),
    ],
)
def test_join_hint_preserves_lateral_subquery_decorrelation(spark, hint_config, query, expected):  # noqa: ARG001
    assert spark.sql(query).collect() == expected


@pytest.mark.skipif(is_jvm_spark(), reason="Sail grouped-domain scalar subquery decorrelation")
def test_join_hint_preserves_grouped_scalar_subquery_decorrelation(spark, hint_config):  # noqa: ARG001
    o = spark.createDataFrame([(1,), (2,), (3,)], "id bigint")
    o2 = spark.createDataFrame([(1,), (2,), (3,)], "id bigint")
    i = spark.createDataFrame([(1, 10), (1, 20), (2, 30)], "k int, v int")
    o.createOrReplaceTempView("hint_grp_o")
    o2.createOrReplaceTempView("hint_grp_o2")
    i.createOrReplaceTempView("hint_grp_i")
    try:
        outer_ineq = spark.sql("""
            SELECT /*+ BROADCAST(o) */ o.id,
                   (SELECT count(*) FROM (
                       SELECT grouping(v) AS g FROM hint_grp_i WHERE k < o.id GROUP BY GROUPING SETS ((k, v), (k))
                   ) t) AS n
            FROM hint_grp_o o JOIN hint_grp_o2 o2 ON o.id = o2.id
            ORDER BY o.id
        """)
        inner_ineq = spark.sql("""
            SELECT o.id,
                   (SELECT /*+ BROADCAST */ count(*) FROM (
                       SELECT grouping(v) AS g FROM hint_grp_i WHERE k < o.id GROUP BY GROUPING SETS ((k, v), (k))
                   ) t) AS n
            FROM hint_grp_o o
            ORDER BY o.id
        """)
        assert outer_ineq.collect() == [Row(id=1, n=0), Row(id=2, n=3), Row(id=3, n=5)]
        assert inner_ineq.collect() == [Row(id=1, n=0), Row(id=2, n=3), Row(id=3, n=5)]

        outer_having = spark.sql("""
            SELECT /*+ BROADCAST(o) */ o.id,
                   (SELECT count(*) FROM (
                       SELECT grouping(v) AS g FROM hint_grp_i WHERE k = o.id
                       GROUP BY GROUPING SETS ((k, v), (k))
                       HAVING grouping(v) = 1 AND o.id > 0
                   ) t) AS n
            FROM hint_grp_o o JOIN hint_grp_o2 o2 ON o.id = o2.id
            ORDER BY o.id
        """)
        inner_having = spark.sql("""
            SELECT o.id,
                   (SELECT /*+ BROADCAST */ count(*) FROM (
                       SELECT grouping(v) AS g FROM hint_grp_i WHERE k = o.id
                       GROUP BY GROUPING SETS ((k, v), (k))
                       HAVING grouping(v) = 1 AND o.id > 0
                   ) t) AS n
            FROM hint_grp_o o
            ORDER BY o.id
        """)
        assert outer_having.collect() == [Row(id=1, n=1), Row(id=2, n=1), Row(id=3, n=0)]
        assert inner_having.collect() == [Row(id=1, n=1), Row(id=2, n=1), Row(id=3, n=0)]

        inner_merge = spark.sql("""
            SELECT o.id,
                   (SELECT /*+ MERGE */ count(*) FROM (
                       SELECT grouping(v) AS g FROM hint_grp_i WHERE k < o.id GROUP BY GROUPING SETS ((k, v), (k))
                   ) t) AS n
            FROM hint_grp_o o
            ORDER BY o.id
        """)
        assert inner_merge.collect() == [Row(id=1, n=0), Row(id=2, n=3), Row(id=3, n=5)]
        assert "SortMergeJoinExec: join_type=Left" in inner_merge._explain_string()  # noqa: SLF001
    finally:
        spark.catalog.dropTempView("hint_grp_o")
        spark.catalog.dropTempView("hint_grp_o2")
        spark.catalog.dropTempView("hint_grp_i")


@pytest.mark.parametrize("op", ["intersect", "intersectAll", "subtract", "exceptAll"])
def test_set_operation_propagates_left_hint_and_drops_right_hint(spark, hint_config, op):  # noqa: ARG001
    a = spark.createDataFrame([(1,), (2,), (2,), (3,)], "id int")
    b = spark.createDataFrame([(2,), (3,), (4,)], "id int")
    c = spark.createDataFrame([(1,), (2,), (3,)], "cid int")

    left_hinted = getattr(a.hint("MERGE"), op)(b).join(c, F.col("id") == F.col("cid"))
    expected = getattr(a, op)(b).join(c, F.col("id") == F.col("cid"))
    assert sorted(left_hinted.collect()) == sorted(expected.collect())
    if not is_jvm_spark():
        plan = left_hinted._explain_string()  # noqa: SLF001
        assert "SortMergeJoinExec: join_type=Inner" in plan
        assert "SortMergeJoinExec: join_type=LeftSemi" not in plan
        assert "SortMergeJoinExec: join_type=RightSemi" not in plan
        assert "SortMergeJoinExec: join_type=LeftAnti" not in plan
        assert "SortMergeJoinExec: join_type=RightAnti" not in plan

    right_hinted = getattr(a, op)(b.hint("MERGE"))
    assert sorted(right_hinted.collect()) == sorted(getattr(a, op)(b).collect())
    if not is_jvm_spark():
        assert "SortMergeJoinExec" not in right_hinted._explain_string()  # noqa: SLF001

    # Named join hints applied *above* the set operation must follow the same contract:
    # left-side relation hint propagates to the outer join; right-side hint is discarded;
    # neither hijacks the synthetic semi/anti join.
    named_left = getattr(a.alias("l"), op)(b.alias("r")).hint("MERGE", "l").join(c, F.col("id") == F.col("cid"))
    assert sorted(named_left.collect()) == sorted(expected.collect())
    if not is_jvm_spark():
        plan = named_left._explain_string()  # noqa: SLF001
        assert "SortMergeJoinExec: join_type=Inner" in plan
        assert "SortMergeJoinExec: join_type=LeftSemi" not in plan
        assert "SortMergeJoinExec: join_type=RightSemi" not in plan
        assert "SortMergeJoinExec: join_type=LeftAnti" not in plan
        assert "SortMergeJoinExec: join_type=RightAnti" not in plan

    named_right = getattr(a.alias("l"), op)(b.alias("r")).hint("MERGE", "r")
    assert sorted(named_right.collect()) == sorted(getattr(a, op)(b).collect())
    if not is_jvm_spark():
        assert "SortMergeJoinExec" not in named_right._explain_string()  # noqa: SLF001

    # Stacked named hints above the set operation: outer hint overrides inner left-side hint.
    stacked = (
        getattr(a.alias("l"), op)(b.alias("r"))
        .hint("MERGE", "l")
        .hint("BROADCAST", "l")
        .join(c, F.col("id") == F.col("cid"))
    )
    assert sorted(stacked.collect()) == sorted(expected.collect())
    if not is_jvm_spark():
        plan = stacked._explain_string()  # noqa: SLF001
        assert "SortMergeJoinExec" not in plan
        assert "HashJoinExec: mode=CollectLeft, join_type=Inner" in plan

    # A named hint targeting a user join nested inside either set-op branch still applies to that inner join.
    left_join_branch = (
        a.alias("x")
        .join(c.alias("y"), F.col("x.id") == F.col("y.cid"))
        .select(F.when(F.col("y.cid") >= 0, F.col("x.id")).otherwise(F.col("y.cid")).alias("id"))
    )
    nested_left = getattr(left_join_branch, op)(b.alias("r")).hint("MERGE", "x")
    assert sorted(nested_left.collect()) == sorted(getattr(left_join_branch, op)(b).collect())
    if not is_jvm_spark():
        plan = nested_left._explain_string()  # noqa: SLF001
        assert "SortMergeJoinExec: join_type=Inner" in plan
        assert "SortMergeJoinExec: join_type=LeftSemi" not in plan
        assert "SortMergeJoinExec: join_type=LeftAnti" not in plan

    right_join_branch = (
        b.alias("x")
        .join(c.alias("y"), F.col("x.id") == F.col("y.cid"))
        .select(F.when(F.col("y.cid") >= 0, F.col("x.id")).otherwise(F.col("y.cid")).alias("id"))
    )
    nested_right = getattr(a.alias("l"), op)(right_join_branch).hint("MERGE", "x")
    assert sorted(nested_right.collect()) == sorted(getattr(a, op)(right_join_branch).collect())
    if not is_jvm_spark():
        plan = nested_right._explain_string()  # noqa: SLF001
        assert "SortMergeJoinExec: join_type=Inner" in plan
        assert "SortMergeJoinExec: join_type=LeftSemi" not in plan
        assert "SortMergeJoinExec: join_type=LeftAnti" not in plan


@pytest.mark.parametrize(
    ("query", "expected", "internal"),
    [
        (
            "SELECT l.id FROM range(6) l WHERE EXISTS (SELECT {} 1 FROM range(3) r WHERE r.id = l.id)",
            [(0,), (1,), (2,)],
            False,
        ),
        (
            "SELECT l.id, EXISTS (SELECT {} 1 FROM range(3) r WHERE r.id = l.id) AS found FROM range(4) l",
            [(0, True), (1, True), (2, True), (3, False)],
            False,
        ),
        ("SELECT l.id FROM range(6) l WHERE l.id IN (SELECT {} r.id FROM range(3) r)", [(0,), (1,), (2,)], False),
        (
            "SELECT l.id FROM range(6) l WHERE (l.id, l.id) IN (SELECT {} r.id, r.id FROM range(3) r)",
            [(0,), (1,), (2,)],
            False,
        ),
        (
            "SELECT l.id, (SELECT {} max(r.id) FROM range(3) r WHERE r.id = l.id) FROM range(4) l",
            [(0, 0), (1, 1), (2, 2), (3, None)],
            False,
        ),
        (
            "SELECT l.id, t.id FROM range(4) l LEFT JOIN LATERAL (SELECT {} id FROM range(3) r WHERE r.id = l.id) t",
            [(0, 0), (1, 1), (2, 2), (3, None)],
            False,
        ),
        (
            "SELECT l.id FROM range(6) l WHERE EXISTS "
            "(SELECT {} 1 FROM range(3) r JOIN range(2) b ON r.id = b.id WHERE r.id = l.id)",
            [(0,), (1,)],
            True,
        ),
    ],
    ids=["exists", "projected-exists", "in", "multi-column-in", "scalar", "lateral", "internal-join"],
)
def test_subquery_hint_propagation(spark, hint_config, query, expected, internal):  # noqa: ARG001
    key = "spark.sql.optimizer.pullHintsIntoSubqueries"
    previous = spark.conf.get(key)
    try:
        plain = spark.sql(query.format(""))
        assert sorted(plain.collect()) == expected
        plans = {}
        for enabled in ("true", "false"):
            spark.conf.set(key, enabled)
            result = spark.sql(query.format("/*+ BROADCAST(b) */" if internal else "/*+ BROADCAST(r) */"))
            assert sorted(result.collect()) == expected
            if not is_jvm_spark():
                plans[enabled] = normalize_plan_text(result._explain_string())  # noqa: SLF001
        if not is_jvm_spark():
            unhinted = normalize_plan_text(plain._explain_string())  # noqa: SLF001
            assert plans["true"] != unhinted
            assert plans["false"] == (plans["true"] if internal else unhinted)
    finally:
        spark.conf.set(key, previous)


@pytest.mark.parametrize("case_sensitive", [False, True])
def test_join_hint_matches_unicode_alias(spark, hint_config, case_sensitive):  # noqa: ARG001
    key = "spark.sql.caseSensitive"
    previous = spark.conf.get(key)
    try:
        spark.conf.set(key, str(case_sensitive).lower())
        query = "SELECT {} * FROM range(3) `ü` JOIN range(4) r ON `ü`.id = r.id"
        result = spark.sql(query.format("/*+ MERGE(`Ü`) */"))
        assert sorted(result.collect()) == [(0, 0), (1, 1), (2, 2)]
        if not is_jvm_spark():
            exact = spark.sql(query.format("/*+ MERGE(`ü`) */"))
            unhinted = spark.sql(query.format(""))
            expected = unhinted if case_sensitive else exact
            assert normalize_plan_text(result._explain_string()) == normalize_plan_text(expected._explain_string())  # noqa: SLF001
            assert normalize_plan_text(exact._explain_string()) != normalize_plan_text(unhinted._explain_string())  # noqa: SLF001
    finally:
        spark.conf.set(key, previous)


@pytest.mark.parametrize(
    ("inner", "condition"),
    [("WHERE s.id = l.id", ""), ("", "ON l.id = r.id")],
    ids=["correlated", "uncorrelated"],
)
@pytest.mark.yamlsnapshot(group="plan")
def test_lateral_join_hint_scope(spark, hint_config, snapshot, inner, condition):  # noqa: ARG001
    # Spark resolves the right input in a separate scope. The hint on l
    # reaches the next join and the subquery supplies its own broadcast hint.
    result = spark.sql(
        f"""
        SELECT /*+ MERGE(l, r) */ l.id AS a, r.id AS b, t.id AS c
        FROM range(5) l
        LEFT JOIN LATERAL (SELECT /*+ BROADCAST */ id FROM range(3) s {inner}) r {condition}
        JOIN range(4) t ON l.id = t.id
        """  # noqa: S608
    )
    assert sorted(result.collect()) == [(0, 0, 0), (1, 1, 1), (2, 2, 2), (3, None, 3)]
    if not is_jvm_spark():
        assert normalize_plan_text(result._explain_string()) == snapshot  # noqa: SLF001


@pytest.mark.skipif(is_jvm_spark(), reason="Sail physical plans")
def test_join_hint_scope_stops_at_unaliased_derived_table(spark, hint_tables):  # noqa: ARG001
    unaliased = spark.sql(
        "SELECT /*+ MERGE(l) */ * FROM (SELECT l.a, r.b FROM hint_left l JOIN hint_right r ON l.k = r.b)"
    )
    assert len(unaliased.collect()) == 12
    assert "SortMergeJoinExec" not in unaliased._explain_string()  # noqa: SLF001

    parenthesized = spark.sql("SELECT /*+ MERGE(l) */ l.a, r.b FROM (hint_left l JOIN hint_right r ON l.k = r.b)")
    assert len(parenthesized.collect()) == 12
    assert "SortMergeJoinExec" in parenthesized._explain_string()  # noqa: SLF001

    lateral = spark.sql(
        "SELECT /*+ MERGE(r) */ l.id, s.rid FROM range(3) l, LATERAL (SELECT r.id AS rid FROM range(3) r WHERE r.id = l.id) s"
    )
    assert sorted(lateral.collect()) == [Row(id=0, rid=0), Row(id=1, rid=1), Row(id=2, rid=2)]
    assert "SortMergeJoinExec" not in lateral._explain_string()  # noqa: SLF001


@pytest.mark.parametrize("hint", ["BROADCAST", "MERGE", "SHUFFLE_HASH"])
def test_join_hint_preserves_correlated_having_subqueries(spark, hint_config, hint):  # noqa: ARG001
    outer_only = spark.sql(
        f"SELECT o.id, (SELECT /*+ {hint} */ sum(i.id) FROM range(3) i HAVING o.id > 0) AS s FROM range(3) o ORDER BY o.id"  # noqa: S608
    )
    assert outer_only.collect() == [Row(id=0, s=None), Row(id=1, s=3), Row(id=2, s=3)]

    agg_having = spark.sql(
        f"SELECT o.id, (SELECT /*+ {hint} */ sum(i.id) FROM range(3) i HAVING sum(i.id) > o.id) AS s FROM range(4) o ORDER BY o.id"  # noqa: S608
    )
    assert agg_having.collect() == [Row(id=0, s=3), Row(id=1, s=3), Row(id=2, s=3), Row(id=3, s=None)]

    projected_in = spark.sql(
        f"SELECT o.id, o.id IN (SELECT /*+ {hint} */ sum(i.id) FROM range(3) i HAVING o.id > 0) AS m FROM range(4) o ORDER BY o.id"  # noqa: S608
    )
    assert projected_in.collect() == [
        Row(id=0, m=False),
        Row(id=1, m=False),
        Row(id=2, m=False),
        Row(id=3, m=True),
    ]


def test_join_hint_preserves_fromless_correlated_scalar_subquery(spark, hint_config):  # noqa: ARG001
    bare = spark.sql("SELECT l.id, (SELECT /*+ BROADCAST */ l.id) AS v FROM range(3) l ORDER BY l.id")
    assert bare.collect() == [Row(id=0, v=0), Row(id=1, v=1), Row(id=2, v=2)]

    struct_field = spark.sql(
        "SELECT l.id, (SELECT /*+ BROADCAST */ l.s.a) AS v FROM (SELECT id, struct(id AS a) AS s FROM range(3)) l ORDER BY l.id"
    )
    assert struct_field.collect() == [Row(id=0, v=0), Row(id=1, v=1), Row(id=2, v=2)]


@pytest.mark.yamlsnapshot(group="plan")
@pytest.mark.parametrize(
    ("expression", "expected"),
    [
        (
            "max(r.id) FROM range(4) r WHERE r.id <= l.id AND r.id IN (SELECT id FROM range(3)) AND r.id > 0",
            [None, 1, 2, 2, 2],
        ),
        (
            "count(*) FROM range(4) r WHERE r.id = l.id AND EXISTS (SELECT 1 FROM range(3) z WHERE z.id = r.id)",
            [1, 1, 1, 0, 0],
        ),
        (
            "max(r.id) FROM range(4) r WHERE r.id <= l.id AND (r.id IN (SELECT id FROM range(3)) OR r.id = 3)",
            [0, 1, 2, 3, 3],
        ),
        (
            "max(r.id) FROM range(4) r WHERE r.id = l.id AND "
            "(EXISTS (SELECT /*+ SHUFFLE_HASH(s) */ 1 FROM range(2) s WHERE s.id = r.id) OR l.id = 3)",
            [0, 1, None, 3, None],
        ),
        (
            "count(*) FROM range(4) r WHERE r.id = l.id AND (r.id IN (SELECT id FROM range(2)) OR l.id = 3)",
            [1, 1, 0, 1, 0],
        ),
        (
            "count(*) FROM range(4) r WHERE r.id = l.id AND r.id > (SELECT min(id) FROM range(3))",
            [0, 1, 1, 1, 0],
        ),
        (
            "count(*) FROM range(0, 4, 1, 1) r WHERE r.id = l.id AND rand(42) > 0.4 "
            "AND r.id > (SELECT min(id) FROM range(3))",
            [0, 1, 1, 0, 0],
        ),
        (
            "count(*) FROM range(0, 4, 1, 1) r WHERE r.id = l.id AND r.id > (SELECT min(id) FROM range(3)) "
            "AND rand(42) > 0.4",
            [0, 1, 1, 1, 0],
        ),
        (
            "max(r.id) FROM range(4) r WHERE r.id <= l.id HAVING count(*) > (SELECT min(id) FROM range(3))",
            [0, 1, 2, 3, 3],
        ),
        (
            "max(r.id) + (SELECT min(id) FROM range(3)) FROM range(4) r WHERE r.id = l.id",
            [0, 1, 2, 3, None],
        ),
    ],
    ids=[
        "in",
        "exists",
        "in-or",
        "exists-outer-or",
        "in-outer-or",
        "scalar",
        "seeded",
        "seeded-last",
        "having",
        "projection",
    ],
)
def test_scalar_subquery_hint_with_nested_predicate(spark, hint_config, snapshot, expression, expected):  # noqa: ARG001
    def query(hint):
        return spark.sql(f"SELECT l.id, (SELECT /*+ {hint} */ {expression}) AS n FROM range(5) l")  # noqa: S608

    unnamed, named = query("MERGE"), query("MERGE(r)")
    assert sorted(unnamed.collect()) == sorted(named.collect()) == list(enumerate(expected))
    if not is_jvm_spark():
        plan = normalize_plan_text(unnamed._explain_string())  # noqa: SLF001
        assert plan == snapshot
        assert normalize_plan_text(named._explain_string()) == plan  # noqa: SLF001


@pytest.mark.yamlsnapshot(group="plan")
def test_exists_hint_with_seeded_and_nested_predicates(spark, hint_config, snapshot):  # noqa: ARG001
    def query(hint):
        return spark.sql(f"""
            SELECT l.id FROM range(5) l WHERE EXISTS (
                SELECT /*+ {hint} */ 1 FROM range(0, 4, 1, 1) r
                WHERE r.id = l.id AND rand(42) > 0.4 AND EXISTS (SELECT 1 FROM range(3) s WHERE s.id = r.id)
            )
        """)  # noqa: S608

    unnamed, named = query("MERGE"), query("MERGE(r)")
    assert sorted(unnamed.collect()) == sorted(named.collect()) == [(0,), (1,), (2,)]
    if not is_jvm_spark():
        plan = normalize_plan_text(unnamed._explain_string())  # noqa: SLF001
        assert plan == snapshot
        assert normalize_plan_text(named._explain_string()) == plan  # noqa: SLF001


@pytest.mark.yamlsnapshot(group="plan")
def test_not_in_hint_with_embedded_membership(spark, hint_config, snapshot):  # noqa: ARG001
    def query(hint):
        return spark.sql(f"""
            SELECT o.id FROM range(5) o WHERE o.id NOT IN (
                SELECT /*+ {hint} */ r.id FROM range(4) r
                WHERE r.id = o.id AND (r.id IN (SELECT /*+ BROADCAST */ id FROM range(2)) OR o.id = 3)
            )
        """)  # noqa: S608

    unnamed, named = query("MERGE"), query("MERGE(r)")
    assert sorted(unnamed.collect()) == sorted(named.collect()) == [(2,), (4,)]
    if not is_jvm_spark():
        plan = normalize_plan_text(unnamed._explain_string())  # noqa: SLF001
        assert plan == snapshot
        assert normalize_plan_text(named._explain_string()) == plan  # noqa: SLF001


@pytest.mark.parametrize(
    ("derived", "condition"),
    [
        (
            "a.id FROM t a WHERE EXISTS (SELECT /*+ SHUFFLE_HASH(b) */ 1 FROM range(2) b WHERE a.id = b.id)",
            "l.id = r.id",
        ),
        (
            "a.id, EXISTS (SELECT /*+ SHUFFLE_HASH(b) */ 1 FROM range(2) b WHERE a.id = b.id) AS k FROM t a",
            "l.id = r.id AND l.k",
        ),
        (
            "a.id, (SELECT /*+ SHUFFLE_HASH(b) */ max(id) FROM range(2) b WHERE a.id = b.id) AS k FROM t a",
            "l.k = r.id",
        ),
    ],
    ids=["filter", "mark", "scalar"],
)
def test_named_hint_skips_subquery_joins(spark, hint_config, derived, condition):  # noqa: ARG001
    def query(outer_hint, inner_hint):
        return spark.sql(f"""
            WITH t AS (SELECT id FROM range(4))
            SELECT {outer_hint} l.id, r.id
            FROM (SELECT {inner_hint} {derived}) l JOIN t r ON {condition}
        """)  # noqa: S608

    result = query("", "/*+ MERGE(a) */")
    assert sorted(result.collect()) == [(0, 0), (1, 1)]
    if not is_jvm_spark():
        direct = query("/*+ MERGE(l) */", "")
        assert normalize_plan_text(result._explain_string()) == normalize_plan_text(direct._explain_string())  # noqa: SLF001


def test_scalar_subquery_domain_hint_targeting(spark, hint_config):  # noqa: ARG001
    non_equi = spark.sql(
        "SELECT o.id, (SELECT /*+ MERGE */ count(*) FROM range(5) i WHERE i.id < o.id) AS n FROM range(4) o ORDER BY o.id"
    )
    assert non_equi.collect() == [Row(id=0, n=0), Row(id=1, n=1), Row(id=2, n=2), Row(id=3, n=3)]
    if not is_jvm_spark():
        assert "SortMergeJoinExec: join_type=Left" in non_equi._explain_string()  # noqa: SLF001

    limit_one = spark.sql(
        "SELECT o.id, (SELECT /*+ MERGE */ i.id FROM range(5) i WHERE i.id % 2 = o.id % 2 ORDER BY i.id DESC LIMIT 1) AS v FROM range(4) o ORDER BY o.id"
    )
    assert limit_one.collect() == [Row(id=0, v=4), Row(id=1, v=3), Row(id=2, v=4), Row(id=3, v=3)]
    if not is_jvm_spark():
        plan = limit_one._explain_string()  # noqa: SLF001
        assert "SortMergeJoinExec: join_type=Left" in plan
        assert "SortMergeJoinExec: join_type=Inner" not in plan

    unhinted = spark.sql(
        "SELECT o.id, (SELECT count(*) FROM range(5) i WHERE i.id < o.id) AS n FROM range(4) o ORDER BY o.id"
    )
    outer_hinted = spark.sql(
        "SELECT /*+ BROADCAST(o) */ o.id, (SELECT count(*) FROM range(5) i WHERE i.id < o.id) AS n FROM range(4) o ORDER BY o.id"
    )
    assert outer_hinted.collect() == [Row(id=0, n=0), Row(id=1, n=1), Row(id=2, n=2), Row(id=3, n=3)]
    if not is_jvm_spark():
        assert normalize_plan_text(outer_hinted._explain_string()) == normalize_plan_text(unhinted._explain_string())  # noqa: SLF001


@pytest.mark.parametrize("hint", ["BROADCAST", "MERGE", "SHUFFLE_HASH"])
def test_join_hint_preserves_order_through_left_semi_and_anti_joins(spark, hint_config, hint):  # noqa: ARG001
    semi = (
        spark.range(0, 6, 1, 1)
        .orderBy(F.desc("id"))
        .hint(hint)
        .join(spark.range(0, 4, 1, 1), "id", "left_semi")
        .agg(F.first("id"), F.last("id"))
    )
    assert semi.first() == (3, 0)
    if not is_jvm_spark() and hint == "MERGE":
        assert "SortMergeJoinExec" in semi._explain_string()  # noqa: SLF001

    anti = (
        spark.range(0, 6, 1, 1)
        .orderBy(F.desc("id"))
        .hint(hint)
        .join(spark.range(0, 2, 1, 1), "id", "left_anti")
        .agg(F.first("id"), F.last("id"))
    )
    assert anti.first() == (5, 2)
    if not is_jvm_spark() and hint == "MERGE":
        assert "SortMergeJoinExec" in anti._explain_string()  # noqa: SLF001


@pytest.mark.parametrize("hint", ["BROADCAST", "MERGE", "SHUFFLE_HASH"])
def test_join_hint_preserves_order_in_correlated_limit_one_scalar_subquery(spark, hint_config, hint):  # noqa: ARG001
    query = spark.sql(f"""
        SELECT o.id,
               (SELECT /*+ {hint} */ i.a
                FROM (SELECT id AS a FROM range(0, 50000, 1, 8)) i
                WHERE i.a % 10 = o.id
                ORDER BY i.a * 10 DESC
                LIMIT 1) AS v
        FROM range(10) o
        ORDER BY o.id
    """)  # noqa: S608
    assert query.collect() == [Row(id=i, v=49990 + i) for i in range(10)]


@pytest.mark.parametrize("hint", ["BROADCAST", "MERGE", "SHUFFLE_HASH"])
def test_join_hint_preserves_derived_table_order_in_correlated_limit(spark, hint_config, hint):  # noqa: ARG001
    sql = """
        SELECT o.id,
               (SELECT {hint} i.a
                FROM (SELECT id AS a FROM range(0, 50000, 1, 8) ORDER BY id * 10 DESC) i
                WHERE i.a % 10 = o.id
                LIMIT 1) AS v
        FROM range(10) o
        ORDER BY o.id
    """
    # Spark can discard the derived table's sort because LIMIT is in the outer query block.
    expected = spark.sql(sql.format(hint="")).collect()
    if not is_jvm_spark():
        assert expected == [Row(id=i, v=49990 + i) for i in range(10)]
    assert spark.sql(sql.format(hint=f"/*+ {hint} */")).collect() == expected


def test_join_hint_preserves_scalar_subquery_reuse(spark, hint_config):  # noqa: ARG001
    @F.udf(returnType=StringType())
    def hint_rand_udf(_x):
        return uuid.uuid4().hex

    hint_rand_udf = hint_rand_udf.asNondeterministic()
    spark.udf.register("hint_rand_udf", hint_rand_udf)
    # Spark requires nondeterministic expressions to be projected before aggregation.
    subquery = """
        SELECT first(v) FROM (
            SELECT /*+ MERGE(a) */ hint_rand_udf(a.id) AS v FROM range(5) a JOIN range(5) b ON a.id = b.id
        )
    """
    same = spark.sql(f"SELECT ({subquery}) = ({subquery}) AS eq")
    assert same.collect() == [Row(eq=True)]

    case_in = spark.sql("""
        SELECT l.id
        FROM range(6) l
        WHERE CASE
            WHEN l.id > 2 THEN l.id IN (SELECT /*+ MERGE(a) */ a.id FROM range(5) a JOIN range(5) b ON a.id = b.id)
            ELSE l.id IN (SELECT /*+ MERGE(a) */ a.id FROM range(5) a JOIN range(5) b ON a.id = b.id)
        END
        ORDER BY l.id
    """)
    assert case_in.collect() == [Row(id=i) for i in range(5)]
    if not is_jvm_spark():
        assert case_in._explain_string().count("SortMergeJoinExec") == 1  # noqa: SLF001


def test_eliminated_constant_join_does_not_leak_hint_to_outer_join(spark, hint_tables, tmp_path):  # noqa: ARG001
    path = str(tmp_path / "const_stats")
    spark.range(0, 5).write.parquet(path)
    spark.read.parquet(path).createOrReplaceTempView("hint_const_stats")
    try:
        query = spark.sql("""
            SELECT sub.a, r.b
            FROM (
                SELECT /*+ MERGE(a) */ a.a, a.k
                FROM hint_left a CROSS JOIN (SELECT min(id) AS m FROM hint_const_stats) s
                WHERE a.a >= s.m
            ) sub JOIN hint_right r ON sub.k = r.b
        """)
        expected = [Row(a=i, b=i % 4) for i in range(12)]
        assert sorted(query.collect()) == expected
        if not is_jvm_spark():
            assert "SortMergeJoinExec" not in query._explain_string()  # noqa: SLF001
    finally:
        spark.catalog.dropTempView("hint_const_stats")


def test_rebalance_hint_does_not_recover_unprojected_columns(spark, hint_tables):
    left, _ = hint_tables
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    with pytest.raises(AnalysisException):
        spark.sql("SELECT /*+ REBALANCE(3, k) */ a FROM hint_left").collect()
    with pytest.raises(AnalysisException):
        left.select("a").hint("REBALANCE", 3, "k").collect()


def test_join_hint_accepts_spark_attribute_name_strings(spark, hint_tables):
    left, right = hint_tables
    df = (
        left.alias("my-left")
        .join(right.alias("r"), F.col("`my-left`.k") == F.col("r.b"))
        .select(F.col("`my-left`.a"), F.col("r.b"))
        .hint("MERGE", "my-left")
    )
    expected = [Row(a=i, b=i % 4) for i in range(12)]
    assert sorted(df.collect()) == expected
    if not is_jvm_spark():
        assert "SortMergeJoinExec" in df._explain_string()  # noqa: SLF001

    sql_df = spark.sql(
        "SELECT /*+ MERGE('my-left') */ `my-left`.a, r.b FROM hint_left AS `my-left` JOIN hint_right AS r ON `my-left`.k = r.b"
    )
    assert sorted(sql_df.collect()) == expected
    if not is_jvm_spark():
        assert "SortMergeJoinExec" in sql_df._explain_string()  # noqa: SLF001

    for unmatched in ["no such table", "", "``"]:
        res = left.hint("BROADCAST", unmatched)
        assert sorted(res.collect()) == sorted(left.collect())

    for malformed in ["`unclosed", "a.", ".a", "a..b", "`a`."]:
        with pytest.raises(AnalysisException):
            left.hint("BROADCAST", malformed).collect()


def test_union_strips_branch_join_hint_even_when_other_branch_is_empty(spark, hint_config):  # noqa: ARG001
    c = spark.range(0, 8, 1, 2).selectExpr("id AS ck")
    df = (
        spark.range(0, 4, 1, 2)
        .selectExpr("id AS k")
        .hint("MERGE")
        .union(spark.range(4, 8, 1, 2).selectExpr("id AS k").filter("false"))
        .join(c, F.col("k") == F.col("ck"))
    )
    assert sorted(df.collect()) == [Row(k=i, ck=i) for i in range(4)]
    if not is_jvm_spark():
        assert "SortMergeJoinExec" not in df._explain_string()  # noqa: SLF001

    sql_df = spark.sql("""
        SELECT u.k, c.id
        FROM (
            SELECT /*+ MERGE */ id AS k FROM range(0, 4, 1, 2)
            UNION ALL
            SELECT id AS k FROM range(4, 8, 1, 2) WHERE false
        ) u JOIN range(0, 8, 1, 2) c ON u.k = c.id
    """)
    assert sorted(sql_df.collect()) == [Row(k=i, id=i) for i in range(4)]
    if not is_jvm_spark():
        assert "SortMergeJoinExec" not in sql_df._explain_string()  # noqa: SLF001

    named_above_union = (
        spark.range(0, 4, 1, 2)
        .selectExpr("id AS k")
        .alias("l")
        .union(spark.range(4, 8, 1, 2).selectExpr("id AS k").filter("false"))
        .hint("MERGE", "l")
        .join(c, F.col("k") == F.col("ck"))
    )
    assert sorted(named_above_union.collect()) == [Row(k=i, ck=i) for i in range(4)]
    if not is_jvm_spark():
        assert "SortMergeJoinExec" not in named_above_union._explain_string()  # noqa: SLF001


@pytest.mark.parametrize(
    "query",
    [
        """
        SELECT sub.a, c.b
        FROM (
            SELECT /*+ MERGE(a) */ a.a, a.k
            FROM hint_left a LEFT JOIN (SELECT b FROM hint_right WHERE false) b ON a.k = b.b
        ) sub JOIN hint_right c ON sub.k = c.b
        """,
        """
        SELECT sub.k, c.b
        FROM (
            SELECT /*+ MERGE(a) */ DISTINCT a.k
            FROM hint_left a LEFT JOIN hint_right b ON a.k = b.b
        ) sub JOIN hint_right c ON sub.k = c.b
        """,
        """
        SELECT sub.a, c.b
        FROM (
            SELECT /*+ MERGE(a) */ a.a, a.k
            FROM hint_left a LEFT JOIN (SELECT DISTINCT b FROM hint_right) b ON a.k = b.b
        ) sub JOIN hint_right c ON sub.k = c.b
        """,
    ],
)
def test_eliminated_logical_join_does_not_leak_hint_to_outer_join(spark, hint_tables, query):  # noqa: ARG001
    result = spark.sql(query)
    assert len(result.collect()) > 0
    if not is_jvm_spark():
        assert "SortMergeJoinExec" not in result._explain_string()  # noqa: SLF001


@pytest.mark.skipif(is_jvm_spark(), reason="Sail physical plans")
def test_non_equi_outer_broadcast_both_sides_builds_unpreserved_side(spark, hint_tables):  # noqa: ARG001
    query = spark.sql("""
        SELECT /*+ BROADCAST(b, a) */ b.b, a.a
        FROM hint_right b LEFT JOIN hint_left a ON b.b < a.a
    """)
    expected = [Row(b=b, a=a) for b in range(4) for a in range(12) if b < a]
    assert sorted(query.collect()) == sorted(expected)
    assert "NestedLoopJoinExec: join_type=Right" in query._explain_string()  # noqa: SLF001


@pytest.mark.parametrize(
    "hint",
    [
        "BROADCAST",
        "MERGE",
        "SHUFFLE_HASH",
        "REBALANCE",
        "REBALANCE(2)",
        "REPARTITION_BY_RANGE(2, a)",
        "REPARTITION(2)",
        "REPARTITION(2, b)",
        "COALESCE(1)",
    ],
)
def test_hints_with_grouping_sort_orders(spark, hint_config, hint):  # noqa: ARG001
    expected = [
        Row(a=1, g=0),
        Row(a=2, g=0),
        Row(a=None, g=1),
        Row(a=1, g=1),
        Row(a=2, g=1),
    ]
    base_df = spark.sql(
        f"""
        SELECT /*+ {hint} */ a, grouping(b) AS g
        FROM VALUES (1, 2), (2, 1) AS t(a, b)
        GROUP BY ROLLUP(a, b)
        ORDER BY grouping(b), a
    """  # noqa: S608
    )
    assert base_df.collect() == expected

    omitted_df = spark.sql(
        f"""
        SELECT /*+ {hint} */ a
        FROM VALUES (1, 2), (2, 1) AS t(a, b)
        GROUP BY ROLLUP(a, b)
        ORDER BY grouping(b), a
    """  # noqa: S608
    )
    assert omitted_df.collect() == [Row(a=r.a) for r in expected]

    gid_df = spark.sql(
        f"""
        SELECT /*+ {hint} */ a, grouping_id(a, b) AS gid
        FROM VALUES (1, 2), (2, 1) AS t(a, b)
        GROUP BY CUBE(a, b)
        ORDER BY grouping_id(a, b), a
    """  # noqa: S608
    )
    assert (
        gid_df.collect()
        == spark.sql("""
        SELECT a, grouping_id(a, b) AS gid
        FROM VALUES (1, 2), (2, 1) AS t(a, b)
        GROUP BY CUBE(a, b)
        ORDER BY grouping_id(a, b), a
    """).collect()
    )

    sort_by_df = spark.sql(
        f"""
        SELECT /*+ {hint} */ a, grouping(b) AS g
        FROM VALUES (1, 2), (2, 1) AS t(a, b)
        GROUP BY GROUPING SETS ((a, b), (a), ())
        SORT BY grouping(b), a
    """  # noqa: S608
    )
    assert sorted(sort_by_df.collect(), key=lambda r: (r.g, r.a is not None, r.a or 0)) == expected


def test_hint_with_grouping_order_by_in_joined_subquery_and_aggregate_rejection(spark, hint_config):  # noqa: ARG001
    joined = spark.sql("""
        SELECT s.a, s.g, r.id
        FROM (
            SELECT /*+ BROADCAST */ a, grouping(b) AS g
            FROM VALUES (1, 2), (2, 1) AS t(a, b)
            GROUP BY ROLLUP(a, b)
            ORDER BY grouping(b), a
            LIMIT 10
        ) s
        JOIN range(1, 3) r ON s.a = r.id
        ORDER BY s.g, s.a
    """)
    assert joined.collect() == [
        Row(a=1, g=0, id=1),
        Row(a=2, g=0, id=2),
        Row(a=1, g=1, id=1),
        Row(a=2, g=1, id=2),
    ]

    with pytest.raises(AnalysisException):
        spark.sql("""
            SELECT /*+ BROADCAST */ a, sum(b)
            FROM VALUES (1, 2), (2, 1) AS t(a, b)
            GROUP BY a
            ORDER BY sum(b)
        """).collect()


@pytest.mark.parametrize(
    ("query", "expected_rows"),
    [
        (
            """
            SELECT /*+ BROADCAST(a), MERGE(b) */ DISTINCT a.a
            FROM hint_left a JOIN hint_right b ON a.k = b.b
            """,
            [Row(a=i) for i in range(12)],
        ),
        (
            """
            SELECT /*+ BROADCAST(a), MERGE(b) */ a.a
            FROM hint_left a JOIN (SELECT DISTINCT b FROM hint_right) b ON a.k = b.b
            """,
            [Row(a=i) for i in range(12)],
        ),
        (
            """
            SELECT /*+ BROADCAST(b), MERGE(a) */ DISTINCT b.b
            FROM hint_left a JOIN hint_right b ON a.k = b.b
            """,
            [Row(b=i) for i in range(4)],
        ),
        (
            """
            SELECT /*+ BROADCAST(b), MERGE(a) */ DISTINCT a.a
            FROM hint_left a JOIN hint_right b ON a.k = b.b
            """,
            [Row(a=i) for i in range(12)],
        ),
    ],
)
def test_broadcast_hint_preserved_against_inner_to_semi_elimination(
    spark,
    hint_tables,  # noqa: ARG001
    query,
    expected_rows,
):
    result = spark.sql(query)
    assert sorted(result.collect()) == expected_rows
    if not is_jvm_spark():
        plan = result._explain_string()  # noqa: SLF001
        assert "HashJoinExec: mode=CollectLeft" in plan
        assert "SortMergeJoinExec" not in plan


def test_outer_join_elimination_above_surviving_join_preserves_and_strips_hints_accurately(
    spark,
    hint_tables,  # noqa: ARG001
):
    # Case 1: valid MERGE hint on surviving inner join must not be stripped when an outer LEFT/RIGHT JOIN is eliminated.
    left_outer_q = spark.sql("""
        SELECT /*+ MERGE(a) */ a.a, b.b
        FROM hint_left a
        JOIN hint_right b ON a.k = b.b
        LEFT JOIN (SELECT DISTINCT b AS cb FROM hint_right) c ON a.k = c.cb
    """)
    expected_ab = sorted([Row(a=i, b=i % 4) for i in range(12)])
    assert sorted(left_outer_q.collect()) == expected_ab
    if not is_jvm_spark():
        assert "SortMergeJoinExec" in left_outer_q._explain_string()  # noqa: SLF001

    right_outer_q = spark.sql("""
        SELECT /*+ MERGE(b) */ a.a, b.b
        FROM (SELECT DISTINCT b AS cb FROM hint_right) c
        RIGHT JOIN (hint_left a JOIN hint_right b ON a.k = b.b) ON c.cb = a.k
    """)
    assert sorted(right_outer_q.collect()) == expected_ab
    if not is_jvm_spark():
        assert "SortMergeJoinExec" in right_outer_q._explain_string()  # noqa: SLF001

    left_df = spark.table("hint_left").alias("a")
    right_df = spark.table("hint_right").alias("b")
    c_distinct = spark.table("hint_right").select(F.col("b").alias("cb")).distinct()
    df_q = (
        left_df.hint("MERGE")
        .join(right_df, F.col("a.k") == F.col("b.b"))
        .join(c_distinct, F.col("a.k") == F.col("cb"), "left")
        .select(F.col("a.a"), F.col("b.b"))
    )
    assert sorted(df_q.collect()) == expected_ab
    if not is_jvm_spark():
        assert "SortMergeJoinExec" in df_q._explain_string()  # noqa: SLF001

    # Case 2: BROADCAST on surviving side of inner join must still override lower-precedence MERGE
    # even when an outer LEFT/RIGHT JOIN above it is eliminated.
    left_semi_guard = spark.sql("""
        SELECT /*+ BROADCAST(a), MERGE(b) */ DISTINCT a.a
        FROM hint_left a
        JOIN hint_right b ON a.k = b.b
        LEFT JOIN hint_right c ON a.k = c.b
    """)
    assert sorted(left_semi_guard.collect()) == [Row(a=i) for i in range(12)]
    if not is_jvm_spark():
        plan = left_semi_guard._explain_string()  # noqa: SLF001
        assert "HashJoinExec: mode=CollectLeft" in plan
        assert "SortMergeJoinExec" not in plan

    right_semi_guard = spark.sql("""
        SELECT /*+ BROADCAST(b), MERGE(a) */ DISTINCT b.b
        FROM (SELECT DISTINCT b AS cb FROM hint_right) c
        RIGHT JOIN (hint_left a JOIN hint_right b ON a.k = b.b) ON c.cb = a.k
    """)
    assert sorted(right_semi_guard.collect()) == [Row(b=i) for i in range(4)]
    if not is_jvm_spark():
        plan = right_semi_guard._explain_string()  # noqa: SLF001
        assert "HashJoinExec: mode=CollectLeft" in plan
        assert "SortMergeJoinExec" not in plan

    # Case 3: eliminated nested LEFT JOIN hint must still be stripped when an outer LEFT JOIN is also eliminated.
    nested_elim = spark.sql("""
        SELECT /*+ MERGE(a) */ DISTINCT b.b, a.a
        FROM hint_right b
        JOIN (hint_left a LEFT JOIN hint_right c1 ON a.k = c1.b) ON b.b = a.k
        LEFT JOIN hint_right c2 ON b.b = c2.b
    """)
    assert sorted(nested_elim.collect()) == sorted([Row(b=i % 4, a=i) for i in range(12)])
    if not is_jvm_spark():
        assert "SortMergeJoinExec" not in nested_elim._explain_string()  # noqa: SLF001


def test_partitioning_hints_parse_sql_multipart_identifiers(spark):
    previous_aqe = spark.conf.get("spark.sql.adaptive.enabled")
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    try:
        df = spark.sql("SELECT id AS a, struct(id AS x) AS s, id AS `my-col` FROM range(4)")
        expected = sorted(df.collect())

        for hint in ["REPARTITION", "REPARTITION_BY_RANGE", "REBALANCE"]:
            assert sorted(df.hint(hint, 2, " a ").collect()) == expected
            assert sorted(df.hint(hint, 2, "s . x").collect()) == expected
            assert sorted(df.hint(hint, 2, "`my-col`").collect()) == expected
            with pytest.raises((AnalysisException, ParseException)):
                df.hint(hint, 2, "my-col").collect()
            with pytest.raises((AnalysisException, ParseException)):
                df.hint(hint, 2, "a b").collect()
    finally:
        spark.conf.set("spark.sql.adaptive.enabled", previous_aqe)


@pytest.mark.parametrize("hint", ["BROADCAST", "MERGE", "SHUFFLE_HASH"])
def test_projected_correlated_exists_over_hinted_volatile_cte(spark, hint_config, hint):  # noqa: ARG001
    agg_query = spark.sql(
        f"""
        WITH t AS (SELECT /*+ {hint} */ count(*) AS c, uuid() AS u FROM range(3))
        SELECT l.id, EXISTS (SELECT l.id FROM t) AS e
        FROM range(4) l CROSS JOIN t
        ORDER BY l.id
        """  # noqa: S608
    )
    assert agg_query.collect() == [Row(id=i, e=True) for i in range(4)]

    limit_zero_query = spark.sql(
        f"""
        WITH t AS (SELECT /*+ {hint} */ id, uuid() AS u FROM range(3) LIMIT 0)
        SELECT l.id, EXISTS (SELECT l.id FROM t) AS e
        FROM range(4) l LEFT JOIN t ON l.id = t.id
        ORDER BY l.id
        """  # noqa: S608
    )
    assert limit_zero_query.collect() == [Row(id=i, e=False) for i in range(4)]


@pytest.mark.parametrize("hint", ["BROADCAST(a)", "BROADCAST"])
@pytest.mark.parametrize(
    "query",
    [
        "SELECT l.id FROM ({body}) l JOIN range(6) r ON l.id = r.id",
        "SELECT id FROM range(6) WHERE id IN ({body})",
    ],
    ids=["derived", "in"],
)
def test_with_output_hint_does_not_reach_enclosing_join(spark, hint_config, hint, query):  # noqa: ARG001
    body = f"WITH a AS (SELECT id FROM range(4)) SELECT /*+ {hint} */ id FROM a"  # noqa: S608
    result = spark.sql(query.format(body=body))
    assert sorted(result.collect()) == [Row(id=i) for i in range(4)]
    if not is_jvm_spark():
        assert "mode=CollectLeft" not in result._explain_string()  # noqa: SLF001


@pytest.mark.parametrize(
    ("query", "broadcasts"),
    [
        ("SELECT * FROM range(4) a", True),
        ("WITH a AS (SELECT * FROM range(4)) SELECT * FROM a", False),
        ("WITH t AS (SELECT * FROM range(4)) SELECT * FROM t a", False),
        ("WITH t AS (SELECT * FROM range(4)) SELECT * FROM range(4) a", False),
        ("WITH t AS (SELECT * FROM range(4)) SELECT a.id FROM t a JOIN range(8) b ON a.id=b.id", True),
    ],
)
def test_dataframe_named_hint_on_with_query(spark, hint_config, query, broadcasts):  # noqa: ARG001
    left = spark.sql(query)
    right = spark.range(6)
    for hinted, expected in [
        (left.hint("BROADCAST", "a"), broadcasts),
        (left.alias("a").hint("BROADCAST", "a"), True),
        (left.hint("BROADCAST"), True),
    ]:
        result = hinted.join(right, "id")
        assert sorted(result.collect()) == [Row(id=i) for i in range(4)]
        if not is_jvm_spark():
            assert result._explain_string().count("mode=CollectLeft") == int(expected)  # noqa: SLF001


def test_cte_definition_strips_top_level_join_hint_and_keeps_internal_hints_and_sharing(
    spark,
    hint_config,  # noqa: ARG001
):
    top_level_unnamed = spark.sql("""
        WITH t AS (SELECT /*+ MERGE */ id FROM range(5))
        SELECT a.id FROM t a JOIN range(10) b ON a.id = b.id
    """)
    assert sorted(top_level_unnamed.collect()) == [Row(id=i) for i in range(5)]
    if not is_jvm_spark():
        assert "SortMergeJoinExec" not in top_level_unnamed._explain_string()  # noqa: SLF001

    top_level_named = spark.sql("""
        WITH t AS (SELECT /*+ MERGE(x) */ x.id FROM range(5) x)
        SELECT a.id FROM t a JOIN range(10) b ON a.id = b.id
    """)
    assert sorted(top_level_named.collect()) == [Row(id=i) for i in range(5)]
    if not is_jvm_spark():
        assert "SortMergeJoinExec" not in top_level_named._explain_string()  # noqa: SLF001

    shared_no_hint = spark.sql("""
        WITH t AS (SELECT a.id FROM range(5) a JOIN range(5) b ON a.id = b.id)
        SELECT t1.id FROM t t1 JOIN t t2 ON t1.id = t2.id
    """)
    shared_with_top_level = spark.sql("""
        WITH t AS (SELECT /*+ MERGE */ a.id FROM range(5) a JOIN range(5) b ON a.id = b.id)
        SELECT t1.id FROM t t1 JOIN t t2 ON t1.id = t2.id
    """)
    assert sorted(shared_with_top_level.collect()) == [Row(id=i) for i in range(5)]
    if not is_jvm_spark():
        plan = shared_with_top_level._explain_string()  # noqa: SLF001
        assert "SortMergeJoinExec" not in plan
        assert normalize_plan_text(plan) == normalize_plan_text(shared_no_hint._explain_string())  # noqa: SLF001

    shared_with_internal_hint = spark.sql("""
        WITH t AS (SELECT /*+ MERGE(a) */ a.id FROM range(5) a JOIN range(5) b ON a.id = b.id)
        SELECT t1.id FROM t t1 JOIN t t2 ON t1.id = t2.id
    """)
    assert sorted(shared_with_internal_hint.collect()) == [Row(id=i) for i in range(5)]
    if not is_jvm_spark():
        plan = shared_with_internal_hint._explain_string()  # noqa: SLF001
        assert "SortMergeJoinExec" in plan
        assert "HashJoinExec" in plan


@pytest.mark.parametrize("op", ["intersect", "intersectAll", "subtract", "exceptAll"])
def test_nested_set_operation_and_unnamed_barrier_join_hints(spark, hint_config, op):  # noqa: ARG001
    a = spark.createDataFrame([(1,), (2,), (2,), (3,)], "id int")
    b = spark.createDataFrame([(1,), (2,), (3,)], "id int")
    c = spark.createDataFrame([(2,), (3,), (4,)], "id int")
    d = spark.createDataFrame([(1,), (2,), (3,)], "cid int")

    nested_left = (
        getattr(getattr(a.alias("l"), op)(b.alias("r")), op)(c.alias("c"))
        .hint("MERGE", "l")
        .join(d, F.col("id") == F.col("cid"))
    )
    expected = getattr(getattr(a, op)(b), op)(c).join(d, F.col("id") == F.col("cid"))
    assert sorted(nested_left.collect()) == sorted(expected.collect())
    if not is_jvm_spark():
        plan = nested_left._explain_string()  # noqa: SLF001
        assert "SortMergeJoinExec: join_type=Inner" in plan
        assert "SortMergeJoinExec: join_type=LeftSemi" not in plan
        assert "SortMergeJoinExec: join_type=RightSemi" not in plan
        assert "SortMergeJoinExec: join_type=LeftAnti" not in plan
        assert "SortMergeJoinExec: join_type=RightAnti" not in plan

    nested_right = getattr(getattr(a.alias("l"), op)(b.alias("r")), op)(c.alias("c")).hint("MERGE", "r")
    assert sorted(nested_right.collect()) == sorted(getattr(getattr(a, op)(b), op)(c).collect())
    if not is_jvm_spark():
        assert "SortMergeJoinExec" not in nested_right._explain_string()  # noqa: SLF001

    # An unnamed hint placed on the set operation itself blocks a later named hint from overriding it.
    unnamed_barrier = (
        getattr(a.alias("l"), op)(b.alias("r"))
        .hint("BROADCAST")
        .hint("MERGE", "l")
        .join(d, F.col("id") == F.col("cid"))
    )
    expected_outer = getattr(a, op)(b).join(d, F.col("id") == F.col("cid"))
    assert sorted(unnamed_barrier.collect()) == sorted(expected_outer.collect())
    if not is_jvm_spark():
        plan = unnamed_barrier._explain_string()  # noqa: SLF001
        assert "HashJoinExec: mode=CollectLeft, join_type=Inner" in plan
        assert "SortMergeJoinExec" not in plan


def test_unaliased_derived_table_boundary_preserved_inside_intersect(spark, hint_config):  # noqa: ARG001
    query = spark.sql("""
        SELECT * FROM (SELECT l.id FROM range(3) l JOIN range(3) r ON l.id = r.id)
        INTERSECT
        SELECT * FROM (SELECT l.id FROM range(3) l JOIN range(3) r ON l.id = r.id)
    """).hint("MERGE", "l")
    assert sorted(query.collect()) == [Row(id=0), Row(id=1), Row(id=2)]
    if not is_jvm_spark():
        assert "SortMergeJoinExec" not in query._explain_string()  # noqa: SLF001


@pytest.mark.skipif(is_jvm_spark(), reason="Sail physical plans")
def test_join_hint_does_not_retain_sort_for_pruned_seeded_random(spark, tmp_path):
    path = str(tmp_path / "seeded_rand_hint")
    spark.range(0, 20).write.parquet(path)
    pq = spark.read.parquet(path)
    query = pq.orderBy("id").withColumn("r", F.rand(42)).hint("BROADCAST").agg(F.sum("id"))
    assert query.collect() == [Row(**{"sum(id)": 190})]
    assert "SortExec" not in query._explain_string()  # noqa: SLF001


@pytest.mark.parametrize("op", ["intersect", "intersectAll", "subtract", "exceptAll"])
def test_set_operation_left_branch_hint_override_and_right_branch_traversal(spark, hint_config, op):  # noqa: ARG001
    a = spark.createDataFrame([(1,), (2,), (2,), (3,)], "id int")
    b = spark.createDataFrame([(1,), (2,), (3,)], "id int")
    c = spark.createDataFrame([(1,), (2,), (3,)], "cid int")

    # Outer named hint overrides a relation-level left-branch hint (directly, after filter, and nested).
    override_direct = (
        getattr(a.alias("l").hint("MERGE"), op)(b.alias("r"))
        .hint("BROADCAST", "l")
        .join(c, F.col("id") == F.col("cid"))
    )
    expected = getattr(a, op)(b).join(c, F.col("id") == F.col("cid"))
    assert sorted(override_direct.collect()) == sorted(expected.collect())
    if not is_jvm_spark():
        plan = override_direct._explain_string()  # noqa: SLF001
        assert "HashJoinExec: mode=CollectLeft, join_type=Inner" in plan
        assert "SortMergeJoinExec" not in plan

    override_after_filter = (
        getattr(a.alias("l").hint("MERGE").filter("id > 0"), op)(b.alias("r"))
        .hint("BROADCAST", "l")
        .join(c, F.col("id") == F.col("cid"))
    )
    assert sorted(override_after_filter.collect()) == sorted(expected.collect())
    if not is_jvm_spark():
        plan = override_after_filter._explain_string()  # noqa: SLF001
        assert "HashJoinExec: mode=CollectLeft, join_type=Inner" in plan
        assert "SortMergeJoinExec" not in plan

    override_nested = (
        getattr(getattr(a.alias("l").hint("MERGE"), op)(b.alias("r")), op)(b.alias("r2"))
        .hint("BROADCAST", "l")
        .join(c, F.col("id") == F.col("cid"))
    )
    expected_nested = getattr(getattr(a, op)(b), op)(b).join(c, F.col("id") == F.col("cid"))
    assert sorted(override_nested.collect()) == sorted(expected_nested.collect())
    if not is_jvm_spark():
        plan = override_nested._explain_string()  # noqa: SLF001
        assert "HashJoinExec: mode=CollectLeft, join_type=Inner" in plan
        assert "SortMergeJoinExec" not in plan

    # A non-relation barrier on the left branch (Filter -> hint) blocks left-branch override...
    left_barrier_blocks_left = (
        getattr(a.alias("l").filter("id > 0").hint("MERGE"), op)(b.alias("r"))
        .hint("BROADCAST", "l")
        .join(c, F.col("id") == F.col("cid"))
    )
    assert sorted(left_barrier_blocks_left.collect()) == sorted(expected.collect())
    if not is_jvm_spark():
        assert "SortMergeJoinExec: join_type=Inner" in left_barrier_blocks_left._explain_string()  # noqa: SLF001

    # ...while both a relation-level left hint and a left-branch filter barrier still let outer
    # named hints traverse into a user join inside the right branch.
    right_join = (
        b.alias("x")
        .join(c.alias("y"), F.col("x.id") == F.col("y.cid"))
        .select(F.when(F.col("y.cid") >= 0, F.col("x.id")).otherwise(F.col("y.cid")).alias("id"))
    )
    for left_branch in [a.alias("l").hint("BROADCAST"), a.alias("l").filter("id > 0").hint("BROADCAST")]:
        right_targeted = getattr(left_branch, op)(right_join).hint("MERGE", "x")
        assert sorted(right_targeted.collect()) == sorted(getattr(a, op)(right_join).collect())
        if not is_jvm_spark():
            plan = right_targeted._explain_string()  # noqa: SLF001
            assert "SortMergeJoinExec: join_type=Inner" in plan
            assert "SortMergeJoinExec: join_type=LeftSemi" not in plan
            assert "SortMergeJoinExec: join_type=LeftAnti" not in plan


def test_using_join_alias_hint_override(spark, hint_config):  # noqa: ARG001
    l_df = spark.range(0, 4).selectExpr("id", "id AS lv")
    r_df = spark.range(0, 4).selectExpr("id", "id AS rv")
    c_df = spark.range(0, 4).selectExpr("id", "id AS cv")
    j = l_df.join(r_df, "id").alias("j")

    merge_override = j.hint("BROADCAST").hint("MERGE", "j").join(c_df, "id")
    expected = [Row(id=i, lv=i, rv=i, cv=i) for i in range(4)]
    assert sorted(merge_override.collect()) == expected
    if not is_jvm_spark():
        assert "SortMergeJoinExec: join_type=Inner" in merge_override._explain_string()  # noqa: SLF001

    broadcast_override = j.hint("MERGE").hint("BROADCAST", "j").join(c_df, "id")
    assert sorted(broadcast_override.collect()) == expected
    if not is_jvm_spark():
        plan = broadcast_override._explain_string()  # noqa: SLF001
        assert "HashJoinExec: mode=CollectLeft, join_type=Inner" in plan
        assert "SortMergeJoinExec" not in plan
