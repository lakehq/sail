# SPDX-License-Identifier: Apache-2.0

import pyspark.sql.functions as F  # noqa: N812
import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import Row


def test_struct_preserves_lambda_field_name(spark):
    observations = spark.createDataFrame(
        [([(-2.5,), (6.0,)],), ([(8.0,), (16.5,)],)],
        "readings array<struct<temperature:double>>",
    )

    result = observations.select(
        F.exists("readings", lambda reading: F.struct(reading.temperature).temperature < 0).alias("freezing")
    )

    assert result.collect() == [Row(freezing=True), Row(freezing=False)]


@pytest.mark.parametrize("case_sensitive", [False, True])
@pytest.mark.parametrize(
    ("left_wrapper", "right_wrapper"),
    [("{}", "{}"), ("named_struct('left', {})", "named_struct('right', {})"), ("array({})", "array({})")],
)
def test_struct_comparison_ignores_names_and_nullability(spark, case_sensitive, left_wrapper, right_wrapper):
    previous = spark.conf.get("spark.sql.caseSensitive")
    try:
        spark.conf.set("spark.sql.caseSensitive", str(case_sensitive).lower())
        left = left_wrapper.format("named_struct('a', id, 'b', id + 1)")
        right = right_wrapper.format("named_struct('b', id, 'a', CASE WHEN id != 1 THEN id + 1 END)")
        reordered = right_wrapper.format("named_struct('b', id + 1, 'a', id)")
        result = spark.range(3).selectExpr(
            f"{left} = {right} AS eq", f"{left} IN ({right}) AS matched", f"{left} = {reordered} AS reordered"
        )
        assert result.collect() == [Row(eq=value, matched=value, reordered=False) for value in (True, False, True)]
    finally:
        spark.conf.set("spark.sql.caseSensitive", previous)


def test_struct_comparison_preserves_repeated_field_positions(spark):
    rows = spark.range(2).selectExpr(
        "named_struct('x', id, 'x', id + 1) AS a",
        "named_struct('y', id, 'z', CASE WHEN id = 0 THEN id + 1 END) AS b",
    )
    assert rows.selectExpr("a = b", "a IN (b)").collect() == [(True, True), (False, False)]


def test_struct_membership_in_subquery(spark):
    result = spark.sql("""
        SELECT id FROM range(3)
        WHERE named_struct('a', id, 'b', id + 1) IN (
            SELECT named_struct('b', x, 'a', x + 1) FROM range(2) AS r(x)
        ) ORDER BY id
    """)
    assert [row.id for row in result.collect()] == [0, 1]


@pytest.mark.parametrize("comparison", ["= r", "IN (r)", "IN (SELECT r FROM structs)"])
def test_struct_comparison_rejects_nested_map(spark, comparison):
    query = f"""
        WITH structs AS (
            SELECT named_struct('a', map(1, id), 'b', id) AS l,
                   named_struct('b', map(1, id), 'a', id) AS r FROM range(2)
        )
        SELECT l {comparison} FROM structs
    """  # noqa: S608
    with pytest.raises(AnalysisException, match=r"(?i)map|order"):
        spark.sql(query).collect()
