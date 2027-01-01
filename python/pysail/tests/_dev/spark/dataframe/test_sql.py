# SPDX-License-Identifier: Apache-2.0

import pytest
from pyspark.sql import Row

from pysail.testing.spark.utils.common import pyspark_version


def test_recursive_expression_entry_points(spark):
    expression = """
        (SELECT max(r.id)
         FROM VALUES (1), (2) AS r(id)
         JOIN (VALUES (2) AS s(id) JOIN VALUES (2) AS t(id) ON s.id = t.id)
           ON r.id = s.id
         WHERE EXISTS (SELECT 1 FROM VALUES (2) AS u(id) WHERE u.id = r.id))
    """
    frame = spark.range(1, 4).filter(f"id = {expression}")
    assert frame.selectExpr("id", f"{expression} AS max_id").collect() == [Row(id=2, max_id=2)]


@pytest.mark.parametrize("alias", ["", " AS t"], ids=["anonymous", "named"])
def test_union_alias_preserves_nondeterministic_projection(spark, alias):
    rows_per_branch = 64
    rows = spark.sql(
        f"""
        SELECT r, r AS r_copy
        FROM (
          SELECT rand() AS r FROM range({rows_per_branch})
          UNION ALL
          SELECT rand() AS r FROM range({rows_per_branch})
        ){alias}
        """  # noqa: S608
    ).collect()
    assert len(rows) == 2 * rows_per_branch
    # Check outside SQL so the optimizer cannot simplify a self-comparison.
    assert all(row.r == row.r_copy and 0 <= row.r < 1 for row in rows)


def test_default_can_be_column_name(spark):
    assert spark.sql("SELECT DEFAULT FROM VALUES (1) AS t(DEFAULT)").collect() == [(1,)]


def test_sql_positional_parameters(spark):
    assert spark.sql("SELECT * FROM range(10) WHERE id > ?", args=[7]).collect() == [(8,), (9,)]
    assert spark.sql("SELECT ? AS v FROM range(10) WHERE id > ? ORDER BY id", args=[1, 7]).collect() == [
        (1,),
        (1,),
    ]
    assert spark.sql("SELECT ? AS v", args=[1, 2]).collect() == [(1,)]


def test_sql_timestamp_string_parameters(spark):
    timestamp = "2024-05-01 12:00:00.123456789"
    result = spark.sql(
        """
        SELECT
          TIMESTAMP '2024-05-01 12:00:00.123456' = ? AS comparison,
          TIMESTAMP '2024-05-01 12:00:00.123456' IN (?) AS in_list,
          TIMESTAMP '2024-05-01 12:00:00.123456'
            BETWEEN ? AND ? AS bounded,
          TIMESTAMP '2024-05-01 12:00:00.123456'
            IS NOT DISTINCT FROM ? AS distinctness
        """,
        args=[timestamp] * 5,
    ).collect()
    assert result == [(True, True, True, True)]

    assert spark.sql(
        """
        SELECT TIMESTAMP '2024-05-01 12:00:00.123456' = :candidate
        """,
        args={"candidate": timestamp},
    ).collect() == [(True,)]


@pytest.mark.parametrize(
    ("query", "args"),
    [
        ("SELECT round(:p, 1) AS r", {"p": "1.25"}),
        ("SELECT round(?, 1) AS r", ["1.25"]),
    ],
    ids=["named", "positional"],
)
def test_round_of_string_parameter(spark, query, args):
    assert spark.sql(query, args=args).collect() == [(1.3,)]


@pytest.mark.skipif(pyspark_version() < (4, 2), reason="tuple sketches require Spark 4.2")
@pytest.mark.parametrize(
    "call",
    [
        "tuple_sketch_summary_double(X'01030901000ECC93', {mode})",
        "tuple_sketch_agg_double(id, 1.0D, 12, {mode}) OVER (ORDER BY id)",
        "tuple_sketch_estimate_double(tuple_sketch_agg_double(id, 1.0D, 12, {mode}))",
    ],
    ids=["scalar", "window", "aggregate"],
)
def test_constant_argument_parameter_is_validated_without_rows(spark, call):
    group = "GROUP BY id" if "estimate" in call else ""
    query = f"SELECT {call} FROM range(1) WHERE id > 5 {group}"  # noqa: S608
    assert spark.sql(query.format(mode=":mode"), args={"mode": "max"}).collect() == []
    with pytest.raises(Exception, match="TUPLE_INVALID_SKETCH_MODE"):
        spark.sql(query.format(mode=":mode"), args={"mode": "avg"}).collect()
    with pytest.raises(Exception, match="TUPLE_INVALID_SKETCH_MODE"):
        spark.sql(query.format(mode="?"), args=["avg"]).collect()


def test_keyword_as_explicit_column_alias(spark):
    # Keywords are not reserved in Spark and can be used as column aliases
    # when the `AS` keyword is explicit.
    df = spark.sql("SELECT 1 AS end")
    assert df.columns == ["end"]
    assert df.collect() == [(1,)]
    assert spark.sql("SELECT 1 AS case, 2 AS when").collect() == [(1, 2)]
    # The implicit-alias ambiguity is still resolved in favor of the expression.
    assert spark.sql("SELECT CASE WHEN true THEN 1 END AS end").collect() == [(1,)]


def test_predicate_negation(spark):
    assert spark.sql("SELECT NOT '' LIKE '%'").collect() == [(False,)]
    assert spark.sql("SELECT NOT ('' LIKE '%')").collect() == [(False,)]
    assert spark.sql("SELECT '' NOT LIKE '%'").collect() == [(False,)]

    assert spark.sql("SELECT NOT 1 BETWEEN 1 AND 2").collect() == [(False,)]
    assert spark.sql("SELECT NOT (1 BETWEEN 1 AND 2)").collect() == [(False,)]
    assert spark.sql("SELECT 1 NOT BETWEEN 1 AND 2").collect() == [(False,)]

    assert spark.sql("SELECT NOT 'a' IS NULL").collect() == [(True,)]
    assert spark.sql("SELECT NOT ('a' IS NULL)").collect() == [(True,)]
    assert spark.sql("SELECT 'a' IS NOT NULL").collect() == [(True,)]

    assert spark.sql("SELECT NOT 1 IN (1, 2)").collect() == [(False,)]
    assert spark.sql("SELECT NOT (1 IN (1, 2))").collect() == [(False,)]
    assert spark.sql("SELECT 1 NOT IN (1, 2)").collect() == [(False,)]

    assert spark.sql("SELECT NOT NOT 1 IN (1, 2)").collect() == [(True,)]
    assert spark.sql("SELECT NOT 1 NOT IN (1, 2)").collect() == [(True,)]
    assert spark.sql("SELECT NOT (1 NOT IN (1, 2))").collect() == [(True,)]
    with pytest.raises(Exception, match="NOT"):
        assert spark.sql("SELECT 1 NOT NOT IN (1, 2)").collect() == [(True,)]
