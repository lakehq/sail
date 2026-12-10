# SPDX-License-Identifier: Apache-2.0

import pandas as pd
import pytest
from pandas.testing import assert_frame_equal


def test_pivot_infers_values_sorted(spark):
    # `pivot(column)` without an explicit value list infers the distinct pivot
    # values and sorts them ascending (Spark semantics). This path is only
    # reachable via the DataFrame API; SQL `PIVOT` always requires `IN (...)`.
    actual = (
        spark.createDataFrame(
            [
                (2012, "dotNET", 10000),
                (2012, "Java", 20000),
                (2013, "dotNET", 48000),
                (2013, "Java", 30000),
            ],
            schema="year INT, course STRING, earnings INT",
        )
        .groupBy("year")
        .pivot("course")
        .sum("earnings")
        .orderBy("year")
        .toPandas()
    )
    # Inferred values sorted ascending: "Java" before "dotNET".
    assert list(actual.columns) == ["year", "Java", "dotNET"]
    expected = pd.DataFrame(
        {"year": [2012, 2013], "Java": [20000, 30000], "dotNET": [10000, 48000]},
    ).astype({"year": "int32", "Java": "int64", "dotNET": "int64"})
    assert_frame_equal(actual, expected)


def test_pivot_infers_numeric_values_sorted_numerically(spark):
    actual = (
        spark.createDataFrame(
            [("a", 10, 100), ("a", 2, 20), ("b", 2, 5)],
            schema="g STRING, k INT, v INT",
        )
        .groupBy("g")
        .pivot("k")
        .sum("v")
        .orderBy("g")
        .toPandas()
    )
    assert list(actual.columns) == ["g", "2", "10"]
    expected = pd.DataFrame({"g": ["a", "b"], "2": [20, 5], "10": [100.0, float("nan")]})
    assert_frame_equal(actual, expected)


def test_pivot_infers_float_values_with_nan_last(spark):
    # Edge case: pivoting on a floating-point column whose inferred values include NaN.
    # NaN is incomparable under `partial_cmp`, so the sort falls back to a deterministic
    # tiebreaker instead of treating NaN as equal to its neighbour (which left the column
    # order dependent on the non-deterministic aggregate row order). This pins that guarantee:
    # finite values come first in ascending order, with their `.0` preserved, and NaN sorts last.
    actual = (
        spark.createDataFrame(
            [
                ("a", 1.0, 10),
                ("a", 2.0, 20),
                ("a", float("nan"), 30),
                ("b", 1.0, 5),
            ],
            schema="g STRING, k DOUBLE, v INT",
        )
        .groupBy("g")
        .pivot("k")
        .sum("v")
        .orderBy("g")
        .toPandas()
    )
    assert list(actual.columns) == ["g", "1.0", "2.0", "NaN"]
    assert actual["NaN"].isna().all()
    # Sanity: the first finite column (k=1.0) holds its sums for both groups.
    assert actual.set_index("g")["1.0"].to_dict() == {"a": 10, "b": 5}


def test_pivot_allows_duplicate_values(spark):
    # Spark permits duplicate pivot values, producing duplicate output column names
    # without an analysis error (the error only surfaces if such an ambiguous column
    # is later referenced). Sail matches this behavior.
    actual = spark.sql("""
        SELECT * FROM (
          SELECT year, course, earnings FROM VALUES
            (2012, 'dotNET', 10000),
            (2012, 'Java', 20000),
            (2013, 'dotNET', 48000),
            (2013, 'Java', 30000)
          AS s(year, course, earnings)
        ) PIVOT (sum(earnings) FOR (course) IN ('Java', 'Java'))
        ORDER BY year
    """).toPandas()
    assert list(actual.columns) == ["year", "Java", "Java"]
    assert actual.values.tolist() == [[2012, 20000, 20000], [2013, 30000, 30000]]


def test_pivot_allows_duplicate_aliases(spark):
    # Duplicate pivot value aliases also produce duplicate output columns (no error).
    actual = spark.sql("""
        SELECT * FROM (
          SELECT year, course, earnings FROM VALUES
            (2012, 'dotNET', 10000),
            (2012, 'Java', 20000),
            (2013, 'dotNET', 48000),
            (2013, 'Java', 30000)
          AS s(year, course, earnings)
        ) PIVOT (sum(earnings) FOR (course) IN ('Java' AS x, 'dotNET' AS x))
        ORDER BY year
    """).toPandas()
    assert list(actual.columns) == ["year", "x", "x"]
    assert actual.values.tolist() == [[2012, 20000, 10000], [2013, 30000, 48000]]


def test_pivot_allows_literal_aggregate_expression(spark):
    # A literal aggregate (Int32) goes through Spark's PivotFirst path, so an absent
    # (group, value) combination is NULL, not the literal: group 'b' has no 'y' row, so
    # b/y is NULL (JVM-verified). collect() keeps the exact NULL (toPandas would coerce
    # the int column to float/NaN).
    rows = spark.sql("""
        SELECT * FROM (
          SELECT g, k FROM VALUES
            ('a', 'x'),
            ('a', 'y'),
            ('b', 'x')
          AS t(g, k)
        ) PIVOT (1 FOR (k) IN ('x', 'y'))
        ORDER BY g
    """)
    assert rows.columns == ["g", "x", "y"]
    assert [tuple(r) for r in rows.collect()] == [("a", 1, 1), ("b", 1, None)]


def test_pivot_rejects_bare_column_outside_aggregate(spark):
    with pytest.raises(
        Exception,
        match=r"Aggregate expression required for pivot, but 'v' did not appear in any aggregate function",
    ):
        spark.sql("""
            SELECT * FROM (
              SELECT g, k, v FROM VALUES
                ('a', 'x', 10)
              AS t(g, k, v)
            ) PIVOT (count(*) + v FOR (k) IN ('x'))
        """).collect()


def test_pivot_first_last_string_ignores_nulls_like_spark_general_path(spark):
    actual = spark.sql("""
        SELECT * FROM (
          SELECT g, k, s FROM VALUES
            ('a', 'x', CAST(NULL AS STRING)),
            ('a', 'x', 'alpha'),
            ('b', 'x', CAST(NULL AS STRING)),
            ('b', 'x', 'bravo')
          AS t(g, k, s)
        ) PIVOT (
          first(s) AS first_s,
          last(s) AS last_s
          FOR (k) IN ('x')
        )
        ORDER BY g
    """).toPandas()
    assert list(actual.columns) == ["g", "x_first_s", "x_last_s"]
    assert actual.values.tolist() == [["a", "alpha", "alpha"], ["b", "bravo", "bravo"]]


def test_pivot_multi_column_struct(spark):
    actual = spark.sql("""
        SELECT * FROM (
          SELECT year, course, training, earnings FROM VALUES
            (2012, 'Java', 'Dummies', 20000),
            (2012, 'dotNET', 'Experts', 10000),
            (2013, 'Java', 'Dummies', 30000),
            (2013, 'dotNET', 'Experts', 48000)
          AS s(year, course, training, earnings)
        ) PIVOT (sum(earnings) FOR (course, training)
                 IN (('Java', 'Dummies'), ('dotNET', 'Experts')))
        ORDER BY year
    """).toPandas()
    assert list(actual.columns) == ["year", "{Java, Dummies}", "{dotNET, Experts}"]
    assert actual.values.tolist() == [[2012, 20000, 10000], [2013, 30000, 48000]]


def test_pivot_multi_column_struct_alias(spark):
    actual = spark.sql("""
        SELECT * FROM (
          SELECT year, course, training, earnings FROM VALUES
            (2012, 'Java', 'Dummies', 20000),
            (2012, 'dotNET', 'Experts', 10000),
            (2013, 'Java', 'Dummies', 30000),
            (2013, 'dotNET', 'Experts', 48000)
          AS s(year, course, training, earnings)
        ) PIVOT (sum(earnings) FOR (course, training)
                 IN (('Java', 'Dummies') AS java_dummies))
        ORDER BY year
    """).toPandas()
    assert list(actual.columns) == ["year", "java_dummies"]
    assert actual.values.tolist() == [[2012, 20000], [2013, 30000]]


def test_pivot_multi_column_value_arity_mismatch_errors(spark):
    with pytest.raises(
        Exception,
        match="pivot value has 1 expressions, but pivot column has 2",
    ):
        spark.sql("""
            SELECT * FROM (
              SELECT year, course, training, earnings FROM VALUES
                (2012, 'Java', 'Dummies', 20000)
              AS s(year, course, training, earnings)
            ) PIVOT (sum(earnings) FOR (course, training) IN ('Java'))
        """).collect()


# SQL for a pivot whose value alias collides with a grouping column, producing two
# output columns both named `year` (Spark allows this). Shared by the pair of tests below.
_PIVOT_GROUPING_COLLISION_SQL = """
    SELECT * FROM (
      SELECT year, course, earnings FROM VALUES
        (2012, 'Java', 20000),
        (2013, 'Java', 30000)
      AS s(year, course, earnings)
    ) PIVOT (sum(earnings) FOR (course) IN ('Java' AS year))
"""


def test_pivot_value_colliding_with_grouping_column(spark):
    # A pivot value whose output name collides with a grouping column is allowed: Spark
    # produces two `year` columns. The pivot resolves and executes correctly (verified via
    # collect, which matches Spark); duplicate-named output columns are handled positionally.
    df = spark.sql(_PIVOT_GROUPING_COLLISION_SQL)
    assert df.columns == ["year", "year"]
    rows = sorted((tuple(r) for r in df.collect()), key=lambda r: r[0])
    assert rows == [(2012, 20000), (2013, 30000)]


def test_pivot_value_colliding_with_grouping_column_to_pandas(spark):
    # Same query as the collect-based test above, but materialized via toPandas. This is the
    # path that exercises duplicate output names through Arrow conversion
    actual = spark.sql(_PIVOT_GROUPING_COLLISION_SQL).toPandas()
    assert list(actual.columns) == ["year", "year"]
    assert sorted(actual.values.tolist()) == [[2012, 20000], [2013, 30000]]


def test_pivot_inference_rejects_too_many_distinct_values(spark):
    # Spark caps inferred pivot values at `spark.sql.pivotMaxValues` (default 10000) and
    # errors beyond it. The distinct-value scan is bounded by a LIMIT of one past the cap,
    # so a high-cardinality pivot column never collects an unbounded result into the planner.
    df = spark.range(10001).selectExpr("CAST(0 AS INT) AS g", "id AS k", "CAST(1 AS INT) AS v")
    with pytest.raises(
        Exception,
        match=r"The pivot column k has more than 10000 distinct values.*spark\.sql\.pivotMaxValues",
    ):
        df.groupBy("g").pivot("k").sum("v").collect()


def test_pivot_max_values_config_is_honored(spark):
    # `spark.sql.pivotMaxValues` is configurable: lowering it makes inference reject a column
    # with more distinct values than the cap, and the message reflects the configured limit.
    original = spark.conf.get("spark.sql.pivotMaxValues")
    spark.conf.set("spark.sql.pivotMaxValues", "2")
    try:
        df = spark.createDataFrame(
            [("a", 1, 10), ("a", 2, 20), ("a", 3, 30)],
            schema="g STRING, k INT, v INT",
        )
        with pytest.raises(
            Exception,
            match=r"The pivot column k has more than 2 distinct values.*spark\.sql\.pivotMaxValues",
        ):
            df.groupBy("g").pivot("k").sum("v").collect()
    finally:
        spark.conf.set("spark.sql.pivotMaxValues", original)


def test_pivot_float_column_naming_matches_spark(spark):
    # Whole-number double pivot values keep their trailing `.0` in the column name (Spark
    # formats the value with its CAST-to-string; Sail mirrors this with the arrow formatter).
    actual = (
        spark.createDataFrame(
            [("a", 1.0, 10), ("a", 2.0, 20), ("b", 1.0, 5)],
            schema="g STRING, k DOUBLE, v INT",
        )
        .groupBy("g")
        .pivot("k")
        .sum("v")
        .orderBy("g")
        .toPandas()
    )
    assert list(actual.columns) == ["g", "1.0", "2.0"]


def test_pivot_decimal_value_naming_matches_spark(spark):
    # Decimal pivot values are named with their plain decimal string (e.g. `1.50`), matching
    # Spark — not `ScalarValue`'s debug-like rendering. Two groups exercise row distribution.
    actual = spark.sql("""
        SELECT * FROM (
          SELECT g, p, v FROM VALUES
            ('a', CAST(1.50 AS DECIMAL(5, 2)), 10),
            ('a', CAST(2.00 AS DECIMAL(5, 2)), 20),
            ('b', CAST(1.50 AS DECIMAL(5, 2)), 5),
            ('b', CAST(2.00 AS DECIMAL(5, 2)), 8)
          AS t(g, p, v)
        ) PIVOT (sum(v) FOR (p) IN (1.50, 2.00))
        ORDER BY g
    """).toPandas()
    assert list(actual.columns) == ["g", "1.50", "2.00"]
    assert actual.values.tolist() == [["a", 10, 20], ["b", 5, 8]]


def test_pivot_value_cast_to_int_column(spark):
    actual = spark.sql("""
        SELECT * FROM (
          SELECT g, k, v FROM VALUES
            ('a', 1, 10), ('a', 2, 20), ('b', 1, 5)
          AS t(g, k, v)
        ) PIVOT (sum(v) FOR (k) IN (1.2))
        ORDER BY g
    """).toPandas()
    assert list(actual.columns) == ["g", "1.2"]
    assert actual.values.tolist() == [["a", 10], ["b", 5]]


def test_pivot_value_cast_to_string_column(spark):
    actual = spark.sql("""
        SELECT * FROM (
          SELECT g, k, v FROM VALUES
            ('a', '1', 10), ('a', '01', 99),
            ('a', '2', 20), ('a', '02', 99),
            ('b', '1', 5),  ('b', '01', 99),
            ('b', '2', 8),  ('b', '02', 99)
          AS t(g, k, v)
        ) PIVOT (sum(v) FOR (k) IN (1, 2))
        ORDER BY g
    """).toPandas()
    assert list(actual.columns) == ["g", "1", "2"]
    assert actual.values.tolist() == [["a", 10, 20], ["b", 5, 8]]


def test_pivot_rejects_non_castable_value(spark):
    with pytest.raises(Exception, match=r"(?i)cast"):
        spark.sql("""
            SELECT * FROM (
              SELECT g, k, v FROM VALUES
                ('a', 1, 10)
              AS t(g, k, v)
            ) PIVOT (sum(v) FOR (k) IN ('not-an-int'))
        """).collect()


def test_pivot_nan_value_yields_null_column_like_spark(spark):
    # In Spark the NaN row matches no pivot value, so the `NaN` column is entirely NULL.
    actual = (
        spark.createDataFrame(
            [("a", 1.0, 10), ("a", float("nan"), 30), ("b", 1.0, 5)],
            schema="g STRING, k DOUBLE, v INT",
        )
        .groupBy("g")
        .pivot("k")
        .sum("v")
        .orderBy("g")
        .toPandas()
    )
    assert actual["NaN"].isna().all()


def test_pivot_date_value_supported(spark):
    # A DATE typed literal is a valid (foldable) pivot value; the resolver evaluates it to a
    # scalar and names the column with its date string, matching Spark.
    actual = spark.sql("""
        SELECT * FROM (
          SELECT g, d, v FROM VALUES
            ('a', DATE'2023-01-15', 10),
            ('a', DATE'2024-02-20', 20),
            ('b', DATE'2023-01-15', 5),
            ('b', DATE'2024-02-20', 8)
          AS t(g, d, v)
        ) PIVOT (sum(v) FOR (d) IN (DATE'2023-01-15', DATE'2024-02-20'))
        ORDER BY g
    """).toPandas()
    assert list(actual.columns) == ["g", "2023-01-15", "2024-02-20"]
    assert actual.values.tolist() == [["a", 10, 20], ["b", 5, 8]]


def test_pivot_timestamp_value_supported(spark):
    # A TIMESTAMP typed literal is likewise a valid pivot value.
    actual = spark.sql("""
        SELECT * FROM (
          SELECT g, t, v FROM VALUES
            ('a', TIMESTAMP'2023-01-15 10:30:00', 10),
            ('a', TIMESTAMP'2023-06-20 14:00:00', 20),
            ('b', TIMESTAMP'2023-01-15 10:30:00', 5),
            ('b', TIMESTAMP'2023-06-20 14:00:00', 8)
          AS x(g, t, v)
        ) PIVOT (sum(v) FOR (t) IN (TIMESTAMP'2023-01-15 10:30:00', TIMESTAMP'2023-06-20 14:00:00'))
        ORDER BY g
    """).toPandas()
    assert list(actual.columns) == ["g", "2023-01-15 10:30:00", "2023-06-20 14:00:00"]
    assert actual.values.tolist() == [["a", 10, 20], ["b", 5, 8]]


def test_pivot_infinity_values_named_and_matched(spark):
    # Infinity / -Infinity are valid double pivot values: named `Infinity` / `-Infinity` (like
    # Spark) and matched correctly. collect() is used so the assertion is exact for all cells.
    df = spark.sql("""
        SELECT * FROM (
          SELECT g, k, v FROM VALUES
            ('a', CAST('Infinity' AS DOUBLE), 10),
            ('a', CAST('-Infinity' AS DOUBLE), 20),
            ('a', CAST(1.0 AS DOUBLE), 5),
            ('b', CAST('Infinity' AS DOUBLE), 7),
            ('b', CAST('-Infinity' AS DOUBLE), 8),
            ('b', CAST(1.0 AS DOUBLE), 9)
          AS t(g, k, v)
        ) PIVOT (sum(v) FOR (k) IN (
          CAST('Infinity' AS DOUBLE), CAST('-Infinity' AS DOUBLE), CAST(1.0 AS DOUBLE)))
        ORDER BY g
    """)
    assert df.columns == ["g", "Infinity", "-Infinity", "1.0"]
    assert [tuple(r) for r in df.collect()] == [("a", 10, 20, 5), ("b", 7, 8, 9)]


def test_pivot_inference_includes_null_pivot_value(spark):
    # A NULL in the pivot column becomes its own inferred `null` column, and the NULL-keyed rows
    # are summed into it (matching Spark). A group without a NULL row gets NULL in that column.
    df = (
        spark.createDataFrame(
            [("a", None, 5), ("a", 1, 10), ("b", 1, 7)],
            schema="g STRING, k INT, v INT",
        )
        .groupBy("g")
        .pivot("k")
        .sum("v")
        .orderBy("g")
    )
    assert df.columns == ["g", "null", "1"]
    assert [tuple(r) for r in df.collect()] == [("a", 5, 10), ("b", None, 7)]


def test_pivot_nan_value_matches_in_general_path(spark):
    import pyspark.sql.functions as F  # noqa: N812

    # Non-numeric aggregate -> Spark's general (If/EqualNullSafe) pivot path, where NaN DOES
    # match (unlike the PivotFirst path). Pins the `spark_uses_pivot_first` gate's other branch.
    actual = (
        spark.createDataFrame(
            [("a", 1.0, "x"), ("a", float("nan"), "z"), ("b", 1.0, "y")],
            schema="g STRING, k DOUBLE, s STRING",
        )
        .groupBy("g")
        .pivot("k")
        .agg(F.first("s"))
        .orderBy("g")
        .toPandas()
    )
    assert actual.set_index("g")["NaN"].to_dict() == {"a": "z", "b": None}


def test_pivot_grouped_by_column_and_its_cast(spark):
    import pyspark.sql.functions as F  # noqa: N812

    # A cast is invisible in DataFusion schema names, so grouping by a column and by a cast
    # of the same column makes both grouping expressions claim one name. Spark keeps them as
    # two columns. Pivot grouping goes through the same resolver path, but with the grouping
    # columns also in the output projection.
    df = (
        spark.sql("SELECT * FROM VALUES ('x', 1), ('y', 1), ('x', 2) AS e(p, k)")
        .groupBy("k", F.col("k").cast("bigint"))
        .pivot("p", ["x", "y"])
        .count()
        .toDF("k", "kb", "x", "y")
        .orderBy("k")
    )
    assert [field.dataType.simpleString() for field in df.schema.fields] == [
        "int",
        "bigint",
        "bigint",
        "bigint",
    ]
    assert [tuple(r) for r in df.collect()] == [(1, 1, 1, 1), (2, 2, 1, None)]


def test_unpivot_mixed_parquet_and_literal_string_columns(spark, tmp_path):
    import pyarrow as pa  # noqa: PLC0415
    import pyarrow.parquet as pq  # noqa: PLC0415
    import pyspark.sql.functions as F  # noqa: N812, PLC0415

    path = tmp_path / "strings.parquet"
    pq.write_table(pa.table({"s": ["a", "b"]}), path)
    df = spark.read.parquet(str(path)).withColumn("p", F.lit("x"))
    result = df.unpivot([], ["s", "p"], "variable", "value").orderBy("variable", "value")
    assert [tuple(r) for r in result.collect()] == [
        ("p", "x"),
        ("p", "x"),
        ("s", "a"),
        ("s", "b"),
    ]
