# SPDX-License-Identifier: Apache-2.0

"""The name of a function in a column name does not follow the case of the call.

The built-in functions are covered by ``features/function_name_case.feature``. This module
keeps the user-defined ones, which need a registration to name them, and window functions,
whose names Spark extends with the window specification.
"""

import pandas as pd
from pyspark.sql import Window
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql.types import LongType


def test_a_user_defined_function_keeps_the_name_it_was_registered_under(spark):
    spark.udf.register("MyUdf", lambda x: (x or 0) + 1, LongType())
    try:
        for call in ["MyUdf(1)", "MYUDF(1)", "myudf(1)"]:
            assert spark.sql(f"SELECT {call}").columns == ["MyUdf(1)"]
    finally:
        spark.sql("DROP TEMPORARY FUNCTION IF EXISTS MyUdf")


def test_an_inline_user_defined_function_is_named_after_its_python_function(spark):
    # Built-in functions with these names are spelled `COS` and `RANK`.
    def cos(x):
        return x

    def rank(x):
        return x

    df = spark.range(1).select(F.udf(cos, LongType())("id"), F.udf(rank, LongType())("id"))
    assert df.columns == ["cos(id)", "rank(id)"]


def test_an_inline_aggregate_function_is_named_after_its_python_function(spark):
    # The built-in function with this name is spelled `PERCENT_RANK`.
    @F.pandas_udf("double")
    def percent_rank(v: pd.Series) -> float:
        return float(v.sum())

    df = spark.range(4).withColumn("g", F.col("id") % 2)
    assert df.groupBy("g").agg(percent_rank("id")).columns == ["g", "percent_rank(id)"]
    window = Window.partitionBy("g")
    # Spark appends the window specification to the name.
    names = [name.split(" OVER ")[0] for name in df.select(percent_rank("id").over(window)).columns]
    assert names == ["percent_rank(id)"]


def test_a_window_function_is_named_after_the_function(spark):
    df = spark.sql(
        "SELECT SUM(id) OVER (), ROW_NUMBER() OVER (ORDER BY id), rank() OVER (ORDER BY id), "
        "dense_rank() OVER (ORDER BY id), Percent_Rank() OVER (ORDER BY id) "
        "FROM VALUES (1), (2) AS t(id)"
    )
    # Spark appends the window specification to the name.
    assert [name.split(" OVER ")[0] for name in df.columns] == [
        "sum(id)",
        "row_number()",
        "RANK()",
        "DENSE_RANK()",
        "PERCENT_RANK()",
    ]
