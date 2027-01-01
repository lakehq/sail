# SPDX-License-Identifier: Apache-2.0

"""A user-defined function named like a built-in one is still callable with its own arguments.

The built-in functions are covered by ``features/function_alias_name.feature``. Spark looks up
a built-in function first, so a name that the built-in function would reject has no Spark
counterpart to compare with, and the function keeps the name it was registered under.
"""

import pytest
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql.types import LongType


@pytest.mark.spark(skip_if_jvm=True, reason="Spark resolves the built-in function first")
@pytest.mark.parametrize(
    ("name", "call", "column"),
    [
        ("string", "string(k, k)", "string(k, k)"),
        ("random", "random(k, k)", "random(k, k)"),
        ("double", "double()", "double()"),
        ("timestamp", "timestamp(k, k)", "timestamp(k, k)"),
        ("div", "div(k)", "div(k)"),
        ("div", "div(k, k, k)", "div(k, k, k)"),
        ("like", "like(k)", "like(k)"),
        ("like", "like(k, k, k, k)", "like(k, k, k, k)"),
    ],
)
def test_a_user_defined_function_with_other_arguments_keeps_its_name(spark, name, call, column):
    spark.udf.register(name, lambda *_: 1, LongType())
    try:
        assert spark.sql("SELECT 1 AS k").selectExpr(call).columns == [column]
    finally:
        spark.sql(f"DROP TEMPORARY FUNCTION IF EXISTS {name}")


def test_inline_udf_named_like_a_cast_keeps_its_name(spark):
    def string(x):
        return str(x)

    assert spark.range(1).select(F.udf(string)("id")).columns == ["string(id)"]
