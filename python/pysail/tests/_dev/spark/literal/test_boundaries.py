# SPDX-License-Identifier: Apache-2.0

import pytest
from pyspark.errors import PySparkException
from pyspark.sql import types as T  # noqa: N812


@pytest.fixture(params=["true", "false"], autouse=True)
def ansi_mode(spark, request):
    previous = spark.conf.get("spark.sql.ansi.enabled")
    spark.conf.set("spark.sql.ansi.enabled", request.param)
    yield request.param == "true"
    spark.conf.set("spark.sql.ansi.enabled", previous)


@pytest.mark.parametrize(
    ("expression", "expected"),
    [
        ("-9223372036854775808L", -(2**63)),
        ("9223372036854775807L", 2**63 - 1),
        ("+9223372036854775807L", 2**63 - 1),
        ("+-9223372036854775808L", -(2**63)),
        ("+(-9223372036854775808L)", -(2**63)),
        ("- 9223372036854775808L", -(2**63)),
        ("-(+9223372036854775807L)", -(2**63) + 1),
        ("- -9223372036854775807L", 2**63 - 1),
    ],
)
def test_signed_bigint_literals(spark, expression, expected):
    result = spark.sql(f"SELECT {expression} AS value")
    assert result.schema == T.StructType([T.StructField("value", T.LongType(), False)])
    assert [row.value for row in result.collect()] == [expected]


@pytest.mark.parametrize(
    "expression",
    [
        "9223372036854775808L",
        "+9223372036854775808L",
        "-9223372036854775809L",
        "-(9223372036854775808L)",
        "-(+9223372036854775808L)",
    ],
)
def test_bigint_literal_overflow_is_not_runtime_negation(spark, expression):
    with pytest.raises(PySparkException, match=r"(?i)bigint|INVALID_NUMERIC_LITERAL_RANGE"):
        spark.sql(f"SELECT {expression}").collect()
