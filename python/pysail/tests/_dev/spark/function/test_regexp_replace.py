# SPDX-License-Identifier: Apache-2.0

"""Tests for regexp_replace replacement string translation and execution."""

import pytest
from pyspark.errors import PySparkException
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql import types as T  # noqa: N812


def test_regexp_replace_group_followed_by_word_char(spark):
    df = spark.createDataFrame([("rank",), ("rank_region",), ("region_rank",)], "f string")
    assert [r[0] for r in df.select(F.regexp_replace("f", "(^|_)rank(_|$)", "$1rank_plus$2")).collect()] == [
        "rank_plus",
        "rank_plus_region",
        "region_rank_plus",
    ]
    assert [r[0] for r in df.select(F.regexp_replace("f", "(^|_)rank(_|$)", "$1_foo$2")).collect()] == [
        "_foo",
        "_foo_region",
        "region__foo",
    ]
    assert [r[0] for r in df.select(F.regexp_replace("f", "(^|_)rank(_|$)", "$1-x-$2")).collect()] == [
        "-x-",
        "-x-_region",
        "region_-x-",
    ]
    with pytest.raises(PySparkException):
        df.select(F.regexp_replace("f", "(^|_)rank(_|$)", "${1}rank_plus${2}")).collect()


def test_regexp_replace_multidigit_named_and_escapes(spark):
    twelve_groups = "(a)(b)(c)(d)(e)(f)(g)(h)(i)(j)(k)(l)"
    df = spark.createDataFrame(
        [("a", "abcdefghijkl", "123", "ac", "https://www.example.com/path/to/page")],
        "s1 string, s12 string, num string, opt string, url string",
    )
    row = df.select(
        F.regexp_replace("s1", "(a)", "$10").alias("lt10"),
        F.regexp_replace("s12", twelve_groups, "$10").alias("ge10"),
        F.regexp_replace("s12", twelve_groups, "$13").alias("ge10_oob"),
        F.regexp_replace("s1", "(a)", "$0").alias("g0"),
        F.regexp_replace("num", r"(?<n>\d+)", "${n}x").alias("named"),
        F.regexp_replace("s1", "(a)", r"\$1foo").alias("escaped_dollar"),
        F.regexp_replace("s1", "(a)", r"\\$1").alias("escaped_backslash_group"),
        F.regexp_replace("s1", "(a)", r"\\1").alias("escaped_backslash_digit"),
        F.regexp_replace("opt", "(a)(b)?(c)", "$1-$2-$3").alias("optional"),
        F.regexp_replace("url", r"^https?://(?:www\.)?([^/]+)/.*$", "$1").alias("short_url"),
    ).collect()[0]

    assert row["lt10"] == "a0"
    assert row["ge10"] == "j"
    assert row["ge10_oob"] == "a3"
    assert row["g0"] == "a"
    assert row["named"] == "123x"
    assert row["escaped_dollar"] == "$1foo"
    assert row["escaped_backslash_group"] == r"\a"
    assert row["escaped_backslash_digit"] == r"\1"
    assert row["optional"] == "a--c"
    assert row["short_url"] == "example.com"


@pytest.mark.parametrize("rep", ["$2", "$", "$$", "\\", "${missing}", "${1}"])
def test_regexp_replace_invalid_reference_errors_only_on_match(spark, rep):
    no_match = spark.createDataFrame([("zzz",)], "s string").select(F.regexp_replace("s", "(a)", rep))
    assert no_match.collect()[0][0] == "zzz"

    matched = spark.createDataFrame([("a",)], "s string").select(F.regexp_replace("s", "(a)", rep))
    with pytest.raises(PySparkException):
        matched.collect()


def test_regexp_replace_column_pattern_and_replacement_distributed(spark):
    schema = T.StructType(
        [
            T.StructField("id", T.IntegerType(), nullable=False),
            T.StructField("s", T.StringType(), nullable=True),
            T.StructField("p", T.StringType(), nullable=True),
            T.StructField("r", T.StringType(), nullable=True),
        ]
    )
    rows = [
        (0, "rank", "(^|_)rank(_|$)", "$1rank_plus$2"),
        (1, "rank_region", "(^|_)rank(_|$)", "$1rank_plus$2"),
        (2, "region_rank", "(^|_)rank(_|$)", "$1-x-$2"),
        (3, "abcdefghijkl", "(a)(b)(c)(d)(e)(f)(g)(h)(i)(j)(k)(l)", "$10-$13"),
        (4, "zzz", "(a)", "$2"),
        (5, "a", "(a)", r"\$1\\$1"),
        (6, None, "[", "$9"),
        (7, "abc", "(a)", None),
    ]
    df = spark.createDataFrame(rows, schema).repartition(3)
    actual = df.select("id", F.regexp_replace(F.col("s"), F.col("p"), F.col("r")).alias("res")).orderBy("id").collect()
    assert [(r["id"], r["res"]) for r in actual] == [
        (0, "rank_plus"),
        (1, "rank_plus_region"),
        (2, "region_-x-"),
        (3, "j-a3"),
        (4, "zzz"),
        (5, r"$1\a"),
        (6, None),
        (7, None),
    ]

    short_df = spark.createDataFrame(
        [
            (0, "https://www.example.com/path"),
            (1, "https://www.example.com/path\nmore"),
            (2, "not-a-url"),
            (3, None),
        ],
        "id int, url string",
    ).repartition(3)
    short_actual = (
        short_df.select("id", F.regexp_replace("url", r"^https?://(?:www\.)?([^/]+)/.*$", "$1").alias("host"))
        .orderBy("id")
        .collect()
    )
    assert [(r["id"], r["host"]) for r in short_actual] == [
        (0, "example.com"),
        (1, "https://www.example.com/path\nmore"),
        (2, "not-a-url"),
        (3, None),
    ]


def test_regexp_replace_nullability_dataframe_api(spark):
    schema = T.StructType(
        [
            T.StructField("nn", T.StringType(), nullable=False),
            T.StructField("nl", T.StringType(), nullable=True),
        ]
    )
    df = spark.createDataFrame([("rank", "rank")], schema)
    out = df.select(
        F.regexp_replace("nn", "(^|_)rank(_|$)", "$1rank_plus$2").alias("from_nn"),
        F.regexp_replace("nl", "(^|_)rank(_|$)", "$1rank_plus$2").alias("from_nl"),
        F.regexp_replace("nn", "^(rank).*$", "$1").alias("short_nn"),
    )
    assert out.schema["from_nn"].nullable is False
    assert out.schema["from_nl"].nullable is True
    assert out.schema["short_nn"].nullable is False
    row = out.collect()[0]
    assert (row["from_nn"], row["from_nl"], row["short_nn"]) == ("rank_plus", "rank_plus", "rank")
