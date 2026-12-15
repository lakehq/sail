# SPDX-License-Identifier: Apache-2.0

import pyarrow as pa
import pytest
from pyspark.sql import Row
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql import types as T  # noqa: N812


def test_aggregate_issue_3274_map_zip_with_non_null_merge(spark):
    source = spark.createDataFrame([(1, {"a": 1}), (1, {"a": 2, "b": 3})], "k int, m map<string,bigint>")
    zero = F.lit(0).cast("bigint")
    result = source.groupBy("k").agg(
        F.aggregate(
            F.collect_list("m"),
            F.create_map().cast("map<string,bigint>"),
            lambda acc, x: F.map_zip_with(
                acc,
                x,
                lambda _k, v1, v2: F.coalesce(v1, zero) + F.coalesce(v2, zero),
            ),
        ).alias("s")
    )
    assert result.schema == T.StructType(
        [
            T.StructField("k", T.IntegerType(), nullable=True),
            T.StructField("s", T.MapType(T.StringType(), T.LongType(), valueContainsNull=True), nullable=True),
        ]
    )
    assert result.collect() == [Row(k=1, s={"a": 3, "b": 3})]


@pytest.mark.parametrize(
    ("query", "expected_type", "expected_value"),
    [
        (
            "SELECT aggregate(array(1, CAST(NULL AS INT)), map('a', 0), (acc, x) -> map('a', x)) AS res",
            T.MapType(T.StringType(), T.IntegerType(), valueContainsNull=True),
            {"a": None},
        ),
        (
            "SELECT aggregate(CAST(array() AS ARRAY<INT>), map('a', 0), (acc, x) -> map('a', x)) AS res",
            T.MapType(T.StringType(), T.IntegerType(), valueContainsNull=True),
            {"a": 0},
        ),
        (
            "SELECT aggregate(array(1, CAST(NULL AS INT)), array(0), (acc, x) -> array(x)) AS res",
            T.ArrayType(T.IntegerType(), containsNull=True),
            [None],
        ),
        (
            "SELECT aggregate(CAST(array() AS ARRAY<INT>), array(0), (acc, x) -> array(x)) AS res",
            T.ArrayType(T.IntegerType(), containsNull=True),
            [0],
        ),
        (
            "SELECT aggregate(array(1, 2), CAST(array() AS ARRAY<MAP<STRING, BIGINT>>), (acc, x) -> array(map('k', CAST(x AS BIGINT)))) AS res",
            T.ArrayType(T.MapType(T.StringType(), T.LongType(), valueContainsNull=True), containsNull=True),
            [{"k": 2}],
        ),
        (
            "SELECT aggregate(array(1, 2), CAST(map() AS MAP<STRING, ARRAY<INT>>), (acc, x) -> map('k', array(1))) AS res",
            T.MapType(T.StringType(), T.ArrayType(T.IntegerType(), containsNull=True), valueContainsNull=True),
            {"k": [1]},
        ),
        (
            "SELECT aggregate(array(1, 2), named_struct('a', 0, 'b', 1), (acc, x) -> named_struct('b', acc.a + x, 'a', acc.b + 1)) AS res",
            T.StructType(
                [
                    T.StructField("a", T.IntegerType(), nullable=True),
                    T.StructField("b", T.IntegerType(), nullable=True),
                ]
            ),
            Row(a=3, b=3),
        ),
        (
            "SELECT aggregate(array(1, CAST(NULL AS INT)), named_struct('s', named_struct('a', 0)), (acc, x) -> named_struct('s', named_struct('a', x))) AS res",
            T.StructType(
                [
                    T.StructField(
                        "s",
                        T.StructType([T.StructField("a", T.IntegerType(), nullable=True)]),
                        nullable=True,
                    )
                ]
            ),
            Row(s=Row(a=None)),
        ),
        (
            "SELECT aggregate(array(1, CAST(NULL AS INT)), map(named_struct('k', 0), 1), (acc, x) -> map(named_struct('k', x), 2)) AS res",
            T.MapType(
                T.StructType([T.StructField("k", T.IntegerType(), nullable=True)]),
                T.IntegerType(),
                valueContainsNull=True,
            ),
            {Row(k=None): 2},
        ),
    ],
    ids=[
        "map-non-null-to-nullable",
        "map-non-null-empty-array",
        "array-non-null-to-nullable",
        "array-non-null-empty-array",
        "nested-array-of-map",
        "nested-map-of-array",
        "struct-swapped-names",
        "nested-struct-of-struct",
        "map-struct-key-nullable-field",
    ],
)
def test_aggregate_output_schema_nested_nullability(spark, query, expected_type, expected_value):
    result = spark.sql(query)
    assert result.schema == T.StructType([T.StructField("res", expected_type, nullable=True)])
    assert result.collect()[0].res == expected_value


def test_aggregate_nested_inside_transform_and_aggregate(spark):
    result = spark.sql(
        """
        SELECT
          transform(
            array(array(1), array(2, CAST(NULL AS INT))),
            inner -> aggregate(inner, map('a', 0), (acc, x) -> map('a', x))
          ) AS transformed,
          aggregate(
            array(array(map('a', 1L)), array(map('b', 2L), map('a', 3L))),
            CAST(map() AS MAP<STRING, BIGINT>),
            (outer_acc, inner) -> aggregate(
              inner,
              outer_acc,
              (acc, m) -> map_zip_with(acc, m, (k, v1, v2) -> coalesce(v1, 0L) + coalesce(v2, 0L))
            )
          ) AS aggregated
        """
    )
    assert result.schema == T.StructType(
        [
            T.StructField(
                "transformed",
                T.ArrayType(
                    T.MapType(T.StringType(), T.IntegerType(), valueContainsNull=True),
                    containsNull=True,
                ),
                nullable=False,
            ),
            T.StructField(
                "aggregated",
                T.MapType(T.StringType(), T.LongType(), valueContainsNull=True),
                nullable=True,
            ),
        ]
    )
    assert result.collect() == [Row(transformed=[{"a": 1}, {"a": None}], aggregated={"a": 4, "b": 2})]


def test_aggregate_finish_sees_widened_accumulator_and_handles_null_rows(spark):
    source = spark.createDataFrame(
        [(1, None), (2, [None]), (3, [5])],
        "id int, arr array<int>",
    )
    result = source.select(
        "id",
        F.aggregate(
            "arr",
            F.named_struct(F.lit("a"), F.lit(0)),
            lambda _acc, x: F.named_struct(F.lit("a"), x),
            lambda acc: F.named_struct(
                F.lit("missing"),
                acc.getField("a").isNull(),
                F.lit("val"),
                F.coalesce(acc.getField("a"), F.lit(-1)),
            ),
        ).alias("res"),
    ).orderBy("id")
    assert result.schema == T.StructType(
        [
            T.StructField("id", T.IntegerType(), nullable=True),
            T.StructField(
                "res",
                T.StructType(
                    [
                        T.StructField("missing", T.BooleanType(), nullable=False),
                        T.StructField("val", T.IntegerType(), nullable=False),
                    ]
                ),
                nullable=True,
            ),
        ]
    )
    assert result.collect() == [
        Row(id=1, res=None),
        Row(id=2, res=Row(missing=True, val=-1)),
        Row(id=3, res=Row(missing=False, val=5)),
    ]


@pytest.mark.spark(version=">=4", reason="Uses Arrow table input")
def test_aggregate_arrow_map_and_sliced_zero_nullability(spark):
    # Slice away a prefix row so `zero` enters `aggregate` with a non-zero Arrow slice offset
    # and strictly non-nullable map values, while merge produces nullable map values.
    map_ty = pa.map_(pa.string(), pa.field("value", pa.int64(), nullable=False))
    zero_maps = pa.array([{"prefix": 9}, {"a": 1}, {"a": 2}], type=map_ty).slice(1, 2)
    lists = pa.array([[1, None], [3]], type=pa.list_(pa.int64()))
    source = spark.createDataFrame(pa.table({"arr": lists, "zero": zero_maps}))

    result = source.select(
        F.aggregate(
            "arr",
            F.col("zero"),
            lambda acc, x: F.map_zip_with(
                acc,
                F.create_map(F.lit("a"), x),
                lambda _k, v1, v2: v1 + v2,
            ),
        ).alias("res")
    )
    assert result.schema == T.StructType(
        [
            T.StructField(
                "res",
                T.MapType(T.StringType(), T.LongType(), valueContainsNull=True),
                nullable=True,
            )
        ]
    )
    assert [row.res for row in result.collect()] == [{"a": None}, {"a": 5}]
