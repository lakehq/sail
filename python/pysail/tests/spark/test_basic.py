# SPDX-License-Identifier: Apache-2.0

from datetime import date

import pandas as pd
import pyspark.sql.functions as F  # noqa: N812
import pytest
from pandas.testing import assert_frame_equal
from pyspark.sql.types import DateType, IntegerType, Row, StringType, StructField, StructType


@pytest.fixture(scope="module")
def udf_add_one():
    @F.udf(IntegerType())
    def add_one(x):
        if x is None:
            return None
        return x + 1

    return add_one


@pytest.fixture(scope="module")
def udf_add_x_y():
    @F.udf(IntegerType())
    def add_x_y(s):
        x, y = s["x"], s["y"]
        if x is None or y is None:
            return None
        return x + y

    return add_x_y


@pytest.fixture(scope="module")
def udf_add():
    @F.udf(IntegerType())
    def add(x, y):
        return x + y

    return add


@pytest.fixture(scope="module")
def df(spark):
    return spark.createDataFrame(
        [Row(a=1, b=Row(foo="hello")), Row(a=2, b=Row(foo="world"))],
        schema="a integer, b struct<foo: string>",
    )


@pytest.fixture(scope="module")
def simple_df(spark):
    return spark.createDataFrame(
        [Row(a=1, b="hello"), Row(a=2, b="world")],
        schema="a integer, b string",
    )


@pytest.fixture(scope="module")
def df_view(spark, df):
    name = "df"
    df.createOrReplaceTempView(name)
    yield name
    spark.catalog.dropTempView(name)


def test_data_frame_schema(df):
    assert df.schema == StructType(
        [
            StructField("a", IntegerType(), True),
            StructField("b", StructType([StructField("foo", StringType(), True)]), True),
        ]
    )


def test_range(spark):
    assert_frame_equal(spark.range(-1).toPandas(), pd.DataFrame({"id": []}, dtype="int64"))
    assert_frame_equal(
        spark.range(10, 0, -2, 3).toPandas().sort_values("id").reset_index(drop=True),
        pd.DataFrame({"id": [2, 4, 6, 8, 10]}, dtype="int64"),
    )


def test_create_data_frame(spark):
    assert_frame_equal(
        spark.createDataFrame([1, 2, 3], schema="long").toPandas(), pd.DataFrame({"value": [1, 2, 3]}, dtype="int64")
    )
    assert_frame_equal(
        spark.createDataFrame([(1, "a"), (2, "b")], schema="a integer, t string").toPandas(),
        pd.DataFrame({"a": [1, 2], "t": ["a", "b"]}).astype({"a": "int32"}),
    )


def test_schema_simple_string(spark):
    df = spark.range(1).selectExpr("struct(id, 1, 2.0D AS foo, id) as struct")
    assert df.schema.simpleString() == "struct<struct:struct<id:bigint,col2:int,foo:double,id:bigint>>"


def test_data_frame_operations(df):
    assert_frame_equal(
        df.selectExpr("a", "struct(a, b, 1 AS c, 2) AS s").sort("a").toPandas(),
        pd.DataFrame(
            {
                "a": [1, 2],
                "s": [
                    {"a": 1, "b": {"foo": "hello"}, "c": 1, "col4": 2},
                    {"a": 2, "b": {"foo": "world"}, "c": 1, "col4": 2},
                ],
            }
        ).astype({"a": "int32"}),
    )

    assert_frame_equal(
        df.select(F.col("a"), F.create_map(F.col("a"), df.b["foo"], F.lit(10), F.lit("foo")).alias("m"))
        .sort("a")
        .toPandas(),
        pd.DataFrame(
            {
                "a": [1, 2],
                "m": [
                    {1: "hello", 10: "foo"},
                    {2: "world", 10: "foo"},
                ],
            }
        ).astype({"a": "int32"}),
    )

    assert_frame_equal(
        df.select(F.abs(F.col("a"))).sort("abs(a)").toPandas(),
        pd.DataFrame(
            {
                "abs(a)": [1, 2],
            },
            dtype="int32",
        ),
    )

    assert_frame_equal(
        df.distinct()
        .dropDuplicates(["a"])
        .repartition(3)
        .repartition(2, "a")
        .toPandas()
        .sort_values("a")
        .reset_index(drop=True),
        pd.DataFrame(
            {
                "a": [1, 2],
                "b": [{"foo": "hello"}, {"foo": "world"}],
            }
        ).astype({"a": "int32"}),
    )

    assert_frame_equal(
        df.select("a", "b").sort("a").limit(1).toPandas(),
        pd.DataFrame(
            {
                "a": [1],
                "b": [{"foo": "hello"}],
            }
        ).astype({"a": "int32"}),
    )

    assert_frame_equal(
        df.select(df.b["foo"]).sort("b.foo").toPandas(),
        pd.DataFrame(
            {
                "b.foo": ["hello", "world"],
            }
        ),
    )

    assert_frame_equal(
        df.withColumn("c", F.col("a")).withColumn("a", F.col("b")).sort("c").toPandas(),
        pd.DataFrame(
            {
                "a": [{"foo": "hello"}, {"foo": "world"}],
                "b": [{"foo": "hello"}, {"foo": "world"}],
                "c": [1, 2],
            }
        ).astype({"c": "int32"}),
    )

    assert_frame_equal(
        df.drop("b").sort("a").toPandas(),
        pd.DataFrame(
            {
                "a": [1, 2],
            }
        ).astype({"a": "int32"}),
    )

    assert_frame_equal(
        df.orderBy(F.col("a").desc_nulls_first()).toPandas(),
        pd.DataFrame(
            {
                "a": [2, 1],
                "b": [{"foo": "world"}, {"foo": "hello"}],
            }
        ).astype({"a": "int32"}),
    )

    assert_frame_equal(
        df.withColumnsRenamed({"a": "c", "missing": "d"}).sort("c").toPandas(),
        pd.DataFrame(
            {
                "c": [1, 2],
                "b": [{"foo": "hello"}, {"foo": "world"}],
            }
        ).astype({"c": "int32"}),
    )

    assert_frame_equal(
        df.toDF("c", "d").sort("c").toPandas(),
        pd.DataFrame(
            {
                "c": [1, 2],
                "d": [{"foo": "hello"}, {"foo": "world"}],
            }
        ).astype({"c": "int32"}),
    )


def test_sql(spark):
    assert_frame_equal(
        spark.sql("SELECT 1").alias("a").select("a.*").toPandas(), pd.DataFrame({"1": [1]}, dtype="int32")
    )
    assert_frame_equal(
        spark.sql("SELECT 1").alias("a").selectExpr("a.*").toPandas(), pd.DataFrame({"1": [1]}, dtype="int32")
    )


def test_sql_temp_view(spark, df, df_view):
    assert_frame_equal(spark.sql(f"SELECT * FROM {df_view}").toPandas(), df.toPandas())  # noqa: S608


def test_write_json(spark, df, tmpdir):
    path = str(tmpdir.join("df.json"))
    df.write.json(path)
    out = spark.read.json(path).sort("a")
    assert_frame_equal(df.toPandas(), out.toPandas(), check_dtype=False)


def test_write_parquet(spark, df, tmpdir):
    path = str(tmpdir.join("df.parquet"))
    df.write.parquet(path)
    out = spark.read.parquet(path).sort("a")
    assert_frame_equal(df.toPandas(), out.toPandas(), check_dtype=False)


def test_write_partitioned_parquet(spark, df, tmpdir):
    path = str(tmpdir.join("df.parquet"))
    sub_path_1 = str(tmpdir.join("df.parquet/partition=123"))
    sub_path_2 = str(tmpdir.join("df.parquet/partition=456"))
    df.write.parquet(sub_path_1)
    df.write.parquet(sub_path_2)

    out = spark.read.parquet(path).groupBy("partition").count().sort("partition")
    expected = [Row(partition="123", count=2), Row(partition="456", count=2)]
    assert expected == out.collect()

    out = spark.read.parquet(path).filter(F.col("partition") == "456").sort("a")
    expected = df.toPandas()
    expected["partition"] = "456"
    assert_frame_equal(expected, out.toPandas(), check_dtype=False)


@pytest.mark.parametrize("infer_schema", [True, False])
def test_write_csv(spark, simple_df, tmpdir, infer_schema):
    # `simple_df` is `a INT, b STRING`. Spark's `inferSchema` default is
    # `False`, so a default round-trip reads `a` back as STRING. The test
    # is parametrized to pin both behaviors.
    # `inferSchema=True` preserves types; `False` (the Spark default) reads
    # every column back as STRING.
    expected_typed = simple_df.toPandas() if infer_schema else simple_df.toPandas().astype(str)

    path = str(tmpdir.join(f"simple_df_0_{infer_schema}.csv"))
    simple_df.write.csv(path)
    expected = expected_typed.copy()
    expected.columns = [f"_c{i}" for i in range(expected.shape[1])]
    assert_frame_equal(
        expected,
        spark.read.option("inferSchema", infer_schema).csv(path).sort("_c0").toPandas(),
        check_dtype=False,
    )

    path = str(tmpdir.join(f"simple_df_1_{infer_schema}.csv"))
    simple_df.write.csv(path, header=False)
    expected = expected_typed.copy()
    expected.columns = [f"_c{i}" for i in range(expected.shape[1])]
    assert_frame_equal(
        expected,
        spark.read.option("inferSchema", infer_schema).csv(path).sort("_c0").toPandas(),
        check_dtype=False,
    )

    path = str(tmpdir.join(f"simple_df_2_{infer_schema}.csv"))
    simple_df.write.csv(path)
    expected = expected_typed.copy()
    expected.columns = [f"_c{i}" for i in range(expected.shape[1])]
    assert_frame_equal(
        expected,
        spark.read.option("inferSchema", infer_schema).csv(path, header=False).sort("_c0").toPandas(),
        check_dtype=False,
    )

    path = str(tmpdir.join(f"simple_df_3_{infer_schema}.csv"))
    simple_df.write.csv(path, header=True)
    assert_frame_equal(
        expected_typed,
        spark.read.option("inferSchema", infer_schema).csv(path, header=True).sort("a").toPandas(),
        check_dtype=False,
    )


@pytest.mark.spark(skip_if_jvm=True, reason="Tests Sail's nested and multiple generator support")
def test_explode(spark):
    assert_frame_equal(
        spark.createDataFrame(
            [
                Row(a=[1, 2, None], b={"m": 3.0, "n": 4.0}, c="foo"),
                Row(a=[], b={"p": 1.0}, c="bar"),
                Row(a=None, b={"q": 2.0}, c="baz"),
            ]
        )
        .select(
            (F.explode_outer("a") + F.lit(1)).alias("d"),
            F.posexplode(F.col("a")),
            F.col("c"),
        )
        .toPandas(),
        pd.DataFrame(
            {
                "d": [2, 2, 2, 3, 3, 3, None, None, None],
                "pos": [0, 1, 2] * 3,
                "col": [1, 2, None] * 3,
                "c": ["foo"] * 9,
            }
        ).astype({"pos": "int32"}),
    )

    assert_frame_equal(
        spark.createDataFrame([Row(a=[[1, 2], None], b={"m": 3.0, "n": 4.0})])
        .select(
            F.posexplode_outer(F.explode("a")).alias("p", "a"),
            F.posexplode("b").alias("q", "k", "v"),
        )
        .toPandas(),
        pd.DataFrame(
            {
                "p": [0, 0, 1, 1, None, None],
                "a": [1, 1, 2, 2, None, None],
                "q": [0, 1] * 3,
                "k": ["m", "n"] * 3,
                "v": [3.0, 4.0] * 3,
            }
        ).astype({"q": "int32"}),
    )


def test_inline_null_struct(spark):
    data = spark.createDataFrame(
        [
            Row(structlist=[Row(b=1, c=2), Row(b=3, c=4)]),
            Row(structlist=[Row(b=None, c=5), None]),
            Row(structlist=[]),
        ]
    )

    assert [tuple(x) for x in data.select(F.inline("structlist")).collect()] == [
        (1, 2),
        (3, 4),
        (None, 5),
        (None, None),
    ]
    assert [tuple(x) for x in data.select(F.inline_outer("structlist")).collect()] == [
        (1, 2),
        (3, 4),
        (None, 5),
        (None, None),
        (None, None),
    ]


@pytest.mark.spark(cross_version=True)
def test_udf(df, udf_add_one, udf_add_x_y, udf_add):
    assert_frame_equal(
        df.sort("a").limit(1).select(udf_add_one(F.col("a"))).toPandas(),
        pd.DataFrame({"add_one(a)": [2]}, dtype="int32"),
    )
    assert_frame_equal(
        df.select(udf_add_one(F.col("a"))).sort("add_one(a)").toPandas(),
        pd.DataFrame({"add_one(a)": [2, 3]}, dtype="int32"),
    )
    assert_frame_equal(
        df.withColumn("x", F.col("a"))
        .withColumn("y", F.col("a"))
        .select(udf_add_x_y(F.struct(F.col("x"), F.col("y"))).alias("u"))
        .sort("u")
        .toPandas(),
        pd.DataFrame({"u": [2, 4]}, dtype="int32"),
    )
    assert_frame_equal(
        df.select(udf_add(F.col("a"), F.col("a"))).sort("add(a, a)").toPandas(),
        pd.DataFrame({"add(a, a)": [2, 4]}, dtype="int32"),
    )


@pytest.mark.spark(cross_version=True)
def test_udf_binary_view_input(spark, tmp_path):
    path = str(tmp_path / "binary.parquet")
    spark.createDataFrame([(b"value",)], "value BINARY").write.parquet(path)

    identity = F.udf(lambda value: value, "binary")
    actual = spark.read.parquet(path).select(identity("value").alias("value")).collect()
    assert actual == [Row(value=b"value")]


def test_sql_with_clause(spark, df, df_view):
    assert_frame_equal(
        spark.sql(f"WITH test AS (SELECT * FROM {df_view}) SELECT * FROM test").toPandas(),  # noqa: S608
        df.toPandas(),
    )


def test_sql_named_window_clause(spark, df_view):
    assert_frame_equal(
        spark.sql(f"SELECT min(a) OVER w AS min FROM {df_view} WINDOW w AS (ORDER BY a)").toPandas(),  # noqa: S608
        pd.DataFrame({"min": [1, 1]}, dtype="int32"),
    )

    with pytest.raises(Exception, match=r"Name w is used more than once in WINDOW clause"):
        spark.sql(
            f"SELECT min(a) OVER w AS min FROM {df_view} WINDOW w AS (ORDER BY a), w AS (ORDER BY a)"  # noqa: S608
        ).toPandas()

    with pytest.raises(Exception, match=r"undefined window"):
        spark.sql(f"SELECT min(a) OVER w AS min FROM {df_view}").toPandas()  # noqa: S608


@pytest.mark.spark(skip_if_jvm=True, reason="Uses Sail's dollar-prefixed SQL parameters")
def test_sql_parameters(spark):
    actual = spark.sql("SELECT 1 AS text WHERE $1 > 'a'", ["b"]).toPandas()
    expected = pd.DataFrame({"text": [1]}).astype({"text": "int32"})
    assert_frame_equal(actual, expected)
    actual = spark.sql("SELECT 1 AS text WHERE $foo > 'a'", {"foo": "b"}).toPandas()
    expected = pd.DataFrame({"text": [1]}).astype({"text": "int32"})
    assert_frame_equal(actual, expected)


@pytest.mark.spark(version=">=4", reason="Uses DataFrame arguments in spark.sql()")
def test_sql_dataframe_argument(spark):
    df = spark.range(10)
    actual = spark.sql(
        "SELECT * FROM {df} WHERE id > {bound1} AND id < :bound2",
        df=df,
        bound1=7,
        args={"bound2": 9},
    ).toPandas()
    expected = pd.DataFrame({"id": [8]}, dtype="int64")
    assert_frame_equal(actual, expected)


def _date_df(spark):
    schema = StructType([StructField("date_col", DateType(), True)])
    return spark.createDataFrame([(date(2024, 1, 15),)], schema)


def _assert_coalesce_string_date_ansi_error(df):
    actual = df.select(F.coalesce(F.lit("default"), F.col("date_col")).alias("c"))
    assert actual.schema.simpleString() == "struct<c:date>"
    with pytest.raises(Exception, match=r"."):
        actual.collect()


def test_coalesce_string_literal_and_date_default_ansi_enabled(spark):
    # This configuration is enabled by test fixture.
    assert spark.conf.get("spark.sql.ansi.enabled") == "true"
    df = _date_df(spark)
    _assert_coalesce_string_date_ansi_error(df)


def test_coalesce_string_literal_and_date_ansi_disabled(spark):
    original = spark.conf.get("spark.sql.ansi.enabled")
    spark.conf.set("spark.sql.ansi.enabled", "false")
    try:
        df = _date_df(spark)
        actual = df.select(F.coalesce(F.lit("default"), F.col("date_col")).alias("c"))
        assert actual.schema.simpleString() == "struct<c:string>"
        assert actual.collect() == [Row(c="default")]

        actual = df.select(F.coalesce(F.col("date_col"), F.lit("default")).alias("c"))
        assert actual.schema.simpleString() == "struct<c:string>"
        assert actual.collect() == [Row(c="2024-01-15")]
    finally:
        spark.conf.set("spark.sql.ansi.enabled", original)


def test_coalesce_string_literal_and_date_ansi_enabled(spark):
    original = spark.conf.get("spark.sql.ansi.enabled")
    spark.conf.set("spark.sql.ansi.enabled", "true")
    try:
        df = _date_df(spark)
        _assert_coalesce_string_date_ansi_error(df)

        actual = df.select(F.coalesce(F.col("date_col"), F.lit("default")).alias("c"))
        assert actual.schema.simpleString() == "struct<c:date>"
        assert actual.collect() == [Row(c=date(2024, 1, 15))]
    finally:
        spark.conf.set("spark.sql.ansi.enabled", original)


def test_select_expression(df):
    assert_frame_equal(df.selectExpr("b.foo").toPandas(), pd.DataFrame({"foo": ["hello", "world"]}))
    assert_frame_equal(df.selectExpr("b.*").toPandas(), pd.DataFrame({"foo": ["hello", "world"]}))


@pytest.mark.spark(version=">=4.3", reason="Requires the hmac function added in Spark 4.3")
def test_hmac_sha256(spark):
    """Test HMAC-SHA256 function through SQL.

    Verifies that the HMAC function produces the correct hex output
    when executed through Spark Connect.
    """
    import hashlib
    import hmac

    # Compute the expected SHA-256 HMAC of "message" with key "key".
    expected = hmac.new(b"key", b"message", hashlib.sha256).hexdigest().upper()

    # Execute the HMAC query through Spark Connect.
    result = spark.sql("SELECT hex(hmac('key', 'message'))").collect()

    # The result should be a single row with a single column.
    assert len(result) == 1, f"Expected 1 row, got {len(result)}"
    actual = result[0][0]

    # Compare the hex strings (case-insensitive).
    assert actual is not None, "HMAC result should not be None"
    assert str(actual).upper() == expected, f"HMAC result mismatch: expected {expected}, got {actual!s}"


@pytest.mark.spark(version=">=4.3", reason="Requires the hmac function added in Spark 4.3")
def test_hmac_column_name(spark):
    """The default algorithm is part of the column name, as in Spark.

    The PySpark doctest for `hmac` compares the `show()` header verbatim.
    """
    assert spark.sql("SELECT hex(hmac('key', 'message'))").columns == ["hex(hmac(key, message, SHA-256))"]
    assert spark.sql("SELECT hex(hmac('key', 'message', 'SHA-1'))").columns == ["hex(hmac(key, message, SHA-1))"]


@pytest.mark.skip(reason="not implemented")
def test_stream(spark):
    spark.readStream.format("rate").load().writeStream.format("console").start()


def test_large_plan_no_proto_recursion_limit(spark):
    # Build a large plan and make sure the protocol buffers message can be handled correctly
    # without hitting the default recursion limit (100) of the prost library.
    # Note that this test requires a large stack size beyond the default,
    # so the test setup contains configuration to accommodate this.
    df = spark.range(0, 10)
    for i in range(50):
        df = df.withColumn(f"c{i}", F.lit("v"))
    assert df.count() == 10
