# SPDX-License-Identifier: Apache-2.0

from decimal import Decimal

import pytest
from pyspark.sql import Row

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="spark-avro module is not configured on default JVM Spark")


def test_avro_void_records(spark, tmp_path):
    path = str(tmp_path / "void")
    spark.sql("SELECT NULL AS n FROM range(7)").coalesce(1).write.format("avro").save(path)
    df = spark.read.format("avro").load(path)
    assert df.schema.simpleString() == "struct<n:void>"
    assert df.count() == 7
    assert df.collect() == [Row(n=None)] * 7


def test_avro_mixed_void_records(spark, tmp_path):
    path = str(tmp_path / "mixed")
    spark.sql("SELECT id, NULL AS n, CAST(NULL AS INT) AS i FROM range(3)").write.format("avro").save(path)
    df = spark.read.format("avro").load(path)
    assert df.schema.simpleString() == "struct<id:bigint,n:void,i:int>"
    assert df.orderBy("id").collect() == [Row(id=i, n=None, i=None) for i in range(3)]


@pytest.mark.parametrize(
    ("schema", "error"),
    [
        ("n DOUBLE", "schema is incompatible"),
        ("b INT", "schema is incompatible"),
        ("s BINARY", "schema is incompatible"),
        ("a ARRAY<FLOAT>", "schema is incompatible"),
        ("d DECIMAL(9,3)", "AVRO_INCOMPATIBLE_READ_TYPE"),
        ("d DECIMAL(5,1)", "AVRO_INCOMPATIBLE_READ_TYPE"),
    ],
)
def test_avro_reject_incompatible_schema(spark, tmp_path, schema, error):
    path = str(tmp_path / "incompatible")
    spark.sql(
        """
        SELECT 9007199254740993L AS n, true AS b, 'abc' AS s, array(1,2) AS a, CAST(-1.28 AS DECIMAL(9,2)) AS d
        """
    ).write.format("avro").save(path)
    with pytest.raises(Exception, match=error):
        spark.read.format("avro").schema(schema).load(path).collect()


def test_avro_schema_promotion(spark, tmp_path):
    path = str(tmp_path / "promotion")
    spark.sql("SELECT 123 AS n, CAST(-1.28 AS DECIMAL(9,2)) AS d").write.format("avro").save(path)
    df = spark.read.format("avro").schema("n DOUBLE, d DECIMAL(10,3)").load(path)
    assert df.collect() == [Row(n=123.0, d=Decimal("-1.280"))]


def test_avro_nested_void(spark, tmp_path):
    path = str(tmp_path / "nested")
    spark.sql("SELECT array(NULL, NULL) AS a, named_struct('i', 1, 'n', NULL) AS s").write.format("avro").save(path)
    df = spark.read.format("avro").load(path)
    assert df.schema.simpleString() == "struct<a:array<void>,s:struct<i:int,n:void>>"
    assert df.collect() == [Row(a=[None, None], s=Row(i=1, n=None))]


def test_avro_read_long_temporal_types(spark, tmp_path):
    path = str(tmp_path / "temporal")
    spark.sql("SELECT -1L AS ts, 1000L AS ntz, -1L AS dt, 86400000L AS dt2").write.format("avro").save(path)
    df = spark.read.format("avro").schema("ts TIMESTAMP, ntz TIMESTAMP_NTZ, dt DATE, dt2 DATE").load(path)
    rows = df.selectExpr(
        "unix_micros(ts)", "cast(ntz as string)", "cast(dt as string)", "cast(dt2 as string)"
    ).collect()
    assert rows == [(-1000, "1970-01-01 00:00:01", "1970-01-01", "1970-01-02")]


def test_avro_decimal_raw_bytes(spark, tmp_path):
    path = str(tmp_path / "decimal")
    spark.sql("SELECT CAST(-1.28 AS DECIMAL(9,2)) AS d, CAST(NULL AS DECIMAL(9,2)) AS n").write.format("avro").save(
        path
    )
    # Avro bytes decimals use minimal two's-complement encoding. A fixed
    # decimal of the same precision would retain its leading sign bytes.
    df = spark.read.format("avro").schema("d BINARY, n BINARY").load(path)
    assert df.collect() == [Row(d=b"\x80", n=None)]


def test_avro_interval_storage(spark, tmp_path):
    path = str(tmp_path / "interval")
    spark.sql(
        """
        SELECT INTERVAL '-1-2' YEAR TO MONTH AS ym, INTERVAL '-1 00:00:04.123456' DAY TO SECOND AS ds
        """
    ).write.format("avro").save(path)
    df = spark.read.format("avro").load(path)
    assert df.schema.simpleString() == "struct<ym:interval year to month,ds:interval day to second>"
    assert df.selectExpr("cast(ym as string)", "cast(ds as string)").collect() == [
        ("INTERVAL '-1-2' YEAR TO MONTH", "INTERVAL '-1 00:00:04.123456' DAY TO SECOND")
    ]
    raw = spark.read.format("avro").schema("ym INT, ds BIGINT").load(path)
    assert raw.collect() == [Row(ym=-14, ds=-86404123456)]
    with pytest.raises(Exception, match="AVRO_INCOMPATIBLE_READ_TYPE"):
        spark.read.format("avro").schema("ds TIMESTAMP").load(path).collect()


def test_avro_zero_width_struct(spark, tmp_path):
    path = str(tmp_path / "zero_width")
    spark.sql("SELECT named_struct('n', NULL) AS s FROM range(7)").coalesce(1).write.format("avro").save(path)
    df = spark.read.format("avro").load(path)
    assert df.count() == 7
    assert df.collect() == [Row(s=Row(n=None))] * 7


def test_avro_interval_qualifiers(spark, tmp_path):
    path = str(tmp_path / "qualifiers")
    spark.sql(
        """
        SELECT INTERVAL '5' DAY AS d, array(INTERVAL '1' DAY, NULL) AS a,
               named_struct('i', INTERVAL '-1-2' YEAR TO MONTH, 'n', NULL) AS s
        """
    ).write.format("avro").save(path)
    df = spark.read.format("avro").load(path)
    rows = df.selectExpr("typeof(d)", "typeof(a)", "cast(s.i as string)", "s.n", "a[1] IS NULL").collect()
    assert rows == [("interval day", "array<interval day>", "INTERVAL '-1-2' YEAR TO MONTH", None, True)]
