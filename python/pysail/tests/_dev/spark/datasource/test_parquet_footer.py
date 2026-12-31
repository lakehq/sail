# SPDX-License-Identifier: Apache-2.0

import base64
import json
from datetime import timedelta
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import types

from pysail.testing.spark.utils.common import pyspark_version


def test_parquet_spark_footer_intervals(spark, tmp_path):
    # JVM Spark writes intervals as ordinary INT64 microseconds and INT32 months.
    hour = types.DayTimeIntervalType.HOUR
    logical = (
        types.StructType()
        .add("elapsed", types.DayTimeIntervalType(hour, hour))
        .add("period", types.YearMonthIntervalType())
    )
    physical = pa.table({"elapsed": pa.array([7_200_000_000], pa.int64()), "period": pa.array([14], pa.int32())})
    metadata = {b"org.apache.spark.sql.parquet.row.metadata": logical.json().encode()}
    with pq.ParquetWriter(tmp_path / "a.parquet", physical.schema, store_schema=False) as writer:
        writer.add_key_value_metadata(metadata)
        writer.write_table(physical)

    reader = spark.read.option("mergeSchema", True)
    df = reader.parquet(str(tmp_path))
    assert df.schema == logical
    assert df.selectExpr("elapsed", "EXTRACT(YEAR FROM period)", "EXTRACT(MONTH FROM period)").collect() == [
        (timedelta(hours=2), 1, 2)
    ]

    pq.write_table(physical, tmp_path / "b.parquet")
    with pytest.raises(Exception, match=r"CANNOT_MERGE|Cannot merge"):
        _ = reader.parquet(str(tmp_path)).schema


@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("other", ["same", "storage", "mllib"])
def test_parquet_merge_vector_udt(spark, tmp_path, nested, other):
    from pyspark.ml.linalg import VectorUDT
    from pyspark.mllib.linalg import VectorUDT as MllibVectorUDT
    from pyspark.sql.pandas.types import to_arrow_schema

    def schema(data_type, marker):
        if nested:
            data_type = types.StructType().add("vector", data_type)
        return types.StructType().add("v", data_type).add(marker, types.IntegerType())

    vector = VectorUDT()
    storage = vector.sqlType()
    right = {"same": vector, "storage": storage, "mllib": MllibVectorUDT()}[other]
    for name, value_type in [("a", vector), ("b", right)]:
        physical = to_arrow_schema(schema(storage, name))
        with pq.ParquetWriter(tmp_path / f"{name}.parquet", physical, store_schema=False) as writer:
            writer.add_key_value_metadata(
                {"org.apache.spark.sql.parquet.row.metadata": schema(value_type, name).json()}
            )
            writer.write_table(pa.Table.from_batches([], schema=physical))

    reader = spark.read.option("mergeSchema", True)
    if other == "same":
        assert reader.parquet(str(tmp_path)).schema == schema(vector, "a").add("b", types.IntegerType())
    else:
        with pytest.raises(Exception, match=r"CANNOT_MERGE|Cannot merge"):
            _ = reader.parquet(str(tmp_path)).schema


@pytest.mark.parametrize("binary_as_string", [False, True])
def test_parquet_annotated_byte_arrays(spark, tmp_path, binary_as_string):
    # parquet-mr ExampleParquetWriter. ENUM and BSON have distinct logical types
    # even though both use BYTE_ARRAY storage, like the unannotated raw column.
    path = tmp_path / "annotations.parquet"
    path.write_bytes(
        base64.b64decode(
            "UEFSMRUAFRoVGhXbscWTChwVAhUAFQYVCAAAAgAAAAMBAwAAAHJlZBUAFSAVIBXS+rKPDRwVAhUAFQYVCAAAAwAAAAMCAAUAAAAFAAAAABUA"
            "FRwVHBXXyM3GDRwVAhUAFQYVCAAAAwAAAAMCAAMAAABhYmMZHBYIFUgWAAAZFgYAGRwWUBVOFgAAGRYKABkcFp4BFUoWAAAZFgYAFQIZXEgB"
            "bRUEABUMJQIYCGNhdGVnb3J5JQhMTAAAADUCGAFzFQQAFQwlAhgDZG9jJShM3AAAABUMJQIYA3JhdwAWAhkcGTwmABwVDBk1AAYIGRgIY2F0"
            "ZWdvcnkVABYCFkgWSCYISRwVABUAFQIAPBYGAAAW6AEVGgAmABwVDBk1AAYIGSgBcwNkb2MVABYCFk4WTiZQSRwVABUAFQIAPBYKKTYAAAIA"
            "ABaCAhUaACYAHBUMGTUABggZKAFzA3JhdxUAFgIWShZKJp4BSRwVABUAFQIAPBYGKTYAAAIAABacAhUcABbgARYCJggW4AEUAAAZHBgRd3Jp"
            "dGVyLm1vZGVsLm5hbWUYB2V4YW1wbGUAGEpwYXJxdWV0LW1yIHZlcnNpb24gMS4xNy4wIChidWlsZCBmYWMwYzc0NjUzMmUxMzNiZWI5Mjhh"
            "N2Y2YTdlNTdiNTEwYjQ3N2ExKRk8HAAAHAAAHAAAAGkBAABQQVIx"
        )
    )
    key = "spark.sql.parquet.binaryAsString"
    previous = spark.conf.get(key)
    try:
        spark.conf.set(key, str(binary_as_string).lower())
        df = spark.read.parquet(str(path))
        raw_type = "string" if binary_as_string else "binary"
        assert df.schema.simpleString() == f"struct<category:string,s:struct<doc:binary,raw:{raw_type}>>"
        assert df.select("category", "s.doc", "s.raw").collect() == [
            ("red", b"\x05\x00\x00\x00\x00", "abc" if binary_as_string else b"abc")
        ]
    finally:
        spark.conf.set(key, previous)


@pytest.mark.parametrize("large", [False, True])
def test_parquet_list_view_with_following_decimal(spark, tmp_path, large):
    path = tmp_path / "values.parquet"
    element = pa.struct([("a", pa.int32()), ("b", pa.int32())])
    decimal = pa.decimal128(6, 2)
    table = pa.table(
        {"items": pa.array([[{"a": 1, "b": 2}]], pa.list_(element)), "amount": pa.array([Decimal("12.34")], decimal)}
    )
    # The file stores a Parquet LIST. Arrow metadata chooses its in-memory list layout.
    view = pa.large_list_view(element) if large else pa.list_view(element)
    hint = pa.schema([("items", view), ("amount", decimal)])
    with pq.ParquetWriter(path, table.schema, store_schema=False, store_decimal_as_integer=True) as writer:
        writer.add_key_value_metadata({"ARROW:schema": base64.b64encode(hint.serialize().to_pybytes())})
        writer.write_table(table)

    inferred = spark.read.parquet(str(path))
    assert inferred.schema.simpleString() == "struct<items:array<struct<a:int,b:int>>,amount:decimal(6,2)>"
    assert inferred.selectExpr("items[0].b", "amount").collect() == [(2, Decimal("12.34"))]
    raw = spark.read.schema("amount INT").parquet(str(path))
    assert raw.collect() == [(1234,)]


@pytest.fixture
def variable_length_decimals(tmp_path):
    # parquet-mr ExampleParquetWriter with two BYTE_ARRAY DECIMAL(6,2) columns.
    # Both contain numerically equal pairs with different sign-extension lengths.
    # The second column uses only UTF-8 bytes so it also supports a string projection.
    path = tmp_path / "decimal.parquet"
    path.write_bytes(
        base64.b64decode(
            "UEFSMRUAFTgVOBWUsbuuDBwVChUAFQYVCAAAAgAAAAMPAgAAAABBAQAAAEECAAAA//8BAAAA/xUAFTgVOBWAt7H0BRwVChUAFQYVCAAA"
            "AgAAAAMPAQAAAEECAAAAAEECAAAAAEIBAAAAQhkRAhkYAv//GRgCAEEVAhkWAgAZEQIZGAFBGRgCAEIVAhkWAgAZHBYIFWYWAAAZFgwA"
            "GRwWbhVmFgAAGRYMABUCGTxIBnNjaGVtYRUEABUMJQIYAXYlChUEFQwsXBUEFQwAAAAVDCUCGAFzJQoVBBUMLFwVBBUMAAAAFgoZHBks"
            "JgAcFQwZNQgABhkYAXYVABYKFmYWZiYIPDYCKAIAQRgC//8AGRwVABUAFQIAPBYMAAAWngIVGhbUARUmACYAHBUMGTUIAAYZGAFzFQAW"
            "ChZmFmYmbjw2AigCAEIYAUEAGRwVABUAFQIAPBYMAAAWuAIVGhb6ARUkABbMARYKJggWzAEUAAAZHBgRd3JpdGVyLm1vZGVsLm5hbWUY"
            "B2V4YW1wbGUAGEpwYXJxdWV0LW1yIHZlcnNpb24gMS4xNy4wIChidWlsZCBmYWMwYzc0NjUzMmUxMzNiZWI5MjhhN2Y2YTdlNTdiNTEw"
            "YjQ3N2ExKRksHAAAHAAAADsBAABQQVIx"
        )
    )
    return path


def test_parquet_binary_from_variable_length_decimal(spark, variable_length_decimals):
    assert pq.ParquetFile(variable_length_decimals).schema.column(0).physical_type == "BYTE_ARRAY"
    df = spark.read.schema("v BINARY").parquet(str(variable_length_decimals))
    assert df.selectExpr("hex(v)").collect() == [("0041",), ("41",), ("FFFF",), ("FF",), (None,)]
    assert df.selectExpr("hex(min(v))", "hex(max(v))", "count(v)").collect() == [("0041", "FFFF", 4)]
    assert df.where("v > unhex('FF')").selectExpr("hex(v)").collect() == [("FFFF",)]


def test_parquet_string_from_variable_length_decimal(spark, variable_length_decimals):
    df = spark.read.schema("s STRING").parquet(str(variable_length_decimals))
    assert df.collect() == [("A",), ("\x00A",), ("\x00B",), ("B",), (None,)]
    assert df.selectExpr("min(s)", "max(s)", "count(s)").collect() == [("\x00A", "B", 4)]
    assert df.where("s < 'A'").collect() == [("\x00A",), ("\x00B",)]


def _spark_parquet_footer(path):
    file = pq.ParquetFile(next(path.glob("*.parquet")))
    schema = json.loads(file.metadata.metadata[b"org.apache.spark.sql.parquet.row.metadata"])
    return file.schema, {f["name"]: f["type"] for f in schema["fields"]}


def test_parquet_write_spark_interval_footer(spark, tmp_path):
    path = tmp_path / "intervals"
    spark.sql("""
        SELECT INTERVAL '-1-2' YEAR TO MONTH AS ym, INTERVAL '5' DAY AS ds,
               named_struct('nested', array(INTERVAL '3' MONTH)) AS s
    """).write.parquet(str(path))
    physical, logical = _spark_parquet_footer(path)
    assert [physical.column(i).physical_type for i in range(3)] == ["INT32", "INT64", "INT32"]
    assert logical["ym"] == "interval year to month"
    assert logical["ds"] == "interval day"
    assert logical["s"]["fields"][0]["type"]["elementType"] == "interval month"
    df = spark.read.parquet(str(path))
    assert df.selectExpr(
        "extract(year from ym)", "extract(month from ym)", "ds", "extract(month from s.nested[0])"
    ).collect() == [(-1, -2, timedelta(days=5), 3)]


@pytest.mark.skipif(pyspark_version() < (4, 0), reason="VariantType requires PySpark 4.0+")
def test_parquet_write_spark_variant_footer(spark, tmp_path):
    path = tmp_path / "variant"
    spark.sql("""
        SELECT parse_json('{"item":[1,null,true]}') AS v,
               named_struct('value', X'01', 'metadata', X'02') AS ordinary
    """).write.parquet(str(path))
    _, logical = _spark_parquet_footer(path)
    assert logical["v"] == "variant"
    assert logical["ordinary"]["type"] == "struct"
    df = spark.read.parquet(str(path))
    assert df.schema["v"].dataType == types.VariantType()
    assert df.selectExpr("to_json(v)", "hex(ordinary.value)").collect() == [('{"item":[1,null,true]}', "01")]


@pytest.mark.skipif(pyspark_version() < (4, 1), reason="GeometryType and GeographyType require PySpark 4.1+")
def test_parquet_write_spark_spatial_footer(spark, tmp_path):
    path = tmp_path / "spatial"
    point = "0101000000000000000000F03F0000000000000040"
    spark.sql(f"SELECT st_geomfromwkb(X'{point}') AS g, st_geogfromwkb(X'{point}') AS h").write.parquet(str(path))
    _, logical = _spark_parquet_footer(path)
    assert logical == {"g": "geometry(SRID:0)", "h": "geography(OGC:CRS84, SPHERICAL)"}
    df = spark.read.parquet(str(path))
    assert df.schema["g"].dataType == types.GeometryType(0)
    assert df.schema["h"].dataType == types.GeographyType(4326)
    assert df.selectExpr("hex(st_asbinary(g))", "hex(st_asbinary(h))").collect() == [(point, point)]


@pytest.mark.skipif(pyspark_version() < (4, 3), reason="Parquet VOID requires Spark 4.3+")
def test_parquet_write_spark_void_footer(spark, tmp_path):
    path = tmp_path / "void"
    spark.sql("SELECT NULL AS n, array(NULL, NULL) AS a").write.parquet(str(path))
    _, logical = _spark_parquet_footer(path)
    assert logical["n"] == "void"
    assert logical["a"]["elementType"] == "void"
    df = spark.read.parquet(str(path))
    assert df.schema.simpleString() == "struct<n:void,a:array<void>>"
    assert df.collect() == [(None, [None, None])]


@pytest.mark.spark(skip_if_jvm=True, reason="Arrow strings require valid UTF-8, unlike JVM Spark UTF8String")
@pytest.mark.parametrize("dictionary", [True, False])
def test_parquet_binary_as_string_validates_utf8(spark, tmp_path, dictionary):
    path = tmp_path / "bytes.parquet"
    table = pa.table({"valid": [b"a\xc3\xb6"], "invalid": [b"\x00\xfa\xff"]})
    pq.write_table(table, path, use_dictionary=dictionary)
    df = spark.read.schema("valid STRING, invalid STRING").parquet(str(path))
    assert df.select("valid").collect() == [("aö",)]
    with pytest.raises(Exception, match=r"(?i)utf-?8") as exc:
        df.selectExpr("hex(invalid)").collect()
    assert "panic" not in str(exc.value).lower()
    assert spark.read.parquet(str(path)).selectExpr("hex(invalid)").collect() == [("00FAFF",)]
