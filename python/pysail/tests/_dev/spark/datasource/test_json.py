# SPDX-License-Identifier: Apache-2.0

import gzip
import json
import math
from decimal import Decimal

import pytest
from pyspark.sql import Row
from pyspark.sql.types import ArrayType, IntegerType, LongType, StringType, StructField, StructType

from pysail.testing.spark.utils.sql import escape_sql_identifier


def safe_sort_key(row):
    return tuple((v is not None, v) for v in row)


def test_json_read_write_basic(spark, sample_df, tmp_path):
    """Test basic JSON read/write."""
    path = str(tmp_path / "json_basic")
    sample_df.write.json(path, mode="overwrite")
    read_df = spark.read.json(path).select("col1", "col2")
    assert sample_df.count() == read_df.count()
    assert sorted(sample_df.collect(), key=safe_sort_key) == sorted(read_df.collect(), key=safe_sort_key)


def test_json_path_glob_filter_applies_before_schema_inference(spark, tmp_path):
    path = tmp_path / "json_path_glob_filter"
    path.mkdir()
    (path / "keep.json").write_text('{"id": 1}\n')
    (path / "drop.json").write_text('{"excluded": true}\n')

    df = spark.read.option("pathGlobFilter", "keep.*").json(str(path))

    assert df.columns == ["id"]
    assert df.collect() == [Row(id=1)]


def test_json_write_compression(spark, sample_df, tmp_path):
    """Test JSON write with compression."""
    path = str(tmp_path / "json_compressed")
    sample_df.write.option("compression", "gzip").json(path, mode="overwrite")
    files = list((tmp_path / "json_compressed").glob("*.json.gz"))
    assert len(files) > 0

    read_df = spark.read.format("json").option("compression", "gzip").load(path).select("col1", "col2")
    assert sample_df.count() == read_df.count()
    assert sorted(sample_df.collect(), key=safe_sort_key) == sorted(read_df.collect(), key=safe_sort_key)

    # Compression type not explicitly set.
    read_df = spark.read.format("json").load(path).select("col1", "col2")
    assert sample_df.count() == read_df.count()
    assert sorted(sample_df.collect(), key=safe_sort_key) == sorted(read_df.collect(), key=safe_sort_key)


def test_json_read_options(spark, sample_df, tmp_path):
    path = str(tmp_path / "json_read_options")
    sample_df.write.json(path, mode="overwrite")
    read_df = spark.read.option("schemaInferMaxRecords", 1).json(path).select("col1", "col2")
    assert read_df.count() == sample_df.count()
    assert sorted(sample_df.collect(), key=safe_sort_key) == sorted(read_df.collect(), key=safe_sort_key)


def test_json_read_drop_field_if_all_null(spark, tmp_path):
    """Drop fields containing only nulls from an inferred JSON schema."""
    data_path = tmp_path / "drop_field_if_all_null.json"
    records = [
        {"a": None, "b": 1, "c": 3.0},
        {"a": None, "b": None, "c": "string"},
        {"a": None, "b": None, "c": None},
    ]
    data_path.write_text("\n".join(json.dumps(record) for record in records) + "\n")

    df = spark.read.option("dropFieldIfAllNull", True).json(str(data_path))

    assert df.schema == StructType(
        [
            StructField("b", LongType(), nullable=True),
            StructField("c", StringType(), nullable=True),
        ]
    )


def test_json_read_drop_field_if_all_null_nested(spark, tmp_path):
    """Recursively drop null-only fields from nested JSON types."""
    data_path = tmp_path / "drop_nested_field_if_all_null.json"
    records = [
        {
            "id": 1,
            "items": [{"keep": 1, "drop": None}],
            "partial": {"name": "Alice", "unused": None},
            "empty": {"unused": None},
            "empty_items": [{"drop": None}],
        },
        {
            "id": 2,
            "items": [{"keep": 2, "drop": None}],
            "partial": {"name": "Bob", "unused": None},
            "empty": {"unused": None},
            "empty_items": [{"drop": None}],
        },
    ]
    data_path.write_text("\n".join(json.dumps(record) for record in records) + "\n")

    df = spark.read.option("dropFieldIfAllNull", True).json(str(data_path))

    assert df.schema == StructType(
        [
            StructField("id", LongType(), nullable=True),
            StructField(
                "items",
                ArrayType(StructType([StructField("keep", LongType(), nullable=True)])),
                nullable=True,
            ),
            StructField(
                "partial",
                StructType([StructField("name", StringType(), nullable=True)]),
                nullable=True,
            ),
        ]
    )
    assert df.collect() == [
        Row(id=1, items=[Row(keep=1)], partial=Row(name="Alice")),
        Row(id=2, items=[Row(keep=2)], partial=Row(name="Bob")),
    ]


def test_json_read_drop_field_if_all_null_across_files(spark, tmp_path):
    """Retain fields that have a concrete value in any input file."""
    data_path = tmp_path / "drop_field_if_all_null_across_files"
    data_path.mkdir()
    null_record = {
        "id": 1,
        "nested": {
            "value": None,
            "unused": None,
        },
    }
    concrete_record = {
        "id": 2,
        "nested": {
            "value": "kept",
            "unused": None,
        },
    }
    (data_path / "part-1.json").write_text(json.dumps(null_record) + "\n")
    (data_path / "part-2.json").write_text(json.dumps(concrete_record) + "\n")

    df = spark.read.option("dropFieldIfAllNull", True).json(str(data_path))

    assert df.schema == StructType(
        [
            StructField("id", LongType(), nullable=True),
            StructField(
                "nested",
                StructType([StructField("value", StringType(), nullable=True)]),
                nullable=True,
            ),
        ]
    )
    assert sorted(df.collect(), key=lambda row: row.id) == [
        Row(id=1, nested=Row(value=None)),
        Row(id=2, nested=Row(value="kept")),
    ]


def test_json_format_path(spark, tmp_path):
    json_file = tmp_path / "data.json"
    json_file.write_text('{"id": 1, "value": "a"}\n{"id": 2, "value": "b"}\n')
    df = spark.sql(f"SELECT * FROM json.`{escape_sql_identifier(str(json_file))}`")  # noqa: S608
    assert df.count() == 2
    assert "id" in df.columns
    assert "value" in df.columns


def test_json_read_uppercase_extension(spark, tmp_path):
    # Extensions are matched case-insensitively, so a `.JSON` file must
    # be discovered just like a `.json` file.
    data_path = tmp_path / "data.JSON"
    data_path.write_text('{"id": 1, "value": "a"}\n{"id": 2, "value": "b"}\n')
    df = spark.read.format("json").load(str(data_path))
    assert df.count() == 2


# -----------------------------------------------------------------------------
# Case-insensitive extension matching for JSON. Sail reads every non-hidden
# file regardless of extension case (matching Spark). The tests below cover
# the schema-provided path across single files, directories, mixed case, and
# compression.
# -----------------------------------------------------------------------------


@pytest.mark.parametrize("ext", ["JSON", "Json", "jSon", "JsoN"])
def test_json_read_uppercase_extension_with_schema_struct_file(spark, tmp_path, ext):
    data_path = tmp_path / f"data.{ext}"
    data_path.write_text('{"id": 1, "value": "a"}\n{"id": 2, "value": "b"}\n')
    schema = StructType(
        [
            StructField("id", IntegerType(), True),
            StructField("value", StringType(), True),
        ]
    )
    df = spark.read.format("json").schema(schema).load(str(data_path))
    rows = sorted(df.collect(), key=lambda r: r.id)
    assert rows == [Row(id=1, value="a"), Row(id=2, value="b")]


@pytest.mark.parametrize("ext", ["JSON", "Json"])
def test_json_read_uppercase_extension_with_schema_ddl_file(spark, tmp_path, ext):
    data_path = tmp_path / f"data.{ext}"
    data_path.write_text('{"id": 1, "value": "a"}\n')
    df = spark.read.format("json").schema("id INT, value STRING").load(str(data_path))
    assert df.collect() == [Row(id=1, value="a")]


@pytest.mark.parametrize("ext", ["JSON", "Json"])
def test_json_read_uppercase_extension_with_schema_directory(spark, tmp_path, ext):
    path = tmp_path / "json_upper_schema_dir"
    path.mkdir()
    (path / f"part-0.{ext}").write_text('{"id": 1, "value": "a"}\n')
    (path / f"part-1.{ext}").write_text('{"id": 2, "value": "b"}\n')
    df = spark.read.format("json").schema("id INT, value STRING").load(str(path))
    rows = sorted(df.collect(), key=lambda r: r.id)
    assert rows == [Row(id=1, value="a"), Row(id=2, value="b")]


def test_json_read_lowercase_extension_with_schema_regression(spark, tmp_path):
    # Regression: lowercase `.json` plus explicit schema must keep working.
    data_path = tmp_path / "data.json"
    data_path.write_text('{"id": 1, "value": "a"}\n')
    df = spark.read.format("json").schema("id INT, value STRING").load(str(data_path))
    assert df.collect() == [Row(id=1, value="a")]


def test_json_read_uppercase_extension_compressed(spark, tmp_path):
    # `.JSON.GZ` must be discovered and decoded via case-insensitive
    # compressed-extension matching with no explicit `compression` option.
    file_path = tmp_path / "data.JSON.GZ"
    with gzip.open(file_path, "wb") as f:
        f.write(b'{"id": 1, "value": "a"}\n{"id": 2, "value": "b"}\n')
    df = spark.read.format("json").load(str(file_path))
    rows = sorted(df.collect(), key=lambda r: r.id)
    assert rows == [Row(id=1, value="a"), Row(id=2, value="b")]


def test_json_read_uppercase_extension_with_schema_compressed(spark, tmp_path):
    # `.JSON.GZ` plus explicit schema.
    file_path = tmp_path / "data.JSON.GZ"
    with gzip.open(file_path, "wb") as f:
        f.write(b'{"id": 1, "value": "a"}\n')
    df = spark.read.format("json").schema("id INT, value STRING").load(str(file_path))
    assert df.collect() == [Row(id=1, value="a")]


def test_json_read_uppercase_extension_with_schema_subset_columns(spark, tmp_path):
    # JSON projection is by name: a schema that omits a field should drop it.
    data_path = tmp_path / "data.JSON"
    data_path.write_text('{"id": 1, "value": "a", "extra": "x"}\n')
    df = spark.read.format("json").schema("id INT, value STRING").load(str(data_path))
    assert df.columns == ["id", "value"]
    assert df.collect() == [Row(id=1, value="a")]


def test_json_read_mixed_case_directory_with_schema(spark, tmp_path):
    # Spark parity: directory containing both `.json` and `.JSON` reads
    # every non-hidden file regardless of extension case.
    path = tmp_path / "json_mixed_dir"
    path.mkdir()
    (path / "lower.json").write_text('{"id": 1, "value": "a"}\n')
    (path / "upper.JSON").write_text('{"id": 2, "value": "b"}\n')
    df = spark.read.format("json").schema("id INT, value STRING").load(str(path))
    rows = sorted(df.collect(), key=lambda r: r.id)
    assert rows == [Row(id=1, value="a"), Row(id=2, value="b")]


def test_json_read_uppercase_extension_via_spark_json_helper(spark, tmp_path):
    # `spark.read.json(...)` helper plus uppercase extension plus schema.
    data_path = tmp_path / "data.JSON"
    data_path.write_text('{"id": 1, "value": "a"}\n')
    df = spark.read.schema("id INT, value STRING").json(str(data_path))
    assert df.collect() == [Row(id=1, value="a")]


@pytest.mark.parametrize("mode", ["error", "overwrite"])
def test_json_write_preserves_input_sort(spark, tmp_path, mode):
    size = 200000
    df = spark.range(size, numPartitions=4).selectExpr("(id * 7919) % 200000 AS k")
    path = tmp_path / "sorted_json"
    if mode == "overwrite":
        df.write.json(str(path))
    df.orderBy(df.k.desc()).write.mode(mode).json(str(path))

    files = list(path.rglob("*.json"))
    assert files
    count = 0
    for file in files:
        values = [json.loads(line)["k"] for line in file.read_text().splitlines()]
        assert values == sorted(values, reverse=True)
        count += len(values)
    assert count == size


def test_json_read_numeric_types(spark, tmp_path):
    path = tmp_path / "number.json"
    path.write_text(
        '{"id":1,"v":1.005,"i":1,"s":1.00,"b":true}\n'
        '{"id":2,"v":999.995,"i":1.5,"s":false,"b":"false"}\n'
        '{"id":3,"v":"-1.005","i":2147483648,"s":1e-3,"b":1}\n'
    )
    reader = spark.read.schema("id INT, v DECIMAL(5,2), i INT, s STRING, b BOOLEAN")
    assert reader.json(str(path)).orderBy("id").collect() == [
        Row(id=1, v=Decimal("1.01"), i=1, s="1.00", b=True),
        Row(id=2, v=None, i=None, s="false", b=None),
        Row(id=3, v=Decimal("-1.01"), i=None, s="1e-3", b=None),
    ]
    assert reader.option("mode", "DROPMALFORMED").json(str(path)).collect() == [
        Row(id=1, v=Decimal("1.01"), i=1, s="1.00", b=True)
    ]
    with pytest.raises(Exception, match="FAILFAST"):
        reader.option("mode", "FAILFAST").json(str(path)).collect()


def test_json_read_inference(spark, tmp_path):
    path = tmp_path / "inferred.json"
    path.write_text('{"z":1,"x":9223372036854775808,"y":[1.23,123456789012345678.99]}\n')
    schema = spark.read.json(str(path)).schema.simpleString()
    assert schema == "struct<x:decimal(19,0),y:array<double>,z:bigint>"
    row = spark.read.option("prefersDecimal", True).json(str(path)).first()
    assert row.y == [Decimal("1.23"), Decimal("123456789012345678.99")]
    row = spark.read.option("primitivesAsString", True).json(str(path)).first()
    assert row == Row(x="9223372036854775808", y=["1.23", "123456789012345678.99"], z="1")


def test_json_read_temporal_types(spark, tmp_path):
    path = tmp_path / "temporal.json"
    path.write_text('{"ts":-1,"ntz":"2024-02-29T12:34:56+08:00","dt":"29/02/2024"}\n')
    reader = spark.read.schema("ts TIMESTAMP, ntz TIMESTAMP_NTZ, dt DATE").option("dateFormat", "dd/MM/yyyy")
    df = reader.json(str(path))
    assert df.selectExpr("unix_micros(ts) AS ts", "ntz", "CAST(dt AS STRING) AS dt").first() == Row(
        ts=-1000000, ntz=None, dt="2024-02-29"
    )


def test_json_write_temporal_types(spark, tmp_path):
    path = tmp_path / "temporal"
    df = spark.sql("""
        SELECT TIMESTAMP '2024-02-29 12:34:56.123456Z' AS ts,
               TIMESTAMP_NTZ '2024-02-29 12:34:56.987654' AS ntz,
               DATE '2024-02-29' AS dt, CAST(NULL AS INT) AS n
    """)
    df.write.options(timeZone="UTC", dateFormat="dd/MM/yyyy", ignoreNullFields=False).json(str(path))
    assert json.loads(next(path.glob("*.json")).read_text()) == {
        "ts": "2024-02-29T12:34:56.123Z",
        "ntz": "2024-02-29T12:34:56.987",
        "dt": "29/02/2024",
        "n": None,
    }


def test_json_binary_and_nonfinite(spark, tmp_path):
    path = tmp_path / "special"
    df = spark.sql("""
        SELECT X'00FF12' AS b,
               array(double('NaN'), double('Infinity'), double('-Infinity')) AS a,
               named_struct('bin', X'000000') AS s
    """)
    df.write.json(str(path))
    assert json.loads(next(path.glob("*.json")).read_text()) == {
        "b": "AP8S",
        "a": ["NaN", "Infinity", "-Infinity"],
        "s": {"bin": "AAAA"},
    }
    row = spark.read.schema(df.schema).json(str(path)).first()
    assert row.b == b"\x00\xff\x12"
    assert row.s.bin == bytes(3)
    assert math.isnan(row.a[0])
    assert row.a[1:] == [math.inf, -math.inf]


def test_json_variant(spark, tmp_path):
    path = tmp_path / "variant"
    df = spark.sql("""SELECT parse_json('{"a":1,"b":[2,3]}') AS v""")
    df.write.json(str(path))
    assert json.loads(next(path.glob("*.json")).read_text()) == {"v": {"a": 1, "b": [2, 3]}}
    row = spark.read.schema("v VARIANT").json(str(path)).selectExpr("CAST(v AS STRING) AS v").first()
    assert json.loads(row.v) == {"a": 1, "b": [2, 3]}


def test_json_non_numeric_numbers_option(spark, tmp_path):
    path = tmp_path / "numbers.json"
    path.write_text('{"a":[NaN,+INF,-Infinity],"s":"[NaN,Infinity]"}\n')
    df = spark.read.json(str(path))
    assert df.schema.simpleString() == "struct<a:array<double>,s:string>"
    row = df.first()
    assert math.isnan(row.a[0])
    assert row.a[1:] == [math.inf, -math.inf]
    assert row.s == "[NaN,Infinity]"

    path.write_text('{"v":"NaN"}\n{"v":"+INF"}\n{"v":"-Infinity"}\n')
    df = spark.read.schema("v DOUBLE").option("allowNonNumericNumbers", False).json(str(path))
    assert df.collect() == [Row(v=None)] * 3


def test_json_intervals(spark, tmp_path):
    path = tmp_path / "intervals"
    df = spark.sql("SELECT INTERVAL '2-3' YEAR TO MONTH AS ym, INTERVAL '1 02:03:04.123456' DAY TO SECOND AS ds")
    df.write.json(str(path))
    expected = {"ym": "INTERVAL '2-3' YEAR TO MONTH", "ds": "INTERVAL '1 02:03:04.123456' DAY TO SECOND"}
    assert json.loads(next(path.glob("*.json")).read_text()) == expected
    intervals = spark.read.schema(df.schema).json(str(path))
    row = intervals.selectExpr("CAST(ym AS STRING) AS ym", "CAST(ds AS STRING) AS ds").first()
    assert row.asDict() == expected


def test_json_nested_decimal_precision(spark, tmp_path):
    path = tmp_path / "decimal.json"
    value = "12345678901234567890.123456789012345678"
    path.write_text('{"a":[{"v":' + value + '},{"v":0.000000000000000001}]}\n')
    df = spark.read.schema("a ARRAY<STRUCT<v:DECIMAL(38,18)>>").json(str(path))
    assert df.first().a == [Row(v=Decimal(value)), Row(v=Decimal("1E-18"))]
    output = tmp_path / "output"
    df.write.json(str(output))
    row = json.loads(next(output.glob("*.json")).read_text(), parse_float=Decimal)
    assert row == {"a": [{"v": Decimal(value)}, {"v": Decimal("1E-18")}]}


def test_json_map_and_nested_variant_write(spark, tmp_path):
    path = tmp_path / "nested"
    df = spark.sql("""
        SELECT map(1, 'x', 2, CAST(NULL AS STRING)) AS m,
               array(parse_json('{"v":1}'), parse_json('null')) AS a
    """)
    df.write.json(str(path))
    assert json.loads(next(path.glob("*.json")).read_text()) == {"m": {"1": "x", "2": None}, "a": [{"v": 1}, None]}


def test_json_malformed_collection_values(spark, tmp_path):
    path = tmp_path / "bad-values.json"
    path.write_text('{"id":1,"a":[1,2.5,3],"m":{"k":1,"j":"bad"},"st":{"i":1.5,"s":"kept"}}\n')
    schema = "id INT, a ARRAY<INT>, m MAP<STRING, INT>, st STRUCT<i:INT, s:STRING>"
    assert spark.read.schema(schema).json(str(path)).first() == Row(id=1, a=None, m=None, st=Row(i=None, s="kept"))
