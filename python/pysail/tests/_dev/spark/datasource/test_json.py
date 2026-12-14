# SPDX-License-Identifier: Apache-2.0

import gzip
import json
from datetime import date, datetime
from decimal import Decimal

import pytest
from pyspark.errors.exceptions.connect import SparkConnectGrpcException
from pyspark.sql import Row
from pyspark.sql.functions import col, lit
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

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


def test_json_permissive_corrupt_record_inferred_and_explicit_schema(spark, tmp_path):
    # Clean valid + literal JSON null + whitespace lines: inference does NOT synthesize _corrupt_record.
    clean_path = tmp_path / "clean.json"
    clean_path.write_text('{"id": 1}\nnull\n   \n{"id": 2}\n', encoding="utf-8")
    clean_df = spark.read.json(str(clean_path))
    assert clean_df.columns == ["id"]
    assert clean_df.orderBy(col("id").asc_nulls_last()).collect() == [Row(id=1), Row(id=2), Row(id=None)]

    # Mixed valid + corrupt lines (syntax error, primitives, arrays, empty object, whitespace).
    mixed_path = tmp_path / "mixed.json"
    mixed_path.write_text(
        '{"id": 1, "name": "Alice"}\n  not-json  \nnull\n123\n[1, 2]\n{}\n{"id": 2, "name": "Bob"}\n',
        encoding="utf-8",
    )

    inferred = spark.read.json(str(mixed_path))
    assert inferred.columns == ["_corrupt_record", "id", "name"]
    rows = [
        r.asDict()
        for r in inferred.orderBy(col("id").asc_nulls_last(), col("_corrupt_record").asc_nulls_last()).collect()
    ]
    assert rows == [
        {"_corrupt_record": None, "id": 1, "name": "Alice"},
        {"_corrupt_record": None, "id": 2, "name": "Bob"},
        {"_corrupt_record": "  not-json  ", "id": None, "name": None},
        {"_corrupt_record": "123", "id": None, "name": None},
        {"_corrupt_record": "[1, 2]", "id": None, "name": None},
        {"_corrupt_record": "null", "id": None, "name": None},
        {"_corrupt_record": None, "id": None, "name": None},
    ]

    # Custom corrupt column sorts alphabetically on inferSchema.
    custom_inferred = spark.read.option("columnNameOfCorruptRecord", "z_bad").json(str(mixed_path))
    assert custom_inferred.columns == ["id", "name", "z_bad"]

    # Corrupt column placed first / middle / last with explicit schema.
    for schema, col_name in [
        ("corrupt STRING, id INT, name STRING", "corrupt"),
        ("id INT, corrupt STRING, name STRING", "corrupt"),
        ("id INT, name STRING, corrupt STRING", "corrupt"),
    ]:
        explicit_rows = (
            spark.read.schema(schema)
            .option("columnNameOfCorruptRecord", col_name)
            .json(str(mixed_path))
            .orderBy(col("id").asc_nulls_last(), col(col_name).asc_nulls_last())
            .collect()
        )
        assert [r[col_name] for r in explicit_rows] == [
            None,
            None,
            "  not-json  ",
            "123",
            "[1, 2]",
            "null",
            None,
        ]


def test_json_corrupt_record_session_config_and_sql(spark, tmp_path):
    path = tmp_path / "json_conf_corrupt"
    path.mkdir()
    (path / "part-0.json").write_text('{"id": 1, "val": 10}\n{"id": 2, "val": "oops"}\n', encoding="utf-8")
    (path / "part-1.json").write_text('{"id": 3, "val": 30}\nbad-json\n', encoding="utf-8")

    previous = spark.conf.get("spark.sql.columnNameOfCorruptRecord", "_corrupt_record")
    try:
        spark.conf.set("spark.sql.columnNameOfCorruptRecord", "conf_bad")
        inferred = spark.read.json(str(path))
        assert inferred.columns == ["conf_bad", "id", "val"]

        explicit_rows = (
            spark.read.schema("id INT, val INT, conf_bad STRING")
            .json(str(path))
            .orderBy(col("id").asc_nulls_last(), col("conf_bad").asc_nulls_last())
            .collect()
        )
        assert explicit_rows == [
            Row(id=1, val=10, conf_bad=None),
            Row(id=2, val=None, conf_bad='{"id": 2, "val": "oops"}'),
            Row(id=3, val=30, conf_bad=None),
            Row(id=None, val=None, conf_bad="bad-json"),
        ]

        # Option overrides session config.
        opt_rows = (
            spark.read.schema("id INT, val INT, opt_bad STRING")
            .option("columnNameOfCorruptRecord", "opt_bad")
            .json(str(path))
            .orderBy(col("id").asc_nulls_last(), col("opt_bad").asc_nulls_last())
            .collect()
        )
        assert [r.opt_bad for r in opt_rows] == [None, '{"id": 2, "val": "oops"}', None, "bad-json"]

        # SQL table with corrupt record option.
        spark.sql("DROP TABLE IF EXISTS test_json_corrupt_sql_tbl")
        try:
            spark.sql(
                f"""
                CREATE TABLE test_json_corrupt_sql_tbl (id INT, val INT, sql_bad STRING)
                USING json
                OPTIONS (mode 'PERMISSIVE', columnNameOfCorruptRecord 'sql_bad')
                LOCATION '{escape_sql_identifier(str(path))}'
                """
            )
            sql_rows = spark.sql(
                "SELECT id, val, sql_bad FROM test_json_corrupt_sql_tbl ORDER BY id NULLS LAST, sql_bad NULLS LAST"
            ).collect()
            assert sql_rows == [
                Row(id=1, val=10, sql_bad=None),
                Row(id=2, val=None, sql_bad='{"id": 2, "val": "oops"}'),
                Row(id=3, val=30, sql_bad=None),
                Row(id=None, val=None, sql_bad="bad-json"),
            ]
        finally:
            spark.sql("DROP TABLE IF EXISTS test_json_corrupt_sql_tbl")
    finally:
        spark.conf.set("spark.sql.columnNameOfCorruptRecord", previous)


def test_json_permissive_scalar_coercions_and_no_corrupt_col(spark, tmp_path):
    schema = StructType(
        [
            StructField("k", IntegerType(), True),
            StructField("i", IntegerType(), True),
            StructField("b", BooleanType(), True),
            StructField("d", DoubleType(), True),
            StructField("dec", DecimalType(5, 2), True),
            StructField("dt", DateType(), True),
            StructField("ts", TimestampType(), True),
            StructField("ntz", TimestampNTZType(), True),
            StructField("bin", BinaryType(), True),
            StructField("s", StringType(), True),
            StructField("_corrupt_record", StringType(), True),
        ]
    )
    path = tmp_path / "scalars.json"
    lines = [
        json.dumps(
            {
                "k": 1,
                "i": 42,
                "b": True,
                "d": "NaN",
                "dec": "12.345",
                "dt": "2024-01-02",
                "ts": "2024-01-02T03:04:05Z",
                "ntz": "2024-01-02T03:04:05",
                "bin": "YWI=",
                "s": {"x": 1},
            }
        ),
        json.dumps({"k": 2, "i": "10", "b": "true", "d": "nan", "dec": "99999.99", "ntz": "2024-01-02T03:04:05Z"}),
        json.dumps({"k": 3, "i": 1.0, "d": "-INF", "dt": 20240102, "bin": "not-base64!", "s": 7}),
        json.dumps({"k": 4, "d": "1.5"}),
    ]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    rows = [r.asDict() for r in spark.read.schema(schema).json(str(path)).orderBy("k").collect()]
    assert rows[0]["i"] == 42
    assert rows[0]["b"] is True
    assert rows[0]["d"] != rows[0]["d"]  # NaN
    assert rows[0]["dec"] == Decimal("12.35")
    assert rows[0]["dt"] == date(2024, 1, 2)
    assert rows[0]["ntz"] == datetime.fromisoformat("2024-01-02T03:04:05")
    assert bytes(rows[0]["bin"]) == b"ab"
    assert json.loads(rows[0]["s"]) == {"x": 1}
    assert rows[0]["_corrupt_record"] is None

    # JSON rejects quoted int "10", quoted bool "true", lowercase "nan", overflow dec, and NTZ timezone 'Z'.
    assert rows[1]["k"] == 2
    assert rows[1]["i"] is None
    assert rows[1]["b"] is None
    assert rows[1]["d"] is None
    assert rows[1]["dec"] is None
    assert rows[1]["ntz"] is None
    assert rows[1]["_corrupt_record"] == lines[1]

    # JSON rejects float 1.0 as INT, int date 20240102, invalid base64; accepts "-INF" and converts int 7 to "7".
    assert rows[2]["k"] == 3
    assert rows[2]["i"] is None
    assert rows[2]["d"] == float("-inf")
    assert rows[2]["dt"] is None
    assert rows[2]["bin"] is None
    assert rows[2]["s"] == "7"
    assert rows[2]["_corrupt_record"] == lines[2]

    # JSON rejects string float "1.5" for DOUBLE.
    assert rows[3]["d"] is None
    assert rows[3]["_corrupt_record"] == lines[3]

    # Without `_corrupt_record`, malformed values become None without throwing.
    no_corrupt_schema = StructType([f for f in schema.fields if f.name != "_corrupt_record"])
    no_corrupt_rows = spark.read.schema(no_corrupt_schema).json(str(path)).orderBy("k").collect()
    assert len(no_corrupt_rows) == 4
    assert no_corrupt_rows[1].i is None


def test_json_permissive_nested_structs_arrays_and_maps(spark, tmp_path):
    schema = StructType(
        [
            StructField("k", IntegerType(), True),
            StructField(
                "nested",
                StructType([StructField("a", IntegerType(), True), StructField("b", StringType(), True)]),
                True,
            ),
            StructField("arr", ArrayType(IntegerType()), True),
            StructField(
                "arr_struct",
                ArrayType(StructType([StructField("x", IntegerType(), True), StructField("y", StringType(), True)])),
                True,
            ),
            StructField("mp", MapType(StringType(), IntegerType()), True),
            StructField("_corrupt_record", StringType(), True),
        ]
    )
    lines = [
        json.dumps(
            {"k": 1, "nested": {"a": 10, "b": "ok"}, "arr": [1, 2], "arr_struct": [{"x": 1, "y": "s"}], "mp": {"u": 1}}
        ),
        json.dumps({"k": 2, "nested": {"a": "bad", "b": "kept"}, "arr_struct": [{"x": "bad", "y": "kept"}]}),
        json.dumps({"k": 3, "arr": [1, "bad"], "arr_struct": ["not-an-obj"], "mp": {"u": "bad"}}),
    ]
    path = tmp_path / "nested.json"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    rows = [r.asDict() for r in spark.read.schema(schema).json(str(path)).orderBy("k").collect()]
    assert rows[0]["_corrupt_record"] is None
    assert rows[0]["nested"] == Row(a=10, b="ok")
    assert rows[0]["arr"] == [1, 2]
    assert rows[0]["mp"] == {"u": 1}

    # Struct and struct-inside-array preserve sibling valid fields while flagging _corrupt_record.
    assert rows[1]["nested"] == Row(a=None, b="kept")
    assert rows[1]["arr_struct"] == [Row(x=None, y="kept")]
    assert rows[1]["_corrupt_record"] == lines[1]

    # Scalar element failure in ARRAY, non-object element in ARRAY<STRUCT>, and MAP value failure roll back the container to None.
    assert rows[2]["arr"] is None
    assert rows[2]["arr_struct"] is None
    assert rows[2]["mp"] is None
    assert rows[2]["_corrupt_record"] == lines[2]


def test_json_corrupt_record_projections_drop_null_and_validations(spark, tmp_path):
    path = tmp_path / "proj.json"
    path.write_text('{"id": 1, "only_null": null}\n{"id": 2}\nbad\n', encoding="utf-8")

    # dropFieldIfAllNull=false keeps unresolved all-null column as StringType + adds _corrupt_record.
    df_false = spark.read.option("dropFieldIfAllNull", False).json(str(path))
    assert df_false.schema == StructType(
        [
            StructField("_corrupt_record", StringType(), True),
            StructField("id", LongType(), True),
            StructField("only_null", StringType(), True),
        ]
    )

    # dropFieldIfAllNull=true drops all-null fields while preserving _corrupt_record.
    df_true = spark.read.option("dropFieldIfAllNull", True).json(str(path))
    assert df_true.schema == StructType(
        [
            StructField("_corrupt_record", StringType(), True),
            StructField("id", LongType(), True),
        ]
    )

    # Corrupt-only projections fail.
    for bad in [
        df_true.select("_corrupt_record"),
        df_true.select(lit(1), "_corrupt_record"),
    ]:
        with pytest.raises(SparkConnectGrpcException, match="QUERY_ONLY_CORRUPT_RECORD_COLUMN"):
            bad.collect()

    with pytest.raises(SparkConnectGrpcException, match="QUERY_ONLY_CORRUPT_RECORD_COLUMN"):
        df_true.filter("_corrupt_record IS NOT NULL").count()

    empty_dir = tmp_path / "empty_json"
    empty_dir.mkdir()
    with pytest.raises(SparkConnectGrpcException, match="QUERY_ONLY_CORRUPT_RECORD_COLUMN"):
        spark.read.schema("id INT, _corrupt_record STRING").json(str(empty_dir)).select("_corrupt_record").collect()

    part_dir = tmp_path / "part_json"
    (part_dir / "p=1").mkdir(parents=True)
    (part_dir / "p=1" / "data.json").write_text('{"id": 1}\nbad\n', encoding="utf-8")
    part_df = (
        spark.read.schema("id INT, _corrupt_record STRING, p INT").option("basePath", str(part_dir)).json(str(part_dir))
    )
    with pytest.raises(SparkConnectGrpcException, match="QUERY_ONLY_CORRUPT_RECORD_COLUMN"):
        part_df.select("p", "_corrupt_record").collect()

    # Non-string corrupt column rejected.
    with pytest.raises(SparkConnectGrpcException, match="INVALID_CORRUPT_RECORD_TYPE"):
        spark.read.schema("id INT, _corrupt_record INT").json(str(path)).collect()

    # Zero file-column count() succeeds even with single-column corrupt schema.
    assert df_true.count() == 3
    assert spark.read.schema("_corrupt_record STRING").json(str(path)).count() == 3

    # Filtering on corrupt column + selecting `*` works.
    assert df_true.filter("_corrupt_record IS NOT NULL").select("*").collect() == [
        Row(_corrupt_record="bad", id=None),
    ]


def test_json_modes_dropmalformed_failfast_and_compression(spark, tmp_path):
    path = tmp_path / "modes.json"
    path.write_text('{"id": 1, "val": 10}\n{"id": 2, "val": "bad"}\nnull\n123\nbad\n', encoding="utf-8")

    drop_inferred = spark.read.option("mode", "DROPMALFORMED").json(str(path))
    assert drop_inferred.columns == ["id", "val"]
    assert sorted(drop_inferred.collect(), key=lambda r: (r.id, r.val)) == [
        Row(id=1, val="10"),
        Row(id=2, val="bad"),
    ]

    drop_explicit = (
        spark.read.option("mode", "DROPMALFORMED").schema("id INT, val INT, _corrupt_record STRING").json(str(path))
    )
    assert drop_explicit.collect() == [Row(id=1, val=10, _corrupt_record=None)]

    with pytest.raises(SparkConnectGrpcException):
        spark.read.option("mode", "FAILFAST").json(str(path)).collect()

    with pytest.raises(SparkConnectGrpcException):
        spark.read.option("mode", "FAILFAST").schema("id INT, val INT, _corrupt_record STRING").json(
            str(path)
        ).collect()

    gz_path = tmp_path / "corrupt.json.gz"
    with gzip.open(gz_path, "wb") as f:
        f.write(b'{"id": 1}\nbad\n{"id": "x"}\n')
    gz_rows = (
        spark.read.schema("id INT, _corrupt_record STRING")
        .json(str(gz_path))
        .orderBy(col("id").asc_nulls_last(), col("_corrupt_record").asc_nulls_last())
        .collect()
    )
    assert gz_rows == [
        Row(id=1, _corrupt_record=None),
        Row(id=None, _corrupt_record="bad"),
        Row(id=None, _corrupt_record='{"id": "x"}'),
    ]
