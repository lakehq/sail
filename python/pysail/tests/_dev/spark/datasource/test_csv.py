# SPDX-License-Identifier: Apache-2.0

import bz2
import glob
import gzip
import lzma
from collections.abc import Mapping
from datetime import date, datetime
from decimal import Decimal
from functools import partial

import pyarrow as pa
import pytest
from pyspark.errors.exceptions.connect import SparkConnectGrpcException
from pyspark.sql import Row
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_identifier


def safe_sort_key(row):
    if isinstance(row, Mapping):
        return tuple((v is not None, v) for _, v in sorted(row.items()))
    return tuple((v is not None, v) for v in row)


@pytest.mark.parametrize("infer_schema", [True, False])
def test_csv_read_write_basic(spark, sample_df, tmp_path, infer_schema):
    # Round-trip a typed DataFrame. With `inferSchema=True` types are
    # preserved; with the Spark default `inferSchema=False` every column
    # comes back as STRING. We pin both behaviors.
    path = str(tmp_path / f"csv_basic_{infer_schema}")
    sample_df.write.csv(path, header=True, mode="overwrite")
    read_df = spark.read.option("header", True).option("inferSchema", infer_schema).csv(path)
    assert sample_df.count() == read_df.count()
    if infer_schema:
        expected = [
            Row(col1="a", col2=1),
            Row(col1="b", col2=2),
            Row(col1="c", col2=3),
            Row(col1=None, col2=4),
        ]
    else:
        expected = [
            Row(col1="a", col2="1"),
            Row(col1="b", col2="2"),
            Row(col1="c", col2="3"),
            Row(col1=None, col2="4"),
        ]
    assert sorted(read_df.collect(), key=safe_sort_key) == sorted(expected, key=safe_sort_key)


@pytest.mark.parametrize(
    ("fraction", "expected_microsecond"),
    [
        ("", 0),
        (".584", 584000),
        (".584000", 584000),
        # Seven to nine fractional digits make arrow-csv infer `Timestamp(Nanosecond, _)`. Spark's
        # CSV reader infers a timestamp and truncates to microseconds, so we do too: on Spark
        # 4.0.1, `2018-05-01 00:00:05.123456789` reads back as `2018-05-01 00:00:05.123456`.
        (".5840000", 584000),
        (".584000789", 584000),
        (".123456789", 123456),
        # Truncation, not rounding: the half-way value goes down, as it does on Spark.
        (".123456500", 123456),
    ],
)
def test_csv_infer_schema_timestamp_fractional_digits(spark, tmp_path, fraction, expected_microsecond):
    # Spark truncates timestamps to microseconds, including when NTZ is the session default.
    path = tmp_path / "csv_timestamp"
    path.mkdir()
    (path / "data.csv").write_text(f"t\n2018-05-01 00:00:05{fraction}\n")

    key = "spark.sql.timestampType"
    previous = spark.conf.get(key)
    try:
        spark.conf.set(key, "TIMESTAMP_NTZ")
        df = spark.read.option("header", True).option("inferSchema", True).csv(str(path))
        assert df.schema.simpleString() == "struct<t:timestamp_ntz>"
        assert df.collect() == [Row(t=datetime(2018, 5, 1, 0, 0, 5, expected_microsecond))]  # noqa: DTZ001
    finally:
        spark.conf.set(key, previous)


def test_csv_infer_schema_merges_mixed_timestamp_precisions(spark, tmp_path):
    # The default Spark timestamp type applies to both files regardless of fractional precision.
    path = tmp_path / "csv_timestamp_mixed_precision"
    path.mkdir()
    (path / "a_nanosecond.csv").write_text("t\n2018-05-01 00:00:05.123456789\n")
    (path / "b_microsecond.csv").write_text("t\n2018-05-01 00:00:06.123456\n")

    df = spark.read.option("header", True).option("inferSchema", True).csv(str(path))
    rows = df.selectExpr("CAST(t AS STRING) AS value").orderBy("value").collect()

    assert df.schema.simpleString() == "struct<t:timestamp>"
    assert rows == [
        Row(value="2018-05-01 00:00:05.123456"),
        Row(value="2018-05-01 00:00:06.123456"),
    ]


def test_csv_path_glob_filter(spark, tmp_path):
    path = tmp_path / "csv_path_glob_filter"
    path.mkdir()
    (path / "keep.csv").write_text("value\n1\n")
    (path / "drop.csv").write_text("value\n2\n")

    df = spark.read.option("header", True).option("inferSchema", True).option("pathGlobFilter", "keep.*").csv(str(path))

    assert df.collect() == [Row(value=1)]


@pytest.mark.parametrize("infer_schema", [True, False])
@pytest.mark.parametrize("compression", [None, "gzip"])
def test_csv_read_replaces_invalid_utf8(spark, tmp_path, infer_schema, compression):
    path = tmp_path / f"csv_invalid_utf8_{infer_schema}_{compression}"
    path.mkdir()
    content = b"id,label\n1,ok\n2,caf\xe9_bad_\xff\n"

    if compression == "gzip":
        with gzip.open(path / "data.csv.gz", "wb") as file:
            file.write(content)
    else:
        (path / "data.csv").write_bytes(content)

    reader = spark.read.option("header", True).option("inferSchema", infer_schema)
    if compression is not None:
        reader = reader.option("compression", compression)
    rows = reader.csv(str(path)).collect()

    first_id = 1 if infer_schema else "1"
    second_id = 2 if infer_schema else "2"
    assert rows == [
        Row(id=first_id, label="ok"),
        Row(id=second_id, label="caf\ufffd_bad_\ufffd"),
    ]


@pytest.mark.parametrize("infer_schema", [True, False])
def test_csv_read_write_compressed(spark, sample_df, sample_pandas_df, tmp_path, infer_schema):
    # Round-tripped values are typed under `inferSchema=True` and STRING-only
    # under the Spark default `inferSchema=False`. Both behaviors are pinned.
    if infer_schema:
        expected_rows = sorted(sample_df.collect(), key=safe_sort_key)
        expected_pandas = sorted(sample_pandas_df.to_dict(orient="records"), key=safe_sort_key)
    else:
        expected_rows = sorted(
            [
                Row(col1="a", col2="1"),
                Row(col1="b", col2="2"),
                Row(col1="c", col2="3"),
                Row(col1=None, col2="4"),
            ],
            key=safe_sort_key,
        )
        expected_pandas = sorted(
            [
                {"col1": "a", "col2": "1"},
                {"col1": "b", "col2": "2"},
                {"col1": "c", "col2": "3"},
                {"col1": None, "col2": "4"},
            ],
            key=safe_sort_key,
        )

    # Test reading a compressed CSV file written by Sail
    sail_dir = f"csv_compressed_gzip_{infer_schema}"
    path = str(tmp_path / sail_dir)
    sample_df.write.option("header", "true").option("compression", "gzip").csv(path, mode="overwrite")
    read_df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("compression", "gzip")
        .option("inferSchema", infer_schema)
        .load(path)
    )
    assert sample_df.count() == read_df.count()
    assert sorted(read_df.collect(), key=safe_sort_key) == expected_rows
    assert len(list((tmp_path / sail_dir).glob("*.csv.gz"))) > 0

    # Compression type not explicitly set.
    read_df = spark.read.format("csv").option("header", "true").option("inferSchema", infer_schema).load(path)
    assert sample_df.count() == read_df.count()
    assert sorted(read_df.collect(), key=safe_sort_key) == expected_rows
    assert len(list((tmp_path / sail_dir).glob("*.csv.gz"))) > 0

    # Test reading a compressed CSV file written by Pandas.
    pandas_dir_1 = f"csv_compressed_gzip_pandas_1_{infer_schema}"
    path = tmp_path / pandas_dir_1
    path.mkdir()
    path = str(path)
    sample_pandas_df.to_csv(f"{path}/sample_pandas_df.csv.gz", index=False, compression="gzip")
    read_df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("compression", "gzip")
        .option("inferSchema", infer_schema)
        .load(path)
    )
    assert len(sample_pandas_df) == read_df.count()
    assert sorted(read_df.toPandas().to_dict(orient="records"), key=safe_sort_key) == expected_pandas
    assert len(list((tmp_path / pandas_dir_1).glob("*.csv.gz"))) > 0

    # Test reading a compressed CSV file written by Pandas with `.gz` in the filename.
    pandas_dir_2 = f"csv_compressed_gzip_pandas_2_{infer_schema}"
    path = tmp_path / pandas_dir_2
    path.mkdir()
    path = str(path)
    sample_pandas_df.to_csv(f"{path}/sample_pandas_df.gz.csv", index=False, compression="gzip")
    read_df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("compression", "gzip")
        .option("inferSchema", infer_schema)
        .load(path)
    )
    assert len(sample_pandas_df) == read_df.count()
    assert sorted(read_df.toPandas().to_dict(orient="records"), key=safe_sort_key) == expected_pandas
    assert len(list((tmp_path / pandas_dir_2).glob("*.gz.csv"))) > 0


@pytest.mark.parametrize("infer_schema", [True, False])
def test_csv_write_options(spark, sample_df, tmp_path, infer_schema):
    sub_dir = f"csv_write_options_{infer_schema}"
    path = str(tmp_path / sub_dir)
    (
        sample_df.write.option("delimiter", ";")
        .option("header", "true")
        .option("quote", '"')
        .option("escape", "\\")
        # .option("nullValue", "NULL")
        .csv(path, mode="overwrite")
    )
    # NOTICE: Should be None, but got NULL.
    csv_files = glob.glob(str(tmp_path / sub_dir / "*.csv"))
    content = ""
    for file in csv_files:
        with open(file) as f:
            content += f.read()
    assert "col1;col2" in content
    assert "a;1" in content
    # assert "NULL;4" in content

    read_df = (
        spark.read.option("delimiter", ";")
        # .option("nullValue", "NULL")
        .option("header", True)
        .option("inferSchema", infer_schema)
        .csv(path)
    )
    assert sample_df.count() == read_df.count()
    if infer_schema:
        expected = sorted(sample_df.collect(), key=safe_sort_key)
    else:
        expected = sorted(
            [
                Row(col1="a", col2="1"),
                Row(col1="b", col2="2"),
                Row(col1="c", col2="3"),
                Row(col1=None, col2="4"),
            ],
            key=safe_sort_key,
        )
    assert sorted(read_df.collect(), key=safe_sort_key) == expected


@pytest.mark.parametrize("infer_schema", [True, False])
def test_csv_read_options(spark, tmp_path, infer_schema):
    path = tmp_path / f"csv_read_options_{infer_schema}"
    path.mkdir()
    data_path = path / "data.csv"
    with open(data_path, "w") as f:
        f.write("# This is a comment\n")
        f.write("col1|col2\n")
        f.write("x|10\n")
        f.write("y|20\n")

    read_df = (
        spark.read.option("delimiter", "|")
        .option("header", "true")
        .option("comment", "#")
        .option("inferSchema", infer_schema)
        .csv(str(path))
    )
    assert read_df.count() == 2
    assert read_df.columns == ["col1", "col2"]
    expected_col2_value = 10 if infer_schema else "10"
    assert read_df.collect()[0].col2 == expected_col2_value


# A row with fewer fields than the header, a row with only the first field,
# and a blank line between them, which Spark skips.
TRUNCATED_ROWS_CSV = "a,b,c\nx,1,2\ny,3\n\nz\n"


def read_truncated_rows_csv(spark, tmp_path, infer_schema, options):
    path = tmp_path / "csv_read_truncated_rows"
    path.mkdir()
    (path / "data.csv").write_text(TRUNCATED_ROWS_CSV)
    reader = spark.read.option("header", "true").option("inferSchema", infer_schema)
    for key, value in options.items():
        reader = reader.option(key, value)
    return reader.csv(str(path)).orderBy("a")


def full_row(infer_schema):
    return Row(a="x", b=1, c=2) if infer_schema else Row(a="x", b="1", c="2")


@pytest.mark.parametrize("infer_schema", [True, False])
@pytest.mark.parametrize("mode", [None, "PERMISSIVE", "permissive", "unknown"])
def test_csv_read_truncated_rows(spark, tmp_path, infer_schema, mode):
    # Spark's `PERMISSIVE` mode, the default and the fallback for an unknown
    # mode, reads a row that has fewer fields than the header, and fills the
    # missing fields with nulls.
    options = {} if mode is None else {"mode": mode}
    df = read_truncated_rows_csv(spark, tmp_path, infer_schema, options)
    assert df.collect() == [
        full_row(infer_schema),
        Row(a="y", b=3 if infer_schema else "3", c=None),
        Row(a="z", b=None, c=None),
    ]


@pytest.mark.parametrize("infer_schema", [True, False])
@pytest.mark.parametrize("mode", ["FAILFAST", "failFast"])
def test_csv_read_truncated_rows_failfast(spark, tmp_path, infer_schema, mode):
    df = read_truncated_rows_csv(spark, tmp_path, infer_schema, {"mode": mode})
    # The error message differs from Spark, so we only pin the exception type.
    with pytest.raises(SparkConnectGrpcException):
        df.collect()


@pytest.mark.parametrize("infer_schema", [True, False])
def test_csv_read_truncated_rows_dropmalformed(spark, tmp_path, infer_schema):
    df = read_truncated_rows_csv(spark, tmp_path, infer_schema, {"mode": "DROPMALFORMED"})
    assert df.collect() == [full_row(infer_schema)]


@pytest.mark.spark(skip_if_jvm=True, reason="`allowTruncatedRows` is a Sail-only option")
@pytest.mark.parametrize("infer_schema", [True, False])
def test_csv_read_truncated_rows_disallowed(spark, tmp_path, infer_schema):
    df = read_truncated_rows_csv(spark, tmp_path, infer_schema, {"allowTruncatedRows": "false"})
    # The exact error message depends on whether type inference runs,
    # so we only pin the exception type.
    with pytest.raises(SparkConnectGrpcException):
        df.collect()


@pytest.mark.parametrize("infer_schema", [True, False])
@pytest.mark.parametrize(
    "content",
    [
        "a,b,c\nx,1,2\n   \ny,3\n",
        "a,b,c\nx,1,2\n\t\ny,3\n",
        "a,b,c\nx,1,2\ny,3\n   ",
        "a,b,c\nx,1,2\ny,3\n\t",
        # Spark trims only spaces when it looks for the header (`CSVUtils.filterCommentAndEmpty`
        # on a `Dataset`), so a tab-only line before the header is not covered here.
        "   \na,b,c\nx,1,2\ny,3\n",
    ],
    ids=["spaces between rows", "tab between rows", "spaces at end", "tab at end", "spaces before header"],
)
def test_csv_read_skips_whitespace_only_lines(spark, tmp_path, infer_schema, content):
    # Spark drops the lines that are empty after `String.trim` before it parses rows
    # (`CSVExprUtils.filterCommentAndEmpty`), so a whitespace-only line is not read as a short row.
    (tmp_path / "data.csv").write_text(content)
    df = spark.read.option("header", "true").option("inferSchema", infer_schema).csv(str(tmp_path)).orderBy("a")
    if infer_schema:
        assert df.collect() == [Row(a="x", b=1, c=2), Row(a="y", b=3, c=None)]
    else:
        assert df.collect() == [Row(a="x", b="1", c="2"), Row(a="y", b="3", c=None)]


def test_csv_infer_schema_skips_whitespace_only_lines(spark, tmp_path):
    # The tab-only line would make the first column a string if it reached type inference.
    (tmp_path / "data.csv").write_text("a,b\n1,2\n\t\n3,4\n")
    df = spark.read.option("header", "true").option("inferSchema", "true").csv(str(tmp_path)).orderBy("a")
    assert [tuple(r) for r in df.collect()] == [(1, 2), (3, 4)]


@pytest.mark.spark(skip_if_jvm=True, reason="JVM Spark splits quoted values at line breaks without `multiLine`")
@pytest.mark.parametrize(
    ("value", "expected"),
    [("p\n\nq", "p\n\nq"), ("p\n   \nq", "p\nq")],
    ids=["empty line", "whitespace-only line"],
)
def test_csv_read_quoted_value_with_line_breaks(spark, tmp_path, value, expected):
    # Without `multiLine`, Spark reads such a value as broken rows. Sail parses the quotes across
    # lines, but drops whitespace-only lines before parsing, inside quotes as well.
    (tmp_path / "data.csv").write_text(f'a,b\n"{value}",1\n', newline="\n")
    df = spark.read.option("header", "true").csv(str(tmp_path))
    assert df.collect() == [Row(a=expected, b="1")]


def test_csv_read_multiline_keeps_whitespace_only_lines(spark, tmp_path):
    # With `multiLine`, Spark parses the file as one stream instead of line by line,
    # so a whitespace-only line is a record with one field.
    (tmp_path / "data.csv").write_text("a,b,c\nx,1,2\n   \ny,3\n")
    df = spark.read.option("header", "true").option("multiLine", "true").csv(str(tmp_path)).orderBy("a")
    assert df.collect() == [
        Row(a="   ", b=None, c=None),
        Row(a="x", b="1", c="2"),
        Row(a="y", b="3", c=None),
    ]


@pytest.mark.parametrize(
    ("extension", "compress"),
    [
        ("bz2", bz2.compress),
        pytest.param(
            "xz",
            lzma.compress,
            marks=pytest.mark.spark(skip_if_jvm=True, reason="The default Hadoop codecs do not recognize XZ files"),
        ),
        ("zst", partial(pa.compress, codec="zstd", asbytes=True)),
    ],
    ids=["bzip2", "xz", "zstd"],
)
def test_csv_multiline_concatenated_compression(spark, tmp_path, extension, compress):
    path = tmp_path / f"data.csv.{extension}"
    path.write_bytes(compress(b"id,label\n1,first\n") + compress(b'2,"two\nlines"\n'))
    df = spark.read.schema("id INT, label STRING").options(header=True, multiLine=True).csv(str(path))
    assert df.collect() == [Row(id=1, label="first"), Row(id=2, label="two\nlines")]


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        ("a,b,c\ny,\n", [Row(a="y", b=None, c=None)]),
        ('a,b,c\n"y",3\n', [Row(a="y", b="3", c=None)]),
        ("a,b,c\r\ny,3\r\n", [Row(a="y", b="3", c=None)]),
        ("a,b,c\n", []),
    ],
)
def test_csv_read_truncated_rows_shapes(spark, tmp_path, content, expected):
    (tmp_path / "data.csv").write_bytes(content.encode())
    assert spark.read.option("header", "true").csv(str(tmp_path)).collect() == expected


@pytest.mark.parametrize("mode", ["FAILFAST", "DROPMALFORMED"])
def test_csv_read_strict_modes_on_clean_file(spark, tmp_path, mode):
    (tmp_path / "data.csv").write_text("a,b,c\nx,1,2\n")
    df = spark.read.option("header", "true").option("mode", mode).csv(str(tmp_path))
    assert df.collect() == [Row(a="x", b="1", c="2")]


def test_csv_table_truncated_rows(spark, tmp_path):
    # Table options reach the reader as table properties, through the same
    # `mode` handling as reader options.
    path = tmp_path / "csv_table_truncated_rows"
    path.mkdir()
    (path / "data.csv").write_text(TRUNCATED_ROWS_CSV)
    columns = "a STRING, b INT, c STRING"
    spark.sql(
        f"CREATE TABLE csv_truncated_rows ({columns}) USING csv OPTIONS (header 'true') LOCATION '{path.as_uri()}'"
    )
    spark.sql(
        f"CREATE TABLE csv_truncated_rows_failfast ({columns}) USING csv "
        f"OPTIONS (header 'true', mode 'FAILFAST') LOCATION '{path.as_uri()}'"
    )
    try:
        assert spark.sql("SELECT * FROM csv_truncated_rows ORDER BY a").collect() == [
            Row(a="x", b=1, c="2"),
            Row(a="y", b=3, c=None),
            Row(a="z", b=None, c=None),
        ]
        with pytest.raises(SparkConnectGrpcException):
            spark.sql("SELECT * FROM csv_truncated_rows_failfast").collect()
    finally:
        spark.sql("DROP TABLE IF EXISTS csv_truncated_rows")
        spark.sql("DROP TABLE IF EXISTS csv_truncated_rows_failfast")


def test_csv_infer_schema_false(spark, tmp_path):
    # Test that inferSchema=false treats all columns as strings, even with invalid dates.
    path = tmp_path / "csv_infer_schema_false"
    path.mkdir()
    data_path = path / "data.csv"
    with open(data_path, "w") as f:
        f.write("id,name,birthday\n")
        f.write("1,Alice,2025-01-01\n")
        f.write("2,Bob,1999-99-99\n")  # Invalid date
        f.write("3,Carol,1999-01-01\n")

    # With inferSchema=false, should read all columns as strings
    df = spark.read.option("header", "true").option("inferSchema", "false").csv(str(path))

    # Check schema - all columns should be strings
    schema = df.schema
    assert schema.fields[0].dataType == StringType()
    assert schema.fields[1].dataType == StringType()
    assert schema.fields[2].dataType == StringType()

    # Should be able to collect all rows without error
    rows = df.collect()
    assert len(rows) == 3
    assert rows[0].id == "1"
    assert rows[0].name == "Alice"
    assert rows[0].birthday == "2025-01-01"
    assert rows[1].birthday == "1999-99-99"  # Invalid date should be preserved as string
    assert rows[2].birthday == "1999-01-01"


def test_csv_infer_schema_false_no_header(spark, tmp_path):
    # Test that inferSchema=false works with no header (column names should be _c0, _c1, etc.)
    path = tmp_path / "csv_infer_schema_false_no_header"
    path.mkdir()
    data_path = path / "data.csv"
    with open(data_path, "w") as f:
        # No header line, just data
        f.write("1,Alice,2025-01-01\n")
        f.write("2,Bob,1999-99-99\n")  # Invalid date
        f.write("3,Carol,1999-01-01\n")

    # With inferSchema=false and no header, should read all columns as strings
    df = spark.read.option("header", "false").option("inferSchema", "false").csv(str(path))

    # Check schema - all columns should be strings
    schema = df.schema
    assert schema.fields[0].dataType == StringType()
    assert schema.fields[1].dataType == StringType()
    assert schema.fields[2].dataType == StringType()

    # Check column names - should be _c0, _c1, _c2 (renamed from default CSV column names)
    assert schema.fields[0].name == "_c0"
    assert schema.fields[1].name == "_c1"
    assert schema.fields[2].name == "_c2"

    # Should be able to collect all rows without error
    rows = df.collect()
    # ruff: noqa: SLF001
    assert len(rows) == 3
    assert rows[0]._c0 == "1"
    assert rows[0]._c1 == "Alice"
    assert rows[0]._c2 == "2025-01-01"
    assert rows[1]._c2 == "1999-99-99"  # Invalid date should be preserved as string
    assert rows[2]._c2 == "1999-01-01"


def test_csv_format_path(spark, tmp_path):
    csv_file = tmp_path / "data.csv"
    # No header row: CSV options cannot be specified with this syntax,
    # so column names cannot be asserted.
    csv_file.write_text("1,Alice\n2,Bob\n")
    df = spark.sql(f"SELECT * FROM csv.`{escape_sql_identifier(str(csv_file))}`")  # noqa: S608
    assert df.count() == 2


@pytest.mark.parametrize("ext", ["CSV", "Csv", "cSv"])
@pytest.mark.parametrize("infer_schema", [True, False])
def test_csv_read_uppercase_extension_file(spark, tmp_path, ext, infer_schema):
    # Spark matches file extensions case-insensitively; a file named
    # `data.CSV` should be readable just like `data.csv`. Pinned for both
    # `inferSchema` settings so the test exercises listing only.
    data_path = tmp_path / f"data.{ext}"
    data_path.write_text("name,age\nAlice,30\n")
    df = spark.read.format("csv").option("header", "true").option("inferSchema", infer_schema).load(str(data_path))
    expected_age = 30 if infer_schema else "30"
    assert df.collect() == [Row(name="Alice", age=expected_age)]


@pytest.mark.parametrize("ext", ["CSV", "Csv"])
@pytest.mark.parametrize("infer_schema", [True, False])
def test_csv_read_uppercase_extension_directory(spark, tmp_path, ext, infer_schema):
    # Same case-insensitive matching for a directory of files. The reader
    # admits every non-hidden file regardless of extension case.
    path = tmp_path / "csv_upper_dir"
    path.mkdir()
    (path / f"part-0.{ext}").write_text("name,age\nAlice,30\n")
    (path / f"part-1.{ext}").write_text("name,age\nBob,40\n")
    df = spark.read.format("csv").option("header", "true").option("inferSchema", infer_schema).load(str(path))
    if infer_schema:
        expected = [Row(name="Alice", age=30), Row(name="Bob", age=40)]
    else:
        expected = [Row(name="Alice", age="30"), Row(name="Bob", age="40")]
    assert sorted(df.collect(), key=safe_sort_key) == expected


@pytest.mark.parametrize("infer_schema", [True, False])
def test_csv_read_uppercase_extension_compressed(spark, tmp_path, infer_schema):
    # Compressed-extension matching should also be case-insensitive: pointing
    # the reader directly at a `*.CSV.GZ` file (without an explicit
    # `compression` option) must still discover it as a gzipped CSV via
    # extension inference.
    file_path = tmp_path / "sample.CSV.GZ"
    with gzip.open(file_path, "wb") as f:
        f.write(b"name,age\nAlice,30\nBob,40\n")
    read_df = spark.read.format("csv").option("header", "true").option("inferSchema", infer_schema).load(str(file_path))
    if infer_schema:
        expected = [Row(name="Alice", age=30), Row(name="Bob", age=40)]
    else:
        expected = [Row(name="Alice", age="30"), Row(name="Bob", age="40")]
    assert sorted(read_df.collect(), key=safe_sort_key) == expected


# -----------------------------------------------------------------------------
# Case-insensitive extension matching when an explicit schema is supplied.
#
# Sail reads every non-hidden file in a directory regardless of extension
# case (matching Spark). The tests below cover the schema-provided path
# across single files, directories, mixed case, compression, and
# schema-shape variations.
# -----------------------------------------------------------------------------


@pytest.mark.parametrize("ext", ["CSV", "Csv", "cSv", "CsV", "csV"])
def test_csv_read_uppercase_extension_with_schema_struct_file(spark, tmp_path, ext):
    data_path = tmp_path / f"data.{ext}"
    data_path.write_text("a,1\nb,2\n")
    schema = StructType(
        [
            StructField("k", StringType(), True),
            StructField("v", IntegerType(), True),
        ]
    )
    df = spark.read.format("csv").schema(schema).option("header", "false").load(str(data_path))
    assert sorted(df.collect(), key=safe_sort_key) == [Row(k="a", v=1), Row(k="b", v=2)]


@pytest.mark.parametrize("ext", ["CSV", "Csv"])
def test_csv_read_uppercase_extension_with_schema_ddl_file(spark, tmp_path, ext):
    # DDL-string schemas should behave the same as StructType.
    data_path = tmp_path / f"data.{ext}"
    data_path.write_text("a,1\nb,2\n")
    df = spark.read.format("csv").schema("k STRING, v INT").option("header", "false").load(str(data_path))
    assert sorted(df.collect(), key=safe_sort_key) == [Row(k="a", v=1), Row(k="b", v=2)]


@pytest.mark.parametrize("ext", ["CSV", "Csv"])
def test_csv_read_uppercase_extension_with_schema_directory(spark, tmp_path, ext):
    path = tmp_path / "csv_upper_schema_dir"
    path.mkdir()
    (path / f"part-0.{ext}").write_text("a,1\nb,2\n")
    (path / f"part-1.{ext}").write_text("c,3\nd,4\n")
    df = spark.read.format("csv").schema("k STRING, v INT").option("header", "false").load(str(path))
    assert sorted(df.collect(), key=safe_sort_key) == [
        Row(k="a", v=1),
        Row(k="b", v=2),
        Row(k="c", v=3),
        Row(k="d", v=4),
    ]


def test_csv_read_lowercase_extension_with_schema_regression(spark, tmp_path):
    # Regression check: lowercase `.csv` with explicit schema must still work.
    data_path = tmp_path / "data.csv"
    data_path.write_text("a,1\nb,2\n")
    df = spark.read.format("csv").schema("k STRING, v INT").option("header", "false").load(str(data_path))
    assert sorted(df.collect(), key=safe_sort_key) == [Row(k="a", v=1), Row(k="b", v=2)]


def test_csv_read_uppercase_extension_with_schema_and_header(spark, tmp_path):
    # `header=true` with an explicit schema: header line is consumed and
    # column names from the schema are used.
    data_path = tmp_path / "data.CSV"
    data_path.write_text("name,age\nAlice,30\nBob,40\n")
    df = spark.read.format("csv").schema("name STRING, age INT").option("header", "true").load(str(data_path))
    assert sorted(df.collect(), key=safe_sort_key) == [
        Row(name="Alice", age=30),
        Row(name="Bob", age=40),
    ]


def test_csv_read_uppercase_extension_with_schema_all_strings(spark, tmp_path):
    # Schema where every field is StringType.
    data_path = tmp_path / "data.CSV"
    data_path.write_text("a,1\nb,2\n")
    schema = StructType([StructField("k", StringType(), True), StructField("v", StringType(), True)])
    df = spark.read.format("csv").schema(schema).option("header", "false").load(str(data_path))
    assert sorted(df.collect(), key=safe_sort_key) == [
        Row(k="a", v="1"),
        Row(k="b", v="2"),
    ]


def test_csv_read_uppercase_extension_with_schema_compressed(spark, tmp_path):
    # Compressed file with uppercase `.CSV.GZ` plus explicit schema —
    # compression is auto-detected from the extension on the schema-provided
    # path too, so no `compression` option is needed.
    file_path = tmp_path / "data.CSV.GZ"
    with gzip.open(file_path, "wb") as f:
        f.write(b"a,1\nb,2\n")
    df = spark.read.format("csv").schema("k STRING, v INT").option("header", "false").load(str(file_path))
    assert sorted(df.collect(), key=safe_sort_key) == [Row(k="a", v=1), Row(k="b", v=2)]


def test_csv_read_uppercase_extension_with_schema_compressed_directory(spark, tmp_path):
    # Directory of `*.CSV.GZ` files plus explicit schema. Same compression
    # auto-detection applies to directories.
    path = tmp_path / "csv_upper_schema_gz_dir"
    path.mkdir()
    with gzip.open(path / "part-0.CSV.GZ", "wb") as f:
        f.write(b"a,1\n")
    with gzip.open(path / "part-1.CSV.GZ", "wb") as f:
        f.write(b"b,2\n")
    df = spark.read.format("csv").schema("k STRING, v INT").option("header", "false").load(str(path))
    assert sorted(df.collect(), key=safe_sort_key) == [Row(k="a", v=1), Row(k="b", v=2)]


def test_csv_read_uppercase_extension_with_schema_compressed_directory_explicit(spark, tmp_path):
    # Same as `..._with_schema_compressed_directory` but the user passes the
    # `compression` option explicitly. Both paths must produce the same result.
    path = tmp_path / "csv_upper_schema_gz_dir_explicit"
    path.mkdir()
    with gzip.open(path / "part-0.CSV.GZ", "wb") as f:
        f.write(b"a,1\n")
    with gzip.open(path / "part-1.CSV.GZ", "wb") as f:
        f.write(b"b,2\n")
    df = (
        spark.read.format("csv")
        .schema("k STRING, v INT")
        .option("header", "false")
        .option("compression", "gzip")
        .load(str(path))
    )
    assert sorted(df.collect(), key=safe_sort_key) == [Row(k="a", v=1), Row(k="b", v=2)]


def test_csv_read_uppercase_extension_with_schema_delimiter(spark, tmp_path):
    # Custom delimiter combined with explicit schema and uppercase extension.
    data_path = tmp_path / "data.CSV"
    data_path.write_text("a|1\nb|2\n")
    df = (
        spark.read.format("csv")
        .schema("k STRING, v INT")
        .option("header", "false")
        .option("delimiter", "|")
        .load(str(data_path))
    )
    assert sorted(df.collect(), key=safe_sort_key) == [Row(k="a", v=1), Row(k="b", v=2)]


def test_csv_read_mixed_case_directory_with_schema(spark, tmp_path):
    # Spark parity: a directory containing both `.csv` and `.CSV` reads
    # every non-hidden file regardless of extension case.
    path = tmp_path / "csv_mixed_dir"
    path.mkdir()
    (path / "lower.csv").write_text("a,1\n")
    (path / "upper.CSV").write_text("b,2\n")
    df = spark.read.format("csv").schema("k STRING, v INT").option("header", "false").load(str(path))
    rows = sorted(df.collect(), key=safe_sort_key)
    assert rows == [Row(k="a", v=1), Row(k="b", v=2)]


def test_csv_read_uppercase_extension_with_schema_renames_header(spark, tmp_path):
    # When both `header=true` and a schema with different column names are
    # supplied, the schema's names take precedence and the header line in
    # the file is consumed (not surfaced as data). Verifies this still
    # works through the case-insensitive extension path.
    data_path = tmp_path / "data.CSV"
    data_path.write_text("name,age\nAlice,30\n")
    df = spark.read.format("csv").schema("foo STRING, bar STRING").option("header", "true").load(str(data_path))
    assert df.columns == ["foo", "bar"]
    assert df.collect() == [Row(foo="Alice", bar="30")]


def test_csv_read_uppercase_extension_with_schema_truncated_rows(spark, tmp_path):
    # `allowTruncatedRows=true` plus explicit schema plus uppercase extension —
    # the original repro from the bug report.
    data_path = tmp_path / "data.CSV"
    data_path.write_text("a,1\nb\n")
    df = (
        spark.read.format("csv")
        .schema("k STRING, v INT")
        .option("header", "false")
        .option("allowTruncatedRows", "true")
        .load(str(data_path))
    )
    assert sorted(df.collect(), key=safe_sort_key) == [Row(k="a", v=1), Row(k="b", v=None)]


def test_csv_read_uppercase_extension_via_spark_csv_helper(spark, tmp_path):
    # `spark.read.csv(...)` (no `.format("csv")`) must hit the same code path.
    data_path = tmp_path / "data.CSV"
    data_path.write_text("a,1\n")
    df = spark.read.schema("k STRING, v INT").csv(str(data_path), header=False)
    assert df.collect() == [Row(k="a", v=1)]


def test_csv_read_dataframe_reader_round_trip(spark, tmp_path):
    # Adapted from Spark 3.5's test for SPARK-42011 (Implement
    # `DataFrameReader.csv`):
    # https://github.com/apache/spark/blob/branch-3.5/python/pyspark/sql/tests/connect/test_connect_basic.py#L328-L336
    # Round-trips a DataFrame through `.write.format("csv").save(...)` and
    # `spark.read.csv(...)` to make sure the Spark Connect entrypoint reaches
    # the CSV reader.
    path = str(tmp_path / "csv_dataframe_reader_round_trip")
    spark.createDataFrame([{"name": "Alice"}, {"name": "Bob"}]).write.mode("overwrite").format("csv").save(path)
    actual = sorted(spark.read.csv(path).toPandas().to_dict(orient="records"), key=lambda r: r["_c0"])
    assert actual == [{"_c0": "Alice"}, {"_c0": "Bob"}]


def _write_csv(path, name, content, compression=None):
    path.mkdir(exist_ok=True)
    if compression == "gzip":
        with gzip.open(path / f"{name}.csv.gz", "wb") as file:
            file.write(content)
    else:
        (path / f"{name}.csv").write_bytes(content)


# Expected values verified against JVM Spark 4.1.1 (`spark.read.option("header", True).csv(dir)`;
# `mode` defaults to PERMISSIVE, `inferSchema` defaults to false so all values are strings).
@pytest.mark.parametrize("compression", [None, "gzip"])
@pytest.mark.parametrize("columns", [["a", "c"], ["c"], ["a", "b", "c"]])
def test_csv_read_projected_columns(spark, tmp_path, compression, columns):
    # A BOM, records with and without quotes, CRLF and blank lines, empty fields (null),
    # and a last record without a trailing newline, so that both the memchr fast path
    # and the csv_core fallback of the projected decoder are exercised.
    content = b'\xef\xbb\xbfa,b,c\r\n"x,y","he said hi",3\r\n\r\n4,,6\n,,\nab"c,8,"9"\n10,11,12'
    path = tmp_path / f"csv_projected_{compression}"
    _write_csv(path, "data", content, compression)
    expected = [
        {"a": "x,y", "b": "he said hi", "c": "3"},
        {"a": "4", "b": None, "c": "6"},
        {"a": None, "b": None, "c": None},
        {"a": 'ab"c', "b": "8", "c": "9"},
        {"a": "10", "b": "11", "c": "12"},
    ]

    df = spark.read.option("header", True).csv(str(path)).select(*columns)

    assert [row.asDict() for row in df.collect()] == [{k: r[k] for k in columns} for r in expected]
    assert spark.read.option("header", True).csv(str(path)).count() == len(expected)


def test_csv_filter_pushdown_session_setting(spark, tmp_path):
    path = tmp_path / "values.csv"
    path.write_text("n,bad\ny,1\n", encoding="utf-8")
    df = spark.read.schema("kind STRING, v STRING").csv(str(path))
    key = "spark.sql.csv.filterPushdown.enabled"
    previous = spark.conf.get(key)
    try:
        # With ANSI enabled the cast fails unless the scan rejects the first row.
        predicate = "cast(v AS int) > 0 AND kind = 'y'"
        spark.conf.set(key, "false")
        with pytest.raises(Exception, match="bad"):
            df.where(predicate).collect()
        spark.conf.set(key, "true")
        filtered = df.where(predicate)
        assert filtered.collect() == [Row(kind="y", v="1")]
        assert filtered.limit(1).collect() == [Row(kind="y", v="1")]
    finally:
        spark.conf.set(key, previous)


def test_csv_selective_filter_stops_at_limit(tmp_path):
    # A parallel local scan can satisfy the limit before reaching a malformed
    # later batch. Cluster workers may read ahead independently of the driver.
    path = tmp_path / "selective.csv"
    path.write_text("X,1\n" + "A,2\n" * 200_000 + "B,3,extra\n", encoding="utf-8")
    with (
        spark_connect_server(envs={"SAIL_MODE": "local", "SAIL_EXECUTION__DEFAULT_PARALLELISM": "2"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        df = spark.read.schema("k STRING, v STRING").option("mode", "FAILFAST").csv(str(path))
        filtered = df.where("k = 'X'")
        assert filtered.limit(1).collect() == [Row(k="X", v="1")]
        assert filtered.selectExpr("k", "v", "input_file_block_start() AS start").limit(1).collect() == [
            Row(k="X", v="1", start=0)
        ]


def test_csv_read_ignores_comment_at_end_of_file(spark, tmp_path):
    # Spark drops comment lines wherever they are (CSVExprUtils.filterCommentAndEmpty),
    # including a comment at the end of the file without a trailing newline.
    path = tmp_path / "csv_comment_eof"
    _write_csv(path, "data", b"#c\na,b,c\n#x\n1,2,3\n#tail")
    rows = spark.read.option("header", True).option("comment", "#").csv(str(path)).collect()
    assert rows == [Row(a="1", b="2", c="3")]


def test_csv_read_ignores_comments_with_cr_line_endings(spark, tmp_path):
    # Spark's line reader accepts `\r`, `\r\n` and `\n` when `lineSep` is not set, and
    # comment lines are dropped afterwards. The schema is given explicitly because Sail's
    # schema inference still splits the sampled file on `\n` only, so it cannot see the
    # header of a file that uses bare `\r` line endings (Spark infers `a`, `b`, `c` here).
    path = tmp_path / "csv_comment_cr"
    _write_csv(path, "data", b"#c\ra,b,c\r#x\r1,2,3\r#tail")
    rows = (
        spark.read.schema("a STRING, b STRING, c STRING")
        .option("header", True)
        .option("comment", "#")
        .csv(str(path))
        .select("c", "a")
        .collect()
    )
    assert rows == [Row(c="3", a="1")]


def test_csv_read_projection_does_not_change_record_framing(spark, tmp_path):
    # Decoder selection depends on the file schema, never on the projected columns, so
    # selecting a string column, a typed column, or no file columns cannot change the
    # number of records (Spark frames records before applying the required schema).
    path = tmp_path / "csv_projection_independent_framing"
    _write_csv(path, "data", b'"x\ny",1\nz,2\n')
    df = (
        spark.read.schema("s STRING, i INT")
        .option("header", False)
        .option("multiLine", False)
        .option("allowTruncatedRows", True)
        .csv(str(path))
    )

    string_rows = df.select("s").collect()
    typed_rows = df.select("i").collect()

    assert len(string_rows) == len(typed_rows) == df.count()


def test_csv_read_field_count_mismatch(spark, tmp_path):
    # Spark drops extra fields in PERMISSIVE mode.
    path = tmp_path / "csv_too_many_fields"
    _write_csv(path, "data", b"a,b,c\n1,2,3,4\n")
    assert spark.read.option("header", True).csv(str(path)).select("a").collect() == [Row(a="1")]

    # Spark PERMISSIVE pads the missing fields with null (verified against JVM Spark 4.1.1);
    # Sail needs `allowTruncatedRows` for the same rows.
    path = tmp_path / "csv_truncated_rows"
    _write_csv(path, "data", b"a,b,c\n1\n1,2\n")
    df = spark.read.option("header", True).option("allowTruncatedRows", True).csv(str(path))
    assert df.select("c", "a").collect() == [Row(c=None, a="1"), Row(c=None, a="1")]


@pytest.mark.parametrize("mode", ["error", "overwrite"])
def test_csv_write_preserves_input_sort(spark, tmp_path, mode):
    size = 200000
    df = spark.range(size, numPartitions=4).selectExpr("(id * 7919) % 200000 AS k")
    path = tmp_path / "sorted_csv"
    if mode == "overwrite":
        df.write.csv(str(path))
    df.orderBy(df.k.desc()).write.mode(mode).csv(str(path))

    files = list(path.rglob("*.csv"))
    assert files
    count = 0
    for file in files:
        values = [int(line.split(",")[0]) for line in file.read_text().splitlines()]
        assert values == sorted(values, reverse=True)
        count += len(values)
    assert count == size


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="JVM Spark caches InMemoryFileIndex metadata on temp views until an explicit REFRESH",
)
def test_single_file_temp_view_observes_updated_content(spark, tmp_path):
    csv_file = tmp_path / "single.csv"
    csv_file.write_text("", encoding="utf-8")
    spark.read.schema("v STRING").csv(str(csv_file)).createOrReplaceTempView("v_single_csv")
    assert spark.sql("SELECT v FROM v_single_csv").collect() == []

    csv_file.write_text("hello\nworld\n", encoding="utf-8")
    assert spark.sql("SELECT v FROM v_single_csv ORDER BY v").collect() == [Row(v="hello"), Row(v="world")]

    pq_dir = tmp_path / "pq_src"
    spark.range(5).coalesce(1).write.mode("overwrite").parquet(str(pq_dir))
    pq_file = next(pq_dir.glob("*.parquet"))
    target_pq = tmp_path / "single.parquet"
    target_pq.write_bytes(pq_file.read_bytes())

    spark.read.parquet(str(target_pq)).createOrReplaceTempView("v_single_pq")
    assert spark.sql("SELECT count(*) FROM v_single_pq").collect() == [Row(count=5)]

    spark.range(10).coalesce(1).write.mode("overwrite").parquet(str(pq_dir))
    pq_file = next(pq_dir.glob("*.parquet"))
    target_pq.write_bytes(pq_file.read_bytes())
    assert spark.sql("SELECT count(*) FROM v_single_pq").collect() == [Row(count=10)]
    assert [r[0] for r in spark.sql("SELECT id FROM v_single_pq ORDER BY id").collect()] == list(range(10))


def test_csv_default_field_rendering(spark, tmp_path):
    path = tmp_path / "fields"
    df = spark.sql(
        """SELECT ' a ' AS s, '' AS e, CAST(NULL AS STRING) AS n, 'a,b' AS comma, 'x"y' AS q,
                  CAST('NaN' AS DOUBLE) AS nan_value, CAST('Infinity' AS FLOAT) AS pos,
                  CAST('-Infinity' AS DOUBLE) AS neg, X'DEADBEEF' AS bytes"""
    )
    df.coalesce(1).write.csv(str(path))
    [output] = path.glob("*.csv")
    assert output.read_text() == 'a,"",,"a,b","x\\"y",NaN,Infinity,-Infinity,[DE AD BE EF]\n'
    row = spark.read.schema(df.schema).csv(str(path)).first()
    assert (row.s, row.e, row.n, row.comma, row.q) == ("a", None, None, "a,b", 'x"y')
    assert row.pos == float("inf")
    assert row.neg == float("-inf")
    assert row.bytes == b"[DE AD BE EF]"


@pytest.mark.parametrize("mode", ["PERMISSIVE", "DROPMALFORMED", "FAILFAST"])
def test_csv_parse_mode_on_invalid_fields(spark, tmp_path, mode):
    path = tmp_path / "numbers.csv"
    path.write_text("1,1.005,127,true\n2,999.995,5,1\n3,-1.005,128,false\n4,,0,TRUE\n")
    df = spark.read.schema("id INT, n DECIMAL(5,2), i TINYINT, b BOOLEAN").option("mode", mode).csv(str(path))
    if mode == "FAILFAST":
        with pytest.raises(SparkConnectGrpcException):
            df.collect()
        return

    expected = [Row(id=1, n=Decimal("1.01"), i=127, b=True)]
    if mode == "PERMISSIVE":
        expected += [Row(id=2, n=None, i=5, b=None), Row(id=3, n=Decimal("-1.01"), i=None, b=False)]
    expected += [Row(id=4, n=None, i=0, b=True)]
    assert df.collect() == expected


def test_csv_temporal_formats(spark, tmp_path):
    path = tmp_path / "dates.csv"
    path.write_text("29/02/2024,01/01/2024 00:00:00,2024-01-01T00:00:00+08:00\n")
    df = (
        spark.read.schema("d DATE, ts TIMESTAMP, ntz TIMESTAMP_NTZ")
        .options(timeZone="America/Los_Angeles", dateFormat="dd/MM/yyyy", timestampFormat="dd/MM/yyyy HH:mm:ss")
        .csv(str(path))
    )
    assert df.selectExpr("d", "unix_seconds(ts) AS seconds", "ntz").collect() == [
        Row(d=date(2024, 2, 29), seconds=1704096000, ntz=None)
    ]

    target = tmp_path / "dates"
    spark.sql(
        "SELECT timestamp_micros(1704096000123456L) AS ts, timestamp_ntz '2024-01-01 12:00:00.987654' AS ntz"
    ).coalesce(1).write.option("timeZone", "America/Los_Angeles").csv(str(target))
    [output] = target.glob("*.csv")
    assert output.read_text() == "2024-01-01T00:00:00.123-08:00,2024-01-01T12:00:00.987\n"


def test_csv_infer_numeric_width_and_timestamp_offset(spark, tmp_path):
    path = tmp_path / "inference.csv"
    path.write_text(
        "i,l,big,wide,ts\n"
        "1,1,1,1,2024-01-01T00:00:00Z\n"
        "2,2147483648,9223372036854775809,99999999999999999999999999999999999999,2024-01-01T08:00:00+08:00\n"
    )
    df = spark.read.options(header=True, inferSchema=True).csv(str(path))
    assert df.schema.simpleString() == "struct<i:int,l:bigint,big:decimal(19,0),wide:decimal(38,0),ts:timestamp>"
    assert df.selectExpr("big", "wide", "unix_seconds(ts) AS seconds").orderBy("big").collect() == [
        Row(big=Decimal(1), wide=Decimal(1), seconds=1704067200),
        Row(big=Decimal(9223372036854775809), wide=Decimal("9" * 38), seconds=1704067200),
    ]


def test_csv_decimal_tokens(spark, tmp_path):
    path = tmp_path / "decimal.csv"
    path.write_text('1,"1,234.565"\n2, 1.50 \n3,-1.005\n4,1.2E1\n')
    df = spark.read.schema("id INT, d DECIMAL(6,2)").csv(str(path))
    assert df.collect() == [
        Row(id=1, d=Decimal("1234.57")),
        Row(id=2, d=None),
        Row(id=3, d=Decimal("-1.01")),
        Row(id=4, d=Decimal("12.00")),
    ]


def test_csv_ansi_intervals(spark, tmp_path):
    path = tmp_path / "intervals"
    df = spark.sql("SELECT INTERVAL '2-3' YEAR TO MONTH AS ym, INTERVAL '1 02:03:04.123456' DAY TO SECOND AS ds")
    df.coalesce(1).write.csv(str(path))
    [output] = path.glob("*.csv")
    assert output.read_text() == "INTERVAL '2-3' YEAR TO MONTH,INTERVAL '1 02:03:04.123456' DAY TO SECOND\n"
    rows = (
        spark.read.schema(df.schema).csv(str(path)).selectExpr("CAST(ym AS STRING) AS ym", "CAST(ds AS STRING) AS ds")
    )
    assert rows.collect() == [Row(ym="INTERVAL '2-3' YEAR TO MONTH", ds="INTERVAL '1 02:03:04.123456' DAY TO SECOND")]
