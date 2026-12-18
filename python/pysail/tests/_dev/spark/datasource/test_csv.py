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
from pyspark.sql.functions import col, lit
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from pysail.testing.spark.utils.common import is_jvm_spark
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
    # The inferred Arrow timestamp unit follows the number of fractional digits, but every one of
    # them has to reach Spark as a single microsecond timestamp type.
    path = tmp_path / "csv_timestamp"
    path.mkdir()
    (path / "data.csv").write_text(f"t\n2018-05-01 00:00:05{fraction}\n")

    df = spark.read.option("header", True).option("inferSchema", True).csv(str(path))

    assert df.schema.simpleString() == "struct<t:timestamp_ntz>"
    assert df.collect() == [Row(t=datetime(2018, 5, 1, 0, 0, 5, expected_microsecond))]  # noqa: DTZ001


def test_csv_infer_schema_merges_mixed_timestamp_precisions(spark, tmp_path):
    # A directory whose files disagree only on fractional digits merges: without normalizing the
    # nanosecond file first, `Schema::try_merge` rejects `timestamp[ns]` against `timestamp[us]`.
    path = tmp_path / "csv_timestamp_mixed_precision"
    path.mkdir()
    (path / "a_nanosecond.csv").write_text("t\n2018-05-01 00:00:05.123456789\n")
    (path / "b_microsecond.csv").write_text("t\n2018-05-01 00:00:06.123456\n")

    df = spark.read.option("header", True).option("inferSchema", True).csv(str(path))
    rows = df.selectExpr("CAST(t AS STRING) AS value").orderBy("value").collect()

    assert df.schema.simpleString() == "struct<t:timestamp_ntz>"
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


@pytest.mark.xfail(not is_jvm_spark(), reason="DROPMALFORMED fails on malformed rows in Sail", strict=True)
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
    # Existing Sail behavior (Spark PERMISSIVE would return the row with the extra
    # field dropped): the error text is unchanged by the projected decoder.
    path = tmp_path / "csv_too_many_fields"
    _write_csv(path, "data", b"a,b,c\n1,2,3,4\n")
    with pytest.raises(SparkConnectGrpcException, match="incorrect number of fields for line 2, expected 3 got 4"):
        spark.read.option("header", True).csv(str(path)).select("a").collect()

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


def test_csv_permissive_corrupt_record_default_and_custom_column(spark, tmp_path):
    content = (
        "id;age;active;score;amount;dt;name\n"
        "1;20;true;1.5;12.34;2024-01-02;Alice\n"
        "2;bad;true;1.5;12.34;2024-01-02;Bob\n"
        "3; 30 ;false;nan;99999.99;not-date;Carol\n"
        "4;40\n"
        "5;50;true;NaN;56.78;2024-01-03;Dave;extra\n"
        ";;;;;;\n"
    )
    path = tmp_path / "csv_permissive_corrupt.csv"
    path.write_text(content, encoding="utf-8")

    # Test corrupt column placed last, first, and in the middle, with both default and custom column names.
    schemas = [
        (
            "id INT, age INT, active BOOLEAN, score DOUBLE, amount DECIMAL(5,2), dt DATE, name STRING, _corrupt_record STRING",
            {},
            "_corrupt_record",
        ),
        (
            "raw_bad STRING, id INT, age INT, active BOOLEAN, score DOUBLE, amount DECIMAL(5,2), dt DATE, name STRING",
            {"columnNameOfCorruptRecord": "raw_bad"},
            "raw_bad",
        ),
        (
            "id INT, age INT, active BOOLEAN, middle_bad STRING, score DOUBLE, amount DECIMAL(5,2), dt DATE, name STRING",
            {"columnNameOfCorruptRecord": "middle_bad"},
            "middle_bad",
        ),
    ]
    for schema, extra_opts, corrupt_col in schemas:
        reader = spark.read.schema(schema).option("sep", ";").option("header", True).option("mode", "PERMISSIVE")
        for k, v in extra_opts.items():
            reader = reader.option(k, v)
        rows = [r.asDict() for r in reader.csv(str(path)).orderBy(col("id").asc_nulls_last()).collect()]

        assert rows[0]["id"] == 1
        assert rows[0]["age"] == 20
        assert rows[0]["active"] is True
        assert rows[0]["score"] == 1.5
        assert rows[0]["amount"] == Decimal("12.34")
        assert rows[0]["dt"] == date(2024, 1, 2)
        assert rows[0]["name"] == "Alice"
        assert rows[0][corrupt_col] is None

        assert rows[1]["id"] == 2
        assert rows[1]["age"] is None
        assert rows[1]["name"] == "Bob"
        assert rows[1][corrupt_col] == "2;bad;true;1.5;12.34;2024-01-02;Bob"

        assert rows[2]["id"] == 3
        assert rows[2]["age"] is None
        assert rows[2]["active"] is False
        assert rows[2]["score"] is None
        assert rows[2]["amount"] is None
        assert rows[2]["dt"] is None
        assert rows[2]["name"] == "Carol"
        assert rows[2][corrupt_col] == "3; 30 ;false;nan;99999.99;not-date;Carol"

        assert rows[3]["id"] == 4
        assert rows[3]["age"] == 40
        assert rows[3]["name"] is None
        assert rows[3][corrupt_col] == "4;40"

        assert rows[4]["id"] == 5
        assert rows[4]["age"] == 50
        assert rows[4]["score"] != rows[4]["score"]  # NaN
        assert rows[4]["amount"] == Decimal("56.78")
        assert rows[4]["dt"] == date(2024, 1, 3)
        assert rows[4]["name"] == "Dave"
        assert rows[4][corrupt_col] == "5;50;true;NaN;56.78;2024-01-03;Dave;extra"

        assert rows[5]["id"] is None
        assert rows[5]["name"] is None
        assert rows[5][corrupt_col] is None


def test_csv_corrupt_record_session_config_and_sql(spark, tmp_path):
    path = tmp_path / "csv_conf_corrupt"
    path.mkdir()
    (path / "part-0.csv").write_text("id,val\n1,10\n2,oops\n", encoding="utf-8")
    (path / "part-1.csv").write_text("id,val\n3,30\n4,bad\n", encoding="utf-8")

    previous = spark.conf.get("spark.sql.columnNameOfCorruptRecord", "_corrupt_record")
    try:
        spark.conf.set("spark.sql.columnNameOfCorruptRecord", "conf_bad")
        rows = (
            spark.read.schema("id INT, val INT, conf_bad STRING")
            .option("header", True)
            .csv(str(path))
            .orderBy("id")
            .collect()
        )
        assert rows == [
            Row(id=1, val=10, conf_bad=None),
            Row(id=2, val=None, conf_bad="2,oops"),
            Row(id=3, val=30, conf_bad=None),
            Row(id=4, val=None, conf_bad="4,bad"),
        ]

        # DataFrame option overrides session config.
        rows = (
            spark.read.schema("id INT, val INT, opt_bad STRING")
            .option("header", True)
            .option("columnNameOfCorruptRecord", "opt_bad")
            .csv(str(path))
            .orderBy("id")
            .collect()
        )
        assert rows == [
            Row(id=1, val=10, opt_bad=None),
            Row(id=2, val=None, opt_bad="2,oops"),
            Row(id=3, val=30, opt_bad=None),
            Row(id=4, val=None, opt_bad="4,bad"),
        ]

        # Empty `columnNameOfCorruptRecord` disables corrupt column capture (field stays a regular data column).
        rows = (
            spark.read.schema("id INT, val INT, conf_bad STRING")
            .option("header", True)
            .option("columnNameOfCorruptRecord", "")
            .csv(str(path))
            .orderBy("id")
            .collect()
        )
        assert rows == [
            Row(id=1, val=10, conf_bad=None),
            Row(id=2, val=None, conf_bad=None),
            Row(id=3, val=30, conf_bad=None),
            Row(id=4, val=None, conf_bad=None),
        ]

        # SQL CREATE TABLE ... USING csv works with configured corrupt column.
        spark.sql("DROP TABLE IF EXISTS test_csv_corrupt_sql_tbl")
        try:
            spark.sql(
                f"""
                CREATE TABLE test_csv_corrupt_sql_tbl (id INT, val INT, sql_bad STRING)
                USING csv
                OPTIONS (header 'true', mode 'PERMISSIVE', columnNameOfCorruptRecord 'sql_bad')
                LOCATION '{escape_sql_identifier(str(path))}'
                """
            )
            sql_rows = spark.sql("SELECT id, val, sql_bad FROM test_csv_corrupt_sql_tbl ORDER BY id").collect()
            assert sql_rows == [
                Row(id=1, val=10, sql_bad=None),
                Row(id=2, val=None, sql_bad="2,oops"),
                Row(id=3, val=30, sql_bad=None),
                Row(id=4, val=None, sql_bad="4,bad"),
            ]
        finally:
            spark.sql("DROP TABLE IF EXISTS test_csv_corrupt_sql_tbl")
    finally:
        spark.conf.set("spark.sql.columnNameOfCorruptRecord", previous)


def test_csv_permissive_typed_without_corrupt_record(spark, tmp_path):
    path = tmp_path / "csv_permissive_no_corrupt.csv"
    path.write_text("id,age,name\n1,bad,Alice\n2,30\n3,40,Bob,extra\n", encoding="utf-8")
    rows = (
        spark.read.schema("id INT, age INT, name STRING").option("header", True).csv(str(path)).orderBy("id").collect()
    )
    assert rows == [
        Row(id=1, age=None, name="Alice"),
        Row(id=2, age=30, name=None),
        Row(id=3, age=40, name="Bob"),
    ]


def test_csv_corrupt_record_projections_and_validations(spark, tmp_path):
    data_dir = tmp_path / "csv_proj"
    data_dir.mkdir()
    (data_dir / "data.csv").write_text("id,a,b\n1,bad_a,10\n2,20\n3,30,40,extra\n", encoding="utf-8")

    df = spark.read.schema("id INT, a INT, b INT, _corrupt_record STRING").option("header", True).csv(str(data_dir))

    # Selecting only the corrupt column or filtering/counting solely on it raises UNSUPPORTED_FEATURE.
    for invalid_df in [
        df.select("_corrupt_record"),
        df.select(lit(1), "_corrupt_record"),
        df.filter("_corrupt_record IS NOT NULL").select("_corrupt_record"),
    ]:
        with pytest.raises(SparkConnectGrpcException, match="QUERY_ONLY_CORRUPT_RECORD_COLUMN"):
            invalid_df.collect()

    with pytest.raises(SparkConnectGrpcException, match="QUERY_ONLY_CORRUPT_RECORD_COLUMN"):
        df.filter("_corrupt_record IS NOT NULL").count()

    # Empty directory also rejects corrupt-only selection at planning time.
    empty_dir = tmp_path / "empty_csv_dir"
    empty_dir.mkdir()
    with pytest.raises(SparkConnectGrpcException, match="QUERY_ONLY_CORRUPT_RECORD_COLUMN"):
        spark.read.schema("id INT, _corrupt_record STRING").csv(str(empty_dir)).select("_corrupt_record").collect()

    # Partitioned directory: partition column + corrupt column alone is still disallowed.
    part_dir = tmp_path / "part_csv"
    (part_dir / "p=1").mkdir(parents=True)
    (part_dir / "p=1" / "data.csv").write_text("id\n1\nbad\n", encoding="utf-8")
    part_df = (
        spark.read.schema("id INT, _corrupt_record STRING, p INT").option("basePath", str(part_dir)).csv(str(part_dir))
    )
    with pytest.raises(SparkConnectGrpcException, match="QUERY_ONLY_CORRUPT_RECORD_COLUMN"):
        part_df.select("p", "_corrupt_record").collect()

    # Non-string corrupt column fails schema validation.
    with pytest.raises(SparkConnectGrpcException, match="INVALID_CORRUPT_RECORD_TYPE"):
        spark.read.schema("id INT, _corrupt_record INT").option("header", True).csv(str(data_dir)).collect()

    # Zero file-column count() succeeds even with a single corrupt column.
    assert df.count() == 3
    assert spark.read.schema("_corrupt_record STRING").option("header", True).csv(str(data_dir)).count() == 3

    # `filter("_corrupt_record IS NOT NULL").select("*")` succeeds when paired with data columns.
    corrupt_rows = df.filter("_corrupt_record IS NOT NULL").select("*").orderBy("id").collect()
    assert corrupt_rows == [
        Row(id=1, a=None, b=10, _corrupt_record="1,bad_a,10"),
        Row(id=2, a=20, b=None, _corrupt_record="2,20"),
        Row(id=3, a=30, b=40, _corrupt_record="3,30,40,extra"),
    ]

    # Partial projection (`id`, `_corrupt_record`) only flags errors in projected columns.
    partial_rows = df.select("id", "_corrupt_record").orderBy("id").collect()
    assert partial_rows == [
        Row(id=1, _corrupt_record=None),
        Row(id=2, _corrupt_record=None),
        Row(id=3, _corrupt_record=None),
    ]

    # Case-sensitive exact corrupt column name matching even with caseSensitive=false.
    prev_cs = spark.conf.get("spark.sql.caseSensitive", "false")
    try:
        spark.conf.set("spark.sql.caseSensitive", "false")
        cs_rows = (
            spark.read.schema("id INT, _CORRUPT_RECORD STRING")
            .option("header", True)
            .csv(str(data_dir))
            .orderBy("id")
            .collect()
        )
        assert cs_rows == [
            Row(id=1, _CORRUPT_RECORD="bad_a"),
            Row(id=2, _CORRUPT_RECORD="20"),
            Row(id=3, _CORRUPT_RECORD="30"),
        ]
    finally:
        spark.conf.set("spark.sql.caseSensitive", prev_cs)


def test_csv_corrupt_record_multiline_null_value_and_modes(spark, tmp_path):
    # multiLine + CRLF + nullValue
    path = tmp_path / "multiline_corrupt.csv"
    path.write_bytes(b'id,note\r\n1,"line1\nline2"\r\nNA,"ok"\r\nbad,"bad\nrow"\r\n')
    rows = (
        spark.read.schema("id INT, note STRING, _corrupt_record STRING")
        .option("header", True)
        .option("multiLine", True)
        .option("nullValue", "NA")
        .csv(str(path))
        .orderBy(col("id").asc_nulls_last(), col("note"))
        .collect()
    )
    assert rows == [
        Row(id=1, note="line1\nline2", _corrupt_record=None),
        Row(id=None, note="bad\nrow", _corrupt_record='bad,"bad\nrow"'),
        Row(id=None, note="ok", _corrupt_record=None),
    ]

    # gzip compressed CSV with corrupt record
    gz_path = tmp_path / "corrupt.csv.gz"
    with gzip.open(gz_path, "wb") as f:
        f.write(b"1;Alice\n2;bad\n")
    gz_rows = (
        spark.read.schema("id INT, score INT, _corrupt_record STRING")
        .option("sep", ";")
        .option("header", False)
        .csv(str(gz_path))
        .orderBy("id")
        .collect()
    )
    assert gz_rows == [
        Row(id=1, score=None, _corrupt_record="1;Alice"),
        Row(id=2, score=None, _corrupt_record="2;bad"),
    ]

    # DROPMALFORMED and FAILFAST with explicit `_corrupt_record` schema
    mode_path = tmp_path / "modes.csv"
    mode_path.write_text("id,val\n1,10\n2,bad\n3,30,extra\n4\n", encoding="utf-8")
    drop_rows = (
        spark.read.schema("id INT, val INT, _corrupt_record STRING")
        .option("header", True)
        .option("mode", "DROPMALFORMED")
        .csv(str(mode_path))
        .collect()
    )
    assert drop_rows == [Row(id=1, val=10, _corrupt_record=None)]

    with pytest.raises(SparkConnectGrpcException):
        (
            spark.read.schema("id INT, val INT, _corrupt_record STRING")
            .option("header", True)
            .option("mode", "FAILFAST")
            .csv(str(mode_path))
            .collect()
        )
