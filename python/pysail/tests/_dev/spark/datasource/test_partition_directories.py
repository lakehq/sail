# SPDX-License-Identifier: Apache-2.0

import datetime
from decimal import Decimal

import pytest

from pysail.testing.spark.utils.common import is_jvm_spark

_DEFAULT_PARTITION = "__HIVE_DEFAULT_PARTITION__"
_FORMATS = ["parquet", "csv", "json"]


def partition_directories(path):
    """Returns the names of the directories under the path that have data files."""
    files = (p for p in path.rglob("*") if p.is_file() and not p.name.startswith(("_", ".")))
    return {str(p.parent.relative_to(path)) for p in files}


@pytest.mark.skipif(is_jvm_spark(), reason="Sail writes other names than Spark for some values")
@pytest.mark.parametrize(
    ("data_type", "values", "names"),
    [
        ("TINYINT", [0, -3, None, 0], ["0", "-3"]),
        ("SMALLINT", [0, -3, None, 0], ["0", "-3"]),
        ("INT", [0, 2147483647, None, 0], ["0", "2147483647"]),
        ("BIGINT", [0, -9223372036854775808, None, 0], ["0", "-9223372036854775808"]),
        ("FLOAT", [1.0, 1.5, None, -0.5, 1.0], ["1", "1.5", "-0.5"]),
        ("DOUBLE", [1.0, 1e-05, None, 1e20, 1.0], ["1", "0.00001", "100000000000000000000"]),
        ("DECIMAL(10, 2)", [Decimal("1.50"), Decimal("-0.05"), None, Decimal("1.50")], ["1.50", "-0.05"]),
        ("BOOLEAN", [True, False, None, True], ["true", "false"]),
        (
            "DATE",
            [datetime.date(2024, 2, 29), datetime.date(1969, 12, 31), None, datetime.date(2024, 2, 29)],
            ["2024-02-29", "1969-12-31"],
        ),
        (
            "TIMESTAMP_NTZ",
            [datetime.datetime(2024, 1, 2, 3, 4, 5), datetime.datetime(2024, 1, 2, 3, 4, 5, 500000), None],  # noqa: DTZ001
            ["2024-01-02T03:04:05", "2024-01-02T03:04:05.500"],
        ),
        (
            "STRING",
            ["a", "", None, "a:b", "a b", "a/b", "a=b", "é", "50%", "it's", "x<y>", "日本", "a"],
            ["a", "a:b", "a b", "a%2Fb", "a=b", "%C3%A9", "50%25", "it's", "x%3Cy%3E", "%E6%97%A5%E6%9C%AC"],
        ),
        ("BINARY", [bytearray(b"a b"), bytearray(b"a:b"), None, bytearray(b"a b")], ["a b", "a:b"]),
    ],
)
def test_partition_directory_names(spark, tmp_path, data_type, values, names):
    schema = f"id LONG, k {data_type}"
    rows = list(enumerate(values))
    df = spark.createDataFrame(rows, schema=schema)
    # The rows without a value or with an empty string are in the default partition.
    expected = {f"k={name}" for name in [*names, _DEFAULT_PARTITION]}
    expected_rows = [(i, None if data_type == "STRING" and v == "" else v) for i, v in rows]
    # Every format names the directory of a value in the same way.
    for file_format in _FORMATS:
        path = tmp_path / file_format
        df.repartition(2).write.partitionBy("k").format(file_format).save(str(path))
        assert partition_directories(path) == expected, file_format

        actual = spark.read.schema(schema).format(file_format).load(str(path))
        assert sorted(((r.id, r.k) for r in actual.collect()), key=lambda r: r[0]) == expected_rows, file_format
        null_ids = [i for i, v in expected_rows if v is None]
        assert sorted(r.id for r in actual.filter("k IS NULL").collect()) == null_ids, file_format


@pytest.mark.parametrize("file_format", _FORMATS)
def test_partition_directory_of_the_default_partition_name(spark, tmp_path, file_format):
    # The name of the default partition as a value has the directory of the rows without a value.
    path = tmp_path / "table"
    schema = "id LONG, k STRING"
    rows = [(0, "a"), (1, _DEFAULT_PARTITION), (2, None)]
    spark.createDataFrame(rows, schema=schema).coalesce(1).write.partitionBy("k").format(file_format).save(str(path))
    assert partition_directories(path) == {"k=a", f"k={_DEFAULT_PARTITION}"}

    df = spark.read.schema(schema).format(file_format).load(str(path))
    assert sorted((r.id, r.k) for r in df.collect()) == [(0, "a"), (1, None), (2, None)]


@pytest.mark.parametrize("file_format", _FORMATS)
def test_partition_directories_of_several_columns(spark, tmp_path, file_format):
    path = tmp_path / "table"
    schema = "id LONG, a INT, b STRING"
    rows = [(0, 1, "x"), (1, None, "x"), (2, 1, None), (3, None, None), (4, 0, "y"), (5, None, "x")]
    spark.createDataFrame(rows, schema=schema).write.partitionBy("a", "b").format(file_format).save(str(path))
    assert partition_directories(path) == {
        "a=1/b=x",
        f"a={_DEFAULT_PARTITION}/b=x",
        f"a=1/b={_DEFAULT_PARTITION}",
        f"a={_DEFAULT_PARTITION}/b={_DEFAULT_PARTITION}",
        "a=0/b=y",
    }

    df = spark.read.schema(schema).format(file_format).load(str(path))
    assert sorted(((r.id, r.a, r.b) for r in df.collect()), key=lambda r: r[0]) == rows
