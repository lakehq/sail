# SPDX-License-Identifier: Apache-2.0

import datetime

import pytest

_DEFAULT_PARTITION = "__HIVE_DEFAULT_PARTITION__"


def partition_directories(path):
    """Returns the names of the directories under the path that have data files."""
    return {str(p.parent.relative_to(path)) for p in path.rglob("*.parquet") if not p.name.startswith(("_", "."))}


@pytest.mark.parametrize(
    ("data_type", "values", "directories", "default_value"),
    [
        ("INT", [0, None, 1, None, 0], {"k=0", "k=1"}, 0),
        ("BIGINT", [0, None, -3, None, 0], {"k=0", "k=-3"}, 0),
        ("SMALLINT", [0, None, 7, None, 0], {"k=0", "k=7"}, 0),
        ("BOOLEAN", [False, None, True, None, False], {"k=false", "k=true"}, False),
        (
            "DATE",
            [datetime.date(1970, 1, 1), None, datetime.date(2024, 2, 29), None, datetime.date(1970, 1, 1)],
            {"k=1970-01-01", "k=2024-02-29"},
            datetime.date(1970, 1, 1),
        ),
        ("STRING", ["a", None, "b", None, "a"], {"k=a", "k=b"}, ""),
    ],
)
def test_parquet_null_partition_values(spark, tmp_path, data_type, values, directories, default_value):
    path = tmp_path / "table"
    schema = f"id LONG, k {data_type}"
    rows = list(enumerate(values))
    spark.createDataFrame(rows, schema=schema).repartition(2).write.partitionBy("k").parquet(str(path))
    # The rows without a value are not in the directory of the default value of the type.
    assert partition_directories(path) == directories | {f"k={_DEFAULT_PARTITION}"}

    df = spark.read.schema(schema).parquet(str(path))
    assert df.schema["k"].nullable
    assert sorted((r.id, r.k) for r in df.collect()) == rows

    null_ids = [i for i, v in rows if v is None]
    assert sorted(r.id for r in df.filter("k IS NULL").collect()) == null_ids
    assert sorted(r.id for r in df.filter("k IS NOT NULL").collect()) == [i for i, v in rows if v is not None]
    assert sorted(r.id for r in df.filter(df.k == default_value).collect()) == [
        i for i, v in rows if v == default_value
    ]
    assert sorted(r.id for r in df.filter(df.k.eqNullSafe(None)).collect()) == null_ids

    (counts,) = df.selectExpr("count(k) AS values", "count(*) AS rows").collect()
    assert counts.values == len(rows) - len(null_ids)
    assert counts.rows == len(rows)
    groups = {r.k: r["count"] for r in df.groupBy("k").count().collect()}
    assert groups == {v: values.count(v) for v in values}


def test_parquet_null_partition_values_without_schema(spark, tmp_path):
    path = tmp_path / "table"
    rows = [(0, 0), (1, None), (2, 1), (3, None)]
    spark.createDataFrame(rows, schema="id LONG, k INT").write.partitionBy("k").parquet(str(path))

    df = spark.read.parquet(str(path))
    assert df.schema["k"].nullable
    # The type of the partition column depends on the type inference of the reader.
    actual = sorted((r.id, None if r.k is None else str(r.k)) for r in df.collect())
    assert actual == [(0, "0"), (1, None), (2, "1"), (3, None)]
    assert sorted(r.id for r in df.filter("k IS NULL").collect()) == [1, 3]
    assert sorted(r.id for r in df.filter("k IS NOT NULL").collect()) == [0, 2]


def test_parquet_null_partition_values_of_several_columns(spark, tmp_path):
    path = tmp_path / "table"
    schema = "id LONG, a INT, b STRING"
    rows = [(0, 1, "x"), (1, None, "x"), (2, 1, None), (3, None, None), (4, 0, "y"), (5, None, "x")]
    spark.createDataFrame(rows, schema=schema).write.partitionBy("a", "b").parquet(str(path))
    assert partition_directories(path) == {
        "a=1/b=x",
        f"a={_DEFAULT_PARTITION}/b=x",
        f"a=1/b={_DEFAULT_PARTITION}",
        f"a={_DEFAULT_PARTITION}/b={_DEFAULT_PARTITION}",
        "a=0/b=y",
    }

    df = spark.read.schema(schema).parquet(str(path))
    assert sorted(((r.id, r.a, r.b) for r in df.collect()), key=lambda r: r[0]) == rows
    assert sorted(r.id for r in df.filter("a IS NULL AND b = 'x'").collect()) == [1, 5]
    assert sorted(r.id for r in df.filter("a = 1 AND b IS NULL").collect()) == [2]
    assert sorted(r.id for r in df.filter("a = 0").collect()) == [4]
    assert sorted(r.id for r in df.filter("a IS NULL AND b IS NULL").collect()) == [3]
