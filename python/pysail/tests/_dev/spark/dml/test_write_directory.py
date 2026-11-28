# SPDX-License-Identifier: Apache-2.0

import pandas as pd
import pytest
from pandas.testing import assert_frame_equal

from pysail.testing.spark.utils.sql import escape_sql_string_literal


def test_insert_overwrite_directory(spark, tmpdir):
    location = str(tmpdir / "test")

    spark.sql(f"""
        INSERT OVERWRITE DIRECTORY '{escape_sql_string_literal(location)}' USING PARQUET
        SELECT CAST(101 AS LONG) AS id, 'Alice' AS name, 22 AS age
    """)
    actual = spark.read.parquet(location).toPandas()
    expected = pd.DataFrame(
        {"id": [101], "name": ["Alice"], "age": [22]},
    ).astype({"age": "int32"})
    assert_frame_equal(actual, expected)

    spark.sql(f"""
        INSERT OVERWRITE DIRECTORY '{escape_sql_string_literal(location)}' USING JSON
        SELECT CAST(201 AS LONG) AS id, 'Bob' AS name, 32 AS age
    """)
    actual = spark.read.json(location).select("id", "name", "age").toPandas()
    # `INT` and `LONG` are written as JSON numbers and both read as `int64`.
    expected = pd.DataFrame(
        {"id": [201], "name": ["Bob"], "age": [32]},
    )
    assert_frame_equal(actual, expected)


_ROWS = [(1, "a"), (2, "b"), (3, "c")]


@pytest.mark.spark(skip_if_jvm=True, reason="JVM Spark deletes the path before it reads it and loses the data")
@pytest.mark.parametrize("suffix", ["", "/"])
def test_insert_overwrite_directory_reading_itself(spark, tmp_path, suffix):
    path = str(tmp_path / "p")
    spark.createDataFrame(_ROWS, "a INT, b STRING").write.parquet(path)
    target = escape_sql_string_literal(path + suffix)
    spark.sql(f"CREATE TEMP VIEW v AS SELECT * FROM parquet.`{path}`")  # noqa: S608
    try:
        for query in [
            f"INSERT OVERWRITE DIRECTORY '{target}' USING parquet SELECT * FROM parquet.`{path}`",  # noqa: S608
            f"INSERT OVERWRITE DIRECTORY '{target}' USING parquet SELECT * FROM v WHERE a > 1",  # noqa: S608
        ]:
            spark.sql(query)
        assert sorted(spark.read.parquet(path).collect()) == _ROWS[1:]
    finally:
        spark.catalog.dropTempView("v")


@pytest.mark.spark(skip_if_jvm=True, reason="JVM Spark deletes the path before it reads it and loses the data")
@pytest.mark.parametrize("partitioned", [False, True])
@pytest.mark.parametrize("data_format", ["parquet", "json", "csv"])
def test_dataframe_overwrite_of_path_reading_itself(spark, tmp_path, data_format, partitioned):
    path = str(tmp_path / "p")
    schema = "a INT, b STRING"

    def read():
        return spark.read.format(data_format).schema(schema).load(path).select("a", "b")

    def write(df, target=path):
        writer = df.write.mode("overwrite").format(data_format)
        (writer.partitionBy("b") if partitioned else writer).save(target)

    write(spark.createDataFrame(_ROWS, schema))
    write(read())
    assert sorted(read().collect()) == _ROWS
    write(read(), path + "/")
    assert sorted(read().collect()) == _ROWS
    write(read().union(read().where("a > 1")))
    assert sorted(read().collect()) == sorted(_ROWS + _ROWS[1:])
    write(read().where("a > 2"))
    assert sorted(read().collect()) == _ROWS[2:] * 2


def test_dataframe_append_of_path_reading_itself(spark, tmp_path):
    path = str(tmp_path / "p")
    spark.createDataFrame(_ROWS, "a INT, b STRING").write.parquet(path)
    spark.read.parquet(path).write.mode("append").parquet(path)
    assert sorted(spark.read.parquet(path).collect()) == sorted(_ROWS * 2)
