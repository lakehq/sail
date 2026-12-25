# SPDX-License-Identifier: Apache-2.0

import pyarrow as pa
import pyarrow.parquet as pq
import pytest


@pytest.mark.parametrize(
    ("expression", "expected"),
    [
        (
            "json_object_keys(value) AS keys",
            [(0, ["a", "b"]), (1, []), (2, None), (3, None)],
        ),
        (
            "json_tuple(value, 'a', 'b') AS (a, b)",
            [(0, "1", "text"), (1, None, None), (2, None, None), (3, None, None)],
        ),
    ],
    ids=["json_object_keys", "json_tuple"],
)
def test_json_functions(spark, expression, expected):
    df = spark.createDataFrame(
        [(0, '{"a":1,"b":"text"}'), (1, "{}"), (2, "invalid"), (3, None)],
        "id INT, value STRING",
    ).repartition(2)
    rows = df.selectExpr("id", expression).orderBy("id").collect()
    assert [tuple(row) for row in rows] == expected


@pytest.mark.parametrize(
    ("expression", "expected"),
    [
        ("to_json(m)", '{"k":1,"b":2,"k":3}'),
        pytest.param(
            "to_json(m, map('sortKeys', 'true'))",
            '{"b":2,"k":1,"k":3}',
            marks=pytest.mark.spark(version=">=4.2", reason="Uses the sortKeys option"),
        ),
    ],
    ids=["default", "sort_keys"],
)
def test_to_json_writes_every_entry_of_a_parquet_map_with_repeated_keys(spark, tmp_path, expression, expected):
    # Spark SQL cannot build a map with a repeated key, but a Parquet file can hold one.
    path = str(tmp_path / "map.parquet")
    data = pa.array([[("k", 1), ("b", 2), ("k", 3)]], type=pa.map_(pa.string(), pa.int32()))
    pq.write_table(pa.table({"m": data}), path)
    rows = spark.read.parquet(path).selectExpr(expression).collect()
    assert [row[0] for row in rows] == [expected]
