# SPDX-License-Identifier: Apache-2.0

import pyarrow as pa
import pyarrow.parquet as pq


def test_parquet_string_fillna_replaces_nulls(spark, tmp_path):
    path = tmp_path / "strings.parquet"
    pq.write_table(
        pa.table({"id": [1, 2, 3], "s": ["a", None, "c"]}),
        path,
    )
    df = spark.read.parquet(str(path))
    assert sorted(df.fillna({"s": "x"}).collect()) == [
        (1, "a"),
        (2, "x"),
        (3, "c"),
    ]
    assert sorted(df.fillna("y").collect()) == [
        (1, "a"),
        (2, "y"),
        (3, "c"),
    ]
