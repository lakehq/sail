# SPDX-License-Identifier: Apache-2.0

import pyarrow as pa
import pyarrow.parquet as pq
import pyspark.sql.functions as F  # noqa: N812
import pytest


def test_parquet_view_types_hash_concat_try_subtract_and_sketches(spark, tmp_path):
    path = tmp_path / "view_types.parquet"
    pq.write_table(
        pa.table(
            {
                "s": ["2024-01-02", "2024-01-05"],
                "b1": [b"\xff\x01", b"abc"],
                "b2": [b"\xfe\x02", b"def"],
            }
        ),
        path,
    )
    df = spark.read.parquet(str(path))

    # Murmur3Hash on Utf8View and BinaryView
    hashed = df.selectExpr("hash(s) AS hs", "hash(b1) AS hb").collect()
    assert len(hashed) == 2
    assert all(row.hs is not None and row.hb is not None for row in hashed)

    # SparkConcat on BinaryView must preserve BinaryType and raw non-UTF-8 bytes
    concat_df = df.selectExpr("concat(b1, b2) AS c")
    assert concat_df.schema.fields[0].dataType.simpleString() == "binary"
    assert sorted(bytes(row.c) for row in concat_df.collect()) == [b"abcdef", b"\xff\x01\xfe\x02"]

    # try_subtract(DATE, Int32) from Parquet Utf8View input
    dates = sorted(str(row.d) for row in df.selectExpr("try_subtract(CAST(s AS DATE), 1) AS d").collect())
    assert dates == ["2024-01-01", "2024-01-04"]

    # Mixed BinaryView and Binary unpivot
    unpivoted = df.select("b1").withColumn("p", F.lit(b"x")).unpivot([], ["b1", "p"], "variable", "value").collect()
    assert len(unpivoted) == 4

    # Sketch aggregates on BinaryView and persisted BinaryView sketch round-trip
    assert df.selectExpr("count_min_sketch(b1, 0.01d, 0.99d, 1)").collect()[0][0] is not None
    hll_path = str(tmp_path / "hll_sketches")
    df.selectExpr("hll_sketch_agg(b1) AS sk").write.parquet(hll_path)
    assert spark.read.parquet(hll_path).selectExpr("hll_sketch_estimate(sk)").collect()[0][0] == 2

    theta_path = str(tmp_path / "theta_sketches")
    df.selectExpr("theta_sketch_agg(b1) AS sk").write.parquet(theta_path)
    assert spark.read.parquet(theta_path).selectExpr("theta_sketch_estimate(sk)").collect()[0][0] == 2

    # Single-arg concat on BinaryView must not mismatch simplify vs return_type
    assert sorted(bytes(row[0]) for row in df.selectExpr("concat(b1)").collect()) == [b"abc", b"\xff\x01"]

    # split, str_to_map, regexp_extract, regexp_extract_all, unhex, to_binary, conv on Utf8View
    str_path = tmp_path / "strings_extra.parquet"
    pq.write_table(
        pa.table(
            {
                "kv": ["a:1,b:2"],
                "hex": ["4869"],
                "num": ["255"],
            }
        ),
        str_path,
    )
    sdf = spark.read.parquet(str(str_path))
    assert sdf.selectExpr("split(kv, ',')").collect()[0][0] == ["a:1", "b:2"]
    assert sdf.selectExpr("str_to_map(kv, ',', ':')").collect()[0][0] == {"a": "1", "b": "2"}
    assert sdf.selectExpr("regexp_extract(kv, '([0-9]+)', 1)").collect()[0][0] == "1"
    assert sdf.selectExpr("regexp_extract_all(kv, '([0-9]+)', 1)").collect()[0][0] == ["1", "2"]
    assert bytes(sdf.selectExpr("unhex(hex)").collect()[0][0]) == b"Hi"
    assert bytes(sdf.selectExpr("to_binary(hex, 'hex')").collect()[0][0]) == b"Hi"
    assert sdf.selectExpr("conv(num, 10, 16)").collect()[0][0] == "FF"

    # from_csv and write.text on Utf8View
    csv_path = tmp_path / "csv_lines.parquet"
    pq.write_table(pa.table({"line": ["1,foo", "2,bar"]}), csv_path)
    cdf = spark.read.parquet(str(csv_path))
    parsed = sorted(tuple(r[0]) for r in cdf.selectExpr("from_csv(line, 'a INT, b STRING')").collect())
    assert parsed == [(1, "foo"), (2, "bar")]
    txt_out = str(tmp_path / "text_out")
    cdf.select("line").write.text(txt_out)
    assert sorted(r[0] for r in spark.read.text(txt_out).collect()) == ["1,foo", "2,bar"]


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Tests Sail's implicit Utf8View-to-date subtraction via try_subtract(Utf8View, Int32)",
)
def test_parquet_view_types_try_subtract_utf8view_date_coercion(spark, tmp_path):
    path = tmp_path / "view_types_try_subtract.parquet"
    pq.write_table(pa.table({"s": ["2024-01-02", "2024-01-05"]}), path)
    df = spark.read.parquet(str(path))
    dates = sorted(str(row.d) for row in df.selectExpr("try_subtract(s, 1) AS d").collect())
    assert dates == ["2024-01-01", "2024-01-04"]
