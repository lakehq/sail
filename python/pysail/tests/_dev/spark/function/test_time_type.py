# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import datetime
import itertools
from decimal import Decimal

import pyarrow as pa
import pyarrow.ipc as pa_ipc
import pyarrow.parquet as pq
import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import Row
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql import types as T  # noqa: N812

from pysail.testing.spark.session import spark_connect_server, spark_session_factory

pytestmark = pytest.mark.spark(version=">=4.1", reason="TimeType requires PySpark 4.1+")


@pytest.fixture(autouse=True)
def enable_time_type(spark):
    try:
        prev = spark.conf.get("spark.sql.timeType.enabled")
    except Exception:  # noqa: BLE001
        prev = None
    spark.conf.set("spark.sql.timeType.enabled", "true")
    yield
    if prev is None:
        spark.conf.unset("spark.sql.timeType.enabled")
    else:
        spark.conf.set("spark.sql.timeType.enabled", prev)


def test_ddl_parse_time_precisions(spark):  # noqa: ARG001
    assert T._parse_datatype_string("time") == T.TimeType(6)  # noqa: SLF001
    assert T._parse_datatype_string("time without time zone") == T.TimeType(6)  # noqa: SLF001
    for p in range(10):
        assert T._parse_datatype_string(f"time({p})") == T.TimeType(p)  # noqa: SLF001
        assert T._parse_datatype_string(f"TIME({p}) WITHOUT TIME ZONE") == T.TimeType(p)  # noqa: SLF001

    nested = T._parse_datatype_string(  # noqa: SLF001
        "struct<t0: time(0), t4: time(4), arr: array<time(7)>, mp: map<time(2), time(9)>>"
    )
    assert nested == T.StructType(
        [
            T.StructField("t0", T.TimeType(0), True),
            T.StructField("t4", T.TimeType(4), True),
            T.StructField("arr", T.ArrayType(T.TimeType(7), True), True),
            T.StructField("mp", T.MapType(T.TimeType(2), T.TimeType(9), True), True),
        ]
    )

    with pytest.raises(Exception, match="UNSUPPORTED_TIME_PRECISION"):
        T._parse_datatype_string("time(10)")  # noqa: SLF001


def test_create_dataframe_pyarrow_time64_us_and_ns_default_precision(spark):
    # Regression test: un-schematized pa.time64("us") and pa.time64("ns") tables
    # infer TimeType(6) rather than TimeType(9).
    us_ticks = 12 * 3_600_000_000 + 34 * 60_000_000 + 56 * 1_000_000 + 987_654
    df_us = spark.createDataFrame(pa.table({"t": pa.array([us_ticks, None], type=pa.time64("us"))}))
    assert df_us.schema == T.StructType([T.StructField("t", T.TimeType(6), True)])
    rows_us = df_us.selectExpr("typeof(t) AS ty", "CAST(t AS STRING) AS s").collect()
    assert [(r.ty, r.s) for r in rows_us] == [("time(6)", "12:34:56.987654"), ("time(6)", None)]

    ns_ticks = us_ticks * 1_000
    df_ns_default = spark.createDataFrame(pa.table({"t": pa.array([ns_ticks], type=pa.time64("ns"))}))
    assert df_ns_default.schema == T.StructType([T.StructField("t", T.TimeType(6), True)])
    assert df_ns_default.selectExpr("typeof(t)").collect()[0][0] == "time(6)"

    # Explicit TimeType(6) schema with pa.time32("s") and pa.time32("ms") also works on PySpark Connect.
    s_ticks = 12 * 3_600 + 34 * 60 + 56
    schema_t6 = T.StructType([T.StructField("t", T.TimeType(6), True)])
    df_s6 = spark.createDataFrame(pa.table({"t": pa.array([s_ticks, None], type=pa.time32("s"))}), schema=schema_t6)
    assert df_s6.schema == schema_t6
    assert [r.s for r in df_s6.selectExpr("CAST(t AS STRING) AS s").collect()] == ["12:34:56", None]

    df_ms6 = spark.createDataFrame(
        pa.table({"t": pa.array([s_ticks * 1_000 + 987], type=pa.time32("ms"))}),
        schema=schema_t6,
    )
    assert df_ms6.schema == schema_t6
    assert df_ms6.selectExpr("CAST(t AS STRING)").collect()[0][0] == "12:34:56.987"


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="SPARK-62223: JVM Spark 4.3.0 Connect LocalRelation rejects non-6 TimeType(p) schemas",
)
def test_create_dataframe_pyarrow_explicit_time_precisions_truncation(spark):
    # Explicit TimeType(0..9) schemas with pa.time64("ns") truncate sub-precision digits toward zero.
    full_ns = 12 * 3_600_000_000_000 + 34 * 60_000_000_000 + 56 * 1_000_000_000 + 987_654_321
    expected_strings = [
        "12:34:56",
        "12:34:56.9",
        "12:34:56.98",
        "12:34:56.987",
        "12:34:56.9876",
        "12:34:56.98765",
        "12:34:56.987654",
        "12:34:56.9876543",
        "12:34:56.98765432",
        "12:34:56.987654321",
    ]
    expected_ns = [
        (12 * 3_600 + 34 * 60 + 56) * 1_000_000_000 + (987_654_321 // (10 ** (9 - p))) * (10 ** (9 - p))
        for p in range(10)
    ]
    src_table = pa.table({"t": pa.array([full_ns, None], type=pa.time64("ns"))})
    for p in range(10):
        schema = T.StructType([T.StructField("t", T.TimeType(p), True)])
        df_p = spark.createDataFrame(src_table, schema=schema)
        assert df_p.schema == schema
        arrow_out = df_p.toArrow()
        assert arrow_out.column("t").cast(pa.int64()).to_pylist() == [expected_ns[p], None]
        str_rows = df_p.selectExpr("typeof(t) AS ty", "CAST(t AS STRING) AS s").collect()
        assert [(r.ty, r.s) for r in str_rows] == [(f"time({p})", expected_strings[p]), (f"time({p})", None)]

    # Explicit TimeType(0..3) schemas with pa.time32("s") and pa.time32("ms")
    s_ticks = 12 * 3_600 + 34 * 60 + 56
    df_s = spark.createDataFrame(
        pa.table({"t": pa.array([s_ticks, None], type=pa.time32("s"))}),
        schema=T.StructType([T.StructField("t", T.TimeType(0), True)]),
    )
    assert df_s.schema == T.StructType([T.StructField("t", T.TimeType(0), True)])
    assert [(r.ty, r.s) for r in df_s.selectExpr("typeof(t) AS ty", "CAST(t AS STRING) AS s").collect()] == [
        ("time(0)", "12:34:56"),
        ("time(0)", None),
    ]

    ms_ticks = s_ticks * 1_000 + 987
    for p, expected_str in [(0, "12:34:56"), (1, "12:34:56.9"), (2, "12:34:56.98"), (3, "12:34:56.987")]:
        schema = T.StructType([T.StructField("t", T.TimeType(p), True)])
        df_ms = spark.createDataFrame(
            pa.table({"t": pa.array([ms_ticks], type=pa.time32("ms"))}),
            schema=schema,
        )
        assert df_ms.schema == schema
        row = df_ms.selectExpr("typeof(t) AS ty", "CAST(t AS STRING) AS s").collect()[0]
        assert (row.ty, row.s) == (f"time({p})", expected_str)


def test_create_dataframe_python_time_default_precision(spark):
    val = datetime.time(12, 34, 56, 987654)
    schema = T.StructType([T.StructField("t", T.TimeType(6), True)])
    df = spark.createDataFrame([(val,), (None,)], schema=schema)
    assert df.schema == schema
    assert [r.t for r in df.collect()] == [val, None]


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="SPARK-62223: JVM Spark 4.3.0 Connect rejects Python rows for TimeType(0..5)",
)
def test_create_dataframe_python_time_all_precisions_and_nested(spark):
    val = datetime.time(12, 34, 56, 987654)
    expected_us = [0, 900_000, 980_000, 987_000, 987_600, 987_650, 987_654]
    for p in range(7):
        schema = T.StructType([T.StructField("t", T.TimeType(p), True)])
        df = spark.createDataFrame([(val,), (None,)], schema=schema)
        assert df.schema == schema
        assert [r.t for r in df.collect()] == [datetime.time(12, 34, 56, expected_us[p]), None]

    nested_schema = T.StructType(
        [
            T.StructField("s", T.StructType([T.StructField("t2", T.TimeType(2), True)]), True),
            T.StructField("a", T.ArrayType(T.TimeType(1), True), True),
            T.StructField("m", T.MapType(T.StringType(), T.TimeType(3), True), True),
        ]
    )
    nested_df = spark.createDataFrame(
        [({"t2": val}, [val, None], {"k": val})],
        schema=nested_schema,
    )
    assert nested_df.schema == nested_schema
    row = nested_df.collect()[0]
    assert row.s.t2 == datetime.time(12, 34, 56, 980_000)
    assert row.a == [datetime.time(12, 34, 56, 900_000), None]
    assert row.m == {"k": datetime.time(12, 34, 56, 987_000)}


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail raw Arrow Time32, Dictionary, and RunEndEncoded TIME(p) handling",
)
def test_arrow_time32_and_encoded_time_coverage(spark, tmp_path):
    from pyspark.sql.connect.dataframe import DataFrame
    from pyspark.sql.connect.plan import LocalRelation

    s_ticks = 12 * 3_600 + 34 * 60 + 56
    ms_ticks = s_ticks * 1_000 + 987

    # Direct Spark Connect LocalRelation with raw pa.time32("s") and pa.time32("ms") IPC batches
    raw_t32 = pa.table(
        {
            "ts": pa.array([s_ticks, None], type=pa.time32("s")),
            "tms": pa.array([ms_ticks, None], type=pa.time32("ms")),
        }
    )
    df_raw = DataFrame(LocalRelation(raw_t32), spark)
    assert df_raw.schema == T.StructType(
        [
            T.StructField("ts", T.TimeType(0), True),
            T.StructField("tms", T.TimeType(3), True),
        ]
    )
    rows = df_raw.selectExpr(
        "typeof(ts) AS ty_s",
        "CAST(ts AS STRING) AS str_s",
        "typeof(tms) AS ty_ms",
        "CAST(tms AS STRING) AS str_ms",
        "CAST(CAST(tms AS TIME(1)) AS STRING) AS trunc_ms",
    ).collect()
    assert [(r.ty_s, r.str_s, r.ty_ms, r.str_ms, r.trunc_ms) for r in rows] == [
        ("time(0)", "12:34:56", "time(3)", "12:34:56.987", "12:34:56.9"),
        ("time(0)", None, "time(3)", None, None),
    ]

    # External Parquet with physical TIME(MILLIS) -> TimeType(3)
    ms_parquet = tmp_path / "time32_ms.parquet"
    pq.write_table(pa.table({"t_ms": pa.array([ms_ticks], type=pa.time32("ms"))}), ms_parquet)
    df_ms_pq = spark.read.parquet(str(ms_parquet))
    assert df_ms_pq.schema == T.StructType([T.StructField("t_ms", T.TimeType(3), True)])
    assert df_ms_pq.selectExpr("CAST(t_ms AS STRING)").collect()[0][0] == "12:34:56.987"

    # Arrow IPC file with Dictionary and RunEndEncoded TIME(p) columns
    us_val = s_ticks * 1_000_000 + 980_000
    ns_val = (s_ticks * 1_000_000 + 987_654) * 1_000 + 320
    dict_col = pa.DictionaryArray.from_arrays(
        pa.array([0, None, 0], type=pa.int32()),
        pa.array([us_val], type=pa.time64("us")),
    )
    ree_col = pa.RunEndEncodedArray.from_arrays(
        pa.array([2, 3], type=pa.int32()),
        pa.array([ns_val, None], type=pa.time64("ns")),
    )
    ipc_schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False),
            pa.field("d_t2", dict_col.type, metadata={b"SPARK::time::precision": b"2"}),
            pa.field("r_t8", ree_col.type, metadata={b"SPARK::time::precision": b"8"}),
        ]
    )
    ipc_path = tmp_path / "encoded_time.arrow"
    enc_batch = pa.record_batch([pa.array([1, 2, 3], type=pa.int32()), dict_col, ree_col], schema=ipc_schema)
    with pa_ipc.new_file(ipc_path, ipc_schema) as writer:
        writer.write_batch(enc_batch)

    expected_enc_schema = T.StructType(
        [
            T.StructField("id", T.IntegerType(), True),
            T.StructField("d_t2", T.TimeType(2), True),
            T.StructField("r_t8", T.TimeType(8), True),
        ]
    )
    df_enc = spark.read.format("arrow").load(str(ipc_path))
    assert df_enc.schema == expected_enc_schema

    df_enc_local = DataFrame(LocalRelation(pa.Table.from_batches([enc_batch])), spark)
    assert df_enc_local.schema == T.StructType(
        [
            T.StructField("id", T.IntegerType(), False),
            T.StructField("d_t2", T.TimeType(2), True),
            T.StructField("r_t8", T.TimeType(8), True),
        ]
    )

    enc_arrow = (
        df_enc.selectExpr("id", "CAST(d_t2 AS TIME(2)) AS d_t2", "CAST(r_t8 AS TIME(8)) AS r_t8")
        .orderBy("id")
        .toArrow()
    )
    assert enc_arrow.column("d_t2").cast(pa.int64()).to_pylist() == [us_val * 1_000, None, us_val * 1_000]
    assert enc_arrow.column("r_t8").cast(pa.int64()).to_pylist() == [ns_val, ns_val, None]

    enc_rows = (
        df_enc.selectExpr(
            "id",
            "typeof(d_t2) AS d_ty",
            "CAST(CAST(d_t2 AS TIME(1)) AS STRING) AS d1",
            "CAST(CAST(r_t8 AS TIME(7)) AS STRING) AS r7",
        )
        .orderBy("id")
        .collect()
    )
    assert [(r.id, r.d_ty, r.d1, r.r7) for r in enc_rows] == [
        (1, "dictionary<int,time(2)>", "12:34:56.9", "12:34:56.9876543"),
        (2, "dictionary<int,time(2)>", None, "12:34:56.9876543"),
        (3, "dictionary<int,time(2)>", "12:34:56.9", None),
    ]


def test_parquet_read_write_roundtrip_all_precisions(spark, tmp_path):
    parquet_dir = tmp_path / "all_time_precisions.parquet"
    select_exprs = [f"CAST(TIME '12:34:56.987654321' AS TIME({p})) AS t{p}" for p in range(10)]
    select_exprs.append(
        "named_struct("
        "'t1', CAST(TIME '12:34:56.987654321' AS TIME(1)), "
        "'arr', array(CAST(TIME '12:34:56.987654321' AS TIME(4))), "
        "'mp', map('k', CAST(TIME '12:34:56.987654321' AS TIME(8)))"
        ") AS nested"
    )
    df_in = spark.sql(f"SELECT {', '.join(select_exprs)}")
    df_in.write.parquet(str(parquet_dir))

    df_out = spark.read.parquet(str(parquet_dir))
    expected_fields = [T.StructField(f"t{p}", T.TimeType(p), True) for p in range(10)]
    expected_fields.append(
        T.StructField(
            "nested",
            T.StructType(
                [
                    T.StructField("t1", T.TimeType(1), True),
                    T.StructField("arr", T.ArrayType(T.TimeType(4), True), True),
                    T.StructField("mp", T.MapType(T.StringType(), T.TimeType(8), True), True),
                ]
            ),
            True,
        )
    )
    assert df_out.schema == T.StructType(expected_fields)

    arrow_out = df_out.toArrow()
    base_ns = (12 * 3_600 + 34 * 60 + 56) * 1_000_000_000
    for p in range(10):
        scale = 10 ** (9 - p)
        expected_ns = base_ns + (987_654_321 // scale) * scale
        assert arrow_out.column(f"t{p}").cast(pa.int64()).to_pylist() == [expected_ns]

    nested_vals = df_out.selectExpr(
        "CAST(nested.t1 AS STRING) AS t1",
        "CAST(nested.arr[0] AS STRING) AS a0",
        "CAST(nested.mp['k'] AS STRING) AS mk",
    ).collect()[0]
    assert (nested_vals.t1, nested_vals.a0, nested_vals.mk) == (
        "12:34:56.9",
        "12:34:56.9876",
        "12:34:56.98765432",
    )


def test_external_pyarrow_parquet_time64_inference_and_explicit_schema(spark, tmp_path):
    # External Parquet written directly by PyArrow without Spark's row metadata:
    # TIME(MICROS) -> time(6), TIME(NANOS) -> time(9).
    ext_path = tmp_path / "external_time64.parquet"
    s_ticks = 12 * 3_600 + 34 * 60 + 56
    ext_table = pa.table(
        {
            "t_us": pa.array([s_ticks * 1_000_000 + 987_654], type=pa.time64("us")),
            "t_ns": pa.array([s_ticks * 1_000_000_000 + 987_654_321], type=pa.time64("ns")),
        }
    )
    pq.write_table(ext_table, ext_path)

    df_inferred = spark.read.parquet(str(ext_path))
    assert df_inferred.schema == T.StructType(
        [
            T.StructField("t_us", T.TimeType(6), True),
            T.StructField("t_ns", T.TimeType(9), True),
        ]
    )
    row = df_inferred.selectExpr(
        "CAST(t_us AS STRING) AS s_us",
        "CAST(t_ns AS STRING) AS s_ns",
    ).collect()[0]
    assert (row.s_us, row.s_ns) == ("12:34:56.987654", "12:34:56.987654321")

    # Explicit read schema TIME(p) truncates stored ticks (both 1-row stats-constant
    # files and multi-row files, including filter pushdown).
    df_narrow_1 = spark.read.schema("t_us TIME(2), t_ns TIME(7)").parquet(str(ext_path))
    assert df_narrow_1.schema == T.StructType(
        [
            T.StructField("t_us", T.TimeType(2), True),
            T.StructField("t_ns", T.TimeType(7), True),
        ]
    )
    row_narrow = df_narrow_1.selectExpr("CAST(t_us AS STRING) AS u", "CAST(t_ns AS STRING) AS n").collect()[0]
    assert (row_narrow.u, row_narrow.n) == ("12:34:56.98", "12:34:56.9876543")
    assert df_narrow_1.where("t_us = TIME '12:34:56.98'").count() == 1

    multi_path = tmp_path / "external_time64_multi.parquet"
    s2_ticks = 1 * 3_600 + 2 * 60 + 3
    pq.write_table(
        pa.table(
            {
                "t_us": pa.array(
                    [s_ticks * 1_000_000 + 987_654, s2_ticks * 1_000_000 + 456_789],
                    type=pa.time64("us"),
                )
            }
        ),
        multi_path,
    )
    df_narrow_multi = spark.read.schema("t_us TIME(2)").parquet(str(multi_path))
    assert [r[0] for r in df_narrow_multi.selectExpr("CAST(t_us AS STRING) AS s").orderBy("s").collect()] == [
        "01:02:03.45",
        "12:34:56.98",
    ]
    assert df_narrow_multi.where("t_us = TIME '12:34:56.98'").count() == 1

    # Nested struct sub-field projection (`df.select("s.tu")` and `df.where("s.tu = ...")`)
    # must truncate sub-precision digits identically to `df.select("s")`.
    nested_ext_path = tmp_path / "external_nested_time64.parquet"
    nested_struct = pa.StructArray.from_arrays(
        [
            pa.array([s_ticks * 1_000_000 + 987_654, s2_ticks * 1_000_000 + 456_789], type=pa.time64("us")),
            pa.array(
                [s_ticks * 1_000_000_000 + 987_654_321, s2_ticks * 1_000_000_000 + 456_789_123],
                type=pa.time64("ns"),
            ),
        ],
        names=["tu", "tn"],
    )
    pq.write_table(pa.table({"id": pa.array([1, 2], type=pa.int32()), "s": nested_struct}), nested_ext_path)
    df_nested_narrow = spark.read.schema("id INT, s STRUCT<tu: TIME(2), tn: TIME(7)>").parquet(str(nested_ext_path))
    proj_sub = [
        (r.id, r.u, r.n)
        for r in df_nested_narrow.selectExpr("id", "CAST(s.tu AS STRING) AS u", "CAST(s.tn AS STRING) AS n")
        .orderBy("id")
        .collect()
    ]
    proj_whole = [
        (r.id, r.u, r.n)
        for r in df_nested_narrow.select("id", "s")
        .selectExpr("id", "CAST(s.tu AS STRING) AS u", "CAST(s.tn AS STRING) AS n")
        .orderBy("id")
        .collect()
    ]
    assert proj_sub == [(1, "12:34:56.98", "12:34:56.9876543"), (2, "01:02:03.45", "01:02:03.4567891")]
    assert proj_sub == proj_whole
    assert df_nested_narrow.where("s.tu = TIME '12:34:56.98'").count() == 1
    assert df_nested_narrow.where("s.tn = TIME '01:02:03.4567891'").count() == 1


def test_hive_partition_time_precision_truncation(spark, tmp_path):
    base_dir = tmp_path / "hive_time_part"
    part_dir = base_dir / "pt2=12%3A34%3A56.987654" / "pt7=12%3A34%3A56.987654321"
    part_dir.mkdir(parents=True)
    pq.write_table(pa.table({"id": pa.array([1], type=pa.int32())}), part_dir / "part-0.parquet")

    df = spark.read.schema("id INT, pt2 TIME(2), pt7 TIME(7)").parquet(str(base_dir))
    assert df.schema == T.StructType(
        [
            T.StructField("id", T.IntegerType(), True),
            T.StructField("pt2", T.TimeType(2), True),
            T.StructField("pt7", T.TimeType(7), True),
        ]
    )
    row = df.selectExpr(
        "id",
        "typeof(pt2) AS ty2",
        "CAST(pt2 AS STRING) AS s2",
        "typeof(pt7) AS ty7",
        "CAST(pt7 AS STRING) AS s7",
    ).collect()[0]
    assert (row.id, row.ty2, row.s2, row.ty7, row.s7) == (
        1,
        "time(2)",
        "12:34:56.98",
        "time(7)",
        "12:34:56.9876543",
    )


def test_union_by_name_allow_missing_nested_struct_time_precision(spark):
    df1 = spark.sql("SELECT 1 AS id, named_struct('a', 10, 't2', CAST(TIME '12:34:56.98' AS TIME(2))) AS s")
    df2 = spark.sql("SELECT 2 AS id, named_struct('a', 20) AS s")
    unioned = df1.unionByName(df2, allowMissingColumns=True)
    assert unioned.schema == T.StructType(
        [
            T.StructField("id", T.IntegerType(), False),
            T.StructField(
                "s",
                T.StructType(
                    [
                        T.StructField("a", T.IntegerType(), False),
                        T.StructField("t2", T.TimeType(2), True),
                    ]
                ),
                False,
            ),
        ]
    )
    rows = [
        (r.id, r.ty, r.a, r.t2)
        for r in unioned.selectExpr(
            "id",
            "typeof(s) AS ty",
            "s.a AS a",
            "CAST(s.t2 AS STRING) AS t2",
        )
        .orderBy("id")
        .collect()
    ]
    assert rows == [
        (1, "struct<a:int,t2:time(2)>", 10, "12:34:56.98"),
        (2, "struct<a:int,t2:time(2)>", 20, None),
    ]


def test_parquet_struct_with_narrowed_time_and_variant_sibling(spark, tmp_path):
    pq_dir = tmp_path / "struct_time_and_variant.parquet"
    spark.sql(
        "SELECT 1 AS id, named_struct('t', TIME '12:34:56.987654', 'v', parse_json('{\"k\":42}')) AS s "
        "UNION ALL "
        "SELECT 2 AS id, named_struct('t', TIME '01:02:03.456789', 'v', parse_json('{\"k\":99}')) AS s"
    ).write.parquet(str(pq_dir))

    df_narrow = spark.read.schema("id INT, s STRUCT<t: TIME(2), v: VARIANT>").parquet(str(pq_dir))
    rows = [
        (r.id, r.ty, r.t, r.v)
        for r in df_narrow.selectExpr(
            "id",
            "typeof(s) AS ty",
            "CAST(s.t AS STRING) AS t",
            "to_json(s.v) AS v",
        )
        .orderBy("id")
        .collect()
    ]
    assert rows == [
        (1, "struct<t:time(2),v:variant>", "12:34:56.98", '{"k":42}'),
        (2, "struct<t:time(2),v:variant>", "01:02:03.45", '{"k":99}'),
    ]


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="External Arrow extension shredded Variant Parquet layout is a Sail feature",
)
def test_parquet_struct_with_time_evolution_and_shredded_variant_sibling(spark, tmp_path):
    amount_type = pa.struct(
        [
            pa.field("value", pa.binary(), nullable=True),
            pa.field("typed_value", pa.decimal128(9, 2), nullable=True),
        ]
    )
    description_type = pa.struct([pa.field("amount", amount_type, nullable=True)])
    description_variant_type = pa.struct(
        [
            pa.field("value", pa.binary(), nullable=True),
            pa.field("typed_value", description_type, nullable=True),
        ]
    )
    typed_value_type = pa.struct([pa.field("true", description_variant_type, nullable=True)])
    payload_type = pa.struct(
        [
            pa.field("metadata", pa.binary(), nullable=False, metadata={"variant": "true"}),
            pa.field("value", pa.binary(), nullable=True),
            pa.field("typed_value", typed_value_type, nullable=True),
        ]
    )
    amounts = [Decimal("1.23"), Decimal("4.56")]
    payload = pa.array(
        [
            {
                "metadata": b"\x01\x02\x00\x06\x0aamounttrue",
                "value": None,
                "typed_value": {
                    "true": {
                        "value": None,
                        "typed_value": {"amount": {"value": None, "typed_value": amt}},
                    }
                },
            }
            for amt in amounts
        ],
        type=payload_type,
    )
    s_ticks = (12 * 3600 + 34 * 60 + 56) * 1_000_000 + 987_654
    s2_ticks = (1 * 3600 + 2 * 60 + 3) * 1_000_000 + 456_789
    t_arr = pa.array([s_ticks, s2_ticks], type=pa.time64("us"))
    variant_field = pa.field(
        "v",
        payload_type,
        nullable=True,
        metadata={"ARROW:extension:name": "arrow.parquet.variant", "ARROW:extension:metadata": "{}"},
    )
    s_type = pa.struct([pa.field("t", pa.time64("us"), nullable=True), variant_field])
    s_arr = pa.StructArray.from_arrays([t_arr, payload], fields=list(s_type))

    shredded_path = tmp_path / "shredded_struct.parquet"
    pq.write_table(
        pa.Table.from_arrays([pa.array([1, 2], type=pa.int32()), s_arr], names=["id", "s"]),
        shredded_path,
    )

    df_narrow = spark.read.schema("id INT, s STRUCT<t: TIME(2), v: VARIANT>").parquet(str(shredded_path))
    rows_narrow = [
        (r.id, r.ty, r.t, r.amt)
        for r in df_narrow.selectExpr(
            "id",
            "typeof(s) AS ty",
            "CAST(s.t AS STRING) AS t",
            "variant_get(s.v, '$.true.amount', 'decimal(9, 2)') AS amt",
        )
        .orderBy("id")
        .collect()
    ]
    assert rows_narrow == [
        (1, "struct<t:time(2),v:variant>", "12:34:56.98", Decimal("1.23")),
        (2, "struct<t:time(2),v:variant>", "01:02:03.45", Decimal("4.56")),
    ]

    merged_dir = tmp_path / "merged_shredded_struct"
    merged_dir.mkdir()
    pq.write_table(
        pa.Table.from_arrays([pa.array([1], type=pa.int32()), s_arr.slice(0, 1)], names=["id", "s"]),
        merged_dir / "part-0.parquet",
    )
    s_type_ns = pa.struct(
        [
            pa.field("t", pa.time64("ns"), nullable=True, metadata={"SPARK::time::precision": "8"}),
            variant_field,
        ]
    )
    s_arr_ns = pa.StructArray.from_arrays(
        [pa.array([s2_ticks * 1_000 + 120], type=pa.time64("ns")), payload.slice(1, 1)],
        fields=list(s_type_ns),
    )
    pq.write_table(
        pa.Table.from_arrays([pa.array([2], type=pa.int32()), s_arr_ns], names=["id", "s"]),
        merged_dir / "part-1.parquet",
    )

    df_merged = spark.read.option("mergeSchema", "true").parquet(str(merged_dir))
    rows_merged = [
        (r.id, r.ty, r.t, r.amt)
        for r in df_merged.selectExpr(
            "id",
            "typeof(s) AS ty",
            "CAST(s.t AS STRING) AS t",
            "variant_get(s.v, '$.true.amount', 'decimal(9, 2)') AS amt",
        )
        .orderBy("id")
        .collect()
    ]
    assert rows_merged == [
        (1, "struct<t:time(8),v:variant>", "12:34:56.987654", Decimal("1.23")),
        (2, "struct<t:time(8),v:variant>", "01:02:03.45678912", Decimal("4.56")),
    ]


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="JVM Spark 4.3.0 StructType.merge rejects differing TimeType precisions in Parquet mergeSchema",
)
def test_parquet_merge_schema_widens_time_precision(spark, tmp_path):
    merge_dir = tmp_path / "merged_time_parquet"
    merge_dir.mkdir()

    spark.sql(
        "SELECT 1 AS id, "
        "CAST(TIME '01:02:03.12' AS TIME(2)) AS t_same_unit, "
        "CAST(TIME '01:02:03.123' AS TIME(3)) AS t_cross_unit, "
        "CAST(TIME '01:02:03.1234567' AS TIME(7)) AS t_ns_unit, "
        "named_struct('t', CAST(TIME '01:02:03.1' AS TIME(1))) AS s"
    ).write.mode("append").parquet(str(merge_dir))

    spark.sql(
        "SELECT 2 AS id, "
        "CAST(TIME '04:05:06.12345' AS TIME(5)) AS t_same_unit, "
        "CAST(TIME '04:05:06.12345678' AS TIME(8)) AS t_cross_unit, "
        "CAST(TIME '04:05:06.123456789' AS TIME(9)) AS t_ns_unit, "
        "named_struct('t', CAST(TIME '04:05:06.1234' AS TIME(4))) AS s"
    ).write.mode("append").parquet(str(merge_dir))

    merged = spark.read.option("mergeSchema", "true").parquet(str(merge_dir))
    assert merged.schema == T.StructType(
        [
            T.StructField("id", T.IntegerType(), True),
            T.StructField("t_same_unit", T.TimeType(5), True),
            T.StructField("t_cross_unit", T.TimeType(8), True),
            T.StructField("t_ns_unit", T.TimeType(9), True),
            T.StructField("s", T.StructType([T.StructField("t", T.TimeType(4), True)]), True),
        ]
    )
    rows = (
        merged.selectExpr(
            "id",
            "CAST(t_same_unit AS STRING) AS su",
            "CAST(t_cross_unit AS STRING) AS cu",
            "CAST(t_ns_unit AS STRING) AS nu",
            "CAST(s.t AS STRING) AS st",
        )
        .orderBy("id")
        .collect()
    )
    assert [(r.id, r.su, r.cu, r.nu, r.st) for r in rows] == [
        (1, "01:02:03.12", "01:02:03.123", "01:02:03.1234567", "01:02:03.1"),
        (2, "04:05:06.12345", "04:05:06.12345678", "04:05:06.123456789", "04:05:06.1234"),
    ]


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Tests TimeTruncate UDF protobuf serialization across Sail local-cluster workers",
)
def test_local_cluster_time_truncate_codec():
    with (
        spark_connect_server(envs={"SAIL_MODE": "local-cluster"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        cluster_spark = sessions.create()
        cluster_spark.conf.set("spark.sql.timeType.enabled", "true")
        rows = (
            cluster_spark.range(0, 4, 1, 2)
            .selectExpr(
                "CAST(CONCAT('12:34:56.9', CAST(id AS STRING), '9999') AS TIME(2)) AS t2",
                "CAST(named_struct('t7', CAST('12:34:56.987654321' AS TIME(7))) AS STRUCT<t7: TIME(7)>) AS s",
                "array(CAST(TIME '01:02:03' AS TIME(2)), CAST(TIME '04:05:06.12345678' AS TIME(8))) AS arr8",
                "coalesce(CAST(NULL AS TIME(2)), CAST(TIME '01:02:03.12' AS TIME(2))) AS coal2",
            )
            .repartition(2, "t2")
            .selectExpr(
                "CAST(t2 AS STRING) AS s2",
                "CAST(s.t7 AS STRING) AS s7",
                "CAST(arr8[1] AS STRING) AS a8",
                "CAST(coal2 AS STRING) AS c2",
            )
            .orderBy("s2")
            .collect()
        )
        assert [(r.s2, r.s7, r.a8, r.c2) for r in rows] == [
            ("12:34:56.9", "12:34:56.9876543", "04:05:06.12345678", "01:02:03.12"),
            ("12:34:56.91", "12:34:56.9876543", "04:05:06.12345678", "01:02:03.12"),
            ("12:34:56.92", "12:34:56.9876543", "04:05:06.12345678", "01:02:03.12"),
            ("12:34:56.93", "12:34:56.9876543", "04:05:06.12345678", "01:02:03.12"),
        ]


def test_timestamp_to_time_in_non_arrow_session_time_zones(spark, tmp_path):
    orig_tz = spark.conf.get("spark.sql.session.timeZone")
    src_path = tmp_path / "src_utc_ts.parquet"
    dst_est_loc = (tmp_path / "dst_systemv").as_posix()
    dst_sub_loc = (tmp_path / "dst_submin").as_posix()
    try:
        spark.sql("SET TIME ZONE 'UTC'")
        spark.sql(
            "SELECT 1 AS id, TIMESTAMP '2024-01-15 16:34:56.789123' AS ts "
            "UNION ALL "
            "SELECT 2 AS id, TIMESTAMP '2024-07-15 16:34:56.789123' AS ts"
        ).write.parquet(str(src_path))
        src_df = spark.read.parquet(str(src_path))
        src_df.createOrReplaceTempView("tz_time_src")

        spark.sql("SET TIME ZONE 'SystemV/EST5EDT'")
        est_cast = [
            (r.id, r.ty, r.s)
            for r in spark.sql(
                "SELECT id, typeof(CAST(ts AS TIME(3))) AS ty, CAST(CAST(ts AS TIME(3)) AS STRING) AS s "
                "FROM tz_time_src ORDER BY id"
            ).collect()
        ]
        assert est_cast == [
            (1, "time(3)", "11:34:56.789"),
            (2, "time(3)", "12:34:56.789"),
        ]

        spark.sql(f"CREATE TABLE tz_time_dst_systemv (id INT, t TIME(2)) USING PARQUET LOCATION '{dst_est_loc}'")
        spark.sql("INSERT INTO tz_time_dst_systemv SELECT id, ts FROM tz_time_src")
        est_inserted = [
            (r.id, r.ty, r.s)
            for r in spark.sql(
                "SELECT id, typeof(t) AS ty, CAST(t AS STRING) AS s FROM tz_time_dst_systemv ORDER BY id"
            ).collect()
        ]
        assert est_inserted == [
            (1, "time(2)", "11:34:56.78"),
            (2, "time(2)", "12:34:56.78"),
        ]

        spark.sql("SET TIME ZONE '+05:30:45'")
        sub_cast = [
            (r.id, r.ty, r.s)
            for r in spark.sql(
                "SELECT id, typeof(CAST(ts AS TIME(3))) AS ty, CAST(CAST(ts AS TIME(3)) AS STRING) AS s "
                "FROM tz_time_src ORDER BY id"
            ).collect()
        ]
        assert sub_cast == [
            (1, "time(3)", "22:05:41.789"),
            (2, "time(3)", "22:05:41.789"),
        ]

        spark.sql(f"CREATE TABLE tz_time_dst_submin (id INT, t TIME(2)) USING PARQUET LOCATION '{dst_sub_loc}'")
        spark.sql("INSERT INTO tz_time_dst_submin SELECT id, ts FROM tz_time_src")
        sub_inserted = [
            (r.id, r.ty, r.s)
            for r in spark.sql(
                "SELECT id, typeof(t) AS ty, CAST(t AS STRING) AS s FROM tz_time_dst_submin ORDER BY id"
            ).collect()
        ]
        assert sub_inserted == [
            (1, "time(2)", "22:05:41.78"),
            (2, "time(2)", "22:05:41.78"),
        ]

        spark.sql("SET TIME ZONE 'SystemV/EST5EDT'")
        variant_json = spark.sql(
            "SELECT CAST(to_variant_object(named_struct('ts', TIMESTAMP '2024-07-15 16:34:56Z')) AS STRING) AS s"
        ).collect()[0][0]
        assert variant_json == '{"ts":"2024-07-15 12:34:56-04:00"}'
    finally:
        spark.sql("DROP TABLE IF EXISTS tz_time_dst_systemv")
        spark.sql("DROP TABLE IF EXISTS tz_time_dst_submin")
        spark.catalog.dropTempView("tz_time_src")
        spark.conf.set("spark.sql.session.timeZone", orig_tz)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail raw Arrow Timestamp(Nanosecond, tz) to TIME(0..9) conversion in non-Arrow zones",
)
def test_arrow_nanosecond_timestamp_to_time_in_non_arrow_session_time_zones(spark):
    from pyspark.sql.connect.dataframe import DataFrame
    from pyspark.sql.connect.plan import LocalRelation

    orig_tz = spark.conf.get("spark.sql.session.timeZone")
    # 2024-07-15 16:34:56.789123456 UTC
    utc_ns = 1_721_061_296 * 1_000_000_000 + 789_123_456
    df = DataFrame(
        LocalRelation(pa.table({"ts_ns": pa.array([utc_ns], type=pa.timestamp("ns", tz="UTC"))})),
        spark,
    )
    try:
        spark.sql("SET TIME ZONE 'SystemV/EST5EDT'")
        r_est = df.selectExpr(
            "CAST(CAST(ts_ns AS TIME(9)) AS STRING) AS t9",
            "CAST(CAST(ts_ns AS TIME(7)) AS STRING) AS t7",
        ).collect()[0]
        assert (r_est.t9, r_est.t7) == ("12:34:56.789123456", "12:34:56.7891234")

        spark.sql("SET TIME ZONE '+05:30:45'")
        r_sub = df.selectExpr(
            "CAST(CAST(ts_ns AS TIME(9)) AS STRING) AS t9",
            "CAST(CAST(ts_ns AS TIME(7)) AS STRING) AS t7",
        ).collect()[0]
        assert (r_sub.t9, r_sub.t7) == ("22:05:41.789123456", "22:05:41.7891234")
    finally:
        spark.conf.set("spark.sql.session.timeZone", orig_tz)


def test_map_ansi_string_coercion_all_precisions(spark):
    expected_strings = [
        "12:34:56",
        "12:34:56.9",
        "12:34:56.98",
        "12:34:56.987",
        "12:34:56.9876",
        "12:34:56.98765",
        "12:34:56.987654",
        "12:34:56.9876543",
        "12:34:56.98765432",
        "12:34:56.987654321",
    ]
    prev_ansi = spark.conf.get("spark.sql.ansi.enabled")
    spark.conf.set("spark.sql.ansi.enabled", "true")
    try:
        for p in range(10):
            row = spark.sql(
                f"SELECT "
                f"typeof(MAP('k1', CAST(TIME '01:02:03' AS TIME({p})), 'k2', '12:34:56.987654321')) AS mv_ty, "
                f"CAST(MAP('k1', CAST(TIME '01:02:03' AS TIME({p})), 'k2', '12:34:56.987654321')['k2'] AS STRING) AS mv_val, "
                f"typeof(MAP(CAST(TIME '01:02:03' AS TIME({p})), 10, '12:34:56.987654321', 20)) AS mk_ty, "
                f"MAP(CAST(TIME '01:02:03' AS TIME({p})), 10, '12:34:56.987654321', 20)"
                f"[CAST(TIME '{expected_strings[p]}' AS TIME({p}))] AS mk_val"
            ).collect()[0]
            assert (row.mv_ty, row.mv_val, row.mk_ty, row.mk_val) == (
                f"map<string,time({p})>",
                expected_strings[p],
                f"map<time({p}),int>",
                20,
            )
    finally:
        spark.conf.set("spark.sql.ansi.enabled", prev_ansi)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail Arrow Dictionary and RunEndEncoded TIME(p) with non-literal NULL in COALESCE and ARRAY",
)
def test_encoded_time_coalesce_and_array_with_non_literal_null(spark):
    from pyspark.sql.connect.dataframe import DataFrame
    from pyspark.sql.connect.plan import LocalRelation

    s_ticks = 12 * 3_600 + 34 * 60 + 56
    us_val = s_ticks * 1_000_000 + 980_000
    ns_val = (s_ticks * 1_000_000 + 987_654) * 1_000 + 320
    dict_col = pa.DictionaryArray.from_arrays(
        pa.array([0], type=pa.int32()),
        pa.array([us_val], type=pa.time64("us")),
    )
    ree_col = pa.RunEndEncodedArray.from_arrays(
        pa.array([1], type=pa.int32()),
        pa.array([ns_val], type=pa.time64("ns")),
    )
    schema = pa.schema(
        [
            pa.field("n", pa.null()),
            pa.field("d_t2", dict_col.type, metadata={b"SPARK::time::precision": b"2"}),
            pa.field("r_t8", ree_col.type, metadata={b"SPARK::time::precision": b"8"}),
        ]
    )
    batch = pa.record_batch([pa.nulls(1), dict_col, ree_col], schema=schema)
    df = DataFrame(LocalRelation(pa.Table.from_batches([batch])), spark)
    out = df.selectExpr(
        "COALESCE(n, d_t2) AS cd",
        "COALESCE(d_t2, n) AS dc",
        "COALESCE(n, r_t8) AS cr",
        "ARRAY(n, d_t2) AS ad",
        "ARRAY(n, r_t8) AS ar",
    )
    assert out.schema == T.StructType(
        [
            T.StructField("cd", T.TimeType(2), True),
            T.StructField("dc", T.TimeType(2), True),
            T.StructField("cr", T.TimeType(8), True),
            T.StructField("ad", T.ArrayType(T.TimeType(2), True), False),
            T.StructField("ar", T.ArrayType(T.TimeType(8), True), False),
        ]
    )
    row = out.selectExpr(
        "cd = '12:34:56.987654' AS cd_eq",
        "dc = '12:34:56.987654' AS dc_eq",
        "cr = '12:34:56.987654329' AS cr_eq",
        "CAST(ad[1] AS STRING) AS ad_s",
        "CAST(ar[1] AS STRING) AS ar_s",
    ).collect()[0]
    assert (row.cd_eq, row.dc_eq, row.cr_eq, row.ad_s, row.ar_s) == (
        True,
        True,
        True,
        "12:34:56.98",
        "12:34:56.98765432",
    )


def test_catalog_partition_truncate_time_precision_all_units(spark):
    try:
        spark.sql(
            "CREATE TABLE catalog_time_part_t (id INT, pt2 TIME(2), pt7 TIME(7)) USING parquet PARTITIONED BY (pt2, pt7)"
        )
        spark.sql(
            "INSERT INTO catalog_time_part_t VALUES "
            "(1, CAST(TIME '12:34:56.98' AS TIME(2)), CAST(TIME '12:34:56.9876543' AS TIME(7))), "
            "(2, CAST(TIME '01:02:03.45' AS TIME(2)), CAST(TIME '01:02:03.4567891' AS TIME(7)))"
        )
        spark.sql("TRUNCATE TABLE catalog_time_part_t PARTITION (pt2 = '12:34:56.987654', pt7 = '12:34:56.987654321')")
        rows = spark.sql(
            "SELECT id, typeof(pt2) AS ty2, CAST(pt2 AS STRING) AS s2, "
            "typeof(pt7) AS ty7, CAST(pt7 AS STRING) AS s7 "
            "FROM catalog_time_part_t ORDER BY id"
        ).collect()
        assert [(r.id, r.ty2, r.s2, r.ty7, r.s7) for r in rows] == [
            (2, "time(2)", "01:02:03.45", "time(7)", "01:02:03.4567891"),
        ]
    finally:
        spark.sql("DROP TABLE IF EXISTS catalog_time_part_t")


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail Arrow Dictionary and RunEndEncoded TIME(p) unwrapping with NULL and same-unit REE columns",
)
def test_encoded_time_null_and_same_unit_ree_coercions(spark):
    from pyspark.sql.connect.dataframe import DataFrame
    from pyspark.sql.connect.plan import LocalRelation

    us_early = (1 * 3600 + 2 * 60 + 3) * 1_000_000 + 120_000  # 01:02:03.12
    us_mid = (1 * 3600 + 2 * 60 + 3) * 1_000_000 + 456_000  # 01:02:03.456
    us_late = (12 * 3600 + 34 * 60 + 56) * 1_000_000 + 789_123  # 12:34:56.789123

    dt = pa.DictionaryArray.from_arrays(
        pa.array([0, 0], type=pa.int32()),
        pa.array([us_late], type=pa.time64("us")),
    )
    r_t2 = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2], type=pa.int32()),
        pa.array([us_early, None], type=pa.time64("us")),
    )
    r_t3 = pa.RunEndEncodedArray.from_arrays(
        pa.array([2], type=pa.int32()),
        pa.array([us_mid], type=pa.time64("us")),
    )
    r_t6 = pa.RunEndEncodedArray.from_arrays(
        pa.array([2], type=pa.int32()),
        pa.array([us_late], type=pa.time64("us")),
    )
    schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False),
            pa.field("dt", dt.type),
            pa.field("r_t2", r_t2.type, nullable=False, metadata={b"SPARK::time::precision": b"2"}),
            pa.field("r_t3", r_t3.type, nullable=False, metadata={b"SPARK::time::precision": b"3"}),
            pa.field("r_t6", r_t6.type, nullable=False),
        ]
    )
    batch = pa.record_batch([pa.array([0, 1], type=pa.int32()), dt, r_t2, r_t3, r_t6], schema=schema)
    df = DataFrame(LocalRelation(pa.Table.from_batches([batch])), spark)

    rows = (
        df.selectExpr(
            "id",
            "typeof(greatest(NULL, r_t6)) AS g_null_r6_ty",
            "CAST(greatest(NULL, r_t6) AS STRING) AS g_null_r6_s",
            "typeof(least(NULL, r_t2)) AS l_null_r2_ty",
            "CAST(least(NULL, r_t2) AS STRING) AS l_null_r2_s",
            "typeof(greatest(dt, NULL)) AS g_dt_null_ty",
            "CAST(greatest(dt, NULL) AS STRING) AS g_dt_null_s",
            "typeof(coalesce(NULL, r_t2)) AS c_null_r2_ty",
            "CAST(coalesce(NULL, r_t2) AS STRING) AS c_null_r2_s",
            "typeof(CASE WHEN id = 0 THEN r_t2 ELSE r_t3 END) AS case_r23_ty",
            "CAST(CASE WHEN id = 0 THEN r_t2 ELSE r_t3 END AS STRING) AS case_r23_s",
            "typeof(CASE WHEN id = 0 THEN r_t2 END) AS case_r2_ty",
            "CAST(CASE WHEN id = 0 THEN r_t2 END AS STRING) AS case_r2_s",
            "typeof(greatest(r_t2, r_t3)) AS g_r23_ty",
            "CAST(greatest(r_t2, r_t3) AS STRING) AS g_r23_s",
            "typeof(greatest(array(r_t6), array(r_t6))) AS g_arr_r6_ty",
            "CAST(greatest(array(r_t6), array(r_t6)) AS STRING) AS g_arr_r6_s",
        )
        .orderBy("id")
        .collect()
    )
    assert [tuple(r) for r in rows] == [
        (
            0,
            "time(6)",
            "12:34:56.789123",
            "time(2)",
            "01:02:03.12",
            "time(6)",
            "12:34:56.789123",
            "time(2)",
            "01:02:03.12",
            "time(3)",
            "01:02:03.12",
            "time(2)",
            "01:02:03.12",
            "time(3)",
            "01:02:03.456",
            "array<time(6)>",
            "[12:34:56.789123]",
        ),
        (
            1,
            "time(6)",
            "12:34:56.789123",
            "time(2)",
            None,
            "time(6)",
            "12:34:56.789123",
            "time(2)",
            None,
            "time(3)",
            "01:02:03.456",
            "time(2)",
            None,
            "time(3)",
            "01:02:03.456",
            "array<time(6)>",
            "[12:34:56.789123]",
        ),
    ]

    unioned = (
        df.where("id = 0")
        .selectExpr("1 AS branch", "r_t2 AS t")
        .unionAll(df.where("id = 0").selectExpr("2 AS branch", "r_t3 AS t"))
        .selectExpr("branch", "typeof(t) AS ty", "CAST(t AS STRING) AS s")
        .orderBy("branch")
        .collect()
    )
    assert [(r.branch, r.ty, r.s) for r in unioned] == [
        (1, "time(3)", "01:02:03.12"),
        (2, "time(3)", "01:02:03.456"),
    ]


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail LocalRelation Dictionary and RunEndEncoded top-level TIMESTAMP and STRING session casts",
)
def test_local_relation_encoded_timestamp_and_string_session_casts(spark):
    from pyspark.sql.connect.dataframe import DataFrame
    from pyspark.sql.connect.plan import LocalRelation

    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    ts_us = 1_705_284_000 * 1_000_000  # 2024-01-15 02:00:00 UTC
    dict_ts = pa.DictionaryArray.from_arrays(
        pa.array([0], pa.int32()),
        pa.array([ts_us], pa.timestamp("us", tz="UTC")),
    )
    ree_ts = pa.RunEndEncodedArray.from_arrays(
        pa.array([1], pa.int32()),
        pa.array([ts_us], pa.timestamp("us", tz="UTC")),
    )
    dict_str = pa.DictionaryArray.from_arrays(
        pa.array([0], pa.int32()),
        pa.array(["2024-01-15T00:30:00Z"], pa.string()),
    )
    ree_str = pa.RunEndEncodedArray.from_arrays(
        pa.array([1], pa.int32()),
        pa.array(["2024-01-15T00:30:00Z"], pa.string()),
    )
    tbl = pa.table(
        {
            "dict_ts": dict_ts,
            "ree_ts": ree_ts,
            "dict_str": dict_str,
            "ree_str": ree_str,
        }
    )
    enc_df = DataFrame(LocalRelation(tbl), spark)

    expected_by_tz = {
        "UTC": ("2024-01-15 00:30:00", "2024-01-15 02:00:00", datetime.date(2024, 1, 16), "02:00"),
        "America/New_York": ("2024-01-14 19:30:00", "2024-01-14 21:00:00", datetime.date(2024, 1, 15), "21:00"),
        "SystemV/EST5EDT": ("2024-01-14 19:30:00", "2024-01-14 21:00:00", datetime.date(2024, 1, 15), "21:00"),
        "+05:30:45": ("2024-01-15 06:00:45", "2024-01-15 07:30:45", datetime.date(2024, 1, 16), "07:30"),
    }
    try:
        for tz, (exp_str_to_ts, exp_ts_to_str, exp_date_add, exp_time_min) in expected_by_tz.items():
            spark.conf.set("spark.sql.session.timeZone", tz)
            for str_col, ts_col in [("dict_str", "dict_ts"), ("ree_str", "ree_ts")]:
                u_ts = (
                    spark.sql("SELECT 1 AS b, TIMESTAMP '2024-01-15 00:30:00' AS c")
                    .unionAll(enc_df.selectExpr("2 AS b", f"{str_col} AS c"))
                    .where("b = 2")
                    .selectExpr("CAST(c AS STRING)")
                    .first()[0]
                )
                assert u_ts == exp_str_to_ts, (tz, str_col, u_ts)

                u_str = enc_df.selectExpr(f"CAST({ts_col} AS STRING)").first()[0]
                assert u_str == exp_ts_to_str, (tz, ts_col, u_str)

                d_plus, t_min = enc_df.selectExpr(
                    f"date_add({ts_col}, 1)",
                    f"substring(CAST(CAST({ts_col} AS TIME(0)) AS STRING), 1, 5)",
                ).first()
                assert d_plus == exp_date_add, (tz, ts_col, d_plus)
                assert t_min == exp_time_min, (tz, ts_col, t_min)
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail Arrow MapArray LocalRelation with Dictionary and RunEndEncoded keys",
)
def test_local_relation_map_with_dictionary_and_ree_keys(spark):
    from pyspark.sql.connect.dataframe import DataFrame
    from pyspark.sql.connect.plan import LocalRelation

    us_b = (1 * 3600 + 2 * 60 + 3) * 1_000_000 + 120_000  # 01:02:03.12
    us_c = (1 * 3600 + 2 * 60 + 3) * 1_000_000 + 450_000  # 01:02:03.45
    ns_p7 = (12 * 3600 + 34 * 60 + 56) * 1_000_000_000 + 789_123_400  # 12:34:56.7891234

    for key_kind, k_arr, v_arr, expected in [
        (
            "dict_utf8",
            pa.DictionaryArray.from_arrays(pa.array([0, 1], pa.int8()), pa.array(["k1", "k2"], pa.string())),
            pa.RunEndEncodedArray.from_arrays(pa.array([1, 2], pa.int16()), pa.array([100, None], pa.int32())),
            [(0, "[k1]", "[100]"), (1, "[k2]", "[null]")],
        ),
        (
            "dict_int32",
            pa.DictionaryArray.from_arrays(pa.array([0, 1], pa.int8()), pa.array([10, 20], pa.int32())),
            pa.array([100, 200], pa.int32()),
            [(0, "[10]", "[100]"), (1, "[20]", "[200]")],
        ),
        (
            "ree_utf8",
            pa.RunEndEncodedArray.from_arrays(pa.array([1, 2], pa.int16()), pa.array(["k1", "k2"], pa.string())),
            pa.array([100, 200], pa.int32()),
            [(0, "[k1]", "[100]"), (1, "[k2]", "[200]")],
        ),
        (
            "ree_time_us",
            pa.RunEndEncodedArray.from_arrays(pa.array([1, 2], pa.int16()), pa.array([us_b, us_c], pa.time64("us"))),
            pa.array([100, 200], pa.int32()),
            [(0, "[01:02:03.12]", "[100]"), (1, "[01:02:03.45]", "[200]")],
        ),
    ]:
        m_arr = pa.MapArray.from_arrays(pa.array([0, 1, 2], pa.int32()), k_arr, v_arr)
        batch = pa.record_batch([pa.array([0, 1], pa.int32()), m_arr], names=["id", "m"])
        df = DataFrame(LocalRelation(pa.Table.from_batches([batch])), spark)
        rows = (
            df.selectExpr(
                "id",
                "CAST(map_keys(m) AS STRING) AS ks",
                "CAST(map_values(m) AS STRING) AS vs",
            )
            .orderBy("id")
            .collect()
        )
        assert [(r.id, r.ks, r.vs) for r in rows] == expected, key_kind

    k_dict_t2 = pa.DictionaryArray.from_arrays(pa.array([0, 1], pa.int8()), pa.array([us_b, us_c], pa.time64("us")))
    v_ree_t7 = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2], pa.int16()),
        pa.array([ns_p7, None], pa.time64("ns")),
    )
    map_ty = pa.map_(
        pa.field("keys", k_dict_t2.type, nullable=False, metadata={b"SPARK::time::precision": b"2"}),
        pa.field("values", v_ree_t7.type, nullable=True, metadata={b"SPARK::time::precision": b"7"}),
    )
    offsets = pa.array([0, 1, 2], pa.int32())
    entries_arr = pa.StructArray.from_arrays(
        [k_dict_t2, v_ree_t7],
        fields=[map_ty.key_field, map_ty.item_field],
    )
    m_time = pa.Array.from_buffers(map_ty, 2, [None, offsets.buffers()[1]], children=[entries_arr])
    batch = pa.record_batch([pa.array([0, 1], pa.int32()), m_time], names=["id", "m"])
    df = DataFrame(LocalRelation(pa.Table.from_batches([batch])), spark)
    rows = (
        df.selectExpr(
            "id",
            "typeof(CASE WHEN id = 0 THEN m ELSE m END) AS case2_ty",
            "typeof(CASE WHEN id = 0 THEN m END) AS case1_ty",
            "CAST(map_keys(CASE WHEN id = 0 THEN m ELSE m END) AS STRING) AS ks",
            "CAST(map_values(CASE WHEN id = 0 THEN m ELSE m END) AS STRING) AS vs",
        )
        .orderBy("id")
        .collect()
    )
    assert [(r.id, r.case2_ty, r.case1_ty, r.ks, r.vs) for r in rows] == [
        (0, "map<dictionary<tinyint,time(2)>,time(7)>", "map<time(2),time(7)>", "[01:02:03.12]", "[12:34:56.7891234]"),
        (1, "map<dictionary<tinyint,time(2)>,time(7)>", "map<time(2),time(7)>", "[01:02:03.45]", "[null]"),
    ]

    # Map whose key is a Struct containing RunEndEncoded Time64 (DataFusion 56 validate_map_key_data_type).
    ree_key_t = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2], pa.int16()),
        pa.array([us_b, us_c], pa.time64("us")),
    )
    key_struct_ty = pa.struct([pa.field("t", ree_key_t.type, nullable=False)])
    key_struct = pa.StructArray.from_arrays([ree_key_t], fields=list(key_struct_ty))
    m_struct_key = pa.MapArray.from_arrays(
        pa.array([0, 1, 2], pa.int32()),
        key_struct,
        pa.array([10, 20], pa.int32()),
    )
    sk_batch = pa.record_batch([pa.array([0, 1], pa.int32()), m_struct_key], names=["id", "m"])
    sk_df = DataFrame(LocalRelation(pa.Table.from_batches([sk_batch])), spark)
    sk_rows = (
        sk_df.selectExpr(
            "id",
            "CAST(coalesce(m) AS STRING) AS c1",
            "CAST(coalesce(m, m) AS STRING) AS c2",
            "CAST(CASE WHEN id = 0 THEN m END AS STRING) AS case1",
            "CAST(CASE WHEN id = 0 THEN m ELSE m END AS STRING) AS case2",
            "CAST(array(m) AS STRING) AS arr1",
        )
        .orderBy("id")
        .collect()
    )
    assert [(r.id, r.c1, r.c2, r.case1, r.case2, r.arr1) for r in sk_rows] == [
        (
            0,
            "{{01:02:03.12} -> 10}",
            "{{01:02:03.12} -> 10}",
            "{{01:02:03.12} -> 10}",
            "{{01:02:03.12} -> 10}",
            "[{{01:02:03.12} -> 10}]",
        ),
        (
            1,
            "{{01:02:03.45} -> 20}",
            "{{01:02:03.45} -> 20}",
            None,
            "{{01:02:03.45} -> 20}",
            "[{{01:02:03.45} -> 20}]",
        ),
    ]


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail nested Dictionary/REE TIME scaling in coalesce and single-non-null REE TIME unwrapping",
)
def test_nested_encoded_time_coalesce_scaling_and_single_nonnull_ree(spark):
    from pyspark.sql.connect.dataframe import DataFrame
    from pyspark.sql.connect.plan import LocalRelation

    us_b = (1 * 3600 + 2 * 60 + 3) * 1_000_000 + 120_000  # 01:02:03.12
    ns_p8 = (12 * 3600 + 34 * 60 + 56) * 1_000_000_000 + 789_123_450  # 12:34:56.78912345

    r_us2 = pa.RunEndEncodedArray.from_arrays(pa.array([1, 2], pa.int16()), pa.array([us_b, None], pa.time64("us")))
    p_us2 = pa.array([us_b, None], pa.time64("us"))
    d_ns8 = pa.DictionaryArray.from_arrays(pa.array([0, 0], pa.int8()), pa.array([ns_p8], pa.time64("ns")))

    list_r_us2 = pa.ListArray.from_arrays(
        pa.array([0, 1, 2], pa.int32()),
        r_us2,
        type=pa.list_(pa.field("item", r_us2.type, nullable=False, metadata={b"SPARK::time::precision": b"2"})),
    )
    list_p_us2 = pa.ListArray.from_arrays(
        pa.array([0, 1, 2], pa.int32()),
        p_us2,
        type=pa.list_(pa.field("item", p_us2.type, nullable=True, metadata={b"SPARK::time::precision": b"2"})),
    )
    list_d_ns8 = pa.ListArray.from_arrays(
        pa.array([0, 1, 2], pa.int32()),
        d_ns8,
        type=pa.list_(pa.field("item", d_ns8.type, nullable=False, metadata={b"SPARK::time::precision": b"8"})),
    )
    s_r_us2_ty = pa.struct([pa.field("t", r_us2.type, nullable=True, metadata={b"SPARK::time::precision": b"2"})])
    s_r_us2 = pa.StructArray.from_arrays([r_us2], fields=list(s_r_us2_ty))
    s_d_ns8_ty = pa.struct([pa.field("t", d_ns8.type, nullable=False, metadata={b"SPARK::time::precision": b"8"})])
    s_d_ns8 = pa.StructArray.from_arrays([d_ns8], fields=list(s_d_ns8_ty))

    schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False),
            pa.field("list_r_us2", list_r_us2.type, nullable=False),
            pa.field("list_p_us2", list_p_us2.type, nullable=False),
            pa.field("list_d_ns8", list_d_ns8.type, nullable=False),
            pa.field("s_r_us2", s_r_us2.type, nullable=False),
            pa.field("s_d_ns8", s_d_ns8.type, nullable=False),
        ]
    )
    batch = pa.record_batch(
        [pa.array([0, 1], pa.int32()), list_r_us2, list_p_us2, list_d_ns8, s_r_us2, s_d_ns8],
        schema=schema,
    )
    df = DataFrame(LocalRelation(pa.Table.from_batches([batch])), spark)

    rows = (
        df.selectExpr(
            "id",
            "typeof(coalesce(list_p_us2, list_d_ns8)) AS lp_ty",
            "CAST(coalesce(list_p_us2, list_d_ns8) AS STRING) AS lp_s",
            "typeof(coalesce(list_r_us2, list_d_ns8)) AS lr_ty",
            "CAST(coalesce(list_r_us2, list_d_ns8) AS STRING) AS lr_s",
            "typeof(coalesce(s_r_us2, s_d_ns8)) AS sr_ty",
            "CAST(coalesce(s_r_us2, s_d_ns8) AS STRING) AS sr_s",
            "typeof(coalesce(NULL, list_r_us2)) AS cn_lr_ty",
            "CAST(coalesce(NULL, list_r_us2) AS STRING) AS cn_lr_s",
            "typeof(coalesce(list_r_us2)) AS c1_lr_ty",
            "CAST(coalesce(list_r_us2) AS STRING) AS c1_lr_s",
            "typeof(coalesce(NULL, s_r_us2)) AS cn_sr_ty",
            "CAST(coalesce(NULL, s_r_us2) AS STRING) AS cn_sr_s",
            "typeof(array(list_r_us2)) AS a2_lr_ty",
            "CAST(array(list_r_us2) AS STRING) AS a2_lr_s",
        )
        .orderBy("id")
        .collect()
    )
    assert [tuple(r) for r in rows] == [
        (
            0,
            "array<time(8)>",
            "[01:02:03.12]",
            "array<time(8)>",
            "[01:02:03.12]",
            "struct<t:time(8)>",
            "{01:02:03.12}",
            "array<time(2)>",
            "[01:02:03.12]",
            "array<time(2)>",
            "[01:02:03.12]",
            "struct<t:time(2)>",
            "{01:02:03.12}",
            "array<array<time(2)>>",
            "[[01:02:03.12]]",
        ),
        (
            1,
            "array<time(8)>",
            "[null]",
            "array<time(8)>",
            "[null]",
            "struct<t:time(8)>",
            "{null}",
            "array<time(2)>",
            "[null]",
            "array<time(2)>",
            "[null]",
            "struct<t:time(2)>",
            "{null}",
            "array<array<time(2)>>",
            "[[null]]",
        ),
    ]


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail cross-tier TIME(2) and TIME(8) coercion on duplicate-field structs in UNION ALL, CASE WHEN, and VALUES",
)
def test_cross_tier_duplicate_field_struct_time_coercion(spark):
    union_rows = [
        tuple(r)
        for r in spark.sql(
            """
            SELECT branch, typeof(s) AS ty, CAST(s AS STRING) AS s_str
            FROM (
                SELECT 1 AS branch, CAST(named_struct('x', TIME '01:02:03.12', 'y', 42) AS STRUCT<a: TIME(2), a: INT>) AS s
                UNION ALL
                SELECT 2 AS branch, CAST(named_struct('x', TIME '12:34:56.78912345', 'y', 99) AS STRUCT<a: TIME(8), a: INT>) AS s
            )
            ORDER BY branch
            """
        ).collect()
    ]
    assert union_rows == [
        (1, "struct<a:time(8),a:int>", "{01:02:03.12, 42}"),
        (2, "struct<a:time(8),a:int>", "{12:34:56.78912345, 99}"),
    ]

    case_rows = [
        tuple(r)
        for r in spark.sql(
            """
            SELECT
                id,
                typeof(s) AS ty,
                CAST(s AS STRING) AS s_str
            FROM (
                SELECT
                    id,
                    CASE WHEN id = 0
                        THEN CAST(named_struct('x', TIME '01:02:03.12', 'y', 42) AS STRUCT<a: TIME(2), a: INT>)
                        ELSE CAST(named_struct('x', TIME '12:34:56.78912345', 'y', 99) AS STRUCT<a: TIME(8), a: INT>)
                    END AS s
                FROM VALUES (0), (1) AS t(id)
            )
            ORDER BY id
            """
        ).collect()
    ]
    assert case_rows == [
        (0, "struct<a:time(8),a:int>", "{01:02:03.12, 42}"),
        (1, "struct<a:time(8),a:int>", "{12:34:56.78912345, 99}"),
    ]

    values_rows = [
        tuple(r)
        for r in spark.sql(
            """
            SELECT typeof(col1) AS ty, CAST(col1 AS STRING) AS s_str
            FROM VALUES
                (CAST(named_struct('x', TIME '01:02:03.12', 'y', 42) AS STRUCT<a: TIME(2), a: INT>)),
                (CAST(named_struct('x', TIME '12:34:56.78912345', 'y', 99) AS STRUCT<a: TIME(8), a: INT>))
            """
        ).collect()
    ]
    assert values_rows == [
        ("struct<a:time(8),a:int>", "{01:02:03.12, 42}"),
        ("struct<a:time(8),a:int>", "{12:34:56.78912345, 99}"),
    ]


def test_duplicate_field_struct_constant_folded_case_nullability(spark):
    rows = [
        tuple(r)
        for r in spark.sql(
            """
            SELECT
                id,
                typeof(arr) AS ty,
                CAST(arr AS STRING) AS arr_str
            FROM (
                SELECT
                    id,
                    CASE WHEN id = 0
                        THEN array(named_struct('a', CASE WHEN true THEN 1 END, 'a', 2))
                        ELSE array(named_struct('a', CAST(NULL AS INT), 'a', 3))
                    END AS arr
                FROM VALUES (0), (1) AS t(id)
            )
            ORDER BY id
            """
        ).collect()
    ]
    assert rows == [
        (0, "array<struct<a:int,a:int>>", "[{1, 2}]"),
        (1, "array<struct<a:int,a:int>>", "[{null, 3}]"),
    ]


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail TIME(p) coercion on duplicate-field and reordered structs across NULLIF, INTERSECT, EXCEPT, comparisons, and INSERT INTO Parquet",
)
def test_duplicate_and_reordered_struct_time_coercion_and_insert_parquet(spark):
    # 1. Duplicate-field TIME(p) structs in NULLIF, comparisons, INTERSECT, and EXCEPT.
    dup_row = spark.sql(
        """
        SELECT
            typeof(n_keep) AS nk_ty,
            CAST(n_keep AS STRING) AS nk_str,
            n_match IS NULL AS nm_null,
            eq_diff,
            eq_same
        FROM (
            SELECT
                nullif(
                    CAST(named_struct('x', TIME '01:02:03.12', 'y', TIME '04:05:06.1234') AS STRUCT<a: TIME(2), a: TIME(4)>),
                    CAST(named_struct('x', TIME '01:02:03.12000000', 'y', TIME '04:05:06.99999999') AS STRUCT<a: TIME(8), a: TIME(8)>)
                ) AS n_keep,
                nullif(
                    CAST(named_struct('x', TIME '01:02:03.12', 'y', TIME '04:05:06.1234') AS STRUCT<a: TIME(2), a: TIME(4)>),
                    CAST(named_struct('x', TIME '01:02:03.12000000', 'y', TIME '04:05:06.12340000') AS STRUCT<a: TIME(8), a: TIME(8)>)
                ) AS n_match,
                CAST(named_struct('x', TIME '01:02:03.12', 'y', TIME '04:05:06.1234') AS STRUCT<a: TIME(2), a: TIME(4)>)
                    = CAST(named_struct('x', TIME '01:02:03.12000000', 'y', TIME '04:05:06.99999999') AS STRUCT<a: TIME(8), a: TIME(8)>) AS eq_diff,
                CAST(named_struct('x', TIME '01:02:03.12', 'y', TIME '04:05:06.1234') AS STRUCT<a: TIME(2), a: TIME(4)>)
                    = CAST(named_struct('x', TIME '01:02:03.12000000', 'y', TIME '04:05:06.12340000') AS STRUCT<a: TIME(8), a: TIME(8)>) AS eq_same
        )
        """
    ).first()
    assert (dup_row.nk_ty, dup_row.nk_str, dup_row.nm_null, dup_row.eq_diff, dup_row.eq_same) == (
        "struct<a:time(2),a:time(4)>",
        "{01:02:03.12, 04:05:06.1234}",
        True,
        False,
        True,
    )

    inter_rows = [
        (r.ty, r.s_str)
        for r in spark.sql(
            """
            SELECT typeof(s) AS ty, CAST(s AS STRING) AS s_str
            FROM (
                SELECT CAST(named_struct('x', TIME '01:02:03.12', 'y', TIME '04:05:06.1234') AS STRUCT<a: TIME(2), a: TIME(4)>) AS s
                INTERSECT
                SELECT CAST(named_struct('x', TIME '01:02:03.12000000', 'y', TIME '04:05:06.12340000') AS STRUCT<a: TIME(8), a: TIME(8)>) AS s
            )
            """
        ).collect()
    ]
    assert inter_rows == [("struct<a:time(8),a:time(8)>", "{01:02:03.12, 04:05:06.1234}")]

    except_rows = [
        (r.ty, r.s_str)
        for r in spark.sql(
            """
            SELECT typeof(s) AS ty, CAST(s AS STRING) AS s_str
            FROM (
                SELECT CAST(named_struct('x', TIME '01:02:03.12', 'y', TIME '04:05:06.1234') AS STRUCT<a: TIME(2), a: TIME(4)>) AS s
                EXCEPT
                SELECT CAST(named_struct('x', TIME '01:02:03.12000000', 'y', TIME '04:05:06.99999999') AS STRUCT<a: TIME(8), a: TIME(8)>) AS s
            )
            """
        ).collect()
    ]
    assert except_rows == [("struct<a:time(8),a:time(8)>", "{01:02:03.12, 04:05:06.1234}")]

    # 2. Swapped-name STRUCT<a: TIME(2), b: TIME(8)> vs STRUCT<b: TIME(2), a: TIME(8)>:
    # positional UNION ALL preserves positional types & values (left names), while unionByName aligns by name.
    swapped_rows = [
        tuple(r)
        for r in spark.sql(
            """
            SELECT branch, typeof(s) AS ty, CAST(s AS STRING) AS s_str
            FROM (
                SELECT 1 AS branch, named_struct(
                    'a', CAST(TIME '01:02:03.12' AS TIME(2)),
                    'b', CAST(TIME '12:34:56.78912345' AS TIME(8))
                ) AS s
                UNION ALL
                SELECT 2 AS branch, named_struct(
                    'b', CAST(TIME '04:05:06.34' AS TIME(2)),
                    'a', CAST(TIME '09:08:07.65432198' AS TIME(8))
                ) AS s
            )
            ORDER BY branch
            """
        ).collect()
    ]
    assert swapped_rows == [
        (1, "struct<a:time(2),b:time(8)>", "{01:02:03.12, 12:34:56.78912345}"),
        (2, "struct<a:time(2),b:time(8)>", "{04:05:06.34, 09:08:07.65432198}"),
    ]

    swapped_lhs = spark.sql(
        """
        SELECT 1 AS branch, named_struct(
            'a', CAST(TIME '01:02:03.12' AS TIME(2)),
            'b', CAST(TIME '12:34:56.78912345' AS TIME(8))
        ) AS s
        """
    )
    swapped_rhs = spark.sql(
        """
        SELECT 2 AS branch, named_struct(
            'b', CAST(TIME '04:05:06.34' AS TIME(2)),
            'a', CAST(TIME '09:08:07.65432198' AS TIME(8))
        ) AS s
        """
    )
    for allow_missing in (False, True):
        by_name_rows = [
            tuple(r)
            for r in swapped_lhs.unionByName(swapped_rhs, allowMissingColumns=allow_missing)
            .selectExpr("branch", "typeof(s) AS ty", "CAST(s AS STRING) AS s_str")
            .orderBy("branch")
            .collect()
        ]
        assert by_name_rows == [
            (1, "struct<a:time(8),b:time(8)>", "{01:02:03.12, 12:34:56.78912345}"),
            (2, "struct<a:time(8),b:time(8)>", "{09:08:07.65432198, 04:05:06.34}"),
        ]

    swapped_nullif = spark.sql(
        """
        SELECT
            CAST(
                nullif(
                    named_struct('a', CAST(TIME '01:02:03.12' AS TIME(2)), 'b', CAST(TIME '12:34:56.78912345' AS TIME(8))),
                    named_struct('b', CAST(TIME '12:34:56.78' AS TIME(2)), 'a', CAST(TIME '01:02:03.12000000' AS TIME(8)))
                ) AS STRING
            ) AS diff_b,
            nullif(
                named_struct('a', CAST(TIME '01:02:03.12' AS TIME(2)), 'b', CAST(TIME '12:34:56.78000000' AS TIME(8))),
                named_struct('b', CAST(TIME '12:34:56.78' AS TIME(2)), 'a', CAST(TIME '01:02:03.12000000' AS TIME(8)))
            ) IS NULL AS same_ab,
            named_struct('a', CAST(TIME '01:02:03.12' AS TIME(2)), 'b', CAST(TIME '12:34:56.78000000' AS TIME(8)))
                = named_struct('a', CAST(TIME '01:02:03.12000000' AS TIME(8)), 'b', CAST(TIME '12:34:56.78' AS TIME(2))) AS aligned_eq
        """
    ).first()
    assert (swapped_nullif.diff_b, swapped_nullif.same_ab, swapped_nullif.aligned_eq) == (
        "{01:02:03.12, 12:34:56.78912345}",
        True,
        True,
    )
    for bad_cmp_sql in [
        "SELECT named_struct('a', CAST(TIME '01:02:03.12' AS TIME(2)), 'b', CAST(TIME '12:34:56.78912345' AS TIME(8))) = named_struct('b', CAST(TIME '12:34:56.78912345' AS TIME(8)), 'a', CAST(TIME '01:02:03.12' AS TIME(2)))",
        "SELECT named_struct('a', CAST(TIME '01:02:03.12' AS TIME(2)), 'b', TIME '12:34:56.789123') = named_struct('b', TIME '12:34:56.789123', 'a', CAST(TIME '01:02:03.12' AS TIME(2)))",
    ]:
        with pytest.raises(Exception, match="cannot coerce struct fields"):
            spark.sql(bad_cmp_sql).collect()

    # 3. INSERT INTO Parquet table with nested STRUCT<a: TIME(2), b: TIME(8)> from both reordered and renamed structs.
    try:
        spark.sql("CREATE TABLE nested_struct_time_ins (id INT, s STRUCT<a: TIME(2), b: TIME(8)>) USING parquet")
        spark.sql(
            """
            INSERT INTO nested_struct_time_ins
            SELECT 1, named_struct(
                'b', CAST(TIME '12:34:56.78912345' AS TIME(8)),
                'a', TIME '01:02:03.129999'
            )
            """
        )
        spark.sql(
            """
            INSERT INTO nested_struct_time_ins
            SELECT 2, named_struct(
                'x', CAST(TIME '04:05:06.98765432' AS TIME(8)),
                'y', CAST(TIME '09:08:07.65432198' AS TIME(8))
            )
            """
        )
        ins_rows = [
            tuple(r)
            for r in spark.sql(
                "SELECT id, typeof(s) AS ty, CAST(s AS STRING) AS s_str FROM nested_struct_time_ins ORDER BY id"
            ).collect()
        ]
        assert ins_rows == [
            (1, "struct<a:time(2),b:time(8)>", "{01:02:03.12, 12:34:56.78912345}"),
            (2, "struct<a:time(2),b:time(8)>", "{04:05:06.98, 09:08:07.65432198}"),
        ]
    finally:
        spark.sql("DROP TABLE IF EXISTS nested_struct_time_ins")


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail multi-file Parquet SampleParquet TIME(0..9) widening and Time32 append compatibility",
)
def test_multifile_parquet_time_widening_and_time32_upgrade_append(spark, tmp_path):
    import shutil

    def make_two_file_dir(name, sql1, sql2):
        s1 = tmp_path / f"{name}_1"
        s2 = tmp_path / f"{name}_2"
        dst = tmp_path / name
        dst.mkdir()
        spark.sql(sql1).write.parquet(str(s1))
        spark.sql(sql2).write.parquet(str(s2))
        for idx, src in enumerate([s1, s2]):
            part = next(p for p in src.iterdir() if p.suffix == ".parquet")
            shutil.copy2(part, dst / f"part-{idx:02d}.parquet")
        return dst

    # 1. TIME(6) + TIME(2) must widen to TIME(6) without silently truncating File 0's microseconds.
    d_6_2 = make_two_file_dir(
        "p6_p2",
        "SELECT 1 AS id, TIME '12:34:56.123456' AS t, named_struct('x', TIME '01:02:03.654321') AS st",
        "SELECT 2 AS id, CAST(TIME '12:34:56.12' AS TIME(2)) AS t, named_struct('x', CAST(TIME '01:02:03.65' AS TIME(2))) AS st",
    )
    sql_df = spark.sql(f"SELECT * FROM parquet.`{d_6_2}`")  # noqa: S608
    for df in [spark.read.parquet(str(d_6_2)), sql_df]:
        rows = [
            tuple(r)
            for r in df.selectExpr(
                "id", "CAST(t AS STRING) AS ts", "typeof(t) AS tp", "CAST(st.x AS STRING) AS sx", "typeof(st) AS stp"
            )
            .orderBy("id")
            .collect()
        ]
        assert rows == [
            (1, "12:34:56.123456", "time(6)", "01:02:03.654321", "struct<x:time(6)>"),
            (2, "12:34:56.12", "time(6)", "01:02:03.65", "struct<x:time(6)>"),
        ]

    # 2. TIME(9) + TIME(7) must widen to TIME(9) without silently truncating File 0's nanoseconds.
    d_9_7 = make_two_file_dir(
        "p9_p7",
        "SELECT 1 AS id, TIME '12:34:56.123456789' AS t",
        "SELECT 2 AS id, CAST(TIME '12:34:56.1234567' AS TIME(7)) AS t",
    )
    rows_9_7 = [
        tuple(r)
        for r in spark.read.parquet(str(d_9_7))
        .selectExpr("id", "CAST(t AS STRING) AS ts", "typeof(t) AS tp")
        .orderBy("id")
        .collect()
    ]
    assert rows_9_7 == [
        (1, "12:34:56.123456789", "time(9)"),
        (2, "12:34:56.1234567", "time(9)"),
    ]

    # 3. TIME(2) + TIME(4) and TIME(2) + TIME(8) widen cleanly on default spark.read.parquet.
    d_2_4 = make_two_file_dir(
        "p2_p4",
        "SELECT 1 AS id, CAST(TIME '12:34:56.12' AS TIME(2)) AS t",
        "SELECT 2 AS id, CAST(TIME '12:34:56.1234' AS TIME(4)) AS t",
    )
    rows_2_4 = [
        tuple(r)
        for r in spark.read.parquet(str(d_2_4))
        .selectExpr("id", "CAST(t AS STRING) AS ts", "typeof(t) AS tp")
        .orderBy("id")
        .collect()
    ]
    assert rows_2_4 == [
        (1, "12:34:56.12", "time(4)"),
        (2, "12:34:56.1234", "time(4)"),
    ]

    d_2_8 = make_two_file_dir(
        "p2_p8",
        "SELECT 1 AS id, CAST(TIME '12:34:56.12' AS TIME(2)) AS t",
        "SELECT 2 AS id, CAST(TIME '12:34:56.12345678' AS TIME(8)) AS t",
    )
    rows_2_8 = [
        tuple(r)
        for r in spark.read.parquet(str(d_2_8))
        .selectExpr("id", "CAST(t AS STRING) AS ts", "typeof(t) AS tp")
        .orderBy("id")
        .collect()
    ]
    assert rows_2_8 == [
        (1, "12:34:56.12", "time(8)"),
        (2, "12:34:56.12345678", "time(8)"),
    ]

    # 4. Legacy Time32(Millisecond) Parquet file + appended Time64(Microsecond) TIME(3) batch.
    upgrade_dir = tmp_path / "time32_upgrade"
    upgrade_dir.mkdir()
    ms_ticks = (12 * 3_600 + 34 * 60 + 56) * 1_000 + 789
    pq.write_table(
        pa.table({"id": pa.array([1], type=pa.int32()), "t3": pa.array([ms_ticks], type=pa.time32("ms"))}),
        upgrade_dir / "part-00-legacy.parquet",
    )
    spark.sql("SELECT 2 AS id, CAST(TIME '04:05:06.123' AS TIME(3)) AS t3").write.mode("append").parquet(
        str(upgrade_dir)
    )
    for reader in [spark.read, spark.read.option("mergeSchema", "true")]:
        rows_upg = [
            tuple(r)
            for r in reader.parquet(str(upgrade_dir))
            .selectExpr("id", "CAST(t3 AS STRING) AS s3", "typeof(t3) AS tp3")
            .orderBy("id")
            .collect()
        ]
        assert rows_upg == [
            (1, "12:34:56.789", "time(3)"),
            (2, "04:05:06.123", "time(3)"),
        ]


@pytest.mark.spark(skip_if_jvm=True, reason="Covers Sail DataFrame.to(schema) TIME(0..9) widening and narrowing")
def test_dataframe_to_schema_time_precisions(spark):
    df_up3 = spark.sql("SELECT CAST(TIME '12:34:56' AS TIME(0)) AS t").to(
        T.StructType([T.StructField("t", T.TimeType(3), True)])
    )
    assert df_up3.select("t").schema.simpleString() == "struct<t:time(3)>"
    assert [tuple(r) for r in df_up3.selectExpr("typeof(t)", "CAST(t AS STRING)").collect()] == [
        ("time(3)", "12:34:56")
    ]

    df_up9 = spark.sql("SELECT CAST(TIME '12:34:56' AS TIME(0)) AS t").to(
        T.StructType([T.StructField("t", T.TimeType(9), True)])
    )
    assert df_up9.select("t").schema.simpleString() == "struct<t:time(9)>"
    assert [tuple(r) for r in df_up9.selectExpr("typeof(t)", "CAST(t AS STRING)").collect()] == [
        ("time(9)", "12:34:56")
    ]

    df_narrow = spark.sql(
        "SELECT TIME '12:34:56.987654' AS t, named_struct('a', TIME '12:34:56.789', 'b', TIME '01:02:03.987654321') AS s"
    ).to(
        T.StructType(
            [
                T.StructField("t", T.TimeType(3), True),
                T.StructField(
                    "s",
                    T.StructType(
                        [
                            T.StructField("a", T.TimeType(1), True),
                            T.StructField("b", T.TimeType(7), True),
                        ]
                    ),
                    True,
                ),
            ]
        )
    )
    assert [
        tuple(r)
        for r in df_narrow.selectExpr("typeof(t)", "CAST(t AS STRING)", "typeof(s)", "CAST(s AS STRING)").collect()
    ] == [("time(3)", "12:34:56.987", "struct<a:time(1),b:time(7)>", "{12:34:56.7, 01:02:03.9876543}")]

    # Equal-arity nested struct drop+add projects strictly by field name rather than positionally.
    df_struct_proj = spark.sql("SELECT named_struct('x', 100, 'a', 200) AS s").to(
        T.StructType(
            [
                T.StructField(
                    "s",
                    T.StructType(
                        [
                            T.StructField("a", T.IntegerType(), True),
                            T.StructField("y", T.IntegerType(), True),
                        ]
                    ),
                    True,
                )
            ]
        )
    )
    assert [tuple(r) for r in df_struct_proj.selectExpr("s.a", "s.y").collect()] == [(200, None)]

    # Reordered nested struct fields match TIME(p) truncation by field name rather than positionally.
    df_struct_reorder = spark.sql(
        "SELECT named_struct('b', CAST(TIME '01:02:03' AS TIME(0)), 'a', TIME '12:34:56.789123') AS s"
    ).to(
        T.StructType(
            [
                T.StructField(
                    "s",
                    T.StructType(
                        [
                            T.StructField("a", T.TimeType(2), True),
                            T.StructField("b", T.TimeType(6), True),
                        ]
                    ),
                    True,
                )
            ]
        )
    )
    assert [
        tuple(r)
        for r in df_struct_reorder.selectExpr(
            "typeof(s)",
            "CAST(s.a AS STRING)",
            "CAST(s.b AS STRING)",
            "s.a = CAST(TIME '12:34:56.78' AS TIME(2))",
        ).collect()
    ] == [("struct<a:time(2),b:time(6)>", "12:34:56.78", "01:02:03", True)]

    # Preserves nested StructField metadata across Struct and Array<Struct> during TIME(p) truncation and widening.
    nested_with_meta = T.StructType(
        [
            T.StructField("b", T.IntegerType(), True, metadata={"comment": "keep_me"}),
            T.StructField("a", T.TimeType(3), True, metadata={"comment": "time_meta"}),
        ]
    )
    df_to_meta = spark.sql("SELECT named_struct('b', 42, 'a', TIME '12:34:56.789') AS s").to(
        T.StructType([T.StructField("s", nested_with_meta, True)])
    )
    assert df_to_meta.schema["s"].dataType["b"].metadata == {"comment": "keep_me"}
    assert df_to_meta.schema["s"].dataType["a"].metadata == {"comment": "time_meta"}
    assert df_to_meta.select("s.b").schema["b"].metadata == {"comment": "keep_me"}
    assert [tuple(r) for r in df_to_meta.selectExpr("s.b", "typeof(s.a)", "CAST(s.a AS STRING)").collect()] == [
        (42, "time(3)", "12:34:56.789")
    ]

    df_to_arr_meta = spark.sql("SELECT array(named_struct('b', 42, 'a', TIME '12:34:56.789123')) AS arr").to(
        T.StructType([T.StructField("arr", T.ArrayType(nested_with_meta, True), True)])
    )
    arr_elem = df_to_arr_meta.schema["arr"].dataType.elementType
    assert arr_elem["b"].metadata == {"comment": "keep_me"}
    assert arr_elem["a"].metadata == {"comment": "time_meta"}
    assert [
        tuple(r)
        for r in df_to_arr_meta.selectExpr("arr[0].b", "typeof(arr[0].a)", "CAST(arr[0].a AS STRING)").collect()
    ] == [(42, "time(3)", "12:34:56.789")]

    df_to_mixed_meta = spark.sql(
        "SELECT named_struct('w', CAST(TIME '01:02:03.45' AS TIME(2)), 'n', TIME '12:34:56.789123') AS s"
    ).to(
        T.StructType(
            [
                T.StructField(
                    "s",
                    T.StructType(
                        [
                            T.StructField("w", T.TimeType(6), True, metadata={"comment": "widened"}),
                            T.StructField("n", T.TimeType(3), True, metadata={"comment": "narrowed"}),
                        ]
                    ),
                    True,
                    metadata={"comment": "top_s"},
                )
            ]
        )
    )
    assert df_to_mixed_meta.schema["s"].metadata == {"comment": "top_s"}
    assert df_to_mixed_meta.schema["s"].dataType["w"].metadata == {"comment": "widened"}
    assert df_to_mixed_meta.schema["s"].dataType["n"].metadata == {"comment": "narrowed"}
    assert [
        tuple(r)
        for r in df_to_mixed_meta.selectExpr("typeof(s)", "CAST(s.w AS STRING)", "CAST(s.n AS STRING)").collect()
    ] == [("struct<w:time(6),n:time(3)>", "01:02:03.45", "12:34:56.789")]


def test_cast_nested_struct_preserves_field_metadata_on_time_truncation(spark):
    nested_struct = T.StructType(
        [
            T.StructField("b", T.IntegerType(), True, metadata={"comment": "keep_me"}),
            T.StructField("a", T.TimeType(3), True, metadata={"comment": "time_meta"}),
        ]
    )
    df_cast = (
        spark.range(1)
        .selectExpr("named_struct('b', CAST(id + 42 AS INT), 'a', TIME '12:34:56.789123') AS s")
        .select(F.col("s").cast(nested_struct).alias("s"))
    )
    assert df_cast.schema["s"].dataType["b"].metadata == {"comment": "keep_me"}
    assert df_cast.schema["s"].dataType["a"].metadata == {"comment": "time_meta"}
    assert df_cast.select("s.b").schema["b"].metadata == {"comment": "keep_me"}
    assert [tuple(r) for r in df_cast.selectExpr("s.b", "typeof(s.a)", "CAST(s.a AS STRING)").collect()] == [
        (42, "time(3)", "12:34:56.789")
    ]

    df_arr_cast = spark.sql("SELECT array(named_struct('b', 42, 'a', TIME '12:34:56.789123')) AS arr").select(
        F.col("arr").cast(T.ArrayType(nested_struct, True)).alias("arr")
    )
    arr_elem = df_arr_cast.schema["arr"].dataType.elementType
    assert arr_elem["b"].metadata == {"comment": "keep_me"}
    assert arr_elem["a"].metadata == {"comment": "time_meta"}
    assert [
        tuple(r) for r in df_arr_cast.selectExpr("arr[0].b", "typeof(arr[0].a)", "CAST(arr[0].a AS STRING)").collect()
    ] == [(42, "time(3)", "12:34:56.789")]


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Exercises raw Spark Connect NAFill and NAReplace TIME(p) literal precision metadata handling",
)
def test_spark_connect_na_fill_and_replace_preserve_time_precision(spark):
    import pyspark.sql.connect.proto as pb2
    from pyspark.sql.connect.dataframe import DataFrame as ConnectDataFrame
    from pyspark.sql.connect.plan import LogicalPlan

    class RawProtoPlan(LogicalPlan):
        def __init__(self, rel):
            super().__init__(None)
            self._rel = rel

        def plan(self, _session):
            return self._rel

    def time_lit(h, m, s, nanos_frac, precision):
        lit = pb2.Expression.Literal()
        lit.time.nano = (h * 3600 + m * 60 + s) * 1_000_000_000 + nanos_frac
        lit.time.precision = precision
        return lit

    df = spark.sql(
        """
        SELECT * FROM VALUES
          (1, CAST(NULL AS TIME(3)), CAST(NULL AS TIME(6)), CAST(NULL AS TIME(8))),
          (2, CAST(TIME '12:34:56.123' AS TIME(3)), TIME '12:34:56.123456', CAST(TIME '12:34:56.12345678' AS TIME(8)))
        AS v(id, t3, t6, t8)
        """
    )
    in_rel = df._plan.plan(spark._client)  # noqa: SLF001

    null_lit = pb2.Expression.Literal(null=pb2.DataType(null=pb2.DataType.NULL()))
    t3_fill = time_lit(4, 5, 6, 789_000_000, 3)
    t3_old = time_lit(12, 34, 56, 123_000_000, 3)
    t8_fill = time_lit(4, 5, 6, 789_123_450, 8)
    t8_old = time_lit(12, 34, 56, 123_456_780, 8)

    fill_t3 = ConnectDataFrame(RawProtoPlan(pb2.Relation(fill_na=pb2.NAFill(input=in_rel, values=[t3_fill]))), spark)
    assert [
        tuple(r)
        for r in fill_t3.selectExpr(
            "id", "typeof(t3)", "CAST(t3 AS STRING)", "typeof(t6)", "CAST(t6 AS STRING)", "typeof(t8)"
        )
        .orderBy("id")
        .collect()
    ] == [
        (1, "time(3)", "04:05:06.789", "time(6)", None, "time(8)"),
        (2, "time(3)", "12:34:56.123", "time(6)", "12:34:56.123456", "time(8)"),
    ]

    fill_null = ConnectDataFrame(RawProtoPlan(pb2.Relation(fill_na=pb2.NAFill(input=in_rel, values=[null_lit]))), spark)
    assert [
        tuple(r) for r in fill_null.selectExpr("id", "typeof(t3)", "typeof(t6)", "typeof(t8)").orderBy("id").collect()
    ] == [
        (1, "time(3)", "time(6)", "time(8)"),
        (2, "time(3)", "time(6)", "time(8)"),
    ]

    fill_t8 = ConnectDataFrame(RawProtoPlan(pb2.Relation(fill_na=pb2.NAFill(input=in_rel, values=[t8_fill]))), spark)
    assert [
        tuple(r)
        for r in fill_t8.selectExpr("id", "typeof(t3)", "typeof(t8)", "CAST(t8 AS STRING)").orderBy("id").collect()
    ] == [
        (1, "time(3)", "time(8)", "04:05:06.78912345"),
        (2, "time(3)", "time(8)", "12:34:56.12345678"),
    ]

    rep_t3 = ConnectDataFrame(
        RawProtoPlan(
            pb2.Relation(
                replace=pb2.NAReplace(
                    input=in_rel,
                    replacements=[
                        pb2.NAReplace.Replacement(old_value=t3_old, new_value=t3_fill),
                        pb2.NAReplace.Replacement(old_value=t8_old, new_value=t8_fill),
                    ],
                )
            )
        ),
        spark,
    )
    assert [
        tuple(r)
        for r in rep_t3.selectExpr(
            "id",
            "typeof(t3)",
            "CAST(t3 AS STRING)",
            "typeof(t6)",
            "CAST(t6 AS STRING)",
            "typeof(t8)",
            "CAST(t8 AS STRING)",
        )
        .orderBy("id")
        .collect()
    ] == [
        (1, "time(3)", None, "time(6)", None, "time(8)", None),
        (2, "time(3)", "04:05:06.789", "time(6)", "12:34:56.123456", "time(8)", "04:05:06.78912345"),
    ]

    # Replacing a non-nullable TIME(2) column with NULL must update nullability cleanly while preserving TIME(2).
    df_nn = spark.sql("SELECT CAST(TIME '01:02:03.45' AS TIME(2)) AS t2")
    t2_old = time_lit(1, 2, 3, 450_000_000, 2)
    rep_null = ConnectDataFrame(
        RawProtoPlan(
            pb2.Relation(
                replace=pb2.NAReplace(
                    input=df_nn._plan.plan(spark._client),  # noqa: SLF001
                    replacements=[pb2.NAReplace.Replacement(old_value=t2_old, new_value=null_lit)],
                )
            )
        ),
        spark,
    )
    assert [tuple(r) for r in rep_null.selectExpr("typeof(t2)", "CAST(t2 AS STRING)").collect()] == [("time(2)", None)]


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="SPARK-62223: JVM Spark 4.3.0 Connect LiteralExpression rejects non-6 TimeType(p) elements",
)
def test_spark_connect_array_struct_and_null_container_time_literals(spark):
    import pyspark.sql.connect.proto as pb2
    from pyspark.sql.connect.column import Column as ConnectColumn
    from pyspark.sql.connect.expressions import Expression, LiteralExpression
    from pyspark.sql.connect.types import pyspark_types_to_proto_types

    class RawProtoExpr(Expression):
        def __init__(self, proto_expr):
            super().__init__()
            self._p = proto_expr

        def to_plan(self, _session):
            return self._p

    a0 = ConnectColumn(LiteralExpression([datetime.time(12, 34, 56)], T.ArrayType(T.TimeType(0))))
    a3 = ConnectColumn(LiteralExpression([datetime.time(12, 34, 56, 789000)], T.ArrayType(T.TimeType(3))))
    a0_empty = ConnectColumn(LiteralExpression([], T.ArrayType(T.TimeType(2))))
    a0_null = ConnectColumn(LiteralExpression(None, T.ArrayType(T.TimeType(0))))
    m_null = ConnectColumn(
        RawProtoExpr(
            pb2.Expression(
                literal=pb2.Expression.Literal(
                    null=pyspark_types_to_proto_types(T.MapType(T.StringType(), T.TimeType(3)))
                )
            )
        )
    )

    df_arr = spark.range(1).select(
        a0.alias("a0"),
        a3.alias("a3"),
        a0_empty.alias("a2_empty"),
        a0_null.alias("a0_null"),
        m_null.alias("m_null"),
    )
    assert df_arr.schema == T.StructType(
        [
            T.StructField("a0", T.ArrayType(T.TimeType(0), True), False),
            T.StructField("a3", T.ArrayType(T.TimeType(3), True), False),
            T.StructField("a2_empty", T.ArrayType(T.TimeType(2), True), False),
            T.StructField("a0_null", T.ArrayType(T.TimeType(0), True), True),
            T.StructField("m_null", T.MapType(T.StringType(), T.TimeType(3), True), True),
        ]
    )
    row = df_arr.selectExpr(
        "typeof(a0) AS tp0",
        "typeof(a3) AS tp3",
        "typeof(a2_empty) AS tp2",
        "typeof(a0_null) AS tpn0",
        "typeof(m_null) AS tpm",
        "a0_null IS NULL AS n_arr",
        "m_null IS NULL AS n_map",
    ).collect()[0]
    assert tuple(row) == (
        "array<time(0)>",
        "array<time(3)>",
        "array<time(2)>",
        "array<time(0)>",
        "map<string,time(3)>",
        True,
        True,
    )

    assert (
        spark.sql("SELECT MAP(ARRAY(CAST(TIME '12:34:56' AS TIME(0))), 42) AS m").select(F.col("m")[a0]).collect()[0][0]
        == 42
    )
    assert (
        spark.sql("SELECT MAP(ARRAY(CAST(TIME '12:34:56.789' AS TIME(3))), 99) AS m")
        .select(F.col("m")[a3])
        .collect()[0][0]
        == 99
    )

    # Raw Spark Connect Struct literal containing TimeType(0) and ArrayType(TimeType(8))
    st = T.StructType(
        [
            T.StructField("a", T.TimeType(0)),
            T.StructField("arr", T.ArrayType(T.TimeType(8))),
        ]
    )
    pe = pb2.Expression()
    pe.literal.struct.struct_type.CopyFrom(pyspark_types_to_proto_types(st))
    e0 = pe.literal.struct.elements.add()
    e0.time.nano = 45_296_987_654_000
    e0.time.precision = 0
    e1 = pe.literal.struct.elements.add()
    e1.array.element_type.CopyFrom(pyspark_types_to_proto_types(T.TimeType(8)))
    ae = e1.array.elements.add()
    ae.time.nano = 45_296_123_456_789
    ae.time.precision = 8

    df_s = spark.range(1).select(ConnectColumn(RawProtoExpr(pe)).alias("s"))
    s_row = df_s.selectExpr(
        "typeof(s) AS tp", "CAST(s.a AS STRING) AS sa", "CAST(s.arr[0] AS STRING) AS sarr"
    ).collect()[0]
    assert tuple(s_row) == ("struct<a:time(0),arr:array<time(8)>>", "12:34:56", "12:34:56.12345678")

    # ArrayType(TimeType(8)) mixing default-precision Time(p=6) and Null elements
    arr_t8_mix = pb2.Expression()
    arr_t8_mix.literal.data_type.CopyFrom(pyspark_types_to_proto_types(T.ArrayType(T.TimeType(8), True)))
    arr_t8_mix.literal.array.element_type.CopyFrom(pyspark_types_to_proto_types(T.TimeType(8)))
    m0 = arr_t8_mix.literal.array.elements.add()
    m0.time.nano = 45_296_123_456_789  # precision omitted -> proto default 6 (Time64(Microsecond))
    m1 = arr_t8_mix.literal.array.elements.add()
    m1.null.null.SetInParent()

    # ArrayType(StructType([StructField("t", TimeType(0))])) mixing Struct(t=Time(6)) and Null
    st_t0 = T.StructType([T.StructField("t", T.TimeType(0), True)])
    arr_st_t0_mix = pb2.Expression()
    arr_st_t0_mix.literal.data_type.CopyFrom(pyspark_types_to_proto_types(T.ArrayType(st_t0, True)))
    arr_st_t0_mix.literal.array.element_type.CopyFrom(pyspark_types_to_proto_types(st_t0))
    sm0 = arr_st_t0_mix.literal.array.elements.add()
    sm0.struct.struct_type.CopyFrom(pyspark_types_to_proto_types(T.StructType([T.StructField("t", T.TimeType(6))])))
    sm0_f = sm0.struct.elements.add()
    sm0_f.time.nano = 45_296_987_654_000
    sm1 = arr_st_t0_mix.literal.array.elements.add()
    sm1.null.null.SetInParent()

    # MapType(TimeType(2), StructType([StructField("t", TimeType(0))])) mixing Time(6)/Time(8) keys and Struct(t=Time(6))/Null values
    map_mix = pb2.Expression()
    map_mix.literal.data_type.CopyFrom(pyspark_types_to_proto_types(T.MapType(T.TimeType(2), st_t0, True)))
    map_mix.literal.map.key_type.CopyFrom(pyspark_types_to_proto_types(T.TimeType(2)))
    map_mix.literal.map.value_type.CopyFrom(pyspark_types_to_proto_types(st_t0))
    mk0 = map_mix.literal.map.keys.add()
    mk0.time.nano = 45_296_129_000_000  # default p=6 -> truncated to 12:34:56.12
    mk1 = map_mix.literal.map.keys.add()
    mk1.time.nano = 45_297_987_654_320
    mk1.time.precision = 8  # Time64(Nanosecond) -> cast & truncated to 12:34:57.98
    mv0 = map_mix.literal.map.values.add()
    mv0.CopyFrom(sm0)
    mv1 = map_mix.literal.map.values.add()
    mv1.null.null.SetInParent()

    df_mix = spark.range(1).select(
        ConnectColumn(RawProtoExpr(arr_t8_mix)).alias("at8"),
        ConnectColumn(RawProtoExpr(arr_st_t0_mix)).alias("ast0"),
        ConnectColumn(RawProtoExpr(map_mix)).alias("mp"),
    )
    mix_row = df_mix.selectExpr(
        "typeof(at8) AS tp_at8",
        "CAST(at8[0] AS STRING) AS at8_0",
        "at8[1] IS NULL AS at8_1_null",
        "typeof(ast0) AS tp_ast0",
        "CAST(ast0[0].t AS STRING) AS ast0_0",
        "ast0[1] IS NULL AS ast0_1_null",
        "typeof(mp) AS tp_mp",
        "CAST(mp[CAST(TIME '12:34:56.12' AS TIME(2))].t AS STRING) AS mp_v0",
        "mp[CAST(TIME '12:34:57.98' AS TIME(2))] IS NULL AS mp_v1_null",
    ).collect()[0]
    assert tuple(mix_row) == (
        "array<time(8)>",
        "12:34:56.123456",
        True,
        "array<struct<t:time(0)>>",
        "12:34:56",
        True,
        "map<time(2),struct<t:time(0)>>",
        "12:34:56",
        True,
    )

    with pytest.raises(Exception, match=r"(?i)FixedSizeList length"):
        spark.sql("SELECT variant_get(parse_json('null'), '$', 'FixedSizeList(-1, Int32)')").collect()


def test_parameterized_sql_preserves_time_and_interval_metadata(spark):
    from pyspark.sql.connect.column import Column as ConnectColumn
    from pyspark.sql.connect.expressions import LiteralExpression

    null_t0 = ConnectColumn(LiteralExpression(None, T.TimeType(0)))
    null_t3 = ConnectColumn(LiteralExpression(None, T.TimeType(3)))

    df_null = spark.sql(
        "SELECT :n0 AS c0, :n3 AS c3, typeof(:n0) AS tp0, typeof(:n3) AS tp3",
        args={"n0": null_t0, "n3": null_t3},
    )
    assert df_null.schema["c0"].dataType == T.TimeType(0)
    assert df_null.schema["c3"].dataType == T.TimeType(3)
    assert tuple(df_null.collect()[0]) == (None, None, "time(0)", "time(3)")

    assert (
        spark.sql(
            "SELECT m[:k] AS val FROM (SELECT MAP(CAST(TIME '12:34:56' AS TIME(0)), 42) AS m)",
            args={"k": null_t0},
        ).collect()[0][0]
        is None
    )

    df_expr = spark.sql(
        "SELECT :t7 AS c7, :t8 AS c8, typeof(:t7) AS tp7, typeof(:t8) AS tp8",
        args={
            "t7": F.expr("TIME '12:34:56.1234567'"),
            "t8": F.expr("TIME '12:34:56.12345678'"),
        },
    )
    assert df_expr.schema["c7"].dataType == T.TimeType(7)
    assert df_expr.schema["c8"].dataType == T.TimeType(8)
    assert tuple(df_expr.selectExpr("CAST(c7 AS STRING)", "CAST(c8 AS STRING)", "tp7", "tp8").collect()[0]) == (
        "12:34:56.1234567",
        "12:34:56.12345678",
        "time(7)",
        "time(8)",
    )
    assert (
        spark.sql(
            "SELECT m[:k] AS val FROM (SELECT MAP(CAST(TIME '12:34:56.1234567' AS TIME(7)), 42) AS m)",
            args={"k": F.expr("TIME '12:34:56.1234567'")},
        ).collect()[0][0]
        == 42
    )

    df_pos = spark.sql(
        "WITH cte AS (SELECT ? AS t0, ? AS iv) SELECT t0, typeof(t0) AS tp0, iv, CAST(iv AS STRING) AS iv_s FROM cte UNION ALL SELECT t0, typeof(t0), iv, CAST(iv AS STRING) FROM cte",
        args=[
            F.expr("CAST(TIME '12:34:56' AS TIME(0))"),
            F.expr("INTERVAL '01:02' HOUR TO MINUTE"),
        ],
    )
    assert df_pos.schema["t0"].dataType == T.TimeType(0)
    assert df_pos.schema["iv"].dataType == T.DayTimeIntervalType(
        T.DayTimeIntervalType.HOUR, T.DayTimeIntervalType.MINUTE
    )
    pos_rows = df_pos.selectExpr("tp0", "CAST(t0 AS STRING)", "iv_s").collect()
    assert [tuple(r) for r in pos_rows] == [
        ("time(0)", "12:34:56", "INTERVAL '01:02' HOUR TO MINUTE"),
        ("time(0)", "12:34:56", "INTERVAL '01:02' HOUR TO MINUTE"),
    ]


def test_persistent_view_catalog_list_columns_preserves_time_precision(spark):
    view_name = "test_persistent_view_list_cols_time"
    spark.sql(f"DROP VIEW IF EXISTS {view_name}")
    try:
        spark.sql(
            f"""
            CREATE VIEW {view_name} AS
            SELECT
              CAST(TIME '12:34:56' AS TIME(0)) AS t0,
              CAST(TIME '12:34:56.789' AS TIME(3)) AS t3,
              TIME '12:34:56.789123' AS t6,
              CAST(TIME '12:34:56.78912345' AS TIME(8)) AS t8
            """
        )
        cols = [(c.name, c.dataType) for c in spark.catalog.listColumns(view_name)]
        assert cols == [("t0", "time(0)"), ("t3", "time(3)"), ("t6", "time(6)"), ("t8", "time(8)")]
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {view_name}")


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="SPARK-62223: JVM Spark 4.3.0 Arrow/Connect Python UDF serializer rejects non-6 TimeType(p)",
)
def test_python_udfs_preserve_time_precision_and_truncate_values(spark):
    for p, expected_str in [(0, "12:34:56"), (2, "12:34:56.78"), (3, "12:34:56.789")]:
        u_top = F.udf(lambda _x: datetime.time(12, 34, 56, 789123), T.TimeType(p))
        df_top = spark.range(1).select(u_top(F.col("id")).alias("t"))
        assert df_top.schema["t"].dataType == T.TimeType(p)
        r_top = df_top.selectExpr("typeof(t)", "CAST(t AS STRING)").collect()[0]
        assert tuple(r_top) == (f"time({p})", expected_str)

        st = T.StructType([T.StructField("t", T.TimeType(p))])
        u_st = F.udf(lambda _x: (datetime.time(12, 34, 56, 789123),), st)
        df_st = spark.range(1).select(u_st(F.col("id")).alias("s"))
        assert df_st.schema["s"].dataType == st
        r_st = df_st.selectExpr(
            "typeof(s)",
            "CAST(s.t AS STRING)",
            f"s = NAMED_STRUCT('t', CAST(TIME '{expected_str}' AS TIME({p})))",
        ).collect()[0]
        assert tuple(r_st) == (f"struct<t:time({p})>", expected_str, True)

        at = T.ArrayType(T.TimeType(p))
        u_arr = F.udf(lambda _x: [datetime.time(12, 34, 56, 789123)], at)
        df_arr = spark.range(1).select(u_arr(F.col("id")).alias("a"))
        assert df_arr.schema["a"].dataType == at
        r_arr = df_arr.selectExpr(
            "typeof(a)",
            "CAST(a[0] AS STRING)",
            f"a = ARRAY(CAST(TIME '{expected_str}' AS TIME({p})))",
        ).collect()[0]
        assert tuple(r_arr) == (f"array<time({p})>", expected_str, True)

    # Registered SQL Python UDF returning TimeType(0)
    spark.udf.register("reg_udf_time0", lambda _x: datetime.time(12, 34, 56, 789123), T.TimeType(0))
    df_reg = spark.sql("SELECT reg_udf_time0(1) AS t")
    assert df_reg.schema["t"].dataType == T.TimeType(0)
    assert tuple(df_reg.selectExpr("typeof(t)", "CAST(t AS STRING)").collect()[0]) == ("time(0)", "12:34:56")

    # Arrow-native UDF returning TimeType(7) from pa.time64("ns")
    ns_val = (12 * 3600 + 34 * 60 + 56) * 1_000_000_000 + 987_654_321

    @F.arrow_udf(T.TimeType(7))
    def arrow_time7(arr: pa.Array) -> pa.Array:
        return pa.array([ns_val] * len(arr), type=pa.time64("ns"))

    df_arrow_udf = spark.range(2).select(arrow_time7(F.col("id")).alias("t7"))
    assert df_arrow_udf.schema["t7"].dataType == T.TimeType(7)
    assert [tuple(r) for r in df_arrow_udf.selectExpr("typeof(t7)", "CAST(t7 AS STRING)").collect()] == [
        ("time(7)", "12:34:56.9876543"),
        ("time(7)", "12:34:56.9876543"),
    ]

    # Grouped map applyInArrow returning TimeType(2) and TimeType(7)
    out_schema = T.StructType(
        [
            T.StructField("k", T.LongType(), True),
            T.StructField("t2", T.TimeType(2), True),
            T.StructField("t7", T.TimeType(7), True),
        ]
    )

    def group_arrow(table: pa.Table) -> pa.Table:
        n = table.num_rows
        return pa.table(
            {
                "k": table.column("id"),
                "t2": pa.array([ns_val] * n, type=pa.time64("ns")),
                "t7": pa.array([ns_val] * n, type=pa.time64("ns")),
            }
        )

    df_gmap = spark.range(1).groupBy("id").applyInArrow(group_arrow, schema=out_schema)
    assert df_gmap.schema == out_schema
    assert tuple(
        df_gmap.selectExpr("typeof(t2)", "CAST(t2 AS STRING)", "typeof(t7)", "CAST(t7 AS STRING)").collect()[0]
    ) == ("time(2)", "12:34:56.98", "time(7)", "12:34:56.9876543")


def test_lateral_python_udtf_preserves_passthrough_time_and_interval_metadata(spark):
    @F.udtf(returnType="u INT")
    class RowEchoUdtf:
        def eval(self, x: int):
            yield (x * 10,)

    @F.udtf(returnType="u BIGINT", useArrow=True)
    class UseArrowEchoUdtf:
        def eval(self, x: int):
            yield (x + 100,)

    @F.arrow_udtf(returnType="u BIGINT")
    class ArrowBatchEchoUdtf:
        def eval(self, xs: pa.Array):
            yield pa.table({"u": pa.array([int(v.as_py()) + 200 for v in xs], type=pa.int64())})

    spark.udtf.register("row_echo_time_udtf", RowEchoUdtf)
    spark.udtf.register("use_arrow_echo_time_udtf", UseArrowEchoUdtf)
    spark.udtf.register("arrow_batch_echo_time_udtf", ArrowBatchEchoUdtf)

    for udtf_name, expected_u in [
        ("row_echo_time_udtf", 10),
        ("use_arrow_echo_time_udtf", 101),
        ("arrow_batch_echo_time_udtf", 201),
    ]:
        df = spark.sql(
            f"""
            SELECT p0, p2, p3, p6, st, iv, u.u
            FROM (
                SELECT
                    1 AS id,
                    CAST(TIME '01:02:03' AS TIME(0)) AS p0,
                    CAST(TIME '01:02:03.45' AS TIME(2)) AS p2,
                    CAST(TIME '01:02:03.456' AS TIME(3)) AS p3,
                    TIME '01:02:03.456789' AS p6,
                    NAMED_STRUCT('t3', CAST(TIME '12:34:56.789' AS TIME(3))) AS st,
                    INTERVAL '5' HOUR AS iv
            ) t,
            LATERAL {udtf_name}(t.id) u
            """  # noqa: S608
        )
        assert df.dtypes == [
            ("p0", "time(0)"),
            ("p2", "time(2)"),
            ("p3", "time(3)"),
            ("p6", "time(6)"),
            ("st", "struct<t3:time(3)>"),
            ("iv", "interval hour"),
            ("u", "int" if udtf_name == "row_echo_time_udtf" else "bigint"),
        ]
        row = df.selectExpr(
            "typeof(p0)",
            "CAST(p0 AS STRING)",
            "typeof(p2)",
            "CAST(p2 AS STRING)",
            "typeof(p3)",
            "CAST(p3 AS STRING)",
            "typeof(st)",
            "CAST(st.t3 AS STRING)",
            "CAST(iv AS STRING)",
            "u",
        ).collect()[0]
        assert tuple(row) == (
            "time(0)",
            "01:02:03",
            "time(2)",
            "01:02:03.45",
            "time(3)",
            "01:02:03.456",
            "struct<t3:time(3)>",
            "12:34:56.789",
            "INTERVAL '05' HOUR",
            expected_u,
        )


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Tests Sail TIME(7) passthrough and PySparkUdtf protobuf serialization in SAIL_MODE=local-cluster",
)
def test_lateral_python_udtf_passthrough_time_metadata_local_cluster():
    @F.udtf(returnType="u INT")
    class ClusterEchoUdtf:
        def eval(self, x: int):
            yield (x + 1,)

    with (
        spark_connect_server(envs={"SAIL_MODE": "local-cluster"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        cluster_spark = sessions.create()
        cluster_spark.conf.set("spark.sql.timeType.enabled", "true")
        cluster_spark.udtf.register("cluster_echo_time_udtf", ClusterEchoUdtf)
        (
            cluster_spark.range(0, 2, 1, 2)
            .selectExpr(
                "CAST(id AS INT) AS id",
                "CAST(TIME '01:02:03' AS TIME(0)) AS p0",
                "CAST(TIME '01:02:03.456' AS TIME(3)) AS p3",
                "CAST(TIME '12:34:56.123456789' AS TIME(7)) AS p7",
                "INTERVAL '02:03' HOUR TO MINUTE AS iv",
            )
            .repartition(2, "id")
            .createOrReplaceTempView("cluster_udtf_src")
        )
        df = cluster_spark.sql(
            """
            SELECT p0, p3, p7, iv, u.u
            FROM cluster_udtf_src t,
            LATERAL cluster_echo_time_udtf(t.id) u
            """
        )
        assert df.dtypes == [
            ("p0", "time(0)"),
            ("p3", "time(3)"),
            ("p7", "time(7)"),
            ("iv", "interval hour to minute"),
            ("u", "int"),
        ]
        rows = (
            df.selectExpr(
                "u",
                "typeof(p0) AS ty0",
                "CAST(p0 AS STRING) AS s0",
                "typeof(p3) AS ty3",
                "CAST(p3 AS STRING) AS s3",
                "typeof(p7) AS ty7",
                "CAST(p7 AS STRING) AS s7",
                "CAST(iv AS STRING) AS s_iv",
            )
            .orderBy("u")
            .collect()
        )
        assert [tuple(r) for r in rows] == [
            (
                1,
                "time(0)",
                "01:02:03",
                "time(3)",
                "01:02:03.456",
                "time(7)",
                "12:34:56.1234567",
                "INTERVAL '02:03' HOUR TO MINUTE",
            ),
            (
                2,
                "time(0)",
                "01:02:03",
                "time(3)",
                "01:02:03.456",
                "time(7)",
                "12:34:56.1234567",
                "INTERVAL '02:03' HOUR TO MINUTE",
            ),
        ]


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail TIME(0..9) multi-row INSERT INTO VALUES mixing DEFAULT across all 10 precisions",
)
def test_insert_values_default_all_time_precisions(spark, tmp_path):
    expected_def = [
        "09:30:45",
        "09:30:45.1",
        "09:30:45.12",
        "09:30:45.123",
        "09:30:45.1234",
        "09:30:45.12345",
        "09:30:45.123456",
        "09:30:45.1234567",
        "09:30:45.12345678",
        "09:30:45.123456789",
    ]
    expected_lit = [
        "12:34:56",
        "12:34:56.9",
        "12:34:56.98",
        "12:34:56.987",
        "12:34:56.9876",
        "12:34:56.98765",
        "12:34:56.987654",
        "12:34:56.9876543",
        "12:34:56.98765432",
        "12:34:56.987654321",
    ]
    for p in range(10):
        loc = (tmp_path / f"insert_def_time_p{p}").as_posix()
        try:
            spark.sql("DROP TABLE IF EXISTS insert_def_time_tbl")
            spark.sql(
                f"CREATE TABLE insert_def_time_tbl ("
                f"  id INT, "
                f"  t_imp TIME({p}), "
                f"  t_exp TIME({p}) DEFAULT TIME '09:30:45.123456789'"
                f") USING parquet LOCATION '{loc}'"
            )
            spark.sql(
                f"""
                INSERT INTO insert_def_time_tbl VALUES
                  (1, DEFAULT, DEFAULT),
                  (2, CAST(TIME '12:34:56.987654321' AS TIME({p})), TIME '12:34:56.987654321')
                """  # noqa: S608
            )
            rows = spark.sql(
                "SELECT id, typeof(t_imp), CAST(t_imp AS STRING), typeof(t_exp), CAST(t_exp AS STRING) "
                "FROM insert_def_time_tbl ORDER BY id"
            ).collect()
            assert [tuple(r) for r in rows] == [
                (1, f"time({p})", None, f"time({p})", expected_def[p]),
                (2, f"time({p})", expected_lit[p], f"time({p})", expected_lit[p]),
            ]
        finally:
            spark.sql("DROP TABLE IF EXISTS insert_def_time_tbl")


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail Arrow Timestamp(s|ms|us|ns, tz) extreme i64 and Dictionary/REE casts to TIME(0..9)",
)
def test_timestamp_all_units_extreme_i64_to_time_no_overflow(spark, tmp_path):
    from pyspark.sql.connect.dataframe import DataFrame
    from pyspark.sql.connect.plan import LocalRelation

    orig_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        # 2262-04-11 20:00:00.123456789Z -> 2262-04-12 05:00:00.123456789 in Asia/Tokyo (+09:00)
        # 1677-09-21 04:13:20.123456789Z -> 1677-09-20 20:20:22.123456789 in America/Los_Angeles (-07:52:58 LMT)
        hi_ns = 9_223_358_400_123_456_789
        lo_ns = -9_223_357_599_876_543_211

        tokyo_path = tmp_path / "tokyo_extreme_ns.arrow"
        tokyo_dict = pa.DictionaryArray.from_arrays(
            pa.array([0, None], type=pa.int32()),
            pa.array([hi_ns], type=pa.timestamp("ns", tz="Asia/Tokyo")),
        )
        tokyo_ree = pa.RunEndEncodedArray.from_arrays(
            pa.array([1, 2], type=pa.int32()),
            pa.array([hi_ns, None], type=pa.timestamp("ns", tz="Asia/Tokyo")),
        )
        tokyo_schema = pa.schema(
            [
                pa.field("id", pa.int32(), nullable=False),
                pa.field("ts_ns", pa.timestamp("ns", tz="Asia/Tokyo")),
                pa.field("ts_dict", tokyo_dict.type),
                pa.field("ts_ree", tokyo_ree.type),
            ]
        )
        with pa_ipc.new_file(tokyo_path, tokyo_schema) as w:
            w.write_batch(
                pa.record_batch(
                    [
                        pa.array([1, 2], type=pa.int32()),
                        pa.array([hi_ns, None], type=pa.timestamp("ns", tz="Asia/Tokyo")),
                        tokyo_dict,
                        tokyo_ree,
                    ],
                    schema=tokyo_schema,
                )
            )

        la_path = tmp_path / "la_extreme_ns.arrow"
        la_schema = pa.schema([("ts_ns", pa.timestamp("ns", tz="America/Los_Angeles"))])
        with pa_ipc.new_file(la_path, la_schema) as w:
            w.write_table(pa.table({"ts_ns": pa.array([lo_ns], type=pa.timestamp("ns", tz="America/Los_Angeles"))}))

        # Wide-year Microsecond / Millisecond / Second timestamps beyond Chrono's +-262,142-year bound
        wide_us = 100_000_000 * 86_400 * 1_000_000 + (3 * 3600 + 4 * 60 + 5) * 1_000_000 + 678_901
        wide_ms = -10_000_000_000_000 * 86_400 + (14 * 3600 + 25 * 60 + 36) * 1_000 + 789
        wide_s = 50_000_000_000 * 86_400 + (21 * 3600 + 22 * 60 + 23)
        raw_wide_tbl = pa.table(
            {
                "ts_us": pa.array([wide_us], type=pa.timestamp("us", tz="UTC")),
                "ts_ms": pa.array([wide_ms], type=pa.timestamp("ms", tz="UTC")),
                "ts_s": pa.array([wide_s], type=pa.timestamp("s", tz="UTC")),
            }
        )

        spark.read.format("arrow").load(str(tokyo_path)).createOrReplaceTempView("v_tokyo_ext")
        spark.sql("SET TIME ZONE 'Asia/Tokyo'")
        tokyo_rows = spark.sql(
            "SELECT id, "
            "CAST(CAST(ts_ns AS TIME(0)) AS STRING) AS t0, "
            "CAST(CAST(ts_ns AS TIME(3)) AS STRING) AS t3, "
            "CAST(CAST(ts_ns AS TIME(6)) AS STRING) AS t6, "
            "CAST(CAST(ts_ns AS TIME(9)) AS STRING) AS t9, "
            "CAST(TRY_CAST(ts_ns AS TIME(9)) AS STRING) AS try_t9, "
            "CAST(CAST(ts_dict AS TIME(9)) AS STRING) AS dict_t9, "
            "CAST(CAST(ts_ree AS TIME(9)) AS STRING) AS ree_t9 "
            "FROM v_tokyo_ext ORDER BY id"
        ).collect()
        assert [tuple(r) for r in tokyo_rows] == [
            (
                1,
                "05:00:00",
                "05:00:00.123",
                "05:00:00.123456",
                "05:00:00.123456789",
                "05:00:00.123456789",
                "05:00:00.123456789",
                "05:00:00.123456789",
            ),
            (2, None, None, None, None, None, None, None),
        ]

        df_to = (
            spark.table("v_tokyo_ext").select("id", "ts_ns").to(T._parse_datatype_string("id INT, ts_ns TIME(9)"))  # noqa: SLF001
        )
        to_rows = sorted((r.id, r.t) for r in df_to.selectExpr("id", "CAST(ts_ns AS STRING) AS t").collect())
        assert to_rows == [(1, "05:00:00.123456789"), (2, None)]

        ins_loc = (tmp_path / "tokyo_time_ins").as_posix()
        try:
            spark.sql("DROP TABLE IF EXISTS tokyo_time_ins_tbl")
            spark.sql(f"CREATE TABLE tokyo_time_ins_tbl (id INT, t9 TIME(9)) USING parquet LOCATION '{ins_loc}'")
            spark.sql("INSERT INTO tokyo_time_ins_tbl SELECT id, ts_ns FROM v_tokyo_ext")
            ins_rows = spark.sql("SELECT id, CAST(t9 AS STRING) AS s FROM tokyo_time_ins_tbl ORDER BY id").collect()
            assert [tuple(r) for r in ins_rows] == [(1, "05:00:00.123456789"), (2, None)]
        finally:
            spark.sql("DROP TABLE IF EXISTS tokyo_time_ins_tbl")

        spark.read.format("arrow").load(str(la_path)).createOrReplaceTempView("v_la_ext")
        spark.sql("SET TIME ZONE 'America/Los_Angeles'")
        la_row = spark.sql(
            "SELECT "
            "CAST(CAST(ts_ns AS TIME) AS STRING) AS t6, "
            "CAST(CAST(ts_ns AS TIME(9)) AS STRING) AS t9, "
            "CAST(TRY_CAST(ts_ns AS TIME(9)) AS STRING) AS try_t9 "
            "FROM v_la_ext"
        ).collect()[0]
        assert tuple(la_row) == ("20:20:22.123456", "20:20:22.123456789", "20:20:22.123456789")

        df_wide = DataFrame(LocalRelation(raw_wide_tbl), spark)
        spark.sql("SET TIME ZONE '+02:30'")
        wide_row = df_wide.selectExpr(
            "CAST(CAST(ts_us AS TIME(6)) AS STRING) AS u6",
            "CAST(CAST(ts_ms AS TIME(3)) AS STRING) AS m3",
            "CAST(CAST(ts_s AS TIME(0)) AS STRING) AS s0",
        ).collect()[0]
        assert tuple(wide_row) == ("05:34:05.678901", "16:55:36.789", "23:52:23")
        df_wide.select("ts_us").createOrReplaceTempView("v_wide_us")
        assert spark.sql("SELECT CAST(CAST(ts_us AS TIME(6)) AS STRING) FROM v_wide_us").collect()[0][0] == (
            "05:34:05.678901"
        )
    finally:
        spark.sql(f"SET TIME ZONE '{orig_tz}'")


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Tests TimestampToTime UDF protobuf serialization across Sail local-cluster workers",
)
def test_local_cluster_timestamp_to_time_extreme_ns_codec(tmp_path):
    hi_ns = 9_223_358_400_123_456_789
    lo_ns = -9_223_357_599_876_543_211
    ipc_path = tmp_path / "cluster_extreme_ns.arrow"
    schema = pa.schema(
        [
            ("id", pa.int32()),
            ("ts_ns", pa.timestamp("ns", tz="Asia/Tokyo")),
        ]
    )
    with pa_ipc.new_file(ipc_path, schema) as w:
        w.write_table(
            pa.table(
                {
                    "id": pa.array([1, 2], type=pa.int32()),
                    "ts_ns": pa.array([hi_ns, lo_ns], type=pa.timestamp("ns", tz="Asia/Tokyo")),
                }
            )
        )

    with (
        spark_connect_server(envs={"SAIL_MODE": "local-cluster"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        cluster_spark = sessions.create()
        cluster_spark.conf.set("spark.sql.timeType.enabled", "true")
        cluster_spark.sql("SET TIME ZONE 'Asia/Tokyo'")
        df = cluster_spark.read.format("arrow").load(str(ipc_path)).repartition(2, "id")
        rows = (
            df.selectExpr(
                "id",
                "CAST(CAST(ts_ns AS TIME(0)) AS STRING) AS t0",
                "CAST(CAST(ts_ns AS TIME(3)) AS STRING) AS t3",
                "CAST(CAST(ts_ns AS TIME(6)) AS STRING) AS t6",
                "CAST(CAST(ts_ns AS TIME(9)) AS STRING) AS t9",
                "CAST(TRY_CAST(ts_ns AS TIME(9)) AS STRING) AS try_t9",
            )
            .orderBy("id")
            .collect()
        )
        assert [tuple(r) for r in rows] == [
            (1, "05:00:00", "05:00:00.123", "05:00:00.123456", "05:00:00.123456789", "05:00:00.123456789"),
            (2, "13:32:19", "13:32:19.123", "13:32:19.123456", "13:32:19.123456789", "13:32:19.123456789"),
        ]


def test_dataframe_timestamp_to_time_chained_cast_preserves_column_name(spark):
    orig_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        for tz, exp_full, exp_sec, exp_ms in [
            ("UTC", "12:34:56.789123", "12:34:56", datetime.time(12, 34, 56, 789000)),
            ("America/New_York", "08:34:56.789123", "08:34:56", datetime.time(8, 34, 56, 789000)),
        ]:
            spark.conf.set("spark.sql.session.timeZone", tz)
            df = spark.sql("SELECT TIMESTAMP '2024-07-15 12:34:56.789123Z' AS ts")

            res_str = df.select(F.col("ts").cast("time").cast("string"))
            assert res_str.columns == ["ts"]
            assert [r.ts for r in res_str.select("ts").collect()] == [exp_full]

            res_sec = df.select(F.col("ts").cast("time(0)").cast("string"))
            assert res_sec.columns == ["ts"]
            assert [r.ts for r in res_sec.select("ts").collect()] == [exp_sec]

            res_widen = df.select(F.col("ts").cast("time(3)").cast("time(6)"))
            assert res_widen.columns == ["ts"]
            assert [r.ts for r in res_widen.select("ts").collect()] == [exp_ms]

            res_ns = df.select(F.col("ts").cast("time(9)").cast("time(6)"))
            assert res_ns.columns == ["ts"]

            res_try = df.select(F.col("ts").try_cast("time").cast("string"))
            assert res_try.columns == ["ts"]
            assert [r.ts for r in res_try.select("ts").collect()] == [exp_full]

            res_expr = df.selectExpr("CAST(CAST(ts AS TIME) AS STRING)")
            assert res_expr.columns == ["ts"]
            assert [r.ts for r in res_expr.select("ts").collect()] == [exp_full]

        non_null_df = spark.sql(
            "SELECT CAST(TIME '12:00:00.123' AS TIME(3)) AS t "
            "UNION ALL "
            "SELECT CAST(TIME '12:00:00.123' AS TIME(3)) AS t"
        )
        widened = non_null_df.to(T.StructType([T.StructField("t", T.TimeType(6), True)])).distinct()
        assert [r.t for r in widened.collect()] == [datetime.time(12, 0, 0, 123000)]
    finally:
        spark.conf.set("spark.sql.session.timeZone", orig_tz)


def test_nested_struct_time_precision_widening_with_timestamp_ntz_coercion(spark):
    orig_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        sql = """
            SELECT
                id,
                typeof(s) AS ty,
                CAST(s.t AS STRING) AS t_full,
                CAST(CAST(s.t AS TIME(2)) AS STRING) AS t_trunc2,
                CAST(s.ts AS STRING) AS ts_str
            FROM (
                SELECT
                    id,
                    CASE WHEN id = 1
                        THEN named_struct('t', CAST(TIME '09:15:30.12' AS TIME(2)), 'ts', TIMESTAMP '2024-07-15 12:00:00')
                        ELSE named_struct('t', TIME '09:15:30.123456', 'ts', TIMESTAMP_NTZ '2024-07-15 08:00:00')
                    END AS s
                FROM VALUES (1), (2) AS t(id)
            )
            ORDER BY id
        """
        rows = [tuple(r) for r in spark.sql(sql).collect()]
        assert rows == [
            (1, "struct<t:time(6),ts:timestamp>", "09:15:30.12", "09:15:30.12", "2024-07-15 12:00:00"),
            (2, "struct<t:time(6),ts:timestamp>", "09:15:30.123456", "09:15:30.12", "2024-07-15 08:00:00"),
        ]

        coal_rows = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT
                    id,
                    typeof(s) AS ty,
                    CAST(s.t AS STRING) AS t_full,
                    CAST(CAST(s.t AS TIME(2)) AS STRING) AS t_trunc2
                FROM (
                    SELECT
                        id,
                        COALESCE(
                            CASE WHEN id = 1 THEN named_struct('t', CAST(TIME '09:15:30.12' AS TIME(2)), 'ts', TIMESTAMP '2024-07-15 12:00:00') END,
                            named_struct('t', TIME '09:15:30.123456', 'ts', TIMESTAMP_NTZ '2024-07-15 08:00:00')
                        ) AS s
                    FROM VALUES (1), (2) AS t(id)
                )
                ORDER BY id
                """
            ).collect()
        ]
        assert coal_rows == [
            (1, "struct<t:time(6),ts:timestamp>", "09:15:30.12", "09:15:30.12"),
            (2, "struct<t:time(6),ts:timestamp>", "09:15:30.123456", "09:15:30.12"),
        ]
    finally:
        spark.conf.set("spark.sql.session.timeZone", orig_tz)


def test_constant_folded_nullable_struct_children_in_intersect_and_predicates(spark):
    orig_ansi = spark.conf.get("spark.sql.ansi.enabled")
    try:
        spark.conf.set("spark.sql.ansi.enabled", "false")
        inter_rows = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT typeof(s) AS ty, s.t AS val FROM (
                    SELECT named_struct('t', CAST('12:34:56.9800' AS TIME(4))) AS s
                    INTERSECT
                    SELECT named_struct('t', '12:34:56.98') AS s
                )
                """
            ).collect()
        ]
        assert inter_rows == [("struct<t:string>", "12:34:56.98")]

        partial_rows = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT id FROM RANGE(2)
                WHERE named_struct('a', TRY_CAST('1' AS INT), 'id', id)
                    = named_struct('a', CASE WHEN id = 0 THEN 1 ELSE NULL END, 'id', id)
                """
            ).collect()
        ]
        assert partial_rows == [(0,)]

        const_cmp_row = spark.sql(
            """
            SELECT
                named_struct('a', TRY_CAST('1' AS INT), 'b', 2)
                    = named_struct('a', CAST(NULL AS INT), 'b', 2) AS eq_null,
                named_struct('a', TRY_CAST('1' AS INT), 'b', 2)
                    IN (named_struct('a', CAST(NULL AS INT), 'b', 2), named_struct('a', 1, 'b', 2)) AS in_match,
                size(array(
                    named_struct('a', TRY_CAST('1' AS INT), 'b', 2),
                    named_struct('a', CASE WHEN 1 = 0 THEN 1 END, 'b', 2)
                )) AS arr_len
            """
        ).collect()[0]
        assert tuple(const_cmp_row) == (False, True, 2)
    finally:
        spark.conf.set("spark.sql.ansi.enabled", orig_ansi)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Tests Arrow Dictionary, RunEndEncoded, LargeUtf8, and Utf8View keys and outer-encoded maps in map_zip_with",
)
def test_map_zip_with_encoded_and_large_string_temporal_keys(spark, tmp_path):
    orig_tz = spark.conf.get("spark.sql.session.timeZone")
    orig_ansi = spark.conf.get("spark.sql.ansi.enabled")
    try:
        idx = pa.array([0, 1], type=pa.int32())
        t2_field = pa.field("t2", pa.dictionary(pa.int32(), pa.time64("us")), metadata={"SPARK::time::precision": "2"})
        dict_t2 = pa.DictionaryArray.from_arrays(
            idx,
            pa.array([33_330_100_000, 33_330_120_000], type=pa.time64("us")),
        )
        ree_t3 = pa.RunEndEncodedArray.from_arrays(
            pa.array([1, 2], type=pa.int32()),
            pa.array([33_330_100, 33_330_123], type=pa.time32("ms")),
        )
        dict_ts = pa.DictionaryArray.from_arrays(
            idx,
            pa.array(
                [
                    datetime.datetime(2024, 7, 15, 16, 0, tzinfo=datetime.timezone.utc),
                    datetime.datetime(2024, 3, 10, 5, 0, tzinfo=datetime.timezone.utc),
                ],
                type=pa.timestamp("us", tz="UTC"),
            ),
        )
        dict_s = pa.DictionaryArray.from_arrays(
            idx,
            pa.array(["2024-07-15 12:00:00", "2024-03-10 01:00:00"], type=pa.string()),
        )
        large_s = pa.array(["09:15:30.1", "09:15:30.12"], type=pa.large_string())
        view_s = pa.array(["2024-07-15 12:00:00", "2024-03-10 01:00:00"], type=pa.string_view())
        outer_dict_t3 = pa.DictionaryArray.from_arrays(
            idx,
            pa.array([[(33_330_100, 10)], [(33_330_123, 10)]], type=pa.map_(pa.time32("ms"), pa.int32())),
        )
        outer_dict_str = pa.DictionaryArray.from_arrays(
            idx,
            pa.array([[("09:15:30.1", 20)], [("09:15:30.1", 20)]], type=pa.map_(pa.string(), pa.int32())),
        )
        outer_ree_int = pa.RunEndEncodedArray.from_arrays(
            pa.array([1, 2], type=pa.int32()),
            pa.array([[(1, 10)], [(2, 30)]], type=pa.map_(pa.int32(), pa.int32())),
        )

        schema = pa.schema(
            [
                pa.field("id", pa.int32()),
                t2_field,
                pa.field("ree_t3", ree_t3.type),
                pa.field("ts", dict_ts.type),
                pa.field("ds", dict_s.type),
                pa.field("ls", pa.large_string()),
                pa.field("vs", pa.string_view()),
                pa.field("od_t3", outer_dict_t3.type),
                pa.field("od_str", outer_dict_str.type),
                pa.field("or_int", outer_ree_int.type),
            ]
        )
        ipc_path = tmp_path / "map_zip_encoded_keys.arrow"
        tbl = pa.table(
            {
                "id": pa.array([1, 2], type=pa.int32()),
                "t2": dict_t2,
                "ree_t3": ree_t3,
                "ts": dict_ts,
                "ds": dict_s,
                "ls": large_s,
                "vs": view_s,
                "od_t3": outer_dict_t3,
                "od_str": outer_dict_str,
                "or_int": outer_ree_int,
            },
            schema=schema,
        )
        with pa_ipc.new_file(ipc_path, schema) as w:
            w.write_table(tbl)
        spark.read.format("arrow").load(str(ipc_path)).createOrReplaceTempView("v_mzk")

        spark.conf.set("spark.sql.session.timeZone", "America/Havana")
        spark.conf.set("spark.sql.ansi.enabled", "false")
        non_ansi_rows = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT
                    id,
                    CAST(map_zip_with(map(t2, 10), map(ls, 20), (k, l, r) -> coalesce(l, 0) + coalesce(r, 0)) AS STRING) AS m_t2_ls,
                    CAST(map_zip_with(map(ree_t3, 10), map('09:15:30.1', 20), (k, l, r) -> coalesce(l, 0) + coalesce(r, 0)) AS STRING) AS m_ree,
                    CAST(map_zip_with(map(ts, 10), map(vs, 20), (k, l, r) -> coalesce(l, 0) + coalesce(r, 0)) AS STRING) AS m_ts_vs,
                    CAST(map_zip_with(od_t3, od_str, (k, l, r) -> coalesce(l, 0) + coalesce(r, 0)) AS STRING) AS m_outer_dict_lambda,
                    CAST(map_zip_with(od_t3, od_str, 99) AS STRING) AS m_outer_dict_val,
                    CAST(map_zip_with(or_int, map(1, 5), (k, l, r) -> coalesce(l, 0) + coalesce(r, 0)) AS STRING) AS m_outer_ree_int
                FROM v_mzk
                ORDER BY id
                """
            ).collect()
        ]
        assert non_ansi_rows == [
            (
                1,
                "{09:15:30.1 -> 30}",
                "{09:15:30.1 -> 30}",
                "{2024-07-15 12:00:00 -> 30}",
                "{09:15:30.1 -> 30}",
                "{09:15:30.1 -> 99}",
                "{1 -> 15}",
            ),
            (
                2,
                "{09:15:30.12 -> 30}",
                "{09:15:30.123 -> 10, 09:15:30.1 -> 20}",
                "{2024-03-10 01:00:00 -> 30}",
                "{09:15:30.123 -> 10, 09:15:30.1 -> 20}",
                "{09:15:30.123 -> 99, 09:15:30.1 -> 99}",
                "{2 -> 30, 1 -> 5}",
            ),
        ]

        spark.conf.set("spark.sql.ansi.enabled", "true")
        spark.conf.set("spark.sql.session.timeZone", "+05:30:45")
        ansi_rows = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT
                    id,
                    CAST(map_zip_with(map(ds, 10), map(TIMESTAMP '2024-07-15 12:00:00', 20), (k, l, r) -> coalesce(l, 0) + coalesce(r, 0)) AS STRING) AS m_ds
                FROM v_mzk
                WHERE id = 1
                """
            ).collect()
        ]
        assert ansi_rows == [(1, "{2024-07-15 12:00:00 -> 30}")]
    finally:
        spark.conf.set("spark.sql.session.timeZone", orig_tz)
        spark.conf.set("spark.sql.ansi.enabled", orig_ansi)


def test_nested_constant_unblocking_and_time_precision_udf_harmonization(spark):
    orig_tz = spark.conf.get("spark.sql.session.timeZone")
    orig_ansi = spark.conf.get("spark.sql.ansi.enabled")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Havana")
        for ansi in ("false", "true"):
            spark.conf.set("spark.sql.ansi.enabled", ansi)

            eq_unblock = [
                r.id
                for r in spark.sql(
                    """
                    SELECT id
                    FROM (
                        SELECT
                            id,
                            named_struct('x', CASE WHEN id = 0 THEN CAST(TIME '01:02:03' AS TIME) END) AS s_col
                        FROM RANGE(3)
                    )
                    WHERE named_struct(
                        'x',
                        CAST(
                            CASE
                                WHEN named_struct('a', CASE WHEN 1 = 1 THEN 1 END)
                                    = named_struct('a', CAST(NULL AS INT))
                                THEN '09:09:09'
                                ELSE '01:02:03'
                            END AS TIME
                        )
                    ) = s_col
                    ORDER BY id
                    """
                ).collect()
            ]
            assert eq_unblock == [0]

            indf_unblock = [
                r.id
                for r in spark.sql(
                    """
                    SELECT id
                    FROM (
                        SELECT
                            id,
                            named_struct(
                                'x',
                                CASE
                                    WHEN id = 0 THEN CAST(TIME '01:02:03.12' AS TIME(2))
                                    WHEN id = 1 THEN CAST(NULL AS TIME(2))
                                    ELSE CAST(TIME '04:05:06.78' AS TIME(2))
                                END
                            ) AS s_col
                        FROM RANGE(3)
                    )
                    WHERE named_struct(
                        'x',
                        CAST(
                            CASE
                                WHEN named_struct('a', TRY_CAST('1' AS INT))
                                    IS NOT DISTINCT FROM named_struct('a', CAST(NULL AS INT))
                                THEN '09:09:09.99'
                                ELSE '01:02:03.12'
                            END AS TIME(2)
                        )
                    ) IS NOT DISTINCT FROM s_col
                    ORDER BY id
                    """
                ).collect()
            ]
            assert indf_unblock == [0]

            aliased_folded_proj = spark.sql(
                """
                SELECT
                    typeof(s_proj) AS ty,
                    CAST(s_proj AS STRING) AS val,
                    transform(
                        array(1, 2),
                        ox -> array_contains(
                            array(named_struct('a', TRY_CAST('1' AS INT), 'x', ox)),
                            named_struct('a', CASE WHEN ox = 1 THEN 1 END, 'x', ox)
                        )
                    ) AS hof_ac
                FROM (
                    SELECT
                        named_struct(
                            'x',
                            CAST(
                                CASE
                                    WHEN named_struct('a', CASE WHEN 1 = 1 THEN 1 END)
                                        = named_struct('a', CAST(NULL AS INT))
                                    THEN '09:09:09.99'
                                    ELSE '01:02:03.12'
                                END AS TIME(2)
                            )
                        ) AS s_proj
                )
                """
            ).collect()[0]
            assert tuple(aliased_folded_proj) == ("struct<x:time(2)>", "{01:02:03.12}", [True, False])

            udf_rows = [
                tuple(r)
                for r in spark.sql(
                    """
                    WITH base_rows AS (
                        SELECT
                            id,
                            CASE WHEN id = 0 THEN 1 WHEN id = 1 THEN 2 END AS nul_i,
                            CASE
                                WHEN id = 0 THEN CAST(TIME '09:15:30.12' AS TIME(2))
                                WHEN id = 1 THEN CAST(TIME '09:15:30.45' AS TIME(2))
                            END AS nul_t2
                        FROM RANGE(3)
                    ),
                    computed AS (
                        SELECT
                            id,
                            GREATEST(
                                named_struct('a', TRY_CAST('1' AS INT), 't', TRY_CAST('09:15:30.12' AS TIME(2))),
                                named_struct('a', COALESCE(nul_i, 0), 't', CAST(TIME '09:15:30.12' AS TIME(2)))
                            ) AS gr,
                            LEAST(
                                named_struct('a', CASE WHEN 1 = 1 THEN 1 END, 't', TRY_CAST('09:15:30.12' AS TIME(2))),
                                named_struct('a', COALESCE(nul_i, 0), 't', CAST(TIME '09:15:30.12' AS TIME(2)))
                            ) AS ls,
                            array_union(
                                array(named_struct('a', TRY_CAST('1' AS INT), 't', TRY_CAST('09:15:30.12' AS TIME(2)))),
                                array(named_struct('a', nul_i, 't', nul_t2))
                            ) AS au,
                            array_except(
                                array(named_struct('a', TRY_CAST('1' AS INT), 't', TRY_CAST('09:15:30.12' AS TIME(2)))),
                                array(named_struct('a', nul_i, 't', nul_t2))
                            ) AS ae,
                            concat(
                                array(named_struct('a', CASE WHEN 1 = 1 THEN 1 END, 't', TRY_CAST('09:15:30.12' AS TIME(2)))),
                                array(named_struct('a', nul_i, 't', nul_t2))
                            ) AS cc,
                            array_contains(
                                array(named_struct('a', nul_i, 't', nul_t2)),
                                named_struct('a', CASE WHEN 1 = 1 THEN 1 END, 't', TRY_CAST('09:15:30.12' AS TIME(2)))
                            ) AS ac,
                            array_append(
                                array(named_struct('a', nul_i, 't', nul_t2)),
                                named_struct('a', TRY_CAST('1' AS INT), 't', TRY_CAST('09:15:30.12' AS TIME(2)))
                            ) AS aa,
                            array_prepend(
                                array(named_struct('a', nul_i, 't', nul_t2)),
                                named_struct('a', CASE WHEN 1 = 1 THEN 1 END, 't', TRY_CAST('09:15:30.12' AS TIME(2)))
                            ) AS ap,
                            array_remove(
                                array(array(nul_t2)),
                                array(TRY_CAST('09:15:30.12' AS TIME(2)))
                            ) AS ar,
                            array_intersect(
                                array(named_struct('a', CASE WHEN 1 = 1 THEN 1 END, 't', TRY_CAST('09:15:30.12' AS TIME(2)))),
                                array(named_struct('a', nul_i, 't', nul_t2))
                            ) AS ai,
                            array_position(
                                array(named_struct('a', nul_i, 't', nul_t2)),
                                named_struct('a', TRY_CAST('1' AS INT), 't', TRY_CAST('09:15:30.12' AS TIME(2)))
                            ) AS apos
                        FROM base_rows
                    )
                    SELECT
                        id,
                        typeof(gr) AS gr_ty,
                        CAST(gr AS STRING) AS gr_s,
                        typeof(ls) AS ls_ty,
                        CAST(ls AS STRING) AS ls_s,
                        typeof(au) AS au_ty,
                        size(au) AS au_sz,
                        typeof(ae) AS ae_ty,
                        size(ae) AS ae_sz,
                        typeof(cc) AS cc_ty,
                        CAST(cc AS STRING) AS cc_s,
                        ac,
                        typeof(aa) AS aa_ty,
                        CAST(aa AS STRING) AS aa_s,
                        size(ap) AS ap_sz,
                        typeof(ar) AS ar_ty,
                        size(ar) AS ar_sz,
                        typeof(ai) AS ai_ty,
                        size(ai) AS ai_sz,
                        apos
                    FROM computed
                    ORDER BY id
                    """
                ).collect()
            ]
            assert udf_rows == [
                (
                    0,
                    "struct<a:int,t:time(2)>",
                    "{1, 09:15:30.12}",
                    "struct<a:int,t:time(2)>",
                    "{1, 09:15:30.12}",
                    "array<struct<a:int,t:time(2)>>",
                    1,
                    "array<struct<a:int,t:time(2)>>",
                    0,
                    "array<struct<a:int,t:time(2)>>",
                    "[{1, 09:15:30.12}, {1, 09:15:30.12}]",
                    True,
                    "array<struct<a:int,t:time(2)>>",
                    "[{1, 09:15:30.12}, {1, 09:15:30.12}]",
                    2,
                    "array<array<time(2)>>",
                    0,
                    "array<struct<a:int,t:time(2)>>",
                    1,
                    1,
                ),
                (
                    1,
                    "struct<a:int,t:time(2)>",
                    "{2, 09:15:30.12}",
                    "struct<a:int,t:time(2)>",
                    "{1, 09:15:30.12}",
                    "array<struct<a:int,t:time(2)>>",
                    2,
                    "array<struct<a:int,t:time(2)>>",
                    1,
                    "array<struct<a:int,t:time(2)>>",
                    "[{1, 09:15:30.12}, {2, 09:15:30.45}]",
                    False,
                    "array<struct<a:int,t:time(2)>>",
                    "[{2, 09:15:30.45}, {1, 09:15:30.12}]",
                    2,
                    "array<array<time(2)>>",
                    1,
                    "array<struct<a:int,t:time(2)>>",
                    0,
                    0,
                ),
                (
                    2,
                    "struct<a:int,t:time(2)>",
                    "{1, 09:15:30.12}",
                    "struct<a:int,t:time(2)>",
                    "{0, 09:15:30.12}",
                    "array<struct<a:int,t:time(2)>>",
                    2,
                    "array<struct<a:int,t:time(2)>>",
                    1,
                    "array<struct<a:int,t:time(2)>>",
                    "[{1, 09:15:30.12}, {null, null}]",
                    False,
                    "array<struct<a:int,t:time(2)>>",
                    "[{null, null}, {1, 09:15:30.12}]",
                    2,
                    "array<array<time(2)>>",
                    1,
                    "array<struct<a:int,t:time(2)>>",
                    0,
                    0,
                ),
            ]
    finally:
        spark.conf.set("spark.sql.session.timeZone", orig_tz)
        spark.conf.set("spark.sql.ansi.enabled", orig_ansi)


def test_zero_output_column_python_udtf_preserves_rows_and_time_passthrough(spark):
    from pyspark.sql.types import Row
    from pyspark.sql.udtf import AnalyzeArgument, AnalyzeResult

    prev_arrow = spark.conf.get("spark.sql.execution.pythonUDTF.arrow.enabled", "false")
    try:
        for arrow_enabled in ("false", "true"):
            spark.conf.set("spark.sql.execution.pythonUDTF.arrow.enabled", arrow_enabled)

            @F.udtf(returnType=T.StructType())
            class EmptyReturnUdtf:
                def eval(self):
                    yield ()

            class DynamicAnalyzeUdtf:
                @staticmethod
                def analyze(*args: AnalyzeArgument) -> AnalyzeResult:
                    return AnalyzeResult(
                        T.StructType([T.StructField(f"col{i}", a.dataType) for i, a in enumerate(args)])
                    )

                def eval(self, *args):
                    yield args

            @F.udtf(returnType=T.StructType())
            class EmptyRepeatUdtf:
                def eval(self, n: int):
                    for _ in range(n):
                        yield ()

            dyn_func = F.udtf(DynamicAnalyzeUdtf)
            spark.udtf.register("dyn_zero_col_udtf", dyn_func)
            spark.udtf.register("empty_repeat_udtf", EmptyRepeatUdtf)

            assert EmptyReturnUdtf().schema == T.StructType()
            assert EmptyReturnUdtf().collect() == [Row()]

            assert dyn_func().schema == T.StructType()
            assert dyn_func().collect() == [Row()]
            assert dyn_func(F.lit(1)).collect() == [Row(col0=1)]
            assert spark.sql("SELECT * FROM dyn_zero_col_udtf()").collect() == [Row()]
            assert spark.sql("SELECT * FROM empty_repeat_udtf(0)").collect() == []

            lateral_df = spark.sql(
                """
                SELECT t.id, typeof(t.p3) AS ty3, CAST(t.p3 AS STRING) AS s3
                FROM (
                    SELECT 0 AS id, CAST(TIME '00:00:01.100' AS TIME(3)) AS p3
                    UNION ALL
                    SELECT 1 AS id, CAST(TIME '01:02:03.456' AS TIME(3)) AS p3
                    UNION ALL
                    SELECT 2 AS id, CAST(TIME '12:34:56.789' AS TIME(3)) AS p3
                ) t,
                LATERAL empty_repeat_udtf(t.id) u
                ORDER BY t.id
                """
            )
            assert [tuple(r) for r in lateral_df.collect()] == [
                (1, "time(3)", "01:02:03.456"),
                (2, "time(3)", "12:34:56.789"),
                (2, "time(3)", "12:34:56.789"),
            ]

            left_lateral_df = spark.sql(
                """
                SELECT t.id, typeof(t.p3) AS ty3, CAST(t.p3 AS STRING) AS s3
                FROM (
                    SELECT 0 AS id, CAST(TIME '00:00:01.100' AS TIME(3)) AS p3
                    UNION ALL
                    SELECT 1 AS id, CAST(TIME '01:02:03.456' AS TIME(3)) AS p3
                ) t
                LEFT JOIN LATERAL empty_repeat_udtf(t.id) u
                ORDER BY t.id
                """
            )
            assert [tuple(r) for r in left_lateral_df.collect()] == [
                (1, "time(3)", "01:02:03.456"),
            ]

        if hasattr(F, "arrow_udtf"):
            from pysail.testing.spark.utils.common import is_jvm_spark

            @F.arrow_udtf(returnType=T.StructType())
            class ArrowZeroColUdtf:
                def eval(self, arr: pa.Array):
                    for val in (x.as_py() for x in arr if x.is_valid):
                        if val > 0:
                            yield pa.RecordBatch.from_struct_array(pa.array([{}] * val, type=pa.struct([])))

            @F.arrow_udtf(returnType=T.StructType())
            class ArrowTableZeroColUdtf:
                def eval(self, batch: pa.RecordBatch | pa.StructArray):
                    n_col = batch.column("n") if hasattr(batch, "column") else batch.field("n")
                    for val in n_col.to_pylist():
                        if val and val > 0:
                            yield pa.RecordBatch.from_struct_array(pa.array([{}] * val, type=pa.struct([])))

            spark.udtf.register("arrow_empty_repeat_udtf", ArrowZeroColUdtf)
            spark.udtf.register("arrow_table_empty_repeat_udtf", ArrowTableZeroColUdtf)
            assert spark.sql("SELECT * FROM arrow_empty_repeat_udtf(0)").collect() == []
            assert [tuple(r) for r in spark.sql("SELECT * FROM arrow_empty_repeat_udtf(2)").collect()] == [(), ()]
            # Spark 4.3.0 fails star expansion ([CANNOT_RESOLVE_STAR_EXPAND]) on 0-column @arrow_udtf(TABLE(...)).
            if not is_jvm_spark():
                arrow_all_zero_df = spark.sql(
                    """
                    SELECT * FROM arrow_table_empty_repeat_udtf(
                        TABLE(
                            SELECT * FROM VALUES
                                (0, CAST(TIME '00:00:01.100' AS TIME(3))),
                                (0, CAST(TIME '23:59:59.999' AS TIME(3)))
                            AS t(n, p3)
                        )
                    )
                    """
                )
                assert arrow_all_zero_df.collect() == []
                arrow_mixed_batch_df = spark.sql(
                    """
                    SELECT * FROM arrow_table_empty_repeat_udtf(
                        TABLE(
                            SELECT * FROM VALUES
                                (0, CAST(TIME '00:00:01.100' AS TIME(3))),
                                (2, CAST(TIME '12:34:56.789' AS TIME(3))),
                                (0, CAST(TIME '23:59:59.999' AS TIME(3)))
                            AS t(n, p3)
                        )
                    )
                    """
                )
                assert [tuple(r) for r in arrow_mixed_batch_df.collect()] == [(), ()]
    finally:
        spark.conf.set("spark.sql.execution.pythonUDTF.arrow.enabled", prev_arrow)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail TIME(0..9) metadata preservation across set operations and df.to(schema)",
)
def test_time_set_operations_and_to_schema_metadata_preservation(spark):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        m1 = {"comment": "m1"}
        m2 = {"comment": "m2"}

        # 1. Top-level TIME(p): same-tier (TIME(2) vs TIME(4)) and cross-tier (TIME(2) vs TIME(8)).
        t2 = spark.sql("SELECT CAST(TIME '01:02:03.45' AS TIME(2)) AS t")
        t2_m1 = t2.withMetadata("t", m1)
        t4 = spark.sql("SELECT CAST(TIME '04:05:06.7891' AS TIME(4)) AS t")
        t4_m2 = t4.withMetadata("t", m2)
        t8 = spark.sql("SELECT CAST(TIME '09:08:07.12345678' AS TIME(8)) AS t")
        t8_m2 = t8.withMetadata("t", m2)

        for peer, peer_m2, expected_ty, expected_vals in (
            (t4, t4_m2, "time(4)", ["01:02:03.45", "04:05:06.7891"]),
            (t8, t8_m2, "time(8)", ["01:02:03.45", "09:08:07.12345678"]),
        ):
            for op_df in (
                t2_m1.unionAll(peer),
                peer.unionAll(t2_m1),
                t2_m1.union(peer).distinct(),
                t2_m1.exceptAll(peer),
                t2_m1.exceptAll(peer_m2),
                t2_m1.subtract(peer),
                t2_m1.intersect(peer),
                t2_m1.intersectAll(peer),
            ):
                assert op_df.schema["t"].metadata == m1
                wrapped = op_df.select(F.struct("t").alias("outer"))
                assert wrapped.schema["outer"].dataType["t"].metadata == m1
            assert t2_m1.unionAll(peer_m2).schema["t"].metadata == m2
            assert sorted(
                [tuple(r) for r in peer.unionAll(t2_m1).selectExpr("typeof(t)", "CAST(t AS STRING)").collect()]
            ) == [(expected_ty, v) for v in expected_vals]

        # 2. Duplicate-field and reordered unique-field structs mixing TIMESTAMP_NTZ/TIMESTAMP, INT->BIGINT, and TIME(2)/TIME(5)/TIME(8).
        dup_lhs = spark.sql(
            "SELECT struct(1 AS a, TIMESTAMP '2024-07-15 12:00:00' AS a, CAST(TIME '04:05:06.78912' AS TIME(5)) AS t) AS s"
        )
        dup_rhs_m2 = spark.sql(
            "SELECT struct(CAST(2 AS BIGINT) AS a, TIMESTAMP_NTZ '2024-03-10 02:30:00' AS a, CAST(TIME '01:02:03.45' AS TIME(2)) AS t) AS s"
        ).withMetadata("s", m2)
        for dup_op in (
            dup_lhs.unionAll(dup_rhs_m2),
            dup_rhs_m2.unionAll(dup_lhs),
            dup_rhs_m2.union(dup_lhs).distinct(),
            dup_rhs_m2.intersect(dup_lhs),
            dup_rhs_m2.subtract(dup_lhs),
        ):
            assert dup_op.schema["s"].metadata == m2
            wrapped_dup = dup_op.select(F.struct("s").alias("outer"))
            assert wrapped_dup.schema["outer"].dataType["s"].metadata == m2
        assert sorted([r[0] for r in dup_lhs.unionAll(dup_rhs_m2).selectExpr("CAST(s AS STRING)").collect()]) == [
            "{1, 2024-07-15 12:00:00, 04:05:06.78912}",
            "{2, 2024-03-10 03:30:00, 01:02:03.45}",
        ]

        reord_lhs_m1 = spark.sql(
            "SELECT struct(CAST(TIME '01:02:03.45' AS TIME(2)) AS t, TIMESTAMP_NTZ '2024-07-15 12:00:00' AS ts, 1 AS a) AS s"
        ).withMetadata("s", m1)
        reord_rhs = spark.sql(
            "SELECT struct(CAST(2 AS BIGINT) AS a, TIMESTAMP '2024-07-15 12:00:00' AS ts, CAST(TIME '09:08:07.12345678' AS TIME(8)) AS t) AS s"
        )
        for reord_op in (
            reord_lhs_m1.unionByName(reord_rhs, allowMissingColumns=False),
            reord_lhs_m1.unionByName(reord_rhs, allowMissingColumns=True),
            reord_rhs.unionByName(reord_lhs_m1, allowMissingColumns=False),
            reord_rhs.unionByName(reord_lhs_m1, allowMissingColumns=True),
            reord_lhs_m1.unionByName(reord_rhs, allowMissingColumns=False).distinct(),
        ):
            assert reord_op.schema["s"].metadata == m1
            wrapped_reord = reord_op.select(F.struct("s").alias("outer"))
            assert wrapped_reord.schema["outer"].dataType["s"].metadata == m1
        for bad_op in (
            reord_lhs_m1.unionAll(reord_rhs),
            reord_lhs_m1.intersect(reord_rhs),
            reord_lhs_m1.subtract(reord_rhs),
        ):
            with pytest.raises(Exception):  # noqa: B017, PT011
                bad_op.collect()

        # 3. df.to(schema) on top-level TIME(2) (from TIME(6) with truncation and from TIMESTAMP) verifying add, replace, clear.
        t6_base = spark.range(2).selectExpr(
            "CASE WHEN id = 0 THEN TIME '12:34:56.789123' ELSE TIME '01:02:03.456789' END AS t"
        )
        for target_meta in (m1, m2, {}):
            src = t6_base if target_meta == m1 else t6_base.withMetadata("t", m1)
            to_t2 = src.to(T.StructType([T.StructField("t", T.TimeType(2), True, metadata=target_meta)]))
            assert to_t2.schema["t"].metadata == target_meta
            wrapped = to_t2.select(F.struct("t").alias("outer"))
            assert wrapped.schema["outer"].dataType["t"].metadata == target_meta
            assert [
                tuple(r)
                for r in wrapped.sort("outer").selectExpr("typeof(outer.t)", "CAST(outer.t AS STRING)").collect()
            ] == [
                ("time(2)", "01:02:03.45"),
                ("time(2)", "12:34:56.78"),
            ]
            assert len(wrapped.groupBy("outer").count().collect()) == 2
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Sail coerces STRING against TIME(p) in map_zip_with",
)
def test_map_zip_with_and_collection_string_time_truncation(spark):
    orig_ansi = spark.conf.get("spark.sql.ansi.enabled")
    full_str = "12:34:56.987654321"
    expected_by_p = {
        0: "12:34:56",
        2: "12:34:56.98",
        3: "12:34:56.987",
        6: "12:34:56.987654",
        7: "12:34:56.9876543",
        8: "12:34:56.98765432",
        9: "12:34:56.987654321",
    }
    try:
        spark.conf.set("spark.sql.ansi.enabled", "true")
        for p, expected_str in expected_by_p.items():
            t_expr = f"CAST(TIME '{expected_str}' AS TIME({p}))"
            for left_map, right_map in (
                (f"map('{full_str}', 1)", f"map({t_expr}, 2)"),
                (f"map({t_expr}, 1)", f"map('{full_str}', 2)"),
            ):
                row = spark.sql(
                    f"""
                    SELECT
                        typeof(m) AS ty,
                        size(m) AS sz,
                        CAST(map_keys(m) AS STRING) AS ks,
                        m[{t_expr}] AS lkp_time,
                        m['{full_str}'] AS lkp_str,
                        CAST(map_values(k_echo) AS STRING) AS k_echo_vals
                    FROM (
                        SELECT
                            map_zip_with(
                                {left_map},
                                {right_map},
                                (k, v1, v2) -> coalesce(v1, 0) + coalesce(v2, 0)
                            ) AS m,
                            map_zip_with(
                                {left_map},
                                {right_map},
                                (k, v1, v2) -> CAST(k AS STRING)
                            ) AS k_echo
                    )
                    """  # noqa: S608
                ).collect()[0]
                assert tuple(row) == (
                    f"map<time({p}),int>",
                    1,
                    f"[{expected_str}]",
                    3,
                    3,
                    f"[{expected_str}]",
                )

        # Duplicate keys after truncation within a single map keep the first entry in map_zip_with.
        dup_row = spark.sql(
            """
            SELECT
                typeof(m) AS ty,
                size(m) AS sz,
                CAST(map_keys(m) AS STRING) AS ks,
                m[CAST(TIME '12:34:56' AS TIME(0))] AS lkp
            FROM (
                SELECT map_zip_with(
                    map('12:34:56.1', 10, '12:34:56.9', 20),
                    map(CAST(TIME '12:34:56' AS TIME(0)), 2),
                    (k, v1, v2) -> coalesce(v1, 0) + coalesce(v2, 0)
                ) AS m
            )
            """
        ).collect()[0]
        assert tuple(dup_row) == ("map<time(0),int>", 1, "[12:34:56]", 12)

        # Reordered unique-field struct keys in map_zip_with match by name and truncate TIME(p).
        reordered_row = spark.sql(
            """
            SELECT
                typeof(m) AS ty,
                size(m) AS sz,
                CAST(map_keys(m) AS STRING) AS ks,
                m[named_struct('a', CAST(TIME '12:34:56.78' AS TIME(2)), 'b', 7)] AS lkp
            FROM (
                SELECT map_zip_with(
                    map(named_struct('a', '12:34:56.789', 'b', 7), 10),
                    map(named_struct('b', 7, 'a', CAST(TIME '12:34:56.78' AS TIME(2))), 20),
                    (k, v1, v2) -> coalesce(v1, 0) + coalesce(v2, 0)
                ) AS m
            )
            """
        ).collect()[0]
        assert tuple(reordered_row) == ("map<struct<a:time(2),b:int>,int>", 1, "[{12:34:56.78, 7}]", 30)

        # Under ansi=false, MAP<STRING, V> + MAP<TIME(p), V> widens keys to STRING.
        spark.conf.set("spark.sql.ansi.enabled", "false")
        for p, expected_str in expected_by_p.items():
            t_expr = f"CAST(TIME '{expected_str}' AS TIME({p}))"
            distinct_str = "12:34:56.111111111"
            non_ansi_row = spark.sql(
                f"""
                SELECT
                    typeof(m) AS ty,
                    size(m) AS sz,
                    m['{distinct_str}'] AS lkp_distinct,
                    m['{expected_str}'] AS lkp_formatted
                FROM (
                    SELECT map_zip_with(
                        map('{distinct_str}', 1),
                        map({t_expr}, 2),
                        (k, v1, v2) -> coalesce(v1, 0) + coalesce(v2, 0)
                    ) AS m
                )
                """  # noqa: S608
            ).collect()[0]
            assert tuple(non_ansi_row) == ("map<string,int>", 2, 1, 2)

        trailing_zero_row = spark.sql(
            """
            SELECT typeof(m), size(m), CAST(map_keys(m) AS STRING), m['12:34:56.7']
            FROM (
                SELECT map_zip_with(
                    map('12:34:56.7', 1),
                    map(CAST(TIME '12:34:56.700' AS TIME(3)), 2),
                    (k, v1, v2) -> coalesce(v1, 0) + coalesce(v2, 0)
                ) AS m
            )
            """
        ).collect()[0]
        assert tuple(trailing_zero_row) == ("map<string,int>", 1, "[12:34:56.7]", 3)
    finally:
        spark.conf.set("spark.sql.ansi.enabled", orig_ansi)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Sail supports TIME(0..9) and ANSI STRING-to-TIME(p) map key coercion in map_zip_with",
)
def test_map_zip_with_nested_and_mixed_precision_time_keys(spark):
    orig_ansi = spark.conf.get("spark.sql.ansi.enabled")
    full_str = "12:34:56.987654321"
    expected_by_p = {
        0: "12:34:56",
        2: "12:34:56.98",
        3: "12:34:56.987",
        6: "12:34:56.987654",
        7: "12:34:56.9876543",
        8: "12:34:56.98765432",
        9: "12:34:56.987654321",
    }
    try:
        spark.conf.set("spark.sql.ansi.enabled", "true")
        for p, expected_str in expected_by_p.items():
            t_expr = f"CAST(TIME '{expected_str}' AS TIME({p}))"
            nested_row = spark.sql(
                f"""
                SELECT
                    typeof(ms) AS ms_ty,
                    size(ms) AS ms_sz,
                    CAST(map_keys(ms) AS STRING) AS ms_ks,
                    ms[named_struct('t', {t_expr})] AS ms_lkp,
                    typeof(ma) AS ma_ty,
                    size(ma) AS ma_sz,
                    CAST(map_keys(ma) AS STRING) AS ma_ks,
                    ma[array({t_expr})] AS ma_lkp
                FROM (
                    SELECT
                        map_zip_with(
                            map(named_struct('t', '{full_str}'), 1),
                            map(named_struct('t', {t_expr}), 2),
                            (k, v1, v2) -> coalesce(v1, 0) + coalesce(v2, 0)
                        ) AS ms,
                        map_zip_with(
                            map(array('{full_str}'), 1),
                            map(array({t_expr}), 2),
                            (k, v1, v2) -> coalesce(v1, 0) + coalesce(v2, 0)
                        ) AS ma
                )
                """  # noqa: S608
            ).collect()[0]
            assert tuple(nested_row) == (
                f"map<struct<t:time({p})>,int>",
                1,
                f"[{{{expected_str}}}]",
                3,
                f"map<array<time({p})>,int>",
                1,
                f"[[{expected_str}]]",
                3,
            )

        dup_struct_row = spark.sql(
            """
            SELECT
                typeof(m),
                size(m),
                CAST(map_keys(m) AS STRING),
                m[named_struct('t', CAST(TIME '12:34:56' AS TIME(0)))]
            FROM (
                SELECT map_zip_with(
                    map(named_struct('t', '12:34:56.1'), 10, named_struct('t', '12:34:56.9'), 20),
                    map(named_struct('t', CAST(TIME '12:34:56' AS TIME(0))), 2),
                    (k, v1, v2) -> coalesce(v1, 0) + coalesce(v2, 0)
                ) AS m
            )
            """
        ).collect()[0]
        assert tuple(dup_struct_row) == ("map<struct<t:time(0)>,int>", 1, "[{12:34:56}]", 12)

        mixed_row = spark.sql(
            """
            SELECT
                typeof(m_0_3),
                size(m_0_3),
                m_0_3[CAST(TIME '12:34:56' AS TIME(0))],
                m_0_3[CAST(TIME '12:34:56.789' AS TIME(3))],
                typeof(m_0_9),
                size(m_0_9),
                m_0_9[CAST(TIME '12:34:56' AS TIME(0))],
                m_0_9[TIME '12:34:56.123456789']
            FROM (
                SELECT
                    map_zip_with(
                        map(CAST(TIME '12:34:56' AS TIME(0)), 1),
                        map(CAST(TIME '12:34:56.789' AS TIME(3)), 2),
                        (k, v1, v2) -> coalesce(v1, 0) + coalesce(v2, 0)
                    ) AS m_0_3,
                    map_zip_with(
                        map(CAST(TIME '12:34:56' AS TIME(0)), 1),
                        map(TIME '12:34:56.123456789', 2),
                        (k, v1, v2) -> coalesce(v1, 0) + coalesce(v2, 0)
                    ) AS m_0_9
            )
            """
        ).collect()[0]
        assert tuple(mixed_row) == ("map<time(3),int>", 2, 1, 2, "map<time(9),int>", 2, 1, 2)

        # Invalid STRING-to-TIME(p) casts in map_zip_with under ansi=true must fail with a cast
        # error (never silently turning into NULL or throwing [NULL_MAP_KEY]), both top-level and
        # nested inside STRUCT/ARRAY across both argument orders.
        invalid_pairs = [
            ("map('not_a_time', 1)", "map(CAST(TIME '12:34:56' AS TIME(0)), 2)"),
            (
                "map(named_struct('t', 'not_a_time'), 1)",
                "map(named_struct('t', CAST(TIME '12:34:56' AS TIME(0))), 2)",
            ),
            (
                "map(named_struct('b', 7, 't', 'not_a_time'), 1)",
                "map(named_struct('t', CAST(TIME '12:34:56' AS TIME(0)), 'b', 7), 2)",
            ),
            (
                "map(struct('not_a_time' AS a, 7 AS a), 1)",
                "map(struct(CAST(TIME '12:34:56' AS TIME(0)) AS a, 7 AS a), 2)",
            ),
            (
                "map(array('not_a_time'), 1)",
                "map(array(CAST(TIME '12:34:56' AS TIME(0))), 2)",
            ),
        ]
        for bad_map, time_map in invalid_pairs:
            for left_map, right_map in ((bad_map, time_map), (time_map, bad_map)):
                with pytest.raises(Exception) as exc_info:  # noqa: PT011
                    spark.sql(
                        f"""
                        SELECT CAST(
                            map_zip_with(
                                {left_map},
                                {right_map},
                                (k, v1, v2) -> coalesce(v1, 0) + coalesce(v2, 0)
                            ) AS STRING
                        )
                        """
                    ).collect()
                err_msg = str(exc_info.value)
                assert "NULL_MAP_KEY" not in err_msg
                assert "not_a_time" in err_msg

        # Masked NULL parent struct inside map key whose backing child holds 'not_a_time',
        # Dictionary-encoded TIME(2) keys, and renamed / duplicate-field struct keys.
        t0_ticks = (12 * 3600 + 34 * 60 + 56) * 1_000_000_000
        inner_bad_masked = pa.StructArray.from_arrays(
            [pa.array(["not_a_time", "12:34:56.789"], type=pa.string())],
            names=["t"],
            mask=pa.array([True, False]),
        )
        m_key_bad = pa.MapArray.from_arrays(
            [0, 1, 2],
            pa.StructArray.from_arrays([inner_bad_masked], names=["inner"]),
            pa.array([10, 20], type=pa.int32()),
        )
        inner_good = pa.StructArray.from_arrays(
            [pa.array([t0_ticks, t0_ticks], type=pa.time64("ns"))],
            names=["t"],
        )
        m_key_good = pa.MapArray.from_arrays(
            [0, 1, 2],
            pa.StructArray.from_arrays([inner_good], names=["inner"]),
            pa.array([5, 7], type=pa.int32()),
        )
        key_mzw_schema = T.StructType(
            [
                T.StructField("id", T.IntegerType(), False),
                T.StructField(
                    "m1",
                    T.MapType(
                        T.StructType(
                            [T.StructField("inner", T.StructType([T.StructField("t", T.StringType(), True)]), True)]
                        ),
                        T.IntegerType(),
                    ),
                    True,
                ),
                T.StructField(
                    "m2",
                    T.MapType(
                        T.StructType(
                            [T.StructField("inner", T.StructType([T.StructField("t", T.TimeType(0), True)]), True)]
                        ),
                        T.IntegerType(),
                    ),
                    True,
                ),
            ]
        )
        df_key_mzw = spark.createDataFrame(
            pa.table({"id": pa.array([0, 1], type=pa.int32()), "m1": m_key_bad, "m2": m_key_good}),
            schema=key_mzw_schema,
        )
        key_mzw_rows = [
            r.z
            for r in df_key_mzw.selectExpr(
                "id",
                "CAST(map_zip_with(m1, m2, (k, v1, v2) -> coalesce(v1, 0) + coalesce(v2, 0)) AS STRING) AS z",
            )
            .orderBy("id")
            .collect()
        ]
        assert key_mzw_rows == ["{{null} -> 10, {{12:34:56}} -> 5}", "{{{12:34:56}} -> 27}"]

        t2_ticks = (12 * 3600 + 34 * 60 + 56) * 1_000_000_000 + 780_000_000
        dict_map = pa.MapArray.from_arrays(
            [0, 2],
            pa.DictionaryArray.from_arrays(
                pa.array([0, 1], type=pa.int32()),
                pa.array([t2_ticks, t2_ticks + 1_000_000_000], type=pa.time64("ns")),
            ),
            pa.array([10, 20], type=pa.int32()),
        )
        df_dict_mzw = spark.createDataFrame(
            pa.table({"m": dict_map}),
            schema=T.StructType([T.StructField("m", T.MapType(T.TimeType(2), T.IntegerType()), True)]),
        )
        dict_res = (
            df_dict_mzw.selectExpr(
                "CAST(map_zip_with(m, map('12:34:56.789', 5), (k, v1, v2) -> coalesce(v1, 0) + coalesce(v2, 0)) AS STRING) AS r"
            )
            .collect()[0]
            .r
        )
        assert "12:34:56.78 -> 15" in dict_res
        assert "12:34:57.78 -> 20" in dict_res

        with pytest.raises(AnalysisException):
            spark.sql(
                """
                SELECT CAST(map_zip_with(
                    map(named_struct('a', CAST(TIME '12:34:56' AS TIME(0)), 'b', 1), 10),
                    map(named_struct('x', '12:34:56.789', 'y', 1L), 20),
                    (k, v1, v2) -> coalesce(v1, 0) + coalesce(v2, 0)
                ) AS STRING)
                """
            ).collect()

        dup_row = spark.sql(
            """
            SELECT CAST(map_zip_with(
                map(struct(CAST(TIME '12:34:56' AS TIME(0)) AS a, 1 AS a), 10),
                map(struct('12:34:56.789' AS a, 1L AS a), 20),
                (k, v1, v2) -> coalesce(v1, 0) + coalesce(v2, 0)
            ) AS STRING) AS dup_k
            """
        ).collect()[0]
        assert dup_row.dup_k == "{{12:34:56, 1} -> 30}"
    finally:
        spark.conf.set("spark.sql.ansi.enabled", orig_ansi)


def test_time_diff_independent_slot_precisions(spark):
    from pysail.testing.spark.utils.common import is_jvm_spark

    row = spark.sql(
        """
        SELECT
            time_diff('MILLISECOND', CAST(TIME '12:00:00' AS TIME(0)), '12:00:00.987'),
            time_diff('MICROSECOND', CAST(TIME '12:00:00' AS TIME(0)), '12:00:00.987654'),
            time_diff('MICROSECOND', '12:00:00.987654', CAST(TIME '12:00:00' AS TIME(0))),
            time_diff('MICROSECOND', CAST(TIME '12:00:00.12' AS TIME(2)), '12:00:00.987654'),
            time_diff('MICROSECOND', '12:00:00.987654', CAST(TIME '12:00:00.123' AS TIME(3)))
        """
    ).collect()[0]
    assert tuple(row) == (987, 987654, -987654, 867654, -864654)

    col_rows = [
        tuple(r)
        for r in spark.sql(
            """
            SELECT
                id,
                time_diff('MILLISECOND', t0, s),
                time_diff('MICROSECOND', t0, s),
                time_diff('MICROSECOND', s, t0)
            FROM VALUES
                (1, CAST(TIME '12:00:00' AS TIME(0)), '12:00:00.987654'),
                (2, CAST(TIME '01:02:03' AS TIME(0)), '01:02:03.004005')
            AS v(id, t0, s)
            ORDER BY id
            """
        ).collect()
    ]
    assert col_rows == [
        (1, 987, 987654, -987654),
        (2, 4, 4005, -4005),
    ]

    if not is_jvm_spark():
        nano_row = spark.sql(
            """
            SELECT
                time_diff('MICROSECOND', CAST(TIME '12:00:00' AS TIME(0)), CAST(TIME '12:00:00.9876543' AS TIME(7))),
                time_diff('MICROSECOND', CAST(TIME '12:00:00.987654321' AS TIME(9)), CAST(TIME '12:00:00' AS TIME(0)))
            """
        ).collect()[0]
        assert tuple(nano_row) == (987654, -987654)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail Parquet schema merge across LargeList, FixedSizeList, and Dictionary TIME(p) columns",
)
def test_parquet_arrow_containers_time_precision_schema_merge(spark, tmp_path):
    pq_dir = tmp_path / "pq_arrow_time_merge"
    pq_dir.mkdir()
    s_ticks = 12 * 3_600 + 34 * 60 + 56
    t2_us = s_ticks * 1_000_000 + 780_000
    t6_us = s_ticks * 1_000_000 + 123_456
    t7_ns = (s_ticks * 1_000_000 + 123_456) * 1_000 + 700

    f_t2 = pa.field("item", pa.time64("us"), metadata={b"SPARK::time::precision": b"2"})
    f_t6 = pa.field("item", pa.time64("us"))
    f_t7 = pa.field("item", pa.time64("ns"), metadata={b"SPARK::time::precision": b"7"})

    s1 = pa.schema(
        [
            pa.field("id", pa.int32()),
            pa.field("ll", pa.large_list(f_t2)),
            pa.field("fsl", pa.list_(f_t2, 1)),
            pa.field("d", pa.dictionary(pa.int32(), pa.time64("us")), metadata={b"SPARK::time::precision": b"2"}),
        ]
    )
    s2 = pa.schema(
        [
            pa.field("id", pa.int32()),
            pa.field("ll", pa.large_list(f_t7)),
            pa.field("fsl", pa.list_(f_t6, 1)),
            pa.field("d", pa.dictionary(pa.int32(), pa.time64("ns")), metadata={b"SPARK::time::precision": b"7"}),
        ]
    )
    t1 = pa.table(
        [
            pa.array([1], type=pa.int32()),
            pa.array([[t2_us]], type=s1.field("ll").type),
            pa.array([[t2_us]], type=s1.field("fsl").type),
            pa.DictionaryArray.from_arrays(pa.array([0], type=pa.int32()), pa.array([t2_us], type=pa.time64("us"))),
        ],
        schema=s1,
    )
    t2 = pa.table(
        [
            pa.array([2], type=pa.int32()),
            pa.array([[t7_ns]], type=s2.field("ll").type),
            pa.array([[t6_us]], type=s2.field("fsl").type),
            pa.DictionaryArray.from_arrays(pa.array([0], type=pa.int32()), pa.array([t7_ns], type=pa.time64("ns"))),
        ],
        schema=s2,
    )
    pq.write_table(t1, pq_dir / "part-0.parquet", version="2.6")
    pq.write_table(t2, pq_dir / "part-1.parquet", version="2.6")

    for reader in (spark.read, spark.read.option("mergeSchema", "true")):
        df = reader.parquet(str(pq_dir))
        rows = (
            df.selectExpr(
                "id",
                "typeof(ll) AS ll_ty",
                "typeof(fsl) AS fsl_ty",
                "typeof(d) AS d_ty",
                "CAST(ll[0] AS STRING) AS ll_s",
                "CAST(fsl[0] AS STRING) AS fsl_s",
                "CAST(d AS STRING) AS d_s",
            )
            .orderBy("id")
            .collect()
        )
        assert [tuple(r) for r in rows] == [
            (1, "array<time(7)>", "array<time(6)>", "time(7)", "12:34:56.78", "12:34:56.78", "12:34:56.78"),
            (
                2,
                "array<time(7)>",
                "array<time(6)>",
                "time(7)",
                "12:34:56.1234567",
                "12:34:56.123456",
                "12:34:56.1234567",
            ),
        ]


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail TIME(2) and TIME(7) sub-unit partition value truncation and Hive directory formatting",
)
def test_time_partition_value_sub_precision_truncation(spark, tmp_path):
    import uuid

    from pysail.testing.spark.utils.sql import escape_sql_string_literal

    table_dir = tmp_path / "time_parts"
    table = f"time_part_trunc_{uuid.uuid4().hex[:8]}"
    spark.sql(
        f"CREATE TABLE {table} (id INT, t2 TIME(2), t7 TIME(7)) USING parquet "
        f"PARTITIONED BY (t2, t7) LOCATION '{escape_sql_string_literal(str(table_dir))}'"
    )
    try:
        spark.sql(
            f"INSERT INTO {table} PARTITION (t2 = '12:34:56.789123', t7 = '12:34:56.123456789') VALUES (1)"  # noqa: S608
        )
        spark.sql(
            f"INSERT INTO {table} VALUES "  # noqa: S608
            "(2, CAST('01:02:03.456789' AS TIME(2)), CAST('01:02:03.123456789' AS TIME(7)))"
        )
        part_dirs = sorted(f"{p.parent.name}/{p.name}" for p in table_dir.glob("t2=*/t7=*") if p.is_dir())
        assert part_dirs == [
            "t2=01%3A02%3A03.45/t7=01%3A02%3A03.1234567",
            "t2=12%3A34%3A56.78/t7=12%3A34%3A56.1234567",
        ]
        rows = [
            tuple(r)
            for r in spark.sql(
                f"SELECT id, typeof(t2), typeof(t7), CAST(t2 AS STRING), CAST(t7 AS STRING) "  # noqa: S608
                f"FROM {table} ORDER BY id"
            ).collect()
        ]
        assert rows == [
            (1, "time(2)", "time(7)", "12:34:56.78", "12:34:56.1234567"),
            (2, "time(2)", "time(7)", "01:02:03.45", "01:02:03.1234567"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers TIME(0..9) coercion, precision widening, display names, and Dictionary Timestamp cast",
)
def test_time_coercion_precision_display_and_encoded_cast(spark, tmp_path):
    # 1. Mixed TIME(0..6) vs TIME(7..9) comparisons, IN, and Parquet filter pushdown.
    cmp_row = spark.sql(
        """
        SELECT
            TIME '12:34:56.123456' = TIME '12:34:56.123456000',
            TIME '12:34:56.123456' < TIME '12:34:56.123456789',
            CAST(TIME '12:34:56.12' AS TIME(2)) IN (TIME '12:34:56.1200000', TIME '01:02:03.0000001')
        """
    ).collect()[0]
    assert tuple(cmp_row) == (True, True, True)

    pq_path = tmp_path / "mixed_time_filter.parquet"
    t6_ticks = (12 * 3_600 + 34 * 60 + 56) * 1_000_000 + 123_456
    pq.write_table(
        pa.table({"id": pa.array([1, 2], type=pa.int32()), "t6": pa.array([t6_ticks, 0], type=pa.time64("us"))}),
        pq_path,
        version="2.6",
    )
    filt_rows = (
        spark.read.parquet(str(pq_path))
        .where("t6 = TIME '12:34:56.123456000' OR t6 < TIME '00:00:00.0000001'")
        .select("id")
        .orderBy("id")
        .collect()
    )
    assert [tuple(r) for r in filt_rows] == [(1,), (2,)]

    # 2. Precision widening across UNION ALL, IF, IFF, NVL2, COALESCE, NVL, IFNULL, NULLIF, GREATEST, LEAST, CASE, VALUES.
    prec_row = spark.sql(
        """
        SELECT
            typeof(IF(true, CAST(TIME '01:02:03' AS TIME(2)), CAST(TIME '01:02:03' AS TIME(4)))),
            typeof(IF(true, CAST(TIME '01:02:03' AS TIME(2)), TIME '01:02:03')),
            typeof(NVL2(1, CAST(TIME '01:02:03' AS TIME(2)), TIME '01:02:03.1234567')),
            typeof(COALESCE(NULL, CAST(TIME '01:02:03' AS TIME(2)), CAST(TIME '01:02:03' AS TIME(4)))),
            typeof(NVL(CAST(TIME '01:02:03' AS TIME(2)), TIME '01:02:03.123456789')),
            typeof(IFNULL(TIME '01:02:03.1234567', TIME '01:02:03.123456789')),
            typeof(NULLIF(CAST(TIME '01:02:03' AS TIME(2)), TIME '01:02:03.1234567')),
            typeof(GREATEST(CAST(TIME '01:02:03' AS TIME(2)), CAST(TIME '01:02:03' AS TIME(4)))),
            typeof(LEAST(CAST(TIME '01:02:03' AS TIME(2)), TIME '01:02:03.1234567')),
            typeof(CASE WHEN true THEN CAST(TIME '01:02:03' AS TIME(2)) ELSE CAST(TIME '01:02:03' AS TIME(4)) END),
            typeof(CASE WHEN true THEN TIME '01:02:03.1234567' ELSE TIME '01:02:03.123456789' END)
        """
    ).collect()[0]
    assert tuple(prec_row) == (
        "time(4)",
        "time(6)",
        "time(7)",
        "time(4)",
        "time(9)",
        "time(9)",
        "time(2)",
        "time(4)",
        "time(7)",
        "time(4)",
        "time(9)",
    )

    union_2_6 = spark.sql("SELECT CAST(TIME '01:02:03' AS TIME(2)) AS t UNION ALL SELECT TIME '01:02:03' AS t")
    assert union_2_6.dtypes == [("t", "time(6)")]
    assert union_2_6.selectExpr("typeof(t)").distinct().collect() == [(("time(6)",))]

    union_7_9 = spark.sql("SELECT TIME '01:02:03.1234567' AS t UNION ALL SELECT TIME '01:02:03.123456789' AS t")
    assert union_7_9.dtypes == [("t", "time(9)")]
    assert union_7_9.selectExpr("typeof(t)").distinct().collect() == [(("time(9)",))]

    union_2_7 = spark.sql("SELECT CAST(TIME '01:02:03' AS TIME(2)) AS t UNION ALL SELECT TIME '01:02:03.1234567' AS t")
    assert union_2_7.dtypes == [("t", "time(7)")]
    assert union_2_7.selectExpr("typeof(t)").distinct().collect() == [(("time(7)",))]

    values_2_4 = spark.sql(
        "SELECT typeof(t) FROM VALUES (CAST(TIME '01:02:03' AS TIME(2))), (CAST(TIME '01:02:03' AS TIME(4))) AS v(t)"
    )
    assert {r[0] for r in values_2_4.collect()} == {"time(4)"}

    # 3. Column naming for CAST(x AS TIME(2)), DataFrame cast, TIME(7) literal, and CAST(... AS TIME(9)).
    df_col = spark.sql("SELECT TIME '14:30:45.123456' AS x")
    assert df_col.selectExpr("CAST(x AS TIME(2))").columns == ["x"]
    assert df_col.select(F.col("x").cast("time(2)")).columns == ["x"]
    assert spark.sql("SELECT TIME '14:30:45.1234567'").columns == ["TIME '14:30:45.1234567'"]
    assert spark.sql("SELECT CAST('14:30:45.123456789' AS TIME(9))").columns == ["CAST(14:30:45.123456789 AS TIME(9))"]

    # 4. TIME literal validation errors (>9 fractional digits and invalid syntax).
    with pytest.raises(Exception, match="INVALID_TIME_LITERAL_PRECISION"):
        spark.sql("SELECT TIME '14:30:45.1234567890'").collect()
    with pytest.raises(Exception, match="INVALID_TYPED_LITERAL"):
        spark.sql("SELECT TIME 'not-a-time'").collect()

    # 5. Sub-unit TIME(2) truncation on top-level string/time and nested STRUCT<t: TIME(2)> casts.
    trunc_row = spark.sql(
        """
        SELECT
            CAST(CAST('12:34:56.789123' AS TIME(2)) AS STRING),
            CAST(CAST(NAMED_STRUCT('t', TIME '12:34:56.789123') AS STRUCT<t: TIME(2)>).t AS STRING)
        """
    ).collect()[0]
    assert tuple(trunc_row) == ("12:34:56.78", "12:34:56.78")

    # 6. Dictionary<Int32, Timestamp(us, tz)> -> TIME(2) under non-UTC session timezone.
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    dict_ts = pa.DictionaryArray.from_arrays(
        pa.array([0, None], type=pa.int32()),
        pa.array([1_721_046_600_789_123], type=pa.timestamp("us", tz="UTC")),
    )
    ts_path = tmp_path / "dict_ts_to_time.arrow"
    ts_tbl = pa.table({"id": pa.array([0, 1], type=pa.int32()), "ts": dict_ts})
    with pa.ipc.new_file(str(ts_path), ts_tbl.schema) as writer:
        writer.write_table(ts_tbl)
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        ts_rows = (
            spark.read.format("arrow")
            .load(str(ts_path))
            .selectExpr("id", "typeof(CAST(ts AS TIME(2)))", "CAST(CAST(ts AS TIME(2)) AS STRING)")
            .orderBy("id")
            .collect()
        )
        assert [tuple(r) for r in ts_rows] == [
            (0, "time(2)", "08:30:00.78"),
            (1, "time(2)", None),
        ]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_string_to_time_cast_validation_and_truncation(spark):
    prev_ansi = spark.conf.get("spark.sql.ansi.enabled")
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    invalid_inputs = [
        "-1",
        "-999999",
        "123456",
        "99999999",
        "86399999999",
        "99999999999",
        "23:59:60",
        "12:34:60.789",
        "24:00:00",
        "abc",
        "",
        "2024-01-01",
        "12:34:56Z",
        "12:34:56+01:00",
    ]
    try:
        spark.conf.set("spark.sql.ansi.enabled", "true")
        # 1. Invalid strings must fail with [CAST_INVALID_INPUT] under ANSI CAST across precisions,
        #    and return NULL under TRY_CAST (both top-level constants and dynamic columns).
        for p in (0, 2, 3, 6, 7, 9):
            for bad in ("-1", "99999999999", "23:59:60", "24:00:00", "abc", ""):
                with pytest.raises(Exception, match="CAST_INVALID_INPUT"):
                    spark.sql(f"SELECT CAST('{bad}' AS TIME({p}))").collect()
                row = spark.sql(
                    f"SELECT TRY_CAST(s AS TIME({p})) IS NULL, CAST(TRY_CAST(s AS TIME({p})) AS STRING) "  # noqa: S608
                    f"FROM VALUES ('{bad}') AS v(s)"
                ).first()
                assert tuple(row) == (True, None)

        values_sql = ", ".join(f"({idx}, '{s}')" for idx, s in enumerate(invalid_inputs))
        try_rows = [
            tuple(r)
            for r in spark.sql(
                f"""
                SELECT
                    id,
                    TRY_CAST(s AS TIME(0)) IS NULL,
                    TRY_CAST(s AS TIME(3)) IS NULL,
                    TRY_CAST(s AS TIME(7)) IS NULL,
                    CAST(TRY_CAST(s AS TIME(0)) AS STRING)
                FROM VALUES {values_sql} AS v(id, s)
                ORDER BY id
                """  # noqa: S608
            ).collect()
        ]
        assert try_rows == [(idx, True, True, True, None) for idx in range(len(invalid_inputs))]

        # 2. Non-ANSI CAST returns NULL for all invalid strings without turning negative ticks into 00:00:00.
        spark.conf.set("spark.sql.ansi.enabled", "false")
        non_ansi_rows = [
            tuple(r)
            for r in spark.sql(
                f"""
                SELECT
                    id,
                    CAST(CAST(s AS TIME(0)) AS STRING),
                    CAST(CAST(s AS TIME(3)) AS STRING),
                    CAST(CAST(s AS TIME(7)) AS STRING)
                FROM VALUES {values_sql} AS v(id, s)
                ORDER BY id
                """  # noqa: S608
            ).collect()
        ]
        assert non_ansi_rows == [(idx, None, None, None) for idx in range(len(invalid_inputs))]

        # Non-ANSI implicit TIME(0) = '-1' comparison must yield NULL, never True.
        cmp_non_ansi = spark.sql(
            "SELECT CAST(TIME '00:00:00' AS TIME(0)) = s FROM VALUES ('-1'), ('00:00:00') AS v(s)"
        ).collect()
        assert [r[0] for r in cmp_non_ansi] == [None, True]

        # 3. Valid strings: whitespace trimming, short forms, AM/PM, T prefix, trailing dot, truncation toward zero.
        spark.conf.set("spark.sql.ansi.enabled", "true")
        valid_rows = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT
                    id,
                    typeof(CAST(s AS TIME(0))),
                    CAST(CAST(s AS TIME(0)) AS STRING),
                    typeof(CAST(s AS TIME(2))),
                    CAST(CAST(s AS TIME(2)) AS STRING),
                    typeof(CAST(s AS TIME(7))),
                    CAST(CAST(s AS TIME(7)) AS STRING),
                    typeof(CAST(s AS TIME(9))),
                    CAST(CAST(s AS TIME(9)) AS STRING)
                FROM VALUES
                    (1, '1:2:3.456'),
                    (2, '  1:2:3.456789123  '),
                    (3, '12:34'),
                    (4, '12:34:56.'),
                    (5, '1:2:3 PM'),
                    (6, '12:00:00 AM'),
                    (7, 'T12:34:56.789123456999'),
                    (8, CAST(NULL AS STRING))
                AS v(id, s)
                ORDER BY id
                """
            ).collect()
        ]
        assert valid_rows == [
            (1, "time(0)", "01:02:03", "time(2)", "01:02:03.45", "time(7)", "01:02:03.456", "time(9)", "01:02:03.456"),
            (
                2,
                "time(0)",
                "01:02:03",
                "time(2)",
                "01:02:03.45",
                "time(7)",
                "01:02:03.4567891",
                "time(9)",
                "01:02:03.456789123",
            ),
            (3, "time(0)", "12:34:00", "time(2)", "12:34:00", "time(7)", "12:34:00", "time(9)", "12:34:00"),
            (4, "time(0)", "12:34:56", "time(2)", "12:34:56", "time(7)", "12:34:56", "time(9)", "12:34:56"),
            (5, "time(0)", "13:02:03", "time(2)", "13:02:03", "time(7)", "13:02:03", "time(9)", "13:02:03"),
            (6, "time(0)", "00:00:00", "time(2)", "00:00:00", "time(7)", "00:00:00", "time(9)", "00:00:00"),
            (
                7,
                "time(0)",
                "12:34:56",
                "time(2)",
                "12:34:56.78",
                "time(7)",
                "12:34:56.7891234",
                "time(9)",
                "12:34:56.789123456",
            ),
            (8, "time(0)", None, "time(2)", None, "time(7)", None, "time(9)", None),
        ]

        # DataFrame .cast() preserves column name through StringToTimeCast.
        df_str = spark.sql("SELECT '1:2:3.456' AS col_t")
        assert df_str.select(F.col("col_t").cast("time(2)")).columns == ["col_t"]
        assert df_str.select(F.col("col_t").cast("time(2)").cast("time(0)")).columns == ["col_t"]

        # 4. ANSI implicit comparison / UNION / MAP / conditional / PIVOT coercion rejects '-1'.
        for bad_sql in [
            "SELECT CAST(TIME '00:00:00' AS TIME(0)) = '-1'",
            "SELECT CAST(TIME '00:00:00' AS TIME(0)) UNION ALL SELECT '-1'",
            "SELECT map(CAST(TIME '00:00:00' AS TIME(0)), 1, '-1', 2)",
            "SELECT COALESCE(CAST(NULL AS TIME(0)), '-1')",
            "SELECT CASE WHEN false THEN CAST(TIME '00:00:00' AS TIME(0)) ELSE '-1' END",
            "SELECT * FROM (SELECT 1 AS k, CAST(TIME '00:00:00' AS TIME(0)) AS t, 10 AS v) PIVOT (SUM(v) FOR t IN ('-1'))",
        ]:
            with pytest.raises(Exception, match="CAST_INVALID_INPUT"):
                spark.sql(bad_sql).collect()

        # 5. Nested STRUCT / ARRAY / MAP (including positional struct rename, composition with ConvertTz & TimeTruncate,
        #    NULL parent containers hiding invalid children, and non-nullable MAP key cast rejection).
        with pytest.raises(Exception, match="CAST_INVALID_INPUT"):
            spark.sql("SELECT CAST(struct('-1') AS STRUCT<t: TIME(0)>)").collect()
        with pytest.raises(Exception, match="CAST_INVALID_INPUT"):
            spark.sql("SELECT CAST(map('-1', 1) AS MAP<TIME(2), INT>)").collect()
        with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
            spark.sql("SELECT TRY_CAST(map('-1', 1) AS MAP<TIME(2), INT>)").collect()
        spark.conf.set("spark.sql.ansi.enabled", "false")
        with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
            spark.sql("SELECT CAST(map('-1', 1) AS MAP<TIME(2), INT>)").collect()
        spark.conf.set("spark.sql.ansi.enabled", "true")

        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        nested_row = spark.sql(
            """
            SELECT
                typeof(arr_try),
                CAST(arr_try AS STRING),
                typeof(st_pos),
                CAST(st_pos AS STRING),
                typeof(st_comp),
                CAST(st_comp AS STRING),
                typeof(map_ok),
                CAST(map_ok AS STRING),
                typeof(map_val_try),
                CAST(map_val_try AS STRING)
            FROM (
                SELECT
                    TRY_CAST(array('1:2:3.456', '-1', '23:59:60') AS ARRAY<TIME(2)>) AS arr_try,
                    CAST(named_struct('b', '1:2:3.456', 'a', '10:20:30.999') AS STRUCT<a: TIME(2), b: TIME(0)>) AS st_pos,
                    CAST(
                        named_struct(
                            'a', '1:2:3.456',
                            'b', TIMESTAMP_NTZ '2024-07-15 12:00:00',
                            'c', TIME '04:05:06.789123'
                        ) AS STRUCT<a: TIME(2), b: TIMESTAMP, c: TIME(2)>
                    ) AS st_comp,
                    CAST(map('1:2:3.456', 1) AS MAP<TIME(2), INT>) AS map_ok,
                    TRY_CAST(map(1, '-1', 2, '1:2:3.456') AS MAP<INT, TIME(2)>) AS map_val_try
            )
            """
        ).first()
        assert tuple(nested_row) == (
            "array<time(2)>",
            "[01:02:03.45, null, null]",
            "struct<a:time(2),b:time(0)>",
            "{01:02:03.45, 10:20:30}",
            "struct<a:time(2),b:timestamp,c:time(2)>",
            "{01:02:03.45, 2024-07-15 12:00:00, 04:05:06.78}",
            "map<time(2),int>",
            "{01:02:03.45 -> 1}",
            "map<int,time(2)>",
            "{1 -> null, 2 -> 01:02:03.45}",
        )

        # NULL parent container hiding an invalid string child must not fail strict CAST.
        hidden_rows = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT id, CAST(CAST(st AS STRUCT<t: TIME(2)>) AS STRING)
                FROM (
                    SELECT
                        id,
                        CASE WHEN id = 0 THEN NULL ELSE named_struct('t', s) END AS st
                    FROM VALUES (0, '-1'), (1, '1:2:3.456') AS v(id, s)
                )
                ORDER BY id
                """
            ).collect()
        ]
        assert hidden_rows == [(0, None), (1, "{01:02:03.45}")]

        # Distributed shuffle execution of StringToTimeCast (exercises physical proto tag 63).
        shuffled_rows = [
            tuple(r)
            for r in spark.sql(
                "SELECT id, s FROM VALUES (1, '1:2:3.456'), (2, '-1'), (3, '23:59:59.987654321') AS v(id, s)"
            )
            .repartition(4, "id")
            .selectExpr(
                "id",
                "typeof(TRY_CAST(s AS TIME(2))) AS ty2",
                "CAST(TRY_CAST(s AS TIME(2)) AS STRING) AS t2",
                "CAST(TRY_CAST(s AS TIME(7)) AS STRING) AS t7",
            )
            .orderBy("id")
            .collect()
        ]
        assert shuffled_rows == [
            (1, "time(2)", "01:02:03.45", "01:02:03.456"),
            (2, "time(2)", None, None),
            (3, "time(2)", "23:59:59.98", "23:59:59.9876543"),
        ]
    finally:
        spark.conf.set("spark.sql.ansi.enabled", prev_ansi)
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Arrow Dictionary, LargeUtf8, Utf8View, RunEndEncoded, ListView, LargeListView, FixedSizeList, and Union STRING->TIME(p) casts",
)
def test_string_to_time_arrow_encodings(spark, tmp_path):
    dict_arr = pa.DictionaryArray.from_arrays(
        pa.array([0, None, 0], type=pa.int32()),
        # Index 1 ('-1') is unused in keys and must not fail strict CAST.
        pa.array(["1:2:3.456", "-1"], type=pa.string()),
    )
    large_utf8 = pa.array(["01:02:03.456", None, "23:59:59.987"], type=pa.large_string())
    utf8_view = pa.array(["01:02:03.456", None, "23:59:59.987"], type=pa.string_view())
    ree_arr = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2, 3], type=pa.int32()),
        pa.array(["1:2:3.456", None, "4:5:6.789"], type=pa.string()),
    )
    list_view = pa.array([["1:2:3.456", "4:5:6.789"], None, ["07:08:09.123"]], type=pa.list_view(pa.string()))
    large_list_view = pa.array(
        [["1:2:3.456"], None, ["07:08:09.123"]],
        type=pa.large_list_view(pa.string()),
    )
    fixed_list = pa.array(
        [["1:2:3.456", "4:5:6.789"], None, ["07:08:09.123", "10:11:12.345"]],
        type=pa.list_(pa.string(), 2),
    )
    tbl = pa.table(
        {
            "id": pa.array([0, 1, 2], type=pa.int32()),
            "d": dict_arr,
            "lu": large_utf8,
            "uv": utf8_view,
            "r": ree_arr,
            "lv": list_view,
            "llv": large_list_view,
            "fl": fixed_list,
        }
    )
    path = tmp_path / "str_to_time_encodings.arrow"
    with pa.ipc.new_file(str(path), tbl.schema) as writer:
        writer.write_table(tbl)

    rows = [
        tuple(r)
        for r in spark.read.format("arrow")
        .load(str(path))
        .selectExpr(
            "id",
            "CAST(CAST(d AS TIME(2)) AS STRING)",
            "CAST(CAST(lu AS TIME(2)) AS STRING)",
            "CAST(CAST(uv AS TIME(2)) AS STRING)",
            "CAST(CAST(r AS TIME(2)) AS STRING)",
            "CAST(CAST(lv AS ARRAY<TIME(2)>) AS STRING)",
            "CAST(CAST(llv AS ARRAY<TIME(2)>) AS STRING)",
            "CAST(CAST(fl AS ARRAY<TIME(2)>) AS STRING)",
        )
        .orderBy("id")
        .collect()
    ]
    assert rows == [
        (
            0,
            "01:02:03.45",
            "01:02:03.45",
            "01:02:03.45",
            "01:02:03.45",
            "[01:02:03.45, 04:05:06.78]",
            "[01:02:03.45]",
            "[01:02:03.45, 04:05:06.78]",
        ),
        (1, None, None, None, None, None, None, None),
        (
            2,
            "01:02:03.45",
            "23:59:59.98",
            "23:59:59.98",
            "04:05:06.78",
            "[07:08:09.12]",
            "[07:08:09.12]",
            "[07:08:09.12, 10:11:12.34]",
        ),
    ]

    # Invalid active value inside Dictionary / RunEndEncoded / ListView fails strict CAST and yields NULL in TRY_CAST.
    bad_tbl = pa.table(
        {
            "id": pa.array([0, 1], type=pa.int32()),
            "d": pa.DictionaryArray.from_arrays(
                pa.array([0, 1], type=pa.int32()),
                pa.array(["1:2:3.456", "-1"], type=pa.string()),
            ),
            "r": pa.RunEndEncodedArray.from_arrays(
                pa.array([1, 2], type=pa.int32()),
                pa.array(["1:2:3.456", "23:59:60"], type=pa.string()),
            ),
            "lv": pa.array([["1:2:3.456"], ["-1"]], type=pa.list_view(pa.string())),
        }
    )
    bad_path = tmp_path / "str_to_time_encodings_bad.arrow"
    with pa.ipc.new_file(str(bad_path), bad_tbl.schema) as writer:
        writer.write_table(bad_tbl)

    for col_expr in ["CAST(d AS TIME(2))", "CAST(r AS TIME(2))", "CAST(lv AS ARRAY<TIME(2)>)"]:
        with pytest.raises(Exception, match="CAST_INVALID_INPUT"):
            spark.read.format("arrow").load(str(bad_path)).selectExpr(col_expr).collect()

    bad_try_rows = [
        tuple(r)
        for r in spark.read.format("arrow")
        .load(str(bad_path))
        .selectExpr(
            "id",
            "CAST(TRY_CAST(d AS TIME(2)) AS STRING)",
            "CAST(TRY_CAST(r AS TIME(2)) AS STRING)",
            "CAST(TRY_CAST(lv AS ARRAY<TIME(2)>) AS STRING)",
        )
        .orderBy("id")
        .collect()
    ]
    assert bad_try_rows == [
        (0, "01:02:03.45", "01:02:03.45", "[01:02:03.45]"),
        (1, None, None, "[null]"),
    ]


def test_time_precision_preserved_across_hofs_and_collections(spark, tmp_path):
    # 1. All 6 HOFs across TIME(0), TIME(2), TIME(3), TIME(7), TIME(8), TIME(9) + nested containers.
    hof_row = spark.sql(
        """
        SELECT
            typeof(transform(array(CAST(TIME '01:02:03' AS TIME(0))), x -> x)),
            typeof(transform(array(CAST(TIME '01:02:03.456' AS TIME(3))), x -> x)),
            typeof(transform(array(CAST(TIME '01:02:03.4567891' AS TIME(7))), x -> x)),
            typeof(transform(array(CAST(TIME '01:02:03' AS TIME(0))), (x, i) -> CASE WHEN i >= 0 THEN CAST(TIME '04:05:06.78' AS TIME(2)) END)),
            typeof(transform(array(CAST(TIME '01:02:03' AS TIME(0))), x -> named_struct('t', x))),
            typeof(transform(array(CAST(TIME '01:02:03' AS TIME(0))), x -> array(x))),
            typeof(transform(array(CAST(TIME '01:02:03' AS TIME(0))), x -> map(1, x))),
            typeof(transform(array(named_struct('t', CAST(TIME '01:02:03' AS TIME(0)))), s -> s.t)),
            typeof(transform_keys(map(CAST(TIME '01:02:03' AS TIME(0)), 1), (k, v) -> k)),
            typeof(transform_keys(map(1, CAST(TIME '01:02:03.456' AS TIME(3))), (k, v) -> v)),
            typeof(transform_values(map(1, CAST(TIME '01:02:03' AS TIME(0))), (k, v) -> v)),
            typeof(transform_values(map(CAST(TIME '01:02:03.4567891' AS TIME(7)), 1), (k, v) -> k)),
            typeof(zip_with(array(CAST(TIME '01:02:03' AS TIME(0))), array(CAST(TIME '04:05:06' AS TIME(0))), (a, b) -> a)),
            typeof(zip_with(array(CAST(TIME '01:02:03' AS TIME(0))), array(CAST(TIME '04:05:06.123' AS TIME(3))), (a, b) -> coalesce(a, b))),
            typeof(zip_with(array(CAST(TIME '01:02:03.45' AS TIME(2))), array(CAST(TIME '04:05:06.1234567' AS TIME(7))), (a, b) -> coalesce(a, b))),
            typeof(aggregate(array(CAST(TIME '01:02:03' AS TIME(0))), CAST(TIME '00:00:00' AS TIME(0)), (acc, x) -> x)),
            typeof(aggregate(array(CAST(TIME '01:02:03.456' AS TIME(3))), CAST(TIME '00:00:00' AS TIME(3)), (acc, x) -> acc)),
            typeof(aggregate(array(CAST(TIME '01:02:03' AS TIME(0))), CAST(TIME '00:00:00' AS TIME(0)), (acc, x) -> x, acc -> named_struct('t', acc))),
            typeof(map_zip_with(map(1, CAST(TIME '01:02:03' AS TIME(0))), map(1, CAST(TIME '04:05:06' AS TIME(0))), (k, v1, v2) -> v1)),
            typeof(map_zip_with(map(1, CAST(TIME '01:02:03' AS TIME(0))), map(1, CAST(TIME '04:05:06.123' AS TIME(3))), (k, v1, v2) -> coalesce(v1, v2))),
            typeof(map_zip_with(map(1, CAST(TIME '01:02:03.45' AS TIME(2))), map(1, CAST(TIME '04:05:06.1234567' AS TIME(7))), (k, v1, v2) -> coalesce(v1, v2))),
            typeof(map_zip_with(map(CAST(TIME '01:02:03.45' AS TIME(2)), 1), map(TIME '01:02:03.45000000', 2), (k, v1, v2) -> k)),
            typeof(map_zip_with(map(1, CAST(TIME '01:02:03' AS TIME(0))), map(1, CAST(TIME '04:05:06.123' AS TIME(3))), (k, v1, v2) -> named_struct('a', v1, 'b', v2)))
        """
    ).first()
    assert tuple(hof_row) == (
        "array<time(0)>",
        "array<time(3)>",
        "array<time(7)>",
        "array<time(2)>",
        "array<struct<t:time(0)>>",
        "array<array<time(0)>>",
        "array<map<int,time(0)>>",
        "array<time(0)>",
        "map<time(0),int>",
        "map<time(3),time(3)>",
        "map<int,time(0)>",
        "map<time(7),time(7)>",
        "array<time(0)>",
        "array<time(3)>",
        "array<time(7)>",
        "time(0)",
        "time(3)",
        "struct<t:time(0)>",
        "map<int,time(0)>",
        "map<int,time(3)>",
        "map<int,time(7)>",
        "map<time(8),time(8)>",
        "map<int,struct<a:time(0),b:time(3)>>",
    )

    # 2. All 6 non-HOFs + 5 array siblings across TIME(0), TIME(2), TIME(3), TIME(7), TIME(9).
    coll_row = spark.sql(
        """
        SELECT
            typeof(get(array(CAST(TIME '01:02:03' AS TIME(0))), 0)),
            typeof(get(array(CAST(TIME '01:02:03.4567891' AS TIME(7))), 0)),
            typeof(flatten(array(array(CAST(TIME '01:02:03' AS TIME(0)))))),
            typeof(flatten(array(array(CAST(TIME '01:02:03.456' AS TIME(3)))))),
            typeof(map_keys(map(CAST(TIME '01:02:03' AS TIME(0)), 1))),
            typeof(map_keys(map(CAST(TIME '01:02:03.456' AS TIME(3)), 1))),
            typeof(map_keys(map(CAST(TIME '01:02:03.4567891' AS TIME(7)), 1))),
            typeof(map_concat(map(CAST(TIME '01:02:03' AS TIME(0)), 1), map(CAST(TIME '04:05:06' AS TIME(0)), 2))),
            typeof(map_concat(map(CAST(TIME '01:02:03' AS TIME(0)), 1), map(CAST(TIME '04:05:06.123' AS TIME(3)), 2))),
            typeof(map_concat(map(CAST(TIME '01:02:03.45' AS TIME(2)), CAST(TIME '01:02:03' AS TIME(0))), map(CAST(TIME '04:05:06.1234567' AS TIME(7)), CAST(TIME '04:05:06.123456789' AS TIME(9))))),
            typeof(array_repeat(CAST(TIME '01:02:03' AS TIME(0)), 2)),
            typeof(array_repeat(CAST(TIME '01:02:03.4567891' AS TIME(7)), 2)),
            typeof(array_insert(array(CAST(TIME '01:02:03' AS TIME(0))), 1, CAST(TIME '04:05:06' AS TIME(0)))),
            typeof(array_insert(array(CAST(TIME '01:02:03' AS TIME(0))), 1, CAST(TIME '04:05:06.123' AS TIME(3)))),
            typeof(array_append(array(CAST(TIME '01:02:03' AS TIME(0))), CAST(TIME '04:05:06.123' AS TIME(3)))),
            typeof(array_prepend(array(CAST(TIME '01:02:03' AS TIME(0))), CAST(TIME '04:05:06.123' AS TIME(3)))),
            typeof(array_remove(array(CAST(TIME '01:02:03' AS TIME(0))), CAST(TIME '01:02:03.456' AS TIME(3)))),
            typeof(array_union(array(CAST(TIME '01:02:03' AS TIME(0))), array(CAST(TIME '04:05:06.123' AS TIME(3))))),
            typeof(array_except(array(CAST(TIME '01:02:03' AS TIME(0))), array(CAST(TIME '04:05:06.123' AS TIME(3))))),
            typeof(array_union(array(CAST(TIME '01:02:03.45' AS TIME(2))), array(CAST(TIME '04:05:06.1234567' AS TIME(7))))),
            typeof(array_except(array(CAST(TIME '01:02:03.45' AS TIME(2))), array(CAST(TIME '04:05:06.1234567' AS TIME(7))))),
            typeof(array_append(array(CAST(TIME '01:02:03.45' AS TIME(2))), CAST(TIME '04:05:06.1234567' AS TIME(7)))),
            typeof(array_prepend(array(CAST(TIME '01:02:03.45' AS TIME(2))), CAST(TIME '04:05:06.1234567' AS TIME(7)))),
            typeof(array_insert(array(CAST(TIME '01:02:03.45' AS TIME(2))), 1, CAST(TIME '04:05:06.1234567' AS TIME(7)))),
            typeof(array_remove(array(CAST(TIME '01:02:03.45' AS TIME(2))), CAST(TIME '04:05:06.1234567' AS TIME(7))))
        """
    ).first()
    assert tuple(coll_row) == (
        "time(0)",
        "time(7)",
        "array<time(0)>",
        "array<time(3)>",
        "array<time(0)>",
        "array<time(3)>",
        "array<time(7)>",
        "map<time(0),int>",
        "map<time(3),int>",
        "map<time(7),time(9)>",
        "array<time(0)>",
        "array<time(7)>",
        "array<time(0)>",
        "array<time(3)>",
        "array<time(3)>",
        "array<time(3)>",
        "array<time(3)>",
        "array<time(3)>",
        "array<time(3)>",
        "array<time(7)>",
        "array<time(7)>",
        "array<time(7)>",
        "array<time(7)>",
        "array<time(7)>",
        "array<time(7)>",
    )

    # 3. CTAS with map_keys preserves TIME(0) schema in Parquet catalog.
    try:
        spark.sql("DROP TABLE IF EXISTS t_map_keys_time0")
        spark.sql(
            "CREATE TABLE t_map_keys_time0 USING parquet AS "
            "SELECT map_keys(map(CAST(TIME '01:02:03' AS TIME(0)), 1)) AS ks"
        )
        desc = [(r.col_name, r.data_type) for r in spark.sql("DESCRIBE TABLE t_map_keys_time0").collect()]
        assert desc == [("ks", "array<time(0)>")]
    finally:
        spark.sql("DROP TABLE IF EXISTS t_map_keys_time0")

    # 4. Distributed shuffle execution of MapKeys + all 6 HOFs with return_metadata (exercises remote codec).
    df_dist = spark.sql(
        """
        SELECT
            id,
            array(CAST(TIME '01:02:03' AS TIME(0))) AS a0,
            array(CAST(TIME '04:05:06.123' AS TIME(3))) AS a3,
            map(CAST(TIME '01:02:03' AS TIME(0)), CAST(TIME '04:05:06.123' AS TIME(3))) AS m03
        FROM VALUES (1), (2), (3), (4) AS v(id)
        """
    ).repartition(4, "id")
    dist_rows = [
        tuple(r)
        for r in df_dist.selectExpr(
            "id",
            "typeof(transform(a0, x -> x))",
            "typeof(zip_with(a0, a3, (a, b) -> coalesce(a, b)))",
            "typeof(aggregate(a0, CAST(TIME '00:00:00' AS TIME(0)), (acc, x) -> x))",
            "typeof(transform_keys(m03, (k, v) -> k))",
            "typeof(transform_values(m03, (k, v) -> v))",
            "typeof(map_zip_with(m03, m03, (k, v1, v2) -> coalesce(v1, v2)))",
            "typeof(map_keys(m03))",
            "CAST(map_keys(m03) AS STRING)",
        )
        .orderBy("id")
        .collect()
    ]
    assert dist_rows == [
        (
            idx,
            "array<time(0)>",
            "array<time(3)>",
            "time(0)",
            "map<time(0),time(3)>",
            "map<time(0),time(3)>",
            "map<time(0),time(3)>",
            "array<time(0)>",
            "[01:02:03]",
        )
        for idx in (1, 2, 3, 4)
    ]

    # 5. Arrow IPC FixedSizeList / ListView / LargeListView / Dictionary<Map> coverage for get() and map_keys().
    time_field = pa.field("item", pa.time64("us"), nullable=True, metadata={b"SPARK::time::precision": b"2"})
    fsl_arr = pa.array([[3_723_450_000, 14_706_780_000]], type=pa.list_(time_field, 2))
    lv_arr = pa.array([[3_723_450_000]], type=pa.list_view(time_field))
    llv_arr = pa.array([[3_723_450_000]], type=pa.large_list_view(time_field))
    # PyArrow's pa.map_ drops custom key-field metadata, so use time32('s') (native TIME(0)) to test
    # Dictionary<Map<TIME(0), INT>> through MapKeys.
    map_arr = pa.array([[(3_723, 1)]], type=pa.map_(pa.time32("s"), pa.int32()))
    dict_map_arr = pa.DictionaryArray.from_arrays(pa.array([0], type=pa.int8()), map_arr)
    arrow_path = tmp_path / "get_time_list_encodings.arrow"
    arrow_tbl = pa.table({"fsl": fsl_arr, "lv": lv_arr, "llv": llv_arr, "dm": dict_map_arr})
    with pa.ipc.new_file(str(arrow_path), arrow_tbl.schema) as writer:
        writer.write_table(arrow_tbl)
    enc_row = (
        spark.read.format("arrow")
        .load(str(arrow_path))
        .selectExpr(
            "typeof(get(fsl, 0))",
            "CAST(get(fsl, 0) AS STRING)",
            "typeof(get(lv, 0))",
            "CAST(get(lv, 0) AS STRING)",
            "typeof(get(llv, 0))",
            "CAST(get(llv, 0) AS STRING)",
            "typeof(map_keys(dm))",
            "CAST(map_keys(dm) AS STRING)",
        )
        .first()
    )
    assert tuple(enc_row) == (
        "time(2)",
        "01:02:03.45",
        "time(2)",
        "01:02:03.45",
        "time(2)",
        "01:02:03.45",
        "array<time(0)>",
        "[01:02:03]",
    )


def test_string_to_time_centralized_casts_nullability_and_collection_coercion(spark):
    orig_tz = spark.conf.get("spark.sql.session.timeZone")
    orig_ansi = spark.conf.get("spark.sql.ansi.enabled")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        spark.conf.set("spark.sql.ansi.enabled", "true")

        # 1. Single nested cast combining StringToTimeCast + ConvertTz + TimeTruncate + StructRename
        #    (aligned, renamed, and rotated fields) across CAST, TRY_CAST, and df.to(schema).
        for aligned_sql, rotated_sql in (
            (
                """
                SELECT typeof(x), CAST(x.s AS STRING), unix_micros(x.ntz), CAST(x.t AS STRING)
                FROM (
                    SELECT CAST(
                        named_struct(
                            's', '12:34:56.789',
                            'ntz', TIMESTAMP_NTZ '2024-11-03 01:30:00',
                            't', TIME '01:02:03.987654321'
                        ) AS STRUCT<s: TIME(0), ntz: TIMESTAMP, t: TIME(3)>
                    ) AS x
                )
                """,
                """
                SELECT typeof(x), CAST(x.t AS STRING), unix_micros(x.s), CAST(x.ntz AS STRING)
                FROM (
                    SELECT CAST(
                        named_struct(
                            's', '12:34:56.789',
                            'ntz', TIMESTAMP_NTZ '2024-11-03 01:30:00',
                            't', TIME '01:02:03.987654321'
                        ) AS STRUCT<t: TIME(0), s: TIMESTAMP, ntz: TIME(3)>
                    ) AS x
                )
                """,
            ),
            (
                """
                SELECT typeof(x), CAST(x.s AS STRING), unix_micros(x.ntz), CAST(x.t AS STRING)
                FROM (
                    SELECT TRY_CAST(
                        named_struct(
                            's', '12:34:56.789',
                            'ntz', TIMESTAMP_NTZ '2024-11-03 01:30:00',
                            't', TIME '01:02:03.987654321'
                        ) AS STRUCT<s: TIME(0), ntz: TIMESTAMP, t: TIME(3)>
                    ) AS x
                )
                """,
                """
                SELECT typeof(x), CAST(x.t AS STRING), unix_micros(x.s), CAST(x.ntz AS STRING)
                FROM (
                    SELECT TRY_CAST(
                        named_struct(
                            's', '12:34:56.789',
                            'ntz', TIMESTAMP_NTZ '2024-11-03 01:30:00',
                            't', TIME '01:02:03.987654321'
                        ) AS STRUCT<t: TIME(0), s: TIMESTAMP, ntz: TIME(3)>
                    ) AS x
                )
                """,
            ),
        ):
            aligned = spark.sql(aligned_sql).first()
            assert tuple(aligned) == (
                "struct<s:time(0),ntz:timestamp,t:time(3)>",
                "12:34:56",
                1730622600000000,
                "01:02:03.987",
            )
            rotated = spark.sql(rotated_sql).first()
            assert tuple(rotated) == (
                "struct<t:time(0),s:timestamp,ntz:time(3)>",
                "12:34:56",
                1730622600000000,
                "01:02:03.987",
            )

        to_schema = T.StructType(
            [
                T.StructField(
                    "x",
                    T.StructType(
                        [
                            T.StructField("t", T.TimeType(3), True),
                            T.StructField("ntz", T.TimestampType(), True),
                            T.StructField("s", T.TimeType(0), True),
                            T.StructField("added", T.StringType(), True),
                        ]
                    ),
                    True,
                )
            ]
        )
        to_row = (
            spark.sql(
                """
                SELECT named_struct(
                    's', '12:34:56.789',
                    'ntz', TIMESTAMP_NTZ '2024-11-03 01:30:00',
                    't', TIME '01:02:03.987654321',
                    'drop_me', 42
                ) AS x
                """
            )
            .to(to_schema)
            .selectExpr(
                "typeof(x)",
                "CAST(x.t AS STRING)",
                "unix_micros(x.ntz)",
                "CAST(x.s AS STRING)",
                "x.added",
            )
            .first()
        )
        assert tuple(to_row) == (
            "struct<t:time(3),ntz:timestamp,s:time(0),added:string>",
            "01:02:03.987",
            1730622600000000,
            "12:34:56",
            None,
        )

        # 2. ANSI CAST('bad' AS TIME) IS NULL / IS NOT NULL / = must fail with [CAST_INVALID_INPUT].
        for sql in (
            "SELECT CAST('bad' AS TIME) IS NULL",
            "SELECT CAST('bad' AS TIME) IS NOT NULL",
            "SELECT CAST('bad' AS TIME) = CAST('bad' AS TIME)",
            "SELECT id FROM VALUES (1, 'bad') AS t(id, s) WHERE CAST(s AS TIME) IS NOT NULL",
        ):
            with pytest.raises(Exception, match="CAST_INVALID_INPUT"):
                spark.sql(sql).collect()

        spark.conf.set("spark.sql.ansi.enabled", "false")
        non_ansi_nulls = spark.sql(
            """
            SELECT
                CAST('bad' AS TIME) IS NULL,
                CAST('bad' AS TIME) IS NOT NULL,
                CAST('bad' AS TIME) = CAST('bad' AS TIME)
            """
        ).first()
        assert tuple(non_ansi_nulls) == (True, False, None)
        assert (
            spark.sql("SELECT id FROM VALUES (1, 'bad') AS t(id, s) WHERE CAST(s AS TIME) IS NOT NULL").collect() == []
        )

        # 3. array_* rejects STRING + TIME in both ANSI and non-ANSI mode.
        for ansi in ("true", "false"):
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            for sql in (
                "SELECT array_append(array('-1'), CAST(TIME '01:02:03' AS TIME(3)))",
                "SELECT array_append(array(TIME '01:02:03'), '01:02:03')",
                "SELECT array_prepend(array('-1'), CAST(TIME '01:02:03' AS TIME(3)))",
                "SELECT array_insert(array('-1'), 1, CAST(TIME '01:02:03' AS TIME(3)))",
                "SELECT array_remove(array(TIME '01:02:03'), '01:02:03')",
                "SELECT array_union(array(CAST(TIME '01:02:03' AS TIME(2))), array('-1'))",
                "SELECT array_except(array(CAST(TIME '01:02:03' AS TIME(2))), array('-1'))",
            ):
                with pytest.raises(Exception):  # noqa: B017, PT011
                    spark.sql(sql).collect()

        # 4. map_concat exact Spark 4.3.0 semantics (ANSI & non-ANSI).
        spark.conf.set("spark.sql.ansi.enabled", "true")
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql("SELECT map_concat(map('-1', 1), map(CAST(TIME '01:02:03' AS TIME(3)), 2))").collect()
        with pytest.raises(Exception, match="CAST_INVALID_INPUT"):
            spark.sql("SELECT map_concat(map(1, '-1'), map(2, CAST(TIME '01:02:03' AS TIME(6))))").collect()

        mc_ansi_val = spark.sql(
            "SELECT typeof(m), CAST(m AS STRING) FROM ("
            "  SELECT map_concat(map(1, '12:34:56.789'), map(2, CAST(TIME '01:02:03.45' AS TIME(2)))) AS m"
            ")"
        ).first()
        assert tuple(mc_ansi_val) == ("map<int,time(2)>", "{1 -> 12:34:56.78, 2 -> 01:02:03.45}")

        mc_ansi_struct = spark.sql(
            "SELECT typeof(m), CAST(m AS STRING) FROM ("
            "  SELECT map_concat("
            "    map(named_struct('t', CAST('01:02:03' AS TIME(0))), 1),"
            "    map(named_struct('t', '01:02:04.999'), 2)"
            "  ) AS m"
            ")"
        ).first()
        assert tuple(mc_ansi_struct) == ("map<struct<t:time(0)>,int>", "{{01:02:03} -> 1, {01:02:04} -> 2}")

        spark.conf.set("spark.sql.ansi.enabled", "false")
        mc_non_ansi_key = spark.sql(
            "SELECT typeof(m), CAST(m AS STRING) FROM ("
            "  SELECT map_concat(map('-1', 1), map(CAST(TIME '01:02:03' AS TIME(3)), 2)) AS m"
            ")"
        ).first()
        assert tuple(mc_non_ansi_key) == ("map<string,int>", "{-1 -> 1, 01:02:03 -> 2}")

        mc_non_ansi_val = spark.sql(
            "SELECT typeof(m), CAST(m AS STRING) FROM ("
            "  SELECT map_concat(map(1, '-1'), map(2, CAST(TIME '01:02:03.45' AS TIME(6)))) AS m"
            ")"
        ).first()
        assert tuple(mc_non_ansi_val) == ("map<int,string>", "{1 -> -1, 2 -> 01:02:03.45}")

        mc_non_ansi_struct = spark.sql(
            "SELECT typeof(m), CAST(m AS STRING) FROM ("
            "  SELECT map_concat("
            "    map(named_struct('t', CAST('01:02:03.45' AS TIME(6))), 1),"
            "    map(named_struct('t', '01:02:04.999'), 2)"
            "  ) AS m"
            ")"
        ).first()
        assert tuple(mc_non_ansi_struct) == (
            "map<struct<t:string>,int>",
            "{{01:02:03.45} -> 1, {01:02:04.999} -> 2}",
        )

        # 5. map_contains_key cross-tier TIME(0..6) vs TIME(7..9) widening and STRING rejection.
        for ansi in ("true", "false"):
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            mck = spark.sql(
                """
                SELECT
                    map_contains_key(map(CAST(TIME '01:02:03' AS TIME(0)), 1), CAST(TIME '01:02:03' AS TIME(7))),
                    map_contains_key(map(CAST(TIME '01:02:03' AS TIME(0)), 1), CAST(TIME '01:02:03.0000001' AS TIME(7))),
                    map_contains_key(map(CAST(TIME '01:02:03' AS TIME(7)), 1), CAST(TIME '01:02:03' AS TIME(0))),
                    map_contains_key(map(CAST(TIME '01:02:03.0000001' AS TIME(7)), 1), CAST(TIME '01:02:03' AS TIME(0)))
                """
            ).first()
            assert tuple(mck) == (True, False, True, False)
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.sql("SELECT map_contains_key(map(CAST(TIME '01:02:03' AS TIME(0)), 1), '01:02:03')").collect()

        # 6. aggregate HOF rejects mismatched TIME(p) top-level and nested, while keeping valid coercions.
        spark.conf.set("spark.sql.ansi.enabled", "true")
        for sql in (
            "SELECT aggregate(array(CAST(TIME '01:02:03.12345' AS TIME(5))), CAST(TIME '01:02:03' AS TIME(2)), (acc, x) -> greatest(acc, x))",
            "SELECT aggregate(array(CAST(TIME '01:02:03' AS TIME(6))), CAST(TIME '01:02:03' AS TIME(0)), (acc, x) -> x)",
            "SELECT aggregate(array(CAST(TIME '01:02:03.123456789' AS TIME(9))), CAST(TIME '01:02:03.1234567' AS TIME(7)), (acc, x) -> x)",
            "SELECT aggregate(array(named_struct('t', CAST(TIME '01:02:03' AS TIME(6)))), named_struct('t', CAST(TIME '01:02:03' AS TIME(0))), (acc, x) -> x)",
            "SELECT aggregate(array(array(CAST(TIME '01:02:03.123' AS TIME(3)))), array(CAST(TIME '01:02:03' AS TIME(0))), (acc, x) -> x)",
            "SELECT aggregate(array(map(CAST(TIME '01:02:03.123' AS TIME(3)), 1)), map(CAST(TIME '01:02:03' AS TIME(0)), 1), (acc, x) -> x)",
        ):
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.sql(sql).collect()

        ok_agg = spark.sql(
            """
            SELECT
                CAST(aggregate(array(CAST(TIME '01:02:03.12' AS TIME(2))), CAST(TIME '00:00:00' AS TIME(2)), (acc, x) -> greatest(acc, x)) AS STRING),
                aggregate(array(1, 2, 3), 0L, (acc, x) -> if(x > 0, 0, acc))
            """
        ).first()
        assert tuple(ok_agg) == ("01:02:03.12", 0)

        # 7. get(array, non-numeric) rejects DATE / TIMESTAMP / BOOLEAN / BINARY index types.
        for sql in (
            "SELECT get(array(10, 20, 30), DATE '1970-01-01')",
            "SELECT get(array(10, 20, 30), TIMESTAMP '1970-01-01 00:00:00')",
            "SELECT get(array(10, 20, 30), true)",
            "SELECT get(array(10, 20, 30), X'01')",
        ):
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.sql(sql).collect()
    finally:
        spark.conf.set("spark.sql.ansi.enabled", orig_ansi)
        spark.conf.set("spark.sql.session.timeZone", orig_tz)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Arrow RunEndEncoded safe TRY_CAST and ANSI CAST to TIME(p) and cross-tier nested TIME(0)+TIME(7)",
)
def test_ree_string_to_time_safe_cast_and_cross_tier_nested_collections(spark, tmp_path):
    orig_ansi = spark.conf.get("spark.sql.ansi.enabled")
    try:
        spark.conf.set("spark.sql.ansi.enabled", "true")
        ree_arr = pa.RunEndEncodedArray.from_arrays(
            pa.array([1, 2], type=pa.int32()),
            pa.array(["01:02:03.456", "bad"], type=pa.string()),
        )
        ipc_path = tmp_path / "ree_str_to_time.arrow"
        tbl = pa.table({"id": pa.array([1, 2], type=pa.int32()), "r": ree_arr})
        with pa_ipc.new_file(ipc_path, tbl.schema) as writer:
            writer.write_table(tbl)

        df_ree = spark.read.format("arrow").load(str(ipc_path))
        rows = df_ree.selectExpr("id", "CAST(TRY_CAST(r AS TIME(2)) AS STRING) AS t").orderBy("id").collect()
        assert [tuple(r) for r in rows] == [(1, "01:02:03.45"), (2, None)]

        with pytest.raises(Exception, match="CAST_INVALID_INPUT"):
            df_ree.selectExpr("CAST(r AS TIME(2))").collect()

        # Cross-tier TIME(0) from CAST(string AS TIME(0)) + TIME(7) inside nested struct collections.
        for ansi in ("true", "false"):
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            ct = spark.sql(
                """
                SELECT
                    typeof(map_concat(
                        map(named_struct('t', CAST('01:02:03' AS TIME(0))), 1),
                        map(named_struct('t', CAST(TIME '01:02:04.1234567' AS TIME(7))), 2)
                    )),
                    typeof(array_union(
                        array(named_struct('t', CAST('01:02:03' AS TIME(0)))),
                        array(named_struct('t', CAST(TIME '01:02:04.1234567' AS TIME(7))))
                    ))
                """
            ).first()
            assert tuple(ct) == ("map<struct<t:time(7)>,int>", "array<struct<t:time(7)>>")
    finally:
        spark.conf.set("spark.sql.ansi.enabled", orig_ansi)


def test_map_concat_array_insert_duplicate_struct_and_non_ansi_time_string(spark):
    orig_ansi = spark.conf.get("spark.sql.ansi.enabled")
    try:
        # 1. map_concat and array_insert on ARRAY<TIME(p)> (metadata-preserving list concat).
        for ansi in ("true", "false"):
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            row = spark.sql(
                """
                SELECT
                    typeof(mc_val), CAST(mc_val AS STRING),
                    typeof(mc_key), CAST(mc_key AS STRING),
                    typeof(mc_mix), CAST(mc_mix AS STRING),
                    typeof(mc_empty), CAST(mc_empty AS STRING),
                    CAST(mc_null AS STRING),
                    typeof(mc_one), CAST(mc_one AS STRING),
                    typeof(mc_three), CAST(mc_three AS STRING)
                FROM (
                    SELECT
                        map_concat(
                            map(1, array(CAST('12:00:00.10' AS TIME(2)))),
                            map(2, array(CAST('13:00:00.20' AS TIME(2))))
                        ) AS mc_val,
                        map_concat(
                            map(array(CAST('12:00:00.10' AS TIME(2))), 1),
                            map(array(CAST('13:00:00.20' AS TIME(2))), 2)
                        ) AS mc_key,
                        map_concat(
                            map(1, array(CAST('12:00:00.10' AS TIME(2)))),
                            map(2, array(CAST('13:00:00.1234' AS TIME(4))))
                        ) AS mc_mix,
                        map_concat(
                            map(),
                            map(1, array(CAST('12:00:00.10' AS TIME(2))))
                        ) AS mc_empty,
                        map_concat(
                            CAST(NULL AS MAP<INT, ARRAY<TIME(2)>>),
                            map(1, array(CAST('12:00:00.10' AS TIME(2))))
                        ) AS mc_null,
                        map_concat(
                            map(1, array(CAST('12:00:00.10' AS TIME(2))))
                        ) AS mc_one,
                        map_concat(
                            map(1, array(CAST('12:00:00.10' AS TIME(2)))),
                            map(2, array(CAST('13:00:00.1234' AS TIME(4)))),
                            map(3, array(CAST('14:00:00.3' AS TIME(1))))
                        ) AS mc_three
                )
                """
            ).first()
            assert tuple(row) == (
                "map<int,array<time(2)>>",
                "{1 -> [12:00:00.1], 2 -> [13:00:00.2]}",
                "map<array<time(2)>,int>",
                "{[12:00:00.1] -> 1, [13:00:00.2] -> 2}",
                "map<int,array<time(4)>>",
                "{1 -> [12:00:00.1], 2 -> [13:00:00.1234]}",
                "map<int,array<time(2)>>",
                "{1 -> [12:00:00.1]}",
                None,
                "map<int,array<time(2)>>",
                "{1 -> [12:00:00.1]}",
                "map<int,array<time(4)>>",
                "{1 -> [12:00:00.1], 2 -> [13:00:00.1234], 3 -> [14:00:00.3]}",
            )

        spark.conf.set("spark.sql.ansi.enabled", "true")
        mc_ansi_arr = spark.sql(
            """
            SELECT typeof(m), CAST(m AS STRING)
            FROM (
                SELECT map_concat(
                    map(1, array('12:00:00.123')),
                    map(2, array(CAST('13:00:00.20' AS TIME(2))))
                ) AS m
            )
            """
        ).first()
        assert tuple(mc_ansi_arr) == ("map<int,array<time(2)>>", "{1 -> [12:00:00.12], 2 -> [13:00:00.2]}")
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql("SELECT map_concat(map(1, 1), map(2, 'x'))").collect()

        spark.conf.set("spark.sql.ansi.enabled", "false")
        mc_nonansi_int_str = spark.sql(
            "SELECT typeof(m), CAST(m AS STRING) FROM (SELECT map_concat(map(1, 1), map(2, 'x')) AS m)"
        ).first()
        assert tuple(mc_nonansi_int_str) == ("map<int,string>", "{1 -> 1, 2 -> x}")

        # Scalar map_concat evaluated across multiple rows and array_insert padding/middle/NULL paths.
        multi_mc = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT id, CAST(map_concat(
                    map(1, array(CAST('12:00:00.10' AS TIME(2)))),
                    map(2, array(CAST('13:00:00.20' AS TIME(2))))
                ) AS STRING)
                FROM range(3)
                ORDER BY id
                """
            ).collect()
        ]
        assert multi_mc == [(i, "{1 -> [12:00:00.1], 2 -> [13:00:00.2]}") for i in range(3)]

        ai_rows = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT id, typeof(res), CAST(res AS STRING)
                FROM (
                    SELECT id, array_insert(a, p, e) AS res
                    FROM VALUES
                        (1, array(array(CAST('12:00:00.10' AS TIME(2)))), 3, array(CAST('13:00:00.20' AS TIME(2)))),
                        (2, array(array(CAST('12:00:00.10' AS TIME(2)))), -3, array(CAST('13:00:00.20' AS TIME(2)))),
                        (3, array(array(CAST('12:00:00.10' AS TIME(2))), array(CAST('14:00:00.30' AS TIME(2)))), 2, array(CAST('13:00:00.20' AS TIME(2)))),
                        (4, array(array(CAST('12:00:00.10' AS TIME(2)))), 3, NULL),
                        (5, NULL, 3, array(CAST('13:00:00.20' AS TIME(2))))
                    AS t(id, a, p, e)
                )
                ORDER BY id
                """
            ).collect()
        ]
        assert ai_rows == [
            (1, "array<array<time(2)>>", "[[12:00:00.1], null, [13:00:00.2]]"),
            (2, "array<array<time(2)>>", "[[13:00:00.2], null, [12:00:00.1]]"),
            (3, "array<array<time(2)>>", "[[12:00:00.1], [13:00:00.2], [14:00:00.3]]"),
            (4, "array<array<time(2)>>", "[[12:00:00.1], null, null]"),
            (5, "array<array<time(2)>>", None),
        ]

        # 2. Duplicate-field STRUCT with TIME(p) across array_* and map_* without field corruption.
        spark.conf.set("spark.sql.ansi.enabled", "true")
        dup_ansi = spark.sql(
            """
            SELECT
                CAST(map_concat(
                    map(1, named_struct('a', CAST('12:34:56.12' AS TIME(2)), 'a', CAST('01:02:03.456' AS TIME(3)))),
                    map(2, named_struct('a', CAST('02:03:04.1234' AS TIME(4)), 'a', CAST('05:06:07.89012' AS TIME(5))))
                ) AS STRING),
                CAST(map_concat(
                    map(1, named_struct('a', CAST('12:34:56.12' AS TIME(2)), 'a', CAST('01:02:03.456' AS TIME(3)))),
                    map(2, named_struct('a', '02:03:04.567', 'a', '05:06:07.8912'))
                ) AS STRING),
                CAST(map_concat(
                    map(1, named_struct('a', CAST('12:00:00.10' AS TIME(2)), 'a', 1)),
                    map(2, named_struct('a', CAST('13:00:00.1234' AS TIME(4)), 'a', 2L))
                ) AS STRING)
            """
        ).first()
        assert tuple(dup_ansi) == (
            "{1 -> {12:34:56.12, 01:02:03.456}, 2 -> {02:03:04.1234, 05:06:07.89012}}",
            "{1 -> {12:34:56.12, 01:02:03.456}, 2 -> {02:03:04.56, 05:06:07.891}}",
            "{1 -> {12:00:00.1, 1}, 2 -> {13:00:00.1234, 2}}",
        )

        spark.conf.set("spark.sql.ansi.enabled", "false")
        dup_nonansi = spark.sql(
            """
            SELECT
                CAST(map_concat(
                    map(1, named_struct('a', CAST('12:34:56.12' AS TIME(2)), 'a', CAST('01:02:03.456' AS TIME(3)))),
                    map(2, named_struct('a', 'x', 'a', 'y'))
                ) AS STRING),
                CAST(map_concat(
                    map(1, named_struct('a', CAST('12:00:00.10' AS TIME(2)), 'a', 1)),
                    map(2, named_struct('a', '13:00:00', 'a', 2))
                ) AS STRING)
            """
        ).first()
        assert tuple(dup_nonansi) == (
            "{1 -> {12:34:56.12, 01:02:03.456}, 2 -> {x, y}}",
            "{1 -> {12:00:00.1, 1}, 2 -> {13:00:00, 2}}",
        )

        # 3. Non-ANSI and ANSI TIME -> STRING formatting and nested STRUCT<TIME> + STRUCT<STRING>.
        spark.conf.set("spark.sql.ansi.enabled", "false")
        nonansi_row = spark.sql(
            """
            SELECT
                CAST(array(CAST(TIME '12:34:56.12' AS TIME(2)), 'hello') AS STRING),
                CAST(map(1, CAST(TIME '12:34:56.12' AS TIME(2)), 2, 'hello') AS STRING),
                typeof(arr_st), CAST(arr_st AS STRING),
                typeof(case_st), CAST(case_st AS STRING),
                typeof(if_st), CAST(if_st AS STRING),
                typeof(coal_st), CAST(coal_st AS STRING)
            FROM (
                SELECT
                    array(
                        named_struct('t', CAST(TIME '12:34:56.12' AS TIME(2))),
                        named_struct('t', 'hello')
                    ) AS arr_st,
                    CASE WHEN true THEN named_struct('t', CAST(TIME '12:34:56.12' AS TIME(2)))
                         ELSE named_struct('t', 'hello') END AS case_st,
                    IF(true, named_struct('t', CAST(TIME '12:34:56.12' AS TIME(2))),
                       named_struct('t', 'hello')) AS if_st,
                    coalesce(
                        named_struct('t', CAST(TIME '12:34:56.12' AS TIME(2))),
                        named_struct('t', 'hello')
                    ) AS coal_st
            )
            """
        ).first()
        assert tuple(nonansi_row) == (
            "[12:34:56.12, hello]",
            "{1 -> 12:34:56.12, 2 -> hello}",
            "array<struct<t:string>>",
            "[{12:34:56.12}, {hello}]",
            "struct<t:string>",
            "{12:34:56.12}",
            "struct<t:string>",
            "{12:34:56.12}",
            "struct<t:string>",
            "{12:34:56.12}",
        )

        union_rows = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT id, typeof(s), CAST(s AS STRING)
                FROM (
                    SELECT 1 AS id, named_struct('t', CAST(TIME '12:34:56.12' AS TIME(2))) AS s
                    UNION ALL
                    SELECT 2 AS id, named_struct('t', 'hello') AS s
                )
                ORDER BY id
                """
            ).collect()
        ]
        assert union_rows == [
            (1, "struct<t:string>", "{12:34:56.12}"),
            (2, "struct<t:string>", "{hello}"),
        ]

        spark.conf.set("spark.sql.ansi.enabled", "true")
        ansi_row = spark.sql(
            """
            SELECT
                typeof(arr_t), CAST(arr_t AS STRING),
                typeof(arr_st), CAST(arr_st AS STRING),
                typeof(case_st), CAST(case_st AS STRING),
                typeof(map_k), CAST(map_k AS STRING),
                typeof(coal_t), CAST(coal_t AS STRING)
            FROM (
                SELECT
                    array(CAST(TIME '12:34:56.12' AS TIME(2)), '13:00:00.5') AS arr_t,
                    array(
                        named_struct('t', CAST(TIME '12:34:56.12' AS TIME(2))),
                        named_struct('t', '13:00:00.5')
                    ) AS arr_st,
                    CASE WHEN true THEN named_struct('t', CAST(TIME '12:34:56.12' AS TIME(2)))
                         ELSE named_struct('t', '13:00:00.5') END AS case_st,
                    map(CAST(TIME '12:34:56.12' AS TIME(2)), 1, '13:00:00', 2) AS map_k,
                    coalesce(CAST(TIME '12:34:56.12' AS TIME(2)), '13:00:00.5') AS coal_t
            )
            """
        ).first()
        assert tuple(ansi_row) == (
            "array<time(2)>",
            "[12:34:56.12, 13:00:00.5]",
            "array<struct<t:time(2)>>",
            "[{12:34:56.12}, {13:00:00.5}]",
            "struct<t:time(2)>",
            "{12:34:56.12}",
            "map<time(2),int>",
            "{12:34:56.12 -> 1, 13:00:00 -> 2}",
            "time(2)",
            "12:34:56.12",
        )
        with pytest.raises(Exception, match=r"CAST_INVALID_INPUT.*TIME\(2\)"):
            spark.sql("SELECT array(CAST('12:34:56.12' AS TIME(2)), 'hello')").collect()
    finally:
        spark.conf.set("spark.sql.ansi.enabled", orig_ansi)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail duplicate-field struct widening in array_*/map_contains_key and Arrow LargeList/REE/Dictionary TIME coercion",
)
def test_duplicate_struct_array_ops_and_arrow_large_list_time_coercion(spark, tmp_path):
    orig_ansi = spark.conf.get("spark.sql.ansi.enabled")
    try:
        spark.conf.set("spark.sql.ansi.enabled", "true")
        dup_arr = spark.sql(
            """
            SELECT
                CAST(array_except(
                    array(named_struct('a', CAST('12:00:00' AS TIME(6)), 'a', CAST('13:00:00' AS TIME(6)))),
                    array(named_struct('a', CAST('12:00:00' AS TIME(9)), 'a', CAST('13:00:00' AS TIME(9))))
                ) AS STRING),
                map_contains_key(
                    map(named_struct('a', CAST('12:00:00.12' AS TIME(2)), 'a', CAST('13:00:00.345' AS TIME(3))), 1),
                    named_struct('a', CAST('12:00:00.12' AS TIME(4)), 'a', CAST('13:00:00.345' AS TIME(5)))
                ),
                CAST(array_append(
                    array(named_struct('a', CAST('12:00:00.10' AS TIME(2)), 'a', 1)),
                    named_struct('a', CAST('13:00:00.1234' AS TIME(4)), 'a', 2L)
                ) AS STRING),
                CAST(array_prepend(
                    array(named_struct('a', CAST('12:00:00.10' AS TIME(2)), 'a', 1)),
                    named_struct('a', CAST('13:00:00.1234' AS TIME(4)), 'a', 2L)
                ) AS STRING),
                CAST(array_insert(
                    array(named_struct('a', CAST('12:00:00.10' AS TIME(2)), 'a', 1)),
                    3,
                    named_struct('a', CAST('13:00:00.1234' AS TIME(4)), 'a', 2L)
                ) AS STRING),
                CAST(array_union(
                    array(named_struct('a', CAST('12:00:00.10' AS TIME(2)), 'a', 1)),
                    array(named_struct('a', CAST('13:00:00.1234' AS TIME(4)), 'a', 2L))
                ) AS STRING)
            """
        ).first()
        assert tuple(dup_arr) == (
            "[]",
            True,
            "[{12:00:00.1, 1}, {13:00:00.1234, 2}]",
            "[{13:00:00.1234, 2}, {12:00:00.1, 1}]",
            "[{12:00:00.1, 1}, null, {13:00:00.1234, 2}]",
            "[{12:00:00.1, 1}, {13:00:00.1234, 2}]",
        )

        # Arrow LargeList<LargeList<TIME(2)>> through array_insert padding and Dictionary/REE TIME -> STRING.
        t2_field = pa.field("item", pa.time64("us"), nullable=True, metadata={b"SPARK::time::precision": b"2"})
        inner_ll = pa.large_list(t2_field)
        outer_ll = pa.large_list(inner_ll)
        ll_arr = pa.array([[[43_200_100_000]]], type=outer_ll)
        ll_elem = pa.array([[46_800_200_000]], type=inner_ll)
        dict_t2 = pa.DictionaryArray.from_arrays(
            pa.array([0], type=pa.int32()),
            pa.array([45_296_120_000], type=pa.time64("us")),
        )
        ree_s = pa.StructArray.from_arrays(
            [
                pa.RunEndEncodedArray.from_arrays(
                    pa.array([1], type=pa.int32()),
                    pa.array(["bad"], type=pa.string()),
                ),
                pa.array([7], type=pa.int32()),
            ],
            fields=[
                pa.field("r", pa.run_end_encoded(pa.int32(), pa.string()), nullable=False),
                pa.field("x", pa.int32(), nullable=False),
            ],
        )
        tbl = pa.table(
            {
                "ll": ll_arr,
                "le": ll_elem,
                "dt": dict_t2,
                "rs": ree_s,
            }
        )
        ipc_path = tmp_path / "large_list_and_ree_time.arrow"
        with pa_ipc.new_file(ipc_path, tbl.schema) as writer:
            writer.write_table(tbl)

        spark.conf.set("spark.sql.ansi.enabled", "false")
        arrow_row = (
            spark.read.format("arrow")
            .load(str(ipc_path))
            .selectExpr(
                "CAST(array_insert(ll, 3, le) AS STRING)",
                "CAST(array(dt, 'hello') AS STRING)",
                "CAST(TRY_CAST(rs AS STRUCT<r: TIME(2), x: BIGINT>) AS STRING)",
            )
            .first()
        )
        assert tuple(arrow_row) == (
            "[[12:00:00.1], null, [13:00:00.2]]",
            "[12:34:56.12, hello]",
            "{null, 7}",
        )
    finally:
        spark.conf.set("spark.sql.ansi.enabled", orig_ansi)


def test_concat_duplicate_struct_and_time_string_formatting(spark):
    orig_ansi = spark.conf.get("spark.sql.ansi.enabled")
    try:
        for ansi in ("true", "false"):
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            scalar_row = spark.sql(
                """
                SELECT typeof(r), CAST(r AS STRING)
                FROM (
                    SELECT concat(
                        array(named_struct('a', CAST(TIME '12:00:00' AS TIME(3)), 'a', CAST(TIME '01:00:00' AS TIME(6)))),
                        array(named_struct('a', CAST(TIME '02:00:00.123456' AS TIME(6)), 'a', CAST(TIME '03:00:00' AS TIME(3))))
                    ) AS r
                )
                """
            ).first()
            assert tuple(scalar_row) == (
                "array<struct<a:time(6),a:time(6)>>",
                "[{12:00:00, 01:00:00}, {02:00:00.123456, 03:00:00}]",
            )

            col_rows = [
                tuple(r)
                for r in spark.sql(
                    """
                    SELECT id, typeof(r), CAST(r AS STRING)
                    FROM (
                        SELECT
                            id,
                            concat(
                                array(named_struct('a', CAST(TIME '12:00:00' AS TIME(3)), 'a', CAST(TIME '01:00:00' AS TIME(6)))),
                                array(named_struct('a', CAST(TIME '02:00:00.123456' AS TIME(6)), 'a', CAST(TIME '03:00:00' AS TIME(3))))
                            ) AS r
                        FROM range(2)
                    )
                    ORDER BY id
                    """
                ).collect()
            ]
            assert col_rows == [
                (0, "array<struct<a:time(6),a:time(6)>>", "[{12:00:00, 01:00:00}, {02:00:00.123456, 03:00:00}]"),
                (1, "array<struct<a:time(6),a:time(6)>>", "[{12:00:00, 01:00:00}, {02:00:00.123456, 03:00:00}]"),
            ]

            time_str_row = spark.sql(
                """
                SELECT
                    concat(CAST('01:02:03.10' AS TIME(2)), '|'),
                    concat(CAST('01:02:03.100' AS TIME(3))),
                    concat(CAST('01:02:03.000000' AS TIME(6)), '!'),
                    concat(CAST('01:02:03.1' AS TIME(1)), '|', CAST('04:05:06.2000' AS TIME(4)))
                """
            ).first()
            assert tuple(time_str_row) == (
                "01:02:03.1|",
                "01:02:03.1",
                "01:02:03!",
                "01:02:03.1|04:05:06.2",
            )

            # Concatenating non-nullable lists with NULL-element lists must widen element nullability.
            null_list_row = spark.sql(
                """
                SELECT
                    CAST(map_concat(map(1, 'a', 2, 'b'), map(3, null)) AS STRING),
                    CAST(concat(array('a'), array(null)) AS STRING)
                """
            ).first()
            assert tuple(null_list_row) == ("{1 -> a, 2 -> b, 3 -> null}", "[a, null]")
    finally:
        spark.conf.set("spark.sql.ansi.enabled", orig_ansi)


def test_nested_timestamp_string_formatting_and_time_container_coercion(spark):
    orig_ansi = spark.conf.get("spark.sql.ansi.enabled")
    orig_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        # Non-ANSI nested TIME + TIMESTAMP -> STRING and map_concat TIMESTAMP + STRING across timezones.
        spark.conf.set("spark.sql.ansi.enabled", "false")
        for tz in ("SystemV/EST5EDT", "America/Los_Angeles", "+05:30:45", "UTC"):
            spark.conf.set("spark.sql.session.timeZone", tz)
            row = spark.sql(
                """
                SELECT
                    CAST(
                        array(
                            named_struct('t', CAST('12:00:00.10' AS TIME(2)), 'ts', TIMESTAMP '2024-01-01 00:00:00'),
                            named_struct('t', '13:00:00', 'ts', 'x')
                        ) AS STRING
                    ),
                    CAST(
                        map_concat(
                            map(1, TIMESTAMP '2024-07-15 12:00:00'),
                            map(2, '2024-07-15 13:00:00')
                        ) AS STRING
                    )
                """
            ).first()
            assert tuple(row) == (
                "[{12:00:00.1, 2024-01-01 00:00:00}, {13:00:00, x}]",
                "{1 -> 2024-07-15 12:00:00, 2 -> 2024-07-15 13:00:00}",
            )

        # DATE + TIMESTAMP sibling inside a TIME-bearing struct uses session timezone.
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        for ansi in ("true", "false"):
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            dt_row = spark.sql(
                """
                SELECT
                    typeof(a),
                    unix_seconds(a[0].d),
                    unix_seconds(a[1].d)
                FROM (
                    SELECT array(
                        named_struct('t', CAST('12:00:00.10' AS TIME(2)), 'd', DATE '2024-03-10'),
                        named_struct('t', CAST('13:00:00.1234' AS TIME(4)), 'd', TIMESTAMP '2024-03-10 03:30:00')
                    ) AS a
                )
                """
            ).first()
            assert tuple(dt_row) == ("array<struct<t:time(4),d:timestamp>>", 1710057600, 1710066600)

        # ANSI BOOLEAN + STRING sibling inside TIME-bearing struct, ANSI nested map key rejection,
        # and ANSI map_concat non-TIME STRING key rejection.
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        spark.conf.set("spark.sql.ansi.enabled", "true")
        bool_row = spark.sql(
            """
            SELECT typeof(m), CAST(m AS STRING)
            FROM (
                SELECT map_concat(
                    map(1, named_struct('t', CAST('12:00:00.10' AS TIME(2)), 'b', true)),
                    map(2, named_struct('t', '13:00:00', 'b', 'false'))
                ) AS m
            )
            """
        ).first()
        assert tuple(bool_row) == (
            "map<int,struct<t:time(2),b:boolean>>",
            "{1 -> {12:00:00.1, true}, 2 -> {13:00:00, false}}",
        )

        # Top-level map(TIME, ..., STRING, ...) remains valid in ANSI mode.
        top_map = spark.sql("SELECT CAST(map(CAST('12:00:00.10' AS TIME(2)), 1, '13:00:00', 2) AS STRING)").first()[0]
        assert top_map == "{12:00:00.1 -> 1, 13:00:00 -> 2}"

        with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.DATA_DIFF_TYPES"):
            spark.sql("SELECT array(map(CAST('12:00:00.10' AS TIME(2)), 1), map('13:00:00.1234', 2))").collect()

        for bad_sql in (
            "SELECT map_concat(map('2024-01-01', 1), map(DATE '2024-01-02', 2))",
            "SELECT map_concat(map('2024-01-01 00:00:00', 1), map(TIMESTAMP '2024-01-02 00:00:00', 2))",
            "SELECT map_concat(map('true', 1), map(false, 2))",
            "SELECT map_concat(map('1', 1), map(2, 2))",
        ):
            with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.DATA_DIFF_TYPES"):
                spark.sql(bad_sql).collect()

        # ANSI map_concat and nested array/struct STRING -> TIMESTAMP parse in the active session timezone.
        for tz, expected_s1, expected_s2 in (
            ("SystemV/EST5EDT", 1721059200, 1721062800),
            ("+05:30:45", 1721024955, 1721028555),
            ("America/Los_Angeles", 1721070000, 1721073600),
        ):
            spark.conf.set("spark.sql.session.timeZone", tz)
            row = spark.sql(
                """
                SELECT
                    CAST(m AS STRING),
                    unix_seconds(m[1]),
                    unix_seconds(m[2]),
                    CAST(CAST(named_struct('ts', '2024-07-15 13:00:00') AS STRUCT<ts: TIMESTAMP>) AS STRING),
                    unix_seconds(CAST(named_struct('ts', '2024-07-15 13:00:00') AS STRUCT<ts: TIMESTAMP>).ts)
                FROM (
                    SELECT map_concat(
                        map(1, TIMESTAMP '2024-07-15 12:00:00'),
                        map(2, '2024-07-15 13:00:00')
                    ) AS m
                )
                """
            ).first()
            assert tuple(row) == (
                "{1 -> 2024-07-15 12:00:00, 2 -> 2024-07-15 13:00:00}",
                expected_s1,
                expected_s2,
                "{2024-07-15 13:00:00}",
                expected_s2,
            )
            bad_try = spark.sql("SELECT TRY_CAST(named_struct('ts', 'bad') AS STRUCT<ts: TIMESTAMP>) AS s").first()[0]
            assert bad_try.ts is None
            with pytest.raises(Exception, match=r"CAST_INVALID_INPUT"):
                spark.sql("SELECT CAST(named_struct('ts', 'bad') AS STRUCT<ts: TIMESTAMP>)").collect()

        # ANSI array of structs mixing TIME + TIMESTAMP / TIMESTAMP_NTZ with STRING sibling.
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        nested_arr = spark.sql(
            """
            SELECT
                CAST(
                    array(
                        named_struct('t', TIME '12:00:00', 'ts', TIMESTAMP_NTZ '2024-07-15 12:00:00'),
                        named_struct('t', TIME '13:00:00', 'ts', '2024-07-15 13:00:00')
                    ) AS STRING
                ),
                unix_seconds(ltz_arr[0].ts),
                unix_seconds(ltz_arr[1].ts)
            FROM (
                SELECT array(
                    named_struct('t', TIME '12:00:00', 'ts', TIMESTAMP '2024-07-15 12:00:00'),
                    named_struct('t', TIME '13:00:00', 'ts', '2024-07-15 13:00:00')
                ) AS ltz_arr
            )
            """
        ).first()
        assert tuple(nested_arr) == (
            "[{12:00:00, 2024-07-15 12:00:00}, {13:00:00, 2024-07-15 13:00:00}]",
            1721070000,
            1721073600,
        )

        # Reordered struct by-name ANSI map-key guard, disjoint/reordered concat rejection,
        # and ANSI vs non-ANSI BINARY + STRING handling.
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.DATA_DIFF_TYPES"):
            spark.sql(
                "SELECT map_concat(map(1, named_struct('b', 1, 'a', map(1, 2))), "
                "map(2, named_struct('a', map('1', 2), 'b', 3)))"
            ).collect()
        for bad_struct_sql, err_pattern in (
            (
                "SELECT concat(array(named_struct('a', 1, 'b', 2)), array(named_struct('b', 3, 'a', 4)))",
                r"different types|DATATYPE_MISMATCH",
            ),
            (
                "SELECT concat(array(named_struct('a', 1)), array(named_struct('b', 2)))",
                r"different types|DATATYPE_MISMATCH",
            ),
            (
                "SELECT map_concat(map(1, named_struct('a', 1)), map(2, named_struct('b', 2)))",
                r"DATATYPE_MISMATCH\.DATA_DIFF_TYPES",
            ),
        ):
            with pytest.raises(Exception, match=err_pattern):
                spark.sql(bad_struct_sql).collect()

        ansi_bin_row = spark.sql(
            """
            SELECT
                map_concat(map(CAST('ab' AS BINARY), 1), map('cd', 2)),
                map_concat(map(1, CAST('ab' AS BINARY)), map(2, 'cd'))
            """
        ).first()
        assert tuple(ansi_bin_row) == ({b"ab": 1, b"cd": 2}, {1: b"ab", 2: b"cd"})

        # 3-way non-ANSI string-first coercion across array, map, map_concat, coalesce, CASE WHEN,
        # and non-ANSI BINARY + STRING rejection.
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        spark.conf.set("spark.sql.ansi.enabled", "false")
        three_way = spark.sql(
            """
            SELECT
                coalesce(CAST(NULL AS DATE), CAST('12:00:00.10' AS TIME(2)), 'hello'),
                coalesce(DATE '2024-01-02', CAST('12:00:00.10' AS TIME(2)), 'hello'),
                CASE WHEN false THEN DATE '2024-01-02'
                     WHEN true THEN CAST('12:00:00.10' AS TIME(2))
                     ELSE 'hello' END,
                CAST(array(CAST('12:00:00.10' AS TIME(2)), DATE '2024-01-02', 'hello') AS STRING),
                CAST(array(CAST('12:00:00.10' AS TIME(2)), 123, 'hello') AS STRING),
                CAST(map(CAST('12:00:00.10' AS TIME(2)), 1, 123, 2, 'hello', 3) AS STRING),
                CAST(map(1, CAST('12:00:00.10' AS TIME(2)), 2, 123, 3, 'hello') AS STRING),
                CAST(map_concat(map(1, CAST('12:00:00.10' AS TIME(2))), map(2, 123), map(3, 'hello')) AS STRING)
            """
        ).first()
        assert tuple(three_way) == (
            "12:00:00.1",
            "2024-01-02",
            "12:00:00.1",
            "[12:00:00.1, 2024-01-02, hello]",
            "[12:00:00.1, 123, hello]",
            "{12:00:00.1 -> 1, 123 -> 2, hello -> 3}",
            "{1 -> 12:00:00.1, 2 -> 123, 3 -> hello}",
            "{1 -> 12:00:00.1, 2 -> 123, 3 -> hello}",
        )
        for bad_non_ansi_bin in (
            "SELECT map_concat(map(CAST('ab' AS BINARY), 1), map('cd', 2))",
            "SELECT map_concat(map(1, CAST('ab' AS BINARY)), map(2, 'cd'))",
            "SELECT array(named_struct('t', TIME '12:00:00', 'b', CAST('ab' AS BINARY)), named_struct('t', TIME '13:00:00', 'b', 'cd'))",
        ):
            with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.DATA_DIFF_TYPES"):
                spark.sql(bad_non_ansi_bin).collect()
    finally:
        spark.conf.set("spark.sql.ansi.enabled", orig_ansi)
        spark.conf.set("spark.sql.session.timeZone", orig_tz)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Arrow RunEndEncoded and Dictionary TIME NULL preservation across conditionals and concat",
)
def test_ree_and_dict_time_null_in_conditionals_and_concat(spark, tmp_path):
    orig_ansi = spark.conf.get("spark.sql.ansi.enabled")
    try:
        ree_t6 = pa.RunEndEncodedArray.from_arrays(
            pa.array([1, 2, 3], type=pa.int32()),
            pa.array([45_296_100_000, None, 43_200_100_000], type=pa.time64("us")),
        )
        dict_t6 = pa.DictionaryArray.from_arrays(
            pa.array([0, None, 1], type=pa.int32()),
            pa.array([45_296_100_000, 43_200_100_000], type=pa.time64("us")),
        )
        ree_d = pa.RunEndEncodedArray.from_arrays(
            pa.array([1, 2, 3], type=pa.int32()),
            pa.array([19_792, None, 19_793], type=pa.date32()),
        )
        dict_d = pa.DictionaryArray.from_arrays(
            pa.array([0, None, 1], type=pa.int32()),
            pa.array([19_792, 19_793], type=pa.date32()),
        )
        null_masked_struct = pa.StructArray.from_arrays(
            [pa.array(["2024-07-15 13:00:00", "not-a-ts", "2024-07-15 14:00:00"], type=pa.string())],
            names=["ts"],
            mask=pa.array([False, True, False], type=pa.bool_()),
        )
        tbl = pa.table(
            {
                "id": pa.array([0, 1, 2], type=pa.int32()),
                "ree_t6": ree_t6,
                "dict_t6": dict_t6,
                "ree_d": ree_d,
                "dict_d": dict_d,
                "s_str": null_masked_struct,
            }
        )
        ipc_path = tmp_path / "ree_dict_time_nulls.arrow"
        with pa_ipc.new_file(ipc_path, tbl.schema) as writer:
            writer.write_table(tbl)

        orig_tz = spark.conf.get("spark.sql.session.timeZone")
        try:
            spark.conf.set("spark.sql.ansi.enabled", "false")
            df = spark.read.format("arrow").load(str(ipc_path))
            rows = [
                tuple(r)
                for r in df.selectExpr(
                    "id",
                    "coalesce(ree_t6, 'hello') AS c",
                    "nvl(ree_t6, 'hello') AS n",
                    "if(true, ree_t6, 'hello') AS i",
                    "CASE WHEN true THEN ree_t6 ELSE 'hello' END AS cw",
                    "concat(ree_t6, '|') AS cr",
                    "concat(dict_t6, '|') AS cd",
                    "CAST(ree_d AS STRING) AS rd",
                    "coalesce(ree_d, CAST('12:00:00.10' AS TIME(2)), 'hello') AS crd",
                    "coalesce(dict_d, CAST('12:00:00.10' AS TIME(2)), 'hello') AS cdd",
                )
                .orderBy("id")
                .collect()
            ]
            assert rows == [
                (
                    0,
                    "12:34:56.1",
                    "12:34:56.1",
                    "12:34:56.1",
                    "12:34:56.1",
                    "12:34:56.1|",
                    "12:34:56.1|",
                    "2024-03-10",
                    "2024-03-10",
                    "2024-03-10",
                ),
                (1, "hello", "hello", None, None, None, None, None, "12:00:00.1", "12:00:00.1"),
                (
                    2,
                    "12:00:00.1",
                    "12:00:00.1",
                    "12:00:00.1",
                    "12:00:00.1",
                    "12:00:00.1|",
                    "12:00:00.1|",
                    "2024-03-11",
                    "2024-03-11",
                    "2024-03-11",
                ),
            ]

            # ANSI coalesce on REE/Dict DATE + STRING and NULL-masked nested STRING -> TIMESTAMP.
            spark.conf.set("spark.sql.ansi.enabled", "true")
            spark.conf.set("spark.sql.session.timeZone", "SystemV/EST5EDT")
            ansi_rows = [
                tuple(r)
                for r in df.selectExpr(
                    "id",
                    "CAST(coalesce(ree_d, '2024-03-15') AS STRING) AS ad",
                    "unix_seconds(CAST(s_str AS STRUCT<ts: TIMESTAMP>).ts) AS ts_s",
                )
                .orderBy("id")
                .collect()
            ]
            assert ansi_rows == [
                (0, "2024-03-10", 1721062800),
                (1, "2024-03-15", None),
                (2, "2024-03-11", 1721066400),
            ]
        finally:
            spark.conf.set("spark.sql.session.timeZone", orig_tz)
    finally:
        spark.conf.set("spark.sql.ansi.enabled", orig_ansi)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail name-based reordered struct widening and leaf-level non-ANSI string promotion",
)
def test_recursive_n_ary_struct_and_leaf_widening_preserves_order(spark):
    orig_ansi = spark.conf.get("spark.sql.ansi.enabled")
    orig_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        spark.conf.set("spark.sql.ansi.enabled", "false")

        # 1. Prepending empty map() must preserve the first non-null struct's field order (a, b).
        df1 = spark.sql(
            "SELECT map_concat("
            "map(), "
            "map(1, named_struct('a', 1, 'b', 2)), "
            "map(2, named_struct('b', 'x', 'a', 'y'))"
            ") AS m"
        )
        assert df1.schema.simpleString() == "struct<m:map<int,struct<a:string,b:string>>>"
        assert df1.first()[0] == {1: Row(a="1", b="2"), 2: Row(a="y", b="x")}

        # 2. 3-way map_concat with TIME + reordered STRING struct preserves (a, b) field order.
        row2 = spark.sql(
            "SELECT CAST(map_concat("
            "map(1, named_struct('a', TIME '12:00:00', 'b', 1)), "
            "map(2, named_struct('a', TIME '13:00:00', 'b', 2)), "
            "map(3, named_struct('b', 'x', 'a', 'y'))"
            ") AS STRING)"
        ).first()[0]
        assert row2 == "{1 -> {12:00:00, 1}, 2 -> {13:00:00, 2}, 3 -> {y, x}}"

        # 3. 3-way array with TIME + reordered STRING struct preserves (a, b) field order.
        df3 = spark.sql(
            "SELECT array("
            "named_struct('a', TIME '12:00:00', 'b', 1), "
            "named_struct('a', TIME '13:00:00', 'b', 2), "
            "named_struct('b', 'x', 'a', 'y')"
            ") AS arr"
        )
        assert df3.schema.simpleString() == "struct<arr:array<struct<a:string,b:string>>>"
        assert df3.first()[0] == [
            Row(a="12:00:00", b="1"),
            Row(a="13:00:00", b="2"),
            Row(a="y", b="x"),
        ]

        # 4. 3-way coalesce with TIME + reordered STRING struct preserves (a, b) field order.
        df4 = spark.sql(
            "SELECT coalesce("
            "named_struct('a', TIME '12:00:00', 'b', 1), "
            "named_struct('a', TIME '13:00:00', 'b', 2), "
            "named_struct('b', 'x', 'a', 'y')"
            ") AS s"
        )
        assert df4.schema.simpleString() == "struct<s:struct<a:string,b:string>>"
        assert df4.first()[0] == Row(a="12:00:00", b="1")

        # 5. Aligned structs where an unrelated sibling field already holds STRING still widen
        #    leaf-level TIME + DATE + STRING cleanly in both array() and map_concat().
        df5_arr = spark.sql(
            "SELECT array("
            "named_struct('a', TIME '12:00:00', 'b', 'x'), "
            "named_struct('a', DATE '2024-01-02', 'b', 'y'), "
            "named_struct('a', 'z', 'b', 'w')"
            ") AS arr"
        )
        assert df5_arr.schema.simpleString() == "struct<arr:array<struct<a:string,b:string>>>"
        assert df5_arr.first()[0] == [
            Row(a="12:00:00", b="x"),
            Row(a="2024-01-02", b="y"),
            Row(a="z", b="w"),
        ]

        df5_map = spark.sql(
            "SELECT map_concat("
            "map(1, named_struct('a', TIME '12:00:00', 'b', 'x')), "
            "map(2, named_struct('a', DATE '2024-01-02', 'b', 'y')), "
            "map(3, named_struct('a', 'z', 'b', 'w'))"
            ") AS m"
        )
        assert df5_map.schema.simpleString() == "struct<m:map<int,struct<a:string,b:string>>>"
        assert df5_map.first()[0] == {
            1: Row(a="12:00:00", b="x"),
            2: Row(a="2024-01-02", b="y"),
            3: Row(a="z", b="w"),
        }

        # 6. Reordered 3-way array keeps non-string field type (a: int) and widens b: TIME + STRING.
        df6 = spark.sql(
            "SELECT array("
            "named_struct('a', 1, 'b', TIME '01:02:03'), "
            "named_struct('a', 2, 'b', TIME '04:05:06'), "
            "named_struct('b', '07:08:09', 'a', 3)"
            ") AS arr"
        )
        assert df6.schema.simpleString() == "struct<arr:array<struct<a:int,b:string>>>"
        assert df6.first()[0] == [
            Row(a=1, b="01:02:03"),
            Row(a=2, b="04:05:06"),
            Row(a=3, b="07:08:09"),
        ]

        # 7. All 6 permutations of 3-way non-ANSI TIME(2) + DATE/INT + STRING across array, map, map_concat.
        for items in (
            [
                ("CAST('12:00:00.10' AS TIME(2))", "12:00:00.1"),
                ("DATE '2024-01-02'", "2024-01-02"),
                ("'hello'", "hello"),
            ],
            [("CAST('12:00:00.10' AS TIME(2))", "12:00:00.1"), ("123", "123"), ("'hello'", "hello")],
        ):
            for perm in itertools.permutations(items):
                sql_vals = [sql_expr for sql_expr, _ in perm]
                exp_vals = [exp for _, exp in perm]
                arr_sql = f"SELECT CAST(array({', '.join(sql_vals)}) AS STRING)"
                assert spark.sql(arr_sql).first()[0] == f"[{', '.join(exp_vals)}]"
                map_sql = f"SELECT CAST(map({', '.join(f'{i + 1}, {v}' for i, v in enumerate(sql_vals))}) AS STRING)"
                exp_map = "{" + ", ".join(f"{i + 1} -> {v}" for i, v in enumerate(exp_vals)) + "}"
                assert spark.sql(map_sql).first()[0] == exp_map
                mc_sql = (
                    f"SELECT CAST(map_concat({', '.join(f'map({i + 1}, {v})' for i, v in enumerate(sql_vals))}) "
                    "AS STRING)"
                )
                assert spark.sql(mc_sql).first()[0] == exp_map

        # 8. Nested NULL struct field widens cleanly without false mismatch, and duplicate-field structs
        #    preserve positional values.
        df_null_field = spark.sql(
            "SELECT array(named_struct('a', NULL, 'b', TIME '12:00:00'), named_struct('a', NULL, 'b', 'hello')) AS arr"
        )
        assert df_null_field.schema.simpleString() == "struct<arr:array<struct<a:void,b:string>>>"
        assert df_null_field.first()[0] == [Row(a=None, b="12:00:00"), Row(a=None, b="hello")]

        dup_row = spark.sql(
            "SELECT "
            "CAST(array("
            "named_struct('a', CAST('12:00:00.12' AS TIME(2)), 'a', CAST('12:00:00.123' AS TIME(3))), "
            "named_struct('a', CAST('13:00:00.45' AS TIME(2)), 'a', CAST('13:00:00.456' AS TIME(3)))"
            ") AS STRING), "
            "CAST(array("
            "named_struct('a', CAST('12:00:00.12' AS TIME(2)), 'a', 1), "
            "named_struct('a', CAST('13:00:00.456' AS TIME(3)), 'a', 2)"
            ") AS STRING)"
        ).first()
        assert tuple(dup_row) == (
            "[{12:00:00.12, 12:00:00.123}, {13:00:00.45, 13:00:00.456}]",
            "[{12:00:00.12, 1}, {13:00:00.456, 2}]",
        )
    finally:
        spark.conf.set("spark.sql.ansi.enabled", orig_ansi)
        spark.conf.set("spark.sql.session.timeZone", orig_tz)


def test_date_int_interval_and_map_concat_mismatch_rejected(spark):
    orig_ansi = spark.conf.get("spark.sql.ansi.enabled")
    try:
        rejected_queries = [
            "SELECT map_concat(map(1, DATE '2024-01-02'), map(2, 1))",
            "SELECT map_concat(map(DATE '2024-01-02', 'a'), map(1, 'b'))",
            "SELECT map_concat(map(1, struct(1)), map(2, 2))",
            "SELECT map_concat(map(1, array(1)), map(2, 2))",
            "SELECT array("
            "named_struct('t', TIME '12:00:00', 'd', DATE '2024-01-02'), "
            "named_struct('t', TIME '13:00:00', 'd', 1))",
            "SELECT array_append("
            "array(named_struct('t', TIME '12:00:00', 'd', DATE '2024-01-02')), "
            "named_struct('t', TIME '13:00:00', 'd', 1))",
            "SELECT array_prepend("
            "array(named_struct('t', TIME '12:00:00', 'd', DATE '2024-01-02')), "
            "named_struct('t', TIME '13:00:00', 'd', 1))",
            "SELECT map_contains_key("
            "map(named_struct('t', TIME '12:00:00', 'd', DATE '1970-01-02'), 1), "
            "named_struct('t', TIME '12:00:00', 'd', 1))",
            "SELECT map_concat(map(1, INTERVAL '1' YEAR), map(2, INTERVAL '1' DAY))",
            "SELECT array_append("
            "array(named_struct('t', TIME '12:00:00', 'x', INTERVAL '1' YEAR)), "
            "named_struct('t', TIME '13:00:00', 'x', INTERVAL '1' DAY))",
            "SELECT array_insert("
            "array(named_struct('t', TIME '12:00:00', 'x', INTERVAL '1' YEAR)), 1, "
            "named_struct('t', TIME '13:00:00', 'x', INTERVAL '1' DAY))",
        ]
        for ansi in ("false", "true"):
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            for sql in rejected_queries:
                with pytest.raises(AnalysisException, match="DATATYPE_MISMATCH"):
                    spark.sql(sql).collect()

            ym = spark.sql(
                "SELECT CAST(map_concat(map(1, INTERVAL '1' YEAR), map(2, INTERVAL '2' YEAR)) AS STRING)"
            ).first()[0]
            assert "1" in ym
            assert "2" in ym
            dt = spark.sql(
                "SELECT CAST(map_concat(map(1, INTERVAL '1' DAY), map(2, INTERVAL '2' HOUR)) AS STRING)"
            ).first()[0]
            assert "1 00" in dt
            assert "0 02" in dt

        spark.conf.set("spark.sql.ansi.enabled", "false")
        widened = spark.sql(
            "SELECT CAST(map_concat(map(3, 'x'), map(1, DATE '2024-01-02'), map(2, 1)) AS STRING)"
        ).first()[0]
        assert widened == "{3 -> x, 1 -> 2024-01-02, 2 -> 1}"
    finally:
        spark.conf.set("spark.sql.ansi.enabled", orig_ansi)


@pytest.mark.spark(skip_if_jvm=True, reason="Covers Arrow UInt64 ANSI widening with STRING")
def test_ansi_uint64_string_widening_no_overflow(spark, tmp_path):
    orig_ansi = spark.conf.get("spark.sql.ansi.enabled")
    val = 2**63 + 123  # 9223372036854775931 (> i64::MAX)
    path = tmp_path / "u64.arrow"
    tbl = pa.table({"u": pa.array([val], type=pa.uint64())})
    with pa_ipc.new_file(str(path), tbl.schema) as writer:
        writer.write_table(tbl)
    try:
        spark.conf.set("spark.sql.ansi.enabled", "true")
        spark.read.format("arrow").load(str(path)).createOrReplaceTempView("v_u64_ansi")
        assert spark.sql(
            "SELECT CAST(x AS STRING) AS s FROM ("
            "SELECT u AS x FROM v_u64_ansi UNION ALL SELECT '9223372036854775931' AS x)"
        ).collect() == [Row(s=str(val)), Row(s=str(val))]
        assert (
            spark.sql("SELECT CAST(map(1, u, 2, '9223372036854775931') AS STRING) FROM v_u64_ansi").first()[0]
            == f"{{1 -> {val}, 2 -> {val}}}"
        )
        assert (
            spark.sql(
                "SELECT CAST(map_concat(map(1, u), map(2, '9223372036854775931')) AS STRING) FROM v_u64_ansi"
            ).first()[0]
            == f"{{1 -> {val}, 2 -> {val}}}"
        )
        assert (
            spark.sql(
                "SELECT CAST(array(named_struct('t', TIME '12:00:00', 'u', u), "
                "named_struct('t', TIME '13:00:00', 'u', '9223372036854775931')) AS STRING) FROM v_u64_ansi"
            ).first()[0]
            == f"[{{12:00:00, {val}}}, {{13:00:00, {val}}}]"
        )
    finally:
        spark.conf.set("spark.sql.ansi.enabled", orig_ansi)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers 33k-row Dictionary(Union/Struct/FSL(REE16)) no-panic regressions and Union TZ/REE passthrough",
)
def test_encoded_union_struct_fsl_ree16_33k_rows_and_passthrough(spark, tmp_path):
    orig_tz = spark.conf.get("spark.sql.session.timeZone")
    n = 33_000
    ts_us = 1_704_067_200_000_000  # 2024-01-01 00:00:00 UTC
    t9_ns = 43_200_000_000_000  # 12:00:00

    du_ts = pa.UnionArray.from_dense(
        pa.array([0, 1], type=pa.int8()),
        pa.array([0, 0], type=pa.int32()),
        [
            pa.RunEndEncodedArray.from_arrays(
                pa.array([1], type=pa.int16()), pa.array([ts_us], type=pa.timestamp("us", tz="UTC"))
            ),
            pa.array([7], type=pa.int32()),
        ],
        field_names=["rts", "i"],
    )
    du_i64 = pa.UnionArray.from_dense(
        pa.array([0, 1], type=pa.int8()),
        pa.array([0, 0], type=pa.int32()),
        [
            pa.RunEndEncodedArray.from_arrays(pa.array([1], type=pa.int16()), pa.array([42], type=pa.int64())),
            pa.array(["x"], type=pa.string()),
        ],
        field_names=["ri", "s"],
    )
    du_t9 = pa.UnionArray.from_dense(
        pa.array([0, 1], type=pa.int8()),
        pa.array([0, 0], type=pa.int32()),
        [
            pa.RunEndEncodedArray.from_arrays(pa.array([1], type=pa.int16()), pa.array([t9_ns], type=pa.time64("ns"))),
            pa.array([7], type=pa.int32()),
        ],
        field_names=["rt", "i"],
    )
    st_ree16 = pa.StructArray.from_arrays(
        [pa.RunEndEncodedArray.from_arrays(pa.array([1, 2], type=pa.int16()), pa.array([10, 20], type=pa.int64()))],
        fields=[pa.field("a", pa.run_end_encoded(pa.int16(), pa.int64()))],
    )
    fsl_ree16 = pa.FixedSizeListArray.from_arrays(
        pa.RunEndEncodedArray.from_arrays(pa.array([2, 4], type=pa.int16()), pa.array([10, 20], type=pa.int64())),
        2,
    )
    keys = pa.array([0 if i % 2 == 0 else 1 for i in range(n)], type=pa.int8())
    keys_null = pa.array([None if i % 10 == 0 else (0 if i % 2 == 0 else 1) for i in range(n)], type=pa.int8())

    path_33k = tmp_path / "encoded_33k.arrow"
    tbl_33k = pa.table(
        {
            "dict_du_ts": pa.DictionaryArray.from_arrays(keys, du_ts),
            "dict_du_i64": pa.DictionaryArray.from_arrays(keys, du_i64),
            "dict_du_t9": pa.DictionaryArray.from_arrays(keys, du_t9),
            "dict_st_ree16": pa.DictionaryArray.from_arrays(keys, st_ree16),
            "dict_st_ree16_null": pa.DictionaryArray.from_arrays(keys_null, st_ree16),
            "dict_fsl_ree16": pa.DictionaryArray.from_arrays(keys, fsl_ree16),
            "dict_fsl_ree16_null": pa.DictionaryArray.from_arrays(keys_null, fsl_ree16),
        }
    )
    with pa_ipc.new_file(str(path_33k), tbl_33k.schema) as writer:
        writer.write_table(tbl_33k)

    ree_union_path = tmp_path / "ree_union.arrow"
    u_ts_i = pa.UnionArray.from_dense(
        pa.array([0, 1], type=pa.int8()),
        pa.array([0, 0], type=pa.int32()),
        [pa.array([1_710_052_200_000_000], type=pa.timestamp("us", tz="UTC")), pa.array([99], type=pa.int32())],
        field_names=["ts", "i"],
    )
    u_time_i = pa.UnionArray.from_dense(
        pa.array([0, 1], type=pa.int8()),
        pa.array([0, 0], type=pa.int32()),
        [pa.array([43_200_000_000], type=pa.time64("us")), pa.array([5], type=pa.int32())],
        field_names=["t", "i"],
    )
    ree_union_tbl = pa.table(
        {
            "id": pa.array([0, 1], type=pa.int32()),
            "u_ts": u_ts_i,
            "ree_u": pa.RunEndEncodedArray.from_arrays(pa.array([1, 2], type=pa.int32()), u_time_i),
        }
    )
    with pa_ipc.new_file(str(ree_union_path), ree_union_tbl.schema) as writer:
        writer.write_table(ree_union_tbl)

    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        spark.read.format("arrow").load(str(path_33k)).createOrReplaceTempView("v_enc_33k")
        assert (
            spark.sql("SELECT COUNT(*) FROM v_enc_33k WHERE dict_du_ts = TIMESTAMP '2024-01-01 00:00:00 UTC'").first()[
                0
            ]
            == 16_500
        )
        assert (
            spark.sql("SELECT COUNT(nullif(dict_du_ts, TIMESTAMP '2024-01-01 00:00:00 UTC')) FROM v_enc_33k").first()[0]
            == 16_500
        )
        assert (
            spark.sql("SELECT COUNT(greatest(dict_du_ts, TIMESTAMP '2023-01-01 00:00:00 UTC')) FROM v_enc_33k").first()[
                0
            ]
            == n
        )
        assert spark.sql("SELECT COUNT(*) FROM v_enc_33k WHERE dict_du_i64 = 42").first()[0] == 16_500
        assert spark.sql("SELECT COUNT(nullif(dict_du_i64, 42)) FROM v_enc_33k").first()[0] == 16_500
        assert spark.sql("SELECT COUNT(greatest(dict_du_i64, 10)) FROM v_enc_33k").first()[0] == n
        assert spark.sql("SELECT COUNT(*) FROM v_enc_33k WHERE dict_du_t9 = TIME '12:00:00'").first()[0] == 16_500
        assert spark.sql("SELECT COUNT(nullif(dict_du_t9, TIME '12:00:00')) FROM v_enc_33k").first()[0] == 16_500
        assert spark.sql("SELECT COUNT(greatest(dict_du_t9, TIME '11:00:00')) FROM v_enc_33k").first()[0] == n
        assert spark.sql("SELECT COUNT(CAST(dict_st_ree16 AS STRING)) FROM v_enc_33k").first()[0] == n
        assert spark.sql("SELECT COUNT(TRY_CAST(dict_st_ree16 AS STRING)) FROM v_enc_33k").first()[0] == n
        assert spark.sql("SELECT COUNT(CAST(dict_st_ree16_null AS STRING)) FROM v_enc_33k").first()[0] == 29_700
        assert spark.sql("SELECT COUNT(CAST(dict_st_ree16 AS STRUCT<b: BIGINT>)) FROM v_enc_33k").first()[0] == n
        assert (
            spark.sql("SELECT COUNT(CAST(dict_st_ree16_null AS STRUCT<b: BIGINT>)) FROM v_enc_33k").first()[0] == 29_700
        )
        assert spark.sql("SELECT COUNT(CAST(dict_fsl_ree16 AS STRING)) FROM v_enc_33k").first()[0] == n
        assert spark.sql("SELECT COUNT(CAST(dict_fsl_ree16_null AS STRING)) FROM v_enc_33k").first()[0] == 29_700
        assert spark.sql("SELECT COUNT(CAST(dict_fsl_ree16 AS ARRAY<BIGINT>)) FROM v_enc_33k").first()[0] == n
        assert spark.sql("SELECT COUNT(CAST(dict_fsl_ree16_null AS ARRAY<BIGINT>)) FROM v_enc_33k").first()[0] == 29_700

        # Struct wrapping Union formats nested TIMESTAMP in session TZ; REE(Union) survives UNION ALL untouched.
        spark.read.format("arrow").load(str(ree_union_path)).createOrReplaceTempView("v_ree_u")
        assert spark.sql("SELECT id, CAST(struct(u_ts) AS STRING) AS s FROM v_ree_u ORDER BY id").collect() == [
            Row(id=0, s="{{ts=2024-03-09 22:30:00}}"),
            Row(id=1, s="{{i=99}}"),
        ]
        ree_out = tmp_path / "ree_u_out"
        spark.sql("SELECT id, ree_u FROM v_ree_u UNION ALL SELECT id + 2, ree_u FROM v_ree_u").write.format(
            "arrow"
        ).save(str(ree_out))
        out_files = sorted(ree_out.glob("*.arrow"))
        assert out_files
        total_rows = 0
        for out_file in out_files:
            with pa_ipc.open_file(str(out_file)) as reader:
                total_rows += reader.read_all().num_rows
        assert total_rows == 4
    finally:
        spark.conf.set("spark.sql.session.timeZone", orig_tz)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers narrow REE16 inside List/LargeList/ListView/LargeListView/Map/Dict and 33k COALESCE/UNION",
)
def test_encoded_nested_list_map_dict_ree16_and_coalesce_33k(spark, tmp_path):
    orig_tz = spark.conf.get("spark.sql.session.timeZone")

    # 1. Default-batch-size 4,000-row Dictionary(List/LargeList/ListView/LargeListView/Map/Struct-Dict-List(REE16))
    #    where 4,000 * 10 = 40,000 > i16::MAX (32,767).
    n_list = 4_000
    ree16_20 = pa.RunEndEncodedArray.from_arrays(
        pa.array([10, 20], type=pa.int16()),
        pa.array([100, 200], type=pa.int64()),
    )
    list_ree16 = pa.ListArray.from_arrays(pa.array([0, 10, 20], type=pa.int32()), ree16_20)
    large_list_ree16 = pa.LargeListArray.from_arrays(pa.array([0, 10, 20], type=pa.int64()), ree16_20)
    list_view_ree16 = pa.ListViewArray.from_arrays(
        pa.array([0, 10], type=pa.int32()),
        pa.array([10, 10], type=pa.int32()),
        ree16_20,
    )
    large_list_view_ree16 = pa.LargeListViewArray.from_arrays(
        pa.array([0, 10], type=pa.int64()),
        pa.array([10, 10], type=pa.int64()),
        ree16_20,
    )
    map_keys_20 = pa.array(list(range(20)), type=pa.int64())
    map_ree16 = pa.MapArray.from_arrays(pa.array([0, 10, 20], type=pa.int32()), map_keys_20, ree16_20)
    st_list_ree16 = pa.StructArray.from_arrays([list_ree16], names=["xs"])
    st_llist_ree16 = pa.StructArray.from_arrays([large_list_ree16], names=["xs"])
    st_dict_list_ree16 = pa.StructArray.from_arrays(
        [pa.DictionaryArray.from_arrays(pa.array([0, 1], type=pa.int8()), list_ree16)],
        names=["d"],
    )
    keys_4k = pa.array([i % 2 for i in range(n_list)], type=pa.int8())
    keys_4k_null = pa.array([None if i % 10 == 0 else (i % 2) for i in range(n_list)], type=pa.int8())

    path_4k = tmp_path / "encoded_list_map_4k.arrow"
    tbl_4k = pa.table(
        {
            "dl": pa.DictionaryArray.from_arrays(keys_4k, list_ree16),
            "dl_null": pa.DictionaryArray.from_arrays(keys_4k_null, list_ree16),
            "dll": pa.DictionaryArray.from_arrays(keys_4k, large_list_ree16),
            "dlv": pa.DictionaryArray.from_arrays(keys_4k, list_view_ree16),
            "dllv": pa.DictionaryArray.from_arrays(keys_4k, large_list_view_ree16),
            "dmp": pa.DictionaryArray.from_arrays(keys_4k, map_ree16),
            "dmp_null": pa.DictionaryArray.from_arrays(keys_4k_null, map_ree16),
            "dsl": pa.DictionaryArray.from_arrays(keys_4k, st_list_ree16),
            "dsll": pa.DictionaryArray.from_arrays(keys_4k, st_llist_ree16),
            "dsdl": pa.DictionaryArray.from_arrays(keys_4k, st_dict_list_ree16),
        }
    )
    with pa_ipc.new_file(str(path_4k), tbl_4k.schema) as writer:
        writer.write_table(tbl_4k)

    # 2. 33,000-row Dict(Struct<d: Dict(REE16)>) and REE32/Dict(Struct<ts: NTZ/TS, k: REE16>) COALESCE/UNION.
    n_33k = 33_000
    ts_us = 1_704_067_200_000_000  # 2024-01-01 00:00:00
    ree16_2 = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2], type=pa.int16()),
        pa.array([10, 20], type=pa.int64()),
    )
    st_dict_ree16 = pa.StructArray.from_arrays(
        [pa.DictionaryArray.from_arrays(pa.array([0, 1], type=pa.int8()), ree16_2)],
        names=["d"],
    )
    st_ntz = pa.StructArray.from_arrays(
        [pa.array([ts_us, ts_us], type=pa.timestamp("us")), ree16_2],
        names=["ts", "k"],
    )
    st_utc = pa.StructArray.from_arrays(
        [pa.array([ts_us, ts_us], type=pa.timestamp("us", tz="UTC")), ree16_2],
        names=["ts", "k"],
    )
    st_ntz_i32 = pa.StructArray.from_arrays(
        [pa.array([ts_us, ts_us], type=pa.timestamp("us")), pa.array([1, 2], type=pa.int32()), ree16_2],
        names=["ts", "x", "k"],
    )
    st_utc_i64 = pa.StructArray.from_arrays(
        [pa.array([ts_us, ts_us], type=pa.timestamp("us", tz="UTC")), pa.array([1, 2], type=pa.int64()), ree16_2],
        names=["ts", "x", "k"],
    )
    keys_33k = pa.array([i % 2 for i in range(n_33k)], type=pa.int8())
    keys_33k_null = pa.array([None if i % 10 == 0 else (i % 2) for i in range(n_33k)], type=pa.int8())

    path_33k = tmp_path / "encoded_coalesce_33k.arrow"
    tbl_33k = pa.table(
        {
            "dsd": pa.DictionaryArray.from_arrays(keys_33k, st_dict_ree16),
            "ree_ntz": pa.RunEndEncodedArray.from_arrays(pa.array([16_500, n_33k], type=pa.int32()), st_ntz),
            "ree_ts": pa.RunEndEncodedArray.from_arrays(pa.array([16_500, n_33k], type=pa.int32()), st_utc),
            "dict_ntz": pa.DictionaryArray.from_arrays(keys_33k, st_ntz),
            "dict_ntz_null": pa.DictionaryArray.from_arrays(keys_33k_null, st_ntz),
            "dict_ts": pa.DictionaryArray.from_arrays(keys_33k, st_utc),
            "dict_ntz_i32": pa.DictionaryArray.from_arrays(keys_33k, st_ntz_i32),
            "dict_ts_i64": pa.DictionaryArray.from_arrays(keys_33k, st_utc_i64),
        }
    )
    with pa_ipc.new_file(str(path_33k), tbl_33k.schema) as writer:
        writer.write_table(tbl_33k)

    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        spark.read.format("arrow").load(str(path_4k)).createOrReplaceTempView("v_enc_4k")
        assert spark.sql("SELECT COUNT(CAST(dl AS ARRAY<BIGINT>)) FROM v_enc_4k").first()[0] == n_list
        assert spark.sql("SELECT COUNT(CAST(dl AS STRING)) FROM v_enc_4k").first()[0] == n_list
        assert spark.sql("SELECT COUNT(CAST(dl_null AS ARRAY<BIGINT>)) FROM v_enc_4k").first()[0] == 3_600
        assert spark.sql("SELECT COUNT(CAST(dll AS ARRAY<BIGINT>)) FROM v_enc_4k").first()[0] == n_list
        assert spark.sql("SELECT COUNT(CAST(dlv AS ARRAY<BIGINT>)) FROM v_enc_4k").first()[0] == n_list
        assert spark.sql("SELECT COUNT(CAST(dllv AS ARRAY<BIGINT>)) FROM v_enc_4k").first()[0] == n_list
        assert spark.sql("SELECT COUNT(CAST(dmp AS MAP<BIGINT, BIGINT>)) FROM v_enc_4k").first()[0] == n_list
        assert spark.sql("SELECT COUNT(CAST(dmp AS STRING)) FROM v_enc_4k").first()[0] == n_list
        assert spark.sql("SELECT COUNT(CAST(dmp_null AS MAP<BIGINT, BIGINT>)) FROM v_enc_4k").first()[0] == 3_600
        assert spark.sql("SELECT COUNT(CAST(dsl AS STRUCT<xs: ARRAY<BIGINT>>)) FROM v_enc_4k").first()[0] == n_list
        assert spark.sql("SELECT COUNT(CAST(dsl AS STRING)) FROM v_enc_4k").first()[0] == n_list
        assert spark.sql("SELECT COUNT(CAST(dsll AS STRUCT<xs: ARRAY<BIGINT>>)) FROM v_enc_4k").first()[0] == n_list
        assert spark.sql("SELECT COUNT(CAST(dsdl AS STRUCT<d: ARRAY<BIGINT>>)) FROM v_enc_4k").first()[0] == n_list
        assert spark.sql("SELECT COUNT(CAST(dsdl AS STRING)) FROM v_enc_4k").first()[0] == n_list

        spark.read.format("arrow").load(str(path_33k)).createOrReplaceTempView("v_enc_c33k")
        assert spark.sql("SELECT COUNT(CAST(dsd AS STRUCT<d: BIGINT>)) FROM v_enc_c33k").first()[0] == n_33k
        assert spark.sql("SELECT COUNT(CAST(dsd AS STRING)) FROM v_enc_c33k").first()[0] == n_33k
        assert spark.sql("SELECT COUNT(COALESCE(ree_ntz, ree_ts)) FROM v_enc_c33k").first()[0] == n_33k
        assert spark.sql("SELECT COUNT(COALESCE(dict_ntz, dict_ts)) FROM v_enc_c33k").first()[0] == n_33k
        assert spark.sql("SELECT COUNT(COALESCE(dict_ntz_null, dict_ts)) FROM v_enc_c33k").first()[0] == n_33k
        assert spark.sql("SELECT COUNT(COALESCE(dict_ntz_i32, dict_ts_i64)) FROM v_enc_c33k").first()[0] == n_33k
        assert sorted(
            r[0]
            for r in spark.sql(
                "SELECT DISTINCT CAST(COALESCE(dict_ntz_null, dict_ts).ts AS STRING) FROM v_enc_c33k"
            ).collect()
        ) == ["2023-12-31 16:00:00", "2024-01-01 00:00:00"]
        assert (
            spark.sql(
                "SELECT COUNT(*) FROM (SELECT ree_ntz AS s FROM v_enc_c33k UNION ALL SELECT ree_ts AS s FROM v_enc_c33k)"
            ).first()[0]
            == n_33k * 2
        )
    finally:
        spark.conf.set("spark.sql.session.timeZone", orig_tz)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers non-nullable Map keys in timestamp coercion, small-table REE16 CASE/UNION, 33k Union REE16, NULLIF Dict(REE(TIME)), and ListView REE(TIME) COALESCE",
)
def test_encoded_map_key_small_ree_nullif_and_listview_regressions(spark, tmp_path):
    orig_tz = spark.conf.get("spark.sql.session.timeZone")

    ts_w, ts_s = 1_704_067_200_000_000, 1_721_046_896_000_000
    ree16_k2 = pa.RunEndEncodedArray.from_arrays(pa.array([1, 2], type=pa.int16()), pa.array([1, 2], type=pa.int64()))
    ree16_v2 = pa.RunEndEncodedArray.from_arrays(pa.array([1, 2], type=pa.int16()), pa.array([10, 20], type=pa.int64()))
    dk8 = pa.DictionaryArray.from_arrays(pa.array([0, 1], type=pa.int8()), pa.array([1, 2], type=pa.int64()))
    list_ree16_2 = pa.ListArray.from_arrays(pa.array([0, 1, 2], type=pa.int32()), ree16_v2)
    map_val_ree16_2 = pa.MapArray.from_arrays(
        pa.array([0, 1, 2], type=pa.int32()), pa.array([1, 2], type=pa.int64()), ree16_v2
    )
    st_list_ree16_2 = pa.StructArray.from_arrays([list_ree16_2], names=["xs"])
    st_ts_list_2 = pa.StructArray.from_arrays(
        [pa.array([ts_w, ts_s], type=pa.timestamp("us", tz="UTC")), list_ree16_2],
        names=["ts", "xs"],
    )
    map_reek_i64_2 = pa.MapArray.from_arrays(
        pa.array([0, 1, 2], type=pa.int32()), ree16_k2, pa.array([10, 20], type=pa.int64())
    )
    st_ntz_mpk = pa.StructArray.from_arrays(
        [pa.array([ts_w, ts_s], type=pa.timestamp("us")), pa.array([1, 2], type=pa.int32()), map_reek_i64_2],
        names=["ts", "x", "m"],
    )
    st_ts_mpk = pa.StructArray.from_arrays(
        [pa.array([ts_w, ts_s], type=pa.timestamp("us", tz="UTC")), pa.array([1, 2], type=pa.int64()), map_reek_i64_2],
        names=["ts", "x", "m"],
    )
    ree16_t2 = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2], type=pa.int16()),
        pa.array([45_296_123_000, 45_296_456_000], type=pa.time64("us")),
    )
    ree32_t2 = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2], type=pa.int32()),
        pa.array([45_296_123_000, 45_296_456_000], type=pa.time64("us")),
    )
    lv_ree_t = pa.ListViewArray.from_arrays(
        pa.array([0, 1], type=pa.int32()), pa.array([1, 1], type=pa.int32()), ree16_t2
    )
    llv_ree_t = pa.LargeListViewArray.from_arrays(
        pa.array([0, 1], type=pa.int64()), pa.array([1, 1], type=pa.int64()), ree16_t2
    )
    dict_ree16_t3 = pa.DictionaryArray.from_arrays(pa.array([0, 1], type=pa.int8()), ree16_t2)
    dict_ree32_t3 = pa.DictionaryArray.from_arrays(pa.array([0, 1], type=pa.int8()), ree32_t2)

    p_small = tmp_path / "enc_regressions_small.arrow"
    t_small_cols = {
        "flag": pa.array([True, False], type=pa.bool_()),
        "m_reek_ntz": pa.MapArray.from_arrays(
            pa.array([0, 1, 2], type=pa.int32()), ree16_k2, pa.array([ts_w, ts_s], type=pa.timestamp("us"))
        ),
        "m_reek_ts": pa.MapArray.from_arrays(
            pa.array([0, 1, 2], type=pa.int32()), ree16_k2, pa.array([ts_w, ts_s], type=pa.timestamp("us", tz="UTC"))
        ),
        "m_dk8_ntz": pa.MapArray.from_arrays(
            pa.array([0, 1, 2], type=pa.int32()), dk8, pa.array([ts_w, ts_s], type=pa.timestamp("us"))
        ),
        "m_plain_ts": pa.MapArray.from_arrays(
            pa.array([0, 1, 2], type=pa.int32()),
            pa.array([1, 2], type=pa.int64()),
            pa.array([ts_w, ts_s], type=pa.timestamp("us", tz="UTC")),
        ),
        "st_ntz_mpk": st_ntz_mpk,
        "st_ts_mpk": st_ts_mpk,
        "d_map": pa.DictionaryArray.from_arrays(pa.array([0, 1], type=pa.int8()), map_val_ree16_2),
        "d_st_list": pa.DictionaryArray.from_arrays(pa.array([0, 1], type=pa.int8()), st_list_ree16_2),
        "ree_map": pa.RunEndEncodedArray.from_arrays(pa.array([1, 2], type=pa.int32()), map_val_ree16_2),
        "ree_st_list": pa.RunEndEncodedArray.from_arrays(pa.array([1, 2], type=pa.int32()), st_list_ree16_2),
        "ree_st_tz": pa.RunEndEncodedArray.from_arrays(pa.array([1, 2], type=pa.int32()), st_ts_list_2),
        "dict_st_tz": pa.DictionaryArray.from_arrays(pa.array([0, 1], type=pa.int8()), st_ts_list_2),
        "dict_ree16_t3": dict_ree16_t3,
        "dict_ree32_t3": dict_ree32_t3,
        "lv1": lv_ree_t,
        "lv2": lv_ree_t,
        "llv1": llv_ree_t,
        "llv2": llv_ree_t,
    }
    small_fields = [
        pa.field(name, arr.type, metadata={b"SPARK::time::precision": b"3"})
        if name in ("dict_ree16_t3", "dict_ree32_t3")
        else pa.field(name, arr.type)
        for name, arr in t_small_cols.items()
    ]
    tbl_small = pa.Table.from_arrays(list(t_small_cols.values()), schema=pa.schema(small_fields))
    with pa_ipc.new_file(str(p_small), tbl_small.schema) as writer:
        writer.write_table(tbl_small)

    # 200-row small-span Dict/REE(Map/Struct-List) + 33k-row REE32(Struct<ts, Union(..., REE16)>).
    n_200 = 200
    ree16_10 = pa.RunEndEncodedArray.from_arrays(
        pa.array([5, 10], type=pa.int16()), pa.array([10, 20], type=pa.int64())
    )
    map5_ree16 = pa.MapArray.from_arrays(
        pa.array([0, 5, 10], type=pa.int32()), pa.array(list(range(10)), type=pa.int32()), ree16_10
    )
    keys_200 = pa.array([i % 2 for i in range(n_200)], type=pa.int8())
    p_200 = tmp_path / "enc_regressions_200.arrow"
    tbl_200 = pa.table(
        {
            "flag": pa.array([i % 2 == 0 for i in range(n_200)], type=pa.bool_()),
            "d_map5": pa.DictionaryArray.from_arrays(keys_200, map5_ree16),
        }
    )
    with pa_ipc.new_file(str(p_200), tbl_200.schema) as writer:
        writer.write_table(tbl_200)

    n_7k = 7_000
    p_7k = tmp_path / "enc_regressions_7k.arrow"
    tbl_7k = pa.table(
        {"d_map5": pa.DictionaryArray.from_arrays(pa.array([i % 2 for i in range(n_7k)], type=pa.int8()), map5_ree16)}
    )
    with pa_ipc.new_file(str(p_7k), tbl_7k.schema) as writer:
        writer.write_table(tbl_7k)

    n_33k = 33_000
    du_ree16 = pa.UnionArray.from_dense(
        pa.array([0, 1], type=pa.int8()),
        pa.array([0, 0], type=pa.int32()),
        [ree16_v2, pa.array(["a", "b"], type=pa.utf8())],
        field_names=["n", "s"],
    )
    su_ree16 = pa.UnionArray.from_sparse(
        pa.array([0, 1], type=pa.int8()),
        [ree16_v2, pa.array(["a", "b"], type=pa.utf8())],
        field_names=["n", "s"],
    )
    st_ntz_du = pa.StructArray.from_arrays(
        [pa.array([ts_w, ts_s], type=pa.timestamp("us")), du_ree16], names=["ts", "u"]
    )
    st_ts_du = pa.StructArray.from_arrays(
        [pa.array([ts_w, ts_s], type=pa.timestamp("us", tz="UTC")), du_ree16], names=["ts", "u"]
    )
    st_ntz_su = pa.StructArray.from_arrays(
        [pa.array([ts_w, ts_s], type=pa.timestamp("us")), su_ree16], names=["ts", "u"]
    )
    st_ts_su = pa.StructArray.from_arrays(
        [pa.array([ts_w, ts_s], type=pa.timestamp("us", tz="UTC")), su_ree16], names=["ts", "u"]
    )
    p_33k_u = tmp_path / "enc_regressions_33k_union.arrow"
    tbl_33k_u = pa.table(
        {
            "ree_ntz_du": pa.RunEndEncodedArray.from_arrays(pa.array([16_500, n_33k], type=pa.int32()), st_ntz_du),
            "ree_ts_du": pa.RunEndEncodedArray.from_arrays(pa.array([16_500, n_33k], type=pa.int32()), st_ts_du),
            "ree_ntz_su": pa.RunEndEncodedArray.from_arrays(pa.array([16_500, n_33k], type=pa.int32()), st_ntz_su),
            "ree_ts_su": pa.RunEndEncodedArray.from_arrays(pa.array([16_500, n_33k], type=pa.int32()), st_ts_su),
        }
    )
    with pa_ipc.new_file(str(p_33k_u), tbl_33k_u.schema) as writer:
        writer.write_table(tbl_33k_u)

    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        spark.read.format("arrow").load(str(p_small)).createOrReplaceTempView("v_reg_s")
        spark.read.format("arrow").load(str(p_200)).createOrReplaceTempView("v_reg_200")
        spark.read.format("arrow").load(str(p_7k)).createOrReplaceTempView("v_reg_7k")
        spark.read.format("arrow").load(str(p_33k_u)).createOrReplaceTempView("v_reg_33k_u")

        # 1. Non-nullable Map keys preserved across COALESCE, UNION ALL, CASE, IF, and struct fallback.
        for q, expected in [
            ("SELECT COUNT(c[1]), COUNT(c[2]) FROM (SELECT COALESCE(m_reek_ntz, m_reek_ts) c FROM v_reg_s)", (1, 1)),
            (
                "SELECT COUNT(m[1]), COUNT(m[2]) FROM (SELECT m_reek_ntz m FROM v_reg_s UNION ALL SELECT m_reek_ts m FROM v_reg_s)",
                (2, 2),
            ),
            (
                "SELECT COUNT(c[1]), COUNT(c[2]) FROM (SELECT CASE WHEN flag THEN m_reek_ntz ELSE m_reek_ts END c FROM v_reg_s)",
                (1, 1),
            ),
            ("SELECT COUNT(c[1]), COUNT(c[2]) FROM (SELECT IF(flag, m_dk8_ntz, m_plain_ts) c FROM v_reg_s)", (1, 1)),
            ("SELECT COUNT(c[1]), COUNT(c[2]) FROM (SELECT COALESCE(m_dk8_ntz, m_plain_ts) c FROM v_reg_s)", (1, 1)),
            (
                "SELECT COUNT(c.m[1]), COUNT(c.m[2]) FROM (SELECT COALESCE(st_ntz_mpk, st_ts_mpk) c FROM v_reg_s)",
                (1, 1),
            ),
        ]:
            assert tuple(spark.sql(q).first()) == expected

        # 2. Small-table & 200-row CASE/IF/UNION ALL with NULL on Dict/REE(Map/Struct-List(REE16)),
        #    plus 7k-row overflow Map5 CAST and 33k-row Union(REE16) COALESCE.
        for q, expected in [
            (
                "SELECT COUNT(c), SUM(c[2]) FROM (SELECT CASE WHEN flag THEN NULL ELSE d_map END c FROM v_reg_s)",
                (1, 20),
            ),
            (
                "SELECT COUNT(c), SUM(c.xs[0]) FROM (SELECT CASE WHEN flag THEN NULL ELSE d_st_list END c FROM v_reg_s)",
                (1, 20),
            ),
            (
                "SELECT COUNT(c), SUM(c[2]) FROM (SELECT CASE WHEN flag THEN NULL ELSE ree_map END c FROM v_reg_s)",
                (1, 20),
            ),
            (
                "SELECT COUNT(c), SUM(c.xs[0]) FROM (SELECT CASE WHEN flag THEN NULL ELSE ree_st_list END c FROM v_reg_s)",
                (1, 20),
            ),
            ("SELECT COUNT(CASE WHEN false THEN NULL ELSE ree_st_tz END) FROM v_reg_s", (2,)),
            ("SELECT COUNT(CASE WHEN false THEN NULL ELSE dict_st_tz END) FROM v_reg_s", (2,)),
            ("SELECT COUNT(c) FROM (SELECT NULL AS c UNION ALL SELECT dict_st_tz AS c FROM v_reg_s)", (2,)),
            (
                "SELECT COUNT(c), SUM(c[5]) FROM (SELECT CASE WHEN flag THEN NULL ELSE d_map5 END c FROM v_reg_200)",
                (100, 2000),
            ),
            ("SELECT COUNT(CAST(d_map5 AS MAP<INT, BIGINT>)) FROM v_reg_7k", (n_7k,)),
            ("SELECT COUNT(COALESCE(ree_ntz_du, ree_ts_du)) FROM v_reg_33k_u", (n_33k,)),
            ("SELECT COUNT(COALESCE(ree_ntz_su, ree_ts_su)) FROM v_reg_33k_u", (n_33k,)),
        ]:
            assert tuple(spark.sql(q).first()) == expected

        # 3. NULLIF on Dictionary(_, RunEndEncoded(_, Time64)) preserves time(3) precision.
        for q, expected in [
            (
                "SELECT COUNT(NULLIF(dict_ree16_t3, TIME '12:34:56.123000')), MIN(typeof(NULLIF(dict_ree16_t3, TIME '12:34:56.123000'))) FROM v_reg_s",
                (1, "time(3)"),
            ),
            (
                "SELECT COUNT(NULLIF(dict_ree16_t3, NULL)), MIN(typeof(NULLIF(dict_ree16_t3, NULL))) FROM v_reg_s",
                (2, "time(3)"),
            ),
            (
                "SELECT COUNT(NULLIF(dict_ree32_t3, TIME '12:34:56.123000')), MIN(typeof(NULLIF(dict_ree32_t3, TIME '12:34:56.123000'))) FROM v_reg_s",
                (1, "time(3)"),
            ),
            (
                "SELECT COUNT(NULLIF(dict_ree32_t3, NULL)), MIN(typeof(NULLIF(dict_ree32_t3, NULL))) FROM v_reg_s",
                (2, "time(3)"),
            ),
        ]:
            assert tuple(spark.sql(q).first()) == expected

        # 4. COALESCE on ListView / LargeListView holding REE16(Time64).
        for q in [
            "SELECT COUNT(COALESCE(lv1, lv2)) FROM v_reg_s",
            "SELECT COUNT(COALESCE(NULL, lv1)) FROM v_reg_s",
            "SELECT COUNT(COALESCE(llv1, llv2)) FROM v_reg_s",
            "SELECT COUNT(COALESCE(NULL, llv1)) FROM v_reg_s",
        ]:
            assert spark.sql(q).first()[0] == 2
    finally:
        spark.conf.set("spark.sql.session.timeZone", orig_tz)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers duplicate-field struct REE16 take safety, sparse/unreferenced REE16 re-wrapping, masked NULL inner spans, REE16(Dict) single-layer unpack, Null->REE16 fallible overflow, and NULL UNION ALL encoded columns",
)
def test_encoded_narrow_ree16_struct_span_and_union_null_regressions(spark, tmp_path):
    orig_tz = spark.conf.get("spark.sql.session.timeZone")

    # 1. 500-row & 4,000-row duplicate-field structs ["x", "x"] / ["a", "a"] (List & Map + NULL keys).
    list_1 = pa.ListArray.from_arrays(pa.array([0, 1, 2], type=pa.int32()), pa.array([1, 2], type=pa.int64()))
    ree16_100 = pa.RunEndEncodedArray.from_arrays(
        pa.array([100, 200], type=pa.int16()), pa.array([10, 20], type=pa.int64())
    )
    list_100 = pa.ListArray.from_arrays(pa.array([0, 100, 200], type=pa.int32()), ree16_100)
    map_1 = pa.MapArray.from_arrays(
        pa.array([0, 1, 2], type=pa.int32()), pa.array([1, 2], type=pa.int32()), pa.array([1, 2], type=pa.int64())
    )
    map_100 = pa.MapArray.from_arrays(
        pa.array([0, 100, 200], type=pa.int32()), pa.array(list(range(200)), type=pa.int32()), ree16_100
    )
    ree16_20 = pa.RunEndEncodedArray.from_arrays(
        pa.array([10, 20], type=pa.int16()), pa.array([10, 20], type=pa.int64())
    )
    list_10 = pa.ListArray.from_arrays(pa.array([0, 10, 20], type=pa.int32()), ree16_20)
    dup_st_list_100 = pa.StructArray.from_arrays([list_1, list_100], names=["x", "x"])
    dup_st_map_100 = pa.StructArray.from_arrays([map_1, map_100], names=["a", "a"])
    dup_st_list_10 = pa.StructArray.from_arrays([list_1, list_10], names=["x", "x"])

    p_dup_500 = tmp_path / "dup_500.arrow"
    tbl_dup_500 = pa.table(
        {
            "dict_dup": pa.DictionaryArray.from_arrays(
                pa.array([i % 2 for i in range(500)], type=pa.int8()), dup_st_list_100
            ),
            "dict_dup_nulls": pa.DictionaryArray.from_arrays(
                pa.array([None if i % 2 == 0 else 1 for i in range(500)], type=pa.int8()), dup_st_list_100
            ),
            "dict_dup_map": pa.DictionaryArray.from_arrays(
                pa.array([i % 2 for i in range(500)], type=pa.int8()), dup_st_map_100
            ),
        }
    )
    with pa_ipc.new_file(str(p_dup_500), tbl_dup_500.schema) as writer:
        writer.write_table(tbl_dup_500)

    p_dup_4k = tmp_path / "dup_4k.arrow"
    tbl_dup_4k = pa.table(
        {
            "dict_dup_4k": pa.DictionaryArray.from_arrays(
                pa.array([i % 2 for i in range(4_000)], type=pa.int8()), dup_st_list_10
            )
        }
    )
    with pa_ipc.new_file(str(p_dup_4k), tbl_dup_4k.schema) as writer:
        writer.write_table(tbl_dup_4k)

    # 2. 140-row unreferenced big-span dict, 210-row skewed WHERE id >= 10, 7k sparse dict/ree32 vs plain.
    ree16_502 = pa.RunEndEncodedArray.from_arrays(
        pa.array([500, 501, 502], type=pa.int16()), pa.array([1, 2, 3], type=pa.int64())
    )
    map_big_small = pa.MapArray.from_arrays(
        pa.array([0, 500, 501, 502], type=pa.int32()),
        pa.array([*range(500), 1, 2], type=pa.int32()),
        ree16_502,
    )
    p_140 = tmp_path / "unused_big_140.arrow"
    tbl_140 = pa.table(
        {
            "flag": pa.array([i % 2 == 0 for i in range(140)], type=pa.bool_()),
            "d_map_unused_big": pa.DictionaryArray.from_arrays(
                pa.array([1 + (i % 2) for i in range(140)], type=pa.int8()), map_big_small
            ),
        }
    )
    with pa_ipc.new_file(str(p_140), tbl_140.schema) as writer:
        writer.write_table(tbl_140)

    p_skew = tmp_path / "skew_210.arrow"
    tbl_skew = pa.table(
        {
            "id": pa.array(list(range(210)), type=pa.int32()),
            "flag": pa.array([i % 2 == 0 for i in range(210)], type=pa.bool_()),
            "d_map_skew": pa.DictionaryArray.from_arrays(
                pa.array([0 if i < 10 else 1 + (i % 2) for i in range(210)], type=pa.int8()), map_big_small
            ),
        }
    )
    with pa_ipc.new_file(str(p_skew), tbl_skew.schema) as writer:
        writer.write_table(tbl_skew)

    n_7k = 7_000
    ree16_10 = pa.RunEndEncodedArray.from_arrays(
        pa.array([5, 10], type=pa.int16()), pa.array([10, 20], type=pa.int64())
    )
    list_sparse_vals = pa.ListArray.from_arrays(pa.array([0, 10, 10], type=pa.int32()), ree16_10)
    st_sparse_dict_vals = pa.StructArray.from_arrays(
        [pa.array([1, 2], type=pa.int32()), list_sparse_vals], names=["a", "b"]
    )
    plain_offsets = [0] + [10] * n_7k
    plain_list = pa.ListArray.from_arrays(pa.array(plain_offsets, type=pa.int32()), ree16_10)
    plain_st_aligned = pa.StructArray.from_arrays([pa.array([1] * n_7k, type=pa.int64()), plain_list], names=["a", "b"])
    plain_st_reord = pa.StructArray.from_arrays([plain_list, pa.array([1] * n_7k, type=pa.int64())], names=["b", "a"])
    p_sparse = tmp_path / "sparse_7k.arrow"
    tbl_sparse = pa.table(
        {
            "flag": pa.array([i % 2 == 0 for i in range(n_7k)], type=pa.bool_()),
            "dict_st_sparse": pa.DictionaryArray.from_arrays(
                pa.array([0 if i < 5 else 1 for i in range(n_7k)], type=pa.int8()), st_sparse_dict_vals
            ),
            "ree32_st_sparse": pa.RunEndEncodedArray.from_arrays(
                pa.array([5, n_7k], type=pa.int32()), st_sparse_dict_vals
            ),
            "plain_st_aligned": plain_st_aligned,
            "plain_st_reord": plain_st_reord,
        }
    )
    with pa_ipc.new_file(str(p_sparse), tbl_sparse.schema) as writer:
        writer.write_table(tbl_sparse)

    # 3. 8,000-row List(List(REE16)) / List(ListView(REE16)) / List(Map(Int32, REE16)) with masked NULL inner slot.
    n_8k = 8_000
    ts_w, ts_s = 1_704_067_200_000_000, 1_721_046_896_000_000
    inner_null_list = pa.ListArray.from_arrays(
        pa.array([0, 5, 6], type=pa.int32()),
        pa.RunEndEncodedArray.from_arrays(pa.array([5, 6], type=pa.int16()), pa.array([10, 20], type=pa.int64())),
        mask=pa.array([True, False], type=pa.bool_()),
    )
    inner_null_lv = pa.ListViewArray.from_arrays(
        pa.array([0, 5], type=pa.int32()),
        pa.array([5, 1], type=pa.int32()),
        pa.RunEndEncodedArray.from_arrays(pa.array([5, 6], type=pa.int16()), pa.array([10, 20], type=pa.int64())),
        mask=pa.array([True, False], type=pa.bool_()),
    )
    inner_null_map = pa.MapArray.from_arrays(
        pa.array([0, 5, 6], type=pa.int32()),
        pa.array(list(range(6)), type=pa.int32()),
        pa.RunEndEncodedArray.from_arrays(pa.array([5, 6], type=pa.int16()), pa.array([10, 20], type=pa.int64())),
        mask=pa.array([True, False], type=pa.bool_()),
    )
    outer_ll = pa.ListArray.from_arrays(pa.array([0, 1, 2], type=pa.int32()), inner_null_list)
    outer_llv = pa.ListArray.from_arrays(pa.array([0, 1, 2], type=pa.int32()), inner_null_lv)
    outer_lm = pa.ListArray.from_arrays(pa.array([0, 1, 2], type=pa.int32()), inner_null_map)
    keys_8k = pa.array([i % 2 for i in range(n_8k)], type=pa.int8())
    p_8k_masked = tmp_path / "masked_inner_8k.arrow"
    tbl_8k_masked = pa.table(
        {
            "d_ll_ntz": pa.DictionaryArray.from_arrays(
                keys_8k,
                pa.StructArray.from_arrays(
                    [pa.array([ts_w, ts_s], type=pa.timestamp("us")), outer_ll], names=["ts", "v"]
                ),
            ),
            "d_ll_ts": pa.DictionaryArray.from_arrays(
                keys_8k,
                pa.StructArray.from_arrays(
                    [pa.array([ts_w, ts_s], type=pa.timestamp("us", tz="UTC")), outer_ll], names=["ts", "v"]
                ),
            ),
            "d_llv_ntz": pa.DictionaryArray.from_arrays(
                keys_8k,
                pa.StructArray.from_arrays(
                    [pa.array([ts_w, ts_s], type=pa.timestamp("us")), outer_llv], names=["ts", "v"]
                ),
            ),
            "d_llv_ts": pa.DictionaryArray.from_arrays(
                keys_8k,
                pa.StructArray.from_arrays(
                    [pa.array([ts_w, ts_s], type=pa.timestamp("us", tz="UTC")), outer_llv], names=["ts", "v"]
                ),
            ),
            "d_lm_ntz": pa.DictionaryArray.from_arrays(
                keys_8k,
                pa.StructArray.from_arrays(
                    [pa.array([ts_w, ts_s], type=pa.timestamp("us")), outer_lm], names=["ts", "v"]
                ),
            ),
            "d_lm_ts": pa.DictionaryArray.from_arrays(
                keys_8k,
                pa.StructArray.from_arrays(
                    [pa.array([ts_w, ts_s], type=pa.timestamp("us", tz="UTC")), outer_lm], names=["ts", "v"]
                ),
            ),
        }
    )
    with pa_ipc.new_file(str(p_8k_masked), tbl_8k_masked.schema) as writer:
        writer.write_table(tbl_8k_masked)

    # 4. NULL UNION ALL encoded (ree16, d_list, d_st + 40k NULL batch), Dict/REE32(Struct<List<REE16(Dict)>>) k=5/50,
    #    and 7k x 10 Dict(Struct<List<REE16(Null)>>) overflow error (zero worker panic).
    p_union_null = tmp_path / "union_null_encoded.arrow"
    tbl_union_null = pa.table(
        {
            "ree16_i64": pa.RunEndEncodedArray.from_arrays(
                pa.array([2, 4], type=pa.int16()), pa.array([10, 20], type=pa.int64())
            ),
            "d_list": pa.DictionaryArray.from_arrays(
                pa.array([0, 1, 0, 1], type=pa.int8()),
                pa.ListArray.from_arrays(pa.array([0, 2, 3], type=pa.int32()), pa.array([3, 1, 2], type=pa.int64())),
            ),
            "d_st": pa.DictionaryArray.from_arrays(
                pa.array([0, 1, 0, 1], type=pa.int8()),
                pa.StructArray.from_arrays([pa.array([10, 20], type=pa.int64())], names=["k"]),
            ),
        }
    )
    with pa_ipc.new_file(str(p_union_null), tbl_union_null.schema) as writer:
        writer.write_table(tbl_union_null)

    p_null_40k = tmp_path / "null_40k.arrow"
    tbl_null_40k = pa.table({"c": pa.array([None] * 40_000, type=pa.null())})
    with pa_ipc.new_file(str(p_null_40k), tbl_null_40k.schema) as writer:
        writer.write_table(tbl_null_40k)

    p_concat_null_40k = tmp_path / "concat_null_40k.arrow"
    tbl_concat_null_40k = pa.table(
        {
            "list_null": pa.ListArray.from_arrays(
                pa.array([0, 40_000], type=pa.int32()),
                pa.array([None] * 40_000, type=pa.null()),
            ),
            "list_ree16": pa.ListArray.from_arrays(
                pa.array([0, 1], type=pa.int32()),
                pa.RunEndEncodedArray.from_arrays(pa.array([1], type=pa.int16()), pa.array([10], type=pa.int64())),
            ),
        }
    )
    with pa_ipc.new_file(str(p_concat_null_40k), tbl_concat_null_40k.schema) as writer:
        writer.write_table(tbl_concat_null_40k)

    ree16_dict_10 = pa.RunEndEncodedArray.from_arrays(
        pa.array([5, 10], type=pa.int16()),
        pa.DictionaryArray.from_arrays(pa.array([0, 1], type=pa.int8()), pa.array([100, 200], type=pa.int64())),
    )
    list_rd_vals = pa.ListArray.from_arrays(pa.array([0, 10, 10], type=pa.int32()), ree16_dict_10)
    st_rd_vals = pa.StructArray.from_arrays([pa.array([1, 2], type=pa.int32()), list_rd_vals], names=["a", "b"])
    plain_rd_list = pa.ListArray.from_arrays(pa.array([0] + [10] * n_7k, type=pa.int32()), ree16_dict_10)
    plain_rd_reord = pa.StructArray.from_arrays(
        [plain_rd_list, pa.array([1] * n_7k, type=pa.int64())], names=["b", "a"]
    )
    ree16_null_10 = pa.RunEndEncodedArray.from_arrays(pa.array([10], type=pa.int16()), pa.array([None], type=pa.null()))
    st_null_vals = pa.StructArray.from_arrays(
        [pa.array([1], type=pa.int32()), pa.ListArray.from_arrays(pa.array([0, 10], type=pa.int32()), ree16_null_10)],
        names=["a", "b"],
    )
    plain_null_reord = pa.StructArray.from_arrays(
        [
            pa.ListArray.from_arrays(pa.array([0] + [10] * n_7k, type=pa.int32()), ree16_null_10),
            pa.array([1] * n_7k, type=pa.int64()),
        ],
        names=["b", "a"],
    )
    st_list_null_vals = pa.StructArray.from_arrays(
        [
            pa.array([1], type=pa.int32()),
            pa.ListArray.from_arrays(pa.array([0, 10], type=pa.int32()), pa.array([None] * 10, type=pa.null())),
        ],
        names=["a", "b"],
    )
    st_r_ree16_10 = pa.StructArray.from_arrays([ree16_10], names=["r"])
    plain_st_ree16_reord = pa.StructArray.from_arrays(
        [
            pa.ListArray.from_arrays(pa.array([0] + [10] * n_7k, type=pa.int32()), st_r_ree16_10),
            pa.array([1] * n_7k, type=pa.int64()),
        ],
        names=["b", "a"],
    )
    fsl_ree16_1 = pa.FixedSizeListArray.from_arrays(ree16_10, 10)
    plain_fsl_ree16_reord = pa.StructArray.from_arrays(
        [
            pa.ListArray.from_arrays(pa.array([0] + [1] * n_7k, type=pa.int32()), fsl_ree16_1),
            pa.array([1] * n_7k, type=pa.int64()),
        ],
        names=["b", "a"],
    )
    ree16_1 = pa.RunEndEncodedArray.from_arrays(pa.array([1], type=pa.int16()), pa.array([42], type=pa.int64()))
    du_ree16_1 = pa.UnionArray.from_dense(
        pa.array([0], type=pa.int8()),
        pa.array([0], type=pa.int32()),
        [ree16_1, pa.array([], type=pa.int64())],
        field_names=["r", "i"],
    )
    su_ree16_1 = pa.UnionArray.from_sparse(
        pa.array([0], type=pa.int8()), [pa.array([7], type=pa.int64()), ree16_1], field_names=["i", "r"]
    )
    su_fsl_1 = pa.UnionArray.from_sparse(
        pa.array([0], type=pa.int8()), [pa.array([7], type=pa.int64()), fsl_ree16_1], field_names=["i", "f"]
    )
    ree16_su_fsl_1 = pa.RunEndEncodedArray.from_arrays(pa.array([1], type=pa.int16()), su_fsl_1)
    ree32_su_fsl_1 = pa.RunEndEncodedArray.from_arrays(pa.array([1], type=pa.int32()), su_fsl_1)
    d_val = datetime.date(2024, 3, 10)
    ts_val = datetime.datetime(2024, 7, 15, 19, 34, 56, tzinfo=datetime.timezone.utc)
    st_date_null_1 = pa.StructArray.from_arrays(
        [
            pa.array([d_val], type=pa.date32()),
            pa.ListArray.from_arrays(pa.array([0, 10], type=pa.int32()), pa.array([None] * 10, type=pa.null())),
        ],
        names=["d", "b"],
    )
    list_null_7k = pa.ListArray.from_arrays(
        pa.array([i * 10 for i in range(n_7k + 1)], type=pa.int32()), pa.array([None] * (n_7k * 10), type=pa.null())
    )
    ts_la_7k = pa.array([ts_val] * n_7k, type=pa.timestamp("us", tz="America/Los_Angeles"))
    list_fsl_7k = pa.ListArray.from_arrays(pa.array([0] + [1] * n_7k, type=pa.int32()), fsl_ree16_1)
    list_du_7k = pa.ListArray.from_arrays(pa.array([0] + [1] * n_7k, type=pa.int32()), du_ree16_1)
    list_su_7k = pa.ListArray.from_arrays(pa.array([0] + [1] * n_7k, type=pa.int32()), su_ree16_1)
    list_ree_su_fsl_7k = pa.ListArray.from_arrays(pa.array([0] + [1] * n_7k, type=pa.int32()), ree16_su_fsl_1)
    p_ree_dict = tmp_path / "ree16_dict_and_null.arrow"
    tbl_ree_dict = pa.table(
        {
            "flag": pa.array([i % 2 == 0 for i in range(n_7k)], type=pa.bool_()),
            "dict_rd_5": pa.DictionaryArray.from_arrays(
                pa.array([0 if i < 5 else 1 for i in range(n_7k)], type=pa.int8()), st_rd_vals
            ),
            "ree32_rd_5": pa.RunEndEncodedArray.from_arrays(pa.array([5, n_7k], type=pa.int32()), st_rd_vals),
            "dict_rd_50": pa.DictionaryArray.from_arrays(
                pa.array([0 if i < 50 else 1 for i in range(n_7k)], type=pa.int8()), st_rd_vals
            ),
            "ree32_rd_50": pa.RunEndEncodedArray.from_arrays(pa.array([50, n_7k], type=pa.int32()), st_rd_vals),
            "plain_rd_reord": plain_rd_reord,
            "dict_null_overflow": pa.DictionaryArray.from_arrays(pa.array([0] * n_7k, type=pa.int8()), st_null_vals),
            "plain_null_reord": plain_null_reord,
            "dict_list_null_7k": pa.DictionaryArray.from_arrays(
                pa.array([0] * n_7k, type=pa.int8()), st_list_null_vals
            ),
            "plain_st_ree16_reord": plain_st_ree16_reord,
            "plain_fsl_ree16_reord": plain_fsl_ree16_reord,
            "plain_list_null_7k": list_null_7k,
            "plain_list_fsl_7k": list_fsl_7k,
            "dict_date_null_7k": pa.DictionaryArray.from_arrays(pa.array([0] * n_7k, type=pa.int8()), st_date_null_1),
            "plain_date_null_7k": pa.StructArray.from_arrays(
                [pa.array([d_val] * n_7k, type=pa.date32()), list_null_7k], names=["d", "b"]
            ),
            "ts_fsl_reord": pa.StructArray.from_arrays([list_fsl_7k, ts_la_7k], names=["b", "d"]),
            "ts_du_reord": pa.StructArray.from_arrays([list_du_7k, ts_la_7k], names=["b", "d"]),
            "ts_su_reord": pa.StructArray.from_arrays([list_su_7k, ts_la_7k], names=["b", "d"]),
            "ts_ree_su_fsl_reord": pa.StructArray.from_arrays([list_ree_su_fsl_7k, ts_la_7k], names=["b", "d"]),
        }
    )
    with pa_ipc.new_file(str(p_ree_dict), tbl_ree_dict.schema) as writer:
        writer.write_table(tbl_ree_dict)

    n_500, n_50 = 500, 50
    p_ree_u_by_size = {}
    for n_rows in (n_7k, n_500, n_50):
        p_ree_u = tmp_path / f"ree_u_fsl_{n_rows}.arrow"
        tbl_ree_u = pa.table(
            {
                f"plain_list_null_{n_rows}": pa.StructArray.from_arrays(
                    [
                        pa.array([1] * n_rows, type=pa.int32()),
                        pa.ListArray.from_arrays(
                            pa.array([i * 10 for i in range(n_rows + 1)], type=pa.int32()),
                            pa.array([None] * (n_rows * 10), type=pa.null()),
                        ),
                    ],
                    names=["a", "b"],
                ),
                f"plain_ree_u_fsl_reord_{n_rows}": pa.StructArray.from_arrays(
                    [
                        pa.ListArray.from_arrays(pa.array([0] + [1] * n_rows, type=pa.int32()), ree16_su_fsl_1),
                        pa.array([2] * n_rows, type=pa.int64()),
                    ],
                    names=["b", "a"],
                ),
                f"plain_ree_u_fsl_aligned_{n_rows}": pa.StructArray.from_arrays(
                    [
                        pa.array([2] * n_rows, type=pa.int64()),
                        pa.ListArray.from_arrays(pa.array([0] + [1] * n_rows, type=pa.int32()), ree16_su_fsl_1),
                    ],
                    names=["a", "b"],
                ),
                f"plain_ree32_fsl_reord_{n_rows}": pa.StructArray.from_arrays(
                    [
                        pa.ListArray.from_arrays(pa.array([0] + [1] * n_rows, type=pa.int32()), ree32_su_fsl_1),
                        pa.array([2] * n_rows, type=pa.int64()),
                    ],
                    names=["b", "a"],
                ),
            }
        )
        with pa_ipc.new_file(str(p_ree_u), tbl_ree_u.schema) as writer:
            writer.write_table(tbl_ree_u)
        p_ree_u_by_size[n_rows] = p_ree_u

    n_10 = 10
    p_small_null_ree = tmp_path / "small_null_ree_10.arrow"
    tbl_small_null_ree = pa.table(
        {
            "flag": pa.array([i % 2 == 0 for i in range(n_10)], type=pa.bool_()),
            "dict_list_null_10": pa.DictionaryArray.from_arrays(
                pa.array([0] * n_10, type=pa.int8()), st_list_null_vals
            ),
            "plain_null_reord_10": pa.StructArray.from_arrays(
                [
                    pa.ListArray.from_arrays(pa.array([0] + [10] * n_10, type=pa.int32()), ree16_null_10),
                    pa.array([2] * n_10, type=pa.int64()),
                ],
                names=["b", "a"],
            ),
            "plain_st_ree16_reord_10": pa.StructArray.from_arrays(
                [
                    pa.ListArray.from_arrays(pa.array([0] + [10] * n_10, type=pa.int32()), st_r_ree16_10),
                    pa.array([2] * n_10, type=pa.int64()),
                ],
                names=["b", "a"],
            ),
        }
    )
    with pa_ipc.new_file(str(p_small_null_ree), tbl_small_null_ree.schema) as writer:
        writer.write_table(tbl_small_null_ree)

    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        spark.read.format("arrow").load(str(p_dup_500)).createOrReplaceTempView("v_dup_500")
        spark.read.format("arrow").load(str(p_dup_4k)).createOrReplaceTempView("v_dup_4k")
        spark.read.format("arrow").load(str(p_140)).createOrReplaceTempView("v_140")
        spark.read.format("arrow").load(str(p_skew)).createOrReplaceTempView("v_skew")
        spark.read.format("arrow").load(str(p_sparse)).createOrReplaceTempView("v_sparse")
        spark.read.format("arrow").load(str(p_8k_masked)).createOrReplaceTempView("v_8k_masked")
        spark.read.format("arrow").load(str(p_union_null)).createOrReplaceTempView("v_union_null")
        spark.read.format("arrow").load(str(p_null_40k)).createOrReplaceTempView("v_null_40k")
        spark.read.format("arrow").load(str(p_concat_null_40k)).createOrReplaceTempView("v_concat_null_40k")
        spark.read.format("arrow").load(str(p_ree_dict)).createOrReplaceTempView("v_ree_dict")
        spark.read.format("arrow").load(str(p_ree_u_by_size[n_7k])).createOrReplaceTempView("v_ree_u_7k")
        spark.read.format("arrow").load(str(p_ree_u_by_size[n_500])).createOrReplaceTempView("v_ree_u_500")
        spark.read.format("arrow").load(str(p_ree_u_by_size[n_50])).createOrReplaceTempView("v_ree_u_50")
        spark.read.format("arrow").load(str(p_small_null_ree)).createOrReplaceTempView("v_small_null_ree")

        for q, expected in [
            ("SELECT COUNT(CAST(dict_dup AS STRUCT<f1: ARRAY<BIGINT>, f2: ARRAY<BIGINT>>)) FROM v_dup_500", 500),
            ("SELECT COUNT(CAST(dict_dup AS STRUCT<x: ARRAY<BIGINT>, x: ARRAY<BIGINT>>)) FROM v_dup_500", 500),
            ("SELECT COUNT(CAST(dict_dup_nulls AS STRUCT<f1: ARRAY<BIGINT>, f2: ARRAY<BIGINT>>)) FROM v_dup_500", 250),
            (
                "SELECT COUNT(CAST(dict_dup_map AS STRUCT<f1: MAP<INT, BIGINT>, f2: MAP<INT, BIGINT>>)) FROM v_dup_500",
                500,
            ),
            ("SELECT COUNT(CAST(dict_dup_4k AS STRUCT<f1: ARRAY<BIGINT>, f2: ARRAY<BIGINT>>)) FROM v_dup_4k", 4_000),
            ("SELECT COUNT(CASE WHEN flag THEN NULL ELSE d_map_unused_big END) FROM v_140", 70),
            ("SELECT COUNT(c) FROM (SELECT NULL AS c UNION ALL SELECT d_map_unused_big AS c FROM v_140)", 140),
            ("SELECT COUNT(CASE WHEN flag THEN NULL ELSE d_map_skew END) FROM v_skew WHERE id >= 10", 100),
            ("SELECT COUNT(CASE WHEN flag THEN dict_st_sparse ELSE plain_st_aligned END) FROM v_sparse", n_7k),
            ("SELECT COUNT(CASE WHEN flag THEN dict_st_sparse ELSE plain_st_reord END) FROM v_sparse", n_7k),
            ("SELECT COUNT(CASE WHEN flag THEN ree32_st_sparse ELSE plain_st_aligned END) FROM v_sparse", n_7k),
            ("SELECT COUNT(CASE WHEN flag THEN ree32_st_sparse ELSE plain_st_reord END) FROM v_sparse", n_7k),
            (
                "SELECT COUNT(c) FROM (SELECT ree32_st_sparse AS c FROM v_sparse UNION ALL SELECT plain_st_aligned AS c FROM v_sparse)",
                2 * n_7k,
            ),
            ("SELECT COUNT(COALESCE(d_ll_ntz, d_ll_ts)) FROM v_8k_masked", n_8k),
            ("SELECT COUNT(COALESCE(d_llv_ntz, d_llv_ts)) FROM v_8k_masked", n_8k),
            ("SELECT COUNT(COALESCE(d_lm_ntz, d_lm_ts)) FROM v_8k_masked", n_8k),
            ("SELECT SUM(c.k) FROM (SELECT d_st AS c FROM v_union_null UNION ALL SELECT NULL AS c)", 60),
            (
                "SELECT typeof(c) FROM (SELECT d_st AS c FROM v_union_null UNION ALL SELECT NULL AS c) LIMIT 1",
                "struct<k:bigint>",
            ),
            (
                "SELECT typeof(c) FROM (SELECT ree16_i64 AS c FROM v_union_null UNION ALL SELECT NULL AS c) LIMIT 1",
                "bigint",
            ),
            ("SELECT COUNT(CASE WHEN flag THEN dict_rd_5 ELSE plain_rd_reord END) FROM v_ree_dict", n_7k),
            ("SELECT COUNT(CASE WHEN flag THEN ree32_rd_5 ELSE plain_rd_reord END) FROM v_ree_dict", n_7k),
            ("SELECT COUNT(CASE WHEN flag THEN dict_rd_50 ELSE plain_rd_reord END) FROM v_ree_dict", n_7k),
            ("SELECT COUNT(CASE WHEN flag THEN ree32_rd_50 ELSE plain_rd_reord END) FROM v_ree_dict", n_7k),
            (
                "SELECT COUNT(CASE WHEN flag THEN dict_list_null_10 ELSE plain_null_reord_10 END) FROM v_small_null_ree",
                n_10,
            ),
            (
                "SELECT COUNT(CASE WHEN flag THEN dict_list_null_10 ELSE plain_st_ree16_reord_10 END) FROM v_small_null_ree",
                n_10,
            ),
            # COALESCE preserves outer REE (try_type_union_resolution), so StructRename builds a
            # 1-run Null->REE RunArray via try_new_null_array instead of expanding inner FSL(10, REE16).
            ("SELECT COUNT(COALESCE(plain_list_null_500, plain_ree_u_fsl_reord_500)) FROM v_ree_u_500", n_500),
            ("SELECT COUNT(COALESCE(plain_list_null_500, plain_ree_u_fsl_aligned_500)) FROM v_ree_u_500", n_500),
            ("SELECT COUNT(COALESCE(plain_list_null_500, plain_ree32_fsl_reord_500)) FROM v_ree_u_500", n_500),
            ("SELECT COUNT(COALESCE(plain_list_null_7000, plain_ree32_fsl_reord_7000)) FROM v_ree_u_7k", n_7k),
        ]:
            assert spark.sql(q).first()[0] == expected, q

        for view, lhs_col, rhs_col, expected in [
            ("v_sparse", "dict_st_sparse", "plain_st_reord", 2 * n_7k),
            ("v_ree_dict", "dict_rd_5", "plain_rd_reord", 2 * n_7k),
            ("v_ree_dict", "ree32_rd_5", "plain_rd_reord", 2 * n_7k),
            ("v_ree_dict", "dict_rd_50", "plain_rd_reord", 2 * n_7k),
            ("v_ree_dict", "ree32_rd_50", "plain_rd_reord", 2 * n_7k),
            ("v_small_null_ree", "dict_list_null_10", "plain_null_reord_10", 2 * n_10),
            ("v_small_null_ree", "dict_list_null_10", "plain_st_ree16_reord_10", 2 * n_10),
            ("v_ree_u_50", "plain_list_null_50", "plain_ree_u_fsl_reord_50", 2 * n_50),
        ]:
            t = spark.table(view)
            assert (
                t.select(F.col(lhs_col).alias("c"))
                .unionByName(t.select(F.col(rhs_col).alias("c")))
                .select(F.count("c"))
                .first()[0]
                == expected
            ), (view, lhs_col, rhs_col)

        assert tuple(
            spark.sql(
                "SELECT COUNT(*), COUNT(c) FROM (SELECT ree16_i64 AS c FROM v_union_null UNION ALL SELECT c FROM v_null_40k)"
            ).first()
        ) == (40_004, 4)
        assert tuple(
            spark.sql(
                "SELECT COUNT(*), COUNT(c) FROM (SELECT c FROM v_null_40k UNION ALL SELECT ree16_i64 AS c FROM v_union_null)"
            ).first()
        ) == (40_004, 4)

        assert [
            r[0]
            for r in spark.sql(
                "SELECT c FROM (SELECT ree16_i64 AS c FROM v_union_null UNION ALL SELECT NULL AS c) ORDER BY c NULLS LAST"
            ).collect()
        ] == [10, 10, 20, 20, None]
        assert sorted(
            (r[0], r[1])
            for r in spark.sql(
                "SELECT c, COUNT(*) FROM (SELECT ree16_i64 AS c FROM v_union_null UNION ALL SELECT NULL AS c) GROUP BY c"
            ).collect()
            if r[0] is not None
        ) == [(10, 2), (20, 2)]
        assert [
            r[0]
            for r in spark.sql(
                "SELECT c FROM (SELECT d_list AS c FROM v_union_null UNION ALL SELECT NULL AS c) ORDER BY c NULLS LAST"
            ).collect()
        ] == [[2], [2], [3, 1], [3, 1], None]

        for err_q in [
            "SELECT COUNT(CASE WHEN flag THEN dict_null_overflow ELSE plain_null_reord END) FROM v_ree_dict",
            "SELECT COUNT(CASE WHEN flag THEN dict_list_null_7k ELSE plain_null_reord END) FROM v_ree_dict",
            "SELECT COUNT(CASE WHEN flag THEN dict_list_null_7k ELSE plain_st_ree16_reord END) FROM v_ree_dict",
            "SELECT COUNT(CASE WHEN flag THEN dict_list_null_7k ELSE plain_fsl_ree16_reord END) FROM v_ree_dict",
            "SELECT COUNT(c) FROM (SELECT plain_list_null_7k AS c FROM v_ree_dict UNION ALL SELECT plain_list_fsl_7k AS c FROM v_ree_dict)",
            "SELECT COUNT(c) FROM (SELECT dict_date_null_7k AS c FROM v_ree_dict UNION BY NAME SELECT ts_fsl_reord AS c FROM v_ree_dict)",
            "SELECT COUNT(c) FROM (SELECT plain_date_null_7k AS c FROM v_ree_dict UNION BY NAME SELECT ts_fsl_reord AS c FROM v_ree_dict)",
            "SELECT COUNT(c) FROM (SELECT plain_date_null_7k AS c FROM v_ree_dict UNION BY NAME SELECT ts_du_reord AS c FROM v_ree_dict)",
            "SELECT COUNT(c) FROM (SELECT plain_date_null_7k AS c FROM v_ree_dict UNION BY NAME SELECT ts_su_reord AS c FROM v_ree_dict)",
            "SELECT COUNT(c) FROM (SELECT plain_date_null_7k AS c FROM v_ree_dict UNION BY NAME SELECT ts_ree_su_fsl_reord AS c FROM v_ree_dict)",
            "SELECT COUNT(COALESCE(plain_list_null_7000, plain_ree_u_fsl_reord_7000)) FROM v_ree_u_7k",
            "SELECT COUNT(concat(list_null, list_ree16)) FROM v_concat_null_40k",
        ]:
            with pytest.raises(Exception, match="overflows Int16"):
                spark.sql(err_q).collect()

        for view, lhs_col, rhs_col in [
            ("v_ree_dict", "dict_null_overflow", "plain_null_reord"),
            ("v_ree_dict", "dict_list_null_7k", "plain_null_reord"),
            ("v_ree_dict", "dict_list_null_7k", "plain_st_ree16_reord"),
            ("v_ree_dict", "dict_list_null_7k", "plain_fsl_ree16_reord"),
            ("v_ree_dict", "dict_date_null_7k", "ts_fsl_reord"),
            ("v_ree_dict", "plain_date_null_7k", "ts_fsl_reord"),
            ("v_ree_dict", "plain_date_null_7k", "ts_du_reord"),
            ("v_ree_dict", "plain_date_null_7k", "ts_su_reord"),
            ("v_ree_dict", "plain_date_null_7k", "ts_ree_su_fsl_reord"),
            # unionByName (set_operation_coercion) unwraps outer Null + REE(X) -> X symmetrically, leaving
            # SparseUnion<i, FSL(10, REE16)> whose 5,000 x 10 = 50,000 inner elements overflow Int16.
            ("v_ree_u_500", "plain_list_null_500", "plain_ree_u_fsl_reord_500"),
        ]:
            t = spark.table(view)
            with pytest.raises(Exception, match="overflows Int16"):
                t.select(F.col(lhs_col).alias("c")).unionByName(t.select(F.col(rhs_col).alias("c"))).select(
                    F.count("c")
                ).collect()
        assert spark.sql("SELECT 1").first()[0] == 1
    finally:
        spark.conf.set("spark.sql.session.timeZone", orig_tz)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="SPARK-62223: JVM Spark 4.3.0 Arrow/Connect Python UDTF serializer rejects non-6 TimeType(p)",
)
def test_dynamic_python_udtf_analyze_preserves_time_precision_and_truncates(spark):
    from pyspark.sql.udtf import AnalyzeArgument, AnalyzeResult

    @F.udtf(useArrow=False)
    class DynTimeUdtf:
        @staticmethod
        def analyze(a1: AnalyzeArgument, a2: AnalyzeArgument, a3: AnalyzeArgument) -> AnalyzeResult:
            return AnalyzeResult(
                T.StructType(
                    [
                        T.StructField(f"arg1_{a1.dataType.simpleString()}", T.StringType()),
                        T.StructField(f"arg2_{a2.dataType.simpleString()}", T.StringType()),
                        T.StructField(f"arg3_{a3.dataType.simpleString()}", T.StringType()),
                        T.StructField("t0", T.TimeType(0)),
                        T.StructField("t2", T.TimeType(2)),
                        T.StructField("t6", T.TimeType(6)),
                        T.StructField("t7", T.TimeType(7)),
                        T.StructField("t9", T.TimeType(9)),
                        T.StructField("arr", T.ArrayType(T.TimeType(3))),
                        T.StructField("st", T.StructType([T.StructField("inner", T.TimeType(1))])),
                    ]
                )
            )

        def eval(self, a1, a2, a3):
            t = datetime.time(12, 34, 56, 789123)
            yield (str(a1), str(a2), str(a3), t, t, t, t, t, [t], (t,))

    spark.udtf.register("dyn_time_precision_udtf", DynTimeUdtf)
    df = spark.sql(
        """
        SELECT * FROM dyn_time_precision_udtf(
            CAST(TIME '12:34:56.789' AS TIME(2)),
            CAST(TIME '12:34:56.123456789' AS TIME(7)),
            CAST(TIME '01:02:03' AS TIME(0))
        )
        """
    )
    assert df.columns[:3] == ["arg1_time(2)", "arg2_time(7)", "arg3_time(0)"]
    row = df.selectExpr(
        "typeof(t0)",
        "typeof(t2)",
        "typeof(t6)",
        "typeof(t7)",
        "typeof(t9)",
        "typeof(arr)",
        "typeof(st)",
        "CAST(t0 AS STRING)",
        "CAST(t2 AS STRING)",
        "CAST(t6 AS STRING)",
        "CAST(t7 AS STRING)",
        "CAST(t9 AS STRING)",
        "CAST(arr[0] AS STRING)",
        "CAST(st.inner AS STRING)",
    ).first()
    assert tuple(row) == (
        "time(0)",
        "time(2)",
        "time(6)",
        "time(7)",
        "time(9)",
        "array<time(3)>",
        "struct<inner:time(1)>",
        "12:34:56",
        "12:34:56.78",
        "12:34:56.789123",
        "12:34:56.789123",
        "12:34:56.789123",
        "12:34:56.789",
        "12:34:56.7",
    )

    @F.udtf(useArrow=True)
    class DynArrowNestedTimeUdtf:
        @staticmethod
        def analyze(a1: AnalyzeArgument, a2: AnalyzeArgument) -> AnalyzeResult:
            return AnalyzeResult(
                T.StructType(
                    [
                        T.StructField(f"seen_{a1.dataType.simpleString()}", T.TimeType(2)),
                        T.StructField(f"seen_{a2.dataType.simpleString()}", T.TimeType(7)),
                    ]
                )
            )

        def eval(self, _a1, _a2):
            t = datetime.time(12, 34, 56, 789123)
            yield (t, t)

    spark.udtf.register("dyn_arrow_nested_time_udtf", DynArrowNestedTimeUdtf)
    df_nested = spark.sql(
        """
        SELECT * FROM dyn_arrow_nested_time_udtf(
            named_struct('x', CAST(TIME '01:02:03.456' AS TIME(3))),
            array(CAST(TIME '01:02:03.45' AS TIME(2)))
        )
        """
    )
    assert df_nested.columns == ["seen_struct<x:time(3)>", "seen_array<time(2)>"]
    row_nested = df_nested.selectExpr(
        f"typeof(`{df_nested.columns[0]}`)",
        f"CAST(`{df_nested.columns[0]}` AS STRING)",
        f"typeof(`{df_nested.columns[1]}`)",
        f"CAST(`{df_nested.columns[1]}` AS STRING)",
    ).first()
    assert tuple(row_nested) == ("time(2)", "12:34:56.78", "time(7)", "12:34:56.789123")


def test_union_nullable_struct_date_timestamp_and_mixed_time_precision(spark):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        rows = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT CAST(s AS STRING) AS str_s, typeof(s) AS ty FROM (
                  SELECT CASE WHEN id = 0 THEN NULL ELSE named_struct('a', DATE '2024-07-15', 't', CAST(TIME '01:02:03.12' AS TIME(2))) END AS s FROM range(2)
                  UNION ALL
                  SELECT named_struct('a', TIMESTAMP '2024-07-15 00:00:00', 't', TIME '04:05:06.12345678') AS s FROM range(1)
                ) ORDER BY str_s NULLS FIRST
                """
            ).collect()
        ]
        assert rows == [
            (None, "struct<a:timestamp,t:time(8)>"),
            ("{2024-07-15 00:00:00, 01:02:03.12}", "struct<a:timestamp,t:time(8)>"),
            ("{2024-07-15 00:00:00, 04:05:06.12345678}", "struct<a:timestamp,t:time(8)>"),
        ]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_greatest_least_struct_time_field_names(spark):
    for fn in ("GREATEST", "LEAST"):
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql(
                f"SELECT {fn}("
                f"  named_struct('a', CAST(TIME '01:02:03.12' AS TIME(2))),"
                f"  named_struct('x', TIME '01:02:03.123456')"
                f")"
            ).collect()

    row = spark.sql(
        """
        SELECT
            CAST(GREATEST(
                named_struct('a', CAST(TIME '01:02:03.12' AS TIME(2))),
                named_struct('a', TIME '01:02:03.123456')
            ) AS STRING),
            typeof(GREATEST(
                named_struct('a', CAST(TIME '01:02:03.12' AS TIME(2))),
                named_struct('a', TIME '01:02:03.123456')
            )),
            CAST(LEAST(
                named_struct('a', CAST(TIME '01:02:03.12' AS TIME(2))),
                named_struct('a', TIME '01:02:03.123456')
            ) AS STRING),
            typeof(LEAST(
                named_struct('a', CAST(TIME '01:02:03.12' AS TIME(2))),
                named_struct('a', TIME '01:02:03.123456')
            ))
        """
    ).first()
    assert tuple(row) == (
        "{01:02:03.123456}",
        "struct<a:time(6)>",
        "{01:02:03.12}",
        "struct<a:time(6)>",
    )


def test_positional_struct_time_insert_and_union_boundaries(spark):
    table = "t_struct_time_boundaries_9c"
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    try:
        spark.sql(f"CREATE TABLE {table} (id INT, s STRUCT<a: TIME(2)>) USING parquet")
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql(f"INSERT INTO {table} BY NAME SELECT 1 AS id, named_struct('x', TIME '01:02:03.456789') AS s")
        spark.sql(f"INSERT INTO {table} (s, id) SELECT named_struct('x', TIME '01:02:03.456789'), 1")
        assert [
            tuple(r)
            for r in spark.sql(f"SELECT id, typeof(s), CAST(s AS STRING) FROM {table}").collect()  # noqa: S608
        ] == [(1, "struct<a:time(2)>", "{01:02:03.45}")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")

    with pytest.raises(Exception):  # noqa: B017, PT011
        spark.sql(
            """
            SELECT named_struct('a', CAST(TIME '01:02:03.12' AS TIME(2))) AS s
            UNION ALL
            SELECT named_struct('x', TIME '01:02:03.123456') AS s
            """
        ).collect()
    assert sorted(
        tuple(r)
        for r in spark.sql(
            """
            SELECT CAST(s AS STRING), typeof(s) FROM (
                SELECT named_struct('a', CAST(TIME '01:02:03.12' AS TIME(2))) AS s
                UNION ALL
                SELECT named_struct('x', CAST(TIME '04:05:06.78' AS TIME(2))) AS s
            )
            """
        ).collect()
    ) == [
        ("{01:02:03.12}", "struct<a:time(2)>"),
        ("{04:05:06.78}", "struct<a:time(2)>"),
    ]

    # Positional UNION ALL with cyclic swapped outer names must preserve per-position TIME(p)
    # precision rather than widening TIME(1) to TIME(5) by name.
    assert sorted(
        tuple(r)
        for r in spark.sql(
            """
            SELECT CAST(s AS STRING), typeof(s) FROM (
                SELECT named_struct('a', CAST(TIME '01:02:03.12345' AS TIME(5)), 'b', CAST(TIME '01:02:03.1' AS TIME(1)), 'c', array(1)) AS s
                UNION ALL
                SELECT named_struct('b', CAST(TIME '04:05:06.54321' AS TIME(5)), 'c', CAST(TIME '04:05:06.7' AS TIME(1)), 'a', array(2)) AS s
                UNION ALL
                SELECT named_struct('c', CAST(TIME '07:08:09.11111' AS TIME(5)), 'a', CAST(TIME '07:08:09.9' AS TIME(1)), 'b', array(CAST(NULL AS INT))) AS s
            )
            """
        ).collect()
    ) == [
        ("{01:02:03.12345, 01:02:03.1, [1]}", "struct<a:time(5),b:time(1),c:array<int>>"),
        ("{04:05:06.54321, 04:05:06.7, [2]}", "struct<a:time(5),b:time(1),c:array<int>>"),
        ("{07:08:09.11111, 07:08:09.9, [null]}", "struct<a:time(5),b:time(1),c:array<int>>"),
    ]


def test_string_to_time_not_null_struct_cast_validation(spark, tmp_path):
    from pysail.testing.spark.utils.common import is_jvm_spark

    orig_ansi = spark.conf.get("spark.sql.ansi.enabled")
    try:
        rejected_always = [
            "SELECT TRY_CAST(named_struct('a', CAST(NULL AS STRING)) AS STRUCT<a: TIME(6) NOT NULL>)",
            "SELECT id, CAST(TRY_CAST(named_struct('a', s, 'b', 1) AS STRUCT<a: TIME(6) NOT NULL, b: INT>) AS STRING) "
            "FROM VALUES (0, '12:34:56'), (1, NULL) AS v(id, s) ORDER BY id",
            "SELECT id, CAST(CAST(named_struct('a', s) AS STRUCT<a: TIME(6) NOT NULL>) AS STRING) "
            "FROM VALUES (0, '12:34:56'), (1, NULL) AS v(id, s) WHERE id = 0",
            "SELECT CAST(TRY_CAST(array(named_struct('a', '12:34:56'), named_struct('a', CAST(NULL AS STRING))) "
            "AS ARRAY<STRUCT<a: TIME(6) NOT NULL>>) AS STRING)",
            "SELECT TRY_CAST(map(1, named_struct('a', CAST(NULL AS STRING))) AS MAP<INT, STRUCT<a: TIME(6) NOT NULL>>)",
            "SELECT TRY_CAST(named_struct('x', CAST(NULL AS STRING)) AS STRUCT<a: TIME(6) NOT NULL>)",
            # Direct TIME(6) -> STRUCT<a: TIME(2) NOT NULL> and INT -> STRUCT<a: INT NOT NULL>
            # must also reject nullable struct fields at plan time (even when NULLs are filtered).
            "SELECT CAST(named_struct('a', t) AS STRUCT<a: TIME(2) NOT NULL>) "
            "FROM VALUES (0, TIME '12:34:56'), (1, NULL) AS v(id, t) WHERE id = 0",
            "SELECT TRY_CAST(named_struct('a', t) AS STRUCT<a: TIME(2) NOT NULL>) "
            "FROM VALUES (0, TIME '12:34:56'), (1, NULL) AS v(id, t) WHERE id = 0",
            "SELECT CAST(named_struct('x', t) AS STRUCT<a: TIME(2) NOT NULL>) "
            "FROM VALUES (0, TIME '12:34:56'), (1, NULL) AS v(id, t) WHERE id = 0",
            "SELECT CAST(array(named_struct('a', t)) AS ARRAY<STRUCT<a: TIME(2) NOT NULL>>) "
            "FROM VALUES (0, TIME '12:34:56'), (1, NULL) AS v(id, t) WHERE id = 0",
            "SELECT CAST(map(1, named_struct('a', t)) AS MAP<INT, STRUCT<a: TIME(2) NOT NULL>>) "
            "FROM VALUES (0, TIME '12:34:56'), (1, NULL) AS v(id, t) WHERE id = 0",
            "SELECT CAST(named_struct('a', x) AS STRUCT<a: INT NOT NULL>) "
            "FROM VALUES (0, 1), (1, NULL) AS v(id, x) WHERE id = 0",
        ]
        for ansi in ("true", "false"):
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            for sql in rejected_always:
                with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
                    spark.sql(sql).collect()

            # Non-nullable TIME(6) -> STRUCT<a: TIME(2) NOT NULL> remains allowed in CAST and TRY_CAST.
            for cast_op in ("CAST", "TRY_CAST"):
                assert (
                    spark.sql(
                        f"SELECT CAST({cast_op}(named_struct('a', TIME '12:34:56.789') "
                        "AS STRUCT<a: TIME(2) NOT NULL>) AS STRING)"
                    ).first()[0]
                    == "{12:34:56.78}"
                )

        # Non-nullable STRING -> NOT NULL TIME struct field: rejected in TRY_CAST and non-ANSI
        # CAST, allowed in ANSI CAST (truncating valid strings and throwing CAST_INVALID_INPUT on bad input).
        spark.conf.set("spark.sql.ansi.enabled", "true")
        with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
            spark.sql("SELECT TRY_CAST(named_struct('a', '12:34:56') AS STRUCT<a: TIME(6) NOT NULL>)").collect()
        assert (
            spark.sql(
                "SELECT CAST(CAST(named_struct('a', '12:34:56.789') AS STRUCT<a: TIME(2) NOT NULL>) AS STRING)"
            ).first()[0]
            == "{12:34:56.78}"
        )
        with pytest.raises(Exception, match="CAST_INVALID_INPUT"):
            spark.sql("SELECT CAST(named_struct('a', 'bad') AS STRUCT<a: TIME(6) NOT NULL>)").collect()

        spark.conf.set("spark.sql.ansi.enabled", "false")
        with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
            spark.sql(
                "SELECT id, CAST(CAST(named_struct('a', s, 'b', 1) AS STRUCT<a: TIME(6) NOT NULL, b: INT>) AS STRING) "
                "FROM VALUES (0, '12:34:56'), (1, 'bad') AS v(id, s) ORDER BY id"
            ).collect()

        # Non-nullable MAP keys, ARRAY elements, and MAP values reject safe STRING -> TIME(p) casts
        # in both ANSI TRY_CAST and non-ANSI CAST.
        arr_df = spark.sql(
            "SELECT id, CASE WHEN id = 0 THEN array('12:34:56.789') ELSE array('bad') END AS a "
            "FROM VALUES (0), (1) AS t(id)"
        ).repartition(4)
        map_df = spark.sql(
            "SELECT id, CASE WHEN id = 0 THEN map(1, '12:34:56.789') ELSE map(1, 'bad') END AS m "
            "FROM VALUES (0), (1) AS t(id)"
        ).repartition(4)

        spark.conf.set("spark.sql.ansi.enabled", "true")
        with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
            spark.sql("SELECT TRY_CAST(map('bad', 1) AS MAP<TIME(6), INT>)").collect()
        with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
            arr_df.select("id", F.col("a").try_cast(T.ArrayType(T.TimeType(6), containsNull=False))).collect()
        with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
            map_df.select(
                "id", F.col("m").try_cast(T.MapType(T.IntegerType(), T.TimeType(6), valueContainsNull=False))
            ).collect()

        spark.conf.set("spark.sql.ansi.enabled", "false")
        with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
            spark.sql("SELECT CAST(map('bad', 1) AS MAP<TIME(6), INT>)").collect()
        with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
            arr_df.select("id", F.col("a").cast(T.ArrayType(T.TimeType(6), containsNull=False))).collect()
        with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
            map_df.select(
                "id", F.col("m").cast(T.MapType(T.IntegerType(), T.TimeType(6), valueContainsNull=False))
            ).collect()

        # Encoded Arrow Dictionary / RunEndEncoded fields with inner nulls cannot bypass NOT NULL.
        if not is_jvm_spark():
            spark.conf.set("spark.sql.ansi.enabled", "true")
            enc_file = tmp_path / "encoded_inner_nulls_time.arrow"
            dict_arr = pa.DictionaryArray.from_arrays(
                pa.array([0, 1], type=pa.int32()),
                pa.array(["12:34:56", None], type=pa.string()),
            )
            ree_arr = pa.RunEndEncodedArray.from_arrays(
                pa.array([1, 2], type=pa.int32()),
                pa.array(["12:34:56", None], type=pa.string()),
            )
            s_dict = pa.StructArray.from_arrays([dict_arr], fields=[pa.field("a", dict_arr.type, nullable=False)])
            s_ree = pa.StructArray.from_arrays([ree_arr], fields=[pa.field("a", ree_arr.type, nullable=False)])
            tbl = pa.table(
                {"s_dict": s_dict, "s_ree": s_ree},
                schema=pa.schema(
                    [
                        pa.field("s_dict", s_dict.type, nullable=True),
                        pa.field("s_ree", s_ree.type, nullable=True),
                    ]
                ),
            )
            with pa.OSFile(str(enc_file), "wb") as sink, pa_ipc.new_file(sink, tbl.schema) as writer:
                writer.write_table(tbl)
            spark.read.format("arrow").load(str(enc_file)).createOrReplaceTempView("v_enc_nn_time")
            for col_name in ("s_dict", "s_ree"):
                for cast_op in ("CAST", "TRY_CAST"):
                    with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
                        spark.sql(
                            f"SELECT {cast_op}({col_name} AS STRUCT<a: TIME(6) NOT NULL>) FROM v_enc_nn_time"  # noqa: S608
                        ).collect()
    finally:
        spark.conf.set("spark.sql.ansi.enabled", orig_ansi)


def test_union_and_case_map_key_coercion_rejects_nullable_string_promotion(spark):
    orig_ansi = spark.conf.get("spark.sql.ansi.enabled")
    orig_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        spark.conf.set("spark.sql.ansi.enabled", "true")

        # ANSI UNION / UNION ALL / UNION BY NAME / CASE / IF must reject nullable STRING ->
        # non-STRING/non-BINARY map-key promotions (including 0-row and nested containers).
        rejected_ansi = [
            "SELECT map('true', 10, 'TRUE', 20) AS m UNION ALL SELECT map(false, 30) AS m",
            "SELECT map('notabool', 10) AS m FROM range(0) UNION ALL SELECT map(true, 20) AS m FROM range(0)",
            "SELECT map('01', 10, '1', 20) AS m UNION SELECT map(2, 30) AS m",
            "SELECT map('1.0', 10, '1.00', 20) AS m UNION ALL SELECT map(2.5D, 30) AS m",
            "SELECT map('1.00', 10) AS m UNION ALL SELECT map(CAST(2.50 AS DECIMAL(10, 2)), 20) AS m",
            "SELECT map('01:02:03.123', 10, '01:02:03.129', 20) AS m "
            "UNION ALL SELECT map(CAST(TIME '01:02:03.12' AS TIME(2)), 30) AS m",
            "SELECT map('2024-07-15', 10) AS m UNION ALL SELECT map(DATE '2024-07-16', 20) AS m",
            "SELECT map('2024-07-15 12:34:56', 10) AS m UNION ALL SELECT map(TIMESTAMP '2024-07-16 00:00:00', 20) AS m",
            "SELECT array(map('01', 10)) AS a UNION ALL SELECT array(map(2, 20)) AS a",
            "SELECT named_struct('m', map('01', 10)) AS s UNION ALL SELECT named_struct('m', map(2, 20)) AS s",
            "SELECT CASE WHEN id = 0 THEN map('01:02:03.123', 10) "
            "ELSE map(CAST(TIME '01:02:03.12' AS TIME(2)), 20) END FROM range(2)",
            "SELECT IF(id = 0, map('01:02:03.123', 10), map(CAST(TIME '01:02:03.12' AS TIME(2)), 20)) FROM range(2)",
        ]
        for sql in rejected_ansi:
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.sql(sql).collect()

        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql("SELECT map('true', 10) AS m").unionByName(spark.sql("SELECT map(false, 20) AS m")).collect()

        # Valid ANSI map coercions must continue working.
        for sql, expected_type in [
            (
                "SELECT typeof(m) FROM (SELECT map('a', 1) AS m UNION ALL SELECT map(X'62', 2) AS m)",
                "map<binary,int>",
            ),
            (
                "SELECT typeof(m) FROM (SELECT map(1, 10) AS m UNION ALL SELECT map(2L, 20) AS m)",
                "map<bigint,int>",
            ),
            (
                "SELECT typeof(m) FROM ("
                "SELECT map(CAST(TIME '01:02:03.12' AS TIME(2)), 10) AS m "
                "UNION ALL SELECT map(TIME '01:02:03.123456', 20) AS m)",
                "map<time(6),int>",
            ),
            (
                "SELECT typeof(m) FROM (SELECT map(DATE '2024-07-15', 1) AS m UNION ALL SELECT map(TIMESTAMP '2024-07-16 00:00:00', 2) AS m)",
                "map<timestamp,int>",
            ),
            (
                "SELECT typeof(m) FROM (SELECT map(1, 'true') AS m UNION ALL SELECT map(2, false) AS m)",
                "map<int,boolean>",
            ),
        ]:
            assert {r[0] for r in spark.sql(sql).collect()} == {expected_type}

        # Non-ANSI promotes STRING + INT/TIME/DATE/TIMESTAMP/TIMESTAMP_NTZ map keys in UNION,
        # CASE, IF, and NVL2 to map<string,int>, while still rejecting STRING + BOOLEAN/BINARY.
        spark.conf.set("spark.sql.ansi.enabled", "false")
        for sql in [
            "SELECT typeof(m) FROM (SELECT map('01', 10) AS m UNION ALL SELECT map(2, 20) AS m)",
            "SELECT typeof(m) FROM (SELECT map('01:02:03.12', 10) AS m "
            "UNION ALL SELECT map(CAST(TIME '01:02:03.12' AS TIME(2)), 20) AS m)",
            "SELECT typeof(m) FROM (SELECT map('2024-07-15', 10) AS m UNION ALL SELECT map(DATE '2024-07-16', 20) AS m)",
            "SELECT typeof(m) FROM (SELECT map('2024-07-15 00:00:00', 10) AS m "
            "UNION ALL SELECT map(TIMESTAMP '2024-07-16 00:00:00', 20) AS m)",
            "SELECT typeof(CASE WHEN id = 0 THEN map('2024-01-01', 1) ELSE map(DATE '2024-01-02', 2) END) FROM range(2)",
            "SELECT typeof(IF(id = 0, map('2024-01-01', 1), map(DATE '2024-01-02', 2))) FROM range(2)",
            "SELECT typeof(NVL2(IF(id = 0, 1, NULL), map('2024-01-01 00:00:00', 1), "
            "map(TIMESTAMP '2024-01-02 00:00:00', 2))) FROM range(2)",
            "SELECT typeof(CASE WHEN id = 0 THEN map('2024-01-01 00:00:00', 1) "
            "ELSE map(TIMESTAMP_NTZ '2024-01-02 00:00:00', 2) END) FROM range(2)",
            "SELECT typeof(CASE WHEN id = 0 THEN map('01', 10) ELSE map(2, 20) END) FROM range(2)",
            "SELECT typeof(CASE WHEN id = 0 THEN map('01:02:03.123', 10) "
            "ELSE map(CAST(TIME '01:02:03.12' AS TIME(2)), 20) END) FROM range(2)",
        ]:
            assert {r[0] for r in spark.sql(sql).collect()} == {"map<string,int>"}

        # Non-ANSI CASE with TIMESTAMP map keys in a non-UTC session timezone formats using session TZ.
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        assert [
            tuple(r)
            for r in spark.sql(
                """
                SELECT id, typeof(m), CAST(m AS STRING) FROM (
                    SELECT id, CASE WHEN id = 0 THEN map('2024-07-15 00:00:00', 1)
                    ELSE map(TIMESTAMP '2024-07-15 12:34:56Z', 2) END AS m FROM range(2)
                ) ORDER BY id
                """
            ).collect()
        ] == [
            (0, "map<string,int>", "{2024-07-15 00:00:00 -> 1}"),
            (1, "map<string,int>", "{2024-07-15 08:34:56 -> 2}"),
        ]
        spark.conf.set("spark.sql.session.timeZone", "UTC")

        # Non-ANSI ARRAY / COALESCE / MAP with mixed map keys must not regress vs merge base.
        for sql in [
            "SELECT CAST(array(map('01', 10), map(2, 20)) AS STRING)",
            "SELECT CAST(array(map('1.0', 10), map(2.5D, 20)) AS STRING)",
            "SELECT CAST(array(map('1.5', 10), map(CAST(2.5 AS DECIMAL(4, 1)), 20)) AS STRING)",
            "SELECT CAST(array(map('2024-01-01', 10), map(DATE '2024-01-02', 20)) AS STRING)",
            "SELECT CAST(array(map('2024-01-01 00:00:00', 10), map(TIMESTAMP '2024-01-02 00:00:00', 20)) AS STRING)",
            "SELECT CAST(array(map('2024-01-01 00:00:00', 10), map(TIMESTAMP_NTZ '2024-01-02 00:00:00', 20)) AS STRING)",
            "SELECT CAST(array(map('01:02:03.123', 10), map(CAST(TIME '01:02:03.12' AS TIME(2)), 20)) AS STRING)",
            "SELECT CAST(COALESCE(IF(id = 0, map('01', 10), NULL), map(2, 20)) AS STRING) FROM range(2)",
            "SELECT CAST(COALESCE(IF(id = 0, map('1.0', 10), NULL), map(2.5D, 20)) AS STRING) FROM range(2)",
            "SELECT CAST(COALESCE(IF(id = 0, map('01:02:03.123', 10), NULL), "
            "map(CAST(TIME '01:02:03.12' AS TIME(2)), 20)) AS STRING) FROM range(2)",
            "SELECT CAST(map(1, map('01', 10), 2, map(2, 20)) AS STRING)",
        ]:
            assert len(spark.sql(sql).collect()) >= 1

        for sql in [
            "SELECT map('true', 10) AS m UNION ALL SELECT map(false, 20) AS m",
            "SELECT map('a', 10) AS m UNION ALL SELECT map(X'62', 20) AS m",
        ]:
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.sql(sql).collect()
    finally:
        spark.conf.set("spark.sql.ansi.enabled", orig_ansi)
        spark.conf.set("spark.sql.session.timeZone", orig_tz)


def test_cast_field_nullability_after_simplification(spark):
    from pysail.testing.spark.utils.common import is_jvm_spark

    orig_tz = spark.conf.get("spark.sql.session.timeZone")
    table = "t_cast_field_nullability_10a"
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")

        # 1. CTE + TEMP VIEW UNION ALL of TIME(0)/TIME(3) -> DISTINCT / GROUP BY / INTERSECT / EXCEPT.
        cte_rows = spark.sql(
            """
            WITH c AS (
                SELECT 1 AS id, CAST('12:34:56' AS TIME(0)) AS t0
                UNION ALL
                SELECT 2 AS id, CAST('01:02:03' AS TIME(0)) AS t0
            )
            SELECT DISTINCT CAST(t0 AS TIME(6)) AS t FROM c ORDER BY t
            """
        ).collect()
        assert [r.t for r in cte_rows] == [datetime.time(1, 2, 3), datetime.time(12, 34, 56)]

        spark.sql(
            """
            CREATE OR REPLACE TEMP VIEW v_cast_field_nullability_10a AS
            SELECT 1 AS id, CAST('12:34:56' AS TIME(0)) AS t0
            UNION ALL
            SELECT 2 AS id, CAST('01:02:03' AS TIME(0)) AS t0
            """
        )
        view_rows = spark.sql(
            "SELECT DISTINCT CAST(t0 AS TIME(6)) AS t FROM v_cast_field_nullability_10a ORDER BY t"
        ).collect()
        assert [r.t for r in view_rows] == [datetime.time(1, 2, 3), datetime.time(12, 34, 56)]

        df_t2 = spark.sql(
            "SELECT 1 AS id, CAST('12:34:56.78' AS TIME(2)) AS t2 "
            "UNION ALL SELECT 2 AS id, CAST('01:02:03.45' AS TIME(2)) AS t2"
        )
        assert [
            r.t2
            for r in df_t2.select("t2")
            .to(T.StructType([T.StructField("t2", T.TimeType(9), True)]))
            .repartition(2)
            .distinct()
            .orderBy("t2")
            .collect()
        ] == [datetime.time(1, 2, 3, 450000), datetime.time(12, 34, 56, 780000)]

        if not is_jvm_spark():
            assert [
                tuple(r)
                for r in df_t2.select("t2")
                .to(T.StructType([T.StructField("t2", T.TimeType(9), False)]))
                .groupBy("t2")
                .count()
                .orderBy("t2")
                .collect()
            ] == [(datetime.time(1, 2, 3, 450000), 1), (datetime.time(12, 34, 56, 780000), 1)]

        assert [
            tuple(r)
            for r in df_t2.selectExpr("t2 AS t")
            .intersect(df_t2.selectExpr("CAST(t2 AS TIME(9)) AS t"))
            .selectExpr("typeof(t) AS tp", "CAST(t AS STRING) AS s")
            .orderBy("s")
            .collect()
        ] == [("time(9)", "01:02:03.45"), ("time(9)", "12:34:56.78")]

        assert df_t2.selectExpr("t2 AS t").subtract(df_t2.selectExpr("CAST(t2 AS TIME(9)) AS t")).collect() == []

        # 2. Real Parquet table with nullable TIME(2) and TIMESTAMP + COALESCE / INTERSECT / :p.
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        spark.sql(f"CREATE TABLE {table} (id INT, t2 TIME(2), ts TIMESTAMP) USING parquet")
        spark.sql(
            f"INSERT INTO {table} VALUES "  # noqa: S608
            "(1, CAST('12:34:56.78' AS TIME(2)), TIMESTAMP '2024-07-15 12:34:56'), (2, NULL, NULL)"
        )
        assert [
            r.x
            for r in spark.sql(
                f"SELECT DISTINCT CAST(COALESCE(t2, CAST('00:00:00' AS TIME(2))) AS TIME(6)) AS x "  # noqa: S608
                f"FROM {table} ORDER BY x"
            ).collect()
        ] == [datetime.time(0, 0, 0), datetime.time(12, 34, 56, 780000)]

        assert sorted(
            r.x
            for r in spark.sql(
                f"SELECT COALESCE(t2, CAST('00:00:00' AS TIME(2))) AS x FROM {table} "  # noqa: S608
                f"INTERSECT SELECT CAST(COALESCE(t2, CAST('00:00:00' AS TIME(2))) AS TIME(6)) AS x FROM {table}"
            ).collect()
        ) == [datetime.time(0, 0, 0), datetime.time(12, 34, 56, 780000)]

        assert [
            r.x
            for r in spark.sql(
                f"SELECT DISTINCT CAST(COALESCE(ts, CAST('2024-01-01 00:00:00' AS TIMESTAMP)) AS TIME(2)) AS x "  # noqa: S608
                f"FROM {table} ORDER BY x"
            ).collect()
        ] == [datetime.time(0, 0, 0), datetime.time(12, 34, 56)]

        assert [
            r.x
            for r in spark.sql(
                f"SELECT DISTINCT CAST(COALESCE(t2, CAST(:p AS TIME(2))) AS TIME(6)) AS x FROM {table} ORDER BY x",  # noqa: S608
                args={"p": datetime.time(0, 0, 0)},
            ).collect()
        ] == [datetime.time(0, 0, 0), datetime.time(12, 34, 56, 780000)]

        if not is_jvm_spark():
            assert [
                r.x
                for r in spark.sql(
                    f"SELECT DISTINCT CAST(COALESCE(t2, :p) AS TIME(6)) AS x FROM {table} ORDER BY x",  # noqa: S608
                    args={"p": F.expr("CAST('00:00:00' AS TIME(2))")},
                ).collect()
            ] == [datetime.time(0, 0, 0), datetime.time(12, 34, 56, 780000)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        spark.conf.set("spark.sql.session.timeZone", orig_tz)
