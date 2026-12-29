# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import datetime
from decimal import Decimal

import pyarrow as pa
import pyarrow.ipc as pa_ipc
import pyarrow.parquet as pq
import pytest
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
    reason="Tests TimeTruncate and MetadataPreserving UDF protobuf serialization across Sail local-cluster workers",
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
                "array_append(array(CAST(TIME '01:02:03' AS TIME(2))), CAST(TIME '04:05:06.12345678' AS TIME(8))) AS arr8",
                "aggregate(array(CAST(TIME '01:02:03.12' AS TIME(2))), CAST(TIME '00:00:00' AS TIME(2)), (acc, x) -> x) AS agg2",
            )
            .repartition(2, "t2")
            .selectExpr(
                "CAST(t2 AS STRING) AS s2",
                "CAST(s.t7 AS STRING) AS s7",
                "CAST(arr8[1] AS STRING) AS a8",
                "CAST(agg2 AS STRING) AS ag2",
            )
            .orderBy("s2")
            .collect()
        )
        assert [(r.s2, r.s7, r.a8, r.ag2) for r in rows] == [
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


def test_nested_timestamp_to_time_session_zones_and_parquet(spark, tmp_path):
    orig_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        pq_dir = tmp_path / "nested_ts_to_time"
        spark.sql("SET TIME ZONE 'UTC'").collect()
        spark.sql(
            """
            SELECT
                named_struct('t', TIMESTAMP '2024-07-15 16:34:56.789123') AS s,
                array(TIMESTAMP '2024-07-15 16:34:56.789123') AS a,
                map('k', TIMESTAMP '2024-07-15 16:34:56.789123') AS m
            """
        ).write.parquet(str(pq_dir))

        for zone, pq_expected in [
            ("America/New_York", "12:34:56.78"),
            ("SystemV/EST5EDT", "12:34:56.78"),
            ("+05:30:45", "22:05:41.78"),
        ]:
            spark.sql(f"SET TIME ZONE '{zone}'").collect()
            row = (
                spark.read.parquet(str(pq_dir))
                .selectExpr(
                    "typeof(CAST(named_struct('t', TIMESTAMP '2024-07-15 12:34:56.789123') AS STRUCT<t: TIME(2)>).t) AS lit_ty",
                    "CAST(CAST(named_struct('t', TIMESTAMP '2024-07-15 12:34:56.789123') AS STRUCT<t: TIME(2)>).t AS STRING) AS lit_st",
                    "typeof(CAST(s AS STRUCT<t: TIME(2)>).t) AS pq_ty",
                    "CAST(CAST(s AS STRUCT<t: TIME(2)>).t AS STRING) AS pq_st",
                    "CAST(CAST(a AS ARRAY<TIME(2)>)[0] AS STRING) AS pq_arr",
                    "CAST(CAST(m AS MAP<STRING, TIME(2)>)['k'] AS STRING) AS pq_map",
                )
                .first()
            )
            assert (row.lit_ty, row.lit_st, row.pq_ty, row.pq_st, row.pq_arr, row.pq_map) == (
                "time(2)",
                "12:34:56.78",
                "time(2)",
                pq_expected,
                pq_expected,
                pq_expected,
            )
    finally:
        spark.conf.set("spark.sql.session.timeZone", orig_tz)


def test_array_intersect_and_concat_nested_struct_and_map_time_precisions(spark):
    row = spark.sql(
        """
        SELECT
            typeof(inter_09) AS inter_09_ty,
            CAST(inter_09 AS STRING) AS inter_09_str,
            typeof(inter_25) AS inter_25_ty,
            CAST(inter_25 AS STRING) AS inter_25_str,
            typeof(cat_st) AS cat_st_ty,
            CAST(cat_st AS STRING) AS cat_st_str,
            typeof(cat_mp) AS cat_mp_ty,
            CAST(cat_mp AS STRING) AS cat_mp_str
        FROM (
            SELECT
                array_intersect(
                    array(named_struct('t', CAST(TIME '01:02:03' AS TIME(0)))),
                    array(
                        named_struct('t', CAST(TIME '01:02:03.123456789' AS TIME(9))),
                        named_struct('t', CAST(TIME '01:02:03' AS TIME(9)))
                    )
                ) AS inter_09,
                array_intersect(
                    array(named_struct('t', CAST(TIME '01:02:03.12' AS TIME(2)))),
                    array(named_struct('t', CAST(TIME '01:02:03.12000' AS TIME(5))))
                ) AS inter_25,
                concat(
                    array(named_struct('t', CAST(TIME '01:02:03' AS TIME(0)))),
                    array(named_struct('t', CAST(TIME '01:02:03.123456789' AS TIME(9))))
                ) AS cat_st,
                concat(
                    array(map(1, CAST(TIME '01:02:03' AS TIME(0)))),
                    array(map(2, CAST(TIME '01:02:03.123456789' AS TIME(9))))
                ) AS cat_mp
        )
        """
    ).first()
    assert (
        row.inter_09_ty,
        row.inter_09_str,
        row.inter_25_ty,
        row.inter_25_str,
        row.cat_st_ty,
        row.cat_st_str,
        row.cat_mp_ty,
        row.cat_mp_str,
    ) == (
        "array<struct<t:time(9)>>",
        "[{01:02:03}]",
        "array<struct<t:time(5)>>",
        "[{01:02:03.12}]",
        "array<struct<t:time(9)>>",
        "[{01:02:03}, {01:02:03.123456789}]",
        "array<map<int,time(9)>>",
        "[{1 -> 01:02:03}, {2 -> 01:02:03.123456789}]",
    )


def test_aggregate_time_precision_validation(spark):
    ok_row = spark.sql(
        """
        SELECT
            typeof(r_acc) AS acc_ty,
            CAST(r_acc AS STRING) AS acc_str,
            typeof(r_max) AS max_ty,
            CAST(r_max AS STRING) AS max_str,
            r_fin
        FROM (
            SELECT
                aggregate(
                    array(CAST(TIME '01:02:03.12345' AS TIME(5))),
                    CAST(TIME '00:00:00.12' AS TIME(2)),
                    (acc, x) -> acc
                ) AS r_acc,
                aggregate(
                    array(CAST(TIME '01:02:03.12' AS TIME(2))),
                    CAST(TIME '00:00:00.05' AS TIME(2)),
                    (acc, x) -> CASE WHEN x > acc THEN x ELSE acc END
                ) AS r_max,
                aggregate(
                    array(CAST(TIME '01:02:03.12' AS TIME(2))),
                    CAST(TIME '00:00:00.05' AS TIME(2)),
                    (acc, x) -> greatest(acc, x),
                    acc -> CAST(acc AS STRING)
                ) AS r_fin
        )
        """
    ).first()
    assert (ok_row.acc_ty, ok_row.acc_str, ok_row.max_ty, ok_row.max_str, ok_row.r_fin) == (
        "time(2)",
        "00:00:00.12",
        "time(2)",
        "01:02:03.12",
        "01:02:03.12",
    )

    for bad_sql in [
        "SELECT aggregate(array(CAST(TIME '01:02:03.12345' AS TIME(5))), CAST(TIME '00:00:00.12' AS TIME(2)), (acc, x) -> x)",
        "SELECT aggregate(array(CAST(TIME '01:02:03.12345' AS TIME(5))), CAST(TIME '00:00:00.12' AS TIME(2)), (acc, x) -> x, acc -> CAST(acc AS STRING))",
        "SELECT aggregate(array(CAST(TIME '01:02:03.12' AS TIME(2))), TIME '00:00:00.123456', (acc, x) -> x)",
        "SELECT aggregate(array(1), named_struct('t', CAST(TIME '00:00:00.12' AS TIME(2))), (acc, x) -> named_struct('t', CAST(TIME '01:02:03.12345' AS TIME(5))))",
    ]:
        with pytest.raises(
            Exception, match=r"(?i)(DATATYPE_MISMATCH|merge lambda result type must match zero value type)"
        ):
            spark.sql(bad_sql).collect()


def test_nested_2d_metadata_struct_nullability_and_case_insensitive_fields(spark):
    row = spark.sql(
        """
        SELECT
            typeof(ins_iv) AS ins_iv_ty,
            CAST(ins_iv AS STRING) AS ins_iv_str,
            typeof(mc_iv) AS mc_iv_ty,
            CAST(mc_iv AS STRING) AS mc_iv_str,
            typeof(ins_t0) AS ins_t0_ty,
            CAST(ins_t0 AS STRING) AS ins_t0_str,
            typeof(mc_t0) AS mc_t0_ty,
            CAST(mc_t0 AS STRING) AS mc_t0_str,
            typeof(u6) AS u6_ty,
            CAST(u6 AS STRING) AS u6_str,
            typeof(ex6) AS ex6_ty,
            CAST(ex6 AS STRING) AS ex6_str,
            typeof(ap0) AS ap0_ty,
            CAST(ap0 AS STRING) AS ap0_str,
            typeof(pr0) AS pr0_ty,
            CAST(pr0 AS STRING) AS pr0_str,
            typeof(in0) AS in0_ty,
            CAST(in0 AS STRING) AS in0_str,
            cont0,
            typeof(mc_st0) AS mc_st0_ty,
            CAST(mc_st0 AS STRING) AS mc_st0_str,
            typeof(ci_inter) AS ci_inter_ty,
            CAST(ci_inter AS STRING) AS ci_inter_str,
            typeof(ci_cat) AS ci_cat_ty,
            CAST(ci_cat AS STRING) AS ci_cat_str,
            typeof(null_left_cat) AS null_left_cat_ty,
            CAST(null_left_cat AS STRING) AS null_left_cat_str,
            typeof(null_left_inter) AS null_left_inter_ty,
            CAST(null_left_inter AS STRING) AS null_left_inter_str
        FROM (
            SELECT
                array_insert(array(array(INTERVAL '1-2' YEAR TO MONTH)), 3, array(INTERVAL '3-4' YEAR TO MONTH)) AS ins_iv,
                map_concat(map(1, array(INTERVAL '1-2' YEAR TO MONTH)), map(2, array(INTERVAL '3-4' YEAR TO MONTH))) AS mc_iv,
                array_insert(array(array(CAST(TIME '01:02:03' AS TIME(0)))), 3, array(CAST(TIME '01:02:03' AS TIME(0)))) AS ins_t0,
                map_concat(map(1, array(CAST(TIME '01:02:03' AS TIME(0)))), map(2, array(CAST(TIME '01:02:03' AS TIME(0))))) AS mc_t0,
                array_union(
                    array(named_struct('t', TIME '01:02:03')),
                    array(named_struct('t', CAST(NULL AS TIME(6))), named_struct('t', TIME '01:02:03'))
                ) AS u6,
                array_except(
                    array(named_struct('a', CAST(NULL AS TIME(6)), 'b', TIME '01:02:03')),
                    array(named_struct('a', TIME '01:02:03', 'b', CAST(NULL AS TIME(6))))
                ) AS ex6,
                array_append(
                    array(named_struct('t', CAST(TIME '01:02:03' AS TIME(0)))),
                    named_struct('t', CAST(NULL AS TIME(0)))
                ) AS ap0,
                array_prepend(
                    array(named_struct('t', CAST(NULL AS TIME(0)))),
                    named_struct('t', CAST(TIME '01:02:03' AS TIME(0)))
                ) AS pr0,
                array_insert(
                    array(named_struct('t', CAST(TIME '01:02:03' AS TIME(0)))),
                    2,
                    named_struct('t', CAST(NULL AS TIME(0)))
                ) AS in0,
                array_contains(
                    array(named_struct('t', CAST(TIME '01:02:03' AS TIME(0)))),
                    named_struct('t', CAST(NULL AS TIME(0)))
                ) AS cont0,
                map_concat(
                    map('k1', named_struct('t', CAST(TIME '01:02:03' AS TIME(0)))),
                    map('k2', named_struct('t', CAST(NULL AS TIME(0))))
                ) AS mc_st0,
                array_intersect(
                    array(named_struct('A', CAST(TIME '01:02:03.12' AS TIME(2)), 'B', TIME '04:05:06')),
                    array(named_struct('a', CAST(TIME '01:02:03.1200000' AS TIME(7)), 'b', CAST(TIME '04:05:06' AS TIME(2))))
                ) AS ci_inter,
                concat(
                    array(named_struct('A', CAST(TIME '01:02:03.12' AS TIME(2)), 'B', CAST(NULL AS TIME(2)))),
                    array(named_struct('a', CAST(TIME '01:02:03.1234567' AS TIME(7)), 'b', TIME '04:05:06'))
                ) AS ci_cat,
                concat(
                    array(named_struct('A', NULL)),
                    array(named_struct('a', TIME '01:02:03'))
                ) AS null_left_cat,
                array_intersect(
                    array(named_struct('A', NULL)),
                    array(named_struct('a', CAST(NULL AS TIME(6))))
                ) AS null_left_inter
        )
        """
    ).first()
    assert (
        row.ins_iv_ty,
        row.ins_iv_str,
        row.mc_iv_ty,
        row.mc_iv_str,
        row.ins_t0_ty,
        row.ins_t0_str,
        row.mc_t0_ty,
        row.mc_t0_str,
        row.u6_ty,
        row.u6_str,
        row.ex6_ty,
        row.ex6_str,
        row.ap0_ty,
        row.ap0_str,
        row.pr0_ty,
        row.pr0_str,
        row.in0_ty,
        row.in0_str,
        row.cont0,
        row.mc_st0_ty,
        row.mc_st0_str,
        row.ci_inter_ty,
        row.ci_inter_str,
        row.ci_cat_ty,
        row.ci_cat_str,
        row.null_left_cat_ty,
        row.null_left_cat_str,
        row.null_left_inter_ty,
        row.null_left_inter_str,
    ) == (
        "array<array<interval year to month>>",
        "[[INTERVAL '1-2' YEAR TO MONTH], null, [INTERVAL '3-4' YEAR TO MONTH]]",
        "map<int,array<interval year to month>>",
        "{1 -> [INTERVAL '1-2' YEAR TO MONTH], 2 -> [INTERVAL '3-4' YEAR TO MONTH]}",
        "array<array<time(0)>>",
        "[[01:02:03], null, [01:02:03]]",
        "map<int,array<time(0)>>",
        "{1 -> [01:02:03], 2 -> [01:02:03]}",
        "array<struct<t:time(6)>>",
        "[{01:02:03}, {null}]",
        "array<struct<a:time(6),b:time(6)>>",
        "[{null, 01:02:03}]",
        "array<struct<t:time(0)>>",
        "[{01:02:03}, {null}]",
        "array<struct<t:time(0)>>",
        "[{01:02:03}, {null}]",
        "array<struct<t:time(0)>>",
        "[{01:02:03}, {null}]",
        False,
        "map<string,struct<t:time(0)>>",
        "{k1 -> {01:02:03}, k2 -> {null}}",
        "array<struct<A:time(7),B:time(6)>>",
        "[{01:02:03.12, 04:05:06}]",
        "array<struct<A:time(7),B:time(6)>>",
        "[{01:02:03.12, null}, {01:02:03.1234567, 04:05:06}]",
        "array<struct<A:time(6)>>",
        "[{null}, {01:02:03}]",
        "array<struct<A:time(6)>>",
        "[{null}]",
    )


def test_concat_and_intersect_positional_case_distinct_duplicate_struct_time_fields(spark):
    row = spark.sql(
        """
        SELECT
            typeof(dup_cat) AS dup_cat_ty,
            CAST(dup_cat AS STRING) AS dup_cat_str,
            typeof(dup_inter) AS dup_inter_ty,
            CAST(dup_inter AS STRING) AS dup_inter_str
        FROM (
            SELECT
                concat(
                    array(named_struct('A', CAST(TIME '01:02:03.12' AS TIME(2)), 'a', CAST(TIME '04:05:06.123' AS TIME(3)))),
                    array(named_struct('a', CAST(TIME '01:02:03.1234' AS TIME(4)), 'A', CAST(TIME '04:05:06.1234567' AS TIME(7))))
                ) AS dup_cat,
                array_intersect(
                    array(named_struct('A', CAST(TIME '01:02:03.12' AS TIME(2)), 'a', CAST(TIME '04:05:06.123' AS TIME(3)))),
                    array(named_struct('a', CAST(TIME '01:02:03.1200' AS TIME(4)), 'A', CAST(TIME '04:05:06.1230000' AS TIME(7))))
                ) AS dup_inter
        )
        """
    ).first()
    assert (row.dup_cat_ty, row.dup_cat_str, row.dup_inter_ty, row.dup_inter_str) == (
        "array<struct<A:time(4),a:time(7)>>",
        "[{01:02:03.12, 04:05:06.123}, {01:02:03.1234, 04:05:06.1234567}]",
        "array<struct<A:time(4),a:time(7)>>",
        "[{01:02:03.12, 04:05:06.123}]",
    )


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail Arrow Dictionary and RunEndEncoded TIME(p) scaling and precision widening in array functions",
)
def test_encoded_dictionary_and_ree_time_in_array_functions(spark):
    from pyspark.sql.connect.dataframe import DataFrame
    from pyspark.sql.connect.plan import LocalRelation

    # 01:02:03.123456 = 3723_123_456 us = 3723_123_456_000 ns
    base_us = (1 * 3600 + 2 * 60 + 3) * 1_000_000 + 123_456
    base_ns = base_us * 1_000
    diff_ns = base_ns + 10  # 01:02:03.12345601

    dict_t6 = pa.DictionaryArray.from_arrays(
        pa.array([0], type=pa.int32()),
        pa.array([base_us], type=pa.time64("us")),
    )
    dict_t9_match = pa.DictionaryArray.from_arrays(
        pa.array([0], type=pa.int32()),
        pa.array([base_ns], type=pa.time64("ns")),
    )
    dict_t8_diff = pa.DictionaryArray.from_arrays(
        pa.array([0], type=pa.int32()),
        pa.array([diff_ns], type=pa.time64("ns")),
    )
    ree_t6 = pa.RunEndEncodedArray.from_arrays(
        pa.array([1], type=pa.int32()),
        pa.array([base_us], type=pa.time64("us")),
    )
    ree_t8_diff = pa.RunEndEncodedArray.from_arrays(
        pa.array([1], type=pa.int32()),
        pa.array([diff_ns], type=pa.time64("ns")),
    )

    arr_dict_t9 = pa.ListArray.from_arrays(
        pa.array([0, 1], type=pa.int32()),
        dict_t9_match,
        type=pa.list_(pa.field("item", dict_t9_match.type, metadata={b"SPARK::time::precision": b"9"})),
    )
    arr_ree_t6 = pa.ListArray.from_arrays(pa.array([0, 1], type=pa.int32()), ree_t6)

    schema = pa.schema(
        [
            pa.field("d_t6", dict_t6.type),
            pa.field("d_t9_match", dict_t9_match.type, metadata={b"SPARK::time::precision": b"9"}),
            pa.field("d_t8_diff", dict_t8_diff.type, metadata={b"SPARK::time::precision": b"8"}),
            pa.field("r_t6", ree_t6.type),
            pa.field("r_t8_diff", ree_t8_diff.type, metadata={b"SPARK::time::precision": b"8"}),
            pa.field("arr_d_t9", arr_dict_t9.type),
            pa.field("arr_r_t6", arr_ree_t6.type),
        ]
    )
    batch = pa.record_batch(
        [dict_t6, dict_t9_match, dict_t8_diff, ree_t6, ree_t8_diff, arr_dict_t9, arr_ree_t6],
        schema=schema,
    )
    df = DataFrame(LocalRelation(pa.Table.from_batches([batch])), spark)

    row = df.selectExpr(
        "array_contains(array(TIME '01:02:03.123456'), d_t9_match) AS cont_dict_match",
        "array_contains(array(TIME '01:02:03.123456'), d_t8_diff) AS cont_dict_diff",
        "array_contains(array(CAST(TIME '01:02:03.12345601' AS TIME(8))), r_t6) AS cont_ree_diff",
        "array_contains(array(CAST(TIME '01:02:03.12345600' AS TIME(8))), r_t6) AS cont_ree_match",
        "typeof(array_append(array(CAST(TIME '01:02:03.12345601' AS TIME(8))), d_t6)) AS app_d6_ty",
        "CAST(array_append(array(CAST(TIME '01:02:03.12345601' AS TIME(8))), d_t6) AS STRING) AS app_d6_str",
        "typeof(array_append(array(CAST(TIME '01:02:03.12345601' AS TIME(8))), r_t6)) AS app_r6_ty",
        "CAST(array_append(array(CAST(TIME '01:02:03.12345601' AS TIME(8))), r_t6) AS STRING) AS app_r6_str",
        "typeof(array_append(array(CAST(TIME '01:02:03.12' AS TIME(2))), d_t8_diff)) AS app_d8_ty",
        "CAST(array_append(array(CAST(TIME '01:02:03.12' AS TIME(2))), r_t8_diff) AS STRING) AS app_r8_str",
        "typeof(array_union(array(TIME '01:02:03.123456'), arr_d_t9)) AS union_d9_ty",
        "CAST(array_union(array(TIME '01:02:03.123456'), arr_d_t9) AS STRING) AS union_d9_str",
        "typeof(array_union(array(CAST(TIME '01:02:03.12345600' AS TIME(8))), arr_r_t6)) AS union_r6_ty",
        "CAST(array_union(array(CAST(TIME '01:02:03.12345600' AS TIME(8))), arr_r_t6) AS STRING) AS union_r6_str",
    ).first()

    assert row.cont_dict_match is True
    assert row.cont_dict_diff is False
    assert row.cont_ree_diff is False
    assert row.cont_ree_match is True
    assert row.app_d6_ty == "array<time(8)>"
    assert row.app_d6_str == "[01:02:03.12345601, 01:02:03.123456]"
    assert row.app_r6_ty == "array<time(8)>"
    assert row.app_r6_str == "[01:02:03.12345601, 01:02:03.123456]"
    assert row.app_d8_ty == "array<time(8)>"
    assert row.app_r8_str == "[01:02:03.12, 01:02:03.12345601]"
    assert row.union_d9_ty == "array<time(9)>"
    assert row.union_d9_str == "[01:02:03.123456]"
    assert row.union_r6_ty == "array<time(8)>"
    assert row.union_r6_str == "[01:02:03.123456]"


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


def test_duplicate_field_struct_session_cast_preserves_distinct_positions_with_metadata(spark, tmp_path):
    orig_tz = spark.conf.get("spark.sql.session.timeZone")
    pq_path = tmp_path / "dup_struct_meta"
    try:
        spark.sql("SET TIME ZONE 'America/New_York'").collect()
        s_type = pa.struct(
            [
                pa.field("a", pa.timestamp("us", tz="UTC")),
                pa.field("a", pa.int32()),
            ]
        )
        s_arr = pa.StructArray.from_arrays(
            [
                pa.array([1_721_061_296_000_000], type=pa.timestamp("us", tz="UTC")),
                pa.array([42], type=pa.int32()),
            ],
            fields=list(s_type),
        )
        pq.write_table(
            pa.Table.from_arrays(
                [s_arr],
                schema=pa.schema([pa.field("s", s_type, metadata={b"comment": b"dup_struct_doc"})]),
            ),
            pq_path,
        )
        base = spark.read.parquet(str(pq_path))
        other = spark.sql(
            "SELECT CAST(struct(TIMESTAMP_NTZ '2024-07-15 12:34:56', 99) AS STRUCT<a: TIMESTAMP_NTZ, a: INT>) AS s"
        )
        rows = [
            tuple(r)
            for r in base.unionAll(other)
            .selectExpr("typeof(s) AS ty", "CAST(s AS STRING) AS s_str")
            .orderBy("s_str")
            .collect()
        ]
        assert rows == [
            ("struct<a:timestamp,a:int>", "{2024-07-15 12:34:56, 42}"),
            ("struct<a:timestamp,a:int>", "{2024-07-15 12:34:56, 99}"),
        ]
    finally:
        spark.conf.set("spark.sql.session.timeZone", orig_tz)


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
