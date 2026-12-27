# SPDX-License-Identifier: Apache-2.0

"""Client-boundary Python UDF, LocalRelation, and Arrow wire temporal timezone tests.

Restricted strictly to client/wire assertions impossible to express in SQL BDD:
  1. `LocalRelation` explicit-schema temporal casts & non-nullability.
  2. Non-Pandas `@udf`, `@udf(useArrow=True)`, and `@udtf(useArrow=True)` OS-local naive `datetime`
     contract across IANA, sub-minute (`+05:30:45`), and `SystemV/PST8PDT` session timezones.
  3. `@pandas_udf` session timezone handling (IANA + Spark-normalized aliases `GMT+08:00`/`IST`/`EST`)
     and explicit rejection of PyArrow/zoneinfo-unsupported timezones (`+05:30:45`, `SystemV/PST8PDT`)
     on Pandas TIMESTAMP inputs/outputs while keeping unrelated passthrough TIMESTAMP columns intact.
  4. `mapInArrow`, `PySparkArrowTableUdf` passthrough timestamps (wide-year & DST fall-back), complex
     UDF temporal outputs (`MAP<STRING, TIME(6)>`, positional `STRUCT`, `Timestamp(ns)`), and Sail
     Arrow IPC wire normalization (`skip_if_jvm=True`).
"""

from __future__ import annotations

import datetime
from collections.abc import Iterator  # noqa: TC003  # inspected at runtime by @pandas_udf
from typing import TYPE_CHECKING

import pandas as pd
import pyarrow as pa
import pytest
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql.connect.dataframe import DataFrame as ConnectDataFrame
from pyspark.sql.connect.plan import LocalRelation
from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

from pysail.testing.spark.utils.common import pyspark_version, write_arrow_file

if TYPE_CHECKING:
    from pathlib import Path


def _raw_wire_table(frame) -> pa.Table:
    if pyspark_version() < (4,):
        client = frame._session.client  # noqa: SLF001
        table, _ = client.to_table(frame._plan.to_proto(client))  # noqa: SLF001
        return table
    table, _ = frame._to_table()  # noqa: SLF001
    return table


@pytest.mark.parametrize("session_timezone", ["+05:30:45"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_local_relation_explicit_schema_temporal_cast_and_non_null(spark) -> None:
    schema = StructType(
        [
            StructField("id", IntegerType(), nullable=False),
            StructField("ts", TimestampType(), nullable=False),
        ]
    )
    arrow_input = pa.table(
        [
            pa.array([1, 2], type=pa.int32()),
            pa.array([19_845_000_000, 1_721_064_645_000_000], type=pa.timestamp("us")),
        ],
        schema=pa.schema(
            [pa.field("id", pa.int32(), nullable=False), pa.field("ts", pa.timestamp("us"), nullable=False)]
        ),
    )
    rel = LocalRelation(table=arrow_input, schema=schema.json())
    df = (
        ConnectDataFrame.withPlan(rel, session=spark)
        if hasattr(ConnectDataFrame, "withPlan")
        else ConnectDataFrame(rel, spark)
    )
    assert df.schema["id"].nullable is False
    assert df.schema["ts"].nullable is False
    rows = df.select("id", F.unix_seconds("ts").alias("epoch_s")).orderBy("id").collect()
    assert [(r.id, r.epoch_s) for r in rows] == [(1, 0), (2, 1721044800)]


@pytest.mark.parametrize("session_timezone", ["UTC", "Asia/Tokyo", "America/Los_Angeles"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_non_pandas_udf_receives_os_local_naive_datetime_regardless_of_session_timezone(spark) -> None:
    expected_os_local_epoch = datetime.datetime.fromtimestamp(0).strftime("%Y-%m-%d %H:%M:%S")  # noqa: DTZ006

    @F.udf(StringType())
    def inspect_ltz(dt):
        assert dt.tzinfo is None
        return dt.strftime("%Y-%m-%d %H:%M:%S")

    got = spark.sql("SELECT timestamp_micros(0) AS ts").select(inspect_ltz("ts").alias("s")).first().s
    assert got == expected_os_local_epoch


@pytest.mark.spark(
    version=">=4.1",
    reason="Native Arrow @udf/@udtf(useArrow=True) without legacy Pandas conversion requires PySpark >= 4.1",
)
@pytest.mark.parametrize("session_timezone", ["+05:30:45", "SystemV/PST8PDT", "America/Los_Angeles"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_arrow_udf_and_udtf_succeed_in_sub_minute_and_systemv_timezones(spark) -> None:
    expected_os_local_epoch = datetime.datetime.fromtimestamp(0).strftime("%Y-%m-%d %H:%M:%S")  # noqa: DTZ006

    @F.udf(StringType(), useArrow=True)
    def inspect_arrow_udf(dt):
        assert dt.tzinfo is None
        return dt.strftime("%Y-%m-%d %H:%M:%S")

    @F.udtf(returnType="s: string", useArrow=True)
    class InspectArrowUdtf:
        def eval(self, dt):
            assert dt.tzinfo is None
            yield (dt.strftime("%Y-%m-%d %H:%M:%S"),)

    udf_got = spark.sql("SELECT timestamp_micros(0) AS ts").select(inspect_arrow_udf("ts").alias("s")).first().s
    assert udf_got == expected_os_local_epoch

    spark.udtf.register("inspect_arrow_tz_udtf", InspectArrowUdtf)
    udtf_got = (
        spark.sql("SELECT s FROM (SELECT timestamp_micros(0) AS ts) LATERAL VIEW inspect_arrow_tz_udtf(ts) AS s")
        .first()
        .s
    )
    assert udtf_got == expected_os_local_epoch


@pytest.mark.parametrize(
    ("session_timezone", "expected_wall_clock"),
    [
        ("America/Los_Angeles", "1969-12-31 16:00:00"),
        ("Asia/Kolkata", "1970-01-01 05:30:00"),
        ("GMT+08:00", "1970-01-01 08:00:00"),
        ("IST", "1970-01-01 05:30:00"),
        ("EST", "1969-12-31 19:00:00"),
    ],
    indirect=["session_timezone"],
)
@pytest.mark.usefixtures("session_timezone")
def test_pandas_udf_honors_session_timezone(spark, expected_wall_clock: str) -> None:
    @F.pandas_udf("string")
    def format_series(s: pd.Series) -> pd.Series:
        return s.dt.strftime("%Y-%m-%d %H:%M:%S")

    @F.pandas_udf("timestamp")
    def add_one_hour(s: pd.Series) -> pd.Series:
        return s + pd.Timedelta(hours=1)

    base = spark.sql("SELECT timestamp_micros(0) AS ts")
    row = base.select(
        format_series("ts").alias("wall"),
        F.unix_seconds(add_one_hour("ts")).alias("plus_1h_s"),
    ).first()
    assert row.wall == expected_wall_clock
    assert row.plus_1h_s == 3600


@pytest.mark.spark(
    skip_if_jvm=True, reason="Sail Option 1A explicit rejection for PyArrow-unsupported Pandas UDF zones"
)
@pytest.mark.parametrize("session_timezone", ["+05:30:45", "SystemV/PST8PDT"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_pandas_udf_rejects_unsupported_timezone_only_when_udf_touches_timestamp(spark) -> None:
    @F.pandas_udf("int")
    def inc_int(s: pd.Series) -> pd.Series:
        return s + 1

    @F.pandas_udf("timestamp")
    def make_ts(s: pd.Series) -> pd.Series:
        return pd.Series([pd.Timestamp("1970-01-01 00:00:00")] * len(s), dtype="datetime64[ns]")

    @F.pandas_udf("timestamp")
    def make_null_ts(s: pd.Series) -> pd.Series:
        return pd.Series([pd.NaT] * len(s), dtype="datetime64[ns]")

    @F.pandas_udf(StringType())
    def pandas_iter_fmt(batches: Iterator[pd.Series]) -> Iterator[pd.Series]:
        for s in batches:
            yield s.dt.strftime("%Y-%m-%d %H:%M:%S")

    @F.pandas_udf(StringType())
    def pandas_agg_max_fmt(s: pd.Series) -> str:
        return s.max().strftime("%Y-%m-%d %H:%M:%S")

    @F.pandas_udf(StringType())
    def pandas_struct_ts_fmt(pdf: pd.DataFrame) -> pd.Series:
        return pd.Series([ts.strftime("%Y-%m-%d %H:%M:%S") for ts in pdf["ts"]])

    base = spark.sql("SELECT 1 AS id, timestamp_micros(0) AS ts")
    # Unrelated TIMESTAMP column passed around an int Pandas UDF must succeed cleanly.
    ok_row = base.select(F.unix_seconds("ts").alias("epoch_s"), inc_int("id").alias("inc")).first()
    assert (ok_row.epoch_s, ok_row.inc) == (0, 2)

    err_pat = r"session time zone '.*' is not supported for Pandas UDF TIMESTAMP values"
    # Non-empty, empty (0-row), and all-NULL TIMESTAMP returns all fail deterministically.
    with pytest.raises(Exception, match=err_pat):
        base.select("id", make_ts("id")).collect()
    with pytest.raises(Exception, match=err_pat):
        base.where("false").select("id", make_ts("id")).collect()
    with pytest.raises(Exception, match=err_pat):
        base.select("id", make_null_ts("id")).collect()

    # ScalarPandasIter, GroupAgg, GroupMap (applyInPandas), MapPandasIter, and nested STRUCT<ts: TIMESTAMP>
    # all enforce the same explicit rejection when touching TIMESTAMP in unsupported zones.
    def map_pass(batches: Iterator[pd.DataFrame]) -> Iterator[pd.DataFrame]:
        yield from batches

    def grp_pass(pdf: pd.DataFrame) -> pd.DataFrame:
        return pdf

    with pytest.raises(Exception, match=err_pat):
        base.select(pandas_iter_fmt("ts")).collect()
    with pytest.raises(Exception, match=err_pat):
        base.groupBy("id").agg(pandas_agg_max_fmt("ts")).collect()
    with pytest.raises(Exception, match=err_pat):
        base.select(pandas_struct_ts_fmt(F.struct("ts"))).collect()
    with pytest.raises(Exception, match=err_pat):
        base.mapInPandas(map_pass, "id INT, ts TIMESTAMP").collect()
    with pytest.raises(Exception, match=err_pat):
        base.groupBy("id").applyInPandas(grp_pass, "id INT, ts TIMESTAMP").collect()


@pytest.mark.parametrize("session_timezone", ["America/Los_Angeles"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_pandas_udf_family_and_nested_struct_honor_session_timezone(spark) -> None:
    """Covers ScalarPandasIter, GroupAgg, applyInPandas, mapInPandas, and nested STRUCT<ts: TIMESTAMP>."""

    @F.pandas_udf(StringType())
    def pandas_iter_fmt(batches: Iterator[pd.Series]) -> Iterator[pd.Series]:
        for s in batches:
            yield s.dt.strftime("%Y-%m-%d %H:%M:%S")

    @F.pandas_udf(StringType())
    def pandas_agg_max_fmt(s: pd.Series) -> str:
        return s.max().strftime("%Y-%m-%d %H:%M:%S")

    @F.pandas_udf(StringType())
    def pandas_struct_ts_fmt(pdf: pd.DataFrame) -> pd.Series:
        return pd.Series([ts.strftime("%Y-%m-%d %H:%M:%S") for ts in pdf["ts"]])

    def map_fmt(batches: Iterator[pd.DataFrame]) -> Iterator[pd.DataFrame]:
        for pdf in batches:
            yield pd.DataFrame({"id": pdf["id"], "wall": pdf["ts"].dt.strftime("%Y-%m-%d %H:%M:%S")})

    def grp_fmt(pdf: pd.DataFrame) -> pd.DataFrame:
        return pd.DataFrame({"id": [int(pdf["id"].iloc[0])], "wall": [pdf["ts"].max().strftime("%Y-%m-%d %H:%M:%S")]})

    base = spark.sql("SELECT 1 AS id, timestamp_micros(0) AS ts")
    row = base.select(
        pandas_iter_fmt("ts").alias("iter_w"),
        pandas_struct_ts_fmt(F.struct("ts")).alias("struct_w"),
    ).first()
    assert (row.iter_w, row.struct_w) == ("1969-12-31 16:00:00", "1969-12-31 16:00:00")
    assert base.groupBy("id").agg(pandas_agg_max_fmt("ts").alias("w")).first().w == "1969-12-31 16:00:00"
    assert base.mapInPandas(map_fmt, "id INT, wall STRING").first().wall == "1969-12-31 16:00:00"
    assert base.groupBy("id").applyInPandas(grp_fmt, "id INT, wall STRING").first().wall == "1969-12-31 16:00:00"


@pytest.mark.spark(version=">=4.1", reason="Uses configurable Arrow UDTF legacy/native passthrough conversion")
@pytest.mark.parametrize("legacy_conversion", ["false", "true"])
@pytest.mark.parametrize("session_timezone", ["America/Los_Angeles"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_arrow_table_udtf_passthrough_preserves_wide_year_and_dst_fallback(spark, legacy_conversion: str) -> None:
    key = "spark.sql.legacy.execution.pythonUDTF.pandas.conversion.enabled"
    original = spark.conf.get(key)
    spark.conf.set(key, legacy_conversion)
    try:

        @F.udtf(returnType="v: int", useArrow=True)
        class DupInt:
            def eval(self, n):
                yield (n,)
                yield (n + 10,)

        fn = f"dup_int_passthrough_{'legacy' if legacy_conversion == 'true' else 'arrow'}"
        spark.udtf.register(fn, DupInt)
        # Wide year (+10000 exceeds Pandas 1677..2262 ns range) and both halves of America/Los_Angeles DST fall-back.
        rows = spark.sql(
            f"""
            SELECT id, CAST(ts AS STRING) AS ts_s, unix_seconds(ts) AS epoch_s, v
            FROM VALUES
                (1, TIMESTAMP '+10000-07-04 12:00:00'),
                (2, TIMESTAMP '2024-11-03 01:30:00-07:00'),
                (3, TIMESTAMP '2024-11-03 01:30:00-08:00') AS t(id, ts)
            LATERAL VIEW {fn}(id) AS v
            ORDER BY id, v
            """  # noqa: S608
        ).collect()
        assert [(r.id, r.ts_s, r.epoch_s, r.v) for r in rows] == [
            (1, "+10000-07-04 12:00:00", 253_418_353_200, 1),
            (1, "+10000-07-04 12:00:00", 253_418_353_200, 11),
            (2, "2024-11-03 01:30:00", 1_730_622_600, 2),
            (2, "2024-11-03 01:30:00", 1_730_622_600, 12),
            (3, "2024-11-03 01:30:00", 1_730_626_200, 3),
            (3, "2024-11-03 01:30:00", 1_730_626_200, 13),
        ]
    finally:
        spark.conf.set(key, original)


@pytest.mark.spark(version=">=4.0", reason="Uses DataFrame.mapInArrow")
@pytest.mark.parametrize("session_timezone", ["America/Los_Angeles", "+05:30:45", "SystemV/PST8PDT"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_map_in_arrow_preserves_unshifted_utc_epoch_ticks(spark) -> None:
    def inspect_batches(batches):
        for batch in batches:
            col = batch.column("ts")
            raw_i64 = col.cast(pa.int64()).to_pylist()
            yield pa.RecordBatch.from_arrays([pa.array(raw_i64, type=pa.int64())], names=["raw_us"])

    res = (
        spark.sql("SELECT timestamp_micros(1705320000000000L) AS ts")
        .mapInArrow(inspect_batches, "raw_us BIGINT")
        .collect()
    )
    assert res[0].raw_us == 1_705_320_000_000_000


@pytest.mark.spark(version=">=4.1", reason="Uses TIME(6) in complex UDF output conversion")
@pytest.mark.parametrize("session_timezone", ["UTC"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_udf_complex_temporal_outputs_map_struct_and_timestamp_ns(spark) -> None:
    @F.udf("MAP<STRING, TIME(6)>")
    def make_time_map(_x):
        return {"t": datetime.time(12, 34, 56, 789012)}

    @F.udf("STRUCT<a: INT, b: TIMESTAMP>")
    def make_pos_struct(x):
        return (x, datetime.datetime(2024, 1, 15, 0, 0, 0, tzinfo=datetime.timezone.utc))

    row = (
        spark.sql("SELECT 7 AS id")
        .select(
            make_time_map("id").alias("m"),
            make_pos_struct("id").alias("st"),
        )
        .selectExpr("CAST(m['t'] AS STRING) AS t_str", "st.a AS a", "unix_seconds(st.b) AS b_s")
        .first()
    )
    assert (row.t_str, row.a, row.b_s) == ("12:34:56.789012", 7, 1_705_276_800)

    # Pandas UDF returning Timestamp(ns) series converts cleanly into Spark TIMESTAMP (us).
    @F.pandas_udf("timestamp")
    def return_ns_series(s: pd.Series) -> pd.Series:
        return pd.Series([pd.Timestamp("2024-01-15 00:00:00.123456789")] * len(s), dtype="datetime64[ns]")

    ns_us = spark.sql("SELECT 1 AS id").select(F.unix_micros(return_ns_series("id")).alias("us")).first().us
    assert ns_us == 1_705_276_800_123_456


@pytest.mark.spark(skip_if_jvm=True, reason="Sail Arrow IPC reader for non-Spark physical Arrow temporal types")
@pytest.mark.parametrize("session_timezone", ["America/Los_Angeles"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_sail_non_spark_arrow_temporal_types_wire_normalization(spark, tmp_path: Path) -> None:
    dict_ts = pa.DictionaryArray.from_arrays(
        pa.array([0, 1], type=pa.int32()),
        pa.array([-1, 0], type=pa.timestamp("s", tz="UTC")),
    )
    ree_d64 = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2], type=pa.int32()),
        pa.array([-86_400_000, 86_400_000], type=pa.date64()),
    )
    table = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int32()),
            "ts_s": pa.array([-1, 0], type=pa.timestamp("s", tz="Asia/Tokyo")),
            "ts_ms": pa.array([-1, 0], type=pa.timestamp("ms", tz="UTC")),
            "ts_ns": pa.array([-1, 1_500], type=pa.timestamp("ns", tz="UTC")),
            "ntz_ns": pa.array([-1, 1_500], type=pa.timestamp("ns")),
            "d64": pa.array([-1, 86_400_000], type=pa.date64()),
            "dur_s": pa.array([-1, 2], type=pa.duration("s")),
            "dur_ns": pa.array([-1, 1_500], type=pa.duration("ns")),
            "dict_ts": dict_ts,
            "ree_d64": ree_d64,
        }
    )
    src = write_arrow_file(tmp_path / "arrow_temporal_wire_src", table)
    base_df = spark.read.format("arrow").load(str(src))
    # Uncast nanosecond timestamps are rejected at Spark Connect schema conversion rather than silently truncated.
    with pytest.raises(Exception, match="Nanosecond"):
        _ = base_df.select("ts_ns").schema
    with pytest.raises(Exception, match="Nanosecond"):
        _ = base_df.select("ntz_ns").schema

    df = base_df.select(
        "id",
        "ts_s",
        "ts_ms",
        F.col("ts_ns").cast("timestamp").alias("ts_ns_cast"),
        F.col("ntz_ns").cast("timestamp_ntz").alias("ntz_ns_cast"),
        "d64",
        "dur_s",
        "dur_ns",
        "dict_ts",
        "ree_d64",
    ).orderBy("id")
    raw_table = _raw_wire_table(df)
    assert str(raw_table.schema.field("ts_s").type) == "timestamp[us, tz=America/Los_Angeles]"
    assert str(raw_table.schema.field("ts_ns_cast").type) == "timestamp[us, tz=America/Los_Angeles]"
    assert str(raw_table.schema.field("ntz_ns_cast").type) == "timestamp[us]"
    assert str(raw_table.schema.field("d64").type) == "date32[day]"
    assert str(raw_table.schema.field("dur_s").type) == "duration[us]"
    assert str(raw_table.schema.field("dur_ns").type) == "duration[us]"
    assert str(raw_table.schema.field("dict_ts").type) == "timestamp[us, tz=America/Los_Angeles]"
    assert str(raw_table.schema.field("ree_d64").type) == "date32[day]"
    # Euclidean div_euclid pre-1970 for epoch instants (-1 ns -> -1 us, -1 ms Date64 -> -1 day);
    # signed Duration(Nanosecond) truncates toward zero (-1 ns -> 0 us, 1500 ns -> 1 us).
    assert raw_table.column("ts_ns_cast").cast(pa.int64()).to_pylist() == [-1, 1]
    assert raw_table.column("ntz_ns_cast").cast(pa.int64()).to_pylist() == [-1, 1]
    assert raw_table.column("d64").cast(pa.int32()).to_pylist() == [-1, 1]
    assert raw_table.column("dur_s").cast(pa.int64()).to_pylist() == [-1_000_000, 2_000_000]
    assert raw_table.column("dur_ns").cast(pa.int64()).to_pylist() == [0, 1]
    assert raw_table.column("dict_ts").cast(pa.int64()).to_pylist() == [-1_000_000, 0]
    assert raw_table.column("ree_d64").cast(pa.int32()).to_pylist() == [-1, 1]
    if hasattr(df, "toArrow"):
        out = df.toArrow()
        assert str(out.schema.field("ts_s").type) == "timestamp[us, tz=UTC]"
        assert str(out.schema.field("ts_ns_cast").type) == "timestamp[us, tz=UTC]"
        assert out.column("ts_ns_cast").cast(pa.int64()).to_pylist() == [-1, 1]


@pytest.mark.spark(
    version=">=4.1",
    skip_if_jvm=True,
    reason="PySpark TimeType requires >=4.1; Sail Arrow IPC reader for non-Spark physical Arrow Time32/Time64 types",
)
def test_sail_non_spark_arrow_time_types_wire_normalization(spark, tmp_path: Path) -> None:
    table = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int32()),
            "t32_s": pa.array([0, 3661], type=pa.time32("s")),
            "t32_ms": pa.array([0, 3_661_123], type=pa.time32("ms")),
            "t64_us": pa.array([0, 3_661_123_456], type=pa.time64("us")),
            "t64_ns": pa.array([0, 3_661_000_000_456], type=pa.time64("ns")),
        }
    )
    src = write_arrow_file(tmp_path / "arrow_time_wire_src", table)
    df = spark.read.format("arrow").load(str(src)).orderBy("id")
    # Exercises Arrow -> Spark Connect DataType proto conversion for all 4 Time32/Time64 units.
    assert df.schema["t32_s"].dataType.simpleString() == "time(0)"
    assert df.schema["t32_ms"].dataType.simpleString() == "time(3)"
    assert df.schema["t64_us"].dataType.simpleString() == "time(6)"
    assert df.schema["t64_ns"].dataType.simpleString() == "time(9)"
    raw_table = _raw_wire_table(df)
    assert str(raw_table.schema.field("t32_s").type) == "time64[ns]"
    assert str(raw_table.schema.field("t32_ms").type) == "time64[ns]"
    assert str(raw_table.schema.field("t64_us").type) == "time64[ns]"
    assert str(raw_table.schema.field("t64_ns").type) == "time64[ns]"
    assert raw_table.column("t32_s").cast(pa.int64()).to_pylist() == [0, 3_661_000_000_000]
    assert raw_table.column("t64_us").cast(pa.int64()).to_pylist() == [0, 3_661_123_456_000]
    assert raw_table.column("t64_ns").cast(pa.int64()).to_pylist() == [0, 3_661_000_000_456]


@pytest.mark.parametrize("use_arrow", [False, True])
def test_zero_column_udtf_preserves_row_counts(spark, *, use_arrow: bool) -> None:
    @F.udtf(returnType=StructType(), useArrow=use_arrow)
    class EmitEmptyRows:
        def eval(self, n: int):
            for _ in range(n):
                yield ()

    spark.udtf.register("emit_empty_rows", EmitEmptyRows)
    assert len(spark.sql("SELECT * FROM emit_empty_rows(0)").collect()) == 0
    assert len(spark.sql("SELECT * FROM emit_empty_rows(1)").collect()) == 1
    assert len(spark.sql("SELECT * FROM emit_empty_rows(3)").collect()) == 3
    rows = spark.sql("SELECT k FROM VALUES (0), (2), (1) AS t(k) LATERAL VIEW emit_empty_rows(k)").collect()
    assert sorted(r.k for r in rows) == [1, 2, 2]


def test_spark_connect_raw_wire_preserves_session_timezone_and_large_var_types(spark) -> None:
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    prev_large = spark.conf.get("spark.sql.execution.arrow.useLargeVarTypes", "false")
    try:
        for tz_conf, expected_wire_tz in [
            ("America/Los_Angeles", "America/Los_Angeles"),
            ("IST", "Asia/Kolkata"),
        ]:
            spark.conf.set("spark.sql.session.timeZone", tz_conf)
            spark.conf.set("spark.sql.execution.arrow.useLargeVarTypes", "false")
            df = spark.sql("SELECT timestamp_micros(0) AS ts, 'hi' AS s, X'CAFE' AS b")
            raw = _raw_wire_table(df)
            assert raw.schema.field("ts").type == pa.timestamp("us", tz=expected_wire_tz)
            assert raw.schema.field("s").type == pa.string()
            assert raw.schema.field("b").type == pa.binary()
            if hasattr(df, "toArrow"):
                out = df.toArrow()
                assert out.column("ts").cast(pa.int64()).to_pylist() == [0]

        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        spark.conf.set("spark.sql.execution.arrow.useLargeVarTypes", "true")
        df_large = spark.sql("SELECT timestamp_micros(0) AS ts, 'hi' AS s, X'CAFE' AS b")
        raw_large = _raw_wire_table(df_large)
        assert raw_large.schema.field("ts").type == pa.timestamp("us", tz="America/Los_Angeles")
        assert raw_large.schema.field("s").type == pa.large_string()
        assert raw_large.schema.field("b").type == pa.large_binary()
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)
        spark.conf.set("spark.sql.execution.arrow.useLargeVarTypes", prev_large)
