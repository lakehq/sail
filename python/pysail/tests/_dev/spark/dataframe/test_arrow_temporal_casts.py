# SPDX-License-Identifier: Apache-2.0

"""Arrow-specific temporal cast and column-naming tests.

Covers assertions impossible in SQL BDD:
  1. Chained DataFrame `.cast(...).cast(...)` column naming preservation (dual-engine JVM + Sail).
  2. Sail Arrow IPC (`skip_if_jvm=True`) `Decimal256`, `Float16`, `UInt32`, `UInt64`, and raw
     out-of-range `Time64` buffer error formatting.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pyarrow as pa
import pytest
from pyspark.sql import functions as F  # noqa: N812

from pysail.tests._dev.spark.utils.arrow_ipc import write_arrow_table

if TYPE_CHECKING:
    from pathlib import Path


def test_chained_dataframe_temporal_cast_preserves_column_names(spark) -> None:
    df = spark.range(1).select(
        F.col("id").cast("timestamp").cast("string"),
        F.col("id").cast("timestamp").cast("date").cast("string"),
    )
    assert df.columns == ["id", "id"]
    sql_df = spark.sql(
        "SELECT CAST(CAST(id AS TIMESTAMP) AS STRING), CAST(CAST(CAST(id AS TIMESTAMP) AS DATE) AS STRING) FROM range(1)"
    )
    assert sql_df.columns == [
        "CAST(CAST(id AS TIMESTAMP) AS STRING)",
        "CAST(CAST(CAST(id AS TIMESTAMP) AS DATE) AS STRING)",
    ]


@pytest.mark.spark(skip_if_jvm=True, reason="Sail Arrow IPC reader/writer for non-Spark Arrow types")
def test_arrow_decimal256_uint_float16_and_out_of_range_time64_casts(spark, tmp_path: Path) -> None:
    from decimal import Decimal

    old_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        table = pa.table(
            {
                "id": pa.array([1, 2], type=pa.int32()),
                "u32": pa.array([0, 1_705_320_000], type=pa.uint32()),
                "u64": pa.array([10, 18_446_744_073_709_551_615], type=pa.uint64()),
                "f16": pa.array([1.5, -0.5], type=pa.float16()),
                "d256": pa.array([Decimal("1.500000"), Decimal("-0.000001")], type=pa.decimal256(50, 45)),
            }
        )
        src = write_arrow_table(tmp_path / "arrow_cast_src", table)
        df = spark.read.format("arrow").load(str(src))
        rows = (
            df.select(
                "id",
                F.unix_micros(F.col("u32").cast("timestamp")).alias("u32_us"),
                F.unix_micros(F.col("u64").cast("timestamp")).alias("u64_sat_us"),
                F.unix_micros(F.col("f16").cast("timestamp")).alias("f16_us"),
                F.unix_micros(F.col("d256").cast("timestamp")).alias("d256_us"),
            )
            .orderBy("id")
            .collect()
        )
        assert rows[0].u32_us == 0
        assert rows[1].u32_us == 1_705_320_000_000_000
        assert rows[1].u64_sat_us == 9_223_372_036_854_775_807
        assert rows[0].f16_us == 1_500_000
        assert rows[0].d256_us == 1_500_000
        assert rows[1].d256_us == -1

        # Raw out-of-range Time64 buffer (< 0) cast to string must raise clean Time64 error without panic
        bad_buf = pa.py_buffer((-1).to_bytes(8, byteorder="little", signed=True))
        bad_time = pa.Array.from_buffers(pa.time64("us"), 1, [None, bad_buf])
        bad_src = write_arrow_table(tmp_path / "bad_time64_src", pa.table({"tm": bad_time}))
        with pytest.raises(Exception, match=r"Failed to convert -1 to temporal for Time64"):
            spark.read.format("arrow").load(str(bad_src)).select(F.col("tm").cast("string")).collect()
    finally:
        spark.conf.set("spark.sql.session.timeZone", old_tz)


@pytest.mark.spark(skip_if_jvm=True, reason="Sail Arrow IPC reader for nanosecond timestamps")
def test_arrow_extreme_nanosecond_timezone_casts_and_non_utc_exists_count_bug(spark, tmp_path: Path) -> None:
    import datetime

    i64_max = (1 << 63) - 1
    i64_min = -(1 << 63)
    old_tz = spark.conf.get("spark.sql.session.timeZone")
    old_ansi = spark.conf.get("spark.sql.ansi.enabled")
    try:
        spark.conf.set("spark.sql.ansi.enabled", "true")
        ext_tbl = pa.table(
            {
                "seq": pa.array([0], type=pa.int32()),
                "ts_ns_max": pa.array([i64_max - 1000], type=pa.timestamp("ns", tz="UTC")),
                "ts_ns_min": pa.array([i64_min + 1000], type=pa.timestamp("ns", tz="UTC")),
                "ntz_ns_max": pa.array([i64_max - 1000], type=pa.timestamp("ns")),
                "ntz_ns_min": pa.array([i64_min + 1000], type=pa.timestamp("ns")),
            }
        )
        ext_src = write_arrow_table(tmp_path / "extreme_ts_ns", ext_tbl)
        spark.read.format("arrow").load(str(ext_src)).createOrReplaceTempView("arrow_ext_ts_ns")

        for tz, expr, expected in [
            ("Pacific/Apia", "CAST(CAST(ts_ns_max AS TIMESTAMP_NTZ) AS STRING)", "2262-04-12 12:47:16.854774"),
            ("America/New_York", "CAST(CAST(ts_ns_min AS TIMESTAMP_NTZ) AS STRING)", "1677-09-20 19:16:41.145225"),
            ("America/New_York", "CAST(CAST(ntz_ns_max AS TIMESTAMP) AS STRING)", "2262-04-11 23:47:16.854774"),
            ("Pacific/Apia", "CAST(CAST(ntz_ns_min AS TIMESTAMP) AS STRING)", "1677-09-21 00:12:43.145225"),
        ]:
            spark.conf.set("spark.sql.session.timeZone", tz)
            got = spark.sql(f"SELECT {expr} AS s FROM arrow_ext_ts_ns").first().s  # noqa: S608
            assert got == expected

        t1_us = int(datetime.datetime(2020, 1, 1, 12, 0, 0, tzinfo=datetime.timezone.utc).timestamp() * 1_000_000)
        t2_us = int(datetime.datetime(2020, 1, 2, 12, 0, 0, tzinfo=datetime.timezone.utc).timestamp() * 1_000_000)
        ts_ns_plain = pa.array(
            [t1_us * 1000, t1_us * 1000 + 500, t2_us * 1000, None], type=pa.timestamp("ns", tz="UTC")
        )
        ts_ns_dict = pa.DictionaryArray.from_arrays(
            pa.array([0, 1, 2, None], type=pa.int32()),
            pa.array([t1_us * 1000, t1_us * 1000 + 500, t2_us * 1000], type=pa.timestamp("ns", tz="UTC")),
        )
        ts_ns_ree = pa.RunEndEncodedArray.from_arrays(pa.array([1, 2, 3, 4], type=pa.int32()), ts_ns_plain)
        cb_src = write_arrow_table(
            tmp_path / "cb_ts_ns",
            pa.table({"ts_p": ts_ns_plain, "ts_d": ts_ns_dict, "ts_r": ts_ns_ree}),
        )
        spark.read.format("arrow").load(str(cb_src)).createOrReplaceTempView("arrow_cb_ts_ns")

        for tz, t1, t2, t3 in [
            ("America/New_York", "2020-01-01 07:00:00", "2020-01-02 07:00:00", "2020-01-03 07:00:00"),
            ("+05:30", "2020-01-01 17:30:00", "2020-01-02 17:30:00", "2020-01-03 17:30:00"),
        ]:
            spark.conf.set("spark.sql.session.timeZone", tz)
            outer_cte = f"""
                WITH o(id, ntz) AS (
                  VALUES
                    (0, TIMESTAMP_NTZ '{t1}'),
                    (1, TIMESTAMP_NTZ '{t2}'),
                    (2, TIMESTAMP_NTZ '{t3}'),
                    (3, CAST(NULL AS TIMESTAMP_NTZ))
                )
            """
            for col in ("ts_p", "ts_d", "ts_r"):
                hav0_sql = (
                    f"{outer_cte} SELECT o.id FROM o WHERE EXISTS ("  # noqa: S608
                    f"SELECT 1 FROM arrow_cb_ts_ns i WHERE CAST(i.{col} AS TIMESTAMP_NTZ) = o.ntz HAVING COUNT(*) = 0"
                    f") ORDER BY o.id"
                )
                selcnt_sql = (
                    f"{outer_cte} SELECT o.id FROM o WHERE EXISTS ("  # noqa: S608
                    f"SELECT COUNT(*) FROM arrow_cb_ts_ns i WHERE CAST(i.{col} AS TIMESTAMP_NTZ) = o.ntz"
                    f") ORDER BY o.id"
                )
                not_hav0_sql = (
                    f"{outer_cte} SELECT o.id FROM o WHERE NOT EXISTS ("  # noqa: S608
                    f"SELECT 1 FROM arrow_cb_ts_ns i WHERE CAST(i.{col} AS TIMESTAMP_NTZ) = o.ntz HAVING COUNT(*) = 0"
                    f") ORDER BY o.id"
                )
                assert [r.id for r in spark.sql(hav0_sql).collect()] == [2, 3]
                assert [r.id for r in spark.sql(selcnt_sql).collect()] == [0, 1, 2, 3]
                assert [r.id for r in spark.sql(not_hav0_sql).collect()] == [0, 1]
    finally:
        spark.conf.set("spark.sql.session.timeZone", old_tz)
        spark.conf.set("spark.sql.ansi.enabled", old_ansi)
        spark.catalog.dropTempView("arrow_ext_ts_ns")
        spark.catalog.dropTempView("arrow_cb_ts_ns")
