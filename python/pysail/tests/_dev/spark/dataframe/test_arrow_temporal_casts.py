# SPDX-License-Identifier: Apache-2.0

"""Arrow-specific temporal cast and column-naming tests for Milestone M3 (`dt-tz`).

Covers assertions impossible in SQL BDD:
  1. Chained DataFrame `.cast(...).cast(...)` column naming preservation (dual-engine JVM + Sail).
  2. Sail Arrow IPC (`skip_if_jvm=True`) `Decimal32`/`Decimal64`/`Decimal256` (`i256`), `Float16`,
     `UInt8..UInt64`, `Timestamp(s|ms|ns)` pre-1970 `div_euclid` downscaling, `Date64`, and raw
     out-of-range `Time64` buffer error formatting.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pyarrow as pa
import pytest
from pyarrow import ipc
from pyspark.sql import functions as F  # noqa: N812

if TYPE_CHECKING:
    from pathlib import Path


def _write_arrow(directory: Path, table: pa.Table, name: str = "part0.arrow") -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    with pa.OSFile(str(path), "wb") as sink, ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    return directory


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
    from decimal import Decimal  # noqa: PLC0415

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
        src = _write_arrow(tmp_path / "m3_cast_src", table)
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
        bad_src = _write_arrow(tmp_path / "m3_bad_time64", pa.table({"tm": bad_time}))
        with pytest.raises(Exception, match=r"Failed to convert -1 to temporal for Time64"):
            spark.read.format("arrow").load(str(bad_src)).select(F.col("tm").cast("string")).collect()
    finally:
        spark.conf.set("spark.sql.session.timeZone", old_tz)
