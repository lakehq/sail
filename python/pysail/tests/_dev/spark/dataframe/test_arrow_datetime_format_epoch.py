# SPDX-License-Identifier: Apache-2.0

"""Non-SQL Arrow physical type tests for Milestone M4 format, parse, and epoch functions (`dt-tz`)."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pyarrow as pa
import pytest
from pyarrow import ipc
from pyspark.sql import functions as F  # noqa: N812

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail Arrow IPC reader for non-Spark physical Arrow types")


def _write_arrow(directory: Path, table: pa.Table, name: str = "part0.arrow") -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    with pa.OSFile(str(path), "wb") as sink, ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    return directory


def test_arrow_dictionary_view_and_multi_unit_format_parse_epoch(spark, tmp_path: Path) -> None:
    old_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "Asia/Tokyo")
        dict_strings = pa.DictionaryArray.from_arrays(
            pa.array([0, 1, 0], type=pa.int8()),
            pa.array(["2024-01-15 09:00:00", "1970-01-01 09:00:00"], type=pa.large_string()),
        )
        dict_formats = pa.DictionaryArray.from_arrays(
            pa.array([0, 0, 0], type=pa.int8()),
            pa.array(["yyyy-MM-dd HH:mm:ss"], type=pa.string()),
        )
        table = pa.table(
            {
                "id": pa.array([1, 2, 3], type=pa.int32()),
                "s_dict": dict_strings,
                "fmt_dict": dict_formats,
                "ts_ns": pa.array([0, -1, 1_705_276_800_123_456_789], type=pa.timestamp("ns", tz="UTC")),
                "t32_ms": pa.array([0, 52_200_123, 86_399_999], type=pa.time32("ms")),
                "u16_sec": pa.array([0, 3600, 65535], type=pa.uint16()),
                "u32_sec": pa.array([0, 3600, 86399], type=pa.uint32()),
            }
        )
        src = _write_arrow(tmp_path / "m4_arrow_src", table)
        df = spark.read.format("arrow").load(str(src))
        rows = (
            df.select(
                "id",
                F.unix_seconds(F.to_timestamp(F.col("s_dict"), F.col("fmt_dict"))).alias("parsed_s"),
                F.unix_micros("ts_ns").alias("ns_to_us"),
                F.date_format("t32_ms", "HH:mm:ss.SSS").alias("fmt_t32"),
                F.expr("time_to_millis(time_from_seconds(u16_sec))").alias("u16_tm_ms"),
                F.expr("time_to_millis(time_from_seconds(u32_sec))").alias("u32_tm_ms"),
            )
            .orderBy("id")
            .collect()
        )
        assert [(r.id, r.parsed_s, r.ns_to_us, r.fmt_t32, r.u16_tm_ms, r.u32_tm_ms) for r in rows] == [
            (1, 1_705_276_800, 0, "00:00:00.000", 0, 0),
            (2, 0, -1, "14:30:00.123", 3_600_000, 3_600_000),
            (3, 1_705_276_800, 1_705_276_800_123_456, "23:59:59.999", 65_535_000, 86_399_000),
        ]
    finally:
        spark.conf.set("spark.sql.session.timeZone", old_tz)
