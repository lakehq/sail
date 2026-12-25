# SPDX-License-Identifier: Apache-2.0

"""Regression tests for Arrow physical extract/date_part, nanosecond date_trunc, and date_trunc preimage pushdown."""

from __future__ import annotations

from decimal import Decimal
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyarrow import ipc
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql.types import DecimalType

from pysail.testing.spark.utils.common import is_jvm_spark

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.skipif(
    is_jvm_spark(),
    reason="JVM Spark does not expose physical Arrow IPC reader/writer or DataFusion EXPLAIN",
)


def _write_ipc(path: Path, table: pa.Table) -> Path:
    with ipc.new_file(path, table.schema) as writer:
        writer.write_table(table)
    return path


def _read_arrow_dir(directory: Path) -> pa.Table:
    files = sorted(f for f in directory.rglob("*.arrow") if f.is_file())
    assert files, f"No .arrow files written under {directory}"
    tables = []
    for file in files:
        with ipc.open_file(file) as reader:
            tables.append(reader.read_all())
    return pa.concat_tables(tables)


def test_date_trunc_preserves_nanosecond_timestamp_and_truncates_subminute(spark, tmp_path: Path) -> None:
    # Row 0: 2024-01-15 01:23:45.123456789 UTC (2024-01-14 17:23:45.123456789 PST)
    ns_winter = 1_705_281_825_123_456_789
    # Row 1: 2024-03-10 10:15:20.987654321 UTC (2024-03-10 03:15:20.987654321 PDT, 23h spring-forward day)
    ns_spring = 1_710_065_720_987_654_321
    # Row 2: 2024-11-03 08:45:10.555444333 UTC (2024-11-03 01:45:10.555444333 PDT, first fall-back overlap)
    ns_fall_1 = 1_730_623_510_555_444_333
    # Row 3: 2024-11-03 09:45:10.555444333 UTC (2024-11-03 01:45:10.555444333 PST, second fall-back overlap)
    ns_fall_2 = 1_730_627_110_555_444_333

    src = _write_ipc(
        tmp_path / "date_trunc_ns_in.arrow",
        pa.table(
            {
                "id": pa.array([0, 1, 2, 3], type=pa.int32()),
                "ts_ns": pa.array([ns_winter, ns_spring, ns_fall_1, ns_fall_2], type=pa.timestamp("ns", tz="UTC")),
                "ntz_ns": pa.array([ns_winter, ns_spring, ns_fall_1, ns_fall_2], type=pa.timestamp("ns")),
            }
        ),
    )

    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        df = spark.read.format("arrow").load(str(src))
        out_dir = tmp_path / "date_trunc_ns_out"
        (
            df.select(
                "id",
                F.date_trunc("microsecond", "ts_ns").alias("ts_us"),
                F.date_trunc("millisecond", "ts_ns").alias("ts_ms"),
                F.date_trunc("second", "ts_ns").alias("ts_s"),
                F.date_trunc("minute", "ts_ns").alias("ts_min"),
                F.date_trunc("hour", "ts_ns").alias("ts_hr"),
                F.date_trunc("day", "ts_ns").alias("ts_day"),
                F.date_trunc("microsecond", "ntz_ns").alias("ntz_us"),
                F.date_trunc("millisecond", "ntz_ns").alias("ntz_ms"),
                F.date_trunc("second", "ntz_ns").alias("ntz_s"),
                F.date_trunc("minute", "ntz_ns").alias("ntz_min"),
                F.date_trunc("hour", "ntz_ns").alias("ntz_hr"),
                F.date_trunc("day", "ntz_ns").alias("ntz_day"),
            )
            .orderBy("id")
            .write.format("arrow")
            .save(str(out_dir))
        )

        out = _read_arrow_dir(out_dir).sort_by("id")
        for col_name in ("ts_us", "ts_ms", "ts_s", "ts_min", "ts_hr", "ts_day"):
            assert out.schema.field(col_name).type == pa.timestamp("ns", tz="UTC")
        for col_name in ("ntz_us", "ntz_ms", "ntz_s", "ntz_min", "ntz_hr", "ntz_day"):
            assert out.schema.field(col_name).type == pa.timestamp("ns")

        ts_us = out["ts_us"].cast(pa.int64()).to_pylist()
        ts_ms = out["ts_ms"].cast(pa.int64()).to_pylist()
        ts_s = out["ts_s"].cast(pa.int64()).to_pylist()
        ts_min = out["ts_min"].cast(pa.int64()).to_pylist()
        ts_hr = out["ts_hr"].cast(pa.int64()).to_pylist()
        ts_day = out["ts_day"].cast(pa.int64()).to_pylist()

        assert ts_us[0] == 1_705_281_825_123_456_000
        assert ts_ms[0] == 1_705_281_825_123_000_000
        assert ts_s[0] == 1_705_281_825_000_000_000
        assert ts_min[0] == 1_705_281_780_000_000_000
        assert ts_hr[0] == 1_705_280_400_000_000_000
        # 2024-01-14 00:00:00 PST = 2024-01-14 08:00:00 UTC
        assert ts_day[0] == 1_705_219_200_000_000_000

        # Spring-forward day 2024-03-10 00:00:00 PST = 2024-03-10 08:00:00 UTC
        assert ts_us[1] == 1_710_065_720_987_654_000
        assert ts_day[1] == 1_710_057_600_000_000_000

        # Fall-back overlap: HOUR distinguishes 01:00 PDT vs 01:00 PST; DAY maps both to 2024-11-03 00:00 PDT
        assert ts_hr[2] == 1_730_620_800_000_000_000
        assert ts_hr[3] == 1_730_624_400_000_000_000
        assert ts_day[2] == 1_730_617_200_000_000_000
        assert ts_day[3] == 1_730_617_200_000_000_000

        ntz_us = out["ntz_us"].cast(pa.int64()).to_pylist()
        ntz_ms = out["ntz_ms"].cast(pa.int64()).to_pylist()
        ntz_s = out["ntz_s"].cast(pa.int64()).to_pylist()
        ntz_day = out["ntz_day"].cast(pa.int64()).to_pylist()
        assert ntz_us[0] == 1_705_281_825_123_456_000
        assert ntz_ms[0] == 1_705_281_825_123_000_000
        assert ntz_s[0] == 1_705_281_825_000_000_000
        # 2024-01-15 00:00:00 NTZ
        assert ntz_day[0] == 1_705_276_800_000_000_000
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_extract_second_untagged_foreign_time64_ns_returns_decimal_11_9(spark, tmp_path: Path) -> None:
    # 14:30:45.123456789 in nanoseconds since midnight, with NO field metadata
    ticks_ns = 52_245_123_456_789
    schema = pa.schema([pa.field("tm_ns", pa.time64("ns"))])
    batch = pa.record_batch([pa.array([ticks_ns], type=pa.time64("ns"))], schema=schema)
    ipc_path = tmp_path / "untagged_time64_ns.arrow"
    with ipc.new_file(ipc_path, schema) as writer:
        writer.write_batch(batch)

    df = spark.read.format("arrow").load(str(ipc_path)).selectExpr("EXTRACT(SECOND FROM tm_ns) AS sec")
    assert df.schema["sec"].dataType == DecimalType(11, 9)
    row = df.first()
    assert row is not None
    assert row.sec == Decimal("45.123456789")


def test_date_part_extract_on_dictionary_and_ree(spark, tmp_path: Path) -> None:
    # 2024-01-15 = epoch day 19737 (Monday -> Spark DAYOFWEEK = 2)
    dict_d32 = pa.DictionaryArray.from_arrays(
        pa.array([0, None, 0], type=pa.int32()),
        pa.array([19_737, 0], type=pa.date32()),
    )
    ree_d64 = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2, 3], type=pa.int32()),
        pa.array([19_737 * 86_400_000, None, 19_738 * 86_400_000], type=pa.date64()),
    )
    # 2024-01-15 14:30:45 UTC
    epoch_s = 1_705_329_045
    dict_ts_s = pa.DictionaryArray.from_arrays(
        pa.array([0, None, 0], type=pa.int32()),
        pa.array([epoch_s], type=pa.timestamp("s", tz="UTC")),
    )
    ree_ts_ms = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2, 3], type=pa.int32()),
        pa.array([epoch_s * 1_000 + 250, None, epoch_s * 1_000 + 500], type=pa.timestamp("ms", tz="UTC")),
    )
    dict_ts_us = pa.DictionaryArray.from_arrays(
        pa.array([0, None, 0], type=pa.int32()),
        pa.array([epoch_s * 1_000_000 + 123_456], type=pa.timestamp("us", tz="UTC")),
    )
    ree_ts_ns = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2, 3], type=pa.int32()),
        pa.array(
            [epoch_s * 1_000_000_000 + 123_456_789, None, epoch_s * 1_000_000_000 + 987_654_321],
            type=pa.timestamp("ns", tz="UTC"),
        ),
    )
    # 03:25:45 = 12_345 seconds
    dict_t32_s = pa.DictionaryArray.from_arrays(
        pa.array([0, None, 0], type=pa.int16()),
        pa.array([12_345], type=pa.time32("s")),
    )
    ree_t64_ns = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2, 3], type=pa.int32()),
        pa.array([12_345_123_456_789, None, 12_345_987_654_321], type=pa.time64("ns")),
    )
    # 2 days 05:10:20.500000 = 191_420_500_000 us
    dict_dur_us = pa.DictionaryArray.from_arrays(
        pa.array([0, None, 0], type=pa.int32()),
        pa.array([191_420_500_000], type=pa.duration("us")),
    )

    schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False),
            pa.field("dict_d32", dict_d32.type),
            pa.field("ree_d64", ree_d64.type),
            pa.field("dict_ts_s", dict_ts_s.type),
            pa.field("ree_ts_ms", ree_ts_ms.type),
            pa.field("dict_ts_us", dict_ts_us.type),
            pa.field("ree_ts_ns", ree_ts_ns.type),
            pa.field("dict_t32_s", dict_t32_s.type),
            pa.field("ree_t64_ns", ree_t64_ns.type),
            pa.field("dict_dur_us", dict_dur_us.type),
        ]
    )
    batch = pa.record_batch(
        [
            pa.array([0, 1, 2], type=pa.int32()),
            dict_d32,
            ree_d64,
            dict_ts_s,
            ree_ts_ms,
            dict_ts_us,
            ree_ts_ns,
            dict_t32_s,
            ree_t64_ns,
            dict_dur_us,
        ],
        schema=schema,
    )
    ipc_path = tmp_path / "encoded_extract.arrow"
    with ipc.new_file(ipc_path, schema) as writer:
        writer.write_batch(batch)

    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        df = spark.read.format("arrow").load(str(ipc_path))
        rows = [
            r.asDict()
            for r in df.selectExpr(
                "id",
                "EXTRACT(YEAR FROM dict_d32) AS d32_y",
                "EXTRACT(DAYOFWEEK FROM dict_d32) AS d32_dow",
                "EXTRACT(DAY FROM ree_d64) AS d64_day",
                "EXTRACT(HOUR FROM dict_ts_s) AS ts_s_hr",
                "EXTRACT(SECOND FROM ree_ts_ms) AS ts_ms_sec",
                "EXTRACT(SECOND FROM dict_ts_us) AS ts_us_sec",
                "EXTRACT(SECOND FROM ree_ts_ns) AS ts_ns_sec",
                "EXTRACT(MINUTE FROM dict_t32_s) AS t32_min",
                "EXTRACT(SECOND FROM ree_t64_ns) AS t64_ns_sec",
                "EXTRACT(HOUR FROM dict_dur_us) AS dur_hr",
            )
            .orderBy("id")
            .collect()
        ]
        assert rows == [
            {
                "id": 0,
                "d32_y": 2024,
                "d32_dow": 2,
                "d64_day": 15,
                "ts_s_hr": 14,
                "ts_ms_sec": Decimal("45.250000"),
                "ts_us_sec": Decimal("45.123456"),
                "ts_ns_sec": Decimal("45.123456789"),
                "t32_min": 25,
                "t64_ns_sec": Decimal("45.123456789"),
                "dur_hr": 5,
            },
            {
                "id": 1,
                "d32_y": None,
                "d32_dow": None,
                "d64_day": None,
                "ts_s_hr": None,
                "ts_ms_sec": None,
                "ts_us_sec": None,
                "ts_ns_sec": None,
                "t32_min": None,
                "t64_ns_sec": None,
                "dur_hr": None,
            },
            {
                "id": 2,
                "d32_y": 2024,
                "d32_dow": 2,
                "d64_day": 16,
                "ts_s_hr": 14,
                "ts_ms_sec": Decimal("45.500000"),
                "ts_us_sec": Decimal("45.123456"),
                "ts_ns_sec": Decimal("45.987654321"),
                "t32_min": 25,
                "t64_ns_sec": Decimal("45.987654321"),
                "dur_hr": 5,
            },
        ]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_date_trunc_preimage_pushdown(spark, tmp_path: Path) -> None:
    # Under America/Los_Angeles, 2024-03-10 is a 23-hour DST spring-forward day:
    #   start = 2024-03-10 00:00:00-08:00 = 1_710_057_600_000_000 us UTC
    #   end   = 2024-03-11 00:00:00-07:00 = 1_710_140_400_000_000 us UTC (82,800 s = 23 h later!)
    pq_path = tmp_path / "dst_date_trunc.parquet"
    table = pa.table(
        {
            "id": pa.array([1, 2, 3, 4], type=pa.int32()),
            "ts": pa.array(
                [
                    1_710_057_599_999_999,  # 2024-03-09 23:59:59.999999 PST (row group 0)
                    1_710_057_600_000_000,  # 2024-03-10 00:00:00.000000 PST (row group 0)
                    1_710_140_399_999_999,  # 2024-03-10 23:59:59.999999 PDT (row group 1)
                    1_710_140_400_000_000,  # 2024-03-11 00:00:00.000000 PDT (row group 1)
                ],
                type=pa.timestamp("us", tz="UTC"),
            ),
        }
    )
    pq.write_table(table, pq_path, row_group_size=2)

    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        spark.read.parquet(str(pq_path)).createOrReplaceTempView("pq_dst")

        query = "SELECT id FROM pq_dst WHERE date_trunc('day', ts) = TIMESTAMP '2024-03-10 00:00:00' ORDER BY id"
        explain_rows = spark.sql(f"EXPLAIN {query}").collect()
        plan_text = "\n".join(str(r[0]) for r in explain_rows)
        assert "DataSourceExec" in plan_text
        assert "date_trunc(" not in plan_text
        assert "pruning_predicate=" in plan_text
        # Verify both 23-hour DST endpoints (1710057600000000 / 2024-03-10T08:00:00 and
        # 1710140400000000 / 2024-03-11T07:00:00) appear in the pushed scan predicate.
        assert ("1710057600000000" in plan_text) or (
            "2024-03-10T08:00:00" in plan_text or "2024-03-10 00:00:00" in plan_text
        )
        assert ("1710140400000000" in plan_text) or (
            "2024-03-11T07:00:00" in plan_text or "2024-03-11 00:00:00" in plan_text
        )

        ids = [r.id for r in spark.sql(query).collect()]
        assert ids == [2, 3]
    finally:
        spark.sql("DROP VIEW IF EXISTS pq_dst")
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_try_add_sub_foreign_date64_overflow_and_foreign_tz_interval(spark, tmp_path: Path) -> None:
    i64_max = (1 << 63) - 1
    i64_min = -(1 << 63)
    src = _write_ipc(
        tmp_path / "foreign_date64_tz.arrow",
        pa.table(
            {
                "id": pa.array([0, 1, 2], type=pa.int32()),
                "d64": pa.array([i64_max, i64_min, 19_797 * 86_400_000], type=pa.date64()),
                "ts_z": pa.array(
                    [1_710_500_000_000_000, 1_710_500_000_000_000, 1_710_500_000_000_000],
                    type=pa.timestamp("us", tz="Z"),
                ),
                "ts_submin": pa.array(
                    [1_710_500_000_000_000, 1_710_500_000_000_000, 1_710_500_000_000_000],
                    type=pa.timestamp("us", tz="+05:30:45"),
                ),
            }
        ),
    )
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        df = spark.read.format("arrow").load(str(src))
        rows = [
            r.asDict()
            for r in df.selectExpr(
                "id",
                "CAST(try_add(d64, 1) AS STRING) AS add_d64",
                "CAST(try_add(1, d64) AS STRING) AS commuted_add_d64",
                "CAST(try_subtract(d64, 1) AS STRING) AS sub_d64",
                "unix_micros(ts_z + INTERVAL '1' HOUR) AS z_plus_hr",
                "unix_micros(ts_submin + INTERVAL '1' HOUR) AS submin_plus_hr",
            )
            .orderBy("id")
            .collect()
        ]
        assert rows == [
            {
                "id": 0,
                "add_d64": None,
                "commuted_add_d64": None,
                "sub_d64": None,
                "z_plus_hr": 1_710_503_600_000_000,
                "submin_plus_hr": 1_710_503_600_000_000,
            },
            {
                "id": 1,
                "add_d64": None,
                "commuted_add_d64": None,
                "sub_d64": None,
                "z_plus_hr": 1_710_503_600_000_000,
                "submin_plus_hr": 1_710_503_600_000_000,
            },
            {
                "id": 2,
                "add_d64": "2024-03-16",
                "commuted_add_d64": "2024-03-16",
                "sub_d64": "2024-03-14",
                "z_plus_hr": 1_710_503_600_000_000,
                "submin_plus_hr": 1_710_503_600_000_000,
            },
        ]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)
