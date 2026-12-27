# SPDX-License-Identifier: Apache-2.0

"""Consolidated Arrow physical temporal, encoding, metadata, and cast tests.

Covers assertions impossible in SQL BDD:
  1. Chained DataFrame `.cast(...).cast(...)` column-name preservation (dual-engine JVM + Sail).
  2. Non-Spark physical Arrow temporal types (`Timestamp(s/ms/ns)`, `Date64`, `Time32(s/ms)`,
     `Time64(us/ns)`, `Duration(s/ms/us/ns)`, `Interval(DayTime)`, `UInt*`, `Float16`,
     `Decimal256`, `Dictionary`, `REE`, `SparseUnion`, `DenseUnion`, `ListView`, `LargeListView`,
     `Utf8View`, `FixedSizeList`, `FixedSizeBinary`) via Sail Arrow IPC reader/writer.
  3. Arrow IPC footer metadata (`SPARK::time::precision`, legacy `sail:time_precision` inbound
     alias, `ARROW:extension:*`, `keys_sorted`) and single-tick preimage / native `Dictionary`
     cast preservation.
"""

from __future__ import annotations

import datetime
import uuid
from contextlib import contextmanager
from decimal import Decimal
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyarrow import ipc
from pyspark.sql import Window
from pyspark.sql import functions as F  # noqa: N812

from pysail.testing.spark.utils.common import write_arrow_file

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

STRIP_META = {
    b"comment": b"strip-me",
    b"PARQUET:field_id": b"9",
    b"delta.columnMapping.id": b"4",
}


def extreme_ts_ns_table() -> pa.Table:
    """Shared extreme Timestamp(ns) fixture reused by Arrow cast and Delta write tests."""
    i64_max = (1 << 63) - 1
    i64_min = -(1 << 63)
    return pa.table(
        {
            "id": pa.array([1], type=pa.int32()),
            "ts_ns_max": pa.array([i64_max - 1000], type=pa.timestamp("ns", tz="UTC")),
            "ts_ns_min": pa.array([i64_min + 1000], type=pa.timestamp("ns", tz="UTC")),
            "ntz_ns_max": pa.array([i64_max - 1000], type=pa.timestamp("ns")),
            "ntz_ns_min": pa.array([i64_min + 1000], type=pa.timestamp("ns")),
        }
    )


@contextmanager
def spark_conf(spark, **settings: str) -> Iterator[None]:
    previous = {key: spark.conf.get(key, None) for key in settings}
    try:
        for key, value in settings.items():
            spark.conf.set(key, value)
        yield
    finally:
        for key, old in previous.items():
            if old is None:
                spark.conf.unset(key)
            else:
                spark.conf.set(key, old)


@contextmanager
def arrow_temp_views(spark, tmp_path: Path, **tables: pa.Table) -> Iterator[None]:
    created: list[str] = []
    try:
        for view_name, table in tables.items():
            src = write_arrow_file(tmp_path / f"view_{view_name}", table)
            spark.read.format("arrow").load(str(src)).createOrReplaceTempView(view_name)
            created.append(view_name)
        yield
    finally:
        for view_name in reversed(created):
            spark.catalog.dropTempView(view_name)


def _read_arrow(directory: Path) -> pa.Table:
    files = sorted(f for f in directory.rglob("*.arrow") if f.is_file())
    assert files, f"No .arrow files written under {directory}"
    tables = []
    for file in files:
        with ipc.open_file(file) as reader:
            tables.append(reader.read_all())
    return pa.concat_tables(tables)


def _non_null_sparse_union(length: int = 2) -> tuple[pa.DataType, pa.Array]:
    union_type = pa.sparse_union(
        [
            pa.field("a", pa.int32(), nullable=False),
            pa.field("b", pa.string(), nullable=False),
        ]
    )
    codes = pa.array([i % 2 for i in range(length)], type=pa.int8())
    arr = pa.Array.from_buffers(
        union_type,
        length,
        [None, codes.buffers()[1]],
        children=[
            pa.array([i + 1 for i in range(length)], type=pa.int32()),
            pa.array([f"v{i}" for i in range(length)], type=pa.string()),
        ],
    )
    return union_type, arr


def test_chained_dataframe_temporal_cast_preserves_column_names(spark) -> None:
    df = spark.range(1).select(
        F.col("id").cast("timestamp").cast("string"),
        F.col("id").cast("timestamp").cast("date").cast("string"),
    )
    assert df.columns == ["id", "id"]


@pytest.mark.spark(skip_if_jvm=True, reason="Sail Arrow IPC reader for non-Spark physical Arrow types")
@pytest.mark.parametrize("session_timezone", ["Asia/Tokyo"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_arrow_temporal_format_parse_epoch_and_extract(spark, tmp_path: Path) -> None:
    dict_strings = pa.DictionaryArray.from_arrays(
        pa.array([0, 1, 0], type=pa.int8()),
        pa.array(["2024-01-15 09:00:00", "1970-01-01 09:00:00"], type=pa.large_string()),
    )
    dict_formats = pa.DictionaryArray.from_arrays(
        pa.array([0, 0, 0], type=pa.int8()),
        pa.array(["yyyy-MM-dd HH:mm:ss"], type=pa.string()),
    )
    # Wide Timestamp(Second): +400,000 years exceeds microsecond i64 range (+-294,247 years).
    wide_sec = 400_000 * 365 * 86_400
    table = pa.table(
        {
            "id": pa.array([1, 2, 3], type=pa.int32()),
            "s_dict": dict_strings,
            "fmt_dict": dict_formats,
            "ts_ns": pa.array([0, -1, 1_705_276_800_123_456_789], type=pa.timestamp("ns", tz="UTC")),
            "ts_ns_sec": pa.array([45_123_456_789, 45_123_456_789, 45_123_456_789], type=pa.timestamp("ns", tz="UTC")),
            "dur_ns": pa.array([45_987_654_321, 45_987_654_321, 45_987_654_321], type=pa.duration("ns")),
            "t32_ms": pa.array([0, 52_200_123, 86_399_999], type=pa.time32("ms")),
            "u16_sec": pa.array([0, 3600, 65535], type=pa.uint16()),
            "u32_sec": pa.array([0, 3600, 86399], type=pa.uint32()),
            "wide": pa.array(
                [{"ts_s": wide_sec}, {"ts_s": wide_sec}, {"ts_s": wide_sec}],
                type=pa.struct([("ts_s", pa.timestamp("s", tz="UTC"))]),
            ),
            "d64": pa.array([86_400_000 * 31, 86_400_000 * 31, 86_400_000 * 31], type=pa.date64()),
        }
    )
    src = write_arrow_file(tmp_path / "arrow_format_epoch_extract", table)
    df = spark.read.format("arrow").load(str(src))
    rows = (
        df.select(
            "id",
            F.unix_seconds(F.to_timestamp(F.col("s_dict"), F.col("fmt_dict"))).alias("parsed_s"),
            F.unix_micros("ts_ns").alias("ns_to_us"),
            F.date_format("t32_ms", "HH:mm:ss.SSS").alias("fmt_t32"),
            F.expr("time_to_millis(time_from_seconds(u16_sec))").alias("u16_tm_ms"),
            F.expr("time_to_millis(time_from_seconds(u32_sec))").alias("u32_tm_ms"),
            F.expr("EXTRACT(SECOND FROM ts_ns_sec)").alias("sec_ts_ns"),
            F.expr("EXTRACT(SECOND FROM dur_ns)").alias("sec_dur_ns"),
            F.expr("EXTRACT(YEAR FROM wide.ts_s) > 399000").alias("wide_year_ok"),
            F.last_day("d64").cast("string").alias("d64_last_day"),
        )
        .orderBy("id")
        .collect()
    )
    assert [(r.id, r.parsed_s, r.ns_to_us, r.fmt_t32, r.u16_tm_ms, r.u32_tm_ms) for r in rows] == [
        (1, 1_705_276_800, 0, "00:00:00.000", 0, 0),
        (2, 0, -1, "14:30:00.123", 3_600_000, 3_600_000),
        (3, 1_705_276_800, 1_705_276_800_123_456, "23:59:59.999", 65_535_000, 86_399_000),
    ]
    assert rows[0].sec_ts_ns == Decimal("45.123456789")
    assert rows[0].sec_dur_ns == Decimal("45.987654321")
    assert rows[0].wide_year_ok is True
    assert rows[0].d64_last_day == "1970-02-28"


@pytest.mark.spark(skip_if_jvm=True, reason="Sail Arrow IPC reader for nanosecond timestamps")
@pytest.mark.parametrize("session_timezone", ["America/Los_Angeles"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_arrow_date_trunc_nanosecond_timestamps(spark, tmp_path: Path) -> None:
    # 2024-01-15 01:23:45.123456789 UTC (2024-01-14 17:23:45.123456789 PST)
    ticks_ns = 1_705_281_825_123_456_789
    src = write_arrow_file(
        tmp_path / "arrow_date_trunc_ns",
        pa.table(
            {
                "ts_ns": pa.array([ticks_ns], type=pa.timestamp("ns", tz="UTC")),
                "ntz_ns": pa.array([ticks_ns], type=pa.timestamp("ns")),
            }
        ),
    )
    truncated = (
        spark.read.format("arrow")
        .load(str(src))
        .select(
            F.date_trunc("microsecond", "ts_ns").alias("ts_us"),
            F.date_trunc("millisecond", "ts_ns").alias("ts_ms"),
            F.date_trunc("second", "ts_ns").alias("ts_sec"),
            F.date_trunc("hour", "ts_ns").alias("ts_hr"),
            F.date_trunc("microsecond", "ntz_ns").alias("ntz_us"),
            F.date_trunc("second", "ntz_ns").alias("ntz_sec"),
            F.date_trunc("hour", "ntz_ns").alias("ntz_hr"),
        )
    )
    out_dir = tmp_path / "arrow_date_trunc_ns_out"
    truncated.write.format("arrow").save(str(out_dir))
    out_tbl = _read_arrow(out_dir)
    assert out_tbl.schema.field("ts_us").type == pa.timestamp("ns", tz="UTC")
    assert out_tbl.schema.field("ts_ms").type == pa.timestamp("ns", tz="UTC")
    assert out_tbl.schema.field("ts_sec").type == pa.timestamp("ns", tz="UTC")
    assert out_tbl.schema.field("ts_hr").type == pa.timestamp("ns", tz="UTC")
    assert out_tbl.schema.field("ntz_us").type == pa.timestamp("ns")
    assert out_tbl.schema.field("ntz_sec").type == pa.timestamp("ns")
    assert out_tbl.schema.field("ntz_hr").type == pa.timestamp("ns")
    assert out_tbl.column("ts_us").cast(pa.int64()).to_pylist() == [1_705_281_825_123_456_000]
    assert out_tbl.column("ts_ms").cast(pa.int64()).to_pylist() == [1_705_281_825_123_000_000]
    assert out_tbl.column("ts_sec").cast(pa.int64()).to_pylist() == [1_705_281_825_000_000_000]
    assert out_tbl.column("ts_hr").cast(pa.int64()).to_pylist() == [1_705_280_400_000_000_000]
    assert out_tbl.column("ntz_us").cast(pa.int64()).to_pylist() == [1_705_281_825_123_456_000]
    assert out_tbl.column("ntz_sec").cast(pa.int64()).to_pylist() == [1_705_281_825_000_000_000]
    assert out_tbl.column("ntz_hr").cast(pa.int64()).to_pylist() == [1_705_280_400_000_000_000]


@pytest.mark.spark(skip_if_jvm=True, reason="Sail Arrow IPC reader/writer for non-Spark physical Arrow types")
@pytest.mark.parametrize("session_timezone", ["+05:30:45"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_arrow_structured_temporal_to_csv_json_xml_and_from_csv(spark, tmp_path: Path) -> None:
    struct_arr = pa.StructArray.from_arrays(
        [
            pa.array([0, 1], type=pa.timestamp("s", tz="UTC")),
            pa.array([123, 456], type=pa.timestamp("ms", tz="UTC")),
            pa.array([123_456_789, 987_654_321], type=pa.timestamp("ns", tz="UTC")),
            pa.array([86_400_000, 172_800_000], type=pa.date64()),
            pa.array([52_205, 52_206], type=pa.time32("s")),
        ],
        names=["ts_s", "ts_ms", "ts_ns", "d", "tm"],
    )
    fsl_struct = pa.StructArray.from_arrays(
        [pa.array([[1, 2], [3, 4]], type=pa.list_(pa.int32(), 2))],
        names=["items"],
    )
    dict_csv = pa.DictionaryArray.from_arrays(
        pa.array([0, 0], type=pa.int8()),
        pa.array(["1970-01-01 05:30:45,1970-01-02,14:30:05"], type=pa.string()),
    )
    src = write_arrow_file(
        tmp_path / "arrow_structured_src",
        pa.table(
            {
                "id": pa.array([0, 1], type=pa.int32()),
                "st": struct_arr,
                "st_fsl": fsl_struct,
                "raw_csv": dict_csv,
            }
        ),
    )
    df = spark.read.format("arrow").load(str(src))
    row = (
        df.filter("id = 0")
        .select(
            F.to_csv("st").alias("csv_out"),
            F.to_json("st").alias("json_out"),
            F.to_xml("st").alias("xml_out"),
            F.expr("unix_seconds(from_csv(raw_csv, 'ts TIMESTAMP, d DATE, tm TIME(0)').ts)").alias("parsed_s"),
        )
        .first()
    )
    assert "1970-01-01T05:30:45.000+05:30:45,1970-01-01T05:30:45.123+05:30:45,1970-01-01T05:30:45.123+05:30:45" in (
        row.csv_out
    )
    assert ",1970-01-02,14:30:05" in row.csv_out
    assert '"tm":"14:30:05"' in row.json_out
    assert "<tm>14:30:05</tm>" in row.xml_out
    assert row.parsed_s == 0

    # Sliced FixedSizeList row offset in to_csv.
    sliced_csv = df.filter("id = 1").select(F.to_csv("st_fsl").alias("s")).first().s
    assert sliced_csv == '"[3, 4]"'

    # Parameterized TIMESTAMP(3) and TIMESTAMP_NTZ(9) in from_csv.
    from_csv_out = tmp_path / "from_csv_ts_prec"
    (
        spark.sql(
            "SELECT p.a AS a, p.b AS b FROM ("
            "SELECT from_csv('2024-01-15 10:20:30.123,2024-01-15 10:20:30.123456789', "
            "'a TIMESTAMP(3), b TIMESTAMP_NTZ(9)') AS p)"
        )
        .write.format("arrow")
        .save(str(from_csv_out))
    )
    parsed_tbl = _read_arrow(from_csv_out)
    assert parsed_tbl.schema.field("a").type == pa.timestamp("ms", tz="UTC")
    assert parsed_tbl.schema.field("b").type == pa.timestamp("ns")
    assert parsed_tbl.column("b").cast(pa.int64()).to_pylist() == [1_705_314_030_123_456_789]


@pytest.mark.spark(skip_if_jvm=True, reason="Sail Arrow IPC reader for non-Spark Arrow numeric & nanosecond types")
@pytest.mark.parametrize("session_timezone", ["UTC"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_arrow_numeric_and_extreme_nanosecond_casts(spark, tmp_path: Path) -> None:
    table = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int32()),
            "u32": pa.array([0, 1_705_320_000], type=pa.uint32()),
            "u64": pa.array([10, 18_446_744_073_709_551_615], type=pa.uint64()),
            "f16": pa.array([1.5, -0.5], type=pa.float16()),
            "d256": pa.array([Decimal("1.500000"), Decimal("-0.000001")], type=pa.decimal256(50, 45)),
        }
    )
    src = write_arrow_file(tmp_path / "arrow_cast_src", table)
    rows = (
        spark.read.format("arrow")
        .load(str(src))
        .select(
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

    # Raw out-of-range Time64 buffers (scalar < 0 and nested List<Time64> >= 24h) raise clean errors.
    for label, ticks, expr, nested in [
        ("bad_time64_scalar", -1, "CAST(tm AS STRING)", False),
        ("bad_time64_nested", 4_294_967_296_000_000, "CAST(tm AS ARRAY<STRING>)", True),
    ]:
        bad_buf = pa.py_buffer(ticks.to_bytes(8, byteorder="little", signed=True))
        bad_time = pa.Array.from_buffers(pa.time64("us"), 1, [None, bad_buf])
        col = pa.ListArray.from_arrays(pa.array([0, 1], type=pa.int32()), bad_time) if nested else bad_time
        bad_src = write_arrow_file(tmp_path / label, pa.table({"tm": col}))
        with pytest.raises(Exception, match=rf"Failed to convert {ticks} to temporal for Time64"):
            spark.read.format("arrow").load(str(bad_src)).selectExpr(expr).collect()

    # Extreme nanosecond timestamps downscale before timezone shift (zero overflow in +-14h zones).
    t_us = int(datetime.datetime(2020, 1, 1, 12, 0, 0, tzinfo=datetime.timezone.utc).timestamp() * 1_000_000)
    in_table = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int32()),
            "ts_ns": pa.array([t_us * 1000, (t_us + 3_600_000_000) * 1000], type=pa.timestamp("ns", tz="UTC")),
        }
    )
    with (
        spark_conf(spark, **{"spark.sql.ansi.enabled": "true"}),
        arrow_temp_views(spark, tmp_path, arrow_ext_ts_ns=extreme_ts_ns_table(), arrow_ts_ns_set=in_table),
    ):
        for tz, expr, expected in [
            ("Pacific/Apia", "CAST(CAST(ts_ns_max AS TIMESTAMP_NTZ) AS STRING)", "2262-04-12 12:47:16.854774"),
            ("America/New_York", "CAST(CAST(ts_ns_min AS TIMESTAMP_NTZ) AS STRING)", "1677-09-20 19:16:41.145225"),
            ("America/New_York", "CAST(CAST(ntz_ns_max AS TIMESTAMP) AS STRING)", "2262-04-11 23:47:16.854774"),
            ("Pacific/Apia", "CAST(CAST(ntz_ns_min AS TIMESTAMP) AS STRING)", "1677-09-21 00:12:43.145225"),
        ]:
            spark.conf.set("spark.sql.session.timeZone", tz)
            assert spark.sql(f"SELECT {expr} AS s FROM arrow_ext_ts_ns").first().s == expected  # noqa: S608

        # Timestamp(ns) IN (SELECT TIMESTAMP_NTZ) honors session timezone.
        spark.conf.set("spark.sql.session.timeZone", "+08:00")
        matched = spark.sql(
            "SELECT id FROM arrow_ts_ns_set WHERE ts_ns IN (SELECT TIMESTAMP_NTZ '2020-01-01 20:00:00') ORDER BY id"
        ).collect()
        assert [r.id for r in matched] == [1]


@pytest.mark.spark(skip_if_jvm=True, reason="Sail Arrow IPC metadata and CASE coercion checks")
def test_arrow_time_precision_metadata_and_case_coercion(spark, tmp_path: Path) -> None:
    # 1. Type metadata preserved while top-level column metadata is stripped.
    u_bytes = uuid.UUID("12345678-1234-5678-1234-567812345678").bytes
    child_field = pa.field("child", pa.int32(), metadata={b"comment": b"keep-child"})
    schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False),
            pa.field("t7", pa.time64("ns"), metadata={b"sail:time_precision": b"7", **STRIP_META}),
            pa.field(
                "u",
                pa.binary(16),
                metadata={
                    b"ARROW:extension:name": b"arrow.uuid",
                    **STRIP_META,
                },
            ),
            pa.field("st", pa.struct([child_field]), metadata=STRIP_META),
        ]
    )
    src = write_arrow_file(
        tmp_path / "arrow_meta_src",
        pa.table(
            [
                pa.array([1, 2], type=pa.int32()),
                pa.array([100, 200], type=pa.time64("ns")),
                pa.array([u_bytes, u_bytes], type=pa.binary(16)),
                pa.StructArray.from_arrays([pa.array([10, 20], type=pa.int32())], fields=[child_field]),
            ],
            schema=schema,
        ),
    )
    w = Window.orderBy("id")
    meta_out = tmp_path / "arrow_meta_out"
    (
        spark.read.format("arrow")
        .load(str(src))
        .select(
            F.coalesce("t7", "t7").alias("t7_c"),
            F.first_value("t7").over(w).alias("t7_w"),
            F.coalesce("u", "u").alias("u_c"),
            F.first_value("u").over(w).alias("u_w"),
            F.coalesce("st", "st").alias("st_c"),
            F.first_value("st").over(w).alias("st_w"),
        )
        .write.format("arrow")
        .save(str(meta_out))
    )
    out = _read_arrow(meta_out)
    for col_name in ("t7_c", "t7_w"):
        meta = out.schema.field(col_name).metadata or {}
        assert meta.get(b"SPARK::time::precision") == b"7"
        assert not (set(meta) & set(STRIP_META))
    for col_name in ("u_c", "u_w"):
        field = out.schema.field(col_name)
        meta = field.metadata or {}
        assert getattr(field.type, "extension_name", None) == "arrow.uuid" or (
            meta.get(b"ARROW:extension:name") == b"arrow.uuid" and meta.get(b"ARROW:extension:metadata") == b"{}"
        )
        assert not (set(meta) & set(STRIP_META))
    st_c_field = out.schema.field("st_c")
    assert not (set(st_c_field.metadata or {}) & set(STRIP_META))
    st_w_field = out.schema.field("st_w")
    assert not (set(st_w_field.metadata or {}) & set(STRIP_META))
    assert (st_w_field.type.field("child").metadata or {}).get(b"comment") == b"keep-child"

    # 2. CASE WHEN across Arrow temporal types.
    case_src = write_arrow_file(
        tmp_path / "arrow_case_src",
        pa.table(
            {
                "flag": pa.array([True, False], type=pa.bool_()),
                "d32": pa.array([1, 2], type=pa.date32()),
                "d64": pa.array([86_400_000, 172_800_000], type=pa.date64()),
                "ts_s": pa.array([1, 2], type=pa.timestamp("s", tz="UTC")),
                "ts_us": pa.array([1_000_000, 2_000_000], type=pa.timestamp("us", tz="UTC")),
                "ntz_ms": pa.array([1_000, 2_000], type=pa.timestamp("ms")),
                "ntz_ns": pa.array([1_000_000_000, 2_000_000_000], type=pa.timestamp("ns")),
                "t32_s": pa.array([1, 2], type=pa.time32("s")),
                "t64_us": pa.array([1_000_000, 2_000_000], type=pa.time64("us")),
            }
        ),
    )
    case_out = tmp_path / "arrow_case_out"
    (
        spark.read.format("arrow")
        .load(str(case_src))
        .selectExpr(
            "CASE WHEN flag THEN d32 ELSE d64 END AS d_res",
            "CASE WHEN flag THEN ts_s ELSE ts_us END AS ts_res",
            "CASE WHEN flag THEN ntz_ms ELSE ntz_ns END AS ntz_res",
            "CASE WHEN flag THEN t32_s ELSE t64_us END AS t_res",
        )
        .write.format("arrow")
        .save(str(case_out))
    )
    case_tbl = _read_arrow(case_out)
    assert case_tbl.schema.field("d_res").type == pa.date64()
    assert case_tbl.schema.field("ts_res").type == pa.timestamp("us", tz="UTC")
    assert case_tbl.schema.field("ntz_res").type == pa.timestamp("ns")
    assert case_tbl.schema.field("t_res").type == pa.time64("us")

    # 3. map_zip_with must not mark MapType.keys_sorted = True.
    mzw_out = tmp_path / "mzw_out"
    (
        spark.sql("SELECT map_zip_with(map(2, 'b', 1, 'a'), map(1, 'x', 3, 'z'), (k, v1, v2) -> concat(v1, v2)) AS m")
        .write.format("arrow")
        .save(str(mzw_out))
    )
    assert _read_arrow(mzw_out).schema.field("m").type.keys_sorted is False


@pytest.mark.spark(skip_if_jvm=True, reason="Sail Arrow IPC reader for union, Float16, REE, and UUID cast invariants")
@pytest.mark.parametrize("session_timezone", ["+05:30"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_arrow_spark_cast_nullability_and_overflow_invariants(spark, tmp_path: Path) -> None:
    # 1. Non-null SparseUnion parent with nullable child -> CAST(... AS STRING) must propagate NULL.
    u_nullable_child = pa.UnionArray.from_sparse(
        pa.array([0, 0], type=pa.int8()),
        [pa.array([1, None], type=pa.int32()), pa.array(["x", "y"], type=pa.string())],
        field_names=["a", "b"],
    )
    u_table = pa.table(
        [
            pa.array([1, 2], type=pa.int32()),
            pa.array(["p", "q"], type=pa.string()),
            u_nullable_child,
        ],
        schema=pa.schema(
            [
                pa.field("id", pa.int32(), nullable=False),
                pa.field("x", pa.string(), nullable=False),
                pa.field("u", u_nullable_child.type, nullable=False),
            ]
        ),
    )

    # 2. Legacy overflow-to-NULL casts in CASE WHEN ... IS NULL.
    i64_max = (1 << 63) - 1
    i64_min = -(1 << 63)
    i32_max = (1 << 31) - 1
    ree_big = pa.RunEndEncodedArray.from_arrays(
        pa.array([1], type=pa.int32()),
        pa.array([1 << 40], type=pa.int64()),
    )
    wide_ts_fields = [
        pa.field("ts_s_huge", pa.timestamp("s", tz="UTC"), nullable=False),
        pa.field("ts_ms_huge", pa.timestamp("ms", tz="UTC"), nullable=False),
    ]
    wide_ts = pa.StructArray.from_arrays(
        [
            pa.array([i64_max // 2], type=pa.timestamp("s", tz="UTC")),
            pa.array([i64_max // 2], type=pa.timestamp("ms", tz="UTC")),
        ],
        fields=wide_ts_fields,
    )
    ov_table = pa.table(
        [
            pa.array([1], type=pa.int32()),
            pa.array([float("nan")], type=pa.float16()),
            pa.array([i32_max], type=pa.date32()),
            wide_ts,
            pa.array([-1_000_000], type=pa.timestamp("us", tz="UTC")),
            ree_big,
            pa.array([i64_max], type=pa.timestamp("us", tz="UTC")),
            pa.array([i64_min], type=pa.timestamp("us")),
        ],
        schema=pa.schema(
            [
                pa.field("id", pa.int32(), nullable=False),
                pa.field("f16_nan", pa.float16(), nullable=False),
                pa.field("d32_max", pa.date32(), nullable=False),
                pa.field("wide_ts", pa.struct(wide_ts_fields), nullable=False),
                pa.field("ts_neg", pa.timestamp("us", tz="UTC"), nullable=False),
                pa.field("ree_big", ree_big.type, nullable=False),
                pa.field("ltz_max", pa.timestamp("us", tz="UTC"), nullable=False),
                pa.field("ntz_min", pa.timestamp("us"), nullable=False),
            ]
        ),
    )

    # 3. LEFT JOIN + UUID -> BINARY + WHERE b.id > 0 (EliminateOuterJoin + SimplifyExpressions cast nullability sync).
    u_bytes = uuid.UUID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee").bytes
    uuid_field = pa.field(
        "u",
        pa.binary(16),
        nullable=False,
        metadata={b"ARROW:extension:name": b"arrow.uuid"},
    )
    lj_table = pa.table(
        [pa.array([1], type=pa.int32()), pa.array([u_bytes], type=pa.binary(16))],
        schema=pa.schema([pa.field("id", pa.int32(), nullable=False), uuid_field]),
    )

    with (
        spark_conf(spark, **{"spark.sql.ansi.enabled": "true"}),
        arrow_temp_views(spark, tmp_path, arrow_u_nc=u_table, arrow_ov_casts=ov_table, arrow_uuid_t=lj_table),
    ):
        u_rows = spark.sql(
            "SELECT id, CAST(u AS STRING) AS s, CAST(u AS STRING) IS NULL AS is_null FROM arrow_u_nc ORDER BY id"
        ).collect()
        assert [(r.id, r.s, r.is_null) for r in u_rows] == [(1, "{a=1}", False), (2, None, True)]
        assert spark.sql("SELECT COUNT(CAST(u AS STRING)) AS cnt FROM arrow_u_nc").first().cnt == 1
        agg_rows = spark.sql(
            """
            SELECT
                CAST(u AS STRING) AS d,
                string_agg(concat(x, s), CAST(u AS STRING)) WITHIN GROUP (ORDER BY s) AS sa
            FROM arrow_u_nc
            CROSS JOIN (VALUES ('1'), ('2')) AS v(s)
            GROUP BY CAST(u AS STRING)
            ORDER BY d NULLS LAST
            """
        ).collect()
        assert [(r.d, r.sa) for r in agg_rows] == [("{a=1}", "p1{a=1}p2"), (None, "q1q2")]
        win_rows = spark.sql(
            """
            SELECT
                id,
                string_agg(x, CAST(u AS STRING)) OVER (
                    ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
                ) AS sa
            FROM arrow_u_nc
            ORDER BY id
            """
        ).collect()
        assert [(r.id, r.sa) for r in win_rows] == [(1, "p{a=1}q"), (2, "pq")]

        spark.conf.set("spark.sql.ansi.enabled", "false")
        ov_row = spark.sql(
            """
            SELECT
                CASE WHEN CAST(f16_nan AS TIMESTAMP) IS NULL THEN 'null' ELSE 'val' END AS c_f16,
                CASE WHEN TRY_CAST(d32_max AS TIMESTAMP_NTZ(9)) IS NULL THEN 'null' ELSE 'val' END AS c_d32_ns,
                CASE WHEN TRY_CAST(wide_ts.ts_s_huge AS DATE) IS NULL THEN 'null' ELSE 'val' END AS c_ts_s_d,
                CASE WHEN TRY_CAST(wide_ts.ts_s_huge AS TIMESTAMP) IS NULL THEN 'null' ELSE 'val' END AS c_ts_s_us,
                CASE WHEN TRY_CAST(wide_ts.ts_ms_huge AS TIMESTAMP) IS NULL THEN 'null' ELSE 'val' END AS c_ts_ms_us,
                CASE WHEN CAST(ts_neg AS UINT32) IS NULL THEN 'null' ELSE 'val' END AS c_ts_u32,
                CASE WHEN CAST(ree_big AS INT) IS NULL THEN 'null' ELSE 'val' END AS c_ree_i32,
                CASE WHEN TRY_CAST(ltz_max AS TIMESTAMP_NTZ) IS NULL THEN 'null' ELSE 'val' END AS c_ltz_ntz,
                CASE WHEN TRY_CAST(ntz_min AS TIMESTAMP) IS NULL THEN 'null' ELSE 'val' END AS c_ntz_ltz
            FROM arrow_ov_casts
            """
        ).first()
        assert tuple(ov_row) == ("null",) * 9

        lj_row = spark.sql(
            "SELECT a.id, CAST(b.u AS BINARY) AS bin_u "
            "FROM arrow_uuid_t a LEFT JOIN arrow_uuid_t b ON a.id = b.id WHERE b.id > 0"
        ).first()
        assert lj_row.id == 1
        assert bytes(lj_row.bin_u) == u_bytes


@pytest.mark.spark(skip_if_jvm=True, reason="Sail Arrow IPC reader/writer for Dict/REE/Union encoding boundary")
def test_arrow_encoding_boundary_and_dict_null_keys(spark, tmp_path: Path) -> None:
    # 1. Dict(Union), Dict(REE), Dict(Struct{r: REE}), Dict(Struct{u: Union}), Dict(FixedSizeList(Union, 2))
    # with NULL keys in both `values.len() < array.len()` and `values.len() >= array.len()` regimes.
    u_nn_type, u_nn2 = _non_null_sparse_union(2)
    _, u_nn4 = _non_null_sparse_union(4)
    ree_nn2 = pa.RunEndEncodedArray.from_arrays(pa.array([1, 2], type=pa.int32()), pa.array([10, 20], type=pa.int64()))
    fsl_u = pa.FixedSizeListArray.from_arrays(u_nn4, type=pa.list_(pa.field("item", u_nn_type, nullable=False), 2))
    for label, indices in [("vals_lt_len", [0, None, 1]), ("vals_ge_len", [0, None])]:
        idx = pa.array(indices, type=pa.int32())
        d_src = write_arrow_file(
            tmp_path / f"dict_null_keys_{label}",
            pa.table(
                {
                    "id": pa.array(range(len(indices)), type=pa.int32()),
                    "d_u": pa.DictionaryArray.from_arrays(idx, u_nn2),
                    "d_r": pa.DictionaryArray.from_arrays(idx, ree_nn2),
                    "d_sr": pa.DictionaryArray.from_arrays(
                        idx,
                        pa.StructArray.from_arrays(
                            [ree_nn2],
                            fields=[pa.field("r", pa.run_end_encoded(pa.int32(), pa.int64()), nullable=False)],
                        ),
                    ),
                    "d_su": pa.DictionaryArray.from_arrays(
                        idx,
                        pa.StructArray.from_arrays([u_nn2], fields=[pa.field("u", u_nn_type, nullable=False)]),
                    ),
                    "d_fu": pa.DictionaryArray.from_arrays(idx, fsl_u),
                }
            ),
        )
        rows = (
            spark.read.format("arrow")
            .load(str(d_src))
            .selectExpr(
                "id",
                "CAST(d_u AS STRING) IS NULL AS u_null",
                "CAST(d_r AS STRING) IS NULL AS r_null",
                "CAST(d_sr AS STRING) IS NULL AS sr_null",
                "CAST(d_su AS STRING) IS NULL AS su_null",
                "CAST(d_fu AS STRING) IS NULL AS fu_null",
            )
            .orderBy("id")
            .collect()
        )
        assert [tuple(r) for r in rows] == [(i, v is None, *(v is None,) * 4) for i, v in enumerate(indices)]


@pytest.mark.spark(
    skip_if_jvm=True, reason="Sail Arrow IPC reader for DenseUnion, ListView, REE(Int16), Dict(UInt16), and Utf8View"
)
@pytest.mark.parametrize("session_timezone", ["+05:30:45"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_arrow_dense_union_list_view_and_encoding_widths(spark, tmp_path: Path) -> None:
    """Covers DenseUnion (temporal arms, nullable child, Dict(DenseUnion)), overlapping/non-monotonic
    ListView/LargeListView, REE(Int16), Dictionary(UInt16), and Utf8View/LargeUtf8 temporal casts."""
    dense_u = pa.UnionArray.from_dense(
        pa.array([0, 1, 0, 0], type=pa.int8()),
        pa.array([0, 0, 1, 2], type=pa.int32()),
        [
            pa.array([0, 3_600_000_000, None], type=pa.timestamp("us", tz="UTC")),
            pa.array([19_737], type=pa.date32()),
        ],
        field_names=["ts", "d"],
    )
    dict_dense = pa.DictionaryArray.from_arrays(pa.array([0, None, 1, 2], type=pa.uint16()), dense_u)

    ts_vals = pa.array([0, 3_600_000_000, 7_200_000_000], type=pa.timestamp("us", tz="UTC"))
    lv_mask = pa.array([False, False, True, False])
    # Non-monotonic and overlapping offsets: [1,2], [0,1], NULL, [0,1,2].
    lv = pa.ListViewArray.from_arrays(
        pa.array([1, 0, 0, 0], type=pa.int32()), pa.array([2, 2, 0, 3], type=pa.int32()), ts_vals, mask=lv_mask
    )
    llv = pa.LargeListViewArray.from_arrays(
        pa.array([1, 0, 0, 0], type=pa.int64()), pa.array([2, 2, 0, 3], type=pa.int64()), ts_vals, mask=lv_mask
    )
    ree_i16 = pa.RunEndEncodedArray.from_arrays(
        pa.array([2, 3, 4], type=pa.int16()),
        pa.array([0, None, 19_737], type=pa.date32()),
    )
    dict_u16_ts = pa.DictionaryArray.from_arrays(pa.array([0, 1, None, 0], type=pa.uint16()), ts_vals)
    utf8_view = pa.array(["1970-01-01 05:30:45", "2024-01-15 00:00:00", None, "1970-01-01"], type=pa.string_view())
    large_utf8 = pa.array(["1970-01-01", "2024-01-15", None, "1970-01-02"], type=pa.large_string())

    src = write_arrow_file(
        tmp_path / "dense_union_listview_src",
        pa.table(
            {
                "id": pa.array([1, 2, 3, 4], type=pa.int32()),
                "du": dense_u,
                "d_du": dict_dense,
                "lv": lv,
                "llv": llv,
                "ree16": ree_i16,
                "du16": dict_u16_ts,
                "sv": utf8_view,
                "ls": large_utf8,
            }
        ),
    )
    rows = (
        spark.read.format("arrow")
        .load(str(src))
        .selectExpr(
            "id",
            "CAST(du AS STRING) AS du_s",
            "CAST(d_du AS STRING) AS d_du_s",
            "CAST(CAST(lv AS ARRAY<STRING>) AS STRING) AS lv_s",
            "CAST(CAST(llv AS ARRAY<STRING>) AS STRING) AS llv_s",
            "CAST(ree16 AS STRING) AS ree16_s",
            "CAST(du16 AS STRING) AS du16_s",
            "unix_seconds(CAST(sv AS TIMESTAMP)) AS sv_ep",
            "CAST(CAST(ls AS DATE) AS STRING) AS ls_d",
        )
        .orderBy("id")
        .collect()
    )
    assert [r.du_s for r in rows] == [
        "{ts=1970-01-01 05:30:45}",
        "{d=2024-01-15}",
        "{ts=1970-01-01 06:30:45}",
        None,
    ]
    assert [r.d_du_s for r in rows] == [
        "{ts=1970-01-01 05:30:45}",
        None,
        "{d=2024-01-15}",
        "{ts=1970-01-01 06:30:45}",
    ]
    expected_lv = [
        "[1970-01-01 06:30:45, 1970-01-01 07:30:45]",
        "[1970-01-01 05:30:45, 1970-01-01 06:30:45]",
        None,
        "[1970-01-01 05:30:45, 1970-01-01 06:30:45, 1970-01-01 07:30:45]",
    ]
    assert [r.lv_s for r in rows] == expected_lv
    assert [r.llv_s for r in rows] == expected_lv
    assert [r.ree16_s for r in rows] == ["1970-01-01", "1970-01-01", None, "2024-01-15"]
    assert [r.du16_s for r in rows] == ["1970-01-01 05:30:45", "1970-01-01 06:30:45", None, "1970-01-01 05:30:45"]
    assert [r.sv_ep for r in rows] == [0, 1_705_256_955, None, -19_845]
    assert [r.ls_d for r in rows] == ["1970-01-01", "2024-01-15", None, "1970-01-02"]


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Sail Arrow IPC reader/writer for physical Arrow Duration(s/ms/us/ns) and Float16",
)
def test_arrow_string_to_all_durations_daytime_interval_and_boolean_float16_casts(spark, tmp_path: Path) -> None:
    import numpy as np

    f16_vals = pa.array(np.array([0.0, 1.5, -2.0], dtype=np.float16))
    bool_vals = pa.array([True, False, None], type=pa.bool_())
    src_table = pa.table(
        {
            "id": pa.array([1, 2, 3], type=pa.int32()),
            "bool_col": bool_vals,
            "ree_bool": pa.RunEndEncodedArray.from_arrays(pa.array([1, 2, 3], type=pa.int32()), bool_vals),
            "f16_col": f16_vals,
            "dict_f16": pa.DictionaryArray.from_arrays(pa.array([0, 1, 2], type=pa.int32()), f16_vals),
        }
    )
    target_dir = tmp_path / "d2_arrow_sink"
    target_dir.mkdir(parents=True, exist_ok=True)
    sink_schema = pa.schema(
        [
            pa.field("id", pa.int32()),
            pa.field("c_dur_s", pa.duration("s")),
            pa.field("c_dur_ms", pa.duration("ms")),
            pa.field("c_dur_us", pa.duration("us")),
            pa.field("c_dur_ns", pa.duration("ns")),
            pa.field("bool_to_f16", pa.float16()),
            pa.field("ree_bool_to_f16", pa.float16()),
            pa.field("f16_to_bool", pa.bool_()),
            pa.field("dict_f16_to_bool", pa.bool_()),
        ]
    )
    seed_arrow = target_dir / "part-seed.arrow"
    with pa.OSFile(str(seed_arrow), "wb") as sink, ipc.new_file(sink, sink_schema) as writer:
        writer.write_table(sink_schema.empty_table())

    with (
        spark_conf(spark, **{"spark.sql.storeAssignmentPolicy": "LEGACY"}),
        arrow_temp_views(spark, tmp_path, arrow_d2_src=src_table),
    ):
        spark.sql("DROP TABLE IF EXISTS reg_d2_arrow_sink")
        spark.sql(f"CREATE TABLE reg_d2_arrow_sink USING arrow LOCATION '{target_dir}'")
        try:
            spark.sql(
                "INSERT INTO reg_d2_arrow_sink "
                "SELECT id, '5 seconds', '5.123 seconds', '5.123456 seconds', '5.123456 seconds', "
                "bool_col, ree_bool, f16_col, dict_f16 FROM arrow_d2_src"
            )
            parts = []
            for af in sorted(target_dir.rglob("*.arrow")):
                with ipc.open_file(af) as reader:
                    t_part = reader.read_all()
                if t_part.num_rows > 0:
                    parts.append(t_part)
            tbl = pa.concat_tables(parts).sort_by("id")
            assert tbl.column("c_dur_s").cast(pa.int64()).to_pylist() == [5, 5, 5]
            assert tbl.column("c_dur_ms").cast(pa.int64()).to_pylist() == [5_123, 5_123, 5_123]
            assert tbl.column("c_dur_us").cast(pa.int64()).to_pylist() == [5_123_456, 5_123_456, 5_123_456]
            assert tbl.column("c_dur_ns").cast(pa.int64()).to_pylist() == [5_123_456_000, 5_123_456_000, 5_123_456_000]
            assert tbl.column("bool_to_f16").to_pylist() == [1.0, 0.0, None]
            assert tbl.column("ree_bool_to_f16").to_pylist() == [1.0, 0.0, None]
            assert tbl.column("f16_to_bool").to_pylist() == [False, True, True]
            assert tbl.column("dict_f16_to_bool").to_pylist() == [False, True, True]
        finally:
            spark.sql("DROP TABLE IF EXISTS reg_d2_arrow_sink")


@pytest.mark.spark(
    skip_if_jvm=True, reason="Sail EXPLAIN physical plan inspection for native Dictionary cast & preimage"
)
def test_dictionary_utf8_infallible_cast_stays_native_and_single_tick_preimage_collapses(spark, tmp_path: Path) -> None:
    dict_utf8 = pa.DictionaryArray.from_arrays(
        pa.array([0, 1, 0], type=pa.int32()),
        pa.array(["alpha", "beta"], type=pa.string()),
    )
    ts_us = pa.array([0, 1_705_314_030_123_456, 3_600_000_000], type=pa.timestamp("us", tz="UTC"))
    pq_path = tmp_path / "dict_preimage_pq"
    pq.write_table(pa.table({"s": dict_utf8, "ts": ts_us}), pq_path)

    df_dict = spark.read.parquet(str(pq_path)).filter("s = 'alpha'")
    plan_dict = df_dict._explain_string()  # noqa: SLF001
    assert "spark_cast" not in plan_dict.lower()
    assert len(df_dict.collect()) == 2

    with spark_conf(spark, **{"spark.sql.session.timeZone": "UTC"}):
        df_ts = spark.read.parquet(str(pq_path)).filter(
            "CAST(ts AS TIMESTAMP_NTZ) = TIMESTAMP_NTZ '1970-01-01 00:00:00'"
        )
        plan_ts = df_ts._explain_string()  # noqa: SLF001
        assert "ts@1 = 0" in plan_ts or "ts_max" in plan_ts
        assert len(df_ts.collect()) == 1


@pytest.mark.spark(skip_if_jvm=True, reason="Sail Arrow IPC reader for Float16 and ListView container casts")
def test_float16_to_string_formatting_matches_across_standalone_and_containers(spark, tmp_path: Path) -> None:
    import numpy as np

    f16_vals = pa.array(np.array([1.0, 1.5, np.inf, -np.inf, np.nan], dtype=np.float16))
    lv_f16 = pa.ListViewArray.from_arrays(
        pa.array([0, 1, 2, 3, 4], type=pa.int32()),
        pa.array([1, 1, 1, 1, 1], type=pa.int32()),
        f16_vals,
    )
    ts_vals = pa.array([0, 0, 0, 0, 0], type=pa.timestamp("us", tz="UTC"))
    tbl = pa.table(
        {
            "id": pa.array([0, 1, 2, 3, 4], type=pa.int32()),
            "f16": f16_vals,
            "lv_f16": lv_f16,
            "ts": ts_vals,
        }
    )
    with (
        spark_conf(spark, **{"spark.sql.session.timeZone": "UTC"}),
        arrow_temp_views(spark, tmp_path, f16_cast_view=tbl),
    ):
        rows = spark.sql(
            """
            SELECT
                id,
                CAST(f16 AS STRING) AS standalone_s,
                CAST(struct(f16, ts) AS STRUCT<f16: STRING, ts: STRING>).f16 AS struct_child_s,
                CAST(lv_f16 AS ARRAY<STRING>)[0] AS list_view_child_s,
                CAST(struct(f16) AS STRING) AS struct_display_s
            FROM f16_cast_view
            ORDER BY id
            """
        ).collect()
        expected = ["1", "1.5", "inf", "-inf", "NaN"]
        assert [r.standalone_s for r in rows] == expected
        assert [r.struct_child_s for r in rows] == expected
        assert [r.list_view_child_s for r in rows] == expected
        assert [r.struct_display_s for r in rows] == [f"{{{v}}}" for v in expected]
