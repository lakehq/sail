# SPDX-License-Identifier: Apache-2.0

"""Consolidated Arrow physical temporal, encoding, metadata, cast, and window tests.

Covers assertions impossible in SQL BDD:
  1. Chained DataFrame `.cast(...).cast(...)` column-name preservation (dual-engine JVM + Sail).
  2. Non-Spark physical Arrow temporal types (`Timestamp(s/ms/ns)`, `Date64`, `Time32(s/ms)`,
     `Time64(us/ns)`, `Duration(ns)`, `UInt*`, `Float16`, `Decimal256`, `Dictionary`, `REE`,
     `SparseUnion`, `DenseUnion`, `ListView`, `LargeListView`, `Utf8View`, `FixedSizeList`,
     `FixedSizeBinary`) via Sail Arrow IPC reader/writer.
  3. Arrow IPC footer metadata (`sail:time_precision`, `ARROW:extension:*`, `keys_sorted`) and
     3-tier encoding preservation checks (`first_value`, `ORDER BY` output type).
  4. Format-owned CSV/JSON `Dictionary`/`REE` temporal round-trips.
"""

from __future__ import annotations

import datetime
import uuid
from contextlib import contextmanager
from decimal import Decimal
from typing import TYPE_CHECKING

import pyarrow as pa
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
            F.date_trunc("second", "ts_ns").alias("ts_sec"),
            F.date_trunc("hour", "ts_ns").alias("ts_hr"),
            F.date_trunc("second", "ntz_ns").alias("ntz_sec"),
            F.date_trunc("hour", "ntz_ns").alias("ntz_hr"),
        )
    )
    # Downscales to microsecond so Spark Connect schema inspection and collection succeed cleanly.
    assert truncated.schema["ts_sec"].dataType.simpleString() == "timestamp"
    assert truncated.schema["ts_hr"].dataType.simpleString() == "timestamp"
    assert truncated.schema["ntz_sec"].dataType.simpleString() == "timestamp_ntz"
    assert truncated.schema["ntz_hr"].dataType.simpleString() == "timestamp_ntz"
    row = truncated.select(
        F.unix_micros("ts_sec").alias("ts_sec_us"),
        F.unix_micros("ts_hr").alias("ts_hr_us"),
        "ntz_sec",
        "ntz_hr",
    ).first()
    assert row.ts_sec_us == 1_705_281_825_000_000
    assert row.ts_hr_us == 1_705_280_400_000_000
    assert row.ntz_sec == datetime.datetime(2024, 1, 15, 1, 23, 45)  # noqa: DTZ001
    assert row.ntz_hr == datetime.datetime(2024, 1, 15, 1, 0, 0)  # noqa: DTZ001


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

    # Sliced FixedSizeList row offset (formerly Rust to_csv.rs::test_to_csv_fixed_size_list_slice_uses_row_offset).
    sliced_csv = df.filter("id = 1").select(F.to_csv("st_fsl").alias("s")).first().s
    assert sliced_csv == '"[3, 4]"'

    # Parameterized TIMESTAMP(3) & TIMESTAMP_NTZ(9) in from_csv (formerly Rust from_csv.rs test #38).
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

    # Format-owned CSV & JSON write->read round-trips for Dictionary & REE temporal columns under +05:30:45.
    ts_vals = pa.array([0, 1_705_314_030_123_456], type=pa.timestamp("us", tz="UTC"))
    ntz_vals = pa.array([1_705_314_030_123_456, 0], type=pa.timestamp("us"))
    d_vals = pa.array([0, 19_737], type=pa.date32())
    encoded_src = write_arrow_file(
        tmp_path / "encoded_temporal_io_src",
        pa.table(
            {
                "id": pa.array([1, 2], type=pa.int32()),
                "ts_dict": pa.DictionaryArray.from_arrays(pa.array([0, 1], type=pa.int8()), ts_vals),
                "ts_ree": pa.RunEndEncodedArray.from_arrays(pa.array([1, 2], type=pa.int32()), ts_vals),
                "d_dict": pa.DictionaryArray.from_arrays(pa.array([0, 1], type=pa.int8()), d_vals),
                "ntz_ree": pa.RunEndEncodedArray.from_arrays(pa.array([1, 2], type=pa.int32()), ntz_vals),
            }
        ),
    )
    enc_df = spark.read.format("arrow").load(str(encoded_src))
    io_schema = "id INT, ts_dict TIMESTAMP, ts_ree TIMESTAMP, d_dict DATE, ntz_ree TIMESTAMP_NTZ"
    csv_dir = tmp_path / "encoded_csv_out"
    json_dir = tmp_path / "encoded_json_out"
    enc_df.write.format("csv").option("header", "true").save(str(csv_dir))
    enc_df.write.format("json").save(str(json_dir))

    expected_rows = [
        (1, 0, 0, "1970-01-01", "2024-01-15 10:20:30.123456"),
        (2, 1_705_314_030_123_456, 1_705_314_030_123_456, "2024-01-15", "1970-01-01 00:00:00"),
    ]
    for fmt, directory, extra_opts in [
        ("csv", csv_dir, {"header": "true"}),
        ("csv", csv_dir, {"header": "true", "multiLine": "true"}),
        ("json", json_dir, {}),
    ]:
        reader = spark.read.format(fmt).schema(io_schema)
        for key, val in extra_opts.items():
            reader = reader.option(key, val)
        got = (
            reader.load(str(directory))
            .selectExpr(
                "id",
                "unix_micros(ts_dict) AS ts_d",
                "unix_micros(ts_ree) AS ts_r",
                "CAST(d_dict AS STRING) AS d_s",
                "CAST(ntz_ree AS STRING) AS ntz_s",
            )
            .orderBy("id")
            .collect()
        )
        assert [tuple(r) for r in got] == expected_rows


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

        # Timestamp(ns) IN (SELECT TIMESTAMP_NTZ) honors session timezone (Rust type_coercion test #33).
        spark.conf.set("spark.sql.session.timeZone", "+08:00")
        matched = spark.sql(
            "SELECT id FROM arrow_ts_ns_set WHERE ts_ns IN (SELECT TIMESTAMP_NTZ '2020-01-01 20:00:00') ORDER BY id"
        ).collect()
        assert [r.id for r in matched] == [1]


@pytest.mark.spark(skip_if_jvm=True, reason="Sail Arrow IPC metadata and CASE coercion checks")
def test_arrow_time_precision_metadata_and_case_coercion(spark, tmp_path: Path) -> None:
    # 1. Type metadata preserved while top-level column metadata is stripped (Rust metadata.rs tests #11-#12).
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
        assert meta.get(b"sail:time_precision") == b"7"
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

    # 2. CASE WHEN across Arrow temporal types (replaces skipped Rust test_case_result_type_matches_datafusion #24).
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

    # 3. map_zip_with must not mark MapType.keys_sorted = True (Rust map_zip_with.rs test #66).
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

    # 3. LEFT JOIN + UUID -> BINARY + WHERE b.id > 0 (EliminateOuterJoin + SyncExplicitCastFields).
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


@pytest.mark.spark(skip_if_jvm=True, reason="Sail Arrow IPC reader/writer for 3-tier Dict/REE/Union encoding boundary")
def test_arrow_three_tier_encoding_boundary_and_dict_null_keys(spark, tmp_path: Path) -> None:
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

    # 2. GROUP BY / DISTINCT on REE(Int64), ORDER BY Dict(FSB) & REE(Struct), GROUP BY Dict(Bool),
    # Tier-2 window first_value(dict), Tier-3 set ops / VALUES / map_zip_with / operators.
    ree_i64 = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 3], type=pa.int32()),
        pa.array([10, 20], type=pa.int64()),
    )
    ree_st = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2, 3], type=pa.int32()),
        pa.StructArray.from_arrays([pa.array([30, 10, 20], type=pa.int32())], names=["a"]),
    )
    dict_fsb = pa.DictionaryArray.from_arrays(
        pa.array([1, 0, 1], type=pa.int32()),
        pa.array([b"aaaa", b"bbbb"], type=pa.binary(4)),
    )
    dict_bool = pa.DictionaryArray.from_arrays(
        pa.array([0, 1, 0], type=pa.int32()),
        pa.array([True, False], type=pa.bool_()),
    )
    dict_i32 = pa.DictionaryArray.from_arrays(
        pa.array([0, 1, 0], type=pa.int32()),
        pa.array([5, 7], type=pa.int32()),
    )
    dict_str = pa.DictionaryArray.from_arrays(
        pa.array([0, 1, 0], type=pa.int32()),
        pa.array(["alpha", "beta"], type=pa.string()),
    )
    enc_table = pa.table(
        [
            pa.array([1, 2, 3], type=pa.int32()),
            ree_i64,
            ree_st,
            dict_fsb,
            dict_bool,
            dict_i32,
            dict_str,
        ],
        schema=pa.schema(
            [
                pa.field("id", pa.int32(), nullable=False),
                pa.field("ree_i64", ree_i64.type, nullable=False),
                pa.field("ree_st", ree_st.type),
                pa.field("dict_fsb", dict_fsb.type),
                pa.field("dict_bool", dict_bool.type),
                pa.field("dict_i32", dict_i32.type),
                pa.field("dict_str", dict_str.type),
            ]
        ),
    )
    with arrow_temp_views(spark, tmp_path, arrow_tier_t=enc_table):
        assert [
            (r.ree_i64, r.c)
            for r in spark.sql(
                "SELECT ree_i64, COUNT(*) AS c FROM arrow_tier_t GROUP BY ree_i64 ORDER BY ree_i64"
            ).collect()
        ] == [(10, 1), (20, 2)]
        assert [
            r.ree_i64 for r in spark.sql("SELECT DISTINCT ree_i64 FROM arrow_tier_t ORDER BY ree_i64").collect()
        ] == [
            10,
            20,
        ]
        assert [
            (r.dict_bool, r.c)
            for r in spark.sql(
                "SELECT dict_bool, COUNT(*) AS c FROM arrow_tier_t GROUP BY dict_bool ORDER BY dict_bool"
            ).collect()
        ] == [(False, 1), (True, 2)]
        assert [
            bytes(r.dict_fsb) for r in spark.sql("SELECT dict_fsb FROM arrow_tier_t ORDER BY dict_fsb").collect()
        ] == [
            b"aaaa",
            b"bbbb",
            b"bbbb",
        ]

        # ORDER BY on REE(Struct) must preserve the output column's REE physical type.
        sort_out = tmp_path / "ree_struct_sort_out"
        spark.sql("SELECT ree_st FROM arrow_tier_t ORDER BY ree_st").write.format("arrow").save(str(sort_out))
        sort_tbl = _read_arrow(sort_out)
        assert pa.types.is_run_end_encoded(sort_tbl.schema.field("ree_st").type)
        assert [v["a"] for v in sort_tbl.column("ree_st").to_pylist()] == [10, 20, 30]

        # Tier-2 window first_value(dict_str) preserves Dictionary encoding.
        fv_out = tmp_path / "dict_first_value_out"
        (
            spark.table("arrow_tier_t")
            .select(F.first_value("dict_str").over(Window.orderBy("id")).alias("fv"))
            .write.format("arrow")
            .save(str(fv_out))
        )
        assert pa.types.is_dictionary(_read_arrow(fv_out).schema.field("fv").type)

        # Tier-3 binary/set/container operations mixing Dict/REE and plain columns.
        expr_row = spark.sql(
            """
            SELECT
                (dict_i32 = dict_i32) AS eq_ok,
                (dict_i32 + dict_i32) AS add_ok,
                array(ree_i64)[0] AS arr_ree,
                CASE WHEN id = 1 THEN dict_str ELSE 'plain' END AS case_mix,
                COALESCE(dict_str, 'fallback') AS coal_mix,
                arrays_overlap(array(dict_str), array('alpha')) AS ov_mix,
                map(dict_str, ree_i64)['alpha'] AS map_mix,
                map_zip_with(map(dict_str, 1), map('alpha', 2), (k, v1, v2) -> v1 + v2)['alpha'] AS mzw_mix
            FROM arrow_tier_t WHERE id = 1
            """
        ).first()
        assert tuple(expr_row) == (True, 10, 10, "alpha", "alpha", True, 10, 3)

        assert [
            r.v
            for r in spark.sql(
                "SELECT dict_str AS v FROM arrow_tier_t EXCEPT ALL SELECT 'alpha' AS v ORDER BY v"
            ).collect()
        ] == ["alpha", "beta"]
        assert [
            r.v
            for r in spark.sql(
                "SELECT ree_i64 AS v FROM arrow_tier_t INTERSECT ALL SELECT 20L AS v ORDER BY v"
            ).collect()
        ] == [20]
        assert [
            r.v
            for r in spark.sql(
                "SELECT v FROM (SELECT dict_str AS v FROM arrow_tier_t WHERE id = 1 UNION ALL VALUES ('gamma')) ORDER BY v"
            ).collect()
        ] == ["alpha", "gamma"]

        # Dictionary(_, Boolean) predicates on Delta MERGE (UPDATE and DELETE).
        delta_path = tmp_path / "delta_dict_bool_dml"
        delta_tbl = f"delta_dict_bool_{uuid.uuid4().hex[:8]}"
        spark.sql(f"CREATE TABLE {delta_tbl} (id INT, flag BOOLEAN, val INT) USING delta LOCATION '{delta_path}'")
        try:
            spark.sql(f"INSERT INTO {delta_tbl} VALUES (1, true, 10), (2, false, 20), (3, true, 30)")  # noqa: S608
            spark.sql(
                f"MERGE INTO {delta_tbl} t USING arrow_tier_t s ON t.id = s.id "
                "WHEN MATCHED AND s.dict_bool THEN UPDATE SET val = 99"
            )
            assert [
                (r.id, r.val)
                for r in spark.sql(f"SELECT id, val FROM {delta_tbl} ORDER BY id").collect()  # noqa: S608
            ] == [
                (1, 99),
                (2, 20),
                (3, 99),
            ]
            spark.sql(
                f"MERGE INTO {delta_tbl} t USING arrow_tier_t s ON t.id = s.id "
                "WHEN MATCHED AND NOT s.dict_bool THEN DELETE"
            )
            assert [
                (r.id, r.val)
                for r in spark.sql(f"SELECT id, val FROM {delta_tbl} ORDER BY id").collect()  # noqa: S608
            ] == [
                (1, 99),
                (3, 99),
            ]
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {delta_tbl}")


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


@pytest.mark.spark(skip_if_jvm=True, reason="Sail Arrow IPC reader/writer for encoded & sub-unit RANGE windows")
@pytest.mark.parametrize("session_timezone", ["UTC"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_arrow_temporal_and_numeric_range_windows_over_encoded_and_sub_unit(spark, tmp_path: Path) -> None:
    # 1. Co-located temporal RANGE + count + first_value over Dictionary(Timestamp) direct & in TEMP VIEW.
    t0 = 1_704_067_200_000_000  # 2024-01-01 00:00:00 UTC
    dict_ts = pa.DictionaryArray.from_arrays(
        pa.array([0, 0, 1], type=pa.int32()),
        pa.array([t0, t0 + 3_600_000_000], type=pa.timestamp("us", tz="UTC")),
    )
    dict_num = pa.DictionaryArray.from_arrays(
        pa.array([0, 1, 2], type=pa.int32()),
        pa.array([10, 12, 20], type=pa.int64()),
    )
    ree_num = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2, 3], type=pa.int32()),
        pa.array([10, 12, 20], type=pa.int64()),
    )
    # Wide Date64 (~year 50007): 17_545_000 days * 86_400_000 ms/day
    far_d64 = 17_545_000 * 86_400_000
    win_table = pa.table(
        {
            "id": pa.array([1, 2, 3], type=pa.int32()),
            "v": pa.array([10, 20, 40], type=pa.int32()),
            "dict_ts": dict_ts,
            "dict_num": dict_num,
            "ree_num": ree_num,
            "ts_sec": pa.array([0, 1, 3], type=pa.timestamp("s", tz="UTC")),
            "d64_wide": pa.array([far_d64, far_d64 + 86_400_000, far_d64 + 4 * 86_400_000], type=pa.date64()),
        }
    )
    coloc_sql = """
        SELECT
            id,
            sum(v) OVER (
                PARTITION BY dict_ts ORDER BY dict_ts
                RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW
            ) AS range_s,
            count(v) OVER (PARTITION BY dict_ts) AS part_cnt,
            first_value(dict_ts) OVER (PARTITION BY dict_ts ORDER BY dict_ts) AS fv_ts
        FROM arrow_win_t
    """
    with arrow_temp_views(spark, tmp_path, arrow_win_t=win_table):
        spark.sql(f"CREATE OR REPLACE TEMP VIEW arrow_win_v AS {coloc_sql}")
        try:
            for label, query in [
                ("direct", f"{coloc_sql} ORDER BY id"),
                ("view", "SELECT * FROM arrow_win_v ORDER BY id"),
            ]:
                out_dir = tmp_path / f"coloc_{label}_out"
                df = spark.sql(query)
                df.write.format("arrow").save(str(out_dir))
                out_tbl = _read_arrow(out_dir)
                assert pa.types.is_dictionary(out_tbl.schema.field("fv_ts").type), label
                assert [(r.id, r.range_s, r.part_cnt) for r in df.collect()] == [(1, 30, 2), (2, 30, 2), (3, 40, 1)]

            # 2. Numeric RANGE over Dictionary/REE, sub-unit Timestamp(Second) + INTERVAL '1.5' SECOND, wide Date64.
            rows = spark.sql(
                """
                SELECT
                    id,
                    sum(v) OVER (ORDER BY dict_num RANGE BETWEEN 5 PRECEDING AND CURRENT ROW) AS s_dict_num,
                    sum(v) OVER (ORDER BY ree_num RANGE BETWEEN 5 PRECEDING AND CURRENT ROW) AS s_ree_num,
                    sum(v) OVER (
                        ORDER BY ts_sec RANGE BETWEEN INTERVAL '1.5' SECOND PRECEDING AND CURRENT ROW
                    ) AS s_ts_sec,
                    sum(v) OVER (
                        ORDER BY d64_wide RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW
                    ) AS s_d64_wide
                FROM arrow_win_t
                ORDER BY id
                """
            ).collect()
            assert [tuple(r) for r in rows] == [
                (1, 10, 10, 10, 10),
                (2, 30, 30, 30, 30),
                (3, 40, 40, 40, 40),
            ]
        finally:
            spark.catalog.dropTempView("arrow_win_v")
