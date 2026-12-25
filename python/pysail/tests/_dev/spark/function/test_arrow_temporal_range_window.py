# SPDX-License-Identifier: Apache-2.0

"""Arrow physical temporal/encoded RANGE window tests, bounded streaming plan checks, and Flight SQL RANGE test."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
from typing import TYPE_CHECKING

import pyarrow as pa
import pytest
from adbc_driver_flightsql import dbapi
from pyarrow import ipc
from pyspark.errors import PySparkException
from pyspark.sql import Window
from pyspark.sql import functions as sf

from pysail.flight import FlightSqlServer
from pysail.testing.spark.utils.common import write_arrow_file

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path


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
        for idx, (view_name, table) in enumerate(tables.items()):
            arrow_dir = tmp_path / f"{view_name}_{idx}"
            write_arrow_file(arrow_dir, table)
            spark.read.format("arrow").load(str(arrow_dir)).createOrReplaceTempView(view_name)
            created.append(view_name)
        yield
    finally:
        for view_name in reversed(created):
            spark.catalog.dropTempView(view_name)


def _read_arrow(directory: Path) -> pa.Table:
    files = sorted(directory.rglob("*.arrow"))
    assert files, f"No .arrow output files written under {directory}"
    tables = []
    for path in files:
        with ipc.open_file(path) as reader:
            t = reader.read_all()
        if t.num_rows > 0:
            tables.append(t)
    if not tables:
        with ipc.open_file(files[0]) as reader:
            return reader.read_all()
    return pa.concat_tables(tables)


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


@pytest.mark.spark(
    skip_if_jvm=True, reason="Sail Arrow IPC physical temporal/time unit coverage & BoundedWindowAggExec"
)
def test_arrow_all_temporal_and_time_units_range_windows_and_bounded_plans(spark, tmp_path: Path) -> None:
    # Covers Timestamp(s|ms|us|ns) LTZ & NTZ across DST, Date32 & Date64, Time32(s|ms) & Time64(us|ns)
    # (including REE-encoded Time), exact sub-unit ceil/floor quantization, and BoundedWindowAggExec plan verification.
    # 2024-03-10 spring-forward in America/Los_Angeles:
    #   2024-03-09 12:00:00 PST (-08:00) = 1709996400 s
    #   2024-03-10 12:00:00 PDT (-07:00) = 1710079200 s (23h later)
    #   2024-03-10 12:30:00 PDT (-07:00) = 1710081000 s (23.5h later -> outside 1 calendar day, inside 24h)
    secs = [1_709_996_400, 1_710_079_200, 1_710_081_000]
    ms = [s * 1_000 for s in secs]
    us = [s * 1_000_000 for s in secs]
    ns = [s * 1_000_000_000 for s in secs]

    ree_tm_ns = pa.RunEndEncodedArray.from_arrays(
        pa.array([2, 3], type=pa.int32()),
        pa.array([9 * 3_600 * 1_000_000_000, 10 * 3_600 * 1_000_000_000], type=pa.time64("ns")),
    )
    all_units_tbl = pa.table(
        {
            "id": pa.array([1, 2, 3], type=pa.int32()),
            "v": pa.array([10, 20, 40], type=pa.int32()),
            "ltz_s": pa.array(secs, type=pa.timestamp("s", tz="UTC")),
            "ltz_ms": pa.array(ms, type=pa.timestamp("ms", tz="UTC")),
            "ltz_us": pa.array(us, type=pa.timestamp("us", tz="UTC")),
            "ltz_ns": pa.array(ns, type=pa.timestamp("ns", tz="UTC")),
            "ntz_s": pa.array([0, 3_600, 7_200], type=pa.timestamp("s")),
            "ntz_ms": pa.array([0, 3_600_000, 7_200_000], type=pa.timestamp("ms")),
            "ntz_us": pa.array([0, 3_600_000_000, 7_200_000_000], type=pa.timestamp("us")),
            "ntz_ns": pa.array([0, 3_600_000_000_000, 7_200_000_000_000], type=pa.timestamp("ns")),
            "d32": pa.array([19_791, 19_792, 19_795], type=pa.date32()),
            "d64": pa.array([19_791 * 86_400_000, 19_792 * 86_400_000, 19_795 * 86_400_000], type=pa.date64()),
            "tm32_s": pa.array([32_400, 32_400, 37_800], type=pa.time32("s")),
            "tm32_ms": pa.array([32_400_000, 32_400_000, 37_800_000], type=pa.time32("ms")),
            "tm64_us": pa.array([32_400_000_000, 32_400_000_000, 37_800_000_000], type=pa.time64("us")),
            "tm64_ns": ree_tm_ns,
        }
    )
    sub_sec_tbl = pa.table(
        {
            "id": pa.array([1, 2, 3, 4], type=pa.int32()),
            "v": pa.array([100, 10, 20, 40], type=pa.int32()),
            "ts_sec": pa.array([-1, 0, 1, 3], type=pa.timestamp("s", tz="UTC")),
        }
    )

    with (
        spark_conf(
            spark, **{"spark.sql.session.timeZone": "America/Los_Angeles", "spark.sql.timeType.enabled": "true"}
        ),
        arrow_temp_views(spark, tmp_path, v_all_units=all_units_tbl, v_sub_sec=sub_sec_tbl),
    ):
        rows = spark.sql(
            """
            SELECT
                id,
                count(*) OVER (ORDER BY ltz_s RANGE BETWEEN CURRENT ROW AND INTERVAL '1' DAY FOLLOWING) AS c_ltz_s,
                count(*) OVER (ORDER BY ltz_ms RANGE BETWEEN CURRENT ROW AND INTERVAL '1' DAY FOLLOWING) AS c_ltz_ms,
                count(*) OVER (ORDER BY ltz_us RANGE BETWEEN CURRENT ROW AND INTERVAL '1' DAY FOLLOWING) AS c_ltz_us,
                count(*) OVER (ORDER BY ltz_ns RANGE BETWEEN CURRENT ROW AND INTERVAL '1' DAY FOLLOWING) AS c_ltz_ns,
                sum(v) OVER (ORDER BY ntz_s RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW) AS s_ntz_s,
                sum(v) OVER (ORDER BY ntz_ms RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW) AS s_ntz_ms,
                sum(v) OVER (ORDER BY ntz_us RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW) AS s_ntz_us,
                sum(v) OVER (ORDER BY ntz_ns RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW) AS s_ntz_ns,
                sum(v) OVER (ORDER BY d32 RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS s_d32,
                sum(v) OVER (ORDER BY d64 RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS s_d64,
                count(*) OVER (ORDER BY tm32_s RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS c_tm32_s,
                count(*) OVER (ORDER BY tm32_ms RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS c_tm32_ms,
                count(*) OVER (ORDER BY tm64_us RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS c_tm64_us,
                count(*) OVER (ORDER BY tm64_ns RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS c_tm64_ns
            FROM v_all_units
            ORDER BY id
            """
        ).collect()
        assert [tuple(r) for r in rows] == [
            (1, 2, 2, 2, 2, 10, 10, 10, 10, 10, 10, 2, 2, 2, 2),
            (2, 2, 2, 2, 2, 30, 30, 30, 30, 30, 30, 2, 2, 2, 2),
            (3, 1, 1, 1, 1, 60, 60, 60, 60, 40, 40, 3, 3, 3, 3),
        ]

        # Exact sub-unit ceil/floor quantization on Timestamp(Second) (`[-1, 0, 1, 3]`):
        # At ts_sec=1, [1 - 1.5, 1] = [-0.5, 1] must exclude ts_sec=-1 (yields 10+20=30, not 130);
        # [t + 0.2s, t + 0.8s] contains no integer second and must be empty (0).
        sub_rows = spark.sql(
            """
            SELECT
                id,
                sum(v) OVER (ORDER BY ts_sec ASC RANGE BETWEEN INTERVAL '1.5' SECOND PRECEDING AND CURRENT ROW) AS s_pre,
                count(*) OVER (
                    ORDER BY ts_sec ASC
                    RANGE BETWEEN INTERVAL '0.2' SECOND FOLLOWING AND INTERVAL '0.8' SECOND FOLLOWING
                ) AS c_between_ticks
            FROM v_sub_sec
            ORDER BY id
            """
        ).collect()
        assert [tuple(r) for r in sub_rows] == [
            (1, 100, 0),
            (2, 110, 0),
            (3, 30, 0),
            (4, 40, 0),
        ]

        # P0-4 physical plan verification: finite-end DST TIMESTAMP_LTZ, Timestamp(Nanosecond), Date64,
        # and Date32 month/day frames all execute in streaming BoundedWindowAggExec (not WindowAggExec),
        # and constant-day Date32 uses zero-copy 4-byte Int32 sort keys without Int64 widening.
        plan_dst = spark.sql(
            """
            EXPLAIN SELECT
                sum(v) OVER (ORDER BY ltz_us RANGE BETWEEN INTERVAL 7 DAYS PRECEDING AND CURRENT ROW) AS s1,
                sum(v) OVER (ORDER BY ltz_ns RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 1 DAY FOLLOWING) AS s2,
                sum(v) OVER (ORDER BY d64 RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) AS s3,
                sum(v) OVER (ORDER BY d32 RANGE BETWEEN INTERVAL '1' MONTH PRECEDING AND CURRENT ROW) AS s4
            FROM v_all_units
            """
        ).first()[0]
        assert "BoundedWindowAggExec" in plan_dst, plan_dst
        assert "\nWindowAggExec" not in plan_dst, plan_dst
        assert " WindowAggExec:" not in plan_dst, plan_dst

        plan_d32 = spark.sql(
            "EXPLAIN SELECT sum(v) OVER (ORDER BY d32 RANGE BETWEEN 7 PRECEDING AND CURRENT ROW) FROM v_all_units"
        ).first()[0]
        assert "BoundedWindowAggExec" in plan_d32, plan_d32
        assert "Int32" in plan_d32, plan_d32
        assert "AS Int64" not in plan_d32, plan_d32

        zero_d32 = spark.sql(
            """
            SELECT id, sum(v) OVER (ORDER BY d32 RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL '0' DAY FOLLOWING)
            FROM v_all_units ORDER BY id
            """
        ).collect()
        assert [tuple(r) for r in zero_d32] == [(1, 10), (2, 30), (3, 70)]


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Sail multi-RecordBatch Arrow IPC streaming memoize & TIMESTAMP_NTZ/Date64 month-clamp pruning test",
)
def test_arrow_multibatch_empty_frame_ranges_memoize_and_month_clamp_slack(spark, tmp_path: Path) -> None:
    """Exercises both P0-Bug-1 (empty frame_ranges batch calling memoize() after prior pruning)
    and P0-Bug-2 (non-monotone <24h month-end clamping on TIMESTAMP_NTZ & Date64 across batch boundaries).
    """

    def us(iso: str) -> int:
        return int(datetime.fromisoformat(iso).replace(tzinfo=timezone.utc).timestamp() * 1_000_000)

    def ms(iso: str) -> int:
        return int(datetime.fromisoformat(iso).replace(tzinfo=timezone.utc).timestamp() * 1_000)

    schema = pa.schema(
        [
            ("id", pa.int32()),
            ("v", pa.int64()),
            ("ntz", pa.timestamp("us")),
            ("d64", pa.date64()),
        ]
    )
    # Batch 0 finalizes rows 1..=4 (lookahead +2 days <= 2023-03-30 23:30), pruning rows 1..=2
    # while retaining row 3 (2023-02-28 08:00) via 24h month-clamp backward slack.
    b0_iso = [
        "2023-01-01T00:00:00",
        "2023-01-15T00:00:00",
        "2023-02-28T08:00:00",
        "2023-03-28T23:00:00",
        "2023-03-30T23:30:00",
    ]
    batch0 = pa.record_batch(
        [
            pa.array([1, 2, 3, 4, 5], type=pa.int32()),
            pa.array([1000, 100, 10, 20, 40], type=pa.int64()),
            pa.array([us(s) for s in b0_iso], type=pa.timestamp("us")),
            pa.array([ms(s) for s in b0_iso], type=pa.date64()),
        ],
        schema=schema,
    )
    # Batch 1 cannot finalize row 5 (needs > 2023-04-01 23:30) or row 6 (needs > 2023-04-02 00:00),
    # producing an EMPTY frame_ranges slice while DataFusion still invokes evaluator.memoize(state).
    batch1 = pa.record_batch(
        [
            pa.array([6], type=pa.int32()),
            pa.array([80], type=pa.int64()),
            pa.array([us("2023-03-31T00:00:00")], type=pa.timestamp("us")),
            pa.array([ms("2023-03-31T00:00:00")], type=pa.date64()),
        ],
        schema=schema,
    )
    # Batch 2 advances past 2023-04-02, finalizing row 5 and row 6 (whose 1-month start target
    # 2023-02-28 00:00 steps 23h earlier than row 4's 2023-02-28 23:00 and must still see row 3 v=10).
    batch2 = pa.record_batch(
        [
            pa.array([7], type=pa.int32()),
            pa.array([1], type=pa.int64()),
            pa.array([us("2023-04-10T00:00:00")], type=pa.timestamp("us")),
            pa.array([ms("2023-04-10T00:00:00")], type=pa.date64()),
        ],
        schema=schema,
    )

    arrow_dir = tmp_path / "multibatch_clamp"
    arrow_dir.mkdir(parents=True, exist_ok=True)
    with ipc.new_file(arrow_dir / "part0.arrow", schema) as writer:
        writer.write_batch(batch0)
        writer.write_batch(batch1)
        writer.write_batch(batch2)

    spark.read.format("arrow").load(str(arrow_dir)).createOrReplaceTempView("v_multibatch_clamp")
    try:
        rows = spark.sql(
            """
            SELECT
                id,
                sum(v) OVER (
                    ORDER BY ntz ASC
                    RANGE BETWEEN INTERVAL 1 MONTH 0 DAYS PRECEDING AND INTERVAL 0 MONTHS 2 DAYS FOLLOWING
                ) AS s_ntz,
                sum(v) OVER (
                    ORDER BY d64 ASC
                    RANGE BETWEEN INTERVAL '1' MONTH PRECEDING AND CURRENT ROW
                ) AS s_d64
            FROM v_multibatch_clamp
            ORDER BY id
            """
        ).collect()
        assert [tuple(r) for r in rows] == [
            (1, 1000, 1000),
            (2, 1100, 1100),
            (3, 10, 10),
            (4, 20, 20),
            (5, 140, 60),
            (6, 150, 150),
            (7, 141, 141),
        ]
    finally:
        spark.catalog.dropTempView("v_multibatch_clamp")


def test_dataframe_range_between_zero_bound_validation(spark) -> None:
    """Verifies Spark Connect Boundary::Value(0) bounds validate order before collapsing to CurrentRow."""
    from pyspark.sql.connect.column import Column
    from pyspark.sql.connect.expressions import Expression

    class RawValueRangeExpr(Expression):
        def __init__(self, inner: Expression, lo: int, hi: int) -> None:
            super().__init__()
            self._inner = inner
            self._lo = lo
            self._hi = hi

        def to_plan(self, session):
            plan = self._inner.to_plan(session)
            plan.window.frame_spec.lower.ClearField("current_row")
            plan.window.frame_spec.lower.value.literal.long = self._lo
            plan.window.frame_spec.upper.ClearField("current_row")
            plan.window.frame_spec.upper.value.literal.long = self._hi
            return plan

    def sum_with_raw_value_bounds(lo: int, hi: int) -> Column:
        base = sf.sum("v").over(Window.orderBy("id").rangeBetween(lo, hi))
        return Column(RawValueRangeExpr(base._expr, lo, hi))  # noqa: SLF001

    df = spark.createDataFrame([(1, 10), (2, 20)], ["id", "v"])
    assert [tuple(r) for r in df.select("id", sum_with_raw_value_bounds(-1, 0)).collect()] == [(1, 10), (2, 30)]
    assert [tuple(r) for r in df.select("id", sum_with_raw_value_bounds(0, 1)).collect()] == [(1, 30), (2, 20)]
    for lo, hi in [(2, 0), (0, -2)]:
        with pytest.raises(PySparkException, match="SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON"):
            df.select(sum_with_raw_value_bounds(lo, hi)).collect()


def test_flight_temporal_range_window_over_dst() -> None:
    """Test native frame-using first_value/last_value over DST temporal RANGE window via Flight SQL."""
    server = FlightSqlServer(ip="127.0.0.1", port=0)
    server.start(background=True)
    host, port = server.listening_address
    conn = dbapi.connect(f"grpc://{host}:{port}")
    try:
        cur = conn.cursor()
        try:
            cur.execute("SET TIME ZONE 'America/Los_Angeles'")
            cur.execute(
                """
                SELECT
                    id,
                    first_value(v) OVER (
                        ORDER BY ts RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW
                    ) AS fv,
                    last_value(v) OVER (
                        ORDER BY ts RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW
                    ) AS lv
                FROM VALUES
                    (1, TIMESTAMP '2024-03-09 12:00:00', 10),
                    (2, TIMESTAMP '2024-03-10 12:00:00', 20),
                    (3, TIMESTAMP '2024-03-11 13:00:00', 30) AS t(id, ts, v)
                ORDER BY id
                """
            )
            assert cur.fetchall() == [(1, 10, 10), (2, 10, 20), (3, 30, 30)]
        finally:
            cur.close()
    finally:
        conn.close()
        server.stop()
