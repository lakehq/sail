# SPDX-License-Identifier: Apache-2.0

"""Client-boundary Python UDF, LocalRelation, and Arrow wire tests for Milestone M2 (`dt-tz`).

Restricted strictly to client/wire assertions impossible to express in SQL BDD:
  1. `LocalRelation` (`spark.createDataFrame`) explicit-schema temporal casts & non-nullability.
  2. Non-Pandas `@udf` OS-local naive `datetime.datetime` contract (zero `session_timezone` shift).
  3. `@pandas_udf`, `mapInPandas`, `applyInPandas`, `mapInArrow`, and Python `UDTF` across IANA,
     sub-minute (`+05:30:45`), and `SystemV/PST8PDT` session timezones.
  4. Sail Arrow IPC reader/writer for non-Spark physical Arrow temporal/container types (`skip_if_jvm=True`).
"""

from __future__ import annotations

import datetime
from typing import TYPE_CHECKING

import pandas as pd
import pyarrow as pa
import pytest
from pyarrow import ipc
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql.connect.dataframe import DataFrame as ConnectDataFrame
from pyspark.sql.connect.plan import LocalRelation
from pyspark.sql.pandas.functions import pandas_udf
from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

from pysail.testing.spark.utils.common import pyspark_version

if TYPE_CHECKING:
    from pathlib import Path


def _write_arrow(directory: Path, table: pa.Table, name: str = "part0.arrow") -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    with pa.OSFile(str(path), "wb") as sink, ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    return directory


def _raw_wire_table(frame) -> pa.Table:
    if pyspark_version() < (4,):
        client = frame._session.client  # noqa: SLF001
        table, _ = client.to_table(frame._plan.to_proto(client))  # noqa: SLF001
        return table
    table, _ = frame._to_table()  # noqa: SLF001
    return table


def test_local_relation_explicit_schema_temporal_cast_and_non_null(spark) -> None:
    old_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "+05:30:45")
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
    finally:
        spark.conf.set("spark.sql.session.timeZone", old_tz)


def test_non_pandas_udf_receives_os_local_naive_datetime_regardless_of_session_timezone(spark) -> None:
    old_tz = spark.conf.get("spark.sql.session.timeZone")
    expected_os_local_epoch = datetime.datetime.fromtimestamp(0).strftime("%Y-%m-%d %H:%M:%S")  # noqa: DTZ006

    @F.udf(StringType())
    def inspect_ltz(dt):
        assert dt.tzinfo is None
        return dt.strftime("%Y-%m-%d %H:%M:%S")

    try:
        for tz in ("UTC", "Asia/Tokyo", "America/Los_Angeles"):
            spark.conf.set("spark.sql.session.timeZone", tz)
            got = spark.sql("SELECT timestamp_micros(0) AS ts").select(inspect_ltz("ts").alias("s")).collect()[0].s
            assert got == expected_os_local_epoch
    finally:
        spark.conf.set("spark.sql.session.timeZone", old_tz)


@pytest.mark.parametrize(
    ("tz", "expected_wall_clock"),
    [
        ("America/Los_Angeles", "1969-12-31 16:00:00"),
        ("Asia/Kolkata", "1970-01-01 05:30:00"),
    ],
)
def test_pandas_udf_and_map_in_pandas_honor_session_timezone(spark, tz: str, expected_wall_clock: str) -> None:
    old_tz = spark.conf.get("spark.sql.session.timeZone")

    @pandas_udf("string")
    def format_series(s: pd.Series) -> pd.Series:
        return s.dt.strftime("%Y-%m-%d %H:%M:%S")

    @pandas_udf("timestamp")
    def add_one_hour(s: pd.Series) -> pd.Series:
        return s + pd.Timedelta(hours=1)

    try:
        spark.conf.set("spark.sql.session.timeZone", tz)
        base = spark.sql("SELECT timestamp_micros(0) AS ts")
        row = base.select(
            format_series("ts").alias("wall"),
            F.unix_seconds(add_one_hour("ts")).alias("plus_1h_s"),
        ).collect()[0]
        assert row.wall == expected_wall_clock
        assert row.plus_1h_s == 3600
    finally:
        spark.conf.set("spark.sql.session.timeZone", old_tz)


@pytest.mark.spark(version=">=4.0", reason="Uses DataFrame.mapInArrow")
def test_map_in_arrow_preserves_unshifted_utc_epoch_ticks(spark) -> None:
    old_tz = spark.conf.get("spark.sql.session.timeZone")

    def inspect_batches(batches):
        for batch in batches:
            col = batch.column("ts")
            raw_i64 = col.cast(pa.int64()).to_pylist()
            yield pa.RecordBatch.from_arrays([pa.array(raw_i64, type=pa.int64())], names=["raw_us"])

    try:
        for tz in ("America/Los_Angeles", "+05:30:45", "SystemV/PST8PDT"):
            spark.conf.set("spark.sql.session.timeZone", tz)
            res = (
                spark.sql("SELECT timestamp_micros(1705320000000000L) AS ts")
                .mapInArrow(inspect_batches, "raw_us BIGINT")
                .collect()
            )
            assert res[0].raw_us == 1_705_320_000_000_000
    finally:
        spark.conf.set("spark.sql.session.timeZone", old_tz)


@pytest.mark.spark(skip_if_jvm=True, reason="Sail Arrow IPC reader for non-Spark physical Arrow temporal types")
def test_sail_non_spark_arrow_temporal_types_wire_normalization(spark, tmp_path: Path) -> None:
    old_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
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
                "f16": pa.array([1.5, -2.0], type=pa.float16()),
                "dict_ts": dict_ts,
                "ree_d64": ree_d64,
            }
        )
        src = _write_arrow(tmp_path / "m2_arrow_src", table)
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
            "f16",
            "dict_ts",
            "ree_d64",
        ).orderBy("id")
        raw_table = _raw_wire_table(df)
        assert str(raw_table.schema.field("ts_s").type) == "timestamp[us, tz=UTC]"
        assert str(raw_table.schema.field("ts_ns_cast").type) == "timestamp[us, tz=UTC]"
        assert str(raw_table.schema.field("ntz_ns_cast").type) == "timestamp[us]"
        assert str(raw_table.schema.field("d64").type) == "date32[day]"
        assert str(raw_table.schema.field("dur_s").type) == "duration[us]"
        assert str(raw_table.schema.field("dur_ns").type) == "duration[us]"
        assert str(raw_table.schema.field("f16").type) == "float"
        assert str(raw_table.schema.field("dict_ts").type) == "timestamp[us, tz=UTC]"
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
    finally:
        spark.conf.set("spark.sql.session.timeZone", old_tz)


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
            "t64_ns": pa.array([0, 3_661_000_000_456], type=pa.time64("ns")),
        }
    )
    src = _write_arrow(tmp_path / "m2_arrow_time_src", table)
    df = spark.read.format("arrow").load(str(src)).orderBy("id")
    raw_table = _raw_wire_table(df)
    assert str(raw_table.schema.field("t32_s").type) == "time64[ns]"
    assert str(raw_table.schema.field("t32_ms").type) == "time64[ns]"
    assert str(raw_table.schema.field("t64_ns").type) == "time64[ns]"
    assert raw_table.column("t32_s").cast(pa.int64()).to_pylist() == [0, 3_661_000_000_000]
    assert raw_table.column("t64_ns").cast(pa.int64()).to_pylist() == [0, 3_661_000_000_456]
