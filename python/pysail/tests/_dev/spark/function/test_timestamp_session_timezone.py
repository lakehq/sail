# SPDX-License-Identifier: Apache-2.0

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq
import pytest


@pytest.mark.parametrize("session_timezone", ["Europe/Amsterdam", "Asia/Kathmandu"], indirect=True)
def test_parquet_timestamp_functions(spark, session_timezone, tmp_path):
    _ = session_timezone
    zone = ZoneInfo(spark.conf.get("spark.sql.session.timeZone"))
    instants = [
        datetime(2019, 12, 31, 23, 30, tzinfo=timezone.utc),
        datetime(2020, 6, 14, 22, 30, tzinfo=timezone.utc),
        datetime(2020, 10, 25, 0, 30, tzinfo=timezone.utc),
        datetime(2020, 10, 25, 1, 30, tzinfo=timezone.utc),
        None,
    ]
    pattern = "yyyy-MM-dd HH:mm XXX"
    path = tmp_path / "timestamps.parquet"
    pq.write_table(
        pa.table(
            {
                "id": range(len(instants)),
                "ts": pa.array(instants, type=pa.timestamp("us", tz="UTC")),
                "fmt": [pattern] * len(instants),
            }
        ),
        path,
    )
    timestamps = spark.read.parquet(str(path))
    rows = (
        timestamps.orderBy("id")
        .selectExpr(
            "year(ts)",
            "quarter(ts)",
            "month(ts)",
            "dayofmonth(ts)",
            "dayofyear(ts)",
            "dayofweek(ts)",
            "weekday(ts)",
            "weekofyear(ts)",
            "hour(ts)",
            "minute(ts)",
            "second(ts)",
            "extract(hour FROM ts)",
            "datepart('minute', ts)",
            "date_format(ts, fmt)",
            f"date_format(ts, '{pattern}')",
            "to_char(ts, fmt)",
            "to_varchar(ts, fmt)",
            "to_date(ts, 'yyyy')",
            "to_timestamp_ntz(ts)",
            "convert_timezone('UTC', 'UTC', ts)",
            "unix_micros(to_timestamp_ltz(ts))",
            "unix_micros(try_to_timestamp(ts))",
            "to_json(named_struct('ts', ts), map('timestampFormat', 'HH:mm'))",
            "to_json(named_struct('ts', ts), map('timestampFormat', 'HH:mm', 'timeZone', 'UTC'))",
        )
        .collect()
    )
    for instant, row in zip(instants, rows, strict=True):
        if instant is None:
            assert all(value is None for value in row[:-2])
            assert row[-2:] == ("{}", "{}")
            continue
        local = instant.astimezone(zone)
        wall = local.replace(tzinfo=None)
        formatted = local.isoformat(sep=" ", timespec="minutes")
        formatted = f"{formatted[:-6]} {formatted[-6:]}"
        micros = int(instant.timestamp()) * 1_000_000
        assert tuple(row) == (
            local.year,
            (local.month - 1) // 3 + 1,
            local.month,
            local.day,
            local.timetuple().tm_yday,
            local.isoweekday() % 7 + 1,
            local.weekday(),
            local.isocalendar().week,
            local.hour,
            local.minute,
            local.second,
            local.hour,
            local.minute,
            formatted,
            formatted,
            formatted,
            formatted,
            local.date(),
            wall,
            wall,
            micros,
            micros,
            f'{{"ts":"{local:%H:%M}"}}',
            f'{{"ts":"{instant:%H:%M}"}}',
        )

    matching_ids = timestamps.where("hour(ts) = 0 AND dayofmonth(ts) = 1").select("id").collect()
    assert [row.id for row in matching_ids] == [
        i
        for i, instant in enumerate(instants)
        if instant is not None and instant.astimezone(zone).hour == 0 and instant.astimezone(zone).day == 1
    ]


@pytest.mark.parametrize("session_timezone", ["+05:30:45"], indirect=True)
def test_fixed_offset_date_cast_parquet_nullability(spark, session_timezone, tmp_path):
    _ = session_timezone
    dates = spark.range(2).selectExpr(
        "cast(timestamp_micros(id) as date) as required_date",
        "cast(timestamp_micros(nullif(id, 0L)) as date) as optional_date",
        "try_cast(timestamp_micros(id) as date) as try_date",
    )
    path = tmp_path / "dates"
    dates.write.parquet(str(path))
    expected = {"required_date": False, "optional_date": True, "try_date": True}
    assert {field.name: field.nullable for field in dates.schema} == expected
    assert {field.name: field.nullable for field in pq.read_schema(next(path.glob("*.parquet")))} == expected


def test_union_by_name_date_and_timestamp_coercion(spark):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        df_date = spark.sql("SELECT 1 AS id, DATE '2024-07-15' AS u_ts, named_struct('d', DATE '2024-07-15', 'a', 10) AS s")
        df_ts = spark.sql(
            "SELECT TIMESTAMP '2024-07-15 12:00:00' AS u_ts, 2 AS id, named_struct('d', TIMESTAMP '2024-07-15 12:00:00', 'b', 'x') AS s, 99 AS extra"
        )
        df_date2 = spark.sql("SELECT DATE '2024-07-16' AS u_ts, 3 AS id")

        strict_rows = (
            df_date.select("id", "u_ts")
            .unionByName(df_ts.select("u_ts", "id"))
            .where("u_ts = TIMESTAMP '2024-07-15 12:00:00'")
            .selectExpr("id", "typeof(u_ts) AS ty", "CAST(u_ts AS STRING) AS s")
            .collect()
        )
        assert [tuple(r) for r in strict_rows] == [(2, "timestamp", "2024-07-15 12:00:00")]

        missing_unioned = df_date.unionByName(df_ts, allowMissingColumns=True).unionByName(
            df_date2, allowMissingColumns=True
        )
        missing_rows = (
            missing_unioned.selectExpr(
                "id",
                "typeof(u_ts) AS ty",
                "CAST(u_ts AS STRING) AS u_s",
                "typeof(s) AS s_ty",
                "CAST(s.d AS STRING) AS sd_s",
                "s.a AS sa",
                "s.b AS sb",
                "extra",
            )
            .orderBy("id")
            .collect()
        )
        assert [tuple(r) for r in missing_rows] == [
            (1, "timestamp", "2024-07-15 00:00:00", "struct<d:timestamp,a:int,b:string>", "2024-07-15 00:00:00", 10, None, None),
            (2, "timestamp", "2024-07-15 12:00:00", "struct<d:timestamp,a:int,b:string>", "2024-07-15 12:00:00", None, "x", 99),
            (3, "timestamp", "2024-07-16 00:00:00", "struct<d:timestamp,a:int,b:string>", None, None, None, None),
        ]

        spark.conf.set("spark.sql.session.timeZone", "America/Havana")
        for dt_str in ("2024-03-10", "2105-03-08"):
            hav_d = spark.sql(f"SELECT 1 AS id, DATE '{dt_str}' AS u_ts, 'left' AS tag")
            hav_ts = spark.sql(f"SELECT CAST(DATE '{dt_str}' AS TIMESTAMP) AS u_ts, 2 AS id, 7 AS r_only")
            hav_rows = (
                hav_d.unionByName(hav_ts, allowMissingColumns=True)
                .where(f"u_ts = CAST(DATE '{dt_str}' AS TIMESTAMP)")
                .selectExpr("id", "CAST(u_ts AS STRING) AS s", "tag", "r_only")
                .orderBy("id")
                .collect()
            )
            assert [tuple(r) for r in hav_rows] == [
                (1, f"{dt_str} 01:00:00", "left", None),
                (2, f"{dt_str} 01:00:00", None, 7),
            ]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)
