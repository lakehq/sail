# SPDX-License-Identifier: Apache-2.0

from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql import types as T  # noqa: N812
from pyspark.sql.types import (
    ArrayType,
    IntegerType,
    LongType,
    MapType,
    NullType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from pysail.testing.spark.utils.common import is_jvm_spark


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
        df_date = spark.sql(
            "SELECT 1 AS id, DATE '2024-07-15' AS u_ts, named_struct('d', DATE '2024-07-15', 'a', 10) AS s"
        )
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
            (
                1,
                "timestamp",
                "2024-07-15 00:00:00",
                "struct<d:timestamp,a:int,b:string>",
                "2024-07-15 00:00:00",
                10,
                None,
                None,
            ),
            (
                2,
                "timestamp",
                "2024-07-15 12:00:00",
                "struct<d:timestamp,a:int,b:string>",
                "2024-07-15 12:00:00",
                None,
                "x",
                99,
            ),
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


def test_reordered_struct_timestamp_ntz_and_mixed_temporal_coercion(spark, tmp_path):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    pq_path = tmp_path / "struct_utc_ts.parquet"
    pq.write_table(
        pa.table(
            {
                "id": pa.array([1], type=pa.int32()),
                "c": pa.StructArray.from_arrays(
                    [
                        pa.array(
                            [datetime(2024, 7, 15, 16, 0, tzinfo=timezone.utc)],
                            type=pa.timestamp("us", tz="UTC"),
                        ),
                        pa.array([10], type=pa.int32()),
                    ],
                    names=["a", "b"],
                ),
            }
        ),
        pq_path,
    )
    to_schema = StructType(
        [
            StructField("id", IntegerType(), True),
            StructField(
                "c",
                StructType(
                    [
                        StructField("a", TimestampType(), True),
                        StructField("missing", StringType(), True),
                        StructField("b", IntegerType(), True),
                    ]
                ),
                True,
            ),
        ]
    )
    zones_and_unix = [
        ("GMT+05:30", 1721025000, "2024-07-15 21:30:00"),
        ("PST", 1721070000, "2024-07-15 09:00:00"),
        ("IST", 1721025000, "2024-07-15 21:30:00"),
        ("SystemV/EST5EDT", 1721059200, "2024-07-15 12:00:00"),
        ("+05:30:45", 1721024955, "2024-07-15 21:30:45"),
        ("America/New_York", 1721059200, "2024-07-15 12:00:00"),
        ("America/Havana", 1721059200, "2024-07-15 12:00:00"),
    ]
    try:
        for tz, expected_sec, pq_local_str in zones_and_unix:
            spark.conf.set("spark.sql.session.timeZone", tz)

            for allow_missing in (False, True):
                unioned = (
                    spark.sql("SELECT 1 AS id, named_struct('a', TIMESTAMP '2024-07-15 12:00:00', 'b', 10) AS c")
                    .unionByName(
                        spark.sql(
                            "SELECT named_struct('b', 20, 'a', TIMESTAMP_NTZ '2024-07-15 12:00:00') AS c, 2 AS id"
                        ),
                        allowMissingColumns=allow_missing,
                    )
                    .selectExpr("id", "unix_seconds(c.a)", "CAST(c.a AS STRING)", "c.b")
                    .orderBy("id")
                    .collect()
                )
                assert [tuple(r) for r in unioned] == [
                    (1, expected_sec, "2024-07-15 12:00:00", 10),
                    (2, expected_sec, "2024-07-15 12:00:00", 20),
                ]

            pq_unioned = (
                spark.read.parquet(str(pq_path))
                .unionByName(
                    spark.sql("SELECT named_struct('b', 20, 'a', TIMESTAMP_NTZ '2024-07-15 12:00:00') AS c, 2 AS id")
                )
                .selectExpr("id", "unix_seconds(c.a)", "CAST(c.a AS STRING)", "c.b")
                .orderBy("id")
                .collect()
            )
            assert [tuple(r) for r in pq_unioned] == [
                (1, 1721059200, pq_local_str, 10),
                (2, expected_sec, "2024-07-15 12:00:00", 20),
            ]

            projected_rows = sorted(
                spark.sql("SELECT 2 AS id, named_struct('b', 20, 'a', TIMESTAMP_NTZ '2024-07-15 12:00:00') AS c")
                .to(to_schema)
                .selectExpr("id", "unix_seconds(c.a)", "CAST(c.a AS STRING)", "c.missing", "c.b")
                .collect(),
                key=lambda r: r.id,
            )
            assert [tuple(r) for r in projected_rows] == [(2, expected_sec, "2024-07-15 12:00:00", None, 20)]

            aligned_vals = spark.sql(
                "SELECT id, unix_seconds(c.a), CAST(c.a AS STRING), c.b FROM VALUES "
                "(1, named_struct('a', TIMESTAMP '2024-07-15 12:00:00', 'b', 10)), "
                "(2, named_struct('a', TIMESTAMP_NTZ '2024-07-15 12:00:00', 'b', 20)) AS t(id, c) "
                "ORDER BY id"
            ).collect()
            assert [tuple(r) for r in aligned_vals] == [
                (1, expected_sec, "2024-07-15 12:00:00", 10),
                (2, expected_sec, "2024-07-15 12:00:00", 20),
            ]

            if not is_jvm_spark():
                reordered_vals = spark.sql(
                    "SELECT id, unix_seconds(c.a), CAST(c.a AS STRING), c.b FROM VALUES "
                    "(1, named_struct('a', TIMESTAMP '2024-07-15 12:00:00', 'b', 10)), "
                    "(2, named_struct('b', 20, 'a', TIMESTAMP_NTZ '2024-07-15 12:00:00')) AS t(id, c) "
                    "ORDER BY id"
                ).collect()
                assert [tuple(r) for r in reordered_vals] == [
                    (1, expected_sec, "2024-07-15 12:00:00", 10),
                    (2, expected_sec, "2024-07-15 12:00:00", 20),
                ]

                cond_rows = spark.sql(
                    """
                    SELECT
                        id,
                        CAST(
                            CASE WHEN id = 0
                                THEN named_struct('a', TIMESTAMP '2024-07-15 12:00:00', 'b', CAST(id + 10 AS INT))
                                ELSE named_struct('b', CAST(id + 20 AS INT), 'a', TIMESTAMP_NTZ '2024-07-15 12:00:00')
                            END AS STRING
                        ) AS case_s,
                        CAST(
                            coalesce(
                                CASE WHEN id = 0 THEN named_struct('a', TIMESTAMP '2024-07-15 12:00:00', 'b', 10) END,
                                named_struct('b', 21, 'a', TIMESTAMP_NTZ '2024-07-15 12:00:00')
                            ) AS STRING
                        ) AS coal_s,
                        unix_seconds(
                            array(
                                named_struct('a', TIMESTAMP '2024-07-15 12:00:00', 'b', 10),
                                named_struct('b', 20, 'a', TIMESTAMP_NTZ '2024-07-15 12:00:00')
                            )[1].a
                        ) AS arr_sec
                    FROM range(2)
                    ORDER BY id
                    """
                ).collect()
                assert [tuple(r) for r in cond_rows] == [
                    (0, "{2024-07-15 12:00:00, 10}", "{2024-07-15 12:00:00, 10}", expected_sec),
                    (1, "{2024-07-15 12:00:00, 21}", "{2024-07-15 12:00:00, 21}", expected_sec),
                ]

                pq_cond = (
                    spark.read.parquet(str(pq_path))
                    .selectExpr(
                        "unix_seconds(CASE WHEN id = 99 THEN c ELSE named_struct('b', 20, 'a', TIMESTAMP_NTZ '2024-07-15 12:00:00') END.a)",
                        "CAST(CASE WHEN id = 99 THEN c ELSE named_struct('b', 20, 'a', TIMESTAMP_NTZ '2024-07-15 12:00:00') END AS STRING)",
                    )
                    .collect()
                )
                assert [tuple(r) for r in pq_cond] == [(expected_sec, "{2024-07-15 12:00:00, 20}")]

        mixed_cases = [
            ("SystemV/EST5EDT", "2024-07-15", "2024-07-15 00:00:00", 1721016000, 1721059200),
            ("+05:30:45", "2024-07-15", "2024-07-15 00:00:00", 1720981755, 1721024955),
            ("America/Havana", "2024-03-10", "2024-03-10 01:00:00", 1710046800, 1710086400),
            ("America/Havana", "2105-03-08", "2105-03-08 01:00:00", 4265931600, 4265971200),
        ]
        for tz, dt_str, expected_date_ts, expected_date_sec, expected_noon_sec in mixed_cases:
            spark.conf.set("spark.sql.session.timeZone", tz)
            left_df = spark.sql(
                f"""
                SELECT
                    1 AS id,
                    named_struct(
                        'd', TIMESTAMP '{dt_str} 12:00:00',
                        'ts', TIMESTAMP '{dt_str} 12:00:00',
                        'ntz', TIMESTAMP_NTZ '{dt_str} 00:30:00',
                        'arr_ntz', array(TIMESTAMP_NTZ '{dt_str} 00:30:00'),
                        't', CAST('09:15:30.123456' AS TIME(6)),
                        'n', 100L
                    ) AS c
                """
            )
            right_df = spark.sql(
                f"""
                SELECT
                    named_struct(
                        'n', 200,
                        't', CAST('09:15:30.123' AS TIME(3)),
                        'arr_ntz', CAST(NULL AS ARRAY<TIMESTAMP_NTZ>),
                        'ntz', CAST(NULL AS TIMESTAMP_NTZ),
                        'ts', TIMESTAMP_NTZ '{dt_str} 12:00:00',
                        'd', DATE '{dt_str}'
                    ) AS c,
                    2 AS id
                """
            )
            mixed_union = (
                left_df.unionByName(right_df)
                .selectExpr(
                    "id",
                    "typeof(c)",
                    "CAST(c.d AS STRING)",
                    "unix_seconds(c.d)",
                    "CAST(c.ts AS STRING)",
                    "unix_seconds(c.ts)",
                    "CAST(c.ntz AS STRING)",
                    "CAST(c.arr_ntz AS STRING)",
                    "CAST(c.t AS STRING)",
                    "c.n",
                )
                .orderBy("id")
                .collect()
            )
            expected_type = (
                "struct<d:timestamp,ts:timestamp,ntz:timestamp_ntz,arr_ntz:array<timestamp_ntz>,t:time(6),n:bigint>"
            )
            assert [tuple(r) for r in mixed_union] == [
                (
                    1,
                    expected_type,
                    f"{dt_str} 12:00:00",
                    expected_noon_sec,
                    f"{dt_str} 12:00:00",
                    expected_noon_sec,
                    f"{dt_str} 00:30:00",
                    f"[{dt_str} 00:30:00]",
                    "09:15:30.123456",
                    100,
                ),
                (
                    2,
                    expected_type,
                    expected_date_ts,
                    expected_date_sec,
                    f"{dt_str} 12:00:00",
                    expected_noon_sec,
                    None,
                    None,
                    "09:15:30.123",
                    200,
                ),
            ]

            if not is_jvm_spark():
                mixed_vals = (
                    spark.sql(
                        f"""
                        VALUES
                            (
                                1,
                                named_struct(
                                    'd', TIMESTAMP '{dt_str} 12:00:00',
                                    'ts', TIMESTAMP '{dt_str} 12:00:00',
                                    'ntz', TIMESTAMP_NTZ '{dt_str} 00:30:00',
                                    'arr_ntz', array(TIMESTAMP_NTZ '{dt_str} 00:30:00'),
                                    't', CAST('09:15:30.123456' AS TIME(6)),
                                    'n', 100L
                                )
                            ),
                            (
                                2,
                                named_struct(
                                    'n', 200,
                                    't', CAST('09:15:30.123' AS TIME(3)),
                                    'arr_ntz', NULL,
                                    'ntz', NULL,
                                    'ts', TIMESTAMP_NTZ '{dt_str} 12:00:00',
                                    'd', DATE '{dt_str}'
                                )
                            )
                        """
                    )
                    .toDF("id", "c")
                    .selectExpr(
                        "id",
                        "typeof(c)",
                        "CAST(c.d AS STRING)",
                        "unix_seconds(c.d)",
                        "CAST(c.ts AS STRING)",
                        "unix_seconds(c.ts)",
                        "CAST(c.ntz AS STRING)",
                        "CAST(c.arr_ntz AS STRING)",
                        "CAST(c.t AS STRING)",
                        "c.n",
                    )
                    .orderBy("id")
                    .collect()
                )
                assert [tuple(r) for r in mixed_vals] == [tuple(r) for r in mixed_union]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_duplicate_and_positional_struct_session_timestamp_coercion(spark):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        cases = [
            ("America/New_York", "2024-03-10", "02:30:00", "2024-03-10 03:30:00", "2024-03-10 00:00:00"),
            ("America/Havana", "2024-03-10", "00:30:00", "2024-03-10 01:30:00", "2024-03-10 01:00:00"),
            ("America/Havana", "2105-03-08", "00:30:00", "2105-03-08 01:30:00", "2105-03-08 01:00:00"),
            ("+05:30:45", "2024-07-15", "00:30:00", "2024-07-15 00:30:00", "2024-07-15 00:00:00"),
        ]
        for tz, dt_str, ntz_time, expected_ntz_ts, expected_date_ts in cases:
            spark.conf.set("spark.sql.session.timeZone", tz)
            ntz_lit = f"TIMESTAMP_NTZ '{dt_str} {ntz_time}'"
            ltz_noon = f"TIMESTAMP '{dt_str} 12:00:00'"

            union_int_rows = (
                spark.sql(f"SELECT 1 AS id, struct(10 AS a, {ntz_lit} AS a) AS s")
                .unionAll(spark.sql(f"SELECT 2 AS id, struct(20 AS a, {ltz_noon} AS a) AS s"))
                .selectExpr("id", "typeof(s)", "CAST(s AS STRING)")
                .orderBy("id")
                .collect()
            )
            assert [tuple(r) for r in union_int_rows] == [
                (1, "struct<a:int,a:timestamp>", f"{{10, {expected_ntz_ts}}}"),
                (2, "struct<a:int,a:timestamp>", f"{{20, {dt_str} 12:00:00}}"),
            ]

            union_distinct_str_rows = (
                spark.sql(f"SELECT struct('hello' AS a, {ntz_lit} AS a) AS s")
                .union(spark.sql(f"SELECT struct('hello' AS a, TIMESTAMP '{expected_ntz_ts}' AS a) AS s"))
                .union(spark.sql(f"SELECT struct('world' AS a, {ltz_noon} AS a) AS s"))
                .distinct()
                .selectExpr("typeof(s)", "CAST(s AS STRING) AS ss")
                .orderBy("ss")
                .collect()
            )
            assert [tuple(r) for r in union_distinct_str_rows] == [
                ("struct<a:string,a:timestamp>", f"{{hello, {expected_ntz_ts}}}"),
                ("struct<a:string,a:timestamp>", f"{{world, {dt_str} 12:00:00}}"),
            ]

            union_date_rows = (
                spark.sql(f"SELECT 1 AS id, struct(DATE '{dt_str}' AS a, {ntz_lit} AS a) AS s")
                .unionAll(spark.sql(f"SELECT 2 AS id, struct({ltz_noon} AS a, {ltz_noon} AS a) AS s"))
                .selectExpr("id", "typeof(s)", "CAST(s AS STRING)")
                .orderBy("id")
                .collect()
            )
            assert [tuple(r) for r in union_date_rows] == [
                (1, "struct<a:timestamp,a:timestamp>", f"{{{expected_date_ts}, {expected_ntz_ts}}}"),
                (2, "struct<a:timestamp,a:timestamp>", f"{{{dt_str} 12:00:00, {dt_str} 12:00:00}}"),
            ]

            expr_rows = (
                spark.range(1, 3)
                .selectExpr(
                    "CAST(id AS INT) AS id",
                    f"CAST(CASE WHEN id = 1 THEN struct(10 AS a, {ltz_noon} AS a) ELSE struct(20 AS a, {ntz_lit} AS a) END AS STRING)",
                    f"CAST(COALESCE(CASE WHEN id = 1 THEN struct(10 AS a, {ltz_noon} AS a) END, struct(20 AS a, {ntz_lit} AS a)) AS STRING)",
                    f"CAST(ARRAY(struct(10 AS a, {ltz_noon} AS a), struct(20 AS a, {ntz_lit} AS a)) AS STRING)",
                    f"CAST(GREATEST(struct(10 AS a, {ntz_lit} AS a), struct(10 AS a, {ltz_noon} AS a)) AS STRING)",
                    f"array_contains(array(struct(10 AS a, TIMESTAMP '{expected_ntz_ts}' AS a)), struct(10 AS a, {ntz_lit} AS a))",
                )
                .orderBy("id")
                .collect()
            )
            expected_array = f"[{{10, {dt_str} 12:00:00}}, {{20, {expected_ntz_ts}}}]"
            expected_greatest = f"{{10, {dt_str} 12:00:00}}"
            assert [tuple(r) for r in expr_rows] == [
                (
                    1,
                    f"{{10, {dt_str} 12:00:00}}",
                    f"{{10, {dt_str} 12:00:00}}",
                    expected_array,
                    expected_greatest,
                    True,
                ),
                (
                    2,
                    f"{{20, {expected_ntz_ts}}}",
                    f"{{20, {expected_ntz_ts}}}",
                    expected_array,
                    expected_greatest,
                    True,
                ),
            ]

            if not is_jvm_spark():
                dup_vals = (
                    spark.sql(
                        f"VALUES (1, named_struct('a', 10, 'a', {ntz_lit})), (2, named_struct('a', 20, 'a', {ltz_noon}))"
                    )
                    .toDF("id", "s")
                    .selectExpr("id", "typeof(s)", "CAST(s AS STRING)")
                    .orderBy("id")
                    .collect()
                )
                assert [tuple(r) for r in dup_vals] == [tuple(r) for r in union_int_rows]

        spark.conf.set("spark.sql.session.timeZone", "America/Havana")
        for mismatched_sql in [
            "SELECT CASE WHEN id = 1 THEN named_struct('a', 10, 'x', TIMESTAMP '2024-03-10 01:00:00') "
            "ELSE named_struct('a', 20, 'y', TIMESTAMP_NTZ '2024-03-10 00:30:00') END FROM range(2)",
            "SELECT ARRAY(named_struct('a', 10, 'x', TIMESTAMP '2024-03-10 01:00:00'), "
            "named_struct('a', 20, 'y', TIMESTAMP_NTZ '2024-03-10 00:30:00'))",
        ]:
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.sql(mismatched_sql).collect()
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_struct_with_null_or_omitted_timestamp_ntz_map_field(spark):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    target_schema = StructType(
        [
            StructField("id", IntegerType(), False),
            StructField(
                "s",
                StructType(
                    [
                        StructField("ts", TimestampType(), True),
                        StructField("m", MapType(IntegerType(), TimestampNTZType(), True), True),
                    ]
                ),
                True,
            ),
        ]
    )
    try:
        for tz, expected_sec in [("+05:30:45", 1710010755), ("SystemV/EST5EDT", 1710048600)]:
            spark.conf.set("spark.sql.session.timeZone", tz)
            omitted_rows = sorted(
                spark.sql("SELECT 1 AS id, named_struct('ts', TIMESTAMP_NTZ '2024-03-10 00:30:00') AS s")
                .to(target_schema)
                .selectExpr("id", "typeof(s)", "CAST(s.ts AS STRING)", "unix_seconds(s.ts)", "s.m")
                .collect(),
                key=lambda r: r[0],
            )
            assert [tuple(r) for r in omitted_rows] == [
                (1, "struct<ts:timestamp,m:map<int,timestamp_ntz>>", "2024-03-10 00:30:00", expected_sec, None),
            ]

            null_map_rows = sorted(
                spark.sql("SELECT 1 AS id, named_struct('ts', TIMESTAMP_NTZ '2024-03-10 00:30:00', 'm', NULL) AS s")
                .to(target_schema)
                .selectExpr("id", "typeof(s)", "CAST(s.ts AS STRING)", "unix_seconds(s.ts)", "s.m")
                .collect(),
                key=lambda r: r[0],
            )
            assert [tuple(r) for r in null_map_rows] == [
                (1, "struct<ts:timestamp,m:map<int,timestamp_ntz>>", "2024-03-10 00:30:00", expected_sec, None),
            ]

            if not is_jvm_spark():
                val_rows = spark.sql(
                    """
                        SELECT id, typeof(s), CAST(s.ts AS STRING), unix_seconds(s.ts), CAST(s.m AS STRING)
                        FROM VALUES
                            (1, named_struct('ts', TIMESTAMP_NTZ '2024-03-10 00:30:00', 'm', NULL)),
                            (2, named_struct('ts', TIMESTAMP '2024-03-10 00:30:00', 'm', map(1, TIMESTAMP_NTZ '2024-07-15 08:00:00')))
                        AS t(id, s)
                        ORDER BY id
                        """
                ).collect()
                assert [tuple(r) for r in val_rows] == [
                    (1, "struct<ts:timestamp,m:map<int,timestamp_ntz>>", "2024-03-10 00:30:00", expected_sec, None),
                    (
                        2,
                        "struct<ts:timestamp,m:map<int,timestamp_ntz>>",
                        "2024-03-10 00:30:00",
                        expected_sec,
                        "{1 -> 2024-07-15 08:00:00}",
                    ),
                ]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_struct_with_timestamp_ntz_map_of_struct_null_and_empty_map(spark):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    map_val_struct = StructType(
        [
            StructField("id", IntegerType(), False),
            StructField(
                "s",
                StructType(
                    [
                        StructField("ts", TimestampType(), True),
                        StructField(
                            "m",
                            MapType(TimestampNTZType(), StructType([StructField("x", IntegerType(), True)]), True),
                            True,
                        ),
                    ]
                ),
                True,
            ),
        ]
    )
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        q_null = (
            spark.sql(
                "SELECT CAST(named_struct('ts', TIMESTAMP_NTZ '2024-03-10 02:30:00', 'm', NULL) "
                "AS STRUCT<ts: TIMESTAMP, m: MAP<TIMESTAMP_NTZ, STRUCT<x: INT>>>) AS s"
            )
            .selectExpr("CAST(s.ts AS STRING)", "unix_seconds(s.ts)", "s.m")
            .collect()
        )
        assert [tuple(r) for r in q_null] == [("2024-03-10 03:30:00", 1710055800, None)]

        q_empty = (
            spark.sql(
                "SELECT CAST(named_struct('ts', TIMESTAMP_NTZ '2024-03-10 02:30:00', 'm', map()) "
                "AS STRUCT<ts: TIMESTAMP, m: MAP<TIMESTAMP_NTZ, STRUCT<x: INT>>>) AS s"
            )
            .selectExpr("CAST(s.ts AS STRING)", "unix_seconds(s.ts)", "CAST(s.m AS STRING)")
            .collect()
        )
        assert [tuple(r) for r in q_empty] == [("2024-03-10 03:30:00", 1710055800, "{}")]

        q_pop = (
            spark.sql(
                "SELECT CAST(named_struct('ts', TIMESTAMP_NTZ '2024-07-15 08:00:00', 'm', "
                "map(TIMESTAMP_NTZ '2024-01-01 00:00:00', named_struct('x', 1))) "
                "AS STRUCT<ts: TIMESTAMP, m: MAP<TIMESTAMP_NTZ, STRUCT<x: INT>>>) AS s"
            )
            .selectExpr("CAST(s.ts AS STRING)", "unix_seconds(s.ts)", "CAST(s.m AS STRING)")
            .collect()
        )
        assert [tuple(r) for r in q_pop] == [("2024-07-15 08:00:00", 1721044800, "{2024-01-01 00:00:00 -> {1}}")]

        to_rows = sorted(
            spark.sql("SELECT 1 AS id, named_struct('ts', TIMESTAMP_NTZ '2024-03-10 02:30:00') AS s")
            .to(map_val_struct)
            .selectExpr("id", "CAST(s.ts AS STRING)", "unix_seconds(s.ts)", "s.m")
            .collect(),
            key=lambda r: r[0],
        )
        assert [tuple(r) for r in to_rows] == [(1, "2024-03-10 03:30:00", 1710055800, None)]

        if not is_jvm_spark():
            spark.conf.set("spark.sql.session.timeZone", "+05:30:45")
            val_rows = spark.sql(
                """
                SELECT id, CAST(s.ts AS STRING) AS sts, unix_seconds(s.ts) AS sec, CAST(s.c AS STRING) AS sc
                FROM VALUES
                    (1, named_struct('ts', TIMESTAMP_NTZ '2024-03-10 00:30:00', 'd', DATE '2024-03-10', 'c', NULL)),
                    (2, named_struct('ts', TIMESTAMP '2024-03-10 12:00:00', 'd', TIMESTAMP '2024-03-10 12:00:00', 'c', map(named_struct('x', 1, 'ntz', TIMESTAMP_NTZ '2024-07-15 08:00:00'), 99)))
                AS t(id, s)
                ORDER BY id
                """
            ).collect()
            assert [tuple(r) for r in val_rows] == [
                (1, "2024-03-10 00:30:00", 1710010755, None),
                (2, "2024-03-10 12:00:00", 1710052155, "{{1, 2024-07-15 08:00:00} -> 99}"),
            ]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Tests Arrow Dictionary- and RunEndEncoded-wrapped inner Struct columns inside outer Struct/List/Map containers",
)
def test_nested_dictionary_and_ree_struct_coercion_and_to_schema(spark, tmp_path):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        idx = pa.array([0, 1], type=pa.int32())
        ints = pa.array([10, 20], type=pa.int32())
        longs = pa.array([100, 200], type=pa.int64())
        ntz = pa.array([1710030600_000_000, 4265915400_000_000], type=pa.timestamp("us", tz=None))
        utc = pa.array([1710046800_000_000, 4265931600_000_000], type=pa.timestamp("us", tz="UTC"))

        d_ntz = pa.DictionaryArray.from_arrays(idx, pa.StructArray.from_arrays([ints, ntz], names=["a", "ts"]))
        d_utc = pa.DictionaryArray.from_arrays(idx, pa.StructArray.from_arrays([ints, utc], names=["a", "ts"]))
        s_ntz = pa.StructArray.from_arrays([ints, d_ntz], names=["k", "d_sub"])
        s_utc = pa.StructArray.from_arrays([ints, d_utc], names=["k", "d_sub"])

        ree_sub = pa.RunEndEncodedArray.from_arrays(
            pa.array([1, 2], type=pa.int32()),
            pa.StructArray.from_arrays([ints, ntz], names=["a", "ts"]),
        )
        s_ree = pa.StructArray.from_arrays([ints, ree_sub], names=["k", "d_sub"])

        d_i32 = pa.DictionaryArray.from_arrays(idx, pa.StructArray.from_arrays([ints, ints], names=["a", "b"]))
        d_i64 = pa.DictionaryArray.from_arrays(idx, pa.StructArray.from_arrays([longs, ints], names=["a", "b"]))
        o_i32 = pa.StructArray.from_arrays([ints, d_i32], names=["k", "d_sub"])
        o_i64 = pa.StructArray.from_arrays([ints, d_i64], names=["k", "d_sub"])

        ipc_path = tmp_path / "nested_dict_struct.arrow"
        tbl = pa.table(
            {
                "id": ints,
                "s_ntz": s_ntz,
                "s_utc": s_utc,
                "s_ree": s_ree,
                "o_i32": o_i32,
                "o_i64": o_i64,
            }
        )
        with pa.OSFile(str(ipc_path), "wb") as sink, pa.ipc.new_file(sink, tbl.schema) as writer:
            writer.write_table(tbl)
        spark.read.format("arrow").load(str(ipc_path)).createOrReplaceTempView("v_nds")

        for tz, exp_ntz_1, exp_utc_1, exp_ntz_2, exp_utc_2 in [
            ("UTC", "2024-03-10 00:30:00", "2024-03-10 05:00:00", "2105-03-08 00:30:00", "2105-03-08 05:00:00"),
            (
                "America/New_York",
                "2024-03-10 00:30:00",
                "2024-03-10 00:00:00",
                "2105-03-08 00:30:00",
                "2105-03-08 00:00:00",
            ),
        ]:
            spark.conf.set("spark.sql.session.timeZone", tz)
            u_rows = [
                tuple(r)
                for r in spark.sql(
                    "SELECT id, CAST(c AS STRING) FROM ("
                    "SELECT id, s_ntz AS c FROM v_nds UNION ALL SELECT id + 1, s_utc AS c FROM v_nds"
                    ") ORDER BY id"
                ).collect()
            ]
            assert u_rows == [
                (10, f"{{10, {{10, {exp_ntz_1}}}}}"),
                (11, f"{{10, {{10, {exp_utc_1}}}}}"),
                (20, f"{{20, {{20, {exp_ntz_2}}}}}"),
                (21, f"{{20, {{20, {exp_utc_2}}}}}"),
            ]

            c_rows = [
                tuple(r)
                for r in spark.sql(
                    "SELECT id, CAST(COALESCE(CASE WHEN id = 10 THEN s_utc END, s_ntz) AS STRING), "
                    "CAST(COALESCE(CASE WHEN id = 10 THEN s_utc END, s_ree) AS STRING) "
                    "FROM v_nds ORDER BY id"
                ).collect()
            ]
            assert c_rows == [
                (10, f"{{10, {{10, {exp_utc_1}}}}}", f"{{10, {{10, {exp_utc_1}}}}}"),
                (20, f"{{20, {{20, {exp_ntz_2}}}}}", f"{{20, {{20, {exp_ntz_2}}}}}"),
            ]

        non_temp_u = [
            tuple(r)
            for r in spark.sql(
                "SELECT id, typeof(c), CAST(c AS STRING) FROM ("
                "SELECT id, o_i32 AS c FROM v_nds UNION ALL SELECT id + 1, o_i64 AS c FROM v_nds"
                ") ORDER BY id"
            ).collect()
        ]
        assert non_temp_u == [
            (10, "struct<k:int,d_sub:struct<a:bigint,b:int>>", "{10, {10, 10}}"),
            (11, "struct<k:int,d_sub:struct<a:bigint,b:int>>", "{10, {100, 10}}"),
            (20, "struct<k:int,d_sub:struct<a:bigint,b:int>>", "{20, {20, 20}}"),
            (21, "struct<k:int,d_sub:struct<a:bigint,b:int>>", "{20, {200, 20}}"),
        ]

        non_temp_case = [
            tuple(r)
            for r in spark.sql(
                "SELECT id, typeof(CASE WHEN id = 10 THEN o_i64 ELSE o_i32 END), "
                "CAST(CASE WHEN id = 10 THEN o_i64 ELSE o_i32 END AS STRING) "
                "FROM v_nds ORDER BY id"
            ).collect()
        ]
        assert non_temp_case == [
            (10, "struct<k:int,d_sub:struct<a:bigint,b:int>>", "{10, {100, 10}}"),
            (20, "struct<k:int,d_sub:struct<a:bigint,b:int>>", "{20, {20, 20}}"),
        ]

        target_schema = StructType(
            [
                StructField("id", IntegerType(), True),
                StructField(
                    "o_i32",
                    StructType(
                        [
                            StructField("k", IntegerType(), True),
                            StructField(
                                "d_sub",
                                StructType(
                                    [
                                        StructField("a", IntegerType(), True),
                                        StructField("extra", IntegerType(), True),
                                    ]
                                ),
                                True,
                            ),
                        ]
                    ),
                    True,
                ),
            ]
        )
        to_schema_rows = sorted(
            (
                tuple(r)
                for r in spark.table("v_nds")
                .select("id", "o_i32")
                .to(target_schema)
                .selectExpr("id", "typeof(o_i32)", "CAST(o_i32 AS STRING)")
                .collect()
            ),
            key=lambda r: r[0],
        )
        assert to_schema_rows == [
            (10, "struct<k:int,d_sub:struct<a:int,extra:int>>", "{10, {10, null}}"),
            (20, "struct<k:int,d_sub:struct<a:int,extra:int>>", "{20, {20, null}}"),
        ]

        # Top-level Dictionary- and RunEndEncoded-wrapped Struct columns must also unpack before
        # name-based df.to(schema) projection (filling missing `extra` with NULL rather than
        # mapping `b=999` positionally, and supporting 3-field target schemas).
        b_vals = pa.array([999, 888], type=pa.int32())
        top_dict = pa.DictionaryArray.from_arrays(idx, pa.StructArray.from_arrays([ints, b_vals], names=["a", "b"]))
        top_ree = pa.RunEndEncodedArray.from_arrays(
            pa.array([1, 2], type=pa.int32()),
            pa.StructArray.from_arrays([ints, b_vals], names=["a", "b"]),
        )
        top_ipc_path = tmp_path / "top_encoded_struct.arrow"
        top_tbl = pa.table({"id": ints, "top_dict": top_dict, "top_ree": top_ree})
        with pa.OSFile(str(top_ipc_path), "wb") as sink, pa.ipc.new_file(sink, top_tbl.schema) as writer:
            writer.write_table(top_tbl)
        top_df = spark.read.format("arrow").load(str(top_ipc_path))

        for col_name in ["top_dict", "top_ree"]:
            two_field_schema = StructType(
                [
                    StructField("id", IntegerType(), True),
                    StructField(
                        col_name,
                        StructType(
                            [
                                StructField("a", IntegerType(), True),
                                StructField("extra", IntegerType(), True),
                            ]
                        ),
                        True,
                    ),
                ]
            )
            two_field_rows = sorted(
                (
                    tuple(r)
                    for r in top_df.select("id", col_name)
                    .to(two_field_schema)
                    .selectExpr("id", f"typeof({col_name})", f"CAST({col_name} AS STRING)")
                    .collect()
                ),
                key=lambda r: r[0],
            )
            assert two_field_rows == [
                (10, "struct<a:int,extra:int>", "{10, null}"),
                (20, "struct<a:int,extra:int>", "{20, null}"),
            ]

            three_field_schema = StructType(
                [
                    StructField("id", IntegerType(), True),
                    StructField(
                        col_name,
                        StructType(
                            [
                                StructField("a", IntegerType(), True),
                                StructField("b", IntegerType(), True),
                                StructField("extra", IntegerType(), True),
                            ]
                        ),
                        True,
                    ),
                ]
            )
            three_field_rows = sorted(
                (
                    tuple(r)
                    for r in top_df.select("id", col_name)
                    .to(three_field_schema)
                    .selectExpr("id", f"typeof({col_name})", f"CAST({col_name} AS STRING)")
                    .collect()
                ),
                key=lambda r: r[0],
            )
            assert three_field_rows == [
                (10, "struct<a:int,b:int,extra:int>", "{10, 999, null}"),
                (20, "struct<a:int,b:int,extra:int>", "{20, 888, null}"),
            ]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_populated_map_with_timestamp_ntz_and_struct_in_session_timezone_struct_cast(spark):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        cases = [
            (
                "America/New_York",
                "TIMESTAMP_NTZ '2024-11-03 01:30:00'",
                "DATE '2024-11-03'",
                ("2024-11-03 01:30:00", 1730611800, "2024-11-03 00:00:00", 1730606400),
            ),
            (
                "+05:30:45",
                "TIMESTAMP_NTZ '2024-03-10 00:30:00'",
                "DATE '2024-03-10'",
                ("2024-03-10 00:30:00", 1710010755, "2024-03-10 00:00:00", 1710008955),
            ),
            (
                "SystemV/EST5EDT",
                "TIMESTAMP_NTZ '2024-03-10 02:30:00'",
                "DATE '2024-03-10'",
                ("2024-03-10 02:30:00", 1710055800, "2024-03-10 00:00:00", 1710046800),
            ),
        ]
        map_shapes = [
            (
                "map(TIMESTAMP_NTZ '2024-01-01 00:00:00', named_struct('x', 1))",
                "MAP<TIMESTAMP_NTZ, STRUCT<x: INT>>",
                "{2024-01-01 00:00:00 -> {1}}",
            ),
            (
                "map(1, named_struct('x', 1, 'ntz', TIMESTAMP_NTZ '2024-01-01 00:00:00'))",
                "MAP<INT, STRUCT<x: INT, ntz: TIMESTAMP_NTZ>>",
                "{1 -> {1, 2024-01-01 00:00:00}}",
            ),
            (
                "map(named_struct('x', 1, 'ntz', TIMESTAMP_NTZ '2024-01-01 00:00:00'), 1)",
                "MAP<STRUCT<x: INT, ntz: TIMESTAMP_NTZ>, INT>",
                "{{1, 2024-01-01 00:00:00} -> 1}",
            ),
            (
                "map()",
                "MAP<TIMESTAMP_NTZ, STRUCT<x: INT>>",
                "{}",
            ),
        ]
        for tz, ntz_lit, d_lit, exp_prefix in cases:
            spark.conf.set("spark.sql.session.timeZone", tz)
            for map_expr, map_ddl, exp_map in map_shapes:
                query = f"""
                    SELECT
                        CAST(s.ts AS STRING) AS sts,
                        unix_seconds(s.ts) AS ts_sec,
                        CAST(s.d AS STRING) AS sd,
                        unix_seconds(s.d) AS d_sec,
                        CAST(s.m AS STRING) AS sm
                    FROM (
                        SELECT CAST(
                            named_struct('ts', {ntz_lit}, 'd', {d_lit}, 'm', {map_expr})
                            AS STRUCT<ts: TIMESTAMP, d: TIMESTAMP, m: {map_ddl}>
                        ) AS s
                    )
                """  # noqa: S608
                row = spark.sql(query).collect()[0]
                assert tuple(row) == (*exp_prefix, exp_map)
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Tests Arrow non-microsecond Timestamp(s|ms|ns, tz) map keys inside nested Struct casts",
)
def test_struct_cast_with_non_microsecond_zoned_map_keys_and_struct_values(spark, tmp_path):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        la_tz = "America/Los_Angeles"
        for unit in ("s", "ms", "ns"):
            la_dir = tmp_path / f"la_map_{unit}"
            la_dir.mkdir(parents=True, exist_ok=True)
            la_struct_ty = pa.struct(
                [
                    pa.field("a", pa.timestamp("us", tz=la_tz)),
                    pa.field("d", pa.timestamp("us", tz=la_tz)),
                    pa.field("m", pa.map_(pa.timestamp(unit, tz=la_tz), pa.struct([pa.field("x", pa.int32())]))),
                ]
            )
            la_tbl = pa.table(
                {
                    "id": pa.array([0], type=pa.int32()),
                    "s_target": pa.array(
                        [
                            {
                                "a": datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
                                "d": datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
                                "m": [(datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc), {"x": 7})],
                            }
                        ],
                        type=la_struct_ty,
                    ),
                }
            )
            with pa.OSFile(str(la_dir / "part-0.arrow"), "wb") as sink, pa.ipc.new_file(sink, la_tbl.schema) as writer:
                writer.write_table(la_tbl)

            spark.conf.set("spark.sql.session.timeZone", la_tz)
            spark.sql("DROP TABLE IF EXISTS t_non_us_zoned_map_target")
            spark.sql(f"CREATE TABLE t_non_us_zoned_map_target USING arrow LOCATION '{la_dir}'")
            spark.sql(
                """
                INSERT INTO t_non_us_zoned_map_target
                SELECT 1, named_struct(
                    'a', CASE WHEN id = 0 THEN TIMESTAMP_NTZ '2024-03-10 02:30:00' END,
                    'd', CASE WHEN id = 0 THEN DATE '2024-03-10' END,
                    'm', NULL
                )
                FROM RANGE(1)
                """
            )
            spark.sql(
                """
                INSERT INTO t_non_us_zoned_map_target
                SELECT 2, named_struct(
                    'a', CASE WHEN id = 0 THEN TIMESTAMP_NTZ '2024-11-03 01:30:00' END,
                    'd', CASE WHEN id = 0 THEN DATE '2024-11-03' END,
                    'm', NULL
                )
                FROM RANGE(1)
                """
            )
            spark.sql(
                """
                INSERT INTO t_non_us_zoned_map_target
                SELECT 3, named_struct(
                    'a', CASE WHEN id = 0 THEN TIMESTAMP_NTZ '2024-11-03 01:30:00' END,
                    'd', CASE WHEN id = 0 THEN DATE '2024-11-03' END,
                    'm', map()
                )
                FROM RANGE(1)
                """
            )
            spark.sql(
                """
                INSERT INTO t_non_us_zoned_map_target
                SELECT 4, named_struct(
                    'a', TIMESTAMP_NTZ '2024-11-03 01:30:00',
                    'd', DATE '2024-11-03',
                    'm', s_target.m
                )
                FROM t_non_us_zoned_map_target
                WHERE id = 0
                """
            )
            la_rows = spark.sql(
                """
                SELECT id, unix_seconds(s_target.a), unix_seconds(s_target.d), get(map_values(s_target.m), 0).x, CAST(s_target.m AS STRING)
                FROM t_non_us_zoned_map_target
                WHERE id IN (1, 2, 3, 4)
                ORDER BY id
                """
            ).collect()
            assert [tuple(r) for r in la_rows] == [
                (1, 1710066600, 1710057600, None, None),
                (2, 1730622600, 1730617200, None, None),
                (3, 1730622600, 1730617200, None, "{}"),
                (4, 1730622600, 1730617200, 7, "{2023-12-31 16:00:00 -> {7}}"),
            ]

        spark.conf.set("spark.sql.session.timeZone", "+05:30:45")
        for unit in ("s", "ms", "ns"):
            utc_dir = tmp_path / f"submin_utc_map_{unit}"
            utc_dir.mkdir(parents=True, exist_ok=True)
            utc_struct_ty = pa.struct(
                [
                    pa.field("a", pa.timestamp("us", tz="UTC")),
                    pa.field("d", pa.timestamp("us", tz="UTC")),
                    pa.field(
                        "m",
                        pa.map_(
                            pa.timestamp(unit, tz="UTC"),
                            pa.struct([pa.field("x", pa.int32()), pa.field("ntz", pa.timestamp("us", tz=None))]),
                        ),
                    ),
                ]
            )
            utc_tbl = pa.table(
                {
                    "id": pa.array([0], type=pa.int32()),
                    "s_target": pa.array(
                        [
                            {
                                "a": datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
                                "d": datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
                                "m": [
                                    (
                                        datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
                                        {"x": 7, "ntz": 1706832000_000_000},
                                    )
                                ],
                            }
                        ],
                        type=utc_struct_ty,
                    ),
                }
            )
            with (
                pa.OSFile(str(utc_dir / "part-0.arrow"), "wb") as sink,
                pa.ipc.new_file(sink, utc_tbl.schema) as writer,
            ):
                writer.write_table(utc_tbl)

            spark.sql("DROP TABLE IF EXISTS t_non_us_zoned_map_target")
            spark.sql(f"CREATE TABLE t_non_us_zoned_map_target USING arrow LOCATION '{utc_dir}'")
            spark.sql(
                """
                INSERT INTO t_non_us_zoned_map_target
                SELECT 1, named_struct(
                    'a', CASE WHEN id = 0 THEN TIMESTAMP_NTZ '2024-03-10 02:30:00' END,
                    'd', CASE WHEN id = 0 THEN DATE '2024-03-10' END,
                    'm', NULL
                )
                FROM RANGE(1)
                """
            )
            spark.sql(
                """
                INSERT INTO t_non_us_zoned_map_target
                SELECT 2, named_struct(
                    'a', CASE WHEN id = 0 THEN TIMESTAMP_NTZ '2024-03-10 02:30:00' END,
                    'd', CASE WHEN id = 0 THEN DATE '2024-03-10' END,
                    'm', map()
                )
                FROM RANGE(1)
                """
            )
            spark.sql(
                """
                INSERT INTO t_non_us_zoned_map_target
                SELECT 3, named_struct(
                    'a', TIMESTAMP_NTZ '2024-03-10 02:30:00',
                    'd', DATE '2024-03-10',
                    'm', s_target.m
                )
                FROM t_non_us_zoned_map_target
                WHERE id = 0
                """
            )
            utc_rows = spark.sql(
                """
                SELECT id, unix_seconds(s_target.a), unix_seconds(s_target.d), get(map_values(s_target.m), 0).x, CAST(s_target.m AS STRING)
                FROM t_non_us_zoned_map_target
                WHERE id IN (1, 2, 3)
                ORDER BY id
                """
            ).collect()
            assert [tuple(r) for r in utc_rows] == [
                (1, 1710017955, 1710008955, None, None),
                (2, 1710017955, 1710008955, None, "{}"),
                (3, 1710017955, 1710008955, 7, "{2024-01-01 05:30:45 -> {7, 2024-02-02 00:00:00}}"),
            ]
    finally:
        spark.sql("DROP TABLE IF EXISTS t_non_us_zoned_map_target")
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_empty_array_in_struct_session_timestamp_coercion(spark):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    target_ddl = (
        "STRUCT<"
        "ts: TIMESTAMP, "
        "d: TIMESTAMP, "
        "a_int: ARRAY<INT>, "
        "a_ts: ARRAY<TIMESTAMP>, "
        "a_ntz: ARRAY<TIMESTAMP_NTZ>, "
        "a_st: ARRAY<STRUCT<x: INT>>, "
        "a_nested: ARRAY<ARRAY<INT>>"
        ">"
    )
    zone_cases = [
        (
            "America/Los_Angeles",
            "2024-03-10 02:30:00",
            "2024-03-10",
            1710066600,
            1710057600,
            1721070000,
        ),
        (
            "America/Havana",
            "2024-03-10 00:30:00",
            "2024-03-10",
            1710048600,
            1710046800,
            1721059200,
        ),
        (
            "+05:30:45",
            "2024-03-10 02:30:00",
            "2024-03-10",
            1710017955,
            1710008955,
            1721024955,
        ),
    ]
    try:
        for tz, ntz_lit, dt_lit, exp_ntz_sec, exp_dt_sec, exp_ref_sec in zone_cases:
            spark.conf.set("spark.sql.session.timeZone", tz)

            # 1. UNION against empty array() with both TIMESTAMP_NTZ -> TIMESTAMP and DATE -> TIMESTAMP.
            union_empty = (
                spark.sql(
                    f"""
                    SELECT named_struct(
                        'ts', TIMESTAMP '2024-07-15 12:00:00',
                        'd', TIMESTAMP '2024-07-15 12:00:00',
                        'c', array()
                    ) AS s
                    UNION
                    SELECT named_struct(
                        'ts', TIMESTAMP_NTZ '{ntz_lit}',
                        'd', DATE '{dt_lit}',
                        'c', array()
                    ) AS s
                    """
                )
                .selectExpr("unix_seconds(s.ts) AS ts_sec", "unix_seconds(s.d) AS d_sec", "size(s.c) AS sz")
                .orderBy("ts_sec")
                .collect()
            )
            assert [tuple(r) for r in union_empty] == [
                (exp_ntz_sec, exp_dt_sec, 0),
                (exp_ref_sec, exp_ref_sec, 0),
            ]

            typed_branch = f"""CAST(named_struct(
                'ts', TIMESTAMP '2024-07-15 12:00:00',
                'd', TIMESTAMP '2024-07-15 12:00:00',
                'a_int', array(1),
                'a_ts', array(TIMESTAMP '2024-07-15 12:00:00'),
                'a_ntz', array(TIMESTAMP_NTZ '2024-02-02 00:00:00'),
                'a_st', array(named_struct('x', 1)),
                'a_nested', array(array(1))
            ) AS {target_ddl})"""
            empty_branch = f"""named_struct(
                'ts', TIMESTAMP_NTZ '{ntz_lit}',
                'd', DATE '{dt_lit}',
                'a_int', array(),
                'a_ts', array(),
                'a_ntz', array(),
                'a_st', array(),
                'a_nested', array(array())
            )"""
            empty_branch_ts_only = f"""named_struct(
                'ts', TIMESTAMP_NTZ '{ntz_lit}',
                'd', TIMESTAMP '2024-07-15 12:00:00',
                'a_int', array(),
                'a_ts', array(),
                'a_ntz', array(),
                'a_st', array(),
                'a_nested', array(array())
            )"""
            proj_exprs = [
                "id",
                "unix_seconds(s.ts) AS ts_sec",
                "unix_seconds(s.d) AS d_sec",
                "size(s.a_int) AS n_int",
                "size(s.a_ts) AS n_ts",
                "CAST(s.a_ntz AS STRING) AS s_ntz",
                "size(s.a_st) AS n_st",
                "size(s.a_nested) AS n_nested",
            ]
            expected_pair = [
                (0, exp_ref_sec, exp_ref_sec, 1, 1, "[2024-02-02 00:00:00]", 1, 1),
                (1, exp_ntz_sec, exp_dt_sec, 0, 0, "[]", 0, 1),
            ]
            expected_cond_pair = [
                (0, exp_ref_sec, exp_ref_sec, 1, 1, "[2024-02-02 00:00:00]", 1, 1),
                (1, exp_ntz_sec, exp_ref_sec, 0, 0, "[]", 0, 1),
            ]

            # 2. UNION & UNION ALL against array(1), array(TIMESTAMP), array(TIMESTAMP_NTZ),
            # array(named_struct('x', 1)), and array(array(1)).
            for set_kw in ("UNION", "UNION ALL"):
                set_rows = (
                    spark.sql(f"SELECT 0 AS id, {typed_branch} AS s {set_kw} SELECT 1 AS id, {empty_branch} AS s")
                    .selectExpr(*proj_exprs)
                    .orderBy("id")
                    .collect()
                )
                assert [tuple(r) for r in set_rows] == expected_pair

            # 3. UNION BY NAME (allowMissingColumns=True).
            ubn_rows = (
                spark.sql(f"SELECT 0 AS id, {typed_branch} AS s, 42 AS extra")
                .unionByName(
                    spark.sql(f"SELECT 1 AS id, {empty_branch} AS s"),
                    allowMissingColumns=True,
                )
                .selectExpr(*proj_exprs, "extra")
                .orderBy("id")
                .collect()
            )
            assert [tuple(r) for r in ubn_rows] == [
                (*expected_pair[0], 42),
                (*expected_pair[1], None),
            ]

            # 4. CASE WHEN and COALESCE.
            case_rows = (
                spark.range(2)
                .selectExpr(
                    "CAST(id AS INT) AS id",
                    f"CASE WHEN id = 0 THEN {typed_branch} ELSE {empty_branch_ts_only} END AS s",
                )
                .selectExpr(*proj_exprs)
                .orderBy("id")
                .collect()
            )
            assert [tuple(r) for r in case_rows] == expected_cond_pair

            coalesce_rows = (
                spark.range(2)
                .selectExpr(
                    "CAST(id AS INT) AS id",
                    f"COALESCE(CASE WHEN id = 0 THEN {typed_branch} END, {empty_branch_ts_only}) AS s",
                )
                .selectExpr(*proj_exprs)
                .orderBy("id")
                .collect()
            )
            assert [tuple(r) for r in coalesce_rows] == expected_cond_pair
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_empty_array_map_keys_and_column_metadata_in_session_timezone_struct_coercion(spark):
    from pyspark.sql import functions as F  # noqa: N812
    from pyspark.sql import types as T  # noqa: N812

    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        tz_specs = [
            (
                "America/Los_Angeles",
                "2024-03-10 02:30:00",
                1710066600,
                "2024-11-03 01:30:00",
                1730622600,
                "2024-07-15 12:00:00",
                1721070000,
            ),
            (
                "America/Havana",
                "2024-03-10 00:30:00",
                1710048600,
                "2024-11-03 00:30:00",
                1730608200,
                "2024-07-15 12:00:00",
                1721059200,
            ),
            (
                "+05:30:45",
                "2024-03-10 02:30:00",
                1710017955,
                "2024-11-03 01:30:00",
                1730577555,
                "2024-07-15 12:00:00",
                1721024955,
            ),
            (
                "SystemV/EST5EDT",
                "2024-04-28 02:30:00",
                1714289400,
                "2024-10-27 01:30:00",
                1730007000,
                "2024-07-15 12:00:00",
                1721059200,
            ),
        ]
        for tz, gap_lit, gap_sec, ovl_lit, ovl_sec, ref_lit, ref_sec in tz_specs:
            if is_jvm_spark() and tz in ("+05:30:45", "SystemV/EST5EDT"):
                continue
            spark.conf.set("spark.sql.session.timeZone", tz)
            for key_expr in ("array()", "array(2)", "array(array())", "named_struct('k', array())"):
                map_key_rows = spark.sql(
                    f"""
                    SELECT id, unix_seconds(s.ts) AS ts_sec, size(s.mk) AS sz_mk
                    FROM (
                        SELECT 0 AS id, named_struct('ts', TIMESTAMP '{ref_lit}', 'mk', map({key_expr}, named_struct('x', 1))) AS s
                        UNION ALL
                        SELECT 1 AS id, named_struct('ts', TIMESTAMP_NTZ '{gap_lit}', 'mk', map({key_expr}, named_struct('x', 2))) AS s
                        UNION ALL
                        SELECT 2 AS id, named_struct('ts', TIMESTAMP_NTZ '{ovl_lit}', 'mk', map({key_expr}, named_struct('x', 3))) AS s
                    )
                    ORDER BY id
                    """  # noqa: S608
                ).collect()
                assert [tuple(r) for r in map_key_rows] == [
                    (0, ref_sec, 1),
                    (1, gap_sec, 1),
                    (2, ovl_sec, 1),
                ]

            cast_rows = spark.sql(
                f"""
                SELECT
                    unix_seconds(s1.ts), size(s1.mk),
                    unix_seconds(s2.ts), size(s2.mk),
                    unix_seconds(s3.ts), size(s3.mk)
                FROM (
                    SELECT
                        CAST(
                            named_struct('ts', TIMESTAMP_NTZ '{gap_lit}', 'mk', map(array(2), named_struct('x', 2)))
                            AS STRUCT<ts: TIMESTAMP, mk: MAP<ARRAY<INT>, STRUCT<x: INT>>>
                        ) AS s1,
                        CAST(
                            named_struct('ts', TIMESTAMP_NTZ '{gap_lit}', 'mk', map(array(array()), named_struct('x', 2)))
                            AS STRUCT<ts: TIMESTAMP, mk: MAP<ARRAY<ARRAY<VOID>>, STRUCT<x: INT>>>
                        ) AS s2,
                        CAST(
                            named_struct('ts', TIMESTAMP_NTZ '{gap_lit}', 'mk', map(named_struct('k', array()), named_struct('x', 2)))
                            AS STRUCT<ts: TIMESTAMP, mk: MAP<STRUCT<k: ARRAY<VOID>>, STRUCT<x: INT>>>
                        ) AS s3
                )
                """  # noqa: S608
            ).collect()
            assert [tuple(r) for r in cast_rows] == [(gap_sec, 1, gap_sec, 1, gap_sec, 1)]

            if not is_jvm_spark():
                tight_map_key_schema = StructType(
                    [
                        StructField(
                            "s",
                            StructType(
                                [
                                    StructField("ts", TimestampType(), True),
                                    StructField(
                                        "mk",
                                        MapType(
                                            ArrayType(IntegerType(), containsNull=False),
                                            StructType([StructField("x", IntegerType(), True)]),
                                            valueContainsNull=True,
                                        ),
                                        True,
                                    ),
                                ]
                            ),
                            True,
                            metadata={"comment": "tight_map_key"},
                        )
                    ]
                )
                tight_valid = spark.sql(
                    f"""
                    SELECT named_struct(
                        'ts', TIMESTAMP_NTZ '{gap_lit}',
                        'mk', map(array(2, 3), named_struct('x', 7))
                    ) AS s
                    """
                ).to(tight_map_key_schema)
                assert tight_valid.schema["s"].metadata == {"comment": "tight_map_key"}
                assert [tuple(r) for r in tight_valid.selectExpr("unix_seconds(s.ts)", "size(s.mk)").collect()] == [
                    (gap_sec, 1)
                ]
                assert [
                    tuple(r)
                    for r in tight_valid.select(F.struct("s").alias("outer_s"))
                    .sort("outer_s")
                    .selectExpr("size(outer_s.s.mk)")
                    .collect()
                ] == [(1,)]

                tight_invalid = spark.sql(
                    f"""
                    SELECT CAST(
                        named_struct('ts', TIMESTAMP_NTZ '{gap_lit}', 'mk', map(array(2, CAST(NULL AS INT)), named_struct('x', 7)))
                        AS STRUCT<ts: TIMESTAMP_NTZ, mk: MAP<ARRAY<INT>, STRUCT<x: INT>>>
                    ) AS s
                    """
                ).to(tight_map_key_schema)
                with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|cannot contain nulls"):
                    tight_invalid.collect()

                tight_map_val_schema = StructType(
                    [
                        StructField(
                            "s",
                            StructType(
                                [
                                    StructField("ts", TimestampType(), True),
                                    StructField(
                                        "mk",
                                        MapType(
                                            IntegerType(),
                                            StructType([StructField("x", LongType(), False)]),
                                            valueContainsNull=False,
                                        ),
                                        True,
                                    ),
                                    StructField(
                                        "mp",
                                        MapType(IntegerType(), IntegerType(), valueContainsNull=False),
                                        True,
                                    ),
                                    StructField(
                                        "sub",
                                        StructType([StructField("v", LongType(), False)]),
                                        False,
                                    ),
                                ]
                            ),
                            True,
                            metadata={"comment": "tight_map_val"},
                        )
                    ]
                )
                with pytest.raises(Exception, match="nullable"):
                    spark.sql(
                        f"""
                        SELECT CAST(
                            CASE WHEN id = 0 THEN named_struct(
                                'ts', TIMESTAMP_NTZ '{gap_lit}',
                                'mk', map(1, named_struct('x', 7)),
                                'mp', map(1, 10),
                                'sub', named_struct('v', 10)
                            ) ELSE NULL END
                            AS STRUCT<
                                ts: TIMESTAMP_NTZ,
                                mk: MAP<INT, STRUCT<x: INT>>,
                                mp: MAP<INT, INT>,
                                sub: STRUCT<v: INT>
                            >
                        ) AS s
                        FROM range(2)
                        """  # noqa: S608
                    ).to(tight_map_val_schema).collect()

            target_df = spark.sql(
                f"SELECT named_struct('ts', TIMESTAMP '{ref_lit}', 'a', array(), 'aa', array(array()), 'ma', map(1, array())) AS s"
            ).withMetadata("s", {"comment": "user_col_doc"})
            src_df = spark.sql(
                f"SELECT named_struct('ts', TIMESTAMP_NTZ '{gap_lit}', 'a', array(), 'aa', array(array()), 'ma', map(2, array())) AS s"
            )
            coerced = src_df.to(target_df.schema)
            assert coerced.schema["s"].metadata == {"comment": "user_col_doc"}
            assert [
                tuple(r)
                for r in coerced.selectExpr("unix_seconds(s.ts)", "size(s.a)", "size(s.aa)", "size(s.ma)").collect()
            ] == [(gap_sec, 0, 1, 1)]
            sortable_target = spark.sql(
                f"SELECT named_struct('ts', TIMESTAMP '{ref_lit}', 'a', array()) AS s"
            ).withMetadata("s", {"comment": "user_col_doc"})
            sortable_coerced = spark.sql(f"SELECT named_struct('ts', TIMESTAMP_NTZ '{gap_lit}', 'a', array()) AS s").to(
                sortable_target.schema
            )
            wrapped_tz = sortable_coerced.select(F.struct("s").alias("outer_s"))
            assert wrapped_tz.schema["outer_s"].dataType["s"].metadata == {"comment": "user_col_doc"}
            assert len(wrapped_tz.sort("outer_s").collect()) == 1
            assert len(wrapped_tz.groupBy("outer_s").count().collect()) == 1

        spark.conf.set("spark.sql.session.timeZone", "UTC")
        utc_meta_schema = StructType(
            [
                StructField(
                    "s",
                    StructType(
                        [
                            StructField("x", IntegerType(), True),
                            StructField("a", ArrayType(NullType(), containsNull=False), True),
                        ]
                    ),
                    True,
                    metadata={"comment": "plain_meta"},
                )
            ]
        )
        utc_coerced = spark.sql("SELECT named_struct('x', 1, 'a', array()) AS s").to(utc_meta_schema)
        assert utc_coerced.schema["s"].metadata == {"comment": "plain_meta"}
        assert [tuple(r) for r in utc_coerced.selectExpr("s.x", "size(s.a)").collect()] == [(1, 0)]

        # Nested struct wrapping + sort / groupBy after metadata updates across column_op, nested_cast, and simplify_expressions.
        df_c = spark.range(2).selectExpr("CAST(id AS INT) AS c").withMetadata("c", {"comment": "old_scalar"})
        schema_c = StructType([StructField("c", IntegerType(), True, metadata={"comment": "new_scalar"})])
        out_c = df_c.to(schema_c).select(F.struct("c").alias("outer_c"))
        assert out_c.schema["outer_c"].dataType["c"].metadata == {"comment": "new_scalar"}
        assert len(out_c.sort("outer_c").collect()) == 2
        assert len(out_c.groupBy("outer_c").count().collect()) == 2

        df_s = (
            spark.range(2)
            .selectExpr("named_struct('x', CAST(id AS INT)) AS s")
            .withMetadata("s", {"comment": "old_doc"})
        )
        schema_s = StructType([StructField("s", df_s.schema["s"].dataType, True, metadata={"comment": "new_doc"})])
        out_s = df_s.to(schema_s).select(F.struct("s").alias("outer_s"))
        assert out_s.schema["outer_s"].dataType["s"].metadata == {"comment": "new_doc"}
        assert len(out_s.sort("outer_s").collect()) == 2
        assert len(out_s.groupBy("outer_s").count().collect()) == 2

        df_iv = (
            spark.range(2)
            .selectExpr("make_ym_interval(CAST(id AS INT) + 1, 2) AS iv")
            .withMetadata("iv", {"comment": "old"})
        )
        schema_iv = StructType([StructField("iv", T.YearMonthIntervalType(0, 1), True, metadata={"comment": "new"})])
        coerced_iv = df_iv.to(schema_iv)
        assert coerced_iv.schema["iv"].metadata == {"comment": "new"}
        assert (
            coerced_iv.selectExpr("concat('v=', iv) AS c").orderBy("c").collect()
            == df_iv.selectExpr("concat('v=', iv) AS c").orderBy("c").collect()
        )

        if not is_jvm_spark():
            df_tight = spark.range(2).selectExpr(
                "named_struct('x', CASE WHEN id >= 0 THEN CAST(id AS INT) ELSE NULL END) AS s"
            )
            tight_schema = StructType(
                [
                    StructField(
                        "s",
                        StructType([StructField("x", IntegerType(), False)]),
                        True,
                        metadata={"comment": "tight_meta"},
                    )
                ]
            )
            out_tight = df_tight.to(tight_schema).select(F.struct("s").alias("outer_s"))
            assert out_tight.schema["outer_s"].dataType["s"].metadata == {"comment": "tight_meta"}
            assert len(out_tight.sort("outer_s").collect()) == 2
            assert len(out_tight.groupBy("outer_s").count().collect()) == 2

        df_agg = spark.sql(
            "SELECT 1 AS grp, CASE WHEN true THEN named_struct('x', 1) ELSE named_struct('x', CAST(NULL AS INT)) END AS s"
        ).withMetadata("s", {"comment": "agg_meta"})
        agg = df_agg.groupBy("grp").agg(F.first("s").alias("fs")).withMetadata("fs", {"comment": "agg_meta"})
        out_agg = agg.select(F.struct("fs").alias("outer_fs"))
        assert out_agg.schema["outer_fs"].dataType["fs"].metadata == {"comment": "agg_meta"}
        assert len(out_agg.sort("outer_fs").collect()) == 1

        if hasattr(T, "VariantType"):
            df_v = spark.range(2).selectExpr("""parse_json(concat('{"a": ', CAST(id AS STRING), '}')) AS v""")
            schema_v = StructType([StructField("v", T.VariantType(), True, metadata={"comment": "vdoc"})])
            coerced_v = df_v.to(schema_v)
            assert coerced_v.schema["v"].metadata == {"comment": "vdoc"}
            assert (
                coerced_v.selectExpr("to_json(named_struct('v', v)) AS j").orderBy("j").collect()
                == df_v.selectExpr("to_json(named_struct('v', v)) AS j").orderBy("j").collect()
            )

        dup_wide = spark.sql("SELECT struct(1 AS a, CAST(10 AS BIGINT) AS a) AS s")
        dup_wide_meta = dup_wide.withMetadata("s", {"comment": "m1"})
        dup_narrow = spark.sql("SELECT struct(2 AS a, 20 AS a) AS s")
        dup_meta = dup_narrow.withMetadata("s", {"comment": "m2"})
        dup_union_uncoerced_first = dup_wide_meta.unionAll(dup_narrow)
        assert dup_union_uncoerced_first.schema["s"].metadata == {"comment": "m1"}
        assert sorted([r[0] for r in dup_union_uncoerced_first.selectExpr("CAST(s AS STRING)").collect()]) == [
            "{1, 10}",
            "{2, 20}",
        ]
        if not is_jvm_spark():
            for dup_union in (dup_wide.unionAll(dup_meta), dup_meta.unionAll(dup_wide)):
                assert dup_union.schema["s"].metadata == {"comment": "m2"}
                assert sorted([r[0] for r in dup_union.selectExpr("CAST(s AS STRING)").collect()]) == [
                    "{1, 10}",
                    "{2, 20}",
                ]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_set_operation_and_to_schema_metadata_preservation_across_temporal_and_interval_coercions(spark):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    prev_ansi = spark.conf.get("spark.sql.ansi.enabled")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        m1 = {"comment": "m1"}
        m2 = {"comment": "m2"}

        # 1. Top-level INTERVAL (YEAR vs YEAR TO MONTH, and HOUR vs DAY TO SECOND) across set operations.
        iv_y = spark.sql("SELECT INTERVAL '1' YEAR AS iv")
        iv_y_m1 = iv_y.withMetadata("iv", m1)
        iv_ym = spark.sql("SELECT INTERVAL '2-3' YEAR TO MONTH AS iv")
        iv_ym_m1 = iv_ym.withMetadata("iv", m1)
        iv_ym_m2 = iv_ym.withMetadata("iv", m2)

        assert iv_ym_m1.unionAll(iv_y).schema["iv"].metadata == m1
        assert iv_ym_m1.exceptAll(iv_y).schema["iv"].metadata == m1
        assert iv_ym_m1.intersectAll(iv_y).schema["iv"].metadata == m1

        iv_h = spark.sql("SELECT INTERVAL '5' HOUR AS iv")
        iv_h_m1 = iv_h.withMetadata("iv", m1)
        iv_ds = spark.sql("SELECT INTERVAL '1 02:03:04' DAY TO SECOND AS iv")
        iv_ds_m2 = iv_ds.withMetadata("iv", m2)

        if not is_jvm_spark():
            for df_iv in (
                iv_y_m1.unionAll(iv_ym),
                iv_ym.unionAll(iv_y_m1),
                iv_y_m1.union(iv_ym).distinct(),
                iv_y_m1.exceptAll(iv_ym),
                iv_y_m1.exceptAll(iv_ym_m2),
                iv_y_m1.subtract(iv_ym),
                iv_y_m1.intersect(iv_ym),
                iv_y_m1.intersectAll(iv_ym),
            ):
                assert df_iv.schema["iv"].metadata == m1
                wrapped_iv = df_iv.select(F.struct("iv").alias("outer"))
                assert wrapped_iv.schema["outer"].dataType["iv"].metadata == m1
            assert iv_y_m1.unionAll(iv_ym_m2).schema["iv"].metadata == m2
            assert sorted(
                [tuple(r) for r in iv_y_m1.unionAll(iv_ym).selectExpr("typeof(iv)", "CAST(iv AS STRING)").collect()]
            ) == [
                ("interval year to month", "INTERVAL '1-0' YEAR TO MONTH"),
                ("interval year to month", "INTERVAL '2-3' YEAR TO MONTH"),
            ]

            for df_dt_iv in (
                iv_h_m1.unionAll(iv_ds),
                iv_ds.unionAll(iv_h_m1),
                iv_h_m1.union(iv_ds).distinct(),
                iv_h_m1.exceptAll(iv_ds),
                iv_h_m1.exceptAll(iv_ds_m2),
                iv_h_m1.subtract(iv_ds),
                iv_h_m1.intersect(iv_ds),
                iv_h_m1.intersectAll(iv_ds),
            ):
                assert df_dt_iv.schema["iv"].metadata == m1
            assert iv_h_m1.unionAll(iv_ds_m2).schema["iv"].metadata == m2

        # 2. Duplicate-field and reordered unique-field structs mixing TIMESTAMP_NTZ, DATE, TIMESTAMP, and INT -> BIGINT.
        dw_ntz = spark.sql("SELECT struct(1 AS a, TIMESTAMP '2024-07-15 12:00:00' AS a) AS s")
        dn_ntz_m2 = spark.sql("SELECT struct(2 AS a, TIMESTAMP_NTZ '2024-07-15 12:00:00' AS a) AS s").withMetadata(
            "s", m2
        )
        reord_lhs = spark.sql("SELECT struct(DATE '2024-03-10' AS d, 1 AS a) AS s").withMetadata("s", m1)
        reord_rhs = spark.sql("SELECT struct(CAST(2 AS BIGINT) AS a, TIMESTAMP '2024-07-15 12:00:00' AS d) AS s")
        dup_dt_m1 = spark.sql("SELECT struct(1 AS a, DATE '2024-03-10' AS a) AS s").withMetadata("s", m1)
        dup_ts = spark.sql("SELECT struct(CAST(2 AS BIGINT) AS a, TIMESTAMP '2024-07-15 12:00:00' AS a) AS s")

        if not is_jvm_spark():
            for dup_op in (
                dw_ntz.unionAll(dn_ntz_m2),
                dn_ntz_m2.unionAll(dw_ntz),
                dn_ntz_m2.union(dw_ntz).distinct(),
                dn_ntz_m2.intersect(dw_ntz),
                dn_ntz_m2.subtract(dw_ntz),
            ):
                assert dup_op.schema["s"].metadata == m2
                wrapped_dup = dup_op.select(F.struct("s").alias("outer"))
                assert wrapped_dup.schema["outer"].dataType["s"].metadata == m2
            assert sorted([r[0] for r in dw_ntz.unionAll(dn_ntz_m2).selectExpr("CAST(s AS STRING)").collect()]) == [
                "{1, 2024-07-15 12:00:00}",
                "{2, 2024-07-15 12:00:00}",
            ]

            for reord_op in (
                reord_lhs.unionByName(reord_rhs, allowMissingColumns=False),
                reord_lhs.unionByName(reord_rhs, allowMissingColumns=True),
                reord_rhs.unionByName(reord_lhs, allowMissingColumns=False),
                reord_rhs.unionByName(reord_lhs, allowMissingColumns=True),
                reord_lhs.unionByName(reord_rhs, allowMissingColumns=False).distinct(),
            ):
                assert reord_op.schema["s"].metadata == m1
                wrapped_reord = reord_op.select(F.struct("s").alias("outer"))
                assert wrapped_reord.schema["outer"].dataType["s"].metadata == m1
            for bad_reord_op in (
                reord_lhs.unionAll(reord_rhs),
                reord_lhs.intersect(reord_rhs),
                reord_lhs.subtract(reord_rhs),
            ):
                with pytest.raises(Exception):  # noqa: B017, PT011
                    bad_reord_op.collect()
            reord_rows = sorted(
                [
                    tuple(r)
                    for r in reord_rhs.unionByName(reord_lhs, allowMissingColumns=False)
                    .select(F.struct("s").alias("outer"))
                    .sort("outer")
                    .selectExpr("outer.s.a", "unix_seconds(outer.s.d)")
                    .collect()
                ]
            )
            assert reord_rows == [(1, 1710057600), (2, 1721070000)]

            for dup_dt_op in (
                dup_dt_m1.unionAll(dup_ts),
                dup_ts.unionAll(dup_dt_m1),
                dup_dt_m1.union(dup_ts).distinct(),
                dup_dt_m1.intersect(dup_ts),
                dup_dt_m1.subtract(dup_ts),
            ):
                assert dup_dt_op.schema["s"].metadata == m1

            spark.conf.set("spark.sql.ansi.enabled", "false")
            dup_str = spark.sql("SELECT struct(1 AS a, '2024-03-10' AS a) AS s")
            for dup_dstr_op in (
                dup_str.unionAll(dup_dt_m1),
                dup_dt_m1.unionAll(dup_str),
                dup_dt_m1.intersect(dup_str),
                dup_dt_m1.subtract(dup_str),
            ):
                assert dup_dstr_op.schema["s"].metadata == m1
            spark.conf.set("spark.sql.ansi.enabled", prev_ansi)

        # 3. df.to(schema) add ({} -> m1), replace (m1 -> m2), and clear (m1 -> {}) on INTERVAL, TIMESTAMP->STRING,
        #    and duplicate-field structs, including post-OptimizeProjections F.struct(col) metadata preservation.
        iv_base = spark.range(2).selectExpr("make_ym_interval(CAST(id AS INT) + 1, 0) AS iv")
        for target_meta in (m1, m2, {}):
            if is_jvm_spark() and not target_meta:
                continue
            src = iv_base if target_meta == m1 else iv_base.withMetadata("iv", m1)
            to_iv = src.to(StructType([StructField("iv", T.YearMonthIntervalType(0, 1), True, metadata=target_meta)]))
            assert to_iv.schema["iv"].metadata == target_meta
            wrapped = to_iv.select(F.struct("iv").alias("outer"))
            assert wrapped.schema["outer"].dataType["iv"].metadata == target_meta
            assert [r[0] for r in wrapped.sort("outer").selectExpr("CAST(outer.iv AS STRING)").collect()] == [
                "INTERVAL '1-0' YEAR TO MONTH",
                "INTERVAL '2-0' YEAR TO MONTH",
            ]
            assert len(wrapped.groupBy("outer").count().select("count").collect()) == 2

        ts_base = spark.range(2).selectExpr(
            "CASE WHEN id = 0 THEN TIMESTAMP '2024-07-15 12:00:00' ELSE TIMESTAMP '2024-01-15 08:30:00' END AS ts"
        )
        for target_meta in (m1, m2, {}):
            if is_jvm_spark() and not target_meta:
                continue
            src = ts_base if target_meta == m1 else ts_base.withMetadata("ts", m1)
            to_str = src.to(StructType([StructField("ts", T.StringType(), True, metadata=target_meta)]))
            assert to_str.schema["ts"].metadata == target_meta
            wrapped = to_str.select(F.struct("ts").alias("outer"))
            assert wrapped.schema["outer"].dataType["ts"].metadata == target_meta
            assert [r[0] for r in wrapped.sort("outer").selectExpr("outer.ts").collect()] == [
                "2024-01-15 08:30:00",
                "2024-07-15 12:00:00",
            ]
            assert len(wrapped.groupBy("outer").count().collect()) == 2

        if not is_jvm_spark():
            dup_same = spark.range(2).selectExpr("struct(CAST(id AS INT) AS a, CAST(id + 10 AS BIGINT) AS a) AS s")
            dup_same_type = StructType([StructField("a", IntegerType(), False), StructField("a", LongType(), False)])
            dup_tz = spark.range(2).selectExpr(
                "struct(CAST(id AS INT) AS a, "
                "CASE WHEN id = 0 THEN TIMESTAMP_NTZ '2024-03-10 02:30:00' "
                "ELSE TIMESTAMP_NTZ '2024-07-15 12:00:00' END AS a) AS s"
            )
            dup_tz_type = StructType([StructField("a", IntegerType(), True), StructField("a", TimestampType(), True)])
            for dup_df, dup_dt, expected_strs in (
                (dup_same, dup_same_type, ["{0, 10}", "{1, 11}"]),
                (dup_tz, dup_tz_type, ["{0, 2024-03-10 03:30:00}", "{1, 2024-07-15 12:00:00}"]),
            ):
                for target_meta in (m1, m2, {}):
                    src = dup_df if target_meta == m1 else dup_df.withMetadata("s", m1)
                    to_dup = src.to(StructType([StructField("s", dup_dt, True, metadata=target_meta)]))
                    assert to_dup.schema["s"].metadata == target_meta
                    wrapped = to_dup.select(F.struct("s").alias("outer"))
                    assert wrapped.schema["outer"].dataType["s"].metadata == target_meta
                    assert [
                        r[0] for r in wrapped.sort("outer").selectExpr("CAST(outer.s AS STRING)").collect()
                    ] == expected_strs
                    assert sorted(
                        [
                            tuple(r)
                            for r in wrapped.groupBy("outer")
                            .count()
                            .selectExpr("CAST(outer.s AS STRING)", "count")
                            .collect()
                        ]
                    ) == [(s, 1) for s in expected_strs]
    finally:
        spark.conf.set("spark.sql.ansi.enabled", prev_ansi)
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail Arrow container encodings, nanosecond timestamps, and non-Arrow session zones",
)
def test_nested_try_cast_date_start_of_day_nanosecond_and_overflow_bubble_up(spark, tmp_path):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    prev_ansi = spark.conf.get("spark.sql.ansi.enabled")
    try:
        # 1. America/Toronto 1919-03-31 midnight was skipped (23:30 -> 00:30); DATE -> TIMESTAMP uses atStartOfDay.
        spark.conf.set("spark.sql.session.timeZone", "America/Toronto")
        spark.conf.set("spark.sql.ansi.enabled", "true")
        tor = (
            spark.range(2)
            .selectExpr(
                "CAST(CAST(DATE '1919-03-31' AS TIMESTAMP) AS STRING) AS flat_s",
                "unix_micros(CAST(DATE '1919-03-31' AS TIMESTAMP)) AS flat_us",
                "CAST(TRY_CAST(DATE '1919-03-31' AS TIMESTAMP) AS STRING) AS try_flat_s",
                "CAST(CAST(named_struct('d', DATE '1919-03-31') AS STRUCT<d: TIMESTAMP>).d AS STRING) AS struct_s",
                "transform(TRY_CAST(array(DATE '1919-03-31', NULL) AS ARRAY<TIMESTAMP>), x -> CAST(x AS STRING)) AS arr_s",
            )
            .collect()[0]
        )
        assert tor.flat_s == "1919-03-31 00:30:00"
        assert tor.flat_us == -1601753400000000
        assert tor.try_flat_s == "1919-03-31 00:30:00"
        assert tor.struct_s == "1919-03-31 00:30:00"
        assert tor.arr_s == ["1919-03-31 00:30:00", None]

        # 2. Nested TRY_CAST & CAST across +05:30:45, SystemV/EST5EDT, and America/New_York DST overlap/gap.
        for tz, expected_utc_us in (
            ("+05:30:45", 1705320000000000 - 19845 * 1_000_000),
            ("SystemV/EST5EDT", 1705320000000000 + 18000 * 1_000_000),
        ):
            spark.conf.set("spark.sql.session.timeZone", tz)
            row_tz = (
                spark.range(1)
                .selectExpr(
                    "unix_micros(TRY_CAST(named_struct('ts', TIMESTAMP_NTZ '2024-01-15 12:00:00') AS STRUCT<ts: TIMESTAMP>).ts) AS u1",
                    "unix_micros(CAST(named_struct('ts', TIMESTAMP_NTZ '2024-01-15 12:00:00') AS STRUCT<ts: TIMESTAMP>).ts) AS u2",
                )
                .collect()[0]
            )
            assert (row_tz.u1, row_tz.u2) == (expected_utc_us, expected_utc_us)

        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        ny = (
            spark.range(1)
            .selectExpr(
                "TRY_CAST(named_struct('ov', TIMESTAMP_NTZ '2024-11-03 01:30:00', 'gap', TIMESTAMP_NTZ '2024-03-10 02:30:00') "
                "  AS STRUCT<ov: TIMESTAMP, gap: TIMESTAMP>) AS s"
            )
            .selectExpr("unix_micros(s.ov) AS ov_us", "unix_micros(s.gap) AS gap_us")
            .collect()[0]
        )
        assert (ny.ov_us, ny.gap_us) == (1730611800000000, 1710055800000000)

        # 3. Nested TRY_CAST overflow (nullable child -> NULL; non-nullable Map key -> NULL map row),
        #    masked NULL outer struct under CAST, and FixedSizeList / LargeList / Dictionary shells.
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        i64_max = (1 << 63) - 1
        pa_tbl = pa.table(
            {
                "id": pa.array([0, 1], type=pa.int32()),
                "s_max": pa.StructArray.from_arrays([pa.array([i64_max, 0], type=pa.timestamp("us"))], names=["ts"]),
                "m_max": pa.MapArray.from_arrays(
                    [0, 1, 2],
                    pa.array([i64_max, 0], type=pa.timestamp("us")),
                    pa.array([10, 20], type=pa.int32()),
                ),
                "s_masked": pa.StructArray.from_arrays(
                    [pa.array([i64_max, 0], type=pa.timestamp("us"))],
                    names=["ts"],
                    mask=pa.array([True, False]),
                ),
                "fsl_ts": pa.FixedSizeListArray.from_arrays(
                    pa.array([1705320000000000, 1705320000000000], type=pa.timestamp("us")), 1
                ),
                "ll_ts": pa.LargeListArray.from_arrays(
                    [0, 1, 2], pa.array([1705320000000000, 1705320000000000], type=pa.timestamp("us"))
                ),
                "dict_ts": pa.DictionaryArray.from_arrays(
                    pa.array([0, 0], type=pa.int32()), pa.array([1705320000000000], type=pa.timestamp("us"))
                ),
            }
        )
        ov_schema = StructType(
            [
                StructField("id", IntegerType(), False),
                StructField("s_max", StructType([StructField("ts", TimestampNTZType(), True)]), True),
                StructField("m_max", MapType(TimestampNTZType(), IntegerType()), True),
                StructField("s_masked", StructType([StructField("ts", TimestampNTZType(), True)]), True),
                StructField("fsl_ts", ArrayType(TimestampNTZType()), True),
                StructField("ll_ts", ArrayType(TimestampNTZType()), True),
                StructField("dict_ts", TimestampNTZType(), True),
            ]
        )
        df_ov = spark.createDataFrame(pa_tbl, schema=ov_schema)
        spark.conf.set("spark.sql.session.timeZone", "SystemV/EST5EDT")
        res_ov = (
            df_ov.selectExpr(
                "id",
                "TRY_CAST(s_max AS STRUCT<ts: TIMESTAMP>) AS ts_struct",
                "TRY_CAST(m_max AS MAP<TIMESTAMP, INT>) AS ts_map",
                "CAST(s_masked AS STRUCT<ts: TIMESTAMP>) AS masked_cast",
                "unix_micros(CAST(fsl_ts AS ARRAY<TIMESTAMP>)[0]) AS fsl_u",
                "unix_micros(TRY_CAST(ll_ts AS ARRAY<TIMESTAMP>)[0]) AS ll_u",
                "unix_micros(TRY_CAST(dict_ts AS TIMESTAMP)) AS dict_u",
            )
            .selectExpr(
                "id",
                "ts_struct.ts IS NULL AS s_elem_is_null",
                "ts_struct IS NULL AS s_outer_is_null",
                "ts_map IS NULL AS map_is_null",
                "masked_cast IS NULL AS masked_is_null",
                "fsl_u",
                "ll_u",
                "dict_u",
            )
            .orderBy("id")
            .collect()
        )
        assert (
            res_ov[0].s_elem_is_null,
            res_ov[0].s_outer_is_null,
            res_ov[0].map_is_null,
            res_ov[0].masked_is_null,
        ) == (
            True,
            False,
            True,
            True,
        )
        assert (res_ov[1].s_elem_is_null, res_ov[1].map_is_null, res_ov[1].masked_is_null) == (False, False, False)
        exp_est = 1705320000000000 + 18000 * 1_000_000
        assert all((r.fsl_u, r.ll_u, r.dict_u) == (exp_est, exp_est, exp_est) for r in res_ov)

        with pytest.raises(Exception) as exc:  # noqa: PT011
            df_ov.selectExpr("CAST(s_max AS STRUCT<ts: TIMESTAMP>)").collect()
        assert "DATETIME_OVERFLOW" in str(exc.value) or "overflow" in str(exc.value).lower()

        # 4. Timestamp(Nanosecond) sub-microsecond preservation & pre-epoch Euclidean floor (-1 ns -> -1 us).
        ns_in = str(tmp_path / "ns_in.parquet")
        ns_out = str(tmp_path / "ns_out.parquet")
        pq.write_table(
            pa.table(
                {
                    "id": pa.array([0, 1, 2], type=pa.int32()),
                    "ns_ntz": pa.array([-1, -1_000_000_001, 123_456_789], type=pa.timestamp("ns")),
                    "ns_struct": pa.StructArray.from_arrays(
                        [pa.array([-1, -1_000_000_001, 123_456_789], type=pa.timestamp("ns"))],
                        names=["t"],
                    ),
                }
            ),
            ns_in,
            version="2.6",
        )
        df_ns = spark.read.parquet(ns_in)
        spark.conf.set("spark.sql.session.timeZone", "+05:30:45")
        df_ns.selectExpr(
            "id",
            "convert_timezone('UTC', '+05:30:45', ns_ntz) AS conv_ns",
            "unix_micros(CAST(ns_ntz AS TIMESTAMP)) AS cast_us",
            "unix_micros(TRY_CAST(ns_struct AS STRUCT<t: TIMESTAMP>).t) AS nested_us",
        ).write.mode("overwrite").parquet(ns_out)
        arrow_conv = pq.read_table(ns_out).sort_by("id")
        assert arrow_conv["conv_ns"].type == pa.timestamp("ns")
        offset_ns = 19845 * 1_000_000_000
        assert arrow_conv["conv_ns"].cast(pa.int64()).to_pylist() == [
            -1 + offset_ns,
            -1_000_000_001 + offset_ns,
            123_456_789 + offset_ns,
        ]
        expected_us = [-1 - 19845_000_000, -1_000_001 - 19845_000_000, 123_456 - 19845_000_000]
        assert arrow_conv["cast_us"].to_pylist() == expected_us
        assert arrow_conv["nested_us"].to_pylist() == expected_us
    finally:
        spark.conf.set("spark.sql.ansi.enabled", prev_ansi)
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


@pytest.mark.spark(
    skip_if_jvm=True, reason="Covers Sail Arrow ListView/LargeListView/Union and Dictionary/RunEndEncoded timestamps"
)
def test_arrow_list_view_union_and_encoded_timestamp_functions(spark, tmp_path):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    # 2024-03-10 06:30:00 UTC -> 2024-03-09 22:30:00 PST (America/Los_Angeles)
    utc_us = 1_710_052_200_000_000
    day_2024_03_09 = 19_791  # 2024-03-09

    lv_left_path = tmp_path / "lv_left.arrow"
    lv_right_path = tmp_path / "lv_right.arrow"
    u_left = pa.UnionArray.from_dense(
        pa.array([0], type=pa.int8()),
        pa.array([0], type=pa.int32()),
        [pa.array([utc_us], type=pa.timestamp("us", tz=None))],
        field_names=["ts"],
    )
    u_right = pa.UnionArray.from_dense(
        pa.array([0], type=pa.int8()),
        pa.array([0], type=pa.int32()),
        [pa.array([utc_us], type=pa.timestamp("us", tz="UTC"))],
        field_names=["ts"],
    )
    lv_left = pa.table(
        {
            "id": pa.array([1], type=pa.int32()),
            "lv_d": pa.array([[day_2024_03_09]], type=pa.list_view(pa.date32())),
            "llv_d": pa.array([[day_2024_03_09]], type=pa.large_list_view(pa.date32())),
            "lv_ntz": pa.array([[utc_us]], type=pa.list_view(pa.timestamp("us", tz=None))),
            "u_ts": u_left,
        }
    )
    lv_right = pa.table(
        {
            "id": pa.array([2], type=pa.int32()),
            "lv_d": pa.array([[utc_us]], type=pa.list_view(pa.timestamp("us", tz="UTC"))),
            "llv_d": pa.array([[utc_us]], type=pa.large_list_view(pa.timestamp("us", tz="UTC"))),
            "lv_ntz": pa.array([[utc_us]], type=pa.list_view(pa.timestamp("us", tz="UTC"))),
            "u_ts": u_right,
        }
    )
    for path, tbl in ((lv_left_path, lv_left), (lv_right_path, lv_right)):
        with pa.ipc.new_file(str(path), tbl.schema) as writer:
            writer.write_table(tbl)

    enc_path = tmp_path / "encoded_ts.arrow"
    dict_ts = pa.DictionaryArray.from_arrays(
        pa.array([0, None], type=pa.int32()),
        pa.array([utc_us], type=pa.timestamp("us", tz="UTC")),
    )
    ree_ts = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2], type=pa.int32()),
        pa.array([utc_us, None], type=pa.timestamp("us", tz="UTC")),
    )
    enc_tbl = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int32()),
            "dict_ts": dict_ts,
            "ree_ts": ree_ts,
        }
    )
    with pa.ipc.new_file(str(enc_path), enc_tbl.schema) as writer:
        writer.write_table(enc_tbl)

    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        df_l = spark.read.format("arrow").load(str(lv_left_path))
        df_r = spark.read.format("arrow").load(str(lv_right_path))
        union_rows = (
            df_l.unionAll(df_r)
            .selectExpr(
                "id",
                "CAST(lv_d AS STRING) AS lvd",
                "CAST(llv_d AS STRING) AS llvd",
                "CAST(lv_ntz AS STRING) AS lvntz",
            )
            .orderBy("id")
            .collect()
        )
        assert [tuple(r) for r in union_rows] == [
            (1, "[2024-03-09 00:00:00]", "[2024-03-09 00:00:00]", "[2024-03-10 06:30:00]"),
            (2, "[2024-03-09 22:30:00]", "[2024-03-09 22:30:00]", "[2024-03-09 22:30:00]"),
        ]
        u_out_dir = tmp_path / "u_out"
        df_l.unionAll(df_r).select("id", "u_ts").coalesce(1).orderBy("id").write.format("arrow").save(str(u_out_dir))
        u_out_files = sorted(u_out_dir.glob("*.arrow"))
        assert len(u_out_files) == 1
        with pa.ipc.open_file(str(u_out_files[0])) as reader:
            u_out_tbl = reader.read_all()
        u_col = u_out_tbl.column("u_ts").combine_chunks()
        assert pa.types.is_union(u_col.type)
        assert u_col.field(0).cast(pa.int64()).to_pylist() == [utc_us + 7 * 3_600_000_000, utc_us]
        assert df_l.selectExpr("array_contains(lv_ntz, TIMESTAMP '2024-03-10 06:30:00')").collect()[0][0] is True

        df_enc = spark.read.format("arrow").load(str(enc_path))
        for col_name in ("dict_ts", "ree_ts"):
            rows = (
                df_enc.selectExpr(
                    "id",
                    f"CAST(CAST({col_name} AS DATE) AS STRING) AS d",
                    f"hour({col_name}) AS h",
                    f"CAST(date_trunc('DAY', {col_name}) AS STRING) AS dt",
                    f"CAST({col_name} + INTERVAL '1' DAY AS STRING) AS plus_day",
                    f"CAST(({col_name} + INTERVAL '1' DAY) - {col_name} AS STRING) AS diff_day",
                )
                .orderBy("id")
                .collect()
            )
            assert [tuple(r) for r in rows] == [
                (
                    1,
                    "2024-03-09",
                    22,
                    "2024-03-09 00:00:00",
                    "2024-03-10 22:30:00",
                    "INTERVAL '1 00:00:00' DAY TO SECOND",
                ),
                (2, None, None, None, None, None),
            ]

        spark.conf.set("spark.sql.session.timeZone", "UTC")
        utc_rows = (
            df_enc.selectExpr(
                "id",
                "CAST(dict_ts + INTERVAL '1' HOUR AS STRING) AS dp",
                "CAST((ree_ts + INTERVAL '2' HOUR) - dict_ts AS STRING) AS rd",
            )
            .orderBy("id")
            .collect()
        )
        assert [tuple(r) for r in utc_rows] == [
            (1, "2024-03-10 07:30:00", "INTERVAL '0 02:00:00' DAY TO SECOND"),
            (2, None, None),
        ]
        u_utc_dir = tmp_path / "u_utc_out"
        df_l.unionAll(df_r).select("id", "u_ts").coalesce(1).orderBy("id").write.format("arrow").save(str(u_utc_dir))
        u_utc_files = sorted(u_utc_dir.glob("*.arrow"))
        assert len(u_utc_files) == 1
        with pa.ipc.open_file(str(u_utc_files[0])) as reader:
            u_utc_tbl = reader.read_all()
        assert u_utc_tbl.column("u_ts").combine_chunks().field(0).cast(pa.int64()).to_pylist() == [utc_us, utc_us]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers ConvertTz on non-nullable outer RunEndEncoded/Dictionary columns containing NULL runs/values",
)
def test_convert_tz_non_nullable_encoded_with_inner_nulls(spark, tmp_path):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    utc_us = 1_710_052_200_000_000  # 2024-03-10 06:30:00 UTC

    dict_ts = pa.DictionaryArray.from_arrays(
        pa.array([0, 1], type=pa.int32()),
        pa.array([utc_us, None], type=pa.timestamp("us", tz="UTC")),
    )
    ree_ts = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2], type=pa.int32()),
        pa.array([utc_us, None], type=pa.timestamp("us", tz="UTC")),
    )
    dict_ntz = pa.DictionaryArray.from_arrays(
        pa.array([0, 1], type=pa.int32()),
        pa.array([utc_us, None], type=pa.timestamp("us", tz=None)),
    )
    ree_ntz = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2], type=pa.int32()),
        pa.array([utc_us, None], type=pa.timestamp("us", tz=None)),
    )
    schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False),
            pa.field("dict_ts", dict_ts.type, nullable=False),
            pa.field("ree_ts", ree_ts.type, nullable=False),
            pa.field("dict_ntz", dict_ntz.type, nullable=False),
            pa.field("ree_ntz", ree_ntz.type, nullable=False),
        ]
    )
    path = tmp_path / "non_nullable_encoded_ts.arrow"
    tbl = pa.table([pa.array([1, 2], type=pa.int32()), dict_ts, ree_ts, dict_ntz, ree_ntz], schema=schema)
    with pa.ipc.new_file(str(path), tbl.schema) as writer:
        writer.write_table(tbl)

    try:
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        df = spark.read.format("arrow").load(str(path))
        rows = (
            df.selectExpr(
                "id",
                "CAST(CAST(dict_ts AS TIMESTAMP_NTZ) AS STRING) AS d_ntz",
                "CAST(CAST(ree_ts AS TIMESTAMP_NTZ) AS STRING) AS r_ntz",
                "CAST(CAST(dict_ntz AS TIMESTAMP) AS STRING) AS d_ltz",
                "CAST(CAST(ree_ntz AS TIMESTAMP) AS STRING) AS r_ltz",
                "CAST(convert_timezone('UTC', 'America/New_York', dict_ntz) AS STRING) AS d_ctz",
                "CAST(convert_timezone('UTC', 'America/New_York', ree_ntz) AS STRING) AS r_ctz",
                "CAST(convert_timezone('UTC', 'America/New_York', dict_ts) AS STRING) AS d_ts_ctz",
                "CAST(convert_timezone('UTC', 'America/New_York', ree_ts) AS STRING) AS r_ts_ctz",
            )
            .orderBy("id")
            .collect()
        )
        assert [tuple(r) for r in rows] == [
            (
                1,
                "2024-03-10 01:30:00",
                "2024-03-10 01:30:00",
                "2024-03-10 06:30:00",
                "2024-03-10 06:30:00",
                "2024-03-10 01:30:00",
                "2024-03-10 01:30:00",
                "2024-03-09 20:30:00",
                "2024-03-09 20:30:00",
            ),
            (2, None, None, None, None, None, None, None, None),
        ]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Timestamp(Nanosecond) constant-offset + INTERVAL and subtraction preserving nanosecond precision",
)
def test_nanosecond_timestamp_constant_offset_arithmetic_preserves_precision(spark, tmp_path):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    t1_ns = 1_700_000_000_123_456_789
    t2_ns = 1_700_000_001_123_457_578  # t1_ns + 1_000_000_789 ns

    ts_a = pa.array([t1_ns], type=pa.timestamp("ns", tz="UTC"))
    ts_b = pa.array([t2_ns], type=pa.timestamp("ns", tz="UTC"))
    dict_ns = pa.DictionaryArray.from_arrays(pa.array([0], type=pa.int32()), ts_a)
    ree_ns = pa.RunEndEncodedArray.from_arrays(pa.array([1], type=pa.int32()), ts_b)

    path = tmp_path / "ns_ts.arrow"
    tbl = pa.table({"a": ts_a, "b": ts_b, "d_a": dict_ns, "r_b": ree_ns})
    with pa.ipc.new_file(str(path), tbl.schema) as writer:
        writer.write_table(tbl)

    try:
        for tz in ("UTC", "+05:30"):
            spark.conf.set("spark.sql.session.timeZone", tz)
            out_dir = tmp_path / f"ns_out_{tz.replace('+', 'p').replace(':', '_')}"
            (
                spark.read.format("arrow")
                .load(str(path))
                .selectExpr(
                    "a + INTERVAL '1' SECOND AS a_plus_1s",
                    "b - a AS diff_ns",
                    "d_a + INTERVAL '1' SECOND AS dict_plus_1s",
                    "r_b - d_a AS enc_diff_ns",
                )
                .coalesce(1)
                .write.format("arrow")
                .save(str(out_dir))
            )
            out_files = sorted(out_dir.glob("*.arrow"))
            assert len(out_files) == 1
            with pa.ipc.open_file(str(out_files[0])) as reader:
                out_tbl = reader.read_all()
            assert out_tbl.schema.field("a_plus_1s").type == pa.timestamp("ns", tz="UTC")
            assert out_tbl.schema.field("diff_ns").type == pa.duration("ns")
            assert out_tbl.schema.field("dict_plus_1s").type == pa.timestamp("ns", tz="UTC")
            assert out_tbl.schema.field("enc_diff_ns").type == pa.duration("ns")
            assert out_tbl.column("a_plus_1s").cast(pa.int64()).to_pylist() == [t1_ns + 1_000_000_000]
            assert out_tbl.column("diff_ns").cast(pa.int64()).to_pylist() == [t2_ns - t1_ns]
            assert out_tbl.column("dict_plus_1s").cast(pa.int64()).to_pylist() == [t1_ns + 1_000_000_000]
            assert out_tbl.column("enc_diff_ns").cast(pa.int64()).to_pylist() == [t2_ns - t1_ns]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers convert_timezone/from_utc_timestamp/to_utc_timestamp on Dictionary/REE Utf8 and mixed-unit mixed-tz timestamp subtraction",
)
def test_encoded_utf8_timezone_udfs_and_mixed_unit_tz_subtraction(spark, tmp_path):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")

    # 1. Dictionary and RunEndEncoded Utf8 columns with convert_timezone / from_utc_timestamp / to_utc_timestamp.
    dict_utf8 = pa.DictionaryArray.from_arrays(
        pa.array([0, None], type=pa.int32()),
        pa.array(["2024-07-15 12:30:00"], type=pa.string()),
    )
    ree_utf8 = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2], type=pa.int32()),
        pa.array(["2024-07-15 12:30:00", None], type=pa.string()),
    )
    utf8_path = tmp_path / "encoded_utf8_tz.arrow"
    utf8_tbl = pa.table(
        {
            "id": pa.array([0, 1], type=pa.int32()),
            "d_s": dict_utf8,
            "r_s": ree_utf8,
        }
    )
    with pa.ipc.new_file(str(utf8_path), utf8_tbl.schema) as writer:
        writer.write_table(utf8_tbl)

    # 2. Mixed-unit + mixed-timezone Timestamp(ns, America/New_York) - Timestamp(us, UTC) in constant-offset sessions.
    t_ny_ns = 1_700_000_001_123_456_789
    t_utc_us = 1_700_000_000_123_456
    ts_ny_ns = pa.array([t_ny_ns], type=pa.timestamp("ns", tz="America/New_York"))
    ts_utc_us = pa.array([t_utc_us], type=pa.timestamp("us", tz="UTC"))
    mixed_path = tmp_path / "mixed_unit_tz_sub.arrow"
    mixed_tbl = pa.table({"ts_ny": ts_ny_ns, "ts_utc": ts_utc_us})
    with pa.ipc.new_file(str(mixed_path), mixed_tbl.schema) as writer:
        writer.write_table(mixed_tbl)

    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        rows = (
            spark.read.format("arrow")
            .load(str(utf8_path))
            .selectExpr(
                "id",
                "CAST(convert_timezone('UTC', 'America/New_York', d_s) AS STRING) AS d_ctz",
                "CAST(convert_timezone('UTC', 'America/New_York', r_s) AS STRING) AS r_ctz",
                "CAST(from_utc_timestamp(d_s, 'America/New_York') AS STRING) AS d_from",
                "CAST(from_utc_timestamp(r_s, 'America/New_York') AS STRING) AS r_from",
                "CAST(to_utc_timestamp(d_s, 'America/New_York') AS STRING) AS d_to",
                "CAST(to_utc_timestamp(r_s, 'America/New_York') AS STRING) AS r_to",
                "CAST(to_timestamp(d_s) AS STRING) AS d_ts",
                "CAST(to_timestamp(r_s) AS STRING) AS r_ts",
                "CAST(try_to_timestamp(d_s) AS STRING) AS d_try_ts",
                "CAST(try_to_timestamp(r_s) AS STRING) AS r_try_ts",
                "CAST(to_timestamp(d_s, 'yyyy-MM-dd HH:mm:ss') AS STRING) AS d_ts_fmt",
                "CAST(to_timestamp(r_s, 'yyyy-MM-dd HH:mm:ss') AS STRING) AS r_ts_fmt",
                "CAST(to_timestamp_ntz(d_s) AS STRING) AS d_ntz",
                "CAST(to_timestamp_ntz(r_s) AS STRING) AS r_ntz",
                "unix_seconds(d_s) AS d_unix",
                "unix_seconds(r_s) AS r_unix",
            )
            .orderBy("id")
            .collect()
        )
        assert [tuple(r) for r in rows] == [
            (
                0,
                "2024-07-15 08:30:00",
                "2024-07-15 08:30:00",
                "2024-07-15 08:30:00",
                "2024-07-15 08:30:00",
                "2024-07-15 16:30:00",
                "2024-07-15 16:30:00",
                "2024-07-15 12:30:00",
                "2024-07-15 12:30:00",
                "2024-07-15 12:30:00",
                "2024-07-15 12:30:00",
                "2024-07-15 12:30:00",
                "2024-07-15 12:30:00",
                "2024-07-15 12:30:00",
                "2024-07-15 12:30:00",
                1721046600,
                1721046600,
            ),
            (
                1,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
            ),
        ]

        for tz in ("UTC", "+05:30"):
            spark.conf.set("spark.sql.session.timeZone", tz)
            out_dir = tmp_path / f"mixed_sub_{tz.replace('+', 'p').replace(':', '_')}"
            (
                spark.read.format("arrow")
                .load(str(mixed_path))
                .selectExpr("ts_ny - ts_utc AS diff_ns")
                .coalesce(1)
                .write.format("arrow")
                .save(str(out_dir))
            )
            out_files = sorted(out_dir.glob("*.arrow"))
            assert len(out_files) == 1
            with pa.ipc.open_file(str(out_files[0])) as reader:
                out_tbl = reader.read_all()
            assert out_tbl.schema.field("diff_ns").type == pa.duration("ns")
            assert out_tbl.column("diff_ns").cast(pa.int64()).to_pylist() == [t_ny_ns - t_utc_us * 1_000]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_interval_unicode_whitespace_rejected_and_mixed_calendar_large_hours(spark):
    prev_ansi = spark.conf.get("spark.sql.ansi.enabled")
    try:
        spark.conf.set("spark.sql.ansi.enabled", "true")
        for bad in [
            "INTERVAL\u00a0'1'\u00a0DAY",
            "INTERVAL\u2003'1'\u2003DAY",
            "INTERVAL\u3000'1'\u3000DAY",
            "\u00a01\u00a0",
        ]:
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.sql("SELECT CAST(? AS INTERVAL DAY)", args=[bad]).collect()

        rows = spark.sql(
            """
            SELECT
                CAST(INTERVAL 1 YEAR 3000000 HOURS AS STRING) AS pos_large,
                CAST(INTERVAL -1 YEAR -3000000 HOURS AS STRING) AS neg_large,
                CAST(INTERVAL 1 YEAR -3000000 HOURS -1 SECOND AS STRING) AS mixed_neg,
                CAST(INTERVAL 1 YEAR 25 HOURS AS STRING) AS small_hours
            """
        ).collect()
        assert [tuple(r) for r in rows] == [
            ("1 years 125000 days", "-1 years -125000 days", "1 years -125000 days -1 seconds", "1 years 25 hours")
        ]
    finally:
        spark.conf.set("spark.sql.ansi.enabled", prev_ansi)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Tests Arrow extreme Date32 (+-110_000_000) TRY_CAST preimage and intentional spring-forward gap fix",
)
def test_try_cast_date_extreme_range_and_spring_forward_gap_preimage(spark, tmp_path):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        pq_path = tmp_path / "extreme_dates.parquet"
        pq.write_table(
            pa.table(
                {
                    "id": pa.array([0, 1, 2], type=pa.int32()),
                    "d": pa.array([0, 110_000_000, -110_000_000], type=pa.date32()),
                }
            ),
            pq_path,
        )
        df = spark.read.parquet(str(pq_path))
        for tz in ("UTC", "America/Los_Angeles"):
            spark.conf.set("spark.sql.session.timeZone", tz)
            matched = (
                df.filter("TRY_CAST(d AS TIMESTAMP) > TIMESTAMP '1969-01-01 00:00:00'")
                .select("id")
                .orderBy("id")
                .collect()
            )
            assert [r.id for r in matched] == [0]

            matched_lt = (
                df.filter("TRY_CAST(d AS TIMESTAMP) < TIMESTAMP '2000-01-01 00:00:00'")
                .select("id")
                .orderBy("id")
                .collect()
            )
            assert [r.id for r in matched_lt] == [0]

            with pytest.raises(Exception):  # noqa: B017, PT011
                df.filter("CAST(d AS TIMESTAMP) > TIMESTAMP '1969-01-01 00:00:00'").collect()

        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")

        gap_rows = spark.sql(
            """
            SELECT id
            FROM VALUES
                (0, TIMESTAMP_NTZ '2020-03-08 01:30:00'),
                (1, TIMESTAMP_NTZ '2020-03-08 02:30:00'),
                (2, TIMESTAMP_NTZ '2020-03-08 03:30:00')
            AS t(id, ntz)
            WHERE CAST(ntz AS TIMESTAMP) = TIMESTAMP '2020-03-08 03:30:00'
            ORDER BY id
            """
        ).collect()
        assert [r.id for r in gap_rows] == [1, 2]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Tests Arrow TIMESTAMP(0|3|6|9) direct string parsing without microsecond truncation",
)
def test_cast_string_to_arrow_timestamp_precisions(spark, tmp_path):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        for tz, expected_ns_utc in [
            ("UTC", 1714564800_123_456_789),
            ("+05:30:45", 1714564800_123_456_789 - (5 * 3600 + 30 * 60 + 45) * 1_000_000_000),
            ("SystemV/EST5EDT", 1714564800_123_456_789 + 4 * 3600 * 1_000_000_000),
        ]:
            spark.conf.set("spark.sql.session.timeZone", tz)
            out_dir = tmp_path / f"ts_str_{tz.replace('/', '_').replace('+', 'p').replace(':', '_')}"
            (
                spark.sql(
                    """
                    SELECT
                        id,
                        CAST(s AS TIMESTAMP(0)) AS ts0,
                        CAST(s AS TIMESTAMP(3)) AS ts3,
                        CAST(s AS TIMESTAMP(9)) AS ts9,
                        CAST(s AS TIMESTAMP_NTZ(0)) AS ntz0,
                        CAST(s AS TIMESTAMP_NTZ(3)) AS ntz3,
                        CAST(s AS TIMESTAMP_NTZ(9)) AS ntz9
                    FROM VALUES
                        (0, '2024-05-01 12:00:00.123456789'),
                        (1, '1969-12-31 23:59:59.500'),
                        (2, '1969-12-31 23:59:59.9999')
                    AS t(id, s)
                    ORDER BY id
                    """
                )
                .coalesce(1)
                .write.format("arrow")
                .save(str(out_dir))
            )
            arrow_files = sorted(out_dir.glob("*.arrow"))
            assert len(arrow_files) == 1
            with pa.ipc.open_file(str(arrow_files[0])) as reader:
                tbl = reader.read_all()
            assert tbl.schema.field("ts0").type.unit == "s"
            assert tbl.schema.field("ts3").type.unit == "ms"
            assert tbl.schema.field("ts9").type.unit == "ns"
            assert tbl.schema.field("ntz0").type == pa.timestamp("s")
            assert tbl.schema.field("ntz3").type == pa.timestamp("ms")
            assert tbl.schema.field("ntz9").type == pa.timestamp("ns")
            assert tbl.column("ts9").cast(pa.int64()).to_pylist()[0] == expected_ns_utc
            assert tbl.column("ntz9").cast(pa.int64()).to_pylist()[0] == 1714564800_123_456_789
            # Pre-1970 exact Euclidean floor on Second and Millisecond:
            assert tbl.column("ntz0").cast(pa.int64()).to_pylist()[1] == -1
            assert tbl.column("ntz3").cast(pa.int64()).to_pylist()[2] == -1
            if tz == "UTC":
                assert tbl.column("ts0").cast(pa.int64()).to_pylist()[1] == -1
                assert tbl.column("ts3").cast(pa.int64()).to_pylist()[2] == -1
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_volatile_nullif_evaluates_once_and_preserves_left_type(spark):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        df = spark.sql(
            """
            SELECT
                NULLIF(
                    CASE WHEN rand(1) >= 0 THEN TIMESTAMP_NTZ '2024-03-10 02:30:00' END,
                    TIMESTAMP '2024-03-10 03:30:00'
                ) AS ntz_eq,
                NULLIF(
                    CASE WHEN rand(2) >= 0 THEN TIMESTAMP_NTZ '2024-03-10 02:30:00' END,
                    TIMESTAMP '2024-03-10 05:00:00'
                ) AS ntz_ne,
                NULLIF(CAST(rand(3) * 0 AS INT), 0L) AS int_eq,
                NULLIF(CAST(rand(4) * 0 AS INT) + 5, 10L) AS int_ne,
                NULLIF(
                    CASE WHEN rand(5) >= 0 THEN DATE '2024-03-10' END,
                    TIMESTAMP '2024-03-10 00:00:00'
                ) AS date_eq,
                NULLIF(
                    CASE WHEN rand(6) >= 0 THEN DATE '2024-03-10' END,
                    TIMESTAMP '2024-03-10 01:00:00'
                ) AS date_ne,
                NULLIF(
                    CASE WHEN rand(7) >= 0 THEN CAST('12:34:56.789' AS TIME(3)) END,
                    CAST('12:34:56.789000' AS TIME(6))
                ) AS time_eq,
                NULLIF(
                    CASE WHEN rand(8) >= 0 THEN CAST('12:34:56.789' AS TIME(3)) END,
                    CAST('12:34:56.789001' AS TIME(6))
                ) AS time_ne
            """
        )
        assert df.schema["ntz_eq"].dataType == TimestampNTZType()
        assert df.schema["ntz_ne"].dataType == TimestampNTZType()
        assert df.schema["int_eq"].dataType == IntegerType()
        assert df.schema["int_ne"].dataType == IntegerType()
        assert df.schema["date_eq"].dataType == T.DateType()
        assert df.schema["date_ne"].dataType == T.DateType()
        assert df.schema["time_eq"].dataType.simpleString() == "time(3)"
        assert df.schema["time_ne"].dataType.simpleString() == "time(3)"
        rows = df.selectExpr(
            "CAST(ntz_eq AS STRING)",
            "CAST(ntz_ne AS STRING)",
            "int_eq",
            "int_ne",
            "CAST(date_eq AS STRING)",
            "CAST(date_ne AS STRING)",
            "CAST(time_eq AS STRING)",
            "CAST(time_ne AS STRING)",
        ).collect()
        assert [tuple(r) for r in rows] == [
            (None, "2024-03-10 02:30:00", None, 5, None, "2024-03-10", None, "12:34:56.789")
        ]

        # Single evaluation check: volatile left expression cannot be equal on one draw and non-null
        # with a different draw on the return path.
        once_rows = spark.sql(
            """
            SELECT count(*) AS bad
            FROM (
                SELECT NULLIF(CAST(floor(rand() * 2) AS INT), 0L) AS v
                FROM range(200)
            )
            WHERE v = 0
            """
        ).collect()
        assert once_rows[0].bad == 0
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_scalar_function_coerced_literal_respects_spark_timezone(spark):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        for tz, ntz_lit, ltz_lit in [
            ("America/New_York", "TIMESTAMP_NTZ '2105-03-08 02:30:00'", "TIMESTAMP '2105-03-08 03:30:00'"),
            # SystemV/EST5EDT springs forward on the last Sunday of April (2024-04-28 02:00 -> 03:00).
            ("SystemV/EST5EDT", "TIMESTAMP_NTZ '2024-04-28 02:30:00'", "TIMESTAMP '2024-04-28 03:30:00'"),
            ("+05:30:45", "TIMESTAMP_NTZ '2024-07-15 12:00:00'", "TIMESTAMP '2024-07-15 12:00:00'"),
        ]:
            spark.conf.set("spark.sql.session.timeZone", tz)
            row = spark.sql(
                f"""
                SELECT
                    NULLIF({ltz_lit}, {ntz_lit}) AS ltz_eq_ntz,
                    NULLIF({ntz_lit}, {ltz_lit}) AS ntz_eq_ltz,
                    NULLIF(TIMESTAMP '2024-07-15 00:00:00', DATE '2024-07-15') AS ltz_eq_date
                """
            ).collect()[0]
            assert tuple(row) == (None, None, None)
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_delta_update_and_merge_map_struct_key_preserves_fields_and_converts_timestamp(spark, tmp_path):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    table_path = str(tmp_path / "delta_map_struct_key")
    try:
        spark.conf.set("spark.sql.session.timeZone", "SystemV/EST5EDT")
        spark.sql("DROP TABLE IF EXISTS delta_map_struct_key_r1_10")
        spark.sql(
            f"""
            CREATE TABLE delta_map_struct_key_r1_10 (
                id INT,
                m MAP<STRUCT<b: STRING, ts: TIMESTAMP>, INT>
            ) USING delta LOCATION '{table_path}'
            """
        )
        spark.sql(
            """
            INSERT INTO delta_map_struct_key_r1_10
            VALUES (1, map(named_struct('b', 'init', 'ts', TIMESTAMP '2024-01-01 00:00:00'), 10))
            """
        )
        spark.sql(
            """
            UPDATE delta_map_struct_key_r1_10
            SET m = map(named_struct('B', 'updated', 'ts', TIMESTAMP_NTZ '2024-04-28 02:30:00'), 20)
            WHERE id = 1
            """
        )
        upd_rows = spark.sql(
            """
            SELECT id, CAST(m AS STRING) AS ms, unix_seconds(map_keys(m)[0].ts) AS sec
            FROM delta_map_struct_key_r1_10
            ORDER BY id
            """
        ).collect()
        # 2024-04-28 is the last Sunday of April: 02:30:00 in SystemV/EST5EDT springs forward
        # to 03:30:00 EDT (2024-04-28 07:30:00Z = 1714289400).
        assert [tuple(r) for r in upd_rows] == [(1, "{{updated, 2024-04-28 03:30:00} -> 20}", 1714289400)]

        spark.sql(
            """
            MERGE INTO delta_map_struct_key_r1_10 t
            USING (
                SELECT 1 AS id, map(named_struct('B', 'merged', 'ts', TIMESTAMP_NTZ '2024-07-15 12:00:00'), 30) AS m
                UNION ALL
                SELECT 2 AS id, map(named_struct('B', 'inserted', 'ts', TIMESTAMP_NTZ '2024-07-15 12:00:00'), 40) AS m
            ) s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET m = s.m
            WHEN NOT MATCHED THEN INSERT (id, m) VALUES (s.id, s.m)
            """
        )
        merge_rows = spark.sql(
            """
            SELECT id, CAST(m AS STRING) AS ms, unix_seconds(map_keys(m)[0].ts) AS sec
            FROM delta_map_struct_key_r1_10
            ORDER BY id
            """
        ).collect()
        assert [tuple(r) for r in merge_rows] == [
            (1, "{{merged, 2024-07-15 12:00:00} -> 30}", 1721059200),
            (2, "{{inserted, 2024-07-15 12:00:00} -> 40}", 1721059200),
        ]
    finally:
        spark.sql("DROP TABLE IF EXISTS delta_map_struct_key_r1_10")
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_systemv_and_subminute_timestamp_subtraction_map_zip_with_and_date_trunc(spark):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        # 1. TIMESTAMP - TIMESTAMP_NTZ uses the real Spark session timezone (SystemV/*DT and +05:30:45).
        for tz in ("SystemV/EST5EDT", "+05:30:45"):
            spark.conf.set("spark.sql.session.timeZone", tz)
            sub_row = spark.sql(
                """
                SELECT
                    CAST(TIMESTAMP '2024-07-15 12:00:00' - TIMESTAMP_NTZ '2024-07-15 12:00:00' AS STRING) AS diff_zero,
                    CAST(TIMESTAMP '2024-07-15 13:00:00' - TIMESTAMP_NTZ '2024-07-15 12:00:00' AS STRING) AS diff_1h
                """
            ).collect()[0]
            assert tuple(sub_row) == ("INTERVAL '0 00:00:00' DAY TO SECOND", "INTERVAL '0 01:00:00' DAY TO SECOND")

            # 2. map_zip_with nested TIMESTAMP_NTZ/TIMESTAMP key coercion in SystemV/*DT and +05:30:45.
            mzw_row = spark.sql(
                """
                SELECT CAST(
                    map_zip_with(
                        map(named_struct('ts', TIMESTAMP_NTZ '2024-07-15 12:00:00'), 1),
                        map(named_struct('ts', TIMESTAMP '2024-07-15 12:00:00'), 2),
                        (k, v1, v2) -> coalesce(v1, 0) + coalesce(v2, 0)
                    ) AS STRING
                ) AS m
                """
            ).collect()[0]
            assert mzw_row.m == "{{2024-07-15 12:00:00} -> 3}"

        # 3. map_zip_with DATE/TIMESTAMP key coercion on America/Toronto 1919-03-31 (midnight gap).
        spark.conf.set("spark.sql.session.timeZone", "America/Toronto")
        toronto_row = spark.sql(
            """
            SELECT
                CAST(
                    map_zip_with(
                        map(DATE '1919-03-31', 10),
                        map(CAST(DATE '1919-03-31' AS TIMESTAMP), 20),
                        (k, v1, v2) -> coalesce(v1, 0) + coalesce(v2, 0)
                    ) AS STRING
                ) AS m,
                size(
                    map_zip_with(
                        map(DATE '1919-03-31', 10),
                        map(CAST(DATE '1919-03-31' AS TIMESTAMP), 20),
                        (k, v1, v2) -> coalesce(v1, 0) + coalesce(v2, 0)
                    )
                ) AS sz
            """
        ).collect()[0]
        assert toronto_row.sz == 1
        assert "-> 30" in toronto_row.m

        # 4. date_trunc('hour', ts) preserves distinct fall-back overlap hours in SystemV/EST5EDT
        #    (last Sunday of October = 2020-10-25) and America/New_York (2020-11-01), and truncates
        #    cleanly in +05:30:45, pre-1677, and post-2099.
        spark.conf.set("spark.sql.session.timeZone", "SystemV/EST5EDT")
        overlap_rows = spark.sql(
            """
            SELECT
                id,
                unix_seconds(date_trunc('hour', ts)) AS trunc_sec,
                CAST(date_trunc('day', ts) AS STRING) AS trunc_day
            FROM VALUES
                (0, TIMESTAMP '2020-10-25 01:30:00-04:00'),
                (1, TIMESTAMP '2020-10-25 01:30:00-05:00'),
                (2, TIMESTAMP '1582-10-15 05:30:00Z'),
                (3, TIMESTAMP '2105-07-15 12:45:30-04:00')
            AS t(id, ts)
            ORDER BY id
            """
        ).collect()
        assert [tuple(r) for r in overlap_rows] == [
            (0, 1603602000, "2020-10-25 00:00:00"),
            (1, 1603605600, "2020-10-25 00:00:00"),
            (2, -12219274800, "1582-10-15 00:00:00"),
            (3, 4277116800, "2105-07-15 00:00:00"),
        ]

        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        ny_overlap_rows = spark.sql(
            """
            SELECT
                id,
                unix_seconds(date_trunc('hour', ts)) AS trunc_sec
            FROM VALUES
                (0, TIMESTAMP '2020-11-01 01:30:00-04:00'),
                (1, TIMESTAMP '2020-11-01 01:30:00-05:00')
            AS t(id, ts)
            ORDER BY id
            """
        ).collect()
        assert [tuple(r) for r in ny_overlap_rows] == [
            (0, 1604206800),
            (1, 1604210400),
        ]

        spark.conf.set("spark.sql.session.timeZone", "+05:30:45")
        submin_row = spark.sql(
            """
            SELECT
                CAST(date_trunc('hour', TIMESTAMP '2024-07-15 12:45:30') AS STRING) AS h,
                CAST(date_trunc('day', TIMESTAMP '2024-07-15 12:45:30') AS STRING) AS d
            """
        ).collect()[0]
        assert tuple(submin_row) == ("2024-07-15 12:00:00", "2024-07-15 00:00:00")
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_date32_preimage_parquet_pruning_and_anomalous_transitions(spark, tmp_path):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        # 1. Disjoint Parquet files in America/Los_Angeles prune 1 of 2 row groups via Date32 preimage.
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        prune_dir = tmp_path / "date32_prune"
        prune_dir.mkdir()
        pq.write_table(pa.table({"d": pa.array([date(2024, 1, 1)], type=pa.date32())}), prune_dir / "p1.parquet")
        pq.write_table(pa.table({"d": pa.array([date(2024, 7, 15)], type=pa.date32())}), prune_dir / "p2.parquet")
        spark.read.parquet(str(prune_dir)).createOrReplaceTempView("v_date32_prune")

        for query, explain_query in (
            (
                "SELECT CAST(d AS STRING) FROM v_date32_prune "
                "WHERE CAST(d AS TIMESTAMP) >= TIMESTAMP '2024-07-15 00:00:00'",
                "EXPLAIN ANALYZE SELECT d FROM v_date32_prune "
                "WHERE CAST(d AS TIMESTAMP) >= TIMESTAMP '2024-07-15 00:00:00'",
            ),
            (
                "SELECT CAST(d AS STRING) FROM v_date32_prune "
                "WHERE CAST(d AS TIMESTAMP) = TIMESTAMP '2024-07-15 00:00:00'",
                "EXPLAIN ANALYZE SELECT d FROM v_date32_prune "
                "WHERE CAST(d AS TIMESTAMP) = TIMESTAMP '2024-07-15 00:00:00'",
            ),
        ):
            rows = spark.sql(query).collect()
            assert [r[0] for r in rows] == ["2024-07-15"]
            if not is_jvm_spark():
                plan = spark.sql(explain_query).collect()[0][0]
                assert (
                    "row_groups_pruned_statistics=2 total -> 1 matched" in plan
                    or "row_groups_pruned_statistics=2 total \u2192 1 matched" in plan
                )

        # 2. Pacific/Apia skipped 2011-12-30; both 2011-12-30 and 2011-12-31 map to 2011-12-31 00:00:00+14:00.
        spark.conf.set("spark.sql.session.timeZone", "Pacific/Apia")
        apia_dir = tmp_path / "date32_apia"
        apia_dir.mkdir()
        pq.write_table(
            pa.table({"d": pa.array([date(2011, 12, 29), date(2011, 12, 30), date(2011, 12, 31)], type=pa.date32())}),
            apia_dir / "apia.parquet",
        )
        spark.read.parquet(str(apia_dir)).createOrReplaceTempView("v_date32_apia")
        apia_rows = [
            r[0]
            for r in spark.sql(
                "SELECT CAST(d AS STRING) FROM v_date32_apia "
                "WHERE CAST(d AS TIMESTAMP) = CAST(DATE '2011-12-31' AS TIMESTAMP) ORDER BY d"
            ).collect()
        ]
        assert apia_rows == ["2011-12-30", "2011-12-31"]

        # 3. America/Toronto 1919-03-31 midnight gap and America/St_Johns 2011-11-06 midnight fall-back.
        spark.conf.set("spark.sql.session.timeZone", "America/Toronto")
        tor_dir = tmp_path / "date32_toronto"
        tor_dir.mkdir()
        pq.write_table(
            pa.table({"d": pa.array([date(1919, 3, 30), date(1919, 3, 31), date(1919, 4, 1)], type=pa.date32())}),
            tor_dir / "tor.parquet",
        )
        spark.read.parquet(str(tor_dir)).createOrReplaceTempView("v_date32_toronto")
        tor_rows = [
            r[0]
            for r in spark.sql(
                "SELECT CAST(d AS STRING) FROM v_date32_toronto "
                "WHERE CAST(d AS TIMESTAMP) >= TIMESTAMP '1919-03-31 00:30:00' ORDER BY d"
            ).collect()
        ]
        assert tor_rows == ["1919-03-31", "1919-04-01"]

        spark.conf.set("spark.sql.session.timeZone", "America/St_Johns")
        stj_dir = tmp_path / "date32_st_johns"
        stj_dir.mkdir()
        pq.write_table(
            pa.table({"d": pa.array([date(2011, 11, 5), date(2011, 11, 6), date(2011, 11, 7)], type=pa.date32())}),
            stj_dir / "stj.parquet",
        )
        spark.read.parquet(str(stj_dir)).createOrReplaceTempView("v_date32_st_johns")
        stj_rows = [
            r[0]
            for r in spark.sql(
                "SELECT CAST(d AS STRING) FROM v_date32_st_johns "
                "WHERE CAST(d AS TIMESTAMP) >= TIMESTAMP '2011-11-06 00:00:00' ORDER BY d"
            ).collect()
        ]
        assert stj_rows == ["2011-11-06", "2011-11-07"]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_df_to_schema_struct_evolution_non_utc_and_nbsp_interval(spark):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        inner = StructType(
            [
                StructField("x", TimestampType(), True),
                StructField("z_added", StringType(), True),
            ]
        )
        schema = StructType(
            [
                StructField("s", inner, True),
                StructField("arr", ArrayType(inner, True), True),
                StructField("mp", MapType(StringType(), inner, True), True),
                StructField("nested", StructType([StructField("inner", inner, True)]), True),
            ]
        )
        df = spark.sql(
            """
            SELECT
                named_struct('x', TIMESTAMP_NTZ '2024-11-03 01:30:00', 'y', 42) AS s,
                array(named_struct('x', TIMESTAMP_NTZ '2024-11-03 01:30:00', 'y', 42)) AS arr,
                map('k', named_struct('x', TIMESTAMP_NTZ '2024-11-03 01:30:00', 'y', 42)) AS mp,
                named_struct('inner', named_struct('x', TIMESTAMP_NTZ '2024-11-03 01:30:00', 'y', 42)) AS nested
            """
        )
        row = (
            df.to(schema)
            .selectExpr(
                "unix_micros(s.x)",
                "s.z_added",
                "unix_micros(arr[0].x)",
                "arr[0].z_added",
                "unix_micros(mp['k'].x)",
                "mp['k'].z_added",
                "unix_micros(nested.inner.x)",
                "nested.inner.z_added",
            )
            .first()
        )
        exp = 1730622600000000
        assert tuple(row) == (exp, None, exp, None, exp, None, exp, None)

        # SQL positional struct CAST still maps by position when field names differ.
        pos = spark.sql(
            """
            SELECT unix_micros(s.a), s.b
            FROM (
                SELECT CAST(
                    named_struct('x', TIMESTAMP_NTZ '2024-11-03 01:30:00', 'y', 42)
                    AS STRUCT<a: TIMESTAMP, b: STRING>
                ) AS s
            )
            """
        ).first()
        assert tuple(pos) == (exp, "42")

        # Non-breaking space in INTERVAL literal is rejected (ASCII whitespace only).
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql("SELECT INTERVAL '\u00a03' DAY").collect()
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_chained_dataframe_cast_preserves_column_name_through_convert_tz(spark, tmp_path):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        df_d = spark.sql("SELECT DATE '2024-07-15' AS d, TIMESTAMP_NTZ '2024-07-15 12:00:00' AS ntz")
        assert df_d.select(F.col("d").cast("timestamp").cast("string")).columns == ["d"]
        if hasattr(F.col("d"), "try_cast"):
            assert df_d.select(F.col("d").try_cast("timestamp").try_cast("string")).columns == ["d"]
        # Explicit convert_timezone is not a cast chain and still renames under an outer cast.
        conv_cols = df_d.select(
            F.convert_timezone(F.lit("UTC"), F.lit("America/New_York"), F.col("ntz")).cast("string")
        ).columns
        assert conv_cols != ["ntz"]

        if not is_jvm_spark():
            ns_pq = tmp_path / "ns_chain.parquet"
            pq.write_table(
                pa.table(
                    {
                        "ntz_ns": pa.array([-1, -1001], type=pa.timestamp("ns")),
                        "ts_ns": pa.array([-1, -1001], type=pa.timestamp("ns", tz="UTC")),
                    }
                ),
                ns_pq,
            )
            spark.conf.set("spark.sql.session.timeZone", "UTC")
            df_ns = spark.read.parquet(str(ns_pq))
            assert df_ns.select(F.col("ntz_ns").cast("timestamp").cast("string")).columns == ["ntz_ns"]
            assert df_ns.select(F.col("ts_ns").cast("timestamp_ntz").cast("string")).columns == ["ts_ns"]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_view_nested_container_cast_preserves_target_tz_and_ns_floor_truncation(spark, tmp_path):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        spark.sql(
            """
            CREATE OR REPLACE TEMPORARY VIEW v_nested_tz_target AS
            SELECT
              CAST(ntz AS TIMESTAMP) AS top_ntz,
              CAST(
                named_struct('ntz', ntz, 'd', d, 's', s)
                AS STRUCT<ntz: TIMESTAMP, d: TIMESTAMP, s: TIMESTAMP>
              ) AS st,
              CAST(array(s) AS ARRAY<TIMESTAMP>) AS arr_s
            FROM VALUES (
              TIMESTAMP_NTZ '2024-07-15 12:00:00',
              DATE '2024-07-15',
              '2024-07-15 12:00:00'
            ) AS t(ntz, d, s)
            """
        )
        for qtz, exp_top_str, exp_st_str in [
            (
                "America/Los_Angeles",
                "2024-07-15 09:00:00",
                "{2024-07-15 09:00:00, 2024-07-14 21:00:00, 2024-07-15 09:00:00}",
            ),
            ("UTC", "2024-07-15 16:00:00", "{2024-07-15 16:00:00, 2024-07-15 04:00:00, 2024-07-15 16:00:00}"),
        ]:
            spark.conf.set("spark.sql.session.timeZone", qtz)
            row = spark.sql(
                """
                SELECT
                  CAST(top_ntz AS STRING),
                  CAST(st AS STRING),
                  unix_timestamp(top_ntz),
                  unix_timestamp(st.ntz),
                  unix_timestamp(st.d),
                  unix_timestamp(st.s),
                  unix_timestamp(arr_s[0])
                FROM v_nested_tz_target
                """
            ).first()
            assert tuple(row) == (exp_top_str, exp_st_str, 1721059200, 1721059200, 1721016000, 1721059200, 1721059200)

        if not is_jvm_spark():
            ns_pq = tmp_path / "ns_floor.parquet"
            ns_arr = pa.array([-1, -1001], type=pa.timestamp("ns"))
            pq.write_table(
                pa.table(
                    {
                        "id": pa.array([0, 1], type=pa.int32()),
                        "ntz_ns": ns_arr,
                        "st_ns": pa.StructArray.from_arrays([ns_arr], names=["ntz"]),
                    }
                ),
                ns_pq,
            )
            spark.read.parquet(str(ns_pq)).createOrReplaceTempView("v_ns_floor")
            for qtz in ("UTC", "+00:00", "America/New_York"):
                spark.conf.set("spark.sql.session.timeZone", qtz)
                rows = [
                    tuple(r)
                    for r in spark.sql(
                        """
                        SELECT
                          id,
                          CAST(CAST(ntz_ns AS TIMESTAMP) AS STRING),
                          CAST(CAST(st_ns AS STRUCT<ntz: TIMESTAMP>) AS STRING)
                        FROM v_ns_floor
                        ORDER BY id
                        """
                    ).collect()
                ]
                assert rows == [
                    (0, "1969-12-31 23:59:59.999999", "{1969-12-31 23:59:59.999999}"),
                    (1, "1969-12-31 23:59:59.999998", "{1969-12-31 23:59:59.999998}"),
                ]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_set_op_nullable_struct_temporal_widening_and_mismatched_struct_names(spark):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    prev_ansi = spark.conf.get("spark.sql.ansi.enabled")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        spark.conf.set("spark.sql.ansi.enabled", "true")
        rows_str = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT CAST(s AS STRING) AS str_s, typeof(s) AS ty FROM (
                  SELECT CASE WHEN id = 0 THEN NULL ELSE named_struct('a', '2024-07-15 12:00:00', 'b', 1) END AS s FROM range(2)
                  UNION ALL
                  SELECT named_struct('a', TIMESTAMP '2024-07-16 12:00:00', 'b', 2L) AS s FROM range(1)
                ) ORDER BY str_s NULLS FIRST
                """
            ).collect()
        ]
        assert rows_str == [
            (None, "struct<a:timestamp,b:bigint>"),
            ("{2024-07-15 12:00:00, 1}", "struct<a:timestamp,b:bigint>"),
            ("{2024-07-16 12:00:00, 2}", "struct<a:timestamp,b:bigint>"),
        ]

        rows_arr_map = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT CAST(arr AS STRING) AS sa, CAST(mp AS STRING) AS sm FROM (
                  SELECT
                    array(CASE WHEN id = 0 THEN NULL ELSE named_struct('a', '2024-07-15 12:00:00', 'b', 1) END) AS arr,
                    map('k', CASE WHEN id = 0 THEN NULL ELSE named_struct('a', '2024-07-15 12:00:00', 'b', 1) END) AS mp
                  FROM range(2)
                  UNION ALL
                  SELECT
                    array(named_struct('a', TIMESTAMP '2024-07-16 12:00:00', 'b', 2L)) AS arr,
                    map('k', named_struct('a', TIMESTAMP '2024-07-16 12:00:00', 'b', 2L)) AS mp
                  FROM range(1)
                ) ORDER BY sa
                """
            ).collect()
        ]
        assert rows_arr_map == [
            ("[null]", "{k -> null}"),
            ("[{2024-07-15 12:00:00, 1}]", "{k -> {2024-07-15 12:00:00, 1}}"),
            ("[{2024-07-16 12:00:00, 2}]", "{k -> {2024-07-16 12:00:00, 2}}"),
        ]

        spark.conf.set("spark.sql.session.timeZone", "America/Toronto")
        rows_tor = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT CAST(s AS STRING) AS str_s FROM (
                  SELECT CASE WHEN id = 0 THEN NULL ELSE named_struct('a', DATE '1919-03-31', 'b', 1) END AS s FROM range(2)
                  UNION ALL
                  SELECT named_struct('a', TIMESTAMP '1919-03-31 00:30:00', 'b', 2L) AS s FROM range(1)
                ) ORDER BY str_s NULLS FIRST
                """
            ).collect()
        ]
        assert rows_tor == [(None,), ("{1919-03-31 00:30:00, 1}",), ("{1919-03-31 00:30:00, 2}",)]

        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        spark.conf.set("spark.sql.ansi.enabled", "false")
        rows_nonansi = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT CAST(s AS STRING) AS str_s, typeof(s) AS ty FROM (
                  SELECT CASE WHEN id = 0 THEN NULL ELSE named_struct('a', DATE '2024-07-15', 'b', 1) END AS s FROM range(2)
                  UNION ALL
                  SELECT named_struct('a', '2024-07-16', 'b', 2L) AS s FROM range(1)
                ) ORDER BY str_s NULLS FIRST
                """
            ).collect()
        ]
        assert rows_nonansi == [
            (None, "struct<a:string,b:bigint>"),
            ("{2024-07-15, 1}", "struct<a:string,b:bigint>"),
            ("{2024-07-16, 2}", "struct<a:string,b:bigint>"),
        ]

        # Mismatched struct field names mixing TIMESTAMP_NTZ and TIMESTAMP are rejected.
        spark.conf.set("spark.sql.ansi.enabled", "true")
        for sql in [
            "SELECT named_struct('a', TIMESTAMP_NTZ '2024-07-15 12:00:00', 'b', 1) AS s "
            "UNION ALL SELECT named_struct('x', TIMESTAMP '2024-07-15 12:00:00', 'y', 2) AS s",
            "SELECT CASE WHEN id = 0 THEN named_struct('a', TIMESTAMP_NTZ '2024-07-15 12:00:00', 'b', 1) "
            "ELSE named_struct('x', TIMESTAMP '2024-07-15 12:00:00', 'y', 2) END FROM range(2)",
            "SELECT COALESCE(CASE WHEN id = 0 THEN named_struct('a', TIMESTAMP_NTZ '2024-07-15 12:00:00', 'b', 1) END, "
            "named_struct('x', TIMESTAMP '2024-07-15 12:00:00', 'y', 2)) FROM range(2)",
            "SELECT array(named_struct('a', TIMESTAMP_NTZ '2024-07-15 12:00:00', 'b', 1), "
            "named_struct('x', TIMESTAMP '2024-07-15 12:00:00', 'y', 2))",
            "SELECT GREATEST(named_struct('a', 1, 'b', 10), named_struct('x', 2, 'y', 20))",
            "SELECT LEAST(named_struct('a', 1, 'b', 10), named_struct('x', 2, 'y', 20))",
            "SELECT GREATEST(named_struct('a', TIMESTAMP_NTZ '2024-07-15 12:00:00', 'b', 1), "
            "named_struct('x', TIMESTAMP '2024-07-15 12:00:00', 'y', 2))",
            "SELECT LEAST(named_struct('a', TIMESTAMP_NTZ '2024-07-15 12:00:00', 'b', 1), "
            "named_struct('x', TIMESTAMP '2024-07-15 12:00:00', 'y', 2))",
            "SELECT GREATEST(named_struct('a', DATE '2024-07-15'), named_struct('x', TIMESTAMP '2024-07-15 12:00:00'))",
            "SELECT LEAST(named_struct('a', DATE '2024-07-15'), named_struct('x', TIMESTAMP '2024-07-15 12:00:00'))",
            "SELECT GREATEST(array(named_struct('a', 1)), array(named_struct('x', 2)))",
            "SELECT GREATEST(named_struct('s', named_struct('a', 1)), named_struct('s', named_struct('x', 2)))",
            "SELECT GREATEST(CAST(NULL AS STRUCT<a: INT>), named_struct('x', 2))",
            "SELECT element_at(map(named_struct('a', 1), 10), named_struct('x', 1))",
            "SELECT try_element_at(map(named_struct('a', 1), 10), named_struct('x', 1))",
        ]:
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.sql(sql).collect()

        # Matching struct field names in GREATEST/LEAST and positional UNION/CAST stay intact.
        matching = spark.sql(
            """
            SELECT
                CAST(GREATEST(named_struct('a', 1, 'b', 10), named_struct('a', 2L, 'b', 5)) AS STRING),
                typeof(GREATEST(named_struct('a', 1, 'b', 10), named_struct('a', 2L, 'b', 5))),
                CAST(LEAST(named_struct('a', 1, 'b', 10), named_struct('a', 2L, 'b', 5)) AS STRING),
                CAST(GREATEST(
                    named_struct('a', TIMESTAMP_NTZ '2024-07-15 12:00:00', 'b', 1),
                    named_struct('a', TIMESTAMP '2024-07-15 12:00:00', 'b', 2)
                ) AS STRING),
                typeof(GREATEST(
                    named_struct('a', TIMESTAMP_NTZ '2024-07-15 12:00:00', 'b', 1),
                    named_struct('a', TIMESTAMP '2024-07-15 12:00:00', 'b', 2)
                )),
                CAST(LEAST(
                    named_struct('a', TIMESTAMP_NTZ '2024-07-15 12:00:00', 'b', 1),
                    named_struct('a', TIMESTAMP '2024-07-15 12:00:00', 'b', 2)
                ) AS STRING),
                CAST(GREATEST(named_struct('a', 1, 'a', 10), named_struct('a', 1L, 'a', 20)) AS STRING),
                typeof(GREATEST(named_struct('a', 1, 'a', 10), named_struct('a', 1L, 'a', 20))),
                CAST(CAST(named_struct('a', 1) AS STRUCT<x: BIGINT>) AS STRING),
                typeof(CAST(named_struct('a', 1) AS STRUCT<x: BIGINT>))
            """
        ).first()
        assert tuple(matching) == (
            "{2, 5}",
            "struct<a:bigint,b:int>",
            "{1, 10}",
            "{2024-07-15 12:00:00, 2}",
            "struct<a:timestamp,b:int>",
            "{2024-07-15 12:00:00, 1}",
            "{1, 20}",
            "struct<a:bigint,a:int>",
            "{1}",
            "struct<x:bigint>",
        )

        union_pos_df = spark.sql(
            """
            SELECT named_struct('a', 1, 'b', 10) AS s
            UNION ALL
            SELECT named_struct('x', 2, 'y', 20) AS s
            """
        )
        assert union_pos_df.schema["s"].dataType.simpleString() == "struct<a:int,b:int>"
        assert sorted(r[0] for r in union_pos_df.selectExpr("CAST(s AS STRING)").collect()) == [
            "{1, 10}",
            "{2, 20}",
        ]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)
        spark.conf.set("spark.sql.ansi.enabled", prev_ansi)


def test_parameterized_sql_honors_session_timezone_and_nested_casts(spark):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        cases = [
            ("America/New_York", "CAST(TIMESTAMP '2024-07-15 23:30:00' AS DATE)", "2024-07-15"),
            ("SystemV/EST5EDT", "CAST(TIMESTAMP '2024-07-15 23:30:00' AS DATE)", "2024-07-15"),
            ("SystemV/EST5EDT", "TRY_CAST(TIMESTAMP '2024-07-15 23:30:00' AS DATE)", "2024-07-15"),
            ("SystemV/PST8PDT", "CAST(TIMESTAMP '2024-07-15 23:30:00' AS DATE)", "2024-07-15"),
            ("+05:30:45", "CAST(TIMESTAMP '2024-07-15 01:00:00' AS DATE)", "2024-07-15"),
            (
                "SystemV/EST5EDT",
                "CAST(named_struct('t', TIMESTAMP_NTZ '2024-07-15 12:34:56') AS STRUCT<t: TIMESTAMP>)",
                "{2024-07-15 12:34:56}",
            ),
            (
                "+05:30:45",
                "CAST(named_struct('t', TIMESTAMP_NTZ '2024-07-15 12:34:56') AS STRUCT<t: TIMESTAMP>)",
                "{2024-07-15 12:34:56}",
            ),
        ]
        for tz, arg_sql, expected in cases:
            if is_jvm_spark() and tz in ("SystemV/EST5EDT", "SystemV/PST8PDT", "+05:30:45"):
                continue
            spark.conf.set("spark.sql.session.timeZone", tz)
            val = spark.sql("SELECT CAST(:p AS STRING)", args={"p": F.expr(arg_sql)}).first()[0]
            assert val == expected, (tz, arg_sql, val)
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_struct_positional_write_and_union_boundaries(spark, tmp_path):
    from pyarrow import ipc

    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")

        # 1. Positional INSERT / column-list INSERT vs BY NAME / saveAsTable / writeTo and plan-time checks.
        tables = [
            "t_struct_arr_9c",
            "t_struct_map_9c",
            "t_struct_incompat_9c",
            "t_struct_byname_9c",
            "t_struct_part_9c",
        ]
        try:
            spark.sql("CREATE TABLE t_struct_arr_9c (id INT, a ARRAY<STRUCT<a: INT, b: INT>>) USING parquet")
            for bad_sql in [
                "INSERT INTO t_struct_arr_9c SELECT 1, array(named_struct('a', 10))",
                "INSERT INTO t_struct_arr_9c SELECT 1, array(named_struct('a', 10, 'b', 20, 'c', 30))",
                "INSERT INTO t_struct_arr_9c SELECT 1, array(named_struct('x', 10)) WHERE 1 = 0",
            ]:
                with pytest.raises(Exception):  # noqa: B017, PT011
                    spark.sql(bad_sql)
            spark.sql("INSERT INTO t_struct_arr_9c SELECT 1, array(named_struct('x', 10, 'y', 20))")
            assert [tuple(r) for r in spark.sql("SELECT id, CAST(a AS STRING) FROM t_struct_arr_9c").collect()] == [
                (1, "[{10, 20}]")
            ]

            spark.sql("CREATE TABLE t_struct_map_9c (id INT, m MAP<STRING, STRUCT<a: INT, b: INT>>) USING parquet")
            for bad_sql in [
                "INSERT INTO t_struct_map_9c SELECT 1, map('k', named_struct('a', 10))",
                "INSERT INTO t_struct_map_9c SELECT 1, map('k', named_struct('a', 10, 'b', 20, 'c', 30))",
            ]:
                with pytest.raises(Exception):  # noqa: B017, PT011
                    spark.sql(bad_sql)
            spark.sql("INSERT INTO t_struct_map_9c SELECT 1, map('k', named_struct('x', 10, 'y', 20))")
            assert [tuple(r) for r in spark.sql("SELECT id, CAST(m AS STRING) FROM t_struct_map_9c").collect()] == [
                (1, "{k -> {10, 20}}")
            ]

            spark.sql(
                "CREATE TABLE t_struct_incompat_9c "
                "(id INT, s STRUCT<a: INT, b: INT>, str_col STRING, int_col INT) USING parquet"
            )
            for bad_sql in [
                "INSERT INTO t_struct_incompat_9c SELECT 1 AS id, 123 AS s, 'x' AS str_col, 2 AS int_col WHERE 1 = 0",
                "INSERT INTO t_struct_incompat_9c SELECT 1 AS id, array(1, 2) AS s, 'x' AS str_col, 2 AS int_col WHERE 1 = 0",
                "INSERT INTO t_struct_incompat_9c SELECT 1 AS id, named_struct('a', 1, 'b', 2) AS s, 'x' AS str_col, named_struct('x', 1) AS int_col WHERE 1 = 0",
                "INSERT INTO t_struct_incompat_9c SELECT 1 AS id, named_struct('a', 1, 'b', 2) AS s, 'x' AS str_col, array(1, 2) AS int_col WHERE 1 = 0",
                "INSERT INTO t_struct_incompat_9c SELECT 1 AS id, named_struct('a', 1, 'b', 2) AS s, named_struct('t', TIMESTAMP '2024-07-15 12:00:00') AS str_col, 2 AS int_col",
                "INSERT INTO t_struct_incompat_9c SELECT 1 AS id, named_struct('a', 1, 'b', 2) AS s, map('k', TIMESTAMP '2024-07-15 12:00:00') AS str_col, 2 AS int_col",
            ]:
                with pytest.raises(Exception):  # noqa: B017, PT011
                    spark.sql(bad_sql)

            spark.sql("CREATE TABLE t_struct_byname_9c (id INT, s STRUCT<a: BIGINT, b: TIMESTAMP>) USING parquet")
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.sql(
                    "INSERT INTO t_struct_byname_9c BY NAME "
                    "SELECT 1 AS id, named_struct('x', 10, 'y', TIMESTAMP_NTZ '2024-07-15 12:00:00') AS s"
                )
            bad_df = spark.sql("SELECT 1 AS id, named_struct('x', 10, 'y', TIMESTAMP_NTZ '2024-07-15 12:00:00') AS s")
            with pytest.raises(Exception):  # noqa: B017, PT011
                bad_df.write.mode("append").saveAsTable("t_struct_byname_9c")
            with pytest.raises(Exception):  # noqa: B017, PT011
                bad_df.writeTo("t_struct_byname_9c").append()

            spark.sql(
                "INSERT INTO t_struct_byname_9c (s, id) "
                "SELECT named_struct('x', 10, 'y', TIMESTAMP_NTZ '2024-07-15 12:00:00'), 1"
            )
            spark.sql("INSERT INTO t_struct_byname_9c SELECT 2, named_struct('x', 20, 'y', DATE '2024-07-15')")
            assert [
                tuple(r)
                for r in spark.sql("SELECT id, CAST(s AS STRING) FROM t_struct_byname_9c ORDER BY id").collect()
            ] == [
                (1, "{10, 2024-07-15 12:00:00}"),
                (2, "{20, 2024-07-15 00:00:00}"),
            ]

            spark.sql(
                "CREATE TABLE t_struct_part_9c (id INT, s STRUCT<a: INT, b: INT>, p INT) USING parquet PARTITIONED BY (p)"
            )
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.sql(
                    "INSERT INTO t_struct_part_9c PARTITION (p = 3) BY NAME "
                    "SELECT 3 AS id, named_struct('x', 10, 'y', 20) AS s"
                )
            spark.sql("INSERT INTO t_struct_part_9c PARTITION (p = 1) SELECT 1, named_struct('x', 10, 'y', 20)")
            spark.sql("INSERT INTO t_struct_part_9c PARTITION (p = 2) (s, id) SELECT named_struct('x', 30, 'y', 40), 2")
            assert [
                tuple(r)
                for r in spark.sql("SELECT id, CAST(s AS STRING), p FROM t_struct_part_9c ORDER BY id").collect()
            ] == [
                (1, "{10, 20}", 1),
                (2, "{30, 40}", 2),
            ]
        finally:
            for table in tables:
                spark.sql(f"DROP TABLE IF EXISTS {table}")

        # 2. unionByName must never rename mismatched nested struct fields positionally.
        df1 = spark.sql("SELECT named_struct('a', 1, 'b', 2) AS s")
        df2 = spark.sql("SELECT named_struct('b', 20, 'c', 30) AS s")
        with pytest.raises(Exception):  # noqa: B017, PT011
            df1.unionByName(df2, allowMissingColumns=False).collect()
        df1a = spark.sql("SELECT array(named_struct('a', 1, 'b', 2)) AS arr")
        df2a = spark.sql("SELECT array(named_struct('b', 20, 'c', 30)) AS arr")
        with pytest.raises(Exception):  # noqa: B017, PT011
            df1a.unionByName(df2a, allowMissingColumns=False).collect()
        assert sorted(
            ([tuple(elem) for elem in r[0]] for r in df1a.unionByName(df2a, allowMissingColumns=True).collect()),
            key=str,
        ) == [[(1, 2, None)], [(None, 20, 30)]]

        # 3. TIMESTAMP_NTZ + TIMESTAMP must not mask mismatched inner struct names in positional UNION.
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql(
                """
                SELECT named_struct('t', TIMESTAMP_NTZ '2024-07-15 12:00:00', 'inner', named_struct('a', 1)) AS s
                UNION ALL
                SELECT named_struct('t', TIMESTAMP '2024-07-15 12:00:00', 'inner', named_struct('x', 2)) AS s
                """
            ).collect()
        assert sorted(
            r[0]
            for r in spark.sql(
                """
                SELECT CAST(s AS STRING) FROM (
                    SELECT named_struct('t', TIMESTAMP_NTZ '2024-07-15 12:00:00', 'inner', named_struct('a', 1)) AS s
                    UNION ALL
                    SELECT named_struct('t', TIMESTAMP '2024-07-15 12:00:00', 'inner', named_struct('a', 2)) AS s
                )
                """
            ).collect()
        ) == ["{2024-07-15 12:00:00, {1}}", "{2024-07-15 12:00:00, {2}}"]
        assert sorted(
            r[0]
            for r in spark.sql(
                """
                SELECT CAST(s AS STRING) FROM (
                    SELECT named_struct('t', TIMESTAMP '2024-07-15 12:00:00', 'inner', named_struct('a', 1)) AS s
                    UNION ALL
                    SELECT named_struct('t', TIMESTAMP '2024-07-15 12:00:00', 'inner', named_struct('x', 2)) AS s
                )
                """
            ).collect()
        ) == ["{2024-07-15 12:00:00, {1}}", "{2024-07-15 12:00:00, {2}}"]

        # 4. Logically equivalent Arrow physical encodings unify in positional UNION ALL without widening distinct types.
        pa_ts_utc = pa.table(
            {
                "s": pa.StructArray.from_arrays(
                    [pa.array([1_721_070_000_000_000], type=pa.timestamp("us", tz="UTC"))],
                    fields=[pa.field("a", pa.timestamp("us", tz="UTC"))],
                )
            }
        )
        spark.createDataFrame(pa_ts_utc).createOrReplaceTempView("v_pa_ts_utc_9c")
        ts_union = sorted(
            tuple(r)
            for r in spark.sql(
                """
                SELECT CAST(s AS STRING), hour(s.a), typeof(s) FROM (
                    SELECT s FROM v_pa_ts_utc_9c
                    UNION ALL
                    SELECT named_struct('x', TIMESTAMP '2024-01-15 08:30:00') AS s
                )
                """
            ).collect()
        )
        assert ts_union == [
            ("{2024-01-15 08:30:00}", 8, "struct<a:timestamp>"),
            ("{2024-07-15 12:00:00}", 12, "struct<a:timestamp>"),
        ]

        if not is_jvm_spark():
            st_a = pa.struct([pa.field("a", pa.int32(), nullable=False)])
            st_x = pa.struct([pa.field("x", pa.int32(), nullable=False)])
            arrow_file = tmp_path / "positional_union_encodings.arrow"
            tbl = pa.table(
                {
                    "dict8_a": pa.DictionaryArray.from_arrays(
                        pa.array([0, 1], type=pa.int8()),
                        pa.StructArray.from_arrays([pa.array([10, 20], type=pa.int32())], fields=list(st_a)),
                    ),
                    "dict16_x": pa.DictionaryArray.from_arrays(
                        pa.array([0, 0], type=pa.int16()),
                        pa.StructArray.from_arrays([pa.array([99], type=pa.int32())], fields=list(st_x)),
                    ),
                    "ll_a": pa.LargeListArray.from_arrays(
                        [0, 1, 2],
                        pa.StructArray.from_arrays([pa.array([100, 200], type=pa.int32())], fields=list(st_a)),
                    ),
                    "st_uv": pa.StructArray.from_arrays(
                        [pa.array(["hi", "yo"], type=pa.string_view())],
                        fields=[pa.field("a", pa.string_view(), nullable=True)],
                    ),
                    "st_lb": pa.StructArray.from_arrays(
                        [pa.array([b"ab", b"cd"], type=pa.large_binary())],
                        fields=[pa.field("a", pa.large_binary(), nullable=True)],
                    ),
                    "ree_a": pa.RunEndEncodedArray.from_arrays(
                        pa.array([1, 2], type=pa.int32()),
                        pa.StructArray.from_arrays([pa.array([5, 6], type=pa.int32())], fields=list(st_a)),
                    ),
                }
            )
            with pa.OSFile(str(arrow_file), "wb") as sink, ipc.new_file(sink, tbl.schema) as writer:
                writer.write_table(tbl)
            spark.read.format("arrow").load(str(arrow_file)).createOrReplaceTempView("v_arrow_9c")
            assert sorted(
                r[0]
                for r in spark.sql(
                    "SELECT CAST(s AS STRING) FROM (SELECT dict8_a AS s FROM v_arrow_9c UNION ALL SELECT dict16_x AS s FROM v_arrow_9c)"
                ).collect()
            ) == ["{10}", "{20}", "{99}", "{99}"]
            assert sorted(
                r[0]
                for r in spark.sql(
                    "SELECT CAST(s AS STRING) FROM (SELECT dict8_a AS s FROM v_arrow_9c UNION ALL SELECT named_struct('x', 99) AS s)"
                ).collect()
            ) == ["{10}", "{20}", "{99}"]
            assert sorted(
                r[0]
                for r in spark.sql(
                    "SELECT CAST(s AS STRING) FROM (SELECT ll_a AS s FROM v_arrow_9c UNION ALL SELECT array(named_struct('x', 999)) AS s)"
                ).collect()
            ) == ["[{100}]", "[{200}]", "[{999}]"]
            assert sorted(
                r[0]
                for r in spark.sql(
                    "SELECT CAST(s AS STRING) FROM (SELECT st_uv AS s FROM v_arrow_9c UNION ALL SELECT named_struct('x', 'zz') AS s)"
                ).collect()
            ) == ["{hi}", "{yo}", "{zz}"]
            assert sorted(
                r[0]
                for r in spark.sql(
                    "SELECT CAST(s AS STRING) FROM (SELECT st_lb AS s FROM v_arrow_9c UNION ALL SELECT named_struct('x', X'EF') AS s)"
                ).collect()
            ) == ["{[61 62]}", "{[63 64]}", "{[EF]}"]
            assert sorted(
                r[0]
                for r in spark.sql(
                    "SELECT CAST(s AS STRING) FROM (SELECT ree_a AS s FROM v_arrow_9c UNION ALL SELECT named_struct('x', 99) AS s)"
                ).collect()
            ) == ["{5}", "{6}", "{99}"]

        for bad_union in [
            "SELECT named_struct('a', 1) AS s UNION ALL SELECT named_struct('x', 2L) AS s",
            "SELECT named_struct('a', DATE '2024-07-15') AS s UNION ALL SELECT named_struct('x', TIMESTAMP '2024-07-15 12:00:00') AS s",
        ]:
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.sql(bad_union).collect()
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_positional_union_swapped_struct_fields_no_by_name_corruption(spark, tmp_path):
    from pyarrow import ipc

    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    prev_ansi = spark.conf.get("spark.sql.ansi.enabled")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        spark.conf.set("spark.sql.ansi.enabled", "true")

        # 1. STRING UNION ALL STRING with cyclic swapped outer names must not route through
        # by-name STRING -> TIMESTAMP parsing (which shifted ISO strings or crashed on 'world').
        str_ts_rows = sorted(
            tuple(r)
            for r in spark.sql(
                """
                SELECT s.a, CAST(s.b AS STRING), s.c, typeof(s) FROM (
                    SELECT named_struct('a', '2024-09-01 00:00:00Z', 'b', TIMESTAMP '2024-09-01 00:00:00Z', 'c', array(1)) AS s
                    UNION ALL
                    SELECT named_struct('b', '2024-09-01 00:00:00Z', 'c', TIMESTAMP '2024-09-01 00:00:00Z', 'a', array(2)) AS s
                    UNION ALL
                    SELECT named_struct('c', 'world', 'a', TIMESTAMP '2024-09-01 00:00:00Z', 'b', array(CAST(NULL AS INT))) AS s
                )
                """
            ).collect()
        )
        assert [r[:3] for r in str_ts_rows] == [
            ("2024-09-01 00:00:00Z", "2024-08-31 17:00:00", [1]),
            ("2024-09-01 00:00:00Z", "2024-08-31 17:00:00", [2]),
            ("world", "2024-08-31 17:00:00", [None]),
        ]
        if not is_jvm_spark():
            assert all(r[3] == "struct<a:string,b:timestamp,c:array<int>>" for r in str_ts_rows)

        # 2. TIMESTAMP_NTZ UNION ALL TIMESTAMP_NTZ at a DST spring-forward gap must not
        # round-trip through LTZ when outer struct names cyclically overlap.
        ntz_rows = sorted(
            tuple(r)
            for r in spark.sql(
                """
                SELECT CAST(s.a AS STRING), CAST(s.b AS STRING), s.c, typeof(s) FROM (
                    SELECT named_struct('a', TIMESTAMP_NTZ '2024-03-10 02:30:00', 'b', TIMESTAMP '2024-07-15 12:00:00', 'c', array(1)) AS s
                    UNION ALL
                    SELECT named_struct('b', TIMESTAMP_NTZ '2024-03-10 02:30:00', 'c', TIMESTAMP '2024-07-15 12:00:00', 'a', array(2)) AS s
                    UNION ALL
                    SELECT named_struct('c', TIMESTAMP_NTZ '2024-03-10 02:30:00', 'a', TIMESTAMP '2024-07-15 12:00:00', 'b', array(3)) AS s
                )
                """
            ).collect()
        )
        assert [r[:3] for r in ntz_rows] == [
            ("2024-03-10 02:30:00", "2024-07-15 12:00:00", [1]),
            ("2024-03-10 02:30:00", "2024-07-15 12:00:00", [2]),
            ("2024-03-10 02:30:00", "2024-07-15 12:00:00", [3]),
        ]
        if not is_jvm_spark():
            assert all(r[3] == "struct<a:timestamp_ntz,b:timestamp,c:array<int>>" for r in ntz_rows)

        # 3. INTERVAL YEAR + INTERVAL SECOND + ARRAY<INT> with swapped names must not fail with
        # incompatible Spark interval metadata and must preserve declared interval qualifiers.
        iv_df = spark.sql(
            """
            SELECT s, CAST(s.a AS STRING) AS sa, CAST(s.b AS STRING) AS sb, s.c AS sc FROM (
                SELECT named_struct('a', INTERVAL '1' YEAR, 'b', INTERVAL '2' SECOND, 'c', array(1)) AS s
                UNION ALL
                SELECT named_struct('b', INTERVAL '3' YEAR, 'c', INTERVAL '4' SECOND, 'a', array(2)) AS s
            )
            """
        )
        assert iv_df.schema["s"].dataType.simpleString() == "struct<a:interval year,b:interval second,c:array<int>>"
        assert sorted(tuple(r) for r in iv_df.select("sa", "sb", "sc").collect()) == [
            ("INTERVAL '1' YEAR", "INTERVAL '02' SECOND", [1]),
            ("INTERVAL '3' YEAR", "INTERVAL '04' SECOND", [2]),
        ]

        # 4. Timestamp(us, UTC) vs Timestamp(us, America/Los_Angeles) + nullable widening + NULL rows
        # inside swapped outer struct names.
        pa_utc = pa.table(
            {
                "s": pa.StructArray.from_arrays(
                    [
                        pa.array([1_721_070_000_000_000], type=pa.timestamp("us", tz="UTC")),
                        pa.array([[1]], type=pa.list_(pa.field("item", pa.int32(), nullable=False))),
                    ],
                    fields=[
                        pa.field("a", pa.timestamp("us", tz="UTC"), nullable=False),
                        pa.field("b", pa.list_(pa.field("item", pa.int32(), nullable=False)), nullable=False),
                    ],
                )
            }
        )
        spark.createDataFrame(pa_utc).createOrReplaceTempView("v_ts_utc_swapped_9d")
        assert sorted(
            tuple(r)
            for r in spark.sql(
                """
                SELECT CAST(s AS STRING), hour(s.a) FROM (
                    SELECT s FROM v_ts_utc_swapped_9d
                    UNION ALL
                    SELECT named_struct('b', TIMESTAMP '2024-01-15 08:30:00', 'a', array(CAST(NULL AS INT))) AS s
                )
                """
            ).collect()
        ) == [
            ("{2024-01-15 08:30:00, [null]}", 8),
            ("{2024-07-15 12:00:00, [1]}", 12),
        ]

        for query in [
            """
            SELECT CAST(s AS STRING) FROM (
                SELECT named_struct('a', named_struct('i', named_struct('k', 1)), 'b', array(1)) AS s
                UNION ALL
                SELECT named_struct('b', named_struct('j', named_struct('m', CAST(NULL AS INT))), 'a', array(CAST(NULL AS INT))) AS s
            )
            """,
            """
            SELECT CAST(s AS STRING) FROM (
                SELECT named_struct('a', named_struct('i', named_struct('k', CAST(NULL AS INT))), 'b', array(CAST(NULL AS INT))) AS s
                UNION ALL
                SELECT named_struct('b', named_struct('j', named_struct('m', 1)), 'a', array(1)) AS s
            )
            """,
        ]:
            assert sorted(r[0] for r in spark.sql(query).collect()) == [
                "{{{1}}, [1]}",
                "{{{null}}, [null]}",
            ]

        assert sorted(
            str(r[0])
            for r in spark.sql(
                """
                SELECT CAST(s AS STRING) FROM (
                    SELECT named_struct('a', array(1), 'b', 'hello') AS s
                    UNION ALL
                    SELECT CAST(NULL AS STRUCT<b: ARRAY<INT>, a: STRING>) AS s
                    UNION ALL
                    SELECT named_struct('b', array(2), 'a', 'world') AS s
                )
                """
            ).collect()
        ) == ["None", "{[1], hello}", "{[2], world}"]

        assert sorted(
            tuple(r)
            for r in spark.sql(
                """
                SELECT CAST(a AS STRING), CAST(m AS STRING) FROM (
                    SELECT
                        array(named_struct('a', array(1), 'b', 'hi')) AS a,
                        map('k', named_struct('a', array(1), 'b', 'hi')) AS m
                    UNION ALL
                    SELECT
                        array(named_struct('b', array(CAST(NULL AS INT)), 'a', 'yo')) AS a,
                        map('k', named_struct('b', array(CAST(NULL AS INT)), 'a', 'yo')) AS m
                )
                """
            ).collect()
        ) == [
            ("[{[1], hi}]", "{k -> {[1], hi}}"),
            ("[{[null], yo}]", "{k -> {[null], yo}}"),
        ]

        # 5. TIMESTAMP_NTZ + TIMESTAMP with mismatched inner struct names inside ARRAY / MAP must still reject.
        for bad_sql in [
            """
            SELECT array(named_struct('t', TIMESTAMP_NTZ '2024-07-15 12:00:00', 'a', 1)) AS arr
            UNION ALL
            SELECT array(named_struct('t', TIMESTAMP '2024-07-15 12:00:00', 'x', 2)) AS arr
            """,
            """
            SELECT map('k', named_struct('t', TIMESTAMP_NTZ '2024-07-15 12:00:00', 'a', 1)) AS m
            UNION ALL
            SELECT map('k', named_struct('t', TIMESTAMP '2024-07-15 12:00:00', 'x', 2)) AS m
            """,
        ]:
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.sql(bad_sql).collect()

        # 6. Arrow UUID extension metadata and physical encodings in swapped-name positional UNION ALL.
        if not is_jvm_spark():
            uuid_bytes = b"\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c\x0d\x0e\x0f"
            uuid_meta = {b"ARROW:extension:name": b"arrow.uuid"}
            s_uuid_l = pa.StructArray.from_arrays(
                [pa.array([uuid_bytes], type=pa.binary(16)), pa.array([10], type=pa.int32())],
                fields=[
                    pa.field("a", pa.binary(16), nullable=False, metadata=uuid_meta),
                    pa.field("b", pa.int32(), nullable=False),
                ],
            )
            s_uuid_r = pa.StructArray.from_arrays(
                [pa.array([uuid_bytes], type=pa.binary(16)), pa.array([20], type=pa.int32())],
                fields=[
                    pa.field("b", pa.binary(16), nullable=False, metadata=uuid_meta),
                    pa.field("a", pa.int32(), nullable=False),
                ],
            )
            arr_left = pa.StructArray.from_arrays(
                [
                    pa.array([[1]], type=pa.list_(pa.field("item", pa.int32(), nullable=False))),
                    pa.array(["hi"], type=pa.string_view()),
                ],
                fields=[
                    pa.field("a", pa.list_(pa.field("item", pa.int32(), nullable=False)), nullable=False),
                    pa.field("b", pa.string_view(), nullable=False),
                ],
            )
            arr_right = pa.StructArray.from_arrays(
                [
                    pa.array([[None]], type=pa.large_list(pa.field("item", pa.int32(), nullable=True))),
                    pa.array(["yo"], type=pa.large_utf8()),
                ],
                fields=[
                    pa.field("b", pa.large_list(pa.field("item", pa.int32(), nullable=True)), nullable=False),
                    pa.field("a", pa.large_utf8(), nullable=False),
                ],
            )
            st_bin_l = pa.StructArray.from_arrays(
                [
                    pa.array([b"ab"], type=pa.binary_view()),
                    pa.array([[1]], type=pa.list_view(pa.field("item", pa.int32(), nullable=False))),
                ],
                fields=[
                    pa.field("a", pa.binary_view(), nullable=False),
                    pa.field("b", pa.list_view(pa.field("item", pa.int32(), nullable=False)), nullable=False),
                ],
            )
            st_bin_r = pa.StructArray.from_arrays(
                [
                    pa.array([b"cd"], type=pa.large_binary()),
                    pa.array([[None]], type=pa.list_(pa.field("item", pa.int32(), nullable=True))),
                ],
                fields=[
                    pa.field("b", pa.large_binary(), nullable=False),
                    pa.field("a", pa.list_(pa.field("item", pa.int32(), nullable=True)), nullable=False),
                ],
            )
            arrow_file = tmp_path / "positional_union_swapped_9d.arrow"
            tbl = pa.table(
                {
                    "uuid_l": s_uuid_l,
                    "uuid_r": s_uuid_r,
                    "dict8_l": pa.DictionaryArray.from_arrays(pa.array([0], type=pa.int8()), arr_left),
                    "dict16_r": pa.DictionaryArray.from_arrays(pa.array([0], type=pa.int16()), arr_right),
                    "ree_l": pa.RunEndEncodedArray.from_arrays(pa.array([1], type=pa.int32()), arr_left),
                    "plain_r": arr_right,
                    "bin_l": st_bin_l,
                    "bin_r": st_bin_r,
                }
            )
            with pa.OSFile(str(arrow_file), "wb") as sink, ipc.new_file(sink, tbl.schema) as writer:
                writer.write_table(tbl)
            spark.read.format("arrow").load(str(arrow_file)).createOrReplaceTempView("v_arrow_swapped_9d")

            assert sorted(
                tuple(r)
                for r in spark.sql(
                    "SELECT typeof(s), CAST(s AS STRING) FROM (SELECT uuid_l AS s FROM v_arrow_swapped_9d UNION ALL SELECT uuid_r AS s FROM v_arrow_swapped_9d)"
                ).collect()
            ) == [
                ("struct<a:uuid,b:int>", "{[00 01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F], 10}"),
                ("struct<a:uuid,b:int>", "{[00 01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F], 20}"),
            ]
            for left_col, right_col in [
                ("dict8_l", "dict16_r"),
                ("dict8_l", "plain_r"),
                ("ree_l", "plain_r"),
            ]:
                assert sorted(
                    tuple(r)
                    for r in spark.sql(
                        f"SELECT typeof(s), CAST(s AS STRING) FROM (SELECT {left_col} AS s FROM v_arrow_swapped_9d UNION ALL SELECT {right_col} AS s FROM v_arrow_swapped_9d)"  # noqa: S608
                    ).collect()
                ) == [
                    ("struct<a:array<int>,b:string>", "{[1], hi}"),
                    ("struct<a:array<int>,b:string>", "{[null], yo}"),
                ]
            assert sorted(
                tuple(r)
                for r in spark.sql(
                    "SELECT typeof(s), CAST(s AS STRING) FROM (SELECT bin_l AS s FROM v_arrow_swapped_9d UNION ALL SELECT bin_r AS s FROM v_arrow_swapped_9d)"
                ).collect()
            ) == [
                ("struct<a:binary,b:array<int>>", "{[61 62], [1]}"),
                ("struct<a:binary,b:array<int>>", "{[63 64], [null]}"),
            ]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)
        spark.conf.set("spark.sql.ansi.enabled", prev_ansi)


def test_set_op_two_stage_positional_and_union_by_name(spark, tmp_path):
    from pyarrow import ipc

    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    prev_ansi = spark.conf.get("spark.sql.ansi.enabled")
    prev_cs = spark.conf.get("spark.sql.caseSensitive")
    prev_time = None
    if is_jvm_spark():
        try:
            prev_time = spark.conf.get("spark.sql.timeType.enabled")
        except Exception:  # noqa: BLE001
            prev_time = None
        spark.conf.set("spark.sql.timeType.enabled", "true")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        spark.conf.set("spark.sql.caseSensitive", "false")

        # 1. 2-field swapped-name positional UNION / UNION ALL WITHOUT dummy 3rd fields:
        # (a) (NTZ, LTZ) DST spring-forward gap: same positional types stay NTZ/LTZ without shifting.
        ntz_ltz_df = spark.sql(
            """
            SELECT branch, s, CAST(s.a AS STRING) AS sa, CAST(s.b AS STRING) AS sb FROM (
                SELECT 1 AS branch, named_struct('a', TIMESTAMP_NTZ '2024-03-10 02:30:00', 'b', TIMESTAMP '2024-07-15 12:00:00') AS s
                UNION ALL
                SELECT 2 AS branch, named_struct('b', TIMESTAMP_NTZ '2024-03-10 02:30:00', 'a', TIMESTAMP '2024-07-15 12:00:00') AS s
            )
            ORDER BY branch
            """
        )
        assert ntz_ltz_df.schema["s"].dataType.simpleString() == "struct<a:timestamp_ntz,b:timestamp>"
        assert [tuple(r) for r in ntz_ltz_df.select("branch", "sa", "sb").collect()] == [
            (1, "2024-03-10 02:30:00", "2024-07-15 12:00:00"),
            (2, "2024-03-10 02:30:00", "2024-07-15 12:00:00"),
        ]
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql(
                """
                SELECT named_struct('a', TIMESTAMP_NTZ '2024-03-10 02:30:00', 'b', TIMESTAMP '2024-07-15 12:00:00') AS s
                UNION ALL
                SELECT named_struct('b', TIMESTAMP '2024-07-15 12:00:00', 'a', TIMESTAMP_NTZ '2024-03-10 02:30:00') AS s
                """
            ).collect()

        # (b) (STRING, TIMESTAMP) in both ANSI and non-ANSI modes.
        for ansi in ("true", "false"):
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            str_ts_2 = [
                tuple(r)
                for r in spark.sql(
                    """
                    SELECT branch, s.a, CAST(s.b AS STRING) FROM (
                        SELECT 1 AS branch, named_struct('a', '2024-09-01 00:00:00Z', 'b', TIMESTAMP '2024-09-01 00:00:00Z') AS s
                        UNION ALL
                        SELECT 2 AS branch, named_struct('b', 'not-a-ts', 'a', TIMESTAMP '2024-09-01 00:00:00Z') AS s
                    )
                    ORDER BY branch
                    """
                ).collect()
            ]
            assert str_ts_2 == [
                (1, "2024-09-01 00:00:00Z", "2024-08-31 17:00:00"),
                (2, "not-a-ts", "2024-08-31 17:00:00"),
            ]
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.sql(
                    """
                    SELECT named_struct('a', 'hello', 'b', TIMESTAMP '2024-09-01 00:00:00Z') AS s
                    UNION ALL
                    SELECT named_struct('b', TIMESTAMP '2024-09-01 00:00:00Z', 'a', 'world') AS s
                    """
                ).collect()
        spark.conf.set("spark.sql.ansi.enabled", "true")

        # (c) (TIME(5), TIME(1)) 2-field swapped-name positional UNION ALL vs rejected swapped-type.
        time_df = spark.sql(
            """
            SELECT branch, s, CAST(s AS STRING) AS s_str FROM (
                SELECT 1 AS branch, named_struct('a', CAST(TIME '01:02:03.12345' AS TIME(5)), 'b', CAST(TIME '04:05:06.7' AS TIME(1))) AS s
                UNION ALL
                SELECT 2 AS branch, named_struct('b', CAST(TIME '09:08:07.54321' AS TIME(5)), 'a', CAST(TIME '11:12:13.9' AS TIME(1))) AS s
            )
            ORDER BY branch
            """
        )
        assert time_df.schema["s"].dataType.simpleString() == "struct<a:time(5),b:time(1)>"
        assert [tuple(r) for r in time_df.select("branch", "s_str").collect()] == [
            (1, "{01:02:03.12345, 04:05:06.7}"),
            (2, "{09:08:07.54321, 11:12:13.9}"),
        ]
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql(
                """
                SELECT named_struct('a', CAST(TIME '01:02:03.12345' AS TIME(5)), 'b', CAST(TIME '04:05:06.7' AS TIME(1))) AS s
                UNION ALL
                SELECT named_struct('b', CAST(TIME '04:05:06.7' AS TIME(1)), 'a', CAST(TIME '09:08:07.54321' AS TIME(5))) AS s
                """
            ).collect()

        # (d) (INTERVAL YEAR, INTERVAL SECOND) and (DATE, INT) 2-field swapped-name.
        iv_2 = spark.sql(
            """
            SELECT branch, s, CAST(s.a AS STRING) AS sa, CAST(s.b AS STRING) AS sb FROM (
                SELECT 1 AS branch, named_struct('a', INTERVAL '1' YEAR, 'b', INTERVAL '2' SECOND) AS s
                UNION ALL
                SELECT 2 AS branch, named_struct('b', INTERVAL '3' YEAR, 'a', INTERVAL '4' SECOND) AS s
            )
            ORDER BY branch
            """
        )
        assert iv_2.schema["s"].dataType.simpleString() == "struct<a:interval year,b:interval second>"
        assert [tuple(r) for r in iv_2.select("branch", "sa", "sb").collect()] == [
            (1, "INTERVAL '1' YEAR", "INTERVAL '02' SECOND"),
            (2, "INTERVAL '3' YEAR", "INTERVAL '04' SECOND"),
        ]
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql(
                """
                SELECT named_struct('a', INTERVAL '1' YEAR, 'b', INTERVAL '2' SECOND) AS s
                UNION ALL
                SELECT named_struct('b', INTERVAL '4' SECOND, 'a', INTERVAL '3' YEAR) AS s
                """
            ).collect()

        date_int_2 = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT branch, CAST(s.a AS STRING), s.b FROM (
                    SELECT 1 AS branch, named_struct('a', DATE '2024-03-10', 'b', 10) AS s
                    UNION ALL
                    SELECT 2 AS branch, named_struct('b', DATE '2024-07-15', 'a', 20) AS s
                )
                ORDER BY branch
                """
            ).collect()
        ]
        assert date_int_2 == [(1, "2024-03-10", 10), (2, "2024-07-15", 20)]
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql(
                """
                SELECT named_struct('a', DATE '2024-03-10', 'b', 10) AS s
                UNION ALL
                SELECT named_struct('b', 20, 'a', DATE '2024-07-15') AS s
                """
            ).collect()

        # (e) (INT, INT) row-2 positional order and UNION distinct deduplication.
        int_all = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT branch, s.a, s.b FROM (
                    SELECT 1 AS branch, named_struct('a', 1, 'b', 2) AS s
                    UNION ALL
                    SELECT 2 AS branch, named_struct('b', 2, 'a', 1) AS s
                )
                ORDER BY branch
                """
            ).collect()
        ]
        assert int_all == [(1, 1, 2), (2, 2, 1)]
        assert sorted(
            tuple(r)
            for r in spark.sql(
                """
                SELECT s.a, s.b FROM (
                    SELECT named_struct('a', 1, 'b', 2) AS s
                    UNION
                    SELECT named_struct('b', 2, 'a', 1) AS s
                )
                """
            ).collect()
        ) == [(1, 2), (2, 1)]
        assert [
            tuple(r)
            for r in spark.sql(
                """
                SELECT s.a, s.b FROM (
                    SELECT named_struct('a', 1, 'b', 2) AS s
                    UNION
                    SELECT named_struct('b', 1, 'a', 2) AS s
                )
                """
            ).collect()
        ] == [(1, 2)]

        # 2. EXCEPT / INTERSECT reject mismatched or swapped struct field names even when types match.
        for op in ("EXCEPT", "EXCEPT ALL", "INTERSECT", "INTERSECT ALL"):
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.sql(
                    f"SELECT named_struct('a', 1, 'b', 2) AS s {op} SELECT named_struct('b', 1, 'a', 2) AS s"
                ).collect()

        # 3. unionByName(False/True) on STRUCT & ARRAY<STRUCT> preserving NULL elements and NULL parents.
        s1 = spark.sql(
            """
            SELECT 1 AS id, named_struct('a', 1, 'b', 'x') AS s, array(named_struct('a', 1, 'b', 'x'), NULL) AS arr
            UNION ALL
            SELECT 2 AS id, CAST(NULL AS STRUCT<a: INT, b: STRING>) AS s, CAST(NULL AS ARRAY<STRUCT<a: INT, b: STRING>>) AS arr
            """
        )
        s2 = spark.sql(
            """
            SELECT 3 AS id, named_struct('b', 'y', 'a', 3L) AS s, array(NULL, named_struct('b', 'y', 'a', 3L)) AS arr
            UNION ALL
            SELECT 4 AS id, CAST(NULL AS STRUCT<b: STRING, a: BIGINT>) AS s, array() AS arr
            """
        )
        for allow_missing in (False, True):
            res = [
                (
                    r.id,
                    None if r.s is None else (r.s.a, r.s.b),
                    None if r.arr is None else [None if e is None else (e.a, e.b) for e in r.arr],
                )
                for r in s1.unionByName(s2, allowMissingColumns=allow_missing).orderBy("id").collect()
            ]
            assert res == [
                (1, (1, "x"), [(1, "x"), None]),
                (2, None, None),
                (3, (3, "y"), [None, (3, "y")]),
                (4, None, []),
            ]

        arr_miss_1 = spark.sql("SELECT 1 AS id, array(named_struct('a', 1, 'b', 2), NULL) AS arr")
        arr_miss_2 = spark.sql("SELECT 2 AS id, array(NULL, named_struct('b', 20, 'c', 30)) AS arr")
        with pytest.raises(Exception):  # noqa: B017, PT011
            arr_miss_1.unionByName(arr_miss_2, allowMissingColumns=False).collect()
        arr_miss_res = [
            (r.id, [None if e is None else (e.a, e.b, e.c) for e in r.arr])
            for r in arr_miss_1.unionByName(arr_miss_2, allowMissingColumns=True).orderBy("id").collect()
        ]
        assert arr_miss_res == [
            (1, [(1, 2, None), None]),
            (2, [None, (None, 20, 30)]),
        ]

        # Case-insensitive nested struct alignment under unionByName normalizes casing to left's names.
        ci1 = spark.sql("SELECT 1 AS id, named_struct('a', 1, 'b', 'hi') AS s")
        ci2 = spark.sql("SELECT 2 AS id, named_struct('B', 'yo', 'A', 2L) AS s")
        for allow_missing in (False, True):
            ci_res = [
                (r.id, r.s.a, r.s.b)
                for r in ci1.unionByName(ci2, allowMissingColumns=allow_missing).orderBy("id").collect()
            ]
            assert ci_res == [(1, 1, "hi"), (2, 2, "yo")]

        # 4. VARIANT (parse_json vs CAST(NULL AS STRUCT<x: VARIANT>) and top-level) in UNION ALL & unionByName.
        for sql in [
            """
            SELECT 1 AS id, named_struct('x', parse_json('{"k":1}')) AS s
            UNION ALL
            SELECT 2 AS id, CAST(NULL AS STRUCT<x: VARIANT>) AS s
            """,
            """
            SELECT 1 AS id, CAST(NULL AS STRUCT<x: VARIANT>) AS s
            UNION ALL
            SELECT 2 AS id, named_struct('x', parse_json('{"k":1}')) AS s
            """,
            """
            SELECT 1 AS id, parse_json('{"k":1}') AS v
            UNION ALL
            SELECT 2 AS id, CAST(NULL AS VARIANT) AS v
            """,
            """
            SELECT 1 AS id, CAST(NULL AS VARIANT) AS v
            UNION ALL
            SELECT 2 AS id, parse_json('{"k":1}') AS v
            """,
        ]:
            rows = spark.sql(sql).orderBy("id").collect()
            assert len(rows) == 2

        v_df1 = spark.sql("SELECT 1 AS id, named_struct('x', parse_json('{\"k\":1}'), 'a', 10) AS s")
        v_df2 = spark.sql("SELECT 2 AS id, named_struct('a', 20, 'x', CAST(NULL AS VARIANT)) AS s")
        v_df3 = spark.sql("SELECT 3 AS id, named_struct('a', 30, 'y', 'extra') AS s")
        for allow_missing in (False, True):
            assert [
                r.id for r in v_df1.unionByName(v_df2, allowMissingColumns=allow_missing).orderBy("id").collect()
            ] == [1, 2]
        assert [r.id for r in v_df1.unionByName(v_df3, allowMissingColumns=True).orderBy("id").collect()] == [1, 3]

        # 5. Arrow UUID extension metadata normalization ("" vs omitted) in positional UNION ALL.
        if not is_jvm_spark():
            uuid_bytes = b"\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c\x0d\x0e\x0f"
            uuid_empty_meta = {b"ARROW:extension:name": b"arrow.uuid", b"ARROW:extension:metadata": b""}
            uuid_no_meta = {b"ARROW:extension:name": b"arrow.uuid"}
            uuid_file = tmp_path / "uuid_ext_meta_norm.arrow"
            uuid_tbl = pa.table(
                {
                    "u_empty": pa.array([uuid_bytes], type=pa.binary(16)),
                    "u_none": pa.array([uuid_bytes], type=pa.binary(16)),
                    "s_empty": pa.StructArray.from_arrays(
                        [pa.array([uuid_bytes], type=pa.binary(16)), pa.array([1], type=pa.int32())],
                        fields=[
                            pa.field("a", pa.binary(16), nullable=True, metadata=uuid_empty_meta),
                            pa.field("b", pa.int32(), nullable=True),
                        ],
                    ),
                    "s_none": pa.StructArray.from_arrays(
                        [pa.array([uuid_bytes], type=pa.binary(16)), pa.array([2], type=pa.int32())],
                        fields=[
                            pa.field("b", pa.binary(16), nullable=True, metadata=uuid_no_meta),
                            pa.field("a", pa.int32(), nullable=True),
                        ],
                    ),
                },
                schema=pa.schema(
                    [
                        pa.field("u_empty", pa.binary(16), nullable=True, metadata=uuid_empty_meta),
                        pa.field("u_none", pa.binary(16), nullable=True, metadata=uuid_no_meta),
                        pa.field(
                            "s_empty",
                            pa.struct(
                                [
                                    pa.field("a", pa.binary(16), nullable=True, metadata=uuid_empty_meta),
                                    pa.field("b", pa.int32(), nullable=True),
                                ]
                            ),
                        ),
                        pa.field(
                            "s_none",
                            pa.struct(
                                [
                                    pa.field("b", pa.binary(16), nullable=True, metadata=uuid_no_meta),
                                    pa.field("a", pa.int32(), nullable=True),
                                ]
                            ),
                        ),
                    ]
                ),
            )
            with pa.OSFile(str(uuid_file), "wb") as sink, ipc.new_file(sink, uuid_tbl.schema) as writer:
                writer.write_table(uuid_tbl)
            spark.read.format("arrow").load(str(uuid_file)).createOrReplaceTempView("v_uuid_norm_9e")
            for q in [
                "SELECT typeof(u) FROM (SELECT u_empty AS u FROM v_uuid_norm_9e UNION ALL SELECT u_none AS u FROM v_uuid_norm_9e)",
                "SELECT typeof(u) FROM (SELECT u_none AS u FROM v_uuid_norm_9e UNION ALL SELECT u_empty AS u FROM v_uuid_norm_9e)",
            ]:
                assert [r[0] for r in spark.sql(q).collect()] == ["uuid", "uuid"]
            for q in [
                "SELECT typeof(s), s.b FROM (SELECT s_empty AS s FROM v_uuid_norm_9e UNION ALL SELECT s_none AS s FROM v_uuid_norm_9e)",
                "SELECT typeof(s), s.a FROM (SELECT s_none AS s FROM v_uuid_norm_9e UNION ALL SELECT s_empty AS s FROM v_uuid_norm_9e)",
            ]:
                rows = sorted(tuple(r) for r in spark.sql(q).collect())
                assert len(rows) == 2
                assert all("uuid" in r[0] for r in rows)
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)
        spark.conf.set("spark.sql.ansi.enabled", prev_ansi)
        spark.conf.set("spark.sql.caseSensitive", prev_cs)
        if is_jvm_spark():
            if prev_time is None:
                spark.conf.unset("spark.sql.timeType.enabled")
            else:
                spark.conf.set("spark.sql.timeType.enabled", prev_time)


def test_cse_timestamp_and_ntz_cast_direction_and_date(spark):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        for tz, expected_ts_as_ntz, expected_ntz_as_ts in [
            ("America/New_York", "2024-07-15 08:34:56", "2024-07-15 12:34:56"),
            ("SystemV/EST5EDT", "2024-07-15 08:34:56", "2024-07-15 12:34:56"),
            ("+05:30:45", "2024-07-15 18:05:41", "2024-07-15 12:34:56"),
        ]:
            spark.conf.set("spark.sql.session.timeZone", tz)
            # Both column orders, CAST and TRY_CAST, direct and via subquery + repartition.
            q_ts_first = """
                SELECT
                  id,
                  CAST(CAST(IF(id >= 0, TIMESTAMP '2024-07-15 12:34:56Z', NULL) AS TIMESTAMP_NTZ) AS STRING) AS ts_as_ntz,
                  CAST(CAST(IF(id >= 0, TIMESTAMP_NTZ '2024-07-15 12:34:56', NULL) AS TIMESTAMP) AS STRING) AS ntz_as_ts
                FROM range(2)
            """
            assert [tuple(r) for r in spark.sql(q_ts_first).repartition(2).orderBy("id").collect()] == [
                (0, expected_ts_as_ntz, expected_ntz_as_ts),
                (1, expected_ts_as_ntz, expected_ntz_as_ts),
            ]

            q_ntz_first = """
                SELECT
                  id,
                  CAST(CAST(IF(id >= 0, TIMESTAMP_NTZ '2024-07-15 12:34:56', NULL) AS TIMESTAMP) AS STRING) AS ntz_as_ts,
                  CAST(CAST(IF(id >= 0, TIMESTAMP '2024-07-15 12:34:56Z', NULL) AS TIMESTAMP_NTZ) AS STRING) AS ts_as_ntz
                FROM range(2)
            """
            assert [tuple(r) for r in spark.sql(q_ntz_first).repartition(2).orderBy("id").collect()] == [
                (0, expected_ntz_as_ts, expected_ts_as_ntz),
                (1, expected_ntz_as_ts, expected_ts_as_ntz),
            ]

            q_try = """
                SELECT
                  id,
                  CAST(TRY_CAST(ts AS TIMESTAMP_NTZ) AS STRING) AS ts_as_ntz,
                  CAST(TRY_CAST(ntz AS TIMESTAMP) AS STRING) AS ntz_as_ts
                FROM (
                  SELECT
                    id,
                    IF(id >= 0, TIMESTAMP '2024-07-15 12:34:56Z', NULL) AS ts,
                    IF(id >= 0, TIMESTAMP_NTZ '2024-07-15 12:34:56', NULL) AS ntz
                  FROM range(2)
                )
            """
            assert [tuple(r) for r in spark.sql(q_try).repartition(2).orderBy("id").collect()] == [
                (0, expected_ts_as_ntz, expected_ntz_as_ts),
                (1, expected_ts_as_ntz, expected_ntz_as_ts),
            ]

        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        for cast_op in ("CAST", "TRY_CAST"):
            # Both ntz-first and ts-first column orderings for DATE casts.
            for expr_pair, expected_pair in [
                (f"{cast_op}(ntz AS DATE) AS d1, {cast_op}(ts AS DATE) AS d2", (date(2024, 7, 15), date(2024, 7, 14))),
                (f"{cast_op}(ts AS DATE) AS d1, {cast_op}(ntz AS DATE) AS d2", (date(2024, 7, 14), date(2024, 7, 15))),
            ]:
                q_date = f"""
                    SELECT id, {expr_pair}
                    FROM (
                      SELECT
                        id,
                        IF(id >= 0, TIMESTAMP_NTZ '2024-07-15 02:00:00', NULL) AS ntz,
                        IF(id >= 0, TIMESTAMP '2024-07-15 02:00:00Z', NULL) AS ts
                      FROM range(2)
                    )
                """  # noqa: S608
                assert [tuple(r) for r in spark.sql(q_date).repartition(2).orderBy("id").collect()] == [
                    (0, *expected_pair),
                    (1, *expected_pair),
                ]

        # Both column orders for CAST(... AS TIME(6)), CAST(... AS STRING), and raw projection.
        for q_time, expected_time in [
            (
                """
                SELECT
                  id,
                  CAST(CAST(IF(id >= 0, TIMESTAMP '2024-07-15 12:34:56Z', NULL) AS TIME(6)) AS STRING) AS t1,
                  CAST(CAST(IF(id >= 0, TIMESTAMP_NTZ '2024-07-15 12:34:56', NULL) AS TIME(6)) AS STRING) AS t2
                FROM range(2)
                """,
                ("08:34:56", "12:34:56"),
            ),
            (
                """
                SELECT
                  id,
                  CAST(CAST(IF(id >= 0, TIMESTAMP_NTZ '2024-07-15 12:34:56', NULL) AS TIME(6)) AS STRING) AS t1,
                  CAST(CAST(IF(id >= 0, TIMESTAMP '2024-07-15 12:34:56Z', NULL) AS TIME(6)) AS STRING) AS t2
                FROM range(2)
                """,
                ("12:34:56", "08:34:56"),
            ),
        ]:
            assert [tuple(r) for r in spark.sql(q_time).repartition(2).orderBy("id").collect()] == [
                (0, *expected_time),
                (1, *expected_time),
            ]

        for q_str, expected_str in [
            (
                """
                SELECT
                  id,
                  CAST(IF(id >= 0, TIMESTAMP '2024-07-15 12:34:56Z', NULL) AS STRING) AS s1,
                  CAST(IF(id >= 0, TIMESTAMP_NTZ '2024-07-15 12:34:56', NULL) AS STRING) AS s2
                FROM range(2)
                """,
                ("2024-07-15 08:34:56", "2024-07-15 12:34:56"),
            ),
            (
                """
                SELECT
                  id,
                  CAST(IF(id >= 0, TIMESTAMP_NTZ '2024-07-15 12:34:56', NULL) AS STRING) AS s1,
                  CAST(IF(id >= 0, TIMESTAMP '2024-07-15 12:34:56Z', NULL) AS STRING) AS s2
                FROM range(2)
                """,
                ("2024-07-15 12:34:56", "2024-07-15 08:34:56"),
            ),
        ]:
            assert [tuple(r) for r in spark.sql(q_str).repartition(2).orderBy("id").collect()] == [
                (0, *expected_str),
                (1, *expected_str),
            ]

        raw_df = spark.sql(
            """
            SELECT
              id,
              IF(id >= 0, TIMESTAMP '2024-07-15 12:34:56Z', NULL) AS ts,
              IF(id >= 0, TIMESTAMP_NTZ '2024-07-15 12:34:56', NULL) AS ntz
            FROM range(2)
            """
        )
        assert [r.ts_s for r in raw_df.selectExpr("id", "CAST(ts AS STRING) AS ts_s").orderBy("id").collect()] == [
            "2024-07-15 08:34:56",
            "2024-07-15 08:34:56",
        ]
        assert [r.ntz_s for r in raw_df.selectExpr("id", "CAST(ntz AS STRING) AS ntz_s").orderBy("id").collect()] == [
            "2024-07-15 12:34:56",
            "2024-07-15 12:34:56",
        ]

        # Nested STRUCT / ARRAY / MAP / ARRAY<STRUCT> and DST gap/overlap casts under CSE.
        nested_cases = [
            (
                "America/New_York",
                """
                SELECT id,
                  CAST(CAST(IF(id >= 0, TIMESTAMP '2024-07-15 12:34:56Z', NULL) AS TIMESTAMP_NTZ) AS STRING) AS c1,
                  CAST(CAST(named_struct('a', IF(id >= 0, TIMESTAMP_NTZ '2024-07-15 12:34:56', NULL)) AS STRUCT<a: TIMESTAMP>) AS STRING) AS c2
                FROM range(2)
                """,
                ("2024-07-15 08:34:56", "{2024-07-15 12:34:56}"),
            ),
            (
                "America/New_York",
                """
                SELECT id,
                  CAST(CAST(named_struct('a', IF(id >= 0, TIMESTAMP_NTZ '2024-07-15 12:34:56', NULL)) AS STRUCT<a: TIMESTAMP>) AS STRING) AS c1,
                  CAST(CAST(IF(id >= 0, TIMESTAMP '2024-07-15 12:34:56Z', NULL) AS TIMESTAMP_NTZ) AS STRING) AS c2
                FROM range(2)
                """,
                ("{2024-07-15 12:34:56}", "2024-07-15 08:34:56"),
            ),
            (
                "America/New_York",
                """
                SELECT id,
                  CAST(CAST(IF(id >= 0, TIMESTAMP '2024-07-15 12:34:56Z', NULL) AS TIMESTAMP_NTZ) AS STRING) AS c1,
                  CAST(CAST(array(IF(id >= 0, TIMESTAMP_NTZ '2024-07-15 12:34:56', NULL)) AS ARRAY<TIMESTAMP>) AS STRING) AS c2
                FROM range(2)
                """,
                ("2024-07-15 08:34:56", "[2024-07-15 12:34:56]"),
            ),
            (
                "America/New_York",
                """
                SELECT id,
                  CAST(CAST(IF(id >= 0, TIMESTAMP '2024-07-15 12:34:56Z', NULL) AS TIMESTAMP_NTZ) AS STRING) AS c1,
                  CAST(CAST(map('k', IF(id >= 0, TIMESTAMP_NTZ '2024-07-15 12:34:56', NULL)) AS MAP<STRING, TIMESTAMP>) AS STRING) AS c2
                FROM range(2)
                """,
                ("2024-07-15 08:34:56", "{k -> 2024-07-15 12:34:56}"),
            ),
            (
                "America/New_York",
                """
                SELECT id,
                  CAST(CAST(IF(id >= 0, TIMESTAMP '2024-07-15 12:34:56Z', NULL) AS TIMESTAMP_NTZ) AS STRING) AS c1,
                  CAST(CAST(map(IF(id >= 0, TIMESTAMP_NTZ '2024-07-15 12:34:56', NULL), 1) AS MAP<TIMESTAMP, INT>) AS STRING) AS c2
                FROM range(2)
                """,
                ("2024-07-15 08:34:56", "{2024-07-15 12:34:56 -> 1}"),
            ),
            (
                "America/New_York",
                """
                SELECT id,
                  CAST(CAST(IF(id >= 0, TIMESTAMP '2024-07-15 12:34:56Z', NULL) AS TIMESTAMP_NTZ) AS STRING) AS c1,
                  CAST(CAST(array(named_struct('a', IF(id >= 0, TIMESTAMP_NTZ '2024-07-15 12:34:56', NULL))) AS ARRAY<STRUCT<a: TIMESTAMP>>) AS STRING) AS c2
                FROM range(2)
                """,
                ("2024-07-15 08:34:56", "[{2024-07-15 12:34:56}]"),
            ),
            (
                "America/New_York",
                """
                SELECT id,
                  CAST(CAST(ts AS DATE) AS STRING) AS c1,
                  CAST(CAST(named_struct('a', ntz) AS STRUCT<a: TIMESTAMP>) AS STRING) AS c2
                FROM (
                  SELECT
                    id,
                    IF(id >= 0, TIMESTAMP '2024-07-15 02:00:00Z', NULL) AS ts,
                    IF(id >= 0, TIMESTAMP_NTZ '2024-07-15 02:00:00', NULL) AS ntz
                  FROM range(2)
                )
                """,
                ("2024-07-14", "{2024-07-15 02:00:00}"),
            ),
            (
                "Asia/Tokyo",
                """
                SELECT id,
                  CAST(CAST(IF(id >= 0, TIMESTAMP '2024-07-15 12:34:56Z', NULL) AS TIMESTAMP_NTZ) AS STRING) AS c1,
                  CAST(CAST(named_struct('a', IF(id >= 0, TIMESTAMP_NTZ '2024-07-15 12:34:56', NULL)) AS STRUCT<a: TIMESTAMP>) AS STRING) AS c2
                FROM range(2)
                """,
                ("2024-07-15 21:34:56", "{2024-07-15 12:34:56}"),
            ),
            (
                "America/New_York",
                """
                SELECT id,
                  CAST(CAST(IF(id >= 0, TIMESTAMP '2024-11-03 01:30:00Z', NULL) AS TIMESTAMP_NTZ) AS STRING) AS c1,
                  CAST(CAST(named_struct('a', IF(id >= 0, TIMESTAMP_NTZ '2024-11-03 01:30:00', NULL)) AS STRUCT<a: TIMESTAMP>) AS STRING) AS c2
                FROM range(2)
                """,
                ("2024-11-02 21:30:00", "{2024-11-03 01:30:00}"),
            ),
            (
                "America/New_York",
                """
                SELECT id,
                  CAST(CAST(IF(id >= 0, TIMESTAMP '2024-03-10 02:30:00Z', NULL) AS TIMESTAMP_NTZ) AS STRING) AS c1,
                  CAST(CAST(named_struct('a', IF(id >= 0, TIMESTAMP_NTZ '2024-03-10 02:30:00', NULL)) AS STRUCT<a: TIMESTAMP>) AS STRING) AS c2
                FROM range(2)
                """,
                ("2024-03-09 21:30:00", "{2024-03-10 03:30:00}"),
            ),
        ]
        for tz, sql, expected_pair in nested_cases:
            spark.conf.set("spark.sql.session.timeZone", tz)
            assert [tuple(r) for r in spark.sql(sql).repartition(2).orderBy("id").collect()] == [
                (0, *expected_pair),
                (1, *expected_pair),
            ]

        # CSE must still deduplicate genuinely identical TIMESTAMP expressions (same timezone).
        if not is_jvm_spark():
            spark.conf.set("spark.sql.session.timeZone", "America/New_York")
            plan_text = spark.sql(
                """
                EXPLAIN EXTENDED
                SELECT
                  CAST(IF(id >= 0, TIMESTAMP '2024-07-15 12:34:56Z', NULL) AS DATE) AS d1,
                  CAST(IF(id >= 0, TIMESTAMP '2024-07-15 12:34:56Z', NULL) AS STRING) AS s1
                FROM range(2)
                """
            ).first()[0]
            assert "__common_expr" in plan_text
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_nested_session_timestamp_cast_not_null_struct_validation(spark, tmp_path):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    prev_ansi = spark.conf.get("spark.sql.ansi.enabled")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")

        # Nullable struct fields cannot narrow to NOT NULL in CAST (even when NULL rows are
        # filtered out) or TRY_CAST under ANSI or non-ANSI modes.
        rejected_always = [
            "SELECT TRY_CAST(named_struct('a', CAST(NULL AS TIMESTAMP_NTZ)) AS STRUCT<a: TIMESTAMP NOT NULL>)",
            "SELECT TRY_CAST(named_struct('a', CAST(NULL AS DATE)) AS STRUCT<a: TIMESTAMP NOT NULL>)",
            "SELECT TRY_CAST(named_struct('a', CAST(NULL AS STRING)) AS STRUCT<a: TIMESTAMP NOT NULL>)",
            "SELECT TRY_CAST(named_struct('a', CAST(NULL AS TIMESTAMP)) AS STRUCT<a: STRING NOT NULL>)",
            "SELECT CAST(named_struct('a', ntz) AS STRUCT<a: TIMESTAMP NOT NULL>) "
            "FROM VALUES (0, TIMESTAMP_NTZ '2024-07-15 12:34:56'), (1, NULL) AS v(id, ntz) WHERE id = 0",
            "SELECT CAST(named_struct('a', s) AS STRUCT<a: TIMESTAMP NOT NULL>) "
            "FROM VALUES (0, '2024-07-15 12:34:56'), (1, NULL) AS v(id, s) WHERE id = 0",
            "SELECT TRY_CAST(array(named_struct('a', CAST(NULL AS TIMESTAMP_NTZ))) AS ARRAY<STRUCT<a: TIMESTAMP NOT NULL>>)",
            "SELECT TRY_CAST(map(1, named_struct('a', CAST(NULL AS TIMESTAMP_NTZ))) AS MAP<INT, STRUCT<a: TIMESTAMP NOT NULL>>)",
            "SELECT TRY_CAST(named_struct('x', CAST(NULL AS TIMESTAMP_NTZ)) AS STRUCT<a: TIMESTAMP NOT NULL>)",
        ]
        for ansi in ("true", "false"):
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            for sql in rejected_always:
                with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
                    spark.sql(sql).collect()

        # Non-nullable STRING -> NOT NULL TIMESTAMP struct field: rejected in TRY_CAST and
        # non-ANSI CAST, allowed in ANSI CAST (failing on malformed string input).
        spark.conf.set("spark.sql.ansi.enabled", "true")
        with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
            spark.sql(
                "SELECT TRY_CAST(named_struct('a', '2024-07-15 12:34:56') AS STRUCT<a: TIMESTAMP NOT NULL>)"
            ).collect()
        valid_ansi = spark.sql(
            "SELECT CAST(CAST(named_struct('a', '2024-07-15 12:34:56') AS STRUCT<a: TIMESTAMP NOT NULL>) AS STRING)"
        ).first()[0]
        assert valid_ansi == "{2024-07-15 12:34:56}"
        with pytest.raises(Exception, match="CAST_INVALID_INPUT"):
            spark.sql("SELECT CAST(named_struct('a', 'not-a-timestamp') AS STRUCT<a: TIMESTAMP NOT NULL>)").collect()

        spark.conf.set("spark.sql.ansi.enabled", "false")
        with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
            spark.sql(
                "SELECT CAST(named_struct('a', s, 'b', 1) AS STRUCT<a: TIMESTAMP NOT NULL, b: INT>) "
                "FROM VALUES (0, '2024-07-15 12:34:56'), (1, 'bad') AS v(id, s)"
            ).collect()

        # Non-nullable MAP keys, ARRAY elements, and MAP values reject safe STRING -> TIMESTAMP /
        # TIMESTAMP_NTZ casts as well as nullable TIMESTAMP_NTZ -> non-nullable TIMESTAMP casts.
        arr_str_df = spark.sql(
            "SELECT id, CASE WHEN id = 0 THEN array('2024-07-15 12:00:00') ELSE array('bad') END AS a "
            "FROM VALUES (0), (1) AS t(id)"
        ).repartition(4)
        arr_ntz_df = spark.sql(
            "SELECT id, CASE WHEN id = 0 THEN array(TIMESTAMP_NTZ '2024-07-15 12:00:00') "
            "ELSE array(CAST(NULL AS TIMESTAMP_NTZ)) END AS a FROM VALUES (0), (1) AS t(id)"
        ).repartition(4)
        map_str_df = spark.sql(
            "SELECT id, CASE WHEN id = 0 THEN map(1, '2024-07-15 12:00:00') ELSE map(1, 'bad') END AS m "
            "FROM VALUES (0), (1) AS t(id)"
        ).repartition(4)
        map_ntz_df = spark.sql(
            "SELECT id, CASE WHEN id = 0 THEN map(1, TIMESTAMP_NTZ '2024-07-15 12:00:00') "
            "ELSE map(1, CAST(NULL AS TIMESTAMP_NTZ)) END AS m FROM VALUES (0), (1) AS t(id)"
        ).repartition(4)

        for ansi in ("true", "false"):
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            for sql in (
                "SELECT TRY_CAST(map('bad', 1) AS MAP<TIMESTAMP, INT>)",
                "SELECT TRY_CAST(map('bad', 1) AS MAP<TIMESTAMP_NTZ, INT>)",
            ):
                with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
                    spark.sql(sql).collect()
            with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
                arr_str_df.select("id", F.col("a").try_cast(ArrayType(TimestampType(), containsNull=False))).collect()
            with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
                arr_ntz_df.select("id", F.col("a").try_cast(ArrayType(TimestampType(), containsNull=False))).collect()
            with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
                map_str_df.select(
                    "id", F.col("m").try_cast(MapType(IntegerType(), TimestampType(), valueContainsNull=False))
                ).collect()
            with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
                map_ntz_df.select(
                    "id", F.col("m").try_cast(MapType(IntegerType(), TimestampType(), valueContainsNull=False))
                ).collect()

        # Non-nullable non-string temporal struct fields -> NOT NULL remain allowed in TRY_CAST,
        # and direct MAP<TIMESTAMP, INT> TRY_CAST remains valid.
        spark.conf.set("spark.sql.ansi.enabled", "true")
        assert (
            spark.sql(
                "SELECT CAST(TRY_CAST(named_struct('a', TIMESTAMP_NTZ '2024-07-15 12:34:56') "
                "AS STRUCT<a: TIMESTAMP NOT NULL>) AS STRING)"
            ).first()[0]
            == "{2024-07-15 12:34:56}"
        )
        assert (
            spark.sql(
                "SELECT CAST(TRY_CAST(named_struct('a', DATE '2024-07-15') AS STRUCT<a: TIMESTAMP NOT NULL>) AS STRING)"
            ).first()[0]
            == "{2024-07-15 00:00:00}"
        )
        assert (
            spark.sql(
                "SELECT CAST(TRY_CAST(map(TIMESTAMP_NTZ '2024-07-15 12:34:56', 1) AS MAP<TIMESTAMP, INT>) AS STRING)"
            ).first()[0]
            == "{2024-07-15 12:34:56 -> 1}"
        )

        # Encoded Arrow Dictionary / RunEndEncoded fields with inner nulls cannot bypass NOT NULL.
        if not is_jvm_spark():
            from pyarrow import ipc

            enc_file = tmp_path / "encoded_inner_nulls_ts.arrow"
            dict_arr = pa.DictionaryArray.from_arrays(
                pa.array([0, 1], type=pa.int32()),
                pa.array(["2024-07-15 12:34:56", None], type=pa.string()),
            )
            ree_arr = pa.RunEndEncodedArray.from_arrays(
                pa.array([1, 2], type=pa.int32()),
                pa.array(["2024-07-15 12:34:56", None], type=pa.string()),
            )
            s_dict = pa.StructArray.from_arrays([dict_arr], fields=[pa.field("a", dict_arr.type, nullable=False)])
            s_ree = pa.StructArray.from_arrays([ree_arr], fields=[pa.field("a", ree_arr.type, nullable=False)])
            tbl = pa.table(
                {"s_dict": s_dict, "s_ree": s_ree},
                schema=pa.schema(
                    [
                        pa.field("s_dict", s_dict.type, nullable=True),
                        pa.field("s_ree", s_ree.type, nullable=True),
                    ]
                ),
            )
            with pa.OSFile(str(enc_file), "wb") as sink, ipc.new_file(sink, tbl.schema) as writer:
                writer.write_table(tbl)
            spark.read.format("arrow").load(str(enc_file)).createOrReplaceTempView("v_enc_nn_ts")
            for col_name in ("s_dict", "s_ree"):
                for cast_op in ("CAST", "TRY_CAST"):
                    with pytest.raises(Exception, match=r"CAST_WITHOUT_SUGGESTION|nullable|Cannot cast"):
                        spark.sql(
                            f"SELECT {cast_op}({col_name} AS STRUCT<a: TIMESTAMP NOT NULL>) FROM v_enc_nn_ts"  # noqa: S608
                        ).collect()
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)
        spark.conf.set("spark.sql.ansi.enabled", prev_ansi)


def test_cse_deep_commutative_binary_chain_linear_and_stack_safe(spark):
    depth = 300
    chain = " + ".join(["id", *(str(i) for i in range(1, depth + 1))])
    expected_sum = depth * (depth + 1) // 2
    df = spark.sql(f"SELECT ({chain}) AS c1, ({chain}) AS c2 FROM range(3)")  # noqa: S608
    rows = [(r.c1, r.c2) for r in df.orderBy("c1").collect()]
    assert rows == [(i + expected_sum, i + expected_sum) for i in range(3)]
    if not is_jvm_spark():
        plan_text = spark.sql(
            f"EXPLAIN EXTENDED SELECT ({chain}) AS c1, ({chain}) AS c2 FROM range(3)"  # noqa: S608
        ).first()[0]
        assert "__common_expr" in plan_text
