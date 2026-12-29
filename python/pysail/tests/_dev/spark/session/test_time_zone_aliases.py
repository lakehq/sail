# SPDX-License-Identifier: Apache-2.0

import os
import subprocess
import sys

import pytest
from pyspark.sql import Row

KEY = "spark.sql.session.timeZone"
ZONE = "Asia/Tokyo"


@pytest.fixture
def restore_time_zone(spark):
    original = spark.conf.get(KEY)
    yield
    spark.conf.set(KEY, original)


def assert_time_zones_agree(spark):
    # The optimizer reads the DataFusion time zone, and the comparison of a TIMESTAMP_NTZ value
    # with the same wall-clock time as TIMESTAMP only holds if that is the session time zone.
    df = spark.sql("SELECT TIMESTAMP_NTZ '2020-06-14 12:00:00' AS ntz, TIMESTAMP '2020-06-14 12:00:00' AS ltz")
    assert df.selectExpr("ntz = ltz AS equal").collect() == [Row(equal=True)]


def current_time_zone(spark):
    return spark.sql("SELECT current_timezone() AS zone").first().zone


@pytest.mark.parametrize("variable", ["timezone", "time.zone"])
@pytest.mark.usefixtures("restore_time_zone")
def test_sql_set_of_a_key_named_like_a_time_zone_leaves_the_session_time_zone(spark, variable):
    spark.conf.set(KEY, "UTC")
    assert spark.sql(f"SET {variable} = '{ZONE}'").collect() == [Row(key=variable, value=f"'{ZONE}'")]
    assert spark.conf.get(variable) == f"'{ZONE}'"
    assert current_time_zone(spark) == "UTC"
    spark.sql(f"RESET {variable}").collect()
    assert current_time_zone(spark) == "UTC"
    assert_time_zones_agree(spark)


@pytest.mark.parametrize(
    "statement",
    [
        f"SET {KEY} = {ZONE}",
        f"SET TIME ZONE '{ZONE}'",
        pytest.param(
            f"SET datafusion.execution.time_zone = '{ZONE}'",
            marks=pytest.mark.spark(skip_if_jvm=True, reason="the DataFusion time zone is specific to Sail"),
        ),
    ],
)
@pytest.mark.usefixtures("restore_time_zone")
def test_sql_set_of_the_session_time_zone_sets_the_datafusion_time_zone(spark, statement):
    spark.conf.set(KEY, "UTC")
    spark.sql(statement).collect()
    assert spark.conf.get(KEY) == ZONE
    assert current_time_zone(spark) == ZONE
    assert_time_zones_agree(spark)


@pytest.mark.usefixtures("restore_time_zone")
def test_conf_set_of_the_session_time_zone_sets_the_datafusion_time_zone(spark):
    spark.conf.set(KEY, ZONE)
    assert current_time_zone(spark) == ZONE
    assert_time_zones_agree(spark)


@pytest.mark.parametrize(
    "statement",
    [
        f"RESET {KEY}",
        pytest.param(
            "RESET datafusion.execution.time_zone",
            marks=pytest.mark.spark(skip_if_jvm=True, reason="the DataFusion time zone is specific to Sail"),
        ),
    ],
)
@pytest.mark.usefixtures("restore_time_zone")
def test_sql_reset_of_the_session_time_zone_resets_the_datafusion_time_zone(spark, statement):
    spark.conf.set(KEY, "Pacific/Kiritimati")
    spark.sql(statement).collect()
    assert current_time_zone(spark) != "Pacific/Kiritimati"
    assert_time_zones_agree(spark)


@pytest.mark.usefixtures("restore_time_zone")
def test_conf_unset_of_the_session_time_zone_resets_the_datafusion_time_zone(spark):
    spark.conf.set(KEY, "Pacific/Kiritimati")
    spark.conf.unset(KEY)
    zone = current_time_zone(spark)
    assert zone != "Pacific/Kiritimati"
    assert spark.conf.get(KEY) == zone
    assert spark.conf.get(KEY, "Atlantic/Reykjavik") == "Atlantic/Reykjavik"
    if hasattr(spark.conf, "getAll"):
        assert KEY not in spark.conf.getAll
    assert_time_zones_agree(spark)


@pytest.mark.spark(skip_if_jvm=True, reason="the DataFusion time zone is specific to Sail")
def test_sql_set_of_the_datafusion_time_zone_rejects_a_zone_spark_cannot_resolve(spark):
    original = spark.conf.get(KEY)
    with pytest.raises(Exception, match=r"INVALID_CONF_VALUE\.TIME_ZONE"):
        spark.sql("SET datafusion.execution.time_zone = 'Mars/Olympus'").collect()
    assert spark.conf.get(KEY) == original


@pytest.mark.spark(skip_if_jvm=True, reason="the DataFusion time zone is specific to Sail")
@pytest.mark.usefixtures("restore_time_zone")
def test_sql_set_of_mixed_case_datafusion_time_zone_is_rejected_without_split_brain(spark):
    spark.sql("SET TIME ZONE 'Europe/London'").collect()
    with pytest.raises(Exception):  # noqa: B017, PT011
        spark.sql("SET datafusion.EXECUTION.TIME_ZONE = 'Asia/Tokyo'").collect()
    assert spark.conf.get(KEY) == "Europe/London"
    assert current_time_zone(spark) == "Europe/London"
    assert_time_zones_agree(spark)
    assert (
        spark.sql(
            "SELECT count(*) AS c FROM (SELECT TIMESTAMP_NTZ '2024-07-01 01:00:00' AS ntz) "
            "WHERE ntz = timestamp_seconds(1719792000)"
        )
        .first()
        .c
        == 1
    )


@pytest.mark.spark(skip_if_jvm=True, reason="the DataFusion time zone is specific to Sail")
@pytest.mark.usefixtures("restore_time_zone")
def test_sql_set_of_the_datafusion_time_zone_returns_the_key_and_the_value(spark):
    result = spark.sql(f"SET datafusion.execution.time_zone = '{ZONE}'").collect()
    assert result == [Row(key="datafusion.execution.time_zone", value=ZONE)]
    assert spark.conf.get(KEY) == ZONE
    assert_time_zones_agree(spark)


@pytest.mark.spark(skip_if_jvm=True, reason="the DataFusion time zone is specific to Sail")
@pytest.mark.usefixtures("restore_time_zone")
def test_sql_reset_of_the_datafusion_time_zone_is_the_reset_of_the_session_time_zone(spark):
    zones = []
    for statement in [f"RESET {KEY}", "RESET datafusion.execution.time_zone"]:
        spark.conf.set(KEY, "Pacific/Kiritimati")
        spark.sql(statement).collect()
        zones.append((spark.conf.get(KEY), current_time_zone(spark)))
        assert_time_zones_agree(spark)
    assert zones[0] == zones[1]


@pytest.mark.spark(skip_if_jvm=True, reason="Tests Sail config_manager isolation and DataFusion ANSI reset mirroring")
@pytest.mark.usefixtures("restore_time_zone")
def test_conf_set_and_unset_succeed_with_unrelated_bogus_config_and_ansi_reset(spark):
    old_ansi = spark.conf.get("spark.sql.ansi.enabled")
    bogus_key = "spark.sql.storeAssignmentPolicy"
    old_policy = spark.conf.get(bogus_key, None)
    try:
        spark.conf.set(bogus_key, "BOGUS")
        spark.conf.set(KEY, ZONE)
        spark.conf.set("spark.sql.ansi.enabled", "false")
        spark.conf.unset(KEY)
    finally:
        if old_policy is None:
            spark.conf.unset(bogus_key)
        else:
            spark.conf.set(bogus_key, old_policy)

    try:
        assert current_time_zone(spark) != ZONE
        assert_time_zones_agree(spark)
        assert spark.sql("SELECT CAST('bad' AS INT) AS v").first().v is None
    finally:
        spark.conf.set("spark.sql.ansi.enabled", old_ansi)

    try:
        spark.sql("RESET spark.sql.ansi.enabled").collect()
        default_ansi = spark.conf.get("spark.sql.ansi.enabled")
        assert spark.conf.get("spark.sql.ansi.enabled", "SENTINEL") == "SENTINEL"

        spark.sql("SET spark.sql.ansi.enabled = false").collect()
        spark.sql("SET datafusion.execution.enable_ansi_mode = true").collect()
        assert spark.conf.get("spark.sql.ansi.enabled") == "true"
        spark.sql("SET datafusion.execution.enable_ansi_mode = false").collect()
        assert spark.conf.get("spark.sql.ansi.enabled") == "false"
        assert spark.sql("SELECT CAST('bad' AS INT) AS v").first().v is None

        # Set the opposite of Spark's version default (`false` on 3.5, `true` on 4.x)
        # so RESET visibly restores both `spark.sql.ansi.enabled` and DataFusion ANSI mode.
        opposite = "true" if default_ansi == "false" else "false"
        spark.sql(f"SET datafusion.execution.enable_ansi_mode = {opposite}").collect()
        assert spark.conf.get("spark.sql.ansi.enabled") == opposite
        spark.sql("RESET datafusion.execution.enable_ansi_mode").collect()
        assert spark.conf.get("spark.sql.ansi.enabled") == default_ansi
        assert spark.conf.get("spark.sql.ansi.enabled", "SENTINEL") == "SENTINEL"
        if default_ansi == "true":
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.sql("SELECT CAST('bad' AS INT) AS v").collect()
        else:
            assert spark.sql("SELECT CAST('bad' AS INT) AS v").first().v is None
    finally:
        spark.conf.set("spark.sql.ansi.enabled", old_ansi)


@pytest.mark.spark(skip_if_jvm=True, reason="Starts a dedicated Sail server in a subprocess to test TZ env var")
def test_system_timezone_from_tz_env_var():
    code = """
import os
from pysail.testing.spark.session import spark_connect_server, spark_session_factory

with spark_connect_server() as server, spark_session_factory(server.remote) as sessions:
    spark = sessions.create()
    os.environ.pop("TZ", None)
    spark.sql("SET TIME ZONE LOCAL").collect()
    baseline = spark.sql("SELECT current_timezone() AS z").first().z
    assert baseline

    for raw, expected in [
        ("UTC", "UTC"),
        ("Etc/UTC", "Etc/UTC"),
        ("Z", "Z"),
        ("GMT+0", "GMT+0"),
        ("GMT-0", "GMT-0"),
        ("ROC", "GMT+08:00"),
        (":ROC", "GMT+08:00"),
        ("posix/ROC", "GMT+08:00"),
        (":posix/ROC", "GMT+08:00"),
        ("right/ROC", "GMT+08:00"),
        (":right/ROC", "GMT+08:00"),
        ("posix/America/New_York", "America/New_York"),
        ("right/America/New_York", "America/New_York"),
        ("SystemV/EST5EDT", "SystemV/EST5EDT"),
        ("America/New_York", "America/New_York"),
        ("EST5EDT", "EST5EDT"),
        ("+05:30", "+05:30"),
        (":UTC", "UTC"),
        (":Europe/Moscow", "Europe/Moscow"),
    ]:
        os.environ["TZ"] = raw
        spark.sql("SET TIME ZONE LOCAL").collect()
        got = spark.sql("SELECT current_timezone() AS z").first().z
        assert got == expected, (raw, got, expected)

    for invalid in ["", ":", "MSK-3", "Nonsense/Zone", "Invalid/Zone", "/usr/share/zoneinfo/UTC"]:
        os.environ["TZ"] = invalid
        spark.sql("SET TIME ZONE LOCAL").collect()
        got = spark.sql("SELECT current_timezone() AS z").first().z
        assert got == baseline, (invalid, got, baseline)

    # `/usr/share/zoneinfo/Factory` exists on macOS/Linux (offset +00:00) so macOS CoreFoundation
    # reports `Factory` from `get_timezone()` and falls back to `UTC`, whereas Linux reads
    # `/etc/localtime` (`baseline`). In both cases `Factory` itself must be rejected and replaced
    # by a valid Spark time zone.
    for factory in ["Factory", ":Factory", "posix/Factory", "right/Factory"]:
        os.environ["TZ"] = factory
        spark.sql("SET TIME ZONE LOCAL").collect()
        got = spark.sql("SELECT current_timezone() AS z").first().z
        assert "Factory" not in got and got in {baseline, "UTC"}, (factory, got, baseline)
        assert spark.sql("SELECT TIMESTAMP '2024-01-15 00:30:00' AS t").collect()[0].t is not None
"""
    env = {**os.environ}
    env.pop("SPARK_REMOTE", None)
    result = subprocess.run(
        [sys.executable, "-c", code],
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize(
    ("env_tz", "expected_tz"),
    [
        ("ROC", "GMT+08:00"),
        ("posix/ROC", "GMT+08:00"),
        ("right/ROC", "GMT+08:00"),
        ("GMT+0", "GMT+0"),
        ("GMT-0", "GMT-0"),
        ("Factory", None),
        ("Invalid/Zone", None),
    ],
)
@pytest.mark.spark(skip_if_jvm=True, reason="Starts a dedicated Sail server under process TZ env var")
def test_session_startup_and_reset_under_host_tz_env_var(env_tz, expected_tz):
    code = f"""
import contextlib
from pyspark.sql import SparkSession
from pysail.testing.spark.session import patch_spark_connect_session, spark_connect_server

with spark_connect_server() as server:
    spark = SparkSession.builder.remote(server.remote).create()
    patch_spark_connect_session(spark)
    try:
        startup_tz = spark.sql("SELECT current_timezone() AS z").first().z
        assert startup_tz
        expected = {expected_tz!r}
        if expected is not None:
            assert startup_tz == expected, (startup_tz, expected)
        assert spark.sql("SELECT TIMESTAMP '2024-01-15 00:30:00' AS t").collect()[0].t is not None

        spark.sql("SET TIME ZONE 'UTC'").collect()
        assert spark.sql("SELECT current_timezone() AS z").first().z == "UTC"

        spark.sql("SET TIME ZONE LOCAL").collect()
        assert spark.sql("SELECT current_timezone() AS z").first().z == startup_tz

        spark.sql("SET TIME ZONE 'Asia/Tokyo'").collect()
        spark.sql("RESET spark.sql.session.timeZone").collect()
        assert spark.sql("SELECT current_timezone() AS z").first().z == startup_tz

        spark.sql("SET TIME ZONE 'Asia/Tokyo'").collect()
        spark.sql("RESET").collect()
        assert spark.sql("SELECT current_timezone() AS z").first().z == startup_tz
    finally:
        with contextlib.suppress(Exception):
            spark.stop()
"""
    env = {**os.environ, "TZ": env_tz}
    env.pop("SPARK_REMOTE", None)
    result = subprocess.run(
        [sys.executable, "-c", code],
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize(
    ("zone", "winter_epoch", "summer_epoch"),
    [
        ("SystemV/EST5EDT", 1705296600, 1721017800),
        ("+05:30:45", 1705258755, 1720983555),
    ],
)
@pytest.mark.usefixtures("restore_time_zone")
def test_non_arrow_labelable_zones_end_to_end_collect_and_partition_io(
    spark, tmp_path, zone, winter_epoch, summer_epoch
):
    spark.sql(f"SET TIME ZONE '{zone}'").collect()
    assert current_time_zone(spark) == zone
    assert_time_zones_agree(spark)

    # PyArrow IPC schema deserialization on raw TIMESTAMP / ARRAY<TIMESTAMP> / current_timestamp() columns.
    collected = spark.sql(
        """
        SELECT
          TIMESTAMP '2024-01-15 00:30:00' AS ts_winter,
          TIMESTAMP '2024-07-15 00:30:00' AS ts_summer,
          current_timestamp() AS now_ts,
          current_date() AS now_date,
          CAST(current_timestamp() AS DATE) AS ts_as_date,
          sequence(TIMESTAMP '2024-01-15 00:30:00', TIMESTAMP '2024-01-16 00:30:00', INTERVAL 1 DAY) AS seq_ts,
          to_json(named_struct('t', TIMESTAMP '2024-01-15 00:30:00')) AS json_str
        """
    ).collect()[0]
    assert collected.ts_winter is not None
    assert collected.ts_summer is not None
    assert collected.now_ts is not None
    assert collected.now_date == collected.ts_as_date
    assert len(collected.seq_ts) == 2

    # Partitioned Parquet write and read round-trip + CONVERT TO DELTA under the non-Arrow-labelable zone.
    part_dir = tmp_path / "part_parquet"
    spark.sql(
        """
        SELECT id, p_ts, val_ts
        FROM VALUES
          (1, TIMESTAMP '2024-01-15 00:30:00', TIMESTAMP '2024-01-15 10:20:30'),
          (2, TIMESTAMP '2024-07-15 00:30:00', TIMESTAMP '2024-07-15 10:20:30')
        AS t(id, p_ts, val_ts)
        """
    ).write.partitionBy("p_ts").parquet(str(part_dir))

    rows = (
        spark.read.parquet(str(part_dir))
        .selectExpr("id", "unix_seconds(p_ts) AS ps", "CAST(p_ts AS STRING) AS p_str")
        .orderBy("id")
        .collect()
    )
    assert rows == [
        Row(id=1, ps=winter_epoch, p_str="2024-01-15 00:30:00"),
        Row(id=2, ps=summer_epoch, p_str="2024-07-15 00:30:00"),
    ]

    typed_rows = (
        spark.read.schema("id INT, val_ts TIMESTAMP, p_ts TIMESTAMP")
        .parquet(str(part_dir))
        .selectExpr("id", "unix_seconds(p_ts) AS ps", "CAST(p_ts AS STRING) AS p_str")
        .orderBy("id")
        .collect()
    )
    assert typed_rows == [
        Row(id=1, ps=winter_epoch, p_str="2024-01-15 00:30:00"),
        Row(id=2, ps=summer_epoch, p_str="2024-07-15 00:30:00"),
    ]

    delta_dir = tmp_path / "convert_delta"
    spark.sql(
        """
        SELECT 1 AS id, TIMESTAMP '2024-01-15 00:30:00' AS ts
        """
    ).write.parquet(str(delta_dir))
    spark.sql(f"CONVERT TO DELTA parquet.`{delta_dir}`").collect()
    delta_rows = spark.read.format("delta").load(str(delta_dir)).selectExpr("id", "unix_seconds(ts) AS ts_s").collect()
    assert delta_rows == [Row(id=1, ts_s=winter_epoch)]


@pytest.mark.parametrize("zone", ["SystemV/EST5EDT", "+05:30:45"])
@pytest.mark.usefixtures("restore_time_zone")
def test_show_under_non_arrow_zones(spark, capsys, zone):
    spark.sql(f"SET TIME ZONE '{zone}'").collect()
    capsys.readouterr()
    spark.sql("SELECT TIMESTAMP '2024-01-15 00:30:00' AS winter_ts, TIMESTAMP '2024-07-15 00:30:00' AS summer_ts").show(
        truncate=False
    )
    shown = capsys.readouterr().out
    assert "2024-01-15 00:30:00" in shown
    assert "2024-07-15 00:30:00" in shown


@pytest.mark.spark(skip_if_jvm=True, reason="Delta Lake datasource is built into Sail")
@pytest.mark.parametrize("zone", ["SystemV/EST5EDT", "+05:30:45"])
@pytest.mark.usefixtures("restore_time_zone")
def test_delta_row_level_wall_clock_under_non_arrow_zones(spark, tmp_path, zone):
    spark.sql(f"SET TIME ZONE '{zone}'").collect()
    delta_ntz_dir = tmp_path / "delta_ntz_update"
    spark.sql(
        "SELECT 1 AS id, TIMESTAMP_NTZ '2020-01-01 00:00:00' AS ntz, TIMESTAMP '2024-01-15 00:30:00' AS ts"
    ).write.format("delta").save(str(delta_ntz_dir))
    spark.sql(f"UPDATE delta.`{delta_ntz_dir}` SET ntz = ts WHERE id = 1").collect()  # noqa: S608
    updated = spark.read.format("delta").load(str(delta_ntz_dir)).selectExpr("CAST(ntz AS STRING) AS ntz_str").collect()
    assert updated == [Row(ntz_str="2024-01-15 00:30:00")]

    spark.sql(
        f"""
        MERGE INTO delta.`{delta_ntz_dir}` AS t
        USING (SELECT 1 AS id, TIMESTAMP '2024-07-15 00:30:00' AS ts) AS s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET t.ntz = s.ts
        """
    ).collect()
    merged = spark.read.format("delta").load(str(delta_ntz_dir)).selectExpr("CAST(ntz AS STRING) AS ntz_str").collect()
    assert merged == [Row(ntz_str="2024-07-15 00:30:00")]


@pytest.mark.usefixtures("restore_time_zone")
def test_current_date_matches_subminute_offsets_across_utc_midnight(spark):
    # +14:00:45 and -17:59:45 differ by 32 hours, so at least one of them is on a different
    # calendar date than UTC at every instant of the day.
    for zone in ["+14:00:45", "-17:59:45"]:
        spark.sql(f"SET TIME ZONE '{zone}'").collect()
        row = spark.sql(
            "SELECT CAST(current_date() AS STRING) AS d, substr(CAST(current_timestamp() AS STRING), 1, 10) AS ts_d"
        ).first()
        assert row.d == row.ts_d, (zone, row)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail Arrow Dictionary and RunEndEncoded top-level session-timezone casts",
)
@pytest.mark.parametrize(
    ("zone", "expected_time0", "expected_ntz", "expected_ltz_epoch"),
    [
        ("SystemV/EST5EDT", "12:34:56", "2024-07-15 12:34:56.789123", 1705296600),
        ("+05:30:45", "22:05:41", "2024-07-15 22:05:41.789123", 1705258755),
    ],
)
@pytest.mark.usefixtures("restore_time_zone")
def test_encoded_dictionary_and_ree_timestamp_casts_under_non_arrow_zones(
    spark, zone, expected_time0, expected_ntz, expected_ltz_epoch
):
    import pyarrow as pa
    from pyspark.sql.connect.dataframe import DataFrame
    from pyspark.sql.connect.plan import LocalRelation

    # 2024-07-15 16:34:56.789123 UTC
    utc_us = 1_721_061_296 * 1_000_000 + 789_123
    # 2024-01-15 00:30:00 wall-clock ticks
    wall_us = 1_705_278_600 * 1_000_000

    dict_ltz = pa.DictionaryArray.from_arrays(
        pa.array([0], type=pa.int32()),
        pa.array([utc_us], type=pa.timestamp("us", tz="UTC")),
    )
    ree_ltz = pa.RunEndEncodedArray.from_arrays(
        pa.array([1], type=pa.int32()),
        pa.array([utc_us], type=pa.timestamp("us", tz="UTC")),
    )
    dict_ntz = pa.DictionaryArray.from_arrays(
        pa.array([0], type=pa.int32()),
        pa.array([wall_us], type=pa.timestamp("us", tz=None)),
    )
    ree_ntz = pa.RunEndEncodedArray.from_arrays(
        pa.array([1], type=pa.int32()),
        pa.array([wall_us], type=pa.timestamp("us", tz=None)),
    )
    df = DataFrame(
        LocalRelation(
            pa.table(
                {
                    "d_ltz": dict_ltz,
                    "r_ltz": ree_ltz,
                    "d_ntz": dict_ntz,
                    "r_ntz": ree_ntz,
                }
            )
        ),
        spark,
    )

    spark.conf.set("spark.sql.timeType.enabled", "true")
    spark.sql(f"SET TIME ZONE '{zone}'").collect()
    row = df.selectExpr(
        "CAST(CAST(d_ltz AS TIME(0)) AS STRING) AS d_t0",
        "CAST(CAST(r_ltz AS TIME(0)) AS STRING) AS r_t0",
        "CAST(CAST(d_ltz AS TIMESTAMP_NTZ) AS STRING) AS d_ntz_s",
        "CAST(CAST(r_ltz AS TIMESTAMP_NTZ) AS STRING) AS r_ntz_s",
        "unix_seconds(CAST(d_ntz AS TIMESTAMP)) AS d_ltz_s",
        "unix_seconds(CAST(r_ntz AS TIMESTAMP)) AS r_ltz_s",
    ).first()

    assert row.d_t0 == expected_time0
    assert row.r_t0 == expected_time0
    assert row.d_ntz_s == expected_ntz
    assert row.r_ntz_s == expected_ntz
    assert row.d_ltz_s == expected_ltz_epoch
    assert row.r_ltz_s == expected_ltz_epoch


@pytest.mark.usefixtures("restore_time_zone")
def test_unwrap_date_cast_rewrites_foldable_rhs_in_session_timezone(spark, tmp_path):
    pq_path = tmp_path / "ts_date_unwrap"
    spark.sql("SET TIME ZONE 'UTC'").collect()
    spark.sql(
        """
        SELECT id, ts FROM VALUES
          (1, timestamp_seconds(1721001600)),
          (2, timestamp_seconds(1721073600)),
          (3, timestamp_seconds(1721091600))
        AS v(id, ts)
        """
    ).write.mode("overwrite").parquet(str(pq_path))
    df = spark.read.parquet(str(pq_path))

    spark.sql("SET TIME ZONE '+05:30:45'").collect()
    assert [
        r.id
        for r in df.where("CAST(ts AS DATE) = CAST(timestamp_seconds(1721073600) AS DATE)")
        .select("id")
        .orderBy("id")
        .collect()
    ] == [2, 3]
    assert [
        r.id
        for r in df.where("CAST(ts AS DATE) < CAST(timestamp_seconds(1721073600) AS DATE)")
        .select("id")
        .orderBy("id")
        .collect()
    ] == [1]
    assert [
        r.id
        for r in df.where("CAST(ts AS DATE) = TRY_CAST(timestamp_seconds(1721073600) AS DATE)")
        .select("id")
        .orderBy("id")
        .collect()
    ] == [2, 3]

    spark.sql("SET TIME ZONE '-05:30:45'").collect()
    assert [
        r.id
        for r in df.where("CAST(ts AS DATE) = CAST(timestamp_seconds(1721091600) AS DATE)")
        .select("id")
        .orderBy("id")
        .collect()
    ] == [2, 3]

    spark.sql("SET TIME ZONE 'SystemV/EST5EDT'").collect()
    assert [
        r.id
        for r in df.where("CAST(ts AS DATE) = CAST(TIMESTAMP '2024-07-15 21:00:00' AS DATE)")
        .select("id")
        .orderBy("id")
        .collect()
    ] == [2, 3]

    spark.sql("SET TIME ZONE 'America/New_York'").collect()
    assert [
        r.id
        for r in df.where("CAST(ts AS DATE) = CAST(timestamp_seconds(1721091600) AS DATE)")
        .select("id")
        .orderBy("id")
        .collect()
    ] == [2, 3]
