# SPDX-License-Identifier: Apache-2.0

import os
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest
from pyspark.sql import Row

from pysail.testing.spark.utils.common import is_jvm_spark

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
    # Migrated from deleted Rust unit test `sail-common/src/datetime/mod.rs`.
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

    for invalid in ["", ":", "MSK-3", "Nonsense/Zone", "/usr/share/zoneinfo/UTC"]:
        os.environ["TZ"] = invalid
        spark.sql("SET TIME ZONE LOCAL").collect()
        got = spark.sql("SELECT current_timezone() AS z").first().z
        assert got == baseline, (invalid, got, baseline)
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


@pytest.mark.usefixtures("restore_time_zone")
def test_explain_and_time_travel_respect_session_timezone(spark, tmp_path):
    explain_sql = (
        "EXPLAIN SELECT current_timezone() AS tz, "
        "unix_seconds(TIMESTAMP '2024-01-15 10:00:00') AS ep, "
        "TIMESTAMP '2024-01-15 10:00:00' AS ts"
    )
    spark.conf.set(KEY, "America/Los_Angeles")
    plan_la = spark.sql(explain_sql).first()[0]
    assert "America/Los_Angeles" in plan_la
    assert "1705341600" in plan_la
    assert "Asia/Tokyo" not in plan_la
    assert "1705280400" not in plan_la

    if not is_jvm_spark():
        assert "1705341600000000" in plan_la
        analyze_la = spark.sql(
            "EXPLAIN ANALYZE SELECT current_timezone() AS tz, TIMESTAMP '2024-01-15 10:00:00' AS ts"
        ).first()[0]
        assert "America/Los_Angeles" in analyze_la
        assert "1705341600000000" in analyze_la
        assert "output_rows=1" in analyze_la

    spark.conf.set(KEY, "Asia/Tokyo")
    plan_tokyo = spark.sql(explain_sql).first()[0]
    assert "Asia/Tokyo" in plan_tokyo
    assert "1705280400" in plan_tokyo
    assert "America/Los_Angeles" not in plan_tokyo
    assert "1705341600" not in plan_tokyo

    if not is_jvm_spark():
        assert "1705280400000000" in plan_tokyo
        analyze_tokyo = spark.sql(
            "EXPLAIN ANALYZE SELECT current_timezone() AS tz, TIMESTAMP '2024-01-15 10:00:00' AS ts"
        ).first()[0]
        assert "Asia/Tokyo" in analyze_tokyo
        assert "1705280400000000" in analyze_tokyo
        assert "output_rows=1" in analyze_tokyo

        # Delta TIMESTAMP AS OF resolves unqualified wall-clock strings in the active session timezone.
        delta_dir = tmp_path / "tt_tz_delta"
        spark.sql("SELECT 1 AS id").write.format("delta").save(str(delta_dir))
        time.sleep(0.2)
        between_utc = datetime.now(UTC)
        time.sleep(0.2)
        spark.sql("SELECT 2 AS id").write.format("delta").mode("append").save(str(delta_dir))

        la_tz = ZoneInfo("America/Los_Angeles")
        tokyo_tz = ZoneInfo("Asia/Tokyo")
        fmt = "%Y-%m-%d %H:%M:%S.%f"
        between_la = between_utc.astimezone(la_tz).strftime(fmt)
        after_la = (between_utc + timedelta(hours=1)).astimezone(la_tz).strftime(fmt)
        between_tokyo = between_utc.astimezone(tokyo_tz).strftime(fmt)
        # 1h before commit in Tokyo wall-clock is ~8h AFTER v1 if erroneously parsed as UTC.
        before_tokyo = (between_utc - timedelta(hours=1)).astimezone(tokyo_tz).strftime(fmt)

        spark.conf.set(KEY, "America/Los_Angeles")
        rows_la_v0 = (
            spark.read.format("delta").option("timestampAsOf", between_la).load(str(delta_dir)).orderBy("id").collect()
        )
        assert [r.id for r in rows_la_v0] == [1]
        rows_la_v1 = (
            spark.read.format("delta").option("timestampAsOf", after_la).load(str(delta_dir)).orderBy("id").collect()
        )
        assert [r.id for r in rows_la_v1] == [1, 2]

        spark.conf.set(KEY, "Asia/Tokyo")
        # If parsed as UTC instead of Asia/Tokyo (+9h), between_tokyo would read v1 [1, 2].
        rows_tokyo_v0 = (
            spark.read.format("delta")
            .option("timestampAsOf", between_tokyo)
            .load(str(delta_dir))
            .orderBy("id")
            .collect()
        )
        assert [r.id for r in rows_tokyo_v0] == [1]
        # If parsed as UTC instead of Asia/Tokyo, before_tokyo (+8h UTC) would falsely succeed.
        with pytest.raises(Exception, match=r"(?i)(No version.*at or before|before the earliest)"):
            spark.read.format("delta").option("timestampAsOf", before_tokyo).load(str(delta_dir)).collect()
