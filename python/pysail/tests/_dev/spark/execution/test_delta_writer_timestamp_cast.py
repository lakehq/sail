# SPDX-License-Identifier: Apache-2.0

import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pysail.testing.spark.session import spark_connect_server
from pysail.testing.spark.utils.sql import escape_sql_string_literal

# Delta Lake on Spark rejects appending data between `TIMESTAMP` and `TIMESTAMP_NTZ` columns,
# while Sail casts it in the session time zone.
pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail casts appended timestamps for Delta tables")


# Cluster workers do not receive the session time zone, so these tests run in local mode only.
@pytest.fixture(scope="module")
def remote():
    with spark_connect_server(envs={"SAIL_MODE": "local", "SAIL_EXECUTION__DEFAULT_PARALLELISM": "2"}) as server:
        yield server.remote


def check_timestamp_ntz_append(spark, path, wall_clock, micros):
    """Appends the TIMESTAMP_NTZ value `wall_clock` to a TIMESTAMP column and checks that it is written as
    the instant `micros`, which is Spark's cast of the value in the session time zone."""
    spark.sql(
        f"CREATE TABLE ntz_cast (id INT, ts TIMESTAMP) USING delta LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        cast = f"CAST(TIMESTAMP_NTZ '{wall_clock}' AS TIMESTAMP)"
        assert spark.sql(f"SELECT unix_micros({cast}) AS micros").collect()[0].micros == micros
        spark.sql(
            f"SELECT * FROM VALUES (1, TIMESTAMP_NTZ '{wall_clock}'), (2, TIMESTAMP_NTZ '{wall_clock}') AS t(id, ts)"  # noqa: S608
        ).repartition(2).write.format("delta").mode("append").save(str(path))
        rows = spark.sql("SELECT id, unix_micros(ts) AS micros FROM ntz_cast ORDER BY id").collect()
        assert [(row.id, row.micros) for row in rows] == [(1, micros), (2, micros)]
        assert spark.sql(f"SELECT id FROM ntz_cast WHERE ts = {cast}").count() == 2  # noqa: S608
    finally:
        spark.sql("DROP TABLE IF EXISTS ntz_cast").collect()


@pytest.mark.parametrize(
    ("session_timezone", "wall_clock", "micros"),
    [
        # Like Spark's cast, a wall clock that occurs twice is the first instant (PDT), and a wall
        # clock that does not occur moves forward by the length of the gap.
        ("America/Los_Angeles", "2024-11-03 01:30:00", 1730622600000000),
        ("America/Los_Angeles", "2024-03-10 02:30:00", 1710066600000000),
        ("+05:30:15", "2024-01-01 09:00:00", 1704079785000000),
    ],
    indirect=["session_timezone"],
    ids=["repeated-hour", "skipped-hour", "offset-with-seconds"],
)
def test_delta_append_casts_timestamp_ntz_as_spark_casts(spark, tmp_path, session_timezone, wall_clock, micros):
    _ = session_timezone
    check_timestamp_ntz_append(spark, tmp_path / "table", wall_clock, micros)


@pytest.mark.parametrize(
    ("session_timezone", "wall_clock", "micros"),
    [
        ("+05:00", "-262143-01-01 00:00:00", -8334601246800000000),
        ("America/Los_Angeles", "+262142-12-31 23:59:59", 8210266905599000000),
    ],
    indirect=["session_timezone"],
    ids=["first-chrono-date", "last-chrono-date"],
)
def test_delta_append_casts_timestamp_ntz_at_the_ends_of_chrono_range(
    spark, tmp_path, session_timezone, wall_clock, micros
):
    _ = session_timezone
    check_timestamp_ntz_append(spark, tmp_path / "table", wall_clock, micros)


@pytest.mark.parametrize(
    ("session_timezone", "wall_clock"),
    [("America/Los_Angeles", "2024-11-03 01:30:00"), ("+05:30:15", "2024-01-01 09:00:00")],
    indirect=["session_timezone"],
    ids=["repeated-hour", "offset-with-seconds"],
)
@pytest.mark.parametrize("partitioned", [False, True], ids=["flat", "partitioned"])
def test_delta_append_casts_timestamp_to_timestamp_ntz_as_spark_casts(
    spark, tmp_path, session_timezone, wall_clock, partitioned
):
    _ = session_timezone
    path = tmp_path / "table"
    partition = "PARTITIONED BY (ts)" if partitioned else ""
    spark.sql(
        f"CREATE TABLE ltz_cast (id INT, ts TIMESTAMP_NTZ) USING delta {partition} "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        value = f"CAST('{wall_clock}' AS TIMESTAMP)"
        # Like Spark's cast, the session wall clock of the instant is written.
        df = spark.sql(f"SELECT * FROM VALUES (1, {value}), (2, {value}) AS t(id, ts)")  # noqa: S608
        df.repartition(2).write.format("delta").mode("append").save(str(path))
        rows = spark.sql("SELECT id, CAST(ts AS STRING) AS ts FROM ltz_cast ORDER BY id").collect()
        assert [(row.id, row.ts) for row in rows] == [(1, wall_clock), (2, wall_clock)]
    finally:
        spark.sql("DROP TABLE IF EXISTS ltz_cast").collect()


def delta_partition_values(path):
    """Returns the partition values of the data files of the Delta table at `path`."""
    files = {}
    for log in sorted((path / "_delta_log").glob("*.json")):
        for line in log.read_text().splitlines():
            action = json.loads(line)
            if "add" in action:
                files[action["add"]["path"]] = json.dumps(action["add"]["partitionValues"], sort_keys=True)
            if "remove" in action:
                files.pop(action["remove"]["path"], None)
    return set(files.values())


@pytest.mark.parametrize(
    ("session_timezone", "table_type", "values"),
    [
        # TIMESTAMP values every 15 minutes across the end of daylight saving time, so that the
        # wall clocks from 01:00 to 01:45 occur twice and are not in the order of the instants.
        ("America/Los_Angeles", "TIMESTAMP_NTZ", "timestamp_seconds(1730617200 + id * 900)"),
        # TIMESTAMP_NTZ values every 30 minutes across the start of daylight saving time, so that
        # the wall clocks 02:00 and 03:00 are the same instant, as are 02:30 and 03:30.
        (
            "America/Los_Angeles",
            "TIMESTAMP",
            "TIMESTAMP_NTZ '2024-03-10 01:00:00' + make_dt_interval(0, 0, CAST(id * 30 AS INT), 0)",
        ),
    ],
    indirect=["session_timezone"],
    ids=["timestamp-to-ntz-repeated-hour", "ntz-to-timestamp-skipped-hour"],
)
@pytest.mark.parametrize(
    ("mode", "options"),
    [("append", {}), ("overwrite", {}), ("overwrite", {"partitionOverwriteMode": "dynamic"})],
    ids=["append", "overwrite", "dynamic-overwrite"],
)
def test_delta_write_casts_timestamp_partition_values_out_of_order(
    spark, tmp_path, session_timezone, table_type, values, mode, options
):
    """The writer casts the partition values after the input is grouped by them, so a partition
    can re-appear in the input of a writer task."""
    _ = session_timezone
    path = tmp_path / "table"
    spark.sql(
        f"CREATE TABLE ts_partitioned (id INT, ts {table_type}) USING delta PARTITIONED BY (ts) "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        df = spark.sql(f"SELECT CAST(id AS INT) AS id, {values} AS ts FROM range(16)")  # noqa: S608
        column = "unix_micros(ts)" if table_type == "TIMESTAMP" else "CAST(ts AS STRING)"
        cast = df.selectExpr("id", f"CAST(ts AS {table_type}) AS ts").selectExpr("id", f"{column} AS v")
        expected = [(row.id, row.v) for row in cast.collect()]
        df.coalesce(1).write.format("delta").mode(mode).options(**options).save(str(path))
        # The table is read by path, as reading TIMESTAMP partition values by table name shifts
        # them by the session time zone offset.
        rows = spark.read.format("delta").load(str(path)).selectExpr("id", f"{column} AS v").orderBy("id").collect()
        assert [(row.id, row.v) for row in rows] == sorted(expected)
        assert len(delta_partition_values(path)) == len({v for _, v in expected})
    finally:
        spark.sql("DROP TABLE IF EXISTS ts_partitioned").collect()


def append_nanosecond_parquet(spark, tmp_path, value, source_timezone, target_type):
    """Appends a Parquet file with the nanosecond timestamp `value` to a Delta table whose `ts` column has the type
    `target_type`, and returns the table's rows."""
    source = tmp_path / "source.parquet"
    table = pa.table({"id": pa.array([1], pa.int32()), "ts": pa.array([value], pa.timestamp("ns", tz=source_timezone))})
    pq.write_table(table, source, version="2.6")
    path = tmp_path / "table"
    spark.sql(
        f"CREATE TABLE ns_cast (id INT, ts {target_type}) USING delta LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.read.parquet(str(source)).write.format("delta").mode("append").save(str(path))
        column = "unix_micros(ts)" if target_type == "TIMESTAMP" else "CAST(ts AS STRING)"
        return [(row.id, row.v) for row in spark.sql(f"SELECT id, {column} AS v FROM ns_cast").collect()]  # noqa: S608
    finally:
        spark.sql("DROP TABLE IF EXISTS ns_cast").collect()


@pytest.mark.parametrize(
    ("session_timezone", "micros"),
    [("-01:00", 9223375636000000), ("America/Phoenix", 9223397236000000)],
    indirect=["session_timezone"],
    ids=["fixed-offset", "named-zone"],
)
def test_delta_append_casts_nanosecond_timestamp_ntz_past_the_nanosecond_range(
    spark, tmp_path, session_timezone, micros
):
    """The wall clock 2262-04-11 23:47:16, near the last nanosecond timestamp, is an instant past the nanosecond range
    in a time zone west of UTC, which the microsecond column holds."""
    _ = session_timezone
    rows = append_nanosecond_parquet(spark, tmp_path, 9_223_372_036_000_000_000, None, "TIMESTAMP")
    assert rows == [(1, micros)]


@pytest.mark.parametrize(
    ("session_timezone", "wall_clock"),
    [("-01:00", "1677-09-20 23:12:44"), ("America/Los_Angeles", "1677-09-20 16:19:46")],
    indirect=["session_timezone"],
    ids=["fixed-offset", "named-zone"],
)
def test_delta_append_casts_nanosecond_timestamp_past_the_nanosecond_range(
    spark, tmp_path, session_timezone, wall_clock
):
    """The instant 1677-09-21 00:12:44 UTC, near the first nanosecond timestamp, has a wall clock before the nanosecond
    range in a time zone west of UTC, which the microsecond column holds."""
    _ = session_timezone
    rows = append_nanosecond_parquet(spark, tmp_path, -9_223_372_036_000_000_000, "UTC", "TIMESTAMP_NTZ")
    assert rows == [(1, wall_clock)]


def sql_options(options):
    if not options:
        return ""
    items = ", ".join(f"'{key}' '{value}'" for key, value in options.items())
    return f"OPTIONS ({items}) "


TABLE_REPLACEMENTS = {
    "replace-table-as-select": lambda spark, name, query, options: spark.sql(
        f"REPLACE TABLE {name} USING delta {sql_options(options)}AS {query}"
    ),
    "create-or-replace-table-as-select": lambda spark, name, query, options: spark.sql(
        f"CREATE OR REPLACE TABLE {name} USING delta {sql_options(options)}AS {query}"
    ),
    "writeto-replace": lambda spark, name, query, options: spark.sql(query)
    .writeTo(name)
    .using("delta")
    .options(**options)
    .replace(),
    "writeto-create-or-replace": lambda spark, name, query, options: spark.sql(query)
    .writeTo(name)
    .using("delta")
    .options(**options)
    .createOrReplace(),
    "save-as-table-overwrite": lambda spark, name, query, options: spark.sql(query)
    .write.format("delta")
    .mode("overwrite")
    .options(**options)
    .saveAsTable(name),
}


# The existing column type and the query values of the other timestamp type that replace it.
REPLACED_TIMESTAMP_COLUMNS = {
    # The second instant is the second 2024-11-03 01:30:00 in Los Angeles (PST).
    "timestamp-replaces-timestamp-ntz": (
        "TIMESTAMP_NTZ",
        ["timestamp_seconds(1730622600)", "timestamp_seconds(1730626200)"],
    ),
    # The second wall clock does not occur in Los Angeles.
    "timestamp-ntz-replaces-timestamp": (
        "TIMESTAMP",
        ["TIMESTAMP_NTZ '2024-11-03 01:30:00'", "TIMESTAMP_NTZ '2024-03-10 02:30:00'"],
    ),
}


@pytest.mark.parametrize("session_timezone", ["America/Los_Angeles", "Asia/Tokyo", "+05:30:15", "UTC"], indirect=True)
@pytest.mark.parametrize("column", list(REPLACED_TIMESTAMP_COLUMNS))
@pytest.mark.parametrize("options", [{}, {"overwriteSchema": "false"}], ids=["default", "no-schema-overwrite"])
@pytest.mark.parametrize("replace", list(TABLE_REPLACEMENTS))
def test_delta_table_replacement_keeps_timestamp_values_for_reads_by_name(
    spark, tmp_path, session_timezone, column, options, replace
):
    """Replacing a Delta table without overwriting its schema keeps the timestamp type of the column in the
    Delta log, while the catalog entry takes the other timestamp type of the query. The microseconds of the
    values are stored unchanged, so the table read by name returns the values, also after a second replacement."""
    _ = session_timezone
    table_type, values = REPLACED_TIMESTAMP_COLUMNS[column]
    path = tmp_path / "table"
    spark.sql(
        f"CREATE TABLE ts_replace (id INT, ts {table_type}) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    columns = [
        "id",
        "typeof(ts) AS type",
        "CAST(ts AS STRING) AS value",
        "unix_micros(CAST(ts AS TIMESTAMP)) AS micros",
    ]
    try:
        for id_, value in enumerate(values, start=1):
            query = f"SELECT {id_} AS id, {value} AS ts"
            expected = spark.sql(query).selectExpr(*columns).collect()
            TABLE_REPLACEMENTS[replace](spark, "ts_replace", query, options)
            assert spark.table("ts_replace").selectExpr(*columns).collect() == expected
    finally:
        spark.sql("DROP TABLE IF EXISTS ts_replace").collect()
