# SPDX-License-Identifier: Apache-2.0

from datetime import datetime
from decimal import Decimal

import pytest

from pysail.testing.spark.utils.sql import escape_sql_string_literal


@pytest.fixture
def location(spark, tmp_path):
    yield escape_sql_string_literal(str(tmp_path / "assignment"))
    spark.sql("DROP TABLE IF EXISTS assignment")


@pytest.mark.parametrize("file_format", ["parquet", "json", "csv"])
@pytest.mark.parametrize("partition", ["", "PARTITIONED BY (p)"])
def test_insert_command_result(spark, location, file_format, partition):
    spark.sql(f"CREATE TABLE assignment (i INT, p INT) USING {file_format} {partition} LOCATION '{location}'")
    # Collecting a committed write must succeed without exposing the sink row count.
    result = spark.sql("INSERT INTO assignment VALUES (1, 10), (2, 20)")
    assert result.collect() == []
    assert result.columns == []
    assert spark.sql("SELECT * FROM assignment ORDER BY i").collect() == [(1, 10), (2, 20)]


def test_ctas_command_result(spark, location):
    result = spark.sql(f"CREATE TABLE assignment USING parquet LOCATION '{location}' AS SELECT 42 AS id")
    assert result.collect() == []
    assert result.columns == []
    assert spark.table("assignment").collect() == [(42,)]


def test_insert_nested_assignments(spark, location):
    # Spark 4.3 TableOutputResolver resolves fields recursively by position.
    spark.sql(
        f"""CREATE TABLE assignment (
            d DECIMAL(5,2), a ARRAY<STRUCT<a:INT,b:INT>>, m MAP<STRING,DECIMAL(5,2)>,
            t STRUCT<t:TIMESTAMP_NTZ>, ts TIMESTAMP
        ) USING parquet LOCATION '{location}'"""
    )
    previous = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
    try:
        spark.sql(
            """INSERT INTO assignment SELECT 1.005D, array(named_struct('b',1,'a',2), NULL),
                map('d',-1.005D), named_struct('x',TIMESTAMP '1969-12-31 15:59:58.9'),
                TIMESTAMP_NTZ '2024-01-01 00:00:00'"""
        ).collect()
        assert spark.sql("SELECT d, a, m, t.t, unix_micros(ts) FROM assignment").collect() == [
            (
                Decimal("1.01"),
                [(1, 2), None],
                {"d": Decimal("-1.01")},
                datetime(1969, 12, 31, 15, 59, 58, 900000),  # noqa: DTZ001 - TIMESTAMP_NTZ
                1704096000000000,
            )
        ]
    finally:
        spark.conf.set("spark.sql.session.timeZone", previous)


@pytest.mark.parametrize("value", ["'123'", "true", "date '1970-01-01'"])
def test_ansi_rejects_unsafe_insert(spark, location, value):
    spark.sql(f"CREATE TABLE assignment (i INT) USING parquet LOCATION '{location}'")
    with pytest.raises(Exception, match="CANNOT_SAFELY_CAST"):
        spark.sql(f"INSERT INTO assignment SELECT {value}").collect()
    assert spark.table("assignment").collect() == []


def test_nested_decimal_cast(spark):
    row = spark.sql(
        """SELECT cast(array(1.005D, -1.005D, NULL) AS ARRAY<DECIMAL(5,2)>),
            cast(named_struct('x', 1.005D) AS STRUCT<d:DECIMAL(5,2)>),
            try_cast(map('d', 1.005D, 'overflow', 1000D) AS MAP<STRING,DECIMAL(5,2)>)"""
    ).first()
    assert row == (
        [Decimal("1.01"), Decimal("-1.01"), None],
        (Decimal("1.01"),),
        {"d": Decimal("1.01"), "overflow": None},
    )


def test_create_and_insert_with_repeated_literals(spark, location):
    result = spark.sql(f"CREATE TABLE assignment USING parquet LOCATION '{location}' AS SELECT 1 AS i, 2 AS j, 3 AS k")
    assert result.collect() == []
    spark.sql("INSERT INTO assignment SELECT 4, NULL, NULL").collect()
    spark.sql("INSERT INTO assignment (i, j, k) SELECT 5, 5, 5").collect()
    assert spark.sql("SELECT * FROM assignment ORDER BY i").collect() == [(1, 2, 3), (4, None, None), (5, 5, 5)]


def test_delta_insert_scalar_conversions(spark, location):
    # Delta Spark 4.5.0 accepts these assignments with ANSI store assignment.
    spark.sql(
        f"""CREATE TABLE assignment (d DECIMAL(5,2), a STRING, m STRING, b BOOLEAN, dt DATE)
            USING delta LOCATION '{location}'"""
    )
    spark.sql("""INSERT INTO assignment SELECT 1.005D, array(1, null, 2), map('a', 2), 1.5, '2025'""").collect()
    assert spark.sql("SELECT d, a, m, b, CAST(dt AS STRING) FROM assignment").collect() == [
        (Decimal("1.01"), "[1, null, 2]", "{a -> 2}", True, "2025-01-01")
    ]


def test_legacy_nested_numeric_cast(spark):
    previous = spark.conf.get("spark.sql.ansi.enabled")
    spark.conf.set("spark.sql.ansi.enabled", "false")
    try:
        row = spark.sql(
            """SELECT cast(array(128, -129, NULL) AS ARRAY<TINYINT>),
                cast(named_struct('a', 999.995, 'b', 129) AS STRUCT<x:DECIMAL(5,2), y:TINYINT>),
                cast(map('k', 'bad') AS MAP<STRING,DECIMAL(5,2)>)"""
        ).first()
        assert row == ([-128, 127, None], (None, -127), {"k": None})
    finally:
        spark.conf.set("spark.sql.ansi.enabled", previous)
