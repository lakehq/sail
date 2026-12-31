# SPDX-License-Identifier: Apache-2.0

"""Arrow conversion parity for `DataFrame.toArrow()`.

General SQL datatype coverage for `DataFrame.toArrow()` lives in
`features/to_arrow.feature`. This module keeps focused Python-API assertions
(such as `describe()` / `summary()`) and targeted parity/xfail checks measured
against Spark JVM 4.2.0 with `spark.sql.session.timeZone = UTC` and
`spark.sql.timeType.enabled = true`.
"""

import contextlib
import datetime

import pytest

pa = pytest.importorskip("pyarrow")

pytestmark = pytest.mark.spark(version=">=4", reason="Uses DataFrame.toArrow")


@pytest.fixture(scope="module")
def arrow_spark(spark):
    """The session with the confs the expected values below were captured under."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    with contextlib.suppress(Exception):
        # Internal gate; its default is `Utils.isTesting`, so TIME is unreachable without it.
        spark.conf.set("spark.sql.timeType.enabled", "true")
    return spark


# (id, query, expected pyarrow type string)
#
# The temporal rows are the load-bearing ones. TIME is `time(6)` on the Spark side but
# `time64[ns]` on the Arrow side — the unit does NOT follow the declared precision, so an
# implementation that derives the Arrow unit from the Spark precision produces time64[us]
# and diverges. TIMESTAMP carries `tz=UTC` while TIMESTAMP_NTZ carries no zone at all;
# swapping those two is the single most likely mistake and both are asserted so the pair
# discriminates. INTERVAL DAY TO SECOND becomes `duration[us]`, not an Arrow interval.
ARROW_TYPES = [
    ("timestamp", "SELECT TIMESTAMP '2024-01-15 10:30:45.123456' AS c", "timestamp[us, tz=UTC]"),
    ("timestamp_ntz", "SELECT TIMESTAMP_NTZ '2024-01-15 10:30:45.123456' AS c", "timestamp[us]"),
    ("date", "SELECT DATE '2024-01-15' AS c", "date32[day]"),
    ("time", "SELECT TIME '10:30:45.123456' AS c", "time64[ns]"),
    ("to_time", "SELECT to_time('10:30:45.123456') AS c", "time64[ns]"),
    ("to_date", "SELECT to_date('2024-01-15') AS c", "date32[day]"),
    ("to_timestamp", "SELECT to_timestamp('2024-01-15 10:30:45') AS c", "timestamp[us, tz=UTC]"),
    ("to_timestamp_ntz", "SELECT to_timestamp_ntz('2024-01-15 10:30:45') AS c", "timestamp[us]"),
    ("unix_timestamp", "SELECT unix_timestamp(TIMESTAMP '2024-01-15 10:30:45') AS c", "int64"),
    ("day_time_interval", "SELECT INTERVAL '1 02:03:04' DAY TO SECOND AS c", "duration[us]"),
    ("decimal", "SELECT CAST(1.10 AS DECIMAL(3,2)) AS c", "decimal128(3, 2)"),
    ("double", "SELECT CAST('Infinity' AS DOUBLE) AS c", "double"),
    ("binary", "SELECT X'537061726B' AS c", "binary"),
    ("array_with_null", "SELECT array(1, CAST(NULL AS INT), 3) AS c", "list<element: int32>"),
    ("map", "SELECT map('k','v') AS c", "map<string, string>"),
]


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        pytest.param(
            *case[1:],
            id=case[0],
            marks=pytest.mark.spark(version=">=4.1") if case[0] in {"time", "to_time"} else [],
        )
        for case in ARROW_TYPES
    ],
)
def test_to_arrow_type(arrow_spark, query, expected):
    table = arrow_spark.sql(query).toArrow()
    assert str(table.schema.field(0).type) == expected


def test_to_arrow_pre_epoch_fraction_keeps_its_sign(arrow_spark):
    """A pre-epoch fractional timestamp must survive as -500000us, not be rounded.

    This is the Arrow-side counterpart of the unix_timestamp truncation rule: the value
    itself is stored exactly, and only the *seconds* conversions round it.
    """
    table = arrow_spark.sql("SELECT TIMESTAMP '1969-12-31 23:59:59.5' AS c").toArrow()
    assert str(table.schema.field(0).type) == "timestamp[us, tz=UTC]"
    assert str(table.column(0)[0]) == "1969-12-31 23:59:59.500000+00:00"


def test_to_arrow_rejects_year_month_interval(arrow_spark):
    """INTERVAL YEAR TO MONTH has no Arrow representation and must be refused.

    The contrasting half of `day_time_interval` above, which DOES convert: a blanket
    "intervals are durations" mapping would silently produce a wrong type here instead of
    raising, so asserting only the day-time case would not discriminate.
    """
    df = arrow_spark.sql("SELECT INTERVAL '3-1' YEAR TO MONTH AS c")
    with pytest.raises(Exception, match="UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION"):
        df.toArrow()


def test_to_arrow_struct_field_nullability(arrow_spark):
    table = arrow_spark.sql("SELECT named_struct('a',1,'b',CAST(NULL AS INT)) AS c").toArrow()
    assert str(table.schema.field(0).type) == "struct<a: int32 not null, b: int32>"


def test_to_arrow_describe_and_summary_decimal_38_2(arrow_spark):
    """`describe()` and `summary()` on `DECIMAL(38, 2)` convert cleanly via `toArrow()`."""
    df = arrow_spark.sql("SELECT CAST(v AS DECIMAL(38, 2)) AS v FROM VALUES (1.00), (2.00), (3.00) AS t(v)")
    describe_table = df.describe("v").toArrow()
    describe_map = dict(
        zip(describe_table.column("summary").to_pylist(), describe_table.column("v").to_pylist(), strict=True)
    )
    assert describe_map["count"] == "3"
    assert describe_map["mean"] == "2.000000"

    summary_table = df.summary("count", "mean", "min", "max").toArrow()
    summary_map = dict(
        zip(summary_table.column("summary").to_pylist(), summary_table.column("v").to_pylist(), strict=True)
    )
    assert summary_map == {
        "count": "3",
        "mean": "2.000000",
        "min": "1.00",
        "max": "3.00",
    }


@pytest.mark.spark(version=">=4.1", reason="Uses TIME")
@pytest.mark.parametrize(("precision", "micros"), [(0, 0), (3, 123000), (6, 123456)])
def test_time_collection_and_arrow_precision(arrow_spark, precision, micros):
    df = (
        arrow_spark.sql("SELECT id, v FROM VALUES (1, '12:34:56.123456'), (2, NULL) AS src(id, v)")
        .orderBy("id")
        .selectExpr(f"CAST(v AS TIME({precision})) AS t")
        .selectExpr("t", "array(t) AS items", "named_struct('t', t) AS s", "map('t', t) AS m")
    )
    expected = datetime.time(12, 34, 56, micros)
    assert df.schema["t"].dataType.precision == precision
    assert [(r.t, r.items, r.s.t, r.m) for r in df.collect()] == [
        (expected, [expected], expected, {"t": expected}),
        (None, [None], None, {"t": None}),
    ]
    table = df.toArrow()
    assert table.schema.field("t").type == pa.time64("ns")
    assert table.column("t").to_pylist() == [expected, None]


@pytest.mark.spark(version=">=4.1", reason="Uses geometry and geography")
@pytest.mark.parametrize(
    ("function", "tag", "srid"), [("st_geomfromwkb", "geometry", 0), ("st_geogfromwkb", "geography", 4326)]
)
def test_spatial_collection_and_arrow_layout(arrow_spark, function, tag, srid):
    wkb = bytes.fromhex("010100000000000000000010400000000000001440")
    df = (
        arrow_spark.createDataFrame([(1, wkb), (2, None)], "id INT, wkb BINARY")
        .orderBy("id")
        .selectExpr(f"{function}(wkb) AS v")
        .selectExpr("v", "array(v) AS points", "st_asbinary(v) AS raw")
    )
    value, missing = df.collect()
    assert value.v.getSrid() == srid
    assert value.v.getBytes() == value.raw == wkb
    assert value.points == [value.v]
    assert (missing.v, missing.points, missing.raw) == (None, [None], None)

    table = df.limit(1).toArrow()
    spatial_type = pa.struct(
        [
            pa.field("srid", pa.int32(), nullable=False),
            pa.field("wkb", pa.binary(), nullable=False, metadata={tag: "true", "srid": str(srid)}),
        ]
    )
    assert table.schema.field("v").type.equals(spatial_type, check_metadata=True)
    assert table.schema.field("points").type.value_type.equals(spatial_type, check_metadata=True)
    assert table.column("v").to_pylist() == [{"srid": srid, "wkb": wkb}]
    assert table.column("raw").to_pylist() == [wkb]


@pytest.mark.spark(version=">=4.1", skip_if_jvm=True, reason="Spark 4.3 emits nulls in the non-nullable WKB child")
def test_nullable_spatial_to_arrow(arrow_spark):
    wkb = bytes.fromhex("010100000000000000000010400000000000001440")
    table = (
        arrow_spark.createDataFrame([(1, wkb), (2, None)], "id INT, wkb BINARY")
        .orderBy("id")
        .selectExpr("st_geomfromwkb(wkb) AS v", "array(st_geogfromwkb(wkb)) AS points")
        .toArrow()
    )
    assert table.column("v").to_pylist() == [{"srid": 0, "wkb": wkb}, None]
    assert table.column("points").to_pylist() == [[{"srid": 4326, "wkb": wkb}], [None]]
