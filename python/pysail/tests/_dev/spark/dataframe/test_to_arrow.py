# SPDX-License-Identifier: Apache-2.0

"""Arrow conversion parity for `DataFrame.toArrow()`.

These assertions cannot live in a `.feature` file: `Then query schema` compares Spark's
`treeString`, which says nothing about the Arrow type a column is materialised as. The
Spark type and the Arrow type are two separate mappings, and they can drift apart
independently — a column can have the right `treeString` and the wrong Arrow type.

Every expected value here was measured against Spark JVM 4.2.0 with
`spark.sql.session.timeZone = UTC` and `spark.sql.timeType.enabled = true`.
"""

import contextlib
from decimal import Decimal

import pytest

from pysail.testing.spark.utils.common import is_jvm_spark

pytest.importorskip("pyarrow")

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


@pytest.mark.xfail(
    not is_jvm_spark(),
    reason="Sail loses the non-nullable flag on a struct field built by named_struct: "
    "Spark emits struct<a: int32 not null, b: int32>, Sail emits struct<a: int32, b: int32>. "
    "The root cause is upstream of the Arrow mapping — the literal itself is already typed "
    "nullable in Sail — so this is a field-nullability gap, not a conversion bug.",
    strict=True,
)
def test_to_arrow_struct_field_nullability(arrow_spark):
    table = arrow_spark.sql("SELECT named_struct('a',1,'b',CAST(NULL AS INT)) AS c").toArrow()
    assert str(table.schema.field(0).type) == "struct<a: int32 not null, b: int32>"


@pytest.mark.parametrize(
    ("query", "expected_type", "expected_value"),
    [
        pytest.param(
            "SELECT avg(v) AS c FROM VALUES (CAST(1.00 AS DECIMAL(35, 2))), (CAST(2.00 AS DECIMAL(35, 2))) AS t(v)",
            "decimal128(38, 6)",
            Decimal("1.500000"),
            id="avg_decimal_35_2",
        ),
        pytest.param(
            "SELECT mean(v) AS c FROM VALUES (CAST(1.00 AS DECIMAL(35, 2))), (CAST(2.00 AS DECIMAL(35, 2))) AS t(v)",
            "decimal128(38, 6)",
            Decimal("1.500000"),
            id="mean_decimal_35_2",
        ),
        pytest.param(
            "SELECT avg(v) AS c FROM VALUES (CAST(1.00 AS DECIMAL(38, 2))), (CAST(2.00 AS DECIMAL(38, 2))) AS t(v)",
            "decimal128(38, 6)",
            Decimal("1.500000"),
            id="avg_decimal_38_2",
        ),
        pytest.param(
            "SELECT mean(v) AS c FROM VALUES (CAST(1.00 AS DECIMAL(38, 2))), (CAST(2.00 AS DECIMAL(38, 2))) AS t(v)",
            "decimal128(38, 6)",
            Decimal("1.500000"),
            id="mean_decimal_38_2",
        ),
        pytest.param(
            "SELECT avg(v) AS c FROM VALUES (CAST(0.10 AS DECIMAL(38, 35))), (CAST(0.20 AS DECIMAL(38, 35))) AS t(v)",
            "decimal128(38, 38)",
            Decimal("0.15000000000000000000000000000000000000"),
            id="avg_decimal_38_35",
        ),
        pytest.param(
            "SELECT mean(v) AS c FROM VALUES (CAST(0.10 AS DECIMAL(38, 35))), (CAST(0.20 AS DECIMAL(38, 35))) AS t(v)",
            "decimal128(38, 38)",
            Decimal("0.15000000000000000000000000000000000000"),
            id="mean_decimal_38_35",
        ),
        pytest.param(
            "SELECT avg(v) AS c FROM VALUES (CAST(0.10 AS DECIMAL(38, 38))), (CAST(0.20 AS DECIMAL(38, 38))) AS t(v)",
            "decimal128(38, 38)",
            Decimal("0.15000000000000000000000000000000000000"),
            id="avg_decimal_38_38",
        ),
        pytest.param(
            "SELECT mean(v) AS c FROM VALUES (CAST(0.10 AS DECIMAL(38, 38))), (CAST(0.20 AS DECIMAL(38, 38))) AS t(v)",
            "decimal128(38, 38)",
            Decimal("0.15000000000000000000000000000000000000"),
            id="mean_decimal_38_38",
        ),
        pytest.param(
            "SELECT avg(DISTINCT v) AS c FROM VALUES "
            "(CAST(1.00 AS DECIMAL(38, 2))), (CAST(2.00 AS DECIMAL(38, 2))), "
            "(CAST(2.00 AS DECIMAL(38, 2))), (CAST(NULL AS DECIMAL(38, 2))) AS t(v)",
            "decimal128(38, 6)",
            Decimal("1.500000"),
            id="avg_distinct_decimal_38_2",
        ),
        pytest.param(
            "SELECT CASE "
            "WHEN (SELECT count(*) FROM VALUES (1), (2) AS c(x)) > 1 "
            "THEN (SELECT avg(v) FROM VALUES (CAST(1.00 AS DECIMAL(38, 2))), (CAST(3.00 AS DECIMAL(38, 2))) AS t1(v)) "
            "ELSE (SELECT avg(v) FROM VALUES (CAST(10.00 AS DECIMAL(38, 2))), (CAST(20.00 AS DECIMAL(38, 2))) AS t2(v)) "
            "END AS c",
            "decimal128(38, 6)",
            Decimal("2.000000"),
            id="case_when_scalar_subquery_avg_decimal_38_2",
        ),
    ],
)
def test_to_arrow_bounded_decimal_avg(arrow_spark, query, expected_type, expected_value):
    """High-precision decimal `avg()` stays within `DECIMAL(38, 38)` on `toArrow()`."""
    table = arrow_spark.sql(query).toArrow()
    assert str(table.schema.field(0).type) == expected_type
    assert table.column(0)[0].as_py() == expected_value


@pytest.mark.parametrize("precision", [28, 38], ids=["decimal_28_2", "decimal_38_2"])
def test_to_arrow_window_avg_over_sum_decimal(arrow_spark, precision):
    """TPC-DS Q47/Q53/Q57/Q63/Q89 pattern: `avg(sum(v)) OVER (...)` on high-precision decimals."""
    table = arrow_spark.sql(
        f"""
        SELECT
          k,
          avg(sum_v) OVER (PARTITION BY p) AS avg_sum
        FROM (
          SELECT p, k, sum(v) AS sum_v
          FROM VALUES
            ('p1', 'k1', CAST(1.00 AS DECIMAL({precision}, 2))),
            ('p1', 'k1', CAST(2.00 AS DECIMAL({precision}, 2))),
            ('p1', 'k2', CAST(5.00 AS DECIMAL({precision}, 2)))
            AS t(p, k, v)
          GROUP BY p, k
        ) s
        ORDER BY k
        """
    ).toArrow()
    assert str(table.schema.field("avg_sum").type) == "decimal128(38, 6)"
    assert table.column("avg_sum").to_pylist() == [Decimal("4.000000"), Decimal("4.000000")]


def test_to_arrow_describe_and_summary_decimal_38_2(arrow_spark):
    """`describe()` and `summary()` on `DECIMAL(38, 2)` convert cleanly via `toArrow()`."""
    df = arrow_spark.sql("SELECT CAST(v AS DECIMAL(38, 2)) AS v FROM VALUES (1.00), (2.00), (3.00) AS t(v)")
    describe_table = df.describe("v").toArrow()
    describe_map = dict(zip(describe_table.column("summary").to_pylist(), describe_table.column("v").to_pylist()))
    assert describe_map["count"] == "3"
    assert describe_map["mean"] == "2.000000"

    summary_table = df.summary("count", "mean", "min", "max").toArrow()
    summary_map = dict(zip(summary_table.column("summary").to_pylist(), summary_table.column("v").to_pylist()))
    assert summary_map == {
        "count": "3",
        "mean": "2.000000",
        "min": "1.00",
        "max": "3.00",
    }
