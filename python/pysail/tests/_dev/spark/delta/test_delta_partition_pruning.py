# SPDX-License-Identifier: Apache-2.0

import json
import re
import time
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest
from pyspark.sql.types import Row

from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.common import is_jvm_spark


def test_delta_pruning_with_equality(spark, tmp_path):
    """Test partition pruning with equality operators"""
    delta_path = tmp_path / "delta_table"
    delta_table_path = f"{delta_path}"

    partition_data = [
        Row(id=1, event="A", year=2023, month=1, score=0.8),
        Row(id=2, event="B", year=2023, month=1, score=0.9),
        Row(id=3, event="A", year=2023, month=2, score=0.7),
        Row(id=4, event="B", year=2023, month=2, score=0.6),
        Row(id=5, event="C", year=2024, month=1, score=0.85),
        Row(id=6, event="D", year=2024, month=1, score=0.95),
        Row(id=7, event="C", year=2024, month=2, score=0.75),
        Row(id=8, event="D", year=2024, month=2, score=0.65),
    ]
    df = spark.createDataFrame(partition_data)

    df.write.format("delta").mode("overwrite").partitionBy("year", "month").save(str(delta_path))

    filtered_df = spark.read.format("delta").load(delta_table_path).filter("year = 2023")
    result_count = filtered_df.count()
    assert result_count == 4, f"Expected 4 rows for year=2023, got {result_count}"

    filtered_df = spark.read.format("delta").load(delta_table_path).filter("year = 2023 AND month = 1")
    result_count = filtered_df.count()
    assert result_count == 2, f"Expected 2 rows for year=2023 AND month=1, got {result_count}"

    filtered_df = spark.read.format("delta").load(delta_table_path).filter("year != 2023")
    result_count = filtered_df.count()
    assert result_count == 4, f"Expected 4 rows for year!=2023, got {result_count}"


def test_delta_pruning_with_comparison(spark, tmp_path):
    """Test partition pruning with comparison operators (>, >=, <, <=)"""
    delta_path = tmp_path / "delta_table"
    delta_table_path = f"{delta_path}"

    partition_data = []
    for year in [2020, 2021, 2022, 2023, 2024]:
        for month in [1, 6, 12]:
            for i in range(2):
                partition_data.append(
                    Row(id=len(partition_data), value=f"data_{year}_{month}_{i}", year=year, month=month)
                )

    df = spark.createDataFrame(partition_data)
    df.write.format("delta").mode("overwrite").partitionBy("year", "month").save(str(delta_path))

    # Test greater than
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("year > 2022")
    result_count = filtered_df.count()
    assert result_count == 12, f"Expected 12 rows for year>2022, got {result_count}"

    # Test greater than or equal
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("year >= 2023")
    result_count = filtered_df.count()
    assert result_count == 12, f"Expected 12 rows for year>=2023, got {result_count}"

    # Test less than
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("year < 2022")
    result_count = filtered_df.count()
    assert result_count == 12, f"Expected 12 rows for year<2022, got {result_count}"

    # Test less than or equal
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("year <= 2021")
    result_count = filtered_df.count()
    assert result_count == 12, f"Expected 12 rows for year<=2021, got {result_count}"

    filtered_df = spark.read.format("delta").load(delta_table_path).filter("year >= 2022 AND month >= 6")
    result_count = filtered_df.count()
    assert result_count == 12, f"Expected 12 rows for year>=2022 AND month>=6, got {result_count}"


def test_delta_pruning_with_in_operator(spark, tmp_path):
    """Test partition pruning with IN operator"""
    delta_path = tmp_path / "delta_table"
    delta_table_path = f"{delta_path}"

    partition_data = [
        Row(id=1, event="A", category="cat1", priority=1, value="data1"),
        Row(id=2, event="B", category="cat1", priority=2, value="data2"),
        Row(id=3, event="C", category="cat2", priority=1, value="data3"),
        Row(id=4, event="A", category="cat2", priority=3, value="data4"),
        Row(id=5, event="B", category="cat3", priority=2, value="data5"),
        Row(id=6, event="D", category="cat3", priority=1, value="data6"),
    ]
    df = spark.createDataFrame(partition_data)
    df.write.format("delta").mode("overwrite").partitionBy("event", "category").save(str(delta_path))

    # Test IN with string values
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("event IN ('A', 'B')")
    result_count = filtered_df.count()
    assert result_count == 4, f"Expected 4 rows for event IN ('A', 'B'), got {result_count}"

    # Test IN with single value (should behave like equality)
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("category IN ('cat1')")
    result_count = filtered_df.count()
    assert result_count == 2, f"Expected 2 rows for category IN ('cat1'), got {result_count}"

    # Test NOT IN
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("event NOT IN ('A')")
    result_count = filtered_df.count()
    assert result_count == 4, f"Expected 4 rows for event NOT IN ('A'), got {result_count}"


def test_delta_pruning_with_between_operator(spark, tmp_path):
    """Test partition pruning with BETWEEN operator"""
    delta_path = tmp_path / "delta_table"
    delta_table_path = f"{delta_path}"

    partition_data = []
    for year in range(2020, 2025):
        for month in range(1, 13):
            partition_data.append(Row(id=len(partition_data), year=year, month=month, value=f"data_{year}_{month:02d}"))

    df = spark.createDataFrame(partition_data)
    df.write.format("delta").mode("overwrite").partitionBy("year", "month").save(str(delta_path))

    # Test BETWEEN on year
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("year BETWEEN 2022 AND 2023")
    result_count = filtered_df.count()
    assert result_count == 24, f"Expected 24 rows for year BETWEEN 2022 AND 2023, got {result_count}"

    # Test BETWEEN on month
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("month BETWEEN 6 AND 8")
    result_count = filtered_df.count()
    assert result_count == 15, f"Expected 15 rows for month BETWEEN 6 AND 8, got {result_count}"

    # Test NOT BETWEEN
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("year NOT BETWEEN 2021 AND 2022")
    result_count = filtered_df.count()
    assert result_count == 36, f"Expected 36 rows for year NOT BETWEEN 2021 AND 2022, got {result_count}"


def test_delta_pruning_with_null_handling(spark, tmp_path):
    """Test partition pruning with NULL values and IS NULL/IS NOT NULL"""
    delta_path = tmp_path / "delta_table"
    delta_table_path = f"{delta_path}"

    partition_data = [
        Row(id=1, region="US", category="A", value="data1"),
        Row(id=2, region="EU", category="A", value="data2"),
        Row(id=3, region=None, category="B", value="data3"),
        Row(id=4, region="US", category=None, value="data4"),
        Row(id=5, region=None, category=None, value="data5"),
        Row(id=6, region="ASIA", category="C", value="data6"),
    ]
    df = spark.createDataFrame(partition_data)
    df.write.format("delta").mode("overwrite").partitionBy("region", "category").save(str(delta_path))

    # Test IS NULL on single column
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("region IS NULL")
    result_count = filtered_df.count()
    assert result_count == 2, f"Expected 2 rows for region IS NULL, got {result_count}"

    # Test IS NOT NULL
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("region IS NOT NULL")
    result_count = filtered_df.count()
    assert result_count == 4, f"Expected 4 rows for region IS NOT NULL, got {result_count}"

    # Test combination of NULL and equality
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("region IS NOT NULL AND category = 'A'")
    result_count = filtered_df.count()
    assert result_count == 2, f"Expected 2 rows for region IS NOT NULL AND category = 'A', got {result_count}"


def test_delta_pruning_with_null_string_partition_round_trips_as_null(spark, tmp_path):
    """NULL string partitions must not round-trip as __HIVE_DEFAULT_PARTITION__."""
    delta_path = tmp_path / "delta_null_string_partition"
    delta_table_path = f"{delta_path}"

    partition_data = [
        Row(id=1, region="us", payload="a"),
        Row(id=2, region=None, payload="b"),
        Row(id=3, region="eu", payload="c"),
        Row(id=4, region=None, payload="d"),
        Row(id=5, region="__HIVE_DEFAULT_PARTITION__", payload="e"),
    ]
    df = spark.createDataFrame(partition_data)
    df.write.format("delta").mode("overwrite").partitionBy("region").save(str(delta_path))

    result = spark.read.format("delta").load(delta_table_path).orderBy("id").collect()
    assert [row.asDict() for row in result] == [
        {"id": 1, "region": "us", "payload": "a"},
        {"id": 2, "region": None, "payload": "b"},
        {"id": 3, "region": "eu", "payload": "c"},
        {"id": 4, "region": None, "payload": "d"},
        {"id": 5, "region": "__HIVE_DEFAULT_PARTITION__", "payload": "e"},
    ]

    filtered_df = spark.read.format("delta").load(delta_table_path).filter("region IS NULL")
    assert filtered_df.orderBy("id").collect() == [
        Row(id=2, region=None, payload="b"),
        Row(id=4, region=None, payload="d"),
    ]

    assert (
        spark.read.format("delta").load(delta_table_path).filter("region = '__HIVE_DEFAULT_PARTITION__'").collect()
    ) == [Row(id=5, region="__HIVE_DEFAULT_PARTITION__", payload="e")]


def test_delta_pruning_with_complex_expressions(spark, tmp_path):
    """Test partition pruning with complex boolean expressions"""
    delta_path = tmp_path / "delta_table"
    delta_table_path = f"{delta_path}"

    partition_data = []
    for year in [2022, 2023, 2024]:
        for quarter in [1, 2, 3, 4]:
            for region in ["US", "EU", "ASIA"]:
                for i in range(2):
                    partition_data.append(
                        Row(
                            id=len(partition_data),
                            year=year,
                            quarter=quarter,
                            region=region,
                            value=f"data_{year}_{quarter}_{region}_{i}",
                        )
                    )

    df = spark.createDataFrame(partition_data)
    df.write.format("delta").mode("overwrite").partitionBy("year", "quarter", "region").save(str(delta_path))

    # Test OR conditions
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("year = 2022 OR year = 2024")
    result_count = filtered_df.count()
    assert result_count == 48, f"Expected 48 rows for year = 2022 OR year = 2024, got {result_count}"

    # Test AND conditions across multiple partition columns
    filtered_df = (
        spark.read.format("delta")
        .load(delta_table_path)
        .filter("year >= 2023 AND quarter IN (1, 4) AND region != 'ASIA'")
    )
    result_count = filtered_df.count()
    assert result_count == 16, f"Expected 16 rows for complex AND condition, got {result_count}"

    # Test mixed AND/OR with parentheses
    filtered_df = (
        spark.read.format("delta")
        .load(delta_table_path)
        .filter("(year = 2022 AND quarter = 1) OR (year = 2024 AND quarter = 4)")
    )
    result_count = filtered_df.count()
    assert result_count == 12, f"Expected 12 rows for mixed AND/OR condition, got {result_count}"

    # Test NOT with complex expression
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("NOT (year = 2023 AND region = 'US')")
    result_count = filtered_df.count()
    assert result_count == 64, f"Expected 64 rows for NOT condition, got {result_count}"


def test_delta_pruning_with_string_partitions(spark, tmp_path):
    """Test partition pruning with string partition values"""
    delta_path = tmp_path / "delta_table"
    delta_table_path = f"{delta_path}"

    partition_data = [
        Row(id=1, department="engineering", team="backend", name="Alice"),
        Row(id=2, department="engineering", team="frontend", name="Bob"),
        Row(id=3, department="engineering", team="ml", name="Charlie"),
        Row(id=4, department="marketing", team="growth", name="Diana"),
        Row(id=5, department="marketing", team="content", name="Eve"),
        Row(id=6, department="sales", team="enterprise", name="Frank"),
        Row(id=7, department="sales", team="smb", name="Grace"),
    ]
    df = spark.createDataFrame(partition_data)
    df.write.format("delta").mode("overwrite").partitionBy("department", "team").save(str(delta_path))

    # Test string equality
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("department = 'engineering'")
    result_count = filtered_df.count()
    assert result_count == 3, f"Expected 3 rows for department = 'engineering', got {result_count}"

    # Test string IN operator
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("team IN ('backend', 'frontend', 'growth')")
    result_count = filtered_df.count()
    assert result_count == 3, f"Expected 3 rows for team IN list, got {result_count}"

    # Test string comparison (lexicographic order)
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("department > 'engineering'")
    result_count = filtered_df.count()
    assert result_count == 4, f"Expected 4 rows for department > 'engineering', got {result_count}"


def test_delta_pruning_with_edge_cases(spark, tmp_path):
    """Test partition pruning edge cases and boundary conditions"""
    delta_path = tmp_path / "delta_table"
    delta_table_path = f"{delta_path}"

    # Create data with edge case values
    partition_data = [
        Row(id=1, num_partition=0, str_partition="", value="data1"),
        Row(id=2, num_partition=-1, str_partition="a", value="data2"),
        Row(id=3, num_partition=1, str_partition="z", value="data3"),
        Row(id=4, num_partition=999999, str_partition="UPPERCASE", value="data4"),
        Row(id=5, num_partition=-999999, str_partition="lowercase", value="data5"),
    ]
    df = spark.createDataFrame(partition_data)
    df.write.format("delta").mode("overwrite").partitionBy("num_partition", "str_partition").save(str(delta_path))

    # Test zero value
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("num_partition = 0")
    result_count = filtered_df.count()
    assert result_count == 1, f"Expected 1 row for num_partition = 0, got {result_count}"

    # Test negative values
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("num_partition < 0")
    result_count = filtered_df.count()
    assert result_count == 2, f"Expected 2 rows for num_partition < 0, got {result_count}"

    # Test large values
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("num_partition > 1000")
    result_count = filtered_df.count()
    assert result_count == 1, f"Expected 1 row for num_partition > 1000, got {result_count}"


def test_delta_pruning_with_no_matching_partitions(spark, tmp_path):
    """Test partition pruning when no partitions match the filter"""
    delta_path = tmp_path / "delta_table"
    delta_table_path = f"{delta_path}"

    # Create simple partitioned data
    partition_data = [
        Row(id=1, year=2023, month=1, value="data1"),
        Row(id=2, year=2023, month=2, value="data2"),
        Row(id=3, year=2024, month=1, value="data3"),
    ]
    df = spark.createDataFrame(partition_data)
    df.write.format("delta").mode("overwrite").partitionBy("year", "month").save(str(delta_path))

    # Test filter that matches no partitions
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("year = 2025")
    result_count = filtered_df.count()
    assert result_count == 0, f"Expected 0 rows for year = 2025, got {result_count}"

    # Test filter with impossible condition
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("year = 2023 AND year = 2024")
    result_count = filtered_df.count()
    assert result_count == 0, f"Expected 0 rows for impossible condition, got {result_count}"


def test_delta_pruning_with_mixed_types(spark, tmp_path):
    """Test partition pruning with different data types"""
    delta_path = tmp_path / "delta_table"
    delta_table_path = f"{delta_path}"

    # Create data with different partition column types
    partition_data = [
        Row(id=1, int_col=100, str_col="alpha", bool_col=True, value="data1"),
        Row(id=2, int_col=200, str_col="beta", bool_col=False, value="data2"),
        Row(id=3, int_col=300, str_col="gamma", bool_col=True, value="data3"),
        Row(id=4, int_col=400, str_col="delta", bool_col=False, value="data4"),
    ]
    df = spark.createDataFrame(partition_data)
    df.write.format("delta").mode("overwrite").partitionBy("int_col", "str_col", "bool_col").save(str(delta_path))

    # Test integer partition filtering
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("int_col >= 200")
    result_count = filtered_df.count()
    assert result_count == 3, f"Expected 3 rows for int_col >= 200, got {result_count}"

    # Test boolean partition filtering
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("bool_col = true")
    result_count = filtered_df.count()
    assert result_count == 2, f"Expected 2 rows for bool_col = true, got {result_count}"

    # Test mixed type conditions
    filtered_df = spark.read.format("delta").load(delta_table_path).filter("int_col IN (100, 300) AND bool_col = true")
    result_count = filtered_df.count()
    assert result_count == 2, f"Expected 2 rows for mixed type condition, got {result_count}"


def test_delta_pruning_correctness(spark, tmp_path):
    """Test partition pruning correctness"""
    delta_path = tmp_path / "delta_table"
    delta_table_path = f"{delta_path}"

    partition_data = []
    for year in range(2020, 2025):  # 5 years
        for month in range(1, 13):  # 12 months each
            for day in [1, 15]:  # 2 days per month
                for i in range(10):  # 10 records per day
                    partition_data.append(
                        Row(
                            id=len(partition_data),
                            year=year,
                            month=month,
                            day=day,
                            data=f"record_{year}_{month:02d}_{day:02d}_{i}",
                            value=i * year,
                        )
                    )

    df = spark.createDataFrame(partition_data)
    df.write.format("delta").mode("overwrite").partitionBy("year", "month", "day").save(str(delta_path))

    filtered_df = spark.read.format("delta").load(delta_table_path).filter("year = 2023")
    result_count = filtered_df.count()
    expected_count = 12 * 2 * 10  # 12 months * 2 days * 10 records
    assert result_count == expected_count, f"Expected {expected_count} rows for year=2023, got {result_count}"

    filtered_df = spark.read.format("delta").load(delta_table_path).filter("year = 2022 AND month = 6")
    result_count = filtered_df.count()
    expected_count = 2 * 10  # 2 days * 10 records
    assert result_count == expected_count, (
        f"Expected {expected_count} rows for year=2022 AND month=6, got {result_count}"
    )

    filtered_df = spark.read.format("delta").load(delta_table_path).filter("year = 2021 AND month = 3 AND day = 15")
    result_count = filtered_df.count()
    assert result_count == 10, f"Expected 10 rows for specific date, got {result_count}"

    filtered_df = spark.read.format("delta").load(delta_table_path).filter("year >= 2023 AND month <= 3")
    result_count = filtered_df.count()
    expected_count = 2 * 3 * 2 * 10  # 2 years * 3 months * 2 days * 10 records
    assert result_count == expected_count, f"Expected {expected_count} rows for range filter, got {result_count}"

    filtered_df = spark.read.format("delta").load(delta_table_path).filter("year IN (2020, 2024) AND month IN (1, 12)")
    result_count = filtered_df.count()
    expected_count = 2 * 2 * 2 * 10  # 2 years * 2 months * 2 days * 10 records
    assert result_count == expected_count, f"Expected {expected_count} rows for IN filter, got {result_count}"

    filtered_df = (
        spark.read.format("delta")
        .load(delta_table_path)
        .filter("(year = 2020 AND month = 1) OR (year = 2024 AND month = 12)")
    )
    result_count = filtered_df.count()
    expected_count = 2 * 2 * 10  # 2 conditions * 2 days * 10 records
    assert result_count == expected_count, f"Expected {expected_count} rows for OR condition, got {result_count}"


def test_delta_pruning_with_non_partition_columns(spark, tmp_path):
    """Test that partition pruning works correctly when combined with non-partition column filters"""
    delta_path = tmp_path / "delta_table"
    delta_table_path = f"{delta_path}"

    partition_data = []
    for year in [2023, 2024]:
        for category in ["A", "B", "C"]:
            for i in range(20):
                partition_data.append(
                    Row(
                        id=len(partition_data),
                        year=year,
                        category=category,
                        score=i % 10,  # Non-partition column
                        status="active" if i % 2 == 0 else "inactive",  # Non-partition column
                        data=f"record_{year}_{category}_{i}",
                    )
                )

    df = spark.createDataFrame(partition_data)
    df.write.format("delta").mode("overwrite").partitionBy("year", "category").save(str(delta_path))

    filtered_df = spark.read.format("delta").load(delta_table_path).filter("year = 2023 AND score >= 5")
    result_count = filtered_df.count()
    expected_count = 3 * 10  # 3 categories * 10 records with score >= 5
    assert result_count == expected_count, f"Expected {expected_count} rows, got {result_count}"

    filtered_df = (
        spark.read.format("delta")
        .load(delta_table_path)
        .filter("category IN ('A', 'B') AND status = 'active' AND year = 2024")
    )
    result_count = filtered_df.count()
    expected_count = 2 * 10  # 2 categories * 10 active records each
    assert result_count == expected_count, f"Expected {expected_count} rows, got {result_count}"

    filtered_df = spark.read.format("delta").load(delta_table_path).filter("score = 7")
    result_count = filtered_df.count()
    expected_count = 2 * 3 * 2  # 2 years * 3 categories * 2 records with score = 7
    assert result_count == expected_count, f"Expected {expected_count} rows, got {result_count}"


@pytest.fixture(scope="module")
def setup_partitioned_table(spark, tmp_path_factory):
    """Fixture to create a partitioned table for parametrized tests"""
    delta_path = tmp_path_factory.mktemp("partitioned_table")

    partition_data = []
    for year in [2022, 2023]:
        for month in range(1, 13):  # 12 months
            for category in ["A", "B"]:
                # 10 records per partition
                for i in range(10):
                    partition_data.append(
                        Row(
                            id=len(partition_data),
                            year=year,
                            month=month,
                            category=category,
                            value=f"data_{year}_{month}_{category}_{i}",
                            score=i % 5,  # scores 0-4
                        )
                    )

    df = spark.createDataFrame(partition_data)
    df.write.format("delta").partitionBy("year", "month").mode("overwrite").save(str(delta_path))

    return f"{delta_path}"


@pytest.mark.parametrize(
    ("filter_str", "expected_count"),
    [
        ("year = 2023", 12 * 2 * 10),  # 1 year * 12 months * 2 categories * 10 records
        ("year = 2022 AND month = 6", 2 * 10),  # 1 year * 1 month * 2 categories * 10 records
        ("year >= 2023 AND month <= 3", 1 * 3 * 2 * 10),  # 1 year * 3 months * 2 categories * 10 records
        (
            "year IN (2022, 2023) AND month IN (1, 12)",
            2 * 2 * 2 * 10,
        ),  # 2 years * 2 months * 2 categories * 10 records
        (
            "year BETWEEN 2022 AND 2023 AND month BETWEEN 6 AND 8",
            2 * 3 * 2 * 10,
        ),  # 2 years * 3 months * 2 categories * 10 records
        ("year != 2022", 1 * 12 * 2 * 10),  # 1 year * 12 months * 2 categories * 10 records
        ("month > 10", 2 * 2 * 2 * 10),  # 2 years * 2 months (11,12) * 2 categories * 10 records
        ("month < 3", 2 * 2 * 2 * 10),  # 2 years * 2 months (1,2) * 2 categories * 10 records
    ],
)
def test_delta_pruning_parametrized_scenarios(spark, setup_partitioned_table, filter_str, expected_count):
    """Parametrized test for partition pruning scenarios"""
    delta_table_path = setup_partitioned_table

    filtered_df = spark.read.format("delta").load(delta_table_path).filter(filter_str)
    actual_count = filtered_df.count()

    assert actual_count == expected_count, (
        f"Filter '{filter_str}': expected {expected_count} records, got {actual_count}"
    )


@pytest.mark.parametrize(
    ("filter_condition", "expected_count", "description"),
    [
        ("year = 2025", 2, "Single year filter"),
        ("year = 2026", 2, "Different year filter"),
        ("year >= 2026", 2, "Greater than or equal filter"),
        ("year < 2026", 2, "Less than filter"),
        ("year != 2025", 2, "Not equal filter"),
        ("year IN (2025)", 2, "IN clause with single value"),
        ("year IN (2025, 2026)", 4, "IN clause with multiple values"),
    ],
)
def test_delta_pruning_basic_scenarios(spark, tmp_path, filter_condition, expected_count, description):
    """Parametrized test for various partition filtering scenarios"""
    delta_path = tmp_path / "delta_partition_filter_test"

    partition_data = [
        Row(id=1, event="A", year=2025, score=0.8),
        Row(id=2, event="B", year=2025, score=0.9),
        Row(id=3, event="A", year=2026, score=0.7),
        Row(id=4, event="B", year=2026, score=0.6),
    ]
    df = spark.createDataFrame(partition_data)

    df.write.format("delta").mode("overwrite").partitionBy("year").save(str(delta_path))

    filtered_df = spark.read.format("delta").load(f"{delta_path}").filter(filter_condition)
    actual_count = filtered_df.count()

    assert actual_count == expected_count, f"{description}: expected {expected_count} records, got {actual_count}"


def _rewrite_latest_add_partition_values(delta_path, col_name: str, transform) -> int:
    commit_file = sorted((delta_path / "_delta_log").glob("*.json"))[-1]
    updated = []
    rewritten = 0
    for line in commit_file.read_text(encoding="utf-8").splitlines():
        obj = json.loads(line)
        if "add" in obj:
            obj["add"]["partitionValues"][col_name] = transform(obj["add"]["partitionValues"][col_name])
            rewritten += 1
        updated.append(json.dumps(obj))
    commit_file.write_text("\n".join(updated) + "\n", encoding="utf-8")
    return rewritten


@pytest.mark.spark(skip_if_jvm=True, reason="Wide proleptic Gregorian years beyond +-9999 in Sail")
@pytest.mark.parametrize("session_timezone", ["America/Los_Angeles"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_delta_wide_year_partition_pruning(spark, tmp_path):
    """Wide-year DATE and TIMESTAMP partitions prune down to the single matching Parquet file."""
    delta_path = tmp_path / "delta_wide_year_part"
    table_name = "delta_wide_year_part_pruning"
    spark.sql(
        f"CREATE TABLE {table_name} (id INT, p_d DATE, p_ts TIMESTAMP) USING delta "
        f"PARTITIONED BY (p_d, p_ts) LOCATION '{delta_path}'"
    )
    try:
        spark.sql(
            f"""
            INSERT INTO {table_name} VALUES
                (1, DATE '0000-01-01', TIMESTAMP '0000-01-01 00:00:00'),
                (2, DATE '-0001-06-15', TIMESTAMP '-0001-06-15 12:00:00'),
                (3, DATE '+200000-07-04', TIMESTAMP '+200000-07-04 15:30:00'),
                (4, DATE '+400000-12-31', TIMESTAMP '+200000-12-31 23:59:59')
            """  # noqa: S608
        )
        q = spark.sql(
            f"SELECT id FROM {table_name} WHERE p_ts = TIMESTAMP '+200000-07-04 15:30:00' ORDER BY id"  # noqa: S608
        )
        assert [r.id for r in q.collect()] == [3]
        if not is_jvm_spark():
            plan = q._explain_string()  # noqa: SLF001
            assert len(re.findall(r"[^\s\[\],]+\.parquet", plan)) == 1
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_delta_legacy_zoneless_timestamp_partitions(spark, tmp_path):
    """Legacy Delta zoneless TIMESTAMP partition values (UTC_TIMESTAMP_PARTITION_VALUES=false)
    are interpreted in the active session timezone on SELECT, WHERE pruning, and metadata aggs."""
    delta_path = tmp_path / "delta_legacy_zoneless_ts_part"
    table_name = "delta_legacy_zoneless_ts_part"
    old_tz = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
    spark.sql(
        f"CREATE TABLE {table_name} (id INT, p_ts TIMESTAMP) USING delta PARTITIONED BY (p_ts) LOCATION '{delta_path}'"
    )
    try:
        spark.sql(
            f"INSERT INTO {table_name} VALUES "  # noqa: S608
            "(1, TIMESTAMP '2024-03-10 01:30:00'), "
            "(2, TIMESTAMP '2024-03-10 03:30:00')"
        )

        def _to_zoneless(old_val: str) -> str:
            if "09:30:00" in old_val:
                return "2024-03-10 01:30:00"
            if "10:30:00" in old_val:
                return "2024-03-10 03:30:00"
            pytest.fail(f"Unexpected Delta partitionValue: {old_val}")

        assert _rewrite_latest_add_partition_values(delta_path, "p_ts", _to_zoneless) == 2

        # Under America/Los_Angeles: 2024-03-10 01:30:00 PST = 1710063000, 03:30:00 PDT = 1710066600.
        all_la = spark.sql(
            f"SELECT id, unix_seconds(p_ts) AS ep, CAST(p_ts AS STRING) AS s FROM {table_name} ORDER BY id"  # noqa: S608
        ).collect()
        assert [(r.id, r.ep, r.s) for r in all_la] == [
            (1, 1_710_063_000, "2024-03-10 01:30:00"),
            (2, 1_710_066_600, "2024-03-10 03:30:00"),
        ]
        filt_la = spark.sql(
            f"SELECT id, unix_seconds(p_ts) AS ep, CAST(p_ts AS STRING) AS s FROM {table_name} "  # noqa: S608
            "WHERE p_ts = TIMESTAMP '2024-03-10 01:30:00'"
        ).collect()
        assert [(r.id, r.ep, r.s) for r in filt_la] == [(1, 1_710_063_000, "2024-03-10 01:30:00")]
        agg_la = spark.sql(
            f"SELECT count(*) AS c, unix_seconds(min(p_ts)) AS mn, unix_seconds(max(p_ts)) AS mx FROM {table_name}"  # noqa: S608
        ).first()
        assert (agg_la.c, agg_la.mn, agg_la.mx) == (2, 1_710_063_000, 1_710_066_600)

        # Under Asia/Tokyo: 2024-03-10 01:30:00 JST = 1710001800.
        spark.conf.set("spark.sql.session.timeZone", "Asia/Tokyo")
        filt_tokyo = spark.sql(
            f"SELECT id, unix_seconds(p_ts) AS ep, CAST(p_ts AS STRING) AS s FROM {table_name} "  # noqa: S608
            "WHERE p_ts = TIMESTAMP '2024-03-10 01:30:00'"
        ).collect()
        assert [(r.id, r.ep, r.s) for r in filt_tokyo] == [(1, 1_710_001_800, "2024-03-10 01:30:00")]
    finally:
        spark.conf.set("spark.sql.session.timeZone", old_tz)
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_delta_snapshot_cache_rebinds_legacy_zoneless_partitions_across_concurrent_timezones(spark, tmp_path):
    """DeltaSnapshotCache reuses cached log segments when has_ltz_partition_column() == false and
    cleanly re-materializes files_batch via .with_session_tz(query_tz) across America/Los_Angeles,
    Europe/Dublin, and Asia/Tokyo on legacy zoneless TIMESTAMP partitions and zoneless JSON stats."""
    part_path = tmp_path / "delta_cache_rebind_part"
    non_part_path = tmp_path / "delta_cache_rebind_non_part"
    part_tbl = "delta_cache_rebind_part"
    non_part_tbl = "delta_cache_rebind_non_part"
    old_tz = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sql(
        f"CREATE TABLE {part_tbl} (id INT, p_ts TIMESTAMP) USING delta PARTITIONED BY (p_ts) LOCATION '{part_path}'"
    )
    spark.sql(f"CREATE TABLE {non_part_tbl} (id INT, ts TIMESTAMP) USING delta LOCATION '{non_part_path}'")
    try:
        # 1. Legacy zoneless summer partition value `2024-07-15 12:00:00`:
        #    America/Los_Angeles (PDT, UTC-7) -> 1721070000
        #    Europe/Dublin       (IST, UTC+1) -> 1721041200
        #    Asia/Tokyo          (JST, UTC+9) -> 1721012400
        spark.sql(f"INSERT INTO {part_tbl} VALUES (1, TIMESTAMP '2024-07-15 12:00:00')")  # noqa: S608
        assert _rewrite_latest_add_partition_values(part_path, "p_ts", lambda _: "2024-07-15 12:00:00") == 1

        # 2. Non-LTZ-partitioned table with canonical ISO `...Z` stats (`has_ltz_partition_column() == false`)
        #    reuses cached snapshot across all timezones while preserving exact UTC instant 1721044800.
        spark.sql(f"INSERT INTO {non_part_tbl} VALUES (1, TIMESTAMP '2024-07-15 12:00:00')")  # noqa: S608

        expected_by_tz = [
            ("America/Los_Angeles", 1_721_070_000, "2024-07-15 05:00:00"),
            ("Europe/Dublin", 1_721_041_200, "2024-07-15 13:00:00"),
            ("Asia/Tokyo", 1_721_012_400, "2024-07-15 21:00:00"),
            ("America/Los_Angeles", 1_721_070_000, "2024-07-15 05:00:00"),
        ]
        for tz, expected_part_epoch, expected_non_part_str in expected_by_tz:
            spark.conf.set("spark.sql.session.timeZone", tz)
            part_rows = spark.sql(
                f"SELECT id, unix_seconds(p_ts) AS ep, CAST(p_ts AS STRING) AS s FROM {part_tbl} "  # noqa: S608
                "WHERE p_ts = TIMESTAMP '2024-07-15 12:00:00'"
            ).collect()
            assert [(r.id, r.ep, r.s) for r in part_rows] == [(1, expected_part_epoch, "2024-07-15 12:00:00")]

            part_grp = spark.sql(
                f"SELECT unix_seconds(p_ts) AS ep, count(*) AS cnt FROM {part_tbl} GROUP BY p_ts"  # noqa: S608
            ).collect()
            assert [(r.ep, r.cnt) for r in part_grp] == [(expected_part_epoch, 1)]

            non_part_rows = spark.sql(
                f"SELECT id, unix_seconds(ts) AS ep, CAST(ts AS STRING) AS s FROM {non_part_tbl} "  # noqa: S608
                f"WHERE ts = TIMESTAMP '{expected_non_part_str}'"
            ).collect()
            assert [(r.id, r.ep, r.s) for r in non_part_rows] == [(1, 1_721_044_800, expected_non_part_str)]
    finally:
        spark.conf.set("spark.sql.session.timeZone", old_tz)
        spark.sql(f"DROP TABLE IF EXISTS {part_tbl}")
        spark.sql(f"DROP TABLE IF EXISTS {non_part_tbl}")


def test_delta_timestamp_as_of_respects_session_timezone(spark, tmp_path):
    """Delta DataFrame timestampAsOf resolves unqualified wall-clock strings in the active session timezone."""
    delta_dir = tmp_path / "tt_tz_delta"
    old_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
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

        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        rows_la_v0 = (
            spark.read.format("delta").option("timestampAsOf", between_la).load(str(delta_dir)).orderBy("id").collect()
        )
        assert [r.id for r in rows_la_v0] == [1]
        rows_la_v1 = (
            spark.read.format("delta").option("timestampAsOf", after_la).load(str(delta_dir)).orderBy("id").collect()
        )
        assert [r.id for r in rows_la_v1] == [1, 2]

        spark.conf.set("spark.sql.session.timeZone", "Asia/Tokyo")
        rows_tokyo_v0 = (
            spark.read.format("delta")
            .option("timestampAsOf", between_tokyo)
            .load(str(delta_dir))
            .orderBy("id")
            .collect()
        )
        assert [r.id for r in rows_tokyo_v0] == [1]
        with pytest.raises(Exception, match=r"(?i)(No version.*at or before|before the earliest)"):
            spark.read.format("delta").option("timestampAsOf", before_tokyo).load(str(delta_dir)).collect()
    finally:
        spark.conf.set("spark.sql.session.timeZone", old_tz)


@pytest.mark.spark(skip_if_jvm=True, reason="Sail local-cluster worker session timezone propagation test")
def test_cluster_delta_legacy_zoneless_timestamp_partitions(tmp_path):
    """Delta legacy zoneless TIMESTAMP partition values resolve in session TZ in local-cluster."""
    delta_path = tmp_path / "cluster_delta_legacy_zoneless"
    table_name = "cluster_delta_legacy_zoneless"
    with (
        spark_connect_server(envs={"SAIL_MODE": "local-cluster"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        spark.sql("SET TIME ZONE 'America/Los_Angeles'").collect()
        spark.sql(
            f"CREATE TABLE {table_name} (id INT, p_ts TIMESTAMP) USING delta "
            f"PARTITIONED BY (p_ts) LOCATION '{delta_path}'"
        )
        try:
            spark.sql(
                f"INSERT INTO {table_name} VALUES (1, TIMESTAMP '2024-03-10 01:30:00')"  # noqa: S608
            )
            assert _rewrite_latest_add_partition_values(delta_path, "p_ts", lambda _: "2024-03-10 01:30:00") == 1

            r_la = spark.sql(
                f"SELECT id, unix_seconds(p_ts) AS ep, CAST(p_ts AS STRING) AS s FROM {table_name} "  # noqa: S608
                "WHERE p_ts = TIMESTAMP '2024-03-10 01:30:00'"
            ).collect()
            assert [(r.id, r.ep, r.s) for r in r_la] == [(1, 1_710_063_000, "2024-03-10 01:30:00")]

            spark.sql("SET TIME ZONE 'Asia/Tokyo'").collect()
            r_tokyo = spark.sql(
                f"SELECT id, unix_seconds(p_ts) AS ep, CAST(p_ts AS STRING) AS s FROM {table_name} "  # noqa: S608
                "WHERE p_ts = TIMESTAMP '2024-03-10 01:30:00'"
            ).collect()
            assert [(r.id, r.ep, r.s) for r in r_tokyo] == [(1, 1_710_001_800, "2024-03-10 01:30:00")]
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("session_timezone", ["America/Los_Angeles"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_delta_dynamic_overwrite_nested_stats_and_dotted_replace_in_session_tz(spark, tmp_path):
    """Covers dynamic INSERT OVERWRITE on legacy zoneless TIMESTAMP partitions, nested Struct<ts: TIMESTAMP>
    legacy zoneless JSON stats pruning, and dotted column name REPLACE WHERE / REPLACE USING alignment."""
    dyn_path = tmp_path / "delta_dyn_ovw_zoneless"
    nested_path = tmp_path / "delta_nested_struct_zoneless_stats"
    dotted_path = tmp_path / "delta_dotted_replace"
    dyn_tbl = "delta_dyn_ovw_zoneless"
    nested_tbl = "delta_nested_struct_zoneless_stats"
    dotted_tbl = "delta_dotted_replace"
    old_ovw_mode = spark.conf.get("spark.sql.sources.partitionOverwriteMode", "STATIC")
    try:
        # 1. Dynamic INSERT OVERWRITE matches and removes legacy zoneless TIMESTAMP partition files in session TZ.
        spark.sql(
            f"CREATE TABLE {dyn_tbl} (id INT, p_ts TIMESTAMP) USING delta PARTITIONED BY (p_ts) LOCATION '{dyn_path}'"
        )
        spark.sql(
            f"INSERT INTO {dyn_tbl} VALUES "  # noqa: S608
            "(1, TIMESTAMP '2024-03-10 01:30:00'), "
            "(2, TIMESTAMP '2024-03-10 03:30:00')"
        )
        assert (
            _rewrite_latest_add_partition_values(
                dyn_path,
                "p_ts",
                lambda v: "2024-03-10 01:30:00" if "09:30:00" in v else "2024-03-10 03:30:00",
            )
            == 2
        )
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "DYNAMIC")
        spark.sql(f"INSERT OVERWRITE {dyn_tbl} VALUES (10, TIMESTAMP '2024-03-10 01:30:00')")  # noqa: S608
        dyn_rows = spark.sql(
            f"SELECT id, unix_seconds(p_ts) AS ep FROM {dyn_tbl} ORDER BY id"  # noqa: S608
        ).collect()
        assert [(r.id, r.ep) for r in dyn_rows] == [(2, 1_710_066_600), (10, 1_710_063_000)]

        # 2. Nested Struct<ts: TIMESTAMP> legacy zoneless JSON stats prune accurately in session TZ.
        spark.sql(f"CREATE TABLE {nested_tbl} (id INT, s STRUCT<ts: TIMESTAMP>) USING delta LOCATION '{nested_path}'")
        for row_id, wall_ts in [(1, "2024-07-15 10:00:00"), (2, "2024-07-15 12:00:00")]:
            spark.sql(
                f"INSERT INTO {nested_tbl} VALUES ({row_id}, named_struct('ts', TIMESTAMP '{wall_ts}'))"  # noqa: S608
            )
            commit_file = sorted((nested_path / "_delta_log").glob("*.json"))[-1]
            lines = []
            for line in commit_file.read_text(encoding="utf-8").splitlines():
                obj = json.loads(line)
                if "add" in obj and obj["add"].get("stats"):
                    stats = json.loads(obj["add"]["stats"])
                    stats["minValues"]["s"]["ts"] = wall_ts
                    stats["maxValues"]["s"]["ts"] = wall_ts
                    obj["add"]["stats"] = json.dumps(stats)
                lines.append(json.dumps(obj))
            commit_file.write_text("\n".join(lines) + "\n", encoding="utf-8")
        for crc_file in (nested_path / "_delta_log").glob("*.crc"):
            crc_file.unlink()

        q_nested = spark.sql(
            f"SELECT id FROM {nested_tbl} WHERE s = named_struct('ts', TIMESTAMP '2024-07-15 10:00:00')"  # noqa: S608
        )
        assert [r.id for r in q_nested.collect()] == [1]
        if not is_jvm_spark():
            assert len(re.findall(r"[^\s\[\],]+\.parquet", q_nested._explain_string())) == 1  # noqa: SLF001

        # 3. Dotted column name `a.b` REPLACE WHERE and REPLACE USING align TIMESTAMP_NTZ -> TIMESTAMP positionally.
        spark.sql(
            f"CREATE TABLE {dotted_tbl} (id INT, `a.b` TIMESTAMP) USING delta "
            f"TBLPROPERTIES ('delta.columnMapping.mode' = 'name') LOCATION '{dotted_path}'"
        )
        spark.sql(
            f"INSERT INTO {dotted_tbl} VALUES "  # noqa: S608
            "(1, TIMESTAMP '2024-07-15 10:00:00'), "
            "(2, TIMESTAMP '2024-07-15 12:00:00')"
        )
        spark.sql(
            f"INSERT INTO {dotted_tbl} REPLACE WHERE id = 1 "
            "SELECT 1 AS id, TIMESTAMP_NTZ '2024-07-15 11:30:00' AS `a.b`"
        )
        spark.sql(
            f"INSERT INTO {dotted_tbl} REPLACE USING (id) SELECT 2 AS id, TIMESTAMP_NTZ '2024-07-15 13:30:00' AS `a.b`"
        )
        dotted_rows = spark.sql(
            f"SELECT id, CAST(`a.b` AS STRING) AS s FROM {dotted_tbl} ORDER BY id"  # noqa: S608
        ).collect()
        assert [(r.id, r.s) for r in dotted_rows] == [
            (1, "2024-07-15 11:30:00"),
            (2, "2024-07-15 13:30:00"),
        ]
    finally:
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", old_ovw_mode)
        spark.sql(f"DROP TABLE IF EXISTS {dyn_tbl}")
        spark.sql(f"DROP TABLE IF EXISTS {nested_tbl}")
        spark.sql(f"DROP TABLE IF EXISTS {dotted_tbl}")
