# SPDX-License-Identifier: Apache-2.0

"""Tests for partition transforms using the PySpark DataFrameWriterV2 API with Glue catalog."""

import platform

import pytest
from pyiceberg.catalog.glue import GlueCatalog
from pyiceberg.partitioning import (
    BucketTransform,
    DayTransform,
    HourTransform,
    MonthTransform,
    YearTransform,
)


@pytest.mark.skipif(platform.system() == "Windows", reason="may not work on Windows")
@pytest.mark.spark(skip_if_jvm=True, reason="JVM Spark does not handle v1 and v2 tables properly")
@pytest.mark.spark(version=">=4", reason="Uses pyspark.sql.functions.partitioning")
@pytest.mark.parametrize(
    ("transform_name", "transform_func", "expected_transform_type"),
    [
        ("years", lambda p: p.years("dt"), YearTransform),
        ("months", lambda p: p.months("dt"), MonthTransform),
        ("days", lambda p: p.days("dt"), DayTransform),
        ("hours", lambda p: p.hours("ts"), HourTransform),
    ],
    ids=["years", "months", "days", "hours"],
)
def test_glue_partition_transform_time_based(
    spark, moto_endpoint, tmp_path, transform_name, transform_func, expected_transform_type
):
    """Test time-based partition transforms via PySpark V2 API with Glue catalog."""
    from pyspark.sql.functions import partitioning

    table_name = f"t_{transform_name}"
    location = (tmp_path / table_name).as_uri()

    # Create dataframe with timestamp data
    df = spark.createDataFrame(
        [(1, "2023-03-15 10:30:00"), (2, "2024-06-20 14:45:00")],
        schema="id INT, ts STRING",
    )
    df = df.selectExpr("id", "to_date(ts) as dt", "to_timestamp(ts) as ts")

    # Create table with partition transform
    (
        df.writeTo(f"test_db.{table_name}")
        .using("iceberg")
        .option("path", location)
        .partitionedBy(transform_func(partitioning))
        .create()
    )

    try:
        # Verify with pyiceberg
        catalog = GlueCatalog(
            "glue",
            **{
                "glue.region": "us-east-1",
                "glue.endpoint": moto_endpoint,
                "glue.access-key-id": "testing",
                "glue.secret-access-key": "testing",
            },
        )
        table = catalog.load_table("test_db." + table_name)
        spec = table.spec()

        assert len(spec.fields) == 1, f"Expected 1 partition field, got {len(spec.fields)}"
        assert isinstance(spec.fields[0].transform, expected_transform_type), (
            f"Expected {expected_transform_type.__name__}, got {type(spec.fields[0].transform).__name__}"
        )

        with pytest.raises(Exception, match="partition transform"):
            spark.catalog.listColumns(f"test_db.{table_name}")

        # Verify data can be read back via table name
        result = spark.table(f"test_db.{table_name}").select("id").orderBy("id").collect()
        assert [r[0] for r in result] == [1, 2]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS test_db.{table_name}")


@pytest.mark.skipif(platform.system() == "Windows", reason="may not work on Windows")
@pytest.mark.spark(skip_if_jvm=True, reason="JVM Spark does not handle v1 and v2 tables properly")
@pytest.mark.spark(version=">=4", reason="Uses pyspark.sql.functions.partitioning")
def test_glue_partition_transform_bucket(spark, moto_endpoint, tmp_path):
    """Test bucket partition transform via PySpark V2 API with Glue catalog."""
    from pyspark.sql.functions import partitioning

    table_name = "t_bucket"
    num_buckets = 10
    location = (tmp_path / table_name).as_uri()

    # Create dataframe
    df = spark.createDataFrame([(1, "a"), (2, "b"), (3, "c"), (4, "d")], schema="id INT, name STRING")

    # Create table with bucket partition
    (
        df.writeTo(f"test_db.{table_name}")
        .using("iceberg")
        .option("path", location)
        .partitionedBy("name", partitioning.bucket(num_buckets, "id"))
        .create()
    )

    try:
        # Verify with pyiceberg
        catalog = GlueCatalog(
            "glue",
            **{
                "glue.region": "us-east-1",
                "glue.endpoint": moto_endpoint,
                "glue.access-key-id": "testing",
                "glue.secret-access-key": "testing",
            },
        )
        table = catalog.load_table("test_db." + table_name)
        spec = table.spec()

        assert len(spec.fields) == 2
        assert isinstance(spec.fields[1].transform, BucketTransform)
        assert spec.fields[1].transform.num_buckets == num_buckets
        assert [(c.name, c.isPartition, c.isBucket) for c in spark.catalog.listColumns(f"test_db.{table_name}")] == [
            ("id", False, True),
            ("name", True, False),
        ]

        # Verify data can be read back via table name
        result = spark.table(f"test_db.{table_name}").select("id").orderBy("id").collect()
        assert [r[0] for r in result] == [1, 2, 3, 4]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS test_db.{table_name}")


@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("bucket", [False, True], ids=["identity", "bucket"])
def test_list_columns_with_dotted_partition_source(spark, tmp_path, nested, bucket):
    table = "test_db.partition_source"
    column, source = ("payload STRUCT<id: INT>", "payload.id") if nested else ("`payload.id` INT", "`payload.id`")
    partition = f"bucket(10, {source})" if bucket else source
    try:
        spark.sql(
            f"CREATE TABLE {table} ({column}) USING iceberg PARTITIONED BY ({partition}) LOCATION '{tmp_path.as_uri()}'"
        )
        if nested and not bucket:
            with pytest.raises(Exception, match="partition transform"):
                spark.catalog.listColumns(table)
        else:
            # Spark matches bucket source paths against top-level column names.
            assert [(c.name, c.isPartition, c.isBucket) for c in spark.catalog.listColumns(table)] == [
                ("payload" if nested else "payload.id", not bucket, bucket and not nested)
            ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
