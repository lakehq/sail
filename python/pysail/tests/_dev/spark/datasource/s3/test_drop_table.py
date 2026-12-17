# SPDX-License-Identifier: Apache-2.0

"""Managed table cleanup on S3."""

import boto3
import pytest

pytestmark = pytest.mark.integration


def test_drop_managed_table_deletes_only_its_prefix(spark, moto_endpoint):
    s3 = boto3.client("s3", region_name="us-east-1", endpoint_url=moto_endpoint)
    bucket = "drop-warehouse"
    s3.create_bucket(Bucket=bucket)
    s3.put_object(Bucket=bucket, Key="wh/t_other/keep", Body=b"keep")
    spark.sql(f"CREATE DATABASE db LOCATION 's3://{bucket}/wh'")
    spark.sql("CREATE TABLE db.t (id INT) USING parquet")
    spark.sql("INSERT INTO db.t VALUES (3)")
    assert s3.list_objects_v2(Bucket=bucket, Prefix="wh/t/")["KeyCount"] > 0

    spark.sql("DROP TABLE db.t")
    assert not spark.catalog.tableExists("db.t")
    objects = s3.list_objects_v2(Bucket=bucket)["Contents"]
    assert [obj["Key"] for obj in objects] == ["wh/t_other/keep"]
