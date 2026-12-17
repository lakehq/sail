# SPDX-License-Identifier: Apache-2.0

"""Managed table cleanup must preserve files still referenced by Iceberg."""

import boto3
import pytest

from pysail.testing.spark.session import spark_session_factory

pytestmark = pytest.mark.integration


def test_drop_preserves_peer_snapshot_files(remote, moto_endpoint):
    s3 = boto3.client("s3", region_name="us-east-1", endpoint_url=moto_endpoint)
    s3.create_bucket(Bucket="shared-warehouse")
    root = "s3://shared-warehouse/wh"
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        peer = sessions.create()
        spark.sql(f"CREATE DATABASE db LOCATION '{root}'")
        peer.sql(f"CREATE DATABASE other LOCATION '{root}/other'")
        spark.sql("CREATE TABLE db.old (id INT) USING parquet")
        peer.sql(f"CREATE TABLE other.t (id INT) USING iceberg TBLPROPERTIES ('write.data.path'='{root}/old')")
        peer.sql("INSERT INTO other.t VALUES (1)")
        peer.sql("ALTER TABLE other.t UNSET TBLPROPERTIES ('write.data.path')")
        peer.sql("INSERT INTO other.t VALUES (2)")

        before = s3.list_objects_v2(Bucket="shared-warehouse", Prefix="wh/old/")["Contents"]
        spark.sql("DROP TABLE db.old")
        assert not spark.catalog.tableExists("db.old")
        assert s3.list_objects_v2(Bucket="shared-warehouse", Prefix="wh/old/")["Contents"] == before
        rows = sessions.create().read.format("iceberg").load(f"{root}/other/t").collect()
        assert sorted(rows) == [(1,), (2,)]

        # The presence of another session's table should not disable cleanup.
        spark.sql("CREATE TABLE db.free (id INT) USING parquet")
        spark.sql("INSERT INTO db.free VALUES (3)")
        spark.sql("DROP TABLE db.free")
        assert s3.list_objects_v2(Bucket="shared-warehouse", Prefix="wh/free/")["KeyCount"] == 0


def test_drop_preserves_cross_bucket_statistics(spark, moto_endpoint):
    s3 = boto3.client("s3", region_name="us-east-1", endpoint_url=moto_endpoint)
    for bucket in ["stats-warehouse", "table-warehouse"]:
        s3.create_bucket(Bucket=bucket)
    spark.sql("CREATE DATABASE stats_db LOCATION 's3://stats-warehouse/wh'")
    spark.sql("CREATE DATABASE tables_db LOCATION 's3://table-warehouse/wh'")
    spark.sql("CREATE TABLE stats_db.old (id INT) USING parquet")
    spark.sql("CREATE TABLE tables_db.t (id INT) USING iceberg")
    spark.sql("INSERT INTO tables_db.t VALUES (1)")
    spark.sql("ALTER TABLE tables_db.t SET TBLPROPERTIES ('write.metadata.path'='s3://stats-warehouse/wh/old/meta')")
    spark.sql("CALL system.compute_table_stats('tables_db.t')")
    spark.sql("ALTER TABLE tables_db.t UNSET TBLPROPERTIES ('write.metadata.path')")

    files = s3.list_objects_v2(Bucket="stats-warehouse", Prefix="wh/old/meta/")["Contents"]
    stats = [obj["Key"] for obj in files if obj["Key"].endswith(".stats")]
    assert stats
    spark.sql("DROP TABLE stats_db.old")
    assert not spark.catalog.tableExists("stats_db.old")
    for key in stats:
        assert s3.head_object(Bucket="stats-warehouse", Key=key)["ContentLength"] > 0
