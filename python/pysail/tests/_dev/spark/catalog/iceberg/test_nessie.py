# SPDX-License-Identifier: Apache-2.0

"""Nessie-backed Iceberg REST catalog integration tests."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from pysail.testing.spark.session import spark_connect_server
from pysail.tests._dev.spark.catalog.iceberg.test_commit import _s3_object_keys

if TYPE_CHECKING:
    from collections.abc import Generator

    from pyspark.sql import SparkSession


@pytest.fixture(scope="module")
def remote(
    nessie_iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
) -> Generator[str, None, None]:
    """Start Sail server with Nessie as the Iceberg REST catalog."""
    catalog_config = f'[{{name="sail", type="iceberg-rest", uri="{nessie_iceberg_rest_endpoint}"}}]'
    with spark_connect_server(
        envs={
            "SAIL_CATALOG__LIST": catalog_config,
            "AWS_ACCESS_KEY_ID": "admin",
            "AWS_SECRET_ACCESS_KEY": "password",
            "AWS_REGION": "us-east-1",
            "AWS_ENDPOINT": seaweedfs_host_endpoint,
            "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
            "AWS_ALLOW_HTTP": "true",
        },
    ) as server:
        yield server.remote


def test_create_table_with_nessie_catalog(spark: SparkSession) -> None:
    """Create a table through Nessie's Iceberg REST endpoint."""
    namespace = "nessie_create_table"
    table = f"{namespace}.t1"

    try:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {namespace}").collect()
        spark.sql(f"CREATE TABLE {table} (id INT) USING iceberg").collect()

        rows = spark.sql(f"SHOW TABLES IN {namespace} LIKE 't1'").collect()

        assert len(rows) == 1
        assert rows[0].database == namespace
        assert rows[0].tableName == "t1"
        assert rows[0].isTemporary is False
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {namespace} CASCADE").collect()


def test_nessie_write_honors_absolute_data_path(
    spark: SparkSession,
    seaweedfs_host_endpoint: str,
) -> None:
    namespace = "nessie_absolute_data_path"
    table = f"{namespace}.t1"
    data_location = f"s3://icebergdata/managed-data/{namespace}/t1"
    warehouse_namespace = f"s3://icebergdata/nessie/{namespace}"

    try:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {namespace}").collect()
        spark.sql(
            f"""
            CREATE TABLE {table} (id INT, name STRING)
            USING iceberg
            TBLPROPERTIES ('write.data.path' = '{data_location}')
            """
        ).collect()
        spark.sql(f"INSERT INTO {table} VALUES (1, 'one')")  # noqa: S608

        data_keys = _s3_object_keys(seaweedfs_host_endpoint, data_location)
        assert any(key.endswith(".parquet") for key in data_keys)
        warehouse_keys = _s3_object_keys(seaweedfs_host_endpoint, warehouse_namespace)
        assert not any(key.endswith(".parquet") for key in warehouse_keys)

        rows = spark.sql(f"SELECT id, name FROM {table}").collect()  # noqa: S608
        assert [(row.id, row.name) for row in rows] == [(1, "one")]
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {namespace} CASCADE").collect()


def test_nessie_lakehouse_ddl(spark: SparkSession, nessie_iceberg_rest_endpoint: str) -> None:
    from pyiceberg.catalog.rest import RestCatalog

    namespace = "nessie_ddl"
    table = f"{namespace}.t"
    spark.sql(f"CREATE NAMESPACE {namespace}")
    try:
        # Nessie 0.110.1 serves Iceberg v2 metadata; defaults require a v3 server.
        spark.sql(f"CREATE TABLE {table} (id INT) USING iceberg TBLPROPERTIES ('format-version'='2')")
        spark.sql(f"INSERT INTO {table} VALUES (1)")  # noqa: S608
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN id TYPE BIGINT")
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('custom'='updated')")
        reference = RestCatalog("reference", uri=nessie_iceberg_rest_endpoint).load_table(table)
        assert str(reference.schema().find_field("id").field_type) == "long"
        assert reference.properties["custom"] == "updated"
        before = reference.metadata_location
        with pytest.raises(Exception, match="format-version=3"):
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN id SET DEFAULT 7")
        assert reference.refresh().metadata_location == before
        spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES ('custom')")
        assert "custom" not in reference.refresh().properties
        assert spark.table(table).first().id == 1
    finally:
        spark.sql(f"DROP NAMESPACE {namespace} CASCADE")


def test_stats_procedures(spark, nessie_iceberg_rest_endpoint):
    from pysail.tests._dev.spark.catalog.stats_utils import check_iceberg_stats

    spark.sql("CREATE DATABASE IF NOT EXISTS nessie_stats")
    try:
        from pyiceberg.catalog.rest import RestCatalog

        catalog = RestCatalog("reference", uri=nessie_iceberg_rest_endpoint)
        table = "nessie_stats.procedure_stats"
        # Nessie 0.110.1 publishes only its branch head in each Iceberg metadata file.
        check_iceberg_stats(
            spark, table, lambda: catalog.load_table(table).metadata.model_dump(by_alias=True), retains_history=False
        )
    finally:
        spark.sql("DROP DATABASE IF EXISTS nessie_stats")


def test_snapshot_procedures_cannot_publish_hidden_history(spark, nessie_iceberg_rest_endpoint):
    from pyiceberg.catalog.rest import RestCatalog

    catalog = RestCatalog("reference", uri=nessie_iceberg_rest_endpoint)
    table = "nessie_publication.items"
    spark.sql("CREATE NAMESPACE nessie_publication")
    try:
        spark.sql(f"CREATE TABLE {table} (id BIGINT) USING iceberg TBLPROPERTIES ('format-version'='2')")
        spark.range(1).writeTo(table).option("snapshot-property.wap.id", "audit").append()
        source = catalog.load_table(table).current_snapshot().snapshot_id
        spark.range(1, 2).writeTo(table).append()
        # Nessie exposes only the snapshot at the requested Nessie commit.
        loaded = catalog.load_table(table)
        current = loaded.current_snapshot().snapshot_id
        assert [s.snapshot_id for s in loaded.metadata.snapshots] == [current]
        assert current != source
        with pytest.raises(Exception, match="unknown snapshot ID"):
            spark.sql(f"CALL system.cherrypick_snapshot('{table}', {source})").collect()
        with pytest.raises(Exception, match="unknown WAP ID"):
            spark.sql(f"CALL system.publish_changes('{table}', 'audit')").collect()
        assert catalog.load_table(table).metadata_location == loaded.metadata_location
        assert [r.id for r in spark.table(table).orderBy("id").collect()] == [0, 1]
    finally:
        spark.sql("DROP NAMESPACE nessie_publication CASCADE")


def test_nessie_create_reports_downgraded_defaults(spark: SparkSession, nessie_iceberg_rest_endpoint: str) -> None:
    from pyiceberg.catalog.rest import RestCatalog

    namespace = "nessie_create_defaults"
    table = f"{namespace}.t"
    spark.sql(f"CREATE NAMESPACE {namespace}")
    try:
        with pytest.raises(Exception, match=r"format-version 2 but requires at least 3.*table may already exist"):
            spark.sql(f"CREATE TABLE {table} (id INT DEFAULT 3) USING iceberg").collect()
        # Nessie accepts the request and persists a v2 table without the requested default.
        reference = RestCatalog("reference", uri=nessie_iceberg_rest_endpoint).load_table(table)
        assert reference.metadata.format_version == 2
        assert reference.schema().find_field("id").write_default is None
    finally:
        spark.sql(f"DROP NAMESPACE {namespace} CASCADE")
