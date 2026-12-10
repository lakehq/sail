# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import urllib.parse
from typing import TYPE_CHECKING

import pytest
import requests

from pysail.testing.spark.session import spark_connect_server

if TYPE_CHECKING:
    from collections.abc import Generator

    from pyspark.sql import SparkSession

NAMESPACE = "lakekeeper_access_session_test"
TABLE = f"sail.{NAMESPACE}.remote_signing_t"


@pytest.fixture(scope="module")
def remote(
    lakekeeper_endpoint: str,
    lakekeeper_warehouse_id: str,
    seaweedfs_host_endpoint: str,
) -> Generator[str, None, None]:
    """Start Sail with the Lakekeeper-backed Iceberg REST catalog."""
    del lakekeeper_warehouse_id
    catalog_config = f'[{{name="sail", type="iceberg-rest", uri="{lakekeeper_endpoint}/catalog", warehouse="demo"}}]'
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


@pytest.fixture(scope="module", autouse=True)
def namespace(spark: SparkSession) -> Generator[None, None, None]:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS sail.{NAMESPACE}")
    yield
    spark.sql(f"DROP NAMESPACE IF EXISTS sail.{NAMESPACE} CASCADE")


def _load_lakekeeper_table(
    lakekeeper_endpoint: str,
    lakekeeper_warehouse_id: str,
    name: str = TABLE,
) -> dict:
    namespace = urllib.parse.quote(NAMESPACE, safe="")
    table = urllib.parse.quote(name.rsplit(".", 1)[1], safe="")
    response = requests.get(
        f"{lakekeeper_endpoint}/catalog/v1/{lakekeeper_warehouse_id}/namespaces/{namespace}/tables/{table}",
        timeout=30,
    )
    response.raise_for_status()
    return response.json()


def test_create_write_uses_configured_credentials_with_lakekeeper_session_hints(
    spark: SparkSession,
    lakekeeper_endpoint: str,
    lakekeeper_warehouse_id: str,
) -> None:
    spark.sql(f"DROP TABLE IF EXISTS {TABLE}")
    source = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "name"])
    source.writeTo(TABLE).using("iceberg").create()

    rows = spark.table(TABLE).orderBy("id").collect()
    assert [(row["id"], row["name"]) for row in rows] == [(1, "a"), (2, "b")]

    table = _load_lakekeeper_table(lakekeeper_endpoint, lakekeeper_warehouse_id)
    assert table["config"]["s3.remote-signing-enabled"] == "true"
    assert table["config"]["s3.signer.uri"]
    assert table["config"]["s3.signer.endpoint"]


def test_lakekeeper_lakehouse_ddl(spark: SparkSession, lakekeeper_endpoint: str) -> None:
    from pyiceberg.catalog.rest import RestCatalog

    from pysail.testing._dev.spark.ddl import exercise_lakehouse_alter

    table = f"{NAMESPACE}.ddl"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, value STRING, part STRING) USING iceberg "
            "PARTITIONED BY (part) TBLPROPERTIES ('format-version'='3', 'retained'='yes')"
        )
        exercise_lakehouse_alter(spark, table)
        reference = RestCatalog("reference", uri=f"{lakekeeper_endpoint}/catalog", warehouse="demo").load_table(table)
        assert str(reference.schema().find_field("id").field_type) == "long"
        assert "custom" not in reference.properties
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("client", ["sail", "pyiceberg"])
def test_lakekeeper_remove_last_property(spark: SparkSession, lakekeeper_endpoint: str, client: str) -> None:
    from pyiceberg.catalog.rest import RestCatalog

    table = f"{NAMESPACE}.remove_last_property_{client}"
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING iceberg TBLPROPERTIES ('custom'='v')")
        reference = RestCatalog("reference", uri=f"{lakekeeper_endpoint}/catalog", warehouse="demo").load_table(table)
        if client == "sail":
            spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES ('custom')")
        else:
            with reference.transaction() as transaction:
                transaction.remove_properties("custom")
        assert "custom" not in reference.refresh().properties
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_stats_procedures(spark, lakekeeper_endpoint, lakekeeper_warehouse_id):
    from pysail.tests._dev.spark.catalog.stats_utils import check_iceberg_stats

    table = f"sail.{NAMESPACE}.procedure_stats"
    check_iceberg_stats(
        spark, table, lambda: _load_lakekeeper_table(lakekeeper_endpoint, lakekeeper_warehouse_id, table)["metadata"]
    )


def test_snapshot_publication(spark, lakekeeper_endpoint):
    from pyiceberg.catalog.rest import RestCatalog

    from pysail.testing._dev.spark.iceberg import exercise_snapshot_publication

    catalog = RestCatalog("reference", uri=f"{lakekeeper_endpoint}/catalog", warehouse="demo")
    table = f"{NAMESPACE}.publication"
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING iceberg TBLPROPERTIES ('format-version'='2')")

    def load_table():
        loaded = catalog.load_table(table)
        return loaded.metadata_location, loaded.metadata.model_dump(by_alias=True)

    exercise_snapshot_publication(spark, table, load_table)


def test_empty_replacement_publishes_current_snapshot(spark, lakekeeper_endpoint, lakekeeper_warehouse_id):
    table = f"sail.{NAMESPACE}.replace_populated"
    spark.sql(f"CREATE TABLE {table} (id INT) USING iceberg")
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1)")  # noqa: S608
        before = _load_lakekeeper_table(lakekeeper_endpoint, lakekeeper_warehouse_id, table)["metadata"]
        spark.sql(f"REPLACE TABLE {table} (value BIGINT) USING iceberg")
        after = _load_lakekeeper_table(lakekeeper_endpoint, lakekeeper_warehouse_id, table)["metadata"]
        assert after["table-uuid"] == before["table-uuid"]
        assert after["refs"]["main"]["snapshot-id"] == after["current-snapshot-id"] != before["current-snapshot-id"]
        assert spark.table(table).select("value").collect() == []
        assert spark.read.option("snapshot-id", before["current-snapshot-id"]).table(table).collect() == [(1,)]
        spark.sql(f"INSERT INTO {table} VALUES (2)")  # noqa: S608
        assert spark.table(table).select("value").collect() == [(2,)]
    finally:
        spark.sql(f"DROP TABLE {table}")


def test_lakekeeper_location_already_taken(
    spark: SparkSession,
    lakekeeper_endpoint: str,
    lakekeeper_warehouse_id: str,
) -> None:
    owner_name = "location_conflict_owner"
    owner = f"sail.{NAMESPACE}.{owner_name}"
    targets = [
        ("location_conflict_ddl", "CREATE TABLE {target} (id BIGINT) USING iceberg LOCATION '{owner_loc}'"),
        (
            "location_conflict_ddl_ine",
            "CREATE TABLE IF NOT EXISTS {target} (id BIGINT) USING iceberg LOCATION '{owner_loc}'",
        ),
        ("location_conflict_ctas", "CREATE TABLE {target} USING iceberg LOCATION '{child_loc}' AS SELECT 2 AS id"),
        (
            "location_conflict_ctas_ine",
            "CREATE TABLE IF NOT EXISTS {target} USING iceberg LOCATION '{child_loc}' AS SELECT 2 AS id",
        ),
    ]

    spark.sql(f"DROP TABLE IF EXISTS {owner}")
    for target_name, _ in targets:
        spark.sql(f"DROP TABLE IF EXISTS sail.{NAMESPACE}.{target_name}")

    try:
        spark.sql(f"CREATE TABLE {owner} USING iceberg AS SELECT 1 AS id")
        owner_loc = _load_lakekeeper_table(lakekeeper_endpoint, lakekeeper_warehouse_id, owner)["metadata"]["location"]
        assert isinstance(owner_loc, str)
        assert owner_loc
        child_loc = f"{owner_loc.rstrip('/')}/child"

        for target_name, sql_template in targets:
            target = f"sail.{NAMESPACE}.{target_name}"
            with pytest.raises(Exception) as exc_info:  # noqa: PT011
                spark.sql(sql_template.format(target=target, owner_loc=owner_loc, child_loc=child_loc)).collect()
            err = str(exc_info.value)
            lower = err.lower()
            assert "locationalreadytaken" in lower or "already taken" in lower, err
            assert "table already exists" not in lower, err

            listed = {row.tableName for row in spark.sql(f"SHOW TABLES IN sail.{NAMESPACE}").collect()}
            assert target_name not in listed, f"{target_name} leaked into SHOW TABLES: {listed}"
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.sql(f"SELECT * FROM {target}").collect()  # noqa: S608

        assert spark.table(owner).select("id").collect() == [(1,)]
    finally:
        for target_name, _ in targets:
            spark.sql(f"DROP TABLE IF EXISTS sail.{NAMESPACE}.{target_name}")
        spark.sql(f"DROP TABLE IF EXISTS {owner}")
