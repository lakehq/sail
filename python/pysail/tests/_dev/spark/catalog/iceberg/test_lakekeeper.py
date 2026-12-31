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


def test_lakekeeper_rest_catalog_ddl_and_unsupported_unregister(
    spark: SparkSession,
    lakekeeper_endpoint: str,
    lakekeeper_warehouse_id: str,
    seaweedfs_host_endpoint: str,
) -> None:
    """Verify all 4 REST DDL endpoints against real Lakekeeper (supports namespace properties
    and view rename; Lakekeeper v0.15.1 rejects register-view and /unregister with NotSupported)."""
    import boto3
    from botocore.config import Config

    s3 = boto3.client(
        "s3",
        endpoint_url=seaweedfs_host_endpoint,
        aws_access_key_id="admin",
        aws_secret_access_key="password",  # noqa: S106
        region_name="us-east-1",
        config=Config(signature_version="s3v4"),
    )

    def _s3_objects(location: str) -> dict[str, tuple[int, str]]:
        parsed = urllib.parse.urlsplit(location)
        prefix = parsed.path.lstrip("/")
        if prefix and not prefix.endswith("/"):
            prefix += "/"
        found: dict[str, tuple[int, str]] = {}
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=parsed.netloc, Prefix=prefix):
            for obj in page.get("Contents", []):
                found[obj["Key"]] = (obj["Size"], obj["ETag"])
        return found

    ddl_ns = f"{NAMESPACE}_ddl"
    spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ddl_ns} CASCADE")
    spark.sql(f"CREATE NAMESPACE sail.{ddl_ns}")
    try:
        # 1. /namespaces/{ns}/properties
        spark.sql(f"ALTER NAMESPACE sail.{ddl_ns} SET PROPERTIES ('owner'='lk_user', 'team'='platform')")
        ns_resp = requests.get(
            f"{lakekeeper_endpoint}/catalog/v1/{lakekeeper_warehouse_id}/namespaces/{urllib.parse.quote(ddl_ns, safe='')}",
            timeout=30,
        )
        ns_resp.raise_for_status()
        props = ns_resp.json()["properties"]
        assert props["owner"] == "lk_user"
        assert props["team"] == "platform"

        spark.sql(f"ALTER NAMESPACE sail.{ddl_ns} UNSET PROPERTIES ('team')")
        ns_resp = requests.get(
            f"{lakekeeper_endpoint}/catalog/v1/{lakekeeper_warehouse_id}/namespaces/{urllib.parse.quote(ddl_ns, safe='')}",
            timeout=30,
        )
        ns_resp.raise_for_status()
        props = ns_resp.json()["properties"]
        assert props["owner"] == "lk_user"
        assert "team" not in props

        # 2. /views/rename
        v_src = f"sail.{ddl_ns}.v_src"
        v_dst = f"sail.{ddl_ns}.v_dst"
        spark.sql(f"CREATE VIEW {v_src} AS SELECT 42 AS answer")
        spark.sql(f"ALTER VIEW {v_src} RENAME TO {v_dst}")
        assert [(r["answer"],) for r in spark.sql(f"SELECT * FROM {v_dst}").collect()] == [(42,)]  # noqa: S608
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql(f"SELECT * FROM {v_src}").collect()  # noqa: S608

        # 3. DROP VIEW on Lakekeeper preserves view metadata JSON on S3; Lakekeeper v0.15.1 does not
        # advertise /register-view in /v1/config endpoints, so register_view fails cleanly with NotSupported.
        view_resp = requests.get(
            f"{lakekeeper_endpoint}/catalog/v1/{lakekeeper_warehouse_id}/namespaces/{urllib.parse.quote(ddl_ns, safe='')}/views/v_dst",
            timeout=30,
        )
        view_resp.raise_for_status()
        view_meta_loc = view_resp.json()["metadata-location"]
        parsed_view = urllib.parse.urlsplit(view_meta_loc)
        head_before = s3.head_object(Bucket=parsed_view.netloc, Key=parsed_view.path.lstrip("/"))

        spark.sql(f"DROP VIEW {v_dst}")
        head_after = s3.head_object(Bucket=parsed_view.netloc, Key=parsed_view.path.lstrip("/"))
        assert head_after["ContentLength"] == head_before["ContentLength"]
        assert head_after["ETag"] == head_before["ETag"]

        v_reg = f"sail.{ddl_ns}.v_registered"
        with pytest.raises(Exception, match=r"(?i)does not advertise support|does not support|not supported"):
            spark.sql(
                f"CALL sail.system.register_view(view => '{v_reg}', metadata_file => '{view_meta_loc}')"
            ).collect()
        head_still = s3.head_object(Bucket=parsed_view.netloc, Key=parsed_view.path.lstrip("/"))
        assert head_still["ETag"] == head_before["ETag"]

        # 4. Lakekeeper does not support /unregister: Sail returns NotSupported and preserves
        # both the catalog table and all S3 Parquet/metadata files.
        t_keep = f"sail.{ddl_ns}.t_keep"
        spark.sql(f"CREATE TABLE {t_keep} (id INT) USING iceberg")
        spark.sql(f"INSERT INTO {t_keep} VALUES (99)")  # noqa: S608
        table_resp = requests.get(
            f"{lakekeeper_endpoint}/catalog/v1/{lakekeeper_warehouse_id}/namespaces/{urllib.parse.quote(ddl_ns, safe='')}/tables/t_keep",
            timeout=30,
        )
        table_resp.raise_for_status()
        objects_before = _s3_objects(table_resp.json()["metadata"]["location"])
        assert any(k.endswith(".parquet") for k in objects_before)
        assert any(k.endswith(".metadata.json") for k in objects_before)

        with pytest.raises(Exception, match=r"(?i)does not advertise support|does not support|not supported"):
            spark.sql(f"CALL sail.system.unregister_table(table => '{t_keep}')").collect()

        assert [(r["id"],) for r in spark.sql(f"SELECT * FROM {t_keep}").collect()] == [(99,)]  # noqa: S608
        assert _s3_objects(table_resp.json()["metadata"]["location"]) == objects_before
    finally:
        spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ddl_ns} CASCADE")


@pytest.mark.parametrize("ctas", [False, True])
def test_same_table_name_in_nested_namespaces(spark: SparkSession, lakekeeper_endpoint: str, *, ctas: bool) -> None:
    from pyiceberg.catalog.rest import RestCatalog

    left_ns = f"{NAMESPACE}.left_{int(ctas)}"
    right_ns = f"{NAMESPACE}.right_{int(ctas)}"
    left, right = (f"sail.{ns}.t" for ns in (left_ns, right_ns))
    try:
        for ns in (left_ns, right_ns):
            spark.sql(f"CREATE NAMESPACE sail.{ns}")
        if ctas:
            spark.sql(f"CREATE TABLE {left} USING iceberg AS SELECT 1 AS a, 0 AS omit")
            spark.sql(f"CREATE TABLE {right} USING iceberg AS SELECT 2 AS b")
        else:
            spark.sql(f"CREATE TABLE {left} (a INT, omit INT) USING iceberg")
            spark.sql(f"CREATE TABLE {right} (b INT) USING iceberg")
            spark.sql(f"INSERT INTO {left} VALUES (1, 0)")  # noqa: S608
            spark.sql(f"INSERT INTO {right} VALUES (2)")  # noqa: S608

        catalog = RestCatalog("reference", uri=f"{lakekeeper_endpoint}/catalog", warehouse="demo")
        locations = [catalog.load_table(f"{ns}.t").location() for ns in (left_ns, right_ns)]
        assert locations[0] != locations[1]
        joined = spark.sql(f"SELECT t.* EXCEPT (omit) FROM {left} CROSS JOIN {right}")  # noqa: S608
        assert joined.columns == ["a", "b"]
        assert joined.collect() == [(1, 2)]
        using = spark.sql(
            f"SELECT {left}.* EXCEPT (a) FROM (SELECT 1 AS a) AS lhs JOIN {left} USING (a)"  # noqa: S608
        )
        assert using.columns == ["omit"]
        assert using.collect() == [(0,)]
        local = spark.sql(f"SELECT (SELECT t.* FROM (SELECT 9 AS local_value) AS t) FROM {left}")  # noqa: S608
        assert local.collect() == [(9,)]
    finally:
        for ns in (left_ns, right_ns):
            spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE")


@pytest.mark.parametrize("mixed", [False, True])
def test_nullable_null_default(
    spark: SparkSession, lakekeeper_endpoint: str, lakekeeper_warehouse_id: str, *, mixed: bool
) -> None:
    table = f"sail.{NAMESPACE}.null_default_{int(mixed)}"
    extra = ", n INT DEFAULT 7" if mixed else ""
    try:
        spark.sql(f"CREATE TABLE {table} (id INT DEFAULT NULL{extra}) USING iceberg")
        metadata = _load_lakekeeper_table(lakekeeper_endpoint, lakekeeper_warehouse_id, table)["metadata"]
        fields = metadata["schemas"][0]["fields"]
        assert fields[0].get("initial-default") is None
        assert fields[0].get("write-default") is None
        if mixed:
            assert metadata["format-version"] == 3
            assert fields[1]["initial-default"] == fields[1]["write-default"] == 7
        values = "DEFAULT, DEFAULT" if mixed else "DEFAULT"
        spark.sql(f"INSERT INTO {table} VALUES ({values})")  # noqa: S608
        assert spark.table(table).collect() == ([(None, 7)] if mixed else [(None,)])
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("mode", ["ddl", "ctas", "staged", "replace"])
def test_canonical_format_version(
    spark: SparkSession, lakekeeper_endpoint: str, lakekeeper_warehouse_id: str, mode: str
) -> None:
    table = f"sail.{NAMESPACE}.format_version_{mode}"
    create = "CREATE OR REPLACE" if mode in {"staged", "replace"} else "CREATE"
    columns = "(id INT)" if mode == "ddl" else ""
    query = "" if mode == "ddl" else "AS SELECT 1 AS id"
    try:
        if mode == "replace":
            spark.sql(f"CREATE TABLE {table} (id INT) USING iceberg TBLPROPERTIES ('format-version'='2')")
        spark.sql(
            f"{create} TABLE {table} {columns} USING iceberg "
            f"TBLPROPERTIES ('format_version'='v3', 'custom'='kept') {query}"
        )
        metadata = _load_lakekeeper_table(lakekeeper_endpoint, lakekeeper_warehouse_id, table)["metadata"]
        assert metadata["format-version"] == 3
        assert metadata["properties"]["custom"] == "kept"
        assert "format_version" not in metadata["properties"]
        if query:
            assert spark.table(table).collect() == [(1,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
