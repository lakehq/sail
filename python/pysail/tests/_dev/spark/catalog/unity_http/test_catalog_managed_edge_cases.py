# SPDX-License-Identifier: Apache-2.0

"""BDD step definitions for Unity Catalog Delta API and catalog-managed edge cases (default PR CI)."""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pytest
from pytest_bdd import given, parsers, scenarios, then

from pysail.testing._dev.cloud_http_harness import CloudHttpHarness
from pysail.testing._dev.http_catalog_harness import UnityCatalogHttpHarness, uc_s3_credential
from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.unity_http._helpers import (
    future_ms,
    seed_s3_delta_v0,
    seed_s3_staged_commit,
)

if TYPE_CHECKING:
    from collections.abc import Generator

    from pyspark.sql import SparkSession

scenarios("features/catalog_managed_edge_cases.feature")

_AK = "ASIA-BDD-UC"
_SK = "bdd-uc-secret"
_TOK = "bdd-uc-token"


@pytest.fixture(scope="module")
def _bdd_uc_env() -> Generator[tuple[CloudHttpHarness, UnityCatalogHttpHarness, str], None, None]:
    with CloudHttpHarness(strict_auth=False) as cloud:

        def _cred_resolver(
            _cat: str, _schema: str, _table: str, location: str, operation: str, _staging_id: str | None
        ) -> list[dict[str, Any]]:
            return [
                uc_s3_credential(
                    location,
                    _AK,
                    _SK,
                    session_token=_TOK,
                    endpoint=cloud.endpoint,
                    operation=operation,
                    expiration_time_ms=future_ms(),
                )
            ]

        with UnityCatalogHttpHarness(
            warehouse="s3://uc-bucket/warehouse",
            default_catalog="main",
            credential_resolver=_cred_resolver,
        ) as uc:
            catalog_list = f'[{{name="sail", type="unity", uri="{uc.api_uri}", default_catalog="main"}}]'
            with isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                    "SAIL_CATALOG__LIST": catalog_list,
                    "UNITY_ALLOW_HTTP_URL": "true",
                    "AWS_ENDPOINT_URL": cloud.endpoint,
                    "AWS_ALLOW_HTTP": "true",
                    "AWS_REGION": "us-east-1",
                    "AWS_ACCESS_KEY_ID": _AK,
                    "AWS_SECRET_ACCESS_KEY": _SK,
                },
            ) as server:
                yield cloud, uc, server.remote


@pytest.fixture(scope="module")
def spark(_bdd_uc_env: tuple[CloudHttpHarness, UnityCatalogHttpHarness, str]) -> Generator[SparkSession, None, None]:
    _, _, remote = _bdd_uc_env
    with spark_session_factory(remote) as sessions:
        yield sessions.create()


@pytest.fixture(autouse=True)
def _reset_page_overrides(
    _bdd_uc_env: tuple[CloudHttpHarness, UnityCatalogHttpHarness, str],
) -> Generator[None, None, None]:
    _, uc, _ = _bdd_uc_env
    uc.clear_page_overrides()
    yield
    uc.clear_page_overrides()


@given(parsers.parse('Unity Catalog returns paginated schemas for catalog "{catalog}"'))
def _setup_paginated_schemas(
    _bdd_uc_env: tuple[CloudHttpHarness, UnityCatalogHttpHarness, str],
    catalog: str,
) -> None:
    _, uc, _ = _bdd_uc_env
    uc.put_schema("page_a", catalog=catalog)
    uc.put_schema("page_b", catalog=catalog)
    uc.put_schema("page_c", catalog=catalog)
    uc.set_schema_pages(
        catalog,
        [
            ([{"name": "page_a", "catalog_name": catalog}], "p1"),
            ([], "p2"),
            ([{"name": "page_b", "catalog_name": catalog}, {"name": "page_c", "catalog_name": catalog}], None),
        ],
    )


@given(parsers.parse('Unity Catalog returns paginated tables for schema "{full_schema}"'))
def _setup_paginated_tables(
    _bdd_uc_env: tuple[CloudHttpHarness, UnityCatalogHttpHarness, str],
    full_schema: str,
) -> None:
    _, uc, _ = _bdd_uc_env
    cat, schema = full_schema.split(".", 1)
    uc.set_table_pages(
        cat,
        schema,
        [
            (
                [
                    {
                        "name": "tbl_one",
                        "catalog_name": cat,
                        "schema_name": schema,
                        "table_type": "EXTERNAL",
                        "data_source_format": "DELTA",
                        "storage_location": "s3://uc-bucket/warehouse/page_a/tbl_one",
                    }
                ],
                "p1",
            ),
            ([], "p2"),
            (
                [
                    {
                        "name": "tbl_two",
                        "catalog_name": cat,
                        "schema_name": schema,
                        "table_type": "EXTERNAL",
                        "data_source_format": "DELTA",
                        "storage_location": "s3://uc-bucket/warehouse/page_a/tbl_two",
                    }
                ],
                None,
            ),
        ],
    )


@given(parsers.parse('Unity Catalog has GEOGRAPHY Delta and Parquet tables in schema "{full_schema}"'))
def _setup_geography_tables(
    _bdd_uc_env: tuple[CloudHttpHarness, UnityCatalogHttpHarness, str],
    full_schema: str,
) -> None:
    cloud, uc, _ = _bdd_uc_env
    cat, schema = full_schema.split(".", 1)
    geo_cols = [
        {
            "name": "id",
            "type_name": "INT",
            "type_text": "int",
            "type_json": '{"name":"id","type":"integer","nullable":true,"metadata":{}}',
            "position": 0,
            "nullable": True,
        },
        {
            "name": "g",
            "type_name": "GEOGRAPHY",
            "type_text": "geography(4326)",
            "type_json": '{"name":"g","type":"geography(4326)","nullable":true,"metadata":{}}',
            "position": 1,
            "nullable": True,
        },
    ]
    delta_loc = f"s3://uc-bucket/warehouse/{schema}/geo_delta"
    seed_s3_delta_v0(
        cloud,
        delta_loc,
        catalog_managed=False,
        fields=[
            {"name": "id", "type": "integer", "nullable": True, "metadata": {}},
            {"name": "label", "type": "string", "nullable": True, "metadata": {}},
        ],
        initial_rows={"id": [1], "label": ["point"]},
        data_schema=pa.schema([("id", pa.int32()), ("label", pa.string())]),
    )
    uc.put_table(
        schema,
        "geo_delta",
        catalog=cat,
        table_type="EXTERNAL",
        data_source_format="DELTA",
        storage_location=delta_loc,
        columns=geo_cols,
    )
    uc.put_table(
        schema,
        "geo_parquet",
        catalog=cat,
        table_type="EXTERNAL",
        data_source_format="PARQUET",
        storage_location=f"s3://uc-bucket/warehouse/{schema}/geo_parquet",
        columns=geo_cols,
    )


@given(parsers.parse('Unity Catalog has non-table object "{name}" of type "{object_type}" in schema "{full_schema}"'))
def _setup_non_table_object(
    _bdd_uc_env: tuple[CloudHttpHarness, UnityCatalogHttpHarness, str],
    name: str,
    object_type: str,
    full_schema: str,
) -> None:
    _, uc, _ = _bdd_uc_env
    cat, schema = full_schema.split(".", 1)
    uc.put_table(
        schema,
        name,
        catalog=cat,
        table_type=object_type,
        data_source_format="DELTA",
        storage_location=f"s3://uc-bucket/warehouse/{schema}/{name}",
        columns=[
            {
                "name": "id",
                "type_name": "INT",
                "type_text": "int",
                "type_json": '{"name":"id","type":"integer","nullable":true,"metadata":{}}',
                "position": 0,
                "nullable": True,
            }
        ],
    )


@given(parsers.parse('Unity Catalog has a FUTURE_TABLE_TYPE Delta table "{name}" in schema "{full_schema}"'))
def _setup_future_table_type(
    _bdd_uc_env: tuple[CloudHttpHarness, UnityCatalogHttpHarness, str],
    name: str,
    full_schema: str,
) -> None:
    cloud, uc, _ = _bdd_uc_env
    cat, schema = full_schema.split(".", 1)
    loc = f"s3://uc-bucket/warehouse/{schema}/{name}"
    seed_s3_delta_v0(
        cloud,
        loc,
        catalog_managed=False,
        initial_rows={"id": [7], "val": ["future"]},
        data_schema=pa.schema([("id", pa.int32()), ("val", pa.string())]),
    )
    uc.put_table(
        schema,
        name,
        catalog=cat,
        table_type="FUTURE_TABLE_TYPE",
        data_source_format="DELTA",
        storage_location=loc,
    )


@given(
    parsers.parse(
        'Unity Catalog has a catalog-managed table "{cm_name}" with no storage log '
        'and a non-catalog-managed table "{non_cm_name}" in schema "{full_schema}"'
    )
)
def _setup_constraint_tables(
    _bdd_uc_env: tuple[CloudHttpHarness, UnityCatalogHttpHarness, str],
    cm_name: str,
    non_cm_name: str,
    full_schema: str,
) -> None:
    cloud, uc, _ = _bdd_uc_env
    cat, schema = full_schema.split(".", 1)
    # Catalog-managed table has NO _delta_log on storage: ALTER ADD CONSTRAINT must fail before storage read.
    uc.put_table(
        schema,
        cm_name,
        catalog=cat,
        table_type="MANAGED",
        data_source_format="DELTA",
        storage_location=f"s3://uc-bucket/warehouse/{schema}/{cm_name}",
        properties={"delta.feature.catalogManaged": "supported", "delta.enableInCommitTimestamps": "true"},
        latest_table_version=0,
    )
    # Non-catalog-managed managed UC Delta table: has v0 log on storage and catalogManaged=No.
    non_cm_loc = f"s3://uc-bucket/warehouse/{schema}/{non_cm_name}"
    seed_s3_delta_v0(
        cloud,
        non_cm_loc,
        catalog_managed=False,
        fields=[{"name": "id", "type": "integer", "nullable": True, "metadata": {}}],
    )
    uc.put_table(
        schema,
        non_cm_name,
        catalog=cat,
        table_type="MANAGED",
        data_source_format="DELTA",
        storage_location=non_cm_loc,
        properties={},
        latest_table_version=0,
    )


@given(
    parsers.parse(
        'Unity Catalog has a catalog-managed table "{name}" with unpublished staged commits v1 and v2 '
        'in schema "{full_schema}"'
    )
)
def _setup_time_travel_staged_table(
    _bdd_uc_env: tuple[CloudHttpHarness, UnityCatalogHttpHarness, str],
    name: str,
    full_schema: str,
) -> None:
    cloud, uc, _ = _bdd_uc_env
    cat, schema = full_schema.split(".", 1)
    loc = f"s3://uc-bucket/warehouse/{schema}/{name}"
    tid = str(uuid.uuid4())
    # 1_700_000_000_000 ms == 2023-11-14T22:13:20Z
    # v1 at 1_700_000_010_000 ms == 2023-11-14T22:13:30Z
    # v2 at 1_700_000_020_000 ms == 2023-11-14T22:13:40Z
    schema_pa = pa.schema([("id", pa.int32()), ("val", pa.string())])
    seed_s3_delta_v0(
        cloud,
        loc,
        catalog_managed=True,
        table_id=tid,
        in_commit_timestamp=1_700_000_000_000,
        initial_rows={"id": [1], "val": ["v0"]},
        data_schema=schema_pa,
    )
    f1, s1, t1, _ = seed_s3_staged_commit(
        cloud,
        loc,
        1,
        rows={"id": [2], "val": ["v1"]},
        data_schema=schema_pa,
        in_commit_timestamp=1_700_000_010_000,
    )
    f2, s2, t2, _ = seed_s3_staged_commit(
        cloud,
        loc,
        2,
        rows={"id": [3], "val": ["v2"]},
        data_schema=schema_pa,
        in_commit_timestamp=1_700_000_020_000,
    )
    uc.put_table(
        schema,
        name,
        catalog=cat,
        table_id=tid,
        table_type="MANAGED",
        data_source_format="DELTA",
        storage_location=loc,
        properties={
            "delta.feature.catalogManaged": "supported",
            "delta.enableInCommitTimestamps": "true",
        },
        latest_table_version=2,
    )
    uc.add_ratified_commit(schema, name, catalog=cat, version=1, file_name=f1, file_size=s1, timestamp=t1)
    uc.add_ratified_commit(schema, name, catalog=cat, version=2, file_name=f2, file_size=s2, timestamp=t2)


@then(
    parsers.parse(
        'Unity Catalog managed table "{full_table}" retained its table ID and has property "{prop}" equal to "{expected}"'
    )
)
def _verify_replace_retained_id_and_prop(
    _bdd_uc_env: tuple[CloudHttpHarness, UnityCatalogHttpHarness, str],
    full_table: str,
    prop: str,
    expected: str,
) -> None:
    _, uc, _ = _bdd_uc_env
    cat, schema, table = full_table.split(".", 2)
    entry = uc.get_table_entry(schema, table, catalog=cat)
    assert entry is not None
    assert entry.properties.get("io.unitycatalog.tableId") == entry.table_id
    assert entry.properties.get(prop) == expected
    assert entry.comment == "new managed"


@then(
    parsers.parse(
        'Unity Catalog create requests for "{cluster_table}" and "{rt_table}" carried clustering and row tracking '
        "domain metadata without derived properties"
    )
)
def _verify_cluster_create_request(
    _bdd_uc_env: tuple[CloudHttpHarness, UnityCatalogHttpHarness, str],
    cluster_table: str,
    rt_table: str,
) -> None:
    _, uc, _ = _bdd_uc_env
    c_reqs = [r for r in uc.delta_create_requests() if r.get("name") == cluster_table]
    rt_reqs = [r for r in uc.delta_create_requests() if r.get("name") == rt_table]
    assert c_reqs, f"no Delta create request found for {cluster_table}"
    assert rt_reqs, f"no Delta create request found for {rt_table}"
    c_dm = c_reqs[-1].get("domain-metadata") or {}
    rt_dm = rt_reqs[-1].get("domain-metadata") or {}
    assert c_dm.get("delta.clustering", {}).get("clusteringColumns") == []
    assert isinstance(rt_dm.get("delta.rowTracking", {}).get("rowIdHighWaterMark"), int)
    for req in (c_reqs[-1], rt_reqs[-1]):
        props = req.get("properties") or {}
        derived_keys = {k.lower() for k in props if k.lower().startswith("delta.feature.")} | (
            {k.lower() for k in props}
            & {
                "delta.minreaderversion",
                "delta.minwriterversion",
                "clusteringcolumns",
                "delta.clusteringcolumns",
                "delta.rowtracking.rowidhighwatermark",
                "delta.lastupdateversion",
                "delta.lastcommittimestamp",
            }
        )
        assert not derived_keys, f"derived properties leaked into DeltaCreateTableRequest: {derived_keys}"
