# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""BDD step definitions for Unity Catalog protocol edge cases against real UC containers (`uc-0.7.0` and `uc-0.4.0`)."""

from __future__ import annotations

import json
import threading
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, quote, urlsplit

import pytest
import requests
from pytest_bdd import given, parsers, scenarios, then

from pysail.testing._dev.containers.unity_defaults import DEFAULT_CATALOG
from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.tests._dev.spark.catalog.unity._fault_proxy import (
    FaultRule,
    RecordedRequest,
    table_api_column,
    write_local_delta_v0,
)
from pysail.tests._dev.spark.catalog.unity.conftest import (
    _create_table_with_table_api,
    _location_to_path,
)

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path

    from pyspark.sql import SparkSession

    from pysail.tests._dev.spark.catalog.unity._fault_proxy import UnityFaultProxy

scenarios("features/protocol_edge_cases.feature")


@pytest.fixture(scope="module")
def remote(unity_fault_proxy: UnityFaultProxy) -> Generator[str, None, None]:
    catalog_config = (
        f'[{{name="sail", type="unity", uri="{unity_fault_proxy.url_for("bdd")}", '
        f'default_catalog="{DEFAULT_CATALOG}"}}]'
    )
    with isolated_spark_connect_server(
        mode="local",
        envs={
            "SAIL_CATALOG__LIST": catalog_config,
            "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
            "UNITY_ALLOW_HTTP_URL": "true",
        },
    ) as server:
        yield server.remote


@pytest.fixture(autouse=True)
def _reset_proxy_and_state(unity_fault_proxy: UnityFaultProxy) -> Generator[None, None, None]:
    unity_fault_proxy.reset()
    yield
    unity_fault_proxy.reset()


@pytest.fixture
def bdd_state() -> dict[str, Any]:
    return {}


def _drop_schema_direct(unity_rest_url: str, schema: str) -> None:
    full_name = f"{DEFAULT_CATALOG}.{schema}"
    resp = requests.delete(
        f"{unity_rest_url}/schemas/{quote(full_name, safe='')}?force=true",
        timeout=10,
    )
    if resp.status_code != requests.codes.not_found:
        resp.raise_for_status()


def _ensure_schema_direct(unity_rest_url: str, schema: str) -> None:
    resp = requests.post(
        f"{unity_rest_url}/schemas",
        json={"name": schema, "catalog_name": DEFAULT_CATALOG},
        timeout=10,
    )
    if resp.status_code not in (200, 201, 409):
        resp.raise_for_status()


def _install_three_page_slicer(
    proxy: UnityFaultProxy,
    route_tag: str,
    endpoint_prefix: str,
    items_key: str,
    extra_match: Any,
    pages_seen: list[str],
) -> None:
    """Slice real UC list JSON into 3 pages: [item0] -> [] -> [rest], tracking requested page tokens."""
    lock = threading.Lock()
    cached_tail: dict[str, list[Any]] = {"items": []}

    def _matches(rel_path: str) -> bool:
        parsed = urlsplit(rel_path)
        return parsed.path == endpoint_prefix and extra_match(parse_qs(parsed.query))

    def _transform(
        _record: RecordedRequest,
        status: int,
        headers: dict[str, str],
        body: bytes,
    ) -> tuple[int, dict[str, str], bytes]:
        with lock:
            pages_seen.append("page0")
            assert status == 200, body
            data = json.loads(body.decode("utf-8"))
            items = list(data.get(items_key) or [])
            assert len(items) >= 2, f"expected >=2 real items in {items_key}, got {items}"
            cached_tail["items"] = items[1:]
            out = {items_key: items[:1], "next_page_token": "p1"}
            return 200, headers, json.dumps(out).encode("utf-8")

    def _respond_p1(rel_path: str) -> bool:
        return _matches(rel_path) and (parse_qs(urlsplit(rel_path).query).get("page_token") or [None])[0] == "p1"

    def _respond_p2(rel_path: str) -> bool:
        return _matches(rel_path) and (parse_qs(urlsplit(rel_path).query).get("page_token") or [None])[0] == "p2"

    proxy.add_rule(
        FaultRule(
            route_tag=route_tag,
            method="GET",
            path_predicate=_respond_p1,
            action="respond",
            status=200,
            body=json.dumps({items_key: [], "next_page_token": "p2"}).encode("utf-8"),
            callback=lambda: pages_seen.append("p1"),
            remaining=None,
        )
    )

    def _p2_factory(_record: RecordedRequest) -> tuple[int, dict[str, str], bytes]:
        with lock:
            pages_seen.append("p2")
            out = {items_key: list(cached_tail["items"])}
        return 200, {}, json.dumps(out).encode("utf-8")

    proxy.add_rule(
        FaultRule(
            route_tag=route_tag,
            method="GET",
            path_predicate=_respond_p2,
            action="respond",
            response_factory=_p2_factory,
            remaining=None,
        )
    )
    proxy.add_rule(
        FaultRule(
            route_tag=route_tag,
            method="GET",
            path_predicate=lambda p: _matches(p) and "page_token=" not in p,
            action="response_transform",
            response_transform=_transform,
            remaining=None,
        )
    )


@given(parsers.parse('real Unity Catalog paginated schemas and tables are prepared in "{prefix}"'))
def _setup_paginated_schemas_and_tables(
    prefix: str,
    spark: SparkSession,
    unity_rest_url: str,
    unity_fault_proxy: UnityFaultProxy,
    bdd_state: dict[str, Any],
) -> Generator[None, None, None]:
    schemas = [f"{prefix}_a", f"{prefix}_b", f"{prefix}_c"]
    for s in schemas:
        _drop_schema_direct(unity_rest_url, s)
        _ensure_schema_direct(unity_rest_url, s)
    spark.sql(f"CREATE TABLE {prefix}_a.tbl_one (id INT) USING delta")
    spark.sql(f"CREATE TABLE {prefix}_a.tbl_two (id INT) USING delta")

    schema_pages: list[str] = []
    table_pages: list[str] = []
    bdd_state["schema_pages"] = schema_pages
    bdd_state["table_pages"] = table_pages

    _install_three_page_slicer(
        unity_fault_proxy,
        "bdd",
        "/schemas",
        "schemas",
        lambda q: q.get("catalog_name") == [DEFAULT_CATALOG],
        schema_pages,
    )
    _install_three_page_slicer(
        unity_fault_proxy,
        "bdd",
        "/tables",
        "tables",
        lambda q: q.get("catalog_name") == [DEFAULT_CATALOG] and q.get("schema_name") == [f"{prefix}_a"],
        table_pages,
    )
    try:
        yield
    finally:
        unity_fault_proxy.reset()
        for s in schemas:
            _drop_schema_direct(unity_rest_url, s)


@then("Unity Catalog proxy served all 3 paginated schema pages")
def _assert_schema_pages(bdd_state: dict[str, Any]) -> None:
    pages = bdd_state["schema_pages"]
    assert {"page0", "p1", "p2"}.issubset(set(pages)), f"expected all 3 schema pages, got {pages}"


@then("Unity Catalog proxy served all 3 paginated table pages")
def _assert_table_pages(bdd_state: dict[str, Any]) -> None:
    pages = bdd_state["table_pages"]
    assert {"page0", "p1", "p2"}.issubset(set(pages)), f"expected all 3 table pages, got {pages}"


@given(
    parsers.parse(
        'real Unity Catalog schema "{schema}" exists and proxy rewrites duplicate creation to 400 SCHEMA_ALREADY_EXISTS'
    )
)
def _setup_duplicate_schema_400(
    schema: str,
    unity_rest_url: str,
    unity_fault_proxy: UnityFaultProxy,
    bdd_state: dict[str, Any],
) -> Generator[None, None, None]:
    _drop_schema_direct(unity_rest_url, schema)
    _ensure_schema_direct(unity_rest_url, schema)
    bdd_state["rewrote_400"] = False

    def _rewrite(
        record: RecordedRequest,
        status: int,
        headers: dict[str, str],
        body: bytes,
    ) -> tuple[int, dict[str, str], bytes]:
        del record
        if status in (400, 409):
            bdd_state["rewrote_400"] = True
            payload = json.dumps(
                {
                    "error_code": "SCHEMA_ALREADY_EXISTS",
                    "message": f"Schema '{DEFAULT_CATALOG}.{schema}' already exists",
                }
            ).encode("utf-8")
            return 400, headers, payload
        return status, headers, body

    unity_fault_proxy.add_rule(
        FaultRule(
            route_tag="bdd",
            method="POST",
            path_predicate=lambda p: urlsplit(p).path == "/schemas",
            action="response_transform",
            response_transform=_rewrite,
            remaining=None,
        )
    )
    try:
        yield
    finally:
        unity_fault_proxy.reset()
        _drop_schema_direct(unity_rest_url, schema)


@then("Unity Catalog proxy observed 400 SCHEMA_ALREADY_EXISTS rewrite")
def _assert_rewrote_400(bdd_state: dict[str, Any]) -> None:
    assert bdd_state.get("rewrote_400") is True


def _append_geography_column(table_obj: dict[str, Any]) -> None:
    cols = list(table_obj.get("columns") or [])
    if any(c.get("name") == "g" and c.get("type_name") == "GEOGRAPHY" for c in cols):
        return
    cols.append(
        {
            "name": "g",
            "type_name": "GEOGRAPHY",
            "type_text": "geography(4326)",
            "type_json": '{"name":"g","type":"geography(4326)","nullable":true,"metadata":{}}',
            "position": len(cols),
            "nullable": True,
        }
    )
    table_obj["columns"] = cols


@given(
    parsers.parse(
        'real Unity Catalog Delta, non-CM managed Delta, and Parquet tables with proxied GEOGRAPHY column exist in schema "{schema}"'
    )
)
def _setup_geography_tables(
    schema: str,
    spark: SparkSession,
    unity_rest_url: str,
    unity_storage_root: Path,
    unity_fault_proxy: UnityFaultProxy,
) -> Generator[None, None, None]:
    _drop_schema_direct(unity_rest_url, schema)
    _ensure_schema_direct(unity_rest_url, schema)

    delta_loc = (unity_storage_root / schema / "geo_delta").as_uri()
    pq_loc = (unity_storage_root / schema / "geo_parquet").as_uri()

    spark.sql(f"CREATE TABLE {schema}.geo_delta (id INT, label STRING) USING delta LOCATION '{delta_loc}'")
    spark.sql(f"INSERT INTO {schema}.geo_delta VALUES (1, 'point')")
    spark.sql(f"CREATE TABLE {schema}.geo_parquet (id INT) USING parquet LOCATION '{pq_loc}'")

    # Register a real non-CM managed Delta table directly in UC via /staging-tables + /tables
    # (no delta.feature.catalogManaged property and non-CM v0 log).
    staging_resp = requests.post(
        f"{unity_rest_url}/staging-tables",
        json={"name": "geo_ncm_managed", "catalog_name": DEFAULT_CATALOG, "schema_name": schema},
        timeout=10,
    )
    staging_resp.raise_for_status()
    staged = staging_resp.json()
    table_id = staged["id"]
    staging_location = staged["staging_location"]
    write_local_delta_v0(
        _location_to_path(staging_location),
        fields=[{"name": "id", "type": "integer", "nullable": True, "metadata": {}}],
        catalog_managed=False,
        initial_rows={"id": [1]},
    )
    _create_table_with_table_api(
        unity_rest_url,
        f"{schema}.geo_ncm_managed",
        staging_location,
        [table_api_column("id", "INT", 0)],
        properties={"io.unitycatalog.tableId": table_id},
    ).raise_for_status()

    target_names = {"geo_delta", "geo_ncm_managed", "geo_parquet"}

    def _inject_geo(
        record: RecordedRequest,
        status: int,
        headers: dict[str, str],
        body: bytes,
    ) -> tuple[int, dict[str, str], bytes]:
        del record
        if status != 200 or not body:
            return status, headers, body
        data = json.loads(body.decode("utf-8"))
        if isinstance(data, dict) and "tables" in data:
            for tbl in data.get("tables") or []:
                if tbl.get("schema_name") == schema and tbl.get("name") in target_names:
                    _append_geography_column(tbl)
            return status, headers, json.dumps(data).encode("utf-8")
        if isinstance(data, dict) and data.get("schema_name") == schema and data.get("name") in target_names:
            _append_geography_column(data)
            return status, headers, json.dumps(data).encode("utf-8")
        return status, headers, body

    unity_fault_proxy.add_rule(
        FaultRule(
            route_tag="bdd",
            method="GET",
            path_predicate=lambda p: urlsplit(p).path == "/tables"
            or urlsplit(p).path.startswith(f"/tables/{DEFAULT_CATALOG}.{schema}."),
            action="response_transform",
            response_transform=_inject_geo,
            remaining=None,
        )
    )
    try:
        yield
    finally:
        unity_fault_proxy.reset()
        _drop_schema_direct(unity_rest_url, schema)


def _setup_proxied_table_type(
    *,
    name: str,
    schema: str,
    object_type: str,
    columns_sql: str,
    insert_sql: str | None,
    spark: SparkSession,
    unity_rest_url: str,
    unity_storage_root: Path,
    unity_fault_proxy: UnityFaultProxy,
) -> Generator[None, None, None]:
    _drop_schema_direct(unity_rest_url, schema)
    _ensure_schema_direct(unity_rest_url, schema)
    loc = (unity_storage_root / schema / name).as_uri()
    spark.sql(f"CREATE TABLE {schema}.{name} ({columns_sql}) USING delta LOCATION '{loc}'")
    if insert_sql is not None:
        spark.sql(insert_sql)

    full_name = f"{DEFAULT_CATALOG}.{schema}.{name}"

    def _rewrite_type(
        record: RecordedRequest,
        status: int,
        headers: dict[str, str],
        body: bytes,
    ) -> tuple[int, dict[str, str], bytes]:
        del record
        if status == 200 and body:
            data = json.loads(body.decode("utf-8"))
            data["table_type"] = object_type
            return status, headers, json.dumps(data).encode("utf-8")
        return status, headers, body

    unity_fault_proxy.add_rule(
        FaultRule(
            route_tag="bdd",
            method="GET",
            path_predicate=lambda p: urlsplit(p).path == f"/tables/{full_name}",
            action="response_transform",
            response_transform=_rewrite_type,
            remaining=None,
        )
    )
    try:
        yield
    finally:
        unity_fault_proxy.reset()
        _drop_schema_direct(unity_rest_url, schema)


@given(parsers.parse('real Unity Catalog table "{name}" in schema "{schema}" has proxied table_type "{object_type}"'))
def _setup_non_table_object(
    name: str,
    schema: str,
    object_type: str,
    spark: SparkSession,
    unity_rest_url: str,
    unity_storage_root: Path,
    unity_fault_proxy: UnityFaultProxy,
) -> Generator[None, None, None]:
    yield from _setup_proxied_table_type(
        name=name,
        schema=schema,
        object_type=object_type,
        columns_sql="id INT",
        insert_sql=None,
        spark=spark,
        unity_rest_url=unity_rest_url,
        unity_storage_root=unity_storage_root,
        unity_fault_proxy=unity_fault_proxy,
    )


@given(
    parsers.parse(
        'real Unity Catalog external Delta table "{name}" in schema "{schema}" has proxied table_type "{object_type}"'
    )
)
def _setup_future_table_type(
    name: str,
    schema: str,
    object_type: str,
    spark: SparkSession,
    unity_rest_url: str,
    unity_storage_root: Path,
    unity_fault_proxy: UnityFaultProxy,
) -> Generator[None, None, None]:
    yield from _setup_proxied_table_type(
        name=name,
        schema=schema,
        object_type=object_type,
        columns_sql="id INT, val STRING",
        insert_sql=f"INSERT INTO {schema}.{name} VALUES (7, 'future')",
        spark=spark,
        unity_rest_url=unity_rest_url,
        unity_storage_root=unity_storage_root,
        unity_fault_proxy=unity_fault_proxy,
    )


@given(
    parsers.parse(
        'real Unity Catalog external Delta table "{name}" in schema "{schema}" '
        'has proxied data_source_format "{data_source_format}"'
    )
)
def _setup_future_data_source_format(
    name: str,
    schema: str,
    data_source_format: str,
    spark: SparkSession,
    unity_rest_url: str,
    unity_storage_root: Path,
    unity_fault_proxy: UnityFaultProxy,
) -> Generator[None, None, None]:
    _drop_schema_direct(unity_rest_url, schema)
    _ensure_schema_direct(unity_rest_url, schema)
    loc = (unity_storage_root / schema / name).as_uri()
    spark.sql(f"CREATE TABLE {schema}.{name} (id INT) USING delta LOCATION '{loc}'")
    full_name = f"{DEFAULT_CATALOG}.{schema}.{name}"

    def _rewrite_format(
        record: RecordedRequest,
        status: int,
        headers: dict[str, str],
        body: bytes,
    ) -> tuple[int, dict[str, str], bytes]:
        del record
        if status != 200 or not body:
            return status, headers, body
        data = json.loads(body.decode("utf-8"))
        if isinstance(data, dict) and "tables" in data:
            for tbl in data.get("tables") or []:
                if tbl.get("schema_name") == schema and tbl.get("name") == name:
                    tbl["data_source_format"] = data_source_format
            return status, headers, json.dumps(data).encode("utf-8")
        if isinstance(data, dict) and data.get("schema_name") == schema and data.get("name") == name:
            data["data_source_format"] = data_source_format
            return status, headers, json.dumps(data).encode("utf-8")
        return status, headers, body

    unity_fault_proxy.add_rule(
        FaultRule(
            route_tag="bdd",
            method="GET",
            path_predicate=lambda p: urlsplit(p).path in ("/tables", f"/tables/{full_name}"),
            action="response_transform",
            response_transform=_rewrite_format,
            remaining=None,
        )
    )
    try:
        yield
    finally:
        unity_fault_proxy.reset()
        _drop_schema_direct(unity_rest_url, schema)


def _append_geometry_column(table_obj: dict[str, Any]) -> None:
    cols = list(table_obj.get("columns") or [])
    if any(c.get("name") == "g" and c.get("type_name") == "GEOMETRY" for c in cols):
        return
    cols.append(
        {
            "name": "g",
            "type_name": "GEOMETRY",
            "type_text": "geometry(4326)",
            "type_json": '{"name":"g","type":"geometry(4326)","nullable":true,"metadata":{}}',
            "position": len(cols),
            "nullable": True,
        }
    )
    table_obj["columns"] = cols


def _append_lowercase_variant_column(table_obj: dict[str, Any]) -> None:
    cols = list(table_obj.get("columns") or [])
    if any(c.get("name") == "v_lower" for c in cols):
        return
    # Deliberately use lowercase `"variant"` type_name with no `type_json` so deserialization
    # relies on `ColumnTypeName::Variant` case-insensitive enum parsing.
    cols.append(
        {
            "name": "v_lower",
            "type_name": "variant",
            "type_text": "variant",
            "position": len(cols),
            "nullable": True,
        }
    )
    table_obj["columns"] = cols


@given(
    parsers.parse(
        "real Unity Catalog Delta and Parquet tables with proxied GEOMETRY and lowercase variant "
        'columns exist in schema "{schema}"'
    )
)
def _setup_geometry_and_lowercase_variant_tables(
    schema: str,
    spark: SparkSession,
    unity_rest_url: str,
    unity_storage_root: Path,
    unity_fault_proxy: UnityFaultProxy,
) -> Generator[None, None, None]:
    _drop_schema_direct(unity_rest_url, schema)
    _ensure_schema_direct(unity_rest_url, schema)

    delta_loc = (unity_storage_root / schema / "geom_var_delta").as_uri()
    geom_pq_loc = (unity_storage_root / schema / "geom_parquet").as_uri()
    var_pq_loc = (unity_storage_root / schema / "var_lower_parquet").as_uri()

    spark.sql(f"CREATE TABLE {schema}.geom_var_delta (id INT, label STRING) USING delta LOCATION '{delta_loc}'")
    spark.sql(f"INSERT INTO {schema}.geom_var_delta VALUES (1, 'ok')")
    spark.sql(f"CREATE TABLE {schema}.geom_parquet (id INT) USING parquet LOCATION '{geom_pq_loc}'")
    spark.sql(f"CREATE TABLE {schema}.var_lower_parquet (id INT) USING parquet LOCATION '{var_pq_loc}'")

    def _mutate_table(tbl: dict[str, Any]) -> None:
        if tbl.get("schema_name") != schema:
            return
        tname = tbl.get("name")
        if tname == "geom_var_delta":
            _append_geometry_column(tbl)
            _append_lowercase_variant_column(tbl)
        elif tname == "geom_parquet":
            _append_geometry_column(tbl)
        elif tname == "var_lower_parquet":
            _append_lowercase_variant_column(tbl)

    def _inject(
        record: RecordedRequest,
        status: int,
        headers: dict[str, str],
        body: bytes,
    ) -> tuple[int, dict[str, str], bytes]:
        del record
        if status != 200 or not body:
            return status, headers, body
        data = json.loads(body.decode("utf-8"))
        if isinstance(data, dict) and "tables" in data:
            for tbl in data.get("tables") or []:
                _mutate_table(tbl)
            return status, headers, json.dumps(data).encode("utf-8")
        if isinstance(data, dict):
            _mutate_table(data)
            return status, headers, json.dumps(data).encode("utf-8")
        return status, headers, body

    unity_fault_proxy.add_rule(
        FaultRule(
            route_tag="bdd",
            method="GET",
            path_predicate=lambda p: urlsplit(p).path == "/tables"
            or urlsplit(p).path.startswith(f"/tables/{DEFAULT_CATALOG}.{schema}."),
            action="response_transform",
            response_transform=_inject,
            remaining=None,
        )
    )
    try:
        yield
    finally:
        unity_fault_proxy.reset()
        _drop_schema_direct(unity_rest_url, schema)
