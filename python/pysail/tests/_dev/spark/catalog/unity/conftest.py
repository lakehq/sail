# SPDX-License-Identifier: Apache-2.0

"""Pytest fixtures for Unity Catalog integration tests.

Uses the Unity Catalog OSS Docker image with its embedded H2 backend.
"""

from __future__ import annotations

import datetime
import json
import shutil
import time
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import quote, unquote, urlparse

import pyarrow.parquet as pq
import pytest
import requests
from pyspark.sql.types import IntegerType, StringType, StructField, StructType
from pytest_bdd import given, parsers, then

from pysail.testing._dev.containers.unity_defaults import DEFAULT_CATALOG
from pysail.testing._dev.spark.steps.delta import delta_log_assert
from pysail.testing._dev.spark.steps.sql import PathWrapper
from pysail.testing.spark.session import spark_connect_server
from pysail.tests._dev.spark.catalog.unity._fault_proxy import UnityFaultProxy

if TYPE_CHECKING:
    from collections.abc import Generator

    from pyspark.sql import SparkSession

    from pysail.testing._dev.containers.unity_defaults import UnityCatalogServer


@pytest.fixture(scope="module")
def unity_fault_proxy(
    unity_rest_url: str,
    unity_catalog_initialized: None,
) -> Generator[UnityFaultProxy, None, None]:
    """Start a thin reverse proxy over the real Unity Catalog container (both uc-0.7.0 and uc-0.4.0)."""
    del unity_catalog_initialized
    proxy = UnityFaultProxy(unity_rest_url)
    try:
        yield proxy
    finally:
        proxy.close()


@pytest.fixture(scope="module")
def remote(
    unity_rest_url: str,
    unity_catalog_initialized: None,
) -> Generator[str, None, None]:
    """Start Sail server with Unity catalog."""
    catalog_config = f'[{{name="sail", type="unity", uri="{unity_rest_url}", default_catalog="{DEFAULT_CATALOG}"}}]'
    del unity_catalog_initialized
    with spark_connect_server(
        envs={
            "SAIL_CATALOG__LIST": catalog_config,
            "UNITY_ALLOW_HTTP_URL": "true",
        },
    ) as server:
        yield server.remote


@pytest.fixture(scope="module", autouse=True)
def _configure_unity_catalog_spark(
    spark: SparkSession,
    unity_storage_root: Path,
):
    """Configure the Spark session for Unity managed table storage."""
    spark.conf.set(
        "spark.sql.warehouse.dir",
        str(unity_storage_root / "warehouse"),
    )


@pytest.fixture(scope="session")
def unity_uses_delta_api(unity_server: UnityCatalogServer) -> bool:
    """Whether the server has the Unity Catalog Delta REST API, which Sail then uses for managed Delta tables."""
    return unity_server.delta_api


@given("Unity Catalog Delta REST API is available")
def unity_delta_rest_api_is_available(
    unity_uses_delta_api: bool,  # noqa: FBT001
) -> None:
    if not unity_uses_delta_api:
        pytest.skip("Unity Catalog v0.7.0 only")


@then(
    parsers.re(
        r"Unity Catalog (?P<api>legacy|Delta) API delta log "
        r"(?P<which>first commit protocol and metadata|latest effective protocol and metadata) contains"
    )
)
def unity_api_delta_log_contains(
    api: str,
    which: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    variables,
    delta_log_cache: dict[str, dict],
    snapshot,
    datatable,
) -> None:
    """Assert Delta log paths that depend on the API Sail uses to create managed Delta tables.

    The server decides the protocol and the properties of the table with the Delta REST API,
    where the table features are not kept in the table configuration.
    """
    if (api == "Delta") != unity_uses_delta_api:
        return
    delta_log_assert(which, "contains", variables, delta_log_cache, snapshot, datatable)


def _unique_database(prefix: str) -> str:
    """Returns a new schema name, so that a schema left behind by a failed test does not
    affect other tests that share the Unity Catalog server."""
    return f"{prefix}_{uuid.uuid4().hex[:8]}"


@pytest.fixture
def database(spark: SparkSession):
    """A new schema that is dropped with its tables after the test."""
    name = _unique_database("unity_test")
    spark.sql(f"CREATE SCHEMA {name}")
    try:
        yield name
    finally:
        spark.sql(f"DROP SCHEMA {name} CASCADE")


def _qualified_table_name(table_name: str) -> str:
    parts = table_name.split(".")
    if len(parts) == 3:
        return table_name
    if len(parts) == 2:
        return f"{DEFAULT_CATALOG}.{table_name}"
    pytest.fail(f"expected table name with schema.table or catalog.schema.table: {table_name}")


def _unity_table_info(unity_rest_url: str, table_name: str) -> dict:
    full_name = _qualified_table_name(table_name)
    response = requests.get(
        f"{unity_rest_url}/tables/{quote(full_name, safe='')}",
        timeout=10,
    )
    response.raise_for_status()
    return response.json()


def _columns(unity_rest_url: str, table: str) -> list[tuple[str, str]]:
    columns = sorted(_unity_table_info(unity_rest_url, table).get("columns") or [], key=lambda c: c["position"])
    return [(column["name"], column["type_name"]) for column in columns]


def _delta_api_table(unity_rest_url: str, table: str) -> dict:
    """Loads the table with the Unity Catalog Delta REST API."""
    catalog_name, schema_name, name = _unity_table_parts(table)
    response = requests.get(
        f"{unity_rest_url}/delta/v1/catalogs/{quote(catalog_name, safe='')}"
        f"/schemas/{quote(schema_name, safe='')}/tables/{quote(name, safe='')}",
        timeout=10,
    )
    response.raise_for_status()
    return response.json()


def _unity_table_parts(table_name: str) -> tuple[str, str, str]:
    full_name = _qualified_table_name(table_name)
    catalog_name, schema_name, name = full_name.split(".", 2)
    return catalog_name, schema_name, name


def _location_to_path(location: str) -> Path:
    parsed = urlparse(location)
    if parsed.scheme == "file":
        return Path(parsed.path)
    if parsed.scheme:
        pytest.fail(f"expected a local table location, got: {location}")
    return Path(location)


def _write_seed_delta_log(
    location: Path,
    table_id: str,
    protocol: dict | None = None,
    configuration: dict | None = None,
) -> int:
    """Seed version 0 because OSS Unity Catalog registers metadata, not Delta log files.

    Returns the in-commit timestamp of version 0.
    """
    timestamp = int(time.time() * 1000)
    schema = {
        "type": "struct",
        "fields": [
            {"name": "id", "type": "integer", "nullable": True, "metadata": {}},
            {"name": "name", "type": "string", "nullable": True, "metadata": {}},
        ],
    }
    if protocol is None:
        protocol = {
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": ["catalogManaged", "vacuumProtocolCheck"],
            "writerFeatures": ["catalogManaged", "inCommitTimestamp", "vacuumProtocolCheck"],
        }
    if configuration is None:
        configuration = {
            "delta.feature.catalogManaged": "supported",
            "delta.enableInCommitTimestamps": "true",
            "io.unitycatalog.tableId": table_id,
        }
    actions = [
        {
            "commitInfo": {
                "timestamp": timestamp,
                "operation": "CREATE TABLE",
                "operationParameters": {},
                "isolationLevel": "Serializable",
                "isBlindAppend": True,
                "engineInfo": "sail-unity-catalog-test",
                "txnId": str(uuid.uuid4()),
                "inCommitTimestamp": timestamp,
            }
        },
        {"protocol": protocol},
        {
            "metaData": {
                "id": str(uuid.uuid4()),
                "format": {"provider": "parquet", "options": {}},
                "schemaString": json.dumps(schema, separators=(",", ":")),
                "partitionColumns": [],
                "configuration": configuration,
                "createdTime": timestamp,
            }
        },
    ]
    log_dir = location / "_delta_log"
    log_dir.mkdir(parents=True, exist_ok=True)
    first_log = log_dir / "00000000000000000000.json"
    with first_log.open("w", encoding="utf-8") as f:
        for action in actions:
            f.write(json.dumps(action, separators=(",", ":")))
            f.write("\n")
    return timestamp


def _unity_column(name: str, type_name: str, position: int) -> dict:
    type_text = type_name.lower()
    type_json = "integer" if type_name == "INT" else type_text
    return {
        "name": name,
        "type_name": type_name,
        "type_text": type_text,
        "type_json": json.dumps(type_json, separators=(",", ":")),
        "nullable": True,
        "position": position,
    }


def _rows(spark: SparkSession, query: str) -> list[tuple[Any, ...]]:
    return [tuple(row) for row in spark.sql(query).collect()]


def _create_unity_managed_delta_table(
    table_name: str,
    unity_rest_url: str,
    columns: list[dict],
    *,
    delta_api: bool,
    extra_properties: dict[str, str] | None = None,
) -> tuple[Path, str]:
    if delta_api:
        return _create_unity_managed_delta_table_with_delta_api(
            table_name, unity_rest_url, columns, extra_properties=extra_properties
        )
    catalog_name, schema_name, name = _unity_table_parts(table_name)
    staging_response = requests.post(
        f"{unity_rest_url}/staging-tables",
        json={
            "name": name,
            "catalog_name": catalog_name,
            "schema_name": schema_name,
        },
        timeout=10,
    )
    staging_response.raise_for_status()
    staging_table = staging_response.json()
    table_id = staging_table["id"]
    staging_location = staging_table["staging_location"]
    path = _location_to_path(staging_location)
    configuration = (
        {
            "delta.feature.catalogManaged": "supported",
            "delta.enableInCommitTimestamps": "true",
            "io.unitycatalog.tableId": table_id,
            **extra_properties,
        }
        if extra_properties is not None
        else None
    )
    _write_seed_delta_log(path, table_id, configuration=configuration)

    _create_table_with_table_api(
        unity_rest_url, table_name, staging_location, columns, configuration
    ).raise_for_status()
    return path, table_id


def _create_table_with_table_api(
    unity_rest_url: str,
    table_name: str,
    location: str,
    columns: list[dict],
    properties: dict | None = None,
) -> requests.Response:
    """Create a managed Delta table at the staging location with the table API."""
    catalog_name, schema_name, name = _unity_table_parts(table_name)
    table = {
        "name": name,
        "catalog_name": catalog_name,
        "schema_name": schema_name,
        "table_type": "MANAGED",
        "data_source_format": "DELTA",
        "storage_location": location,
        "columns": columns,
    }
    if properties is not None:
        table["properties"] = properties
    return requests.post(f"{unity_rest_url}/tables", json=table, timeout=10)


def _create_unity_managed_delta_table_with_delta_api(
    table_name: str,
    unity_rest_url: str,
    columns: list[dict],
    *,
    extra_properties: dict[str, str] | None = None,
) -> tuple[Path, str]:
    """Create the table the way the servers with the Delta REST API expect.

    The server names the protocol and the properties of the table when the table is staged,
    and version 0 of the Delta log has them before the table is created in the catalog.
    """
    catalog_name, schema_name, name = _unity_table_parts(table_name)
    schema_url = (
        f"{unity_rest_url}/delta/v1/catalogs/{quote(catalog_name, safe='')}/schemas/{quote(schema_name, safe='')}"
    )
    staging_response = requests.post(f"{schema_url}/staging-tables", json={"name": name}, timeout=10)
    staging_response.raise_for_status()
    staging_table = staging_response.json()
    table_id = staging_table["table-id"]
    staging_location = staging_table["location"]
    required_protocol = staging_table["required-protocol"]
    reader_features = sorted(required_protocol.get("reader-features") or [])
    writer_features = sorted(required_protocol.get("writer-features") or [])
    properties = {
        key: value for key, value in (staging_table.get("required-properties") or {}).items() if value is not None
    }
    properties["io.unitycatalog.tableId"] = table_id
    if extra_properties:
        properties.update(extra_properties)
    path = _location_to_path(staging_location)
    timestamp = _write_seed_delta_log(
        path,
        table_id,
        protocol={
            "minReaderVersion": required_protocol["min-reader-version"],
            "minWriterVersion": required_protocol["min-writer-version"],
            "readerFeatures": reader_features,
            "writerFeatures": writer_features,
        },
        configuration=properties,
    )

    if columns:
        create_response = requests.post(
            f"{schema_url}/tables",
            json={
                "name": name,
                "location": staging_location,
                "table-type": "MANAGED",
                "columns": {
                    "type": "struct",
                    "fields": [
                        {
                            "name": column["name"],
                            "type": json.loads(column["type_json"]),
                            "nullable": column["nullable"],
                            "metadata": {},
                        }
                        for column in columns
                    ],
                },
                "protocol": {
                    "min-reader-version": required_protocol["min-reader-version"],
                    "min-writer-version": required_protocol["min-writer-version"],
                    "reader-features": reader_features,
                    "writer-features": writer_features,
                },
                "properties": properties,
                "last-commit-timestamp-ms": timestamp,
            },
            timeout=10,
        )
    else:
        # The Delta REST API does not create a table without columns, while the table API
        # of the same server does when the table has the table ID as a property.
        create_response = _create_table_with_table_api(unity_rest_url, table_name, staging_location, [], properties)
    create_response.raise_for_status()
    return path, table_id


@given(parsers.parse("Unity Catalog managed Delta table {table_name} exists with id and name columns"))
def unity_managed_delta_table_exists(
    table_name: str,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
) -> None:
    _create_unity_managed_delta_table(
        table_name,
        unity_rest_url,
        [
            _unity_column("id", "INT", 0),
            _unity_column("name", "STRING", 1),
        ],
        delta_api=unity_uses_delta_api,
    )


@given(
    parsers.parse(
        "Unity Catalog managed Delta table {table_name} exists with no catalog columns and id and name Delta schema"
    )
)
def unity_managed_delta_table_with_empty_catalog_schema_exists(
    table_name: str,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
) -> None:
    _create_unity_managed_delta_table(table_name, unity_rest_url, [], delta_api=unity_uses_delta_api)


@given(parsers.parse("final Unity Catalog managed table cleanup for {table_name}"))
def final_unity_managed_table_cleanup(
    table_name: str,
    unity_rest_url: str,
) -> Generator[None, None, None]:
    yield
    full_name = _qualified_table_name(table_name)
    response = requests.delete(
        f"{unity_rest_url}/tables/{quote(full_name, safe='')}",
        timeout=10,
    )
    if response.status_code == requests.codes.not_found:
        return
    response.raise_for_status()


@given(
    parsers.parse("append id, name, and extra rows to Unity Catalog managed Delta table {table_name} with mergeSchema")
)
def append_rows_with_merge_schema(table_name: str, spark: SparkSession) -> None:
    df = spark.createDataFrame([(1, "one", "new")], "id INT, name STRING, extra STRING")
    df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(table_name)


def _table_location(spark: SparkSession, table_name: str) -> str:
    rows = spark.sql(f"DESCRIBE EXTENDED {table_name}").collect()
    for row in rows:
        if str(row["col_name"]).strip() == "Location":
            location = str(row["data_type"]).strip()
            assert location, f"table {table_name} has an empty location"
            return location
    pytest.fail(f"Location row not found in DESCRIBE EXTENDED {table_name}")


def _first_delta_metadata(location: Path) -> dict:
    first_log = location / "_delta_log" / "00000000000000000000.json"
    assert first_log.exists(), f"first Delta log does not exist: {first_log}"
    with first_log.open(encoding="utf-8") as f:
        for line in f:
            obj = json.loads(line)
            metadata = obj.get("metaData")
            if isinstance(metadata, dict):
                return metadata
    pytest.fail(f"metaData action not found in {first_log}")


def _delta_commit_file(location: Path, version: int) -> Path:
    return location / "_delta_log" / f"{version:020}.json"


def _published_versions(location: Path) -> list[int]:
    # A v2 checkpoint can be a JSON file (`<version>.checkpoint.<uuid>.json`) as well.
    paths = (location / "_delta_log").glob("[0-9]*.json")
    return sorted(int(path.stem) for path in paths if path.stem.isdigit())


def _staged_delta_commit_files(location: Path, version: int) -> list[Path]:
    return sorted((location / "_delta_log" / "_staged_commits").glob(f"{version:020}.*.json"))


def _delta_commit_actions(location: Path, version: int) -> list[dict]:
    commit_file = _delta_commit_file(location, version)
    assert commit_file.exists(), f"Delta commit does not exist: {commit_file}"
    with commit_file.open(encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def _actions(actions: list[dict], kind: str) -> list[dict]:
    return [action[kind] for action in actions if kind in action]


def _unity_delta_commit_info(unity_rest_url: str, table_name: str, version: int) -> dict:
    table_info = _unity_table_info(unity_rest_url, table_name)
    table_id = table_info.get("table_id")
    storage_location = table_info.get("storage_location")
    assert isinstance(table_id, str)
    assert isinstance(storage_location, str)
    response = requests.get(
        f"{unity_rest_url}/delta/preview/commits",
        json={
            "table_id": table_id,
            "table_uri": storage_location,
            "start_version": version,
            "end_version": version,
        },
        timeout=10,
    )
    response.raise_for_status()
    commits = response.json().get("commits") or []
    for commit in commits:
        if commit.get("version") == version:
            return commit
    pytest.fail(f"Unity Catalog Delta commit for {table_name} version {version} does not exist")


def _commit_field(commit: dict, snake_name: str, camel_name: str) -> object:
    return commit.get(snake_name, commit.get(camel_name))


@given(parsers.parse("variable {name} for table {table_name}"), target_fixture="variables")
def variable_for_table_location(name: str, table_name: str, spark: SparkSession, variables: dict) -> dict:
    """Defines a variable for the storage location of a catalog table."""
    variables[name] = PathWrapper(_location_to_path(_table_location(spark, table_name)))
    return variables


@given(
    parsers.parse("variable {name} for ISO timestamp of staged Delta commit version {version:d} in {location_var}"),
    target_fixture="variables",
)
def variable_for_staged_delta_commit_iso_timestamp(name: str, version: int, location_var: str, variables: dict) -> dict:
    """Defines a variable with the exact UTC ISO-8601 millisecond timestamp of a staged Delta commit."""
    location = variables.get(location_var)
    assert location is not None, f"Variable {location_var!r} not found"
    staged_files = _staged_delta_commit_files(Path(location.path), version)
    assert len(staged_files) == 1, f"expected 1 staged commit for version {version}, got {staged_files}"
    with staged_files[0].open(encoding="utf-8") as f:
        actions = [json.loads(line) for line in f if line.strip()]
    commit_info = next(action["commitInfo"] for action in actions if "commitInfo" in action)
    ts_ms = int(commit_info.get("inCommitTimestamp", commit_info["timestamp"]))
    sec, ms = divmod(ts_ms, 1000)
    dt = datetime.datetime.fromtimestamp(sec, tz=datetime.timezone.utc)
    variables[name] = f"{dt.strftime('%Y-%m-%dT%H:%M:%S')}.{ms:03d}Z"
    return variables


@then(parsers.parse("Unity Catalog table {table_name} is a managed Delta table"))
def unity_table_is_managed_delta(table_name: str, unity_rest_url: str) -> None:
    table_info = _unity_table_info(unity_rest_url, table_name)
    assert table_info.get("table_type") == "MANAGED"
    assert table_info.get("data_source_format") == "DELTA"
    assert table_info.get("table_id")
    assert table_info.get("storage_location")


@then(parsers.parse("Unity Catalog table {table_name} storage location is under managed storage root"))
def unity_table_storage_location_is_managed(
    table_name: str,
    unity_rest_url: str,
    unity_storage_root: Path,
) -> None:
    table_info = _unity_table_info(unity_rest_url, table_name)
    storage_location = table_info.get("storage_location")
    assert isinstance(storage_location, str)
    storage_path = _location_to_path(storage_location).resolve()
    root_path = unity_storage_root.resolve()
    assert storage_path.is_relative_to(root_path)
    relative_parts = storage_path.relative_to(root_path).parts
    assert "__unitystorage" in relative_parts
    assert "tables" in relative_parts


@then(parsers.parse("Unity Catalog table {table_name} table id matches Delta metadata in {location_var}"))
def unity_table_id_matches_delta_metadata(
    table_name: str,
    location_var: str,
    unity_rest_url: str,
    variables: dict,
) -> None:
    location = variables.get(location_var)
    assert location is not None, f"Variable {location_var!r} not found"

    table_info = _unity_table_info(unity_rest_url, table_name)
    table_id = table_info.get("table_id")
    assert isinstance(table_id, str)
    assert table_id

    metadata = _first_delta_metadata(Path(location.path))
    configuration = metadata.get("configuration")
    assert isinstance(configuration, dict)
    assert configuration.get("io.unitycatalog.tableId") == table_id


@then(parsers.parse("Delta commit for version {version:d} exists in {location_var}"))
def delta_commit_exists(version: int, location_var: str, variables: dict) -> None:
    location = variables.get(location_var)
    assert location is not None, f"Variable {location_var!r} not found"

    _delta_commit_actions(Path(location.path), version)


@given(parsers.parse("published Delta commit for version {version:d} in {location_var} is removed"))
def remove_published_delta_commit(version: int, location_var: str, variables: dict) -> None:
    location = variables.get(location_var)
    assert location is not None, f"Variable {location_var!r} not found"

    commit_file = _delta_commit_file(Path(location.path), version)
    assert commit_file.is_file(), f"published Delta commit file does not exist: {commit_file}"
    commit_file.unlink()


@given(parsers.parse("published Delta commit path for version {version:d} in {location_var} is blocked"))
def block_published_delta_commit_path(version: int, location_var: str, variables: dict) -> None:
    location = variables.get(location_var)
    assert location is not None, f"Variable {location_var!r} not found"

    commit_path = _delta_commit_file(Path(location.path), version)
    assert not commit_path.exists(), f"Delta commit path already exists: {commit_path}"
    commit_path.mkdir(parents=True)


@given(parsers.parse("blocked published Delta commit path for version {version:d} in {location_var} is removed"))
def unblock_published_delta_commit_path(version: int, location_var: str, variables: dict) -> None:
    location = variables.get(location_var)
    assert location is not None, f"Variable {location_var!r} not found"

    commit_path = _delta_commit_file(Path(location.path), version)
    assert commit_path.is_dir(), f"blocked Delta commit path is not a directory: {commit_path}"
    shutil.rmtree(commit_path)


@given(parsers.parse("published Delta commit for version {version:d} in {location_var} is invalid JSON"))
def write_invalid_published_delta_commit(version: int, location_var: str, variables: dict) -> None:
    location = variables.get(location_var)
    assert location is not None, f"Variable {location_var!r} not found"

    commit_path = _delta_commit_file(Path(location.path), version)
    commit_path.parent.mkdir(parents=True, exist_ok=True)
    commit_path.write_text("{not valid delta json\n", encoding="utf-8")


@then(parsers.parse("Delta commit for version {version:d} in {location_var} has catalog-managed commit info"))
def delta_commit_has_catalog_managed_commit_info(version: int, location_var: str, variables: dict) -> None:
    location = variables.get(location_var)
    assert location is not None, f"Variable {location_var!r} not found"

    actions = _delta_commit_actions(Path(location.path), version)
    commit_info = next((action.get("commitInfo") for action in actions if "commitInfo" in action), None)
    assert isinstance(commit_info, dict), f"commitInfo action not found for Delta version {version}"
    assert isinstance(commit_info.get("timestamp"), int)
    assert isinstance(commit_info.get("inCommitTimestamp"), int)
    txn_id = commit_info.get("txnId")
    assert isinstance(txn_id, str)
    assert txn_id


@then(parsers.parse("staged Delta commit for version {version:d} exists in {location_var}"))
def staged_delta_commit_exists(version: int, location_var: str, variables: dict) -> None:
    location = variables.get(location_var)
    assert location is not None, f"Variable {location_var!r} not found"

    log_dir = Path(location.path) / "_delta_log"
    published = log_dir / f"{version:020}.json"
    staged_dir = log_dir / "_staged_commits"
    staged = _staged_delta_commit_files(Path(location.path), version)
    assert published.exists(), f"published Delta commit does not exist: {published}"
    assert staged, f"staged Delta commit for version {version} does not exist in {staged_dir}"


@then(parsers.parse("staged Delta commit for version {version:d} is published in {location_var}"))
def staged_delta_commit_is_published(version: int, location_var: str, variables: dict) -> None:
    location = variables.get(location_var)
    assert location is not None, f"Variable {location_var!r} not found"

    location_path = Path(location.path)
    published = _delta_commit_actions(location_path, version)
    staged = []
    for staged_file in _staged_delta_commit_files(location_path, version):
        with staged_file.open(encoding="utf-8") as f:
            staged.append([json.loads(line) for line in f if line.strip()])
    assert published in staged, f"published Delta commit for version {version} is not a staged commit"


@then(parsers.parse("staged Delta commit for version {version:d} exists in {location_var} without published backfill"))
def staged_delta_commit_exists_without_published_backfill(version: int, location_var: str, variables: dict) -> None:
    location = variables.get(location_var)
    assert location is not None, f"Variable {location_var!r} not found"

    location_path = Path(location.path)
    published = _delta_commit_file(location_path, version)
    staged = _staged_delta_commit_files(location_path, version)
    assert not published.exists(), f"published Delta commit unexpectedly exists: {published}"
    assert staged, f"staged Delta commit for version {version} does not exist"


@then(parsers.parse("published Delta commit for version {version:d} in {location_var} is a directory"))
def published_delta_commit_is_directory(version: int, location_var: str, variables: dict) -> None:
    location = variables.get(location_var)
    assert location is not None, f"Variable {location_var!r} not found"

    commit_path = _delta_commit_file(Path(location.path), version)
    assert commit_path.is_dir(), f"published Delta commit path is not a directory: {commit_path}"


@then(
    parsers.parse(
        "Unity Catalog Delta commit for table {table_name} version {version:d} references staged Delta commit in {location_var}"
    )
)
def unity_delta_commit_references_staged_commit(
    table_name: str,
    version: int,
    location_var: str,
    unity_rest_url: str,
    variables: dict,
) -> None:
    location = variables.get(location_var)
    assert location is not None, f"Variable {location_var!r} not found"

    commit = _unity_delta_commit_info(unity_rest_url, table_name, version)
    file_name = _commit_field(commit, "file_name", "fileName")
    assert isinstance(file_name, str)
    assert file_name.startswith(f"{version:020}.")
    assert file_name.endswith(".json")

    log_dir = Path(location.path) / "_delta_log"
    staged = log_dir / "_staged_commits" / file_name
    published = log_dir / f"{version:020}.json"
    assert staged.exists(), f"Unity Catalog staged Delta commit does not exist: {staged}"
    assert published.exists(), f"published Delta commit does not exist: {published}"
    assert published.read_bytes() == staged.read_bytes()

    file_size = _commit_field(commit, "file_size", "fileSize")
    if file_size is not None:
        assert file_size == staged.stat().st_size


@then(parsers.parse("Delta commit for version {version:d} in {location_var} has data and catalog-managed protocol"))
def delta_commit_has_data_and_catalog_managed_protocol(version: int, location_var: str, variables: dict) -> None:
    location = variables.get(location_var)
    assert location is not None, f"Variable {location_var!r} not found"
    location_path = Path(location.path)
    actions = _delta_commit_actions(location_path, version)
    (protocol,) = _actions(actions, "protocol")
    assert protocol.get("minReaderVersion") == 3
    assert protocol.get("minWriterVersion") == 7
    assert "catalogManaged" in (protocol.get("readerFeatures") or [])
    assert "catalogManaged" in (protocol.get("writerFeatures") or [])
    assert "inCommitTimestamp" in (protocol.get("writerFeatures") or [])
    assert _actions(actions, "add"), f"expected add actions in version {version} commit"
    assert _published_versions(location_path) == [version], (
        f"expected only version {version}, got {_published_versions(location_path)}"
    )
    assert not _staged_delta_commit_files(location_path, version + 1)


@then(
    parsers.parse(
        "Unity Catalog Delta commit for table {table_name} version {version:d} references staged Delta commit in {location_var} without published backfill"
    )
)
def unity_delta_commit_references_staged_commit_without_published_backfill(
    table_name: str,
    version: int,
    location_var: str,
    unity_rest_url: str,
    variables: dict,
) -> None:
    location = variables.get(location_var)
    assert location is not None, f"Variable {location_var!r} not found"

    commit = _unity_delta_commit_info(unity_rest_url, table_name, version)
    file_name = _commit_field(commit, "file_name", "fileName")
    assert isinstance(file_name, str)
    assert file_name.startswith(f"{version:020}.")
    assert file_name.endswith(".json")

    location_path = Path(location.path)
    staged = location_path / "_delta_log" / "_staged_commits" / file_name
    published = _delta_commit_file(location_path, version)
    assert staged.exists(), f"Unity Catalog staged Delta commit does not exist: {staged}"
    assert not published.is_file(), f"published Delta commit unexpectedly exists as a file: {published}"

    file_size = _commit_field(commit, "file_size", "fileSize")
    if file_size is not None:
        assert file_size == staged.stat().st_size


@then(parsers.parse("Unity Catalog Delta commit for table {table_name} version {version:d} exists"))
def unity_delta_commit_exists(
    table_name: str,
    version: int,
    unity_rest_url: str,
) -> None:
    _unity_delta_commit_info(unity_rest_url, table_name, version)


@then(parsers.parse("Unity Catalog table {table_name} has columns"))
def unity_table_has_columns(table_name: str, unity_rest_url: str, datatable) -> None:
    table_info = _unity_table_info(unity_rest_url, table_name)
    actual_columns = table_info.get("columns") or []
    actual = [(column.get("name"), column.get("type_name")) for column in actual_columns]

    expected_rows = [list(row) for row in datatable[1:]]
    expected = [(row[0], row[1]) for row in expected_rows]
    assert actual == expected, f"expected Unity Catalog columns {expected!r}, got {actual!r}"


@then(parsers.parse("Delta table in {location_var} has column mapping {mode} in the metadata and the data files"))
def delta_table_has_column_mapping(location_var: str, mode: str, variables: dict) -> None:
    """Checks that the table maps its columns to physical names that are not the column
    names, and that the data files have the columns of the physical names."""
    location = variables.get(location_var)
    assert location is not None, f"Variable {location_var!r} not found"
    location = Path(location.path)

    metadata = _first_delta_metadata(location)
    assert metadata["configuration"].get("delta.columnMapping.mode") == mode

    def physical_names(fields: list[dict]) -> dict[str, str]:
        names = {}
        for field in fields:
            field_metadata = field.get("metadata") or {}
            name = field_metadata.get("delta.columnMapping.physicalName")
            assert isinstance(name, str), field
            assert name != field["name"], field
            assert isinstance(field_metadata.get("delta.columnMapping.id"), int), field
            if isinstance(field["type"], dict) and field["type"].get("type") == "struct":
                physical_names(field["type"]["fields"])
            names[field["name"]] = name
        return names

    names = physical_names(json.loads(metadata["schemaString"])["fields"])
    data_columns = {name for column, name in names.items() if column not in metadata["partitionColumns"]}
    log = location / "_delta_log"
    commits = sorted(log.glob("*.json")) + sorted((log / "_staged_commits").glob("*.json"))
    data_files = {
        action["add"]["path"]
        for commit in commits
        for action in (json.loads(line) for line in commit.read_text(encoding="utf-8").splitlines() if line.strip())
        if "add" in action
    }
    assert data_files, f"no data files in {location}"
    for path in data_files:
        assert set(pq.read_schema(location / unquote(path)).names) == data_columns, path


@given(
    parsers.parse(
        "Delta directory {subdir} in {storage_var} is seeded with NOT NULL struct fields and user field metadata"
    )
)
def seed_external_delta_with_user_metadata_and_not_null(
    subdir: str,
    storage_var: str,
    spark: SparkSession,
    variables: dict,
) -> None:
    storage = variables.get(storage_var)
    assert storage is not None, f"Variable {storage_var!r} not found"
    target = Path(storage.path) / subdir
    spark.sql(f"CREATE TABLE delta.`{target}` (id INT NOT NULL, s STRUCT<a: INT NOT NULL, b: STRING>) USING DELTA")
    append_schema = StructType(
        [
            StructField("id", IntegerType(), nullable=False),
            StructField(
                "s",
                StructType(
                    [
                        StructField("a", IntegerType(), nullable=False),
                        StructField("b", StringType(), nullable=True),
                    ]
                ),
                nullable=True,
            ),
            StructField("note", StringType(), nullable=True, metadata={"user.tag": "keep-me", "num": 7}),
        ]
    )
    spark.createDataFrame([(1, (10, "init"), "seeded")], schema=append_schema).write.format("delta").mode(
        "append"
    ).option("mergeSchema", "true").save(str(target))


@given(parsers.parse("overwrite external Unity Catalog Delta table {table_name} with mergeSchema subset"))
def overwrite_external_unity_delta_table_with_merge_schema_subset(
    table_name: str,
    spark: SparkSession,
) -> None:
    subset_schema = StructType(
        [
            StructField("id", IntegerType(), nullable=False),
            StructField(
                "s",
                StructType([StructField("A", IntegerType(), nullable=False)]),
                nullable=False,
            ),
        ]
    )
    spark.createDataFrame([(10, (99,))], schema=subset_schema).write.format("delta").mode("overwrite").option(
        "mergeSchema", "true"
    ).saveAsTable(table_name)
    spark.sql(f"SELECT id, s.a, s.b, note FROM {table_name}").collect()  # noqa: S608


@then(parsers.parse("Unity Catalog table {table_name} preserves user field metadata on column {column_name}"))
def unity_table_preserves_user_field_metadata(
    table_name: str,
    column_name: str,
    spark: SparkSession,
) -> None:
    field_meta = spark.table(table_name).schema[column_name].metadata
    assert field_meta.get("user.tag") == "keep-me", f"expected user.tag='keep-me', got {field_meta!r}"
    assert field_meta.get("num") == 7, f"expected num=7, got {field_meta!r}"
