# SPDX-License-Identifier: Apache-2.0

"""Shared helpers for writing genuine Delta Lake logs and Parquet files to real cloud stores."""

from __future__ import annotations

import io
import json
import time
import uuid
from typing import TYPE_CHECKING, Any
from urllib.parse import unquote, urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
import requests

from pysail.testing._dev.containers.unity_defaults import DEFAULT_CATALOG

if TYPE_CHECKING:
    from collections.abc import Callable

SCHEMA_ID_VAL = pa.schema([("id", pa.int32()), ("val", pa.string())])


def future_ms(delta_ms: int = 3_600_000) -> int:
    return int(time.time() * 1000) + delta_ms


def parse_bucket_prefix(location: str) -> tuple[str, str]:
    """Return ``(bucket, decoded_prefix)`` for ``s3://``, ``gs://``, or ``abfss://`` locations."""
    parsed = urlsplit(location)
    bucket = parsed.username or parsed.hostname or ""
    prefix = unquote(parsed.path).strip("/")
    return bucket, prefix


def parquet_bytes(data: dict[str, list[Any]], schema: pa.Schema | None = None) -> bytes:
    """Serialize an in-memory PyArrow table to Parquet bytes."""
    table = pa.table(data, schema=schema) if schema is not None else pa.table(data)
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def delta_schema_json(fields: list[dict[str, Any]]) -> str:
    return json.dumps({"type": "struct", "fields": fields}, separators=(",", ":"))


def encode_delta_actions(actions: list[dict[str, Any]]) -> bytes:
    return ("\n".join(json.dumps(action, separators=(",", ":")) for action in actions) + "\n").encode("utf-8")


def build_delta_v0_files(
    *,
    fields: list[dict[str, Any]] | None = None,
    catalog_managed: bool = False,
    table_id: str | None = None,
    extra_config: dict[str, str] | None = None,
    partition_columns: list[str] | None = None,
    reader_features: list[str] | None = None,
    writer_features: list[str] | None = None,
    in_commit_timestamp: int = 1_700_000_000_000,
    initial_rows: dict[str, list[Any]] | None = None,
    data_schema: pa.Schema | None = None,
) -> list[tuple[str, bytes]]:
    """Build relative ``(path, bytes)`` objects for a valid Delta Lake v0 table."""
    if fields is None:
        fields = [
            {"name": "id", "type": "integer", "nullable": True, "metadata": {}},
            {"name": "val", "type": "string", "nullable": True, "metadata": {}},
        ]
    config: dict[str, str] = {}
    if catalog_managed:
        config["delta.feature.catalogManaged"] = "supported"
        config["delta.enableInCommitTimestamps"] = "true"
        r_feats = list(reader_features) if reader_features is not None else ["catalogManaged", "vacuumProtocolCheck"]
        w_feats = (
            list(writer_features)
            if writer_features is not None
            else ["appendOnly", "invariants", "catalogManaged", "inCommitTimestamp", "vacuumProtocolCheck"]
        )
        protocol: dict[str, Any] = {
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": r_feats,
            "writerFeatures": w_feats,
        }
    else:
        protocol = {"minReaderVersion": 1, "minWriterVersion": 2}
        if reader_features or writer_features:
            protocol = {
                "minReaderVersion": 3,
                "minWriterVersion": 7,
                "readerFeatures": list(reader_features or []),
                "writerFeatures": list(writer_features or []),
            }
    if table_id is not None:
        config["io.unitycatalog.tableId"] = table_id
    if extra_config:
        config.update(extra_config)

    meta: dict[str, Any] = {
        "id": str(uuid.uuid4()),
        "format": {"provider": "parquet", "options": {}},
        "schemaString": delta_schema_json(fields),
        "partitionColumns": list(partition_columns or []),
        "configuration": config,
        "createdTime": in_commit_timestamp,
    }
    commit_info: dict[str, Any] = {
        "timestamp": in_commit_timestamp,
        "operation": "CREATE TABLE",
        "isBlindAppend": True,
    }
    if catalog_managed:
        commit_info["inCommitTimestamp"] = in_commit_timestamp

    files: list[tuple[str, bytes]] = []
    actions: list[dict[str, Any]] = [
        {"commitInfo": commit_info},
        {"protocol": protocol},
        {"metaData": meta},
    ]
    if initial_rows is not None:
        fname = f"part-v0-{uuid.uuid4().hex[:8]}.parquet"
        raw_pq = parquet_bytes(initial_rows, schema=data_schema)
        files.append((fname, raw_pq))
        num_rows = len(next(iter(initial_rows.values()))) if initial_rows else 0
        actions.append(
            {
                "add": {
                    "path": fname,
                    "partitionValues": {},
                    "size": len(raw_pq),
                    "modificationTime": in_commit_timestamp,
                    "dataChange": True,
                    "stats": json.dumps({"numRecords": num_rows}),
                }
            }
        )
    files.append(("_delta_log/00000000000000000000.json", encode_delta_actions(actions)))
    return files


def build_staged_commit_files(
    version: int,
    *,
    rows: dict[str, list[Any]],
    data_schema: pa.Schema | None = None,
    in_commit_timestamp: int | None = None,
) -> tuple[str, int, int, list[tuple[str, bytes]]]:
    """Build relative ``(path, bytes)`` objects for a staged Delta commit and its Parquet file."""
    ts = in_commit_timestamp if in_commit_timestamp is not None else int(time.time() * 1000) + version * 10_000
    data_name = f"part-v{version}-{uuid.uuid4().hex[:8]}.parquet"
    raw_pq = parquet_bytes(rows, schema=data_schema)
    num_rows = len(next(iter(rows.values()))) if rows else 0
    actions: list[dict[str, Any]] = [
        {
            "commitInfo": {
                "timestamp": ts,
                "inCommitTimestamp": ts,
                "operation": "WRITE",
                "isBlindAppend": True,
            }
        },
        {
            "add": {
                "path": data_name,
                "partitionValues": {},
                "size": len(raw_pq),
                "modificationTime": ts,
                "dataChange": True,
                "stats": json.dumps({"numRecords": num_rows}),
            }
        },
    ]
    commit_name = f"{version:020d}.{uuid.uuid4()}.json"
    raw_commit = encode_delta_actions(actions)
    files = [
        (data_name, raw_pq),
        (f"_delta_log/_staged_commits/{commit_name}", raw_commit),
    ]
    return commit_name, len(raw_commit), ts, files


def upload_files(put_fn: Callable[[str, bytes], None], prefix: str, files: list[tuple[str, bytes]]) -> None:
    """Upload relative ``(path, bytes)`` entries beneath ``prefix`` using ``put_fn(full_key, data)``."""
    base = prefix.strip("/")
    for rel_path, data in files:
        full_key = f"{base}/{rel_path.lstrip('/')}" if base else rel_path.lstrip("/")
        put_fn(full_key, data)


def unity_column(name: str, type_name: str, position: int) -> dict[str, Any]:
    """Build a Unity Catalog Table API column entry with a Spark StructField ``type_json``."""
    type_text = type_name.lower()
    spark_type = "integer" if type_name == "INT" else type_text
    return {
        "name": name,
        "type_name": type_name,
        "type_text": type_text,
        "type_json": json.dumps(
            {"name": name, "type": spark_type, "nullable": True, "metadata": {}},
            separators=(",", ":"),
        ),
        "nullable": True,
        "position": position,
    }


def create_unity_catalog(unity_url: str, name: str, storage_root: str) -> None:
    """Create a real catalog in OSS Unity Catalog via ``POST /catalogs``."""
    resp = requests.post(
        f"{unity_url}/catalogs",
        json={"name": name, "storage_root": storage_root},
        timeout=30,
    )
    if resp.status_code == requests.codes.conflict:
        return
    if not resp.ok:
        msg = f"POST {unity_url}/catalogs failed ({resp.status_code}) for {name} ({storage_root}): {resp.text}"
        raise RuntimeError(msg)


def stage_unity_table(
    unity_url: str,
    schema: str,
    table: str,
    *,
    catalog: str = DEFAULT_CATALOG,
) -> tuple[str, str]:
    """Allocate a real managed staging table in OSS Unity Catalog via ``POST /staging-tables``."""
    resp = requests.post(
        f"{unity_url}/staging-tables",
        json={"name": table, "catalog_name": catalog, "schema_name": schema},
        timeout=30,
    )
    if not resp.ok:
        msg = f"POST {unity_url}/staging-tables failed ({resp.status_code}) for {catalog}.{schema}.{table}: {resp.text}"
        raise RuntimeError(msg)
    data = resp.json()
    return str(data["id"]), str(data["staging_location"])


def finalize_unity_managed_delta_table(
    unity_url: str,
    schema: str,
    table: str,
    table_id: str,
    staging_location: str,
    *,
    catalog: str = DEFAULT_CATALOG,
    columns: list[dict[str, Any]] | None = None,
    extra_properties: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Finalize a real MANAGED Delta table in OSS Unity Catalog via ``POST /tables``."""
    properties: dict[str, str] = {"io.unitycatalog.tableId": table_id}
    if extra_properties:
        properties.update(extra_properties)
    payload: dict[str, Any] = {
        "name": table,
        "catalog_name": catalog,
        "schema_name": schema,
        "table_type": "MANAGED",
        "data_source_format": "DELTA",
        "storage_location": staging_location,
        "columns": columns if columns is not None else [unity_column("id", "INT", 0), unity_column("val", "STRING", 1)],
        "properties": properties,
    }
    resp = requests.post(f"{unity_url}/tables", json=payload, timeout=30)
    if not resp.ok:
        msg = f"POST {unity_url}/tables (MANAGED) failed ({resp.status_code}) for {staging_location}: {resp.text}"
        raise RuntimeError(msg)
    return resp.json()


def rewrite_table_location(data: dict[str, Any], new_location: str) -> dict[str, Any]:
    """Rewrite table location in both Unity Table API and Delta REST API load_table JSON payloads."""
    if "storage_location" in data:
        data["storage_location"] = new_location
    metadata = data.get("metadata")
    if isinstance(metadata, dict) and "location" in metadata:
        metadata["location"] = new_location
    return data


def create_unity_schema(unity_url: str, schema: str, *, catalog: str = DEFAULT_CATALOG) -> None:
    resp = requests.post(
        f"{unity_url}/schemas",
        json={"name": schema, "catalog_name": catalog},
        timeout=30,
    )
    if resp.status_code != requests.codes.conflict:
        resp.raise_for_status()
