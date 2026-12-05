# SPDX-License-Identifier: Apache-2.0

"""Shared helpers for Docker-free Unity Catalog HTTP + CloudHttpHarness tests."""

from __future__ import annotations

import io
import json
import time
import urllib.parse
import uuid
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq

from pysail.testing._dev.http_catalog_harness import parse_storage_uri

if TYPE_CHECKING:
    from pysail.testing._dev.cloud_http_harness import CloudHttpHarness


def future_ms(delta_ms: int = 3_600_000) -> int:
    return int(time.time() * 1000) + delta_ms


def parquet_bytes(data: dict[str, list[Any]], schema: pa.Schema | None = None) -> bytes:
    """Serialize an in-memory PyArrow table to Parquet bytes."""
    tbl = pa.table(data, schema=schema) if schema is not None else pa.table(data)
    buf = io.BytesIO()
    pq.write_table(tbl, buf)
    return buf.getvalue()


def delta_schema_json(fields: list[dict[str, Any]]) -> str:
    return json.dumps({"type": "struct", "fields": fields}, separators=(",", ":"))


def put_delta_commit_bytes(
    cloud: CloudHttpHarness,
    location: str,
    rel_log_path: str,
    actions: list[dict[str, Any]],
    *,
    trailing_newline: bool = True,
) -> bytes:
    """Write a JSONL Delta commit (published or staged) into ``CloudHttpHarness``."""
    bucket, key_prefix = parse_storage_uri(location)
    key_prefix = urllib.parse.unquote(key_prefix)
    sep = "\n"
    text = sep.join(json.dumps(a, separators=(",", ":")) for a in actions)
    if trailing_newline:
        text += "\n"
    raw = text.encode("utf-8")
    full_key = f"{key_prefix.rstrip('/')}/_delta_log/{rel_log_path.lstrip('/')}"
    cloud.put_object(bucket, full_key, raw, content_type="application/json")
    return raw


def put_delta_data_file(
    cloud: CloudHttpHarness,
    location: str,
    rel_path: str,
    data: dict[str, list[Any]],
    *,
    schema: pa.Schema | None = None,
) -> int:
    """Write a Parquet data file under ``location/rel_path`` and return its byte size."""
    bucket, key_prefix = parse_storage_uri(location)
    key_prefix = urllib.parse.unquote(key_prefix)
    raw = parquet_bytes(data, schema=schema)
    full_key = f"{key_prefix.rstrip('/')}/{rel_path.lstrip('/')}"
    cloud.put_object(bucket, full_key, raw, content_type="application/octet-stream")
    return len(raw)


def read_s3_delta_commits(cloud: CloudHttpHarness, location: str) -> dict[int, list[dict[str, Any]]]:
    """Read all published numeric JSON commits from ``location/_delta_log/``."""
    bucket, key_prefix = parse_storage_uri(location)
    key_prefix = urllib.parse.unquote(key_prefix)
    log_prefix = f"{key_prefix.rstrip('/')}/_delta_log/"
    commits: dict[int, list[dict[str, Any]]] = {}
    for key in cloud.list_keys(bucket, log_prefix):
        rel = key[len(log_prefix) :]
        if "/" not in rel and rel.endswith(".json"):
            stem = rel[:-5]
            if stem.isdigit():
                raw = cloud.get_object(bucket, key)
                assert raw is not None
                commits[int(stem)] = [json.loads(line) for line in raw.decode("utf-8").splitlines() if line.strip()]
    return commits


def list_s3_staged_commits(cloud: CloudHttpHarness, location: str) -> list[str]:
    """List staged commit filenames under ``location/_delta_log/_staged_commits/``."""
    bucket, key_prefix = parse_storage_uri(location)
    key_prefix = urllib.parse.unquote(key_prefix)
    staged_prefix = f"{key_prefix.rstrip('/')}/_delta_log/_staged_commits/"
    return [key[len(staged_prefix) :] for key in cloud.list_keys(bucket, staged_prefix)]


def seed_s3_delta_v0(
    cloud: CloudHttpHarness,
    location: str,
    *,
    fields: list[dict[str, Any]] | None = None,
    catalog_managed: bool = True,
    table_id: str | None = None,
    extra_config: dict[str, str] | None = None,
    partition_columns: list[str] | None = None,
    reader_features: list[str] | None = None,
    writer_features: list[str] | None = None,
    in_commit_timestamp: int = 1_700_000_000_000,
    initial_rows: dict[str, list[Any]] | None = None,
    data_schema: pa.Schema | None = None,
    comment: str | None = None,
) -> bytes:
    """Seed a valid v0 Delta log (and optional initial data file) in ``CloudHttpHarness``."""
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
        protocol = {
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
    if comment is not None:
        meta["description"] = comment

    commit_info: dict[str, Any] = {
        "timestamp": in_commit_timestamp,
        "operation": "CREATE TABLE",
        "isBlindAppend": True,
    }
    if catalog_managed:
        commit_info["inCommitTimestamp"] = in_commit_timestamp

    actions: list[dict[str, Any]] = [
        {"commitInfo": commit_info},
        {"protocol": protocol},
        {"metaData": meta},
    ]
    if initial_rows is not None:
        fname = f"part-v0-{uuid.uuid4().hex[:8]}.parquet"
        size = put_delta_data_file(cloud, location, fname, initial_rows, schema=data_schema)
        num_rows = len(next(iter(initial_rows.values()))) if initial_rows else 0
        actions.append(
            {
                "add": {
                    "path": fname,
                    "partitionValues": {},
                    "size": size,
                    "modificationTime": in_commit_timestamp,
                    "dataChange": True,
                    "stats": json.dumps({"numRecords": num_rows}),
                }
            }
        )
    return put_delta_commit_bytes(cloud, location, "00000000000000000000.json", actions)


def seed_s3_staged_commit(
    cloud: CloudHttpHarness,
    location: str,
    version: int,
    *,
    rows: dict[str, list[Any]] | None = None,
    data_schema: pa.Schema | None = None,
    in_commit_timestamp: int | None = None,
    extra_actions: list[dict[str, Any]] | None = None,
    commit_uuid: str | None = None,
    file_name_override: str | None = None,
    txn_id: str | None = None,
) -> tuple[str, int, int, bytes]:
    """Write a staged commit JSON file under ``_delta_log/_staged_commits/`` and return
    ``(file_name, file_size, in_commit_timestamp, raw_bytes)``."""
    ts = in_commit_timestamp if in_commit_timestamp is not None else (1_700_000_000_000 + version * 10_000)
    commit_info: dict[str, Any] = {
        "timestamp": ts,
        "inCommitTimestamp": ts,
        "operation": "WRITE",
        "isBlindAppend": True,
    }
    if txn_id is not None:
        commit_info["txnId"] = txn_id
    actions: list[dict[str, Any]] = [{"commitInfo": commit_info}]
    if extra_actions:
        actions.extend(extra_actions)
    if rows is not None:
        data_name = f"part-v{version}-{uuid.uuid4().hex[:8]}.parquet"
        size = put_delta_data_file(cloud, location, data_name, rows, schema=data_schema)
        num_rows = len(next(iter(rows.values()))) if rows else 0
        actions.append(
            {
                "add": {
                    "path": data_name,
                    "partitionValues": {},
                    "size": size,
                    "modificationTime": ts,
                    "dataChange": True,
                    "stats": json.dumps({"numRecords": num_rows}),
                }
            }
        )
    cid = commit_uuid or str(uuid.uuid4())
    file_name = file_name_override or f"{version:020d}.{cid}.json"
    raw = put_delta_commit_bytes(cloud, location, f"_staged_commits/{file_name}", actions)
    return file_name, len(raw), ts, raw
