# SPDX-License-Identifier: Apache-2.0

"""Shared lightweight HTTP fault-injection proxy and local helpers over real OSS Unity Catalog."""

from __future__ import annotations

import contextlib
import json
import socket
import threading
import time
import uuid
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, quote, unquote, urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
import requests

if TYPE_CHECKING:
    from collections.abc import Callable


@dataclass
class RecordedRequest:
    route_tag: str
    method: str
    rel_path: str
    user_agent: str | None
    body: bytes
    authorization: str | None = None
    headers: dict[str, str] = field(default_factory=dict)
    status: int | None = None


@dataclass
class FaultRule:
    """One-shot or multi-shot HTTP fault rule matched by ``(route_tag, method, path_predicate)``."""

    route_tag: str
    method: str
    path_predicate: Callable[[str], bool]
    action: str  # "respond" | "drop_tcp" | "partial_body" | "forward_then_respond" | "before_forward" | "response_transform"
    status: int = 500
    body: bytes = b""
    headers: dict[str, str] = field(default_factory=dict)
    callback: Callable[[], None] | None = None
    request_callback: Callable[[RecordedRequest], None] | None = None
    response_transform: (
        Callable[[RecordedRequest, int, dict[str, str], bytes], tuple[int, dict[str, str], bytes]] | None
    ) = None
    response_factory: Callable[[RecordedRequest], tuple[int, dict[str, str], bytes]] | None = None
    delay_seconds: float = 0.0
    declared_content_length: int | None = None
    remaining: int | None = 1  # None => sticky until reset()


def delta_error_bytes(error_type: str, code: int, message: str) -> bytes:
    return json.dumps({"error": {"message": message, "type": error_type, "code": code}}).encode("utf-8")


class UnityFaultProxy:
    """Thin HTTP reverse proxy over real OSS Unity Catalog with deterministic fault injection.

    Forwards every ``/api/2.1/unity-catalog/...`` request to the real Unity Catalog container
    (with optional route-tag prefixes so multiple Sail catalogs share one proxy), and optionally
    serves a minimal ``/oidc/v1/token`` OAuth token endpoint at the root origin for workspace
    OAuth tests.
    """

    _API_PREFIX = "/api/2.1/unity-catalog"

    def __init__(self, upstream_rest_url: str) -> None:
        self._upstream = upstream_rest_url.rstrip("/")
        self._lock = threading.Lock()
        self._rules: list[FaultRule] = []
        self._records: list[RecordedRequest] = []
        self._oauth_tokens: list[tuple[str, int]] = []
        self._oauth_requests: list[dict[str, Any]] = []

        upstream = self._upstream
        api_prefix = self._API_PREFIX
        set_record_status = self._set_record_status
        pop_oauth_token = self._pop_oauth_token
        record_and_pop_rule = self._record_and_pop_rule

        class _Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                del format, args

            def _read_body(self) -> bytes:
                length = int(self.headers.get("Content-Length", "0"))
                return self.rfile.read(length) if length > 0 else b""

            def _send_synthetic(
                self,
                status: int,
                body: bytes,
                headers: dict[str, str],
                record: RecordedRequest | None = None,
            ) -> None:
                if record is not None:
                    set_record_status(record, status)
                self.send_response(status)
                if not any(k.lower() == "content-type" for k in headers):
                    self.send_header("Content-Type", "application/json")
                for key, value in headers.items():
                    if key.lower() in ("content-length", "transfer-encoding", "connection"):
                        continue
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "close")
                self.end_headers()
                if body:
                    self.wfile.write(body)
                self.close_connection = True

            def _send_partial_body(
                self,
                status: int,
                body: bytes,
                declared_length: int,
                headers: dict[str, str],
                record: RecordedRequest | None = None,
            ) -> None:
                if record is not None:
                    set_record_status(record, status)
                self.send_response(status)
                if not any(k.lower() == "content-type" for k in headers):
                    self.send_header("Content-Type", "application/json")
                for key, value in headers.items():
                    if key.lower() in ("content-length", "transfer-encoding", "connection"):
                        continue
                    self.send_header(key, value)
                self.send_header("Content-Length", str(declared_length))
                self.send_header("Connection", "close")
                self.end_headers()
                if body:
                    self.wfile.write(body)
                self.wfile.flush()
                self.close_connection = True
                with contextlib.suppress(OSError):
                    self.connection.shutdown(socket.SHUT_RDWR)

            def _forward(self, method: str, rel_path: str, req_body: bytes) -> requests.Response:
                forward_headers = {
                    k: v
                    for k, v in self.headers.items()
                    if k.lower() not in ("host", "content-length", "connection", "transfer-encoding")
                }
                return requests.request(
                    method=method,
                    url=f"{upstream}{rel_path}",
                    headers=forward_headers,
                    data=req_body if req_body else None,
                    timeout=30,
                )

            def _write_upstream_response(
                self,
                upstream_resp: requests.Response,
                record: RecordedRequest | None = None,
            ) -> None:
                payload = upstream_resp.content
                if record is not None:
                    set_record_status(record, upstream_resp.status_code)
                self.send_response(upstream_resp.status_code)
                for key, value in upstream_resp.headers.items():
                    if key.lower() in ("transfer-encoding", "connection", "content-length", "content-encoding"):
                        continue
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(payload)))
                self.send_header("Connection", "close")
                self.end_headers()
                if payload:
                    self.wfile.write(payload)
                self.close_connection = True

            def _run_callbacks(self, rule: FaultRule, record: RecordedRequest) -> None:
                if rule.callback is not None:
                    rule.callback()
                if rule.request_callback is not None:
                    rule.request_callback(record)

            def _handle_oauth_token(
                self, req_body: bytes, lower_headers: dict[str, str], record: RecordedRequest
            ) -> None:
                parsed_form = {
                    k: v[0] if len(v) == 1 else v
                    for k, v in parse_qs(req_body.decode("utf-8", errors="replace")).items()
                }
                token_pair = pop_oauth_token(parsed_form, lower_headers)
                if token_pair is None:
                    self._send_synthetic(401, b'{"error":"invalid_client"}', {}, record)
                    return
                access_token, expires_in = token_pair
                payload = json.dumps(
                    {
                        "access_token": access_token,
                        "token_type": "Bearer",
                        "expires_in": expires_in,
                    }
                ).encode("utf-8")
                self._send_synthetic(200, payload, {}, record)

            def _handle(self, method: str) -> None:
                req_body = self._read_body()
                parsed = urlsplit(self.path)
                raw_path = parsed.path
                query = f"?{parsed.query}" if parsed.query else ""
                lower_headers = {k.lower(): v for k, v in self.headers.items()}

                marker = api_prefix
                idx = raw_path.find(marker)
                is_uc_path = idx >= 0
                if is_uc_path:
                    route_tag = raw_path[:idx].strip("/")
                    raw_rel_path = raw_path[idx + len(marker) :] + query
                    rel_path = unquote(raw_path[idx + len(marker) :]) + query
                else:
                    route_tag = ""
                    raw_rel_path = raw_path + query
                    rel_path = unquote(raw_path) + query

                record = RecordedRequest(
                    route_tag=route_tag,
                    method=method,
                    rel_path=rel_path,
                    user_agent=self.headers.get("User-Agent"),
                    authorization=self.headers.get("Authorization"),
                    headers=lower_headers,
                    body=req_body,
                )
                rule = record_and_pop_rule(record)

                if rule is None:
                    if not is_uc_path:
                        if method == "POST" and raw_path == "/oidc/v1/token":
                            self._handle_oauth_token(req_body, lower_headers, record)
                            return
                        self._send_synthetic(404, b'{"error":"invalid proxy prefix"}', {}, record)
                        return
                    self._write_upstream_response(self._forward(method, raw_rel_path, req_body), record)
                    return

                if rule.delay_seconds > 0:
                    time.sleep(rule.delay_seconds)

                if rule.action == "drop_tcp":
                    self.close_connection = True
                    with contextlib.suppress(OSError):
                        self.connection.shutdown(socket.SHUT_RDWR)
                    return
                if rule.action == "partial_body":
                    self._run_callbacks(rule, record)
                    declared = rule.declared_content_length or (len(rule.body) + 256)
                    self._send_partial_body(rule.status, rule.body, declared, rule.headers, record)
                    return
                if rule.action == "respond":
                    self._run_callbacks(rule, record)
                    if rule.response_factory is not None:
                        status, out_hdrs, out_body = rule.response_factory(record)
                        self._send_synthetic(status, out_body, out_hdrs, record)
                    else:
                        self._send_synthetic(rule.status, rule.body, rule.headers, record)
                    return
                if not is_uc_path:
                    self._send_synthetic(404, b'{"error":"cannot forward non-uc path"}', {}, record)
                    return
                if rule.action == "forward_then_respond":
                    upstream_resp = self._forward(method, raw_rel_path, req_body)
                    upstream_resp.raise_for_status()
                    self._run_callbacks(rule, record)
                    self._send_synthetic(rule.status, rule.body, rule.headers, record)
                    return
                if rule.action == "before_forward":
                    self._run_callbacks(rule, record)
                    upstream_resp = self._forward(method, raw_rel_path, req_body)
                    if rule.response_transform is not None:
                        hdrs = {
                            k: v
                            for k, v in upstream_resp.headers.items()
                            if k.lower()
                            not in ("transfer-encoding", "connection", "content-length", "content-encoding")
                        }
                        status, out_hdrs, out_body = rule.response_transform(
                            record, upstream_resp.status_code, hdrs, upstream_resp.content
                        )
                        self._send_synthetic(status, out_body, out_hdrs, record)
                        return
                    self._write_upstream_response(upstream_resp, record)
                    return
                if rule.action == "response_transform":
                    self._run_callbacks(rule, record)
                    upstream_resp = self._forward(method, raw_rel_path, req_body)
                    hdrs = {
                        k: v
                        for k, v in upstream_resp.headers.items()
                        if k.lower() not in ("transfer-encoding", "connection", "content-length", "content-encoding")
                    }
                    assert rule.response_transform is not None
                    status, out_hdrs, out_body = rule.response_transform(
                        record, upstream_resp.status_code, hdrs, upstream_resp.content
                    )
                    self._send_synthetic(status, out_body, out_hdrs, record)
                    return
                self._write_upstream_response(self._forward(method, raw_rel_path, req_body), record)

            def do_GET(self) -> None:
                self._handle("GET")

            def do_HEAD(self) -> None:
                self._handle("HEAD")

            def do_POST(self) -> None:
                self._handle("POST")

            def do_PUT(self) -> None:
                self._handle("PUT")

            def do_PATCH(self) -> None:
                self._handle("PATCH")

            def do_DELETE(self) -> None:
                self._handle("DELETE")

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self._server.daemon_threads = True
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    @property
    def port(self) -> int:
        return int(self._server.server_address[1])

    @property
    def origin_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def url_for(self, route_tag: str = "") -> str:
        if not route_tag:
            return f"http://127.0.0.1:{self.port}{self._API_PREFIX}"
        return f"http://127.0.0.1:{self.port}/{route_tag}{self._API_PREFIX}"

    def _set_record_status(self, record: RecordedRequest, status: int) -> None:
        with self._lock:
            record.status = status

    def _record_and_pop_rule(self, record: RecordedRequest) -> FaultRule | None:
        with self._lock:
            self._records.append(record)
            for idx, rule in enumerate(self._rules):
                if (
                    rule.route_tag == record.route_tag
                    and rule.method in ("*", record.method)
                    and rule.path_predicate(record.rel_path)
                ):
                    if rule.remaining is not None:
                        rule.remaining -= 1
                        if rule.remaining <= 0:
                            self._rules.pop(idx)
                    return rule
            return None

    def enqueue_oauth_tokens(self, tokens: list[tuple[str, int]]) -> None:
        with self._lock:
            self._oauth_tokens = list(tokens)

    def _pop_oauth_token(
        self,
        form: dict[str, Any],
        headers: dict[str, str],
    ) -> tuple[str, int] | None:
        with self._lock:
            self._oauth_requests.append({"form": form, "headers": headers})
            if not self._oauth_tokens:
                return None
            if len(self._oauth_tokens) > 1:
                return self._oauth_tokens.pop(0)
            return self._oauth_tokens[0]

    def oauth_requests(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._oauth_requests)

    def add_rule(self, rule: FaultRule) -> None:
        with self._lock:
            self._rules.append(rule)

    def reset(self) -> None:
        with self._lock:
            self._rules.clear()
            self._records.clear()
            self._oauth_tokens.clear()
            self._oauth_requests.clear()

    def clear_records(self) -> None:
        with self._lock:
            self._records.clear()

    def records(self, route_tag: str | None = None) -> list[RecordedRequest]:
        with self._lock:
            if route_tag is None:
                return list(self._records)
            return [r for r in self._records if r.route_tag == route_tag]

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


def create_uc_catalog(unity_rest_url: str, name: str, storage_root: Path) -> None:
    """Create a real Unity Catalog catalog with a dedicated storage root."""
    storage_root.mkdir(parents=True, exist_ok=True)
    resp = requests.post(
        f"{unity_rest_url}/catalogs",
        json={"name": name, "comment": f"test catalog {name}", "storage_root": str(storage_root)},
        timeout=10,
    )
    resp.raise_for_status()


def delete_uc_catalog(unity_rest_url: str, name: str) -> None:
    """Delete a test Unity Catalog catalog forcefully if present."""
    resp = requests.delete(
        f"{unity_rest_url}/catalogs/{quote(name, safe='')}?force=true",
        timeout=10,
    )
    if resp.status_code != requests.codes.not_found:
        resp.raise_for_status()


def create_uc_schema(unity_rest_url: str, catalog: str, schema: str) -> None:
    """Create a real schema inside ``catalog`` via Unity Catalog REST API."""
    resp = requests.post(
        f"{unity_rest_url}/schemas",
        json={"name": schema, "catalog_name": catalog},
        timeout=10,
    )
    resp.raise_for_status()


def table_api_column(name: str, type_name: str, position: int) -> dict[str, Any]:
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


def write_local_delta_v0(
    location: Path,
    *,
    fields: list[dict[str, Any]],
    table_id: str | None = None,
    catalog_managed: bool = True,
    protocol: dict[str, Any] | None = None,
    configuration: dict[str, str] | None = None,
    partition_columns: list[str] | None = None,
    initial_rows: dict[str, list[Any]] | None = None,
    data_schema: pa.Schema | None = None,
) -> int:
    """Write a local version-0 Delta log (and optional initial Parquet file) under ``location``."""
    timestamp = int(time.time() * 1000)
    if protocol is None:
        if catalog_managed:
            protocol = {
                "minReaderVersion": 3,
                "minWriterVersion": 7,
                "readerFeatures": ["catalogManaged", "vacuumProtocolCheck"],
                "writerFeatures": [
                    "appendOnly",
                    "invariants",
                    "catalogManaged",
                    "inCommitTimestamp",
                    "vacuumProtocolCheck",
                ],
            }
        else:
            protocol = {"minReaderVersion": 1, "minWriterVersion": 2}
    config: dict[str, str] = {}
    if catalog_managed:
        config["delta.feature.catalogManaged"] = "supported"
        config["delta.enableInCommitTimestamps"] = "true"
    if table_id is not None:
        config["io.unitycatalog.tableId"] = table_id
    if configuration:
        config.update(configuration)

    commit_info: dict[str, Any] = {
        "timestamp": timestamp,
        "operation": "CREATE TABLE",
        "operationParameters": {},
        "isolationLevel": "Serializable",
        "isBlindAppend": True,
        "engineInfo": "sail-unity-catalog-test",
        "txnId": str(uuid.uuid4()),
    }
    if catalog_managed:
        commit_info["inCommitTimestamp"] = timestamp

    actions: list[dict[str, Any]] = [
        {"commitInfo": commit_info},
        {"protocol": protocol},
        {
            "metaData": {
                "id": str(uuid.uuid4()),
                "format": {"provider": "parquet", "options": {}},
                "schemaString": json.dumps({"type": "struct", "fields": fields}, separators=(",", ":")),
                "partitionColumns": list(partition_columns or []),
                "configuration": config,
                "createdTime": timestamp,
            }
        },
    ]
    location.mkdir(parents=True, exist_ok=True)
    if initial_rows is not None:
        fname = f"part-v0-{uuid.uuid4().hex[:8]}.parquet"
        tbl = pa.table(initial_rows, schema=data_schema) if data_schema is not None else pa.table(initial_rows)
        pq.write_table(tbl, location / fname)
        size = (location / fname).stat().st_size
        num_rows = len(next(iter(initial_rows.values()))) if initial_rows else 0
        actions.append(
            {
                "add": {
                    "path": fname,
                    "partitionValues": {},
                    "size": size,
                    "modificationTime": timestamp,
                    "dataChange": True,
                    "stats": json.dumps({"numRecords": num_rows}),
                }
            }
        )

    log_dir = location / "_delta_log"
    log_dir.mkdir(parents=True, exist_ok=True)
    with (log_dir / "00000000000000000000.json").open("w", encoding="utf-8") as f:
        for action in actions:
            f.write(json.dumps(action, separators=(",", ":")))
            f.write("\n")
    return timestamp


def seed_delta_v1_table_with_rows(
    unity_rest_url: str,
    catalog: str,
    schema: str,
    table: str,
    rows: dict[str, list[Any]],
    *,
    fields: list[dict[str, Any]] | None = None,
    data_schema: pa.Schema | None = None,
) -> tuple[Path, str]:
    """Create a real catalog-managed Delta table via `/delta/v1` REST API (leaving Sail's catalog cache cold)."""
    if fields is None:
        fields = [
            {"name": "id", "type": "integer", "nullable": True, "metadata": {}},
            {"name": "val", "type": "string", "nullable": True, "metadata": {}},
        ]
    if data_schema is None:
        data_schema = pa.schema([("id", pa.int32()), ("val", pa.string())])

    schema_url = f"{unity_rest_url}/delta/v1/catalogs/{quote(catalog, safe='')}/schemas/{quote(schema, safe='')}"
    staging_resp = requests.post(f"{schema_url}/staging-tables", json={"name": table}, timeout=10)
    staging_resp.raise_for_status()
    staged = staging_resp.json()
    table_id = staged["table-id"]
    staging_location = staged["location"]
    required_protocol = staged["required-protocol"]
    reader_features = sorted(required_protocol.get("reader-features") or [])
    writer_features = sorted(required_protocol.get("writer-features") or [])
    properties = {k: v for k, v in (staged.get("required-properties") or {}).items() if v is not None}
    properties["io.unitycatalog.tableId"] = table_id

    parsed = urlsplit(staging_location)
    local_path = Path(unquote(parsed.path)) if parsed.scheme == "file" else Path(staging_location)
    timestamp = write_local_delta_v0(
        local_path,
        fields=fields,
        table_id=table_id,
        catalog_managed=True,
        protocol={
            "minReaderVersion": required_protocol["min-reader-version"],
            "minWriterVersion": required_protocol["min-writer-version"],
            "readerFeatures": reader_features,
            "writerFeatures": writer_features,
        },
        configuration=properties,
        initial_rows=rows,
        data_schema=data_schema,
    )
    create_resp = requests.post(
        f"{schema_url}/tables",
        json={
            "name": table,
            "location": staging_location,
            "table-type": "MANAGED",
            "columns": {"type": "struct", "fields": fields},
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
    create_resp.raise_for_status()
    return local_path, table_id
