# SPDX-License-Identifier: Apache-2.0

"""Docker-free stdlib HTTP catalog harness for Iceberg REST (and future UC/Delta REST).

Provides ``BaseHttpCatalogServer`` (reusable request recording, fault injection, and raw
connection-drop hooks) and ``IcebergRestHttpHarness`` (full in-memory Iceberg REST catalog
server backed by ``CloudHttpHarness`` for real metadata/manifest/Parquet storage I/O).
"""

from __future__ import annotations

import copy
import json
import threading
import time
import urllib.parse
import uuid
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable
    from typing import Protocol, Self

    from pysail.testing._dev.cloud_http_harness import CloudHttpHarness

    class VendResolver(Protocol):
        def __call__(
            self,
            location: str,
            call_idx: int,
            *,
            is_refresh: bool,
        ) -> tuple[dict[str, str], list[dict[str, Any]]]: ...


_FORMAT_VERSION_V3 = 3

ACCESS_DELEGATION_HEADER = "x-iceberg-access-delegation"
LOAD_CREDENTIALS_ENDPOINT = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials"
LOAD_TABLE_ENDPOINT = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}"
DEFAULT_ENDPOINTS: tuple[str, ...] = (
    "GET /v1/{prefix}/namespaces",
    "POST /v1/{prefix}/namespaces",
    "GET /v1/{prefix}/namespaces/{namespace}",
    "DELETE /v1/{prefix}/namespaces/{namespace}",
    "GET /v1/{prefix}/namespaces/{namespace}/tables",
    "POST /v1/{prefix}/namespaces/{namespace}/tables",
    LOAD_TABLE_ENDPOINT,
    "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    LOAD_CREDENTIALS_ENDPOINT,
    "POST /v1/{prefix}/namespaces/{namespace}/register",
    "POST /v1/{prefix}/tables/rename",
    "GET /v1/{prefix}/namespaces/{namespace}/views",
    "POST /v1/{prefix}/namespaces/{namespace}/views",
    "GET /v1/{prefix}/namespaces/{namespace}/views/{view}",
    "DELETE /v1/{prefix}/namespaces/{namespace}/views/{view}",
)


@dataclass(frozen=True)
class RecordedCatalogRequest:
    """Immutable record of an incoming catalog HTTP request."""

    method: str
    path: str
    query: str
    headers: dict[str, str]
    json_body: Any
    raw_body: bytes
    status: int


@dataclass
class CatalogFaultRule:
    """Deterministic HTTP fault rule evaluated before normal catalog routing."""

    predicate: Callable[[_CatalogRequest], bool]
    status: int = 500
    body: bytes | dict[str, Any] = b""
    content_type: str = "application/json"
    headers: dict[str, str] = field(default_factory=dict)
    remaining: int | None = 1
    close_connection: bool = False
    on_match: Callable[[BaseHttpCatalogServer, _CatalogRequest], None] | None = None


@dataclass
class _CatalogRequest:
    method: str
    path: str
    query: str
    query_params: dict[str, list[str]]
    headers: dict[str, str]
    raw_body: bytes
    json_body: Any


def parse_storage_uri(uri: str) -> tuple[str, str]:
    """Extract ``(bucket_or_container, raw_key)`` preserving exact authority case and raw path."""
    trimmed = uri.strip()
    _, rest = trimmed.split("://", 1)
    authority, _, raw_key = rest.partition("/")
    # Azure `container@account.dfs.core.windows.net` -> container is before `@`.
    bucket = authority.split("@", 1)[0] if "@" in authority else authority
    return bucket, raw_key.lstrip("/")


def _iceberg_error(status: int, err_type: str, message: str) -> tuple[int, dict[str, Any]]:
    return status, {"error": {"message": message, "type": err_type, "code": status}}


class BaseHttpCatalogServer:
    """Reusable stdlib ``ThreadingHTTPServer`` base for local HTTP catalog test stubs."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._faults: list[CatalogFaultRule] = []
        self._requests: list[RecordedCatalogRequest] = []
        self._before_response: Callable[[_CatalogRequest], None] | None = None
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    @property
    def port(self) -> int:
        assert self._server is not None
        return self._server.server_port

    @property
    def uri(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def start(self) -> Self:
        catalog = self

        class _Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def _dispatch(self) -> None:
                catalog._handle_http(self)  # noqa: SLF001

            do_GET = _dispatch  # noqa: N815
            do_HEAD = _dispatch  # noqa: N815
            do_POST = _dispatch  # noqa: N815
            do_PUT = _dispatch  # noqa: N815
            do_PATCH = _dispatch  # noqa: N815
            do_DELETE = _dispatch  # noqa: N815

            def log_message(self, *_args: Any) -> None:
                pass

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=10)
            self._thread = None

    def __enter__(self) -> Self:
        return self.start()

    def __exit__(self, *_exc: object) -> None:
        self.stop()

    def add_fault(self, rule: CatalogFaultRule) -> None:
        with self._lock:
            self._faults.append(rule)

    def clear_faults(self) -> None:
        with self._lock:
            self._faults.clear()

    def set_before_response(self, hook: Callable[[_CatalogRequest], None] | None) -> None:
        with self._lock:
            self._before_response = hook

    def requests(self) -> list[RecordedCatalogRequest]:
        with self._lock:
            return list(self._requests)

    def clear_requests(self) -> None:
        with self._lock:
            self._requests.clear()

    def _match_fault(self, req: _CatalogRequest) -> CatalogFaultRule | None:
        with self._lock:
            for fault in self._faults:
                if fault.remaining is not None and fault.remaining <= 0:
                    continue
                if fault.predicate(req):
                    if fault.remaining is not None:
                        fault.remaining -= 1
                    return fault
        return None

    def _route(self, req: _CatalogRequest) -> tuple[int, bytes | dict[str, Any], dict[str, str]]:
        raise NotImplementedError

    def _handle_http(self, handler: BaseHTTPRequestHandler) -> None:
        headers = {k.lower(): v for k, v in handler.headers.items()}
        content_len = int(headers.get("content-length", "0"))
        raw_body = handler.rfile.read(content_len) if content_len > 0 else b""
        json_body: Any = None
        if raw_body:
            try:
                json_body = json.loads(raw_body.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                json_body = None
        parsed = urllib.parse.urlsplit(handler.path)
        decoded_path = "/".join(urllib.parse.unquote(seg) for seg in parsed.path.split("/"))
        qsl = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
        query_params: dict[str, list[str]] = {}
        for k, v in qsl:
            query_params.setdefault(k, []).append(v)
        req = _CatalogRequest(
            method=handler.command,
            path=decoded_path,
            query=parsed.query,
            query_params=query_params,
            headers=headers,
            raw_body=raw_body,
            json_body=json_body,
        )

        fault = self._match_fault(req)
        if fault is not None:
            if fault.on_match is not None:
                fault.on_match(self, req)
            if fault.close_connection:
                with self._lock:
                    self._requests.append(
                        RecordedCatalogRequest(
                            method=req.method,
                            path=req.path,
                            query=req.query,
                            headers=req.headers,
                            json_body=req.json_body,
                            raw_body=req.raw_body,
                            status=0,
                        )
                    )
                handler.close_connection = True
                return
            status = fault.status
            payload = fault.body
            resp_headers = {"Content-Type": fault.content_type, **fault.headers}
        else:
            status, payload, resp_headers = self._route(req)

        hook = self._before_response
        if hook is not None:
            hook(req)

        body_bytes = json.dumps(payload).encode("utf-8") if isinstance(payload, (dict, list)) else payload
        with self._lock:
            self._requests.append(
                RecordedCatalogRequest(
                    method=req.method,
                    path=req.path,
                    query=req.query,
                    headers=req.headers,
                    json_body=req.json_body,
                    raw_body=req.raw_body,
                    status=status,
                )
            )
        handler.send_response(status)
        if "Content-Type" not in resp_headers and body_bytes:
            handler.send_header("Content-Type", "application/json")
        for k, v in resp_headers.items():
            handler.send_header(k, v)
        handler.send_header("Content-Length", str(len(body_bytes)))
        handler.end_headers()
        if req.method != "HEAD" and body_bytes:
            handler.wfile.write(body_bytes)


@dataclass
class _StoredTable:
    namespace: str
    name: str
    metadata_location: str
    metadata: dict[str, Any]
    version: int = 0


@dataclass
class _StoredView:
    namespace: str
    name: str
    location: str
    metadata: dict[str, Any]


@dataclass
class VendSpec:
    """Declarative vended-credentials response specification for a table or default."""

    config: dict[str, str] = field(default_factory=dict)
    storage_credentials: list[dict[str, Any]] = field(default_factory=list)
    refresh_storage_credentials: list[dict[str, Any]] | None = None
    refresh_config: dict[str, str] | None = None
    # Dynamic callback `(location, call_index, *, is_refresh) -> (config, storage_credentials)`.
    resolver: VendResolver | None = None


class IcebergRestHttpHarness(BaseHttpCatalogServer):
    """In-memory Iceberg REST catalog server backed by ``CloudHttpHarness``."""

    def __init__(
        self,
        cloud: CloudHttpHarness,
        *,
        warehouse: str = "s3://test-bucket/warehouse",
        prefix: str | None = None,
        defaults: dict[str, str] | None = None,
        overrides: dict[str, str] | None = None,
        endpoints: list[str] | None = None,
        default_vend: VendSpec | None = None,
        require_access_delegation: bool = True,
    ) -> None:
        super().__init__()
        self.cloud = cloud
        self.warehouse = warehouse.rstrip("/")
        self.prefix = prefix
        self.defaults: dict[str, str] = dict(defaults or {})
        self.overrides: dict[str, str] = dict(overrides or {})
        if prefix is not None:
            self.overrides.setdefault("prefix", prefix)
        self.endpoints: list[str] | None = list(DEFAULT_ENDPOINTS) if endpoints is None else list(endpoints)
        self.default_vend: VendSpec | None = default_vend
        self.require_access_delegation = require_access_delegation
        self._namespaces: dict[str, dict[str, str]] = {}
        self._tables: dict[tuple[str, str], _StoredTable] = {}
        self._staged: dict[tuple[str, str], _StoredTable] = {}
        self._views: dict[tuple[str, str], _StoredView] = {}
        self._table_vends: dict[tuple[str, str], VendSpec] = {}
        self._name_vends: dict[str, VendSpec] = {}
        self._vend_calls: dict[tuple[str, str, bool], int] = {}
        self._oauth_token: str = "test-oauth-token"  # noqa: S105

    def set_table_vend(self, namespace: str, table: str, spec: VendSpec | None) -> None:
        with self._lock:
            self._vend_calls.pop((namespace, table, False), None)
            self._vend_calls.pop((namespace, table, True), None)
            if spec is None:
                self._table_vends.pop((namespace, table), None)
            else:
                self._table_vends[(namespace, table)] = spec

    def set_name_vend(self, table_name: str, spec: VendSpec | None) -> None:
        with self._lock:
            if spec is None:
                self._name_vends.pop(table_name, None)
            else:
                self._name_vends[table_name] = spec

    def set_config(
        self,
        *,
        defaults: dict[str, str] | None = None,
        overrides: dict[str, str] | None = None,
        endpoints: list[str] | None = ...,  # type: ignore[assignment]
    ) -> None:
        with self._lock:
            if defaults is not None:
                self.defaults = dict(defaults)
            if overrides is not None:
                self.overrides = dict(overrides)
                if self.prefix is not None:
                    self.overrides.setdefault("prefix", self.prefix)
            if endpoints is not ...:
                self.endpoints = None if endpoints is None else list(endpoints)

    def reset_state(self, *, keep_config: bool = True) -> None:
        with self._lock:
            self._namespaces.clear()
            self._tables.clear()
            self._staged.clear()
            self._views.clear()
            self._table_vends.clear()
            self._name_vends.clear()
            self._vend_calls.clear()
            self._faults.clear()
            self._requests.clear()
            self._before_response = None
            if not keep_config:
                self.defaults.clear()
                self.overrides.clear()
                if self.prefix is not None:
                    self.overrides["prefix"] = self.prefix

    def table_metadata(self, namespace: str, table: str) -> dict[str, Any] | None:
        with self._lock:
            entry = self._tables.get((namespace, table))
            return copy.deepcopy(entry.metadata) if entry is not None else None

    def table_metadata_location(self, namespace: str, table: str) -> str | None:
        with self._lock:
            entry = self._tables.get((namespace, table))
            return entry.metadata_location if entry is not None else None

    # -- Internal helpers ---------------------------------------------------

    def _strip_v1_prefix(self, path: str) -> str | None:
        if path == "/v1/config":
            return "/config"
        if path == "/v1/oauth/tokens":
            return "/oauth/tokens"
        if not path.startswith("/v1/"):
            return None
        rest = path[len("/v1") :]
        if self.prefix is not None:
            expected = f"/{self.prefix}/"
            if rest.startswith(expected):
                return rest[len(f"/{self.prefix}") :]
            if rest == f"/{self.prefix}":
                return "/"
            return None
        return rest

    def _has_vended_delegation(self, req: _CatalogRequest) -> bool:
        if not self.require_access_delegation:
            return True
        val = req.headers.get(ACCESS_DELEGATION_HEADER, "")
        tokens = [part.strip().lower() for part in val.split(",")]
        return "vended-credentials" in tokens

    def _resolve_vend(
        self,
        ns: str,
        table: str,
        location: str,
        *,
        is_refresh: bool,
        delegated: bool,
    ) -> tuple[dict[str, str], list[dict[str, Any]]]:
        if not delegated and not is_refresh:
            return {}, []
        with self._lock:
            spec = self._table_vends.get((ns, table)) or self._name_vends.get(table) or self.default_vend
            call_key = (ns, table, is_refresh)
            call_idx = self._vend_calls.get(call_key, 0)
            self._vend_calls[call_key] = call_idx + 1
        if spec is None:
            return {}, []
        if spec.resolver is not None:
            cfg, creds = spec.resolver(location, call_idx, is_refresh=is_refresh)
            return dict(cfg), copy.deepcopy(creds)
        cfg = dict(spec.refresh_config if (is_refresh and spec.refresh_config is not None) else spec.config)
        creds_raw = (
            spec.refresh_storage_credentials
            if (is_refresh and spec.refresh_storage_credentials is not None)
            else spec.storage_credentials
        )
        creds = [
            {
                "prefix": entry["prefix"].replace("{location}", location),
                "config": {k: v.replace("{location}", location) for k, v in entry["config"].items()},
            }
            for entry in creds_raw
        ]
        return cfg, creds

    def _write_metadata_to_cloud(self, metadata: dict[str, Any], version: int) -> str:
        props = metadata.get("properties") or {}
        meta_base = props.get("write.metadata.path")
        if meta_base:
            meta_location = f"{meta_base.rstrip('/')}/{version:05d}-{uuid.uuid4().hex}.metadata.json"
        else:
            loc = metadata["location"].rstrip("/")
            meta_location = f"{loc}/metadata/{version:05d}-{uuid.uuid4().hex}.metadata.json"
        bucket, key = parse_storage_uri(meta_location)
        self.cloud.put_object(
            bucket,
            key,
            json.dumps(metadata, indent=2).encode("utf-8"),
            content_type="application/json",
        )
        return meta_location

    def _load_table_payload(
        self,
        table: _StoredTable,
        *,
        delegated: bool,
    ) -> dict[str, Any]:
        cfg, creds = self._resolve_vend(
            table.namespace,
            table.name,
            table.metadata["location"],
            is_refresh=False,
            delegated=delegated,
        )
        payload: dict[str, Any] = {
            "metadata": copy.deepcopy(table.metadata),
        }
        if table.metadata_location:
            payload["metadata-location"] = table.metadata_location
        if cfg:
            payload["config"] = cfg
        if creds:
            payload["storage-credentials"] = creds
        return payload

    # -- Main router --------------------------------------------------------

    def _route(self, req: _CatalogRequest) -> tuple[int, bytes | dict[str, Any], dict[str, str]]:
        rel = self._strip_v1_prefix(req.path)
        if rel is None:
            status, body = _iceberg_error(404, "NoSuchResourceException", f"Unknown path: {req.path}")
            return status, body, {}

        if rel == "/config" and req.method == "GET":
            with self._lock:
                body: dict[str, Any] = {
                    "defaults": dict(self.defaults),
                    "overrides": dict(self.overrides),
                }
                if self.endpoints is not None:
                    body["endpoints"] = list(self.endpoints)
            return 200, body, {}

        if rel == "/oauth/tokens" and req.method == "POST":
            return (
                200,
                {
                    "access_token": self._oauth_token,
                    "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
                    "token_type": "Bearer",
                    "expires_in": 3600,
                },
                {},
            )

        if rel == "/tables/rename" and req.method == "POST":
            return self._handle_rename_table(req)

        parts = [urllib.parse.unquote(p) for p in rel.strip("/").split("/") if p]
        if not parts or parts[0] != "namespaces":
            status, body = _iceberg_error(404, "NoSuchResourceException", f"Unsupported route: {req.method} {rel}")
            return status, body, {}

        # /namespaces
        match parts:
            case ["namespaces"]:
                if req.method == "GET":
                    with self._lock:
                        ns_list = [ns.split("\x1f") for ns in sorted(self._namespaces)]
                    return 200, {"namespaces": ns_list}, {}
                if req.method == "POST":
                    body_in = req.json_body or {}
                    ns_parts = body_in.get("namespace") or []
                    ns_key = "\x1f".join(ns_parts)
                    props = dict(body_in.get("properties") or {})
                    with self._lock:
                        if ns_key in self._namespaces:
                            status, err = _iceberg_error(
                                409, "AlreadyExistsException", f"Namespace already exists: {ns_key}"
                            )
                            return status, err, {}
                        self._namespaces[ns_key] = props
                    return 200, {"namespace": ns_parts, "properties": props}, {}

            case ["namespaces", ns_key]:
                if req.method == "HEAD":
                    with self._lock:
                        exists = ns_key in self._namespaces
                    return (204 if exists else 404), b"", {}
                if req.method == "GET":
                    with self._lock:
                        props = self._namespaces.get(ns_key)
                    if props is None:
                        status, err = _iceberg_error(404, "NoSuchNamespaceException", f"Namespace not found: {ns_key}")
                        return status, err, {}
                    return 200, {"namespace": ns_key.split("\x1f"), "properties": dict(props)}, {}
                if req.method == "DELETE":
                    with self._lock:
                        if ns_key not in self._namespaces:
                            status, err = _iceberg_error(
                                404, "NoSuchNamespaceException", f"Namespace not found: {ns_key}"
                            )
                            return status, err, {}
                        has_children = any(n == ns_key for (n, _) in self._tables) or any(
                            n == ns_key for (n, _) in self._views
                        )
                        if has_children:
                            status, err = _iceberg_error(
                                409, "NamespaceNotEmptyException", f"Namespace not empty: {ns_key}"
                            )
                            return status, err, {}
                        self._namespaces.pop(ns_key, None)
                    return 204, b"", {}

            case ["namespaces", ns_key, "register"] if req.method == "POST":
                return self._handle_register_table(ns_key, req)

            case ["namespaces", ns_key, "tables"]:
                if req.method == "GET":
                    with self._lock:
                        if ns_key not in self._namespaces:
                            status, err = _iceberg_error(
                                404, "NoSuchNamespaceException", f"Namespace not found: {ns_key}"
                            )
                            return status, err, {}
                        idents = [
                            {"namespace": ns_key.split("\x1f"), "name": name}
                            for (n, name) in sorted(self._tables)
                            if n == ns_key
                        ]
                    return 200, {"identifiers": idents}, {}
                if req.method == "POST":
                    return self._handle_create_table(ns_key, req)

            case ["namespaces", ns_key, "tables", table_name]:
                if req.method == "HEAD":
                    with self._lock:
                        exists = (ns_key, table_name) in self._tables
                    return (204 if exists else 404), b"", {}
                if req.method == "GET":
                    with self._lock:
                        entry = self._tables.get((ns_key, table_name))
                    if entry is None:
                        status, err = _iceberg_error(
                            404, "NoSuchTableException", f"Table does not exist: {ns_key}.{table_name}"
                        )
                        return status, err, {}
                    return 200, self._load_table_payload(entry, delegated=self._has_vended_delegation(req)), {}
                if req.method == "POST":
                    return self._handle_commit_table(ns_key, table_name, req)
                if req.method == "DELETE":
                    with self._lock:
                        removed = self._tables.pop((ns_key, table_name), None)
                    if removed is None:
                        status, err = _iceberg_error(
                            404, "NoSuchTableException", f"Table does not exist: {ns_key}.{table_name}"
                        )
                        return status, err, {}
                    return 204, b"", {}

            case ["namespaces", ns_key, "tables", table_name, "credentials"] if req.method == "GET":
                with self._lock:
                    entry = self._tables.get((ns_key, table_name)) or self._staged.get((ns_key, table_name))
                if entry is None:
                    status, err = _iceberg_error(
                        404, "NoSuchTableException", f"Table does not exist: {ns_key}.{table_name}"
                    )
                    return status, err, {}
                _, creds = self._resolve_vend(
                    ns_key,
                    table_name,
                    entry.metadata["location"],
                    is_refresh=True,
                    delegated=True,
                )
                return 200, {"storage-credentials": creds}, {}

            case ["namespaces", ns_key, "views"]:
                if req.method == "GET":
                    with self._lock:
                        if ns_key not in self._namespaces:
                            status, err = _iceberg_error(
                                404, "NoSuchNamespaceException", f"Namespace not found: {ns_key}"
                            )
                            return status, err, {}
                        idents = [
                            {"namespace": ns_key.split("\x1f"), "name": name}
                            for (n, name) in sorted(self._views)
                            if n == ns_key
                        ]
                    return 200, {"identifiers": idents}, {}
                if req.method == "POST":
                    return self._handle_create_view(ns_key, req)

            case ["namespaces", ns_key, "views", view_name]:
                if req.method == "GET":
                    with self._lock:
                        view = self._views.get((ns_key, view_name))
                    if view is None:
                        status, err = _iceberg_error(
                            404, "NoSuchViewException", f"View does not exist: {ns_key}.{view_name}"
                        )
                        return status, err, {}
                    return (
                        200,
                        {"metadata-location": f"{view.location}/metadata/v1.json", "metadata": view.metadata},
                        {},
                    )
                if req.method == "DELETE":
                    with self._lock:
                        removed = self._views.pop((ns_key, view_name), None)
                    if removed is None:
                        status, err = _iceberg_error(
                            404, "NoSuchViewException", f"View does not exist: {ns_key}.{view_name}"
                        )
                        return status, err, {}
                    return 204, b"", {}

        status, err = _iceberg_error(404, "NoSuchResourceException", f"Unsupported route: {req.method} {rel}")
        return status, err, {}

    # -- Table / View operations --------------------------------------------

    def _handle_create_table(self, ns_key: str, req: _CatalogRequest) -> tuple[int, dict[str, Any], dict[str, str]]:
        body = req.json_body or {}
        name = body["name"]
        stage_create = bool(body.get("stage-create", False))
        with self._lock:
            if ns_key not in self._namespaces:
                status, err = _iceberg_error(404, "NoSuchNamespaceException", f"Namespace not found: {ns_key}")
                return status, err, {}
            if not stage_create and (ns_key, name) in self._tables:
                status, err = _iceberg_error(409, "AlreadyExistsException", f"Table already exists: {ns_key}.{name}")
                return status, err, {}

        props = dict(body.get("properties") or {})
        format_version = int(props.get("format-version", "2"))
        raw_loc = body.get("location")
        if raw_loc and "://" in raw_loc:
            location = raw_loc.rstrip("/")
        else:
            location = f"{self.warehouse}/{ns_key}/{name}".rstrip("/")
        schema = copy.deepcopy(body["schema"])
        schema.setdefault("schema-id", 0)
        last_col_id = _max_field_id(schema.get("fields") or [])
        spec = copy.deepcopy(body.get("partition-spec") or {"spec-id": 0, "fields": []})
        spec.setdefault("spec-id", 0)
        last_part_id = max([999, *(f.get("field-id", 999) for f in spec.get("fields") or [])])
        sort_order = copy.deepcopy(body.get("write-order") or {"order-id": 0, "fields": []})
        sort_order.setdefault("order-id", 0)
        now_ms = int(time.time() * 1000)

        metadata: dict[str, Any] = {
            "format-version": format_version,
            "table-uuid": str(uuid.uuid4()),
            "location": location,
            "last-sequence-number": 0,
            "last-updated-ms": now_ms,
            "last-column-id": last_col_id,
            "current-schema-id": schema["schema-id"],
            "schemas": [schema],
            "default-spec-id": spec["spec-id"],
            "partition-specs": [spec],
            "last-partition-id": last_part_id,
            "default-sort-order-id": sort_order["order-id"],
            "sort-orders": [sort_order],
            "properties": props,
            "snapshots": [],
            "snapshot-log": [],
            "metadata-log": [],
            "refs": {},
        }
        if format_version >= _FORMAT_VERSION_V3:
            metadata["next-row-id"] = 0

        meta_loc = "" if stage_create else self._write_metadata_to_cloud(metadata, 0)
        stored = _StoredTable(namespace=ns_key, name=name, metadata_location=meta_loc, metadata=metadata, version=0)
        with self._lock:
            if stage_create:
                self._staged[(ns_key, name)] = stored
            else:
                self._tables[(ns_key, name)] = stored
        return 200, self._load_table_payload(stored, delegated=self._has_vended_delegation(req)), {}

    def _handle_commit_table(
        self,
        ns_key: str,
        table_name: str,
        req: _CatalogRequest,
    ) -> tuple[int, dict[str, Any], dict[str, str]]:
        body = req.json_body or {}
        requirements = body.get("requirements") or []
        updates = body.get("updates") or []

        with self._lock:
            existing = self._tables.get((ns_key, table_name))
            staged = self._staged.get((ns_key, table_name))

            for requirement in requirements:
                err = _check_requirement(requirement, existing.metadata if existing is not None else None)
                if err is not None:
                    status, err_body = _iceberg_error(409, "CommitFailedException", err)
                    return status, err_body, {}

            if existing is None:
                if staged is None:
                    status, err_body = _iceberg_error(
                        404, "NoSuchTableException", f"Table does not exist: {ns_key}.{table_name}"
                    )
                    return status, err_body, {}
                base = copy.deepcopy(staged.metadata)
                next_version = 1
            else:
                base = copy.deepcopy(existing.metadata)
                next_version = existing.version + 1

            _apply_updates(base, updates)
            base["last-updated-ms"] = int(time.time() * 1000)
            if existing is not None:
                base.setdefault("metadata-log", []).append(
                    {"timestamp-ms": existing.metadata["last-updated-ms"], "metadata-file": existing.metadata_location}
                )
            meta_loc = self._write_metadata_to_cloud(base, next_version)
            updated = _StoredTable(
                namespace=ns_key,
                name=table_name,
                metadata_location=meta_loc,
                metadata=base,
                version=next_version,
            )
            self._tables[(ns_key, table_name)] = updated
            self._staged.pop((ns_key, table_name), None)

        return 200, {"metadata-location": meta_loc, "metadata": copy.deepcopy(base)}, {}

    def _handle_rename_table(self, req: _CatalogRequest) -> tuple[int, bytes | dict[str, Any], dict[str, str]]:
        body = req.json_body or {}
        src = body["source"]
        dst = body["destination"]
        src_ns = "\x1f".join(src["namespace"])
        dst_ns = "\x1f".join(dst["namespace"])
        src_key = (src_ns, src["name"])
        dst_key = (dst_ns, dst["name"])
        with self._lock:
            if dst_ns not in self._namespaces:
                status, err = _iceberg_error(404, "NoSuchNamespaceException", f"Namespace not found: {dst_ns}")
                return status, err, {}
            entry = self._tables.get(src_key)
            if entry is None:
                status, err = _iceberg_error(404, "NoSuchTableException", f"Table does not exist: {src_key}")
                return status, err, {}
            if dst_key in self._tables:
                status, err = _iceberg_error(409, "AlreadyExistsException", f"Table already exists: {dst_key}")
                return status, err, {}
            del self._tables[src_key]
            entry.namespace = dst_ns
            entry.name = dst["name"]
            self._tables[dst_key] = entry
        return 204, b"", {}

    def _handle_register_table(self, ns_key: str, req: _CatalogRequest) -> tuple[int, dict[str, Any], dict[str, str]]:
        body = req.json_body or {}
        name = body["name"]
        meta_loc = body["metadata-location"]
        with self._lock:
            if ns_key not in self._namespaces:
                status, err = _iceberg_error(404, "NoSuchNamespaceException", f"Namespace not found: {ns_key}")
                return status, err, {}
            if (ns_key, name) in self._tables:
                status, err = _iceberg_error(409, "AlreadyExistsException", f"Table already exists: {ns_key}.{name}")
                return status, err, {}
        bucket, key = parse_storage_uri(meta_loc)
        raw = self.cloud.get_object(bucket, key)
        if raw is None:
            status, err = _iceberg_error(404, "NotFoundException", f"Metadata file not found: {meta_loc}")
            return status, err, {}
        metadata = json.loads(raw.decode("utf-8"))
        stored = _StoredTable(namespace=ns_key, name=name, metadata_location=meta_loc, metadata=metadata, version=0)
        with self._lock:
            self._tables[(ns_key, name)] = stored
        return 200, self._load_table_payload(stored, delegated=self._has_vended_delegation(req)), {}

    def _handle_create_view(self, ns_key: str, req: _CatalogRequest) -> tuple[int, dict[str, Any], dict[str, str]]:
        body = req.json_body or {}
        name = body["name"]
        location = (body.get("location") or f"{self.warehouse}/{ns_key}/{name}").rstrip("/")
        version = copy.deepcopy(body["view-version"])
        schema = copy.deepcopy(body["schema"])
        schema.setdefault("schema-id", 0)
        if version.get("schema-id") == -1:
            version["schema-id"] = schema["schema-id"]
        metadata = {
            "view-uuid": str(uuid.uuid4()),
            "format-version": 1,
            "location": location,
            "schemas": [schema],
            "current-version-id": version.get("version-id", 1),
            "versions": [version],
            "version-log": [
                {
                    "timestamp-ms": version.get("timestamp-ms", int(time.time() * 1000)),
                    "version-id": version.get("version-id", 1),
                }
            ],
            "properties": dict(body.get("properties") or {}),
        }
        view = _StoredView(namespace=ns_key, name=name, location=location, metadata=metadata)
        with self._lock:
            if ns_key not in self._namespaces:
                status, err = _iceberg_error(404, "NoSuchNamespaceException", f"Namespace not found: {ns_key}")
                return status, err, {}
            if (ns_key, name) in self._views:
                status, err = _iceberg_error(409, "AlreadyExistsException", f"View already exists: {ns_key}.{name}")
                return status, err, {}
            self._views[(ns_key, name)] = view
        return 200, {"metadata-location": f"{location}/metadata/v1.json", "metadata": metadata}, {}


def _max_field_id(fields: list[dict[str, Any]]) -> int:
    max_id = 0
    for f in fields:
        max_id = max(max_id, int(f.get("id", 0)))
        ftype = f.get("type")
        if isinstance(ftype, dict):
            if "fields" in ftype:
                max_id = max(max_id, _max_field_id(ftype["fields"]))
            if "element-id" in ftype:
                max_id = max(max_id, int(ftype["element-id"]))
            if "key-id" in ftype:
                max_id = max(max_id, int(ftype["key-id"]))
            if "value-id" in ftype:
                max_id = max(max_id, int(ftype["value-id"]))
    return max_id


def _check_requirement(requirement: dict[str, Any], metadata: dict[str, Any] | None) -> str | None:
    req_type = requirement.get("type")
    if req_type == "assert-create":
        if metadata is not None:
            return "Table already exists"
        return None
    if metadata is None:
        return f"Table does not exist for requirement {req_type}"
    if req_type == "assert-table-uuid":
        if metadata.get("table-uuid") != requirement.get("uuid"):
            return f"UUID mismatch: expected {requirement.get('uuid')}, got {metadata.get('table-uuid')}"
    elif req_type == "assert-ref-snapshot-id":
        ref_name = requirement["ref"]
        expected = requirement.get("snapshot-id")
        actual = (metadata.get("refs") or {}).get(ref_name, {}).get("snapshot-id")
        if actual != expected:
            return f"Ref {ref_name} snapshot mismatch: expected {expected}, got {actual}"
    elif req_type == "assert-current-schema-id":
        if metadata.get("current-schema-id") != requirement.get("current-schema-id"):
            return "Current schema id mismatch"
    elif req_type == "assert-last-assigned-field-id":
        if metadata.get("last-column-id") != requirement.get("last-assigned-field-id"):
            return "Last column id mismatch"
    elif req_type == "assert-default-spec-id":
        if metadata.get("default-spec-id") != requirement.get("default-spec-id"):
            return "Default spec id mismatch"
    elif req_type == "assert-last-assigned-partition-id":
        if metadata.get("last-partition-id") != requirement.get("last-assigned-partition-id"):
            return "Last partition id mismatch"
    elif req_type == "assert-default-sort-order-id" and metadata.get("default-sort-order-id") != requirement.get(
        "default-sort-order-id"
    ):
        return "Default sort order id mismatch"
    return None


def _apply_updates(metadata: dict[str, Any], updates: list[dict[str, Any]]) -> None:
    last_added_schema_id = metadata.get("current-schema-id", 0)
    last_added_spec_id = metadata.get("default-spec-id", 0)
    last_added_order_id = metadata.get("default-sort-order-id", 0)

    for update in updates:
        action = update.get("action")
        if action == "assign-uuid":
            metadata["table-uuid"] = update["uuid"]
        elif action == "upgrade-format-version":
            ver = int(update["format-version"])
            metadata["format-version"] = max(int(metadata.get("format-version", 2)), ver)
            if metadata["format-version"] >= _FORMAT_VERSION_V3:
                metadata.setdefault("next-row-id", 0)
        elif action == "set-location":
            metadata["location"] = update["location"].rstrip("/")
        elif action == "add-schema":
            schema = copy.deepcopy(update["schema"])
            existing_ids = {int(s["schema-id"]) for s in metadata.get("schemas") or []}
            sid = schema.get("schema-id")
            if sid is None or sid in existing_ids:
                sid = (max(existing_ids) + 1) if existing_ids else 0
                schema["schema-id"] = sid
            metadata.setdefault("schemas", []).append(schema)
            last_added_schema_id = sid
            last_col = update.get("last-column-id")
            if last_col is not None:
                metadata["last-column-id"] = max(int(metadata.get("last-column-id", 0)), int(last_col))
            else:
                metadata["last-column-id"] = max(
                    int(metadata.get("last-column-id", 0)), _max_field_id(schema.get("fields") or [])
                )
        elif action == "set-current-schema":
            sid = int(update["schema-id"])
            metadata["current-schema-id"] = last_added_schema_id if sid == -1 else sid
        elif action == "add-spec":
            spec = copy.deepcopy(update["spec"])
            existing_ids = {int(s["spec-id"]) for s in metadata.get("partition-specs") or []}
            spid = spec.get("spec-id")
            if spid is None or spid in existing_ids:
                spid = (max(existing_ids) + 1) if existing_ids else 0
                spec["spec-id"] = spid
            metadata.setdefault("partition-specs", []).append(spec)
            last_added_spec_id = spid
            for f in spec.get("fields") or []:
                metadata["last-partition-id"] = max(
                    int(metadata.get("last-partition-id", 999)), int(f.get("field-id", 999))
                )
        elif action == "set-default-spec":
            spid = int(update["spec-id"])
            metadata["default-spec-id"] = last_added_spec_id if spid == -1 else spid
        elif action == "add-sort-order":
            order = copy.deepcopy(update["sort-order"])
            existing_ids = {int(s["order-id"]) for s in metadata.get("sort-orders") or []}
            oid = order.get("order-id")
            if oid is None or oid in existing_ids:
                oid = (max(existing_ids) + 1) if existing_ids else 0
                order["order-id"] = oid
            metadata.setdefault("sort-orders", []).append(order)
            last_added_order_id = oid
        elif action == "set-default-sort-order":
            oid = int(update["sort-order-id"])
            metadata["default-sort-order-id"] = last_added_order_id if oid == -1 else oid
        elif action == "set-properties":
            metadata.setdefault("properties", {}).update(update.get("updates") or {})
        elif action == "remove-properties":
            props = metadata.setdefault("properties", {})
            for key in update.get("removals") or []:
                props.pop(key, None)
        elif action == "add-snapshot":
            snap = copy.deepcopy(update["snapshot"])
            metadata.setdefault("snapshots", []).append(snap)
            seq = int(snap.get("sequence-number", 0))
            metadata["last-sequence-number"] = max(int(metadata.get("last-sequence-number", 0)), seq)
            if "first-row-id" in snap and "added-rows" in snap:
                metadata["next-row-id"] = max(
                    int(metadata.get("next-row-id", 0)),
                    int(snap["first-row-id"]) + int(snap["added-rows"]),
                )
        elif action == "set-snapshot-ref":
            ref_name = update["ref-name"]
            ref_entry: dict[str, Any] = {
                "snapshot-id": update["snapshot-id"],
                "type": update["type"],
            }
            for opt in ("min-snapshots-to-keep", "max-snapshot-age-ms", "max-ref-age-ms"):
                if opt in update and update[opt] is not None:
                    ref_entry[opt] = update[opt]
            metadata.setdefault("refs", {})[ref_name] = ref_entry
            if ref_name == "main":
                metadata["current-snapshot-id"] = update["snapshot-id"]
                metadata.setdefault("snapshot-log", []).append(
                    {"timestamp-ms": int(time.time() * 1000), "snapshot-id": update["snapshot-id"]}
                )
        elif action == "remove-snapshot-ref":
            ref_name = update["ref-name"]
            (metadata.get("refs") or {}).pop(ref_name, None)
            if ref_name == "main":
                metadata.pop("current-snapshot-id", None)
        elif action == "remove-snapshots":
            remove_ids = set(update.get("snapshot-ids") or [])
            metadata["snapshots"] = [
                s for s in (metadata.get("snapshots") or []) if s.get("snapshot-id") not in remove_ids
            ]
            metadata["snapshot-log"] = [
                entry for entry in (metadata.get("snapshot-log") or []) if entry.get("snapshot-id") not in remove_ids
            ]
        elif action == "set-statistics":
            stats = [
                s
                for s in (metadata.get("statistics") or [])
                if s.get("snapshot-id") != update["statistics"].get("snapshot-id")
            ]
            stats.append(copy.deepcopy(update["statistics"]))
            metadata["statistics"] = stats
        elif action == "remove-statistics":
            metadata["statistics"] = [
                s for s in (metadata.get("statistics") or []) if s.get("snapshot-id") != update["snapshot-id"]
            ]
        elif action == "set-partition-statistics":
            stats = [
                s
                for s in (metadata.get("partition-statistics") or [])
                if s.get("snapshot-id") != update["partition-statistics"].get("snapshot-id")
            ]
            stats.append(copy.deepcopy(update["partition-statistics"]))
            metadata["partition-statistics"] = stats
        elif action == "remove-partition-statistics":
            metadata["partition-statistics"] = [
                s for s in (metadata.get("partition-statistics") or []) if s.get("snapshot-id") != update["snapshot-id"]
            ]
