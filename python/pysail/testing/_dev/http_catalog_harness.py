# SPDX-License-Identifier: Apache-2.0

"""Docker-free stdlib HTTP catalog harness for Iceberg REST and Unity Catalog + Delta REST.

Provides ``BaseHttpCatalogServer`` (reusable request recording, fault injection, and raw
connection-drop hooks), ``IcebergRestHttpHarness`` (in-memory Iceberg REST catalog server),
and ``UnityCatalogHttpHarness`` (in-memory Unity Catalog + OIDC + Delta REST ``/delta/v1``
and legacy ``/delta/preview/commits`` catalog server).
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
    partial_body: bytes | None = None
    declared_content_length: int | None = None
    delay_seconds: float = 0.0
    continue_normal: bool = False
    route_then_fault: bool = False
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
            if fault.delay_seconds > 0:
                time.sleep(fault.delay_seconds)
            if fault.on_match is not None:
                fault.on_match(self, req)
            if fault.route_then_fault:
                # Apply normal state mutation first (e.g. ratify commit), then return fault!
                self._route(req)
            if fault.continue_normal:
                status, payload, resp_headers = self._route(req)
            elif fault.close_connection:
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
            elif fault.partial_body is not None:
                declared_len = (
                    fault.declared_content_length
                    if fault.declared_content_length is not None
                    else len(fault.partial_body) + 128
                )
                with self._lock:
                    self._requests.append(
                        RecordedCatalogRequest(
                            method=req.method,
                            path=req.path,
                            query=req.query,
                            headers=req.headers,
                            json_body=req.json_body,
                            raw_body=req.raw_body,
                            status=fault.status,
                        )
                    )
                handler.send_response(fault.status)
                handler.send_header("Content-Type", fault.content_type)
                for k, v in fault.headers.items():
                    handler.send_header(k, v)
                handler.send_header("Content-Length", str(declared_len))
                handler.end_headers()
                if req.method != "HEAD" and fault.partial_body:
                    handler.wfile.write(fault.partial_body)
                    handler.wfile.flush()
                handler.close_connection = True
                return
            else:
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


# ---------------------------------------------------------------------------
# Unity Catalog + OIDC + Delta REST (`/delta/v1` + legacy `/delta/preview`)
# ---------------------------------------------------------------------------

UC_API_PREFIX = "/api/2.1/unity-catalog"

DEFAULT_UC_DELTA_CONFIG: dict[str, Any] = {
    "protocol-version": "1.0",
    "endpoints": [
        "GET /delta/v1/config",
        "POST /delta/v1/catalogs/{catalog}/schemas/{schema}/staging-tables",
        "POST /delta/v1/catalogs/{catalog}/schemas/{schema}/tables",
        "GET /delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}",
        "POST /delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}",
        "GET /delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}/credentials",
        "GET /delta/v1/staging-tables/{table_id}/credentials",
    ],
}

DEFAULT_UC_REQUIRED_PROTOCOL: dict[str, Any] = {
    "min-reader-version": 3,
    "min-writer-version": 7,
    "reader-features": ["catalogManaged", "vacuumProtocolCheck"],
    "writer-features": [
        "appendOnly",
        "invariants",
        "catalogManaged",
        "inCommitTimestamp",
        "vacuumProtocolCheck",
    ],
}

DEFAULT_UC_REQUIRED_PROPERTIES: dict[str, str | None] = {
    "delta.feature.catalogManaged": "supported",
    "delta.enableInCommitTimestamps": "true",
}


def uc_s3_credential(
    prefix: str,
    access_key_id: str | None = None,
    secret_access_key: str | None = None,
    *,
    session_token: str | None = None,
    endpoint: str | None = None,
    region: str | None = "us-east-1",
    operation: str | None = "READ_WRITE",
    expiration_time_ms: int | None = None,
) -> dict[str, Any]:
    """Build a ``DeltaStorageCredential`` JSON object for S3 or S3-compatible storage."""
    cfg: dict[str, str] = {}
    if access_key_id is not None:
        cfg["s3.access-key-id"] = access_key_id
    if secret_access_key is not None:
        cfg["s3.secret-access-key"] = secret_access_key
    if session_token is not None:
        cfg["s3.session-token"] = session_token
    if endpoint is not None:
        cfg["s3.endpoint"] = endpoint
    if region is not None:
        cfg["client.region"] = region
    entry: dict[str, Any] = {"prefix": prefix, "config": cfg}
    if operation is not None:
        entry["operation"] = operation
    if expiration_time_ms is not None:
        entry["expiration-time-ms"] = expiration_time_ms
    return entry


def uc_gcs_credential(
    prefix: str,
    oauth_token: str,
    *,
    operation: str | None = "READ_WRITE",
    expiration_time_ms: int | None = None,
) -> dict[str, Any]:
    """Build a ``DeltaStorageCredential`` JSON object for GCS OAuth storage."""
    entry: dict[str, Any] = {"prefix": prefix, "config": {"gcs.oauth-token": oauth_token}}
    if operation is not None:
        entry["operation"] = operation
    if expiration_time_ms is not None:
        entry["expiration-time-ms"] = expiration_time_ms
    return entry


def uc_azure_credential(
    prefix: str,
    sas_token: str,
    *,
    operation: str | None = "READ_WRITE",
    expiration_time_ms: int | None = None,
) -> dict[str, Any]:
    """Build a ``DeltaStorageCredential`` JSON object for Azure ADLS/Blob SAS storage."""
    entry: dict[str, Any] = {"prefix": prefix, "config": {"azure.sas-token": sas_token}}
    if operation is not None:
        entry["operation"] = operation
    if expiration_time_ms is not None:
        entry["expiration-time-ms"] = expiration_time_ms
    return entry


def _uc_error(status: int, error_code: str, message: str) -> tuple[int, dict[str, Any], dict[str, str]]:
    return status, {"error_code": error_code, "message": message}, {}


def _delta_error(status: int, err_type: str, message: str) -> tuple[int, dict[str, Any], dict[str, str]]:
    return status, {"error": {"type": err_type, "message": message, "code": status}}, {}


def _wire_type_to_uc_column(idx: int, field_obj: dict[str, Any], partition_columns: list[str]) -> dict[str, Any]:
    """Convert a Delta wire ``StructField`` into a Unity Catalog ``ColumnInfo``."""
    name = str(field_obj["name"])
    nullable = bool(field_obj.get("nullable", True))
    raw_type = field_obj.get("type", "string")
    metadata = dict(field_obj.get("metadata") or {})
    comment = metadata.get("comment") if isinstance(metadata.get("comment"), str) else None
    part_idx = next((i for i, col in enumerate(partition_columns) if col.lower() == name.lower()), None)

    def _wire_to_spark_type(t: Any) -> Any:
        if isinstance(t, str):
            return t
        if isinstance(t, dict):
            kind = t.get("type")
            if kind == "struct":
                return {
                    "type": "struct",
                    "fields": [
                        {
                            "name": f["name"],
                            "type": _wire_to_spark_type(f["type"]),
                            "nullable": f.get("nullable", True),
                            "metadata": f.get("metadata", {}),
                        }
                        for f in (t.get("fields") or [])
                    ],
                }
            if kind == "array":
                return {
                    "type": "array",
                    "elementType": _wire_to_spark_type(t.get("element-type", t.get("elementType", "string"))),
                    "containsNull": t.get("contains-null", t.get("containsNull", True)),
                }
            if kind == "map":
                return {
                    "type": "map",
                    "keyType": _wire_to_spark_type(t.get("key-type", t.get("keyType", "string"))),
                    "valueType": _wire_to_spark_type(t.get("value-type", t.get("valueType", "string"))),
                    "valueContainsNull": t.get("value-contains-null", t.get("valueContainsNull", True)),
                }
        return t

    spark_type = _wire_to_spark_type(raw_type)
    type_json = json.dumps({"name": name, "type": spark_type, "nullable": nullable, "metadata": metadata})
    if isinstance(spark_type, str):
        low = spark_type.lower()
        type_text = spark_type
        if low.startswith("decimal"):
            type_name = "DECIMAL"
        elif low == "integer":
            type_name = "INT"
        elif low == "timestamp_ntz":
            type_name = "TIMESTAMP_NTZ"
        elif low.startswith("interval"):
            type_name = "INTERVAL"
        elif low == "void":
            type_name = "NULL"
        else:
            type_name = low.upper()
    elif isinstance(spark_type, dict):
        kind = str(spark_type.get("type", "struct")).upper()
        type_name = kind if kind in ("STRUCT", "ARRAY", "MAP") else "STRING"
        type_text = kind.lower()
    else:
        type_name = "STRING"
        type_text = "string"

    col_info: dict[str, Any] = {
        "name": name,
        "type_text": type_text,
        "type_json": type_json,
        "type_name": type_name,
        "position": idx,
        "nullable": nullable,
    }
    if comment is not None:
        col_info["comment"] = comment
    if part_idx is not None:
        col_info["partition_index"] = part_idx
    return col_info


@dataclass
class _UcSchema:
    catalog_name: str
    name: str
    comment: str | None = None
    properties: dict[str, str] = field(default_factory=dict)
    created_at: int = field(default_factory=lambda: int(time.time() * 1000))


@dataclass
class _UcTable:
    catalog_name: str
    schema_name: str
    name: str
    table_id: str
    table_type: str = "MANAGED"
    data_source_format: str | None = "DELTA"
    storage_location: str | None = None
    columns: list[dict[str, Any]] | None = field(default_factory=list)
    partition_columns: list[str] = field(default_factory=list)
    properties: dict[str, str] = field(default_factory=dict)
    comment: str | None = None
    created_at: int = field(default_factory=lambda: int(time.time() * 1000))
    updated_at: int = field(default_factory=lambda: int(time.time() * 1000))
    etag: str = "etag-0"
    commits: list[dict[str, Any]] = field(default_factory=list)
    latest_table_version: int | None = 0
    omit_latest_table_version: bool = False
    delta_table_uuid_override: str | None = None
    delta_properties_override: dict[str, Any] | None = None
    max_unbackfilled_commits: int | None = None
    preview_commits_page_size: int | None = None


@dataclass
class _UcStagedTable:
    table_id: str
    catalog_name: str
    schema_name: str
    name: str
    location: str


class UnityCatalogHttpHarness(BaseHttpCatalogServer):
    """In-memory Unity Catalog + OIDC + Delta REST (``/delta/v1`` & ``/delta/preview``) server."""

    def __init__(
        self,
        *,
        warehouse: str = "s3://uc-bucket/warehouse",
        default_catalog: str = "main",
        legacy_mode: bool = False,
        required_protocol: dict[str, Any] | None = None,
        required_properties: dict[str, str | None] | None = None,
        credential_resolver: Callable[[str, str, str, str, str, str | None], list[dict[str, Any]]] | None = None,
    ) -> None:
        super().__init__()
        self.warehouse = warehouse.rstrip("/")
        self.default_catalog = default_catalog
        self.legacy_mode = legacy_mode
        self.required_protocol: dict[str, Any] = copy.deepcopy(
            DEFAULT_UC_REQUIRED_PROTOCOL if required_protocol is None else required_protocol
        )
        self.required_properties: dict[str, str | None] = copy.deepcopy(
            DEFAULT_UC_REQUIRED_PROPERTIES if required_properties is None else required_properties
        )
        self.credential_resolver = credential_resolver
        self._table_cred_resolvers: dict[
            tuple[str, str, str], Callable[[str, str, str, str, str, str | None], list[dict[str, Any]]]
        ] = {}
        self._location_resolver: Callable[[str, str, str], str] | None = None
        self._catalogs: set[str] = {default_catalog.lower()}
        self._schemas: dict[tuple[str, str], _UcSchema] = {}
        self._tables: dict[tuple[str, str, str], _UcTable] = {}
        self._staged: dict[str, _UcStagedTable] = {}
        self._schema_pages: dict[str, list[tuple[list[dict[str, Any]], str | None]]] = {}
        self._table_pages: dict[tuple[str, str], list[tuple[list[dict[str, Any]], str | None]]] = {}
        self._config_body: dict[str, Any] = copy.deepcopy(DEFAULT_UC_DELTA_CONFIG)
        self._oauth_tokens: list[tuple[str, int]] = []
        self._oauth_default_expires_in: int = 3600
        self._oauth_counter: int = 0
        self._oauth_requests: list[dict[str, Any]] = []
        self._delta_create_requests: list[dict[str, Any]] = []
        self._delta_update_requests: list[dict[str, Any]] = []
        self._legacy_commit_requests: list[dict[str, Any]] = []
        self._legacy_create_requests: list[dict[str, Any]] = []

    @property
    def api_uri(self) -> str:
        return f"{self.uri}{UC_API_PREFIX}"

    # -- Configuration & state helpers --------------------------------------

    def reset_state(self, *, keep_mode: bool = True) -> None:
        with self._lock:
            self._catalogs = {self.default_catalog.lower()}
            self._schemas.clear()
            self._tables.clear()
            self._staged.clear()
            self._table_cred_resolvers.clear()
            self._location_resolver = None
            self._schema_pages.clear()
            self._table_pages.clear()
            self._config_body = copy.deepcopy(DEFAULT_UC_DELTA_CONFIG)
            self._oauth_tokens.clear()
            self._oauth_default_expires_in = 3600
            self._oauth_counter = 0
            self._oauth_requests.clear()
            self._delta_create_requests.clear()
            self._delta_update_requests.clear()
            self._legacy_commit_requests.clear()
            self._legacy_create_requests.clear()
            self.required_protocol = copy.deepcopy(DEFAULT_UC_REQUIRED_PROTOCOL)
            self.required_properties = copy.deepcopy(DEFAULT_UC_REQUIRED_PROPERTIES)
            self._faults.clear()
            self._requests.clear()
            self._before_response = None
            if not keep_mode:
                self.legacy_mode = False

    def add_catalog(self, name: str) -> None:
        with self._lock:
            self._catalogs.add(name.lower())

    def remove_catalog(self, name: str) -> None:
        with self._lock:
            self._catalogs.discard(name.lower())

    def clear_page_overrides(self) -> None:
        with self._lock:
            self._schema_pages.clear()
            self._table_pages.clear()

    def set_config_body(self, body: dict[str, Any]) -> None:
        with self._lock:
            self._config_body = copy.deepcopy(body)

    def set_location_resolver(self, resolver: Callable[[str, str, str], str] | None) -> None:
        with self._lock:
            self._location_resolver = resolver

    def set_table_credential_resolver(
        self,
        catalog: str,
        schema: str,
        table: str,
        resolver: Callable[[str, str, str, str, str, str | None], list[dict[str, Any]]] | None,
    ) -> None:
        key = (catalog.lower(), schema.lower(), table.lower())
        with self._lock:
            if resolver is None:
                self._table_cred_resolvers.pop(key, None)
            else:
                self._table_cred_resolvers[key] = resolver

    def set_schema_pages(self, catalog: str, pages: list[tuple[list[dict[str, Any]], str | None]]) -> None:
        with self._lock:
            self._schema_pages[catalog.lower()] = pages

    def set_table_pages(self, catalog: str, schema: str, pages: list[tuple[list[dict[str, Any]], str | None]]) -> None:
        with self._lock:
            self._table_pages[(catalog.lower(), schema.lower())] = pages

    def enqueue_oauth_tokens(self, tokens: list[tuple[str, int]]) -> None:
        with self._lock:
            self._oauth_tokens.extend(tokens)

    def oauth_requests(self) -> list[dict[str, Any]]:
        with self._lock:
            return copy.deepcopy(self._oauth_requests)

    def delta_create_requests(self) -> list[dict[str, Any]]:
        with self._lock:
            return copy.deepcopy(self._delta_create_requests)

    def delta_update_requests(self) -> list[dict[str, Any]]:
        with self._lock:
            return copy.deepcopy(self._delta_update_requests)

    def legacy_commit_requests(self) -> list[dict[str, Any]]:
        with self._lock:
            return copy.deepcopy(self._legacy_commit_requests)

    def legacy_create_requests(self) -> list[dict[str, Any]]:
        with self._lock:
            return copy.deepcopy(self._legacy_create_requests)

    def put_schema(
        self,
        schema: str,
        *,
        catalog: str | None = None,
        comment: str | None = None,
        properties: dict[str, str] | None = None,
    ) -> None:
        cat = catalog or self.default_catalog
        with self._lock:
            self._catalogs.add(cat.lower())
            self._schemas[(cat.lower(), schema.lower())] = _UcSchema(
                catalog_name=cat,
                name=schema,
                comment=comment,
                properties=dict(properties or {}),
            )

    def put_table(
        self,
        schema: str,
        table: str,
        *,
        catalog: str | None = None,
        table_id: str | None = None,
        table_type: str = "MANAGED",
        data_source_format: str | None = "DELTA",
        storage_location: str | None = None,
        columns: list[dict[str, Any]] | None = None,
        partition_columns: list[str] | None = None,
        properties: dict[str, str] | None = None,
        comment: str | None = None,
        commits: list[dict[str, Any]] | None = None,
        latest_table_version: int | None = 0,
        omit_latest_table_version: bool = False,
        delta_table_uuid_override: str | None = None,
        delta_properties_override: dict[str, Any] | None = None,
        max_unbackfilled_commits: int | None = None,
        preview_commits_page_size: int | None = None,
    ) -> _UcTable:
        cat = catalog or self.default_catalog
        tid = table_id or str(uuid.uuid4())
        props = dict(properties or {})
        props.setdefault("io.unitycatalog.tableId", tid)
        entry = _UcTable(
            catalog_name=cat,
            schema_name=schema,
            name=table,
            table_id=tid,
            table_type=table_type,
            data_source_format=data_source_format,
            storage_location=storage_location,
            columns=copy.deepcopy(columns) if columns is not None else [],
            partition_columns=list(partition_columns or []),
            properties=props,
            comment=comment,
            commits=copy.deepcopy(commits or []),
            latest_table_version=latest_table_version,
            omit_latest_table_version=omit_latest_table_version,
            delta_table_uuid_override=delta_table_uuid_override,
            delta_properties_override=(
                copy.deepcopy(delta_properties_override) if delta_properties_override is not None else None
            ),
            max_unbackfilled_commits=max_unbackfilled_commits,
            preview_commits_page_size=preview_commits_page_size,
        )
        with self._lock:
            self._catalogs.add(cat.lower())
            self._schemas.setdefault((cat.lower(), schema.lower()), _UcSchema(catalog_name=cat, name=schema))
            self._tables[(cat.lower(), schema.lower(), table.lower())] = entry
        return entry

    def get_table_entry(self, schema: str, table: str, *, catalog: str | None = None) -> _UcTable | None:
        cat = catalog or self.default_catalog
        with self._lock:
            return self._tables.get((cat.lower(), schema.lower(), table.lower()))

    def add_ratified_commit(
        self,
        schema: str,
        table: str,
        *,
        version: int,
        file_name: str,
        file_size: int,
        timestamp: int,
        file_modification_timestamp: int | None = None,
        catalog: str | None = None,
        update_latest_version: bool = True,
    ) -> None:
        cat = catalog or self.default_catalog
        with self._lock:
            entry = self._tables[(cat.lower(), schema.lower(), table.lower())]
            entry.commits = [c for c in entry.commits if c["version"] != version]
            entry.commits.append(
                {
                    "version": version,
                    "timestamp": timestamp,
                    "file-name": file_name,
                    "file-size": file_size,
                    "file-modification-timestamp": (
                        timestamp if file_modification_timestamp is None else file_modification_timestamp
                    ),
                }
            )
            if update_latest_version:
                entry.latest_table_version = max(
                    entry.latest_table_version if entry.latest_table_version is not None else -1,
                    version,
                )

    # -- Internal serialization helpers -------------------------------------

    def _schema_json(self, schema: _UcSchema) -> dict[str, Any]:
        out: dict[str, Any] = {
            "name": schema.name,
            "catalog_name": schema.catalog_name,
            "full_name": f"{schema.catalog_name}.{schema.name}",
            "created_at": schema.created_at,
        }
        if schema.comment is not None:
            out["comment"] = schema.comment
        if schema.properties:
            out["properties"] = dict(schema.properties)
        return out

    def _table_info_json(self, tbl: _UcTable) -> dict[str, Any]:
        out: dict[str, Any] = {
            "name": tbl.name,
            "catalog_name": tbl.catalog_name,
            "schema_name": tbl.schema_name,
            "table_type": tbl.table_type,
            "table_id": tbl.table_id,
            "created_at": tbl.created_at,
            "updated_at": tbl.updated_at,
            "properties": dict(tbl.properties),
        }
        if tbl.data_source_format is not None:
            out["data_source_format"] = tbl.data_source_format
        if tbl.storage_location is not None:
            out["storage_location"] = tbl.storage_location
        if tbl.columns is not None:
            out["columns"] = copy.deepcopy(tbl.columns)
        if tbl.comment is not None:
            out["comment"] = tbl.comment
        return out

    def _delta_load_metadata(self, tbl: _UcTable) -> dict[str, Any]:
        props = (
            copy.deepcopy(tbl.delta_properties_override)
            if tbl.delta_properties_override is not None
            else dict(tbl.properties)
        )
        meta: dict[str, Any] = {
            "etag": tbl.etag,
            "table-type": tbl.table_type,
            "table-uuid": tbl.delta_table_uuid_override or tbl.table_id,
            "location": tbl.storage_location or "",
            "created-time": tbl.created_at,
            "updated-time": tbl.updated_at,
            "columns": {"type": "struct", "fields": []},
            "properties": props,
        }
        if tbl.partition_columns:
            meta["partition-columns"] = list(tbl.partition_columns)
        if tbl.comment is not None:
            meta["comment"] = tbl.comment
        return meta

    def _resolve_credentials(
        self,
        catalog: str,
        schema: str,
        table: str,
        location: str,
        operation: str,
        staging_table_id: str | None,
    ) -> list[dict[str, Any]]:
        key = (catalog.lower(), schema.lower(), table.lower())
        with self._lock:
            resolver = self._table_cred_resolvers.get(key) or self.credential_resolver
        if resolver is None:
            return []
        return copy.deepcopy(resolver(catalog, schema, table, location, operation, staging_table_id))

    # -- Main HTTP router ---------------------------------------------------

    def _strip_uc_prefix(self, path: str) -> str:
        if path == UC_API_PREFIX:
            return "/"
        if path.startswith(UC_API_PREFIX + "/"):
            return path[len(UC_API_PREFIX) :]
        return path

    def _route(self, req: _CatalogRequest) -> tuple[int, bytes | dict[str, Any], dict[str, str]]:
        # OAuth workspace token endpoint lives at host root (`/oidc/v1/token`).
        if req.path == "/oidc/v1/token" and req.method == "POST":
            return self._handle_oidc_token(req)

        rel = self._strip_uc_prefix(req.path)

        # Delta REST API (`/delta/v1/...`)
        if rel.startswith("/delta/v1"):
            return self._route_delta_v1(rel, req)

        # Legacy Delta commit API (`/delta/preview/commits`)
        if rel == "/delta/preview/commits":
            if req.method == "GET":
                return self._handle_legacy_get_commits(req)
            if req.method == "POST":
                return self._handle_legacy_commit(req)

        # Standard Unity Catalog REST endpoints
        if rel == "/schemas":
            if req.method == "GET":
                return self._handle_list_schemas(req)
            if req.method == "POST":
                return self._handle_create_schema(req)

        if rel.startswith("/schemas/"):
            full_name = rel[len("/schemas/") :]
            if req.method == "GET":
                return self._handle_get_schema(full_name)
            if req.method == "DELETE":
                return self._handle_delete_schema(full_name, req)

        if rel == "/staging-tables" and req.method == "POST":
            return self._handle_legacy_staging_table(req)

        if rel == "/tables":
            if req.method == "GET":
                return self._handle_list_tables(req)
            if req.method == "POST":
                return self._handle_legacy_create_table(req)

        if rel.startswith("/tables/"):
            full_name = rel[len("/tables/") :]
            if req.method == "GET":
                return self._handle_get_table(full_name)
            if req.method == "DELETE":
                return self._handle_delete_table(full_name)

        return _uc_error(404, "ENDPOINT_NOT_FOUND", f"Unsupported route: {req.method} {req.path}")

    # -- OIDC handler -------------------------------------------------------

    def _handle_oidc_token(self, req: _CatalogRequest) -> tuple[int, dict[str, Any], dict[str, str]]:
        form = {k: v[0] if len(v) == 1 else v for k, v in urllib.parse.parse_qs(req.raw_body.decode("utf-8")).items()}
        with self._lock:
            self._oauth_requests.append({"headers": dict(req.headers), "form": form})
            if self._oauth_tokens:
                token, expires_in = self._oauth_tokens.pop(0)
            else:
                self._oauth_counter += 1
                token = f"uc-oauth-token-{self._oauth_counter}"
                expires_in = self._oauth_default_expires_in
        return 200, {"access_token": token, "token_type": "Bearer", "expires_in": expires_in}, {}

    # -- Unity Catalog REST handlers ----------------------------------------

    def _handle_list_schemas(self, req: _CatalogRequest) -> tuple[int, dict[str, Any], dict[str, str]]:
        catalog = req.query_params.get("catalog_name", [self.default_catalog])[0]
        page_token = req.query_params.get("page_token", [None])[0]
        with self._lock:
            custom = self._schema_pages.get(catalog.lower())
            if custom is not None:
                idx = int(page_token.removeprefix("p")) if page_token and page_token.startswith("p") else 0
                if idx < len(custom):
                    schemas_page, next_tok = custom[idx]
                    resp: dict[str, Any] = {"schemas": copy.deepcopy(schemas_page)}
                    if next_tok is not None:
                        resp["next_page_token"] = next_tok
                    return 200, resp, {}
                return 200, {"schemas": []}, {}
            items = [self._schema_json(s) for (c, _), s in sorted(self._schemas.items()) if c == catalog.lower()]
        return 200, {"schemas": items}, {}

    def _handle_create_schema(self, req: _CatalogRequest) -> tuple[int, dict[str, Any], dict[str, str]]:
        body = req.json_body or {}
        cat = str(body["catalog_name"])
        name = str(body["name"])
        key = (cat.lower(), name.lower())
        with self._lock:
            if key in self._schemas:
                return _uc_error(400, "SCHEMA_ALREADY_EXISTS", f"Schema {cat}.{name} already exists")
            self._catalogs.add(cat.lower())
            entry = _UcSchema(
                catalog_name=cat,
                name=name,
                comment=body.get("comment"),
                properties=dict(body.get("properties") or {}),
            )
            self._schemas[key] = entry
        return 200, self._schema_json(entry), {}

    def _handle_get_schema(self, full_name: str) -> tuple[int, dict[str, Any], dict[str, str]]:
        parts = full_name.split(".", 1)
        expected_parts = 2
        if len(parts) != expected_parts:
            return _uc_error(404, "SCHEMA_DOES_NOT_EXIST", f"Schema not found: {full_name}")
        key = (parts[0].lower(), parts[1].lower())
        with self._lock:
            entry = self._schemas.get(key)
        if entry is None:
            return _uc_error(404, "SCHEMA_DOES_NOT_EXIST", f"Schema not found: {full_name}")
        return 200, self._schema_json(entry), {}

    def _handle_delete_schema(
        self, full_name: str, req: _CatalogRequest
    ) -> tuple[int, bytes | dict[str, Any], dict[str, str]]:
        parts = full_name.split(".", 1)
        expected_parts = 2
        if len(parts) != expected_parts:
            return _uc_error(404, "SCHEMA_DOES_NOT_EXIST", f"Schema not found: {full_name}")
        key = (parts[0].lower(), parts[1].lower())
        force = req.query_params.get("force", ["false"])[0].lower() == "true"
        with self._lock:
            if key not in self._schemas:
                return _uc_error(404, "SCHEMA_DOES_NOT_EXIST", f"Schema not found: {full_name}")
            child_keys = [k for k in self._tables if k[0] == key[0] and k[1] == key[1]]
            if child_keys and not force:
                return _uc_error(400, "SCHEMA_NOT_EMPTY", f"Schema {full_name} is not empty")
            for ck in child_keys:
                self._tables.pop(ck, None)
            self._schemas.pop(key, None)
        return 200, {}, {}

    def _handle_list_tables(self, req: _CatalogRequest) -> tuple[int, dict[str, Any], dict[str, str]]:
        catalog = req.query_params.get("catalog_name", [self.default_catalog])[0]
        schema = req.query_params.get("schema_name", [""])[0]
        page_token = req.query_params.get("page_token", [None])[0]
        with self._lock:
            custom = self._table_pages.get((catalog.lower(), schema.lower()))
            if custom is not None:
                idx = int(page_token.removeprefix("p")) if page_token and page_token.startswith("p") else 0
                if idx < len(custom):
                    tables_page, next_tok = custom[idx]
                    resp: dict[str, Any] = {"tables": copy.deepcopy(tables_page)}
                    if next_tok is not None:
                        resp["next_page_token"] = next_tok
                    return 200, resp, {}
                return 200, {"tables": []}, {}
            items = [
                self._table_info_json(t)
                for (c, s, _), t in sorted(self._tables.items())
                if c == catalog.lower() and s == schema.lower()
            ]
        return 200, {"tables": items}, {}

    def _handle_get_table(self, full_name: str) -> tuple[int, dict[str, Any], dict[str, str]]:
        parts = full_name.split(".", 2)
        expected_parts = 3
        if len(parts) != expected_parts:
            return _uc_error(404, "TABLE_DOES_NOT_EXIST", f"Table not found: {full_name}")
        key = (parts[0].lower(), parts[1].lower(), parts[2].lower())
        with self._lock:
            entry = self._tables.get(key)
        if entry is None:
            return _uc_error(404, "TABLE_DOES_NOT_EXIST", f"Table not found: {full_name}")
        return 200, self._table_info_json(entry), {}

    def _handle_delete_table(self, full_name: str) -> tuple[int, dict[str, Any], dict[str, str]]:
        parts = full_name.split(".", 2)
        expected_parts = 3
        if len(parts) != expected_parts:
            return _uc_error(404, "TABLE_DOES_NOT_EXIST", f"Table not found: {full_name}")
        key = (parts[0].lower(), parts[1].lower(), parts[2].lower())
        with self._lock:
            removed = self._tables.pop(key, None)
        if removed is None:
            return _uc_error(404, "TABLE_DOES_NOT_EXIST", f"Table not found: {full_name}")
        return 200, {}, {}

    def _handle_legacy_staging_table(self, req: _CatalogRequest) -> tuple[int, dict[str, Any], dict[str, str]]:
        body = req.json_body or {}
        cat = str(body["catalog_name"])
        schema = str(body["schema_name"])
        name = str(body["name"])
        key = (cat.lower(), schema.lower(), name.lower())
        with self._lock:
            if (cat.lower(), schema.lower()) not in self._schemas:
                return _uc_error(404, "SCHEMA_DOES_NOT_EXIST", f"Schema not found: {cat}.{schema}")
            if key in self._tables:
                return _uc_error(409, "TABLE_ALREADY_EXISTS", f"Table already exists: {cat}.{schema}.{name}")
            tid = str(uuid.uuid4())
            loc = (
                self._location_resolver(cat, schema, name)
                if self._location_resolver is not None
                else f"{self.warehouse}/{cat}/{schema}/{name}-{tid[:8]}"
            )
            self._staged[tid] = _UcStagedTable(tid, cat, schema, name, loc)
        return 200, {"id": tid, "name": name, "catalog_name": cat, "schema_name": schema, "staging_location": loc}, {}

    def _handle_legacy_create_table(self, req: _CatalogRequest) -> tuple[int, dict[str, Any], dict[str, str]]:
        body = req.json_body or {}
        cat = str(body["catalog_name"])
        schema = str(body["schema_name"])
        name = str(body["name"])
        key = (cat.lower(), schema.lower(), name.lower())
        with self._lock:
            self._legacy_create_requests.append(copy.deepcopy(body))
            if (cat.lower(), schema.lower()) not in self._schemas:
                return _uc_error(404, "SCHEMA_DOES_NOT_EXIST", f"Schema not found: {cat}.{schema}")
            if key in self._tables:
                return _uc_error(409, "TABLE_ALREADY_EXISTS", f"Table already exists: {cat}.{schema}.{name}")
            props = dict(body.get("properties") or {})
            tid = props.get("io.unitycatalog.tableId") or str(uuid.uuid4())
            props["io.unitycatalog.tableId"] = tid
            if body.get("table_type") == "MANAGED" and body.get("data_source_format") == "DELTA":
                props.setdefault("delta.feature.catalogManaged", "supported")
                props.setdefault("delta.enableInCommitTimestamps", "true")
            cols = copy.deepcopy(body.get("columns") or [])
            part_cols = [c["name"] for c in cols if c.get("partition_index") is not None]
            entry = _UcTable(
                catalog_name=cat,
                schema_name=schema,
                name=name,
                table_id=tid,
                table_type=str(body.get("table_type", "MANAGED")),
                data_source_format=body.get("data_source_format"),
                storage_location=body.get("storage_location"),
                columns=cols,
                partition_columns=part_cols,
                properties=props,
                comment=body.get("comment"),
                latest_table_version=-1,
            )
            self._tables[key] = entry
        return 200, self._table_info_json(entry), {}

    # -- Legacy Delta commit API (`/delta/preview/commits`) ------------------

    def _find_table_by_id(self, table_id: str) -> _UcTable | None:
        tid_low = table_id.lower()
        for tbl in self._tables.values():
            if tbl.table_id.lower() == tid_low:
                return tbl
        return None

    def _handle_legacy_get_commits(self, req: _CatalogRequest) -> tuple[int, dict[str, Any], dict[str, str]]:
        body = req.json_body or {}
        table_id = str(body.get("table_id", ""))
        start_version = int(body.get("start_version", 0))
        end_version = body.get("end_version")
        with self._lock:
            tbl = self._find_table_by_id(table_id)
            if tbl is None:
                return _uc_error(404, "TABLE_DOES_NOT_EXIST", f"Table not found: {table_id}")
            matching = [
                c
                for c in sorted(tbl.commits, key=lambda x: x["version"])
                if c["version"] >= start_version and (end_version is None or c["version"] <= int(end_version))
            ]
            if tbl.preview_commits_page_size is not None:
                matching = matching[: tbl.preview_commits_page_size]
            wire_commits = [
                {
                    "version": c["version"],
                    "timestamp": c["timestamp"],
                    "file_name": c["file-name"],
                    "file_size": c["file-size"],
                    "file_modification_timestamp": c["file-modification-timestamp"],
                }
                for c in matching
            ]
            latest = tbl.latest_table_version if tbl.latest_table_version is not None else -1
        return 200, {"commits": wire_commits, "latest_table_version": latest}, {}

    def _handle_legacy_commit(self, req: _CatalogRequest) -> tuple[int, dict[str, Any], dict[str, str]]:
        body = req.json_body or {}
        table_id = str(body.get("table_id", ""))
        commit_info = body.get("commit_info") or {}
        backfilled = body.get("latest_backfilled_version")
        with self._lock:
            self._legacy_commit_requests.append(copy.deepcopy(body))
            tbl = self._find_table_by_id(table_id)
            if tbl is None:
                return _uc_error(404, "TABLE_DOES_NOT_EXIST", f"Table not found: {table_id}")
            if backfilled is not None:
                bf = int(backfilled)
                tbl.commits = [c for c in tbl.commits if c["version"] > bf]
                tbl.latest_table_version = max(tbl.latest_table_version or -1, bf)
            if commit_info:
                ver = int(commit_info["version"])
                if tbl.max_unbackfilled_commits is not None and len(tbl.commits) >= tbl.max_unbackfilled_commits:
                    return _uc_error(429, "RESOURCE_EXHAUSTED", "Max unbackfilled commits reached")
                if tbl.latest_table_version is not None and ver <= tbl.latest_table_version:
                    return _uc_error(409, "COMMIT_CONFLICT", f"Commit version {ver} already exists")
                tbl.commits.append(
                    {
                        "version": ver,
                        "timestamp": int(commit_info["timestamp"]),
                        "file-name": commit_info["file_name"],
                        "file-size": int(commit_info["file_size"]),
                        "file-modification-timestamp": int(commit_info["file_modification_timestamp"]),
                    }
                )
                tbl.latest_table_version = max(tbl.latest_table_version or -1, ver)
        return 200, {}, {}

    # -- Delta REST API (`/delta/v1/...`) -----------------------------------

    def _route_delta_v1(self, rel: str, req: _CatalogRequest) -> tuple[int, bytes | dict[str, Any], dict[str, str]]:
        if self.legacy_mode:
            return _uc_error(404, "ENDPOINT_NOT_FOUND", f"Delta REST API disabled: {rel}")

        if rel == "/delta/v1/config" and req.method == "GET":
            catalog = req.query_params.get("catalog", [""])[0]
            with self._lock:
                if catalog and catalog.lower() not in self._catalogs:
                    return _delta_error(404, "NoSuchCatalogException", f"Catalog not found: {catalog}")
                body = copy.deepcopy(self._config_body)
            return 200, body, {}

        parts = [urllib.parse.unquote(p) for p in rel.strip("/").split("/") if p]
        match parts:
            case ["delta", "v1", "staging-tables", table_id, "credentials"] if req.method == "GET":
                return self._handle_delta_staging_credentials(table_id)
            case ["delta", "v1", "catalogs", cat, "schemas", schema, "staging-tables"] if req.method == "POST":
                return self._handle_delta_create_staging_table(cat, schema, req)
            case ["delta", "v1", "catalogs", cat, "schemas", schema, "tables"] if req.method == "POST":
                return self._handle_delta_create_table(cat, schema, req)
            case ["delta", "v1", "catalogs", cat, "schemas", schema, "tables", table]:
                if req.method == "GET":
                    return self._handle_delta_load_table(cat, schema, table)
                if req.method == "POST":
                    return self._handle_delta_update_table(cat, schema, table, req)
                if req.method == "DELETE":
                    return self._handle_delete_table(f"{cat}.{schema}.{table}")
            case ["delta", "v1", "catalogs", cat, "schemas", schema, "tables", table, "credentials"] if (
                req.method == "GET"
            ):
                return self._handle_delta_table_credentials(cat, schema, table, req)

        return _delta_error(404, "NoSuchResourceException", f"Unsupported Delta REST route: {req.method} {rel}")

    def _handle_delta_create_staging_table(
        self, cat: str, schema: str, req: _CatalogRequest
    ) -> tuple[int, dict[str, Any], dict[str, str]]:
        body = req.json_body or {}
        name = str(body["name"])
        key = (cat.lower(), schema.lower(), name.lower())
        with self._lock:
            if (cat.lower(), schema.lower()) not in self._schemas:
                return _delta_error(404, "NoSuchSchemaException", f"Schema not found: {cat}.{schema}")
            if key in self._tables:
                return _delta_error(409, "AlreadyExistsException", f"Table already exists: {cat}.{schema}.{name}")
            tid = str(uuid.uuid4())
            loc = (
                self._location_resolver(cat, schema, name)
                if self._location_resolver is not None
                else f"{self.warehouse}/{cat}/{schema}/{name}-{tid[:8]}"
            )
            self._staged[tid] = _UcStagedTable(tid, cat, schema, name, loc)
            req_proto = copy.deepcopy(self.required_protocol)
            req_props = copy.deepcopy(self.required_properties)
        creds = self._resolve_credentials(cat, schema, name, loc, "READ_WRITE", tid)
        return (
            200,
            {
                "table-id": tid,
                "table-type": "MANAGED",
                "location": loc,
                "storage-credentials": creds,
                "required-protocol": req_proto,
                "required-properties": req_props,
            },
            {},
        )

    def _handle_delta_create_table(
        self, cat: str, schema: str, req: _CatalogRequest
    ) -> tuple[int, dict[str, Any], dict[str, str]]:
        body = req.json_body or {}
        name = str(body["name"])
        location = str(body["location"])
        props = dict(body.get("properties") or {})
        protocol = body.get("protocol") or {}
        for feat in (*(protocol.get("reader-features") or []), *(protocol.get("writer-features") or [])):
            props[f"delta.feature.{feat}"] = "supported"
        part_cols = list(body.get("partition-columns") or [])
        columns_wire = (body.get("columns") or {}).get("fields") or []
        uc_cols = [_wire_type_to_uc_column(idx, f, part_cols) for idx, f in enumerate(columns_wire)]
        key = (cat.lower(), schema.lower(), name.lower())
        with self._lock:
            self._delta_create_requests.append(copy.deepcopy(body))
            if (cat.lower(), schema.lower()) not in self._schemas:
                return _delta_error(404, "NoSuchSchemaException", f"Schema not found: {cat}.{schema}")
            if key in self._tables:
                return _delta_error(409, "AlreadyExistsException", f"Table already exists: {cat}.{schema}.{name}")
            tid = props.get("io.unitycatalog.tableId")
            if tid is None:
                staged_match = next((s for s in self._staged.values() if s.location == location), None)
                tid = staged_match.table_id if staged_match is not None else str(uuid.uuid4())
            props["io.unitycatalog.tableId"] = tid
            entry = _UcTable(
                catalog_name=cat,
                schema_name=schema,
                name=name,
                table_id=tid,
                table_type=str(body.get("table-type", "MANAGED")),
                data_source_format="DELTA",
                storage_location=location,
                columns=uc_cols,
                partition_columns=part_cols,
                properties=props,
                comment=body.get("comment"),
                latest_table_version=0,
            )
            self._tables[key] = entry
        return 200, {"metadata": self._delta_load_metadata(entry), "commits": [], "latest-table-version": 0}, {}

    def _handle_delta_load_table(self, cat: str, schema: str, table: str) -> tuple[int, dict[str, Any], dict[str, str]]:
        key = (cat.lower(), schema.lower(), table.lower())
        with self._lock:
            entry = self._tables.get(key)
            if entry is None:
                return _delta_error(404, "NoSuchTableException", f"Table not found: {cat}.{schema}.{table}")
            resp: dict[str, Any] = {
                "metadata": self._delta_load_metadata(entry),
                "commits": [copy.deepcopy(c) for c in sorted(entry.commits, key=lambda x: x["version"], reverse=True)],
            }
            if not entry.omit_latest_table_version and entry.latest_table_version is not None:
                resp["latest-table-version"] = entry.latest_table_version
        return 200, resp, {}

    def _handle_delta_update_table(
        self, cat: str, schema: str, table: str, req: _CatalogRequest
    ) -> tuple[int, dict[str, Any], dict[str, str]]:
        body = req.json_body or {}
        requirements = body.get("requirements") or []
        updates = body.get("updates") or []
        key = (cat.lower(), schema.lower(), table.lower())
        with self._lock:
            self._delta_update_requests.append(copy.deepcopy(body))
            entry = self._tables.get(key)
            if entry is None:
                return _delta_error(404, "NoSuchTableException", f"Table not found: {cat}.{schema}.{table}")
            for req_item in requirements:
                if (
                    req_item.get("type") == "assert-table-uuid"
                    and str(req_item.get("uuid", "")).lower() != entry.table_id.lower()
                ):
                    return _delta_error(409, "ConflictException", "Table UUID mismatch")
            # Process backfill update before limit check if both are in the same request.
            for upd in updates:
                if upd.get("action") == "set-latest-backfilled-version":
                    bf = int(upd["latest-published-version"])
                    entry.commits = [c for c in entry.commits if c["version"] > bf]
                    entry.latest_table_version = max(entry.latest_table_version or -1, bf)
            for upd in updates:
                action = upd.get("action")
                if action == "add-commit":
                    commit = copy.deepcopy(upd["commit"])
                    ver = int(commit["version"])
                    if (
                        entry.max_unbackfilled_commits is not None
                        and len(entry.commits) >= entry.max_unbackfilled_commits
                    ):
                        return _delta_error(429, "ResourceExhaustedException", "Max unbackfilled commits reached")
                    if entry.latest_table_version is not None and ver <= entry.latest_table_version:
                        return _delta_error(409, "CommitConflictException", f"Version {ver} already exists")
                    entry.commits.append(commit)
                    entry.latest_table_version = max(entry.latest_table_version or -1, ver)
                elif action == "set-properties":
                    for k, v in (upd.get("updates") or {}).items():
                        entry.properties[str(k)] = str(v)
                elif action == "remove-properties":
                    for k in upd.get("removals") or []:
                        entry.properties.pop(str(k), None)
                elif action == "set-table-comment":
                    entry.comment = upd.get("comment")
                elif action == "set-partition-columns":
                    entry.partition_columns = list(upd.get("partition-columns") or [])
                elif action == "set-columns":
                    fields = (upd.get("columns") or {}).get("fields") or []
                    entry.columns = [
                        _wire_type_to_uc_column(idx, f, entry.partition_columns) for idx, f in enumerate(fields)
                    ]
                elif action == "set-protocol":
                    proto = upd.get("protocol") or {}
                    for feat in (*(proto.get("reader-features") or []), *(proto.get("writer-features") or [])):
                        entry.properties[f"delta.feature.{feat}"] = "supported"
            entry.updated_at = int(time.time() * 1000)
            resp: dict[str, Any] = {
                "metadata": self._delta_load_metadata(entry),
                "commits": [copy.deepcopy(c) for c in sorted(entry.commits, key=lambda x: x["version"], reverse=True)],
            }
            if entry.latest_table_version is not None:
                resp["latest-table-version"] = entry.latest_table_version
        return 200, resp, {}

    def _handle_delta_table_credentials(
        self, cat: str, schema: str, table: str, req: _CatalogRequest
    ) -> tuple[int, dict[str, Any], dict[str, str]]:
        operation = req.query_params.get("operation", ["READ"])[0]
        key = (cat.lower(), schema.lower(), table.lower())
        with self._lock:
            entry = self._tables.get(key)
        if entry is None:
            return _delta_error(404, "NoSuchTableException", f"Table not found: {cat}.{schema}.{table}")
        creds = self._resolve_credentials(cat, schema, table, entry.storage_location or "", operation, None)
        return 200, {"storage-credentials": creds}, {}

    def _handle_delta_staging_credentials(self, table_id: str) -> tuple[int, dict[str, Any], dict[str, str]]:
        with self._lock:
            staged = self._staged.get(table_id)
        if staged is None:
            return _delta_error(404, "NoSuchTableException", f"Staging table not found: {table_id}")
        creds = self._resolve_credentials(
            staged.catalog_name, staged.schema_name, staged.name, staged.location, "READ_WRITE", table_id
        )
        return 200, {"storage-credentials": creds}, {}
