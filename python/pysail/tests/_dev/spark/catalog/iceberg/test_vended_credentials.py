# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

"""Protocol-edge-case Iceberg REST vended credentials tests in local and cluster modes.

Real temporary STS vending (``s3.session-token``, IAM prefix scoping, and audit
verification) is covered end-to-end against Lakekeeper + Silo in
``test_lakekeeper_vended.py``. This module focuses on Iceberg REST protocol edge
cases and regression coverage that Lakekeeper does not emit:

- Legacy ``LoadTableResult.config`` vending and ``storage-credentials`` precedence.
- ``endpoints`` omitted, ``405``/``501`` ``/credentials`` fallback caching,
  ``404 NoSuchTableException`` propagation, and empty ``/credentials`` fallback.
- Multi-prefix routing, ancestor clamping, broad-credential binding for table-owned
  ``write.data.path`` / ``write.metadata.path``, and percent-encoded sub-prefixes
  under spaces and UTF-8 locations.
- ``access-delegation`` / ``header.X-Iceberg-Access-Delegation`` layer precedence.
- Staged CTAS and empty ``CREATE OR REPLACE`` RAII credential cleanup and
  existing-table non-eviction on failure.
- Vended decline, ``NotIssued`` cache invalidation on storage error, and ambient
  S3 fallback.
- S3 virtual-hosted custom endpoint bucket host prefixing.
- Cross-catalog relative ``RENAME TABLE``, ``DROP TABLE``, and
  ``DROP NAMESPACE CASCADE`` eviction, plus case-sensitive table coexistence.
"""

from __future__ import annotations

import json
import socket
import threading
import time
import urllib.parse
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, Any, Literal

import boto3
import pytest
import requests
from botocore.config import Config

from pysail.testing._dev.isolated_server import SailMode, isolated_spark_connect_server
from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.iceberg.conftest import ACCESS_DELEGATION

if TYPE_CHECKING:
    from collections.abc import Generator, Iterator, Mapping

    from pyspark.sql import SparkSession

pytestmark = pytest.mark.timeout(600)

NAMESPACE = "vended_iceberg"
DELEGATION_VALUE = "vended-credentials"
LOAD_CREDENTIALS_ENDPOINT = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials"
LOAD_TABLE_ENDPOINT = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}"
_BUCKET = "icebergdata"
_REGION = "us-east-1"
_VALID_ACCESS_KEY = "admin"
_VALID_SECRET_KEY = "password"  # noqa: S105
_INVALID_ACCESS_KEY = "invalid-access-key"
_INVALID_SECRET_KEY = "invalid-secret-key"  # noqa: S105
_SHORT_EXPIRY_MS = 3_000
_LONG_EXPIRY_MS = 3_600_000

EndpointsMode = Literal["advertised", "omitted", "absent_405", "absent_501"]
VendMode = Literal["storage_credentials", "legacy_config", "none"]


def _unique_name(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:8]}"


def _encode_location_path(location: str) -> str:
    """Percent-encode path segments of an ``s3://bucket/...`` URL while preserving slashes."""
    scheme, rest = location.split("://", 1)
    authority, _, raw_path = rest.partition("/")
    encoded_path = "/".join(urllib.parse.quote(segment, safe="") for segment in raw_path.split("/"))
    return f"{scheme}://{authority}/{encoded_path}" if raw_path else f"{scheme}://{authority}"


@dataclass(frozen=True)
class _RecordedRequest:
    method: str
    path: str
    body: Any
    status: int
    access_delegation: str | None
    vended: bool


@dataclass
class _TableVendPolicy:
    """Per-table credential vending behavior for the in-process REST proxy."""

    mode: VendMode = "storage_credentials"
    root_valid: bool = True
    root_prefix_override: str | None = None
    # Omit the root prefix entry so only `extra_credentials` are vended.
    omit_root_credential: bool = False
    # Extra (prefix_template, valid) entries. Supports `{location}` and `{location_quoted}`.
    extra_credentials: list[tuple[str, bool]] = field(default_factory=list)
    # Optional broad ancestor prefix with invalid credentials to verify longest-prefix wins.
    ancestor_invalid_prefix: str | None = None
    # Put invalid credentials in LoadTableResult.config while storage-credentials holds valid ones.
    legacy_config_invalid: bool = False
    # Put s3.endpoint / client.region / s3.path-style-access only in LoadTableResult.config.
    endpoint_in_table_config_only: bool = False
    # Override the vended s3.endpoint and s3.path-style-access for custom endpoint tests.
    s3_endpoint_override: str | None = None
    path_style_access: bool = True
    # Short expiry testing: stamp once on first delegated loadTable.
    short_expiry_ms: int | None = None
    # When True, delegated loadTable #1 & #2 return the stamped expiry and >= #3 returns a fresh credential.
    refresh_via_load_table: bool = False
    # Omit s3.endpoint / client.region / s3.path-style-access in LoadCredentialsResponse.
    refresh_omit_endpoint: bool = False
    # Override HTTP status returned by GET /credentials (e.g. 404 NoSuchTableException).
    credentials_status_override: int | None = None
    # Return `200 {"storage-credentials": []}` on GET /credentials to trigger legacy config fallback.
    credentials_empty_list: bool = False
    # Inject an error status on POST /tables when `stage-create: true` (e.g. 409 Conflict).
    fail_stage_create_status: int | None = None
    # Inject an error status on table commit (POST /tables/{table} or POST /transactions/commit).
    fail_commit_status: int | None = None
    # Internal state protected by proxy lock.
    stamped_expiry_ms: int | None = None
    delegated_loads: int = 0


class _VendingProxy:
    """In-process Iceberg REST proxy for protocol edge cases not emitted by Lakekeeper."""

    def __init__(
        self,
        url: str,
        target: str,
        s3_endpoint: str,
        *,
        endpoints_mode: EndpointsMode = "advertised",
        default_vend_mode: VendMode = "storage_credentials",
        config_defaults: Mapping[str, str] | None = None,
        config_overrides: Mapping[str, str] | None = None,
        namespace_prefix: str = "",
    ) -> None:
        self.url = url
        self.target = target
        self.s3_endpoint = s3_endpoint
        self.endpoints_mode: EndpointsMode = endpoints_mode
        self.default_vend_mode: VendMode = default_vend_mode
        self.config_defaults: dict[str, str] = dict(config_defaults or {})
        self.config_overrides: dict[str, str] = dict(config_overrides or {})
        self.namespace_prefix = namespace_prefix
        self._lock = threading.Lock()
        self._records: list[_RecordedRequest] = []
        self._policies: dict[str, _TableVendPolicy] = {}
        self._table_locations: dict[tuple[str, str], str] = {}

    def mark(self) -> int:
        with self._lock:
            return len(self._records)

    def records_since(self, start: int = 0) -> list[_RecordedRequest]:
        with self._lock:
            return list(self._records[start:])

    def set_policy(self, table: str, policy: _TableVendPolicy) -> None:
        with self._lock:
            self._policies[table] = policy

    def clear_policy(self, table: str) -> None:
        with self._lock:
            self._policies.pop(table, None)

    def get_policy(self, table: str) -> _TableVendPolicy:
        with self._lock:
            policy = self._policies.get(table)
            if policy is not None:
                return policy
        return _TableVendPolicy(mode=self.default_vend_mode)

    def stamped_expiry_ms(self, table: str) -> int | None:
        with self._lock:
            policy = self._policies.get(table)
            return None if policy is None else policy.stamped_expiry_ms

    def record(self, item: _RecordedRequest) -> None:
        with self._lock:
            self._records.append(item)

    def remember_location(self, namespace: str, table: str, location: str) -> None:
        with self._lock:
            self._table_locations[(namespace, table)] = location

    def remembered_location(self, namespace: str, table: str) -> str | None:
        with self._lock:
            return self._table_locations.get((namespace, table))

    def _upstream_namespace(self, namespace: str) -> str:
        return f"{self.namespace_prefix}{namespace}" if self.namespace_prefix else namespace

    def _client_namespace(self, namespace: str) -> str:
        if self.namespace_prefix and namespace.startswith(self.namespace_prefix):
            return namespace.removeprefix(self.namespace_prefix)
        return namespace

    def resolve_location(self, namespace: str, table: str) -> str | None:
        with self._lock:
            location = self._table_locations.get((namespace, table))
        if location is not None:
            return location
        quoted_ns = urllib.parse.quote(self._upstream_namespace(namespace), safe="")
        quoted_table = urllib.parse.quote(table, safe="")
        response = requests.get(
            f"{self.target}/v1/namespaces/{quoted_ns}/tables/{quoted_table}",
            timeout=30,
        )
        if response.status_code != 200:
            return None
        location = response.json().get("metadata", {}).get("location")
        if isinstance(location, str):
            self.remember_location(namespace, table, location)
        return location

    def s3_endpoint_config(
        self,
        *,
        endpoint_override: str | None = None,
        path_style_access: bool = True,
    ) -> dict[str, str]:
        return {
            "s3.endpoint": endpoint_override or self.s3_endpoint,
            "client.region": _REGION,
            "s3.path-style-access": "true" if path_style_access else "false",
        }

    def s3_credential_config(
        self,
        *,
        valid: bool = True,
        include_endpoint: bool = True,
        endpoint_override: str | None = None,
        path_style_access: bool = True,
        expires_at_ms: int | None = None,
    ) -> dict[str, str]:
        cfg: dict[str, str] = {
            "s3.access-key-id": _VALID_ACCESS_KEY if valid else _INVALID_ACCESS_KEY,
            "s3.secret-access-key": _VALID_SECRET_KEY if valid else _INVALID_SECRET_KEY,
        }
        if include_endpoint:
            cfg.update(
                self.s3_endpoint_config(
                    endpoint_override=endpoint_override,
                    path_style_access=path_style_access,
                )
            )
        if expires_at_ms is not None:
            cfg["s3.session-token-expires-at-ms"] = str(expires_at_ms)
        return cfg

    def _expand_prefix(self, template: str, location: str) -> str:
        trimmed = location.rstrip("/")
        quoted = _encode_location_path(trimmed)
        return template.replace("{location_quoted}", quoted).replace("{location}", trimmed)

    def rewrite_config_response(self, payload: dict[str, Any]) -> dict[str, Any]:
        # Strip Docker-internal s3.endpoint so host-side Sail never sees http://seaweedfs:8333.
        for section in ("defaults", "overrides"):
            if isinstance(payload.get(section), dict):
                payload[section].pop("s3.endpoint", None)
        if self.config_defaults:
            payload.setdefault("defaults", {}).update(self.config_defaults)
        if self.config_overrides:
            payload.setdefault("overrides", {}).update(self.config_overrides)

        if self.endpoints_mode == "advertised":
            endpoints = list(payload.get("endpoints") or [])
            if LOAD_TABLE_ENDPOINT not in endpoints:
                endpoints.append(LOAD_TABLE_ENDPOINT)
            if LOAD_CREDENTIALS_ENDPOINT not in endpoints:
                endpoints.append(LOAD_CREDENTIALS_ENDPOINT)
            payload["endpoints"] = endpoints
        elif self.endpoints_mode == "omitted":
            endpoints = [
                ep for ep in (payload.get("endpoints") or []) if not ep.rstrip().endswith("/tables/{table}/credentials")
            ]
            if LOAD_TABLE_ENDPOINT not in endpoints:
                endpoints.append(LOAD_TABLE_ENDPOINT)
            payload["endpoints"] = endpoints
        else:
            payload.pop("endpoints", None)
        return payload

    def apply_table_response(
        self,
        *,
        namespace: str,
        table: str,
        payload: dict[str, Any],
        access_delegation: str | None,
        is_load_table: bool,
    ) -> tuple[dict[str, Any], bool]:
        location = payload.get("metadata", {}).get("location")
        if isinstance(location, str):
            self.remember_location(namespace, table, location)

        # Strip any upstream s3.endpoint so credentials must come from vending.
        if isinstance(payload.get("config"), dict):
            payload["config"].pop("s3.endpoint", None)

        if access_delegation != DELEGATION_VALUE or not isinstance(location, str):
            payload.pop("storage-credentials", None)
            return payload, False

        with self._lock:
            policy = self._policies.get(table)
            if policy is None:
                policy = _TableVendPolicy(mode=self.default_vend_mode)
            if policy.mode == "none":
                payload.pop("storage-credentials", None)
                return payload, False

            expires_at_ms: int | None = None
            if is_load_table and policy.short_expiry_ms is not None:
                policy.delegated_loads += 1
                now_ms = int(time.time() * 1000)
                if policy.stamped_expiry_ms is None:
                    policy.stamped_expiry_ms = now_ms + policy.short_expiry_ms
                if policy.refresh_via_load_table and policy.delegated_loads >= 3:
                    expires_at_ms = now_ms + _LONG_EXPIRY_MS
                else:
                    expires_at_ms = policy.stamped_expiry_ms

            mode = policy.mode
            root_valid = policy.root_valid
            root_prefix = policy.root_prefix_override or location
            omit_root = policy.omit_root_credential
            extra_credentials = list(policy.extra_credentials)
            ancestor_invalid = policy.ancestor_invalid_prefix
            legacy_config_invalid = policy.legacy_config_invalid
            endpoint_in_table_config_only = policy.endpoint_in_table_config_only
            endpoint_override = policy.s3_endpoint_override
            path_style_access = policy.path_style_access

        config = dict(payload.get("config") or {})
        if mode == "legacy_config":
            payload.pop("storage-credentials", None)
            config.update(
                self.s3_credential_config(
                    valid=root_valid,
                    include_endpoint=True,
                    endpoint_override=endpoint_override,
                    path_style_access=path_style_access,
                    expires_at_ms=expires_at_ms,
                )
            )
            payload["config"] = config
            return payload, True

        if endpoint_in_table_config_only:
            config.update(
                self.s3_endpoint_config(
                    endpoint_override=endpoint_override,
                    path_style_access=path_style_access,
                )
            )
        if legacy_config_invalid:
            config.update(
                self.s3_credential_config(
                    valid=False,
                    include_endpoint=endpoint_in_table_config_only,
                    endpoint_override=endpoint_override,
                    path_style_access=path_style_access,
                )
            )
        if config:
            payload["config"] = config

        include_endpoint = not endpoint_in_table_config_only
        entries: list[dict[str, Any]] = []
        if ancestor_invalid is not None:
            entries.append(
                {
                    "prefix": ancestor_invalid,
                    "config": self.s3_credential_config(
                        valid=False,
                        include_endpoint=include_endpoint,
                        endpoint_override=endpoint_override,
                        path_style_access=path_style_access,
                    ),
                }
            )
        if not omit_root:
            entries.append(
                {
                    "prefix": root_prefix,
                    "config": self.s3_credential_config(
                        valid=root_valid,
                        include_endpoint=include_endpoint,
                        endpoint_override=endpoint_override,
                        path_style_access=path_style_access,
                        expires_at_ms=expires_at_ms,
                    ),
                }
            )
        for template, valid in extra_credentials:
            entries.append(
                {
                    "prefix": self._expand_prefix(template, location),
                    "config": self.s3_credential_config(
                        valid=valid,
                        include_endpoint=include_endpoint,
                        endpoint_override=endpoint_override,
                        path_style_access=path_style_access,
                        expires_at_ms=expires_at_ms,
                    ),
                }
            )
        payload["storage-credentials"] = entries
        return payload, True

    def handle_load_credentials(self, namespace: str, table: str) -> tuple[int, dict[str, Any], bool]:
        if self.endpoints_mode in {"absent_405", "absent_501"}:
            status = 405 if self.endpoints_mode == "absent_405" else 501
            return (
                status,
                {
                    "error": {
                        "message": "loadCredentials is not supported",
                        "type": "UnsupportedOperationException",
                        "code": status,
                    }
                },
                False,
            )

        policy = self.get_policy(table)
        if policy.credentials_status_override == 404:
            return (
                404,
                {
                    "error": {
                        "message": f"Table does not exist: {namespace}.{table}",
                        "type": "NoSuchTableException",
                        "code": 404,
                    }
                },
                False,
            )
        if policy.credentials_empty_list:
            return 200, {"storage-credentials": []}, False

        location = self.resolve_location(namespace, table)
        if location is None:
            return (
                404,
                {
                    "error": {
                        "message": f"Table does not exist: {namespace}.{table}",
                        "type": "NoSuchTableException",
                        "code": 404,
                    }
                },
                False,
            )

        fresh_expiry_ms = int(time.time() * 1000) + _LONG_EXPIRY_MS
        include_endpoint = not policy.refresh_omit_endpoint
        root_prefix = policy.root_prefix_override or location
        entries: list[dict[str, Any]] = []
        if not policy.omit_root_credential:
            entries.append(
                {
                    "prefix": root_prefix,
                    "config": self.s3_credential_config(
                        valid=policy.root_valid,
                        include_endpoint=include_endpoint,
                        endpoint_override=policy.s3_endpoint_override,
                        path_style_access=policy.path_style_access,
                        expires_at_ms=fresh_expiry_ms,
                    ),
                }
            )
        for template, valid in policy.extra_credentials:
            entries.append(
                {
                    "prefix": self._expand_prefix(template, location),
                    "config": self.s3_credential_config(
                        valid=valid,
                        include_endpoint=include_endpoint,
                        endpoint_override=policy.s3_endpoint_override,
                        path_style_access=policy.path_style_access,
                        expires_at_ms=fresh_expiry_ms,
                    ),
                }
            )
        return 200, {"storage-credentials": entries}, True

    def rewrite_request_for_namespace_prefix(
        self,
        method: str,
        raw_path: str,
        parts: list[str],
        parsed_body: Any,
    ) -> tuple[str, Any]:
        if not self.namespace_prefix:
            return raw_path, parsed_body
        split = urllib.parse.urlsplit(raw_path)
        new_path = split.path
        if len(parts) >= 3 and parts[0] == "v1" and parts[1] == "namespaces":
            prefixed_parts = list(parts)
            prefixed_parts[2] = self._upstream_namespace(parts[2])
            new_path = "/" + "/".join(urllib.parse.quote(p, safe="") for p in prefixed_parts)
        rebuilt_path = urllib.parse.urlunsplit(("", "", new_path, split.query, ""))

        new_body = parsed_body
        if isinstance(parsed_body, dict):
            new_body = json.loads(json.dumps(parsed_body))
            if method == "POST" and parts == ["v1", "namespaces"] and isinstance(new_body.get("namespace"), list):
                if new_body["namespace"]:
                    new_body["namespace"][0] = self._upstream_namespace(str(new_body["namespace"][0]))
            elif method == "POST" and parts == ["v1", "tables", "rename"]:
                for key in ("source", "destination"):
                    ns_list = new_body.get(key, {}).get("namespace")
                    if isinstance(ns_list, list) and ns_list:
                        ns_list[0] = self._upstream_namespace(str(ns_list[0]))
            elif method == "POST" and parts == ["v1", "transactions", "commit"]:
                for change in new_body.get("table-changes") or []:
                    ns_list = change.get("identifier", {}).get("namespace")
                    if isinstance(ns_list, list) and ns_list:
                        ns_list[0] = self._upstream_namespace(str(ns_list[0]))
        return rebuilt_path, new_body

    def rewrite_response_for_namespace_prefix(self, parts: list[str], payload: dict[str, Any]) -> dict[str, Any]:
        if not self.namespace_prefix:
            return payload
        if parts == ["v1", "namespaces"] and isinstance(payload.get("namespaces"), list):
            payload["namespaces"] = [
                [self._client_namespace(str(ns[0])), *ns[1:]]
                for ns in payload["namespaces"]
                if isinstance(ns, list) and ns and str(ns[0]).startswith(self.namespace_prefix)
            ]
        elif (
            len(parts) == 4
            and parts[0] == "v1"
            and parts[1] == "namespaces"
            and parts[3] == "tables"
            and isinstance(payload.get("identifiers"), list)
        ):
            for ident in payload["identifiers"]:
                ns_list = ident.get("namespace")
                if isinstance(ns_list, list) and ns_list:
                    ns_list[0] = self._client_namespace(str(ns_list[0]))
        elif isinstance(payload.get("namespace"), list) and payload["namespace"]:
            payload["namespace"][0] = self._client_namespace(str(payload["namespace"][0]))
        return payload


def _split_path(raw_path: str) -> tuple[str, list[str]]:
    clean = urllib.parse.urlsplit(raw_path).path
    parts = [urllib.parse.unquote(p) for p in clean.strip("/").split("/") if p]
    return urllib.parse.unquote(clean), parts


@contextmanager
def _vending_proxy(
    target: str,
    s3_endpoint: str,
    *,
    endpoints_mode: EndpointsMode = "advertised",
    default_vend_mode: VendMode = "storage_credentials",
    config_defaults: Mapping[str, str] | None = None,
    config_overrides: Mapping[str, str] | None = None,
    namespace_prefix: str = "",
) -> Iterator[_VendingProxy]:
    proxy_holder: list[_VendingProxy] = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def _send_json(self, status: int, content: bytes, *, head_only: bool = False) -> None:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            if not head_only and content:
                self.wfile.write(content)

        def _check_injected_fault(
            self,
            proxy: _VendingProxy,
            parts: list[str],
            parsed_body: Any,
        ) -> tuple[int, dict[str, Any]] | None:
            # Stage-create 409 fault injection.
            if (
                self.command == "POST"
                and len(parts) == 4
                and parts[0] == "v1"
                and parts[1] == "namespaces"
                and parts[3] == "tables"
                and isinstance(parsed_body, dict)
                and parsed_body.get("stage-create") is True
                and isinstance(parsed_body.get("name"), str)
            ):
                policy = proxy.get_policy(parsed_body["name"])
                if policy.fail_stage_create_status is not None:
                    code = policy.fail_stage_create_status
                    err_type = "AlreadyExistsException" if code == 409 else "ServiceUnavailableException"
                    return code, {
                        "error": {"message": f"Injected stage-create failure ({code})", "type": err_type, "code": code}
                    }

            # Table commit fault injection (POST /tables/{table} or POST /transactions/commit).
            if (
                self.command == "POST"
                and len(parts) == 5
                and parts[0] == "v1"
                and parts[1] == "namespaces"
                and parts[3] == "tables"
            ):
                policy = proxy.get_policy(parts[4])
                if policy.fail_commit_status is not None:
                    code = policy.fail_commit_status
                    return code, {
                        "error": {
                            "message": f"Injected commit failure ({code})",
                            "type": "InternalServerError",
                            "code": code,
                        }
                    }
            if self.command == "POST" and parts == ["v1", "transactions", "commit"] and isinstance(parsed_body, dict):
                for change in parsed_body.get("table-changes") or []:
                    name = change.get("identifier", {}).get("name")
                    if isinstance(name, str):
                        policy = proxy.get_policy(name)
                        if policy.fail_commit_status is not None:
                            code = policy.fail_commit_status
                            return code, {
                                "error": {
                                    "message": f"Injected commit failure ({code})",
                                    "type": "InternalServerError",
                                    "code": code,
                                }
                            }
            return None

        def _handle(self) -> None:
            proxy = proxy_holder[0]
            body = self.rfile.read(int(self.headers.get("content-length", "0")))
            parsed_body = json.loads(body) if body else None
            clean_path, parts = _split_path(self.path)
            delegation = self.headers.get(ACCESS_DELEGATION)

            # Handle GET /v1/namespaces/{ns}/tables/{table}/credentials locally.
            if (
                self.command == "GET"
                and len(parts) == 6
                and parts[0] == "v1"
                and parts[1] == "namespaces"
                and parts[3] == "tables"
                and parts[5] == "credentials"
            ):
                status, payload, vended = proxy.handle_load_credentials(parts[2], parts[4])
                proxy.record(_RecordedRequest(self.command, clean_path, parsed_body, status, delegation, vended))
                self._send_json(status, json.dumps(payload).encode())
                return

            fault = self._check_injected_fault(proxy, parts, parsed_body)
            if fault is not None:
                status, err_payload = fault
                proxy.record(_RecordedRequest(self.command, clean_path, parsed_body, status, delegation, False))
                self._send_json(status, json.dumps(err_payload).encode())
                return

            forward_path, forward_body_obj = proxy.rewrite_request_for_namespace_prefix(
                self.command, self.path, parts, parsed_body
            )
            forward_body = json.dumps(forward_body_obj).encode() if forward_body_obj is not None else (body or None)
            forward_headers = {"Content-Type": "application/json"}
            if delegation is not None:
                forward_headers[ACCESS_DELEGATION] = delegation
            response = requests.request(
                self.command,
                target + forward_path,
                data=forward_body,
                headers=forward_headers,
                timeout=30,
            )

            content = response.content
            vended = False
            if response.status_code == 200 and content:
                if self.command == "GET" and parts == ["v1", "config"]:
                    payload = proxy.rewrite_config_response(response.json())
                    content = json.dumps(payload).encode()
                elif (
                    self.command == "GET"
                    and len(parts) == 5
                    and parts[0] == "v1"
                    and parts[1] == "namespaces"
                    and parts[3] == "tables"
                ):
                    payload, vended = proxy.apply_table_response(
                        namespace=parts[2],
                        table=parts[4],
                        payload=response.json(),
                        access_delegation=delegation,
                        is_load_table=True,
                    )
                    content = json.dumps(payload).encode()
                elif (
                    self.command == "POST"
                    and len(parts) == 4
                    and parts[0] == "v1"
                    and parts[1] == "namespaces"
                    and parts[3] == "tables"
                    and isinstance(parsed_body, dict)
                    and isinstance(parsed_body.get("name"), str)
                ):
                    payload, vended = proxy.apply_table_response(
                        namespace=parts[2],
                        table=parsed_body["name"],
                        payload=response.json(),
                        access_delegation=delegation,
                        is_load_table=False,
                    )
                    content = json.dumps(payload).encode()
                elif proxy.namespace_prefix:
                    payload = proxy.rewrite_response_for_namespace_prefix(parts, response.json())
                    content = json.dumps(payload).encode()

            proxy.record(
                _RecordedRequest(self.command, clean_path, parsed_body, response.status_code, delegation, vended)
            )
            self._send_json(response.status_code, content, head_only=self.command == "HEAD")

        do_GET = _handle  # noqa: N815
        do_POST = _handle  # noqa: N815
        do_DELETE = _handle  # noqa: N815
        do_HEAD = _handle  # noqa: N815

        def log_message(self, *_args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    proxy = _VendingProxy(
        f"http://127.0.0.1:{server.server_port}",
        target,
        s3_endpoint,
        endpoints_mode=endpoints_mode,
        default_vend_mode=default_vend_mode,
        config_defaults=config_defaults,
        config_overrides=config_overrides,
        namespace_prefix=namespace_prefix,
    )
    proxy_holder.append(proxy)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield proxy
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


@contextmanager
def _virtual_hosted_s3_proxy(
    seaweedfs_host_endpoint: str,
    bucket: str,
) -> Iterator[tuple[int, list[str]]]:
    """Local S3 proxy requiring virtual-hosted ``Host: {bucket}.localhost:<port>`` requests.

    Translates virtual-hosted requests to path-style requests against SeaweedFS and
    rejects any request whose ``Host`` header omits the ``{bucket}.`` subdomain with
    HTTP 400.
    """
    observed_hosts: list[str] = []
    lock = threading.Lock()
    expected_prefix = f"{bucket.lower()}."

    class VhostHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args: object) -> None:
            pass

        def _forward(self) -> None:
            host = self.headers.get("Host", "")
            with lock:
                observed_hosts.append(host)
            host_only = host.split(":", 1)[0].lower()
            if not host_only.startswith(expected_prefix):
                body = f"Missing virtual-hosted bucket prefix in Host header: {host!r}".encode()
                self.send_response(400)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(body)
                return

            length = int(self.headers.get("Content-Length") or 0)
            req_body = self.rfile.read(length) if length else None
            auth = self.headers.get("Authorization", "")
            if f"Credential={_VALID_ACCESS_KEY}/" not in auth:
                err = b"<Error><Code>AccessDenied</Code><Message>Invalid vended key</Message></Error>"
                self.send_response(403)
                self.send_header("Content-Type", "application/xml")
                self.send_header("Content-Length", str(len(err)))
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(err)
                return

            # Re-sign the path-style request against SeaweedFS so SeaweedFS validates cleanly.
            from botocore.auth import S3SigV4Auth
            from botocore.awsrequest import AWSRequest
            from botocore.credentials import Credentials

            upstream_path = f"/{bucket}{self.path if self.path.startswith('/') else '/' + self.path}"
            upstream_url = f"{seaweedfs_host_endpoint.rstrip('/')}{upstream_path}"
            fwd_headers = {}
            for key in ("Content-Type", "Range", "If-Match", "If-None-Match"):
                if key in self.headers:
                    fwd_headers[key] = self.headers[key]
            aws_req = AWSRequest(method=self.command, url=upstream_url, data=req_body or b"", headers=fwd_headers)
            S3SigV4Auth(Credentials(_VALID_ACCESS_KEY, _VALID_SECRET_KEY), "s3", _REGION).add_auth(aws_req)
            resp = requests.request(
                self.command,
                upstream_url,
                data=req_body,
                headers=dict(aws_req.headers.items()),
                timeout=30,
            )
            content = resp.content
            self.send_response(resp.status_code)
            for key, value in resp.headers.items():
                if key.lower() not in {"transfer-encoding", "connection", "content-length"}:
                    self.send_header(key, value)
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            if self.command != "HEAD" and content:
                self.wfile.write(content)

        do_GET = _forward  # noqa: N815
        do_PUT = _forward  # noqa: N815
        do_POST = _forward  # noqa: N815
        do_DELETE = _forward  # noqa: N815
        do_HEAD = _forward  # noqa: N815

    server = ThreadingHTTPServer(("127.0.0.1", 0), VhostHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server.server_port, observed_hosts
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@contextmanager
def _vended_server(
    uri: str,
    *,
    mode: SailMode,
    invalid_env: bool = True,
    access_delegation: str | None = DELEGATION_VALUE,
    extra_envs: Mapping[str, str] | None = None,
    catalogs_toml: str | None = None,
) -> Iterator[str]:
    """Start an isolated Sail server with configurable Iceberg REST catalog and AWS env."""
    if catalogs_toml is None:
        options = f', access_delegation="{access_delegation}"' if access_delegation else ""
        catalogs_toml = f'[{{name="sail", type="iceberg-rest", uri="{uri}"{options}}}]'
    envs: dict[str, str] = {"SAIL_CATALOG__LIST": catalogs_toml}
    if invalid_env:
        envs.update(
            {
                "AWS_ACCESS_KEY_ID": _INVALID_ACCESS_KEY,
                "AWS_SECRET_ACCESS_KEY": _INVALID_SECRET_KEY,
                "AWS_ENDPOINT": "http://127.0.0.1:1",
                "AWS_REGION": "invalid-region",
            }
        )
    if extra_envs:
        envs.update(extra_envs)
    with isolated_spark_connect_server(mode=mode, envs=envs) as server:
        yield server.remote


def _load_table_requests(proxy: _VendingProxy, start: int) -> list[tuple[str, int, str | None]]:
    return [
        (r.path.removeprefix("/v1/namespaces/"), r.status, r.access_delegation)
        for r in proxy.records_since(start)
        if r.method == "GET" and "/tables/" in r.path and not r.path.endswith("/credentials")
    ]


def _create_table_requests(proxy: _VendingProxy, start: int) -> list[tuple[str, str | None, bool, int, str | None]]:
    return [
        (
            r.path.removeprefix("/v1/namespaces/"),
            r.body.get("name") if isinstance(r.body, dict) else None,
            bool(r.body.get("stage-create")) if isinstance(r.body, dict) else False,
            r.status,
            r.access_delegation,
        )
        for r in proxy.records_since(start)
        if r.method == "POST" and r.path.endswith("/tables")
    ]


def _load_credentials_requests(proxy: _VendingProxy, start: int) -> list[tuple[str, int]]:
    return [
        (r.path.removeprefix("/v1/namespaces/"), r.status)
        for r in proxy.records_since(start)
        if r.method == "GET" and r.path.endswith("/credentials")
    ]


def _put_s3_object(seaweedfs_host_endpoint: str, key: str, body: bytes) -> str:
    s3 = boto3.client(
        "s3",
        endpoint_url=seaweedfs_host_endpoint,
        aws_access_key_id=_VALID_ACCESS_KEY,
        aws_secret_access_key=_VALID_SECRET_KEY,
        region_name=_REGION,
        config=Config(signature_version="s3v4"),
    )
    s3.put_object(Bucket=_BUCKET, Key=key, Body=body)
    return f"s3://{_BUCKET}/{key}"


def _put_probe_under_location(seaweedfs_host_endpoint: str, location: str) -> str:
    """Put a small JSON probe object inside an S3 table location and return its ``s3://`` URI."""
    prefix = location.split("://", 1)[1].split("/", 1)[1].rstrip("/")
    return _put_s3_object(seaweedfs_host_endpoint, f"{prefix}/probe_{uuid.uuid4().hex[:8]}.json", b'{"probe": 1}\n')


def _wait_past_ms(deadline_ms: int) -> None:
    remaining = (deadline_ms + 300 - int(time.time() * 1000)) / 1000.0
    if remaining > 0:
        time.sleep(remaining)


@pytest.fixture(scope="module", params=["local", "local-cluster"])
def sail_mode(request: pytest.FixtureRequest) -> SailMode:
    return request.param


@pytest.fixture(scope="module")
def vending_catalog(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
) -> Generator[_VendingProxy, None, None]:
    with _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as proxy:
        yield proxy


@pytest.fixture(scope="module")
def remote(sail_mode: SailMode, vending_catalog: _VendingProxy) -> Generator[str, None, None]:
    with _vended_server(vending_catalog.url, mode=sail_mode, invalid_env=True) as server_remote:
        yield server_remote


@pytest.fixture
def new_session(remote: str) -> Generator[SparkSession, None, None]:
    """A fresh Spark session with no pre-installed storage routes."""
    with spark_session_factory(remote) as sessions:
        yield sessions.create()


def test_zero_extra_round_trips_branches_procedures_and_case_sensitivity(
    spark: SparkSession,
    remote: str,
    new_session: SparkSession,
    vending_catalog: _VendingProxy,
    seaweedfs_host_endpoint: str,
) -> None:
    # Negative control: Sail has no valid ambient AWS credentials or endpoint.
    control_path = _put_s3_object(
        seaweedfs_host_endpoint,
        f"vended_control/{uuid.uuid4().hex[:8]}.json",
        b'{"id": 1}\n',
    )
    with pytest.raises(Exception):  # noqa: B017, PT011
        spark.read.json(control_path).collect()

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}").collect()
    table_name = _unique_name("lifecycle")
    ctas_name = _unique_name("ctas")
    conflict_name = _unique_name("conflict")
    branch_name = _unique_name("branch")
    empty_branch_name = _unique_name("empty_branch")
    expire_name = _unique_name("expire")
    cs_suffix = uuid.uuid4().hex[:6]
    cs_lower_name = f"items_cs_{cs_suffix}"
    cs_upper_name = f"ITEMS_CS_{cs_suffix}"

    table = f"{NAMESPACE}.{table_name}"
    ctas = f"{NAMESPACE}.{ctas_name}"
    conflict = f"{NAMESPACE}.{conflict_name}"
    branch_tbl = f"{NAMESPACE}.{branch_name}"
    empty_branch_tbl = f"{NAMESPACE}.{empty_branch_name}"
    expire_tbl = f"{NAMESPACE}.{expire_name}"
    cs_lower = f"{NAMESPACE}.{cs_lower_name}"
    cs_upper = f"{NAMESPACE}.{cs_upper_name}"
    load_path = f"{NAMESPACE}/tables/{table_name}"
    ctas_load_path = f"{NAMESPACE}/tables/{ctas_name}"

    try:
        # 1. CREATE TABLE sends access delegation and makes zero loadCredentials calls.
        start = vending_catalog.mark()
        spark.sql(f"CREATE TABLE {table} (id BIGINT, v BIGINT) USING iceberg").collect()
        assert _create_table_requests(vending_catalog, start) == [
            (f"{NAMESPACE}/tables", table_name, False, 200, DELEGATION_VALUE)
        ]
        assert _load_credentials_requests(vending_catalog, start) == []

        # Duplicate CREATE TABLE maps 409 Conflict to already-exists error.
        with pytest.raises(Exception, match=r"(?i)already exists"):
            spark.sql(f"CREATE TABLE {table} (id BIGINT, v BIGINT) USING iceberg").collect()

        # Staged CTAS 409 Conflict maps to already-exists error.
        vending_catalog.set_policy(conflict_name, _TableVendPolicy(fail_stage_create_status=409))
        with pytest.raises(Exception, match=r"(?i)already exists"):
            spark.sql(f"CREATE TABLE {conflict} USING iceberg AS SELECT 1 AS id").collect()
        vending_catalog.clear_policy(conflict_name)

        # 2. DML + MERGE + TRUNCATE: 1 delegated loadTable (plan), 1 plain (commit), 0 loadCredentials.
        dml_steps = [
            (f"INSERT INTO {table} VALUES (1, 10), (2, 20)", [(1, 10), (2, 20)]),
            (f"INSERT INTO {table} SELECT id + 2, v FROM sail.{table}", [(1, 10), (2, 20), (3, 10), (4, 20)]),
            (f"UPDATE {table} SET v = 0 WHERE id = 1", [(1, 0), (2, 20), (3, 10), (4, 20)]),
            (f"DELETE FROM {table} WHERE id = 2", [(1, 0), (3, 10), (4, 20)]),
            (
                f"MERGE INTO {table} t USING sail.{table} s ON t.id = s.id AND s.id = 3 "
                "WHEN MATCHED THEN UPDATE SET v = s.v + 5",
                [(1, 0), (3, 15), (4, 20)],
            ),
            (f"TRUNCATE TABLE {table}", []),
        ]
        for sql, expected in dml_steps:
            start = vending_catalog.mark()
            spark.sql(sql).collect()
            assert _load_table_requests(vending_catalog, start) == [
                (load_path, 200, DELEGATION_VALUE),
                (load_path, 200, None),
            ], sql
            assert _load_credentials_requests(vending_catalog, start) == [], sql

            read_start = vending_catalog.mark()
            rows = [(r.id, r.v) for r in spark.sql(f"SELECT id, v FROM {table} ORDER BY id").collect()]
            assert rows == expected, sql
            assert _load_table_requests(vending_catalog, read_start) == [(load_path, 200, DELEGATION_VALUE)], sql
            assert _load_credentials_requests(vending_catalog, read_start) == [], sql

        # 3. Staged CTAS + metadata tables (.snapshots, .files): zero loadCredentials calls.
        start = vending_catalog.mark()
        spark.sql(
            f"CREATE TABLE {ctas} USING iceberg AS SELECT id, id * 10 AS v FROM VALUES (1), (2) AS t(id)"
        ).collect()
        assert _create_table_requests(vending_catalog, start) == [
            (f"{NAMESPACE}/tables", ctas_name, True, 200, DELEGATION_VALUE)
        ]
        assert _load_credentials_requests(vending_catalog, start) == []
        assert [(r.id, r.v) for r in new_session.sql(f"SELECT id, v FROM {ctas} ORDER BY id").collect()] == [
            (1, 10),
            (2, 20),
        ]

        start = vending_catalog.mark()
        assert [r.operation for r in new_session.sql(f"SELECT operation FROM {ctas}.snapshots").collect()] == ["append"]
        assert (ctas_load_path, 200, DELEGATION_VALUE) in _load_table_requests(vending_catalog, start)
        assert new_session.sql(f"SELECT count(*) AS n FROM {ctas}.files").first().n >= 1
        assert _load_credentials_requests(vending_catalog, start) == []

        # 4. Branches (empty & populated) and CALL system.expire_snapshots in a fresh session.
        spark.sql(f"CREATE TABLE {empty_branch_tbl} (id BIGINT) USING iceberg").collect()
        new_session.sql(f"ALTER TABLE {empty_branch_tbl} CREATE BRANCH empty_branch").collect()
        assert new_session.sql(f"SELECT * FROM {empty_branch_tbl} VERSION AS OF 'empty_branch'").collect() == []

        spark.sql(f"CREATE TABLE {branch_tbl} (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO {branch_tbl} VALUES (1)").collect()
        spark.sql(f"ALTER TABLE {branch_tbl} CREATE BRANCH audit").collect()
        spark.sql(f"INSERT INTO {branch_tbl}.branch_audit VALUES (2)").collect()
        assert [r.id for r in spark.sql(f"SELECT id FROM {branch_tbl} ORDER BY id").collect()] == [1]
        assert [
            r.id for r in spark.sql(f"SELECT id FROM {branch_tbl} VERSION AS OF 'audit' ORDER BY id").collect()
        ] == [1, 2]

        spark.sql(f"CREATE TABLE {expire_tbl} (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO {expire_tbl} VALUES (1)").collect()
        spark.sql(f"INSERT INTO {expire_tbl} VALUES (2)").collect()
        with spark_session_factory(remote) as sessions:
            fresh = sessions.create()
            start = vending_catalog.mark()
            result = fresh.sql(
                f"CALL system.expire_snapshots('{expire_tbl}', older_than => TIMESTAMP '2099-01-01 00:00:00')"
            ).first()
            assert _load_credentials_requests(vending_catalog, start) == []
            assert result.deleted_manifest_lists_count >= 1
        assert spark.sql(f"SELECT count(*) AS n FROM {expire_tbl}.snapshots").first().n == 1

        # 5. Case-sensitive Iceberg table coexistence and independent route eviction.
        spark.sql(f"CREATE TABLE {cs_lower} (id BIGINT) USING iceberg").collect()
        spark.sql(f"CREATE TABLE {cs_upper} (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO {cs_lower} VALUES (1)").collect()
        spark.sql(f"INSERT INTO {cs_upper} VALUES (2)").collect()
        lower_loc = vending_catalog.resolve_location(NAMESPACE, cs_lower_name)
        upper_loc = vending_catalog.resolve_location(NAMESPACE, cs_upper_name)
        assert lower_loc is not None
        assert upper_loc is not None
        lower_probe = _put_probe_under_location(seaweedfs_host_endpoint, lower_loc)
        upper_probe = _put_probe_under_location(seaweedfs_host_endpoint, upper_loc)
        assert spark.read.json(lower_probe).collect() == [(1,)]
        assert spark.read.json(upper_probe).collect() == [(1,)]

        spark.sql(f"DROP TABLE {cs_lower}").collect()
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.read.json(lower_probe).collect()
        assert spark.read.json(upper_probe).collect() == [(1,)]
        assert [r.id for r in spark.sql(f"SELECT id FROM {cs_upper}").collect()] == [2]
    finally:
        vending_catalog.clear_policy(conflict_name)
        for tbl in (table, ctas, conflict, branch_tbl, empty_branch_tbl, expire_tbl, cs_lower, cs_upper):
            spark.sql(f"DROP TABLE IF EXISTS {tbl}").collect()


def test_staged_create_and_empty_replace_raii_cleanup(
    spark: SparkSession,
    vending_catalog: _VendingProxy,
    seaweedfs_host_endpoint: str,
) -> None:
    """Verify staged CTAS, EXPLAIN, and empty CREATE OR REPLACE evict staging routes via RAII."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}").collect()
    ctas_ok_name = _unique_name("staged_ok")
    ctas_fail_name = _unique_name("staged_fail")
    ctas_plan_fail_name = _unique_name("staged_plan_fail")
    ctas_explain_name = _unique_name("staged_explain")
    empty_ok_name = _unique_name("empty_staged_ok")
    empty_fail_name = _unique_name("empty_staged_fail")
    existing_name = _unique_name("existing_replace_fail")

    ctas_ok = f"{NAMESPACE}.{ctas_ok_name}"
    ctas_fail = f"{NAMESPACE}.{ctas_fail_name}"
    ctas_plan_fail = f"{NAMESPACE}.{ctas_plan_fail_name}"
    ctas_explain = f"{NAMESPACE}.{ctas_explain_name}"
    empty_ok = f"{NAMESPACE}.{empty_ok_name}"
    empty_fail = f"{NAMESPACE}.{empty_fail_name}"
    existing = f"{NAMESPACE}.{existing_name}"

    try:
        # 1. Completed staged CTAS must evict staging credentials when commit finishes.
        spark.sql(f"CREATE TABLE {ctas_ok} USING iceberg AS SELECT 1 AS id").collect()
        ok_loc = vending_catalog.remembered_location(NAMESPACE, ctas_ok_name)
        assert ok_loc is not None
        ok_probe = _put_probe_under_location(seaweedfs_host_endpoint, ok_loc)
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.read.json(ok_probe).collect()

        # 2. Failed staged CTAS commit must evict staging credentials.
        vending_catalog.set_policy(ctas_fail_name, _TableVendPolicy(fail_commit_status=500))
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql(f"CREATE TABLE {ctas_fail} USING iceberg AS SELECT 1 AS id").collect()
        vending_catalog.clear_policy(ctas_fail_name)
        fail_loc = vending_catalog.remembered_location(NAMESPACE, ctas_fail_name)
        assert fail_loc is not None
        fail_probe = _put_probe_under_location(seaweedfs_host_endpoint, fail_loc)
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.read.json(fail_probe).collect()

        # 3. Failed staged CTAS planning (invalid write property) must not leak staging credentials.
        with pytest.raises(Exception, match=r"(?i)unsupported.*avro|format"):
            spark.sql(
                f"CREATE TABLE {ctas_plan_fail} USING iceberg "
                "TBLPROPERTIES ('write.format.default'='avro') AS SELECT 1 AS id"
            ).collect()
        plan_fail_loc = vending_catalog.remembered_location(NAMESPACE, ctas_plan_fail_name)
        if plan_fail_loc is not None:
            plan_fail_probe = _put_probe_under_location(seaweedfs_host_endpoint, plan_fail_loc)
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.read.json(plan_fail_probe).collect()

        # 4. Unexecuted staged CTAS (EXPLAIN builds logical + physical plans then drops them)
        # must evict staging credentials on plan drop.
        spark.sql(f"EXPLAIN CREATE TABLE {ctas_explain} USING iceberg AS SELECT 1 AS id").collect()
        explain_loc = vending_catalog.remembered_location(NAMESPACE, ctas_explain_name)
        if explain_loc is not None:
            explain_probe = _put_probe_under_location(seaweedfs_host_endpoint, explain_loc)
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.read.json(explain_probe).collect()

        # 5. Empty staged CREATE OR REPLACE TABLE (both success and commit failure) must evict
        # staging credentials via RAII guard.
        spark.sql(f"CREATE OR REPLACE TABLE {empty_ok} (id BIGINT) USING iceberg").collect()
        empty_ok_loc = vending_catalog.remembered_location(NAMESPACE, empty_ok_name)
        assert empty_ok_loc is not None
        empty_ok_probe = _put_probe_under_location(seaweedfs_host_endpoint, empty_ok_loc)
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.read.json(empty_ok_probe).collect()

        vending_catalog.set_policy(empty_fail_name, _TableVendPolicy(fail_commit_status=500))
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql(f"CREATE OR REPLACE TABLE {empty_fail} (id BIGINT) USING iceberg").collect()
        vending_catalog.clear_policy(empty_fail_name)
        empty_fail_loc = vending_catalog.remembered_location(NAMESPACE, empty_fail_name)
        assert empty_fail_loc is not None
        empty_fail_probe = _put_probe_under_location(seaweedfs_host_endpoint, empty_fail_loc)
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.read.json(empty_fail_probe).collect()

        # 6. Failed empty REPLACE TABLE on an *existing* table must NOT evict the existing
        # table's active vended credentials.
        spark.sql(f"CREATE TABLE {existing} (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO {existing} VALUES (7)").collect()
        assert [r.id for r in spark.sql(f"SELECT id FROM {existing}").collect()] == [7]
        existing_loc = vending_catalog.resolve_location(NAMESPACE, existing_name)
        assert existing_loc is not None
        existing_probe = _put_probe_under_location(seaweedfs_host_endpoint, existing_loc)
        assert spark.read.json(existing_probe).collect() == [(1,)]

        vending_catalog.set_policy(existing_name, _TableVendPolicy(fail_commit_status=500))
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql(f"REPLACE TABLE {existing} (id BIGINT, label STRING) USING iceberg").collect()
        vending_catalog.clear_policy(existing_name)
        # Existing table's route must still be intact after failed empty replace.
        assert spark.read.json(existing_probe).collect() == [(1,)]
        assert [r.id for r in spark.sql(f"SELECT id FROM {existing}").collect()] == [7]
    finally:
        for name in (ctas_fail_name, empty_fail_name, existing_name):
            vending_catalog.clear_policy(name)
        for tbl in (ctas_ok, ctas_fail, ctas_plan_fail, ctas_explain, empty_ok, empty_fail, existing):
            spark.sql(f"DROP TABLE IF EXISTS {tbl}").collect()


def test_cross_catalog_relative_rename_and_cascade_eviction(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
    sail_mode: SailMode,
) -> None:
    """Verify relative 1/2/3-part RENAME TABLE, DROP TABLE, and DROP NAMESPACE CASCADE eviction.

    Runs two Iceberg REST catalogs (``sail`` as default and ``ice`` as secondary) with
    isolated namespace prefixes so renaming ``ice.db1.t1`` to relative targets ``t2`` and
    ``db2.t2_2p`` must evict only ``ice`` routes and never evict identically named tables
    in ``sail``.
    """
    run_id = uuid.uuid4().hex[:6]
    with (
        _vending_proxy(
            iceberg_rest_endpoint,
            seaweedfs_host_endpoint,
            namespace_prefix=f"sail_{run_id}_",
        ) as sail_proxy,
        _vending_proxy(
            iceberg_rest_endpoint,
            seaweedfs_host_endpoint,
            namespace_prefix=f"ice_{run_id}_",
        ) as ice_proxy,
        _vended_server(
            sail_proxy.url,
            mode=sail_mode,
            invalid_env=True,
            catalogs_toml=(
                f'[{{name="sail", type="iceberg-rest", uri="{sail_proxy.url}", access_delegation="{DELEGATION_VALUE}"}},'
                f' {{name="ice", type="iceberg-rest", uri="{ice_proxy.url}", access_delegation="{DELEGATION_VALUE}"}}]'
            ),
            extra_envs={"SAIL_CATALOG__DEFAULT_CATALOG": "sail"},
        ) as server_remote,
        spark_session_factory(server_remote) as sessions,
    ):
        session = sessions.create()
        session.sql("CREATE NAMESPACE IF NOT EXISTS sail.default").collect()
        session.sql("CREATE NAMESPACE IF NOT EXISTS sail.db2").collect()
        session.sql("CREATE NAMESPACE IF NOT EXISTS ice.db1").collect()
        session.sql("CREATE NAMESPACE IF NOT EXISTS ice.db2").collect()
        try:
            # Install vended routes on sibling tables in default catalog `sail`.
            session.sql("CREATE TABLE sail.default.t2 (id BIGINT) USING iceberg").collect()
            session.sql("INSERT INTO sail.default.t2 VALUES (10)").collect()
            session.sql("CREATE TABLE sail.db2.t2_2p (id BIGINT) USING iceberg").collect()
            session.sql("INSERT INTO sail.db2.t2_2p VALUES (20)").collect()
            sail_def_loc = sail_proxy.resolve_location("default", "t2")
            sail_db2_loc = sail_proxy.resolve_location("db2", "t2_2p")
            assert sail_def_loc is not None
            assert sail_db2_loc is not None
            sail_def_probe = _put_probe_under_location(seaweedfs_host_endpoint, sail_def_loc)
            sail_db2_probe = _put_probe_under_location(seaweedfs_host_endpoint, sail_db2_loc)
            assert session.read.json(sail_def_probe).collect() == [(1,)]
            assert session.read.json(sail_db2_probe).collect() == [(1,)]

            # 1. 1-part relative rename (`ice.db1.t1` -> `t2` == `ice.db1.t2`).
            session.sql("CREATE TABLE ice.db1.t1 (id BIGINT) USING iceberg").collect()
            session.sql("INSERT INTO ice.db1.t1 VALUES (1)").collect()
            ice_loc = ice_proxy.resolve_location("db1", "t1")
            assert ice_loc is not None
            ice_probe = _put_probe_under_location(seaweedfs_host_endpoint, ice_loc)
            assert session.read.json(ice_probe).collect() == [(1,)]

            session.sql("ALTER TABLE ice.db1.t1 RENAME TO t2").collect()
            with pytest.raises(Exception):  # noqa: B017, PT011
                session.read.json(ice_probe).collect()
            assert session.read.json(sail_def_probe).collect() == [(1,)]
            assert session.read.json(sail_db2_probe).collect() == [(1,)]

            # Re-install under `ice.db1.t2`, then 2-part relative rename (`db2.t2_2p` == `ice.db2.t2_2p`).
            assert [r.id for r in session.sql("SELECT id FROM ice.db1.t2").collect()] == [1]
            assert session.read.json(ice_probe).collect() == [(1,)]
            session.sql("ALTER TABLE ice.db1.t2 RENAME TO db2.t2_2p").collect()
            with pytest.raises(Exception):  # noqa: B017, PT011
                session.read.json(ice_probe).collect()
            assert session.read.json(sail_def_probe).collect() == [(1,)]
            assert session.read.json(sail_db2_probe).collect() == [(1,)]

            # Re-install under `ice.db2.t2_2p`, then 3-part explicit rename (`ice.db2.t2_3p`).
            assert [r.id for r in session.sql("SELECT id FROM ice.db2.t2_2p").collect()] == [1]
            assert session.read.json(ice_probe).collect() == [(1,)]
            session.sql("ALTER TABLE ice.db2.t2_2p RENAME TO ice.db2.t2_3p").collect()
            with pytest.raises(Exception):  # noqa: B017, PT011
                session.read.json(ice_probe).collect()
            assert session.read.json(sail_def_probe).collect() == [(1,)]
            assert session.read.json(sail_db2_probe).collect() == [(1,)]

            # 2. DROP NAMESPACE CASCADE evicts routes for all tables inside `ice.db2`.
            assert [r.id for r in session.sql("SELECT id FROM ice.db2.t2_3p").collect()] == [1]
            assert session.read.json(ice_probe).collect() == [(1,)]
            session.sql("DROP NAMESPACE ice.db2 CASCADE").collect()
            with pytest.raises(Exception):  # noqa: B017, PT011
                session.read.json(ice_probe).collect()
            assert session.read.json(sail_def_probe).collect() == [(1,)]
            assert session.read.json(sail_db2_probe).collect() == [(1,)]
        finally:
            for ns_sql in (
                "DROP NAMESPACE IF EXISTS ice.db1 CASCADE",
                "DROP NAMESPACE IF EXISTS ice.db2 CASCADE",
                "DROP NAMESPACE IF EXISTS sail.db2 CASCADE",
                "DROP TABLE IF EXISTS sail.default.t2",
            ):
                session.sql(ns_sql).collect()


def test_legacy_config_vended_credentials_and_precedence(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
    sail_mode: SailMode,
) -> None:
    ns = f"{NAMESPACE}_legacy"
    table_name = _unique_name("legacy")
    ctas_name = _unique_name("legacy_ctas")
    staged_name = _unique_name("legacy_staged")
    ext_name = _unique_name("legacy_ext")
    precedence_name = _unique_name("precedence")
    table = f"{ns}.{table_name}"
    ctas = f"{ns}.{ctas_name}"
    staged = f"{ns}.{staged_name}"
    ext = f"{ns}.{ext_name}"
    precedence = f"{ns}.{precedence_name}"
    legacy_ext_data = f"s3://{_BUCKET}/legacy_ext_{uuid.uuid4().hex[:8]}"

    with (
        _vending_proxy(
            iceberg_rest_endpoint,
            seaweedfs_host_endpoint,
            default_vend_mode="legacy_config",
        ) as proxy,
        # Unset all AWS env vars completely (no AWS_ENDPOINT, no AWS_REGION, no AWS_ACCESS_KEY_ID).
        _vended_server(proxy.url, mode=sail_mode, invalid_env=False) as server_remote,
        spark_session_factory(server_remote) as sessions,
    ):
        session = sessions.create()
        session.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}").collect()
        try:
            start = proxy.mark()
            session.sql(f"CREATE TABLE {table} (id BIGINT, name STRING) USING iceberg").collect()
            session.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')").collect()
            session.sql(f"UPDATE {table} SET name = 'a2' WHERE id = 1").collect()
            session.sql(f"DELETE FROM {table} WHERE id = 2").collect()
            assert [(r.id, r.name) for r in session.sql(f"SELECT id, name FROM {table}").collect()] == [(1, "a2")]

            session.sql(f"CREATE TABLE {ctas} USING iceberg AS SELECT * FROM {table}").collect()
            assert [(r.id, r.name) for r in session.sql(f"SELECT id, name FROM {ctas}").collect()] == [(1, "a2")]

            session.sql(f"REPLACE TABLE {table} USING iceberg AS SELECT 5 AS id, 'replaced' AS name").collect()
            assert [(r.id, r.name) for r in session.sql(f"SELECT id, name FROM {table}").collect()] == [(5, "replaced")]

            session.sql(f"CREATE OR REPLACE TABLE {staged} USING iceberg AS SELECT 6 AS id, 'staged' AS name").collect()
            assert [(r.id, r.name) for r in session.sql(f"SELECT id, name FROM {staged}").collect()] == [(6, "staged")]

            # Legacy config: table-owned write.data.path outside metadata.location
            # must receive a bound route from legacy LoadTableResult.config credentials.
            session.sql(
                f"CREATE TABLE {ext} (id BIGINT) USING iceberg TBLPROPERTIES ('write.data.path'='{legacy_ext_data}')"
            ).collect()
            session.sql(f"INSERT INTO {ext} VALUES (99)").collect()
            fresh = sessions.create()
            assert [r.id for r in fresh.sql(f"SELECT id FROM {ext}").collect()] == [99]
            file_paths = [r.file_path for r in fresh.sql(f"SELECT file_path FROM {ext}.files").collect()]
            assert file_paths
            assert all(path.startswith(f"{legacy_ext_data}/") for path in file_paths), file_paths

            assert _load_credentials_requests(proxy, start) == []

            # storage-credentials takes precedence over invalid keys in LoadTableResult.config,
            # while inheriting non-secret s3.endpoint / client.region / s3.path-style-access from config.
            proxy.set_policy(
                precedence_name,
                _TableVendPolicy(
                    mode="storage_credentials",
                    root_valid=True,
                    legacy_config_invalid=True,
                    endpoint_in_table_config_only=True,
                ),
            )
            session.sql(f"CREATE TABLE {precedence} (id BIGINT) USING iceberg").collect()
            session.sql(f"INSERT INTO {precedence} VALUES (42)").collect()
            assert [r.id for r in session.sql(f"SELECT id FROM {precedence}").collect()] == [42]
        finally:
            proxy.clear_policy(precedence_name)
            for tbl in (table, ctas, staged, ext, precedence):
                session.sql(f"DROP TABLE IF EXISTS {tbl}").collect()


def test_multi_prefix_ancestor_clamping_out_of_root_and_percent_subprefix(
    spark: SparkSession,
    remote: str,
    vending_catalog: _VendingProxy,
) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}").collect()
    ext_name = _unique_name("multi_ext")
    sub_name = _unique_name("multi_sub")
    clamped_name = _unique_name("clamped")
    sibling_name = _unique_name("sibling")
    broad_out_name = _unique_name("broad_out")
    space_name = _unique_name("space_sub")
    utf8_name = _unique_name("utf8_sub")

    ext_table = f"{NAMESPACE}.{ext_name}"
    sub_table = f"{NAMESPACE}.{sub_name}"
    clamped_table = f"{NAMESPACE}.{clamped_name}"
    sibling_table = f"{NAMESPACE}.{sibling_name}"
    broad_out_table = f"{NAMESPACE}.{broad_out_name}"
    space_table = f"{NAMESPACE}.{space_name}"
    utf8_table = f"{NAMESPACE}.{utf8_name}"

    ext_data_prefix = f"s3://{_BUCKET}/vended_ext_{uuid.uuid4().hex[:8]}"
    broad_data_prefix = f"s3://{_BUCKET}/broad_data_{uuid.uuid4().hex[:8]}"
    broad_meta_prefix = f"s3://{_BUCKET}/broad_meta_{uuid.uuid4().hex[:8]}"
    space_loc = f"s3://{_BUCKET}/demo/my table {uuid.uuid4().hex[:8]}"
    utf8_loc = f"s3://{_BUCKET}/demo/café_{uuid.uuid4().hex[:8]}"

    try:
        # 1. Disjoint external data prefix + ALTER TABLE CREATE BRANCH in fresh session.
        vending_catalog.set_policy(
            ext_name,
            _TableVendPolicy(
                mode="storage_credentials",
                root_valid=True,
                extra_credentials=[(ext_data_prefix, True)],
            ),
        )
        spark.sql(
            f"CREATE TABLE {ext_table} (id BIGINT, v STRING) USING iceberg "
            f"TBLPROPERTIES ('write.data.path'='{ext_data_prefix}')"
        ).collect()
        spark.sql(f"INSERT INTO {ext_table} VALUES (1, 'ext_a'), (2, 'ext_b')").collect()
        spark.sql(f"UPDATE {ext_table} SET v = 'ext_updated' WHERE id = 1").collect()
        assert [(r.id, r.v) for r in spark.sql(f"SELECT id, v FROM {ext_table} ORDER BY id").collect()] == [
            (1, "ext_updated"),
            (2, "ext_b"),
        ]
        # Fresh session ALTER TABLE CREATE BRANCH installs all multi-prefix credentials.
        with spark_session_factory(remote) as sessions:
            fresh = sessions.create()
            fresh.sql(f"ALTER TABLE {ext_table} CREATE BRANCH ext_br").collect()
            fresh.sql(f"INSERT INTO {ext_table}.branch_ext_br VALUES (3, 'ext_branch')").collect()
            assert [
                (r.id, r.v)
                for r in fresh.sql(f"SELECT id, v FROM {ext_table} VERSION AS OF 'ext_br' ORDER BY id").collect()
            ] == [(1, "ext_updated"), (2, "ext_b"), (3, "ext_branch")]

        # Flipping only external prefix to invalid breaks data reads while metadata reads work.
        vending_catalog.set_policy(
            ext_name,
            _TableVendPolicy(
                mode="storage_credentials",
                root_valid=True,
                extra_credentials=[(ext_data_prefix, False)],
            ),
        )
        with spark_session_factory(remote) as sessions:
            fresh = sessions.create()
            assert fresh.sql(f"SELECT count(*) AS n FROM {ext_table}.files").first().n >= 1
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh.sql(f"SELECT * FROM {ext_table}").collect()

        # 2. Longest-prefix routing across invalid ancestor, valid root, and data/ sub-prefix.
        vending_catalog.set_policy(
            sub_name,
            _TableVendPolicy(
                mode="storage_credentials",
                root_valid=True,
                ancestor_invalid_prefix=f"s3://{_BUCKET}",
                extra_credentials=[("{location}/data", True)],
            ),
        )
        spark.sql(f"CREATE TABLE {sub_table} (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO {sub_table} VALUES (10), (20)").collect()
        assert [r.id for r in spark.sql(f"SELECT id FROM {sub_table} ORDER BY id").collect()] == [10, 20]

        vending_catalog.set_policy(
            sub_name,
            _TableVendPolicy(
                mode="storage_credentials",
                root_valid=True,
                extra_credentials=[("{location}/data", False)],
            ),
        )
        with spark_session_factory(remote) as sessions:
            fresh = sessions.create()
            assert fresh.sql(f"SELECT count(*) AS n FROM {sub_table}.files").first().n >= 1
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh.sql(f"SELECT * FROM {sub_table}").collect()

        # 3. Ancestor prefix clamping: broad s3://<bucket> must not hijack unvended sibling.
        spark.sql(f"CREATE TABLE {clamped_table} (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO {clamped_table} VALUES (100)").collect()
        spark.sql(f"CREATE TABLE {sibling_table} (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO {sibling_table} VALUES (200)").collect()

        vending_catalog.set_policy(
            clamped_name,
            _TableVendPolicy(mode="storage_credentials", root_valid=True, root_prefix_override=f"s3://{_BUCKET}"),
        )
        vending_catalog.set_policy(sibling_name, _TableVendPolicy(mode="none"))
        with spark_session_factory(remote) as sessions:
            fresh = sessions.create()
            assert [r.id for r in fresh.sql(f"SELECT id FROM {clamped_table}").collect()] == [100]
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh.sql(f"SELECT id FROM {sibling_table}").collect()

        # 4. Broad storage-credentials prefix (`s3://<bucket>`) must bind clamped
        # routes for table-owned out-of-root `write.data.path` and `write.metadata.path`
        # without needing separate per-path credential entries, while keeping sibling clamped.
        vending_catalog.set_policy(
            broad_out_name,
            _TableVendPolicy(mode="storage_credentials", root_valid=True, root_prefix_override=f"s3://{_BUCKET}"),
        )
        spark.sql(
            f"CREATE TABLE {broad_out_table} (id BIGINT, v STRING) USING iceberg "
            f"TBLPROPERTIES ('write.data.path'='{broad_data_prefix}', 'write.metadata.path'='{broad_meta_prefix}')"
        ).collect()
        spark.sql(f"INSERT INTO {broad_out_table} VALUES (1, 'a'), (2, 'b')").collect()
        spark.sql(f"UPDATE {broad_out_table} SET v = 'a2' WHERE id = 1").collect()
        with spark_session_factory(remote) as sessions:
            fresh = sessions.create()
            assert [(r.id, r.v) for r in fresh.sql(f"SELECT id, v FROM {broad_out_table} ORDER BY id").collect()] == [
                (1, "a2"),
                (2, "b"),
            ]
            # Unvended sibling remains inaccessible (clamping preserved).
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh.sql(f"SELECT id FROM {sibling_table}").collect()

        # 5. Percent-encoded `storage-credentials` sub-prefixes under table locations
        # containing spaces or UTF-8 must match `StoreContext` object paths on read, write, and refresh.
        for tbl_name, tbl_fqn, loc in (
            (space_name, space_table, space_loc),
            (utf8_name, utf8_table, utf8_loc),
        ):
            vending_catalog.set_policy(
                tbl_name,
                _TableVendPolicy(
                    mode="storage_credentials",
                    omit_root_credential=True,
                    extra_credentials=[
                        ("{location_quoted}/data", True),
                        ("{location_quoted}/metadata", True),
                    ],
                ),
            )
            spark.sql(f"CREATE TABLE {tbl_fqn} (id BIGINT) USING iceberg LOCATION '{loc}'").collect()
            spark.sql(f"INSERT INTO {tbl_fqn} VALUES (7), (8)").collect()
            with spark_session_factory(remote) as sessions:
                fresh = sessions.create()
                assert [r.id for r in fresh.sql(f"SELECT id FROM {tbl_fqn} ORDER BY id").collect()] == [7, 8]
    finally:
        for name in (ext_name, sub_name, clamped_name, sibling_name, broad_out_name, space_name, utf8_name):
            vending_catalog.clear_policy(name)
        for tbl in (ext_table, sub_table, clamped_table, sibling_table, broad_out_table, space_table, utf8_table):
            spark.sql(f"DROP TABLE IF EXISTS {tbl}").collect()


@pytest.mark.parametrize("endpoints_mode", ["advertised", "omitted", "absent_405", "absent_501"])
def test_credential_refresh_load_credentials_and_fallback(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
    sail_mode: SailMode,
    endpoints_mode: EndpointsMode,
) -> None:
    ns = f"{NAMESPACE}_refresh"
    other_ns = f"{NAMESPACE}_other_ns"
    table_name = _unique_name(f"refresh_{endpoints_mode}")
    second_name = _unique_name(f"refresh2_{endpoints_mode}")
    missing_name = _unique_name(f"refresh404_{endpoints_mode}")
    empty_fallback_name = _unique_name(f"refresh_empty_{endpoints_mode}")
    table = f"{ns}.{table_name}"
    second = f"{ns}.{second_name}"
    missing = f"{ns}.{missing_name}"
    empty_fallback = f"{ns}.{empty_fallback_name}"
    load_path = f"{ns}/tables/{table_name}"
    creds_path = f"{ns}/tables/{table_name}/credentials"
    second_load_path = f"{ns}/tables/{second_name}"
    missing_creds_path = f"{ns}/tables/{missing_name}/credentials"

    with (
        _vending_proxy(
            iceberg_rest_endpoint,
            seaweedfs_host_endpoint,
            endpoints_mode=endpoints_mode,
        ) as proxy,
        _vended_server(proxy.url, mode=sail_mode, invalid_env=True) as server_remote,
        spark_session_factory(server_remote) as sessions,
    ):
        setup = sessions.create()
        setup.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}").collect()
        setup.sql(f"CREATE NAMESPACE IF NOT EXISTS {other_ns}").collect()
        try:
            setup.sql(f"CREATE TABLE {table} (id BIGINT) USING iceberg").collect()
            setup.sql(f"INSERT INTO {table} VALUES (1), (2)").collect()

            if endpoints_mode == "advertised":
                # Supply s3.endpoint/region/path-style only in LoadTableResult.config and omit them
                # from LoadCredentialsResponse to verify s3_defaults preservation across refresh.
                policy = _TableVendPolicy(
                    mode="storage_credentials",
                    endpoint_in_table_config_only=True,
                    short_expiry_ms=_SHORT_EXPIRY_MS,
                    refresh_via_load_table=False,
                    refresh_omit_endpoint=True,
                )
            else:
                policy = _TableVendPolicy(
                    mode="storage_credentials",
                    short_expiry_ms=_SHORT_EXPIRY_MS,
                    refresh_via_load_table=True,
                )
            proxy.set_policy(table_name, policy)

            reader = sessions.create()
            # Install using relative table name under `ns`, then switch current namespace to
            # `other_ns` before expiry to verify refresh targets the originally resolved table.
            reader.sql(f"USE {ns}").collect()
            start = proxy.mark()
            assert [r.id for r in reader.sql(f"SELECT id FROM {table_name} ORDER BY id").collect()] == [1, 2]
            assert _load_table_requests(proxy, start) == [(load_path, 200, DELEGATION_VALUE)]
            assert _load_credentials_requests(proxy, start) == []

            reader.sql(f"USE {other_ns}").collect()
            deadline_ms = proxy.stamped_expiry_ms(table_name)
            assert deadline_ms is not None
            _wait_past_ms(deadline_ms)

            # Second read hits the expired credential and refreshes automatically.
            start = proxy.mark()
            assert [r.id for r in reader.sql(f"SELECT id FROM {table} ORDER BY id").collect()] == [1, 2]
            if endpoints_mode == "advertised":
                assert _load_credentials_requests(proxy, start) == [(creds_path, 200)]
                assert _load_table_requests(proxy, start) == [(load_path, 200, DELEGATION_VALUE)]
            elif endpoints_mode == "omitted":
                assert _load_credentials_requests(proxy, start) == []
                assert _load_table_requests(proxy, start) == [
                    (load_path, 200, DELEGATION_VALUE),
                    (load_path, 200, DELEGATION_VALUE),
                ]
            else:
                expected_status = 405 if endpoints_mode == "absent_405" else 501
                assert _load_credentials_requests(proxy, start) == [(creds_path, expected_status)]
                assert _load_table_requests(proxy, start) == [
                    (load_path, 200, DELEGATION_VALUE),
                    (load_path, 200, DELEGATION_VALUE),
                ]

            # Third read and write use the refreshed 1-hour credential with no extra refresh.
            start = proxy.mark()
            assert [r.id for r in reader.sql(f"SELECT id FROM {table} ORDER BY id").collect()] == [1, 2]
            assert _load_credentials_requests(proxy, start) == []
            assert _load_table_requests(proxy, start) == [(load_path, 200, DELEGATION_VALUE)]
            reader.sql(f"INSERT INTO {table} VALUES (3)").collect()
            assert [r.id for r in reader.sql(f"SELECT id FROM {table} ORDER BY id").collect()] == [1, 2, 3]

            # When endpoints was absent and /credentials returned 405/501, Sail caches unsupported
            # and skips /credentials on a second table's refresh.
            if endpoints_mode in {"absent_405", "absent_501"}:
                setup.sql(f"CREATE TABLE {second} (id BIGINT) USING iceberg").collect()
                setup.sql(f"INSERT INTO {second} VALUES (10)").collect()
                proxy.set_policy(
                    second_name,
                    _TableVendPolicy(
                        mode="storage_credentials",
                        short_expiry_ms=_SHORT_EXPIRY_MS,
                        refresh_via_load_table=True,
                    ),
                )
                assert [r.id for r in reader.sql(f"SELECT id FROM {second}").collect()] == [10]
                second_deadline_ms = proxy.stamped_expiry_ms(second_name)
                assert second_deadline_ms is not None
                _wait_past_ms(second_deadline_ms)

                start = proxy.mark()
                assert [r.id for r in reader.sql(f"SELECT id FROM {second}").collect()] == [10]
                assert _load_credentials_requests(proxy, start) == []
                assert _load_table_requests(proxy, start) == [
                    (second_load_path, 200, DELEGATION_VALUE),
                    (second_load_path, 200, DELEGATION_VALUE),
                ]

            # In `advertised` mode, also verify:
            # (a) 404 NoSuchTableException on /credentials propagates without falling back to loadTable.
            # (b) 200 {"storage-credentials": []} on /credentials falls back to legacy LoadTableResult.config.
            if endpoints_mode == "advertised":
                setup.sql(f"CREATE TABLE {missing} (id BIGINT) USING iceberg").collect()
                setup.sql(f"INSERT INTO {missing} VALUES (5)").collect()
                proxy.set_policy(
                    missing_name,
                    _TableVendPolicy(
                        mode="storage_credentials",
                        short_expiry_ms=_SHORT_EXPIRY_MS,
                        credentials_status_override=404,
                    ),
                )
                assert [r.id for r in reader.sql(f"SELECT id FROM {missing}").collect()] == [5]
                missing_deadline_ms = proxy.stamped_expiry_ms(missing_name)
                assert missing_deadline_ms is not None
                _wait_past_ms(missing_deadline_ms)

                start = proxy.mark()
                with pytest.raises(Exception):  # noqa: B017, PT011
                    reader.sql(f"SELECT id FROM {missing}").collect()
                assert _load_credentials_requests(proxy, start) == [(missing_creds_path, 404)]
                # Only the planning loadTable happened; zero extra fallback loadTable after 404.
                assert len(_load_table_requests(proxy, start)) == 1

                setup.sql(f"CREATE TABLE {empty_fallback} (id BIGINT) USING iceberg").collect()
                setup.sql(f"INSERT INTO {empty_fallback} VALUES (6)").collect()
                proxy.set_policy(
                    empty_fallback_name,
                    _TableVendPolicy(
                        mode="legacy_config",
                        short_expiry_ms=_SHORT_EXPIRY_MS,
                        refresh_via_load_table=True,
                        credentials_empty_list=True,
                    ),
                )
                assert [r.id for r in reader.sql(f"SELECT id FROM {empty_fallback}").collect()] == [6]
                empty_deadline_ms = proxy.stamped_expiry_ms(empty_fallback_name)
                assert empty_deadline_ms is not None
                _wait_past_ms(empty_deadline_ms)
                assert [r.id for r in reader.sql(f"SELECT id FROM {empty_fallback}").collect()] == [6]
        finally:
            for name in (table_name, second_name, missing_name, empty_fallback_name):
                proxy.clear_policy(name)
            for tbl in (table, second, missing, empty_fallback):
                setup.sql(f"DROP TABLE IF EXISTS {tbl}").collect()


def test_vended_decline_and_ambient_fallback(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
    sail_mode: SailMode,
) -> None:
    """Verify vended decline error enrichment, storage-error cache invalidation, and ambient fallback."""
    ns = f"{NAMESPACE}_decline"
    declined_name = _unique_name("declined")
    vended_name = _unique_name("vended_sibling")
    declined = f"{ns}.{declined_name}"
    vended = f"{ns}.{vended_name}"

    with _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as proxy:
        # Case A: invalid ambient S3 keys pointing at real SeaweedFS + proxy declines vending ->
        # fails with 403 InvalidAccessKeyId, and re-enabling vending succeeds immediately in the SAME session.
        invalid_key_envs = {
            "AWS_ACCESS_KEY_ID": _INVALID_ACCESS_KEY,
            "AWS_SECRET_ACCESS_KEY": _INVALID_SECRET_KEY,
            "AWS_ENDPOINT": seaweedfs_host_endpoint,
            "AWS_REGION": _REGION,
            "AWS_ALLOW_HTTP": "true",
            "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
        }
        with (
            _vended_server(proxy.url, mode=sail_mode, invalid_env=False, extra_envs=invalid_key_envs) as server_remote,
            spark_session_factory(server_remote) as sessions,
        ):
            session = sessions.create()
            session.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}").collect()
            session.sql(f"CREATE TABLE {declined} (id BIGINT) USING iceberg").collect()
            session.sql(f"INSERT INTO {declined} VALUES (1), (2)").collect()

            fresh = sessions.create()
            proxy.set_policy(declined_name, _TableVendPolicy(mode="none"))
            with pytest.raises(Exception, match=r"(?i)403|Forbidden|InvalidAccessKeyId|did not issue"):
                fresh.sql(f"SELECT id FROM {declined}").collect()

            # Re-enabling vending must recover immediately in the same session (negative cache invalidated).
            proxy.clear_policy(declined_name)
            assert [r.id for r in fresh.sql(f"SELECT id FROM {declined} ORDER BY id").collect()] == [1, 2]
            fresh.sql(f"INSERT INTO {declined} VALUES (3)").collect()
            assert [r.id for r in fresh.sql(f"SELECT id FROM {declined} ORDER BY id").collect()] == [1, 2, 3]

        # Case B: valid ambient SeaweedFS creds -> declined table falls back cleanly to ambient
        # for both SELECT and INSERT while vended sibling table continues using vended credentials.
        ambient_envs = {
            "AWS_ACCESS_KEY_ID": _VALID_ACCESS_KEY,
            "AWS_SECRET_ACCESS_KEY": _VALID_SECRET_KEY,
            "AWS_ENDPOINT": seaweedfs_host_endpoint,
            "AWS_REGION": _REGION,
            "AWS_ALLOW_HTTP": "true",
            "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
        }
        with (
            _vended_server(proxy.url, mode=sail_mode, invalid_env=False, extra_envs=ambient_envs) as server_remote,
            spark_session_factory(server_remote) as sessions,
        ):
            session = sessions.create()
            try:
                session.sql(f"CREATE TABLE {vended} (id BIGINT) USING iceberg").collect()
                session.sql(f"INSERT INTO {vended} VALUES (100)").collect()

                proxy.set_policy(declined_name, _TableVendPolicy(mode="none"))
                assert [r.id for r in session.sql(f"SELECT id FROM {declined} ORDER BY id").collect()] == [1, 2, 3]
                session.sql(f"INSERT INTO {declined} VALUES (4)").collect()
                assert [r.id for r in session.sql(f"SELECT id FROM {declined} ORDER BY id").collect()] == [1, 2, 3, 4]
                assert [r.id for r in session.sql(f"SELECT id FROM {vended}").collect()] == [100]
            finally:
                proxy.clear_policy(declined_name)
                session.sql(f"DROP TABLE IF EXISTS {declined}").collect()
                session.sql(f"DROP TABLE IF EXISTS {vended}").collect()


def test_access_delegation_layer_precedence(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
    sail_mode: SailMode,
) -> None:
    """Verify overrides > client > defaults precedence across access-delegation aliases."""
    ns = f"{NAMESPACE}_delegation"
    table_name = _unique_name("deleg")
    table = f"{ns}.{table_name}"

    # Seed table once using default vending server.
    with (
        _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as seed_proxy,
        _vended_server(seed_proxy.url, mode=sail_mode, invalid_env=True) as seed_remote,
        spark_session_factory(seed_remote) as sessions,
    ):
        setup = sessions.create()
        setup.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}").collect()
        setup.sql(f"CREATE TABLE {table} (id BIGINT) USING iceberg").collect()
        setup.sql(f"INSERT INTO {table} VALUES (77)").collect()

    try:
        # 1. Server `defaults` sets `header.X-Iceberg-Access-Delegation=vended-credentials` while
        # client leaves `access_delegation` unset -> Sail sends header and reads succeed.
        with (
            _vending_proxy(
                iceberg_rest_endpoint,
                seaweedfs_host_endpoint,
                config_defaults={"header.X-Iceberg-Access-Delegation": DELEGATION_VALUE},
            ) as proxy,
            _vended_server(proxy.url, mode=sail_mode, invalid_env=True, access_delegation=None) as server_remote,
            spark_session_factory(server_remote) as sessions,
        ):
            session = sessions.create()
            start = proxy.mark()
            assert [r.id for r in session.sql(f"SELECT id FROM {table}").collect()] == [77]
            assert any(hdr == DELEGATION_VALUE for _, _, hdr in _load_table_requests(proxy, start))

        # 2. Client `access_delegation=vended-credentials` beats server `defaults` `header.X-Iceberg-Access-Delegation=none`.
        with (
            _vending_proxy(
                iceberg_rest_endpoint,
                seaweedfs_host_endpoint,
                config_defaults={"header.X-Iceberg-Access-Delegation": "none"},
            ) as proxy,
            _vended_server(
                proxy.url, mode=sail_mode, invalid_env=True, access_delegation=DELEGATION_VALUE
            ) as server_remote,
            spark_session_factory(server_remote) as sessions,
        ):
            session = sessions.create()
            start = proxy.mark()
            assert [r.id for r in session.sql(f"SELECT id FROM {table}").collect()] == [77]
            assert any(hdr == DELEGATION_VALUE for _, _, hdr in _load_table_requests(proxy, start))

        # 3. Server `overrides` `header.X-ICEBERG-ACCESS-DELEGATION=none` beats client `access_delegation=vended-credentials`.
        with (
            _vending_proxy(
                iceberg_rest_endpoint,
                seaweedfs_host_endpoint,
                config_overrides={"header.X-ICEBERG-ACCESS-DELEGATION": "none"},
            ) as proxy,
            _vended_server(
                proxy.url, mode=sail_mode, invalid_env=True, access_delegation=DELEGATION_VALUE
            ) as server_remote,
            spark_session_factory(server_remote) as sessions,
        ):
            session = sessions.create()
            start = proxy.mark()
            with pytest.raises(Exception):  # noqa: B017, PT011
                session.sql(f"SELECT id FROM {table}").collect()
            loads = _load_table_requests(proxy, start)
            assert loads
            assert all(hdr is None for _, _, hdr in loads), loads

        # 4. Server `overrides` `header.x-iceberg-access-delegation=vended-credentials` beats client `access_delegation=none`.
        with (
            _vending_proxy(
                iceberg_rest_endpoint,
                seaweedfs_host_endpoint,
                config_overrides={"header.x-iceberg-access-delegation": DELEGATION_VALUE},
            ) as proxy,
            _vended_server(proxy.url, mode=sail_mode, invalid_env=True, access_delegation="none") as server_remote,
            spark_session_factory(server_remote) as sessions,
        ):
            session = sessions.create()
            start = proxy.mark()
            assert [r.id for r in session.sql(f"SELECT id FROM {table}").collect()] == [77]
            assert any(hdr == DELEGATION_VALUE for _, _, hdr in _load_table_requests(proxy, start))
    finally:
        with (
            _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as cleanup_proxy,
            _vended_server(cleanup_proxy.url, mode="local", invalid_env=True) as cleanup_remote,
            spark_session_factory(cleanup_remote) as sessions,
        ):
            sessions.create().sql(f"DROP TABLE IF EXISTS {table}").collect()


def test_s3_virtual_hosted_custom_endpoint(
    spark: SparkSession,
    vending_catalog: _VendingProxy,
    seaweedfs_host_endpoint: str,
) -> None:
    """Verify custom S3 endpoint + ``s3.path-style-access=false`` prepends ``{bucket}.`` host."""
    try:
        socket.getaddrinfo(f"{_BUCKET}.localhost", None)
    except socket.gaierror:
        pytest.skip(f"host DNS does not resolve RFC 6761 subdomain {_BUCKET}.localhost")

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}").collect()
    table_name = _unique_name("vhost")
    table = f"{NAMESPACE}.{table_name}"

    with _virtual_hosted_s3_proxy(seaweedfs_host_endpoint, _BUCKET) as (vhost_port, observed_hosts):
        vending_catalog.set_policy(
            table_name,
            _TableVendPolicy(
                mode="storage_credentials",
                s3_endpoint_override=f"http://localhost:{vhost_port}/",
                path_style_access=False,
            ),
        )
        try:
            spark.sql(f"CREATE TABLE {table} (id BIGINT, v STRING) USING iceberg").collect()
            spark.sql(f"INSERT INTO {table} VALUES (1, 'vh_a'), (2, 'vh_b')").collect()
            assert [(r.id, r.v) for r in spark.sql(f"SELECT id, v FROM {table} ORDER BY id").collect()] == [
                (1, "vh_a"),
                (2, "vh_b"),
            ]
            assert observed_hosts, "expected S3 requests through virtual-hosted endpoint proxy"
            assert all(host.lower().startswith(f"{_BUCKET}.") for host in observed_hosts), observed_hosts
        finally:
            vending_catalog.clear_policy(table_name)
            spark.sql(f"DROP TABLE IF EXISTS {table}").collect()
