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
  ``write.data.path`` / ``write.metadata.path``, and aligned ``storage-credentials``
  sub-prefixes under percent-encoded table locations.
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

import datetime
import io
import json
import socket
import threading
import time
import urllib.parse
import uuid
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from decimal import Decimal
from http.server import BaseHTTPRequestHandler
from typing import TYPE_CHECKING, Any, Literal

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from botocore.credentials import Credentials
from botocore.exceptions import ClientError
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import HttpWaitStrategy

from pysail.testing._dev.containers.cloud_storage import (
    assume_silo_role,
    namespaced_s3_proxy,
    read_request_body,
    s3_passthrough_proxy,
    serve_local_http,
)
from pysail.testing._dev.containers.silo_sts import (
    SILO_ADMIN_PASSWORD,
    SILO_ADMIN_USER,
    SILO_IMAGE,
    SILO_PORT,
    SILO_REGION,
    published_host,
    pull_image,
)
from pysail.testing._dev.isolated_server import SailMode, isolated_spark_connect_server
from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.iceberg.conftest import ACCESS_DELEGATION

if TYPE_CHECKING:
    from collections.abc import Generator, Iterator, Mapping
    from pathlib import Path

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
    # Extra (prefix_template, valid) entries. Supports `{location}`.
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
    # Simulate a table replaced at the same location after a successful create.
    create_response_uuid: str | None = None
    # Inject an error status on POST /tables when `stage-create: true` (e.g. 409 Conflict).
    fail_stage_create_status: int | None = None
    # Inject a custom (status, error_type, message) on stage-create POST /tables.
    fail_stage_create_error: tuple[int, str, str] | None = None
    # Inject a raw (status, content_type, body) on non-staged POST /tables.
    fail_create_table_raw: tuple[int, str, bytes] | None = None
    # Inject a custom (status, error_type, message) on GET /tables/{table}.
    fail_load_table: tuple[int, str, str] | None = None
    # Return raw malformed HTTP 200 bytes on GET /tables/{table} or GET /tables/{table}/credentials.
    load_table_malformed_200_body: bytes | None = None
    credentials_malformed_200_body: bytes | None = None
    # Extra keys merged verbatim into LoadTableResult.config (e.g. s3.remote-signing-enabled).
    extra_table_config: dict[str, str] = field(default_factory=dict)
    # Explicit raw storage-credentials entries (supports `{location}` in prefix).
    raw_storage_credentials: list[dict[str, Any]] | None = None
    credentials_raw_storage_credentials: list[dict[str, Any]] | None = None
    # Override s3.endpoint returned on GET /credentials (e.g. endpoint-change fail-closed).
    refresh_endpoint_override: str | None = None
    # Inject an error status on table commit (POST /tables/{table} or POST /transactions/commit).
    fail_commit_status: int | None = None
    # Simulate a concurrent creator by hiding the table until the next POST /tables.
    hide_table_until_create: bool = False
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
        default_root_valid: bool = True,
        always_vend: bool = False,
        config_defaults: Mapping[str, str] | None = None,
        config_overrides: Mapping[str, str] | None = None,
        namespace_prefix: str = "",
    ) -> None:
        self.url = url
        self.target = target
        self.s3_endpoint = s3_endpoint
        self.endpoints_mode: EndpointsMode = endpoints_mode
        self.default_vend_mode: VendMode = default_vend_mode
        self.default_root_valid = default_root_valid
        self.always_vend = always_vend
        self.config_defaults: dict[str, str] = dict(config_defaults or {})
        self.config_overrides: dict[str, str] = dict(config_overrides or {})
        self.namespace_prefix = namespace_prefix
        self._lock = threading.Lock()
        self._records: list[_RecordedRequest] = []
        self._policies: dict[str, _TableVendPolicy] = {}
        self._table_locations: dict[tuple[str, str], str] = {}
        self._register_malformed_200_body: bytes | None = None
        self._register_faults: dict[str, tuple[int, str, bytes]] = {}
        self._namespace_create_faults: dict[str, tuple[int, str, bytes]] = {}

    def set_register_malformed_200_body(self, body: bytes | None) -> None:
        with self._lock:
            self._register_malformed_200_body = body

    def pop_register_malformed_200_body(self) -> bytes | None:
        with self._lock:
            body = self._register_malformed_200_body
            self._register_malformed_200_body = None
            return body

    def set_register_fault(self, table: str, fault: tuple[int, str, bytes]) -> None:
        with self._lock:
            self._register_faults[table] = fault

    def clear_register_fault(self, table: str) -> None:
        with self._lock:
            self._register_faults.pop(table, None)

    def get_register_fault(self, table: str) -> tuple[int, str, bytes] | None:
        with self._lock:
            return self._register_faults.get(table)

    def set_namespace_create_fault(self, namespace: str, fault: tuple[int, str, bytes]) -> None:
        with self._lock:
            self._namespace_create_faults[namespace] = fault

    def clear_namespace_create_fault(self, namespace: str) -> None:
        with self._lock:
            self._namespace_create_faults.pop(namespace, None)

    def get_namespace_create_fault(self, namespace: str) -> tuple[int, str, bytes] | None:
        with self._lock:
            return self._namespace_create_faults.get(namespace)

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
        return _TableVendPolicy(mode=self.default_vend_mode, root_valid=self.default_root_valid)

    def should_hide_table_for_race(self, table: str) -> bool:
        with self._lock:
            policy = self._policies.get(table)
            return bool(policy is not None and policy.hide_table_until_create)

    def reveal_table_for_race(self, table: str) -> None:
        with self._lock:
            policy = self._policies.get(table)
            if policy is not None:
                policy.hide_table_until_create = False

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
        return template.replace("{location}", location.rstrip("/"))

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

        has_vended_delegation = access_delegation is not None and DELEGATION_VALUE in {
            token.strip() for token in access_delegation.split(",")
        }
        if (not self.always_vend and not has_vended_delegation) or not isinstance(location, str):
            payload.pop("storage-credentials", None)
            return payload, False

        with self._lock:
            policy = self._policies.get(table)
            if policy is None:
                policy = _TableVendPolicy(mode=self.default_vend_mode, root_valid=self.default_root_valid)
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
            extra_table_config = dict(policy.extra_table_config)
            raw_storage_credentials = (
                json.loads(json.dumps(policy.raw_storage_credentials))
                if policy.raw_storage_credentials is not None
                else None
            )

        config = dict(payload.get("config") or {})
        if extra_table_config:
            config.update(extra_table_config)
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

        if raw_storage_credentials is not None:
            if config:
                payload["config"] = config
            expanded = [
                {
                    "prefix": self._expand_prefix(str(entry["prefix"]), location),
                    "config": dict(entry.get("config") or {}),
                }
                for entry in raw_storage_credentials
            ]
            payload["storage-credentials"] = expanded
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

        if policy.credentials_raw_storage_credentials is not None:
            expanded = [
                {
                    "prefix": self._expand_prefix(str(entry["prefix"]), location),
                    "config": dict(entry.get("config") or {}),
                }
                for entry in policy.credentials_raw_storage_credentials
            ]
            return 200, {"storage-credentials": expanded}, True

        fresh_expiry_ms = int(time.time() * 1000) + _LONG_EXPIRY_MS
        include_endpoint = not policy.refresh_omit_endpoint
        effective_endpoint = policy.refresh_endpoint_override or policy.s3_endpoint_override
        root_prefix = policy.root_prefix_override or location
        entries: list[dict[str, Any]] = []
        if not policy.omit_root_credential:
            entries.append(
                {
                    "prefix": root_prefix,
                    "config": self.s3_credential_config(
                        valid=policy.root_valid,
                        include_endpoint=include_endpoint,
                        endpoint_override=effective_endpoint,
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
                        endpoint_override=effective_endpoint,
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
    default_root_valid: bool = True,
    always_vend: bool = False,
    config_defaults: Mapping[str, str] | None = None,
    config_overrides: Mapping[str, str] | None = None,
    namespace_prefix: str = "",
) -> Iterator[_VendingProxy]:
    proxy_holder: list[_VendingProxy] = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def _send_raw(
            self,
            status: int,
            content_type: str,
            content: bytes,
            *,
            head_only: bool = False,
        ) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            if not head_only and content:
                self.wfile.write(content)

        def _send_json(self, status: int, content: bytes, *, head_only: bool = False) -> None:
            self._send_raw(status, "application/json", content, head_only=head_only)

        def _check_injected_fault(
            self,
            proxy: _VendingProxy,
            parts: list[str],
            parsed_body: Any,
        ) -> tuple[int, str, bytes] | None:
            # Namespace creation fault injection (POST /v1/namespaces).
            if (
                self.command == "POST"
                and parts == ["v1", "namespaces"]
                and isinstance(parsed_body, dict)
                and isinstance(parsed_body.get("namespace"), list)
                and parsed_body["namespace"]
            ):
                ns_name = str(parsed_body["namespace"][0])
                ns_fault = proxy.get_namespace_create_fault(ns_name)
                if ns_fault is not None:
                    return ns_fault

            # loadTable error or malformed-200 fault injection.
            if (
                self.command == "GET"
                and len(parts) == 5
                and parts[0] == "v1"
                and parts[1] == "namespaces"
                and parts[3] == "tables"
            ):
                if proxy.should_hide_table_for_race(parts[4]):
                    err_obj = {
                        "error": {
                            "message": f"Table does not exist: {parts[2]}.{parts[4]}",
                            "type": "NoSuchTableException",
                            "code": 404,
                        }
                    }
                    return 404, "application/json", json.dumps(err_obj).encode()
                policy = proxy.get_policy(parts[4])
                if policy.load_table_malformed_200_body is not None:
                    return 200, "application/json", policy.load_table_malformed_200_body
                if policy.fail_load_table is not None:
                    code, err_type, msg = policy.fail_load_table
                    err_obj = {"error": {"message": msg, "type": err_type, "code": code}}
                    return code, "application/json", json.dumps(err_obj).encode()

            # register_table fault or malformed-200 injection.
            if (
                self.command == "POST"
                and len(parts) == 4
                and parts[0] == "v1"
                and parts[1] == "namespaces"
                and parts[3] == "register"
            ):
                if isinstance(parsed_body, dict) and isinstance(parsed_body.get("name"), str):
                    reg_fault = proxy.get_register_fault(parsed_body["name"])
                    if reg_fault is not None:
                        return reg_fault
                raw_body = proxy.pop_register_malformed_200_body()
                if raw_body is not None:
                    return 200, "application/json", raw_body

            # Non-staged createTable fault injection (POST /v1/namespaces/{ns}/tables).
            if (
                self.command == "POST"
                and len(parts) == 4
                and parts[0] == "v1"
                and parts[1] == "namespaces"
                and parts[3] == "tables"
                and isinstance(parsed_body, dict)
                and parsed_body.get("stage-create") is not True
                and isinstance(parsed_body.get("name"), str)
            ):
                proxy.reveal_table_for_race(parsed_body["name"])
                policy = proxy.get_policy(parsed_body["name"])
                if policy.fail_create_table_raw is not None:
                    return policy.fail_create_table_raw

            # Stage-create fault injection.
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
                proxy.reveal_table_for_race(parsed_body["name"])
                policy = proxy.get_policy(parsed_body["name"])
                if policy.fail_stage_create_error is not None:
                    code, err_type, msg = policy.fail_stage_create_error
                    err_obj = {"error": {"message": msg, "type": err_type, "code": code}}
                    return code, "application/json", json.dumps(err_obj).encode()
                if policy.fail_stage_create_status is not None:
                    code = policy.fail_stage_create_status
                    err_type = "AlreadyExistsException" if code == 409 else "ServiceUnavailableException"
                    err_obj = {
                        "error": {"message": f"Injected stage-create failure ({code})", "type": err_type, "code": code}
                    }
                    return code, "application/json", json.dumps(err_obj).encode()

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
                    err_obj = {
                        "error": {
                            "message": f"Injected commit failure ({code})",
                            "type": "InternalServerError",
                            "code": code,
                        }
                    }
                    return code, "application/json", json.dumps(err_obj).encode()
            if self.command == "POST" and parts == ["v1", "transactions", "commit"] and isinstance(parsed_body, dict):
                for change in parsed_body.get("table-changes") or []:
                    name = change.get("identifier", {}).get("name")
                    if isinstance(name, str):
                        policy = proxy.get_policy(name)
                        if policy.fail_commit_status is not None:
                            code = policy.fail_commit_status
                            err_obj = {
                                "error": {
                                    "message": f"Injected commit failure ({code})",
                                    "type": "InternalServerError",
                                    "code": code,
                                }
                            }
                            return code, "application/json", json.dumps(err_obj).encode()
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
                policy = proxy.get_policy(parts[4])
                if policy.credentials_malformed_200_body is not None:
                    proxy.record(_RecordedRequest(self.command, clean_path, parsed_body, 200, delegation, False))
                    self._send_json(200, policy.credentials_malformed_200_body)
                    return
                status, payload, vended = proxy.handle_load_credentials(parts[2], parts[4])
                proxy.record(_RecordedRequest(self.command, clean_path, parsed_body, status, delegation, vended))
                self._send_json(status, json.dumps(payload).encode())
                return

            fault = self._check_injected_fault(proxy, parts, parsed_body)
            if fault is not None:
                status, content_type, raw_content = fault
                proxy.record(_RecordedRequest(self.command, clean_path, parsed_body, status, delegation, False))
                self._send_raw(status, content_type, raw_content)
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
                    create_uuid = proxy.get_policy(parsed_body["name"]).create_response_uuid
                    if create_uuid is not None and not parsed_body.get("stage-create"):
                        payload["metadata"]["table-uuid"] = create_uuid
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

    with serve_local_http(Handler) as url:
        proxy = _VendingProxy(
            url,
            target,
            s3_endpoint,
            endpoints_mode=endpoints_mode,
            default_vend_mode=default_vend_mode,
            default_root_valid=default_root_valid,
            always_vend=always_vend,
            config_defaults=config_defaults,
            config_overrides=config_overrides,
            namespace_prefix=namespace_prefix,
        )
        proxy_holder.append(proxy)
        yield proxy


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

    with serve_local_http(VhostHandler) as url:
        port = urllib.parse.urlsplit(url).port
        assert port is not None
        yield port, observed_hosts


@contextmanager
def _with_start_after_prefix(upstream_endpoint: str, virtual_bucket: str, backend_prefix: str) -> Iterator[str]:
    """Prefix S3 ``start-after`` query params and strip ``<StartAfter>`` in XML for ``namespaced_s3_proxy``."""
    prefix_with_slash = f"{backend_prefix.strip('/')}/"
    v_prefix = f"/{virtual_bucket}"

    class StartAfterHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args: object) -> None:
            pass

        def _handle(self) -> None:
            split = urllib.parse.urlsplit(self.path)
            query = split.query
            if split.path in {v_prefix, f"{v_prefix}/"} and query:
                params = urllib.parse.parse_qsl(query, keep_blank_values=True)
                rewritten = [
                    (
                        k,
                        v if v.startswith(prefix_with_slash) else f"{prefix_with_slash}{v.lstrip('/')}",
                    )
                    if k == "start-after" and v
                    else (k, v)
                    for k, v in params
                ]
                query = urllib.parse.urlencode(rewritten)
            upstream_url = f"{upstream_endpoint.rstrip('/')}{split.path}"
            if query:
                upstream_url = f"{upstream_url}?{query}"

            req_body = read_request_body(self) or None
            fwd_headers = {
                k: v
                for k, v in self.headers.items()
                if k.lower() not in {"host", "content-length", "transfer-encoding", "connection", "keep-alive"}
            }
            resp = requests.request(
                self.command,
                upstream_url,
                data=req_body,
                headers=fwd_headers,
                timeout=30,
            )
            content = resp.content
            if self.command == "GET" and resp.status_code == 200 and split.path in {v_prefix, f"{v_prefix}/"}:
                content = content.replace(f"<StartAfter>{prefix_with_slash}".encode(), b"<StartAfter>")
            is_head = self.command == "HEAD"
            self.send_response(resp.status_code)
            for k, v in resp.headers.items():
                lower = k.lower()
                if lower in {"transfer-encoding", "connection"} or (lower == "content-length" and not is_head):
                    continue
                self.send_header(k, v)
            if not is_head:
                self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            if not is_head and content:
                self.wfile.write(content)

        do_GET = _handle  # noqa: N815
        do_PUT = _handle  # noqa: N815
        do_POST = _handle  # noqa: N815
        do_DELETE = _handle  # noqa: N815
        do_HEAD = _handle  # noqa: N815

    with serve_local_http(StartAfterHandler) as endpoint:
        yield endpoint


def _ambient_s3_envs(s3_endpoint: str, *, valid: bool = True) -> dict[str, str]:
    return {
        "AWS_ACCESS_KEY_ID": _VALID_ACCESS_KEY if valid else _INVALID_ACCESS_KEY,
        "AWS_SECRET_ACCESS_KEY": _VALID_SECRET_KEY if valid else _INVALID_SECRET_KEY,
        "AWS_ENDPOINT": s3_endpoint,
        "AWS_REGION": _REGION,
        "AWS_ALLOW_HTTP": "true",
        "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
    }


@contextmanager
def _vended_server(
    uri: str,
    *,
    mode: SailMode,
    invalid_env: bool = True,
    vended_credentials: bool = True,
    access_delegation: str | None = DELEGATION_VALUE,
    extra_envs: Mapping[str, str] | None = None,
    catalogs_toml: str | None = None,
) -> Iterator[str]:
    """Start an isolated Sail server with configurable Iceberg REST catalog and AWS env."""
    if catalogs_toml is None:
        options = ""
        # `vended_credentials=False` omits the option to exercise the default.
        if vended_credentials:
            options += ", vended_credentials=true"
        if access_delegation is not None:
            options += f', access_delegation="{access_delegation}"'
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


def _s3_client(seaweedfs_host_endpoint: str) -> Any:
    return boto3.client(
        "s3",
        endpoint_url=seaweedfs_host_endpoint,
        aws_access_key_id=_VALID_ACCESS_KEY,
        aws_secret_access_key=_VALID_SECRET_KEY,
        region_name=_REGION,
        config=Config(signature_version="s3v4"),
    )


def _ensure_s3_bucket(seaweedfs_host_endpoint: str, bucket: str) -> None:
    s3 = _s3_client(seaweedfs_host_endpoint)
    try:
        s3.create_bucket(Bucket=bucket)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code not in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
            raise


def _put_s3_object(seaweedfs_host_endpoint: str, key: str, body: bytes, *, bucket: str = _BUCKET) -> str:
    _s3_client(seaweedfs_host_endpoint).put_object(Bucket=bucket, Key=key, Body=body)
    return f"s3://{bucket}/{key}"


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
                f'[{{name="sail", type="iceberg-rest", uri="{sail_proxy.url}", '
                f'vended_credentials=true, access_delegation="{DELEGATION_VALUE}"}}, '
                f'{{name="ice", type="iceberg-rest", uri="{ice_proxy.url}", '
                f'vended_credentials=true, access_delegation="{DELEGATION_VALUE}"}}]'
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
    seaweedfs_host_endpoint: str,
) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}").collect()
    uid = uuid.uuid4().hex[:8]
    ext_name = _unique_name("multi_ext")
    sub_name = _unique_name("multi_sub")
    clamped_name = _unique_name("clamped")
    sibling_name = _unique_name("sibling")
    broad_out_name = _unique_name("broad_out")
    space_name = _unique_name("space_sub")
    utf8_name = _unique_name("utf8_sub")
    scheme_clamp_name = _unique_name("scheme_clamp")
    safe_only_name = _unique_name("safe_only")
    sp_pct20_name = _unique_name("sp_pct20")
    sp_pct2520_name = _unique_name("sp_pct2520")
    bucket_root_name = _unique_name("bucket_root")

    ext_table = f"{NAMESPACE}.{ext_name}"
    sub_table = f"{NAMESPACE}.{sub_name}"
    clamped_table = f"{NAMESPACE}.{clamped_name}"
    sibling_table = f"{NAMESPACE}.{sibling_name}"
    broad_out_table = f"{NAMESPACE}.{broad_out_name}"
    space_table = f"{NAMESPACE}.{space_name}"
    utf8_table = f"{NAMESPACE}.{utf8_name}"
    scheme_clamp_table = f"{NAMESPACE}.{scheme_clamp_name}"
    safe_only_table = f"{NAMESPACE}.{safe_only_name}"
    sp_pct20_table = f"{NAMESPACE}.{sp_pct20_name}"
    sp_pct2520_table = f"{NAMESPACE}.{sp_pct2520_name}"
    bucket_root_table = f"{NAMESPACE}.{bucket_root_name}"

    ext_data_prefix = f"s3://{_BUCKET}/vended_ext_{uid}"
    broad_data_prefix = f"s3://{_BUCKET}/broad_data_{uid}"
    broad_meta_prefix = f"s3://{_BUCKET}/broad_meta_{uid}"
    space_loc = f"s3://{_BUCKET}/demo/my%20table_{uid}"
    space_unencoded = f"s3://{_BUCKET}/demo/my table_{uid}"
    utf8_loc = f"s3://{_BUCKET}/demo/caf%C3%A9_{uid}"
    utf8_unencoded = f"s3://{_BUCKET}/demo/café_{uid}"
    sp_raw_loc = f"s3://{_BUCKET}/demo/special_{uid}/my table"
    sp_pct20_loc = f"s3://{_BUCKET}/demo/special_{uid}/my%20table"
    sp_pct2520_loc = f"s3://{_BUCKET}/demo/special_{uid}/my%2520table"
    forbidden_bucket = f"forbidden-bucket-{uid}"
    root_bucket = f"root-bucket-{uid}"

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

        # 5. Unencoded `storage-credentials` sub-prefixes under percent-encoded table locations
        # (`my%20table`, `caf%C3%A9`) align with `StoreContext` object paths across read, write,
        # staged CTAS, REPLACE TABLE AS SELECT, empty REPLACE TABLE, and refresh.
        for tbl_name, tbl_fqn, loc, unencoded_prefix in (
            (space_name, space_table, space_loc, space_unencoded),
            (utf8_name, utf8_table, utf8_loc, utf8_unencoded),
        ):
            vending_catalog.set_policy(
                tbl_name,
                _TableVendPolicy(
                    mode="storage_credentials",
                    omit_root_credential=True,
                    extra_credentials=[
                        (f"{unencoded_prefix}/data", True),
                        (f"{unencoded_prefix}/metadata", True),
                    ],
                ),
            )
            spark.sql(
                f"CREATE TABLE {tbl_fqn} USING iceberg LOCATION '{loc}' "
                "AS SELECT CAST(7 AS BIGINT) AS id UNION ALL SELECT CAST(8 AS BIGINT) AS id"
            ).collect()
            with spark_session_factory(remote) as sessions:
                fresh = sessions.create()
                assert [r.id for r in fresh.sql(f"SELECT id FROM {tbl_fqn} ORDER BY id").collect()] == [7, 8]
            spark.sql(f"REPLACE TABLE {tbl_fqn} USING iceberg AS SELECT CAST(90 AS BIGINT) AS id").collect()
            with spark_session_factory(remote) as sessions:
                fresh = sessions.create()
                assert [r.id for r in fresh.sql(f"SELECT id FROM {tbl_fqn} ORDER BY id").collect()] == [90]
            spark.sql(f"REPLACE TABLE {tbl_fqn} (id BIGINT) USING iceberg").collect()
            with spark_session_factory(remote) as sessions:
                fresh = sessions.create()
                assert fresh.sql(f"SELECT id FROM {tbl_fqn}").collect() == []
            spark.sql(f"INSERT INTO {tbl_fqn} VALUES (91)").collect()
            with spark_session_factory(remote) as sessions:
                fresh = sessions.create()
                assert [r.id for r in fresh.sql(f"SELECT id FROM {tbl_fqn}").collect()] == [91]

        # 6. Scheme-only `prefix="s3"` clamps to table location (sibling probe fails closed).
        sibling_probe = _put_s3_object(seaweedfs_host_endpoint, f"sibling_forbidden_{uid}/probe.json", b'{"x": 1}\n')
        vending_catalog.set_policy(
            scheme_clamp_name,
            _TableVendPolicy(mode="storage_credentials", root_valid=True, root_prefix_override="s3"),
        )
        with spark_session_factory(remote) as sessions:
            fresh = sessions.create()
            fresh.sql(f"CREATE TABLE {scheme_clamp_table} (id BIGINT) USING iceberg").collect()
            fresh.sql(f"INSERT INTO {scheme_clamp_table} VALUES (9)").collect()
            assert [r.id for r in fresh.sql(f"SELECT id FROM {scheme_clamp_table}").collect()] == [9]
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh.read.json(sibling_probe).collect()

        # 7. Unsafe/traversal prefixes are never installed (sibling & second-bucket probes fail closed).
        _ensure_s3_bucket(seaweedfs_host_endpoint, forbidden_bucket)
        escaped_probe = _put_s3_object(seaweedfs_host_endpoint, f"escaped_{uid}/probe.json", b'{"x": 1}\n')
        forbidden_probe = _put_s3_object(seaweedfs_host_endpoint, "probe.json", b'{"x": 1}\n', bucket=forbidden_bucket)
        vending_catalog.set_policy(
            safe_only_name,
            _TableVendPolicy(
                mode="storage_credentials",
                root_valid=True,
                extra_credentials=[
                    (f"s3://{_BUCKET}/demo/../escaped_{uid}", True),
                    (f"s3://{_BUCKET}/demo/%2e%2e/escaped_{uid}", True),
                    (f"s3://{_BUCKET}/demo/a//b", True),
                    (f"s3://{_BUCKET}/demo/q?x=1", True),
                    (f"s3://{_BUCKET}/demo/f#frag", True),
                    (f"s3://{_BUCKET}/demo/a\\b", True),
                    (f"s3://{forbidden_bucket}/", True),
                    ("file:///tmp/evil", True),
                ],
            ),
        )
        with spark_session_factory(remote) as sessions:
            fresh = sessions.create()
            fresh.sql(f"CREATE TABLE {safe_only_table} (id BIGINT) USING iceberg").collect()
            fresh.sql(f"INSERT INTO {safe_only_table} VALUES (1)").collect()
            assert [r.id for r in fresh.sql(f"SELECT id FROM {safe_only_table}").collect()] == [1]
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh.read.json(escaped_probe).collect()
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh.read.json(forbidden_probe).collect()

        # 8. Literal `%20` and `%2520` table locations with differently encoded decoys.
        for tbl_name, tbl_fqn, loc, decoy_prefix, val in (
            (sp_pct20_name, sp_pct20_table, sp_pct20_loc, sp_raw_loc, 12),
            (sp_pct2520_name, sp_pct2520_table, sp_pct2520_loc, sp_pct20_loc, 13),
        ):
            vending_catalog.set_policy(
                tbl_name,
                _TableVendPolicy(
                    mode="storage_credentials",
                    root_valid=True,
                    extra_credentials=[(decoy_prefix, False)],
                ),
            )
            spark.sql(f"CREATE TABLE {tbl_fqn} (id BIGINT) USING iceberg LOCATION '{loc}'").collect()
            spark.sql(f"INSERT INTO {tbl_fqn} VALUES ({val})").collect()
            with spark_session_factory(remote) as sessions:
                fresh = sessions.create()
                assert [r.id for r in fresh.sql(f"SELECT id FROM {tbl_fqn}").collect()] == [val]

        # 9. Bucket-root table (`s3://<root-bucket>/`) + `pathGlobFilter` listing exercises root `list(None)`.
        _ensure_s3_bucket(seaweedfs_host_endpoint, root_bucket)
        _put_s3_object(seaweedfs_host_endpoint, "root_probe.json", b'{"root_ok": 1}\n', bucket=root_bucket)
        vending_catalog.set_policy(
            bucket_root_name,
            _TableVendPolicy(mode="storage_credentials", root_valid=True, root_prefix_override=f"s3://{root_bucket}/"),
        )
        with spark_session_factory(remote) as sessions:
            fresh = sessions.create()
            fresh.sql(
                f"CREATE TABLE {bucket_root_table} (id BIGINT) USING iceberg LOCATION 's3://{root_bucket}/'"
            ).collect()
            fresh.sql(f"INSERT INTO {bucket_root_table} VALUES (77)").collect()
            assert [r.id for r in fresh.sql(f"SELECT id FROM {bucket_root_table}").collect()] == [77]
            assert (
                fresh.read.option("pathGlobFilter", "root_probe.json").json(f"s3://{root_bucket}/").collect()[0].root_ok
                == 1
            )
    finally:
        for name in (
            ext_name,
            sub_name,
            clamped_name,
            sibling_name,
            broad_out_name,
            space_name,
            utf8_name,
            scheme_clamp_name,
            safe_only_name,
            sp_pct20_name,
            sp_pct2520_name,
            bucket_root_name,
        ):
            vending_catalog.clear_policy(name)
        for tbl in (
            ext_table,
            sub_table,
            clamped_table,
            sibling_table,
            broad_out_table,
            space_table,
            utf8_table,
            scheme_clamp_table,
            safe_only_table,
            sp_pct20_table,
            sp_pct2520_table,
            bucket_root_table,
        ):
            spark.sql(f"DROP TABLE IF EXISTS {tbl}").collect()


def test_percent_encoded_subprefix_order_independence_and_refresh(
    spark: SparkSession,
    remote: str,
    vending_catalog: _VendingProxy,
) -> None:
    """Verify exact-raw routes beat percent-mismatched sub-prefixes in both array orders across read, write, and refresh."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}").collect()
    uid = uuid.uuid4().hex[:8]

    def _entries_for(
        case_kind: Literal["sub_valid_first", "sub_invalid_first", "root_valid_first", "root_invalid_first"],
        loc: str,
        unencoded: str,
        *,
        expires_at_ms: int,
    ) -> list[dict[str, Any]]:
        valid_cfg = vending_catalog.s3_credential_config(valid=True, expires_at_ms=expires_at_ms)
        invalid_cfg = vending_catalog.s3_credential_config(valid=False, expires_at_ms=expires_at_ms)
        if case_kind == "sub_valid_first":
            return [
                {"prefix": f"{loc}/metadata", "config": dict(valid_cfg)},
                {"prefix": f"{loc}/data", "config": dict(valid_cfg)},
                {"prefix": f"{unencoded}/data", "config": dict(invalid_cfg)},
            ]
        if case_kind == "sub_invalid_first":
            return [
                {"prefix": f"{unencoded}/data", "config": dict(invalid_cfg)},
                {"prefix": f"{loc}/data", "config": dict(valid_cfg)},
                {"prefix": f"{loc}/metadata", "config": dict(valid_cfg)},
            ]
        if case_kind == "root_valid_first":
            return [
                {"prefix": loc, "config": dict(valid_cfg)},
                {"prefix": f"{unencoded}/data", "config": dict(invalid_cfg)},
            ]
        return [
            {"prefix": f"{unencoded}/data", "config": dict(invalid_cfg)},
            {"prefix": loc, "config": dict(valid_cfg)},
        ]

    case_kinds: tuple[
        Literal["sub_valid_first", "sub_invalid_first", "root_valid_first", "root_invalid_first"], ...
    ] = (
        "sub_valid_first",
        "sub_invalid_first",
        "root_valid_first",
        "root_invalid_first",
    )
    cases = [
        (
            kind,
            _unique_name(f"pct_ord_{kind}"),
            f"s3://{_BUCKET}/demo/my%20table_{kind}_{uid}",
            f"s3://{_BUCKET}/demo/my table_{kind}_{uid}",
        )
        for kind in case_kinds
    ]

    try:
        # Phase 1: create, write, and read each table with long-TTL credentials in that exact array order.
        long_exp_ms = int(time.time() * 1000) + _LONG_EXPIRY_MS
        for kind, tbl_name, loc, unencoded in cases:
            tbl = f"{NAMESPACE}.{tbl_name}"
            vending_catalog.set_policy(
                tbl_name,
                _TableVendPolicy(
                    mode="storage_credentials",
                    raw_storage_credentials=_entries_for(kind, loc, unencoded, expires_at_ms=long_exp_ms),
                ),
            )
            spark.sql(f"CREATE TABLE {tbl} (id BIGINT) USING iceberg LOCATION '{loc}'").collect()
            spark.sql(f"INSERT INTO {tbl} VALUES (1)").collect()

        with spark_session_factory(remote) as sessions:
            fresh_read = sessions.create()
            for kind, tbl_name, _loc, _unencoded in cases:
                tbl = f"{NAMESPACE}.{tbl_name}"
                assert [r.id for r in fresh_read.sql(f"SELECT id FROM {tbl} ORDER BY id").collect()] == [1], kind

        # Phase 2: install short-TTL routes, wait past expiry, then refresh via GET /credentials in the
        # exact same array order and verify both write and read succeed.
        short_exp_ms = int(time.time() * 1000) + 5_000
        refresh_exp_ms = int(time.time() * 1000) + _LONG_EXPIRY_MS
        for kind, tbl_name, loc, unencoded in cases:
            vending_catalog.set_policy(
                tbl_name,
                _TableVendPolicy(
                    mode="storage_credentials",
                    raw_storage_credentials=_entries_for(kind, loc, unencoded, expires_at_ms=short_exp_ms),
                    credentials_raw_storage_credentials=_entries_for(
                        kind, loc, unencoded, expires_at_ms=refresh_exp_ms
                    ),
                ),
            )

        with spark_session_factory(remote) as sessions:
            fresh = sessions.create()
            for kind, tbl_name, _loc, _unencoded in cases:
                tbl = f"{NAMESPACE}.{tbl_name}"
                assert [r.id for r in fresh.sql(f"SELECT id FROM {tbl} ORDER BY id").collect()] == [1], kind

            _wait_past_ms(short_exp_ms)

            for kind, tbl_name, _loc, _unencoded in cases:
                tbl = f"{NAMESPACE}.{tbl_name}"
                start = vending_catalog.mark()
                fresh.sql(f"INSERT INTO {tbl} VALUES (2)").collect()
                assert [r.id for r in fresh.sql(f"SELECT id FROM {tbl} ORDER BY id").collect()] == [1, 2], kind
                assert (f"{NAMESPACE}/tables/{tbl_name}/credentials", 200) in _load_credentials_requests(
                    vending_catalog, start
                ), kind
    finally:
        for _kind, tbl_name, _loc, _unencoded in cases:
            vending_catalog.clear_policy(tbl_name)
            spark.sql(f"DROP TABLE IF EXISTS {NAMESPACE}.{tbl_name}").collect()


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
        invalid_key_envs = _ambient_s3_envs(seaweedfs_host_endpoint, valid=False)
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
        ambient_envs = _ambient_s3_envs(seaweedfs_host_endpoint)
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
        # 1. Server `defaults` sets a distinct `header.X-Iceberg-Access-Delegation` value while
        # client leaves `access_delegation` unset -> server `defaults` overrides Sail's
        # `vended_credentials=true` seed, Sail sends that header, and reads succeed.
        server_default_delegation = f"{DELEGATION_VALUE},remote-signing"
        with (
            _vending_proxy(
                iceberg_rest_endpoint,
                seaweedfs_host_endpoint,
                config_defaults={"header.X-Iceberg-Access-Delegation": server_default_delegation},
            ) as proxy,
            _vended_server(proxy.url, mode=sail_mode, invalid_env=True, access_delegation=None) as server_remote,
            spark_session_factory(server_remote) as sessions,
        ):
            session = sessions.create()
            start = proxy.mark()
            assert [r.id for r in session.sql(f"SELECT id FROM {table}").collect()] == [77]
            assert any(hdr == server_default_delegation for _, _, hdr in _load_table_requests(proxy, start))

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

        # 5. Client `access_delegation=""` overrides Sail's `vended_credentials=true` default
        # and omits `X-Iceberg-Access-Delegation`.
        with (
            _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as proxy,
            _vended_server(proxy.url, mode=sail_mode, invalid_env=True, access_delegation="") as server_remote,
            spark_session_factory(server_remote) as sessions,
        ):
            session = sessions.create()
            start = proxy.mark()
            with pytest.raises(Exception):  # noqa: B017, PT011
                session.sql(f"SELECT id FROM {table}").collect()
            loads = _load_table_requests(proxy, start)
            assert loads
            assert all(hdr is None for _, _, hdr in loads), loads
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
    """Verify IP-literal path-style fallback, custom virtual-hosted prefixing, and no double-prefixing."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}").collect()

    # IP-literal `s3.endpoint=http://127.0.0.1:<port>` with `s3.path-style-access=false` falls back to path-style.
    ip_table_name = _unique_name("ip_path_fallback")
    ip_table = f"{NAMESPACE}.{ip_table_name}"
    with s3_passthrough_proxy(seaweedfs_host_endpoint) as s3_proxy:
        assert s3_proxy.endpoint.startswith("http://127.0.0.1:")
        vending_catalog.set_policy(
            ip_table_name,
            _TableVendPolicy(
                mode="storage_credentials",
                s3_endpoint_override=s3_proxy.endpoint,
                path_style_access=False,
            ),
        )
        try:
            spark.sql(f"CREATE TABLE {ip_table} (id BIGINT) USING iceberg").collect()
            spark.sql(f"INSERT INTO {ip_table} VALUES (10), (20)").collect()
            assert [r.id for r in spark.sql(f"SELECT id FROM {ip_table} ORDER BY id").collect()] == [10, 20]
            assert any(b == _BUCKET and ip_table_name in k for _, b, k, _ in s3_proxy.records()), s3_proxy.records()
        finally:
            vending_catalog.clear_policy(ip_table_name)
            spark.sql(f"DROP TABLE IF EXISTS {ip_table}").collect()

    try:
        socket.getaddrinfo(f"{_BUCKET}.localhost", None)
    except socket.gaierror:
        pytest.skip(f"host DNS does not resolve RFC 6761 subdomain {_BUCKET}.localhost")

    table_name = _unique_name("vhost")
    prefixed_name = _unique_name("vhost_prefixed")
    table = f"{NAMESPACE}.{table_name}"
    prefixed_table = f"{NAMESPACE}.{prefixed_name}"

    with _virtual_hosted_s3_proxy(seaweedfs_host_endpoint, _BUCKET) as (vhost_port, observed_hosts):
        # Unprefixed `http://localhost:<port>/` prepends `{bucket}.`, and a custom domain
        # whose leftmost label happens to equal the bucket name (`{_BUCKET}.localhost`) also
        # prepends `{bucket}.` rather than misclassifying it as an already-prefixed AWS host.
        cases: list[tuple[str, str, str, str]] = [
            (table_name, table, f"http://localhost:{vhost_port}/", f"{_BUCKET}.localhost"),
        ]
        try:
            socket.getaddrinfo(f"{_BUCKET}.{_BUCKET}.localhost", None)
        except socket.gaierror:
            pass
        else:
            cases.append(
                (
                    prefixed_name,
                    prefixed_table,
                    f"http://{_BUCKET.upper()}.localhost:{vhost_port}/",
                    f"{_BUCKET}.{_BUCKET}.localhost",
                )
            )
        for tbl_name, tbl_fqn, ep, expected_host_prefix in cases:
            observed_hosts.clear()
            vending_catalog.set_policy(
                tbl_name,
                _TableVendPolicy(
                    mode="storage_credentials",
                    s3_endpoint_override=ep,
                    path_style_access=False,
                ),
            )
            try:
                spark.sql(f"CREATE TABLE {tbl_fqn} (id BIGINT, v STRING) USING iceberg").collect()
                spark.sql(f"INSERT INTO {tbl_fqn} VALUES (1, 'vh_a'), (2, 'vh_b')").collect()
                assert [(r.id, r.v) for r in spark.sql(f"SELECT id, v FROM {tbl_fqn} ORDER BY id").collect()] == [
                    (1, "vh_a"),
                    (2, "vh_b"),
                ]
                assert observed_hosts, f"expected S3 requests through virtual-hosted proxy for {ep}"
                assert all(host.lower().startswith(f"{expected_host_prefix}:") for host in observed_hosts), (
                    observed_hosts
                )
            finally:
                vending_catalog.clear_policy(tbl_name)
                spark.sql(f"DROP TABLE IF EXISTS {tbl_fqn}").collect()


def test_s3_endpoint_validation_remote_signing_secret_isolation_and_uppercase_http(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
    sail_mode: SailMode,
) -> None:
    """Verify invalid endpoint rejection, remote-signing suppression, secret isolation, uppercase HTTP, and static defaults."""
    ns = f"{NAMESPACE}_validation"
    seaweedfs_port = urllib.parse.urlsplit(seaweedfs_host_endpoint).port
    assert seaweedfs_port is not None

    with (
        _vending_proxy(
            iceberg_rest_endpoint,
            seaweedfs_host_endpoint,
            # Static S3 credentials in `/v1/config` defaults must never vend when a table returns none.
            config_defaults={
                "s3.access-key-id": _VALID_ACCESS_KEY,
                "s3.secret-access-key": _VALID_SECRET_KEY,
                "s3.endpoint": seaweedfs_host_endpoint,
                "client.region": _REGION,
                "s3.path-style-access": "true",
            },
        ) as proxy,
        _vended_server(
            proxy.url,
            mode=sail_mode,
            invalid_env=True,
            extra_envs={
                # Poisoned AWS_ENDPOINT_URL + AWS_SKIP_SIGNATURE=true.
                "AWS_ENDPOINT_URL": "http://127.0.0.1:1",
                "AWS_SKIP_SIGNATURE": "true",
            },
        ) as server_remote,
        spark_session_factory(server_remote) as sessions,
    ):
        spark = sessions.create()
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}").collect()
        created_tables: list[str] = []
        policy_names: list[str] = []

        try:
            # Invalid `s3.endpoint` URLs fail closed without leaking `secret-pass`.
            # Seed the table once with valid credentials so read probes are idempotent under local-cluster task retries.
            bad_name = _unique_name("bad_ep")
            bad_tbl = f"{ns}.{bad_name}"
            policy_names.append(bad_name)
            created_tables.append(bad_tbl)
            spark.sql(f"CREATE TABLE {bad_tbl} (id BIGINT) USING iceberg").collect()
            spark.sql(f"INSERT INTO {bad_tbl} VALUES (1)").collect()
            for bad_endpoint in (
                "http://user:secret-pass@127.0.0.1:9000",
                "http://127.0.0.1:9000?session_tok=secret-pass",
                "http://127.0.0.1:9000#secret-pass",
                "ftp://127.0.0.1:9000",
                "not a url",
            ):
                proxy.set_policy(
                    bad_name,
                    _TableVendPolicy(mode="storage_credentials", s3_endpoint_override=bad_endpoint),
                )
                fresh_bad = sessions.create()
                with pytest.raises(Exception) as exc_info:  # noqa: PT011
                    fresh_bad.sql(f"SELECT id FROM {bad_tbl}").collect()
                err_text = str(exc_info.value)
                assert "endpoint" in err_text.lower(), err_text
                assert "secret-pass" not in err_text, err_text
            proxy.clear_policy(bad_name)

            # `s3.remote-signing-enabled: "  TRUE \n"` suppresses explicit `storage-credentials`.
            rs_name = _unique_name("remote_sign")
            rs_tbl = f"{ns}.{rs_name}"
            policy_names.append(rs_name)
            created_tables.append(rs_tbl)
            spark.sql(f"CREATE TABLE {rs_tbl} (id BIGINT) USING iceberg").collect()
            spark.sql(f"INSERT INTO {rs_tbl} VALUES (1)").collect()
            proxy.set_policy(
                rs_name,
                _TableVendPolicy(
                    mode="storage_credentials",
                    root_valid=True,
                    extra_table_config={"s3.remote-signing-enabled": "  TRUE \n"},
                ),
            )
            fresh_rs = sessions.create()
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh_rs.sql(f"INSERT INTO {rs_tbl} VALUES (2)").collect()

            # Partial secret in `storage-credentials` (AKID only) does not borrow secret from `config`.
            partial_name = _unique_name("partial_secret")
            partial_tbl = f"{ns}.{partial_name}"
            policy_names.append(partial_name)
            created_tables.append(partial_tbl)
            spark.sql(f"CREATE TABLE {partial_tbl} (id BIGINT) USING iceberg").collect()
            spark.sql(f"INSERT INTO {partial_tbl} VALUES (1)").collect()
            proxy.set_policy(
                partial_name,
                _TableVendPolicy(
                    mode="storage_credentials",
                    extra_table_config={
                        "s3.secret-access-key": _VALID_SECRET_KEY,
                        "s3.endpoint": seaweedfs_host_endpoint,
                        "client.region": _REGION,
                        "s3.path-style-access": "true",
                    },
                    raw_storage_credentials=[
                        {"prefix": "{location}", "config": {"s3.access-key-id": _VALID_ACCESS_KEY}}
                    ],
                ),
            )
            fresh_partial = sessions.create()
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh_partial.sql(f"INSERT INTO {partial_tbl} VALUES (2)").collect()

            # Cross-cloud credential (`gcs.oauth2.token` for S3 table) never installs vended S3 creds.
            cc_name = _unique_name("cross_cloud")
            cc_tbl = f"{ns}.{cc_name}"
            policy_names.append(cc_name)
            created_tables.append(cc_tbl)
            spark.sql(f"CREATE TABLE {cc_tbl} (id BIGINT) USING iceberg").collect()
            spark.sql(f"INSERT INTO {cc_tbl} VALUES (1)").collect()
            proxy.set_policy(
                cc_name,
                _TableVendPolicy(
                    mode="storage_credentials",
                    raw_storage_credentials=[
                        {"prefix": "{location}", "config": {"gcs.oauth2.token": "wrong-cloud-tok"}}
                    ],
                ),
            )
            fresh_cc = sessions.create()
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh_cc.sql(f"INSERT INTO {cc_tbl} VALUES (2)").collect()

            # Uppercase `HTTP://127.0.0.1:<port>` overrides poisoned AWS_ENDPOINT_URL + AWS_SKIP_SIGNATURE=true.
            upper_name = _unique_name("upper_http")
            upper_tbl = f"{ns}.{upper_name}"
            policy_names.append(upper_name)
            created_tables.append(upper_tbl)
            proxy.set_policy(
                upper_name,
                _TableVendPolicy(
                    mode="storage_credentials",
                    root_valid=True,
                    s3_endpoint_override=f"HTTP://127.0.0.1:{seaweedfs_port}",
                ),
            )
            spark.sql(f"CREATE TABLE {upper_tbl} (id BIGINT) USING iceberg").collect()
            spark.sql(f"INSERT INTO {upper_tbl} VALUES (1), (2)").collect()
            assert [r.id for r in spark.sql(f"SELECT id FROM {upper_tbl} ORDER BY id").collect()] == [1, 2]

            # Static S3 creds in `/v1/config` `defaults` never vend when table returns `mode="none"`.
            static_name = _unique_name("static_defaults")
            static_tbl = f"{ns}.{static_name}"
            policy_names.append(static_name)
            created_tables.append(static_tbl)
            spark.sql(f"CREATE TABLE {static_tbl} (id BIGINT) USING iceberg").collect()
            spark.sql(f"INSERT INTO {static_tbl} VALUES (5)").collect()
            proxy.set_policy(static_name, _TableVendPolicy(mode="none"))
            fresh_static = sessions.create()
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh_static.sql(f"SELECT id FROM {static_tbl}").collect()
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh_static.sql(f"INSERT INTO {static_tbl} VALUES (6)").collect()
        finally:
            for name in policy_names:
                proxy.clear_policy(name)
            for tbl in created_tables:
                spark.sql(f"DROP TABLE IF EXISTS {tbl}").collect()


def test_http_error_mapping_secret_redaction_expired_and_endpoint_change(
    spark: SparkSession,
    remote: str,
    sail_mode: SailMode,
    vending_catalog: _VendingProxy,
    seaweedfs_host_endpoint: str,
) -> None:
    """Verify HTTP error mapping, secret redaction, already-expired rejection, and refresh endpoint change."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}").collect()
    canary = "SUPER-SECRET-CANARY-987654"
    bad_body = f'{{"not-valid-load-table": "{canary}"}}'.encode()

    err_lt_name = _unique_name("err_lt")
    stage_bad_name = _unique_name("stage_400_bad")
    mal_lt_name = _unique_name("mal_lt")
    mal_cred_name = _unique_name("mal_cred")
    reg_bad_name = _unique_name("reg_bad")
    expired_name = _unique_name("already_expired")
    ep_change_name = _unique_name("ep_change")

    policy_names = [err_lt_name, stage_bad_name, mal_lt_name, mal_cred_name, expired_name, ep_change_name]
    created_tables: list[str] = []

    try:
        # 401/403/429 on loadTable map cleanly.
        for status, err_type in (
            (401, "NotAuthorizedException"),
            (403, "ForbiddenException"),
            (429, "ServiceUnavailableException"),
        ):
            vending_catalog.set_policy(
                err_lt_name,
                _TableVendPolicy(fail_load_table=(status, err_type, f"status-{status}")),
            )
            with pytest.raises(Exception, match=rf"(?i)status-{status}|{status}|unauthorized|forbidden|rate"):
                spark.sql(f"SELECT * FROM {NAMESPACE}.{err_lt_name}").collect()
        vending_catalog.clear_policy(err_lt_name)

        # A confirmed missing CREATE OR REPLACE target can use ordinary creation.
        # Test both initial and cached staging rejection on isolated servers.
        for idx, (status, err_type) in enumerate(
            (
                (501, "NotImplementedException"),
                (406, "NotAcceptableException"),
            )
        ):
            unsup_name = _unique_name(f"stage_unsup_{status}_{idx}")
            policy_names.append(unsup_name)
            vending_catalog.set_policy(
                unsup_name,
                _TableVendPolicy(fail_stage_create_error=(status, err_type, f"stage-{status}")),
            )
            with (
                _vended_server(vending_catalog.url, mode=sail_mode, invalid_env=True) as iso_remote,
                spark_session_factory(iso_remote) as iso_sessions,
            ):
                iso_spark = iso_sessions.create()
                ctas = f"{NAMESPACE}.{unsup_name}"
                ddl = f"{NAMESPACE}.{_unique_name('cached_unsup')}"
                created_tables.extend([ctas, ddl])
                start = vending_catalog.mark()
                iso_spark.sql(f"CREATE OR REPLACE TABLE {ctas} USING iceberg AS SELECT 1 AS id").collect()
                assert iso_spark.table(ctas).collect() == [(1,)]
                assert [(staged, code) for _, _, staged, code, _ in _create_table_requests(vending_catalog, start)] == [
                    (True, status),
                    (False, 200),
                ]
                start = vending_catalog.mark()
                iso_spark.sql(f"CREATE OR REPLACE TABLE {ddl} (id BIGINT) USING iceberg").collect()
                assert iso_spark.table(ddl).collect() == []
                assert [(staged, code) for _, _, staged, code, _ in _create_table_requests(vending_catalog, start)] == [
                    (False, 200)
                ]

        # 405, 400 UnsupportedOperationException, and 400 BadRequestException on stage-create map
        # to "Failed to stage Iceberg table" (never silently reclassified as UnsupportedCapability).
        for idx, (status, err_type, msg) in enumerate(
            (
                (405, "UnsupportedOperationException", "stage-405"),
                (400, "UnsupportedOperationException", "stage-400-unsup"),
                (400, "BadRequestException", "stage-400-bad"),
            )
        ):
            bad_stage_name = stage_bad_name if idx == 2 else _unique_name(f"stage_err_{status}_{idx}")
            policy_names.append(bad_stage_name)
            vending_catalog.set_policy(
                bad_stage_name,
                _TableVendPolicy(fail_stage_create_error=(status, err_type, msg)),
            )
            start = vending_catalog.mark()
            with pytest.raises(Exception, match=r"(?i)Failed to stage Iceberg table"):
                spark.sql(f"CREATE TABLE {NAMESPACE}.{bad_stage_name} USING iceberg AS SELECT 1 AS id").collect()
            assert len(_create_table_requests(vending_catalog, start)) == 1
            vending_catalog.clear_policy(bad_stage_name)

        # Malformed-200 JSON secret-body redaction on loadTable.
        vending_catalog.set_policy(mal_lt_name, _TableVendPolicy(load_table_malformed_200_body=bad_body))
        with pytest.raises(Exception) as exc_lt:  # noqa: PT011
            spark.sql(f"SELECT * FROM {NAMESPACE}.{mal_lt_name}").collect()
        assert canary not in str(exc_lt.value)
        vending_catalog.clear_policy(mal_lt_name)

        # Malformed-200 JSON secret-body redaction on /credentials refresh.
        mal_cred_tbl = f"{NAMESPACE}.{mal_cred_name}"
        created_tables.append(mal_cred_tbl)
        spark.sql(f"CREATE TABLE {mal_cred_tbl} (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO {mal_cred_tbl} VALUES (1)").collect()
        vending_catalog.set_policy(
            mal_cred_name,
            _TableVendPolicy(
                mode="storage_credentials",
                short_expiry_ms=_SHORT_EXPIRY_MS,
                credentials_malformed_200_body=bad_body,
            ),
        )
        with spark_session_factory(remote) as sessions:
            f_mal = sessions.create()
            assert [r.id for r in f_mal.sql(f"SELECT id FROM {mal_cred_tbl}").collect()] == [1]
            deadline_ms = vending_catalog.stamped_expiry_ms(mal_cred_name)
            assert deadline_ms is not None
            _wait_past_ms(deadline_ms)
            with pytest.raises(Exception) as exc_cred:  # noqa: PT011
                f_mal.sql(f"SELECT id FROM {mal_cred_tbl}").collect()
            assert canary not in str(exc_cred.value)
        vending_catalog.clear_policy(mal_cred_name)

        # Malformed-200 JSON secret-body redaction on register_table.
        reg_start = vending_catalog.mark()
        vending_catalog.set_register_malformed_200_body(bad_body)
        with pytest.raises(Exception) as exc_reg:  # noqa: PT011
            spark.sql(
                f"CALL sail.system.register_table("
                f"table => 'sail.{NAMESPACE}.{reg_bad_name}', "
                f"metadata_file => 's3://{_BUCKET}/demo/nonexistent/v0.json')"
            ).collect()
        assert canary not in str(exc_reg.value)
        assert any(
            r.method == "POST" and r.path.endswith(f"/{NAMESPACE}/register") and r.status == 200
            for r in vending_catalog.records_since(reg_start)
        )
        vending_catalog.set_register_malformed_200_body(None)

        # Already-expired credential (`s3.session-token-expires-at-ms=1000`) fails cleanly without leaking canaries.
        expired_tbl = f"{NAMESPACE}.{expired_name}"
        created_tables.append(expired_tbl)
        spark.sql(f"CREATE TABLE {expired_tbl} (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO {expired_tbl} VALUES (1)").collect()
        expired_cred_entry = {
            "prefix": "{location}",
            "config": {
                "s3.access-key-id": "ASIA-EXPIRED-KEY",
                "s3.secret-access-key": "EXPIRED-SECRET-CANARY",
                "s3.session-token": "EXPIRED-TOKEN-CANARY",
                "s3.session-token-expires-at-ms": "1000",
                "s3.endpoint": seaweedfs_host_endpoint,
                "client.region": _REGION,
                "s3.path-style-access": "true",
            },
        }
        vending_catalog.set_policy(
            expired_name,
            _TableVendPolicy(
                mode="storage_credentials",
                raw_storage_credentials=[expired_cred_entry],
                credentials_raw_storage_credentials=[expired_cred_entry],
            ),
        )
        with spark_session_factory(remote) as sessions:
            f_exp = sessions.create()
            with pytest.raises(Exception) as exc_exp:  # noqa: PT011
                f_exp.sql(f"SELECT id FROM {expired_tbl}").collect()
            msg_exp = str(exc_exp.value)
            assert "expired" in msg_exp.lower(), msg_exp
            for leaked in ("EXPIRED-SECRET-CANARY", "EXPIRED-TOKEN-CANARY"):
                assert leaked not in msg_exp, msg_exp
        vending_catalog.clear_policy(expired_name)

        # Endpoint-change fail-closed on refresh ("another storage") in both `local` and `local-cluster`.
        ep_change_tbl = f"{NAMESPACE}.{ep_change_name}"
        created_tables.append(ep_change_tbl)
        spark.sql(f"CREATE TABLE {ep_change_tbl} (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO {ep_change_tbl} VALUES (99), (100)").collect()
        vending_catalog.set_policy(
            ep_change_name,
            _TableVendPolicy(
                mode="storage_credentials",
                short_expiry_ms=_SHORT_EXPIRY_MS,
                refresh_endpoint_override="http://127.0.0.1:1",
            ),
        )
        with spark_session_factory(remote) as sessions:
            f_ep = sessions.create()
            assert [r.id for r in f_ep.sql(f"SELECT id FROM {ep_change_tbl} ORDER BY id").collect()] == [99, 100]
            deadline_ms = vending_catalog.stamped_expiry_ms(ep_change_name)
            assert deadline_ms is not None
            _wait_past_ms(deadline_ms)
            with pytest.raises(Exception, match=r"(?i)another storage"):
                f_ep.sql(f"SELECT id FROM {ep_change_tbl}").collect()
    finally:
        vending_catalog.set_register_malformed_200_body(None)
        for name in policy_names:
            vending_catalog.clear_policy(name)
        for tbl in created_tables:
            spark.sql(f"DROP TABLE IF EXISTS {tbl}").collect()


def test_vended_cache_isolation_multi_endpoint_and_cross_session(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
    sail_mode: SailMode,
) -> None:
    """Verify global listing/statistics/footer caches isolate vended routes across endpoints and sessions."""
    uid = uuid.uuid4().hex[:8]
    ns = f"{NAMESPACE}_cache_iso_{uid}"
    virtual_bucket = f"shared-cache-{uid}"
    shared_dir = f"s3://{virtual_bucket}/shared_data"
    parquet_dir = f"{shared_dir}/parquet_tbl"
    delta_dir = f"{shared_dir}/delta_tbl"
    tbl_a_name = _unique_name("ep_a")
    tbl_b_name = _unique_name("ep_b")
    tbl_a = f"{ns}.{tbl_a_name}"
    tbl_b = f"{ns}.{tbl_b_name}"

    ep_a_prefix = f"zzz_cache_iso_{uid}/ep_a"
    ep_b_prefix = f"zzz_cache_iso_{uid}/ep_b"

    with (
        namespaced_s3_proxy(
            seaweedfs_host_endpoint,
            _BUCKET,
            virtual_bucket,
            ep_a_prefix,
            _VALID_ACCESS_KEY,
            upstream_access_key=_VALID_ACCESS_KEY,
            upstream_secret_key=_VALID_SECRET_KEY,
            region=_REGION,
        ) as raw_ep_a,
        _with_start_after_prefix(raw_ep_a, virtual_bucket, ep_a_prefix) as ep_a,
        namespaced_s3_proxy(
            seaweedfs_host_endpoint,
            _BUCKET,
            virtual_bucket,
            ep_b_prefix,
            _VALID_ACCESS_KEY,
            upstream_access_key=_VALID_ACCESS_KEY,
            upstream_secret_key=_VALID_SECRET_KEY,
            region=_REGION,
        ) as raw_ep_b,
        _with_start_after_prefix(raw_ep_b, virtual_bucket, ep_b_prefix) as ep_b,
        _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as proxy,
        _vended_server(
            proxy.url,
            mode=sail_mode,
            invalid_env=False,
            extra_envs={
                # Ambient env points at ep_a with INVALID keys so unvended reads get HTTP 403.
                "AWS_ACCESS_KEY_ID": _INVALID_ACCESS_KEY,
                "AWS_SECRET_ACCESS_KEY": _INVALID_SECRET_KEY,
                "AWS_ENDPOINT": ep_a,
                "AWS_REGION": _REGION,
                "AWS_ALLOW_HTTP": "true",
                "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
                # Enable ALL global caches explicitly.
                "SAIL_EXECUTION__FILE_LISTING_CACHE__TYPE": "global",
                "SAIL_EXECUTION__FILE_LISTING_CACHE__TTL": "300",
                "SAIL_PARQUET__FILE_STATISTICS_CACHE__TYPE": "global",
                "SAIL_PARQUET__FILE_STATISTICS_CACHE__TTL": "300",
                "SAIL_PARQUET__FILE_METADATA_CACHE__TYPE": "global",
                "SAIL_PARQUET__FILE_METADATA_CACHE__TTL": "300",
            },
        ) as server_remote,
        spark_session_factory(server_remote) as sessions,
    ):
        proxy.set_policy(
            tbl_a_name,
            _TableVendPolicy(
                mode="storage_credentials",
                raw_storage_credentials=[
                    {"prefix": "{location}", "config": proxy.s3_credential_config(valid=True)},
                    {
                        "prefix": shared_dir,
                        "config": proxy.s3_credential_config(valid=True, endpoint_override=ep_a),
                    },
                ],
            ),
        )
        proxy.set_policy(
            tbl_b_name,
            _TableVendPolicy(
                mode="storage_credentials",
                raw_storage_credentials=[
                    {"prefix": "{location}", "config": proxy.s3_credential_config(valid=True)},
                    {
                        "prefix": shared_dir,
                        "config": proxy.s3_credential_config(valid=True, endpoint_override=ep_b),
                    },
                ],
            ),
        )
        seeder_a = sessions.create()
        seeder_b = sessions.create()
        try:
            seeder_a.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}").collect()
            seeder_a.sql(f"CREATE TABLE {tbl_a} (id BIGINT) USING iceberg").collect()
            seeder_a.sql(f"CREATE TABLE {tbl_b} (id BIGINT) USING iceberg").collect()

            # Write distinct Parquet and Delta payloads at the EXACT SAME URIs under
            # `s3://{virtual_bucket}/shared_data` on ep_a vs ep_b.
            seeder_a.sql(f"SELECT id FROM {tbl_a}").collect()
            seeder_a.sql("SELECT CAST(101 AS BIGINT) AS id, 'from_a' AS src").write.mode("overwrite").parquet(
                parquet_dir
            )
            seeder_a.sql("SELECT CAST(101 AS BIGINT) AS id, 'delta_from_a' AS src").write.format("delta").mode(
                "overwrite"
            ).save(delta_dir)
            seeder_b.sql(f"SELECT id FROM {tbl_b}").collect()
            seeder_b.sql("SELECT CAST(202 AS BIGINT) AS id, 'from_b' AS src").write.mode("overwrite").parquet(
                parquet_dir
            )
            seeder_b.sql("SELECT CAST(202 AS BIGINT) AS id, 'delta_from_b' AS src").write.format("delta").mode(
                "overwrite"
            ).save(delta_dir)

            # 1. Cross-session multi-endpoint isolation under global caches and per-session DeltaTableCache.
            sess_a = sessions.create()
            sess_b = sessions.create()
            sess_a.sql(f"SELECT id FROM {tbl_a}").collect()
            sess_b.sql(f"SELECT id FROM {tbl_b}").collect()
            rows_a = [(r.id, r.src) for r in sess_a.read.parquet(parquet_dir).collect()]
            rows_b = [(r.id, r.src) for r in sess_b.read.parquet(parquet_dir).collect()]
            assert rows_a == [(101, "from_a")], rows_a
            assert rows_b == [(202, "from_b")], rows_b
            delta_rows_a = [
                (r.id, r.src)
                for r in sess_a.read.format("delta").option("metadataAsDataRead", "true").load(delta_dir).collect()
            ]
            delta_rows_b = [
                (r.id, r.src)
                for r in sess_b.read.format("delta").option("metadataAsDataRead", "true").load(delta_dir).collect()
            ]
            assert delta_rows_a == [(101, "delta_from_a")], delta_rows_a
            assert delta_rows_b == [(202, "delta_from_b")], delta_rows_b

            # 2. Same-session multi-endpoint isolation: switching route from ep_a -> ep_b must
            # separate cached listing, file statistics, Parquet footer, and per-session DeltaTableCache
            # entries immediately (proving `Some(scope_1) != Some(scope_2)`).
            same_sess = sessions.create()
            same_sess.sql(f"SELECT id FROM {tbl_a}").collect()
            assert [(r.id, r.src) for r in same_sess.read.parquet(parquet_dir).collect()] == [(101, "from_a")]
            for _ in range(2):
                assert [
                    (r.id, r.src)
                    for r in same_sess.read.format("delta")
                    .option("metadataAsDataRead", "true")
                    .load(delta_dir)
                    .collect()
                ] == [(101, "delta_from_a")]
            same_sess.sql(f"SELECT id FROM {tbl_b}").collect()
            assert [(r.id, r.src) for r in same_sess.read.parquet(parquet_dir).collect()] == [(202, "from_b")]
            assert [
                (r.id, r.src)
                for r in same_sess.read.format("delta").option("metadataAsDataRead", "true").load(delta_dir).collect()
            ] == [(202, "delta_from_b")]

            # 3. Cross-session 403 leak isolation: an unauthorized session with no vended route
            # must fail against ep_a (HTTP 403) and NEVER read cached listing/stats/footer/Delta entries.
            unauth_sess = sessions.create()
            with pytest.raises(Exception, match=r"(?i)403|AccessDenied|Forbidden|Unauthorized"):
                unauth_sess.read.parquet(parquet_dir).collect()
            with pytest.raises(Exception, match=r"(?i)403|AccessDenied|Forbidden|Unauthorized"):
                unauth_sess.read.format("delta").option("metadataAsDataRead", "true").load(delta_dir).collect()

            # 4. Same-session DROP route eviction separates `Some(scope)` from `None` (Ambient)
            # within the same per-session DeltaTableCache.
            same_sess.sql(f"DROP TABLE {tbl_a}").collect()
            same_sess.sql(f"DROP TABLE {tbl_b}").collect()
            with pytest.raises(Exception, match=r"(?i)403|AccessDenied|Forbidden|Unauthorized"):
                same_sess.read.format("delta").option("metadataAsDataRead", "true").load(delta_dir).collect()
        finally:
            proxy.clear_policy(tbl_a_name)
            proxy.clear_policy(tbl_b_name)
            seeder_a.sql(f"DROP TABLE IF EXISTS {tbl_a}").collect()
            seeder_a.sql(f"DROP TABLE IF EXISTS {tbl_b}").collect()


def test_clamping_remote_signing_eviction_and_raw_paths(
    spark: SparkSession,
    remote: str,
    vending_catalog: _VendingProxy,
    seaweedfs_host_endpoint: str,
) -> None:
    """Verify out-of-root broad ancestor clamping, vending-disabled/remote-signing eviction,
    remote-signing precedence over ancestor & legacy fallback (load & refresh), and raw space/UTF-8 paths.
    """
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}").collect()
    uid = uuid.uuid4().hex[:8]
    shared_root = f"s3://{_BUCKET}/shared_root_{uid}"
    t1_data = f"{shared_root}/t1_data"
    t2_data = f"{shared_root}/t2_data"

    t1_name = _unique_name("clamp_t1")
    t2_name = _unique_name("clamp_t2")
    evict_name = _unique_name("evict")
    rs_load_name = _unique_name("rs_load")
    rs_refresh_name = _unique_name("rs_refresh")
    raw_space_name = _unique_name("raw_space")
    raw_utf8_name = _unique_name("raw_utf8")

    t1 = f"{NAMESPACE}.{t1_name}"
    t2 = f"{NAMESPACE}.{t2_name}"
    evict_tbl = f"{NAMESPACE}.{evict_name}"
    rs_load_tbl = f"{NAMESPACE}.{rs_load_name}"
    rs_refresh_tbl = f"{NAMESPACE}.{rs_refresh_name}"
    raw_space_tbl = f"{NAMESPACE}.{raw_space_name}"
    raw_utf8_tbl = f"{NAMESPACE}.{raw_utf8_name}"

    all_names = [t1_name, t2_name, evict_name, rs_load_name, rs_refresh_name, raw_space_name, raw_utf8_name]
    all_tables = [t1, t2, evict_tbl, rs_load_tbl, rs_refresh_tbl, raw_space_tbl, raw_utf8_tbl]

    try:
        # 1. Out-of-root broad ancestor covering `write.data.path` must clamp strictly to
        # `t1_data` without exposing sibling `t2_data`.
        sibling_probe = _put_s3_object(
            seaweedfs_host_endpoint,
            f"shared_root_{uid}/t2_data/probe.json",
            b'{"secret": 1}\n',
        )
        vending_catalog.set_policy(
            t1_name,
            _TableVendPolicy(
                mode="storage_credentials",
                root_valid=True,
                extra_credentials=[(shared_root, True)],
            ),
        )
        spark.sql(
            f"CREATE TABLE {t1} (id BIGINT) USING iceberg TBLPROPERTIES ('write.data.path'='{t1_data}')"
        ).collect()
        spark.sql(f"INSERT INTO {t1} VALUES (11), (12)").collect()
        vending_catalog.set_policy(
            t2_name,
            _TableVendPolicy(
                mode="storage_credentials",
                root_valid=True,
                extra_credentials=[(t2_data, True)],
            ),
        )
        spark.sql(
            f"CREATE TABLE {t2} (id BIGINT) USING iceberg TBLPROPERTIES ('write.data.path'='{t2_data}')"
        ).collect()
        spark.sql(f"INSERT INTO {t2} VALUES (21)").collect()
        vending_catalog.set_policy(t2_name, _TableVendPolicy(mode="none"))

        with spark_session_factory(remote) as sessions:
            fresh = sessions.create()
            assert [r.id for r in fresh.sql(f"SELECT id FROM {t1} ORDER BY id").collect()] == [11, 12]
            fresh.sql(f"INSERT INTO {t1} VALUES (13)").collect()
            assert [r.id for r in fresh.sql(f"SELECT id FROM {t1} ORDER BY id").collect()] == [11, 12, 13]
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh.sql(f"SELECT id FROM {t2}").collect()
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh.read.json(sibling_probe).collect()

        # 2. Vending-disabled & remote-signing evict stale warm routes, while
        # `CREATE TABLE IF NOT EXISTS` on an existing table preserves them.
        spark.sql(f"CREATE TABLE {evict_tbl} (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO {evict_tbl} VALUES (1)").collect()
        evict_loc = vending_catalog.resolve_location(NAMESPACE, evict_name)
        assert evict_loc is not None
        evict_probe = _put_probe_under_location(seaweedfs_host_endpoint, evict_loc)

        with spark_session_factory(remote) as sessions:
            sess = sessions.create()
            assert [r.id for r in sess.sql(f"SELECT id FROM {evict_tbl}").collect()] == [1]
            assert sess.read.json(evict_probe).collect() == [(1,)]

            # `CREATE TABLE IF NOT EXISTS` does not evict warm credentials.
            sess.sql(f"CREATE TABLE IF NOT EXISTS {evict_tbl} (id BIGINT) USING iceberg").collect()
            assert sess.read.json(evict_probe).collect() == [(1,)]

            # Disabling vending evicts the previously installed route in the same session.
            vending_catalog.set_policy(evict_name, _TableVendPolicy(mode="none"))
            with pytest.raises(Exception):  # noqa: B017, PT011
                sess.sql(f"SELECT id FROM {evict_tbl}").collect()
            with pytest.raises(Exception):  # noqa: B017, PT011
                sess.read.json(evict_probe).collect()

            # Re-enable vending, re-warm, then switch to remote-signing -> must evict again.
            vending_catalog.clear_policy(evict_name)
            assert [r.id for r in sess.sql(f"SELECT id FROM {evict_tbl}").collect()] == [1]
            assert sess.read.json(evict_probe).collect() == [(1,)]
            vending_catalog.set_policy(
                evict_name,
                _TableVendPolicy(
                    mode="storage_credentials",
                    root_valid=True,
                    extra_table_config={"s3.remote-signing-enabled": "true"},
                ),
            )
            with pytest.raises(Exception):  # noqa: B017, PT011
                sess.sql(f"SELECT id FROM {evict_tbl}").collect()
            with pytest.raises(Exception):  # noqa: B017, PT011
                sess.read.json(evict_probe).collect()
        vending_catalog.clear_policy(evict_name)

        # 3. More-specific `s3.remote-signing-enabled=true` entry outranks broader valid
        # parent prefix AND suppresses legacy `LoadTableResult.config` fallback on load and refresh.
        spark.sql(f"CREATE TABLE {rs_load_tbl} (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO {rs_load_tbl} VALUES (5)").collect()
        valid_cfg = vending_catalog.s3_credential_config(valid=True)
        vending_catalog.set_policy(
            rs_load_name,
            _TableVendPolicy(
                mode="storage_credentials",
                extra_table_config=dict(valid_cfg),
                raw_storage_credentials=[
                    {"prefix": f"s3://{_BUCKET}", "config": dict(valid_cfg)},
                    {"prefix": "{location}", "config": {"s3.remote-signing-enabled": "true"}},
                ],
            ),
        )
        with spark_session_factory(remote) as sessions:
            fresh = sessions.create()
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh.sql(f"SELECT id FROM {rs_load_tbl}").collect()

        # Refresh path: initial short-lived vended creds succeed, then `/credentials` returns
        # broader valid parent + exact remote-signing entry while `LoadTableResult.config` has
        # valid legacy keys -> refresh MUST fail instead of falling back to parent or legacy keys.
        spark.sql(f"CREATE TABLE {rs_refresh_tbl} (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO {rs_refresh_tbl} VALUES (7)").collect()
        vending_catalog.set_policy(
            rs_refresh_name,
            _TableVendPolicy(
                mode="storage_credentials",
                short_expiry_ms=_SHORT_EXPIRY_MS,
                extra_table_config=dict(valid_cfg),
                credentials_raw_storage_credentials=[
                    {"prefix": f"s3://{_BUCKET}", "config": dict(valid_cfg)},
                    {"prefix": "{location}", "config": {"s3.remote-signing-enabled": "true"}},
                ],
            ),
        )
        with spark_session_factory(remote) as sessions:
            fresh = sessions.create()
            assert [r.id for r in fresh.sql(f"SELECT id FROM {rs_refresh_tbl}").collect()] == [7]
            deadline_ms = vending_catalog.stamped_expiry_ms(rs_refresh_name)
            assert deadline_ms is not None
            _wait_past_ms(deadline_ms)
            refresh_start = vending_catalog.mark()
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh.sql(f"SELECT id FROM {rs_refresh_tbl}").collect()
            assert _load_credentials_requests(vending_catalog, refresh_start) == [
                (f"{NAMESPACE}/tables/{rs_refresh_name}/credentials", 200)
            ]
            # Only the planning loadTable happened; RemoteSigning short-circuited without fallback loadTable.
            assert len(_load_table_requests(vending_catalog, refresh_start)) == 1

        # 4. Raw space (`my table`) and raw UTF-8 (`café`) Iceberg `write.data.path` locations and
        # credential prefixes route cleanly through `StorageRouteTarget` on both write and read.
        for tbl_name, tbl_fqn, data_loc, val in (
            (raw_space_name, raw_space_tbl, f"s3://{_BUCKET}/demo/my table_{uid}", 31),
            (raw_utf8_name, raw_utf8_tbl, f"s3://{_BUCKET}/demo/café_{uid}", 32),
        ):
            vending_catalog.set_policy(
                tbl_name,
                _TableVendPolicy(
                    mode="storage_credentials",
                    root_valid=True,
                    extra_credentials=[(data_loc, True)],
                ),
            )
            spark.sql(
                f"CREATE TABLE {tbl_fqn} (id BIGINT) USING iceberg TBLPROPERTIES ('write.data.path'='{data_loc}')"
            ).collect()
            spark.sql(f"INSERT INTO {tbl_fqn} VALUES ({val})").collect()
            with spark_session_factory(remote) as sessions:
                fresh = sessions.create()
                assert [r.id for r in fresh.sql(f"SELECT id FROM {tbl_fqn}").collect()] == [val]
    finally:
        for name in all_names:
            vending_catalog.clear_policy(name)
        for tbl in all_tables:
            spark.sql(f"DROP TABLE IF EXISTS {tbl}").collect()


def test_non_staged_ctas_rejects_recreated_table(
    sail_mode: SailMode,
    vending_catalog: _VendingProxy,
) -> None:
    """A competing table with the same path and schema must never receive the first creator's data."""
    with (
        _vended_server(vending_catalog.url, mode=sail_mode) as server_remote,
        spark_session_factory(server_remote) as sessions,
    ):
        session = sessions.create()
        session.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}").collect()
        for ddl in ("CREATE OR REPLACE TABLE", "CREATE TABLE", "CREATE TABLE IF NOT EXISTS"):
            name = _unique_name("recreated_ctas")
            table = f"{NAMESPACE}.{name}"
            vending_catalog.set_policy(
                name,
                _TableVendPolicy(
                    fail_stage_create_error=(501, "NotImplementedException", "unsupported"),
                    create_response_uuid=str(uuid.uuid4()),
                ),
            )
            try:
                with pytest.raises(Exception, match=r"(?i)uuid"):
                    session.sql(f"{ddl} {table} USING iceberg AS SELECT 7 AS id").collect()
                assert session.table(table).collect() == []
            finally:
                vending_catalog.clear_policy(name)
                session.sql(f"DROP TABLE IF EXISTS {table}").collect()


def test_non_staged_ctas_skips_concurrent_table(
    vending_catalog: _VendingProxy,
    seaweedfs_host_endpoint: str,
    sail_mode: SailMode,
) -> None:
    name = _unique_name("ctas_race")
    table = f"{NAMESPACE}.{name}"
    prefix = f"ctas_race/{name}/"
    location = f"s3://{_BUCKET}/{prefix}"
    s3 = _s3_client(seaweedfs_host_endpoint)

    def inventory() -> dict[str, str]:
        return {
            obj["Key"]: obj["ETag"]
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=_BUCKET, Prefix=prefix)
            for obj in page.get("Contents", [])
        }

    # The first unsupported stage request disables staging for this catalog.
    with (
        _vended_server(vending_catalog.url, mode=sail_mode) as server_remote,
        spark_session_factory(server_remote) as sessions,
    ):
        session = sessions.create()
        session.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}").collect()
        try:
            session.sql(f"CREATE TABLE {table} (id BIGINT) USING iceberg LOCATION '{location}'").collect()
            session.sql(f"INSERT INTO {table} VALUES (7)").collect()
            before = inventory()
            assert any(key.endswith(".parquet") for key in before)
            query = (
                f"CREATE TABLE IF NOT EXISTS {table} USING iceberg LOCATION '{location}' "
                "AS SELECT id FROM range(100, 110, 1, 3) ORDER BY id"
            )
            for staged, status in [(True, 501), (False, 409)]:
                # Reveal the winner either before the deferred existence check (stage fallback)
                # or only on the non-staged create itself (a real REST create conflict).
                vending_catalog.set_policy(
                    name,
                    _TableVendPolicy(
                        hide_table_until_create=True,
                        fail_stage_create_error=(501, "NotImplementedException", "unsupported"),
                    ),
                )
                start = vending_catalog.mark()
                session.sql(query).collect()
                assert _create_table_requests(vending_catalog, start) == [
                    (f"{NAMESPACE}/tables", name, staged, status, DELEGATION_VALUE)
                ]
                assert any(
                    path == f"{NAMESPACE}/tables/{name}" and code == 200
                    for path, code, _ in _load_table_requests(vending_catalog, start)
                )
                assert inventory() == before
                assert session.table(table).collect() == [(7,)]

            # A conflict without a visible winner cannot be treated as a successful no-op.
            session.sql(f"DROP TABLE {table}").collect()
            error = {"code": 409, "type": "AlreadyExistsException", "message": "missing winner"}
            payload = json.dumps({"error": error}).encode()
            vending_catalog.set_policy(name, _TableVendPolicy(fail_create_table_raw=(409, "application/json", payload)))
            with pytest.raises(Exception, match=r"(?i)already exists"):
                session.sql(query).collect()
        finally:
            vending_catalog.clear_policy(name)
            session.sql(f"DROP TABLE IF EXISTS {table}").collect()


def test_stage_create_409_classification_and_ignore_if_exists_race(
    spark: SparkSession,
    vending_catalog: _VendingProxy,
) -> None:
    """Verify staged CTAS HTTP 409 classification and IgnoreIfExists race verification."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}").collect()
    race_name = _unique_name("stage_race")
    ghost_name = _unique_name("stage_ghost_409")
    loc_name = _unique_name("stage_loc_409")

    race_tbl = f"{NAMESPACE}.{race_name}"
    ghost_tbl = f"{NAMESPACE}.{ghost_name}"
    loc_tbl = f"{NAMESPACE}.{loc_name}"

    try:
        # 1. Genuine concurrent 409 AlreadyExistsException race on `stage-create: true`:
        # pre-race GET returns 404, real iceberg-rest-fixture returns 409 AlreadyExistsException
        # on stage-create, then follow-up GET confirms the winner table exists -> no-op.
        spark.sql(f"CREATE TABLE {race_tbl} (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO {race_tbl} VALUES (7)").collect()
        assert [r.id for r in spark.sql(f"SELECT id FROM {race_tbl}").collect()] == [7]

        vending_catalog.set_policy(race_name, _TableVendPolicy(hide_table_until_create=True))
        start = vending_catalog.mark()
        spark.sql(f"CREATE TABLE IF NOT EXISTS {race_tbl} USING iceberg AS SELECT CAST(99 AS BIGINT) AS id").collect()
        assert (f"{NAMESPACE}/tables", race_name, True, 409, DELEGATION_VALUE) in _create_table_requests(
            vending_catalog, start
        )
        assert any(
            req_path == f"{NAMESPACE}/tables/{race_name}" and status == 200
            for req_path, status, _ in _load_table_requests(vending_catalog, start)
        )
        assert [r.id for r in spark.sql(f"SELECT id FROM {race_tbl}").collect()] == [7]

        vending_catalog.set_policy(race_name, _TableVendPolicy(hide_table_until_create=True))
        start = vending_catalog.mark()
        spark.sql("SELECT CAST(88 AS BIGINT) AS id").write.format("iceberg").mode("ignore").saveAsTable(race_tbl)
        assert (f"{NAMESPACE}/tables", race_name, True, 409, DELEGATION_VALUE) in _create_table_requests(
            vending_catalog, start
        )
        assert any(
            req_path == f"{NAMESPACE}/tables/{race_name}" and status == 200
            for req_path, status, _ in _load_table_requests(vending_catalog, start)
        )
        assert [r.id for r in spark.sql(f"SELECT id FROM {race_tbl}").collect()] == [7]
        vending_catalog.clear_policy(race_name)

        # 2. Defense-in-depth: 409 AlreadyExistsException when the target table does not exist
        # must fail (never silently succeed) and leave no table.
        vending_catalog.set_policy(
            ghost_name,
            _TableVendPolicy(fail_stage_create_error=(409, "AlreadyExistsException", "spurious already exists")),
        )
        start = vending_catalog.mark()
        with pytest.raises(Exception, match=r"(?i)already exists"):
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {ghost_tbl} USING iceberg AS SELECT CAST(1 AS BIGINT) AS id"
            ).collect()
        assert (f"{NAMESPACE}/tables", ghost_name, True, 409, DELEGATION_VALUE) in _create_table_requests(
            vending_catalog, start
        )

        start = vending_catalog.mark()
        with pytest.raises(Exception, match=r"(?i)already exists"):
            spark.sql("SELECT CAST(1 AS BIGINT) AS id").write.format("iceberg").mode("ignore").saveAsTable(ghost_tbl)
        assert (f"{NAMESPACE}/tables", ghost_name, True, 409, DELEGATION_VALUE) in _create_table_requests(
            vending_catalog, start
        )
        vending_catalog.clear_policy(ghost_name)

        listed = {row.tableName for row in spark.sql(f"SHOW TABLES IN {NAMESPACE}").collect()}
        assert ghost_name not in listed, listed
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql(f"SELECT * FROM {ghost_tbl}").collect()

        # 3. Non-already-exists 409 LocationAlreadyTaken fails both plain and IF NOT EXISTS CTAS
        # (and mode="ignore") with LocationAlreadyTaken, never "Table already exists".
        vending_catalog.set_policy(
            loc_name,
            _TableVendPolicy(
                fail_stage_create_error=(
                    409,
                    "LocationAlreadyTaken",
                    "Location s3://icebergdata/taken is already taken",
                )
            ),
        )
        for op in (
            lambda: spark.sql(f"CREATE TABLE {loc_tbl} USING iceberg AS SELECT CAST(1 AS BIGINT) AS id").collect(),
            lambda: spark.sql(
                f"CREATE TABLE IF NOT EXISTS {loc_tbl} USING iceberg AS SELECT CAST(1 AS BIGINT) AS id"
            ).collect(),
            lambda: spark.sql("SELECT CAST(1 AS BIGINT) AS id")
            .write.format("iceberg")
            .mode("ignore")
            .saveAsTable(loc_tbl),
        ):
            with pytest.raises(Exception) as exc_info:  # noqa: PT011
                op()
            err = str(exc_info.value)
            lower = err.lower()
            assert "locationalreadytaken" in lower or "already taken" in lower, err
            assert "table already exists" not in lower, err
        vending_catalog.clear_policy(loc_name)

        listed = {row.tableName for row in spark.sql(f"SHOW TABLES IN {NAMESPACE}").collect()}
        assert loc_name not in listed, listed
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql(f"SELECT * FROM {loc_tbl}").collect()
    finally:
        for name in (race_name, ghost_name, loc_name):
            vending_catalog.clear_policy(name)
        for tbl in (race_tbl, ghost_tbl, loc_tbl):
            spark.sql(f"DROP TABLE IF EXISTS {tbl}").collect()


def test_namespace_and_table_409_error_classification_and_utf8_truncation(
    spark: SparkSession,
    vending_catalog: _VendingProxy,
) -> None:
    """Verify namespace IF NOT EXISTS 409->404 external error, plain-catalog 409 detail formatting
    (blank fields and >1024B multi-byte UTF-8 truncation), non-AlreadyExists 409 rejection on
    CREATE TABLE IF NOT EXISTS, and AlreadyExists error-type classification on CREATE TABLE and register_table."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}").collect()

    ns_conflict = _unique_name("dbconflict")
    blank_name = _unique_name("err_409_blank")
    utf8_name = _unique_name("err_409_utf8")
    unstruct_name = _unique_name("err_409_unstruct")
    commit_409_name = _unique_name("err_409_commit")
    accepted_types = (
        "AlreadyExistsException",
        " tablealreadyexistsexception ",
        "TableAlreadyExists",
        "TabularAlreadyExists",
    )
    ae_names = [_unique_name(f"err_409_ae_{idx}") for idx in range(len(accepted_types))]
    all_policy_names = [blank_name, utf8_name, unstruct_name, commit_409_name, *ae_names]

    try:
        # 1. CREATE NAMESPACE IF NOT EXISTS: 409 LocationAlreadyTaken on POST /v1/namespaces followed
        # by real 404 NoSuchNamespaceException on GET /v1/namespaces/<ns> fails with External 409 error
        # (never NotFound, never silent success).
        vending_catalog.set_namespace_create_fault(
            ns_conflict,
            (
                409,
                "application/json",
                json.dumps(
                    {
                        "error": {
                            "message": "Location already taken",
                            "type": "LocationAlreadyTaken",
                            "code": 409,
                        }
                    }
                ).encode("utf-8"),
            ),
        )
        ns_start = vending_catalog.mark()
        with pytest.raises(Exception) as exc_ns:  # noqa: PT011
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS sail.{ns_conflict}").collect()
        ns_msg = str(exc_ns.value)
        assert "Failed to create namespace" in ns_msg, ns_msg
        assert "409 Conflict" in ns_msg, ns_msg
        assert "not found" not in ns_msg.lower(), ns_msg
        ns_recs = vending_catalog.records_since(ns_start)
        assert any(r.method == "POST" and r.path == "/v1/namespaces" and r.status == 409 for r in ns_recs), ns_recs
        assert any(
            r.method == "GET" and r.path == f"/v1/namespaces/{ns_conflict}" and r.status == 404 for r in ns_recs
        ), ns_recs
        existing_namespaces = {row[0] for row in spark.sql("SHOW NAMESPACES IN sail").collect()}
        assert ns_conflict not in existing_namespaces, existing_namespaces
        vending_catalog.clear_namespace_create_fault(ns_conflict)

        # 2(b). Plain catalog 409 with blank type/message formats cleanly as `HTTP 409 Conflict`.
        vending_catalog.set_policy(
            blank_name,
            _TableVendPolicy(
                fail_create_table_raw=(
                    409,
                    "application/json",
                    json.dumps({"error": {"code": 409, "type": "   ", "message": "  "}}).encode("utf-8"),
                )
            ),
        )
        with pytest.raises(Exception) as exc_blank:  # noqa: PT011
            spark.sql(f"CREATE TABLE sail.{NAMESPACE}.{blank_name} (id BIGINT) USING iceberg").collect()
        blank_msg = str(exc_blank.value)
        assert "HTTP 409 Conflict" in blank_msg, blank_msg
        assert "HTTP 409 Conflict:" not in blank_msg, blank_msg
        assert "already exists" not in blank_msg.lower(), blank_msg

        # 2(c). Plain catalog 409 with >1024B multi-byte UTF-8 message ("é" * 3000) truncates cleanly
        # on a char boundary without panicking (bounded below 2000 chars/bytes for 1024B cap + prefix).
        long_utf8 = "é" * 3000
        vending_catalog.set_policy(
            utf8_name,
            _TableVendPolicy(
                fail_create_table_raw=(
                    409,
                    "application/json",
                    json.dumps({"error": {"code": 409, "type": "LocationAlreadyTaken", "message": long_utf8}}).encode(
                        "utf-8"
                    ),
                )
            ),
        )
        with pytest.raises(Exception) as exc_utf8:  # noqa: PT011
            spark.sql(f"CREATE TABLE sail.{NAMESPACE}.{utf8_name} (id BIGINT) USING iceberg").collect()
        utf8_msg = str(exc_utf8.value)
        assert "HTTP 409 Conflict: LocationAlreadyTaken: " in utf8_msg, utf8_msg
        assert "é" in utf8_msg, utf8_msg
        assert len(utf8_msg) < 2000, len(utf8_msg)
        assert len(utf8_msg.encode("utf-8")) < 2000, len(utf8_msg.encode("utf-8"))

        # 2(d). Unstructured 409 and 409 CommitFailedException on CREATE TABLE IF NOT EXISTS fail
        # rather than silently succeeding as AlreadyExists.
        vending_catalog.set_policy(
            unstruct_name,
            _TableVendPolicy(fail_create_table_raw=(409, "text/plain", b"raw unstructured conflict")),
        )
        vending_catalog.set_policy(
            commit_409_name,
            _TableVendPolicy(
                fail_create_table_raw=(
                    409,
                    "application/json",
                    json.dumps(
                        {"error": {"code": 409, "type": "CommitFailedException", "message": "commit conflict"}}
                    ).encode("utf-8"),
                )
            ),
        )
        for tbl_name in (unstruct_name, commit_409_name):
            with pytest.raises(Exception) as exc_409:  # noqa: PT011
                spark.sql(f"CREATE TABLE IF NOT EXISTS sail.{NAMESPACE}.{tbl_name} (id BIGINT) USING iceberg").collect()
            err_msg = str(exc_409.value)
            assert "409 Conflict" in err_msg, err_msg
            assert "already exists" not in err_msg.lower(), err_msg
        listed = {row.tableName for row in spark.sql(f"SHOW TABLES IN {NAMESPACE}").collect()}
        assert unstruct_name not in listed, listed
        assert commit_409_name not in listed, listed

        # 2(e). All accepted AlreadyExists conflict types classify as AlreadyExists on both
        # CREATE TABLE and CALL sail.system.register_table.
        for err_type, tbl_name in zip(accepted_types, ae_names, strict=True):
            payload = json.dumps({"error": {"code": 409, "type": err_type, "message": "table exists"}}).encode("utf-8")
            vending_catalog.set_policy(
                tbl_name,
                _TableVendPolicy(fail_create_table_raw=(409, "application/json", payload)),
            )
            with pytest.raises(Exception) as exc_create:  # noqa: PT011
                spark.sql(f"CREATE TABLE sail.{NAMESPACE}.{tbl_name} (id BIGINT) USING iceberg").collect()
            create_msg = str(exc_create.value).lower()
            assert "already exists" in create_msg, f"{err_type!r}: {exc_create.value}"
            assert "failed to create table" not in create_msg, f"{err_type!r}: {exc_create.value}"

            vending_catalog.set_register_fault(tbl_name, (409, "application/json", payload))
            with pytest.raises(Exception) as exc_reg:  # noqa: PT011
                spark.sql(
                    f"CALL sail.system.register_table("
                    f"table => 'sail.{NAMESPACE}.{tbl_name}', "
                    f"metadata_file => 's3://{_BUCKET}/demo/nonexistent/v0.json')"
                ).collect()
            reg_msg = str(exc_reg.value).lower()
            assert "already exists" in reg_msg, f"{err_type!r}: {exc_reg.value}"
            assert "failed to register iceberg table" not in reg_msg, f"{err_type!r}: {exc_reg.value}"
            vending_catalog.clear_register_fault(tbl_name)
    finally:
        vending_catalog.clear_namespace_create_fault(ns_conflict)
        for name in all_policy_names:
            vending_catalog.clear_policy(name)
            vending_catalog.clear_register_fault(name)


def test_vended_credentials_sub_partition_route_isolates_listing_cache(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
    sail_mode: SailMode,
) -> None:
    """Verify P1-12b & virtual sub-partition route discovery:
    - A live sub-partition vended route R never serves table_base_path's cached Subtree listing
      entry, and evicted routes never poison the global Ambient listing cache.
    - Unseeded single-level (`p=3`) and multi-level (`sub_multi/a=1/b=2` on sibling-only `a=0/b=0`
      `ep_base`) sub-partition routes are discovered via `spark.read.parquet(...)`.
    - Explicit-schema non-HMS SQL `CREATE TABLE ... USING PARQUET PARTITIONED BY (a, b) LOCATION ...`
      with completely empty `ep_base` discovers `a=1/b=2` from `ep_sub` and evicts cleanly after
      `DROP TABLE`.
    """
    uid = uuid.uuid4().hex[:8]
    ns = f"{NAMESPACE}_subpart_{uid}"
    virtual_bucket = f"subpart-cache-{uid}"
    base_backend_prefix = f"subpart_iso_{uid}/ep_base"
    sub_backend_prefix = f"subpart_iso_{uid}/ep_sub"
    table_base = f"s3://{virtual_bucket}/part_tbl"
    sub_prefix = f"{table_base}/p=2"
    sub_p3_prefix = f"{table_base}/p=3"
    multi_base = f"s3://{virtual_bucket}/sub_multi"
    sub_multi_prefix = f"{multi_base}/a=1/b=2"
    empty_base = f"s3://{virtual_bucket}/sub_empty_multi"
    sub_empty_prefix = f"{empty_base}/a=1/b=2"
    sub_tbl_name = _unique_name("sub_route")
    sub_tbl = f"{ns}.{sub_tbl_name}"
    sql_empty_tbl = f"mem.default.empty_multi_{uid}"

    with (
        namespaced_s3_proxy(
            seaweedfs_host_endpoint,
            _BUCKET,
            virtual_bucket,
            base_backend_prefix,
            _VALID_ACCESS_KEY,
            upstream_access_key=_VALID_ACCESS_KEY,
            upstream_secret_key=_VALID_SECRET_KEY,
            region=_REGION,
        ) as ep_base,
        namespaced_s3_proxy(
            seaweedfs_host_endpoint,
            _BUCKET,
            virtual_bucket,
            sub_backend_prefix,
            _VALID_ACCESS_KEY,
            upstream_access_key=_VALID_ACCESS_KEY,
            upstream_secret_key=_VALID_SECRET_KEY,
            region=_REGION,
        ) as ep_sub,
        _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as proxy,
        _vended_server(
            proxy.url,
            mode=sail_mode,
            invalid_env=False,
            catalogs_toml=(
                f'[{{name="sail", type="iceberg-rest", uri="{proxy.url}", '
                f'vended_credentials=true, access_delegation="{DELEGATION_VALUE}"}}, '
                '{name="mem", type="memory", initial_database=["default"]}]'
            ),
            extra_envs={
                "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                # Ambient AWS env points at ep_base with VALID credentials.
                "AWS_ACCESS_KEY_ID": _VALID_ACCESS_KEY,
                "AWS_SECRET_ACCESS_KEY": _VALID_SECRET_KEY,
                "AWS_ENDPOINT": ep_base,
                "AWS_REGION": _REGION,
                "AWS_ALLOW_HTTP": "true",
                "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
                # Enable ALL global caches explicitly.
                "SAIL_EXECUTION__FILE_LISTING_CACHE__TYPE": "global",
                "SAIL_EXECUTION__FILE_LISTING_CACHE__TTL": "300",
                "SAIL_PARQUET__FILE_STATISTICS_CACHE__TYPE": "global",
                "SAIL_PARQUET__FILE_STATISTICS_CACHE__TTL": "300",
                "SAIL_PARQUET__FILE_METADATA_CACHE__TYPE": "global",
                "SAIL_PARQUET__FILE_METADATA_CACHE__TTL": "300",
            },
        ) as server_remote,
        spark_session_factory(server_remote) as sessions,
    ):
        proxy.set_policy(
            sub_tbl_name,
            _TableVendPolicy(
                mode="storage_credentials",
                raw_storage_credentials=[
                    {"prefix": "{location}", "config": proxy.s3_credential_config(valid=True)},
                    {
                        "prefix": sub_prefix,
                        "config": proxy.s3_credential_config(valid=True, endpoint_override=ep_sub),
                    },
                    {
                        "prefix": sub_p3_prefix,
                        "config": proxy.s3_credential_config(valid=True, endpoint_override=ep_sub),
                    },
                    {
                        "prefix": sub_multi_prefix,
                        "config": proxy.s3_credential_config(valid=True, endpoint_override=ep_sub),
                    },
                    {
                        "prefix": sub_empty_prefix,
                        "config": proxy.s3_credential_config(valid=True, endpoint_override=ep_sub),
                    },
                ],
            ),
        )
        seeder_base = sessions.create()
        seeder_sub = sessions.create()
        try:
            # Seed ep_base with Hive partitions p=1 and p=2 (NO p=3!), sibling-only `sub_multi/a=0/b=0`
            # (NO `a=1`!), and leave `sub_empty_multi` completely empty on ep_base.
            seeder_base.sql("SELECT CAST(10 AS BIGINT) AS id, 'base_p1' AS src").write.mode("overwrite").parquet(
                f"{table_base}/p=1"
            )
            seeder_base.sql("SELECT CAST(20 AS BIGINT) AS id, 'base_p2' AS src").write.mode("overwrite").parquet(
                f"{table_base}/p=2"
            )
            seeder_base.sql("SELECT CAST(1 AS INT) AS v").write.mode("overwrite").parquet(f"{multi_base}/a=0/b=0")

            # Copy ep_base's p=2 parquet object byte-for-byte into ep_sub so schema inference on
            # table_base never hits 404/size mismatch, then append a second file ONLY on ep_sub.
            s3 = _s3_client(seaweedfs_host_endpoint)
            base_p2_prefix = f"{base_backend_prefix}/part_tbl/p=2/"
            listed_base_p2 = s3.list_objects_v2(Bucket=_BUCKET, Prefix=base_p2_prefix).get("Contents", [])
            base_parquet_keys = [obj["Key"] for obj in listed_base_p2 if obj["Key"].endswith(".parquet")]
            assert len(base_parquet_keys) == 1, base_parquet_keys
            rel_name = base_parquet_keys[0].removeprefix(base_p2_prefix)
            s3.copy_object(
                Bucket=_BUCKET,
                CopySource={"Bucket": _BUCKET, "Key": base_parquet_keys[0]},
                Key=f"{sub_backend_prefix}/part_tbl/p=2/{rel_name}",
            )

            seeder_sub.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}").collect()
            seeder_sub.sql(f"CREATE TABLE {sub_tbl} (id BIGINT) USING iceberg").collect()
            seeder_sub.sql(f"SELECT id FROM {sub_tbl}").collect()
            seeder_sub.sql("SELECT CAST(201 AS BIGINT) AS id, 'sub_p2_only' AS src").write.mode("append").parquet(
                sub_prefix
            )
            seeder_sub.sql("SELECT CAST(301 AS BIGINT) AS id, 'sub_p3_only' AS src").write.mode("overwrite").parquet(
                sub_p3_prefix
            )
            seeder_sub.sql("SELECT CAST(42 AS INT) AS v").write.mode("overwrite").parquet(sub_multi_prefix)
            seeder_sub.sql("SELECT CAST(77 AS INT) AS v").write.mode("overwrite").parquet(sub_empty_prefix)

            sub_p2_prefix = f"{sub_backend_prefix}/part_tbl/p=2/"
            listed_sub_p2 = s3.list_objects_v2(Bucket=_BUCKET, Prefix=sub_p2_prefix).get("Contents", [])
            sub_parquet_keys = [obj["Key"] for obj in listed_sub_p2 if obj["Key"].endswith(".parquet")]
            assert len(sub_parquet_keys) == 2, sub_parquet_keys
            for unseeded_rel in ("part_tbl/p=3/", "sub_multi/a=1/", "sub_empty_multi/"):
                assert (
                    s3.list_objects_v2(
                        Bucket=_BUCKET,
                        Prefix=f"{base_backend_prefix}/{unseeded_rel}",
                    ).get("Contents", [])
                    == []
                ), unseeded_rel

            # 1. Warm the global Ambient listing cache on an unrouted session first.
            ambient_before = sessions.create()
            rows_ambient_before = [
                (r.id, r.src, r.p)
                for r in ambient_before.read.parquet(table_base).filter("p = '2'").orderBy("id").collect()
            ]
            assert rows_ambient_before == [(20, "base_p2", "2")], rows_ambient_before
            assert ambient_before.read.parquet(table_base).filter("p = '3'").collect() == []
            assert (
                ambient_before.read.schema("v INT, a INT, b INT")
                .parquet(multi_base)
                .filter("a = 1 AND b = 2")
                .collect()
                == []
            )

            # 2. On `sess` with live sub-partition vended routes (`ep_sub`):
            #    (a) `filter("p < '2'")` lists `table_base` and populates `ListFilesCache` under
            #        `Subtree` with ep_base's files (`p=1` + single `p=2` file).
            #    (b) `filter("p = '2'")` skips `table_base`'s cached `Subtree` entry and lists
            #        `ep_sub` directly, returning BOTH files from `ep_sub`.
            #    (c) Unseeded virtual single-level `p = 3` and multi-level `sub_multi/a=1/b=2`
            #        (where `ep_base` only has `a=0/b=0`) are discovered via `spark.read.parquet`.
            #    (d) Explicit-schema non-HMS SQL `CREATE TABLE ... USING PARQUET PARTITIONED BY (a, b)`
            #        with completely empty `ep_base` discovers `a=1/b=2` from `ep_sub`.
            sess = sessions.create()
            sess.sql(f"SELECT id FROM {sub_tbl}").collect()
            rows_p1 = [
                (r.id, r.src, r.p) for r in sess.read.parquet(table_base).filter("p < '2'").orderBy("id").collect()
            ]
            assert rows_p1 == [(10, "base_p1", "1")], rows_p1

            rows_p2_vended = [
                (r.id, r.src, r.p) for r in sess.read.parquet(table_base).filter("p = '2'").orderBy("id").collect()
            ]
            assert rows_p2_vended == [(20, "base_p2", "2"), (201, "sub_p2_only", "2")], rows_p2_vended

            rows_p3_str = [
                (r.id, r.src, r.p) for r in sess.read.parquet(table_base).filter("p = '3'").orderBy("id").collect()
            ]
            assert rows_p3_str == [(301, "sub_p3_only", "3")], rows_p3_str
            rows_p3_int = [
                (r.id, r.src, r.p)
                for r in sess.read.schema("id BIGINT, src STRING, p INT")
                .parquet(table_base)
                .filter("p = 3")
                .orderBy("id")
                .collect()
            ]
            assert rows_p3_int == [(301, "sub_p3_only", 3)], rows_p3_int

            rows_multi_str = [
                (r.v, r.a, r.b) for r in sess.read.parquet(multi_base).filter("a = '1' AND b = '2'").collect()
            ]
            assert rows_multi_str == [(42, "1", "2")], rows_multi_str
            rows_multi_int = [
                (r.v, r.a, r.b)
                for r in sess.read.schema("v INT, a INT, b INT").parquet(multi_base).filter("a = 1 AND b = 2").collect()
            ]
            assert rows_multi_int == [(42, 1, 2)], rows_multi_int
            rows_multi_sibling = [
                (r.v, r.a, r.b)
                for r in sess.read.schema("v INT, a INT, b INT").parquet(multi_base).filter("a = 0 AND b = 0").collect()
            ]
            assert rows_multi_sibling == [(1, 0, 0)], rows_multi_sibling

            sess.sql(
                f"CREATE TABLE {sql_empty_tbl} (v INT, a INT, b INT) USING PARQUET "
                f"PARTITIONED BY (a, b) LOCATION '{empty_base}'"
            )
            rows_empty_sql = [
                (r.v, r.a, r.b)
                for r in sess.sql(f"SELECT v, a, b FROM {sql_empty_tbl} WHERE a = 1 AND b = 2").collect()
            ]
            assert rows_empty_sql == [(77, 1, 2)], rows_empty_sql
            assert sess.sql(f"SELECT v, a, b FROM {sql_empty_tbl} WHERE a = 1 AND b = 99").collect() == []

            # 3. Evicting R via DROP TABLE returns `sess` to Ambient (ep_base), and neither `sess`
            #    nor a fresh Ambient session sees R's listing or virtual sub-partitions.
            sess.sql(f"DROP TABLE {sub_tbl}").collect()
            rows_p2_after_evict = [
                (r.id, r.src, r.p) for r in sess.read.parquet(table_base).filter("p = '2'").orderBy("id").collect()
            ]
            assert rows_p2_after_evict == [(20, "base_p2", "2")], rows_p2_after_evict
            assert sess.read.parquet(table_base).filter("p = '3'").collect() == []
            assert sess.read.schema("v INT, a INT, b INT").parquet(multi_base).filter("a = 1 AND b = 2").collect() == []
            assert sess.sql(f"SELECT v, a, b FROM {sql_empty_tbl} WHERE a = 1 AND b = 2").collect() == []

            ambient_after = sessions.create()
            rows_ambient_after = [
                (r.id, r.src, r.p)
                for r in ambient_after.read.parquet(table_base).filter("p = '2'").orderBy("id").collect()
            ]
            assert rows_ambient_after == [(20, "base_p2", "2")], rows_ambient_after
            assert ambient_after.read.parquet(table_base).filter("p = '3'").collect() == []
            assert (
                ambient_after.read.schema("v INT, a INT, b INT").parquet(multi_base).filter("a = 1 AND b = 2").collect()
                == []
            )
        finally:
            proxy.clear_policy(sub_tbl_name)
            with suppress(Exception):
                sess.sql(f"DROP TABLE IF EXISTS {sql_empty_tbl}")
            seeder_sub.sql(f"DROP TABLE IF EXISTS {sub_tbl}").collect()


def test_vended_credentials_disabled_by_default_ignores_unsolicited_credentials(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
    sail_mode: SailMode,
) -> None:
    """Verify default `vended_credentials=false` ignores unsolicited credentials and `/v1/config` delegation."""
    ns = f"{NAMESPACE}_disabled_default"
    table_name = _unique_name("default_off")
    ctas_name = _unique_name("default_off_ctas")
    table = f"{ns}.{table_name}"
    ctas = f"{ns}.{ctas_name}"
    load_path = f"{ns}/tables/{table_name}"

    ambient_envs = _ambient_s3_envs(seaweedfs_host_endpoint)
    advertised_delegation_defaults = {
        "access-delegation": DELEGATION_VALUE,
        "header.X-Iceberg-Access-Delegation": DELEGATION_VALUE,
    }
    advertised_delegation_overrides = {
        "header.X-ICEBERG-ACCESS-DELEGATION": DELEGATION_VALUE,
    }

    try:
        # 1. Default `vended_credentials` omitted (`false`) with valid ambient SeaweedFS creds,
        # `/v1/config` advertising delegation defaults and overrides, and proxy unconditionally
        # returning both poisoned legacy `LoadTableResult.config` credentials and poisoned
        # `storage-credentials` (invalid key + unreachable endpoint) on loadTable and createTable:
        # full DDL/DML lifecycle succeeds via ambient credentials with zero
        # `X-Iceberg-Access-Delegation` headers and zero `/credentials` calls.
        poisoned_legacy_config = {
            "s3.access-key-id": "LEGACY-AK",
            "s3.secret-access-key": "LEGACY-SK",
            "s3.endpoint": "not-a-valid-url",
        }
        with (
            _vending_proxy(
                iceberg_rest_endpoint,
                "http://127.0.0.1:1",
                always_vend=True,
                default_root_valid=False,
                config_defaults=advertised_delegation_defaults,
                config_overrides=advertised_delegation_overrides,
            ) as proxy,
            _vended_server(
                proxy.url,
                mode=sail_mode,
                invalid_env=False,
                vended_credentials=False,
                access_delegation=None,
                extra_envs=ambient_envs,
            ) as server_remote,
            spark_session_factory(server_remote) as sessions,
        ):
            proxy.set_policy(
                table_name,
                _TableVendPolicy(root_valid=False, extra_table_config=poisoned_legacy_config),
            )
            proxy.set_policy(
                ctas_name,
                _TableVendPolicy(root_valid=False, extra_table_config=poisoned_legacy_config),
            )
            session = sessions.create()
            start = proxy.mark()
            session.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}").collect()
            session.sql(f"CREATE TABLE {table} (id BIGINT, v STRING) USING iceberg").collect()
            session.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')").collect()
            assert [(r.id, r.v) for r in session.sql(f"SELECT id, v FROM {table} ORDER BY id").collect()] == [
                (1, "a"),
                (2, "b"),
            ]
            session.sql(f"CREATE TABLE {ctas} USING iceberg AS SELECT id, v FROM {table}").collect()
            assert [(r.id, r.v) for r in session.sql(f"SELECT id, v FROM {ctas} ORDER BY id").collect()] == [
                (1, "a"),
                (2, "b"),
            ]
            session.sql(f"REPLACE TABLE {table} USING iceberg AS SELECT CAST(3 AS BIGINT) AS id, 'c' AS v").collect()
            assert [(r.id, r.v) for r in session.sql(f"SELECT id, v FROM {table}").collect()] == [(3, "c")]
            session.sql(f"DROP TABLE {ctas}").collect()

            loads = _load_table_requests(proxy, start)
            creates = _create_table_requests(proxy, start)
            assert loads
            assert creates
            assert all(hdr is None for _, _, hdr in loads), loads
            assert all(hdr is None for _, _, _, _, hdr in creates), creates
            assert _load_credentials_requests(proxy, start) == []
            assert any(r.vended for r in proxy.records_since(start))

        # 2. Negative control: default `vended_credentials` omitted (`false`) with poisoned ambient
        # creds (`invalid_env=True`) while proxy unconditionally returns VALID `storage-credentials`
        # -> SELECT must fail because unsolicited credentials are never installed when disabled.
        with (
            _vending_proxy(
                iceberg_rest_endpoint,
                seaweedfs_host_endpoint,
                always_vend=True,
                default_root_valid=True,
                config_defaults=advertised_delegation_defaults,
                config_overrides=advertised_delegation_overrides,
            ) as proxy,
            _vended_server(
                proxy.url,
                mode=sail_mode,
                invalid_env=True,
                vended_credentials=False,
                access_delegation=None,
            ) as server_remote,
            spark_session_factory(server_remote) as sessions,
        ):
            session = sessions.create()
            start = proxy.mark()
            with pytest.raises(Exception):  # noqa: B017, PT011
                session.sql(f"SELECT id, v FROM {table}").collect()
            loads = _load_table_requests(proxy, start)
            assert loads
            assert all(hdr is None for _, _, hdr in loads), loads
            assert _load_credentials_requests(proxy, start) == []
            assert any(r.vended for r in proxy.records_since(start))

        # 3. Positive default-header check: `vended_credentials=true` with `access_delegation=None`
        # and NO `/v1/config` delegation defaults + `invalid_env=True` -> Sail sends
        # `X-Iceberg-Access-Delegation: vended-credentials` automatically and SELECT succeeds.
        with (
            _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as proxy,
            _vended_server(
                proxy.url,
                mode=sail_mode,
                invalid_env=True,
                vended_credentials=True,
                access_delegation=None,
            ) as server_remote,
            spark_session_factory(server_remote) as sessions,
        ):
            session = sessions.create()
            start = proxy.mark()
            assert [(r.id, r.v) for r in session.sql(f"SELECT id, v FROM {table}").collect()] == [(3, "c")]
            assert _load_table_requests(proxy, start) == [(load_path, 200, DELEGATION_VALUE)]
    finally:
        with (
            _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as cleanup_proxy,
            _vended_server(cleanup_proxy.url, mode="local", invalid_env=True) as cleanup_remote,
            spark_session_factory(cleanup_remote) as sessions,
        ):
            cleanup = sessions.create()
            cleanup.sql(f"DROP TABLE IF EXISTS {ctas}").collect()
            cleanup.sql(f"DROP TABLE IF EXISTS {table}").collect()


def test_default_disabled_iceberg_ctas_skips_stage_create(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
    sail_mode: SailMode,
) -> None:
    """Verify default `vended_credentials=false` non-replace Iceberg CTAS never stages creation."""
    ns = f"{NAMESPACE}_disabled_ctas"
    src_name = _unique_name("ctas_src")
    explain_name = _unique_name("ctas_explain")
    ctas_name = _unique_name("ctas_dst")
    src = f"{ns}.{src_name}"
    explain_tbl = f"{ns}.{explain_name}"
    ctas = f"{ns}.{ctas_name}"

    ambient_envs = _ambient_s3_envs(seaweedfs_host_endpoint)
    reject_stage_create = (400, "BadRequestException", "stage-create is not supported")

    try:
        with (
            _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as proxy,
            _vended_server(
                proxy.url,
                mode=sail_mode,
                invalid_env=False,
                vended_credentials=False,
                access_delegation=None,
                extra_envs=ambient_envs,
            ) as server_remote,
            spark_session_factory(server_remote) as sessions,
        ):
            proxy.set_policy(explain_name, _TableVendPolicy(fail_stage_create_error=reject_stage_create))
            proxy.set_policy(ctas_name, _TableVendPolicy(fail_stage_create_error=reject_stage_create))

            session = sessions.create()
            session.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}").collect()
            session.sql(f"CREATE TABLE {src} (id BIGINT, v STRING) USING iceberg").collect()
            session.sql(f"INSERT INTO {src} VALUES (1, 'a'), (2, 'b')").collect()

            # (a) EXPLAIN CTAS must issue zero POST /tables (zero stage-create) requests.
            explain_start = proxy.mark()
            plan_rows = session.sql(
                f"EXPLAIN CREATE TABLE {explain_tbl} USING iceberg AS SELECT id, v FROM {src}"
            ).collect()
            assert plan_rows
            assert _create_table_requests(proxy, explain_start) == []
            session.sql(f"CREATE TABLE IF NOT EXISTS {explain_tbl} USING iceberg AS SELECT id FROM {src}").collect()
            assert sorted(row.id for row in session.table(explain_tbl).collect()) == [1, 2]

            # (b) Non-replace CTAS must succeed without stage-create: true even when the server
            # rejects any stage-create: true POST /tables with HTTP 400.
            ctas_start = proxy.mark()
            session.sql(f"CREATE TABLE {ctas} USING iceberg AS SELECT id, v FROM {src}").collect()
            assert [(r.id, r.v) for r in session.sql(f"SELECT id, v FROM {ctas} ORDER BY id").collect()] == [
                (1, "a"),
                (2, "b"),
            ]
            creates = _create_table_requests(proxy, ctas_start)
            assert creates
            assert all(not staged for _, _, staged, _, _ in creates), creates
            assert any(name == ctas_name and not staged and status == 200 for _, name, staged, status, _ in creates), (
                creates
            )
    finally:
        with (
            _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as cleanup_proxy,
            _vended_server(
                cleanup_proxy.url,
                mode="local",
                invalid_env=False,
                vended_credentials=False,
                access_delegation=None,
                extra_envs=ambient_envs,
            ) as cleanup_remote,
            spark_session_factory(cleanup_remote) as sessions,
        ):
            cleanup = sessions.create()
            cleanup.sql(f"DROP TABLE IF EXISTS {explain_tbl}").collect()
            cleanup.sql(f"DROP TABLE IF EXISTS {ctas}").collect()
            cleanup.sql(f"DROP TABLE IF EXISTS {src}").collect()


def test_vended_s3_endpoint_isolation_and_ambient_fallback(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
    sail_mode: SailMode,
) -> None:
    """Verify vended S3 endpoint/env-isolation contract with and without catalog s3.endpoint."""
    ns = f"{NAMESPACE}_env_isolation"
    table_name = _unique_name("no_ep_vended")
    table = f"{ns}.{table_name}"

    trap_lock = threading.Lock()
    trap_requests: list[tuple[str, str, str, str]] = []

    class TrapHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args: object) -> None:
            pass

        def _capture(self) -> None:
            _ = read_request_body(self)
            with trap_lock:
                trap_requests.append(
                    (
                        self.command,
                        self.path,
                        self.headers.get("Authorization", ""),
                        self.headers.get("X-Amz-Security-Token", ""),
                    )
                )
            body = b"<Error><Code>AccessDenied</Code><Message>trap</Message></Error>"
            self.send_response(403)
            self.send_header("Content-Type", "application/xml")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        do_GET = _capture  # noqa: N815
        do_HEAD = _capture  # noqa: N815
        do_PUT = _capture  # noqa: N815
        do_POST = _capture  # noqa: N815
        do_DELETE = _capture  # noqa: N815

    try:
        with (
            _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as setup_proxy,
            _vended_server(setup_proxy.url, mode="local", invalid_env=True) as setup_remote,
            spark_session_factory(setup_remote) as setup_sessions,
        ):
            setup = setup_sessions.create()
            setup.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}").collect()
            setup.sql(f"CREATE TABLE {table} (id BIGINT, v STRING) USING iceberg").collect()
            setup.sql(f"INSERT INTO {table} VALUES (1, 'isolated')").collect()

        # (a) When the catalog supplies an explicit `s3.endpoint`, poisoned ambient endpoint,
        # virtual-hosted-style, and credential env vars are all ignored (`trap_hits == 0`).
        with (
            serve_local_http(TrapHandler) as trap_endpoint,
            _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as proxy,
            _vended_server(
                proxy.url,
                mode=sail_mode,
                invalid_env=False,
                extra_envs={
                    "AWS_ENDPOINT_URL_S3": trap_endpoint,
                    "AWS_ENDPOINT_URL": trap_endpoint,
                    "AWS_ENDPOINT": trap_endpoint,
                    "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "true",
                    "AWS_ALLOW_HTTP": "true",
                    "AWS_ACCESS_KEY_ID": _INVALID_ACCESS_KEY,
                    "AWS_SECRET_ACCESS_KEY": _INVALID_SECRET_KEY,
                    "AWS_SESSION_TOKEN": "poison-session-token",
                },
            ) as server_remote,
            spark_session_factory(server_remote) as sessions,
        ):
            proxy.set_policy(table_name, _TableVendPolicy(mode="storage_credentials"))
            session = sessions.create()
            assert [(r.id, r.v) for r in session.sql(f"SELECT id, v FROM {table}").collect()] == [(1, "isolated")]
            with trap_lock:
                assert trap_requests == [], trap_requests

        # (b) When the catalog omits `s3.endpoint` (e.g. catalogs whose credential schema has no
        # endpoint field) while ambient `AWS_ENDPOINT` points to S3-compatible storage with poisoned
        # ambient credentials, Sail routes to `AWS_ENDPOINT` using ONLY the vended credentials.
        with (
            s3_passthrough_proxy(seaweedfs_host_endpoint) as s3_proxy,
            _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as proxy,
            _vended_server(
                proxy.url,
                mode=sail_mode,
                invalid_env=False,
                extra_envs={
                    "AWS_ENDPOINT": s3_proxy.endpoint,
                    "AWS_REGION": _REGION,
                    "AWS_ALLOW_HTTP": "true",
                    "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
                    "AWS_ACCESS_KEY_ID": _INVALID_ACCESS_KEY,
                    "AWS_SECRET_ACCESS_KEY": _INVALID_SECRET_KEY,
                    "AWS_SESSION_TOKEN": "poison-session-token",
                },
            ) as server_remote,
            spark_session_factory(server_remote) as sessions,
        ):
            proxy.set_policy(
                table_name,
                _TableVendPolicy(
                    mode="storage_credentials",
                    raw_storage_credentials=[
                        {
                            "prefix": "{location}",
                            "config": {
                                "s3.access-key-id": _VALID_ACCESS_KEY,
                                "s3.secret-access-key": _VALID_SECRET_KEY,
                                "client.region": _REGION,
                            },
                        }
                    ],
                ),
            )
            session = sessions.create()
            s3_proxy.clear()
            assert [(r.id, r.v) for r in session.sql(f"SELECT id, v FROM {table}").collect()] == [(1, "isolated")]
            assert any("/data/" in key for _, _, key, status in s3_proxy.records() if status in {200, 206}), (
                s3_proxy.records()
            )

        # (c) When the catalog omits `s3.endpoint` and explicitly sets `s3.path-style-access = "true"`
        # while ambient `AWS_ENDPOINT_URL` is paired with `AWS_VIRTUAL_HOSTED_STYLE_REQUEST=true`,
        # explicit catalog path-style precedence must win over ambient virtual-hosted-style.
        with (
            s3_passthrough_proxy(seaweedfs_host_endpoint) as s3_proxy,
            _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as proxy,
            _vended_server(
                proxy.url,
                mode=sail_mode,
                invalid_env=False,
                extra_envs={
                    "AWS_ENDPOINT_URL": s3_proxy.endpoint,
                    "AWS_REGION": _REGION,
                    "AWS_ALLOW_HTTP": "true",
                    "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "true",
                    "AWS_ACCESS_KEY_ID": _INVALID_ACCESS_KEY,
                    "AWS_SECRET_ACCESS_KEY": _INVALID_SECRET_KEY,
                    "AWS_SESSION_TOKEN": "poison-session-token",
                },
            ) as server_remote,
            spark_session_factory(server_remote) as sessions,
        ):
            proxy.set_policy(
                table_name,
                _TableVendPolicy(
                    mode="storage_credentials",
                    raw_storage_credentials=[
                        {
                            "prefix": "{location}",
                            "config": {
                                "s3.access-key-id": _VALID_ACCESS_KEY,
                                "s3.secret-access-key": _VALID_SECRET_KEY,
                                "s3.path-style-access": "true",
                                "client.region": _REGION,
                            },
                        }
                    ],
                ),
            )
            session = sessions.create()
            s3_proxy.clear()
            assert [(r.id, r.v) for r in session.sql(f"SELECT id, v FROM {table}").collect()] == [(1, "isolated")]
            assert any("/data/" in key for _, _, key, status in s3_proxy.records() if status in {200, 206}), (
                s3_proxy.records()
            )
    finally:
        with (
            _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as cleanup_proxy,
            _vended_server(cleanup_proxy.url, mode="local", invalid_env=True) as cleanup_remote,
            spark_session_factory(cleanup_remote) as sessions,
        ):
            sessions.create().sql(f"DROP TABLE IF EXISTS {table}").collect()


def test_describe_and_alter_do_not_poison_table_s3_defaults_on_refresh(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
    sail_mode: SailMode,
) -> None:
    """Verify non-delegated DESCRIBE TABLE and ALTER TABLE do not overwrite cached table S3 defaults."""
    ns = f"{NAMESPACE}_s3_defaults"
    desc_name = _unique_name("defaults_desc")
    alt_name = _unique_name("defaults_alt")
    desc_table = f"{ns}.{desc_name}"
    alt_table = f"{ns}.{alt_name}"
    desc_load_path = f"{ns}/tables/{desc_name}"
    alt_load_path = f"{ns}/tables/{alt_name}"
    desc_creds_path = f"{desc_load_path}/credentials"
    alt_creds_path = f"{alt_load_path}/credentials"

    try:
        with (
            _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint, endpoints_mode="advertised") as proxy,
            _vended_server(proxy.url, mode=sail_mode, invalid_env=True) as server_remote,
            spark_session_factory(server_remote) as sessions,
        ):
            setup = sessions.create()
            setup.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}").collect()
            setup.sql(f"CREATE TABLE {desc_table} (id BIGINT, v STRING) USING iceberg").collect()
            setup.sql(f"INSERT INTO {desc_table} VALUES (1, 'desc')").collect()
            setup.sql(f"CREATE TABLE {alt_table} (id BIGINT, v STRING) USING iceberg").collect()
            setup.sql(f"INSERT INTO {alt_table} VALUES (2, 'alt')").collect()

            desc_loc = proxy.resolve_location(ns, desc_name)
            alt_loc = proxy.resolve_location(ns, alt_name)
            assert desc_loc is not None
            assert alt_loc is not None

            for name in (desc_name, alt_name):
                proxy.set_policy(
                    name,
                    _TableVendPolicy(
                        mode="storage_credentials",
                        endpoint_in_table_config_only=True,
                        short_expiry_ms=_SHORT_EXPIRY_MS,
                        refresh_omit_endpoint=True,
                    ),
                )

            reader = sessions.create()
            # 1. Delegated loads cache Known(S3Endpoint) from LoadTableResult.config with short TTL.
            assert [(r.id, r.v) for r in reader.sql(f"SELECT id, v FROM {desc_table}").collect()] == [(1, "desc")]
            assert [(r.id, r.v) for r in reader.sql(f"SELECT id, v FROM {alt_table}").collect()] == [(2, "alt")]

            # 2. Run non-delegated DESCRIBE TABLE and ALTER TABLE SET TBLPROPERTIES; the proxy strips
            # `s3.endpoint` on non-delegated GET /tables/{table} responses.
            ddl_start = proxy.mark()
            assert reader.sql(f"DESCRIBE TABLE {desc_table}").collect()
            reader.sql(f"ALTER TABLE {alt_table} SET TBLPROPERTIES ('rt1.fix2' = 'kept')").collect()
            ddl_loads = _load_table_requests(proxy, ddl_start)
            assert any(path == desc_load_path and hdr is None for path, _, hdr in ddl_loads), ddl_loads
            assert any(path == alt_load_path and hdr is None for path, _, hdr in ddl_loads), ddl_loads

            # 3. Wait past credential expiry so the next storage read refreshes via /credentials
            # (which omits s3.endpoint and relies on preserved TableS3DefaultsCache).
            deadlines = [proxy.stamped_expiry_ms(desc_name), proxy.stamped_expiry_ms(alt_name)]
            assert all(d is not None for d in deadlines), deadlines
            _wait_past_ms(max(d for d in deadlines if d is not None))

            refresh_start = proxy.mark()
            desc_rows = [(r.id, r.v) for r in reader.read.parquet(f"{desc_loc.rstrip('/')}/data").collect()]
            alt_rows = [(r.id, r.v) for r in reader.read.parquet(f"{alt_loc.rstrip('/')}/data").collect()]
            assert desc_rows == [(1, "desc")]
            assert alt_rows == [(2, "alt")]
            assert _load_credentials_requests(proxy, refresh_start) == [
                (desc_creds_path, 200),
                (alt_creds_path, 200),
            ]
            assert _load_table_requests(proxy, refresh_start) == []
    finally:
        with (
            _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as cleanup_proxy,
            _vended_server(cleanup_proxy.url, mode="local", invalid_env=True) as cleanup_remote,
            spark_session_factory(cleanup_remote) as sessions,
        ):
            cleanup = sessions.create()
            cleanup.sql(f"DROP TABLE IF EXISTS {desc_table}").collect()
            cleanup.sql(f"DROP TABLE IF EXISTS {alt_table}").collect()


def test_remote_signing_subprefix_shadows_vended_ancestor_route(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
    sail_mode: SailMode,
) -> None:
    """Verify sub-prefix s3.remote-signing-enabled=true shadows broader vended ancestor routes."""
    ns = f"{NAMESPACE}_rs_shadow"
    tbl2_name = _unique_name("rs_two_level")
    tbl3_name = _unique_name("rs_three_level")
    tbl2 = f"{ns}.{tbl2_name}"
    tbl3 = f"{ns}.{tbl3_name}"
    tbl3_rel = f"rs_shadow_{uuid.uuid4().hex[:8]}/{tbl3_name}"
    tbl3_location = f"s3://{_BUCKET}/{tbl3_rel}"
    tbl3_sub_data_path = f"{tbl3_location}/data/sub"

    s3_client = boto3.client(
        "s3",
        endpoint_url=seaweedfs_host_endpoint,
        aws_access_key_id=_VALID_ACCESS_KEY,
        aws_secret_access_key=_VALID_SECRET_KEY,
        region_name=_REGION,
        config=Config(signature_version="s3v4"),
    )

    try:
        with (
            _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as setup_proxy,
            _vended_server(setup_proxy.url, mode="local", invalid_env=True) as setup_remote,
            spark_session_factory(setup_remote) as setup_sessions,
        ):
            setup = setup_sessions.create()
            setup.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}").collect()
            setup.sql(f"CREATE TABLE {tbl2} (id BIGINT, v STRING) USING iceberg").collect()
            setup.sql(f"INSERT INTO {tbl2} VALUES (1, 'rs_a'), (2, 'rs_b')").collect()
            setup.sql(
                f"CREATE TABLE {tbl3} (id BIGINT, v STRING) USING iceberg "
                f"LOCATION '{tbl3_location}' "
                f"TBLPROPERTIES ('write.data.path' = '{tbl3_sub_data_path}')"
            ).collect()
            setup.sql(f"INSERT INTO {tbl3} VALUES (10, 'deep_vended')").collect()

        # Copy one committed Parquet file directly under `{tbl3_location}/data/direct.parquet`
        # so we can probe the middle `RemoteSigning` prefix between `tbl3` and `tbl3/data/sub`.
        sub_objs = s3_client.list_objects_v2(Bucket=_BUCKET, Prefix=f"{tbl3_rel}/data/sub/").get("Contents", [])
        parquet_keys = [obj["Key"] for obj in sub_objs if obj["Key"].endswith(".parquet")]
        assert parquet_keys, sub_objs
        direct_key = f"{tbl3_rel}/data/direct.parquet"
        s3_client.copy_object(
            Bucket=_BUCKET,
            CopySource={"Bucket": _BUCKET, "Key": parquet_keys[0]},
            Key=direct_key,
        )

        with (
            s3_passthrough_proxy(seaweedfs_host_endpoint) as vended_s3,
            s3_passthrough_proxy(seaweedfs_host_endpoint) as ambient_s3,
            s3_passthrough_proxy(seaweedfs_host_endpoint) as sub_s3,
            _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as proxy,
        ):
            two_level_creds = [
                {
                    "prefix": "{location}",
                    "config": proxy.s3_credential_config(valid=True, endpoint_override=vended_s3.endpoint),
                },
                {
                    "prefix": "{location}/data",
                    "config": {"s3.remote-signing-enabled": "true"},
                },
            ]
            three_level_creds = [
                {
                    "prefix": "{location}",
                    "config": proxy.s3_credential_config(valid=True, endpoint_override=vended_s3.endpoint),
                },
                {
                    "prefix": "{location}/data",
                    "config": {"s3.remote-signing-enabled": "true"},
                },
                {
                    "prefix": "{location}/data/sub",
                    "config": proxy.s3_credential_config(valid=True, endpoint_override=sub_s3.endpoint),
                },
            ]
            proxy.set_policy(
                tbl2_name, _TableVendPolicy(mode="storage_credentials", raw_storage_credentials=two_level_creds)
            )
            proxy.set_policy(
                tbl3_name, _TableVendPolicy(mode="storage_credentials", raw_storage_credentials=three_level_creds)
            )

            # 1. Zero ambient AWS creds: 2-level SELECT must fail and must NEVER send `/data/`
            # requests through the broader table-root vended store.
            with (
                _vended_server(proxy.url, mode=sail_mode, invalid_env=False) as zero_env_remote,
                spark_session_factory(zero_env_remote) as sessions,
            ):
                session = sessions.create()
                vended_s3.clear()
                with pytest.raises(Exception):  # noqa: B017, PT011
                    session.sql(f"SELECT id, v FROM {tbl2} ORDER BY id").collect()
                vended_keys = [key for _, _, key, _ in vended_s3.records()]
                assert any("/metadata/" in key for key in vended_keys), vended_keys
                assert not any("/data/" in key for key in vended_keys), vended_keys

                # 2. Zero ambient AWS creds: 3-level (`Vended` -> `RemoteSigning` -> `Vended`)
                # reads `metadata/` via `vended_s3` and `data/sub/` via `sub_s3`, while direct
                # reads under the middle `data/` shadow prefix still fail closed.
                vended_s3.clear()
                sub_s3.clear()
                assert [(r.id, r.v) for r in session.sql(f"SELECT id, v FROM {tbl3}").collect()] == [
                    (10, "deep_vended")
                ]
                vended_keys = [key for _, _, key, _ in vended_s3.records()]
                sub_keys = [key for _, _, key, _ in sub_s3.records()]
                assert any("/metadata/" in key for key in vended_keys), vended_keys
                assert not any("/data/" in key for key in vended_keys), vended_keys
                assert any("/data/sub/" in key for key in sub_keys), sub_keys

                vended_s3.clear()
                with pytest.raises(Exception):  # noqa: B017, PT011
                    session.read.parquet(f"{tbl3_location}/data/direct.parquet").collect()
                assert not any("/data/" in key for _, _, key, _ in vended_s3.records()), vended_s3.records()

            # 3. With valid ambient AWS creds configured: 2-level SELECT succeeds by routing
            # `metadata/` to `vended_s3` and `data/` to `ambient_s3`.
            with (
                _vended_server(
                    proxy.url,
                    mode=sail_mode,
                    invalid_env=False,
                    extra_envs=_ambient_s3_envs(ambient_s3.endpoint, valid=True),
                ) as ambient_remote,
                spark_session_factory(ambient_remote) as sessions,
            ):
                session = sessions.create()
                vended_s3.clear()
                ambient_s3.clear()
                assert [(r.id, r.v) for r in session.sql(f"SELECT id, v FROM {tbl2} ORDER BY id").collect()] == [
                    (1, "rs_a"),
                    (2, "rs_b"),
                ]
                vended_keys = [key for _, _, key, _ in vended_s3.records()]
                ambient_keys = [key for _, _, key, _ in ambient_s3.records()]
                assert any("/metadata/" in key for key in vended_keys), vended_keys
                assert not any("/data/" in key for key in vended_keys), vended_keys
                assert any("/data/" in key for key in ambient_keys), ambient_keys
    finally:
        with suppress(ClientError):
            s3_client.delete_object(Bucket=_BUCKET, Key=f"{tbl3_rel}/data/direct.parquet")
        with (
            _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as cleanup_proxy,
            _vended_server(cleanup_proxy.url, mode="local", invalid_env=True) as cleanup_remote,
            spark_session_factory(cleanup_remote) as sessions,
        ):
            cleanup = sessions.create()
            cleanup.sql(f"DROP TABLE IF EXISTS {tbl2}").collect()
            cleanup.sql(f"DROP TABLE IF EXISTS {tbl3}").collect()


_SILO_CACHE_BUCKET = "vendedcache"


def _silo_admin_s3_client(silo_endpoint: str) -> Any:
    return boto3.client(
        "s3",
        endpoint_url=silo_endpoint,
        aws_access_key_id=SILO_ADMIN_USER,
        aws_secret_access_key=SILO_ADMIN_PASSWORD,
        region_name=SILO_REGION,
        config=Config(signature_version="s3v4"),
    )


@pytest.fixture(scope="module")
def silo_cache_endpoint() -> Generator[str, None, None]:
    """Start a real Silo S3/STS container for vended listing-cache invalidation tests."""
    pull_image(SILO_IMAGE)
    container = (
        DockerContainer(SILO_IMAGE)
        .with_exposed_ports(SILO_PORT)
        .with_env("MINIO_ROOT_USER", SILO_ADMIN_USER)
        .with_env("MINIO_ROOT_PASSWORD", SILO_ADMIN_PASSWORD)
        .with_command("server /data")
        .waiting_for(HttpWaitStrategy(SILO_PORT, "/minio/health/ready").with_startup_timeout(120))
    )
    with container:
        endpoint = f"http://{published_host(container)}:{container.get_exposed_port(SILO_PORT)}"
        _silo_admin_s3_client(endpoint).create_bucket(Bucket=_SILO_CACHE_BUCKET)
        yield endpoint


def _parquet_bytes(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def _silo_sts_cred_config(sts: Mapping[str, Any], endpoint: str) -> dict[str, str]:
    return {
        "s3.access-key-id": str(sts["access_key_id"]),
        "s3.secret-access-key": str(sts["secret_access_key"]),
        "s3.session-token": str(sts["session_token"]),
        "s3.session-token-expires-at-ms": str(sts["expiration_ms"]),
        "s3.endpoint": endpoint,
        "client.region": SILO_REGION,
        "s3.path-style-access": "true",
    }


def _silo_replace_prefix_objects(
    s3_client: Any,
    bucket: str,
    prefix: str,
    new_objects: Mapping[str, bytes],
) -> None:
    norm = f"{prefix.strip('/')}/"
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=norm):
        for obj in page.get("Contents", []):
            s3_client.delete_object(Bucket=bucket, Key=obj["Key"])
    for rel_name, payload in new_objects.items():
        s3_client.put_object(Bucket=bucket, Key=f"{norm}{rel_name.lstrip('/')}", Body=payload)


@pytest.mark.parametrize("cache_mode", ["session", "global", "local-cluster"])
def test_vended_credentials_file_listing_cache_invalidation_across_modes_formats_and_ddl(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
    silo_cache_endpoint: str,
    tmp_path: Path,
    cache_mode: str,
) -> None:
    """Verify vended-credential file listing cache invalidation across `session`, `global`, and
    `local-cluster` modes for Parquet, staged CSV, staged JSON, cross-session distinct-STS-token
    writes, TRUNCATE TABLE, ALTER TABLE RENAME, DROP TABLE (out-of-band boto3 `[99]`), and
    DROP DATABASE CASCADE.
    """
    uid = uuid.uuid4().hex[:8]
    ns = f"{NAMESPACE}_cache_inv_{uid}"
    shared_prefix = f"cache_inv_{cache_mode.replace('-', '_')}_{uid}"
    shared_root = f"s3://{_SILO_CACHE_BUCKET}/{shared_prefix}"
    anchor_a_name = _unique_name("anchor_a")
    anchor_b_name = _unique_name("anchor_b")
    anchor_a = f"sail.{ns}.{anchor_a_name}"
    anchor_b = f"sail.{ns}.{anchor_b_name}"

    sts_a = assume_silo_role(silo_cache_endpoint, _SILO_CACHE_BUCKET, prefix=shared_prefix, session_name="sess-a")
    sts_b = assume_silo_role(silo_cache_endpoint, _SILO_CACHE_BUCKET, prefix=shared_prefix, session_name="sess-b")
    assert sts_a["access_key_id"] != sts_b["access_key_id"]
    assert sts_a["session_token"] != sts_b["session_token"]

    mode: SailMode = "local-cluster" if cache_mode == "local-cluster" else "local"
    cache_type = "session" if cache_mode == "session" else "global"
    is_shared_cache = cache_mode in {"global", "local-cluster"}
    silo_s3 = _silo_admin_s3_client(silo_cache_endpoint)

    with (
        _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as proxy,
        _vended_server(
            proxy.url,
            mode=mode,
            invalid_env=True,
            catalogs_toml=(
                f'[{{name="sail", type="iceberg-rest", uri="{proxy.url}", '
                f'vended_credentials=true, access_delegation="{DELEGATION_VALUE}"}}, '
                '{name="mem", type="memory", initial_database=["default"]}]'
            ),
            extra_envs={
                "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                "SAIL_EXECUTION__FILE_LISTING_CACHE__TYPE": cache_type,
                "SAIL_EXECUTION__FILE_LISTING_CACHE__TTL": "300",
                "SAIL_PARQUET__FILE_STATISTICS_CACHE__TYPE": cache_type,
                "SAIL_PARQUET__FILE_STATISTICS_CACHE__TTL": "300",
                "SAIL_PARQUET__FILE_METADATA_CACHE__TYPE": cache_type,
                "SAIL_PARQUET__FILE_METADATA_CACHE__TTL": "300",
            },
        ) as server_remote,
        spark_session_factory(server_remote) as sessions,
    ):
        proxy.set_policy(
            anchor_a_name,
            _TableVendPolicy(
                mode="storage_credentials",
                raw_storage_credentials=[
                    {"prefix": "{location}", "config": proxy.s3_credential_config(valid=True)},
                    {"prefix": shared_root, "config": _silo_sts_cred_config(sts_a, silo_cache_endpoint)},
                ],
            ),
        )
        proxy.set_policy(
            anchor_b_name,
            _TableVendPolicy(
                mode="storage_credentials",
                raw_storage_credentials=[
                    {"prefix": "{location}", "config": proxy.s3_credential_config(valid=True)},
                    {"prefix": shared_root, "config": _silo_sts_cred_config(sts_b, silo_cache_endpoint)},
                ],
            ),
        )

        sess_a = sessions.create()
        sess_b = sessions.create()
        try:
            sess_a.sql(f"CREATE NAMESPACE IF NOT EXISTS sail.{ns}")
            sess_a.sql(f"CREATE TABLE {anchor_a} (id BIGINT) USING iceberg")
            sess_a.sql(f"SELECT id FROM {anchor_a}").collect()

            sess_b.sql(f"CREATE TABLE {anchor_b} (id BIGINT) USING iceberg")
            sess_b.sql(f"SELECT id FROM {anchor_b}").collect()

            # 1. Parquet, staged CSV, and staged JSON writes/overwrites under vended STS credentials.
            pq_loc = f"{shared_root}/pq"
            sess_a.sql(f"CREATE TABLE mem.default.pq_t (id INT, label STRING) USING PARQUET LOCATION '{pq_loc}'")
            sess_a.sql("INSERT INTO mem.default.pq_t VALUES (1, 'a'), (2, 'b')")
            assert sorted((r.id, r.label) for r in sess_a.table("mem.default.pq_t").collect()) == [(1, "a"), (2, "b")]
            assert sorted((r.id, r.label) for r in sess_a.read.parquet(pq_loc).collect()) == [(1, "a"), (2, "b")]
            sess_a.sql("INSERT INTO mem.default.pq_t VALUES (3, 'c')")
            assert sorted((r.id, r.label) for r in sess_a.read.parquet(pq_loc).collect()) == [
                (1, "a"),
                (2, "b"),
                (3, "c"),
            ]
            sess_a.sql("INSERT OVERWRITE mem.default.pq_t VALUES (10, 'pq_over')")
            assert [(r.id, r.label) for r in sess_a.table("mem.default.pq_t").collect()] == [(10, "pq_over")]
            assert [(r.id, r.label) for r in sess_a.read.parquet(pq_loc).collect()] == [(10, "pq_over")]

            csv_loc = f"{shared_root}/csv"
            sess_a.sql(
                f"CREATE TABLE mem.default.csv_t (id INT, label STRING, p INT) USING CSV "
                f"OPTIONS (header 'true') PARTITIONED BY (p) LOCATION '{csv_loc}'"
            )
            sess_a.sql("INSERT INTO mem.default.csv_t VALUES (1, 'c1', 10), (2, 'c2', 20)")
            assert sorted((r.id, r.label, r.p) for r in sess_a.table("mem.default.csv_t").collect()) == [
                (1, "c1", 10),
                (2, "c2", 20),
            ]
            assert sorted(
                (r.id, r.label, r.p)
                for r in sess_a.read.option("header", "true")
                .schema("id INT, label STRING, p INT")
                .csv(csv_loc)
                .collect()
            ) == [(1, "c1", 10), (2, "c2", 20)]
            sess_a.sql("INSERT INTO mem.default.csv_t VALUES (3, 'c3', 10)")
            assert sorted((r.id, r.label, r.p) for r in sess_a.table("mem.default.csv_t").collect()) == [
                (1, "c1", 10),
                (2, "c2", 20),
                (3, "c3", 10),
            ]
            assert sorted(
                (r.id, r.label, r.p)
                for r in sess_a.read.option("header", "true")
                .schema("id INT, label STRING, p INT")
                .csv(csv_loc)
                .collect()
            ) == [(1, "c1", 10), (2, "c2", 20), (3, "c3", 10)]
            sess_a.sql("INSERT OVERWRITE mem.default.csv_t VALUES (20, 'csv_over', 30)")
            assert [(r.id, r.label, r.p) for r in sess_a.table("mem.default.csv_t").collect()] == [(20, "csv_over", 30)]
            assert [
                (r.id, r.label, r.p)
                for r in sess_a.read.option("header", "true")
                .schema("id INT, label STRING, p INT")
                .csv(csv_loc)
                .collect()
            ] == [(20, "csv_over", 30)]

            json_loc = f"{shared_root}/json"
            sess_a.sql(
                f"CREATE TABLE mem.default.json_t (id INT, label STRING, p INT) USING JSON "
                f"PARTITIONED BY (p) LOCATION '{json_loc}'"
            )
            sess_a.sql("INSERT INTO mem.default.json_t VALUES (1, 'j1', 10), (2, 'j2', 20)")
            assert sorted((r.id, r.label, r.p) for r in sess_a.table("mem.default.json_t").collect()) == [
                (1, "j1", 10),
                (2, "j2", 20),
            ]
            assert sorted(
                (r.id, r.label, r.p) for r in sess_a.read.schema("id INT, label STRING, p INT").json(json_loc).collect()
            ) == [(1, "j1", 10), (2, "j2", 20)]
            sess_a.sql("INSERT INTO mem.default.json_t VALUES (3, 'j3', 10)")
            assert sorted((r.id, r.label, r.p) for r in sess_a.table("mem.default.json_t").collect()) == [
                (1, "j1", 10),
                (2, "j2", 20),
                (3, "j3", 10),
            ]
            assert sorted(
                (r.id, r.label, r.p) for r in sess_a.read.schema("id INT, label STRING, p INT").json(json_loc).collect()
            ) == [(1, "j1", 10), (2, "j2", 20), (3, "j3", 10)]
            sess_a.sql("INSERT OVERWRITE mem.default.json_t VALUES (30, 'json_over', 30)")
            assert [(r.id, r.label, r.p) for r in sess_a.table("mem.default.json_t").collect()] == [
                (30, "json_over", 30)
            ]
            assert [
                (r.id, r.label, r.p) for r in sess_a.read.schema("id INT, label STRING, p INT").json(json_loc).collect()
            ] == [(30, "json_over", 30)]

            # 2. Cross-session distinct-STS-token write invalidation in `global` and `local-cluster`.
            xsession_loc = f"{shared_root}/xsession"
            sess_a.createDataFrame([(1, "a1"), (2, "a2")], schema="id INT, label STRING").write.mode(
                "overwrite"
            ).parquet(xsession_loc)
            assert sorted((r.id, r.label) for r in sess_a.read.parquet(xsession_loc).collect()) == [
                (1, "a1"),
                (2, "a2"),
            ]
            if is_shared_cache:
                sess_b.createDataFrame([(50, "b_over")], schema="id INT, label STRING").write.mode("overwrite").parquet(
                    xsession_loc
                )
                assert [(r.id, r.label) for r in sess_a.read.parquet(xsession_loc).collect()] == [(50, "b_over")]
                sess_b.createDataFrame([(51, "b_app")], schema="id INT, label STRING").write.mode("append").parquet(
                    xsession_loc
                )
                assert sorted((r.id, r.label) for r in sess_a.read.parquet(xsession_loc).collect()) == [
                    (50, "b_over"),
                    (51, "b_app"),
                ]
            else:
                sess_a.createDataFrame([(60, "a_over")], schema="id INT, label STRING").write.mode("overwrite").parquet(
                    xsession_loc
                )
                assert [(r.id, r.label) for r in sess_a.read.parquet(xsession_loc).collect()] == [(60, "a_over")]

            # 3. TRUNCATE TABLE on managed partitioned table while vended routes are active.
            wh_dir = tmp_path / f"wh_{cache_mode}"
            sess_a.conf.set("spark.sql.warehouse.dir", str(wh_dir))
            sess_a.sql("CREATE TABLE mem.default.trunc_t (id INT, p INT) USING PARQUET PARTITIONED BY (p)")
            sess_a.sql("INSERT INTO mem.default.trunc_t VALUES (1, 10), (2, 20)")
            assert sess_a.table("mem.default.trunc_t").count() == 2
            assert [r.id for r in sess_a.table("mem.default.trunc_t").filter("p = 10").collect()] == [1]
            sess_a.sql("TRUNCATE TABLE mem.default.trunc_t")
            assert sess_a.table("mem.default.trunc_t").count() == 0
            assert sess_a.table("mem.default.trunc_t").filter("p = 10").collect() == []
            assert sess_a.table("mem.default.trunc_t").inputFiles() == []
            sess_a.sql("INSERT INTO mem.default.trunc_t VALUES (7, 10)")
            assert [(r.id, r.p) for r in sess_a.table("mem.default.trunc_t").collect()] == [(7, 10)]

            # 4. ALTER TABLE RENAME invalidates the vended listing cache (verified via out-of-band boto3 swap).
            ren_rel = f"{shared_prefix}/rename_dir"
            ren_loc = f"s3://{_SILO_CACHE_BUCKET}/{ren_rel}"
            sess_a.sql(f"CREATE TABLE mem.default.ren_old (id INT) USING PARQUET LOCATION '{ren_loc}'")
            sess_a.sql("INSERT INTO mem.default.ren_old VALUES (1), (2)")
            assert sorted(r.id for r in sess_a.table("mem.default.ren_old").collect()) == [1, 2]
            assert sorted(r.id for r in sess_a.read.parquet(ren_loc).collect()) == [1, 2]
            if is_shared_cache:
                assert sorted(r.id for r in sess_b.read.parquet(ren_loc).collect()) == [1, 2]

            sess_a.sql("ALTER TABLE mem.default.ren_old RENAME TO ren_new")
            _silo_replace_prefix_objects(
                silo_s3,
                _SILO_CACHE_BUCKET,
                ren_rel,
                {"oob-77.parquet": _parquet_bytes(pa.table({"id": pa.array([77], type=pa.int32())}))},
            )
            assert [r.id for r in sess_a.table("mem.default.ren_new").collect()] == [77]
            assert [r.id for r in sess_a.read.parquet(ren_loc).collect()] == [77]
            if is_shared_cache:
                assert [r.id for r in sess_b.read.parquet(ren_loc).collect()] == [77]

            # 5. DROP TABLE invalidation proven via out-of-band boto3 `[99]` replacement (zero post-drop Sail write).
            drop_rel = f"{shared_prefix}/drop_dir"
            drop_loc = f"s3://{_SILO_CACHE_BUCKET}/{drop_rel}"
            sess_a.sql(f"CREATE TABLE mem.default.drop_t (id INT) USING PARQUET LOCATION '{drop_loc}'")
            sess_a.sql("INSERT INTO mem.default.drop_t VALUES (1), (2)")
            assert sorted(r.id for r in sess_a.table("mem.default.drop_t").collect()) == [1, 2]
            assert sorted(r.id for r in sess_a.read.parquet(drop_loc).collect()) == [1, 2]
            if is_shared_cache:
                assert sorted(r.id for r in sess_b.read.parquet(drop_loc).collect()) == [1, 2]

            sess_a.sql("DROP TABLE mem.default.drop_t")
            _silo_replace_prefix_objects(
                silo_s3,
                _SILO_CACHE_BUCKET,
                drop_rel,
                {"oob-99.parquet": _parquet_bytes(pa.table({"id": pa.array([99], type=pa.int32())}))},
            )
            assert [r.id for r in sess_a.read.parquet(drop_loc).collect()] == [99]
            sess_a.sql(f"CREATE TABLE mem.default.drop_t (id INT) USING PARQUET LOCATION '{drop_loc}'")
            assert [r.id for r in sess_a.table("mem.default.drop_t").collect()] == [99]
            if is_shared_cache:
                assert [r.id for r in sess_b.read.parquet(drop_loc).collect()] == [99]

            # 6. DROP DATABASE CASCADE invalidates all vended table locations in the database.
            cas_pq_rel = f"{shared_prefix}/cas_pq"
            cas_json_rel = f"{shared_prefix}/cas_json"
            cas_pq_loc = f"s3://{_SILO_CACHE_BUCKET}/{cas_pq_rel}"
            cas_json_loc = f"s3://{_SILO_CACHE_BUCKET}/{cas_json_rel}"
            sess_a.sql("CREATE DATABASE mem.cas_db")
            sess_a.sql(f"CREATE TABLE mem.cas_db.t_pq (id INT) USING PARQUET LOCATION '{cas_pq_loc}'")
            sess_a.sql(f"CREATE TABLE mem.cas_db.t_json (id INT, label STRING) USING JSON LOCATION '{cas_json_loc}'")
            sess_a.sql("INSERT INTO mem.cas_db.t_pq VALUES (1), (2)")
            sess_a.sql("INSERT INTO mem.cas_db.t_json VALUES (3, 'before')")

            assert sorted(r.id for r in sess_a.read.parquet(cas_pq_loc).collect()) == [1, 2]
            assert [
                (r.id, r.label) for r in sess_a.read.schema("id INT, label STRING").json(cas_json_loc).collect()
            ] == [(3, "before")]
            if is_shared_cache:
                assert sorted(r.id for r in sess_b.read.parquet(cas_pq_loc).collect()) == [1, 2]
                assert [
                    (r.id, r.label) for r in sess_b.read.schema("id INT, label STRING").json(cas_json_loc).collect()
                ] == [(3, "before")]

            sess_a.sql("DROP DATABASE mem.cas_db CASCADE")
            _silo_replace_prefix_objects(
                silo_s3,
                _SILO_CACHE_BUCKET,
                cas_pq_rel,
                {"oob-88.parquet": _parquet_bytes(pa.table({"id": pa.array([88], type=pa.int32())}))},
            )
            _silo_replace_prefix_objects(
                silo_s3,
                _SILO_CACHE_BUCKET,
                cas_json_rel,
                {"oob-89.json": b'{"id": 89, "label": "after"}\n'},
            )
            assert [r.id for r in sess_a.read.parquet(cas_pq_loc).collect()] == [88]
            assert [
                (r.id, r.label) for r in sess_a.read.schema("id INT, label STRING").json(cas_json_loc).collect()
            ] == [(89, "after")]
            if is_shared_cache:
                assert [r.id for r in sess_b.read.parquet(cas_pq_loc).collect()] == [88]
                assert [
                    (r.id, r.label) for r in sess_b.read.schema("id INT, label STRING").json(cas_json_loc).collect()
                ] == [(89, "after")]
        finally:
            proxy.clear_policy(anchor_a_name)
            proxy.clear_policy(anchor_b_name)
            with suppress(Exception):
                sess_a.sql(f"DROP TABLE IF EXISTS {anchor_a}")
                sess_a.sql(f"DROP TABLE IF EXISTS {anchor_b}")


def test_vended_credentials_multitype_hive_partition_pruning_and_cache_invalidation(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
    silo_cache_endpoint: str,
    sail_mode: SailMode,
) -> None:
    """Verify multi-type Arrow/Spark Hive partition pruning, warm vended base-cache hit, and
    Sail write invalidation across TINYINT, SMALLINT, leading-zero INT (`07`), BIGINT, DOUBLE,
    DECIMAL(6,2) (`12.50`), BOOLEAN, DATE, wall-clock TIMESTAMP without trailing `Z` + reader
    `.option("timeZone", "Asia/Tokyo")` overriding `spark.sql.session.timeZone="UTC"` (verified via
    SQL `CAST(p_ts AS STRING)`), TIMESTAMP_NTZ, `%XX`-escaped STRING, and `__HIVE_DEFAULT_PARTITION__`.
    """
    uid = uuid.uuid4().hex[:8]
    ns = f"{NAMESPACE}_multitype_{uid}"
    shared_prefix = f"multitype_{sail_mode.replace('-', '_')}_{uid}"
    shared_root = f"s3://{_SILO_CACHE_BUCKET}/{shared_prefix}"
    multi_rel = f"{shared_prefix}/tbl"
    multi_loc = f"s3://{_SILO_CACHE_BUCKET}/{multi_rel}"
    anchor_name = _unique_name("mt_anchor")
    anchor_tbl = f"sail.{ns}.{anchor_name}"
    mt_sql_tbl = f"mem.default.mt_tbl_{uid}"

    sts = assume_silo_role(silo_cache_endpoint, _SILO_CACHE_BUCKET, prefix=shared_prefix, session_name="mt-sess")
    silo_s3 = _silo_admin_s3_client(silo_cache_endpoint)

    part_cols = (
        "p_tiny",
        "p_small",
        "p_int",
        "p_big",
        "p_dbl",
        "p_dec",
        "p_bool",
        "p_date",
        "p_ts",
        "p_ntz",
        "p_str",
    )
    full_schema = (
        "id INT, "
        "p_tiny TINYINT, "
        "p_small SMALLINT, "
        "p_int INT, "
        "p_big BIGINT, "
        "p_dbl DOUBLE, "
        "p_dec DECIMAL(6, 2), "
        "p_bool BOOLEAN, "
        "p_date DATE, "
        "p_ts TIMESTAMP, "
        "p_ntz TIMESTAMP_NTZ, "
        "p_str STRING"
    )
    non_null_rel_dir = (
        "p_tiny=-3/"
        "p_small=1200/"
        "p_int=07/"
        "p_big=-9000000000000/"
        "p_dbl=1.5/"
        "p_dec=12.50/"
        "p_bool=true/"
        "p_date=2025-02-28/"
        "p_ts=2025-01-02 09%3A30%3A00/"
        "p_ntz=2025-01-02 09%3A30%3A00/"
        "p_str=a%2Fb%3Dc%20d"
    )
    null_rel_dir = "/".join(f"{col}=__HIVE_DEFAULT_PARTITION__" for col in part_cols)

    silo_s3.put_object(
        Bucket=_SILO_CACHE_BUCKET,
        Key=f"{multi_rel}/{non_null_rel_dir}/part-initial.parquet",
        Body=_parquet_bytes(pa.table({"id": pa.array([1], type=pa.int32())})),
    )
    silo_s3.put_object(
        Bucket=_SILO_CACHE_BUCKET,
        Key=f"{multi_rel}/{null_rel_dir}/part-null.parquet",
        Body=_parquet_bytes(pa.table({"id": pa.array([2], type=pa.int32())})),
    )

    with (
        _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as proxy,
        _vended_server(
            proxy.url,
            mode=sail_mode,
            invalid_env=True,
            catalogs_toml=(
                f'[{{name="sail", type="iceberg-rest", uri="{proxy.url}", '
                f'vended_credentials=true, access_delegation="{DELEGATION_VALUE}"}}, '
                '{name="mem", type="memory", initial_database=["default"]}]'
            ),
            extra_envs={
                "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                "SAIL_EXECUTION__FILE_LISTING_CACHE__TYPE": "global",
                "SAIL_EXECUTION__FILE_LISTING_CACHE__TTL": "300",
            },
        ) as server_remote,
        spark_session_factory(server_remote) as sessions,
    ):
        proxy.set_policy(
            anchor_name,
            _TableVendPolicy(
                mode="storage_credentials",
                raw_storage_credentials=[
                    {"prefix": "{location}", "config": proxy.s3_credential_config(valid=True)},
                    {"prefix": shared_root, "config": _silo_sts_cred_config(sts, silo_cache_endpoint)},
                ],
            ),
        )
        sess = sessions.create()
        sess.conf.set("spark.sql.session.timeZone", "UTC")
        try:
            sess.sql(f"CREATE NAMESPACE IF NOT EXISTS sail.{ns}")
            sess.sql(f"CREATE TABLE {anchor_tbl} (id BIGINT) USING iceberg")
            sess.sql(f"SELECT id FROM {anchor_tbl}").collect()

            sess.sql(
                f"CREATE TABLE {mt_sql_tbl} ({full_schema}) USING PARQUET "
                f"OPTIONS (timeZone 'Asia/Tokyo') "
                f"PARTITIONED BY ({', '.join(part_cols)}) LOCATION '{multi_loc}'"
            )

            def _read_tokyo() -> Any:
                return sess.read.option("timeZone", "Asia/Tokyo").schema(full_schema).parquet(multi_loc)

            # 1. Initial unpruned scan warms the vended base-table listing cache at `multi_loc`
            #    and validates every partition type + reader `timeZone` override (`Asia/Tokyo` -> `UTC`).
            warm_rows = (
                _read_tokyo()
                .selectExpr(
                    "id",
                    "p_tiny",
                    "p_small",
                    "p_int",
                    "p_big",
                    "p_dbl",
                    "p_dec",
                    "p_bool",
                    "p_date",
                    "CAST(p_ts AS STRING) AS ts_str",
                    "CAST(p_ntz AS STRING) AS ntz_str",
                    "p_str",
                )
                .orderBy("id")
                .collect()
            )
            assert len(warm_rows) == 2, warm_rows
            r1, r2 = warm_rows
            assert (
                r1.id,
                r1.p_tiny,
                r1.p_small,
                r1.p_int,
                r1.p_big,
                r1.p_dbl,
                r1.p_dec,
                r1.p_bool,
                r1.p_date,
                r1.ts_str,
                r1.ntz_str,
                r1.p_str,
            ) == (
                1,
                -3,
                1200,
                7,
                -9000000000000,
                1.5,
                Decimal("12.50"),
                True,
                datetime.date(2025, 2, 28),
                "2025-01-02 00:30:00",
                "2025-01-02 09:30:00",
                "a/b=c d",
            )
            assert (
                r2.id,
                r2.p_tiny,
                r2.p_small,
                r2.p_int,
                r2.p_big,
                r2.p_dbl,
                r2.p_dec,
                r2.p_bool,
                r2.p_date,
                r2.ts_str,
                r2.ntz_str,
                r2.p_str,
            ) == (2, None, None, None, None, None, None, None, None, None, None, None)

            # 2. Upload `part-oob.parquet` (`id = 99`) out-of-band via boto3 right after the warm scan.
            #    While the vended base-table listing cache is warm, pruned queries MUST hit the warm
            #    base-cache entry (`try_uniform_listing_table_ref_for_subtree`) and still see count = 1.
            silo_s3.put_object(
                Bucket=_SILO_CACHE_BUCKET,
                Key=f"{multi_rel}/{non_null_rel_dir}/part-oob.parquet",
                Body=_parquet_bytes(pa.table({"id": pa.array([99], type=pa.int32())})),
            )

            pruned_pred = (
                "p_tiny = -3 AND p_small = 1200 AND p_int = 7 AND p_big = -9000000000000 "
                "AND p_dbl = 1.5 AND p_dec = CAST('12.50' AS DECIMAL(6, 2)) AND p_bool = true "
                "AND p_date = DATE '2025-02-28' AND p_ts = TIMESTAMP '2025-01-02 00:30:00' "
                "AND p_ntz = TIMESTAMP_NTZ '2025-01-02 09:30:00' AND p_str = 'a/b=c d'"
            )
            null_pred = (
                "p_tiny IS NULL AND p_small IS NULL AND p_int IS NULL AND p_big IS NULL "
                "AND p_dbl IS NULL AND p_dec IS NULL AND p_bool IS NULL AND p_date IS NULL "
                "AND p_ts IS NULL AND p_ntz IS NULL AND p_str IS NULL"
            )

            warm_pruned = (
                _read_tokyo()
                .where(pruned_pred)
                .selectExpr("id", "CAST(p_ts AS STRING) AS ts_str", "CAST(p_ntz AS STRING) AS ntz_str")
                .orderBy("id")
                .collect()
            )
            assert [(r.id, r.ts_str, r.ntz_str) for r in warm_pruned] == [
                (1, "2025-01-02 00:30:00", "2025-01-02 09:30:00")
            ]
            sql_warm_pruned = sess.sql(
                f"SELECT id, CAST(p_ts AS STRING) AS ts_str, CAST(p_ntz AS STRING) AS ntz_str "
                f"FROM {mt_sql_tbl} WHERE {pruned_pred} ORDER BY id"
            ).collect()
            assert [(r.id, r.ts_str, r.ntz_str) for r in sql_warm_pruned] == [
                (1, "2025-01-02 00:30:00", "2025-01-02 09:30:00")
            ]
            assert [r.id for r in _read_tokyo().where(null_pred).collect()] == [2]
            assert _read_tokyo().where("p_tiny = -3 AND p_small = 1200 AND p_int = 8").collect() == []

            # 3. Execute a Sail append write into the NULL partition of `mt_sql_tbl`; `FileWriteCommitExec`
            #    invalidates the warm vended base-table listing cache, so the pruned query on `p_int = 7`
            #    now re-lists S3 and sees the out-of-band `[99]` file (`[1, 99]`), while the NULL
            #    partition query sees `[2, 3]`.
            sess.sql(
                f"INSERT INTO {mt_sql_tbl} VALUES (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)"
            )

            post_inv_pruned = (
                _read_tokyo()
                .where(pruned_pred)
                .selectExpr("id", "CAST(p_ts AS STRING) AS ts_str", "CAST(p_ntz AS STRING) AS ntz_str")
                .orderBy("id")
                .collect()
            )
            assert [(r.id, r.ts_str, r.ntz_str) for r in post_inv_pruned] == [
                (1, "2025-01-02 00:30:00", "2025-01-02 09:30:00"),
                (99, "2025-01-02 00:30:00", "2025-01-02 09:30:00"),
            ]
            assert sorted(r.id for r in _read_tokyo().where(null_pred).collect()) == [2, 3]
        finally:
            proxy.clear_policy(anchor_name)
            with suppress(Exception):
                sess.sql(f"DROP TABLE IF EXISTS {mt_sql_tbl}")
                sess.sql(f"DROP TABLE IF EXISTS {anchor_tbl}")
