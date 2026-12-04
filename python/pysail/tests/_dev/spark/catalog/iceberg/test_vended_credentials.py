# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

"""End-to-end Iceberg REST vended credentials tests in local and cluster modes.

Sail runs with no valid AWS environment credentials or endpoint, connected to an
in-process proxy wrapping the Iceberg REST catalog that injects SeaweedFS S3
credentials when ``X-Iceberg-Access-Delegation: vended-credentials`` is sent.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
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

from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.iceberg.conftest import ACCESS_DELEGATION

if TYPE_CHECKING:
    from collections.abc import Generator, Iterator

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

_AWS_ENV_VARS = (
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_ENDPOINT",
    "AWS_ENDPOINT_URL",
    "AWS_ENDPOINT_URL_S3",
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
    "AWS_ALLOW_HTTP",
    "AWS_VIRTUAL_HOSTED_STYLE_REQUEST",
    "AWS_PROFILE",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
)

EndpointsMode = Literal["advertised", "omitted", "absent_405"]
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
    # Extra (prefix_template, valid) entries. "{location}" expands to metadata.location.
    extra_credentials: list[tuple[str, bool]] = field(default_factory=list)
    # Optional broad ancestor prefix with invalid credentials to verify longest-prefix wins.
    ancestor_invalid_prefix: str | None = None
    # Put invalid credentials in LoadTableResult.config while storage-credentials holds valid ones.
    legacy_config_invalid: bool = False
    # Put s3.endpoint / client.region / s3.path-style-access only in LoadTableResult.config.
    endpoint_in_table_config_only: bool = False
    # Short expiry testing: stamp once on first delegated loadTable.
    short_expiry_ms: int | None = None
    # When True, delegated loadTable #1 & #2 return the stamped expiry and >= #3 returns a fresh credential.
    refresh_via_load_table: bool = False
    # Omit s3.endpoint / client.region / s3.path-style-access in LoadCredentialsResponse.
    refresh_omit_endpoint: bool = False
    # Internal state protected by proxy lock.
    stamped_expiry_ms: int | None = None
    delegated_loads: int = 0


class _VendingProxy:
    """In-process Iceberg REST proxy that injects SeaweedFS S3 vended credentials."""

    def __init__(
        self,
        url: str,
        target: str,
        s3_endpoint: str,
        *,
        endpoints_mode: EndpointsMode = "advertised",
        default_vend_mode: VendMode = "storage_credentials",
    ) -> None:
        self.url = url
        self.target = target
        self.s3_endpoint = s3_endpoint
        self.endpoints_mode: EndpointsMode = endpoints_mode
        self.default_vend_mode: VendMode = default_vend_mode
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

    def resolve_location(self, namespace: str, table: str) -> str | None:
        with self._lock:
            location = self._table_locations.get((namespace, table))
        if location is not None:
            return location
        quoted_ns = urllib.parse.quote(namespace, safe="")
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

    def s3_credential_config(
        self,
        *,
        valid: bool = True,
        include_endpoint: bool = True,
        expires_at_ms: int | None = None,
    ) -> dict[str, str]:
        cfg: dict[str, str] = {
            "s3.access-key-id": _VALID_ACCESS_KEY if valid else _INVALID_ACCESS_KEY,
            "s3.secret-access-key": _VALID_SECRET_KEY if valid else _INVALID_SECRET_KEY,
        }
        if include_endpoint:
            cfg.update(self.s3_endpoint_config())
        if expires_at_ms is not None:
            cfg["s3.session-token-expires-at-ms"] = str(expires_at_ms)
        return cfg

    def s3_endpoint_config(self) -> dict[str, str]:
        return {
            "s3.endpoint": self.s3_endpoint,
            "client.region": _REGION,
            "s3.path-style-access": "true",
        }

    def rewrite_config_response(self, payload: dict[str, Any]) -> dict[str, Any]:
        # Strip Docker-internal s3.endpoint so host-side Sail never sees http://seaweedfs:8333.
        for section in ("defaults", "overrides"):
            if isinstance(payload.get(section), dict):
                payload[section].pop("s3.endpoint", None)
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
            extra_credentials = list(policy.extra_credentials)
            ancestor_invalid = policy.ancestor_invalid_prefix
            legacy_config_invalid = policy.legacy_config_invalid
            endpoint_in_table_config_only = policy.endpoint_in_table_config_only

        config = dict(payload.get("config") or {})
        if mode == "legacy_config":
            payload.pop("storage-credentials", None)
            config.update(
                self.s3_credential_config(
                    valid=root_valid,
                    include_endpoint=True,
                    expires_at_ms=expires_at_ms,
                )
            )
            payload["config"] = config
            return payload, True

        if endpoint_in_table_config_only:
            config.update(self.s3_endpoint_config())
        if legacy_config_invalid:
            config.update(
                self.s3_credential_config(
                    valid=False,
                    include_endpoint=endpoint_in_table_config_only,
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
                    ),
                }
            )
        entries.append(
            {
                "prefix": root_prefix,
                "config": self.s3_credential_config(
                    valid=root_valid,
                    include_endpoint=include_endpoint,
                    expires_at_ms=expires_at_ms,
                ),
            }
        )
        for template, valid in extra_credentials:
            prefix = template.replace("{location}", location.rstrip("/"))
            entries.append(
                {
                    "prefix": prefix,
                    "config": self.s3_credential_config(
                        valid=valid,
                        include_endpoint=include_endpoint,
                        expires_at_ms=expires_at_ms,
                    ),
                }
            )
        payload["storage-credentials"] = entries
        return payload, True

    def handle_load_credentials(self, namespace: str, table: str) -> tuple[int, dict[str, Any], bool]:
        if self.endpoints_mode == "absent_405":
            return (
                405,
                {
                    "error": {
                        "message": "loadCredentials is not supported",
                        "type": "UnsupportedOperationException",
                        "code": 405,
                    }
                },
                False,
            )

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

        policy = self.get_policy(table)
        fresh_expiry_ms = int(time.time() * 1000) + _LONG_EXPIRY_MS
        include_endpoint = not policy.refresh_omit_endpoint
        root_prefix = policy.root_prefix_override or location
        entries: list[dict[str, Any]] = [
            {
                "prefix": root_prefix,
                "config": self.s3_credential_config(
                    valid=policy.root_valid,
                    include_endpoint=include_endpoint,
                    expires_at_ms=fresh_expiry_ms,
                ),
            }
        ]
        for template, valid in policy.extra_credentials:
            prefix = template.replace("{location}", location.rstrip("/"))
            entries.append(
                {
                    "prefix": prefix,
                    "config": self.s3_credential_config(
                        valid=valid,
                        include_endpoint=include_endpoint,
                        expires_at_ms=fresh_expiry_ms,
                    ),
                }
            )
        return 200, {"storage-credentials": entries}, True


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

            forward_headers = {"Content-Type": "application/json"}
            if delegation is not None:
                forward_headers[ACCESS_DELEGATION] = delegation
            response = requests.request(
                self.command,
                target + self.path,
                data=body or None,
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


_SUBPROCESS_SERVER_SCRIPT = """
import signal
import sys

from pysail.spark import SparkConnectServer

server = SparkConnectServer("127.0.0.1", 0)
server.start(background=True)
_, port = server.listening_address
print(port, flush=True)
signal.signal(signal.SIGTERM, lambda *_args: sys.exit(0))
try:
    sys.stdin.read()
except (KeyboardInterrupt, SystemExit):
    pass
finally:
    server.stop()
"""


@contextmanager
def _vended_server(
    uri: str,
    *,
    mode: str,
    invalid_env: bool = True,
    access_delegation: str | None = DELEGATION_VALUE,
) -> Iterator[str]:
    """Start Sail in a child process with no valid AWS environment credentials or endpoint.

    AWS SDK default credentials (`DEFAULT_AWS_CONFIG`) are cached process-globally in Rust,
    so running in a fresh child process prevents leaking invalid/missing AWS credentials into
    other tests in the same pytest process (and prevents earlier tests from leaking valid AWS
    credentials into this server).
    """
    if os.environ.get("SPARK_REMOTE"):
        pytest.skip("the server from `SPARK_REMOTE` may not be compatible with the custom environment variables")

    options = f', access_delegation="{access_delegation}"' if access_delegation else ""
    catalog_config = f'[{{name="sail", type="iceberg-rest", uri="{uri}"{options}}}]'
    envs = {
        "SAIL_MODE": mode,
        "SAIL_CATALOG__LIST": catalog_config,
        "AWS_EC2_METADATA_DISABLED": "true",
        "AWS_SHARED_CREDENTIALS_FILE": "/nonexistent/credentials",
        "AWS_CONFIG_FILE": "/nonexistent/config",
    }
    if invalid_env:
        envs.update(
            {
                "AWS_ACCESS_KEY_ID": _INVALID_ACCESS_KEY,
                "AWS_SECRET_ACCESS_KEY": _INVALID_SECRET_KEY,
                "AWS_ENDPOINT": "http://127.0.0.1:1",
                "AWS_REGION": "invalid-region",
            }
        )
    child_env = {k: v for k, v in os.environ.items() if k not in _AWS_ENV_VARS and k != "SPARK_REMOTE"}
    child_env.update(envs)

    with subprocess.Popen(
        [sys.executable, "-c", _SUBPROCESS_SERVER_SCRIPT],
        env=child_env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as process:
        try:
            assert process.stdout is not None
            port_line = process.stdout.readline().strip()
            if not port_line:
                msg = f"Sail server subprocess exited during startup (returncode={process.poll()})"
                raise RuntimeError(msg)
            port = int(port_line)
            yield f"sc://localhost:{port}"
        finally:
            if process.stdin is not None:
                process.stdin.close()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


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


def _wait_past_ms(deadline_ms: int) -> None:
    remaining = (deadline_ms + 300 - int(time.time() * 1000)) / 1000.0
    if remaining > 0:
        time.sleep(remaining)


@pytest.fixture(scope="module", params=["local", "local-cluster"])
def sail_mode(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@pytest.fixture(scope="module")
def vending_catalog(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
) -> Generator[_VendingProxy, None, None]:
    with _vending_proxy(iceberg_rest_endpoint, seaweedfs_host_endpoint) as proxy:
        yield proxy


@pytest.fixture(scope="module")
def remote(sail_mode: str, vending_catalog: _VendingProxy) -> Generator[str, None, None]:
    with _vended_server(vending_catalog.url, mode=sail_mode, invalid_env=True) as server_remote:
        yield server_remote


@pytest.fixture
def new_session(remote: str) -> Generator[SparkSession, None, None]:
    """A fresh Spark session with no pre-installed storage routes."""
    with spark_session_factory(remote) as sessions:
        yield sessions.create()


def test_full_lifecycle_dml_ddl_and_zero_extra_round_trips(
    spark: SparkSession,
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
    renamed_name = _unique_name("renamed")
    table = f"{NAMESPACE}.{table_name}"
    ctas = f"{NAMESPACE}.{ctas_name}"
    renamed = f"{NAMESPACE}.{renamed_name}"
    load_path = f"{NAMESPACE}/tables/{table_name}"
    ctas_load_path = f"{NAMESPACE}/tables/{ctas_name}"

    try:
        # CREATE TABLE sends access delegation and makes zero loadCredentials calls.
        start = vending_catalog.mark()
        spark.sql(f"CREATE TABLE {table} (id BIGINT, v BIGINT) USING iceberg").collect()
        assert _create_table_requests(vending_catalog, start) == [
            (f"{NAMESPACE}/tables", table_name, False, 200, DELEGATION_VALUE)
        ]
        assert _load_credentials_requests(vending_catalog, start) == []

        # DML: INSERT, self-INSERT, UPDATE, DELETE, MERGE, TRUNCATE.
        # Each write loads the table once with delegation (plan) and once without (commit).
        dml_steps = [
            (f"INSERT INTO {table} VALUES (1, 10), (2, 20)", [(1, 10), (2, 20)]),
            (
                f"INSERT INTO {table} SELECT id + 2, v FROM sail.{table}",
                [(1, 10), (2, 20), (3, 10), (4, 20)],
            ),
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
            assert _load_table_requests(vending_catalog, read_start) == [
                (load_path, 200, DELEGATION_VALUE),
            ], sql
            assert _load_credentials_requests(vending_catalog, read_start) == [], sql

        # Repeated SELECTs in the same session still do 1 loadTable and 0 loadCredentials.
        spark.sql(f"INSERT INTO {table} VALUES (9, 90)").collect()
        for _ in range(2):
            read_start = vending_catalog.mark()
            assert [(r.id, r.v) for r in spark.sql(f"SELECT id, v FROM {table}").collect()] == [(9, 90)]
            assert _load_table_requests(vending_catalog, read_start) == [(load_path, 200, DELEGATION_VALUE)]
            assert _load_credentials_requests(vending_catalog, read_start) == []

        # CTAS stages via createTable (stage-create: true) so vended credentials and
        # authoritative server metadata/location are available before writes begin
        # in both local and cluster modes, with zero loadCredentials calls.
        start = vending_catalog.mark()
        spark.sql(
            f"CREATE TABLE {ctas} USING iceberg AS SELECT id, id * 10 AS v FROM VALUES (1), (2), (3) AS t(id)"
        ).collect()
        assert _create_table_requests(vending_catalog, start) == [
            (f"{NAMESPACE}/tables", ctas_name, True, 200, DELEGATION_VALUE)
        ]
        assert _load_credentials_requests(vending_catalog, start) == []
        assert [(r.id, r.v) for r in new_session.sql(f"SELECT id, v FROM {ctas} ORDER BY id").collect()] == [
            (1, 10),
            (2, 20),
            (3, 30),
        ]

        # Metadata tables (snapshots and S3-backed files) load once with delegation and 0 loadCredentials.
        start = vending_catalog.mark()
        snapshots = new_session.sql(f"SELECT operation FROM {ctas}.snapshots").collect()
        assert [r.operation for r in snapshots] == ["append"]
        assert (ctas_load_path, 200, DELEGATION_VALUE) in _load_table_requests(vending_catalog, start)
        assert _load_credentials_requests(vending_catalog, start) == []

        start = vending_catalog.mark()
        file_count = new_session.sql(f"SELECT count(*) AS n FROM {ctas}.files").first().n
        assert file_count >= 1
        assert _load_credentials_requests(vending_catalog, start) == []

        # RENAME TABLE preserves accessibility under the new name and evicts the old name.
        spark.sql(f"ALTER TABLE {ctas} RENAME TO {renamed}").collect()
        assert [(r.id, r.v) for r in spark.sql(f"SELECT id, v FROM {renamed} ORDER BY id").collect()] == [
            (1, 10),
            (2, 20),
            (3, 30),
        ]
        spark.sql(f"INSERT INTO {renamed} VALUES (4, 40)").collect()
        assert [(r.id, r.v) for r in spark.sql(f"SELECT id, v FROM {renamed} ORDER BY id").collect()] == [
            (1, 10),
            (2, 20),
            (3, 30),
            (4, 40),
        ]
        with pytest.raises(Exception, match=r"(?i)(not found|does not exist)"):
            spark.table(ctas).collect()

        # DROP TABLE cleans up cleanly.
        spark.sql(f"DROP TABLE {renamed}").collect()
        spark.sql(f"DROP TABLE {table}").collect()
        assert not spark.catalog.tableExists(renamed)
        assert not spark.catalog.tableExists(table)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}").collect()
        spark.sql(f"DROP TABLE IF EXISTS {ctas}").collect()
        spark.sql(f"DROP TABLE IF EXISTS {renamed}").collect()


def test_replace_and_create_or_replace_table_with_vended_credentials(
    spark: SparkSession,
    new_session: SparkSession,
    vending_catalog: _VendingProxy,
) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}").collect()
    existing_name = _unique_name("replace_existing")
    staged_name = _unique_name("replace_staged")
    staged_empty_name = _unique_name("replace_staged_empty")
    existing = f"{NAMESPACE}.{existing_name}"
    staged = f"{NAMESPACE}.{staged_name}"
    staged_empty = f"{NAMESPACE}.{staged_empty_name}"
    existing_load_path = f"{NAMESPACE}/tables/{existing_name}"

    try:
        spark.sql(f"CREATE TABLE {existing} (id BIGINT, v BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO {existing} VALUES (1, 10)").collect()

        # 1. Empty REPLACE TABLE on existing table.
        start = vending_catalog.mark()
        spark.sql(f"REPLACE TABLE {existing} (id BIGINT, label STRING) USING iceberg").collect()
        assert (existing_load_path, 200, DELEGATION_VALUE) in _load_table_requests(vending_catalog, start)
        assert _load_credentials_requests(vending_catalog, start) == []
        assert spark.sql(f"SELECT id, label FROM {existing}").collect() == []
        spark.sql(f"INSERT INTO {existing} VALUES (2, 'after_empty_replace')").collect()
        assert [(r.id, r.label) for r in spark.sql(f"SELECT id, label FROM {existing}").collect()] == [
            (2, "after_empty_replace")
        ]

        # 2. RTAS (REPLACE TABLE ... AS SELECT) on existing table.
        start = vending_catalog.mark()
        spark.sql(f"REPLACE TABLE {existing} USING iceberg AS SELECT 10 AS id, 'rtas' AS label").collect()
        assert (existing_load_path, 200, DELEGATION_VALUE) in _load_table_requests(vending_catalog, start)
        assert _load_credentials_requests(vending_catalog, start) == []
        assert [(r.id, r.label) for r in spark.sql(f"SELECT id, label FROM {existing}").collect()] == [(10, "rtas")]

        # 3. CREATE OR REPLACE TABLE ... AS SELECT on existing table.
        start = vending_catalog.mark()
        spark.sql(
            f"CREATE OR REPLACE TABLE {existing} USING iceberg AS SELECT 20 AS id, 'cortas_existing' AS label"
        ).collect()
        assert (existing_load_path, 200, DELEGATION_VALUE) in _load_table_requests(vending_catalog, start)
        assert _load_credentials_requests(vending_catalog, start) == []
        assert [(r.id, r.label) for r in spark.sql(f"SELECT id, label FROM {existing}").collect()] == [
            (20, "cortas_existing")
        ]

        # 4. CREATE OR REPLACE TABLE ... AS SELECT on non-existent table (staged create) in fresh session.
        start = vending_catalog.mark()
        new_session.sql(
            f"CREATE OR REPLACE TABLE {staged} USING iceberg AS SELECT 30 AS id, 'staged' AS label"
        ).collect()
        assert _create_table_requests(vending_catalog, start) == [
            (f"{NAMESPACE}/tables", staged_name, True, 200, DELEGATION_VALUE)
        ]
        assert _load_credentials_requests(vending_catalog, start) == []
        assert [(r.id, r.label) for r in new_session.sql(f"SELECT id, label FROM {staged}").collect()] == [
            (30, "staged")
        ]

        # 5. Empty CREATE OR REPLACE TABLE on non-existent table (empty staged create).
        start = vending_catalog.mark()
        spark.sql(f"CREATE OR REPLACE TABLE {staged_empty} (id BIGINT) USING iceberg").collect()
        assert _create_table_requests(vending_catalog, start) == [
            (f"{NAMESPACE}/tables", staged_empty_name, True, 200, DELEGATION_VALUE)
        ]
        assert _load_credentials_requests(vending_catalog, start) == []
        spark.sql(f"INSERT INTO {staged_empty} VALUES (40)").collect()
        assert [r.id for r in spark.sql(f"SELECT id FROM {staged_empty}").collect()] == [40]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {existing}").collect()
        spark.sql(f"DROP TABLE IF EXISTS {staged}").collect()
        spark.sql(f"DROP TABLE IF EXISTS {staged_empty}").collect()


def test_branches_and_expire_snapshots_with_vended_credentials(
    spark: SparkSession,
    remote: str,
    new_session: SparkSession,
    vending_catalog: _VendingProxy,
) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}").collect()
    empty_branch_tbl = f"{NAMESPACE}.{_unique_name('empty_branch')}"
    branch_tbl = f"{NAMESPACE}.{_unique_name('branch')}"
    expire_tbl = f"{NAMESPACE}.{_unique_name('expire')}"

    try:
        # ALTER TABLE ... CREATE BRANCH on an empty table writes an empty manifest-list to S3;
        # executing it in a fresh session verifies AlterTable installs vended credentials on its own.
        spark.sql(f"CREATE TABLE {empty_branch_tbl} (id BIGINT) USING iceberg").collect()
        new_session.sql(f"ALTER TABLE {empty_branch_tbl} CREATE BRANCH empty_branch").collect()
        assert new_session.sql(f"SELECT * FROM {empty_branch_tbl} VERSION AS OF 'empty_branch'").collect() == []

        # Branch creation and branch writes on a populated table.
        spark.sql(f"CREATE TABLE {branch_tbl} (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO {branch_tbl} VALUES (1)").collect()
        spark.sql(f"ALTER TABLE {branch_tbl} CREATE BRANCH audit").collect()
        spark.sql(f"INSERT INTO {branch_tbl}.branch_audit VALUES (2)").collect()
        assert [r.id for r in spark.sql(f"SELECT id FROM {branch_tbl} ORDER BY id").collect()] == [1]
        assert [
            r.id for r in spark.sql(f"SELECT id FROM {branch_tbl} VERSION AS OF 'audit' ORDER BY id").collect()
        ] == [
            1,
            2,
        ]

        # CALL system.expire_snapshots deletes expired manifest files on S3 in a fresh session
        # with zero extra loadCredentials calls.
        spark.sql(f"CREATE TABLE {expire_tbl} (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO {expire_tbl} VALUES (1)").collect()
        spark.sql(f"INSERT INTO {expire_tbl} VALUES (2)").collect()
        assert spark.sql(f"SELECT count(*) AS n FROM {expire_tbl}.snapshots").first().n == 2

        with spark_session_factory(remote) as sessions:
            fresh = sessions.create()
            start = vending_catalog.mark()
            result = fresh.sql(
                f"CALL system.expire_snapshots('{expire_tbl}', older_than => TIMESTAMP '2099-01-01 00:00:00')"
            ).first()
            assert _load_credentials_requests(vending_catalog, start) == []
            assert result.deleted_manifest_lists_count >= 1
        assert spark.sql(f"SELECT count(*) AS n FROM {expire_tbl}.snapshots").first().n == 1
        assert [r.id for r in spark.sql(f"SELECT id FROM {expire_tbl} ORDER BY id").collect()] == [1, 2]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {empty_branch_tbl}").collect()
        spark.sql(f"DROP TABLE IF EXISTS {branch_tbl}").collect()
        spark.sql(f"DROP TABLE IF EXISTS {expire_tbl}").collect()


def test_legacy_config_vended_credentials_and_precedence(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
    sail_mode: str,
) -> None:
    ns = f"{NAMESPACE}_legacy"
    table_name = _unique_name("legacy")
    ctas_name = _unique_name("legacy_ctas")
    staged_name = _unique_name("legacy_staged")
    precedence_name = _unique_name("precedence")
    table = f"{ns}.{table_name}"
    ctas = f"{ns}.{ctas_name}"
    staged = f"{ns}.{staged_name}"
    precedence = f"{ns}.{precedence_name}"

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

            assert _load_credentials_requests(proxy, start) == []
            assert any(
                r.access_delegation == DELEGATION_VALUE and r.vended
                for r in proxy.records_since(start)
                if r.method == "POST" and r.path.endswith("/tables")
            )
            assert any(
                r.access_delegation == DELEGATION_VALUE and r.vended
                for r in proxy.records_since(start)
                if r.method == "GET" and "/tables/" in r.path
            )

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
            session.sql(f"DROP TABLE IF EXISTS {table}").collect()
            session.sql(f"DROP TABLE IF EXISTS {ctas}").collect()
            session.sql(f"DROP TABLE IF EXISTS {staged}").collect()
            session.sql(f"DROP TABLE IF EXISTS {precedence}").collect()


def test_multi_prefix_vended_credentials(
    spark: SparkSession,
    remote: str,
    vending_catalog: _VendingProxy,
) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}").collect()
    ext_name = _unique_name("multi_ext")
    sub_name = _unique_name("multi_sub")
    clamped_name = _unique_name("clamped")
    sibling_name = _unique_name("sibling")
    ext_table = f"{NAMESPACE}.{ext_name}"
    sub_table = f"{NAMESPACE}.{sub_name}"
    clamped_table = f"{NAMESPACE}.{clamped_name}"
    sibling_table = f"{NAMESPACE}.{sibling_name}"
    ext_data_prefix = f"s3://{_BUCKET}/vended_ext_{uuid.uuid4().hex[:8]}"

    try:
        # 1. Disjoint external data prefix (write.data.path outside table location).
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
        file_paths = [r.file_path for r in spark.sql(f"SELECT file_path FROM {ext_table}.files").collect()]
        assert file_paths
        assert all(path.startswith(f"{ext_data_prefix}/") for path in file_paths), file_paths

        # Flipping only the external prefix credential to invalid breaks data reads while
        # metadata reads under table_location still succeed.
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

        # 2. Longest-prefix routing across invalid ancestor, valid table root, and data/ sub-prefix.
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

        # Invalidating only the {location}/data sub-prefix keeps metadata reads working
        # while data reads fail (proving the sub-prefix overrides the table root).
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

        # 3. Ancestor prefix clamping: a broad s3://<bucket> credential for one table must
        # be clamped to that table's location and must not hijack an unvended sibling table.
        spark.sql(f"CREATE TABLE {clamped_table} (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO {clamped_table} VALUES (100)").collect()
        spark.sql(f"CREATE TABLE {sibling_table} (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO {sibling_table} VALUES (200)").collect()

        vending_catalog.set_policy(
            clamped_name,
            _TableVendPolicy(
                mode="storage_credentials",
                root_valid=True,
                root_prefix_override=f"s3://{_BUCKET}",
            ),
        )
        vending_catalog.set_policy(sibling_name, _TableVendPolicy(mode="none"))
        with spark_session_factory(remote) as sessions:
            fresh = sessions.create()
            assert [r.id for r in fresh.sql(f"SELECT id FROM {clamped_table}").collect()] == [100]
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh.sql(f"SELECT id FROM {sibling_table}").collect()
    finally:
        for name in (ext_name, sub_name, clamped_name, sibling_name):
            vending_catalog.clear_policy(name)
        spark.sql(f"DROP TABLE IF EXISTS {ext_table}").collect()
        spark.sql(f"DROP TABLE IF EXISTS {sub_table}").collect()
        spark.sql(f"DROP TABLE IF EXISTS {clamped_table}").collect()
        spark.sql(f"DROP TABLE IF EXISTS {sibling_table}").collect()


@pytest.mark.parametrize("endpoints_mode", ["advertised", "omitted", "absent_405"])
def test_credential_refresh_load_credentials_and_fallback(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
    sail_mode: str,
    endpoints_mode: EndpointsMode,
) -> None:
    ns = f"{NAMESPACE}_refresh"
    table_name = _unique_name(f"refresh_{endpoints_mode}")
    second_name = _unique_name(f"refresh2_{endpoints_mode}")
    table = f"{ns}.{table_name}"
    second = f"{ns}.{second_name}"
    load_path = f"{ns}/tables/{table_name}"
    creds_path = f"{ns}/tables/{table_name}/credentials"
    second_load_path = f"{ns}/tables/{second_name}"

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

            # First read succeeds before expiry without calling loadCredentials.
            start = proxy.mark()
            assert [r.id for r in reader.sql(f"SELECT id FROM {table} ORDER BY id").collect()] == [1, 2]
            assert _load_table_requests(proxy, start) == [(load_path, 200, DELEGATION_VALUE)]
            assert _load_credentials_requests(proxy, start) == []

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
                # Server without endpoints: tries loadCredentials once (405), then falls back to loadTable.
                assert _load_credentials_requests(proxy, start) == [(creds_path, 405)]
                assert _load_table_requests(proxy, start) == [
                    (load_path, 200, DELEGATION_VALUE),
                    (load_path, 200, DELEGATION_VALUE),
                ]

            # Third read and subsequent write use the refreshed 1-hour credential with no extra refresh.
            start = proxy.mark()
            assert [r.id for r in reader.sql(f"SELECT id FROM {table} ORDER BY id").collect()] == [1, 2]
            assert _load_credentials_requests(proxy, start) == []
            assert _load_table_requests(proxy, start) == [(load_path, 200, DELEGATION_VALUE)]

            reader.sql(f"INSERT INTO {table} VALUES (3)").collect()
            assert [r.id for r in reader.sql(f"SELECT id FROM {table} ORDER BY id").collect()] == [1, 2, 3]

            # When endpoints was absent and loadCredentials returned 405, Sail caches that it is
            # unsupported and skips /credentials on a second table's refresh.
            if endpoints_mode == "absent_405":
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
        finally:
            proxy.clear_policy(table_name)
            proxy.clear_policy(second_name)
            setup.sql(f"DROP TABLE IF EXISTS {table}").collect()
            setup.sql(f"DROP TABLE IF EXISTS {second}").collect()
