# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

"""Real Silo STS + Iceberg REST vended credentials integration tests.

Exercises Sail against real ``pgsty/silo`` (native AWS STS ``AssumeRole`` with
inline prefix-scoped IAM session policies, region enforcement, and HTTP audit
webhooks) and real ``apache/iceberg-rest-fixture:1.10.1`` (``ResolvingFileIO``):

- Non-default region (``MINIO_SITE_REGION=eu-west-1``) + ``s3.path-style-access=true``
  with real Silo STS (succeeds with ``eu-west-1``, fails closed with wrong region).
- Scheme aliases: ``s3://`` covered by ``s3a://`` prefix and ``s3n://`` covered by ``s3://`` prefix.
- Same-bucket vended (``vended/``) + ambient (``ambient/``) coexistence verified by audit.
- Real bucket-name case isolation on lowercase ``casebucket`` vs ``CaseBucket``.
- Multi-prefix ``expire_snapshots`` (``delete_stream``) across distinct STS keys.
- Deterministic ``OwnerGeneration`` barrier via ``s3_passthrough_proxy`` + real 409.
- Percent-encoded location isolation (``pct%20tbl`` vs sibling ``pct tbl``) under strict STS.
- ``local-cluster`` two-session isolation on identical S3 location via ``register_table``.
- ``local-cluster`` multi-owner shared prefix & shadowed-owner promotion/drop on workers.
- ``local-cluster`` in-place AKID rotation on shared workers (short TTL -> refresh).
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import threading
import time
import urllib.parse
import uuid
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, Any, Protocol

import boto3
import pytest
import requests
from botocore.exceptions import ClientError
from testcontainers.core.container import DockerContainer
from testcontainers.core.network import Network
from testcontainers.core.wait_strategies import HttpWaitStrategy, LogMessageWaitStrategy

from pysail.testing._dev.containers.cloud_storage import (
    S3PassthroughProxy,
    assume_silo_role,
    forward_http_request,
    read_request_body,
    s3_passthrough_proxy,
    serve_local_http,
)
from pysail.testing._dev.containers.silo_sts import (
    HOST_GATEWAY,
    SILO_ADMIN_PASSWORD,
    SILO_ADMIN_USER,
    SILO_ALIAS,
    SILO_IMAGE,
    SILO_INTERNAL_ENDPOINT,
    SILO_PORT,
    SILO_REGION,
    VENDED_ACCESS_DELEGATION,
    SiloAuditEvent,
    SiloStsService,
    published_host,
    pull_image,
    silo_sts_service,
)
from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.resources import resource
from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.iceberg._multicloud_helpers import (
    s3_bucket_and_prefix,
    split_rest_path,
)
from pysail.tests._dev.spark.catalog.iceberg.conftest import ACCESS_DELEGATION

if TYPE_CHECKING:
    from collections.abc import Generator, Iterator

pytestmark = pytest.mark.timeout(600)

_ICEBERG_REST_IMAGE = "apache/iceberg-rest-fixture:1.10.1"
_BUCKET = "icebergdata"
_CASE_BUCKET = "casebucket"
_LOAD_TABLE_ENDPOINT = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}"
_LOAD_CREDENTIALS_ENDPOINT = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials"
_STRIP_CONFIG_PREFIXES = ("s3.", "client.", "io-impl")
_SHORT_EXPIRY_MS = 2_000


class SiloVendResolver(Protocol):
    def __call__(
        self,
        namespace: str,
        table: str,
        location: str,
        *,
        is_refresh: bool,
    ) -> list[dict[str, Any]] | None: ...


def _unique_name(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:8]}"


def _sts_entry(
    prefix: str,
    sts: dict[str, Any],
    *,
    endpoint: str,
    region: str = SILO_REGION,
    path_style: bool = True,
    expires_ms: int | None = None,
) -> dict[str, Any]:
    return {
        "prefix": prefix,
        "config": {
            "s3.access-key-id": sts["access_key_id"],
            "s3.secret-access-key": sts["secret_access_key"],
            "s3.session-token": sts["session_token"],
            "s3.session-token-expires-at-ms": str(sts["expiration_ms"] if expires_ms is None else expires_ms),
            "s3.endpoint": endpoint,
            "client.region": region,
            "s3.path-style-access": "true" if path_style else "false",
        },
    }


def _bogus_s3_entry(prefix: str, *, endpoint: str, region: str = SILO_REGION) -> dict[str, Any]:
    return {
        "prefix": prefix,
        "config": {
            "s3.access-key-id": "AKIA-DECOY-INVALID",
            "s3.secret-access-key": "decoy-invalid-secret",
            "s3.session-token": "decoy-invalid-session-token",
            "s3.session-token-expires-at-ms": str(int(time.time() * 1000) + 3_600_000),
            "s3.endpoint": endpoint,
            "client.region": region,
            "s3.path-style-access": "true",
        },
    }


def _strip_s3_props(props: dict[str, Any]) -> None:
    for key in [k for k in props if k.startswith(_STRIP_CONFIG_PREFIXES)]:
        props.pop(key, None)


class _SiloVendingProxy:
    """Thin Iceberg REST vending proxy in front of real ``iceberg-rest-fixture:1.10.1``."""

    def __init__(self, url: str, target: str, default_resolver: SiloVendResolver) -> None:
        self.url = url
        self.target = target
        self._default_resolver = default_resolver
        self._lock = threading.Lock()
        self._table_resolvers: dict[tuple[str, str], SiloVendResolver] = {}
        self._table_locations: dict[tuple[str, str], str] = {}
        self._credentials_calls: list[tuple[str, str]] = []

    def set_table_resolver(self, namespace: str, table: str, resolver: SiloVendResolver) -> None:
        with self._lock:
            self._table_resolvers[(namespace, table)] = resolver

    def clear_table_resolver(self, namespace: str, table: str) -> None:
        with self._lock:
            self._table_resolvers.pop((namespace, table), None)

    def remember_location(self, namespace: str, table: str, location: str) -> None:
        with self._lock:
            self._table_locations[(namespace, table)] = location

    def record_credentials_call(self, namespace: str, table: str) -> None:
        with self._lock:
            self._credentials_calls.append((namespace, table))

    def credentials_calls(self) -> list[tuple[str, str]]:
        with self._lock:
            return list(self._credentials_calls)

    def clear_credentials_calls(self) -> None:
        with self._lock:
            self._credentials_calls.clear()

    def resolve_credentials(
        self, namespace: str, table: str, location: str, *, is_refresh: bool
    ) -> list[dict[str, Any]] | None:
        with self._lock:
            resolver = self._table_resolvers.get((namespace, table), self._default_resolver)
        return resolver(namespace, table, location, is_refresh=is_refresh)

    def fetch_raw_table(self, namespace: str, table: str) -> dict[str, Any]:
        quoted_ns = urllib.parse.quote(namespace, safe="")
        quoted_tbl = urllib.parse.quote(table, safe="")
        resp = requests.get(f"{self.target}/v1/namespaces/{quoted_ns}/tables/{quoted_tbl}", timeout=30)
        resp.raise_for_status()
        return resp.json()

    def resolve_location(self, namespace: str, table: str) -> str | None:
        with self._lock:
            loc = self._table_locations.get((namespace, table))
        if loc is not None:
            return loc
        quoted_ns = urllib.parse.quote(namespace, safe="")
        quoted_tbl = urllib.parse.quote(table, safe="")
        resp = requests.get(f"{self.target}/v1/namespaces/{quoted_ns}/tables/{quoted_tbl}", timeout=30)
        if resp.status_code != 200:
            return None
        loc = resp.json().get("metadata", {}).get("location")
        if isinstance(loc, str):
            self.remember_location(namespace, table, loc)
            return loc
        return None


@contextlib.contextmanager
def _silo_vending_proxy(target: str, default_resolver: SiloVendResolver) -> Iterator[_SiloVendingProxy]:
    proxy_holder: list[_SiloVendingProxy] = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args: object) -> None:
            pass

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
            parts = split_rest_path(self.path)
            delegation = self.headers.get(ACCESS_DELEGATION)

            if (
                self.command == "GET"
                and len(parts) == 6
                and parts[0] == "v1"
                and parts[1] == "namespaces"
                and parts[3] == "tables"
                and parts[5] == "credentials"
            ):
                ns, tbl = parts[2], parts[4]
                proxy.record_credentials_call(ns, tbl)
                loc = proxy.resolve_location(ns, tbl)
                if loc is None:
                    err = {
                        "error": {
                            "message": f"Table does not exist: {ns}.{tbl}",
                            "type": "NoSuchTableException",
                            "code": 404,
                        }
                    }
                    self._send_json(404, json.dumps(err).encode())
                    return
                creds = proxy.resolve_credentials(ns, tbl, loc, is_refresh=True) or []
                self._send_json(200, json.dumps({"storage-credentials": creds}).encode())
                return

            forward_headers = {"Content-Type": "application/json"}
            if delegation is not None:
                forward_headers[ACCESS_DELEGATION] = delegation
            resp = requests.request(
                self.command,
                target + self.path,
                data=body or None,
                headers=forward_headers,
                timeout=30,
            )

            content = resp.content
            if resp.status_code == 200 and content:
                if self.command == "GET" and parts == ["v1", "config"]:
                    payload = resp.json()
                    for section in ("defaults", "overrides"):
                        if isinstance(payload.get(section), dict):
                            _strip_s3_props(payload[section])
                    endpoints = list(payload.get("endpoints") or [])
                    if _LOAD_TABLE_ENDPOINT not in endpoints:
                        endpoints.append(_LOAD_TABLE_ENDPOINT)
                    if _LOAD_CREDENTIALS_ENDPOINT not in endpoints:
                        endpoints.append(_LOAD_CREDENTIALS_ENDPOINT)
                    payload["endpoints"] = endpoints
                    content = json.dumps(payload).encode()
                elif (
                    len(parts) in {4, 5}
                    and parts[0] == "v1"
                    and parts[1] == "namespaces"
                    and parts[3] == "tables"
                    and self.command in {"GET", "POST"}
                ):
                    ns = parts[2]
                    tbl = (
                        parts[4]
                        if len(parts) == 5
                        else (parsed_body.get("name") if isinstance(parsed_body, dict) else None)
                    )
                    if isinstance(tbl, str):
                        payload = resp.json()
                        if isinstance(payload.get("config"), dict):
                            _strip_s3_props(payload["config"])
                        loc = payload.get("metadata", {}).get("location")
                        if isinstance(loc, str):
                            proxy.remember_location(ns, tbl, loc)
                        if delegation == VENDED_ACCESS_DELEGATION and isinstance(loc, str):
                            creds = proxy.resolve_credentials(ns, tbl, loc, is_refresh=False)
                            if creds:
                                payload["storage-credentials"] = creds
                            else:
                                payload.pop("storage-credentials", None)
                        else:
                            payload.pop("storage-credentials", None)
                        content = json.dumps(payload).encode()

            self._send_json(resp.status_code, content, head_only=self.command == "HEAD")

        do_GET = _handle  # noqa: N815
        do_POST = _handle  # noqa: N815
        do_DELETE = _handle  # noqa: N815
        do_HEAD = _handle  # noqa: N815

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    proxy = _SiloVendingProxy(
        url=f"http://127.0.0.1:{server.server_port}",
        target=target,
        default_resolver=default_resolver,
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


@dataclass
class _SiloIcebergStack:
    silo: SiloStsService
    s3_proxy: S3PassthroughProxy
    catalog_proxy: _SiloVendingProxy


def _admin_s3_client(endpoint: str, *, region: str = SILO_REGION) -> Any:
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=SILO_ADMIN_USER,
        aws_secret_access_key=SILO_ADMIN_PASSWORD,
        region_name=region,
    )


def _parquet_access_keys(events: list[SiloAuditEvent], *, key_contains: str) -> set[str]:
    return {
        ev[3]
        for ev in events
        if ev[0] in {"PutObject", "GetObject"} and key_contains in ev[1] and ev[1].endswith(".parquet")
    }


def _wait_past_ms(deadline_ms: int) -> None:
    remaining = (deadline_ms + 300 - int(time.time() * 1000)) / 1000.0
    if remaining > 0:
        time.sleep(remaining)


@pytest.fixture(scope="module")
@resource(name="iceberg-silo-sts-stack", weight=10)
def silo_iceberg_stack() -> Generator[_SiloIcebergStack, None, None]:
    """Start Silo STS + audit webhook, s3_passthrough_proxy, Iceberg REST fixture, and vending proxy."""
    pull_image(_ICEBERG_REST_IMAGE)
    network = Network()
    network.create()
    try:
        with (
            silo_sts_service(network, bucket=_BUCKET) as silo,
            s3_passthrough_proxy(silo.host_endpoint) as s3_proxy,
        ):
            _admin_s3_client(silo.host_endpoint).create_bucket(Bucket=_CASE_BUCKET)

            rest = (
                DockerContainer(_ICEBERG_REST_IMAGE)
                .with_exposed_ports(8181)
                .with_env("AWS_ACCESS_KEY_ID", SILO_ADMIN_USER)
                .with_env("AWS_SECRET_ACCESS_KEY", SILO_ADMIN_PASSWORD)
                .with_env("AWS_REGION", SILO_REGION)
                .with_env("CATALOG_CATALOG__IMPL", "org.apache.iceberg.jdbc.JdbcCatalog")
                .with_env("CATALOG_URI", "jdbc:sqlite:file:/tmp/iceberg_rest_mode=memory")
                .with_env("CATALOG_WAREHOUSE", f"s3://{_BUCKET}/wh")
                .with_env("CATALOG_IO__IMPL", "org.apache.iceberg.io.ResolvingFileIO")
                .with_env("CATALOG_S3_ENDPOINT", SILO_INTERNAL_ENDPOINT)
                .with_env("CATALOG_S3_PATH__STYLE__ACCESS", "true")
                .with_network(network)
                .with_network_aliases("iceberg-rest-silo")
                .waiting_for(
                    LogMessageWaitStrategy("INFO org.eclipse.jetty.server.Server - Started ").with_startup_timeout(120)
                )
            )
            with rest:
                rest_endpoint = f"http://{published_host(rest)}:{rest.get_exposed_port(8181)}"

                def _default_resolver(
                    _ns: str, _tbl: str, location: str, *, is_refresh: bool
                ) -> list[dict[str, Any]] | None:
                    _ = is_refresh
                    bucket, key_prefix = s3_bucket_and_prefix(location)
                    sts = assume_silo_role(silo.host_endpoint, bucket, prefix=key_prefix)
                    return [_sts_entry(location, sts, endpoint=silo.host_endpoint)]

                with _silo_vending_proxy(rest_endpoint, _default_resolver) as catalog_proxy:
                    yield _SiloIcebergStack(silo=silo, s3_proxy=s3_proxy, catalog_proxy=catalog_proxy)
    finally:
        network.remove()


@contextlib.contextmanager
def _eu_west_silo_service(network: Network, *, bucket: str = _BUCKET) -> Iterator[SiloStsService]:
    """Start a Silo container with explicit ``MINIO_SITE_REGION=eu-west-1`` and audit webhook."""
    pull_image(SILO_IMAGE)
    eu_region = "eu-west-1"
    service_holder: list[SiloStsService] = []

    class AuditHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args: object) -> None:
            pass

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length) if length else b""
            if self.path == "/audit" and body and service_holder:
                service_holder[0].record_audit(json.loads(body))
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

    audit_server = ThreadingHTTPServer(("0.0.0.0", 0), AuditHandler)  # noqa: S104
    audit_thread = threading.Thread(target=audit_server.serve_forever, daemon=True)
    audit_thread.start()
    hook_url = f"http://{HOST_GATEWAY}:{audit_server.server_address[1]}"

    silo = (
        DockerContainer(SILO_IMAGE)
        .with_exposed_ports(SILO_PORT)
        .with_env("MINIO_ROOT_USER", SILO_ADMIN_USER)
        .with_env("MINIO_ROOT_PASSWORD", SILO_ADMIN_PASSWORD)
        .with_env("MINIO_SITE_REGION", eu_region)
        .with_env("MINIO_AUDIT_WEBHOOK_ENABLE_test", "on")
        .with_env("MINIO_AUDIT_WEBHOOK_ENDPOINT_test", f"{hook_url}/audit")
        .with_command("server /data")
        .with_network(network)
        .with_network_aliases(SILO_ALIAS)
        .with_kwargs(extra_hosts={HOST_GATEWAY: "host-gateway"})
        .waiting_for(HttpWaitStrategy(SILO_PORT, "/minio/health/ready").with_startup_timeout(120))
    )
    try:
        with silo:
            host_endpoint = f"http://{published_host(silo)}:{silo.get_exposed_port(SILO_PORT)}"
            s3 = _admin_s3_client(host_endpoint, region=eu_region)
            s3.create_bucket(Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": eu_region})
            assert s3.get_bucket_location(Bucket=bucket).get("LocationConstraint") == eu_region
            control_key = f"control/{uuid.uuid4().hex[:8]}.json"
            s3.put_object(Bucket=bucket, Key=control_key, Body=b'{"id": 1}\n')
            service = SiloStsService(
                host_endpoint=host_endpoint,
                internal_endpoint=SILO_INTERNAL_ENDPOINT,
                bucket=bucket,
                control_path=f"s3://{bucket}/{control_key}",
                region=eu_region,
            )
            service_holder.append(service)
            s3.head_object(Bucket=bucket, Key=control_key)
            deadline = time.monotonic() + 30
            while not service.has_audit_events() and time.monotonic() < deadline:
                time.sleep(0.5)
            if not service.has_audit_events():
                msg = f"Silo eu-west-1 cannot reach audit webhook at {hook_url}"
                if os.environ.get("CI"):
                    pytest.fail(msg)
                pytest.skip(msg)
            yield service
    finally:
        audit_server.shutdown()
        audit_server.server_close()
        audit_thread.join(timeout=5)


_SIGV4_CRED_RE = re.compile(r"Credential=([^/\s]+)/\d{8}/([^/\s]+)/s3/aws4_request")


@contextlib.contextmanager
def _region_enforcing_s3_proxy(
    upstream_endpoint: str,
    *,
    expected_region: str,
) -> Iterator[tuple[str, list[tuple[str, str, str]]]]:
    """Forward SigV4-signed S3 traffic to real Silo while enforcing AWS SigV4 credential-scope region.

    Silo sets ``LocationConstraint=eu-west-1`` under ``MINIO_SITE_REGION=eu-west-1`` but accepts
    requests signed with arbitrary regions on ``GetObject``. This thin pass-through proxy mirrors
    real AWS S3 region enforcement: requests signed for ``expected_region`` pass through untouched
    (preserving SigV4 headers verbatim) while mismatched regions receive HTTP 400
    ``AuthorizationHeaderMalformed``.
    """
    parsed = urllib.parse.urlsplit(upstream_endpoint)
    upstream_host = parsed.hostname or "127.0.0.1"
    upstream_port = parsed.port or 80
    observed: list[tuple[str, str, str]] = []
    lock = threading.Lock()

    class RegionHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args: object) -> None:
            pass

        def _forward(self) -> None:
            body = read_request_body(self)
            auth = self.headers.get("Authorization") or ""
            match = _SIGV4_CRED_RE.search(auth)
            signed_region = match.group(2) if match else ""
            with lock:
                observed.append((self.command, self.path, signed_region))

            if signed_region != expected_region:
                err_xml = (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    "<Error><Code>AuthorizationHeaderMalformed</Code>"
                    f"<Message>The authorization header is malformed; the region '{signed_region}' is wrong; "
                    f"expecting '{expected_region}'</Message>"
                    f"<Region>{expected_region}</Region></Error>"
                ).encode()
                self.send_response(400)
                self.send_header("Content-Type", "application/xml")
                self.send_header("x-amz-bucket-region", expected_region)
                self.send_header("Content-Length", str(len(err_xml)))
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(err_xml)
                return

            forward_http_request(self, upstream_host, upstream_port, body)

        do_GET = _forward  # noqa: N815
        do_PUT = _forward  # noqa: N815
        do_POST = _forward  # noqa: N815
        do_DELETE = _forward  # noqa: N815
        do_HEAD = _forward  # noqa: N815

    with serve_local_http(RegionHandler) as endpoint:
        yield endpoint, observed


@resource(name="iceberg-silo-eu-region", weight=10)
def test_silo_explicit_non_default_region_and_wrong_region_rejection() -> None:
    """Explicit ``eu-west-1`` region + ``s3.path-style-access=true`` with real Silo STS."""
    pull_image(_ICEBERG_REST_IMAGE)
    eu_region = "eu-west-1"
    ns = _unique_name("eu_ns")
    tbl = _unique_name("t_eu")

    network = Network()
    network.create()
    try:
        with (
            _eu_west_silo_service(network, bucket=_BUCKET) as silo_eu,
            _region_enforcing_s3_proxy(silo_eu.host_endpoint, expected_region=eu_region) as (
                region_proxy_endpoint,
                observed_sigv4,
            ),
        ):
            rest = (
                DockerContainer(_ICEBERG_REST_IMAGE)
                .with_exposed_ports(8181)
                .with_env("AWS_ACCESS_KEY_ID", SILO_ADMIN_USER)
                .with_env("AWS_SECRET_ACCESS_KEY", SILO_ADMIN_PASSWORD)
                .with_env("AWS_REGION", eu_region)
                .with_env("CATALOG_CATALOG__IMPL", "org.apache.iceberg.jdbc.JdbcCatalog")
                .with_env("CATALOG_URI", "jdbc:sqlite:file:/tmp/iceberg_rest_mode=memory")
                .with_env("CATALOG_WAREHOUSE", f"s3://{_BUCKET}/eu_wh")
                .with_env("CATALOG_IO__IMPL", "org.apache.iceberg.io.ResolvingFileIO")
                .with_env("CATALOG_S3_ENDPOINT", SILO_INTERNAL_ENDPOINT)
                .with_env("CATALOG_S3_PATH__STYLE__ACCESS", "true")
                .with_network(network)
                .with_network_aliases("iceberg-rest-eu")
                .waiting_for(
                    LogMessageWaitStrategy("INFO org.eclipse.jetty.server.Server - Started ").with_startup_timeout(120)
                )
            )
            with rest:
                rest_endpoint = f"http://{published_host(rest)}:{rest.get_exposed_port(8181)}"
                sts_eu = assume_silo_role(silo_eu.host_endpoint, _BUCKET, prefix="eu_wh", region=eu_region)
                vended_region = {"value": eu_region}

                def _resolver(_ns: str, _t: str, loc: str, *, is_refresh: bool) -> list[dict[str, Any]]:
                    _ = is_refresh
                    return [
                        _sts_entry(
                            loc,
                            sts_eu,
                            endpoint=region_proxy_endpoint,
                            region=vended_region["value"],
                            path_style=True,
                        )
                    ]

                with (
                    _silo_vending_proxy(rest_endpoint, _resolver) as proxy,
                    isolated_spark_connect_server(
                        mode="local",
                        envs={
                            "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                            "SAIL_CATALOG__LIST": (
                                f'[{{name="sail", type="iceberg-rest", uri="{proxy.url}", '
                                f'access_delegation="{VENDED_ACCESS_DELEGATION}"}}]'
                            ),
                        },
                    ) as server,
                    spark_session_factory(server.remote) as sessions,
                ):
                    spark = sessions.create()
                    spark.sql(f"CREATE NAMESPACE sail.{ns}").collect()
                    audit_mark = len(silo_eu.settled_audit_events())

                    spark.sql(f"CREATE TABLE sail.{ns}.{tbl} (id BIGINT) USING iceberg").collect()
                    spark.sql(f"INSERT INTO sail.{ns}.{tbl} VALUES (1), (2)").collect()
                    assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.{tbl} ORDER BY id").collect()] == [1, 2]

                    assert observed_sigv4, "expected S3 requests through region-enforcing proxy"
                    assert all(region == eu_region for _, _, region in observed_sigv4), observed_sigv4
                    assert all(path.startswith(f"/{_BUCKET}/") for _, path, _ in observed_sigv4), observed_sigv4

                    events = silo_eu.settled_audit_events()[audit_mark:]
                    keys = _parquet_access_keys(events, key_contains=f"/{tbl}/")
                    assert keys == {sts_eu["access_key_id"]}, (keys, events)

                    # Vending the exact same valid STS credentials with a wrong region (`us-west-2`) fails closed!
                    observed_sigv4.clear()
                    vended_region["value"] = "us-west-2"
                    fresh_wrong_region = sessions.create()
                    with pytest.raises(Exception, match=r"(?i)AuthorizationHeaderMalformed|region|400"):
                        fresh_wrong_region.sql(f"SELECT id FROM sail.{ns}.{tbl}").collect()
                    assert any(region == "us-west-2" for _, _, region in observed_sigv4), observed_sigv4
    finally:
        network.remove()


def test_s3_scheme_aliases_bucket_case_multi_prefix_delete_and_owner_generation(
    silo_iceberg_stack: _SiloIcebergStack,
) -> None:
    """Verify S3 scheme aliases, bucket case isolation, multi-prefix delete_stream, and OwnerGeneration barrier."""
    silo = silo_iceberg_stack.silo
    s3_proxy = silo_iceberg_stack.s3_proxy
    proxy = silo_iceberg_stack.catalog_proxy
    uid = uuid.uuid4().hex[:8]
    ns = f"silo_local_{uid}"

    # Distinct real STS keys for s3:// covered by s3a:// and s3n:// covered by s3://.
    t_s3_name = f"t_s3_by_s3a_{uid}"
    t_s3n_name = f"t_s3n_by_s3_{uid}"
    p_s3 = f"vended_alias/{uid}/s3_by_s3a"
    p_s3n = f"vended_alias/{uid}/s3n_by_s3"
    sts_s3 = assume_silo_role(silo.host_endpoint, _BUCKET, prefix=p_s3)
    sts_s3n = assume_silo_role(silo.host_endpoint, _BUCKET, prefix=p_s3n)
    assert sts_s3["access_key_id"] != sts_s3n["access_key_id"]
    proxy.set_table_resolver(
        ns,
        t_s3_name,
        lambda _n, _t, _loc, **_kw: [_sts_entry(f"s3a://{_BUCKET}/{p_s3}", sts_s3, endpoint=silo.host_endpoint)],
    )
    proxy.set_table_resolver(
        ns,
        t_s3n_name,
        lambda _n, _t, _loc, **_kw: [_sts_entry(f"s3://{_BUCKET}/{p_s3n}", sts_s3n, endpoint=silo.host_endpoint)],
    )

    # Real lowercase bucket `casebucket` on Silo.
    t_case_name = f"t_case_{uid}"
    p_case = f"wh/{uid}/t_case"
    sts_case = assume_silo_role(silo.host_endpoint, _CASE_BUCKET, prefix=p_case)
    proxy.set_table_resolver(
        ns,
        t_case_name,
        lambda _n, _t, _loc, **_kw: [
            _sts_entry(f"s3://{_CASE_BUCKET}/{p_case}", sts_case, endpoint=silo.host_endpoint)
        ],
    )

    # Multi-prefix table (`multi/root` + `ext-data`) with two distinct prefix-scoped Silo STS keys.
    t_multi_name = f"t_multi_{uid}"
    p_multi_root = f"multi/{uid}/root"
    p_ext_data = f"ext-data/{uid}"
    sts_meta = assume_silo_role(silo.host_endpoint, _BUCKET, prefix=p_multi_root)
    sts_data = assume_silo_role(silo.host_endpoint, _BUCKET, prefix=p_ext_data)
    assert sts_meta["access_key_id"] != sts_data["access_key_id"]
    proxy.set_table_resolver(
        ns,
        t_multi_name,
        lambda _n, _t, _loc, **_kw: [
            _bogus_s3_entry(f"s3://{_BUCKET}/multi/{uid}", endpoint=silo.host_endpoint),
            _sts_entry(f"s3://{_BUCKET}/{p_multi_root}", sts_meta, endpoint=silo.host_endpoint),
            _sts_entry(f"s3://{_BUCKET}/{p_ext_data}", sts_data, endpoint=silo.host_endpoint),
        ],
    )

    # OwnerGeneration barrier via s3_passthrough_proxy.
    t_gen_name = f"gen_race_{uid}"
    p_gen = f"gen_race/{uid}"
    gen_loc = f"s3://{_BUCKET}/{p_gen}"
    sts_gen1 = assume_silo_role(silo.host_endpoint, _BUCKET, prefix=p_gen)
    sts_gen2 = assume_silo_role(silo.host_endpoint, _BUCKET, prefix=p_gen)
    assert sts_gen1["access_key_id"] != sts_gen2["access_key_id"]
    proxy.set_table_resolver(
        ns,
        t_gen_name,
        lambda _n, _t, _loc, **_kw: [_sts_entry(gen_loc, sts_gen1, endpoint=s3_proxy.endpoint)],
    )

    catalog_list = (
        f'[{{name="sail", type="iceberg-rest", uri="{proxy.url}", access_delegation="{VENDED_ACCESS_DELEGATION}"}}]'
    )
    with (
        isolated_spark_connect_server(
            mode="local",
            envs={"SAIL_CATALOG__DEFAULT_CATALOG": "sail", "SAIL_CATALOG__LIST": catalog_list},
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        spark.sql(f"CREATE NAMESPACE sail.{ns}").collect()
        try:
            # Scheme aliases: s3:// covered by s3a:// and s3n:// covered by s3://.
            mark = len(silo.settled_audit_events())
            spark.sql(
                f"CREATE TABLE sail.{ns}.{t_s3_name} (id BIGINT) USING iceberg LOCATION 's3://{_BUCKET}/{p_s3}'"
            ).collect()
            spark.sql(
                f"CREATE TABLE sail.{ns}.{t_s3n_name} (id BIGINT) USING iceberg LOCATION 's3n://{_BUCKET}/{p_s3n}'"
            ).collect()
            spark.sql(f"INSERT INTO sail.{ns}.{t_s3_name} VALUES (1)").collect()
            spark.sql(f"INSERT INTO sail.{ns}.{t_s3n_name} VALUES (2)").collect()
            assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.{t_s3_name}").collect()] == [1]
            assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.{t_s3n_name}").collect()] == [2]
            alias_events = silo.settled_audit_events()[mark:]
            assert _parquet_access_keys(alias_events, key_contains=f"{p_s3}/") == {sts_s3["access_key_id"]}, (
                alias_events
            )
            assert _parquet_access_keys(alias_events, key_contains=f"{p_s3n}/") == {sts_s3n["access_key_id"]}, (
                alias_events
            )

            # Bucket case isolation on lowercase bucket `casebucket`.
            spark.sql(
                f"CREATE TABLE sail.{ns}.{t_case_name} (id BIGINT) USING iceberg "
                f"LOCATION 's3://{_CASE_BUCKET}/{p_case}'"
            ).collect()
            spark.sql(f"INSERT INTO sail.{ns}.{t_case_name} VALUES (4), (5)").collect()

            # (i) Valid Silo STS cred vended ONLY for `s3://CaseBucket/...` MUST fail closed!
            proxy.set_table_resolver(
                ns,
                t_case_name,
                lambda _n, _t, _loc, **_kw: [
                    _sts_entry(f"s3://CaseBucket/{p_case}", sts_case, endpoint=silo.host_endpoint)
                ],
            )
            fresh_case_denied = sessions.create()
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh_case_denied.sql(f"SELECT id FROM sail.{ns}.{t_case_name}").collect()

            # (ii) Valid Silo STS cred for `s3://casebucket/...` + invalid decoy for `s3://CaseBucket/...` succeeds!
            proxy.set_table_resolver(
                ns,
                t_case_name,
                lambda _n, _t, _loc, **_kw: [
                    _bogus_s3_entry(f"s3://CaseBucket/{p_case}", endpoint=silo.host_endpoint),
                    _sts_entry(f"s3://{_CASE_BUCKET}/{p_case}", sts_case, endpoint=silo.host_endpoint),
                ],
            )
            fresh_case_ok = sessions.create()
            assert [
                r.id for r in fresh_case_ok.sql(f"SELECT id FROM sail.{ns}.{t_case_name} ORDER BY id").collect()
            ] == [
                4,
                5,
            ]
            fresh_case_ok.sql(f"INSERT INTO sail.{ns}.{t_case_name} VALUES (6)").collect()
            assert [
                r.id for r in fresh_case_ok.sql(f"SELECT id FROM sail.{ns}.{t_case_name} ORDER BY id").collect()
            ] == [
                4,
                5,
                6,
            ]

            # Multi-prefix expire_snapshots (delete_stream across distinct STS keys).
            multi_mark = len(silo.settled_audit_events())
            spark.sql(
                f"CREATE TABLE sail.{ns}.{t_multi_name} (id BIGINT) USING iceberg "
                f"LOCATION 's3://{_BUCKET}/{p_multi_root}' "
                f"TBLPROPERTIES ('write.data.path'='s3://{_BUCKET}/{p_ext_data}')"
            ).collect()
            spark.sql(f"INSERT INTO sail.{ns}.{t_multi_name} VALUES (1)").collect()
            spark.sql(f"INSERT OVERWRITE sail.{ns}.{t_multi_name} VALUES (2)").collect()

            fresh_br = sessions.create()
            fresh_br.sql(f"ALTER TABLE sail.{ns}.{t_multi_name} CREATE BRANCH ext_br").collect()
            fresh_br.sql(f"INSERT INTO sail.{ns}.{t_multi_name} VALUES (3)").collect()
            assert [r.id for r in fresh_br.sql(f"SELECT id FROM sail.{ns}.{t_multi_name} ORDER BY id").collect()] == [
                2,
                3,
            ]
            fresh_br.sql(f"ALTER TABLE sail.{ns}.{t_multi_name} DROP BRANCH ext_br").collect()

            pre_del_events = silo.settled_audit_events()[multi_mark:]
            assert _parquet_access_keys(pre_del_events, key_contains=f"{p_ext_data}/") == {sts_data["access_key_id"]}, (
                pre_del_events
            )

            del_mark = len(silo.settled_audit_events())
            fresh_br.sql(
                f"CALL sail.system.expire_snapshots(table => '{ns}.{t_multi_name}', "
                "older_than => TIMESTAMP '2099-01-01 00:00:00', retain_last => 1)"
            ).collect()
            del_events = [ev for ev in silo.settled_audit_events()[del_mark:] if "Delete" in ev[0]]
            assert del_events, "expected expire_snapshots to emit S3 DeleteObject/DeleteMultipleObjects audit events"
            assert any(ev[3] == sts_data["access_key_id"] for ev in del_events), (
                f"expected ext-data delete with {sts_data['access_key_id']!r}, got {del_events}"
            )
            assert all(ev[3] != SILO_ADMIN_USER for ev in del_events), del_events

            # Deterministic OwnerGeneration barrier via s3_passthrough_proxy.
            entered = threading.Event()
            release = threading.Event()

            def _pause_first_data_put(_m: str, _b: str, _k: str, _body: bytes) -> None:
                entered.set()
                release.wait(timeout=30.0)

            s3_proxy.clear_hooks()
            s3_proxy.add_before_forward(
                lambda m, b, k: m in {"PUT", "POST"} and b == _BUCKET and k.startswith(f"{p_gen}/data/"),
                _pause_first_data_put,
            )
            stale_error: list[BaseException] = []

            def _run_stale_ctas() -> None:
                try:
                    spark.sql(
                        f"CREATE TABLE sail.{ns}.{t_gen_name} USING iceberg LOCATION '{gen_loc}' AS SELECT 1 AS id"
                    ).collect()
                except BaseException as exc:  # noqa: BLE001
                    stale_error.append(exc)

            t_stale = threading.Thread(target=_run_stale_ctas, daemon=True)
            t_stale.start()
            try:
                assert entered.wait(timeout=30.0), "expected stale CTAS to pause on first S3 data write"

                # While stale CTAS is paused mid-write, install gen2 (`sts_gen2`) on the SAME session!
                proxy.set_table_resolver(
                    ns,
                    t_gen_name,
                    lambda _n, _t, _loc, **_kw: [_sts_entry(gen_loc, sts_gen2, endpoint=s3_proxy.endpoint)],
                )
                spark.sql(
                    f"CREATE TABLE sail.{ns}.{t_gen_name} (id BIGINT) USING iceberg LOCATION '{gen_loc}'"
                ).collect()
                spark.sql(f"INSERT INTO sail.{ns}.{t_gen_name} VALUES (99)").collect()
            finally:
                release.set()
                t_stale.join(timeout=30.0)
                s3_proxy.clear_hooks()

            assert stale_error, "expected paused stale CTAS to fail with real 409 Conflict from iceberg-rest-fixture"

            # Newer generation's route (`sts_gen2`) MUST remain intact in the session!
            probe_key = f"{p_gen}/probe_gen2.json"
            _admin_s3_client(silo.host_endpoint).put_object(Bucket=_BUCKET, Key=probe_key, Body=b'{"gen": 2}\n')
            probe_mark = len(silo.settled_audit_events())
            assert spark.read.json(f"{gen_loc}/probe_gen2.json").collect()[0].gen == 2
            probe_events = [
                ev for ev in silo.settled_audit_events()[probe_mark:] if ev[0] == "GetObject" and ev[1] == probe_key
            ]
            assert probe_events, probe_events
            assert all(ev[3] == sts_gen2["access_key_id"] for ev in probe_events), probe_events
        finally:
            for name in (t_s3_name, t_s3n_name, t_case_name, t_multi_name, t_gen_name):
                proxy.clear_table_resolver(ns, name)
            spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE").collect()


def test_same_bucket_vended_and_ambient_coexistence(
    silo_iceberg_stack: _SiloIcebergStack,
) -> None:
    """Same-bucket vended (``vended/``) and ambient (``ambient/``) coexistence verified by Silo audit webhook."""
    silo = silo_iceberg_stack.silo
    proxy = silo_iceberg_stack.catalog_proxy
    uid = uuid.uuid4().hex[:8]
    ns = f"coexist_{uid}"
    t_vended_name = f"t_vended_{uid}"
    t_ambient_name = f"t_ambient_{uid}"
    p_vended = f"vended/{uid}"
    p_ambient = f"ambient/{uid}"

    sts_vended = assume_silo_role(silo.host_endpoint, _BUCKET, prefix=p_vended)
    proxy.set_table_resolver(
        ns,
        t_vended_name,
        lambda _n, _t, loc, **_kw: [_sts_entry(loc, sts_vended, endpoint=silo.host_endpoint)],
    )
    # Decline vending for `t_ambient` so Sail uses ambient static `storeadmin` credentials.
    proxy.set_table_resolver(ns, t_ambient_name, lambda _n, _t, _loc, **_kw: None)

    catalog_list = (
        f'[{{name="sail", type="iceberg-rest", uri="{proxy.url}", access_delegation="{VENDED_ACCESS_DELEGATION}"}}]'
    )
    with (
        isolated_spark_connect_server(
            mode="local",
            envs={
                "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                "SAIL_CATALOG__LIST": catalog_list,
                "AWS_ACCESS_KEY_ID": SILO_ADMIN_USER,
                "AWS_SECRET_ACCESS_KEY": SILO_ADMIN_PASSWORD,
                "AWS_REGION": SILO_REGION,
                "AWS_ENDPOINT_URL": silo.host_endpoint,
                "AWS_ALLOW_HTTP": "true",
                "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
            },
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        spark.sql(f"CREATE NAMESPACE sail.{ns}").collect()
        try:
            mark = len(silo.settled_audit_events())
            spark.sql(
                f"CREATE TABLE sail.{ns}.{t_vended_name} (id BIGINT) USING iceberg LOCATION 's3://{_BUCKET}/{p_vended}'"
            ).collect()
            spark.sql(
                f"CREATE TABLE sail.{ns}.{t_ambient_name} (id BIGINT) USING iceberg LOCATION 's3://{_BUCKET}/{p_ambient}'"
            ).collect()
            spark.sql(f"INSERT INTO sail.{ns}.{t_vended_name} VALUES (1), (2)").collect()
            spark.sql(f"INSERT INTO sail.{ns}.{t_ambient_name} VALUES (3), (4)").collect()
            assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.{t_vended_name} ORDER BY id").collect()] == [
                1,
                2,
            ]
            assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.{t_ambient_name} ORDER BY id").collect()] == [
                3,
                4,
            ]

            events = silo.settled_audit_events()[mark:]
            vended_keys = _parquet_access_keys(events, key_contains=f"{p_vended}/")
            ambient_keys = _parquet_access_keys(events, key_contains=f"{p_ambient}/")
            assert vended_keys == {sts_vended["access_key_id"]}, (vended_keys, events)
            assert ambient_keys == {SILO_ADMIN_USER}, (ambient_keys, events)
        finally:
            proxy.clear_table_resolver(ns, t_vended_name)
            proxy.clear_table_resolver(ns, t_ambient_name)
            spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE").collect()


def test_local_cluster_two_session_isolation_shadowed_owners_and_akid_rotation(
    silo_iceberg_stack: _SiloIcebergStack,
) -> None:
    """Verify two-session isolation, shadowed owners, and in-place AKID rotation on shared workers."""
    silo = silo_iceberg_stack.silo
    proxy = silo_iceberg_stack.catalog_proxy
    uid = uuid.uuid4().hex[:8]
    ns = f"silo_cl_{uid}"

    # Two distinct real Silo STS keys for the exact same S3 location across two sessions.
    t_sess_a = f"t_two_sess_a_{uid}"
    t_sess_b = f"t_two_sess_b_{uid}"
    p_two_sess = f"two_sess/{uid}"
    two_sess_loc = f"s3://{_BUCKET}/{p_two_sess}"
    sts_a = assume_silo_role(silo.host_endpoint, _BUCKET, prefix=p_two_sess)
    sts_b = assume_silo_role(silo.host_endpoint, _BUCKET, prefix=p_two_sess)
    assert sts_a["access_key_id"] != sts_b["access_key_id"]
    proxy.set_table_resolver(
        ns,
        t_sess_a,
        lambda _n, _t, _loc, **_kw: [_sts_entry(two_sess_loc, sts_a, endpoint=silo.host_endpoint)],
    )
    proxy.set_table_resolver(
        ns,
        t_sess_b,
        lambda _n, _t, _loc, **_kw: [_sts_entry(two_sess_loc, sts_b, endpoint=silo.host_endpoint)],
    )

    # Two owners sharing exact same prefix in a single session on shared workers.
    t_own_1 = f"t_own_1_{uid}"
    t_own_2 = f"t_own_2_{uid}"
    p_shared = f"shared_owner/{uid}"
    shared_loc = f"s3://{_BUCKET}/{p_shared}"
    sts_own_1 = assume_silo_role(silo.host_endpoint, _BUCKET, prefix=p_shared)
    sts_own_2 = assume_silo_role(silo.host_endpoint, _BUCKET, prefix=p_shared)
    assert sts_own_1["access_key_id"] != sts_own_2["access_key_id"]
    proxy.set_table_resolver(
        ns,
        t_own_1,
        lambda _n, _t, _loc, **_kw: [_sts_entry(shared_loc, sts_own_1, endpoint=silo.host_endpoint)],
    )
    proxy.set_table_resolver(
        ns,
        t_own_2,
        lambda _n, _t, _loc, **_kw: [_sts_entry(shared_loc, sts_own_2, endpoint=silo.host_endpoint)],
    )

    # Short-TTL STS key #1 -> /credentials refresh -> STS key #2 on shared workers.
    t_rot = f"t_rot_{uid}"
    p_rot = f"rot/{uid}"
    rot_loc = f"s3://{_BUCKET}/{p_rot}"
    sts_rot_1 = assume_silo_role(silo.host_endpoint, _BUCKET, prefix=p_rot)
    sts_rot_2 = assume_silo_role(silo.host_endpoint, _BUCKET, prefix=p_rot)
    assert sts_rot_1["access_key_id"] != sts_rot_2["access_key_id"]

    catalog_list = (
        f'[{{name="sail", type="iceberg-rest", uri="{proxy.url}", access_delegation="{VENDED_ACCESS_DELEGATION}"}}]'
    )
    with (
        isolated_spark_connect_server(
            mode="local-cluster",
            envs={
                "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                "SAIL_CATALOG__LIST": catalog_list,
                "SAIL_CLUSTER__WORKER_INITIAL_COUNT": "2",
            },
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        spark.sql(f"CREATE NAMESPACE sail.{ns}").collect()
        try:
            # Two-session isolation on exact same S3 location on shared workers.
            spark.sql(
                f"CREATE TABLE sail.{ns}.{t_sess_a} (id BIGINT) USING iceberg LOCATION '{two_sess_loc}'"
            ).collect()
            spark.sql(f"INSERT INTO sail.{ns}.{t_sess_a} VALUES (11), (22)").collect()
            two_meta = proxy.fetch_raw_table(ns, t_sess_a)["metadata-location"]
            spark.sql(
                f"CALL sail.system.register_table(table => 'sail.{ns}.{t_sess_b}', metadata_file => '{two_meta}')"
            ).collect()

            sess_a = sessions.create()
            sess_b = sessions.create()

            mark = len(silo.settled_audit_events())
            assert [r.id for r in sess_a.sql(f"SELECT id FROM sail.{ns}.{t_sess_a} ORDER BY id").collect()] == [11, 22]
            assert _parquet_access_keys(silo.settled_audit_events()[mark:], key_contains=f"{p_two_sess}/") == {
                sts_a["access_key_id"]
            }

            mark = len(silo.settled_audit_events())
            assert [r.id for r in sess_b.sql(f"SELECT id FROM sail.{ns}.{t_sess_b} ORDER BY id").collect()] == [11, 22]
            assert _parquet_access_keys(silo.settled_audit_events()[mark:], key_contains=f"{p_two_sess}/") == {
                sts_b["access_key_id"]
            }

            # Re-querying sess_a MUST still use sts_a (never clobbered by sess_b on shared workers!).
            mark = len(silo.settled_audit_events())
            assert [r.id for r in sess_a.sql(f"SELECT id FROM sail.{ns}.{t_sess_a} ORDER BY id").collect()] == [11, 22]
            assert _parquet_access_keys(silo.settled_audit_events()[mark:], key_contains=f"{p_two_sess}/") == {
                sts_a["access_key_id"]
            }

            # Multi-owner shared prefix and shadowed-owner promotion/drop on workers.
            spark.sql(f"CREATE TABLE sail.{ns}.{t_own_1} (id BIGINT) USING iceberg LOCATION '{shared_loc}'").collect()
            spark.sql(f"INSERT INTO sail.{ns}.{t_own_1} VALUES (55), (66)").collect()
            own_meta = proxy.fetch_raw_table(ns, t_own_1)["metadata-location"]
            spark.sql(
                f"CALL sail.system.register_table(table => 'sail.{ns}.{t_own_2}', metadata_file => '{own_meta}')"
            ).collect()

            sh_sess = sessions.create()
            mark = len(silo.settled_audit_events())
            assert [r.id for r in sh_sess.sql(f"SELECT id FROM sail.{ns}.{t_own_1} ORDER BY id").collect()] == [55, 66]
            assert _parquet_access_keys(silo.settled_audit_events()[mark:], key_contains=f"{p_shared}/") == {
                sts_own_1["access_key_id"]
            }

            mark = len(silo.settled_audit_events())
            assert [r.id for r in sh_sess.sql(f"SELECT id FROM sail.{ns}.{t_own_2} ORDER BY id").collect()] == [55, 66]
            assert _parquet_access_keys(silo.settled_audit_events()[mark:], key_contains=f"{p_shared}/") == {
                sts_own_2["access_key_id"]
            }

            # Reloading shadowed owner 1 promotes sts_own_1 back on workers!
            mark = len(silo.settled_audit_events())
            assert [r.id for r in sh_sess.sql(f"SELECT id FROM sail.{ns}.{t_own_1} ORDER BY id").collect()] == [55, 66]
            assert _parquet_access_keys(silo.settled_audit_events()[mark:], key_contains=f"{p_shared}/") == {
                sts_own_1["access_key_id"]
            }

            # Dropping owner 1 leaves owner 2 (`sts_own_2`) active on workers!
            sh_sess.sql(f"DROP TABLE sail.{ns}.{t_own_1}").collect()
            mark = len(silo.settled_audit_events())
            assert [r.id for r in sh_sess.sql(f"SELECT id FROM sail.{ns}.{t_own_2} ORDER BY id").collect()] == [55, 66]
            assert _parquet_access_keys(silo.settled_audit_events()[mark:], key_contains=f"{p_shared}/") == {
                sts_own_2["access_key_id"]
            }

            # In-place AKID rotation on shared workers (key #1 -> short TTL -> key #2).
            spark.sql(f"CREATE TABLE sail.{ns}.{t_rot} (id BIGINT) USING iceberg LOCATION '{rot_loc}'").collect()
            spark.sql(f"INSERT INTO sail.{ns}.{t_rot} VALUES (88), (89)").collect()

            rot_state: dict[str, int | None] = {"stamped_exp": None}

            def _rot_resolver(_n: str, _t: str, loc: str, *, is_refresh: bool) -> list[dict[str, Any]]:
                if is_refresh:
                    return [_sts_entry(loc, sts_rot_2, endpoint=silo.host_endpoint)]
                if rot_state["stamped_exp"] is None:
                    rot_state["stamped_exp"] = int(time.time() * 1000) + _SHORT_EXPIRY_MS
                return [
                    _sts_entry(
                        loc,
                        sts_rot_1,
                        endpoint=silo.host_endpoint,
                        expires_ms=rot_state["stamped_exp"],
                    )
                ]

            proxy.set_table_resolver(ns, t_rot, _rot_resolver)
            proxy.clear_credentials_calls()
            rot_sess = sessions.create()

            mark = len(silo.settled_audit_events())
            assert [r.id for r in rot_sess.sql(f"SELECT id FROM sail.{ns}.{t_rot} ORDER BY id").collect()] == [88, 89]
            assert _parquet_access_keys(silo.settled_audit_events()[mark:], key_contains=f"{p_rot}/") == {
                sts_rot_1["access_key_id"]
            }

            assert rot_state["stamped_exp"] is not None
            _wait_past_ms(rot_state["stamped_exp"])

            mark = len(silo.settled_audit_events())
            assert [r.id for r in rot_sess.sql(f"SELECT id FROM sail.{ns}.{t_rot} ORDER BY id").collect()] == [88, 89]
            assert (ns, t_rot) in proxy.credentials_calls(), proxy.credentials_calls()
            assert _parquet_access_keys(silo.settled_audit_events()[mark:], key_contains=f"{p_rot}/") == {
                sts_rot_2["access_key_id"]
            }
        finally:
            for name in (t_sess_a, t_sess_b, t_own_1, t_own_2, t_rot):
                proxy.clear_table_resolver(ns, name)
            spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE").collect()


def test_percent_encoded_location_isolation_and_strict_sts_scope(
    silo_iceberg_stack: _SiloIcebergStack,
) -> None:
    """Verify ``pct%20tbl`` never collides with sibling ``pct tbl`` and succeeds under strict ``pct%20tbl/*`` STS."""
    silo = silo_iceberg_stack.silo
    proxy = silo_iceberg_stack.catalog_proxy
    uid = uuid.uuid4().hex[:8]
    ns = f"pct_iso_{uid}"
    base_dir = f"pct_iso/{uid}"
    p_seed = f"{base_dir}/seed_tmp"
    p_pct = f"{base_dir}/pct%20tbl"
    p_space = f"{base_dir}/pct tbl"
    p_ctas = f"{base_dir}/pct%20ctas"

    seed_loc = f"s3://{_BUCKET}/{p_seed}"
    pct_loc = f"s3://{_BUCKET}/{p_pct}"
    ctas_loc = f"s3://{_BUCKET}/{p_ctas}"

    t_seed_name = f"t_seed_{uid}"
    t_pct_name = f"t_pct_{uid}"
    t_ctas_name = f"t_ctas_{uid}"

    sts_broad = assume_silo_role(silo.host_endpoint, _BUCKET, prefix=base_dir)
    sts_pct = assume_silo_role(silo.host_endpoint, _BUCKET, prefix=p_pct)
    sts_ctas = assume_silo_role(silo.host_endpoint, _BUCKET, prefix=p_ctas)
    assert len({sts_broad["access_key_id"], sts_pct["access_key_id"], sts_ctas["access_key_id"]}) == 3

    # Confirm the strictly scoped STS credential returns 403 when listing the decoded sibling `pct tbl/metadata/`.
    pct_s3 = boto3.client(
        "s3",
        endpoint_url=silo.host_endpoint,
        aws_access_key_id=sts_pct["access_key_id"],
        aws_secret_access_key=sts_pct["secret_access_key"],
        aws_session_token=sts_pct["session_token"],
        region_name=SILO_REGION,
    )
    with pytest.raises(ClientError) as denied_exc:
        pct_s3.list_objects_v2(Bucket=_BUCKET, Prefix=f"{p_space}/metadata/")
    assert denied_exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 403

    proxy.set_table_resolver(
        ns,
        t_seed_name,
        lambda _n, _t, _loc, **_kw: [_sts_entry(seed_loc, sts_broad, endpoint=silo.host_endpoint)],
    )
    proxy.set_table_resolver(
        ns,
        t_pct_name,
        lambda _n, _t, _loc, **_kw: [_sts_entry(pct_loc, sts_pct, endpoint=silo.host_endpoint)],
    )
    proxy.set_table_resolver(
        ns,
        t_ctas_name,
        lambda _n, _t, _loc, **_kw: [_sts_entry(ctas_loc, sts_ctas, endpoint=silo.host_endpoint)],
    )

    catalog_list = (
        f'[{{name="sail", type="iceberg-rest", uri="{proxy.url}", access_delegation="{VENDED_ACCESS_DELEGATION}"}}]'
    )
    admin_s3 = _admin_s3_client(silo.host_endpoint)
    with (
        isolated_spark_connect_server(
            mode="local",
            envs={"SAIL_CATALOG__DEFAULT_CATALOG": "sail", "SAIL_CATALOG__LIST": catalog_list},
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        spark.sql(f"CREATE NAMESPACE sail.{ns}").collect()
        try:
            # Plant a real Iceberg metadata file (higher version v99 with row 999) under sibling `pct tbl/metadata/`.
            spark.sql(f"CREATE TABLE sail.{ns}.{t_seed_name} (id BIGINT) USING iceberg LOCATION '{seed_loc}'").collect()
            spark.sql(f"INSERT INTO sail.{ns}.{t_seed_name} VALUES (999)").collect()
            seed_meta_loc = proxy.fetch_raw_table(ns, t_seed_name)["metadata-location"]
            _, seed_meta_key = s3_bucket_and_prefix(seed_meta_loc)
            seed_meta_bytes = admin_s3.get_object(Bucket=_BUCKET, Key=seed_meta_key)["Body"].read()
            admin_s3.put_object(Bucket=_BUCKET, Key=f"{p_space}/metadata/v99.metadata.json", Body=seed_meta_bytes)
            admin_s3.put_object(Bucket=_BUCKET, Key=f"{p_space}/metadata/version-hint.text", Body=b"99")

            # 1. Strictly scoped STS (`pct%20tbl/*` and `pct%20ctas/*`): creating, appending, reading, and
            # direct Iceberg path load succeed without touching sibling `pct tbl/metadata/` (which returns 403).
            strict_sess = sessions.create()
            mark = len(silo.settled_audit_events())
            strict_sess.sql(
                f"CREATE TABLE sail.{ns}.{t_pct_name} (id BIGINT) USING iceberg LOCATION '{pct_loc}'"
            ).collect()
            strict_sess.sql(f"INSERT INTO sail.{ns}.{t_pct_name} VALUES (10)").collect()
            strict_sess.sql(f"INSERT INTO sail.{ns}.{t_pct_name} VALUES (20)").collect()
            assert [r.id for r in strict_sess.sql(f"SELECT id FROM sail.{ns}.{t_pct_name} ORDER BY id").collect()] == [
                10,
                20,
            ]
            assert [r.id for r in strict_sess.read.format("iceberg").load(pct_loc).orderBy("id").collect()] == [10, 20]

            strict_sess.sql(
                f"CREATE TABLE sail.{ns}.{t_ctas_name} USING iceberg LOCATION '{ctas_loc}' "
                "AS SELECT CAST(30 AS BIGINT) AS id"
            ).collect()
            assert [r.id for r in strict_sess.sql(f"SELECT id FROM sail.{ns}.{t_ctas_name}").collect()] == [30]

            strict_events = silo.settled_audit_events()[mark:]
            assert _parquet_access_keys(strict_events, key_contains=f"{p_pct}/") == {sts_pct["access_key_id"]}, (
                strict_events
            )
            assert _parquet_access_keys(strict_events, key_contains=f"{p_ctas}/") == {sts_ctas["access_key_id"]}, (
                strict_events
            )
            sibling_hits = [
                ev
                for ev in strict_events
                if ev[3] in {sts_pct["access_key_id"], sts_ctas["access_key_id"]} and p_space in ev[1]
            ]
            assert not sibling_hits, sibling_hits

            # 2. Even under broad STS covering both `pct%20tbl` and `pct tbl`, reads and appends on `pct%20tbl`
            # never collide with the higher-version sibling `pct tbl/metadata/v99.metadata.json` (row 999).
            proxy.set_table_resolver(
                ns,
                t_pct_name,
                lambda _n, _t, _loc, **_kw: [_sts_entry(pct_loc, sts_broad, endpoint=silo.host_endpoint)],
            )
            broad_sess = sessions.create()
            assert [r.id for r in broad_sess.sql(f"SELECT id FROM sail.{ns}.{t_pct_name} ORDER BY id").collect()] == [
                10,
                20,
            ]
            broad_sess.sql(f"INSERT INTO sail.{ns}.{t_pct_name} VALUES (25)").collect()
            assert [r.id for r in broad_sess.read.format("iceberg").load(pct_loc).orderBy("id").collect()] == [
                10,
                20,
                25,
            ]
            broad_sess.createDataFrame([(26,)], "id LONG").write.format("iceberg").mode("append").save(pct_loc)
            assert [r.id for r in broad_sess.read.format("iceberg").load(pct_loc).orderBy("id").collect()] == [
                10,
                20,
                25,
                26,
            ]
            sibling_keys = [
                obj["Key"]
                for obj in admin_s3.list_objects_v2(Bucket=_BUCKET, Prefix=f"{p_space}/metadata/").get("Contents", [])
            ]
            assert sorted(sibling_keys) == [
                f"{p_space}/metadata/v99.metadata.json",
                f"{p_space}/metadata/version-hint.text",
            ]
        finally:
            for name in (t_seed_name, t_pct_name, t_ctas_name):
                proxy.clear_table_resolver(ns, name)
            spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE").collect()
