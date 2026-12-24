# SPDX-License-Identifier: Apache-2.0

"""Shared Silo STS storage, audit webhook, and container utilities for vended-credential tests.

Silo (MinIO-compatible S3 object store) provides native AWS STS ``AssumeRole`` with
inline session policies and HTTP audit webhooks. Real catalog servers (Lakekeeper,
Apache Polaris, Project Nessie, Apache Gravitino, Unity Catalog) call Silo's STS
endpoint to issue temporary, prefix-scoped S3 credentials while Sail runs with zero
ambient AWS credentials.
"""

from __future__ import annotations

import contextlib
import json
import os
import threading
import time
import uuid
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, Any

import boto3
import pytest
import requests
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import HttpWaitStrategy

import docker

if TYPE_CHECKING:
    from collections.abc import Iterator

    from testcontainers.core.network import Network

SILO_IMAGE = "pgsty/silo:RELEASE.2026-09-03T13-18-01Z"
SILO_ADMIN_USER = "storeadmin"
SILO_ADMIN_PASSWORD = "storepassword"  # noqa: S105
SILO_REGION = "us-east-1"
SILO_ALIAS = "silo"
SILO_PORT = 9000
SILO_INTERNAL_ENDPOINT = f"http://{SILO_ALIAS}:{SILO_PORT}"
HOST_GATEWAY = "host.docker.internal"
VENDED_ACCESS_DELEGATION = "vended-credentials"

_DOCKER_CLIENT_TIMEOUT_SECONDS = 30
_IMAGE_PULL_ATTEMPT_TIMEOUT_SECONDS = 60.0
_IMAGE_PULL_TOTAL_TIMEOUT_SECONDS = 180.0
_IMAGE_PULL_MAX_ATTEMPTS = 3
_IMAGE_PULL_BACKOFF_SECONDS = 2.0
_DEFAULT_HOOK_TIMEOUT_SECONDS = 30

# Tuple of (api_name, object_key, http_status_code, access_key).
SiloAuditEvent = tuple[str, str, int, str]


def _has_local_image(image: str) -> bool:
    client = docker.from_env(timeout=_DOCKER_CLIENT_TIMEOUT_SECONDS)
    try:
        client.images.get(image)
    except docker.errors.ImageNotFound:
        return False
    else:
        return True
    finally:
        client.close()


def _pull_image_once(image: str, timeout: float) -> None:
    """Run one image pull attempt bounded by a wall-clock timeout."""
    cancelled = threading.Event()
    errors: list[Exception] = []

    def _run() -> None:
        client = docker.from_env(timeout=_DOCKER_CLIENT_TIMEOUT_SECONDS)
        try:
            stream = client.api.pull(image, stream=True, decode=True)
            try:
                for event in stream:
                    if cancelled.is_set():
                        return
                    if isinstance(event, dict) and "error" in event:
                        error_detail = event.get("errorDetail")
                        message = (
                            error_detail.get("message")
                            if isinstance(error_detail, dict) and error_detail.get("message")
                            else str(event["error"])
                        )
                        errors.append(docker.errors.APIError(message))
                        return
            finally:
                stream.close()
            if not cancelled.is_set():
                client.images.get(image)
        except Exception as exc:  # noqa: BLE001
            if not cancelled.is_set():
                errors.append(exc)
        finally:
            client.close()

    thread = threading.Thread(target=_run, name=f"docker-pull-{image}", daemon=True)
    thread.start()
    thread.join(timeout=timeout)
    if thread.is_alive():
        cancelled.set()
        msg = f"timed out pulling Docker image {image!r} after {timeout:.0f}s"
        raise TimeoutError(msg)
    if errors:
        raise errors[0]


def pull_image(
    image: str,
    *,
    attempt_timeout: float = _IMAGE_PULL_ATTEMPT_TIMEOUT_SECONDS,
    total_timeout: float = _IMAGE_PULL_TOTAL_TIMEOUT_SECONDS,
    max_attempts: int = _IMAGE_PULL_MAX_ATTEMPTS,
) -> None:
    """Ensure ``image`` is available locally, pulling with wall-clock deadlines and retries."""
    if _has_local_image(image):
        return

    deadline = time.monotonic() + total_timeout
    last_error: Exception | None = None
    for attempt in range(max_attempts):
        if attempt > 0:
            if _has_local_image(image):
                return
            backoff = _IMAGE_PULL_BACKOFF_SECONDS * (2 ** (attempt - 1))
            remaining_before_sleep = deadline - time.monotonic()
            if remaining_before_sleep <= 0:
                break
            time.sleep(min(backoff, remaining_before_sleep))
            if _has_local_image(image):
                return

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            _pull_image_once(image, min(attempt_timeout, remaining))
        except (docker.errors.DockerException, requests.RequestException, TimeoutError) as exc:
            last_error = exc
        else:
            return

    if _has_local_image(image):
        return
    msg = f"failed to pull Docker image {image!r} after {max_attempts} attempts within {total_timeout:.0f}s"
    if last_error is not None:
        raise RuntimeError(msg) from last_error
    raise RuntimeError(msg)


def published_host(container: DockerContainer) -> str:
    """Return a host-routable IPv4/hostname for a published container port."""
    host = container.get_container_host_ip()
    return "127.0.0.1" if host in {"localhost", "::1"} else host


@dataclass
class SiloStsService:
    """Running Silo S3/STS service with an attached audit webhook collector."""

    host_endpoint: str
    internal_endpoint: str
    bucket: str
    control_path: str
    region: str = SILO_REGION
    admin_user: str = SILO_ADMIN_USER
    admin_password: str = SILO_ADMIN_PASSWORD
    _lock: threading.Lock = field(default_factory=threading.Lock)
    _audit_events: list[SiloAuditEvent] = field(default_factory=list)

    def record_audit(self, payload: dict[str, Any]) -> None:
        api = payload.get("api", {})
        if api.get("bucket") == self.bucket:
            with self._lock:
                self._audit_events.append(
                    (
                        str(api.get("name", "")),
                        str(api.get("object", "")),
                        int(api.get("statusCode", 0) or 0),
                        str(payload.get("accessKey", "")),
                    )
                )

    def has_audit_events(self) -> bool:
        with self._lock:
            return bool(self._audit_events)

    def settled_audit_events(self) -> list[SiloAuditEvent]:
        """Wait until Silo finishes delivering audit webhook events and return them."""
        previous = -1
        while True:
            with self._lock:
                current = len(self._audit_events)
                if current == previous:
                    return list(self._audit_events)
            previous = current
            time.sleep(0.5)

    def assert_sts_parquet_audit(
        self,
        events: list[SiloAuditEvent],
        *,
        min_distinct_keys: int = 2,
    ) -> set[str]:
        """Assert that all Parquet S3 data operations used temporary STS access keys."""
        parquet_events = [
            event for event in events if event[0] in {"PutObject", "GetObject"} and event[1].endswith(".parquet")
        ]
        assert parquet_events, f"expected Parquet S3 audit events, got {events}"
        assert all(event[3] not in {"", self.admin_user} for event in parquet_events), parquet_events
        assert all(event[2] in {200, 206} for event in parquet_events), parquet_events
        assert any(event[0] == "PutObject" for event in parquet_events), parquet_events
        assert any(event[0] == "GetObject" for event in parquet_events), parquet_events
        keys = {event[3] for event in parquet_events}
        assert len(keys) >= min_distinct_keys, f"expected >= {min_distinct_keys} distinct STS keys, got {keys}"
        return keys


def _start_audit_server(
    service_holder: list[SiloStsService],
) -> tuple[ThreadingHTTPServer, threading.Thread, str]:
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

    server = ThreadingHTTPServer(("0.0.0.0", 0), AuditHandler)  # noqa: S104
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread, f"http://{HOST_GATEWAY}:{server.server_address[1]}"


@contextlib.contextmanager
def silo_sts_service(
    network: Network,
    *,
    bucket: str = "icebergdata",
    hook_timeout_seconds: int = _DEFAULT_HOOK_TIMEOUT_SECONDS,
) -> Iterator[SiloStsService]:
    """Start Silo on ``network`` with STS and audit webhook enabled and verify webhook delivery."""
    pull_image(SILO_IMAGE)
    service_holder: list[SiloStsService] = []
    audit_server, audit_thread, hook_url = _start_audit_server(service_holder)

    silo = (
        DockerContainer(SILO_IMAGE)
        .with_exposed_ports(SILO_PORT)
        .with_env("MINIO_ROOT_USER", SILO_ADMIN_USER)
        .with_env("MINIO_ROOT_PASSWORD", SILO_ADMIN_PASSWORD)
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
            s3 = boto3.client(
                "s3",
                endpoint_url=host_endpoint,
                aws_access_key_id=SILO_ADMIN_USER,
                aws_secret_access_key=SILO_ADMIN_PASSWORD,
                region_name=SILO_REGION,
            )
            s3.create_bucket(Bucket=bucket)
            control_key = f"control/{uuid.uuid4().hex[:8]}.json"
            s3.put_object(Bucket=bucket, Key=control_key, Body=b'{"id": 1}\n')
            service = SiloStsService(
                host_endpoint=host_endpoint,
                internal_endpoint=SILO_INTERNAL_ENDPOINT,
                bucket=bucket,
                control_path=f"s3://{bucket}/{control_key}",
            )
            service_holder.append(service)

            # Trigger one admin HEAD after registration so Silo delivers an audit event.
            s3.head_object(Bucket=bucket, Key=control_key)
            deadline = time.monotonic() + hook_timeout_seconds
            while not service.has_audit_events() and time.monotonic() < deadline:
                time.sleep(0.5)
            if not service.has_audit_events():
                message = (
                    f"Silo cannot reach the test audit webhook at {hook_url} "
                    "(host.docker.internal is not routed to this host, or a firewall blocks it)"
                )
                if os.environ.get("CI"):
                    pytest.fail(message)
                pytest.skip(message)

            yield service
    finally:
        audit_server.shutdown()
        audit_server.server_close()
        audit_thread.join(timeout=5)


def _rewrite_urls_recursive(
    value: Any,
    *,
    internal_s3_endpoint: str,
    host_s3_endpoint: str,
    upstream_catalog_url: str | None,
    bridge_url: str,
) -> Any:
    if isinstance(value, dict):
        return {
            key: _rewrite_urls_recursive(
                item,
                internal_s3_endpoint=internal_s3_endpoint,
                host_s3_endpoint=host_s3_endpoint,
                upstream_catalog_url=upstream_catalog_url,
                bridge_url=bridge_url,
            )
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [
            _rewrite_urls_recursive(
                item,
                internal_s3_endpoint=internal_s3_endpoint,
                host_s3_endpoint=host_s3_endpoint,
                upstream_catalog_url=upstream_catalog_url,
                bridge_url=bridge_url,
            )
            for item in value
        ]
    if isinstance(value, str):
        if value.rstrip("/") == internal_s3_endpoint.rstrip("/"):
            return host_s3_endpoint
        if upstream_catalog_url is not None:
            upstream_norm = upstream_catalog_url.rstrip("/")
            if value == upstream_norm or value.startswith(f"{upstream_norm}/"):
                return bridge_url.rstrip("/") + value[len(upstream_norm) :]
    return value


@contextlib.contextmanager
def s3_endpoint_bridge(
    upstream_catalog_url: str,
    *,
    internal_s3_endpoint: str,
    host_s3_endpoint: str,
    rewrite_upstream_url: bool = False,
) -> Iterator[str]:
    """Forward catalog REST calls untouched, rewriting only Docker-internal S3 (and optional catalog) URLs.

    Catalog servers without separate internal vs. client S3 endpoint settings connect to
    Silo at ``http://silo:9000`` inside the Docker network while host-side Sail connects
    via Silo's published ``127.0.0.1:<port>`` endpoint. This bridge rewrites only those
    URL strings in JSON responses so 100% of real Silo STS tokens, prefixes, and
    expiration fields pass through unmodified.
    """
    bridge_url_holder: list[str] = []

    class BridgeHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args: object) -> None:
            pass

        def _forward(self) -> None:
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length) if length else None
            headers = {
                key: value
                for key, value in self.headers.items()
                if key.lower() not in {"host", "content-length", "connection"}
            }
            response = requests.request(
                self.command,
                upstream_catalog_url + self.path,
                data=body,
                headers=headers,
                timeout=30,
            )
            content = response.content
            content_type = response.headers.get("Content-Type", "application/json")
            if content and "json" in content_type.lower():
                try:
                    parsed = json.loads(content)
                except ValueError:
                    pass
                else:
                    rewritten = _rewrite_urls_recursive(
                        parsed,
                        internal_s3_endpoint=internal_s3_endpoint,
                        host_s3_endpoint=host_s3_endpoint,
                        upstream_catalog_url=upstream_catalog_url if rewrite_upstream_url else None,
                        bridge_url=bridge_url_holder[0],
                    )
                    content = json.dumps(rewritten).encode()

            self.send_response(response.status_code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            if self.command != "HEAD" and content:
                self.wfile.write(content)

        do_GET = _forward  # noqa: N815
        do_POST = _forward  # noqa: N815
        do_PUT = _forward  # noqa: N815
        do_DELETE = _forward  # noqa: N815
        do_HEAD = _forward  # noqa: N815

    server = ThreadingHTTPServer(("127.0.0.1", 0), BridgeHandler)
    bridge_url = f"http://127.0.0.1:{server.server_address[1]}"
    bridge_url_holder.append(bridge_url)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield bridge_url
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
