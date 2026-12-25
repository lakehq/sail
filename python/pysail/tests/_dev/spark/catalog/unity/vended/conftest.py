# SPDX-License-Identifier: Apache-2.0

"""Pytest fixtures for Unity Catalog managed Delta tables on storage that only vended credentials reach.

The storage is an S3-compatible object store whose own security token service issues temporary
credentials. Unity Catalog asks that service for the credentials of a table, limited to the table
location and to reading or writing, and Sail gets them from Unity Catalog. Sail runs in an isolated
child subprocess so process-global AWS SDK config (`DEFAULT_AWS_CONFIG`) never leaks across tests.
"""

from __future__ import annotations

import contextlib
import json
import os
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING
from urllib.parse import parse_qs, parse_qsl, unquote, urlsplit

import boto3
import pytest
import requests
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import HttpWaitStrategy, LogMessageWaitStrategy

from pysail.testing._dev.containers.unity import pull_image
from pysail.testing._dev.containers.unity_defaults import DEFAULT_CATALOG, DEFAULT_DELTA_API_IMAGE
from pysail.testing._dev.isolated_server import SailMode, isolated_spark_connect_server
from pysail.testing.resources import resource
from pysail.testing.spark.session import spark_session_factory

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterator
    from pathlib import Path

    from pyspark.sql import SparkSession

_STORE_IMAGE = "pgsty/silo:RELEASE.2026-09-03T13-18-01Z"
_UNITY_IMAGE = DEFAULT_DELTA_API_IMAGE
STORE_USER = "storeadmin"
STORE_PASSWORD = "storepassword"  # noqa: S105
_BUCKET = "unity"
REGION = "us-east-1"
_HOST = "host.docker.internal"
# The shortest lifetime of the credentials that the object store issues.
_LIFETIME_SECONDS = 900
# The time to wait for the first report of the object store to the test.
_HOOK_TIMEOUT_SECONDS = 30
_HOP_BY_HOP_HEADERS = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailers",
        "transfer-encoding",
        "upgrade",
        "content-encoding",
        "content-length",
        "host",
    }
)


@dataclass
class VendedStorage:
    """The object store, the credentials issued for it, and the requests that it received."""

    endpoint: str = ""
    # The S3 endpoint reachable from inside sibling Docker containers (IP literal so AWS SDK v2
    # uses path-style addressing without changing client-vended credentials).
    container_endpoint: str = ""
    # The address at which the containers reach the test.
    hook: str = ""
    # The lifetime that Unity Catalog is told for the credentials that are issued from now on.
    # The credentials are valid for longer, so that a test can make Sail replace them early.
    reported_lifetime: timedelta = timedelta(seconds=_LIFETIME_SECONDS)
    # Whether the credentials issued for writing from now on allow only reading.
    deny_writes: bool = False
    # The access key, the allowed actions and the allowed resources of each credential issued.
    issued: list[tuple[str, frozenset[str], tuple[str, ...]]] = field(default_factory=list)
    # The operation, the object, the status and the access key of each storage request.
    requests: list[tuple[str, str, int, str]] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def client(self, service: str):
        return boto3.client(
            service,
            endpoint_url=self.endpoint,
            aws_access_key_id=STORE_USER,
            aws_secret_access_key=STORE_PASSWORD,
            region_name=REGION,
        )

    def put(self, key: str, body: bytes) -> str:
        """Writes an object with the credentials of the administrator, and returns its location."""
        self.client("s3").put_object(Bucket=_BUCKET, Key=key, Body=body)
        return f"s3://{_BUCKET}/{key}"

    def issue(self, form: dict[str, str]) -> str:
        """Answers an `AssumeRole` request of Unity Catalog with credentials of the object store."""
        policy = json.loads(form["Policy"])
        # The object store does not know the condition of the statement for key management,
        # which Unity Catalog adds for AWS.
        policy["Statement"] = [
            x for x in policy["Statement"] if not any(action.startswith("kms:") for action in x["Action"])
        ]
        if self.deny_writes:
            for statement in policy["Statement"]:
                statement["Action"] = [x for x in statement["Action"] if x in ("s3:GetObject", "s3:ListBucket")]
        credentials = self.client("sts").assume_role(
            RoleArn=form["RoleArn"],
            RoleSessionName=form["RoleSessionName"],
            Policy=json.dumps(policy),
            DurationSeconds=_LIFETIME_SECONDS,
        )["Credentials"]
        actions = frozenset(action for x in policy["Statement"] for action in x["Action"])
        resources = tuple(r for x in policy["Statement"] for r in x["Resource"] if r.endswith("/*"))
        with self.lock:
            self.issued.append((credentials["AccessKeyId"], actions, resources))
        expiration = min(credentials["Expiration"], datetime.now(timezone.utc) + self.reported_lifetime)
        return (
            '<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult><Credentials>'
            f"<AccessKeyId>{credentials['AccessKeyId']}</AccessKeyId>"
            f"<SecretAccessKey>{credentials['SecretAccessKey']}</SecretAccessKey>"
            f"<SessionToken>{credentials['SessionToken']}</SessionToken>"
            f"<Expiration>{expiration.strftime('%Y-%m-%dT%H:%M:%SZ')}</Expiration>"
            "</Credentials></AssumeRoleResult></AssumeRoleResponse>"
        )

    def record(self, audit: dict) -> None:
        api = audit.get("api", {})
        if api.get("bucket") == _BUCKET:
            with self.lock:
                self.requests.append(
                    (api.get("name"), api.get("object", ""), api.get("statusCode"), audit.get("accessKey"))
                )

    def has_requests(self) -> bool:
        with self.lock:
            return bool(self.requests)

    def settled(self) -> tuple[list, list]:
        """Returns the credentials issued and the storage requests, once no more requests are reported."""
        count = -1
        while True:
            with self.lock:
                current = len(self.requests)
                if current == count:
                    return list(self.issued), list(self.requests)
            count = current
            time.sleep(0.5)


_OverridePayload = tuple[int, dict | bytes]


@dataclass
class UnityRbacProxy:
    """Thin HTTP proxy over real OSS Unity Catalog (`vended_unity_url`) for split-RBAC and vended tests.

    All endpoints forward verbatim to real Unity Catalog. Tests can selectively override
    `GET .../credentials` responses, transform table/credential/staging JSON responses,
    inject table-creation failures, or normalize lookup paths for case-insensitive tests.
    """

    unity_url: str
    read_write_override: _OverridePayload | None = None
    read_override: _OverridePayload | None = None
    read_override_once: _OverridePayload | None = None
    inject_read_s3_endpoint: str | None = None
    strip_table_constraints_from_metadata: bool = False
    credentials_response_transform: Callable[[str, str, int, bytes], tuple[int, bytes]] | None = None
    table_response_transform: Callable[[str, dict], dict] | None = None
    staging_create_response_transform: Callable[[str, dict], dict] | None = None
    fail_table_create_status: int | None = None
    lowercase_table_lookup_paths: bool = False
    credential_requests: list[tuple[str, str, int]] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def record_credential_request(self, path: str, operation: str, status: int) -> None:
        with self.lock:
            self.credential_requests.append((path, operation, status))

    def pop_read_override_once(self) -> _OverridePayload | None:
        with self.lock:
            override = self.read_override_once
            self.read_override_once = None
            return override

    def snapshot_credential_requests(self) -> list[tuple[str, str, int]]:
        with self.lock:
            return list(self.credential_requests)

    def clear_requests(self) -> None:
        with self.lock:
            self.credential_requests.clear()


def _strip_constraints(payload: object) -> object:
    if isinstance(payload, dict):
        props = payload.get("properties")
        if isinstance(props, dict):
            payload["properties"] = {k: v for k, v in props.items() if not k.lower().startswith("delta.constraints.")}
        metadata = payload.get("metadata")
        if isinstance(metadata, dict) and isinstance(metadata.get("properties"), dict):
            metadata["properties"] = {
                k: v for k, v in metadata["properties"].items() if not k.lower().startswith("delta.constraints.")
            }
    return payload


def _proxy_handler(upstream_origin: str, proxy: UnityRbacProxy) -> type[BaseHTTPRequestHandler]:
    thread_local = threading.local()

    def session() -> requests.Session:
        sess = getattr(thread_local, "session", None)
        if sess is None:
            sess = requests.Session()
            thread_local.session = sess
        return sess

    class ProxyHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args) -> None:
            pass

        def _forward(self, method: str) -> None:
            parsed = urlsplit(self.path)
            unquoted_path = unquote(parsed.path)
            is_v1_credentials = method == "GET" and unquoted_path.endswith("/credentials")
            is_legacy_credentials = method == "POST" and unquoted_path.endswith("/temporary-table-credentials")
            is_credentials = is_v1_credentials
            operation = (parse_qs(parsed.query).get("operation") or [""])[0] if is_v1_credentials else ""

            if is_credentials:
                override: _OverridePayload | None = None
                if operation == "READ_WRITE":
                    override = proxy.read_write_override
                elif operation == "READ":
                    override = proxy.pop_read_override_once()
                    if override is None:
                        override = proxy.read_override
                if override is not None:
                    status, payload = override
                    body = payload if isinstance(payload, bytes) else json.dumps(payload).encode("utf-8")
                    proxy.record_credential_request(unquoted_path, operation, status)
                    self._send(status, body, [("Content-Type", "application/json")])
                    return

            content_length = int(self.headers.get("Content-Length") or 0)
            req_body = self.rfile.read(content_length) if content_length > 0 else None

            if method == "POST" and unquoted_path.endswith("/tables") and proxy.fail_table_create_status is not None:
                status = proxy.fail_table_create_status
                body = json.dumps(
                    {
                        "error": {
                            "message": "injected table creation failure",
                            "type": "InternalError",
                            "code": status,
                        }
                    }
                ).encode("utf-8")
                self._send(status, body, [("Content-Type", "application/json")])
                return

            forward_headers = {
                k: v
                for k, v in self.headers.items()
                if k.lower() not in _HOP_BY_HOP_HEADERS and k.lower() != "accept-encoding"
            }
            forward_headers["Accept-Encoding"] = "identity"

            upstream_path = self.path
            if proxy.lowercase_table_lookup_paths and any(
                seg in unquoted_path for seg in ("/tables/", "/schemas/", "/credentials")
            ):
                upstream_path = parsed.path.lower() + (f"?{parsed.query}" if parsed.query else "")

            resp = session().request(
                method,
                f"{upstream_origin}{upstream_path}",
                headers=forward_headers,
                data=req_body,
                timeout=30,
                allow_redirects=False,
            )
            resp_status = resp.status_code
            resp_body = resp.content
            resp_headers = [(k, v) for k, v in resp.headers.items() if k.lower() not in _HOP_BY_HOP_HEADERS]

            if is_credentials:
                if resp_status == 200 and operation == "READ" and proxy.inject_read_s3_endpoint:
                    data = json.loads(resp_body.decode("utf-8"))
                    for entry in data.get("storage-credentials") or []:
                        config = entry.get("config")
                        if isinstance(config, dict):
                            config["s3.endpoint"] = proxy.inject_read_s3_endpoint
                            config["client.region"] = REGION
                    resp_body = json.dumps(data).encode("utf-8")
                if proxy.credentials_response_transform is not None:
                    resp_status, resp_body = proxy.credentials_response_transform(
                        unquoted_path, operation, resp_status, resp_body
                    )
                    if not any(k.lower() == "content-type" for k, _ in resp_headers):
                        resp_headers.append(("Content-Type", "application/json"))
                proxy.record_credential_request(unquoted_path, operation, resp_status)
            elif is_legacy_credentials:
                legacy_op = ""
                if req_body:
                    with contextlib.suppress(ValueError, UnicodeDecodeError):
                        legacy_op = str(json.loads(req_body.decode("utf-8")).get("operation") or "")
                proxy.record_credential_request(unquoted_path, legacy_op, resp_status)
            elif (
                method == "POST"
                and resp_status == 200
                and unquoted_path.endswith("/staging-tables")
                and proxy.staging_create_response_transform is not None
            ):
                data = json.loads(resp_body.decode("utf-8"))
                data = proxy.staging_create_response_transform(unquoted_path, data)
                resp_body = json.dumps(data).encode("utf-8")
            elif method == "GET" and resp_status == 200 and "/tables/" in unquoted_path and not is_credentials:
                needs_transform = (
                    proxy.strip_table_constraints_from_metadata or proxy.table_response_transform is not None
                )
                if needs_transform:
                    data = json.loads(resp_body.decode("utf-8"))
                    if proxy.strip_table_constraints_from_metadata:
                        data = _strip_constraints(data)
                    if proxy.table_response_transform is not None and isinstance(data, dict):
                        data = proxy.table_response_transform(unquoted_path, data)
                    resp_body = json.dumps(data).encode("utf-8")

            self._send(resp_status, resp_body, resp_headers)

        def _send(self, status: int, body: bytes, headers: list[tuple[str, str]]) -> None:
            self.send_response(status)
            for key, value in headers:
                self.send_header(key, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if body:
                self.wfile.write(body)

        def do_GET(self) -> None:
            self._forward("GET")

        def do_POST(self) -> None:
            self._forward("POST")

        def do_PUT(self) -> None:
            self._forward("PUT")

        def do_PATCH(self) -> None:
            self._forward("PATCH")

        def do_DELETE(self) -> None:
            self._forward("DELETE")

        def do_HEAD(self) -> None:
            self._forward("HEAD")

    return ProxyHandler


@contextlib.contextmanager
def unity_rbac_proxy(
    vended_unity_url: str,
    *,
    read_write_override: _OverridePayload | None = None,
    read_override: _OverridePayload | None = None,
    read_override_once: _OverridePayload | None = None,
    inject_read_s3_endpoint: str | None = None,
    strip_table_constraints_from_metadata: bool = False,
    credentials_response_transform: Callable[[str, str, int, bytes], tuple[int, bytes]] | None = None,
    table_response_transform: Callable[[str, dict], dict] | None = None,
    staging_create_response_transform: Callable[[str, dict], dict] | None = None,
    fail_table_create_status: int | None = None,
    lowercase_table_lookup_paths: bool = False,
) -> Iterator[UnityRbacProxy]:
    """Start a local HTTP proxy forwarding to real `vended_unity_url` with optional overrides and transforms."""
    parsed = urlsplit(vended_unity_url)
    upstream_origin = f"{parsed.scheme}://{parsed.netloc}"
    proxy = UnityRbacProxy(
        unity_url="",
        read_write_override=read_write_override,
        read_override=read_override,
        read_override_once=read_override_once,
        inject_read_s3_endpoint=inject_read_s3_endpoint,
        strip_table_constraints_from_metadata=strip_table_constraints_from_metadata,
        credentials_response_transform=credentials_response_transform,
        table_response_transform=table_response_transform,
        staging_create_response_transform=staging_create_response_transform,
        fail_table_create_status=fail_table_create_status,
        lowercase_table_lookup_paths=lowercase_table_lookup_paths,
    )
    server = ThreadingHTTPServer(("127.0.0.1", 0), _proxy_handler(upstream_origin, proxy))
    proxy.unity_url = f"http://127.0.0.1:{server.server_address[1]}{parsed.path}"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield proxy
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@contextlib.contextmanager
def unity_vended_server(
    unity_url: str,
    *,
    mode: SailMode,
    aws_endpoint: str | None = None,
    ambient_credentials: tuple[str, str] | None = None,
    extra_envs: dict[str, str] | None = None,
    extra_catalogs: list[str] | None = None,
    vended_credentials: bool | None = True,
) -> Iterator[str]:
    """Start an isolated Sail subprocess configured for Unity Catalog with controlled cloud storage env."""
    vended_opt = "" if vended_credentials is None else f", vended_credentials={str(vended_credentials).lower()}"
    catalogs = [f'{{name="sail", type="unity", uri="{unity_url}", default_catalog="{DEFAULT_CATALOG}"{vended_opt}}}']
    if extra_catalogs:
        catalogs.extend(extra_catalogs)
    envs: dict[str, str] = {
        "SAIL_CATALOG__LIST": "[" + ", ".join(catalogs) + "]",
        "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
        "UNITY_ALLOW_HTTP_URL": "true",
    }
    if aws_endpoint is not None:
        envs["AWS_ENDPOINT"] = aws_endpoint
        envs["AWS_ALLOW_HTTP"] = "true"
        envs["AWS_REGION"] = REGION
    if ambient_credentials is not None:
        envs["AWS_ACCESS_KEY_ID"] = ambient_credentials[0]
        envs["AWS_SECRET_ACCESS_KEY"] = ambient_credentials[1]
    if extra_envs:
        envs.update(extra_envs)
    with isolated_spark_connect_server(mode=mode, envs=envs) as server:
        yield server.remote


def _handler(storage: VendedStorage) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args) -> None:
            pass

        def do_POST(self) -> None:
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            status, answer = 200, b""
            if self.path == "/audit":
                storage.record(json.loads(body))
            else:
                try:
                    answer = storage.issue(dict(parse_qsl(body.decode()))).encode()
                except Exception as error:  # noqa: BLE001
                    status, answer = 500, str(error).encode()
            self.send_response(status)
            self.send_header("Content-Type", "text/xml")
            self.send_header("Content-Length", str(len(answer)))
            self.end_headers()
            self.wfile.write(answer)

    return Handler


def _wait_for(url: str) -> None:
    for _ in range(60):
        try:
            if requests.get(url, timeout=5).ok:
                return
        except requests.RequestException:
            pass
        time.sleep(1)
    pytest.fail(f"no answer from {url}")


@pytest.fixture(scope="module")
@resource(name="unity-vended", weight=10)
def vended_storage() -> Generator[VendedStorage, None, None]:
    """Start the object store, which reports each request to the test."""
    pull_image(_STORE_IMAGE)
    storage = VendedStorage()
    server = ThreadingHTTPServer(("0.0.0.0", 0), _handler(storage))  # noqa: S104
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()
    try:
        hook = f"http://{_HOST}:{server.server_address[1]}"
        container = (
            DockerContainer(_STORE_IMAGE)
            .with_exposed_ports(9000)
            .with_env("MINIO_ROOT_USER", STORE_USER)
            .with_env("MINIO_ROOT_PASSWORD", STORE_PASSWORD)
            .with_env("MINIO_AUDIT_WEBHOOK_ENABLE_test", "on")
            .with_env("MINIO_AUDIT_WEBHOOK_ENDPOINT_test", f"{hook}/audit")
            .with_command("server /data")
            .with_kwargs(extra_hosts={_HOST: "host-gateway"})
            .waiting_for(HttpWaitStrategy(9000, "/minio/health/ready").with_startup_timeout(120))
        )
        with container:
            host = container.get_container_host_ip()
            host = "127.0.0.1" if host in {"localhost", "::1"} else host
            storage.endpoint = f"http://{host}:{container.get_exposed_port(9000)}"
            wrapped = container.get_wrapped_container()
            wrapped.reload()
            net = wrapped.attrs.get("NetworkSettings", {})
            silo_ip = net.get("IPAddress") or next(
                (n.get("IPAddress") for n in net.get("Networks", {}).values() if n.get("IPAddress")),
                "",
            )
            storage.container_endpoint = f"http://{silo_ip}:9000" if silo_ip else storage.endpoint
            storage.client("s3").create_bucket(Bucket=_BUCKET)
            storage.hook = hook
            # The object store reports the request above to the test. Without the report, the
            # containers cannot reach the test, so the storage requests and the credentials
            # cannot be observed, and Unity Catalog cannot get credentials either.
            deadline = time.monotonic() + _HOOK_TIMEOUT_SECONDS
            while not storage.has_requests() and time.monotonic() < deadline:
                time.sleep(0.5)
            if not storage.has_requests():
                message = (
                    f"the containers cannot reach the test process at {hook} "
                    "(host.docker.internal is not routed to this host, or a firewall blocks it)"
                )
                if os.environ.get("CI"):
                    pytest.fail(message)
                pytest.skip(message)
            yield storage
    finally:
        server.shutdown()
        server.server_close()
        server_thread.join(timeout=5)


@pytest.fixture(scope="module")
def vended_unity_url(
    vended_storage: VendedStorage, tmp_path_factory: pytest.TempPathFactory
) -> Generator[str, None, None]:
    """Start Unity Catalog, which gets the credentials of the bucket from the object store."""
    properties: Path = tmp_path_factory.mktemp("unity_vended") / "server.properties"
    properties.write_text(
        "server.env=dev\nserver.authorization=disable\nserver.managed-table.enabled=true\n"
        f"s3.bucketPath.0=s3://{_BUCKET}\ns3.region.0={REGION}\n"
        "s3.awsRoleArn.0=arn:aws:iam::000000000000:role/unity\n"
        "s3.accessKey.0=unity\ns3.secretKey.0=unity\n"
    )
    container = (
        DockerContainer(_UNITY_IMAGE)
        .with_exposed_ports(8080)
        .with_env("AWS_ENDPOINT_URL_STS", vended_storage.hook)
        .with_env("AWS_ENDPOINT_URL_S3", vended_storage.container_endpoint)
        .with_volume_mapping(str(properties), "/home/unitycatalog/etc/conf/server.properties", "ro")
        .with_kwargs(extra_hosts={_HOST: "host-gateway"})
        .waiting_for(
            LogMessageWaitStrategy(
                "###################################################################"
            ).with_startup_timeout(120)
        )
    )
    pull_image(_UNITY_IMAGE)
    with container:
        url = f"http://{container.get_container_host_ip()}:{container.get_exposed_port(8080)}/api/2.1/unity-catalog"
        _wait_for(f"{url}/catalogs")
        for path, payload in (
            ("catalogs", {"name": DEFAULT_CATALOG, "storage_root": f"s3://{_BUCKET}/root"}),
            ("schemas", {"name": "default", "catalog_name": DEFAULT_CATALOG}),
        ):
            requests.post(f"{url}/{path}", json=payload, timeout=30).raise_for_status()
        yield url


@pytest.fixture(scope="module", params=["local", "local-cluster"])
def sail_mode(request: pytest.FixtureRequest) -> SailMode:
    return request.param


@pytest.fixture(scope="module")
def remote(sail_mode: SailMode, vended_storage: VendedStorage, vended_unity_url: str) -> Generator[str, None, None]:
    """Start Sail in an isolated child subprocess with Unity catalog and zero ambient AWS creds.

    In cluster mode, the workers have no storage credentials either. They get the credentials
    that the catalog issued to the session from the driver.
    """
    with unity_vended_server(
        vended_unity_url,
        mode=sail_mode,
        aws_endpoint=vended_storage.endpoint,
    ) as server_remote:
        yield server_remote


@pytest.fixture(scope="module", autouse=True)
def _configure_unity_catalog_spark() -> None:
    """Replaces the fixture of the other Unity Catalog tests, which is for local storage."""


@pytest.fixture
def new_session(remote: str) -> Generator[SparkSession, None, None]:
    """A session that has not fetched storage credentials yet."""
    with spark_session_factory(remote) as sessions:
        yield sessions.create()
