# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S105
"""End-to-end OAuth 2.0 integration tests for the Iceberg REST catalog."""

from __future__ import annotations

import base64
import json
import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, urlsplit

import pytest
import requests

from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.spark.session import patch_spark_connect_session, spark_session_factory

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator


@pytest.fixture(scope="module", autouse=True)
def spark_doctest() -> None:
    """Skip default `spark` / `remote` autouse fixture. Tests manage isolated servers directly."""


@pytest.fixture(scope="module")
def warm_iceberg_rest_endpoint(iceberg_rest_endpoint: str) -> str:
    """Warm up the Iceberg REST container (JVM / JDBC initialization) once per module."""
    requests.get(f"{iceberg_rest_endpoint}/v1/namespaces", timeout=60).raise_for_status()
    return iceberg_rest_endpoint


@dataclass
class _OAuthTokenRequest:
    path: str
    headers: dict[str, str]
    form: dict[str, str]


@dataclass
class _CatalogRequest:
    method: str
    path: str
    authorization: str | None
    content_length: str | None = None
    transfer_encoding: str | None = None


class _MockOAuthServer:
    """Standalone local OAuth 2.0 token server for integration tests."""

    def __init__(self, handler: Callable[[_OAuthTokenRequest], tuple[int, str, bytes, dict[str, str]]]) -> None:
        self._lock = threading.Lock()
        self._handler = handler
        self.requests: list[_OAuthTokenRequest] = []
        parent = self

        class _Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                del format, args

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                raw_body = self.rfile.read(length).decode("utf-8", errors="replace") if length > 0 else ""
                parsed = {k: v[0] for k, v in parse_qs(raw_body, keep_blank_values=True).items()}
                lower_headers = {k.lower(): v for k, v in self.headers.items()}
                req = _OAuthTokenRequest(path=self.path, headers=lower_headers, form=parsed)
                status, content_type, payload, extra_headers = parent.handle_token_request(req)
                self.send_response(status)
                for key, value in extra_headers.items():
                    self.send_header(key, value)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(payload)))
                self.send_header("Connection", "close")
                self.end_headers()
                if payload:
                    self.wfile.write(payload)
                self.close_connection = True

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self._server.daemon_threads = True
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def handle_token_request(self, req: _OAuthTokenRequest) -> tuple[int, str, bytes, dict[str, str]]:
        with self._lock:
            self.requests.append(req)
        return self._handler(req)

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self._server.server_port}"

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=10)


class _OAuthCatalogProxy:
    """Reverse proxy over a real Iceberg REST catalog that enforces Bearer tokens and optionally serves `/v1/oauth/tokens`."""

    def __init__(
        self,
        target: str,
        *,
        token_handler: Callable[[_OAuthTokenRequest], tuple[int, str, bytes, dict[str, str]]] | None = None,
        validate_bearer: Callable[[str, str, str | None], bool],
    ) -> None:
        self._target = target.rstrip("/")
        self._token_handler = token_handler
        self._validate_bearer = validate_bearer
        self._lock = threading.Lock()
        self.oauth_requests: list[_OAuthTokenRequest] = []
        self.catalog_requests: list[_CatalogRequest] = []
        parent = self

        class _Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                del format, args

            def _send(self, status: int, content_type: str, payload: bytes, extra_headers: dict[str, str]) -> None:
                self.send_response(status)
                for key, value in extra_headers.items():
                    self.send_header(key, value)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(payload)))
                self.send_header("Connection", "close")
                self.end_headers()
                if self.command != "HEAD" and payload:
                    self.wfile.write(payload)
                self.close_connection = True

            def _handle(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length) if length > 0 else b""
                lower_headers = {k.lower(): v for k, v in self.headers.items()}
                req_path = urlsplit(self.path).path

                if self.command == "POST" and req_path == "/v1/oauth/tokens":
                    raw_body = body.decode("utf-8", errors="replace")
                    parsed = {k: v[0] for k, v in parse_qs(raw_body, keep_blank_values=True).items()}
                    req = _OAuthTokenRequest(path=self.path, headers=lower_headers, form=parsed)
                    status, content_type, payload, extra_headers = parent.handle_oauth_request(req)
                    self._send(status, content_type, payload, extra_headers)
                    return

                auth = self.headers.get("Authorization")
                content_length = self.headers.get("Content-Length")
                transfer_encoding = self.headers.get("Transfer-Encoding")
                if not parent.record_and_validate_catalog_request(
                    self.command,
                    self.path,
                    req_path,
                    auth,
                    content_length=content_length,
                    transfer_encoding=transfer_encoding,
                ):
                    payload = json.dumps(
                        {
                            "error": {
                                "message": "Invalid or expired bearer token",
                                "type": "NotAuthorizedException",
                                "code": 401,
                            }
                        }
                    ).encode("utf-8")
                    self._send(401, "application/json", payload, {})
                    return

                forward_headers = {
                    k: v
                    for k, v in self.headers.items()
                    if k.lower() not in ("host", "content-length", "connection", "transfer-encoding", "authorization")
                }
                resp = requests.request(
                    method=self.command,
                    url=f"{parent.target}{self.path}",
                    headers=forward_headers,
                    data=body or None,
                    timeout=30,
                )
                extra = {
                    k: v
                    for k, v in resp.headers.items()
                    if k.lower()
                    not in ("transfer-encoding", "connection", "content-length", "content-encoding", "content-type")
                }
                self._send(resp.status_code, resp.headers.get("Content-Type", "application/json"), resp.content, extra)

            do_GET = _handle  # noqa: N815
            do_POST = _handle  # noqa: N815
            do_DELETE = _handle  # noqa: N815
            do_HEAD = _handle  # noqa: N815

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self._server.daemon_threads = True
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    @property
    def target(self) -> str:
        return self._target

    def handle_oauth_request(self, req: _OAuthTokenRequest) -> tuple[int, str, bytes, dict[str, str]]:
        with self._lock:
            self.oauth_requests.append(req)
        if self._token_handler is None:
            payload = json.dumps({"error": "unsupported_grant_type"}).encode("utf-8")
            return 404, "application/json", payload, {}
        return self._token_handler(req)

    def record_and_validate_catalog_request(
        self,
        command: str,
        raw_path: str,
        req_path: str,
        auth: str | None,
        *,
        content_length: str | None = None,
        transfer_encoding: str | None = None,
    ) -> bool:
        with self._lock:
            self.catalog_requests.append(
                _CatalogRequest(
                    command,
                    raw_path,
                    auth,
                    content_length=content_length,
                    transfer_encoding=transfer_encoding,
                )
            )
        return self._validate_bearer(command, req_path, auth)

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self._server.server_port}"

    def clear_catalog_requests(self) -> None:
        with self._lock:
            self.catalog_requests.clear()

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=10)


@contextmanager
def _redirect_trap() -> Iterator[tuple[str, list[tuple[str, str]]]]:
    hits: list[tuple[str, str]] = []
    lock = threading.Lock()

    class _TrapHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            del format, args

        def _record(self) -> None:
            with lock:
                hits.append((self.command, self.path))
            payload = b"unexpected redirect"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(payload)
            self.close_connection = True

        do_GET = _record  # noqa: N815
        do_POST = _record  # noqa: N815

    server = ThreadingHTTPServer(("127.0.0.1", 0), _TrapHandler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", hits
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


def _s3_envs(seaweedfs_host_endpoint: str, catalog_list: str) -> dict[str, str]:
    return {
        "SAIL_CATALOG__LIST": catalog_list,
        "AWS_ACCESS_KEY_ID": "admin",
        "AWS_SECRET_ACCESS_KEY": "password",
        "AWS_REGION": "us-east-1",
        "AWS_ENDPOINT": seaweedfs_host_endpoint,
        "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
        "AWS_ALLOW_HTTP": "true",
    }


def _make_jwt(exp: int, sub: str) -> str:
    def _b64(data: dict[str, Any]) -> str:
        raw = json.dumps(data, separators=(",", ":")).encode("utf-8")
        return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")

    return f"{_b64({'alg': 'none', 'typ': 'JWT'})}.{_b64({'sub': sub, 'exp': exp})}.sig"


def test_iceberg_oauth_default_endpoint_caching_and_proactive_refresh(
    warm_iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
) -> None:
    """Default `<uri>/v1/oauth/tokens` flow caches tokens and proactively refreshes before expiry."""
    issued_tokens = [("oauth-tok-1", 12), ("oauth-tok-2", 3600)]
    active_token: list[str] = []
    issued_at: list[float] = []
    lock = threading.Lock()

    def _issue_token(_req: _OAuthTokenRequest) -> tuple[int, str, bytes, dict[str, str]]:
        with lock:
            token, ttl = issued_tokens.pop(0) if len(issued_tokens) > 1 else issued_tokens[0]
            active_token[:] = [token]
            issued_at.append(time.monotonic())
        payload = json.dumps({"access_token": token, "token_type": "bearer", "expires_in": ttl}).encode("utf-8")
        return 200, "application/json", payload, {}

    def _validate(_method: str, _path: str, auth: str | None) -> bool:
        with lock:
            return bool(active_token) and auth == f"Bearer {active_token[0]}"

    proxy = _OAuthCatalogProxy(warm_iceberg_rest_endpoint, token_handler=_issue_token, validate_bearer=_validate)
    ns = f"oauth_default_{uuid.uuid4().hex[:8]}"
    try:
        catalog_list = (
            f'[{{name="sail", type="iceberg-rest", uri="{proxy.url}", '
            'oauth_client_id="client-default", oauth_client_secret="secret-default-123", '
            'oauth_scope="PRINCIPAL_ROLE:ALL"}]'
        )
        with (
            isolated_spark_connect_server(mode="local", envs=_s3_envs(seaweedfs_host_endpoint, catalog_list)) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            try:
                spark.sql(f"CREATE NAMESPACE sail.{ns}")
                namespaces = [r.name for r in spark.sql(f"SHOW NAMESPACES IN sail LIKE '{ns}'").collect()]
                assert namespaces == [ns]

                # Multiple catalog operations within the TTL share the cached token.
                assert len(proxy.oauth_requests) == 1
                first_oauth = proxy.oauth_requests[0]
                assert first_oauth.path == "/v1/oauth/tokens"
                assert first_oauth.form == {
                    "grant_type": "client_credentials",
                    "client_id": "client-default",
                    "client_secret": "secret-default-123",
                    "scope": "PRINCIPAL_ROLE:ALL",
                }
                assert "Sail/" in first_oauth.headers.get("user-agent", "")
                assert first_oauth.headers.get("accept") == "application/json"
                assert all(r.authorization == "Bearer oauth-tok-1" for r in proxy.catalog_requests)

                # Wait past the ratio-clamped proactive refresh window (9.0s for expires_in=12)
                # while still leaving margin before expiry.
                remaining = 10.2 - (time.monotonic() - issued_at[0])
                if remaining > 0:
                    time.sleep(remaining)
                proxy.clear_catalog_requests()

                spark.sql(f"CREATE TABLE sail.{ns}.items (id INT, label STRING) USING iceberg")
                spark.sql(f"INSERT INTO sail.{ns}.items VALUES (1, 'one'), (2, 'two')")  # noqa: S608
                rows = spark.sql(f"SELECT id, label FROM sail.{ns}.items ORDER BY id").collect()  # noqa: S608
                assert [(r.id, r.label) for r in rows] == [(1, "one"), (2, "two")]
                assert len(proxy.oauth_requests) == 2
                assert proxy.catalog_requests
                assert all(r.authorization == "Bearer oauth-tok-2" for r in proxy.catalog_requests)
            finally:
                spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE")
    finally:
        proxy.close()


def test_iceberg_oauth_external_server_uri_and_optional_params(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
) -> None:
    """External `oauth_server_uri` receives scope, audience, and resource while catalog `/v1/oauth/tokens` is unused."""

    def _issue_token(_req: _OAuthTokenRequest) -> tuple[int, str, bytes, dict[str, str]]:
        payload = json.dumps({"access_token": "ext-idp-token", "token_type": "Bearer", "expires_in": 3600}).encode(
            "utf-8"
        )
        return 200, "application/json", payload, {}

    oauth_server = _MockOAuthServer(_issue_token)
    proxy = _OAuthCatalogProxy(
        iceberg_rest_endpoint,
        token_handler=None,
        validate_bearer=lambda _m, _p, auth: auth == "Bearer ext-idp-token",
    )
    ns = f"oauth_ext_{uuid.uuid4().hex[:8]}"
    try:
        catalog_list = (
            f'[{{name="sail", type="iceberg-rest", uri="{proxy.url}", '
            f'oauth_server_uri="{oauth_server.url}/realms/iceberg/protocol/openid-connect/token", '
            'oauth_client_id="ext-client", oauth_client_secret="ext-secret-987", '
            'oauth_scope="catalog read", oauth_audience="https://catalog.example.com", '
            'oauth_resource="urn:iceberg:prod"}]'
        )
        with (
            isolated_spark_connect_server(mode="local", envs=_s3_envs(seaweedfs_host_endpoint, catalog_list)) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            try:
                spark.sql(f"CREATE NAMESPACE sail.{ns}")
                spark.sql(f"CREATE TABLE sail.{ns}.t (id INT) USING iceberg")
                spark.sql(f"INSERT INTO sail.{ns}.t VALUES (42)")  # noqa: S608
                assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t").collect()] == [42]  # noqa: S608

                assert proxy.oauth_requests == []
                assert len(oauth_server.requests) == 1
                req = oauth_server.requests[0]
                assert req.path == "/realms/iceberg/protocol/openid-connect/token"
                assert req.form == {
                    "grant_type": "client_credentials",
                    "client_id": "ext-client",
                    "client_secret": "ext-secret-987",
                    "scope": "catalog read",
                    "audience": "https://catalog.example.com",
                    "resource": "urn:iceberg:prod",
                }
                assert proxy.catalog_requests
                assert all(r.authorization == "Bearer ext-idp-token" for r in proxy.catalog_requests)
            finally:
                spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE")
    finally:
        proxy.close()
        oauth_server.close()


def test_iceberg_oauth_401_invalidation_and_retry(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
) -> None:
    """HTTP 401 on bootstrap `/v1/config` and on subsequent catalog calls invalidates and refreshes the cached token."""
    lock = threading.Lock()
    token_seq = [0]
    revoked: set[str] = set()
    bootstrap_rejected = [False]
    create_ns_rejected = [False]

    def _issue_token(_req: _OAuthTokenRequest) -> tuple[int, str, bytes, dict[str, str]]:
        with lock:
            token_seq[0] += 1
            tok = f"retry-tok-{token_seq[0]}"
        payload = json.dumps({"access_token": tok, "token_type": "Bearer", "expires_in": 3600}).encode("utf-8")
        return 200, "application/json", payload, {}

    def _validate(method: str, req_path: str, auth: str | None) -> bool:
        with lock:
            if auth is None or not auth.startswith("Bearer "):
                return False
            tok = auth.removeprefix("Bearer ")
            if tok in revoked:
                return False
            if method == "GET" and req_path == "/v1/config" and not bootstrap_rejected[0]:
                bootstrap_rejected[0] = True
                revoked.add(tok)
                return False
            if method == "POST" and req_path == "/v1/namespaces" and not create_ns_rejected[0]:
                create_ns_rejected[0] = True
                revoked.add(tok)
                return False
            return True

    proxy = _OAuthCatalogProxy(iceberg_rest_endpoint, token_handler=_issue_token, validate_bearer=_validate)
    ns = f"oauth_retry_{uuid.uuid4().hex[:8]}"
    try:
        catalog_list = (
            f'[{{name="sail", type="iceberg-rest", uri="{proxy.url}", '
            'oauth_client_id="retry-client", oauth_client_secret="retry-secret-456"}]'
        )
        with (
            isolated_spark_connect_server(mode="local", envs=_s3_envs(seaweedfs_host_endpoint, catalog_list)) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            try:
                spark.sql(f"CREATE NAMESPACE sail.{ns}")
                namespaces = [r.name for r in spark.sql(f"SHOW NAMESPACES IN sail LIKE '{ns}'").collect()]
                assert namespaces == [ns]

                # Token 1 rejected on /v1/config -> refreshed to token 2.
                # Token 2 rejected on POST /v1/namespaces -> refreshed to token 3.
                assert len(proxy.oauth_requests) == 3
                assert revoked == {"retry-tok-1", "retry-tok-2"}
            finally:
                spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE")
    finally:
        proxy.close()


def test_iceberg_oauth_jwt_exp_refresh_without_expires_in(
    warm_iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
) -> None:
    """When `expires_in` is omitted, Sail extracts the JWT `exp` claim and proactively refreshes before expiry."""
    lock = threading.Lock()
    issued: list[str] = []
    issued_at: list[float] = []

    def _issue_token(_req: _OAuthTokenRequest) -> tuple[int, str, bytes, dict[str, str]]:
        with lock:
            idx = len(issued) + 1
            ttl = 12 if idx == 1 else 3600
            jwt_token = _make_jwt(int(time.time()) + ttl, f"user-{idx}")
            issued.append(jwt_token)
            issued_at.append(time.monotonic())
        payload = json.dumps({"access_token": jwt_token, "token_type": "Bearer"}).encode("utf-8")
        return 200, "application/json", payload, {}

    def _validate(_m: str, _p: str, auth: str | None) -> bool:
        with lock:
            return bool(issued) and auth == f"Bearer {issued[-1]}"

    oauth_server = _MockOAuthServer(_issue_token)
    proxy = _OAuthCatalogProxy(warm_iceberg_rest_endpoint, validate_bearer=_validate)
    try:
        catalog_list = (
            f'[{{name="sail", type="iceberg-rest", uri="{proxy.url}", '
            f'oauth_server_uri="{oauth_server.url}/token", '
            'oauth_client_id="jwt-client", oauth_client_secret="jwt-secret-789"}]'
        )
        with (
            isolated_spark_connect_server(mode="local", envs=_s3_envs(seaweedfs_host_endpoint, catalog_list)) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            spark.sql("SHOW NAMESPACES IN sail").collect()
            spark.sql("SHOW NAMESPACES IN sail").collect()
            assert len(oauth_server.requests) == 1

            # For ttl=12s, ratio-clamped margin is 3s (refresh at 9s), leaving buffer for
            # sub-second JWT exp rounding and CI scheduling jitter.
            remaining = 10.2 - (time.monotonic() - issued_at[0])
            if remaining > 0:
                time.sleep(remaining)
            proxy.clear_catalog_requests()
            spark.sql("SHOW NAMESPACES IN sail").collect()
            assert len(oauth_server.requests) == 2
            assert all(r.authorization == f"Bearer {issued[1]}" for r in proxy.catalog_requests)
    finally:
        proxy.close()
        oauth_server.close()


def test_iceberg_oauth_no_redirect_and_secret_redaction(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
) -> None:
    """OAuth token requests never follow redirects and scrub secrets from structured and plain-text errors."""
    secret = "s3cr3t-oauth-value-xyz"

    with _redirect_trap() as (trap_url, trap_hits):
        redirect_oauth = _MockOAuthServer(
            lambda _req: (307, "application/json", b"{}", {"Location": f"{trap_url}/steal-secret"})
        )
        try:
            catalog_list = (
                f'[{{name="sail", type="iceberg-rest", uri="{iceberg_rest_endpoint}", '
                f'oauth_server_uri="{redirect_oauth.url}/token", '
                f'oauth_client_id="redir-client", oauth_client_secret="{secret}"}}]'
            )
            with (
                isolated_spark_connect_server(
                    mode="local", envs=_s3_envs(seaweedfs_host_endpoint, catalog_list)
                ) as server,
                spark_session_factory(server.remote) as sessions,
            ):
                spark = sessions.create()
                with pytest.raises(Exception) as exc:  # noqa: PT011
                    spark.sql("SHOW NAMESPACES IN sail").collect()
                msg = str(exc.value)
                assert "307" in msg
                assert secret not in msg
            assert len(redirect_oauth.requests) == 1
            assert trap_hits == []
        finally:
            redirect_oauth.close()

    json_error_body = (
        f'{{"error":"invalid_client","error_description":"Bad client secret {secret} '
        r'and escaped \u00733cr3t-oauth-value-xyz"}'
    ).encode()
    json_error_oauth = _MockOAuthServer(lambda _req: (400, "application/json", json_error_body, {}))
    try:
        catalog_list = (
            f'[{{name="sail", type="iceberg-rest", uri="{iceberg_rest_endpoint}", '
            f'oauth_server_uri="{json_error_oauth.url}/token", '
            f'oauth_client_id="bad-client", oauth_client_secret="{secret}"}}]'
        )
        with (
            isolated_spark_connect_server(mode="local", envs=_s3_envs(seaweedfs_host_endpoint, catalog_list)) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            with pytest.raises(Exception) as exc:  # noqa: PT011
                spark.sql("SHOW NAMESPACES IN sail").collect()
            msg = str(exc.value)
            assert "invalid_client" in msg
            assert "[REDACTED]" in msg
            assert secret not in msg
            assert "3cr3t-oauth-value-xyz" not in msg
    finally:
        json_error_oauth.close()

    text_error_oauth = _MockOAuthServer(
        lambda _req: (
            500,
            "text/plain",
            f"<html>internal failure leaking {secret}</html>".encode(),
            {},
        )
    )
    try:
        catalog_list = (
            f'[{{name="sail", type="iceberg-rest", uri="{iceberg_rest_endpoint}", '
            f'oauth_server_uri="{text_error_oauth.url}/token", '
            f'oauth_client_id="err-client", oauth_client_secret="{secret}"}}]'
        )
        with (
            isolated_spark_connect_server(mode="local", envs=_s3_envs(seaweedfs_host_endpoint, catalog_list)) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            with pytest.raises(Exception) as exc:  # noqa: PT011
                spark.sql("SHOW NAMESPACES IN sail").collect()
            msg = str(exc.value)
            assert "500" in msg
            assert secret not in msg
            assert "internal failure" not in msg
    finally:
        text_error_oauth.close()


@pytest.mark.parametrize("source", ["client_secret", "cookie", "x-auth"])
def test_iceberg_oauth_short_secret_omits_token_error_details(source: str) -> None:
    """A short secret echoed by the token endpoint must stay out of Spark errors."""
    secret = "Q9x"
    auth = {
        "client_secret": f'oauth_client_secret="{secret}"',
        "cookie": f'oauth_client_secret="client-secret", headers={{Cookie="session={secret}"}}',
        "x-auth": f'oauth_client_secret="client-secret", headers={{X-Auth="Bearer {secret}"}}',
    }[source]

    def _reject(req: _OAuthTokenRequest) -> tuple[int, str, bytes, dict[str, str]]:
        if source == "client_secret":
            value = req.form["client_secret"]
        else:
            value = req.headers[source].removeprefix("session=" if source == "cookie" else "Bearer ")
        payload = json.dumps({"error": f"invalid_{value}", "error_description": f"Rejected secret {value}"})
        return 400, "application/json", payload.encode(), {}

    oauth = _MockOAuthServer(_reject)
    try:
        catalog = f'[{{name="sail", type="iceberg-rest", uri="{oauth.url}", {auth}}}]'
        with (
            isolated_spark_connect_server(envs={"SAIL_CATALOG__LIST": catalog}) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            with pytest.raises(Exception, match="OAuth token request failed with status 400") as exc:
                spark.sql("SHOW NAMESPACES IN sail").collect()
            assert secret not in str(exc.value)
            assert "Rejected secret" not in str(exc.value)
    finally:
        oauth.close()


def test_iceberg_deprecated_oauth_access_token_alias(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
) -> None:
    """Deprecated `oauth_access_token` continues to work as an alias of `bearer_access_token`."""
    expected_token = "legacy-bearer-token-123"
    proxy = _OAuthCatalogProxy(
        iceberg_rest_endpoint,
        validate_bearer=lambda _m, _p, auth: auth == f"Bearer {expected_token}",
    )
    ns = f"oauth_alias_{uuid.uuid4().hex[:8]}"
    try:
        catalog_list = (
            f'[{{name="sail", type="iceberg-rest", uri="{proxy.url}", oauth_access_token="{expected_token}"}}]'
        )
        with (
            isolated_spark_connect_server(mode="local", envs=_s3_envs(seaweedfs_host_endpoint, catalog_list)) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            try:
                spark.sql(f"CREATE NAMESPACE sail.{ns}")
                namespaces = [r.name for r in spark.sql(f"SHOW NAMESPACES IN sail LIKE '{ns}'").collect()]
                assert namespaces == [ns]
                assert proxy.oauth_requests == []
                assert proxy.catalog_requests
                assert all(r.authorization == f"Bearer {expected_token}" for r in proxy.catalog_requests)
            finally:
                spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE")
    finally:
        proxy.close()


def test_iceberg_oauth_secret_only_horizon_style(
    warm_iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
) -> None:
    """Secret-only OAuth (Horizon PAT style) omits client_id, preserves colons, and sends Content-Length commits."""
    pat_secret = "ver:1-hint:abc:horizon-pat-secret"
    expected_scope = "session:role:DATA_ENGINEER"
    issued_token = "horizon-access-token-1"

    def _issue_token(_req: _OAuthTokenRequest) -> tuple[int, str, bytes, dict[str, str]]:
        payload = json.dumps(
            {
                "access_token": issued_token,
                "token_type": "Bearer",
                "expires_in": 3600,
            }
        ).encode("utf-8")
        return 200, "application/json", payload, {}

    proxy = _OAuthCatalogProxy(
        warm_iceberg_rest_endpoint,
        token_handler=_issue_token,
        validate_bearer=lambda _m, _p, auth: auth == f"Bearer {issued_token}",
    )
    ns = f"HORIZON_NS_{uuid.uuid4().hex[:8].upper()}"
    table = f"sail.{ns}.TEST_TABLE"
    try:
        catalog_list = (
            f'[{{name="sail", type="iceberg-rest", uri="{proxy.url}", '
            f'oauth_client_secret="{pat_secret}", oauth_scope="{expected_scope}"}}]'
        )
        with (
            isolated_spark_connect_server(mode="local", envs=_s3_envs(seaweedfs_host_endpoint, catalog_list)) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            try:
                spark.sql(f"CREATE NAMESPACE sail.{ns}")
                spark.sql(f"CREATE TABLE {table} (id INT, name STRING) USING iceberg")
                spark.sql(f"INSERT INTO {table} VALUES (1, 'alpha'), (2, 'beta')")  # noqa: S608
                rows = [
                    (r.id, r.name)
                    for r in spark.sql(f"SELECT id, name FROM {table} ORDER BY id").collect()  # noqa: S608
                ]
                assert rows == [(1, "alpha"), (2, "beta")]

                assert len(proxy.oauth_requests) == 1
                oauth_req = proxy.oauth_requests[0]
                assert oauth_req.form == {
                    "grant_type": "client_credentials",
                    "client_secret": pat_secret,
                    "scope": expected_scope,
                }
                assert "content-length" in oauth_req.headers
                assert "transfer-encoding" not in oauth_req.headers
                post_requests = [r for r in proxy.catalog_requests if r.method == "POST"]
                assert post_requests
                assert all(r.content_length is not None and r.transfer_encoding is None for r in post_requests), (
                    post_requests
                )
            finally:
                spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE")
    finally:
        proxy.close()


@pytest.mark.parametrize(
    ("extra_options", "expected_pattern"),
    [
        ('oauth_client_id="only-id"', r"requires 'oauth_client_secret'"),
        ('oauth_server_uri="https://auth.example.com/token"', r"require 'oauth_client_secret'"),
        (
            'oauth_client_secret="pat-only", bearer_access_token="tok"',
            r"cannot be combined",
        ),
        (
            'oauth_client_id="cid", oauth_client_secret="csec", oauth_access_token="legacy"',
            r"cannot be combined",
        ),
        (
            'oauth_client_id="cid", oauth_client_secret="csec", bearer_access_token="tok"',
            r"cannot be combined",
        ),
        (
            'oauth_client_id="cid", oauth_client_secret="csec", username="u", password="p"',
            r"cannot be combined",
        ),
    ],
)
def test_iceberg_oauth_invalid_config_rejected(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
    extra_options: str,
    expected_pattern: str,
) -> None:
    """Conflicting or incomplete OAuth catalog configurations are rejected with clear errors."""
    from pyspark.sql.connect.session import SparkSession as ConnectSparkSession

    catalog_list = f'[{{name="sail", type="iceberg-rest", uri="{iceberg_rest_endpoint}", {extra_options}}}]'
    with isolated_spark_connect_server(mode="local", envs=_s3_envs(seaweedfs_host_endpoint, catalog_list)) as server:
        session = ConnectSparkSession(connection=server.remote)
        patch_spark_connect_session(session)
        try:
            with pytest.raises(Exception, match=expected_pattern):
                session.conf.get("spark.sql.session.timeZone")
        finally:
            session.stop()
