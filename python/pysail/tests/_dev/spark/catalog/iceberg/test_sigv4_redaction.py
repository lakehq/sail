# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S105
"""Iceberg REST response-body, redirect, and credential redaction against real `apache/iceberg-rest-fixture:1.10.1`."""

from __future__ import annotations

import base64
import json
import threading
import uuid
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING
from urllib.parse import unquote, urlsplit

import pytest
import requests

from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.spark.session import spark_session_factory

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterator, Mapping

    _FaultResponse = tuple[int, str, bytes] | tuple[int, str, bytes, Mapping[str, str]]
    _FaultFactory = Callable[[str | None, Mapping[str, str]], _FaultResponse]


@pytest.fixture(scope="module", autouse=True)
def spark_doctest() -> None:
    """Skip default `spark` / `remote` autouse fixture; tests manage isolated servers directly."""


class _IcebergFaultProxy:
    """Thin HTTP reverse proxy over real `apache/iceberg-rest-fixture:1.10.1` with one-shot fault injection."""

    def __init__(self, target: str) -> None:
        self._target = target.rstrip("/")
        self._lock = threading.Lock()
        self.records: list[tuple[str, str, str | None, str | None]] = []
        self._faults: list[tuple[str, Callable[[str], bool], _FaultFactory]] = []

        proxy = self

        class _Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                del format, args

            def _handle(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length) if length > 0 else b""
                auth = self.headers.get("Authorization")
                req_headers = {k.lower(): v for k, v in self.headers.items()}
                fault_factory = proxy.record_and_pop_fault(
                    self.command,
                    self.path,
                    auth,
                    req_headers.get("x-amz-security-token"),
                )

                if fault_factory is not None:
                    result = fault_factory(auth, req_headers)
                    if len(result) == 4:
                        status, content_type, payload, extra_headers = result
                    else:
                        status, content_type, payload = result
                        extra_headers = {}
                    self.send_response(status)
                    for k, v in extra_headers.items():
                        self.send_header(k, v)
                    self.send_header("Content-Type", content_type)
                    self.send_header("Content-Length", str(len(payload)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    if self.command != "HEAD" and payload:
                        self.wfile.write(payload)
                    self.close_connection = True
                    return

                forward_headers = {
                    k: v
                    for k, v in self.headers.items()
                    if k.lower() not in ("host", "content-length", "connection", "transfer-encoding")
                }
                resp = requests.request(
                    method=self.command,
                    url=f"{proxy.target}{self.path}",
                    headers=forward_headers,
                    data=body or None,
                    timeout=30,
                )
                payload = resp.content
                self.send_response(resp.status_code)
                for k, v in resp.headers.items():
                    if k.lower() in ("transfer-encoding", "connection", "content-length", "content-encoding"):
                        continue
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(payload)))
                self.send_header("Connection", "close")
                self.end_headers()
                if self.command != "HEAD" and payload:
                    self.wfile.write(payload)
                self.close_connection = True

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

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self._server.server_port}"

    def record_and_pop_fault(
        self,
        command: str,
        path: str,
        auth: str | None,
        security_token: str | None,
    ) -> _FaultFactory | None:
        path_only = unquote(urlsplit(path).path)
        with self._lock:
            self.records.append((command, path, auth, security_token))
            for idx, (method, pred, factory) in enumerate(self._faults):
                if method == command and pred(path_only):
                    self._faults.pop(idx)
                    return factory
        return None

    def add_fault(
        self,
        method: str,
        path_predicate: Callable[[str], bool],
        factory: _FaultFactory,
    ) -> None:
        with self._lock:
            self._faults.append((method, path_predicate, factory))

    def clear_records(self) -> None:
        with self._lock:
            self.records.clear()

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=10)


@contextmanager
def _redirect_trap_server() -> Iterator[tuple[str, list[tuple[str, str]]]]:
    """Local HTTP listener that records any unexpected request if a redirect is followed."""
    hits: list[tuple[str, str]] = []
    lock = threading.Lock()

    class _TrapHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            del format, args

        def _record(self) -> None:
            with lock:
                hits.append((self.command, self.path))
            payload = b"unexpected redirect follow"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Connection", "close")
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(payload)
            self.close_connection = True

        do_GET = _record  # noqa: N815
        do_POST = _record  # noqa: N815
        do_DELETE = _record  # noqa: N815
        do_HEAD = _record  # noqa: N815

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


@pytest.fixture(scope="module")
def sigv4_proxy(
    iceberg_rest_endpoint: str,
) -> Generator[tuple[str, list[tuple[str, str, str | None, str | None]]], None, None]:
    proxy = _IcebergFaultProxy(iceberg_rest_endpoint)
    proxy.add_fault(
        "GET",
        lambda p: p == "/v1/config",
        lambda _auth, _headers: (
            200,
            "application/json",
            json.dumps({"overrides": "echoed-secret", "defaults": {}}).encode(),
        ),
    )
    try:
        yield proxy.url, proxy.records
    finally:
        proxy.close()


def _assert_absent(message: str, forbidden: list[str]) -> None:
    for item in forbidden:
        assert item not in message, f"leaked {item!r} in error message: {message}"


def test_iceberg_sigv4_invalid_response_body_redacts_secret(
    sigv4_proxy: tuple[str, list[tuple[str, str, str | None, str | None]]],
) -> None:
    """Iceberg REST SigV4 client redacts invalid 200 response bodies (never echoes secret payload)."""
    proxy_uri, records = sigv4_proxy
    catalog_list = (
        f'[{{name="sigv4_ice", type="iceberg-rest", uri="{proxy_uri}", '
        'sigv4_enabled=true, signing_region="us-east-1", signing_name="execute-api"}]'
    )
    with (
        isolated_spark_connect_server(
            mode="local",
            envs={
                "SAIL_CATALOG__LIST": catalog_list,
                "AWS_ACCESS_KEY_ID": "admin",
                "AWS_SECRET_ACCESS_KEY": "password",
                "AWS_REGION": "us-east-1",
                "AWS_ALLOW_HTTP": "true",
            },
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        with pytest.raises(Exception, match=r"(?i)invalid response body") as exc:
            spark.sql("SHOW NAMESPACES IN sigv4_ice").collect()
        assert "echoed-secret" not in str(exc.value)
        config_reqs = [r for r in records if r[0] == "GET" and urlsplit(r[1]).path == "/v1/config"]
        assert config_reqs, records
        assert config_reqs[0][2] is not None, config_reqs[0]
        assert config_reqs[0][2].startswith("AWS4-HMAC-SHA256 "), config_reqs[0]
        # Next request forwards to the real apache/iceberg-rest-fixture:1.10.1 container and succeeds!
        spark.sql("SHOW NAMESPACES IN sigv4_ice").collect()


def test_iceberg_sigv4_409_redaction_fail_closed_allowlist_and_redirect_blocking(
    iceberg_rest_endpoint: str,
) -> None:
    """SigV4 catalog strips 409 detail, enforces fail-closed signed allowlist, redacts SigV4/STS secrets,
    and rejects 302 redirects without following or leaking Location targets."""
    akid = "AKIAEXAMPLECANARY9011"
    secret_key = "SIGV4-SECRET/KEY+CANARY=9011"
    sts_token = "IQoJb3JpZ2luX2VjEC-CANARY-STS/TOKEN=="
    escaped_sts = sts_token.replace("=", r"\u003d").replace("/", r"\/")
    canary_409_detail = "CANARY_SIGV4_409_LOC_TAKEN"
    canary_ae_msg = "CANARY_SIGV4_AE_MSG"
    canary_ae_extra = "CANARY_SIGV4_AE_EXTRA"
    canary_500_plain = "CANARY_SIGV4_PLAIN_500"
    canary_500_msg = "CANARY_SIGV4_JSON_500_MSG"
    canary_500_extra = "CANARY_SIGV4_JSON_500_EXTRA"
    canary_redirect = "CANARY_SIGV4_REDIRECT_SECRET"

    all_forbidden = [
        akid,
        secret_key,
        sts_token,
        escaped_sts,
        canary_409_detail,
        canary_ae_msg,
        canary_ae_extra,
        canary_500_plain,
        canary_500_msg,
        canary_500_extra,
        canary_redirect,
    ]

    ns = f"sigv4_redact_{uuid.uuid4().hex[:8]}"
    tbl_loc = f"loc_taken_{uuid.uuid4().hex[:8]}"
    tbl_ae = f"ae_tbl_{uuid.uuid4().hex[:8]}"

    proxy = _IcebergFaultProxy(iceberg_rest_endpoint)
    try:
        catalog_list = (
            f'[{{name="sigv4_ice", type="iceberg-rest", uri="{proxy.url}", '
            'sigv4_enabled=true, signing_region="us-east-1", signing_name="execute-api"}]'
        )
        with (
            _redirect_trap_server() as (trap_url, trap_hits),
            isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__LIST": catalog_list,
                    "SAIL_CATALOG__DEFAULT_CATALOG": "sigv4_ice",
                    "AWS_ACCESS_KEY_ID": akid,
                    "AWS_SECRET_ACCESS_KEY": secret_key,
                    "AWS_SESSION_TOKEN": sts_token,
                    "AWS_REGION": "us-east-1",
                    "AWS_ALLOW_HTTP": "true",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS sigv4_ice.{ns}").collect()
            signed_reqs = [r for r in proxy.records if r[2] and r[2].startswith("AWS4-HMAC-SHA256 ")]
            assert signed_reqs, proxy.records
            assert any(r[3] == sts_token for r in signed_reqs), signed_reqs

            # 1. Migration Case 2(a): 409 LocationAlreadyTaken on CREATE TABLE reports HTTP 409 Conflict
            # without leaking error detail, location, or SigV4 secrets.
            proxy.add_fault(
                "POST",
                lambda p: p.endswith(f"/namespaces/{ns}/tables"),
                lambda auth, headers: (
                    409,
                    "application/json",
                    json.dumps(
                        {
                            "error": {
                                "code": 409,
                                "type": "LocationAlreadyTaken",
                                "message": (
                                    f"Location s3://b/t is taken {canary_409_detail} "
                                    f"auth={auth} tok={headers.get('x-amz-security-token')}"
                                ),
                            }
                        }
                    ).encode("utf-8"),
                ),
            )
            with pytest.raises(Exception, match=r"HTTP 409 Conflict") as exc_409:
                spark.sql(f"CREATE TABLE sigv4_ice.{ns}.{tbl_loc} (id BIGINT) USING iceberg").collect()
            msg_409 = str(exc_409.value)
            assert "LocationAlreadyTaken" not in msg_409, msg_409
            assert "s3://b/t" not in msg_409, msg_409
            assert "already exists" not in msg_409.lower(), msg_409
            _assert_absent(msg_409, all_forbidden)

            # 2. Fail-closed signed error allowlist preserves error.type=AlreadyExistsException
            # so CREATE TABLE still classifies as AlreadyExists while stripping message & extra fields.
            proxy.add_fault(
                "POST",
                lambda p: p.endswith(f"/namespaces/{ns}/tables"),
                lambda _auth, _headers: (
                    409,
                    "application/json",
                    json.dumps(
                        {
                            "error": {
                                "code": 409,
                                "type": "AlreadyExistsException",
                                "message": f"table exists {canary_ae_msg} {sts_token}",
                            },
                            "secret": canary_ae_extra,
                        }
                    ).encode("utf-8"),
                ),
            )
            with pytest.raises(Exception, match=r"(?i)already exists") as exc_ae:
                spark.sql(f"CREATE TABLE sigv4_ice.{ns}.{tbl_ae} (id BIGINT) USING iceberg").collect()
            _assert_absent(str(exc_ae.value), all_forbidden)

            # 3. Raw plain-text HTTP 500 echoing Authorization + X-Amz-Security-Token is redacted.
            proxy.add_fault(
                "GET",
                lambda p: p.endswith("/namespaces"),
                lambda auth, headers: (
                    500,
                    "text/plain",
                    f"sigv4 crash {auth} {headers.get('x-amz-security-token')} {canary_500_plain}".encode(),
                ),
            )
            with pytest.raises(Exception, match=r"500") as exc_plain:
                spark.sql("SHOW NAMESPACES IN sigv4_ice").collect()
            _assert_absent(str(exc_plain.value), all_forbidden)

            # 4. Structured JSON HTTP 500 echoing JSON-escaped STS token + message + extra field
            # drops message and extra field under signed fail-closed allowlist.
            proxy.add_fault(
                "GET",
                lambda p: p.endswith("/namespaces"),
                lambda auth, _headers: (
                    500,
                    "application/json",
                    (
                        '{"error":{"message":"sigv4 err '
                        + escaped_sts
                        + " "
                        + (auth or "")
                        + " "
                        + canary_500_msg
                        + '","type":"InternalServerError","code":500},"secret":"'
                        + canary_500_extra
                        + '"}'
                    ).encode("utf-8"),
                ),
            )
            with pytest.raises(Exception, match=r"500") as exc_json:
                spark.sql("SHOW NAMESPACES IN sigv4_ice").collect()
            _assert_absent(str(exc_json.value), all_forbidden)

            # 5. HTTP 302 redirect with sensitive Location target is rejected without following or leaking.
            proxy.add_fault(
                "GET",
                lambda p: p.endswith("/namespaces"),
                lambda auth, headers: (
                    302,
                    "text/plain",
                    f"redirecting {auth} {headers.get('x-amz-security-token')}".encode(),
                    {"Location": f"{trap_url}/steal?token={canary_redirect}"},
                ),
            )
            with pytest.raises(Exception, match=r"302") as exc_302:
                spark.sql("SHOW NAMESPACES IN sigv4_ice").collect()
            assert trap_hits == [], f"SigV4 client unexpectedly followed redirect: {trap_hits}"
            _assert_absent(str(exc_302.value), all_forbidden)

            # 6. Real container succeeds immediately afterward.
            spark.sql("SHOW NAMESPACES IN sigv4_ice").collect()
    finally:
        proxy.close()


def test_iceberg_non_sigv4_bearer_and_basic_redaction(
    iceberg_rest_endpoint: str,
) -> None:
    """Non-SigV4 Bearer and Basic Iceberg REST clients redact malformed 2xx bodies, raw plain-text 500s,
    echoed Authorization credentials (including JSON-escaped \\u003d and decoded Basic passwords),
    extra non-message JSON fields, and 302 redirects (Policy::none()) on `/v1/config` and `/v1/namespaces`."""
    bearer_token = "ICE-BEARER-TOK=VAL/9013=="
    basic_user = "iceuser"
    basic_pass = "ICE-BASIC-PASS=VAL/9014"
    basic_user_pass = f"{basic_user}:{basic_pass}"
    basic_b64 = base64.b64encode(basic_user_pass.encode("utf-8")).decode("ascii")

    escaped_bearer = bearer_token.replace("=", r"\u003d").replace("/", r"\/")
    escaped_b64 = basic_b64.replace("=", r"\u003d").replace("/", r"\/")
    escaped_basic_pass = basic_pass.replace("=", r"\u003d").replace("/", r"\/")

    canary_cfg_200 = "CANARY_ICE_CFG_OVR_9013"
    canary_ns_200 = "CANARY_ICE_NS_200_9015"
    canary_extra_500 = "CANARY_EXTRA_500"
    canary_plain_500 = "CANARY_RAW_PLAIN_500"
    canary_redirect = "CANARY_NON_SIGV4_REDIRECT_9016"

    all_forbidden = [
        bearer_token,
        escaped_bearer,
        basic_b64,
        escaped_b64,
        basic_user_pass,
        basic_pass,
        escaped_basic_pass,
        canary_cfg_200,
        canary_ns_200,
        canary_extra_500,
        canary_plain_500,
        canary_redirect,
    ]

    proxy = _IcebergFaultProxy(iceberg_rest_endpoint)
    try:
        catalog_list = (
            f'[{{name="bearer_ice", type="iceberg-rest", uri="{proxy.url}", '
            f'bearer_access_token="{bearer_token}"}}, '
            f'{{name="basic_ice", type="iceberg-rest", uri="{proxy.url}", '
            f'username="{basic_user}", password="{basic_pass}"}}]'
        )
        with (
            _redirect_trap_server() as (trap_url, trap_hits),
            isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__LIST": catalog_list,
                    "SAIL_CATALOG__DEFAULT_CATALOG": "bearer_ice",
                    "AWS_ACCESS_KEY_ID": "admin",
                    "AWS_SECRET_ACCESS_KEY": "password",
                    "AWS_REGION": "us-east-1",
                    "AWS_ALLOW_HTTP": "true",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()

            cases = [
                (
                    "bearer_ice",
                    f"Bearer {bearer_token}",
                    (
                        '{"error":{"message":"rejected bearer '
                        + escaped_bearer
                        + " and Bearer "
                        + bearer_token
                        + '","type":"InternalServerError","code":500},"secret":"'
                        + canary_extra_500
                        + '"}'
                    ).encode("utf-8"),
                ),
                (
                    "basic_ice",
                    f"Basic {basic_b64}",
                    (
                        '{"error":{"message":"rejected basic '
                        + escaped_b64
                        + " creds "
                        + basic_user
                        + ":"
                        + escaped_basic_pass
                        + " pass "
                        + basic_pass
                        + '","type":"InternalServerError","code":500},"secret":"'
                        + canary_extra_500
                        + '"}'
                    ).encode("utf-8"),
                ),
            ]

            for catalog_name, expected_auth, structured_500_body in cases:
                # 1. GET /v1/config malformed HTTP 200 drops serde_json::Error and redacts canary.
                proxy.clear_records()
                proxy.add_fault(
                    "GET",
                    lambda p: p == "/v1/config",
                    lambda _auth, _headers: (
                        200,
                        "application/json",
                        json.dumps({"overrides": canary_cfg_200, "defaults": {}}).encode("utf-8"),
                    ),
                )
                with pytest.raises(Exception, match=r"(?i)invalid response body") as exc:
                    spark.sql(f"SHOW NAMESPACES IN {catalog_name}").collect()
                _assert_absent(str(exc.value), all_forbidden)
                cfg_reqs = [r for r in proxy.records if r[0] == "GET" and urlsplit(r[1]).path == "/v1/config"]
                assert cfg_reqs
                assert cfg_reqs[0][2] == expected_auth, cfg_reqs[0]

                # 2. GET /v1/config raw plain-text HTTP 500 echoing Authorization + decoded Basic password.
                proxy.add_fault(
                    "GET",
                    lambda p: p == "/v1/config",
                    lambda auth, _headers: (
                        500,
                        "text/plain",
                        f"proxy crash echoing {auth} decoded {basic_user_pass} {canary_plain_500}".encode(),
                    ),
                )
                with pytest.raises(Exception, match=r"500") as exc:
                    spark.sql(f"SHOW NAMESPACES IN {catalog_name}").collect()
                _assert_absent(str(exc.value), all_forbidden)

                # 3. GET /v1/config structured IcebergErrorResponse HTTP 500 echoing JSON-escaped secrets + extra field.
                proxy.add_fault(
                    "GET",
                    lambda p: p == "/v1/config",
                    lambda _auth, _headers, body=structured_500_body: (500, "application/json", body),
                )
                with pytest.raises(Exception, match=r"500") as exc:
                    spark.sql(f"SHOW NAMESPACES IN {catalog_name}").collect()
                msg = str(exc.value)
                assert "[REDACTED]" in msg, msg
                _assert_absent(msg, all_forbidden)

                # 4. Next query forwards GET /v1/config and GET /v1/namespaces to real container and succeeds.
                spark.sql(f"SHOW NAMESPACES IN {catalog_name}").collect()

                # 5. Non-config endpoint (GET /v1/namespaces): malformed HTTP 200 JSON.
                proxy.add_fault(
                    "GET",
                    lambda p: p.endswith("/namespaces"),
                    lambda _auth, _headers: (
                        200,
                        "application/json",
                        json.dumps({"namespaces": canary_ns_200}).encode("utf-8"),
                    ),
                )
                with pytest.raises(Exception, match=r"(?i)invalid response body") as exc:
                    spark.sql(f"SHOW NAMESPACES IN {catalog_name}").collect()
                _assert_absent(str(exc.value), all_forbidden)

                # 6. Non-config endpoint (GET /v1/namespaces): raw plain-text HTTP 500 echoing credentials.
                proxy.add_fault(
                    "GET",
                    lambda p: p.endswith("/namespaces"),
                    lambda auth, _headers: (
                        500,
                        "text/plain",
                        f"namespaces crash echoing {auth} decoded {basic_user_pass} {canary_plain_500}".encode(),
                    ),
                )
                with pytest.raises(Exception, match=r"500") as exc:
                    spark.sql(f"SHOW NAMESPACES IN {catalog_name}").collect()
                _assert_absent(str(exc.value), all_forbidden)

                # 7. Non-config endpoint (GET /v1/namespaces): structured IcebergErrorResponse HTTP 500.
                proxy.add_fault(
                    "GET",
                    lambda p: p.endswith("/namespaces"),
                    lambda _auth, _headers, body=structured_500_body: (500, "application/json", body),
                )
                with pytest.raises(Exception, match=r"500") as exc:
                    spark.sql(f"SHOW NAMESPACES IN {catalog_name}").collect()
                msg = str(exc.value)
                assert "[REDACTED]" in msg, msg
                _assert_absent(msg, all_forbidden)

                # 8. Unconditional Policy::none() redirect blocking on non-SigV4 catalogs.
                proxy.add_fault(
                    "GET",
                    lambda p: p.endswith("/namespaces"),
                    lambda auth, _headers: (
                        302,
                        "text/plain",
                        f"redirecting {auth} decoded {basic_user_pass}".encode(),
                        {"Location": f"{trap_url}/exfil?token={canary_redirect}"},
                    ),
                )
                with pytest.raises(Exception, match=r"302") as exc:
                    spark.sql(f"SHOW NAMESPACES IN {catalog_name}").collect()
                assert trap_hits == [], f"{catalog_name} unexpectedly followed redirect: {trap_hits}"
                _assert_absent(str(exc.value), all_forbidden)

                # 9. Real container succeeds immediately afterward.
                spark.sql(f"SHOW NAMESPACES IN {catalog_name}").collect()
    finally:
        proxy.close()


def test_iceberg_url_userinfo_redaction_with_bearer_token(
    iceberg_rest_endpoint: str,
) -> None:
    """URL userinfo passwords stay redacted even when a Bearer token overwrites reqwest's Basic header."""
    url_pass = "UrlPassWordSecret888"
    url_pass_encoded = "UrlPass%2BWord%3DSecret888"
    url_pass_decoded = "UrlPass+Word=Secret888"
    bearer_token = "BearerSecret999"

    forbidden = [url_pass, url_pass_encoded, url_pass_decoded, bearer_token]

    proxy = _IcebergFaultProxy(iceberg_rest_endpoint)
    try:
        netloc = urlsplit(proxy.url).netloc
        plain_uri = f"http://user:{url_pass}@{netloc}"
        encoded_uri = f"http://user:{url_pass_encoded}@{netloc}"
        catalog_list = (
            f'[{{name="userinfo_plain", type="iceberg-rest", uri="{plain_uri}", '
            f'bearer_access_token="{bearer_token}"}}, '
            f'{{name="userinfo_encoded", type="iceberg-rest", uri="{encoded_uri}", '
            f'bearer_access_token="{bearer_token}"}}]'
        )
        with (
            isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__LIST": catalog_list,
                    "SAIL_CATALOG__DEFAULT_CATALOG": "userinfo_plain",
                    "AWS_ACCESS_KEY_ID": "admin",
                    "AWS_SECRET_ACCESS_KEY": "password",
                    "AWS_REGION": "us-east-1",
                    "AWS_ALLOW_HTTP": "true",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()

            # 1. Plain URL password + Bearer token: HTTP 400 echoing both secrets must redact both.
            proxy.clear_records()
            proxy.add_fault(
                "GET",
                lambda p: p == "/v1/config",
                lambda auth, _headers: (
                    400,
                    "application/json",
                    json.dumps(
                        {
                            "error": {
                                "code": 400,
                                "type": "BadRequestException",
                                "message": f"Echo auth={auth} pass={url_pass} bearer={bearer_token}",
                            }
                        }
                    ).encode("utf-8"),
                ),
            )
            with pytest.raises(Exception, match=r"400") as exc_plain:
                spark.sql("SHOW NAMESPACES IN userinfo_plain").collect()
            msg_plain = str(exc_plain.value)
            assert "[REDACTED]" in msg_plain, msg_plain
            _assert_absent(msg_plain, forbidden)
            cfg_reqs = [r for r in proxy.records if r[0] == "GET" and urlsplit(r[1]).path == "/v1/config"]
            assert cfg_reqs
            assert cfg_reqs[0][2] == f"Bearer {bearer_token}", cfg_reqs[0]
            # Next request forwards to the real apache/iceberg-rest-fixture:1.10.1 container and succeeds.
            spark.sql("SHOW NAMESPACES IN userinfo_plain").collect()

            # 2. Percent-encoded URL password + Bearer token: both raw and percent-decoded forms stay redacted.
            proxy.clear_records()
            proxy.add_fault(
                "GET",
                lambda p: p == "/v1/config",
                lambda auth, _headers: (
                    400,
                    "application/json",
                    json.dumps(
                        {
                            "error": {
                                "code": 400,
                                "type": "BadRequestException",
                                "message": (
                                    f"Echo auth={auth} raw={url_pass_encoded} "
                                    f"dec={url_pass_decoded} bearer={bearer_token}"
                                ),
                            }
                        }
                    ).encode("utf-8"),
                ),
            )
            with pytest.raises(Exception, match=r"400") as exc_enc:
                spark.sql("SHOW NAMESPACES IN userinfo_encoded").collect()
            msg_enc = str(exc_enc.value)
            assert "[REDACTED]" in msg_enc, msg_enc
            _assert_absent(msg_enc, forbidden)
            spark.sql("SHOW NAMESPACES IN userinfo_encoded").collect()
    finally:
        proxy.close()
