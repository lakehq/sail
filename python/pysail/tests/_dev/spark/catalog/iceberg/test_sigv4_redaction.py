# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S105
"""Iceberg REST response-body and credential redaction against real `apache/iceberg-rest-fixture:1.10.1`."""

from __future__ import annotations

import base64
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

import pytest
import requests

from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.spark.session import spark_session_factory

if TYPE_CHECKING:
    from collections.abc import Callable, Generator


@pytest.fixture(scope="module", autouse=True)
def spark_doctest() -> None:
    """Skip default `spark` / `remote` autouse fixture; tests manage isolated servers directly."""


class _IcebergFaultProxy:
    """Thin HTTP reverse proxy over real `apache/iceberg-rest-fixture:1.10.1` with one-shot fault injection."""

    def __init__(self, target: str) -> None:
        self._target = target.rstrip("/")
        self._lock = threading.Lock()
        self.records: list[tuple[str, str, str | None]] = []
        self._faults: list[tuple[str, Callable[[str], bool], Callable[[str | None], tuple[int, str, bytes]]]] = []

        proxy = self

        class _Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                del format, args

            def _handle(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length) if length > 0 else b""
                auth = self.headers.get("Authorization")
                fault_factory = proxy.record_and_pop_fault(self.command, self.path, auth)

                if fault_factory is not None:
                    status, content_type, payload = fault_factory(auth)
                    self.send_response(status)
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
    ) -> Callable[[str | None], tuple[int, str, bytes]] | None:
        path_only = urlsplit(path).path
        with self._lock:
            self.records.append((command, path, auth))
            for idx, (method, pred, factory) in enumerate(self._faults):
                if method == command and pred(path_only):
                    self._faults.pop(idx)
                    return factory
        return None

    def add_fault(
        self,
        method: str,
        path_predicate: Callable[[str], bool],
        factory: Callable[[str | None], tuple[int, str, bytes]],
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


@pytest.fixture(scope="module")
def sigv4_proxy(
    iceberg_rest_endpoint: str,
) -> Generator[tuple[str, list[tuple[str, str, str | None]]], None, None]:
    proxy = _IcebergFaultProxy(iceberg_rest_endpoint)
    proxy.add_fault(
        "GET",
        lambda p: p == "/v1/config",
        lambda _auth: (200, "application/json", json.dumps({"overrides": "echoed-secret", "defaults": {}}).encode()),
    )
    try:
        yield proxy.url, proxy.records
    finally:
        proxy.close()


def test_iceberg_sigv4_invalid_response_body_redacts_secret(
    sigv4_proxy: tuple[str, list[tuple[str, str, str | None]]],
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


def _assert_absent(message: str, forbidden: list[str]) -> None:
    for item in forbidden:
        assert item not in message, f"leaked {item!r} in error message: {message}"


def test_iceberg_non_sigv4_bearer_and_basic_redaction(
    iceberg_rest_endpoint: str,
) -> None:
    """Non-SigV4 Bearer and Basic Iceberg REST clients redact malformed 2xx bodies, raw plain-text 500s,
    echoed Authorization credentials (including JSON-escaped \\u003d and decoded Basic passwords), and
    extra non-message JSON fields on both `/v1/config` and `/v1/namespaces`."""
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
                    lambda _auth: (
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
                    lambda auth: (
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
                    lambda _auth, body=structured_500_body: (500, "application/json", body),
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
                    lambda _auth: (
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
                    lambda auth: (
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
                    lambda _auth, body=structured_500_body: (500, "application/json", body),
                )
                with pytest.raises(Exception, match=r"500") as exc:
                    spark.sql(f"SHOW NAMESPACES IN {catalog_name}").collect()
                msg = str(exc.value)
                assert "[REDACTED]" in msg, msg
                _assert_absent(msg, all_forbidden)

                # 8. Real container succeeds immediately afterward.
                spark.sql(f"SHOW NAMESPACES IN {catalog_name}").collect()
    finally:
        proxy.close()
