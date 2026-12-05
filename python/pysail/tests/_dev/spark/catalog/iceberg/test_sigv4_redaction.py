# SPDX-License-Identifier: Apache-2.0

"""Iceberg REST SigV4 response-body secret redaction against real `apache/iceberg-rest-fixture:1.10.1`."""

from __future__ import annotations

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
    from collections.abc import Generator


def _start_sigv4_fault_proxy(
    target: str,
) -> tuple[ThreadingHTTPServer, threading.Thread, list[tuple[str, str, str | None]]]:
    records: list[tuple[str, str, str | None]] = []
    lock = threading.Lock()
    fault_armed = {"config_bad_200": True}

    class _Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            del format, args

        def _handle(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length) if length > 0 else b""
            auth = self.headers.get("Authorization")
            path_only = urlsplit(self.path).path
            with lock:
                records.append((self.command, self.path, auth))
                inject = self.command == "GET" and path_only == "/v1/config" and fault_armed["config_bad_200"]
                if inject:
                    fault_armed["config_bad_200"] = False

            if inject:
                payload = json.dumps({"overrides": "echoed-secret", "defaults": {}}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.send_header("Connection", "close")
                self.end_headers()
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
                url=f"{target.rstrip('/')}{self.path}",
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

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread, records


@pytest.fixture(scope="module")
def sigv4_proxy(
    iceberg_rest_endpoint: str,
) -> Generator[tuple[str, list[tuple[str, str, str | None]]], None, None]:
    server, thread, records = _start_sigv4_fault_proxy(iceberg_rest_endpoint)
    try:
        yield f"http://127.0.0.1:{server.server_port}", records
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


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
