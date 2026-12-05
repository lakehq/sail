# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""End-to-end Unity Catalog Delta REST API protocol, retry, fault, concurrency, and log-integrity tests.

Wraps the real OSS Unity Catalog (`uc-0.7.0`) container in a lightweight local HTTP fault-injection
proxy so every retry loop, commit reconciliation path, 409 rebase race, 429 backfill limit,
User-Agent check, and staged-commit integrity invariant is verified end-to-end against a real
Unity Catalog server and a subprocess-isolated Sail server.
"""

from __future__ import annotations

import json
import shutil
import threading
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, Any
from urllib.parse import unquote, urlsplit

import pytest
import requests
from pyspark.sql import SparkSession

from pysail.testing._dev.containers.unity_defaults import DEFAULT_CATALOG
from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.tests._dev.spark.catalog.unity.conftest import (
    _actions,
    _delta_commit_actions,
    _delta_commit_file,
    _location_to_path,
    _published_versions,
    _staged_delta_commit_files,
    _table_location,
    _unity_table_info,
)
from pysail.tests._dev.spark.delta.utils import _commits

if TYPE_CHECKING:
    from collections.abc import Callable, Generator
    from pathlib import Path


@dataclass
class _FaultRule:
    """One-shot or multi-shot HTTP fault rule matched by `(route_tag, method, path_predicate)`."""

    route_tag: str
    method: str
    path_predicate: Callable[[str], bool]
    action: str  # "respond" | "drop_tcp" | "forward_then_respond" | "before_forward"
    status: int = 500
    body: bytes = b""
    headers: dict[str, str] = field(default_factory=dict)
    callback: Callable[[], None] | None = None
    remaining: int | None = 1  # None => sticky until reset()


@dataclass
class _RecordedRequest:
    route_tag: str
    method: str
    rel_path: str
    user_agent: str | None
    body: bytes


class UnityFaultProxy:
    """Thin HTTP reverse proxy over real OSS Unity Catalog with deterministic fault injection."""

    _API_PREFIX = "/api/2.1/unity-catalog"

    def __init__(self, upstream_rest_url: str) -> None:
        self._upstream = upstream_rest_url.rstrip("/")
        self._lock = threading.Lock()
        self._rules: list[_FaultRule] = []
        self._records: list[_RecordedRequest] = []

        proxy = self

        class _Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                del format, args

            def _read_body(self) -> bytes:
                length = int(self.headers.get("Content-Length", "0"))
                return self.rfile.read(length) if length > 0 else b""

            def _send_synthetic(self, status: int, body: bytes, headers: dict[str, str]) -> None:
                self.send_response(status)
                if "Content-Type" not in headers and "content-type" not in headers:
                    self.send_header("Content-Type", "application/json")
                for key, value in headers.items():
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "close")
                self.end_headers()
                if body:
                    self.wfile.write(body)
                self.close_connection = True

            def _forward(self, method: str, rel_path: str, req_body: bytes) -> requests.Response:
                forward_headers = {
                    k: v
                    for k, v in self.headers.items()
                    if k.lower() not in ("host", "content-length", "connection", "transfer-encoding")
                }
                return requests.request(
                    method=method,
                    url=f"{proxy._upstream}{rel_path}",
                    headers=forward_headers,
                    data=req_body if req_body else None,
                    timeout=30,
                )

            def _write_upstream_response(self, upstream_resp: requests.Response) -> None:
                payload = upstream_resp.content
                self.send_response(upstream_resp.status_code)
                for key, value in upstream_resp.headers.items():
                    if key.lower() in ("transfer-encoding", "connection", "content-length", "content-encoding"):
                        continue
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(payload)))
                self.send_header("Connection", "close")
                self.end_headers()
                if payload:
                    self.wfile.write(payload)
                self.close_connection = True

            def _handle(self, method: str) -> None:
                req_body = self._read_body()
                parsed = urlsplit(self.path)
                raw_path = parsed.path
                query = f"?{parsed.query}" if parsed.query else ""
                marker = proxy._API_PREFIX
                idx = raw_path.find(marker)
                if idx < 0:
                    self._send_synthetic(404, b'{"error":"invalid proxy prefix"}', {})
                    return
                route_tag = raw_path[:idx].strip("/")
                raw_rel_path = raw_path[idx + len(marker) :] + query
                rel_path = unquote(raw_path[idx + len(marker) :]) + query

                rule = proxy._record_and_pop_rule(
                    _RecordedRequest(
                        route_tag=route_tag,
                        method=method,
                        rel_path=rel_path,
                        user_agent=self.headers.get("User-Agent"),
                        body=req_body,
                    )
                )
                if rule is None:
                    self._write_upstream_response(self._forward(method, raw_rel_path, req_body))
                    return

                if rule.action == "drop_tcp":
                    # Close socket immediately before writing any response status or headers.
                    self.close_connection = True
                    return
                if rule.action == "respond":
                    if rule.callback is not None:
                        rule.callback()
                    self._send_synthetic(rule.status, rule.body, rule.headers)
                    return
                if rule.action == "forward_then_respond":
                    upstream_resp = self._forward(method, raw_rel_path, req_body)
                    upstream_resp.raise_for_status()
                    self._send_synthetic(rule.status, rule.body, rule.headers)
                    return
                if rule.action == "before_forward":
                    if rule.callback is not None:
                        rule.callback()
                    self._write_upstream_response(self._forward(method, raw_rel_path, req_body))
                    return
                self._write_upstream_response(self._forward(method, raw_rel_path, req_body))

            def do_GET(self) -> None:  # noqa: N802
                self._handle("GET")

            def do_POST(self) -> None:  # noqa: N802
                self._handle("POST")

            def do_PUT(self) -> None:  # noqa: N802
                self._handle("PUT")

            def do_PATCH(self) -> None:  # noqa: N802
                self._handle("PATCH")

            def do_DELETE(self) -> None:  # noqa: N802
                self._handle("DELETE")

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self._server.daemon_threads = True
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    @property
    def port(self) -> int:
        return int(self._server.server_address[1])

    def url_for(self, route_tag: str) -> str:
        return f"http://127.0.0.1:{self.port}/{route_tag}{self._API_PREFIX}"

    def _record_and_pop_rule(self, record: _RecordedRequest) -> _FaultRule | None:
        with self._lock:
            self._records.append(record)
            for idx, rule in enumerate(self._rules):
                if (
                    rule.route_tag == record.route_tag
                    and rule.method == record.method
                    and rule.path_predicate(record.rel_path)
                ):
                    if rule.remaining is not None:
                        rule.remaining -= 1
                        if rule.remaining <= 0:
                            self._rules.pop(idx)
                    return rule
            return None

    def add_rule(self, rule: _FaultRule) -> None:
        with self._lock:
            self._rules.append(rule)

    def reset(self) -> None:
        with self._lock:
            self._rules.clear()
            self._records.clear()

    def records(self, route_tag: str | None = None) -> list[_RecordedRequest]:
        with self._lock:
            if route_tag is None:
                return list(self._records)
            return [r for r in self._records if r.route_tag == route_tag]

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


def _delta_error_bytes(error_type: str, code: int, message: str) -> bytes:
    return json.dumps({"error": {"message": message, "type": error_type, "code": code}}).encode("utf-8")


@pytest.fixture(scope="module")
def unity_fault_proxy(
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    unity_catalog_initialized: None,
) -> Generator[UnityFaultProxy, None, None]:
    del unity_catalog_initialized
    if not unity_uses_delta_api:
        pytest.skip("Delta REST API fault and protocol tests require Unity Catalog with Delta REST API")
    proxy = UnityFaultProxy(unity_rest_url)
    try:
        yield proxy
    finally:
        proxy.close()


@pytest.fixture(scope="module")
def remote(unity_fault_proxy: UnityFaultProxy) -> Generator[str, None, None]:
    catalogs = [
        f'{{name="sail", type="unity", uri="{unity_fault_proxy.url_for("main")}", '
        f'default_catalog="{DEFAULT_CATALOG}"}}',
        f'{{name="probe_fallback", type="unity", uri="{unity_fault_proxy.url_for("probe_fallback")}", '
        f'default_catalog="{DEFAULT_CATALOG}"}}',
        f'{{name="probe_transient", type="unity", uri="{unity_fault_proxy.url_for("probe_transient")}", '
        f'default_catalog="{DEFAULT_CATALOG}"}}',
        f'{{name="custom_ua", type="unity", uri="{unity_fault_proxy.url_for("custom_ua")}", '
        f'default_catalog="{DEFAULT_CATALOG}", user_agent="SailCustomAgent/9.9"}}',
    ]
    with isolated_spark_connect_server(
        mode="local",
        envs={
            "SAIL_CATALOG__LIST": "[" + ", ".join(catalogs) + "]",
            "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
            "UNITY_ALLOW_HTTP_URL": "true",
        },
    ) as server:
        yield server.remote


def _rows(spark: SparkSession, query: str) -> list[tuple[Any, ...]]:
    return [tuple(row) for row in spark.sql(query).collect()]


def test_delta_api_probe_fallback_transient_and_user_agent_headers(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    database: str,
) -> None:
    """Delta API config probe fallback (404 + 503 retry), transient 503 non-poisoning, and User-Agent handling."""
    table = f"{database}.probe_tbl"
    unity_fault_proxy.reset()
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
        spark.sql(f"INSERT INTO {table} VALUES (1), (2)")

        # Default User-Agent on `sail` catalog contains Sail and Delta Spark.
        main_uas = {r.user_agent for r in unity_fault_proxy.records("main")}
        assert main_uas
        assert all(ua and "Sail/" in ua and "Delta" in ua and "Spark" in ua for ua in main_uas), main_uas

        # 1. `probe_fallback`: `/delta/v1/config` -> 404, fallback `load_table` -> 503 once then 200 -> V1.
        unity_fault_proxy.add_rule(
            _FaultRule(
                route_tag="probe_fallback",
                method="GET",
                path_predicate=lambda p: p.startswith("/delta/v1/config"),
                action="respond",
                status=404,
                body=b'{"error":"not found"}',
                remaining=None,
            )
        )
        unity_fault_proxy.add_rule(
            _FaultRule(
                route_tag="probe_fallback",
                method="GET",
                path_predicate=lambda p: "/delta/v1/" in p and "/tables/" in p,
                action="respond",
                status=503,
                body=b"temporarily unavailable",
                remaining=1,
            )
        )
        assert _rows(spark, f"SELECT id FROM probe_fallback.{table} ORDER BY id") == [(1,), (2,)]
        fallback_reqs = unity_fault_proxy.records("probe_fallback")
        assert sum(1 for r in fallback_reqs if r.rel_path.startswith("/delta/v1/config")) == 1
        assert sum(1 for r in fallback_reqs if "/delta/preview/commits" in r.rel_path) == 0

        # 2. `probe_transient`: persistent `/delta/v1/config` -> 503 exhausts retries without caching legacy,
        # then clearing the fault allows the next query to probe 200 and succeed via V1.
        unity_fault_proxy.add_rule(
            _FaultRule(
                route_tag="probe_transient",
                method="GET",
                path_predicate=lambda p: p.startswith("/delta/v1/config"),
                action="respond",
                status=503,
                body=b"configuration answer unavailable",
                remaining=None,
            )
        )
        with pytest.raises(Exception, match=r"(?i)503|configuration answer|unavailable"):
            spark.sql(f"SELECT id FROM probe_transient.{table}").collect()
        assert (
            sum(1 for r in unity_fault_proxy.records("probe_transient") if "/delta/preview/commits" in r.rel_path) == 0
        )
        # Next query retries `/delta/v1/config`, gets 200, and succeeds via V1.
        unity_fault_proxy.reset()
        assert _rows(spark, f"SELECT id FROM probe_transient.{table} ORDER BY id") == [(1,), (2,)]

        # 3. `custom_ua`: sends configured custom `user_agent` on every request.
        assert _rows(spark, f"SELECT id FROM custom_ua.{table} ORDER BY id") == [(1,), (2,)]
        custom_uas = {r.user_agent for r in unity_fault_proxy.records("custom_ua")}
        assert custom_uas == {"SailCustomAgent/9.9"}

        # 4. Databricks 400 User-Agent refusal includes `user_agent` option hint; ordinary 400 omits it.
        unity_fault_proxy.add_rule(
            _FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: "/delta/v1/" in p and "/tables/" in p,
                action="respond",
                status=400,
                body=_delta_error_bytes(
                    "BadRequestException",
                    400,
                    "Please provide a valid application in the User-Agent header. "
                    "The provided User-Agent 'Sail/0.7.3' is insufficient.",
                ),
                remaining=1,
            )
        )
        with pytest.raises(Exception, match="Set the `user_agent` option of the catalog"):
            spark.sql(f"SELECT id FROM {table}").collect()

        unity_fault_proxy.add_rule(
            _FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: "/delta/v1/" in p and "/tables/" in p,
                action="respond",
                status=400,
                body=_delta_error_bytes("BadRequestException", 400, "ordinary invalid request"),
                remaining=1,
            )
        )
        with pytest.raises(Exception, match="ordinary invalid request") as exc_info:
            spark.sql(f"SELECT id FROM {table}").collect()
        assert "user_agent" not in str(exc_info.value)
    finally:
        unity_fault_proxy.reset()


def test_delta_load_table_retries_transient_503_429_tcp_drop_and_surfaces_fatal_errors(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    database: str,
) -> None:
    """load_table retries transient 503, 429 Retry-After, and pre-header TCP drop; fatal 403/404/409/501 surface cleanly."""
    table = f"{database}.load_retry_tbl"
    unity_fault_proxy.reset()
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
        spark.sql(f"INSERT INTO {table} VALUES (10), (20)")

        def is_load(path: str) -> bool:
            return "/delta/v1/" in path and path.endswith("/tables/load_retry_tbl")

        # Transient 503 -> 429 Retry-After: 0 -> succeeds on 3rd attempt.
        unity_fault_proxy.add_rule(
            _FaultRule("main", "GET", is_load, "respond", status=503, body=b"unavailable", remaining=1)
        )
        unity_fault_proxy.add_rule(
            _FaultRule(
                "main",
                "GET",
                is_load,
                "respond",
                status=429,
                body=b"throttled",
                headers={"Retry-After": "0"},
                remaining=1,
            )
        )
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(10,), (20,)]

        # Pre-header TCP drop is retried and succeeds.
        unity_fault_proxy.add_rule(_FaultRule("main", "GET", is_load, "drop_tcp", remaining=1))
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(10,), (20,)]

        # Non-retryable 403, 404, 409, and 501 surface immediately without falling back to legacy commits.
        for status, error_type in [
            (403, "PermissionDeniedException"),
            (404, "NoSuchTableException"),
            (409, "ConflictException"),
            (501, "NotImplementedException"),
        ]:
            unity_fault_proxy.reset()
            unity_fault_proxy.add_rule(
                _FaultRule(
                    "main",
                    "GET",
                    is_load,
                    "respond",
                    status=status,
                    body=_delta_error_bytes(error_type, status, f"forced {status}"),
                    remaining=1,
                )
            )
            with pytest.raises(Exception, match=rf"(?i){status}|forced {status}|{error_type}|not found|permission"):
                spark.sql(f"SELECT id FROM {table}").collect()
            main_reqs = unity_fault_proxy.records("main")
            assert sum(1 for r in main_reqs if is_load(r.rel_path)) == 1, status
            assert sum(1 for r in main_reqs if "/delta/preview/commits" in r.rel_path) == 0, status

        # Table remains healthy immediately afterward (nothing poisoned).
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(10,), (20,)]
    finally:
        unity_fault_proxy.reset()


def test_delta_commit_fault_recovery_unknown_outcome_and_rate_limit(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    database: str,
) -> None:
    """Commit RatifyAndFail reconciliation, unknown-outcome staged preservation, 429 retry/cleanup, and CREATE recovery."""
    table = f"{database}.commit_fault_tbl"
    unity_fault_proxy.reset()
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
        location = _location_to_path(_table_location(spark, table))

        def is_commit(path: str) -> bool:
            return "/delta/v1/" in path and path.endswith("/tables/commit_fault_tbl")

        # 1. RatifyAndFail: real UC ratifies v1, proxy returns 500 -> Sail reconciles cleanly with zero duplicates!
        unity_fault_proxy.add_rule(
            _FaultRule(
                "main",
                "POST",
                is_commit,
                "forward_then_respond",
                status=500,
                body=_delta_error_bytes("InternalServerError", 500, "simulated post-ratify crash"),
                remaining=1,
            )
        )
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,)]
        assert _published_versions(location) == [0, 1]

        # 2. Transient 429 TooManyRequestsException with Retry-After: 0 -> retries and commits v2!
        unity_fault_proxy.add_rule(
            _FaultRule(
                "main",
                "POST",
                is_commit,
                "respond",
                status=429,
                body=_delta_error_bytes("TooManyRequestsException", 429, "slow down"),
                headers={"Retry-After": "0"},
                remaining=2,
            )
        )
        spark.sql(f"INSERT INTO {table} VALUES (2)")
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,)]
        assert _published_versions(location) == [0, 1, 2]

        # 3. Definite refusal (400 / 403 / persistent 429) deletes the unratified staged commit for v3.
        for status, error_type in [
            (400, "InvalidParameterValueException"),
            (403, "ForbiddenException"),
            (429, "TooManyRequestsException"),
        ]:
            unity_fault_proxy.reset()
            unity_fault_proxy.add_rule(
                _FaultRule(
                    "main",
                    "POST",
                    is_commit,
                    "respond",
                    status=status,
                    body=_delta_error_bytes(error_type, status, f"refused {status}"),
                    headers={"Retry-After": "0"} if status == 429 else {},
                    remaining=None,
                )
            )
            with pytest.raises(Exception, match=rf"(?i){status}|refused {status}|forbidden"):
                spark.sql(f"INSERT INTO {table} VALUES (999)")
            assert _staged_delta_commit_files(location, 3) == [], status
            assert _published_versions(location) == [0, 1, 2]

        # 4. Pure unknown outcome (500 without forwarding): reports "commit state unknown" and KEEPS staged file.
        unity_fault_proxy.reset()
        unity_fault_proxy.add_rule(
            _FaultRule(
                "main",
                "POST",
                is_commit,
                "respond",
                status=500,
                body=_delta_error_bytes("CommitStateUnknownException", 500, "ambiguous failure"),
                remaining=None,
            )
        )
        with pytest.raises(Exception, match="commit state unknown"):
            spark.sql(f"INSERT INTO {table} VALUES (888)")
        assert len(_staged_delta_commit_files(location, 3)) == 1
        assert _published_versions(location) == [0, 1, 2]
        unity_fault_proxy.reset()

        # 5. Staged CREATE TABLE 500 after real UC registration + transient 503 on recovery GET -> recovers cleanly!
        recovered = f"{database}.recovered_create_tbl"

        def is_create_post(path: str) -> bool:
            return "/delta/v1/" in path and path.endswith("/tables")

        def is_recovered_get(path: str) -> bool:
            return "/delta/v1/" in path and path.endswith("/tables/recovered_create_tbl")

        unity_fault_proxy.add_rule(
            _FaultRule(
                "main",
                "POST",
                is_create_post,
                "forward_then_respond",
                status=500,
                body=b"simulated post-create crash",
                remaining=1,
            )
        )
        unity_fault_proxy.add_rule(
            _FaultRule(
                "main",
                "GET",
                is_recovered_get,
                "respond",
                status=503,
                body=b"transient recovery failure",
                remaining=1,
            )
        )
        spark.sql(f"CREATE TABLE {recovered} USING delta AS SELECT 42 AS id")
        assert _rows(spark, f"SELECT id FROM {recovered}") == [(42,)]
    finally:
        unity_fault_proxy.reset()


def test_concurrent_commit_409_rebase_for_blind_append_vs_self_read_and_dml(
    spark: SparkSession,
    remote: str,
    unity_fault_proxy: UnityFaultProxy,
    database: str,
) -> None:
    """Real UC 409 conflicts: blind append rebases; metadata change, self-reading append, and UPDATE fail cleanly."""
    table = f"{database}.race_tbl"
    unity_fault_proxy.reset()
    spark_b = SparkSession.builder.remote(remote).create()
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        location = _location_to_path(_table_location(spark, table))

        def is_commit(path: str) -> bool:
            return "/delta/v1/" in path and path.endswith("/tables/race_tbl")

        # 1. Blind append vs concurrent blind append -> real UC 409 -> rebases onto v2 -> commits v3!
        unity_fault_proxy.add_rule(
            _FaultRule(
                "main",
                "POST",
                is_commit,
                "before_forward",
                callback=lambda: spark_b.sql(f"INSERT INTO {table} VALUES (99)").collect(),
                remaining=1,
            )
        )
        spark.sql(f"INSERT INTO {table} VALUES (2)")
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,), (99,)]
        assert _published_versions(location) == [0, 1, 2, 3]
        # Losing staged commit at v2 must be cleaned up (only the winning v2 staged commit remains).
        assert len(_staged_delta_commit_files(location, 2)) == 1

        # 2. Blind append vs concurrent ALTER TABLE (metadata change) -> real UC 409 -> conflict error!
        unity_fault_proxy.add_rule(
            _FaultRule(
                "main",
                "POST",
                is_commit,
                "before_forward",
                callback=lambda: spark_b.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('concurrent'='1')").collect(),
                remaining=1,
            )
        )
        with pytest.raises(Exception, match=r"(?i)conflict|metadata"):
            spark.sql(f"INSERT INTO {table} VALUES (3)")
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,), (99,)]

        # 3. Self-reading append vs concurrent DELETE -> real UC 409 -> MUST NOT rebase (`isBlindAppend=false`).
        unity_fault_proxy.add_rule(
            _FaultRule(
                "main",
                "POST",
                is_commit,
                "before_forward",
                callback=lambda: spark_b.sql(f"DELETE FROM {table} WHERE id = 99").collect(),
                remaining=1,
            )
        )
        with pytest.raises(Exception, match=r"(?i)conflict"):
            spark.sql(f"INSERT INTO {table} SELECT id + 100 FROM {table}")
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,)]

        # 4. Non-blind UPDATE vs concurrent INSERT -> real UC 409 -> fails without rebase.
        unity_fault_proxy.add_rule(
            _FaultRule(
                "main",
                "POST",
                is_commit,
                "before_forward",
                callback=lambda: spark_b.sql(f"INSERT INTO {table} VALUES (50)").collect(),
                remaining=1,
            )
        )
        with pytest.raises(Exception, match=r"(?i)conflict"):
            spark.sql(f"UPDATE {table} SET id = id + 10 WHERE id = 1")
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,), (50,)]
    finally:
        unity_fault_proxy.reset()
        spark_b.stop()


def test_backfill_limit_429_retries_after_backfill_and_names_blocked_version(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    database: str,
) -> None:
    """429 ResourceExhaustedException reports blocking version when obstructed, and retries after backfilling."""
    table = f"{database}.backfill_limit_tbl"
    unity_fault_proxy.reset()
    blocked_v2: Path | None = None
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        location = _location_to_path(_table_location(spark, table))

        def is_commit(path: str) -> bool:
            return "/delta/v1/" in path and path.endswith("/tables/backfill_limit_tbl")

        # Block published v2 path with a directory so v2 is ratified in UC without published backfill.
        blocked_v2 = _delta_commit_file(location, 2)
        blocked_v2.mkdir(parents=True)
        spark.sql(f"INSERT INTO {table} VALUES (2)")
        assert blocked_v2.is_dir()
        assert len(_staged_delta_commit_files(location, 2)) == 1

        # While v2 is blocked, 429 ResourceExhaustedException fails naming version 2 and deletes staged v3.
        unity_fault_proxy.add_rule(
            _FaultRule(
                "main",
                "POST",
                is_commit,
                "respond",
                status=429,
                body=_delta_error_bytes("ResourceExhaustedException", 429, "unbackfilled commit limit reached"),
                remaining=None,
            )
        )
        with pytest.raises(Exception, match=r"(?i)429|version 2|limit"):
            spark.sql(f"INSERT INTO {table} VALUES (3)")
        assert _staged_delta_commit_files(location, 3) == []

        # Keep obstruction on attempt 1 so Sail sends v3 without backfilling v2; when proxy returns 429,
        # clear the obstruction so Sail backfills v2, reports `latest-published-version: 2`, and retries v3!
        unity_fault_proxy.reset()
        target_v2 = blocked_v2
        unity_fault_proxy.add_rule(
            _FaultRule(
                "main",
                "POST",
                is_commit,
                "respond",
                status=429,
                body=_delta_error_bytes("ResourceExhaustedException", 429, "please backfill first"),
                callback=lambda: shutil.rmtree(target_v2),
                remaining=1,
            )
        )
        spark.sql(f"INSERT INTO {table} VALUES (3)")
        assert blocked_v2.is_file()
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,), (3,)]

        commit_posts = [
            json.loads(r.body.decode("utf-8"))
            for r in unity_fault_proxy.records("main")
            if r.method == "POST" and is_commit(r.rel_path)
        ]
        assert any(
            update.get("action") == "set-latest-backfilled-version" and update.get("latest-published-version") == 2
            for post in commit_posts
            for update in post.get("updates", [])
        ), commit_posts
    finally:
        if blocked_v2 is not None and blocked_v2.is_dir():
            shutil.rmtree(blocked_v2)
        unity_fault_proxy.reset()


def test_staged_and_published_log_integrity_time_travel_and_checkpoint_ict(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    database: str,
) -> None:
    """Orphan/losing/missing staged commit integrity, time travel below corrupt commits, and checkpoint staged ICT."""
    table = f"{database}.log_integrity_tbl"
    unity_fault_proxy.reset()
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta TBLPROPERTIES ('delta.checkpointInterval' = '2')")
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        spark.sql(f"INSERT INTO {table} VALUES (2)")
        location = _location_to_path(_table_location(spark, table))
        log_dir = location / "_delta_log"
        staged_dir = log_dir / "_staged_commits"
        assert _published_versions(location) == [0, 1, 2]

        # 1. Losing staged commit files (corrupt and same-size) alongside published v1 are ignored by reads.
        published_v1_bytes = _delta_commit_file(location, 1).read_bytes()
        (staged_dir / "00000000000000000001.corrupt-loser.json").write_text("{broken json\n", encoding="utf-8")
        (staged_dir / "00000000000000000001.samesize-loser.json").write_bytes(b"x" * len(published_v1_bytes))
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,)]

        # 2. Unratified orphan staged commit for v3 is NEVER read (even for VERSION AS OF 3).
        (staged_dir / "00000000000000000003.unratified.json").write_bytes(published_v1_bytes)
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,)]
        with pytest.raises(Exception, match=r"(?i)version 3|latest ratified version is 2"):
            spark.sql(f"SELECT id FROM {table} VERSION AS OF 3").collect()
        (staged_dir / "00000000000000000003.unratified.json").unlink()

        # 3. Unpublished checkpointed version v2: prune v0/v1/v2 published JSON & v2.crc while keeping checkpoint
        #    and staged v2 -> reads work AND next INSERT resolves v2 ICT from staged commit cleanly!
        v2_ict = _actions(_delta_commit_actions(location, 2), "commitInfo")[0]["inCommitTimestamp"]
        for v in (0, 1, 2):
            _delta_commit_file(location, v).unlink()
            crc = log_dir / f"{v:020}.crc"
            if crc.exists():
                crc.unlink()
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,)]
        spark.sql(f"INSERT INTO {table} VALUES (3)")
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,), (3,)]
        v3_ict = _actions(_commits(location)[3], "commitInfo")[0]["inCommitTimestamp"]
        assert v3_ict > v2_ict

        # 4. Time travel below an unreadable/missing later staged commit:
        #    Block v4 publish, commit v4 (staged only), then corrupt v4's staged file -> v3 read works, latest fails!
        blocked_v4 = _delta_commit_file(location, 4)
        blocked_v4.mkdir(parents=True)
        spark.sql(f"INSERT INTO {table} VALUES (4)")
        (v4_staged,) = _staged_delta_commit_files(location, 4)
        v4_original = v4_staged.read_bytes()
        v4_staged.write_text("{corrupt staged v4\n", encoding="utf-8")
        try:
            assert _rows(spark, f"SELECT id FROM {table} VERSION AS OF 3 ORDER BY id") == [(1,), (2,), (3,)]
            with pytest.raises(Exception, match=r"(?i)json|corrupt|invalid|eof"):
                spark.sql(f"SELECT id FROM {table}").collect()

            # Missing ratified staged commit file fails cleanly (never falls back to published path).
            v4_staged.unlink()
            with pytest.raises(Exception, match=r"(?i)not found|missing|00000000000000000004"):
                spark.sql(f"SELECT id FROM {table}").collect()
        finally:
            v4_staged.write_bytes(v4_original)
            shutil.rmtree(blocked_v4)

        # Confirm clean recovery once staged v4 is restored.
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,), (3,), (4,)]
        assert _unity_table_info(unity_fault_proxy.url_for("main"), table)["table_type"] == "MANAGED"
    finally:
        unity_fault_proxy.reset()
