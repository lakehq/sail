# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

"""Pagination tests for Iceberg REST catalog list endpoints."""

from __future__ import annotations

import contextlib
import json
import threading
import urllib.parse
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING

from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.tests._dev.spark.catalog.iceberg.conftest import recording_proxy

if TYPE_CHECKING:
    from collections.abc import Iterator


def _list_queries(records: list[tuple], start: int, suffix: str) -> list[dict[str, list[str]]]:
    """Return parsed query strings of GET requests whose unquoted path ends with `suffix`."""
    result = []
    for method, raw_path, _, status, _ in records[start:]:
        parsed = urllib.parse.urlsplit(raw_path)
        if method == "GET" and status == 200 and urllib.parse.unquote(parsed.path).endswith(suffix):
            result.append(urllib.parse.parse_qs(parsed.query, keep_blank_values=True))
    return result


def test_rest_catalog_pagination_with_page_size(
    spark,
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
) -> None:
    """List namespaces, tables, views, and cascade drop across pages with `rest-page-size`."""
    parent_ns = "page_parent"
    child_namespaces = [f"{parent_ns}.child_{i}" for i in range(1, 6)]
    top_namespaces = [f"page_top_{i}" for i in range(1, 6)]
    obj_ns = "page_objects"
    tables = [f"t_{i}" for i in range(1, 6)]
    views = [f"v_{i}" for i in range(1, 5)]

    try:
        for ns in top_namespaces:
            spark.sql(f"CREATE DATABASE IF NOT EXISTS {ns}").collect()
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {parent_ns}").collect()
        for child in child_namespaces:
            spark.sql(f"CREATE DATABASE IF NOT EXISTS {child}").collect()

        spark.sql(f"CREATE DATABASE IF NOT EXISTS {obj_ns}").collect()
        for table in tables:
            spark.sql(f"CREATE TABLE {obj_ns}.{table} (id BIGINT) USING iceberg").collect()
        for view in views:
            spark.sql(f"CREATE VIEW {obj_ns}.{view} AS SELECT id FROM {obj_ns}.t_1").collect()

        with (
            recording_proxy(iceberg_rest_endpoint, {"rest-page-size": "2"}) as catalog,
            spark_connect_server(
                envs={
                    "SAIL_CATALOG__LIST": f'[{{name="sail", type="iceberg-rest", uri="{catalog[0]}"}}]',
                    "AWS_ACCESS_KEY_ID": "admin",
                    "AWS_SECRET_ACCESS_KEY": "password",
                    "AWS_REGION": "us-east-1",
                    "AWS_ENDPOINT": seaweedfs_host_endpoint,
                    "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
                    "AWS_ALLOW_HTTP": "true",
                }
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            _, records = catalog
            session = sessions.create()

            # Top-level SHOW NAMESPACES across multiple pages.
            start = len(records)
            listed_top = {row[0] for row in session.sql("SHOW NAMESPACES IN sail").collect()}
            assert set(top_namespaces).issubset(listed_top)
            ns_queries = _list_queries(records, start, "/v1/namespaces")
            assert len(ns_queries) >= 3
            assert ns_queries[0].get("pageSize") == ["2"]
            assert ns_queries[0].get("pageToken") == [""]
            assert all(q.get("pageToken", [""])[0] != "" for q in ns_queries[1:])

            # Nested SHOW NAMESPACES preserves `parent` across every page.
            start = len(records)
            listed_children = sorted(row[0] for row in session.sql(f"SHOW NAMESPACES IN {parent_ns}").collect())
            assert listed_children == [f"child_{i}" for i in range(1, 6)] or listed_children == child_namespaces
            child_queries = _list_queries(records, start, "/v1/namespaces")
            assert len(child_queries) == 3
            assert all(q.get("parent") == [parent_ns] and q.get("pageSize") == ["2"] for q in child_queries)

            # SHOW TABLES returns all paged tables and views.
            start = len(records)
            listed_objects = sorted(row.tableName for row in session.sql(f"SHOW TABLES IN sail.{obj_ns}").collect())
            assert listed_objects == sorted(tables + views)
            table_queries = _list_queries(records, start, f"/namespaces/{obj_ns}/tables")
            view_queries = _list_queries(records, start, f"/namespaces/{obj_ns}/views")
            assert len(table_queries) == 3
            assert len(view_queries) >= 2

            # SHOW VIEWS returns all paged views.
            listed_views = sorted(row.tableName for row in session.sql(f"SHOW VIEWS IN sail.{obj_ns}").collect())
            assert listed_views == sorted(views)

            # DROP DATABASE ... CASCADE drops all tables and views across pages before dropping the namespace.
            session.sql(f"DROP DATABASE sail.{obj_ns} CASCADE").collect()
            remaining = {row[0] for row in session.sql("SHOW NAMESPACES IN sail").collect()}
            assert obj_ns not in remaining
    finally:
        with contextlib.suppress(Exception):
            spark.sql(f"DROP DATABASE IF EXISTS {obj_ns} CASCADE").collect()
        for child in reversed(child_namespaces):
            with contextlib.suppress(Exception):
                spark.sql(f"DROP DATABASE IF EXISTS {child} CASCADE").collect()
        with contextlib.suppress(Exception):
            spark.sql(f"DROP DATABASE IF EXISTS {parent_ns} CASCADE").collect()
        for ns in top_namespaces:
            with contextlib.suppress(Exception):
                spark.sql(f"DROP DATABASE IF EXISTS {ns} CASCADE").collect()


@contextmanager
def _default_paging_catalog() -> Iterator[tuple[str, list[tuple[str, str]]]]:
    """Run a minimal REST catalog that pages responses even when the client sends no `pageSize`.

    This reproduces catalogs like Microsoft Fabric OneLake (issue #3148), including:
    - Server-enforced page size of 2 with no client `pageSize` or initial `pageToken`.
    - Opaque tokens containing reserved URL characters (`/`, `+`, `=`, spaces).
    - An empty intermediate page with a non-null `next-page-token`.
    - No `/views` endpoint (`404 Not Found`), while `SHOW TABLES` still lists all tables.
    """
    namespaces = ["ns_a", "ns_b", "ns_c", "ns_d", "ns_e"]
    tables = ["t1", "t2", "t3", "t4", "t5"]
    requests_seen: list[tuple[str, str]] = []

    ns_pages: dict[str | None, tuple[list[str], str | None]] = {
        None: (namespaces[:2], "tok/1+2=3 a"),
        "tok/1+2=3 a": ([], "tok-final"),
        "tok-final": (namespaces[2:], None),
    }
    table_pages: dict[str | None, tuple[list[str], str | None]] = {
        None: (tables[:2], "2"),
        "2": (tables[2:4], "4"),
        "4": (tables[4:], None),
    }

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args: object) -> None:
            pass

        def _reply(self, status: int, body: dict[str, object]) -> None:
            payload = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self) -> None:
            requests_seen.append((self.command, self.path))
            parsed = urllib.parse.urlsplit(self.path)
            query = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
            token = query.get("pageToken", [None])[0]
            parts = [urllib.parse.unquote(p) for p in parsed.path.strip("/").split("/")]

            if parsed.path == "/v1/config":
                self._reply(200, {"defaults": {}, "overrides": {}})
                return
            if parsed.path == "/v1/namespaces" and token in ns_pages:
                items, nxt = ns_pages[token]
                self._reply(200, {"namespaces": [[n] for n in items], "next-page-token": nxt})
                return
            if len(parts) == 4 and parts[:2] == ["v1", "namespaces"] and parts[3] == "tables" and token in table_pages:
                items, nxt = table_pages[token]
                body: dict[str, object] = {"identifiers": [{"namespace": [parts[2]], "name": t} for t in items]}
                if nxt is not None:
                    body["next-page-token"] = nxt
                self._reply(200, body)
                return
            self._reply(404, {"error": {"message": "not found", "type": "NotFoundException", "code": 404}})

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", requests_seen
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


def test_rest_catalog_server_enforced_pagination_without_page_size() -> None:
    """Follow `next-page-token` when a catalog pages responses without `pageSize` (issue #3148)."""
    with (
        _default_paging_catalog() as (uri, requests_seen),
        spark_connect_server(
            envs={
                "SAIL_CATALOG__LIST": f'[{{type="iceberg-rest", uri="{uri}", name="rest"}}]',
            }
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        session = sessions.create()
        listed_tables = sorted(row.tableName for row in session.sql("SHOW TABLES IN rest.ns_a").collect())
        listed_namespaces = sorted(row[0] for row in session.sql("SHOW NAMESPACES IN rest").collect())

        assert listed_tables == ["t1", "t2", "t3", "t4", "t5"]
        assert listed_namespaces == ["ns_a", "ns_b", "ns_c", "ns_d", "ns_e"]

        get_paths = [path for method, path in requests_seen if method == "GET"]
        assert "/v1/namespaces" in get_paths
        assert "/v1/namespaces/ns%5Fa/tables" in get_paths
