# SPDX-License-Identifier: Apache-2.0

"""End-to-end tests for Iceberg REST catalog DDL endpoints.

Covers all four endpoints across supporting and non-supporting REST servers:
1. POST /v1/{prefix}/views/rename
2. POST /v1/{prefix}/namespaces/{namespace}/register-view
3. POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/unregister
4. POST /v1/{prefix}/namespaces/{namespace}/properties
"""

from __future__ import annotations

import gzip
import json
import threading
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, Any

import boto3
import pytest
import requests
from botocore.config import Config

from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.tests._dev.spark.catalog.iceberg.conftest import iceberg_rest_server_env, recording_proxy

if TYPE_CHECKING:
    from collections.abc import Generator, Iterator

    from pyspark.sql import SparkSession


NAMESPACE = "iceberg_rest_ddl_test"
NAMESPACE_TARGET = "iceberg_rest_ddl_target"


def _s3_client(seaweedfs_host_endpoint: str) -> Any:
    return boto3.client(
        "s3",
        endpoint_url=seaweedfs_host_endpoint,
        aws_access_key_id="admin",
        aws_secret_access_key="password",  # noqa: S106
        region_name="us-east-1",
        config=Config(signature_version="s3v4"),
    )


def _parse_s3_uri(uri: str) -> tuple[str, str]:
    parsed = urllib.parse.urlsplit(uri)
    assert parsed.scheme == "s3", f"expected s3:// URI, got {uri}"
    return parsed.netloc, parsed.path.lstrip("/")


def _list_s3_objects(s3: Any, location: str) -> dict[str, tuple[int, str]]:
    bucket, prefix = _parse_s3_uri(location)
    if prefix and not prefix.endswith("/"):
        prefix += "/"
    objects: dict[str, tuple[int, str]] = {}
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            objects[obj["Key"]] = (obj["Size"], obj["ETag"])
    return objects


def _head_s3_uri(s3: Any, uri: str) -> dict[str, Any]:
    bucket, key = _parse_s3_uri(uri)
    return s3.head_object(Bucket=bucket, Key=key)


def _describe_db_map(spark: SparkSession, namespace: str) -> dict[str, str]:
    rows = spark.sql(f"DESCRIBE DATABASE EXTENDED {namespace}").collect()
    return {row[0]: row[1] for row in rows}


def _load_namespace_metadata(endpoint: str, namespace: str) -> dict[str, str]:
    ns = urllib.parse.quote(namespace, safe="")
    response = requests.get(f"{endpoint}/v1/namespaces/{ns}", timeout=30)
    response.raise_for_status()
    return response.json().get("properties", {})


def _load_view_result(endpoint: str, namespace: str, view: str) -> dict[str, Any]:
    ns = urllib.parse.quote(namespace, safe="")
    v = urllib.parse.quote(view, safe="")
    response = requests.get(f"{endpoint}/v1/namespaces/{ns}/views/{v}", timeout=30)
    response.raise_for_status()
    return response.json()


def _load_table_result(endpoint: str, namespace: str, table: str) -> dict[str, Any]:
    ns = urllib.parse.quote(namespace, safe="")
    t = urllib.parse.quote(table, safe="")
    response = requests.get(f"{endpoint}/v1/namespaces/{ns}/tables/{t}", timeout=30)
    response.raise_for_status()
    return response.json()


@contextmanager
def _ddl_proxy(
    target: str,
    *,
    config_endpoints: list[str] | None = None,
    emulate_unregister: bool = False,
    status_overrides: dict[tuple[str, str], tuple[int, dict[str, Any] | None]] | None = None,
) -> Iterator[tuple[str, list[tuple[str, str, Any, int]]]]:
    """Forward REST catalog requests with optional endpoint emulation or fault injection.

    `status_overrides` maps `(method, path_suffix)` to `(status_code, optional_json_body)`.
    """
    records: list[tuple[str, str, Any, int]] = []
    overrides = status_overrides or {}

    class Handler(BaseHTTPRequestHandler):
        def _send(self, status: int, content: bytes = b"", content_type: str = "application/json") -> None:
            self.send_response(status)
            if content:
                self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            if self.command != "HEAD" and content:
                self.wfile.write(content)

        def forward(self) -> None:
            raw_body = self.rfile.read(int(self.headers.get("content-length", "0")))
            parsed_body = json.loads(raw_body) if raw_body else None
            path_only = urllib.parse.urlsplit(self.path).path

            for (override_method, suffix), (status, payload) in overrides.items():
                if self.command == override_method and path_only.endswith(suffix):
                    records.append((self.command, self.path, parsed_body, status))
                    content = json.dumps(payload).encode() if payload is not None else b""
                    self._send(status, content)
                    return

            # Emulate POST /v1/namespaces/{ns}/tables/{table}/unregister when the backing
            # REST fixture predates Iceberg's unregisterTable route, strictly preserving
            # storage files by issuing DELETE ?purgeRequested=false after loading metadata.
            if emulate_unregister and self.command == "POST" and path_only.endswith("/unregister"):
                table_path = path_only[: -len("/unregister")]
                loaded = requests.get(target + table_path, timeout=30)
                if loaded.status_code != 200:
                    records.append((self.command, self.path, parsed_body, loaded.status_code))
                    self._send(loaded.status_code, loaded.content)
                    return
                table_json = loaded.json()
                dropped = requests.delete(
                    target + table_path,
                    params={"purgeRequested": "false"},
                    timeout=30,
                )
                if dropped.status_code not in (200, 204):
                    records.append((self.command, self.path, parsed_body, dropped.status_code))
                    self._send(dropped.status_code, dropped.content)
                    return
                response_payload = {
                    "metadata-location": table_json["metadata-location"],
                    "metadata": table_json["metadata"],
                }
                records.append((self.command, self.path, parsed_body, 200))
                self._send(200, json.dumps(response_payload).encode())
                return

            response = requests.request(
                self.command,
                target + self.path,
                data=raw_body or None,
                headers={"Content-Type": "application/json"},
                timeout=30,
            )
            content = response.content
            if path_only == "/v1/config" and response.status_code == 200:
                cfg = response.json()
                modified = False
                if config_endpoints is not None:
                    cfg["endpoints"] = list(config_endpoints)
                    modified = True
                if emulate_unregister and isinstance(cfg.get("endpoints"), list):
                    endpoint = "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/unregister"
                    if endpoint not in cfg["endpoints"]:
                        cfg["endpoints"].append(endpoint)
                        modified = True
                if modified:
                    content = json.dumps(cfg).encode()
            records.append((self.command, self.path, parsed_body, response.status_code))
            self._send(response.status_code, content)

        do_GET = forward  # noqa: N815
        do_POST = forward  # noqa: N815
        do_DELETE = forward  # noqa: N815
        do_HEAD = forward  # noqa: N815

        def log_message(self, *_args: Any) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", records
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


@pytest.fixture(scope="module", autouse=True)
def namespaces(spark: SparkSession) -> Generator[None, None, None]:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE_TARGET}")
    yield
    spark.sql(f"DROP NAMESPACE IF EXISTS {NAMESPACE} CASCADE")
    spark.sql(f"DROP NAMESPACE IF EXISTS {NAMESPACE_TARGET} CASCADE")


def test_namespace_properties_ddl_end_to_end(
    spark: SparkSession,
    iceberg_rest_endpoint: str,
) -> None:
    ns = f"{NAMESPACE}_props"
    spark.sql(f"DROP NAMESPACE IF EXISTS {ns} CASCADE")
    spark.sql(f"CREATE NAMESPACE {ns}")
    try:
        spark.sql(f"ALTER NAMESPACE {ns} SET PROPERTIES ('owner'='alice', 'env'='prod')")
        props = _load_namespace_metadata(iceberg_rest_endpoint, ns)
        assert props["owner"] == "alice"
        assert props["env"] == "prod"

        spark.sql(f"ALTER DATABASE {ns} SET DBPROPERTIES ('env'='staging', 'tier'='gold')")
        props = _load_namespace_metadata(iceberg_rest_endpoint, ns)
        assert props["owner"] == "alice"
        assert props["env"] == "staging"
        assert props["tier"] == "gold"

        spark.sql(f"COMMENT ON DATABASE {ns} IS 'analytics warehouse'")
        props = _load_namespace_metadata(iceberg_rest_endpoint, ns)
        assert props["comment"] == "analytics warehouse"
        described = _describe_db_map(spark, ns)
        assert described["Comment"] == "analytics warehouse"

        spark.sql(f"ALTER SCHEMA {ns} UNSET PROPERTIES ('owner')")
        props = _load_namespace_metadata(iceberg_rest_endpoint, ns)
        assert "owner" not in props
        assert props["env"] == "staging"

        # Unsetting a missing key without IF EXISTS fails and preserves existing keys;
        # with IF EXISTS it succeeds.
        with pytest.raises(Exception, match="missing_key"):
            spark.sql(f"ALTER NAMESPACE {ns} UNSET PROPERTIES ('env', 'missing_key')").collect()
        props = _load_namespace_metadata(iceberg_rest_endpoint, ns)
        assert props["env"] == "staging"
        assert props["tier"] == "gold"

        spark.sql(f"ALTER NAMESPACE {ns} UNSET PROPERTIES IF EXISTS ('missing_key')").collect()

        # COMMENT ON DATABASE ... IS NULL removes the comment property.
        spark.sql(f"COMMENT ON NAMESPACE {ns} IS NULL")
        props = _load_namespace_metadata(iceberg_rest_endpoint, ns)
        assert "comment" not in props

        # ALTER NAMESPACE ... SET LOCATION updates the location property.
        new_loc = f"s3://icebergdata/demo/custom/{ns}"
        spark.sql(f"ALTER NAMESPACE {ns} SET LOCATION '{new_loc}'")
        props = _load_namespace_metadata(iceberg_rest_endpoint, ns)
        assert props["location"] == new_loc
    finally:
        spark.sql(f"DROP NAMESPACE IF EXISTS {ns} CASCADE")


def test_reserved_namespace_properties_are_case_insensitive(
    spark: SparkSession,
    iceberg_rest_endpoint: str,
) -> None:
    ns = f"{NAMESPACE}_case"
    spark.sql(f"CREATE NAMESPACE {ns}")
    try:
        spark.sql(
            f"ALTER DATABASE {ns} SET DBPROPERTIES "
            "('COMMENT'='old', 'LOCATION'='s3://icebergdata/old', 'Tag'='upper', 'tag'='lower')"
        )
        props = _load_namespace_metadata(iceberg_rest_endpoint, ns)
        assert props["comment"] == "old"
        assert props["location"] == "s3://icebergdata/old"
        assert "COMMENT" not in props
        assert "LOCATION" not in props

        # Legacy and external clients can write mixed-case aliases alongside the canonical keys.
        requests.post(
            f"{iceberg_rest_endpoint}/v1/namespaces/{ns}/properties",
            json={"updates": {"Comment": "legacy", "LOCATION": "s3://icebergdata/legacy"}},
            timeout=30,
        ).raise_for_status()
        spark.sql(f"COMMENT ON DATABASE {ns} IS 'new'")
        spark.sql(f"ALTER DATABASE {ns} SET LOCATION 's3://icebergdata/new'")
        described = _describe_db_map(spark, ns)
        assert described["Comment"] == "new"
        assert described["Location"] == "s3://icebergdata/new"

        spark.sql(f"COMMENT ON DATABASE {ns} IS NULL")
        spark.sql(f"ALTER NAMESPACE {ns} UNSET PROPERTIES ('Location')")
        props = _load_namespace_metadata(iceberg_rest_endpoint, ns)
        # JdbcCatalog supplies the warehouse default when the explicit location is removed.
        assert props == {"location": f"s3://icebergdata/demo/{ns}", "Tag": "upper", "tag": "lower"}
    finally:
        spark.sql(f"DROP NAMESPACE IF EXISTS {ns} CASCADE")


def test_create_view_keeps_one_namespace_during_concurrent_use(
    spark: SparkSession,
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
) -> None:
    spark.sql(f"CREATE VIEW sail.{NAMESPACE}.ddl_left AS SELECT 11 AS x")
    spark.sql(f"CREATE VIEW sail.{NAMESPACE}.ddl_right AS SELECT 12 AS x")
    spark.sql(f"CREATE VIEW sail.{NAMESPACE_TARGET}.ddl_right AS SELECT 22 AS x")
    arrived = threading.Event()
    release = threading.Event()

    def pause_dependency(method: str, path: str) -> None:
        if method == "GET" and urllib.parse.unquote(urllib.parse.urlsplit(path).path).endswith("/views/ddl_left"):
            arrived.set()
            release.wait(timeout=60)

    with (
        recording_proxy(iceberg_rest_endpoint, before_response=pause_dependency) as (proxy, _),
        spark_connect_server(envs=iceberg_rest_server_env(proxy, seaweedfs_host_endpoint)) as server,
        spark_session_factory(server.remote) as sessions,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        session = sessions.create()
        session.sql(f"USE sail.{NAMESPACE}")
        query = "CREATE VIEW ddl_result AS SELECT a.x + b.x AS x FROM ddl_left a CROSS JOIN ddl_right b"
        pending = pool.submit(lambda: session.sql(query).collect())
        pending.add_done_callback(lambda _: arrived.set())
        try:
            assert arrived.wait(timeout=60)
            if pending.done():
                pending.result()
                pytest.fail("CREATE VIEW finished before the dependency request")
            session.sql(f"USE sail.{NAMESPACE_TARGET}")
        finally:
            release.set()
        pending.result(timeout=60)
        metadata = _load_view_result(iceberg_rest_endpoint, NAMESPACE, "ddl_result")["metadata"]
        assert metadata["versions"][0]["default-namespace"] == [NAMESPACE]
        assert session.sql(f"SELECT x FROM sail.{NAMESPACE}.ddl_result").first().x == 23  # noqa: S608


def test_view_dependencies_use_creation_namespace_after_rename(remote: str, iceberg_rest_endpoint: str) -> None:
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark.sql(f"CREATE VIEW sail.{NAMESPACE}.dep AS SELECT 11 AS value")
        spark.sql(f"CREATE VIEW sail.{NAMESPACE_TARGET}.dep AS SELECT 22 AS value")
        spark.sql(f"USE sail.{NAMESPACE}")
        spark.sql(f"CREATE VIEW sail.{NAMESPACE_TARGET}.cross_ns AS SELECT value FROM dep")  # noqa: S608
        spark.sql(f"CREATE VIEW sail.{NAMESPACE}.original AS SELECT value FROM dep")  # noqa: S608
        spark.sql(f"USE sail.{NAMESPACE_TARGET}")
        spark.sql(f"ALTER VIEW sail.{NAMESPACE}.original RENAME TO sail.{NAMESPACE_TARGET}.moved")
        assert spark.sql("SELECT value FROM dep").first().value == 22
        spark.sql("CREATE TEMP VIEW dep AS SELECT 33 AS value")
        for view in ("moved", "cross_ns"):
            metadata = _load_view_result(iceberg_rest_endpoint, NAMESPACE_TARGET, view)["metadata"]
            assert metadata["versions"][0]["default-namespace"] == [NAMESPACE]
            assert spark.sql(f"SELECT value FROM {view}").first().value == 11  # noqa: S608
            query = f"WITH dep AS (SELECT 44 AS value) SELECT value FROM {view}"  # noqa: S608
            assert spark.sql(query).first().value == 11


def test_replace_view_rejects_cycles_through_moved_view(remote: str, iceberg_rest_endpoint: str) -> None:
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        source = f"sail.{NAMESPACE}.cycle_source"
        moved = f"sail.{NAMESPACE_TARGET}.cycle_moved"
        spark.sql(f"USE sail.{NAMESPACE}")
        spark.sql("CREATE VIEW cycle_source AS SELECT 11 AS x")
        spark.sql("CREATE VIEW cycle_child AS SELECT x FROM cycle_source")
        spark.sql(f"ALTER VIEW cycle_child RENAME TO {moved}")
        spark.sql(f"USE sail.{NAMESPACE_TARGET}")
        before = _load_view_result(iceberg_rest_endpoint, NAMESPACE, "cycle_source")

        for query in (
            f"SELECT x FROM {source}",  # noqa: S608
            "SELECT x FROM cycle_moved",
            "WITH c AS (SELECT x FROM cycle_moved) SELECT x FROM c",
            "SELECT (SELECT max(x) FROM cycle_moved) AS x",
        ):
            with pytest.raises(Exception, match="Recursive cycle in view"):
                spark.sql(f"CREATE OR REPLACE VIEW {source} AS {query}").collect()
            assert _load_view_result(iceberg_rest_endpoint, NAMESPACE, "cycle_source") == before
        assert spark.sql("SELECT x FROM cycle_moved").first().x == 11


def test_create_view_rejects_temporary_dependencies_before_publication(remote: str, iceberg_rest_endpoint: str) -> None:
    ns = NAMESPACE
    original = f"sail.{ns}.persistent"
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark.sql(f"USE sail.{ns}")
        spark.sql(f"CREATE VIEW sail.{ns}.shadowed AS SELECT 11 AS x")
        spark.sql(f"CREATE VIEW {original} AS SELECT 22 AS x")
        before = _load_view_result(iceberg_rest_endpoint, ns, "persistent")
        spark.sql("CREATE TEMP VIEW shadowed AS SELECT 33 AS x")
        spark.sql("CREATE GLOBAL TEMP VIEW ddl_global AS SELECT 44 AS x")
        try:
            for dependency in ("shadowed", "global_temp.ddl_global"):
                query = f"SELECT x FROM {dependency}"  # noqa: S608
                with pytest.raises(Exception, match="references temporary view"):
                    spark.sql(f"CREATE VIEW sail.{ns}.invalid AS {query}").collect()
                with pytest.raises(Exception, match="references temporary view"):
                    spark.sql(f"CREATE OR REPLACE VIEW {original} AS {query}").collect()

            assert _load_view_result(iceberg_rest_endpoint, ns, "persistent") == before
            assert spark.sql(f"SELECT x FROM {original}").first().x == 22  # noqa: S608
            # A CTE of the same name resolves locally and is safe to persist.
            spark.sql(f"CREATE VIEW sail.{ns}.invalid AS WITH shadowed AS (SELECT 55 AS x) SELECT x FROM shadowed")  # noqa: S608
            assert spark.sql("SELECT x FROM invalid").first().x == 55
        finally:
            spark.sql("DROP VIEW IF EXISTS global_temp.ddl_global")


def test_rename_view_uses_current_catalog_and_namespace_for_destination(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
) -> None:
    env = iceberg_rest_server_env(iceberg_rest_endpoint, seaweedfs_host_endpoint)
    env["SAIL_CATALOG__DEFAULT_CATALOG"] = "other"
    env["SAIL_CATALOG__LIST"] = (
        f'[{{name="sail",type="iceberg-rest",uri="{iceberg_rest_endpoint}"}},'
        '{name="other",type="memory",initial_database=["default"]}]'
    )
    with spark_connect_server(envs=env) as server, spark_session_factory(server.remote) as sessions:
        spark = sessions.create()
        src = f"sail.{NAMESPACE}.qualified_src"
        spark.sql(f"CREATE VIEW {src} AS SELECT 11 AS x")
        original = _load_view_result(iceberg_rest_endpoint, NAMESPACE, "qualified_src")

        for destination in ("unqualified", f"{NAMESPACE_TARGET}.partially_qualified"):
            with pytest.raises(Exception, match="Cannot rename a view across catalogs"):
                spark.sql(f"ALTER VIEW {src} RENAME TO {destination}").collect()
            assert _load_view_result(iceberg_rest_endpoint, NAMESPACE, "qualified_src") == original

        spark.sql(f"ALTER VIEW {src} RENAME TO sail.{NAMESPACE}.renamed_src")
        spark.sql(f"USE sail.{NAMESPACE_TARGET}")
        spark.sql(f"ALTER VIEW sail.{NAMESPACE}.renamed_src RENAME TO unqualified")
        assert _load_view_result(iceberg_rest_endpoint, NAMESPACE_TARGET, "unqualified") == original
        assert spark.sql("SELECT x FROM unqualified").first().x == 11


def test_rename_view_same_and_cross_namespace_end_to_end(
    spark: SparkSession,
    iceberg_rest_endpoint: str,
) -> None:
    src = f"{NAMESPACE}.v_rename_src"
    renamed = f"{NAMESPACE}.v_rename_mid"
    moved = f"{NAMESPACE_TARGET}.v_rename_dst"
    for name in (src, renamed, moved):
        spark.sql(f"DROP VIEW IF EXISTS {name}")

    spark.sql(f"CREATE VIEW {src} AS SELECT 1 AS id, 'hello' AS label")
    original_uuid = _load_view_result(iceberg_rest_endpoint, NAMESPACE, "v_rename_src")["metadata"]["view-uuid"]

    # Same-namespace rename.
    spark.sql(f"ALTER VIEW {src} RENAME TO {renamed}")
    assert [(r["id"], r["label"]) for r in spark.sql(f"SELECT * FROM {renamed}").collect()] == [(1, "hello")]  # noqa: S608
    mid_uuid = _load_view_result(iceberg_rest_endpoint, NAMESPACE, "v_rename_mid")["metadata"]["view-uuid"]
    assert mid_uuid == original_uuid
    with pytest.raises(Exception):  # noqa: B017, PT011
        spark.sql(f"SELECT * FROM {src}").collect()  # noqa: S608

    # Cross-namespace rename.
    spark.sql(f"ALTER VIEW {renamed} RENAME TO {moved}")
    assert [(r["id"], r["label"]) for r in spark.sql(f"SELECT * FROM {moved}").collect()] == [(1, "hello")]  # noqa: S608
    moved_uuid = _load_view_result(iceberg_rest_endpoint, NAMESPACE_TARGET, "v_rename_dst")["metadata"]["view-uuid"]
    assert moved_uuid == original_uuid
    with pytest.raises(Exception):  # noqa: B017, PT011
        spark.sql(f"SELECT * FROM {renamed}").collect()  # noqa: S608

    # Renaming a nonexistent view fails cleanly.
    with pytest.raises(Exception):  # noqa: B017, PT011
        spark.sql(f"ALTER VIEW {NAMESPACE}.no_such_view RENAME TO {NAMESPACE}.v_other").collect()

    # Renaming onto an existing view fails with conflict / already exists.
    conflict = f"{NAMESPACE_TARGET}.v_conflict"
    spark.sql(f"DROP VIEW IF EXISTS {conflict}")
    spark.sql(f"CREATE VIEW {conflict} AS SELECT 2 AS id")
    try:
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql(f"ALTER VIEW {moved} RENAME TO {conflict}").collect()
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {conflict}")
        spark.sql(f"DROP VIEW IF EXISTS {moved}")


def test_unregister_table_preserves_storage_files_and_supports_reregister(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
) -> None:
    """Verify POST .../unregister unbinds the table, preserves all Parquet/metadata files on S3,
    and allows re-registering the table from the returned metadata location."""
    s3 = _s3_client(seaweedfs_host_endpoint)
    with (
        _ddl_proxy(iceberg_rest_endpoint, emulate_unregister=True) as (proxy_uri, records),
        spark_connect_server(envs=iceberg_rest_server_env(proxy_uri, seaweedfs_host_endpoint)) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        ns = f"{NAMESPACE}_unreg"
        tbl = f"sail.{ns}.orders"
        restored = f"sail.{ns}.orders_restored"
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS sail.{ns}")
        spark.sql(f"DROP TABLE IF EXISTS {tbl} PURGE")
        spark.sql(f"DROP TABLE IF EXISTS {restored}")
        try:
            spark.sql(f"CREATE TABLE {tbl} (id INT, item STRING) USING iceberg")
            spark.sql(f"INSERT INTO {tbl} VALUES (1, 'book'), (2, 'pen')")  # noqa: S608

            table_before = _load_table_result(iceberg_rest_endpoint, ns, "orders")
            table_location = table_before["metadata"]["location"]
            expected_meta_loc = table_before["metadata-location"]
            expected_snapshot_id = table_before["metadata"]["current-snapshot-id"]

            objects_before = _list_s3_objects(s3, table_location)
            parquet_before = {k for k in objects_before if k.endswith(".parquet")}
            metadata_before = {k for k in objects_before if k.endswith(".metadata.json")}
            assert parquet_before, f"expected Parquet data files under {table_location}"
            assert metadata_before, f"expected Iceberg metadata JSON files under {table_location}"

            records.clear()
            rows = spark.sql(f"CALL sail.system.unregister_table(table => '{tbl}')").collect()
            assert len(rows) == 1
            assert rows[0]["metadata_location"] == expected_meta_loc
            assert rows[0]["current_snapshot_id"] == expected_snapshot_id

            # Verify Sail called POST .../unregister and NEVER called DELETE on the table.
            unregister_calls = [
                (m, urllib.parse.unquote(p), s) for m, p, _, s in records if p.endswith("/tables/orders/unregister")
            ]
            delete_calls = [(m, p, s) for m, p, _, s in records if m == "DELETE" and "/tables/orders" in p]
            assert unregister_calls == [("POST", f"/v1/namespaces/{ns}/tables/orders/unregister", 200)]
            assert delete_calls == []

            # Table must no longer exist in the catalog.
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.sql(f"SELECT * FROM {tbl}").collect()  # noqa: S608

            # CRITICAL INVARIANT: every Parquet and metadata file must remain completely intact on S3!
            objects_after = _list_s3_objects(s3, table_location)
            assert objects_after == objects_before

            # Re-register the table using the metadata location returned by unregister_table.
            spark.sql(
                f"CALL sail.system.register_table(table => '{restored}', metadata_file => '{expected_meta_loc}')"
            ).collect()
            restored_rows = [(r["id"], r["item"]) for r in spark.sql(f"SELECT * FROM {restored} ORDER BY id").collect()]  # noqa: S608
            assert restored_rows == [(1, "book"), (2, "pen")]
        finally:
            spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE")


def test_register_view_from_metadata_file_preserves_storage_and_queries(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
) -> None:
    """Verify CALL system.register_view invokes POST /namespaces/{ns}/register-view,
    preserves view metadata files on S3, and produces a queryable view."""
    s3 = _s3_client(seaweedfs_host_endpoint)
    registered_views: dict[tuple[str, str], dict[str, Any]] = {}
    register_calls: list[tuple[str, dict[str, Any]]] = []

    class RegisterViewShim(BaseHTTPRequestHandler):
        def _send_raw(self, status: int, content: bytes, content_type: str | None = None) -> None:
            self.send_response(status)
            if content:
                self.send_header("Content-Type", content_type or "application/json")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            if self.command != "HEAD" and content:
                self.wfile.write(content)

        def _send(self, status: int, payload: dict[str, Any] | None = None) -> None:
            content = json.dumps(payload).encode() if payload is not None else b""
            self._send_raw(status, content)

        def forward(self) -> None:
            raw_body = self.rfile.read(int(self.headers.get("content-length", "0")))
            path_only = urllib.parse.urlsplit(self.path).path

            # Intercept POST /v1/namespaces/{ns}/register-view: forward to upstream first, and only
            # fall back to reading the real view metadata JSON from SeaweedFS S3 when the upstream
            # server does not implement the route (405/501, non-entity 404, or Iceberg REST
            # fixture's 400 BadRequestException: "No route for request: ...").
            if self.command == "POST" and path_only.endswith("/register-view"):
                body = json.loads(raw_body)
                register_calls.append((urllib.parse.unquote(path_only), body))
                ns = urllib.parse.unquote(path_only.split("/namespaces/", 1)[1].split("/register-view", 1)[0])
                view_name = body["name"]
                metadata_location = body["metadata-location"]
                upstream = requests.post(
                    iceberg_rest_endpoint + self.path,
                    data=raw_body,
                    headers={"Content-Type": "application/json"},
                    timeout=30,
                )
                err_type: str | None = None
                err_message: str | None = None
                if upstream.status_code in (400, 404):
                    try:
                        err_payload = upstream.json()
                        err_obj = err_payload.get("error") if isinstance(err_payload, dict) else None
                        if isinstance(err_obj, dict):
                            raw_type = err_obj.get("type")
                            raw_message = err_obj.get("message")
                            err_type = raw_type if isinstance(raw_type, str) else None
                            err_message = raw_message if isinstance(raw_message, str) else None
                    except ValueError:
                        pass
                is_missing_route = (
                    upstream.status_code in (405, 501)
                    or (
                        upstream.status_code == 404
                        and err_type
                        not in {
                            "NoSuchNamespaceException",
                            "NoSuchTableException",
                            "NoSuchViewException",
                            "EntityNotFoundException",
                            "FileNotFoundException",
                            "NoSuchWarehouseException",
                        }
                    )
                    or (
                        upstream.status_code == 400
                        and err_type == "BadRequestException"
                        and err_message is not None
                        and "No route for request:" in err_message
                    )
                )
                if not is_missing_route:
                    self._send_raw(
                        upstream.status_code,
                        upstream.content,
                        upstream.headers.get("Content-Type"),
                    )
                    return
                bucket, key = _parse_s3_uri(metadata_location)
                obj = s3.get_object(Bucket=bucket, Key=key)
                raw_meta = obj["Body"].read()
                if raw_meta.startswith(b"\x1f\x8b"):
                    raw_meta = gzip.decompress(raw_meta)
                metadata = json.loads(raw_meta)
                result = {"metadata-location": metadata_location, "metadata": metadata}
                registered_views[(ns, view_name)] = result
                self._send(200, result)
                return

            if self.command == "GET" and "/views/" in path_only:
                after_ns = path_only.split("/namespaces/", 1)[1]
                ns_enc, view_enc = after_ns.split("/views/", 1)
                key = (urllib.parse.unquote(ns_enc), urllib.parse.unquote(view_enc))
                if key in registered_views:
                    self._send(200, registered_views[key])
                    return

            upstream = requests.request(
                self.command,
                iceberg_rest_endpoint + self.path,
                data=raw_body or None,
                headers={"Content-Type": "application/json"},
                timeout=30,
            )
            content = upstream.content
            if path_only == "/v1/config" and upstream.status_code == 200:
                cfg = upstream.json()
                if isinstance(cfg.get("endpoints"), list):
                    endpoint = "POST /v1/{prefix}/namespaces/{namespace}/register-view"
                    if endpoint not in cfg["endpoints"]:
                        cfg["endpoints"].append(endpoint)
                        content = json.dumps(cfg).encode()
            self._send_raw(upstream.status_code, content, upstream.headers.get("Content-Type"))

        do_GET = forward  # noqa: N815
        do_POST = forward  # noqa: N815
        do_DELETE = forward  # noqa: N815
        do_HEAD = forward  # noqa: N815

        def log_message(self, *_args: Any) -> None:
            pass

    shim = ThreadingHTTPServer(("127.0.0.1", 0), RegisterViewShim)
    thread = threading.Thread(target=shim.serve_forever, daemon=True)
    thread.start()
    try:
        shim_uri = f"http://127.0.0.1:{shim.server_port}"
        with (
            spark_connect_server(envs=iceberg_rest_server_env(shim_uri, seaweedfs_host_endpoint)) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            ns = f"{NAMESPACE}_reg_view"
            orig_view = f"sail.{ns}.v_orig"
            restored_view = f"sail.{ns}.v_restored"
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS sail.{ns}")
            spark.sql(f"DROP VIEW IF EXISTS {orig_view}")
            try:
                spark.sql(f"USE sail.{ns}")
                spark.sql(f"CREATE VIEW sail.{ns}.reg_dep AS SELECT 7 AS id, 'kept' AS status")
                spark.sql(f"CREATE VIEW {orig_view} AS SELECT id, status FROM reg_dep")  # noqa: S608
                spark.sql(f"USE sail.{NAMESPACE_TARGET}")
                spark.sql("CREATE TEMP VIEW reg_dep AS SELECT 9 AS id, 'wrong' AS status")
                loaded = _load_view_result(iceberg_rest_endpoint, ns, "v_orig")
                meta_loc = loaded["metadata-location"]
                expected_uuid = loaded["metadata"]["view-uuid"]
                expected_ver = loaded["metadata"]["current-version-id"]

                head_before = _head_s3_uri(s3, meta_loc)

                # Register a new view pointing to the existing view metadata file on S3.
                rows = spark.sql(
                    f"CALL sail.system.register_view(view => '{restored_view}', metadata_file => '{meta_loc}')"
                ).collect()
                assert len(rows) == 1
                assert rows[0]["view_uuid"] == expected_uuid
                assert rows[0]["current_version_id"] == expected_ver
                assert rows[0]["metadata_location"] == meta_loc
                assert register_calls == [
                    (
                        f"/v1/namespaces/{ns}/register-view",
                        {"name": "v_restored", "metadata-location": meta_loc},
                    )
                ]

                # Verify the metadata file on S3 remains completely intact.
                head_after = _head_s3_uri(s3, meta_loc)
                assert head_after["ContentLength"] == head_before["ContentLength"]
                assert head_after["ETag"] == head_before["ETag"]

                # Query the registered view end-to-end.
                assert [(r["id"], r["status"]) for r in spark.sql(f"SELECT * FROM {restored_view}").collect()] == [  # noqa: S608
                    (7, "kept")
                ]
            finally:
                spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE")
    finally:
        shim.shutdown()
        shim.server_close()
        thread.join(timeout=10)


@pytest.mark.parametrize("status_code", [404, 405, 501])
def test_non_supporting_rest_server_http_error_mapping(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
    status_code: int,
) -> None:
    """Verify HTTP 404 (route not found), 405, and 501 map cleanly to NotSupported across
    all 4 endpoints and that unsupported /unregister never deletes table data or falls back to DELETE."""
    s3 = _s3_client(seaweedfs_host_endpoint)
    ns = f"{NAMESPACE}_unsup_{status_code}"
    tbl = f"sail.{ns}.t_keep"
    overrides: dict[tuple[str, str], tuple[int, dict[str, Any] | None]] = {
        ("POST", "/properties"): (status_code, None),
        ("POST", "/views/rename"): (status_code, None),
        ("POST", "/register-view"): (status_code, None),
        ("POST", "/unregister"): (status_code, None),
    }
    with (
        _ddl_proxy(iceberg_rest_endpoint, status_overrides=overrides) as (proxy_uri, records),
        spark_connect_server(envs=iceberg_rest_server_env(proxy_uri, seaweedfs_host_endpoint)) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS sail.{ns}")
        spark.sql(f"DROP TABLE IF EXISTS {tbl} PURGE")
        try:
            spark.sql(f"CREATE TABLE {tbl} (id INT) USING iceberg")
            spark.sql(f"INSERT INTO {tbl} VALUES (10)")  # noqa: S608
            table_before = _load_table_result(iceberg_rest_endpoint, ns, "t_keep")
            objects_before = _list_s3_objects(s3, table_before["metadata"]["location"])
            records.clear()

            # 1. /namespaces/{ns}/properties
            with pytest.raises(Exception, match=r"(?i)not supported|does not support"):
                spark.sql(f"ALTER NAMESPACE sail.{ns} SET PROPERTIES ('k'='v')").collect()

            # 2. /views/rename
            with pytest.raises(Exception, match=r"(?i)not supported|does not support"):
                spark.sql(f"ALTER VIEW sail.{ns}.v1 RENAME TO sail.{ns}.v2").collect()

            # 3. /register-view
            with pytest.raises(Exception, match=r"(?i)not supported|does not support"):
                spark.sql(
                    f"CALL sail.system.register_view(view => 'sail.{ns}.v_reg', metadata_file => 's3://icebergdata/v.json')"
                ).collect()

            # 4. /unregister
            with pytest.raises(Exception, match=r"(?i)not supported|does not support"):
                spark.sql(f"CALL sail.system.unregister_table(table => '{tbl}')").collect()

            # Ensure no fallback DELETE was sent and both table and storage files remain intact.
            assert not any(m == "DELETE" and "/tables/t_keep" in p for m, p, _, _ in records)
            assert [(r["id"],) for r in spark.sql(f"SELECT * FROM {tbl}").collect()] == [(10,)]  # noqa: S608
            assert _list_s3_objects(s3, table_before["metadata"]["location"]) == objects_before
        finally:
            spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE")


def test_config_endpoints_omission_fails_fast_without_http_call(
    iceberg_rest_endpoint: str,
    seaweedfs_host_endpoint: str,
) -> None:
    """When /v1/config explicitly advertises an `endpoints` list that omits the 4 endpoints,
    Sail fails fast with NotSupported without sending any HTTP request to those routes."""
    ns = f"{NAMESPACE}_cfg_omit"
    minimal_endpoints = [
        "GET /v1/{prefix}/namespaces",
        "POST /v1/{prefix}/namespaces",
        "GET /v1/{prefix}/namespaces/{namespace}",
        "DELETE /v1/{prefix}/namespaces/{namespace}",
    ]
    with (
        _ddl_proxy(iceberg_rest_endpoint, config_endpoints=minimal_endpoints) as (proxy_uri, records),
        spark_connect_server(envs=iceberg_rest_server_env(proxy_uri, seaweedfs_host_endpoint)) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS sail.{ns}")
        try:
            records.clear()

            with pytest.raises(Exception, match=r"(?i)does not advertise support|not supported"):
                spark.sql(f"ALTER NAMESPACE sail.{ns} SET PROPERTIES ('k'='v')").collect()
            with pytest.raises(Exception, match=r"(?i)does not advertise support|not supported"):
                spark.sql(f"ALTER VIEW sail.{ns}.v1 RENAME TO sail.{ns}.v2").collect()
            with pytest.raises(Exception, match=r"(?i)does not advertise support|not supported"):
                spark.sql(
                    f"CALL sail.system.register_view(view => 'sail.{ns}.v_reg', metadata_file => 's3://icebergdata/v.json')"
                ).collect()
            with pytest.raises(Exception, match=r"(?i)does not advertise support|not supported"):
                spark.sql(f"CALL sail.system.unregister_table(table => 'sail.{ns}.t1')").collect()

            # Zero HTTP requests should have been sent to any of the 4 unadvertised endpoints!
            assert records == []
        finally:
            spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE")
