# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S105
"""End-to-end integration tests for OneLake (Delta & Iceberg) and Iceberg REST auth/vending.

Covers:
- OneLake dynamic Entra/OAuth 401 credential invalidation and token rotation retry (`CB-35(1)(a)`).
- OneLake Delta read-only filesystem discovery (`get_lakehouse_table`, `StorageDiscovery`,
  case-insensitive `normalize_delta_database`, 2-part GUID `canonical_namespace` cache sharing,
  and clean `NotSupported` rejection of catalog mutations) (`CB-35(1)(b),(c)`, `COLD2-04`, `MAIN-3236-2`).
- Iceberg REST 401 credential invalidation across bootstrap `/v1/config` and operational routes (`CB-35(2)`).
- Iceberg REST vended ADLS `.blob.` <-> `.dfs.` and path-style `https://` SAS matching against
  real Azurite (`COLD2-02`, `CB-05`).
"""

from __future__ import annotations

import json
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, unquote, urlsplit

import pytest

from pysail.testing._dev.containers.cloud_storage import (
    AZURITE_ACCOUNT,
    azurite_service,
    read_request_body,
)
from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.spark.session import spark_session_factory
from pysail.testing.spark.utils.common import is_jvm_spark
from pysail.tests._dev.spark.catalog.unity.vended._delta_seed import (
    SCHEMA_ID_VAL,
    build_delta_v0_files,
)

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = [
    pytest.mark.skipif(is_jvm_spark(), reason="Sail only: OneLake and Iceberg REST catalog auth and vending"),
    pytest.mark.timeout(300),
]


@pytest.fixture(scope="module", autouse=True)
def spark_doctest() -> None:
    """Skip package-level `remote`/`spark` fixtures; each test manages isolated Sail servers directly."""


def _write_local_delta_table(table_dir: Path, rows: dict[str, list[Any]]) -> str:
    table_dir.mkdir(parents=True, exist_ok=True)
    files = build_delta_v0_files(catalog_managed=False, initial_rows=rows, data_schema=SCHEMA_ID_VAL)
    entries = files.items() if isinstance(files, dict) else files
    for rel_path, content in entries:
        dst = table_dir / rel_path
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(content)
    return table_dir.resolve().as_uri()


def test_onelake_delta_readonly_discovery_dynamic_401_invalidation_and_guid_cache(tmp_path: Path) -> None:
    """OneLake Delta catalog performs read-only filesystem Delta discovery without `/delta/v1` or
    `/delta/preview/commits`, rotates Dynamic OAuth tokens on 401 via `invalidate`, folds mixed-case
    `<item>.Lakehouse` namespaces, unifies 1-part and 2-part GUID namespaces in CachingCatalogProvider,
    and rejects DDL/DML mutations cleanly."""
    ws_name = "myworkspace"
    item_full = "Sales.Lakehouse"
    ws_guid = "11111111-2222-3333-4444-555555555555"
    item_guid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"

    friendly_uri = _write_local_delta_table(tmp_path / "friendly_delta", {"id": [1, 2], "val": ["a", "b"]})
    guid_uri = _write_local_delta_table(tmp_path / "guid_delta", {"id": [77], "val": ["guid_ok"]})

    lock = threading.Lock()
    issued_tokens = ["ol-tok-1", "ol-tok-2", "ol-tok-3"]
    token_idx = 0
    valid_tokens: set[str] = set()
    oauth_calls: list[str] = []
    catalog_requests: list[tuple[str, str, str | None, int]] = []

    class _Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            del format, args

        def _json(self, status: int, payload: Any, auth: str | None) -> None:
            raw = json.dumps(payload).encode("utf-8")
            with lock:
                catalog_requests.append((self.command, self.path, auth, status))
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_POST(self) -> None:
            nonlocal token_idx
            _ = read_request_body(self)
            parsed = urlsplit(self.path)
            if parsed.path.endswith("/oauth2/v2.0/token"):
                with lock:
                    tok = issued_tokens[min(token_idx, len(issued_tokens) - 1)]
                    token_idx += 1
                    valid_tokens.add(tok)
                    oauth_calls.append(tok)
                raw = json.dumps({"access_token": tok, "token_type": "Bearer", "expires_in": 3600}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return
            self._json(
                405,
                {"error_code": "METHOD_NOT_ALLOWED", "message": "read-only"},
                self.headers.get("Authorization"),
            )

        def do_DELETE(self) -> None:
            self._json(
                405,
                {"error_code": "METHOD_NOT_ALLOWED", "message": "read-only"},
                self.headers.get("Authorization"),
            )

        def do_GET(self) -> None:
            auth = self.headers.get("Authorization")
            with lock:
                is_valid = bool(auth and auth.startswith("Bearer ") and auth[len("Bearer ") :] in valid_tokens)
            if not is_valid:
                self._json(401, {"error_code": "UNAUTHENTICATED", "message": "expired token"}, auth)
                return

            parsed = urlsplit(self.path)
            path = unquote(parsed.path)
            query = parse_qs(parsed.query)

            # Never implement `/delta/v1` or `/delta/preview/commits`: OneLake Delta must read `_delta_log` directly.
            if "/delta/" in path:
                self._json(404, {"error_code": "NOT_FOUND", "message": "no delta rest api"}, auth)
                return

            for prefix, cat_name, tbl_uri in (
                (f"/{ws_name}/{item_full}/api/2.1/unity-catalog", item_full, friendly_uri),
                (f"/{ws_guid}/{item_guid}/api/2.1/unity-catalog", item_guid, guid_uri),
            ):
                if not path.startswith(prefix):
                    continue
                rel = path[len(prefix) :]
                if rel == "/schemas":
                    self._json(200, {"schemas": [{"name": "dbo", "catalog_name": cat_name}]}, auth)
                    return
                if rel.lower() == f"/schemas/{cat_name}.dbo".lower():
                    req_cat = rel[len("/schemas/") : -len(".dbo")]
                    self._json(200, {"name": "dbo", "catalog_name": req_cat}, auth)
                    return
                if rel == "/tables" and query.get("schema_name") == ["dbo"]:
                    # Intentionally omit `columns` (`columns: []`) so Sail must discover schema from `_delta_log`.
                    self._json(
                        200,
                        {
                            "tables": [
                                {
                                    "name": "t1",
                                    "catalog_name": cat_name,
                                    "schema_name": "dbo",
                                    "table_type": "MANAGED",
                                    "data_source_format": "DELTA",
                                    "storage_location": tbl_uri,
                                    "table_id": str(uuid.uuid4()),
                                    "columns": [],
                                }
                            ]
                        },
                        auth,
                    )
                    return
                if rel.lower() == f"/tables/{cat_name}.dbo.t1".lower():
                    req_cat = rel[len("/tables/") : -len(".dbo.t1")]
                    self._json(
                        200,
                        {
                            "name": "t1",
                            "catalog_name": req_cat,
                            "schema_name": "dbo",
                            "table_type": "MANAGED",
                            "data_source_format": "DELTA",
                            "storage_location": tbl_uri,
                            "table_id": str(uuid.uuid4()),
                            "columns": [],
                        },
                        auth,
                    )
                    return
            self._json(404, {"error_code": "NOT_FOUND", "message": path}, auth)

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base_url = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        catalog_list = (
            "["
            f'{{name="ol_delta", type="onelake", url="{base_url}/{ws_name}/{item_full}", api="delta"}}, '
            f'{{name="ol_guid", type="onelake", url="{base_url}/{ws_guid}/{item_guid}", api="delta", '
            'database_cache_type="session", table_cache_type="session"}'
            "]"
        )
        with (
            isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__LIST": catalog_list,
                    "SAIL_CATALOG__DEFAULT_CATALOG": "ol_delta",
                    "AZURE_ALLOW_HTTP": "true",
                    "AZURE_STORAGE_ALLOW_HTTP": "true",
                    "AZURE_TENANT_ID": "ol-tenant",
                    "AZURE_CLIENT_ID": "ol-client",
                    "AZURE_CLIENT_SECRET": "ol-secret",
                    "AZURE_AUTHORITY_HOST": base_url,
                },
            ) as sail_srv,
            spark_session_factory(sail_srv.remote) as sessions,
        ):
            sess = sessions.create()

            # 1. Initial Dynamic token fetch (`ol-tok-1`) + read-only filesystem Delta discovery (`columns: []`).
            assert [tuple(r) for r in sess.sql("SELECT id, val FROM ol_delta.dbo.t1 ORDER BY id").collect()] == [
                (1, "a"),
                (2, "b"),
            ]
            with lock:
                assert oauth_calls == ["ol-tok-1"]
                assert not any("/delta/" in p for _, p, _, _ in catalog_requests)

            # 2. Revoke `ol-tok-1` (`ol-tok-1` -> 401; `ol-tok-2` -> 200): `OneLakeCredentials::invalidate`
            #    must evict the 3600s cached `CachedAzureProvider`, fetch `ol-tok-2`, and succeed!
            with lock:
                valid_tokens.discard("ol-tok-1")
            # Also exercise case-insensitive `normalize_delta_database` (`SALES.LAKEHOUSE` vs `Sales.Lakehouse`).
            assert [
                tuple(r)
                for r in sess.sql("SELECT id, val FROM ol_delta.`SALES.LAKEHOUSE`.dbo.t1 ORDER BY id").collect()
            ] == [(1, "a"), (2, "b")]
            with lock:
                assert oauth_calls == ["ol-tok-1", "ol-tok-2"]
                assert any(status == 401 and auth == "Bearer ol-tok-1" for _, _, auth, status in catalog_requests)

            # 3. `DESCRIBE TABLE` hydrates schema from `_delta_log` even though catalog returned `columns: []`.
            desc = [(r.col_name, r.data_type) for r in sess.sql("DESCRIBE TABLE ol_delta.dbo.t1").collect()]
            assert desc == [("id", "int"), ("val", "string")]

            # 4. 2-part GUID namespace `ol_guid.<item_guid>.dbo` and 1-part `ol_guid.dbo` share the same
            #    `CachingCatalogProvider` canonical namespace (`0` duplicate `GET /tables` calls).
            assert [r.tableName for r in sess.sql(f"SHOW TABLES IN ol_guid.`{item_guid}`.dbo").collect()] == ["t1"]
            with lock:
                guid_list_before = sum(
                    1
                    for m, p, _, s in catalog_requests
                    if m == "GET" and f"/{ws_guid}/{item_guid}/api/2.1/unity-catalog/tables?" in p and s == 200
                )
            assert [r.tableName for r in sess.sql("SHOW TABLES IN ol_guid.dbo").collect()] == ["t1"]
            with lock:
                guid_list_after = sum(
                    1
                    for m, p, _, s in catalog_requests
                    if m == "GET" and f"/{ws_guid}/{item_guid}/api/2.1/unity-catalog/tables?" in p and s == 200
                )
            assert guid_list_after == guid_list_before == 1
            assert [tuple(r) for r in sess.sql("SELECT id, val FROM ol_guid.dbo.t1").collect()] == [(77, "guid_ok")]

            # 5. Catalog mutations and DML writes on OneLake Delta fail cleanly as read-only (`NotSupported`)
            #    without issuing any POST/DELETE requests to the OneLake endpoint.
            with lock:
                mut_before = sum(1 for m, p, _, _ in catalog_requests if m in ("POST", "DELETE") and "oauth2" not in p)
            for bad_sql in (
                "CREATE SCHEMA ol_delta.new_db",
                "DROP SCHEMA ol_delta.dbo",
                "CREATE TABLE ol_delta.dbo.t_new (id INT) USING delta",
                "DROP TABLE ol_delta.dbo.t1",
                "INSERT INTO ol_delta.dbo.t1 VALUES (3, 'nope')",
            ):
                with pytest.raises(Exception, match=r"(?i)read-only|not supported|unsupported"):
                    sess.sql(bad_sql).collect()
            with lock:
                mut_after = sum(1 for m, p, _, _ in catalog_requests if m in ("POST", "DELETE") and "oauth2" not in p)
            assert mut_after == mut_before == 0
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_iceberg_rest_401_credential_invalidation_and_adls_blob_dfs_vended_sas() -> None:
    """IcebergRestCatalogProvider calls `credentials.invalidate` on HTTP 401 (both bootstrap `/v1/config`
    and operational namespace/table calls), and matches vended `adls.sas-token.<acct>.blob.core.windows.net`
    against `abfss://<cont>@<acct>.dfs.core.windows.net/...` (and `.dfs.` SAS key against `https://...blob...`)
    against real Azurite."""
    dfs_host = f"{AZURITE_ACCOUNT}.dfs.core.windows.net"
    blob_host = f"{AZURITE_ACCOUNT}.blob.core.windows.net"

    with azurite_service(containers=("icecont",)) as azurite:
        ice_sas = azurite.generate_container_sas("icecont", permissions="racwdl")
        bad_sas = "sv=2021-08-06&sr=c&sp=rl&se=2099-01-01T00:00:00Z&sig=INVALID%3D"

        def _iceberg_empty_v2_metadata(table_location: str, table_uuid: str) -> dict[str, Any]:
            return {
                "format-version": 2,
                "table-uuid": table_uuid,
                "location": table_location,
                "last-sequence-number": 0,
                "last-updated-ms": 1700000000000,
                "last-column-id": 2,
                "current-schema-id": 0,
                "schemas": [
                    {
                        "type": "struct",
                        "schema-id": 0,
                        "fields": [
                            {"id": 1, "name": "id", "required": False, "type": "int"},
                            {"id": 2, "name": "val", "required": False, "type": "string"},
                        ],
                    }
                ],
                "default-spec-id": 0,
                "partition-specs": [{"spec-id": 0, "fields": []}],
                "last-partition-id": 999,
                "default-sort-order-id": 0,
                "sort-orders": [{"order-id": 0, "fields": []}],
                "properties": {},
                "current-snapshot-id": -1,
                "snapshots": [],
                "snapshot-log": [],
                "metadata-log": [],
            }

        loc_abfss = f"abfss://icecont@{dfs_host}/wh/db/t_blob_key"
        meta_abfss_rel = "wh/db/t_blob_key/metadata/00000-init.metadata.json"
        meta_abfss = _iceberg_empty_v2_metadata(loc_abfss, str(uuid.uuid4()))
        azurite.put_blob("icecont", meta_abfss_rel, json.dumps(meta_abfss).encode("utf-8"))

        loc_https = f"https://{blob_host}/icecont/wh/db/t_dfs_key"
        meta_https_rel = "wh/db/t_dfs_key/metadata/00000-init.metadata.json"
        meta_https = _iceberg_empty_v2_metadata(loc_https, str(uuid.uuid4()))
        azurite.put_blob("icecont", meta_https_rel, json.dumps(meta_https).encode("utf-8"))

        lock = threading.Lock()
        # `ice-tok-1` is already expired before `/v1/config`, forcing bootstrap 401 -> `invalidate` -> `ice-tok-2`!
        # Then after `/v1/config` + `SHOW SCHEMAS`, we advance `active_token` to `ice-tok-3`, forcing operational 401!
        issued_tokens = ["ice-tok-1", "ice-tok-2", "ice-tok-3"]
        token_idx = 0
        active_token = "ice-tok-2"
        oauth_calls: list[str] = []
        rest_statuses: list[tuple[str, str | None, int]] = []

        class _IceHandler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                del format, args

            def _json(self, status: int, payload: Any, auth: str | None) -> None:
                raw = json.dumps(payload).encode("utf-8")
                with lock:
                    rest_statuses.append((self.path, auth, status))
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_POST(self) -> None:
                nonlocal token_idx
                _ = read_request_body(self)
                if urlsplit(self.path).path.endswith("/oauth2/v2.0/token"):
                    with lock:
                        tok = issued_tokens[min(token_idx, len(issued_tokens) - 1)]
                        token_idx += 1
                        oauth_calls.append(tok)
                    raw = json.dumps({"access_token": tok, "token_type": "Bearer", "expires_in": 3600}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                    return
                self._json(404, {"error": {"message": "not found", "type": "NoSuchEndpoint", "code": 404}}, None)

            def do_GET(self) -> None:
                auth = self.headers.get("Authorization")
                with lock:
                    expected = f"Bearer {active_token}"
                if auth != expected:
                    self._json(
                        401,
                        {"error": {"message": "Unauthorized", "type": "NotAuthorizedException", "code": 401}},
                        auth,
                    )
                    return

                path = unquote(urlsplit(self.path).path)
                if path == "/v1/config":
                    self._json(200, {"defaults": {}, "overrides": {"prefix": "pfx"}}, auth)
                    return
                if path == "/v1/pfx/namespaces":
                    self._json(200, {"namespaces": [["db"]]}, auth)
                    return
                if path == "/v1/pfx/namespaces/db":
                    self._json(200, {"namespace": ["db"], "properties": {}}, auth)
                    return
                if path == "/v1/pfx/namespaces/db/tables":
                    self._json(
                        200,
                        {
                            "identifiers": [
                                {"namespace": ["db"], "name": "t_blob_key"},
                                {"namespace": ["db"], "name": "t_dfs_key"},
                                {"namespace": ["db"], "name": "t_bad_sas"},
                            ]
                        },
                        auth,
                    )
                    return
                if path == "/v1/pfx/namespaces/db/tables/t_blob_key":
                    # `.blob.core.windows.net` SAS config key against `abfss://...@<acct>.dfs.core.windows.net/...`!
                    self._json(
                        200,
                        {
                            "metadata-location": f"{loc_abfss}/metadata/00000-init.metadata.json",
                            "metadata": meta_abfss,
                            "config": {f"adls.sas-token.{blob_host}": ice_sas},
                        },
                        auth,
                    )
                    return
                if path == "/v1/pfx/namespaces/db/tables/t_dfs_key":
                    # `.dfs.core.windows.net` SAS config key against `https://<acct>.blob.core.windows.net/icecont/...`!
                    self._json(
                        200,
                        {
                            "metadata-location": f"{loc_https}/metadata/00000-init.metadata.json",
                            "metadata": meta_https,
                            "config": {f"adls.sas-token.{dfs_host}": ice_sas},
                        },
                        auth,
                    )
                    return
                if path == "/v1/pfx/namespaces/db/tables/t_bad_sas":
                    self._json(
                        200,
                        {
                            "metadata-location": f"{loc_abfss}/metadata/00000-init.metadata.json",
                            "metadata": meta_abfss,
                            "config": {f"adls.sas-token.{blob_host}": bad_sas},
                        },
                        auth,
                    )
                    return
                self._json(404, {"error": {"message": path, "type": "NoSuchTableException", "code": 404}}, auth)

        server = ThreadingHTTPServer(("127.0.0.1", 0), _IceHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base_url = f"http://127.0.0.1:{server.server_address[1]}"
        try:
            catalog_cfg = (
                f'[{{name="ol_ice", type="onelake", url="{base_url}/ws/wh.Warehouse", '
                'api="iceberg", vended_credentials=true}]'
            )
            with (
                isolated_spark_connect_server(
                    mode="local",
                    envs={
                        "SAIL_CATALOG__LIST": catalog_cfg,
                        "AZURE_STORAGE_ENDPOINT": azurite.host_endpoint,
                        "AZURE_ALLOW_HTTP": "true",
                        "AZURE_STORAGE_ALLOW_HTTP": "true",
                        "AZURE_TENANT_ID": "ice-tenant",
                        "AZURE_CLIENT_ID": "ice-client",
                        "AZURE_CLIENT_SECRET": "ice-secret",
                        "AZURE_AUTHORITY_HOST": base_url,
                    },
                ) as sail_srv,
                spark_session_factory(sail_srv.remote) as sessions,
            ):
                sess = sessions.create()

                # 1. Bootstrap `/v1/config` saw 401 on `ice-tok-1`, invalidated cached provider, and
                #    retried with `ice-tok-2`!
                assert [r[0] for r in sess.sql("SHOW SCHEMAS IN ol_ice").collect()] == ["db"]
                with lock:
                    assert oauth_calls == ["ice-tok-1", "ice-tok-2"]
                    assert any(
                        p.startswith("/v1/config") and auth == "Bearer ice-tok-1" and s == 401
                        for p, auth, s in rest_statuses
                    )

                # 2. Revoke `ice-tok-2` (`active_token = "ice-tok-3"`) and query both Azurite-backed Iceberg tables
                #    (zero ambient Azure credentials: only vended ADLS SAS authorizes reading `metadata.json`!).
                with lock:
                    active_token = "ice-tok-3"
                assert sess.sql("SELECT id, val FROM ol_ice.db.t_blob_key").collect() == []
                assert sess.sql("SELECT id, val FROM ol_ice.db.t_dfs_key").collect() == []
                with pytest.raises(Exception, match=r"(?i)403|auth|signature|forbidden|failed"):
                    sess.sql("SELECT id, val FROM ol_ice.db.t_bad_sas").collect()
                with lock:
                    assert oauth_calls == ["ice-tok-1", "ice-tok-2", "ice-tok-3"]
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)
