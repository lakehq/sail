# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

"""Real-Docker S3 catalog-managed Delta performance invariants, TableCacheKey, and S3 412 tests.

Runs against real OSS Unity Catalog (`uc-0.7.0` and `uc-0.4.0`), real Silo S3/STS, and a thin
SigV4-preserving S3 passthrough proxy (`s3_passthrough_proxy`) for exact HTTP HEAD/GET counting
and deterministic concurrent S3 `If-None-Match: *` -> real HTTP `412 Precondition Failed` races.
"""

from __future__ import annotations

import contextlib
import json
import urllib.parse
import uuid
from http.server import BaseHTTPRequestHandler
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

import pytest
import requests
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from pyspark.sql import Row
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

from pysail.testing._dev.containers.cloud_storage import s3_passthrough_proxy, serve_local_http
from pysail.testing._dev.containers.unity import pull_image
from pysail.testing._dev.containers.unity_defaults import DEFAULT_CATALOG
from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.unity._fault_proxy import table_api_column
from pysail.tests._dev.spark.catalog.unity.vended._delta_seed import (
    SCHEMA_ID_VAL,
    build_delta_v0_files,
    build_staged_commit_files,
    create_unity_schema,
    finalize_unity_managed_delta_table,
    future_ms,
    parse_bucket_prefix,
    rewrite_table_location,
    stage_unity_table,
    upload_files,
)
from pysail.tests._dev.spark.catalog.unity.vended.conftest import (
    REGION,
    STORE_PASSWORD,
    STORE_USER,
    VendedStorage,
    _wait_for,
    unity_rbac_proxy,
    unity_vended_server,
)

if TYPE_CHECKING:
    from collections.abc import Generator, Iterator
    from pathlib import Path

    from pysail.testing._dev.isolated_server import SailMode

pytestmark = pytest.mark.timeout(600)

_LEGACY_UNITY_IMAGE = "unitycatalog/unitycatalog:v0.4.0"
_HOST = "host.docker.internal"


@pytest.fixture(scope="module", autouse=True)
def spark_doctest() -> None:
    """Skip default `spark` / `sail_mode` autouse parametrization; tests manage isolated servers directly."""


@pytest.fixture(scope="module")
def legacy_unity_url(
    vended_storage: VendedStorage, tmp_path_factory: pytest.TempPathFactory
) -> Generator[str, None, None]:
    """Start a real legacy Unity Catalog (`v0.4.0`) backed by S3 storage on real Silo."""
    properties: Path = tmp_path_factory.mktemp("unity_legacy_s3") / "server.properties"
    properties.write_text(
        "server.env=dev\nserver.authorization=disable\nserver.managed-table.enabled=true\n"
        f"s3.bucketPath.0=s3://unity\ns3.region.0={REGION}\n"
        "s3.awsRoleArn.0=arn:aws:iam::000000000000:role/unity\n"
        "s3.accessKey.0=unity\ns3.secretKey.0=unity\n"
    )
    pull_image(_LEGACY_UNITY_IMAGE)
    container = (
        DockerContainer(_LEGACY_UNITY_IMAGE)
        .with_exposed_ports(8080)
        .with_env("AWS_ENDPOINT_URL_STS", vended_storage.hook)
        .with_volume_mapping(str(properties), "/home/unitycatalog/etc/conf/server.properties", "ro")
        .with_kwargs(extra_hosts={_HOST: "host-gateway"})
        .waiting_for(
            LogMessageWaitStrategy(
                "###################################################################"
            ).with_startup_timeout(120)
        )
    )
    with container:
        url = f"http://{container.get_container_host_ip()}:{container.get_exposed_port(8080)}/api/2.1/unity-catalog"
        _wait_for(f"{url}/catalogs")
        for path, payload in (
            ("catalogs", {"name": DEFAULT_CATALOG, "storage_root": "s3://unity/legacy_root"}),
            ("schemas", {"name": "default", "catalog_name": DEFAULT_CATALOG}),
        ):
            requests.post(f"{url}/{path}", json=payload, timeout=30).raise_for_status()
        yield url


def _table_prefix(unity_url: str, schema: str, table: str) -> str:
    resp = requests.get(f"{unity_url}/tables/{DEFAULT_CATALOG}.{schema}.{table}", timeout=30)
    resp.raise_for_status()
    _, prefix = parse_bucket_prefix(resp.json()["storage_location"])
    return prefix


def _delta_load_table(unity_url: str, schema: str, table: str) -> dict[str, Any]:
    resp = requests.get(
        f"{unity_url}/delta/v1/catalogs/{quote(DEFAULT_CATALOG, safe='')}"
        f"/schemas/{quote(schema, safe='')}/tables/{quote(table, safe='')}",
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json()


def test_http_head_get_perf_invariants_and_table_cache_key(vended_storage: VendedStorage, vended_unity_url: str):
    """Verify exact S3 HTTP HEAD/GET invariants and DeltaTableCache key hit/miss on real uc-0.7.0 + real Silo:
    - 0 HEAD on staged commit when uc-0.7.0 provides file-size > 0 vs 1 HEAD when file-size == 0
    - Non-catalog-managed managed table loaded once (GET 000...000.json == 1)
    - INSERT publishes from in-memory log bytes (0 GETs on _staged_commits)
    - TableCacheKey hit on versionAsOf=1 (metadataAsDataRead=true) as latest-table-version advances 1->2,
      vs cache miss when the v1 staged commit file swaps
    - Published non-CM table under metadataAsDataRead=true hits DeltaTableCache with 0 extra HEADs.
    """
    db = f"perf_{uuid.uuid4().hex[:8]}"
    create_unity_schema(vended_unity_url, db)
    s3_admin = vended_storage.client("s3")

    zero_size_tables: set[str] = set()
    v1_swap: dict[str, dict[str, Any]] = {}

    def _table_tx(path: str, data: dict[str, Any]) -> dict[str, Any]:
        if "/delta/v1/" not in path:
            return data
        commits = data.get("commits")
        if not isinstance(commits, list):
            return data
        for tname in zero_size_tables:
            if path.endswith(f"/{tname}"):
                for commit in commits:
                    if isinstance(commit, dict) and commit.get("version") == 1:
                        commit["file-size"] = 0
                return data
        for tname, replacement in v1_swap.items():
            if path.endswith(f"/{tname}"):
                data["commits"] = [
                    replacement if (isinstance(c, dict) and c.get("version") == 1) else c for c in commits
                ]
                return data
        return data

    with (
        s3_passthrough_proxy(vended_storage.endpoint) as s3_proxy,
        unity_rbac_proxy(vended_unity_url, table_response_transform=_table_tx) as uc_proxy,
        unity_vended_server(uc_proxy.unity_url, mode="local", aws_endpoint=s3_proxy.endpoint) as remote_perf,
        spark_session_factory(remote_perf) as sessions,
    ):
        writer = sessions.create()

        # 0 HEAD when catalog supplies real file-size > 0 vs 1 HEAD when file-size == 0.
        writer.sql(f"CREATE TABLE {db}.t_sized USING DELTA AS SELECT 1 AS id, 'v0' AS val")
        writer.sql(f"INSERT INTO {db}.t_sized VALUES (2, 'v1')")
        sized_prefix = _table_prefix(vended_unity_url, db, "t_sized")
        # Remove published v1 so Sail MUST read the unbackfilled ratified staged commit from uc-0.7.0.
        s3_admin.delete_object(Bucket="unity", Key=f"{sized_prefix}/_delta_log/00000000000000000001.json")

        reader_sized = sessions.create()
        s3_proxy.clear()
        assert reader_sized.sql(f"SELECT id FROM {db}.t_sized ORDER BY id").collect() == [Row(id=1), Row(id=2)]
        assert s3_proxy.count(method="HEAD", key_prefix=f"{sized_prefix}/_delta_log/_staged_commits/") == 0, (
            s3_proxy.records()
        )
        assert s3_proxy.count(method="GET", key_prefix=f"{sized_prefix}/_delta_log/_staged_commits/") >= 1, (
            s3_proxy.records()
        )

        writer.sql(f"CREATE TABLE {db}.t_zero USING DELTA AS SELECT 1 AS id, 'v0' AS val")
        writer.sql(f"INSERT INTO {db}.t_zero VALUES (3, 'z')")
        zero_prefix = _table_prefix(vended_unity_url, db, "t_zero")
        s3_admin.delete_object(Bucket="unity", Key=f"{zero_prefix}/_delta_log/00000000000000000001.json")
        zero_size_tables.add("t_zero")

        reader_zero = sessions.create()
        s3_proxy.clear()
        assert reader_zero.sql(f"SELECT id FROM {db}.t_zero ORDER BY id").collect() == [Row(id=1), Row(id=3)]
        assert s3_proxy.count(method="HEAD", key_prefix=f"{zero_prefix}/_delta_log/_staged_commits/") == 1, (
            s3_proxy.records()
        )

        # Non-catalog-managed managed table on real Silo: GET 000...000.json == 1.
        ncm_id, ncm_loc = stage_unity_table(vended_unity_url, db, "ncm_once")
        _, ncm_prefix = parse_bucket_prefix(ncm_loc)
        ncm_files = build_delta_v0_files(
            catalog_managed=False, initial_rows={"id": [10], "val": ["once"]}, data_schema=SCHEMA_ID_VAL
        )
        upload_files(lambda k, b: s3_admin.put_object(Bucket="unity", Key=k, Body=b), ncm_prefix, ncm_files)
        finalize_unity_managed_delta_table(vended_unity_url, db, "ncm_once", ncm_id, ncm_loc)

        reader_ncm = sessions.create()
        s3_proxy.clear()
        assert reader_ncm.sql(f"SELECT id FROM {db}.ncm_once").collect() == [Row(id=10)]
        assert s3_proxy.count(method="GET", key=f"{ncm_prefix}/_delta_log/00000000000000000000.json") == 1, (
            s3_proxy.records()
        )

        # INSERT publishes from in-memory log bytes: 0 GETs on _staged_commits during INSERT.
        writer.sql(f"CREATE TABLE {db}.t_pub USING DELTA AS SELECT 1 AS id, 'v0' AS val")
        pub_prefix = _table_prefix(vended_unity_url, db, "t_pub")
        s3_proxy.clear()
        writer.sql(f"INSERT INTO {db}.t_pub VALUES (9, 'inmem')")
        assert s3_proxy.count(method="GET", key_prefix=f"{pub_prefix}/_delta_log/_staged_commits/") == 0, (
            s3_proxy.records()
        )
        # Published v1 commit exists directly on real Silo.
        s3_admin.head_object(Bucket="unity", Key=f"{pub_prefix}/_delta_log/00000000000000000001.json")

        # TableCacheKey hit on versionAsOf=1 (metadataAsDataRead=true) as latest-table-version
        # advances 1 -> 2, vs cache miss when v1 staged commit file swaps.
        writer.sql(f"CREATE TABLE {db}.t_cache USING DELTA AS SELECT 1 AS id, 'v0' AS val")
        writer.sql(f"INSERT INTO {db}.t_cache VALUES (2, 'c1')")
        cache_prefix = _table_prefix(vended_unity_url, db, "t_cache")
        s3_admin.delete_object(Bucket="unity", Key=f"{cache_prefix}/_delta_log/00000000000000000001.json")

        loaded = _delta_load_table(vended_unity_url, db, "t_cache")
        table_uuid = loaded["metadata"]["table-uuid"]
        v1_commit = next(c for c in loaded["commits"] if c["version"] == 1)
        fc1 = v1_commit["file-name"]
        tc1 = int(v1_commit["timestamp"])

        cache_session = sessions.create()
        s3_proxy.clear()
        assert cache_session.read.option("metadataAsDataRead", "true").option("versionAsOf", "1").table(
            f"{db}.t_cache"
        ).orderBy("id").collect() == [Row(id=1, val="v0"), Row(id=2, val="c1")]
        first_fc1_gets = s3_proxy.count(method="GET", key=f"{cache_prefix}/_delta_log/_staged_commits/{fc1}")
        assert first_fc1_gets >= 2, f"expected >=2 GETs on cold cache, got {first_fc1_gets}"

        # Advance latest-table-version to 2 on real uc-0.7.0 while keeping v1 unbackfilled & identical.
        fc2, sc2, tc2, v2_files = build_staged_commit_files(
            2, rows={"id": [3], "val": ["c2"]}, data_schema=SCHEMA_ID_VAL, in_commit_timestamp=tc1 + 10_000
        )
        upload_files(lambda k, b: s3_admin.put_object(Bucket="unity", Key=k, Body=b), cache_prefix, v2_files)
        commit_v2_resp = requests.post(
            f"{vended_unity_url}/delta/v1/catalogs/{quote(DEFAULT_CATALOG, safe='')}"
            f"/schemas/{quote(db, safe='')}/tables/t_cache",
            json={
                "requirements": [{"type": "assert-table-uuid", "uuid": table_uuid}],
                "updates": [
                    {
                        "action": "add-commit",
                        "commit": {
                            "version": 2,
                            "timestamp": tc2,
                            "file-name": fc2,
                            "file-size": sc2,
                            "file-modification-timestamp": tc2,
                        },
                    }
                ],
            },
            timeout=30,
        )
        if not commit_v2_resp.ok:
            msg = f"POST v2 commit failed ({commit_v2_resp.status_code}): {commit_v2_resp.text}"
            raise RuntimeError(msg)

        s3_proxy.clear()
        assert cache_session.read.option("metadataAsDataRead", "true").option("versionAsOf", "1").table(
            f"{db}.t_cache"
        ).orderBy("id").collect() == [Row(id=1, val="v0"), Row(id=2, val="c1")]
        hit_fc1_gets = s3_proxy.count(method="GET", key=f"{cache_prefix}/_delta_log/_staged_commits/{fc1}")
        assert hit_fc1_gets == first_fc1_gets - 1, (
            f"expected DeltaTableCache hit ({first_fc1_gets - 1} GETs), got {hit_fc1_gets}"
        )

        # Upload an alternate staged v1 commit to real Silo and swap v1 in uc_proxy -> MUST cache-miss!
        fc1_new, sc1_new, tc1_new, v1_alt_files = build_staged_commit_files(
            1, rows={"id": [22], "val": ["c1_swapped"]}, data_schema=SCHEMA_ID_VAL, in_commit_timestamp=tc1 + 1_000
        )
        upload_files(lambda k, b: s3_admin.put_object(Bucket="unity", Key=k, Body=b), cache_prefix, v1_alt_files)
        v1_swap["t_cache"] = {
            "version": 1,
            "timestamp": tc1_new,
            "file-name": fc1_new,
            "file-size": sc1_new,
            "file-modification-timestamp": tc1_new,
        }
        s3_proxy.clear()
        assert cache_session.read.option("metadataAsDataRead", "true").option("versionAsOf", "1").table(
            f"{db}.t_cache"
        ).orderBy("id").collect() == [Row(id=1, val="v0"), Row(id=22, val="c1_swapped")]
        miss_fc1_gets = s3_proxy.count(method="GET", key=f"{cache_prefix}/_delta_log/_staged_commits/{fc1_new}")
        assert miss_fc1_gets == first_fc1_gets, (
            f"expected DeltaTableCache miss ({first_fc1_gets} GETs) after v1 swap, got {miss_fc1_gets}"
        )

        # Published non-CM table under `metadataAsDataRead=true` hits DeltaTableCache with 0 extra HEADs
        # (only the single log-scan HEAD on 000...000.json, never a second HEAD inside DeltaTableCache::get).
        ncm_v0_key = f"{ncm_prefix}/_delta_log/00000000000000000000.json"
        s3_proxy.clear()
        assert cache_session.read.option("metadataAsDataRead", "true").table(f"{db}.ncm_once").collect() == [
            Row(id=10, val="once")
        ]
        cold_v0_heads = s3_proxy.count(method="HEAD", key=ncm_v0_key)
        cold_v0_gets = s3_proxy.count(method="GET", key=ncm_v0_key)
        assert cold_v0_heads == 1, f"expected 1 log-scan HEAD (0 from DeltaTableCache), got {cold_v0_heads}"
        assert cold_v0_gets >= 2, f"expected >=2 GETs on cold cache, got {cold_v0_gets}"

        s3_proxy.clear()
        assert cache_session.read.option("metadataAsDataRead", "true").table(f"{db}.ncm_once").collect() == [
            Row(id=10, val="once")
        ]
        warm_v0_heads = s3_proxy.count(method="HEAD", key=ncm_v0_key)
        warm_v0_gets = s3_proxy.count(method="GET", key=ncm_v0_key)
        assert warm_v0_heads == 1, f"expected 1 log-scan HEAD (0 from DeltaTableCache hit), got {warm_v0_heads}"
        assert warm_v0_gets == cold_v0_gets - 1, (
            f"expected DeltaTableCache hit ({cold_v0_gets - 1} GETs), got {warm_v0_gets}"
        )


def test_legacy_missing_delta_log_concurrent_s3_412_bootstrap(vended_storage: VendedStorage, legacy_unity_url: str):
    """Verify S3 412 bootstrap recovery against real uc-0.4.0 + real Silo (and confirm legacy never calls /credentials):
    a competing v0 uploaded directly to real Silo right before Sail's conditional v0 PUT triggers a
    real Silo HTTP 412 Precondition Failed, and Sail recovers cleanly by reading the winning v0."""
    db = f"leg412_{uuid.uuid4().hex[:8]}"
    create_unity_schema(legacy_unity_url, db)
    s3_admin = vended_storage.client("s3")

    boot_id, boot_loc = stage_unity_table(legacy_unity_url, db, "leg_boot")
    _, boot_prefix = parse_bucket_prefix(boot_loc)
    finalize_unity_managed_delta_table(
        legacy_unity_url,
        db,
        "leg_boot",
        boot_id,
        boot_loc,
        columns=[table_api_column("id", "INT", 0)],
        extra_properties={
            "delta.feature.catalogManaged": "supported",
            "delta.enableInCommitTimestamps": "true",
        },
    )

    v0_key = f"{boot_prefix}/_delta_log/00000000000000000000.json"
    competing_v0_files = build_delta_v0_files(
        catalog_managed=True,
        table_id=boot_id,
        fields=[{"name": "id", "type": "integer", "nullable": True, "metadata": {}}],
    )

    with (
        s3_passthrough_proxy(vended_storage.endpoint) as s3_proxy,
        unity_rbac_proxy(legacy_unity_url) as legacy_proxy,
        unity_vended_server(
            legacy_proxy.unity_url,
            mode="local",
            aws_endpoint=s3_proxy.endpoint,
            ambient_credentials=(STORE_USER, STORE_PASSWORD),
        ) as remote_leg,
        spark_session_factory(remote_leg) as sessions,
    ):
        # Right before Sail's conditional v0 PUT (If-None-Match: *) reaches Silo, write a competing
        # v0 directly to real Silo so Silo returns a genuine HTTP 412 Precondition Failed.
        s3_proxy.add_before_forward(
            ("PUT", v0_key),
            lambda _m, _b, _k, _body: upload_files(
                lambda key, data: s3_admin.put_object(Bucket="unity", Key=key, Body=data),
                boot_prefix,
                competing_v0_files,
            ),
        )
        session = sessions.create()
        assert session.sql(f"SELECT id FROM {db}.leg_boot").collect() == []
        assert s3_proxy.count(method="PUT", key=v0_key, status=412) == 1, s3_proxy.records()
        s3_admin.head_object(Bucket="unity", Key=v0_key)
        # Legacy uc-0.4.0 never receives Delta REST API /credentials calls.
        assert not legacy_proxy.snapshot_credential_requests(), legacy_proxy.snapshot_credential_requests()


def test_v1_ctas_column_mapping_mismatch_on_concurrent_s3_412(vended_storage: VendedStorage, vended_unity_url: str):
    """Verify CTAS column-mapping mismatch detection on S3 412 against real uc-0.7.0 + real Silo STS:
    when a concurrent writer creates a v0 log with conflicting column-mapping physical names right
    before Sail's conditional v0 PUT, real Silo returns HTTP 412 and Sail rejects the mismatch."""
    db = f"cm412_{uuid.uuid4().hex[:8]}"
    create_unity_schema(vended_unity_url, db)
    s3_admin = vended_storage.client("s3")

    def _upload_mismatched_v0(_method: str, bucket: str, key: str, _body: bytes) -> None:
        table_prefix = key.split("/_delta_log/")[0]
        mismatched_files = build_delta_v0_files(
            catalog_managed=True,
            fields=[
                {
                    "name": "id",
                    "type": "integer",
                    "nullable": False,
                    "metadata": {"delta.columnMapping.id": 1, "delta.columnMapping.physicalName": "other_phys_id"},
                }
            ],
            reader_features=["catalogManaged", "columnMapping"],
            writer_features=["catalogManaged", "columnMapping", "inCommitTimestamp"],
            extra_config={"delta.columnMapping.mode": "name", "delta.columnMapping.maxColumnId": "1"},
        )
        upload_files(lambda k, b: s3_admin.put_object(Bucket=bucket, Key=k, Body=b), table_prefix, mismatched_files)

    with (
        s3_passthrough_proxy(vended_storage.endpoint) as s3_proxy,
        unity_vended_server(vended_unity_url, mode="local", aws_endpoint=s3_proxy.endpoint) as remote_cm,
        spark_session_factory(remote_cm) as sessions,
    ):
        s3_proxy.add_before_forward(
            lambda method, _b, key: method == "PUT" and key.endswith("/_delta_log/00000000000000000000.json"),
            _upload_mismatched_v0,
        )
        session = sessions.create()
        with pytest.raises(Exception, match=r"(?i)different metadata|column mapping|mismatch|physical|protocol"):
            session.sql(
                f"""
                CREATE TABLE {db}.ctas_mismatch
                USING delta
                TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
                AS SELECT 1 AS id
                """
            )
        assert s3_proxy.count(method="PUT", status=412) == 1, s3_proxy.records()


@contextlib.contextmanager
def _namespaced_silo_proxy(
    silo_endpoint: str,
    virtual_bucket: str,
    backend_prefix: str,
    required_access_key: str,
) -> Iterator[str]:
    """Thin S3 path-style proxy mapping ``/{virtual_bucket}/...`` onto ``/unity/{backend_prefix}/...`` on Silo."""
    prefix_with_slash = f"{backend_prefix.strip('/')}/"
    v_prefix = f"/{virtual_bucket}"

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args: object) -> None:
            pass

        def _handle(self) -> None:
            auth = self.headers.get("Authorization", "")
            if f"Credential={required_access_key}/" not in auth:
                err = b"<Error><Code>AccessDenied</Code><Message>Unauthorized key</Message></Error>"
                self.send_response(403)
                self.send_header("Content-Type", "application/xml")
                self.send_header("Content-Length", str(len(err)))
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(err)
                return

            split = urllib.parse.urlsplit(self.path)
            raw_path = split.path
            query_params = urllib.parse.parse_qsl(split.query, keep_blank_values=True)
            if raw_path in {v_prefix, f"{v_prefix}/"}:
                upstream_path = "/unity"
                rewritten = []
                saw_prefix = False
                for k, v in query_params:
                    if k == "prefix":
                        rewritten.append((k, f"{prefix_with_slash}{v.lstrip('/')}"))
                        saw_prefix = True
                    else:
                        rewritten.append((k, v))
                if not saw_prefix:
                    rewritten.append(("prefix", prefix_with_slash))
                upstream_query = urllib.parse.urlencode(rewritten)
            elif raw_path.startswith(f"{v_prefix}/"):
                upstream_path = f"/unity/{prefix_with_slash}{raw_path[len(v_prefix) + 1 :]}"
                upstream_query = split.query
            else:
                upstream_path = raw_path
                upstream_query = split.query

            upstream_url = f"{silo_endpoint.rstrip('/')}{upstream_path}"
            if upstream_query:
                upstream_url = f"{upstream_url}?{upstream_query}"

            length = int(self.headers.get("Content-Length") or 0)
            req_body = self.rfile.read(length) if length else None
            fwd_headers = {
                k: self.headers[k] for k in ("Content-Type", "Range", "If-Match", "If-None-Match") if k in self.headers
            }
            aws_req = AWSRequest(method=self.command, url=upstream_url, data=req_body or b"", headers=fwd_headers)
            S3SigV4Auth(Credentials(STORE_USER, STORE_PASSWORD), "s3", REGION).add_auth(aws_req)
            resp = requests.request(
                self.command,
                upstream_url,
                data=req_body,
                headers=dict(aws_req.headers.items()),
                timeout=30,
            )
            content = resp.content
            if self.command == "GET" and resp.status_code == 200 and raw_path in {v_prefix, f"{v_prefix}/"}:
                content = content.replace(f"<Key>{prefix_with_slash}".encode(), b"<Key>").replace(
                    f"<Prefix>{prefix_with_slash}".encode(), b"<Prefix>"
                )
            self.send_response(resp.status_code)
            for k, v in resp.headers.items():
                if k.lower() not in {"transfer-encoding", "connection", "content-length"}:
                    self.send_header(k, v)
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            if self.command != "HEAD" and content:
                self.wfile.write(content)

        do_GET = _handle  # noqa: N815
        do_PUT = _handle  # noqa: N815
        do_POST = _handle  # noqa: N815
        do_DELETE = _handle  # noqa: N815
        do_HEAD = _handle  # noqa: N815

    with serve_local_http(Handler) as endpoint:
        yield endpoint


@pytest.mark.parametrize("sail_mode", ["local", "local-cluster"])
def test_uc_vended_cache_isolation_multi_endpoint_and_cross_session(
    vended_storage: VendedStorage,
    vended_unity_url: str,
    sail_mode: SailMode,
):
    """Verify UC vended routes isolate global listing/stats/footer caches and DeltaTableCache
    across endpoints (same-session & cross-session) and prevent cross-session 403 cache leaks."""
    uid = uuid.uuid4().hex[:8]
    db = f"uc_ciso_{uid}"
    create_unity_schema(vended_unity_url, db)
    s3_admin = vended_storage.client("s3")

    virtual_bucket = f"uc-shared-{uid}"
    shared_loc = f"s3://{virtual_bucket}/shared_tbl"
    same_table_uuid = str(uuid.uuid4())

    # Upload two distinct Delta tables with IDENTICAL table UUID and identical Parquet filename
    # at separate backend prefixes under Silo bucket `unity`.
    files_a = build_delta_v0_files(
        catalog_managed=False,
        table_id=same_table_uuid,
        initial_rows={"id": [101], "val": ["from_a"]},
        data_schema=SCHEMA_ID_VAL,
    )
    files_b = build_delta_v0_files(
        catalog_managed=False,
        table_id=same_table_uuid,
        initial_rows={"id": [202], "val": ["from_b"]},
        data_schema=SCHEMA_ID_VAL,
    )
    upload_files(
        lambda k, b: s3_admin.put_object(Bucket="unity", Key=k, Body=b),
        f"uc_ciso_{uid}/ep_a/shared_tbl",
        files_a,
    )
    upload_files(
        lambda k, b: s3_admin.put_object(Bucket="unity", Key=k, Body=b),
        f"uc_ciso_{uid}/ep_b/shared_tbl",
        files_b,
    )

    for tname in ("t_ep_a", "t_ep_b"):
        tid, stg_loc = stage_unity_table(vended_unity_url, db, tname)
        finalize_unity_managed_delta_table(vended_unity_url, db, tname, tid, stg_loc)

    def _table_tx(path: str, data: dict[str, Any]) -> dict[str, Any]:
        if path.endswith((".t_ep_a", "/t_ep_a", ".t_ep_b", "/t_ep_b")):
            return rewrite_table_location(data, shared_loc)
        return data

    with (
        _namespaced_silo_proxy(vended_storage.endpoint, virtual_bucket, f"uc_ciso_{uid}/ep_a", "VENDED-KEY-A") as ep_a,
        _namespaced_silo_proxy(vended_storage.endpoint, virtual_bucket, f"uc_ciso_{uid}/ep_b", "VENDED-KEY-B") as ep_b,
    ):

        def _cred_tx(path: str, op: str, status: int, body: bytes) -> tuple[int, bytes]:
            if "/t_ep_a/" in path:
                payload = {
                    "storage-credentials": [
                        {
                            "prefix": shared_loc,
                            "operation": op or "READ",
                            "expiration-time-ms": future_ms(),
                            "config": {
                                "s3.access-key-id": "VENDED-KEY-A",
                                "s3.secret-access-key": "secret-a",
                                "s3.endpoint": ep_a,
                                "client.region": REGION,
                            },
                        }
                    ]
                }
                return 200, json.dumps(payload).encode("utf-8")
            if "/t_ep_b/" in path:
                payload = {
                    "storage-credentials": [
                        {
                            "prefix": shared_loc,
                            "operation": op or "READ",
                            "expiration-time-ms": future_ms(),
                            "config": {
                                "s3.access-key-id": "VENDED-KEY-B",
                                "s3.secret-access-key": "secret-b",
                                "s3.endpoint": ep_b,
                                "client.region": REGION,
                            },
                        }
                    ]
                }
                return 200, json.dumps(payload).encode("utf-8")
            return status, body

        with (
            unity_rbac_proxy(
                vended_unity_url,
                table_response_transform=_table_tx,
                credentials_response_transform=_cred_tx,
            ) as uc_proxy,
            unity_vended_server(
                uc_proxy.unity_url,
                mode=sail_mode,
                aws_endpoint=ep_a,
                ambient_credentials=("INVALID-AMBIENT-KEY", "invalid-secret"),
                extra_envs={
                    "SAIL_EXECUTION__FILE_LISTING_CACHE__TYPE": "global",
                    "SAIL_EXECUTION__FILE_LISTING_CACHE__TTL": "300",
                    "SAIL_PARQUET__FILE_STATISTICS_CACHE__TYPE": "global",
                    "SAIL_PARQUET__FILE_STATISTICS_CACHE__TTL": "300",
                    "SAIL_PARQUET__FILE_METADATA_CACHE__TYPE": "global",
                    "SAIL_PARQUET__FILE_METADATA_CACHE__TTL": "300",
                },
            ) as remote_ciso,
            spark_session_factory(remote_ciso) as sessions,
        ):
            # 1. Cross-session multi-endpoint isolation under both metadataAsDataRead=false & true.
            sess_a = sessions.create()
            sess_b = sessions.create()
            for mad in ("false", "true"):
                assert sess_a.read.option("metadataAsDataRead", mad).table(f"{db}.t_ep_a").collect() == [
                    Row(id=101, val="from_a")
                ]
                assert sess_b.read.option("metadataAsDataRead", mad).table(f"{db}.t_ep_b").collect() == [
                    Row(id=202, val="from_b")
                ]

            # 2. Same-session multi-endpoint isolation: switching route ep_a -> ep_b at identical URL.
            same_sess = sessions.create()
            assert same_sess.read.option("metadataAsDataRead", "true").table(f"{db}.t_ep_a").collect() == [
                Row(id=101, val="from_a")
            ]
            assert same_sess.read.option("metadataAsDataRead", "true").table(f"{db}.t_ep_b").collect() == [
                Row(id=202, val="from_b")
            ]

            # 3. Cross-session 403 leak isolation: unauthorized session with no vended route MUST fail
            # with 403 against ep_a and NEVER read cached entries from sess_a.
            unauth_sess = sessions.create()
            with pytest.raises(Exception, match=r"(?i)403|AccessDenied|Forbidden|Unauthorized"):
                unauth_sess.read.format("delta").load(shared_loc).collect()
            with pytest.raises(Exception, match=r"(?i)403|AccessDenied|Forbidden|Unauthorized"):
                unauth_sess.read.parquet(shared_loc).collect()
