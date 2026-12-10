# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

"""Real-Docker S3 catalog-managed Delta performance invariants, TableCacheKey, and S3 412 tests.

Runs against real OSS Unity Catalog (`uc-0.7.0` and `uc-0.4.0`), real Silo S3/STS, and a thin
SigV4-preserving S3 passthrough proxy (`s3_passthrough_proxy`) for exact HTTP HEAD/GET counting
and deterministic concurrent S3 `If-None-Match: *` -> real HTTP `412 Precondition Failed` races.
"""

from __future__ import annotations

import json
import re
import threading
import time
import uuid
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

import boto3
import pytest
import requests
from botocore.exceptions import ClientError
from pyspark.sql import Row
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

from pysail.testing._dev.containers.cloud_storage import namespaced_s3_proxy, s3_passthrough_proxy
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
    UnityRbacProxy,
    VendedStorage,
    _wait_for,
    unity_rbac_proxy,
    unity_vended_server,
)

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path

    from pysail.testing._dev.containers.cloud_storage import S3PassthroughProxy
    from pysail.testing._dev.isolated_server import SailMode

pytestmark = pytest.mark.timeout(600)

_LEGACY_UNITY_IMAGE = "unitycatalog/unitycatalog:v0.4.0"
_HOST = "host.docker.internal"
_SHORT_TTL_MS = 1_500
# With Sail's ratio-clamped proactive refresh (min_age = min(30s, ttl/4),
# margin = min(300s, ttl/2)), a 60s TTL triggers driver proactive refresh at 30s
# while cache_valid_until (55s) and TTL expiry (60s) are still ~25-30s away.
_BG_REFRESH_TTL_MS = 60_000
_REFRESH_INTERVAL_SECS = 31.0
_S3_DENIED_RE = r"(?i)403|AccessDenied|Access Denied|Forbidden|PermissionDenied"
_EXPIRED_CRED_RE = r"(?i)403|forbidden|revoked|credential|expired|access denied|denied|missing|did not issue"
_GLOBAL_CACHE_ENVS: dict[str, str] = {
    "SAIL_EXECUTION__FILE_LISTING_CACHE__TYPE": "global",
    "SAIL_EXECUTION__FILE_LISTING_CACHE__TTL": "300",
    "SAIL_PARQUET__FILE_STATISTICS_CACHE__TYPE": "global",
    "SAIL_PARQUET__FILE_STATISTICS_CACHE__TTL": "300",
    "SAIL_PARQUET__FILE_METADATA_CACHE__TYPE": "global",
    "SAIL_PARQUET__FILE_METADATA_CACHE__TTL": "300",
}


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


def _table_location_and_prefix(unity_url: str, schema: str, table: str) -> tuple[str, str]:
    resp = requests.get(f"{unity_url}/tables/{DEFAULT_CATALOG}.{schema}.{table}", timeout=30)
    resp.raise_for_status()
    location = resp.json()["storage_location"].rstrip("/")
    _, prefix = parse_bucket_prefix(location)
    return location, prefix


def _table_prefix(unity_url: str, schema: str, table: str) -> str:
    return _table_location_and_prefix(unity_url, schema, table)[1]


def _assume_table_sts(
    vended_storage: VendedStorage,
    prefix: str,
    *,
    log_only: bool = False,
    session_name: str = "sail-uc-cache-test",
) -> dict[str, Any]:
    """Issue real Silo STS credentials scoped to ``prefix`` (full table access or ``_delta_log/*`` only)."""
    norm = prefix.strip("/")
    if log_only:
        object_actions = ["s3:GetObject"]
        object_resources = [f"arn:aws:s3:::unity/{norm}/_delta_log/*"]
    else:
        object_actions = [
            "s3:GetObject",
            "s3:PutObject",
            "s3:DeleteObject",
            "s3:AbortMultipartUpload",
            "s3:ListMultipartUploadParts",
        ]
        object_resources = [f"arn:aws:s3:::unity/{norm}", f"arn:aws:s3:::unity/{norm}/*"]
    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": ["s3:GetBucketLocation"], "Resource": "arn:aws:s3:::unity"},
            {
                "Effect": "Allow",
                "Action": ["s3:ListBucket"],
                "Resource": "arn:aws:s3:::unity",
                "Condition": {"StringLike": {"s3:prefix": [norm, f"{norm}/*"]}},
            },
            {"Effect": "Allow", "Action": object_actions, "Resource": object_resources},
        ],
    }
    creds = vended_storage.client("sts").assume_role(
        RoleArn="arn:aws:iam::000000000000:role/sail-vended-cache-test",
        RoleSessionName=session_name,
        Policy=json.dumps(policy),
        DurationSeconds=900,
    )["Credentials"]
    return {
        "access_key_id": creds["AccessKeyId"],
        "secret_access_key": creds["SecretAccessKey"],
        "session_token": creds["SessionToken"],
        "expiration_ms": int(creds["Expiration"].timestamp() * 1000),
    }


def _uc_sts_payload(location: str, sts: dict[str, Any], *, op: str, expires_at_ms: int) -> bytes:
    return json.dumps(
        {
            "storage-credentials": [
                {
                    "prefix": location,
                    "operation": op or "READ",
                    "expiration-time-ms": expires_at_ms,
                    "config": {
                        "s3.access-key-id": sts["access_key_id"],
                        "s3.secret-access-key": sts["secret_access_key"],
                        "s3.session-token": sts["session_token"],
                    },
                }
            ]
        }
    ).encode("utf-8")


def _wait_past_ms(deadline_ms: int) -> None:
    remaining = (deadline_ms + 300 - int(time.time() * 1000)) / 1000.0
    if remaining > 0:
        time.sleep(remaining)


def _parquet_gets(s3_proxy: S3PassthroughProxy, prefix: str, *, status: int | None = None) -> int:
    return sum(
        1
        for method, _bucket, key, resp_status in s3_proxy.records()
        if method == "GET"
        and key.startswith(f"{prefix}/")
        and key.endswith(".parquet")
        and "/_delta_log/" not in key
        and (status is None or resp_status == status)
    )


def _cred_call_count(uc_proxy: UnityRbacProxy, table: str, *, status: int | None = None) -> int:
    return sum(
        1
        for path, _op, resp_status in uc_proxy.snapshot_credential_requests()
        if f"/{table}/" in path and (status is None or resp_status == status)
    )


def _audit_mark(vended_storage: VendedStorage) -> int:
    _, sent = vended_storage.settled()
    return len(sent)


def _read_mad_miss(session: Any, table: str) -> list[Row]:
    return session.read.option("metadataAsDataRead", "true").table(table).filter("id = 999").collect()


def _verify_log_only_sts_policy(
    vended_storage: VendedStorage,
    s3_admin: Any,
    prefix: str,
    log_only_sts: dict[str, Any],
) -> None:
    """Confirm directly on real Silo (bypassing s3_proxy) that ``log_only`` allows ``_delta_log/*``
    and denies data ``.parquet`` objects with a genuine HTTP 403."""
    objects = s3_admin.list_objects_v2(Bucket="unity", Prefix=f"{prefix}/").get("Contents", [])
    parquet_key = next(
        obj["Key"] for obj in objects if obj["Key"].endswith(".parquet") and "/_delta_log/" not in obj["Key"]
    )
    client = boto3.client(
        "s3",
        endpoint_url=vended_storage.endpoint,
        aws_access_key_id=log_only_sts["access_key_id"],
        aws_secret_access_key=log_only_sts["secret_access_key"],
        aws_session_token=log_only_sts["session_token"],
        region_name=REGION,
    )
    client.head_object(Bucket="unity", Key=f"{prefix}/_delta_log/00000000000000000000.json")
    with pytest.raises(ClientError) as denied:
        client.get_object(Bucket="unity", Key=parquet_key)
    assert denied.value.response["ResponseMetadata"]["HTTPStatusCode"] == 403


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

        # Published non-CM table under `metadataAsDataRead=true` hits both DeltaSnapshotCache and
        # DeltaTableCache with 0 extra HEADs (only the single log-scan HEAD/GET on 000...000.json,
        # never a second HEAD inside DeltaTableCache::get).
        ncm_v0_key = f"{ncm_prefix}/_delta_log/00000000000000000000.json"
        s3_proxy.clear()
        assert cache_session.read.option("metadataAsDataRead", "true").table(f"{db}.ncm_once").collect() == [
            Row(id=10, val="once")
        ]
        cold_v0_heads = s3_proxy.count(method="HEAD", key=ncm_v0_key)
        cold_v0_gets = s3_proxy.count(method="GET", key=ncm_v0_key)
        assert cold_v0_heads == 1, f"expected 1 log-scan HEAD (0 from DeltaTableCache), got {cold_v0_heads}"
        assert cold_v0_gets >= 3, f"expected >=3 GETs on cold cache, got {cold_v0_gets}"

        s3_proxy.clear()
        assert cache_session.read.option("metadataAsDataRead", "true").table(f"{db}.ncm_once").collect() == [
            Row(id=10, val="once")
        ]
        warm_v0_heads = s3_proxy.count(method="HEAD", key=ncm_v0_key)
        warm_v0_gets = s3_proxy.count(method="GET", key=ncm_v0_key)
        assert warm_v0_heads == 1, f"expected 1 log-scan HEAD (0 from DeltaTableCache hit), got {warm_v0_heads}"
        assert warm_v0_gets == cold_v0_gets - 2, (
            f"expected DeltaSnapshotCache + DeltaTableCache hit ({cold_v0_gets - 2} GETs), got {warm_v0_gets}"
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
        namespaced_s3_proxy(
            vended_storage.endpoint,
            "unity",
            virtual_bucket,
            f"uc_ciso_{uid}/ep_a",
            "VENDED-KEY-A",
            upstream_access_key=STORE_USER,
            upstream_secret_key=STORE_PASSWORD,
            region=REGION,
        ) as ep_a,
        namespaced_s3_proxy(
            vended_storage.endpoint,
            "unity",
            virtual_bucket,
            f"uc_ciso_{uid}/ep_b",
            "VENDED-KEY-B",
            upstream_access_key=STORE_USER,
            upstream_secret_key=STORE_PASSWORD,
            region=REGION,
        ) as ep_b,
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
                extra_envs=_GLOBAL_CACHE_ENVS,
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


@pytest.mark.parametrize("sail_mode", ["local", "local-cluster"])
def test_uc_vended_cache_ttl_expiry_revocation_and_bg_refresh(
    vended_storage: VendedStorage,
    vended_unity_url: str,
    sail_mode: SailMode,
) -> None:
    """Verify UC vended Delta cache invalidation across TTL expiry, revocation, and proactive refresh:
    - Positive hit-rate preservation: repeated queries under an unchanged unexpired vended key hit
      FileMetadataCache (0 extra Parquet GetObject footer reads) and DeltaTableCache.
    - TTL-expiry in-place refresh (`rw_short` -> real Silo `log_only`): `WHERE id = 999` fails with
      real Silo S3 403 instead of serving `[]` from stale FileMetadataCache in both local & local-cluster.
    - Expired-credential DeltaTableCache + FileMetadataCache bypass (`rw_short` -> `/credentials` 403):
      re-querying COUNT(*), SELECT *, and `metadataAsDataRead=true` fails closed past expiry.
    - Driver proactive/background refresh propagation to cluster workers (`local-cluster`): rotating
      credentials inside REFRESH_MARGIN propagates to workers well before TTL expiry, invalidating
      worker caches for both key rotation (`rw_bg_1` -> `rw_bg_2`) and revocation (`rw_bg_1` -> `log_only`).
    """
    uid = uuid.uuid4().hex[:8]
    db = f"uc_cttl_{uid}"
    create_unity_schema(vended_unity_url, db)
    s3_admin = vended_storage.client("s3")

    state_lock = threading.Lock()
    cred_modes: dict[str, tuple[Any, ...]] = {}
    table_locs: dict[str, str] = {}
    table_prefixes: dict[str, str] = {}
    last_exp_ms: dict[str, int] = {}
    last_issued_mono: dict[str, float] = {}

    def _cred_tx(path: str, op: str, status: int, body: bytes) -> tuple[int, bytes]:
        with state_lock:
            matched = next(((name, mode) for name, mode in cred_modes.items() if f"/{name}/" in path), None)
            loc = table_locs.get(matched[0]) if matched is not None else None
        if matched is None:
            return status, body
        tname, mode = matched
        kind = mode[0]
        if kind == "status":
            return int(mode[1]), json.dumps(mode[2]).encode("utf-8")
        assert loc is not None
        sts = mode[1]
        exp_ms = int(time.time() * 1000) + int(mode[2]) if kind == "sts_ttl" else future_ms()
        with state_lock:
            last_exp_ms[tname] = exp_ms
            last_issued_mono[tname] = time.monotonic()
        return 200, _uc_sts_payload(loc, sts, op=op, expires_at_ms=exp_ms)

    table_names = ["t_hit", "t_ttl", "t_exp"]
    if sail_mode == "local-cluster":
        table_names.extend(["t_bg_rot", "t_bg_revoke"])

    with (
        s3_passthrough_proxy(vended_storage.endpoint) as s3_proxy,
        unity_rbac_proxy(vended_unity_url, credentials_response_transform=_cred_tx) as uc_proxy,
        unity_vended_server(
            uc_proxy.unity_url,
            mode=sail_mode,
            aws_endpoint=s3_proxy.endpoint,
            extra_envs={
                **_GLOBAL_CACHE_ENVS,
                "SAIL_CLUSTER__WORKER_INITIAL_COUNT": "1",
                "SAIL_CLUSTER__WORKER_MAX_COUNT": "1",
                "SAIL_EXECUTION__DEFAULT_PARALLELISM": "2",
            },
        ) as remote_cttl,
        spark_session_factory(remote_cttl) as sessions,
    ):
        setup_sess = sessions.create()
        for tname in table_names:
            setup_sess.sql(
                f"CREATE TABLE {db}.{tname} (id INT, val STRING) USING DELTA "
                "TBLPROPERTIES ('delta.dataSkippingNumIndexedCols' = '0')"
            ).collect()
            setup_sess.sql(f"INSERT INTO {db}.{tname} VALUES (10, 'a'), (20, 'b')").collect()
            loc, prefix = _table_location_and_prefix(vended_unity_url, db, tname)
            with state_lock:
                table_locs[tname] = loc
                table_prefixes[tname] = prefix

        hit_prefix = table_prefixes["t_hit"]
        ttl_prefix = table_prefixes["t_ttl"]
        exp_prefix = table_prefixes["t_exp"]

        rw_long_hit = _assume_table_sts(vended_storage, hit_prefix, session_name=f"hit-{uid}")
        rw_short_ttl = _assume_table_sts(vended_storage, ttl_prefix, session_name=f"ttl-rw-{uid}")
        log_only_ttl = _assume_table_sts(vended_storage, ttl_prefix, log_only=True, session_name=f"ttl-log-{uid}")
        rw_short_exp = _assume_table_sts(vended_storage, exp_prefix, session_name=f"exp-rw-{uid}")
        _verify_log_only_sts_policy(vended_storage, s3_admin, ttl_prefix, log_only_ttl)

        # Start the REFRESH_INTERVAL (30s) clock for cluster background-refresh tables first so it
        # overlaps with the other scenarios. Keep `cred_modes` on key #1 until after the staggered
        # worker warm-up succeeds so a slow host can never trigger key #2 during warm-up.
        bg_sess = None
        bg_driver_warmed_at = 0.0
        rw_bg_rot_2: dict[str, Any] | None = None
        log_only_bg_rev: dict[str, Any] | None = None
        if sail_mode == "local-cluster":
            bg_rot_prefix = table_prefixes["t_bg_rot"]
            bg_rev_prefix = table_prefixes["t_bg_revoke"]
            rw_bg_rot_1 = _assume_table_sts(vended_storage, bg_rot_prefix, session_name=f"bg-rot1-{uid}")
            rw_bg_rot_2 = _assume_table_sts(vended_storage, bg_rot_prefix, session_name=f"bg-rot2-{uid}")
            rw_bg_rev_1 = _assume_table_sts(vended_storage, bg_rev_prefix, session_name=f"bg-rev1-{uid}")
            log_only_bg_rev = _assume_table_sts(
                vended_storage, bg_rev_prefix, log_only=True, session_name=f"bg-revlog-{uid}"
            )
            assert rw_bg_rot_1["access_key_id"] != rw_bg_rot_2["access_key_id"]
            assert rw_bg_rev_1["access_key_id"] != log_only_bg_rev["access_key_id"]

            with state_lock:
                cred_modes["t_bg_rot"] = ("sts_ttl", rw_bg_rot_1, _BG_REFRESH_TTL_MS)
                cred_modes["t_bg_revoke"] = ("sts_ttl", rw_bg_rev_1, _BG_REFRESH_TTL_MS)
            bg_sess = sessions.create()
            rot_creds_init = _cred_call_count(uc_proxy, "t_bg_rot")
            rev_creds_init = _cred_call_count(uc_proxy, "t_bg_revoke")
            assert bg_sess.sql(f"EXPLAIN SELECT * FROM {db}.t_bg_rot WHERE id = 999").collect()
            assert bg_sess.sql(f"EXPLAIN SELECT * FROM {db}.t_bg_revoke WHERE id = 999").collect()
            assert _cred_call_count(uc_proxy, "t_bg_rot") == rot_creds_init + 1, uc_proxy.snapshot_credential_requests()
            assert _cred_call_count(uc_proxy, "t_bg_revoke") == rev_creds_init + 1, (
                uc_proxy.snapshot_credential_requests()
            )
            with state_lock:
                bg_driver_warmed_at = max(last_issued_mono["t_bg_rot"], last_issued_mono["t_bg_revoke"])

        # 4. Positive hit-rate preservation: repeated queries under an unchanged unexpired vended
        #    credential hit FileMetadataCache (0 extra Parquet footer GETs) and DeltaTableCache.
        with state_lock:
            cred_modes["t_hit"] = ("sts_long", rw_long_hit)
        hit_sess = sessions.create()
        s3_proxy.clear()
        assert hit_sess.sql(f"SELECT * FROM {db}.t_hit WHERE id = 999").collect() == []
        assert _parquet_gets(s3_proxy, hit_prefix) >= 1, s3_proxy.records()

        hit_creds_before = _cred_call_count(uc_proxy, "t_hit")
        s3_proxy.clear()
        assert hit_sess.sql(f"SELECT * FROM {db}.t_hit WHERE id = 999").collect() == []
        assert _parquet_gets(s3_proxy, hit_prefix) == 0, s3_proxy.records()
        assert _cred_call_count(uc_proxy, "t_hit") == hit_creds_before, uc_proxy.snapshot_credential_requests()

        # On a SQL-created v1 catalog-managed table, `DeltaTableCache::get` uses the `.crc`
        # checksum fast path (`000...000.crc` + v1 staged commit, never `000...000.json`), so a
        # warm `DeltaSnapshotCache` + `DeltaTableCache` hit drops `000...000.crc` GETs from 1 -> 0
        # and v1 staged-commit GETs by 2. In `local-cluster`, the eager `WHERE id = 999` scan warmed
        # the worker's `FileMetadataCache` footer-only (`PageIndexPolicy::Skip`) before pruning the
        # row group, so the first `DeltaScanByAddsExec` (`load_parquet_scan_metadata`,
        # `PageIndexPolicy::Optional`) performs at most 1 range GET to upgrade that worker cache
        # entry with the page index, after which subsequent `metadataAsDataRead=true` reads perform
        # 0 Parquet GETs.
        hit_crc_key = f"{hit_prefix}/_delta_log/00000000000000000000.crc"
        hit_staged_prefix = f"{hit_prefix}/_delta_log/_staged_commits/"
        s3_proxy.clear()
        assert _read_mad_miss(hit_sess, f"{db}.t_hit") == []
        cold_hit_crc_gets = s3_proxy.count(method="GET", key=hit_crc_key)
        cold_hit_v1_gets = s3_proxy.count(method="GET", key_prefix=hit_staged_prefix)
        assert cold_hit_crc_gets == 1, s3_proxy.records()
        assert cold_hit_v1_gets >= 3, s3_proxy.records()
        if sail_mode == "local":
            assert _parquet_gets(s3_proxy, hit_prefix) == 0, s3_proxy.records()
        else:
            assert _parquet_gets(s3_proxy, hit_prefix) <= 1, s3_proxy.records()

        s3_proxy.clear()
        assert _read_mad_miss(hit_sess, f"{db}.t_hit") == []
        warm_hit_crc_gets = s3_proxy.count(method="GET", key=hit_crc_key)
        warm_hit_v1_gets = s3_proxy.count(method="GET", key_prefix=hit_staged_prefix)
        assert warm_hit_crc_gets == 0, s3_proxy.records()
        assert warm_hit_v1_gets == cold_hit_v1_gets - 2, (
            f"expected DeltaSnapshotCache + DeltaTableCache hit ({cold_hit_v1_gets - 2} staged v1 GETs), "
            f"got {warm_hit_v1_gets}"
        )
        assert _parquet_gets(s3_proxy, hit_prefix) == 0, s3_proxy.records()
        assert _cred_call_count(uc_proxy, "t_hit") == hit_creds_before, uc_proxy.snapshot_credential_requests()

        # In `local-cluster`, stagger worker warm-up by >=14s after driver warm-up so the worker's
        # own ratio-clamped refresh window (14s + (60s - 14s) / 2 = 37s) has not elapsed when the
        # driver triggers proactive refresh at 30s, then switch `/credentials` to key #2.
        if sail_mode == "local-cluster":
            assert bg_sess is not None
            assert rw_bg_rot_2 is not None
            assert log_only_bg_rev is not None
            bg_rot_prefix = table_prefixes["t_bg_rot"]
            bg_rev_prefix = table_prefixes["t_bg_revoke"]
            stagger = 14.0 - (time.monotonic() - bg_driver_warmed_at)
            if stagger > 0:
                time.sleep(stagger)
            s3_proxy.clear()
            assert _read_mad_miss(bg_sess, f"{db}.t_bg_rot") == []
            assert _read_mad_miss(bg_sess, f"{db}.t_bg_revoke") == []
            assert _parquet_gets(s3_proxy, bg_rot_prefix) >= 1, s3_proxy.records()
            assert _parquet_gets(s3_proxy, bg_rev_prefix) >= 1, s3_proxy.records()

            # Confirm worker FileMetadataCache is warm (0 Parquet GETs) before rotating `/credentials`.
            s3_proxy.clear()
            assert _read_mad_miss(bg_sess, f"{db}.t_bg_rot") == []
            assert _read_mad_miss(bg_sess, f"{db}.t_bg_revoke") == []
            assert _parquet_gets(s3_proxy, bg_rot_prefix) == 0, s3_proxy.records()
            assert _parquet_gets(s3_proxy, bg_rev_prefix) == 0, s3_proxy.records()

            with state_lock:
                bg_driver_warmed_at = max(last_issued_mono["t_bg_rot"], last_issued_mono["t_bg_revoke"])
                cred_modes["t_bg_rot"] = ("sts_long", rw_bg_rot_2)
                cred_modes["t_bg_revoke"] = ("sts_long", log_only_bg_rev)

        # 1. UC Managed Delta TTL-expiry in-place refresh (`rw_short` -> `log_only`):
        #    Warm `WHERE id = 999` (`[]`) under short-TTL full-access STS, switch `/credentials`
        #    to `log_only`, wait past expiry, and re-query -> MUST fail with real Silo S3 403.
        with state_lock:
            cred_modes["t_ttl"] = ("sts_ttl", rw_short_ttl, _SHORT_TTL_MS)
        ttl_sess = sessions.create()
        s3_proxy.clear()
        assert ttl_sess.sql(f"SELECT * FROM {db}.t_ttl WHERE id = 999").collect() == []
        assert _parquet_gets(s3_proxy, ttl_prefix) >= 1, s3_proxy.records()
        assert _read_mad_miss(ttl_sess, f"{db}.t_ttl") == []
        with state_lock:
            ttl_exp_ms = last_exp_ms["t_ttl"]
            cred_modes["t_ttl"] = ("sts_long", log_only_ttl)
        ttl_creds_before = _cred_call_count(uc_proxy, "t_ttl")
        ttl_audit_mark = _audit_mark(vended_storage)
        _wait_past_ms(ttl_exp_ms)

        s3_proxy.clear()
        with pytest.raises(Exception, match=_S3_DENIED_RE):
            ttl_sess.sql(f"SELECT * FROM {db}.t_ttl WHERE id = 999").collect()
        assert _cred_call_count(uc_proxy, "t_ttl") > ttl_creds_before, uc_proxy.snapshot_credential_requests()
        assert _parquet_gets(s3_proxy, ttl_prefix, status=403) >= 1, s3_proxy.records()

        # Also exercise `metadataAsDataRead=true`: driver planning only touches `_delta_log/*`
        # (allowed by `log_only`), so worker DeltaTableCache + FileMetadataCache must invalidate
        # and fail with real Silo S3 403 on `.parquet`.
        s3_proxy.clear()
        with pytest.raises(Exception, match=_S3_DENIED_RE):
            _read_mad_miss(ttl_sess, f"{db}.t_ttl")
        assert _parquet_gets(s3_proxy, ttl_prefix, status=403) >= 1, s3_proxy.records()

        _, ttl_sent = vended_storage.settled()
        ttl_keys_after = {key for _op, obj, _st, key in ttl_sent[ttl_audit_mark:] if obj.startswith(f"{ttl_prefix}/")}
        assert log_only_ttl["access_key_id"] in ttl_keys_after, (ttl_keys_after, ttl_sent[ttl_audit_mark:])

        # 2. UC Managed Delta expired-credential DeltaTableCache + FileMetadataCache bypass
        #    (`rw_short` -> `/credentials` 403): re-queries MUST fail closed past expiry.
        with state_lock:
            cred_modes["t_exp"] = ("sts_ttl", rw_short_exp, _SHORT_TTL_MS)
        exp_sess = sessions.create()
        assert exp_sess.sql(f"SELECT id, val FROM {db}.t_exp ORDER BY id").collect() == [
            Row(id=10, val="a"),
            Row(id=20, val="b"),
        ]
        assert exp_sess.sql(f"SELECT COUNT(*) AS cnt FROM {db}.t_exp").collect() == [Row(cnt=2)]
        assert exp_sess.read.option("metadataAsDataRead", "true").table(f"{db}.t_exp").orderBy("id").collect() == [
            Row(id=10, val="a"),
            Row(id=20, val="b"),
        ]
        assert _read_mad_miss(exp_sess, f"{db}.t_exp") == []
        with state_lock:
            exp_deadline_ms = last_exp_ms["t_exp"]
            cred_modes["t_exp"] = (
                "status",
                403,
                {"error": {"message": "vended credentials revoked", "type": "ForbiddenException", "code": 403}},
            )
        exp_403_before = _cred_call_count(uc_proxy, "t_exp", status=403)
        _wait_past_ms(exp_deadline_ms)

        with pytest.raises(Exception, match=_EXPIRED_CRED_RE):
            exp_sess.sql(f"SELECT COUNT(*) FROM {db}.t_exp").collect()
        with pytest.raises(Exception, match=_EXPIRED_CRED_RE):
            exp_sess.read.option("metadataAsDataRead", "true").table(f"{db}.t_exp").collect()
        with pytest.raises(Exception, match=_EXPIRED_CRED_RE):
            _read_mad_miss(exp_sess, f"{db}.t_exp")
        with pytest.raises(Exception, match=_EXPIRED_CRED_RE):
            exp_sess.sql(f"SELECT * FROM {db}.t_exp").collect()
        assert _cred_call_count(uc_proxy, "t_exp", status=403) > exp_403_before, uc_proxy.snapshot_credential_requests()

        # 3. Driver proactive/background refresh propagation to cluster workers (`local-cluster`):
        #    Wait past the driver's 30s proactive-refresh threshold (60s TTL / 2) while ~25-29s remain
        #    before cache_valid_until (55s) and TTL expiry (60s), then verify both rotation
        #    (`rw_bg_1` -> `rw_bg_2`) and revocation (`rw_bg_1` -> `log_only`) propagate to the worker
        #    and invalidate worker caches.
        if sail_mode == "local-cluster":
            assert bg_sess is not None
            assert rw_bg_rot_2 is not None
            assert log_only_bg_rev is not None
            bg_rot_prefix = table_prefixes["t_bg_rot"]
            bg_rev_prefix = table_prefixes["t_bg_revoke"]

            remaining_refresh = _REFRESH_INTERVAL_SECS - (time.monotonic() - bg_driver_warmed_at)
            if remaining_refresh > 0:
                time.sleep(remaining_refresh)

            # 3a. Key rotation (`rw_bg_rot_1` -> `rw_bg_rot_2`): driver background refresh propagates
            #     to worker, invalidating worker FileMetadataCache and reading footer with `rw_bg_rot_2`.
            rot_creds_before = _cred_call_count(uc_proxy, "t_bg_rot")
            rot_audit_mark = _audit_mark(vended_storage)
            s3_proxy.clear()
            rot_deadline = time.monotonic() + 15.0
            while True:
                assert _read_mad_miss(bg_sess, f"{db}.t_bg_rot") == []
                if _parquet_gets(s3_proxy, bg_rot_prefix) >= 1:
                    break
                if time.monotonic() >= rot_deadline:
                    pytest.fail(
                        "driver proactive background refresh did not propagate to cluster worker and "
                        f"invalidate FileMetadataCache for t_bg_rot "
                        f"(cred_calls={uc_proxy.snapshot_credential_requests()}, s3_records={s3_proxy.records()})"
                    )
                time.sleep(0.25)

            assert time.monotonic() - bg_driver_warmed_at < 50.0
            assert _cred_call_count(uc_proxy, "t_bg_rot") > rot_creds_before, uc_proxy.snapshot_credential_requests()
            _, rot_sent = vended_storage.settled()
            rot_pq_keys = {
                key
                for op, obj, _st, key in rot_sent[rot_audit_mark:]
                if op == "GetObject"
                and obj.startswith(f"{bg_rot_prefix}/")
                and obj.endswith(".parquet")
                and "/_delta_log/" not in obj
            }
            assert rot_pq_keys == {rw_bg_rot_2["access_key_id"]}, (rot_pq_keys, rot_sent[rot_audit_mark:])

            # Repeated query under the rotated unexpired `rw_bg_rot_2` hits worker FileMetadataCache again.
            s3_proxy.clear()
            assert _read_mad_miss(bg_sess, f"{db}.t_bg_rot") == []
            assert _parquet_gets(s3_proxy, bg_rot_prefix) == 0, s3_proxy.records()

            # 3b. Revocation (`rw_bg_rev_1` -> `log_only_bg_rev`): driver background refresh propagates
            #     `log_only` to worker, invalidating worker caches so worker fails with real Silo S3 403.
            rev_creds_before = _cred_call_count(uc_proxy, "t_bg_revoke")
            rev_audit_mark = _audit_mark(vended_storage)
            s3_proxy.clear()
            rev_deadline = time.monotonic() + 15.0
            revoked_error: Exception | None = None
            while True:
                try:
                    rows = _read_mad_miss(bg_sess, f"{db}.t_bg_revoke")
                except Exception as exc:  # noqa: BLE001
                    revoked_error = exc
                    break
                assert rows == []
                if time.monotonic() >= rev_deadline:
                    pytest.fail(
                        "driver proactive background refresh revocation did not propagate to cluster worker "
                        f"for t_bg_revoke (cred_calls={uc_proxy.snapshot_credential_requests()}, "
                        f"s3_records={s3_proxy.records()})"
                    )
                time.sleep(0.25)

            assert revoked_error is not None
            assert re.search(_S3_DENIED_RE, str(revoked_error)), revoked_error
            assert time.monotonic() - bg_driver_warmed_at < 50.0
            assert _cred_call_count(uc_proxy, "t_bg_revoke") > rev_creds_before, uc_proxy.snapshot_credential_requests()
            assert _parquet_gets(s3_proxy, bg_rev_prefix, status=403) >= 1, s3_proxy.records()
            _, rev_sent = vended_storage.settled()
            rev_keys = {key for _op, obj, _st, key in rev_sent[rev_audit_mark:] if obj.startswith(f"{bg_rev_prefix}/")}
            assert log_only_bg_rev["access_key_id"] in rev_keys, (rev_keys, rev_sent[rev_audit_mark:])
