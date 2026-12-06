# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S105, S608

"""Real-Docker Unity Catalog staging-credential lifecycle and error redaction tests.

Runs against real OSS Unity Catalog (`uc-0.7.0`), real Silo S3/STS, and `s3_passthrough_proxy`:
- `EXPLAIN CREATE TABLE ... AS SELECT` evicts staging credentials when dropped
- Failed post-v0 registration (`POST /tables` 500/403) does not retry `DeltaCommitExec` or
  `CatalogCommandExec` (both CTAS and non-CTAS `CREATE TABLE`) in `local-cluster`
  and evicts staging credentials
- Post-v0 `GET .../00000000000000000000.json` returning `403` still registers cleanly because
  `DeltaCreatedVersion` is built in memory from `FinalizedCommit` (<= 1 post-v0 GET)
- Short-lived staging credentials refresh via real `GET /delta/v1/staging-tables/{id}/credentials`
- `/credentials` error matrix (`401`/`403`/`500`/`504`/malformed `200`) redacts secret canaries.
"""

from __future__ import annotations

import json
import time
import uuid
from typing import TYPE_CHECKING, Any

import pytest

from pysail.testing._dev.containers.cloud_storage import s3_passthrough_proxy
from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.unity.vended._delta_seed import (
    SCHEMA_ID_VAL,
    build_delta_v0_files,
    create_unity_schema,
    finalize_unity_managed_delta_table,
    future_ms,
    parse_bucket_prefix,
    stage_unity_table,
    upload_files,
)
from pysail.tests._dev.spark.catalog.unity.vended.conftest import (
    STORE_PASSWORD,
    STORE_USER,
    unity_rbac_proxy,
    unity_vended_server,
)

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from pysail.testing._dev.containers.cloud_storage import S3PassthroughProxy
    from pysail.testing._dev.isolated_server import SailMode
    from pysail.tests._dev.spark.catalog.unity.vended.conftest import VendedStorage

pytestmark = pytest.mark.timeout(600)


def _assert_staging_evicted(session: SparkSession, vended_storage: VendedStorage, location: str) -> str:
    _, prefix = parse_bucket_prefix(location.rstrip("/"))
    probe = vended_storage.put(f"{prefix}/probe.json", b'{"probe": 1}\n')
    with pytest.raises(Exception, match=r"(?i)403|access denied|forbidden|missing|credential"):
        session.read.json(probe).collect()
    return prefix


def _inject_post_v0_get_403(s3_proxy: S3PassthroughProxy, message: str) -> None:
    # Return 403 on post-v0 GET .../00000000000000000000.json. Because DeltaCreatedVersion is
    # built in memory from FinalizedCommit (no v0 storage readback), registration succeeds cleanly
    # and at most one best-effort PostCommit snapshot load GET occurs.
    body = (
        f'<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>{message}</Message></Error>'
    ).encode()
    for _ in range(2):
        s3_proxy.add_respond_once(
            lambda method, _bucket, key: (
                method == "GET"
                and key.endswith("/_delta_log/00000000000000000000.json")
                and s3_proxy.count(method="PUT", key=key) >= 1
            ),
            403,
            body,
        )


@pytest.fixture(scope="module", autouse=True)
def spark_doctest() -> None:
    """Skip default `spark` / `sail_mode` autouse parametrization; tests parametrize `sail_mode` explicitly."""


@pytest.mark.parametrize("sail_mode", ["local", "local-cluster"])
def test_staging_credentials_eviction_refresh_and_error_redaction(
    vended_storage: VendedStorage,
    vended_unity_url: str,
    sail_mode: SailMode,
):
    """Verify EXPLAIN CTAS eviction, non-retryable post-v0 registration failures in local-cluster,
    clean registration despite post-v0 v0-log GET 403 (<= 1 post-v0 GET), short-TTL staging
    refresh via uc-0.7.0, and /credentials error secret redaction.
    """
    db = f"stg_{uuid.uuid4().hex[:8]}"
    create_unity_schema(vended_unity_url, db)
    s3_admin = vended_storage.client("s3")

    # Seed 5 genuine MANAGED Delta tables on real uc-0.7.0 + real Silo for the error redaction matrix.
    seed_files = build_delta_v0_files(
        catalog_managed=False, initial_rows={"id": [1], "val": ["ok"]}, data_schema=SCHEMA_ID_VAL
    )
    for idx in range(5):
        tid, stg_loc = stage_unity_table(vended_unity_url, db, f"t_err_{idx}")
        _, err_prefix = parse_bucket_prefix(stg_loc)
        upload_files(lambda k, b: s3_admin.put_object(Bucket="unity", Key=k, Body=b), err_prefix, seed_files)
        finalize_unity_managed_delta_table(vended_unity_url, db, f"t_err_{idx}", tid, stg_loc)

    captured_staging: list[dict[str, Any]] = []
    short_ttl_once = [False]
    short_ttl_applied = [False]

    def _staging_tx(_path: str, data: dict[str, Any]) -> dict[str, Any]:
        captured_staging.append({"table_id": data.get("table-id"), "location": data.get("location")})
        if short_ttl_once[0]:
            short_ttl_once[0] = False
            entries = data.get("storage-credentials")
            if isinstance(entries, list) and entries:
                for entry in entries:
                    entry["expiration-time-ms"] = future_ms(500)
                short_ttl_applied[0] = True
        return data

    with (
        s3_passthrough_proxy(vended_storage.endpoint) as s3_proxy,
        unity_rbac_proxy(vended_unity_url, staging_create_response_transform=_staging_tx) as proxy,
        unity_vended_server(proxy.unity_url, mode=sail_mode, aws_endpoint=s3_proxy.endpoint) as remote_stg,
        spark_session_factory(remote_stg) as sessions,
    ):
        session = sessions.create()

        # EXPLAIN CREATE TABLE ... AS SELECT evicts staging creds when physical plan is dropped.
        captured_staging.clear()
        session.sql(f"EXPLAIN CREATE TABLE {db}.ctas_explain USING delta AS SELECT 1 AS id").collect()
        assert captured_staging, "expected EXPLAIN CTAS to call POST /staging-tables"
        _assert_staging_evicted(session, vended_storage, str(captured_staging[-1]["location"]))

        # Failed registration (500 on POST /tables) surfaces the registration error without
        # retrying DeltaCommitExec (even in local-cluster) and evicts staging credentials.
        captured_staging.clear()
        s3_proxy.clear()
        proxy.fail_table_create_status = 500
        try:
            with pytest.raises(Exception, match=r"(?i)500|create table|injected|failed") as fail_exc:
                session.sql(f"CREATE TABLE {db}.ctas_fail_reg USING delta AS SELECT 1 AS id")
            assert "version 1 of a catalog-managed Delta table" not in str(fail_exc.value)
        finally:
            proxy.fail_table_create_status = None
        assert captured_staging, "expected failed CTAS to call POST /staging-tables"
        fail_prefix = _assert_staging_evicted(session, vended_storage, str(captured_staging[-1]["location"]))
        assert s3_proxy.count(method="PUT", key=f"{fail_prefix}/_delta_log/00000000000000000000.json") == 1, (
            f"expected DeltaCommitExec not to retry staged v0 commit in {sail_mode}: {s3_proxy.records()}"
        )

        # Post-v0 GET .../00000000000000000000.json returning 403 must NOT fail CTAS registration
        # because DeltaCreatedVersion is constructed in memory from FinalizedCommit: parquet_puts == 1,
        # v0 PUT == 1, and at most 1 post-v0 GET (best-effort PostCommit snapshot load).
        captured_staging.clear()
        s3_proxy.clear()
        s3_proxy.clear_hooks()
        _inject_post_v0_get_403(s3_proxy, "injected-post-v0-read-403")
        try:
            session.sql(f"CREATE TABLE {db}.ctas_v0_read_403 USING delta AS SELECT 1 AS id").collect()
        finally:
            s3_proxy.clear_hooks()
        assert len(captured_staging) == 1, (
            f"expected staging_tables == 1 for CTAS with post-v0 GET 403 in {sail_mode}: {captured_staging}"
        )
        _, read_prefix = parse_bucket_prefix(str(captured_staging[-1]["location"]).rstrip("/"))
        v0_key = f"{read_prefix}/_delta_log/00000000000000000000.json"
        parquet_puts = sum(
            1
            for method, _b, key, _status in s3_proxy.records()
            if method == "PUT" and key.startswith(f"{read_prefix}/") and key.endswith(".parquet")
        )
        assert parquet_puts == 1, f"expected parquet_puts == 1 in {sail_mode}: {s3_proxy.records()}"
        assert s3_proxy.count(method="PUT", key=v0_key) == 1, (
            f"expected v0 PUT == 1 in {sail_mode}: {s3_proxy.records()}"
        )
        assert s3_proxy.count(method="GET", key=v0_key) <= 1, (
            f"expected <= 1 post-v0 GET for CTAS in {sail_mode}: {s3_proxy.records()}"
        )
        assert session.sql(f"SELECT id FROM {db}.ctas_v0_read_403").collect() == [(1,)]

        # Non-CTAS staged CREATE TABLE: post-v0 POST /tables 500 and 403 must be non-retryable
        # in local-cluster (`staging_tables == 1`, `v0_puts == 1`, staging credentials evicted).
        for fail_status in (500, 403):
            captured_staging.clear()
            s3_proxy.clear()
            proxy.fail_table_create_status = fail_status
            try:
                with pytest.raises(
                    Exception,
                    match=rf"(?i){fail_status}|create table|injected|failed|forbidden|permission",
                ):
                    session.sql(f"CREATE TABLE {db}.ddl_fail_reg_{fail_status} (id INT) USING delta").collect()
            finally:
                proxy.fail_table_create_status = None
            assert len(captured_staging) == 1, (
                f"expected staging_tables == 1 for non-CTAS CREATE TABLE POST /tables {fail_status} "
                f"in {sail_mode}: {captured_staging}"
            )
            ddl_fail_prefix = _assert_staging_evicted(session, vended_storage, str(captured_staging[0]["location"]))
            assert s3_proxy.count(method="PUT", key=f"{ddl_fail_prefix}/_delta_log/00000000000000000000.json") == 1, (
                f"expected v0 PUT == 1 for non-CTAS POST /tables {fail_status} in {sail_mode}: {s3_proxy.records()}"
            )

        # Non-CTAS staged CREATE TABLE: post-v0 GET .../00000000000000000000.json 403 still
        # registers cleanly without storage readback (`staging_tables == 1`, `v0_puts == 1`, `v0_gets <= 1`).
        captured_staging.clear()
        s3_proxy.clear()
        s3_proxy.clear_hooks()
        _inject_post_v0_get_403(s3_proxy, "injected-ddl-post-v0-read-403")
        try:
            session.sql(f"CREATE TABLE {db}.ddl_v0_read_403 (id INT) USING delta").collect()
        finally:
            s3_proxy.clear_hooks()
        assert len(captured_staging) == 1, (
            f"expected staging_tables == 1 for non-CTAS post-v0 GET 403 in {sail_mode}: {captured_staging}"
        )
        _, ddl_read_prefix = parse_bucket_prefix(str(captured_staging[0]["location"]).rstrip("/"))
        ddl_v0_key = f"{ddl_read_prefix}/_delta_log/00000000000000000000.json"
        assert s3_proxy.count(method="PUT", key=ddl_v0_key) == 1, (
            f"expected v0 PUT == 1 for non-CTAS post-v0 GET 403 in {sail_mode}: {s3_proxy.records()}"
        )
        assert s3_proxy.count(method="GET", key=ddl_v0_key) <= 1, (
            f"expected <= 1 post-v0 GET for non-CTAS in {sail_mode}: {s3_proxy.records()}"
        )
        assert session.sql(f"SELECT id FROM {db}.ddl_v0_read_403").collect() == []

        # Short-lived staging creds (500ms TTL) + pausing .parquet PUT 1.1s triggers refresh via
        # real uc-0.7.0 GET /delta/v1/staging-tables/{id}/credentials -> fresh real Silo STS key.
        captured_staging.clear()
        proxy.clear_requests()
        short_ttl_once[0] = True
        issued_before = len(vended_storage.settled()[0])
        s3_proxy.add_before_forward(
            lambda method, _bucket, key: method == "PUT" and key.endswith(".parquet"),
            lambda _m, _b, _k, _body: time.sleep(1.1),
        )
        session.sql(f"CREATE TABLE {db}.ctas_refresh USING delta AS SELECT 9 AS id")
        assert short_ttl_applied[0], "expected short TTL rewrite on POST /staging-tables storage-credentials"
        assert session.sql(f"SELECT id FROM {db}.ctas_refresh").collect() == [(9,)]
        assert captured_staging
        stg_id = str(captured_staging[-1]["table_id"])
        stg_loc = str(captured_staging[-1]["location"]).rstrip("/")
        _, stg_prefix = parse_bucket_prefix(stg_loc)
        stg_refresh_hits = [
            (path, status)
            for path, _op, status in proxy.snapshot_credential_requests()
            if f"/staging-tables/{stg_id}/credentials" in path
        ]
        assert stg_refresh_hits, (
            f"expected GET /staging-tables/{stg_id}/credentials refresh call, got {proxy.snapshot_credential_requests()}"
        )
        assert any(status == 200 for _, status in stg_refresh_hits), stg_refresh_hits
        issued, _ = vended_storage.settled()
        distinct_keys = {
            key for key, _, resources in issued[issued_before:] if any(f"{stg_prefix}/" in r for r in resources)
        }
        assert len(distinct_keys) >= 2, f"expected >=2 distinct real Silo STS keys after refresh, got {distinct_keys}"

        # /credentials error matrix (401/403/500/504/malformed-200) redacts secret canaries.
        secret_canary = "VENDED-CRED-SECRET-CANARY-888"
        error_cases: list[tuple[int, dict[str, Any] | bytes]] = [
            (401, {"error": {"type": "UnauthorizedException", "message": "denied"}, "secret": secret_canary}),
            (403, {"error": {"type": "ForbiddenException", "message": "forbidden"}, "secret": secret_canary}),
            (500, f"internal error raw secret {secret_canary}".encode()),
            (504, f"gateway timeout {secret_canary}".encode()),
            (200, f'{{"storage-credentials": "broken-{secret_canary}"}}'.encode()),
        ]
        for idx, (status, body) in enumerate(error_cases):
            proxy.clear_requests()
            proxy.read_override = (status, body)
            try:
                with pytest.raises(
                    Exception,
                    match=r"(?i)http|403|401|404|500|504|200|invalid|access denied|credential|forbidden|missing",
                ) as exc_info:
                    session.sql(f"SELECT * FROM {db}.t_err_{idx}").collect()
            finally:
                proxy.read_override = None
            cred_hits = [s for _, op, s in proxy.snapshot_credential_requests() if op == "READ"]
            expected_min_hits = 4 if status in (500, 504) else 1
            assert len(cred_hits) >= expected_min_hits, (
                f"expected >= {expected_min_hits} /credentials override hits for status={status}, got {cred_hits}"
            )
            assert all(s == status for s in cred_hits), (status, cred_hits)
            assert secret_canary not in str(exc_info.value), (status, str(exc_info.value))


@pytest.mark.parametrize("sail_mode", ["local", "local-cluster"])
def test_staging_unusable_inline_credentials_fallback_and_malformed_fail_closed(
    vended_storage: VendedStorage,
    vended_unity_url: str,
    sail_mode: SailMode,
):
    """Inline POST /staging-tables credentials with a non-covering or traversal prefix fall back
    to ambient credentials, while malformed s3.endpoint or incomplete keys still fail closed."""
    db = f"stg_fb_{uuid.uuid4().hex[:8]}"
    create_unity_schema(vended_unity_url, db)

    mode_ref: list[str] = ["non_covering"]

    def _rewrite_entries(entries: list[dict[str, Any]]) -> None:
        mode = mode_ref[0]
        for entry in entries:
            if mode == "non_covering":
                entry["prefix"] = "s3://unity/unrelated_other_prefix/"
            elif mode == "traversal":
                entry["prefix"] = "s3://unity/root/../escaped/"
            elif mode == "malformed_endpoint":
                cfg = entry.setdefault("config", {})
                cfg["s3.endpoint"] = "ftp://invalid.example.com"
            elif mode == "incomplete_keys":
                cfg = entry.setdefault("config", {})
                cfg["s3.endpoint"] = vended_storage.endpoint
                cfg["s3.access-key-id"] = "ONLY_AK"
                cfg.pop("s3.secret-access-key", None)

    def _staging_tx(_path: str, data: dict[str, Any]) -> dict[str, Any]:
        entries = data.get("storage-credentials")
        if isinstance(entries, list) and entries:
            _rewrite_entries(entries)
        return data

    def _cred_tx(_path: str, _op: str, status: int, body: bytes) -> tuple[int, bytes]:
        if status == 200 and mode_ref[0] in {"non_covering", "traversal"}:
            data = json.loads(body.decode("utf-8"))
            entries = data.get("storage-credentials")
            if isinstance(entries, list) and entries:
                _rewrite_entries(entries)
            return 200, json.dumps(data).encode("utf-8")
        return status, body

    with (
        unity_rbac_proxy(
            vended_unity_url,
            staging_create_response_transform=_staging_tx,
            credentials_response_transform=_cred_tx,
        ) as proxy,
        unity_vended_server(
            proxy.unity_url,
            mode=sail_mode,
            aws_endpoint=vended_storage.endpoint,
            ambient_credentials=(STORE_USER, STORE_PASSWORD),
        ) as remote_fb,
        spark_session_factory(remote_fb) as sessions,
    ):
        session = sessions.create()

        # Non-covering and traversal prefixes on inline staging-tables credentials fall back cleanly.
        for mode, tbl_name, expected in (
            ("non_covering", "stg_noncover", 11),
            ("traversal", "stg_traversal", 22),
        ):
            mode_ref[0] = mode
            session.sql(f"CREATE TABLE {db}.{tbl_name} USING delta AS SELECT {expected} AS id").collect()
            assert session.sql(f"SELECT id FROM {db}.{tbl_name}").collect() == [(expected,)]

        # Malformed s3.endpoint and incomplete keys still fail closed even with valid ambient creds.
        for mode, tbl_name in (
            ("malformed_endpoint", "stg_bad_ep"),
            ("incomplete_keys", "stg_incomplete"),
        ):
            mode_ref[0] = mode
            with pytest.raises(Exception, match=r"(?i)s3\.endpoint|incomplete|not supported"):
                session.sql(f"CREATE TABLE {db}.{tbl_name} USING delta AS SELECT 1 AS id").collect()
