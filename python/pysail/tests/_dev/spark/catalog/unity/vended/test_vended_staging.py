# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S105, S608

"""Real-Docker Unity Catalog staging-credential lifecycle and error redaction tests.

Runs against real OSS Unity Catalog (`uc-0.7.0`), real Silo S3/STS, and `s3_passthrough_proxy`:
- `EXPLAIN CREATE TABLE ... AS SELECT` evicts staging credentials when dropped
- Failed post-v0 registration (`POST /tables` 500/403) and failed post-v0 commit read
  (`GET .../00000000000000000000.json` 403) do not retry `DeltaCommitExec` or
  `CatalogCommandExec` (both CTAS and non-CTAS `CREATE TABLE`) in `local-cluster`
  and evict staging credentials
- Short-lived staging credentials refresh via real `GET /delta/v1/staging-tables/{id}/credentials`
- `/credentials` error matrix (`401`/`403`/`500`/`504`/malformed `200`) redacts secret canaries.
"""

from __future__ import annotations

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
    unity_rbac_proxy,
    unity_vended_server,
)

if TYPE_CHECKING:
    from pysail.testing._dev.isolated_server import SailMode
    from pysail.tests._dev.spark.catalog.unity.vended.conftest import VendedStorage

pytestmark = pytest.mark.timeout(600)


@pytest.fixture(scope="module", autouse=True)
def spark_doctest() -> None:
    """Skip default `spark` / `sail_mode` autouse parametrization; tests parametrize `sail_mode` explicitly."""


@pytest.mark.parametrize("sail_mode", ["local", "local-cluster"])
def test_staging_credentials_eviction_refresh_and_error_redaction(
    vended_storage: VendedStorage,
    vended_unity_url: str,
    sail_mode: SailMode,
):
    """Verify EXPLAIN CTAS eviction, non-retryable post-v0 registration and v0 read failures in local-cluster,
    short-TTL staging refresh via uc-0.7.0, and /credentials error secret redaction.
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
        explain_loc = str(captured_staging[-1]["location"]).rstrip("/")
        _, explain_prefix = parse_bucket_prefix(explain_loc)
        explain_probe = vended_storage.put(f"{explain_prefix}/probe.json", b'{"probe": 1}\n')
        with pytest.raises(Exception, match=r"(?i)403|access denied|forbidden|missing|credential"):
            session.read.json(explain_probe).collect()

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
        fail_loc = str(captured_staging[-1]["location"]).rstrip("/")
        _, fail_prefix = parse_bucket_prefix(fail_loc)
        assert s3_proxy.count(method="PUT", key=f"{fail_prefix}/_delta_log/00000000000000000000.json") == 1, (
            f"expected DeltaCommitExec not to retry staged v0 commit in {sail_mode}: {s3_proxy.records()}"
        )
        fail_probe = vended_storage.put(f"{fail_prefix}/probe.json", b'{"probe": 1}\n')
        with pytest.raises(Exception, match=r"(?i)403|access denied|forbidden|missing|credential"):
            session.read.json(fail_probe).collect()

        # Transient 403 on GET .../00000000000000000000.json right after v0 commit (during post-v0
        # staged registration readback) must be non-retryable in local-cluster: parquet_puts == 1,
        # v0 PUT == 1, and the real 403 error surfaces instead of being masked by a retry.
        captured_staging.clear()
        s3_proxy.clear()
        s3_proxy.clear_hooks()
        # Two GETs follow the v0 PUT: post-commit state load (best-effort) and register_staged_table's
        # unity_create_commit readback. Inject 403 on both so unity_create_commit fails with 403 while
        # any retry would see 200.
        for _ in range(2):
            s3_proxy.add_respond_once(
                lambda method, _bucket, key: (
                    method == "GET"
                    and key.endswith("/_delta_log/00000000000000000000.json")
                    and s3_proxy.count(method="PUT", key=key) >= 1
                ),
                403,
                b'<?xml version="1.0" encoding="UTF-8"?>'
                b"<Error><Code>AccessDenied</Code><Message>injected-post-v0-read-403</Message></Error>",
            )
        try:
            with pytest.raises(Exception, match=r"(?i)403|access denied|forbidden|injected-post-v0-read-403") as r_exc:
                session.sql(f"CREATE TABLE {db}.ctas_fail_v0_read USING delta AS SELECT 1 AS id")
            assert "version 1 of a catalog-managed Delta table" not in str(r_exc.value)
        finally:
            s3_proxy.clear_hooks()
        assert captured_staging, "expected failed post-v0 read CTAS to call POST /staging-tables"
        read_fail_loc = str(captured_staging[-1]["location"]).rstrip("/")
        _, read_fail_prefix = parse_bucket_prefix(read_fail_loc)
        parquet_puts = sum(
            1
            for method, _b, key, _status in s3_proxy.records()
            if method == "PUT" and key.startswith(f"{read_fail_prefix}/") and key.endswith(".parquet")
        )
        assert parquet_puts == 1, (
            f"expected parquet_puts == 1 (no scheduler retry after v0 commit in {sail_mode}): {s3_proxy.records()}"
        )
        assert s3_proxy.count(method="PUT", key=f"{read_fail_prefix}/_delta_log/00000000000000000000.json") == 1, (
            f"expected v0 PUT == 1 in {sail_mode}: {s3_proxy.records()}"
        )
        read_fail_probe = vended_storage.put(f"{read_fail_prefix}/probe.json", b'{"probe": 1}\n')
        with pytest.raises(Exception, match=r"(?i)403|access denied|forbidden|missing|credential"):
            session.read.json(read_fail_probe).collect()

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
            ddl_fail_loc = str(captured_staging[0]["location"]).rstrip("/")
            _, ddl_fail_prefix = parse_bucket_prefix(ddl_fail_loc)
            assert s3_proxy.count(method="PUT", key=f"{ddl_fail_prefix}/_delta_log/00000000000000000000.json") == 1, (
                f"expected v0 PUT == 1 for non-CTAS POST /tables {fail_status} in {sail_mode}: {s3_proxy.records()}"
            )
            ddl_fail_probe = vended_storage.put(f"{ddl_fail_prefix}/probe.json", b'{"probe": 1}\n')
            with pytest.raises(Exception, match=r"(?i)403|access denied|forbidden|missing|credential"):
                session.read.json(ddl_fail_probe).collect()

        # Non-CTAS staged CREATE TABLE: post-v0 GET .../00000000000000000000.json 403 must be
        # non-retryable in local-cluster (`staging_tables == 1`, `v0_puts == 1`, creds evicted).
        # Two GETs follow the v0 PUT: post-commit state load (best-effort) and unity_create_commit
        # readback, so inject 403 on both while any retry would see 200.
        captured_staging.clear()
        s3_proxy.clear()
        s3_proxy.clear_hooks()
        for _ in range(2):
            s3_proxy.add_respond_once(
                lambda method, _bucket, key: (
                    method == "GET"
                    and key.endswith("/_delta_log/00000000000000000000.json")
                    and s3_proxy.count(method="PUT", key=key) >= 1
                ),
                403,
                b'<?xml version="1.0" encoding="UTF-8"?>'
                b"<Error><Code>AccessDenied</Code><Message>injected-ddl-post-v0-read-403</Message></Error>",
            )
        try:
            with pytest.raises(Exception, match=r"(?i)403|access denied|forbidden|injected-ddl-post-v0-read-403"):
                session.sql(f"CREATE TABLE {db}.ddl_fail_v0_read (id INT) USING delta").collect()
        finally:
            s3_proxy.clear_hooks()
        assert len(captured_staging) == 1, (
            f"expected staging_tables == 1 for non-CTAS post-v0 GET 403 in {sail_mode}: {captured_staging}"
        )
        ddl_read_loc = str(captured_staging[0]["location"]).rstrip("/")
        _, ddl_read_prefix = parse_bucket_prefix(ddl_read_loc)
        assert s3_proxy.count(method="PUT", key=f"{ddl_read_prefix}/_delta_log/00000000000000000000.json") == 1, (
            f"expected v0 PUT == 1 for non-CTAS post-v0 GET 403 in {sail_mode}: {s3_proxy.records()}"
        )
        ddl_read_probe = vended_storage.put(f"{ddl_read_prefix}/probe.json", b'{"probe": 1}\n')
        with pytest.raises(Exception, match=r"(?i)403|access denied|forbidden|missing|credential"):
            session.read.json(ddl_read_probe).collect()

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
            proxy.read_override_once = (status, body)
            with pytest.raises(
                Exception,
                match=r"(?i)http|403|401|404|500|504|200|invalid|access denied|credential|forbidden|missing",
            ) as exc_info:
                session.sql(f"SELECT * FROM {db}.t_err_{idx}").collect()
            assert proxy.read_override_once is None, (
                f"expected /credentials override to be consumed for status={status}"
            )
            assert secret_canary not in str(exc_info.value), (status, str(exc_info.value))
