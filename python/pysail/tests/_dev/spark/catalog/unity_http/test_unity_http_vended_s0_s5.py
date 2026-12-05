# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S105, S106, S608

"""Docker-free default-PR-CI integration tests for Unity Catalog vended credentials
across S0-S5 states, multi-cloud S3/GCS/Azure, scheme/authority/RFC3986/segment-boundary
prefix matching, all 32 WHATWG traversal bypasses, case-insensitive owner eviction,
staging credential refresh & RAII eviction, and local + local-cluster execution.
"""

from __future__ import annotations

import threading
import time
import uuid
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pytest
from pyspark.sql import Row

from pysail.testing._dev.cloud_http_harness import CloudAclRule, CloudHttpHarness
from pysail.testing._dev.http_catalog_harness import (
    CatalogFaultRule,
    UnityCatalogHttpHarness,
    uc_azure_credential,
    uc_gcs_credential,
    uc_s3_credential,
)
from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.unity_http._helpers import (
    future_ms,
    seed_s3_delta_v0,
)

if TYPE_CHECKING:
    from collections.abc import Generator

_AK_READ = "ASIA-UC-READ"
_SK_READ = "uc-read-secret"
_TOK_READ = "uc-read-token"

_AK_RW = "ASIA-UC-RW"
_SK_RW = "uc-rw-secret"
_TOK_RW = "uc-rw-token"

_AK_AMB = "ASIA-UC-AMBIENT"
_SK_AMB = "uc-ambient-secret"

_GCS_TOK = "uc-gcs-oauth-token-123"
_AZ_SAS = "sv=2024-01-01&sp=rwdl&sig=ucAzSig%3D&se=2099-01-01T00:00:00Z"


def _setup_vended_env(
    mode: str,
) -> Generator[tuple[CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, str], None, None]:
    with (
        CloudHttpHarness(strict_auth=True) as cloud,
        UnityCatalogHttpHarness(
            warehouse="s3://uc-vended-bucket/warehouse",
            default_catalog="main",
            legacy_mode=False,
        ) as uc,
        UnityCatalogHttpHarness(
            warehouse="s3://uc-vended-bucket/legacy",
            default_catalog="legcat",
            legacy_mode=True,
        ) as uc_legacy,
    ):
        catalog_list = (
            f'[{{name="sail", type="unity", uri="{uc.api_uri}", default_catalog="main"}},'
            f'{{name="legacy", type="unity", uri="{uc_legacy.api_uri}", default_catalog="legcat"}}]'
        )
        with isolated_spark_connect_server(
            mode=mode,  # type: ignore[arg-type]
            envs={
                "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                "SAIL_CATALOG__LIST": catalog_list,
                "UNITY_ALLOW_HTTP_URL": "true",
                "AWS_ENDPOINT_URL": cloud.endpoint,
                "AWS_ALLOW_HTTP": "true",
                "AWS_REGION": "us-east-1",
                "AWS_ACCESS_KEY_ID": _AK_AMB,
                "AWS_SECRET_ACCESS_KEY": _SK_AMB,
                "GOOGLE_BASE_URL": cloud.endpoint,
                "AZURE_STORAGE_ENDPOINT": cloud.endpoint,
                "AZURE_ALLOW_HTTP": "true",
            },
        ) as server:
            yield cloud, uc, uc_legacy, server.remote


@pytest.fixture(scope="module")
def local_vended_env() -> Generator[
    tuple[CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, str], None, None
]:
    yield from _setup_vended_env("local")


@pytest.fixture(scope="module")
def cluster_vended_env() -> Generator[
    tuple[CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, str], None, None
]:
    yield from _setup_vended_env("local-cluster")


def _seed_cm_table(
    cloud: CloudHttpHarness,
    uc: UnityCatalogHttpHarness,
    schema: str,
    table: str,
    location: str,
    *,
    catalog: str = "main",
    rows: dict[str, list[Any]] | None = None,
) -> str:
    tid = str(uuid.uuid4())
    seed_s3_delta_v0(
        cloud,
        location,
        catalog_managed=True,
        table_id=tid,
        initial_rows=rows or {"id": [1], "val": ["init"]},
        data_schema=pa.schema([("id", pa.int32()), ("val", pa.string())]),
    )
    uc.put_table(
        schema,
        table,
        catalog=catalog,
        table_id=tid,
        table_type="MANAGED",
        data_source_format="DELTA",
        storage_location=location,
        properties={"delta.feature.catalogManaged": "supported", "delta.enableInCommitTimestamps": "true"},
        latest_table_version=0,
    )
    return tid


# ---------------------------------------------------------------------------
# 1. Full S0-S5 Directional Matrix (local AND local-cluster)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("env_fixture", ["local_vended_env", "cluster_vended_env"])
def test_unity_vended_s0_to_s5_directional_matrix(request: pytest.FixtureRequest, env_fixture: str) -> None:
    """Covers S0 (vended READ -> upgrade READ_WRITE -> ALTER), S1/S2/S3 (Option B 403 fallback to
    ambient write; READ refusal does not suppress WRITE; CREATE IF NOT EXISTS uses READ while INSERT
    uses READ_WRITE), and S4/S5 (NotIssued -> storage 403 -> invalidates negative cache & reports
    catalog refusal reason) in both local and local-cluster modes."""
    cloud, uc, _, remote = request.getfixturevalue(env_fixture)
    cloud.reset(clear_objects=True)
    uc.reset_state(keep_mode=True)
    db = f"s0s5_{uuid.uuid4().hex[:6]}"
    uc.put_schema(db)

    with spark_session_factory(remote) as sessions:
        spark = sessions.create()

        # --- S0: Warm READ upgrades to READ_WRITE + ALTER TABLE uses vended creds ---
        loc_s0 = f"s3://uc-vended-bucket/{db}/t_s0"
        _seed_cm_table(cloud, uc, db, "t_s0", loc_s0)
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="uc-vended-bucket",
                key_prefix=f"{db}/t_s0",
                s3_access_key_id=_AK_READ,
                s3_session_token=_TOK_READ,
                methods=frozenset({"GET", "HEAD"}),
            )
        )
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="uc-vended-bucket",
                key_prefix=f"{db}/t_s0",
                s3_access_key_id=_AK_RW,
                s3_session_token=_TOK_RW,
            )
        )
        uc.set_table_credential_resolver(
            "main",
            db,
            "t_s0",
            lambda _c, _s, _t, loc, op, _sid: [
                uc_s3_credential(
                    loc,
                    _AK_RW if op == "READ_WRITE" else _AK_READ,
                    _SK_RW if op == "READ_WRITE" else _SK_READ,
                    session_token=_TOK_RW if op == "READ_WRITE" else _TOK_READ,
                    endpoint=cloud.endpoint,
                    operation=op,
                    expiration_time_ms=future_ms(),
                )
            ],
        )
        uc.clear_requests()
        assert spark.sql(f"SELECT id, val FROM {db}.t_s0").collect() == [Row(id=1, val="init")]
        # Second SELECT reuses cached READ creds (no second /credentials call!).
        assert spark.sql(f"SELECT id, val FROM {db}.t_s0").collect() == [Row(id=1, val="init")]
        cred_ops = [r.query for r in uc.requests() if "/t_s0/credentials" in r.path]
        assert cred_ops == ["operation=READ"]

        # INSERT upgrades READ -> READ_WRITE; ALTER TABLE also succeeds with vended creds!
        spark.sql(f"INSERT INTO {db}.t_s0 VALUES (2, 'written')")
        spark.sql(f"ALTER TABLE {db}.t_s0 SET TBLPROPERTIES ('custom.altered' = 'true')")
        assert spark.sql(f"SELECT id, val FROM {db}.t_s0 ORDER BY id").collect() == [
            Row(id=1, val="init"),
            Row(id=2, val="written"),
        ]
        cred_ops_after = [r.query for r in uc.requests() if "/t_s0/credentials" in r.path]
        assert cred_ops_after == ["operation=READ", "operation=READ_WRITE"]

        # --- S1/S2/S3 Option B: warm READ succeeds, READ_WRITE 403 falls back to ambient write ---
        loc_optb = f"s3://uc-vended-bucket/{db}/t_optb"
        _seed_cm_table(cloud, uc, db, "t_optb", loc_optb)
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="uc-vended-bucket",
                key_prefix=f"{db}/t_optb",
                s3_access_key_id=_AK_READ,
                s3_session_token=_TOK_READ,
                methods=frozenset({"GET", "HEAD"}),
            )
        )
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="uc-vended-bucket",
                key_prefix=f"{db}/t_optb",
                s3_access_key_id=_AK_AMB,
            )
        )
        uc.set_table_credential_resolver(
            "main",
            db,
            "t_optb",
            lambda _c, _s, _t, loc, _op, _sid: [
                uc_s3_credential(
                    loc,
                    _AK_READ,
                    _SK_READ,
                    session_token=_TOK_READ,
                    endpoint=cloud.endpoint,
                    operation="READ",
                    expiration_time_ms=future_ms(),
                )
            ],
        )
        uc.add_fault(
            CatalogFaultRule(
                predicate=lambda r: "/t_optb/credentials" in r.path and "READ_WRITE" in r.query,
                status=403,
                body={"error": {"type": "ForbiddenException", "message": "write vending denied"}},
                remaining=None,
            )
        )
        assert spark.sql(f"SELECT id FROM {db}.t_optb").collect() == [Row(id=1)]
        spark.sql(f"INSERT INTO {db}.t_optb VALUES (3, 'ambient_write')")
        assert spark.sql(f"SELECT id, val FROM {db}.t_optb ORDER BY id").collect() == [
            Row(id=1, val="init"),
            Row(id=3, val="ambient_write"),
        ]

        # --- S3 write escalation: READ refused (403) does NOT suppress READ_WRITE on INSERT! ---
        loc_esc = f"s3://uc-vended-bucket/{db}/t_esc"
        _seed_cm_table(cloud, uc, db, "t_esc", loc_esc)
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="uc-vended-bucket",
                key_prefix=f"{db}/t_esc",
                s3_access_key_id=_AK_RW,
                s3_session_token=_TOK_RW,
            )
        )
        uc.add_fault(
            CatalogFaultRule(
                predicate=lambda r: "/t_esc/credentials" in r.path and r.query == "operation=READ",
                status=403,
                body={"error": {"type": "ForbiddenException", "message": "read denied"}},
                remaining=None,
            )
        )
        uc.set_table_credential_resolver(
            "main",
            db,
            "t_esc",
            lambda _c, _s, _t, loc, _op, _sid: [
                uc_s3_credential(
                    loc,
                    _AK_RW,
                    _SK_RW,
                    session_token=_TOK_RW,
                    endpoint=cloud.endpoint,
                    operation="READ_WRITE",
                    expiration_time_ms=future_ms(),
                )
            ],
        )
        with pytest.raises(Exception, match=r"(?i)read denied|403|access denied"):
            spark.sql(f"SELECT * FROM {db}.t_esc").collect()
        # Subsequent INSERT must still request READ_WRITE (not suppressed by READ negative cache) and succeed!
        spark.sql(f"INSERT INTO {db}.t_esc VALUES (4, 'escalated')")
        assert spark.sql(f"SELECT id, val FROM {db}.t_esc ORDER BY id").collect() == [
            Row(id=1, val="init"),
            Row(id=4, val="escalated"),
        ]

        # --- Direct READ_WRITE on INSERT vs READ on CREATE TABLE IF NOT EXISTS ---
        loc_direct = f"s3://uc-vended-bucket/{db}/t_direct"
        _seed_cm_table(cloud, uc, db, "t_direct", loc_direct)
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="uc-vended-bucket",
                key_prefix=f"{db}/t_direct",
                s3_access_key_id=_AK_RW,
                s3_session_token=_TOK_RW,
            )
        )
        uc.set_table_credential_resolver(
            "main",
            db,
            "t_direct",
            lambda _c, _s, _t, loc, op, _sid: [
                uc_s3_credential(
                    loc,
                    _AK_RW,
                    _SK_RW,
                    session_token=_TOK_RW,
                    endpoint=cloud.endpoint,
                    operation=op,
                    expiration_time_ms=future_ms(),
                )
            ],
        )
        uc.clear_requests()
        spark.sql(f"INSERT INTO {db}.t_direct VALUES (5, 'direct_rw')")
        direct_ops = [r.query for r in uc.requests() if "/t_direct/credentials" in r.path]
        assert direct_ops == ["operation=READ_WRITE"], f"expected single READ_WRITE call, got {direct_ops}"

        # --- S4/S5: NotIssued -> ambient storage 403 -> invalidates negative cache & reports UC answer ---
        loc_s4 = f"s3://uc-vended-bucket/{db}/t_s4"
        _seed_cm_table(cloud, uc, db, "t_s4", loc_s4)
        # No ambient ACL for t_s4 -> storage returns 403!
        uc.add_fault(
            CatalogFaultRule(
                predicate=lambda r: "/t_s4/credentials" in r.path,
                status=400,
                body={"error": {"type": "BadRequestException", "message": "server-declined-vending-reason"}},
                remaining=1,
            )
        )
        # On the retry after invalidation, vend valid READ creds so we prove 403 invalidated the negative cache!
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="uc-vended-bucket",
                key_prefix=f"{db}/t_s4",
                s3_access_key_id=_AK_READ,
                s3_session_token=_TOK_READ,
            )
        )
        uc.set_table_credential_resolver(
            "main",
            db,
            "t_s4",
            lambda _c, _s, _t, loc, _op, _sid: [
                uc_s3_credential(
                    loc,
                    _AK_READ,
                    _SK_READ,
                    session_token=_TOK_READ,
                    endpoint=cloud.endpoint,
                    operation="READ",
                    expiration_time_ms=future_ms(),
                )
            ],
        )
        with pytest.raises(Exception, match=r"server-declined-vending-reason") as exc_s4:
            spark.sql(f"SELECT * FROM {db}.t_s4").collect()
        assert "server-declined-vending-reason" in str(exc_s4.value)
        # Negative cache was invalidated by the storage 403, so the immediate next SELECT fetches valid creds & passes!
        assert spark.sql(f"SELECT id, val FROM {db}.t_s4").collect() == [Row(id=1, val="init")]


# ---------------------------------------------------------------------------
# 2. Multi-Cloud (S3, S3-compat, GCS, Azure), Aliases, Case, RFC3986 & Longest Prefix
# ---------------------------------------------------------------------------


def test_unity_vended_multicloud_aliases_rfc3986_case_and_longest_prefix(
    local_vended_env: tuple[CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, str],
) -> None:
    """Verifies S3/s3a/s3n, S3-compatible endpoint/region/env-keys/invalid-endpoint, GCS (gs/gcs),
    Azure (abfs/abfss/wasb/wasbs), mixed-case bucket isolation, RFC 3986 percent-encoding hex case
    and raw UTF-8, segment boundaries, and longest-prefix selection."""
    cloud, uc, _, remote = local_vended_env
    cloud.reset(clear_objects=True)
    uc.reset_state(keep_mode=True)
    db = f"mc_{uuid.uuid4().hex[:6]}"
    uc.put_schema(db)

    with spark_session_factory(remote) as sessions:
        spark = sessions.create()

        # 2a. GCS (`gs://` and `gcs://` matching `gs://` prefix)
        for scheme, tname in [("gs", "t_gs"), ("gcs", "t_gcs")]:
            loc = f"{scheme}://uc-gcs-bucket/{db}/{tname}"
            _seed_cm_table(cloud, uc, db, tname, loc, rows={"id": [10], "val": [scheme]})
            cloud.add_acl(
                CloudAclRule(
                    protocol="gcs",
                    bucket="uc-gcs-bucket",
                    key_prefix=f"{db}/{tname}",
                    gcs_bearer_token=_GCS_TOK,
                )
            )
            uc.set_table_credential_resolver(
                "main",
                db,
                tname,
                lambda _c, _s, _t, _loc, op, _sid, tn=tname: [
                    uc_gcs_credential(
                        f"gs://uc-gcs-bucket/{db}/{tn}",
                        _GCS_TOK,
                        operation=op,
                        expiration_time_ms=future_ms(),
                    )
                ],
            )
            assert spark.sql(f"SELECT id, val FROM {db}.{tname}").collect() == [Row(id=10, val=scheme)]

        # 2b. Azure (`abfs://`, `abfss://`, `wasb://`, `wasbs://` alias matching)
        for scheme, prefix_scheme, host, tname in [
            ("abfss", "abfs", "acct.dfs.core.windows.net", "t_abfss"),
            ("wasbs", "wasb", "acct.blob.core.windows.net", "t_wasbs"),
        ]:
            loc = f"{scheme}://azcont@{host}/{db}/{tname}"
            _seed_cm_table(cloud, uc, db, tname, loc, rows={"id": [20], "val": [scheme]})
            cloud.add_acl(
                CloudAclRule(
                    protocol="azure",
                    bucket="azcont",
                    key_prefix=f"{db}/{tname}",
                    azure_sas_required={"sv": "2024-01-01", "sig": "ucAzSig="},
                )
            )
            uc.set_table_credential_resolver(
                "main",
                db,
                tname,
                lambda _c, _s, _t, _loc, op, _sid, ps=prefix_scheme, h=host, tn=tname: [
                    uc_azure_credential(
                        f"{ps}://azcont@{h}/{db}/{tn}",
                        _AZ_SAS,
                        operation=op,
                        expiration_time_ms=future_ms(),
                    )
                ],
            )
            assert spark.sql(f"SELECT id, val FROM {db}.{tname}").collect() == [Row(id=20, val=scheme)]

        # 2c. S3a alias + S3-compatible env-keys-only (endpoint + region without explicit keys uses ambient keys!)
        loc_s3a = f"s3a://uc-vended-bucket/{db}/t_s3a_env"
        _seed_cm_table(cloud, uc, db, "t_s3a_env", loc_s3a, rows={"id": [30], "val": ["s3a"]})
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="uc-vended-bucket",
                key_prefix=f"{db}/t_s3a_env",
                s3_access_key_id=_AK_AMB,
                s3_region="eu-central-1",
            )
        )
        uc.set_table_credential_resolver(
            "main",
            db,
            "t_s3a_env",
            lambda _c, _s, _t, _loc, op, _sid: [
                uc_s3_credential(
                    f"s3://uc-vended-bucket/{db}",
                    None,
                    None,
                    endpoint=cloud.endpoint,
                    region="eu-central-1",
                    operation=op,
                )
            ],
        )
        assert spark.sql(f"SELECT id, val FROM {db}.t_s3a_env").collect() == [Row(id=30, val="s3a")]

        # 2d. Invalid S3-compatible endpoint (non-HTTP URL or incomplete keys) rejected with NotSupported!
        loc_bad_ep = f"s3://uc-vended-bucket/{db}/t_bad_ep"
        _seed_cm_table(cloud, uc, db, "t_bad_ep", loc_bad_ep)
        uc.set_table_credential_resolver(
            "main",
            db,
            "t_bad_ep",
            lambda _c, _s, _t, loc, op, _sid: [
                uc_s3_credential(loc, "ONLY_AK", None, endpoint=cloud.endpoint, operation=op)
            ],
        )
        with pytest.raises(Exception, match=r"(?i)s3\.endpoint|incomplete|not supported"):
            spark.sql(f"SELECT * FROM {db}.t_bad_ep").collect()

        # 2e. Mixed-case bucket isolation: `MixedBucket` credential MUST NOT cover `mixedbucket`!
        loc_lower = f"s3://mixedbucket/{db}/t_case"
        _seed_cm_table(cloud, uc, db, "t_case", loc_lower)
        uc.set_table_credential_resolver(
            "main",
            db,
            "t_case",
            lambda _c, _s, _t, _loc, op, _sid: [
                uc_s3_credential(
                    f"s3://MixedBucket/{db}/t_case",
                    _AK_READ,
                    _SK_READ,
                    session_token=_TOK_READ,
                    endpoint=cloud.endpoint,
                    operation=op,
                    expiration_time_ms=future_ms(),
                )
            ],
        )
        with pytest.raises(Exception, match=r"(?i)does not cover|access denied|403"):
            spark.sql(f"SELECT * FROM {db}.t_case").collect()

        # 2f. Longest-prefix + RFC 3986 hex case + raw UTF-8 + segment boundaries!
        loc_cafe = f"s3://uc-vended-bucket/{db}/caf%c3%a9/t1"
        _seed_cm_table(cloud, uc, db, "t_cafe", loc_cafe, rows={"id": [40], "val": ["cafe"]})
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="uc-vended-bucket",
                key_prefix=f"{db}/café/t1",
                s3_access_key_id="ASIA-LONGEST-CAFE",
                s3_session_token="tok-longest",
            )
        )
        uc.set_table_credential_resolver(
            "main",
            db,
            "t_cafe",
            lambda _c, _s, _t, _loc, op, _sid: [
                uc_s3_credential(
                    "s3://uc-vended-bucket/",
                    "ASIA-ROOT-WRONG",
                    "sk",
                    session_token="tok",
                    endpoint=cloud.endpoint,
                    operation=op,
                ),
                uc_s3_credential(
                    f"s3://uc-vended-bucket/{db}/café",
                    "ASIA-LONGEST-CAFE",
                    "sk",
                    session_token="tok-longest",
                    endpoint=cloud.endpoint,
                    operation=op,
                    expiration_time_ms=future_ms(),
                ),
            ],
        )
        assert spark.sql(f"SELECT id, val FROM {db}.t_cafe").collect() == [Row(id=40, val="cafe")]

        # Segment boundary: `uc/t` must NOT cover `uc/t2`!
        loc_seg = f"s3://uc-vended-bucket/{db}/t2"
        _seed_cm_table(cloud, uc, db, "t_seg", loc_seg)
        uc.set_table_credential_resolver(
            "main",
            db,
            "t_seg",
            lambda _c, _s, _t, _loc, op, _sid: [
                uc_s3_credential(
                    f"s3://uc-vended-bucket/{db}/t",
                    _AK_READ,
                    _SK_READ,
                    session_token=_TOK_READ,
                    endpoint=cloud.endpoint,
                    operation=op,
                )
            ],
        )
        with pytest.raises(Exception, match=r"(?i)does not cover|access denied|403"):
            spark.sql(f"SELECT * FROM {db}.t_seg").collect()


# ---------------------------------------------------------------------------
# 3. ALL 32 WHATWG Traversal Bypasses + Case-Insensitive Owner Eviction
# ---------------------------------------------------------------------------


_UNSAFE_TRAVERSAL_CASES: list[tuple[str, str]] = [
    ("s3://uc-vended-bucket/uc/other3/tbl", "s3://uc-vended-bucket/uc/safe3/.."),
    ("s3://uc-vended-bucket/uc/safe2/tbl", "s3://uc-vended-bucket/uc/other/../safe2"),
    ("s3://uc-vended-bucket/uc/safe1/tbl", "s3://uc-vended-bucket/uc/other/%2e%2e/safe1"),
    ("s3://uc-vended-bucket/uc/safe1/tbl", "s3://uc-vended-bucket/uc/other/%2E%2E/safe1"),
    ("s3://uc-vended-bucket/uc/t1", "s3://uc-vended-bucket/uc/./t1"),
    ("s3://uc-vended-bucket/uc/t1", "s3://uc-vended-bucket/uc/%2e/t1"),
    ("s3://uc-vended-bucket/uc/t1", "s3://uc-vended-bucket/uc//t1"),
    ("s3://uc-vended-bucket/uc/t1", "s3://uc-vended-bucket/uc//"),
    ("s3://uc-vended-bucket/uc/t1", "s3://uc-vended-bucket//"),
    ("s3://uc-vended-bucket/uc/other5/tbl", "s3://uc-vended-bucket/uc/safe5/.\t."),
    ("s3://uc-vended-bucket/uc/other6/tbl", "s3://uc-vended-bucket/uc/safe6/.\n."),
    ("s3://uc-vended-bucket/uc/other7/tbl", "s3://uc-vended-bucket/uc/safe7/%2e\r%2e"),
    ("s3://uc-vended-bucket/uc/other8/tbl", "s3:\t//uc-vended-bucket/uc/safe8/.."),
    ("s3://uc-vended-bucket/uc/safe9/tbl", "s3://uc-vended-bucket/uc/other/.\t./safe9"),
    ("s3://uc-vended-bucket/uc/other3/tbl", "s3://uc-vended-bucket/uc/safe3/..\x01"),
    ("s3://uc-vended-bucket/uc/safe5/tbl", "s3://uc-vended-bucket/uc/safe5/%2e%09%2e"),
    ("file:///tmp/uc/safe1/tbl", "file:/tmp/uc/other/../safe1"),
    ("file:///tmp/uc/safe1/tbl", "file:/tmp/uc/./safe1"),
    ("file:///tmp/uc/safe1/tbl", "file:/tmp/uc/other/%2e%2e/safe1"),
    ("file:///tmp/uc/safe1/tbl", r"file:\tmp\uc\other\..\safe1"),
    ("file:///tmp/uc/safe1/tbl", "file:tmp/uc/other/../safe1"),
    ("file:///tmp/uc/other_tbl", "file:/tmp/uc/safe1/..#://"),
    ("file:///tmp/uc/other_tbl", r"file:\tmp\uc\safe1\..#://"),
    ("file:///tmp/uc/safe1/tbl", "file:/tmp/uc/other/../safe1?x=a://b"),
    ("file:///tmp/uc/safe1/tbl", "file:/tmp/uc/./safe1#://"),
    ("file:///tmp/uc/safe1/tbl", "file:/tmp/uc/other/%2e%2e/safe1?x=://"),
    ("file:///tmp/uc/safe1/tbl", "file:/tmp/uc/bad%00/../safe1#://"),
    ("http://host/safe1/tbl", "http:host/other/../safe1#://"),
    ("http://host/safe1/tbl", "http:/host/other/../safe1#://"),
    ("file:///tmp/uc/safe1/tbl", r"file:\\\tmp\uc\other\..\safe1#://"),
    ("file://host/safe1/tbl", r"file:/\host/other/../safe1#://"),
    ("s3:/uc-vended-bucket/uc/safe1/tbl", "s3:/uc-vended-bucket/uc/other/../safe1#://"),
]


def test_unity_vended_rejects_all_32_whatwg_traversal_prefixes(
    local_vended_env: tuple[CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, str],
) -> None:
    """Every single one of the 32 WHATWG dot-segment, empty-segment, and control-char traversal
    credential prefixes is rejected before URL normalization and never authorizes storage access."""
    cloud, uc, _, remote = local_vended_env
    cloud.reset(clear_objects=True)
    uc.reset_state(keep_mode=True)
    db = f"trav_{uuid.uuid4().hex[:6]}"
    uc.put_schema(db)

    # Allow AK_READ on cloud so if any unsafe prefix WERE accepted, storage read would succeed!
    cloud.add_acl(
        CloudAclRule(
            protocol="s3",
            bucket="uc-vended-bucket",
            s3_access_key_id=_AK_READ,
            s3_session_token=_TOK_READ,
        )
    )
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        for idx, (loc, unsafe_prefix) in enumerate(_UNSAFE_TRAVERSAL_CASES):
            tname = f"t_{idx}"
            if loc.startswith("s3://"):
                _seed_cm_table(cloud, uc, db, tname, loc)
            else:
                uc.put_table(
                    db,
                    tname,
                    table_type="MANAGED",
                    data_source_format="DELTA",
                    storage_location=loc,
                    properties={
                        "delta.feature.catalogManaged": "supported",
                        "delta.enableInCommitTimestamps": "true",
                    },
                    latest_table_version=0,
                )
            uc.set_table_credential_resolver(
                "main",
                db,
                tname,
                lambda _c, _s, _t, _loc, op, _sid, p=unsafe_prefix: [
                    uc_s3_credential(
                        p,
                        _AK_READ,
                        _SK_READ,
                        session_token=_TOK_READ,
                        endpoint=cloud.endpoint,
                        operation=op,
                        expiration_time_ms=future_ms(),
                    )
                ],
            )
            with pytest.raises(
                Exception,
                match=r"(?i)does not cover|credential|access denied|403|not found|invalid|unable to recognise url",
            ):
                spark.sql(f"SELECT * FROM {db}.{tname}").collect()


def test_unity_case_insensitive_owner_eviction_on_drop_table(
    local_vended_env: tuple[CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, str],
) -> None:
    """Covers `remove_table_storage_credentials_is_case_insensitive_on_owner_name`:
    installing credentials via `MixedSchema.MixedCaseItems` and dropping via `mixedschema.mixedcaseitems`
    evicts the vended store immediately."""
    cloud, uc, _, remote = local_vended_env
    cloud.reset(clear_objects=True)
    uc.reset_state(keep_mode=True)
    schema_mixed = f"Default_{uuid.uuid4().hex[:5]}"
    table_mixed = "MixedCaseItems"
    loc = f"s3://uc-vended-bucket/{schema_mixed.lower()}/items"
    _seed_cm_table(cloud, uc, schema_mixed, table_mixed, loc, rows={"id": [77], "val": ["ci"]})
    # Write a small JSON probe object under the same table prefix so we can observe vended-store
    # presence before DROP TABLE and eviction after lowercase DROP TABLE!
    cloud.put_object(
        "uc-vended-bucket",
        f"{schema_mixed.lower()}/items/probe.json",
        b'{"probe": 1}\n',
        content_type="application/json",
    )
    cloud.add_acl(
        CloudAclRule(
            protocol="s3",
            bucket="uc-vended-bucket",
            key_prefix=f"{schema_mixed.lower()}/items",
            s3_access_key_id=_AK_READ,
            s3_session_token=_TOK_READ,
        )
    )
    uc.set_table_credential_resolver(
        "main",
        schema_mixed,
        table_mixed,
        lambda _c, _s, _t, location, op, _sid: [
            uc_s3_credential(
                location,
                _AK_READ,
                _SK_READ,
                session_token=_TOK_READ,
                endpoint=cloud.endpoint,
                operation=op,
                expiration_time_ms=future_ms(),
            )
        ],
    )
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        # Query via mixed-case identifier installs vended creds.
        assert spark.sql(f"SELECT id, val FROM {schema_mixed}.{table_mixed}").collect() == [Row(id=77, val="ci")]
        # Direct path read under the table prefix still hits the installed vended store.
        assert spark.read.json(f"{loc}/probe.json").collect() == [Row(probe=1)]

        # Drop using all-lowercase schema & table name -> MUST evict vended credentials!
        spark.sql(f"DROP TABLE {schema_mixed.lower()}.{table_mixed.lower()}")
        # Direct path read now falls back to ambient AK_AMB which has NO ACL -> 403 Access Denied!
        with pytest.raises(Exception, match=r"(?i)403|access denied|forbidden"):
            spark.read.json(f"{loc}/probe.json").collect()


# ---------------------------------------------------------------------------
# 4. Staging Credentials Refresh, Failed Registration/EXPLAIN Eviction, Secret Redaction & Legacy
# ---------------------------------------------------------------------------


def test_unity_staging_creds_refresh_eviction_secret_redaction_and_legacy_no_vend(
    local_vended_env: tuple[CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, str],
) -> None:
    """Staging response credentials are used without extra `/credentials` calls, refresh via
    `/delta/v1/staging-tables/{id}/credentials` when expired, are evicted on EXPLAIN / failed write /
    failed registration; `/credentials` error responses redact secret canaries; legacy servers never
    request `/credentials`."""
    cloud, uc, uc_legacy, remote = local_vended_env
    cloud.reset(clear_objects=True)
    uc.reset_state(keep_mode=True)
    uc_legacy.reset_state(keep_mode=True)
    db = f"stgcred_{uuid.uuid4().hex[:6]}"
    uc.put_schema(db)
    uc_legacy.put_schema(db, catalog="legcat")

    with spark_session_factory(remote) as sessions:
        spark = sessions.create()

        # 4a. Staging credentials used directly without extra /credentials call, AND EXPLAIN evicts them!
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="uc-vended-bucket",
                s3_access_key_id=_AK_RW,
                s3_session_token=_TOK_RW,
            )
        )
        uc.credential_resolver = lambda _c, _s, _t, loc, op, _sid: [
            uc_s3_credential(
                loc,
                _AK_RW,
                _SK_RW,
                session_token=_TOK_RW,
                endpoint=cloud.endpoint,
                operation=op,
                expiration_time_ms=future_ms(),
            )
        ]
        uc.clear_requests()
        spark.sql(f"CREATE TABLE {db}.ctas_ok USING delta AS SELECT 1 AS id, 'a' AS val")
        assert not [r for r in uc.requests() if "/credentials" in r.path]
        assert spark.sql(f"SELECT id, val FROM {db}.ctas_ok").collect() == [Row(id=1, val="a")]

        # EXPLAIN CREATE TABLE stages credentials during planning, then drops the unexecuted physical plan -> evicts!
        explain_loc = f"s3://uc-vended-bucket/warehouse/main/{db}/ctas_explain"
        uc.set_location_resolver(
            lambda _c, _s, name: explain_loc
            if name == "ctas_explain"
            else f"s3://uc-vended-bucket/warehouse/main/{db}/{name}"
        )
        seed_s3_delta_v0(cloud, explain_loc, catalog_managed=True)
        spark.sql(f"EXPLAIN CREATE TABLE {db}.ctas_explain USING delta AS SELECT 1 AS id").collect()
        # After EXPLAIN finishes, staging creds for explain_loc MUST be evicted -> direct read gets 403!
        with pytest.raises(Exception, match=r"(?i)403|access denied|forbidden"):
            spark.sql(f"SELECT * FROM delta.`{explain_loc}`").collect()

        # 4b. Failed registration (`POST /delta/v1/.../tables` returns 500) evicts staging credentials!
        fail_reg_loc = f"s3://uc-vended-bucket/warehouse/main/{db}/ctas_fail_reg"
        uc.add_fault(
            CatalogFaultRule(
                predicate=lambda r: r.method == "POST" and r.path.endswith(f"/schemas/{db}/tables"),
                status=500,
                body={"error": {"type": "InternalError", "message": "registration failed"}},
                remaining=1,
            )
        )
        with pytest.raises(Exception, match=r"(?i)registration failed|500|create table"):
            spark.sql(f"CREATE TABLE {db}.ctas_fail_reg USING delta AS SELECT 1 AS id")
        # Direct path read on fail_reg_loc MUST get 403 (staging creds were evicted!).
        with pytest.raises(Exception, match=r"(?i)403|access denied|forbidden"):
            spark.sql(f"SELECT * FROM delta.`{fail_reg_loc}`").collect()

        # 4c. Short-lived staging credentials refresh via GET /delta/v1/staging-tables/{id}/credentials!
        # Pause the Parquet data PUT via CloudHttpHarness barrier for 1.2s so the 1s-TTL staging cred expires
        # before the v0 commit PUT, triggering refresh with `staging_table_id`!
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="uc-vended-bucket",
                key_prefix=f"warehouse/main/{db}/ctas_refresh",
                s3_access_key_id="ASIA-STG-REFRESHED",
                s3_session_token="tok-stg-refreshed",
            )
        )
        uc.set_table_credential_resolver(
            "main",
            db,
            "ctas_refresh",
            lambda _c, _s, _t, loc, op, sid: [
                uc_s3_credential(
                    loc,
                    "ASIA-STG-REFRESHED"
                    if (sid is not None and any(f"/staging-tables/{sid}/credentials" in r.path for r in uc.requests()))
                    else _AK_RW,
                    _SK_RW,
                    session_token="tok-stg-refreshed"
                    if (sid is not None and any(f"/staging-tables/{sid}/credentials" in r.path for r in uc.requests()))
                    else _TOK_RW,
                    endpoint=cloud.endpoint,
                    operation=op,
                    expiration_time_ms=future_ms(500)
                    if not any("/staging-tables/" in r.path and "/credentials" in r.path for r in uc.requests())
                    else future_ms(),
                )
            ],
        )
        barrier = cloud.add_barrier(
            lambda req: req.method == "PUT" and "ctas_refresh" in req.key and req.key.endswith(".parquet"),
            remaining=1,
        )

        def _release_after_expiry() -> None:
            if barrier.entered.wait(timeout=15.0):
                time.sleep(1.1)
                barrier.release.set()

        releaser = threading.Thread(target=_release_after_expiry, daemon=True)
        releaser.start()
        spark.sql(f"CREATE TABLE {db}.ctas_refresh USING delta AS SELECT 9 AS id")
        releaser.join(timeout=15.0)
        stg_refresh_hits = [
            r for r in uc.requests() if "/staging-tables/" in r.path and r.path.endswith("/credentials")
        ]
        assert stg_refresh_hits, "expected refresh call to GET /delta/v1/staging-tables/{id}/credentials"

        # 4d. /credentials error matrix (401/403/500/504/malformed-200) redacts secret canaries!
        secret_canary = "VENDED-CRED-SECRET-CANARY-888"
        for idx, (status, body) in enumerate(
            [
                (401, {"error": {"type": "UnauthorizedException", "message": "denied"}, "secret": secret_canary}),
                (403, {"error": {"type": "ForbiddenException", "message": "forbidden"}, "secret": secret_canary}),
                (500, f"internal error raw secret {secret_canary}".encode()),
                (504, f"gateway timeout {secret_canary}".encode()),
                (200, f'{{"storage-credentials": "broken-{secret_canary}"}}'.encode()),
            ]
        ):
            tname = f"t_err_{idx}"
            _seed_cm_table(cloud, uc, db, tname, f"s3://uc-vended-bucket/{db}/{tname}")
            uc.add_fault(
                CatalogFaultRule(
                    predicate=lambda r, tn=tname: f"/{tn}/credentials" in r.path,
                    status=status,
                    body=body,
                    remaining=1,
                )
            )
            with pytest.raises(
                Exception, match=r"(?i)http|403|401|404|500|200|invalid|access denied|credential"
            ) as exc_e:
                spark.sql(f"SELECT * FROM {db}.{tname}").collect()
            assert secret_canary not in str(exc_e.value)

        # 4e. Legacy servers never request /credentials (use ambient S3 creds directly).
        leg_loc = f"s3://uc-vended-bucket/legacy/{db}/leg_t"
        _seed_cm_table(cloud, uc_legacy, db, "leg_t", leg_loc, catalog="legcat", rows={"id": [88], "val": ["leg"]})
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="uc-vended-bucket",
                key_prefix=f"legacy/{db}/leg_t",
                s3_access_key_id=_AK_AMB,
            )
        )
        uc_legacy.clear_requests()
        assert spark.sql(f"SELECT id, val FROM legacy.{db}.leg_t").collect() == [Row(id=88, val="leg")]
        assert not [r for r in uc_legacy.requests() if "/credentials" in r.path]
