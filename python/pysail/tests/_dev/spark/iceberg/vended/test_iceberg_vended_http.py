# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S105, S106, S608

"""Docker-free HTTP integration tests for Iceberg REST vended credentials (default PR CI).

Exercises the full end-to-end Sail stack (PySpark -> Spark Connect -> planner -> Iceberg REST
catalog -> driver/worker RPC -> ``VendedObjectStores`` -> ``object_store-0.14.2`` -> wire)
against local stdlib ``CloudHttpHarness`` (S3 + GCS + Azure Blob/ADLS) and
``IcebergRestHttpHarness`` in both ``local`` and ``local-cluster`` modes.
"""

from __future__ import annotations

import socket
import threading
import time
from typing import TYPE_CHECKING, Any

import pytest

from pysail.testing._dev.cloud_http_harness import CloudAclRule, CloudHttpHarness
from pysail.testing._dev.http_catalog_harness import (
    ACCESS_DELEGATION_HEADER,
    DEFAULT_ENDPOINTS,
    LOAD_CREDENTIALS_ENDPOINT,
    CatalogFaultRule,
    IcebergRestHttpHarness,
    VendSpec,
    parse_storage_uri,
)
from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.spark.session import spark_session_factory

if TYPE_CHECKING:
    from collections.abc import Generator

    from pyspark.sql import SparkSession

_DEFAULT_AK = "ASIA-DEFAULT"
_DEFAULT_SK = "default-secret-key"
_DEFAULT_TOK = "default-session-token"


def _s3_cred(
    prefix: str,
    ak: str,
    *,
    sk: str = "secret-key",
    session_tok: str | None = "session-token",
    endpoint: str | None = None,
    region: str | None = "us-east-1",
    path_style: str | None = "true",
    expires_ms: int | None = None,
    extra: dict[str, str] | None = None,
) -> dict[str, Any]:
    cfg: dict[str, str] = {
        "s3.access-key-id": ak,
        "s3.secret-access-key": sk,
    }
    if session_tok is not None:
        cfg["s3.session-token"] = session_tok
    if expires_ms is not None:
        cfg["s3.session-token-expires-at-ms"] = str(expires_ms)
    if endpoint is not None:
        cfg["s3.endpoint"] = endpoint
    if region is not None:
        cfg["client.region"] = region
    if path_style is not None:
        cfg["s3.path-style-access"] = path_style
    if extra:
        cfg.update(extra)
    return {"prefix": prefix, "config": cfg}


def _future_ms(delta_ms: int = 3_600_000) -> int:
    return int(time.time() * 1000) + delta_ms


def _supports_rfc6761_localhost(bucket: str) -> bool:
    try:
        socket.getaddrinfo(f"{bucket}.localhost", None)
    except socket.gaierror:
        return False
    return True


def _assert_s3_probe_denied(spark: SparkSession, path: str) -> None:
    with pytest.raises(Exception):  # noqa: B017, PT011
        spark.read.json(path).collect()


# ---------------------------------------------------------------------------
# Shared module-scoped `local` server fixture (Groups A, B, C)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def local_env() -> Generator[tuple[CloudHttpHarness, IcebergRestHttpHarness, IcebergRestHttpHarness, str], None, None]:
    with CloudHttpHarness(strict_auth=True) as cloud:
        default_vend = VendSpec(
            resolver=lambda loc, _idx, **_kw: (
                {},
                [
                    _s3_cred(
                        loc,
                        _DEFAULT_AK,
                        sk=_DEFAULT_SK,
                        session_tok=_DEFAULT_TOK,
                        endpoint=cloud.endpoint,
                        expires_ms=_future_ms(),
                    )
                ],
            )
        )
        with (
            IcebergRestHttpHarness(
                cloud,
                warehouse="s3://test-bucket/warehouse",
                prefix="main",
                default_vend=default_vend,
            ) as sail_cat,
            IcebergRestHttpHarness(
                cloud,
                warehouse="s3://ice-bucket/warehouse",
                prefix="ice",
                default_vend=default_vend,
            ) as ice_cat,
        ):
            catalog_list = (
                f'[{{name="sail", type="iceberg-rest", uri="{sail_cat.uri}", access_delegation="vended-credentials"}},'
                f'{{name="ice", type="iceberg-rest", uri="{ice_cat.uri}", access_delegation="vended-credentials"}}]'
            )
            with isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                    "SAIL_CATALOG__LIST": catalog_list,
                    "GOOGLE_BASE_URL": cloud.endpoint,
                    "AZURE_STORAGE_ENDPOINT": cloud.endpoint,
                    "AZURE_ALLOW_HTTP": "true",
                },
            ) as server:
                yield cloud, sail_cat, ice_cat, server.remote


@pytest.fixture
def clean_local(
    local_env: tuple[CloudHttpHarness, IcebergRestHttpHarness, IcebergRestHttpHarness, str],
) -> Generator[tuple[CloudHttpHarness, IcebergRestHttpHarness, IcebergRestHttpHarness, str], None, None]:
    cloud, sail_cat, ice_cat, remote = local_env
    cloud.reset(clear_objects=True)
    sail_cat.reset_state(keep_config=True)
    ice_cat.reset_state(keep_config=True)
    cloud.add_acl(
        CloudAclRule(
            protocol="s3",
            bucket="test-bucket",
            s3_access_key_id=_DEFAULT_AK,
            s3_session_token=_DEFAULT_TOK,
        )
    )
    cloud.add_acl(
        CloudAclRule(
            protocol="s3",
            bucket="ice-bucket",
            s3_access_key_id=_DEFAULT_AK,
            s3_session_token=_DEFAULT_TOK,
        )
    )
    yield cloud, sail_cat, ice_cat, remote
    cloud.clear_barriers()
    cloud.clear_faults()
    sail_cat.clear_faults()
    ice_cat.clear_faults()


# ---------------------------------------------------------------------------
# Group A: S3 STS/static/region/virtual-hosted, invalid endpoints, isolation
# ---------------------------------------------------------------------------


def test_s3_sts_static_region_virtual_hosted_and_invalid_endpoints(
    clean_local: tuple[CloudHttpHarness, IcebergRestHttpHarness, IcebergRestHttpHarness, str],
) -> None:
    cloud, catalog, _ice, remote = clean_local
    ns = "s3_variants"

    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark.sql(f"CREATE NAMESPACE sail.{ns}").collect()

        # 1. STS with explicit non-default region (`eu-west-1`) + path-style=true.
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="test-bucket",
                key_prefix=f"warehouse/{ns}/t_sts",
                s3_access_key_id="ASIA-EU",
                s3_session_token="tok-eu",
                s3_region="eu-west-1",
            )
        )
        catalog.set_table_vend(
            ns,
            "t_sts",
            VendSpec(
                storage_credentials=[
                    _s3_cred(
                        "{location}",
                        "ASIA-EU",
                        session_tok="tok-eu",
                        endpoint=cloud.endpoint,
                        region="eu-west-1",
                        path_style="true",
                        expires_ms=_future_ms(),
                    )
                ]
            ),
        )
        spark.sql(f"CREATE TABLE sail.{ns}.t_sts (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO sail.{ns}.t_sts VALUES (1), (2)").collect()
        assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_sts ORDER BY id").collect()] == [1, 2]
        sts_reqs = [r for r in cloud.requests() if r.key.startswith(f"warehouse/{ns}/t_sts/")]
        assert sts_reqs
        assert all(
            r.auth.s3_access_key_id == "ASIA-EU"
            and r.auth.s3_session_token == "tok-eu"
            and r.auth.s3_region == "eu-west-1"
            for r in sts_reqs
        )

        # 2. Static S3 credentials (no session token) + IP-literal endpoint with path-style=false falls back to path-style.
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="test-bucket",
                key_prefix=f"warehouse/{ns}/t_static",
                s3_access_key_id="AKIA-STATIC",
            )
        )
        catalog.set_table_vend(
            ns,
            "t_static",
            VendSpec(
                storage_credentials=[
                    _s3_cred(
                        "{location}",
                        "AKIA-STATIC",
                        session_tok=None,
                        endpoint=cloud.endpoint,
                        region="us-west-2",
                        path_style="false",
                    )
                ]
            ),
        )
        spark.sql(f"CREATE TABLE sail.{ns}.t_static (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO sail.{ns}.t_static VALUES (10)").collect()
        assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_static").collect()] == [10]
        static_reqs = [r for r in cloud.requests() if r.key.startswith(f"warehouse/{ns}/t_static/")]
        assert static_reqs
        assert all(
            r.auth.s3_access_key_id == "AKIA-STATIC"
            and r.auth.s3_session_token is None
            and r.host.startswith("127.0.0.1:")
            and r.raw_path.startswith("/test-bucket/")
            for r in static_reqs
        )

        # 3. RFC 6761 virtual-hosted custom endpoint (`http://localhost:<port>/` & pre-prefixed `MY-BUCKET.localhost`).
        if _supports_rfc6761_localhost("vh-bucket"):
            cloud.add_acl(
                CloudAclRule(
                    protocol="s3",
                    bucket="vh-bucket",
                    s3_access_key_id="ASIA-VH",
                    s3_session_token="tok-vh",
                    bucket_case_sensitive=False,
                )
            )
            for tbl, ep in [
                ("t_vh_domain", f"http://localhost:{cloud.port}/"),
                ("t_vh_prefixed", f"http://VH-BUCKET.localhost:{cloud.port}/"),
            ]:
                catalog.set_table_vend(
                    ns,
                    tbl,
                    VendSpec(
                        storage_credentials=[
                            _s3_cred(
                                "{location}",
                                "ASIA-VH",
                                session_tok="tok-vh",
                                endpoint=ep,
                                region="us-east-1",
                                path_style="false",
                                expires_ms=_future_ms(),
                            )
                        ]
                    ),
                )
                spark.sql(
                    f"CREATE TABLE sail.{ns}.{tbl} (id BIGINT) USING iceberg LOCATION 's3://vh-bucket/wh/{tbl}'"
                ).collect()
                spark.sql(f"INSERT INTO sail.{ns}.{tbl} VALUES (7)").collect()
                assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.{tbl}").collect()] == [7]
                vh_reqs = [r for r in cloud.requests() if r.key.startswith(f"wh/{tbl}/")]
                assert vh_reqs
                assert all(r.host.lower().startswith("vh-bucket.localhost:") for r in vh_reqs), [
                    r.host for r in vh_reqs
                ]
                assert all(not r.host.lower().startswith("vh-bucket.vh-bucket.") for r in vh_reqs)

        # 4. Invalid / userinfo / query / fragment / non-HTTP `s3.endpoint` fails closed without leaking secrets.
        for idx, bad_endpoint in enumerate(
            [
                "http://user:secret-pass@127.0.0.1:9000",
                "http://127.0.0.1:9000?session_tok=secret-pass",
                "http://127.0.0.1:9000#secret-pass",
                "ftp://127.0.0.1:9000",
                "not a url",
            ]
        ):
            tbl = f"t_bad_ep_{idx}"
            catalog.set_table_vend(
                ns,
                tbl,
                VendSpec(
                    storage_credentials=[
                        _s3_cred("{location}", "ASIA-BAD", endpoint=bad_endpoint, expires_ms=_future_ms())
                    ]
                ),
            )
            with pytest.raises(Exception) as exc_info:  # noqa: PT011
                spark.sql(f"CREATE TABLE sail.{ns}.{tbl} (id BIGINT) USING iceberg").collect()
            err_text = str(exc_info.value)
            assert "invalid s3.endpoint" in err_text.lower() or "endpoint" in err_text.lower(), err_text
            assert "secret-pass" not in err_text, err_text

        # 5. `s3.remote-signing-enabled` (including whitespace) suppresses vended credentials.
        catalog.set_table_vend(
            ns,
            "t_remote_sign",
            VendSpec(
                config={"s3.remote-signing-enabled": "  TRUE \n"},
                storage_credentials=[
                    _s3_cred("{location}", _DEFAULT_AK, session_tok=_DEFAULT_TOK, endpoint=cloud.endpoint)
                ],
            ),
        )
        spark.sql(f"CREATE TABLE sail.{ns}.t_remote_sign (id BIGINT) USING iceberg").collect()
        fresh = sessions.create()
        with pytest.raises(Exception):  # noqa: B017, PT011
            fresh.sql(f"INSERT INTO sail.{ns}.t_remote_sign VALUES (1)").collect()

        # 6. Precedence & secret-layer isolation:
        #    (a) `storage-credentials` outranks invalid `LoadTableResult.config`.
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="test-bucket",
                key_prefix=f"warehouse/{ns}/t_prec",
                s3_access_key_id="ASIA-SC-WINS",
                s3_session_token="tok-sc",
            )
        )
        catalog.set_table_vend(
            ns,
            "t_prec",
            VendSpec(
                config={
                    "s3.access-key-id": "ASIA-CFG-LOSES",
                    "s3.secret-access-key": "wrong-secret",
                    "s3.endpoint": cloud.endpoint,
                    "client.region": "us-east-1",
                    "s3.path-style-access": "true",
                },
                storage_credentials=[
                    _s3_cred("{location}", "ASIA-SC-WINS", session_tok="tok-sc", expires_ms=_future_ms())
                ],
            ),
        )
        spark.sql(f"CREATE TABLE sail.{ns}.t_prec (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO sail.{ns}.t_prec VALUES (42)").collect()
        assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_prec").collect()] == [42]

        #    (b) Partial secret in `storage-credentials` does NOT borrow secret from `config` -> fails against strict ACL.
        catalog.set_table_vend(
            ns,
            "t_partial",
            VendSpec(
                config={
                    "s3.secret-access-key": _DEFAULT_SK,
                    "s3.session-token": _DEFAULT_TOK,
                    "s3.endpoint": cloud.endpoint,
                },
                storage_credentials=[{"prefix": "{location}", "config": {"s3.access-key-id": "ASIA-ONLY-AK"}}],
            ),
        )
        spark.sql(f"CREATE TABLE sail.{ns}.t_partial (id BIGINT) USING iceberg").collect()
        fresh_partial = sessions.create()
        with pytest.raises(Exception):  # noqa: B017, PT011
            fresh_partial.sql(f"INSERT INTO sail.{ns}.t_partial VALUES (1)").collect()

        #    (c) Cross-cloud credential (GCS token for S3 table) never installs vended S3 credentials.
        catalog.set_table_vend(
            ns,
            "t_cross_cloud",
            VendSpec(storage_credentials=[{"prefix": "{location}", "config": {"gcs.oauth2.token": "wrong-cloud-tok"}}]),
        )
        spark.sql(f"CREATE TABLE sail.{ns}.t_cross_cloud (id BIGINT) USING iceberg").collect()
        fresh_cc = sessions.create()
        with pytest.raises(Exception):  # noqa: B017, PT011
            fresh_cc.sql(f"INSERT INTO sail.{ns}.t_cross_cloud VALUES (1)").collect()


def test_gcs_and_azure_vended_with_poisoned_ambient_env_and_uppercase_http() -> None:
    """Verify GCS, Azure ADLS/WASB, authority case, SAS %26/%3D, and uppercase HTTP:// ignore poisoned ambient env."""
    with CloudHttpHarness(strict_auth=True) as cloud:
        # Strict per-bucket & per-case ACLs.
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="upper-http-bucket",
                s3_access_key_id="ASIA-UPPER-HTTP",
                s3_session_token="tok-upper-http",
            )
        )
        cloud.add_acl(CloudAclRule(protocol="gcs", bucket="GcsUpper", gcs_bearer_token="gcs-tok-upper"))
        cloud.add_acl(CloudAclRule(protocol="gcs", bucket="gcslower", gcs_bearer_token="gcs-tok-lower"))
        cloud.add_acl(
            CloudAclRule(
                protocol="azure",
                bucket="AzUpper",
                azure_sas_required={
                    "sv": "2024-01-01",
                    "rscd": "attachment;filename=a&b.csv",
                    "sig": "a+b=",
                    "se": "2099",
                },
            )
        )
        cloud.add_acl(
            CloudAclRule(
                protocol="azure",
                bucket="azlower",
                azure_sas_required={"sv": "2024-01-01", "sig": "lowerSig="},
            )
        )
        cloud.add_acl(
            CloudAclRule(
                protocol="azure",
                bucket="wasbcont",
                azure_sas_required={"sv": "2024-01-01", "sig": "wasbSig="},
            )
        )

        # Static S3 creds in `/v1/config` defaults must NEVER install vended credentials when a table returns none.
        with IcebergRestHttpHarness(
            cloud,
            warehouse="s3://upper-http-bucket/wh",
            prefix="mc",
            defaults={
                "s3.access-key-id": "ASIA-STATIC-PROP",
                "s3.secret-access-key": "static-prop-secret",
                "s3.endpoint": cloud.endpoint,
            },
        ) as catalog:
            ns = "mc_ns"
            exp = str(_future_ms())
            # S3 with uppercase `HTTP://` overriding poisoned `AWS_ENDPOINT_URL` and `AWS_SKIP_SIGNATURE=true`.
            catalog.set_table_vend(
                ns,
                "t_upper_http",
                VendSpec(
                    storage_credentials=[
                        _s3_cred(
                            "{location}",
                            "ASIA-UPPER-HTTP",
                            session_tok="tok-upper-http",
                            endpoint=f"HTTP://127.0.0.1:{cloud.port}",
                            region="us-east-1",
                            path_style="true",
                            expires_ms=_future_ms(),
                        )
                    ]
                ),
            )
            # Table with NO vended creds (verifies static catalog props never vend).
            catalog.set_table_vend(ns, "t_static_props_only", VendSpec())
            # GCS uppercase vs lowercase authority + `gs://` & `gcs://` schemes.
            catalog.set_table_vend(
                ns,
                "t_gcs_upper",
                VendSpec(
                    storage_credentials=[
                        {
                            "prefix": "gs://GcsUpper/wh/t_gcs_upper",
                            "config": {"gcs.oauth2.token": "gcs-tok-upper", "gcs.oauth2.token-expires-at": exp},
                        }
                    ]
                ),
            )
            catalog.set_table_vend(
                ns,
                "t_gcs_lower",
                VendSpec(
                    storage_credentials=[
                        {
                            "prefix": "gcs://gcslower/wh/t_gcs_lower",
                            "config": {"gcs.oauth2.token": "gcs-tok-lower", "gcs.oauth2.token-expires-at": exp},
                        }
                    ]
                ),
            )
            # Azure ADLS: case-insensitive account suffix + `%26`/`%3D` encoded SAS + uppercase container.
            sas_encoded = "?sv=2024-01-01&rscd=attachment%3Bfilename%3Da%26b.csv&sig=a%2Bb%3D&se=2099"
            catalog.set_table_vend(
                ns,
                "t_az_upper",
                VendSpec(
                    storage_credentials=[
                        {
                            "prefix": "{location}",
                            "config": {
                                "adls.sas-token.myacct.dfs.core.windows.net": sas_encoded,
                                "adls.sas-token-expires-at-ms.MYACCT.DFS.CORE.WINDOWS.NET": exp,
                            },
                        }
                    ]
                ),
            )
            # Azure ADLS: short account name + lowercase container.
            catalog.set_table_vend(
                ns,
                "t_az_lower",
                VendSpec(
                    storage_credentials=[
                        {
                            "prefix": "{location}",
                            "config": {
                                "adls.sas-token.MYACCT": "?sv=2024-01-01&sig=lowerSig%3D",
                                "adls.sas-token-expires-at-ms.myacct": exp,
                            },
                        }
                    ]
                ),
            )
            # Azure WASB & WASBS.
            catalog.set_table_vend(
                ns,
                "t_wasb",
                VendSpec(
                    storage_credentials=[
                        {
                            "prefix": "{location}",
                            "config": {"adls.sas-token.wasbacct": "sv=2024-01-01&sig=wasbSig%3D"},
                        }
                    ]
                ),
            )
            catalog.set_table_vend(
                ns,
                "t_wasbs",
                VendSpec(
                    storage_credentials=[
                        {
                            "prefix": "{location}",
                            "config": {
                                "adls.sas-token.wasbacct.blob.core.windows.net": "?sv=2024-01-01&sig=wasbSig%3D"
                            },
                        }
                    ]
                ),
            )
            # Azure mismatched account & empty SAS must fail closed.
            catalog.set_table_vend(
                ns,
                "t_az_mismatch",
                VendSpec(
                    storage_credentials=[
                        {
                            "prefix": "{location}",
                            "config": {"adls.sas-token.otheracct": "?sv=2024-01-01&sig=lowerSig%3D"},
                        }
                    ]
                ),
            )
            catalog.set_table_vend(
                ns,
                "t_az_empty_sas",
                VendSpec(storage_credentials=[{"prefix": "{location}", "config": {"adls.sas-token.myacct": "?"}}]),
            )

            catalog_list = (
                f'[{{name="sail", type="iceberg-rest", uri="{catalog.uri}", access_delegation="vended-credentials"}}]'
            )
            with (
                isolated_spark_connect_server(
                    mode="local",
                    envs={
                        "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                        "SAIL_CATALOG__LIST": catalog_list,
                        # Poisoned ambient env across ALL 3 clouds to prove isolation.
                        "AWS_ENDPOINT_URL": "http://127.0.0.1:1",
                        "AWS_SKIP_SIGNATURE": "true",
                        "GOOGLE_BASE_URL": cloud.endpoint,
                        "GOOGLE_SERVICE_ACCOUNT_KEY": "/nonexistent/poison-sa.json",
                        "GOOGLE_SKIP_SIGNATURE": "true",
                        "AZURE_STORAGE_ENDPOINT": cloud.endpoint,
                        "AZURE_ALLOW_HTTP": "true",
                        "AZURE_STORAGE_ACCESS_KEY": "cG9pc29uLWtleQ==",
                        "AZURE_STORAGE_SAS_TOKEN": "sv=poison&sig=poison",
                        "AZURE_SKIP_SIGNATURE": "true",
                    },
                ) as server,
                spark_session_factory(server.remote) as sessions,
            ):
                spark = sessions.create()
                spark.sql(f"CREATE NAMESPACE sail.{ns}").collect()

                # Uppercase HTTP:// overrides poisoned AWS_ENDPOINT_URL + disables AWS_SKIP_SIGNATURE=true.
                spark.sql(f"CREATE TABLE sail.{ns}.t_upper_http (id BIGINT) USING iceberg").collect()
                spark.sql(f"INSERT INTO sail.{ns}.t_upper_http VALUES (1), (2)").collect()
                assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_upper_http ORDER BY id").collect()] == [
                    1,
                    2,
                ]
                s3_reqs = [r for r in cloud.requests() if r.protocol == "s3" and r.bucket == "upper-http-bucket"]
                assert s3_reqs
                assert all(r.auth.s3_access_key_id == "ASIA-UPPER-HTTP" for r in s3_reqs)

                # Static catalog props never vend.
                spark.sql(f"CREATE TABLE sail.{ns}.t_static_props_only (id BIGINT) USING iceberg").collect()
                with pytest.raises(Exception):  # noqa: B017, PT011
                    spark.sql(f"SELECT id FROM sail.{ns}.t_static_props_only").collect()

                # GCS uppercase vs lowercase + gs:// and gcs:// schemes + multipart Parquet writes.
                spark.sql(
                    f"CREATE TABLE sail.{ns}.t_gcs_upper (id BIGINT) USING iceberg LOCATION 'gs://GcsUpper/wh/t_gcs_upper'"
                ).collect()
                spark.sql(
                    f"CREATE TABLE sail.{ns}.t_gcs_lower (id BIGINT) USING iceberg LOCATION 'gcs://gcslower/wh/t_gcs_lower'"
                ).collect()
                spark.sql(f"INSERT INTO sail.{ns}.t_gcs_upper VALUES (10)").collect()
                spark.sql(f"INSERT INTO sail.{ns}.t_gcs_lower VALUES (20)").collect()
                assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_gcs_upper").collect()] == [10]
                assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_gcs_lower").collect()] == [20]
                gcs_upper_reqs = [r for r in cloud.requests() if r.protocol == "gcs" and r.bucket == "GcsUpper"]
                gcs_lower_reqs = [r for r in cloud.requests() if r.protocol == "gcs" and r.bucket == "gcslower"]
                assert gcs_upper_reqs
                assert all(r.auth.gcs_bearer_token == "gcs-tok-upper" for r in gcs_upper_reqs)
                assert gcs_lower_reqs
                assert all(r.auth.gcs_bearer_token == "gcs-tok-lower" for r in gcs_lower_reqs)

                # Azure ADLS uppercase/lowercase container + SAS %26/%3D + WASB/WASBS multipart.
                spark.sql(
                    f"CREATE TABLE sail.{ns}.t_az_upper (id BIGINT) USING iceberg "
                    "LOCATION 'abfss://AzUpper@MyAcct.dfs.core.windows.net/wh/t_az_upper'"
                ).collect()
                spark.sql(
                    f"CREATE TABLE sail.{ns}.t_az_lower (id BIGINT) USING iceberg "
                    "LOCATION 'abfs://azlower@myacct.dfs.core.windows.net/wh/t_az_lower'"
                ).collect()
                spark.sql(
                    f"CREATE TABLE sail.{ns}.t_wasb (id BIGINT) USING iceberg "
                    "LOCATION 'wasb://wasbcont@wasbacct.blob.core.windows.net/wh/t_wasb'"
                ).collect()
                spark.sql(
                    f"CREATE TABLE sail.{ns}.t_wasbs (id BIGINT) USING iceberg "
                    "LOCATION 'wasbs://wasbcont@wasbacct.blob.core.windows.net/wh/t_wasbs'"
                ).collect()
                spark.sql(f"INSERT INTO sail.{ns}.t_az_upper VALUES (101)").collect()
                spark.sql(f"INSERT INTO sail.{ns}.t_az_lower VALUES (102)").collect()
                spark.sql(f"INSERT INTO sail.{ns}.t_wasb VALUES (103)").collect()
                spark.sql(f"INSERT INTO sail.{ns}.t_wasbs VALUES (104)").collect()
                assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_az_upper").collect()] == [101]
                assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_az_lower").collect()] == [102]
                assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_wasb").collect()] == [103]
                assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_wasbs").collect()] == [104]
                az_upper_reqs = [r for r in cloud.requests() if r.protocol == "azure" and r.bucket == "AzUpper"]
                assert az_upper_reqs
                assert all(
                    r.auth.azure_sas_dict().get("rscd") == "attachment;filename=a&b.csv"
                    and r.auth.azure_sas_dict().get("sig") == "a+b="
                    for r in az_upper_reqs
                )

                # Mismatched account & empty SAS fail closed against strict ACL.
                spark.sql(
                    f"CREATE TABLE sail.{ns}.t_az_mismatch (id BIGINT) USING iceberg "
                    "LOCATION 'abfss://azlower@myacct.dfs.core.windows.net/wh/t_az_mismatch'"
                ).collect()
                spark.sql(
                    f"CREATE TABLE sail.{ns}.t_az_empty_sas (id BIGINT) USING iceberg "
                    "LOCATION 'abfss://azlower@myacct.dfs.core.windows.net/wh/t_az_empty_sas'"
                ).collect()
                with pytest.raises(Exception):  # noqa: B017, PT011
                    spark.sql(f"SELECT id FROM sail.{ns}.t_az_mismatch").collect()
                with pytest.raises(Exception):  # noqa: B017, PT011
                    spark.sql(f"SELECT id FROM sail.{ns}.t_az_empty_sas").collect()


def test_s3_scheme_aliases_bucket_case_and_same_bucket_multipart() -> None:
    """Verify s3/s3a/s3n alias sharing, mixed-case S3 buckets, and vended + ambient multipart in the same bucket."""
    with CloudHttpHarness(strict_auth=True) as cloud:
        # Same bucket `shared-b`: `vended/` requires `ASIA-VENDED`, `ambient/` requires `AKIA-AMBIENT`.
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="shared-b",
                key_prefix="vended",
                s3_access_key_id="ASIA-VENDED",
                s3_session_token="tok-vended",
            )
        )
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="shared-b",
                key_prefix="ambient",
                s3_access_key_id="AKIA-AMBIENT",
            )
        )
        # Mixed-case S3 buckets isolated.
        cloud.add_acl(
            CloudAclRule(protocol="s3", bucket="CaseBucket", s3_access_key_id="ASIA-CASE-UP", s3_session_token="t-up")
        )
        cloud.add_acl(
            CloudAclRule(protocol="s3", bucket="casebucket", s3_access_key_id="ASIA-CASE-LO", s3_session_token="t-lo")
        )

        with IcebergRestHttpHarness(cloud, warehouse="s3://shared-b/vended", prefix="alias") as catalog:
            ns = "alias_ns"
            # Vended table under `s3://shared-b/vended/t_v` covered by an `s3a://` credential prefix!
            catalog.set_table_vend(
                ns,
                "t_vended",
                VendSpec(
                    storage_credentials=[
                        _s3_cred(
                            "s3a://shared-b/vended/t_vended",
                            "ASIA-VENDED",
                            session_tok="tok-vended",
                            endpoint=cloud.endpoint,
                            expires_ms=_future_ms(),
                        )
                    ]
                ),
            )
            # `s3n://` table covered by `s3://` credential prefix.
            catalog.set_table_vend(
                ns,
                "t_s3n",
                VendSpec(
                    storage_credentials=[
                        _s3_cred(
                            "s3://shared-b/vended/t_s3n",
                            "ASIA-VENDED",
                            session_tok="tok-vended",
                            endpoint=cloud.endpoint,
                            expires_ms=_future_ms(),
                        )
                    ]
                ),
            )
            # Non-vended table in the SAME bucket under `ambient/` (returns zero credentials -> uses ambient multipart!).
            catalog.set_table_vend(ns, "t_ambient", VendSpec())
            # Mixed-case buckets.
            catalog.set_table_vend(
                ns,
                "t_case_up",
                VendSpec(
                    storage_credentials=[
                        _s3_cred(
                            "s3://CaseBucket/wh/t_up",
                            "ASIA-CASE-UP",
                            session_tok="t-up",
                            endpoint=cloud.endpoint,
                            expires_ms=_future_ms(),
                        )
                    ]
                ),
            )
            catalog.set_table_vend(
                ns,
                "t_case_lo",
                VendSpec(
                    storage_credentials=[
                        _s3_cred(
                            "s3://casebucket/wh/t_lo",
                            "ASIA-CASE-LO",
                            session_tok="t-lo",
                            endpoint=cloud.endpoint,
                            expires_ms=_future_ms(),
                        )
                    ]
                ),
            )

            catalog_list = (
                f'[{{name="sail", type="iceberg-rest", uri="{catalog.uri}", access_delegation="vended-credentials"}}]'
            )
            with (
                isolated_spark_connect_server(
                    mode="local",
                    envs={
                        "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                        "SAIL_CATALOG__LIST": catalog_list,
                        "AWS_ACCESS_KEY_ID": "AKIA-AMBIENT",
                        "AWS_SECRET_ACCESS_KEY": "ambient-secret",
                        "AWS_REGION": "us-east-1",
                        "AWS_ENDPOINT_URL": cloud.endpoint,
                        "AWS_ALLOW_HTTP": "true",
                        "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
                    },
                ) as server,
                spark_session_factory(server.remote) as sessions,
            ):
                spark = sessions.create()
                spark.sql(f"CREATE NAMESPACE sail.{ns}").collect()
                spark.sql(
                    f"CREATE TABLE sail.{ns}.t_vended (id BIGINT) USING iceberg LOCATION 's3://shared-b/vended/t_vended'"
                ).collect()
                spark.sql(
                    f"CREATE TABLE sail.{ns}.t_s3n (id BIGINT) USING iceberg LOCATION 's3n://shared-b/vended/t_s3n'"
                ).collect()
                spark.sql(
                    f"CREATE TABLE sail.{ns}.t_ambient (id BIGINT) USING iceberg LOCATION 's3://shared-b/ambient/t_ambient'"
                ).collect()
                spark.sql(
                    f"CREATE TABLE sail.{ns}.t_case_up (id BIGINT) USING iceberg LOCATION 's3://CaseBucket/wh/t_up'"
                ).collect()
                spark.sql(
                    f"CREATE TABLE sail.{ns}.t_case_lo (id BIGINT) USING iceberg LOCATION 's3://casebucket/wh/t_lo'"
                ).collect()

                spark.sql(f"INSERT INTO sail.{ns}.t_vended VALUES (1)").collect()
                spark.sql(f"INSERT INTO sail.{ns}.t_s3n VALUES (2)").collect()
                spark.sql(f"INSERT INTO sail.{ns}.t_ambient VALUES (3)").collect()
                spark.sql(f"INSERT INTO sail.{ns}.t_case_up VALUES (4)").collect()
                spark.sql(f"INSERT INTO sail.{ns}.t_case_lo VALUES (5)").collect()

                assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_vended").collect()] == [1]
                assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_s3n").collect()] == [2]
                assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_ambient").collect()] == [3]
                assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_case_up").collect()] == [4]
                assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_case_lo").collect()] == [5]

                vended_reqs = [r for r in cloud.requests() if r.bucket == "shared-b" and r.key.startswith("vended/")]
                ambient_reqs = [r for r in cloud.requests() if r.bucket == "shared-b" and r.key.startswith("ambient/")]
                assert vended_reqs
                assert all(r.auth.s3_access_key_id == "ASIA-VENDED" for r in vended_reqs)
                assert ambient_reqs
                assert all(r.auth.s3_access_key_id == "AKIA-AMBIENT" for r in ambient_reqs)


# ---------------------------------------------------------------------------
# Group B: Multi-prefix, clamping, special paths, traversal, bucket-root list & delete_stream
# ---------------------------------------------------------------------------


def test_multi_prefix_clamping_special_paths_traversal_and_bucket_root(
    clean_local: tuple[CloudHttpHarness, IcebergRestHttpHarness, IcebergRestHttpHarness, str],
) -> None:
    cloud, catalog, _ice, remote = clean_local
    ns = "paths_ns"

    # Multi-prefix ACLs: root/metadata gets `ASIA-META`, external data path gets `ASIA-DATA`.
    cloud.add_acl(
        CloudAclRule(
            protocol="s3",
            bucket="test-bucket",
            key_prefix="multi/root",
            s3_access_key_id="ASIA-META",
            s3_session_token="tok-meta",
        )
    )
    cloud.add_acl(
        CloudAclRule(
            protocol="s3",
            bucket="test-bucket",
            key_prefix="ext-data",
            s3_access_key_id="ASIA-DATA",
            s3_session_token="tok-data",
        )
    )
    # Bucket-root ACL.
    cloud.add_acl(
        CloudAclRule(
            protocol="s3",
            bucket="root-bucket",
            s3_access_key_id="ASIA-ROOT",
            s3_session_token="tok-root",
        )
    )
    # Distinct ACLs for raw space, `%20`, `%2520`, UTF-8, and subprefix alignment.
    for prefix, ak in [
        ("special/my table", "ASIA-SP-RAW"),
        ("special/my%20table", "ASIA-SP-PCT20"),
        ("special/my%2520table", "ASIA-SP-PCT2520"),
        ("special/café_tbl", "ASIA-SP-UTF8"),
        ("special/aligned table", "ASIA-SP-ALIGN-META"),
        ("special/aligned table/data", "ASIA-SP-ALIGN-DATA"),
    ]:
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="test-bucket",
                key_prefix=prefix,
                s3_access_key_id=ak,
                s3_session_token=f"tok-{ak}",
            )
        )

    # Multi-prefix table: broad invalid ancestor + exact valid metadata & external data prefixes.
    catalog.set_table_vend(
        ns,
        "t_multi",
        VendSpec(
            storage_credentials=[
                _s3_cred("s3://test-bucket/multi", "ASIA-INVALID-ANCESTOR", session_tok="bad", endpoint=cloud.endpoint),
                _s3_cred("s3://test-bucket/multi/root", "ASIA-META", session_tok="tok-meta", endpoint=cloud.endpoint),
                _s3_cred("s3://test-bucket/ext-data", "ASIA-DATA", session_tok="tok-data", endpoint=cloud.endpoint),
            ]
        ),
    )
    # Broad credential clamping (`s3://` scheme-only credential clamps to table root AND `write.data.path`).
    catalog.set_table_vend(
        ns,
        "t_clamped",
        VendSpec(
            storage_credentials=[
                _s3_cred("s3", _DEFAULT_AK, session_tok=_DEFAULT_TOK, endpoint=cloud.endpoint, expires_ms=_future_ms())
            ]
        ),
    )
    # Traversal / unsafe prefix rejection: malicious prefixes must NEVER be installed.
    catalog.set_table_vend(
        ns,
        "t_safe_only",
        VendSpec(
            storage_credentials=[
                _s3_cred("{location}", _DEFAULT_AK, session_tok=_DEFAULT_TOK, endpoint=cloud.endpoint),
                _s3_cred(
                    "s3://test-bucket/warehouse/../escaped",
                    _DEFAULT_AK,
                    session_tok=_DEFAULT_TOK,
                    endpoint=cloud.endpoint,
                ),
                _s3_cred(
                    "s3://test-bucket/warehouse/%2e%2e/escaped",
                    _DEFAULT_AK,
                    session_tok=_DEFAULT_TOK,
                    endpoint=cloud.endpoint,
                ),
                _s3_cred(
                    "s3://test-bucket/warehouse/a//b", _DEFAULT_AK, session_tok=_DEFAULT_TOK, endpoint=cloud.endpoint
                ),
                _s3_cred(
                    "s3://test-bucket/warehouse/q?x=1", _DEFAULT_AK, session_tok=_DEFAULT_TOK, endpoint=cloud.endpoint
                ),
                _s3_cred(
                    "s3://test-bucket/warehouse/f#frag", _DEFAULT_AK, session_tok=_DEFAULT_TOK, endpoint=cloud.endpoint
                ),
                _s3_cred(
                    "s3://test-bucket/warehouse/a\\b", _DEFAULT_AK, session_tok=_DEFAULT_TOK, endpoint=cloud.endpoint
                ),
                _s3_cred("s3://forbidden-bucket/", _DEFAULT_AK, session_tok=_DEFAULT_TOK, endpoint=cloud.endpoint),
                _s3_cred("file:///tmp/evil", _DEFAULT_AK, session_tok=_DEFAULT_TOK, endpoint=cloud.endpoint),
            ]
        ),
    )
    # Special paths.
    catalog.set_table_vend(
        ns,
        "t_sp_raw",
        VendSpec(
            storage_credentials=[
                _s3_cred(
                    "s3://test-bucket/special/my table",
                    "ASIA-SP-RAW",
                    session_tok="tok-ASIA-SP-RAW",
                    endpoint=cloud.endpoint,
                ),
                _s3_cred(
                    "s3://test-bucket/special/my%20table", "ASIA-WRONG", session_tok="bad", endpoint=cloud.endpoint
                ),
            ]
        ),
    )
    catalog.set_table_vend(
        ns,
        "t_sp_pct20",
        VendSpec(
            storage_credentials=[
                _s3_cred(
                    "s3://test-bucket/special/my%20table",
                    "ASIA-SP-PCT20",
                    session_tok="tok-ASIA-SP-PCT20",
                    endpoint=cloud.endpoint,
                ),
                _s3_cred("s3://test-bucket/special/my table", "ASIA-WRONG", session_tok="bad", endpoint=cloud.endpoint),
            ]
        ),
    )
    catalog.set_table_vend(
        ns,
        "t_sp_pct2520",
        VendSpec(
            storage_credentials=[
                _s3_cred(
                    "s3://test-bucket/special/my%2520table",
                    "ASIA-SP-PCT2520",
                    session_tok="tok-ASIA-SP-PCT2520",
                    endpoint=cloud.endpoint,
                )
            ]
        ),
    )
    catalog.set_table_vend(
        ns,
        "t_sp_utf8",
        VendSpec(
            storage_credentials=[
                _s3_cred(
                    "s3://test-bucket/special/café_tbl",
                    "ASIA-SP-UTF8",
                    session_tok="tok-ASIA-SP-UTF8",
                    endpoint=cloud.endpoint,
                )
            ]
        ),
    )
    catalog.set_table_vend(
        ns,
        "t_sp_aligned",
        VendSpec(
            storage_credentials=[
                _s3_cred(
                    "s3://test-bucket/special/aligned table",
                    "ASIA-SP-ALIGN-META",
                    session_tok="tok-ASIA-SP-ALIGN-META",
                    endpoint=cloud.endpoint,
                ),
                _s3_cred(
                    "s3://test-bucket/special/aligned%20table/data",
                    "ASIA-SP-ALIGN-DATA",
                    session_tok="tok-ASIA-SP-ALIGN-DATA",
                    endpoint=cloud.endpoint,
                ),
            ]
        ),
    )
    # Bucket-root table (`s3://root-bucket/`).
    catalog.set_table_vend(
        ns,
        "t_bucket_root",
        VendSpec(
            storage_credentials=[
                _s3_cred("s3://root-bucket/", "ASIA-ROOT", session_tok="tok-root", endpoint=cloud.endpoint)
            ]
        ),
    )

    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark.sql(f"CREATE NAMESPACE sail.{ns}").collect()

        # 1. Multi-prefix + branch + `expire_snapshots` (exercises multi-prefix `delete_stream`!).
        spark.sql(
            f"CREATE TABLE sail.{ns}.t_multi (id BIGINT) USING iceberg "
            "LOCATION 's3://test-bucket/multi/root' "
            "TBLPROPERTIES ('write.data.path'='s3://test-bucket/ext-data')"
        ).collect()
        spark.sql(f"INSERT INTO sail.{ns}.t_multi VALUES (1)").collect()
        spark.sql(f"INSERT OVERWRITE sail.{ns}.t_multi VALUES (2)").collect()

        fresh_br = sessions.create()
        fresh_br.sql(f"ALTER TABLE sail.{ns}.t_multi CREATE BRANCH ext_br").collect()
        fresh_br.sql(f"INSERT INTO sail.{ns}.t_multi VALUES (3)").collect()
        assert [r.id for r in fresh_br.sql(f"SELECT id FROM sail.{ns}.t_multi ORDER BY id").collect()] == [2, 3]

        # Drop branch & expire older snapshots to drive `delete_stream` across both prefixes!
        fresh_br.sql(f"ALTER TABLE sail.{ns}.t_multi DROP BRANCH ext_br").collect()
        cloud.clear_requests()
        fresh_br.sql(
            f"CALL sail.system.expire_snapshots(table => '{ns}.t_multi', "
            "older_than => TIMESTAMP '2099-01-01 00:00:00', retain_last => 1)"
        ).collect()
        del_reqs = [r for r in cloud.requests() if r.method == "DELETE" or (r.method == "POST" and "delete" in r.query)]
        assert del_reqs, "expected expire_snapshots to issue S3 deletes via delete_stream"
        # Verify external data prefix used `ASIA-DATA` and metadata prefix used `ASIA-META`.
        assert any(r.auth.s3_access_key_id == "ASIA-DATA" for r in del_reqs)

        # 2. Broad scheme-only credential clamps to table location (sibling prefix stays 403!).
        cloud.put_object("test-bucket", "sibling_forbidden/probe.json", b'{"x":1}\n')
        spark.sql(
            f"CREATE TABLE sail.{ns}.t_clamped (id BIGINT) USING iceberg LOCATION 's3://test-bucket/clamped/t1'"
        ).collect()
        spark.sql(f"INSERT INTO sail.{ns}.t_clamped VALUES (9)").collect()
        assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_clamped").collect()] == [9]
        _assert_s3_probe_denied(spark, "s3://test-bucket/sibling_forbidden/probe.json")

        # 3. Malicious traversal / empty-segment / disjoint bucket-root prefixes are NEVER installed.
        cloud.put_object("test-bucket", "escaped/probe.json", b'{"x":1}\n')
        cloud.put_object("forbidden-bucket", "probe.json", b'{"x":1}\n')
        spark.sql(f"CREATE TABLE sail.{ns}.t_safe_only (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO sail.{ns}.t_safe_only VALUES (1)").collect()
        _assert_s3_probe_denied(spark, "s3://test-bucket/escaped/probe.json")
        _assert_s3_probe_denied(spark, "s3://forbidden-bucket/probe.json")

        # 4. Raw space vs `%20` vs `%2520` vs UTF-8 vs `%20`-subprefix alignment.
        for tbl, loc, val, expected_ak in [
            ("t_sp_raw", "s3://test-bucket/special/my table", 11, "ASIA-SP-RAW"),
            ("t_sp_pct20", "s3://test-bucket/special/my%20table", 12, "ASIA-SP-PCT20"),
            ("t_sp_pct2520", "s3://test-bucket/special/my%2520table", 13, "ASIA-SP-PCT2520"),
            ("t_sp_utf8", "s3://test-bucket/special/café_tbl", 14, "ASIA-SP-UTF8"),
        ]:
            spark.sql(f"CREATE TABLE sail.{ns}.{tbl} (id BIGINT) USING iceberg LOCATION '{loc}'").collect()
            spark.sql(f"INSERT INTO sail.{ns}.{tbl} VALUES ({val})").collect()
            assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.{tbl}").collect()] == [val]
            assert any(r.auth.s3_access_key_id == expected_ak for r in cloud.requests())

        spark.sql(
            f"CREATE TABLE sail.{ns}.t_sp_aligned (id BIGINT) USING iceberg "
            "LOCATION 's3://test-bucket/special/aligned table'"
        ).collect()
        spark.sql(f"INSERT INTO sail.{ns}.t_sp_aligned VALUES (15)").collect()
        assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_sp_aligned").collect()] == [15]
        assert any(
            r.key.startswith("special/aligned table/data/") and r.auth.s3_access_key_id == "ASIA-SP-ALIGN-DATA"
            for r in cloud.requests()
        )

        # 5. Bucket-root table (`s3://root-bucket/`) + directory listing exercises root-prefix `list(None)`/`Path::ROOT`.
        cloud.put_object("root-bucket", "root_probe.json", b'{"root_ok":1}\n')
        spark.sql(
            f"CREATE TABLE sail.{ns}.t_bucket_root (id BIGINT) USING iceberg LOCATION 's3://root-bucket/'"
        ).collect()
        spark.sql(f"INSERT INTO sail.{ns}.t_bucket_root VALUES (77)").collect()
        assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_bucket_root").collect()] == [77]
        cloud.clear_requests()
        assert (
            spark.read.option("pathGlobFilter", "root_probe.json").json("s3://root-bucket/").collect()[0].root_ok == 1
        )
        assert any(
            r.bucket == "root-bucket" and r.list_prefix == "" and r.auth.s3_access_key_id == "ASIA-ROOT"
            for r in cloud.requests()
        )


# ---------------------------------------------------------------------------
# Group C: Refresh, fallback, access delegation, HTTP errors, secret redaction
# ---------------------------------------------------------------------------


def test_refresh_fallback_access_delegation_errors_and_secret_redaction() -> None:
    """Cover /credentials refresh modes, fallback caching, HTTP error mapping, secret redaction, and delegation precedence."""
    with CloudHttpHarness(strict_auth=True) as cloud:
        for ak in ("ASIA-INIT", "ASIA-REF-1", "ASIA-REF-2", "ASIA-DELEG"):
            cloud.add_acl(
                CloudAclRule(protocol="s3", bucket="ref-bucket", s3_access_key_id=ak, s3_session_token=f"tok-{ak}")
            )

        def _make_stamped_resolver(
            *,
            omit_endpoint_on_refresh: bool = False,
            refresh_via_load_table: bool = False,
            ttl_ms: int = 900,
        ):
            state: dict[str, Any] = {"stamped_exp": None, "lt_calls": 0, "ref_calls": 0}

            def _resolve(loc: str, _call_idx: int, *, is_refresh: bool) -> tuple[dict[str, str], list[dict[str, Any]]]:
                if is_refresh:
                    state["ref_calls"] += 1
                    ak = "ASIA-REF-1" if state["ref_calls"] == 1 else "ASIA-REF-2"
                    return (
                        {},
                        [
                            _s3_cred(
                                loc,
                                ak,
                                session_tok=f"tok-{ak}",
                                endpoint=None if omit_endpoint_on_refresh else cloud.endpoint,
                                region=None if omit_endpoint_on_refresh else "us-east-1",
                                path_style=None if omit_endpoint_on_refresh else "true",
                                expires_ms=_future_ms(),
                            )
                        ],
                    )
                state["lt_calls"] += 1
                if state["stamped_exp"] is None:
                    state["stamped_exp"] = _future_ms(ttl_ms)
                # Calls 1 (install) & 2 (re-plan after expiry) emit the same stamped expiry so
                # `VendedCredentialProvider` sees an expired credential and invokes `fetch`.
                if state["lt_calls"] <= 2 or not refresh_via_load_table:
                    return (
                        {"s3.endpoint": cloud.endpoint, "client.region": "us-east-1", "s3.path-style-access": "true"},
                        [
                            _s3_cred(
                                loc,
                                "ASIA-INIT",
                                session_tok="tok-ASIA-INIT",
                                endpoint=None if omit_endpoint_on_refresh else cloud.endpoint,
                                region=None if omit_endpoint_on_refresh else "us-east-1",
                                path_style=None if omit_endpoint_on_refresh else "true",
                                expires_ms=state["stamped_exp"],
                            )
                        ],
                    )
                # Call >= 3 is the fallback `loadTable` invoked by `fetch` -> return fresh credential.
                return (
                    {"s3.endpoint": cloud.endpoint, "client.region": "us-east-1", "s3.path-style-access": "true"},
                    [
                        _s3_cred(
                            loc,
                            "ASIA-REF-1",
                            session_tok="tok-ASIA-REF-1",
                            endpoint=cloud.endpoint,
                            expires_ms=_future_ms(),
                        )
                    ],
                )

            return _resolve, state

        omitted_endpoints = [e for e in DEFAULT_ENDPOINTS if e != LOAD_CREDENTIALS_ENDPOINT]
        long_init_vend = VendSpec(
            resolver=lambda loc, _i, **_kw: (
                {},
                [
                    _s3_cred(
                        loc,
                        "ASIA-INIT",
                        session_tok="tok-ASIA-INIT",
                        endpoint=cloud.endpoint,
                        expires_ms=_future_ms(),
                    )
                ],
            )
        )
        with (
            IcebergRestHttpHarness(
                cloud,
                warehouse="s3://ref-bucket/adv",
                prefix="adv",
                default_vend=long_init_vend,
            ) as cat_adv,
            IcebergRestHttpHarness(
                cloud,
                warehouse="s3://ref-bucket/omit",
                prefix="omit",
                endpoints=omitted_endpoints,
                default_vend=long_init_vend,
            ) as cat_omit,
            IcebergRestHttpHarness(
                cloud,
                warehouse="s3://ref-bucket/c405",
                prefix="c405",
                endpoints=None,
                default_vend=long_init_vend,
            ) as cat_405,
            IcebergRestHttpHarness(
                cloud,
                warehouse="s3://ref-bucket/deleg_client",
                prefix="dc",
                defaults={"header.X-Iceberg-Access-Delegation": "none"},
                default_vend=VendSpec(
                    storage_credentials=[
                        _s3_cred("{location}", "ASIA-DELEG", session_tok="tok-ASIA-DELEG", endpoint=cloud.endpoint)
                    ]
                ),
            ) as cat_deleg_client,
            IcebergRestHttpHarness(
                cloud,
                warehouse="s3://ref-bucket/deleg_override",
                prefix="do",
                overrides={"header.x-iceberg-access-delegation": "none"},
                default_vend=VendSpec(
                    storage_credentials=[
                        _s3_cred("{location}", "ASIA-DELEG", session_tok="tok-ASIA-DELEG", endpoint=cloud.endpoint)
                    ]
                ),
            ) as cat_deleg_override,
        ):
            cat_405.add_fault(
                CatalogFaultRule(
                    predicate=lambda req: req.path.endswith("/credentials"),
                    status=405,
                    body={"error": {"message": "unsupported", "type": "UnsupportedOperationException", "code": 405}},
                    remaining=None,
                )
            )
            cat_405.endpoints = None

            catalog_list = (
                f'[{{name="adv", type="iceberg-rest", uri="{cat_adv.uri}", access_delegation="vended-credentials"}},'
                f'{{name="omit", type="iceberg-rest", uri="{cat_omit.uri}", access_delegation="vended-credentials"}},'
                f'{{name="c405", type="iceberg-rest", uri="{cat_405.uri}", access_delegation="vended-credentials"}},'
                f'{{name="dc", type="iceberg-rest", uri="{cat_deleg_client.uri}", access_delegation="vended-credentials"}},'
                f'{{name="dov", type="iceberg-rest", uri="{cat_deleg_override.uri}", access_delegation="vended-credentials"}}]'
            )
            with (
                isolated_spark_connect_server(
                    mode="local",
                    envs={
                        "SAIL_CATALOG__DEFAULT_CATALOG": "adv",
                        "SAIL_CATALOG__LIST": catalog_list,
                    },
                ) as server,
                spark_session_factory(server.remote) as sessions,
            ):
                spark = sessions.create()
                for cat_name in ("adv", "omit", "c405", "dc", "dov"):
                    spark.sql(f"CREATE NAMESPACE {cat_name}.ns1").collect()
                spark.sql("CREATE NAMESPACE adv.other_ns").collect()

                # 1. Zero extra `/credentials` calls on normal Provided & NotProvided reads/writes.
                spark.sql("CREATE TABLE adv.ns1.t_zero (id BIGINT) USING iceberg").collect()
                spark.sql("INSERT INTO adv.ns1.t_zero VALUES (1)").collect()
                cat_adv.clear_requests()
                assert [r.id for r in spark.sql("SELECT id FROM adv.ns1.t_zero").collect()] == [1]
                assert [r.id for r in spark.sql("SELECT id FROM adv.ns1.t_zero").collect()] == [1]
                assert not [r for r in cat_adv.requests() if r.path.endswith("/credentials")]

                # 2. Advertised `/credentials` refresh preserves `s3_defaults` even when `/credentials` omits endpoint,
                #    AND still refreshes the original table after `USE adv.other_ns`!
                spark.sql("USE adv.ns1").collect()
                spark.sql("CREATE TABLE t_ref (id BIGINT) USING iceberg").collect()
                spark.sql("INSERT INTO t_ref VALUES (1)").collect()
                ref_resolver, _ = _make_stamped_resolver(omit_endpoint_on_refresh=True)
                cat_adv.set_table_vend("ns1", "t_ref", VendSpec(resolver=ref_resolver))
                fresh = sessions.create()
                fresh.sql("USE adv.ns1").collect()
                assert [r.id for r in fresh.sql("SELECT id FROM t_ref").collect()] == [1]
                fresh.sql("USE adv.other_ns").collect()
                time.sleep(1.05)
                cat_adv.clear_requests()
                cloud.clear_requests()
                assert [r.id for r in fresh.sql("SELECT id FROM adv.ns1.t_ref").collect()] == [1]
                cred_hits = [r for r in cat_adv.requests() if r.path.endswith("/ns1/tables/t_ref/credentials")]
                assert len(cred_hits) == 1
                assert any(r.auth.s3_access_key_id == "ASIA-REF-1" for r in cloud.requests())

                # 3. Empty `storage-credentials: []` on `/credentials` falls back cleanly to `loadTable`.
                spark.sql("CREATE TABLE adv.ns1.t_empty_fb (id BIGINT) USING iceberg").collect()
                spark.sql("INSERT INTO adv.ns1.t_empty_fb VALUES (2)").collect()
                empty_resolver, _ = _make_stamped_resolver(refresh_via_load_table=True)
                cat_adv.set_table_vend("ns1", "t_empty_fb", VendSpec(resolver=empty_resolver))
                cat_adv.add_fault(
                    CatalogFaultRule(
                        predicate=lambda req: req.path.endswith("/ns1/tables/t_empty_fb/credentials"),
                        status=200,
                        body={"storage-credentials": []},
                        remaining=1,
                    )
                )
                f_empty = sessions.create()
                assert [r.id for r in f_empty.sql("SELECT id FROM adv.ns1.t_empty_fb").collect()] == [2]
                time.sleep(1.05)
                cat_adv.clear_requests()
                assert [r.id for r in f_empty.sql("SELECT id FROM adv.ns1.t_empty_fb").collect()] == [2]
                assert any(r.path.endswith("/ns1/tables/t_empty_fb/credentials") for r in cat_adv.requests())
                lt_hits = [
                    r for r in cat_adv.requests() if r.method == "GET" and r.path.endswith("/ns1/tables/t_empty_fb")
                ]
                assert len(lt_hits) == 2

                # 4. `/credentials` 404 `NoSuchTableException` propagates WITHOUT falling back to `loadTable`.
                spark.sql("CREATE TABLE adv.ns1.t_ref_404 (id BIGINT) USING iceberg").collect()
                spark.sql("INSERT INTO adv.ns1.t_ref_404 VALUES (3)").collect()
                r404_resolver, _ = _make_stamped_resolver()
                cat_adv.set_table_vend("ns1", "t_ref_404", VendSpec(resolver=r404_resolver))
                f_404 = sessions.create()
                assert [r.id for r in f_404.sql("SELECT id FROM adv.ns1.t_ref_404").collect()] == [3]
                cat_adv.add_fault(
                    CatalogFaultRule(
                        predicate=lambda req: req.path.endswith("/ns1/tables/t_ref_404/credentials"),
                        status=404,
                        body={"error": {"message": "Table gone", "type": "NoSuchTableException", "code": 404}},
                        remaining=1,
                    )
                )
                time.sleep(1.05)
                cat_adv.clear_requests()
                with pytest.raises(Exception, match=r"(?i)not found|no such|gone"):
                    f_404.sql("SELECT id FROM adv.ns1.t_ref_404").collect()
                # Only 1 loadTable (initial planning), ZERO fallback loadTable after 404 /credentials!
                lt_404 = [
                    r for r in cat_adv.requests() if r.method == "GET" and r.path.endswith("/ns1/tables/t_ref_404")
                ]
                assert len(lt_404) == 1

                # 5. Omitted from `endpoints` -> 0 `/credentials` calls, refreshes via `loadTable`.
                spark.sql("CREATE TABLE omit.ns1.t_omit (id BIGINT) USING iceberg").collect()
                spark.sql("INSERT INTO omit.ns1.t_omit VALUES (5)").collect()
                omit_resolver, _ = _make_stamped_resolver(refresh_via_load_table=True)
                cat_omit.set_table_vend("ns1", "t_omit", VendSpec(resolver=omit_resolver))
                f_omit = sessions.create()
                assert [r.id for r in f_omit.sql("SELECT id FROM omit.ns1.t_omit").collect()] == [5]
                time.sleep(1.05)
                cat_omit.clear_requests()
                assert [r.id for r in f_omit.sql("SELECT id FROM omit.ns1.t_omit").collect()] == [5]
                assert not any(r.path.endswith("/credentials") for r in cat_omit.requests())

                # 6. 405 on `/credentials` caches fallback (at most 1 `/credentials` attempt across 2 tables).
                spark.sql("CREATE TABLE c405.ns1.t_405_a (id BIGINT) USING iceberg").collect()
                spark.sql("INSERT INTO c405.ns1.t_405_a VALUES (6)").collect()
                spark.sql("CREATE TABLE c405.ns1.t_405_b (id BIGINT) USING iceberg").collect()
                spark.sql("INSERT INTO c405.ns1.t_405_b VALUES (7)").collect()
                r405_a, _ = _make_stamped_resolver(refresh_via_load_table=True)
                r405_b, _ = _make_stamped_resolver(refresh_via_load_table=True)
                cat_405.set_table_vend("ns1", "t_405_a", VendSpec(resolver=r405_a))
                cat_405.set_table_vend("ns1", "t_405_b", VendSpec(resolver=r405_b))
                f_405 = sessions.create()
                assert [r.id for r in f_405.sql("SELECT id FROM c405.ns1.t_405_a").collect()] == [6]
                assert [r.id for r in f_405.sql("SELECT id FROM c405.ns1.t_405_b").collect()] == [7]
                cat_405.clear_requests()
                time.sleep(1.05)
                assert [r.id for r in f_405.sql("SELECT id FROM c405.ns1.t_405_a").collect()] == [6]
                assert [r.id for r in f_405.sql("SELECT id FROM c405.ns1.t_405_b").collect()] == [7]
                c405_hits = [r for r in cat_405.requests() if r.path.endswith("/credentials")]
                assert len(c405_hits) == 1

                # 7. Access-delegation precedence: client beats `defaults` (`dc`), `overrides` beats client (`dov`).
                spark.sql("CREATE TABLE dc.ns1.t_dc (id BIGINT) USING iceberg").collect()
                spark.sql("INSERT INTO dc.ns1.t_dc VALUES (7)").collect()
                assert [r.id for r in spark.sql("SELECT id FROM dc.ns1.t_dc").collect()] == [7]
                assert any(
                    r.headers.get(ACCESS_DELEGATION_HEADER) == "vended-credentials" for r in cat_deleg_client.requests()
                )
                spark.sql("CREATE TABLE dov.ns1.t_dov (id BIGINT) USING iceberg").collect()
                assert all(
                    ACCESS_DELEGATION_HEADER not in r.headers
                    for r in cat_deleg_override.requests()
                    if "/tables" in r.path
                )

                # 8. HTTP error mapping (401/403/429 on loadTable, 409 on create/stage-create, 405/501/400 on stage-create).
                for status, err_type in [
                    (401, "NotAuthorizedException"),
                    (403, "ForbiddenException"),
                    (429, "ServiceUnavailableException"),
                ]:
                    cat_adv.add_fault(
                        CatalogFaultRule(
                            predicate=lambda req: req.method == "GET" and req.path.endswith("/ns1/tables/t_err"),
                            status=status,
                            body={"error": {"message": f"status-{status}", "type": err_type, "code": status}},
                            remaining=None,
                        )
                    )
                    try:
                        with pytest.raises(
                            Exception, match=rf"(?i)status-{status}|{status}|unauthorized|forbidden|rate"
                        ):
                            spark.sql("SELECT * FROM adv.ns1.t_err").collect()
                    finally:
                        cat_adv.clear_faults()

                # Duplicate CREATE TABLE 409 -> AlreadyExists.
                with pytest.raises(Exception, match=r"(?i)already exists"):
                    spark.sql("CREATE TABLE adv.ns1.t_zero (id BIGINT) USING iceberg").collect()

                # Staged CTAS 409 conflict -> AlreadyExists.
                cat_adv.add_fault(
                    CatalogFaultRule(
                        predicate=lambda req: req.method == "POST" and req.path.endswith("/ns1/tables"),
                        status=409,
                        body={"error": {"message": "stage-409", "type": "AlreadyExistsException", "code": 409}},
                        remaining=1,
                    )
                )
                with pytest.raises(Exception, match=r"(?i)already exists"):
                    spark.sql("CREATE TABLE adv.ns1.t_stage_409 USING iceberg AS SELECT 1 AS id").collect()

                # Staged CREATE OR REPLACE 405 / 501 / 400 UnsupportedOperationException ->
                # maps directly to `CatalogError::UnsupportedCapability`.
                for idx, (status, err_type) in enumerate(
                    [
                        (405, "UnsupportedOperationException"),
                        (501, "UnsupportedOperationException"),
                        (400, "UnsupportedOperationException"),
                    ]
                ):
                    tbl = f"t_stage_unsup_{status}_{idx}"
                    cat_adv.clear_requests()
                    cat_adv.add_fault(
                        CatalogFaultRule(
                            predicate=lambda req: (
                                req.method == "POST"
                                and req.path.endswith("/ns1/tables")
                                and bool((req.json_body or {}).get("stage-create"))
                            ),
                            status=status,
                            body={"error": {"message": f"stage-{status}", "type": err_type, "code": status}},
                            remaining=1,
                        )
                    )
                    with pytest.raises(Exception, match=r"(?i)Staged Iceberg table creation is not supported"):
                        spark.sql(f"CREATE OR REPLACE TABLE adv.ns1.{tbl} USING iceberg AS SELECT 1 AS id").collect()

                # Staged CTAS 400 BadRequestException -> NOT UnsupportedCapability -> fails with "Failed to stage"!
                cat_adv.clear_requests()
                cat_adv.add_fault(
                    CatalogFaultRule(
                        predicate=lambda req: req.method == "POST" and req.path.endswith("/ns1/tables"),
                        status=400,
                        body={"error": {"message": "stage-400-bad", "type": "BadRequestException", "code": 400}},
                        remaining=1,
                    )
                )
                with pytest.raises(Exception, match=r"(?i)Failed to stage Iceberg table"):
                    spark.sql("CREATE TABLE adv.ns1.t_stage_400_bad USING iceberg AS SELECT 1 AS id").collect()
                post_bad = [r for r in cat_adv.requests() if r.method == "POST" and r.path.endswith("/ns1/tables")]
                assert len(post_bad) == 1

                # 9. Malformed-200 JSON secret-body redaction on loadTable, /credentials, and register_table.
                canary = "SUPER-SECRET-CANARY-987654"
                bad_body = f'{{"not-valid-load-table": "{canary}"}}'.encode()
                cat_adv.add_fault(
                    CatalogFaultRule(
                        predicate=lambda req: req.method == "GET" and req.path.endswith("/ns1/tables/t_malformed"),
                        status=200,
                        body=bad_body,
                        remaining=1,
                    )
                )
                with pytest.raises(Exception) as exc_lt:  # noqa: PT011
                    spark.sql("SELECT * FROM adv.ns1.t_malformed").collect()
                assert canary not in str(exc_lt.value)

                spark.sql("CREATE TABLE adv.ns1.t_mal_cred (id BIGINT) USING iceberg").collect()
                spark.sql("INSERT INTO adv.ns1.t_mal_cred VALUES (1)").collect()
                mal_resolver, _ = _make_stamped_resolver()
                cat_adv.set_table_vend("ns1", "t_mal_cred", VendSpec(resolver=mal_resolver))
                f_mal = sessions.create()
                assert [r.id for r in f_mal.sql("SELECT id FROM adv.ns1.t_mal_cred").collect()] == [1]
                cat_adv.add_fault(
                    CatalogFaultRule(
                        predicate=lambda req: req.path.endswith("/ns1/tables/t_mal_cred/credentials"),
                        status=200,
                        body=bad_body,
                        remaining=1,
                    )
                )
                time.sleep(1.05)
                with pytest.raises(Exception) as exc_cred:  # noqa: PT011
                    f_mal.sql("SELECT id FROM adv.ns1.t_mal_cred").collect()
                assert canary not in str(exc_cred.value)

                cat_adv.add_fault(
                    CatalogFaultRule(
                        predicate=lambda req: req.method == "POST" and req.path.endswith("/ns1/register"),
                        status=200,
                        body=bad_body,
                        remaining=1,
                    )
                )
                with pytest.raises(Exception) as exc_reg:  # noqa: PT011
                    spark.sql(
                        "CALL adv.system.register_table("
                        "table => 'adv.ns1.t_reg_bad', "
                        "metadata_file => 's3://ref-bucket/adv/ns1/t_zero/metadata/v0.json')"
                    ).collect()
                assert canary not in str(exc_reg.value)

                # 10. Catalog returning an already-expired credential fails cleanly without leaking secrets.
                cat_adv.set_table_vend(
                    "ns1",
                    "t_expired",
                    VendSpec(
                        storage_credentials=[
                            _s3_cred(
                                "{location}",
                                "ASIA-EXPIRED-KEY",
                                sk="EXPIRED-SECRET-CANARY",
                                session_tok="EXPIRED-TOKEN-CANARY",
                                endpoint=cloud.endpoint,
                                expires_ms=1_000,
                            )
                        ]
                    ),
                )
                spark.sql("CREATE TABLE adv.ns1.t_expired (id BIGINT) USING iceberg").collect()
                cat_adv.add_fault(
                    CatalogFaultRule(
                        predicate=lambda req: req.path.endswith("/ns1/tables/t_expired/credentials"),
                        status=200,
                        body={
                            "storage-credentials": [
                                _s3_cred(
                                    "s3://ref-bucket/adv/ns1/t_expired",
                                    "ASIA-EXPIRED-KEY",
                                    sk="EXPIRED-SECRET-CANARY",
                                    session_tok="EXPIRED-TOKEN-CANARY",
                                    endpoint=cloud.endpoint,
                                    expires_ms=1_000,
                                )
                            ]
                        },
                        remaining=None,
                    )
                )
                f_exp = sessions.create()
                with pytest.raises(Exception) as exc_exp:  # noqa: PT011
                    f_exp.sql("SELECT id FROM adv.ns1.t_expired").collect()
                msg_exp = str(exc_exp.value)
                assert "expired" in msg_exp.lower(), msg_exp
                for leaked in ("EXPIRED-SECRET-CANARY", "EXPIRED-TOKEN-CANARY"):
                    assert leaked not in msg_exp, msg_exp


def test_staged_raii_cleanup_owner_generation_barrier_and_eviction(
    clean_local: tuple[CloudHttpHarness, IcebergRestHttpHarness, IcebergRestHttpHarness, str],
) -> None:
    """Cover staged CTAS RAII cleanup, OwnerGeneration barrier, case-sensitivity, and cross-catalog rename/cascade."""
    cloud, catalog, ice_cat, remote = clean_local
    ns = "raii_ns"

    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark.sql(f"CREATE NAMESPACE sail.{ns}").collect()
        spark.sql("CREATE NAMESPACE ice.db1").collect()
        spark.sql("CREATE NAMESPACE ice.db2").collect()
        spark.sql("CREATE NAMESPACE sail.db1").collect()

        # 1. Completed staged CTAS evicts temporary staging credentials via RAII.
        spark.sql(f"CREATE TABLE sail.{ns}.ctas_ok USING iceberg AS SELECT 1 AS id").collect()
        loc_ok = catalog.table_metadata(ns, "ctas_ok")["location"]
        b, k = parse_storage_uri(f"{loc_ok}/probe.json")
        cloud.put_object(b, k, b'{"p":1}\n')
        _assert_s3_probe_denied(spark, f"{loc_ok}/probe.json")

        # 2. Failed staged CTAS commit (500) evicts staging credentials via RAII.
        catalog.add_fault(
            CatalogFaultRule(
                predicate=lambda req: req.method == "POST" and req.path.endswith(f"/{ns}/tables/ctas_fail"),
                status=500,
                body={"error": {"message": "injected commit failure", "type": "InternalServerError", "code": 500}},
                remaining=1,
            )
        )
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql(
                f"CREATE TABLE sail.{ns}.ctas_fail USING iceberg "
                f"LOCATION 's3://test-bucket/warehouse/{ns}/ctas_fail' AS SELECT 1 AS id"
            ).collect()
        cloud.put_object("test-bucket", f"warehouse/{ns}/ctas_fail/probe.json", b'{"p":1}\n')
        _assert_s3_probe_denied(spark, f"s3://test-bucket/warehouse/{ns}/ctas_fail/probe.json")

        # 3. Failed staged CTAS physical planning (`write.format.default=avro`) + unexecuted `EXPLAIN` evict staging creds.
        with pytest.raises(Exception, match=r"(?i)avro"):
            spark.sql(
                f"CREATE TABLE sail.{ns}.ctas_plan_fail USING iceberg "
                f"LOCATION 's3://test-bucket/warehouse/{ns}/ctas_plan_fail' "
                "TBLPROPERTIES ('write.format.default'='avro') AS SELECT 1 AS id"
            ).collect()
        cloud.put_object("test-bucket", f"warehouse/{ns}/ctas_plan_fail/probe.json", b'{"p":1}\n')
        _assert_s3_probe_denied(spark, f"s3://test-bucket/warehouse/{ns}/ctas_plan_fail/probe.json")

        spark.sql(
            f"EXPLAIN CREATE TABLE sail.{ns}.ctas_explain USING iceberg "
            f"LOCATION 's3://test-bucket/warehouse/{ns}/ctas_explain' AS SELECT 1 AS id"
        ).collect()
        cloud.put_object("test-bucket", f"warehouse/{ns}/ctas_explain/probe.json", b'{"p":1}\n')
        _assert_s3_probe_denied(spark, f"s3://test-bucket/warehouse/{ns}/ctas_explain/probe.json")

        # 4. Failed REPLACE on existing table does NOT evict existing table's routes.
        spark.sql(f"CREATE TABLE sail.{ns}.existing_t (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO sail.{ns}.existing_t VALUES (10)").collect()
        loc_ex = catalog.table_metadata(ns, "existing_t")["location"]
        bx, kx = parse_storage_uri(f"{loc_ex}/probe.json")
        cloud.put_object(bx, kx, b'{"ok":true}\n')
        assert spark.read.json(f"{loc_ex}/probe.json").collect()[0].ok is True
        with pytest.raises(Exception, match=r"(?i)avro"):
            spark.sql(
                f"REPLACE TABLE sail.{ns}.existing_t USING iceberg "
                "TBLPROPERTIES ('write.format.default'='avro') AS SELECT 20 AS id"
            ).collect()
        assert spark.read.json(f"{loc_ex}/probe.json").collect()[0].ok is True

        # 5. Deterministic OwnerGeneration barrier: stale staged CTAS cleanup must NOT evict newer install!
        gen_loc = f"s3://test-bucket/warehouse/{ns}/gen_race"
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="test-bucket",
                key_prefix=f"warehouse/{ns}/gen_race",
                s3_access_key_id="ASIA-GEN2",
                s3_session_token="tok-gen2",
            )
        )
        barrier = cloud.add_barrier(
            lambda r: r.method in ("PUT", "POST") and r.key.startswith(f"warehouse/{ns}/gen_race/data/"),
            remaining=1,
        )
        stale_error: list[BaseException] = []

        def _run_stale_ctas() -> None:
            try:
                spark.sql(
                    f"CREATE TABLE sail.{ns}.gen_race USING iceberg LOCATION '{gen_loc}' AS SELECT 1 AS id"
                ).collect()
            except BaseException as exc:  # noqa: BLE001
                stale_error.append(exc)

        t_stale = threading.Thread(target=_run_stale_ctas, daemon=True)
        t_stale.start()
        assert barrier.entered.wait(timeout=15.0), "expected stale CTAS to reach S3 write barrier"

        # While stale CTAS is paused mid-write, install a newer generation on the SAME session!
        catalog.set_table_vend(
            ns,
            "gen_race",
            VendSpec(
                storage_credentials=[
                    _s3_cred(
                        gen_loc, "ASIA-GEN2", session_tok="tok-gen2", endpoint=cloud.endpoint, expires_ms=_future_ms()
                    )
                ]
            ),
        )
        spark.sql(f"CREATE TABLE sail.{ns}.gen_race (id BIGINT) USING iceberg LOCATION '{gen_loc}'").collect()
        spark.sql(f"INSERT INTO sail.{ns}.gen_race VALUES (99)").collect()

        # Release stale CTAS -> its `assert-create` commit fails 409 and drops its stale cleanup handle.
        barrier.release.set()
        t_stale.join(timeout=15.0)
        assert stale_error, "expected stale CTAS commit to fail with 409 conflict"

        # Newer generation's route (`ASIA-GEN2`) MUST still be installed in the session!
        cloud.put_object("test-bucket", f"warehouse/{ns}/gen_race/probe_gen2.json", b'{"gen":2}\n')
        assert spark.read.json(f"{gen_loc}/probe_gen2.json").collect()[0].gen == 2

        # 6. Case-sensitive `items_cs` vs `ITEMS_CS` coexistence and independent eviction.
        spark.sql(f"CREATE TABLE sail.{ns}.items_cs (id BIGINT) USING iceberg").collect()
        spark.sql(f"CREATE TABLE sail.{ns}.ITEMS_CS (id BIGINT) USING iceberg").collect()
        spark.sql(f"INSERT INTO sail.{ns}.items_cs VALUES (1)").collect()
        spark.sql(f"INSERT INTO sail.{ns}.ITEMS_CS VALUES (2)").collect()
        loc_lo = catalog.table_metadata(ns, "items_cs")["location"]
        loc_hi = catalog.table_metadata(ns, "ITEMS_CS")["location"]
        for loc in (loc_lo, loc_hi):
            bp, kp = parse_storage_uri(f"{loc}/probe.json")
            cloud.put_object(bp, kp, b'{"ok":1}\n')
        spark.sql(f"DROP TABLE sail.{ns}.items_cs").collect()
        _assert_s3_probe_denied(spark, f"{loc_lo}/probe.json")
        assert spark.read.json(f"{loc_hi}/probe.json").collect()[0].ok == 1

        # 7. Cross-catalog 1/2/3-part relative RENAME TABLE & DROP NAMESPACE CASCADE eviction.
        spark.sql("CREATE TABLE sail.db1.t_keep (id BIGINT) USING iceberg").collect()
        spark.sql("INSERT INTO sail.db1.t_keep VALUES (1)").collect()
        keep_loc = catalog.table_metadata("db1", "t_keep")["location"]
        bk, kk = parse_storage_uri(f"{keep_loc}/probe.json")
        cloud.put_object(bk, kk, b'{"keep":1}\n')

        spark.sql("CREATE TABLE ice.db1.t_mov (id BIGINT) USING iceberg").collect()
        spark.sql("INSERT INTO ice.db1.t_mov VALUES (2)").collect()
        mov_loc = ice_cat.table_metadata("db1", "t_mov")["location"]
        bm, km = parse_storage_uri(f"{mov_loc}/probe.json")
        cloud.put_object(bm, km, b'{"mov":1}\n')

        # 1-part relative rename in `ice.db1` (current catalog is still `sail`!).
        spark.sql("ALTER TABLE ice.db1.t_mov RENAME TO t_mov2").collect()
        _assert_s3_probe_denied(spark, f"{mov_loc}/probe.json")
        # Reload under new name, then 2-part relative rename across namespaces, then CASCADE drop!
        assert [r.id for r in spark.sql("SELECT id FROM ice.db1.t_mov2").collect()] == [2]
        spark.sql("ALTER TABLE ice.db1.t_mov2 RENAME TO db2.t_mov3").collect()
        _assert_s3_probe_denied(spark, f"{mov_loc}/probe.json")
        assert [r.id for r in spark.sql("SELECT id FROM ice.db2.t_mov3").collect()] == [2]
        spark.sql("DROP NAMESPACE ice.db2 CASCADE").collect()
        _assert_s3_probe_denied(spark, f"{mov_loc}/probe.json")
        # Sibling catalog `sail.db1.t_keep` was untouched!
        assert spark.read.json(f"{keep_loc}/probe.json").collect()[0].keep == 1


# ---------------------------------------------------------------------------
# Group D: `local-cluster` multi-cloud, 2-session isolation, shadowed owners, rotation
# ---------------------------------------------------------------------------


def test_local_cluster_multicloud_isolation_rotation_and_shadowed_owners() -> None:
    """Exercise worker vended-store propagation across S3/GCS/Azure, 2-session isolation, shadowed owners, and rotation."""
    with CloudHttpHarness(strict_auth=True) as cloud:
        for ak in ("ASIA-CL-S3", "ASIA-SESS-A", "ASIA-SESS-B", "ASIA-OWN-1", "ASIA-OWN-2", "ASIA-ROT-1", "ASIA-ROT-2"):
            cloud.add_acl(
                CloudAclRule(protocol="s3", bucket="cluster-bucket", s3_access_key_id=ak, s3_session_token=f"tok-{ak}")
            )
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="cluster-bucket",
                key_prefix="mp_data",
                s3_access_key_id="ASIA-CL-EXT",
                s3_session_token="tok-ext",
            )
        )
        cloud.add_acl(CloudAclRule(protocol="gcs", bucket="cluster-gcs", gcs_bearer_token="cl-gcs-tok"))
        cloud.add_acl(
            CloudAclRule(
                protocol="azure",
                bucket="clusteraz",
                azure_sas_required={"sv": "2024-01-01", "sig": "clAzSig="},
            )
        )

        with IcebergRestHttpHarness(
            cloud,
            warehouse="s3://cluster-bucket/wh",
            prefix="cl",
            default_vend=VendSpec(
                storage_credentials=[
                    _s3_cred(
                        "{location}",
                        "ASIA-CL-S3",
                        session_tok="tok-ASIA-CL-S3",
                        endpoint=cloud.endpoint,
                        expires_ms=_future_ms(),
                    )
                ]
            ),
        ) as catalog:
            ns = "cl_ns"
            exp = str(_future_ms())
            catalog.set_table_vend(
                ns,
                "t_gcs",
                VendSpec(
                    storage_credentials=[
                        {
                            "prefix": "{location}",
                            "config": {"gcs.oauth2.token": "cl-gcs-tok", "gcs.oauth2.token-expires-at": exp},
                        }
                    ]
                ),
            )
            catalog.set_table_vend(
                ns,
                "t_az",
                VendSpec(
                    storage_credentials=[
                        {
                            "prefix": "{location}",
                            "config": {
                                "adls.sas-token.clacct.dfs.core.windows.net": "?sv=2024-01-01&sig=clAzSig%3D",
                                "adls.sas-token-expires-at-ms.clacct.dfs.core.windows.net": exp,
                            },
                        }
                    ]
                ),
            )
            # Multi-prefix on workers.
            catalog.set_table_vend(
                ns,
                "t_mp",
                VendSpec(
                    storage_credentials=[
                        _s3_cred(
                            "s3://cluster-bucket/wh/mp_root",
                            "ASIA-CL-S3",
                            session_tok="tok-ASIA-CL-S3",
                            endpoint=cloud.endpoint,
                        ),
                        _s3_cred(
                            "s3://cluster-bucket/mp_data", "ASIA-CL-EXT", session_tok="tok-ext", endpoint=cloud.endpoint
                        ),
                    ]
                ),
            )
            # Two-session isolation on exact same location via two tables pointing at the same S3 path.
            two_sess_loc = "s3://cluster-bucket/wh/two_sess_shared"
            catalog.set_table_vend(
                ns,
                "t_two_sess_a",
                VendSpec(
                    storage_credentials=[
                        _s3_cred(
                            two_sess_loc,
                            "ASIA-SESS-A",
                            session_tok="tok-ASIA-SESS-A",
                            endpoint=cloud.endpoint,
                            expires_ms=_future_ms(),
                        )
                    ]
                ),
            )
            catalog.set_table_vend(
                ns,
                "t_two_sess_b",
                VendSpec(
                    storage_credentials=[
                        _s3_cred(
                            two_sess_loc,
                            "ASIA-SESS-B",
                            session_tok="tok-ASIA-SESS-B",
                            endpoint=cloud.endpoint,
                            expires_ms=_future_ms(),
                        )
                    ]
                ),
            )

            # Shadowed-owner tables sharing the exact same location.
            shared_loc = "s3://cluster-bucket/wh/shared_owner_loc"
            catalog.set_table_vend(
                ns,
                "t_own_1",
                VendSpec(
                    storage_credentials=[
                        _s3_cred(
                            shared_loc,
                            "ASIA-OWN-1",
                            session_tok="tok-ASIA-OWN-1",
                            endpoint=cloud.endpoint,
                            expires_ms=_future_ms(),
                        )
                    ]
                ),
            )
            catalog.set_table_vend(
                ns,
                "t_own_2",
                VendSpec(
                    storage_credentials=[
                        _s3_cred(
                            shared_loc,
                            "ASIA-OWN-2",
                            session_tok="tok-ASIA-OWN-2",
                            endpoint=cloud.endpoint,
                            expires_ms=_future_ms(),
                        )
                    ]
                ),
            )

            # Endpoint-change fail-closed on refresh (stamped expiry so /credentials triggers on read #2).
            ep_state: dict[str, Any] = {"exp": None}

            def _ep_change_resolver(
                loc: str, _call_idx: int, *, is_refresh: bool
            ) -> tuple[dict[str, str], list[dict[str, Any]]]:
                if is_refresh:
                    return {}, [
                        _s3_cred(
                            loc,
                            "ASIA-ROT-2",
                            session_tok="tok-ASIA-ROT-2",
                            endpoint="http://127.0.0.1:1",
                            expires_ms=_future_ms(),
                        )
                    ]
                if ep_state["exp"] is None:
                    ep_state["exp"] = _future_ms(900)
                return {}, [
                    _s3_cred(
                        loc,
                        "ASIA-ROT-1",
                        session_tok="tok-ASIA-ROT-1",
                        endpoint=cloud.endpoint,
                        expires_ms=ep_state["exp"],
                    )
                ]

            catalog_list = (
                f'[{{name="sail", type="iceberg-rest", uri="{catalog.uri}", access_delegation="vended-credentials"}}]'
            )
            with (
                isolated_spark_connect_server(
                    mode="local-cluster",
                    envs={
                        "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                        "SAIL_CATALOG__LIST": catalog_list,
                        "SAIL_CLUSTER__WORKER_INITIAL_COUNT": "2",
                        "GOOGLE_BASE_URL": cloud.endpoint,
                        "AZURE_STORAGE_ENDPOINT": cloud.endpoint,
                        "AZURE_ALLOW_HTTP": "true",
                    },
                ) as server,
                spark_session_factory(server.remote) as sessions,
            ):
                spark = sessions.create()
                spark.sql(f"CREATE NAMESPACE sail.{ns}").collect()

                # 1. Multi-cloud S3 + GCS + Azure distributed worker writes & reads.
                spark.sql(f"CREATE TABLE sail.{ns}.t_s3 (id BIGINT) USING iceberg").collect()
                spark.sql(
                    f"CREATE TABLE sail.{ns}.t_gcs (id BIGINT) USING iceberg LOCATION 'gs://cluster-gcs/wh/t_gcs'"
                ).collect()
                spark.sql(
                    f"CREATE TABLE sail.{ns}.t_az (id BIGINT) USING iceberg "
                    "LOCATION 'abfss://clusteraz@clacct.dfs.core.windows.net/wh/t_az'"
                ).collect()
                spark.sql(f"INSERT INTO sail.{ns}.t_s3 VALUES (1), (2), (3), (4)").collect()
                spark.sql(f"INSERT INTO sail.{ns}.t_gcs VALUES (10), (20)").collect()
                spark.sql(f"INSERT INTO sail.{ns}.t_az VALUES (100), (200)").collect()
                assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_s3 ORDER BY id").collect()] == [1, 2, 3, 4]
                assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_gcs ORDER BY id").collect()] == [10, 20]
                assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_az ORDER BY id").collect()] == [100, 200]

                # 2. Multi-prefix table on workers (`write.data.path` out of table root in same bucket).
                spark.sql(
                    f"CREATE TABLE sail.{ns}.t_mp (id BIGINT) USING iceberg "
                    "LOCATION 's3://cluster-bucket/wh/mp_root' "
                    "TBLPROPERTIES ('write.data.path'='s3://cluster-bucket/mp_data')"
                ).collect()
                spark.sql(f"INSERT INTO sail.{ns}.t_mp VALUES (7), (8)").collect()
                assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.t_mp ORDER BY id").collect()] == [7, 8]
                assert any(
                    r.key.startswith("mp_data/") and r.auth.s3_access_key_id == "ASIA-CL-EXT" for r in cloud.requests()
                )

                # 3. Two-session isolation for the EXACT SAME S3 location on shared workers!
                spark.sql(
                    f"CREATE TABLE sail.{ns}.t_two_sess_a (id BIGINT) USING iceberg LOCATION '{two_sess_loc}'"
                ).collect()
                spark.sql(f"INSERT INTO sail.{ns}.t_two_sess_a VALUES (11), (22)").collect()
                two_meta = catalog.table_metadata_location(ns, "t_two_sess_a")
                assert two_meta is not None
                spark.sql(
                    f"CALL sail.system.register_table(table => 'sail.{ns}.t_two_sess_b', metadata_file => '{two_meta}')"
                ).collect()
                sess_a = sessions.create()
                sess_b = sessions.create()
                cloud.clear_requests()
                assert [r.id for r in sess_a.sql(f"SELECT id FROM sail.{ns}.t_two_sess_a ORDER BY id").collect()] == [
                    11,
                    22,
                ]
                a_keys = {r.auth.s3_access_key_id for r in cloud.requests() if "two_sess_shared/data/" in r.key}
                assert a_keys == {"ASIA-SESS-A"}, a_keys
                cloud.clear_requests()
                assert [r.id for r in sess_b.sql(f"SELECT id FROM sail.{ns}.t_two_sess_b ORDER BY id").collect()] == [
                    11,
                    22,
                ]
                b_keys = {r.auth.s3_access_key_id for r in cloud.requests() if "two_sess_shared/data/" in r.key}
                assert b_keys == {"ASIA-SESS-B"}, b_keys
                # Re-querying sess_a MUST still use `ASIA-SESS-A` (never clobbered by sess_b on shared workers!).
                cloud.clear_requests()
                assert [r.id for r in sess_a.sql(f"SELECT id FROM sail.{ns}.t_two_sess_a ORDER BY id").collect()] == [
                    11,
                    22,
                ]
                a_keys_after = {r.auth.s3_access_key_id for r in cloud.requests() if "two_sess_shared/data/" in r.key}
                assert a_keys_after == {"ASIA-SESS-A"}, a_keys_after

                # 4. Multi-owner shared prefix & shadowed-owner promotion on workers.
                spark.sql(f"CREATE TABLE sail.{ns}.t_own_1 (id BIGINT) USING iceberg LOCATION '{shared_loc}'").collect()
                spark.sql(f"INSERT INTO sail.{ns}.t_own_1 VALUES (55), (66)").collect()
                meta_loc = catalog.table_metadata_location(ns, "t_own_1")
                assert meta_loc is not None
                spark.sql(
                    f"CALL sail.system.register_table(table => 'sail.{ns}.t_own_2', metadata_file => '{meta_loc}')"
                ).collect()

                sh_sess = sessions.create()
                # Load owner 1 -> ASIA-OWN-1, then owner 2 -> ASIA-OWN-2 shadows owner 1.
                assert [r.id for r in sh_sess.sql(f"SELECT id FROM sail.{ns}.t_own_1 ORDER BY id").collect()] == [
                    55,
                    66,
                ]
                cloud.clear_requests()
                assert [r.id for r in sh_sess.sql(f"SELECT id FROM sail.{ns}.t_own_2 ORDER BY id").collect()] == [
                    55,
                    66,
                ]
                assert {r.auth.s3_access_key_id for r in cloud.requests() if "shared_owner_loc/data/" in r.key} == {
                    "ASIA-OWN-2"
                }
                # Reloading shadowed owner 1 promotes ASIA-OWN-1 back on workers!
                cloud.clear_requests()
                assert [r.id for r in sh_sess.sql(f"SELECT id FROM sail.{ns}.t_own_1 ORDER BY id").collect()] == [
                    55,
                    66,
                ]
                assert {r.auth.s3_access_key_id for r in cloud.requests() if "shared_owner_loc/data/" in r.key} == {
                    "ASIA-OWN-1"
                }
                # Dropping owner 1 leaves owner 2 (`ASIA-OWN-2`) active on workers!
                sh_sess.sql(f"DROP TABLE sail.{ns}.t_own_1").collect()
                cloud.clear_requests()
                assert [r.id for r in sh_sess.sql(f"SELECT id FROM sail.{ns}.t_own_2 ORDER BY id").collect()] == [
                    55,
                    66,
                ]
                assert {r.auth.s3_access_key_id for r in cloud.requests() if "shared_owner_loc/data/" in r.key} == {
                    "ASIA-OWN-2"
                }

                # 5. In-place AKID rotation on workers.
                spark.sql(f"CREATE TABLE sail.{ns}.t_rot (id BIGINT) USING iceberg").collect()
                spark.sql(f"INSERT INTO sail.{ns}.t_rot VALUES (88), (89)").collect()
                rot_sess = sessions.create()
                rot_ak = {"value": "ASIA-ROT-1"}
                catalog.set_table_vend(
                    ns,
                    "t_rot",
                    VendSpec(
                        resolver=lambda loc, _i, **_kw: (
                            {},
                            [
                                _s3_cred(
                                    loc,
                                    rot_ak["value"],
                                    session_tok=f"tok-{rot_ak['value']}",
                                    endpoint=cloud.endpoint,
                                    expires_ms=_future_ms(),
                                )
                            ],
                        )
                    ),
                )
                cloud.clear_requests()
                assert [r.id for r in rot_sess.sql(f"SELECT id FROM sail.{ns}.t_rot ORDER BY id").collect()] == [88, 89]
                assert {r.auth.s3_access_key_id for r in cloud.requests() if f"{ns}/t_rot/data/" in r.key} == {
                    "ASIA-ROT-1"
                }
                # Rotate AKID in-place (compatible endpoint) -> workers switch cleanly to ASIA-ROT-2.
                rot_ak["value"] = "ASIA-ROT-2"
                cloud.clear_requests()
                assert [r.id for r in rot_sess.sql(f"SELECT id FROM sail.{ns}.t_rot ORDER BY id").collect()] == [88, 89]
                assert {r.auth.s3_access_key_id for r in cloud.requests() if f"{ns}/t_rot/data/" in r.key} == {
                    "ASIA-ROT-2"
                }

                # 6. Endpoint-change fail-closed on refresh (rejects credentials for another storage).
                spark.sql(f"CREATE TABLE sail.{ns}.t_ep_change (id BIGINT) USING iceberg").collect()
                spark.sql(f"INSERT INTO sail.{ns}.t_ep_change VALUES (99), (100)").collect()
                ep_sess = sessions.create()
                ep_state["exp"] = None
                catalog.set_table_vend(ns, "t_ep_change", VendSpec(resolver=_ep_change_resolver))
                assert [r.id for r in ep_sess.sql(f"SELECT id FROM sail.{ns}.t_ep_change ORDER BY id").collect()] == [
                    99,
                    100,
                ]
                time.sleep(1.05)
                with pytest.raises(Exception, match=r"(?i)another storage|connect|refused|failed"):
                    ep_sess.sql(f"SELECT id FROM sail.{ns}.t_ep_change").collect()
