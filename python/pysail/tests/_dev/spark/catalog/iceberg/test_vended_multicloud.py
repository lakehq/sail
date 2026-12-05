# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

"""Multi-cloud real-Docker Iceberg REST vended credentials integration tests.

Exercises Sail against real Docker cloud-storage services and real
``apache/iceberg-rest-fixture:1.10.1`` (``ResolvingFileIO``):

- GCS (``fsouza/fake-gcs-server`` + ``gcs_bearer_proxy``): ``gs://`` and ``gcs://``
  with poisoned ``GOOGLE_SERVICE_ACCOUNT_KEY`` / ``GOOGLE_SKIP_SIGNATURE=true``, plus
  real case-sensitive bucket isolation on ``gcslower`` vs ``GcsUpper``.
- Azure (``mcr.microsoft.com/azure-storage/azurite``): ``abfss://``, ``abfs://``,
  ``wasbs://``, and ``wasb://`` with genuine HMAC-SHA256 SAS tokens (including
  ``rscd="attachment;filename=a&b.csv"``), case-insensitive account suffix keys,
  real container case isolation on ``azlower`` vs ``AzUpper``, and fail-closed
  mismatched-account / empty-SAS handling with poisoned ambient Azure env vars.
- Distributed multi-cloud (``local`` and ``local-cluster``): S3 (real Silo STS +
  audit webhook) + GCS + Azure reads and writes across worker processes.
"""

from __future__ import annotations

import time
import uuid
from typing import TYPE_CHECKING, Any
from urllib.parse import unquote

import pytest

from pysail.testing._dev.containers.cloud_storage import AZURITE_ACCOUNT
from pysail.testing._dev.containers.silo_sts import VENDED_ACCESS_DELEGATION
from pysail.testing._dev.isolated_server import SailMode, isolated_spark_connect_server
from pysail.testing.resources import resource
from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.iceberg._multicloud_helpers import MultiCloudStack, multicloud_iceberg_stack

if TYPE_CHECKING:
    from collections.abc import Generator

pytestmark = pytest.mark.timeout(600)


def _unique_name(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:8]}"


def _future_ms(delta_ms: int = 3_600_000) -> str:
    return str(int(time.time() * 1000) + delta_ms)


@pytest.fixture(scope="module")
@resource(name="iceberg-multicloud", weight=10)
def multicloud_stack() -> Generator[MultiCloudStack, None, None]:
    """Start Silo + fake-gcs-server + Azurite + Iceberg REST fixture for multi-cloud tests."""
    with multicloud_iceberg_stack(
        gcs_buckets=("gcsbkt", "gcslower"),
        azure_containers=("azcont", "wasbcont", "azlower"),
        with_silo=True,
        silo_bucket="icebergdata",
    ) as stack:
        yield stack


@pytest.fixture(scope="module")
def poisoned_local_remote(multicloud_stack: MultiCloudStack) -> Generator[str, None, None]:
    """Isolated local Sail server with poisoned ambient GCS/Azure env vars and zero AWS creds."""
    catalog_list = (
        f'[{{name="sail", type="iceberg-rest", uri="{multicloud_stack.catalog_proxy.url}", '
        f'access_delegation="{VENDED_ACCESS_DELEGATION}"}}]'
    )
    envs = {
        "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
        "SAIL_CATALOG__LIST": catalog_list,
        **multicloud_stack.poisoned_cloud_envs(),
    }
    with isolated_spark_connect_server(mode="local", envs=envs) as server:
        yield server.remote


def test_gcs_schemes_poisoned_env_and_bucket_case_isolation(
    multicloud_stack: MultiCloudStack,
    poisoned_local_remote: str,
) -> None:
    """Verify GCS ``gs://``/``gcs://`` under poisoned env and case-sensitive bucket isolation."""
    proxy = multicloud_stack.catalog_proxy
    gcs_proxy = multicloud_stack.gcs_proxy
    ns = _unique_name("mc_gcs")
    t_gs_name = _unique_name("t_gs")
    t_gcs_name = _unique_name("t_gcs")
    t_case_name = _unique_name("t_gcs_case")

    tok_gs = f"gcs-tok-gs-{uuid.uuid4().hex[:8]}"
    tok_gcs = f"gcs-tok-alias-{uuid.uuid4().hex[:8]}"
    tok_lower = f"gcs-tok-lower-{uuid.uuid4().hex[:8]}"
    decoy_upper = "decoy-upper-gcs-token-invalid"
    multicloud_stack.gcs_valid_tokens.update({tok_gs, tok_gcs, tok_lower})

    gs_loc = f"gs://gcsbkt/wh/{ns}/{t_gs_name}"
    gcs_loc = f"gcs://gcsbkt/wh/{ns}/{t_gcs_name}"
    lower_loc = f"gs://gcslower/wh/{ns}/{t_case_name}"
    upper_prefix = f"gs://GcsUpper/wh/{ns}/{t_case_name}"

    proxy.set_table_resolver(
        ns,
        t_gs_name,
        lambda _ns, _t, loc: [
            {"prefix": loc, "config": {"gcs.oauth2.token": tok_gs, "gcs.oauth2.token-expires-at": _future_ms()}}
        ],
    )
    proxy.set_table_resolver(
        ns,
        t_gcs_name,
        lambda _ns, _t, loc: [
            {"prefix": loc, "config": {"gcs.oauth2.token": tok_gcs, "gcs.oauth2.token-expires-at": _future_ms()}}
        ],
    )
    proxy.set_table_resolver(
        ns,
        t_case_name,
        lambda _ns, _t, loc: [
            {"prefix": loc, "config": {"gcs.oauth2.token": tok_lower, "gcs.oauth2.token-expires-at": _future_ms()}}
        ],
    )

    with spark_session_factory(poisoned_local_remote) as sessions:
        spark = sessions.create()
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS sail.{ns}").collect()
        try:
            # 2.3: gs:// and gcs:// succeed under poisoned GOOGLE_SERVICE_ACCOUNT_KEY + GOOGLE_SKIP_SIGNATURE=true.
            gcs_proxy.clear()
            spark.sql(f"CREATE TABLE sail.{ns}.{t_gs_name} (id BIGINT) USING iceberg LOCATION '{gs_loc}'").collect()
            spark.sql(f"INSERT INTO sail.{ns}.{t_gs_name} VALUES (10), (11)").collect()
            assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.{t_gs_name} ORDER BY id").collect()] == [10, 11]
            gs_recs = [r for r in gcs_proxy.records() if t_gs_name in unquote(r[1])]
            assert gs_recs, f"expected GCS proxy requests for {t_gs_name}, got {gcs_proxy.records()}"
            assert all(r[2] == tok_gs and 200 <= r[3] < 300 for r in gs_recs), gs_recs

            gcs_proxy.clear()
            spark.sql(f"CREATE TABLE sail.{ns}.{t_gcs_name} (id BIGINT) USING iceberg LOCATION '{gcs_loc}'").collect()
            spark.sql(f"INSERT INTO sail.{ns}.{t_gcs_name} VALUES (20), (21)").collect()
            assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.{t_gcs_name} ORDER BY id").collect()] == [20, 21]
            gcs_recs = [r for r in gcs_proxy.records() if t_gcs_name in unquote(r[1])]
            assert gcs_recs, f"expected GCS proxy requests for {t_gcs_name}, got {gcs_proxy.records()}"
            assert all(r[2] == tok_gcs and 200 <= r[3] < 300 for r in gcs_recs), gcs_recs

            # 2.4: Real Docker case isolation on lowercase bucket `gcslower`.
            spark.sql(
                f"CREATE TABLE sail.{ns}.{t_case_name} (id BIGINT) USING iceberg LOCATION '{lower_loc}'"
            ).collect()
            spark.sql(f"INSERT INTO sail.{ns}.{t_case_name} VALUES (100)").collect()

            # (i) Valid Bearer token vended ONLY for `gs://GcsUpper/...` MUST fail closed when reading `gs://gcslower/...`.
            proxy.set_table_resolver(
                ns,
                t_case_name,
                lambda _ns, _t, _loc: [
                    {
                        "prefix": upper_prefix,
                        "config": {"gcs.oauth2.token": tok_lower, "gcs.oauth2.token-expires-at": _future_ms()},
                    }
                ],
            )
            fresh_denied = sessions.create()
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh_denied.sql(f"SELECT id FROM sail.{ns}.{t_case_name}").collect()

            # (ii) Valid token for `gs://gcslower/...` + bogus decoy for `gs://GcsUpper/...` succeeds.
            proxy.set_table_resolver(
                ns,
                t_case_name,
                lambda _ns, _t, _loc: [
                    {
                        "prefix": upper_prefix,
                        "config": {"gcs.oauth2.token": decoy_upper, "gcs.oauth2.token-expires-at": _future_ms()},
                    },
                    {
                        "prefix": lower_loc,
                        "config": {"gcs.oauth2.token": tok_lower, "gcs.oauth2.token-expires-at": _future_ms()},
                    },
                ],
            )
            gcs_proxy.clear()
            fresh_ok = sessions.create()
            assert [r.id for r in fresh_ok.sql(f"SELECT id FROM sail.{ns}.{t_case_name}").collect()] == [100]
            fresh_ok.sql(f"INSERT INTO sail.{ns}.{t_case_name} VALUES (101)").collect()
            assert [r.id for r in fresh_ok.sql(f"SELECT id FROM sail.{ns}.{t_case_name} ORDER BY id").collect()] == [
                100,
                101,
            ]
            case_recs = [r for r in gcs_proxy.records() if t_case_name in unquote(r[1])]
            assert case_recs, f"expected GCS proxy requests for {t_case_name}, got {gcs_proxy.records()}"
            assert all(r[2] == tok_lower and 200 <= r[3] < 300 for r in case_recs), case_recs
        finally:
            for name in (t_gs_name, t_gcs_name, t_case_name):
                proxy.clear_table_resolver(ns, name)
            multicloud_stack.gcs_valid_tokens.difference_update({tok_gs, tok_gcs, tok_lower})
            spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE").collect()


def test_azure_adls_wasb_sas_encoding_case_isolation_and_fail_closed(
    multicloud_stack: MultiCloudStack,
    poisoned_local_remote: str,
) -> None:
    """Verify Azure ADLS/WASB SAS encoding, account suffix casing, container case isolation, and fail-closed errors."""
    proxy = multicloud_stack.catalog_proxy
    azurite = multicloud_stack.azurite
    ns = _unique_name("mc_az")

    t_abfs_full = _unique_name("t_abfs_full")
    t_abfs_short = _unique_name("t_abfs_short")
    t_az_case = _unique_name("t_az_case")
    t_wasb = _unique_name("t_wasb")
    t_wasbs = _unique_name("t_wasbs")
    t_mismatch = _unique_name("t_az_mismatch")
    t_empty = _unique_name("t_az_empty")

    # Genuine HMAC-SHA256 SAS tokens cryptographically validated by Azurite.
    sas_rscd_q = azurite.generate_container_sas(
        "azcont",
        rscd="attachment;filename=a&b.csv",
        leading_question=True,
    )
    assert "%26" in sas_rscd_q
    assert "%3D" in sas_rscd_q
    sas_azcont_q = azurite.generate_container_sas("azcont", leading_question=True)
    sas_azlower_q = azurite.generate_container_sas("azlower", leading_question=True)
    sas_wasb_no_q = azurite.generate_container_sas("wasbcont", leading_question=False)
    sas_wasbs_q = azurite.generate_container_sas("wasbcont", leading_question=True)
    assert not sas_wasb_no_q.startswith("?")
    assert sas_wasbs_q.startswith("?")

    abfs_full_loc = f"abfss://azcont@{AZURITE_ACCOUNT}.dfs.core.windows.net/wh/{ns}/{t_abfs_full}"
    abfs_short_loc = f"abfs://azcont@{AZURITE_ACCOUNT}.dfs.core.windows.net/wh/{ns}/{t_abfs_short}"
    az_lower_loc = f"abfs://azlower@{AZURITE_ACCOUNT}.dfs.core.windows.net/wh/{ns}/{t_az_case}"
    az_upper_prefix = f"abfs://AzUpper@{AZURITE_ACCOUNT}.dfs.core.windows.net/wh/{ns}/{t_az_case}"
    wasb_loc = f"wasb://wasbcont@{AZURITE_ACCOUNT}.blob.core.windows.net/wh/{ns}/{t_wasb}"
    wasbs_loc = f"wasbs://wasbcont@{AZURITE_ACCOUNT}.blob.core.windows.net/wh/{ns}/{t_wasbs}"
    mismatch_loc = f"abfss://azlower@{AZURITE_ACCOUNT}.dfs.core.windows.net/wh/{ns}/{t_mismatch}"
    empty_loc = f"abfss://azlower@{AZURITE_ACCOUNT}.dfs.core.windows.net/wh/{ns}/{t_empty}"

    # 2.5: Case-insensitive account suffix + rscd %26/%3D encoding + uppercase/lowercase expiry keys.
    proxy.set_table_resolver(
        ns,
        t_abfs_full,
        lambda _ns, _t, loc: [
            {
                "prefix": loc,
                "config": {
                    f"adls.sas-token.{AZURITE_ACCOUNT}.dfs.core.windows.net": sas_rscd_q,
                    f"adls.sas-token-expires-at-ms.{AZURITE_ACCOUNT.upper()}.DFS.CORE.WINDOWS.NET": _future_ms(),
                },
            }
        ],
    )
    proxy.set_table_resolver(
        ns,
        t_abfs_short,
        lambda _ns, _t, loc: [
            {
                "prefix": loc,
                "config": {
                    f"adls.sas-token.{AZURITE_ACCOUNT.upper()}": sas_azcont_q,
                    f"adls.sas-token-expires-at-ms.{AZURITE_ACCOUNT}": _future_ms(),
                },
            }
        ],
    )
    # 2.7: wasb:// (no leading ?) and wasbs:// (.blob.core.windows.net + leading ?).
    proxy.set_table_resolver(
        ns,
        t_wasb,
        lambda _ns, _t, loc: [
            {
                "prefix": loc,
                "config": {f"adls.sas-token.{AZURITE_ACCOUNT}": sas_wasb_no_q},
            }
        ],
    )
    proxy.set_table_resolver(
        ns,
        t_wasbs,
        lambda _ns, _t, loc: [
            {
                "prefix": loc,
                "config": {f"adls.sas-token.{AZURITE_ACCOUNT}.blob.core.windows.net": sas_wasbs_q},
            }
        ],
    )
    # Seed 2.6, 2.8 tables initially with valid azlower SAS so data files exist before fail-closed probes.
    for seed_tbl in (t_az_case, t_mismatch, t_empty):
        proxy.set_table_resolver(
            ns,
            seed_tbl,
            lambda _ns, _t, loc: [
                {
                    "prefix": loc,
                    "config": {
                        f"adls.sas-token.{AZURITE_ACCOUNT}.dfs.core.windows.net": sas_azlower_q,
                        f"adls.sas-token-expires-at-ms.{AZURITE_ACCOUNT}.dfs.core.windows.net": _future_ms(),
                    },
                }
            ],
        )

    with spark_session_factory(poisoned_local_remote) as sessions:
        spark = sessions.create()
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS sail.{ns}").collect()
        try:
            # 2.5 + 2.7: abfss (full host + rscd %26/%3D), abfs (short UPPER account), wasb (no ?), wasbs (.blob + ?).
            for tbl, loc, val in (
                (t_abfs_full, abfs_full_loc, 101),
                (t_abfs_short, abfs_short_loc, 102),
                (t_wasb, wasb_loc, 103),
                (t_wasbs, wasbs_loc, 104),
            ):
                spark.sql(f"CREATE TABLE sail.{ns}.{tbl} (id BIGINT) USING iceberg LOCATION '{loc}'").collect()
                spark.sql(f"INSERT INTO sail.{ns}.{tbl} VALUES ({val})").collect()
                assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.{tbl}").collect()] == [val]

            # 2.6: Real Docker container case isolation on lowercase `azlower`.
            spark.sql(
                f"CREATE TABLE sail.{ns}.{t_az_case} (id BIGINT) USING iceberg LOCATION '{az_lower_loc}'"
            ).collect()
            spark.sql(f"INSERT INTO sail.{ns}.{t_az_case} VALUES (200)").collect()

            # (i) Valid Azurite SAS vended ONLY for `abfs://AzUpper@...` MUST fail closed on `azlower`.
            proxy.set_table_resolver(
                ns,
                t_az_case,
                lambda _ns, _t, _loc: [
                    {
                        "prefix": az_upper_prefix,
                        "config": {
                            f"adls.sas-token.{AZURITE_ACCOUNT}.dfs.core.windows.net": sas_azlower_q,
                            f"adls.sas-token-expires-at-ms.{AZURITE_ACCOUNT}.dfs.core.windows.net": _future_ms(),
                        },
                    }
                ],
            )
            fresh_az_denied = sessions.create()
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh_az_denied.sql(f"SELECT id FROM sail.{ns}.{t_az_case}").collect()

            # (ii) Valid Azurite SAS for `azlower` + bogus decoy for `AzUpper` succeeds.
            proxy.set_table_resolver(
                ns,
                t_az_case,
                lambda _ns, _t, _loc: [
                    {
                        "prefix": az_upper_prefix,
                        "config": {
                            f"adls.sas-token.{AZURITE_ACCOUNT}.dfs.core.windows.net": "?sv=2021-08-06&sig=bogusdecoy%3D",
                        },
                    },
                    {
                        "prefix": az_lower_loc,
                        "config": {
                            f"adls.sas-token.{AZURITE_ACCOUNT}.dfs.core.windows.net": sas_azlower_q,
                            f"adls.sas-token-expires-at-ms.{AZURITE_ACCOUNT}.dfs.core.windows.net": _future_ms(),
                        },
                    },
                ],
            )
            fresh_az_ok = sessions.create()
            assert [r.id for r in fresh_az_ok.sql(f"SELECT id FROM sail.{ns}.{t_az_case}").collect()] == [200]
            fresh_az_ok.sql(f"INSERT INTO sail.{ns}.{t_az_case} VALUES (201)").collect()
            assert [r.id for r in fresh_az_ok.sql(f"SELECT id FROM sail.{ns}.{t_az_case} ORDER BY id").collect()] == [
                200,
                201,
            ]

            # 2.8: Mismatched account (`adls.sas-token.otheracct`) & empty SAS (`"?"`) fail closed against real Azurite.
            spark.sql(
                f"CREATE TABLE sail.{ns}.{t_mismatch} (id BIGINT) USING iceberg LOCATION '{mismatch_loc}'"
            ).collect()
            spark.sql(f"INSERT INTO sail.{ns}.{t_mismatch} VALUES (301)").collect()
            spark.sql(f"CREATE TABLE sail.{ns}.{t_empty} (id BIGINT) USING iceberg LOCATION '{empty_loc}'").collect()
            spark.sql(f"INSERT INTO sail.{ns}.{t_empty} VALUES (302)").collect()

            proxy.set_table_resolver(
                ns,
                t_mismatch,
                lambda _ns, _t, loc: [
                    {"prefix": loc, "config": {"adls.sas-token.otheracct": sas_azlower_q}},
                ],
            )
            proxy.set_table_resolver(
                ns,
                t_empty,
                lambda _ns, _t, loc: [
                    {"prefix": loc, "config": {f"adls.sas-token.{AZURITE_ACCOUNT}": "?"}},
                ],
            )
            fresh_fail = sessions.create()
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh_fail.sql(f"SELECT id FROM sail.{ns}.{t_mismatch}").collect()
            with pytest.raises(Exception):  # noqa: B017, PT011
                fresh_fail.sql(f"SELECT id FROM sail.{ns}.{t_empty}").collect()
        finally:
            for name in (t_abfs_full, t_abfs_short, t_az_case, t_wasb, t_wasbs, t_mismatch, t_empty):
                proxy.clear_table_resolver(ns, name)
            spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE").collect()


@pytest.mark.parametrize("mode", ["local", "local-cluster"])
def test_multicloud_s3_gcs_azure_distributed_writes_and_reads(
    multicloud_stack: MultiCloudStack,
    mode: SailMode,
) -> None:
    """7.1: Exercise S3 (Silo STS) + GCS (fake-gcs) + Azure (Azurite) writes & reads in local and local-cluster."""
    assert multicloud_stack.silo is not None
    silo = multicloud_stack.silo
    gcs_proxy = multicloud_stack.gcs_proxy

    ns = _unique_name(f"mc_{mode.replace('-', '_')}")
    t_s3 = _unique_name("t_s3")
    t_gcs = _unique_name("t_gcs")
    t_az = _unique_name("t_az")

    catalog_list = (
        f'[{{name="sail", type="iceberg-rest", uri="{multicloud_stack.catalog_proxy.url}", '
        f'access_delegation="{VENDED_ACCESS_DELEGATION}"}}]'
    )
    envs: dict[str, str] = {
        "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
        "SAIL_CATALOG__LIST": catalog_list,
        **multicloud_stack.poisoned_cloud_envs(),
    }
    if mode == "local-cluster":
        envs["SAIL_CLUSTER__WORKER_INITIAL_COUNT"] = "2"

    audit_mark = len(silo.settled_audit_events())
    gcs_proxy.clear()

    with (
        isolated_spark_connect_server(mode=mode, envs=envs) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS sail.{ns}").collect()
        try:
            spark.sql(f"CREATE TABLE sail.{ns}.{t_s3} (id BIGINT) USING iceberg").collect()
            spark.sql(
                f"CREATE TABLE sail.{ns}.{t_gcs} (id BIGINT) USING iceberg LOCATION 'gs://gcsbkt/wh/{ns}/{t_gcs}'"
            ).collect()
            spark.sql(
                f"CREATE TABLE sail.{ns}.{t_az} (id BIGINT) USING iceberg "
                f"LOCATION 'abfss://azcont@{AZURITE_ACCOUNT}.dfs.core.windows.net/wh/{ns}/{t_az}'"
            ).collect()

            spark.sql(f"INSERT INTO sail.{ns}.{t_s3} VALUES (1), (2), (3), (4)").collect()
            spark.sql(f"INSERT INTO sail.{ns}.{t_gcs} VALUES (10), (20), (30)").collect()
            spark.sql(f"INSERT INTO sail.{ns}.{t_az} VALUES (100), (200), (300)").collect()

            fresh = sessions.create()
            assert [r.id for r in fresh.sql(f"SELECT id FROM sail.{ns}.{t_s3} ORDER BY id").collect()] == [1, 2, 3, 4]
            assert [r.id for r in fresh.sql(f"SELECT id FROM sail.{ns}.{t_gcs} ORDER BY id").collect()] == [10, 20, 30]
            assert [r.id for r in fresh.sql(f"SELECT id FROM sail.{ns}.{t_az} ORDER BY id").collect()] == [
                100,
                200,
                300,
            ]

            # Cross-cloud union across S3 + GCS + Azure in a single distributed query.
            union_rows: list[Any] = fresh.sql(
                f"SELECT id FROM sail.{ns}.{t_s3} "
                f"UNION ALL SELECT id FROM sail.{ns}.{t_gcs} "
                f"UNION ALL SELECT id FROM sail.{ns}.{t_az} "
                "ORDER BY id"
            ).collect()
            assert [r.id for r in union_rows] == [1, 2, 3, 4, 10, 20, 30, 100, 200, 300]

            # Verify Silo audit webhook proves S3 Parquet writes/reads used temporary STS keys.
            silo_events = silo.settled_audit_events()[audit_mark:]
            silo.assert_sts_parquet_audit(silo_events, min_distinct_keys=1)

            # Verify GCS proxy received authenticated Bearer requests for `t_gcs`.
            gcs_recs = [r for r in gcs_proxy.records() if t_gcs in unquote(r[1])]
            assert gcs_recs, f"expected GCS proxy requests for {t_gcs}, got {gcs_proxy.records()}"
            assert all(r[2] == multicloud_stack.gcs_default_token and 200 <= r[3] < 300 for r in gcs_recs), gcs_recs
        finally:
            spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE").collect()
