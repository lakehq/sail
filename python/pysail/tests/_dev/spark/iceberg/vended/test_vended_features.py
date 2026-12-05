# SPDX-License-Identifier: Apache-2.0

"""BDD tests for Docker-free Iceberg REST vended credentials across S3, GCS, and Azure."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any

import pytest
from pytest_bdd import scenarios

from pysail.testing._dev.cloud_http_harness import CloudAclRule, CloudHttpHarness
from pysail.testing._dev.http_catalog_harness import IcebergRestHttpHarness, VendSpec
from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.spark.session import spark_session_factory

if TYPE_CHECKING:
    from collections.abc import Generator

    from pyspark.sql import SparkSession

_S3_AK = "ASIA-BDD-S3"
_S3_SK = "bdd-s3-secret"
_S3_TOK = "bdd-s3-session-token"
_GCS_TOK = "bdd-gcs-oauth-token"
_AZ_SAS = "?sv=2024-01-01&sp=rwdl&sig=bddAzSig%3D&se=2099-01-01T00:00:00Z"

scenarios("features/vended_credentials.feature")


@pytest.fixture(scope="module")
def _vended_bdd_env() -> Generator[str, None, None]:
    with CloudHttpHarness(strict_auth=True) as cloud:
        cloud.add_acl(
            CloudAclRule(
                protocol="s3",
                bucket="test-bucket",
                s3_access_key_id=_S3_AK,
                s3_session_token=_S3_TOK,
            )
        )
        cloud.add_acl(
            CloudAclRule(
                protocol="gcs",
                bucket="gcs-bucket",
                gcs_bearer_token=_GCS_TOK,
            )
        )
        cloud.add_acl(
            CloudAclRule(
                protocol="azure",
                bucket="azcont",
                azure_sas_required={"sv": "2024-01-01", "sig": "bddAzSig="},
            )
        )

        def _resolver(
            location: str, _call_idx: int, *, is_refresh: bool
        ) -> tuple[dict[str, str], list[dict[str, Any]]]:
            _ = is_refresh
            exp = str(int(time.time() * 1000) + 3_600_000)
            if location.startswith(("gs://", "gcs://")):
                return {}, [
                    {
                        "prefix": location,
                        "config": {
                            "gcs.oauth2.token": _GCS_TOK,
                            "gcs.oauth2.token-expires-at": exp,
                        },
                    }
                ]
            if location.startswith(("abfs://", "abfss://", "wasb://", "wasbs://")):
                return {}, [
                    {
                        "prefix": location,
                        "config": {
                            "adls.sas-token.testacct.dfs.core.windows.net": _AZ_SAS,
                            "adls.sas-token-expires-at-ms.testacct.dfs.core.windows.net": exp,
                            "adls.sas-token.testacct.blob.core.windows.net": _AZ_SAS,
                            "adls.sas-token-expires-at-ms.testacct.blob.core.windows.net": exp,
                        },
                    }
                ]
            return {}, [
                {
                    "prefix": location,
                    "config": {
                        "s3.access-key-id": _S3_AK,
                        "s3.secret-access-key": _S3_SK,
                        "s3.session-token": _S3_TOK,
                        "s3.session-token-expires-at-ms": exp,
                        "s3.endpoint": cloud.endpoint,
                        "client.region": "us-east-1",
                        "s3.path-style-access": "true",
                    },
                }
            ]

        with IcebergRestHttpHarness(
            cloud,
            warehouse="s3://test-bucket/warehouse",
            prefix="bdd",
            default_vend=VendSpec(resolver=_resolver),
        ) as catalog:
            catalog_list = (
                f'[{{name="sail", type="iceberg-rest", uri="{catalog.uri}", access_delegation="vended-credentials"}}]'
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
                yield server.remote


@pytest.fixture(scope="module")
def spark(_vended_bdd_env: str) -> Generator[SparkSession, None, None]:
    with spark_session_factory(_vended_bdd_env) as sessions:
        yield sessions.create()
