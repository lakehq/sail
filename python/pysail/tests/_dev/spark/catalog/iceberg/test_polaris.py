# SPDX-License-Identifier: Apache-2.0

"""End-to-end Iceberg REST vended credentials tests against Apache Polaris + Silo STS.

Apache Polaris 1.9.1 runs with its in-memory metastore, OAuth2 client-credentials
bootstrap, and an INTERNAL S3 catalog configured with separate client-visible
``endpoint`` and Docker-internal ``endpointInternal`` / ``stsEndpoint`` pointing at
Silo. Sail runs in an isolated child process with zero ambient AWS credentials in
both ``local`` and ``local-cluster`` modes, so every data-plane S3 request succeeds
only with real temporary STS credentials vended by Polaris and issued by Silo.
"""

from __future__ import annotations

import urllib.parse
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import pytest
import requests
from testcontainers.core.container import DockerContainer
from testcontainers.core.network import Network
from testcontainers.core.wait_strategies import HttpWaitStrategy

from pysail.testing._dev.containers.silo_sts import (
    SILO_ADMIN_PASSWORD,
    SILO_ADMIN_USER,
    SILO_INTERNAL_ENDPOINT,
    SILO_REGION,
    VENDED_ACCESS_DELEGATION,
    SiloStsService,
    published_host,
    pull_image,
    silo_sts_service,
)
from pysail.testing._dev.isolated_server import SailMode, isolated_spark_connect_server
from pysail.testing.resources import resource
from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.iceberg._vended_helpers import (
    exercise_vended_cross_table_isolation,
    exercise_vended_crud_lifecycle,
)
from pysail.tests._dev.spark.catalog.iceberg.conftest import ACCESS_DELEGATION

if TYPE_CHECKING:
    from collections.abc import Generator

    from pyspark.sql import SparkSession

pytestmark = pytest.mark.timeout(600)

_POLARIS_IMAGE = "apache/polaris:1.9.1"
_POLARIS_REALM = "POLARIS"
_POLARIS_CLIENT_ID = "root"
_POLARIS_CLIENT_SECRET = "s3cr3t"  # noqa: S105
_POLARIS_CATALOG_NAME = "polaris_demo"
_POLARIS_ROLE_ARN = "arn:aws:iam::000000000000:role/polaris"
_BUCKET = "icebergdata"


@dataclass
class _PolarisVendedStack:
    """Running Apache Polaris + Silo STS stack."""

    polaris_endpoint: str
    access_token: str
    silo: SiloStsService

    @property
    def catalog_uri(self) -> str:
        return f"{self.polaris_endpoint}/api/catalog"

    def _auth_headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.access_token}",
            "Polaris-Realm": _POLARIS_REALM,
        }

    def load_raw_table(self, namespace: str, table: str) -> dict[str, Any]:
        quoted_ns = urllib.parse.quote(namespace, safe="")
        quoted_table = urllib.parse.quote(table, safe="")
        response = requests.get(
            f"{self.catalog_uri}/v1/{_POLARIS_CATALOG_NAME}/namespaces/{quoted_ns}/tables/{quoted_table}",
            headers={**self._auth_headers(), ACCESS_DELEGATION: VENDED_ACCESS_DELEGATION},
            timeout=30,
        )
        response.raise_for_status()
        return response.json()

    def load_raw_credentials(self, namespace: str, table: str) -> dict[str, Any]:
        quoted_ns = urllib.parse.quote(namespace, safe="")
        quoted_table = urllib.parse.quote(table, safe="")
        response = requests.get(
            f"{self.catalog_uri}/v1/{_POLARIS_CATALOG_NAME}/namespaces/{quoted_ns}/tables/{quoted_table}/credentials",
            headers=self._auth_headers(),
            timeout=30,
        )
        response.raise_for_status()
        return response.json()


def _bootstrap_polaris_catalog(polaris_endpoint: str, silo: SiloStsService) -> str:
    """Exchange Polaris bootstrap credentials for OAuth2 token and provision the S3 STS catalog."""
    token_response = requests.post(
        f"{polaris_endpoint}/api/catalog/v1/oauth/tokens",
        data={
            "grant_type": "client_credentials",
            "client_id": _POLARIS_CLIENT_ID,
            "client_secret": _POLARIS_CLIENT_SECRET,
            "scope": "PRINCIPAL_ROLE:ALL",
        },
        headers={"Polaris-Realm": _POLARIS_REALM},
        timeout=30,
    )
    token_response.raise_for_status()
    access_token = str(token_response.json()["access_token"])
    auth_headers = {
        "Authorization": f"Bearer {access_token}",
        "Polaris-Realm": _POLARIS_REALM,
    }

    catalog_location = f"s3://{silo.bucket}/polaris"
    requests.post(
        f"{polaris_endpoint}/api/management/v1/catalogs",
        json={
            "catalog": {
                "name": _POLARIS_CATALOG_NAME,
                "type": "INTERNAL",
                "readOnly": False,
                "properties": {
                    "default-base-location": catalog_location,
                    "polaris.config.drop-with-purge.enabled": "true",
                },
                "storageConfigInfo": {
                    "storageType": "S3",
                    "allowedLocations": [catalog_location],
                    "roleArn": _POLARIS_ROLE_ARN,
                    "region": SILO_REGION,
                    "endpoint": silo.host_endpoint,
                    "endpointInternal": SILO_INTERNAL_ENDPOINT,
                    "stsEndpoint": SILO_INTERNAL_ENDPOINT,
                    "pathStyleAccess": True,
                    "kmsUnavailable": True,
                },
            }
        },
        headers=auth_headers,
        timeout=30,
    ).raise_for_status()

    for method, path, payload in (
        (
            "POST",
            f"/api/management/v1/catalogs/{_POLARIS_CATALOG_NAME}/catalog-roles",
            {"catalogRole": {"name": "cat_admin"}},
        ),
        (
            "PUT",
            f"/api/management/v1/catalogs/{_POLARIS_CATALOG_NAME}/catalog-roles/cat_admin/grants",
            {"grant": {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}},
        ),
        (
            "PUT",
            f"/api/management/v1/principal-roles/service_admin/catalog-roles/{_POLARIS_CATALOG_NAME}",
            {"catalogRole": {"name": "cat_admin"}},
        ),
    ):
        requests.request(
            method,
            f"{polaris_endpoint}{path}",
            json=payload,
            headers=auth_headers,
            timeout=30,
        ).raise_for_status()

    return access_token


@pytest.fixture(scope="module")
@resource(name="iceberg-polaris", weight=10)
def polaris_vended_stack() -> Generator[_PolarisVendedStack, None, None]:
    """Start Silo (STS + audit webhook) and Apache Polaris 1.9.1 with STS vending enabled."""
    pull_image(_POLARIS_IMAGE)
    network = Network()
    network.create()
    try:
        with silo_sts_service(network, bucket=_BUCKET) as silo:
            polaris = (
                DockerContainer(_POLARIS_IMAGE)
                .with_exposed_ports(8181, 8182)
                .with_env(
                    "POLARIS_BOOTSTRAP_CREDENTIALS",
                    f"{_POLARIS_REALM},{_POLARIS_CLIENT_ID},{_POLARIS_CLIENT_SECRET}",
                )
                .with_env("POLARIS_REALM_CONTEXT_REALMS", _POLARIS_REALM)
                .with_env("AWS_ACCESS_KEY_ID", SILO_ADMIN_USER)
                .with_env("AWS_SECRET_ACCESS_KEY", SILO_ADMIN_PASSWORD)
                .with_env("AWS_REGION", SILO_REGION)
                .with_network(network)
                .with_network_aliases("polaris")
                .waiting_for(HttpWaitStrategy(8182, "/q/health/ready").with_startup_timeout(120))
            )
            with polaris:
                polaris_endpoint = f"http://{published_host(polaris)}:{polaris.get_exposed_port(8181)}"
                access_token = _bootstrap_polaris_catalog(polaris_endpoint, silo)
                yield _PolarisVendedStack(
                    polaris_endpoint=polaris_endpoint,
                    access_token=access_token,
                    silo=silo,
                )
    finally:
        network.remove()


@pytest.fixture(scope="module", params=["local", "local-cluster"])
def sail_mode(request: pytest.FixtureRequest) -> SailMode:
    return request.param


@pytest.fixture(scope="module")
def remote(
    sail_mode: SailMode,
    polaris_vended_stack: _PolarisVendedStack,
) -> Generator[str, None, None]:
    """Start an isolated Sail server pointing at Polaris with zero ambient AWS credentials."""
    catalog_config = (
        f'[{{name="sail", type="iceberg-rest", uri="{polaris_vended_stack.catalog_uri}", '
        f'warehouse="{_POLARIS_CATALOG_NAME}", access_delegation="{VENDED_ACCESS_DELEGATION}", '
        f'oauth_access_token="{polaris_vended_stack.access_token}"}}]'
    )
    with isolated_spark_connect_server(
        mode=sail_mode,
        envs={"SAIL_CATALOG__LIST": catalog_config},
    ) as server:
        yield server.remote


@pytest.fixture
def new_session(remote: str) -> Generator[SparkSession, None, None]:
    """A fresh Spark session with no pre-installed storage routes."""
    with spark_session_factory(remote) as sessions:
        yield sessions.create()


def test_polaris_sts_full_lifecycle_and_audit(
    spark: SparkSession,
    new_session: SparkSession,
    polaris_vended_stack: _PolarisVendedStack,
) -> None:
    exercise_vended_crud_lifecycle(
        spark,
        new_session,
        polaris_vended_stack.silo,
        prefix="pol_sts",
        load_raw_table=polaris_vended_stack.load_raw_table,
        load_raw_credentials=polaris_vended_stack.load_raw_credentials,
    )


def test_polaris_sts_cross_table_isolation_and_drop_eviction(
    spark: SparkSession,
    new_session: SparkSession,
    polaris_vended_stack: _PolarisVendedStack,
) -> None:
    exercise_vended_cross_table_isolation(
        spark,
        new_session,
        polaris_vended_stack.silo,
        prefix="pol_iso",
    )
