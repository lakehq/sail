# SPDX-License-Identifier: Apache-2.0

"""End-to-end Iceberg REST vended credentials tests against Project Nessie + Silo STS.

Project Nessie 0.110.1 runs with ``client-iam.enabled=true``, Docker-internal
``endpoint`` and ``sts-endpoint`` pointing at Silo, and host-visible
``external-endpoint`` pointing at Silo's published port. Sail runs in an isolated
child process with zero ambient AWS credentials in both ``local`` and
``local-cluster`` modes, so every data-plane S3 request succeeds only with real
temporary STS credentials vended by Nessie and issued by Silo.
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
from pysail.tests._dev.spark.catalog.iceberg.conftest import ACCESS_DELEGATION, NESSIE_IMAGE

if TYPE_CHECKING:
    from collections.abc import Generator

    from pyspark.sql import SparkSession

pytestmark = pytest.mark.timeout(600)

_NESSIE_PORT = 19120
_NESSIE_ROLE_ARN = "arn:aws:iam::000000000000:role/nessie"
_BUCKET = "icebergdata"


@dataclass
class _NessieVendedStack:
    """Running Project Nessie + Silo STS stack."""

    catalog_uri: str
    prefix: str
    silo: SiloStsService

    def _prefix_segment(self) -> str:
        return f"/{self.prefix}" if self.prefix else ""

    def load_raw_table(self, namespace: str, table: str) -> dict[str, Any]:
        quoted_ns = urllib.parse.quote(namespace, safe="")
        quoted_table = urllib.parse.quote(table, safe="")
        response = requests.get(
            f"{self.catalog_uri}/v1{self._prefix_segment()}/namespaces/{quoted_ns}/tables/{quoted_table}",
            headers={ACCESS_DELEGATION: VENDED_ACCESS_DELEGATION},
            timeout=30,
        )
        response.raise_for_status()
        return response.json()

    def load_raw_credentials(self, namespace: str, table: str) -> dict[str, Any]:
        quoted_ns = urllib.parse.quote(namespace, safe="")
        quoted_table = urllib.parse.quote(table, safe="")
        response = requests.get(
            f"{self.catalog_uri}/v1{self._prefix_segment()}/namespaces/{quoted_ns}/tables/{quoted_table}/credentials",
            timeout=30,
        )
        response.raise_for_status()
        return response.json()


@pytest.fixture(scope="module")
@resource(name="iceberg-nessie-vended", weight=10)
def nessie_vended_stack() -> Generator[_NessieVendedStack, None, None]:
    """Start Silo (STS + audit webhook) and Project Nessie 0.110.1 with STS vending enabled."""
    pull_image(NESSIE_IMAGE)
    network = Network()
    network.create()
    try:
        with silo_sts_service(network, bucket=_BUCKET) as silo:
            nessie = (
                DockerContainer(NESSIE_IMAGE)
                .with_exposed_ports(_NESSIE_PORT)
                .with_env("NESSIE_CATALOG_DEFAULT_WAREHOUSE", "warehouse")
                .with_env("NESSIE_CATALOG_WAREHOUSES_WAREHOUSE_LOCATION", f"s3://{_BUCKET}/nessie")
                .with_env("NESSIE_CATALOG_SERVICE_S3_DEFAULT_OPTIONS_ENDPOINT", SILO_INTERNAL_ENDPOINT)
                .with_env("NESSIE_CATALOG_SERVICE_S3_DEFAULT_OPTIONS_EXTERNAL_ENDPOINT", silo.host_endpoint)
                .with_env("NESSIE_CATALOG_SERVICE_S3_DEFAULT_OPTIONS_STS_ENDPOINT", SILO_INTERNAL_ENDPOINT)
                .with_env("NESSIE_CATALOG_SERVICE_S3_DEFAULT_OPTIONS_REGION", SILO_REGION)
                .with_env("NESSIE_CATALOG_SERVICE_S3_DEFAULT_OPTIONS_PATH_STYLE_ACCESS", "true")
                .with_env("NESSIE_CATALOG_SERVICE_S3_DEFAULT_OPTIONS_AUTH_TYPE", "STATIC")
                .with_env(
                    "NESSIE_CATALOG_SERVICE_S3_DEFAULT_OPTIONS_ACCESS_KEY",
                    "urn:nessie-secret:quarkus:nessie.catalog.secrets.s3default",
                )
                .with_env("NESSIE_CATALOG_SECRETS_S3DEFAULT_NAME", SILO_ADMIN_USER)
                .with_env("NESSIE_CATALOG_SECRETS_S3DEFAULT_SECRET", SILO_ADMIN_PASSWORD)
                .with_env("NESSIE_CATALOG_SERVICE_S3_DEFAULT_OPTIONS_CLIENT_IAM_ENABLED", "true")
                .with_env("NESSIE_CATALOG_SERVICE_S3_DEFAULT_OPTIONS_CLIENT_IAM_ASSUME_ROLE", _NESSIE_ROLE_ARN)
                .with_network(network)
                .with_network_aliases("nessie")
                .waiting_for(HttpWaitStrategy(_NESSIE_PORT, "/iceberg/v1/config").with_startup_timeout(120))
            )
            with nessie:
                catalog_uri = f"http://{published_host(nessie)}:{nessie.get_exposed_port(_NESSIE_PORT)}/iceberg"
                config_response = requests.get(f"{catalog_uri}/v1/config", timeout=30)
                config_response.raise_for_status()
                config = config_response.json()
                prefix = str(
                    config.get("overrides", {}).get("prefix") or config.get("defaults", {}).get("prefix") or ""
                )
                yield _NessieVendedStack(
                    catalog_uri=catalog_uri,
                    prefix=prefix,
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
    nessie_vended_stack: _NessieVendedStack,
) -> Generator[str, None, None]:
    """Start an isolated Sail server pointing at Nessie with zero ambient AWS credentials."""
    catalog_config = (
        f'[{{name="sail", type="iceberg-rest", uri="{nessie_vended_stack.catalog_uri}", '
        f'access_delegation="{VENDED_ACCESS_DELEGATION}"}}]'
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


def test_nessie_sts_full_lifecycle_and_audit(
    spark: SparkSession,
    new_session: SparkSession,
    nessie_vended_stack: _NessieVendedStack,
) -> None:
    exercise_vended_crud_lifecycle(
        spark,
        new_session,
        nessie_vended_stack.silo,
        prefix="nes_sts",
        load_raw_table=nessie_vended_stack.load_raw_table,
        load_raw_credentials=nessie_vended_stack.load_raw_credentials,
        extra_tblproperties="'format-version'='2'",
    )


def test_nessie_sts_cross_table_isolation_and_drop_eviction(
    spark: SparkSession,
    new_session: SparkSession,
    nessie_vended_stack: _NessieVendedStack,
) -> None:
    exercise_vended_cross_table_isolation(
        spark,
        new_session,
        nessie_vended_stack.silo,
        prefix="nes_iso",
        extra_tblproperties="'format-version'='2'",
    )
