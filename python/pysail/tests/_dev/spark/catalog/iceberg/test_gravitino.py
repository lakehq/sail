# SPDX-License-Identifier: Apache-2.0

"""End-to-end Iceberg REST vended credentials tests against Apache Gravitino + Silo STS.

Apache Gravitino Iceberg REST server 1.3.1 runs as a single container on port 9001
with its embedded SQLite JDBC catalog backend (Iceberg's ``InMemoryCatalog`` ignores
S3 warehouse URIs and creates relative ``spark-warehouse/...`` paths) and the
``s3-token`` credential provider backed by Silo's native STS endpoint. A minimal
JSON URL bridge rewrites only the Docker-internal S3 endpoint (``http://silo:9000``)
to Silo's host-published port while forwarding 100% of Gravitino's real Silo STS
tokens unmodified. Sail runs in an isolated child process with zero ambient AWS
credentials in both ``local`` and ``local-cluster`` modes.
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
    s3_endpoint_bridge,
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

_GRAVITINO_IMAGE = "apache/gravitino-iceberg-rest:1.3.1"
_GRAVITINO_PORT = 9001
_GRAVITINO_ROLE_ARN = "arn:aws:iam::000000000000:role/gravitino"
_BUCKET = "icebergdata"


@dataclass
class _GravitinoVendedStack:
    """Running Apache Gravitino Iceberg REST + Silo STS stack with URL bridge."""

    catalog_url: str
    gravitino_endpoint: str
    silo: SiloStsService

    def load_raw_table(self, namespace: str, table: str) -> dict[str, Any]:
        quoted_ns = urllib.parse.quote(namespace, safe="")
        quoted_table = urllib.parse.quote(table, safe="")
        response = requests.get(
            f"{self.gravitino_endpoint}/v1/namespaces/{quoted_ns}/tables/{quoted_table}",
            headers={ACCESS_DELEGATION: VENDED_ACCESS_DELEGATION},
            timeout=30,
        )
        response.raise_for_status()
        return response.json()

    def load_raw_credentials(self, namespace: str, table: str) -> dict[str, Any]:
        quoted_ns = urllib.parse.quote(namespace, safe="")
        quoted_table = urllib.parse.quote(table, safe="")
        response = requests.get(
            f"{self.gravitino_endpoint}/v1/namespaces/{quoted_ns}/tables/{quoted_table}/credentials",
            timeout=30,
        )
        response.raise_for_status()
        return response.json()


@pytest.fixture(scope="module")
@resource(name="iceberg-gravitino", weight=10)
def gravitino_vended_stack() -> Generator[_GravitinoVendedStack, None, None]:
    """Start Silo (STS + audit webhook) and Apache Gravitino Iceberg REST 1.3.1 with ``s3-token``."""
    pull_image(_GRAVITINO_IMAGE)
    network = Network()
    network.create()
    try:
        with silo_sts_service(network, bucket=_BUCKET) as silo:
            gravitino = (
                DockerContainer(_GRAVITINO_IMAGE)
                .with_exposed_ports(_GRAVITINO_PORT)
                .with_env("GRAVITINO_ICEBERG_REST_CATALOG_BACKEND", "jdbc")
                .with_env("GRAVITINO_ICEBERG_REST_URI", "jdbc:sqlite:file:/tmp/gravitino_iceberg.db")
                .with_env("GRAVITINO_ICEBERG_REST_WAREHOUSE", f"s3://{_BUCKET}/gravitino")
                .with_env("GRAVITINO_ICEBERG_REST_IO_IMPL", "org.apache.iceberg.aws.s3.S3FileIO")
                .with_env("GRAVITINO_ICEBERG_REST_S3_ENDPOINT", SILO_INTERNAL_ENDPOINT)
                .with_env("GRAVITINO_ICEBERG_REST_S3_PATH_STYLE_ACCESS", "true")
                .with_env("GRAVITINO_ICEBERG_REST_S3_REGION", SILO_REGION)
                .with_env("GRAVITINO_ICEBERG_REST_S3_ACCESS_KEY", SILO_ADMIN_USER)
                .with_env("GRAVITINO_ICEBERG_REST_S3_SECRET_KEY", SILO_ADMIN_PASSWORD)
                .with_env("GRAVITINO_ICEBERG_REST_CREDENTIAL_PROVIDERS", "s3-token")
                .with_env("GRAVITINO_ICEBERG_REST_S3_TOKEN_SERVICE_ENDPOINT", SILO_INTERNAL_ENDPOINT)
                .with_env("GRAVITINO_ICEBERG_REST_S3_ROLE_ARN", _GRAVITINO_ROLE_ARN)
                .with_network(network)
                .with_network_aliases("gravitino")
                .waiting_for(HttpWaitStrategy(_GRAVITINO_PORT, "/iceberg/v1/config").with_startup_timeout(120))
            )
            with gravitino:
                gravitino_endpoint = (
                    f"http://{published_host(gravitino)}:{gravitino.get_exposed_port(_GRAVITINO_PORT)}/iceberg"
                )
                with s3_endpoint_bridge(
                    gravitino_endpoint,
                    internal_s3_endpoint=SILO_INTERNAL_ENDPOINT,
                    host_s3_endpoint=silo.host_endpoint,
                ) as bridge_url:
                    yield _GravitinoVendedStack(
                        catalog_url=bridge_url,
                        gravitino_endpoint=gravitino_endpoint,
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
    gravitino_vended_stack: _GravitinoVendedStack,
) -> Generator[str, None, None]:
    """Start an isolated Sail server pointing at Gravitino with zero ambient AWS credentials."""
    catalog_config = (
        f'[{{name="sail", type="iceberg-rest", uri="{gravitino_vended_stack.catalog_url}", '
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


def test_gravitino_sts_full_lifecycle_and_audit(
    spark: SparkSession,
    new_session: SparkSession,
    gravitino_vended_stack: _GravitinoVendedStack,
) -> None:
    exercise_vended_crud_lifecycle(
        spark,
        new_session,
        gravitino_vended_stack.silo,
        prefix="grav_sts",
        load_raw_table=gravitino_vended_stack.load_raw_table,
        load_raw_credentials=gravitino_vended_stack.load_raw_credentials,
    )


def test_gravitino_sts_cross_table_isolation_and_drop_eviction(
    spark: SparkSession,
    new_session: SparkSession,
    gravitino_vended_stack: _GravitinoVendedStack,
) -> None:
    exercise_vended_cross_table_isolation(
        spark,
        new_session,
        gravitino_vended_stack.silo,
        prefix="grav_iso",
    )
