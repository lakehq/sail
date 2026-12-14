# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

"""End-to-end Iceberg REST vended credentials tests against real Lakekeeper + Silo STS.

Lakekeeper v0.15.1 is configured with ``sts-enabled: true`` and
``remote-signing-enabled: false`` backed by Silo (MinIO-compatible S3 with native
STS ``AssumeRole`` and audit webhooks). A minimal JSON URL bridge rewrites only
Docker-internal S3 and catalog URLs while forwarding 100% of Lakekeeper's real
Silo STS tokens unmodified. Sail runs in an isolated child process with zero
ambient AWS credentials in both ``local`` and ``local-cluster`` modes, so every
data-plane S3 request succeeds only with real temporary STS credentials vended by
Lakekeeper and issued by Silo.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import pytest
import requests
from testcontainers.core.container import DockerContainer
from testcontainers.core.network import Network
from testcontainers.core.wait_strategies import HttpWaitStrategy, LogMessageWaitStrategy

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
    fetch_raw_credentials,
    fetch_raw_table,
    unique_name,
)
from pysail.tests._dev.spark.catalog.iceberg.conftest import (
    LAKEKEEPER_PROJECT_ID,
    lakekeeper_command_container,
)

if TYPE_CHECKING:
    from collections.abc import Generator

    from pyspark.sql import SparkSession

pytestmark = pytest.mark.timeout(600)

_POSTGRES_IMAGE = "postgres:17"
_BUCKET = "icebergdata"
_WAREHOUSE_NAME = "demo"


@dataclass
class _LakekeeperVendedStack:
    """Running Lakekeeper + Silo STS stack with URL bridge."""

    catalog_url: str
    lakekeeper_endpoint: str
    warehouse_id: str
    silo: SiloStsService

    def load_raw_table(self, namespace: str, table: str) -> dict[str, Any]:
        return fetch_raw_table(f"{self.lakekeeper_endpoint}/catalog/v1/{self.warehouse_id}", namespace, table)

    def load_raw_credentials(self, namespace: str, table: str) -> dict[str, Any]:
        return fetch_raw_credentials(f"{self.lakekeeper_endpoint}/catalog/v1/{self.warehouse_id}", namespace, table)


def _wait_for_lakekeeper_health(endpoint: str) -> None:
    for attempt in range(30):
        try:
            response = requests.get(f"{endpoint}/health", timeout=10)
            response.raise_for_status()
        except requests.RequestException:
            if attempt == 29:
                raise
            time.sleep(1)
        else:
            return


def _run_lakekeeper_migration(docker_network: Network) -> None:
    migration = lakekeeper_command_container(docker_network, "migrate")
    migration.start()
    try:
        result = migration.get_wrapped_container().wait(timeout=120)
        if result["StatusCode"] != 0:
            stdout, stderr = migration.get_logs()
            message = (stdout + stderr).decode(errors="replace")
            msg = f"Lakekeeper database migration failed:\n{message}"
            raise RuntimeError(msg)
    finally:
        migration.stop()


def _bootstrap_sts_warehouse(lakekeeper_endpoint: str, silo: SiloStsService) -> str:
    requests.post(
        f"{lakekeeper_endpoint}/management/v1/bootstrap",
        json={"accept-terms-of-use": True},
        timeout=30,
    ).raise_for_status()

    response = requests.post(
        f"{lakekeeper_endpoint}/management/v1/warehouse",
        json={
            "warehouse-name": _WAREHOUSE_NAME,
            "project-id": LAKEKEEPER_PROJECT_ID,
            "storage-profile": {
                "type": "s3",
                "bucket": silo.bucket,
                "key-prefix": "lakekeeper",
                "endpoint": SILO_INTERNAL_ENDPOINT,
                "region": SILO_REGION,
                "path-style-access": True,
                "flavor": "s3-compat",
                "sts-enabled": True,
                "remote-signing-enabled": False,
            },
            "storage-credential": {
                "type": "s3",
                "credential-type": "access-key",
                "access-key-id": SILO_ADMIN_USER,
                "secret-access-key": SILO_ADMIN_PASSWORD,
            },
        },
        timeout=30,
    )
    response.raise_for_status()
    return str(response.json()["warehouse-id"])


@pytest.fixture(scope="module")
@resource(name="iceberg-lakekeeper-vended", weight=10)
def lakekeeper_vended_stack() -> Generator[_LakekeeperVendedStack, None, None]:
    """Start Silo (STS + audit webhook), PostgreSQL, and Lakekeeper with STS vending enabled."""
    pull_image(_POSTGRES_IMAGE)
    network = Network()
    network.create()
    try:
        with silo_sts_service(network, bucket=_BUCKET) as silo:
            postgres = (
                DockerContainer(_POSTGRES_IMAGE)
                .with_env("POSTGRES_PASSWORD", "postgres")
                .with_network(network)
                .with_network_aliases("lakekeeper-db")
                .waiting_for(
                    LogMessageWaitStrategy("database system is ready to accept connections").with_startup_timeout(120)
                )
            )
            with postgres:
                _run_lakekeeper_migration(network)

                lakekeeper = (
                    lakekeeper_command_container(network, "serve")
                    .with_exposed_ports(8181)
                    .with_network_aliases("lakekeeper")
                    .waiting_for(HttpWaitStrategy(8181, "/health").with_startup_timeout(120))
                )
                with lakekeeper:
                    lakekeeper_endpoint = f"http://{published_host(lakekeeper)}:{lakekeeper.get_exposed_port(8181)}"
                    _wait_for_lakekeeper_health(lakekeeper_endpoint)
                    warehouse_id = _bootstrap_sts_warehouse(lakekeeper_endpoint, silo)

                    with s3_endpoint_bridge(
                        f"{lakekeeper_endpoint}/catalog",
                        internal_s3_endpoint=SILO_INTERNAL_ENDPOINT,
                        host_s3_endpoint=silo.host_endpoint,
                        rewrite_upstream_url=True,
                    ) as bridge_url:
                        yield _LakekeeperVendedStack(
                            catalog_url=bridge_url,
                            lakekeeper_endpoint=lakekeeper_endpoint,
                            warehouse_id=warehouse_id,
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
    lakekeeper_vended_stack: _LakekeeperVendedStack,
) -> Generator[str, None, None]:
    """Start an isolated Sail server pointing at Lakekeeper with zero ambient AWS credentials."""
    catalog_config = (
        f'[{{name="sail", type="iceberg-rest", uri="{lakekeeper_vended_stack.catalog_url}", '
        f'warehouse="{_WAREHOUSE_NAME}", vended_credentials=true, access_delegation="{VENDED_ACCESS_DELEGATION}"}}]'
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


def test_lakekeeper_sts_full_lifecycle_and_audit(
    spark: SparkSession,
    new_session: SparkSession,
    lakekeeper_vended_stack: _LakekeeperVendedStack,
) -> None:
    exercise_vended_crud_lifecycle(
        spark,
        new_session,
        lakekeeper_vended_stack.silo,
        prefix="lk_sts",
        load_raw_table=lakekeeper_vended_stack.load_raw_table,
        load_raw_credentials=lakekeeper_vended_stack.load_raw_credentials,
    )


def test_lakekeeper_sts_cross_table_isolation_and_drop_eviction(
    spark: SparkSession,
    new_session: SparkSession,
    lakekeeper_vended_stack: _LakekeeperVendedStack,
) -> None:
    exercise_vended_cross_table_isolation(
        spark,
        new_session,
        lakekeeper_vended_stack.silo,
        prefix="lk_iso",
    )


def _assert_location_already_taken(exc_info: pytest.ExceptionInfo[BaseException]) -> None:
    err = str(exc_info.value)
    lower = err.lower()
    assert "locationalreadytaken" in lower or "already taken" in lower, err
    assert "table already exists" not in lower, err


def test_lakekeeper_location_already_taken_and_if_not_exists_conflict(
    spark: SparkSession,
    lakekeeper_vended_stack: _LakekeeperVendedStack,
) -> None:
    """Verify Lakekeeper HTTP 409 LocationAlreadyTaken never misclassifies as AlreadyExists."""
    ns = unique_name("lk_loc")
    owner_name = unique_name("owner")
    owner = f"sail.{ns}.{owner_name}"

    spark.sql(f"CREATE NAMESPACE sail.{ns}").collect()
    try:
        spark.sql(f"CREATE TABLE {owner} USING iceberg AS SELECT CAST(1 AS BIGINT) AS id, 'keep' AS label").collect()
        assert [(r.id, r.label) for r in spark.sql(f"SELECT id, label FROM {owner}").collect()] == [(1, "keep")]

        owner_meta = lakekeeper_vended_stack.load_raw_table(ns, owner_name)
        owner_loc = owner_meta["metadata"]["location"]
        assert isinstance(owner_loc, str)
        assert owner_loc
        child_loc = f"{owner_loc.rstrip('/')}/child"

        conflict_df = spark.sql("SELECT CAST(2 AS BIGINT) AS id, 'bad' AS label")

        conflict_ops = [
            (
                unique_name("ctas_ine_owner"),
                lambda target: spark.sql(
                    f"CREATE TABLE IF NOT EXISTS {target} USING iceberg LOCATION '{owner_loc}' "
                    "AS SELECT CAST(2 AS BIGINT) AS id, 'bad' AS label"
                ).collect(),
            ),
            (
                unique_name("ctas_ine_child"),
                lambda target: spark.sql(
                    f"CREATE TABLE IF NOT EXISTS {target} USING iceberg LOCATION '{child_loc}' "
                    "AS SELECT CAST(2 AS BIGINT) AS id, 'bad' AS label"
                ).collect(),
            ),
            (
                unique_name("save_ignore_owner"),
                lambda target: (
                    conflict_df.write.format("iceberg").mode("ignore").option("path", owner_loc).saveAsTable(target)
                ),
            ),
            (
                unique_name("save_append_owner"),
                lambda target: (
                    conflict_df.write.format("iceberg").mode("append").option("path", owner_loc).saveAsTable(target)
                ),
            ),
            (
                unique_name("ctas_plain_owner"),
                lambda target: spark.sql(
                    f"CREATE TABLE {target} USING iceberg LOCATION '{owner_loc}' "
                    "AS SELECT CAST(2 AS BIGINT) AS id, 'bad' AS label"
                ).collect(),
            ),
            (
                unique_name("ddl_plain_owner"),
                lambda target: spark.sql(
                    f"CREATE TABLE {target} (id BIGINT) USING iceberg LOCATION '{owner_loc}'"
                ).collect(),
            ),
            (
                unique_name("ddl_ine_owner"),
                lambda target: spark.sql(
                    f"CREATE TABLE IF NOT EXISTS {target} (id BIGINT) USING iceberg LOCATION '{owner_loc}'"
                ).collect(),
            ),
        ]

        for target_name, op in conflict_ops:
            target = f"sail.{ns}.{target_name}"
            with pytest.raises(Exception) as exc_info:  # noqa: PT011
                op(target)
            _assert_location_already_taken(exc_info)

            listed = [row.tableName for row in spark.sql(f"SHOW TABLES IN sail.{ns}").collect()]
            assert listed == [owner_name], f"{target_name} leaked into SHOW TABLES: {listed}"
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.sql(f"SELECT * FROM {target}").collect()
            assert [(r.id, r.label) for r in spark.sql(f"SELECT id, label FROM {owner}").collect()] == [(1, "keep")]

        # Genuine existing-table IF NOT EXISTS / mode="ignore" succeed as no-ops preserving rows.
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {owner} USING iceberg AS SELECT CAST(99 AS BIGINT) AS id, 'noop' AS label"
        ).collect()
        spark.sql("SELECT CAST(99 AS BIGINT) AS id, 'noop' AS label").write.format("iceberg").mode(
            "ignore"
        ).saveAsTable(owner)
        assert [(r.id, r.label) for r in spark.sql(f"SELECT id, label FROM {owner}").collect()] == [(1, "keep")]

        # Duplicate CREATE TABLE / CTAS on an existing table still fails with AlreadyExists.
        with pytest.raises(Exception, match=r"(?i)already exists"):
            spark.sql(f"CREATE TABLE {owner} (id BIGINT, label STRING) USING iceberg").collect()
        with pytest.raises(Exception, match=r"(?i)already exists"):
            spark.sql(
                f"CREATE TABLE {owner} USING iceberg AS SELECT CAST(99 AS BIGINT) AS id, 'dup' AS label"
            ).collect()
    finally:
        spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE").collect()
