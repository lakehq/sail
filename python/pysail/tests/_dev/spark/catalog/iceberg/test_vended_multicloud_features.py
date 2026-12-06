# SPDX-License-Identifier: Apache-2.0

"""BDD tests for multi-cloud Iceberg REST vended credentials on real GCS and Azurite."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from pytest_bdd import scenarios

from pysail.testing._dev.containers.silo_sts import VENDED_ACCESS_DELEGATION
from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.resources import resource
from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.iceberg._multicloud_helpers import multicloud_iceberg_stack

if TYPE_CHECKING:
    from collections.abc import Generator

    from pyspark.sql import SparkSession

pytestmark = pytest.mark.timeout(600)

scenarios("features/vended_multicloud.feature")


@pytest.fixture(scope="module")
@resource(name="iceberg-multicloud-bdd", weight=10)
def remote() -> Generator[str, None, None]:
    """Start real fake-gcs-server + Azurite + Iceberg REST + isolated Sail with poisoned ambient env."""
    with multicloud_iceberg_stack(
        gcs_buckets=("gcsbkt",),
        azure_containers=("azcont", "wasbcont"),
        with_silo=False,
    ) as stack:
        catalog_list = (
            f'[{{name="sail", type="iceberg-rest", uri="{stack.catalog_proxy.url}", '
            f'vended_credentials=true, access_delegation="{VENDED_ACCESS_DELEGATION}"}}]'
        )
        envs = {
            "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
            "SAIL_CATALOG__LIST": catalog_list,
            **stack.poisoned_cloud_envs(),
        }
        with isolated_spark_connect_server(mode="local", envs=envs) as server:
            yield server.remote


@pytest.fixture(scope="module")
def spark(remote: str) -> Generator[SparkSession, None, None]:
    with spark_session_factory(remote) as sessions:
        yield sessions.create()
