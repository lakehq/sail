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
    fetch_raw_credentials,
    fetch_raw_table,
)

if TYPE_CHECKING:
    from collections.abc import Generator

    from pyspark.sql import SparkSession

pytestmark = pytest.mark.timeout(600)

_POLARIS_IMAGE = "apache/polaris:1.9.1"
_POLARIS_REALM = "POLARIS"
_POLARIS_ALT_REALM = "ALT_REALM"
_POLARIS_CLIENT_ID = "root"
_POLARIS_CLIENT_SECRET = "s3cr3t"  # noqa: S105
_POLARIS_CATALOG_NAME = "polaris_demo"
_POLARIS_DEFAULT_PURGE_CATALOG_NAME = "polaris_default_purge"
_POLARIS_NO_STS_CATALOG_NAME = "polaris_no_sts"
_POLARIS_PAGINATED_CATALOG_NAME = "polaris_paginated"
_POLARIS_ALT_CATALOG_NAME = "polaris_alt"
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
        return fetch_raw_table(
            f"{self.catalog_uri}/v1/{_POLARIS_CATALOG_NAME}",
            namespace,
            table,
            headers=self._auth_headers(),
        )

    def load_raw_credentials(self, namespace: str, table: str) -> dict[str, Any]:
        return fetch_raw_credentials(
            f"{self.catalog_uri}/v1/{_POLARIS_CATALOG_NAME}",
            namespace,
            table,
            headers=self._auth_headers(),
        )


def _bootstrap_polaris_catalog(
    polaris_endpoint: str,
    silo: SiloStsService,
    *,
    realm: str = _POLARIS_REALM,
    catalog_name: str = _POLARIS_CATALOG_NAME,
    drop_with_purge_enabled: bool = True,
    sts_unavailable: bool = False,
    max_list_page_size: int | None = None,
) -> str:
    """Exchange Polaris bootstrap credentials for OAuth2 token and provision the S3 catalog."""
    token_response = requests.post(
        f"{polaris_endpoint}/api/catalog/v1/oauth/tokens",
        data={
            "grant_type": "client_credentials",
            "client_id": _POLARIS_CLIENT_ID,
            "client_secret": _POLARIS_CLIENT_SECRET,
            "scope": "PRINCIPAL_ROLE:ALL",
        },
        headers={"Polaris-Realm": realm},
        timeout=30,
    )
    token_response.raise_for_status()
    access_token = str(token_response.json()["access_token"])
    auth_headers = {
        "Authorization": f"Bearer {access_token}",
        "Polaris-Realm": realm,
    }

    catalog_location = f"s3://{silo.bucket}/{catalog_name}"
    properties = {"default-base-location": catalog_location}
    if drop_with_purge_enabled:
        properties["polaris.config.drop-with-purge.enabled"] = "true"
    if max_list_page_size is not None:
        properties["polaris.config.list-pagination-max-page-size"] = str(max_list_page_size)
    storage_config_info: dict[str, Any] = {
        "storageType": "S3",
        "allowedLocations": [catalog_location],
        "region": SILO_REGION,
        "endpoint": silo.host_endpoint,
        "endpointInternal": SILO_INTERNAL_ENDPOINT,
        "pathStyleAccess": True,
        "kmsUnavailable": True,
    }
    if sts_unavailable:
        storage_config_info["stsUnavailable"] = True
    else:
        storage_config_info["roleArn"] = _POLARIS_ROLE_ARN
        storage_config_info["stsEndpoint"] = SILO_INTERNAL_ENDPOINT
    requests.post(
        f"{polaris_endpoint}/api/management/v1/catalogs",
        json={
            "catalog": {
                "name": catalog_name,
                "type": "INTERNAL",
                "readOnly": False,
                "properties": properties,
                "storageConfigInfo": storage_config_info,
            }
        },
        headers=auth_headers,
        timeout=30,
    ).raise_for_status()

    for method, path, payload in (
        (
            "POST",
            f"/api/management/v1/catalogs/{catalog_name}/catalog-roles",
            {"catalogRole": {"name": "cat_admin"}},
        ),
        (
            "PUT",
            f"/api/management/v1/catalogs/{catalog_name}/catalog-roles/cat_admin/grants",
            {"grant": {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}},
        ),
        (
            "PUT",
            f"/api/management/v1/principal-roles/service_admin/catalog-roles/{catalog_name}",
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
                    (
                        f"{_POLARIS_REALM},{_POLARIS_CLIENT_ID},{_POLARIS_CLIENT_SECRET};"
                        f"{_POLARIS_ALT_REALM},{_POLARIS_CLIENT_ID},{_POLARIS_CLIENT_SECRET}"
                    ),
                )
                .with_env("POLARIS_REALM_CONTEXT_REALMS", f"{_POLARIS_REALM},{_POLARIS_ALT_REALM}")
                .with_env("POLARIS_REALM_CONTEXT_REQUIRE_HEADER", "true")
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
                _bootstrap_polaris_catalog(
                    polaris_endpoint,
                    silo,
                    realm=_POLARIS_REALM,
                    catalog_name=_POLARIS_DEFAULT_PURGE_CATALOG_NAME,
                    drop_with_purge_enabled=False,
                )
                _bootstrap_polaris_catalog(
                    polaris_endpoint,
                    silo,
                    realm=_POLARIS_REALM,
                    catalog_name=_POLARIS_NO_STS_CATALOG_NAME,
                    sts_unavailable=True,
                )
                _bootstrap_polaris_catalog(
                    polaris_endpoint,
                    silo,
                    realm=_POLARIS_REALM,
                    catalog_name=_POLARIS_PAGINATED_CATALOG_NAME,
                    max_list_page_size=2,
                )
                _bootstrap_polaris_catalog(
                    polaris_endpoint,
                    silo,
                    realm=_POLARIS_ALT_REALM,
                    catalog_name=_POLARIS_ALT_CATALOG_NAME,
                )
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
        f'warehouse="{_POLARIS_CATALOG_NAME}", vended_credentials=true, '
        f'access_delegation="{VENDED_ACCESS_DELEGATION}", '
        f'oauth_client_id="{_POLARIS_CLIENT_ID}", '
        f'oauth_client_secret="{_POLARIS_CLIENT_SECRET}", '
        'oauth_scope="PRINCIPAL_ROLE:ALL", '
        f'headers={{"Polaris-Realm"="{_POLARIS_REALM}"}}}}, '
        f'{{name="default_purge", type="iceberg-rest", uri="{polaris_vended_stack.catalog_uri}", '
        f'warehouse="{_POLARIS_DEFAULT_PURGE_CATALOG_NAME}", vended_credentials=true, '
        f'access_delegation="{VENDED_ACCESS_DELEGATION}", '
        f'oauth_client_id="{_POLARIS_CLIENT_ID}", '
        f'oauth_client_secret="{_POLARIS_CLIENT_SECRET}", '
        'oauth_scope="PRINCIPAL_ROLE:ALL", '
        f'headers={{"Polaris-Realm"="{_POLARIS_REALM}"}}}}, '
        f'{{name="alt_realm", type="iceberg-rest", uri="{polaris_vended_stack.catalog_uri}", '
        f'warehouse="{_POLARIS_ALT_CATALOG_NAME}", vended_credentials=true, '
        f'access_delegation="{VENDED_ACCESS_DELEGATION}", '
        f'oauth_client_id="{_POLARIS_CLIENT_ID}", '
        f'oauth_client_secret="{_POLARIS_CLIENT_SECRET}", '
        'oauth_scope="PRINCIPAL_ROLE:ALL", '
        f'headers={{"Polaris-Realm"="{_POLARIS_ALT_REALM}"}}}}, '
        f'{{name="missing_realm", type="iceberg-rest", uri="{polaris_vended_stack.catalog_uri}", '
        f'warehouse="{_POLARIS_CATALOG_NAME}", vended_credentials=true, '
        f'oauth_client_id="{_POLARIS_CLIENT_ID}", '
        f'oauth_client_secret="{_POLARIS_CLIENT_SECRET}", '
        'oauth_scope="PRINCIPAL_ROLE:ALL"}, '
        f'{{name="paginated_auto", type="iceberg-rest", uri="{polaris_vended_stack.catalog_uri}", '
        f'warehouse="{_POLARIS_PAGINATED_CATALOG_NAME}", vended_credentials=true, '
        f'access_delegation="{VENDED_ACCESS_DELEGATION}", '
        f'oauth_client_id="{_POLARIS_CLIENT_ID}", '
        f'oauth_client_secret="{_POLARIS_CLIENT_SECRET}", '
        'oauth_scope="PRINCIPAL_ROLE:ALL", '
        f'headers={{"Polaris-Realm"="{_POLARIS_REALM}"}}}}, '
        f'{{name="paginated_explicit", type="iceberg-rest", uri="{polaris_vended_stack.catalog_uri}", '
        f'warehouse="{_POLARIS_PAGINATED_CATALOG_NAME}", vended_credentials=true, '
        f'access_delegation="{VENDED_ACCESS_DELEGATION}", rest_page_size=2, '
        f'oauth_client_id="{_POLARIS_CLIENT_ID}", '
        f'oauth_client_secret="{_POLARIS_CLIENT_SECRET}", '
        'oauth_scope="PRINCIPAL_ROLE:ALL", '
        f'headers={{"Polaris-Realm"="{_POLARIS_REALM}"}}}}]'
    )
    with isolated_spark_connect_server(
        mode=sail_mode,
        envs={
            "SAIL_CATALOG__LIST": catalog_config,
            "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
        },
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


def test_polaris_require_header_and_multi_realm(spark: SparkSession) -> None:
    """Verify Polaris-Realm header works across realms and fails cleanly when omitted under require-header=true."""
    with pytest.raises(Exception, match=r"(?i)(realm|404|missing)"):
        spark.sql("SHOW NAMESPACES IN missing_realm").collect()

    ns = "alt_realm_ns"
    tbl = f"alt_realm.{ns}.items"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS alt_realm.{ns}").collect()
    try:
        spark.sql(f"CREATE TABLE {tbl} (id INT, label STRING) USING iceberg").collect()
        spark.sql(f"INSERT INTO {tbl} VALUES (1, 'alt_ok')").collect()  # noqa: S608
        rows = spark.sql(f"SELECT id, label FROM {tbl}").collect()  # noqa: S608
        assert [(r.id, r.label) for r in rows] == [(1, "alt_ok")]
    finally:
        spark.sql(f"DROP NAMESPACE IF EXISTS alt_realm.{ns} CASCADE").collect()


def test_polaris_multilevel_namespace_queries_and_dml(spark: SparkSession) -> None:
    """Verify 4+-part fully qualified table, view, wildcard, metadata, and DML queries on nested Polaris namespaces."""
    root = "multi_ns_root"
    mid = f"{root}.team"
    leaf = f"{mid}.sub"
    t1 = f"sail.{leaf}.events"
    t2 = f"sail.{leaf}.labels"
    v1 = f"sail.{leaf}.events_view"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS sail.{root}").collect()
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS sail.{mid}").collect()
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS sail.{leaf}").collect()
    try:
        spark.sql(f"CREATE TABLE {t1} (id INT, val STRING) USING iceberg").collect()
        spark.sql(f"CREATE TABLE {t2} (id INT, tag STRING) USING iceberg").collect()
        spark.sql(f"INSERT INTO {t1} VALUES (1, 'a'), (2, 'b'), (3, 'c')").collect()  # noqa: S608
        spark.sql(f"INSERT INTO {t2} VALUES (2, 'two'), (3, 'three')").collect()  # noqa: S608

        # Fully qualified 5-part SELECT, qualified column, wildcard, and JOIN.
        rows = spark.sql(f"SELECT {t1}.id, {t1}.val FROM {t1} ORDER BY {t1}.id").collect()  # noqa: S608
        assert [(r.id, r.val) for r in rows] == [(1, "a"), (2, "b"), (3, "c")]

        wc_rows = spark.sql(f"SELECT {t1}.* FROM {t1} ORDER BY id").collect()  # noqa: S608
        assert [(r.id, r.val) for r in wc_rows] == [(1, "a"), (2, "b"), (3, "c")]

        join_rows = spark.sql(
            f"SELECT {t1}.id, {t2}.tag FROM {t1} JOIN {t2} ON {t1}.id = {t2}.id ORDER BY {t1}.id"  # noqa: S608
        ).collect()
        assert [(r.id, r.tag) for r in join_rows] == [(2, "two"), (3, "three")]

        # DML (UPDATE, DELETE, MERGE) on 5-part nested namespace table.
        spark.sql(f"UPDATE {t1} SET val = 'b2' WHERE id = 2").collect()  # noqa: S608
        spark.sql(f"DELETE FROM {t1} WHERE id = 1").collect()  # noqa: S608
        spark.sql(
            f"MERGE INTO {t1} target USING (SELECT 2 AS id, 'b3' AS val UNION ALL SELECT 4, 'd') src "
            "ON target.id = src.id "
            "WHEN MATCHED THEN UPDATE SET val = src.val "
            "WHEN NOT MATCHED THEN INSERT *"
        ).collect()
        dml_rows = spark.sql(f"SELECT id, val FROM {t1} ORDER BY id").collect()  # noqa: S608
        assert [(r.id, r.val) for r in dml_rows] == [(2, "b3"), (3, "c"), (4, "d")]

        # Metadata table (6 parts) and persistent view (5 parts).
        snap_count = spark.sql(f"SELECT count(*) FROM {t1}.snapshots").collect()[0][0]  # noqa: S608
        assert snap_count >= 4

        spark.sql(f"CREATE VIEW {v1} AS SELECT id, val FROM {t1} WHERE id >= 3").collect()  # noqa: S608
        v_rows = spark.sql(f"SELECT id, val FROM {v1} ORDER BY id").collect()  # noqa: S608
        assert [(r.id, r.val) for r in v_rows] == [(3, "c"), (4, "d")]
    finally:
        spark.sql(f"DROP NAMESPACE IF EXISTS sail.{root} CASCADE").collect()


def test_polaris_drop_namespace_cascade_default_purge_and_nested(spark: SparkSession) -> None:
    """Verify DROP NAMESPACE CASCADE works on default Polaris (drop-with-purge=false) and nested trees."""
    root = "casc_default_root"
    child = f"{root}.nested"
    spark.sql(f"CREATE NAMESPACE default_purge.{root}").collect()
    spark.sql(f"CREATE NAMESPACE default_purge.{child}").collect()
    try:
        spark.sql(f"CREATE TABLE default_purge.{root}.t_root (id INT) USING iceberg").collect()
        spark.sql(f"INSERT INTO default_purge.{root}.t_root VALUES (1)").collect()  # noqa: S608
        spark.sql(f"CREATE TABLE default_purge.{child}.t_child (id INT) USING iceberg").collect()
        spark.sql(f"INSERT INTO default_purge.{child}.t_child VALUES (2)").collect()  # noqa: S608
        spark.sql(
            f"CREATE VIEW default_purge.{child}.v_child AS SELECT id FROM default_purge.{child}.t_child"  # noqa: S608
        ).collect()

        # Single recursive CASCADE must remove nested child namespaces, views, and tables
        # even when Polaris disables drop-with-purge by default.
        spark.sql(f"DROP NAMESPACE default_purge.{root} CASCADE").collect()
        listed = [r[0] for r in spark.sql("SHOW NAMESPACES IN default_purge").collect()]
        assert root not in listed
    finally:
        spark.sql(f"DROP NAMESPACE IF EXISTS default_purge.{root} CASCADE").collect()


def test_polaris_view_default_namespace_resolution(
    spark: SparkSession,
    new_session: SparkSession,
) -> None:
    """Verify Iceberg views preserve default-namespace and resolve unqualified tables from any session namespace."""
    ns1 = "view_ctx_ns1"
    ns2 = "view_ctx_ns2"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS sail.{ns1}").collect()
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS sail.{ns2}").collect()
    try:
        spark.sql(f"CREATE TABLE sail.{ns1}.shared_tbl (id INT, src STRING) USING iceberg").collect()
        spark.sql(f"INSERT INTO sail.{ns1}.shared_tbl VALUES (1, 'from_ns1')").collect()  # noqa: S608
        spark.sql(f"CREATE TABLE sail.{ns2}.shared_tbl (id INT, src STRING) USING iceberg").collect()
        spark.sql(f"INSERT INTO sail.{ns2}.shared_tbl VALUES (1, 'from_ns2')").collect()  # noqa: S608

        # Create a view in ns2 while current namespace is ns1, referencing unqualified `shared_tbl`.
        spark.sql(f"USE sail.{ns1}").collect()
        spark.sql(f"CREATE VIEW sail.{ns1}.v_local AS SELECT id, src FROM shared_tbl").collect()  # noqa: S608
        spark.sql(f"CREATE VIEW sail.{ns2}.v_cross AS SELECT id, src FROM shared_tbl").collect()  # noqa: S608

        # Fresh session switches to ns2 and queries both views, plus joins the view with ns2's own `shared_tbl`.
        new_session.sql(f"USE sail.{ns2}").collect()
        local_rows = new_session.sql(f"SELECT id, src FROM sail.{ns1}.v_local").collect()  # noqa: S608
        assert [(r.id, r.src) for r in local_rows] == [(1, "from_ns1")]

        cross_rows = new_session.sql(f"SELECT id, src FROM sail.{ns2}.v_cross").collect()  # noqa: S608
        assert [(r.id, r.src) for r in cross_rows] == [(1, "from_ns1")]

        joined = new_session.sql(
            f"SELECT v.src AS view_src, t.src AS outer_src FROM sail.{ns2}.v_cross v JOIN shared_tbl t ON v.id = t.id"  # noqa: S608
        ).collect()
        assert [(r.view_src, r.outer_src) for r in joined] == [("from_ns1", "from_ns2")]
    finally:
        spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns1} CASCADE").collect()
        spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns2} CASCADE").collect()


def test_polaris_sts_unavailable_s3_endpoint_routing(
    sail_mode: SailMode,
    polaris_vended_stack: _PolarisVendedStack,
) -> None:
    """Verify Polaris stsUnavailable catalogs route S3 via LoadTableResult.config without AWS_ENDPOINT."""
    catalog_config = (
        f'[{{name="no_sts", type="iceberg-rest", uri="{polaris_vended_stack.catalog_uri}", '
        f'warehouse="{_POLARIS_NO_STS_CATALOG_NAME}", vended_credentials=false, '
        f'oauth_client_id="{_POLARIS_CLIENT_ID}", '
        f'oauth_client_secret="{_POLARIS_CLIENT_SECRET}", '
        'oauth_scope="PRINCIPAL_ROLE:ALL", '
        f'headers={{"Polaris-Realm"="{_POLARIS_REALM}"}}}}]'
    )
    with (
        isolated_spark_connect_server(
            mode=sail_mode,
            envs={
                "SAIL_CATALOG__LIST": catalog_config,
                "SAIL_CATALOG__DEFAULT_CATALOG": "no_sts",
                "AWS_ACCESS_KEY_ID": SILO_ADMIN_USER,
                "AWS_SECRET_ACCESS_KEY": SILO_ADMIN_PASSWORD,
                "AWS_REGION": SILO_REGION,
                "AWS_ALLOW_HTTP": "true",
            },
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        session = sessions.create()
        ns = f"no_sts_ns_{sail_mode.replace('-', '_')}"
        session.sql(f"CREATE NAMESPACE IF NOT EXISTS no_sts.{ns}").collect()
        try:
            session.sql(f"CREATE TABLE no_sts.{ns}.items (id INT, v STRING) USING iceberg").collect()
            session.sql(f"INSERT INTO no_sts.{ns}.items VALUES (1, 'a'), (2, 'b')").collect()  # noqa: S608
            rows = session.sql(f"SELECT id, v FROM no_sts.{ns}.items ORDER BY id").collect()  # noqa: S608
            assert [(r.id, r.v) for r in rows] == [(1, "a"), (2, "b")]

            # Verify CTAS and CREATE OR REPLACE TABLE AS SELECT without AWS_ENDPOINT.
            session.sql(
                f"CREATE TABLE no_sts.{ns}.copied USING iceberg AS SELECT id, v FROM no_sts.{ns}.items"  # noqa: S608
            ).collect()
            copied_rows = session.sql(
                f"SELECT id, v FROM no_sts.{ns}.copied ORDER BY id"  # noqa: S608
            ).collect()
            assert [(r.id, r.v) for r in copied_rows] == [(1, "a"), (2, "b")]

            session.sql(
                f"CREATE OR REPLACE TABLE no_sts.{ns}.copied USING iceberg AS SELECT CAST(3 AS INT) AS id, 'c' AS v"
            ).collect()
            replaced_rows = session.sql(
                f"SELECT id, v FROM no_sts.{ns}.copied ORDER BY id"  # noqa: S608
            ).collect()
            assert [(r.id, r.v) for r in replaced_rows] == [(3, "c")]
        finally:
            session.sql(f"DROP NAMESPACE IF EXISTS no_sts.{ns} CASCADE").collect()


def test_polaris_mandatory_pagination(
    spark: SparkSession,
    sail_mode: SailMode,
) -> None:
    """Verify SHOW NAMESPACES/TABLES/VIEWS and DROP NAMESPACE CASCADE under Polaris LIST_PAGINATION_MAX_PAGE_SIZE=2."""
    root = f"page_root_{sail_mode.replace('-', '_')}"
    child_names = [f"c{i}" for i in range(4)]
    table_names = [f"t{i}" for i in range(4)]
    view_names = [f"v{i}" for i in range(4)]

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS paginated_auto.{root}").collect()
    try:
        for child in child_names:
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS paginated_auto.{root}.{child}").collect()
        for tbl in table_names:
            spark.sql(f"CREATE TABLE paginated_auto.{root}.{tbl} (id INT) USING iceberg").collect()
        for view in view_names:
            spark.sql(f"CREATE VIEW paginated_auto.{root}.{view} AS SELECT 1 AS id").collect()

        # Both auto-fallback (no rest_page_size) and explicit rest_page_size=2 list all items.
        for cat in ("paginated_auto", "paginated_explicit"):
            spark.sql(f"USE CATALOG {cat}").collect()
            ns_rows = spark.sql(f"SHOW NAMESPACES IN {root}").collect()
            assert sorted(r[0] for r in ns_rows) == sorted(f"{root}.{c}" for c in child_names)

            tbl_rows = spark.sql(f"SHOW TABLES IN {cat}.{root}").collect()
            listed_tables = sorted(r.tableName for r in tbl_rows)
            assert listed_tables == sorted(table_names + view_names)

            view_rows = spark.sql(f"SHOW VIEWS IN {cat}.{root}").collect()
            assert sorted(r.tableName for r in view_rows) == sorted(view_names)

        # Cascading drop across paginated children/tables/views must also succeed.
        spark.sql("USE CATALOG sail").collect()
        spark.sql(f"DROP NAMESPACE paginated_auto.{root} CASCADE").collect()
        spark.sql("USE CATALOG paginated_auto").collect()
        remaining = [r[0] for r in spark.sql("SHOW NAMESPACES").collect()]
        assert root not in remaining
    finally:
        spark.sql("USE CATALOG sail").collect()
        spark.sql(f"DROP NAMESPACE IF EXISTS paginated_auto.{root} CASCADE").collect()


def test_polaris_error_semantics(
    spark: SparkSession,
    sail_mode: SailMode,
) -> None:
    """Verify Iceberg REST 404/409 responses map to standard Spark SQL semantics against Polaris."""
    ns = f"err_sem_{sail_mode.replace('-', '_')}"
    missing_ns = f"no_such_ns_{sail_mode.replace('-', '_')}"

    # SHOW NAMESPACES IN missing namespace returns empty rather than failing.
    spark.sql("USE CATALOG sail").collect()
    assert spark.sql(f"SHOW NAMESPACES IN {missing_ns}").collect() == []

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS sail.{ns}").collect()
    try:
        # Missing source table on RENAME TO raises typed not-found error.
        with pytest.raises(Exception, match="not found"):
            spark.sql(f"ALTER TABLE sail.{ns}.does_not_exist RENAME TO sail.{ns}.still_missing").collect()

        # Creating a duplicate namespace, dropping missing table/view, and renaming onto an existing
        # table raise clean typed errors (not generic external errors).
        spark.sql(f"CREATE TABLE sail.{ns}.t1 (id INT) USING iceberg").collect()
        spark.sql(f"CREATE TABLE sail.{ns}.t2 (id INT) USING iceberg").collect()
        spark.sql(f"CREATE VIEW sail.{ns}.v1 AS SELECT 1 AS id").collect()
        spark.sql(f"CREATE VIEW IF NOT EXISTS sail.{ns}.v1 AS SELECT 2 AS id").collect()
        assert [r.id for r in spark.sql(f"SELECT id FROM sail.{ns}.v1").collect()] == [1]  # noqa: S608

        with pytest.raises(Exception, match="already exists"):
            spark.sql(f"CREATE NAMESPACE sail.{ns}").collect()

        with pytest.raises(Exception, match="already exists"):
            spark.sql(f"ALTER TABLE sail.{ns}.t1 RENAME TO sail.{ns}.t2").collect()

        with pytest.raises(Exception, match="not found"):
            spark.sql(f"DROP TABLE sail.{ns}.missing_tbl").collect()

        with pytest.raises(Exception, match="not found"):
            spark.sql(f"DROP VIEW sail.{ns}.missing_view").collect()

        with pytest.raises(Exception, match="not found"):
            spark.sql(f"CREATE TABLE sail.{missing_ns}.t (id INT) USING iceberg").collect()
    finally:
        spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE").collect()
