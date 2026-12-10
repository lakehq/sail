# SPDX-License-Identifier: Apache-2.0

"""Multi-version Hive Metastore fixtures for Delta Lake integration tests."""

from __future__ import annotations

import hashlib
import os
import re
import socket
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from testcontainers.core.container import DockerContainer

from pysail.testing.resources import resource
from pysail.testing.spark.session import spark_connect_server, spark_session_factory

if TYPE_CHECKING:
    from collections.abc import Generator

    from pyspark.sql import SparkSession

_HMS_METASTORE_PORT = 9083
_HMS_STARTUP_TIMEOUT = 180
_HMS_HOST = "127.0.0.1"


@dataclass(frozen=True)
class HmsVersionSpec:
    """Description of a Hive Metastore container version under test."""

    label: str
    image: str
    pinned_version: str


@dataclass(frozen=True)
class HmsVersionTarget:
    """Running HMS container + endpoint + warehouse directory."""

    spec: HmsVersionSpec
    endpoint: str
    warehouse_dir: Path


_HMS_VERSIONS = [
    HmsVersionSpec(label="hms-3.1.3", image="apache/hive:3.1.3", pinned_version="3.1"),
    HmsVersionSpec(label="hms-4.0.0", image="apache/hive:4.0.0", pinned_version="4.0"),
    HmsVersionSpec(label="hms-4.1.0", image="apache/hive:4.1.0", pinned_version="4.1"),
]


def _wait_for_port(host: str, port: int, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=2):
                return
        except OSError:
            time.sleep(1)
    msg = f"HMS did not start accepting connections on {host}:{port} within {timeout}s"
    raise TimeoutError(msg)


def _wait_for_sail_hms(remote: str, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        with spark_session_factory(remote) as sessions:
            spark = sessions.create()
            try:
                spark.sql("SHOW DATABASES").collect()
                spark.sql("SHOW DATABASES IN hms_pinned").collect()
            except Exception as exc:  # noqa: BLE001
                last_error = exc
            else:
                return
        time.sleep(1)
    msg = f"Sail HMS catalog did not become queryable within {timeout}s; last error: {last_error}"
    raise TimeoutError(msg)


def _umask_core_site_xml() -> str:
    return """<?xml version="1.0" encoding="UTF-8"?>
<configuration>
  <property>
    <name>fs.permissions.umask-mode</name>
    <value>000</value>
  </property>
</configuration>
"""


@pytest.fixture(
    scope="module",
    params=_HMS_VERSIONS,
    ids=[spec.label for spec in _HMS_VERSIONS],
)
@resource(name="hms-versions", weight=10)
def hms_version_target(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
) -> Generator[HmsVersionTarget, None, None]:
    """Start an HMS container for the requested Hive version with a shared warehouse."""
    spec: HmsVersionSpec = request.param
    warehouse_dir = tmp_path_factory.mktemp(f"hms_warehouse_{spec.label}")
    os.chmod(warehouse_dir, 0o1777)  # noqa: S103
    core_site = tmp_path_factory.mktemp(f"hms_conf_{spec.label}") / "core-site.xml"
    core_site.write_text(_umask_core_site_xml(), encoding="utf-8")

    container = (
        DockerContainer(spec.image)
        .with_kwargs(entrypoint=["sh", "-c", "umask 0000 && exec /entrypoint.sh"])
        .with_exposed_ports(_HMS_METASTORE_PORT)
        .with_env("SERVICE_NAME", "metastore")
        .with_env("VERBOSE", "true")
        .with_env("HADOOP_CONF_DIR", "/opt/hadoop/etc/hadoop")
        .with_env(
            "SERVICE_OPTS",
            f"-Dhive.metastore.warehouse.dir={warehouse_dir.as_uri()} "
            "-Dhive.metastore.disallow.incompatible.col.type.changes=false",
        )
        .with_volume_mapping(warehouse_dir, str(warehouse_dir), mode="rw")
        .with_volume_mapping(core_site, "/opt/hadoop/etc/hadoop/core-site.xml", mode="ro")
    )
    with container:
        port = int(container.get_exposed_port(_HMS_METASTORE_PORT))
        _wait_for_port(_HMS_HOST, port, _HMS_STARTUP_TIMEOUT)
        time.sleep(8)
        yield HmsVersionTarget(
            spec=spec,
            endpoint=f"{_HMS_HOST}:{port}",
            warehouse_dir=warehouse_dir,
        )


@pytest.fixture(scope="module")
def hms_version_remote(hms_version_target: HmsVersionTarget) -> Generator[str, None, None]:
    """Start a Sail server wired with both auto-detected and version-pinned HMS catalogs."""
    endpoint = hms_version_target.endpoint
    pinned = hms_version_target.spec.pinned_version
    catalogs_config = (
        f'[{{name="sail", type="hms", uris=["{endpoint}"], version="auto"}}, '
        f'{{name="hms_pinned", type="hms", uris=["{endpoint}"], version="{pinned}"}}]'
    )
    with spark_connect_server(
        envs={
            "SAIL_CATALOG__LIST": catalogs_config,
            "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
        },
    ) as server:
        _wait_for_sail_hms(server.remote, timeout=60)
        yield server.remote


@pytest.fixture(scope="module")
def spark(hms_version_remote: str) -> Generator[SparkSession, None, None]:
    """Return a Spark Connect session connected to the versioned HMS Sail server."""
    with spark_session_factory(hms_version_remote) as sessions:
        session = sessions.create()
        session.conf.set("spark.sql.session.timeZone", "UTC")
        yield session


@pytest.fixture
def hms_database(
    request: pytest.FixtureRequest,
    spark: SparkSession,
    hms_version_target: HmsVersionTarget,
) -> Generator[str, None, None]:
    """Create a unique HMS database rooted in the shared host-visible warehouse."""
    test = getattr(request.node, "originalname", None) or request.node.name
    safe = re.sub(r"[^0-9A-Za-z_]+", "_", test).strip("_").lower()
    digest = hashlib.sha1(request.node.nodeid.encode(), usedforsecurity=False).hexdigest()[:10]
    database = f"delta_{safe[:40]}_{digest}"
    db_dir = hms_version_target.warehouse_dir / database
    managed_db_dir = hms_version_target.warehouse_dir / f"{database}.db"
    location = db_dir.as_uri()

    spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")
    for directory in (db_dir, managed_db_dir):
        directory.mkdir(parents=True, exist_ok=True)
        os.chmod(directory, 0o1777)  # noqa: S103
    spark.sql(f"CREATE DATABASE {database} LOCATION '{location}'")
    yield database
    spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    root = Path(__file__).parent
    for item in items:
        if item.path.is_relative_to(root) and item.get_closest_marker("timeout") is None:
            item.add_marker(pytest.mark.timeout(600))
