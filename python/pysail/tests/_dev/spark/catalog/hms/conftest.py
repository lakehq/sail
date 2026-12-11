# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: EM102, FLY002, S105, S103, TRY003, TRY300
"""Pytest fixtures for HMS catalog interop tests."""

from __future__ import annotations

import hashlib
import os
import re
import socket
import time
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.utils import AnalysisException
from testcontainers.core.container import DockerContainer
from testcontainers.core.network import Network
from testcontainers.core.wait_strategies import HttpWaitStrategy

from pysail.testing._dev.spark.utils.jvm import classic_spark_mode, delta_spark_maven_coordinate
from pysail.testing.resources import resource
from pysail.testing.spark.session import spark_connect_server, spark_session_factory

if TYPE_CHECKING:
    from collections.abc import Generator


# ---------------------------------------------------------------------------
# HMS container
# ---------------------------------------------------------------------------
#
_HMS_IMAGE = "apache/hive:4.0.0"
_HMS_METASTORE_PORT = 9083
_HMS_STARTUP_TIMEOUT = 180  # seconds
# Use 127.0.0.1 explicitly instead of 'localhost' to avoid IPv6 resolution
# on macOS where Docker only binds exposed ports on IPv4 (0.0.0.0).
_HMS_HOST = "127.0.0.1"
_SILO_IMAGE = "pgsty/silo:RELEASE.2026-09-03T13-18-01Z"
_SILO_PORT = 9000
_SILO_USER = "admin"
_SILO_PASSWORD = "password"
_HMS_S3_BUCKET = "hms-warehouse"


def _hms_test_database_name(request: pytest.FixtureRequest, prefix: str, max_name_len: int) -> str:
    module = Path(str(request.node.fspath)).stem
    test = getattr(request.node, "originalname", None) or request.node.name
    safe_name = re.sub(r"[^0-9A-Za-z_]+", "_", f"{module}_{test}").strip("_").lower()
    digest = hashlib.sha1(request.node.nodeid.encode(), usedforsecurity=False).hexdigest()[:12]
    suffix = f"_{digest}"
    available = max_name_len - len(prefix) - len(suffix)
    return f"{prefix}{safe_name[:available]}{suffix}"


def _hadoop_aws_package() -> str:
    from pyspark.find_spark_home import _find_spark_home

    jars = list((Path(_find_spark_home()) / "jars").glob("hadoop-client-api-*.jar"))
    if len(jars) != 1:
        raise RuntimeError(f"Expected one Hadoop client API jar, found {jars}")
    version = jars[0].name.removeprefix("hadoop-client-api-").removesuffix(".jar")
    return f"org.apache.hadoop:hadoop-aws:{version}"


def _hms_s3_core_site_xml(endpoint: str) -> str:
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<configuration>
  <property>
    <name>fs.s3.impl</name>
    <value>org.apache.hadoop.fs.s3a.S3AFileSystem</value>
  </property>
  <property>
    <name>fs.s3a.impl</name>
    <value>org.apache.hadoop.fs.s3a.S3AFileSystem</value>
  </property>
  <property>
    <name>fs.AbstractFileSystem.s3.impl</name>
    <value>org.apache.hadoop.fs.s3a.S3A</value>
  </property>
  <property>
    <name>fs.s3a.endpoint</name>
    <value>{endpoint}</value>
  </property>
  <property>
    <name>fs.s3a.path.style.access</name>
    <value>true</value>
  </property>
  <property>
    <name>fs.s3a.connection.ssl.enabled</name>
    <value>false</value>
  </property>
  <property>
    <name>fs.s3a.access.key</name>
    <value>{_SILO_USER}</value>
  </property>
  <property>
    <name>fs.s3a.secret.key</name>
    <value>{_SILO_PASSWORD}</value>
  </property>
  <property>
    <name>fs.s3a.aws.credentials.provider</name>
    <value>org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider</value>
  </property>
</configuration>
"""


def _spark_s3_options(endpoint: str) -> dict[str, str]:
    return {
        "spark.jars.packages": _hadoop_aws_package(),
        "spark.hadoop.fs.s3.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.endpoint": endpoint,
        "spark.hadoop.fs.s3a.endpoint.region": "us-east-1",
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
        "spark.hadoop.fs.s3a.access.key": _SILO_USER,
        "spark.hadoop.fs.s3a.secret.key": _SILO_PASSWORD,
        "spark.hadoop.fs.s3a.aws.credentials.provider": ("org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"),
    }


def _wait_for_port(host: str, port: int, timeout: float) -> None:
    """Block until ``host:port`` accepts a TCP connection."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=2):
                return
        except OSError:
            time.sleep(1)
    msg = f"HMS did not start accepting connections on {host}:{port} within {timeout}s"
    raise TimeoutError(msg)


def _wait_for_hms_catalog_with_timeout(remote: str, timeout: float) -> None:
    """Block until Sail can successfully list HMS databases.

    We intentionally probe with ``SHOW DATABASES`` instead of an HMS-only
    ping. This verifies the full harness path (Sail Spark Connect server,
    catalog wiring, and HMS) rather than just metastore socket readiness.
    """
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        with spark_session_factory(remote) as sessions:
            spark = sessions.create()
            try:
                spark.sql("SHOW DATABASES").collect()
                return
            except AnalysisException as exc:
                last_error = exc
            except Exception as exc:  # noqa: BLE001
                last_error = exc
        time.sleep(1)

    raise TimeoutError(f"Sail HMS catalog did not become queryable within {timeout}s; last error: {last_error}")


@pytest.fixture(scope="session")
def hms_warehouse_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Return a host-visible warehouse path shared with HMS and Spark.

    This local-file harness needs host JVM Spark and the HMS container to see
    the same absolute ``file:`` path for managed-table directories.
    """
    path = tmp_path_factory.mktemp("hms_warehouse")
    os.chmod(path, 0o1777)  # sticky bit: writable by non-root HMS in container
    return path


# ---------------------------------------------------------------------------
# Silo-backed S3 warehouse
# ---------------------------------------------------------------------------


@pytest.fixture(scope="session")
def hms_s3_network() -> Generator[Network, None, None]:
    """Return a Docker network shared by Silo and Hive Metastore."""
    network = Network()
    network.create()
    try:
        yield network
    finally:
        network.remove()


@pytest.fixture(scope="session")
@resource(name="hms-spark", weight=10)
def hms_s3_silo_container(
    hms_s3_network: Network,
) -> Generator[DockerContainer, None, None]:
    """Start Silo for S3-backed HMS warehouse tests."""
    container = DockerContainer(_SILO_IMAGE)
    container.with_exposed_ports(_SILO_PORT)
    container.with_env("MINIO_ROOT_USER", _SILO_USER)
    container.with_env("MINIO_ROOT_PASSWORD", _SILO_PASSWORD)
    container.with_network(hms_s3_network)
    container.with_network_aliases("silo")
    container.with_command(["server", "/data", "--console-address", ":9001"])
    container.waiting_for(HttpWaitStrategy(_SILO_PORT, "/minio/health/ready").with_startup_timeout(120))
    with container:
        yield container


@pytest.fixture(scope="session")
def hms_s3_endpoint(hms_s3_silo_container: DockerContainer) -> str:
    """Return the host-visible Silo endpoint used by Sail and Spark."""
    host = hms_s3_silo_container.get_container_host_ip()
    port = hms_s3_silo_container.get_exposed_port(_SILO_PORT)
    return f"http://{host}:{port}"


@pytest.fixture(scope="session")
def hms_s3_internal_endpoint(_hms_s3_bucket: None) -> str:
    """Return the Silo endpoint visible to containers on the shared network."""
    del _hms_s3_bucket
    return f"http://silo:{_SILO_PORT}"


@pytest.fixture(scope="session")
def _hms_s3_bucket(
    hms_s3_silo_container: DockerContainer,
) -> None:
    """Create the S3 warehouse bucket with Silo's bundled mcli client."""
    for command in [
        ["mcli", "alias", "set", "local", f"http://127.0.0.1:{_SILO_PORT}", _SILO_USER, _SILO_PASSWORD],
        ["mcli", "mb", "--ignore-existing", f"local/{_HMS_S3_BUCKET}"],
    ]:
        exit_code, output = hms_s3_silo_container.exec(command)
        assert exit_code == 0, output.decode()


@pytest.fixture(scope="session")
def hms_s3_env(hms_s3_endpoint: str, _hms_s3_bucket: None) -> dict[str, str]:
    """Return AWS-compatible environment for Sail's S3 object-store client."""
    del _hms_s3_bucket
    return {
        "AWS_ACCESS_KEY_ID": _SILO_USER,
        "AWS_SECRET_ACCESS_KEY": _SILO_PASSWORD,
        "AWS_REGION": "us-east-1",
        "AWS_ENDPOINT": hms_s3_endpoint,
        "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
        "AWS_ALLOW_HTTP": "true",
    }


@pytest.fixture(scope="session")
def hms_s3_core_site_path(
    tmp_path_factory: pytest.TempPathFactory,
    hms_s3_internal_endpoint: str,
) -> Path:
    """Write a Hadoop core-site.xml that maps s3:// URIs to S3A/Silo."""
    path = tmp_path_factory.mktemp("hms_s3_conf") / "core-site.xml"
    path.write_text(_hms_s3_core_site_xml(hms_s3_internal_endpoint), encoding="utf-8")
    return path


@pytest.fixture(scope="session")
def hms_s3_container(
    hms_warehouse_dir: Path,
    hms_s3_network: Network,
    hms_s3_core_site_path: Path,
) -> Generator[DockerContainer, None, None]:
    """Start a Hive Metastore container with S3A wiring for s3:// locations."""
    s3a_classpath = ":".join(
        [
            "/opt/hadoop/share/hadoop/tools/lib/hadoop-aws-3.3.6.jar",
            "/opt/hadoop/share/hadoop/tools/lib/aws-java-sdk-bundle-1.12.367.jar",
        ]
    )
    container = DockerContainer(_HMS_IMAGE)
    container.with_exposed_ports(_HMS_METASTORE_PORT)
    container.with_env("SERVICE_NAME", "metastore")
    container.with_env("VERBOSE", "true")
    container.with_env("HADOOP_CONF_DIR", "/opt/hadoop/etc/hadoop")
    container.with_env("HADOOP_CLASSPATH", s3a_classpath)
    container.with_env("HIVE_AUX_JARS_PATH", s3a_classpath)
    container.with_env(
        "SERVICE_OPTS",
        f"-Dhive.metastore.warehouse.dir={hms_warehouse_dir.as_uri()} "
        "-Dmetastore.limit.partition.request=100 "
        "-Dhive.metastore.disallow.incompatible.col.type.changes=false",
    )
    container.with_network(hms_s3_network)
    container.with_volume_mapping(hms_warehouse_dir, str(hms_warehouse_dir), mode="rw")
    container.with_volume_mapping(
        hms_s3_core_site_path,
        "/opt/hadoop/etc/hadoop/core-site.xml",
        mode="ro",
    )
    container.start()

    port = int(container.get_exposed_port(_HMS_METASTORE_PORT))
    _wait_for_port(_HMS_HOST, port, _HMS_STARTUP_TIMEOUT)
    time.sleep(10)

    yield container
    container.stop()


@pytest.fixture(scope="session")
def hms_s3_metastore_endpoint(hms_s3_container: DockerContainer) -> str:
    """Return host:port for the S3-aware Hive Metastore Thrift endpoint."""
    port = hms_s3_container.get_exposed_port(_HMS_METASTORE_PORT)
    return f"{_HMS_HOST}:{port}"


# ---------------------------------------------------------------------------
# Sail server configured with HMS catalog
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def remote(
    hms_s3_metastore_endpoint: str,
    hms_s3_env: dict[str, str],
) -> Generator[str, None, None]:
    """Start a separate Sail server configured for HMS plus Silo-backed S3."""
    catalogs_config = f'[{{name="sail", type="hms", uris=["{hms_s3_metastore_endpoint}"]}}]'
    with spark_connect_server(
        envs={
            "SAIL_CATALOG__LIST": catalogs_config,
            **hms_s3_env,
        },
    ) as server:
        yield server.remote


@pytest.fixture(scope="module", autouse=True)
def _wait_for_hms_catalog(remote: str) -> None:
    _wait_for_hms_catalog_with_timeout(remote, 60)


# ---------------------------------------------------------------------------
# Reference (vanilla JVM) Spark session against the same HMS endpoint
# ---------------------------------------------------------------------------


# Derive the Spark/Scala-specific runtime jar coordinates from the installed
# pyspark version so this works across the Spark matrix (3.5.x uses Scala 2.12,
# 4.x uses Scala 2.13) instead of hardcoding a single Spark minor.
import pyspark as _pyspark  # noqa: E402

_SPARK_VERSION = _pyspark.__version__
_SPARK_MAJOR, _SPARK_MINOR_PART = _SPARK_VERSION.split(".")[:2]
_SCALA_BINARY = "2.12" if _SPARK_MAJOR == "3" else "2.13"
_SPARK_MINOR = f"{_SPARK_MAJOR}.{_SPARK_MINOR_PART}"
# Avro is a built-in but *external* datasource in Spark 2.4+: the runtime jar must
# be on the classpath for `USING AVRO`.
_AVRO_SPARK_PACKAGE = f"org.apache.spark:spark-avro_{_SCALA_BINARY}:{_SPARK_VERSION}"
# Iceberg runtime (latest stable 1.11.0); the artifact encodes the Spark minor and
# Scala binary versions. Resolved cleanly from Maven Central for Spark 4.1.
_ICEBERG_SPARK_PACKAGE = f"org.apache.iceberg:iceberg-spark-runtime-{_SPARK_MINOR}_{_SCALA_BINARY}:1.11.0"


@pytest.fixture(scope="session")
def jvm_spark(
    hms_s3_metastore_endpoint: str,
    hms_warehouse_dir: Path,
    hms_s3_endpoint: str,
) -> Generator[SparkSession, None, None]:
    """Single session-scoped JVM Spark with Hive + Delta + Iceberg loaded.

    Consolidates the former ``jvm_spark`` and ``delta_jvm_spark`` module-scoped
    fixtures into one session. ``SparkSession.getOrCreate()`` is a JVM singleton:
    ``spark.sql.extensions`` is applied exactly once, at first context creation, and
    a second fixture asking for a differently-extended session in the same process
    silently receives the FIRST session with its own extensions dropped -- while some
    runtime catalog config still leaks through, producing an inconsistent,
    operation-dependent failure (e.g. ``DeltaCatalog`` set but no Delta SQL parser
    extension, so ``MERGE``/``UPDATE``/generated columns break).

    One session-scoped unified session makes the extension/catalog set deterministic
    regardless of fixture or test ordering, which is the precondition for safely
    layering format interop on top without spawning further fragile per-format
    sessions.

    Iceberg is always loaded (not opt-in): the runtime jar resolves cleanly from
    Maven Central, the extension does not perturb non-Iceberg table resolution, and
    the full HMS suite passes with it enabled. Keeping it always-on ensures the
    Iceberg HMS interop path is exercised in CI rather than skipped by default.

    Trade-off accepted: plain parquet round-trip tests now run under ``DeltaCatalog``
    instead of the default Hive session catalog. ``DeltaCatalog`` delegates non-Delta
    tables to the underlying Hive catalog, so parquet/csv/json/avro behaviour is
    unchanged -- this is the same configuration the former ``delta_jvm_spark`` already
    relied on.
    """
    warehouse_uri = hms_warehouse_dir.as_uri()

    extensions = [
        "io.delta.sql.DeltaSparkSessionExtension",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    ]
    spark_packages = [
        delta_spark_maven_coordinate(_SPARK_VERSION),
        _hadoop_aws_package(),
        # Avro is a built-in but *external* datasource in Spark 2.4+: the runtime jar
        # must be on the classpath for `USING AVRO`.
        _AVRO_SPARK_PACKAGE,
        _ICEBERG_SPARK_PACKAGE,
    ]

    with classic_spark_mode():
        builder = (
            SparkSession.builder.master("local[1]")
            .appName("hms-jvm-unified")
            .config("spark.sql.catalogImplementation", "hive")
            # Both extension sets coexist in one session; extensions load once at
            # context creation, so this list is the single source of truth.
            .config("spark.sql.extensions", ",".join(extensions))
            # Delta keeps the default ``spark_catalog`` (proven by the former
            # ``delta_jvm_spark``); ``DeltaCatalog`` delegates non-Delta tables to Hive.
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
            # Iceberg gets a NAMED catalog so it never fights Delta over ``spark_catalog``
            # ownership. It points at the same HMS thrift endpoint; both engines share
            # table registrations and the S3 (Silo) metadata files.
            .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.iceberg.type", "hive")
            .config("spark.sql.catalog.iceberg.uri", f"thrift://{hms_s3_metastore_endpoint}")
            .config("spark.sql.catalog.iceberg.warehouse", warehouse_uri)
            .config(
                "spark.hadoop.hive.metastore.uris",
                f"thrift://{hms_s3_metastore_endpoint}",
            )
            .config("spark.jars.packages", ",".join(spark_packages))
            .config("spark.sql.warehouse.dir", warehouse_uri)
            .config("spark.databricks.delta.snapshotPartitions", "1")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.enabled", "false")
            .config(
                "spark.hadoop.javax.jdo.option.ConnectionURL",
                f"jdbc:derby:;databaseName={hms_warehouse_dir}/metastore_s3_db;create=true",
            )
        )
        for key, value in _spark_s3_options(hms_s3_endpoint).items():
            if key == "spark.jars.packages":
                continue
            builder = builder.config(key, value)
        spark = builder.enableHiveSupport().getOrCreate()
        spark.conf.set("spark.sql.session.timeZone", "UTC")

    yield spark

    spark.stop()


@pytest.fixture
def hms_s3_database(
    request: pytest.FixtureRequest,
    jvm_spark: SparkSession,
    spark: SparkSession,
) -> Generator[str, None, None]:
    """Create a unique HMS database whose managed table root is on S3."""
    database = _hms_test_database_name(request, prefix="hms_s3_", max_name_len=100)
    location = f"s3://{_HMS_S3_BUCKET}/{database}"

    jvm_spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")
    jvm_spark.sql(f"CREATE DATABASE {database} LOCATION '{location}'")

    yield database

    try:
        jvm_spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")
    except Exception:  # noqa: BLE001
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


# ---------------------------------------------------------------------------
# Shared test helpers
# ---------------------------------------------------------------------------


def _describe_extended_properties(spark: SparkSession, table_fqn: str) -> dict[str, str]:
    """Return DESCRIBE EXTENDED output as a dict, handling None values."""
    rows = spark.sql(f"DESCRIBE EXTENDED {table_fqn}").collect()
    props: dict[str, str] = {}
    for row in rows:
        key = (row.col_name or "").strip()
        value = (row.data_type or "").strip()
        if key:
            props[key] = value
    return props


def _describe_column_comments(spark: SparkSession, table_fqn: str) -> dict[str, str | None]:
    """Return column name -> comment mapping from DESCRIBE TABLE output."""
    rows = spark.sql(f"DESCRIBE TABLE {table_fqn}").collect()
    return {row.col_name: row.comment for row in rows if row.col_name and not row.col_name.startswith("#")}


def _assert_schema_matrix_shape(spark: SparkSession, table_fqn: str) -> None:
    """Assert the schema of the known schema_matrix table shape."""
    schema = spark.table(table_fqn).schema
    fields = {field.name: field for field in schema.fields}
    assert fields["amount"].dataType.simpleString() == "decimal(10,2)"
    assert fields["payload"].dataType.simpleString() == "struct<flag:boolean,score:int>"
    assert fields["tags"].dataType.simpleString() == "array<string>"
    assert fields["events"].dataType.simpleString() == "array<struct<kind:string,score:int>>"
    assert (
        fields["nested_combo"].dataType.simpleString()
        == "struct<items:array<struct<label:string,weight:decimal(5,2)>>,attrs:map<string,array<int>>>"
    )
    assert fields["attrs"].dataType.simpleString() == "map<string,int>"
    assert fields["nullable_note"].nullable


def _assert_schema_matrix_rows(rows) -> None:
    """Assert row values for the known schema_matrix INSERT."""
    from decimal import Decimal

    assert len(rows) == 2
    assert rows[0].id == 1
    assert rows[0].amount == Decimal("12.34")
    assert rows[0].payload.flag is True
    assert rows[0].payload.score == 7
    assert rows[0].tags == ["red", "blue"]
    assert [(e.kind, e.score) for e in rows[0].events] == [("click", 3), ("view", 5)]
    assert [(i.label, i.weight) for i in rows[0].nested_combo.items] == [
        ("first", Decimal("1.25")),
        ("second", Decimal("2.50")),
    ]
    assert rows[0].nested_combo.attrs == {"empty": [], "nums": [1, 2]}
    assert rows[0].attrs == {"x": 1, "y": 2}
    assert rows[0].nullable_note is None
    assert rows[1].id == 2
    assert rows[1].amount == Decimal("0.10")
    assert rows[1].payload.flag is False
    assert rows[1].tags == []
    assert rows[1].events == []
    assert rows[1].nested_combo.items == []
    assert rows[1].nested_combo.attrs == {}
    assert rows[1].attrs == {}
    assert rows[1].nullable_note == "present"


def _reference_catalog_table(reference_spark: SparkSession, database: str, table: str):
    """Return Spark's CatalogTable from the reference external catalog (JVM path)."""
    return (
        reference_spark._jsparkSession.sessionState()  # noqa: SLF001
        .catalog()
        .externalCatalog()
        .getTable(database, table)
    )


def _scala_option_to_string(option) -> str | None:
    """Convert a Scala Option to a Python string or None."""
    if option.isDefined():
        value = option.get()
        return value.toString() if hasattr(value, "toString") else str(value)
    return None


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    root = Path(__file__).parent
    for item in items:
        if item.path.is_relative_to(root):
            if item.get_closest_marker("timeout") is None:
                # Allow time for container startup and catalog readiness before test execution.
                item.add_marker(pytest.mark.timeout(600))
            item.add_marker(
                pytest.mark.spark(version="==4.1.*", reason="HMS reference fixture uses the Iceberg Spark 4.1 runtime")
            )
