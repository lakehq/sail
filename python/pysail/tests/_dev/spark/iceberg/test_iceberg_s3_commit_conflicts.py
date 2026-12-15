# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

"""Real Docker Silo S3 and Moto Glue integration tests for Iceberg metadata commit
reconciliation and conflict handling.

Runs Sail against a real standalone Silo S3 container through a thin transparent HTTP/1.1
pass-through proxy. Fault hooks simulate S3 lost-acknowledgement retries (`503 -> 412`),
true concurrent-writer `412 Precondition Failed` conflicts, and unreadable metadata
readbacks without mocking `object_store` or S3 protocol behavior in Rust.
"""

from __future__ import annotations

import json
import re
import threading
import urllib.parse
import uuid
from dataclasses import dataclass, field
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Any

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from pyspark.sql import Row
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import HttpWaitStrategy

from pysail.testing._dev.containers.cloud_storage import s3_passthrough_proxy
from pysail.testing._dev.containers.silo_sts import (
    SILO_ADMIN_PASSWORD,
    SILO_ADMIN_USER,
    SILO_IMAGE,
    SILO_PORT,
    SILO_REGION,
    published_host,
    pull_image,
)
from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.spark.session import spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal

if TYPE_CHECKING:
    from collections.abc import Callable, Generator

    from pyspark.sql import SparkSession

    from pysail.testing._dev.containers.cloud_storage import S3PassthroughProxy

pytestmark = pytest.mark.integration

_BUCKET = "iceberg-s3-conflicts"
_GLUE_DB = "iceberg_412_db"
_S3_503_BODY = (
    b'<?xml version="1.0" encoding="UTF-8"?>'
    b"<Error><Code>ServiceUnavailable</Code>"
    b"<Message>Injected transient S3 503 after write</Message></Error>"
)
_S3_412_BODY = (
    b'<?xml version="1.0" encoding="UTF-8"?>'
    b"<Error><Code>PreconditionFailed</Code>"
    b"<Message>At least one of the pre-conditions you specified did not hold</Message></Error>"
)
_S3_403_BODY = (
    b'<?xml version="1.0" encoding="UTF-8"?>'
    b"<Error><Code>AccessDenied</Code>"
    b"<Message>Injected unreadable metadata readback</Message></Error>"
)
_UUID_VERSION_RE = re.compile(r"^(\d+)-")


@dataclass
class _S3IcebergEnv:
    s3: Any
    glue: Any
    proxy: S3PassthroughProxy
    spark: SparkSession
    competitor_spark: SparkSession
    _hook_lock: threading.Lock = field(default_factory=threading.Lock)
    _hook_errors: list[Exception] = field(default_factory=list)

    def clear_proxy(self) -> None:
        self.proxy.clear()
        self.proxy.clear_hooks()

    def reset(self) -> None:
        self.clear_proxy()
        with self._hook_lock:
            self._hook_errors.clear()

    def add_hook(
        self,
        predicate_or_method_key: Callable[[str, str, str], bool] | tuple[str, str],
        callback: Callable[[str, str, str, bytes], None],
    ) -> None:
        def _wrapped(method: str, bucket: str, key: str, body: bytes) -> None:
            try:
                callback(method, bucket, key, body)
            except Exception as exc:
                with self._hook_lock:
                    self._hook_errors.append(exc)
                raise

        self.proxy.add_before_forward(predicate_or_method_key, _wrapped)

    def raise_hook_errors(self) -> None:
        with self._hook_lock:
            errors = list(self._hook_errors)
        if errors:
            raise errors[0]


def _s3_client(endpoint: str) -> Any:
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=SILO_ADMIN_USER,
        aws_secret_access_key=SILO_ADMIN_PASSWORD,
        region_name=SILO_REGION,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def _glue_client(moto_endpoint: str) -> Any:
    return boto3.client(
        "glue",
        region_name=SILO_REGION,
        endpoint_url=moto_endpoint,
        aws_access_key_id=SILO_ADMIN_USER,
        aws_secret_access_key=SILO_ADMIN_PASSWORD,
    )


def _put_object(s3: Any, key: str, body: bytes, *, content_type: str = "application/json") -> None:
    s3.put_object(Bucket=_BUCKET, Key=key, Body=body, ContentType=content_type)


def _get_object(s3: Any, key: str) -> bytes | None:
    try:
        return s3.get_object(Bucket=_BUCKET, Key=key)["Body"].read()
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in {"NoSuchKey", "404", "NotFound"}:
            return None
        raise


def _list_keys(s3: Any, prefix: str) -> list[str]:
    keys: list[str] = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=_BUCKET, Prefix=prefix):
        keys.extend(obj["Key"] for obj in page.get("Contents", ()))
    return keys


def _s3_uri(prefix: str) -> str:
    return f"s3://{_BUCKET}/{prefix}"


def _key_from_s3_uri(uri: str) -> str:
    parsed = urllib.parse.urlparse(uri)
    assert parsed.scheme == "s3", uri
    assert parsed.netloc == _BUCKET, uri
    return parsed.path.lstrip("/")


def _read_metadata_json(s3: Any, key: str) -> dict[str, Any]:
    raw = _get_object(s3, key)
    assert raw is not None, f"missing metadata file {key}"
    return json.loads(raw.decode("utf-8"))


def _glue_metadata_location(glue: Any, table: str) -> str:
    params = glue.get_table(DatabaseName=_GLUE_DB, Name=table)["Table"].get("Parameters", {})
    return params["metadata_location"]


def _metadata_version_from_location(location: str) -> int:
    name = PurePosixPath(urllib.parse.urlparse(location).path).name
    match = _UUID_VERSION_RE.match(name)
    assert match is not None, f"unexpected metadata filename: {name}"
    return int(match.group(1))


@pytest.fixture(scope="module")
def silo_s3_endpoint() -> Generator[str, None, None]:
    pull_image(SILO_IMAGE)
    silo = (
        DockerContainer(SILO_IMAGE)
        .with_exposed_ports(SILO_PORT)
        .with_env("MINIO_ROOT_USER", SILO_ADMIN_USER)
        .with_env("MINIO_ROOT_PASSWORD", SILO_ADMIN_PASSWORD)
        .with_command("server /data")
        .waiting_for(HttpWaitStrategy(SILO_PORT, "/minio/health/ready").with_startup_timeout(120))
    )
    with silo:
        endpoint = f"http://{published_host(silo)}:{silo.get_exposed_port(SILO_PORT)}"
        _s3_client(endpoint).create_bucket(Bucket=_BUCKET)
        yield endpoint


@pytest.fixture(scope="module")
def s3_env(silo_s3_endpoint: str, moto_endpoint: str) -> Generator[_S3IcebergEnv, None, None]:
    s3 = _s3_client(silo_s3_endpoint)
    glue = _glue_client(moto_endpoint)
    catalogs = (
        '[{name="sail", type="memory", initial_database=["default"]},'
        f'{{name="glue", type="glue", catalog_id="123456789012", region="{SILO_REGION}", endpoint_url="{moto_endpoint}"}}]'
    )
    with (
        s3_passthrough_proxy(silo_s3_endpoint) as proxy,
        isolated_spark_connect_server(
            mode="local",
            envs={
                "AWS_ENDPOINT": proxy.endpoint,
                "AWS_ALLOW_HTTP": "true",
                "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
                "AWS_ACCESS_KEY_ID": SILO_ADMIN_USER,
                "AWS_SECRET_ACCESS_KEY": SILO_ADMIN_PASSWORD,
                "AWS_REGION": SILO_REGION,
                "AWS_EC2_METADATA_DISABLED": "true",
                "SAIL_CATALOG__LIST": catalogs,
                "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
            },
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        competitor_spark = sessions.create()
        spark.sql(f"CREATE DATABASE IF NOT EXISTS glue.{_GLUE_DB}")
        yield _S3IcebergEnv(
            s3=s3,
            glue=glue,
            proxy=proxy,
            spark=spark,
            competitor_spark=competitor_spark,
        )


@pytest.fixture
def clean_s3(s3_env: _S3IcebergEnv) -> Generator[_S3IcebergEnv, None, None]:
    s3_env.reset()
    try:
        yield s3_env
    finally:
        try:
            s3_env.raise_hook_errors()
        finally:
            s3_env.reset()


def _assert_no_deletes(proxy: S3PassthroughProxy) -> None:
    assert proxy.count(method="DELETE") == 0
    assert proxy.count(method="POST", key="") == 0


def _create_two_version_path_table(spark: SparkSession, prefix: str) -> str:
    table = f"iceberg_t_{uuid.uuid4().hex[:8]}"
    uri = _s3_uri(prefix)
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING ICEBERG LOCATION '{escape_sql_string_literal(uri)}'")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    return table


def test_s3_503_after_put_then_412_reconciles_without_deleting_snapshot_files(
    clean_s3: _S3IcebergEnv,
) -> None:
    """When an S3 conditional PUT lands on storage, returns HTTP 503, and object_store retries
    into HTTP 412 Precondition Failed, Sail reads back the metadata, confirms exact byte match,
    and succeeds without deleting manifest, manifest-list, metadata, or data files."""
    s3, proxy, spark = clean_s3.s3, clean_s3.proxy, clean_s3.spark
    prefix = f"self_412_{uuid.uuid4().hex[:8]}"
    table = _create_two_version_path_table(spark, prefix)
    v3_key = f"{prefix}/metadata/v3.metadata.json"

    clean_s3.clear_proxy()
    # First PUT writes the exact bytes to real Silo S3, then returns synthetic HTTP 503.
    # object_store retries the conditional PUT (If-None-Match: *) and real Silo replies 412.
    clean_s3.add_hook(("PUT", v3_key), lambda _m, _b, k, body: _put_object(s3, k, body))
    proxy.add_respond_once(lambda m, _b, k: m == "PUT" and k == v3_key, 503, _S3_503_BODY)

    spark.sql(f"INSERT INTO {table} VALUES (2)")

    assert proxy.count(method="PUT", key=v3_key, status=503) == 1
    assert proxy.count(method="PUT", key=v3_key, status=412) == 1
    assert proxy.count(method="GET", key=v3_key, status=200) >= 1
    _assert_no_deletes(proxy)

    v3_meta = _read_metadata_json(s3, v3_key)
    assert len(v3_meta["snapshots"]) == 2
    current_snap_id = v3_meta["current-snapshot-id"]
    current_snap = next(s for s in v3_meta["snapshots"] if s["snapshot-id"] == current_snap_id)
    assert _get_object(s3, _key_from_s3_uri(current_snap["manifest-list"])) is not None

    rows = spark.sql(f"SELECT id FROM {table} ORDER BY id").collect()
    assert rows == [Row(id=1), Row(id=2)]


def test_s3_real_412_conflict_cleans_only_own_manifests_and_retries(
    clean_s3: _S3IcebergEnv,
) -> None:
    """When a competing writer commits v3.metadata.json before Sail's conditional PUT, real Silo
    returns HTTP 412, Sail detects different bytes on readback, deletes only its own uncommitted
    .avro artifacts, and retries to commit v4 with all rows preserved."""
    s3, proxy, spark = clean_s3.s3, clean_s3.proxy, clean_s3.spark
    competitor = clean_s3.competitor_spark
    prefix = f"conflict_412_{uuid.uuid4().hex[:8]}"
    uri = _s3_uri(prefix)
    table = _create_two_version_path_table(spark, prefix)
    v3_key = f"{prefix}/metadata/v3.metadata.json"
    v4_key = f"{prefix}/metadata/v4.metadata.json"

    before_attempt_1 = set(_list_keys(s3, f"{prefix}/"))
    attempt_1_keys: set[str] = set()
    competitor_keys: set[str] = set()

    def _commit_competitor(_m: str, _b: str, _k: str, _body: bytes) -> None:
        before_competitor = set(_list_keys(s3, f"{prefix}/"))
        attempt_1_keys.update(before_competitor - before_attempt_1)
        competitor.createDataFrame([(99,)], "id BIGINT").write.format("iceberg").mode("append").save(uri)
        after_competitor = set(_list_keys(s3, f"{prefix}/"))
        competitor_keys.update(after_competitor - before_competitor)

    clean_s3.clear_proxy()
    clean_s3.add_hook(("PUT", v3_key), _commit_competitor)

    spark.sql(f"INSERT INTO {table} VALUES (42)")

    assert v3_key in competitor_keys
    assert proxy.count(method="PUT", key=v3_key, status=412) == 1
    assert proxy.count(method="PUT", key=v4_key, status=200) == 1

    attempt_1_avro = {k for k in attempt_1_keys if k.endswith(".avro")}
    attempt_1_parquet = {k for k in attempt_1_keys if k.endswith(".parquet")}
    assert attempt_1_avro, "expected uncommitted manifest/manifest-list .avro files from attempt 1"
    assert attempt_1_parquet, "expected data .parquet file from attempt 1"

    remaining_keys = set(_list_keys(s3, f"{prefix}/"))
    assert attempt_1_avro.isdisjoint(remaining_keys), (
        f"conflicted attempt must clean up its own uncommitted .avro artifacts: {attempt_1_avro & remaining_keys}"
    )
    assert attempt_1_parquet.issubset(remaining_keys)
    assert competitor_keys.issubset(remaining_keys)

    v4_meta = _read_metadata_json(s3, v4_key)
    assert len(v4_meta["snapshots"]) == 3

    rows = spark.sql(f"SELECT id FROM {table} ORDER BY id").collect()
    assert rows == [Row(id=1), Row(id=42), Row(id=99)]


@pytest.mark.parametrize("write_first", [True, False], ids=["written_then_403", "missing_404"])
def test_s3_412_with_unreadable_metadata_fails_without_deleting_files(
    clean_s3: _S3IcebergEnv,
    *,
    write_first: bool,
) -> None:
    """When conditional PUT returns 412 and metadata readback cannot confirm bytes (either due
    to a read error after landing or 404 NotFound), Sail fails with unknown commit state without
    retrying or deleting any manifest, manifest-list, metadata, or data files."""
    s3, proxy, spark = clean_s3.s3, clean_s3.proxy, clean_s3.spark
    prefix = f"unreadable_412_{uuid.uuid4().hex[:8]}"
    table = _create_two_version_path_table(spark, prefix)
    v2_key = f"{prefix}/metadata/v2.metadata.json"
    v3_key = f"{prefix}/metadata/v3.metadata.json"
    v4_key = f"{prefix}/metadata/v4.metadata.json"
    before_parquet = {k for k in _list_keys(s3, f"{prefix}/data/") if k.endswith(".parquet")}

    clean_s3.clear_proxy()
    if write_first:
        clean_s3.add_hook(("PUT", v3_key), lambda _m, _b, k, body: _put_object(s3, k, body))
        proxy.add_respond_once(lambda m, _b, k: m == "PUT" and k == v3_key, 412, _S3_412_BODY)
        proxy.add_respond_once(lambda m, _b, k: m == "GET" and k == v3_key, 403, _S3_403_BODY)
    else:
        proxy.add_respond_once(lambda m, _b, k: m == "PUT" and k == v3_key, 412, _S3_412_BODY)

    with pytest.raises(Exception, match="could not confirm metadata publication"):
        spark.sql(f"INSERT INTO {table} VALUES (2)")

    assert proxy.count(method="PUT", key=v3_key, status=412) == 1
    assert proxy.count(method="PUT", key=v4_key) == 0
    _assert_no_deletes(proxy)

    assert _get_object(s3, v2_key) is not None
    after_parquet = {k for k in _list_keys(s3, f"{prefix}/data/") if k.endswith(".parquet")}
    assert len(after_parquet - before_parquet) == 1

    if write_first:
        v3_meta = _read_metadata_json(s3, v3_key)
        current_snap_id = v3_meta["current-snapshot-id"]
        current_snap = next(s for s in v3_meta["snapshots"] if s["snapshot-id"] == current_snap_id)
        assert _get_object(s3, _key_from_s3_uri(current_snap["manifest-list"])) is not None
        assert spark.sql(f"SELECT id FROM {table} ORDER BY id").collect() == [Row(id=1), Row(id=2)]
    else:
        assert _get_object(s3, v3_key) is None
        assert spark.sql(f"SELECT id FROM {table} ORDER BY id").collect() == [Row(id=1)]


def test_glue_alter_table_503_then_412_reconciles_without_deleting(
    clean_s3: _S3IcebergEnv,
) -> None:
    """Catalog-managed ALTER TABLE routes unique metadata writes through MetadataFileCommit, so
    a 503 -> 412 retried PUT reconciles via readback, advances Glue, and deletes nothing."""
    s3, glue, proxy, spark = clean_s3.s3, clean_s3.glue, clean_s3.proxy, clean_s3.spark
    prefix = f"glue_alter_412_{uuid.uuid4().hex[:8]}"
    table = f"items_{uuid.uuid4().hex[:8]}"
    uri = _s3_uri(prefix)
    spark.sql(
        f"CREATE TABLE glue.{_GLUE_DB}.{table} (id BIGINT) USING ICEBERG LOCATION '{escape_sql_string_literal(uri)}'"
    )

    initial_location = _glue_metadata_location(glue, table)
    next_version = _metadata_version_from_location(initial_location) + 1
    next_prefix = f"{prefix}/metadata/{next_version:05d}-"
    matched_keys: list[str] = []

    def _is_next_metadata_put(method: str, _bucket: str, key: str) -> bool:
        return method == "PUT" and key.startswith(next_prefix) and key.endswith(".metadata.json")

    def _write_before_503(_m: str, _b: str, key: str, body: bytes) -> None:
        matched_keys.append(key)
        _put_object(s3, key, body)

    clean_s3.clear_proxy()
    clean_s3.add_hook(_is_next_metadata_put, _write_before_503)
    proxy.add_respond_once(_is_next_metadata_put, 503, _S3_503_BODY)

    spark.sql(f"ALTER TABLE glue.{_GLUE_DB}.{table} SET TBLPROPERTIES ('custom.prop' = 'updated')")

    assert len(matched_keys) == 1
    next_key = matched_keys[0]
    assert proxy.count(method="PUT", key=next_key, status=503) == 1
    assert proxy.count(method="PUT", key=next_key, status=412) == 1
    assert proxy.count(method="GET", key=next_key, status=200) >= 1
    _assert_no_deletes(proxy)

    updated_location = _glue_metadata_location(glue, table)
    assert updated_location != initial_location
    assert _key_from_s3_uri(updated_location) == next_key

    updated_meta = _read_metadata_json(s3, next_key)
    assert updated_meta["properties"].get("custom.prop") == "updated"


def test_glue_alter_table_unreadable_put_does_not_delete_or_advance_catalog(
    clean_s3: _S3IcebergEnv,
) -> None:
    """When a catalog-managed ALTER TABLE metadata PUT fails with 412 and readback fails,
    Sail returns an error without deleting the metadata file or advancing the Glue pointer."""
    s3, glue, proxy, spark = clean_s3.s3, clean_s3.glue, clean_s3.proxy, clean_s3.spark
    prefix = f"glue_alter_unreadable_{uuid.uuid4().hex[:8]}"
    table = f"items_{uuid.uuid4().hex[:8]}"
    uri = _s3_uri(prefix)
    spark.sql(
        f"CREATE TABLE glue.{_GLUE_DB}.{table} (id BIGINT) USING ICEBERG LOCATION '{escape_sql_string_literal(uri)}'"
    )

    initial_location = _glue_metadata_location(glue, table)
    next_version = _metadata_version_from_location(initial_location) + 1
    next_prefix = f"{prefix}/metadata/{next_version:05d}-"

    def _is_next_metadata(method: str) -> Callable[[str, str, str], bool]:
        return lambda m, _b, k: m == method and k.startswith(next_prefix) and k.endswith(".metadata.json")

    clean_s3.clear_proxy()
    clean_s3.add_hook(_is_next_metadata("PUT"), lambda _m, _b, k, body: _put_object(s3, k, body))
    proxy.add_respond_once(_is_next_metadata("PUT"), 412, _S3_412_BODY)
    proxy.add_respond_once(_is_next_metadata("GET"), 403, _S3_403_BODY)

    with pytest.raises(Exception):  # noqa: B017, PT011
        spark.sql(f"ALTER TABLE glue.{_GLUE_DB}.{table} SET TBLPROPERTIES ('custom.prop' = 'updated')")

    _assert_no_deletes(proxy)
    assert _glue_metadata_location(glue, table) == initial_location
