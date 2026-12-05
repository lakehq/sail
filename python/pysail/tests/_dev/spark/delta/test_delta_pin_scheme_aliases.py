# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

"""Real Docker Silo S3 integration tests for DeltaPinKey scheme-alias canonicalization.

Verifies that reading a Delta table via S3 scheme aliases (``s3a://``, ``s3n://``) or
trailing-slash variants and appending into the same ``s3://`` table shares the statement's
snapshot pin and records ``isBlindAppend = false`` in both ``DESCRIBE HISTORY`` and the
underlying ``_delta_log`` commit JSON, while appending from a distinct S3 table records
``isBlindAppend = true``.
"""

from __future__ import annotations

import json
import uuid
from typing import TYPE_CHECKING, Any

import boto3
import pytest
from pyspark.sql import Row
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import HttpWaitStrategy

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
from pysail.testing.resources import resource
from pysail.testing.spark.session import spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal

if TYPE_CHECKING:
    from collections.abc import Generator

    from pyspark.sql import SparkSession

pytestmark = [pytest.mark.integration, pytest.mark.timeout(600)]

_BUCKET = "delta-pin-aliases"


def _s3_uri(prefix: str, *, scheme: str = "s3", trailing_slash: bool = False) -> str:
    suffix = "/" if trailing_slash else ""
    return f"{scheme}://{_BUCKET}/{prefix}{suffix}"


def _read_commit_info(s3: Any, prefix: str, version: int) -> dict[str, Any]:
    key = f"{prefix}/_delta_log/{version:020d}.json"
    body = s3.get_object(Bucket=_BUCKET, Key=key)["Body"].read().decode("utf-8")
    actions = [json.loads(line) for line in body.splitlines() if line.strip()]
    commit_infos = [action["commitInfo"] for action in actions if "commitInfo" in action]
    assert len(commit_infos) == 1, f"expected 1 commitInfo in {key}, got {commit_infos}"
    return commit_infos[0]


def _history_is_blind_append(spark: SparkSession, target: str, version: int) -> bool:
    rows = spark.sql(f"DESCRIBE HISTORY {target}").collect()
    matching = [row for row in rows if row.version == version]
    assert len(matching) == 1, f"expected version {version} in DESCRIBE HISTORY {target}, got {rows}"
    return bool(matching[0].isBlindAppend)


@pytest.fixture(scope="module")
@resource(name="delta-silo-s3", weight=10)
def silo_s3_env() -> Generator[tuple[Any, SparkSession], None, None]:
    pull_image(SILO_IMAGE)
    container = (
        DockerContainer(SILO_IMAGE)
        .with_exposed_ports(SILO_PORT)
        .with_env("MINIO_ROOT_USER", SILO_ADMIN_USER)
        .with_env("MINIO_ROOT_PASSWORD", SILO_ADMIN_PASSWORD)
        .with_command("server /data")
        .waiting_for(HttpWaitStrategy(SILO_PORT, "/minio/health/ready").with_startup_timeout(120))
    )
    with container:
        host_endpoint = f"http://{published_host(container)}:{container.get_exposed_port(SILO_PORT)}"
        s3 = boto3.client(
            "s3",
            endpoint_url=host_endpoint,
            aws_access_key_id=SILO_ADMIN_USER,
            aws_secret_access_key=SILO_ADMIN_PASSWORD,
            region_name=SILO_REGION,
        )
        s3.create_bucket(Bucket=_BUCKET)
        with (
            isolated_spark_connect_server(
                mode="local",
                envs={
                    "AWS_ENDPOINT_URL": host_endpoint,
                    "AWS_ALLOW_HTTP": "true",
                    "AWS_ACCESS_KEY_ID": SILO_ADMIN_USER,
                    "AWS_SECRET_ACCESS_KEY": SILO_ADMIN_PASSWORD,
                    "AWS_REGION": SILO_REGION,
                    "AWS_EC2_METADATA_DISABLED": "true",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            yield s3, sessions.create()


@pytest.mark.parametrize(
    ("read_scheme", "trailing_slash"),
    [
        ("s3a", False),
        ("s3n", False),
        ("s3a", True),
        ("s3n", True),
    ],
    ids=["s3a", "s3n", "s3a-trailing-slash", "s3n-trailing-slash"],
)
def test_dataframe_self_read_append_across_scheme_aliases(
    silo_s3_env: tuple[Any, SparkSession],
    read_scheme: str,
    trailing_slash: bool,  # noqa: FBT001
) -> None:
    """DataFrame self-read via s3a/s3n (with or without trailing slash) into s3 records isBlindAppend=false."""
    s3, spark = silo_s3_env
    prefix = f"df_alias_{read_scheme}_{int(trailing_slash)}_{uuid.uuid4().hex[:8]}"
    target_uri = _s3_uri(prefix, scheme="s3")
    read_uri = _s3_uri(prefix, scheme=read_scheme, trailing_slash=trailing_slash)

    spark.createDataFrame([(1,), (2,)], "id BIGINT").coalesce(1).write.format("delta").save(target_uri)

    (
        spark.read.format("delta")
        .load(read_uri)
        .selectExpr("id + 10 AS id")
        .coalesce(1)
        .write.format("delta")
        .mode("append")
        .save(target_uri)
    )

    commit_info = _read_commit_info(s3, prefix, 1)
    assert commit_info["isBlindAppend"] is False
    assert _history_is_blind_append(spark, f"delta.`{target_uri}`", 1) is False
    assert spark.read.format("delta").load(target_uri).orderBy("id").collect() == [
        Row(id=1),
        Row(id=2),
        Row(id=11),
        Row(id=12),
    ]


@pytest.mark.parametrize(
    ("read_scheme", "trailing_slash"),
    [
        ("s3a", False),
        ("s3n", False),
        ("s3a", True),
    ],
    ids=["s3a", "s3n", "s3a-trailing-slash"],
)
def test_sql_insert_self_read_across_scheme_aliases(
    silo_s3_env: tuple[Any, SparkSession],
    read_scheme: str,
    trailing_slash: bool,  # noqa: FBT001
) -> None:
    """SQL INSERT into an s3-backed catalog table reading delta.`s3a/s3n://...` records isBlindAppend=false."""
    s3, spark = silo_s3_env
    suffix = uuid.uuid4().hex[:8]
    prefix = f"sql_alias_{read_scheme}_{int(trailing_slash)}_{suffix}"
    table_name = f"s3_pin_alias_{suffix}"
    target_uri = _s3_uri(prefix, scheme="s3")
    read_uri = _s3_uri(prefix, scheme=read_scheme, trailing_slash=trailing_slash)

    spark.sql(
        f"CREATE TABLE {table_name} (id BIGINT) USING delta LOCATION '{escape_sql_string_literal(target_uri)}'"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1), (2)").collect()
        assert _read_commit_info(s3, prefix, 1)["isBlindAppend"] is True

        spark.sql(f"INSERT INTO {table_name} SELECT id + 10 FROM delta.`{read_uri}`").collect()

        commit_info = _read_commit_info(s3, prefix, 2)
        assert commit_info["isBlindAppend"] is False
        assert _history_is_blind_append(spark, table_name, 2) is False
        assert _history_is_blind_append(spark, f"delta.`{target_uri}`", 2) is False
        assert spark.table(table_name).orderBy("id").collect() == [
            Row(id=1),
            Row(id=2),
            Row(id=11),
            Row(id=12),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()


def test_append_from_different_s3_table_remains_blind_append(
    silo_s3_env: tuple[Any, SparkSession],
) -> None:
    """Control test: appending into s3://<bucket>/tbl from a different s3://<bucket>/other stays blind."""
    s3, spark = silo_s3_env
    suffix = uuid.uuid4().hex[:8]
    target_prefix = f"df_ctrl_target_{suffix}"
    other_prefix = f"df_ctrl_other_{suffix}"
    sql_target_prefix = f"sql_ctrl_target_{suffix}"
    sql_table = f"s3_pin_ctrl_{suffix}"

    target_uri = _s3_uri(target_prefix, scheme="s3")
    other_s3_uri = _s3_uri(other_prefix, scheme="s3")
    other_s3a_uri = _s3_uri(other_prefix, scheme="s3a")
    sql_target_uri = _s3_uri(sql_target_prefix, scheme="s3")

    spark.createDataFrame([(1,), (2,)], "id BIGINT").coalesce(1).write.format("delta").save(target_uri)
    spark.createDataFrame([(10,), (20,)], "id BIGINT").coalesce(1).write.format("delta").save(other_s3_uri)

    # DataFrame append reading from a distinct table under an alias scheme remains a blind append.
    (spark.read.format("delta").load(other_s3a_uri).coalesce(1).write.format("delta").mode("append").save(target_uri))
    assert _read_commit_info(s3, target_prefix, 1)["isBlindAppend"] is True
    assert _history_is_blind_append(spark, f"delta.`{target_uri}`", 1) is True
    assert spark.read.format("delta").load(target_uri).orderBy("id").collect() == [
        Row(id=1),
        Row(id=2),
        Row(id=10),
        Row(id=20),
    ]

    # SQL INSERT reading from a distinct table also remains a blind append.
    spark.sql(
        f"CREATE TABLE {sql_table} (id BIGINT) USING delta LOCATION '{escape_sql_string_literal(sql_target_uri)}'"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {sql_table} SELECT id FROM delta.`{other_s3a_uri}`").collect()
        assert _read_commit_info(s3, sql_target_prefix, 1)["isBlindAppend"] is True
        assert _history_is_blind_append(spark, sql_table, 1) is True
        assert spark.table(sql_table).orderBy("id").collect() == [Row(id=10), Row(id=20)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {sql_table}").collect()
