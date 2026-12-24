# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

"""Real Docker Silo S3 integration tests for Delta commit conflicts, v0 bootstrap races,
and `.crc` `domainMetadata` fast-path vs log-replay fallback.

Runs Sail against a real standalone Silo S3 container through a thin transparent HTTP/1.1
pass-through proxy. Conflict hooks upload a competing Delta commit directly to Silo right
before Sail's conditional `PUT` (`If-None-Match: *`) is forwarded, so real Silo itself
enforces the precondition and returns HTTP `412 Precondition Failed`.
"""

from __future__ import annotations

import io
import json
import threading
import uuid
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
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
from pysail.tests._dev.spark.delta.utils import _table_name

if TYPE_CHECKING:
    from collections.abc import Callable, Generator

    from pyspark.sql import SparkSession

    from pysail.testing._dev.containers.cloud_storage import S3PassthroughProxy

pytestmark = pytest.mark.integration

_BUCKET = "delta-s3-conflicts"
_ROW_ID_COL = "delta.rowTracking.materializedRowIdColumnName"
_ROW_COMMIT_VERSION_COL = "delta.rowTracking.materializedRowCommitVersionColumnName"


@dataclass
class _S3TestEnv:
    s3: Any
    proxy: S3PassthroughProxy
    spark: SparkSession
    _hook_lock: threading.Lock = field(default_factory=threading.Lock)
    _hook_errors: list[Exception] = field(default_factory=list)

    def clear_proxy(self) -> None:
        self.proxy.clear()
        self.proxy.clear_hooks()

    def reset(self) -> None:
        self.clear_proxy()
        with self._hook_lock:
            self._hook_errors.clear()

    def add_hook(self, method: str, key: str, callback: Callable[[bytes], None]) -> None:
        def _wrapped(_method: str, _bucket: str, _key: str, body: bytes) -> None:
            try:
                callback(body)
            except Exception as exc:
                with self._hook_lock:
                    self._hook_errors.append(exc)
                raise

        self.proxy.add_before_forward((method, key), _wrapped)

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


def _put_object(s3: Any, key: str, body: bytes, *, content_type: str = "application/json") -> None:
    s3.put_object(Bucket=_BUCKET, Key=key, Body=body, ContentType=content_type)


def _get_object(s3: Any, key: str) -> bytes | None:
    try:
        return s3.get_object(Bucket=_BUCKET, Key=key)["Body"].read()
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in {"NoSuchKey", "404", "NotFound"}:
            return None
        raise


def _delete_object(s3: Any, key: str) -> None:
    try:
        s3.delete_object(Bucket=_BUCKET, Key=key)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") not in {"NoSuchKey", "404", "NotFound"}:
            raise


def _list_keys(s3: Any, prefix: str) -> list[str]:
    keys: list[str] = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=_BUCKET, Prefix=prefix):
        keys.extend(obj["Key"] for obj in page.get("Contents", ()))
    return keys


def _s3_uri(prefix: str) -> str:
    return f"s3://{_BUCKET}/{prefix}"


def _log_key(prefix: str, filename: str) -> str:
    return f"{prefix}/_delta_log/{filename}"


def _read_s3_commit_actions(s3: Any, prefix: str, version: int) -> list[dict[str, Any]]:
    raw = _get_object(s3, _log_key(prefix, f"{version:020d}.json"))
    assert raw is not None, f"missing commit v{version} under {prefix}"
    return [json.loads(line) for line in raw.decode("utf-8").splitlines() if line.strip()]


def _read_s3_crc(s3: Any, prefix: str, version: int) -> dict[str, Any]:
    raw = _get_object(s3, _log_key(prefix, f"{version:020d}.crc"))
    assert raw is not None, f"missing crc v{version} under {prefix}"
    return json.loads(raw.decode("utf-8"))


def _write_s3_json_lines(s3: Any, prefix: str, filename: str, actions: list[dict[str, Any]]) -> None:
    payload = "".join(json.dumps(action) + "\n" for action in actions).encode("utf-8")
    _put_object(s3, _log_key(prefix, filename), payload, content_type="application/json")


def _write_s3_crc(s3: Any, prefix: str, version: int, crc: dict[str, Any]) -> None:
    _put_object(
        s3,
        _log_key(prefix, f"{version:020d}.crc"),
        json.dumps(crc).encode("utf-8"),
        content_type="application/json",
    )


def _s3_effective(s3: Any, prefix: str, action_key: str) -> dict[str, Any]:
    keys = [
        k
        for k in _list_keys(s3, f"{prefix}/_delta_log/")
        if k.endswith(".json") and k.rsplit("/", 1)[-1].removesuffix(".json").isdigit()
    ]
    for key in sorted(keys, reverse=True):
        raw = _get_object(s3, key)
        assert raw is not None
        for line in reversed(raw.decode("utf-8").splitlines()):
            if not line.strip():
                continue
            action = json.loads(line)
            if action_key in action:
                return action[action_key]
    msg = f"action {action_key!r} not found under {prefix}"
    raise AssertionError(msg)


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
def s3_env(silo_s3_endpoint: str) -> Generator[_S3TestEnv, None, None]:
    s3 = _s3_client(silo_s3_endpoint)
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
            },
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        yield _S3TestEnv(s3=s3, proxy=proxy, spark=sessions.create())


@pytest.fixture
def clean_s3(s3_env: _S3TestEnv) -> Generator[_S3TestEnv, None, None]:
    s3_env.reset()
    try:
        yield s3_env
    finally:
        try:
            s3_env.raise_hook_errors()
        finally:
            s3_env.reset()


def test_s3_row_tracking_blind_append_412_rebase_assigns_contiguous_row_ids(
    clean_s3: _S3TestEnv,
) -> None:
    """When a blind append loses a conditional PUT (`412 Precondition Failed`) to a concurrent
    writer on a row-tracking table, Sail reloads the winning commit and rebases its new file's
    `baseRowId`, `defaultRowCommitVersion`, and `rowIdHighWaterMark` contiguously above it."""
    s3, proxy, spark = clean_s3.s3, clean_s3.proxy, clean_s3.spark
    prefix = f"rt_rebase_{uuid.uuid4().hex[:8]}"
    uri = _s3_uri(prefix)

    # v0: create row-tracking table with 5 rows (baseRowId=0, highWaterMark=4).
    (
        spark.createDataFrame([(1,), (2,), (3,), (4,), (5,)], "id BIGINT")
        .coalesce(1)
        .write.format("delta")
        .option("delta.enableRowTracking", "true")
        .save(uri)
    )
    v0_actions = _read_s3_commit_actions(s3, prefix, 0)
    (v0_add,) = [a["add"] for a in v0_actions if "add" in a]
    assert v0_add["baseRowId"] == 0
    assert json.loads(v0_add["stats"])["numRecords"] == 5

    # Intercept the upcoming PUT for v1: commit a competing 10-row blind append directly to
    # Silo at v1 (baseRowId=5..14, highWaterMark=14) right before forwarding Sail's conditional
    # PUT so real Silo replies 412 and Sail must rebase onto v2.
    v1_key = _log_key(prefix, f"{1:020d}.json")

    def inject_competing_v1(_body: bytes) -> None:
        competing_actions = [
            {
                "add": {
                    "path": "competing-winner.parquet",
                    "partitionValues": {},
                    "size": 128,
                    "modificationTime": 1,
                    "dataChange": True,
                    "stats": json.dumps({"numRecords": 10}),
                    "baseRowId": 5,
                    "defaultRowCommitVersion": 1,
                }
            },
            {
                "domainMetadata": {
                    "domain": "delta.rowTracking",
                    "configuration": json.dumps({"rowIdHighWaterMark": 14}),
                    "removed": False,
                }
            },
            {"commitInfo": {"operation": "WRITE", "isBlindAppend": True}},
        ]
        _write_s3_json_lines(s3, prefix, f"{1:020d}.json", competing_actions)

    clean_s3.clear_proxy()
    clean_s3.add_hook("PUT", v1_key, inject_competing_v1)

    spark.createDataFrame([(100,)], "id BIGINT").coalesce(1).write.format("delta").mode("append").save(uri)

    assert proxy.count(method="PUT", key=v1_key, status=412) == 1
    v2_actions = _read_s3_commit_actions(s3, prefix, 2)
    (v2_add,) = [a["add"] for a in v2_actions if "add" in a]
    assert v2_add["baseRowId"] == 15
    assert v2_add["defaultRowCommitVersion"] == 2
    (v2_domain,) = [
        a["domainMetadata"] for a in v2_actions if a.get("domainMetadata", {}).get("domain") == "delta.rowTracking"
    ]
    assert v2_domain["removed"] is False
    assert json.loads(v2_domain["configuration"]) == {"rowIdHighWaterMark": 15}


def test_s3_row_tracking_update_412_rebases_postimage_version(clean_s3: _S3TestEnv) -> None:
    """A retry changes the updated row's version without changing the copied rows or any existing IDs."""
    s3, proxy, spark = clean_s3.s3, clean_s3.proxy, clean_s3.spark
    prefix = f"rt_update_{uuid.uuid4().hex[:8]}"
    uri = _s3_uri(prefix)
    (
        spark.createDataFrame([(1,), (2,), (3,)], "id BIGINT")
        .coalesce(1)
        .write.format("delta")
        .option("delta.enableRowTracking", "true")
        .option("delta.isolationLevel", "WriteSerializable")
        .save(uri)
    )
    query = f"SELECT id, _metadata.row_id, _metadata.row_commit_version FROM delta.`{uri}` ORDER BY id"
    previous = spark.sql(query).collect()

    # A real Parquet file lets the final read validate the winning rows alongside the retried update.
    winner = io.BytesIO()
    pq.write_table(pa.table({"id": [4, 5]}), winner)
    _put_object(s3, f"{prefix}/winner.parquet", winner.getvalue(), content_type="application/octet-stream")
    key = _log_key(prefix, f"{1:020d}.json")

    def inject_winner(body: bytes) -> None:
        add = next(a["add"] for a in map(json.loads, body.splitlines()) if "add" in a)
        assert add["defaultRowCommitVersion"] == 1
        _write_s3_json_lines(
            s3,
            prefix,
            f"{1:020d}.json",
            [
                {"commitInfo": {"operation": "WRITE", "isBlindAppend": True}},
                {
                    "add": {
                        "path": "winner.parquet",
                        "size": len(winner.getvalue()),
                        "dataChange": True,
                        "partitionValues": {},
                        "modificationTime": 1,
                        "stats": json.dumps({"numRecords": 2}),
                        "baseRowId": 3,
                        "defaultRowCommitVersion": 1,
                    }
                },
                {
                    "domainMetadata": {
                        "domain": "delta.rowTracking",
                        "configuration": json.dumps({"rowIdHighWaterMark": 4}),
                        "removed": False,
                    }
                },
            ],
        )

    clean_s3.clear_proxy()
    clean_s3.add_hook("PUT", key, inject_winner)
    spark.sql(f"UPDATE delta.`{uri}` SET id = 6 WHERE id = 1").collect()

    assert proxy.count(method="PUT", key=key, status=412) == 1
    actions = _read_s3_commit_actions(s3, prefix, 2)
    (add,) = [a["add"] for a in actions if "add" in a]
    assert add["baseRowId"] == 5
    assert add["defaultRowCommitVersion"] == 2
    (domain,) = [
        a["domainMetadata"] for a in actions if a.get("domainMetadata", {}).get("domain") == "delta.rowTracking"
    ]
    assert json.loads(domain["configuration"]) == {"rowIdHighWaterMark": 7}
    assert spark.sql(query).collect() == [previous[1], previous[2], (4, 3, 1), (5, 4, 1), (6, previous[0].row_id, 2)]


def test_s3_clustering_insert_412_rejects_concurrent_clustering_domain_metadata(
    clean_s3: _S3TestEnv,
) -> None:
    """A retrying blind-append INSERT computed against stale clustering columns must fail with
    a `delta.clustering` domain-metadata conflict when a concurrent writer changes clustering
    columns, and a non-blind REPLACE TABLE must fail without retrying on a 412 collision."""
    s3, proxy, spark = clean_s3.s3, clean_s3.proxy, clean_s3.spark
    prefix = f"clust_conflict_{uuid.uuid4().hex[:8]}"
    uri = _s3_uri(prefix)
    table_name = _table_name("s3_clust_conflict")

    spark.sql(
        f"CREATE TABLE {table_name} (id BIGINT, region STRING) USING delta LOCATION '{escape_sql_string_literal(uri)}'"
    ).collect()
    try:
        protocol = _s3_effective(s3, prefix, "protocol")
        writer_features = sorted(set(protocol.get("writerFeatures") or []) | {"clustering", "domainMetadata"})
        _write_s3_json_lines(
            s3,
            prefix,
            f"{1:020d}.json",
            [
                {"protocol": {**protocol, "minWriterVersion": 7, "writerFeatures": writer_features}},
                {
                    "domainMetadata": {
                        "domain": "delta.clustering",
                        "configuration": json.dumps({"clusteringColumns": [["id"]]}),
                        "removed": False,
                    }
                },
            ],
        )

        # 1. Blind-append INSERT loses v2 conditional PUT to a concurrent clustering-column update
        # (`[["id"], ["region"]]`) -> retry runs conflict checker and fails with delta.clustering conflict.
        v2_key = _log_key(prefix, f"{2:020d}.json")

        def inject_clustering_update(_body: bytes) -> None:
            _write_s3_json_lines(
                s3,
                prefix,
                f"{2:020d}.json",
                [
                    {
                        "domainMetadata": {
                            "domain": "delta.clustering",
                            "configuration": json.dumps({"clusteringColumns": [["id"], ["region"]]}),
                            "removed": False,
                        }
                    }
                ],
            )

        clean_s3.clear_proxy()
        clean_s3.add_hook("PUT", v2_key, inject_clustering_update)
        with pytest.raises(Exception, match=r"delta\.clustering"):
            spark.sql(f"INSERT INTO {table_name} VALUES (1, 'us'), (2, 'eu')").collect()
        assert proxy.count(method="PUT", key=v2_key, status=412) == 1
        assert _get_object(s3, _log_key(prefix, f"{3:020d}.json")) is None

        # 2. Non-blind REPLACE TABLE losing v3 conditional PUT is not retried (`effective_max_retries=0`).
        v3_key = _log_key(prefix, f"{3:020d}.json")

        def inject_competing_v3(_body: bytes) -> None:
            _write_s3_json_lines(
                s3,
                prefix,
                f"{3:020d}.json",
                [
                    {
                        "domainMetadata": {
                            "domain": "delta.clustering",
                            "configuration": json.dumps({"clusteringColumns": [["region"]]}),
                            "removed": False,
                        }
                    }
                ],
            )

        clean_s3.clear_proxy()
        clean_s3.add_hook("PUT", v3_key, inject_competing_v3)
        with pytest.raises(Exception, match=r"(?i)commit|attempt|conflict|already exists|clustering"):
            spark.sql(
                f"REPLACE TABLE {table_name} (id BIGINT, region STRING) USING delta "
                f"LOCATION '{escape_sql_string_literal(uri)}'"
            ).collect()
        assert proxy.count(method="PUT", key=v3_key, status=412) == 1
        assert _get_object(s3, _log_key(prefix, f"{4:020d}.json")) is None
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()


def test_s3_create_table_412_bootstrap_same_configuration_for_create(
    clean_s3: _S3TestEnv,
) -> None:
    """When a concurrent creator wins v0 (`412 Precondition Failed`) during table bootstrap,
    `same_configuration_for_create` ignores only differing generated materialized row-tracking
    column names and rejects extra, missing, or modified table properties."""
    s3, proxy, spark = clean_s3.s3, clean_s3.proxy, clean_s3.spark
    one_row = spark.createDataFrame([(42,)], "id BIGINT").coalesce(1)

    def _winner_v0_from_attempt(req_body: bytes, mutate_config: Callable[[dict[str, str]], None]) -> bytes:
        actions = [json.loads(line) for line in req_body.decode("utf-8").splitlines() if line.strip()]
        protocol = next(a["protocol"] for a in actions if "protocol" in a)
        metadata = next(a["metaData"] for a in actions if "metaData" in a)
        metadata["id"] = str(uuid.uuid4())
        mutate_config(metadata["configuration"])
        winner = [
            {"protocol": protocol},
            {"metaData": metadata},
            {"commitInfo": {"operation": "CREATE TABLE"}},
        ]
        return "".join(json.dumps(action) + "\n" for action in winner).encode("utf-8")

    # 1. Identical logical configuration with DIFFERENT generated materialized column names -> adopted!
    same_prefix = f"boot_same_{uuid.uuid4().hex[:8]}"
    same_v0_key = _log_key(same_prefix, f"{0:020d}.json")

    def inject_same_diff_mat(req_body: bytes) -> None:
        def mutate(cfg: dict[str, str]) -> None:
            cfg[_ROW_ID_COL] = "_row-id-col-winner-0001"
            cfg[_ROW_COMMIT_VERSION_COL] = "_row-commit-version-col-winner-0001"

        _put_object(s3, same_v0_key, _winner_v0_from_attempt(req_body, mutate))

    clean_s3.clear_proxy()
    clean_s3.add_hook("PUT", same_v0_key, inject_same_diff_mat)
    one_row.write.format("delta").option("delta.enableRowTracking", "true").save(_s3_uri(same_prefix))

    assert proxy.count(method="PUT", key=same_v0_key, status=412) == 1
    v1_actions = _read_s3_commit_actions(s3, same_prefix, 1)
    assert not any("protocol" in a or "metaData" in a for a in v1_actions)
    (v1_add,) = [a["add"] for a in v1_actions if "add" in a]
    assert v1_add["baseRowId"] == 0
    assert v1_add["defaultRowCommitVersion"] == 1
    eff_cfg = _s3_effective(s3, same_prefix, "metaData")["configuration"]
    assert eff_cfg[_ROW_ID_COL] == "_row-id-col-winner-0001"
    assert eff_cfg[_ROW_COMMIT_VERSION_COL] == "_row-commit-version-col-winner-0001"
    assert spark.read.format("delta").load(_s3_uri(same_prefix)).collect() == [Row(id=42)]

    # 2. Extra property on winning v0 (`right_extra`), missing property on winning v0 (`left_extra`),
    # and differing property value (`right_different`) must all be rejected with metadata conflict.
    mismatch_cases: list[tuple[str, dict[str, str], Callable[[dict[str, str]], None]]] = [
        (
            "right_extra",
            {"delta.enableRowTracking": "true"},
            lambda cfg: cfg.update({"delta.appendOnly": "true"}),
        ),
        (
            "left_extra",
            {"delta.enableRowTracking": "true", "delta.appendOnly": "true"},
            lambda cfg: cfg.pop("delta.appendOnly", None),
        ),
        (
            "right_different",
            {"delta.enableRowTracking": "true"},
            lambda cfg: cfg.update({"delta.enableRowTracking": "false"}),
        ),
    ]
    for label, writer_opts, mutator in mismatch_cases:
        bad_prefix = f"boot_{label}_{uuid.uuid4().hex[:8]}"
        bad_v0_key = _log_key(bad_prefix, f"{0:020d}.json")

        def make_hook(target_key: str, fn: Callable[[dict[str, str]], None]) -> Callable[[bytes], None]:
            def _hook(req_body: bytes) -> None:
                _put_object(s3, target_key, _winner_v0_from_attempt(req_body, fn))

            return _hook

        clean_s3.clear_proxy()
        clean_s3.add_hook("PUT", bad_v0_key, make_hook(bad_v0_key, mutator))
        writer = one_row.write.format("delta")
        for opt_k, opt_v in writer_opts.items():
            writer = writer.option(opt_k, opt_v)
        with pytest.raises(Exception, match=r"(?i)metadata|conflict"):
            writer.save(_s3_uri(bad_prefix))
        assert proxy.count(method="PUT", key=bad_v0_key, status=412) == 1, label
        assert _get_object(s3, _log_key(bad_prefix, f"{1:020d}.json")) is None, label


def test_s3_create_table_412_bootstrap_clustering_domain_metadata_conflict(
    clean_s3: _S3TestEnv,
) -> None:
    """When a concurrent creator wins v0 (`412 Precondition Failed`) with matching protocol and
    metadata, `creation_intent` must reject non-empty `delta.clustering` domain metadata with a
    domain-metadata conflict for both file-adding writes and empty `CREATE TABLE`, while adopting
    an empty `delta.clustering` (`[]`) bootstrap cleanly."""
    s3, proxy, spark = clean_s3.s3, clean_s3.proxy, clean_s3.spark
    row_df = spark.createDataFrame([(1, 10)], "id BIGINT, key BIGINT").coalesce(1)

    def _winner_v0_with_clustering(req_body: bytes, clustering_columns: list[list[str]]) -> bytes:
        actions = [json.loads(line) for line in req_body.decode("utf-8").splitlines() if line.strip()]
        protocol = next(a["protocol"] for a in actions if "protocol" in a)
        metadata = next(a["metaData"] for a in actions if "metaData" in a)
        metadata["id"] = str(uuid.uuid4())
        winner = [
            {"protocol": protocol},
            {"metaData": metadata},
            {
                "domainMetadata": {
                    "domain": "delta.clustering",
                    "configuration": json.dumps({"clusteringColumns": clustering_columns}),
                    "removed": False,
                }
            },
            {"commitInfo": {"operation": "CREATE TABLE"}},
        ]
        return "".join(json.dumps(action) + "\n" for action in winner).encode("utf-8")

    # 1. Winning v0 sets non-empty clustering columns `[["key"]]` while retrying CREATE adds files
    # whose stats were computed without `key` required -> fails with ConcurrentDomainMetadata.
    conflict_prefix = f"boot_clust_conflict_{uuid.uuid4().hex[:8]}"
    conflict_v0_key = _log_key(conflict_prefix, f"{0:020d}.json")

    def inject_non_empty_clustering(req_body: bytes) -> None:
        _put_object(s3, conflict_v0_key, _winner_v0_with_clustering(req_body, [["key"]]))

    clean_s3.clear_proxy()
    clean_s3.add_hook("PUT", conflict_v0_key, inject_non_empty_clustering)
    with pytest.raises(Exception, match=r"(?i)domain\s*metadata|delta\.clustering"):
        (
            row_df.write.format("delta")
            .option("delta.feature.clustering", "supported")
            .option("delta.dataSkippingNumIndexedCols", "0")
            .save(_s3_uri(conflict_prefix))
        )
    assert proxy.count(method="PUT", key=conflict_v0_key, status=412) == 1
    assert _get_object(s3, _log_key(conflict_prefix, f"{1:020d}.json")) is None

    # 2. Positive control: winning v0 with empty `delta.clustering` (`[]`) and matching
    # protocol/metadata is adopted cleanly and commits the writer's data at v1.
    empty_prefix = f"boot_clust_empty_{uuid.uuid4().hex[:8]}"
    empty_v0_key = _log_key(empty_prefix, f"{0:020d}.json")

    def inject_empty_clustering(req_body: bytes) -> None:
        _put_object(s3, empty_v0_key, _winner_v0_with_clustering(req_body, []))

    clean_s3.clear_proxy()
    clean_s3.add_hook("PUT", empty_v0_key, inject_empty_clustering)
    (
        row_df.write.format("delta")
        .option("delta.feature.clustering", "supported")
        .option("delta.dataSkippingNumIndexedCols", "0")
        .save(_s3_uri(empty_prefix))
    )
    assert proxy.count(method="PUT", key=empty_v0_key, status=412) == 1
    v1_actions = _read_s3_commit_actions(s3, empty_prefix, 1)
    assert not any("protocol" in a or "metaData" in a for a in v1_actions)
    assert spark.read.format("delta").load(_s3_uri(empty_prefix)).collect() == [Row(id=1, key=10)]

    # 3. Empty `CREATE TABLE` with `delta.feature.clustering = 'supported'` losing v0 to a
    # concurrent winner with non-empty `delta.clustering` (`[["id"]]`) must reject cleanly without
    # committing a spurious v1.
    empty_ddl_conflict_prefix = f"boot_empty_ddl_conflict_{uuid.uuid4().hex[:8]}"
    empty_ddl_conflict_v0_key = _log_key(empty_ddl_conflict_prefix, f"{0:020d}.json")
    empty_ddl_conflict_table = _table_name("s3_boot_empty_ddl_conflict")

    def inject_empty_ddl_non_empty_clustering(req_body: bytes) -> None:
        _put_object(s3, empty_ddl_conflict_v0_key, _winner_v0_with_clustering(req_body, [["id"]]))

    clean_s3.clear_proxy()
    clean_s3.add_hook("PUT", empty_ddl_conflict_v0_key, inject_empty_ddl_non_empty_clustering)
    try:
        with pytest.raises(Exception, match=r"(?i)domain\s*metadata|delta\.clustering"):
            spark.sql(
                f"CREATE TABLE {empty_ddl_conflict_table} (id INT) USING delta "
                f"LOCATION '{escape_sql_string_literal(_s3_uri(empty_ddl_conflict_prefix))}' "
                "TBLPROPERTIES ('delta.feature.clustering' = 'supported')"
            ).collect()
        assert proxy.count(method="PUT", key=empty_ddl_conflict_v0_key, status=412) == 1
        assert _get_object(s3, _log_key(empty_ddl_conflict_prefix, f"{1:020d}.json")) is None
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {empty_ddl_conflict_table}").collect()

    # 4. Positive control for empty `CREATE TABLE`: winning v0 with empty `delta.clustering` (`[]`)
    # and matching protocol/metadata is adopted cleanly with `clusteringColumns == []`.
    empty_ddl_ok_prefix = f"boot_empty_ddl_ok_{uuid.uuid4().hex[:8]}"
    empty_ddl_ok_v0_key = _log_key(empty_ddl_ok_prefix, f"{0:020d}.json")
    empty_ddl_ok_table = _table_name("s3_boot_empty_ddl_ok")

    def inject_empty_ddl_empty_clustering(req_body: bytes) -> None:
        _put_object(s3, empty_ddl_ok_v0_key, _winner_v0_with_clustering(req_body, []))

    clean_s3.clear_proxy()
    clean_s3.add_hook("PUT", empty_ddl_ok_v0_key, inject_empty_ddl_empty_clustering)
    try:
        spark.sql(
            f"CREATE TABLE {empty_ddl_ok_table} (id INT) USING delta "
            f"LOCATION '{escape_sql_string_literal(_s3_uri(empty_ddl_ok_prefix))}' "
            "TBLPROPERTIES ('delta.feature.clustering' = 'supported')"
        ).collect()
        assert proxy.count(method="PUT", key=empty_ddl_ok_v0_key, status=412) == 1
        detail = spark.sql(f"DESCRIBE DETAIL {empty_ddl_ok_table}").first()
        assert detail is not None
        assert detail.clusteringColumns == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {empty_ddl_ok_table}").collect()


def test_s3_crc_domain_metadata_empty_vs_omitted_and_fast_path(
    clean_s3: _S3TestEnv,
) -> None:
    """Exact S3 HTTP GET counts prove `.crc` header acceptance (`domainMetadata: []`) vs
    log-replay fallback when `domainMetadata` is omitted for domainMetadata, rowTracking, or
    clustering protocols, and verify plain tables omit `domainMetadata`."""
    s3, proxy, spark = clean_s3.s3, clean_s3.proxy, clean_s3.spark
    one_row = spark.createDataFrame([(1,)], "id BIGINT").coalesce(1)

    # 1. Plain table without domainMetadata feature omits `"domainMetadata"` in its `.crc`.
    plain_prefix = f"crc_plain_{uuid.uuid4().hex[:8]}"
    one_row.write.format("delta").save(_s3_uri(plain_prefix))
    assert "domainMetadata" not in _read_s3_crc(s3, plain_prefix, 0)

    # 2. domainMetadata-enabled table writes `"domainMetadata": []` in `.crc`, and appending
    # uses the CRC fast path (0 HTTP GETs to v0.json!).
    dm_prefix = f"crc_empty_fast_{uuid.uuid4().hex[:8]}"
    one_row.write.format("delta").option("delta.feature.domainMetadata", "supported").save(_s3_uri(dm_prefix))
    one_row.write.format("delta").mode("append").save(_s3_uri(dm_prefix))
    assert _read_s3_crc(s3, dm_prefix, 1)["domainMetadata"] == []

    clean_s3.clear_proxy()
    one_row.write.format("delta").mode("append").save(_s3_uri(dm_prefix))
    assert proxy.count(method="GET", key=_log_key(dm_prefix, f"{0:020d}.json")) == 0
    assert proxy.count(method="GET", key=_log_key(dm_prefix, f"{1:020d}.crc")) >= 1
    assert _read_s3_crc(s3, dm_prefix, 2)["domainMetadata"] == []

    # 3. Omitting `"domainMetadata"` from `.crc` MUST be rejected (forcing GET of v0.json) for
    # all three features that may carry domain metadata: domainMetadata, rowTracking, clustering.
    for feature in ("domainMetadata", "rowTracking", "clustering"):
        feat_prefix = f"crc_omit_{feature}_{uuid.uuid4().hex[:8]}"
        if feature == "domainMetadata":
            one_row.write.format("delta").option("delta.feature.domainMetadata", "supported").save(_s3_uri(feat_prefix))
            one_row.write.format("delta").mode("append").save(_s3_uri(feat_prefix))
            latest_v = 1
        elif feature == "rowTracking":
            one_row.write.format("delta").option("delta.enableRowTracking", "true").save(_s3_uri(feat_prefix))
            one_row.write.format("delta").mode("append").save(_s3_uri(feat_prefix))
            latest_v = 1
        else:
            one_row.write.format("delta").option("delta.dataSkippingNumIndexedCols", "0").save(_s3_uri(feat_prefix))
            proto = _s3_effective(s3, feat_prefix, "protocol")
            wfeats = sorted(set(proto.get("writerFeatures") or []) | {"clustering", "domainMetadata"})
            _write_s3_json_lines(
                s3,
                feat_prefix,
                f"{1:020d}.json",
                [
                    {"protocol": {**proto, "minWriterVersion": 7, "writerFeatures": wfeats}},
                    {
                        "domainMetadata": {
                            "domain": "delta.clustering",
                            "configuration": json.dumps({"clusteringColumns": [["id"]]}),
                            "removed": False,
                        }
                    },
                ],
            )
            one_row.write.format("delta").mode("append").save(_s3_uri(feat_prefix))
            latest_v = 2

        # Delete older `.crc` files and rewrite latest `.crc` with ONLY `[feature]` in
        # `protocol.writerFeatures` and omitted `domainMetadata` so every arm of
        # `Protocol::may_have_domain_metadata()` is tested independently.
        for v in range(latest_v):
            _delete_object(s3, _log_key(feat_prefix, f"{v:020d}.crc"))
        crc = _read_s3_crc(s3, feat_prefix, latest_v)
        crc["protocol"] = {**crc["protocol"], "minWriterVersion": 7, "writerFeatures": [feature]}
        crc.pop("domainMetadata", None)
        _write_s3_crc(s3, feat_prefix, latest_v, crc)

        clean_s3.clear_proxy()
        one_row.write.format("delta").mode("append").save(_s3_uri(feat_prefix))
        assert proxy.count(method="GET", key=_log_key(feat_prefix, f"{0:020d}.json")) >= 1, (
            f"expected log-replay fallback for {feature}"
        )
        next_crc = _read_s3_crc(s3, feat_prefix, latest_v + 1)
        assert "domainMetadata" in next_crc
        if feature == "rowTracking":
            (add,) = [a["add"] for a in _read_s3_commit_actions(s3, feat_prefix, latest_v + 1) if "add" in a]
            assert add["baseRowId"] == 2
        elif feature == "clustering":
            assert any(d["domain"] == "delta.clustering" for d in next_crc["domainMetadata"])


def test_s3_crc_domain_metadata_removed_and_duplicate_fallback(
    clean_s3: _S3TestEnv,
) -> None:
    """`.crc` containing a `removed: true` domain entry or duplicate domain names must be
    rejected and fall back to JSON log replay (`GET` of v0.json >= 1)."""
    s3, proxy, spark = clean_s3.s3, clean_s3.proxy, clean_s3.spark
    one_row = spark.createDataFrame([(1,)], "id BIGINT").coalesce(1)

    bad_crc_cases: list[tuple[str, list[dict[str, Any]]]] = [
        (
            "removed_entry",
            [{"domain": "com.example.meta", "configuration": "{}", "removed": True}],
        ),
        (
            "duplicate_entry",
            [
                {"domain": "com.example.meta", "configuration": '{"v":1}', "removed": False},
                {"domain": "com.example.meta", "configuration": '{"v":2}', "removed": False},
            ],
        ),
    ]
    for label, bad_domains in bad_crc_cases:
        bad_prefix = f"crc_{label}_{uuid.uuid4().hex[:8]}"
        one_row.write.format("delta").option("delta.feature.domainMetadata", "supported").save(_s3_uri(bad_prefix))
        one_row.write.format("delta").mode("append").save(_s3_uri(bad_prefix))
        # Corrupt both v0.crc and v1.crc with invalid domainMetadata entries.
        for v in (0, 1):
            crc = _read_s3_crc(s3, bad_prefix, v)
            crc["domainMetadata"] = bad_domains
            _write_s3_crc(s3, bad_prefix, v, crc)

        clean_s3.clear_proxy()
        one_row.write.format("delta").mode("append").save(_s3_uri(bad_prefix))
        assert proxy.count(method="GET", key=_log_key(bad_prefix, f"{0:020d}.json")) >= 1, (
            f"expected log-replay fallback for {label}"
        )
        assert _read_s3_crc(s3, bad_prefix, 2)["domainMetadata"] == []
