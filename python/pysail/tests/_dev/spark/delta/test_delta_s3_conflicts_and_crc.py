# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

"""Deterministic S3 HTTP integration tests for Delta commit conflicts, v0 bootstrap races,
and `.crc` `domainMetadata` fast-path vs log-replay fallback (default PR CI).

Uses the Docker-free stdlib ``CloudHttpHarness`` with server-side ``412 Precondition Failed``
injection and exact HTTP request counters — zero threads, zero sleeps, zero flakiness.
"""

from __future__ import annotations

import json
import uuid
from typing import TYPE_CHECKING, Any

import pytest
from pyspark.sql import Row

from pysail.testing._dev.cloud_http_harness import CloudHttpHarness, FaultRule
from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.spark.session import spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _table_name

if TYPE_CHECKING:
    from collections.abc import Generator

    from pyspark.sql import SparkSession

_BUCKET = "delta-pr2-bucket"
_PRECONDITION_FAILED_XML = b"<Error><Code>PreconditionFailed</Code><Message>Precondition Failed</Message></Error>"
_ROW_ID_COL = "delta.rowTracking.materializedRowIdColumnName"
_ROW_COMMIT_VERSION_COL = "delta.rowTracking.materializedRowCommitVersionColumnName"


def _s3_uri(prefix: str) -> str:
    return f"s3://{_BUCKET}/{prefix}"


def _log_key(prefix: str, filename: str) -> str:
    return f"{prefix}/_delta_log/{filename}"


def _read_s3_commit_actions(cloud: CloudHttpHarness, prefix: str, version: int) -> list[dict[str, Any]]:
    raw = cloud.get_object(_BUCKET, _log_key(prefix, f"{version:020d}.json"))
    assert raw is not None, f"missing commit v{version} under {prefix}"
    return [json.loads(line) for line in raw.decode("utf-8").splitlines() if line.strip()]


def _read_s3_crc(cloud: CloudHttpHarness, prefix: str, version: int) -> dict[str, Any]:
    raw = cloud.get_object(_BUCKET, _log_key(prefix, f"{version:020d}.crc"))
    assert raw is not None, f"missing crc v{version} under {prefix}"
    return json.loads(raw.decode("utf-8"))


def _write_s3_json_lines(cloud: CloudHttpHarness, prefix: str, filename: str, actions: list[dict[str, Any]]) -> None:
    payload = "".join(json.dumps(action) + "\n" for action in actions).encode("utf-8")
    cloud.put_object(_BUCKET, _log_key(prefix, filename), payload, content_type="application/json")


def _write_s3_crc(cloud: CloudHttpHarness, prefix: str, version: int, crc: dict[str, Any]) -> None:
    cloud.put_object(
        _BUCKET,
        _log_key(prefix, f"{version:020d}.crc"),
        json.dumps(crc).encode("utf-8"),
        content_type="application/json",
    )


def _s3_effective(cloud: CloudHttpHarness, prefix: str, action_key: str) -> dict[str, Any]:
    keys = [
        k
        for k in cloud.list_keys(_BUCKET, f"{prefix}/_delta_log/")
        if k.endswith(".json") and k.rsplit("/", 1)[-1].removesuffix(".json").isdigit()
    ]
    for key in sorted(keys, reverse=True):
        raw = cloud.get_object(_BUCKET, key)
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
def s3_env() -> Generator[tuple[CloudHttpHarness, SparkSession], None, None]:
    with (
        CloudHttpHarness(strict_auth=False) as cloud,
        isolated_spark_connect_server(
            mode="local",
            envs={
                "AWS_ENDPOINT_URL": cloud.endpoint,
                "AWS_ALLOW_HTTP": "true",
                "AWS_ACCESS_KEY_ID": "test-access-key",
                "AWS_SECRET_ACCESS_KEY": "test-secret-key",
                "AWS_REGION": "us-east-1",
                "AWS_EC2_METADATA_DISABLED": "true",
            },
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        yield cloud, sessions.create()


@pytest.fixture
def clean_s3(
    s3_env: tuple[CloudHttpHarness, SparkSession],
) -> Generator[tuple[CloudHttpHarness, SparkSession], None, None]:
    cloud, spark = s3_env
    cloud.reset(clear_objects=True)
    yield cloud, spark
    cloud.clear_barriers()
    cloud.clear_faults()


def test_s3_row_tracking_blind_append_412_rebase_assigns_contiguous_row_ids(
    clean_s3: tuple[CloudHttpHarness, SparkSession],
) -> None:
    """When a blind append loses a conditional PUT (`412 Precondition Failed`) to a concurrent
    writer on a row-tracking table, Sail reloads the winning commit and rebases its new file's
    `baseRowId`, `defaultRowCommitVersion`, and `rowIdHighWaterMark` contiguously above it."""
    cloud, spark = clean_s3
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
    v0_actions = _read_s3_commit_actions(cloud, prefix, 0)
    (v0_add,) = [a["add"] for a in v0_actions if "add" in a]
    assert v0_add["baseRowId"] == 0
    assert json.loads(v0_add["stats"])["numRecords"] == 5

    # Intercept the upcoming PUT for v1: atomically commit a competing 10-row blind append
    # at v1 (baseRowId=5..14, highWaterMark=14) and reply 412 so Sail must rebase onto v2.
    v1_key = _log_key(prefix, f"{1:020d}.json")

    def inject_competing_v1(harness: CloudHttpHarness, _req: Any) -> None:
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
        _write_s3_json_lines(harness, prefix, f"{1:020d}.json", competing_actions)

    cloud.clear_requests()
    cloud.add_fault(
        FaultRule(
            predicate=lambda req: req.method == "PUT" and req.key == v1_key,
            status=412,
            body=_PRECONDITION_FAILED_XML,
            remaining=1,
            on_match=inject_competing_v1,
        )
    )

    spark.createDataFrame([(100,)], "id BIGINT").coalesce(1).write.format("delta").mode("append").save(uri)

    assert cloud.count(method="PUT", bucket=_BUCKET, prefix=v1_key, status=412) == 1
    v2_actions = _read_s3_commit_actions(cloud, prefix, 2)
    (v2_add,) = [a["add"] for a in v2_actions if "add" in a]
    assert v2_add["baseRowId"] == 15
    assert v2_add["defaultRowCommitVersion"] == 2
    (v2_domain,) = [
        a["domainMetadata"] for a in v2_actions if a.get("domainMetadata", {}).get("domain") == "delta.rowTracking"
    ]
    assert v2_domain["removed"] is False
    assert json.loads(v2_domain["configuration"]) == {"rowIdHighWaterMark": 15}


def test_s3_clustering_insert_412_rejects_concurrent_clustering_domain_metadata(
    clean_s3: tuple[CloudHttpHarness, SparkSession],
) -> None:
    """A retrying blind-append INSERT computed against stale clustering columns must fail with
    a `delta.clustering` domain-metadata conflict when a concurrent writer changes clustering
    columns, and a non-blind REPLACE TABLE must fail without retrying on a 412 collision."""
    cloud, spark = clean_s3
    prefix = f"clust_conflict_{uuid.uuid4().hex[:8]}"
    uri = _s3_uri(prefix)
    table_name = _table_name("s3_clust_conflict")

    spark.sql(
        f"CREATE TABLE {table_name} (id BIGINT, region STRING) USING delta LOCATION '{escape_sql_string_literal(uri)}'"
    ).collect()
    try:
        protocol = _s3_effective(cloud, prefix, "protocol")
        writer_features = sorted(set(protocol.get("writerFeatures") or []) | {"clustering", "domainMetadata"})
        _write_s3_json_lines(
            cloud,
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

        def inject_clustering_update(harness: CloudHttpHarness, _req: Any) -> None:
            _write_s3_json_lines(
                harness,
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

        cloud.add_fault(
            FaultRule(
                predicate=lambda req: req.method == "PUT" and req.key == v2_key,
                status=412,
                body=_PRECONDITION_FAILED_XML,
                remaining=1,
                on_match=inject_clustering_update,
            )
        )
        with pytest.raises(Exception, match=r"delta\.clustering"):
            spark.sql(f"INSERT INTO {table_name} VALUES (1, 'us'), (2, 'eu')").collect()
        assert cloud.get_object(_BUCKET, _log_key(prefix, f"{3:020d}.json")) is None

        # 2. Non-blind REPLACE TABLE losing v3 conditional PUT is not retried (`effective_max_retries=0`).
        v3_key = _log_key(prefix, f"{3:020d}.json")

        def inject_competing_v3(harness: CloudHttpHarness, _req: Any) -> None:
            _write_s3_json_lines(
                harness,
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

        cloud.add_fault(
            FaultRule(
                predicate=lambda req: req.method == "PUT" and req.key == v3_key,
                status=412,
                body=_PRECONDITION_FAILED_XML,
                remaining=1,
                on_match=inject_competing_v3,
            )
        )
        with pytest.raises(Exception, match=r"(?i)commit|attempt|conflict|already exists|clustering"):
            spark.sql(
                f"REPLACE TABLE {table_name} (id BIGINT, region STRING) USING delta "
                f"LOCATION '{escape_sql_string_literal(uri)}'"
            ).collect()
        assert cloud.get_object(_BUCKET, _log_key(prefix, f"{4:020d}.json")) is None
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()


def test_s3_create_table_412_bootstrap_same_configuration_for_create(
    clean_s3: tuple[CloudHttpHarness, SparkSession],
) -> None:
    """When a concurrent creator wins v0 (`412 Precondition Failed`) during table bootstrap,
    `same_configuration_for_create` ignores only differing generated materialized row-tracking
    column names and rejects extra, missing, or modified table properties."""
    cloud, spark = clean_s3
    one_row = spark.createDataFrame([(42,)], "id BIGINT").coalesce(1)

    def _winner_v0_from_attempt(req_body: bytes, mutate_config: Any) -> bytes:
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

    def inject_same_diff_mat(harness: CloudHttpHarness, req: Any) -> None:
        def mutate(cfg: dict[str, str]) -> None:
            cfg[_ROW_ID_COL] = "_row-id-col-winner-0001"
            cfg[_ROW_COMMIT_VERSION_COL] = "_row-commit-version-col-winner-0001"

        harness.put_object(_BUCKET, same_v0_key, _winner_v0_from_attempt(req.body, mutate))

    cloud.add_fault(
        FaultRule(
            predicate=lambda req: req.method == "PUT" and req.key == same_v0_key,
            status=412,
            body=_PRECONDITION_FAILED_XML,
            remaining=1,
            on_match=inject_same_diff_mat,
        )
    )
    one_row.write.format("delta").option("delta.enableRowTracking", "true").save(_s3_uri(same_prefix))

    assert cloud.count(method="PUT", bucket=_BUCKET, prefix=same_v0_key, status=412) == 1
    v1_actions = _read_s3_commit_actions(cloud, same_prefix, 1)
    assert not any("protocol" in a or "metaData" in a for a in v1_actions)
    (v1_add,) = [a["add"] for a in v1_actions if "add" in a]
    assert v1_add["baseRowId"] == 0
    assert v1_add["defaultRowCommitVersion"] == 1
    eff_cfg = _s3_effective(cloud, same_prefix, "metaData")["configuration"]
    assert eff_cfg[_ROW_ID_COL] == "_row-id-col-winner-0001"
    assert eff_cfg[_ROW_COMMIT_VERSION_COL] == "_row-commit-version-col-winner-0001"
    assert spark.read.format("delta").load(_s3_uri(same_prefix)).collect() == [Row(id=42)]

    # 2. Extra property on winning v0 (`right_extra`), missing property on winning v0 (`left_extra`),
    # and differing property value (`right_different`) must all be rejected with metadata conflict.
    mismatch_cases: list[tuple[str, dict[str, str], Any]] = [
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

        def make_hook(target_key: str, fn: Any) -> Any:
            def _hook(harness: CloudHttpHarness, req: Any) -> None:
                harness.put_object(_BUCKET, target_key, _winner_v0_from_attempt(req.body, fn))

            return _hook

        cloud.add_fault(
            FaultRule(
                predicate=lambda req, k=bad_v0_key: req.method == "PUT" and req.key == k,
                status=412,
                body=_PRECONDITION_FAILED_XML,
                remaining=1,
                on_match=make_hook(bad_v0_key, mutator),
            )
        )
        writer = one_row.write.format("delta")
        for opt_k, opt_v in writer_opts.items():
            writer = writer.option(opt_k, opt_v)
        with pytest.raises(Exception, match=r"(?i)metadata|conflict"):
            writer.save(_s3_uri(bad_prefix))
        assert cloud.get_object(_BUCKET, _log_key(bad_prefix, f"{1:020d}.json")) is None, label


def test_s3_crc_domain_metadata_empty_vs_omitted_and_fast_path(
    clean_s3: tuple[CloudHttpHarness, SparkSession],
) -> None:
    """Exact S3 HTTP GET counts prove `.crc` header acceptance (`domainMetadata: []`) vs
    log-replay fallback when `domainMetadata` is omitted for domainMetadata, rowTracking, or
    clustering protocols, and verify plain tables omit `domainMetadata`."""
    cloud, spark = clean_s3
    one_row = spark.createDataFrame([(1,)], "id BIGINT").coalesce(1)

    # 1. Plain table without domainMetadata feature omits `"domainMetadata"` in its `.crc`.
    plain_prefix = f"crc_plain_{uuid.uuid4().hex[:8]}"
    one_row.write.format("delta").save(_s3_uri(plain_prefix))
    assert "domainMetadata" not in _read_s3_crc(cloud, plain_prefix, 0)

    # 2. domainMetadata-enabled table writes `"domainMetadata": []` in `.crc`, and appending
    # uses the CRC fast path (0 HTTP GETs to v0.json!).
    dm_prefix = f"crc_empty_fast_{uuid.uuid4().hex[:8]}"
    one_row.write.format("delta").option("delta.feature.domainMetadata", "supported").save(_s3_uri(dm_prefix))
    one_row.write.format("delta").mode("append").save(_s3_uri(dm_prefix))
    assert _read_s3_crc(cloud, dm_prefix, 1)["domainMetadata"] == []

    cloud.clear_requests()
    one_row.write.format("delta").mode("append").save(_s3_uri(dm_prefix))
    assert cloud.count(method="GET", bucket=_BUCKET, prefix=_log_key(dm_prefix, f"{0:020d}.json")) == 0
    assert cloud.count(method="GET", bucket=_BUCKET, prefix=_log_key(dm_prefix, f"{1:020d}.crc")) >= 1
    assert _read_s3_crc(cloud, dm_prefix, 2)["domainMetadata"] == []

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
            proto = _s3_effective(cloud, feat_prefix, "protocol")
            wfeats = sorted(set(proto.get("writerFeatures") or []) | {"clustering", "domainMetadata"})
            _write_s3_json_lines(
                cloud,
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
            cloud.delete_object(_BUCKET, _log_key(feat_prefix, f"{v:020d}.crc"))
        crc = _read_s3_crc(cloud, feat_prefix, latest_v)
        crc["protocol"] = {**crc["protocol"], "minWriterVersion": 7, "writerFeatures": [feature]}
        crc.pop("domainMetadata", None)
        _write_s3_crc(cloud, feat_prefix, latest_v, crc)

        cloud.clear_requests()
        one_row.write.format("delta").mode("append").save(_s3_uri(feat_prefix))
        assert cloud.count(method="GET", bucket=_BUCKET, prefix=_log_key(feat_prefix, f"{0:020d}.json")) >= 1, (
            f"expected log-replay fallback for {feature}"
        )
        next_crc = _read_s3_crc(cloud, feat_prefix, latest_v + 1)
        assert "domainMetadata" in next_crc
        if feature == "rowTracking":
            (add,) = [a["add"] for a in _read_s3_commit_actions(cloud, feat_prefix, latest_v + 1) if "add" in a]
            assert add["baseRowId"] == 2
        elif feature == "clustering":
            assert any(d["domain"] == "delta.clustering" for d in next_crc["domainMetadata"])


def test_s3_crc_domain_metadata_removed_and_duplicate_fallback(
    clean_s3: tuple[CloudHttpHarness, SparkSession],
) -> None:
    """`.crc` containing a `removed: true` domain entry or duplicate domain names must be
    rejected and fall back to JSON log replay (`GET` of v0.json >= 1)."""
    cloud, spark = clean_s3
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
            crc = _read_s3_crc(cloud, bad_prefix, v)
            crc["domainMetadata"] = bad_domains
            _write_s3_crc(cloud, bad_prefix, v, crc)

        cloud.clear_requests()
        one_row.write.format("delta").mode("append").save(_s3_uri(bad_prefix))
        assert cloud.count(method="GET", bucket=_BUCKET, prefix=_log_key(bad_prefix, f"{0:020d}.json")) >= 1, (
            f"expected log-replay fallback for {label}"
        )
        assert _read_s3_crc(cloud, bad_prefix, 2)["domainMetadata"] == []
