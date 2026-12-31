# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S105, S608
"""End-to-end Unity Catalog protocol, retry, fault, concurrency, reconciliation, OAuth, and legacy API tests.

Wraps the real OSS Unity Catalog (`uc-0.8.0` and `uc-0.4.0`) containers in a lightweight local HTTP
fault-injection proxy (`UnityFaultProxy`) so every retry loop, single-flight probe, commit
reconciliation path, 409 rebase race, 429 backfill limit, pagination guard, OAuth token refresh,
User-Agent check, legacy Preview API fallback, and staged-commit integrity invariant is verified
end-to-end against real Unity Catalog servers and subprocess-isolated Sail servers.
"""

from __future__ import annotations

import concurrent.futures
import json
import os
import re
import shutil
import time
import uuid
from email.utils import formatdate
from typing import TYPE_CHECKING, Any
from urllib.parse import quote, unquote, urlsplit

import pyarrow.parquet as pq
import pytest
import requests
from pyspark.errors import IllegalArgumentException

from pysail.testing._dev.containers.unity_defaults import DEFAULT_CATALOG
from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.spark.session import spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.catalog.unity._fault_proxy import (
    FaultRule,
    RecordedRequest,
    UnityFaultProxy,
    create_uc_catalog,
    create_uc_schema,
    delete_uc_catalog,
    delta_error_bytes,
    seed_delta_v1_table_with_rows,
    table_api_column,
    write_local_delta_v0,
)
from pysail.tests._dev.spark.catalog.unity.conftest import (
    _actions,
    _create_table_with_table_api,
    _create_unity_managed_delta_table,
    _delta_api_table,
    _delta_commit_actions,
    _delta_commit_file,
    _location_to_path,
    _published_versions,
    _rows,
    _staged_delta_commit_files,
    _table_location,
    _unity_column,
    _unity_delta_commit_info,
    _unity_table_info,
)
from pysail.tests._dev.spark.delta.utils import _commits, _paths, _settings, _tree

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path

    from pyspark.sql import SparkSession

_BEARER_SECRET = "SUPER-SECRET-UC-BEARER-TOKEN-999"


@pytest.fixture(scope="module")
def remote(unity_fault_proxy: UnityFaultProxy) -> Generator[str, None, None]:
    catalogs = [
        '{name="files", type="memory", initial_database=["default"]}',
        f'{{name="sail", type="unity", uri="{unity_fault_proxy.url_for("main")}", '
        f'default_catalog="{DEFAULT_CATALOG}"}}',
        f'{{name="probe_fallback", type="unity", uri="{unity_fault_proxy.url_for("probe_fallback")}", '
        f'default_catalog="{DEFAULT_CATALOG}"}}',
        f'{{name="probe_transient", type="unity", uri="{unity_fault_proxy.url_for("probe_transient")}", '
        f'default_catalog="{DEFAULT_CATALOG}"}}',
        f'{{name="custom_ua", type="unity", uri="{unity_fault_proxy.url_for("custom_ua")}", '
        f'default_catalog="{DEFAULT_CATALOG}", user_agent="SailCustomAgent/9.9"}}',
        f'{{name="bearer_cat", type="unity", uri="{unity_fault_proxy.url_for("bearer_cat")}", '
        f'default_catalog="{DEFAULT_CATALOG}", token="{_BEARER_SECRET}"}}',
    ]
    with isolated_spark_connect_server(
        mode="local",
        envs={
            "SAIL_CATALOG__LIST": "[" + ", ".join(catalogs) + "]",
            "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
            "UNITY_ALLOW_HTTP_URL": "true",
        },
    ) as server:
        yield server.remote


def _require_v1(unity_uses_delta_api: bool) -> None:  # noqa: FBT001
    if not unity_uses_delta_api:
        pytest.skip("Delta REST API protocol and fault tests require Unity Catalog with Delta REST API")


def _require_legacy(unity_uses_delta_api: bool) -> None:  # noqa: FBT001
    if unity_uses_delta_api:
        pytest.skip("Legacy Preview API tests require Unity Catalog without Delta REST API")


def test_delta_api_probe_fallback_transient_and_user_agent_headers(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """Delta API config probe fallback (404 + 503 retry), transient 503 non-poisoning, and User-Agent handling."""
    _require_v1(unity_uses_delta_api)
    table = f"{database}.probe_tbl"
    unity_fault_proxy.reset()
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
        spark.sql(f"INSERT INTO {table} VALUES (1), (2)")

        # Default User-Agent on `sail` catalog contains Sail and Delta Spark.
        main_uas = {r.user_agent for r in unity_fault_proxy.records("main")}
        assert main_uas
        assert all(ua and "Sail/" in ua and "Delta" in ua and "Spark" in ua for ua in main_uas), main_uas

        # 1. `probe_fallback`: `/delta/v1/config` -> 404, fallback `load_table` -> 503 once then 200 -> V1.
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="probe_fallback",
                method="GET",
                path_predicate=lambda p: p.startswith("/delta/v1/config"),
                action="respond",
                status=404,
                body=b'{"error":"not found"}',
                remaining=None,
            )
        )
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="probe_fallback",
                method="GET",
                path_predicate=lambda p: "/delta/v1/" in p and "/tables/" in p,
                action="respond",
                status=503,
                body=b"temporarily unavailable",
                remaining=1,
            )
        )
        assert _rows(spark, f"SELECT id FROM probe_fallback.{table} ORDER BY id") == [(1,), (2,)]
        fallback_reqs = unity_fault_proxy.records("probe_fallback")
        assert sum(1 for r in fallback_reqs if r.rel_path.startswith("/delta/v1/config")) == 1
        assert sum(1 for r in fallback_reqs if "/delta/preview/commits" in r.rel_path) == 0

        # 2. `probe_transient`: persistent `/delta/v1/config` -> 503 exhausts retries without caching legacy,
        # then clearing the fault allows the next query to probe 200 and succeed via V1.
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="probe_transient",
                method="GET",
                path_predicate=lambda p: p.startswith("/delta/v1/config"),
                action="respond",
                status=503,
                body=b"configuration answer unavailable",
                remaining=None,
            )
        )
        with pytest.raises(Exception, match=r"(?i)503|configuration answer|unavailable"):
            spark.sql(f"SELECT id FROM probe_transient.{table}").collect()
        assert (
            sum(1 for r in unity_fault_proxy.records("probe_transient") if "/delta/preview/commits" in r.rel_path) == 0
        )
        # Next query retries `/delta/v1/config`, gets 200, and succeeds via V1.
        unity_fault_proxy.reset()
        assert _rows(spark, f"SELECT id FROM probe_transient.{table} ORDER BY id") == [(1,), (2,)]

        # 3. `custom_ua`: sends configured custom `user_agent` on every request.
        assert _rows(spark, f"SELECT id FROM custom_ua.{table} ORDER BY id") == [(1,), (2,)]
        custom_uas = {r.user_agent for r in unity_fault_proxy.records("custom_ua")}
        assert custom_uas == {"SailCustomAgent/9.9"}

        # 4. Databricks 400 User-Agent refusal includes `user_agent` option hint; ordinary 400 omits it.
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: "/delta/v1/" in p and "/tables/" in p,
                action="respond",
                status=400,
                body=delta_error_bytes(
                    "BadRequestException",
                    400,
                    "Please provide a valid application in the User-Agent header. "
                    "The provided User-Agent 'Sail/0.7.3' is insufficient.",
                ),
                remaining=1,
            )
        )
        with pytest.raises(Exception, match="Set the `user_agent` option of the catalog"):
            spark.sql(f"SELECT id FROM {table}").collect()

        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: "/delta/v1/" in p and "/tables/" in p,
                action="respond",
                status=400,
                body=delta_error_bytes("BadRequestException", 400, "ordinary invalid request"),
                remaining=1,
            )
        )
        with pytest.raises(Exception, match="ordinary invalid request") as exc_info:
            spark.sql(f"SELECT id FROM {table}").collect()
        assert "user_agent" not in str(exc_info.value)
    finally:
        unity_fault_proxy.reset()


def test_delta_load_table_retries_transient_503_429_tcp_drop_and_surfaces_fatal_errors(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """load_table retries transient 503, 429 Retry-After, and pre-header TCP drop; fatal 403/404/409/501 surface cleanly."""
    _require_v1(unity_uses_delta_api)
    table = f"{database}.load_retry_tbl"
    unity_fault_proxy.reset()
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
        spark.sql(f"INSERT INTO {table} VALUES (10), (20)")

        def is_load(path: str) -> bool:
            return "/delta/v1/" in path and path.endswith("/tables/load_retry_tbl")

        # Transient 503 -> 429 Retry-After: 0 -> succeeds on 3rd attempt.
        unity_fault_proxy.add_rule(
            FaultRule("main", "GET", is_load, "respond", status=503, body=b"unavailable", remaining=1)
        )
        unity_fault_proxy.add_rule(
            FaultRule(
                "main",
                "GET",
                is_load,
                "respond",
                status=429,
                body=b"throttled",
                headers={"Retry-After": "0"},
                remaining=1,
            )
        )
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(10,), (20,)]

        # Pre-header TCP drop is retried and succeeds.
        unity_fault_proxy.add_rule(FaultRule("main", "GET", is_load, "drop_tcp", remaining=1))
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(10,), (20,)]

        # Non-retryable 403, 404, 409, and 501 surface immediately without falling back to legacy commits.
        for status, error_type in [
            (403, "PermissionDeniedException"),
            (404, "NoSuchTableException"),
            (409, "ConflictException"),
            (501, "NotImplementedException"),
        ]:
            unity_fault_proxy.reset()
            unity_fault_proxy.add_rule(
                FaultRule(
                    "main",
                    "GET",
                    is_load,
                    "respond",
                    status=status,
                    body=delta_error_bytes(error_type, status, f"forced {status}"),
                    remaining=1,
                )
            )
            with pytest.raises(Exception, match=rf"(?i){status}|forced {status}|{error_type}|not found|permission"):
                spark.sql(f"SELECT id FROM {table}").collect()
            main_reqs = unity_fault_proxy.records("main")
            assert sum(1 for r in main_reqs if is_load(r.rel_path)) == 1, status
            assert sum(1 for r in main_reqs if "/delta/preview/commits" in r.rel_path) == 0, status

        # Table remains healthy immediately afterward (nothing poisoned).
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(10,), (20,)]
    finally:
        unity_fault_proxy.reset()


def test_delta_commit_fault_recovery_unknown_outcome_and_rate_limit(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """Commit RatifyAndFail reconciliation, unknown-outcome staged preservation, 429 retry/cleanup, and CREATE recovery."""
    _require_v1(unity_uses_delta_api)
    table = f"{database}.commit_fault_tbl"
    unity_fault_proxy.reset()
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
        location = _location_to_path(_table_location(spark, table))

        def is_commit(path: str) -> bool:
            return "/delta/v1/" in path and path.endswith("/tables/commit_fault_tbl")

        # 1. RatifyAndFail: real UC ratifies v1, proxy returns 500 -> Sail reconciles cleanly with zero duplicates!
        unity_fault_proxy.add_rule(
            FaultRule(
                "main",
                "POST",
                is_commit,
                "forward_then_respond",
                status=500,
                body=delta_error_bytes("InternalServerError", 500, "simulated post-ratify crash"),
                remaining=1,
            )
        )
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,)]
        assert _published_versions(location) == [0, 1]

        # 2. Transient 429 TooManyRequestsException with Retry-After: 0 -> retries and commits v2!
        unity_fault_proxy.add_rule(
            FaultRule(
                "main",
                "POST",
                is_commit,
                "respond",
                status=429,
                body=delta_error_bytes("TooManyRequestsException", 429, "slow down"),
                headers={"Retry-After": "0"},
                remaining=2,
            )
        )
        spark.sql(f"INSERT INTO {table} VALUES (2)")
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,)]
        assert _published_versions(location) == [0, 1, 2]

        # 3. Definite refusal (400 / 403 / persistent 429) deletes the unratified staged commit for v3.
        for status, error_type in [
            (400, "InvalidParameterValueException"),
            (403, "ForbiddenException"),
            (429, "TooManyRequestsException"),
        ]:
            unity_fault_proxy.reset()
            unity_fault_proxy.add_rule(
                FaultRule(
                    "main",
                    "POST",
                    is_commit,
                    "respond",
                    status=status,
                    body=delta_error_bytes(error_type, status, f"refused {status}"),
                    headers={"Retry-After": "0"} if status == 429 else {},
                    remaining=None,
                )
            )
            with pytest.raises(Exception, match=rf"(?i){status}|refused {status}|forbidden"):
                spark.sql(f"INSERT INTO {table} VALUES (999)")
            assert _staged_delta_commit_files(location, 3) == [], status
            assert _published_versions(location) == [0, 1, 2]

        # 4. Pure unknown outcome (500 without forwarding): reports "commit state unknown" and KEEPS staged file.
        unity_fault_proxy.reset()
        unity_fault_proxy.add_rule(
            FaultRule(
                "main",
                "POST",
                is_commit,
                "respond",
                status=500,
                body=delta_error_bytes("CommitStateUnknownException", 500, "ambiguous failure"),
                remaining=None,
            )
        )
        with pytest.raises(Exception, match="commit state unknown"):
            spark.sql(f"INSERT INTO {table} VALUES (888)")
        assert len(_staged_delta_commit_files(location, 3)) == 1
        assert _published_versions(location) == [0, 1, 2]
        unity_fault_proxy.reset()

        # 5. Staged CREATE TABLE 500 after real UC registration + transient 503 on recovery GET -> recovers cleanly!
        recovered = f"{database}.recovered_create_tbl"

        def is_create_post(path: str) -> bool:
            return "/delta/v1/" in path and path.endswith("/tables")

        def is_recovered_get(path: str) -> bool:
            return "/delta/v1/" in path and path.endswith("/tables/recovered_create_tbl")

        unity_fault_proxy.add_rule(
            FaultRule(
                "main",
                "POST",
                is_create_post,
                "forward_then_respond",
                status=500,
                body=b"simulated post-create crash",
                remaining=1,
            )
        )
        unity_fault_proxy.add_rule(
            FaultRule(
                "main",
                "GET",
                is_recovered_get,
                "respond",
                status=503,
                body=b"transient recovery failure",
                remaining=1,
            )
        )
        spark.sql(f"CREATE TABLE {recovered} USING delta AS SELECT 42 AS id")
        assert _rows(spark, f"SELECT id FROM {recovered}") == [(42,)]
    finally:
        unity_fault_proxy.reset()


@pytest.mark.parametrize(
    ("alter", "competing_keys"),
    [
        pytest.param("ADD CONSTRAINT id_pos CHECK (id > 0)", None, id="check"),
        pytest.param("CLUSTER BY (name)", ["name", "id"], id="change"),
        pytest.param("CLUSTER BY NONE", ["name"], id="disable"),
    ],
)
def test_managed_delta_ddl_rejection_and_conflict(
    spark: SparkSession,
    remote: str,
    unity_fault_proxy: UnityFaultProxy,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
    alter: str,
    competing_keys: list[str] | None,
) -> None:
    table = f"{database}.ddl_race"
    spark.sql(
        f"CREATE TABLE {table} (id INT, name STRING) USING delta CLUSTER BY (id) "
        "TBLPROPERTIES ('delta.isolationLevel'='SnapshotIsolation')"
    )
    spark.sql(f"INSERT INTO {table} VALUES (1, 'ok')")
    location = _location_to_path(_table_location(spark, table))
    before = _tree(location)
    features = spark.sql(f"DESCRIBE DETAIL {table}").first().tableFeatures
    properties = _unity_table_info(unity_rest_url, table)["properties"]

    def is_commit(path: str) -> bool:
        if unity_uses_delta_api:
            return "/delta/v1/" in path and path.endswith("/tables/ddl_race")
        return path == "/delta/preview/commits"

    def check_table(version: int, columns: list[str], rows: list[tuple[int, str]]) -> None:
        with spark_session_factory(remote) as sessions:
            reader = sessions.create()
            detail = reader.sql(f"DESCRIBE DETAIL {table}").first()
            assert set(detail.tableFeatures) == set(features)
            assert detail.clusteringColumns == columns
            assert "delta.constraints.id_pos" not in detail.properties
            assert _rows(reader, f"SELECT * FROM {table} ORDER BY id") == rows
        assert _published_versions(location) == list(range(version + 1))
        assert _unity_delta_commit_info(unity_rest_url, table, version)
        if unity_uses_delta_api:
            published = _delta_api_table(unity_rest_url, table)
            assert published["latest-table-version"] == version
            props = published["metadata"]["properties"]
        else:
            props = _unity_table_info(unity_rest_url, table)["properties"]
        assert "delta.constraints.id_pos" not in props
        assert json.loads(props["clusteringColumns"]) == [[column] for column in columns]

    unity_fault_proxy.reset()
    try:
        unity_fault_proxy.add_rule(
            FaultRule(
                "main",
                "POST",
                is_commit,
                "respond",
                status=403,
                body=delta_error_bytes("ForbiddenException", 403, "DDL denied"),
            )
        )
        with pytest.raises(Exception, match=r"403|DDL denied"):
            spark.sql(f"ALTER TABLE {table} {alter}").collect()
        assert _tree(location) == before
        assert _unity_table_info(unity_rest_url, table)["properties"] == properties
        check_table(1, ["id"], [(1, "ok")])

        # Insert an unchecked row or change the same domain after validation and before ratification.
        if competing_keys is None:
            winner = f"INSERT INTO {table} VALUES (0, 'bad')"
            expected_rows = [(0, "bad"), (1, "ok")]
        else:
            winner = f"ALTER TABLE {table} CLUSTER BY ({', '.join(competing_keys)})"
            expected_rows = [(1, "ok")]
        with spark_session_factory(remote) as sessions:
            other = sessions.create()
            unity_fault_proxy.add_rule(
                FaultRule("main", "POST", is_commit, "before_forward", callback=lambda: other.sql(winner).collect())
            )
            with pytest.raises(Exception, match=r"(?i)conflict"):
                spark.sql(f"ALTER TABLE {table} {alter}").collect()
        (staged,) = _staged_delta_commit_files(location, 2)
        assert staged.read_bytes() == _delta_commit_file(location, 2).read_bytes()
        check_table(2, competing_keys or ["id"], expected_rows)
    finally:
        unity_fault_proxy.reset()


def test_external_iceberg_alter_rejected_before_storage(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    unity_storage_root: Path,
    database: str,
) -> None:
    """Even a filesystem-backed Iceberg registration must be rejected before mutation."""
    location = unity_storage_root / database / "iceberg"
    table = f"{database}.iceberg"
    source = f"files.default.{database}"
    spark.sql(f"CREATE TABLE {source} (id INT) USING iceberg LOCATION '{escape_sql_string_literal(str(location))}'")
    try:
        before = _tree(location)
        assert before
        registration = {
            "table_id": str(uuid.uuid4()),
            "name": "iceberg",
            "catalog_name": DEFAULT_CATALOG,
            "schema_name": database,
            "full_name": f"{DEFAULT_CATALOG}.{table}",
            "storage_location": location.as_uri(),
            "table_type": "EXTERNAL",
            "data_source_format": "ICEBERG",
            "columns": [table_api_column("id", "INT", 0)],
        }
        unity_fault_proxy.add_rule(
            FaultRule(
                "main",
                "GET",
                lambda p: p == f"/tables/{DEFAULT_CATALOG}.{table}",
                "respond",
                status=200,
                body=json.dumps(registration).encode(),
                remaining=None,
            )
        )
        with pytest.raises(Exception, match="non-Delta"):
            spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('should.fail' = 'yes')").collect()
        assert _tree(location) == before
    finally:
        unity_fault_proxy.reset()
        spark.sql(f"DROP TABLE {source}")


@pytest.mark.parametrize("previously_removed", [False, True])
def test_external_delta_sync_preserves_catalog_only_properties(
    spark: SparkSession,
    previously_removed: bool,  # noqa: FBT001
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    unity_storage_root: Path,
    database: str,
) -> None:
    """Properties set through Unity alone must survive both no-op and unrelated ALTERs."""
    _require_v1(unity_uses_delta_api)
    table = f"{database}.ext_properties"
    location = unity_storage_root / database / "ext_properties"
    external_path = escape_sql_string_literal(str(location))
    if previously_removed:
        path_table = f"delta.`{location}`"
        spark.sql(f"CREATE TABLE {path_table} (id INT) USING delta")
        spark.sql(f"ALTER TABLE {path_table} SET TBLPROPERTIES ('governance.retention' = 'business')")
        spark.sql(f"ALTER TABLE {path_table} UNSET TBLPROPERTIES ('governance.retention')")
        spark.sql(f"CREATE TABLE {table} USING delta LOCATION '{external_path}'")
    else:
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta LOCATION '{external_path}'")
    spark.sql(f"INSERT INTO {table} VALUES (99)")
    table_id = _delta_api_table(unity_rest_url, table)["metadata"]["table-uuid"]
    properties = {"governance.retention": "business", "option.storage": "keep"}
    response = requests.post(
        f"{unity_rest_url}/delta/v1/catalogs/{DEFAULT_CATALOG}/schemas/{database}/tables/ext_properties",
        json={
            "requirements": [{"type": "assert-table-uuid", "uuid": table_id}],
            "updates": [{"action": "set-properties", "updates": properties}],
        },
        timeout=10,
    )
    response.raise_for_status()
    assert properties.items() <= _delta_api_table(unity_rest_url, table)["metadata"]["properties"].items()
    before = _tree(location)
    spark.sql(f"ALTER TABLE {table} ALTER COLUMN id TYPE INT")
    assert _tree(location) == before
    assert properties.items() <= _delta_api_table(unity_rest_url, table)["metadata"]["properties"].items()
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('unrelated' = 'yes')")
    current = _delta_api_table(unity_rest_url, table)["metadata"]["properties"]
    assert properties.items() <= current.items()
    assert current["unrelated"] == "yes"


def test_external_delta_noop_after_checkpoint_cleanup(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    unity_storage_root: Path,
    database: str,
) -> None:
    """A valid checkpoint may outlive the log entries for the last published definition."""
    _require_v1(unity_uses_delta_api)
    table = f"{database}.ext_checkpoint"
    location = unity_storage_root / database / "ext_checkpoint"
    spark.sql(
        f"CREATE TABLE {table} (id INT) USING delta LOCATION '{escape_sql_string_literal(str(location))}' "
        "TBLPROPERTIES ('delta.checkpointInterval' = '2')"
    )
    for value in (1, 2, 3):
        spark.sql(f"INSERT INTO {table} VALUES ({value})")
    log_dir = location / "_delta_log"
    assert (log_dir / f"{2:020}.checkpoint.parquet").is_file()
    for version in (0, 1):
        _delta_commit_file(location, version).unlink()
        (log_dir / f"{version:020}.crc").unlink(missing_ok=True)
    before = _tree(location)
    unity_fault_proxy.reset()
    try:
        for statement in ("ALTER COLUMN id TYPE INT", "ALTER COLUMN id DROP DEFAULT", "CLUSTER BY NONE"):
            spark.sql(f"ALTER TABLE {table} {statement}")
        assert _tree(location) == before
        assert not any(r.method == "POST" and "/delta/v1/" in r.rel_path for r in unity_fault_proxy.records("main"))
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,), (3,)]
    finally:
        unity_fault_proxy.reset()


@pytest.mark.parametrize(
    ("key", "followup"),
    [("spark.sql.fixture", "SET TBLPROPERTIES ('another' = '1')"), ("ordinary", "ALTER COLUMN id TYPE INT")],
)
def test_external_delta_sync_after_late_registration(
    spark: SparkSession,
    unity_rest_url: str,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    unity_storage_root: Path,
    database: str,
    key: str,
    followup: str,
) -> None:
    """An unstamped registration can describe a table that already has multiple versions."""
    _require_v1(unity_uses_delta_api)
    table = f"{database}.ext_late"
    location = unity_storage_root / database / "ext_late"
    path_table = f"delta.`{location}`"
    spark.sql(f"CREATE TABLE {path_table} (id INT) USING delta")
    spark.sql(f"ALTER TABLE {path_table} SET TBLPROPERTIES ('{key}' = 'value')")
    spark.sql(f"INSERT INTO {path_table} VALUES (99)")
    spark.sql(
        f"CREATE TABLE {table} USING delta LOCATION '{escape_sql_string_literal(str(location))}' "
        f"TBLPROPERTIES ('{key}' = 'value')"
    )
    assert _unity_table_info(unity_rest_url, table)["properties"][key] == "value"
    unity_fault_proxy.reset()
    try:
        unity_fault_proxy.add_rule(
            FaultRule(
                "main",
                "POST",
                lambda p: p == f"/delta/v1/catalogs/{DEFAULT_CATALOG}/schemas/{database}/tables/ext_late",
                "respond",
                status=403,
                body=delta_error_bytes("PermissionDeniedException", 403, "DDL denied"),
            )
        )
        with pytest.raises(Exception, match="Delta log commit succeeded"):
            spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES ('{key}')").collect()
        before = _tree(location)
        # When the registration boundary is unknowable, a matching historical
        # removal alone is insufficient evidence to delete a catalog property.
        unknown = _delta_api_table(unity_rest_url, table)
        unknown["metadata"].pop("created-time", None)
        unknown["metadata"].pop("last-commit-version", None)
        unity_fault_proxy.add_rule(
            FaultRule(
                "main",
                "GET",
                lambda p: p == f"/delta/v1/catalogs/{DEFAULT_CATALOG}/schemas/{database}/tables/ext_late",
                "respond",
                status=200,
                body=json.dumps(unknown).encode(),
                remaining=None,
            )
        )
        with pytest.raises(Exception, match="neither a metadata version nor a creation time"):
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN id TYPE INT").collect()
        assert _tree(location) == before
        assert _unity_table_info(unity_rest_url, table)["properties"][key] == "value"
        unity_fault_proxy.reset()
        spark.sql(f"ALTER TABLE {table} {followup}")
        if followup.startswith("ALTER COLUMN"):
            assert _tree(location) == before
        metadata = _delta_api_table(unity_rest_url, table)["metadata"]
        assert key not in metadata["properties"]
        assert metadata["last-commit-version"] == max(
            r.version for r in spark.sql(f"DESCRIBE HISTORY {table}").collect()
        )
        assert _rows(spark, f"SELECT id FROM {table}") == [(99,)]
    finally:
        unity_fault_proxy.reset()


def test_external_delta_sync_recovers_missed_updates(
    spark: SparkSession,
    unity_rest_url: str,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    unity_storage_root: Path,
    database: str,
) -> None:
    """Retrying an identical or unrelated ALTER reconciles the catalog with the committed log."""
    _require_v1(unity_uses_delta_api)
    table = f"{database}.ext_retry"
    location = escape_sql_string_literal(str(unity_storage_root / database / "ext_retry"))
    spark.sql(
        f"CREATE TABLE {table} (id INT) USING delta LOCATION '{location}' "
        "TBLPROPERTIES ('spark.sql.fixture' = 'initial')"
    )
    post_path = f"/delta/v1/catalogs/{DEFAULT_CATALOG}/schemas/{database}/tables/ext_retry"

    def deny_update(alter: str) -> None:
        unity_fault_proxy.add_rule(
            FaultRule(
                "main",
                "POST",
                lambda p: p == post_path,
                "respond",
                status=403,
                body=delta_error_bytes("PermissionDeniedException", 403, "DDL denied"),
            )
        )
        with pytest.raises(Exception, match="Delta log commit succeeded"):
            spark.sql(f"ALTER TABLE {table} {alter}").collect()

    unity_fault_proxy.reset()
    try:
        assert _unity_table_info(unity_rest_url, table)["properties"]["spark.sql.fixture"] == "initial"
        deny_update("UNSET TBLPROPERTIES ('spark.sql.fixture')")
        prop = "SET TBLPROPERTIES ('missing' = 'yes', 'option.fixture' = 'created', 'owner' = 'before')"
        deny_update(prop)
        spark.sql(f"ALTER TABLE {table} {prop}")
        properties = _delta_api_table(unity_rest_url, table)["metadata"]["properties"]
        assert properties["missing"] == "yes"
        assert "spark.sql.fixture" not in properties
        assert properties["option.fixture"] == "created"
        assert properties["owner"] == "before"
        spark.sql(f"COMMENT ON TABLE {table} IS 'clear me'")
        deny_update("UNSET TBLPROPERTIES ('comment')")
        deny_update("UNSET TBLPROPERTIES ('missing', 'option.fixture', 'owner')")
        deny_update("ADD COLUMNS (extra STRING)")
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('unrelated' = 'yes')")
        metadata = _delta_api_table(unity_rest_url, table)["metadata"]
        assert _unity_table_info(unity_rest_url, table).get("comment") in (None, "")
        assert {"missing", "option.fixture", "owner"}.isdisjoint(metadata["properties"])
        assert metadata["properties"]["unrelated"] == "yes"
        assert [c["name"] for c in metadata["columns"]["fields"]] == ["id", "extra"]
        assert metadata["last-commit-version"] == max(
            r.version for r in spark.sql(f"DESCRIBE HISTORY {table}").collect()
        )

        # A retry of a column default is a storage no-op. It must publish the
        # previously failed commit with its original version and timestamp.
        unity_fault_proxy.reset()
        default = "ALTER COLUMN id SET DEFAULT 9"
        deny_update(default)
        # The intervening data-only version must not become the metadata version.
        spark.sql(f"INSERT INTO {table} VALUES (1, 'data')")
        before = _tree(unity_storage_root / database / "ext_retry")
        spark.sql(f"ALTER TABLE {table} {default}")
        assert _tree(unity_storage_root / database / "ext_retry") == before
        failed, retry = [
            {u["action"]: u for u in json.loads(r.body)["updates"]}
            for r in unity_fault_proxy.records("main")
            if r.method == "POST" and urlsplit(r.rel_path).path == post_path
        ]
        for action in ("set-columns", "set-protocol", "update-metadata-snapshot-version"):
            assert retry[action] == failed[action]
        metadata = _delta_api_table(unity_rest_url, table)["metadata"]
        assert metadata["last-commit-version"] == failed["update-metadata-snapshot-version"]["last-commit-version"]
        assert metadata["columns"]["fields"][0]["metadata"]["CURRENT_DEFAULT"] == "9"
    finally:
        unity_fault_proxy.reset()


def test_external_delta_sync_preserves_newer_metadata(
    spark: SparkSession,
    remote: str,
    unity_rest_url: str,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    unity_storage_root: Path,
    database: str,
) -> None:
    """A delayed metadata update cannot overwrite a later Delta commit."""
    _require_v1(unity_uses_delta_api)
    table = f"{database}.ext_concurrent"
    location = escape_sql_string_literal(str(unity_storage_root / database / "ext_concurrent"))
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta LOCATION '{location}'")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    post_path = f"/delta/v1/catalogs/{DEFAULT_CATALOG}/schemas/{database}/tables/ext_concurrent"
    unity_fault_proxy.reset()
    try:
        with spark_session_factory(remote) as sessions:
            other = sessions.create()
            # Publish a newer Delta version before forwarding the first POST.
            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag="main",
                    method="POST",
                    path_predicate=lambda p: p == post_path,
                    action="before_forward",
                    callback=lambda: other.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('owner' = 'new')").collect(),
                )
            )
            with pytest.raises(Exception, match=r"Delta log commit succeeded.*conflict"):
                spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('owner' = 'old', 'earlier' = 'kept')").collect()
        metadata = _delta_api_table(unity_rest_url, table)["metadata"]
        assert metadata["properties"]["owner"] == "new"
        assert metadata["properties"]["earlier"] == "kept"
        assert metadata["last-commit-version"] == max(
            r.version for r in spark.sql(f"DESCRIBE HISTORY {table}").collect()
        )
    finally:
        unity_fault_proxy.reset()


def test_legacy_disjoint_deletes_refresh_stale_version_after_conflict(
    spark: SparkSession,
    remote: str,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """A preview GET immediately after a real 409 can still describe the previous version."""
    _require_legacy(unity_uses_delta_api)
    table = f"{database}.disjoint_deletes"
    spark.sql(f"CREATE TABLE {table} (id INT, p INT) USING delta PARTITIONED BY (p)")
    spark.sql(f"INSERT INTO {table} VALUES (1, 1), (2, 2), (3, 3)")
    location = _location_to_path(_table_location(spark, table))

    def commits(path: str) -> bool:
        return urlsplit(path).path == "/delta/preview/commits"

    unity_fault_proxy.reset()
    try:
        with spark_session_factory(remote) as sessions:
            other = sessions.create()

            def competing_delete() -> None:
                other.sql(f"DELETE FROM {table} WHERE p = 1").collect()
                unity_fault_proxy.add_rule(
                    FaultRule(
                        "main",
                        "GET",
                        commits,
                        "respond",
                        status=200,
                        body=b'{"latest_table_version":1,"commits":[]}',
                    )
                )

            unity_fault_proxy.add_rule(FaultRule("main", "POST", commits, "before_forward", callback=competing_delete))
            spark.sql(f"DELETE FROM {table} WHERE p = 2").collect()

        posts = [r.status for r in unity_fault_proxy.records("main") if r.method == "POST" and commits(r.rel_path)]
        assert posts.count(409) == 1
        assert _rows(spark, f"SELECT id, p FROM {table}") == [(3, 3)]
        assert _published_versions(location) == [0, 1, 2, 3]
    finally:
        unity_fault_proxy.reset()


def test_concurrent_commit_409_rebase_for_blind_append_vs_self_read_and_dml(
    spark: SparkSession,
    remote: str,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """Real UC 409 conflicts: blind append rebases; metadata change, self-reading append, and UPDATE fail cleanly."""
    _require_v1(unity_uses_delta_api)
    table = f"{database}.race_tbl"
    unity_fault_proxy.reset()
    with spark_session_factory(remote) as sessions:
        spark_b = sessions.create()
        try:
            spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
            spark.sql(f"INSERT INTO {table} VALUES (1)")
            location = _location_to_path(_table_location(spark, table))

            def is_commit(path: str) -> bool:
                return "/delta/v1/" in path and path.endswith("/tables/race_tbl")

            # 1. Blind append vs concurrent blind append -> real UC 409 -> rebases onto v2 -> commits v3!
            unity_fault_proxy.add_rule(
                FaultRule(
                    "main",
                    "POST",
                    is_commit,
                    "before_forward",
                    callback=lambda: spark_b.sql(f"INSERT INTO {table} VALUES (99)").collect(),
                    remaining=1,
                )
            )
            spark.sql(f"INSERT INTO {table} VALUES (2)")
            assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,), (99,)]
            assert _published_versions(location) == [0, 1, 2, 3]
            assert len(_staged_delta_commit_files(location, 2)) == 1

            # 2. Blind append vs concurrent ALTER TABLE (metadata change) -> real UC 409 -> conflict error!
            unity_fault_proxy.add_rule(
                FaultRule(
                    "main",
                    "POST",
                    is_commit,
                    "before_forward",
                    callback=lambda: spark_b.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('concurrent'='1')").collect(),
                    remaining=1,
                )
            )
            with pytest.raises(Exception, match=r"(?i)conflict|metadata"):
                spark.sql(f"INSERT INTO {table} VALUES (3)")
            assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,), (99,)]

            # 3. Self-reading append vs concurrent DELETE -> real UC 409 -> MUST NOT rebase (`isBlindAppend=false`).
            unity_fault_proxy.add_rule(
                FaultRule(
                    "main",
                    "POST",
                    is_commit,
                    "before_forward",
                    callback=lambda: spark_b.sql(f"DELETE FROM {table} WHERE id = 99").collect(),
                    remaining=1,
                )
            )
            with pytest.raises(Exception, match=r"(?i)conflict"):
                spark.sql(f"INSERT INTO {table} SELECT id + 100 FROM {table}")
            assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,)]

            # 4. Non-blind UPDATE vs concurrent INSERT -> real UC 409 -> fails without rebase.
            unity_fault_proxy.add_rule(
                FaultRule(
                    "main",
                    "POST",
                    is_commit,
                    "before_forward",
                    callback=lambda: spark_b.sql(f"INSERT INTO {table} VALUES (50)").collect(),
                    remaining=1,
                )
            )
            with pytest.raises(Exception, match=r"(?i)conflict"):
                spark.sql(f"UPDATE {table} SET id = id + 10 WHERE id = 1")
            assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,), (50,)]
        finally:
            unity_fault_proxy.reset()


def test_row_tracking_update_after_concurrent_append(
    spark: SparkSession,
    remote: str,
    database: str,
    unity_rest_url: str,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
) -> None:
    """An UPDATE retried after a blind append must use the ratified version for the changed row."""
    _require_v1(unity_uses_delta_api)
    table = f"{database}.tracked_update"
    spark.sql(
        f"CREATE TABLE {table} (id INT, v INT) USING delta "
        "TBLPROPERTIES ('delta.enableRowTracking'='true', 'delta.isolationLevel'='WriteSerializable')"
    )
    spark.sql(f"INSERT INTO {table} VALUES (1, 10), (2, 20)")
    path = _location_to_path(_table_location(spark, table))
    query = f"SELECT id, v, _metadata.row_id, _metadata.row_commit_version FROM {table} ORDER BY id"
    first, second = _rows(spark, query)

    def is_commit(path: str) -> bool:
        return "/delta/v1/" in path and path.endswith("/tables/tracked_update")

    unity_fault_proxy.reset()
    try:
        with spark_session_factory(remote) as sessions:
            other = sessions.create()
            unity_fault_proxy.add_rule(
                FaultRule(
                    "main",
                    "POST",
                    is_commit,
                    "before_forward",
                    callback=lambda: other.sql(f"INSERT INTO {table} VALUES (3, 30)").collect(),
                )
            )
            spark.sql(f"UPDATE {table} SET v = 11 WHERE id = 1")
            assert _rows(other, query) == [(1, 11, first[2], 3), second, (3, 30, 2, 2)]
        assert any(r.status == 409 and is_commit(r.rel_path) for r in unity_fault_proxy.records("main"))
        assert _published_versions(path) == [0, 1, 2, 3]
        for version in (2, 3):
            (staged,) = _staged_delta_commit_files(path, version)
            assert staged.read_bytes() == _delta_commit_file(path, version).read_bytes()
        adds = _actions(_delta_commit_actions(path, 3), "add")
        (updated,) = [add for add in adds if not add.get("deletionVector")]
        assert (updated["baseRowId"], updated["defaultRowCommitVersion"]) == (3, 3)
        published = _delta_api_table(unity_rest_url, table)
        assert published["latest-table-version"] == 3
        assert published["metadata"]["properties"]["delta.rowTracking.rowIdHighWaterMark"] == "3"
    finally:
        unity_fault_proxy.reset()


def test_backfill_limit_429_retries_after_backfill_and_names_blocked_version(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """429 ResourceExhaustedException reports blocking version when obstructed, and retries after backfilling."""
    _require_v1(unity_uses_delta_api)
    table = f"{database}.backfill_limit_tbl"
    unity_fault_proxy.reset()
    blocked_v2: Path | None = None
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        location = _location_to_path(_table_location(spark, table))

        def is_commit(path: str) -> bool:
            return "/delta/v1/" in path and path.endswith("/tables/backfill_limit_tbl")

        # Block published v2 path with a directory so v2 is ratified in UC without published backfill.
        blocked_v2 = _delta_commit_file(location, 2)
        blocked_v2.mkdir(parents=True)
        spark.sql(f"INSERT INTO {table} VALUES (2)")
        assert blocked_v2.is_dir()
        assert len(_staged_delta_commit_files(location, 2)) == 1

        # While v2 is blocked, 429 ResourceExhaustedException fails naming version 2 and deletes staged v3.
        unity_fault_proxy.add_rule(
            FaultRule(
                "main",
                "POST",
                is_commit,
                "respond",
                status=429,
                body=delta_error_bytes("ResourceExhaustedException", 429, "unbackfilled commit limit reached"),
                remaining=None,
            )
        )
        with pytest.raises(Exception, match=r"(?i)429|version 2|limit"):
            spark.sql(f"INSERT INTO {table} VALUES (3)")
        assert _staged_delta_commit_files(location, 3) == []

        # Keep obstruction on attempt 1 so Sail sends v3 without backfilling v2; when proxy returns 429,
        # clear the obstruction so Sail backfills v2, reports `latest-published-version: 2`, and retries v3!
        unity_fault_proxy.reset()
        target_v2 = blocked_v2
        unity_fault_proxy.add_rule(
            FaultRule(
                "main",
                "POST",
                is_commit,
                "respond",
                status=429,
                body=delta_error_bytes("ResourceExhaustedException", 429, "please backfill first"),
                callback=lambda: shutil.rmtree(target_v2),
                remaining=1,
            )
        )
        spark.sql(f"INSERT INTO {table} VALUES (3)")
        assert blocked_v2.is_file()
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,), (3,)]

        commit_posts = [
            json.loads(r.body.decode("utf-8"))
            for r in unity_fault_proxy.records("main")
            if r.method == "POST" and is_commit(r.rel_path)
        ]
        assert any(
            update.get("action") == "set-latest-backfilled-version" and update.get("latest-published-version") == 2
            for post in commit_posts
            for update in post.get("updates", [])
        ), commit_posts
    finally:
        if blocked_v2 is not None and blocked_v2.is_dir():
            shutil.rmtree(blocked_v2)
        unity_fault_proxy.reset()


def test_staged_and_published_log_integrity_time_travel_and_checkpoint_ict(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """Orphan/losing/missing staged commit integrity, time travel below corrupt commits, and checkpoint staged ICT."""
    _require_v1(unity_uses_delta_api)
    table = f"{database}.log_integrity_tbl"
    unity_fault_proxy.reset()
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta TBLPROPERTIES ('delta.checkpointInterval' = '2')")
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        spark.sql(f"INSERT INTO {table} VALUES (2)")
        location = _location_to_path(_table_location(spark, table))
        log_dir = location / "_delta_log"
        staged_dir = log_dir / "_staged_commits"
        assert _published_versions(location) == [0, 1, 2]

        # 1. Losing staged commit files (corrupt and same-size) alongside published v1 are ignored by reads.
        published_v1_bytes = _delta_commit_file(location, 1).read_bytes()
        (staged_dir / "00000000000000000001.corrupt-loser.json").write_text("{broken json\n", encoding="utf-8")
        (staged_dir / "00000000000000000001.samesize-loser.json").write_bytes(b"x" * len(published_v1_bytes))
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,)]

        # 2. Unratified orphan staged commit for v3 is NEVER read (even for VERSION AS OF 3).
        (staged_dir / "00000000000000000003.unratified.json").write_bytes(published_v1_bytes)
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,)]
        with pytest.raises(Exception, match=r"(?i)version 3|latest ratified version is 2"):
            spark.sql(f"SELECT id FROM {table} VERSION AS OF 3").collect()
        (staged_dir / "00000000000000000003.unratified.json").unlink()

        # 3. Unpublished checkpointed version v2: prune v0/v1/v2 published JSON & v2.crc while keeping checkpoint
        #    and staged v2 -> reads work AND next INSERT resolves v2 ICT from staged commit cleanly!
        v2_ict = _actions(_delta_commit_actions(location, 2), "commitInfo")[0]["inCommitTimestamp"]
        for v in (0, 1, 2):
            _delta_commit_file(location, v).unlink()
            crc = log_dir / f"{v:020}.crc"
            if crc.exists():
                crc.unlink()
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,)]
        spark.sql(f"INSERT INTO {table} VALUES (3)")
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,), (3,)]
        v3_ict = _actions(_commits(location)[3], "commitInfo")[0]["inCommitTimestamp"]
        assert v3_ict > v2_ict

        # 4. Time travel below an unreadable/missing later staged commit:
        #    Block v4 publish, commit v4 (staged only), then corrupt v4's staged file -> v3 read works, latest fails!
        blocked_v4 = _delta_commit_file(location, 4)
        blocked_v4.mkdir(parents=True)
        spark.sql(f"INSERT INTO {table} VALUES (4)")
        (v4_staged,) = _staged_delta_commit_files(location, 4)
        v4_original = v4_staged.read_bytes()
        v4_staged.write_text("{corrupt staged v4\n", encoding="utf-8")
        try:
            assert _rows(spark, f"SELECT id FROM {table} VERSION AS OF 3 ORDER BY id") == [(1,), (2,), (3,)]
            with pytest.raises(Exception, match="catalog commit size mismatch for version 4"):
                spark.sql(f"SELECT id FROM {table}").collect()

            # A same-length corruption must still fail during JSON decoding.
            v4_staged.write_bytes(b"!" + v4_original[1:])
            with pytest.raises(Exception, match=r"(?i)json|corrupt|invalid|eof"):
                spark.sql(f"SELECT id FROM {table}").collect()

            # Missing ratified staged commit file fails cleanly (never falls back to published path).
            v4_staged.unlink()
            with pytest.raises(Exception, match=r"(?i)not found|missing|00000000000000000004"):
                spark.sql(f"SELECT id FROM {table}").collect()
        finally:
            v4_staged.write_bytes(v4_original)
            shutil.rmtree(blocked_v4)

        # Confirm clean recovery once staged v4 is restored.
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,), (3,), (4,)]
        assert _unity_table_info(unity_fault_proxy.url_for("main"), table)["table_type"] == "MANAGED"
    finally:
        unity_fault_proxy.reset()


def test_clustered_and_row_tracking_create_request_domain_metadata(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """Clustered managed Delta table and row-tracking CTAS send domain-metadata and strip derived properties."""
    _require_v1(unity_uses_delta_api)
    unity_fault_proxy.reset()
    try:
        spark.sql(
            f"""
            CREATE TABLE {database}.c_tbl (id INT, name STRING)
            USING delta
            COMMENT 'clustered table'
            TBLPROPERTIES ('delta.feature.clustering' = 'supported')
            """
        )
        spark.sql(f"INSERT INTO {database}.c_tbl VALUES (1, 'a'), (2, 'b')")
        spark.sql(
            f"""
            CREATE TABLE {database}.rt_tbl
            USING delta
            TBLPROPERTIES ('delta.enableRowTracking' = 'true')
            AS SELECT 1 AS id, 'a' AS name
            UNION ALL SELECT 2 AS id, 'b' AS name
            """
        )
        assert _rows(spark, f"SELECT id, name FROM {database}.c_tbl ORDER BY id") == [(1, "a"), (2, "b")]
        assert _rows(spark, f"SELECT id, name FROM {database}.rt_tbl ORDER BY id") == [(1, "a"), (2, "b")]

        create_reqs = [
            json.loads(r.body.decode("utf-8"))
            for r in unity_fault_proxy.records("main")
            if r.method == "POST" and "/delta/v1/" in r.rel_path and urlsplit(r.rel_path).path.endswith("/tables")
        ]
        c_req = next(r for r in create_reqs if r.get("name") == "c_tbl")
        rt_req = next(r for r in create_reqs if r.get("name") == "rt_tbl")
        c_dm = c_req.get("domain-metadata") or {}
        rt_dm = rt_req.get("domain-metadata") or {}
        assert c_dm.get("delta.clustering", {}).get("clusteringColumns") == []
        assert isinstance(rt_dm.get("delta.rowTracking", {}).get("rowIdHighWaterMark"), int)
        for req in (c_req, rt_req):
            props = req.get("properties") or {}
            derived_keys = {k.lower() for k in props if k.lower().startswith("delta.feature.")} | (
                {k.lower() for k in props}
                & {
                    "delta.minreaderversion",
                    "delta.minwriterversion",
                    "clusteringcolumns",
                    "delta.clusteringcolumns",
                    "delta.rowtracking.rowidhighwatermark",
                    "delta.lastupdateversion",
                    "delta.lastcommittimestamp",
                }
            )
            assert not derived_keys, f"derived properties leaked into DeltaCreateTableRequest: {derived_keys}"
    finally:
        unity_fault_proxy.reset()


@pytest.mark.parametrize("phase", ["load", "commit", "backfill_load", "backfill"])
@pytest.mark.parametrize("status", [401, 403])
def test_managed_restore_denied_once(
    spark: SparkSession,
    unity_rest_url: str,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
    phase: str,
    status: int,
) -> None:
    method = "GET" if phase in {"load", "backfill_load"} else "POST"
    name = f"{database}.restore_auth"
    table = f"bearer_cat.{name}"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    location = _location_to_path(_table_location(spark, table))
    before = _tree(location)
    original = _unity_delta_commit_info(unity_rest_url, name, 1)

    def matches(path: str) -> bool:
        if unity_uses_delta_api:
            return path.startswith("/delta/v1/") and urlsplit(path).path.endswith("/tables/restore_auth")
        return urlsplit(path).path == "/delta/preview/commits"

    unity_fault_proxy.reset()
    try:
        error = "UnauthorizedException" if status == 401 else "ForbiddenException"
        denied = FaultRule(
            "bearer_cat",
            method,
            matches,
            "respond",
            status=status,
            body=delta_error_bytes(error, status, "restore denied"),
            headers={"Retry-After": "1"},
        )
        if phase in {"backfill", "backfill_load"}:
            # Force a backfill-only report before the staged commit can be resent.
            exhausted = (
                delta_error_bytes("ResourceExhaustedException", 429, "please backfill")
                if unity_uses_delta_api
                else b'{"error_code":"RESOURCE_EXHAUSTED","message":"please backfill"}'
            )
            unity_fault_proxy.add_rule(
                FaultRule(
                    "bearer_cat",
                    "POST",
                    matches,
                    "respond",
                    status=429,
                    body=exhausted,
                    callback=lambda: unity_fault_proxy.add_rule(denied),
                )
            )
        else:
            # One denial only. Retrying the same token or switching APIs would succeed.
            unity_fault_proxy.add_rule(denied)
        with pytest.raises(Exception, match=rf"(?i){status}|restore denied|{error}") as exc:
            spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF 0").collect()
        assert _BEARER_SECRET not in str(exc.value)
        requests_seen = unity_fault_proxy.records("bearer_cat")
        if phase == "backfill_load":
            # Ignore the successful reads while resolving the target before the first POST.
            calls = [(r.method, r.status) for r in requests_seen if matches(r.rel_path)]
            assert calls[calls.index(("POST", 429)) :] == [("POST", 429), ("GET", status)]
        else:
            expected = [429, status] if phase == "backfill" else [status]
            assert [r.status for r in requests_seen if matches(r.rel_path) and r.method == method] == expected
        if phase == "load":
            assert all(r.method != "POST" for r in requests_seen)
        if unity_uses_delta_api:
            assert all("/delta/preview/" not in r.rel_path for r in requests_seen)
            assert _delta_api_table(unity_rest_url, name)["latest-table-version"] == 1
    finally:
        unity_fault_proxy.reset()
    assert _tree(location) == before
    assert _unity_delta_commit_info(unity_rest_url, name, 1) == original
    assert _rows(spark, f"SELECT * FROM {table}") == [(1,)]


@pytest.mark.parametrize(("operation", "status"), [("append", 403), ("restore", 401)])
def test_managed_commit_denied_after_lost_race(
    spark: SparkSession,
    remote: str,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
    operation: str,
    status: int,
) -> None:
    name = f"{database}.denied_race"
    table = f"bearer_cat.{name}"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    location = _location_to_path(_table_location(spark, table))

    def matches(path: str) -> bool:
        if unity_uses_delta_api:
            return path.startswith("/delta/v1/") and urlsplit(path).path.endswith("/tables/denied_race")
        return urlsplit(path).path == "/delta/preview/commits"

    unity_fault_proxy.reset()
    try:
        with spark_session_factory(remote) as sessions:
            winner = sessions.create()
            # Reconciliation will discover that a different writer won the disputed version.
            unity_fault_proxy.add_rule(
                FaultRule(
                    "bearer_cat",
                    "POST",
                    matches,
                    "respond",
                    status=500,
                    body=delta_error_bytes("InternalError", 500, "lost reply"),
                    callback=lambda: winner.sql(f"INSERT INTO {name} VALUES (2)").collect(),
                )
            )
            error = "UnauthorizedException" if status == 401 else "ForbiddenException"
            unity_fault_proxy.add_rule(
                FaultRule(
                    "bearer_cat",
                    "POST",
                    matches,
                    "respond",
                    status=status,
                    body=delta_error_bytes(error, status, "commit denied"),
                )
            )
            query = (
                f"INSERT INTO {table} VALUES (3)"
                if operation == "append"
                else f"RESTORE TABLE {table} TO VERSION AS OF 0"
            )
            with pytest.raises(Exception, match=rf"(?i){status}|commit denied|{error}"):
                spark.sql(query).collect()
        posts = [
            r.status for r in unity_fault_proxy.records("bearer_cat") if r.method == "POST" and matches(r.rel_path)
        ]
        assert posts == [500, status]
        assert len(_staged_delta_commit_files(location, 2)) == 1
        assert not _staged_delta_commit_files(location, 3)
        assert _rows(spark, f"SELECT id FROM {name} ORDER BY id") == [(1,), (2,)]
    finally:
        unity_fault_proxy.reset()


@pytest.mark.parametrize("phase", ["ratified", "pending", "reconciliation", "backfill"])
def test_managed_restore_denied_after_unknown_commit(
    spark: SparkSession,
    unity_rest_url: str,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
    phase: str,
) -> None:
    _require_v1(unity_uses_delta_api)
    table = f"{database}.restore_unknown"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    location = _location_to_path(_table_location(spark, table))

    def matches(path: str) -> bool:
        return path.startswith("/delta/v1/") and urlsplit(path).path.endswith("/tables/restore_unknown")

    denied = delta_error_bytes("ForbiddenException", 403, "request denied")

    def deny_read() -> None:
        if phase == "backfill":
            # Allow the reconciliation read to find that the staged commit is still pending.
            unity_fault_proxy.add_rule(FaultRule("main", "GET", matches, "before_forward"))
        unity_fault_proxy.add_rule(FaultRule("main", "GET", matches, "respond", status=403, body=denied))

    unity_fault_proxy.reset()
    try:
        unity_fault_proxy.add_rule(
            FaultRule(
                "main",
                "POST",
                matches,
                "forward_then_respond" if phase == "ratified" else "respond",
                status=500,
                body=delta_error_bytes("InternalServerError", 500, "lost reply"),
            )
        )
        if phase in {"reconciliation", "backfill"}:
            unity_fault_proxy.add_rule(
                FaultRule(
                    "main",
                    "POST",
                    matches,
                    "respond",
                    status=429,
                    body=delta_error_bytes("ResourceExhaustedException", 429, "please backfill"),
                    callback=deny_read,
                )
            )
            expected = [("POST", 500), ("POST", 429)]
            if phase == "backfill":
                expected.append(("GET", 200))
            expected.append(("GET", 403))
        else:
            unity_fault_proxy.add_rule(FaultRule("main", "POST", matches, "respond", status=403, body=denied))
            expected = [("POST", 500), ("POST", 403), ("GET", 200)]

        query = f"RESTORE TABLE {table} TO VERSION AS OF 0"
        if phase == "ratified":
            # The first POST succeeded. The refusal of the resend cannot undo the commit.
            (metrics,) = spark.sql(query).collect()
            assert metrics.num_removed_files == 1
            assert _delta_api_table(unity_rest_url, table)["latest-table-version"] == 2
            assert _delta_commit_file(location, 2).is_file()
        else:
            with pytest.raises(Exception, match=r"commit state unknown.*request denied"):
                spark.sql(query).collect()
            assert _delta_api_table(unity_rest_url, table)["latest-table-version"] == 1
            assert not _delta_commit_file(location, 2).exists()
        calls = [(r.method, r.status) for r in unity_fault_proxy.records("main") if matches(r.rel_path)]
        assert calls[calls.index(("POST", 500)) :] == expected
        assert len(_staged_delta_commit_files(location, 2)) == 1
    finally:
        unity_fault_proxy.reset()


def test_managed_restore_conflict_does_not_rebase(
    spark: SparkSession,
    remote: str,
    unity_rest_url: str,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    _require_v1(unity_uses_delta_api)
    table = f"{database}.restore_race"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    location = _location_to_path(_table_location(spark, table))

    def matches(path: str) -> bool:
        return path.startswith("/delta/v1/") and urlsplit(path).path.endswith("/tables/restore_race")

    def without_grants(_record, status, headers, body):
        data = json.loads(body)
        data.pop("allowed-maintenance-operations")
        return status, headers, json.dumps(data).encode()

    unity_fault_proxy.reset()
    try:
        # A data change needs catalog ratification even when layout and cleanup grants are absent.
        unity_fault_proxy.add_rule(
            FaultRule("main", "GET", matches, "response_transform", response_transform=without_grants, remaining=None)
        )
        with spark_session_factory(remote) as sessions:
            other = sessions.create()
            unity_fault_proxy.add_rule(
                FaultRule(
                    "main",
                    "POST",
                    matches,
                    "before_forward",
                    callback=lambda: other.sql(f"INSERT INTO {table} VALUES (2)").collect(),
                )
            )
            with pytest.raises(Exception, match="Delta catalog commit conflict"):
                spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF 0").collect()
        assert _delta_api_table(unity_rest_url, table)["latest-table-version"] == 2
        assert _rows(spark, f"SELECT * FROM {table} ORDER BY id") == [(1,), (2,)]
        assert len(_staged_delta_commit_files(location, 2)) == 1
        assert not _staged_delta_commit_files(location, 3)
        spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF 1").collect()
        assert _rows(spark, f"SELECT * FROM {table}") == [(1,)]
        assert _delta_api_table(unity_rest_url, table)["latest-table-version"] == 3
    finally:
        unity_fault_proxy.reset()


def test_managed_restore_protocol_fallback_when_catalog_reports_filesystem(
    spark: SparkSession,
    unity_rest_url: str,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    _require_v1(unity_uses_delta_api)
    table = f"{database}.restore_fallback"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    spark.sql(f"INSERT OVERWRITE {table} VALUES (2)")
    location = _location_to_path(_table_location(spark, table))
    (original,) = _actions(_delta_commit_actions(location, 1), "add")
    (replacement,) = _actions(_delta_commit_actions(location, 2), "add")
    _delta_commit_file(location, 2).unlink()

    def strip_cm_prop(
        _record: RecordedRequest,
        status: int,
        headers: dict[str, str],
        body: bytes,
    ) -> tuple[int, dict[str, str], bytes]:
        if status == 200 and body:
            data = json.loads(body.decode("utf-8"))
            if isinstance(data.get("properties"), dict):
                data["properties"].pop("delta.feature.catalogManaged", None)
            meta = data.get("metadata")
            if isinstance(meta, dict) and isinstance(meta.get("properties"), dict):
                meta["properties"].pop("delta.feature.catalogManaged", None)
            return status, headers, json.dumps(data).encode("utf-8")
        return status, headers, body

    unity_fault_proxy.reset()
    try:
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: urlsplit(p).path.endswith(f"/tables/{DEFAULT_CATALOG}.{table}")
                or ("/delta/v1/" in p and urlsplit(p).path.endswith("/tables/restore_fallback")),
                action="response_transform",
                response_transform=strip_cm_prop,
                remaining=None,
            )
        )
        (metrics,) = spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF 1").collect()
        assert tuple(metrics) == (original["size"], 1, 1, 1, replacement["size"], original["size"])
        assert _rows(spark, f"SELECT id FROM {table}") == [(1,)]
        assert _published_versions(location) == [0, 1, 2, 3]
        assert _unity_delta_commit_info(unity_rest_url, table, 3)
        (staged,) = _staged_delta_commit_files(location, 3)
        assert staged.read_bytes() == _delta_commit_file(location, 3).read_bytes()
        assert _delta_api_table(unity_rest_url, table)["latest-table-version"] == 3
    finally:
        unity_fault_proxy.reset()


@pytest.mark.parametrize("granted_loads", [0, 1], ids=["resolution", "planning-refresh"])
def test_managed_layout_rechecks_maintenance_permission(
    spark: SparkSession,
    unity_rest_url: str,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
    granted_loads: int,
) -> None:
    _require_v1(unity_uses_delta_api)
    table = f"{database}.layout"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    source = spark.sql("SELECT 1 AS id")

    def rewrite() -> None:
        source.write.mode("overwrite").option("dataChange", False).insertInto(table)

    rewrite()
    assert _delta_api_table(unity_rest_url, table)["latest-table-version"] == 2
    location = _location_to_path(_table_location(spark, table))
    before = _tree(location)

    def revoke(_record, status, headers, body):
        nonlocal granted_loads
        if granted_loads:
            granted_loads -= 1
            return status, headers, body
        data = json.loads(body)
        data["allowed-maintenance-operations"].remove("DATA_REORGANIZATION")
        return status, headers, json.dumps(data).encode()

    unity_fault_proxy.reset()
    try:
        unity_fault_proxy.add_rule(
            FaultRule(
                "main",
                "GET",
                lambda p: p.startswith("/delta/v1/") and urlsplit(p).path.endswith("/tables/layout"),
                "response_transform",
                response_transform=revoke,
                remaining=None,
            )
        )
        with pytest.raises(Exception, match="DATA_REORGANIZATION"):
            rewrite()
        assert all(request.method != "POST" for request in unity_fault_proxy.records("main"))
        assert _tree(location) == before
        assert _delta_api_table(unity_rest_url, table)["latest-table-version"] == 2
    finally:
        unity_fault_proxy.reset()


@pytest.mark.parametrize(
    ("mode", "outcome"),
    [("append", "revoked"), ("overwrite", "revoked"), ("overwrite", "allowed"), ("overwrite", "ratified")],
)
def test_managed_layout_permission_after_commit_conflict(
    spark: SparkSession,
    remote: str,
    unity_rest_url: str,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
    mode: str,
    outcome: str,
) -> None:
    _require_v1(unity_uses_delta_api)
    table = f"{database}.layout_retry"
    spark.sql(f"CREATE TABLE {table} (id INT, p INT) USING delta PARTITIONED BY (p)")
    spark.sql(f"INSERT INTO {table} VALUES (1, 1), (2, 2)")
    location = _location_to_path(_table_location(spark, table))
    source = spark.sql("SELECT 1 AS id, 1 AS p")
    loads = []

    def rewrite() -> None:
        source.write.mode(mode).options(dataChange=False, replaceWhere="p = 1").insertInto(table)

    def matches(path):
        return path.startswith("/delta/v1/") and urlsplit(path).path.endswith("/tables/layout_retry")

    def grant(_record, status, headers, body):
        data = json.loads(body)
        loads.append(data["latest-table-version"])
        if loads[-1] >= 2 and outcome != "allowed":
            data["allowed-maintenance-operations"].remove("DATA_REORGANIZATION")
        return status, headers, json.dumps(data).encode()

    unity_fault_proxy.reset()
    try:
        unity_fault_proxy.add_rule(
            FaultRule("main", "GET", matches, "response_transform", response_transform=grant, remaining=None)
        )
        with spark_session_factory(remote) as sessions:
            if outcome == "ratified":
                # The catalog already accepted this rewrite. Losing its reply must not cause a second commit.
                rule = FaultRule(
                    "main",
                    "POST",
                    matches,
                    "forward_then_respond",
                    status=500,
                    body=delta_error_bytes("InternalServerError", 500, "lost commit reply"),
                    remaining=None,
                )
            else:
                other = sessions.create()
                rule = FaultRule(
                    "main",
                    "POST",
                    matches,
                    "before_forward",
                    callback=lambda: other.sql(f"INSERT INTO {table} VALUES (3, 3)").collect(),
                )
            unity_fault_proxy.add_rule(rule)
            if outcome == "revoked":
                with pytest.raises(Exception, match="DATA_REORGANIZATION"):
                    rewrite()
            else:
                rewrite()
        assert 2 in loads
        if outcome != "ratified":
            assert any(r.status == 409 for r in unity_fault_proxy.records("main"))
    finally:
        unity_fault_proxy.reset()

    latest = 3 if outcome == "allowed" else 2
    assert _delta_api_table(unity_rest_url, table)["latest-table-version"] == latest
    assert _published_versions(location) == list(range(latest + 1))
    assert len(_staged_delta_commit_files(location, 2)) == 1
    assert len(_staged_delta_commit_files(location, 3)) == int(outcome == "allowed")
    rows = [(1, 1), (2, 2)] if outcome == "ratified" else [(1, 1), (2, 2), (3, 3)]
    assert _rows(spark, f"SELECT * FROM {table} ORDER BY id") == rows


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/035a78fc860be37e7e42b793a54cf096665603ee/spark/src/test/scala/org/apache/spark/sql/delta/optimize/OptimizeCompactionSuite.scala#L664-L681
@pytest.mark.parametrize(
    ("properties", "clause"),
    [("", " ZORDER BY (id)"), (" TBLPROPERTIES ('delta.enableRowTracking'='true')", "")],
    ids=["zorder", "row-tracking"],
)
def test_managed_optimize_requires_data_reorganization(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
    properties: str,
    clause: str,
) -> None:
    table = f"{database}.layout"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta{properties}")
    for value in (2, 1):
        spark.sql(f"INSERT INTO {table} VALUES ({value})")
    location = _location_to_path(_table_location(spark, table))
    before = _tree(location)
    grants = []

    def permissions(_record, status, headers, body):
        data = json.loads(body)
        data["allowed-maintenance-operations"] = grants
        return status, headers, json.dumps(data).encode()

    unity_fault_proxy.reset()
    try:
        unity_fault_proxy.add_rule(
            FaultRule(
                "main",
                "GET",
                lambda p: p.startswith("/delta/v1/") and urlsplit(p).path.endswith("/tables/layout"),
                "response_transform",
                response_transform=permissions,
                remaining=None,
            )
        )
        sql = f"OPTIMIZE {table}{clause}"
        with pytest.raises(Exception, match="DATA_REORGANIZATION"):
            spark.sql(sql).collect()
        assert _tree(location) == before
        assert all(request.method != "POST" for request in unity_fault_proxy.records("main"))

        if unity_uses_delta_api:
            grants.append("DATA_REORGANIZATION")
            assert spark.sql(sql).first().metrics.numFilesRemoved == 2
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,)]
    finally:
        unity_fault_proxy.reset()


# SPDX-SnippetEnd


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.5.0/spark/src/test/scala/org/apache/spark/sql/delta/DeltaVacuumSuite.scala#L1698-L1722
@pytest.mark.parametrize("dry_run", [False, True])
def test_managed_vacuum_requires_data_cleanup(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    database: str,
    dry_run: bool,  # noqa: FBT001
) -> None:
    table = f"{database}.cleanup"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    location = _location_to_path(_table_location(spark, table))
    orphan = location / "expired"
    orphan.write_bytes(b"expired")
    os.utime(orphan, (1, 1))
    before = _tree(location)

    def deny(_record, status, headers, body):
        data = json.loads(body)
        data["allowed-maintenance-operations"] = ["DATA_REORGANIZATION", "METADATA_CLEANUP"]
        return status, headers, json.dumps(data).encode()

    unity_fault_proxy.reset()
    try:
        _intercept_cleanup_loads(unity_fault_proxy, deny)
        with pytest.raises(Exception, match="DATA_CLEANUP"):
            spark.sql(f"VACUUM {table} {'DRY RUN' if dry_run else ''}").collect()
        assert _tree(location) == before
        assert all(request.method != "POST" for request in unity_fault_proxy.records("main"))
    finally:
        unity_fault_proxy.reset()


# SPDX-SnippetEnd


def _intercept_cleanup_loads(proxy: UnityFaultProxy, transform) -> None:
    proxy.add_rule(
        FaultRule(
            "main",
            "GET",
            lambda p: p.startswith("/delta/v1/") and urlsplit(p).path.endswith("/tables/cleanup"),
            "response_transform",
            response_transform=transform,
            remaining=None,
        )
    )


@pytest.mark.parametrize(
    "fault", ["latest-table-version", "commits", "latest-commit", "wrong-location", "external", "published-filename"]
)
def test_managed_vacuum_requires_complete_catalog_state(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
    fault: str,
) -> None:
    _require_v1(unity_uses_delta_api)
    table = f"{database}.cleanup"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    previous = _delta_api_table(unity_rest_url, table)["commits"]
    spark.sql(f"INSERT INTO {table} VALUES (2)")
    location = _location_to_path(_table_location(spark, table))
    added = location / _actions(_delta_commit_actions(location, 2), "add")[0]["path"]
    os.utime(added, (1, 1))
    orphan = location / "expired"
    orphan.write_bytes(b"expired")
    os.utime(orphan, (1, 1))
    if fault == "published-filename":
        # A published copy with the right byte count can still omit an active file.
        published = _delta_commit_file(location, 2)
        published.write_bytes(published.read_bytes().replace(added.name.encode(), b"x" * len(added.name)))
    before = _tree(location)

    def incomplete(_record, status, headers, body):
        data = json.loads(body)
        if fault == "wrong-location":
            data["metadata"]["location"] += "/different"
        elif fault == "external":
            data["metadata"]["table-type"] = "EXTERNAL"
        elif fault == "published-filename":
            latest = next(commit for commit in data["commits"] if commit["version"] == 2)
            latest["file-name"] = _delta_commit_file(location, 2).name
        else:
            if fault != "commits":
                # A truncated list omits the commit that added the old file.
                data["commits"] = previous
            if fault != "latest-commit":
                data.pop(fault)
        return status, headers, json.dumps(data).encode()

    unity_fault_proxy.reset()
    try:
        _intercept_cleanup_loads(unity_fault_proxy, incomplete)
        with _settings(spark, **{"spark.databricks.delta.vacuum.logging.enabled": "false"}):
            for suffix in ("", " DRY RUN"):
                with pytest.raises(Exception, match="catalog commit state"):
                    spark.sql(f"VACUUM {table}{suffix}").collect()
        assert _tree(location) == before
    finally:
        unity_fault_proxy.reset()
    assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,)]


@pytest.mark.parametrize("action", ["preview", "delete", "revoked", "unavailable", "late_commit"])
def test_managed_vacuum_rechecks_catalog_after_listing(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
    action: str,
) -> None:
    _require_v1(unity_uses_delta_api)
    table = f"{database}.cleanup"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    spark.sql(f"INSERT INTO {table} VALUES (2)")
    location = _location_to_path(_table_location(spark, table))
    added = location / _actions(_delta_commit_actions(location, 2), "add")[0]["path"]
    _delta_commit_file(location, 2).unlink()
    orphan = location / "expired"
    orphan.write_bytes(b"expired")
    for path in [added, orphan]:
        os.utime(path, (1, 1))
    before = _tree(location)
    loads = 0

    def advance(_record, status, headers, body):
        nonlocal loads
        loads += 1
        data = json.loads(body)
        data["allowed-maintenance-operations"] = ["DATA_CLEANUP"]
        # Planning and initial execution see v1. The catalog ratifies v2 during discovery.
        if loads <= 2 or (action == "late_commit" and loads == 3):
            data["latest-table-version"] = 1
            data["commits"] = []
        elif action == "unavailable":
            return 403, headers, delta_error_bytes("ForbiddenException", 403, "cleanup denied")
        elif action == "revoked" and loads >= 4:
            # Revoke permission between the post-list refresh and deletion.
            data.pop("allowed-maintenance-operations")
        return status, headers, json.dumps(data).encode()

    unity_fault_proxy.reset()
    try:
        _intercept_cleanup_loads(unity_fault_proxy, advance)
        with _settings(spark, **{"spark.databricks.delta.vacuum.logging.enabled": "false"}):
            sql = f"VACUUM {table}"
            if action == "preview":
                assert _paths(spark.sql(f"{sql} DRY RUN").collect()) == {str(orphan)}
            elif action == "delete":
                assert _paths(spark.sql(sql).collect()) == {str(location)}
                assert not orphan.exists()
            else:
                match = {
                    "revoked": "DATA_CLEANUP",
                    "unavailable": "403|cleanup denied|Forbidden",
                    "late_commit": "Delta catalog commits changed",
                }[action]
                with pytest.raises(Exception, match=match):
                    spark.sql(sql).collect()
        assert loads >= 3
        assert added.read_bytes() == before[str(added.relative_to(location))]
        if action != "delete":
            assert _tree(location) == before
    finally:
        unity_fault_proxy.reset()
    assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == [(1,), (2,)]


def test_catalog_managed_v1_discovery_validation_corrupt_missing_retry_and_checkpoint(
    spark: SparkSession,
    unity_rest_url: str,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """Verify published catalogManaged overriding catalog No, wrong-version / version gap rejection,
    corrupt published log on CM=No failing ALTER without writes, V1 missing _delta_log error naming
    table and location, 1-shot pre-ratify 500 resending the exact same staged commit file, and
    obstructed v1 suppressing checkpoint at checkpointInterval=2 with v3 ICT resolved from staged v2."""
    _require_v1(unity_uses_delta_api)
    unity_fault_proxy.reset()
    try:
        # Published catalogManaged protocol overrides catalog reporting No (delta.feature.catalogManaged stripped).
        ovr_tbl = f"{database}.ovr_no"
        spark.sql(f"CREATE TABLE {ovr_tbl} (id INT, val STRING) USING delta")
        spark.sql(f"INSERT INTO {ovr_tbl} VALUES (1, 'v1')")
        ovr_loc = _location_to_path(_table_location(spark, ovr_tbl))
        _delta_commit_file(ovr_loc, 1).unlink()

        def _strip_cm_prop(
            _record: RecordedRequest,
            status: int,
            headers: dict[str, str],
            body: bytes,
        ) -> tuple[int, dict[str, str], bytes]:
            if status == 200 and body:
                data = json.loads(body.decode("utf-8"))
                if isinstance(data.get("properties"), dict):
                    data["properties"].pop("delta.feature.catalogManaged", None)
                meta = data.get("metadata")
                if isinstance(meta, dict) and isinstance(meta.get("properties"), dict):
                    meta["properties"].pop("delta.feature.catalogManaged", None)
                return status, headers, json.dumps(data).encode("utf-8")
            return status, headers, body

        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: urlsplit(p).path.endswith(f"/tables/{DEFAULT_CATALOG}.{ovr_tbl}")
                or ("/delta/v1/" in p and urlsplit(p).path.endswith("/tables/ovr_no")),
                action="response_transform",
                response_transform=_strip_cm_prop,
                remaining=None,
            )
        )
        assert _rows(spark, f"SELECT id, val FROM {ovr_tbl} ORDER BY id") == [(1, "v1")]
        unity_fault_proxy.reset()

        # Wrong-version filename / version gap (v0 -> v2 missing v1) rejected cleanly.
        bad_ver = f"{database}.bad_ver"
        spark.sql(f"CREATE TABLE {bad_ver} (id INT, val STRING) USING delta")
        spark.sql(f"INSERT INTO {bad_ver} VALUES (1, 'v1')")
        bad_loc = _location_to_path(_table_location(spark, bad_ver))
        _delta_commit_file(bad_loc, 1).unlink()

        def _corrupt_commit_version(
            _record: RecordedRequest,
            status: int,
            headers: dict[str, str],
            body: bytes,
        ) -> tuple[int, dict[str, str], bytes]:
            if status == 200 and body:
                data = json.loads(body.decode("utf-8"))
                commits = data.get("commits") or []
                assert commits, data
                # List v1's staged filename under version 2 (wrong-version filename + v0->v2 gap).
                commits[0]["version"] = 2
                data["latest-table-version"] = 2
                return status, headers, json.dumps(data).encode("utf-8")
            return status, headers, body

        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: "/delta/v1/" in p and urlsplit(p).path.endswith("/tables/bad_ver"),
                action="response_transform",
                response_transform=_corrupt_commit_version,
                remaining=1,
            )
        )
        with pytest.raises(Exception, match=r"(?i)version|commit|gap|missing|invalid"):
            spark.sql(f"SELECT * FROM {bad_ver}").collect()
        unity_fault_proxy.reset()

        # Corrupt published log on CM=No managed table fails ALTER and writes nothing.
        corrupt_ncm = f"{database}.corrupt_ncm"
        stg = requests.post(
            f"{unity_rest_url}/staging-tables",
            json={"name": "corrupt_ncm", "catalog_name": DEFAULT_CATALOG, "schema_name": database},
            timeout=10,
        )
        stg.raise_for_status()
        stg_json = stg.json()
        ncm_path = _location_to_path(stg_json["staging_location"])
        (ncm_path / "_delta_log").mkdir(parents=True, exist_ok=True)
        (ncm_path / "_delta_log" / "00000000000000000000.json").write_bytes(b"{corrupt json")
        _create_table_with_table_api(
            unity_rest_url,
            corrupt_ncm,
            stg_json["staging_location"],
            [table_api_column("id", "INT", 0)],
            properties={"io.unitycatalog.tableId": stg_json["id"]},
        ).raise_for_status()
        before_files = sorted(str(p.relative_to(ncm_path)) for p in ncm_path.rglob("*"))
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql(f"ALTER TABLE {corrupt_ncm} SET TBLPROPERTIES ('a' = 'b')")
        after_files = sorted(str(p.relative_to(ncm_path)) for p in ncm_path.rglob("*"))
        assert after_files == before_files

        # V1 missing _delta_log names both table and location and writes nothing.
        v1_nolog = f"{database}.v1_nolog"
        spark.sql(f"CREATE TABLE {v1_nolog} (id INT) USING delta")
        nolog_loc_str = _table_location(spark, v1_nolog)
        nolog_path = _location_to_path(nolog_loc_str)
        shutil.rmtree(nolog_path / "_delta_log")
        with pytest.raises(Exception, match=r"(?i)v1_nolog") as exc_nl:
            spark.sql(f"SELECT * FROM {v1_nolog}").collect()
        msg_nl = str(exc_nl.value)
        assert "v1_nolog" in msg_nl
        assert str(nolog_path) in msg_nl
        assert not (nolog_path / "_delta_log").exists()

        # 1-shot pre-ratify 500 keeps staged file and retries the exact same staged filename (`fn0 == fn1`).
        t_retry = f"{database}.t_unk_retry"
        spark.sql(f"CREATE TABLE {t_retry} (id INT, val STRING) USING delta")
        unity_fault_proxy.reset()
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="POST",
                path_predicate=lambda p: "/delta/v1/" in p and urlsplit(p).path.endswith("/tables/t_unk_retry"),
                action="respond",
                status=500,
                body=delta_error_bytes("InternalError", 500, "pre-ratify 500"),
                remaining=1,
            )
        )
        spark.sql(f"INSERT INTO {t_retry} VALUES (3, 'resent_same')")
        posts = [
            json.loads(r.body.decode("utf-8"))
            for r in unity_fault_proxy.records("main")
            if r.method == "POST"
            and "/delta/v1/" in r.rel_path
            and urlsplit(r.rel_path).path.endswith("/tables/t_unk_retry")
        ]
        assert len(posts) == 2
        fn0 = next(u["commit"]["file-name"] for u in posts[0]["updates"] if u["action"] == "add-commit")
        fn1 = next(u["commit"]["file-name"] for u in posts[1]["updates"] if u["action"] == "add-commit")
        assert fn0 == fn1
        assert _rows(spark, f"SELECT id, val FROM {t_retry}") == [(3, "resent_same")]

        # Obstructed v1 suppresses checkpoint at checkpointInterval=2 and v3 resolves ICT from staged v2.
        t_ckpt = f"{database}.t_ckpt_obs"
        spark.sql(
            f"CREATE TABLE {t_ckpt} (id INT, val STRING) USING delta TBLPROPERTIES ('delta.checkpointInterval' = '2')"
        )
        ckpt_loc = _location_to_path(_table_location(spark, t_ckpt))
        # Block published v1 during INSERT 1 so real UC keeps v1 unbackfilled, then write a foreign
        # writer's file at published v1 so v1 cannot be published during v2!
        v1_pub = _delta_commit_file(ckpt_loc, 1)
        v1_pub.mkdir(parents=True)
        try:
            spark.sql(f"INSERT INTO {t_ckpt} VALUES (2, 'v1')")
        finally:
            shutil.rmtree(v1_pub)
        v1_pub.write_text('{"commitInfo":{"txnId":"other-writer-obstruction","operation":"WRITE"}}\n', encoding="utf-8")
        # v2 hits checkpointInterval=2, but because v1 is obstructed, v2 MUST NOT be checkpointed!
        spark.sql(f"INSERT INTO {t_ckpt} VALUES (3, 'v2_no_ckpt')")
        ckpts = list((ckpt_loc / "_delta_log").glob("*.checkpoint*"))
        assert not ckpts, f"checkpoint must be suppressed when v1 is obstructed, found {ckpts}"
        # v3 after unpublished v2 resolves ICT from staged v2 and succeeds!
        spark.sql(f"INSERT INTO {t_ckpt} VALUES (4, 'v3_ict_ok')")
        assert _rows(spark, f"SELECT id, val FROM {t_ckpt} ORDER BY id") == [
            (2, "v1"),
            (3, "v2_no_ckpt"),
            (4, "v3_ict_ok"),
        ]
    finally:
        unity_fault_proxy.reset()


def test_catalog_managed_v1_reconciliation_scenarios(
    spark: SparkSession,
    remote: str,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """Verify filesystem-vs-catalog commit reconciliation scenarios on real uc-0.8.0."""
    _require_v1(unity_uses_delta_api)
    unity_fault_proxy.reset()
    with spark_session_factory(remote) as sessions:
        spark_b = sessions.create()
        try:
            # Published commit of another writer / overwritten corrupt published commit stops backfill
            # and reports the blocking commit path without overwriting the foreign file.
            foreign_pub_tbl = f"{database}.foreign_pub_other"
            spark.sql(f"CREATE TABLE {foreign_pub_tbl} (id INT, val STRING) USING delta")
            foreign_pub_loc = _location_to_path(_table_location(spark, foreign_pub_tbl))
            v1_foreign = _delta_commit_file(foreign_pub_loc, 1)
            v1_foreign.mkdir(parents=True)
            try:
                spark.sql(f"INSERT INTO {foreign_pub_tbl} VALUES (2, 'ratified')")
            finally:
                shutil.rmtree(v1_foreign)
            other_bytes = b'{"commitInfo":{"txnId":"different-writer","operation":"WRITE"}}\n'
            v1_foreign.write_bytes(other_bytes)
            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag="main",
                    method="POST",
                    path_predicate=lambda p: "/delta/v1/" in p
                    and urlsplit(p).path.endswith("/tables/foreign_pub_other"),
                    action="respond",
                    status=429,
                    body=delta_error_bytes("ResourceExhaustedException", 429, "unbackfilled commit limit reached"),
                    remaining=None,
                )
            )
            with pytest.raises(Exception, match=r"(?i)00000000000000000001\.json|publish|backfill|limit"):
                spark.sql(f"INSERT INTO {foreign_pub_tbl} VALUES (3, 'blocked')")
            assert v1_foreign.read_bytes() == other_bytes
            unity_fault_proxy.reset()

            # Rewritten published JSONL (CRLF + trailing blank line + reordered JSON keys) recognized as ratified.
            rewritten_tbl = f"{database}.rewritten_pub"
            spark.sql(f"CREATE TABLE {rewritten_tbl} (id INT, val STRING) USING delta")
            rewritten_loc = _location_to_path(_table_location(spark, rewritten_tbl))
            v1_rewritten = _delta_commit_file(rewritten_loc, 1)
            v1_rewritten.mkdir(parents=True)
            try:
                spark.sql(f"INSERT INTO {rewritten_tbl} VALUES (2, 'rew')")
                (staged_v1,) = _staged_delta_commit_files(rewritten_loc, 1)
                raw_rf1 = staged_v1.read_bytes()
                reordered_lines = [
                    json.dumps(json.loads(line), sort_keys=True)
                    for line in raw_rf1.decode("utf-8").splitlines()
                    if line.strip()
                ]
                rewritten_bytes = ("\r\n".join(reordered_lines) + "\r\n\r\n").encode("utf-8")

                def _swap_block_for_rewritten() -> None:
                    if v1_rewritten.is_dir():
                        shutil.rmtree(v1_rewritten)
                    v1_rewritten.write_bytes(rewritten_bytes)

                # Keep v1 blocked on attempt 1 so Sail does not backfill beforehand; when proxy returns 429,
                # replace the block with the rewritten CRLF/reordered JSONL so reconciliation recognizes it as
                # ratified, sends set-latest-backfilled-version=1, and commits v2 cleanly.
                unity_fault_proxy.add_rule(
                    FaultRule(
                        route_tag="main",
                        method="POST",
                        path_predicate=lambda p: "/delta/v1/" in p
                        and urlsplit(p).path.endswith("/tables/rewritten_pub"),
                        action="respond",
                        status=429,
                        body=delta_error_bytes("ResourceExhaustedException", 429, "please backfill"),
                        callback=_swap_block_for_rewritten,
                        remaining=1,
                    )
                )
                spark.sql(f"INSERT INTO {rewritten_tbl} VALUES (3, 'after_rew')")
            finally:
                if v1_rewritten.is_dir():
                    shutil.rmtree(v1_rewritten)
            assert 2 in _published_versions(rewritten_loc)
            rewritten_posts = [
                json.loads(r.body.decode("utf-8"))
                for r in unity_fault_proxy.records("main")
                if r.method == "POST"
                and "/delta/v1/" in r.rel_path
                and urlsplit(r.rel_path).path.endswith("/tables/rewritten_pub")
            ]
            assert any(
                u.get("action") == "set-latest-backfilled-version" and u.get("latest-published-version") == 1
                for post in rewritten_posts
                for u in post.get("updates", [])
            ), rewritten_posts
            assert _rows(spark, f"SELECT id, val FROM {rewritten_tbl} ORDER BY id") == [(2, "rew"), (3, "after_rew")]
            unity_fault_proxy.reset()

            # Losing staged commit after 500 unknown outcome (another writer won v1 and its staged file
            # is missing from storage) -> non-blind INSERT OVERWRITE conflicts immediately.
            lost_overwrite_tbl = f"{database}.lost_overwrite"
            spark.sql(f"CREATE TABLE {lost_overwrite_tbl} (id INT, val STRING) USING delta")
            lost_overwrite_loc = _location_to_path(_table_location(spark, lost_overwrite_tbl))

            def _other_wins_v1_missing_staged(record: RecordedRequest) -> None:
                payload = json.loads(record.body.decode("utf-8"))
                my_fname = next(u["commit"]["file-name"] for u in payload["updates"] if u["action"] == "add-commit")
                spark_b.sql(f"INSERT INTO {lost_overwrite_tbl} VALUES (50, 'winner')").collect()
                for staged_path in _staged_delta_commit_files(lost_overwrite_loc, 1):
                    if staged_path.name != my_fname:
                        staged_path.unlink()

            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag="main",
                    method="POST",
                    path_predicate=lambda p: "/delta/v1/" in p and urlsplit(p).path.endswith("/tables/lost_overwrite"),
                    action="respond",
                    status=500,
                    body=delta_error_bytes("InternalError", 500, "unknown 500 while other won"),
                    request_callback=_other_wins_v1_missing_staged,
                    remaining=1,
                )
            )
            with pytest.raises(Exception, match=r"(?i)conflict|concurrent|version"):
                spark.sql(f"INSERT OVERWRITE {lost_overwrite_tbl} VALUES (51, 'should_conflict')")
            unity_fault_proxy.reset()

            # Winning writer's v1 is published & backfilled in UC (commits=[], latest-table-version=1) ->
            # blind append after 500 Lost rebases cleanly to v2.
            lost_rebase_tbl = f"{database}.lost_rebase"
            spark.sql(f"CREATE TABLE {lost_rebase_tbl} (id INT, val STRING) USING delta")
            lost_rebase_loc = _location_to_path(_table_location(spark, lost_rebase_tbl))

            def _strip_v1_commit(
                _record: RecordedRequest,
                status: int,
                headers: dict[str, str],
                body: bytes,
            ) -> tuple[int, dict[str, str], bytes]:
                if status == 200 and body:
                    data = json.loads(body.decode("utf-8"))
                    data["commits"] = [c for c in (data.get("commits") or []) if c.get("version") != 1]
                    return status, headers, json.dumps(data).encode("utf-8")
                return status, headers, body

            def _other_wins_v1_backfilled(record: RecordedRequest) -> None:
                payload = json.loads(record.body.decode("utf-8"))
                my_fname = next(u["commit"]["file-name"] for u in payload["updates"] if u["action"] == "add-commit")
                spark_b.sql(f"INSERT INTO {lost_rebase_tbl} VALUES (50, 'winner')").collect()
                for staged_path in _staged_delta_commit_files(lost_rebase_loc, 1):
                    if staged_path.name != my_fname:
                        staged_path.unlink()
                # Keep v1 stripped from UC's unbackfilled commits across both reconciliation and rebase reloads,
                # accurately reflecting that v1 was already published & backfilled while leaving v2 intact.
                unity_fault_proxy.add_rule(
                    FaultRule(
                        route_tag="main",
                        method="GET",
                        path_predicate=lambda p: "/delta/v1/" in p and urlsplit(p).path.endswith("/tables/lost_rebase"),
                        action="response_transform",
                        response_transform=_strip_v1_commit,
                        remaining=None,
                    )
                )

            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag="main",
                    method="POST",
                    path_predicate=lambda p: "/delta/v1/" in p and urlsplit(p).path.endswith("/tables/lost_rebase"),
                    action="respond",
                    status=500,
                    body=delta_error_bytes("InternalError", 500, "unknown 500 while other won"),
                    request_callback=_other_wins_v1_backfilled,
                    remaining=1,
                )
            )
            spark.sql(f"INSERT INTO {lost_rebase_tbl} VALUES (51, 'rebased_after_lost')")
            assert _rows(spark, f"SELECT id, val FROM {lost_rebase_tbl} ORDER BY id") == [
                (50, "winner"),
                (51, "rebased_after_lost"),
            ]
            unity_fault_proxy.reset()

            # Staged commit externally published to 000...001.json (and backfilled so commits=[] with
            # latest-table-version=1) before 500 unknown outcome -> recognized as ratified by content comparison.
            ext_pub_tbl = f"{database}.ext_pub_ratified"
            spark.sql(f"CREATE TABLE {ext_pub_tbl} (id INT, val STRING) USING delta")
            ext_pub_loc = _location_to_path(_table_location(spark, ext_pub_tbl))

            def _external_publish_and_backfill(record: RecordedRequest) -> None:
                payload = json.loads(record.body.decode("utf-8"))
                fname = next(u["commit"]["file-name"] for u in payload["updates"] if u["action"] == "add-commit")
                staged_bytes = (ext_pub_loc / "_delta_log" / "_staged_commits" / fname).read_bytes()
                _delta_commit_file(ext_pub_loc, 1).write_bytes(staged_bytes)
                unity_fault_proxy.add_rule(
                    FaultRule(
                        route_tag="main",
                        method="GET",
                        path_predicate=lambda p: "/delta/v1/" in p
                        and urlsplit(p).path.endswith("/tables/ext_pub_ratified"),
                        action="response_transform",
                        response_transform=_strip_v1_commit,
                        remaining=None,
                    )
                )
                unity_fault_proxy.add_rule(
                    FaultRule(
                        route_tag="main",
                        method="POST",
                        path_predicate=lambda p: "/delta/v1/" in p
                        and urlsplit(p).path.endswith("/tables/ext_pub_ratified"),
                        action="respond",
                        status=500,
                        body=delta_error_bytes("InternalError", 500, "500 on commit resend"),
                        remaining=None,
                    )
                )

            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag="main",
                    method="POST",
                    path_predicate=lambda p: "/delta/v1/" in p
                    and urlsplit(p).path.endswith("/tables/ext_pub_ratified"),
                    action="forward_then_respond",
                    status=500,
                    body=delta_error_bytes("InternalError", 500, "500 after external publish"),
                    request_callback=_external_publish_and_backfill,
                    remaining=1,
                )
            )
            spark.sql(f"INSERT INTO {ext_pub_tbl} VALUES (60, 'ext_published')")
            assert _rows(spark, f"SELECT id, val FROM {ext_pub_tbl} ORDER BY id") == [(60, "ext_published")]
            unity_fault_proxy.reset()

            # Mismatched-version `file-name` in reconciliation GET /delta/v1/.../tables/<t> fails closed
            # with CommitStateUnknown even when published 00000000000000000001.json is present on storage.
            mismatch_tbl = f"{database}.reconcile_mismatch_fname"
            spark.sql(f"CREATE TABLE {mismatch_tbl} (id INT, val STRING) USING delta")
            mismatch_loc = _location_to_path(_table_location(spark, mismatch_tbl))
            mismatch_hits = [0]

            def _rewrite_v1_fname_mismatch(
                _record: RecordedRequest,
                status: int,
                headers: dict[str, str],
                body: bytes,
            ) -> tuple[int, dict[str, str], bytes]:
                if status == 200 and body:
                    data = json.loads(body.decode("utf-8"))
                    for commit in data.get("commits") or []:
                        if commit.get("version") == 1:
                            commit["file-name"] = f"00000000000000000000.{uuid.uuid4()}.json"
                            mismatch_hits[0] += 1
                    return status, headers, json.dumps(data).encode("utf-8")
                return status, headers, body

            def _publish_v1_and_arm_mismatch(record: RecordedRequest) -> None:
                payload = json.loads(record.body.decode("utf-8"))
                fname = next(u["commit"]["file-name"] for u in payload["updates"] if u["action"] == "add-commit")
                staged_bytes = (mismatch_loc / "_delta_log" / "_staged_commits" / fname).read_bytes()
                _delta_commit_file(mismatch_loc, 1).write_bytes(staged_bytes)
                unity_fault_proxy.add_rule(
                    FaultRule(
                        route_tag="main",
                        method="GET",
                        path_predicate=lambda p: "/delta/v1/" in p
                        and urlsplit(p).path.endswith("/tables/reconcile_mismatch_fname"),
                        action="response_transform",
                        response_transform=_rewrite_v1_fname_mismatch,
                        remaining=1,
                    )
                )
                unity_fault_proxy.add_rule(
                    FaultRule(
                        route_tag="main",
                        method="POST",
                        path_predicate=lambda p: "/delta/v1/" in p
                        and urlsplit(p).path.endswith("/tables/reconcile_mismatch_fname"),
                        action="respond",
                        status=500,
                        body=delta_error_bytes("InternalError", 500, "500 on commit resend"),
                        remaining=None,
                    )
                )

            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag="main",
                    method="POST",
                    path_predicate=lambda p: "/delta/v1/" in p
                    and urlsplit(p).path.endswith("/tables/reconcile_mismatch_fname"),
                    action="forward_then_respond",
                    status=500,
                    body=delta_error_bytes("InternalError", 500, "500 before mismatched-filename reconciliation"),
                    request_callback=_publish_v1_and_arm_mismatch,
                    remaining=1,
                )
            )
            with pytest.raises(Exception, match=r"(?i)did not tell whether version 1.*staged commit is kept"):
                spark.sql(f"INSERT INTO {mismatch_tbl} VALUES (70, 'mismatch')")
            assert mismatch_hits[0] == 1, f"expected mismatched-filename transform to fire once, got {mismatch_hits[0]}"
            assert _staged_delta_commit_files(mismatch_loc, 1), "expected staged commit file to be preserved on unknown"
            unity_fault_proxy.reset()
            assert _rows(spark, f"SELECT id, val FROM {mismatch_tbl} ORDER BY id") == [(70, "mismatch")]

            # Reconciliation response with only a v0 entry in `commits` while `latest-table-version == 1`
            # reconciles cleanly via published `00000000000000000001.json`.
            only_v0_tbl = f"{database}.reconcile_only_v0"
            spark.sql(f"CREATE TABLE {only_v0_tbl} (id INT, val STRING) USING delta")
            only_v0_loc = _location_to_path(_table_location(spark, only_v0_tbl))
            v0_size = _delta_commit_file(only_v0_loc, 0).stat().st_size
            only_v0_hits = [0]

            def _replace_commits_with_only_v0(
                _record: RecordedRequest,
                status: int,
                headers: dict[str, str],
                body: bytes,
            ) -> tuple[int, dict[str, str], bytes]:
                if status == 200 and body:
                    data = json.loads(body.decode("utf-8"))
                    data["latest-table-version"] = 1
                    data["commits"] = [
                        {
                            "version": 0,
                            "timestamp": 1,
                            "file-name": "00000000000000000000.json",
                            "file-size": v0_size,
                            "file-modification-timestamp": 1,
                        }
                    ]
                    only_v0_hits[0] += 1
                    return status, headers, json.dumps(data).encode("utf-8")
                return status, headers, body

            def _publish_v1_and_arm_only_v0(record: RecordedRequest) -> None:
                payload = json.loads(record.body.decode("utf-8"))
                fname = next(u["commit"]["file-name"] for u in payload["updates"] if u["action"] == "add-commit")
                staged_bytes = (only_v0_loc / "_delta_log" / "_staged_commits" / fname).read_bytes()
                _delta_commit_file(only_v0_loc, 1).write_bytes(staged_bytes)
                unity_fault_proxy.add_rule(
                    FaultRule(
                        route_tag="main",
                        method="GET",
                        path_predicate=lambda p: "/delta/v1/" in p
                        and urlsplit(p).path.endswith("/tables/reconcile_only_v0"),
                        action="response_transform",
                        response_transform=_replace_commits_with_only_v0,
                        remaining=1,
                    )
                )
                unity_fault_proxy.add_rule(
                    FaultRule(
                        route_tag="main",
                        method="POST",
                        path_predicate=lambda p: "/delta/v1/" in p
                        and urlsplit(p).path.endswith("/tables/reconcile_only_v0"),
                        action="respond",
                        status=500,
                        body=delta_error_bytes("InternalError", 500, "500 on commit resend"),
                        remaining=None,
                    )
                )

            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag="main",
                    method="POST",
                    path_predicate=lambda p: "/delta/v1/" in p
                    and urlsplit(p).path.endswith("/tables/reconcile_only_v0"),
                    action="forward_then_respond",
                    status=500,
                    body=delta_error_bytes("InternalError", 500, "500 before only-v0 reconciliation"),
                    request_callback=_publish_v1_and_arm_only_v0,
                    remaining=1,
                )
            )
            spark.sql(f"INSERT INTO {only_v0_tbl} VALUES (71, 'only_v0_reconciled')")
            assert only_v0_hits[0] == 1, f"expected only-v0 transform to fire once, got {only_v0_hits[0]}"
            assert _rows(spark, f"SELECT id, val FROM {only_v0_tbl} ORDER BY id") == [(71, "only_v0_reconciled")]
        finally:
            unity_fault_proxy.reset()


def test_legacy_uc_multipage_bootstrap_ctas_adopt_and_no_credentials(
    spark: SparkSession,
    unity_rest_url: str,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """Legacy uc-0.4.0: multi-page GET /delta/preview/commits, missing _delta_log v0 bootstrap,
    post-v0 column-mapping Preview CTAS, zero-zombie failing Preview CTAS, and zero /credentials calls."""
    _require_legacy(unity_uses_delta_api)
    unity_fault_proxy.reset()
    try:
        # Legacy multi-page GET /delta/preview/commits (proxy slices real commits to page size 1,
        # keeping real latest_table_version=3)!
        mp_tbl = f"{database}.mp_tbl"
        spark.sql(f"CREATE TABLE {mp_tbl} (id INT, val STRING) USING delta")
        mp_loc = _location_to_path(_table_location(spark, mp_tbl))
        v1_block = _delta_commit_file(mp_loc, 1)
        v1_block.mkdir(parents=True)
        try:
            spark.sql(f"INSERT INTO {mp_tbl} VALUES (1, 'p1')")
            spark.sql(f"INSERT INTO {mp_tbl} VALUES (2, 'p2')")
            spark.sql(f"INSERT INTO {mp_tbl} VALUES (3, 'p3')")
        finally:
            shutil.rmtree(v1_block)

        def _slice_one_commit(
            _record: RecordedRequest,
            status: int,
            headers: dict[str, str],
            body: bytes,
        ) -> tuple[int, dict[str, str], bytes]:
            if status == 200 and body:
                data = json.loads(body.decode("utf-8"))
                commits = sorted(data.get("commits") or [], key=lambda c: c.get("version", 0))
                if len(commits) > 1:
                    data["commits"] = commits[:1]
                return status, headers, json.dumps(data).encode("utf-8")
            return status, headers, body

        unity_fault_proxy.reset()
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: urlsplit(p).path == "/delta/preview/commits",
                action="response_transform",
                response_transform=_slice_one_commit,
                remaining=None,
            )
        )
        assert _rows(spark, f"SELECT id, val FROM {mp_tbl} ORDER BY id") == [(1, "p1"), (2, "p2"), (3, "p3")]
        get_commits_calls = [
            r
            for r in unity_fault_proxy.records("main")
            if r.method == "GET" and urlsplit(r.rel_path).path == "/delta/preview/commits"
        ]
        assert len(get_commits_calls) >= 3, f"expected >=3 paginated commit pages, got {len(get_commits_calls)}"
        unity_fault_proxy.reset()

        # Legacy uc-0.4.0 missing _delta_log bootstraps v0 on read.
        leg_boot = f"{database}.leg_boot"
        stg = requests.post(
            f"{unity_rest_url}/staging-tables",
            json={"name": "leg_boot", "catalog_name": DEFAULT_CATALOG, "schema_name": database},
            timeout=10,
        )
        stg.raise_for_status()
        stg_json = stg.json()
        boot_path = _location_to_path(stg_json["staging_location"])
        assert not (boot_path / "_delta_log").exists()
        _create_table_with_table_api(
            unity_rest_url,
            leg_boot,
            stg_json["staging_location"],
            [_unity_column("id", "INT", 0)],
            properties={
                "io.unitycatalog.tableId": stg_json["id"],
                "delta.feature.catalogManaged": "supported",
                "delta.enableInCommitTimestamps": "true",
            },
        ).raise_for_status()
        # Rejected maintenance must not initialize a legacy table, even for a preview.
        for suffix in (" DRY RUN", ""):
            with pytest.raises(Exception, match="DATA_CLEANUP"):
                spark.sql(f"VACUUM {leg_boot}{suffix}").collect()
            assert not (boot_path / "_delta_log").exists()
        with pytest.raises(Exception, match="Delta log not found"):
            spark.sql(f"RESTORE TABLE {leg_boot} TO VERSION AS OF 0").collect()
        assert not (boot_path / "_delta_log").exists()
        assert _rows(spark, f"SELECT id FROM {leg_boot}") == []
        assert _delta_commit_file(boot_path, 0).is_file()

        # Legacy uc-0.4.0 post-v0 column-mapping Preview CTAS writes data + column-mapped physical
        # names in v0 BEFORE POST /tables registration (no v1 commit, no raw option.* properties).
        post_v0_observed: list[dict[str, Any]] = []

        def _observe_preview_ctas_post_tables(record: RecordedRequest) -> None:
            payload = json.loads(record.body.decode("utf-8"))
            if payload.get("name") != "ctas_post_v0_cm":
                return
            loc = _location_to_path(payload["storage_location"])
            post_v0_observed.append(
                {
                    "location": loc,
                    "v0_exists": _delta_commit_file(loc, 0).is_file(),
                    "properties": dict(payload.get("properties") or {}),
                }
            )

        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="POST",
                path_predicate=lambda p: urlsplit(p).path == "/tables",
                action="before_forward",
                request_callback=_observe_preview_ctas_post_tables,
                remaining=1,
            )
        )
        spark.sql(
            f"""
            CREATE TABLE {database}.ctas_post_v0_cm
            USING delta
            PARTITIONED BY (p)
            TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
            AS SELECT 42 AS id, 'grpA' AS p
            """
        )
        assert _rows(spark, f"SELECT id, p FROM {database}.ctas_post_v0_cm") == [(42, "grpA")]
        assert len(post_v0_observed) == 1, post_v0_observed
        assert post_v0_observed[0]["v0_exists"] is True, "expected v0 log written BEFORE POST /tables"
        post_props = post_v0_observed[0]["properties"]
        assert post_props.get("delta.feature.catalogManaged") == "supported", post_props
        assert post_props.get("delta.columnMapping.mode") == "name", post_props
        assert not any(k.startswith("option.") for k in post_props), post_props

        cm_path = post_v0_observed[0]["location"]
        assert _published_versions(cm_path) == [0], _published_versions(cm_path)
        assert not _staged_delta_commit_files(cm_path, 1)
        v0_actions = _delta_commit_actions(cm_path, 0)
        (v0_meta,) = _actions(v0_actions, "metaData")
        v0_adds = _actions(v0_actions, "add")
        v0_fields = {f["name"]: f for f in json.loads(v0_meta["schemaString"])["fields"]}
        phys_id = v0_fields["id"]["metadata"]["delta.columnMapping.physicalName"]
        phys_p = v0_fields["p"]["metadata"]["delta.columnMapping.physicalName"]
        assert phys_id != "id"
        assert phys_p != "p"
        pq_files = [p for p in cm_path.rglob("*.parquet") if "_delta_log" not in p.parts]
        assert pq_files
        assert any(add["partitionValues"] == {phys_p: "grpA"} for add in v0_adds), v0_adds
        assert all(
            re.fullmatch(r"[A-Za-z0-9]{2}/part-[^/]+\.parquet", p.relative_to(cm_path).as_posix()) for p in pq_files
        ), pq_files
        assert phys_id in pq.read_schema(pq_files[0]).names

        # Failing Preview CTAS leaves ZERO zombie UC table registration (stages, fails during
        # execution, never calls POST /tables, and subsequent CTAS with the same name succeeds).
        unity_fault_proxy.clear_records()
        with pytest.raises(Exception, match=r"preview ctas failure"):
            spark.sql(
                f"""
                CREATE TABLE {database}.ctas_zero_zombie
                USING delta
                AS SELECT id, CASE WHEN id = 3 THEN raise_error('preview ctas failure') ELSE 'x' END AS name
                FROM range(5)
                """
            )
        assert not spark.catalog.tableExists(f"{database}.ctas_zero_zombie")
        zombie_staging_posts = [
            r
            for r in unity_fault_proxy.records("main")
            if r.method == "POST"
            and urlsplit(r.rel_path).path == "/staging-tables"
            and json.loads(r.body.decode("utf-8")).get("name") == "ctas_zero_zombie"
        ]
        assert len(zombie_staging_posts) == 1, zombie_staging_posts
        zombie_table_posts = [
            r
            for r in unity_fault_proxy.records("main")
            if r.method == "POST"
            and urlsplit(r.rel_path).path == "/tables"
            and json.loads(r.body.decode("utf-8")).get("name") == "ctas_zero_zombie"
        ]
        assert zombie_table_posts == [], f"expected zero POST /tables on failing Preview CTAS: {zombie_table_posts}"
        spark.sql(f"CREATE TABLE {database}.ctas_zero_zombie USING delta AS SELECT 7 AS id, 'ok' AS name")
        assert _rows(spark, f"SELECT id, name FROM {database}.ctas_zero_zombie") == [(7, "ok")]

        # Legacy uc-0.4.0 never calls /credentials.
        assert not [r for r in unity_fault_proxy.records("main") if "/credentials" in r.rel_path]
    finally:
        unity_fault_proxy.reset()


def test_delta_v1_single_flight_config_and_probe_behaviors(
    spark: SparkSession,
    unity_rest_url: str,
    unity_storage_root: Path,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
) -> None:
    """Single-flight /delta/v1/config coalescing, missing catalog non-caching, refused config
    with load_table reuse, pre-header & mid-body TCP drop retries, arbitrary 200 config, and
    400 UnsupportedTableFormatException fallback on real uc-0.8.0."""
    _require_v1(unity_uses_delta_api)
    unity_fault_proxy.reset()
    created_catalogs: list[str] = []
    try:
        # Single-flight coalescing: 8 concurrent queries on a brand-new real UC catalog with 80ms-delayed /config -> 1 hit.
        sf_cat = f"sfcat_{uuid.uuid4().hex[:6]}"
        create_uc_catalog(unity_rest_url, sf_cat, unity_storage_root / sf_cat)
        created_catalogs.append(sf_cat)
        create_uc_schema(unity_rest_url, sf_cat, "db")
        seed_delta_v1_table_with_rows(unity_rest_url, sf_cat, "db", "t1", {"id": [1], "val": ["ok"]})

        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: p.startswith("/delta/v1/config") and sf_cat in p,
                action="before_forward",
                delay_seconds=0.08,
                remaining=None,
            )
        )
        unity_fault_proxy.clear_records()

        def _run_one(_i: int) -> list[tuple[Any, ...]]:
            return _rows(spark, f"SELECT id, val FROM {sf_cat}.db.t1")

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(_run_one, range(8)))
        assert all(r == [(1, "ok")] for r in results)
        config_hits = [
            r
            for r in unity_fault_proxy.records("main")
            if r.rel_path.startswith("/delta/v1/config") and sf_cat in r.rel_path
        ]
        assert len(config_hits) == 1, f"expected single-flight /delta/v1/config hit == 1, got {len(config_hits)}"
        unity_fault_proxy.reset()

        # Missing catalog 404 NoSuchCatalogException is not cached; creating catalog via POST /catalogs
        #     on real uc-0.8.0 succeeds via V1 afterward!
        missing_cat = f"misscat_{uuid.uuid4().hex[:6]}"
        with pytest.raises(Exception, match=r"(?i)not found|catalog"):
            spark.sql(f"CREATE TABLE {missing_cat}.db.t1 (id INT, val STRING) USING delta")
        create_uc_catalog(unity_rest_url, missing_cat, unity_storage_root / missing_cat)
        created_catalogs.append(missing_cat)
        create_uc_schema(unity_rest_url, missing_cat, "db")
        unity_fault_proxy.clear_records()
        spark.sql(f"CREATE TABLE {missing_cat}.db.t1 (id INT, val STRING) USING delta")
        spark.sql(f"INSERT INTO {missing_cat}.db.t1 VALUES (2, 'found')")
        assert _rows(spark, f"SELECT id, val FROM {missing_cat}.db.t1") == [(2, "found")]
        assert any(
            r.rel_path.startswith("/delta/v1/config") and missing_cat in r.rel_path
            for r in unity_fault_proxy.records("main")
        )
        assert not [r for r in unity_fault_proxy.records("main") if "/delta/preview/commits" in r.rel_path]

        # Unstructured 404 on /delta/v1/config + 503->200 fallback load_table probe caches V1, and
        #     reuse_cat reuses probed load_table with ZERO duplicate requests ([503, 200])!
        refuse_cat = f"refcat_{uuid.uuid4().hex[:6]}"
        create_uc_catalog(unity_rest_url, refuse_cat, unity_storage_root / refuse_cat)
        created_catalogs.append(refuse_cat)
        create_uc_schema(unity_rest_url, refuse_cat, "db")
        seed_delta_v1_table_with_rows(unity_rest_url, refuse_cat, "db", "t1", {"id": [3], "val": ["reused"]})

        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: p.startswith("/delta/v1/config") and refuse_cat in p,
                action="respond",
                status=404,
                body=b"not found",
                headers={"Content-Type": "text/plain"},
                remaining=1,
            )
        )
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: f"/delta/v1/catalogs/{refuse_cat}/schemas/db/tables/t1" in p,
                action="respond",
                status=503,
                body=delta_error_bytes("ServiceUnavailableException", 503, "transient"),
                remaining=1,
            )
        )
        unity_fault_proxy.clear_records()
        assert _rows(spark, f"SELECT id, val FROM {refuse_cat}.db.t1") == [(3, "reused")]
        load_reqs = [
            r
            for r in unity_fault_proxy.records("main")
            if r.method == "GET" and f"/delta/v1/catalogs/{refuse_cat}/schemas/db/tables/t1" in r.rel_path
        ]
        assert load_reqs[0].status == 503
        assert load_reqs[1].status == 200
        unity_fault_proxy.clear_records()
        assert _rows(spark, f"SELECT count(*) AS c FROM {refuse_cat}.db.t1") == [(1,)]
        assert not [
            r
            for r in unity_fault_proxy.records("main")
            if r.rel_path.startswith("/delta/v1/config") and refuse_cat in r.rel_path
        ]

        reuse_cat = f"reusecat_{uuid.uuid4().hex[:6]}"
        create_uc_catalog(unity_rest_url, reuse_cat, unity_storage_root / reuse_cat)
        created_catalogs.append(reuse_cat)
        create_uc_schema(unity_rest_url, reuse_cat, "db")
        seed_delta_v1_table_with_rows(unity_rest_url, reuse_cat, "db", "t1", {"id": [3], "val": ["reuse"]})
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: p.startswith("/delta/v1/config") and reuse_cat in p,
                action="respond",
                status=404,
                body=b"not found",
                headers={"Content-Type": "text/plain"},
                remaining=1,
            )
        )
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: f"/delta/v1/catalogs/{reuse_cat}/schemas/db/tables/t1" in p,
                action="respond",
                status=503,
                body=delta_error_bytes("ServiceUnavailableException", 503, "transient"),
                remaining=1,
            )
        )
        unity_fault_proxy.clear_records()
        with pytest.raises(Exception, match=r"(?i)Snapshot references require an Iceberg table|not supported"):
            spark.sql(f"ALTER TABLE {reuse_cat}.db.t1 CREATE BRANCH b1")
        reuse_load_reqs = [
            r
            for r in unity_fault_proxy.records("main")
            if r.method == "GET" and f"/delta/v1/catalogs/{reuse_cat}/schemas/db/tables/t1" in r.rel_path
        ]
        assert [r.status for r in reuse_load_reqs] == [503, 200]

        # 403 on /delta/v1/config fails immediately without calling load_table and without latching the cache.
        forbidden_cat = f"forbcat_{uuid.uuid4().hex[:6]}"
        create_uc_catalog(unity_rest_url, forbidden_cat, unity_storage_root / forbidden_cat)
        created_catalogs.append(forbidden_cat)
        create_uc_schema(unity_rest_url, forbidden_cat, "db")
        seed_delta_v1_table_with_rows(unity_rest_url, forbidden_cat, "db", "t1", {"id": [30], "val": ["forb"]})
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: p.startswith("/delta/v1/config") and forbidden_cat in p,
                action="respond",
                status=403,
                body=delta_error_bytes("ForbiddenException", 403, "config denied"),
                remaining=1,
            )
        )
        unity_fault_proxy.clear_records()
        with pytest.raises(Exception, match=r"(?i)403|forbidden|config denied|permission"):
            spark.sql(f"SELECT id, val FROM {forbidden_cat}.db.t1").collect()
        forb_config_reqs = [
            r
            for r in unity_fault_proxy.records("main")
            if r.rel_path.startswith("/delta/v1/config") and forbidden_cat in r.rel_path
        ]
        assert [r.status for r in forb_config_reqs] == [403]
        forb_load_reqs = [
            r
            for r in unity_fault_proxy.records("main")
            if r.method == "GET" and f"/delta/v1/catalogs/{forbidden_cat}/schemas/db/tables/t1" in r.rel_path
        ]
        assert forb_load_reqs == []
        unity_fault_proxy.clear_records()
        assert _rows(spark, f"SELECT id, val FROM {forbidden_cat}.db.t1") == [(30, "forb")]
        retry_config_reqs = [
            r
            for r in unity_fault_proxy.records("main")
            if r.rel_path.startswith("/delta/v1/config") and forbidden_cat in r.rel_path
        ]
        assert [r.status for r in retry_config_reqs] == [200]
        assert not [r for r in unity_fault_proxy.records("main") if "/delta/preview/commits" in r.rel_path]

        # Pre-header TCP drop and mid-body truncated TCP drop (partial_body) on load_table are retried.
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: f"/delta/v1/catalogs/{refuse_cat}/schemas/db/tables/t1" in p,
                action="drop_tcp",
                remaining=1,
            )
        )
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: f"/delta/v1/catalogs/{refuse_cat}/schemas/db/tables/t1" in p,
                action="partial_body",
                status=200,
                body=b'{"metadata":{"table-uuid":"trun',
                declared_content_length=512,
                remaining=1,
            )
        )
        assert _rows(spark, f"SELECT id, val FROM {refuse_cat}.db.t1") == [(3, "reused")]

        # Any 200 /delta/v1/config body (even minimal arbitrary JSON) enables V1.
        any200_cat = f"any200_{uuid.uuid4().hex[:6]}"
        create_uc_catalog(unity_rest_url, any200_cat, unity_storage_root / any200_cat)
        created_catalogs.append(any200_cat)
        create_uc_schema(unity_rest_url, any200_cat, "db")
        seed_delta_v1_table_with_rows(unity_rest_url, any200_cat, "db", "t1", {"id": [4], "val": ["any200"]})
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: p.startswith("/delta/v1/config") and any200_cat in p,
                action="respond",
                status=200,
                body=b'{"unexpected_field": true}',
                remaining=1,
            )
        )
        assert _rows(spark, f"SELECT id, val FROM {any200_cat}.db.t1") == [(4, "any200")]

        # Confirmed V1 surfaces 501, while 400 UnsupportedTableFormatException falls back cleanly.
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: f"/delta/v1/catalogs/{any200_cat}/schemas/db/tables/t1" in p,
                action="respond",
                status=501,
                body=delta_error_bytes("NotImplementedException", 501, "not impl"),
                remaining=1,
            )
        )
        with pytest.raises(Exception, match=r"(?i)501|not impl|load Delta table"):
            spark.sql(f"SELECT * FROM {any200_cat}.db.t1").collect()

        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: f"/delta/v1/catalogs/{any200_cat}/schemas/db/tables/t1" in p,
                action="respond",
                status=400,
                body=delta_error_bytes("UnsupportedTableFormatException", 400, "not delta api"),
                remaining=1,
            )
        )
        assert _rows(spark, f"SELECT id, val FROM {any200_cat}.db.t1") == [(4, "any200")]
    finally:
        unity_fault_proxy.reset()
        for cat in created_catalogs:
            delete_uc_catalog(unity_rest_url, cat)


def test_legacy_preview_api_fallback_payloads_and_retries(
    spark: SparkSession,
    unity_rest_url: str,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """Real uc-0.4.0 legacy Preview API: metadata commit payloads, 503 retry on GET /delta/preview/commits,
    Preview caching, VARIANT/ARRAY<VARIANT> metadata rejection, and POST /staging-tables 409 race recovery."""
    _require_legacy(unity_uses_delta_api)
    unity_fault_proxy.reset()
    try:
        # 1. Create managed Delta table with primitives, decimal, nested struct/array/map, comment,
        # partition, and property -> INSERT -> ALTER triggers legacy POST /delta/preview/commits with `metadata`!
        spark.sql(
            f"""
            CREATE TABLE {database}.leg_tbl (
                id INT COMMENT 'pk',
                amt DECIMAL(10, 2),
                nested STRUCT<k: STRING, arr: ARRAY<INT>, mp: MAP<STRING, BIGINT>>,
                p STRING
            )
            USING delta
            PARTITIONED BY (p)
            COMMENT 'legacy table comment'
            TBLPROPERTIES ('custom.leg' = 'yes')
            """
        )
        spark.sql(
            f"""
            INSERT INTO {database}.leg_tbl
            SELECT 1, CAST(12.34 AS DECIMAL(10, 2)), named_struct('k', 'a', 'arr', array(1, 2), 'mp', map('m', 9L)), 'p1'
            """
        )
        spark.sql(f"ALTER TABLE {database}.leg_tbl SET TBLPROPERTIES ('custom.leg2' = 'v2')")
        commits = [
            json.loads(r.body.decode("utf-8"))
            for r in unity_fault_proxy.records("main")
            if r.method == "POST" and urlsplit(r.rel_path).path == "/delta/preview/commits"
        ]
        assert commits, "expected POST /delta/preview/commits requests"
        meta_commits = [c for c in commits if c.get("metadata") is not None]
        assert meta_commits, f"expected metadata in legacy commit payload: {commits}"
        meta_payload = meta_commits[-1]["metadata"]
        assert meta_payload["properties"]["properties"].get("custom.leg2") == "v2"

        # 2. Transient 503 on GET /delta/preview/commits is retried transparently!
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: urlsplit(p).path == "/delta/preview/commits",
                action="respond",
                status=503,
                body=b'{"error_code":"TEMPORARILY_UNAVAILABLE","message":"retry me"}',
                remaining=1,
            )
        )
        assert _rows(spark, f"SELECT id, CAST(amt AS STRING) AS a, nested.k AS k, p FROM {database}.leg_tbl") == [
            (1, "12.34", "a", "p1")
        ]

        # 3. Legacy Preview API is cached (no repeat /delta/v1/ calls on subsequent queries).
        unity_fault_proxy.clear_records()
        assert _rows(spark, f"SELECT count(*) AS c FROM {database}.leg_tbl") == [(1,)]
        assert not [r for r in unity_fault_proxy.records("main") if "/delta/v1/" in r.rel_path]

        # 4. VARIANT / ARRAY<VARIANT> metadata commit on legacy Preview API is rejected cleanly!
        spark.sql(f"CREATE TABLE {database}.leg_var (id INT) USING delta")
        with pytest.raises(Exception, match=r"(?i)variant|not supported|metadata"):
            spark.sql(f"CREATE OR REPLACE TABLE {database}.leg_var (id INT, v VARIANT) USING delta")
        with pytest.raises(Exception, match=r"(?i)variant|not supported|metadata"):
            spark.sql(f"CREATE OR REPLACE TABLE {database}.leg_var (id INT, va ARRAY<VARIANT>) USING delta")

        # 5. Legacy CREATE TABLE IF NOT EXISTS concurrent 409 TABLE_ALREADY_EXISTS race on /staging-tables!
        race_tbl = f"{database}.race_tbl"
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="POST",
                path_predicate=lambda p: urlsplit(p).path == "/staging-tables",
                action="respond",
                status=409,
                body=b'{"error_code":"TABLE_ALREADY_EXISTS","message":"created concurrently"}',
                callback=lambda: _create_unity_managed_delta_table(
                    race_tbl,
                    unity_rest_url,
                    [_unity_column("id", "INT", 0), _unity_column("name", "STRING", 1)],
                    delta_api=False,
                ),
                remaining=1,
            )
        )
        spark.sql(f"CREATE TABLE IF NOT EXISTS {race_tbl} (id INT, name STRING) USING delta")
        assert _rows(spark, f"SELECT id, name FROM {race_tbl}") == []

        # 6. Legacy non-already-exists 409 (LOCATION_OVERLAP) on POST /staging-tables and POST /tables
        #    must surface the real 409 message for both CREATE TABLE and CREATE TABLE IF NOT EXISTS.
        overlap_msg = "Location overlaps existing table"
        overlap_body = json.dumps({"error_code": "LOCATION_OVERLAP", "message": overlap_msg}).encode("utf-8")
        for endpoint_tag, endpoint_path in [
            ("stg", "/staging-tables"),
            ("tbl", "/tables"),
        ]:
            for stmt_tag, sql_template in [
                ("create", "CREATE TABLE {tbl} (id INT) USING delta"),
                ("ine", "CREATE TABLE IF NOT EXISTS {tbl} (id INT) USING delta"),
                ("ine_ctas", "CREATE TABLE IF NOT EXISTS {tbl} USING delta AS SELECT 1 AS id"),
            ]:
                tbl_409 = f"{database}.leg_409_{endpoint_tag}_{stmt_tag}"
                unity_fault_proxy.add_rule(
                    FaultRule(
                        route_tag="main",
                        method="POST",
                        path_predicate=lambda p, ep=endpoint_path: urlsplit(p).path == ep,
                        action="respond",
                        status=409,
                        body=overlap_body,
                        remaining=1,
                    )
                )
                with pytest.raises(Exception, match=overlap_msg) as exc_409:
                    spark.sql(sql_template.format(tbl=tbl_409)).collect()
                err_text = str(exc_409.value)
                assert overlap_msg in err_text, err_text
                assert "already exists" not in err_text.lower(), err_text
                assert "not found" not in err_text.lower(), err_text
    finally:
        unity_fault_proxy.reset()


def test_pagination_loop_guard_large_404_bearer_redaction_and_commit_errors(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """Repeated page tokens stop cleanly; >4096B 404 body never leaks bearer token; table-uuid mismatch,
    invalid latest-table-version (-2), and omitted latest-table-version handled; commit error matrix
    (400/401/403/404/501) redacts bearer token and 429 Retry-After (delta-seconds & RFC 2822 HTTP-date) retries."""
    _require_v1(unity_uses_delta_api)
    unity_fault_proxy.reset()
    try:
        # Repeated next_page_token fails cleanly instead of looping infinitely.
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="bearer_cat",
                method="GET",
                path_predicate=lambda p: urlsplit(p).path == "/schemas",
                action="respond",
                status=200,
                body=json.dumps(
                    {
                        "schemas": [{"name": database, "catalog_name": DEFAULT_CATALOG}],
                        "next_page_token": "p1",
                    }
                ).encode("utf-8"),
                remaining=2,
            )
        )
        with pytest.raises(Exception, match=r"(?i)page token again|failed to list schemas"):
            spark.sql("SHOW SCHEMAS IN bearer_cat").collect()
        unity_fault_proxy.reset()

        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="bearer_cat",
                method="GET",
                path_predicate=lambda p: urlsplit(p).path == "/tables",
                action="respond",
                status=200,
                body=b'{"tables":[],"next_page_token":"p1"}',
                remaining=2,
            )
        )
        with pytest.raises(Exception, match=r"(?i)page token again|failed to list tables"):
            spark.sql(f"SHOW TABLES IN bearer_cat.{database}").collect()
        unity_fault_proxy.reset()

        # >4096B 404 error body does not fail unexpectedly and never leaks bearer token.
        big_body = "x" * 6000
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="bearer_cat",
                method="GET",
                path_predicate=lambda p: f"/tables/{DEFAULT_CATALOG}.{database}.big404" in p,
                action="respond",
                status=404,
                body=json.dumps({"error_code": "TABLE_DOES_NOT_EXIST", "message": big_body}).encode("utf-8"),
                remaining=1,
            )
        )
        with pytest.raises(Exception, match=r"(?i)not found|404|big404") as exc_404:
            spark.sql(f"SELECT * FROM bearer_cat.{database}.big404").collect()
        assert _BEARER_SECRET not in str(exc_404.value)

        # table-uuid mismatch, invalid latest-table-version (-2), and omitted latest-table-version.
        meta_tbl = f"bearer_cat.{database}.meta_check"
        spark.sql(f"CREATE TABLE {meta_tbl} (id INT, val STRING) USING delta")
        spark.sql(f"INSERT INTO {meta_tbl} VALUES (1, 'ok')")
        spark.sql(f"INSERT INTO {meta_tbl} VALUES (2, 'v2')")
        meta_loc = _location_to_path(_table_location(spark, meta_tbl))
        _delta_commit_file(meta_loc, 2).unlink()

        def _is_meta_load(p: str) -> bool:
            return "/delta/v1/" in p and urlsplit(p).path.endswith("/tables/meta_check")

        def _mismatch_uuid(
            _r: RecordedRequest, status: int, headers: dict[str, str], body: bytes
        ) -> tuple[int, dict[str, str], bytes]:
            data = json.loads(body.decode("utf-8"))
            data["metadata"]["table-uuid"] = str(uuid.uuid4())
            return status, headers, json.dumps(data).encode("utf-8")

        unity_fault_proxy.add_rule(
            FaultRule(
                "bearer_cat", "GET", _is_meta_load, "response_transform", response_transform=_mismatch_uuid, remaining=1
            )
        )
        with pytest.raises(Exception, match=r"(?i)table id mismatch"):
            spark.sql(f"SELECT * FROM {meta_tbl}").collect()

        def _invalid_ver(
            _r: RecordedRequest, status: int, headers: dict[str, str], body: bytes
        ) -> tuple[int, dict[str, str], bytes]:
            data = json.loads(body.decode("utf-8"))
            data["latest-table-version"] = -2
            return status, headers, json.dumps(data).encode("utf-8")

        unity_fault_proxy.add_rule(
            FaultRule(
                "bearer_cat", "GET", _is_meta_load, "response_transform", response_transform=_invalid_ver, remaining=1
            )
        )
        with pytest.raises(Exception, match=r"(?i)invalid latest table version"):
            spark.sql(f"SELECT * FROM {meta_tbl}").collect()

        def _omit_ver(
            _r: RecordedRequest, status: int, headers: dict[str, str], body: bytes
        ) -> tuple[int, dict[str, str], bytes]:
            data = json.loads(body.decode("utf-8"))
            data.pop("latest-table-version", None)
            return status, headers, json.dumps(data).encode("utf-8")

        unity_fault_proxy.add_rule(
            FaultRule(
                "bearer_cat", "GET", _is_meta_load, "response_transform", response_transform=_omit_ver, remaining=1
            )
        )
        assert _rows(spark, f"SELECT id, val FROM {meta_tbl} ORDER BY id") == [(1, "ok"), (2, "v2")]

        # Commit error matrix (400, 401, 403, 404, 501) + 429 Retry-After (delta-seconds "1" & RFC 2822 HTTP-date).
        commit_tbl = f"bearer_cat.{database}.commit_err"
        spark.sql(f"CREATE TABLE {commit_tbl} (id INT) USING delta")

        def _is_commit(p: str) -> bool:
            return "/delta/v1/" in p and urlsplit(p).path.endswith("/tables/commit_err")

        for status, err_type in [
            (400, "BadRequestException"),
            (401, "UnauthorizedException"),
            (403, "ForbiddenException"),
            (404, "NoSuchTableException"),
            (501, "NotImplementedException"),
        ]:
            unity_fault_proxy.add_rule(
                FaultRule(
                    "bearer_cat",
                    "POST",
                    _is_commit,
                    "respond",
                    status=status,
                    body=delta_error_bytes(err_type, status, f"commit failed {status}"),
                    remaining=1,
                )
            )
            with pytest.raises(
                Exception, match=r"(?i)commit failed|unauthorized|forbidden|not found|not supported|error"
            ) as exc:
                spark.sql(f"INSERT INTO {commit_tbl} VALUES (1)")
            assert _BEARER_SECRET not in str(exc.value)

        # 429 with delta-seconds Retry-After: 1 -> sleeps ~1s and retries cleanly!
        unity_fault_proxy.add_rule(
            FaultRule(
                "bearer_cat",
                "POST",
                _is_commit,
                "respond",
                status=429,
                headers={"Retry-After": "1"},
                body=delta_error_bytes("TooManyRequestsException", 429, "slow down"),
                remaining=1,
            )
        )
        t0 = time.monotonic()
        spark.sql(f"INSERT INTO {commit_tbl} VALUES (10)")
        assert time.monotonic() - t0 >= 0.75

        # 429 with RFC 2822 HTTP-date Retry-After (~1s ahead) -> parses HTTP-date and retries cleanly!
        http_date = formatdate(time.time() + 1.0, usegmt=True)
        unity_fault_proxy.add_rule(
            FaultRule(
                "bearer_cat",
                "POST",
                _is_commit,
                "respond",
                status=429,
                headers={"Retry-After": http_date},
                body=delta_error_bytes("TooManyRequestsException", 429, "slow down date"),
                remaining=1,
            )
        )
        spark.sql(f"INSERT INTO {commit_tbl} VALUES (20)")
        assert _rows(spark, f"SELECT id FROM {commit_tbl} ORDER BY id") == [(10,), (20,)]
    finally:
        unity_fault_proxy.reset()


def test_bearer_redaction_on_non_sanitized_endpoints_and_malformed_200(
    remote: str,
    unity_rest_url: str,
    unity_storage_root: Path,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
) -> None:
    """Non-sanitized Unity Catalog endpoints (GET /delta/v1/config, GET /tables/..., and
    GET /delta/v1/.../tables/...) scrub echoed Bearer tokens (including JSON-escaped tokens),
    drop raw plain-text 500s and extra JSON fields, and redact malformed HTTP 200 bodies."""
    _require_v1(unity_uses_delta_api)
    unity_fault_proxy.reset()
    redact_cat = f"redactcat_{uuid.uuid4().hex[:6]}"
    create_uc_catalog(unity_rest_url, redact_cat, unity_storage_root / redact_cat)
    try:
        create_uc_schema(unity_rest_url, redact_cat, "db")
        seed_delta_v1_table_with_rows(unity_rest_url, redact_cat, "db", "t1", {"id": [1], "val": ["ok"]})

        # Use an isolated session whose default catalog is `bearer_cat` so the fresh Unity
        # catalog table uses a valid 3-part Spark SQL table reference (`<uc_catalog>.db.t1`).
        fqn = f"{redact_cat}.db.t1"
        escaped_bearer = _BEARER_SECRET.replace("-", r"\u002d")
        canary_plain_500 = "CANARY_UC_PLAIN_500_LEAK"
        canary_extra_500 = "CANARY_UC_EXTRA_SECRET_500"
        canary_table_200 = "CANARY_UC_GET_TABLE_200"
        canary_delta_200 = "CANARY_UC_DELTA_LOAD_200"
        forbidden = [
            _BEARER_SECRET,
            escaped_bearer,
            canary_plain_500,
            canary_extra_500,
            canary_table_200,
            canary_delta_200,
        ]

        def _assert_clean(text: str) -> None:
            for item in forbidden:
                assert item not in text, f"leaked {item!r} in error message: {text}"

        def _is_config(p: str) -> bool:
            return p.startswith("/delta/v1/config") and redact_cat in p

        def _is_legacy_get_table(p: str) -> bool:
            return urlsplit(p).path == f"/tables/{redact_cat}.db.t1"

        def _is_delta_load_table(p: str) -> bool:
            return urlsplit(p).path == f"/delta/v1/catalogs/{redact_cat}/schemas/db/tables/t1"

        structured_500_body = (
            '{"error":{"message":"upstream rejected bearer '
            + escaped_bearer
            + " and Bearer "
            + _BEARER_SECRET
            + '","type":"InternalServerError","code":500},"secret":"'
            + canary_extra_500
            + '"}'
        ).encode("utf-8")
        plain_500_body = f"plain crash echoing Bearer {_BEARER_SECRET} {canary_plain_500}".encode()

        with spark_session_factory(remote) as sessions:
            bearer_spark = sessions.create()
            bearer_spark.sql("USE CATALOG bearer_cat").collect()
            unity_fault_proxy.reset()

            # 1. GET /delta/v1/config (uncached fresh catalog): plain-text 500 & structured DeltaErrorResponse 500.
            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag="bearer_cat",
                    method="GET",
                    path_predicate=_is_config,
                    action="respond",
                    status=500,
                    headers={"Content-Type": "text/plain"},
                    body=plain_500_body,
                    remaining=None,
                )
            )
            with pytest.raises(Exception, match=r"500") as exc_cfg_plain:
                bearer_spark.sql(f"SELECT id, val FROM {fqn}").collect()
            _assert_clean(str(exc_cfg_plain.value))
            unity_fault_proxy.reset()

            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag="bearer_cat",
                    method="GET",
                    path_predicate=_is_config,
                    action="respond",
                    status=500,
                    body=structured_500_body,
                    remaining=None,
                )
            )
            with pytest.raises(Exception, match=r"500") as exc_cfg_json:
                bearer_spark.sql(f"SELECT id, val FROM {fqn}").collect()
            cfg_json_msg = str(exc_cfg_json.value)
            assert "[REDACTED]" in cfg_json_msg, cfg_json_msg
            _assert_clean(cfg_json_msg)
            unity_fault_proxy.reset()

            # Warm the V1 capability cache for `redact_cat` against the real uc-0.8.0 container.
            assert _rows(bearer_spark, f"SELECT id, val FROM {fqn}") == [(1, "ok")]

            # 2. GET /tables/{catalog}.{schema}.{table}: plain-text 500, structured 500, and malformed 200 JSON.
            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag="bearer_cat",
                    method="GET",
                    path_predicate=_is_legacy_get_table,
                    action="respond",
                    status=500,
                    headers={"Content-Type": "text/plain"},
                    body=plain_500_body,
                    remaining=None,
                )
            )
            with pytest.raises(Exception, match=r"500") as exc_tbl_plain:
                bearer_spark.sql(f"SELECT id, val FROM {fqn}").collect()
            _assert_clean(str(exc_tbl_plain.value))
            unity_fault_proxy.reset()

            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag="bearer_cat",
                    method="GET",
                    path_predicate=_is_legacy_get_table,
                    action="respond",
                    status=500,
                    body=structured_500_body,
                    remaining=None,
                )
            )
            with pytest.raises(Exception, match=r"500") as exc_tbl_json:
                bearer_spark.sql(f"SELECT id, val FROM {fqn}").collect()
            tbl_json_msg = str(exc_tbl_json.value)
            assert "[REDACTED]" in tbl_json_msg, tbl_json_msg
            _assert_clean(tbl_json_msg)
            unity_fault_proxy.reset()

            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag="bearer_cat",
                    method="GET",
                    path_predicate=_is_legacy_get_table,
                    action="respond",
                    status=200,
                    body=json.dumps({"name": "t1", "columns": canary_table_200}).encode("utf-8"),
                    remaining=1,
                )
            )
            with pytest.raises(Exception, match=r"(?i)invalid response body") as exc_tbl_200:
                bearer_spark.sql(f"SELECT id, val FROM {fqn}").collect()
            _assert_clean(str(exc_tbl_200.value))

            # 3. GET /delta/v1/.../tables/t1: plain-text 500, structured DeltaErrorResponse 500, and malformed 200 JSON.
            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag="bearer_cat",
                    method="GET",
                    path_predicate=_is_delta_load_table,
                    action="respond",
                    status=500,
                    headers={"Content-Type": "text/plain"},
                    body=plain_500_body,
                    remaining=None,
                )
            )
            with pytest.raises(Exception, match=r"500") as exc_delta_plain:
                bearer_spark.sql(f"SELECT id, val FROM {fqn}").collect()
            _assert_clean(str(exc_delta_plain.value))
            unity_fault_proxy.reset()

            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag="bearer_cat",
                    method="GET",
                    path_predicate=_is_delta_load_table,
                    action="respond",
                    status=500,
                    body=structured_500_body,
                    remaining=None,
                )
            )
            with pytest.raises(Exception, match=r"500") as exc_delta_json:
                bearer_spark.sql(f"SELECT id, val FROM {fqn}").collect()
            delta_json_msg = str(exc_delta_json.value)
            assert "[REDACTED]" in delta_json_msg, delta_json_msg
            _assert_clean(delta_json_msg)
            unity_fault_proxy.reset()

            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag="bearer_cat",
                    method="GET",
                    path_predicate=_is_delta_load_table,
                    action="respond",
                    status=200,
                    body=json.dumps({"metadata": canary_delta_200}).encode("utf-8"),
                    remaining=1,
                )
            )
            with pytest.raises(Exception, match=r"(?i)invalid response body") as exc_delta_200:
                bearer_spark.sql(f"SELECT id, val FROM {fqn}").collect()
            _assert_clean(str(exc_delta_200.value))

            # Confirm bearer Authorization header was sent and the table remains healthy afterward.
            assert _rows(bearer_spark, f"SELECT id, val FROM {fqn}") == [(1, "ok")]
            bearer_reqs = unity_fault_proxy.records("bearer_cat")
            assert bearer_reqs
            assert all(r.authorization == f"Bearer {_BEARER_SECRET}" for r in bearer_reqs), bearer_reqs
    finally:
        unity_fault_proxy.reset()
        delete_uc_catalog(unity_rest_url, redact_cat)


def test_staging_errors_redaction_recovery_required_protocol_and_properties(
    spark: SparkSession,
    unity_rest_url: str,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """Malformed-200 staging secret redaction, IF NOT EXISTS skipping redundant GET /tables + 409 fallback,
    and invalid/future required-protocol and required-properties conflict enforcement."""
    _require_v1(unity_uses_delta_api)
    unity_fault_proxy.reset()
    try:
        # Malformed 200 staging response containing secret canary must not leak the canary.
        canary = "STAGING-CRED-CANARY-SECRET-XYZ"
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="POST",
                path_predicate=lambda p: "/delta/v1/" in p and urlsplit(p).path.endswith("/staging-tables"),
                action="respond",
                status=200,
                body=f'{{"not_valid_staging": "{canary}"}}'.encode(),
                remaining=1,
            )
        )
        with pytest.raises(Exception, match=r"(?i)invalid|staging|response|error") as exc_stg:
            spark.sql(f"CREATE TABLE {database}.bad_stg (id INT) USING delta")
        assert canary not in str(exc_stg.value)

        # CREATE TABLE IF NOT EXISTS skips redundant GET /tables after POST /staging-tables,
        #     and falls back to GET /tables on 409 AlreadyExistsException race!
        unity_fault_proxy.clear_records()
        spark.sql(f"CREATE TABLE IF NOT EXISTS {database}.no_preempt (id INT) USING delta")
        reqs = unity_fault_proxy.records("main")
        post_stage_idx = next(
            i
            for i, r in enumerate(reqs)
            if r.method == "POST" and urlsplit(r.rel_path).path.endswith("/staging-tables")
        )
        post_stage_gets = [
            r
            for r in reqs[post_stage_idx:]
            if r.method == "GET" and f"/tables/{DEFAULT_CATALOG}.{database}.no_preempt" in r.rel_path
        ]
        assert not post_stage_gets, f"unexpected redundant GET /tables after staging: {post_stage_gets}"

        race_tbl = f"{database}.v1_race"
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="POST",
                path_predicate=lambda p: "/delta/v1/" in p and urlsplit(p).path.endswith(f"/schemas/{database}/tables"),
                action="respond",
                status=409,
                body=delta_error_bytes("AlreadyExistsException", 409, "created concurrently"),
                callback=lambda: _create_unity_managed_delta_table(
                    race_tbl, unity_rest_url, [_unity_column("id", "INT", 0)], delta_api=True
                ),
                remaining=1,
            )
        )
        unity_fault_proxy.clear_records()
        spark.sql(f"CREATE TABLE IF NOT EXISTS {race_tbl} (id INT) USING delta")
        race_reqs = unity_fault_proxy.records("main")
        post_create_idx = next(
            i
            for i, r in enumerate(race_reqs)
            if r.method == "POST"
            and "/delta/v1/" in r.rel_path
            and urlsplit(r.rel_path).path.endswith(f"/schemas/{database}/tables")
        )
        assert any(
            r.method == "GET" and f"/tables/{DEFAULT_CATALOG}.{database}.v1_race" in r.rel_path
            for r in race_reqs[post_create_idx + 1 :]
        ), f"expected fallback GET /tables after 409 race, got {race_reqs}"

        # Non-already-exists 409s (LocationAlreadyTaken, CommitVersionConflictException) on
        # /delta/v1 POST /staging-tables and POST /tables must fail with the server's real 409
        # message for both CREATE TABLE and CREATE TABLE IF NOT EXISTS ... AS SELECT.
        def _is_staging(p: str) -> bool:
            return "/delta/v1/" in p and urlsplit(p).path.endswith("/staging-tables")

        def _is_v1_create_table(p: str) -> bool:
            return "/delta/v1/" in p and urlsplit(p).path.endswith(f"/schemas/{database}/tables")

        for ep_tag, ep_pred in [
            ("stg", _is_staging),
            ("tbl", _is_v1_create_table),
        ]:
            for err_tag, err_type, err_msg in [
                ("loc", "LocationAlreadyTaken", "Location is already claimed by another table"),
                ("ver", "CommitVersionConflictException", "Commit version conflict during table registration"),
            ]:
                for stmt_tag, sql_template in [
                    ("create", "CREATE TABLE {tbl} (id INT) USING delta"),
                    ("ine_ctas", "CREATE TABLE IF NOT EXISTS {tbl} USING delta AS SELECT 1 AS id"),
                ]:
                    tbl_409 = f"{database}.v1_409_{ep_tag}_{err_tag}_{stmt_tag}"
                    unity_fault_proxy.add_rule(
                        FaultRule(
                            route_tag="main",
                            method="POST",
                            path_predicate=ep_pred,
                            action="respond",
                            status=409,
                            body=delta_error_bytes(err_type, 409, err_msg),
                            remaining=1,
                        )
                    )
                    with pytest.raises(Exception, match=err_msg) as exc_409:
                        spark.sql(sql_template.format(tbl=tbl_409)).collect()
                    msg_409 = str(exc_409.value)
                    assert err_msg in msg_409, msg_409
                    assert "already exists" not in msg_409.lower(), msg_409
                    assert "not found" not in msg_409.lower(), msg_409

        # Invalid/future required-protocol and required-properties conflict on real staging response.

        def _bad_proto_ver(
            _r: RecordedRequest, status: int, headers: dict[str, str], body: bytes
        ) -> tuple[int, dict[str, str], bytes]:
            data = json.loads(body.decode("utf-8"))
            data["required-protocol"] = {"min-reader-version": 99, "min-writer-version": 99}
            return status, headers, json.dumps(data).encode("utf-8")

        unity_fault_proxy.add_rule(
            FaultRule("main", "POST", _is_staging, "response_transform", response_transform=_bad_proto_ver, remaining=1)
        )
        with pytest.raises(Exception, match=r"(?i)protocol|version|unsupported|invalid"):
            spark.sql(f"CREATE TABLE {database}.bad_proto (id INT) USING delta")

        def _bad_proto_feat(
            _r: RecordedRequest, status: int, headers: dict[str, str], body: bytes
        ) -> tuple[int, dict[str, str], bytes]:
            data = json.loads(body.decode("utf-8"))
            data["required-protocol"] = {
                "min-reader-version": 3,
                "min-writer-version": 7,
                "reader-features": ["unsupportedFutureReaderFeature"],
                "writer-features": ["unsupportedFutureWriterFeature"],
            }
            return status, headers, json.dumps(data).encode("utf-8")

        unity_fault_proxy.add_rule(
            FaultRule(
                "main", "POST", _is_staging, "response_transform", response_transform=_bad_proto_feat, remaining=1
            )
        )
        with pytest.raises(Exception, match=r"(?i)unsupportedFuture|feature|unsupported"):
            spark.sql(f"CREATE TABLE {database}.bad_feat (id INT) USING delta")

        def _require_append_only(
            _r: RecordedRequest, status: int, headers: dict[str, str], body: bytes
        ) -> tuple[int, dict[str, str], bytes]:
            data = json.loads(body.decode("utf-8"))
            req_props = dict(data.get("required-properties") or {})
            req_props["delta.appendOnly"] = "true"
            data["required-properties"] = req_props
            return status, headers, json.dumps(data).encode("utf-8")

        unity_fault_proxy.add_rule(
            FaultRule(
                "main", "POST", _is_staging, "response_transform", response_transform=_require_append_only, remaining=1
            )
        )
        with pytest.raises(Exception, match=r"(?i)required|appendOnly|conflict"):
            spark.sql(
                f"CREATE TABLE {database}.bad_req_prop (id INT) USING delta TBLPROPERTIES ('delta.appendOnly' = 'false')"
            )
    finally:
        unity_fault_proxy.reset()


def test_unity_oauth_workspace_token_cache_refresh_and_no_redirect(
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    unity_catalog_initialized: None,
) -> None:
    """Workspace OAuth (DATABRICKS_HOST + client_credentials) posts to /oidc/v1/token at workspace origin
    with default User-Agent, caches tokens within the ratio-clamped refresh window (`ttl - min(300s, ttl/4)`),
    refreshes past the threshold, switches to Azure AD OAuth (`/{authority_id}/oauth2/v2.0/token`, 0 hits to
    `/oidc/v1/token`) when DATABRICKS_AUTHORITY_ID is set, and refuses 307 redirects without following them."""
    del unity_catalog_initialized
    _require_v1(unity_uses_delta_api)
    oauth_schema = f"oauth_db_{uuid.uuid4().hex[:6]}"
    create_uc_schema(unity_rest_url, DEFAULT_CATALOG, oauth_schema)
    proxy = UnityFaultProxy(unity_rest_url)
    proxy_aad = UnityFaultProxy(unity_rest_url)
    proxy_redir = UnityFaultProxy(unity_rest_url)
    try:
        # With ratio-clamped margin `ttl - min(300s, ttl / 4)`, expires_in=3 refreshes after 2.25s.
        proxy.enqueue_oauth_tokens([("oauth-tok-1", 3), ("oauth-tok-2", 3600)])
        catalog_list = f'[{{name="sail", type="unity", default_catalog="{DEFAULT_CATALOG}"}}]'
        with (
            isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                    "SAIL_CATALOG__LIST": catalog_list,
                    "DATABRICKS_HOST": proxy.origin_url,
                    "DATABRICKS_CLIENT_ID": "cid-123",
                    "DATABRICKS_CLIENT_SECRET": "csec-secret-456",
                    "UNITY_ALLOW_HTTP_URL": "true",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            expected = [f"{DEFAULT_CATALOG}.{oauth_schema}"]
            assert [
                r.name for r in spark.sql(f"SHOW SCHEMAS LIKE '{DEFAULT_CATALOG}.{oauth_schema}'").collect()
            ] == expected
            assert [
                r.name for r in spark.sql(f"SHOW SCHEMAS LIKE '{DEFAULT_CATALOG}.{oauth_schema}'").collect()
            ] == expected
            assert len(proxy.oauth_requests()) == 1
            first_oauth = proxy.oauth_requests()[0]
            assert first_oauth["form"]["client_id"] == "cid-123"
            assert first_oauth["form"]["grant_type"] == "client_credentials"
            assert "Sail/" in first_oauth["headers"].get("user-agent", "")
            assert "Delta Spark" in first_oauth["headers"].get("user-agent", "")
            schema_reqs = [r for r in proxy.records("") if "/schemas" in r.rel_path]
            assert schema_reqs
            assert all(r.authorization == "Bearer oauth-tok-1" for r in schema_reqs)

            # Wait past the ratio-clamped refresh threshold (2.25s for expires_in=3s) -> refreshes to oauth-tok-2!
            time.sleep(2.6)
            proxy.clear_records()
            assert [
                r.name for r in spark.sql(f"SHOW SCHEMAS LIKE '{DEFAULT_CATALOG}.{oauth_schema}'").collect()
            ] == expected
            assert len(proxy.oauth_requests()) == 2
            schema_reqs2 = [r for r in proxy.records("") if "/schemas" in r.rel_path]
            assert schema_reqs2
            assert all(r.authorization == "Bearer oauth-tok-2" for r in schema_reqs2)

        # With DATABRICKS_AUTHORITY_ID + DATABRICKS_AUTHORITY_HOST, Azure AD OAuth is used instead
        # of workspace OAuth: POST /tenant-test/oauth2/v2.0/token is hit and /oidc/v1/token gets 0 hits.
        proxy_aad.add_rule(
            FaultRule(
                route_tag="",
                method="POST",
                path_predicate=lambda p: urlsplit(p).path == "/tenant-test/oauth2/v2.0/token",
                action="respond",
                status=200,
                body=json.dumps({"access_token": "aad-tok-1", "token_type": "Bearer", "expires_in": 3600}).encode(
                    "utf-8"
                ),
                remaining=None,
            )
        )
        with (
            isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                    "SAIL_CATALOG__LIST": catalog_list,
                    "DATABRICKS_HOST": proxy_aad.origin_url,
                    "DATABRICKS_CLIENT_ID": "cid-aad",
                    "DATABRICKS_CLIENT_SECRET": "csec-aad",
                    "DATABRICKS_AUTHORITY_ID": "tenant-test",
                    "DATABRICKS_AUTHORITY_HOST": proxy_aad.origin_url,
                    "UNITY_ALLOW_HTTP_URL": "true",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            assert [r.name for r in spark.sql(f"SHOW SCHEMAS LIKE '{DEFAULT_CATALOG}.{oauth_schema}'").collect()] == [
                f"{DEFAULT_CATALOG}.{oauth_schema}"
            ]
            aad_hits = [
                r
                for r in proxy_aad.records("")
                if r.method == "POST" and urlsplit(r.rel_path).path == "/tenant-test/oauth2/v2.0/token"
            ]
            oidc_hits = [r for r in proxy_aad.records("") if urlsplit(r.rel_path).path == "/oidc/v1/token"]
            assert len(aad_hits) == 1, aad_hits
            assert oidc_hits == [], f"expected 0 hits to /oidc/v1/token when authority_id is set, got {oidc_hits}"
            aad_schema_reqs = [r for r in proxy_aad.records("") if "/schemas" in r.rel_path]
            assert aad_schema_reqs
            assert all(r.authorization == "Bearer aad-tok-1" for r in aad_schema_reqs)

        # Verify OAuth client does NOT follow 307 redirect on /oidc/v1/token!
        proxy_redir.add_rule(
            FaultRule(
                route_tag="",
                method="POST",
                path_predicate=lambda p: urlsplit(p).path == "/oidc/v1/token",
                action="respond",
                status=307,
                headers={"Location": f"{proxy_redir.origin_url}/redirected-token-sink"},
                body=b"{}",
                remaining=None,
            )
        )
        with (
            isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                    "SAIL_CATALOG__LIST": (
                        f'[{{name="sail", type="unity", uri="{proxy_redir.url_for()}", '
                        f'default_catalog="{DEFAULT_CATALOG}"}}]'
                    ),
                    "DATABRICKS_CLIENT_ID": "cid-redir",
                    "DATABRICKS_CLIENT_SECRET": "csec-redir",
                    "UNITY_ALLOW_HTTP_URL": "true",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            with pytest.raises(Exception, match=r"(?i)credential|token|invalid"):
                spark.sql("SHOW SCHEMAS").collect()
        assert not [r for r in proxy_redir.records() if urlsplit(r.rel_path).path == "/redirected-token-sink"]
    finally:
        proxy.close()
        proxy_aad.close()
        proxy_redir.close()
        requests.delete(
            f"{unity_rest_url}/schemas/{quote(f'{DEFAULT_CATALOG}.{oauth_schema}', safe='')}?force=true",
            timeout=10,
        )


def test_unity_oauth_credential_errors_preserve_invalid_argument_kind(
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    unity_catalog_initialized: None,
) -> None:
    """HTTP 400 `{"error":"invalid_client"}` on /oidc/v1/token preserves CatalogError::InvalidArgument
    across DESCRIBE DATABASE (get_database), SHOW TABLES (list_tables), SELECT (get_table and
    get_delta_ratified_commits), and INSERT (commit_delta_table) without downgrading to external error."""
    del unity_catalog_initialized
    _require_v1(unity_uses_delta_api)
    err_schema = f"oauth_err_{uuid.uuid4().hex[:6]}"
    create_uc_schema(unity_rest_url, DEFAULT_CATALOG, err_schema)
    seed_delta_v1_table_with_rows(unity_rest_url, DEFAULT_CATALOG, err_schema, "events", {"id": [1], "val": ["a"]})

    def _assert_invalid_argument_preserved(exc: BaseException, *, require_illegal_arg_cls: bool = False) -> None:
        if require_illegal_arg_cls:
            assert isinstance(exc, IllegalArgumentException), (
                f"expected IllegalArgumentException, got {type(exc)}: {exc}"
            )
        else:
            msg = str(exc).lower()
            assert isinstance(exc, IllegalArgumentException) or "invalid argument" in msg, (
                f"expected InvalidArgument error kind preserved, got {type(exc)}: {exc}"
            )
            assert "external error" not in msg, f"credential error was downgraded to external error: {exc}"

    proxy = UnityFaultProxy(unity_rest_url)
    try:
        catalog_list = f'[{{name="sail", type="unity", uri="{proxy.url_for()}", default_catalog="{DEFAULT_CATALOG}"}}]'
        base_envs = {
            "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
            "SAIL_CATALOG__LIST": catalog_list,
            "DATABRICKS_HOST": proxy.origin_url,
            "DATABRICKS_CLIENT_ID": "cid-bad",
            "DATABRICKS_CLIENT_SECRET": "csec-bad",
            "UNITY_ALLOW_HTTP_URL": "true",
        }

        # 1. Cold requests where /oidc/v1/token returns 400 invalid_client:
        #    DESCRIBE DATABASE (get_database), SHOW TABLES (list_tables), and SELECT (get_table).
        proxy.add_rule(
            FaultRule(
                route_tag="",
                method="POST",
                path_predicate=lambda p: urlsplit(p).path == "/oidc/v1/token",
                action="respond",
                status=400,
                body=b'{"error":"invalid_client"}',
                remaining=None,
            )
        )
        with (
            isolated_spark_connect_server(mode="local", envs=base_envs) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            with pytest.raises(Exception, match=r"(?i)invalid") as desc_exc:
                spark.sql(f"DESCRIBE DATABASE {err_schema}").collect()
            _assert_invalid_argument_preserved(desc_exc.value)

            with pytest.raises(Exception, match=r"(?i)invalid") as list_exc:
                spark.sql(f"SHOW TABLES IN {err_schema}").collect()
            _assert_invalid_argument_preserved(list_exc.value)

            with pytest.raises(IllegalArgumentException, match=r"(?i)invalid") as get_tbl_exc:
                spark.sql(f"SELECT * FROM {err_schema}.events").collect()
            _assert_invalid_argument_preserved(get_tbl_exc.value, require_illegal_arg_cls=True)

        # 2. After a 401 the single token refresh fails with 400 invalid_client.
        token_phase = [0]

        def _token_once_then_400(_record: RecordedRequest) -> tuple[int, dict[str, str], bytes]:
            token_phase[0] += 1
            if token_phase[0] == 1:
                return (
                    200,
                    {},
                    json.dumps({"access_token": "tok-valid-1", "token_type": "Bearer", "expires_in": 3600}).encode(
                        "utf-8"
                    ),
                )
            return 400, {}, b'{"error":"invalid_client"}'

        def table_path(path: str) -> bool:
            return "/delta/v1/" in path and urlsplit(path).path.endswith("/tables/events")

        for phase in ["load", "prefetch", "commit", "backfill"]:
            method = "GET" if phase in {"load", "prefetch"} else "POST"
            proxy.reset()
            token_phase[0] = 0
            proxy.add_rule(
                FaultRule(
                    "",
                    "POST",
                    lambda p: urlsplit(p).path == "/oidc/v1/token",
                    "respond",
                    response_factory=_token_once_then_400,
                    remaining=None,
                )
            )
            with (
                isolated_spark_connect_server(mode="local", envs=base_envs) as server,
                spark_session_factory(server.remote) as sessions,
            ):
                spark = sessions.create()
                read = f"SELECT * FROM {err_schema}.events"
                if phase == "prefetch":
                    # Cache the V1 API to exercise the parallel lookup.
                    spark.sql(read).collect()
                if phase == "backfill":
                    proxy.add_rule(
                        FaultRule(
                            "",
                            "POST",
                            table_path,
                            "respond",
                            status=429,
                            body=delta_error_bytes("ResourceExhaustedException", 429, "please backfill"),
                        )
                    )
                proxy.add_rule(
                    FaultRule(
                        "",
                        method,
                        table_path,
                        "respond",
                        status=401,
                        body=delta_error_bytes("UnauthorizedException", 401, "expired bearer token"),
                    )
                )
                start = len(proxy.records(""))
                with pytest.raises(Exception, match=r"(?i)invalid") as exc:
                    spark.sql(read if method == "GET" else f"INSERT INTO {err_schema}.events VALUES (2, 'b')").collect()
                _assert_invalid_argument_preserved(exc.value)
                assert token_phase[0] == 2, f"{phase}: expected initial token and one refresh, got {token_phase[0]}"
                expected = [429, 401] if phase == "backfill" else [401]
                seen = proxy.records("")[start:]
                assert [r.status for r in seen if r.method == method and table_path(r.rel_path)] == expected, phase
    finally:
        proxy.close()
        requests.delete(
            f"{unity_rest_url}/schemas/{quote(f'{DEFAULT_CATALOG}.{err_schema}', safe='')}?force=true",
            timeout=10,
        )


def test_unity_oauth_error_scrubs_json_escaped_secrets_and_omits_raw_non_json_bodies(
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    unity_catalog_initialized: None,
    tmp_path: Path,
) -> None:
    """OAuth non-2xx JSON responses decode JSON escapes (including \\uXXXX, ensure_ascii, and
    surrogate pairs) before scrubbing secrets across literal, single/double percent-encoded
    (upper & lower hex), partial safe-set, and form-urlencoded forms across Workspace OAuth,
    Azure IMDS (including short URL userinfo), and Workload Identity, while omitting raw
    non-JSON bodies from Spark Connect errors."""
    del unity_catalog_initialized
    _require_v1(unity_uses_delta_api)
    proxy = UnityFaultProxy(unity_rest_url)
    try:
        catalog_list = f'[{{name="sail", type="unity", uri="{proxy.url_for()}", default_catalog="{DEFAULT_CATALOG}"}}]'

        # 1. Workspace OAuth: raw, single %XX, partial urllib.parse.quote (/ unescaped),
        #    uppercase & lowercase double-percent (%252B/%252b), JSON \uXXXX escapes,
        #    nested error.type/error.message, and non-JSON 502 HTML body omission.
        json_error_body = (
            b'{"error":"invalid_client","error_description":'
            b'"raw=OAuth+Cl1ent/Secr3t=XYZ789 '
            b"pct=OAuth%2BCl1ent%2FSecr3t%3DXYZ789 "
            b"partial=OAuth%2BCl1ent/Secr3t%3DXYZ789 "
            b"dbl_up=OAuth%252BCl1ent%252FSecr3t%253DXYZ789 "
            b"dbl_lo=OAuth%252bCl1ent%252fSecr3t%253dXYZ789 "
            b"uni=\\u004fAuth\\u002bCl1ent\\/Secr3t\\u003dXYZ789 "
            b'plain_uni=\\u004fAuth+Cl1ent/Secr3t=XYZ789",'
            b'"extra_secret":"\\u004fAuth+Cl1ent/Secr3t=XYZ789"}'
        )
        proxy.add_rule(
            FaultRule(
                route_tag="",
                method="POST",
                path_predicate=lambda p: urlsplit(p).path == "/oidc/v1/token",
                action="respond",
                status=401,
                body=json_error_body,
                remaining=None,
            )
        )
        with (
            isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                    "SAIL_CATALOG__LIST": catalog_list,
                    "DATABRICKS_HOST": proxy.origin_url,
                    "DATABRICKS_CLIENT_ID": "cid_1",
                    "DATABRICKS_CLIENT_SECRET": "OAuth+Cl1ent/Secr3t=XYZ789",
                    "UNITY_ALLOW_HTTP_URL": "true",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            with pytest.raises(Exception, match="invalid_client") as exc_json:
                spark.sql("SHOW SCHEMAS").collect()
            msg_json = str(exc_json.value)
            assert "401 Unauthorized" in msg_json, msg_json
            assert "[REDACTED]" in msg_json, msg_json
            for forbidden in (
                "OAuth+Cl1ent/Secr3t=XYZ789",
                "Cl1ent",
                "Secr3t",
                "XYZ789",
                "\\u004f",
                "extra_secret",
            ):
                assert forbidden not in msg_json, f"leaked {forbidden!r} in: {msg_json}"

            # Nested `{"error": {"type": ..., "message": ...}}` format.
            proxy.reset()
            proxy.add_rule(
                FaultRule(
                    route_tag="",
                    method="POST",
                    path_predicate=lambda p: urlsplit(p).path == "/oidc/v1/token",
                    action="respond",
                    status=401,
                    body=(
                        b'{"error":{"type":"UnauthorizedException",'
                        b'"message":"nested \\u004fAuth+Cl1ent/Secr3t=XYZ789"}}'
                    ),
                    remaining=None,
                )
            )
            with pytest.raises(Exception, match="UnauthorizedException") as exc_nested:
                spark.sql("SHOW SCHEMAS").collect()
            msg_nested = str(exc_nested.value)
            assert "401 Unauthorized" in msg_nested, msg_nested
            assert "[REDACTED]" in msg_nested, msg_nested
            for forbidden in ("Cl1ent", "Secr3t", "XYZ789", "\\u004f"):
                assert forbidden not in msg_nested, f"leaked {forbidden!r} in: {msg_nested}"

            # Non-JSON HTML error body on the same OAuth endpoint must omit raw body text.
            proxy.reset()
            proxy.add_rule(
                FaultRule(
                    route_tag="",
                    method="POST",
                    path_predicate=lambda p: urlsplit(p).path == "/oidc/v1/token",
                    action="respond",
                    status=502,
                    body=(
                        b"<html><body>gateway failed OAuth+Cl1ent/Secr3t=XYZ789 "
                        b"\\u004fAuth+Cl1ent/Secr3t=XYZ789</body></html>"
                    ),
                    remaining=None,
                )
            )
            with pytest.raises(Exception, match="502 Bad Gateway") as exc_html:
                spark.sql("SHOW SCHEMAS").collect()
            msg_html = str(exc_html.value)
            for forbidden in ("<html>", "gateway failed", "Cl1ent", "Secr3t", "XYZ789", "\\u004f"):
                assert forbidden not in msg_html, f"leaked {forbidden!r} in: {msg_html}"

        # 2. Non-ASCII ensure_ascii (\u00e9), HTML single-quote (\u0027), and astral surrogate
        #    pair (\uD83D\uDD11) plus double-percent UTF-8 lowercase (%25c3%25a9).
        proxy.reset()
        proxy.add_rule(
            FaultRule(
                route_tag="",
                method="POST",
                path_predicate=lambda p: urlsplit(p).path == "/oidc/v1/token",
                action="respond",
                status=401,
                body=(
                    b'{"error":"invalid_client","error_description":'
                    b'"uni=caf\\u00e9\\u0027Secr3t\\uD83D\\uDD11\\u002b99 '
                    b'dbl=caf%25c3%25a9%2527Secr3t%25f0%259f%2594%2591%252b99"}'
                ),
                remaining=None,
            )
        )
        with (
            isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                    "SAIL_CATALOG__LIST": catalog_list,
                    "DATABRICKS_HOST": proxy.origin_url,
                    "DATABRICKS_CLIENT_ID": "cid_unicode",
                    "DATABRICKS_CLIENT_SECRET": "café'Secr3t🔑+99",
                    "UNITY_ALLOW_HTTP_URL": "true",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            with pytest.raises(Exception, match="invalid_client") as exc_uni:
                spark.sql("SHOW SCHEMAS").collect()
            msg_uni = str(exc_uni.value)
            assert "401 Unauthorized" in msg_uni, msg_uni
            assert "[REDACTED]" in msg_uni, msg_uni
            for forbidden in ("café", "caf\\u00e9", "Secr3t", "🔑", "+99", "\\u0027", "\\uD83D"):
                assert forbidden not in msg_uni, f"leaked {forbidden!r} in: {msg_uni}"

        # 3. Space-containing secret form-encoded (`my+secret%2B1`) and double-encoded
        #    (`my%2Bsecret%252B1`).
        proxy.reset()
        proxy.add_rule(
            FaultRule(
                route_tag="",
                method="POST",
                path_predicate=lambda p: urlsplit(p).path == "/oidc/v1/token",
                action="respond",
                status=401,
                body=(
                    b'{"error":"invalid_client","error_description":'
                    b'"form=my+secret%2B1 dbl=my%2Bsecret%252B1 lo=my%2bsecret%252b1"}'
                ),
                remaining=None,
            )
        )
        with (
            isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                    "SAIL_CATALOG__LIST": catalog_list,
                    "DATABRICKS_HOST": proxy.origin_url,
                    "DATABRICKS_CLIENT_ID": "cid_space",
                    "DATABRICKS_CLIENT_SECRET": "my secret+1",
                    "UNITY_ALLOW_HTTP_URL": "true",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            with pytest.raises(Exception, match="invalid_client") as exc_space:
                spark.sql("SHOW SCHEMAS").collect()
            msg_space = str(exc_space.value)
            assert "401 Unauthorized" in msg_space, msg_space
            assert "[REDACTED]" in msg_space, msg_space
            for forbidden in ("my secret", "my+secret", "my%2Bsecret", "my%2bsecret", "secret"):
                assert forbidden not in msg_space, f"leaked {forbidden!r} in: {msg_space}"

        # 4. Azure IMDS: \uXXXX-escaped x-identity-header + short URL userinfo (`a:b@`)
        #    + Azure ARM nested `error.code` + 502 HTML omission.
        msi_endpoint = f"http://a:b@127.0.0.1:{proxy.port}/metadata/identity/oauth2/token"
        proxy.reset()
        proxy.add_rule(
            FaultRule(
                route_tag="",
                method="GET",
                path_predicate=lambda p: urlsplit(p).path == "/metadata/identity/oauth2/token",
                action="respond",
                status=401,
                body=(
                    b'{"error":{"code":"AuthorizationFailed","message":'
                    b'"hdr=\\u004dsi\\u002bHead\\/Secr3t\\u003dABC123 '
                    b"dbl=Msi%252bHead%252fSecr3t%253dABC123 "
                    b"url=http://a:b@127.0.0.1:" + str(proxy.port).encode("ascii") + b'/metadata/trunc"}}'
                ),
                remaining=None,
            )
        )
        with (
            isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                    "SAIL_CATALOG__LIST": catalog_list,
                    "UNITY_MSI_ENDPOINT": msi_endpoint,
                    "UNITY_CLIENT_ID": "cid_msi",
                    "IDENTITY_HEADER": "Msi+Head/Secr3t=ABC123",
                    "UNITY_ALLOW_HTTP_URL": "true",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            with pytest.raises(Exception, match="AuthorizationFailed") as exc_msi:
                spark.sql("SHOW SCHEMAS").collect()
            msg_msi = str(exc_msi.value)
            assert "401 Unauthorized" in msg_msi, msg_msi
            assert "[REDACTED]" in msg_msi, msg_msi
            for forbidden in ("Msi", "Head", "Secr3t", "ABC123", "\\u004d", "a:b@", "//a:b"):
                assert forbidden not in msg_msi, f"leaked {forbidden!r} in: {msg_msi}"

            proxy.reset()
            proxy.add_rule(
                FaultRule(
                    route_tag="",
                    method="GET",
                    path_predicate=lambda p: urlsplit(p).path == "/metadata/identity/oauth2/token",
                    action="respond",
                    status=502,
                    body=b"<html><body>imds error Msi+Head/Secr3t=ABC123 http://a:b@127.0.0.1</body></html>",
                    remaining=None,
                )
            )
            with pytest.raises(Exception, match="502 Bad Gateway") as exc_msi_html:
                spark.sql("SHOW SCHEMAS").collect()
            msg_msi_html = str(exc_msi_html.value)
            for forbidden in ("<html>", "imds error", "Msi", "Secr3t", "ABC123", "a:b@"):
                assert forbidden not in msg_msi_html, f"leaked {forbidden!r} in: {msg_msi_html}"

        # 5. Workload Identity: federated token file with trailing newline echoed with
        #    \uXXXX and lowercase double-percent escapes.
        token_file = tmp_path / "federated_token"
        token_file.write_text("Jwt+Ass3rt/Tok=XYZ999\n", encoding="utf-8")
        proxy.reset()
        proxy.add_rule(
            FaultRule(
                route_tag="",
                method="POST",
                path_predicate=lambda p: urlsplit(p).path == "/tenant-wi/oauth2/v2.0/token",
                action="respond",
                status=400,
                body=(
                    b'{"error":"invalid_client","error_description":'
                    b'"uni=\\u004awt\\u002bAss3rt\\/Tok\\u003dXYZ999 '
                    b'dbl=Jwt%252bAss3rt%252fTok%253dXYZ999"}'
                ),
                remaining=None,
            )
        )
        with (
            isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                    "SAIL_CATALOG__LIST": catalog_list,
                    "UNITY_CLIENT_ID": "cid_wi",
                    "UNITY_FEDERATED_TOKEN_FILE": str(token_file),
                    "UNITY_AUTHORITY_ID": "tenant-wi",
                    "UNITY_AUTHORITY_HOST": proxy.origin_url,
                    "UNITY_ALLOW_HTTP_URL": "true",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            with pytest.raises(Exception, match="invalid_client") as exc_wi:
                spark.sql("SHOW SCHEMAS").collect()
            msg_wi = str(exc_wi.value)
            assert "400 Bad Request" in msg_wi, msg_wi
            assert "[REDACTED]" in msg_wi, msg_wi
            for forbidden in ("Jwt", "Ass3rt", "XYZ999", "\\u004a"):
                assert forbidden not in msg_wi, f"leaked {forbidden!r} in: {msg_wi}"
    finally:
        proxy.close()


def test_unity_user_agent_env_precedence_and_refused_hint(
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    unity_catalog_initialized: None,
) -> None:
    """Explicit catalog user_agent option takes precedence over UNITY_USER_AGENT and empty
    DATABRICKS_USER_AGENT='', while a catalog without an explicit option inherits UNITY_USER_AGENT.
    Databricks 400 User-Agent refusal on /credentials includes `user_agent` hint without dead
    `#user-agent` URL, while unrelated 400 on /credentials omits `user_agent`."""
    del unity_catalog_initialized
    _require_v1(unity_uses_delta_api)
    uadb = f"uadb_{uuid.uuid4().hex[:6]}"
    create_uc_schema(unity_rest_url, DEFAULT_CATALOG, uadb)
    _create_unity_managed_delta_table(f"{uadb}.t1", unity_rest_url, [_unity_column("id", "INT", 0)], delta_api=True)
    _create_unity_managed_delta_table(f"{uadb}.t2", unity_rest_url, [_unity_column("id", "INT", 0)], delta_api=True)

    proxy = UnityFaultProxy(unity_rest_url)
    try:
        # Rewrite storage_location of t1/t2 to s3:// so Sail requests /credentials, and return 403 XML
        # on ambient S3 fallback requests to proxy.origin_url so the refused /credentials reason surfaces.
        def _rewrite_s3_loc(
            record: RecordedRequest, status: int, headers: dict[str, str], body: bytes
        ) -> tuple[int, dict[str, str], bytes]:
            if status == 200 and body:
                data = json.loads(body.decode("utf-8"))
                tname = "t1" if urlsplit(record.rel_path).path.endswith("t1") else "t2"
                s3_loc = f"s3://uc-ua/w/{uadb}/{tname}"
                if "storage_location" in data:
                    data["storage_location"] = s3_loc
                if isinstance(data.get("metadata"), dict) and "location" in data["metadata"]:
                    data["metadata"]["location"] = s3_loc
                return status, headers, json.dumps(data).encode("utf-8")
            return status, headers, body

        proxy.add_rule(
            FaultRule(
                route_tag="ua",
                method="GET",
                path_predicate=lambda p: urlsplit(p).path
                in (
                    f"/tables/{DEFAULT_CATALOG}.{uadb}.t1",
                    f"/tables/{DEFAULT_CATALOG}.{uadb}.t2",
                    f"/delta/v1/catalogs/{DEFAULT_CATALOG}/schemas/{uadb}/tables/t1",
                    f"/delta/v1/catalogs/{DEFAULT_CATALOG}/schemas/{uadb}/tables/t2",
                ),
                action="response_transform",
                response_transform=_rewrite_s3_loc,
                remaining=None,
            )
        )
        proxy.add_rule(
            FaultRule(
                route_tag="",
                method="*",
                path_predicate=lambda _p: True,
                action="respond",
                status=403,
                headers={"Content-Type": "application/xml"},
                body=b"<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>",
                remaining=None,
            )
        )

        catalog_list = (
            f'[{{name="sail", type="unity", uri="{proxy.url_for("ua")}", '
            f'default_catalog="{DEFAULT_CATALOG}", vended_credentials=true, user_agent="ConfigAgent/1.0"}}, '
            f'{{name="env_cat", type="unity", uri="{proxy.url_for("ua_env")}", '
            f'default_catalog="{DEFAULT_CATALOG}"}}]'
        )
        with (
            isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                    "SAIL_CATALOG__LIST": catalog_list,
                    "UNITY_ALLOW_HTTP_URL": "true",
                    "UNITY_USER_AGENT": "EnvOverrideAgent/2.0",
                    "AWS_ENDPOINT_URL": proxy.origin_url,
                    "AWS_ALLOW_HTTP": "true",
                    "AWS_REGION": "us-east-1",
                    "AWS_ACCESS_KEY_ID": "unused",
                    "AWS_SECRET_ACCESS_KEY": "unused",
                    "AWS_EC2_METADATA_DISABLED": "true",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            # Explicit catalog option wins over UNITY_USER_AGENT.
            assert [r.name for r in spark.sql(f"SHOW SCHEMAS LIKE '{DEFAULT_CATALOG}.{uadb}'").collect()] == [
                f"{DEFAULT_CATALOG}.{uadb}"
            ]
            ua_reqs = proxy.records("ua")
            assert ua_reqs
            assert all(r.user_agent == "ConfigAgent/1.0" for r in ua_reqs), [r.user_agent for r in ua_reqs]

            # Catalog without explicit user_agent inherits UNITY_USER_AGENT.
            assert [
                r.name for r in spark.sql(f"SHOW SCHEMAS IN env_cat LIKE '{DEFAULT_CATALOG}.{uadb}'").collect()
            ] == [f"{DEFAULT_CATALOG}.{uadb}"]
            env_reqs = proxy.records("ua_env")
            assert env_reqs
            assert all(r.user_agent == "EnvOverrideAgent/2.0" for r in env_reqs), [r.user_agent for r in env_reqs]

            # 400 User-Agent refusal on /credentials includes `user_agent` hint and NO dead `#user-agent` URL.
            proxy.add_rule(
                FaultRule(
                    route_tag="ua",
                    method="GET",
                    path_predicate=lambda p: f"/schemas/{uadb}/tables/t1/credentials" in p,
                    action="respond",
                    status=400,
                    body=delta_error_bytes(
                        "BadRequestException",
                        400,
                        "The UC Delta API requires clients to identify the calling application "
                        "in the User-Agent header. The provided User-Agent 'ConfigAgent/1.0' is insufficient.",
                    ),
                    remaining=1,
                )
            )
            with pytest.raises(Exception, match=r"user_agent") as exc_ua:
                spark.sql(f"SELECT * FROM {uadb}.t1").collect()
            msg_ua = str(exc_ua.value)
            assert "user_agent" in msg_ua
            assert "#user-agent" not in msg_ua

            # Unrelated 400 on /credentials surfaces server message WITHOUT mentioning `user_agent`.
            proxy.add_rule(
                FaultRule(
                    route_tag="ua",
                    method="GET",
                    path_predicate=lambda p: f"/schemas/{uadb}/tables/t2/credentials" in p,
                    action="respond",
                    status=400,
                    body=delta_error_bytes("BadRequestException", 400, "Storage credential disabled"),
                    remaining=1,
                )
            )
            with pytest.raises(Exception, match=r"Storage credential disabled") as exc_other:
                spark.sql(f"SELECT * FROM {uadb}.t2").collect()
            msg_other = str(exc_other.value)
            assert "Storage credential disabled" in msg_other
            assert "user_agent" not in msg_other

        # Explicit catalog user_agent also wins over empty DATABRICKS_USER_AGENT="".
        empty_env_catalog = (
            f'[{{name="sail", type="unity", uri="{proxy.url_for("ua_empty_env")}", '
            f'default_catalog="{DEFAULT_CATALOG}", user_agent="ConfigAgent/1.0"}}]'
        )
        with (
            isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                    "SAIL_CATALOG__LIST": empty_env_catalog,
                    "UNITY_ALLOW_HTTP_URL": "true",
                    "DATABRICKS_USER_AGENT": "",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            assert [r.name for r in spark.sql(f"SHOW SCHEMAS LIKE '{DEFAULT_CATALOG}.{uadb}'").collect()] == [
                f"{DEFAULT_CATALOG}.{uadb}"
            ]
            empty_env_reqs = proxy.records("ua_empty_env")
            assert empty_env_reqs
            assert all(r.user_agent == "ConfigAgent/1.0" for r in empty_env_reqs), [
                r.user_agent for r in empty_env_reqs
            ]
    finally:
        proxy.close()
        requests.delete(
            f"{unity_rest_url}/schemas/{quote(f'{DEFAULT_CATALOG}.{uadb}', safe='')}?force=true",
            timeout=10,
        )


def test_rejects_upgrading_non_catalog_managed_table_to_catalog_managed(
    spark: SparkSession,
    unity_rest_url: str,
    database: str,
    tmp_path: Path,
) -> None:
    """Upgrading an existing non-catalog-managed Delta table (UC managed or external) to
    `catalogManaged` via ALTER TABLE or CREATE OR REPLACE / REPLACE TABLE must be rejected
    without corrupting the table."""
    tbl_name = f"ncm_upg_{uuid.uuid4().hex[:6]}"
    fqn = f"{database}.{tbl_name}"

    # Seed a genuine non-catalog-managed Unity Catalog managed Delta table on uc-0.8.0 or uc-0.4.0.
    stg_resp = requests.post(
        f"{unity_rest_url}/staging-tables",
        json={"name": tbl_name, "catalog_name": DEFAULT_CATALOG, "schema_name": database},
        timeout=10,
    )
    stg_resp.raise_for_status()
    stg = stg_resp.json()
    stg_loc = stg["staging_location"]
    write_local_delta_v0(
        _location_to_path(stg_loc),
        fields=[{"name": "id", "type": "integer", "nullable": True, "metadata": {}}],
        catalog_managed=False,
    )
    _create_table_with_table_api(
        unity_rest_url,
        fqn,
        stg_loc,
        [table_api_column("id", "INT", 0)],
        properties={"io.unitycatalog.tableId": stg["id"]},
    ).raise_for_status()

    ext_name = f"ext_upg_{uuid.uuid4().hex[:6]}"
    ext_fqn = f"{database}.{ext_name}"
    ext_dir = tmp_path / ext_name

    try:
        spark.sql(f"INSERT INTO {fqn} VALUES (1)").collect()
        assert _rows(spark, f"SELECT id FROM {fqn}") == [(1,)]

        for sql in (
            f"ALTER TABLE {fqn} SET TBLPROPERTIES ('delta.feature.catalogManaged' = 'supported')",
            f"ALTER TABLE {fqn} SET TBLPROPERTIES ('delta.feature.catalogOwned' = 'supported')",
            f"CREATE OR REPLACE TABLE {fqn} USING DELTA "
            "TBLPROPERTIES ('delta.feature.catalogManaged' = 'supported') AS SELECT 2 AS id",
            f"CREATE OR REPLACE TABLE {fqn} USING DELTA "
            "TBLPROPERTIES ('delta.feature.catalogOwned' = 'supported') AS SELECT 2 AS id",
            f"REPLACE TABLE {fqn} (id INT) USING DELTA TBLPROPERTIES ('delta.feature.catalogManaged' = 'supported')",
        ):
            with pytest.raises(
                Exception,
                match=r"(?i)cannot alter managed delta coordination|upgrading an existing delta table to catalogmanaged",
            ):
                spark.sql(sql).collect()

        # Table remains non-catalog-managed, readable, and preserves its existing data.
        assert _rows(spark, f"SELECT id FROM {fqn}") == [(1,)]
        spark.sql(f"INSERT INTO {fqn} VALUES (3)").collect()
        assert _rows(spark, f"SELECT id FROM {fqn} ORDER BY id") == [(1,), (3,)]

        # External / standalone non-CM Delta table also rejects upgrading to catalogManaged.
        spark.sql(f"CREATE TABLE {ext_fqn} (id INT) USING DELTA LOCATION '{ext_dir.as_uri()}'").collect()
        spark.sql(f"INSERT INTO {ext_fqn} VALUES (10)").collect()
        for sql in (
            f"ALTER TABLE {ext_fqn} SET TBLPROPERTIES ('delta.feature.catalogManaged' = 'supported')",
            f"CREATE OR REPLACE TABLE {ext_fqn} USING DELTA LOCATION '{ext_dir.as_uri()}' "
            "TBLPROPERTIES ('delta.feature.catalogManaged' = 'supported') AS SELECT 20 AS id",
            f"CREATE OR REPLACE TABLE {ext_fqn} USING DELTA LOCATION '{ext_dir.as_uri()}' "
            "TBLPROPERTIES ('delta.feature.catalogOwned' = 'supported') AS SELECT 20 AS id",
            f"REPLACE TABLE {ext_fqn} (id INT) USING DELTA LOCATION '{ext_dir.as_uri()}' "
            "TBLPROPERTIES ('delta.feature.catalogManaged' = 'supported')",
        ):
            with pytest.raises(Exception, match=r"(?i)upgrading an existing delta table to catalogmanaged"):
                spark.sql(sql).collect()
        with pytest.raises(
            Exception,
            match=r"(?i)unknown table feature|upgrading an existing delta table to catalogmanaged",
        ):
            spark.sql(f"ALTER TABLE {ext_fqn} SET TBLPROPERTIES ('delta.feature.catalogOwned' = 'supported')").collect()
        assert _rows(spark, f"SELECT id FROM {ext_fqn}") == [(10,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {fqn}").collect()
        spark.sql(f"DROP TABLE IF EXISTS {ext_fqn}").collect()


def test_catalog_command_non_retryable_replace_and_alter_in_cluster_mode(
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    unity_catalog_initialized: None,
) -> None:
    """Empty catalog-managed REPLACE TABLE (409 and CommitStateUnknown) and ALTER TABLE (409)
    must not be retried by the cluster scheduler in `local-cluster` mode."""
    del unity_catalog_initialized
    _require_v1(unity_uses_delta_api)
    nrdb = f"cm_nr_{uuid.uuid4().hex[:6]}"
    tbl = f"{nrdb}.t_nr"
    create_uc_schema(unity_rest_url, DEFAULT_CATALOG, nrdb)
    proxy = UnityFaultProxy(unity_rest_url)

    def is_table_delta_path(path: str) -> bool:
        return "/delta/v1/" in path and urlsplit(path).path.endswith("/tables/t_nr")

    try:
        catalog_list = (
            f'[{{name="sail", type="unity", uri="{proxy.url_for("main")}", default_catalog="{DEFAULT_CATALOG}"}}]'
        )
        with (
            isolated_spark_connect_server(
                mode="local-cluster",
                envs={
                    "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                    "SAIL_CATALOG__LIST": catalog_list,
                    "UNITY_ALLOW_HTTP_URL": "true",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark_a = sessions.create()
            spark_b = sessions.create()
            spark_a.sql(f"CREATE TABLE {tbl} (id INT, val STRING) USING delta").collect()
            spark_a.sql(f"INSERT INTO {tbl} VALUES (1, 'init')").collect()

            # 1. Empty catalog-managed REPLACE TABLE hitting real concurrent 409 in local-cluster:
            #    must NOT retry (0 retries) and concurrent writer's rows must remain intact!
            proxy.reset()
            proxy.add_rule(
                FaultRule(
                    "main",
                    "POST",
                    is_table_delta_path,
                    "before_forward",
                    callback=lambda: spark_b.sql(f"INSERT INTO {tbl} VALUES (99, 'concurrent')").collect(),
                    remaining=1,
                )
            )
            with pytest.raises(Exception, match=r"(?i)conflict"):
                spark_a.sql(f"REPLACE TABLE {tbl} (id INT, val STRING) USING delta").collect()
            commit_posts = [r for r in proxy.records("main") if r.method == "POST" and is_table_delta_path(r.rel_path)]
            assert len(commit_posts) == 2, f"expected 1 concurrent + 1 failed replace POST (0 retries): {commit_posts}"
            assert _rows(spark_a, f"SELECT id, val FROM {tbl} ORDER BY id") == [(1, "init"), (99, "concurrent")]

            # 2. Empty catalog-managed REPLACE TABLE hitting CommitStateUnknown (4x 500 + reconcile GET 500)
            #    in local-cluster: must NOT retry (total POSTs == 4) and existing rows must remain intact!
            proxy.reset()
            post_500_hits = [0]
            proxy.add_rule(
                FaultRule(
                    "main",
                    "POST",
                    is_table_delta_path,
                    "respond",
                    status=500,
                    body=delta_error_bytes("InternalServerError", 500, "ambiguous replace 500"),
                    callback=lambda: post_500_hits.__setitem__(0, post_500_hits[0] + 1),
                    remaining=4,
                )
            )
            proxy.add_rule(
                FaultRule(
                    "main",
                    "GET",
                    lambda p: is_table_delta_path(p) and post_500_hits[0] >= 4,
                    "respond",
                    status=500,
                    body=delta_error_bytes("InternalServerError", 500, "reconcile get 500"),
                    remaining=4,
                )
            )
            with pytest.raises(Exception, match=r"(?i)commit state unknown"):
                spark_a.sql(f"REPLACE TABLE {tbl} (id INT, val STRING) USING delta").collect()
            csu_posts = [r for r in proxy.records("main") if r.method == "POST" and is_table_delta_path(r.rel_path)]
            csu_reconcile_gets = [
                r
                for r in proxy.records("main")
                if r.method == "GET" and is_table_delta_path(r.rel_path) and r.status == 500
            ]
            assert len(csu_posts) == 4, f"expected exactly 4 POSTs (1 + 3 resends, 0 task retries): {csu_posts}"
            assert len(csu_reconcile_gets) == 4, f"expected reconciliation GET 500s: {csu_reconcile_gets}"
            assert _rows(spark_a, f"SELECT id, val FROM {tbl} ORDER BY id") == [(1, "init"), (99, "concurrent")]

            # 3. Catalog-managed ALTER TABLE hitting real concurrent metadata-conflict 409 in local-cluster:
            #    must NOT retry (0 retries) and the losing property must remain unset!
            proxy.reset()
            win_sql = f"ALTER TABLE {tbl} SET TBLPROPERTIES ('concurrent_winner_prop' = 'won')"
            proxy.add_rule(
                FaultRule(
                    "main",
                    "POST",
                    is_table_delta_path,
                    "before_forward",
                    callback=lambda: spark_b.sql(win_sql).collect(),
                    remaining=1,
                )
            )
            with pytest.raises(Exception, match=r"(?i)conflict|metadata"):
                spark_a.sql(f"ALTER TABLE {tbl} SET TBLPROPERTIES ('cluster_nr_prop' = 'should_not_commit')").collect()
            alter_posts = [r for r in proxy.records("main") if r.method == "POST" and is_table_delta_path(r.rel_path)]
            assert len(alter_posts) == 2, f"expected 1 concurrent + 1 failed alter POST (0 retries): {alter_posts}"
            assert _rows(spark_a, f"SELECT id, val FROM {tbl} ORDER BY id") == [
                (1, "init"),
                (99, "concurrent"),
            ]
            props = {r.key: r.value for r in spark_a.sql(f"SHOW TBLPROPERTIES {tbl}").collect()}
            assert props.get("concurrent_winner_prop") == "won", props
            assert "cluster_nr_prop" not in props, props
    finally:
        proxy.close()
        requests.delete(
            f"{unity_rest_url}/schemas/{quote(f'{DEFAULT_CATALOG}.{nrdb}', safe='')}?force=true",
            timeout=10,
        )


def test_v1_missing_delta_log_write_and_replace_paths(
    spark: SparkSession,
    unity_rest_url: str,
    unity_fault_proxy: UnityFaultProxy,
    unity_storage_root: Path,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """Missing `_delta_log` on `/delta/v1` managed tables (v0 & v1) must fail reads, writes, and REPLACE
    with `Delta log not found at` while leaving zero `_delta_log` files and sending zero commit POSTs;
    external UC Delta tables with missing `_delta_log` keep their documented behavior."""
    _require_v1(unity_uses_delta_api)
    unity_fault_proxy.reset()
    try:
        for label, seed_v1 in (("v0", False), ("v1", True)):
            tbl_name = f"missing_log_{label}"
            tbl = f"{database}.{tbl_name}"
            spark.sql(f"CREATE TABLE {tbl} (id INT) USING delta")
            if seed_v1:
                spark.sql(f"INSERT INTO {tbl} VALUES (1)")
            resp = requests.get(f"{unity_rest_url}/tables/{DEFAULT_CATALOG}.{tbl}", timeout=30)
            resp.raise_for_status()
            loc = _location_to_path(resp.json()["storage_location"])
            shutil.rmtree(loc / "_delta_log")
            assert not (loc / "_delta_log").exists()

            unity_fault_proxy.reset()
            ops = [
                ("select", lambda t=tbl: spark.sql(f"SELECT * FROM {t}").collect()),
                ("insert", lambda t=tbl: spark.sql(f"INSERT INTO {t} VALUES (10)").collect()),
                (
                    "saveAsTable_overwrite",
                    lambda t=tbl: spark.sql("SELECT 20 AS id").write.format("delta").mode("overwrite").saveAsTable(t),
                ),
                ("replace_same_schema", lambda t=tbl: spark.sql(f"REPLACE TABLE {t} (id INT) USING delta").collect()),
                (
                    "replace_changed_schema",
                    lambda t=tbl: spark.sql(f"REPLACE TABLE {t} (x BIGINT) USING delta").collect(),
                ),
                (
                    "cortas_same_schema",
                    lambda t=tbl: spark.sql(f"CREATE OR REPLACE TABLE {t} USING delta AS SELECT 30 AS id").collect(),
                ),
                (
                    "cortas_changed_schema",
                    lambda t=tbl: spark.sql(
                        f"CREATE OR REPLACE TABLE {t} USING delta AS SELECT CAST(40 AS BIGINT) AS x"
                    ).collect(),
                ),
            ]
            for op_name, fn in ops:
                with pytest.raises(Exception, match="Delta log not found at") as exc_info:
                    fn()
                msg = str(exc_info.value)
                assert "does not manage the commits" not in msg, f"{label}/{op_name}: {msg}"
                assert tbl_name in msg, f"{label}/{op_name}: {msg}"
                assert not (loc / "_delta_log").exists(), f"{label}/{op_name} wrote _delta_log files"

            commit_posts = [
                r
                for r in unity_fault_proxy.records("main")
                if r.method == "POST" and "/delta/v1/" in r.rel_path and urlsplit(r.rel_path).path.endswith(tbl_name)
            ]
            assert commit_posts == [], f"{label} sent unexpected UC commit POSTs: {commit_posts}"

        # External UC Delta table with missing `_delta_log` keeps documented behavior:
        # schema-changing REPLACE fails cleanly without writing `_delta_log`, while matching overwrite succeeds.
        ext_tbl = f"{database}.ext_missing_log"
        ext_loc = unity_storage_root / database / "ext_missing_log"
        spark.sql(f"CREATE TABLE {ext_tbl} (id INT) USING delta LOCATION '{ext_loc.as_uri()}'")
        shutil.rmtree(ext_loc / "_delta_log")
        assert not (ext_loc / "_delta_log").exists()

        with pytest.raises(Exception, match="cannot change the columns"):
            spark.sql(f"REPLACE TABLE {ext_tbl} (x BIGINT) USING delta").collect()
        assert not (ext_loc / "_delta_log").exists()

        spark.sql("SELECT 7 AS id").write.format("delta").mode("overwrite").saveAsTable(ext_tbl)
        assert _rows(spark, f"SELECT id FROM {ext_tbl}") == [(7,)]
    finally:
        unity_fault_proxy.reset()


@pytest.mark.parametrize("mode", ["local", "local-cluster"])
def test_unlatched_staged_ctas_preserves_staging_api_mode_across_v1_latch(
    mode: str,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    unity_catalog_initialized: None,
) -> None:
    """Staged managed Delta CTAS preserves its chosen staging API mode through registration
    (including across driver/worker protobuf round-trips in `local-cluster` mode) even if
    `/delta/v1` latches mid-statement or `/delta/v1/config` stops returning 404."""
    del unity_catalog_initialized
    _require_v1(unity_uses_delta_api)
    db = f"uc_stg_mode_{mode.replace('-', '_')}_{uuid.uuid4().hex[:6]}"
    proxy = UnityFaultProxy(unity_rest_url)

    def _is_config(path: str) -> bool:
        return path.startswith("/delta/v1/config")

    def _is_legacy_staging(path: str) -> bool:
        return urlsplit(path).path == "/staging-tables"

    def _is_legacy_create(path: str) -> bool:
        return urlsplit(path).path == "/tables"

    def _is_v1_staging(path: str) -> bool:
        return "/delta/v1/" in path and urlsplit(path).path.endswith("/staging-tables")

    def _is_v1_create(path: str) -> bool:
        return "/delta/v1/" in path and urlsplit(path).path.endswith("/tables")

    def _json_name(body: bytes) -> str | None:
        if not body:
            return None
        return json.loads(body.decode("utf-8")).get("name")

    try:
        create_uc_schema(unity_rest_url, DEFAULT_CATALOG, db)
        seed_delta_v1_table_with_rows(
            unity_rest_url,
            DEFAULT_CATALOG,
            db,
            "seed_tbl",
            {"id": [1, 2], "val": ["a", "b"]},
        )
        catalogs = [
            f'{{name="race_cat", type="unity", uri="{proxy.url_for("race_cat")}", '
            f'default_catalog="{DEFAULT_CATALOG}"}}',
            f'{{name="oneshot_cat", type="unity", uri="{proxy.url_for("oneshot_cat")}", '
            f'default_catalog="{DEFAULT_CATALOG}"}}',
            f'{{name="ine_cat", type="unity", uri="{proxy.url_for("ine_cat")}", default_catalog="{DEFAULT_CATALOG}"}}',
        ]
        with (
            isolated_spark_connect_server(
                mode=mode,
                envs={
                    "SAIL_CATALOG__DEFAULT_CATALOG": "race_cat",
                    "SAIL_CATALOG__LIST": "[" + ", ".join(catalogs) + "]",
                    "UNITY_ALLOW_HTTP_URL": "true",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark_a = sessions.create()

            # 1. Permanent unstructured 404 on /delta/v1/config: concurrent same-session SELECT on
            #    seed_tbl latches spark_a's OnceCell to V1 during legacy staging before CTAS
            #    registration. CTAS (with rowTracking enabled) must still register via legacy
            #    POST /tables with full protocol features, the immediately following CTAS on
            #    spark_a must use latched V1 with 0 /delta/v1/config calls, and subsequent
            #    INSERT/UPDATE on the rowTracking table must succeed on latched /delta/v1.
            proxy.add_rule(
                FaultRule(
                    route_tag="race_cat",
                    method="GET",
                    path_predicate=_is_config,
                    action="respond",
                    status=404,
                    headers={"Content-Type": "text/plain"},
                    body=b"no config endpoint",
                    remaining=None,
                )
            )
            race_select_rows: list[tuple[Any, ...]] = []
            proxy.add_rule(
                FaultRule(
                    route_tag="race_cat",
                    method="POST",
                    path_predicate=_is_legacy_staging,
                    action="before_forward",
                    callback=lambda: race_select_rows.extend(
                        _rows(spark_a, f"SELECT COUNT(*) FROM race_cat.{db}.seed_tbl")
                    ),
                    remaining=1,
                )
            )
            spark_a.sql(
                f"CREATE TABLE race_cat.{db}.raced_ctas USING delta "
                "TBLPROPERTIES ('delta.enableRowTracking' = 'true') "
                "AS SELECT 1 AS id, 'x' AS val"
            ).collect()
            race_records = proxy.records("race_cat")
            assert race_select_rows == [(2,)]
            seed_v1_indices = [
                i
                for i, r in enumerate(race_records)
                if r.method == "GET"
                and "/delta/v1/" in r.rel_path
                and urlsplit(r.rel_path).path.endswith("/tables/seed_tbl")
                and r.status == 200
            ]
            legacy_create_indices = [
                i
                for i, r in enumerate(race_records)
                if r.method == "POST"
                and _is_legacy_create(r.rel_path)
                and r.status == 200
                and _json_name(r.body) == "raced_ctas"
            ]
            assert len(seed_v1_indices) == 1, race_records
            assert len(legacy_create_indices) == 1, race_records
            assert seed_v1_indices[0] < legacy_create_indices[0], race_records
            assert not [
                r
                for r in race_records
                if r.method == "POST" and _is_v1_create(r.rel_path) and _json_name(r.body) == "raced_ctas"
            ], race_records

            # Immediately run the next CTAS on the same spark_a session (before any SELECT on
            # raced_ctas) to prove spark_a's OnceCell was already latched to V1 during raced_ctas.
            proxy.clear_records()
            spark_a.sql(
                f"CREATE TABLE race_cat.{db}.after_latch_ctas USING delta AS SELECT 2 AS id, 'y' AS val"
            ).collect()
            after_records = proxy.records("race_cat")
            assert not [r for r in after_records if r.method == "GET" and _is_config(r.rel_path)], after_records
            assert (
                sum(1 for r in after_records if r.method == "POST" and _is_v1_staging(r.rel_path) and r.status == 200)
                == 1
            ), after_records
            assert (
                sum(
                    1
                    for r in after_records
                    if r.method == "POST"
                    and _is_v1_create(r.rel_path)
                    and r.status == 200
                    and _json_name(r.body) == "after_latch_ctas"
                )
                == 1
            ), after_records
            assert not [
                r
                for r in after_records
                if r.method == "POST" and (_is_legacy_staging(r.rel_path) or _is_legacy_create(r.rel_path))
            ], after_records

            # Subsequent INSERT and UPDATE on the legacy-registered rowTracking table must succeed
            # cleanly on latched /delta/v1 (proving protocol features were preserved in POST /tables).
            spark_a.sql(f"INSERT INTO race_cat.{db}.raced_ctas VALUES (3, 'z')").collect()
            spark_a.sql(f"UPDATE race_cat.{db}.raced_ctas SET val = 'x_updated' WHERE id = 1").collect()
            assert _rows(spark_a, f"SELECT id, val FROM race_cat.{db}.raced_ctas ORDER BY id") == [
                (1, "x_updated"),
                (3, "z"),
            ]
            assert _rows(spark_a, f"SELECT id, val FROM race_cat.{db}.after_latch_ctas") == [(2, "y")]

            # 2. One-shot unstructured 404 on /delta/v1/config during CTAS planning -> 200 afterward:
            #    registration completes via legacy POST /tables with zero extra /delta/v1/config calls,
            #    and the subsequent CTAS probes /delta/v1/config -> 200 and uses V1.
            proxy.clear_records()
            proxy.add_rule(
                FaultRule(
                    route_tag="oneshot_cat",
                    method="GET",
                    path_predicate=_is_config,
                    action="respond",
                    status=404,
                    headers={"Content-Type": "text/plain"},
                    body=b"no config endpoint",
                    remaining=1,
                )
            )
            spark_a.sql(
                f"CREATE TABLE oneshot_cat.{db}.oneshot_ctas USING delta AS SELECT 10 AS id, 'z' AS val"
            ).collect()
            oneshot_records = proxy.records("oneshot_cat")
            assert sum(1 for r in oneshot_records if r.method == "GET" and _is_config(r.rel_path)) == 1, oneshot_records
            assert (
                sum(
                    1
                    for r in oneshot_records
                    if r.method == "POST" and _is_legacy_staging(r.rel_path) and r.status == 200
                )
                == 1
            ), oneshot_records
            assert (
                sum(
                    1
                    for r in oneshot_records
                    if r.method == "POST"
                    and _is_legacy_create(r.rel_path)
                    and r.status == 200
                    and _json_name(r.body) == "oneshot_ctas"
                )
                == 1
            ), oneshot_records
            assert not [r for r in oneshot_records if r.method == "POST" and "/delta/v1/" in r.rel_path], (
                oneshot_records
            )

            proxy.clear_records()
            spark_a.sql(
                f"CREATE TABLE oneshot_cat.{db}.oneshot_v1_ctas USING delta AS SELECT 20 AS id, 'w' AS val"
            ).collect()
            oneshot_v1_records = proxy.records("oneshot_cat")
            assert (
                sum(1 for r in oneshot_v1_records if r.method == "GET" and _is_config(r.rel_path) and r.status == 200)
                == 1
            ), oneshot_v1_records
            assert (
                sum(
                    1
                    for r in oneshot_v1_records
                    if r.method == "POST" and _is_v1_staging(r.rel_path) and r.status == 200
                )
                == 1
            ), oneshot_v1_records
            assert (
                sum(
                    1
                    for r in oneshot_v1_records
                    if r.method == "POST"
                    and _is_v1_create(r.rel_path)
                    and r.status == 200
                    and _json_name(r.body) == "oneshot_v1_ctas"
                )
                == 1
            ), oneshot_v1_records
            assert _rows(spark_a, f"SELECT id, val FROM oneshot_cat.{db}.oneshot_ctas") == [(10, "z")]
            assert _rows(spark_a, f"SELECT id, val FROM oneshot_cat.{db}.oneshot_v1_ctas") == [(20, "w")]

            # 3. CREATE TABLE IF NOT EXISTS ... AS SELECT concurrent creation + same-session V1
            #    latch race: V1 latches on spark_a during legacy staging and a concurrent V1 CTAS
            #    creates the table before legacy registration; IF NOT EXISTS recovers cleanly
            #    preserving winner rows.
            proxy.clear_records()
            proxy.add_rule(
                FaultRule(
                    route_tag="ine_cat",
                    method="GET",
                    path_predicate=_is_config,
                    action="respond",
                    status=404,
                    headers={"Content-Type": "text/plain"},
                    body=b"no config endpoint",
                    remaining=None,
                )
            )
            ine_select_rows: list[tuple[Any, ...]] = []
            proxy.add_rule(
                FaultRule(
                    route_tag="ine_cat",
                    method="POST",
                    path_predicate=_is_legacy_staging,
                    action="before_forward",
                    callback=lambda: ine_select_rows.extend(
                        _rows(spark_a, f"SELECT COUNT(*) FROM ine_cat.{db}.seed_tbl")
                    ),
                    remaining=1,
                )
            )
            proxy.add_rule(
                FaultRule(
                    route_tag="ine_cat",
                    method="POST",
                    path_predicate=_is_legacy_create,
                    action="before_forward",
                    callback=lambda: spark_a.sql(
                        f"CREATE TABLE ine_cat.{db}.ine_raced_ctas USING delta AS SELECT 99 AS id, 'winner' AS val"
                    ).collect(),
                    remaining=1,
                )
            )
            spark_a.sql(
                f"CREATE TABLE IF NOT EXISTS ine_cat.{db}.ine_raced_ctas USING delta AS SELECT 1 AS id, 'loser' AS val"
            ).collect()
            ine_records = proxy.records("ine_cat")
            assert ine_select_rows == [(2,)]
            ine_seed_v1_indices = [
                i
                for i, r in enumerate(ine_records)
                if r.method == "GET"
                and "/delta/v1/" in r.rel_path
                and urlsplit(r.rel_path).path.endswith("/tables/seed_tbl")
                and r.status == 200
            ]
            ine_legacy_posts = [
                (i, r)
                for i, r in enumerate(ine_records)
                if r.method == "POST" and _is_legacy_create(r.rel_path) and _json_name(r.body) == "ine_raced_ctas"
            ]
            ine_v1_posts = [
                r
                for r in ine_records
                if r.method == "POST" and _is_v1_create(r.rel_path) and _json_name(r.body) == "ine_raced_ctas"
            ]
            assert len(ine_seed_v1_indices) == 1, ine_records
            assert len(ine_legacy_posts) == 1, ine_records
            assert ine_legacy_posts[0][1].status in (400, 409), ine_records
            assert ine_seed_v1_indices[0] < ine_legacy_posts[0][0], ine_records
            assert len(ine_v1_posts) == 1, ine_records
            assert ine_v1_posts[0].status == 200, ine_records
            assert _rows(spark_a, f"SELECT id, val FROM ine_cat.{db}.ine_raced_ctas") == [(99, "winner")]
    finally:
        proxy.close()
        requests.delete(
            f"{unity_rest_url}/schemas/{quote(f'{DEFAULT_CATALOG}.{db}', safe='')}?force=true",
            timeout=10,
        )


def test_preview_fallback_ddl_staging_and_comment_clear_on_v070(
    spark: SparkSession,
    database: str,
    unity_rest_url: str,
    unity_storage_root: Path,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
) -> None:
    """Simulated Preview mode on uc-0.8.0 stages DDL CREATE TABLE via BeforeCatalogLakeSource
    and clears table comments with `description: \"\"`."""
    _require_v1(unity_uses_delta_api)
    prev_cat = f"prevsim_{uuid.uuid4().hex[:6]}"
    create_uc_catalog(unity_rest_url, prev_cat, unity_storage_root / prev_cat)
    create_uc_schema(unity_rest_url, prev_cat, "db")
    unity_fault_proxy.reset()
    try:
        # Force `/delta/v1` probe for `prev_cat` to fall back and latch onto `DeltaCommitApi::Preview`.
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: p.startswith("/delta/v1/config") and prev_cat in p,
                action="respond",
                status=404,
                body=b"not found",
                remaining=None,
            )
        )
        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: f"/delta/v1/catalogs/{prev_cat}/" in p,
                action="respond",
                status=404,
                body=b"not found",
                remaining=None,
            )
        )

        unity_fault_proxy.clear_records()
        spark.sql(
            f"CREATE TABLE {prev_cat}.db.t_ddl (id INT, val STRING) USING delta "
            "COMMENT 'preview initial' TBLPROPERTIES ('delta.columnMapping.mode' = 'name')"
        )
        recs = unity_fault_proxy.records("main")
        stage_idx = next(
            i for i, r in enumerate(recs) if r.method == "POST" and urlsplit(r.rel_path).path == "/staging-tables"
        )
        table_idx = next(i for i, r in enumerate(recs) if r.method == "POST" and urlsplit(r.rel_path).path == "/tables")
        assert stage_idx < table_idx, recs
        loc = _location_to_path(_table_location(spark, f"{prev_cat}.db.t_ddl"))
        assert _delta_commit_file(loc, 0).is_file()

        spark.sql(f"INSERT INTO {prev_cat}.db.t_ddl VALUES (1, 'ok')")
        assert _rows(spark, f"SELECT id, val FROM {prev_cat}.db.t_ddl") == [(1, "ok")]

        # Preview mode ADD COLUMNS and CREATE TABLE IF NOT EXISTS.
        spark.sql(f"ALTER TABLE {prev_cat}.db.t_ddl ADD COLUMNS (extra STRING)")
        spark.sql(f"INSERT INTO {prev_cat}.db.t_ddl VALUES (2, 'seven', 'added')")
        spark.sql(f"CREATE TABLE IF NOT EXISTS {prev_cat}.db.t_ddl (id INT, val STRING) USING delta")
        assert _rows(spark, f"SELECT id, val, extra FROM {prev_cat}.db.t_ddl ORDER BY id") == [
            (1, "ok", None),
            (2, "seven", "added"),
        ]

        # Pre-staging wire-level check on `main` v0.8.0 catalog: `catalogManaged = 'false'`
        # must fail with zero `POST .../staging-tables` requests.
        unity_fault_proxy.clear_records()
        with pytest.raises(Exception, match=r"(?i)catalogManaged|supported"):
            spark.sql(
                f"CREATE TABLE {DEFAULT_CATALOG}.{database}.bad_cm_false_wire (id INT) USING delta "
                "TBLPROPERTIES ('delta.feature.catalogManaged' = 'false')"
            )
        staging_posts = [
            r
            for r in unity_fault_proxy.records("main")
            if r.method == "POST" and urlsplit(r.rel_path).path.endswith("/staging-tables")
        ]
        assert staging_posts == [], f"pre-staging guard leaked staging-tables POSTs: {staging_posts}"
    finally:
        unity_fault_proxy.reset()
        delete_uc_catalog(unity_rest_url, prev_cat)


def test_unity_delta_rename_fault_recovery_and_cache_invalidation(
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """Verify Unity Delta RENAME TABLE under 503 pre-commit failure, lost-204 reply recovery,
    and Sail catalog/snapshot/listing cache invalidation across canonical namespace forms."""
    _require_v1(unity_uses_delta_api)
    proxy = UnityFaultProxy(unity_rest_url)
    catalog_entry = (
        f'{{name="sail", type="unity", uri="{proxy.url_for("rename_cat")}", '
        f'default_catalog="{DEFAULT_CATALOG}", '
        'table_cache_type="session", table_cache_ttl_secs=300, table_cache_size=64}'
    )
    try:
        with (
            isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__LIST": f"[{catalog_entry}]",
                    "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                    "SAIL_EXECUTION__DELTA_SNAPSHOT_CACHE__TYPE": "session",
                    "SAIL_EXECUTION__FILE_LISTING_CACHE__TYPE": "session",
                    "UNITY_ALLOW_HTTP_URL": "true",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            session = sessions.create()
            src = f"{database}.fault_src"
            dst = f"{database}.fault_dst"
            dst2 = f"{database}.fault_dst2"
            session.sql(f"CREATE TABLE {src} (id INT, label STRING) USING delta")
            session.sql(f"INSERT INTO {src} VALUES (1, 'alpha'), (2, 'beta')")
            before = _unity_table_info(unity_rest_url, src)

            # Warm catalog table cache (via short schema name), Delta snapshot cache, and listing cache.
            initial_tables = {r.tableName for r in session.sql(f"SHOW TABLES IN {database}").collect()}
            assert "fault_src" in initial_tables
            assert _rows(session, f"SELECT id, label FROM {src} ORDER BY id") == [(1, "alpha"), (2, "beta")]

            # 1. Pre-commit 503 on POST .../rename: fails with CommitStateUnknown, source remains intact,
            # and clean retry succeeds idempotently.
            proxy.add_rule(
                FaultRule(
                    route_tag="rename_cat",
                    method="POST",
                    path_predicate=lambda p: p.endswith("/tables/fault_src/rename"),
                    action="respond",
                    status=503,
                    body=b"service unavailable before commit",
                    remaining=1,
                )
            )
            with pytest.raises(Exception, match=r"(?i)503|confirm|unknown"):
                session.sql(f"ALTER TABLE {DEFAULT_CATALOG}.{src} RENAME TO {dst}").collect()
            assert _unity_table_info(unity_rest_url, src)["table_id"] == before["table_id"]
            assert _rows(session, f"SELECT id, label FROM {src} ORDER BY id") == [(1, "alpha"), (2, "beta")]

            # Retry using canonical 3-part name while table_cache was primed with 1-part schema name.
            session.sql(f"ALTER TABLE {DEFAULT_CATALOG}.{src} RENAME TO {dst}").collect()
            tables_after = {r.tableName for r in session.sql(f"SHOW TABLES IN {database}").collect()}
            assert "fault_src" not in tables_after
            assert "fault_dst" in tables_after
            assert _unity_table_info(unity_rest_url, dst)["table_id"] == before["table_id"]
            assert _rows(session, f"SELECT id, label FROM {dst} ORDER BY id") == [(1, "alpha"), (2, "beta")]
            with pytest.raises(Exception, match=r"(?i)not found|does not exist"):
                session.table(src).collect()

            # Recreating the old name with different rows must not read any stale cached snapshot.
            session.sql(f"CREATE TABLE {src} (id INT, label STRING) USING delta")
            session.sql(f"INSERT INTO {src} VALUES (10, 'fresh')")
            assert _rows(session, f"SELECT id, label FROM {src} ORDER BY id") == [(10, "fresh")]

            # 2. Lost 204 reply: server commits the rename, proxy returns 503 -> UUID readback confirms
            # completion cleanly and invalidates caches.
            proxy.add_rule(
                FaultRule(
                    route_tag="rename_cat",
                    method="POST",
                    path_predicate=lambda p: p.endswith("/tables/fault_dst/rename"),
                    action="forward_then_respond",
                    status=503,
                    body=b"lost 204 reply after commit",
                    remaining=1,
                )
            )
            session.sql(f"ALTER TABLE {dst} RENAME TO {dst2}").collect()
            tables_final = {r.tableName for r in session.sql(f"SHOW TABLES IN {database}").collect()}
            assert "fault_dst" not in tables_final
            assert "fault_dst2" in tables_final
            assert _unity_table_info(unity_rest_url, dst2)["table_id"] == before["table_id"]
            assert _rows(session, f"SELECT id, label FROM {dst2} ORDER BY id") == [(1, "alpha"), (2, "beta")]
            session.sql(f"INSERT INTO {dst2} VALUES (3, 'gamma')")
            assert _rows(session, f"SELECT id, label FROM {dst2} ORDER BY id") == [
                (1, "alpha"),
                (2, "beta"),
                (3, "gamma"),
            ]
    finally:
        proxy.close()


def test_unity_delta_rename_invalidates_snapshot_cache_without_listing_cache(
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """Verify short-name read (`db.src`) + canonical-name rename (`main.db.src` -> `main.db.dst`)
    invalidates `DeltaSnapshotCache` even when `FILE_LISTING_CACHE=none`."""
    _require_v1(unity_uses_delta_api)
    catalog_entry = f'{{name="sail", type="unity", uri="{unity_rest_url}", default_catalog="{DEFAULT_CATALOG}"}}'
    with (
        isolated_spark_connect_server(
            mode="local",
            envs={
                "SAIL_CATALOG__LIST": f"[{catalog_entry}]",
                "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                "SAIL_EXECUTION__DELTA_SNAPSHOT_CACHE__TYPE": "session",
                "SAIL_EXECUTION__FILE_LISTING_CACHE__TYPE": "none",
                "UNITY_ALLOW_HTTP_URL": "true",
            },
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        session = sessions.create()
        src = f"{database}.snap_nocache_src"
        dst = f"{database}.snap_nocache_dst"
        session.sql(f"CREATE TABLE {src} (id INT, label STRING) USING delta")
        session.sql(f"INSERT INTO {src} VALUES (1, 'initial'), (2, 'second')")

        # Warm DeltaSnapshotCache using the 2-part short name (`db.src`).
        assert _rows(session, f"SELECT id, label FROM {src} ORDER BY id") == [
            (1, "initial"),
            (2, "second"),
        ]

        # Rename using the 3-part canonical Unity name (`main.db.src` -> `main.db.dst`)
        # while FILE_LISTING_CACHE=none so invalidation relies on `invalidate_tables`.
        session.sql(f"ALTER TABLE {DEFAULT_CATALOG}.{src} RENAME TO {DEFAULT_CATALOG}.{dst}").collect()

        assert _rows(session, f"SELECT id, label FROM {dst} ORDER BY id") == [
            (1, "initial"),
            (2, "second"),
        ]
        with pytest.raises(Exception, match=r"(?i)not found|does not exist"):
            session.table(src).collect()

        # Recreate the original table name with distinct rows and verify fresh snapshot load.
        session.sql(f"CREATE TABLE {src} (id INT, label STRING) USING delta")
        session.sql(f"INSERT INTO {src} VALUES (100, 'recreated')")
        assert _rows(session, f"SELECT id, label FROM {src} ORDER BY id") == [(100, "recreated")]

        # Subsequent writes to the renamed destination remain visible.
        session.sql(f"INSERT INTO {dst} VALUES (3, 'after_rename')")
        assert _rows(session, f"SELECT id, label FROM {dst} ORDER BY id") == [
            (1, "initial"),
            (2, "second"),
            (3, "after_rename"),
        ]


def test_unity_delta_rename_case_sensitive_names(
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    _require_v1(unity_uses_delta_api)
    catalog_entry = (
        f'{{name="sail", type="unity", uri="{unity_rest_url}", default_catalog="{DEFAULT_CATALOG}", '
        'table_cache_type="session", table_cache_ttl_secs=300, table_cache_size=64}'
    )
    with (
        isolated_spark_connect_server(
            mode="local",
            envs={"SAIL_CATALOG__LIST": f"[{catalog_entry}]", "UNITY_ALLOW_HTTP_URL": "true"},
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        session = sessions.create()
        upper = database.upper()
        src = f"{database}.orders"
        session.sql(f"CREATE SCHEMA {upper}")
        try:
            session.sql(f"CREATE TABLE {src} (id INT) USING delta")
            session.sql(f"CREATE TABLE {upper}.other (id INT) USING delta")
            original_id = _unity_table_info(unity_rest_url, src)["table_id"]
            assert [r.tableName for r in session.sql(f"SHOW TABLES IN {database}").collect()] == ["orders"]
            assert [r.tableName for r in session.sql(f"SHOW TABLES IN {upper}").collect()] == ["other"]
            with pytest.raises(Exception, match="same catalog and schema"):
                session.sql(f"ALTER TABLE {src} RENAME TO {upper}.moved").collect()
            assert _unity_table_info(unity_rest_url, src)["table_id"] == original_id

            session.sql(f"ALTER TABLE {src} RENAME TO ORDERS")
            assert _unity_table_info(unity_rest_url, f"{database}.ORDERS")["table_id"] == original_id
            assert [r.tableName for r in session.sql(f"SHOW TABLES IN {database}").collect()] == ["ORDERS"]
            assert [r.tableName for r in session.sql(f"SHOW TABLES IN {upper}").collect()] == ["other"]
        finally:
            session.sql(f"DROP SCHEMA {upper} CASCADE")


def test_unity_delta_config_endpoints_and_uc08_patch_fallback(
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """Verify Sail caches `GET /delta/v1/config` `endpoints` to avoid probing omitted endpoints,
    latches runtime `/rename` unavailability, and maps UC OSS v0.8.0's owner-only PATCH 400 to
    NotSupported."""
    _require_v1(unity_uses_delta_api)
    proxy = UnityFaultProxy(unity_rest_url)

    def _strip_rename_endpoint(_req, status: int, headers: dict[str, str], body: bytes):
        if status == 200:
            payload = json.loads(body.decode("utf-8"))
            payload["endpoints"] = [ep for ep in payload.get("endpoints", []) if not ep.rstrip().endswith("/rename")]
            body = json.dumps(payload).encode("utf-8")
        return status, headers, body

    def _translate_patch_rename(req):
        full_name = unquote(req.rel_path.removeprefix("/tables/"))
        catalog_name, schema_name, table_name = full_name.split(".", 2)
        new_name = json.loads(req.body.decode("utf-8"))["new_name"]
        resp = requests.post(
            f"{unity_rest_url}/delta/v1/catalogs/{catalog_name}/schemas/{schema_name}/tables/{table_name}/rename",
            json={"new-name": new_name},
            timeout=30,
        )
        assert resp.status_code == 204, f"upstream rename failed: {resp.status_code} {resp.text}"
        updated = requests.get(
            f"{unity_rest_url}/tables/{catalog_name}.{schema_name}.{new_name}",
            timeout=30,
        )
        updated.raise_for_status()
        return 200, {"Content-Type": "application/json"}, updated.content

    catalogs = ",".join(
        [
            f'{{name="uc08_no_rename", type="unity", uri="{proxy.url_for("uc08_no_rename")}", default_catalog="{DEFAULT_CATALOG}"}}',
            f'{{name="patch_config", type="unity", uri="{proxy.url_for("patch_config")}", default_catalog="{DEFAULT_CATALOG}"}}',
            f'{{name="patch_runtime", type="unity", uri="{proxy.url_for("patch_runtime")}", default_catalog="{DEFAULT_CATALOG}"}}',
        ]
    )
    try:
        # 1. Config omits `/rename` and PATCH hits real UC OSS v0.8.0 (owner-only PATCH -> 400 INVALID_ARGUMENT).
        proxy.add_rule(
            FaultRule(
                route_tag="uc08_no_rename",
                method="GET",
                path_predicate=lambda p: p.startswith("/delta/v1/config"),
                action="response_transform",
                response_transform=_strip_rename_endpoint,
                remaining=None,
            )
        )
        # 2. Config omits `/rename` and PATCH supports `new_name` -> 0 POST .../rename requests across multiple renames.
        proxy.add_rule(
            FaultRule(
                route_tag="patch_config",
                method="GET",
                path_predicate=lambda p: p.startswith("/delta/v1/config"),
                action="response_transform",
                response_transform=_strip_rename_endpoint,
                remaining=None,
            )
        )
        proxy.add_rule(
            FaultRule(
                route_tag="patch_config",
                method="PATCH",
                path_predicate=lambda p: p.startswith("/tables/"),
                action="respond",
                response_factory=_translate_patch_rename,
                remaining=None,
            )
        )
        # 3. Config omits `endpoints` (`{}`): first rename probes `/rename` once (404 ENDPOINT_NOT_FOUND),
        #    latches unavailability, and subsequent renames skip `/rename` completely.
        proxy.add_rule(
            FaultRule(
                route_tag="patch_runtime",
                method="GET",
                path_predicate=lambda p: p.startswith("/delta/v1/config"),
                action="respond",
                status=200,
                body=b"{}",
                remaining=None,
            )
        )
        proxy.add_rule(
            FaultRule(
                route_tag="patch_runtime",
                method="POST",
                path_predicate=lambda p: p.endswith("/rename"),
                action="respond",
                status=404,
                body=json.dumps({"error_code": "ENDPOINT_NOT_FOUND", "message": "Endpoint not found"}).encode("utf-8"),
                remaining=None,
            )
        )
        proxy.add_rule(
            FaultRule(
                route_tag="patch_runtime",
                method="PATCH",
                path_predicate=lambda p: p.startswith("/tables/"),
                action="respond",
                response_factory=_translate_patch_rename,
                remaining=None,
            )
        )

        with (
            isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__LIST": f"[{catalogs}]",
                    "SAIL_CATALOG__DEFAULT_CATALOG": "uc08_no_rename",
                    "UNITY_ALLOW_HTTP_URL": "true",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            session = sessions.create()

            # Case 1: real UC OSS v0.8.0 owner-only PATCH 400 maps to NotSupported with 0 POST .../rename hits.
            t1 = f"uc08_no_rename.{database}.cfg_uc08_src"
            session.sql(f"CREATE TABLE {t1} (id INT) USING delta")
            session.sql(f"INSERT INTO {t1} VALUES (1)")
            with pytest.raises(Exception, match=r"(?i)not support|does not support"):
                session.sql(f"ALTER TABLE {t1} RENAME TO {database}.cfg_uc08_dst").collect()
            assert _rows(session, f"SELECT id FROM {t1}") == [(1,)]
            uc08_reqs = proxy.records("uc08_no_rename")
            assert sum(1 for r in uc08_reqs if r.rel_path.startswith("/delta/v1/config")) == 1
            assert sum(1 for r in uc08_reqs if r.method == "POST" and r.rel_path.endswith("/rename")) == 0
            patch_reqs = [r for r in uc08_reqs if r.method == "PATCH" and r.rel_path.startswith("/tables/")]
            assert len(patch_reqs) == 1
            assert patch_reqs[0].status == 400

            # Case 2: advertised endpoints omit `/rename` -> 2 consecutive renames send 0 POST .../rename hits.
            p_src = f"patch_config.{database}.cfg_patch_1"
            p_mid = f"patch_config.{database}.cfg_patch_2"
            p_dst = f"patch_config.{database}.cfg_patch_3"
            session.sql(f"CREATE TABLE {p_src} (id INT) USING delta")
            session.sql(f"INSERT INTO {p_src} VALUES (10)")
            table_id_before = _unity_table_info(unity_rest_url, f"{database}.cfg_patch_1")["table_id"]
            session.sql(f"ALTER TABLE {p_src} RENAME TO {database}.cfg_patch_2").collect()
            session.sql(f"ALTER TABLE {p_mid} RENAME TO {database}.cfg_patch_3").collect()
            assert _unity_table_info(unity_rest_url, f"{database}.cfg_patch_3")["table_id"] == table_id_before
            assert _rows(session, f"SELECT id FROM {p_dst}") == [(10,)]
            cfg_reqs = proxy.records("patch_config")
            assert sum(1 for r in cfg_reqs if r.rel_path.startswith("/delta/v1/config")) == 1
            assert sum(1 for r in cfg_reqs if r.method == "POST" and r.rel_path.endswith("/rename")) == 0
            assert sum(1 for r in cfg_reqs if r.method == "PATCH" and r.rel_path.startswith("/tables/")) == 2

            # Case 3: runtime 404 ENDPOINT_NOT_FOUND latches `/rename` unavailable after the first rename.
            r_src = f"patch_runtime.{database}.rt_patch_1"
            r_mid = f"patch_runtime.{database}.rt_patch_2"
            r_dst = f"patch_runtime.{database}.rt_patch_3"
            session.sql(f"CREATE TABLE {r_src} (id INT) USING delta")
            session.sql(f"INSERT INTO {r_src} VALUES (20)")
            session.sql(f"ALTER TABLE {r_src} RENAME TO {database}.rt_patch_2").collect()
            session.sql(f"ALTER TABLE {r_mid} RENAME TO {database}.rt_patch_3").collect()
            assert _rows(session, f"SELECT id FROM {r_dst}") == [(20,)]
            rt_reqs = proxy.records("patch_runtime")
            assert sum(1 for r in rt_reqs if r.rel_path.startswith("/delta/v1/config")) == 1
            assert sum(1 for r in rt_reqs if r.method == "POST" and r.rel_path.endswith("/rename")) == 1
            assert sum(1 for r in rt_reqs if r.method == "PATCH" and r.rel_path.startswith("/tables/")) == 2
    finally:
        proxy.close()


@pytest.mark.parametrize(
    "endpoints",
    [
        pytest.param((), id="empty"),
        pytest.param(("GET /v1/future-operation",), id="unrecognized"),
        pytest.param(("GET /v1/temporary-path-credentials",), id="partial"),
    ],
)
def test_delta_config_limited_endpoints_are_catalog_specific(
    spark: SparkSession,
    unity_rest_url: str,
    unity_storage_root: Path,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    endpoints: tuple[str, ...],
) -> None:
    """A limited V1 config cannot authorize other endpoints or bootstrapping a missing log."""
    _require_v1(unity_uses_delta_api)
    lower = f"cfg_{uuid.uuid4().hex[:8]}"
    upper = lower.upper()
    unity_fault_proxy.reset()
    unity_fault_proxy.add_rule(
        FaultRule(
            route_tag="main",
            method="GET",
            path_predicate=lambda p: p.startswith("/delta/v1/config") and lower in p,
            action="respond",
            status=200,
            body=json.dumps({"protocol-version": "1.0", "endpoints": endpoints}).encode(),
            remaining=None,
        )
    )
    created = []
    try:
        for index, catalog in enumerate((lower, upper)):
            create_uc_catalog(unity_rest_url, catalog, unity_storage_root / f"{catalog}_{index}")
            created.append(catalog)
            create_uc_schema(unity_rest_url, catalog, "db")
        path, table_id = seed_delta_v1_table_with_rows(unity_rest_url, lower, "db", "src", {"id": [42], "val": ["x"]})
        with pytest.raises(Exception, match=r"(?i)not support|does not support"):
            spark.sql(f"ALTER TABLE {lower}.db.src RENAME TO {lower}.db.dst").collect()
        assert _unity_table_info(unity_rest_url, f"{lower}.db.src")["table_id"] == table_id

        # A missing log on an existing V1 table must never be replaced by an empty version zero.
        shutil.rmtree(path / "_delta_log")
        with pytest.raises(Exception, match="Delta log not found at"):
            spark.sql(f"SELECT id FROM {lower}.db.src VERSION AS OF 0").collect()
        assert not (path / "_delta_log").exists()
        records = unity_fault_proxy.records("main")
        assert not any(r.rel_path.startswith("/delta/v1/catalogs/") for r in records)
        assert sum(r.rel_path.startswith("/delta/v1/config") for r in records) == 1

        # UC OSS accepts distinct catalogs whose names differ only in case.
        spark.sql(f"CREATE TABLE {upper}.db.src USING delta AS SELECT 7 AS id")
        spark.sql(f"ALTER TABLE {upper}.db.src RENAME TO {upper}.db.dst").collect()
        assert _rows(spark, f"SELECT id FROM {upper}.db.dst") == [(7,)]
        assert sum(r.rel_path.startswith("/delta/v1/config") for r in unity_fault_proxy.records("main")) == 2
    finally:
        unity_fault_proxy.reset()
        for catalog in created:
            delete_uc_catalog(unity_rest_url, catalog)


@pytest.mark.parametrize("same_table_id", [True, False], ids=["registered", "different-id"])
def test_delta_create_recovery_without_load_table(
    spark: SparkSession,
    unity_rest_url: str,
    unity_storage_root: Path,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    same_table_id: bool,  # noqa: FBT001
) -> None:
    """After a lost create response, confirm the staging ID through the table API when V1 omits load."""
    _require_v1(unity_uses_delta_api)
    catalog = f"recover_{uuid.uuid4().hex[:8]}"
    table = f"{catalog}.db.events"
    config = {
        "protocol-version": "1.0",
        "endpoints": [
            "POST /v1/catalogs/{catalog}/schemas/{schema}/staging-tables",
            "POST /v1/catalogs/{catalog}/schemas/{schema}/tables",
        ],
    }

    def table_response(_req, status, headers, body):
        if status == 200 and not same_table_id:
            body = json.dumps({**json.loads(body), "table_id": str(uuid.uuid4())}).encode()
        return status, headers, body

    unity_fault_proxy.reset()
    create_uc_catalog(unity_rest_url, catalog, unity_storage_root / catalog)
    try:
        create_uc_schema(unity_rest_url, catalog, "db")
        unity_fault_proxy.add_rule(
            FaultRule(
                "main",
                "GET",
                lambda p: p.startswith("/delta/v1/config"),
                "respond",
                status=200,
                body=json.dumps(config).encode(),
            )
        )
        unity_fault_proxy.add_rule(
            FaultRule(
                "main",
                "POST",
                lambda p: p.startswith("/delta/v1/") and p.endswith("/tables"),
                "forward_then_respond",
                status=500,
            )
        )
        unity_fault_proxy.add_rule(
            FaultRule(
                "main",
                "GET",
                lambda p: p.startswith("/tables/"),
                "response_transform",
                response_transform=table_response,
                remaining=None,
            )
        )
        create = f"CREATE TABLE {table} USING delta AS SELECT 81 AS id"
        if same_table_id:
            spark.sql(create).collect()
        else:
            with pytest.raises(Exception, match="Failed to create table"):
                spark.sql(create).collect()
        records = unity_fault_proxy.records("main")
        assert [r.status for r in records if r.method == "POST" and r.rel_path.endswith("/tables")] == [500]
        assert not any(r.method == "GET" and r.rel_path.startswith("/delta/v1/catalogs/") for r in records)
        assert sum(r.method == "GET" and r.rel_path.startswith("/tables/") and r.status == 200 for r in records) == 1
        info = _unity_table_info(unity_rest_url, table)
        location = _location_to_path(info["storage_location"])
        (metadata,) = _actions(_delta_commit_actions(location, 0), "metaData")
        assert metadata["configuration"]["io.unitycatalog.tableId"] == info["table_id"]
    finally:
        unity_fault_proxy.reset()
        delete_uc_catalog(unity_rest_url, catalog)
