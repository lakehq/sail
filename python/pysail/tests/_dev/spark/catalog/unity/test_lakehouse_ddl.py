# SPDX-License-Identifier: Apache-2.0

"""DDL on managed Delta and external lakehouse registrations in Unity."""

import json

import pytest

from pysail.testing._dev.spark.ddl import exercise_lakehouse_alter
from pysail.testing.spark.session import spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.catalog.unity.conftest import (
    _assert_published_unity_commit,
    _delta_api_table,
    _location_to_path,
    _rows,
    _table_location,
    _unique_database,
    _unity_delta_commit_info,
    _unity_table_info,
)
from pysail.tests._dev.spark.delta.utils import _effective, _tree


def test_unity_managed_delta_ddl(spark, unity_rest_url):
    database = _unique_database("managed_ddl")
    table = f"{database}.t"
    spark.sql(f"CREATE SCHEMA {database}")
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, value STRING, part STRING) USING delta PARTITIONED BY (part) "
            "TBLPROPERTIES ('delta.enableTypeWidening'='true')"
        )
        exercise_lakehouse_alter(spark, table)
        info = _unity_table_info(unity_rest_url, table)
        assert next(c["type_name"] for c in info["columns"] if c["name"] == "id") == "LONG"
        assert "custom" not in info["properties"]
        # Hide the last published commit: ALTER must read the ratified catalog state.
        location = _location_to_path(_table_location(spark, table))
        published = sorted((location / "_delta_log").glob("[0-9]*.json"))[-1]
        version = int(published.stem)
        assert _unity_delta_commit_info(unity_rest_url, table, version)
        published.unlink()
        assert [tuple(r) for r in spark.sql(f"SHOW TBLPROPERTIES {table} ('delta.enableTypeWidening')").collect()] == [
            ("delta.enableTypeWidening", "true")
        ]
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('after-unpublished'='true')")
        assert _unity_delta_commit_info(unity_rest_url, table, version + 1)
        info = _unity_table_info(unity_rest_url, table)
        assert info["properties"]["after-unpublished"] == "true"
        assert [tuple(r) for r in spark.sql(f"SHOW TBLPROPERTIES {table} ('after-unpublished')").collect()] == [
            ("after-unpublished", "true")
        ]
        assert spark.table(table).count() == 3
        with pytest.raises(Exception, match="coordination properties"):
            spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES ('io.unitycatalog.tableId')")
        assert json.loads(next(c["type_json"] for c in info["columns"] if c["name"] == "id"))["type"] == "long"
    finally:
        spark.sql(f"DROP SCHEMA {database} CASCADE")


@pytest.mark.parametrize("fmt", ["delta"])
def test_unity_external_lakehouse_ddl(spark, unity_rest_url, unity_uses_delta_api, unity_storage_root, fmt):
    database = _unique_database(f"external_ddl_{fmt}")
    table = f"{database}.t"
    location = (unity_storage_root / database).as_uri()
    properties = "'format-version'='3'" if fmt == "iceberg" else "'delta.enableTypeWidening'='true'"
    spark.sql(f"CREATE SCHEMA {database}")
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, value STRING, part STRING) USING {fmt} "
            f"PARTITIONED BY (part) LOCATION '{location}' TBLPROPERTIES ({properties})"
        )
        exercise_lakehouse_alter(spark, table)
        if fmt == "delta" and unity_uses_delta_api:
            info = _unity_table_info(unity_rest_url, table)
            assert info["table_type"] == "EXTERNAL"
            assert next(c["type_name"] for c in info["columns"] if c["name"] == "id") == "LONG"
            assert "custom" not in info["properties"]
            state = _delta_api_table(unity_rest_url, table)
            assert state["metadata"]["table-type"] == "EXTERNAL"
            assert state["metadata"]["last-commit-version"] is not None
            assert state["metadata"]["last-commit-timestamp-ms"] is not None
        spark.sql(f"DROP TABLE {table}")
        spark.sql(f"CREATE TABLE {table} USING {fmt} LOCATION '{location}'")
        assert spark.table(table).count() == 3
        assert spark.table(table).schema["id"].dataType.simpleString() == "bigint"
    finally:
        spark.sql(f"DROP SCHEMA {database} CASCADE")


def test_unity_external_delta_alter_sync_and_rejections(
    spark,
    unity_rest_url,
    unity_uses_delta_api,
    unity_storage_root,
    database,
):
    """External Delta ALTER/COMMENT/CLUSTER BY/constraints sync to UC /delta/v1 when supported,
    stay Delta-log-authoritative on legacy servers, and reject unsupported operations cleanly."""
    table = f"{database}.ext_alter"
    location = escape_sql_string_literal(str(unity_storage_root / database / "ext_alter"))
    spark.sql(f"CREATE TABLE {table} (id INT, name STRING) USING delta LOCATION '{location}'")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a')")  # noqa: S608

    # ADD COLUMNS + column comment + table comment + TBLPROPERTIES + CHECK constraint
    spark.sql(f"ALTER TABLE {table} ADD COLUMNS (note STRING COMMENT 'col note')")
    spark.sql(f"COMMENT ON TABLE {table} IS 'external delta table'")
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('custom.owner' = 'team-a')")
    spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT id_pos CHECK (id > 0)")

    if unity_uses_delta_api:
        info = _unity_table_info(unity_rest_url, table)
        assert info["comment"] == "external delta table"
        assert [c["name"] for c in sorted(info["columns"], key=lambda c: c["position"])] == ["id", "name", "note"]
        assert next(c["comment"] for c in info["columns"] if c["name"] == "note") == "col note"
        assert info["properties"]["custom.owner"] == "team-a"
        assert info["properties"]["delta.constraints.id_pos"] == "id > 0"

    # Drop the CHECK constraint before renaming/dropping columns (Delta disallows column
    # rename/drop while CHECK constraints exist), then enable column mapping and evolve schema.
    spark.sql(f"ALTER TABLE {table} DROP CONSTRAINT id_pos")
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
    spark.sql(f"ALTER TABLE {table} RENAME COLUMN name TO full_name")
    spark.sql(f"ALTER TABLE {table} DROP COLUMN note")
    spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES ('custom.owner')")
    spark.sql(f"COMMENT ON TABLE {table} IS NULL")
    spark.sql(f"ALTER TABLE {table} CLUSTER BY (id)")

    assert spark.table(table).columns == ["id", "full_name"]
    assert _rows(spark, f"SELECT id, full_name FROM {table} ORDER BY id") == [(1, "a")]  # noqa: S608

    if unity_uses_delta_api:
        info = _unity_table_info(unity_rest_url, table)
        assert info.get("comment") in (None, "")
        assert [c["name"] for c in sorted(info["columns"], key=lambda c: c["position"])] == ["id", "full_name"]
        assert "custom.owner" not in info["properties"]
        assert "delta.constraints.id_pos" not in info["properties"]
        assert info["properties"]["delta.columnMapping.mode"] == "name"
        assert info["properties"]["delta.feature.clustering"] == "supported"
        assert "clusteringColumns" in info["properties"]

    # SET LOCATION is rejected upfront without mutating catalog location.
    before_loc = _unity_table_info(unity_rest_url, table)["storage_location"]
    alt_location = escape_sql_string_literal(str(unity_storage_root / database / "ext_alter_moved"))
    with pytest.raises(Exception, match=r"SET LOCATION"):
        spark.sql(f"ALTER TABLE {table} SET LOCATION '{alt_location}'").collect()
    assert _unity_table_info(unity_rest_url, table)["storage_location"] == before_loc

    # Non-Delta external table ALTER TABLE operations fail explicitly instead of silently no-oping.
    pq_table = f"{database}.ext_parquet"
    pq_location = escape_sql_string_literal(str(unity_storage_root / database / "ext_parquet"))
    spark.sql(f"CREATE TABLE {pq_table} (id INT, val STRING) USING parquet LOCATION '{pq_location}'")
    pq_before = _unity_table_info(unity_rest_url, pq_table)
    with pytest.raises(Exception, match=r"non-Delta"):
        spark.sql(f"ALTER TABLE {pq_table} SET TBLPROPERTIES ('k' = 'v')").collect()
    with pytest.raises(Exception, match=r"non-Delta"):
        spark.sql(f"ALTER TABLE {pq_table} ADD COLUMNS (extra STRING)").collect()
    with pytest.raises(Exception, match=r"SET LOCATION"):
        spark.sql(f"ALTER TABLE {pq_table} SET LOCATION '{alt_location}'").collect()
    assert _unity_table_info(unity_rest_url, pq_table) == pq_before


def test_unity_external_delta_managed_only_v1_fallback_and_genuine_error(
    unity_fault_proxy,
    unity_uses_delta_api,
    unity_storage_root,
):
    """On a managed-only /delta/v1 server (returning a managed-only 400 requiring add-commit),
    external Delta ALTER commits to _delta_log and caches the capability gap; genuine 403
    permission errors surface cleanly."""
    if not unity_uses_delta_api:
        pytest.skip("Requires Unity Catalog server with /delta/v1")

    from pysail.testing._dev.containers.unity_defaults import DEFAULT_CATALOG
    from pysail.testing.spark.session import spark_connect_server
    from pysail.tests._dev.spark.catalog.unity._fault_proxy import FaultRule, delta_error_bytes

    route_tag = _unique_database("ext_fault")
    catalog_config = (
        f'[{{name="sail", type="unity", uri="{unity_fault_proxy.url_for(route_tag)}", '
        f'default_catalog="{DEFAULT_CATALOG}"}}]'
    )
    unity_fault_proxy.reset()
    with (
        spark_connect_server(
            envs={
                "SAIL_CATALOG__LIST": catalog_config,
                "UNITY_ALLOW_HTTP_URL": "true",
            },
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        database = _unique_database("ext_managed_only")
        table = f"{database}.t"
        location = escape_sql_string_literal(str(unity_storage_root / database / "t"))
        spark.sql(f"CREATE SCHEMA {database}")
        try:
            spark.sql(f"CREATE TABLE {table} (id INT) USING delta LOCATION '{location}'")
            spark.sql(f"INSERT INTO {table} VALUES (1)")  # noqa: S608

            post_rel_path = f"/delta/v1/catalogs/{DEFAULT_CATALOG}/schemas/{database}/tables/t"

            # 1. Simulate genuine 403 permission denials on /delta/v1 updateTable (including a
            # per-table denial naming UPDATE_DELTA_METADATA): both must surface errors and must
            # not latch external sync off.
            for idx, msg in enumerate(
                (
                    "User lacks MODIFY permission on table",
                    "Principal alice lacks UPDATE_DELTA_METADATA permission on table",
                )
            ):
                unity_fault_proxy.add_rule(
                    FaultRule(
                        route_tag=route_tag,
                        method="POST",
                        path_predicate=lambda p: p == post_rel_path,
                        action="respond",
                        status=403,
                        body=delta_error_bytes("PermissionDeniedException", 403, msg),
                        remaining=1,
                    )
                )
                with pytest.raises(Exception, match=r"Delta log commit succeeded.*Unity Catalog"):
                    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('denied.k' = 'v{idx}')").collect()

            # A format error after table replacement must leave external sync enabled.
            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag=route_tag,
                    method="POST",
                    path_predicate=lambda p: p == post_rel_path,
                    action="respond",
                    status=400,
                    body=delta_error_bytes("UnsupportedTableFormatException", 400, "Table is not a Delta table: t"),
                )
            )
            with pytest.raises(Exception, match="Table is not a Delta table"):
                spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('replaced' = 'true')").collect()

            # 2. Simulate managed-only /delta/v1 (requiring add-commit): must succeed as
            # Delta-log-only and latch per-catalog so the second ALTER does not resend POST.
            post_hits = []
            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag=route_tag,
                    method="POST",
                    path_predicate=lambda p: p == post_rel_path,
                    action="respond",
                    status=400,
                    body=delta_error_bytes(
                        "InvalidParameterValueException",
                        400,
                        "At least one of 'add-commit' or 'set-latest-backfilled-version' is required.",
                    ),
                    request_callback=lambda req: post_hits.append(req),
                    remaining=None,
                )
            )
            spark.sql(f"ALTER TABLE {table} ADD COLUMNS (extra STRING)")
            spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('log.only' = 'true')")

            assert len(post_hits) == 1
            assert spark.table(table).columns == ["id", "extra"]
            props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
            assert props["log.only"] == "true"
        finally:
            unity_fault_proxy.reset()
            spark.sql(f"DROP SCHEMA IF EXISTS {database} CASCADE")


@pytest.mark.parametrize("kind", ["MANAGED", "EXTERNAL"])
def test_unity_delta_noop_alter_succeeds(spark, unity_storage_root, database, kind):
    """True no-op Delta ALTER TABLE statements succeed without creating commits or falling back
    to the non-Delta Unity Catalog alter_table error."""
    table = f"{database}.noop_alter"
    location = ""
    if kind == "EXTERNAL":
        location = f"LOCATION '{escape_sql_string_literal(str(unity_storage_root / database / 'noop_alter'))}'"
    spark.sql(f"CREATE TABLE {table} (id INT, val STRING) USING delta {location}")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a')")  # noqa: S608

    def latest_version() -> int:
        return max(r.version for r in spark.sql(f"DESCRIBE HISTORY {table}").collect())

    v_before = latest_version()
    spark.sql(f"ALTER TABLE {table} CLUSTER BY NONE")
    spark.sql(f"ALTER TABLE {table} ALTER COLUMN id TYPE INT")
    spark.sql(f"ALTER TABLE {table} ALTER COLUMN val DROP DEFAULT")
    assert latest_version() == v_before

    # Setting a default commits once; re-setting the identical default is a no-op.
    spark.sql(f"ALTER TABLE {table} ALTER COLUMN val SET DEFAULT 'x'")
    v_with_default = latest_version()
    assert v_with_default == v_before + 1
    spark.sql(f"ALTER TABLE {table} ALTER COLUMN val SET DEFAULT 'x'")
    assert latest_version() == v_with_default
    assert _rows(spark, f"SELECT id, val FROM {table}") == [(1, "a")]  # noqa: S608


def test_unity_preview_delta_alter_without_table_id(
    unity_fault_proxy,
    unity_storage_root,
):
    """Filesystem-committed Delta ALTER TABLE succeeds on Preview / legacy Unity-compatible
    endpoints even when GET /tables/{full_name} omits table_id."""
    from pysail.testing._dev.containers.unity_defaults import DEFAULT_CATALOG
    from pysail.testing.spark.session import spark_connect_server
    from pysail.tests._dev.spark.catalog.unity._fault_proxy import FaultRule

    route_tag = _unique_database("preview_no_id")
    catalog_config = (
        f'[{{name="sail", type="unity", uri="{unity_fault_proxy.url_for(route_tag)}", '
        f'default_catalog="{DEFAULT_CATALOG}"}}]'
    )
    unity_fault_proxy.reset()
    with (
        spark_connect_server(
            envs={
                "SAIL_CATALOG__LIST": catalog_config,
                "UNITY_ALLOW_HTTP_URL": "true",
            },
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        database = _unique_database("no_table_id")
        table = f"{database}.t"
        location = escape_sql_string_literal(str(unity_storage_root / database / "t"))
        spark.sql(f"CREATE SCHEMA {database}")
        try:
            # Force legacy / Preview mode (server has no /delta/v1 endpoints).
            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag=route_tag,
                    method="GET",
                    path_predicate=lambda p: p.startswith("/delta/v1/"),
                    action="respond",
                    status=404,
                    body=b'{"error_code":"NOT_FOUND","message":"no delta v1"}',
                    remaining=None,
                )
            )
            spark.sql(f"CREATE TABLE {table} (id INT, val STRING) USING delta LOCATION '{location}'")
            spark.sql(f"INSERT INTO {table} VALUES (1, 'a')")  # noqa: S608

            def strip_table_id(_req, status, headers, body):
                if status == 200:
                    payload = json.loads(body.decode("utf-8"))
                    payload.pop("table_id", None)
                    body = json.dumps(payload).encode("utf-8")
                return status, headers, body

            full_table_path = f"/tables/{DEFAULT_CATALOG}.{database}.t"
            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag=route_tag,
                    method="GET",
                    path_predicate=lambda p: p == full_table_path,
                    action="response_transform",
                    response_transform=strip_table_id,
                    remaining=None,
                )
            )

            spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('custom.k' = 'v1')")
            spark.sql(f"ALTER TABLE {table} ADD COLUMNS (extra STRING)")

            assert spark.table(table).columns == ["id", "val", "extra"]
            props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
            assert props["custom.k"] == "v1"
        finally:
            unity_fault_proxy.reset()
            spark.sql(f"DROP SCHEMA IF EXISTS {database} CASCADE")


def test_unity_classic_managed_delta_managed_only_v1_fallback(
    unity_rest_url,
    unity_fault_proxy,
    unity_uses_delta_api,
    unity_storage_root,
):
    """A classic non-catalog-managed MANAGED Delta table skips /delta/v1 metadata-only sync
    cleanly (Delta-log-only, 0 POSTs) on both UC OSS v0.8.0 and managed-only /delta/v1 servers
    without latching external table sync off for the catalog."""
    if not unity_uses_delta_api:
        pytest.skip("Requires Unity Catalog server with /delta/v1")

    from pysail.testing._dev.containers.unity_defaults import DEFAULT_CATALOG
    from pysail.testing.spark.session import spark_connect_server
    from pysail.tests._dev.spark.catalog.unity._fault_proxy import FaultRule, delta_error_bytes

    setup_tag = _unique_database("classic_setup")
    classic_tag = _unique_database("classic_mgr")
    catalog_config = (
        "["
        f'{{name="sail", type="unity", uri="{unity_fault_proxy.url_for(setup_tag)}", '
        f'default_catalog="{DEFAULT_CATALOG}"}}, '
        f'{{name="classic_mgr", type="unity", uri="{unity_fault_proxy.url_for(classic_tag)}", '
        f'default_catalog="{DEFAULT_CATALOG}"}}'
        "]"
    )
    unity_fault_proxy.reset()
    with (
        spark_connect_server(
            envs={
                "SAIL_CATALOG__LIST": catalog_config,
                "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                "UNITY_ALLOW_HTTP_URL": "true",
            },
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        database = _unique_database("classic_managed")
        table = f"{database}.t"
        ext_table = f"{database}.ext_t"
        location = escape_sql_string_literal(str(unity_storage_root / database / "t"))
        ext_location = escape_sql_string_literal(str(unity_storage_root / database / "ext_t"))
        spark.sql(f"CREATE SCHEMA {database}")
        try:
            spark.sql(f"CREATE TABLE {table} (id INT, name STRING) USING delta LOCATION '{location}'")
            spark.sql(f"CREATE TABLE {ext_table} (id INT, name STRING) USING delta LOCATION '{ext_location}'")

            def as_classic_managed(_req, status, headers, body):
                if status == 200:
                    payload = json.loads(body.decode("utf-8"))
                    if "table_type" in payload:
                        payload["table_type"] = "MANAGED"
                    if "metadata" in payload and isinstance(payload["metadata"], dict):
                        payload["metadata"]["table-type"] = "MANAGED"
                    body = json.dumps(payload).encode("utf-8")
                return status, headers, body

            classic_full_path = f"/tables/{DEFAULT_CATALOG}.{database}.t"
            post_rel_path = f"/delta/v1/catalogs/{DEFAULT_CATALOG}/schemas/{database}/tables/t"
            post_hits = []
            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag=classic_tag,
                    method="GET",
                    path_predicate=lambda p: p in {classic_full_path, post_rel_path},
                    action="response_transform",
                    response_transform=as_classic_managed,
                    remaining=None,
                )
            )
            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag=classic_tag,
                    method="POST",
                    path_predicate=lambda p: p == post_rel_path,
                    action="respond",
                    status=400,
                    body=delta_error_bytes(
                        "InvalidParameterValueException",
                        400,
                        "At least one of 'add-commit' or 'set-latest-backfilled-version' is required.",
                    ),
                    request_callback=lambda req: post_hits.append(req),
                    remaining=None,
                )
            )

            spark.sql(f"ALTER TABLE classic_mgr.{table} SET TBLPROPERTIES ('custom.k' = 'v1')")
            spark.sql(f"ALTER TABLE classic_mgr.{table} ADD COLUMNS (extra STRING)")

            assert len(post_hits) == 0
            assert spark.table(f"classic_mgr.{table}").columns == ["id", "name", "extra"]
            props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES classic_mgr.{table}").collect()}
            assert props["custom.k"] == "v1"

            # External table sync on the same catalog must remain active (not latched off).
            spark.sql(f"ALTER TABLE classic_mgr.{ext_table} SET TBLPROPERTIES ('ext.synced' = 'yes')")
            ext_info = _unity_table_info(unity_rest_url, ext_table)
            assert ext_info["properties"]["ext.synced"] == "yes"
        finally:
            unity_fault_proxy.reset()
            spark.sql(f"DROP SCHEMA IF EXISTS {database} CASCADE")


def test_unity_native_iceberg_create_rejected_before_storage(spark, unity_storage_root):
    database = _unique_database("unsupported_iceberg_ddl")
    location = unity_storage_root / database
    spark.sql(f"CREATE SCHEMA {database}")
    try:
        with pytest.raises(Exception, match="Iceberg REST"):
            spark.sql(f"CREATE TABLE {database}.t (id INT) USING iceberg LOCATION '{location.as_uri()}'")
        assert not location.exists()
    finally:
        spark.sql(f"DROP SCHEMA {database} CASCADE")


def test_iceberg_stats_on_unity_delta(spark, unity_rest_url):
    database = "stats_catalog"
    table = f"{database}.items"
    spark.sql(f"CREATE SCHEMA {database}")
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
        before = _unity_table_info(unity_rest_url, table)
        for procedure in ("compute_table_stats", "compute_partition_stats"):
            with pytest.raises(Exception, match=r"(?i)(iceberg|procedure|format)"):
                spark.sql(f"CALL system.{procedure}('{table}')").collect()
        assert _unity_table_info(unity_rest_url, table) == before
    finally:
        spark.sql(f"DROP SCHEMA IF EXISTS {database} CASCADE")


def test_snapshot_procedures_reject_delta_table(spark, unity_rest_url):
    database = "unity_snapshot_procedures"
    table = f"{database}.items"
    spark.sql(f"CREATE SCHEMA {database}")
    try:
        spark.sql(f"CREATE TABLE {table} (id BIGINT) USING delta")
        before = _unity_table_info(unity_rest_url, table)
        for name, argument in [("cherrypick_snapshot", "1"), ("publish_changes", "'audit'")]:
            with pytest.raises(Exception, match=r"cannot target table.*format 'delta'"):
                spark.sql(f"CALL system.{name}('{table}', {argument})").collect()
        assert _unity_table_info(unity_rest_url, table) == before
    finally:
        spark.sql(f"DROP SCHEMA {database} CASCADE")


@pytest.mark.parametrize("kind", ["MANAGED", "EXTERNAL"])
def test_unity_show_delta_partitions(spark, remote, unity_rest_url, unity_storage_root, database, kind):
    table = f"{database}.partitions"
    location = ""
    if kind == "EXTERNAL":
        location = f"LOCATION '{escape_sql_string_literal(str(unity_storage_root / database / 'partitions'))}'"
    spark.sql(f"CREATE TABLE {table} (id INT, p INT, k STRING) USING delta PARTITIONED BY (p, k) {location}")
    spark.sql(f"INSERT INTO {table} VALUES (1,1,'a/b'), (2,2,NULL)")  # noqa: S608
    spark.sql(f"INSERT INTO {table} VALUES (3,1,'a/b'), (4,3,'x')")  # noqa: S608
    info = _unity_table_info(unity_rest_url, table)
    assert info["table_type"] == kind
    path = _location_to_path(info["storage_location"])
    if kind == "MANAGED":
        # The ratified commit is available through the catalog before JSON publication.
        _assert_published_unity_commit(unity_rest_url, table, path, 2)
        (path / "_delta_log" / f"{2:020}.json").unlink()
    with spark_session_factory(remote) as sessions:
        fresh = sessions.create()
        result = fresh.sql(f"SHOW PARTITIONS {table}")
        assert result.schema.simpleString() == "struct<p:int,k:string>"
        assert result.orderBy("p").collect() == [(1, "a/b"), (2, None), (3, "x")]
        assert _rows(fresh, f"SHOW PARTITIONS {table} PARTITION (k=NULL)") == [(2, None)]
        assert _rows(fresh, f"SHOW PARTITIONS {table} PARTITION (p=3)") == [(3, "x")]


def test_unity_managed_delta_replace_omitted_comments(spark, unity_rest_url, unity_uses_delta_api, database):
    table = f"{database}.orders"
    spark.sql(f"CREATE TABLE {table} (id INT COMMENT 'identifier', p INT) USING delta COMMENT 'orders'")
    spark.sql(f"INSERT INTO {table} VALUES (1,2)")  # noqa: S608
    info = _unity_table_info(unity_rest_url, table)
    path = _location_to_path(info["storage_location"])
    before = _tree(path)
    replace = f"CREATE OR REPLACE TABLE {table} (id BIGINT, p INT) USING delta"
    with pytest.raises(Exception, match="DELTA_NON_BOOLEAN_CHECK_CONSTRAINT"):
        spark.sql(f"{replace} TBLPROPERTIES ('delta.constraints.c'='id+1')").collect()
    with pytest.raises(Exception, match="DELTA_CANNOT_MODIFY_TABLE_PROPERTY"):
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.inCommitTimestampEnablementVersion'='9')").collect()
    assert _tree(path) == before
    assert _unity_table_info(unity_rest_url, table) == info
    assert spark.table(table).collect() == [(1, 2)]

    spark.sql(replace)
    _assert_published_unity_commit(unity_rest_url, table, path, 2)
    metadata = _effective(path, "metaData")
    assert metadata["description"] == "orders"
    assert json.loads(metadata["schemaString"])["fields"][0]["metadata"]["comment"] == "identifier"
    assert spark.table(table).collect() == []
    replaced = _unity_table_info(unity_rest_url, table)
    assert replaced["table_id"] == info["table_id"]
    if unity_uses_delta_api:
        assert replaced["comment"] == "orders"
        state = _delta_api_table(unity_rest_url, table)
        assert state["latest-table-version"] == 2
        assert state["metadata"]["columns"]["fields"][0]["metadata"]["comment"] == "identifier"


def test_unity_managed_delta_cdf_partition_changes(spark, unity_rest_url, database):
    table = f"{database}.changes"
    for column in ["a", "b", "a"]:
        spark.sql(
            f"CREATE OR REPLACE TABLE {table} (a INT, b INT) USING delta PARTITIONED BY ({column}) "
            "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
        )
    path = _location_to_path(_unity_table_info(unity_rest_url, table)["storage_location"])
    _assert_published_unity_commit(unity_rest_url, table, path, 2)
    with pytest.raises(Exception, match="incompatible partition schema at version 1"):
        spark.sql(f"SELECT * FROM table_changes('{table}', 0, 2)").collect()  # noqa: S608
    assert _rows(spark, f"SELECT * FROM table_changes('{table}', 2, 2)") == []  # noqa: S608

    # Start exactly at the replacement commit. Its inferred deletes still
    # depend on the previous version's partition layout in the managed log.
    spark.sql(f"INSERT INTO {table} VALUES (22, 33)")  # noqa: S608
    spark.sql(
        f"CREATE OR REPLACE TABLE {table} (a INT, b INT) USING delta PARTITIONED BY (b) "
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    _assert_published_unity_commit(unity_rest_url, table, path, 4)
    with pytest.raises(Exception, match="incompatible partition schema at version 3"):
        spark.sql(f"SELECT * FROM table_changes('{table}', 4, 4)").collect()  # noqa: S608
    assert spark.table(table).collect() == []


def test_unity_external_delta_register_nested_order(spark, unity_rest_url, unity_storage_root, database):
    table = f"{database}.ordered"
    path = unity_storage_root / database / "ordered"
    location = escape_sql_string_literal(str(path))
    schema = "id INT, s STRUCT<a:INT,b:INT>"
    spark.createDataFrame([(1, (2, 3))], schema).write.format("delta").save(str(path))
    before = _tree(path)
    with pytest.raises(Exception, match="DELTA_CREATE_TABLE_SCHEME_MISMATCH"):
        spark.sql(f"CREATE TABLE {table} (id INT, s STRUCT<b:INT,a:INT>) USING delta LOCATION '{location}'").collect()
    assert not spark.catalog.tableExists(table)
    assert _tree(path) == before
    spark.sql(f"CREATE TABLE {table} ({schema}) USING delta LOCATION '{location}'")
    assert _unity_table_info(unity_rest_url, table)["table_type"] == "EXTERNAL"
    assert spark.table(table).collect() == [(1, (2, 3))]


def test_unity_managed_delta_drop_clustered_struct(spark, unity_rest_url, database):
    table = f"{database}.clustered"
    spark.sql(
        f"CREATE TABLE {table} (id INT, s STRUCT<a:INT,b:INT>) USING delta CLUSTER BY (s.a) "
        "TBLPROPERTIES ('delta.columnMapping.mode'='name')"
    )
    info = _unity_table_info(unity_rest_url, table)
    path = _location_to_path(info["storage_location"])
    before = _tree(path)
    with pytest.raises(Exception, match=r"DELTA_UNSUPPORTED_DROP_CLUSTERING_COLUMN.*s\.a"):
        spark.sql(f"ALTER TABLE {table} DROP COLUMNS (s)").collect()
    assert _tree(path) == before
    assert _unity_table_info(unity_rest_url, table) == info
    spark.sql(f"ALTER TABLE {table} CLUSTER BY NONE")
    spark.sql(f"ALTER TABLE {table} DROP COLUMNS (s)")
    assert spark.table(table).columns == ["id"]
    assert [col["name"] for col in _unity_table_info(unity_rest_url, table)["columns"]] == ["id"]


@pytest.mark.parametrize("kind", ["MANAGED", "EXTERNAL"])
def test_unity_delta_table_rename(
    spark,
    unity_rest_url,
    unity_storage_root,
    unity_uses_delta_api,
    database,
    kind,
):
    source = f"{database}.rename_src_{kind.lower()}"
    target = f"{database}.rename_dst_{kind.lower()}"
    conflict = f"{database}.rename_existing_{kind.lower()}"
    location_sql = ""
    conflict_loc_sql = ""
    if kind == "EXTERNAL":
        src_path = unity_storage_root / database / f"rename_src_{kind.lower()}"
        conflict_path = unity_storage_root / database / f"rename_existing_{kind.lower()}"
        location_sql = f"LOCATION '{escape_sql_string_literal(str(src_path))}'"
        conflict_loc_sql = f"LOCATION '{escape_sql_string_literal(str(conflict_path))}'"

    spark.sql(f"CREATE TABLE {source} (id INT, name STRING) USING delta {location_sql}")
    spark.sql(f"INSERT INTO {source} VALUES (1, 'one'), (2, 'two')")  # noqa: S608
    spark.sql(f"CREATE TABLE {conflict} (id INT) USING delta {conflict_loc_sql}")
    spark.sql(f"INSERT INTO {conflict} VALUES (99)")  # noqa: S608

    before = _unity_table_info(unity_rest_url, source)
    assert before["table_type"] == kind
    assert _rows(spark, f"SELECT id, name FROM {source} ORDER BY id") == [(1, "one"), (2, "two")]  # noqa: S608

    if not unity_uses_delta_api:
        with pytest.raises(Exception, match=r"(?i)Delta REST API|not supported"):
            spark.sql(f"ALTER TABLE {source} RENAME TO {target}").collect()
        assert _unity_table_info(unity_rest_url, source) == before
        assert _rows(spark, f"SELECT id, name FROM {source} ORDER BY id") == [(1, "one"), (2, "two")]  # noqa: S608
        return

    # 1. Conflict failure must preserve both source and existing target intact.
    with pytest.raises(Exception, match=r"(?i)already exists"):
        spark.sql(f"ALTER TABLE {source} RENAME TO {conflict}").collect()
    assert spark.catalog.tableExists(source)
    assert _unity_table_info(unity_rest_url, source)["table_id"] == before["table_id"]
    assert _rows(spark, f"SELECT id, name FROM {source} ORDER BY id") == [(1, "one"), (2, "two")]  # noqa: S608
    assert _rows(spark, f"SELECT id FROM {conflict}") == [(99,)]  # noqa: S608

    # 2. Cross-schema rename must be rejected and leave source intact.
    other_db = _unique_database("rename_other_schema")
    spark.sql(f"CREATE SCHEMA {other_db}")
    try:
        with pytest.raises(Exception, match=r"(?i)same catalog and schema"):
            spark.sql(f"ALTER TABLE {source} RENAME TO {other_db}.moved").collect()
        assert spark.catalog.tableExists(source)
        assert not spark.catalog.tableExists(f"{other_db}.moved")
    finally:
        spark.sql(f"DROP SCHEMA {other_db} CASCADE")

    # 3. Successful rename (unqualified destination name in same schema) preserves identity and data.
    spark.sql(f"ALTER TABLE {source} RENAME TO rename_dst_{kind.lower()}")
    assert not spark.catalog.tableExists(source)
    assert spark.catalog.tableExists(target)
    with pytest.raises(Exception, match=r"(?i)not found|does not exist"):
        spark.table(source).collect()

    after = _unity_table_info(unity_rest_url, target)
    assert after["table_id"] == before["table_id"]
    assert after["storage_location"] == before["storage_location"]
    assert after["table_type"] == kind
    assert _rows(spark, f"SELECT id, name FROM {target} ORDER BY id") == [(1, "one"), (2, "two")]  # noqa: S608

    # 4. Writes and reads continue seamlessly on the renamed table.
    spark.sql(f"INSERT INTO {target} VALUES (3, 'three')")  # noqa: S608
    assert _rows(spark, f"SELECT id, name FROM {target} ORDER BY id") == [  # noqa: S608
        (1, "one"),
        (2, "two"),
        (3, "three"),
    ]

    # 5. Same-name rename is an idempotent no-op.
    spark.sql(f"ALTER TABLE {target} RENAME TO {target}")
    assert _unity_table_info(unity_rest_url, target)["table_id"] == before["table_id"]
    assert _rows(spark, f"SELECT id, name FROM {target} ORDER BY id") == [  # noqa: S608
        (1, "one"),
        (2, "two"),
        (3, "three"),
    ]

    # 6. Retrying against the already-renamed old name fails cleanly and leaves target intact.
    with pytest.raises(Exception, match=r"(?i)not found|does not exist"):
        spark.sql(f"ALTER TABLE {source} RENAME TO {database}.never_created").collect()
    assert not spark.catalog.tableExists(f"{database}.never_created")
    assert spark.catalog.tableExists(target)
    assert _unity_table_info(unity_rest_url, target)["table_id"] == before["table_id"]


def test_unity_rename_rejects_non_delta_table(
    spark,
    unity_rest_url,
    unity_storage_root,
    unity_uses_delta_api,
    database,
):
    if not unity_uses_delta_api:
        pytest.skip("Unity Catalog Delta REST API only")
    table = f"{database}.parquet_src"
    path = unity_storage_root / database / "parquet_src"
    spark.sql(f"CREATE TABLE {table} (id INT) USING parquet LOCATION '{escape_sql_string_literal(str(path))}'")
    before = _unity_table_info(unity_rest_url, table)
    with pytest.raises(Exception, match=r"(?i)Delta"):
        spark.sql(f"ALTER TABLE {table} RENAME TO {database}.parquet_dst").collect()
    assert _unity_table_info(unity_rest_url, table) == before
    assert not spark.catalog.tableExists(f"{database}.parquet_dst")
