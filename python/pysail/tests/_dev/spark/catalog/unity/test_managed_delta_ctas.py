# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""CREATE TABLE AS SELECT and `saveAsTable` that create Unity Catalog managed Delta tables."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING
from urllib.parse import quote

import pytest
import requests
from pyspark.sql.types import IntegerType, StructField, StructType

from pysail.tests._dev.spark.catalog.unity.conftest import (
    _actions,
    _create_unity_managed_delta_table_with_delta_api,
    _delta_api_table,
    _delta_commit_actions,
    _location_to_path,
    _published_versions,
    _qualified_table_name,
    _table_location,
    _unity_column,
    _unity_table_info,
)

if TYPE_CHECKING:
    from pathlib import Path

    from pyspark.sql import DataFrame, SparkSession

FAILING_QUERY = "SELECT id, CASE WHEN id = 3 THEN raise_error('ctas failure') ELSE 'x' END AS name FROM range(5)"


@pytest.fixture(autouse=True)
def _require_delta_api(unity_uses_delta_api: bool) -> None:  # noqa: FBT001
    if not unity_uses_delta_api:
        pytest.skip("only a server with the Delta REST API registers a managed table after its data is written")


def _assert_created_with_data(spark: SparkSession, unity_rest_url: str, table: str, rows: int) -> list[dict]:
    """Asserts that version 0 of the table has the data, and that the catalog registered the
    table at version 0 without any commit made through the catalog."""
    location = _location_to_path(_table_location(spark, table))
    assert _published_versions(location) == [0]
    assert not list((location / "_delta_log" / "_staged_commits").glob("*.json"))
    actions = _delta_commit_actions(location, 0)
    (protocol,) = _actions(actions, "protocol")
    assert "catalogManaged" in protocol["writerFeatures"]
    (metadata,) = _actions(actions, "metaData")
    adds = _actions(actions, "add")
    assert bool(adds) == (rows > 0)
    assert sum(json.loads(add["stats"])["numRecords"] for add in adds) == rows
    (commit_info,) = _actions(actions, "commitInfo")
    assert isinstance(commit_info["inCommitTimestamp"], int)

    info = _unity_table_info(unity_rest_url, table)
    assert info["table_type"] == "MANAGED"
    assert info["table_id"] == metadata["configuration"]["io.unitycatalog.tableId"]
    delta_table = _delta_api_table(unity_rest_url, table)
    assert delta_table["latest-table-version"] == 0, delta_table
    assert not delta_table.get("commits"), delta_table
    return actions


def _assert_not_registered(spark: SparkSession, unity_rest_url: str, table: str) -> None:
    assert not spark.catalog.tableExists(table)
    full_name = _qualified_table_name(table)
    response = requests.get(f"{unity_rest_url}/tables/{quote(full_name, safe='')}", timeout=10)
    assert response.status_code == 404, response.text


def _files_under(root: Path) -> set[Path]:
    return {p for p in root.rglob("*") if p.is_file()}


def _walk_schema_fields(fields: list[dict]) -> list[dict]:
    result: list[dict] = []
    for field in fields:
        result.append(field)
        field_type = field.get("type")
        if isinstance(field_type, dict):
            kind = field_type.get("type")
            if kind == "struct":
                result.extend(_walk_schema_fields(field_type.get("fields") or []))
            elif kind == "array" and isinstance(field_type.get("elementType"), dict):
                elem = field_type["elementType"]
                if elem.get("type") == "struct":
                    result.extend(_walk_schema_fields(elem.get("fields") or []))
            elif kind == "map":
                for side in ("keyType", "valueType"):
                    sub = field_type.get(side)
                    if isinstance(sub, dict) and sub.get("type") == "struct":
                        result.extend(_walk_schema_fields(sub.get("fields") or []))
    return result


def test_ctas_creates_managed_table_with_data_in_version_zero(
    spark: SparkSession, unity_rest_url: str, database: str
) -> None:
    table = f"{database}.t"
    spark.sql(
        f"CREATE TABLE {table} USING delta COMMENT 'events' AS SELECT * FROM VALUES (1, 'one'), (2, 'two') AS t(id, name)"
    )
    assert [tuple(row) for row in spark.sql(f"SELECT id, name FROM {table} ORDER BY id").collect()] == [
        (1, "one"),
        (2, "two"),
    ]
    actions = _assert_created_with_data(spark, unity_rest_url, table, 2)
    (metadata,) = _actions(actions, "metaData")
    assert metadata["description"] == "events"
    assert _unity_table_info(unity_rest_url, table)["comment"] == "events"

    # The table takes commits through the catalog after it is created.
    spark.sql(f"INSERT INTO {table} VALUES (3, 'three')")
    assert _delta_api_table(unity_rest_url, table)["latest-table-version"] == 1
    assert spark.sql(f"SELECT count(*) FROM {table}").collect()[0][0] == 3


def test_ctas_with_row_tracking_registers_the_row_id_high_water_mark(
    spark: SparkSession, unity_rest_url: str, database: str
) -> None:
    table = f"{database}.t"
    spark.sql(
        f"CREATE TABLE {table} USING delta TBLPROPERTIES ('delta.enableRowTracking' = 'true') "
        "AS SELECT * FROM VALUES (1), (2), (3) AS t(id)"
    )
    actions = _assert_created_with_data(spark, unity_rest_url, table, 3)
    domains = {domain["domain"]: domain for domain in _actions(actions, "domainMetadata")}
    high_water_mark = json.loads(domains["delta.rowTracking"]["configuration"])["rowIdHighWaterMark"]
    assert high_water_mark == 2
    assert sorted(add["baseRowId"] for add in _actions(actions, "add"))[0] == 0
    properties = _unity_table_info(unity_rest_url, table)["properties"]
    assert properties["delta.rowTracking.rowIdHighWaterMark"] == str(high_water_mark)


def test_ctas_with_clustering_feature_initializes_empty_clustering_domain(
    spark: SparkSession, unity_rest_url: str, database: str
) -> None:
    table = f"{database}.t"
    spark.sql(
        f"CREATE TABLE {table} USING delta TBLPROPERTIES ('delta.feature.clustering' = 'supported') AS SELECT 1 AS id"
    )
    actions = _assert_created_with_data(spark, unity_rest_url, table, 1)
    (protocol,) = _actions(actions, "protocol")
    assert {"clustering", "domainMetadata"} <= set(protocol["writerFeatures"])
    domains = {domain["domain"]: domain for domain in _actions(actions, "domainMetadata")}
    assert json.loads(domains["delta.clustering"]["configuration"]) == {"clusteringColumns": []}


def test_ctas_without_rows_creates_the_table(spark: SparkSession, unity_rest_url: str, database: str) -> None:
    table = f"{database}.t"
    spark.sql(f"CREATE TABLE {table} USING delta AS SELECT id, 'x' AS name FROM range(0)")
    assert spark.table(table).collect() == []
    assert spark.table(table).columns == ["id", "name"]
    _assert_created_with_data(spark, unity_rest_url, table, 0)


def test_failed_ctas_does_not_register_the_table(spark: SparkSession, unity_rest_url: str, database: str) -> None:
    table = f"{database}.t"
    with pytest.raises(Exception, match="ctas failure"):
        spark.sql(f"CREATE TABLE {table} USING delta AS {FAILING_QUERY}")
    _assert_not_registered(spark, unity_rest_url, table)

    # The statement can be run again, since no table is left behind.
    spark.sql(f"CREATE TABLE {table} USING delta AS SELECT * FROM VALUES (1, 'one') AS t(id, name)")
    assert [tuple(row) for row in spark.sql(f"SELECT id, name FROM {table}").collect()] == [(1, "one")]
    _assert_created_with_data(spark, unity_rest_url, table, 1)


@pytest.mark.parametrize("mode", ["error", "append", "overwrite"])
def test_save_as_table_creates_managed_table_with_data_in_version_zero(
    spark: SparkSession, unity_rest_url: str, database: str, mode: str
) -> None:
    table = f"{database}.t"
    frame = spark.createDataFrame([(1, "one"), (2, "two")], schema="id INT, name STRING")
    frame.write.format("delta").mode(mode).saveAsTable(table)
    assert [tuple(row) for row in spark.table(table).orderBy("id").collect()] == [(1, "one"), (2, "two")]
    _assert_created_with_data(spark, unity_rest_url, table, 2)


def test_failed_save_as_table_does_not_register_the_table(
    spark: SparkSession, unity_rest_url: str, database: str
) -> None:
    table = f"{database}.t"
    frame: DataFrame = spark.sql(FAILING_QUERY)
    with pytest.raises(Exception, match="ctas failure"):
        frame.write.format("delta").saveAsTable(table)
    _assert_not_registered(spark, unity_rest_url, table)

    spark.createDataFrame([(1, "one")], schema="id INT, name STRING").write.format("delta").saveAsTable(table)
    _assert_created_with_data(spark, unity_rest_url, table, 1)


def _register_create_table_during_query(spark: SparkSession, unity_rest_url: str, table: str) -> str:
    """Registers a function that creates the table in the catalog while a query that
    calls it writes the data of the statement, and returns the name of the function."""
    full_name = quote(_qualified_table_name(table), safe="")

    def create_table(value: int) -> int:
        response = requests.get(f"{unity_rest_url}/tables/{full_name}", timeout=10)
        if response.status_code == 404:
            _create_unity_managed_delta_table_with_delta_api(table, unity_rest_url, [_unity_column("id", "LONG", 0)])
        return value

    spark.udf.register("create_table_during_query", create_table, "bigint")
    return "create_table_during_query"


def _assert_concurrently_created(spark: SparkSession, unity_rest_url: str, table: str) -> None:
    """Asserts that the table is the one created during the query, without the data of the statement."""
    assert spark.table(table).collect() == []
    location = _location_to_path(_table_location(spark, table))
    assert _published_versions(location) == [0]
    assert _unity_table_info(unity_rest_url, table)["table_type"] == "MANAGED"


def test_ctas_if_not_exists_does_nothing_when_the_table_is_created_during_the_write(
    spark: SparkSession, unity_rest_url: str, database: str
) -> None:
    table = f"{database}.t"
    function = _register_create_table_during_query(spark, unity_rest_url, table)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} USING delta AS SELECT {function}(id) AS id FROM range(3)")
    _assert_concurrently_created(spark, unity_rest_url, table)


def test_ctas_fails_when_the_table_is_created_during_the_write(
    spark: SparkSession, unity_rest_url: str, database: str
) -> None:
    table = f"{database}.t"
    function = _register_create_table_during_query(spark, unity_rest_url, table)
    # The data is written before the catalog refuses to register the table.
    with pytest.raises(Exception, match=r"(?i)already exists"):
        spark.sql(f"CREATE TABLE {table} USING delta AS SELECT {function}(id) AS id FROM range(3)")
    _assert_concurrently_created(spark, unity_rest_url, table)


@pytest.mark.parametrize(("mode", "error"), [("ignore", None), ("error", "(?i)already exists")])
def test_save_as_table_when_the_table_is_created_during_the_write(
    spark: SparkSession, unity_rest_url: str, database: str, mode: str, error: str | None
) -> None:
    table = f"{database}.t"
    function = _register_create_table_during_query(spark, unity_rest_url, table)
    writer = spark.range(3).selectExpr(f"{function}(id) AS id").write.format("delta").mode(mode)
    if error is None:
        writer.saveAsTable(table)
    else:
        with pytest.raises(Exception, match=error):
            writer.saveAsTable(table)
    _assert_concurrently_created(spark, unity_rest_url, table)


@pytest.mark.parametrize("statement_kind", ["create", "ctas", "dataframe"])
@pytest.mark.parametrize(
    ("alias_key", "bad_value", "expected_error"),
    [
        ("checkpoint_policy", "classic", r"requires the table property delta\.checkpointPolicy=v2"),
        ("enable_in_commit_timestamps", "false", r"requires the table property delta\.enableInCommitTimestamps=true"),
        (
            "checkpoint_write_stats_as_struct",
            "false",
            r"requires the table property delta\.checkpoint\.writeStatsAsStruct=true",
        ),
        (
            "checkpoint_write_stats_as_json",
            "false",
            r"requires the table property delta\.checkpoint\.writeStatsAsJson=true",
        ),
    ],
    ids=["checkpoint_policy", "enable_in_commit_timestamps", "stats_as_struct", "stats_as_json"],
)
def test_staged_managed_create_and_ctas_reject_conflicting_sail_property_aliases(
    spark: SparkSession,
    unity_rest_url: str,
    unity_storage_root: Path,
    database: str,
    statement_kind: str,
    alias_key: str,
    bad_value: str,
    expected_error: str,
) -> None:
    if statement_kind == "dataframe":
        table = f"{database}.t_df_{alias_key}"
        files_before = _files_under(unity_storage_root)
        with pytest.raises(Exception, match=expected_error):
            spark.createDataFrame([(1,)], "id INT").write.format("delta").option(alias_key, bad_value).saveAsTable(
                table
            )
        _assert_not_registered(spark, unity_rest_url, table)
        assert _files_under(unity_storage_root) == files_before
        return

    for clause_name, clause in [
        ("tblprops", f"TBLPROPERTIES ('{alias_key}' = '{bad_value}')"),
        ("options", f"OPTIONS ('{alias_key}' = '{bad_value}')"),
    ]:
        table = f"{database}.t_{statement_kind}_{clause_name}_{alias_key}"
        files_before = _files_under(unity_storage_root)
        sql = (
            f"CREATE TABLE {table} (id INT) USING delta {clause}"
            if statement_kind == "create"
            else f"CREATE TABLE {table} USING delta {clause} AS SELECT 1 AS id"
        )
        with pytest.raises(Exception, match=expected_error):
            spark.sql(sql)
        _assert_not_registered(spark, unity_rest_url, table)
        assert _files_under(unity_storage_root) == files_before


def test_staged_managed_create_and_ctas_accept_matching_aliases_and_precedence(
    spark: SparkSession,
    unity_rest_url: str,
    unity_storage_root: Path,
    database: str,
) -> None:
    # 1. Matching aliases (including case-insensitive boolean TRUE) succeed and persist canonical keys.
    t_match = f"{database}.t_match"
    spark.sql(
        f"CREATE TABLE {t_match} USING delta "
        "OPTIONS ('checkpoint_write_stats_as_struct' = 'true', 'checkpoint_write_stats_as_json' = 'true') "
        "TBLPROPERTIES ('checkpoint_policy' = 'v2', 'enable_in_commit_timestamps' = 'TRUE') "
        "AS SELECT 1 AS id"
    )
    actions = _assert_created_with_data(spark, unity_rest_url, t_match, 1)
    (metadata,) = _actions(actions, "metaData")
    cfg = metadata["configuration"]
    assert cfg["delta.checkpointPolicy"] == "v2"
    assert cfg["delta.enableInCommitTimestamps"] == "true"
    assert cfg["delta.checkpoint.writeStatsAsStruct"] == "true"
    assert cfg["delta.checkpoint.writeStatsAsJson"] == "true"
    for alias in (
        "checkpoint_policy",
        "enable_in_commit_timestamps",
        "checkpoint_write_stats_as_struct",
        "checkpoint_write_stats_as_json",
    ):
        assert alias not in cfg
    delta_props = _delta_api_table(unity_rest_url, t_match)["metadata"]["properties"]
    assert delta_props["delta.checkpointPolicy"] == "v2"
    assert delta_props["delta.enableInCommitTimestamps"] == "true"

    # 2. Cross-alias precedence: TBLPROPERTIES beats OPTIONS in both directions.
    t_tbl_wins = f"{database}.t_tbl_wins"
    spark.sql(
        f"CREATE TABLE {t_tbl_wins} USING delta "
        "OPTIONS ('checkpoint_policy' = 'classic') "
        "TBLPROPERTIES ('delta.checkpointPolicy' = 'v2') "
        "AS SELECT 1 AS id"
    )
    _assert_created_with_data(spark, unity_rest_url, t_tbl_wins, 1)

    t_tbl_loses = f"{database}.t_tbl_conflicts"
    files_before = _files_under(unity_storage_root)
    with pytest.raises(Exception, match=r"requires the table property delta\.checkpointPolicy=v2"):
        spark.sql(
            f"CREATE TABLE {t_tbl_loses} USING delta "
            "OPTIONS ('delta.checkpointPolicy' = 'v2') "
            "TBLPROPERTIES ('checkpoint_policy' = 'classic') "
            "AS SELECT 1 AS id"
        )
    _assert_not_registered(spark, unity_rest_url, t_tbl_loses)
    assert _files_under(unity_storage_root) == files_before

    # 3. Same-layer alias vs canonical order within TBLPROPERTIES (last wins).
    t_same_fail = f"{database}.t_same_fail"
    files_before = _files_under(unity_storage_root)
    with pytest.raises(Exception, match=r"requires the table property delta\.checkpointPolicy=v2"):
        spark.sql(
            f"CREATE TABLE {t_same_fail} (id INT) USING delta "
            "TBLPROPERTIES ('delta.checkpointPolicy' = 'v2', 'checkpoint_policy' = 'classic')"
        )
    _assert_not_registered(spark, unity_rest_url, t_same_fail)
    assert _files_under(unity_storage_root) == files_before

    t_same_ok = f"{database}.t_same_ok"
    spark.sql(
        f"CREATE TABLE {t_same_ok} (id INT) USING delta "
        "TBLPROPERTIES ('checkpoint_policy' = 'classic', 'delta.checkpointPolicy' = 'v2')"
    )
    _assert_created_with_data(spark, unity_rest_url, t_same_ok, 0)

    # 4. Case-insensitive COMMENT property maps to description; explicit SQL COMMENT clause takes precedence.
    t_upper_comment = f"{database}.t_upper_comment"
    spark.sql(f"CREATE TABLE {t_upper_comment} (id INT) USING delta TBLPROPERTIES ('COMMENT' = 'upper comment')")
    actions = _assert_created_with_data(spark, unity_rest_url, t_upper_comment, 0)
    (metadata,) = _actions(actions, "metaData")
    assert metadata["description"] == "upper comment"
    assert "COMMENT" not in metadata["configuration"]

    t_explicit_comment = f"{database}.t_explicit_comment"
    spark.sql(
        f"CREATE TABLE {t_explicit_comment} (id INT) USING delta "
        "COMMENT 'explicit comment' TBLPROPERTIES ('COMMENT' = 'ignored comment')"
    )
    actions = _assert_created_with_data(spark, unity_rest_url, t_explicit_comment, 0)
    (metadata,) = _actions(actions, "metaData")
    assert metadata["description"] == "explicit comment"
    assert "COMMENT" not in metadata["configuration"]

    # 5. Distinct-case custom TBLPROPERTIES keys are preserved while OPTIONS case-variants are superseded.
    t_custom_case = f"{database}.t_custom_case"
    spark.sql(
        f"CREATE TABLE {t_custom_case} (id INT) USING delta "
        "OPTIONS ('custom.KEY' = 'from_opt') "
        "TBLPROPERTIES ('custom.Key' = 'upper_k', 'custom.key' = 'lower_k')"
    )
    actions = _assert_created_with_data(spark, unity_rest_url, t_custom_case, 0)
    (metadata,) = _actions(actions, "metaData")
    assert metadata["configuration"]["custom.Key"] == "upper_k"
    assert metadata["configuration"]["custom.key"] == "lower_k"
    assert "custom.KEY" not in metadata["configuration"]


def test_staged_ctas_preserves_column_metadata_and_strips_source_column_mapping(
    spark: SparkSession, unity_rest_url: str, database: str
) -> None:
    # 1. Staged CTAS preserves top-level and nested column comments from the source table.
    src = f"{database}.src_comments"
    dst = f"{database}.dst_comments"
    spark.sql(
        f"CREATE TABLE {src} ("
        "id INT COMMENT 'primary id', "
        "payload STRUCT<x: INT COMMENT 'nested x'> COMMENT 'payload struct'"
        ") USING delta"
    )
    spark.sql(f"INSERT INTO {src} VALUES (1, named_struct('x', 10))")
    spark.sql(f"CREATE TABLE {dst} USING delta AS SELECT id, payload FROM {src}")
    actions = _assert_created_with_data(spark, unity_rest_url, dst, 1)
    (metadata,) = _actions(actions, "metaData")
    fields = {f["name"]: f for f in json.loads(metadata["schemaString"])["fields"]}
    assert fields["id"]["metadata"].get("comment") == "primary id"
    assert fields["payload"]["metadata"].get("comment") == "payload struct"
    nested_x = next(f for f in fields["payload"]["type"]["fields"] if f["name"] == "x")
    assert nested_x["metadata"].get("comment") == "nested x"

    uc_fields = {f["name"]: f for f in _delta_api_table(unity_rest_url, dst)["metadata"]["columns"]["fields"]}
    assert uc_fields["id"]["metadata"].get("comment") == "primary id"
    assert uc_fields["payload"]["metadata"].get("comment") == "payload struct"

    # 2. DataFrame saveAsTable preserves column comments and custom field metadata.
    dst_df = f"{database}.dst_df_meta"
    schema = StructType(
        [
            StructField("id", IntegerType(), True, metadata={"comment": "df id", "owner_tag": "analytics"}),
        ]
    )
    spark.createDataFrame([(1,)], schema=schema).write.format("delta").saveAsTable(dst_df)
    actions = _assert_created_with_data(spark, unity_rest_url, dst_df, 1)
    (metadata,) = _actions(actions, "metaData")
    id_field = json.loads(metadata["schemaString"])["fields"][0]
    spark_meta = id_field["metadata"].get("SPARK::metadata::json") or id_field["metadata"]
    assert spark_meta.get("comment") == "df id"
    assert spark_meta.get("owner_tag") == "analytics"
    uc_df_field = _delta_api_table(unity_rest_url, dst_df)["metadata"]["columns"]["fields"][0]
    assert uc_df_field["metadata"].get("comment") == "df id"
    assert uc_df_field["metadata"].get("owner_tag") == "analytics"

    # 3. Staged CTAS from a column-mapped source into an unmapped destination strips all source
    # `delta.columnMapping.*` and Parquet field-ID metadata while keeping user comments.
    mapped_src = f"{database}.mapped_src"
    unmapped_dst = f"{database}.unmapped_dst"
    spark.sql(
        f"CREATE TABLE {mapped_src} (id INT COMMENT 'mapped id', nested STRUCT<a: INT, b: STRING>) "
        "USING delta TBLPROPERTIES ('delta.columnMapping.mode' = 'name')"
    )
    spark.sql(f"INSERT INTO {mapped_src} VALUES (1, named_struct('a', 10, 'b', 'x'))")
    spark.sql(f"CREATE TABLE {unmapped_dst} USING delta AS SELECT id, nested FROM {mapped_src}")
    actions = _assert_created_with_data(spark, unity_rest_url, unmapped_dst, 1)
    (metadata,) = _actions(actions, "metaData")
    assert "delta.columnMapping.mode" not in metadata["configuration"]
    schema_fields = json.loads(metadata["schemaString"])["fields"]
    for field in _walk_schema_fields(schema_fields):
        field_meta = field.get("metadata") or {}
        assert not any(
            k.startswith("delta.columnMapping.") or k in ("PARQUET:field_id", "parquet.field.nested.ids")
            for k in field_meta
        ), field
    id_field = next(f for f in schema_fields if f["name"] == "id")
    assert id_field["metadata"].get("comment") == "mapped id"

    spark.sql(f"INSERT INTO {unmapped_dst} VALUES (2, named_struct('a', 20, 'b', 'y'))")
    rows = spark.sql(f"SELECT id, nested.a, nested.b FROM {unmapped_dst} ORDER BY id").collect()
    assert [tuple(r) for r in rows] == [(1, 10, "x"), (2, 20, "y")]
