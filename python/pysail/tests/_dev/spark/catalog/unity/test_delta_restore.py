# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Restore catalog-managed Delta history through Unity Catalog."""

from __future__ import annotations

import datetime
from typing import TYPE_CHECKING

import pytest

from pysail.tests._dev.spark.catalog.unity.conftest import (
    _actions,
    _columns,
    _commit_field,
    _delta_api_table,
    _delta_commit_actions,
    _delta_commit_file,
    _location_to_path,
    _published_versions,
    _rows,
    _staged_delta_commit_files,
    _table_location,
    _unity_delta_commit_info,
    _unity_table_info,
)
from pysail.tests._dev.spark.delta.utils import _tree

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def test_managed_restore_ratified_history(spark: SparkSession, unity_rest_url: str, database: str) -> None:
    table = f"{database}.restore_history"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
    location = _location_to_path(_table_location(spark, table))
    created = _tree(location)
    assert spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF 0").collect() == []
    assert _tree(location) == created
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    spark.sql(f"INSERT OVERWRITE {table} VALUES (2)")
    (original,) = _actions(_delta_commit_actions(location, 1), "add")
    latest = _delta_commit_actions(location, 2)
    (replacement,) = _actions(latest, "add")
    (info,) = _actions(latest, "commitInfo")
    timestamp = datetime.datetime.fromtimestamp(info["inCommitTimestamp"] / 1000, datetime.timezone.utc)
    before = _tree(location)
    with pytest.raises(Exception, match="managed catalog table reference"):
        spark.sql(f"RESTORE TABLE delta.`{location.as_uri()}` TO VERSION AS OF 1").collect()
    assert _tree(location) == before

    # Only the catalog knows the latest version. Use its staged commit in the diff.
    _delta_commit_file(location, 2).unlink()
    for version, target, added, removed, row in [
        (3, "VERSION AS OF 1", original, replacement, 1),
        (4, f"TIMESTAMP AS OF '{timestamp.isoformat()}'", replacement, original, 2),
    ]:
        (metrics,) = spark.sql(f"RESTORE TABLE {table} TO {target}").collect()
        assert tuple(metrics) == (added["size"], 1, 1, 1, removed["size"], added["size"])
        assert _rows(spark, f"SELECT id FROM {table}") == [(row,)]
        assert _published_versions(location) == list(range(version + 1))
        commit = _unity_delta_commit_info(unity_rest_url, table, version)
        (staged,) = _staged_delta_commit_files(location, version)
        assert staged.name == _commit_field(commit, "file_name", "fileName")
        assert staged.read_bytes() == _delta_commit_file(location, version).read_bytes()
        actions = _delta_commit_actions(location, version)
        (restored,) = _actions(actions, "add")
        (deleted,) = _actions(actions, "remove")
        assert restored["path"] == added["path"]
        assert restored["dataChange"] is True
        assert deleted["path"] == removed["path"]
        assert deleted["dataChange"] is True
        (history,) = _actions(actions, "commitInfo")
        assert (history["operation"], history["readVersion"]) == ("RESTORE", version - 1)
        assert history["inCommitTimestamp"] == commit["timestamp"]
        assert history["operationMetrics"]["numRestoredFiles"] == "1"

    after = _tree(location)
    assert {k: v for k, v in after.items() if k.endswith(".parquet")} == {
        k: v for k, v in before.items() if k.endswith(".parquet")
    }
    assert spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF 4").collect() == []
    assert _tree(location) == after


def test_managed_restore_catalog_schema(spark: SparkSession, unity_rest_url: str, database: str) -> None:
    table = f"{database}.restore_schema"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    initial = _unity_table_info(unity_rest_url, table)
    spark.sql(f"ALTER TABLE {table} ADD COLUMNS (val STRING)")
    assert _columns(unity_rest_url, table) == [("id", "INT"), ("val", "STRING")]
    spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF 1").collect()
    assert _columns(unity_rest_url, table) == [("id", "INT")]
    assert _unity_table_info(unity_rest_url, table)["table_id"] == initial["table_id"]
    spark.sql(f"INSERT INTO {table} VALUES (2)")
    assert _rows(spark, f"SELECT * FROM {table} ORDER BY id") == [(1,), (2,)]


def test_managed_restore_row_tracking(
    spark: SparkSession,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    table = f"{database}.restore_tracked"
    query = f"SELECT id, _metadata.row_id, _metadata.row_commit_version FROM {table} ORDER BY id"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta TBLPROPERTIES ('delta.enableRowTracking'='true')")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    assert _rows(spark, query) == [(1, 0, 1)]
    spark.sql(f"INSERT OVERWRITE {table} VALUES (2)")
    spark.sql(f"ALTER TABLE {table} ADD COLUMNS (extra STRING)")
    assert _rows(spark, query) == [(2, 1, 2)]

    # Roll back schema and data together. Row IDs already allocated must stay reserved.
    spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF 1").collect()
    assert _rows(spark, query) == [(1, 0, 1)]
    if unity_uses_delta_api:
        properties = _delta_api_table(unity_rest_url, table)["metadata"]["properties"]
        assert properties["delta.rowTracking.rowIdHighWaterMark"] == "1"
    spark.sql(f"INSERT INTO {table} VALUES (3)")
    assert _rows(spark, query) == [(1, 0, 1), (3, 2, 5)]


def test_managed_restore_rejects_truncated_commit(spark: SparkSession, unity_rest_url: str, database: str) -> None:
    table = f"{database}.restore_truncated"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    location = _location_to_path(_table_location(spark, table))
    (staged,) = _staged_delta_commit_files(location, 1)
    original = staged.read_bytes()
    # A valid commitInfo alone would silently omit the file that RESTORE needs to remove.
    staged.write_bytes(original.splitlines(keepends=True)[0])
    before = _tree(location)
    try:
        with pytest.raises(Exception, match="catalog commit size"):
            spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF 0").collect()
        assert _tree(location) == before
        assert _unity_delta_commit_info(unity_rest_url, table, 1)
    finally:
        staged.write_bytes(original)
    assert _rows(spark, f"SELECT * FROM {table}") == [(1,)]


def test_managed_restore_deletion_vectors_and_change_feed(
    spark: SparkSession, unity_rest_url: str, database: str
) -> None:
    table = f"{database}.restore_dv"
    spark.sql(
        f"CREATE TABLE {table} (id INT) USING delta "
        "TBLPROPERTIES ('delta.enableDeletionVectors'='true', 'delta.enableChangeDataFeed'='true')"
    )
    spark.sql(f"INSERT INTO {table} VALUES (1), (2), (3)")
    spark.sql(f"DELETE FROM {table} WHERE id = 2")
    location = _location_to_path(_table_location(spark, table))
    (masked,) = _actions(_delta_commit_actions(location, 2), "add")
    vector = masked["deletionVector"]
    assert vector["cardinality"] == 1
    before = _tree(location)
    for version, target, change, rows in [(3, 1, "insert", [(1,), (2,), (3,)]), (4, 2, "delete", [(1,), (3,)])]:
        spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF {target}").collect()
        assert _unity_delta_commit_info(unity_rest_url, table, version)
        actions = _delta_commit_actions(location, version)
        (restored,) = _actions(actions, "add")
        (removed,) = _actions(actions, "remove")
        assert restored["path"] == removed["path"] == masked["path"]
        assert restored.get("deletionVector") == (vector if target == 2 else None)
        assert removed.get("deletionVector") == (vector if target == 1 else None)
        assert _rows(spark, f"SELECT id FROM {table} ORDER BY id") == rows
        feed = f"SELECT id, _change_type FROM table_changes('{table}', {version}, {version})"
        assert _rows(spark, feed) == [(2, change)]
    after = _tree(location)
    assert {k: v for k, v in after.items() if not k.startswith("_delta_log/")} == {
        k: v for k, v in before.items() if not k.startswith("_delta_log/")
    }


def test_managed_restore_before_replace(spark: SparkSession, unity_rest_url: str, database: str) -> None:
    table = f"{database}.restore_partitioning"
    spark.sql(f"CREATE TABLE {table} (id INT, p STRING) USING delta PARTITIONED BY (p) TBLPROPERTIES ('team'='a')")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a/b'), (2, NULL)")
    spark.sql(f"REPLACE TABLE {table} (k INT) USING delta TBLPROPERTIES ('team'='b', 'extra'='yes')")
    spark.sql(f"INSERT INTO {table} VALUES (4)")
    replaced = _unity_table_info(unity_rest_url, table)
    assert replaced["properties"]["extra"] == "yes"

    spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF 1").collect()
    restored = _unity_table_info(unity_rest_url, table)
    assert restored["table_id"] == replaced["table_id"]
    assert [(c["name"], c.get("partition_index")) for c in restored["columns"]] == [("id", None), ("p", 0)]
    assert restored["properties"]["team"] == "a"
    assert "extra" not in restored["properties"]
    spark.sql(f"INSERT INTO {table} VALUES (3, 'new')")
    assert _rows(spark, f"SELECT * FROM {table} ORDER BY id") == [(1, "a/b"), (2, None), (3, "new")]
