# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Vacuum managed and external Delta tables through Unity Catalog."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import pytest

from pysail.tests._dev.spark.catalog.unity.conftest import (
    _actions,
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
from pysail.tests._dev.spark.delta.utils import _paths, _settings, _tree

if TYPE_CHECKING:
    from pathlib import Path

    from pyspark.sql import SparkSession


def _vacuum_files(location: Path) -> tuple[Path, Path, Path]:
    latest = _delta_commit_actions(location, 2)
    expired = location / _actions(latest, "remove")[0]["path"]
    active = location / _actions(latest, "add")[0]["path"]
    orphan = location / "orphan"
    orphan.write_bytes(b"expired")
    for path in [active, expired, orphan]:
        os.utime(path, (1, 1))
    return expired, active, orphan


@pytest.mark.parametrize("mode", ["FULL", "LITE"])
def test_managed_vacuum_ratified_history(
    spark: SparkSession,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
    mode: str,
) -> None:
    table = f"{database}.cleanup"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    spark.sql(f"INSERT OVERWRITE {table} VALUES (2)")
    location = _location_to_path(_table_location(spark, table))
    expired, active, orphan = _vacuum_files(location)
    _delta_commit_file(location, 2).unlink()
    before = _tree(location)

    if not unity_uses_delta_api:
        # The legacy API can ratify writes but cannot grant DATA_CLEANUP.
        for suffix in (" DRY RUN", ""):
            with pytest.raises(Exception, match="DATA_CLEANUP"):
                spark.sql(f"VACUUM {table} {mode}{suffix}").collect()
            assert _tree(location) == before
        assert _rows(spark, f"SELECT id FROM {table}") == [(2,)]
        return

    state = _delta_api_table(unity_rest_url, table)
    assert "DATA_CLEANUP" in state["allowed-maintenance-operations"]
    with _settings(spark, **{"spark.databricks.delta.retentionDurationCheck.enabled": "false"}):
        sql = f"VACUUM {table} {mode} RETAIN 0 HOURS"
        expected = {str(expired), str(orphan)} if mode == "FULL" else {str(expired)}
        assert _paths(spark.sql(f"{sql} DRY RUN").collect()) == expected
        assert _tree(location) == before
        assert _delta_api_table(unity_rest_url, table)["commits"] == state["commits"]
        assert _paths(spark.sql(sql).collect()) == {str(location)}
    assert not expired.exists()
    assert orphan.exists() == (mode == "LITE")
    assert active.read_bytes() == before[str(active.relative_to(location))]
    assert _rows(spark, f"SELECT id FROM {table}") == [(2,)]
    assert _unity_delta_commit_info(unity_rest_url, table, 4)
    end, start = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 2").collect()
    assert [end.operation, start.operation] == ["VACUUM END", "VACUUM START"]
    assert end.operationMetrics["numDeletedFiles"] == str(len(expected))


def test_managed_vacuum_rejects_truncated_commit(
    spark: SparkSession,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    if not unity_uses_delta_api:
        pytest.skip("The legacy Unity Catalog API does not grant DATA_CLEANUP")
    table = f"{database}.truncated_commit"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    location = _location_to_path(_table_location(spark, table))
    active = location / _actions(_delta_commit_actions(location, 1), "add")[0]["path"]
    os.utime(active, (1, 1))
    _delta_commit_file(location, 1).unlink()
    (staged,) = _staged_delta_commit_files(location, 1)
    state = _delta_api_table(unity_rest_url, table)
    original = staged.read_bytes()
    # Keep a valid commitInfo but lose the add at a JSON line boundary.
    staged.write_bytes(original.splitlines(keepends=True)[0])
    before = _tree(location)
    try:
        with _settings(spark, **{"spark.databricks.delta.vacuum.logging.enabled": "false"}):
            for mode in ("FULL", "LITE"):
                for suffix in (" DRY RUN", ""):
                    with pytest.raises(Exception, match="catalog commit size"):
                        spark.sql(f"VACUUM {table} {mode}{suffix}").collect()
                    assert _tree(location) == before
                    current = _delta_api_table(unity_rest_url, table)
                    assert current["latest-table-version"] == state["latest-table-version"] == 1
                    assert current["commits"] == state["commits"]
    finally:
        staged.write_bytes(original)
    # Retry without recent-commit protection or a new audit version refreshing the snapshot.
    settings = {
        "spark.databricks.delta.retentionDurationCheck.enabled": "false",
        "spark.databricks.delta.vacuum.logging.enabled": "false",
    }
    with _settings(spark, **settings):
        sql = f"VACUUM {table} FULL RETAIN 0 HOURS"
        assert spark.sql(f"{sql} DRY RUN").collect() == []
        spark.sql(sql).collect()
        assert active.is_file()
    assert _rows(spark, f"SELECT id FROM {table}") == [(1,)]


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.5.0/spark/src/test/scala/org/apache/spark/sql/delta/DeltaVacuumSuite.scala#L1659-L1692
def test_external_vacuum_uses_filesystem_history(
    spark: SparkSession,
    unity_storage_root: Path,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    table = f"{database}.external_cleanup"
    location = unity_storage_root / database / "external_cleanup"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta LOCATION '{location.as_uri()}'")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    spark.sql(f"INSERT OVERWRITE {table} VALUES (2)")
    registration = _unity_table_info(unity_rest_url, table)
    assert registration["table_type"] == "EXTERNAL"
    assert _location_to_path(registration["storage_location"]) == location
    expired, active, orphan = _vacuum_files(location)
    original = active.read_bytes()

    # LITE only sees tombstones. FULL must find the remaining untracked file.
    with _settings(spark, **{"spark.databricks.delta.retentionDurationCheck.enabled": "false"}):
        for mode, candidate, version in [("LITE", expired, 4), ("FULL", orphan, 6)]:
            sql = f"VACUUM {table} {mode} RETAIN 0 HOURS"
            before = _tree(location)
            assert _paths(spark.sql(f"{sql} DRY RUN").collect()) == {str(candidate)}
            assert _tree(location) == before
            assert _paths(spark.sql(sql).collect()) == {str(location)}
            assert not candidate.exists()
            assert active.read_bytes() == original
            assert _published_versions(location) == list(range(version + 1))
            end, start = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 2").collect()
            assert (end.version, end.operation) == (version, "VACUUM END")
            assert (start.version, start.operation) == (version - 1, "VACUUM START")
            assert end.operationMetrics["numDeletedFiles"] == "1"

    assert _rows(spark, f"SELECT id FROM {table}") == [(2,)]
    assert _rows(spark, f"SELECT id FROM delta.`{location.as_uri()}`") == [(2,)]
    assert _unity_table_info(unity_rest_url, table)["table_id"] == registration["table_id"]
    assert not (location / "_delta_log" / "_staged_commits").exists()
    if unity_uses_delta_api:
        state = _delta_api_table(unity_rest_url, table)
        assert not state.get("commits")
        assert state.get("latest-table-version") is None


# SPDX-SnippetEnd
