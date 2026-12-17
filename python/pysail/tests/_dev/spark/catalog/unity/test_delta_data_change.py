# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Delta layout rewrites through Unity Catalog."""

from __future__ import annotations

from typing import TYPE_CHECKING
from urllib.parse import unquote

import pyarrow.parquet as pq
import pytest

from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.catalog.unity.conftest import (
    _actions,
    _delta_api_table,
    _delta_commit_actions,
    _delta_commit_file,
    _location_to_path,
    _published_versions,
    _rows,
    _unity_table_info,
)
from pysail.tests._dev.spark.delta.utils import _tree

if TYPE_CHECKING:
    from pathlib import Path

    from pyspark.sql import SparkSession


@pytest.mark.parametrize("kind", ["MANAGED", "EXTERNAL"])
def test_delta_partition_layout_rewrite(
    spark: SparkSession,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
    tmp_path: Path,
    kind: str,
) -> None:
    table = f"{database}.layout"
    location = "" if kind == "MANAGED" else f"LOCATION '{escape_sql_string_literal(str(tmp_path / 'layout'))}'"
    spark.sql(
        f"CREATE TABLE {table} (id INT, p INT) USING delta PARTITIONED BY (p) {location} "
        "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
    )
    spark.sql(f"INSERT INTO {table} VALUES (1, 1), (1, 1), (2, 2)")
    original = _unity_table_info(unity_rest_url, table)
    assert original["table_type"] == kind
    path = _location_to_path(original["storage_location"])
    initial = _actions(_delta_commit_actions(path, 1), "add")
    assert {add["partitionValues"]["p"] for add in initial} == {"1", "2"}
    assert all(add["dataChange"] is True for add in initial)
    source = spark.table(table).where("p = 1").coalesce(1)

    def rewrite(predicate: str) -> None:
        source.write.mode("overwrite").options(dataChange=False, replaceWhere=predicate).insertInto(table)

    before = _tree(path)
    if kind == "MANAGED" and not unity_uses_delta_api:
        # The legacy API supplies no maintenance grants.
        with pytest.raises(Exception, match="DATA_REORGANIZATION"):
            rewrite("p = 1")
        assert _tree(path) == before
        assert _rows(spark, f"SELECT * FROM {table} ORDER BY id") == [(1, 1), (1, 1), (2, 2)]
        return

    if kind == "MANAGED":
        state = _delta_api_table(unity_rest_url, table)
        assert "DATA_REORGANIZATION" in state["allowed-maintenance-operations"]
        assert state["latest-table-version"] == 1
    with pytest.raises(Exception, match="DELTA_REPLACE_WHERE_WITH_FILTER_DATA_CHANGE_UNSET"):
        rewrite("id = 1")
    assert _tree(path) == before
    if kind == "MANAGED":
        assert _delta_api_table(unity_rest_url, table)["latest-table-version"] == 1

    rewrite("p = 1")
    current = _unity_table_info(unity_rest_url, table)
    assert current["table_id"] == original["table_id"]
    assert current["storage_location"] == original["storage_location"]
    assert _published_versions(path) == [0, 1, 2]
    history = spark.sql(f"DESCRIBE HISTORY {table}").first()
    assert (history.version, history.operation, history.readVersion) == (2, "WRITE", 1)
    if kind == "MANAGED":
        state = _delta_api_table(unity_rest_url, table)
        assert state["latest-table-version"] == 2
        (commit,) = [c for c in state["commits"] if c["version"] == 2]
        staged = path / "_delta_log" / "_staged_commits" / commit["file-name"]
        assert staged.stat().st_size == commit["file-size"]
        assert staged.read_bytes() == _delta_commit_file(path, 2).read_bytes()

    actions = _delta_commit_actions(path, 2)
    assert {key for action in actions for key in action} == {"commitInfo", "add", "remove"}
    assert all(action[key]["dataChange"] is False for action in actions for key in action)
    assert {r["path"] for r in _actions(actions, "remove")} == {
        a["path"] for a in initial if a["partitionValues"]["p"] == "1"
    }
    (add,) = _actions(actions, "add")
    assert add["path"] not in {a["path"] for a in initial}
    assert add["partitionValues"] == {"p": "1"}
    file = path / unquote(add["path"])
    assert file.stat().st_size == add["size"]
    assert pq.ParquetFile(file).read(columns=["id"]).to_pylist() == [{"id": 1}, {"id": 1}]
    assert not (path / "_change_data").exists()
    assert _rows(spark, f"SELECT * FROM table_changes('{table}', 2, 2)") == []
    assert _rows(spark, f"SELECT * FROM {table} ORDER BY id") == [(1, 1), (1, 1), (2, 2)]
    assert _rows(
        spark, f"SELECT id, p, _change_type, _commit_version FROM table_changes('{table}', 1) ORDER BY id"
    ) == [(1, 1, "insert", 1), (1, 1, "insert", 1), (2, 2, "insert", 1)]
