# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Partition-scoped REORG PURGE on Unity Catalog Delta tables."""

from __future__ import annotations

import json
from urllib.parse import unquote

import pyarrow.parquet as pq
import pytest

from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.unity.conftest import (
    _actions,
    _delta_api_table,
    _delta_commit_actions,
    _delta_commit_file,
    _first_delta_metadata,
    _location_to_path,
    _rows,
    _table_location,
    _unity_delta_commit_info,
)
from pysail.tests._dev.spark.delta.utils import _active_files, _tree


def _check_purge_files(path, physical, files):
    actions = _delta_commit_actions(path, 4)
    assert not _actions(actions, "cdc")
    [info] = _actions(actions, "commitInfo")
    assert info["operationParameters"]["applyPurge"] is True
    assert info["dataChange"] is False
    removed = _actions(actions, "remove")
    added = _actions(actions, "add")
    assert all(action["dataChange"] is False for action in removed + added)
    assert {r["path"] for r in removed} == {files[p].path for p in ("x", "z")}
    assert files["y"] in _active_files(path)
    assert [r["deletionVector"] for r in removed if r.get("deletionVector")] == [files["x"].deletionVector]
    expected = {"x": 1, "z": 5}
    assert {a["partitionValues"][physical["p"]] for a in added} == set(expected)
    for add in added:
        assert add.get("deletionVector") is None
        p = add["partitionValues"][physical["p"]]
        data = pq.ParquetFile(path / unquote(add["path"])).read()
        assert physical["secret"] not in data.column_names
        assert data[physical["id"]].to_pylist() == [expected[p]]
        if physical["p"] in data.column_names:
            assert data[physical["p"]].to_pylist() == [p]
        assert set(data.column_names) <= {physical["id"], physical["p"]}


@pytest.mark.parametrize("kind", ["managed", "external"])
def test_unity_delta_reorg_purge(
    spark, remote, database, unity_storage_root, unity_rest_url, unity_uses_delta_api, kind
):
    table = f"{database}.purge"
    managed = kind == "managed"
    location = "" if managed else f"LOCATION '{(unity_storage_root / database / 'purge').as_uri()}'"
    spark.sql(
        f"CREATE TABLE {table} (id INT, secret STRING, p STRING) USING delta PARTITIONED BY (p) {location} "
        "TBLPROPERTIES ('delta.columnMapping.mode'='name', 'delta.enableDeletionVectors'='true', "
        "'delta.enableChangeDataFeed'='true')"
    )
    spark.sql(f"INSERT INTO {table} VALUES (1,'a','x'),(2,'b','x'),(3,'c','y'),(4,'d','y'),(5,'e','z')")
    spark.sql(f"DELETE FROM {table} WHERE id IN (2,4)")
    spark.sql(f"ALTER TABLE {table} DROP COLUMN secret")
    path = _location_to_path(_table_location(spark, table))
    purge = f"REORG TABLE {table} WHERE p IN ('x', 'z') APPLY (PURGE)"
    before = _tree(path)
    if managed:
        with pytest.raises(Exception, match="managed catalog table reference"):
            spark.sql(f"REORG TABLE delta.`{path}` APPLY (PURGE)").collect()
        assert _tree(path) == before
        if not unity_uses_delta_api:
            # The legacy catalog API cannot grant permission to reorganize data.
            with pytest.raises(Exception, match="REORG requires DATA_REORGANIZATION permission"):
                spark.sql(purge).collect()
            assert _tree(path) == before
            assert _unity_delta_commit_info(unity_rest_url, table, 3)
            assert spark.sql(f"DESCRIBE HISTORY {table}").first().version == 3
            return
        state = _delta_api_table(unity_rest_url, table)
        assert "DATA_REORGANIZATION" in state["allowed-maintenance-operations"]
        assert state["latest-table-version"] == 3

    with pytest.raises(Exception, match="partition"):
        spark.sql(f"REORG TABLE {table} WHERE id = 1 APPLY (PURGE)").collect()
    assert _tree(path) == before

    # x has both a deletion vector and a dropped column, z only the dropped column.
    fields = json.loads(_first_delta_metadata(path)["schemaString"])["fields"]
    physical = {f["name"]: f["metadata"]["delta.columnMapping.physicalName"] for f in fields}
    files = {f.partitionValues[physical["p"]]: f for f in _active_files(path)}
    assert {p for p, f in files.items() if f.deletionVector} == {"x", "y"}
    if managed:
        # Only UC's ratified commit now carries the column drop that makes z eligible.
        _delta_commit_file(path, 3).unlink()
        before = _tree(path)
    metrics = spark.sql(purge).first().metrics
    assert (metrics.numFilesRemoved, metrics.numFilesAdded, metrics.partitionsOptimized) == (2, 2, 2)
    assert metrics.deletionVectorStats.numDeletionVectorRowsRemoved == 1
    _check_purge_files(path, physical, files)
    after = _tree(path)
    assert before.items() <= after.items()

    with spark_session_factory(remote) as sessions:
        reader = sessions.create()
        latest = reader.sql(f"DESCRIBE HISTORY {table}").first()
        assert (latest.version, latest.operation) == (4, "REORG")
        assert _rows(reader, f"SELECT * FROM {table} ORDER BY id") == [(1, "x"), (3, "y"), (5, "z")]
        old = _rows(reader, f"SELECT secret FROM {table} VERSION AS OF 1 ORDER BY id")
        assert old == [("a",), ("b",), ("c",), ("d",), ("e",)]
        assert _rows(reader, f"SELECT * FROM table_changes('{table}', 4)") == []
        assert reader.sql(purge).first().metrics.numFilesRemoved == 0
    assert _tree(path) == after

    if unity_uses_delta_api:
        state = _delta_api_table(unity_rest_url, table)
        if managed:
            assert state["latest-table-version"] == 4
            [commit] = [c for c in state["commits"] if c["version"] == 4]
            staged = path / "_delta_log" / "_staged_commits" / commit["file-name"]
            assert staged.stat().st_size == commit["file-size"]
            assert staged.read_bytes() == _delta_commit_file(path, 4).read_bytes()
        else:
            assert state.get("latest-table-version") is None
            assert not state.get("commits")

    spark.sql(f"INSERT INTO {table} VALUES (6, 'x')")
    changes = _rows(spark, f"SELECT id, p, _change_type, _commit_version FROM table_changes('{table}', 4)")
    assert changes == [(6, "x", "insert", 5)]
