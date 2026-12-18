# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Partition materialization across Unity Catalog Delta protocol upgrades."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING
from urllib.parse import unquote

import pyarrow.parquet as pq
import pytest
from pyspark.errors import PySparkException

from pysail.testing.spark.session import spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.catalog.unity.conftest import (
    _actions,
    _assert_published_unity_commit,
    _delta_api_table,
    _delta_commit_actions,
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
def test_partition_materialization_upgrade(
    spark: SparkSession,
    remote: str,
    unity_rest_url: str,
    unity_storage_root: Path,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
    kind: str,
) -> None:
    table = f"{database}.partitioned"
    location = ""
    if kind == "EXTERNAL":
        location = f"LOCATION '{escape_sql_string_literal(str(unity_storage_root / database / 'external'))}'"
    spark.sql(
        f"CREATE TABLE {table} (id INT, p STRING) USING delta PARTITIONED BY (p) {location} "
        "TBLPROPERTIES ('delta.writePartitionColumnsToParquet'='false')"
    )
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a')")
    info = _unity_table_info(unity_rest_url, table)
    assert info["table_type"] == kind
    path = _location_to_path(info["storage_location"])
    initial = _delta_commit_actions(path, 0)
    (protocol,) = _actions(initial, "protocol")
    assert "materializePartitionColumns" not in protocol.get("writerFeatures", [])
    (old,) = _actions(_delta_commit_actions(path, 1), "add")
    assert old["partitionValues"] == {"p": "a"}
    old_path = path / unquote(old["path"])
    assert pq.ParquetFile(old_path).read().to_pylist() == [{"id": 1}]

    before = _tree(path)
    with pytest.raises(PySparkException, match=r"(?i)invalid boolean"):
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.enableMaterializePartitionColumnsFeature'='yes')")
    assert _tree(path) == before
    assert _unity_table_info(unity_rest_url, table) == info

    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.enableMaterializePartitionColumnsFeature'='true')")
    upgrade = _delta_commit_actions(path, 2)
    (upgraded,) = _actions(upgrade, "protocol")
    assert upgraded["minReaderVersion"] == protocol["minReaderVersion"]
    assert upgraded["minWriterVersion"] == 7
    assert set(upgraded.get("readerFeatures", [])) == set(protocol.get("readerFeatures", []))
    assert set(upgraded["writerFeatures"]) == {
        *protocol.get("writerFeatures", []),
        "appendOnly",
        "invariants",
        "materializePartitionColumns",
    }
    (metadata,) = _actions(upgrade, "metaData")
    assert metadata["partitionColumns"] == ["p"]
    assert metadata["configuration"]["delta.writePartitionColumnsToParquet"] == "false"
    assert metadata["configuration"]["delta.enableMaterializePartitionColumnsFeature"] == "true"

    spark.sql(f"INSERT INTO {table} VALUES (2, 'a'), (3, NULL)")
    assert _published_versions(path) == [0, 1, 2, 3]
    assert old_path.read_bytes() == before[old["path"]]
    adds = _actions(_delta_commit_actions(path, 3), "add")
    assert set(path.rglob("*.parquet")) == {old_path, *(path / unquote(add["path"]) for add in adds)}
    expected = [(1, "a"), (2, "a"), (3, None)]
    observed = []
    for add in adds:
        file = path / unquote(add["path"])
        assert file.stat().st_size == add["size"]
        (row,) = pq.ParquetFile(file).read().to_pylist()
        assert add["partitionValues"] == {"p": row["p"]}
        assert json.loads(add["stats"])["nullCount"] == {"id": 0}
        observed.append((row["id"], row["p"]))
    assert sorted(observed) == expected[1:]
    if kind == "MANAGED":
        _assert_published_unity_commit(unity_rest_url, table, path, 3)
        if unity_uses_delta_api:
            state = _delta_api_table(unity_rest_url, table)
            assert state["latest-table-version"] == 3
            assert state["metadata"]["properties"]["delta.feature.materializePartitionColumns"] == "supported"

    with spark_session_factory(remote) as sessions:
        fresh = sessions.create()
        assert _rows(fresh, f"SELECT * FROM {table} VERSION AS OF 1") == expected[:1]
        assert _rows(fresh, f"SELECT * FROM {table} ORDER BY id") == expected
        assert _rows(fresh, f"SELECT id FROM {table} WHERE p = 'a' ORDER BY id") == [(1,), (2,)]
