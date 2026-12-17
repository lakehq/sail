# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Conditional overwrites of tracked Delta tables registered in Unity Catalog."""

from __future__ import annotations

from typing import TYPE_CHECKING
from urllib.parse import unquote

import pyarrow.parquet as pq
import pytest

from pysail.testing.spark.session import spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.catalog.unity.conftest import (
    _actions,
    _delta_api_table,
    _delta_commit_actions,
    _delta_commit_file,
    _location_to_path,
    _published_versions,
    _staged_delta_commit_files,
    _unity_delta_commit_info,
    _unity_table_info,
)

if TYPE_CHECKING:
    from pathlib import Path

    from pyspark.sql import SparkSession


@pytest.mark.parametrize("kind", ["MANAGED", "EXTERNAL"])
def test_replace_on_tracked_delta_table(
    spark: SparkSession,
    remote: str,
    database: str,
    tmp_path: Path,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    kind: str,
) -> None:
    table = f"{database}.tracked"
    external = tmp_path / "external"
    incoming = spark.sql("SELECT 'second' AS v, 2 AS id").alias("s")
    create = incoming.write.format("delta").mode("append").options(targetAlias="t", replaceOn="t.id = s.id")
    if kind == "EXTERNAL":
        create.option("path", str(external))
    with pytest.raises(Exception, match="DELTA_DFV2_CREATE_REPLACE_INCOMPATIBLE_REPLACE_ON_OR_USING"):
        create.saveAsTable(table)
    assert not spark.catalog.tableExists(table)
    assert not external.exists()

    location = "" if kind == "MANAGED" else f"LOCATION '{escape_sql_string_literal(str(external))}'"
    spark.sql(
        f"CREATE TABLE {table} (id INT, v STRING) USING delta {location} "
        "TBLPROPERTIES ('delta.enableRowTracking' = 'true', 'delta.enableChangeDataFeed' = 'true')"
    )
    info = _unity_table_info(unity_rest_url, table)
    assert info["table_type"] == kind
    path = _location_to_path(info["storage_location"])
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    query = f"SELECT id, v, _metadata.row_id, _metadata.row_commit_version FROM {table} ORDER BY id"
    before = spark.sql(query).collect()
    assert [(row.id, row.v) for row in before] == [(1, "a"), (2, "b"), (3, "c")]

    def check_commit(version: int, condition: str, deleted: list[tuple[int, str]], inserted: str) -> int:
        expected_changes = [(k, v, "delete") for k, v in deleted] + [(2, inserted, "insert")]
        current = _unity_table_info(unity_rest_url, table)
        assert current["table_id"] == info["table_id"]
        assert current["storage_location"] == info["storage_location"]
        assert _published_versions(path) == list(range(version + 1))
        if kind == "MANAGED":
            (staged,) = _staged_delta_commit_files(path, version)
            assert staged.read_bytes() == _delta_commit_file(path, version).read_bytes()
            if unity_uses_delta_api:
                state = _delta_api_table(unity_rest_url, table)
                assert state["latest-table-version"] == version
                assert state["commits"][-1]["file-name"] == staged.name
            else:
                assert _unity_delta_commit_info(unity_rest_url, table, version)["version"] == version
        else:
            assert not _staged_delta_commit_files(path, version)

        actions = _delta_commit_actions(path, version)
        (commit,) = _actions(actions, "commitInfo")
        assert commit["operation"] == "WRITE"
        assert commit["operationParameters"]["mode"] == "Overwrite"
        assert "".join(commit["operationParameters"]["replaceOnCond"].split()) == condition
        assert commit["tags"]["delta.rowTracking.preserved"] == "true"
        assert _actions(actions, "remove")
        changes = []
        for action in _actions(actions, "cdc"):
            file = path / unquote(action["path"])
            assert file.stat().st_size == action["size"]
            changes.extend((r["id"], r["v"], r["_change_type"]) for r in pq.ParquetFile(file).read().to_pylist())
        assert sorted(changes) == expected_changes
        with spark_session_factory(remote) as sessions:
            reader = sessions.create()
            history = reader.sql(f"DESCRIBE HISTORY {table}").select("version", "operation").collect()
            assert history == [(v, "WRITE") for v in range(version, 0, -1)] + [(0, "CREATE TABLE")]
            feed = reader.sql(
                f"SELECT id, v, _change_type FROM table_changes('{table}', {version}, {version}) ORDER BY id, v"
            )
            assert feed.collect() == expected_changes
            replaced, retained = reader.sql(query).collect()
            assert retained == before[-1]
            assert (replaced.id, replaced.v, replaced.row_commit_version) == (2, inserted, version)
            assert replaced.row_id > max(row.row_id for row in before)
            return replaced.row_id

    spark.sql(f"INSERT INTO {table} AS dst REPLACE ON dst.id <= src.id SELECT * FROM VALUES (2, 'new') AS src(id, v)")
    first_id = check_commit(2, "dst.id<=src.id", [(1, "a"), (2, "b")], "new")

    def inventory() -> dict[Path, bytes]:
        return {file: file.read_bytes() for file in path.rglob("*") if file.is_file()}

    original = inventory()
    writer = incoming.write.format("delta").mode("overwrite")
    with pytest.raises(Exception, match="DELTA_INSERT_REPLACE_ON_UNRESOLVED_COLUMNS_IN_CONDITION"):
        writer.options(targetAlias="t", replaceOn="t.id = wrong.id").saveAsTable(table)
    assert inventory() == original

    writer.options(targetAlias="t", replaceOn="t.id = s.id").saveAsTable(table)
    second_id = check_commit(3, "t.id=s.id", [(2, "new")], "second")
    assert second_id > first_id
