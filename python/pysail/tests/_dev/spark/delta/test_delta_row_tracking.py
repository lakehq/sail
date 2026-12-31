# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

from __future__ import annotations

import itertools
import json
import os
import time
import uuid
from datetime import datetime, timezone
from typing import TYPE_CHECKING
from urllib.parse import unquote

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import Row
from pyspark.sql import functions as F  # noqa: N812

from pysail.testing.spark.utils.sql import escape_sql_identifier, escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _active_files, _commits, _effective, _settings, _table_name, _tree

if TYPE_CHECKING:
    from pathlib import Path

    from pyspark.sql import SparkSession

_ROW_TRACKING = "'delta.enableRowTracking' = 'true'"
_DELETION_VECTORS = "'delta.enableDeletionVectors' = 'true'"
_ROW_ID_COLUMN = "delta.rowTracking.materializedRowIdColumnName"
_ROW_COMMIT_VERSION_COLUMN = "delta.rowTracking.materializedRowCommitVersionColumnName"


def _row_tracking_state(path: Path) -> dict:
    """Replays the commits of the table and checks the writer requirements for row tracking of
    the Delta protocol. Returns the active files, the row ID high-water mark, and the value of
    the `delta.rowTracking.preserved` tag of each commit."""
    active: dict[str, dict] = {}
    high_water_mark = -1
    preserved = {}
    for version, actions in sorted(_commits(path).items()):
        raw = (path / "_delta_log" / f"{version:020d}.json").read_bytes()
        assert raw.endswith(b"\n"), (version, raw[-20:])
        assert all(line.endswith(b"}") for line in raw.splitlines()), version

        removes = [action["remove"] for action in actions if "remove" in action]
        adds = [action["add"] for action in actions if "add" in action]
        domains = [
            action["domainMetadata"]
            for action in actions
            if "domainMetadata" in action and action["domainMetadata"]["domain"] == "delta.rowTracking"
        ]
        commit_info = next(action["commitInfo"] for action in actions if "commitInfo" in action)
        assert "tags" not in commit_info or isinstance(commit_info["tags"], dict), (version, commit_info)
        preserved[version] = (commit_info.get("tags") or {}).get("delta.rowTracking.preserved")

        removed = {}
        for remove in removes:
            previous = active.pop(remove["path"])
            removed[remove["path"]] = previous
            # A Remove action has the row tracking information of the Add action of the file.
            assert remove.get("baseRowId") == previous["baseRowId"], (version, remove)
            assert remove.get("defaultRowCommitVersion") == previous["defaultRowCommitVersion"], (version, remove)

        committed_high_water_mark = high_water_mark
        for add in adds:
            assert add.get("baseRowId") is not None, (version, add)
            assert add.get("defaultRowCommitVersion") is not None, (version, add)
            count = json.loads(add["stats"])["numRecords"]
            previous = removed.get(add["path"])
            if previous is not None:
                # A file that is committed again keeps its row tracking information.
                assert add["baseRowId"] == previous["baseRowId"], (version, add)
                assert add["defaultRowCommitVersion"] == previous["defaultRowCommitVersion"], (version, add)
            else:
                # A new file has row IDs above the high-water mark, and the version of its commit.
                assert add["baseRowId"] > committed_high_water_mark, (version, add)
                assert add["defaultRowCommitVersion"] == version, (version, add)
                high_water_mark = max(high_water_mark, add["baseRowId"] + count - 1)
            active[add["path"]] = add

        if high_water_mark > committed_high_water_mark:
            assert len(domains) == 1, (version, domains)
        for domain in domains:
            assert domain["removed"] is False
            assert json.loads(domain["configuration"])["rowIdHighWaterMark"] >= high_water_mark, (version, domain)
            high_water_mark = json.loads(domain["configuration"])["rowIdHighWaterMark"]

    # The row IDs of the active files do not overlap.
    ranges = sorted(
        (add["baseRowId"], add["baseRowId"] + json.loads(add["stats"])["numRecords"] - 1) for add in active.values()
    )
    for (_, end), (start, _) in itertools.pairwise(ranges):
        assert end < start, ranges
    return {"active": active, "high_water_mark": high_water_mark, "preserved": preserved}


@pytest.fixture
def row_tracking_table(spark, tmp_path, request):
    properties = getattr(request, "param", _ROW_TRACKING)
    name = _table_name("row_tracking_writes")
    path = tmp_path / "row_tracking"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, value STRING) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ({properties})"
    ).collect()
    try:
        yield name, path
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def test_row_tracking_table_creation(spark, row_tracking_table):
    name, path = row_tracking_table
    protocol = _effective(path, "protocol")
    assert protocol["minWriterVersion"] == 7
    assert {"rowTracking", "domainMetadata"} <= set(protocol["writerFeatures"])
    assert "rowTracking" not in (protocol.get("readerFeatures") or [])
    configuration = _effective(path, "metaData")["configuration"]
    assert configuration["delta.enableRowTracking"] == "true"
    row_id_column = configuration[_ROW_ID_COLUMN]
    row_commit_version_column = configuration[_ROW_COMMIT_VERSION_COLUMN]
    assert row_id_column.startswith("_row-id-col-")
    assert row_commit_version_column.startswith("_row-commit-version-col-")
    assert spark.table(name).collect() == []
    assert _row_tracking_state(path) == {"active": {}, "high_water_mark": -1, "preserved": {0: "true"}}


@pytest.mark.parametrize(
    "row_tracking_table",
    [_ROW_TRACKING, f"{_ROW_TRACKING}, {_DELETION_VECTORS}"],
    ids=["copy-on-write", "deletion-vectors"],
    indirect=True,
)
def test_row_tracking_writes(spark, row_tracking_table):
    name, path = row_tracking_table
    deletion_vectors = "delta.enableDeletionVectors" in _effective(path, "metaData")["configuration"]

    spark.sql(f"INSERT INTO {name} VALUES (1, 'a'), (2, 'b'), (3, 'c')").collect()
    spark.sql(f"INSERT INTO {name} VALUES (4, 'd'), (5, 'e')").collect()
    state = _row_tracking_state(path)
    assert state["high_water_mark"] == 4
    assert state["preserved"] == {0: "true", 1: "true", 2: "true"}
    assert sorted(add["defaultRowCommitVersion"] for add in state["active"].values()) == [1, 2]

    original = _read_row_tracking(spark, path)
    ids = {row.id: row.row_id for row in original}
    spark.sql(f"DELETE FROM {name} WHERE id = 2").collect()
    state = _row_tracking_state(path)
    assert _read_row_tracking(spark, path) == [row for row in original if row.id != 2]
    assert state["preserved"][3] == "true"
    if deletion_vectors:
        # The file with the deleted row is committed again with a deletion vector.
        assert state["high_water_mark"] == 4
    else:
        # Rewritten files reserve fresh default IDs even for copied rows.
        assert state["high_water_mark"] == 6

    spark.sql(f"UPDATE {name} SET value = 'x' WHERE id = 4").collect()
    state = _row_tracking_state(path)
    assert state["preserved"][4] == "true"
    assert [(r.id, r.row_id, r.row_commit_version) for r in _read_row_tracking(spark, path)] == [
        (1, ids[1], 1),
        (3, ids[3], 1),
        (4, ids[4], 4),
        (5, ids[5], 2),
    ]
    before_merge = state["high_water_mark"]

    spark.sql(
        f"MERGE INTO {name} AS t USING (SELECT 5 AS id, 'y' AS value UNION ALL SELECT 6, 'f') AS s "
        "ON t.id = s.id WHEN MATCHED THEN UPDATE SET value = s.value WHEN NOT MATCHED THEN INSERT *"
    ).collect()
    state = _row_tracking_state(path)
    assert state["preserved"][5] == "true"
    rows = _read_row_tracking(spark, path)
    assert len({r.row_id for r in rows}) == len(rows)
    assert before_merge < rows[-1].row_id <= state["high_water_mark"]
    expected = {1: (ids[1], 1), 3: (ids[3], 1), 4: (ids[4], 4), 5: (ids[5], 5), 6: (rows[-1].row_id, 5)}
    assert {r.id: (r.row_id, r.row_commit_version) for r in rows} == expected
    if not deletion_vectors:
        assert _effective_row_tracking_from_parquet(path) == expected
    assert (
        spark.read.format("delta")
        .option("versionAsOf", 2)
        .load(str(path))
        .selectExpr("id", "value", "_metadata.row_id AS row_id", "_metadata.row_commit_version AS row_commit_version")
        .orderBy("id")
        .collect()
        == original
    )
    assert spark.table(name).orderBy("id").collect() == [
        Row(id=1, value="a"),
        Row(id=3, value="c"),
        Row(id=4, value="x"),
        Row(id=5, value="y"),
        Row(id=6, value="f"),
    ]

    # An ambiguous match must leave the old IDs, versions and allocation state intact.
    with pytest.raises(Exception, match="MERGE_CARDINALITY_VIOLATION"):
        spark.sql(
            f"MERGE INTO {name} AS t USING (SELECT 5 AS id, 'x' AS value UNION ALL SELECT 5, 'z') AS s "
            "ON t.id = s.id WHEN MATCHED THEN UPDATE SET value = s.value"
        ).collect()
    assert _row_tracking_state(path) == state
    assert _read_row_tracking(spark, path) == rows

    # The rows of an overwrite are new rows.
    spark.sql(f"INSERT OVERWRITE {name} VALUES (7, 'g'), (8, 'h')").collect()
    state = _row_tracking_state(path)
    assert state["preserved"][6] == "true"
    spark.sql(f"DELETE FROM {name}").collect()
    state = _row_tracking_state(path)
    assert state["active"] == {}
    assert state["preserved"][7] == "true"
    spark.sql(f"INSERT INTO {name} VALUES (9, 'i')").collect()
    state = _row_tracking_state(path)
    assert [add["baseRowId"] for add in state["active"].values()] == [state["high_water_mark"]]
    assert spark.table(name).collect() == [Row(id=9, value="i")]


@pytest.mark.parametrize("mapping", ["none", "name", "id"])
def test_row_tracking_rewrites_with_change_data(spark, tmp_path, mapping):
    path = tmp_path / "tracked_changes"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(
        f"CREATE TABLE {table} (id BIGINT, value STRING) USING delta TBLPROPERTIES "
        f"({_ROW_TRACKING}, 'delta.enableChangeDataFeed' = 'true', 'delta.columnMapping.mode' = '{mapping}')"
    ).collect()
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')").collect()
    original = _effective_row_tracking_from_parquet(path)
    spark.sql(f"UPDATE {table} SET value = 'x' WHERE id = 1").collect()
    spark.sql(
        f"MERGE INTO {table} AS t USING (SELECT 2L AS id, 'y' AS value UNION ALL SELECT 5L, 'e') AS s "
        "ON t.id = s.id WHEN MATCHED THEN UPDATE SET value = s.value "
        "WHEN NOT MATCHED THEN INSERT * WHEN NOT MATCHED BY SOURCE AND t.id = 3 THEN UPDATE SET value = 'z'"
    ).collect()
    before = _effective_row_tracking_from_parquet(path)
    assert {i: before[i] for i in original} == {
        1: (original[1][0], 2),
        2: (original[2][0], 3),
        3: (original[3][0], 3),
        4: original[4],
    }
    assert before[5][0] > max(rid for rid, _ in original.values())
    assert before[5][1] == 3
    high_water_mark = _row_tracking_state(path)["high_water_mark"]
    # Spark 4.3.0 with Delta 4.5.0 accepts replaceUsing on a path via DataFrameWriter.
    spark.sql("SELECT 2L AS id, 'replaced' AS value").write.format("delta").mode("overwrite").option(
        "replaceUsing", "id"
    ).save(str(path))
    after = _effective_row_tracking_from_parquet(path)
    assert after[2][0] > high_water_mark
    assert after[2][1] == 4
    assert after == {**before, 2: after[2]}
    assert len({rid for rid, _ in after.values()}) == len(after)
    assert _row_tracking_state(path)["preserved"][4] == "true"
    assert spark.table(table).columns == ["id", "value"]
    config = _effective(path, "metaData")["configuration"]
    commits = _commits(path)
    for version in (2, 3, 4):
        changes = [a["cdc"] for a in commits[version] if "cdc" in a]
        assert changes
        for change in changes:
            file = path / unquote(change["path"])
            assert file.stat().st_size == change["size"]
            names = pq.ParquetFile(file).schema_arrow.names
            assert config[_ROW_ID_COLUMN] not in names
            assert config[_ROW_COMMIT_VERSION_COLUMN] not in names
    feed = spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", 2).load(str(path))
    assert sorted(tuple(r) for r in feed.select("_commit_version", "id", "value", "_change_type").collect()) == [
        (2, 1, "a", "update_preimage"),
        (2, 1, "x", "update_postimage"),
        (3, 2, "b", "update_preimage"),
        (3, 2, "y", "update_postimage"),
        (3, 3, "c", "update_preimage"),
        (3, 3, "z", "update_postimage"),
        (3, 5, "e", "insert"),
        (4, 2, "replaced", "insert"),
        (4, 2, "y", "delete"),
    ]


def test_row_tracking_dml_keeps_colliding_data_and_materialized_columns(spark, tmp_path):
    path = tmp_path / "colliding_dml"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(
        f"CREATE TABLE {table} (id BIGINT, __sail_delta_row_id BIGINT, __sail_delta_row_commit_version BIGINT) "
        f"USING delta TBLPROPERTIES ({_ROW_TRACKING}, '{_ROW_ID_COLUMN}' = '__sail_operation_type', "
        f"'{_ROW_COMMIT_VERSION_COLUMN}' = '__sail_merge_source_metric')"
    ).collect()
    spark.sql(f"INSERT INTO {table} VALUES (1, 10, 11), (2, 20, 21), (3, 30, 31)").collect()
    before = _effective_row_tracking_from_parquet(path)
    spark.sql(f"UPDATE {table} SET __sail_delta_row_id = 12 WHERE id = 1").collect()
    spark.sql(
        f"MERGE INTO {table} AS t USING (SELECT 2L AS id) AS s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET __sail_delta_row_commit_version = 22"
    ).collect()
    assert _effective_row_tracking_from_parquet(path) == {1: (before[1][0], 2), 2: (before[2][0], 3), 3: before[3]}
    assert spark.table(table).orderBy("id").collect() == [(1, 12, 11), (2, 20, 22), (3, 30, 31)]


@pytest.mark.parametrize("deletion_vectors", ["false", "true"])
def test_row_tracking_dml_with_materialized_file_metadata_names(spark, tmp_path, deletion_vectors):
    path = tmp_path / "tracked_file_metadata"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(
        f"CREATE TABLE {table} (id BIGINT, value STRING) USING delta TBLPROPERTIES ({_ROW_TRACKING}, "
        f"'delta.enableDeletionVectors' = '{deletion_vectors}', '{_ROW_ID_COLUMN}' = '__sail_file_path', "
        f"'{_ROW_COMMIT_VERSION_COLUMN}' = '__sail_file_row_index')"
    ).collect()
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')").collect()
    first, second = _read_row_tracking(spark, path)
    spark.sql(f"UPDATE {table} SET value = 'x' WHERE id = 1").collect()
    spark.sql(
        f"MERGE INTO {table} AS t USING (SELECT 1L AS id) AS s ON t.id = s.id WHEN MATCHED THEN UPDATE SET value = 'y'"
    ).collect()
    assert _read_row_tracking(spark, path) == [(1, "y", first.row_id, 3), second]


@pytest.mark.parametrize("replace", ["using", "on"])
def test_row_tracking_dml_keeps_new_columns_during_schema_evolution(spark, tmp_path, replace):
    path = tmp_path / "evolving_dml"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING delta TBLPROPERTIES ({_ROW_TRACKING})").collect()
    spark.sql(f"INSERT INTO {table} VALUES (1), (2), (3)").collect()
    before = _effective_row_tracking_from_parquet(path)
    spark.sql(
        f"MERGE WITH SCHEMA EVOLUTION INTO {table} AS t USING "
        "(SELECT 1L AS id, 11L AS __sail_delta_row_id) AS s ON t.id = s.id WHEN MATCHED THEN UPDATE SET *"
    ).collect()
    assert _effective_row_tracking_from_parquet(path) == {**before, 1: (before[1][0], 2)}
    high_water_mark = _row_tracking_state(path)["high_water_mark"]
    options = {"replaceUsing": "id"} if replace == "using" else {"replaceOn": "t.id = s.id", "targetAlias": "t"}
    (
        spark.sql("SELECT 2L AS id, 22L AS __sail_delta_row_id, 23L AS __sail_delta_row_commit_version")
        .alias("s")
        .write.format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .options(**options)
        .save(str(path))
    )
    after = _effective_row_tracking_from_parquet(path)
    assert after[2][0] > high_water_mark
    assert after[2][1] == 3
    assert after == {1: (before[1][0], 2), 2: after[2], 3: before[3]}
    assert spark.table(table).orderBy("id").collect() == [(1, 11, None), (2, 22, 23), (3, None, None)]


def test_row_tracking_dataframe_writes(spark, tmp_path):
    path = tmp_path / "row_tracking"
    df = spark.createDataFrame([(1, "a"), (2, "b")], "id BIGINT, value STRING")
    df.write.format("delta").option("delta.enableRowTracking", "true").save(str(path))
    df.write.format("delta").mode("append").save(str(path))
    state = _row_tracking_state(path)
    assert state["high_water_mark"] == 3
    df.write.format("delta").mode("overwrite").save(str(path))
    state = _row_tracking_state(path)
    assert state["high_water_mark"] == 5
    assert sum(json.loads(add["stats"])["numRecords"] for add in state["active"].values()) == 2
    assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == [
        Row(id=1, value="a"),
        Row(id=2, value="b"),
    ]


@pytest.mark.parametrize("column", ["__sail_delta_row_id", "__sail_delta_row_commit_version"])
def test_row_tracking_replace_where_rejects_unsupported_schema_change(spark, tmp_path, column):
    path = tmp_path / "tracked_replace_where"
    df = spark.createDataFrame([(1, "a"), (2, "b")], "id BIGINT, value STRING").coalesce(1)
    df.write.format("delta").option("delta.enableRowTracking", "true").save(str(path))
    before = _read_row_tracking(spark, path)
    state = _row_tracking_state(path)
    # Replacing a field keeps the input width unchanged. Neither tracking alias
    # may stand in for the missing user field during schema alignment.
    with pytest.raises(Exception, match=f"Field '{column}' not found in old data schema"):
        (
            spark.sql(f"SELECT 1L AS id, 23L AS {column}")
            .write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", "id = 1")
            .option("mergeSchema", "true")
            .save(str(path))
        )
    assert _row_tracking_state(path) == state
    assert _read_row_tracking(spark, path) == before


def test_row_tracking_replace_on(spark, tmp_path):
    path = tmp_path / "tracked_replace_on"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(
        f"CREATE TABLE {target} (id BIGINT, value STRING) USING delta "
        f"TBLPROPERTIES ({_ROW_TRACKING}, 'delta.enableChangeDataFeed' = 'true')"
    )
    spark.createDataFrame([(1, "a"), (2, "b"), (3, "c")], "id BIGINT, value STRING").coalesce(1).write.format(
        "delta"
    ).mode("append").save(str(path))
    before = _effective_row_tracking_from_parquet(path)
    state = _row_tracking_state(path)
    assert len(state["active"]) == 1
    spark.sql(f"INSERT INTO {target} AS t REPLACE ON t.id <= s.id SELECT * FROM VALUES (2L, 'new') AS s(id, value)")
    after = _effective_row_tracking_from_parquet(path)
    assert set(after) == {2, 3}
    assert after[3] == before[3]
    assert after[2][0] > state["high_water_mark"]
    assert after[2][1] == 2
    assert _row_tracking_state(path)["preserved"][2] == "true"
    assert {r.id: (r.row_id, r.row_commit_version) for r in _read_row_tracking(spark, path)} == after
    feed = spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", 2).load(str(path))
    assert sorted(tuple(r) for r in feed.select("id", "value", "_change_type").collect()) == [
        (1, "a", "delete"),
        (2, "b", "delete"),
        (2, "new", "insert"),
    ]


def test_row_tracking_replace_where(spark, tmp_path):
    path = tmp_path / "row_tracking"
    df = spark.createDataFrame([(1, "a"), (2, "b")], "id BIGINT, value STRING").coalesce(1)
    df.write.format("delta").option("delta.enableRowTracking", "true").save(str(path))
    assert len(_row_tracking_state(path)["active"]) == 1
    before = _effective_row_tracking_from_parquet(path)
    (
        spark.createDataFrame([(1, "x")], "id BIGINT, value STRING")
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", "id = 1")
        .save(str(path))
    )
    state = _row_tracking_state(path)
    assert state["preserved"] == {0: "true", 1: "true"}
    after = _effective_row_tracking_from_parquet(path)
    assert after[2] == before[2]
    assert after[1][0] > 1
    assert after[1][1] == 1
    assert state["high_water_mark"] == 3
    assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == [
        Row(id=1, value="x"),
        Row(id=2, value="b"),
    ]


def test_row_tracking_write_to_overwrite(spark, tmp_path):
    name = _table_name("row_tracking_write_to_overwrite")
    path = tmp_path / "row_tracking"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, value STRING) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ({_ROW_TRACKING})"
    ).collect()
    try:
        spark.createDataFrame([(1, "a"), (2, "b")], "id BIGINT, value STRING").coalesce(1).writeTo(name).append()
        assert len(_row_tracking_state(path)["active"]) == 1
        before = _effective_row_tracking_from_parquet(path)
        spark.createDataFrame([(1, "x")], "id BIGINT, value STRING").writeTo(name).overwrite(F.col("id") == 1)
        state = _row_tracking_state(path)
        assert state["preserved"] == {0: "true", 1: "true", 2: "true"}
        after = _effective_row_tracking_from_parquet(path)
        assert after[2] == before[2]
        assert after[1][0] > 1
        assert after[1][1] == 2
        assert state["high_water_mark"] == 3
        assert spark.table(name).orderBy("id").collect() == [
            Row(id=1, value="x"),
            Row(id=2, value="b"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def test_row_tracking_with_checkpoints(spark, tmp_path):
    name = _table_name("row_tracking_checkpoints")
    path = tmp_path / "row_tracking"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, value STRING) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ({_ROW_TRACKING}, 'delta.checkpointInterval' = '2')"
    ).collect()
    try:
        for i in range(4):
            spark.sql(f"INSERT INTO {name} VALUES ({i}, 'v')").collect()
        checkpoints = sorted((path / "_delta_log").glob("*.checkpoint*.parquet"))
        assert checkpoints
        # The checkpoint has the row tracking information of the files and the metadata domain.
        checkpoint = pq.read_table(checkpoints[-1]).to_pylist()
        adds = [row["add"] for row in checkpoint if row.get("add") is not None]
        assert adds
        assert all(add["baseRowId"] is not None and add["defaultRowCommitVersion"] is not None for add in adds)
        domains = [row["domainMetadata"] for row in checkpoint if row.get("domainMetadata") is not None]
        assert [domain["domain"] for domain in domains] == ["delta.rowTracking"]
        # The files that are read from the checkpoint are removed with their row tracking information,
        # and new row IDs are above the high-water mark of the checkpoint.
        spark.sql(f"UPDATE {name} SET value = 'w' WHERE id < 2").collect()
        spark.sql(f"DELETE FROM {name} WHERE id = 3").collect()
        spark.sql(f"INSERT INTO {name} VALUES (10, 'v')").collect()
        _row_tracking_state(path)
        assert spark.table(name).orderBy("id").collect() == [
            Row(id=0, value="w"),
            Row(id=1, value="w"),
            Row(id=2, value="v"),
            Row(id=10, value="v"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


@pytest.mark.parametrize(
    "row_tracking_table",
    ["'delta.checkpointInterval' = '3'", _DELETION_VECTORS],
    ids=["checkpoint", "deletion-vector"],
    indirect=True,
)
def test_row_tracking_backfill(spark, row_tracking_table):
    name, path = row_tracking_table
    spark.sql(f"INSERT INTO {name} VALUES (1, 'a'), (2, 'b'), (3, 'c')").collect()
    spark.sql(f"INSERT INTO {name} VALUES (4, 'd')").collect()
    dv = "delta.enableDeletionVectors" in _effective(path, "metaData")["configuration"]
    if dv:
        spark.sql(f"DELETE FROM {name} WHERE id = 2").collect()
    active = {add.path: add.asDict() for add in _active_files(path)}
    assert len(active) == 2
    assert any(add["deletionVector"] for add in active.values()) == dv
    before = _tree(path)
    version = max(_commits(path)) + 1
    spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('DELTA.ENABLEROWTRACKING' = 'true')").collect()
    after = _tree(path)
    assert {key: data for key, data in after.items() if not key.startswith("_delta_log")} == {
        key: data for key, data in before.items() if not key.startswith("_delta_log")
    }
    actions = _commits(path)[version]
    info = next(a["commitInfo"] for a in actions if "commitInfo" in a)
    assert info["tags"]["rowTrackingEnablementOnly"] == "true"
    assert not any("remove" in action for action in actions)
    adds = [a["add"] for a in actions if "add" in a]
    assert len(adds) == len(active)
    assert {add["path"] for add in adds} == set(active)
    for add in adds:
        assert {"deletionVector": None, **add} == {
            **active[add["path"]],
            "baseRowId": add["baseRowId"],
            "defaultRowCommitVersion": version,
            "dataChange": False,
        }
    assert sorted(
        add["baseRowId"] + offset for add in adds for offset in range(json.loads(add["stats"])["numRecords"])
    ) == [0, 1, 2, 3]
    domain = _effective(path, "domainMetadata")
    assert domain["domain"] == "delta.rowTracking"
    assert json.loads(domain["configuration"])["rowIdHighWaterMark"] == 3
    crc = json.loads((path / "_delta_log" / f"{version:020d}.crc").read_bytes())
    assert crc["numFiles"] == 2
    assert crc["tableSizeBytes"] == sum(add["size"] for add in adds)
    if not dv:
        checkpoint = pq.read_table(path / "_delta_log" / f"{version:020d}.checkpoint.parquet").to_pylist()
        assert sorted(row["add"]["baseRowId"] for row in checkpoint if row["add"]) == sorted(
            add["baseRowId"] for add in adds
        )

    rows = _read_row_tracking(spark, path)
    assert [row.id for row in rows] == ([1, 3, 4] if dv else [1, 2, 3, 4])
    assert {row.row_commit_version for row in rows} == {version}
    configuration = _effective(path, "metaData")["configuration"]
    spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ({_ROW_TRACKING})").collect()
    assert _effective(path, "metaData")["configuration"] == configuration
    assert not any("add" in a or "domainMetadata" in a for a in _commits(path)[version + 1])
    spark.sql(f"INSERT INTO {name} VALUES (5, 'e')").collect()
    assert _read_row_tracking(spark, path) == [*rows, Row(id=5, value="e", row_id=4, row_commit_version=version + 2)]


@pytest.mark.parametrize("row_tracking_table", ["'delta.enableRowTracking' = 'false'"], indirect=True)
def test_row_tracking_backfill_after_protocol_upgrade(spark, row_tracking_table):
    name, path = row_tracking_table
    spark.sql(f"INSERT INTO {name} VALUES (1, 'a'), (2, 'b')").collect()
    spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('delta.feature.rowTracking' = 'supported')").collect()
    assert not any("add" in a or "domainMetadata" in a for a in _commits(path)[2])
    configuration = _effective(path, "metaData")["configuration"]
    spark.sql(f"INSERT INTO {name} VALUES (3, 'c')").collect()
    spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ({_ROW_TRACKING})").collect()
    assert _effective(path, "metaData")["configuration"] == {**configuration, "delta.enableRowTracking": "true"}
    (backfill,) = [a["add"] for a in _commits(path)[4] if "add" in a]
    assert backfill["path"] == next(a["add"]["path"] for a in _commits(path)[1] if "add" in a)
    assert _read_row_tracking(spark, path) == [(1, "a", 1, 4), (2, "b", 2, 4), (3, "c", 0, 3)]


@pytest.mark.parametrize("row_tracking_table", ["'delta.enableRowTracking' = 'false'"], indirect=True)
def test_row_tracking_backfill_after_suspension(spark, row_tracking_table):
    name, path = row_tracking_table
    spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ({_ROW_TRACKING})").collect()
    assert not any("add" in a or "domainMetadata" in a for a in _commits(path)[1])
    spark.sql(f"INSERT INTO {name} VALUES (1, 'a')").collect()
    spark.sql(
        f"ALTER TABLE {name} SET TBLPROPERTIES "
        "('delta.enableRowTracking' = 'false', 'delta.rowTrackingSuspended' = 'true')"
    ).collect()
    spark.sql(f"INSERT INTO {name} VALUES (2, 'b')").collect()
    before = _tree(path)
    with pytest.raises(Exception, match="DELTA_ROW_TRACKING_ILLEGAL_PROPERTY_COMBINATION"):
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ({_ROW_TRACKING})").collect()
    assert _tree(path) == before
    spark.sql(
        f"ALTER TABLE {name} SET TBLPROPERTIES ({_ROW_TRACKING}, 'delta.rowTrackingSuspended' = 'false')"
    ).collect()
    assert _read_row_tracking(spark, path) == [(1, "a", 0, 2), (2, "b", 1, 5)]


def test_row_tracking_backfill_batches_and_recovery(spark, tmp_path):
    path = tmp_path / "partial"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(f"CREATE TABLE {table} (id BIGINT, value STRING) USING delta PARTITIONED BY (value)").collect()
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')").collect()

    # A legacy file without statistics prevents the second batch from committing.
    log = path / "_delta_log"
    bad = next(a["add"] for a in _commits(path)[1] if a.get("add", {}).get("partitionValues") == {"value": "c"})
    del bad["stats"]
    (log / "00000000000000000002.json").write_text(json.dumps({"add": bad}) + "\n", encoding="utf-8")
    enable = f"ALTER TABLE {table} SET TBLPROPERTIES ({_ROW_TRACKING}, 'delta.enableChangeDataFeed' = 'true')"
    with (
        _settings(spark, **{"spark.databricks.delta.backfill.maxNumFiles": "2"}),
        pytest.raises(Exception, match=r"stats\.numRecords"),
    ):
        spark.sql(enable).collect()
    assert max(_commits(path)) == 3
    assert "rowTracking" in _effective(path, "protocol")["writerFeatures"]
    config = _effective(path, "metaData")["configuration"]
    assert "delta.enableRowTracking" not in config
    assert "delta.enableChangeDataFeed" not in config
    assert json.loads(_effective(path, "domainMetadata")["configuration"])["rowIdHighWaterMark"] == 1

    # Writes while disabled get fresh IDs. Remove the bad file, then retry ALTER.
    spark.sql(f"INSERT INTO {table} VALUES (5, 'e')").collect()
    spark.sql(f"DELETE FROM {table} WHERE value = 'c'").collect()
    spark.sql(enable).collect()
    assert _effective(path, "metaData")["configuration"]["delta.enableChangeDataFeed"] == "true"
    assert "rowTrackingEnablementOnly" not in _effective(path, "commitInfo")["tags"]
    assert _read_row_tracking(spark, path) == [(1, "a", 0, 3), (2, "b", 1, 3), (4, "d", 3, 6), (5, "e", 2, 4)]
    assert json.loads(_effective(path, "domainMetadata")["configuration"])["rowIdHighWaterMark"] == 3
    for version in (1, 3):
        assert spark.sql(f"SELECT id FROM {table} VERSION AS OF {version} ORDER BY id").collect() == [
            (1,),
            (2,),
            (3,),
            (4,),
        ]


@pytest.mark.parametrize("row_tracking_table", ["'delta.enableRowTracking' = 'false'"], indirect=True)
def test_row_tracking_backfill_file_limit(spark, row_tracking_table):
    name, path = row_tracking_table
    for i in range(3):
        spark.sql(f"INSERT INTO {name} VALUES ({i}, 'a')").collect()
    with _settings(spark, **{"spark.databricks.delta.rowTracking.backfill.maxNumFiles": "1"}):
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ({_ROW_TRACKING})").collect()
    commits = _commits(path)
    for i, version in enumerate((4, 5, 6)):
        actions = commits[version]
        info = next(a["commitInfo"] for a in actions if "commitInfo" in a)
        assert info["operation"] == "ROW TRACKING BACKFILL"
        assert info["operationParameters"] == {"batchId": str(i)}
        assert not any("metaData" in a or "remove" in a for a in actions)
        (add,) = [a["add"] for a in actions if "add" in a]
        assert (add["baseRowId"], add["defaultRowCommitVersion"], add["dataChange"]) == (i, version, False)
        crc = json.loads((path / "_delta_log" / f"{version:020d}.crc").read_bytes())
        assert crc["numFiles"] == 3
    assert not any("add" in a for a in commits[7])
    rows = _read_row_tracking(spark, path)
    assert sorted((r.row_id, r.row_commit_version) for r in rows) == [(0, 4), (1, 5), (2, 6)]


@pytest.mark.parametrize("row_tracking_table", ["'delta.enableRowTracking' = 'false'"], indirect=True)
def test_row_tracking_backfill_requires_record_count(spark, row_tracking_table):
    name, path = row_tracking_table
    spark.sql(f"INSERT INTO {name} VALUES (1, 'a')").collect()
    add = _effective(path, "add")
    del add["stats"]
    (path / "_delta_log" / "00000000000000000002.json").write_text(json.dumps({"add": add}) + "\n", encoding="utf-8")
    before = _tree(path)
    with pytest.raises(Exception, match=r"stats\.numRecords"):
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ({_ROW_TRACKING})").collect()
    assert _tree(path) == before
    assert spark.table(name).collect() == [(1, "a")]


@pytest.mark.integration
@pytest.mark.parametrize("sail_backfill", [True, False], ids=["sail", "delta-spark"])
def test_row_tracking_backfill_interop(spark, delta_jvm_spark, tmp_path, sail_backfill):
    path = tmp_path / "backfill"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    creator, enabler = (delta_jvm_spark, spark) if sail_backfill else (spark, delta_jvm_spark)
    creator.sql(f"CREATE TABLE {table} (id BIGINT, value STRING) USING DELTA").collect()
    creator.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')").collect()
    enabler.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ({_ROW_TRACKING})").collect()
    version = max(v for v, actions in _commits(path).items() if any("add" in a for a in actions))
    rows = _read_row_tracking(creator, path)
    assert [(row.id, row.value) for row in rows] == [(1, "a"), (2, "b")]
    assert sorted(row.row_id for row in rows) == [0, 1]
    assert {row.row_commit_version for row in rows} == {version}
    creator.sql(f"INSERT INTO {table} VALUES (3, 'c')").collect()
    assert _read_row_tracking(enabler, path) == [*rows, (3, "c", 2, max(_commits(path)))]


def test_table_with_row_tracking_property_without_the_feature_is_refused(spark, tmp_path):
    # As in Delta Spark, a table that sets the property without the feature cannot be written.
    name = _table_name("row_tracking_property_only")
    path = tmp_path / "row_tracking_property_only"
    spark.createDataFrame([(1,)], "id BIGINT").write.format("delta").save(str(path))
    assert "writerFeatures" not in _effective(path, "protocol")
    metadata = _effective(path, "metaData")
    metadata["configuration"] = {**metadata.get("configuration", {}), "delta.enableRowTracking": "true"}
    (path / "_delta_log" / "00000000000000000001.json").write_text(
        json.dumps({"metaData": metadata}) + "\n", encoding="utf-8"
    )
    spark.sql(f"CREATE TABLE {name} USING delta LOCATION '{escape_sql_string_literal(str(path))}'").collect()
    try:
        for statement in [
            f"INSERT INTO {name} VALUES (2)",
            f"ALTER TABLE {name} ADD COLUMNS (x INT)",
            f"ALTER TABLE {name} SET TBLPROPERTIES ('foo' = 'bar')",
            f"ALTER TABLE {name} ADD CONSTRAINT positive CHECK (id > 0)",
        ]:
            with pytest.raises(Exception, match=r"(?i)(RowTracking|row tracking)"):
                spark.sql(statement).collect()
        with pytest.raises(Exception, match=r"(?i)(RowTracking|row tracking)"):
            spark.createDataFrame([(3,)], "id BIGINT").write.format("delta").mode("overwrite").save(str(path))
        assert len(_commits(path)) == 2
        assert spark.table(name).collect() == [Row(id=1)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def test_row_tracking_materialized_columns_cannot_be_altered_or_collide(spark, tmp_path):
    # 1. Materialized row-tracking properties cannot be modified or unset via ALTER TABLE,
    # even when `spark.databricks.delta.allowArbitraryProperties.enabled = true`.
    rt_name = _table_name("rt_immutable_props")
    rt_path = tmp_path / "rt_immutable_props"
    plain_name = _table_name("plain_immutable_props")
    plain_path = tmp_path / "plain_immutable_props"
    spark.sql(
        f"CREATE TABLE {rt_name} (id BIGINT) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(rt_path))}' TBLPROPERTIES ({_ROW_TRACKING})"
    ).collect()
    spark.sql(
        f"CREATE TABLE {plain_name} (id BIGINT) USING delta LOCATION '{escape_sql_string_literal(str(plain_path))}'"
    ).collect()
    try:
        before_config = _effective(rt_path, "metaData")["configuration"]
        for allow_arbitrary in ("false", "true"):
            with _settings(spark, **{"spark.databricks.delta.allowArbitraryProperties.enabled": allow_arbitrary}):
                for key in (
                    _ROW_ID_COLUMN,
                    _ROW_ID_COLUMN.upper(),
                    _ROW_COMMIT_VERSION_COLUMN,
                    _ROW_COMMIT_VERSION_COLUMN.lower(),
                ):
                    with pytest.raises(Exception, match=r"Cannot modify table property"):
                        spark.sql(f"ALTER TABLE {rt_name} SET TBLPROPERTIES ('{key}' = '_hijacked')").collect()
                    with pytest.raises(Exception, match=r"Cannot modify table property"):
                        spark.sql(f"ALTER TABLE {plain_name} SET TBLPROPERTIES ('{key}' = '_hijacked')").collect()

        # Even after disabling row tracking on the table, UNSET must still be rejected.
        spark.sql(f"ALTER TABLE {rt_name} SET TBLPROPERTIES ('delta.enableRowTracking' = 'false')").collect()
        for allow_arbitrary in ("false", "true"):
            with _settings(spark, **{"spark.databricks.delta.allowArbitraryProperties.enabled": allow_arbitrary}):
                for key in (_ROW_ID_COLUMN, _ROW_COMMIT_VERSION_COLUMN):
                    with pytest.raises(Exception, match=r"Cannot unset table property"):
                        spark.sql(f"ALTER TABLE {rt_name} UNSET TBLPROPERTIES ('{key}')").collect()

        after_config = _effective(rt_path, "metaData")["configuration"]
        assert after_config[_ROW_ID_COLUMN] == before_config[_ROW_ID_COLUMN]
        assert after_config[_ROW_COMMIT_VERSION_COLUMN] == before_config[_ROW_COMMIT_VERSION_COLUMN]
        assert _ROW_ID_COLUMN not in _effective(plain_path, "metaData")["configuration"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {rt_name}").collect()
        spark.sql(f"DROP TABLE IF EXISTS {plain_name}").collect()

    # 2. CREATE TABLE rejects materialized column names that collide with table columns,
    # are empty/whitespace, or are identical to each other.
    bad_props = [
        (f"{_ROW_TRACKING}, '{_ROW_ID_COLUMN}' = 'id'", r"conflicts"),
        (f"{_ROW_TRACKING}, '{_ROW_ID_COLUMN}' = 'ID'", r"conflicts"),
        (f"'delta.feature.rowTracking' = 'supported', '{_ROW_COMMIT_VERSION_COLUMN}' = 'id'", r"conflicts"),
        (f"'delta.feature.rowTracking' = 'supported', '{_ROW_COMMIT_VERSION_COLUMN}' = 'ID'", r"conflicts"),
        (f"{_ROW_TRACKING}, '{_ROW_ID_COLUMN}' = ''", r"must not be empty"),
        (f"{_ROW_TRACKING}, '{_ROW_COMMIT_VERSION_COLUMN}' = '   '", r"must not be empty"),
        (
            f"{_ROW_TRACKING}, '{_ROW_ID_COLUMN}' = '_same', '{_ROW_COMMIT_VERSION_COLUMN}' = '_same'",
            r"must not have the same column name",
        ),
        (
            f"{_ROW_TRACKING}, '{_ROW_ID_COLUMN}' = '_Same_Col', '{_ROW_COMMIT_VERSION_COLUMN}' = '_same_col'",
            r"must not have the same column name",
        ),
    ]
    for index, (props_sql, pattern) in enumerate(bad_props):
        bad_name = _table_name(f"rt_bad_mat_{index}")
        bad_path = tmp_path / f"rt_bad_mat_{index}"
        try:
            with pytest.raises(Exception, match=pattern):
                spark.sql(
                    f"CREATE TABLE {bad_name} (id BIGINT) USING delta "
                    f"LOCATION '{escape_sql_string_literal(str(bad_path))}' TBLPROPERTIES ({props_sql})"
                ).collect()
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {bad_name}").collect()

    # 3. ALTER TABLE ADD COLUMNS rejects case-insensitive collisions with materialized column names
    # (both on unmapped tables and on column-mapped mode='name' tables).
    for cm_label, cm_prop in [("unmapped", ""), ("mapped", ", 'delta.columnMapping.mode' = 'name'")]:
        col_name = _table_name(f"rt_alter_case_{cm_label}")
        col_path = tmp_path / f"rt_alter_case_{cm_label}"
        spark.sql(
            f"CREATE TABLE {col_name} (id BIGINT) USING delta "
            f"LOCATION '{escape_sql_string_literal(str(col_path))}' TBLPROPERTIES ("
            f"{_ROW_TRACKING}, '{_ROW_ID_COLUMN}' = '_Mat_Row_Id', "
            f"'{_ROW_COMMIT_VERSION_COLUMN}' = '_Mat_Commit_Ver'{cm_prop})"
        ).collect()
        try:
            for colliding in ("_mat_row_id", "_MAT_ROW_ID", "_mat_commit_ver", "_MAT_COMMIT_VER"):
                with pytest.raises(Exception, match=r"(?i)conflict"):
                    spark.sql(f"ALTER TABLE {col_name} ADD COLUMNS ({colliding} BIGINT)").collect()
            assert list(_commits(col_path)) == [0]
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {col_name}").collect()


def test_row_tracking_supported_suspended_and_property_validation(spark, tmp_path):
    # 1. `delta.feature.rowTracking = supported` alone assigns row IDs and omits preserved tag.
    supported_name = _table_name("rt_supported")
    supported_path = tmp_path / "rt_supported"
    spark.sql(
        f"CREATE TABLE {supported_name} (id BIGINT) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(supported_path))}' "
        "TBLPROPERTIES ('delta.feature.rowTracking' = 'supported')"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {supported_name} VALUES (1), (2), (3)").collect()
        actions = _commits(supported_path)[1]
        (add,) = [a["add"] for a in actions if "add" in a]
        assert add["baseRowId"] == 0
        assert add["defaultRowCommitVersion"] == 1
        (domain,) = [a["domainMetadata"] for a in actions if "domainMetadata" in a]
        assert json.loads(domain["configuration"])["rowIdHighWaterMark"] == 2
        (info,) = [a["commitInfo"] for a in actions if "commitInfo" in a]
        assert (info.get("tags") or {}).get("delta.rowTracking.preserved") is None
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {supported_name}").collect()

    # 2. Suspended row tracking (with or without the feature) emits no baseRowId or domain metadata,
    # and suspending an existing RT + DV table strips row IDs from recommitted and fresh Add actions.
    suspended_name = _table_name("rt_suspended")
    suspended_path = tmp_path / "rt_suspended"
    spark.sql(
        f"CREATE TABLE {suspended_name} (id BIGINT, value STRING) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(suspended_path))}' "
        f"TBLPROPERTIES ({_ROW_TRACKING}, {_DELETION_VECTORS})"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {suspended_name} VALUES (1, 'a'), (2, 'b')").collect()
        spark.sql(
            f"ALTER TABLE {suspended_name} SET TBLPROPERTIES "
            "('delta.enableRowTracking' = 'false', 'delta.rowTrackingSuspended' = 'true')"
        ).collect()
        spark.sql(f"DELETE FROM {suspended_name} WHERE id = 1").collect()
        delete_actions = _commits(suspended_path)[max(_commits(suspended_path))]
        for action in delete_actions:
            if "add" in action:
                assert action["add"].get("baseRowId") is None
                assert action["add"].get("defaultRowCommitVersion") is None
            assert action.get("domainMetadata", {}).get("domain") != "delta.rowTracking"
        spark.sql(f"INSERT INTO {suspended_name} VALUES (3, 'c')").collect()
        insert_actions = _commits(suspended_path)[max(_commits(suspended_path))]
        (add,) = [a["add"] for a in insert_actions if "add" in a]
        assert add.get("baseRowId") is None
        assert add.get("defaultRowCommitVersion") is None
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {suspended_name}").collect()

    # Suspended alone does not add the rowTracking feature.
    plain_susp_path = tmp_path / "rt_plain_suspended"
    spark.createDataFrame([(1,)], "id BIGINT").write.format("delta").option("delta.rowTrackingSuspended", "true").save(
        str(plain_susp_path)
    )
    assert "rowTracking" not in (_effective(plain_susp_path, "protocol").get("writerFeatures") or [])

    # 3. Mutual exclusion, invalid booleans, case-insensitive canonicalization, and plain ALTER.
    bad_combo_name = _table_name("rt_bad_combo")
    bad_combo_path = tmp_path / "rt_bad_combo"
    try:
        with pytest.raises(Exception, match=r"cannot both be true"):
            spark.sql(
                f"CREATE TABLE {bad_combo_name} (id BIGINT) USING delta "
                f"LOCATION '{escape_sql_string_literal(str(bad_combo_path))}' "
                f"TBLPROPERTIES ({_ROW_TRACKING}, 'delta.rowTrackingSuspended' = 'true')"
            ).collect()
        with pytest.raises(Exception, match=r"invalid boolean value"):
            spark.sql(
                f"CREATE TABLE {bad_combo_name} (id BIGINT) USING delta "
                f"LOCATION '{escape_sql_string_literal(str(bad_combo_path))}' "
                "TBLPROPERTIES ('delta.enableRowTracking' = 'not_a_bool')"
            ).collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {bad_combo_name}").collect()

    canon_name = _table_name("rt_canon")
    canon_path = tmp_path / "rt_canon"
    spark.sql(
        f"CREATE TABLE {canon_name} (id BIGINT) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(canon_path))}' "
        "TBLPROPERTIES ('delta.enablerowtracking' = 'true')"
    ).collect()
    try:
        assert _effective(canon_path, "metaData")["configuration"]["delta.enableRowTracking"] == "true"
        with pytest.raises(Exception, match=r"invalid boolean value"):
            spark.sql(
                f"ALTER TABLE {canon_name} SET TBLPROPERTIES ('delta.rowTrackingSuspended' = 'not_a_bool')"
            ).collect()
        # Tombstoned delta.rowTracking domain is ignored on subsequent writes.
        v_tomb = max(_commits(canon_path)) + 1
        (canon_path / "_delta_log" / f"{v_tomb:020d}.json").write_text(
            json.dumps(
                {
                    "domainMetadata": {
                        "domain": "delta.rowTracking",
                        "configuration": json.dumps({"rowIdHighWaterMark": 42}),
                        "removed": True,
                    }
                }
            )
            + "\n",
            encoding="utf-8",
        )
        spark.sql(f"INSERT INTO {canon_name} VALUES (10)").collect()
        (add,) = [a["add"] for a in _commits(canon_path)[v_tomb + 1] if "add" in a]
        assert add["baseRowId"] == 0
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {canon_name}").collect()

    # 4. Hand-crafted protocol with `rowTracking` but missing `domainMetadata` is refused.
    missing_dm_path = tmp_path / "rt_missing_dm"
    spark.createDataFrame([(1,)], "id BIGINT").write.format("delta").save(str(missing_dm_path))
    broken_protocol = {
        **_effective(missing_dm_path, "protocol"),
        "minWriterVersion": 7,
        "writerFeatures": ["rowTracking"],
    }
    (missing_dm_path / "_delta_log" / "00000000000000000001.json").write_text(
        json.dumps({"protocol": broken_protocol}) + "\n", encoding="utf-8"
    )
    with pytest.raises(Exception, match=r"(?i)domainMetadata|domain metadata"):
        spark.createDataFrame([(2,)], "id BIGINT").write.format("delta").mode("append").save(str(missing_dm_path))


def test_row_tracking_enable_on_replace_empty_and_rtas(spark, tmp_path):
    # Pure-Sail coverage of enabling row tracking via empty REPLACE and RTAS (runs on PR CI).
    name = _table_name("rt_enable_replace")
    path = tmp_path / "rt_enable_replace"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT) USING delta LOCATION '{escape_sql_string_literal(str(path))}'"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1), (2)").collect()
        before = max(_commits(path))
        spark.sql(
            f"REPLACE TABLE {name} (id BIGINT) USING delta LOCATION '{escape_sql_string_literal(str(path))}' "
            f"TBLPROPERTIES ({_ROW_TRACKING})"
        ).collect()
        replace_actions = _commits(path)[before + 1]
        assert not any("domainMetadata" in a for a in replace_actions)
        removes = [a["remove"] for a in replace_actions if "remove" in a]
        assert removes
        assert all(r.get("baseRowId") is None for r in removes)

        spark.sql(f"INSERT INTO {name} VALUES (10), (11)").collect()
        (add,) = [a["add"] for a in _commits(path)[before + 2] if "add" in a]
        assert add["baseRowId"] == 0
        assert add["defaultRowCommitVersion"] == before + 2

        # RTAS on an already-tracked table continues HWM and sets preserved = true.
        spark.sql(
            f"REPLACE TABLE {name} USING delta LOCATION '{escape_sql_string_literal(str(path))}' "
            "AS SELECT CAST(id AS BIGINT) AS id FROM VALUES (20), (21), (22) AS t(id)"
        ).collect()
        rtas_actions = _commits(path)[before + 3]
        (rtas_add,) = [a["add"] for a in rtas_actions if "add" in a]
        assert rtas_add["baseRowId"] == 2
        assert rtas_add["defaultRowCommitVersion"] == before + 3
        (info,) = [a["commitInfo"] for a in rtas_actions if "commitInfo" in a]
        assert info["tags"]["delta.rowTracking.preserved"] == "true"
        assert spark.table(name).orderBy("id").collect() == [Row(id=20), Row(id=21), Row(id=22)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def _write_crafted_row_tracking_v0(
    path: Path,
    domain_configuration: str | None = None,
    *,
    configuration: dict[str, str] | None = None,
) -> None:
    log_dir = path / "_delta_log"
    log_dir.mkdir(parents=True, exist_ok=True)
    protocol = {
        "protocol": {
            "minReaderVersion": 1,
            "minWriterVersion": 7,
            "writerFeatures": ["appendOnly", "invariants", "rowTracking", "domainMetadata"],
        }
    }
    schema = {
        "type": "struct",
        "fields": [{"name": "id", "type": "long", "nullable": True, "metadata": {}}],
    }
    effective_configuration = (
        configuration
        if configuration is not None
        else {
            "delta.enableRowTracking": "true",
            _ROW_ID_COLUMN: "_row-id-col-crafted",
            _ROW_COMMIT_VERSION_COLUMN: "_row-commit-version-col-crafted",
        }
    )
    metadata = {
        "metaData": {
            "id": str(uuid.uuid4()),
            "format": {"provider": "parquet", "options": {}},
            "schemaString": json.dumps(schema),
            "partitionColumns": [],
            "configuration": effective_configuration,
            "createdTime": 0,
        }
    }
    actions: list[dict[str, object]] = [protocol, metadata]
    if domain_configuration is not None:
        actions.append(
            {
                "domainMetadata": {
                    "domain": "delta.rowTracking",
                    "configuration": domain_configuration,
                    "removed": False,
                }
            }
        )
    (log_dir / "00000000000000000000.json").write_text(
        "\n".join(json.dumps(action) for action in actions) + "\n",
        encoding="utf-8",
    )


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.5.0/spark/src/test/scala/org/apache/spark/sql/delta/rowtracking/RowTrackingReadWriteSuite.scala#L147-L205
@pytest.mark.parametrize("replay", [False, True], ids=["eager", "replay"])
def test_row_tracking_reads_mixed_materialized_columns(spark, tmp_path, replay):
    path = tmp_path / "mixed"
    _write_crafted_row_tracking_v0(path, '{"rowIdHighWaterMark":99}')
    config = _effective(path, "metaData")["configuration"]
    data = {
        "id": [10, 11, 12, 13],
        config[_ROW_ID_COLUMN]: [7, None, 8, None],
        config[_ROW_COMMIT_VERSION_COLUMN]: [0, 0, None, None],
    }
    actions = []
    for base, columns in [(100, data), (104, {"id": [14, 15]})]:
        file = path / f"part-{base}.parquet"
        pq.write_table(pa.table(columns), file, row_group_size=2)
        actions.append(
            {
                "add": {
                    "path": file.name,
                    "partitionValues": {},
                    "size": file.stat().st_size,
                    "modificationTime": 0,
                    "dataChange": True,
                    "baseRowId": base,
                    "defaultRowCommitVersion": 1,
                    "stats": json.dumps({"numRecords": len(columns["id"])}),
                }
            }
        )
    actions.append(
        {
            "domainMetadata": {
                "domain": "delta.rowTracking",
                "configuration": '{"rowIdHighWaterMark":105}',
                "removed": False,
            }
        }
    )
    (path / "_delta_log" / "00000000000000000001.json").write_text(
        "".join(json.dumps(action) + "\n" for action in actions), encoding="utf-8"
    )

    df = spark.read.format("delta").option("metadataAsDataRead", replay).load(str(path))
    assert df.columns == ["id"]
    expected = [(10, 7, 0), (11, 101, 0), (12, 8, 1), (13, 103, 1), (14, 104, 1), (15, 105, 1)]
    assert df.select("id", "_metadata.row_id", "_metadata.row_commit_version").orderBy("id").collect() == expected
    assert df.select("_metadata.row_id").orderBy("row_id").collect() == [(7,), (8,), (101,), (103,), (104,), (105,)]
    assert df.select("_metadata.row_commit_version").orderBy("row_commit_version").collect() == [
        (0,),
        (0,),
        (1,),
        (1,),
        (1,),
        (1,),
    ]
    assert df.where("_metadata.row_id >= 100 AND _metadata.row_commit_version = 1").orderBy("id").collect() == [
        (13,),
        (14,),
        (15,),
    ]
    filtered = df.where("id >= 12").selectExpr(
        "id", "_metadata.row_id", "_metadata.file_name", "input_file_name() AS path"
    )
    rows = filtered.orderBy("id").collect()
    assert [(row.id, row.row_id) for row in rows] == [(12, 8), (13, 103), (14, 104), (15, 105)]
    for row in rows:
        assert row.file_name == ("part-100.parquet" if row.id < 14 else "part-104.parquet")
        assert row.path.endswith(row.file_name)


# SPDX-SnippetEnd


def test_row_tracking_parses_numeric_and_string_high_water_mark_and_rejects_malformed(spark, tmp_path):
    # String-encoded `"rowIdHighWaterMark": "42"` in crafted v0 JSON -> SQL INSERT assigns baseRowId == 43.
    str_path = tmp_path / "hwm_string_42"
    str_name = _table_name("rt_hwm_string")
    _write_crafted_row_tracking_v0(str_path, '{"rowIdHighWaterMark":"42"}')
    spark.sql(f"CREATE TABLE {str_name} USING delta LOCATION '{escape_sql_string_literal(str(str_path))}'").collect()
    try:
        spark.sql(f"INSERT INTO {str_name} VALUES (100)").collect()
        v1_actions = _commits(str_path)[1]
        (add,) = [a["add"] for a in v1_actions if "add" in a]
        assert add["baseRowId"] == 43
        assert add["defaultRowCommitVersion"] == 1
        (domain,) = [a["domainMetadata"] for a in v1_actions if "domainMetadata" in a]
        assert json.loads(domain["configuration"]) == {"rowIdHighWaterMark": 43}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {str_name}").collect()

    # Numeric `42` and `-1` high-water marks advance to `43` and `0` respectively.
    single_row = spark.createDataFrame([(100,)], "id BIGINT").coalesce(1)
    for label, domain_config, expected_base_row_id in [
        ("num_42", '{"rowIdHighWaterMark":42}', 43),
        ("num_neg1", '{"rowIdHighWaterMark":-1}', 0),
    ]:
        case_path = tmp_path / f"hwm_{label}"
        _write_crafted_row_tracking_v0(case_path, domain_config)
        single_row.write.format("delta").mode("append").save(str(case_path))
        v1_actions = _commits(case_path)[1]
        (add,) = [a["add"] for a in v1_actions if "add" in a]
        assert add["baseRowId"] == expected_base_row_id
        assert add["defaultRowCommitVersion"] == 1
        (domain,) = [a["domainMetadata"] for a in v1_actions if "domainMetadata" in a]
        assert json.loads(domain["configuration"]) == {"rowIdHighWaterMark": expected_base_row_id}

    # Missing, non-integer, float, boolean, overflow, and syntactically malformed HWM values fail closed.
    for index, (bad_config, pattern) in enumerate(
        [
            ("{}", r"missing rowIdHighWaterMark"),
            ('{"rowIdHighWaterMark":"not-an-int"}', r"integer string"),
            ('{"rowIdHighWaterMark":1.5}', r"representable as i64"),
            ('{"rowIdHighWaterMark":true}', r"JSON number or string"),
            ('{"rowIdHighWaterMark":999999999999999999999999}', r"representable as i64"),
            ('{"rowIdHighWaterMark":-2}', r"(?i)-1|negative|invalid|high.?water"),
            ('{"rowIdHighWaterMark":"-2"}', r"(?i)-1|negative|invalid|high.?water"),
            ("{", r"EOF while parsing"),
        ]
    ):
        bad_path = tmp_path / f"hwm_invalid_{index}"
        _write_crafted_row_tracking_v0(bad_path, bad_config)
        with pytest.raises(Exception, match=pattern):
            single_row.write.format("delta").mode("append").save(str(bad_path))
        assert list(_commits(bad_path)) == [0]


def test_row_tracking_rejects_missing_materialized_column_names_on_corrupt_log(spark, tmp_path):
    """A table whose v0 metadata enables row tracking while omitting either materialized
    column name must fail commit-time validation on subsequent writes or property alters."""
    single_row = spark.createDataFrame([(1,)], "id BIGINT").coalesce(1)
    cases = [
        ("missing_both", {"delta.enableRowTracking": "true"}, _ROW_ID_COLUMN),
        (
            "missing_row_id",
            {"delta.enableRowTracking": "true", _ROW_COMMIT_VERSION_COLUMN: "_rcv"},
            _ROW_ID_COLUMN,
        ),
        (
            "missing_commit_version",
            {"delta.enableRowTracking": "true", _ROW_ID_COLUMN: "_rid"},
            _ROW_COMMIT_VERSION_COLUMN,
        ),
    ]
    for label, configuration, expected_missing in cases:
        corrupt_path = tmp_path / f"rt_corrupt_{label}"
        _write_crafted_row_tracking_v0(corrupt_path, configuration=configuration)
        with pytest.raises(Exception, match=rf"{expected_missing}.*required"):
            single_row.write.format("delta").mode("append").save(str(corrupt_path))
        assert list(_commits(corrupt_path)) == [0]


def test_domain_metadata_crc_fallback_and_empty_array(spark, tmp_path):
    # 1. Table with rowTracking + clustering + custom domain whose `.crc` omits optional `domainMetadata`
    # must fall back to log replay on append and preserve all live domains across full-replay UPDATE + append.
    name = _table_name("crc_domain_fallback")
    path = tmp_path / "crc_domain_fallback"
    spark.sql(
        f"CREATE TABLE {name} (c1 BIGINT, c2 BIGINT, c3 BIGINT) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ({_ROW_TRACKING}, 'delta.dataSkippingNumIndexedCols' = '0')"
    ).collect()
    try:
        protocol = _effective(path, "protocol")
        writer_features = sorted(set(protocol["writerFeatures"]) | {"clustering", "domainMetadata"})
        v1 = max(_commits(path)) + 1
        (path / "_delta_log" / f"{v1:020d}.json").write_text(
            json.dumps({"protocol": {**protocol, "writerFeatures": writer_features}})
            + "\n"
            + json.dumps(
                {
                    "domainMetadata": {
                        "domain": "delta.clustering",
                        "configuration": json.dumps({"clusteringColumns": [["c3"]]}),
                        "removed": False,
                    }
                }
            )
            + "\n"
            + json.dumps(
                {
                    "domainMetadata": {
                        "domain": "com.example.meta",
                        "configuration": json.dumps({"owner": "test"}),
                        "removed": False,
                    }
                }
            )
            + "\n",
            encoding="utf-8",
        )
        spark.sql(f"INSERT INTO {name} VALUES (1, 2, 10), (3, 4, 20), (5, 6, 30)").collect()
        v2 = max(_commits(path))
        crc_v2 = path / "_delta_log" / f"{v2:020d}.crc"
        assert crc_v2.is_file()
        crc_data = json.loads(crc_v2.read_text(encoding="utf-8"))
        crc_data.pop("domainMetadata", None)
        crc_v2.write_text(json.dumps(crc_data), encoding="utf-8")

        # Fresh append via path must fall back to log replay, continue baseRowId=3, collect c3 stats,
        # and emit all 3 live domains into the next `.crc`.
        spark.createDataFrame([(7, 8, 60), (9, 10, 70)], "c1 BIGINT, c2 BIGINT, c3 BIGINT").coalesce(1).write.format(
            "delta"
        ).mode("append").save(str(path))
        v3 = max(_commits(path))
        (add_v3,) = [a["add"] for a in _commits(path)[v3] if "add" in a]
        assert add_v3["baseRowId"] == 3
        stats_v3 = json.loads(add_v3["stats"])
        assert stats_v3["minValues"] == {"c3": 60}
        assert stats_v3["maxValues"] == {"c3": 70}
        crc_v3 = json.loads((path / "_delta_log" / f"{v3:020d}.crc").read_text(encoding="utf-8"))
        assert {d["domain"] for d in crc_v3["domainMetadata"]} == {
            "com.example.meta",
            "delta.clustering",
            "delta.rowTracking",
        }

        # Strip domainMetadata again, run full-replay UPDATE, then append again.
        crc_v3.pop("domainMetadata", None)
        (path / "_delta_log" / f"{v3:020d}.crc").write_text(json.dumps(crc_v3), encoding="utf-8")
        spark.sql(f"UPDATE {name} SET c3 = 15 WHERE c1 = 1").collect()
        v4 = max(_commits(path))
        crc_v4 = json.loads((path / "_delta_log" / f"{v4:020d}.crc").read_text(encoding="utf-8"))
        assert {d["domain"] for d in crc_v4["domainMetadata"]} == {
            "com.example.meta",
            "delta.clustering",
            "delta.rowTracking",
        }
        spark.createDataFrame([(11, 12, 80)], "c1 BIGINT, c2 BIGINT, c3 BIGINT").write.format("delta").mode(
            "append"
        ).save(str(path))
        v5 = max(_commits(path))
        (add_v5,) = [a["add"] for a in _commits(path)[v5] if "add" in a]
        assert json.loads(add_v5["stats"])["minValues"] == {"c3": 80}
        crc_v5 = json.loads((path / "_delta_log" / f"{v5:020d}.crc").read_text(encoding="utf-8"))
        assert {d["domain"] for d in crc_v5["domainMetadata"]} == {
            "com.example.meta",
            "delta.clustering",
            "delta.rowTracking",
        }
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()

    # 2. domainMetadata-enabled table with zero active domains writes `"domainMetadata": []`
    # and supports CRC fast-path inspection; disabling `delta.writeChecksumFile.enabled` takes
    # effect on the same ALTER commit.
    dm_name = _table_name("crc_empty_domains")
    dm_path = tmp_path / "crc_empty_domains"
    spark.sql(
        f"CREATE TABLE {dm_name} (id BIGINT) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(dm_path))}' "
        "TBLPROPERTIES ('delta.feature.domainMetadata' = 'supported')"
    ).collect()
    try:
        v0_crc = json.loads((dm_path / "_delta_log" / "00000000000000000000.crc").read_text(encoding="utf-8"))
        assert v0_crc["domainMetadata"] == []
        spark.sql(f"INSERT INTO {dm_name} VALUES (1), (2)").collect()
        v1_crc = json.loads((dm_path / "_delta_log" / "00000000000000000001.crc").read_text(encoding="utf-8"))
        assert v1_crc["domainMetadata"] == []

        # Disabling writeChecksumFile in commit v2 suppresses writing 000...2.crc on that commit.
        spark.sql(f"ALTER TABLE {dm_name} SET TBLPROPERTIES ('delta.writeChecksumFile.enabled' = 'false')").collect()
        assert not (dm_path / "_delta_log" / "00000000000000000002.crc").exists()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {dm_name}").collect()

    # Deleting v0.json (which carries protocol & metadata) while keeping v1.json (add-only) and
    # v1.crc (`"domainMetadata": []`) proves append succeeds via the CRC fast path (and fails
    # via log-replay fallback once `domainMetadata` is stripped from v2.crc).
    fast_path = tmp_path / "crc_empty_domains_fast_path"
    fast_name = _table_name("crc_empty_domains_fast")
    spark.sql(
        f"CREATE TABLE {fast_name} (id BIGINT) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(fast_path))}' "
        "TBLPROPERTIES ('delta.feature.domainMetadata' = 'supported')"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {fast_name} VALUES (1), (2)").collect()
        v1_actions = _commits(fast_path)[1]
        assert not any("protocol" in a or "metaData" in a for a in v1_actions)
        (fast_path / "_delta_log" / "00000000000000000000.json").unlink()
        spark.createDataFrame([(3,)], "id BIGINT").write.format("delta").mode("append").save(str(fast_path))
        v2_crc_path = fast_path / "_delta_log" / "00000000000000000002.crc"
        v2_crc = json.loads(v2_crc_path.read_text(encoding="utf-8"))
        assert v2_crc["domainMetadata"] == []

        # Negative control: stripping `domainMetadata` from all CRC files forces log-replay fallback,
        # which fails without v0.json.
        for v in (0, 1, 2):
            crc_p = fast_path / "_delta_log" / f"{v:020d}.crc"
            data = json.loads(crc_p.read_text(encoding="utf-8"))
            data.pop("domainMetadata", None)
            crc_p.write_text(json.dumps(data), encoding="utf-8")
        with pytest.raises(Exception, match=r"Missing commit file"):
            spark.createDataFrame([(4,)], "id BIGINT").write.format("delta").mode("append").save(str(fast_path))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {fast_name}").collect()

    plain_path = tmp_path / "crc_no_dm_feature"
    spark.createDataFrame([(1,)], "id BIGINT").write.format("delta").save(str(plain_path))
    plain_crc = json.loads((plain_path / "_delta_log" / "00000000000000000000.crc").read_text(encoding="utf-8"))
    assert "domainMetadata" not in plain_crc


def test_replace_table_retains_in_commit_timestamp_enablement_for_time_travel(spark, tmp_path):
    name = _table_name("ict_replace_retain")
    path = tmp_path / "ict_replace_retain"
    # v0: created without in-commit timestamps; pin mtime 60s in the past for deterministic time travel.
    spark.createDataFrame([(1,)], "id BIGINT").write.format("delta").save(str(path))
    v0_file = path / "_delta_log" / "00000000000000000000.json"
    t0_sec = int(time.time()) - 60
    os.utime(v0_file, (t0_sec, t0_sec))

    spark.sql(f"CREATE TABLE {name} USING delta LOCATION '{escape_sql_string_literal(str(path))}'").collect()
    try:
        # v1: enable ICT on existing table -> records enablement version 1 and enablement timestamp.
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'true')").collect()
        v1_cfg = _effective(path, "metaData")["configuration"]
        assert v1_cfg["delta.inCommitTimestampEnablementVersion"] == "1"
        enablement_ts = v1_cfg["delta.inCommitTimestampEnablementTimestamp"]

        # v2: DDL REPLACE TABLE keeping ICT enabled constructs fresh metadata without enablement
        # keys and must retain enablement version & timestamp from v1.
        spark.sql(
            f"REPLACE TABLE {name} (id BIGINT) USING delta LOCATION '{escape_sql_string_literal(str(path))}' "
            "TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'true')"
        ).collect()
        v2_cfg = _effective(path, "metaData")["configuration"]
        assert v2_cfg["delta.inCommitTimestampEnablementVersion"] == "1"
        assert v2_cfg["delta.inCommitTimestampEnablementTimestamp"] == enablement_ts

        spark.sql(f"INSERT INTO {name} VALUES (3)").collect()

        # Even exact copies of the enablement provenance are internal in Delta 4.5.
        commits_before_bad = _commits(path)
        for key in ("delta.inCommitTimestampEnablementVersion", "delta.inCommitTimestampEnablementTimestamp"):
            with pytest.raises(Exception, match="Cannot modify or partially unset"):
                spark.sql(f"ALTER TABLE {name} UNSET TBLPROPERTIES ('{key}')").collect()
        for bad_sql in [
            (
                f"REPLACE TABLE {name} (id BIGINT) USING delta LOCATION '{escape_sql_string_literal(str(path))}' "
                "TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'true', "
                "'delta.inCommitTimestampEnablementVersion' = '1', "
                f"'delta.inCommitTimestampEnablementTimestamp' = '{enablement_ts}')"
            ),
            f"ALTER TABLE {name} SET TBLPROPERTIES ('delta.inCommitTimestampEnablementVersion' = '999')",
            (
                f"REPLACE TABLE {name} (id BIGINT) USING delta LOCATION '{escape_sql_string_literal(str(path))}' "
                "TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'true', "
                "'delta.inCommitTimestampEnablementVersion' = '1')"
            ),
            (
                f"REPLACE TABLE {name} (id BIGINT) USING delta LOCATION '{escape_sql_string_literal(str(path))}' "
                "TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'true', "
                "'delta.inCommitTimestampEnablementVersion' = '999', "
                f"'delta.inCommitTimestampEnablementTimestamp' = '{enablement_ts}')"
            ),
        ]:
            with pytest.raises(Exception, match="DELTA_CANNOT_MODIFY_TABLE_PROPERTY"):
                spark.sql(bad_sql).collect()
        assert _commits(path) == commits_before_bad

        # Time travel to a timestamp between v0's mtime and v1's enablement timestamp resolves v0.
        t_between = datetime.fromtimestamp(t0_sec + 10, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        assert spark.sql(f"SELECT id FROM {name} TIMESTAMP AS OF '{t_between}'").collect() == [Row(id=1)]
        assert spark.table(name).collect() == [Row(id=3)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()

    # Table with ICT enabled since v0 has no enablement provenance keys and rejects forging them.
    v0_name = _table_name("ict_v0_no_forgery")
    v0_path = tmp_path / "ict_v0_no_forgery"
    spark.sql(
        f"CREATE TABLE {v0_name} (id BIGINT) USING delta LOCATION '{escape_sql_string_literal(str(v0_path))}' "
        "TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'true')"
    ).collect()
    try:
        v0_cfg = _effective(v0_path, "metaData")["configuration"]
        assert "delta.inCommitTimestampEnablementVersion" not in v0_cfg
        assert "delta.inCommitTimestampEnablementTimestamp" not in v0_cfg
        for forge_sql in [
            (
                f"ALTER TABLE {v0_name} SET TBLPROPERTIES ("
                "'delta.inCommitTimestampEnablementVersion' = '0', "
                "'delta.inCommitTimestampEnablementTimestamp' = '100')"
            ),
            (
                f"REPLACE TABLE {v0_name} (id BIGINT) USING delta LOCATION '{escape_sql_string_literal(str(v0_path))}' "
                "TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'true', "
                "'delta.inCommitTimestampEnablementVersion' = '0', "
                "'delta.inCommitTimestampEnablementTimestamp' = '100')"
            ),
        ]:
            with pytest.raises(Exception, match="DELTA_CANNOT_MODIFY_TABLE_PROPERTY"):
                spark.sql(forge_sql).collect()
        assert list(_commits(v0_path)) == [0]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {v0_name}").collect()


@pytest.mark.integration
def test_row_tracking_can_be_enabled_by_replacing_a_table(spark, delta_jvm_spark: SparkSession, tmp_path):
    name = _table_name("row_tracking_replace")
    path = tmp_path / "row_tracking"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT) USING delta LOCATION '{escape_sql_string_literal(str(path))}'"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1), (2), (3)").collect()
        spark.sql(f"INSERT INTO {name} VALUES (4), (5)").collect()
        before = max(_commits(path))
        spark.sql(
            f"REPLACE TABLE {name} (id BIGINT) USING delta LOCATION '{escape_sql_string_literal(str(path))}' "
            f"TBLPROPERTIES ({_ROW_TRACKING})"
        ).collect()
        # The REPLACE has no data, so it records no row IDs.
        assert not any("domainMetadata" in action for action in _commits(path)[before + 1])
        spark.sql(f"INSERT INTO {name} VALUES (10), (11), (12)").collect()

        protocol = _effective(path, "protocol")
        assert protocol["minWriterVersion"] == 7
        assert {"rowTracking", "domainMetadata"} <= set(protocol["writerFeatures"])
        configuration = _effective(path, "metaData")["configuration"]
        assert configuration["delta.enableRowTracking"] == "true"
        assert configuration[_ROW_ID_COLUMN].startswith("_row-id-col-")
        assert configuration[_ROW_COMMIT_VERSION_COLUMN].startswith("_row-commit-version-col-")
        commits = {version: actions for version, actions in _commits(path).items() if version > before}
        # The files of the table without row tracking are removed without row IDs.
        removes = [action["remove"] for actions in commits.values() for action in actions if "remove" in action]
        assert len(removes) == 2
        assert all(remove.get("baseRowId") is None for remove in removes)
        # The new rows get row IDs from zero, and the version of the commit that adds them.
        adds = [
            (version, action["add"]) for version, actions in commits.items() for action in actions if "add" in action
        ]
        versions = {version for version, _ in adds}
        assert len(versions) == 1
        assert all(add["defaultRowCommitVersion"] == version for version, add in adds)
        row_ids = sorted(
            add["baseRowId"] + offset for _, add in adds for offset in range(json.loads(add["stats"])["numRecords"])
        )
        assert row_ids == [0, 1, 2]
        assert spark.table(name).orderBy("id").collect() == [Row(id=10), Row(id=11), Row(id=12)]

        # Delta Spark reads the row IDs and continues the high-water mark.
        table = f"delta.`{escape_sql_identifier(str(path))}`"
        query = f"SELECT id, _metadata.row_id, _metadata.row_commit_version FROM {table} ORDER BY id"
        rows = delta_jvm_spark.sql(query).collect()
        assert [row[0] for row in rows] == [10, 11, 12]
        assert sorted(row[1] for row in rows) == [0, 1, 2]
        assert {row[2] for row in rows} == versions
        delta_jvm_spark.sql(f"INSERT INTO {table} VALUES (100)")
        assert delta_jvm_spark.sql(query).collect()[-1][1] == 3
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


@pytest.mark.parametrize(
    ("kind", "enabled"),
    [
        ("rtas", "true"),
        ("replace-without-property", "true"),
        ("replace-disabled", "false"),
        ("rtas-disabled", "false"),
        ("save-as-table-overwrite", "true"),
    ],
)
def test_row_tracking_is_retained_when_replacing_a_table(spark, tmp_path, kind, enabled):
    name = _table_name("row_tracking_replace")
    path = tmp_path / "row_tracking"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT) USING delta LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ({_ROW_TRACKING})"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1), (2), (3)").collect()
        spark.sql(f"INSERT INTO {name} VALUES (4), (5)").collect()
        protocol = _effective(path, "protocol")
        configuration = _effective(path, "metaData")["configuration"]
        location = f"LOCATION '{escape_sql_string_literal(str(path))}'"
        if kind == "rtas":
            spark.sql(
                f"REPLACE TABLE {name} USING delta {location} TBLPROPERTIES ({_ROW_TRACKING}) "
                "AS SELECT * FROM VALUES (10L), (11L), (12L) AS t(id)"
            ).collect()
        elif kind == "replace-without-property":
            spark.sql(f"REPLACE TABLE {name} (id BIGINT) USING delta {location}").collect()
            spark.sql(f"INSERT INTO {name} VALUES (10), (11), (12)").collect()
        elif kind == "replace-disabled":
            spark.sql(
                f"REPLACE TABLE {name} (id BIGINT) USING delta {location} "
                "TBLPROPERTIES ('delta.enableRowTracking' = 'false')"
            ).collect()
            spark.sql(f"INSERT INTO {name} VALUES (10), (11), (12)").collect()
        elif kind == "rtas-disabled":
            spark.sql(
                f"REPLACE TABLE {name} USING delta {location} "
                "TBLPROPERTIES ('delta.enableRowTracking' = 'false') "
                "AS SELECT * FROM VALUES (10L), (11L), (12L) AS t(id)"
            ).collect()
        else:
            spark.createDataFrame([(10,), (11,), (12,)], "id BIGINT").coalesce(1).write.format("delta").mode(
                "overwrite"
            ).saveAsTable(name)

        # The table keeps the feature and the names of the materialized columns.
        assert {"rowTracking", "domainMetadata"} <= set(_effective(path, "protocol")["writerFeatures"])
        assert set(protocol["writerFeatures"]) <= set(_effective(path, "protocol")["writerFeatures"])
        replaced = _effective(path, "metaData")["configuration"]
        assert replaced["delta.enableRowTracking"] == enabled
        assert replaced[_ROW_ID_COLUMN] == configuration[_ROW_ID_COLUMN]
        assert replaced[_ROW_COMMIT_VERSION_COLUMN] == configuration[_ROW_COMMIT_VERSION_COLUMN]
        # New rows get row IDs above the ones that the table has used.
        state = _row_tracking_state(path)
        assert sorted(add["baseRowId"] for add in state["active"].values())[0] == 5
        assert state["high_water_mark"] == 7
        assert spark.table(name).orderBy("id").collect() == [Row(id=10), Row(id=11), Row(id=12)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def _read_row_tracking(spark: SparkSession, path: Path) -> list[Row]:
    return spark.sql(
        "SELECT id, value, _metadata.row_id AS row_id, _metadata.row_commit_version AS row_commit_version "
        f"FROM delta.`{escape_sql_identifier(str(path))}` ORDER BY id"
    ).collect()


@pytest.mark.integration
def test_delta_spark_reads_row_tracking_written_by_sail(spark, delta_jvm_spark: SparkSession, tmp_path):
    name = _table_name("row_tracking_interop")
    path = tmp_path / "row_tracking"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, value STRING) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ({_ROW_TRACKING})"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 'a'), (2, 'b'), (3, 'c')").collect()
        spark.sql(f"INSERT INTO {name} VALUES (4, 'd')").collect()
        rows = _read_row_tracking(delta_jvm_spark, path)
        assert [(row.id, row.value, row.row_commit_version) for row in rows] == [
            (1, "a", 1),
            (2, "b", 1),
            (3, "c", 1),
            (4, "d", 2),
        ]
        assert sorted(row.row_id for row in rows) == [0, 1, 2, 3]
        original_ids = {r.id: r.row_id for r in rows}

        spark.sql(f"UPDATE {name} SET value = 'x' WHERE id = 1").collect()
        spark.sql(f"DELETE FROM {name} WHERE id = 2").collect()
        spark.sql(
            f"MERGE INTO {name} AS t USING (SELECT 4 AS id, 'y' AS value UNION ALL SELECT 5, 'e') AS s "
            "ON t.id = s.id WHEN MATCHED THEN UPDATE SET value = s.value WHEN NOT MATCHED THEN INSERT *"
        ).collect()
        state = _row_tracking_state(path)
        rows = _read_row_tracking(delta_jvm_spark, path)
        assert [(row.id, row.value) for row in rows] == [(1, "x"), (3, "c"), (4, "y"), (5, "e")]
        assert [(r.row_id, r.row_commit_version) for r in rows[:-1]] == [
            (original_ids[1], 3),
            (original_ids[3], 1),
            (original_ids[4], 5),
        ]
        assert rows[-1].row_id > 3
        assert rows[-1].row_commit_version == 5
        assert len({row.row_id for row in rows}) == len(rows)
        assert max(row.row_id for row in rows) <= state["high_water_mark"]

        # Delta Spark continues the table, and keeps the row IDs of the rows that it updates.
        before = {row.id: row.row_id for row in rows}
        table = f"delta.`{escape_sql_identifier(str(path))}`"
        delta_jvm_spark.sql(f"UPDATE {table} SET value = 'z' WHERE id = 3")
        delta_jvm_spark.sql(f"INSERT INTO {table} VALUES (6, 'f')")
        rows = _read_row_tracking(delta_jvm_spark, path)
        assert [(row.id, row.value) for row in rows] == [(1, "x"), (3, "z"), (4, "y"), (5, "e"), (6, "f")]
        assert {row.id: row.row_id for row in rows if row.id in before} == before
        assert len({row.row_id for row in rows}) == len(rows)
        assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == [
            Row(id=1, value="x"),
            Row(id=3, value="z"),
            Row(id=4, value="y"),
            Row(id=5, value="e"),
            Row(id=6, value="f"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


@pytest.mark.integration
@pytest.mark.parametrize("deletion_vectors", [False, True], ids=["copy-on-write", "deletion-vectors"])
def test_sail_writes_row_tracking_table_of_delta_spark(
    spark, delta_jvm_spark: SparkSession, tmp_path, deletion_vectors
):
    path = tmp_path / "row_tracking"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    properties = f"{_ROW_TRACKING}, 'delta.enableDeletionVectors' = '{str(deletion_vectors).lower()}'"
    delta_jvm_spark.sql(f"CREATE TABLE {table} (id BIGINT, value STRING) USING DELTA TBLPROPERTIES ({properties})")
    delta_jvm_spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    # The update of Delta Spark writes the materialized row tracking columns to the data file.
    delta_jvm_spark.sql(f"UPDATE {table} SET value = 'x' WHERE id = 1")
    delta_jvm_spark.sql(f"INSERT INTO {table} VALUES (4, 'd')")
    before = _read_row_tracking(delta_jvm_spark, path)
    assert _read_row_tracking(spark, path) == before
    high_water_mark = _row_tracking_state(path)["high_water_mark"]

    name = _table_name("row_tracking_interop")
    spark.sql(f"CREATE TABLE {name} USING delta LOCATION '{escape_sql_string_literal(str(path))}'").collect()
    try:
        assert spark.table(name).orderBy("id").collect() == [
            Row(id=1, value="x"),
            Row(id=2, value="b"),
            Row(id=3, value="c"),
            Row(id=4, value="d"),
        ]
        spark.sql(f"INSERT INTO {name} VALUES (5, 'e'), (6, 'f')").collect()
        rows = _read_row_tracking(delta_jvm_spark, path)
        assert rows[:4] == before
        assert _read_row_tracking(spark, path) == rows
        assert sorted(row.row_id for row in rows[4:]) == [high_water_mark + 1, high_water_mark + 2]
        original = {r.id: r for r in rows}

        spark.sql(f"UPDATE {name} SET value = 'y' WHERE id = 2").collect()
        spark.sql(f"DELETE FROM {name} WHERE id = 3").collect()
        spark.sql(
            f"MERGE INTO {name} AS t USING (SELECT 6 AS id, 'z' AS value UNION ALL SELECT 7, 'g') AS s "
            "ON t.id = s.id WHEN MATCHED THEN UPDATE SET value = s.value WHEN NOT MATCHED THEN INSERT *"
        ).collect()
        state = _row_tracking_state(path)
        expected = [(1, "x"), (2, "y"), (4, "d"), (5, "e"), (6, "z"), (7, "g")]
        rows = _read_row_tracking(delta_jvm_spark, path)
        assert [(row.id, row.value) for row in rows] == expected
        assert [r.row_id for r in rows[:-1]] == [original[r.id].row_id for r in rows[:-1]]
        assert [r.row_commit_version for r in rows] == [2, 5, 3, 4, 7, 7]
        assert rows[-1].row_id > high_water_mark + 2
        assert len({row.row_id for row in rows}) == len(rows)
        assert max(row.row_id for row in rows) <= state["high_water_mark"]
        assert [(row.id, row.value) for row in spark.table(name).orderBy("id").collect()] == expected

        delta_jvm_spark.sql(f"INSERT INTO {table} VALUES (8, 'h')")
        rows = _read_row_tracking(delta_jvm_spark, path)
        assert rows[-1].row_id == state["high_water_mark"] + 1
        assert len({row.row_id for row in rows}) == len(rows)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def test_row_tracking_replace_suspended_and_supported_feature_preservation(spark, tmp_path):
    """REPLACE TABLE enforces rowTrackingSuspended mutual exclusion against retained
    enableRowTracking=true, allows suspending when enableRowTracking=false is also set, and
    preserves materialized column names when replacing a rowTracking-supported table with
    enableRowTracking=false."""
    # 1. Replacing an enableRowTracking='true' table with rowTrackingSuspended='true' fails
    # unless enableRowTracking='false' is also specified.
    name = _table_name("rt_replace_susp")
    path = tmp_path / "rt_replace_susp"
    loc = f"LOCATION '{escape_sql_string_literal(str(path))}'"
    spark.sql(f"CREATE TABLE {name} (id BIGINT) USING delta {loc} TBLPROPERTIES ({_ROW_TRACKING})").collect()
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1), (2)").collect()
        orig_cfg = _effective(path, "metaData")["configuration"]
        commits_before = set(_commits(path))
        err_pattern = r"(?i)DELTA_ROW_TRACKING_ILLEGAL_PROPERTY_COMBINATION|cannot both be true|both set to true"
        with pytest.raises(Exception, match=err_pattern):
            spark.sql(
                f"REPLACE TABLE {name} (id BIGINT) USING delta {loc} "
                "TBLPROPERTIES ('delta.rowTrackingSuspended' = 'true')"
            ).collect()
        with pytest.raises(Exception, match=err_pattern):
            spark.sql(
                f"REPLACE TABLE {name} USING delta {loc} "
                "TBLPROPERTIES ('delta.rowTrackingSuspended' = 'true') "
                "AS SELECT CAST(10 AS BIGINT) AS id"
            ).collect()
        assert set(_commits(path)) == commits_before

        # Explicitly setting enableRowTracking='false' alongside rowTrackingSuspended='true' succeeds
        # for both empty-DDL REPLACE and RTAS, preserves materialized column names, and skips row IDs.
        spark.sql(
            f"REPLACE TABLE {name} (id BIGINT) USING delta {loc} "
            "TBLPROPERTIES ('delta.enableRowTracking' = 'false', 'delta.rowTrackingSuspended' = 'true')"
        ).collect()
        cfg_empty = _effective(path, "metaData")["configuration"]
        assert cfg_empty["delta.enableRowTracking"] == "false"
        assert cfg_empty["delta.rowTrackingSuspended"] == "true"
        assert cfg_empty[_ROW_ID_COLUMN] == orig_cfg[_ROW_ID_COLUMN]
        assert cfg_empty[_ROW_COMMIT_VERSION_COLUMN] == orig_cfg[_ROW_COMMIT_VERSION_COLUMN]

        spark.sql(
            f"REPLACE TABLE {name} USING delta {loc} "
            "TBLPROPERTIES ('delta.enableRowTracking' = 'false', 'delta.rowTrackingSuspended' = 'true') "
            "AS SELECT CAST(id AS BIGINT) AS id FROM VALUES (10), (11) AS t(id)"
        ).collect()
        v_rtas = max(_commits(path))
        (add_rtas,) = [a["add"] for a in _commits(path)[v_rtas] if "add" in a]
        assert add_rtas.get("baseRowId") is None
        assert add_rtas.get("defaultRowCommitVersion") is None
        assert spark.table(name).orderBy("id").collect() == [Row(id=10), Row(id=11)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()

    # 2. Replacing a table with protocol writer feature `rowTracking` (`delta.feature.rowTracking = 'supported'`)
    # using `delta.enableRowTracking = 'false'` preserves existing materialized column names instead of
    # stripping them and failing validation.
    sup_name = _table_name("rt_replace_supported_off")
    sup_path = tmp_path / "rt_replace_supported_off"
    sup_loc = f"LOCATION '{escape_sql_string_literal(str(sup_path))}'"
    spark.sql(
        f"CREATE TABLE {sup_name} (id BIGINT) USING delta {sup_loc} "
        "TBLPROPERTIES ('delta.feature.rowTracking' = 'supported')"
    ).collect()
    try:
        v0_cfg = _effective(sup_path, "metaData")["configuration"]
        assert _ROW_ID_COLUMN in v0_cfg
        assert _ROW_COMMIT_VERSION_COLUMN in v0_cfg

        spark.sql(
            f"REPLACE TABLE {sup_name} (id BIGINT) USING delta {sup_loc} "
            "TBLPROPERTIES ('delta.enableRowTracking' = 'false')"
        ).collect()
        cfg1 = _effective(sup_path, "metaData")["configuration"]
        assert cfg1["delta.enableRowTracking"] == "false"
        assert cfg1[_ROW_ID_COLUMN] == v0_cfg[_ROW_ID_COLUMN]
        assert cfg1[_ROW_COMMIT_VERSION_COLUMN] == v0_cfg[_ROW_COMMIT_VERSION_COLUMN]

        spark.sql(
            f"REPLACE TABLE {sup_name} USING delta {sup_loc} "
            "TBLPROPERTIES ('delta.enableRowTracking' = 'false') "
            "AS SELECT CAST(id AS BIGINT) AS id FROM VALUES (20), (21) AS t(id)"
        ).collect()
        cfg2 = _effective(sup_path, "metaData")["configuration"]
        assert cfg2["delta.enableRowTracking"] == "false"
        assert cfg2[_ROW_ID_COLUMN] == v0_cfg[_ROW_ID_COLUMN]
        assert cfg2[_ROW_COMMIT_VERSION_COLUMN] == v0_cfg[_ROW_COMMIT_VERSION_COLUMN]
        assert spark.table(sup_name).orderBy("id").collect() == [Row(id=20), Row(id=21)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {sup_name}").collect()


def test_commit_info_tags_never_serialized_as_null(spark, tmp_path):
    """Delta log `commitInfo` entries must never emit `"tags": null`; `tags` is either omitted
    or serialized as a JSON object."""
    for label, props_sql in [("plain", ""), ("row_tracking", f"TBLPROPERTIES ({_ROW_TRACKING})")]:
        name = _table_name(f"commit_tags_{label}")
        path = tmp_path / f"commit_tags_{label}"
        loc = f"LOCATION '{escape_sql_string_literal(str(path))}'"
        spark.sql(f"CREATE TABLE {name} (id BIGINT, value STRING) USING delta {loc} {props_sql}").collect()
        try:
            spark.sql(f"INSERT INTO {name} VALUES (1, 'a'), (2, 'b')").collect()
            spark.sql(f"UPDATE {name} SET value = 'A' WHERE id = 1").collect()
            spark.sql(f"DELETE FROM {name} WHERE id = 2").collect()
            spark.sql(
                f"MERGE INTO {name} AS t USING (SELECT 1L AS id, 'M' AS value UNION ALL SELECT 3L, 'c') AS s "
                "ON t.id = s.id WHEN MATCHED THEN UPDATE SET value = s.value WHEN NOT MATCHED THEN INSERT *"
            ).collect()
            spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('custom.note' = 'ok')").collect()
            spark.sql(
                f"REPLACE TABLE {name} USING delta {loc} {props_sql} AS SELECT CAST(10 AS BIGINT) AS id, 'z' AS value"
            ).collect()

            commits = _commits(path)
            assert len(commits) >= 7
            for version, actions in sorted(commits.items()):
                for action in actions:
                    if "commitInfo" in action:
                        info = action["commitInfo"]
                        assert "tags" not in info or isinstance(info["tags"], dict), (label, version, info)
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def test_dataframe_writer_v2_replace_preserves_properties_and_overwrite_schema_false(spark, tmp_path):
    """DataFrameWriterV2 `createOrReplace()` / `replace()` preserve tableProperty metadata and
    reject explicit `overwriteSchema=false` (even on a non-existent table), while V1 `saveAsTable`
    overwrite, path `.mode('overwrite').save()`, and `INSERT OVERWRITE` still allow
    `overwriteSchema=false` when the schema matches."""
    name = _table_name("v2_replace_props")
    path = tmp_path / "v2_replace_props"
    fresh_name = _table_name("v2_replace_fresh_no_ow")
    fresh_path = tmp_path / "v2_replace_fresh_no_ow"
    v1_path = tmp_path / "v1_path_no_ow"

    df1 = spark.createDataFrame([(1, "a"), (2, "b")], "id BIGINT, value STRING").coalesce(1)
    df2 = spark.createDataFrame([(3, "c")], "id BIGINT, value STRING").coalesce(1)
    try:
        # 1. DataFrameWriterV2 createOrReplace() preserves table properties & enables rowTracking.
        (
            df1.writeTo(name)
            .using("delta")
            .option("path", str(path))
            .tableProperty("delta.enableRowTracking", "true")
            .tableProperty("custom.tag", "v1")
            .createOrReplace()
        )
        cfg1 = _effective(path, "metaData")["configuration"]
        assert cfg1["delta.enableRowTracking"] == "true"
        assert cfg1["custom.tag"] == "v1"
        assert {"rowTracking", "domainMetadata"} <= set(_effective(path, "protocol")["writerFeatures"])
        assert spark.table(name).orderBy("id").collect() == [Row(id=1, value="a"), Row(id=2, value="b")]

        # 2. DataFrameWriterV2 replace() preserves updated table properties & clustering feature.
        (
            df2.writeTo(name)
            .using("delta")
            .option("path", str(path))
            .tableProperty("delta.enableRowTracking", "true")
            .tableProperty("delta.feature.clustering", "supported")
            .tableProperty("custom.tag", "v2")
            .replace()
        )
        cfg2 = _effective(path, "metaData")["configuration"]
        assert cfg2["delta.enableRowTracking"] == "true"
        assert cfg2["custom.tag"] == "v2"
        assert {"rowTracking", "domainMetadata", "clustering"} <= set(_effective(path, "protocol")["writerFeatures"])
        assert spark.table(name).orderBy("id").collect() == [Row(id=3, value="c")]

        # 3. DataFrameWriterV2 replace() and createOrReplace() reject explicit overwriteSchema=false
        # (both on existing tables and on non-existent tables).
        commits_before = set(_commits(path))
        with pytest.raises(Exception, match=r"(?i)overwriteSchema"):
            df1.writeTo(name).using("delta").option("path", str(path)).option("overwriteSchema", "false").replace()
        with pytest.raises(Exception, match=r"(?i)overwriteSchema"):
            (
                df1.writeTo(name)
                .using("delta")
                .option("path", str(path))
                .option("overwriteSchema", "false")
                .createOrReplace()
            )
        assert set(_commits(path)) == commits_before

        with pytest.raises(Exception, match=r"(?i)overwriteSchema"):
            (
                df1.writeTo(fresh_name)
                .using("delta")
                .option("path", str(fresh_path))
                .option("overwriteSchema", "false")
                .createOrReplace()
            )
        assert not (fresh_path / "_delta_log").exists()

        # 4. No regression: explicit overwriteSchema=false STILL succeeds on V1 saveAsTable(overwrite),
        # path .mode("overwrite").save() with matching schema, and SQL INSERT OVERWRITE.
        (
            df1.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "false")
            .option("path", str(path))
            .saveAsTable(name)
        )
        assert spark.table(name).orderBy("id").collect() == [Row(id=1, value="a"), Row(id=2, value="b")]

        df1.write.format("delta").save(str(v1_path))
        df2.write.format("delta").mode("overwrite").option("overwriteSchema", "false").save(str(v1_path))
        assert spark.read.format("delta").load(str(v1_path)).collect() == [Row(id=3, value="c")]

        spark.sql(f"INSERT OVERWRITE {name} VALUES (99, 'z')").collect()
        assert spark.table(name).collect() == [Row(id=99, value="z")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()
        spark.sql(f"DROP TABLE IF EXISTS {fresh_name}").collect()


def _effective_row_tracking_from_parquet(path: Path) -> dict[int, tuple[int, int]]:
    """Computes `{id: (row_id, row_commit_version)}` directly from the active Parquet files and
    Delta log `Add` actions (without Deletion Vectors), verifying materialized columns are
    excluded from `Add.stats`."""
    config = _effective(path, "metaData")["configuration"]
    row_id_col = config[_ROW_ID_COLUMN]
    commit_ver_col = config[_ROW_COMMIT_VERSION_COLUMN]
    state = _row_tracking_state(path)
    result: dict[int, tuple[int, int]] = {}
    for rel_path, add in state["active"].items():
        stats = json.loads(add["stats"])
        for stat_bucket in ("minValues", "maxValues", "nullCount"):
            bucket = stats.get(stat_bucket) or {}
            assert row_id_col not in bucket, (rel_path, stat_bucket, bucket)
            assert commit_ver_col not in bucket, (rel_path, stat_bucket, bucket)
        table = pq.read_table(path / rel_path)
        names = set(table.schema.names)
        # Find the physical column name for `id` (may be mapped in name/id mode).
        schema_fields = json.loads(_effective(path, "metaData")["schemaString"])["fields"]
        id_field = next(f for f in schema_fields if f["name"] == "id")
        id_phys = id_field.get("metadata", {}).get("delta.columnMapping.physicalName", "id")
        ids = table.column(id_phys).to_pylist()
        mat_row_ids = table.column(row_id_col).to_pylist() if row_id_col in names else [None] * len(ids)
        mat_commit_vers = table.column(commit_ver_col).to_pylist() if commit_ver_col in names else [None] * len(ids)
        for row_idx, row_key in enumerate(ids):
            rid = mat_row_ids[row_idx] if mat_row_ids[row_idx] is not None else add["baseRowId"] + row_idx
            rcv = mat_commit_vers[row_idx] if mat_commit_vers[row_idx] is not None else add["defaultRowCommitVersion"]
            assert row_key not in result, f"duplicate id {row_key}"
            result[row_key] = (rid, rcv)
    return result


@pytest.mark.parametrize("zorder", [False, True], ids=["compact", "zorder"])
@pytest.mark.parametrize("mapping", ["none", "name", "id"])
def test_row_tracking_optimize_preserves_row_ids_and_commit_versions(spark, tmp_path, zorder, mapping):
    name = _table_name(f"row_tracking_opt_{mapping}_{int(zorder)}")
    path = tmp_path / f"rt_opt_{mapping}_{int(zorder)}"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, value STRING) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ({_ROW_TRACKING}, 'delta.columnMapping.mode' = '{mapping}')"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {name} VALUES (10, 'z'), (20, 'y')").collect()
        spark.sql(f"INSERT INTO {name} VALUES (5, 'b'), (15, 'm')").collect()
        spark.sql(f"INSERT INTO {name} VALUES (1, 'a')").collect()

        before_rt = _effective_row_tracking_from_parquet(path)
        assert len(before_rt) == 5
        assert {k: v[1] for k, v in before_rt.items()} == {10: 1, 20: 1, 5: 2, 15: 2, 1: 3}

        opt_sql = f"OPTIMIZE {name} ZORDER BY (value, id)" if zorder else f"OPTIMIZE {name}"
        metrics = spark.sql(opt_sql).first().metrics
        assert metrics.numFilesRemoved == 3
        assert metrics.numFilesAdded == 1

        state = _row_tracking_state(path)
        opt_version = max(_commits(path))
        assert state["preserved"][opt_version] == "true"

        after_rt = _effective_row_tracking_from_parquet(path)
        assert after_rt == before_rt
        assert spark.table(name).orderBy("id").collect() == [
            Row(id=1, value="a"),
            Row(id=5, value="b"),
            Row(id=10, value="z"),
            Row(id=15, value="m"),
            Row(id=20, value="y"),
        ]

        # Insert another file and run OPTIMIZE a second time to verify already-materialized rows
        # keep their original row IDs and commit versions across chained OPTIMIZE rewrites.
        spark.sql(f"INSERT INTO {name} VALUES (30, 'c')").collect()
        before_second = _effective_row_tracking_from_parquet(path)
        assert {k: before_second[k] for k in before_rt} == before_rt
        assert before_second[30][1] == opt_version + 1
        assert {r.id: (r.row_id, r.row_commit_version) for r in _read_row_tracking(spark, path)} == before_second

        metrics2 = spark.sql(opt_sql).first().metrics
        assert metrics2.numFilesRemoved == 2
        assert metrics2.numFilesAdded == 1

        state2 = _row_tracking_state(path)
        opt2_version = max(_commits(path))
        assert state2["preserved"][opt2_version] == "true"
        assert _effective_row_tracking_from_parquet(path) == before_second
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


@pytest.mark.parametrize("zorder", [False, True], ids=["compact", "zorder"])
def test_row_tracking_optimize_with_deletion_vectors_preserves_row_ids(spark, tmp_path, zorder):
    name = _table_name(f"row_tracking_dv_opt_{int(zorder)}")
    path = tmp_path / f"rt_dv_opt_{int(zorder)}"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, value STRING) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ({_ROW_TRACKING}, {_DELETION_VECTORS})"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 'a'), (2, 'b'), (3, 'c')").collect()
        spark.sql(f"INSERT INTO {name} VALUES (4, 'd'), (5, 'e')").collect()
        before_delete = _effective_row_tracking_from_parquet(path)

        # Delete row id=2 using a Deletion Vector (keeps original file with DV).
        spark.sql(f"DELETE FROM {name} WHERE id = 2").collect()
        expected_surviving = {k: v for k, v in before_delete.items() if k != 2}
        assert {r.id: (r.row_id, r.row_commit_version) for r in _read_row_tracking(spark, path)} == expected_surviving
        assert spark.sql(f"SELECT _metadata.row_id FROM {name} WHERE id >= 3 ORDER BY id").collect() == [
            (before_delete[key][0],) for key in (3, 4, 5)
        ]

        opt_sql = f"OPTIMIZE {name} ZORDER BY (value, id)" if zorder else f"OPTIMIZE {name}"
        metrics = spark.sql(opt_sql).first().metrics
        assert metrics.numFilesRemoved == 2
        assert metrics.numFilesAdded == 1
        assert metrics.deletionVectorStats.numDeletionVectorsRemoved == 1
        assert metrics.deletionVectorStats.numDeletionVectorRowsRemoved == 1

        state = _row_tracking_state(path)
        opt_version = max(_commits(path))
        assert state["preserved"][opt_version] == "true"
        assert _effective_row_tracking_from_parquet(path) == expected_surviving
        assert spark.table(name).orderBy("id").collect() == [
            Row(id=1, value="a"),
            Row(id=3, value="c"),
            Row(id=4, value="d"),
            Row(id=5, value="e"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.0.0/spark/src/test/scala/org/apache/spark/sql/delta/rowid/RowTrackingCompactionSuite.scala#L134-L219
@pytest.mark.integration
@pytest.mark.parametrize("zorder", [False, True], ids=["compact", "zorder"])
def test_row_tracking_optimize_delta_spark_interop(spark, delta_jvm_spark: SparkSession, tmp_path, zorder):
    path = tmp_path / f"rt_opt_interop_{int(zorder)}"
    jvm_table = f"delta.`{escape_sql_identifier(str(path))}`"
    delta_jvm_spark.sql(
        f"CREATE TABLE {jvm_table} (id BIGINT, value STRING) USING DELTA "
        f"TBLPROPERTIES ({_ROW_TRACKING}, {_DELETION_VECTORS})"
    )
    delta_jvm_spark.sql(f"INSERT INTO {jvm_table} VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    delta_jvm_spark.sql(f"INSERT INTO {jvm_table} VALUES (4, 'd'), (5, 'e')")
    # Trigger Delta Spark materialized row tracking + DV before Sail runs OPTIMIZE.
    delta_jvm_spark.sql(f"UPDATE {jvm_table} SET value = 'x' WHERE id = 1")
    delta_jvm_spark.sql(f"DELETE FROM {jvm_table} WHERE id = 2")
    before = _read_row_tracking(delta_jvm_spark, path)

    name = _table_name(f"row_tracking_opt_interop_{int(zorder)}")
    spark.sql(f"CREATE TABLE {name} USING delta LOCATION '{escape_sql_string_literal(str(path))}'").collect()
    try:
        opt_sql = f"OPTIMIZE {name} ZORDER BY (value, id)" if zorder else f"OPTIMIZE {name}"
        metrics = spark.sql(opt_sql).first().metrics
        assert metrics.numFilesRemoved >= 2
        assert metrics.numFilesAdded == 1

        state = _row_tracking_state(path)
        opt_version = max(_commits(path))
        assert state["preserved"][opt_version] == "true"

        # Delta Spark must observe identical _metadata.row_id and _metadata.row_commit_version.
        after = _read_row_tracking(delta_jvm_spark, path)
        assert after == before

        # Delta Spark continues writing after Sail's OPTIMIZE.
        delta_jvm_spark.sql(f"INSERT INTO {jvm_table} VALUES (6, 'f')")
        after_insert = _read_row_tracking(delta_jvm_spark, path)
        assert after_insert[:-1] == before
        assert after_insert[-1].row_id == state["high_water_mark"] + 1
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


# SPDX-SnippetEnd


@pytest.mark.parametrize("clause", ["", " ZORDER BY (id)"], ids=["compact", "zorder"])
@pytest.mark.parametrize(
    ("row_id", "commit_version"),
    [
        ("__sail_operation_type", "__sail_merge_source_metric"),
        ("__sail_merge_source_metric", "__sail_operation_type"),
        ("_metadata", "_metadata_"),
    ],
)
def test_optimize_row_tracking_keeps_materialized_columns_with_reserved_names(
    spark, tmp_path, clause, row_id, commit_version
):
    path = tmp_path / "materialized"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(
        f"CREATE TABLE {table} (id BIGINT) USING delta TBLPROPERTIES ({_ROW_TRACKING}, "
        f"'{_ROW_ID_COLUMN}' = '{row_id}', '{_ROW_COMMIT_VERSION_COLUMN}' = '{commit_version}')"
    ).collect()
    spark.sql(f"INSERT INTO {table} VALUES (2), (1)").collect()
    spark.sql(f"INSERT INTO {table} VALUES (3)").collect()
    original = _effective_row_tracking_from_parquet(path)
    metrics = spark.sql(f"OPTIMIZE {table}{clause}").first().metrics
    assert (metrics.numFilesRemoved, metrics.numFilesAdded) == (2, 1)
    assert spark.table(table).orderBy("id").collect() == [(1,), (2,), (3,)]
    assert _effective_row_tracking_from_parquet(path) == original
    rows = spark.sql(f"SELECT id, _metadata FROM {table} ORDER BY id").collect()
    assert [(r.id, r["_metadata"].row_id, r["_metadata"].row_commit_version) for r in rows] == [
        (key, *original[key]) for key in sorted(original)
    ]
    assert all(r["_metadata"].file_size > 0 for r in rows)


@pytest.mark.parametrize("mapping", ["none", "name", "id"])
def test_optimize_row_tracking_keeps_colliding_data_columns(spark, tmp_path, mapping):
    path = tmp_path / "colliding"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(
        f"CREATE TABLE {table} (id BIGINT, __sail_delta_rt_base_row_id BIGINT, "
        "__sail_delta_rt_base_row_id_ BIGINT, __sail_delta_rt_default_commit_version BIGINT, "
        "__sail_delta_rt_row_index BIGINT, __sail_operation_type STRING, __sail_merge_source_metric BIGINT) USING delta "
        f"TBLPROPERTIES ({_ROW_TRACKING}, 'delta.columnMapping.mode' = '{mapping}')"
    ).collect()
    spark.sql(f"INSERT INTO {table} VALUES (2, 11, 12, 13, 14, 'a', -1), (1, 21, 22, 23, 24, 'b', -2)").collect()
    spark.sql(f"INSERT INTO {table} VALUES (3, 31, 32, 33, 34, 'c', -3)").collect()
    expected = [(1, 21, 22, 23, 24, "b", -2), (2, 11, 12, 13, 14, "a", -1), (3, 31, 32, 33, 34, "c", -3)]
    original_ids = _effective_row_tracking_from_parquet(path)
    assert spark.sql(f"OPTIMIZE {table} ZORDER BY (id)").first().metrics.numFilesRemoved == 2
    assert spark.table(table).orderBy("id").collect() == expected
    assert _effective_row_tracking_from_parquet(path) == original_ids


@pytest.mark.parametrize("clause", ["", " ZORDER BY (id)"], ids=["compact", "zorder"])
def test_optimize_after_row_tracking_suspension(spark, tmp_path, request, clause):
    name = _table_name("optimize_after_suspension")
    path = tmp_path / "after_suspension"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ({_ROW_TRACKING})"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {name}").collect())
    spark.sql(f"INSERT INTO {name} VALUES (2)").collect()
    spark.sql(
        f"ALTER TABLE {name} SET TBLPROPERTIES "
        "('delta.enableRowTracking' = 'false', 'delta.rowTrackingSuspended' = 'true')"
    ).collect()
    spark.sql(f"INSERT INTO {name} VALUES (1)").collect()
    spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('delta.rowTrackingSuspended' = 'false')").collect()

    # New files need fresh IDs again, but the file written during suspension has no IDs to preserve.
    assert spark.sql(f"OPTIMIZE {name}{clause}").first().metrics.numFilesRemoved == 2
    assert spark.table(name).orderBy("id").collect() == [Row(id=1), Row(id=2)]
    commits = _commits(path)
    actions = commits[max(commits)]
    (add,) = [a["add"] for a in actions if "add" in a]
    assert add["baseRowId"] == 1
    assert add["defaultRowCommitVersion"] == max(commits)
    assert pq.ParquetFile(path / add["path"]).schema_arrow.names == ["id"]
    (info,) = [a["commitInfo"] for a in actions if "commitInfo" in a]
    assert (info.get("tags") or {}).get("delta.rowTracking.preserved") is None


@pytest.mark.parametrize(
    ("row_id_fid", "commit_ver_fid"),
    [
        pytest.param(2147483540, 2147483539, id="iceberg-compat-v3"),
        pytest.param(999, 1000, id="arbitrary-field-ids"),
    ],
)
@pytest.mark.parametrize("metadata_as_data", [False, True], ids=["eager", "replay"])
def test_row_tracking_id_column_mapping_materialized_columns_with_parquet_field_ids(
    spark, tmp_path, row_id_fid, commit_ver_fid, metadata_as_data
):
    path = tmp_path / "rt_id_parquet_field_ids"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(
        f"CREATE TABLE {table} (id BIGINT, value STRING, info STRUCT<tag: STRING>) USING delta "
        f"TBLPROPERTIES ({_ROW_TRACKING}, 'delta.columnMapping.mode' = 'id')"
    ).collect()
    spark.sql(
        f"INSERT INTO {table} VALUES (1, 'a', named_struct('tag', 't1')), (2, 'b', named_struct('tag', 't2'))"
    ).collect()
    spark.sql(f"INSERT INTO {table} VALUES (3, 'c', named_struct('tag', 't3'))").collect()
    # Compact into a single Parquet file with materialized row tracking columns.
    assert spark.sql(f"OPTIMIZE {table}").first().metrics.numFilesAdded == 1

    configuration = _effective(path, "metaData")["configuration"]
    row_id_col = configuration[_ROW_ID_COLUMN]
    commit_ver_col = configuration[_ROW_COMMIT_VERSION_COLUMN]

    latest_version = max(_commits(path))
    commit_path = path / "_delta_log" / f"{latest_version:020d}.json"
    commit_actions = [json.loads(line) for line in commit_path.read_text(encoding="utf-8").splitlines() if line]
    (add,) = [action["add"] for action in commit_actions if "add" in action]

    # Rewrite the active Parquet file so materialized row tracking columns carry PARQUET:field_id
    # metadata (as written by Delta IcebergCompatV3 or writers attaching custom field IDs), with
    # distinct materialized values (plus one NULL row to verify per-row fallback) versus add defaults.
    original_parquet = path / add["path"]
    arrow_table = pq.read_table(original_parquet)
    id_physical = next(
        field.name
        for field in arrow_table.schema
        if field.name not in (row_id_col, commit_ver_col) and pa.types.is_int64(field.type)
    )
    row_ids_by_id = {1: 100, 2: None, 3: 300}
    commit_vers_by_id = {1: 11, 2: None, 3: 33}
    id_values = arrow_table.column(id_physical).to_pylist()
    mat_row_ids = pa.array([row_ids_by_id[v] for v in id_values], type=pa.int64())
    mat_commit_vers = pa.array([commit_vers_by_id[v] for v in id_values], type=pa.int64())

    new_fields = []
    new_columns = []
    for i, field in enumerate(arrow_table.schema):
        if field.name == row_id_col:
            meta = dict(field.metadata or {})
            meta[b"PARQUET:field_id"] = str(row_id_fid).encode()
            new_fields.append(field.with_metadata(meta))
            new_columns.append(mat_row_ids)
        elif field.name == commit_ver_col:
            meta = dict(field.metadata or {})
            meta[b"PARQUET:field_id"] = str(commit_ver_fid).encode()
            new_fields.append(field.with_metadata(meta))
            new_columns.append(mat_commit_vers)
        else:
            new_fields.append(field)
            new_columns.append(arrow_table.column(i))

    rewritten_name = f"part-fid-{row_id_fid}-{commit_ver_fid}.parquet"
    rewritten_path = path / rewritten_name
    pq.write_table(pa.Table.from_arrays(new_columns, schema=pa.schema(new_fields)), rewritten_path)
    original_parquet.unlink()

    # Verify Parquet footer actually persisted PARQUET:field_id on the materialized columns.
    footer_schema = pq.ParquetFile(rewritten_path).schema_arrow
    assert footer_schema.field(row_id_col).metadata[b"PARQUET:field_id"] == str(row_id_fid).encode()
    assert footer_schema.field(commit_ver_col).metadata[b"PARQUET:field_id"] == str(commit_ver_fid).encode()

    base_row_id = 500
    default_commit_version = 77
    add["path"] = rewritten_name
    add["size"] = rewritten_path.stat().st_size
    add["baseRowId"] = base_row_id
    add["defaultRowCommitVersion"] = default_commit_version
    for action in commit_actions:
        if "domainMetadata" in action and action["domainMetadata"]["domain"] == "delta.rowTracking":
            action["domainMetadata"]["configuration"] = json.dumps(
                {"rowIdHighWaterMark": base_row_id + len(id_values) - 1}
            )
    commit_path.write_text(
        "\n".join(json.dumps(action) for action in commit_actions) + "\n",
        encoding="utf-8",
    )

    null_row_index = id_values.index(2)
    expected = [
        (1, "a", "t1", 100, 11),
        (2, "b", "t2", base_row_id + null_row_index, default_commit_version),
        (3, "c", "t3", 300, 33),
    ]

    df = spark.read.format("delta").option("metadataAsDataRead", str(metadata_as_data).lower()).load(str(path))
    rows = (
        df.selectExpr(
            "id",
            "value",
            "info.tag AS tag",
            "_metadata.row_id AS row_id",
            "_metadata.row_commit_version AS row_commit_version",
        )
        .orderBy("id")
        .collect()
    )
    assert [(r.id, r.value, r.tag, r.row_id, r.row_commit_version) for r in rows] == expected

    # Full _metadata struct projection.
    full_rows = df.select("id", "_metadata").orderBy("id").collect()
    assert [(r.id, r["_metadata"].row_id, r["_metadata"].row_commit_version) for r in full_rows] == [
        (row[0], row[3], row[4]) for row in expected
    ]
    assert all(r["_metadata"].file_name == rewritten_name and r["_metadata"].file_size > 0 for r in full_rows)

    # Pushed-down filter on ID-mapped column and unprojected filter column.
    assert df.where("id = 1").selectExpr(
        "id", "_metadata.row_id AS row_id", "_metadata.row_commit_version AS row_commit_version"
    ).collect() == [Row(id=1, row_id=100, row_commit_version=11)]
    assert df.where("value = 'c'").selectExpr(
        "_metadata.row_id AS row_id", "_metadata.row_commit_version AS row_commit_version"
    ).collect() == [Row(row_id=300, row_commit_version=33)]

    # Subsequent OPTIMIZE preserves materialized row IDs and commit versions from the identified columns.
    if not metadata_as_data:
        spark.sql(f"INSERT INTO {table} VALUES (4, 'd', named_struct('tag', 't4'))").collect()
        assert spark.sql(f"OPTIMIZE {table}").first().metrics.numFilesRemoved == 2
        after_opt = (
            spark.read.format("delta")
            .load(str(path))
            .where("id <= 3")
            .selectExpr(
                "id",
                "value",
                "info.tag AS tag",
                "_metadata.row_id AS row_id",
                "_metadata.row_commit_version AS row_commit_version",
            )
            .orderBy("id")
            .collect()
        )
        assert [(r.id, r.value, r.tag, r.row_id, r.row_commit_version) for r in after_opt] == expected


@pytest.mark.parametrize("mapping", ["none", "name", "id"])
@pytest.mark.parametrize("metadata_as_data", [False, True], ids=["eager", "replay"])
def test_row_tracking_in_list_filters_with_projected_and_reordered_columns(spark, tmp_path, mapping, metadata_as_data):
    path = tmp_path / f"rt_in_list_{mapping}_{int(metadata_as_data)}"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    cm_prop = "" if mapping == "none" else f", 'delta.columnMapping.mode' = '{mapping}'"
    spark.sql(
        f"CREATE TABLE {table} (id BIGINT, grp BIGINT, val STRING, info STRUCT<tag: STRING>) USING delta "
        f"TBLPROPERTIES ({_ROW_TRACKING}{cm_prop})"
    ).collect()
    spark.sql(
        f"INSERT INTO {table} VALUES "
        "(1, 10, 'a', named_struct('tag', 't1')), "
        "(2, 20, 'b', named_struct('tag', 't2')), "
        "(3, 30, 'c', named_struct('tag', 't3'))"
    ).collect()
    spark.sql(
        f"INSERT INTO {table} VALUES (4, 40, 'd', named_struct('tag', 't4')), (5, 50, 'e', named_struct('tag', 't5'))"
    ).collect()

    expected = _effective_row_tracking_from_parquet(path)
    by_id = {
        1: (10, "a", "t1", *expected[1]),
        2: (20, "b", "t2", *expected[2]),
        3: (30, "c", "t3", *expected[3]),
        4: (40, "d", "t4", *expected[4]),
        5: (50, "e", "t5", *expected[5]),
    }

    df = spark.read.format("delta").option("metadataAsDataRead", str(metadata_as_data).lower()).load(str(path))

    # Non-first column IN (4+ literals) with all earlier columns unprojected.
    rows = df.where("val IN ('a', 'b', 'c', 'd')").selectExpr("_metadata.row_id AS row_id").orderBy("row_id").collect()
    assert [r.row_id for r in rows] == sorted(by_id[k][3] for k in (1, 2, 3, 4))

    rows = (
        df.where("val IN ('a', 'b', 'c', 'd')")
        .selectExpr("_metadata.row_commit_version AS rcv", "_metadata.row_id AS row_id")
        .orderBy("row_id")
        .collect()
    )
    assert [(r.row_id, r.rcv) for r in rows] == sorted((by_id[k][3], by_id[k][4]) for k in (1, 2, 3, 4))

    # Non-first column NOT IN (4+ literals) with earlier columns unprojected.
    rows = (
        df.where("val NOT IN ('a', 'b', 'c', 'd')")
        .selectExpr("_metadata.row_id AS row_id", "_metadata.row_commit_version AS rcv")
        .collect()
    )
    assert [(r.row_id, r.rcv) for r in rows] == [(by_id[5][3], by_id[5][4])]

    # Partial projection skipping middle column `grp` alongside `_metadata.row_id`.
    rows = (
        df.where("val IN ('a', 'b', 'c', 'd')")
        .selectExpr("id", "_metadata.row_id AS row_id", "_metadata.row_commit_version AS rcv")
        .orderBy("id")
        .collect()
    )
    assert [(r.id, r.row_id, r.rcv) for r in rows] == [(k, by_id[k][3], by_id[k][4]) for k in (1, 2, 3, 4)]

    # Middle column `grp` IN / NOT IN (4+ literals) with unprojected or reordered projections.
    rows = df.where("grp IN (10, 20, 30, 40)").selectExpr("_metadata.row_id AS row_id").orderBy("row_id").collect()
    assert [r.row_id for r in rows] == sorted(by_id[k][3] for k in (1, 2, 3, 4))

    rows = (
        df.where("grp IN (10, 20, 30, 40)")
        .selectExpr("val", "_metadata.row_id AS row_id", "_metadata.row_commit_version AS rcv")
        .orderBy("val")
        .collect()
    )
    assert [(r.val, r.row_id, r.rcv) for r in rows] == [(by_id[k][1], by_id[k][3], by_id[k][4]) for k in (1, 2, 3, 4)]

    rows = (
        df.where("grp NOT IN (10, 20, 30, 40)")
        .selectExpr("val", "id", "_metadata.row_id AS row_id", "_metadata.row_commit_version AS rcv")
        .collect()
    )
    assert [(r.val, r.id, r.row_id, r.rcv) for r in rows] == [(by_id[5][1], 5, by_id[5][3], by_id[5][4])]

    # Nested struct field IN (4+ literals) and combined input_file_name() projection.
    rows = (
        df.where("info.tag IN ('t1', 't2', 't3', 't4')")
        .selectExpr(
            "val",
            "id",
            "_metadata.row_id AS row_id",
            "_metadata.file_name AS file_name",
            "input_file_name() AS ifn",
        )
        .orderBy("id")
        .collect()
    )
    assert [(r.val, r.id, r.row_id) for r in rows] == [(by_id[k][1], k, by_id[k][3]) for k in (1, 2, 3, 4)]
    assert all(r.ifn.endswith(r.file_name) for r in rows)
