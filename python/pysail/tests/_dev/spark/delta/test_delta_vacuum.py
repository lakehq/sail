# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import json
import os
import re
import time
from urllib.parse import unquote

import pyarrow.parquet as pq
import pytest
from pyspark.sql import Row
from pyspark.sql.types import LongType, StringType, StructField, StructType

from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _active_files, _commits, _paths, _settings, _tree


def test_vacuum_after_unsetting_random_prefixes_with_change_data_and_deletion_vectors(spark, tmp_path):
    path = tmp_path / "dv"
    table = f"delta.`{path}`"
    (
        spark.range(3, numPartitions=1)
        .write.format("delta")
        .option("delta.enableDeletionVectors", True)
        .option("delta.enableChangeDataFeed", True)
        .save(str(path))
    )
    spark.sql(
        f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.randomizeFilePrefixes'='true', 'delta.randomPrefixLength'='5')"
    ).collect()
    spark.sql(f"DELETE FROM {table} WHERE id = 0").collect()  # noqa: S608
    (obsolete,) = path.rglob("deletion_vector_*.bin")
    assert re.fullmatch(r"[a-zA-Z0-9]{5}", str(obsolete.parent.relative_to(path)))
    spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES ('delta.randomizeFilePrefixes')").collect()
    spark.sql(f"DELETE FROM {table} WHERE id = 1").collect()  # noqa: S608
    (current,) = path.glob("deletion_vector_*.bin")
    commits = _commits(path)
    expired = {obsolete}
    for version, deleted, prefix in [(2, 0, r"[a-zA-Z0-9]{5}"), (4, 1, "_change_data")]:
        files = {path / entry["cdc"]["path"] for entry in commits[version] if "cdc" in entry}
        assert all(re.fullmatch(prefix, str(file.parent.relative_to(path))) for file in files)
        rows = [row for file in files for row in pq.ParquetFile(file).read().to_pylist()]
        assert rows == [{"id": deleted, "_change_type": "delete"}]
        expired.update(files)

    with _settings(spark, **{"spark.databricks.delta.retentionDurationCheck.enabled": "false"}):
        for mode in ("FULL", "LITE"):
            candidates = spark.sql(f"VACUUM {table} {mode} RETAIN 0 HOURS DRY RUN").collect()
            assert _paths(candidates) == {str(file) for file in expired}
        spark.sql(f"VACUUM {table} LITE RETAIN 0 HOURS").collect()
    assert all(not file.exists() for file in expired)
    assert current.is_file()
    assert spark.table(table).collect() == [(2,)]


@pytest.mark.parametrize("mode", ["FULL", "LITE"])
def test_vacuum_preserves_active_files_across_prefix_changes(spark, semantic_table, mode):
    name, path = semantic_table
    spark.sql(f"INSERT INTO {name} VALUES (1, 'keep'), (2, 'drop')").collect()  # noqa: S608
    spark.sql(
        f"ALTER TABLE {name} SET TBLPROPERTIES "
        "('delta.randomizeFilePrefixes'='true', 'delta.writePartitionColumnsToParquet'='false')"
    ).collect()
    spark.sql(f"INSERT INTO {name} VALUES (3, 'keep'), (4, 'drop')").collect()  # noqa: S608
    spark.sql(f"ALTER TABLE {name} UNSET TBLPROPERTIES ('delta.randomizeFilePrefixes')").collect()
    active = _active_files(path)
    files = {path / add.path: add.partitionValues["part"] for add in active}
    assert set(files) == set(path.rglob("*.parquet"))
    expected = {1: "keep", 2: "drop", 3: "keep", 4: "drop"}
    observed = {}
    for file, partition in files.items():
        data = pq.ParquetFile(file).read()
        (row,) = data.to_pylist()
        observed[row["id"]] = partition
        if row["id"] in (1, 2):
            assert file.parent.name == f"part={partition}"
            assert row["part"] == partition
        else:
            assert file.parent.parent == path
            assert len(file.parent.name) == 2
            assert file.parent.name.isalnum()
            assert data.column_names == ["id"]
    assert observed == expected
    expired = {file for file, part in files.items() if part == "drop"}
    retained = {file: file.read_bytes() for file, part in files.items() if part == "keep"}
    # Missing files in an excluded partition make an accidental full scan observable.
    removed = {file: file.read_bytes() for file in expired}
    try:
        for file in expired:
            file.unlink()
        assert spark.read.format("delta").load(str(path)).where("part = 'keep'").orderBy("id").collect() == [
            (1, "keep"),
            (3, "keep"),
        ]
    finally:
        for file, data in removed.items():
            file.write_bytes(data)

    spark.sql(f"DELETE FROM {name} WHERE part = 'drop'").collect()  # noqa: S608
    assert {path / add.path for add in _active_files(path)} == set(retained)
    old = time.time() - 8 * 24 * 3600
    for file in files:
        os.utime(file, (old, old))
    before = _tree(path)
    assert spark.sql(f"VACUUM {name} {mode} DRY RUN").collect() == []
    command = f"VACUUM {name} {mode} RETAIN 0 HOURS"
    with _settings(spark, **{"spark.databricks.delta.retentionDurationCheck.enabled": "false"}):
        assert _paths(spark.sql(command + " DRY RUN").collect()) == {str(file) for file in expired}
        assert _tree(path) == before
        assert _paths(spark.sql(command).collect()) == {str(path)}
    assert {file: file.read_bytes() for file in path.rglob("*.parquet")} == retained
    assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == [(1, "keep"), (3, "keep")]


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.1/spark/src/test/scala/org/apache/spark/sql/delta/DeltaVacuumSuite.scala#L591-L627
@pytest.mark.parametrize("partition", ["part", "_underscore_col_"])
@pytest.mark.parametrize("value", ["a b", "#hash", "a%b", "a/b", "a=b", None])
def test_vacuum_hidden_and_escaped_partitions(spark, tmp_path, partition, value):
    path = tmp_path / "vacuum"
    data = spark.createDataFrame([(1, value), (2, value)], f"id LONG, {partition} STRING")
    data.coalesce(1).write.format("delta").partitionBy(partition).save(str(path))
    active = path / unquote(_active_files(path)[0].path)
    orphan = active.parent / "orphan % #.txt"
    orphan.write_bytes(b"expired")
    hidden = [path / ".hidden.txt", path / "_hidden_dir" / "keep", path / ".hoodie" / "00001.commit"]
    for file in hidden:
        file.parent.mkdir(exist_ok=True)
        file.write_bytes(b"protected")
    old = time.time() - 8 * 24 * 3600
    for file in [active, orphan, *hidden]:
        os.utime(file, (old, old))
    before = _tree(path)
    assert _paths(spark.sql(f"VACUUM delta.`{path}` FULL DRY RUN").collect()) == {str(orphan)}
    assert _tree(path) == before
    assert _paths(spark.sql(f"VACUUM delta.`{path}` FULL").collect()) == {str(path)}
    assert not orphan.exists()
    assert active.read_bytes() == before[str(active.relative_to(path))]
    assert all(file.read_bytes() == b"protected" for file in hidden)
    assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == data.orderBy("id").collect()


# SPDX-SnippetEnd


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.1/spark/src/test/scala/org/apache/spark/sql/delta/DeltaVacuumSuite.scala#L816-L846
@pytest.mark.xfail(strict=True, reason="VACUUM empty-directory cleanup is not supported")
@pytest.mark.parametrize("populated", [False, True], ids=["empty", "active"])
def test_vacuum_directories_and_base_protection(spark, semantic_table, populated):
    name, path = semantic_table
    if populated:
        spark.sql(f"INSERT INTO {name} VALUES (1, 'kept')").collect()  # noqa: S608
    nested = path / "abc" / "def" / "orphan.txt"
    nested.parent.mkdir(parents=True)
    nested.write_bytes(b"expired")
    empty = path / "empty"
    empty.mkdir()
    old = time.time() - 8 * 24 * 3600
    for entry in [nested, nested.parent, nested.parent.parent, empty]:
        os.utime(entry, (old, old))
    assert _paths(spark.sql(f"VACUUM {name} DRY RUN").collect()) == {str(nested), str(empty)}
    with _settings(spark, **{"spark.databricks.delta.retentionDurationCheck.enabled": "false"}):
        for _ in range(3):
            assert _paths(spark.sql(f"VACUUM {name} RETAIN 0 HOURS").collect()) == {str(path)}
    assert not (path / "abc").exists()
    assert not empty.exists()
    assert path.is_dir()
    assert (path / "_delta_log").is_dir()
    assert spark.table(name).collect() == ([Row(id=1, part="kept")] if populated else [])


# SPDX-SnippetEnd


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.1/spark/src/test/scala/org/apache/spark/sql/delta/DeltaVacuumSuite.scala#L296-L317
@pytest.mark.parametrize("target_kind", ["name", "path", "delta-path"])
@pytest.mark.parametrize("clause", ["", "FULL", "RETAIN 168 HOURS", "FULL RETAIN 168 HOURS", "RETAIN 168.0 HOURS"])
def test_vacuum_retention_forms(spark, semantic_table, target_kind, clause):
    name, path = semantic_table
    spark.sql(f"INSERT INTO {name} VALUES (1, 'a')").collect()  # noqa: S608
    orphan = path / "orphan.txt"
    orphan.write_bytes(b"expired")
    recent = path / "recent.txt"
    recent.write_bytes(b"recent")
    old = time.time() - 8 * 24 * 3600
    os.utime(orphan, (old, old))
    target = {
        "name": name,
        "path": f"'{escape_sql_string_literal(str(path))}'",
        "delta-path": f"delta.`{path}`",
    }[target_kind]
    before = _tree(path)
    assert _paths(spark.sql(f"VACUUM {target} {clause} DRY RUN").collect()) == {str(orphan)}
    assert _tree(path) == before
    assert _paths(spark.sql(f"VACUUM {target} {clause}").collect()) == {str(path)}
    assert not orphan.exists()
    assert recent.read_bytes() == b"recent"
    assert spark.table(name).collect() == [Row(id=1, part="a")]


# SPDX-SnippetEnd


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.1/spark/src/test/scala/org/apache/spark/sql/delta/DeltaVacuumSuite.scala#L1359-L1459
@pytest.mark.parametrize(
    ("dry_run", "logging", "expired"),
    [(False, True, True), (True, True, True), (False, False, False), (False, True, False)],
    ids=["delete-audit", "dry-no-audit", "logging-disabled", "retain-audit"],
)
def test_vacuum_audit_metrics(spark, semantic_table, dry_run, logging, expired):
    name, path = semantic_table
    spark.sql(f"INSERT INTO {name} VALUES (1, 'a')").collect()  # noqa: S608
    orphan = path / "orphan.txt"
    orphan.write_bytes(b"123456789")
    recent = path / "nested" / "recent" / "keep.txt"
    recent.parent.mkdir(parents=True)
    recent.write_bytes(b"keep")
    if expired:
        old = time.time() - 8 * 24 * 3600
        os.utime(orphan, (old, old))
    before = _commits(path)
    with _settings(
        spark,
        **{
            "spark.databricks.delta.vacuum.logging.enabled": str(logging).lower(),
            "spark.databricks.delta.vacuum.retentionWindowIgnore.enabled": "false",
        },
    ):
        result = spark.sql(f"VACUUM {name} RETAIN 168 HOURS {'DRY RUN' if dry_run else ''}").collect()
    expected_paths = ({str(orphan)} if expired else set()) if dry_run else {str(path)}
    assert _paths(result) == expected_paths
    assert orphan.exists() == (dry_run or not expired)
    assert recent.read_bytes() == b"keep"
    if dry_run or not logging:
        assert _commits(path) == before
    else:
        end, start = spark.sql(f"DESCRIBE HISTORY {name} LIMIT 2").collect()
        assert [end.operation, start.operation] == ["VACUUM END", "VACUUM START"]
        assert start.operationParameters == {
            "retentionCheckEnabled": "true",
            "specifiedRetentionMillis": str(168 * 3600 * 1000),
            "defaultRetentionMillis": str(168 * 3600 * 1000),
        }
        assert start.operationMetrics == {
            "numFilesToDelete": str(int(expired)),
            "sizeOfDataToDelete": str(9 * int(expired)),
        }
        assert end.operationParameters == {"status": "COMPLETED"}
        assert (path / "part=a").is_dir()
        assert end.operationMetrics == {"numDeletedFiles": str(int(expired)), "numVacuumedDirectories": "4"}
        assert max(_commits(path)) == max(before) + 2
    assert spark.table(name).collect() == [Row(id=1, part="a")]


# SPDX-SnippetEnd


_SCHEMA = StructType([StructField("id", LongType(), True), StructField("value", StringType(), True)])
_SETTINGS = {
    "spark.databricks.delta.vacuum.logging.enabled": "false",
    "spark.databricks.delta.vacuum.retentionWindowIgnore.enabled": "false",
    "spark.databricks.delta.retentionDurationCheck.enabled": "true",
}


@pytest.fixture
def vacuum_safety_table(spark, tmp_path):
    path = tmp_path / "vacuum_safety"
    spark.createDataFrame([(1, "kept"), (2, None)], _SCHEMA).coalesce(1).write.format("delta").save(str(path))
    # Old active files must remain protected independently of their modification time.
    old = time.time() - 8 * 24 * 3600
    for action in _active_files(path):
        os.utime(path / unquote(action.path), (old, old))
    return path


def _assert_table(spark, path):
    reopened = spark.read.format("delta").load(str(path))
    assert reopened.schema == _SCHEMA
    assert reopened.orderBy("id").collect() == [Row(id=1, value="kept"), Row(id=2, value=None)]


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.1/spark/src/test/scala/org/apache/spark/sql/delta/DeltaVacuumSuite.scala#L1359-L1459
def test_vacuum_logging_disabled_deletes_expired_orphan(spark, vacuum_safety_table):
    path = vacuum_safety_table
    orphan = path / "expired-orphan.txt"
    orphan.write_bytes(b"expired and deletable")
    old = time.time() - 8 * 24 * 3600
    os.utime(orphan, (old, old))
    before = _vacuum_tree(path)
    commits = _commits(path)
    history = spark.sql(f"DESCRIBE HISTORY delta.`{path}`").collect()
    active = _active_files(path)
    _assert_table(spark, path)

    with _settings(spark, **_SETTINGS):
        command = f"VACUUM delta.`{path}` FULL RETAIN 168 HOURS"
        assert _paths(spark.sql(f"{command} DRY RUN").collect()) == {str(orphan)}
        assert _vacuum_tree(path) == before
        assert _paths(spark.sql(command).collect()) == {str(path)}
        assert not orphan.exists()
        assert _vacuum_tree(path) == {key: value for key, value in before.items() if key != orphan.name}
        assert _commits(path) == commits
        assert spark.sql(f"DESCRIBE HISTORY delta.`{path}`").collect() == history
        assert _active_files(path) == active
        _assert_table(spark, path)

        assert _paths(spark.sql(f"{command} DRY RUN").collect()) == set()
        assert _paths(spark.sql(command).collect()) == {str(path)}
        assert _vacuum_tree(path) == {key: value for key, value in before.items() if key != orphan.name}
        assert _commits(path) == commits
        assert spark.sql(f"DESCRIBE HISTORY delta.`{path}`").collect() == history
        _assert_table(spark, path)


# SPDX-SnippetEnd


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.1/spark/src/main/scala/org/apache/spark/sql/delta/commands/VacuumCommand.scala#L1021-L1065
@pytest.mark.parametrize(
    "directory_cleanup",
    [
        pytest.param(False, id="files-only"),
        pytest.param(
            True,
            id="directory-cleanup",
            marks=pytest.mark.xfail(strict=True, reason="VACUUM empty-directory cleanup is not supported"),
        ),
    ],
)
@pytest.mark.parametrize("child_name", ["recent.txt", ".hidden", "_hidden", "_hidden_dir/keep.txt"])
def test_vacuum_visible_directory_preserves_protected_child(spark, vacuum_safety_table, child_name, directory_cleanup):
    path = vacuum_safety_table
    visible = path / "visible"
    child = visible / child_name
    child.parent.mkdir(parents=True)
    child.write_bytes(b"protected child")
    orphan = visible / "expired-orphan.txt"
    orphan.write_bytes(b"expired sibling")
    old = time.time() - 8 * 24 * 3600
    for entry in [orphan, visible]:
        os.utime(entry, (old, old))
    if child_name != "recent.txt":
        os.utime(child, (old, old))
    before = _vacuum_tree(path)
    commits = _commits(path)
    active = _active_files(path)
    history = spark.sql(f"DESCRIBE HISTORY delta.`{path}`").collect()
    expected = {key: value for key, value in before.items() if key != "visible/expired-orphan.txt"}

    with _settings(spark, **_SETTINGS):
        command = f"VACUUM delta.`{path}` FULL RETAIN 168 HOURS"
        assert _paths(spark.sql(f"{command} DRY RUN").collect()) == {str(orphan)}
        assert _vacuum_tree(path) == before
        assert _paths(spark.sql(command).collect()) == {str(path)}
        assert not orphan.exists()
        assert _vacuum_tree(path) == expected
        # File-only VACUUM leaves directories intact. Future directory cleanup must also
        # preserve nonempty parents containing recent or hidden children.
        for _ in range(2):
            assert _paths(spark.sql(f"{command} DRY RUN").collect()) == ({str(visible)} if directory_cleanup else set())
            assert _vacuum_tree(path) == expected
            assert _paths(spark.sql(command).collect()) == {str(path)}
            assert visible.is_dir()
            assert child.parent.is_dir()
            assert child.read_bytes() == b"protected child"
            assert path.is_dir()
            assert (path / "_delta_log").is_dir()
            assert _vacuum_tree(path) == expected
            assert _commits(path) == commits
            assert _active_files(path) == active
            assert spark.sql(f"DESCRIBE HISTORY delta.`{path}`").collect() == history
            _assert_table(spark, path)


# SPDX-SnippetEnd


def _vacuum_tree(path):
    # Spark records VACUUM LITE bookkeeping even when transaction-log auditing is off.
    auxiliary = {"_delta_log/_last_vacuum_info", "_delta_log/._last_vacuum_info.crc"}
    return {key: value for key, value in _tree(path).items() if key not in auxiliary}


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetAttributionText: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/test/scala/org/apache/spark/sql/delta/DeltaVacuumSuite.scala#L1728-L1806
def test_vacuum_lite_removes_logged_files_only(spark, tmp_path):
    path = tmp_path / "lite"
    target = f"delta.`{path}`"
    spark.range(3, numPartitions=1).write.format("delta").option("delta.enableChangeDataFeed", "true").option(
        "delta.enableInCommitTimestamps", "true"
    ).save(str(path))
    original = path / unquote(_active_files(path)[0].path)
    spark.sql(f"UPDATE {target} SET id = 4 WHERE id = 1").collect()  # noqa: S608
    actions = _commits(path)[1]
    changes = {path / unquote(action["cdc"]["path"]) for action in actions if "cdc" in action}
    assert changes
    assert all(file.parent.name == "_change_data" for file in changes)
    assert sorted(
        (row["id"], row["_change_type"]) for file in changes for row in pq.ParquetFile(file).read().to_pylist()
    ) == [(1, "update_preimage"), (4, "update_postimage")]
    eligible = changes | {original}
    untracked = path / "orphan % #.txt"
    untracked.write_bytes(b"untracked")
    empty = path / "empty"
    empty.mkdir()
    # In-commit timestamps protect recent change files even if the commit mtimes are old.
    assert any("inCommitTimestamp" in action.get("commitInfo", {}) for action in actions)
    for file in (path / "_delta_log").glob("*.json"):
        os.utime(file, (1, 1))
    before = _tree(path)
    assert spark.sql(f"VACUUM {target} LITE DRY RUN").collect() == []
    with _settings(
        spark,
        **{
            "spark.databricks.delta.retentionDurationCheck.enabled": "false",
            "spark.databricks.delta.vacuum.lite.enabled": "true",
        },
    ):
        command = f"VACUUM {target} LITE RETAIN 0 HOURS"
        dry = spark.sql(f"{command} DRY RUN")
        assert dry.schema == StructType([StructField("path", StringType(), True)])
        expected = {str(file) for file in eligible}
        assert _paths(dry.collect()) == expected
        assert _paths(spark.sql(f"VACUUM {target} DRY RUN RETAIN 0 HOURS").collect()) == expected
        assert _paths(spark.sql(f"VACUUM {target} FULL RETAIN 0 HOURS DRY RUN").collect()) == expected | {
            str(untracked)
        }
        assert _tree(path) == before
        size = sum(file.stat().st_size for file in eligible)
        assert _paths(spark.sql(command).collect()) == {str(path)}
        assert spark.sql(f"{command} DRY RUN").collect() == []
        assert _paths(spark.sql(f"VACUUM {target} FULL RETAIN 0 HOURS DRY RUN").collect()) == {str(untracked)}
    assert all(not file.exists() for file in eligible)
    assert empty.is_dir()
    assert (path / "_change_data").is_dir()
    assert untracked.read_bytes() == b"untracked"
    assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == [Row(id=i) for i in (0, 2, 4)]
    assert json.loads((path / "_delta_log/_last_vacuum_info").read_bytes()) == {
        "latestCommitVersionOutsideOfRetentionWindow": 1
    }
    end, start = spark.sql(f"DESCRIBE HISTORY {target} LIMIT 2").collect()
    assert start.operationMetrics == {"numFilesToDelete": str(len(eligible)), "sizeOfDataToDelete": str(size)}
    assert end.operationMetrics == {"numDeletedFiles": str(len(eligible)), "numVacuumedDirectories": "1"}
    with _settings(spark, **{"spark.databricks.delta.retentionDurationCheck.enabled": "false"}):
        spark.sql(f"VACUUM {target} FULL RETAIN 0 HOURS").collect()
    assert not untracked.exists()
    assert json.loads((path / "_delta_log/_last_vacuum_info").read_bytes()) == {}


# SPDX-SnippetEnd


def test_vacuum_lite_after_changing_partition_columns(spark, tmp_path):
    path = tmp_path / "partitioned"
    spark.sql("SELECT 1 AS id, 'a' AS _part").write.format("delta").partitionBy("_part").save(str(path))
    removed = path / unquote(_active_files(path)[0].path)
    spark.sql("SELECT 2 AS id, 'b' AS value").write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(str(path))
    sibling = removed.parent / "orphan.txt"
    sibling.write_bytes(b"untracked")
    before = _vacuum_tree(path)
    command = f"VACUUM delta.`{path}` LITE RETAIN 0 HOURS"
    settings = {
        "spark.databricks.delta.retentionDurationCheck.enabled": "false",
        "spark.databricks.delta.vacuum.logging.enabled": "false",
    }
    with _settings(spark, **settings):
        assert _paths(spark.sql(command + " DRY RUN").collect()) == {str(removed)}
        assert _vacuum_tree(path) == before
        spark.sql(command).collect()
    assert _vacuum_tree(path) == {k: v for k, v in before.items() if k != str(removed.relative_to(path))}
    assert spark.read.format("delta").load(str(path)).collect() == [Row(id=2, value="b")]


def test_vacuum_lite_retains_recent_commit_and_recent_tombstone(spark, semantic_table):
    name, path = semantic_table
    spark.sql(f"INSERT INTO {name} VALUES (1, 'a % #'), (2, 'b')").collect()  # noqa: S608
    removed = {row.partitionValues["part"]: path / unquote(row.path) for row in _active_files(path)}
    spark.sql(f"INSERT OVERWRITE {name} VALUES (3, 'c')").collect()  # noqa: S608
    actions = _commits(path)[2]
    old = time.time() - 8 * 24 * 3600
    for action in actions:
        if "remove" in action and path / unquote(action["remove"]["path"]) == removed["a % #"]:
            action["remove"]["deletionTimestamp"] = int(old * 1000)
    log = path / "_delta_log"
    (log / f"{2:020}.json").write_text("".join(json.dumps(action) + "\n" for action in actions))
    for file in removed.values():
        os.utime(file, (old, old))
    # A stale tombstone in a recent commit must wait for the commit to age out.
    assert spark.sql(f"VACUUM {name} LITE DRY RUN").collect() == []
    for file in log.glob("*.json"):
        os.utime(file, (old, old))
    before = _vacuum_tree(path)
    expired = removed["a % #"]
    retained = removed["b"]
    with _settings(spark, **_SETTINGS):
        assert spark.sql(f"VACUUM {name} LITE RETAIN 240 HOURS DRY RUN").collect() == []
        assert _paths(spark.sql(f"VACUUM {name} LITE DRY RUN").collect()) == {str(expired)}
        assert _paths(spark.sql(f"VACUUM {name} LITE").collect()) == {str(path)}
    assert _vacuum_tree(path) == {k: v for k, v in before.items() if k != str(expired.relative_to(path))}
    assert expired.parent.is_dir()
    assert retained.is_file()
    # Progress must stop before commit 2 so the deferred tombstone is revisited once it expires.
    assert json.loads((log / "_last_vacuum_info").read_bytes()) == {"latestCommitVersionOutsideOfRetentionWindow": 1}
    spark.sql(f"INSERT INTO {name} VALUES (4, 'd')").collect()  # noqa: S608
    with _settings(spark, **{"spark.databricks.delta.retentionDurationCheck.enabled": "false"}):
        assert _paths(spark.sql(f"VACUUM {name} LITE RETAIN 0 HOURS DRY RUN").collect()) >= {str(retained)}
        spark.sql(f"VACUUM {name} LITE RETAIN 0 HOURS").collect()
    assert not retained.exists()
    assert spark.table(name).orderBy("id").collect() == [Row(id=3, part="c"), Row(id=4, part="d")]


@pytest.mark.parametrize("transition", ["disabled", "re-enabled", "pruned-after-disable"])
def test_vacuum_lite_preserves_historical_in_commit_timestamps(spark, tmp_path, transition):
    path = tmp_path / f"ict_{transition}"
    target = f"delta.`{path}`"
    log = path / "_delta_log"
    writer = (
        spark.range(3, numPartitions=1)
        .write.format("delta")
        .option("delta.enableChangeDataFeed", "true")
        .option("delta.enableInCommitTimestamps", "true")
    )
    if transition == "pruned-after-disable":
        writer = writer.option("delta.checkpointInterval", "2")
    writer.save(str(path))
    spark.sql(f"UPDATE {target} SET id = 4 WHERE id = 1").collect()  # noqa: S608
    changes = {path / unquote(action["cdc"]["path"]) for action in _commits(path)[1] if "cdc" in action}
    assert changes
    if transition == "pruned-after-disable":
        with _settings(
            spark,
            **{
                "spark.databricks.delta.retentionDurationCheck.enabled": "false",
                "spark.databricks.delta.vacuum.logging.enabled": "false",
            },
        ):
            spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS").collect()
        assert json.loads((log / "_last_vacuum_info").read_bytes()) == {
            "latestCommitVersionOutsideOfRetentionWindow": 1
        }
    spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'false')").collect()
    if transition == "re-enabled":
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'true')").collect()
    else:
        spark.sql(f"UPDATE {target} SET id = 5 WHERE id = 2").collect()  # noqa: S608
    latest_version = max(_commits(path))
    post_changes = {
        path / unquote(action["cdc"]["path"]) for action in _commits(path)[latest_version] if "cdc" in action
    }
    if transition == "pruned-after-disable":
        (log / f"{0:020}.json").unlink()
        # Keep v1.json so progress at v1 remains contiguous; checkpoint at v2 is also present.
        assert (log / f"{2:020}.checkpoint.parquet").is_file()
    old = time.time() - 8 * 24 * 3600
    for file in log.glob("*.json"):
        os.utime(file, (old, old))

    assert spark.sql(f"VACUUM {target} LITE DRY RUN").collect() == []
    spark.sql(f"VACUUM {target} LITE").collect()
    if transition != "pruned-after-disable":
        assert all(file.is_file() for file in changes)
        cdf_rows = (
            spark.read.format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", 1)
            .option("endingVersion", 1)
            .load(str(path))
            .select("id", "_change_type")
            .collect()
        )
        assert sorted((row["id"], row["_change_type"]) for row in cdf_rows) == [
            (1, "update_preimage"),
            (4, "update_postimage"),
        ]
    else:
        assert post_changes
        assert all(file.is_file() for file in post_changes)
    with _settings(spark, **{"spark.databricks.delta.retentionDurationCheck.enabled": "false"}):
        spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS").collect()
    if transition != "pruned-after-disable":
        assert all(not file.exists() for file in changes)
    else:
        assert all(not file.exists() for file in post_changes)


@pytest.mark.parametrize(
    "case",
    ["pruned-prefix-after-disable", "gap-after-progress-disable", "pruned-prefix-recent-before-enable"],
)
def test_vacuum_lite_ict_pruned_history_boundary(spark, tmp_path, case):
    path = tmp_path / f"ict_pruned_{case}"
    target = f"delta.`{path}`"
    log = path / "_delta_log"

    if case == "pruned-prefix-recent-before-enable":
        spark.range(2, numPartitions=1).write.format("delta").option("delta.checkpointInterval", "2").save(str(path))
        spark.sql(f"INSERT INTO {target} VALUES (10)").collect()  # noqa: S608
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'true')").collect()
        assert (log / f"{2:020}.checkpoint.parquet").is_file()
        (log / f"{0:020}.json").unlink()
        assert spark.sql(f"VACUUM {target} LITE DRY RUN").collect() == []
        (log / f"{1:020}.crc").unlink()
        with pytest.raises(Exception, match="DELTA_CANNOT_VACUUM_LITE"):
            spark.sql(f"VACUUM {target} LITE DRY RUN").collect()
        return

    checkpoint_interval = "2" if case == "pruned-prefix-after-disable" else "3"
    (
        spark.range(2, numPartitions=1)
        .write.format("delta")
        .option("delta.enableInCommitTimestamps", "true")
        .option("delta.checkpointInterval", checkpoint_interval)
        .save(str(path))
    )
    spark.sql(f"INSERT OVERWRITE {target} VALUES (10)").collect()  # noqa: S608
    if case == "gap-after-progress-disable":
        with _settings(
            spark,
            **{
                "spark.databricks.delta.retentionDurationCheck.enabled": "false",
                "spark.databricks.delta.vacuum.logging.enabled": "false",
            },
        ):
            spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS").collect()
        assert json.loads((log / "_last_vacuum_info").read_bytes()) == {
            "latestCommitVersionOutsideOfRetentionWindow": 1
        }
        spark.sql(f"INSERT OVERWRITE {target} VALUES (20)").collect()  # noqa: S608
    old_versions = (0, 1) if case == "pruned-prefix-after-disable" else (0, 1, 2)
    old_s = time.time() - 9 * 24 * 3600
    for offset, version in enumerate(old_versions):
        ts_ms = int((old_s + offset) * 1000)
        actions = _commits(path)[version]
        for action in actions:
            if "commitInfo" in action and "inCommitTimestamp" in action["commitInfo"]:
                action["commitInfo"]["inCommitTimestamp"] = ts_ms
                action["commitInfo"]["timestamp"] = ts_ms
            if "remove" in action:
                action["remove"]["deletionTimestamp"] = ts_ms
        commit_file = log / f"{version:020}.json"
        commit_file.write_text("".join(json.dumps(action) + "\n" for action in actions))
        os.utime(commit_file, (old_s + offset, old_s + offset))
        crc_file = log / f"{version:020}.crc"
        if crc_file.is_file():
            crc_data = json.loads(crc_file.read_text())
            crc_data["inCommitTimestampOpt"] = ts_ms
            crc_file.write_text(json.dumps(crc_data))

    spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'false')").collect()
    spark.sql(f"INSERT INTO {target} VALUES (30)").collect()  # noqa: S608
    checkpoint_version = 2 if case == "pruned-prefix-after-disable" else 3
    assert (log / f"{checkpoint_version:020}.checkpoint.parquet").is_file()
    (log / f"{0:020}.json").unlink()
    if case == "gap-after-progress-disable":
        (log / f"{2:020}.json").unlink()

    before = _tree(path)
    for suffix in (" DRY RUN", ""):
        with pytest.raises(Exception, match="DELTA_CANNOT_VACUUM_LITE"):
            spark.sql(f"VACUUM {target} LITE{suffix}").collect()
        assert _tree(path) == before


@pytest.mark.parametrize(
    "case",
    [
        "non-ict",
        "ict-disabled-at-checkpoint",
        "ict-disabled-without-crc",
        "ict-disabled-with-dv-no-crc",
        "ict-disabled-v0-survives-gap",
        "ict-enabled-later-without-pre-anchor-crc",
    ],
)
def test_vacuum_lite_monotonizes_surviving_pre_anchor_commits(spark, tmp_path, case):
    path = tmp_path / f"pre_anchor_{case}"
    target = f"delta.`{path}`"
    log = path / "_delta_log"
    ict_disabled = case.startswith("ict-disabled-")
    writer = (
        spark.range(3, numPartitions=1)
        .write.format("delta")
        .option("delta.enableChangeDataFeed", "true")
        .option("delta.checkpointInterval", "2")
    )
    if ict_disabled:
        writer = writer.option("delta.enableInCommitTimestamps", "true")
    if case == "ict-disabled-without-crc":
        writer = writer.option("delta.writeChecksumFile.enabled", "false")
    if case == "ict-disabled-with-dv-no-crc":
        writer = writer.option("delta.enableDeletionVectors", "true").option("delta.writeChecksumFile.enabled", "false")
    writer.save(str(path))
    if case == "ict-disabled-with-dv-no-crc":
        spark.sql(f"DELETE FROM {target} WHERE id = 1").collect()  # noqa: S608
        assert not (log / f"{1:020}.crc").exists()
    else:
        spark.sql(f"UPDATE {target} SET id = 4 WHERE id = 1").collect()  # noqa: S608
    if ict_disabled:
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'false')").collect()
    else:
        spark.sql(f"INSERT INTO {target} VALUES (9)").collect()  # noqa: S608
    assert (log / f"{2:020}.checkpoint.parquet").is_file()
    with _settings(
        spark,
        **{
            "spark.databricks.delta.retentionDurationCheck.enabled": "false",
            "spark.databricks.delta.vacuum.logging.enabled": "false",
        },
    ):
        spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS").collect()
    assert json.loads((log / "_last_vacuum_info").read_bytes()) == {"latestCommitVersionOutsideOfRetentionWindow": 2}
    spark.sql(f"UPDATE {target} SET id = 5 WHERE id = 2").collect()  # noqa: S608
    cdc3 = {path / unquote(action["cdc"]["path"]) for action in _commits(path)[3] if "cdc" in action}
    assert cdc3
    if case == "ict-enabled-later-without-pre-anchor-crc":
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'true')").collect()
        (log / f"{1:020}.crc").unlink()
    if case == "ict-disabled-v0-survives-gap":
        (log / f"{1:020}.json").unlink()
    else:
        (log / f"{0:020}.json").unlink()
    now = time.time()
    old = now - 8 * 24 * 3600
    if ict_disabled:
        for file in log.glob("*.json"):
            os.utime(file, (old, old))
    else:
        os.utime(log / f"{1:020}.json", (now, now))
        for version in (2, 3):
            os.utime(log / f"{version:020}.json", (old, old))

    assert spark.sql(f"VACUUM {target} LITE DRY RUN").collect() == []
    with _settings(spark, **{"spark.databricks.delta.vacuum.logging.enabled": "false"}):
        spark.sql(f"VACUUM {target} LITE").collect()
    assert all(file.is_file() for file in cdc3)
    assert json.loads((log / "_last_vacuum_info").read_bytes()) == {"latestCommitVersionOutsideOfRetentionWindow": 2}
    with _settings(spark, **{"spark.databricks.delta.retentionDurationCheck.enabled": "false"}):
        spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS").collect()
    assert all(not file.exists() for file in cdc3)


@pytest.mark.parametrize(
    "case",
    [
        "dv-anchor-before-checkpoint",
        "dv-default-logging-anchor-before-checkpoint",
        "enable-ict-at-checkpoint-no-crc",
        "no-crc-anchor-before-checkpoint-removes-file",
        "v0-recent-ict-gap-checkpoint",
    ],
)
def test_vacuum_lite_anchor_before_checkpoint_without_crc(spark, tmp_path, case):
    path = tmp_path / f"anchor_cp_{case}"
    target = f"delta.`{path}`"
    log = path / "_delta_log"

    if case == "dv-anchor-before-checkpoint":
        (
            spark.range(4, numPartitions=1)
            .write.format("delta")
            .option("delta.enableInCommitTimestamps", "true")
            .option("delta.enableDeletionVectors", "true")
            .option("delta.writeChecksumFile.enabled", "false")
            .option("delta.enableChangeDataFeed", "true")
            .option("delta.checkpointInterval", "3")
            .save(str(path))
        )
        spark.sql(f"DELETE FROM {target} WHERE id = 0").collect()  # noqa: S608
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'false')").collect()
        with _settings(
            spark,
            **{
                "spark.databricks.delta.retentionDurationCheck.enabled": "false",
                "spark.databricks.delta.vacuum.logging.enabled": "false",
            },
        ):
            spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS").collect()
        spark.sql(f"UPDATE {target} SET id = 10 WHERE id = 1").collect()  # noqa: S608
        cdc3 = {path / unquote(action["cdc"]["path"]) for action in _commits(path)[3] if "cdc" in action}
        assert cdc3
        assert (log / f"{3:020}.checkpoint.parquet").is_file()
        assert not (log / f"{2:020}.crc").exists()
        (log / f"{0:020}.json").unlink()
        old = time.time() - 8 * 24 * 3600
        for file in log.glob("*.json"):
            os.utime(file, (old, old))
        assert spark.sql(f"VACUUM {target} LITE DRY RUN").collect() == []
        assert all(file.is_file() for file in cdc3)
        with _settings(spark, **{"spark.databricks.delta.retentionDurationCheck.enabled": "false"}):
            assert _paths(spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS DRY RUN").collect()) >= {str(f) for f in cdc3}
            spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS").collect()
        assert all(not file.exists() for file in cdc3)
        return

    if case == "dv-default-logging-anchor-before-checkpoint":
        (
            spark.range(4, numPartitions=1)
            .write.format("delta")
            .option("delta.enableInCommitTimestamps", "true")
            .option("delta.enableDeletionVectors", "true")
            .option("delta.writeChecksumFile.enabled", "false")
            .option("delta.checkpointInterval", "5")
            .save(str(path))
        )
        spark.sql(f"DELETE FROM {target} WHERE id = 0").collect()  # noqa: S608
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'false')").collect()
        with _settings(spark, **{"spark.databricks.delta.retentionDurationCheck.enabled": "false"}):
            spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS").collect()
        assert json.loads((log / "_last_vacuum_info").read_bytes()) == {
            "latestCommitVersionOutsideOfRetentionWindow": 2
        }
        spark.sql(f"INSERT OVERWRITE {target} VALUES (10), (11)").collect()  # noqa: S608
        removed_v5 = {path / unquote(action["remove"]["path"]) for action in _commits(path)[5] if "remove" in action}
        assert removed_v5
        assert (log / f"{5:020}.checkpoint.parquet").is_file()
        assert not (log / f"{2:020}.crc").exists()
        for version in (0, 1):
            (log / f"{version:020}.json").unlink()
        assert spark.sql(f"VACUUM {target} LITE DRY RUN").collect() == []
        with _settings(spark, **{"spark.databricks.delta.retentionDurationCheck.enabled": "false"}):
            assert _paths(spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS DRY RUN").collect()) >= {
                str(f) for f in removed_v5
            }
            spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS").collect()
        assert all(not file.exists() for file in removed_v5)
        return

    if case == "enable-ict-at-checkpoint-no-crc":
        (
            spark.range(2, numPartitions=1)
            .write.format("delta")
            .option("delta.writeChecksumFile.enabled", "false")
            .option("delta.checkpointInterval", "3")
            .save(str(path))
        )
        spark.sql(f"INSERT OVERWRITE {target} VALUES (10)").collect()  # noqa: S608
        spark.sql(f"INSERT OVERWRITE {target} VALUES (20)").collect()  # noqa: S608
        with _settings(
            spark,
            **{
                "spark.databricks.delta.retentionDurationCheck.enabled": "false",
                "spark.databricks.delta.vacuum.logging.enabled": "false",
            },
        ):
            spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS").collect()
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'true')").collect()
        assert (log / f"{3:020}.checkpoint.parquet").is_file()
        for version in (0, 1):
            (log / f"{version:020}.json").unlink()
        assert spark.sql(f"VACUUM {target} LITE DRY RUN").collect() == []
        with _settings(spark, **{"spark.databricks.delta.vacuum.logging.enabled": "false"}):
            spark.sql(f"VACUUM {target} LITE").collect()
        assert json.loads((log / "_last_vacuum_info").read_bytes()) == {
            "latestCommitVersionOutsideOfRetentionWindow": 2
        }
        return

    if case == "no-crc-anchor-before-checkpoint-removes-file":
        (
            spark.range(2, numPartitions=1)
            .write.format("delta")
            .option("delta.enableInCommitTimestamps", "true")
            .option("delta.writeChecksumFile.enabled", "false")
            .option("delta.checkpointInterval", "4")
            .save(str(path))
        )
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'false')").collect()
        spark.sql(f"INSERT OVERWRITE {target} VALUES (10)").collect()  # noqa: S608
        with _settings(
            spark,
            **{
                "spark.databricks.delta.retentionDurationCheck.enabled": "false",
                "spark.databricks.delta.vacuum.logging.enabled": "false",
            },
        ):
            spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS").collect()
        spark.sql(f"INSERT OVERWRITE {target} VALUES (20)").collect()  # noqa: S608
        removed_v3 = {path / unquote(action["remove"]["path"]) for action in _commits(path)[3] if "remove" in action}
        assert removed_v3
        spark.sql(f"INSERT INTO {target} VALUES (30)").collect()  # noqa: S608
        assert (log / f"{4:020}.checkpoint.parquet").is_file()
        for version in (0, 1):
            (log / f"{version:020}.json").unlink()
        with _settings(spark, **{"spark.databricks.delta.retentionDurationCheck.enabled": "false"}):
            assert _paths(spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS DRY RUN").collect()) == {
                str(f) for f in removed_v3
            }
            spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS").collect()
        assert all(not file.exists() for file in removed_v3)
        return

    # v0-recent-ict-gap-checkpoint
    (
        spark.range(2, numPartitions=1)
        .write.format("delta")
        .option("delta.enableInCommitTimestamps", "true")
        .option("delta.enableChangeDataFeed", "true")
        .option("delta.checkpointInterval", "2")
        .save(str(path))
    )
    spark.sql(f"INSERT INTO {target} VALUES (10)").collect()  # noqa: S608
    spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'false')").collect()
    spark.sql(f"UPDATE {target} SET id = 20 WHERE id = 0").collect()  # noqa: S608
    cdc3 = {path / unquote(action["cdc"]["path"]) for action in _commits(path)[3] if "cdc" in action}
    assert cdc3
    (log / f"{1:020}.json").unlink()
    old = time.time() - 8 * 24 * 3600
    for file in log.glob("*.json"):
        os.utime(file, (old, old))
    assert spark.sql(f"VACUUM {target} LITE DRY RUN").collect() == []
    assert all(file.is_file() for file in cdc3)


@pytest.mark.parametrize("case", ["no-boundary", "earlier-boundary"])
def test_vacuum_lite_preserves_progress_with_longer_retention(spark, tmp_path, case):
    path = tmp_path / f"progress_{case}"
    target = f"delta.`{path}`"
    log = path / "_delta_log"
    spark.range(1, numPartitions=1).write.format("delta").option("delta.checkpointInterval", "1").save(str(path))
    spark.sql(f"INSERT OVERWRITE {target} VALUES (1)").collect()  # noqa: S608
    spark.sql(f"INSERT OVERWRITE {target} VALUES (2)").collect()  # noqa: S608
    settings = {
        "spark.databricks.delta.retentionDurationCheck.enabled": "false",
        "spark.databricks.delta.vacuum.logging.enabled": "false",
        "spark.databricks.delta.vacuum.retentionWindowIgnore.enabled": "false",
    }
    with _settings(spark, **settings):
        spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS").collect()
        assert json.loads((log / "_last_vacuum_info").read_bytes()) == {
            "latestCommitVersionOutsideOfRetentionWindow": 2
        }
        if case == "no-boundary":
            (log / f"{0:020}.json").unlink()
            (log / f"{1:020}.json").unlink()
            spark.sql(f"VACUUM {target} LITE RETAIN 500 HOURS").collect()
        else:
            old = time.time() - 10 * 24 * 3600
            for version in (0, 1):
                os.utime(log / f"{version:020}.json", (old, old))
            spark.sql(f"VACUUM {target} LITE RETAIN 168 HOURS").collect()
            (log / f"{0:020}.json").unlink()
            (log / f"{1:020}.json").unlink()
        assert json.loads((log / "_last_vacuum_info").read_bytes()) == {
            "latestCommitVersionOutsideOfRetentionWindow": 2
        }
        removed = path / unquote(_active_files(path)[0].path)
        spark.sql(f"INSERT OVERWRITE {target} VALUES (3)").collect()  # noqa: S608
        assert _paths(spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS DRY RUN").collect()) == {str(removed)}
        spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS").collect()
    assert not removed.exists()
    assert spark.read.format("delta").load(str(path)).collect() == [Row(id=3)]


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetAttributionText: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/test/scala/org/apache/spark/sql/delta/DeltaVacuumSuite.scala#L1869-L1940
@pytest.mark.parametrize("gap", ["prefix", "middle", "after-progress"])
def test_vacuum_lite_requires_contiguous_history(spark, tmp_path, gap):
    path = tmp_path / "history"
    log = path / "_delta_log"
    spark.range(1, numPartitions=1).write.format("delta").option("delta.checkpointInterval", "1").save(str(path))
    target = f"delta.`{path}`"
    command = f"VACUUM {target} LITE RETAIN 0 HOURS"
    with _settings(spark, **{"spark.databricks.delta.retentionDurationCheck.enabled": "false"}):
        spark.sql(f"INSERT OVERWRITE {target} VALUES (1)").collect()  # noqa: S608
        if gap == "after-progress":
            with _settings(spark, **{"spark.databricks.delta.vacuum.logging.enabled": "false"}):
                spark.sql(command).collect()
            assert json.loads((log / "_last_vacuum_info").read_bytes()) == {
                "latestCommitVersionOutsideOfRetentionWindow": 1
            }
        removed = path / unquote(_active_files(path)[0].path)
        spark.sql(f"INSERT OVERWRITE {target} VALUES (2)").collect()  # noqa: S608
        assert (log / f"{2:020}.checkpoint.parquet").exists()
        if gap != "middle":
            (log / f"{0:020}.json").unlink()
        if gap == "prefix":
            (log / "_last_vacuum_info").write_text("incomplete")
        if gap == "after-progress":
            assert _paths(spark.sql(f"{command} DRY RUN").collect()) == {str(removed)}
        if gap != "prefix":
            (log / f"{1:020}.json").unlink()
        before = _tree(path)
        for suffix in (" DRY RUN", ""):
            with pytest.raises(Exception, match="DELTA_CANNOT_VACUUM_LITE"):
                spark.sql(command + suffix).collect()
            assert _tree(path) == before
        assert removed.is_file()
        assert spark.read.format("delta").load(str(path)).collect() == [Row(id=2)]


# SPDX-SnippetEnd


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetAttributionText: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/test/scala/org/apache/spark/sql/delta/DeltaVacuumSuite.scala#L1282-L1475
def _write_vacuum_dvs(writer, path):
    writer.range(3, numPartitions=1).write.format("delta").option("delta.enableDeletionVectors", "true").save(str(path))
    writer.sql(f"DELETE FROM delta.`{path}` WHERE id = 0").collect()  # noqa: S608
    (obsolete,) = path.rglob("deletion_vector_*.bin")
    writer.sql(f"DELETE FROM delta.`{path}` WHERE id = 1").collect()  # noqa: S608
    (current,) = set(path.rglob("deletion_vector_*.bin")) - {obsolete}
    return obsolete, current


def test_vacuum_lite_keeps_active_data_and_latest_dv(spark, tmp_path):
    path = tmp_path / "dv"
    obsolete, current = _write_vacuum_dvs(spark, path)
    before = _vacuum_tree(path)
    target = f"delta.`{path}`"
    with _settings(spark, **{"spark.databricks.delta.retentionDurationCheck.enabled": "false"}):
        assert spark.sql(f"VACUUM {target} LITE DRY RUN").collect() == []
        for mode in ("FULL", "LITE"):
            assert _paths(spark.sql(f"VACUUM {target} {mode} RETAIN 0 HOURS DRY RUN").collect()) == {str(obsolete)}
        with _settings(spark, **{"spark.databricks.delta.vacuum.logging.enabled": "false"}):
            spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS").collect()
            # Without audit commits Spark replays the latest version, including the now-missing DV.
            assert _paths(spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS DRY RUN").collect()) == {str(obsolete)}
    assert _vacuum_tree(path) == {k: v for k, v in before.items() if k != str(obsolete.relative_to(path))}
    assert current.is_file()
    assert spark.read.format("delta").load(str(path)).collect() == [Row(id=2)]


# SPDX-SnippetEnd


@pytest.mark.integration
@pytest.mark.parametrize("spark_writer", [True, False], ids=["spark-writes", "sail-writes"])
def test_vacuum_lite_dv_interoperability(spark, delta_jvm_spark, tmp_path, spark_writer):
    path = tmp_path / "dv"
    jvm = delta_jvm_spark.newSession()
    writer, cleaner = (jvm, spark) if spark_writer else (spark, jvm)
    obsolete, current = _write_vacuum_dvs(writer, path)
    command = f"VACUUM delta.`{path}` LITE RETAIN 0 HOURS"
    with (
        _settings(jvm, **{"spark.databricks.delta.retentionDurationCheck.enabled": "false"}),
        _settings(spark, **{"spark.databricks.delta.retentionDurationCheck.enabled": "false"}),
    ):
        for engine in (writer, cleaner):
            assert _paths(engine.sql(command + " DRY RUN").collect()) == {str(obsolete)}
        cleaner.sql(command).collect()
        assert current.is_file()
        assert not obsolete.exists()
        for engine in (writer, cleaner):
            assert engine.read.format("delta").load(str(path)).collect() == [Row(id=2)]
            assert engine.sql(command + " DRY RUN").collect() == []


@pytest.mark.integration
def test_vacuum_lite_progress_across_engines(spark, delta_jvm_spark, tmp_path):
    path = tmp_path / "progress"
    log = path / "_delta_log"
    jvm = delta_jvm_spark.newSession()
    target = f"delta.`{path}`"
    command = f"VACUUM {target} LITE RETAIN 0 HOURS"
    settings = {
        "spark.databricks.delta.retentionDurationCheck.enabled": "false",
        "spark.databricks.delta.vacuum.logging.enabled": "false",
    }
    with _settings(spark, **settings), _settings(jvm, **settings):
        jvm.range(1).write.format("delta").option("delta.checkpointInterval", "1").save(str(path))
        jvm.sql(f"INSERT OVERWRITE {target} VALUES (1)").collect()  # noqa: S608
        jvm.sql(command).collect()
        jvm.sql(f"INSERT OVERWRITE {target} VALUES (2)").collect()  # noqa: S608
        spark.sql(command).collect()
        removed = path / unquote(_active_files(path)[0].path)
        jvm.sql(f"INSERT OVERWRITE {target} VALUES (3)").collect()  # noqa: S608
        for version in (0, 1):
            (log / f"{version:020}.json").unlink()
        # Spark must be able to read Sail's marker after the original history is pruned.
        assert _paths(jvm.sql(f"{command} DRY RUN").collect()) == {str(removed)}
        assert spark.read.format("delta").load(str(path)).collect() == [Row(id=3)]


def test_vacuum_lite_ignores_corrupt_checksum_and_invalid_enablement(spark, tmp_path):
    # Case 1: ICT enabled with a checkpoint at v2 so v1 is uncached, and v1.crc is corrupt;
    # VACUUM LITE must fall back to the authoritative v1.json.
    p_ict = tmp_path / "corrupt_crc_ict"
    t_ict = f"delta.`{p_ict}`"
    log_ict = p_ict / "_delta_log"
    (
        spark.range(3, numPartitions=1)
        .write.format("delta")
        .option("delta.enableInCommitTimestamps", "true")
        .option("delta.checkpointInterval", "2")
        .save(str(p_ict))
    )
    spark.sql(f"INSERT OVERWRITE {t_ict} VALUES (10)").collect()  # noqa: S608
    spark.sql(f"INSERT OVERWRITE {t_ict} VALUES (20)").collect()  # noqa: S608
    spark.sql(f"INSERT OVERWRITE {t_ict} VALUES (30)").collect()  # noqa: S608
    assert (log_ict / f"{2:020}.checkpoint.parquet").is_file()
    (log_ict / f"{1:020}.crc").write_text("{corrupt")
    assert spark.sql(f"VACUUM {t_ict} LITE DRY RUN").collect() == []

    # Case 2: Historical ICT disabled at v3, v0 pruned, v1.crc corrupt, v2 checkpoint intact;
    # Pass 1 must ignore the corrupt .crc so Pass 3 recovers ICT from v2's checkpoint.
    p_hist = tmp_path / "corrupt_crc_hist"
    t_hist = f"delta.`{p_hist}`"
    log_hist = p_hist / "_delta_log"
    (
        spark.range(3, numPartitions=1)
        .write.format("delta")
        .option("delta.enableInCommitTimestamps", "true")
        .option("delta.enableChangeDataFeed", "true")
        .option("delta.checkpointInterval", "2")
        .save(str(p_hist))
    )
    spark.sql(f"UPDATE {t_hist} SET id = 4 WHERE id = 1").collect()  # noqa: S608
    spark.sql(f"INSERT INTO {t_hist} VALUES (5)").collect()  # noqa: S608
    spark.sql(f"ALTER TABLE {t_hist} SET TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'false')").collect()
    spark.sql(f"UPDATE {t_hist} SET id = 6 WHERE id = 2").collect()  # noqa: S608
    assert (log_hist / f"{2:020}.checkpoint.parquet").is_file()
    (log_hist / f"{0:020}.json").unlink()
    (log_hist / f"{1:020}.crc").write_text("{corrupt")
    if (log_hist / f"{2:020}.crc").exists():
        (log_hist / f"{2:020}.crc").unlink()
    old = time.time() - 8 * 24 * 3600
    for file in log_hist.glob("*.json"):
        os.utime(file, (old, old))
    assert spark.sql(f"VACUUM {t_hist} LITE DRY RUN").collect() == []

    # Case 3: Out-of-range inCommitTimestampEnablementVersion > latest must return a clean error,
    # not panic the server thread.
    p_bad = tmp_path / "bad_enablement"
    t_bad = f"delta.`{p_bad}`"
    spark.range(2, numPartitions=1).write.format("delta").option("delta.enableInCommitTimestamps", "true").save(
        str(p_bad)
    )
    log_bad = p_bad / "_delta_log"
    actions = _commits(p_bad)[0]
    for action in actions:
        if "metaData" in action:
            action["metaData"]["configuration"]["delta.inCommitTimestampEnablementVersion"] = "5"
            action["metaData"]["configuration"]["delta.inCommitTimestampEnablementTimestamp"] = "1000"
    (log_bad / f"{0:020}.json").write_text("".join(json.dumps(action) + "\n" for action in actions))
    if (log_bad / f"{0:020}.crc").exists():
        (log_bad / f"{0:020}.crc").unlink()
    with (
        _settings(spark, **{"spark.databricks.delta.retentionDurationCheck.enabled": "false"}),
        pytest.raises(Exception, match=r"delta\.inCommitTimestampEnablementVersion"),
    ):
        spark.sql(f"VACUUM {t_bad} LITE RETAIN 0 HOURS DRY RUN").collect()


def test_vacuum_lite_protects_restored_and_re_removed_file(spark, tmp_path):
    path = tmp_path / "restore_re_remove"
    target = f"delta.`{path}`"
    log = path / "_delta_log"
    spark.sql("SELECT 0 AS id").write.format("delta").save(str(path))
    restored_file = path / unquote(_active_files(path)[0].path)
    spark.sql(f"INSERT OVERWRITE {target} VALUES (1)").collect()  # noqa: S608
    v1_file = path / unquote(_active_files(path)[0].path)
    spark.sql(f"RESTORE TABLE {target} TO VERSION AS OF 0").collect()
    spark.sql(f"INSERT OVERWRITE {target} VALUES (2)").collect()  # noqa: S608

    # Age v0 and v1 outside the default retention window while keeping v2 and v3 inside retention,
    # and give v3's remove a stale deletionTimestamp so snapshot tombstone retention does not hide
    # the need to reconcile post-end commits.
    old_sec = time.time() - 10 * 24 * 3600
    old_ms = int(old_sec * 1000)
    for version in (0, 1):
        commit = log / f"{version:020}.json"
        actions = [json.loads(line) for line in commit.read_text().splitlines() if line.strip()]
        for action in actions:
            if "remove" in action:
                action["remove"]["deletionTimestamp"] = old_ms
        commit.write_text("".join(json.dumps(action) + "\n" for action in actions))
        os.utime(commit, (old_sec, old_sec))

    v3 = log / f"{3:020}.json"
    v3_actions = [json.loads(line) for line in v3.read_text().splitlines() if line.strip()]
    for action in v3_actions:
        if "remove" in action:
            action["remove"]["deletionTimestamp"] = old_ms
    v3.write_text("".join(json.dumps(action) + "\n" for action in v3_actions))

    assert spark.sql(f"VACUUM {target} LITE DRY RUN").collect() == []
    spark.sql(f"VACUUM {target} LITE").collect()
    assert restored_file.exists()
    assert spark.read.format("delta").option("versionAsOf", 2).load(str(path)).collect() == [Row(id=0)]
    assert json.loads((log / "_last_vacuum_info").read_bytes()) == {"latestCommitVersionOutsideOfRetentionWindow": 1}

    with _settings(spark, **{"spark.databricks.delta.retentionDurationCheck.enabled": "false"}):
        assert _paths(spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS DRY RUN").collect()) == {
            str(restored_file),
            str(v1_file),
        }
        spark.sql(f"VACUUM {target} LITE RETAIN 0 HOURS").collect()
    assert not restored_file.exists()
    assert not v1_file.exists()
    assert spark.read.format("delta").load(str(path)).collect() == [Row(id=2)]
