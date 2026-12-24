# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

from __future__ import annotations

import json
from urllib.parse import unquote

import pyarrow.parquet as pq
import pytest

from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _active_files, _commits, _effective, _settings, _table_name, _tree


def _parquet(path, add):
    file = path / unquote(add["path"])
    assert file.stat().st_size == add["size"]
    return pq.ParquetFile(file).read()


def _rewrite(path, version):
    commits = _commits(path)
    assert max(commits) == version
    actions = commits[version]
    assert not any("cdc" in action for action in actions)
    info = next(action["commitInfo"] for action in actions if "commitInfo" in action)
    assert info["operation"] == "REORG"
    assert info["operationParameters"]["applyPurge"] is True
    assert info["dataChange"] is False
    [add] = [action["add"] for action in actions if "add" in action]
    [remove] = [action["remove"] for action in actions if "remove" in action]
    assert add["dataChange"] is remove["dataChange"] is False
    assert add.get("deletionVector") is None
    return info, add, remove


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/test/scala/org/apache/spark/sql/delta/optimize/DeltaReorgSuite.scala#L110-L324
def test_reorg_purge_deletion_vectors_by_partition(spark, tmp_path):
    path = tmp_path / "dv"
    table = f"delta.`{path}`"
    spark.sql(
        f"CREATE TABLE {table} (id BIGINT, part STRING) USING delta PARTITIONED BY (part) "
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true', 'delta.enableRowTracking'='true', "
        "'delta.enableDeletionVectors'='true')"
    )
    spark.sql(f"INSERT INTO {table} VALUES (0,'x'),(1,'x'),(2,'x'),(3,'y'),(4,'y'),(5,'y')")
    query = f"SELECT id, part, _metadata.row_id, _metadata.row_commit_version FROM {table}"
    original = spark.sql(f"{query} ORDER BY id").collect()
    spark.sql(f"DELETE FROM {table} WHERE id IN (1,4)")
    spark.sql(f"INSERT INTO {table} VALUES (6,'x'),(7,'y')")
    expected = spark.sql(f"{query} ORDER BY id").collect()
    assert expected[:4] == [r for r in original if r.id not in (1, 4)]
    active = _active_files(path)
    vectors = {row.partitionValues["part"]: row for row in active if row.deletionVector}
    assert set(vectors) == {"x", "y"}
    before = _tree(path)
    purge = f"REORG TABLE {table} WHERE part = 'x' APPLY (PURGE)"
    thresholds = {
        "spark.databricks.delta.optimize.minFileSize": "0",
        "spark.databricks.delta.optimize.maxDeletedRowsRatio": "1",
    }
    with _settings(spark, **thresholds):
        metrics = spark.sql(purge).first().metrics
    assert (metrics.totalConsideredFiles, metrics.totalFilesSkipped) == (2, 1)
    assert (metrics.numFilesAdded, metrics.numFilesRemoved) == (1, 1)
    assert metrics.deletionVectorStats.numDeletionVectorsRemoved == 1
    assert metrics.deletionVectorStats.numDeletionVectorRowsRemoved == 1
    info, add, remove = _rewrite(path, 4)
    assert info["tags"]["delta.rowTracking.preserved"] == "true"
    assert json.loads(info["operationParameters"]["predicate"]) == ["part = 'x'"]
    assert remove["path"] == vectors["x"].path
    assert remove["deletionVector"] == vectors["x"].deletionVector
    assert {row.path for row in _active_files(path)} == {row.path for row in active if row != vectors["x"]} | {
        add["path"]
    }
    config = _effective(path, "metaData")["configuration"]
    row_id = config["delta.rowTracking.materializedRowIdColumnName"]
    version = config["delta.rowTracking.materializedRowCommitVersionColumnName"]

    def check_partition(add, part):
        physical = _parquet(path, add)
        assert add["partitionValues"] == {"part": part}
        partition = {"part": part} if "part" in physical.column_names else {}
        assert physical.sort_by("id").to_pylist() == [
            {"id": r.id, row_id: r.row_id, version: r.row_commit_version, **partition}
            for r in original
            if r.part == part and r.id not in (1, 4)
        ]

    check_partition(add, "x")
    assert spark.sql(purge).first().metrics.numFilesRemoved == 0
    assert max(_commits(path)) == 4
    assert spark.sql(f"REORG TABLE {table} APPLY (PURGE)").first().metrics.numFilesRemoved == 1
    info, add, remove = _rewrite(path, 5)
    assert info["operationParameters"]["predicate"] == "[]"
    assert remove["path"] == vectors["y"].path
    check_partition(add, "y")
    assert all(row.deletionVector is None for row in _active_files(path))
    assert spark.sql(f"{query} ORDER BY id").collect() == expected
    assert spark.sql(f"{query} VERSION AS OF 1 ORDER BY id").collect() == original
    assert spark.sql(f"{query} VERSION AS OF 3 ORDER BY id").collect() == expected
    changes = spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", 2).load(str(path))
    assert changes.select("id", "_change_type", "_commit_version").orderBy("id").collect() == [
        (1, "delete", 2),
        (4, "delete", 2),
        (6, "insert", 3),
        (7, "insert", 3),
    ]
    assert before.items() <= _tree(path).items()


@pytest.mark.parametrize("mapping", ["name", "id"])
@pytest.mark.parametrize("nested", [False, True])
def test_reorg_purge_dropped_columns(spark, tmp_path, request, mapping, nested):
    path = tmp_path / "mapped"
    table = _table_name("mapped")
    fields = "kept STRING, secret STRING"
    value = "'first', 'removed'"
    if nested:
        fields = "s STRUCT<kept: STRING, secret: STRING>"
        value = "named_struct('kept', 'first', 'secret', 'removed')"
    spark.sql(
        f"CREATE TABLE {table} (id BIGINT, {fields}) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ('delta.columnMapping.mode' = '{mapping}')"
    )
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {table}"))
    spark.sql(f"INSERT INTO {table} VALUES (1, {value})")
    prefix = "s." if nested else ""
    [old] = _active_files(path)
    raw = _parquet(path, old)
    kept = raw.column_names[1]
    if nested:
        kept = raw.schema.field(kept).type[0].name
    spark.sql(f"ALTER TABLE {table} RENAME COLUMN {prefix}kept TO renamed")
    purge = f"REORG TABLE {table} APPLY (PURGE)"
    assert spark.sql(purge).first().metrics.numFilesRemoved == 0
    spark.sql(f"ALTER TABLE {table} DROP COLUMN {prefix}secret")
    added = "named_struct('renamed', 'second')" if nested else "'second'"
    spark.sql(f"INSERT INTO {table} VALUES (2, {added})")
    [clean] = [row for row in _active_files(path) if row.path != old.path]
    version = max(_commits(path))
    before = _tree(path)
    metrics = spark.sql(purge).first().metrics
    assert (metrics.totalConsideredFiles, metrics.totalFilesSkipped) == (2, 1)
    _, add, remove = _rewrite(path, version + 1)
    assert remove["path"] == old.path
    assert {row.path for row in _active_files(path)} == {clean.path, add["path"]}
    actual = _parquet(path, add)
    assert actual.to_pylist() == [{raw.column_names[0]: 1, raw.column_names[1]: {kept: "first"} if nested else "first"}]
    assert spark.sql(f"SELECT id, {prefix}renamed FROM {table} ORDER BY id").collect() == [(1, "first"), (2, "second")]
    assert spark.sql(f"SELECT {prefix}secret FROM {table} VERSION AS OF 1").collect() == [("removed",)]
    assert spark.sql(purge).first().metrics.numFilesRemoved == 0
    assert max(_commits(path)) == version + 1
    assert before.items() <= _tree(path).items()


def test_reorg_purge_combines_only_affected_files(spark, semantic_table):
    name, path = semantic_table
    spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('delta.enableDeletionVectors'='true')")
    for i in (0, 2, 4):
        spark.sql(f"INSERT INTO {name} VALUES ({i}, 'p'), ({i + 1}, 'p')")
    spark.sql(f"DELETE FROM {name} WHERE id IN (0, 3)")
    [untouched] = [row for row in _active_files(path) if row.deletionVector is None]
    metrics = spark.sql(f"REORG TABLE {name} APPLY (PURGE)").first().metrics
    assert (metrics.numFilesRemoved, metrics.numFilesAdded) == (2, 1)
    assert metrics.deletionVectorStats.numDeletionVectorsRemoved == 2
    active = _active_files(path)
    assert untouched in active
    [added] = [row for row in active if row.path != untouched.path]
    assert sorted(_parquet(path, added)["id"].to_pylist()) == [1, 2]
    assert spark.table(name).orderBy("id").collect() == [(i, "p") for i in (1, 2, 4, 5)]


# SPDX-SnippetEnd


def test_reorg_purge_validates_only_in_scope_footers(spark, semantic_table):
    name, path = semantic_table
    spark.sql(f"INSERT INTO {name} VALUES (1, 'a'), (2, 'b')")
    spark.sql(f"INSERT INTO {name} VALUES (3, 'a')")
    broken = next(row for row in _active_files(path) if row.partitionValues["part"] == "b")
    (path / unquote(broken.path)).unlink()
    before = _tree(path)
    metrics = spark.sql(f"REORG TABLE {name} WHERE part = 'a' APPLY (PURGE)").first().metrics
    assert (metrics.totalConsideredFiles, metrics.numFilesRemoved) == (2, 0)
    with pytest.raises(Exception, match=r"(?i)(not found|no such file)"):
        spark.sql(f"REORG TABLE {name} APPLY (PURGE)").collect()
    assert _tree(path) == before


@pytest.mark.integration
def test_reorg_purge_delta_spark_interop(spark, delta_jvm_spark, tmp_path):
    jvm = delta_jvm_spark
    path = tmp_path / "interop"
    table = f"delta.`{path}`"
    jvm.sql(
        f"CREATE TABLE {table} (id BIGINT, secret STRING) USING delta "
        "TBLPROPERTIES ('delta.columnMapping.mode'='name', 'delta.enableRowTracking'='true', "
        "'delta.enableDeletionVectors'='true', 'delta.enableChangeDataFeed'='true')"
    )
    jvm.sql(f"INSERT INTO {table} VALUES (1,'a'),(2,'b'),(3,'c')")
    jvm.sql(f"DELETE FROM {table} WHERE id = 2")
    jvm.sql(f"ALTER TABLE {table} DROP COLUMN secret")
    query = f"SELECT id, _metadata.row_id, _metadata.row_commit_version FROM {table} ORDER BY id"
    original = jvm.sql(query).collect()
    assert [row.id for row in original] == [1, 3]
    [old] = _active_files(path)
    assert old.deletionVector["cardinality"] == 1
    purge = f"REORG TABLE {table} APPLY (PURGE)"
    result = spark.sql(purge)
    assert result.first().metrics.numFilesRemoved == 1
    assert result.schema == jvm.sql(purge).schema
    _, add, remove = _rewrite(path, 4)
    assert remove["path"] == old.path
    metadata = _effective(path, "metaData")
    [field] = json.loads(metadata["schemaString"])["fields"]
    physical_id = field["metadata"]["delta.columnMapping.physicalName"]
    config = metadata["configuration"]
    physical = _parquet(path, add)
    assert set(physical.column_names) == {
        physical_id,
        config["delta.rowTracking.materializedRowIdColumnName"],
        config["delta.rowTracking.materializedRowCommitVersionColumnName"],
    }
    assert sorted(physical[physical_id].to_pylist()) == [1, 3]
    for engine in (spark, jvm):
        assert engine.sql(query).collect() == original
        assert engine.sql(f"SELECT * FROM {table} VERSION AS OF 1 ORDER BY id").collect() == [
            (1, "a"),
            (2, "b"),
            (3, "c"),
        ]
        changes = engine.read.format("delta").option("readChangeFeed", "true").option("startingVersion", 4)
        assert changes.load(str(path)).collect() == []
    spark.sql(f"INSERT INTO {table} VALUES (4),(5)")
    spark.sql(f"DELETE FROM {table} WHERE id = 4")
    assert any(file.deletionVector for file in _active_files(path))
    expected = spark.sql(query).collect()
    assert jvm.sql(purge).first().metrics.numFilesRemoved == 1
    assert spark.sql(query).collect() == expected
    assert spark.sql(purge).first().metrics.numFilesRemoved == 0


def test_reorg_purge_preserves_shredded_variant_files(spark, tmp_path):
    table = f"delta.`{tmp_path}`"
    spark.sql(
        f"CREATE TABLE {table} (id INT, payload VARIANT) USING delta "
        "TBLPROPERTIES ('delta.enableVariantShredding'='true')"
    )
    spark.sql(f"""INSERT INTO {table} SELECT 1, parse_json('{{"x":2}}')""")
    [file] = _active_files(tmp_path)
    assert "typed_value" in _parquet(tmp_path, file).schema.field("payload").type.names
    before = _tree(tmp_path)
    assert spark.sql(f"REORG TABLE {table} APPLY (PURGE)").first().metrics.numFilesRemoved == 0
    assert _tree(tmp_path) == before
