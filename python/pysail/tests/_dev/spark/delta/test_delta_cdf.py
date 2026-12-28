# SPDX-License-Identifier: Apache-2.0

import json
import os
import re
from contextlib import nullcontext
from datetime import UTC, datetime
from urllib.parse import unquote

import pyarrow.parquet as pq
import pytest
from pyspark.sql.functions import col
from pyspark.sql.types import LongType, StringType, TimestampType

from pysail.testing._dev.spark.utils.jvm import classic_spark_mode
from pysail.testing.spark.utils.sql import escape_sql_identifier, escape_sql_string_literal


def _actions(path, version):
    return [json.loads(line) for line in (path / "_delta_log" / f"{version:020}.json").read_text().splitlines()]


def _assert_cdc_metrics(path, version, operation):
    actions = _actions(path, version)
    info = next(action["commitInfo"] for action in actions if "commitInfo" in action)
    assert info["operation"] == operation
    cdc = [action["cdc"] for action in actions if "cdc" in action]
    assert cdc
    metrics = info["operationMetrics"]
    count_key, bytes_key = (
        ("numTargetChangeFilesAdded", "numTargetChangeFileBytes")
        if operation == "MERGE"
        else ("numAddedChangeFiles", "changeFileBytes")
    )
    assert int(metrics[count_key]) == len(cdc)
    assert int(metrics[bytes_key]) == sum(action["size"] for action in cdc)
    for action in cdc:
        assert (path / unquote(action["path"])).stat().st_size == action["size"]
    if operation == "MERGE":
        assert "numAddedChangeFiles" not in metrics
        assert "changeFileBytes" not in metrics
    return metrics


def _feed(spark, path, start=0, end=None, **options):
    reader = spark.read.format("delta").option("readChangeFeed", "true")
    if start is not None:
        reader = reader.option("startingVersion", start)
    if end is not None:
        reader = reader.option("endingVersion", end)
    return reader.options(**options).load(str(path))


def _changes(spark, path, start, end=None):
    return sorted(tuple(row) for row in _feed(spark, path, start, end).select("id", "value", "_change_type").collect())


def test_cdf_append_overwrite_and_metadata(spark, tmp_path):
    path = tmp_path / "cdf"
    spark.range(3, numPartitions=1).write.format("delta").option("delta.enableChangeDataFeed", "true").save(str(path))
    spark.range(3, 5).write.format("delta").mode("append").save(str(path))
    spark.range(7, 9).write.format("delta").mode("overwrite").save(str(path))
    rows = (
        _feed(spark, path)
        .selectExpr("id", "_change_type", "_commit_version", "unix_micros(_commit_timestamp) AS commit_micros")
        .collect()
    )
    assert sorted(tuple(row)[:3] for row in rows) == sorted(
        [(i, "insert", 0) for i in range(3)]
        + [(i, "insert", 1) for i in range(3, 5)]
        + [(i, "delete", 2) for i in range(5)]
        + [(i, "insert", 2) for i in range(7, 9)]
    )
    for row in rows:
        actions = _actions(path, row["_commit_version"])
        timestamp = next(
            (a["commitInfo"]["inCommitTimestamp"] for a in actions if "inCommitTimestamp" in a.get("commitInfo", {})),
            None,
        )
        if timestamp is None:
            timestamp = (path / "_delta_log" / f"{row['_commit_version']:020}.json").stat().st_mtime_ns // 1_000_000
        assert row.commit_micros == timestamp * 1000
    schema = _feed(spark, path).schema
    assert schema["_change_type"].dataType == StringType()
    assert schema["_commit_version"].dataType == LongType()
    assert schema["_commit_timestamp"].dataType == TimestampType()
    assert _feed(spark, path, 1, 1).count() == 2
    assert _feed(spark, path).where("_commit_version = 2 AND _change_type = 'delete'").select("id").count() == 5
    assert len(_feed(spark, path).select("_commit_version").limit(1).collect()) == 1
    assert spark.read.format("delta").load(str(path)).columns == ["id"]
    assert sorted(row.id for row in spark.read.format("delta").load(str(path)).collect()) == [7, 8]


@pytest.mark.parametrize("deletion_vectors", [False, True])
@pytest.mark.parametrize("column_mapping", ["none", "name", "id"])
def test_cdf_update_delete_merge(spark, tmp_path, deletion_vectors, column_mapping):
    path = tmp_path / "cdf_dml"
    writer = (
        spark.createDataFrame(
            [(1, "a", "x"), (2, "b", None), (3, "c", "x"), (9, "keep", "x")], "id LONG, value STRING, p STRING"
        )
        .coalesce(1)
        .write.format("delta")
        .partitionBy("p")
        .option("delta.enableChangeDataFeed", "true")
        .option("delta.enableDeletionVectors", str(deletion_vectors).lower())
        .option("delta.columnMapping.mode", column_mapping)
    )
    writer.save(str(path))
    target = f"delta.`{path}`"
    assert spark.sql(f"UPDATE {target} SET value = 'updated', p = 'a% /b' WHERE id = 1").collect() == [(1,)]  # noqa: S608
    assert _changes(spark, path, 1, 1) == [(1, "a", "update_preimage"), (1, "updated", "update_postimage")]
    assert sorted((row.p, row["_change_type"]) for row in _feed(spark, path, 1, 1).collect()) == [
        ("a% /b", "update_postimage"),
        ("x", "update_preimage"),
    ]
    result = spark.sql(
        f"""MERGE INTO {target} t
        USING (SELECT * FROM VALUES (2L, 'merged'), (3L, 'delete'), (4L, 'new') AS v(id, value)) s
        ON t.id = s.id
        WHEN MATCHED AND s.value = 'delete' THEN DELETE
        WHEN MATCHED THEN UPDATE SET t.value = s.value
        WHEN NOT MATCHED THEN INSERT (id, value, p) VALUES (s.id, s.value, NULL)
        """  # noqa: S608
    )
    assert result.collect() == [(3, 1, 1, 1)]
    assert _changes(spark, path, 2, 2) == [
        (2, "b", "update_preimage"),
        (2, "merged", "update_postimage"),
        (3, "c", "delete"),
        (4, "new", "insert"),
    ]
    assert spark.sql(f"DELETE FROM {target} WHERE id = 2").collect() == [(1,)]  # noqa: S608
    assert _changes(spark, path, 3, 3) == [(2, "merged", "delete")]
    assert sorted((row.id, row.value) for row in spark.read.format("delta").load(str(path)).collect()) == [
        (1, "updated"),
        (4, "new"),
        (9, "keep"),
    ]
    for version, operation in [(1, "UPDATE"), (2, "MERGE"), (3, "DELETE")]:
        metrics = _assert_cdc_metrics(path, version, operation)
        if operation == "MERGE":
            assert [
                int(metrics[key]) for key in ("numTargetRowsUpdated", "numTargetRowsDeleted", "numTargetRowsInserted")
            ] == [1, 1, 1]
            assert int(metrics["numOutputRows"]) == (2 if deletion_vectors else 3)
        elif operation == "UPDATE":
            assert int(metrics["numUpdatedRows"]) == 1
            assert int(metrics.get("numOutputRows", 0)) == (1 if deletion_vectors else 3)
        else:
            assert int(metrics["numDeletedRows"]) == 1
            # MERGE's inserted row is in a separate file, so DELETE copies no rows.
            assert int(metrics.get("numOutputRows", 0)) == 0
        cdc = [a["cdc"] for a in _actions(path, version) if "cdc" in a]
        assert cdc
        for action in cdc:
            assert action["dataChange"] is False
            if column_mapping == "none":
                assert action["path"].startswith("_change_data/")
            else:
                assert re.fullmatch(r"[A-Za-z0-9]{2}/cdc-[^/]+\.parquet", action["path"])
            filename = path / unquote(action["path"])
            assert filename.stat().st_size == action["size"]
            assert "_change_type" in pq.ParquetFile(filename).schema_arrow.names


@pytest.mark.parametrize("deletion_vectors", [False, True], ids=["cow", "dv"])
@pytest.mark.parametrize(
    ("kind", "predicate", "deleted_ids"),
    [
        ("whole", "", (1, 2, 3, 4, 5)),
        ("partition", " WHERE p = 0", (1, 2)),
        ("null_partition", " WHERE p IS NULL", (5,)),
        ("no_match", " WHERE p = 99", ()),
        ("empty", "", ()),
        ("scanned", " WHERE id = 3", (3,)),
    ],
    ids=["whole", "partition", "null-partition", "no-match", "empty", "scanned"],
)
def test_cdf_metadata_and_scanned_delete(spark, tmp_path, deletion_vectors, kind, predicate, deleted_ids):
    path = tmp_path / "cdf_delete"
    initial = [] if kind == "empty" else [(1, 0), (2, 0), (3, 1), (4, 1), (5, None)]
    spark.createDataFrame(initial, "id INT, p INT").coalesce(1).write.format("delta").partitionBy("p").option(
        "delta.enableChangeDataFeed", "true"
    ).option("delta.enableDeletionVectors", str(deletion_vectors).lower()).save(str(path))
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    version = 1
    changes = [(id_, p, "insert", 0) for id_, p in initial]
    if deletion_vectors and initial:
        assert spark.sql(f"DELETE FROM {target} WHERE id = 1").collect() == [(1,)]  # noqa: S608
        assert any(
            action.get("add", {}).get("deletionVector", {}).get("cardinality") == 1 for action in _actions(path, 1)
        )
        assert _feed(spark, path, 1, 1).select("id", "p", "_change_type").collect() == [(1, 0, "delete")]
        initial = initial[1:]
        changes.append((1, 0, "delete", 1))
        version += 1

    deleted = [row for row in initial if row[0] in deleted_ids]
    result = spark.sql(f"DELETE FROM {target}{predicate}")  # noqa: S608
    assert result.columns == ["num_affected_rows"]
    assert result.collect() == [(len(deleted),)]
    final_version = int(max((path / "_delta_log").glob("*.json")).stem)
    assert final_version in (version - 1, version)
    if deleted:
        assert final_version == version
    actions = _actions(path, version) if final_version == version else []
    cdc = [action["cdc"] for action in actions if "cdc" in action]
    if actions:
        metrics = next(action["commitInfo"]["operationMetrics"] for action in actions if "commitInfo" in action)
        assert int(metrics["numDeletedRows"]) == len(deleted)
    if kind == "scanned":
        _assert_cdc_metrics(path, version, "DELETE")
        assert cdc
    else:
        # Whole-file removes carry inferred CDF, including the old DV's live-row mask.
        assert not cdc
        if actions:
            assert int(metrics["numAddedChangeFiles"]) == 0
        assert not any("add" in action for action in actions)
        if deletion_vectors and kind in ("whole", "partition"):
            assert any(action.get("remove", {}).get("deletionVector", {}).get("cardinality") == 1 for action in actions)
    changes.extend((id_, p, "delete", version) for id_, p in deleted)
    assert (
        _feed(spark, path, 0, final_version)
        .select("id", "p", "_change_type", "_commit_version")
        .orderBy("_commit_version", "id")
        .collect()
        == changes
    )
    assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == [
        row for row in initial if row[0] not in deleted_ids
    ]


@pytest.mark.parametrize("deletion_vectors", [False, True], ids=["cow", "dv"])
@pytest.mark.parametrize("operation", ["DELETE", "UPDATE", "MERGE"])
def test_cdf_noop_dml_metrics(spark, tmp_path, deletion_vectors, operation):
    path = tmp_path / "cdf_noop_metrics"
    initial = [(1, "a"), (9, "b")]
    spark.createDataFrame(initial, "id LONG, value STRING").coalesce(1).write.format("delta").option(
        "delta.enableChangeDataFeed", "true"
    ).option("delta.enableDeletionVectors", str(deletion_vectors).lower()).save(str(path))
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    statements = {
        "DELETE": f"DELETE FROM {target} WHERE id = 5",  # noqa: S608
        "UPDATE": f"UPDATE {target} SET value = 'new' WHERE id = 5",  # noqa: S608
        "MERGE": f"MERGE INTO {target} t USING (SELECT 5L AS id) s ON t.id = s.id WHEN MATCHED THEN DELETE",
    }
    result = spark.sql(statements[operation])
    assert result.collect() == ([(0, 0, 0, 0)] if operation == "MERGE" else [(0,)])
    metrics = _assert_cdc_metrics(path, 1, operation)
    row_key = {"DELETE": "numDeletedRows", "UPDATE": "numUpdatedRows", "MERGE": "numTargetRowsDeleted"}[operation]
    assert int(metrics[row_key]) == 0
    assert _feed(spark, path, 1, 1).collect() == []
    assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == initial


def test_cdf_noop_rewrite_and_replace_where(spark, tmp_path):
    path = tmp_path / "cdf_replace"
    spark.createDataFrame([(1, "a"), (9, "b"), (None, "null")], "id LONG, value STRING").coalesce(1).write.format(
        "delta"
    ).option("delta.enableChangeDataFeed", "true").save(str(path))
    assert spark.sql(f"DELETE FROM delta.`{path}` WHERE id = 5").collect() == [(0,)]  # noqa: S608
    _assert_cdc_metrics(path, 1, "DELETE")
    assert _feed(spark, path, 1, 1).collect() == []
    assert spark.read.format("delta").load(str(path)).count() == 3
    spark.createDataFrame([(9, "replacement")], "id LONG, value STRING").write.format("delta").mode("overwrite").option(
        "replaceWhere", "id = 9"
    ).save(str(path))
    assert _changes(spark, path, 2, 2) == [(9, "b", "delete"), (9, "replacement", "insert")]
    assert {(row.id, row.value) for row in spark.read.format("delta").load(str(path)).collect()} == {
        (1, "a"),
        (9, "replacement"),
        (None, "null"),
    }


# Spark 4.3 / Delta 4.5 allows schema options on a rearrangement if metadata is unchanged.
@pytest.mark.parametrize(
    "options",
    [
        pytest.param({"dataChange": "FaLsE", "mergeSchema": "true"}, id="full"),
        pytest.param({"data_change": "false", "replaceWhere": "p = 1"}, id="partition"),
        pytest.param({"dataChange": False, "replaceWhere": "abs(t.p) = 1", "targetAlias": "t"}, id="aliased"),
        pytest.param({"dataChange": "false", "partitionOverwriteMode": "dynamic"}, id="dynamic"),
    ],
)
def test_cdf_layout_rewrite(spark, tmp_path, options):
    path = tmp_path / "layout"
    rows = [(1, 1), (1, 1), (2, 1), (3, 2)]
    spark.createDataFrame(rows, "id LONG, p INT").write.format("delta").partitionBy("p").option(
        "delta.enableChangeDataFeed", "true"
    ).save(str(path))
    original = [a["add"] for a in _actions(path, 0) if "add" in a]
    assert original
    assert all(a["dataChange"] is True for a in original)

    def changes():
        return _feed(spark, path).select("id", "p", "_change_type", "_commit_version").orderBy("id").collect()

    initial = [(*row, "insert", 0) for row in rows]
    assert changes() == initial
    source = spark.read.format("delta").load(str(path))
    partial = "replaceWhere" in options or "partitionOverwriteMode" in options
    if partial:
        source = source.where("p = 1")
    source.coalesce(1).write.format("delta").mode("overwrite").options(**options).save(str(path))

    actions = _actions(path, 1)
    assert {key for action in actions for key in action} == {"commitInfo", "add", "remove"}
    assert all(action[key]["dataChange"] is False for action in actions for key in action)
    adds = [a["add"] for a in actions if "add" in a]
    removed = {a["remove"]["path"] for a in actions if "remove" in a}
    assert removed == {a["path"] for a in original if not partial or a["partitionValues"]["p"] == "1"}
    assert removed.isdisjoint(a["path"] for a in adds)
    rewritten = []
    for add in adds:
        file = path / unquote(add["path"])
        assert file.stat().st_size == add["size"]
        ids = pq.ParquetFile(file).read(columns=["id"]).column("id").to_pylist()
        rewritten.extend((i, int(add["partitionValues"]["p"])) for i in ids)
    assert sorted(rewritten) == [row for row in rows if not partial or row[1] == 1]
    assert not (path / "_change_data").exists()
    assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == rows
    assert _feed(spark, path, 1, 1).collect() == []
    assert changes() == initial

    spark.createDataFrame([(4, 2)], "id LONG, p INT").write.format("delta").mode("append").option(
        "dataChange", "true"
    ).save(str(path))
    assert changes() == [*initial, (4, 2, "insert", 2)]


def test_cdf_layout_rewrite_rejects_incompatible_options(spark, tmp_path):
    path = tmp_path / "invalid"
    source = spark.sql("SELECT 1 AS id, 2 AS p")
    with pytest.raises(Exception, match="DELTA_DATA_CHANGE_FALSE"):
        source.write.format("delta").option("dataChange", "false").save(str(path))
    with pytest.raises(Exception, match="DELTA_DATA_CHANGE_FALSE"):
        source.write.format("delta").options(dataChange=False, path=str(path)).saveAsTable("invalid_layout_create")
    assert not spark.catalog.tableExists("invalid_layout_create")
    assert not path.exists()

    source.write.format("delta").partitionBy("p").option("delta.enableChangeDataFeed", "true").save(str(path))
    before = {f: f.read_bytes() for f in path.rglob("*") if f.is_file()}
    changed = source.selectExpr("*", "id + 1 AS extra")
    for frame, options, error in [
        (source, {"dataChange": "1"}, "invalid option"),
        (source, {"replaceWhere": "p = 2 AND id = 1"}, "DELTA_REPLACE_WHERE_WITH_FILTER_DATA_CHANGE_UNSET"),
        (
            source,
            {"targetAlias": "t", "replaceWhere": "t.p = 2 AND t.id = 1"},
            "DELTA_REPLACE_WHERE_WITH_FILTER_DATA_CHANGE_UNSET",
        ),
        (source, {"replaceOn": "target.id = source.id"}, "DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS"),
        (changed, {"mergeSchema": "true"}, "DELTA_DATA_CHANGE_FALSE"),
        (changed, {"overwriteSchema": "true"}, "DELTA_DATA_CHANGE_FALSE"),
        (changed, {"mergeSchema": True, "overwriteSchema": True}, "DELTA_DATA_CHANGE_FALSE"),
        (source, {"overwriteSchema": "true"}, "DELTA_DATA_CHANGE_FALSE"),
    ]:
        with pytest.raises(Exception, match=error):
            frame.write.format("delta").mode("overwrite").options(**{"dataChange": "false", **options}).save(str(path))
        assert {f: f.read_bytes() for f in path.rglob("*") if f.is_file()} == before


@pytest.mark.parametrize("named", [False, True], ids=["path", "named"])
@pytest.mark.parametrize("partitioned", [True, False], ids=["partitioned", "dynamic-unpartitioned"])
def test_cdf_layout_rewrite_unchanged_schema_options(spark, tmp_path, named, partitioned):
    path = tmp_path / "layout_schema"
    table = "layout_schema_options"
    source = spark.createDataFrame([(1, 2)], "id INT, p INT")
    writer = source.write.format("delta").option("delta.enableChangeDataFeed", True)
    if partitioned:
        writer = writer.partitionBy("p")
    try:
        if named:
            writer.option("path", str(path)).saveAsTable(table)
        else:
            writer.save(str(path))
        rewrite = (
            source.write.format("delta")
            .mode("overwrite")
            .options(dataChange=False, overwriteSchema=True, mergeSchema=True)
        )
        rewrite = rewrite.partitionBy("p") if partitioned else rewrite.option("partitionOverwriteMode", "dynamic")
        if named:
            rewrite.saveAsTable(table)
        else:
            rewrite.save(str(path))
        actions = _actions(path, 1)
        assert {key for action in actions for key in action} == {"commitInfo", "add", "remove"}
        assert all(action[key]["dataChange"] is False for action in actions for key in action)
        assert _feed(spark, path, 1).collect() == []
        assert spark.read.format("delta").load(str(path)).collect() == [(1, 2)]
    finally:
        if named:
            spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("mapping", ["name", "id"])
def test_cdf_layout_overwrite_schema_column_mapping(spark, tmp_path, mapping):
    path = tmp_path / "layout_mapped"
    source = spark.createDataFrame([(1, (2,))], "id INT, s STRUCT<k: INT>")
    source.write.format("delta").option("delta.columnMapping.mode", mapping).save(str(path))
    before = {f: f.read_bytes() for f in path.rglob("*") if f.is_file()}
    # Delta Spark 4.5 drops mapping metadata from the proposed overwrite schema only.
    with pytest.raises(Exception, match="DELTA_DATA_CHANGE_FALSE"):
        source.write.format("delta").mode("overwrite").options(dataChange=False, overwriteSchema=True).save(str(path))
    assert {f: f.read_bytes() for f in path.rglob("*") if f.is_file()} == before

    source.write.format("delta").mode("overwrite").options(dataChange=False, mergeSchema=True).save(str(path))
    actions = _actions(path, 1)
    assert {key for action in actions for key in action} == {"commitInfo", "add", "remove"}
    assert all(action[key]["dataChange"] is False for action in actions for key in action)
    assert spark.read.format("delta").load(str(path)).collect() == [(1, (2,))]


@pytest.mark.parametrize("named", [False, True], ids=["path", "named"])
def test_cdf_layout_overwrite_schema_field_metadata(spark, tmp_path, named):
    path = tmp_path / "layout_metadata"
    table = "layout_metadata"
    source = spark.createDataFrame([(1, 2)], "id INT, p INT")

    def with_comment(comment):
        return source.select(source.id.alias("id", metadata={"comment": comment}), "p")

    def save(writer):
        if named:
            writer.option("path", str(path)).saveAsTable(table)
        else:
            writer.save(str(path))

    def rewrite(frame):
        save(frame.write.format("delta").mode("overwrite").options(dataChange=False, overwriteSchema=True))

    original = with_comment("original")
    try:
        save(original.write.format("delta").option("delta.enableChangeDataFeed", True))
        before = {f: f.read_bytes() for f in path.rglob("*") if f.is_file()}
        for changed in (with_comment("changed"), source):
            with pytest.raises(Exception, match="DELTA_DATA_CHANGE_FALSE"):
                rewrite(changed)
            assert {f: f.read_bytes() for f in path.rglob("*") if f.is_file()} == before

        rewrite(original)
        assert {key for action in _actions(path, 1) for key in action} == {"commitInfo", "add", "remove"}
        assert _feed(spark, path, 1).collect() == []
    finally:
        if named:
            spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_cdf_layout_save_as_table_delta_path(spark, tmp_path):
    path = tmp_path / "layout_path"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    source = spark.createDataFrame([(11, 1), (22, 2)], "id INT, p INT")
    source.write.format("delta").partitionBy("p").option("delta.enableChangeDataFeed", True).save(str(path))
    partial = source.where("p = 1")
    before = {f: f.read_bytes() for f in path.rglob("*") if f.is_file()}
    other = tmp_path / "other"
    with pytest.raises(Exception, match="DELTA_AMBIGUOUS_PATHS_IN_CREATE_TABLE"):
        partial.write.format("delta").mode("overwrite").options(dataChange=False, path=str(other)).saveAsTable(target)
    assert not other.exists()
    source.write.format("delta").mode("ignore").option("dataChange", False).saveAsTable(target)
    assert {f: f.read_bytes() for f in path.rglob("*") if f.is_file()} == before

    partial.write.format("delta").mode("overwrite").options(dataChange=False, replaceWhere="p = 1").saveAsTable(target)
    initial = [a["add"] for a in _actions(path, 0) if "add" in a]
    actions = _actions(path, 1)
    assert {a["remove"]["path"] for a in actions if "remove" in a} == {
        a["path"] for a in initial if a["partitionValues"]["p"] == "1"
    }
    assert all(action[key]["dataChange"] is False for action in actions for key in action)
    assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == [(11, 1), (22, 2)]
    partial.write.format("delta").mode("append").option("dataChange", False).saveAsTable(target)
    assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == [(11, 1), (11, 1), (22, 2)]
    assert _feed(spark, path, 1).collect() == []


@pytest.mark.parametrize("api", ["named", "path", "dynamic-path", "full-path", "v2-filter", "v2-dynamic"])
def test_cdf_layout_insert_into(spark, tmp_path, api):
    table = "layout_insert"
    path = tmp_path / table
    target = table if api == "named" else f"delta.`{escape_sql_identifier(str(path))}`"
    rows = [(11, 1), (22, 2), (33, None)]
    source = spark.createDataFrame(rows, "id INT, p INT")
    try:
        source.write.format("delta").partitionBy("p").options(
            **{"path": str(path), "delta.enableChangeDataFeed": True}
        ).saveAsTable(table)
        initial = [a["add"] for a in _actions(path, 0) if "add" in a]
        before = {f: f.read_bytes() for f in path.rglob("*") if f.is_file()}

        def insert(frame, **options):
            frame.write.mode("overwrite").options(dataChange=False, **options).insertInto(target)

        partial = source.where("p = 1")
        if api.startswith("v2-"):
            writer = partial.select("p", "id").writeTo(target).option("dataChange", False)
            if api == "v2-filter":
                writer.overwrite(col("p") == 1)
            else:
                writer.overwritePartitions()
        elif api == "full-path":
            insert(source)
        elif api == "dynamic-path":
            insert(partial, partitionOverwriteMode="dynamic")
        else:
            with pytest.raises(Exception, match="DELTA_REPLACE_WHERE_WITH_FILTER_DATA_CHANGE_UNSET"):
                insert(partial, replaceWhere="t.id = 11", targetAlias="t")
            assert {f: f.read_bytes() for f in path.rglob("*") if f.is_file()} == before
            insert(partial, replaceWhere="t.p = 1", targetAlias="t")

        actions = _actions(path, 1)
        assert {key for action in actions for key in action} == {"commitInfo", "add", "remove"}
        assert all(action[key]["dataChange"] is False for action in actions for key in action)
        assert {a["remove"]["path"] for a in actions if "remove" in a} == {
            a["path"] for a in initial if api == "full-path" or a["partitionValues"]["p"] == "1"
        }
        assert spark.table(table).orderBy("id").collect() == rows
        assert _feed(spark, path, 1).collect() == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("named", [False, True], ids=["path", "named"])
def test_cdf_layout_insert_into_session_dynamic(spark, tmp_path, named):
    table = "layout_session_dynamic"
    path = tmp_path / table
    target = table if named else f"delta.`{escape_sql_identifier(str(path))}`"
    source = spark.createDataFrame([(1, 1), (2, 2)], "id INT, p INT")
    key = "spark.sql.sources.partitionOverwriteMode"
    previous = spark.conf.get(key)
    try:
        source.write.format("delta").partitionBy("p").options(
            **{"path": str(path), "delta.enableChangeDataFeed": True}
        ).saveAsTable(table)
        initial = [a["add"] for a in _actions(path, 0) if "add" in a]
        before = {f: f.read_bytes() for f in path.rglob("*") if f.is_file()}
        spark.conf.set(key, "dynamic")
        partial = source.where("p = 1")
        with pytest.raises(Exception, match="DELTA_REPLACE_WHERE_WITH_DYNAMIC_PARTITION_OVERWRITE"):
            partial.write.mode("overwrite").options(dataChange=False, replaceWhere="p = 1").insertInto(target)
        assert {f: f.read_bytes() for f in path.rglob("*") if f.is_file()} == before
        # Spark chooses dynamic insertInto from the session before Delta sees the writer options.
        partial.write.mode("overwrite").options(dataChange=False, partitionOverwriteMode="static").insertInto(target)
        actions = _actions(path, 1)
        assert {a["remove"]["path"] for a in actions if "remove" in a} == {
            a["path"] for a in initial if a["partitionValues"]["p"] == "1"
        }
        assert spark.table(table).orderBy("id").collect() == [(1, 1), (2, 2)]
        assert _feed(spark, path, 1).collect() == []
    finally:
        spark.conf.set(key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("named", [False, True], ids=["path", "named"])
def test_cdf_layout_explicit_partition_case(spark, tmp_path, named):
    table = "layout_partition_case"
    path = tmp_path / table
    source = spark.createDataFrame([(1, 1), (2, 2)], "id INT, p INT")

    def save(writer):
        if named:
            writer.option("path", str(path)).saveAsTable(table)
        else:
            writer.save(str(path))

    try:
        save(source.write.format("delta").partitionBy("p").option("delta.enableChangeDataFeed", True))
        before = {f: f.read_bytes() for f in path.rglob("*") if f.is_file()}

        def rewrite(frame):
            return frame.write.format("delta").mode("overwrite").option("dataChange", False)

        # Delta compares the resolved input field name to the stored partition name.
        with pytest.raises(Exception, match="DELTA_METADATA_MISMATCH"):
            save(rewrite(source.selectExpr("id", "p AS P")).partitionBy("p"))
        assert {f: f.read_bytes() for f in path.rglob("*") if f.is_file()} == before
        save(rewrite(source).partitionBy("P"))
        assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == [(1, 1), (2, 2)]
        assert _feed(spark, path, 1).collect() == []
    finally:
        if named:
            spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("predicate", ["p = 1", None])
def test_cdf_layout_path_preserves_column_case(spark, tmp_path, predicate):
    path = tmp_path / "layout_case"
    source = spark.createDataFrame([(1, 1), (2, 2)], "id INT, p INT")
    source.write.format("delta").partitionBy("p").option("delta.enableChangeDataFeed", True).save(str(path))
    incoming = source.selectExpr("id AS ID", "p AS P")
    if predicate:
        incoming = incoming.where(predicate)
    writer = incoming.write.format("delta").mode("overwrite").option("dataChange", False)
    if predicate:
        writer = writer.option("replaceWhere", predicate)
    writer.save(str(path))
    actions = _actions(path, 1)
    assert {key for action in actions for key in action} == {"commitInfo", "add", "remove"}
    assert all(action[key]["dataChange"] is False for action in actions for key in action)
    assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == [(1, 1), (2, 2)]
    assert _feed(spark, path, 1).collect() == []


@pytest.mark.parametrize("api", ["path", "named", "v2-path", "insert"])
def test_cdf_layout_nested_field_names(spark, tmp_path, api):
    table = "layout_nested"
    path = tmp_path / table
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    rows = [(11, 1, "a"), (22, 2, "b"), (33, 2, None)]
    source = spark.createDataFrame(rows, "id INT, p INT, v STRING").selectExpr(
        "id", "p", "named_struct('label', v, 'num', id) AS item"
    )
    try:
        source.write.format("delta").partitionBy("p").options(
            **{"path": str(path), "delta.enableChangeDataFeed": True}
        ).saveAsTable(table)
        current = spark.read.format("delta").load(str(path))
        # insertInto assigns nested fields by position. Other writers match names even when reordered.
        struct = (
            "named_struct('x', item.label, 'y', item.num)"
            if api == "insert"
            else "named_struct('num', item.num, 'LABEL', item.label)"
        )
        incoming = current.selectExpr("id", "p", f"{struct} AS item")
        if api == "v2-path":
            incoming.where("p = 1").writeTo(target).option("dataChange", False).overwrite(col("p") == 1)
        else:
            writer = incoming.write.format("delta").mode("overwrite").option("dataChange", False)
            if api == "path":
                writer.save(str(path))
            elif api == "named":
                writer.saveAsTable(table)
            else:
                writer.insertInto(table)
        expected = [(i, p, (v, i)) for i, p, v in rows]
        assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == expected
        actions = _actions(path, 1)
        assert {key for action in actions for key in action} == {"commitInfo", "add", "remove"}
        assert all(action[key]["dataChange"] is False for action in actions for key in action)
        assert _feed(spark, path, 1).collect() == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_cdf_layout_rejects_invalid_nested_fields(spark, tmp_path):
    path = tmp_path / "layout_nested"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    source = spark.sql("SELECT 1 AS id, named_struct('label', 'a', 'num', 1) AS item")
    source.write.format("delta").option("delta.enableChangeDataFeed", True).save(str(path))
    before = {f: f.read_bytes() for f in path.rglob("*") if f.is_file()}
    for extra, error in [("more", "DELTA_DATA_CHANGE_FALSE"), ("LABEL", "DELTA_DUPLICATE_COLUMNS_FOUND")]:
        incoming = source.selectExpr(
            "id", f"named_struct('label', item.label, 'num', item.num, '{extra}', 'b') AS item"
        )
        with pytest.raises(Exception, match=error):
            incoming.write.format("delta").mode("overwrite").options(dataChange=False, mergeSchema=True).save(str(path))
    short = source.selectExpr("id", "named_struct('label', item.label) AS item")
    with pytest.raises(Exception, match="DELTA_INSERT_COLUMN_ARITY_MISMATCH"):
        short.write.mode("overwrite").option("dataChange", False).insertInto(target)
    assert {f: f.read_bytes() for f in path.rglob("*") if f.is_file()} == before


@pytest.mark.parametrize("partitioned", [True, False], ids=["partitioned", "unpartitioned"])
def test_cdf_layout_v2_conflicting_overwrites(spark, tmp_path, partitioned):
    table = "layout_conflict"
    path = tmp_path / table
    source = spark.createDataFrame([(1, 1), (2, 2)], "id INT, p INT")
    try:
        writer = source.write.format("delta").option("path", str(path))
        if partitioned:
            writer = writer.partitionBy("p")
        writer.saveAsTable(table)
        before = {f: f.read_bytes() for f in path.rglob("*") if f.is_file()}
        with pytest.raises(Exception, match="DELTA_REPLACE_WHERE_IN_OVERWRITE"):
            source.writeTo(table).options(dataChange=False, replaceWhere="p = 1").overwrite(source.p == 2)
        # Delta Spark ignores dynamic mode on unpartitioned tables and checks the predicate.
        error = (
            "DELTA_REPLACE_WHERE_WITH_DYNAMIC_PARTITION_OVERWRITE"
            if partitioned
            else "DELTA_REPLACE_WHERE_WITH_FILTER_DATA_CHANGE_UNSET"
        )
        with pytest.raises(Exception, match=error):
            source.writeTo(table).options(dataChange=False, replaceWhere="p = 1").overwritePartitions()
        assert {f: f.read_bytes() for f in path.rglob("*") if f.is_file()} == before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_cdf_layout_rewrite_append_only(spark, tmp_path):
    path = tmp_path / "append_only"
    source = spark.sql("SELECT 1 AS id, 2 AS p")
    source.write.format("delta").partitionBy("p").options(
        **{"delta.appendOnly": "true", "delta.enableChangeDataFeed": "true"}
    ).save(str(path))
    with pytest.raises(Exception, match="append-only"):
        source.write.format("delta").mode("overwrite").option("dataChange", False).save(str(path))
    before = {f: f.read_bytes() for f in path.rglob("*") if f.is_file()}
    for options, error in [
        ({"replaceWhere": "p = 2 OR abs(id) = 1"}, "DELTA_REPLACE_WHERE_WITH_FILTER_DATA_CHANGE_UNSET"),
        ({"replaceWhere": "t.p = 2"}, "DELTA_REPLACE_WHERE_WITH_FILTER_DATA_CHANGE_UNSET"),
        ({"replaceWhere": ""}, "DELTA_FAILED_RECOGNIZE_PREDICATE"),
        ({"replaceWhere": "p = 2", "partitionOverwriteMode": "dynamic"}, "DELTA_REPLACE_WHERE_WITH_DYNAMIC"),
        ({"replaceWhere": "(", "partitionOverwriteMode": "dynamic"}, "DELTA_REPLACE_WHERE_WITH_DYNAMIC"),
    ]:
        with pytest.raises(Exception, match=error):
            source.write.format("delta").mode("append").options(dataChange=False, **options).save(str(path))
        assert {f: f.read_bytes() for f in path.rglob("*") if f.is_file()} == before

    # Delta Spark validates partition references even though append ignores the overwrite predicate.
    source.write.format("delta").mode("append").options(
        dataChange=False, replaceWhere="abs(t.p) + 1 = 3", targetAlias="t", overwriteSchema=True
    ).save(str(path))
    adds = [a["add"] for a in _actions(path, 1) if "add" in a]
    assert adds
    assert all(a["dataChange"] is False for a in adds)
    assert _feed(spark, path, 1, 1).collect() == []
    assert spark.read.format("delta").load(str(path)).collect() == [(1, 2), (1, 2)]


@pytest.mark.parametrize("named", [False, True], ids=["path", "named"])
def test_cdf_layout_append_predicate_references(spark, tmp_path, named):
    table = "layout_append"
    path = tmp_path / table
    target = table if named else f"delta.`{escape_sql_identifier(str(path))}`"
    source = spark.sql("SELECT 1 AS id, 2 AS p")
    key = "spark.sql.caseSensitive"
    previous = spark.conf.get(key)

    def append(predicate):
        source.writeTo(target).options(dataChange=False, replaceWhere=predicate, targetAlias="t").append()

    try:
        source.write.format("delta").partitionBy("p").options(
            **{"path": str(path), "delta.enableChangeDataFeed": True}
        ).saveAsTable(table)
        before = {f: f.read_bytes() for f in path.rglob("*") if f.is_file()}
        spark.conf.set(key, True)
        for predicate in [
            "T.p = 2",
            "t.P = 2",
            "t.t.p = 2",
            "p IN (SELECT 2)",
            "EXISTS (SELECT 1)",
            "p = (SELECT 2)",
            "exists(array(id), x -> x = 1)",
            "exists(array(p), x -> x = 1) AND x = 1",
            "exists(array(p), x -> x = (SELECT 1))",
        ]:
            with pytest.raises(Exception, match="DELTA_REPLACE_WHERE_WITH_FILTER_DATA_CHANGE_UNSET"):
                append(predicate)
            assert {f: f.read_bytes() for f in path.rglob("*") if f.is_file()} == before

        # Delta Spark 4.5.0 checks the references but never evaluates the predicate on append.
        spark.conf.set(key, False)
        append("abs(T.P) = 99")
        append("exists(array(p), x -> x = 1)")
        append("exists(array(p), x -> exists(array(x), y -> y = x AND x = t.id))")
        assert spark.table(table).collect() == [(1, 2)] * 4
        assert _feed(spark, path, 1).collect() == []
    finally:
        spark.conf.set(key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_cdf_layout_append_named_table_retry(spark, tmp_path):
    path = tmp_path / "layout_retry"
    source = spark.sql("SELECT 1 AS id, 2 AS p")
    try:
        source.write.format("delta").partitionBy("p").options(
            **{"path": str(path), "delta.enableChangeDataFeed": "true"}
        ).saveAsTable("layout_retry")
        for _ in range(2):
            source.write.format("delta").mode("append").options(
                dataChange=False, overwriteSchema=True, replaceWhere="abs(p) = 2", txnAppId="layout", txnVersion=1
            ).saveAsTable("layout_retry")
        assert len(list((path / "_delta_log").glob("*.json"))) == 2
        actions = _actions(path, 1)
        assert {key for action in actions for key in action} == {"commitInfo", "txn", "add"}
        assert all(action["add"]["dataChange"] is False for action in actions if "add" in action)
        assert spark.table("layout_retry").collect() == [(1, 2), (1, 2)]
        assert _feed(spark, path, 1).collect() == []
    finally:
        spark.sql("DROP TABLE IF EXISTS layout_retry")


@pytest.mark.integration
def test_cdf_layout_rewrite_delta_spark(spark, delta_jvm_spark, tmp_path):
    path = tmp_path / "layout_interop"
    with classic_spark_mode():
        delta_jvm_spark.range(4).write.format("delta").option("delta.enableChangeDataFeed", "true").save(str(path))
    for writer, reader in [(spark, delta_jvm_spark), (delta_jvm_spark, spark)]:
        with classic_spark_mode() if writer is delta_jvm_spark else nullcontext():
            source = writer.read.format("delta").load(str(path))
            source.coalesce(1).write.format("delta").mode("overwrite").options(
                dataChange=False, overwriteSchema=True
            ).save(str(path))
        with classic_spark_mode() if reader is delta_jvm_spark else nullcontext():
            assert reader.read.format("delta").load(str(path)).orderBy("id").collect() == [(i,) for i in range(4)]
            assert _feed(reader, path, 1).collect() == []
            assert _feed(reader, path).select("id", "_change_type", "_commit_version").orderBy("id").collect() == [
                (i, "insert", 0) for i in range(4)
            ]


def test_cdf_enable_disable_and_range_validation(spark, tmp_path):
    path = tmp_path / "cdf_enable"
    spark.range(1).write.format("delta").save(str(path))
    spark.sql(f"CREATE TABLE cdf_enable USING DELTA LOCATION '{escape_sql_string_literal(str(path))}'")
    spark.sql("ALTER TABLE cdf_enable SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    spark.range(1, 2).write.format("delta").mode("append").save(str(path))
    spark.sql("ALTER TABLE cdf_enable SET TBLPROPERTIES ('delta.enableChangeDataFeed'='false')")
    spark.sql("DROP TABLE cdf_enable")
    assert [row.id for row in _feed(spark, path, 1, 2).collect()] == [1]
    for start, end, message in [
        (0, 2, "not enabled"),
        (1, 3, "not enabled"),
        (-1, 2, "Invalid"),
        (3, 2, "Invalid"),
        (10, None, "Invalid"),
    ]:
        with pytest.raises(Exception, match=message):
            _feed(spark, path, start, end).collect()
    for options, message in [
        ({}, "requires startingVersion"),
        ({"startingVersion": "1", "startingTimestamp": "2025-01-01 00:00:00"}, "only one"),
        ({"startingVersion": "1", "endingVersion": "2", "endingTimestamp": "2025-01-01 00:00:00"}, "only one"),
        ({"startingVersion": "1", "versionAsOf": "2"}, "time travel"),
    ]:
        with pytest.raises(Exception, match=message):
            _feed(spark, path, None, **options).collect()


def test_cdf_timestamp_bounds_and_missing_commit(spark, tmp_path):
    path = tmp_path / "cdf_time"
    spark.range(1).write.format("delta").option("delta.enableChangeDataFeed", "true").save(str(path))
    spark.range(1, 2).write.format("delta").mode("append").save(str(path))
    spark.range(2, 3).write.format("delta").mode("append").save(str(path))
    for version in range(3):
        timestamp = 1_700_000_000 + version * 10
        os.utime(path / "_delta_log" / f"{version:020}.json", (timestamp, timestamp))

    def timestamp(seconds):
        return datetime.fromtimestamp(seconds, UTC).isoformat()

    rows = _feed(
        spark, path, None, startingTimestamp=timestamp(1_700_000_005), endingTimestamp=timestamp(1_700_000_015)
    ).collect()
    assert [(row.id, row["_commit_version"]) for row in rows] == [(1, 1)]
    (path / "_delta_log" / "00000000000000000001.json").unlink()
    with pytest.raises(Exception, match=r"(?i)(commit|version|missing)"):
        _feed(spark, path, 0, 2).collect()


@pytest.mark.parametrize("bounds", ["versions", "starting_version", "starting_timestamp", "ending_timestamp", "mixed"])
@pytest.mark.parametrize("offsets", [(0, 0, 0), (0, -1, -2)], ids=["tied", "reversed"])
def test_cdf_monotonizes_commit_timestamps(spark, tmp_path, bounds, offsets):
    path = tmp_path / "equal_timestamps"
    spark.range(1).write.format("delta").option("delta.enableChangeDataFeed", "true").save(str(path))
    for start in [1, 2]:
        spark.range(start, start + 1).write.format("delta").mode("append").save(str(path))
    timestamp_ms = 1_700_000_000_000
    for version, offset in enumerate(offsets):
        timestamp_ns = (timestamp_ms + offset) * 1_000_000
        os.utime(path / "_delta_log" / f"{version:020}.json", ns=(timestamp_ns, timestamp_ns))

    # Non-ICT commit timestamps must increase by at least one millisecond.
    boundary = datetime.fromtimestamp((timestamp_ms + 1) / 1000, UTC).isoformat()
    reader = spark.read.format("delta").option("readChangeFeed", "true")
    if bounds in ("starting_timestamp", "mixed"):
        reader = reader.option("startingTimestamp", boundary)
        versions = [1, 2]
        if bounds == "mixed":
            reader = reader.option("endingVersion", 1)
            versions = [1]
    elif bounds == "starting_version":
        reader = reader.option("startingVersion", 1)
        versions = [1, 2]
    else:
        reader = reader.option("startingVersion", 0)
        versions = [0, 1, 2]
        if bounds == "ending_timestamp":
            reader = reader.option("endingTimestamp", boundary)
            versions = [0, 1]
    rows = (
        reader.load(str(path))
        .selectExpr("id", "_commit_version", "unix_micros(_commit_timestamp)")
        .orderBy("id")
        .collect()
    )
    assert [tuple(row) for row in rows] == [(v, v, (timestamp_ms + v) * 1000) for v in versions]


@pytest.mark.parametrize("column_mapping", ["none", "name", "id"])
def test_cdf_timestamp_interval_without_commits_is_empty(spark, tmp_path, column_mapping):
    path = tmp_path / "timestamp_gap"
    spark.range(1).write.format("delta").option("delta.enableChangeDataFeed", "true").option(
        "delta.columnMapping.mode", column_mapping
    ).save(str(path))
    spark.range(1, 2).write.format("delta").mode("append").save(str(path))
    timestamp_ms = 1_700_000_000_000
    for version in range(2):
        timestamp_ns = (timestamp_ms + version * 10_000) * 1_000_000
        os.utime(path / "_delta_log" / f"{version:020}.json", ns=(timestamp_ns, timestamp_ns))
    start = datetime.fromtimestamp((timestamp_ms + 1) / 1000, UTC).isoformat()
    end = datetime.fromtimestamp((timestamp_ms + 2) / 1000, UTC).isoformat()
    feed = _feed(spark, path, None, startingTimestamp=start, endingTimestamp=end)
    assert feed.collect() == []
    assert feed.columns == ["id", "_change_type", "_commit_version", "_commit_timestamp"]
    with pytest.raises(Exception, match="Invalid change data feed timestamp range"):
        _feed(spark, path, None, startingTimestamp=end, endingTimestamp=start).collect()


@pytest.mark.parametrize("column", ["_change_type", "_commit_version", "_commit_timestamp"])
def test_cdf_reserved_columns(spark, tmp_path, column):
    with pytest.raises(Exception, match="reserves column"):
        spark.range(1).selectExpr(f"id AS {column}").write.format("delta").option(
            "delta.enableChangeDataFeed", "true"
        ).save(str(tmp_path / column))


# Delta 4.5.0 CDCReaderSuite checks every metadata transition, including empty commits.
@pytest.mark.parametrize("change", ["partition", "rename"])
def test_cdf_rejects_intermediate_metadata_when_endpoints_agree(spark, tmp_path, change):
    table = "cdf_intermediate_metadata"
    location = escape_sql_string_literal(str(tmp_path / table))
    properties = f"LOCATION '{location}' TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    try:
        if change == "partition":
            for column in ["a", "b", "a"]:
                spark.sql(
                    f"CREATE OR REPLACE TABLE {table} (a INT, b INT) USING delta PARTITIONED BY ({column}) {properties}"
                )
            message = "incompatible partition schema at version 1"
        else:
            spark.sql(
                f"CREATE TABLE {table} (a INT, b INT) USING delta LOCATION '{location}' "
                "TBLPROPERTIES ('delta.enableChangeDataFeed'='true', 'delta.columnMapping.mode'='name')"
            )
            spark.sql(f"ALTER TABLE {table} RENAME COLUMN b TO c")
            spark.sql(f"ALTER TABLE {table} RENAME COLUMN c TO b")
            message = "incompatible schema at version 1"
        with pytest.raises(Exception, match=message):
            spark.sql(f"SELECT * FROM table_changes('{table}', 0, 2)").collect()  # noqa: S608
        assert spark.sql(f"SELECT * FROM table_changes('{table}', 2, 2)").collect() == []  # noqa: S608
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("prior_data", [False, True])
def test_cdf_initial_partition_setup(spark, tmp_path, prior_data):
    table = "cdf_initial_partition"
    location = escape_sql_string_literal(str(tmp_path / table))
    properties = f"LOCATION '{location}' TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    try:
        spark.sql(f"CREATE TABLE {table} (a INT, b INT) USING delta {properties}")
        if prior_data:
            spark.sql("INSERT INTO cdf_initial_partition VALUES (1, 10)")
            spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('note'='populated')")
        spark.sql(f"REPLACE TABLE {table} (a INT, b INT) USING delta PARTITIONED BY (b) {properties}")
        spark.sql("INSERT INTO cdf_initial_partition VALUES (2, 20)")
        query = f"SELECT a, b, _change_type FROM table_changes('{table}', 0)"  # noqa: S608
        if prior_data:
            with pytest.raises(Exception, match="incompatible partition schema"):
                spark.sql(query).collect()
            # Version 2 has no file actions but its snapshot still contains the first row.
            with pytest.raises(Exception, match="incompatible partition schema at version 2"):
                spark.sql("SELECT * FROM table_changes('cdf_initial_partition', 2)").collect()
        else:
            assert spark.sql(query).collect() == [(2, 20, "insert")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_cdf_rejects_inferred_deletes_across_partition_change_at_start(spark, tmp_path):
    table = "cdf_repartitioned"
    path = tmp_path / table
    properties = (
        f"LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    try:
        spark.sql(f"CREATE TABLE {table} (id INT, a INT, b INT) USING delta PARTITIONED BY (a) {properties}")
        spark.sql("INSERT INTO cdf_repartitioned VALUES (1,22,33)")
        spark.sql(f"REPLACE TABLE {table} (id INT, a INT, b INT) USING delta PARTITIONED BY (b) {properties}")
        spark.sql("INSERT INTO cdf_repartitioned VALUES (2,44,55)")
        # Reading the removed file with the replacement partition layout would return NULL for b.
        with pytest.raises(Exception, match="incompatible partition schema"):
            _feed(spark, path, 2, 3).collect()
        assert _feed(spark, path, 3, 3).select("id", "a", "b", "_change_type").collect() == [(2, 44, 55, "insert")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_cdf_additive_schema(spark, tmp_path):
    path = tmp_path / "cdf_schema"
    spark.createDataFrame([(0,)], "id LONG").write.format("delta").option("delta.enableChangeDataFeed", "true").save(
        str(path)
    )
    spark.createDataFrame([(1, "new")], "id LONG, value STRING").write.format("delta").mode("append").option(
        "mergeSchema", "true"
    ).save(str(path))
    assert sorted((row.id, row.value) for row in _feed(spark, path).collect()) == [(0, None), (1, "new")]


@pytest.mark.parametrize("column_mapping", ["none", "name", "id"])
@pytest.mark.parametrize("container", ["struct", "array", "map"])
def test_cdf_nested_additive_schema(spark, tmp_path, column_mapping, container):
    path = tmp_path / "nested_cdf"
    old_type, new_type = "STRUCT<a: LONG>", "STRUCT<a: LONG, b: STRING>"
    old_value, new_value = (10,), (20, "new")
    projected = "s"
    if container == "array":
        old_type, new_type = f"ARRAY<{old_type}>", f"ARRAY<{new_type}>"
        old_value, new_value = [old_value], [new_value]
        projected = "s[0]"
    elif container == "map":
        old_type, new_type = f"MAP<STRING, {old_type}>", f"MAP<STRING, {new_type}>"
        old_value, new_value = {"k": old_value}, {"k": new_value}
        projected = "s['k']"
    spark.createDataFrame([(1, old_value)], f"id LONG, s {old_type}").coalesce(1).write.format("delta").option(
        "delta.enableChangeDataFeed", "true"
    ).option("delta.columnMapping.mode", column_mapping).save(str(path))
    spark.createDataFrame([(2, new_value)], f"id LONG, s {new_type}").coalesce(1).write.format("delta").mode(
        "append"
    ).option("mergeSchema", "true").save(str(path))

    feed = _feed(spark, path)
    rows = feed.selectExpr("id", f"{projected}.a", f"{projected}.b", "_change_type").orderBy("id").collect()
    assert [tuple(row) for row in rows] == [
        (1, 10, None, "insert"),
        (2, 20, "new", "insert"),
    ]


@pytest.mark.parametrize("column_mapping", ["none", "name", "id"])
@pytest.mark.parametrize("change", ["rename", "type"])
def test_cdf_rejects_nested_incompatible_schema(spark, tmp_path, column_mapping, change):
    path = tmp_path / "incompatible_nested_cdf"
    spark.createDataFrame([(1, (10,))], "id LONG, s STRUCT<a: LONG>").write.format("delta").option(
        "delta.enableChangeDataFeed", "true"
    ).option("delta.columnMapping.mode", column_mapping).save(str(path))
    metadata = next(action["metaData"] for action in _actions(path, 0) if "metaData" in action)
    schema = json.loads(metadata["schemaString"])
    nested = schema["fields"][1]["type"]["fields"][0]
    if change == "rename":
        nested["name"] = "renamed"
    else:
        nested["type"] = "string"
    metadata["schemaString"] = json.dumps(schema)
    (path / "_delta_log" / "00000000000000000001.json").write_text(json.dumps({"metaData": metadata}) + "\n")
    with pytest.raises(Exception, match="incompatible schema"):
        _feed(spark, path).collect()


def test_cdf_inferred_deletion_vectors(spark, tmp_path):
    path = tmp_path / "cdf_inferred_dv"
    spark.range(8, numPartitions=1).write.format("delta").option("delta.enableChangeDataFeed", "true").option(
        "delta.enableDeletionVectors", "true"
    ).save(str(path))
    for version, predicate in [(1, "id IN (1, 4)"), (2, "id IN (2, 6)")]:
        spark.sql(f"DELETE FROM delta.`{path}` WHERE {predicate}")  # noqa: S608
        # The protocol permits inferring a DV replacement from the add/remove pair.
        actions = [action for action in _actions(path, version) if "cdc" not in action]
        assert any("deletionVector" in action.get("add", {}) for action in actions)
        (path / "_delta_log" / f"{version:020}.json").write_text(
            "".join(json.dumps(action) + "\n" for action in actions)
        )
    rows = _feed(spark, path, 1, 2).select("id", "_change_type", "_commit_version").collect()
    assert sorted(tuple(row) for row in rows) == [
        (1, "delete", 1),
        (2, "delete", 2),
        (4, "delete", 1),
        (6, "delete", 2),
    ]


@pytest.mark.parametrize("prior_data", [False, True])
def test_cdf_column_mapping_upgrade(spark, tmp_path, prior_data):
    path = tmp_path / "mapping_upgrade"
    table = "cdf_mapping_upgrade"
    location = escape_sql_string_literal(str(path))
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, x STRUCT<a:INT>) USING delta LOCATION '{location}' "
            "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
        )
        if prior_data:
            spark.sql(f"INSERT INTO {table} VALUES (1, named_struct('a', 1))")  # noqa: S608
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.columnMapping.mode'='name')")
        spark.sql(f"INSERT INTO {table} VALUES (2, named_struct('a', 2))")  # noqa: S608
        rows = _feed(spark, path).select("id", "x.a").orderBy("id").collect()
        assert rows == ([(1, 1), (2, 2)] if prior_data else [(2, 2)])
        spark.sql(f"ALTER TABLE {table} RENAME COLUMN x.a TO b")
        with pytest.raises(Exception, match="incompatible schema"):
            _feed(spark, path).collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("mode", ["name", "id"])
@pytest.mark.parametrize("populated", [False, True])
def test_cdf_replacement_with_reassigned_column_ids(spark, tmp_path, mode, populated):
    # Delta 4.5 CDCReaderSuite permits ID changes across an empty replacement with stable physical names.
    path = tmp_path / "reassigned_ids"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(
        f"CREATE TABLE {table} (acct INT, balance INT) USING delta "
        f"TBLPROPERTIES ('delta.columnMapping.mode'='{mode}', 'delta.enableChangeDataFeed'='true')"
    )
    metadata = next(action["metaData"] for action in _actions(path, 0) if "metaData" in action)
    schema = json.loads(metadata["schemaString"])
    for field, column_id in zip(schema["fields"], [2, 1], strict=True):
        field["metadata"]["delta.columnMapping.id"] = column_id
    metadata["schemaString"] = json.dumps(schema)
    metadata["id"] = "cf1a3c50-1054-4bff-b197-91db8c9c1f88"
    replacement = [{"metaData": metadata}]
    version = 1
    if populated:
        spark.sql(f"INSERT INTO {table} VALUES (3, 400)")  # noqa: S608
        for action in _actions(path, 1):
            if "add" in action:
                add = action["add"]
                replacement.append(
                    {"remove": {"path": add["path"], "dataChange": True, "size": add["size"], "partitionValues": {}}}
                )
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('note'='before replacement')")
        version = 3
    (path / "_delta_log" / f"{version:020}.json").write_text("".join(json.dumps(a) + "\n" for a in replacement))
    spark.sql(f"INSERT INTO {table} VALUES (1, 200)")  # noqa: S608
    for start in sorted({0, version - 1, version}):
        if populated and mode == "id":
            # Reading old rows by the reassigned IDs would swap acct and balance.
            with pytest.raises(Exception, match="incompatible schema"):
                _feed(spark, path, start, version + 1).collect()
            continue
        rows = (
            _feed(spark, path, start, version + 1)
            .select("acct", "balance", "_change_type", "_commit_version")
            .collect()
        )
        expected = [(1, 200, "insert", version + 1)]
        if populated:
            expected.append((3, 400, "delete", version))
            if start == 0:
                expected.append((3, 400, "insert", 1))
        assert sorted(rows) == sorted(expected)


def test_cdf_column_mapping_historical_schema(spark, tmp_path):
    path = tmp_path / "cdf_rename"
    spark.createDataFrame([(1, "old")], "id LONG, value STRING").write.format("delta").option(
        "delta.enableChangeDataFeed", "true"
    ).option("delta.columnMapping.mode", "name").save(str(path))
    # A legal mapping rename preserves physical names and field IDs.
    metadata = next(action["metaData"] for action in _actions(path, 0) if "metaData" in action)
    schema = json.loads(metadata["schemaString"])
    schema["fields"][1]["name"] = "renamed"
    metadata["schemaString"] = json.dumps(schema)
    (path / "_delta_log" / "00000000000000000001.json").write_text(json.dumps({"metaData": metadata}) + "\n")
    spark.sql(f"UPDATE delta.`{path}` SET renamed = 'new' WHERE id = 1")  # noqa: S608
    assert [(row.id, row.value) for row in _feed(spark, path, 0, 0).collect()] == [(1, "old")]
    assert sorted((row.renamed, row["_change_type"]) for row in _feed(spark, path, 2, 2).collect()) == [
        ("new", "update_postimage"),
        ("old", "update_preimage"),
    ]
    with pytest.raises(Exception, match="incompatible schema"):
        _feed(spark, path, 0, 2).collect()


def test_cdf_merge_duplicate_deletes_and_by_source(spark, tmp_path):
    path = tmp_path / "cdf_merge_clauses"
    spark.createDataFrame([(1, "a"), (1, "a"), (2, "b"), (3, "c")], "id LONG, value STRING").coalesce(1).write.format(
        "delta"
    ).option("delta.enableChangeDataFeed", "true").save(str(path))
    spark.sql(
        f"MERGE INTO delta.`{path}` t USING (SELECT 1L id UNION ALL SELECT 1L) s ON t.id = s.id WHEN MATCHED THEN DELETE"
    )
    assert _changes(spark, path, 1, 1) == [(1, "a", "delete"), (1, "a", "delete")]
    spark.sql(
        f"MERGE INTO delta.`{path}` t USING (SELECT 2L id) s ON t.id = s.id WHEN NOT MATCHED BY SOURCE THEN UPDATE SET value = 'orphan'"
    )
    assert _changes(spark, path, 2, 2) == [(3, "c", "update_preimage"), (3, "orphan", "update_postimage")]
    spark.sql(
        f"MERGE INTO delta.`{path}` t USING (SELECT 4L id, 'new' value) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *"
    )
    assert _changes(spark, path, 3, 3) == [(4, "new", "insert")]


@pytest.mark.parametrize("deletion_vectors", [False, True], ids=["cow", "dv"])
@pytest.mark.parametrize("column_mapping", ["none", "name"])
@pytest.mark.parametrize("column", ["ID", "a.b"])
def test_cdf_update_merge_preserve_column_names(spark, tmp_path, deletion_vectors, column_mapping, column):
    path = tmp_path / "cdf_column_names"
    quoted = f"`{escape_sql_identifier(column)}`"
    spark.createDataFrame(
        [(1, "a", "x", "p1"), (2, "b", "y", "p2")], f"{quoted} LONG, value STRING, Other STRING, P STRING"
    ).coalesce(1).write.format("delta").partitionBy("P").option("delta.enableChangeDataFeed", "true").option(
        "delta.enableDeletionVectors", str(deletion_vectors).lower()
    ).option("delta.columnMapping.mode", column_mapping).save(str(path))
    target = f"delta.`{escape_sql_identifier(str(path))}`"

    def changes(version):
        rows = _feed(spark, path, version, version).select(quoted, "value", "Other", "P", "_change_type").collect()
        return sorted(tuple(row) for row in rows)

    assert spark.sql(f"UPDATE {target} SET value = 'updated' WHERE {quoted} = 1").collect() == [(1,)]  # noqa: S608
    assert changes(1) == [
        (1, "a", "x", "p1", "update_preimage"),
        (1, "updated", "x", "p1", "update_postimage"),
    ]
    spark.sql(
        f"""MERGE INTO {target} t
        USING (SELECT * FROM VALUES (2L, 'merged'), (3L, 'new') AS v({quoted}, value)) s
        ON t.{quoted} = s.{quoted}
        WHEN MATCHED THEN UPDATE SET value = s.value
        WHEN NOT MATCHED THEN INSERT ({quoted}, value, Other, P) VALUES (s.{quoted}, s.value, 'z', 'p3')
        """  # noqa: S608
    )
    assert changes(2) == [
        (2, "b", "y", "p2", "update_preimage"),
        (2, "merged", "y", "p2", "update_postimage"),
        (3, "new", "z", "p3", "insert"),
    ]
    assert spark.read.format("delta").load(str(path)).columns == [column, "value", "Other", "P"]
    assert sorted(tuple(row) for row in spark.read.format("delta").load(str(path)).collect()) == [
        (1, "updated", "x", "p1"),
        (2, "merged", "y", "p2"),
        (3, "new", "z", "p3"),
    ]


def test_cdf_in_commit_timestamps(spark, tmp_path):
    path = tmp_path / "cdf_ict"
    spark.range(1).write.format("delta").option("delta.enableChangeDataFeed", "true").option(
        "delta.enableInCommitTimestamps", "true"
    ).save(str(path))
    spark.range(1, 2).write.format("delta").mode("append").save(str(path))
    timestamps = {}
    for version in range(2):
        timestamps[version] = next(
            action["commitInfo"]["inCommitTimestamp"] for action in _actions(path, version) if "commitInfo" in action
        )
        os.utime(path / "_delta_log" / f"{version:020}.json", (1, 1))
    for row in (
        _feed(spark, path).selectExpr("_commit_version", "unix_micros(_commit_timestamp) AS commit_micros").collect()
    ):
        assert row.commit_micros == timestamps[row["_commit_version"]] * 1000
    start = datetime.fromtimestamp(timestamps[1] / 1000, UTC).isoformat()
    assert [row.id for row in _feed(spark, path, None, startingTimestamp=start).collect()] == [1]


@pytest.mark.parametrize("operation", ["update", "merge", "replace"])
def test_cdf_rejects_volatile_rewrites_before_commit(spark, tmp_path, operation):
    path = tmp_path / "cdf_volatile"
    spark.createDataFrame([(1, "old")], "id LONG, value STRING").write.format("delta").option(
        "delta.enableChangeDataFeed", "true"
    ).save(str(path))

    def rewrite():
        if operation == "update":
            spark.sql(f"UPDATE delta.`{path}` SET value = uuid() WHERE id = 1")  # noqa: S608
        elif operation == "merge":
            spark.sql(
                f"MERGE INTO delta.`{path}` t USING (SELECT 1L id, uuid() value) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET value = s.value"
            )
        else:
            spark.range(1, 2).selectExpr("id", "uuid() AS value").write.format("delta").mode("overwrite").option(
                "replaceWhere", "id = 1"
            ).save(str(path))

    with pytest.raises(Exception, match="non-deterministic expressions"):
        rewrite()
    assert not (path / "_delta_log" / "00000000000000000001.json").exists()
    assert [(row.id, row.value) for row in spark.read.format("delta").load(str(path)).collect()] == [(1, "old")]


def test_cdf_ignores_reorganization_actions(spark, tmp_path):
    path = tmp_path / "cdf_reorganize"
    spark.range(2).write.format("delta").option("delta.enableChangeDataFeed", "true").save(str(path))
    spark.range(2).write.format("delta").mode("overwrite").save(str(path))
    actions = _actions(path, 1)
    for action in actions:
        for name in ["add", "remove"]:
            if name in action:
                action[name]["dataChange"] = False
    (path / "_delta_log" / "00000000000000000001.json").write_text(
        "".join(json.dumps(action) + "\n" for action in actions)
    )
    assert _feed(spark, path, 1, 1).collect() == []
    assert sorted(row.id for row in _feed(spark, path, 0, 100).collect()) == [0, 1]


def test_cdf_generated_columns(spark, tmp_path):
    path = tmp_path / "cdf_generated"
    spark.sql(f"""CREATE TABLE cdf_generated (id BIGINT, doubled BIGINT GENERATED ALWAYS AS (id * 2))
        USING DELTA LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ('delta.enableChangeDataFeed'='true')""")
    try:
        spark.sql("INSERT INTO cdf_generated (id) VALUES (1), (2)")
        spark.sql("UPDATE cdf_generated SET id = 3 WHERE id = 1")
        assert sorted(
            tuple(row) for row in _feed(spark, path, 2, 2).select("id", "doubled", "_change_type").collect()
        ) == [(1, 2, "update_preimage"), (3, 6, "update_postimage")]
    finally:
        spark.sql("DROP TABLE cdf_generated")


def test_cdf_generated_columns_preserve_column_names(spark, tmp_path):
    path = tmp_path / "cdf_generated_names"
    spark.sql(f"""CREATE TABLE cdf_generated_names (ID BIGINT, Doubled BIGINT GENERATED ALWAYS AS (ID * 2))
        USING DELTA LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ('delta.enableChangeDataFeed'='true')""")
    try:
        spark.sql("INSERT INTO cdf_generated_names (ID) VALUES (1), (2)")
        spark.sql("UPDATE cdf_generated_names SET ID = 3 WHERE ID = 1")
        assert sorted(
            tuple(row) for row in _feed(spark, path, 2, 2).select("ID", "Doubled", "_change_type").collect()
        ) == [(1, 2, "update_preimage"), (3, 6, "update_postimage")]
        spark.sql("""MERGE INTO cdf_generated_names t USING (SELECT 2L ID, 5L replacement) s ON t.ID = s.ID
            WHEN MATCHED THEN UPDATE SET ID = s.replacement""")
        assert sorted(
            tuple(row) for row in _feed(spark, path, 3, 3).select("ID", "Doubled", "_change_type").collect()
        ) == [(2, 4, "update_preimage"), (5, 10, "update_postimage")]
    finally:
        spark.sql("DROP TABLE cdf_generated_names")


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/a81a18776480a060c33abb5930dc06fbd035a20f/spark/src/test/scala/org/apache/spark/sql/delta/DeltaCDCSQLSuite.scala#L133-L204
def test_cdf_table_functions(spark, tmp_path):
    path = tmp_path / "cdf"
    location = escape_sql_string_literal(str(path))
    spark.sql(
        f"CREATE TABLE cdf_sql_test (id INT) USING delta LOCATION '{location}' "
        "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
    )
    try:
        spark.sql("INSERT INTO cdf_sql_test VALUES (11)")
        spark.sql("INSERT INTO cdf_sql_test VALUES (22)")
        query = "SELECT * FROM TaBlE_ChAnGeS('default.`cdf_sql_test`', 0L + 1, 1L) AS c WHERE c.id > 10"
        changes = spark.sql(query)
        assert changes.columns == ["id", "_change_type", "_commit_version", "_commit_timestamp"]
        assert changes.schema["_commit_timestamp"].dataType == TimestampType()
        assert changes.select("id", "_change_type", "_commit_version").collect() == [(11, "insert", 1)]
        for source in [f"TaBlE_ChAnGeS_By_PaTh('{location}', 2)", f"table_changes('delta.`{location}`', 2)"]:
            assert spark.sql(f"SELECT id, _commit_version FROM {source}").collect() == [(22, 2)]  # noqa: S608
        assert (
            spark.sql(
                "SELECT count(*) FROM table_changes(:table, :start + 0L)",
                args={"table": "cdf_sql_test", "start": 1},
            ).first()[0]
            == 2
        )
        assert {row.function for row in spark.sql("SHOW SYSTEM FUNCTIONS LIKE 'table_changes*'").collect()} == {
            "table_changes",
            "table_changes_by_path",
        }
    finally:
        spark.sql("DROP TABLE cdf_sql_test")


# SPDX-SnippetEnd


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/a81a18776480a060c33abb5930dc06fbd035a20f/spark/src/test/scala/org/apache/spark/sql/delta/DeltaCDCSQLSuite.scala#L327-L376
def test_cdf_table_function_timestamp_boundaries(spark, tmp_path):
    path = tmp_path / "cdf_time"
    spark.range(1).write.format("delta").option("delta.enableChangeDataFeed", "true").save(str(path))
    spark.range(1, 2).write.format("delta").mode("append").save(str(path))
    for version in range(2):
        timestamp = 1_700_000_000 + version * 10
        os.utime(path / "_delta_log" / f"{version:020}.json", (timestamp, timestamp))
    source = f"table_changes_by_path('{escape_sql_string_literal(str(path))}',"
    zone = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
    try:
        for bounds in [
            "'2023-11-14 14:13:30', 1",
            "1, TIMESTAMP '2023-11-14 14:13:30'",
            "'2023-11-14T22:13:29Z', '2023-11-14T22:13:30Z'",
        ]:
            assert spark.sql(f"SELECT id, _commit_version FROM {source} {bounds})").collect() == [(1, 1)]  # noqa: S608
        with pytest.raises(Exception, match="endingTimestamp is after the latest"):
            spark.sql(f"SELECT * FROM {source} 0, current_timestamp())").collect()  # noqa: S608
    finally:
        spark.conf.set("spark.sql.session.timeZone", zone)


# SPDX-SnippetEnd


@pytest.mark.parametrize(
    ("boundary", "instant"),
    [
        ("2023", "2023-01-01T08:00:00+00:00"),
        ("2023-11-05 01:30:00", "2023-11-05T08:30:00+00:00"),
    ],
)
def test_cdf_table_function_local_timestamp(spark, tmp_path, boundary, instant):
    path = tmp_path / "local_timestamp"
    spark.range(1).write.format("delta").option("delta.enableChangeDataFeed", "true").save(str(path))
    spark.range(1, 2).write.format("delta").mode("append").save(str(path))
    for version in range(2):
        # The second commit is one hour later, the other occurrence of 01:30 during the fall overlap.
        timestamp = datetime.fromisoformat(instant).timestamp() + 3600 * version
        os.utime(path / "_delta_log" / f"{version:020}.json", (timestamp, timestamp))
    zone = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
    try:
        rows = spark.sql(
            "SELECT id, _commit_version FROM table_changes_by_path(:path, :boundary, :boundary)",
            args={"path": str(path), "boundary": boundary},
        ).collect()
        assert rows == [(0, 0)]
    finally:
        spark.conf.set("spark.sql.session.timeZone", zone)


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/a81a18776480a060c33abb5930dc06fbd035a20f/spark/src/test/scala/org/apache/spark/sql/delta/DeltaCDCSQLSuite.scala#L206-L292
@pytest.mark.parametrize(
    ("call", "message"),
    [
        ("table_changes('tbl')", "requires 2 or 3 arguments"),
        ("table_changes_by_path('path', 0, 1, 2)", "requires 2 or 3 arguments"),
        ("table_changes(concat('t', 'bl'), 0)", "string literal"),
        ("table_changes_by_path(1, 0)", "string literal"),
        ("table_changes('tbl', CAST(NULL AS INT))", "starting boundary cannot be NULL"),
        ("table_changes_by_path('path', 0, NULL)", "ending boundary cannot be NULL"),
        ("table_changes('tbl', 1.5)", "boundary must be"),
        ("table_changes('tbl', (SELECT 1))", "constant starting boundary"),
        ("table_changes('tbl', 0, MAX(1))", "constant ending boundary"),
    ],
)
def test_cdf_table_function_invalid_arguments(spark, call, message):
    with pytest.raises(Exception, match=message):
        spark.sql(f"SELECT * FROM {call}").collect()  # noqa: S608


# SPDX-SnippetEnd


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/a81a18776480a060c33abb5930dc06fbd035a20f/spark/src/test/scala/org/apache/spark/sql/delta/DeltaCDCSQLSuite.scala#L444-L464
def test_cdf_table_function_requires_delta(spark, tmp_path):
    location = escape_sql_string_literal(str(tmp_path / "parquet"))
    spark.sql(f"CREATE TABLE cdf_non_delta (id INT) USING parquet LOCATION '{location}'")
    try:
        with pytest.raises(Exception, match="not a delta table"):
            spark.sql("SELECT * FROM table_changes('cdf_non_delta', 0)").collect()
    finally:
        spark.sql("DROP TABLE cdf_non_delta")


# SPDX-SnippetEnd
