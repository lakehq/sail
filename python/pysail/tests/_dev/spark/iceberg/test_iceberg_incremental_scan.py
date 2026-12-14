# SPDX-License-Identifier: Apache-2.0

import json

import pytest
from pyspark.errors import PySparkException

from pysail.testing._dev.spark.steps.iceberg import _find_latest_metadata

# Spark 4.1.4 + Apache Iceberg 1.12.0, TestDataSourceOptions and TestBaseIncrementalAppendScan.


def _appends(spark, location, start, end=None, **options):
    reader = spark.read.format("iceberg").option("start-snapshot-id", start)
    if end is not None:
        reader = reader.option("end-snapshot-id", end)
    return reader.options(**options).load(str(location))


def test_incremental_append_boundaries(spark, iceberg_snapshot_history):
    table, path, snapshots = iceberg_snapshot_history
    first, second, _ = (s["snapshot-id"] for s in snapshots)
    appends = _appends(spark, path, first)
    assert appends.schema.simpleString() == "struct<id:bigint>"
    assert appends.orderBy("id").collect() == [(2,), (3,)]
    assert appends.selectExpr("count(*)", "min(id)", "max(id)").collect() == [(2, 2, 3)]
    assert appends.where("id > 2").selectExpr("id * 2").collect() == [(6,)]

    spark.sql(f"ALTER TABLE {table} ADD COLUMN comment STRING")
    for bounded in [
        _appends(spark, table, first, second),
        _appends(spark, path, first, second, metadataAsDataRead=True),
        spark.read.options(**{"START-SNAPSHOT-ID": first, "END-SNAPSHOT-ID": second}).table(table),
    ]:
        assert bounded.schema.simpleString() == "struct<id:bigint,comment:string>"
        assert bounded.collect() == [(2, None)]
        assert bounded.count() == 1


def test_incremental_append_ignores_deletes_and_overwrites(spark, iceberg_snapshot_history):
    table, path, snapshots = iceberg_snapshot_history
    first, _, third = (s["snapshot-id"] for s in snapshots)
    spark.sql(f"DELETE FROM {table} WHERE id = 2")  # noqa: S608
    deleted = _find_latest_metadata(path)["current-snapshot-id"]
    spark.sql(f"INSERT OVERWRITE {table} VALUES (5)")  # noqa: S608
    overwritten = _find_latest_metadata(path)["current-snapshot-id"]
    spark.sql(f"INSERT INTO {table} VALUES (6)")  # noqa: S608

    assert _appends(spark, table, third, deleted).collect() == []
    assert _appends(spark, table, deleted, overwritten).collect() == []
    assert _appends(spark, table, first).orderBy("id").collect() == [(2,), (3,), (6,)]
    assert spark.table(table).orderBy("id").collect() == [(5,), (6,)]


def test_incremental_append_ignores_compaction_and_manifest_rewrites(spark, iceberg_snapshot_history):
    table, path, snapshots = iceberg_snapshot_history
    first, _, third = (s["snapshot-id"] for s in snapshots)

    spark.sql(f"CALL system.rewrite_data_files('{table}', options => map('rewrite-all', 'true'))").collect()
    compacted_meta = _find_latest_metadata(path)
    compacted = compacted_meta["current-snapshot-id"]
    assert (
        next(s for s in compacted_meta["snapshots"] if s["snapshot-id"] == compacted)["summary"]["operation"]
        == "replace"
    )

    spark.sql(f"INSERT INTO {table} VALUES (4)")  # noqa: S608
    after_compaction = _find_latest_metadata(path)["current-snapshot-id"]

    spark.sql(f"CALL system.rewrite_manifests('{table}')").collect()
    rewritten_meta = _find_latest_metadata(path)
    rewritten_manifests = rewritten_meta["current-snapshot-id"]
    assert (
        next(s for s in rewritten_meta["snapshots"] if s["snapshot-id"] == rewritten_manifests)["summary"]["operation"]
        == "replace"
    )

    spark.sql(f"INSERT INTO {table} VALUES (5)")  # noqa: S608

    assert _appends(spark, table, third, compacted).collect() == []
    assert _appends(spark, table, after_compaction, rewritten_manifests).collect() == []
    assert _appends(spark, table, first, after_compaction).orderBy("id").collect() == [(2,), (3,), (4,)]
    assert _appends(spark, table, first).orderBy("id").collect() == [(2,), (3,), (4,), (5,)]
    assert spark.table(table).orderBy("id").collect() == [(1,), (2,), (3,), (4,), (5,)]


def test_incremental_append_branch_ancestry(spark, iceberg_snapshot_history):
    table, path, snapshots = iceberg_snapshot_history
    first, _, third = (s["snapshot-id"] for s in snapshots)
    spark.sql(f"ALTER TABLE {table} CREATE BRANCH audit AS OF VERSION {first}")
    spark.sql(f"INSERT INTO {table}.branch_audit VALUES (4)")  # noqa: S608
    audit = _find_latest_metadata(path)["refs"]["audit"]["snapshot-id"]

    assert _appends(spark, table, first, audit).collect() == [(4,)]
    assert _appends(spark, path, first, audit, versionAsOf="audit").collect() == [(4,)]
    assert _appends(spark, table, first, third, branch="audit").orderBy("id").collect() == [(2,), (3,)]
    with pytest.raises(PySparkException, match=f"{audit} is not a parent ancestor of end snapshot {third}"):
        _appends(spark, path, audit, versionAsOf="audit").collect()
    for start, end in [(audit, third), (third, audit)]:
        with pytest.raises(PySparkException, match=f"{start} is not a parent ancestor of end snapshot {end}"):
            _appends(spark, table, start, end).collect()


def test_incremental_append_reference_validation(spark, iceberg_snapshot_history):
    table, path, snapshots = iceberg_snapshot_history
    first, second, _ = (s["snapshot-id"] for s in snapshots)
    spark.sql(f"ALTER TABLE {table} CREATE BRANCH audit AS OF VERSION {first}")
    spark.sql(f"ALTER TABLE {table} CREATE TAG stable AS OF VERSION {first}")

    # Spark accepts any existing ref through branch, but versionAsOf treats a tag as time travel.
    for location, options in [
        (path, {"branch": "audit"}),
        (path, {"versionAsOf": "main"}),
        (table, {"versionAsOf": "audit"}),
        (table, {"branch": "stable"}),
        (f"{table}.branch_stable", {}),
    ]:
        assert _appends(spark, location, first, **options).orderBy("id").collect() == [(2,), (3,)]
    for location, end, options, error in [
        (path, None, {"branch": "missing"}, "Cannot use branch .*missing"),
        (table, second, {"branch": "missing"}, "Cannot use branch .*missing"),
        (f"{table}.branch_missing", None, {}, "Cannot use branch .*missing"),
        (path, None, {"versionAsOf": "missing"}, "Cannot find matching snapshot ID or reference name"),
        (table, None, {"versionAsOf": "stable"}, "Cannot use time travel"),
        (table, None, {"versionAsOf": "-10"}, "Cannot find snapshot with ID -10"),
    ]:
        with pytest.raises(PySparkException, match=error):
            _appends(spark, location, first, end, **options).collect()


def test_incremental_append_implicit_main(spark, iceberg_snapshot_history, tmp_path):
    _, path, snapshots = iceberg_snapshot_history
    metadata = _find_latest_metadata(path)
    metadata.pop("refs", None)
    legacy = tmp_path / "legacy"
    (legacy / "metadata").mkdir(parents=True)
    (legacy / "metadata" / "v1.metadata.json").write_text(json.dumps(metadata), encoding="utf-8")
    (legacy / "metadata" / "version-hint.text").write_text("1", encoding="utf-8")

    appends = _appends(spark, legacy, snapshots[0]["snapshot-id"], versionAsOf="main")
    assert appends.orderBy("id").collect() == [(2,), (3,)]


def test_incremental_append_expired_parent(spark, iceberg_snapshot_history):
    table, path, snapshots = iceberg_snapshot_history
    first, second, third = (s["snapshot-id"] for s in snapshots)
    spark.sql(f"CALL system.expire_snapshots('{table}', snapshot_ids => array({second}L))").collect()
    assert second not in {s["snapshot-id"] for s in _find_latest_metadata(path)["snapshots"]}
    assert _appends(spark, path, second, third).collect() == [(3,)]
    with pytest.raises(PySparkException, match=f"{first} is not a parent ancestor of end snapshot {third}"):
        _appends(spark, path, first, third).collect()
    with pytest.raises(PySparkException, match=f"Cannot find the end snapshot: {second}"):
        _appends(spark, path, first, second).collect()


def test_incremental_append_invalid_boundaries(spark, iceberg_snapshot_history):
    table, path, snapshots = iceberg_snapshot_history
    first, second, third = (s["snapshot-id"] for s in snapshots)
    before = _find_latest_metadata(path)
    for start, end in [(second, second), (third, None), (third, first), (-10, second)]:
        with pytest.raises(PySparkException, match=f"{start} is not a parent ancestor of end snapshot {end or third}"):
            _appends(spark, table, start, end).collect()
    for options, error in [
        ({"end-snapshot-id": second}, "Cannot set only `end-snapshot-id`"),
        ({"start-snapshot-id": ""}, "must not be empty"),
        ({"start-snapshot-id": "abc"}, "invalid option"),
        ({"start-snapshot-id": first, "end-snapshot-id": "9223372036854775808"}, "invalid option"),
        ({"start-snapshot-id": first, "versionAsOf": second}, "Cannot use time travel"),
        ({"start-snapshot-id": first, "snapshot-id": second}, "Cannot use time travel"),
        ({"start-snapshot-id": first, "as-of-timestamp": snapshots[1]["timestamp-ms"]}, "Cannot use time travel"),
        ({"start-snapshot-id": first, "start-timestamp": 123}, "Only changelog scans support"),
        ({"start-snapshot-id": first, "end-timestamp": 123}, "Only changelog scans support"),
    ]:
        with pytest.raises(PySparkException, match=error):
            spark.read.format("iceberg").options(**options).load(str(path)).collect()
    with pytest.raises(PySparkException, match="Incremental append scans are not supported"):
        _appends(spark, f"{table}.files", first).collect()
    assert _find_latest_metadata(path) == before
