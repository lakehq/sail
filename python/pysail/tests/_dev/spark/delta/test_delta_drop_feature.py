# SPDX-License-Identifier: Apache-2.0
# SPDX-FileComment: Credit: https://github.com/delta-io/delta/blob/v4.5.0/spark/src/test/scala/org/apache/spark/sql/delta/DeltaFastDropFeatureSuite.scala

# ruff: noqa: S608

from __future__ import annotations

import json
import os
import time
from urllib.parse import unquote

import pyarrow.parquet as pq
import pytest
from pyspark.sql.types import StructType

from pysail.testing._dev.spark.utils.jvm import classic_spark_mode
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _active_files, _commits, _effective, _tree

_PROTECTION = "delta.requireCheckpointProtectionBeforeVersion"


def _create(spark, path, properties):
    table = f"delta.`{path}`"
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING delta TBLPROPERTIES ({properties})")
    spark.sql(f"INSERT INTO {table} VALUES (1),(2),(3)")
    return table


def _check_drop(path, feature, *, truncate=False):
    version = max(_commits(path))
    info = _effective(path, "commitInfo")
    assert info["operation"] == "DROP FEATURE"
    assert info["operationParameters"] == {"featureName": feature, "truncateHistory": truncate}
    protocol = _effective(path, "protocol")
    assert feature not in protocol.get("writerFeatures", [])
    assert feature not in protocol.get("readerFeatures", [])
    return version


def _check_barriers(path, feature):
    version = _check_drop(path, feature)
    assert _effective(path, "metaData")["configuration"][_PROTECTION] == str(version)
    assert "checkpointProtection" in _effective(path, "protocol")["writerFeatures"]
    log = path / "_delta_log"
    assert json.loads((log / "_last_checkpoint").read_text())["version"] == version
    for v in range(version - 3, version + 1):
        rows = pq.ParquetFile(log / f"{v:020}.checkpoint.parquet").read().to_pylist()
        [protocol] = [row["protocol"] for row in rows if row.get("protocol")]
        assert (feature in protocol["writerFeatures"]) == (v < version)
        if v != version:
            assert _commits(path)[v][0]["commitInfo"]["operation"] == "Empty Commit"
        if feature == "deletionVectors":
            assert all(not row["add"].get("deletionVector") for row in rows if row.get("add"))
    return version


def _age_log(path):
    old = time.time() - 48 * 3600
    for entry in (path / "_delta_log").iterdir():
        if entry.is_file():
            os.utime(entry, (old, old))


@pytest.mark.parametrize(
    ("suffix", "error"),
    [
        ("unknown", "DELTA_FEATURE_DROP_UNSUPPORTED_CLIENT_FEATURE"),
        ("'delta.enableDeletionVectors'", "DELTA_FEATURE_DROP_FEATURE_IS_DELTA_PROPERTY"),
        ("appendOnly", "DELTA_FEATURE_DROP_NONREMOVABLE_FEATURE"),
        ("materializePartitionColumns", "DELTA_FEATURE_DROP_FEATURE_NOT_PRESENT"),
        ("DELETIONVECTORS", "DELTA_FEATURE_DROP_FEATURE_NOT_PRESENT"),
        ("domainMetadata", "DELTA_FEATURE_DROP_DEPENDENT_FEATURE"),
        ("rowTracking TRUNCATE HISTORY", "DELTA_FEATURE_DROP_HISTORY_TRUNCATION_NOT_ALLOWED"),
    ],
)
def test_drop_feature_rejections(spark, tmp_path, suffix, error):
    table = _create(spark, tmp_path, "'delta.enableRowTracking'='true', 'delta.enableDeletionVectors'='true'")
    before = _tree(tmp_path)
    with pytest.raises(Exception, match=error):
        spark.sql(f"ALTER TABLE {table} DROP FEATURE {suffix}").collect()
    assert _tree(tmp_path) == before
    assert spark.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(1,), (2,), (3,)]


@pytest.mark.parametrize(
    ("feature", "prop"),
    [
        ("materializePartitionColumns", "delta.enableMaterializePartitionColumnsFeature"),
        ("inCommitTimestamp", "delta.enableInCommitTimestamps"),
        ("rowTracking", "delta.enableRowTracking"),
    ],
)
def test_drop_writer_feature(spark, tmp_path, feature, prop):
    table = _create(spark, tmp_path, f"'{prop}'='true'")
    files = {f.path: f.size for f in _active_files(tmp_path)}
    frame = spark.sql(f"ALTER TABLE {table} DROP FEATURE `{feature}`")
    assert frame.schema == StructType([])
    assert frame.collect() == []
    _check_drop(tmp_path, feature)
    assert _effective(tmp_path, "metaData")["configuration"].get(prop) in (None, "false")
    assert not list((tmp_path / "_delta_log").glob("*.checkpoint.*"))
    assert {f.path: f.size for f in _active_files(tmp_path)} == files
    # Metadata-only re-adds during row tracking removal must not inflate the file totals.
    for version in range(1, max(_commits(tmp_path)) + 1):
        checksum = json.loads((tmp_path / "_delta_log" / f"{version:020}.crc").read_text())
        assert checksum["numFiles"] == len(files)
        assert checksum["tableSizeBytes"] == sum(files.values())
    if feature == "rowTracking":
        assert all(not hasattr(a, "baseRowId") for a in _active_files(tmp_path))
        assert _effective(tmp_path, "domainMetadata")["removed"]
        spark.sql(f"ALTER TABLE {table} DROP FEATURE domainMetadata")
        _check_drop(tmp_path, "domainMetadata")
    spark.sql(f"INSERT INTO {table} VALUES (4)")
    assert spark.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(1,), (2,), (3,), (4,)]


@pytest.mark.parametrize(
    ("feature", "prop"),
    [
        ("columnMapping", "'delta.columnMapping.mode'='name'"),
        ("v2Checkpoint", "'delta.checkpointPolicy'='v2', 'delta.checkpointInterval'='1'"),
        ("typeWidening-preview", "'delta.feature.typeWidening-preview'='supported'"),
        ("typeWidening", "'delta.enableTypeWidening'='true'"),
        ("vacuumProtocolCheck", "'delta.feature.vacuumProtocolCheck'='supported'"),
    ],
)
def test_drop_reader_feature(spark, tmp_path, feature, prop):
    table = _create(spark, tmp_path, prop)
    spark.sql(f"ALTER TABLE {table} DROP FEATURE '{feature}'")
    _check_barriers(tmp_path, feature)
    if feature == "v2Checkpoint":
        assert list((tmp_path / "_delta_log" / "_sidecars").glob("*.parquet"))
        assert _effective(tmp_path, "metaData")["configuration"]["delta.checkpointPolicy"] == "classic"
    if feature == "columnMapping":
        assert "delta.columnMapping" not in _effective(tmp_path, "metaData")["schemaString"]
        for add in _active_files(tmp_path):
            assert pq.ParquetFile(tmp_path / unquote(add.path)).read().column_names == ["id"]
    spark.sql(f"INSERT INTO {table} VALUES (4)")
    assert spark.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(1,), (2,), (3,), (4,)]
    assert spark.sql(f"SELECT * FROM {table} VERSION AS OF 1 ORDER BY id").collect() == [(1,), (2,), (3,)]


def test_drop_feature_with_live_deletion_vectors(spark, tmp_path):
    table = _create(spark, tmp_path, "'delta.enableDeletionVectors'='true'")
    spark.sql(f"DELETE FROM {table} WHERE id=2")
    assert any(a.deletionVector for a in _active_files(tmp_path))
    before = _tree(tmp_path)
    spark.sql(f"ALTER TABLE {table} DROP FEATURE deletionVectors")
    _check_barriers(tmp_path, "deletionVectors")
    assert before.items() <= _tree(tmp_path).items()
    assert all(a.deletionVector is None for a in _active_files(tmp_path))
    dv_files = {str(p.relative_to(tmp_path)) for p in tmp_path.rglob("deletion_vector_*.bin")}
    tombstones = {
        r["remove"]["path"]
        for actions in _commits(tmp_path).values()
        for r in actions
        if "remove" in r and not r["remove"]["dataChange"]
    }
    assert dv_files <= tombstones
    assert spark.sql(f"SELECT * FROM {table} VERSION AS OF 2 ORDER BY id").collect() == [(1,), (3,)]
    spark.sql(f"INSERT INTO {table} VALUES (4)")
    assert spark.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(1,), (3,), (4,)]


@pytest.mark.parametrize("fast_drop", [True, False])
def test_drop_feature_truncation_respects_retention(spark, tmp_path, fast_drop):
    table = _create(spark, tmp_path, "'delta.enableDeletionVectors'='true'")
    feature = "checkpointProtection" if fast_drop else "deletionVectors"
    sql = f"ALTER TABLE {table} DROP FEATURE {feature}"
    if fast_drop:
        spark.sql(f"ALTER TABLE {table} DROP FEATURE deletionVectors")
        protected = _check_barriers(tmp_path, "deletionVectors")
        with pytest.raises(Exception, match="DELTA_FEATURE_CAN_ONLY_DROP_CHECKPOINT_PROTECTION"):
            spark.sql(sql).collect()
        error = "DELTA_FEATURE_DROP_CHECKPOINT_PROTECTION_WAIT_FOR_RETENTION_PERIOD"
    else:
        with pytest.raises(Exception, match="DELTA_FEATURE_DROP_WAIT_FOR_RETENTION_PERIOD"):
            spark.sql(f"{sql} TRUNCATE HISTORY").collect()
        assert max(_commits(tmp_path)) == 4
        error = "DELTA_FEATURE_DROP_HISTORICAL_VERSIONS_EXIST"
    with pytest.raises(Exception, match=error):
        spark.sql(f"{sql} TRUNCATE HISTORY").collect()
    assert max(_commits(tmp_path)) == (protected + 1 if fast_drop else 6)
    assert 0 in _commits(tmp_path)
    assert feature in _effective(tmp_path, "protocol")["writerFeatures"]
    assert spark.sql(f"SELECT * FROM {table} VERSION AS OF 1 ORDER BY id").collect() == [(1,), (2,), (3,)]
    _age_log(tmp_path)
    spark.sql(f"{sql} TRUNCATE HISTORY")
    _check_drop(tmp_path, feature, truncate=True)
    assert min(_commits(tmp_path)) > 1
    assert _PROTECTION not in _effective(tmp_path, "metaData")["configuration"]
    assert spark.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(1,), (2,), (3,)]
    with pytest.raises(Exception, match=r"(?i)(version|history|log)"):
        spark.sql(f"SELECT * FROM {table} VERSION AS OF 1").collect()


@pytest.mark.integration
@pytest.mark.spark(version=">=4.0", reason="Fast DROP FEATURE requires Delta 4.0")
def test_jvm_drop_feature_interop(spark, delta_jvm_spark, tmp_path):
    with classic_spark_mode():
        table = _create(delta_jvm_spark, tmp_path, "'delta.enableDeletionVectors'='true'")
        delta_jvm_spark.sql(f"DELETE FROM {table} WHERE id=2")
    spark.sql(f"ALTER TABLE {table} DROP FEATURE deletionVectors")
    _check_barriers(tmp_path, "deletionVectors")
    with classic_spark_mode():
        assert delta_jvm_spark.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(1,), (3,)]
        delta_jvm_spark.sql(f"INSERT INTO {table} VALUES (4)")
    assert spark.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(1,), (3,), (4,)]


def test_drop_legacy_check_constraints(spark, semantic_table):
    name, path = semantic_table
    spark.sql(f"ALTER TABLE {name} ADD CONSTRAINT positive CHECK (id > 0)")
    before = _tree(path)
    with pytest.raises(Exception, match="DELTA_CANNOT_DROP_CHECK_CONSTRAINT_FEATURE"):
        spark.sql(f"ALTER TABLE {name} DROP FEATURE checkConstraints").collect()
    assert _tree(path) == before
    spark.sql(f"ALTER TABLE {name} DROP CONSTRAINT positive")
    spark.sql(f"ALTER TABLE {name} DROP FEATURE checkConstraints")
    _check_drop(path, "checkConstraints")
    assert _effective(path, "protocol") == {"minReaderVersion": 1, "minWriterVersion": 2}


def test_drop_multiple_features_preserves_latest_boundary(spark, tmp_path):
    table = _create(spark, tmp_path, "'delta.enableTypeWidening'='true', 'delta.enableDeletionVectors'='true'")
    spark.sql(f"ALTER TABLE {table} DROP FEATURE deletionVectors")
    first = _check_barriers(tmp_path, "deletionVectors")
    spark.sql(f"ALTER TABLE {table} DROP FEATURE typeWidening")
    latest = _check_barriers(tmp_path, "typeWidening")
    assert latest > first
    spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF 1")
    assert _effective(tmp_path, "metaData")["configuration"][_PROTECTION] == str(latest)
    assert spark.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(1,), (2,), (3,)]


def test_cannot_unset_protection_boundary(spark, semantic_table):
    name, path = semantic_table
    spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('delta.enableDeletionVectors'='true')")
    spark.sql(f"ALTER TABLE {name} DROP FEATURE deletionVectors")
    before = _tree(path)
    with pytest.raises(Exception, match=r"(?i)(protection|cannot unset)"):
        spark.sql(f"ALTER TABLE {name} UNSET TBLPROPERTIES ('{_PROTECTION}')").collect()
    assert _tree(path) == before


def test_protected_checkpoints_are_not_partially_expired(spark, tmp_path):
    table = _create(spark, tmp_path, "'delta.enableDeletionVectors'='true'")
    spark.sql(f"ALTER TABLE {table} DROP FEATURE deletionVectors")
    protected = _check_barriers(tmp_path, "deletionVectors")
    old = time.time() - 48 * 3600
    log = tmp_path / "_delta_log"
    for version in range(protected):
        os.utime(log / f"{version:020}.json", (old, old))
    before = _tree(tmp_path)
    with pytest.raises(Exception, match="DELTA_FEATURE_DROP_CHECKPOINT_PROTECTION_WAIT_FOR_RETENTION_PERIOD"):
        spark.sql(f"ALTER TABLE {table} DROP FEATURE checkpointProtection TRUNCATE HISTORY").collect()
    after = _tree(tmp_path)
    assert all(after[k] == v for k, v in before.items() if not k.endswith("_last_checkpoint"))


def test_drop_type_widening_rewrites_old_physical_types(spark, semantic_table):
    name, path = semantic_table
    spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('delta.enableTypeWidening'='true')")
    spark.sql(f"ALTER TABLE {name} ADD COLUMNS (n INT)")
    spark.sql(f"INSERT INTO {name} (id, part, n) VALUES (1,'p',3)")
    [old] = _active_files(path)
    assert pq.ParquetFile(path / unquote(old.path)).schema_arrow.field("n").type.bit_width == 32
    spark.sql(f"ALTER TABLE {name} ALTER COLUMN n TYPE BIGINT")
    assert "delta.typeChanges" in _effective(path, "metaData")["schemaString"]
    spark.sql(f"ALTER TABLE {name} DROP FEATURE typeWidening")
    _check_barriers(path, "typeWidening")
    assert "delta.typeChanges" not in _effective(path, "metaData")["schemaString"]
    [new] = _active_files(path)
    assert new.path != old.path
    assert pq.ParquetFile(path / unquote(new.path)).schema_arrow.field("n").type.bit_width == 64
    assert spark.sql(f"SELECT id,part,n FROM {name}").collect() == [(1, "p", 3)]


def test_drop_mapping_with_nested_partitioned_data_and_dvs(spark, tmp_path):
    table = f"delta.`{tmp_path}`"
    spark.sql(
        f"CREATE TABLE {table} (id INT, s STRUCT<x:INT>, p STRING) USING delta PARTITIONED BY (p) "
        "TBLPROPERTIES ('delta.columnMapping.mode'='name', 'delta.enableDeletionVectors'='true')"
    )
    spark.sql(
        f"INSERT INTO {table} VALUES (1,named_struct('x',10),'a'), (2,named_struct('x',20),'a'), "
        "(3,named_struct('x',30),'b')"
    )
    spark.sql(f"DELETE FROM {table} WHERE id=2")
    assert any(a.deletionVector for a in _active_files(tmp_path))
    spark.sql(f"ALTER TABLE {table} DROP FEATURE columnMapping")
    _check_barriers(tmp_path, "columnMapping")
    assert "deletionVectors" in _effective(tmp_path, "protocol")["readerFeatures"]
    assert "delta.columnMapping" not in _effective(tmp_path, "metaData")["schemaString"]
    active = _active_files(tmp_path)
    assert {a.partitionValues["p"] for a in active} == {"a", "b"}
    for add in active:
        assert add.deletionVector is None
        assert add.path.startswith(f"p={add.partitionValues['p']}/")
        assert pq.ParquetFile(tmp_path / unquote(add.path)).schema_arrow.field("s").type[0].name == "x"
    assert spark.sql(f"SELECT id,s.x,p FROM {table} ORDER BY id").collect() == [(1, 10, "a"), (3, 30, "b")]


@pytest.mark.parametrize(
    "prop",
    [
        "'delta.dropFeatureTruncateHistory.retentionDuration'='interval 3 days'",
        "'delta.enableInCommitTimestamps'='true'",
    ],
)
def test_truncation_respects_table_retention_and_commit_timestamps(spark, tmp_path, prop):
    table = _create(spark, tmp_path, f"'delta.enableDeletionVectors'='true', {prop}")
    spark.sql(f"ALTER TABLE {table} DROP FEATURE deletionVectors")
    _age_log(tmp_path)
    with pytest.raises(Exception, match="DELTA_FEATURE_DROP_CHECKPOINT_PROTECTION_WAIT_FOR_RETENTION_PERIOD"):
        spark.sql(f"ALTER TABLE {table} DROP FEATURE checkpointProtection TRUNCATE HISTORY").collect()
    assert 0 in _commits(tmp_path)
    assert "checkpointProtection" in _effective(tmp_path, "protocol")["writerFeatures"]


def test_drop_unused_type_widening_truncates_without_waiting(spark, tmp_path):
    table = _create(spark, tmp_path, "'delta.enableTypeWidening'='true'")
    files = _active_files(tmp_path)
    spark.sql(f"ALTER TABLE {table} DROP FEATURE typeWidening TRUNCATE HISTORY")
    _check_drop(tmp_path, "typeWidening", truncate=True)
    assert _effective(tmp_path, "protocol") == {"minReaderVersion": 1, "minWriterVersion": 2}
    assert "delta.enableTypeWidening" not in _effective(tmp_path, "metaData")["configuration"]
    assert _active_files(tmp_path) == files
    assert spark.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(1,), (2,), (3,)]


@pytest.mark.parametrize("as_select", [False, True], ids=["empty", "as-select"])
def test_replace_preserves_checkpoint_protection(spark, semantic_table, as_select):
    table, path = semantic_table
    spark.sql(f"INSERT INTO {table} VALUES (1, 'p')")
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.enableDeletionVectors'='true')")
    spark.sql(f"ALTER TABLE {table} DROP FEATURE deletionVectors")
    protected = _check_barriers(path, "deletionVectors")
    schema = "" if as_select else "(id BIGINT, part STRING)"
    query = "AS SELECT 9L AS id, 'q' AS part" if as_select else ""
    spark.sql(
        f"CREATE OR REPLACE TABLE {table} {schema} USING delta PARTITIONED BY (part) "
        f"LOCATION '{escape_sql_string_literal(str(path))}' {query}"
    )
    assert _effective(path, "metaData")["configuration"][_PROTECTION] == str(protected)
    assert "checkpointProtection" in _effective(path, "protocol")["writerFeatures"]
    assert spark.sql(f"SELECT * FROM {table}").collect() == ([(9, "q")] if as_select else [])
    assert spark.sql(f"SELECT * FROM {table} VERSION AS OF 1").collect() == [(1, "p")]


def _check_restored_files(path):
    commits = _commits(path)
    version = max(commits)
    actions = commits[version]
    # These restores do not change deletion vectors. A shared path can only be re-added.
    added = {a["add"]["path"] for a in actions if "add" in a}
    removed = {a["remove"]["path"] for a in actions if "remove" in a}
    assert added.isdisjoint(removed)
    flags = {a[key]["dataChange"] for a in actions for key in ("add", "remove") if key in a}
    assert flags == {bool(removed)}
    files = _active_files(path)
    checksum = json.loads((path / "_delta_log" / f"{version:020}.crc").read_text())
    assert checksum["numFiles"] == len(files)
    assert checksum["tableSizeBytes"] == sum(f.size for f in files)


@pytest.mark.parametrize("write", ["INSERT INTO", "INSERT OVERWRITE"], ids=["shared-files", "replaced-files"])
def test_restore_after_dropping_row_tracking(spark, tmp_path, write):
    table = _create(spark, tmp_path, "'delta.enableRowTracking'='true'")
    query = f"SELECT id, _metadata.row_id, _metadata.row_commit_version FROM {table} ORDER BY id"
    original = spark.sql(query).collect()
    spark.sql(f"ALTER TABLE {table} DROP FEATURE rowTracking")
    spark.sql(f"{write} {table} VALUES (4)")
    spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF 1")
    assert spark.sql(query).collect() == original
    _check_restored_files(tmp_path)

    spark.sql(f"INSERT INTO {table} VALUES (5)")
    rows = spark.sql(query).collect()
    assert rows[:-1] == original
    assert rows[-1].id == 5
    assert rows[-1].row_id > max(row.row_id for row in original)


def test_restore_materialized_row_ids_after_drop(spark, tmp_path):
    table = _create(spark, tmp_path, "'delta.enableRowTracking'='true', 'delta.enableChangeDataFeed'='true'")
    spark.sql(f"UPDATE {table} SET id=4 WHERE id=3")
    query = f"SELECT id, _metadata.row_id, _metadata.row_commit_version FROM {table} ORDER BY id"
    original = spark.sql(query).collect()
    high_water_mark = json.loads(_effective(tmp_path, "domainMetadata")["configuration"])["rowIdHighWaterMark"]
    spark.sql(f"ALTER TABLE {table} DROP FEATURE rowTracking")
    spark.sql(f"ALTER TABLE {table} DROP FEATURE domainMetadata")
    [metrics] = spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF 2").collect()
    assert metrics.num_restored_files == metrics.num_removed_files == 0
    assert spark.sql(query).collect() == original
    _check_restored_files(tmp_path)
    version = max(_commits(tmp_path))
    path = escape_sql_string_literal(str(tmp_path))
    assert spark.sql(f"SELECT * FROM table_changes_by_path('{path}', {version}, {version})").collect() == []

    spark.sql(f"INSERT INTO {table} VALUES (5)")
    assert spark.sql(query).collect()[-1].row_id == high_water_mark + 1


@pytest.mark.parametrize("deletion_vectors", [False, True], ids=["plain", "deletion-vectors"])
def test_restore_mixed_row_tracking_and_data_changes_with_cdf(spark, tmp_path, deletion_vectors):
    props = "'delta.enableRowTracking'='true', 'delta.enableChangeDataFeed'='true'"
    if deletion_vectors:
        props += ", 'delta.enableDeletionVectors'='true'"
    table = _create(spark, tmp_path, props)
    if deletion_vectors:
        spark.sql(f"DELETE FROM {table} WHERE id=3")
        assert all(a.deletionVector for a in _active_files(tmp_path))
    version = max(_commits(tmp_path))
    spark.sql(f"ALTER TABLE {table} DROP FEATURE rowTracking")
    spark.sql(f"INSERT INTO {table} VALUES (4)")
    before = _tree(tmp_path)
    with pytest.raises(Exception, match="Cannot RESTORE row tracking on shared files"):
        spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF {version}").collect()
    assert _tree(tmp_path) == before
    expected = [(1,), (2,), (4,)] if deletion_vectors else [(1,), (2,), (3,), (4,)]
    assert spark.sql(f"SELECT id FROM {table} ORDER BY id").collect() == expected
