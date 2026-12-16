# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

import hashlib

import pyarrow as pa
import pytest
from pyiceberg.avro.file import AvroFile
from pyiceberg.manifest import ManifestContent, ManifestEntryStatus
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import FixedType, LongType, NestedField
from pyspark.sql.types import IntegerType, StructField, StructType

from pysail.testing._dev.spark.steps.iceberg import (
    _current_manifest_list,
    _current_row_lineage,
    _current_snapshot,
    _find_latest_metadata,
)
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.iceberg.test_iceberg_merge import _current_manifest_entries, _local_file_path
from pysail.tests._dev.spark.iceberg.test_iceberg_rewrite_data_files import _delete_files

ROW_LINEAGE_VERSION = 3


def _manifests(path):
    return _current_manifest_list(_find_latest_metadata(path))["manifests"]


def _file_state(path):
    fields = (
        "content",
        "file_path",
        "file_format",
        "partition",
        "record_count",
        "file_size_in_bytes",
        "column_sizes",
        "value_counts",
        "null_value_counts",
        "nan_value_counts",
        "lower_bounds",
        "upper_bounds",
        "key_metadata",
        "split_offsets",
        "equality_ids",
        "sort_order_id",
    )
    return {
        entry.data_file.file_path: (
            entry.snapshot_id,
            entry.sequence_number,
            entry.file_sequence_number,
            tuple(getattr(entry.data_file, field) for field in fields),
        )
        for content in (ManifestContent.DATA, ManifestContent.DELETES)
        for entry in _current_manifest_entries(path, content)
    }


def _payloads(paths):
    return {str(path): hashlib.sha256(_local_file_path(str(path)).read_bytes()).hexdigest() for path in paths}


def _rewrite(spark, name, arguments=""):
    frame = spark.sql(f"CALL system.rewrite_manifests(table => '{name}'{arguments})")
    assert frame.schema == StructType(
        [
            StructField("rewritten_manifests_count", IntegerType(), False),
            StructField("added_manifests_count", IntegerType(), False),
        ]
    )
    return tuple(frame.first())


# Spark 4.1.4 / Iceberg 1.12.0. Each commit appends one file.
@pytest.mark.parametrize(
    ("enabled", "target", "counts"),
    [
        (True, 8388608, [1, 2, 1, 2]),
        (False, 8388608, [1, 2, 3, 4]),
        (True, 1, [1, 2, 3, 4]),
        (False, 1, [1, 2, 3, 4]),
    ],
)
def test_commit_manifest_merge_thresholds(spark, tmp_path, enabled, target, counts):
    name = "manifest_thresholds"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id BIGINT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES ('format-version'='2', 'commit.manifest-merge.enabled'='{str(enabled).lower()}',
        'commit.manifest.min-count-to-merge'='3', 'commit.manifest.target-size-bytes'='{target}')""")
    try:
        files, payloads, snapshots = {}, {}, []
        for number, count in enumerate(counts, 1):
            spark.sql(f"INSERT INTO {name} VALUES ({number})")
            snapshot = _current_snapshot(_find_latest_metadata(path))
            snapshots.append(snapshot["snapshot-id"])
            manifests = _manifests(path)
            assert len(manifests) == count
            assert sum(m["added-files-count"] + m["existing-files-count"] for m in manifests) == number
            current = _file_state(path)
            assert len(current) == number
            assert files.items() <= current.items()
            files = current
            assert _payloads(payloads) == payloads
            payloads.update(_payloads(m["manifest-path"] for m in manifests))
            assert [r.id for r in spark.table(name).orderBy("id").collect()] == list(range(1, number + 1))
        assert {p.name for p in (path / "metadata").glob("manifest-*.avro")} == {
            _local_file_path(uri).name for uri in payloads
        }
        for number, snapshot_id in enumerate(snapshots, 1):
            historical = spark.read.format("iceberg").option("snapshot-id", snapshot_id).load(str(path))
            assert [r.id for r in historical.orderBy("id").collect()] == list(range(1, number + 1))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("enabled", [True, False])
def test_commit_manifest_merge_oldest_bin(spark, tmp_path, enabled):
    name = "manifest_bins"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id BIGINT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES ('format-version'='2', 'commit.manifest-merge.enabled'='{str(enabled).lower()}')""")
    try:
        for number in (1, 2):
            spark.sql(f"INSERT INTO {name} VALUES ({number})")
        files = _file_state(path)
        target = sum(m["manifest-length"] for m in _manifests(path))
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('commit.manifest.target-size-bytes'='{target}')")
        spark.sql(f"INSERT INTO {name} VALUES (3)")
        manifests = _manifests(path)
        # The default count threshold protects only the bin containing the newest file.
        assert [(m["added-files-count"], m["existing-files-count"]) for m in manifests] == (
            [(1, 0), (0, 2)] if enabled else [(1, 0)] * 3
        )
        assert files.items() <= _file_state(path).items()
        assert [r.id for r in spark.table(name).orderBy("id").collect()] == [1, 2, 3]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("version", [1, 2, 3])
def test_commit_manifest_merge_across_spec_change(spark, tmp_path, version):
    name = "manifest_merge_specs"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id BIGINT, p STRING) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES ('format-version'='{version}', 'commit.manifest.min-count-to-merge'='2')""")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 'a')")
        spark.sql(f"ALTER TABLE {name} ADD PARTITION FIELD p")
        spark.sql(f"INSERT INTO {name} VALUES (2, 'b')")
        files = _file_state(path)
        spark.sql(f"INSERT INTO {name} VALUES (3, 'c')")
        manifests = _manifests(path)
        assert [(m["partition-spec-id"], m["added-files-count"], m["existing-files-count"]) for m in manifests] == [
            (1, 1, 1),
            (0, 1, 0),
        ]
        assert files.items() <= _file_state(path).items()
        assert [r.id for r in spark.table(name).orderBy("id").collect()] == [1, 2, 3]
        if version == ROW_LINEAGE_VERSION:
            assert _current_row_lineage(path) == {1: (0, 1), 2: (1, 2), 3: (2, 3)}
            # Spark reserves IDs for all live rows in the merged manifest.
            metadata = _find_latest_metadata(path)
            assert metadata["next-row-id"] == 4
            assert _current_snapshot(metadata)["added-rows"] == 2
            spark.sql(f"INSERT INTO {name} VALUES (4, 'd')")
            assert _current_row_lineage(path) == {1: (0, 1), 2: (1, 2), 3: (2, 3), 4: (4, 4)}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_commit_manifest_merge_keeps_only_current_deletions(spark, tmp_path):
    name = "manifest_merge_cow"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id BIGINT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES ('format-version'='2', 'write.update.mode'='copy-on-write',
        'commit.manifest.min-count-to-merge'='2')""")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1), (2)")
        before = _find_latest_metadata(path)
        spark.sql(f"UPDATE {name} SET id=3 WHERE id=1")
        (updated,) = _manifests(path)
        assert (updated["added-files-count"], updated["existing-files-count"], updated["deleted-files-count"]) == (
            1,
            0,
            1,
        )
        assert [r.id for r in spark.table(name).orderBy("id").collect()] == [2, 3]
        spark.sql(f"INSERT INTO {name} VALUES (4)")
        (appended,) = _manifests(path)
        assert (appended["added-files-count"], appended["existing-files-count"], appended["deleted-files-count"]) == (
            1,
            1,
            0,
        )
        assert [r.id for r in spark.table(name).orderBy("id").collect()] == [2, 3, 4]
        historical = spark.read.format("iceberg").option("snapshot-id", before["current-snapshot-id"]).load(str(path))
        assert [r.id for r in historical.orderBy("id").collect()] == [1, 2]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("version", [2, 3])
def test_commit_merges_delete_manifests_separately(spark, tmp_path, version):
    name = "manifest_merge_deletes"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id BIGINT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES ('format-version'='{version}', 'write.delete.mode'='merge-on-read',
        'commit.manifest.min-count-to-merge'='2')""")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1), (2)")
        spark.sql(f"INSERT INTO {name} VALUES (3), (4)")
        spark.sql(f"DELETE FROM {name} WHERE id=1")
        before = _find_latest_metadata(path)
        files = _file_state(path)
        spark.sql(f"DELETE FROM {name} WHERE id=3")
        manifests = _manifests(path)
        assert [(m["content"], m["added-files-count"], m["existing-files-count"]) for m in manifests] == [
            ("data", 1, 1),
            ("deletes", 1, 1),
        ]
        assert files.items() <= _file_state(path).items()
        assert [r.id for r in spark.table(name).orderBy("id").collect()] == [2, 4]
        historical = spark.read.format("iceberg").option("snapshot-id", before["current-snapshot-id"]).load(str(path))
        assert [r.id for r in historical.orderBy("id").collect()] == [2, 3, 4]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("version", [1, 2, 3])
@pytest.mark.parametrize("partitioned", [False, True])
def test_manifest_compaction_preserves_files_history_and_noops(spark, tmp_path, version, partitioned):
    name = "manifest_compaction"
    path = tmp_path / name
    partition = "PARTITIONED BY (p)" if partitioned else ""
    spark.sql(f"""CREATE TABLE {name} (id BIGINT, p STRING) USING iceberg {partition}
        LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ('format-version'='{version}')""")
    try:
        empty = _find_latest_metadata(path)
        assert _rewrite(spark, name) == (0, 0)
        assert _find_latest_metadata(path) == empty
        spark.sql(f"INSERT INTO {name} VALUES (1, 'z'), (2, 'a')")
        single = _find_latest_metadata(path)
        assert len(_manifests(path)) == 1
        assert _rewrite(spark, name) == (0, 0)
        assert _find_latest_metadata(path) == single
        spark.sql(f"INSERT INTO {name} VALUES (3, 'a'), (4, 'z')")
        before = _find_latest_metadata(path)
        files = _file_state(path)
        payloads = _payloads(files)
        old_manifests = _payloads(m["manifest-path"] for m in _manifests(path))
        lineage = _current_row_lineage(path) if version == ROW_LINEAGE_VERSION else None
        expected = spark.table(name).orderBy("id").collect()

        assert _rewrite(spark, name, f", use_caching => {str(partitioned).lower()}") == (2, 1)

        after = _find_latest_metadata(path)
        snapshot = _current_snapshot(after)
        assert after["snapshots"][:-1] == before["snapshots"]
        assert snapshot["parent-snapshot-id"] == before["current-snapshot-id"]
        assert snapshot["summary"]["operation"] == "replace"
        assert snapshot.get("sequence-number", 0) == (before["last-sequence-number"] + 1 if version > 1 else 0)
        assert _file_state(path) == files
        assert _payloads(files) == payloads
        assert _payloads(old_manifests) == old_manifests
        assert len(_manifests(path)) == 1
        assert all(
            entry.status == ManifestEntryStatus.EXISTING
            for entry in _current_manifest_entries(path, ManifestContent.DATA)
        )
        assert spark.table(name).orderBy("id").collect() == expected
        historical = spark.read.format("iceberg").option("snapshot-id", before["current-snapshot-id"]).load(str(path))
        assert historical.orderBy("id").collect() == expected
        if lineage is not None:
            assert _current_row_lineage(path) == lineage
            assert after["next-row-id"] == before["next-row-id"]
            assert snapshot["added-rows"] == 0
        assert _rewrite(spark, name) == (0, 0)
        assert _find_latest_metadata(path) == after
        spark.sql(f"INSERT INTO {name} VALUES (5, 'b')")
        assert [row.id for row in spark.table(name).orderBy("id").collect()] == [1, 2, 3, 4, 5]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_manifest_rewrite_fixed_identity_preserves_metrics_and_data(spark, sql_catalog):
    name = "manifest_fixed_identity"
    identifier = f"default.{name}"
    table = sql_catalog.create_table(
        identifier,
        Schema(NestedField(1, "id", LongType(), required=False), NestedField(2, "p", FixedType(3), required=False)),
        partition_spec=PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "p")),
    )
    path = _local_file_path(table.location())
    try:
        for identifier_value, value in [(1, b"abc"), (2, b"xyz")]:
            table.append(
                pa.table({"id": pa.array([identifier_value], pa.int64()), "p": pa.array([value], pa.binary(3))})
            )
        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'")
        before = spark.table(f"{name}.files").orderBy("file_path").collect()
        payloads = _payloads(row.file_path for row in before)
        assert len(_manifests(path)) == 2
        # First write two manifests in Iceberg's length-prefixed fixed encoding, then
        # compact those manifests. The second rewrite must use the normalized reader.
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('commit.manifest.target-size-bytes'='1')")
        assert _rewrite(spark, name) == (2, 2)
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('commit.manifest.target-size-bytes'='8388608')")
        assert _rewrite(spark, name) == (2, 1)
        assert len(_manifests(path)) == 1
        assert spark.table(f"{name}.files").orderBy("file_path").collect() == before
        assert _payloads(payloads) == payloads
        assert [(row.id, bytes(row.p)) for row in spark.table(name).orderBy("id").collect()] == [
            (1, b"abc"),
            (2, b"xyz"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        sql_catalog.drop_table(identifier)


def test_manifest_rewrite_selects_current_or_explicit_spec(spark, tmp_path):
    name = "manifest_specs"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id BIGINT, p STRING) USING iceberg
        LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ('commit.manifest-merge.enabled'='false')""")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 'a')")
        spark.sql(f"INSERT INTO {name} VALUES (2, 'b')")
        old = _manifests(path)
        spark.sql(f"ALTER TABLE {name} ADD PARTITION FIELD p")
        spark.sql(f"INSERT INTO {name} VALUES (3, 'a')")
        before = _find_latest_metadata(path)
        assert _rewrite(spark, name) == (0, 0)
        assert _find_latest_metadata(path) == before
        retained = [m for m in _manifests(path) if m["manifest-path"] not in {m["manifest-path"] for m in old}]
        files = _file_state(path)
        assert _rewrite(spark, name, ", spec_id => 0") == (2, 1)
        after = _manifests(path)
        assert len(after) == 2
        assert all(m in after for m in retained)
        assert _file_state(path) == files
        assert [row.id for row in spark.table(name).orderBy("id").collect()] == [1, 2, 3]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_manifest_sort_by_selected_spec_preserves_files(spark, tmp_path):
    # Spark 4.1 / Iceberg 1.12.0, with automatic merging disabled to retain both specs.
    name = "manifest_sort_specs"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id BIGINT, p STRING, q INT) USING iceberg PARTITIONED BY (p, q)
        LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES ('format-version'='2', 'commit.manifest-merge.enabled'='false')""")
    try:
        for values in ("(1, 'z', -9)", "(2, 'a', 2)", "(3, 'z', 2)", "(4, 'm', NULL)"):
            spark.sql(f"INSERT INTO {name} VALUES {values}")
        original = _manifests(path)
        spark.sql(f"ALTER TABLE {name} ADD PARTITION FIELD bucket(3, id) AS id_bucket")
        for values in ("(5, 'a', -3)", "(6, 'z', 5)", "(7, 'a', 12)"):
            spark.sql(f"INSERT INTO {name} VALUES {values}")
        files = _file_state(path)
        payloads = _payloads(files)
        artifacts = _payloads((path / "metadata").iterdir())
        with pytest.raises(Exception, match=r"\[id_bucket\].*Spec ID 0"):
            _rewrite(spark, name, ", spec_id => 0, sort_by => array('id_bucket')")
        with pytest.raises(Exception, match=r"\[id, Q\].*Spec ID 1"):
            _rewrite(spark, name, ", sort_by => array('id', 'p', 'Q')")
        assert _payloads((path / "metadata").iterdir()) == artifacts

        assert _rewrite(spark, name, ", sort_by => array('id_bucket', 'id_bucket', 'p')") == (3, 1)
        manifests = _manifests(path)
        assert [m for m in manifests if m["partition-spec-id"] == 0] == original
        (current,) = [m for m in manifests if m["partition-spec-id"] == 1]
        assert current["existing-files-count"] == 3
        assert _file_state(path) == files

        result = spark.sql(f"CALL system.rewrite_manifests('{name}', false, 0, array('q', 'p'))").first()
        assert tuple(result) == (4, 1)
        assert current in _manifests(path)
        entries = _current_manifest_entries(path, ManifestContent.DATA)
        assert all(entry.status == ManifestEntryStatus.EXISTING for entry in entries)
        assert [tuple(e.data_file.partition) for e in entries if e.data_file.spec_id == 0] == [
            ("m", None),
            ("z", -9),
            ("a", 2),
            ("z", 2),
        ]
        assert [tuple(e.data_file.partition) for e in entries if e.data_file.spec_id == 1] == [
            ("a", 12, 0),
            ("a", -3, 2),
            ("z", 5, 2),
        ]
        assert _file_state(path) == files
        assert _payloads(files) == payloads
        assert [row.id for row in spark.table(name).orderBy("id").collect()] == list(range(1, 8))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_manifest_sort_by_spans_schema_changes(spark, tmp_path):
    name = "manifest_sort_schemas"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id BIGINT, q INT, old STRING) USING iceberg PARTITIONED BY (q)
        LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES ('format-version'='2', 'commit.manifest-merge.enabled'='false')""")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 8, 'a'), (2, -2, 'b')")
        spark.sql(f"ALTER TABLE {name} DROP COLUMN old")
        spark.sql(f"ALTER TABLE {name} ALTER COLUMN q TYPE BIGINT")
        spark.sql(f"INSERT INTO {name} VALUES (3, 3), (4, -6)")
        files = _file_state(path)
        assert any(3 in (e.data_file.lower_bounds or {}) for e in _current_manifest_entries(path, ManifestContent.DATA))

        assert _rewrite(spark, name, ", sort_by => array('q')") == (2, 1)
        entries = _current_manifest_entries(path, ManifestContent.DATA)
        assert [e.data_file.partition[0] for e in entries] == [-6, -2, 3, 8]
        assert _file_state(path) == files
        assert [tuple(row) for row in spark.table(name).orderBy("id").collect()] == [(1, 8), (2, -2), (3, 3), (4, -6)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_manifest_sort_by_preserves_legacy_schema_id(spark, sql_catalog):
    name = "manifest_sort_legacy_schema"
    identifier = f"default.{name}"
    table = sql_catalog.create_table(
        identifier,
        Schema(NestedField(1, "p", "int", required=False)),
        partition_spec=PartitionSpec(PartitionField(1, 1000, IdentityTransform(), "p")),
        properties={"format-version": "1"},
    )
    path = _local_file_path(table.location())
    try:
        # PyIceberg writes the schema ID in the schema JSON but omits the optional v1 header.
        table.append(pa.table({"p": pa.array([8], pa.int32())}))
        with table.update_schema() as update:
            update.update_column("p", field_type=LongType())
        table.append(pa.table({"p": pa.array([-6], pa.int64())}))
        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'")
        assert _rewrite(spark, name, ", sort_by => array('p')") == (2, 1)
        (manifest,) = _manifests(path)
        with AvroFile(table.io.new_input(manifest["manifest-path"])) as reader:
            assert int(reader.header.meta["schema-id"]) == table.schema().schema_id
            assert Schema.model_validate_json(reader.header.meta["schema"]) == table.schema()
        entries = _current_manifest_entries(path, ManifestContent.DATA)
        assert [e.data_file.partition[0] for e in entries] == [-6, 8]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        sql_catalog.drop_table(identifier)


def test_manifest_sort_by_rejects_nested_elements_before_cast(spark, tmp_path):
    name = "manifest_sort_nested"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (p STRING, q INT) USING iceberg PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(path))}'""")
    try:
        spark.sql(f"ALTER TABLE {name} ADD PARTITION FIELD q AS `[p]`")
        spark.sql(f"INSERT INTO {name} VALUES ('z', 1)")
        spark.sql(f"INSERT INTO {name} VALUES ('a', 4)")
        artifacts = _payloads((path / "metadata").iterdir())
        with pytest.raises(Exception, match="nested"):
            _rewrite(spark, name, ", sort_by => array(array('p'))")
        assert _payloads((path / "metadata").iterdir()) == artifacts
        assert _rewrite(spark, name, ", sort_by => array('[p]')") == (2, 1)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_manifest_sort_by_orders_data_and_delete_manifests(spark, tmp_path):
    name = "manifest_sort_deletes"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id BIGINT, p STRING, q INT) USING iceberg PARTITIONED BY (p, q)
        LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')""")
    try:
        for values in ("(1, 'z', -9), (11, 'z', -9)", "(2, 'a', 2), (12, 'a', 2)", "(3, 'z', 2), (13, 'z', 2)"):
            spark.sql(f"INSERT INTO {name} VALUES {values}")
        for identifier in (1, 2, 3):
            spark.sql(f"DELETE FROM {name} WHERE id = {identifier}").collect()
        files = _file_state(path)
        assert _rewrite(spark, name, ", sort_by => array('q', 'p')") == (6, 2)
        for content in (ManifestContent.DATA, ManifestContent.DELETES):
            entries = _current_manifest_entries(path, content)
            assert [tuple(e.data_file.partition) for e in entries] == [("z", -9), ("a", 2), ("z", 2)]
        assert _file_state(path) == files
        assert [row.id for row in spark.table(name).orderBy("id").collect()] == [11, 12, 13]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize(
    ("keys", "expected_bounds"),
    [
        ((3, 1, 4, 2), [1, 2, 3, 4]),
        ((2, 1, 1, 1), [1, 1, 2, 2]),
    ],
    ids=["distinct", "skewed"],
)
def test_manifest_sort_by_subset_orders_manifest_ranges(spark, tmp_path, keys, expected_bounds):
    name = "manifest_sort_ranges"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (p INT, q INT) USING iceberg PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(path))}'""")
    try:
        spark.sql(f"ALTER TABLE {name} ADD PARTITION FIELD q AS `a.b``c`")
        for i, key in enumerate(keys, start=1):
            spark.sql(f"INSERT INTO {name} VALUES ({-i}, {key})")
        files = _file_state(path)
        target = sum(m["manifest-length"] for m in _manifests(path)) * 53 // 100
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('commit.manifest.target-size-bytes'='{target}')")
        assert _rewrite(spark, name, ", use_caching => true, sort_by => array('a.b`c')") == (4, 2)
        bounds = [
            int.from_bytes(m["partitions"][1][bound], "little", signed=True)
            for m in _manifests(path)
            for bound in ("lower-bound", "upper-bound")
        ]
        assert bounds == expected_bounds
        assert _file_state(path) == files
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('commit.manifest.target-size-bytes'='8388608')")
        assert _rewrite(spark, name, ", sort_by => NULL") == (2, 1)
        entries = _current_manifest_entries(path, ManifestContent.DATA)
        assert [e.data_file.partition[0] for e in entries] == [-4, -3, -2, -1]
        assert _file_state(path) == files
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize(
    ("sort_by", "error"),
    [
        ("array()", "sort_by must not be empty"),
        ("array('p', NULL)", "null elements"),
        ("'p'", "must be an array"),
        ("array('p DESC')", "not found in current partition spec"),
    ],
)
def test_manifest_sort_by_validates_empty_tables(spark, tmp_path, sort_by, error):
    name = "manifest_sort_empty"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (p INT) USING iceberg PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(path))}'""")
    try:
        artifacts = _payloads((path / "metadata").iterdir())
        with pytest.raises(Exception, match=error):
            _rewrite(spark, name, f", sort_by => {sort_by}")
        assert _rewrite(spark, name, ", sort_by => array('p')") == (0, 0)
        assert _payloads((path / "metadata").iterdir()) == artifacts
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_manifest_rewrite_rolls_large_manifests(spark, tmp_path):
    name = "manifest_rolling"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id BIGINT, p INT) USING iceberg PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(path))}'""")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 4), (2, 1), (3, 3), (4, 2)")
        files = _file_state(path)
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('commit.manifest.target-size-bytes'='1')")
        assert _rewrite(spark, name) == (1, 4)
        assert len(_manifests(path)) == len(files)
        assert _file_state(path) == files
        # Unlike Spark's rewrite action, Sail avoids repeating unchanged manifest groups.
        metadata = _find_latest_metadata(path)
        artifacts = _payloads((path / "metadata").iterdir())
        assert _rewrite(spark, name) == (0, 0)
        assert _find_latest_metadata(path) == metadata
        assert _payloads((path / "metadata").iterdir()) == artifacts
        assert _file_state(path) == files
        # Reset the property and compact again: splitting must not change the underlying files.
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('commit.manifest.target-size-bytes'='8388608')")
        assert _rewrite(spark, name) == (4, 1)
        assert _file_state(path) == files
        entries = _current_manifest_entries(path, ManifestContent.DATA)
        assert [entry.data_file.partition[0] for entry in entries] == [1, 2, 3, 4]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_partitioned_rewrite_plans_from_source_manifest_lengths(spark, tmp_path):
    name = "manifest_source_lengths"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id INT, p INT) USING iceberg PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(path))}'""")
    try:
        for i in range(4):
            spark.sql(f"INSERT INTO {name} VALUES ({i}, 0), ({i}, 1)")
        sources = _manifests(path)
        assert len(sources) == 4
        target = sum(manifest["manifest-length"] for manifest in sources) * 53 // 100
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('commit.manifest.target-size-bytes'='{target}')")
        result = spark.sql(f"CALL system.rewrite_manifests(usE_cAcHiNg => false, tAbLe => '{name}')").first()
        assert tuple(result) == (4, 2)
        assert sorted(manifest["existing-files-count"] for manifest in _manifests(path)) == [4, 4]
        assert sorted(tuple(row) for row in spark.table(name).collect()) == [(i, p) for i in range(4) for p in (0, 1)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_equal_count_rewrite_reclusters_partition_groups(spark, tmp_path):
    name = "manifest_reclustering"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id BIGINT, p INT) USING iceberg PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(path))}'""")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 1), (4, 4)")
        spark.sql(f"INSERT INTO {name} VALUES (2, 2), (3, 3)")
        files = _file_state(path)
        source_snapshot = _find_latest_metadata(path)["current-snapshot-id"]
        source_pair_size = max(manifest["manifest-length"] for manifest in _manifests(path))
        # Calibrate with the same files: EXISTING entries encode explicit lineage and can
        # exceed the original ADDED pair size. Choose an interior target below the measured
        # four-entry output, then restore the original interleaved source groups.
        assert _rewrite(spark, name) == (2, 1)
        combined_size = _manifests(path)[0]["manifest-length"]
        target = (source_pair_size + combined_size) // 2
        spark.sql(f"CALL system.rollback_to_snapshot('{name}', {source_snapshot})")
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('commit.manifest.target-size-bytes'='{target}')")
        assert _rewrite(spark, name) == (2, 2)
        assert max(manifest["manifest-length"] for manifest in _manifests(path)) <= target < combined_size
        entries = _current_manifest_entries(path, ManifestContent.DATA)
        assert [entry.data_file.partition[0] for entry in entries] == [1, 2, 3, 4]
        assert _file_state(path) == files
        metadata = _find_latest_metadata(path)
        artifacts = _payloads((path / "metadata").iterdir())
        assert _rewrite(spark, name) == (0, 0)
        assert _find_latest_metadata(path) == metadata
        assert _payloads((path / "metadata").iterdir()) == artifacts
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('commit.manifest.target-size-bytes'='8388608')")
        assert _rewrite(spark, name) == (2, 1)
        assert _file_state(path) == files
        assert [row.id for row in spark.table(name).orderBy("id").collect()] == [1, 2, 3, 4]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize(
    ("version", "operation"),
    [(2, "delete"), (2, "update"), (3, "delete")],
    ids=["equality-deletes", "position-deletes", "deletion-vectors"],
)
def test_manifest_rewrite_preserves_delete_files_and_visibility(spark, tmp_path, version, operation):
    name = "manifest_deletes"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id BIGINT, value BIGINT) USING iceberg
        LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES (
        'format-version'='{version}', 'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read')""")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 10), (2, 20)")
        spark.sql(f"INSERT INTO {name} VALUES (3, 30), (4, 40)")
        for identifier in (1, 3):
            statement = (
                f"DELETE FROM {name} WHERE id={identifier}"
                if operation == "delete"
                else (f"UPDATE {name} SET value=value+1 WHERE id={identifier}")
            )
            spark.sql(statement).collect()
        expected = spark.table(name).orderBy("id").collect()
        before = _find_latest_metadata(path)
        manifests = _manifests(path)
        files = _file_state(path)
        deletes = _delete_files(path)
        assert len(deletes) >= 2
        payloads = _payloads(files)
        lineage = _current_row_lineage(path) if version == ROW_LINEAGE_VERSION else None
        rewritten = sum(
            len(group)
            for content in ("data", "deletes")
            if len(group := [m for m in manifests if m["content"] == content]) > 1
        )
        assert _rewrite(spark, name) == (rewritten, 2)
        assert _file_state(path) == files
        assert sorted(_delete_files(path), key=lambda file: file["file_path"]) == sorted(
            deletes, key=lambda file: file["file_path"]
        )
        assert _payloads(files) == payloads
        assert spark.table(name).orderBy("id").collect() == expected
        if lineage is not None:
            assert _current_row_lineage(path) == lineage
        historical = spark.read.format("iceberg").option("snapshot-id", before["current-snapshot-id"]).load(str(path))
        assert historical.orderBy("id").collect() == expected
        spark.sql(f"INSERT INTO {name} VALUES (1, 99)")
        assert spark.table(name).where("id = 1 AND value = 99").count() == 1
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize(
    "arguments",
    [
        "",
        "NULL",
        "''",
        "'manifest_args', use_caching => 1",
        "'manifest_args', use_caching => 0L",
        "'manifest_args', use_caching => 1.5",
        "'manifest_args', use_caching => CAST(1 AS DOUBLE)",
        "'manifest_args', use_caching => 1 + 1",
        "'manifest_args', use_caching => CAST(NULL AS INT)",
        "'manifest_args', spec_id => -1",
        "'manifest_args', sort_by => array('id')",
        "'manifest_args', unknown => true",
        "'manifest_args', table => 'manifest_args'",
    ],
)
def test_manifest_rewrite_rejects_invalid_arguments_without_changes(spark, tmp_path, arguments):
    name = "manifest_args"
    path = tmp_path / name
    spark.sql(f"CREATE TABLE {name} (id BIGINT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1)")
        spark.sql(f"INSERT INTO {name} VALUES (2)")
        before = _find_latest_metadata(path)
        artifacts = _payloads((path / "metadata").iterdir())
        with pytest.raises(Exception, match=r"(?i)(argument|parameter|spec|identifier|table)"):
            spark.sql(f"CALL system.rewrite_manifests({arguments})").collect()
        assert _find_latest_metadata(path) == before
        assert _payloads((path / "metadata").iterdir()) == artifacts
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize(
    "argument",
    [
        "true",
        "false",
        "NULL",
        "CAST(NULL AS BOOLEAN)",
        "CAST(1 AS BOOLEAN)",
        "1 = 1",
        "'true'",
    ],
)
def test_manifest_rewrite_accepts_boolean_arguments(spark, tmp_path, argument):
    name = "manifest_boolean_args"
    path = tmp_path / name
    spark.sql(f"CREATE TABLE {name} (id BIGINT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'")
    try:
        before = _find_latest_metadata(path)
        # Explicit casts, Boolean expressions, and untyped NULL are still valid.
        # The numeric spec_id parameter must keep its existing conversion behavior.
        assert _rewrite(spark, name, f", use_caching => {argument}, spec_id => 0") == (0, 0)
        assert _find_latest_metadata(path) == before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_manifest_rewrite_failed_read_does_not_publish_or_stage_files(spark, tmp_path):
    name = "manifest_failed_read"
    path = tmp_path / name
    spark.sql(f"CREATE TABLE {name} (id BIGINT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1)")
        spark.sql(f"INSERT INTO {name} VALUES (2)")
        manifest = _local_file_path(_manifests(path)[-1]["manifest-path"])
        original = manifest.read_bytes()
        manifest.write_bytes(b"not an avro manifest")
        before = _find_latest_metadata(path)
        artifacts = _payloads((path / "metadata").iterdir())
        try:
            with pytest.raises(Exception, match=r"(?i)(avro|manifest|header|magic)"):
                _rewrite(spark, name)
            assert _find_latest_metadata(path) == before
            assert _payloads((path / "metadata").iterdir()) == artifacts
        finally:
            manifest.write_bytes(original)
        assert [row.id for row in spark.table(name).orderBy("id").collect()] == [1, 2]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_manifest_rewrite_preserves_historical_schema_metrics(spark, tmp_path):
    name = "manifest_schema_history"
    path = tmp_path / name
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, old STRING) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 'a')")
        spark.sql(f"INSERT INTO {name} VALUES (2, 'b')")
        old_paths = {manifest["manifest-path"] for manifest in _manifests(path)}
        spark.sql(f"ALTER TABLE {name} DROP COLUMN old")
        spark.sql(f"INSERT INTO {name} VALUES (3)")
        retained = [manifest for manifest in _manifests(path) if manifest["manifest-path"] not in old_paths]
        retained_payloads = _payloads(manifest["manifest-path"] for manifest in retained)
        before = _file_state(path)
        data_payloads = _payloads(before)
        assert any(
            2 in (entry.data_file.lower_bounds or {}) for entry in _current_manifest_entries(path, ManifestContent.DATA)
        )
        assert _rewrite(spark, name) == (2, 1)
        assert all(manifest in _manifests(path) for manifest in retained)
        assert _payloads(retained_payloads) == retained_payloads
        assert _file_state(path) == before
        assert _payloads(before) == data_payloads
        assert [row.id for row in spark.table(name).orderBy("id").collect()] == [1, 2, 3]
        metadata = _find_latest_metadata(path)
        snapshot = _current_snapshot(metadata)
        assert snapshot["summary"]["entries-processed"] == "2"
        manifests = _manifests(path)
        artifacts = _payloads((path / "metadata").iterdir())
        assert _rewrite(spark, name) == (0, 0)
        assert _find_latest_metadata(path) == metadata
        assert _current_snapshot(_find_latest_metadata(path)) == snapshot
        assert _manifests(path) == manifests
        assert _payloads((path / "metadata").iterdir()) == artifacts
        assert _file_state(path) == before
        assert _payloads(before) == data_payloads
        assert [row.id for row in spark.table(name).orderBy("id").collect()] == [1, 2, 3]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_manifest_rewrite_rejects_zero_target_without_changes(spark, tmp_path):
    name = "manifest_zero_target"
    path = tmp_path / name
    spark.sql(f"CREATE TABLE {name} (id BIGINT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1)")
        spark.sql(f"INSERT INTO {name} VALUES (2)")
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('commit.manifest.target-size-bytes'='0')")
        before = _find_latest_metadata(path)
        with pytest.raises(Exception, match="must be positive"):
            _rewrite(spark, name)
        assert _find_latest_metadata(path) == before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_manifest_rewrite_defers_unassigned_v3_lineage(spark, tmp_path):
    name = "manifest_upgrade"
    path = tmp_path / name
    spark.sql(f"CREATE TABLE {name} (id BIGINT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1)")
        spark.sql(f"INSERT INTO {name} VALUES (2)")
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('format-version'='3')")
        before = _find_latest_metadata(path)
        with pytest.raises(Exception, match="requires assigned row lineage"):
            _rewrite(spark, name)
        assert _find_latest_metadata(path) == before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
