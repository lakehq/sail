# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

# Semantic coverage: Apache Iceberg 1.11.0 TestRewriteDataFilesAction
# testBinPackWithV2PositionDeletes, testBinPackWithDVs, testBinPackWithDeleteAllData,
# removeDanglingDVsFromDeleteManifest and testRewriteDataFilesPreservesLineage.
import os
from itertools import pairwise

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyiceberg.avro.file import AvroFile
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.manifest import (
    MANIFEST_ENTRY_SCHEMAS,
    DataFile,
    DataFileContent,
    FileFormat,
    ManifestContent,
    ManifestEntryStatus,
    read_manifest_list,
)
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.typedef import Record
from pyiceberg.types import LongType, NestedField, StringType, StructType

from pysail.testing._dev.spark.steps.iceberg import (
    _current_deletion_vectors,
    _current_manifest_list,
    _current_row_lineage,
    _current_snapshot,
    _find_latest_metadata,
    _pyarrow_input_file,
)
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.iceberg.test_iceberg_equality_delete import (
    _append_equality_delete_snapshot,
    _create_nonfinite_nonkey_equality_delete_table,
)
from pysail.tests._dev.spark.iceberg.utils import WindowsLocalPyArrowFileIO, _current_manifest_entries, _local_file_path

FORMAT_VERSION_WITH_ROW_LINEAGE = 3
FRAGMENTED_DELETE_STRIDE = 2
INTERNAL_METADATA_NAMES = [
    "__sail_file_path",
    "__sail_file_row_index",
    "__sail_iceberg_partition_spec_id",
    "__sail_iceberg_file_metadata",
    "__sail_iceberg_row_position",
]


def _rewrite(spark, name, options=None):
    options = options or {"rewrite-all": "true", "target-file-size-bytes": "1048576"}
    values = ", ".join(f"'{key}', '{value}'" for key, value in options.items())
    return spark.sql(f"CALL system.rewrite_data_files('{name}', options => map({values}))").first()


def _data_entries(path):
    return {entry.data_file.file_path: entry for entry in _current_manifest_entries(path, ManifestContent.DATA)}


def _delete_files(path):
    # PyIceberg's DataFile wrapper does not expose V3 blob offsets or explicit target paths.
    metadata = _find_latest_metadata(path)
    schema = MANIFEST_ENTRY_SCHEMAS[metadata["format-version"]]
    fields = schema.find_field("data_file").field_type.fields
    io = PyArrowFileIO()
    files = []
    for manifest in _current_manifest_list(metadata)["manifests"]:
        if manifest["content"] != "deletes":
            continue
        with AvroFile(_pyarrow_input_file(io, manifest["manifest-path"]), schema) as entries:
            files.extend(
                {field.name: entry[4][index] for index, field in enumerate(fields)}
                for entry in entries
                if entry[0] != ManifestEntryStatus.DELETED
            )
    return files


def _referenced_data_file(file):
    if file.get("referenced_data_file") is not None:
        return file["referenced_data_file"]
    lower = (file.get("lower_bounds") or {}).get(2147483546)
    upper = (file.get("upper_bounds") or {}).get(2147483546)
    if lower is not None and lower == upper:
        return lower.decode()
    return None


def _removed_delete_count(delete_files, selected_files):
    return sum(
        file["content"] == DataFileContent.POSITION_DELETES and _referenced_data_file(file) in selected_files
        for file in delete_files
    )


def _blob_identity(file):
    return (file["file_path"], file["content_offset"], file["content_size_in_bytes"], file["referenced_data_file"])


def _assert_rewrite_commit(path, before, old_files, result, removed_deletes):
    after = _find_latest_metadata(path)
    snapshot = _current_snapshot(after)
    assert after["snapshots"][:-1] == before["snapshots"]
    assert snapshot["parent-snapshot-id"] == before["current-snapshot-id"]
    assert snapshot["sequence-number"] == before["last-sequence-number"] + 1
    assert snapshot["summary"]["operation"] == "replace"
    new_files = _data_entries(path)
    added = new_files.keys() - old_files.keys()
    removed = old_files.keys() - new_files.keys()
    assert result.rewritten_data_files_count == len(removed)
    assert result.added_data_files_count == len(added)
    assert result.rewritten_bytes_count == sum(old_files[name].data_file.file_size_in_bytes for name in removed)
    if removed_deletes == 0:
        assert int(snapshot["summary"]["removed-files-size"]) == result.rewritten_bytes_count
    assert result.failed_data_files_count == 0
    assert result.removed_delete_files_count == removed_deletes
    assert int(snapshot["summary"].get("removed-delete-files", 0)) == removed_deletes
    for name in added:
        # V3 uses the new sequence for null lineage from upgraded files; V2 pins the starting sequence.
        expected_sequence = (
            snapshot["sequence-number"]
            if after["format-version"] == FORMAT_VERSION_WITH_ROW_LINEAGE
            else _current_snapshot(before)["sequence-number"]
        )
        assert new_files[name].sequence_number == expected_sequence
        assert new_files[name].file_sequence_number == snapshot["sequence-number"]
    for name in old_files.keys() & new_files.keys():
        assert new_files[name] == old_files[name]
    assert all(_local_file_path(name).exists() for name in old_files)
    assert after["schemas"] == before["schemas"]
    assert after["last-column-id"] == before["last-column-id"]
    return after


def test_rewrite_preserves_imported_name_mapping(spark, sql_catalog, tmp_path):
    name = "rewrite_imported_names"
    table = sql_catalog.create_table(
        f"default.{name}",
        Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "payload", StructType(NestedField(3, "old", LongType(), required=False)), required=False),
        ),
    )
    imported = tmp_path / "imported.parquet"
    pq.write_table(
        pa.table({"id": [1, 2], "payload": pa.array([{"old": 10}, None], pa.struct([("old", pa.int64())]))}),
        imported,
    )
    table.add_files([imported.as_uri()])
    with table.update_schema() as update:
        update.rename_column("id", "key")
        update.rename_column(("payload", "old"), "value")
    spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{table.location()}'")
    try:
        expected = [{"key": 1, "payload": {"value": 10}}, {"key": 2, "payload": None}]
        assert [row.asDict(recursive=True) for row in spark.table(name).orderBy("key").collect()] == expected

        result = spark.sql(f"CALL system.rewrite_data_files('{name}', options => map('rewrite-all', 'true'))").first()

        assert result.rewritten_data_files_count == 1
        assert [row.asDict(recursive=True) for row in spark.table(name).orderBy("key").collect()] == expected
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        sql_catalog.drop_table(f"default.{name}")


def test_rewrite_preserves_omitted_identity_partition_values(spark, sql_catalog, tmp_path):
    name = "rewrite_identity_values"
    table = sql_catalog.create_table(
        f"default.{name}",
        Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "p", StringType(), required=False),
        ),
        partition_spec=PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "p")),
    )
    imported = tmp_path / "partitioned.parquet"
    pq.write_table(
        pa.Table.from_arrays(
            [pa.array([1, 2])],
            schema=pa.schema(
                [
                    pa.field("id", pa.int64(), metadata={b"PARQUET:field_id": b"1"}),
                ]
            ),
        ),
        imported,
    )
    data_file = DataFile.from_args(
        content=DataFileContent.DATA,
        file_path=imported.as_uri(),
        file_format=FileFormat.PARQUET,
        partition=Record("x"),
        record_count=2,
        file_size_in_bytes=imported.stat().st_size,
        spec_id=table.spec().spec_id,
    )
    with table.transaction() as transaction, transaction.update_snapshot().fast_append() as append:
        append.append_data_file(data_file)
    spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{table.location()}'")
    try:
        expected = [(1, "x"), (2, "x")]
        assert [tuple(row) for row in spark.table(name).select("id", "p").orderBy("id").collect()] == expected

        result = spark.sql(f"CALL system.rewrite_data_files('{name}', options => map('rewrite-all', 'true'))").first()

        assert result.rewritten_data_files_count == 1
        assert [tuple(row) for row in spark.table(name).select("id", "p").orderBy("id").collect()] == expected
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        sql_catalog.drop_table(f"default.{name}")


# Apache Iceberg 1.12.0 TestRewriteDataFilesAction partial progress and failure cases.
@pytest.mark.parametrize("max_failed", [None, 0, 1], ids=["atomic", "strict", "tolerated"])
def test_rewrite_failure_preserves_published_groups_and_live_deletes(spark, tmp_path, max_failed):
    name = "rewrite_progress_failure"
    spark.sql(f"""CREATE TABLE {name} (id INT, p INT) USING iceberg PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(tmp_path))}'
        TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')""")
    try:
        for part in (1, 2, 3):
            spark.sql(f"INSERT INTO {name} VALUES ({part}, {part}), ({part + 10}, {part})")
            spark.sql(f"INSERT INTO {name} VALUES ({part + 20}, {part})")
        spark.sql(f"DELETE FROM {name} WHERE id = 2")
        before = _find_latest_metadata(tmp_path)
        old = _data_entries(tmp_path)
        deletes = _delete_files(tmp_path)
        assert len(deletes) == 1
        middle = {file for file, entry in old.items() if entry.data_file.partition[0] == 2}
        assert len(middle) == 2
        options = {"rewrite-all": "true", "max-concurrent-file-group-rewrites": "1", "remove-dangling-deletes": "true"}
        if max_failed is not None:
            options.update({"partial-progress.enabled": "true", "partial-progress.max-failed-commits": str(max_failed)})
        # With one lane the sorted groups run in partition order. Fail the middle read
        # after the first writer has finished, then restore it for independent readback.
        missing = _local_file_path(min(middle))
        saved = missing.read_bytes()
        missing.unlink()
        try:
            if max_failed == 1:
                result = _rewrite(spark, name, options)
                size = sum(old[file].data_file.file_size_in_bytes for file in old.keys() - middle)
                assert tuple(result) == (4, 2, size, 2, 0)
            else:
                pattern = "1 rewrite commits failed.*maximum allowed failures of 0" if max_failed == 0 else missing.name
                with pytest.raises(Exception, match=pattern):
                    _rewrite(spark, name, options)
        finally:
            missing.write_bytes(saved)

        after = _find_latest_metadata(tmp_path)
        new = _data_entries(tmp_path)
        if max_failed is None:
            assert after == before
            assert new == old
        else:
            snapshots = after["snapshots"][len(before["snapshots"]) :]
            assert len(snapshots) == 2
            assert new.keys() & old.keys() == middle
            assert len(new.keys() - old.keys()) == 2
            for parent, snapshot in pairwise([_current_snapshot(before), *snapshots]):
                assert snapshot["parent-snapshot-id"] == parent["snapshot-id"]
                assert snapshot["summary"]["operation"] == "replace"
                assert snapshot["summary"]["deleted-data-files"] == "2"
                rows = spark.sql(f"SELECT id FROM {name} VERSION AS OF {snapshot['snapshot-id']} ORDER BY id")
                assert [row.id for row in rows.collect()] == [1, 3, 11, 12, 13, 21, 22, 23]
        assert _delete_files(tmp_path) == deletes

        referenced = {_local_file_path(file) for file in old.keys() | new.keys()} | {
            _local_file_path(file["file_path"]) for file in deletes
        }
        abandoned = set(tmp_path.rglob("*.parquet")) - referenced
        if max_failed is None:
            # Every failed task attempt can leave a completed first group for orphan cleanup.
            assert abandoned
            for file in abandoned:
                assert sorted(pq.ParquetFile(file).read()["id"].to_pylist()) == [1, 11, 21]
        for file in referenced | abandoned:
            os.utime(file, (946684800, 946684800))
        removed = spark.sql(f"CALL system.remove_orphan_files('{name}')").collect()
        assert {_local_file_path(row.orphan_file_location) for row in removed} == abandoned
        assert set(tmp_path.rglob("*.parquet")) == referenced
        assert [row.id for row in spark.table(name).orderBy("id").collect()] == [1, 3, 11, 12, 13, 21, 22, 23]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("limit", ["partial-progress.max-commits", "partial-progress.max-failed-commits"])
def test_rewrite_rejects_out_of_range_progress_limits_before_writing(spark, tmp_path, limit):
    name = "rewrite_progress_limit"
    spark.sql(f"""CREATE TABLE {name} (id INT) USING iceberg
        LOCATION '{escape_sql_string_literal(str(tmp_path))}'""")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1), (2)")
        before = _find_latest_metadata(tmp_path)
        files = set(tmp_path.rglob("*.parquet"))
        options = {"rewrite-all": "true", "partial-progress.enabled": "true", limit: str(2**31)}
        with pytest.raises(Exception, match=limit):
            _rewrite(spark, name, options)
        assert _find_latest_metadata(tmp_path) == before
        assert set(tmp_path.rglob("*.parquet")) == files
        options[limit] = str(2**31 - 1)
        assert _rewrite(spark, name, options).rewritten_data_files_count == len(files)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_rewrite_partial_progress_counts_shortfall_from_rounding(spark, tmp_path):
    # Iceberg 1.12.0 compares successful commits with min(groups, max commits).
    # Four groups with a limit of three produce two successful batches and a shortfall of one.
    name = "rewrite_uneven_batches"
    spark.sql(f"""CREATE TABLE {name} (id INT, p INT) USING iceberg PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(tmp_path))}'""")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 1), (2, 2), (3, 3), (4, 4)")
        before = _find_latest_metadata(tmp_path)
        options = {
            "rewrite-all": "true",
            "partial-progress.enabled": "true",
            "partial-progress.max-commits": "3",
            "partial-progress.max-failed-commits": "0",
        }
        with pytest.raises(Exception, match=r"1 rewrite commits failed.*maximum allowed failures of 0"):
            _rewrite(spark, name, options)
        snapshots = _find_latest_metadata(tmp_path)["snapshots"][len(before["snapshots"]) :]
        assert [s["summary"]["deleted-data-files"] for s in snapshots] == ["2", "2"]
        assert spark.table(name).orderBy("id").collect() == [(1, 1), (2, 2), (3, 3), (4, 4)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("version", [2, 3])
def test_rewrite_partial_progress_branch_commits_and_sequences(spark, tmp_path, version):
    name = "rewrite_progress_branch"
    spark.sql(f"""CREATE TABLE {name} (id INT, p INT) USING iceberg PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(tmp_path))}' TBLPROPERTIES ('format-version'='{version}')""")
    try:
        for part in (1, 2, 3):
            for value in (part, part + 10):
                spark.sql(f"INSERT INTO {name} VALUES ({value}, {part})")
        spark.sql(f"ALTER TABLE {name} CREATE BRANCH audit RETAIN 7 DAYS")
        before = _find_latest_metadata(tmp_path)
        old = _data_entries(tmp_path)
        options = {"partial-progress.enabled": "true", "partial-progress.max-commits": "0", "rewrite-all": "true"}
        with pytest.raises(Exception, match=r"partial-progress\.max-commits"):
            _rewrite(spark, f"{name}.branch_audit", options)
        assert _find_latest_metadata(tmp_path) == before
        options.update({"partial-progress.max-commits": "2", "partial-progress.max-failed-commits": "0"})
        result = _rewrite(spark, f"{name}.branch_audit", options)
        assert tuple(result) == (6, 3, sum(entry.data_file.file_size_in_bytes for entry in old.values()), 0, 0)
        after = _find_latest_metadata(tmp_path)
        assert after["current-snapshot-id"] == before["current-snapshot-id"]
        assert _data_entries(tmp_path) == old
        snapshots = after["snapshots"][len(before["snapshots"]) :]
        assert [s["summary"]["deleted-data-files"] for s in snapshots] == ["4", "2"]
        assert after["refs"] == {
            **before["refs"],
            "audit": {**before["refs"]["audit"], "snapshot-id": snapshots[-1]["snapshot-id"]},
        }
        io = WindowsLocalPyArrowFileIO()
        expected = [(1, 1), (2, 2), (3, 3), (11, 1), (12, 2), (13, 3)]
        for parent, snapshot in pairwise([_current_snapshot(before), *snapshots]):
            assert snapshot["parent-snapshot-id"] == parent["snapshot-id"]
            rows = []
            for manifest in read_manifest_list(_pyarrow_input_file(io, snapshot["manifest-list"])):
                for entry in manifest.fetch_manifest_entry(io):
                    file = entry.data_file
                    rows.extend(
                        (row["id"], row["p"])
                        for row in pq.ParquetFile(_local_file_path(file.file_path)).read().to_pylist()
                    )
                    if entry.snapshot_id == snapshot["snapshot-id"]:
                        assert entry.file_sequence_number == snapshot["sequence-number"]
                        assert entry.sequence_number == (
                            snapshot["sequence-number"]
                            if version == FORMAT_VERSION_WITH_ROW_LINEAGE
                            else before["last-sequence-number"]
                        )
            assert sorted(rows) == expected
        assert spark.table(f"{name}.branch_audit").orderBy("id").collect() == expected
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("cleanup_only", [False, True])
def test_rewrite_removes_dangling_equality_delete_only_on_target_branch(spark, sql_catalog, cleanup_only):
    name = "rewrite_dangling"
    table = sql_catalog.create_table(
        f"default.{name}", Schema(NestedField(1, "id", LongType()), NestedField(2, "p", LongType()))
    )
    try:
        global_spec = table.spec()
        with table.update_spec() as update:
            update.add_identity("p")
        table.append(pa.table({"id": [7, 8, 7, 8], "p": [1, 1, 2, 2]}))
        path = _append_equality_delete_snapshot(table, pa.table({"id": [7]}), [1], partition_spec=global_spec)
        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'")
        spark.sql(f"ALTER TABLE {name} CREATE BRANCH audit")
        before = _find_latest_metadata(path)
        deletes = _delete_files(path)
        assert len(deletes) == 1

        def rewrite(part, cleanup):
            return spark.sql(f"""CALL system.rewrite_data_files(
                table => '{name}', branch => 'audit', where => 'p = {part}',
                options => map('rewrite-all', 'true', 'remove-dangling-deletes', '{str(cleanup).lower()}'))""").first()

        # Both entries share a manifest. The first one already keeps the global delete live.
        manifests = _current_manifest_list(before)["manifests"]
        assert [m["added-files-count"] for m in manifests if m["content"] == "data"] == [2]
        assert tuple(rewrite(3, True)) == (0, 0, 0, 0, 0)
        assert _find_latest_metadata(path) == before

        first = rewrite(1, True)
        assert first.rewritten_data_files_count == 1
        assert first.removed_delete_files_count == 0
        expected = [(8, 1), (8, 2)]
        assert spark.table(f"{name}.branch_audit").orderBy("p").collect() == expected
        second = rewrite(2, not cleanup_only)
        assert second.rewritten_data_files_count == 1
        if cleanup_only:
            assert second.removed_delete_files_count == 0
            assert tuple(rewrite(3, True)) == (0, 0, 0, 0, 1)
        else:
            assert second.removed_delete_files_count == 1
        after = _find_latest_metadata(path)
        assert len(after["snapshots"]) == len(before["snapshots"]) + 3
        assert after["current-snapshot-id"] == before["current-snapshot-id"]
        cleanup = after["snapshots"][-1]
        assert cleanup["snapshot-id"] == after["refs"]["audit"]["snapshot-id"]
        assert cleanup["summary"]["operation"] == "replace"
        assert cleanup["summary"]["removed-equality-deletes"] == "1"
        assert cleanup["summary"]["total-delete-files"] == "0"
        assert _delete_files(path) == deletes
        assert spark.table(name).orderBy("p").collect() == expected
        assert spark.table(f"{name}.branch_audit").orderBy("p").collect() == expected
        assert tuple(rewrite(3, True)) == (0, 0, 0, 0, 0)
        assert _find_latest_metadata(path) == after
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        sql_catalog.drop_table(f"default.{name}")


@pytest.mark.parametrize("files_per_group", [1, 2])
def test_rewrite_thresholds_apply_after_group_size_limit(spark, tmp_path, files_per_group):
    name = "rewrite_group_thresholds"
    location = (tmp_path / name).as_uri()
    spark.sql(f"CREATE TABLE {name} (id BIGINT) USING iceberg LOCATION '{location}'")
    try:
        for value in range(6):
            spark.sql(f"INSERT INTO {name} VALUES ({value})")
        files = spark.table(f"{name}.files").select("file_path", "file_size_in_bytes").orderBy("file_path").collect()
        snapshots = spark.table(f"{name}.snapshots").orderBy("snapshot_id").collect()
        group_size = max(row.file_size_in_bytes for row in files) * files_per_group
        statement = (
            f"CALL system.rewrite_data_files('{name}', options => map("
            f"'max-file-group-size-bytes', '{group_size}', "
            "'target-file-size-bytes', '1048576', 'min-input-files', '2'))"
        )
        result = spark.sql(statement).first()
        if files_per_group == 1:
            assert tuple(result) == (0, 0, 0, 0, 0)
            assert tuple(spark.sql(statement).first()) == (0, 0, 0, 0, 0)
            assert spark.table(f"{name}.snapshots").orderBy("snapshot_id").collect() == snapshots
            assert (
                spark.table(f"{name}.files").select("file_path", "file_size_in_bytes").orderBy("file_path").collect()
                == files
            )
        else:
            assert result.rewritten_data_files_count == len(files)
            assert result.added_data_files_count == len(files) // files_per_group
        assert [row.id for row in spark.table(name).orderBy("id").collect()] == list(range(6))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("version", [2, 3], ids=["position-deletes", "deletion-vectors"])
@pytest.mark.parametrize(
    "delete_stride", [FRAGMENTED_DELETE_STRIDE, 1000], ids=["fragmented-fallback", "row-selection"]
)
def test_rewrite_mor_preserves_rows_lineage_history_and_subsequent_dml(spark, tmp_path, version, delete_stride):
    selection_run_limit = 4096
    merge_id = 8192
    subsequent_update_id = 8193
    name = "rewrite_mor_lifecycle"
    path = tmp_path / name
    location = escape_sql_string_literal(str(path))
    spark.sql(f"""CREATE TABLE {name} (id BIGINT, value BIGINT) USING iceberg LOCATION '{location}'
        TBLPROPERTIES ('format-version'='{version}', 'write.delete.mode'='merge-on-read',
                       'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read',
                       'write.parquet.row-group-size-bytes'='16384')""")
    try:
        spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ id AS id, id AS value FROM range(18000)")
        original = _find_latest_metadata(path)
        parquets = [pq.ParquetFile(_local_file_path(file)) for file in _data_entries(path)]
        assert parquets
        assert all(parquet.metadata.num_row_groups > 1 for parquet in parquets)
        # Include the old positions removed by UPDATE/MERGE when checking the selection-run bound.
        if delete_stride == FRAGMENTED_DELETE_STRIDE:
            run_counts = []
            for parquet in parquets:
                deleted = [
                    row["id"] % delete_stride == 0 or row["id"] in (8191, merge_id, 16383)
                    for row in parquet.read(columns=["id"]).to_pylist()
                ]
                run_counts.append(1 + sum(left != right for left, right in pairwise(deleted)))
            assert max(run_counts) > selection_run_limit
        spark.sql(f"UPDATE {name} SET value=-1 WHERE id IN (8191, 16383)").collect()
        spark.sql(f"""MERGE INTO {name} t USING (SELECT {merge_id}L AS id) s ON t.id=s.id
            WHEN MATCHED THEN UPDATE SET value=-2""").collect()
        spark.sql(f"DELETE FROM {name} WHERE id % {delete_stride} = 0").collect()
        expected = [
            (i, -1 if i in (8191, 16383) else -2 if i == merge_id else i) for i in range(18000) if i % delete_stride
        ]
        before = _find_latest_metadata(path)
        schema = spark.table(name).schema
        lineage = _current_row_lineage(path) if version == FORMAT_VERSION_WITH_ROW_LINEAGE else None
        delete_paths = {file["file_path"] for file in _delete_files(path)}
        for _ in range(2):
            old_files = _data_entries(path)
            # Generic multi-file position deletes are retained; explicit target references are pruned.
            removed_deletes = _removed_delete_count(_delete_files(path), old_files)
            result = _rewrite(spark, name)
            before = _assert_rewrite_commit(path, before, old_files, result, removed_deletes)
            assert [tuple(row) for row in spark.table(name).orderBy("id").collect()] == expected
            assert spark.table(name).schema == schema
            assert all(_local_file_path(name).exists() for name in delete_paths)
            if version == FORMAT_VERSION_WITH_ROW_LINEAGE:
                assert _current_row_lineage(path) == lineage
                assert _current_deletion_vectors(path) == {}
                for entry in _data_entries(path).values():
                    parquet = pq.ParquetFile(_local_file_path(entry.data_file.file_path))
                    fields = parquet.schema_arrow
                    assert fields.field("_row_id").metadata[b"PARQUET:field_id"] == b"2147483540"
                    assert fields.field("_last_updated_sequence_number").metadata[b"PARQUET:field_id"] == b"2147483539"
                    physical = parquet.read(columns=["id", "_row_id", "_last_updated_sequence_number"]).to_pylist()
                    assert all(
                        (row["_row_id"], row["_last_updated_sequence_number"]) == lineage[row["id"]] for row in physical
                    )
        historical = spark.read.format("iceberg").option("snapshot-id", original["current-snapshot-id"]).load(str(path))
        assert [tuple(row) for row in historical.orderBy("id").collect()] == [(i, i) for i in range(18000)]
        spark.sql(f"UPDATE {name} SET value=99 WHERE id={subsequent_update_id}").collect()
        expected = [(i, 99 if i == subsequent_update_id else value) for i, value in expected]
        assert [tuple(row) for row in spark.table(name).orderBy("id").collect()] == expected
        if lineage is not None:
            updated = _current_row_lineage(path)
            assert updated[subsequent_update_id] == (
                lineage[subsequent_update_id][0],
                _find_latest_metadata(path)["last-sequence-number"],
            )
            assert {i: pair for i, pair in updated.items() if i != subsequent_update_id} == {
                i: pair for i, pair in lineage.items() if i != subsequent_update_id
            }
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize(("scope", "evolution"), [("shared", "none"), ("global", "reuse"), ("partition", "rename")])
def test_rewrite_applies_equality_deletes_by_id_and_scope(spark, sql_catalog, scope, evolution):
    name = f"rewrite_equality_{scope}"
    table = sql_catalog.create_table(
        f"default.{name}",
        Schema(
            NestedField(1, "id", LongType()), NestedField(2, "key", LongType()), NestedField(3, "part", StringType())
        ),
    )
    original_spec = table.spec()
    try:
        if scope != "shared":
            with table.update_spec() as update:
                update.add_identity("part")
        table.append(pa.table({"id": [1, 2], "key": [7, 8], "part": ["A", "A"]}))
        table.append(pa.table({"id": [3, 4], "key": pa.array([7, None], pa.int64()), "part": ["B", "B"]}))
        if evolution == "rename":
            with table.update_schema() as update:
                update.rename_column("key", "renamed_key")
        elif evolution == "reuse":
            with table.update_schema() as update:
                update.delete_column("key")
            with table.update_schema() as update:
                update.add_column("key", LongType())
        path = _append_equality_delete_snapshot(
            table,
            pa.table({"key": pa.array([7, None], pa.int64())}),
            [2],
            partition=Record("A") if scope == "partition" else None,
            partition_spec=original_spec if scope == "global" else None,
        )
        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'")
        expected_ids = [2, 3, 4] if scope == "partition" else [2]
        before = _find_latest_metadata(path)
        old_files = _data_entries(path)
        old_deletes = _current_manifest_entries(path, ManifestContent.DELETES)
        schema = spark.table(name).schema
        result = _rewrite(spark, name)
        _assert_rewrite_commit(path, before, old_files, result, 0)
        assert [row.id for row in spark.table(name).orderBy("id").collect()] == expected_ids
        assert spark.table(name).schema == schema
        assert _current_manifest_entries(path, ManifestContent.DELETES) == old_deletes
        key = "renamed_key" if evolution == "rename" else "key"
        expected_keys = [8, 7, None] if scope == "partition" else [None] if evolution == "reuse" else [8]
        assert [row[0] for row in spark.table(name).orderBy("id").select(key).collect()] == expected_keys
        for entry in _data_entries(path).values():
            assert set(pq.ParquetFile(_local_file_path(entry.data_file.file_path)).schema_arrow.names) == set(
                schema.names
            )
        # Retained equality deletes must not remove newly inserted rows with the same key.
        spark.sql(f"INSERT INTO {name} (id, {key}, part) VALUES (5, 7, 'A')")
        assert [row.id for row in spark.table(name).orderBy("id").collect()] == [*expected_ids, 5]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        sql_catalog.drop_table(f"default.{name}")


@pytest.mark.parametrize("version", [2, 3])
@pytest.mark.parametrize("partial", ["false", "true"])
def test_rewrite_all_deleted_file_commits_removal_and_then_is_noop(spark, tmp_path, version, partial):
    name = "rewrite_empty_survivors"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id BIGINT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES ('format-version'='{version}', 'write.delete.mode'='merge-on-read')""")
    try:
        spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ id * 2 FROM range(10)")
        original = _find_latest_metadata(path)
        spark.sql(f"DELETE FROM {name} WHERE id % 2 = 0").collect()
        old_files = _data_entries(path)
        assert old_files
        before = _find_latest_metadata(path)
        removed = _removed_delete_count(_delete_files(path), old_files)
        assert removed == 1
        options = {"rewrite-all": "true", "partial-progress.enabled": partial}
        result = _rewrite(spark, name, options)
        after = _assert_rewrite_commit(path, before, old_files, result, removed)
        assert result.added_data_files_count == 0
        assert _data_entries(path) == {}
        assert spark.table(name).collect() == []
        assert tuple(_rewrite(spark, name, options)) == (0, 0, 0, 0, 0)
        assert _find_latest_metadata(path) == after
        historical = spark.read.format("iceberg").option("snapshot-id", original["current-snapshot-id"]).load(str(path))
        assert [row.id for row in historical.orderBy("id").collect()] == list(range(0, 20, 2))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("cleanup", ["false", "true"])
def test_rewrite_selected_files_preserves_shared_puffin_siblings(spark, tmp_path, cleanup):
    name = "rewrite_shared_puffin"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id BIGINT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES ('format-version'='3', 'write.delete.mode'='merge-on-read')""")
    try:
        starts = []
        total = 0
        # More input files than writer partitions guarantees a shared Puffin object.
        for size in range(1, 10):
            starts.append(total)
            end = total + size * 100
            spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ id FROM range({total}, {end})")
            total = end
        spark.sql(f"DELETE FROM {name} WHERE id IN ({','.join(map(str, starts))})").collect()
        before = _find_latest_metadata(path)
        old_files = _data_entries(path)
        deletes = _delete_files(path)
        blobs = [_blob_identity(file) for file in deletes]
        # An undersized singleton is not rewrite-eligible, even with min-input-files=1.
        for cutoff in sorted({entry.data_file.file_size_in_bytes for entry in old_files.values()}):
            selected = {name for name, entry in old_files.items() if entry.data_file.file_size_in_bytes < cutoff}
            selected_puffins = {file for file, _, _, target in blobs if target in selected}
            untouched_puffins = {file for file, _, _, target in blobs if target not in selected}
            if len(selected) > 1 and selected < old_files.keys() and selected_puffins & untouched_puffins:
                break
        else:
            pytest.fail("No size cutoff selects at least two files while retaining an untouched shared-Puffin sibling")
        assert len(selected) > 1
        assert selected < old_files.keys()
        assert selected_puffins & untouched_puffins
        payloads = {file: _local_file_path(file).read_bytes() for file, _, _, _ in blobs}
        lineage = _current_row_lineage(path)
        result = _rewrite(
            spark,
            name,
            {
                "min-file-size-bytes": str(cutoff),
                "target-file-size-bytes": str(cutoff + 1),
                "max-file-size-bytes": str(cutoff * 10),
                "remove-dangling-deletes": cleanup,
                "min-input-files": "1",
            },
        )
        _assert_rewrite_commit(path, before, old_files, result, sum(target in selected for _, _, _, target in blobs))
        assert old_files.keys() - _data_entries(path).keys() == selected
        retained = _delete_files(path)
        assert {_blob_identity(file) for file in retained} == {blob for blob in blobs if blob[3] not in selected}
        assert all(_local_file_path(file).read_bytes() == payload for file, payload in payloads.items())
        assert _current_row_lineage(path) == lineage
        assert [row.id for row in spark.table(name).orderBy("id").collect()] == [
            i for i in range(total) if i not in starts
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("with_deletes", [False, True])
def test_rewrite_after_v3_upgrade_assigns_lineage_with_new_commit_sequence(spark, tmp_path, with_deletes):
    deleted_id = 3
    updated_id = 2
    name = "rewrite_upgrade"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id BIGINT, value BIGINT) USING iceberg
        LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES (
          'format-version'='2', 'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read')""")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 10), (2, 20)")
        spark.sql(f"INSERT INTO {name} VALUES (3, 30), (4, 40)")
        legacy = _find_latest_metadata(path)
        if with_deletes:
            spark.sql(f"DELETE FROM {name} WHERE id % {deleted_id} = 0").collect()
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('format-version'='3')")
        before = _find_latest_metadata(path)
        assert before["next-row-id"] == 0
        expected = [(i, i * 10) for i in range(1, 5) if not with_deletes or i != deleted_id]
        old_files = _data_entries(path)
        removed = _removed_delete_count(_delete_files(path), old_files)
        result = _rewrite(spark, name)
        deletes = _delete_files(path)
        # V2 position files without explicit target references remain live but cannot match new paths.
        after = _assert_rewrite_commit(path, before, old_files, result, removed)
        assert all(file["file_format"] == "PARQUET" for file in deletes)
        lineage = _current_row_lineage(path)
        assert set(lineage) == {i for i, _ in expected}
        assert {row_id for row_id, _ in lineage.values()} == set(range(len(expected)))
        assert {sequence for _, sequence in lineage.values()} == {after["last-sequence-number"]}
        for entry in _data_entries(path).values():
            physical = pq.ParquetFile(_local_file_path(entry.data_file.file_path)).read().to_pylist()
            assert all(row["_row_id"] is None and row["_last_updated_sequence_number"] is None for row in physical)
        # A second rewrite materializes the inherited values; it must not assign them again.
        _rewrite(spark, name)
        assert _current_row_lineage(path) == lineage
        spark.sql(f"UPDATE {name} SET value=99 WHERE id={updated_id}").collect()
        current = _current_row_lineage(path)
        assert current[updated_id] == (lineage[updated_id][0], _find_latest_metadata(path)["last-sequence-number"])
        assert [tuple(row) for row in spark.table(name).orderBy("id").collect()] == [
            (i, 99 if i == updated_id else value) for i, value in expected
        ]
        history = spark.read.format("iceberg").option("snapshot-id", legacy["current-snapshot-id"]).load(str(path))
        assert [tuple(row) for row in history.orderBy("id").collect()] == [(i, i * 10) for i in range(1, 5)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("nested", [False, True], ids=["scalar-key", "dropped-nested-key"])
def test_partial_rewrite_respects_shared_global_equality_delete_sequences(spark, sql_catalog, nested):
    older_batch_count = 2
    name = "rewrite_partial_equality"
    key_field = (
        NestedField(2, "payload", StructType(NestedField(3, "key", LongType()), NestedField(4, "kept", LongType())))
        if nested
        else NestedField(2, "key", LongType())
    )
    table = sql_catalog.create_table(
        f"default.{name}",
        Schema(NestedField(1, "id", LongType()), key_field, NestedField(5, "part", StringType())),
    )
    path = _local_file_path(table.location())
    global_spec = table.spec()
    equality_id = table.schema().find_field("payload.key" if nested else "key").field_id
    payload_id = table.schema().find_field("payload").field_id if nested else None
    payload_type = pa.struct([("key", pa.int64()), ("kept", pa.int64())])
    arrow_schema = pa.schema(
        [
            ("id", pa.int64()),
            ("payload", payload_type) if nested else ("key", pa.int64()),
            ("part", pa.string()),
        ]
    )
    try:
        with table.update_spec() as update:
            update.add_identity("part")
        batches = [
            ([1, 2, 3], [7, 8, None], "A"),
            (list(range(1000, 1060)), [7 if i % 3 == 0 else None if i % 3 == 1 else 8 for i in range(60)], "B"),
            ([101, 102], [7, None], "A"),
            ([201, 202], [7, None], "A"),
        ]
        expected = []
        sequences = []
        for batch_index, (ids, keys, part) in enumerate(batches):
            rows = []
            for row_id, key in zip(ids, keys, strict=True):
                row = {"id": row_id, "part": part}
                row.update(
                    {"payload": None if key is None else {"key": key, "kept": row_id * 10}} if nested else {"key": key}
                )
                rows.append(row)
                # The delete applies only to the two older files, including the untouched partition.
                if batch_index >= older_batch_count or key not in (7, None):
                    expected.append(
                        {**row, "payload": None if key is None else {"kept": row_id * 10}} if nested else row
                    )
            table.append(pa.Table.from_pylist(rows, schema=arrow_schema))
            sequences.append(_current_snapshot(_find_latest_metadata(path))["sequence-number"])
        if nested:
            with table.update_schema() as update:
                update.delete_column(("payload", "key"))
            delete_type = pa.struct(
                [pa.field("key", pa.int64(), metadata={b"PARQUET:field_id": str(equality_id).encode()})]
            )
            delete_rows = pa.Table.from_arrays(
                [pa.array([{"key": 7}, None], type=delete_type)],
                schema=pa.schema(
                    [pa.field("payload", delete_type, metadata={b"PARQUET:field_id": str(payload_id).encode()})]
                ),
            )
        else:
            delete_rows = pa.table({"key": pa.array([7, None], pa.int64())})
        _append_equality_delete_snapshot(
            table,
            delete_rows,
            [equality_id],
            partition_spec=global_spec,
            data_sequence_number=sequences[older_batch_count],
            assign_root_ids=not nested,
        )
        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'")
        old_files = _data_entries(path)
        assert sorted(entry.sequence_number for entry in old_files.values()) == sequences
        assert sequences[0] < sequences[1] < sequences[2] < sequences[3]
        untouched = {file for file, entry in old_files.items() if entry.data_file.partition[0] == "B"}
        assert len(untouched) == 1
        selected = old_files.keys() - untouched
        cutoff = min(old_files[file].data_file.file_size_in_bytes for file in untouched)
        assert all(old_files[file].data_file.file_size_in_bytes < cutoff for file in selected)
        old_deletes = _current_manifest_entries(path, ManifestContent.DELETES)
        assert len(old_deletes) == 1
        assert old_deletes[0].sequence_number == sequences[older_batch_count]
        before = _find_latest_metadata(path)
        schema = spark.table(name).schema
        expected.sort(key=lambda row: row["id"])
        assert [row.asDict(recursive=True) for row in spark.table(name).orderBy("id").collect()] == expected
        result = _rewrite(
            spark,
            name,
            {
                "min-file-size-bytes": str(cutoff),
                "target-file-size-bytes": str(cutoff + 1),
                "max-file-size-bytes": str(cutoff * 10),
                "min-input-files": "2",
            },
        )
        after = _assert_rewrite_commit(path, before, old_files, result, 0)
        assert old_files.keys() - _data_entries(path).keys() == selected
        assert _current_manifest_entries(path, ManifestContent.DELETES) == old_deletes
        assert spark.table(name).schema == schema
        assert [row.asDict(recursive=True) for row in spark.table(name).orderBy("id").collect()] == expected
        if nested:
            for file in _data_entries(path).keys() - untouched:
                physical_schema = pq.ParquetFile(_local_file_path(file)).schema_arrow
                assert physical_schema.field("payload").type.get_field_index("key") == -1
        # A subsequent rewrite applies the retained global delete to the formerly untouched old file,
        # without deleting matching keys from equal/newer-sequence data already compacted.
        files = _data_entries(path)
        result = _rewrite(spark, name)
        _assert_rewrite_commit(path, after, files, result, 0)
        assert _current_manifest_entries(path, ManifestContent.DELETES) == old_deletes
        assert [row.asDict(recursive=True) for row in spark.table(name).orderBy("id").collect()] == expected
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        sql_catalog.drop_table(f"default.{name}")


@pytest.mark.parametrize("fail_group", [False, True])
def test_partial_progress_preserves_row_ids_across_first_v3_rewrite(spark, tmp_path, fail_group):
    name = "rewrite_progress_upgrade"
    spark.sql(f"""CREATE TABLE {name} (id INT, p INT) USING iceberg PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(tmp_path))}' TBLPROPERTIES ('format-version'='2')""")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 1), (2, 2), (3, 3)")
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('format-version'='3')")
        options = {
            "rewrite-all": "true",
            "partial-progress.enabled": "true",
            "partial-progress.max-failed-commits": "0",
        }
        before = _find_latest_metadata(tmp_path)
        data = _local_file_path(next(iter(_data_entries(tmp_path))))
        if fail_group:
            saved = data.read_bytes()
            data.unlink()
        try:
            result = _rewrite(spark, name, options)
        finally:
            if fail_group:
                data.write_bytes(saved)
        assert result.failed_data_files_count == int(fail_group)
        assert result.rewritten_data_files_count == 3 - int(fail_group)
        first = _find_latest_metadata(tmp_path)
        lineage = _current_row_lineage(tmp_path)
        # The first v3 commit assigns row IDs even to files that it does not replace.
        # Groups planned without IDs must publish together to avoid reassigning them.
        assert {row_id for row_id, _ in lineage.values()} == {0, 1, 2}
        assert len(first["snapshots"]) == len(before["snapshots"]) + 1
        _rewrite(spark, name, options)
        assert len(_find_latest_metadata(tmp_path)["snapshots"]) == len(first["snapshots"]) + len(lineage)
        assert _current_row_lineage(tmp_path) == lineage
        assert spark.table(name).orderBy("id").collect() == [(1, 1), (2, 2), (3, 3)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_first_v3_partial_rewrite_assigns_untouched_legacy_lineage_then_preserves_it(spark, tmp_path):
    selected_row_count = 6
    name = "rewrite_partial_upgrade"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id BIGINT, value BIGINT, part STRING) USING iceberg PARTITIONED BY (part)
        LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES (
          'format-version'='2', 'write.update.mode'='merge-on-read')""")
    try:
        for start, end, part in [(0, 3, "A"), (3, selected_row_count, "A"), (selected_row_count, 106, "B")]:
            spark.sql(
                f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ id AS id, id AS value, '{part}' AS part FROM range({start}, {end})"
            )
        legacy = _find_latest_metadata(path)
        old_files = _data_entries(path)
        selected = {file for file, entry in old_files.items() if entry.data_file.partition[0] == "A"}
        untouched = old_files.keys() - selected
        assert len(selected) == 2
        assert len(untouched) == 1
        untouched_sequence = old_files[next(iter(untouched))].sequence_number
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('format-version'='3')")
        before = _find_latest_metadata(path)
        assert before["current-snapshot-id"] == legacy["current-snapshot-id"]
        assert before["next-row-id"] == 0
        result = _rewrite(spark, name, {"min-input-files": "2", "target-file-size-bytes": "1048576"})
        after = _assert_rewrite_commit(path, before, old_files, result, 0)
        assert old_files.keys() - _data_entries(path).keys() == selected
        lineage = _current_row_lineage(path)
        assert set(lineage) == set(range(106))
        assert {row_id for row_id, _ in lineage.values()} == set(range(106))
        assert {sequence for row_id, (_, sequence) in lineage.items() if row_id < selected_row_count} == {
            after["last-sequence-number"]
        }
        assert {sequence for row_id, (_, sequence) in lineage.items() if row_id >= selected_row_count} == {
            untouched_sequence
        }
        for file in untouched:
            assert "_row_id" not in pq.ParquetFile(_local_file_path(file)).schema_arrow.names
        expected = [(i, i, "A" if i < selected_row_count else "B") for i in range(106)]
        assert [tuple(row) for row in spark.table(name).orderBy("id").collect()] == expected
        files = _data_entries(path)
        result = _rewrite(spark, name)
        _assert_rewrite_commit(path, after, files, result, 0)
        assert _current_row_lineage(path) == lineage
        spark.sql(f"UPDATE {name} SET value=value+1000 WHERE id IN (2, 8)").collect()
        updated = _current_row_lineage(path)
        sequence = _find_latest_metadata(path)["last-sequence-number"]
        assert updated == {
            row_id: (pair[0], sequence) if row_id in (2, 8) else pair for row_id, pair in lineage.items()
        }
        assert [tuple(row) for row in spark.table(name).orderBy("id").collect()] == [
            (i, value + 1000 if i in (2, 8) else value, part) for i, value, part in expected
        ]
        history = spark.read.format("iceberg").option("snapshot-id", legacy["current-snapshot-id"]).load(str(path))
        assert [tuple(row) for row in history.orderBy("id").collect()] == expected
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("version", [2, 3])
@pytest.mark.parametrize("column", INTERNAL_METADATA_NAMES)
@pytest.mark.parametrize("with_deletes", [False, True], ids=["no-deletes", "mor-deletes"])
def test_rewrite_preserves_columns_named_like_internal_dml_metadata(spark, tmp_path, version, column, with_deletes):
    name = "rewrite_user_metadata_names"
    path = tmp_path / name
    write_column = "value" if with_deletes else column
    spark.sql(f"""CREATE TABLE {name} (id BIGINT, {write_column} STRING) USING iceberg
        LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES (
            'format-version'='{version}', 'write.delete.mode'='merge-on-read')""")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 'a'), (2, 'b')")
        if with_deletes:
            # DML reserves these names; compaction of an evolved schema must not.
            spark.sql(f"DELETE FROM {name} WHERE id = 1").collect()
            spark.sql(f"ALTER TABLE {name} RENAME COLUMN value TO {column}")
        expected = [(2, "b")] if with_deletes else [(1, "a"), (2, "b")]
        schema = spark.table(name).schema
        assert schema.names == ["id", column]
        assert [tuple(row) for row in spark.table(name).orderBy("id").collect()] == expected
        lineage = _current_row_lineage(path) if version == FORMAT_VERSION_WITH_ROW_LINEAGE else None
        before = _find_latest_metadata(path)
        files = _data_entries(path)
        deletes = _delete_files(path)
        assert bool(deletes) == with_deletes
        result = _rewrite(spark, name)
        _assert_rewrite_commit(path, before, files, result, _removed_delete_count(deletes, files))
        assert spark.table(name).schema == schema
        assert [tuple(row) for row in spark.table(name).orderBy("id").collect()] == expected
        if lineage is not None:
            assert _current_row_lineage(path) == lineage
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_rewrite_equality_deletes_preserves_user_metadata_names(spark, sql_catalog):
    name = "rewrite_equality_metadata_names"
    identifier = f"default.{name}"
    table = sql_catalog.create_table(
        identifier,
        Schema(
            NestedField(1, "id", LongType()),
            NestedField(2, "key", LongType()),
            *(NestedField(index, column, LongType()) for index, column in enumerate(INTERNAL_METADATA_NAMES[1:], 3)),
        ),
    )
    try:
        table.append(
            pa.table({"id": [1, 2], "key": [7, 8], **{column: [10, 20] for column in INTERNAL_METADATA_NAMES[1:]}})
        )
        with table.update_schema() as update:
            update.rename_column("key", INTERNAL_METADATA_NAMES[0])
        path = _append_equality_delete_snapshot(table, pa.table({"key": [7]}), [2])
        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'")
        schema = spark.table(name).schema
        assert schema.names == ["id", *INTERNAL_METADATA_NAMES]
        expected = [(2, 8, 20, 20, 20, 20)]
        assert [tuple(row) for row in spark.table(name).collect()] == expected
        before = _find_latest_metadata(path)
        files = _data_entries(path)
        result = _rewrite(spark, name)
        _assert_rewrite_commit(path, before, files, result, 0)
        assert spark.table(name).schema == schema
        assert [tuple(row) for row in spark.table(name).collect()] == expected
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        sql_catalog.drop_table(identifier)


@pytest.mark.parametrize("value", [float("inf"), -float("inf")], ids=["positive-infinity", "negative-infinity"])
@pytest.mark.parametrize("with_bounds", [False, True], ids=["no-bounds", "with-bounds"])
def test_rewrite_equality_deletes_with_nonfinite_nonkey_bounds(spark, sql_catalog, value, with_bounds):
    name = "rewrite_equality_extra_bounds"
    identifier = f"default.{name}"
    try:
        path = _create_nonfinite_nonkey_equality_delete_table(sql_catalog, identifier, value, with_bounds=with_bounds)
        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'")
        schema = spark.table(name).schema
        assert [tuple(row) for row in spark.table(name).collect()] == [(2, 8, 1.0)]
        before = _find_latest_metadata(path)
        files = _data_entries(path)
        result = _rewrite(spark, name)
        _assert_rewrite_commit(path, before, files, result, 0)
        assert spark.table(name).schema == schema
        assert [tuple(row) for row in spark.table(name).collect()] == [(2, 8, 1.0)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        sql_catalog.drop_table(identifier)


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/test/java/org/apache/iceberg/actions/TestBinPackRewriteFilePlanner.java#L475-L496
@pytest.mark.parametrize("deleted", [2, 3])
def test_rewrite_default_delete_ratio(spark, tmp_path, deleted):
    table = "rewrite_delete_ratio"
    location = escape_sql_string_literal(str(tmp_path))
    spark.sql(f"""CREATE TABLE {table} (id BIGINT) USING iceberg LOCATION '{location}'
        TBLPROPERTIES ('format-version'='3', 'write.delete.mode'='merge-on-read')""")
    try:
        spark.sql(f"INSERT INTO {table} SELECT /*+ COALESCE(1) */ id FROM range(10)")
        spark.sql(f"DELETE FROM {table} WHERE id < {deleted}")
        before = _find_latest_metadata(tmp_path)
        result = spark.sql(f"CALL system.rewrite_data_files('{table}')").first()
        assert result.rewritten_data_files_count == int(deleted == 3)
        after = _find_latest_metadata(tmp_path)
        assert (after["current-snapshot-id"] != before["current-snapshot-id"]) == (deleted == 3)
        assert spark.table(table).orderBy("id").collect() == [(i,) for i in range(deleted, 10)]
        assert spark.sql(f"CALL system.rewrite_data_files('{table}')").collect() == [(0, 0, 0, 0, 0)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetEnd


# Apache Iceberg 1.12.0 TestRewriteDataFilesProcedure branch isolation and
# TestRewriteDataFilesAction bin-pack output specs, combined with a branch-only delete.
@pytest.mark.parametrize(
    ("version", "spec_id", "suffix", "branch_argument"),
    [
        (2, 0, "", "branch => 'audit',"),
        (2, 1, "", "branch => 'audit',"),
        (3, 1, "", "branch => 'audit',"),
        (2, 1, ".branch_audit", ""),
        (2, 0, ".branch_sibling", "branch => 'audit',"),
    ],
)
def test_rewrite_branch_with_historical_output_spec(spark, tmp_path, version, spec_id, suffix, branch_argument):
    name = "rewrite_branch"
    spark.sql(f"""CREATE TABLE {name} (id INT, p INT) USING iceberg
        LOCATION '{escape_sql_string_literal(str(tmp_path))}'
        TBLPROPERTIES ('format-version'='{version}', 'write.delete.mode'='merge-on-read')""")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 5), (2, 6), (3, 5)")
        spark.sql(f"ALTER TABLE {name} CREATE BRANCH audit RETAIN 7 DAYS")
        spark.sql(f"ALTER TABLE {name} CREATE BRANCH sibling")
        spark.sql(f"DELETE FROM {name}.branch_audit WHERE id = 3")
        spark.sql(f"INSERT INTO {name}.branch_audit VALUES (4, 5)")
        spark.sql(f"ALTER TABLE {name} ADD PARTITION FIELD p")
        spark.sql(f"ALTER TABLE {name} ADD PARTITION FIELD bucket(2, id) AS id_bucket")
        spark.sql(f"INSERT INTO {name}.branch_audit VALUES (10, 7)")
        spark.sql(f"INSERT INTO {name} VALUES (5, 8)")
        before = _find_latest_metadata(tmp_path)
        before_main_lineage = _current_row_lineage(tmp_path) if version == FORMAT_VERSION_WITH_ROW_LINEAGE else None
        audit = before["refs"]["audit"]
        parent = next(s for s in before["snapshots"] if s["snapshot-id"] == audit["snapshot-id"])
        expected = [(1, 5), (2, 6), (4, 5), (10, 7)]
        assert spark.table(f"{name}.branch_audit").orderBy("id").collect() == expected

        result = spark.sql(f"""CALL system.rewrite_data_files(
            table => '{name}{suffix}', {branch_argument} where => 'id < 10',
            options => map('rewrite-all', 'true', 'output-spec-id', '{spec_id}'))""").first()

        after = _find_latest_metadata(tmp_path)
        assert after["snapshots"][:-1] == before["snapshots"]
        snapshot = after["snapshots"][-1]
        assert snapshot["parent-snapshot-id"] == parent["snapshot-id"]
        assert snapshot["summary"]["operation"] == "replace"
        assert snapshot["sequence-number"] == before["last-sequence-number"] + 1
        assert after["refs"] == {**before["refs"], "audit": {**audit, "snapshot-id": snapshot["snapshot-id"]}}
        for key in ("snapshot-log", "current-snapshot-id", "default-spec-id", "partition-specs"):
            assert after[key] == before[key]

        io = WindowsLocalPyArrowFileIO()
        entries = [
            entry
            for manifest in read_manifest_list(_pyarrow_input_file(io, snapshot["manifest-list"]))
            if manifest.content == ManifestContent.DATA
            for entry in manifest.fetch_manifest_entry(io)
        ]
        added = [e for e in entries if e.snapshot_id == snapshot["snapshot-id"]]
        retained = [e for e in entries if e.snapshot_id != snapshot["snapshot-id"]]
        assert [entry.data_file.spec_id for entry in retained] == [before["default-spec-id"]]
        assert result.rewritten_data_files_count == 2
        assert result.added_data_files_count == len(added) == (2 if spec_id else 1)
        physical_rows = []
        physical_lineage = {}
        columns = (
            ["id", "p", "_row_id", "_last_updated_sequence_number"]
            if version == FORMAT_VERSION_WITH_ROW_LINEAGE
            else ["id", "p"]
        )
        for entry in added:
            assert entry.sequence_number == (parent if version == 2 else snapshot)["sequence-number"]
            assert entry.file_sequence_number == snapshot["sequence-number"]
            file = entry.data_file
            assert file.spec_id == spec_id
            for row in pq.ParquetFile(_local_file_path(file.file_path)).read(columns=columns).to_pylist():
                assert tuple(file.partition) == ((row["p"],) if spec_id else ())
                physical_rows.append((row["id"], row["p"]))
                if version == FORMAT_VERSION_WITH_ROW_LINEAGE:
                    physical_lineage[row["id"]] = (row["_row_id"], row["_last_updated_sequence_number"])
        assert sorted(physical_rows) == expected[:-1]
        if before_main_lineage is not None:
            assert physical_lineage == {1: (0, 1), 2: (1, 1), 4: (3, 3)}
            assert _current_row_lineage(tmp_path) == before_main_lineage
        assert spark.table(f"{name}.branch_audit").orderBy("id").collect() == expected
        original = [(1, 5), (2, 6), (3, 5)]
        assert spark.table(f"{name}.branch_sibling").orderBy("id").collect() == original
        assert spark.table(name).orderBy("id").collect() == [*original, (5, 8)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_rewrite_groups_historical_specs_before_applying_threshold(spark, tmp_path):
    name = "rewrite_historical_groups"
    spark.sql(
        f"CREATE TABLE {name} (id INT, p INT) USING iceberg LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
    )
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 2)")
        spark.sql(f"ALTER TABLE {name} CREATE BRANCH audit")
        spark.sql(f"ALTER TABLE {name} ADD PARTITION FIELD p")
        spark.sql(f"INSERT INTO {name}.branch_audit VALUES (2, 2), (3, 3), (4, 4), (5, 5)")
        spark.sql(f"ALTER TABLE {name} ADD PARTITION FIELD bucket(2, id) AS id_bucket")
        spark.sql(f"INSERT INTO {name}.branch_audit VALUES (6, 6)")
        before = _find_latest_metadata(tmp_path)

        # Five small files from historical specs qualify together. The current partition stays separate.
        result = spark.sql(f"""CALL system.rewrite_data_files(
            table => '{name}', branch => 'audit', options => map('output-spec-id', '1'))""").first()

        assert result.rewritten_data_files_count == 5
        files = spark.sql(
            f"SELECT spec_id, partition.p, record_count FROM {name}.files VERSION AS OF 'audit'"
        ).collect()
        assert sorted(files) == [(1, 2, 2), (1, 3, 1), (1, 4, 1), (1, 5, 1), (2, 6, 1)]
        expected = [(1, 2), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6)]
        assert spark.table(f"{name}.branch_audit").orderBy("id").collect() == expected
        assert _find_latest_metadata(tmp_path)["refs"]["main"] == before["refs"]["main"]
        assert spark.table(name).collect() == [(1, 2)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_rewrite_data_files_where_partition_and_metrics_pruning(spark, tmp_path):
    table = "rewrite_where_partitioned"
    path = tmp_path / table
    spark.sql(f"""
        CREATE TABLE {table} (id BIGINT, p INT, v STRING) USING iceberg
        PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(path))}'
    """)
    try:
        for p in (1, 2, 3):
            spark.sql(f"INSERT INTO {table} VALUES ({p * 10 + 1}, {p}, 'a')")
            spark.sql(f"INSERT INTO {table} VALUES ({p * 10 + 2}, {p}, 'b')")
        assert len(_data_entries(path)) == 6

        # Unsupported predicate is rejected.
        with pytest.raises(Exception, match="Cannot convert Spark filter"):
            spark.sql(f"CALL system.rewrite_data_files('{table}', where => 'substr(v, 2) = \"a\"')").collect()

        # Constant false predicate is a no-op with no new snapshot.
        before_false = _find_latest_metadata(path)
        assert spark.sql(
            f"CALL system.rewrite_data_files('{table}', where => 'false', options => map('rewrite-all', 'true'))"
        ).collect() == [(0, 0, 0, 0, 0)]
        assert _find_latest_metadata(path) == before_false

        # Partition predicate rewrites only p IN (1, 2); partition 3 stays untouched.
        before = _find_latest_metadata(path)
        old_files = _data_entries(path)
        p3_files = {f for f, e in old_files.items() if e.data_file.partition[0] == 3}
        assert len(p3_files) == 2

        result = spark.sql(
            f"CALL system.rewrite_data_files('{table}', where => 'p IN (1, 2)', options => map('rewrite-all', 'true'))"
        ).first()
        _assert_rewrite_commit(path, before, old_files, result, 0)
        assert (result.rewritten_data_files_count, result.added_data_files_count) == (4, 2)
        assert p3_files.issubset(_data_entries(path).keys())

        # Case sensitivity check on column reference in `where`.
        spark.conf.set("spark.sql.caseSensitive", "true")
        try:
            with pytest.raises(Exception, match="P"):
                spark.sql(
                    f"CALL system.rewrite_data_files('{table}', where => 'P = 3', options => map('rewrite-all', 'true'))"
                ).collect()
        finally:
            spark.conf.set("spark.sql.caseSensitive", "false")

        # File-level column metrics pruning on id within partition 3 (id=31 vs id=32).
        result_metrics = spark.sql(
            f"CALL system.rewrite_data_files('{table}', where => 'p = 3 AND id = 31', options => map('rewrite-all', 'true'))"
        ).first()
        assert (result_metrics.rewritten_data_files_count, result_metrics.added_data_files_count) == (1, 1)
        assert [(r.id, r.p, r.v) for r in spark.table(table).orderBy("id").collect()] == [
            (11, 1, "a"),
            (12, 1, "b"),
            (21, 2, "a"),
            (22, 2, "b"),
            (31, 3, "a"),
            (32, 3, "b"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_rewrite_data_files_options_delete_thresholds_group_limits_and_sequence(spark, tmp_path):
    table = "rewrite_extra_options"
    path = tmp_path / table
    spark.sql(f"""
        CREATE TABLE {table} (id BIGINT) USING iceberg
        LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read', 'write.delete.granularity'='file')
    """)
    try:
        spark.sql(f"INSERT INTO {table} SELECT /*+ COALESCE(1) */ id FROM range(10)")
        spark.sql(f"DELETE FROM {table} WHERE id < 2")

        # 2/10 = 0.2: skipped at default 0.3, skipped at 0.25, rewritten at 0.2.
        assert spark.sql(
            f"CALL system.rewrite_data_files('{table}', options => map('delete-ratio-threshold', '0.25'))"
        ).collect() == [(0, 0, 0, 0, 0)]
        res_ratio = spark.sql(
            f"CALL system.rewrite_data_files('{table}', options => map('delete-ratio-threshold', '0.2', 'use-starting-sequence-number', 'false'))"
        ).first()
        assert (res_ratio.rewritten_data_files_count, res_ratio.added_data_files_count) == (1, 1)
        # With use-starting-sequence-number=false on V2, new data file gets the new commit's sequence number.
        after_meta = _find_latest_metadata(path)
        new_seq = _current_snapshot(after_meta)["sequence-number"]
        entries = list(_data_entries(path).values())
        assert len(entries) == 1
        assert entries[0].sequence_number == new_seq

        # Delete 1 of 8 rows (0.125 < 0.3): skipped by default, but triggered by delete-file-threshold=1.
        spark.sql(f"DELETE FROM {table} WHERE id = 2")
        assert spark.sql(f"CALL system.rewrite_data_files('{table}')").collect() == [(0, 0, 0, 0, 0)]
        res_del_thresh = spark.sql(
            f"CALL system.rewrite_data_files('{table}', options => map('delete-file-threshold', '1'))"
        ).first()
        assert (res_del_thresh.rewritten_data_files_count, res_del_thresh.added_data_files_count) == (1, 1)

        # Insert 3 more files (total 4), cap each group to 2 files with max-file-group-input-files=2.
        for val in (100, 101, 102):
            spark.sql(f"INSERT INTO {table} VALUES ({val})")
        assert len(_data_entries(path)) == 4
        res_group = spark.sql(
            f"""CALL system.rewrite_data_files(
                '{table}',
                options => map(
                    'rewrite-all', 'true',
                    'max-file-group-input-files', '2',
                    'rewrite-job-order', 'bytes-desc',
                    'output-spec-id', '0',
                    'remove-dangling-deletes', 'false',
                    'partial-progress.enabled', 'false'
                )
            )"""
        ).first()
        assert (res_group.rewritten_data_files_count, res_group.added_data_files_count) == (4, 2)
        assert [r.id for r in spark.table(table).orderBy("id").collect()] == [3, 4, 5, 6, 7, 8, 9, 100, 101, 102]

        # delete-file-threshold=0 is allowed for Apache Iceberg Spark compatibility.
        res_del_zero = spark.sql(
            f"CALL system.rewrite_data_files('{table}', options => map('delete-file-threshold', '0'))"
        ).first()
        assert (res_del_zero.rewritten_data_files_count, res_del_zero.added_data_files_count) == (2, 1)
        assert [r.id for r in spark.table(table).orderBy("id").collect()] == [3, 4, 5, 6, 7, 8, 9, 100, 101, 102]

        # Invalid option values are rejected cleanly.
        with pytest.raises(Exception, match="delete-file-threshold"):
            spark.sql(
                f"CALL system.rewrite_data_files('{table}', options => map('delete-file-threshold', '-1'))"
            ).collect()
        with pytest.raises(Exception, match="delete-ratio-threshold"):
            spark.sql(
                f"CALL system.rewrite_data_files('{table}', options => map('delete-ratio-threshold', '1.5'))"
            ).collect()
        with pytest.raises(Exception, match="Invalid rewrite job order"):
            spark.sql(
                f"CALL system.rewrite_data_files('{table}', options => map('rewrite-job-order', 'bad'))"
            ).collect()
        with pytest.raises(Exception, match="Cannot find partition spec"):
            spark.sql(f"CALL system.rewrite_data_files('{table}', options => map('output-spec-id', '99'))").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# Physical order checked with Spark 4.1.4 and Iceberg 1.12.0, including negative and null Z-order inputs.
@pytest.mark.parametrize(
    ("version", "order", "expected", "sort_id"),
    [
        (2, "sort_order => 'x DESC, y ASC NULLS LAST'", [3, 11, 8, 1, 7, 4, 2, 12, 10, 9, 5], 1),
        (3, "strategy => 'SORT'", [11, 5, 9, 12, 3, 2, 7, 10, 4, 1, 8], 2),
        (3, "strategy => 'sort', sort_order => '`x` DESC NULLS FIRST, y'", [5, 11, 3, 8, 1, 7, 4, 2, 12, 10, 9], 0),
        (3, "sort_order => 'zorder(p, X, y)'", [5, 10, 9, 11, 4, 2, 1, 7, 12, 8, 3], 0),
        (2, "strategy => 'sort', sort_order => 'zorder(s, y)'", [11, 4, 5, 8, 1, 7, 2, 12, 3, 9, 10], 0),
    ],
)
def test_rewrite_sort_filtered_files_with_deletes(spark, tmp_path, version, order, expected, sort_id):
    table = "rewrite_sorted"
    location = escape_sql_string_literal(str(tmp_path))
    spark.sql(f"""CREATE TABLE {table} (id INT, x INT, y INT, s STRING, p INT) USING iceberg PARTITIONED BY (p)
        LOCATION '{location}' TBLPROPERTIES ('format-version'='{version}', 'write.delete.mode'='merge-on-read')""")
    try:
        spark.sql(f"""INSERT INTO {table} SELECT /*+ COALESCE(1) */ * FROM VALUES
            (1,1,0,'aa',1), (2,0,1,'c',1), (3,3,2,'f',1), (4,0,0,NULL,1), (5,NULL,3,'0',1), (6,2,1,'d',1)""")
        spark.sql(f"""INSERT INTO {table} SELECT /*+ COALESCE(1) */ * FROM VALUES
            (7,1,1,'b',1), (8,2,0,'a',1), (9,-1,2,'g',1), (10,-1,0,'h',1), (11,3,NULL,'z',1), (12,0,2,'e',1)""")
        spark.sql(f"INSERT INTO {table} VALUES (13,0,0,'i',2)")
        spark.sql(f"DELETE FROM {table} WHERE id=6")
        spark.sql(f"ALTER TABLE {table} WRITE ORDERED BY x DESC, y ASC NULLS LAST")
        spark.sql(f"ALTER TABLE {table} WRITE ORDERED BY y DESC NULLS FIRST, x")
        old_files = _data_entries(tmp_path)
        untouched = {name for name, entry in old_files.items() if entry.data_file.partition[0] == 2}
        before = _find_latest_metadata(tmp_path)
        rows = spark.table(table).orderBy("id").collect()
        lineage = _current_row_lineage(tmp_path) if version == FORMAT_VERSION_WITH_ROW_LINEAGE else None
        removed = _removed_delete_count(_delete_files(tmp_path), old_files.keys() - untouched)

        # Both selected files contain x=0. The rewrite must retain their other live rows too.
        result = spark.sql(
            f"CALL system.rewrite_data_files('{table}', {order}, where => 'p=1 AND x=0', options => map('rewrite-all','true'))"
        ).first()
        after = _assert_rewrite_commit(tmp_path, before, old_files, result, removed)
        assert (result.rewritten_data_files_count, result.added_data_files_count) == (2, 1)
        assert after["sort-orders"] == before["sort-orders"]
        assert after["default-sort-order-id"] == before["default-sort-order-id"]
        files = _data_entries(tmp_path)
        assert files.keys() & old_files.keys() == untouched
        (new_file,) = files.keys() - untouched
        assert files[new_file].data_file.sort_order_id == sort_id
        physical = pq.ParquetFile(_local_file_path(new_file)).read().to_pylist()
        assert [r["id"] for r in physical] == expected
        assert spark.table(table).orderBy("id").collect() == rows
        if lineage is not None:
            assert _current_row_lineage(tmp_path) == lineage
            assert _current_deletion_vectors(tmp_path) == {}
            for row in physical:
                assert (row["_row_id"], row["_last_updated_sequence_number"]) == lineage[row["id"]]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("order", ["x DESC, y", "zorder(x, y)"])
def test_rewrite_sort_file_boundaries(spark, tmp_path, order):
    table = "rewrite_sort_boundaries"
    spark.sql(
        f"CREATE TABLE {table} (x BIGINT, y BIGINT) USING iceberg LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
    )
    try:
        # Repeated x values and interleaved keys cross both input batch and output file boundaries.
        spark.sql(f"INSERT INTO {table} SELECT id % 128, id DIV 128 FROM range(16384)")
        result = spark.sql(f"""CALL system.rewrite_data_files('{table}', 'sort', '{order}',
            options => map('rewrite-all','true','target-file-size-bytes','1024'))""").first()
        assert result.added_data_files_count > 1
        files = []
        for path, entry in _data_entries(tmp_path).items():
            data = pq.ParquetFile(_local_file_path(path)).read().to_pydict()
            pairs = list(zip(data["x"], data["y"], strict=True))
            assert len(pairs) == entry.data_file.record_count
            files.append(pairs)
        assert len(files) == result.added_data_files_count

        def key(pair):
            x, y = pair
            if order.startswith("zorder"):
                return "".join(a + b for a, b in zip(f"{x:07b}", f"{y:07b}", strict=True))
            return -x, y

        actual = [pair for file in sorted(files, key=lambda f: key(f[0])) for pair in file]
        assert actual == sorted(((i % 128, i // 128) for i in range(16384)), key=key)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_rewrite_invalid_sort_keeps_table_unchanged(spark, tmp_path):
    table = "rewrite_invalid_sort"
    spark.sql(f"""CREATE TABLE {table} (id INT, p INT, amount DECIMAL(9,2)) USING iceberg PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(tmp_path))}'""")
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1,1,3.25)")
        before = _find_latest_metadata(tmp_path)
        paths = set(tmp_path.rglob("*"))
        for args, error in [
            ("strategy => 'sort'", "Cannot sort data without a valid sort order"),
            ("strategy => 'zorder'", "unsupported strategy"),
            ("strategy => 'binpack', sort_order => 'id'", "Cannot set rewrite mode"),
            ("sort_order => 'id DESC NULLS NONE'", "Unable to parse sortOrder"),
            ("sort_order => 'ID'", "Cannot find field"),
            ("sort_order => 'id, zorder(p)'", "Cannot mix"),
            ("sort_order => 'zorder(p)'", "identity partition columns"),
            ("sort_order => 'zorder(missing)'", "Cannot find column"),
            ("sort_order => 'zorder(amount)'", "Unsupported Iceberg ZOrder type"),
            ("sort_order => 'zorder(id)', options => map('var-length-contribution','0')", "must be positive"),
            ("sort_order => 'zorder(id)', options => map('max-output-size','0')", "must be positive"),
            ("sort_order => 'zorder(id)', options => map('max-output-size','-4')", "must be positive"),
            ("sort_order => 'zorder(id)', options => map('max-output-size','999999999999')", "must be positive"),
            ("sort_order => '()'", "Unable to parse sortOrder"),
            ("sort_order => '((id))'", "Unable to parse sortOrder"),
            ("sort_order => '(id), (p)'", "Unable to parse sortOrder"),
            ("sort_order => 'id, (p)'", "Unable to parse sortOrder"),
            ("sort_order => 'zorder((id), p)'", "Unable to parse sortOrder"),
            ("strategy => 'binpack', options => map('var-length-contribution','4')", "only supported for ZOrder"),
            (
                "strategy => 'sort', sort_order => 'id DESC', options => map('max-output-size','16')",
                "only supported for ZOrder",
            ),
            ("sort_order => 'hilbert(id)'", "Hilbert sort order is not implemented yet"),
            ("sort_order => 'id, hilbert(p)'", "Cannot mix"),
            ("sort_order => 'zorder(id), hilbert(p)'", "Cannot mix"),
        ]:
            with pytest.raises(Exception, match=error):
                spark.sql(f"CALL system.rewrite_data_files('{table}', {args})").collect()
        previous = spark.conf.get("spark.sql.caseSensitive")
        try:
            spark.conf.set("spark.sql.caseSensitive", "true")
            with pytest.raises(Exception, match="Cannot find column 'ID'"):
                spark.sql(f"CALL system.rewrite_data_files('{table}', sort_order => 'zorder(ID)')").collect()
        finally:
            spark.conf.set("spark.sql.caseSensitive", previous)
        assert _find_latest_metadata(tmp_path) == before
        assert set(tmp_path.rglob("*")) == paths
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_rewrite_sort_transforms_and_zorder_types(spark, tmp_path):
    table = "rewrite_sort_types"
    spark.sql(f"""CREATE TABLE {table} (id INT, raw BINARY, v STRING, x DOUBLE, flag BOOLEAN, d DATE) USING iceberg
        LOCATION '{escape_sql_string_literal(str(tmp_path))}'""")
    try:
        spark.sql(f"""INSERT INTO {table} VALUES
            (1, X'ff', 'x', 1.5, false, DATE '2024-01-01'),
            (2, NULL, 'a', -3.5, true, DATE '2021-01-01'),
            (3, X'0000', 'éä', NULL, false, DATE '1960-01-01'),
            (4, X'00ff', NULL, 0.5, true, DATE '2022-01-01'),
            (5, X'fefefe', 'a', 0.0, true, DATE '1970-01-02'),
            (6, X'0001', 'a', -1.0, NULL, DATE '1970-01-01')""")
        # Spark 4.1.4 + Iceberg 1.12.0. Z-order uses zero-filled nulls and interleaves the bytes of each input.
        for order, options, ids in [
            ("zorder(raw, v)", ",'var-length-contribution','2','max-output-size','4'", [4, 2, 6, 3, 5, 1]),
            ("zorder(x, flag, d)", "", [3, 6, 2, 1, 5, 4]),
            ("years(d) DESC, truncate(2, id), id", "", [1, 4, 2, 5, 6, 3]),
            ("zorder(id), zorder(v)", "", [4, 2, 5, 6, 1, 3]),
        ]:
            spark.sql(
                f"CALL system.rewrite_data_files('{table}', sort_order => '{order}', options => map('rewrite-all','true'{options}))"
            ).collect()
            (file,) = _data_entries(tmp_path)
            assert pq.ParquetFile(_local_file_path(file)).read()["id"].to_pylist() == ids
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_rewrite_sort_parenthesized_and_default_order_modes(spark, tmp_path):
    table = "rewrite_sort_parens_modes"
    spark.sql(f"""CREATE TABLE {table} (id INT, x INT, y INT) USING iceberg
        LOCATION '{escape_sql_string_literal(str(tmp_path))}'""")
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1, 1, 2), (2, 2, 1)")
        spark.sql(f"INSERT INTO {table} VALUES (3, 1, NULL), (4, 2, 3)")
        spark.sql(f"ALTER TABLE {table} WRITE ORDERED BY x DESC, y ASC NULLS LAST")

        # Parenthesized sort_order matches Apache Iceberg's singleOrder grammar and preserves sort_order_id.
        for order, expected_ids, expected_soid in [
            ("(x DESC, y ASC NULLS LAST)", [2, 4, 1, 3], 1),
            ("(x DESC)", [2, 4, 1, 3], 0),
            ("(zorder(x, y))", [3, 1, 2, 4], 0),
        ]:
            spark.sql(
                f"CALL system.rewrite_data_files('{table}', sort_order => '{order}', options => map('rewrite-all','true'))"
            ).collect()
            (file,) = _data_entries(tmp_path)
            assert _data_entries(tmp_path)[file].data_file.sort_order_id == expected_soid
            if order != "(x DESC)":
                assert pq.ParquetFile(_local_file_path(file)).read()["id"].to_pylist() == expected_ids
            else:
                assert pq.ParquetFile(_local_file_path(file)).read()["x"].to_pylist() == [2, 2, 1, 1]

        # Binpack on a table with a default sort order still locally sorts by the default sort order.
        spark.sql(
            f"CALL system.rewrite_data_files('{table}', strategy => 'binpack', options => map('rewrite-all','true'))"
        ).collect()
        (file,) = _data_entries(tmp_path)
        assert _data_entries(tmp_path)[file].data_file.sort_order_id == 1
        assert pq.ParquetFile(_local_file_path(file)).read()["id"].to_pylist() == [2, 4, 1, 3]

        # Switching to WRITE UNORDERED makes strategy => 'sort' without sort_order fail.
        spark.sql(f"ALTER TABLE {table} WRITE UNORDERED")
        with pytest.raises(Exception, match="Cannot sort data without a valid sort order"):
            spark.sql(
                f"CALL system.rewrite_data_files('{table}', strategy => 'sort', options => map('rewrite-all','true'))"
            ).collect()
        spark.sql(
            f"CALL system.rewrite_data_files('{table}', strategy => 'sort', sort_order => '(x ASC, y ASC NULLS FIRST)', options => map('rewrite-all','true'))"
        ).collect()
        (file,) = _data_entries(tmp_path)
        assert _data_entries(tmp_path)[file].data_file.sort_order_id == 0
        assert pq.ParquetFile(_local_file_path(file)).read()["id"].to_pylist() == [3, 1, 2, 4]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_rewrite_sort_timestamps_floats_and_zorder_width_cap(spark, tmp_path):
    table = "rewrite_sort_ts_float"
    previous_tz = spark.conf.get("spark.sql.session.timeZone")
    spark.sql(f"""CREATE TABLE {table} (id INT, ts TIMESTAMP, ntz TIMESTAMP_NTZ, f FLOAT, s STRING) USING iceberg
        LOCATION '{escape_sql_string_literal(str(tmp_path))}'""")
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        spark.sql(f"""INSERT INTO {table} VALUES
            (1, TIMESTAMP '1969-12-31 23:59:59.500000', TIMESTAMP_NTZ '1969-12-31 23:59:59.500000', FLOAT('-0.0'), 'aé'),
            (2, TIMESTAMP '1969-12-31 23:59:59.000000', TIMESTAMP_NTZ '1969-12-31 23:59:59.000000', FLOAT('0.0'), 'ab'),
            (3, TIMESTAMP '1970-01-01 00:00:00.000000', TIMESTAMP_NTZ '1970-01-01 00:00:00.000000', FLOAT('NaN'), '😀x'),
            (4, TIMESTAMP '1970-01-01 00:00:00.500000', TIMESTAMP_NTZ '1970-01-01 00:00:00.500000', FLOAT('-Infinity'), 'éä'),
            (5, TIMESTAMP '1969-12-31 23:59:58.500000', TIMESTAMP_NTZ '1969-12-31 23:59:58.500000', FLOAT('Infinity'), 'b'),
            (6, TIMESTAMP '1969-12-31 23:59:59.999999', TIMESTAMP_NTZ '1969-12-31 23:59:59.999999', FLOAT('-1.5'), 'c'),
            (7, NULL, NULL, NULL, NULL),
            (8, TIMESTAMP '1970-01-01 00:00:01.000000', TIMESTAMP_NTZ '1970-01-01 00:00:01.000000', FLOAT('1.5'), 'd')""")

        # Z-order timestamp ordering must remain UTC epoch-based under a non-UTC session time zone.
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        for order, expected_ids in [
            ("zorder(ts, id)", [7, 1, 2, 5, 6, 3, 4, 8]),
            ("zorder(ntz)", [7, 5, 2, 1, 6, 3, 4, 8]),
            ("zorder(f)", [7, 4, 6, 1, 2, 8, 5, 3]),
        ]:
            spark.sql(
                f"CALL system.rewrite_data_files('{table}', sort_order => '{order}', options => map('rewrite-all','true'))"
            ).collect()
            (file,) = _data_entries(tmp_path)
            assert pq.ParquetFile(_local_file_path(file)).read()["id"].to_pylist() == expected_ids

        # UTF-8 boundary slicing respects var-length-contribution before capping output width to max-output-size.
        str_table = "rewrite_sort_utf8_cap"
        str_path = tmp_path / "str_cap"
        spark.sql(f"""CREATE TABLE {str_table} (id INT, s STRING) USING iceberg
            LOCATION '{escape_sql_string_literal(str(str_path))}'""")
        try:
            spark.sql(f"INSERT INTO {str_table} VALUES (1, 'aé'), (2, 'ab'), (3, '😀x'), (4, 'éä'), (5, 'b')")
            for opts, expected_ids in [
                (",'var-length-contribution','2'", [3, 1, 2, 5, 4]),
                (",'var-length-contribution','6','max-output-size','2'", [2, 1, 5, 4, 3]),
            ]:
                spark.sql(
                    f"CALL system.rewrite_data_files('{str_table}', sort_order => 'zorder(s)', options => map('rewrite-all','true'{opts}))"
                ).collect()
                (file,) = _data_entries(str_path)
                assert pq.ParquetFile(_local_file_path(file)).read()["id"].to_pylist() == expected_ids
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {str_table}")
    finally:
        spark.conf.set("spark.sql.session.timeZone", previous_tz)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_rewrite_sort_multi_group_evolution_and_icezvalue(spark, tmp_path):
    table = "rewrite_sort_multigroup_evo"
    path = tmp_path / "mg"
    spark.sql(f"""CREATE TABLE {table} (id INT, x INT, y INT, p INT) USING iceberg PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(path))}'""")
    try:
        for p in (1, 2):
            for batch in range(4):
                spark.sql(
                    f"INSERT INTO {table} SELECT /*+ COALESCE(1) */ * FROM VALUES ({p * 100 + batch * 2}, {10 - batch}, {batch}, {p}), ({p * 100 + batch * 2 + 1}, {batch}, {10 - batch}, {p})"
                )

        # Multi-group sort across partitions with max-file-group-input-files=2 and concurrent groups.
        result = spark.sql(
            f"""CALL system.rewrite_data_files(
                '{table}',
                sort_order => 'x DESC, y ASC',
                options => map('rewrite-all','true','max-file-group-input-files','2','max-concurrent-file-group-rewrites','2')
            )"""
        ).first()
        assert (result.rewritten_data_files_count, result.added_data_files_count) == (8, 4)
        for file in _data_entries(path):
            rows = pq.ParquetFile(_local_file_path(file)).read().to_pylist()
            assert len(rows) == 4
            assert [(r["x"], r["y"]) for r in rows] == sorted(
                [(r["x"], r["y"]) for r in rows], key=lambda pair: (-pair[0], pair[1])
            )

        # Schema evolution: rename column used by default sort order, and add a column missing from older files.
        spark.sql(f"ALTER TABLE {table} WRITE ORDERED BY x DESC, id ASC")
        spark.sql(f"ALTER TABLE {table} RENAME COLUMN x TO x_renamed")
        spark.sql(
            f"CALL system.rewrite_data_files('{table}', strategy => 'sort', options => map('rewrite-all','true'))"
        ).collect()
        entries = _data_entries(path)
        assert len(entries) == 2
        for file, entry in entries.items():
            assert entry.data_file.sort_order_id == 1
            rows = pq.ParquetFile(_local_file_path(file)).read().to_pylist()
            assert [(r["x_renamed"], r["id"]) for r in rows] == sorted(
                [(r["x_renamed"], r["id"]) for r in rows], key=lambda pair: (-pair[0], pair[1])
            )

        spark.sql(f"ALTER TABLE {table} ADD COLUMN extra INT")
        spark.sql(f"INSERT INTO {table} VALUES (999, 5, 5, 1, 42)")
        spark.sql(
            f"CALL system.rewrite_data_files('{table}', sort_order => 'extra DESC NULLS LAST, id ASC', where => 'p = 1', options => map('rewrite-all','true'))"
        ).collect()
        p1_files = [f for f, e in _data_entries(path).items() if e.data_file.partition[0] == 1]
        assert len(p1_files) == 1
        p1_rows = pq.ParquetFile(_local_file_path(p1_files[0])).read().to_pylist()
        assert p1_rows[0]["id"] == 999
        assert p1_rows[0]["extra"] == 42
        assert all(r["extra"] is None for r in p1_rows[1:])

        # Partition evolution: add a partition field and rewrite sorted into the new spec.
        spark.sql(f"ALTER TABLE {table} ADD PARTITION FIELD bucket(2, id)")
        spark.sql(
            f"CALL system.rewrite_data_files('{table}', sort_order => 'id DESC', options => map('rewrite-all','true'))"
        ).collect()
        evolved_entries = _data_entries(path)
        assert len(evolved_entries) >= 2
        spec_ids = {r.spec_id for r in spark.sql(f"SELECT spec_id FROM {table}.files WHERE content = 0").collect()}
        assert spec_ids == {1}
        for file in evolved_entries:
            ids = pq.ParquetFile(_local_file_path(file)).read()["id"].to_pylist()
            assert ids == sorted(ids, reverse=True)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")

    # ICEZVALUE column collision respects spark.sql.caseSensitive.
    icez_table = "rewrite_sort_icezvalue"
    icez_path = tmp_path / "icez"
    previous_cs = spark.conf.get("spark.sql.caseSensitive")
    spark.sql(f"""CREATE TABLE {icez_table} (id INT, icezvalue INT) USING iceberg
        LOCATION '{escape_sql_string_literal(str(icez_path))}'""")
    try:
        spark.sql(f"INSERT INTO {icez_table} VALUES (2, 10), (1, 20)")
        spark.conf.set("spark.sql.caseSensitive", "false")
        with pytest.raises(Exception, match="ICEZVALUE"):
            spark.sql(
                f"CALL system.rewrite_data_files('{icez_table}', sort_order => 'zorder(id)', options => map('rewrite-all','true'))"
            ).collect()
        spark.conf.set("spark.sql.caseSensitive", "true")
        result = spark.sql(
            f"CALL system.rewrite_data_files('{icez_table}', sort_order => 'zorder(id)', options => map('rewrite-all','true'))"
        ).first()
        assert (result.rewritten_data_files_count, result.added_data_files_count) == (1, 1)
        (file,) = _data_entries(icez_path)
        assert pq.ParquetFile(_local_file_path(file)).read()["id"].to_pylist() == [1, 2]
    finally:
        spark.conf.set("spark.sql.caseSensitive", previous_cs)
        spark.sql(f"DROP TABLE IF EXISTS {icez_table}")


def test_rewrite_sort_variant_and_nested_field_validation(spark, tmp_path):
    variant_table = "rewrite_sort_variant"
    variant_path = tmp_path / "variant"
    spark.sql(f"""CREATE TABLE {variant_table} (id INT, v VARIANT) USING iceberg
        LOCATION '{escape_sql_string_literal(str(variant_path))}'
        TBLPROPERTIES ('format-version'='3')""")
    try:
        spark.sql(f"""INSERT INTO {variant_table} VALUES
            (3, parse_json('{{"a": 1}}')),
            (1, parse_json('{{"b": "hello"}}')),
            (2, parse_json(CAST(NULL AS STRING)))""")
        spark.sql(f"INSERT INTO {variant_table} VALUES (4, parse_json('[1, 2, 3]'))")
        before = _find_latest_metadata(variant_path)
        files_before = set(variant_path.rglob("*"))

        for order, error in [
            ("v ASC", "not a valid input type of identity transform"),
            ("v DESC", "not a valid input type of identity transform"),
            ("identity(v)", "not a valid input type of identity transform"),
            ("bucket(4, v)", "not a valid input type of bucket transform"),
            ("truncate(4, v)", "not a valid input type of truncate transform"),
            ("zorder(v)", "Unsupported Iceberg ZOrder type: variant"),
            ("zorder(v, id)", "Unsupported Iceberg ZOrder type: variant"),
        ]:
            with pytest.raises(Exception, match=error):
                spark.sql(
                    f"CALL system.rewrite_data_files('{variant_table}', sort_order => '{order}', options => map('rewrite-all','true'))"
                ).collect()

        assert _find_latest_metadata(variant_path) == before
        assert set(variant_path.rglob("*")) == files_before

        # Sorting by another column on a table containing VARIANT preserves variant values.
        result = spark.sql(
            f"CALL system.rewrite_data_files('{variant_table}', sort_order => 'id ASC', options => map('rewrite-all','true'))"
        ).first()
        assert (result.rewritten_data_files_count, result.added_data_files_count) == (2, 1)
        (file,) = _data_entries(variant_path)
        assert pq.ParquetFile(_local_file_path(file)).read()["id"].to_pylist() == [1, 2, 3, 4]
        assert [
            (r.id, r.j) for r in spark.sql(f"SELECT id, to_json(v) AS j FROM {variant_table} ORDER BY id").collect()
        ] == [(1, '{"b":"hello"}'), (2, None), (3, '{"a":1}'), (4, "[1,2,3]")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {variant_table}")

    nested_table = "rewrite_sort_nested"
    nested_path = tmp_path / "nested"
    spark.sql(f"""CREATE TABLE {nested_table} (
            id INT,
            s STRUCT<a: INT, b: STRING>,
            arr ARRAY<INT>,
            arr_s ARRAY<STRUCT<a: INT>>,
            mp MAP<STRING, INT>
        ) USING iceberg LOCATION '{escape_sql_string_literal(str(nested_path))}'""")
    try:
        spark.sql(f"""INSERT INTO {nested_table} VALUES
            (1, named_struct('a', 30, 'b', 'zeta'), array(1, 2), array(named_struct('a', 1)), map('k', 1)),
            (2, named_struct('a', 10, 'b', 'alpha'), array(3), array(named_struct('a', 2)), map('m', 2)),
            (3, named_struct('a', CAST(NULL AS INT), 'b', 'mid'), array(), array(), map()),
            (4, NULL, NULL, NULL, NULL)""")

        for order in [
            "arr.element ASC",
            "arr_s.a ASC",
            "mp.key ASC",
            "mp.value ASC",
            "zorder(arr.element, id)",
            "zorder(arr_s.a, id)",
            "zorder(mp.key, id)",
        ]:
            with pytest.raises(Exception, match="nested inside a list or map"):
                spark.sql(
                    f"CALL system.rewrite_data_files('{nested_table}', sort_order => '{order}', options => map('rewrite-all','true'))"
                ).collect()

        # Nested struct fields remain supported for ordinary, transformed, and Z-order rewrites.
        for order, expected_ids in [
            ("s.a DESC NULLS FIRST, id", [3, 4, 1, 2]),
            ("bucket(4, s.a), id", [3, 4, 2, 1]),
            ("zorder(s.a, s.b)", [4, 3, 2, 1]),
        ]:
            spark.sql(
                f"CALL system.rewrite_data_files('{nested_table}', sort_order => '{order}', options => map('rewrite-all','true'))"
            ).collect()
            (file,) = _data_entries(nested_path)
            assert pq.ParquetFile(_local_file_path(file)).read()["id"].to_pylist() == expected_ids
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {nested_table}")
