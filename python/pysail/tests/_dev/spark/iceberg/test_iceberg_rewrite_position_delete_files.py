# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyiceberg.manifest import DataFileContent, ManifestContent, ManifestEntryStatus
from pyspark.sql.types import IntegerType, LongType, StructField, StructType

from pysail.testing._dev.spark.steps.iceberg import (
    _current_deletion_vectors,
    _current_manifest_list,
    _current_snapshot,
    _find_latest_metadata,
)
from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.iceberg.test_iceberg_merge import _current_manifest_entries, _local_file_path

EXPECTED_OUTPUT_SCHEMA = StructType(
    [
        StructField("rewritten_delete_files_count", IntegerType(), False),
        StructField("added_delete_files_count", IntegerType(), False),
        StructField("rewritten_bytes_count", LongType(), False),
        StructField("added_bytes_count", LongType(), False),
    ]
)


def _call_rewrite_pos_deletes(spark, table_name, args_sql=""):
    suffix = f", {args_sql}" if args_sql else ""
    df = spark.sql(f"CALL system.rewrite_position_delete_files(table => '{table_name}'{suffix})")
    assert df.schema == EXPECTED_OUTPUT_SCHEMA
    return tuple(df.first())


def _live_pos_delete_entries(path):
    return [
        entry
        for entry in _current_manifest_entries(path, ManifestContent.DELETES)
        if entry.status != ManifestEntryStatus.DELETED and entry.data_file.content == DataFileContent.POSITION_DELETES
    ]


def _assert_parquet_locally_sorted(file_path):
    pf = pq.ParquetFile(_local_file_path(file_path))
    assert pf.schema_arrow.names == ["file_path", "pos"]
    rows = [(r["file_path"], r["pos"]) for r in pf.read().to_pylist()]
    assert rows == sorted(set(rows))
    return rows


def test_v1_and_empty_tables_are_noops(spark, tmp_path):
    name = "pos_del_v1_noop"
    path = tmp_path / name
    spark.sql(f"""
        CREATE TABLE {name} (id BIGINT, v STRING) USING iceberg
        LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES ('format-version' = '1')
    """)
    try:
        before_empty = _find_latest_metadata(path)
        assert _call_rewrite_pos_deletes(spark, name) == (0, 0, 0, 0)
        assert _find_latest_metadata(path) == before_empty

        spark.sql(f"INSERT INTO {name} VALUES (1, 'a'), (2, 'b')")
        before_v1 = _find_latest_metadata(path)
        assert _call_rewrite_pos_deletes(spark, name, "options => map('rewrite-all', 'true')") == (0, 0, 0, 0)
        assert _find_latest_metadata(path) == before_v1
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_default_threshold_and_rewrite_all(spark, tmp_path):
    name = "pos_del_thresholds"
    path = tmp_path / name
    spark.sql(f"""
        CREATE TABLE {name} (id BIGINT, data STRING) USING iceberg
        LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.granularity' = 'partition'
        )
    """)
    try:
        values = ", ".join(f"({i}, 'v{i}')" for i in range(1, 11))
        spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ * FROM VALUES {values}")

        spark.sql(f"DELETE FROM {name} WHERE id = 1")
        spark.sql(f"DELETE FROM {name} WHERE id = 2")
        assert len(_live_pos_delete_entries(path)) == 2

        # Default min-input-files is 5, so 2 small delete files are not rewritten without rewrite-all.
        before_noop = _find_latest_metadata(path)
        assert _call_rewrite_pos_deletes(spark, name) == (0, 0, 0, 0)
        assert _find_latest_metadata(path) == before_noop

        # Add 3 more small delete files -> 5 total meets default min-input-files = 5.
        for target_id in (3, 4, 5):
            spark.sql(f"DELETE FROM {name} WHERE id = {target_id}")
        assert len(_live_pos_delete_entries(path)) == 5

        rewritten_cnt, added_cnt, rewritten_bytes, added_bytes = _call_rewrite_pos_deletes(spark, name)
        assert (rewritten_cnt, added_cnt) == (5, 1)
        summary = _current_snapshot(_find_latest_metadata(path))["summary"]
        assert summary["operation"] == "replace"
        assert int(summary["removed-files-size"]) == rewritten_bytes
        assert int(summary["added-files-size"]) == added_bytes
        assert summary["removed-delete-files"] == "5"
        assert summary["added-delete-files"] == "1"
        assert summary["total-delete-files"] == "1"
        assert summary["total-position-deletes"] == "5"

        entries = _live_pos_delete_entries(path)
        assert len(entries) == 1
        rows = _assert_parquet_locally_sorted(entries[0].data_file.file_path)
        assert len(rows) == 5

        # Add 1 more delete file -> 2 total, then compact with rewrite-all = true.
        spark.sql(f"DELETE FROM {name} WHERE id = 6")
        assert len(_live_pos_delete_entries(path)) == 2
        rewritten_cnt, added_cnt, _, _ = _call_rewrite_pos_deletes(spark, name, "options => map('rewrite-all', 'true')")
        assert (rewritten_cnt, added_cnt) == (2, 1)
        assert [r.id for r in spark.table(name).orderBy("id").collect()] == [7, 8, 9, 10]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("granularity", ["partition", "file"])
def test_delete_granularity_and_compression(spark, tmp_path, granularity):
    name = f"pos_del_granularity_{granularity}"
    path = tmp_path / name
    spark.sql(f"""
        CREATE TABLE {name} (id BIGINT, data STRING) USING iceberg
        LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.granularity' = '{granularity}',
            'write.delete.parquet.compression-codec' = 'snappy'
        )
    """)
    try:
        spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ * FROM VALUES (4, 'd'), (5, 'e'), (6, 'f')")
        spark.sql(f"DELETE FROM {name} WHERE id IN (1, 4)")
        spark.sql(f"DELETE FROM {name} WHERE id IN (2, 5)")

        before_entries = _live_pos_delete_entries(path)
        expected_input = len(before_entries)
        rewritten_cnt, added_cnt, _, _ = _call_rewrite_pos_deletes(spark, name, "options => map('rewrite-all', 'true')")
        assert rewritten_cnt == expected_input
        assert added_cnt == (2 if granularity == "file" else 1)

        after_entries = _live_pos_delete_entries(path)
        assert len(after_entries) == added_cnt
        delete_meta_rows = {
            r.file_path: r.referenced_data_file
            for r in spark.sql(f"SELECT file_path, referenced_data_file FROM {name}.files WHERE content = 1").collect()
        }
        for entry in after_entries:
            _assert_parquet_locally_sorted(entry.data_file.file_path)
            meta = pq.ParquetFile(_local_file_path(entry.data_file.file_path)).metadata
            assert meta.row_group(0).column(0).compression == "SNAPPY"
            if granularity == "file":
                assert delete_meta_rows[entry.data_file.file_path] is not None
            else:
                assert delete_meta_rows[entry.data_file.file_path] is None
        assert [r.id for r in spark.table(name).orderBy("id").collect()] == [3, 6]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_preserves_max_group_sequence_number_and_retains_equality_deletes(spark, sql_catalog):
    from pyiceberg.schema import Schema
    from pyiceberg.types import LongType, NestedField, StringType

    from pysail.tests._dev.spark.iceberg.test_iceberg_equality_delete import _append_equality_delete_snapshot

    name = "pos_del_seq_and_eq"
    identifier = f"default.{name}"
    py_table = sql_catalog.create_table(
        identifier,
        Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "v", StringType(), required=False),
        ),
        properties={
            "format-version": "2",
            "write.delete.mode": "merge-on-read",
            "write.delete.granularity": "partition",
        },
    )
    path = _local_file_path(py_table.location())
    spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'")
    try:
        spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')")
        spark.sql(f"DELETE FROM {name} WHERE id = 1")
        spark.sql(f"DELETE FROM {name} WHERE id = 2")
        max_pos_del_seq = max(e.sequence_number for e in _live_pos_delete_entries(path))

        # Refresh PyIceberg table and append an equality delete at a higher sequence number, then a new data file!
        py_table = sql_catalog.load_table(identifier)
        _append_equality_delete_snapshot(py_table, pa.table({"id": pa.array([3], type=pa.int64())}), [1])
        spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ * FROM VALUES (5, 'e')")

        rewritten_cnt, added_cnt, _, _ = _call_rewrite_pos_deletes(spark, name, "options => map('rewrite-all', 'true')")
        assert (rewritten_cnt, added_cnt) == (2, 1)

        after_meta = _find_latest_metadata(path)
        new_snap_seq = _current_snapshot(after_meta)["sequence-number"]
        delete_entries = [
            e
            for e in _current_manifest_entries(path, ManifestContent.DELETES)
            if e.status != ManifestEntryStatus.DELETED
        ]
        pos_entries = [e for e in delete_entries if e.data_file.content == DataFileContent.POSITION_DELETES]
        eq_entries = [e for e in delete_entries if e.data_file.content == DataFileContent.EQUALITY_DELETES]
        assert len(pos_entries) == 1
        assert len(eq_entries) == 1
        # Crucial Iceberg rule: rewritten position delete keeps max data sequence number of its input group,
        # while file_sequence_number gets the new snapshot's sequence number!
        assert pos_entries[0].sequence_number == max_pos_del_seq
        assert pos_entries[0].file_sequence_number == new_snap_seq
        assert eq_entries[0].status in (ManifestEntryStatus.ADDED, ManifestEntryStatus.EXISTING)
        assert [r.id for r in spark.table(name).orderBy("id").collect()] == [4, 5]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        sql_catalog.drop_table(identifier)


def test_removes_dangling_deletes_including_null_partitions(spark, tmp_path):
    name = "pos_del_dangling"
    path = tmp_path / name
    spark.sql(f"""
        CREATE TABLE {name} (id BIGINT, p INT, v STRING) USING iceberg
        PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.granularity' = 'partition'
        )
    """)
    try:
        # Partition p = NULL and p = 1 each get 2 data files so partition-scoped delete files
        # are not automatically dropped by rewrite_data_files when referenced_data_file is None!
        for p_sql, base in [("NULL", 0), ("1", 10)]:
            spark.sql(
                f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ * FROM VALUES "
                f"({base + 1}, {p_sql}, 'a'), ({base + 2}, {p_sql}, 'b')"
            )
            spark.sql(
                f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ * FROM VALUES "
                f"({base + 3}, {p_sql}, 'c'), ({base + 4}, {p_sql}, 'd')"
            )
        spark.sql(f"DELETE FROM {name} WHERE id IN (1, 3)")
        spark.sql(f"DELETE FROM {name} WHERE id IN (2)")
        spark.sql(f"DELETE FROM {name} WHERE id IN (11, 13)")
        spark.sql(f"DELETE FROM {name} WHERE id IN (12)")
        assert len(_live_pos_delete_entries(path)) == 4

        # Compact all data files into new data files:
        # - the 2 single-file deletes (id IN (2), id IN (12)) have exact file_path bounds and are pruned;
        # - the 2 multi-file partition-scoped deletes (id IN (1, 3), id IN (11, 13)) become dangling.
        spark.sql(f"CALL system.rewrite_data_files('{name}', options => map('rewrite-all', 'true'))").collect()
        assert len(_live_pos_delete_entries(path)) == 2

        rewritten_cnt, added_cnt, rewritten_bytes, added_bytes = _call_rewrite_pos_deletes(
            spark, name, "options => map('rewrite-all', 'true')"
        )
        assert rewritten_cnt == 2
        assert added_cnt == 0
        assert rewritten_bytes > 0
        assert added_bytes == 0
        assert len(_live_pos_delete_entries(path)) == 0

        summary = _current_snapshot(_find_latest_metadata(path))["summary"]
        assert "added-files-size" not in summary
        assert int(summary["removed-files-size"]) == rewritten_bytes
        assert summary["total-delete-files"] == "0"
        assert [r.id for r in spark.table(name).orderBy("id").collect()] == [4, 14]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_where_filter_options_validation_and_case_sensitivity(spark, tmp_path):
    name = "pos_del_where_filter"
    path = tmp_path / name
    spark.sql(f"""
        CREATE TABLE {name} (id BIGINT, data STRING) USING iceberg
        PARTITIONED BY (id)
        LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.granularity' = 'partition'
        )
    """)
    try:
        values = ", ".join(f"({p}, '{ch}')" for p in (1, 2, 3) for ch in ("a", "b", "c"))
        spark.sql(f"INSERT INTO {name} VALUES {values}")
        for p in (1, 2, 3):
            spark.sql(f"DELETE FROM {name} WHERE id = {p} AND data = 'a'")
            spark.sql(f"DELETE FROM {name} WHERE id = {p} AND data = 'b'")
        assert len(_live_pos_delete_entries(path)) == 6

        with pytest.raises(Exception, match=r"Cannot use options \[foo\]"):
            _call_rewrite_pos_deletes(spark, name, "options => map('foo', 'bar')")

        with pytest.raises(Exception, match="Cannot convert Spark filter"):
            _call_rewrite_pos_deletes(spark, name, "where => 'substr(data, 2) = \"fo\"'")

        # Non-partition data predicate `data = "bar"` is ignored via inclusive projection;
        # partitions 1 and 2 are rewritten (4 -> 2) while partition 3's 2 delete files stay untouched.
        rewritten_cnt, added_cnt, _, _ = _call_rewrite_pos_deletes(
            spark,
            name,
            "where => 'id IN (1, 2) AND data = \"bar\"', options => map('rewrite-all', 'true')",
        )
        assert (rewritten_cnt, added_cnt) == (4, 2)
        assert len(_live_pos_delete_entries(path)) == 4

        # Case sensitivity check on partition column reference in `where`.
        spark.conf.set("spark.sql.caseSensitive", "true")
        try:
            with pytest.raises(Exception, match="ID"):
                _call_rewrite_pos_deletes(spark, name, "where => 'ID = 3', options => map('rewrite-all', 'true')")
        finally:
            spark.conf.set("spark.sql.caseSensitive", "false")

        rewritten_cnt, added_cnt, _, _ = _call_rewrite_pos_deletes(
            spark, name, "where => 'ID = 3', options => map('rewrite-all', 'true')"
        )
        assert (rewritten_cnt, added_cnt) == (2, 1)
        assert len(_live_pos_delete_entries(path)) == 3
        assert [(r.id, r.data) for r in spark.table(name).orderBy("id", "data").collect()] == [
            (1, "c"),
            (2, "c"),
            (3, "c"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_partition_evolution_schema_evolution_and_rolling_target_size(spark, tmp_path):
    name = "pos_del_evolution"
    path = tmp_path / name
    spark.sql(f"""
        CREATE TABLE {name} (id BIGINT, p INT, payload ARRAY<MAP<STRING, BIGINT>>) USING iceberg
        LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.granularity' = 'partition'
        )
    """)
    try:
        spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ id, 0, array(map('k', id)) FROM range(1, 20) AS t(id)")
        spark.sql(f"DELETE FROM {name} WHERE id = 1")
        spark.sql(f"DELETE FROM {name} WHERE id = 2")

        spark.sql(f"ALTER TABLE {name} ADD COLUMNS (extra STRING)")
        spark.sql(f"ALTER TABLE {name} ADD PARTITION FIELD p")
        spark.sql(
            f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ id, 1, array(map('k', id)), 'x' FROM range(20, 40) AS t(id)"
        )
        spark.sql(f"DELETE FROM {name} WHERE p = 1 AND id = 20")
        spark.sql(f"DELETE FROM {name} WHERE p = 1 AND id = 21")
        assert len(_live_pos_delete_entries(path)) == 4

        spark.conf.set("spark.sql.iceberg.snapshot-property.custom_tag", "pos-rewrite")
        try:
            rewritten_cnt, added_cnt, _, _ = _call_rewrite_pos_deletes(
                spark,
                name,
                "options => map('rewrite-all', 'true', 'rewrite-job-order', 'files-desc', 'max-concurrent-file-group-rewrites', '2')",
            )
        finally:
            spark.conf.unset("spark.sql.iceberg.snapshot-property.custom_tag")

        # 2 unpartitioned (spec 0) -> 1, and 2 partitioned (spec 1, p=1) -> 1.
        assert (rewritten_cnt, added_cnt) == (4, 2)
        summary = _current_snapshot(_find_latest_metadata(path))["summary"]
        assert summary["custom_tag"] == "pos-rewrite"
        assert summary["changed-partition-count"] == "2"
        spec_ids = sorted(
            manifest["partition-spec-id"]
            for manifest in _current_manifest_list(_find_latest_metadata(path))["manifests"]
            if manifest["content"] == "deletes" and manifest["added-files-count"] > 0
        )
        assert spec_ids == [0, 1]

        # Test rolling output into multiple files when target-file-size-bytes is tiny.
        spark.sql(
            f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ id, 2, array(map('k', id)), 'y' FROM range(100, 600) AS t(id)"
        )
        spark.sql(f"DELETE FROM {name} WHERE p = 2 AND id < 350")
        spark.sql(f"DELETE FROM {name} WHERE p = 2 AND id >= 350 AND id < 550")
        # Inclusive projection of `p = 2` prunes `p = 1` (spec 1) while matching `p = 2` (2 files in spec 1)
        # and the unpartitioned spec 0 delete file (1 file, since spec 0 does not partition by `p`).
        rewritten_cnt, added_cnt, _, _ = _call_rewrite_pos_deletes(
            spark,
            name,
            "where => 'p = 2', options => map('rewrite-all', 'true', 'target-file-size-bytes', '512', 'min-file-size-bytes', '100', 'max-file-size-bytes', '1024')",
        )
        assert rewritten_cnt == 3
        assert added_cnt >= 3
        assert spark.table(name).filter("p = 2").count() == 50
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_rejects_v2_position_deletes_with_row_data_and_upgrades_v2_to_v3_dvs(spark, tmp_path):
    # 1. Upgrading a v2 table with Parquet position deletes to v3 rewrites them into Puffin DVs,
    #    and running rewrite_position_delete_files again on pure Puffin DVs is a no-op!
    upgrade_name = "pos_del_v2_to_v3"
    upgrade_path = tmp_path / upgrade_name
    spark.sql(f"""
        CREATE TABLE {upgrade_name} (id BIGINT, p INT, v STRING) USING iceberg
        PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(upgrade_path))}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.granularity' = 'partition'
        )
    """)
    try:
        spark.sql(f"INSERT INTO {upgrade_name} SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 10, 'a'), (2, 10, 'b')")
        spark.sql(f"INSERT INTO {upgrade_name} SELECT /*+ COALESCE(1) */ * FROM VALUES (3, 10, 'c'), (4, 10, 'd')")
        spark.sql(
            f"INSERT INTO {upgrade_name} SELECT /*+ COALESCE(1) */ * FROM VALUES (5, 20, 'e'), (6, 20, 'f'), (7, 20, 'g')"
        )
        # Multi-file v2 delete on p = 10 stays unpruned when a v3 DV is later written for one of its files.
        spark.sql(f"DELETE FROM {upgrade_name} WHERE id IN (1, 3)")
        spark.sql(f"DELETE FROM {upgrade_name} WHERE id = 5")
        spark.sql(f"ALTER TABLE {upgrade_name} SET TBLPROPERTIES ('format-version' = '3')")
        # Also write a native v3 Puffin DV on p = 10 so p = 10 has BOTH a legacy v2 Parquet delete and a v3 DV!
        spark.sql(f"DELETE FROM {upgrade_name} WHERE id = 2")

        rewritten_cnt, added_cnt, rewritten_bytes, added_bytes = _call_rewrite_pos_deletes(
            spark, upgrade_name, "options => map('rewrite-all', 'true')"
        )
        assert rewritten_cnt == 3
        assert added_cnt == 3
        assert rewritten_bytes > 0
        assert added_bytes > 0

        dvs = _current_deletion_vectors(upgrade_path)
        assert len(dvs) == 3
        summary = _current_snapshot(_find_latest_metadata(upgrade_path))["summary"]
        assert summary["added-dvs"] == "3"
        assert summary["removed-position-delete-files"] == "2"
        assert summary["removed-dvs"] == "1"
        assert [r.id for r in spark.table(upgrade_name).orderBy("id").collect()] == [4, 6, 7]

        # Second call on v3 table where all deletes are already Puffin DVs must be a no-op!
        meta_after_upgrade = _find_latest_metadata(upgrade_path)
        assert _call_rewrite_pos_deletes(spark, upgrade_name, "options => map('rewrite-all', 'true')") == (
            0,
            0,
            0,
            0,
        )
        assert _find_latest_metadata(upgrade_path) == meta_after_upgrade
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {upgrade_name}")

    # 2. Legacy v2 position-delete file with non-null `row` struct is rejected in v2,
    #    but CAN be upgraded to a v3 Puffin DV!
    row_name = "pos_del_with_row_data"
    row_path = tmp_path / row_name
    spark.sql(f"""
        CREATE TABLE {row_name} (id BIGINT NOT NULL, extra STRING) USING iceberg
        LOCATION '{escape_sql_string_literal(str(row_path))}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.parquet.compression-codec' = 'uncompressed'
        )
    """)
    try:
        spark.sql(f"INSERT INTO {row_name} SELECT /*+ COALESCE(1) */ id, 'v' FROM range(0, 500) AS t(id)")
        spark.sql(f"DELETE FROM {row_name} WHERE id < 300")
        pos_entry = _live_pos_delete_entries(row_path)[0]
        data_entry = _current_manifest_entries(row_path, ManifestContent.DATA)[0]

        row_struct_fields = [
            pa.field("id", pa.int64(), nullable=False, metadata={b"PARQUET:field_id": b"1"}),
            pa.field("extra", pa.string(), metadata={b"PARQUET:field_id": b"2"}),
        ]
        row_schema = pa.schema(
            [
                pa.field("file_path", pa.string(), nullable=False, metadata={b"PARQUET:field_id": b"2147483546"}),
                pa.field("pos", pa.int64(), nullable=False, metadata={b"PARQUET:field_id": b"2147483545"}),
                pa.field(
                    "row",
                    pa.struct(row_struct_fields),
                    nullable=True,
                    metadata={b"PARQUET:field_id": b"2147483544"},
                ),
            ]
        )

        def _write_row_delete(extra_len: int) -> int:
            table_data = pa.Table.from_arrays(
                [
                    pa.array([data_entry.data_file.file_path], type=pa.string()),
                    pa.array([0], type=pa.int64()),
                    pa.StructArray.from_arrays(
                        [pa.array([0], type=pa.int64()), pa.array(["x" * extra_len], type=pa.string())],
                        fields=row_struct_fields,
                    ),
                ],
                schema=row_schema,
            )
            pq.write_table(
                table_data,
                local_del,
                compression="NONE",
                use_dictionary=False,
                write_statistics=False,
            )
            return local_del.stat().st_size

        local_del = _local_file_path(pos_entry.data_file.file_path)
        target_size = pos_entry.data_file.file_size_in_bytes
        extra_len = target_size - _write_row_delete(0)
        for _ in range(5):
            diff = _write_row_delete(extra_len) - target_size
            if diff == 0:
                break
            extra_len -= diff
        assert local_del.stat().st_size == target_size

        with pytest.raises(Exception, match="Cannot rewrite position deletes with row data for data file"):
            _call_rewrite_pos_deletes(spark, row_name, "options => map('rewrite-all', 'true')")

        # Read the original delete payload using the evolved table schema, before rewriting it.
        spark.sql(f"ALTER TABLE {row_name} ADD COLUMNS (added INT)")
        deleted = spark.table(f"{row_name}.position_deletes").select("row").collect()
        assert [tuple(r.row) for r in deleted] == [(0, "x" * extra_len, None)]

        spark.sql(f"ALTER TABLE {row_name} SET TBLPROPERTIES ('format-version' = '3')")
        legacy = spark.table(f"{row_name}.position_deletes").collect()
        assert len(legacy) == 1
        assert legacy[0].delete_file_path == pos_entry.data_file.file_path
        assert (legacy[0].pos, legacy[0].content_offset, legacy[0].content_size_in_bytes) == (0, None, None)
        rewritten_cnt, added_cnt, _, _ = _call_rewrite_pos_deletes(
            spark, row_name, "options => map('rewrite-all', 'true')"
        )
        assert (rewritten_cnt, added_cnt) == (1, 1)
        assert spark.table(row_name).count() == 499
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {row_name}")


def test_local_cluster_rewrite_position_delete_files(tmp_path):
    with (
        spark_connect_server(envs={"SAIL_MODE": "local-cluster"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        name = "cluster_pos_del_rewrite"
        path = tmp_path / name
        spark.sql(f"""
            CREATE TABLE {name} (id BIGINT, p INT, v STRING) USING iceberg
            PARTITIONED BY (p)
            LOCATION '{escape_sql_string_literal(str(path))}'
            TBLPROPERTIES (
                'format-version' = '2',
                'write.delete.mode' = 'merge-on-read',
                'write.delete.granularity' = 'partition'
            )
        """)
        try:
            spark.sql(f"INSERT INTO {name} VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 1, 'c'), (4, 2, 'd'), (5, 2, 'e')")
            spark.sql(f"DELETE FROM {name} WHERE p = 1 AND id = 1")
            spark.sql(f"DELETE FROM {name} WHERE p = 1 AND id = 2")
            spark.sql(f"DELETE FROM {name} WHERE p = 2 AND id = 4")
            rewritten_cnt, added_cnt, _, _ = _call_rewrite_pos_deletes(
                spark, name, "where => 'p = 1', options => map('rewrite-all', 'true')"
            )
            assert (rewritten_cnt, added_cnt) == (2, 1)
            assert [r.id for r in spark.table(name).orderBy("id").collect()] == [3, 5]
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_escaped_local_path_and_dropped_partition_column_evolution(spark, tmp_path):
    # 1. Table location containing literal percent-escaped characters (`table%3Aone`) must stage
    #    and resolve rewritten delete files at the exact same literal object-store path.
    escaped_name = "pos_del_escaped_location"
    escaped_dir = tmp_path / "table%3Aone"
    escaped_uri = f"file://{escaped_dir.as_posix()}"
    spark.sql(f"""
        CREATE TABLE {escaped_name} (id BIGINT, v STRING) USING iceberg
        LOCATION '{escape_sql_string_literal(escaped_uri)}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.granularity' = 'partition'
        )
    """)
    try:
        spark.sql(
            f"INSERT INTO {escaped_name} SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')"
        )
        spark.sql(f"DELETE FROM {escaped_name} WHERE id = 1")
        spark.sql(f"DELETE FROM {escaped_name} WHERE id = 2")
        rewritten_cnt, added_cnt, _, _ = _call_rewrite_pos_deletes(
            spark, escaped_name, "options => map('rewrite-all', 'true')"
        )
        assert (rewritten_cnt, added_cnt) == (2, 1)
        assert [r.id for r in spark.table(escaped_name).orderBy("id").collect()] == [3, 4]
        # Verify a subsequent rewrite can also read back the newly staged delete file at the escaped path!
        spark.sql(f"DELETE FROM {escaped_name} WHERE id = 3")
        rewritten_cnt2, added_cnt2, _, _ = _call_rewrite_pos_deletes(
            spark, escaped_name, "options => map('rewrite-all', 'true')"
        )
        assert (rewritten_cnt2, added_cnt2) == (2, 1)
        assert [r.id for r in spark.table(escaped_name).orderBy("id").collect()] == [4]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {escaped_name}")

    # 2. Historical partition spec whose source column was subsequently dropped from the table schema
    #    (`DROP PARTITION FIELD p` followed by `DROP COLUMN p`) must still rewrite using a compatible
    #    historical manifest schema.
    dropped_name = "pos_del_dropped_part_col"
    dropped_path = tmp_path / dropped_name
    spark.sql(f"""
        CREATE TABLE {dropped_name} (id BIGINT, p INT, v STRING) USING iceberg
        PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(dropped_path))}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.granularity' = 'partition'
        )
    """)
    try:
        spark.sql(
            f"INSERT INTO {dropped_name} SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 7, 'a'), (2, 7, 'b'), (3, 7, 'c')"
        )
        spark.sql(f"DELETE FROM {dropped_name} WHERE p = 7 AND id = 1")
        spark.sql(f"DELETE FROM {dropped_name} WHERE p = 7 AND id = 2")

        spark.sql(f"ALTER TABLE {dropped_name} DROP PARTITION FIELD p")
        spark.sql(f"ALTER TABLE {dropped_name} DROP COLUMN p")
        spark.sql(f"INSERT INTO {dropped_name} SELECT /*+ COALESCE(1) */ * FROM VALUES (4, 'd')")

        rewritten_cnt, added_cnt, _, _ = _call_rewrite_pos_deletes(
            spark, dropped_name, "options => map('rewrite-all', 'true')"
        )
        assert (rewritten_cnt, added_cnt) == (2, 1)
        assert [(r.id, r.v) for r in spark.table(dropped_name).orderBy("id").collect()] == [
            (3, "c"),
            (4, "d"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {dropped_name}")


def test_v2_to_v3_upgrade_merges_unselected_trailing_legacy_deletes(spark, tmp_path):
    name = "pos_del_v3_trailing_legacy"
    path = tmp_path / name
    spark.sql(f"""
        CREATE TABLE {name} (id BIGINT, v STRING) USING iceberg
        LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.granularity' = 'partition'
        )
    """)
    try:
        values = ", ".join(f"({i}, 'v{i}')" for i in range(1, 7))
        spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ * FROM VALUES {values}")

        # Create 3 legacy Parquet position-delete files for the single data file.
        spark.sql(f"DELETE FROM {name} WHERE id = 1")
        spark.sql(f"DELETE FROM {name} WHERE id = 2")
        spark.sql(f"DELETE FROM {name} WHERE id = 3")
        assert len(_live_pos_delete_entries(path)) == 3

        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('format-version' = '3')")

        # With min-input-files=2 and max-file-group-input-files=2, only the first 2 legacy files
        # form a selected group while the 3rd sits in an unselected trailing bin. Upgrading the
        # data file to a V3 deletion vector must still merge the 3rd file so row 3 cannot reappear.
        rewritten_cnt, added_cnt, _, _ = _call_rewrite_pos_deletes(
            spark,
            name,
            "options => map('min-input-files', '2', 'max-file-group-input-files', '2')",
        )
        assert (rewritten_cnt, added_cnt) == (3, 1)
        assert len(_current_deletion_vectors(path)) == 1
        assert len(_live_pos_delete_entries(path)) == 1
        assert [r.id for r in spark.table(name).orderBy("id").collect()] == [4, 5, 6]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_partial_progress_commits_batches_respects_max_commits_and_order(spark, tmp_path):
    name = "pos_del_partial_progress"
    path = tmp_path / name
    spark.sql(f"""
        CREATE TABLE {name} (id BIGINT, p INT, v STRING) USING iceberg
        PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.granularity' = 'partition'
        )
    """)
    try:
        for p in (1, 2, 3):
            values = ", ".join(f"({p * 10 + i}, {p}, 'v{i}')" for i in range(1, 6))
            spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ * FROM VALUES {values}")
        # Create 3 partitions with distinct delete file counts: p=1 has 2, p=2 has 3, p=3 has 4 (9 total).
        for p, count in ((1, 2), (2, 3), (3, 4)):
            for i in range(1, count + 1):
                spark.sql(f"DELETE FROM {name} WHERE p = {p} AND id = {p * 10 + i}")
        assert len(_live_pos_delete_entries(path)) == 9

        with pytest.raises(Exception, match=r"partial-progress\.max-commits"):
            _call_rewrite_pos_deletes(
                spark,
                name,
                "options => map('rewrite-all', 'true', 'partial-progress.enabled', 'true', 'partial-progress.max-commits', '0')",
            )

        # With 3 partition groups and max-commits=2: groups_per_commit = ceil(3/2) = 2 -> 2 commits!
        # With rewrite-job-order=files-desc: commit 1 rewrites p=3 (4 files) + p=2 (3 files) = 7 -> 2;
        # commit 2 rewrites p=1 (2 files) = 2 -> 1.
        before_snaps = len(_find_latest_metadata(path)["snapshots"])
        rewritten_cnt, added_cnt, rewritten_bytes, added_bytes = _call_rewrite_pos_deletes(
            spark,
            name,
            "options => map('rewrite-all', 'true', 'partial-progress.enabled', 'true', 'partial-progress.max-commits', '2', 'rewrite-job-order', 'files-desc')",
        )
        assert (rewritten_cnt, added_cnt) == (9, 3)
        assert rewritten_bytes > 0
        assert added_bytes > 0

        after_snaps = _find_latest_metadata(path)["snapshots"]
        new_snaps = after_snaps[before_snaps:]
        assert len(new_snaps) == 2
        assert new_snaps[0]["summary"]["operation"] == "replace"
        assert new_snaps[0]["summary"]["removed-delete-files"] == "7"
        assert new_snaps[0]["summary"]["added-delete-files"] == "2"
        assert new_snaps[1]["summary"]["operation"] == "replace"
        assert new_snaps[1]["summary"]["removed-delete-files"] == "2"
        assert new_snaps[1]["summary"]["added-delete-files"] == "1"
        assert sum(int(s["summary"]["removed-files-size"]) for s in new_snaps) == rewritten_bytes
        assert sum(int(s["summary"]["added-files-size"]) for s in new_snaps) == added_bytes
        assert len(_live_pos_delete_entries(path)) == 3
        assert [(r.id, r.p) for r in spark.table(name).orderBy("id").collect()] == [
            (13, 1),
            (14, 1),
            (15, 1),
            (24, 2),
            (25, 2),
            (35, 3),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_partial_progress_v3_upgrade_skips_already_merged_groups(spark, tmp_path):
    name = "pos_del_partial_v3"
    path = tmp_path / name
    spark.sql(f"""
        CREATE TABLE {name} (id BIGINT, p INT, v STRING) USING iceberg
        PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.granularity' = 'partition'
        )
    """)
    try:
        for p in (1, 2):
            values = ", ".join(f"({p * 10 + i}, {p}, 'v{i}')" for i in range(1, 6))
            spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ * FROM VALUES {values}")
        # p=1 gets 3 legacy delete files; p=2 gets 2 legacy delete files.
        for i in (1, 2, 3):
            spark.sql(f"DELETE FROM {name} WHERE p = 1 AND id = {10 + i}")
        for i in (1, 2):
            spark.sql(f"DELETE FROM {name} WHERE p = 2 AND id = {20 + i}")
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('format-version' = '3')")

        # max-file-group-input-files=2 splits p=1 into 2 groups ([2 files], [1 file]) and p=2 into 1 group ([2 files]).
        # With partial-progress.enabled=true and max-commits=10, batch 1 for p=1 merges the trailing 3rd legacy file
        # into a single DV, so the second p=1 batch becomes a no-op (only 2 snapshots created: 1 for p=1, 1 for p=2!).
        before_snaps = len(_find_latest_metadata(path)["snapshots"])
        rewritten_cnt, added_cnt, _, _ = _call_rewrite_pos_deletes(
            spark,
            name,
            "options => map('rewrite-all', 'true', 'max-file-group-input-files', '2', 'partial-progress.enabled', 'true', 'partial-progress.max-commits', '10')",
        )
        assert (rewritten_cnt, added_cnt) == (5, 2)
        new_snaps = _find_latest_metadata(path)["snapshots"][before_snaps:]
        assert len(new_snaps) == 2
        assert len(_current_deletion_vectors(path)) == 2
        assert [(r.id, r.p) for r in spark.table(name).orderBy("id").collect()] == [
            (14, 1),
            (15, 1),
            (23, 2),
            (24, 2),
            (25, 2),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_partial_progress_continues_after_recoverable_batch_failure(spark, tmp_path):
    name = "pos_del_partial_recoverable_fail"
    path = tmp_path / name
    spark.sql(f"""
        CREATE TABLE {name} (id BIGINT, p INT, v STRING) USING iceberg
        PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.granularity' = 'partition'
        )
    """)
    try:
        for p in (1, 2):
            values = ", ".join(f"({p * 10 + i}, {p}, 'v{i}')" for i in range(1, 6))
            spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ * FROM VALUES {values}")
        # p=1 has 3 delete files, p=2 has 2 delete files. With files-desc and max-commits=2,
        # batch 1 is p=1 (3 files) and batch 2 is p=2 (2 files).
        for i in (1, 2, 3):
            spark.sql(f"DELETE FROM {name} WHERE p = 1 AND id = {10 + i}")
        for i in (1, 2):
            spark.sql(f"DELETE FROM {name} WHERE p = 2 AND id = {20 + i}")

        # Corrupt one delete file in p=1 so batch 1 fails with a recoverable read error.
        p1_deletes = [e for e in _live_pos_delete_entries(path) if e.data_file.partition[0] == 1]
        assert len(p1_deletes) == 3
        _local_file_path(p1_deletes[0].data_file.file_path).write_bytes(b"not a parquet file")

        before_snaps = len(_find_latest_metadata(path)["snapshots"])
        rewritten_cnt, added_cnt, rewritten_bytes, added_bytes = _call_rewrite_pos_deletes(
            spark,
            name,
            "options => map('rewrite-all', 'true', 'partial-progress.enabled', 'true', 'partial-progress.max-commits', '2', 'rewrite-job-order', 'files-desc')",
        )
        # Batch 1 (p=1) failed and was skipped; batch 2 (p=2) still committed (2 -> 1)!
        assert (rewritten_cnt, added_cnt) == (2, 1)
        assert rewritten_bytes > 0
        assert added_bytes > 0
        new_snaps = _find_latest_metadata(path)["snapshots"][before_snaps:]
        assert len(new_snaps) == 1
        assert [r.id for r in spark.table(name).filter("p = 2").orderBy("id").collect()] == [23, 24, 25]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_partial_progress_surfaces_error_when_all_batches_fail(spark, tmp_path):
    name = "pos_del_partial_all_fail"
    path = tmp_path / name
    spark.sql(f"""
        CREATE TABLE {name} (id BIGINT, p INT, v STRING) USING iceberg
        PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(path))}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.granularity' = 'partition'
        )
    """)
    try:
        for p in (1, 2):
            values = ", ".join(f"({p * 10 + i}, {p}, 'v{i}')" for i in range(1, 5))
            spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ * FROM VALUES {values}")
            for i in (1, 2):
                spark.sql(f"DELETE FROM {name} WHERE p = {p} AND id = {p * 10 + i}")

        for p in (1, 2):
            deletes = [e for e in _live_pos_delete_entries(path) if e.data_file.partition[0] == p]
            _local_file_path(deletes[0].data_file.file_path).write_bytes(b"corrupted parquet")

        with pytest.raises(Exception, match=r"(?i)parquet|invalid|magic|footer|corrupt"):
            _call_rewrite_pos_deletes(
                spark,
                name,
                "options => map('rewrite-all', 'true', 'partial-progress.enabled', 'true', 'partial-progress.max-commits', '2')",
            )
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
