# SPDX-License-Identifier: Apache-2.0

import json
from datetime import date
from pathlib import Path

import pyarrow as pa
import pytest
from pyiceberg.avro.file import AvroFile
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import StaticTable
from pyiceberg.transforms import IdentityTransform
from pyiceberg.typedef import Record
from pyiceberg.types import IntegerType, LongType, NestedField, StringType
from pyspark.sql import functions as F  # noqa: N812

from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.iceberg.test_iceberg_equality_delete import (
    _append_equality_delete_snapshot,
)
from pysail.tests._dev.spark.iceberg.utils import pyiceberg_file_io_properties


def _create_partitioned_table(spark, table_name: str, location: Path, value_type: str = "BIGINT") -> None:
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, category STRING, value {value_type})
        USING iceberg
        PARTITIONED BY (category)
        LOCATION '{escaped_location}'
        """
    )


def _rows(spark, table_name: str) -> list[tuple[int, str, int]]:
    rows = spark.table(table_name).select("id", "category", "value").orderBy("id")
    return [tuple(row) for row in rows.collect()]


def _live_data_file_paths(location: Path) -> set[str]:
    table = StaticTable.from_metadata(
        location.as_uri(),
        properties=pyiceberg_file_io_properties(),
    )
    return {str(task.file.file_path) for task in table.scan().plan_files()}


def _metadata_file_count(location: Path) -> int:
    return len(list((location / "metadata").glob("*.metadata.json")))


def _publish_injected_metadata(location: Path) -> None:
    metadata_dir = location / "metadata"
    injected = max(metadata_dir.glob("[0-9]*-*.metadata.json"))
    version = int(injected.name.split("-", maxsplit=1)[0])
    destination = metadata_dir / f"v{version}.metadata.json"
    if destination.exists():
        msg = f"Injected metadata destination already exists: {destination}"
        raise FileExistsError(msg)
    injected.rename(destination)
    (metadata_dir / "version-hint.text").write_text(str(version))


def test_iceberg_predicate_overwrite_rewrites_only_candidate_partition(spark, tmp_path):
    table_name = "iceberg_predicate_overwrite"
    location = tmp_path / table_name
    # A required non-partition column must not stop the overwrite from choosing files.
    _create_partitioned_table(spark, table_name, location, value_type="BIGINT NOT NULL")
    try:
        schema = "id BIGINT, category STRING, value BIGINT NOT NULL"
        spark.createDataFrame(
            [(1, "A", 10), (2, "B", 20), (3, "A", 30), (4, "B", 40)],
            schema=schema,
        ).writeTo(table_name).append()
        initial_live_files = _live_data_file_paths(location)

        spark.createDataFrame(
            [(5, "A", 100), (6, "A", 200)],
            schema=schema,
        ).writeTo(table_name).overwrite(F.col("category") == "A")

        assert _rows(spark, table_name) == [
            (2, "B", 20),
            (4, "B", 40),
            (5, "A", 100),
            (6, "A", 200),
        ]
        assert initial_live_files & _live_data_file_paths(location)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_iceberg_predicate_overwrite_supports_date_identity_partition(spark, tmp_path):
    table_name = "iceberg_predicate_overwrite_date_partition"
    location = tmp_path / table_name
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, event_date DATE, value BIGINT)
        USING iceberg
        PARTITIONED BY (event_date)
        LOCATION '{escaped_location}'
        """
    )
    try:
        schema = "id BIGINT, event_date DATE, value BIGINT"
        first_day = date(2026, 1, 1)
        second_day = date(2026, 1, 2)
        spark.createDataFrame(
            [(1, first_day, 10), (2, second_day, 20), (3, first_day, 30)],
            schema=schema,
        ).writeTo(table_name).append()
        initial_live_files = _live_data_file_paths(location)

        spark.createDataFrame(
            [(4, first_day, 100)],
            schema=schema,
        ).writeTo(table_name).overwrite(F.col("event_date") == first_day)

        rows = spark.table(table_name).select("id", "event_date", "value").orderBy("id")
        assert [tuple(row) for row in rows.collect()] == [
            (2, second_day, 20),
            (4, first_day, 100),
        ]
        assert initial_live_files & _live_data_file_paths(location)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_iceberg_predicate_overwrite_rejects_non_partition_column(spark, tmp_path):
    table_name = "iceberg_predicate_overwrite_non_partition"
    location = tmp_path / table_name
    _create_partitioned_table(spark, table_name, location)
    try:
        schema = "id BIGINT, category STRING, value BIGINT"
        spark.createDataFrame([(1, "A", 10)], schema=schema).writeTo(table_name).append()
        replacement = spark.createDataFrame([(2, "A", 20)], schema=schema)
        with pytest.raises(Exception, match="identity-partition columns"):
            replacement.writeTo(table_name).overwrite(F.col("value").isNotNull())
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("mode", ["predicate", "dynamic"])
def test_iceberg_scoped_overwrite_assigns_v3_lineage(spark, tmp_path, mode):
    table_name = f"iceberg_scoped_overwrite_v3_{mode}"
    location = tmp_path / table_name
    _create_partitioned_table(spark, table_name, location)
    try:
        spark.sql(f"ALTER TABLE {table_name} SET TBLPROPERTIES ('format-version' = '3')")
        schema = "id BIGINT, category STRING, value BIGINT"
        replacement = spark.createDataFrame([(2, "A", 20)], schema=schema)
        writer = replacement.writeTo(table_name)

        def overwrite():
            if mode == "predicate":
                writer.overwrite(F.col("category") == "A")
            else:
                writer.overwritePartitions()

        overwrite()
        from pysail.testing._dev.spark.steps.iceberg import _current_row_lineage, _find_latest_metadata

        lineage = _current_row_lineage(location)
        assert set(lineage) == {2}
        assert lineage[2][1] == _find_latest_metadata(location)["last-sequence-number"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def _latest_metadata(location: Path) -> dict:
    from pysail.testing._dev.spark.steps.iceberg import _find_latest_metadata

    return _find_latest_metadata(location)


def _live_delete_rows(spark, table_name: str) -> list[tuple[int, str, int]]:
    rows = (
        spark.sql(f"SELECT content, file_path, record_count FROM {table_name}.files WHERE content != 0")  # noqa: S608
        .orderBy("content", "file_path")
        .collect()
    )
    return [(int(row["content"]), str(row["file_path"]), int(row["record_count"])) for row in rows]


def _run_scoped_overwrite(spark, table_name: str, replacement_df, mode: str, category_value: str) -> None:
    if mode == "predicate":
        replacement_df.writeTo(table_name).overwrite(F.col("category") == category_value)
    elif mode == "dynamic":
        replacement_df.writeTo(table_name).overwritePartitions()
    elif mode == "sql_dynamic":
        view = f"tmp_view_{table_name}_{mode}"
        replacement_df.createOrReplaceTempView(view)
        previous = spark.conf.get("spark.sql.sources.partitionOverwriteMode", "static")
        try:
            spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
            spark.sql(f"INSERT OVERWRITE TABLE {table_name} SELECT id, category, value FROM {view}")  # noqa: S608
        finally:
            spark.conf.set("spark.sql.sources.partitionOverwriteMode", previous)
            spark.catalog.dropTempView(view)
    else:
        msg = f"unsupported mode: {mode}"
        raise ValueError(msg)


@pytest.mark.parametrize("granularity", ["file", "partition"])
@pytest.mark.parametrize("mode", ["predicate", "dynamic", "sql_dynamic"])
def test_iceberg_scoped_overwrite_v2_position_deletes(spark, tmp_path, granularity, mode):
    table_name = f"iceberg_ow_v2_pos_{granularity}_{mode}"
    location = tmp_path / table_name
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, category STRING, value BIGINT)
        USING iceberg
        PARTITIONED BY (category)
        LOCATION '{escaped_location}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.granularity' = '{granularity}'
        )
        """
    )
    try:
        schema = "id BIGINT, category STRING, value BIGINT"
        # Two separate appends create two files per partition, each with both deleted and surviving rows
        # so MoR writes real position delete files (2 per partition for file granularity, 1 per partition for partition).
        spark.createDataFrame(
            [(1, "A", 10), (11, "A", 110), (2, "B", 20), (12, "B", 120)],
            schema=schema,
        ).writeTo(table_name).append()
        spark.createDataFrame(
            [(3, "A", 30), (13, "A", 130), (4, "B", 40), (14, "B", 140)],
            schema=schema,
        ).writeTo(table_name).append()
        spark.sql(f"DELETE FROM {table_name} WHERE id IN (1, 2, 3, 4)")  # noqa: S608

        expected_before = [(11, "A", 110), (12, "B", 120), (13, "A", 130), (14, "B", 140)]
        assert _rows(spark, table_name) == expected_before
        deletes_before = _live_delete_rows(spark, table_name)
        expected_per_partition = 2 if granularity == "file" else 1
        assert len(deletes_before) == expected_per_partition * 2
        assert all(content == 1 for content, _, _ in deletes_before)
        pre_overwrite_snapshot_id = _latest_metadata(location)["current-snapshot-id"]

        # Re-inserting id=1 in partition A must not be masked by removed deletes; partition B deletes remain active.
        replacement_a = spark.createDataFrame([(1, "A", 111), (5, "A", 500)], schema=schema)
        _run_scoped_overwrite(spark, table_name, replacement_a, mode, "A")

        assert _rows(spark, table_name) == [(1, "A", 111), (5, "A", 500), (12, "B", 120), (14, "B", 140)]
        deletes_after_a = _live_delete_rows(spark, table_name)
        assert len(deletes_after_a) == expected_per_partition
        meta_a = _latest_metadata(location)
        summary_a = meta_a["snapshots"][-1]["summary"]
        assert summary_a["operation"] == "overwrite"
        assert summary_a["removed-delete-files"] == str(expected_per_partition)
        assert summary_a["removed-position-delete-files"] == str(expected_per_partition)
        assert summary_a["removed-position-deletes"] == "2"
        assert summary_a["total-delete-files"] == str(expected_per_partition)
        assert summary_a["total-position-deletes"] == "2"
        assert summary_a["total-equality-deletes"] == "0"

        # Time travel to the pre-overwrite snapshot still reads the original rows with all deletes applied.
        historical = (
            spark.read.format("iceberg")
            .option("snapshot-id", str(pre_overwrite_snapshot_id))
            .load(str(location))
            .select("id", "category", "value")
            .orderBy("id")
        )
        assert [tuple(r) for r in historical.collect()] == expected_before

        # Overwriting partition B removes the remaining position delete file(s).
        replacement_b = spark.createDataFrame([(2, "B", 222)], schema=schema)
        _run_scoped_overwrite(spark, table_name, replacement_b, mode, "B")

        assert _rows(spark, table_name) == [(1, "A", 111), (2, "B", 222), (5, "A", 500)]
        assert _live_delete_rows(spark, table_name) == []
        summary_b = _latest_metadata(location)["snapshots"][-1]["summary"]
        assert summary_b["removed-delete-files"] == str(expected_per_partition)
        assert summary_b["removed-position-delete-files"] == str(expected_per_partition)
        assert summary_b["removed-position-deletes"] == "2"
        assert summary_b["total-delete-files"] == "0"
        assert summary_b["total-position-deletes"] == "0"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("mode", ["predicate", "dynamic", "sql_dynamic"])
def test_iceberg_scoped_overwrite_partition_equality_deletes(spark, tmp_path, mode):
    table_name = f"iceberg_ow_eq_part_{mode}"
    location = tmp_path / table_name
    _create_partitioned_table(spark, table_name, location)
    try:
        schema = "id BIGINT, category STRING, value BIGINT"
        spark.createDataFrame(
            [(1, "A", 10), (2, "B", 20), (3, "A", 30), (4, "B", 40)],
            schema=schema,
        ).writeTo(table_name).append()
        table = StaticTable.from_metadata(location.as_uri(), properties=pyiceberg_file_io_properties())
        _append_equality_delete_snapshot(table, pa.table({"id": [1]}), [1], partition=Record("A"))
        _publish_injected_metadata(location)
        table = StaticTable.from_metadata(location.as_uri(), properties=pyiceberg_file_io_properties())
        _append_equality_delete_snapshot(table, pa.table({"id": [2]}), [1], partition=Record("B"))
        _publish_injected_metadata(location)

        spark.sql(f"DROP TABLE {table_name}")
        escaped_location = escape_sql_string_literal(str(location))
        spark.sql(f"CREATE TABLE {table_name} USING iceberg LOCATION '{escaped_location}'")
        assert _rows(spark, table_name) == [(3, "A", 30), (4, "B", 40)]
        assert len(_live_delete_rows(spark, table_name)) == 2

        # Overwrite partition A re-introducing id=1; partition B equality delete must remain effective.
        replacement_a = spark.createDataFrame([(1, "A", 111), (5, "A", 500)], schema=schema)
        _run_scoped_overwrite(spark, table_name, replacement_a, mode, "A")

        assert _rows(spark, table_name) == [(1, "A", 111), (4, "B", 40), (5, "A", 500)]
        remaining = _live_delete_rows(spark, table_name)
        assert len(remaining) == 1
        assert remaining[0][0] == 2
        summary = _latest_metadata(location)["snapshots"][-1]["summary"]
        assert summary["removed-delete-files"] == "1"
        assert summary["removed-equality-delete-files"] == "1"
        assert summary["removed-equality-deletes"] == "1"
        assert "removed-position-deletes" not in summary
        assert summary["total-delete-files"] == "1"

        # Overwrite partition B drops the remaining equality delete file.
        replacement_b = spark.createDataFrame([(2, "B", 222)], schema=schema)
        _run_scoped_overwrite(spark, table_name, replacement_b, mode, "B")
        assert _rows(spark, table_name) == [(1, "A", 111), (2, "B", 222), (5, "A", 500)]
        assert _live_delete_rows(spark, table_name) == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("mode", ["predicate", "dynamic"])
def test_iceberg_scoped_overwrite_global_equality_delete_on_partitioned_table(spark, tmp_path, mode):
    table_name = f"iceberg_ow_global_eq_{mode}"
    location = tmp_path / table_name
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    # Start unpartitioned (spec 0) then add partition field (spec 1) so spec 0 is registered for global equality deletes.
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, category STRING, value BIGINT)
        USING iceberg
        LOCATION '{escaped_location}'
        """
    )
    spark.sql(f"ALTER TABLE {table_name} ADD PARTITION FIELD category")
    try:
        schema = "id BIGINT, category STRING, value BIGINT"
        spark.createDataFrame(
            [(1, "A", 10), (3, "A", 30), (1, "B", 20), (4, "B", 40)],
            schema=schema,
        ).writeTo(table_name).append()

        table = StaticTable.from_metadata(location.as_uri(), properties=pyiceberg_file_io_properties())
        _append_equality_delete_snapshot(
            table,
            pa.table({"id": [1]}),
            [1],
            partition=Record(),
            partition_spec=PartitionSpec(spec_id=0),
        )
        _publish_injected_metadata(location)

        spark.sql(f"DROP TABLE {table_name}")
        spark.sql(f"CREATE TABLE {table_name} USING iceberg LOCATION '{escaped_location}'")
        assert _rows(spark, table_name) == [(3, "A", 30), (4, "B", 40)]
        assert len(_live_delete_rows(spark, table_name)) == 1

        # Overwrite A: new (1, 'A', 100) has higher sequence number than global eq delete, while B retains it.
        replacement_a = spark.createDataFrame([(1, "A", 100), (5, "A", 500)], schema=schema)
        _run_scoped_overwrite(spark, table_name, replacement_a, mode, "A")
        assert _rows(spark, table_name) == [(1, "A", 100), (4, "B", 40), (5, "A", 500)]
        assert len(_live_delete_rows(spark, table_name)) == 1

        # Overwrite B: no surviving data file is older than the global eq delete, so it is dropped as obsolete.
        replacement_b = spark.createDataFrame([(1, "B", 200)], schema=schema)
        _run_scoped_overwrite(spark, table_name, replacement_b, mode, "B")
        assert sorted(tuple(r) for r in spark.table(table_name).select("id", "category", "value").collect()) == [
            (1, "A", 100),
            (1, "B", 200),
            (5, "A", 500),
        ]
        assert _live_delete_rows(spark, table_name) == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("mode", ["predicate", "dynamic", "empty_predicate"])
def test_iceberg_scoped_overwrite_v3_deletion_vectors(spark, tmp_path, mode):
    table_name = f"iceberg_ow_v3_dv_{mode}"
    location = tmp_path / table_name
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, category STRING, value BIGINT)
        USING iceberg
        PARTITIONED BY (category)
        LOCATION '{escaped_location}'
        TBLPROPERTIES (
            'format-version' = '3',
            'write.delete.mode' = 'merge-on-read'
        )
        """
    )
    try:
        schema = "id BIGINT, category STRING, value BIGINT"
        spark.createDataFrame(
            [(1, "A", 10), (3, "A", 30), (2, "B", 20), (4, "B", 40)],
            schema=schema,
        ).writeTo(table_name).append()
        spark.sql(f"DELETE FROM {table_name} WHERE id IN (1, 2)")  # noqa: S608
        assert _rows(spark, table_name) == [(3, "A", 30), (4, "B", 40)]
        assert len(_live_delete_rows(spark, table_name)) == 2

        if mode == "empty_predicate":
            spark.createDataFrame([], schema=schema).writeTo(table_name).overwrite(F.col("category") == "A")
            assert _rows(spark, table_name) == [(4, "B", 40)]
            summary = _latest_metadata(location)["snapshots"][-1]["summary"]
            assert summary["operation"] == "delete"
        else:
            replacement_a = spark.createDataFrame([(1, "A", 111), (5, "A", 500)], schema=schema)
            _run_scoped_overwrite(spark, table_name, replacement_a, mode, "A")
            assert _rows(spark, table_name) == [(1, "A", 111), (4, "B", 40), (5, "A", 500)]
            summary = _latest_metadata(location)["snapshots"][-1]["summary"]
            assert summary["operation"] == "overwrite"

        assert summary["removed-delete-files"] == "1"
        assert summary["removed-dvs"] == "1"
        assert summary["removed-position-deletes"] == "1"
        assert summary["total-delete-files"] == "1"
        assert summary["total-position-deletes"] == "1"
        assert len(_live_delete_rows(spark, table_name)) == 1

        # Empty dynamic overwrite must remain a no-op and leave B's DV intact.
        meta_count_before = _metadata_file_count(location)
        spark.createDataFrame([], schema=schema).writeTo(table_name).overwritePartitions()
        assert _metadata_file_count(location) == meta_count_before
        assert len(_live_delete_rows(spark, table_name)) == 1

        # Overwrite partition B drops B's DV too.
        spark.createDataFrame([(2, "B", 222)], schema=schema).writeTo(table_name).overwritePartitions()
        assert _live_delete_rows(spark, table_name) == []
        summary_b = _latest_metadata(location)["snapshots"][-1]["summary"]
        assert summary_b["removed-dvs"] == "1"
        assert summary_b["total-delete-files"] == "0"
        assert summary_b["total-position-deletes"] == "0"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("format_version", ["2", "3"])
def test_iceberg_unpartitioned_overwrites_with_active_deletes(spark, tmp_path, format_version):
    table_name = f"iceberg_unpart_ow_v{format_version}"
    location = tmp_path / table_name
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, value BIGINT)
        USING iceberg
        LOCATION '{escaped_location}'
        TBLPROPERTIES (
            'format-version' = '{format_version}',
            'write.delete.mode' = 'merge-on-read'
        )
        """
    )
    try:
        schema = "id BIGINT, value BIGINT"
        # 1. Self-overwrite via full INSERT OVERWRITE applies active deletes and drops them.
        spark.createDataFrame([(1, 10), (2, 20), (3, 30)], schema=schema).writeTo(table_name).append()
        spark.sql(f"DELETE FROM {table_name} WHERE id = 1")  # noqa: S608
        assert len(_live_delete_rows(spark, table_name)) == 1
        spark.sql(f"INSERT OVERWRITE TABLE {table_name} SELECT id, value FROM {table_name}")  # noqa: S608
        assert sorted(tuple(r) for r in spark.table(table_name).collect()) == [(2, 20), (3, 30)]
        assert _live_delete_rows(spark, table_name) == []

        # 2. Unpartitioned overwritePartitions() replaces all data and removes active deletes.
        spark.sql(f"DELETE FROM {table_name} WHERE id = 2")  # noqa: S608
        assert len(_live_delete_rows(spark, table_name)) == 1
        spark.createDataFrame([(2, 200), (4, 400)], schema=schema).writeTo(table_name).overwritePartitions()
        assert sorted(tuple(r) for r in spark.table(table_name).collect()) == [(2, 200), (4, 400)]
        assert _live_delete_rows(spark, table_name) == []

        # 3. Unpartitioned predicate overwrite(lit(True)) replaces all data and removes active deletes.
        spark.sql(f"DELETE FROM {table_name} WHERE id = 4")  # noqa: S608
        assert len(_live_delete_rows(spark, table_name)) == 1
        spark.createDataFrame([(4, 444)], schema=schema).writeTo(table_name).overwrite(F.lit(True))
        assert sorted(tuple(r) for r in spark.table(table_name).collect()) == [(4, 444)]
        assert _live_delete_rows(spark, table_name) == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("mode", ["predicate", "dynamic"])
def test_iceberg_scoped_overwrite_null_partition_with_active_deletes(spark, tmp_path, mode):
    table_name = f"iceberg_ow_null_part_deletes_{mode}"
    location = tmp_path / table_name
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, category STRING, value BIGINT)
        USING iceberg
        PARTITIONED BY (category)
        LOCATION '{escaped_location}'
        TBLPROPERTIES ('format-version' = '3', 'write.delete.mode' = 'merge-on-read')
        """
    )
    try:
        schema = "id BIGINT, category STRING, value BIGINT"
        spark.createDataFrame(
            [(1, None, 10), (2, None, 20), (3, "B", 30), (4, "B", 40)],
            schema=schema,
        ).writeTo(table_name).append()
        spark.sql(f"DELETE FROM {table_name} WHERE id IN (1, 3)")  # noqa: S608
        assert _rows(spark, table_name) == [(2, None, 20), (4, "B", 40)]
        assert len(_live_delete_rows(spark, table_name)) == 2

        replacement = spark.createDataFrame([(1, None, 111), (5, None, 500)], schema=schema)
        if mode == "predicate":
            replacement.writeTo(table_name).overwrite(F.col("category").isNull())
        else:
            replacement.writeTo(table_name).overwritePartitions()

        assert _rows(spark, table_name) == [(1, None, 111), (4, "B", 40), (5, None, 500)]
        assert len(_live_delete_rows(spark, table_name)) == 1
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("mode", ["predicate", "dynamic"])
def test_iceberg_scoped_overwrite_after_spec_evolution_with_historical_deletes(spark, tmp_path, mode):
    table_name = f"iceberg_ow_hist_spec_del_{mode}"
    location = tmp_path / table_name
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, category STRING, value BIGINT)
        USING iceberg
        LOCATION '{escaped_location}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.granularity' = 'partition'
        )
        """
    )
    try:
        schema = "id BIGINT, category STRING, value BIGINT"
        # Seed two unpartitioned (spec 0) data files, evolve to spec 1, append spec-1 data, then
        # create a partition-scoped spec-0 position delete covering both spec-0 files so
        # rewrite_data_files(remove-dangling-deletes=false) leaves a live spec-0 delete file.
        spark.createDataFrame([(1, "A", 10), (2, "A", 20)], schema=schema).writeTo(table_name).append()
        spark.createDataFrame([(3, "A", 30), (4, "A", 40)], schema=schema).writeTo(table_name).append()
        spark.sql(f"ALTER TABLE {table_name} ADD PARTITION FIELD category")
        spark.createDataFrame([(10, "A", 100), (20, "B", 200)], schema=schema).writeTo(table_name).append()
        spark.sql(f"DELETE FROM {table_name} WHERE id IN (1, 3)")  # noqa: S608
        spark.sql(
            f"CALL system.rewrite_position_delete_files(table => '{table_name}', options => map('rewrite-all', 'true'))"
        ).collect()
        spark.sql(
            f"CALL system.rewrite_data_files(table => '{table_name}', where => 'id < 10', "
            "options => map('rewrite-all', 'true', 'remove-dangling-deletes', 'false'))"
        ).collect()
        live_deletes = spark.sql(
            f"SELECT spec_id FROM {table_name}.files WHERE content != 0"  # noqa: S608
        ).collect()
        assert [int(r["spec_id"]) for r in live_deletes] == [0]

        # All live data files use spec 1; overwriting A succeeds and retains the newer spec-0 delete.
        _run_scoped_overwrite(
            spark,
            table_name,
            spark.createDataFrame([(99, "A", 999)], schema=schema),
            mode,
            "A",
        )
        assert _rows(spark, table_name) == [(20, "B", 200), (99, "A", 999)]
        assert len(_live_delete_rows(spark, table_name)) == 1

        # Overwriting B leaves only data files newer than the spec-0 delete, dropping it as obsolete.
        _run_scoped_overwrite(
            spark,
            table_name,
            spark.createDataFrame([(88, "B", 888)], schema=schema),
            mode,
            "B",
        )
        assert _rows(spark, table_name) == [(88, "B", 888), (99, "A", 999)]
        assert _live_delete_rows(spark, table_name) == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_iceberg_dynamic_partition_overwrite_preserves_untouched_partitions(spark, tmp_path):
    table_name = "iceberg_dynamic_partition_overwrite"
    location = tmp_path / table_name
    _create_partitioned_table(spark, table_name, location)
    try:
        schema = "id BIGINT, category STRING, value BIGINT"
        spark.createDataFrame(
            [(1, "A", 10), (2, "B", 20), (3, "A", 30), (4, "B", 40)],
            schema=schema,
        ).writeTo(table_name).append()

        spark.createDataFrame(
            [(5, "A", 100), (6, "A", 200)],
            schema=schema,
        ).writeTo(table_name).overwritePartitions()
        assert _rows(spark, table_name) == [
            (2, "B", 20),
            (4, "B", 40),
            (5, "A", 100),
            (6, "A", 200),
        ]

        spark.createDataFrame(
            [(7, "C", 300)],
            schema=schema,
        ).writeTo(table_name).overwritePartitions()
        assert _rows(spark, table_name) == [
            (2, "B", 20),
            (4, "B", 40),
            (5, "A", 100),
            (6, "A", 200),
            (7, "C", 300),
        ]

        metadata_files_before = _metadata_file_count(location)
        spark.createDataFrame([], schema=schema).writeTo(table_name).overwritePartitions()
        assert _metadata_file_count(location) == metadata_files_before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_iceberg_dynamic_overwrite_matches_promoted_partition_values(spark, sql_catalog):
    identifier = "default.dynamic_overwrite_promoted_partition"
    table_name = "iceberg_dynamic_overwrite_promoted_partition"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "part", IntegerType(), required=False),
            NestedField(3, "value", StringType(), required=False),
        ),
        partition_spec=PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "part")),
    )
    try:
        table.append(
            pa.table(
                {
                    "id": pa.array([1, 2], type=pa.int64()),
                    "part": pa.array([7, 8], type=pa.int32()),
                    "value": pa.array(["replace", "keep"], type=pa.string()),
                }
            )
        )
        table.update_schema().update_column("part", LongType()).commit()

        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        location = escape_sql_string_literal(table.location())
        spark.sql(f"CREATE TABLE {table_name} USING iceberg LOCATION '{location}'")
        spark.createDataFrame(
            [(3, 7, "replacement")],
            schema="id BIGINT, part BIGINT, value STRING",
        ).writeTo(table_name).overwritePartitions()

        rows = spark.table(table_name).select("id", "part", "value").orderBy("id").collect()
        assert [tuple(row) for row in rows] == [
            (2, 8, "keep"),
            (3, 7, "replacement"),
        ]
        external_table = StaticTable.from_metadata(
            table.location(),
            properties=pyiceberg_file_io_properties(),
        )
        rewritten_manifest = next(
            manifest
            for manifest in external_table.current_snapshot().manifests(external_table.io)
            if manifest.deleted_files_count
        )
        with AvroFile(external_table.io.new_input(rewritten_manifest.manifest_path)) as manifest:
            manifest_schema = json.loads(manifest.header.meta["schema"])
        part_field = next(field for field in manifest_schema["fields"] if field["name"] == "part")
        assert part_field["type"] == "long"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        sql_catalog.drop_table(identifier)


def test_iceberg_v1_dynamic_overwrite_writes_v1_metadata_shapes(spark, tmp_path):
    table_name = "iceberg_v1_dynamic_partition_overwrite"
    location = tmp_path / table_name
    escaped_location = escape_sql_string_literal(str(location))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, category STRING, value BIGINT)
        USING iceberg
        PARTITIONED BY (category)
        LOCATION '{escaped_location}'
        TBLPROPERTIES ('format-version' = '1')
        """
    )
    try:
        schema = "id BIGINT, category STRING, value BIGINT"
        spark.createDataFrame(
            [(1, "A", 10), (2, "B", 20), (3, "A", 30)],
            schema=schema,
        ).writeTo(table_name).append()
        spark.createDataFrame([(4, "A", 40)], schema=schema).writeTo(table_name).overwritePartitions()

        assert _rows(spark, table_name) == [(2, "B", 20), (4, "A", 40)]
        assert len(_live_data_file_paths(location)) == 2

        metadata_dir = location / "metadata"
        version = int((metadata_dir / "version-hint.text").read_text(encoding="utf-8"))
        metadata = json.loads((metadata_dir / f"v{version}.metadata.json").read_text(encoding="utf-8"))
        assert metadata["format-version"] == 1
        assert metadata["schema"]["schema-id"] == 0
        assert metadata["partition-spec"] == [
            {"source-id": 2, "field-id": 1000, "name": "category", "transform": "identity"}
        ]
        assert metadata["table-uuid"]
        assert "last-sequence-number" not in metadata
        assert metadata["refs"]["main"]["snapshot-id"] == metadata["current-snapshot-id"]
        assert all("sequence-number" not in snapshot for snapshot in metadata["snapshots"])
        assert metadata["snapshots"][-1]["summary"]["operation"] == "overwrite"

        external_table = StaticTable.from_metadata(
            location.as_uri(),
            properties=pyiceberg_file_io_properties(),
        )
        current_snapshot = external_table.current_snapshot()
        with AvroFile(external_table.io.new_input(current_snapshot.manifest_list)) as manifest_list:
            manifest_list_schema = json.loads(manifest_list.header.meta["avro.schema"])
        assert [field["name"] for field in manifest_list_schema["fields"]] == [
            "manifest_path",
            "manifest_length",
            "partition_spec_id",
            "added_snapshot_id",
            "added_files_count",
            "existing_files_count",
            "deleted_files_count",
            "added_rows_count",
            "existing_rows_count",
            "deleted_rows_count",
            "partitions",
            "key_metadata",
        ]

        manifest_path = current_snapshot.manifests(external_table.io)[0].manifest_path
        with AvroFile(external_table.io.new_input(manifest_path)) as manifest:
            manifest_schema = json.loads(manifest.header.meta["avro.schema"])
        snapshot_id = next(field for field in manifest_schema["fields"] if field["name"] == "snapshot_id")
        assert snapshot_id["type"] == ["null", "long"]
        data_file = next(field for field in manifest_schema["fields"] if field["name"] == "data_file")
        assert [field["name"] for field in data_file["type"]["fields"]] == [
            "file_path",
            "file_format",
            "partition",
            "record_count",
            "file_size_in_bytes",
            "block_size_in_bytes",
            "column_sizes",
            "value_counts",
            "null_value_counts",
            "nan_value_counts",
            "lower_bounds",
            "upper_bounds",
            "key_metadata",
            "split_offsets",
            "sort_order_id",
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_iceberg_appends_after_legacy_v1_metadata(spark, sql_catalog):
    identifier = "default.legacy_v1_append"
    table_name = "iceberg_legacy_v1_append"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "value", StringType(), required=False),
        ),
        properties={"format-version": "1"},
    )
    try:
        table.append(
            pa.table(
                {
                    "id": pa.array([1], type=pa.int64()),
                    "value": pa.array(["first"], type=pa.string()),
                }
            )
        )
        with table.io.new_input(table.metadata_location).open() as stream:
            metadata = json.load(stream)
        for field in (
            "schemas",
            "current-schema-id",
            "partition-specs",
            "default-spec-id",
            "last-partition-id",
            "refs",
        ):
            metadata.pop(field, None)
        metadata["schema"].pop("schema-id", None)
        with table.io.new_output(table.metadata_location).create(overwrite=True) as stream:
            stream.write(json.dumps(metadata).encode())

        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        location = escape_sql_string_literal(table.location())
        spark.sql(f"CREATE TABLE {table_name} USING iceberg LOCATION '{location}'")
        spark.createDataFrame(
            [(2, "second")],
            schema="id BIGINT, value STRING",
        ).writeTo(table_name).append()

        rows = spark.table(table_name).select("id", "value").orderBy("id").collect()
        assert [tuple(row) for row in rows] == [(1, "first"), (2, "second")]
        external_table = StaticTable.from_metadata(
            table.location(),
            properties=pyiceberg_file_io_properties(),
        )
        external_rows = sorted((row["id"], row["value"]) for row in external_table.scan().to_arrow().to_pylist())
        assert external_rows == [(1, "first"), (2, "second")]
        assert external_table.metadata.format_version == 1
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        sql_catalog.drop_table(identifier)


def test_iceberg_v1_append_preserves_non_main_snapshot_ref(spark, sql_catalog):
    identifier = "default.v1_snapshot_ref"
    table_name = "iceberg_v1_snapshot_ref"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(NestedField(1, "id", LongType(), required=False)),
        properties={"format-version": "1"},
    )
    try:
        table.append(pa.table({"id": pa.array([1], type=pa.int64())}))
        branch_snapshot_id = table.current_snapshot().snapshot_id
        table.manage_snapshots().create_branch(branch_snapshot_id, "audit").commit()

        location = escape_sql_string_literal(table.location())
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        spark.sql(f"CREATE TABLE {table_name} USING iceberg LOCATION '{location}'")
        spark.createDataFrame([(2,)], schema="id BIGINT").writeTo(table_name).append()

        external_table = StaticTable.from_metadata(
            table.location(),
            properties=pyiceberg_file_io_properties(),
        )
        assert external_table.snapshot_by_name("audit").snapshot_id == branch_snapshot_id
        assert external_table.current_snapshot().snapshot_id != branch_snapshot_id
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        sql_catalog.drop_table(identifier)


def test_iceberg_dynamic_overwrite_option_preserves_other_partitions(spark, tmp_path):
    table_name = "iceberg_dynamic_overwrite_option"
    location = tmp_path / table_name
    _create_partitioned_table(spark, table_name, location)
    try:
        spark.createDataFrame([(1, "A", 10), (2, "B", 20)], "id BIGINT, category STRING, value BIGINT").writeTo(
            table_name
        ).append()
        original_files = _live_data_file_paths(location)
        spark.createDataFrame([(3, "A", 30)], "id BIGINT, category STRING, value BIGINT").writeTo(table_name).option(
            "overwrite-mode", "dynamic"
        ).overwrite(F.lit(True))
        assert _rows(spark, table_name) == [(2, "B", 20), (3, "A", 30)]
        assert original_files & _live_data_file_paths(location)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
