# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

from __future__ import annotations

import json
import math
import struct
from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pyspark.sql.functions as F  # noqa: N812
import pytest
from pyiceberg.avro.file import AvroFile
from pyiceberg.manifest import DataFile, DataFileContent, FileFormat, ManifestContent, read_manifest_list
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import StaticTable
from pyiceberg.table.sorting import NullOrder, SortDirection, SortField, SortOrder
from pyiceberg.transforms import BucketTransform, DayTransform, IdentityTransform
from pyiceberg.typedef import Record
from pyiceberg.types import (
    DoubleType,
    FixedType,
    FloatType,
    IntegerType,
    LongType,
    NestedField,
    TimestampType,
    UUIDType,
)

from pysail.testing._dev.spark.steps.iceberg import (
    _current_deletion_vectors,
    _current_snapshot,
    _find_latest_metadata,
    _latest_metadata_path,
    _pyarrow_input_file,
)
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.iceberg.utils import (
    WindowsLocalPyArrowFileIO,
    _current_manifest_entries,
    _local_file_path,
    pyiceberg_file_io_properties,
)


@pytest.mark.parametrize("format_version", [2, 3])
def test_cow_bucket_pruning_without_metrics(spark, sql_catalog, tmp_path, format_version):
    name = "cow_bucket_pruning"
    updated_id = 7
    table = sql_catalog.create_table(
        f"default.{name}",
        Schema(NestedField(1, "id", LongType(), required=False), NestedField(2, "value", LongType(), required=False)),
        partition_spec=PartitionSpec(PartitionField(1, 1000, BucketTransform(16), "id_bucket")),
        properties={"format-version": "2", "write.metadata.metrics.default": "none"},
    )
    moved = []
    try:
        table.append(pa.table({"id": list(range(128)), "value": list(range(128))}))
        files = table.inspect.files().to_pylist()
        assert all(not file["lower_bounds"] for file in files)
        bucket = BucketTransform(16).transform(LongType())(updated_id)
        for index, file in enumerate(files):
            if file["partition"]["id_bucket"] != bucket:
                path = _local_file_path(file["file_path"])
                backup = tmp_path / f"unread-{index}.parquet"
                path.rename(backup)
                moved.append((path, backup))
        assert moved
        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{table.location()}'")
        if format_version == 3:
            spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('format-version'='3')")
        spark.sql(f"UPDATE {name} SET value=-1 WHERE id={updated_id}").collect()
        for path, backup in moved:
            backup.rename(path)
        moved.clear()
        assert [tuple(row) for row in spark.table(name).orderBy("id").collect()] == [
            (i, -1 if i == updated_id else i) for i in range(128)
        ]
    finally:
        for path, backup in moved:
            backup.rename(path)
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        sql_catalog.drop_table(f"default.{name}")


@pytest.mark.parametrize("format_version", [2, 3])
@pytest.mark.parametrize("include_null", [False, True])
@pytest.mark.parametrize("whole_day", [False, True])
def test_cow_day_metadata_delete_without_metrics(spark, sql_catalog, tmp_path, format_version, include_null, whole_day):
    name = "cow_day_delete"
    table = sql_catalog.create_table(
        f"default.{name}",
        Schema(NestedField(1, "id", LongType(), required=False), NestedField(2, "ts", TimestampType(), required=False)),
        partition_spec=PartitionSpec(PartitionField(2, 1000, DayTransform(), "day")),
        properties={"format-version": "2", "write.metadata.metrics.default": "none"},
    )
    moved = []
    try:
        table.append(
            pa.table(
                {
                    "id": [1, 2, 3, 4],
                    "ts": pa.array(
                        [datetime(2026, 1, 1), datetime(2026, 1, 1, 23, 59), datetime(2026, 1, 2), None],  # noqa: DTZ001
                        type=pa.timestamp("us"),
                    ),
                }
            )
        )
        path = _local_file_path(table.location())
        for index, file in enumerate(table.inspect.files().to_pylist()):
            assert not file["lower_bounds"]
            if not whole_day:
                continue
            source = _local_file_path(file["file_path"])
            backup = tmp_path / f"unread-{index}.parquet"
            source.rename(backup)
            moved.append((source, backup))
        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{table.location()}'")
        if format_version == 3:
            spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('format-version'='3')")
        start = "2026-01-01" if whole_day else "2026-01-01 12:00:00"
        condition = f"ts >= TIMESTAMP_NTZ '{start}' AND ts < TIMESTAMP_NTZ '2026-01-02'"
        if include_null:
            condition = f"({condition}) OR ts IS NULL"
        spark.sql(f"DELETE FROM {name} WHERE {condition}").collect()
        for source, backup in moved:
            backup.rename(source)
        moved.clear()
        expected = ([] if whole_day else [1]) + [3] + ([] if include_null else [4])
        assert [row.id for row in spark.table(name).orderBy("id").collect()] == expected
        assert all(entry.data_file.record_count == 1 for entry in _current_manifest_entries(path, ManifestContent.DATA))
    finally:
        for source, backup in moved:
            backup.rename(source)
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        sql_catalog.drop_table(f"default.{name}")


@pytest.mark.parametrize("format_version", [2, 3])
def test_cow_output_partition_sort_and_compression(spark, sql_catalog, format_version):
    name = "cow_sorted_output"
    table = sql_catalog.create_table(
        f"default.{name}",
        Schema(
            *[NestedField(i, column, LongType(), required=False) for i, column in enumerate(["id", "value", "part"], 1)]
        ),
        partition_spec=PartitionSpec(PartitionField(3, 1000, IdentityTransform(), "part")),
        sort_order=SortOrder(
            SortField(
                source_id=2,
                transform=IdentityTransform(),
                direction=SortDirection.DESC,
                null_order=NullOrder.NULLS_FIRST,
            )
        ),
        properties={"format-version": "2"},
    )
    try:
        for offset in range(3):
            table.append(
                pa.table(
                    {"id": [offset * 2, offset * 2 + 1], "value": pa.array([offset, None], pa.int64()), "part": [0, 0]}
                )
            )
        path = _local_file_path(table.location())
        before = _find_latest_metadata(path)
        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{table.location()}'")
        if format_version == 3:
            spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('format-version'='3')")
        spark.sql(f"UPDATE {name} SET value=value+10").collect()
        files = _current_manifest_entries(path, ManifestContent.DATA)
        assert len(files) == 1
        file = files[0].data_file
        assert file.sort_order_id == before["default-sort-order-id"]
        parquet = pq.ParquetFile(_local_file_path(file.file_path))
        assert parquet.read(columns=["value"]).column("value").to_pylist() == [None, None, None, 12, 11, 10]
        assert parquet.metadata.row_group(0).column(0).compression == "ZSTD"
        assert file.file_size_in_bytes == _local_file_path(file.file_path).stat().st_size
        assert [row.id for row in spark.table(name).orderBy("id").collect()] == list(range(6))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        sql_catalog.drop_table(f"default.{name}")


def test_iceberg_writer_options_override_properties_and_roll_files(spark, tmp_path):
    path = tmp_path / "rolling"
    row_count = 2200
    spark.sql(f"""CREATE TABLE rolling_files (id BIGINT, payload STRING) USING iceberg LOCATION '{path.as_uri()}'
        TBLPROPERTIES ('write.parquet.compression-codec'='snappy', 'write.target-file-size-bytes'='536870912')""")
    try:
        spark.range(row_count).selectExpr("id", "repeat(sha2(cast(id AS STRING),256),16) AS payload").coalesce(
            1
        ).write.format("iceberg").mode("append").option("compression-codec", "uncompressed").option(
            "target-file-size-bytes", "32768"
        ).save(path.as_uri())
        files = _current_manifest_entries(path, ManifestContent.DATA)
        assert len(files) > 1
        assert sum(entry.data_file.record_count for entry in files) == row_count
        assert all(0 < entry.data_file.record_count < row_count for entry in files)
        for entry in files:
            file = entry.data_file
            parquet = pq.ParquetFile(_local_file_path(file.file_path))
            assert parquet.metadata.row_group(0).column(0).compression == "UNCOMPRESSED"
            assert parquet.metadata.num_rows == file.record_count
            assert _local_file_path(file.file_path).stat().st_size == file.file_size_in_bytes
        assert [row.id for row in spark.table("rolling_files").orderBy("id").collect()] == list(range(row_count))
    finally:
        spark.sql("DROP TABLE IF EXISTS rolling_files")


@pytest.mark.parametrize("mode", [None, "none", "counts", "truncate(4)", "full"])
def test_file_metrics_modes_preserve_conservative_long_bounds(spark, tmp_path, mode):
    path = tmp_path / "metrics"
    properties = "'write.metadata.metrics.column.id'='full', 'write.metadata.metrics.column.st.x'='counts'"
    if mode is not None:
        properties += f", 'write.metadata.metrics.default'='{mode}'"
    spark.sql(f"""CREATE TABLE file_metrics (id BIGINT, s STRING, b BINARY, st STRUCT<x: STRING>)
        USING iceberg LOCATION '{path.as_uri()}' TBLPROPERTIES ({properties})""")
    lower_text, upper_text = "界😀" + "a" * 80, "界😀" + "z" * 80
    lower_binary, upper_binary = b"\x01\xff" * 40, b"\x02\xff" * 40
    rows = [
        (1, lower_text, lower_binary, (lower_text,)),
        (2, upper_text, upper_binary, (upper_text,)),
        (3, None, None, None),
    ]
    try:
        spark.createDataFrame(rows, "id LONG, s STRING, b BINARY, st STRUCT<x: STRING>").coalesce(1).write.format(
            "iceberg"
        ).mode("append").save(path.as_uri())
        entries = _current_manifest_entries(path, ManifestContent.DATA)
        assert len(entries) == 1
        file = entries[0].data_file
        count_ids = {1, 5} if mode == "none" else {1, 2, 3, 5}
        assert set(file.column_sizes) == count_ids
        assert file.value_counts == dict.fromkeys(count_ids, len(rows))
        assert file.null_value_counts == {field_id: int(field_id != 1) for field_id in count_ids}
        assert file.lower_bounds[1] == (1).to_bytes(8, "little", signed=True)
        assert file.upper_bounds[1] == (3).to_bytes(8, "little", signed=True)
        if mode in {"none", "counts"}:
            assert set(file.lower_bounds) == set(file.upper_bounds) == {1}
        else:
            assert set(file.lower_bounds) == set(file.upper_bounds) == {1, 2, 3}
            if mode == "full":
                expected = (lower_text, upper_text, lower_binary, upper_binary)
            else:
                width = 16 if mode is None else 4
                expected = (
                    lower_text[:width],
                    upper_text[: width - 1] + "{",
                    lower_binary[:width],
                    upper_binary[: width - 2] + b"\x03",
                )
            assert (file.lower_bounds[2].decode(), file.upper_bounds[2].decode()) == expected[:2]
            assert (file.lower_bounds[3], file.upper_bounds[3]) == expected[2:]
        actual = spark.read.format("iceberg").load(path.as_uri())
        assert [row.id for row in actual.where(actual.s == upper_text).collect()] == [2]
        assert [row.id for row in actual.where(actual.b == F.lit(upper_binary)).collect()] == [2]
        assert [row.id for row in actual.orderBy("id").collect()] == [1, 2, 3]
    finally:
        spark.sql("DROP TABLE IF EXISTS file_metrics")


@pytest.mark.parametrize("nested", [False, True])
def test_overwrite_schema_preserves_variant_storage(spark, tmp_path, nested):
    path = tmp_path / "variant_overwrite"
    value = "parse_json('{\"x\":2}')"
    column = "v"
    if nested:
        value = f"named_struct('v', {value})"
        column = "v.v"
    frame = spark.sql(f"SELECT 2 AS id, {value} AS v")
    variant_type = "STRUCT<v: VARIANT>" if nested else "VARIANT"
    spark.sql(f"""CREATE TABLE overwrite_variant (id INT, v {variant_type}) USING iceberg
        LOCATION '{path.as_uri()}' TBLPROPERTIES ('format-version'='3')""")
    try:
        frame.write.format("iceberg").mode("append").save(path.as_uri())
        before = _find_latest_metadata(path)
        frame.write.format("iceberg").mode("overwrite").option("overwriteSchema", "true").save(path.as_uri())
        after = _find_latest_metadata(path)
        schema = next(schema for schema in after["schemas"] if schema["schema-id"] == after["current-schema-id"])
        field = schema["fields"][1]
        if nested:
            field = field["type"]["fields"][0]
        assert field["type"] == "variant"
        assert after["last-column-id"] == before["last-column-id"]
        assert spark.read.format("iceberg").load(path.as_uri()).selectExpr("id", f"to_json({column})").collect() == [
            (2, '{"x":2}')
        ]
        for entry in _current_manifest_entries(path, ManifestContent.DATA):
            arrow_field = pq.ParquetFile(_local_file_path(entry.data_file.file_path)).schema_arrow.field("v")
            if nested:
                arrow_field = arrow_field.type.field("v")
            assert arrow_field.metadata[b"PARQUET:field_id"] == str(field["id"]).encode()
            assert all(b"PARQUET:field_id" not in (child.metadata or {}) for child in arrow_field.type)
    finally:
        spark.sql("DROP TABLE IF EXISTS overwrite_variant")


@pytest.mark.parametrize("format_version", [2, 3])
def test_uuid_and_fixed16_have_distinct_parquet_annotations(spark, sql_catalog, format_version):
    identifier = "default.uuid_annotations"
    table = sql_catalog.create_table(
        identifier,
        Schema(NestedField(1, "u", UUIDType(), required=False), NestedField(2, "f", FixedType(16), required=False)),
        properties={"format-version": "2"},
    )
    try:
        spark.sql(f"CREATE TABLE uuid_annotations USING iceberg LOCATION '{table.location()}'")
        if format_version == 3:
            spark.sql("ALTER TABLE uuid_annotations SET TBLPROPERTIES ('format-version'='3')")
        values = [(bytes.fromhex("00112233445566778899aabbccddeeff"), b"abcdefghijklmnop")]
        spark.createDataFrame(values, "u BINARY, f BINARY").write.format("iceberg").mode("append").save(
            table.location()
        )
        path = _local_file_path(table.location())
        for entry in _current_manifest_entries(path, ManifestContent.DATA):
            schema = pq.ParquetFile(_local_file_path(entry.data_file.file_path)).schema
            assert [(column.physical_type, column.logical_type.type) for column in schema] == [
                ("FIXED_LEN_BYTE_ARRAY", "UUID"),
                ("FIXED_LEN_BYTE_ARRAY", "NONE"),
            ]
        frame = spark.read.format("iceberg").load(table.location())
        assert [tuple(row) for row in frame.collect()] == values
        copy_path = path.parent / "uuid_copy"
        frame.write.format("iceberg").save(copy_path.as_uri())
        metadata = _find_latest_metadata(copy_path)
        schema = next(schema for schema in metadata["schemas"] if schema["schema-id"] == metadata["current-schema-id"])
        assert [field["type"] for field in schema["fields"]] == ["uuid", "fixed[16]"]
        assert [tuple(row) for row in spark.read.format("iceberg").load(copy_path.as_uri()).collect()] == values
        frame.write.format("iceberg").mode("overwrite").option("overwriteSchema", "true").save(table.location())
        metadata = _find_latest_metadata(path)
        schema = next(schema for schema in metadata["schemas"] if schema["schema-id"] == metadata["current-schema-id"])
        assert [field["type"] for field in schema["fields"]] == ["uuid", "fixed[16]"]
        assert [tuple(row) for row in spark.read.format("iceberg").load(table.location()).collect()] == values
    finally:
        spark.sql("DROP TABLE IF EXISTS uuid_annotations")
        sql_catalog.drop_table(identifier)


def test_deletion_vectors_share_puffin_and_preserve_siblings_after_replacement(spark, tmp_path):
    path = tmp_path / "packed_vectors"
    row_count = 20000
    spark.sql(f"""CREATE TABLE packed_vectors (id BIGINT) USING iceberg LOCATION '{path.as_uri()}'
        TBLPROPERTIES ('format-version'='3', 'write.target-file-size-bytes'='1', 'write.delete.mode'='merge-on-read')""")
    try:
        spark.range(row_count).coalesce(1).writeTo("packed_vectors").append()
        spark.sql("DELETE FROM packed_vectors WHERE id % 1000 = 0").collect()
        first_vectors = _current_deletion_vectors(path)
        files = [entry.data_file for entry in _current_manifest_entries(path, ManifestContent.DELETES)]
        expected_deletes = row_count // 1000
        assert len(files) == len(first_vectors) == expected_deletes
        assert sum(map(len, first_vectors.values())) == expected_deletes
        puffins = {file.file_path for file in files}
        assert len(puffins) < len(files)
        first_snapshot = _current_snapshot(_find_latest_metadata(path))
        assert int(first_snapshot["summary"]["total-delete-files"]) == len(files)
        assert int(first_snapshot["summary"]["added-delete-files"]) == len(files)
        spark.sql("DELETE FROM packed_vectors WHERE id=1").collect()
        next_vectors = _current_deletion_vectors(path)
        assert len(next_vectors) == len(first_vectors)
        assert sum(map(len, next_vectors.values())) == expected_deletes + 1
        assert sum(first_vectors[target] != positions for target, positions in next_vectors.items()) == 1
        assert all(_local_file_path(puffin).exists() for puffin in puffins)
        expected = [i for i in range(row_count) if i % 1000 and i != 1]
        assert [row.id for row in spark.table("packed_vectors").orderBy("id").collect()] == expected
        history = (
            spark.read.format("iceberg").option("snapshot-id", str(first_snapshot["snapshot-id"])).load(path.as_uri())
        )
        assert [row.id for row in history.orderBy("id").collect()] == [i for i in range(row_count) if i % 1000]
    finally:
        spark.sql("DROP TABLE IF EXISTS packed_vectors")


@pytest.mark.parametrize(
    ("key", "value", "match"),
    [
        (
            "write.parquet.compression-codec",
            "bogus_codec",
            "Unsupported Iceberg Parquet compression codec: bogus_codec",
        ),
        (
            "write.parquet.row-group-size-bytes",
            "0",
            "Iceberg write.parquet.row-group-size-bytes must be positive",
        ),
        (
            "write.format.default",
            "avro",
            "unsupported Iceberg write file format avro for write.format.default",
        ),
        (
            "write.delete.format.default",
            "orc",
            "unsupported Iceberg write file format orc for write.delete.format.default",
        ),
        (
            "write.metadata.compression-codec",
            "lz4",
            "Unsupported Iceberg metadata compression codec: lz4",
        ),
        (
            "format-version",
            "99",
            "cannot use unsupported Iceberg table format version v99",
        ),
    ],
)
def test_iceberg_rejects_invalid_write_table_properties(spark, tmp_path, key, value, match):
    path = tmp_path / f"invalid_prop_{key.replace('.', '_')}"
    try:
        with pytest.raises(Exception, match=match):
            spark.sql(
                f"CREATE TABLE invalid_write_prop USING iceberg LOCATION '{path.as_uri()}' "
                f"TBLPROPERTIES ('{key}'='{value}') AS SELECT 1 AS id"
            ).collect()
    finally:
        spark.sql("DROP TABLE IF EXISTS invalid_write_prop")


def test_iceberg_rejects_invalid_overwrite_mode(spark, tmp_path):
    path = tmp_path / "invalid_overwrite_mode"
    spark.range(1).write.format("iceberg").save(path.as_uri())
    with pytest.raises(Exception, match="Invalid Iceberg overwrite-mode: bogus_mode"):
        spark.range(1).write.format("iceberg").mode("overwrite").option("overwrite-mode", "bogus_mode").save(
            path.as_uri()
        )


def test_iceberg_row_group_sizing_honors_bytes_without_1m_row_cap(spark, tmp_path):
    name = "iceberg_row_group_bytes"
    ctas_name = "iceberg_row_group_bytes_ctas"
    path = tmp_path / name
    ctas_path = tmp_path / ctas_name
    location = escape_sql_string_literal(str(path))
    ctas_location = escape_sql_string_literal(str(ctas_path))
    row_count = 1_100_000
    expected_sum = row_count * (row_count - 1) // 2
    spark.sql(f"CREATE TABLE {name} (id INT) USING iceberg LOCATION '{location}'")
    try:
        # Default write.parquet.row-group-size-bytes (128 MiB) must keep >1,048,576 narrow rows in one row group.
        spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ CAST(id AS INT) FROM range({row_count})").collect()
        entries = _current_manifest_entries(path, ManifestContent.DATA)
        assert len(entries) == 1
        assert entries[0].data_file.record_count == row_count
        parquet = pq.ParquetFile(_local_file_path(entries[0].data_file.file_path))
        assert parquet.metadata.num_row_groups == 1
        assert parquet.metadata.row_group(0).num_rows == row_count
        assert len(entries[0].data_file.split_offsets or []) == 1

        summary = spark.sql(f"SELECT COUNT(*), MIN(id), MAX(id), SUM(CAST(id AS BIGINT)) FROM {name}").first()
        assert tuple(summary) == (row_count, 0, row_count - 1, expected_sum)

        static_table = StaticTable.from_metadata(
            _latest_metadata_path(path).as_uri(), properties=pyiceberg_file_io_properties()
        )
        assert static_table.scan().to_arrow().num_rows == row_count

        # CTAS with an explicit larger byte target also skips the 1,048,576-row cap.
        spark.sql(
            f"CREATE TABLE {ctas_name} USING iceberg LOCATION '{ctas_location}' "
            f"TBLPROPERTIES ('write.parquet.row-group-size-bytes'='268435456') "
            f"AS SELECT /*+ COALESCE(1) */ CAST(id AS INT) AS id FROM range({row_count})"
        ).collect()
        ctas_entries = _current_manifest_entries(ctas_path, ManifestContent.DATA)
        assert len(ctas_entries) == 1
        ctas_parquet = pq.ParquetFile(_local_file_path(ctas_entries[0].data_file.file_path))
        assert ctas_parquet.metadata.num_row_groups == 1
        assert ctas_parquet.metadata.row_group(0).num_rows == row_count

        # Reducing write.parquet.row-group-size-bytes must split the same narrow input into multiple row groups.
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('write.parquet.row-group-size-bytes'='524288')")
        spark.sql(
            f"INSERT OVERWRITE {name} SELECT /*+ COALESCE(1) */ CAST(id AS INT) FROM range({row_count})"
        ).collect()
        entries = _current_manifest_entries(path, ManifestContent.DATA)
        assert len(entries) == 1
        assert entries[0].data_file.record_count == row_count
        parquet = pq.ParquetFile(_local_file_path(entries[0].data_file.file_path))
        assert parquet.metadata.num_row_groups > 1
        row_group_counts = [parquet.metadata.row_group(i).num_rows for i in range(parquet.metadata.num_row_groups)]
        assert sum(row_group_counts) == row_count
        assert all(count < 1_048_576 for count in row_group_counts)
        assert len(entries[0].data_file.split_offsets or []) == parquet.metadata.num_row_groups

        summary = spark.sql(f"SELECT COUNT(*), MIN(id), MAX(id), SUM(CAST(id AS BIGINT)) FROM {name}").first()
        assert tuple(summary) == (row_count, 0, row_count - 1, expected_sum)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {ctas_name}")
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def _raw_manifest_nan_schema_and_counts(table_path):
    metadata = _find_latest_metadata(table_path)
    snapshot = _current_snapshot(metadata)
    io = WindowsLocalPyArrowFileIO()
    results = []
    for manifest in read_manifest_list(_pyarrow_input_file(io, snapshot["manifest-list"])):
        if manifest.content != ManifestContent.DATA:
            continue
        with AvroFile(_pyarrow_input_file(io, manifest.manifest_path), None) as reader:
            avro_schema = json.loads(reader.header.meta["avro.schema"])
            entry_fields = [f["name"] for f in avro_schema["fields"]]
            status_idx = entry_fields.index("status")
            data_file_idx = entry_fields.index("data_file")
            data_file_fields = avro_schema["fields"][data_file_idx]["type"]["fields"]
            nan_idx = next(i for i, f in enumerate(data_file_fields) if f["name"] == "nan_value_counts")
            nan_field = data_file_fields[nan_idx]
            assert nan_field["field-id"] == 137
            item_fields = next(t["items"]["fields"] for t in nan_field["type"] if isinstance(t, dict))
            assert [(f["name"], f["field-id"]) for f in item_fields] == [("key", 138), ("value", 139)]
            results.extend(entry[data_file_idx][nan_idx] for entry in reader if entry[status_idx] != 2)
    return results


@pytest.mark.parametrize("format_version", [1, 2, 3])
def test_file_nan_value_counts_for_top_level_nested_and_edge_values(spark, tmp_path, format_version):
    name = f"iceberg_nan_counts_v{format_version}"
    path = tmp_path / name
    location = escape_sql_string_literal(str(path))
    spark.sql(
        f"""
        CREATE TABLE {name} (
            id INT,
            f FLOAT,
            d DOUBLE,
            s STRUCT<sf: FLOAT, sd: DOUBLE, si: INT>,
            arr ARRAY<DOUBLE>,
            m MAP<STRING, DOUBLE>
        ) USING iceberg
        LOCATION '{location}'
        TBLPROPERTIES ('format-version'='{format_version}')
        """
    )
    try:
        # 1. Mixed finite, NaN, NULL, NULL parent struct, infinities, and list/map NaNs
        spark.sql(
            f"""
            INSERT INTO {name}
            SELECT /*+ COALESCE(1) */ * FROM VALUES
                (1, CAST(1.5 AS FLOAT), CAST(2.5 AS DOUBLE),
                 named_struct('sf', CAST('NaN' AS FLOAT), 'sd', CAST('-Infinity' AS DOUBLE), 'si', 10),
                 array(CAST('NaN' AS DOUBLE), CAST(1.0 AS DOUBLE)), map('k', CAST('NaN' AS DOUBLE))),
                (2, CAST('NaN' AS FLOAT), CAST(NULL AS DOUBLE),
                 CAST(NULL AS STRUCT<sf: FLOAT, sd: DOUBLE, si: INT>),
                 array(CAST(2.0 AS DOUBLE)), map('k', CAST(2.0 AS DOUBLE))),
                (3, CAST(NULL AS FLOAT), CAST('NaN' AS DOUBLE),
                 named_struct('sf', CAST('NaN' AS FLOAT), 'sd', CAST('Infinity' AS DOUBLE), 'si', 20),
                 array(CAST('NaN' AS DOUBLE)), map('k', CAST('NaN' AS DOUBLE)))
            AS t(id, f, d, s, arr, m)
            """
        ).collect()

        entries = _current_manifest_entries(path, ManifestContent.DATA)
        assert len(entries) == 1
        data_file = entries[0].data_file
        metadata = _find_latest_metadata(path)
        fields = metadata["schemas"][-1]["fields"]
        f_id = next(f["id"] for f in fields if f["name"] == "f")
        d_id = next(f["id"] for f in fields if f["name"] == "d")
        s_fields = next(f["type"]["fields"] for f in fields if f["name"] == "s")
        sf_id = next(f["id"] for f in s_fields if f["name"] == "sf")
        sd_id = next(f["id"] for f in s_fields if f["name"] == "sd")

        # Top-level and struct-nested float/double fields record NaN counts; non-floats and list/map leaves do not.
        assert data_file.nan_value_counts == {f_id: 1, d_id: 1, sf_id: 2, sd_id: 0}
        assert data_file.lower_bounds[f_id] == struct.pack("<f", 1.5)
        assert data_file.upper_bounds[f_id] == struct.pack("<f", 1.5)
        assert data_file.lower_bounds[d_id] == struct.pack("<d", 2.5)
        assert data_file.upper_bounds[d_id] == struct.pack("<d", 2.5)
        assert sf_id not in (data_file.lower_bounds or {})
        assert sf_id not in (data_file.upper_bounds or {})
        assert data_file.lower_bounds[sd_id] == struct.pack("<d", float("-inf"))
        assert data_file.upper_bounds[sd_id] == struct.pack("<d", float("inf"))

        # Verify raw Avro manifest encoding for field 137 (nan_value_counts).
        raw_nan_maps = _raw_manifest_nan_schema_and_counts(path)
        assert raw_nan_maps == [{f_id: 1, d_id: 1, sf_id: 2, sd_id: 0}]

        # Verify metadata tables (.files and .entries) expose nan_value_counts and readable_metrics.
        for relation in ("files", "entries"):
            prefix = "data_file." if relation == "entries" else ""
            row = spark.table(f"{name}.{relation}").select(f"{prefix}nan_value_counts", "readable_metrics").first()
            assert row[0] == {f_id: 1, d_id: 1, sf_id: 2, sd_id: 0}
            rm = row.readable_metrics.asDict(recursive=True)
            assert rm["id"]["nan_value_count"] is None
            assert rm["f"]["nan_value_count"] == 1
            assert rm["f"]["lower_bound"] == 1.5
            assert rm["f"]["upper_bound"] == 1.5
            assert rm["d"]["nan_value_count"] == 1
            assert rm["d"]["lower_bound"] == 2.5
            assert rm["d"]["upper_bound"] == 2.5
            assert rm["s.sf"]["nan_value_count"] == 2
            assert rm["s.sf"]["lower_bound"] is None
            assert rm["s.sf"]["upper_bound"] is None
            assert rm["s.sd"]["nan_value_count"] == 0
            assert rm["s.sd"]["lower_bound"] == float("-inf")
            assert rm["s.sd"]["upper_bound"] == float("inf")
            assert rm["arr.element"]["nan_value_count"] is None
            assert rm["m.value"]["nan_value_count"] is None

        # Independent PyIceberg readback succeeds.
        static_table = StaticTable.from_metadata(
            _latest_metadata_path(path).as_uri(), properties=pyiceberg_file_io_properties()
        )
        assert static_table.scan().to_arrow().num_rows == 3

        # 2. All-NaN, all-NULL, and signed-zero files
        edge_name = f"{name}_edges"
        edge_path = tmp_path / edge_name
        edge_location = escape_sql_string_literal(str(edge_path))
        spark.sql(
            f"""
            CREATE TABLE {edge_name} (f FLOAT, d DOUBLE) USING iceberg
            LOCATION '{edge_location}'
            TBLPROPERTIES ('format-version'='{format_version}')
            """
        )
        try:
            spark.sql(
                f"INSERT INTO {edge_name} SELECT /*+ COALESCE(1) */ * FROM VALUES "
                "(CAST('NaN' AS FLOAT), CAST('NaN' AS DOUBLE)), "
                "(CAST('NaN' AS FLOAT), CAST('NaN' AS DOUBLE)) AS t(f, d)"
            ).collect()
            spark.sql(
                f"INSERT INTO {edge_name} SELECT /*+ COALESCE(1) */ * FROM VALUES "
                "(CAST(NULL AS FLOAT), CAST(NULL AS DOUBLE)), "
                "(CAST(NULL AS FLOAT), CAST(NULL AS DOUBLE)) AS t(f, d)"
            ).collect()
            spark.createDataFrame([(0.0, 0.0), (-0.0, -0.0)], "f FLOAT, d DOUBLE").coalesce(1).write.format(
                "iceberg"
            ).mode("append").save(edge_path.as_uri())

            edge_entries = _current_manifest_entries(edge_path, ManifestContent.DATA)
            assert len(edge_entries) == 3
            by_kind = {}
            for entry in edge_entries:
                df = entry.data_file
                if df.null_value_counts == {1: 2, 2: 2}:
                    by_kind["all_null"] = df
                elif df.nan_value_counts == {1: 2, 2: 2}:
                    by_kind["all_nan"] = df
                else:
                    by_kind["signed_zero"] = df
            assert set(by_kind) == {"all_null", "all_nan", "signed_zero"}

            # All-NULL records explicit 0 NaNs and omits bounds.
            assert by_kind["all_null"].nan_value_counts == {1: 0, 2: 0}
            assert not by_kind["all_null"].lower_bounds
            assert not by_kind["all_null"].upper_bounds

            # All-NaN records 2 NaNs and omits bounds (NaN is forbidden in bounds).
            assert by_kind["all_nan"].nan_value_counts == {1: 2, 2: 2}
            assert not by_kind["all_nan"].lower_bounds
            assert not by_kind["all_nan"].upper_bounds

            # Signed zero preserves -0.0 <= +0.0 total order in bounds.
            assert by_kind["signed_zero"].nan_value_counts == {1: 0, 2: 0}
            assert by_kind["signed_zero"].lower_bounds[1] == struct.pack("<f", -0.0)
            assert by_kind["signed_zero"].upper_bounds[1] == struct.pack("<f", 0.0)
            assert by_kind["signed_zero"].lower_bounds[2] == struct.pack("<d", -0.0)
            assert by_kind["signed_zero"].upper_bounds[2] == struct.pack("<d", 0.0)
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {edge_name}")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("mode", ["none", "counts", "truncate(4)", "full"])
def test_file_nan_value_counts_respect_metrics_modes(spark, tmp_path, mode):
    name = f"iceberg_nan_mode_{mode.replace('(', '_').replace(')', '')}"
    path = tmp_path / name
    location = escape_sql_string_literal(str(path))
    spark.sql(
        f"""
        CREATE TABLE {name} (
            f_default FLOAT,
            f_counts FLOAT,
            d_full DOUBLE,
            s STRUCT<sd_none: DOUBLE, sd_counts: DOUBLE>
        ) USING iceberg
        LOCATION '{location}'
        TBLPROPERTIES (
            'write.metadata.metrics.default'='{mode}',
            'write.metadata.metrics.column.f_counts'='counts',
            'write.metadata.metrics.column.d_full'='full',
            'write.metadata.metrics.column.s.sd_none'='none',
            'write.metadata.metrics.column.s.sd_counts'='counts'
        )
        """
    )
    try:
        spark.sql(
            f"""
            INSERT INTO {name}
            SELECT /*+ COALESCE(1) */ * FROM VALUES
                (CAST('NaN' AS FLOAT), CAST('NaN' AS FLOAT), CAST(1.0 AS DOUBLE),
                 named_struct('sd_none', CAST('NaN' AS DOUBLE), 'sd_counts', CAST('NaN' AS DOUBLE))),
                (CAST(2.0 AS FLOAT), CAST(3.0 AS FLOAT), CAST(4.0 AS DOUBLE),
                 named_struct('sd_none', CAST(5.0 AS DOUBLE), 'sd_counts', CAST(6.0 AS DOUBLE)))
            AS t(f_default, f_counts, d_full, s)
            """
        ).collect()

        entries = _current_manifest_entries(path, ManifestContent.DATA)
        assert len(entries) == 1
        df = entries[0].data_file
        metadata = _find_latest_metadata(path)
        fields = metadata["schemas"][-1]["fields"]
        f_default_id = next(f["id"] for f in fields if f["name"] == "f_default")
        f_counts_id = next(f["id"] for f in fields if f["name"] == "f_counts")
        d_full_id = next(f["id"] for f in fields if f["name"] == "d_full")
        s_fields = next(f["type"]["fields"] for f in fields if f["name"] == "s")
        sd_none_id = next(f["id"] for f in s_fields if f["name"] == "sd_none")
        sd_counts_id = next(f["id"] for f in s_fields if f["name"] == "sd_counts")

        expected_nan = {f_counts_id: 1, d_full_id: 0, sd_counts_id: 1}
        if mode != "none":
            expected_nan[f_default_id] = 1
        assert df.nan_value_counts == expected_nan
        assert sd_none_id not in (df.nan_value_counts or {})

        expected_bound_ids = {d_full_id}
        if mode in {"truncate(4)", "full"}:
            expected_bound_ids.add(f_default_id)
        assert set(df.lower_bounds or {}) == expected_bound_ids
        assert set(df.upper_bounds or {}) == expected_bound_ids

        # Unknown (mode=none) stays NULL in readable_metrics while zero stays 0.
        rm = spark.table(f"{name}.files").select("readable_metrics").first().readable_metrics.asDict(recursive=True)
        assert rm["s.sd_none"]["nan_value_count"] is None
        assert rm["s.sd_counts"]["nan_value_count"] == 1
        assert rm["d_full"]["nan_value_count"] == 0
        assert rm["f_default"]["nan_value_count"] == (None if mode == "none" else 1)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_dml_and_rewrite_data_files_populate_nan_value_counts(spark, tmp_path, sql_catalog):
    name = "iceberg_nan_dml_rewrite"
    identifier = f"default.{name}"
    table = sql_catalog.create_table(
        identifier,
        Schema(
            NestedField(1, "id", IntegerType()),
            NestedField(2, "f", FloatType()),
            NestedField(3, "d", DoubleType()),
        ),
        properties={"format-version": "2"},
    )
    try:
        # Append an older file with NO nan_value_counts recorded.
        old_path = tmp_path / "legacy_no_nan.parquet"
        arrow_schema = pa.schema(
            [
                pa.field("id", pa.int32(), metadata={b"PARQUET:field_id": b"1"}),
                pa.field("f", pa.float32(), metadata={b"PARQUET:field_id": b"2"}),
                pa.field("d", pa.float64(), metadata={b"PARQUET:field_id": b"3"}),
            ]
        )
        pq.write_table(
            pa.Table.from_arrays(
                [
                    pa.array([1, 2], pa.int32()),
                    pa.array([1.0, 2.0], pa.float32()),
                    pa.array([10.0, 20.0], pa.float64()),
                ],
                schema=arrow_schema,
            ),
            old_path,
        )
        with table.transaction() as tx, tx.update_snapshot().fast_append() as append:
            append.append_data_file(
                DataFile.from_args(
                    content=DataFileContent.DATA,
                    file_path=old_path.as_uri(),
                    file_format=FileFormat.PARQUET,
                    partition=Record(),
                    record_count=2,
                    file_size_in_bytes=old_path.stat().st_size,
                    spec_id=table.spec().spec_id,
                    value_counts={1: 2, 2: 2, 3: 2},
                    null_value_counts={1: 0, 2: 0, 3: 0},
                    lower_bounds={
                        1: struct.pack("<i", 1),
                        2: struct.pack("<f", 1.0),
                        3: struct.pack("<d", 10.0),
                    },
                    upper_bounds={
                        1: struct.pack("<i", 2),
                        2: struct.pack("<f", 2.0),
                        3: struct.pack("<d", 20.0),
                    },
                )
            )

        location = escape_sql_string_literal(table.location())
        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{location}'")

        # Append a Sail file with a NaN value and verify old vs new file metrics remain distinguishable.
        spark.sql(
            f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ * FROM VALUES "
            "(3, CAST('NaN' AS FLOAT), CAST(30.0 AS DOUBLE)), "
            "(4, CAST(4.0 AS FLOAT), CAST('NaN' AS DOUBLE)) AS t(id, f, d)"
        ).collect()
        file_rows = (
            spark.table(f"{name}.files")
            .select(
                "file_path",
                "nan_value_counts",
                "readable_metrics.f.nan_value_count",
                "readable_metrics.d.nan_value_count",
            )
            .collect()
        )
        assert len(file_rows) == 2
        old_row = next(r for r in file_rows if r.file_path.endswith("legacy_no_nan.parquet"))
        new_row = next(r for r in file_rows if not r.file_path.endswith("legacy_no_nan.parquet"))
        assert old_row.nan_value_counts is None
        assert old_row[2] is None
        assert old_row[3] is None
        assert new_row.nan_value_counts == {2: 1, 3: 1}
        assert new_row[2] == 1
        assert new_row[3] == 1

        # Copy-on-write UPDATE rewrites affected files with accurate nan_value_counts.
        spark.sql(f"UPDATE {name} SET f = CAST(5.0 AS FLOAT) WHERE id = 3").collect()
        updated_rows = spark.table(f"{name}.files").select("nan_value_counts", "record_count").collect()
        assert any(r.nan_value_counts == {2: 0, 3: 1} for r in updated_rows)

        # rewrite_data_files backfills nan_value_counts for the compacted legacy + new files.
        spark.sql(
            f"CALL system.rewrite_data_files(table => '{name}', options => map('min-input-files', '1'))"
        ).collect()
        compacted_entries = _current_manifest_entries(_local_file_path(table.location()), ManifestContent.DATA)
        assert len(compacted_entries) == 1
        assert compacted_entries[0].data_file.nan_value_counts == {2: 0, 3: 1}
        assert compacted_entries[0].data_file.lower_bounds[2] == struct.pack("<f", 1.0)
        assert compacted_entries[0].data_file.upper_bounds[2] == struct.pack("<f", 5.0)
        assert compacted_entries[0].data_file.lower_bounds[3] == struct.pack("<d", 10.0)
        assert compacted_entries[0].data_file.upper_bounds[3] == struct.pack("<d", 30.0)

        # Copy-on-write DELETE WHERE d < 100 preserves the NaN row (NaN < 100 is false).
        spark.sql(f"DELETE FROM {name} WHERE d < CAST(100.0 AS DOUBLE)").collect()
        remaining = spark.sql(f"SELECT id, f, d FROM {name}").collect()
        assert len(remaining) == 1
        assert remaining[0].id == 4
        assert remaining[0].f == 4.0
        assert math.isnan(remaining[0].d)
        after_delete = _current_manifest_entries(_local_file_path(table.location()), ManifestContent.DATA)
        assert len(after_delete) == 1
        assert after_delete[0].data_file.nan_value_counts == {2: 0, 3: 1}
        assert 3 not in (after_delete[0].data_file.lower_bounds or {})
        assert 3 not in (after_delete[0].data_file.upper_bounds or {})

        # Copy-on-write DELETE on a NaN-free Sail file removes the file via metadata when all rows match.
        spark.sql(f"DELETE FROM {name} WHERE f < CAST(10.0 AS FLOAT)").collect()
        assert spark.table(name).collect() == []
        assert _current_manifest_entries(_local_file_path(table.location()), ManifestContent.DATA) == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        sql_catalog.drop_table(identifier)
