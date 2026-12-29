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


@pytest.mark.suite(name="slow")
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


def _raw_delete_manifest_data_files(table_path):
    metadata = _find_latest_metadata(table_path)
    snapshot = _current_snapshot(metadata)
    io = WindowsLocalPyArrowFileIO()
    results = {}
    for manifest in read_manifest_list(_pyarrow_input_file(io, snapshot["manifest-list"])):
        if manifest.content != ManifestContent.DELETES:
            continue
        with AvroFile(_pyarrow_input_file(io, manifest.manifest_path), None) as reader:
            avro_schema = json.loads(reader.header.meta["avro.schema"])
            entry_fields = [f["name"] for f in avro_schema["fields"]]
            status_idx = entry_fields.index("status")
            data_file_idx = entry_fields.index("data_file")
            data_file_field_names = [f["name"] for f in avro_schema["fields"][data_file_idx]["type"]["fields"]]
            for entry in reader:
                if entry[status_idx] == 2:
                    continue
                record = dict(zip(data_file_field_names, entry[data_file_idx], strict=True))
                key = (record["file_path"], record.get("content_offset"))
                results[key] = record
    return results


def _assert_v2_position_delete_files(path, original_files, expected_deletes, granularity):
    entries = _current_manifest_entries(path, ManifestContent.DELETES)
    raw_by_key = _raw_delete_manifest_data_files(path)
    actual_deletes = set()
    for entry in entries:
        df = entry.data_file
        raw = raw_by_key[(df.file_path, None)]
        assert df.content == DataFileContent.POSITION_DELETES
        assert df.file_format == FileFormat.PARQUET
        local = _local_file_path(df.file_path)
        assert df.file_size_in_bytes == local.stat().st_size
        pq_file = pq.ParquetFile(local)
        assert pq_file.schema_arrow.names == ["file_path", "pos"]
        rows = pq_file.read().to_pylist()
        assert len(rows) == df.record_count > 0
        pairs = [(row["file_path"], row["pos"]) for row in rows]
        # Iceberg v2 requires position deletes within each file to be strictly ordered by (file_path, pos).
        assert pairs == sorted(pairs)
        assert len(pairs) == len(set(pairs))
        referenced_paths = {row["file_path"] for row in rows}
        if granularity == "file":
            assert len(referenced_paths) == 1
            only_path = next(iter(referenced_paths))
            assert raw.get("referenced_data_file") == only_path
            assert df.lower_bounds[2147483546].decode() == only_path
            assert df.upper_bounds[2147483546].decode() == only_path
            assert struct.unpack("<q", df.lower_bounds[2147483545])[0] == rows[0]["pos"]
            assert struct.unpack("<q", df.upper_bounds[2147483545])[0] == rows[-1]["pos"]
        else:
            assert raw.get("referenced_data_file") is None
            if len(referenced_paths) > 1:
                assert 2147483546 not in (df.lower_bounds or {})
                assert 2147483545 not in (df.lower_bounds or {})
            else:
                only_path = next(iter(referenced_paths))
                assert df.lower_bounds[2147483546].decode() == only_path
                assert df.upper_bounds[2147483546].decode() == only_path
        for row in rows:
            assert df.partition == original_files[row["file_path"]].data_file.partition
            pair = (row["file_path"], row["pos"])
            assert pair not in actual_deletes
            actual_deletes.add(pair)
    assert actual_deletes == expected_deletes
    return entries


@pytest.mark.parametrize("operation", ["delete", "update", "merge"])
def test_iceberg_delete_granularity_option_precedence_across_dml(spark, tmp_path, operation):
    cases = [
        ("default", None, None, "partition", 2),
        ("prop_part_opt_file", "partition", ("delete-granularity", "file"), "file", 4),
        ("prop_file_opt_part", "file", ("deleteGranularity", "Partition"), "partition", 2),
        ("case_insensitive_opt", "partition", ("DELETE-GRANULARITY", "FILE"), "file", 4),
    ]
    for suffix, table_prop, write_option, expected_granularity, expected_file_count in cases:
        base_name = f"del_gran_{operation}_{suffix}"
        override_name = f"{base_name}_override"
        path = tmp_path / base_name
        loc = escape_sql_string_literal(str(path))
        prop_clause = f", 'write.delete.granularity' = '{table_prop}'" if table_prop is not None else ""
        try:
            spark.sql(
                f"""
                CREATE TABLE {base_name} (id INT, val INT, part STRING)
                USING iceberg
                PARTITIONED BY (part)
                LOCATION '{loc}'
                TBLPROPERTIES (
                    'format-version' = '2',
                    'write.delete.mode' = 'merge-on-read',
                    'write.update.mode' = 'merge-on-read',
                    'write.merge.mode' = 'merge-on-read'
                    {prop_clause}
                )
                """
            )
            # 2 partitions ('A', 'B') x 2 data files each = 4 data files.
            spark.sql(
                f"INSERT INTO {base_name} SELECT /*+ COALESCE(1) */ * FROM VALUES "
                "(1, 10, 'A'), (2, 20, 'A'), (3, 30, 'B'), (4, 40, 'B')"
            ).collect()
            spark.sql(
                f"INSERT INTO {base_name} SELECT /*+ COALESCE(1) */ * FROM VALUES "
                "(5, 50, 'A'), (6, 60, 'A'), (7, 70, 'B'), (8, 80, 'B')"
            ).collect()
            original_files = {
                entry.data_file.file_path: entry for entry in _current_manifest_entries(path, ManifestContent.DATA)
            }
            assert len(original_files) == 4

            target_table = base_name
            if write_option is not None:
                opt_key, opt_val = write_option
                spark.sql(
                    f"CREATE TABLE {override_name} USING iceberg OPTIONS ('{opt_key}' = '{opt_val}') LOCATION '{loc}'"
                )
                target_table = override_name

            expected_deletes = set()
            for file_path in original_files:
                rows = pq.ParquetFile(_local_file_path(file_path)).read().to_pylist()
                expected_deletes.update((file_path, pos) for pos, row in enumerate(rows) if row["id"] in {1, 3, 5, 7})

            if operation == "delete":
                spark.sql(f"DELETE FROM {target_table} WHERE id IN (1, 3, 5, 7)").collect()
                expected_rows = [(2, 20, "A"), (4, 40, "B"), (6, 60, "A"), (8, 80, "B")]
            elif operation == "update":
                spark.sql(f"UPDATE {target_table} SET val = val + 100 WHERE id IN (1, 3, 5, 7)").collect()
                expected_rows = [
                    (1, 110, "A"),
                    (2, 20, "A"),
                    (3, 130, "B"),
                    (4, 40, "B"),
                    (5, 150, "A"),
                    (6, 60, "A"),
                    (7, 170, "B"),
                    (8, 80, "B"),
                ]
            else:
                spark.sql(
                    f"""
                    MERGE INTO {target_table} AS t
                    USING (SELECT * FROM VALUES (1, 100), (3, 300), (5, 500), (7, 700) AS s(id, delta)) AS src
                    ON t.id = src.id
                    WHEN MATCHED AND t.id IN (1, 5) THEN DELETE
                    WHEN MATCHED THEN UPDATE SET val = t.val + src.delta
                    """
                ).collect()
                expected_rows = [
                    (2, 20, "A"),
                    (3, 330, "B"),
                    (4, 40, "B"),
                    (6, 60, "A"),
                    (7, 770, "B"),
                    (8, 80, "B"),
                ]

            delete_entries = _assert_v2_position_delete_files(
                path, original_files, expected_deletes, expected_granularity
            )
            assert len(delete_entries) == expected_file_count

            # Write option must not mutate persisted Iceberg table properties.
            metadata = _find_latest_metadata(path)
            assert metadata["properties"].get("write.delete.granularity") == table_prop

            assert [tuple(r) for r in spark.table(base_name).orderBy("id").collect()] == expected_rows
            external = StaticTable.from_metadata(
                _latest_metadata_path(path).as_uri(), properties=pyiceberg_file_io_properties()
            )
            assert [tuple(r.values()) for r in external.scan().to_arrow().sort_by("id").to_pylist()] == expected_rows
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {override_name}")
            spark.sql(f"DROP TABLE IF EXISTS {base_name}")


@pytest.mark.parametrize("partitioned", [True, False], ids=["partitioned", "unpartitioned"])
@pytest.mark.parametrize("granularity", ["file", "partition"])
def test_iceberg_delete_target_file_size_rollover_and_precedence(spark, tmp_path, partitioned, granularity):
    name = f"del_rollover_{'part' if partitioned else 'unpart'}_{granularity}"
    small_override = f"{name}_small"
    large_override = f"{name}_large"
    path = tmp_path / name
    loc = escape_sql_string_literal(str(path))
    partition_clause = "PARTITIONED BY (part)" if partitioned else ""
    try:
        # Table property sets a large target (64 MiB), which would NOT roll over.
        spark.sql(
            f"""
            CREATE TABLE {name} (id INT, part STRING)
            USING iceberg
            {partition_clause}
            LOCATION '{loc}'
            TBLPROPERTIES (
                'format-version' = '2',
                'write.delete.mode' = 'merge-on-read',
                'write.update.mode' = 'merge-on-read',
                'write.merge.mode' = 'merge-on-read',
                'write.delete.granularity' = '{granularity}',
                'write.delete.target-file-size-bytes' = '67108864'
            )
            """
        )
        # Write 2 data files in the same partition ('A'), 300 rows each = 600 rows total.
        spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ CAST(id AS INT), 'A' FROM range(0, 300)").collect()
        spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ CAST(id AS INT), 'A' FROM range(300, 600)").collect()
        original_files = {
            entry.data_file.file_path: entry for entry in _current_manifest_entries(path, ManifestContent.DATA)
        }
        assert len(original_files) == 2

        # Write option target-delete-file-size-bytes=512 overrides the 64 MiB table property and triggers rollover.
        spark.sql(
            f"CREATE TABLE {small_override} USING iceberg "
            f"OPTIONS ('target-delete-file-size-bytes' = '512') LOCATION '{loc}'"
        )
        expected_deletes_1 = set()
        for file_path in original_files:
            rows = pq.ParquetFile(_local_file_path(file_path)).read().to_pylist()
            expected_deletes_1.update((file_path, pos) for pos, row in enumerate(rows) if row["id"] % 2 == 0)

        spark.sql(f"DELETE FROM {small_override} WHERE id % 2 = 0").collect()
        rolled_entries = _assert_v2_position_delete_files(path, original_files, expected_deletes_1, granularity)
        # Each data file has 150 deleted rows; at target=512 bytes (chunk_rows=64), each file rolls into >1 delete file.
        assert len(rolled_entries) > 2

        expected_after_1 = [(i, "A") for i in range(600) if i % 2 != 0]
        assert [tuple(r) for r in spark.table(name).orderBy("id").collect()] == expected_after_1
        external = StaticTable.from_metadata(
            _latest_metadata_path(path).as_uri(), properties=pyiceberg_file_io_properties()
        )
        assert [tuple(r.values()) for r in external.scan().to_arrow().sort_by("id").to_pylist()] == expected_after_1

        # Reverse precedence: set table property to 512, override with write option 64 MiB -> no rollover on next DML.
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('write.delete.target-file-size-bytes' = '512')")
        spark.sql(
            f"CREATE TABLE {large_override} USING iceberg "
            f"OPTIONS ('targetDeleteFileSizeBytes' = '67108864') LOCATION '{loc}'"
        )
        before_delete_paths = {e.data_file.file_path for e in rolled_entries}
        spark.sql(f"UPDATE {large_override} SET part = 'B' WHERE id % 2 = 1 AND id < 400").collect()
        after_entries = _current_manifest_entries(path, ManifestContent.DELETES)
        new_delete_entries = [e for e in after_entries if e.data_file.file_path not in before_delete_paths]
        # With 64 MiB override, each affected file (or partition) writes without rollover:
        # partitioned+partition=1, partitioned+file=2; unpartitioned hashes by file so <=2.
        if partitioned:
            assert len(new_delete_entries) == (2 if granularity == "file" else 1)
        else:
            assert 1 <= len(new_delete_entries) <= 2

        # Without write option, table property 512 triggers rollover directly during MERGE MoR.
        before_merge_paths = {e.data_file.file_path for e in after_entries}
        spark.sql(
            f"""
            MERGE INTO {name} AS t
            USING (SELECT CAST(id AS INT) AS id FROM range(400, 600)) AS s
            ON t.id = s.id
            WHEN MATCHED THEN DELETE
            """
        ).collect()
        merge_entries = [
            e
            for e in _current_manifest_entries(path, ManifestContent.DELETES)
            if e.data_file.file_path not in before_merge_paths
        ]
        # 100 rows deleted from the second file -> >1 rolled delete file at 512 bytes.
        assert len(merge_entries) > 1

        expected_final = [(i, "B") for i in range(400) if i % 2 == 1]
        assert [tuple(r) for r in spark.table(name).orderBy("id").collect()] == expected_final
        external = StaticTable.from_metadata(
            _latest_metadata_path(path).as_uri(), properties=pyiceberg_file_io_properties()
        )
        assert [tuple(r.values()) for r in external.scan().to_arrow().sort_by("id").to_pylist()] == expected_final
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {large_override}")
        spark.sql(f"DROP TABLE IF EXISTS {small_override}")
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_iceberg_v3_dv_preserves_single_file_scoping_and_rolls_puffin(spark, tmp_path):
    name = "v3_dv_delete_options"
    override_name = f"{name}_override"
    path = tmp_path / name
    loc = escape_sql_string_literal(str(path))
    try:
        spark.sql(
            f"""
            CREATE TABLE {name} (id INT, val INT, part STRING)
            USING iceberg
            PARTITIONED BY (part)
            LOCATION '{loc}'
            TBLPROPERTIES (
                'format-version' = '3',
                'write.delete.mode' = 'merge-on-read',
                'write.update.mode' = 'merge-on-read',
                'write.merge.mode' = 'merge-on-read',
                'write.delete.granularity' = 'partition'
            )
            """
        )
        # 2 partitions x 2 data files = 4 data files.
        spark.sql(
            f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ * FROM VALUES "
            "(1, 10, 'A'), (2, 20, 'A'), (3, 30, 'B'), (4, 40, 'B')"
        ).collect()
        spark.sql(
            f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ * FROM VALUES "
            "(5, 50, 'A'), (6, 60, 'A'), (7, 70, 'B'), (8, 80, 'B')"
        ).collect()
        assert len(_current_manifest_entries(path, ManifestContent.DATA)) == 4

        # Explicit write options setting partition granularity + 1-byte target size:
        # v3 DVs MUST remain strictly single-data-file scoped, while Puffin containers roll between DVs.
        spark.sql(
            f"CREATE TABLE {override_name} USING iceberg "
            f"OPTIONS ('delete-granularity' = 'partition', 'target-delete-file-size-bytes' = '1') "
            f"LOCATION '{loc}'"
        )
        spark.sql(f"DELETE FROM {override_name} WHERE id IN (1, 3, 5, 7)").collect()
        raw_deletes = list(_raw_delete_manifest_data_files(path).values())
        assert len(raw_deletes) == 4
        referenced = []
        puffin_paths = set()
        for raw in raw_deletes:
            assert raw["content"] == 1  # POSITION_DELETES
            assert raw["file_format"] == "PUFFIN"
            assert raw.get("referenced_data_file") is not None
            assert raw.get("content_offset") is not None
            assert raw.get("content_size_in_bytes") is not None
            referenced.append(raw["referenced_data_file"])
            puffin_paths.add(raw["file_path"])
        assert len(set(referenced)) == 4
        # Target size 1 byte forces each DV into its own Puffin file.
        assert len(puffin_paths) == 4
        vectors = _current_deletion_vectors(path)
        assert len(vectors) == 4
        assert sum(len(positions) for positions in vectors.values()) == 4
        assert [tuple(r) for r in spark.table(name).orderBy("id").collect()] == [
            (2, 20, "A"),
            (4, 40, "B"),
            (6, 60, "A"),
            (8, 80, "B"),
        ]

        # UPDATE and MERGE with partition granularity on v3 also preserve single-file DV scoping.
        spark.sql(f"UPDATE {override_name} SET val = val + 100 WHERE id IN (2, 6)").collect()
        vectors = _current_deletion_vectors(path)
        assert len(vectors) == 4
        assert sum(len(positions) for positions in vectors.values()) == 6
        spark.sql(
            f"""
            MERGE INTO {override_name} AS t
            USING (SELECT * FROM VALUES (4), (8) AS s(id)) AS src
            ON t.id = src.id
            WHEN MATCHED THEN DELETE
            """
        ).collect()
        vectors = _current_deletion_vectors(path)
        assert len(vectors) == 4
        assert sum(len(positions) for positions in vectors.values()) == 8
        assert [tuple(r) for r in spark.table(name).orderBy("id").collect()] == [(2, 120, "A"), (6, 160, "A")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {override_name}")
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_iceberg_delete_options_validation_and_invalid_property_override(spark, tmp_path):
    # 1. Invalid DataFrame write options are rejected.
    df_path = tmp_path / "invalid_df_opts"
    max_size = 2**63 - 1
    spark.range(1).write.format("iceberg").option("target-delete-file-size-bytes", max_size).save(df_path.as_uri())
    for bad_gran in ("", "invalid", " file "):
        with pytest.raises(Exception, match="Unknown delete granularity"):
            spark.range(1).write.format("iceberg").mode("append").option("delete-granularity", bad_gran).save(
                df_path.as_uri()
            )
    for bad_size in ("", "0", "-1", "abc", str(max_size + 1)):
        with pytest.raises(Exception, match=r"target-delete-file-size-bytes|positive|Invalid"):
            spark.range(1).write.format("iceberg").mode("append").option(
                "target-delete-file-size-bytes", bad_size
            ).save(df_path.as_uri())

    assert [row.id for row in spark.read.format("iceberg").load(df_path.as_uri()).collect()] == [0]

    # 2. Invalid table properties are rejected on CTAS.
    for key, val, pattern in [
        ("write.delete.granularity", "invalid", "Unknown delete granularity"),
        ("write.delete.target-file-size-bytes", "0", "target delete file size must be positive"),
        ("write.delete.target-file-size-bytes", "abc", "Invalid Iceberg write.delete.target-file-size-bytes"),
        ("write.delete.target-file-size-bytes", str(max_size + 1), "signed 64-bit integer"),
    ]:
        ctas_name = f"invalid_del_ctas_{key.replace('.', '_').replace('-', '_')}_{val}"
        ctas_path = tmp_path / ctas_name
        try:
            with pytest.raises(Exception, match=pattern):
                spark.sql(
                    f"CREATE TABLE {ctas_name} USING iceberg LOCATION '{escape_sql_string_literal(str(ctas_path))}' "
                    f"TBLPROPERTIES ('{key}' = '{val}') AS SELECT 1 AS id"
                ).collect()
            assert not list(ctas_path.glob("metadata/*.metadata.json"))
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {ctas_name}")

    # 3. Invalid table properties via ALTER TABLE fail MoR DELETE on both v2 and v3,
    #    and valid write options override them cleanly.
    for version in (2, 3):
        name = f"invalid_del_alter_v{version}"
        override_name = f"{name}_override"
        path = tmp_path / name
        loc = escape_sql_string_literal(str(path))
        try:
            spark.sql(
                f"""
                CREATE TABLE {name} (id INT) USING iceberg LOCATION '{loc}'
                TBLPROPERTIES ('format-version' = '{version}', 'write.delete.mode' = 'merge-on-read')
                """
            )
            spark.sql(f"INSERT INTO {name} VALUES (1), (2)").collect()
            spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('write.delete.granularity' = 'bogus')")
            with pytest.raises(Exception, match="Unknown delete granularity: bogus"):
                spark.sql(f"DELETE FROM {name} WHERE id = 1").collect()

            for size, pattern in [
                (0, "target delete file size must be positive"),
                (max_size + 1, "signed 64-bit integer"),
            ]:
                spark.sql(
                    f"ALTER TABLE {name} SET TBLPROPERTIES ("
                    f"'write.delete.granularity' = 'file', 'write.delete.target-file-size-bytes' = '{size}')"
                )
                with pytest.raises(Exception, match=pattern):
                    spark.sql(f"DELETE FROM {name} WHERE id = 1").collect()
            assert [r.id for r in spark.table(name).orderBy("id").collect()] == [1, 2]

            # Valid write options override invalid table properties (strict write option > table property precedence).
            spark.sql(
                f"ALTER TABLE {name} SET TBLPROPERTIES ("
                f"'write.delete.granularity' = 'bogus', 'write.delete.target-file-size-bytes' = '{max_size + 1}')"
            )
            spark.sql(
                f"CREATE TABLE {override_name} USING iceberg "
                f"OPTIONS ('delete-granularity' = 'file', 'target-delete-file-size-bytes' = '{max_size}') "
                f"LOCATION '{loc}'"
            )
            spark.sql(f"DELETE FROM {override_name} WHERE id = 1").collect()
            assert [r.id for r in spark.table(name).collect()] == [2]
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {override_name}")
            spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_iceberg_save_as_table_and_write_to_do_not_persist_delete_options(spark, tmp_path):
    save_tbl = "del_opt_no_persist_save_as_table"
    write_to_tbl = "del_opt_no_persist_write_to"
    save_path = tmp_path / save_tbl
    write_to_path = tmp_path / write_to_tbl
    try:
        # 1. saveAsTable with per-write delete options must not persist hidden option.* properties.
        df1 = spark.sql(
            "SELECT /*+ COALESCE(1) */ CAST(id AS INT) AS id, "
            "CASE WHEN id < 150 THEN 'A' ELSE 'B' END AS part FROM range(0, 300)"
        )
        (
            df1.write.format("iceberg")
            .partitionBy("part")
            .option("path", str(save_path))
            .option("delete-granularity", "file")
            .option("target-delete-file-size-bytes", "512")
            .saveAsTable(save_tbl)
        )
        spark.sql(
            f"""
            ALTER TABLE {save_tbl} SET TBLPROPERTIES (
                'format-version' = '2',
                'write.delete.mode' = 'merge-on-read',
                'write.delete.granularity' = 'partition',
                'write.delete.target-file-size-bytes' = '67108864'
            )
            """
        )
        spark.sql(
            f"INSERT INTO {save_tbl} SELECT /*+ COALESCE(1) */ CAST(id AS INT) AS id, "
            "CASE WHEN id < 450 THEN 'A' ELSE 'B' END AS part FROM range(300, 600)"
        ).collect()
        original_files = {
            entry.data_file.file_path: entry for entry in _current_manifest_entries(save_path, ManifestContent.DATA)
        }
        assert len(original_files) == 4
        expected_deletes = set()
        for file_path in original_files:
            rows = pq.ParquetFile(_local_file_path(file_path)).read().to_pylist()
            expected_deletes.update((file_path, pos) for pos, row in enumerate(rows) if row["id"] % 2 == 0)

        spark.sql(f"DELETE FROM {save_tbl} WHERE id % 2 = 0").collect()
        delete_entries = _assert_v2_position_delete_files(save_path, original_files, expected_deletes, "partition")
        # 2 partitions, 64 MiB target -> exactly 2 partition-scoped delete files (no file-granularity or 512B rollover).
        assert len(delete_entries) == 2
        assert [r.id for r in spark.table(save_tbl).orderBy("id").collect()] == [i for i in range(600) if i % 2 != 0]

        # 2. writeTo().create() with per-write delete options must not override tableProperty('write.delete.*').
        df2 = spark.sql(
            "SELECT /*+ COALESCE(1) */ CAST(id AS INT) AS id, "
            "CASE WHEN id < 150 THEN 'A' ELSE 'B' END AS part FROM range(0, 300)"
        )
        (
            df2.writeTo(write_to_tbl)
            .using("iceberg")
            .partitionedBy("part")
            .option("path", str(write_to_path))
            .option("delete-granularity", "file")
            .option("target-delete-file-size-bytes", "512")
            .tableProperty("format-version", "2")
            .tableProperty("write.delete.mode", "merge-on-read")
            .tableProperty("write.delete.granularity", "partition")
            .tableProperty("write.delete.target-file-size-bytes", "67108864")
            .create()
        )
        spark.sql(
            f"INSERT INTO {write_to_tbl} SELECT /*+ COALESCE(1) */ CAST(id AS INT) AS id, "
            "CASE WHEN id < 450 THEN 'A' ELSE 'B' END AS part FROM range(300, 600)"
        ).collect()
        wt_original_files = {
            entry.data_file.file_path: entry for entry in _current_manifest_entries(write_to_path, ManifestContent.DATA)
        }
        assert len(wt_original_files) == 4
        wt_expected_deletes = set()
        for file_path in wt_original_files:
            rows = pq.ParquetFile(_local_file_path(file_path)).read().to_pylist()
            wt_expected_deletes.update((file_path, pos) for pos, row in enumerate(rows) if row["id"] % 2 == 0)

        spark.sql(f"DELETE FROM {write_to_tbl} WHERE id % 2 = 0").collect()
        wt_delete_entries = _assert_v2_position_delete_files(
            write_to_path, wt_original_files, wt_expected_deletes, "partition"
        )
        assert len(wt_delete_entries) == 2
        assert [r.id for r in spark.table(write_to_tbl).orderBy("id").collect()] == [
            i for i in range(600) if i % 2 != 0
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {write_to_tbl}")
        spark.sql(f"DROP TABLE IF EXISTS {save_tbl}")


def test_iceberg_option_case_tblproperties_do_not_override_delete_properties(spark, tmp_path):
    name = "del_opt_upper_option_prefix"
    path = tmp_path / name
    loc = escape_sql_string_literal(str(path))
    try:
        spark.sql(
            f"""
            CREATE TABLE {name} (id INT, part STRING)
            USING iceberg
            PARTITIONED BY (part)
            LOCATION '{loc}'
            TBLPROPERTIES (
                'format-version' = '2',
                'write.delete.mode' = 'merge-on-read',
                'write.delete.granularity' = 'partition',
                'write.delete.target-file-size-bytes' = '67108864',
                'OPTION.delete-granularity' = 'file',
                'OPTION.target-delete-file-size-bytes' = '512'
            )
            """
        )
        spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ CAST(id AS INT), 'A' FROM range(0, 200)").collect()
        spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ CAST(id AS INT), 'A' FROM range(200, 400)").collect()
        original_files = {
            entry.data_file.file_path: entry for entry in _current_manifest_entries(path, ManifestContent.DATA)
        }
        assert len(original_files) == 2
        expected_deletes = set()
        for file_path in original_files:
            rows = pq.ParquetFile(_local_file_path(file_path)).read().to_pylist()
            expected_deletes.update((file_path, pos) for pos, row in enumerate(rows) if row["id"] % 2 == 0)

        spark.sql(f"DELETE FROM {name} WHERE id % 2 = 0").collect()
        delete_entries = _assert_v2_position_delete_files(path, original_files, expected_deletes, "partition")
        # Uppercase OPTION.* table properties must not override write.delete.* settings.
        assert len(delete_entries) == 1
        assert [r.id for r in spark.table(name).orderBy("id").collect()] == [i for i in range(400) if i % 2 != 0]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_iceberg_delete_options_override_invalid_catalog_options(spark, tmp_path):
    name = "del_opt_override_bad_catalog_opt"
    path = tmp_path / name
    loc = escape_sql_string_literal(str(path))
    try:
        spark.sql(
            f"""
            CREATE TABLE {name} (id INT)
            USING iceberg
            OPTIONS (
                'delete-granularity' = 'bogus',
                'target-delete-file-size-bytes' = '0'
            )
            LOCATION '{loc}'
            """
        )
        df = spark.range(2).selectExpr("CAST(id AS INT) AS id")

        with pytest.raises(Exception, match="Unknown delete granularity: bogus"):
            df.writeTo(name).append()

        with pytest.raises(Exception, match="target delete file size must be positive"):
            df.writeTo(name).option("delete-granularity", "file").append()

        df.writeTo(name).option("delete-granularity", "file").option("target-delete-file-size-bytes", "4096").append()
        assert [r.id for r in spark.table(name).orderBy("id").collect()] == [0, 1]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
