# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

from __future__ import annotations

import time
import uuid
from contextlib import contextmanager

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyiceberg.manifest import (
    DataFile,
    DataFileContent,
    FileFormat,
    ManifestContent,
    ManifestEntry,
    ManifestEntryStatus,
    ManifestWriterV2,
    read_manifest_list,
    write_manifest_list,
)
from pyiceberg.schema import Schema
from pyiceberg.typedef import Record
from pyiceberg.types import BooleanType, IntegerType, ListType, LongType, NestedField, StringType, StructType

from pysail.testing._dev.spark.parquet_dictionary import (
    NARROW_KEYS,
    assert_hinted_view_dictionary_scan,
    assert_narrow_and_special_dictionary_scan,
    encode_arrow_schema,
    write_field_id_narrow_dictionary_parquet,
    write_hinted_view_dictionary_parquet,
    write_narrow_and_special_dictionary_parquet,
)
from pysail.testing._dev.spark.steps.iceberg import (
    _current_snapshot,
    _find_latest_metadata,
    _latest_metadata_path,
    _metadata_file_version,
    _pyarrow_input_file,
    _write_metadata_file,
)
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.iceberg.utils import WindowsLocalPyArrowFileIO, _local_file_path

_NARROW_TABLE_COLUMNS = (
    "id BIGINT, "
    "s STRING, "
    "ls STRING, "
    "b BINARY, "
    "fsb BINARY, "
    "flag BOOLEAN, "
    "i64 BIGINT, "
    "dec DECIMAL(10, 2), "
    "ts TIMESTAMP, "
    "st STRUCT<x: STRING, y: BOOLEAN>, "
    "lst ARRAY<STRING>, "
    "llst ARRAY<STRING>, "
    "fsl ARRAY<STRING>, "
    "mp MAP<STRING, BIGINT>"
)


@contextmanager
def _temp_iceberg_table(spark, prefix: str, ddl_template: str):
    name = f"{prefix}_{uuid.uuid4().hex[:8]}"
    spark.sql(ddl_template.format(name=name)).collect()
    try:
        yield name
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


@contextmanager
def _imported_narrow_iceberg_table(spark, tmp_path, prefix: str, key_type: pa.DataType, tblproperties: str = ""):
    src_dir = tmp_path / f"{prefix}_src"
    src_dir.mkdir(parents=True, exist_ok=True)
    write_narrow_and_special_dictionary_parquet(src_dir / "part-00000.parquet", key_type)
    tbl_dir = tmp_path / f"{prefix}_tbl"
    loc = escape_sql_string_literal(str(tbl_dir))
    src_sql = escape_sql_string_literal(str(src_dir))
    props = f" TBLPROPERTIES ({tblproperties})" if tblproperties else ""
    ddl = f"CREATE TABLE {{name}} ({_NARROW_TABLE_COLUMNS}) USING iceberg LOCATION '{loc}'{props}"
    with _temp_iceberg_table(spark, prefix, ddl) as table:
        spark.sql(f"CALL system.add_files(table => '{table}', source_table => 'parquet.`{src_sql}`')").collect()
        yield table, tbl_dir


@pytest.mark.parametrize("key_name", NARROW_KEYS.keys())
def test_iceberg_scan_pyarrow_narrow_and_special_dictionaries(spark, tmp_path, key_name):
    """Apache Iceberg scans over imported PyArrow Parquet files sanitize narrow (<32-bit)
    and non-byte-array ARROW:schema dictionaries across scalar and nested columns.
    """
    with _imported_narrow_iceberg_table(spark, tmp_path, f"iceberg_dict_{key_name}", NARROW_KEYS[key_name]) as (
        table,
        tbl_dir,
    ):
        for df in (spark.table(table), spark.read.format("iceberg").load(str(tbl_dir))):
            assert_narrow_and_special_dictionary_scan(df)


def test_iceberg_scan_hinted_view_and_list_view_dictionaries(spark, tmp_path):
    """Apache Iceberg scans handle ARROW:schema hints with Utf8View, BinaryView, ListView,
    LargeListView, and RunEndEncoded wrapping narrow Int8 dictionaries.
    """
    source_dir = tmp_path / "pq_view_src"
    source_dir.mkdir(parents=True, exist_ok=True)
    write_hinted_view_dictionary_parquet(source_dir / "part-00000.parquet")

    loc = escape_sql_string_literal(str(tmp_path / "iceberg_view_tbl"))
    src = escape_sql_string_literal(str(source_dir))
    ddl = (
        "CREATE TABLE {name} ("
        "id BIGINT, "
        "sv STRING, "
        "bv BINARY, "
        "lv ARRAY<STRING>, "
        "llv ARRAY<STRING>, "
        "ree STRING"
        f") USING iceberg LOCATION '{loc}'"
    )
    with _temp_iceberg_table(spark, "iceberg_view_dict", ddl) as table:
        spark.sql(f"CALL system.add_files(table => '{table}', source_table => 'parquet.`{src}`')").collect()
        assert_hinted_view_dictionary_scan(spark.table(table))


def test_iceberg_cow_dml_and_rewrite_data_files_with_narrow_dictionaries(spark, tmp_path):
    """Iceberg copy-on-write DELETE/UPDATE and CALL system.rewrite_data_files sanitize
    ARROW:schema dictionaries even when scans skip plan-time metadata prefetch.
    """
    cow_props = "'format-version'='2', 'write.delete.mode'='copy-on-write', 'write.update.mode'='copy-on-write'"
    with _imported_narrow_iceberg_table(spark, tmp_path, "iceberg_cow_dict", pa.int8(), cow_props) as (table, _):
        spark.sql(f"DELETE FROM {table} WHERE id = 5").collect()
        assert spark.table(table).selectExpr("count(*)", "count(distinct s)").collect() == [(299, 299)]
        assert spark.table(table).where("id = 5").count() == 0

        spark.sql(f"UPDATE {table} SET s = 'updated_10' WHERE id = 10").collect()
        assert spark.table(table).where("id = 10").select("s").collect() == [("updated_10",)]

    with _imported_narrow_iceberg_table(spark, tmp_path, "iceberg_rewrite_dict", pa.int8(), "'format-version'='2'") as (
        table,
        _,
    ):
        result = spark.sql(
            f"CALL system.rewrite_data_files("
            f"'{table}', options => map('rewrite-all', 'true', 'target-file-size-bytes', '1048576'))"
        ).first()
        assert result.rewritten_data_files_count == 1
        assert result.added_data_files_count == 1
        assert result.failed_data_files_count == 0
        assert_narrow_and_special_dictionary_scan(spark.table(table))


@pytest.mark.parametrize("format_version", [2, 3])
def test_iceberg_mor_delete_and_rewrite_with_narrow_dictionaries(spark, tmp_path, format_version):
    """Iceberg merge-on-read dirty-unit scans (V2 positional deletes & V3 deletion vectors)
    and subsequent rewrite_data_files sanitize narrow ARROW:schema dictionaries.
    """
    mor_props = f"'format-version'='{format_version}', 'write.delete.mode'='merge-on-read'"
    with _imported_narrow_iceberg_table(
        spark, tmp_path, f"iceberg_mor_v{format_version}_dict", pa.int8(), mor_props
    ) as (table, _):
        spark.sql(f"DELETE FROM {table} WHERE id < 50").collect()

        # Scan with pending row-level deletes exercises dirty-unit scan path.
        assert spark.table(table).selectExpr("count(*)", "count(distinct s)").collect() == [(250, 250)]
        assert spark.table(table).where("id = 250").selectExpr("s", "st.x").collect() == [("s_250", "s_250")]

        # Compacting the dirty file exercises build_rewrite_scan with pending deletes.
        result = spark.sql(
            f"CALL system.rewrite_data_files("
            f"'{table}', options => map('rewrite-all', 'true', 'target-file-size-bytes', '1048576'))"
        ).first()
        assert result.rewritten_data_files_count == 1
        assert result.failed_data_files_count == 0
        assert spark.table(table).selectExpr("count(*)", "count(distinct s)").collect() == [(250, 250)]


def test_iceberg_field_id_column_rename_with_narrow_dictionaries(spark, sql_catalog, tmp_path):
    """Iceberg field-id resolution preserves PARQUET:field_id across sanitized narrow scalar
    and nested struct dictionary columns after schema evolution renames.
    """
    identifier = f"default.iceberg_dict_rename_{uuid.uuid4().hex[:8]}"
    table = sql_catalog.create_table(
        identifier,
        Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "s", StringType(), required=False),
            NestedField(
                3,
                "st",
                StructType(
                    NestedField(4, "x", StringType(), required=False),
                    NestedField(5, "y", BooleanType(), required=False),
                ),
                required=False,
            ),
        ),
    )
    try:
        imported = tmp_path / "field_id_dict.parquet"
        write_field_id_narrow_dictionary_parquet(
            imported,
            id_name="id",
            str_name="s",
            struct_name="st",
            inner_str_name="x",
            inner_bool_name="y",
            prefix="fid",
        )
        table.add_files([imported.as_uri()])
        with table.update_schema() as update:
            update.rename_column("s", "s_renamed")
            update.rename_column(("st", "x"), "x_renamed")

        df = spark.read.format("iceberg").load(table.location())
        assert df.selectExpr(
            "count(*)",
            "count(distinct s_renamed)",
            "sum(CASE WHEN st.y THEN 1 ELSE 0 END)",
        ).collect() == [(300, 300, 150)]
        assert df.where("id = 250").selectExpr("s_renamed", "st.x_renamed").collect() == [("fid_250", "fid_250")]
    finally:
        sql_catalog.drop_table(identifier)


class _DeleteManifestWriter(ManifestWriterV2):
    def _with_partition(self, format_version):
        schema = super()._with_partition(format_version)
        data_file = schema.find_field("data_file")
        fields = [
            field.model_copy(update={"field_type": ListType(136, IntegerType(), element_required=True)})
            if field.name == "equality_ids"
            else field
            for field in data_file.field_type.fields
        ]
        return Schema(
            *[
                field.model_copy(update={"field_type": StructType(*fields)}) if field.name == "data_file" else field
                for field in schema.fields
            ]
        )

    def content(self) -> ManifestContent:
        return ManifestContent.DELETES

    @property
    def _meta(self) -> dict[str, str]:
        meta = dict(super()._meta)
        meta["content"] = "deletes"
        return meta


def _append_delete_file_snapshot(table, delete_data_file: DataFile) -> None:
    table_path = _local_file_path(table.location())
    metadata_dir = table_path / "metadata"
    metadata = _find_latest_metadata(table_path)
    parent_snapshot = _current_snapshot(metadata)
    snapshot_id = uuid.uuid4().int & ((1 << 63) - 1)
    sequence_number = metadata.get("last-sequence-number", 0) + 1
    delete_kind = {
        DataFileContent.EQUALITY_DELETES: "equality",
        DataFileContent.POSITION_DELETES: "position",
    }[delete_data_file.content]
    io = WindowsLocalPyArrowFileIO()
    manifest_path = metadata_dir / f"manifest-{uuid.uuid4()}.avro"
    with _DeleteManifestWriter(
        table.spec(),
        table.schema(),
        io.new_output(manifest_path.as_uri()),
        snapshot_id,
        "null",
    ) as writer:
        writer.add_entry(
            ManifestEntry.from_args(
                status=ManifestEntryStatus.ADDED,
                snapshot_id=snapshot_id,
                sequence_number=sequence_number,
                data_file=delete_data_file,
            )
        )
    delete_manifest = writer.to_manifest_file()
    existing_manifests = list(read_manifest_list(_pyarrow_input_file(io, parent_snapshot["manifest-list"])))
    manifest_list_path = metadata_dir / f"snap-{snapshot_id}-0-{uuid.uuid4()}.avro"
    with write_manifest_list(
        2,
        io.new_output(manifest_list_path.as_uri()),
        snapshot_id,
        parent_snapshot["snapshot-id"],
        sequence_number,
        "null",
    ) as writer:
        writer.add_manifests([*existing_manifests, delete_manifest])

    latest_metadata_path = _latest_metadata_path(table_path)
    latest_version = _metadata_file_version(latest_metadata_path)
    assert latest_version is not None
    previous_updated_ms = metadata["last-updated-ms"]
    updated_ms = int(time.time() * 1000)
    metadata["current-snapshot-id"] = snapshot_id
    metadata["last-sequence-number"] = sequence_number
    metadata["last-updated-ms"] = updated_ms
    metadata.setdefault("snapshots", []).append(
        {
            "snapshot-id": snapshot_id,
            "parent-snapshot-id": parent_snapshot["snapshot-id"],
            "sequence-number": sequence_number,
            "timestamp-ms": updated_ms,
            "manifest-list": manifest_list_path.as_uri(),
            "summary": {
                "operation": "delete",
                "added-delete-files": "1",
                f"added-{delete_kind}-delete-files": "1",
                f"added-{delete_kind}-deletes": str(delete_data_file.record_count),
            },
            "schema-id": metadata.get("current-schema-id", 0),
        }
    )
    metadata.setdefault("snapshot-log", []).append({"snapshot-id": snapshot_id, "timestamp-ms": updated_ms})
    metadata.setdefault("metadata-log", []).append(
        {"metadata-file": latest_metadata_path.as_uri(), "timestamp-ms": previous_updated_ms}
    )
    metadata.setdefault("refs", {})["main"] = {"snapshot-id": snapshot_id, "type": "branch"}
    _write_metadata_file(metadata_dir / f"{latest_version + 1:05d}-{uuid.uuid4()}.metadata.json", metadata)


@pytest.mark.parametrize("arrow_schema_mode", ["corrupt_base64", "mismatched_valid_fb"])
def test_iceberg_mor_delete_files_ignore_corrupted_or_mismatched_arrow_schema(spark, sql_catalog, arrow_schema_mode):
    """Iceberg v2 merge-on-read position-delete and equality-delete Parquet files ignore
    corrupted or schema-mismatched embedded ARROW:schema metadata via with_skip_arrow_metadata(true).
    """
    identifier = f"default.iceberg_del_skip_{arrow_schema_mode}_{uuid.uuid4().hex[:8]}"
    table = sql_catalog.create_table(
        identifier,
        Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "val", StringType(), required=False),
        ),
        properties={"format-version": "2"},
    )
    try:
        table.append(
            pa.table(
                {
                    "id": pa.array([0, 1, 2, 3, 4], pa.int64()),
                    "val": pa.array(["v0", "v1", "v2", "v3", "v4"], pa.string()),
                }
            )
        )
        data_file_uri = next(iter(table.scan().plan_files())).file.file_path
        table_path = _local_file_path(table.location())
        data_dir = table_path / "data"
        data_dir.mkdir(parents=True, exist_ok=True)

        if arrow_schema_mode == "corrupt_base64":
            bad_arrow_schema = "not-valid-base64!!!"
        else:
            bad_arrow_schema = encode_arrow_schema(
                pa.schema(
                    [
                        pa.field("id", pa.int64()),
                        pa.field("phantom", pa.dictionary(pa.int8(), pa.string())),
                    ]
                )
            )

        # 1. Position delete removing row at pos=1 (id=1).
        pos_schema = pa.schema(
            [
                pa.field("file_path", pa.string(), metadata={b"PARQUET:field_id": b"2147483546"}),
                pa.field("pos", pa.int64(), metadata={b"PARQUET:field_id": b"2147483545"}),
            ]
        )
        pos_table = pa.table(
            {
                "file_path": pa.array([data_file_uri], pa.string()),
                "pos": pa.array([1], pa.int64()),
            },
            schema=pos_schema,
        )
        pos_path = data_dir / f"pos-delete-{uuid.uuid4()}.parquet"
        with pq.ParquetWriter(pos_path, pos_schema, store_schema=False) as writer:
            writer.add_key_value_metadata({"ARROW:schema": bad_arrow_schema})
            writer.write_table(pos_table)
        _append_delete_file_snapshot(
            table,
            DataFile.from_args(
                content=DataFileContent.POSITION_DELETES,
                file_path=pos_path.as_uri(),
                file_format=FileFormat.PARQUET,
                partition=Record(),
                record_count=1,
                file_size_in_bytes=pos_path.stat().st_size,
            ),
        )

        # 2. Equality delete removing row with id=3.
        eq_schema = pa.schema([pa.field("id", pa.int64(), metadata={b"PARQUET:field_id": b"1"})])
        eq_table = pa.table({"id": pa.array([3], pa.int64())}, schema=eq_schema)
        eq_path = data_dir / f"eq-delete-{uuid.uuid4()}.parquet"
        with pq.ParquetWriter(eq_path, eq_schema, store_schema=False) as writer:
            writer.add_key_value_metadata({"ARROW:schema": bad_arrow_schema})
            writer.write_table(eq_table)
        _append_delete_file_snapshot(
            table,
            DataFile.from_args(
                content=DataFileContent.EQUALITY_DELETES,
                file_path=eq_path.as_uri(),
                file_format=FileFormat.PARQUET,
                partition=Record(),
                record_count=1,
                file_size_in_bytes=eq_path.stat().st_size,
                equality_ids=[1],
            ),
        )

        rows = spark.read.format("iceberg").load(table.location()).orderBy("id").collect()
        assert [(r.id, r.val) for r in rows] == [(0, "v0"), (2, "v2"), (4, "v4")]
    finally:
        sql_catalog.drop_table(identifier)
