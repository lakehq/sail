# SPDX-License-Identifier: Apache-2.0

import json
import struct
import time
import uuid
from pathlib import Path
from urllib.parse import urlparse
from urllib.request import url2pathname

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyiceberg.avro.file import AvroFile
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
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import StaticTable
from pyiceberg.transforms import IdentityTransform, TruncateTransform
from pyiceberg.typedef import Record
from pyiceberg.types import BinaryType, DoubleType, IntegerType, ListType, LongType, NestedField, StringType, StructType

from pysail.testing._dev.spark.steps.iceberg import (
    _assert_noop_snapshot,
    _current_manifest_list,
    _current_snapshot,
    _find_latest_metadata,
    _latest_metadata_path,
    _metadata_file_version,
    _pyarrow_input_file,
    _write_metadata_file,
)
from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.iceberg.utils import (
    WindowsLocalPyArrowFileIO,
    create_sql_catalog,
    pyiceberg_file_io_properties,
)

UNPARTITIONED_LAST_PARTITION_ID = 999


def test_binary_equality_delete_keys_are_applied_before_cow(spark, sql_catalog):
    identifier = "default.binary_equality"
    name = "binary_equality"
    table = sql_catalog.create_table(
        identifier,
        Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "key", BinaryType(), required=False),
        ),
    )
    try:
        table.append(pa.table({"id": [1, 2, 3], "key": [b"\x01", b"\x02", None]}))
        path = _append_equality_delete_snapshot(table, pa.table({"key": [b"\x01", None]}), [2])
        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{path.as_uri()}'")
        assert [row.id for row in spark.table(name).collect()] == [2]
        spark.sql(f"UPDATE {name} SET id = 4 WHERE id = 2").collect()  # noqa: S608
        rows = spark.table(name).collect()
        assert [(row.id, bytes(row.key)) for row in rows] == [(4, b"\x02")]
    finally:
        _drop_table(spark, name)
        sql_catalog.drop_table(identifier)


def _uri_sql(path: Path) -> str:
    return escape_sql_string_literal(path.as_uri())


def _drop_table(spark, name: str) -> None:
    spark.sql(f"DROP TABLE IF EXISTS {name}")


class _EqualityDeleteManifestWriter(ManifestWriterV2):
    def _with_partition(self, format_version):
        # Iceberg requires list<int>; PyIceberg 0.11.1 uses list<long> for equality_ids.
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


def _local_table_path(location: str) -> Path:
    parsed = urlparse(location)
    return Path(url2pathname(f"//{parsed.netloc}{parsed.path}" if parsed.netloc else parsed.path))


def _new_snapshot_id() -> int:
    return uuid.uuid4().int & ((1 << 63) - 1)


def _append_equality_delete_snapshot(
    table,
    delete_rows: pa.Table,
    equality_ids: list[int],
    *,
    partition: Record | None = None,
    partition_spec: PartitionSpec | None = None,
    data_sequence_number: int | None = None,
    assign_root_ids: bool = True,
    metrics: dict | None = None,
) -> Path:
    table_path = _local_table_path(table.location())
    data_dir = table_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)

    delete_file_path = data_dir / f"equality-delete-{uuid.uuid4()}.parquet"
    if assign_root_ids:
        assert delete_rows.num_columns == len(equality_ids)
        fields = []
        for field, field_id in zip(delete_rows.schema, equality_ids, strict=True):
            metadata = dict(field.metadata or {})
            metadata[b"PARQUET:field_id"] = str(field_id).encode()
            fields.append(field.with_metadata(metadata))
        delete_rows = pa.Table.from_arrays(delete_rows.columns, schema=pa.schema(fields))
    pq.write_table(delete_rows, delete_file_path)

    delete_data_file = DataFile.from_args(
        content=DataFileContent.EQUALITY_DELETES,
        file_path=delete_file_path.as_uri(),
        file_format=FileFormat.PARQUET,
        partition=partition or Record(),
        record_count=delete_rows.num_rows,
        file_size_in_bytes=delete_file_path.stat().st_size,
        equality_ids=equality_ids,
        **(metrics or {}),
    )

    return _append_delete_snapshot(
        table, delete_data_file, partition_spec=partition_spec, data_sequence_number=data_sequence_number
    )


def _append_delete_snapshot(
    table,
    delete_data_file: DataFile,
    *,
    partition_spec: PartitionSpec | None = None,
    data_sequence_number: int | None = None,
) -> Path:
    table_path = _local_table_path(table.location())
    metadata_dir = table_path / "metadata"
    metadata = _find_latest_metadata(table_path)
    parent_snapshot = _current_snapshot(metadata)
    snapshot_id = _new_snapshot_id()
    sequence_number = metadata.get("last-sequence-number", 0) + 1
    delete_kind = {
        DataFileContent.EQUALITY_DELETES: "equality",
        DataFileContent.POSITION_DELETES: "position",
    }[delete_data_file.content]
    io = WindowsLocalPyArrowFileIO()
    manifest_path = metadata_dir / f"manifest-{uuid.uuid4()}.avro"
    with _EqualityDeleteManifestWriter(
        partition_spec or table.spec(),
        table.schema(),
        io.new_output(manifest_path.as_uri()),
        snapshot_id,
        "null",
    ) as writer:
        writer.add_entry(
            ManifestEntry.from_args(
                status=ManifestEntryStatus.ADDED,
                snapshot_id=snapshot_id,
                sequence_number=data_sequence_number,
                data_file=delete_data_file,
            )
        )
    delete_manifest = writer.to_manifest_file()
    assert delete_manifest.manifest_length == manifest_path.stat().st_size
    assert delete_manifest.manifest_length > 0
    with AvroFile(io.new_input(manifest_path.as_uri())) as reader:
        assert reader.schema.find_field("data_file.equality_ids").field_type == ListType(
            136, IntegerType(), element_required=True
        )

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
    latest_metadata_version = _metadata_file_version(latest_metadata_path)
    assert latest_metadata_version is not None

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

    new_metadata_path = metadata_dir / f"{latest_metadata_version + 1:05d}-{uuid.uuid4()}.metadata.json"
    _write_metadata_file(new_metadata_path, metadata)
    return table_path


def _create_nonfinite_nonkey_equality_delete_table(sql_catalog, identifier, value, *, with_bounds=True):
    # Iceberg 1.11.0 permits non-key columns in equality deletes; only the integral key is matched.
    table = sql_catalog.create_table(
        identifier,
        Schema(
            NestedField(1, "id", LongType()), NestedField(2, "key", LongType()), NestedField(3, "payload", DoubleType())
        ),
    )
    table.append(pa.table({"id": [1, 2], "key": [7, 8], "payload": [value, 1.0]}))
    delete_rows = pa.Table.from_arrays(
        [pa.array([7], pa.int64()), pa.array([value], pa.float64())],
        schema=pa.schema(
            [
                pa.field("key", pa.int64(), metadata={b"PARQUET:field_id": b"2"}),
                pa.field("payload", pa.float64(), metadata={b"PARQUET:field_id": b"3"}),
            ]
        ),
    )
    metrics = {"lower_bounds": {3: struct.pack("<d", value)}, "upper_bounds": {3: struct.pack("<d", value)}}
    return _append_equality_delete_snapshot(
        table, delete_rows, [2], assign_root_ids=False, metrics=metrics if with_bounds else None
    )


@pytest.mark.parametrize("value", [float("inf"), -float("inf")], ids=["positive-infinity", "negative-infinity"])
def test_select_equality_deletes_with_nonfinite_nonkey_bounds(spark, sql_catalog, value):
    name = "select_equality_extra_bounds"
    identifier = f"default.{name}"
    try:
        path = _create_nonfinite_nonkey_equality_delete_table(sql_catalog, identifier, value)
        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'")
        before = _find_latest_metadata(path)
        schema = spark.table(name).schema
        assert [(field.name, field.dataType.simpleString()) for field in schema] == [
            ("id", "bigint"),
            ("key", "bigint"),
            ("payload", "double"),
        ]
        assert [tuple(row) for row in spark.table(name).collect()] == [(2, 8, 1.0)]
        assert [row.id for row in spark.table(name).where("payload > 0").select("id").collect()] == [2]
        assert _find_latest_metadata(path) == before
    finally:
        _drop_table(spark, name)
        sql_catalog.drop_table(identifier)


def _current_delete_entries(table_path: Path) -> list[ManifestEntry]:
    metadata = _find_latest_metadata(table_path)
    snapshot = _current_snapshot(metadata)
    io = WindowsLocalPyArrowFileIO()
    entries = []
    for manifest in read_manifest_list(_pyarrow_input_file(io, snapshot["manifest-list"])):
        if manifest.content == ManifestContent.DELETES:
            entries.extend(manifest.fetch_manifest_entry(io))
    return entries


def _delete_manifest_count(table_path: Path, key: str) -> int:
    manifests = _current_manifest_list(_find_latest_metadata(table_path))["manifests"]
    return sum(manifest.get(key) or 0 for manifest in manifests if manifest.get("content") == "deletes")


def _assert_current_snapshot_metadata(
    table_path: Path,
    metadata: dict,
    *,
    expected_metadata_version: int,
    expected_snapshot_count: int,
) -> dict:
    snapshot = _current_snapshot(metadata)
    assert metadata["current-snapshot-id"] == snapshot["snapshot-id"]
    assert metadata["last-sequence-number"] == snapshot["sequence-number"]
    assert metadata["last-partition-id"] == UNPARTITIONED_LAST_PARTITION_ID
    assert metadata["refs"]["main"]["snapshot-id"] == snapshot["snapshot-id"]
    assert metadata["snapshot-log"][-1]["snapshot-id"] == snapshot["snapshot-id"]
    assert len(metadata["snapshots"]) == expected_snapshot_count
    assert _metadata_file_version(_latest_metadata_path(table_path)) == expected_metadata_version
    assert metadata["metadata-log"][-1]["metadata-file"].endswith(
        f"/metadata/v{expected_metadata_version - 1}.metadata.json"
    )
    return snapshot


def test_iceberg_sql_delete_writes_position_delete_file_and_filters_rows(spark, tmp_path):
    table_name = "iceberg_sql_position_delete"
    table_path = tmp_path / table_name

    _drop_table(spark, table_name)
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id BIGINT,
              name STRING,
              flag STRING
            )
            USING iceberg
            LOCATION '{_uri_sql(table_path)}'
            TBLPROPERTIES (
              'format-version' = '2',
              'write.delete.mode' = 'merge-on-read',
              'write.data.path' = 'custom_data'
            )
            """
        )
        spark.sql(
            """
            INSERT INTO iceberg_sql_position_delete
            SELECT * FROM VALUES
              (1, 'keep-1', 'keep'),
              (2, 'drop-2', 'drop'),
              (3, 'keep-3', 'keep')
            """
        )

        spark.sql("DELETE FROM iceberg_sql_position_delete WHERE flag = 'drop'").collect()

        rows = [
            tuple(row)
            for row in spark.sql("SELECT id, name, flag FROM iceberg_sql_position_delete ORDER BY id").collect()
        ]
        assert rows == [(1, "keep-1", "keep"), (3, "keep-3", "keep")]

        metadata_frame = spark.sql(
            """
            SELECT id,
                   input_file_name() AS file_name,
                   input_file_block_start() AS block_start,
                   input_file_block_length() AS block_length
            FROM iceberg_sql_position_delete
            """
        )
        metadata_rows = metadata_frame.orderBy("id").collect()
        limited = metadata_frame.limit(1).collect()
        assert len(limited) == 1
        assert limited[0].id in [1, 3]
        data_file = _local_table_path(limited[0].file_name)
        assert limited[0].id in pq.read_table(data_file, columns=["id"])["id"].to_pylist()
        assert tuple(limited[0])[1:] == (data_file.as_uri(), 0, data_file.stat().st_size)
        assert [row.id for row in metadata_rows] == [1, 3]
        assert all(row.file_name for row in metadata_rows)
        for row in metadata_rows:
            data_file = _local_table_path(row.file_name)
            assert data_file.is_file()
            assert row.block_start == 0
            assert row.block_length == data_file.stat().st_size

        metadata = _find_latest_metadata(table_path)
        snapshot = _assert_current_snapshot_metadata(
            table_path,
            metadata,
            expected_metadata_version=3,
            expected_snapshot_count=2,
        )
        summary = snapshot["summary"]
        assert summary["operation"] == "delete"
        assert summary["added-delete-files"] == "1"
        assert summary["added-position-delete-files"] == "1"
        assert summary["added-position-deletes"] == "1"
        assert "deleted-records" not in summary
        assert "added-equality-delete-files" not in summary
        assert summary["total-data-files"] == "1"
        assert summary["total-delete-files"] == "1"
        assert summary["total-records"] == "3"

        manifests = _current_manifest_list(metadata)["manifests"]
        data_manifests = [manifest for manifest in manifests if manifest.get("content") == "data"]
        delete_manifests = [manifest for manifest in manifests if manifest.get("content") == "deletes"]
        assert data_manifests
        assert all(manifest["sequence-number"] < snapshot["sequence-number"] for manifest in data_manifests)
        assert len(delete_manifests) == 1
        assert delete_manifests[0]["sequence-number"] == snapshot["sequence-number"]
        assert delete_manifests[0]["added-files-count"] == 1
        assert delete_manifests[0]["added-rows-count"] == 1

        assert _delete_manifest_count(table_path, "added-files-count") == 1
        assert _delete_manifest_count(table_path, "added-rows-count") == 1

        entries = _current_delete_entries(table_path)
        assert len(entries) == 1
        delete_file = entries[0].data_file
        assert delete_file.content == DataFileContent.POSITION_DELETES
        assert not delete_file.equality_ids
        assert getattr(delete_file, "referenced_data_file", None) is None
        assert delete_file.file_path.startswith(f"{(table_path / 'custom_data').as_uri()}/")

        delete_rows = pq.read_table(_local_table_path(delete_file.file_path)).to_pylist()
        assert len(delete_rows) == 1
        deleted = delete_rows[0]
        assert set(deleted) == {"file_path", "pos"}
        original_rows = pq.read_table(_local_table_path(deleted["file_path"])).to_pylist()
        assert original_rows[deleted["pos"]] == {"id": 2, "name": "drop-2", "flag": "drop"}
        assert StaticTable.from_metadata(
            _latest_metadata_path(table_path).as_uri(), properties=pyiceberg_file_io_properties()
        ).scan().to_arrow().to_pylist() == [
            {"id": 1, "name": "keep-1", "flag": "keep"},
            {"id": 3, "name": "keep-3", "flag": "keep"},
        ]
    finally:
        _drop_table(spark, table_name)


@pytest.fixture
def streamed_join_iceberg(tmp_path):
    # Keep the scan and streamed probe together, including on local-cluster workers.
    with (
        spark_connect_server({"SAIL_EXECUTION__DEFAULT_PARALLELISM": "1"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        name = "iceberg_streamed_join"
        path = tmp_path / name
        try:
            spark.sql(f"""
                CREATE TABLE {name} (id BIGINT, label STRING)
                USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'
                TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')
            """)
            spark.sql("INSERT INTO iceberg_streamed_join VALUES (101,'a'),(102,'b'),(103,'c')")
            spark.sql("INSERT INTO iceberg_streamed_join VALUES (105,'d'),(107,'e')")
            spark.sql("DELETE FROM iceberg_streamed_join WHERE id=102").collect()
            # A post-delete append supplies a clean branch alongside delete-aware files.
            spark.sql("INSERT INTO iceberg_streamed_join VALUES (109,'fresh')")

            [entry] = _current_delete_entries(path)
            assert entry.data_file.content == DataFileContent.POSITION_DELETES
            delete_path = _local_table_path(entry.data_file.file_path)
            [deleted] = pq.read_table(delete_path).to_pylist()
            assert pq.read_table(_local_table_path(deleted["file_path"])).to_pylist()[deleted["pos"]] == {
                "id": 102,
                "label": "b",
            }
            # Independently decode the data artifacts, not a second Sail query.
            expected = {}
            file_ids = []
            for data_path in path.rglob("*.parquet"):
                if data_path == delete_path:
                    continue
                records = pq.read_table(data_path).to_pylist()
                file_ids.append(sorted(record["id"] for record in records))
                for record in records:
                    expected[record["id"]] = (record["label"], data_path.as_uri(), 0, data_path.stat().st_size)
            assert sorted(file_ids) == [[101, 102, 103], [105, 107], [109]]
            del expected[102]
            assert {key: value[0] for key, value in expected.items()} == {
                101: "a",
                103: "c",
                105: "d",
                107: "e",
                109: "fresh",
            }
            yield spark, expected
        finally:
            _drop_table(spark, name)


@pytest.mark.parametrize("context", ["direct", "cross", "right", "materialized_cross", "materialized_right"])
def test_input_file_metadata_streamed_join_with_deletes(streamed_join_iceberg, context):
    spark, expected = streamed_join_iceberg
    metadata = (
        "input_file_name() AS file_name, input_file_block_start() AS block_start, "
        "input_file_block_length() AS block_length"
    )
    source = "iceberg_streamed_join"
    if context.startswith("materialized"):
        source = f"(SELECT id, label, {metadata} FROM {source})"  # noqa: S608
        metadata = "t.file_name, t.block_start, t.block_length"
    if context.endswith("cross"):
        source = f"range(101,102) r CROSS JOIN {source} t"
    elif context.endswith("right"):
        source = f"range(101,104) r RIGHT JOIN {source} t ON r.id=t.id"
    else:
        source = f"{source} t"
    dataframe = spark.sql(f"SELECT t.id, t.label, {metadata} FROM {source}")  # noqa: S608
    rows = dataframe.collect()
    assert sorted(row.id for row in rows) == [101, 103, 105, 107, 109]
    # Spark 4.0.4 + Iceberg 1.10.0 confirms provenance after deletes in both joins.
    # Sail reads whole files here; Spark's manifest-derived splits may start at 4.
    assert {row.id: tuple(row)[1:] for row in rows} == expected
    for field, data_type in [("file_name", "string"), ("block_start", "bigint"), ("block_length", "bigint")]:
        assert dataframe.schema[field].dataType.simpleString() == data_type
        assert not dataframe.schema[field].nullable


def test_iceberg_sql_delete_partitioned_and_noop(spark, tmp_path):
    table_name = "iceberg_sql_delete_partitioned"
    table_path = tmp_path / table_name

    _drop_table(spark, table_name)
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id BIGINT,
              flag STRING,
              part STRING
            )
            USING iceberg
            PARTITIONED BY (part)
            LOCATION '{_uri_sql(table_path)}'
            TBLPROPERTIES (
              'format-version' = '2',
              'write.delete.mode' = 'merge-on-read'
            )
            """
        )
        empty_table_metadata = _find_latest_metadata(table_path)
        spark.sql("DELETE FROM iceberg_sql_delete_partitioned WHERE flag = 'drop'").collect()
        _assert_noop_snapshot(empty_table_metadata, _find_latest_metadata(table_path), "delete")
        assert spark.table(table_name).collect() == []

        spark.sql(
            """
            INSERT INTO iceberg_sql_delete_partitioned
            SELECT * FROM VALUES
              (1, 'keep', 'A'),
              (2, 'drop', 'A'),
              (3, 'keep', 'B')
            """
        )
        before_metadata = _find_latest_metadata(table_path)

        spark.sql("DELETE FROM iceberg_sql_delete_partitioned WHERE flag = 'missing'").collect()
        _assert_noop_snapshot(before_metadata, _find_latest_metadata(table_path), "delete")
        assert [tuple(row) for row in spark.table(table_name).orderBy("id").collect()] == [
            (1, "keep", "A"),
            (2, "drop", "A"),
            (3, "keep", "B"),
        ]

        spark.sql("DELETE FROM iceberg_sql_delete_partitioned WHERE flag = 'drop'").collect()
        entries = _current_delete_entries(table_path)
        assert len(entries) == 1
        assert entries[0].data_file.content == DataFileContent.POSITION_DELETES
        assert entries[0].data_file.partition == Record("A")
        metadata = _find_latest_metadata(table_path)
        assert len(metadata["snapshots"]) == 4
        rows = [
            tuple(row)
            for row in spark.sql("SELECT id, flag, part FROM iceberg_sql_delete_partitioned ORDER BY id").collect()
        ]
        assert rows == [
            (1, "keep", "A"),
            (3, "keep", "B"),
        ]
    finally:
        _drop_table(spark, table_name)


@pytest.mark.parametrize("existing_delete", [False, True])
def test_iceberg_sql_delete_prunes_files_and_preserves_positions(spark, sql_catalog, existing_delete):
    from pysail.tests._dev.spark.iceberg.test_iceberg_data_skipping import unavailable_iceberg_files

    identifier = "default.delete_pruning"
    name = "iceberg_delete_pruning"
    table = sql_catalog.create_table(
        identifier,
        Schema(NestedField(1, "id", LongType(), required=False)),
        properties={"format-version": "2", "write.delete.mode": "merge-on-read"},
    )
    path = _local_table_path(table.location())
    try:
        for first in [1, 101, 201, 301]:
            table.append(pa.table({"id": [first, first + 1]}))
        files = [task.file for task in table.scan().plan_files()]
        selected = [file for file in files if int.from_bytes(file.lower_bounds[1], "little", signed=True) == 1]
        assert len(selected) == 1
        excluded = [file.file_path for file in files if file.file_path != selected[0].file_path]
        assert len(excluded) == 3
        if existing_delete:
            _append_equality_delete_snapshot(table, pa.table({"id": [1]}), [1])
        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{_uri_sql(path)}'")

        with unavailable_iceberg_files(excluded):
            spark.sql(f"DELETE FROM {name} WHERE id = 2").collect()  # noqa: S608

        deleted = [
            row
            for entry in _current_delete_entries(path)
            if entry.data_file.content == DataFileContent.POSITION_DELETES
            for row in pq.read_table(_local_table_path(entry.data_file.file_path)).to_pylist()
        ]
        assert deleted == [{"file_path": selected[0].file_path, "pos": 1}]
        expected = ([1] if not existing_delete else []) + [101, 102, 201, 202, 301, 302]
        assert [row.id for row in spark.table(name).orderBy("id").collect()] == expected
        if not existing_delete:
            assert (
                sorted(
                    StaticTable.from_metadata(
                        _latest_metadata_path(path).as_uri(), properties=pyiceberg_file_io_properties()
                    )
                    .scan()
                    .to_arrow()["id"]
                    .to_pylist()
                )
                == expected
            )
    finally:
        _drop_table(spark, name)
        sql_catalog.drop_table(identifier)


@pytest.mark.parametrize("transform", [IdentityTransform(), TruncateTransform(10)], ids=["identity", "truncate"])
def test_iceberg_sql_delete_nested_partition_source(spark, sql_catalog, transform):
    identifier = "default.nested_partition_delete"
    name = "iceberg_nested_partition_delete"
    table = sql_catalog.create_table(
        identifier,
        Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "s", StructType(NestedField(3, "part", LongType(), required=False)), required=False),
        ),
        partition_spec=PartitionSpec(PartitionField(3, 1000, transform, "part")),
        properties={"format-version": "2", "write.delete.mode": "merge-on-read"},
    )
    path = _local_table_path(table.location())
    try:
        table.append(
            pa.table(
                {
                    "id": [1, 2, 3, 4, 5, 6],
                    "s": pa.array(
                        [{"part": 11}, {"part": 11}, {"part": 21}, {"part": 21}, {"part": None}, None],
                        type=pa.struct([pa.field("part", pa.int64())]),
                    ),
                }
            )
        )
        source_partitions = {task.file.file_path: task.file.partition for task in table.scan().plan_files()}
        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{_uri_sql(path)}'")
        spark.sql(f"DELETE FROM {name} WHERE id IN (2, 4, 6)").collect()  # noqa: S608

        entries = _current_delete_entries(path)
        assert entries
        deleted_ids = []
        for entry in entries:
            assert entry.data_file.content == DataFileContent.POSITION_DELETES
            for deleted in pq.read_table(_local_table_path(entry.data_file.file_path)).to_pylist():
                assert entry.data_file.partition == source_partitions[deleted["file_path"]]
                original = pq.read_table(_local_table_path(deleted["file_path"])).to_pylist()
                deleted_ids.append(original[deleted["pos"]]["id"])
        assert sorted(deleted_ids) == [2, 4, 6]
        assert [row.id for row in spark.table(name).orderBy("id").collect()] == [1, 3, 5]
        assert sorted(
            StaticTable.from_metadata(_latest_metadata_path(path).as_uri(), properties=pyiceberg_file_io_properties())
            .scan()
            .to_arrow()["id"]
            .to_pylist()
        ) == [1, 3, 5]
    finally:
        _drop_table(spark, name)
        sql_catalog.drop_table(identifier)


@pytest.mark.parametrize("column_type", ["FLOAT", "DOUBLE"])
def test_iceberg_sql_delete_supports_floating_columns(spark, tmp_path, column_type):
    table_name = "iceberg_delete_floating"
    table_path = tmp_path / table_name

    _drop_table(spark, table_name)
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id BIGINT,
              measurement {column_type}
            )
            USING iceberg
            LOCATION '{_uri_sql(table_path)}'
            TBLPROPERTIES (
              'format-version' = '2',
              'write.delete.mode' = 'merge-on-read'
            )
            """
        )
        spark.sql("INSERT INTO iceberg_delete_floating SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 1.25), (2, 2.5)")
        spark.sql("DELETE FROM iceberg_delete_floating WHERE id = 1").collect()
        assert [tuple(row) for row in spark.table(table_name).collect()] == [(2, 2.5)]
        entries = _current_delete_entries(table_path)
        assert len(entries) == 1
        assert entries[0].data_file.content == DataFileContent.POSITION_DELETES
    finally:
        _drop_table(spark, table_name)


def test_iceberg_unpartitioned_equality_delete_filters_matching_rows_and_records_manifest(spark, tmp_path):
    catalog = create_sql_catalog(tmp_path)
    identifier = "default.equality_delete_global"
    table = catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "name", StringType(), required=False),
        ),
        properties={"format-version": "2"},
    )
    try:
        table.append(pa.table({"id": [1, 2, 2, 3], "name": ["keep-1", "drop-a", "drop-b", "keep-3"]}))
        table_path = _append_equality_delete_snapshot(table, pa.table({"id": [2]}), [1])

        rows = [
            tuple(row)
            for row in spark.read.format("iceberg").load(table.location()).select("id", "name").orderBy("id").collect()
        ]
        assert rows == [(1, "keep-1"), (3, "keep-3")]

        assert _delete_manifest_count(table_path, "added-files-count") == 1
        assert _delete_manifest_count(table_path, "added-rows-count") == 1

        entries = _current_delete_entries(table_path)
        assert len(entries) == 1
        assert entries[0].data_file.content == DataFileContent.EQUALITY_DELETES
        assert entries[0].data_file.equality_ids == [1]
        assert entries[0].sequence_number == _current_snapshot(_find_latest_metadata(table_path))["sequence-number"]

        name = "iceberg_delete_after_equality"
        try:
            spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{_uri_sql(table_path)}'")
            spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('write.delete.mode'='merge-on-read')")
            spark.sql(f"DELETE FROM {name} WHERE id = 3").collect()  # noqa: S608
            assert [tuple(row) for row in spark.table(name).collect()] == [(1, "keep-1")]
            position_deletes = [
                entry.data_file
                for entry in _current_delete_entries(table_path)
                if entry.data_file.content == DataFileContent.POSITION_DELETES
            ]
            assert len(position_deletes) == 1
            deleted = pq.read_table(_local_table_path(position_deletes[0].file_path)).to_pylist()
            assert len(deleted) == 1
            assert deleted[0]["pos"] == 3
        finally:
            _drop_table(spark, name)
    finally:
        catalog.drop_table(identifier)


@pytest.mark.parametrize("operation", ["rewrite-all", "remove-dangling-deletes", "changelog"])
def test_add_files_metrics_do_not_hide_equality_deletes_after_remapping(spark, tmp_path, operation):
    source = tmp_path / "source.parquet"
    pq.write_table(pa.table({"old": [40, 40], "next": [99, 88], "b": [1, 2]}), source)
    path = tmp_path / "target"

    def mapping(name):
        return json.dumps([{"field-id": 1, "names": ["a", name]}, {"field-id": 2, "names": ["b"]}])

    initial, updated = mapping("old"), mapping("next")
    spark.sql(
        f"CREATE TABLE imported_keys (a BIGINT, b BIGINT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ('format-version'='2', 'schema.name-mapping.default'='{initial}')"
    )
    try:
        spark.sql(f"CALL system.add_files('imported_keys', 'parquet.`{escape_sql_string_literal(str(source))}`')")
        spark.sql(f"ALTER TABLE imported_keys SET TBLPROPERTIES ('schema.name-mapping.default'='{updated}')")
        table = StaticTable.from_metadata(
            _latest_metadata_path(path).as_uri(), properties=pyiceberg_file_io_properties()
        )
        bounds = {1: struct.pack("<q", 99)}
        _append_equality_delete_snapshot(
            table,
            pa.table({"a": [99]}),
            [1],
            metrics={
                "lower_bounds": bounds,
                "upper_bounds": bounds,
                "null_value_counts": {1: 0},
                "value_counts": {1: 1},
            },
        )
        # Publish the external delete under the filesystem catalog's versioned name.
        metadata = _latest_metadata_path(path)
        version = _metadata_file_version(metadata)
        metadata.rename(metadata.with_name(f"v{version}.metadata.json"))
        (metadata.parent / "version-hint.text").write_text(str(version))

        assert spark.sql("SELECT * FROM imported_keys").collect() == [(88, 2)]
        if operation == "changelog":
            start = _find_latest_metadata(path)["current-snapshot-id"]
            spark.sql("DELETE FROM imported_keys WHERE b = 2")
            spark.sql(
                f"CALL system.create_changelog_view(table => 'imported_keys', options => map('start-snapshot-id','{start}'))"
            )
            assert spark.sql("SELECT a, b, _change_type FROM imported_keys_changes").collect() == [(88, 2, "DELETE")]
        else:
            spark.sql(f"CALL system.rewrite_data_files('imported_keys', options => map('{operation}', 'true'))")
            assert spark.sql("SELECT * FROM imported_keys").collect() == [(88, 2)]
    finally:
        if operation == "changelog":
            spark.catalog.dropTempView("imported_keys_changes")
        spark.sql("DROP TABLE IF EXISTS imported_keys")


def test_iceberg_equality_delete_binds_columns_by_field_id_after_rename(spark, tmp_path):
    catalog = create_sql_catalog(tmp_path)
    identifier = "default.equality_delete_renamed_column"
    table = catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "name", StringType(), required=False),
        ),
        properties={"format-version": "2"},
    )
    try:
        table.append(pa.table({"id": [1, 2, 3], "name": ["keep-1", "drop", "keep-3"]}))
        table.update_schema().rename_column("id", "renamed_id").commit()
        table = catalog.load_table(identifier)

        _append_equality_delete_snapshot(table, pa.table({"id": [2]}), [1])

        rows = [
            tuple(row)
            for row in (
                spark.read.format("iceberg")
                .load(table.location())
                .select("renamed_id", "name")
                .orderBy("renamed_id")
                .collect()
            )
        ]
        assert rows == [(1, "keep-1"), (3, "keep-3")]
    finally:
        catalog.drop_table(identifier)


def test_iceberg_equality_delete_matches_multiple_columns_with_nulls(spark, tmp_path):
    catalog = create_sql_catalog(tmp_path)
    identifier = "default.equality_delete_nulls"
    table = catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "category", StringType(), required=False),
            NestedField(3, "marker", StringType(), required=False),
        ),
        properties={"format-version": "2"},
    )
    try:
        table.append(
            pa.table(
                {
                    "id": [1, 2, 3, 4, 5],
                    "category": ["keep", "drop", "drop", None, None],
                    "marker": ["x", None, "x", "x", None],
                }
            )
        )
        delete_rows = pa.table(
            {
                "category": pa.array(["drop", None], type=pa.string()),
                "marker": pa.array([None, None], type=pa.string()),
            }
        )
        _append_equality_delete_snapshot(table, delete_rows, [2, 3])

        rows = [
            tuple(row)
            for row in (
                spark.read.format("iceberg")
                .load(table.location())
                .select("id", "category", "marker")
                .orderBy("id")
                .collect()
            )
        ]
        assert rows == [
            (1, "keep", "x"),
            (3, "drop", "x"),
            (4, None, "x"),
        ]
    finally:
        catalog.drop_table(identifier)


def test_iceberg_partitioned_equality_delete_only_applies_within_delete_partition(spark, tmp_path):
    catalog = create_sql_catalog(tmp_path)
    identifier = "default.equality_delete_partitioned"
    table = catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "payload", StringType(), required=False),
            NestedField(3, "part", StringType(), required=False),
        ),
        partition_spec=PartitionSpec(PartitionField(3, 1000, IdentityTransform(), "part")),
        properties={"format-version": "2"},
    )
    try:
        table.append(
            pa.table(
                {
                    "id": [2, 2, 3],
                    "payload": ["drop-a", "keep-b", "keep-a"],
                    "part": ["A", "B", "A"],
                }
            )
        )
        table_path = _append_equality_delete_snapshot(table, pa.table({"id": [2]}), [1], partition=Record("A"))

        rows = [
            tuple(row)
            for row in (
                spark.read.format("iceberg")
                .load(table.location())
                .select("id", "payload", "part")
                .orderBy("part", "id", "payload")
                .collect()
            )
        ]
        assert rows == [(3, "keep-a", "A"), (2, "keep-b", "B")]

        entries = _current_delete_entries(table_path)
        assert len(entries) == 1
        assert entries[0].data_file.partition == Record("A")
    finally:
        catalog.drop_table(identifier)


def test_limit_counts_survivors_after_equality_deletes(spark, tmp_path):
    catalog = create_sql_catalog(tmp_path)
    identifier = "default.limit_after_deletes"
    table = catalog.create_table(
        identifier=identifier,
        schema=Schema(NestedField(1, "id", LongType(), required=False)),
        properties={"format-version": "2"},
    )
    try:
        table.append(pa.table({"id": [1, 2, 3]}))
        table.append(pa.table({"id": [4, 5, 6]}))
        _append_equality_delete_snapshot(table, pa.table({"id": [4, 5, 6]}), [1])
        survivors = spark.read.format("iceberg").load(table.location())
        rows = survivors.limit(2).collect()
        assert len(rows) == 2
        assert {row.id for row in rows} <= {1, 2, 3}
    finally:
        catalog.drop_table(identifier)


def test_iceberg_sql_delete_duplicate_complex_rows_and_reinsert(spark, tmp_path):
    name = "iceberg_delete_complex"
    path = tmp_path / name
    try:
        spark.sql(f"""
            CREATE TABLE {name} (id BIGINT, values ARRAY<DOUBLE>, attrs MAP<STRING, STRING>)
            USING iceberg LOCATION '{_uri_sql(path)}'
            TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')
        """)
        spark.sql(f"""
            INSERT INTO {name} SELECT /*+ COALESCE(1) */ * FROM VALUES
            (3L, array(3D), map('a', 'b')),
            (1L, array(1D, NULL), map('a', 'b')),
            (2L, NULL, NULL),
            (1L, array(1D, NULL), map('a', 'b')),
            (4L, array(4D), map('a', 'b'))
        """)  # noqa: S608
        spark.sql(f"DELETE FROM {name} WHERE id = 1").collect()  # noqa: S608
        spark.sql(f"DELETE FROM {name} WHERE id = 2").collect()  # noqa: S608
        entries = _current_delete_entries(path)
        assert all(entry.data_file.content == DataFileContent.POSITION_DELETES for entry in entries)
        deleted = [
            row for entry in entries for row in pq.read_table(_local_table_path(entry.data_file.file_path)).to_pylist()
        ]
        assert sorted(row["pos"] for row in deleted) == [1, 2, 3]
        spark.sql(f"INSERT INTO {name} VALUES (1L, array(1D, NULL), map('a', 'b'))")  # noqa: S608
        assert sorted(row.id for row in spark.table(name).collect()) == [1, 3, 4]
        assert sorted(
            StaticTable.from_metadata(_latest_metadata_path(path).as_uri(), properties=pyiceberg_file_io_properties())
            .scan()
            .to_arrow()["id"]
            .to_pylist()
        ) == [
            1,
            3,
            4,
        ]
    finally:
        _drop_table(spark, name)


def test_iceberg_v2_mor_delete_partition_transforms_and_bounds(spark, tmp_path):
    name = "iceberg_v2_mor_transforms"
    path = tmp_path / name
    _drop_table(spark, name)
    try:
        spark.sql(f"""
            CREATE TABLE {name} (
              id BIGINT,
              region STRING,
              ts DATE,
              score DOUBLE,
              meta STRUCT<tag: STRING, flags: ARRAY<INT>>
            )
            USING iceberg
            PARTITIONED BY (bucket(4, id), truncate(3, region), years(ts))
            LOCATION '{_uri_sql(path)}'
            TBLPROPERTIES (
              'format-version' = '2',
              'write.delete.mode' = 'merge-on-read'
            )
        """)
        spark.sql(f"""
            INSERT INTO {name} VALUES
              (1L, 'us-east', DATE '2024-03-01', 1.5D, named_struct('tag', 'a', 'flags', array(1, 2))),
              (2L, 'us-west', DATE '2024-06-15', 2.5D, named_struct('tag', 'b', 'flags', array(3))),
              (3L, 'eu-north', DATE '2025-01-10', 3.5D, named_struct('tag', 'c', 'flags', array(4, 5))),
              (4L, 'eu-south', DATE '2025-09-20', 4.5D, named_struct('tag', 'd', 'flags', array(6)))
        """)  # noqa: S608

        spark.sql(f"DELETE FROM {name} WHERE id IN (2, 3)").collect()  # noqa: S608

        remaining = [
            (row.id, row.region, row.score, row.meta.tag)
            for row in spark.sql(f"SELECT id, region, score, meta FROM {name} ORDER BY id").collect()  # noqa: S608
        ]
        assert remaining == [(1, "us-east", 1.5, "a"), (4, "eu-south", 4.5, "d")]

        snapshot = _current_snapshot(_find_latest_metadata(path))
        summary = snapshot["summary"]
        assert summary["operation"] == "delete"
        assert int(summary["added-delete-files"]) >= 1
        assert int(summary["added-position-delete-files"]) == int(summary["added-delete-files"])
        assert summary["added-position-deletes"] == "2"

        entries = _current_delete_entries(path)
        assert entries
        for entry in entries:
            df = entry.data_file
            assert df.content == DataFileContent.POSITION_DELETES
            assert not df.equality_ids
            assert 2147483546 not in (df.value_counts or {})
            assert 2147483545 not in (df.value_counts or {})
            rows = pq.read_table(_local_table_path(df.file_path)).to_pylist()
            distinct_paths = {r["file_path"] for r in rows}
            positions = [r["pos"] for r in rows]
            if len(distinct_paths) == 1:
                only_path = next(iter(distinct_paths))
                assert df.lower_bounds[2147483546].decode() == only_path
                assert df.upper_bounds[2147483546].decode() == only_path
                assert int.from_bytes(df.lower_bounds[2147483545], "little", signed=True) == min(positions)
                assert int.from_bytes(df.upper_bounds[2147483545], "little", signed=True) == max(positions)
            else:
                assert 2147483546 not in (df.lower_bounds or {})
                assert 2147483546 not in (df.upper_bounds or {})
                assert 2147483545 not in (df.lower_bounds or {})
                assert 2147483545 not in (df.upper_bounds or {})

        assert sorted(
            StaticTable.from_metadata(_latest_metadata_path(path).as_uri(), properties=pyiceberg_file_io_properties())
            .scan()
            .to_arrow()["id"]
            .to_pylist()
        ) == [1, 4]
    finally:
        _drop_table(spark, name)


@pytest.mark.parametrize("granularity", ["partition", "file"])
def test_iceberg_v2_mor_delete_sequential_granularity_and_dml_interactions(spark, tmp_path, granularity):
    name = f"iceberg_v2_mor_seq_{granularity}"
    path = tmp_path / name
    _drop_table(spark, name)
    try:
        spark.sql(f"""
            CREATE TABLE {name} (
              id BIGINT,
              part STRING,
              score FLOAT,
              tags ARRAY<STRING>,
              attrs MAP<STRING, INT>
            )
            USING iceberg
            PARTITIONED BY (part)
            LOCATION '{_uri_sql(path)}'
            TBLPROPERTIES (
              'format-version' = '2',
              'write.delete.mode' = 'merge-on-read',
              'write.delete.granularity' = '{granularity}'
            )
        """)
        spark.sql(f"""
            INSERT INTO {name} SELECT /*+ COALESCE(1) */ * FROM VALUES
              (1L, 'p1', CAST(1.25 AS FLOAT), array('a'), map('k', 1)),
              (2L, 'p1', CAST(2.50 AS FLOAT), array('b'), map('k', 2))
        """)  # noqa: S608
        spark.sql(f"""
            INSERT INTO {name} SELECT /*+ COALESCE(1) */ * FROM VALUES
              (3L, 'p1', CAST(3.75 AS FLOAT), array('c'), map('k', 3)),
              (4L, 'p2', CAST(4.00 AS FLOAT), array('d'), map('k', 4)),
              (5L, 'p2', CAST(5.25 AS FLOAT), array('e'), map('k', 5))
        """)  # noqa: S608

        # Delete rows from both data files in partition p1 in a single MOR DELETE
        spark.sql(f"DELETE FROM {name} WHERE id IN (1, 3)").collect()  # noqa: S608

        entries = _current_delete_entries(path)
        assert all(entry.data_file.content == DataFileContent.POSITION_DELETES for entry in entries)
        assert all(entry.data_file.partition == Record("p1") for entry in entries)
        if granularity == "file":
            assert len(entries) == 2
            referenced_paths = set()
            for entry in entries:
                df = entry.data_file
                lower = df.lower_bounds[2147483546].decode()
                upper = df.upper_bounds[2147483546].decode()
                assert lower == upper
                assert 2147483545 in (df.lower_bounds or {})
                assert 2147483545 in (df.upper_bounds or {})
                referenced_paths.add(lower)
            assert len(referenced_paths) == 2
        else:
            assert len(entries) == 1
            df = entries[0].data_file
            assert 2147483546 not in (df.lower_bounds or {})
            assert 2147483546 not in (df.upper_bounds or {})
            assert 2147483545 not in (df.lower_bounds or {})
            assert 2147483545 not in (df.upper_bounds or {})

        # Second consecutive MOR DELETE on an already-deleted data file in partition p1
        spark.sql(f"DELETE FROM {name} WHERE id = 2").collect()  # noqa: S608
        assert sorted(row.id for row in spark.table(name).collect()) == [4, 5]

        # Follow-up INSERT, UPDATE, and COW DELETE after MOR deletes
        spark.sql(f"""
            INSERT INTO {name} VALUES (6L, 'p1', CAST(6.50 AS FLOAT), array('f'), map('k', 6))
        """)  # noqa: S608
        spark.sql(f"UPDATE {name} SET score = CAST(9.50 AS FLOAT) WHERE id = 4").collect()  # noqa: S608
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('write.delete.mode' = 'copy-on-write')")
        spark.sql(f"DELETE FROM {name} WHERE id = 5").collect()  # noqa: S608

        rows = [
            (row.id, row.part, round(row.score, 2))
            for row in spark.sql(f"SELECT id, part, score FROM {name} ORDER BY id").collect()  # noqa: S608
        ]
        assert rows == [(4, "p2", 9.5), (6, "p1", 6.5)]
        assert sorted(
            StaticTable.from_metadata(_latest_metadata_path(path).as_uri(), properties=pyiceberg_file_io_properties())
            .scan()
            .to_arrow()["id"]
            .to_pylist()
        ) == [4, 6]
    finally:
        _drop_table(spark, name)


def test_metadata_columns_with_position_and_equality_deletes(spark, sql_catalog):
    identifier = "default.metadata_with_deletes"
    name = "metadata_with_deletes"
    table = sql_catalog.create_table(
        identifier,
        Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "v", IntegerType(), required=False),
        ),
        properties={"write.delete.mode": "merge-on-read"},
    )
    try:
        table.append(pa.table({"id": pa.array([10, 11, 12], pa.int64()), "v": pa.array([1, 2, 3], pa.int32())}))
        table.append(pa.table({"id": pa.array([20, 21, 22], pa.int64()), "v": pa.array([4, 5, 6], pa.int32())}))
        path = _append_equality_delete_snapshot(table, pa.table({"id": pa.array([11], pa.int64())}), [1])
        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{_uri_sql(path)}'")
        # Append a clean file after the equality delete snapshot, then apply a MOR positional delete to file 2.
        spark.sql(f"INSERT INTO {name} VALUES (30L, 7), (31L, 8)").collect()  # noqa: S608
        spark.sql(f"DELETE FROM {name} WHERE id = 21").collect()  # noqa: S608

        rows = spark.sql(f"SELECT id, _file, _pos, _spec_id FROM {name} ORDER BY id").collect()  # noqa: S608
        assert [(r.id, r["_pos"], r["_spec_id"]) for r in rows] == [
            (10, 0, 0),
            (12, 2, 0),
            (20, 0, 0),
            (22, 2, 0),
            (30, 0, 0),
            (31, 1, 0),
        ]
        assert len({r["_file"] for r in rows}) == 3
        assert all(r["_file"].endswith(".parquet") for r in rows)

        filtered = spark.sql(f"SELECT id, _pos FROM {name} WHERE id >= 12 ORDER BY id").collect()  # noqa: S608
        assert [(r.id, r["_pos"]) for r in filtered] == [
            (12, 2),
            (20, 0),
            (22, 2),
            (30, 0),
            (31, 1),
        ]
    finally:
        _drop_table(spark, name)
        sql_catalog.drop_table(identifier)
