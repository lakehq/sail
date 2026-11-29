# SPDX-License-Identifier: Apache-2.0

import json
import threading
import time
import uuid
from datetime import UTC, datetime, timedelta
from email.utils import formatdate
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit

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
from pyiceberg.types import DoubleType, IntegerType, ListType, LongType, NestedField, StructType, TimestampType

from pysail.testing._dev.spark.steps.iceberg import (
    _current_snapshot,
    _find_latest_metadata,
    _latest_metadata_path,
    _metadata_file_version,
    _pyarrow_input_file,
    _write_metadata_file,
)
from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.tests._dev.spark.iceberg.utils import WindowsLocalPyArrowFileIO, create_sql_catalog

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail worker Parquet configuration")

STARTUP_METADATA_SIZE_HINT = 8192
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class _EqualityDeleteManifestWriter(ManifestWriterV2):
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


def _append_equality_delete(table_path: Path, schema: Schema, spec, ids: list[int]) -> Path:
    data_dir = table_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    delete_path = data_dir / f"equality-delete-{uuid.uuid4().hex}.parquet"
    delete_table = pa.table(
        {"id": pa.array(ids, type=pa.int64())},
        schema=pa.schema([pa.field("id", pa.int64(), metadata={b"PARQUET:field_id": b"1"})]),
    )
    pq.write_table(delete_table, delete_path)

    metadata_dir = table_path / "metadata"
    metadata = _find_latest_metadata(table_path)
    parent_snapshot = _current_snapshot(metadata)
    snapshot_id = uuid.uuid4().int & ((1 << 63) - 1)
    sequence_number = metadata.get("last-sequence-number", 0) + 1
    io = WindowsLocalPyArrowFileIO()
    manifest_path = metadata_dir / f"manifest-{uuid.uuid4().hex}.avro"
    delete_data_file = DataFile.from_args(
        content=DataFileContent.EQUALITY_DELETES,
        file_path=delete_path.as_uri(),
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=len(ids),
        file_size_in_bytes=delete_path.stat().st_size,
        equality_ids=[1],
    )
    with _EqualityDeleteManifestWriter(
        spec,
        schema,
        io.new_output(manifest_path.as_uri()),
        snapshot_id,
        "null",
    ) as writer:
        writer.add_entry(
            ManifestEntry.from_args(
                status=ManifestEntryStatus.ADDED,
                snapshot_id=snapshot_id,
                sequence_number=None,
                data_file=delete_data_file,
            )
        )
    delete_manifest = writer.to_manifest_file()

    existing_manifests = list(read_manifest_list(_pyarrow_input_file(io, parent_snapshot["manifest-list"])))
    manifest_list_path = metadata_dir / f"snap-{snapshot_id}-0-{uuid.uuid4().hex}.avro"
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
                "added-equality-delete-files": "1",
                "added-equality-deletes": str(len(ids)),
            },
            "schema-id": metadata.get("current-schema-id", 0),
        }
    )
    metadata.setdefault("snapshot-log", []).append({"snapshot-id": snapshot_id, "timestamp-ms": updated_ms})
    metadata.setdefault("metadata-log", []).append(
        {"metadata-file": latest_metadata_path.as_uri(), "timestamp-ms": previous_updated_ms}
    )
    metadata.setdefault("refs", {})["main"] = {"snapshot-id": snapshot_id, "type": "branch"}
    new_metadata_path = metadata_dir / f"{latest_metadata_version + 1:05d}-{uuid.uuid4().hex}.metadata.json"
    _write_metadata_file(new_metadata_path, metadata)
    return delete_path


@pytest.fixture(scope="session")
def http_store(tmp_path_factory):
    """Serve a WebDAV store and record the byte ranges of `GET` requests."""
    root = tmp_path_factory.mktemp("http_store").resolve()
    ranges = []

    def entry(path):
        href = quote("/" + "/".join(path.relative_to(root).parts))
        modified = formatdate(path.stat().st_mtime, usegmt=True)
        if path.is_dir():
            prop = "<resourcetype><collection/></resourcetype>"
        else:
            prop = f"<resourcetype/><getcontentlength>{path.stat().st_size}</getcontentlength>"
        return (
            f"<response><href>{href}</href><propstat><prop><getlastmodified>{modified}</getlastmodified>"
            f"{prop}</prop><status>HTTP/1.1 200 OK</status></propstat></response>"
        )

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def resolve(self, *, must_exist=True):
            rel = unquote(urlsplit(self.path).path).lstrip("/")
            for candidate in (root / rel, Path("/" + rel)):
                resolved = candidate.resolve()
                if resolved.is_relative_to(root) and (not must_exist or resolved.exists()):
                    return resolved
            return None

        def reply(self, status, body=b"", headers=()):
            self.send_response(status)
            for name, value in headers:
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def do_GET(self):
            path = self.resolve()
            if path is None or not path.is_file():
                self.reply(404)
                return
            data = path.read_bytes()
            size = len(data)
            header = self.headers.get("Range")
            if header is None:
                self.reply(200, data)
                return
            first, last = header.removeprefix("bytes=").split("-")
            if first:
                start, end = int(first), min(int(last) + 1, size) if last else size
            else:
                start, end = size - int(last), size
            ranges.append((path.relative_to(root).as_posix(), start, end))
            self.reply(206, data[start:end], [("Content-Range", f"bytes {start}-{end - 1}/{size}")])

        def do_HEAD(self):
            path = self.resolve()
            if path is None or not path.is_file():
                self.reply(404)
                return
            self.send_response(200)
            self.send_header("Content-Length", str(path.stat().st_size))
            self.send_header("Last-Modified", formatdate(path.stat().st_mtime, usegmt=True))
            self.end_headers()

        def do_PUT(self):
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            path = self.resolve(must_exist=False)
            if path is None:
                self.reply(403)
                return
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(body)
            self.reply(201)

        def do_DELETE(self):
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            path = self.resolve()
            if path is not None and path.is_file():
                path.unlink()
            self.reply(204)

        def do_PROPFIND(self):
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            path = self.resolve()
            if path is None:
                self.reply(404)
                return
            depth = self.headers.get("Depth", "infinity")
            paths = [path]
            if path.is_dir() and depth != "0":
                paths += sorted(path.rglob("*") if depth == "infinity" else path.iterdir())
            body = '<?xml version="1.0"?><multistatus xmlns="DAV:">' + "".join(map(entry, paths)) + "</multistatus>"
            self.reply(207, body.encode(), [("Content-Type", "application/xml")])

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield root, f"http://127.0.0.1:{server.server_port}", ranges
    finally:
        server.shutdown()
        server.server_close()


@pytest.fixture(scope="module", params=["local", "local-cluster"])
def remote(request, http_store):
    _, base_url, _ = http_store
    with spark_connect_server(
        envs={
            "SAIL_MODE": request.param,
            "SAIL_EXECUTION__DEFAULT_PARALLELISM": "2",
            "SAIL_CLUSTER__WORKER_MAX_COUNT": "2",
            "SAIL_PARQUET__METADATA_SIZE_HINT": str(STARTUP_METADATA_SIZE_HINT),
            # Every scan reads the Parquet footers it needs, so that the requests show the hint.
            "SAIL_PARQUET__FILE_METADATA_CACHE__TYPE": "none",
            "SAIL_EXECUTION__CHECKPOINT__PATH": f"{base_url}/_checkpoints",
            # The HTTP object store reads its client options from the environment.
            "allow_http": "true",
        }
    ) as server:
        yield server.remote


@pytest.fixture
def http_ranges(http_store):
    root, base_url, ranges = http_store
    sub = f"case-{uuid.uuid4().hex}"
    case_dir = root / sub
    case_dir.mkdir(parents=True, exist_ok=True)
    ranges.clear()
    return root, case_dir, f"{base_url}/{sub}", ranges


@pytest.mark.parametrize("table_format", ["delta", "iceberg"])
@pytest.mark.parametrize("metadata_as_data", [False, True])
# The session resolution must reach Delta and Iceberg scans that workers build, and RESET restores
# the resolution the session started with (Sail's rather than DataFusion's default) without any
# post-RESET session configuration mutation.
@pytest.mark.parametrize(
    ("statements", "truncate_to_ms"),
    [
        ([], False),
        (["SET datafusion.execution.parquet.coerce_int96 = 'ms'"], True),
        (["RESET datafusion.execution.parquet.coerce_int96"], False),
        (
            [
                "SET datafusion.execution.parquet.coerce_int96 = 'ms'",
                "RESET datafusion.execution.parquet.coerce_int96",
            ],
            False,
        ),
        (["SET datafusion.execution.parquet.coerce_int96 = 'ms'", "RESET"], False),
    ],
    ids=["startup", "set", "reset", "set-and-reset", "set-and-reset-all"],
)
def test_lake_int96_timestamp_resolution(remote, tmp_path, table_format, metadata_as_data, statements, truncate_to_ms):
    path = tmp_path / "timestamps.parquet"
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), metadata={"PARQUET:field_id": "1"}),
            pa.field("ts", pa.timestamp("us"), metadata={"PARQUET:field_id": "2"}),
        ]
    )
    # The year 3000 fits in microseconds but overflows a nanosecond timestamp.
    timestamps = [
        datetime(2024, 1, 2, 3, 4, 5, 678901, tzinfo=UTC),
        datetime(3000, 1, 2, 3, 4, 5, 678901, tzinfo=UTC),
        None,
    ]
    data = pa.table({"id": [0, 1, 2], "ts": timestamps}, schema=schema)
    pq.write_table(data, path, use_deprecated_int96_timestamps=True, store_schema=False)
    catalog = None
    if table_format == "delta":
        log = tmp_path / "_delta_log"
        log.mkdir()
        fields = [
            {"name": name, "type": kind, "nullable": True, "metadata": {}}
            for name, kind in [("id", "long"), ("ts", "timestamp")]
        ]
        actions = [
            {"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}},
            {
                "metaData": {
                    "id": "int96",
                    "format": {"provider": "parquet", "options": {}},
                    "schemaString": json.dumps({"type": "struct", "fields": fields}),
                    "partitionColumns": [],
                    "configuration": {},
                    "createdTime": 0,
                }
            },
            {
                "add": {
                    "path": path.name,
                    "partitionValues": {},
                    "size": path.stat().st_size,
                    "modificationTime": 0,
                    "dataChange": True,
                    "stats": json.dumps({"numRecords": 3}),
                }
            },
        ]
        (log / "00000000000000000000.json").write_text("".join(json.dumps(action) + "\n" for action in actions))
        location = str(tmp_path)
    else:
        catalog = create_sql_catalog(tmp_path)
        table = catalog.create_table(
            "default.int96",
            schema=Schema(NestedField(1, "id", LongType()), NestedField(2, "ts", TimestampType())),
        )
        with table.transaction() as transaction, transaction.update_snapshot().fast_append() as append:
            append.append_data_file(
                DataFile.from_args(
                    content=DataFileContent.DATA,
                    file_path=path.as_uri(),
                    file_format=FileFormat.PARQUET,
                    partition={},
                    record_count=3,
                    file_size_in_bytes=path.stat().st_size,
                    spec_id=0,
                )
            )
        location = table.location()
    try:
        with spark_session_factory(remote) as sessions:
            spark = sessions.create()
            for statement in statements:
                spark.sql(statement).collect()
            query = (
                spark.read.format(table_format)
                .option("metadataAsDataRead", str(metadata_as_data).lower())
                .load(location)
            )
            if metadata_as_data:
                node = "DeltaScanByAddsExec" if table_format == "delta" else "IcebergScanByDataFilesExec"
                assert node in query._explain_string()  # noqa: SLF001
            rows = query.orderBy("id").selectExpr("unix_micros(ts) AS ts").collect()
        expected = [
            None
            if ts is None
            else (
                (ts - EPOCH) // timedelta(milliseconds=1) * 1000
                if truncate_to_ms
                else (ts - EPOCH) // timedelta(microseconds=1)
            )
            for ts in timestamps
        ]
        assert [row.ts for row in rows] == expected
    finally:
        if catalog is not None:
            catalog.drop_table("default.int96")


# The Parquet data files, Delta checkpoints and V2 sidecars, Iceberg data and delete files, and
# DataFrame checkpoints read by scans all use the session metadata size hint.
@pytest.mark.parametrize(
    "source",
    [
        "parquet",
        "delta",
        "delta-metadata-as-data",
        "delta-checkpoint-metadata-as-data",
        "delta-v2-checkpoint-metadata-as-data",
        "iceberg",
        "iceberg-metadata-as-data",
        "iceberg-position-delete",
        "iceberg-equality-delete",
        pytest.param("local-checkpoint", marks=pytest.mark.spark(version=">=4")),
    ],
)
def test_scans_use_session_metadata_size_hint(remote, http_ranges, source):
    store_root, case_dir, url, ranges = http_ranges
    table = case_dir / "table"
    checkpoint = source.startswith(("delta-checkpoint", "delta-v2-checkpoint"))
    v2_checkpoint = source.startswith("delta-v2-checkpoint")
    metadata_as_data = source.endswith("metadata-as-data")
    is_iceberg = source.startswith("iceberg")
    table_name = f"hint_tbl_{uuid.uuid4().hex[:8]}"
    expected = 8191 * 8192 // 2
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        try:
            # Random doubles keep each data file larger than the startup hint.
            frame = spark.range(0, 8192, 1, 2).selectExpr("id", "rand(0) AS v")
            if source == "parquet":
                frame.write.parquet(str(table))
                files = list(table.glob("*.parquet"))
            elif source == "local-checkpoint":
                before = set((store_root / "_checkpoints").rglob("*.parquet"))
                prev_active = type(spark).getActiveSession()
                type(spark)._active_session.session = spark  # noqa: SLF001
                try:
                    checkpointed = frame.localCheckpoint()
                finally:
                    type(spark)._active_session.session = prev_active  # noqa: SLF001
                files = sorted(set((store_root / "_checkpoints").rglob("*.parquet")) - before)
            elif is_iceberg:
                spark.sql(
                    f"CREATE TABLE {table_name} (id BIGINT, v DOUBLE) USING iceberg "
                    f"LOCATION '{table.as_uri()}' "
                    f"TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')"
                ).collect()
                frame.writeTo(table_name).append()
                if source == "iceberg-position-delete":
                    spark.sql(f"DELETE FROM {table_name} WHERE id < 64").collect()  # noqa: S608
                    expected -= 63 * 64 // 2
                elif source == "iceberg-equality-delete":
                    iceberg_schema = Schema(
                        NestedField(1, "id", LongType()),
                        NestedField(2, "v", DoubleType()),
                    )
                    from pyiceberg.partitioning import PartitionSpec

                    _append_equality_delete(table, iceberg_schema, PartitionSpec(), list(range(64)))
                    expected -= 63 * 64 // 2
                files = list((table / "data").glob("*.parquet"))
            else:
                interval = "1" if checkpoint else "10"
                writer = frame.write.format("delta").option("delta.checkpointInterval", interval)
                if v2_checkpoint:
                    writer = writer.option("delta.checkpointPolicy", "v2")
                writer.save(str(table))
                if checkpoint:
                    # Many commits keep the checkpoint / sidecar larger than the startup hint.
                    for _ in range(25):
                        append = spark.range(0, 16, 1, 8).selectExpr("id", "rand(1) AS v")
                        append.write.format("delta").mode("append").save(str(table))
                    expected += 25 * (15 * 16 // 2)
                files = [
                    *table.glob("*.parquet"),
                    *(table / "_delta_log").glob("*.checkpoint.parquet"),
                    *(table / "_delta_log" / "_sidecars").glob("*.parquet"),
                ]

            sizes = {file.relative_to(store_root).as_posix(): file.stat().st_size for file in files}
            assert sizes
            data_sizes = [
                size
                for name, size in sizes.items()
                if ".checkpoint" not in name and "_sidecars/" not in name and "delete" not in name
            ]
            assert max(data_sizes) > STARTUP_METADATA_SIZE_HINT
            assert checkpoint or min(data_sizes) > STARTUP_METADATA_SIZE_HINT
            assert min(sizes.values()) > 128

            ranges.clear()
            spark.sql("SET datafusion.execution.parquet.metadata_size_hint = 128").collect()
            if source == "parquet":
                query = spark.read.parquet(f"{url}/table")
            elif source == "local-checkpoint":
                query = checkpointed
            elif is_iceberg:
                use_meta = metadata_as_data or source in ("iceberg-position-delete", "iceberg-equality-delete")
                query = (
                    spark.read.format("iceberg")
                    .option("metadataAsDataRead", str(use_meta).lower())
                    .load(f"{url}/table")
                )
                if metadata_as_data:
                    assert "IcebergScanByDataFilesExec" in query._explain_string()  # noqa: SLF001
            else:
                query = (
                    spark.read.format("delta")
                    .option("metadataAsDataRead", str(metadata_as_data).lower())
                    .load(f"{url}/table")
                )
                if metadata_as_data:
                    assert "DeltaScanByAddsExec" in query._explain_string()  # noqa: SLF001
            # The sum needs the data, which statistics cannot answer.
            assert query.selectExpr("sum(id) AS s").collect()[0].s == expected
        finally:
            if is_iceberg:
                spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()

    footers = {(name, end - start) for name, start, end in ranges if end == sizes.get(name)}
    assert footers == {(name, 128) for name, _ in footers}
    non_log_files = {name for name in sizes if ".checkpoint" not in name and "_sidecars/" not in name}
    assert non_log_files <= {name for name, _ in footers}
    if v2_checkpoint:
        assert any("_sidecars/" in name for name, _ in footers)
    elif checkpoint:
        assert max(name for name in sizes if ".checkpoint" in name) in {name for name, _ in footers}


def test_metadata_size_hint_boundaries_and_reset(remote, http_ranges):
    store_root, case_dir, url, ranges = http_ranges
    table = case_dir / "table"
    expected = 8191 * 8192 // 2
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark.range(0, 8192, 1, 2).selectExpr("id", "rand(0) AS v").write.parquet(str(table))
        files = list(table.glob("*.parquet"))
        sizes = {file.relative_to(store_root).as_posix(): file.stat().st_size for file in files}
        assert sizes
        assert min(sizes.values()) > STARTUP_METADATA_SIZE_HINT

        def footer_lengths(*, options=None):
            ranges.clear()
            reader = spark.read
            if options:
                for k, v in options.items():
                    reader = reader.option(k, v)
            assert reader.parquet(f"{url}/table").selectExpr("sum(id) AS s").collect()[0].s == expected
            return {(name, end - start) for name, start, end in ranges if end == sizes.get(name)}

        # Startup hint (8192), SET override (128), targeted RESET, and bare RESET.
        assert footer_lengths() == {(name, STARTUP_METADATA_SIZE_HINT) for name in sizes}
        spark.sql("SET datafusion.execution.parquet.metadata_size_hint = 128").collect()
        assert footer_lengths() == {(name, 128) for name in sizes}
        spark.sql("RESET datafusion.execution.parquet.metadata_size_hint").collect()
        assert footer_lengths() == {(name, STARTUP_METADATA_SIZE_HINT) for name in sizes}
        spark.sql("SET datafusion.execution.parquet.metadata_size_hint = 128").collect()
        spark.sql("RESET").collect()
        assert footer_lengths() == {(name, STARTUP_METADATA_SIZE_HINT) for name in sizes}

        # Boundary hint 1 (< 8-byte trailer): reads 1 byte then 8-byte trailer, never startup hint.
        spark.sql("SET datafusion.execution.parquet.metadata_size_hint = 1").collect()
        assert footer_lengths() == {(name, length) for name in sizes for length in (1, 8)}

        # Boundary hint larger than file size: clamps start to 0 and reads the full file once.
        spark.sql("SET datafusion.execution.parquet.metadata_size_hint = 1048576").collect()
        assert footer_lengths() == set(sizes.items())

        # Explicit reader option `"0"` disables prefetch (`None`), reading the 8-byte trailer first.
        spark.sql("RESET").collect()
        assert footer_lengths(options={"metadata_size_hint": "0"}) == {(name, 8) for name in sizes}
