# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: S608

import json
import os
import struct

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql.types import StringType, StructField, StructType

from pysail.testing._dev.spark.steps.iceberg import _current_snapshot, _find_latest_metadata, _write_metadata
from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.iceberg.utils import _local_file_path

_COLLECT_ON_WRITE = "SAIL_EXECUTION__ICEBERG_STATISTICS__COLLECT_ON_WRITE"
_COLLECT_ON_WRITE_MIN_ROWS = "SAIL_EXECUTION__ICEBERG_STATISTICS__COLLECT_ON_WRITE_MIN_ROWS"


def _blobs(file):
    content = _local_file_path(file["statistics-path"]).read_bytes()
    assert len(content) == file["file-size-in-bytes"]
    start = len(content) - file["file-footer-size-in-bytes"]
    assert content[:4] == content[start : start + 4] == content[-4:] == b"PFA1"
    assert struct.unpack("<ii", content[-12:-4]) == (len(content) - start - 16, 0)
    blobs = json.loads(content[start + 4 : -12])["blobs"]
    assert [{k: v for k, v in b.items() if k not in {"length", "offset", "compression-codec"}} for b in blobs] == file[
        "blob-metadata"
    ]
    sketches = {}
    for blob in blobs:
        data = content[blob["offset"] : blob["offset"] + blob["length"]]
        with pa.CompressedInputStream(pa.BufferReader(data), blob["compression-codec"]) as stream:
            sketches[blob["fields"][0]] = (int(blob["properties"]["ndv"]), stream.read())
    return sketches


def test_table_stats_snapshot_schema_and_sketches(spark, tmp_path):
    # Apache Iceberg 1.12.0 TestComputeTableStatsProcedure and TestComputeTableStatsAction.
    name = "ndv_stats"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id INT, p STRING, s STRUCT<x:INT>)
        USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'""")
    call = f"CALL system.compute_table_stats('{name}')"
    try:
        empty = spark.sql(call)
        assert empty.schema == StructType([StructField("statistics_file", StringType(), True)])
        assert empty.collect() == []
        spark.sql(f"""INSERT INTO {name} VALUES (1,'a',NULL), (1,'a',named_struct('x',4)),
            (2,'b',named_struct('x',4)), (3,'',NULL), (4,NULL,named_struct('x',5))""")
        old = _find_latest_metadata(path)["current-snapshot-id"]
        result = spark.sql(call).first()
        file = _find_latest_metadata(path)["statistics"][0]
        assert file["statistics-path"] == result.statistics_file
        assert file["snapshot-id"] == old
        blobs = _blobs(file)
        assert {k: v[0] for k, v in blobs.items()} == {1: 4, 2: 2}
        # Retained hashes of the ordered compact sketches from Spark 4.1.3 / Iceberg 1.12.0.
        assert blobs[1][1][16:].hex() == "ab129f62d10914095d9caa2282e0f9241bc99e1a19099d7987c967fd15c6547f"
        assert blobs[2][1][16:].hex() == "857f40b689c7e53417c11d528507017b"
        spark.sql(f"ALTER TABLE {name} RENAME COLUMN id TO renamed")
        spark.sql(f"INSERT INTO {name} VALUES (9,'c',named_struct('x',6))")
        spark.sql(call).collect()
        before = _find_latest_metadata(path)
        latest = before["current-snapshot-id"]
        assert latest != old
        result = spark.sql(f"""CALL system.compute_table_stats(table => '{name}', snapshot_id => {old},
            columns => array('s.x','id','id'))""").first()
        after = _find_latest_metadata(path)
        assert after["snapshots"] == before["snapshots"]
        files = {f["snapshot-id"]: f for f in after["statistics"]}
        assert files[old]["statistics-path"] == result.statistics_file
        # The sketch of `p` was not recomputed, so it is kept.
        assert {k: v[0] for k, v in _blobs(files[old]).items()} == {4: 2, 1: 4, 2: 2}
        assert _blobs(files[latest])[1][0] == 5
        for args, error in [
            ("snapshot_id => -42", "Snapshot not found"),
            ("columns => array('id')", "Can't find column"),
            ("columns => array('s')", "non-primitive"),
            ("columns => array()", "null/empty"),
        ]:
            with pytest.raises(Exception, match=error):
                spark.sql(f"CALL system.compute_table_stats(table => '{name}', {args})").collect()
        assert _find_latest_metadata(path) == after
        with pytest.raises(Exception, match="Table must be partitioned"):
            spark.sql(f"CALL system.compute_partition_stats('{name}')").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_table_stats_keeps_blobs_of_other_writers(spark, tmp_path):
    name = "ndv_stats_foreign_blobs"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id INT, p STRING)
        USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'""")
    call = f"CALL system.compute_table_stats(table => '{name}', columns => array('{{}}'))"
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 'a'), (2, 'b')")
        spark.sql(call.format("id")).collect()
        file = _find_latest_metadata(path)["statistics"][0]
        stats = _local_file_path(file["statistics-path"])
        content = stats.read_bytes()
        start = len(content) - file["file-footer-size-in-bytes"]
        body, footer = content[:start], json.loads(content[start + 4 : -12])
        # Two blobs that differ only in their properties. The table metadata lists the first.
        for payload in (b"first", b"second"):
            footer["blobs"].append(
                {
                    "type": "custom-v1",
                    "snapshot-id": file["snapshot-id"],
                    "sequence-number": 1,
                    "fields": [],
                    "offset": len(body),
                    "length": len(payload),
                    "properties": {"key": payload.decode()},
                }
            )
            body += payload
        listed = {k: v for k, v in footer["blobs"][-2].items() if k not in {"offset", "length"}}
        metadata_file = max((path / "metadata").glob("*.metadata.json"), key=lambda p: p.stat().st_mtime_ns)
        metadata = json.loads(metadata_file.read_text())
        metadata["statistics"][0]["blob-metadata"].append(listed)
        metadata_file.write_text(json.dumps(metadata))
        encoded = json.dumps(footer).encode()
        stats.write_bytes(body + b"PFA1" + encoded + struct.pack("<ii", len(encoded), 0) + b"PFA1")

        for column in ("p", "id"):
            spark.sql(call.format(column)).collect()
        file = _find_latest_metadata(path)["statistics"][0]
        content = _local_file_path(file["statistics-path"]).read_bytes()
        assert len(content) == file["file-size-in-bytes"]
        blobs = json.loads(content[-file["file-footer-size-in-bytes"] + 4 : -12])["blobs"]
        custom = [b for b in blobs if b["type"] == "custom-v1"]
        assert [content[b["offset"] : b["offset"] + b["length"]] for b in custom] == [b"first", b"second"]
        assert [b["properties"] for b in custom] == [{"key": "first"}, {"key": "second"}]
        assert sorted(b["fields"] for b in blobs if b not in custom) == [[1], [2]]
        # The second is still left out of the table metadata, where some readers would reject it.
        assert [b for b in file["blob-metadata"] if b["type"] == "custom-v1"] == [listed]
        assert sorted(b["fields"] for b in file["blob-metadata"] if b != listed) == [[1], [2]]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("version", [2, 3])
def test_partition_stats_full_incremental_and_reuse(spark, tmp_path, version):
    name = "partition_stats"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id BIGINT, p INT) USING iceberg PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ('format-version'='{version}', 'write.delete.mode'='merge-on-read')""")
    call = f"CALL system.compute_partition_stats('{name}')"
    try:
        empty = spark.sql(call)
        assert empty.schema == StructType([StructField("partition_statistics_file", StringType(), True)])
        assert empty.collect() == []
        spark.sql(f"INSERT INTO {name} VALUES (1, 1), (2, 1), (3, NULL)")
        old = _find_latest_metadata(path)["current-snapshot-id"]
        spark.sql(f"INSERT INTO {name} VALUES (4, 1), (5, 2)")
        before = _find_latest_metadata(path)
        old_path = spark.sql(f"CALL system.compute_partition_stats('{name}', {old})").first()[0]
        current_path = spark.sql(call).first()[0]
        assert spark.sql(call).first()[0] == current_path
        after = _find_latest_metadata(path)
        assert after["snapshots"] == before["snapshots"]
        latest = after["current-snapshot-id"]
        assert {f["snapshot-id"]: f["statistics-path"] for f in after["partition-statistics"]} == {
            old: old_path,
            latest: current_path,
        }
        for file in after["partition-statistics"]:
            local = _local_file_path(file["statistics-path"])
            assert local.stat().st_size == file["file-size-in-bytes"]
            table = pq.read_table(local)
            fields = list(table.schema)
            assert [int(f.metadata[b"PARQUET:field_id"]) for f in fields] == list(range(1, len(fields) + 1))
            assert int(fields[0].type[0].metadata[b"PARQUET:field_id"]) == 1000
            rows = table.to_pylist()
            expected = (
                [(None, 1, old), (1, 2, old)]
                if file["snapshot-id"] == old
                else [(None, 1, old), (1, 3, latest), (2, 1, latest)]
            )
            assert [
                (r["partition"]["p"], r["data_record_count"], r["last_updated_snapshot_id"]) for r in rows
            ] == expected
            assert all(r["total_record_count"] is None and r["total_data_file_size_in_bytes"] > 0 for r in rows)
            assert ("dv_count" in table.column_names) == (version == 3)
        spark.sql(f"DELETE FROM {name} WHERE id = 1")
        deleted = pq.read_table(_local_file_path(spark.sql(call).first()[0])).to_pylist()
        one = next(row for row in deleted if row["partition"]["p"] == 1)
        assert one["data_record_count"] == 3
        assert one["position_delete_record_count"] == 1
        assert one["position_delete_file_count"] == (1 if version == 2 else 0)
        assert one.get("dv_count", 0) == (1 if version == 3 else 0)
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()
        assert _blobs(_find_latest_metadata(path)["statistics"][0])[1][0] == 4
        with pytest.raises(Exception, match="Snapshot not found"):
            spark.sql(f"CALL system.compute_partition_stats('{name}', -42)").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize(
    ("oversized", "error"),
    [("object", "partition statistics input byte limit"), ("groups", "partition statistics group limit")],
)
def test_partition_stats_rejects_oversized_ancestor(spark, tmp_path, oversized, error):
    name = "oversized_partition_stats"
    spark.sql(f"""CREATE TABLE {name} (id INT, p INT) USING iceberg PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(tmp_path))}'""")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 10)")
        call = f"CALL system.compute_partition_stats('{name}')"
        ancestor = _local_file_path(spark.sql(call).first()[0])
        original = ancestor.read_bytes()
        spark.sql(f"INSERT INTO {name} VALUES (2, 10)")
        before = _find_latest_metadata(tmp_path)
        files = set(ancestor.parent.iterdir())
        if oversized == "object":
            # The descriptor still advertises the original size. The object itself is sparse.
            with ancestor.open("ab") as stream:
                stream.truncate(256 * 1024 * 1024 + 1)
        else:
            # Compress a large set of distinct ancestor keys into a small Parquet file.
            table = pq.read_table(ancestor)
            rows = 100_001
            key_type = table.schema.field("partition").type
            keys = pa.StructArray.from_arrays([pa.array(range(rows), type=pa.int32())], fields=list(key_type))
            expanded = table.take(pa.repeat(pa.scalar(0), rows))
            pq.write_table(expanded.set_column(0, table.schema.field(0), keys), ancestor)
        with pytest.raises(Exception, match=error):
            spark.sql(call).collect()
        assert _find_latest_metadata(tmp_path) == before
        assert set(ancestor.parent.iterdir()) == files
        ancestor.write_bytes(original)
        result = pq.read_table(_local_file_path(spark.sql(call).first()[0]))
        assert result["data_record_count"].to_pylist() == [2]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_partition_stats_across_overwrite_then_append(spark, tmp_path):
    name = "replaced_partition_stats"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id BIGINT, p INT) USING iceberg PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(path))}'""")
    call = f"CALL system.compute_partition_stats('{name}')"
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 1), (2, 2)")
        spark.sql(call).collect()
        spark.sql(f"DELETE FROM {name} WHERE p = 1")
        removed = _find_latest_metadata(path)["current-snapshot-id"]
        spark.sql(f"INSERT INTO {name} VALUES (3, 2)")
        current_path = _local_file_path(spark.sql(call).first()[0])
        rows = pq.read_table(current_path).to_pylist()
        assert [(r["partition"]["p"], r["data_record_count"]) for r in rows] == [(1, 0), (2, 2)]
        assert rows[0]["data_file_count"] == rows[0]["total_data_file_size_in_bytes"] == 0
        assert rows[0]["last_updated_snapshot_id"] == removed
        # Iceberg falls back to the target snapshot's manifests when the ancestor file is unavailable.
        current_path.unlink()
        spark.sql(f"INSERT INTO {name} VALUES (4, 3)")
        rows = pq.read_table(_local_file_path(spark.sql(call).first()[0])).to_pylist()
        assert [(r["partition"]["p"], r["data_record_count"]) for r in rows if r["data_file_count"]] == [(2, 2), (3, 1)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_partition_stats_project_old_spec_by_field_id(spark, tmp_path):
    name = "evolved_partition_stats"
    path = tmp_path / name
    spark.sql(f"""CREATE TABLE {name} (id BIGINT, p INT) USING iceberg PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ('format-version'='1')""")
    call = f"CALL system.compute_partition_stats('{name}')"
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 10)")
        spark.sql(call).collect()
        spark.sql(f"ALTER TABLE {name} REPLACE PARTITION FIELD p WITH p AS renamed")
        spark.sql(f"ALTER TABLE {name} ADD PARTITION FIELD id")
        spark.sql(f"INSERT INTO {name} VALUES (2, 10)")
        spec = _find_latest_metadata(path)["default-spec-id"]
        table = pq.read_table(_local_file_path(spark.sql(call).first()[0]))
        assert [(r["partition"], r["spec_id"], r["data_record_count"]) for r in table.to_pylist()] == [
            ({"renamed": 10, "id": None}, 0, 1),
            ({"renamed": 10, "id": 2}, spec, 1),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_stats_empty_branch_and_invalid_table(spark, tmp_path):
    name = "empty_branch_stats"
    spark.sql(
        f"CREATE TABLE {name} (p INT) USING iceberg PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
    )
    try:
        spark.sql(f"ALTER TABLE {name} CREATE BRANCH audit")
        metadata = _find_latest_metadata(tmp_path)
        branch = metadata["refs"]["audit"]["snapshot-id"]
        for procedure in ("compute_table_stats", "compute_partition_stats"):
            assert spark.sql(f"CALL system.{procedure}('{name}')").collect() == []
            with pytest.raises(Exception, match=r"(?i)(not found|does not exist|unknown table)"):
                spark.sql(f"CALL system.{procedure}('no_such_stats_table')").collect()
        assert spark.sql(f"CALL system.compute_partition_stats('{name}', {branch})").collect() == []
        assert _find_latest_metadata(tmp_path) == metadata
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_table_stats_primitive_types(spark, tmp_path):
    # TestComputeTableStatsAction exercises each type with random values.
    # Repeated and null inputs give every generated blob an independently known NDV.
    name = "typed_ndv_stats"
    types = [
        "TINYINT",
        "SMALLINT",
        "INT",
        "BIGINT",
        "TIMESTAMP",
        "TIMESTAMP_NTZ",
        "DATE",
        "DECIMAL(18,3)",
        "BINARY",
        "BOOLEAN",
        "FLOAT",
        "DOUBLE",
    ]
    fields = ", ".join(f"c{i} {t}" for i, t in enumerate(types))
    spark.sql(f"CREATE TABLE {name} ({fields}) USING iceberg LOCATION '{escape_sql_string_literal(str(tmp_path))}'")
    try:
        values = []
        for n in (1, 2, 2):
            row = [str(n)] * 4 + [
                f"TIMESTAMP '2020-01-0{n} 01:02:03'",
                f"TIMESTAMP_NTZ '2020-01-0{n} 01:02:03'",
                f"DATE '2020-01-0{n}'",
                f"{n}.123",
                f"X'0{n}'",
                str(n == 1).upper(),
                str(n),
                str(n),
            ]
            values.append("(" + ",".join(row) + ")")
        values.append("(" + ",".join(["NULL"] * len(types)) + ")")
        spark.sql(f"INSERT INTO {name} VALUES {', '.join(values)}")
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()
        assert {i: v[0] for i, v in _blobs(_find_latest_metadata(tmp_path)["statistics"][0]).items()} == dict.fromkeys(
            range(1, len(types) + 1), 2
        )
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_table_stats_unknown_column(spark, tmp_path):
    spark.sql(f"""CREATE TABLE unknown_stats (id INT, x VOID) USING iceberg
        LOCATION '{escape_sql_string_literal(str(tmp_path))}' TBLPROPERTIES ('format-version'='3')""")
    try:
        spark.sql("INSERT INTO unknown_stats VALUES (1, NULL), (2, NULL)")
        spark.sql("CALL system.compute_table_stats('unknown_stats')").collect()
        blobs = _blobs(_find_latest_metadata(tmp_path)["statistics"][0])
        assert {field: ndv for field, (ndv, _) in blobs.items()} == {1: 2, 2: 0}
    finally:
        spark.sql("DROP TABLE IF EXISTS unknown_stats")


def test_table_stats_variant_and_no_primitive_columns(spark, tmp_path):
    for name, fields, data in [
        ("variant_stats", "id INT, v VARIANT", "2, parse_json('123')"),
        ("complex_stats", "s STRUCT<x:INT>", "named_struct('x',1)"),
    ]:
        directory = tmp_path / name
        spark.sql(
            f"CREATE TABLE {name} ({fields}) USING iceberg LOCATION '{escape_sql_string_literal(str(directory))}' TBLPROPERTIES ('format-version'='3')"
        )
        try:
            spark.sql(f"INSERT INTO {name} SELECT {data}")
            if name == "variant_stats":
                spark.sql(f"CALL system.compute_table_stats('{name}')").collect()
                assert list(_blobs(_find_latest_metadata(directory)["statistics"][0])) == [1]
                with pytest.raises(Exception, match="non-primitive"):
                    spark.sql(f"CALL system.compute_table_stats('{name}', columns => array('v'))").collect()
            else:
                with pytest.raises(Exception, match="No columns found"):
                    spark.sql(f"CALL system.compute_table_stats('{name}')").collect()
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_invalid_metadata_directory_is_rejected_before_publication(spark, tmp_path):
    spark.sql(f"CREATE TABLE invalid_directory (id INT) USING iceberg LOCATION '{tmp_path.as_uri()}'")
    try:
        before = _find_latest_metadata(tmp_path)
        with pytest.raises(Exception, match="query or fragment"):
            spark.sql(
                "ALTER TABLE invalid_directory SET TBLPROPERTIES ('write.metadata.path'='archive#2026')"
            ).collect()
        assert _find_latest_metadata(tmp_path) == before
        spark.sql("INSERT INTO invalid_directory VALUES (1)")
        assert spark.table("invalid_directory").collect() == [(1,)]
    finally:
        spark.sql("DROP TABLE IF EXISTS invalid_directory")


@pytest.mark.parametrize(
    "directory",
    [
        "stats files",
        "stats%20files",
        pytest.param(r"stats\files", marks=pytest.mark.skipif(os.name == "nt", reason="Unix filename")),
    ],
)
@pytest.mark.parametrize("relative", [True, False])
def test_stats_custom_metadata_path_and_avro_ancestor(spark, tmp_path, directory, relative):
    name = "avro_partition_stats"
    path = tmp_path / "table"
    metadata = (path if relative else tmp_path) / directory
    configured = directory if relative else str(metadata)
    spark.sql(
        f"CREATE TABLE {name} (id INT, p INT) USING iceberg PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1,10),(2,10)")
        spark.sql(
            f"ALTER TABLE {name} SET TBLPROPERTIES ('write.format.default'='avro', 'write.metadata.path'='{escape_sql_string_literal(configured)}')"
        )
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()
        # The second call has to find the file of the first one to keep the sketch of `p`.
        result = spark.sql(f"CALL system.compute_table_stats(table => '{name}', columns => array('id'))").first()
        ndv = _local_file_path(result.statistics_file)
        assert b'"fields":[2]' in ndv.read_bytes()
        file = _local_file_path(spark.sql(f"CALL system.compute_partition_stats('{name}')").first()[0])
        assert ndv.parent == file.parent == metadata
        assert file.suffix == ".avro"
        assert file.read_bytes()[:4] == b"Obj\x01"
        first = spark.read.format("avro").load(str(file)).first()
        assert first.partition.p == 10
        assert first.data_record_count == 2
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('write.format.default'='parquet')")
        spark.sql(f"INSERT INTO {name} VALUES (3,20)")
        assert list(metadata.glob("manifest-*.avro"))
        assert list(metadata.glob("snap-*.avro"))
        current_file = _local_file_path(spark.sql(f"CALL system.compute_partition_stats('{name}')").first()[0])
        second = pq.read_table(current_file).to_pylist()
        assert [(row["partition"]["p"], row["data_record_count"]) for row in second] == [(10, 2), (20, 1)]
        assert second[0]["last_updated_snapshot_id"] == first.last_updated_snapshot_id
        expired = first.last_updated_snapshot_id
        result = spark.sql(
            f"CALL system.expire_snapshots('{name}', snapshot_ids => array(CAST({expired} AS BIGINT)))"
        ).first()
        assert result.deleted_statistics_files_count == 2
        assert not ndv.exists()
        assert not file.exists()
        assert current_file.is_file()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_external_partition_stats_field_ids_and_optional_counts(spark, tmp_path):
    name = "external_partition_stats"
    spark.sql(
        f"CREATE TABLE {name} (id INT, p INT) USING iceberg PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
    )
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1,10),(2,10),(3,20)")
        procedure = f"CALL system.compute_partition_stats('{name}')"
        file = _local_file_path(spark.sql(procedure).first()[0])
        original = pq.read_table(file)
        columns, arrays = [], []
        for field, array in zip(original.schema, original.columns, strict=True):
            if field.name in {"last_updated_at", "last_updated_snapshot_id"}:
                continue
            names = {
                "data_record_count": "total_data_file_size_in_bytes",
                "total_data_file_size_in_bytes": "data_record_count",
            }
            columns.append(field.with_name(names.get(field.name, field.name)))
            arrays.append(original["data_record_count"] if field.name == "total_record_count" else array)
        pq.write_table(pa.Table.from_arrays(arrays, schema=pa.schema(columns)), file)
        spark.sql(f"INSERT INTO {name} VALUES (4,10)")
        result = pq.read_table(_local_file_path(spark.sql(procedure).first()[0])).to_pylist()
        assert [(r["partition"]["p"], r["data_record_count"], r["total_record_count"]) for r in result] == [
            (10, 3, None),
            (20, 1, 1),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize(
    ("size", "expected_ndv", "digest"),
    [
        (1, 1, "e81d5c85bb25b760d465b1bb9b3447003816889278347d08c35d4cdaea3f271f"),
        (4097, 4095, "c9c45f834675a4ef17463c429f5d2208ef999586d71691a690eb49595ac40b49"),
        (65536, 64631, "2167f54c1cb4d437dd639d6474e435ec6ec0c19fa2b29be0a9d1808ea233dc85"),
    ],
)
def test_alpha_sketch_matches_java(spark, tmp_path, size, expected_ndv, digest):
    import hashlib

    # Generated with the DataSketches Java Alpha builder bundled in Iceberg 1.12.0.
    spark.sql(
        f"CREATE TABLE alpha_stats (id BIGINT) USING iceberg LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
    )
    try:
        spark.sql(f"SELECT id FROM range(0, {size}, 1, 1)").write.insertInto("alpha_stats")
        spark.sql("CALL system.compute_table_stats('alpha_stats')").collect()
        ndv, payload = _blobs(_find_latest_metadata(tmp_path)["statistics"][0])[1]
        assert ndv == expected_ndv
        assert hashlib.sha256(payload).hexdigest() == digest
    finally:
        spark.sql("DROP TABLE IF EXISTS alpha_stats")


def test_stats_with_equality_deletes(spark, sql_catalog):
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.transforms import IdentityTransform
    from pyiceberg.typedef import Record
    from pyiceberg.types import LongType, NestedField

    from pysail.tests._dev.spark.iceberg.test_iceberg_equality_delete import _append_equality_delete_snapshot

    identifier = ("default", "equality_stats")
    spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="p"))
    table = sql_catalog.create_table(
        identifier,
        Schema(NestedField(1, "id", LongType(), required=False), NestedField(2, "p", LongType(), required=False)),
        partition_spec=spec,
    )
    path = _local_file_path(table.location())
    try:
        table.append(pa.table({"id": [1, 2, 3], "p": [1, 1, 2]}))
        _append_equality_delete_snapshot(table, pa.table({"id": [1]}), [1], partition=Record(1), partition_spec=spec)
        spark.sql(f"CREATE TABLE eq_stats USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'")
        stats = spark.sql("CALL system.compute_partition_stats('eq_stats')").first()[0]
        rows = pq.read_table(_local_file_path(stats)).to_pylist()
        assert [
            (
                r["partition"]["p"],
                r["data_record_count"],
                r["equality_delete_file_count"],
                r["equality_delete_record_count"],
            )
            for r in rows
        ] == [(1, 2, 1, 1), (2, 1, 0, 0)]
        spark.sql("CALL system.compute_table_stats('eq_stats')").collect()
        assert _blobs(_find_latest_metadata(path)["statistics"][0])[1][0] == 2
    finally:
        spark.sql("DROP TABLE IF EXISTS eq_stats")
        sql_catalog.drop_table(identifier)


@pytest.mark.parametrize("procedure", ["compute_table_stats", "compute_partition_stats"])
def test_stats_system_catalog(spark, procedure):
    with pytest.raises(Exception, match=r"(?i)(system|iceberg|unsupported)"):
        spark.sql(f"CALL system.{procedure}('system.session.sessions')").collect()


def test_partition_stats_on_diverging_branches(spark, tmp_path):
    # PartitionStatsHandlerTestBase.testLatestStatsFileWithBranch
    name = "branch_partition_stats"
    call = f"CALL system.compute_partition_stats('{name}')"
    spark.sql(
        f"CREATE TABLE {name} (id INT, p INT) USING iceberg PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
    )
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 10)")
        base = _find_latest_metadata(tmp_path)["current-snapshot-id"]
        spark.sql(call).collect()
        spark.sql(f"INSERT INTO {name} VALUES (2, 20)")
        other = _find_latest_metadata(tmp_path)["current-snapshot-id"]
        other_path = spark.sql(call).first()[0]
        spark.sql(f"ALTER TABLE {name} CREATE BRANCH audit AS OF VERSION {other}")
        spark.sql(f"CALL system.set_current_snapshot('{name}', {base})").collect()
        spark.sql(f"INSERT INTO {name} VALUES (3, 30)")
        selected = _find_latest_metadata(tmp_path)["current-snapshot-id"]
        result = spark.sql(
            f"CALL system.compute_partition_stats(table => '{name}', snapshot_id => {selected})"
        ).first()[0]
        rows = pq.read_table(_local_file_path(result)).to_pylist()
        assert [(row["partition"]["p"], row["data_record_count"], row["last_updated_snapshot_id"]) for row in rows] == [
            (10, 1, base),
            (30, 1, selected),
        ]
        assert spark.sql(f"CALL system.compute_partition_stats('{name}', {other})").first()[0] == other_path
        assert [r["partition"]["p"] for r in pq.read_table(_local_file_path(other_path)).to_pylist()] == [10, 20]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize(("transform", "keep_partition"), [("p", False), ("p", True), ("bucket(32, p)", True)])
def test_partition_stats_after_dropping_source_column(spark, tmp_path, transform, keep_partition):
    from pyiceberg.transforms import BucketTransform
    from pyiceberg.types import StringType as IcebergStringType

    name = "dropped_partition_source"
    fields = f"{transform}, q" if keep_partition else transform
    spark.sql(f"""CREATE TABLE {name} (id INT, p STRING, q INT) USING iceberg
        PARTITIONED BY ({fields}) LOCATION '{escape_sql_string_literal(str(tmp_path))}'
        TBLPROPERTIES ('format-version'='2')""")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 'A', 7), (2, 'B', 7), (3, 'A', 7)")
        metadata = _find_latest_metadata(tmp_path)
        old = metadata["current-snapshot-id"]
        field_name = metadata["partition-specs"][0]["fields"][0]["name"]
        spark.sql(f"ALTER TABLE {name} DROP PARTITION FIELD {field_name}")
        spark.sql(f"ALTER TABLE {name} DROP COLUMN p")
        path = spark.sql(f"CALL system.compute_partition_stats('{name}', {old})").first()[0]
        result = pq.read_table(_local_file_path(path))
        partition = result.schema.field("partition").type
        field = partition.field(field_name)
        assert field.metadata[b"PARQUET:field_id"] == b"1000"
        expected = {"A": 2, "B": 1}
        if transform != "p":
            assert field.type == pa.int32()
            bucket = BucketTransform(32).transform(IcebergStringType())
            expected = {bucket(value): count for value, count in expected.items()}
        assert sorted((r["partition"][field_name], r["data_record_count"]) for r in result.to_pylist()) == sorted(
            expected.items()
        )
        if keep_partition:
            assert all(r["partition"]["q"] == 7 for r in result.to_pylist())
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("procedure", ["compute_table_stats", "compute_partition_stats"])
def test_stats_reject_ambiguous_store_before_publication(spark, tmp_path, procedure):
    name = "ambiguous_stats_store"
    spark.sql(f"""CREATE TABLE {name} (id INT, p INT) USING iceberg PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(tmp_path))}'""")
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 1)")
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('write.metadata.path'='memory://other/stats')")
        before = _find_latest_metadata(tmp_path)
        with pytest.raises(Exception, match="Cannot establish distinct object stores"):
            spark.sql(f"CALL system.{procedure}('{name}')").collect()
        assert _find_latest_metadata(tmp_path) == before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_table_stats_multi_partition_merge(spark, tmp_path):
    name = "multi_part_table_stats"
    spark.sql(
        f"""
        CREATE TABLE {name} (
            p INT,
            id BIGINT,
            label STRING,
            nested STRUCT<k: BIGINT>
        ) USING iceberg
        PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(tmp_path))}'
        """
    )
    try:
        spark.sql(
            f"""
            INSERT INTO {name}
            SELECT
                CAST(id % 4 AS INT) AS p,
                id,
                CONCAT('lbl_', CAST(id % 5000 AS STRING)) AS label,
                CASE WHEN id % 10 = 0 THEN NULL ELSE NAMED_STRUCT('k', id % 6000) END AS nested
            FROM RANGE(0, 20000, 1, 4)
            """
        )
        # Empty one partition via delete so both non-empty and empty partitions are merged.
        spark.sql(f"DELETE FROM {name} WHERE p = 0")
        spark.sql(
            f"CALL system.compute_table_stats('{name}', columns => array('p', 'id', 'label', 'nested.k'))"
        ).collect()
        blobs = _blobs(_find_latest_metadata(tmp_path)["statistics"][-1])
        assert blobs[1][0] == 3
        assert abs(blobs[2][0] - 15000) / 15000 < 0.05
        assert abs(blobs[3][0] - 3750) / 3750 < 0.05
        assert abs(blobs[5][0] - 4200) / 4200 < 0.05
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def _raw_puffin_blobs(file):
    content = _local_file_path(file["statistics-path"]).read_bytes()
    assert len(content) == file["file-size-in-bytes"]
    start = len(content) - file["file-footer-size-in-bytes"]
    blobs = json.loads(content[start + 4 : -12])["blobs"]
    return [(blob, content[blob["offset"] : blob["offset"] + blob["length"]]) for blob in blobs]


def test_rewrite_data_files_pure_compaction_inherits_puffin_raw_bytes_atomically(spark, tmp_path):
    name = "rewrite_inherit_puffin_raw"
    path = tmp_path / name
    spark.sql(
        f"CREATE TABLE {name} (id INT, cat STRING, drop_me INT) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        for i in range(4):
            spark.sql(f"INSERT INTO {name} VALUES ({i}, 'c{i % 2}', {i * 10})")
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()

        # Append an opaque custom lz4 blob to the Puffin file to verify zero-decompression passthrough.
        meta_file = max((path / "metadata").glob("*.metadata.json"), key=lambda p: p.stat().st_mtime_ns)
        meta = json.loads(meta_file.read_text())
        s1_id = meta["current-snapshot-id"]
        s1_entry = next(f for f in meta["statistics"] if f["snapshot-id"] == s1_id)
        stats_path = _local_file_path(s1_entry["statistics-path"])
        content = stats_path.read_bytes()
        start = len(content) - s1_entry["file-footer-size-in-bytes"]
        body, footer = content[:start], json.loads(content[start + 4 : -12])
        custom_payload = b"\x04\x22\x4d\x18opaque-lz4-custom-payload"
        custom_descriptor = {
            "type": "custom-lz4-v1",
            "snapshot-id": s1_id,
            "sequence-number": 1,
            "fields": [],
            "offset": len(body),
            "length": len(custom_payload),
            "compression-codec": "lz4",
            "properties": {"tag": "preserve"},
        }
        footer["blobs"].append(custom_descriptor)
        body += custom_payload
        encoded = json.dumps(footer).encode()
        new_content = body + b"PFA1" + encoded + struct.pack("<ii", len(encoded), 0) + b"PFA1"
        stats_path.write_bytes(new_content)
        s1_entry["file-size-in-bytes"] = len(new_content)
        s1_entry["file-footer-size-in-bytes"] = len(encoded) + 16
        s1_entry["blob-metadata"].append(
            {k: v for k, v in custom_descriptor.items() if k not in {"offset", "length", "compression-codec"}}
        )
        meta_file.write_text(json.dumps(meta))

        old_raw = _raw_puffin_blobs(s1_entry)
        old_raw_by_key = {(b["type"], tuple(b["fields"])): raw for b, raw in old_raw}

        # Drop `drop_me` (field 3) so compaction drops its Theta blob while preserving fields 1, 2, and custom.
        spark.sql(f"ALTER TABLE {name} DROP COLUMN drop_me")
        versions_before = len(list((path / "metadata").glob("*.metadata.json")))

        res = spark.sql(
            f"CALL system.rewrite_data_files(table => '{name}', options => map('min-input-files', '2'))"
        ).first()
        assert res.rewritten_data_files_count == 4
        assert res.added_data_files_count == 1

        # Exactly one metadata version was committed (AddSnapshot + SetSnapshotRef + SetStatistics atomically).
        versions_after = len(list((path / "metadata").glob("*.metadata.json")))
        assert versions_after == versions_before + 1

        after = _find_latest_metadata(path)
        s2_id = after["current-snapshot-id"]
        assert s2_id != s1_id
        s2_entry = next((f for f in after["statistics"] if f["snapshot-id"] == s2_id), None)
        assert s2_entry is not None
        assert s2_entry["statistics-path"] != s1_entry["statistics-path"]

        new_raw = _raw_puffin_blobs(s2_entry)
        new_raw_by_key = {(b["type"], tuple(b["fields"])): (b, raw) for b, raw in new_raw}
        assert set(new_raw_by_key.keys()) == {
            ("apache-datasketches-theta-v1", (1,)),
            ("apache-datasketches-theta-v1", (2,)),
            ("custom-lz4-v1", ()),
        }
        # Every retained blob's raw compressed payload bytes are bit-for-bit identical (no recompression).
        for key, (descriptor, raw) in new_raw_by_key.items():
            assert raw == old_raw_by_key[key]
            assert descriptor["snapshot-id"] == s1_id
        assert new_raw_by_key[("custom-lz4-v1", ())][0]["compression-codec"] == "lz4"

        # Unofficial `rewrite-statistics` procedure option is rejected.
        with pytest.raises(Exception, match="rewrite_data_files option 'rewrite-statistics'"):
            spark.sql(
                f"CALL system.rewrite_data_files(table => '{name}', options => map('rewrite-all', 'true', 'rewrite-statistics', 'none'))"
            ).collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_rewrite_data_files_app_config_mode_none_skips_inheritance(tmp_path):
    name = "rewrite_mode_none"
    path = tmp_path / name
    with (
        spark_connect_server(
            envs={_COLLECT_ON_WRITE: "true", "SAIL_EXECUTION__ICEBERG_STATISTICS__REWRITE_DATA_FILES_MODE": "none"}
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        isolated = sessions.create()
        isolated.sql(
            f"CREATE TABLE {name} (id INT, cat STRING) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'"
        )
        for i in range(2):
            isolated.sql(f"INSERT INTO {name} VALUES ({i}, 'c{i}')")
        isolated.sql(f"CALL system.compute_table_stats('{name}')").collect()
        rewrite = f"CALL system.rewrite_data_files(table => '{name}', options => map('rewrite-all', 'true'))"
        isolated.sql(rewrite).collect()
        after_none = _find_latest_metadata(path)
        s_new = after_none["current-snapshot-id"]
        assert not any(f["snapshot-id"] == s_new for f in after_none["statistics"])

        # Compaction discards the dropped column's values. Restoring its original
        # nullable field ID must not resurrect the old sketch on the next append.
        isolated.sql(f"ALTER TABLE {name} DROP COLUMN cat")
        isolated.sql(rewrite).collect()
        metadata = _find_latest_metadata(path)
        metadata["current-schema-id"] = after_none["current-schema-id"]
        _write_metadata(path, metadata)
        isolated.sql(rewrite).collect()
        isolated.sql(f"INSERT INTO {name} SELECT 2, 'new' FROM range(10000)")
        assert isolated.sql(f"SELECT count(DISTINCT id), count(DISTINCT cat) FROM {name}").first() == (3, 1)
        metadata = _find_latest_metadata(path)
        current = next(f for f in metadata["statistics"] if f["snapshot-id"] == metadata["current-snapshot-id"])
        assert {field: blob[0] for field, blob in _blobs(current).items()} == {1: 3}


@pytest.mark.parametrize(
    ("version", "partitioned"),
    [(2, True), (2, False), (3, True)],
)
def test_rewrite_data_files_mor_delete_digestion_self_healing_recompute(spark, tmp_path, version, partitioned):
    name = f"rewrite_mor_self_heal_v{version}_{'part' if partitioned else 'unpart'}"
    path = tmp_path / name
    part_clause = "PARTITIONED BY (p)" if partitioned else ""
    spark.sql(
        f"CREATE TABLE {name} (id INT, p STRING, cat STRING) USING iceberg {part_clause} "
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ('format-version'='{version}', 'write.delete.mode'='merge-on-read')"
    )
    try:
        spark.sql(
            f"""
            INSERT INTO {name}
            SELECT
                cast(id AS INT),
                'p0' AS p,
                concat('k', cast(id % 4 AS STRING)) AS cat
            FROM range(0, 200, 1, 1)
            """
        )
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()
        s1 = _find_latest_metadata(path)
        s1_blobs = _blobs(s1["statistics"][-1])
        assert s1_blobs[1][0] == 200
        assert s1_blobs[3][0] == 4

        # MoR DELETE removes all rows with cat IN ('k2', 'k3') -> 100 live rows, 2 distinct cat values.
        spark.sql(f"DELETE FROM {name} WHERE cat IN ('k2', 'k3')")

        # Auto mode self-heals by recomputing fresh sketches atomically.
        versions_before = len(list((path / "metadata").glob("*.metadata.json")))
        spark.sql(
            f"""
            CALL system.rewrite_data_files(
                table => '{name}',
                options => map('rewrite-all', 'true', 'remove-dangling-deletes', 'true')
            )
            """
        ).collect()
        after = _find_latest_metadata(path)
        cur_id = after["current-snapshot-id"]
        cur_stats = next((f for f in after["statistics"] if f["snapshot-id"] == cur_id), None)
        assert cur_stats is not None
        refreshed = _blobs(cur_stats)
        assert refreshed[1][0] == 100
        assert refreshed[3][0] == 2
        assert spark.sql(f"SELECT COUNT(*), COUNT(DISTINCT cat) FROM {name}").first() == (100, 2)
        # No extra standalone compute_table_stats metadata version was required beyond rewrite + dangling-delete cleanup.
        versions_after = len(list((path / "metadata").glob("*.metadata.json")))
        assert versions_after <= versions_before + 2
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_rewrite_data_files_statistics_modes_inherit_and_refresh(spark, tmp_path):
    # Table has NO prior Puffin stats: default `auto` mode does not compute on delete digestion.
    auto_name = "rewrite_stats_mode_auto"
    auto_path = tmp_path / auto_name
    spark.sql(
        f"CREATE TABLE {auto_name} (id INT, cat STRING) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(auto_path))}' "
        f"TBLPROPERTIES ('format-version'='3', 'write.delete.mode'='merge-on-read')"
    )
    try:
        spark.sql(
            f"""
            INSERT INTO {auto_name}
            SELECT cast(id AS INT), concat('k', cast(id % 4 AS STRING))
            FROM range(0, 100, 1, 1)
            """
        )
        spark.sql(f"DELETE FROM {auto_name} WHERE id >= 60")
        spark.sql(
            f"CALL system.rewrite_data_files(table => '{auto_name}', options => map('rewrite-all', 'true'))"
        ).collect()
        assert _find_latest_metadata(auto_path).get("statistics", []) == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {auto_name}")

    # `refresh` mode via Sail AppConfig computes fresh sketches even with no prior Puffin stats.
    refresh_name = "rewrite_stats_mode_refresh"
    refresh_path = tmp_path / refresh_name
    with (
        spark_connect_server(envs={"SAIL_EXECUTION__ICEBERG_STATISTICS__REWRITE_DATA_FILES_MODE": "refresh"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        isolated = sessions.create()
        isolated.sql(
            f"CREATE TABLE {refresh_name} (id INT, cat STRING) USING iceberg "
            f"LOCATION '{escape_sql_string_literal(str(refresh_path))}' "
            f"TBLPROPERTIES ('format-version'='3', 'write.delete.mode'='merge-on-read')"
        )
        isolated.sql(
            f"""
            INSERT INTO {refresh_name}
            SELECT cast(id AS INT), concat('k', cast(id % 4 AS STRING))
            FROM range(0, 100, 1, 1)
            """
        )
        isolated.sql(f"DELETE FROM {refresh_name} WHERE id >= 40")
        isolated.sql(
            f"CALL system.rewrite_data_files(table => '{refresh_name}', options => map('rewrite-all', 'true'))"
        ).collect()
        after_refresh = _find_latest_metadata(refresh_path)
        refresh_stats = next(
            (f for f in after_refresh["statistics"] if f["snapshot-id"] == after_refresh["current-snapshot-id"]), None
        )
        assert refresh_stats is not None
        assert _blobs(refresh_stats)[1][0] == 40

    # `inherit` mode via Sail AppConfig skips recompute when delete digestion leaves parent without exact stats.
    inherit_name = "rewrite_stats_mode_inherit"
    inherit_path = tmp_path / inherit_name
    with (
        spark_connect_server(envs={"SAIL_EXECUTION__ICEBERG_STATISTICS__REWRITE_DATA_FILES_MODE": "inherit"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        isolated = sessions.create()
        isolated.sql(
            f"CREATE TABLE {inherit_name} (id INT, cat STRING) USING iceberg "
            f"LOCATION '{escape_sql_string_literal(str(inherit_path))}' "
            f"TBLPROPERTIES ('format-version'='3', 'write.delete.mode'='merge-on-read')"
        )
        isolated.sql(
            f"""
            INSERT INTO {inherit_name}
            SELECT cast(id AS INT), concat('k', cast(id % 4 AS STRING))
            FROM range(0, 100, 1, 1)
            """
        )
        isolated.sql(f"CALL system.compute_table_stats('{inherit_name}')").collect()
        isolated.sql(f"DELETE FROM {inherit_name} WHERE id >= 20")
        isolated.sql(
            f"CALL system.rewrite_data_files(table => '{inherit_name}', options => map('rewrite-all', 'true'))"
        ).collect()
        after_inherit = _find_latest_metadata(inherit_path)
        assert not any(f["snapshot-id"] == after_inherit["current-snapshot-id"] for f in after_inherit["statistics"])


@pytest.mark.parametrize("partial", ["false", "true"])
def test_rewrite_refresh_expands_partial_statistics_after_deletes(tmp_path, partial):
    path = tmp_path / "refresh_subset"
    with (
        spark_connect_server(envs={"SAIL_EXECUTION__ICEBERG_STATISTICS__REWRITE_DATA_FILES_MODE": "refresh"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        spark.sql(
            f"CREATE TABLE refresh_subset (id INT, cat INT, s STRUCT<x: INT>) USING iceberg "
            f"LOCATION '{escape_sql_string_literal(str(path))}' "
            "TBLPROPERTIES ('format-version'='3', 'write.delete.mode'='merge-on-read')"
        )
        spark.sql(
            "INSERT INTO refresh_subset SELECT cast(id AS INT), cast(id % 3 AS INT), "
            "named_struct('x', cast(id % 2 AS INT)) FROM range(0, 12, 1, 1)"
        )
        spark.sql("DELETE FROM refresh_subset WHERE id >= 8")
        spark.sql("CALL system.compute_table_stats(table => 'refresh_subset', columns => array('id', 's.x'))").collect()
        [parent] = _find_latest_metadata(path)["statistics"]
        assert set(_blobs(parent)) == {1, 4}
        spark.sql(
            "CALL system.rewrite_data_files(table => 'refresh_subset', "
            f"options => map('rewrite-all', 'true', 'partial-progress.enabled', '{partial}'))"
        ).collect()
        metadata = _find_latest_metadata(path)
        current = next(f for f in metadata["statistics"] if f["snapshot-id"] == metadata["current-snapshot-id"])
        assert {field: blob[0] for field, blob in _blobs(current).items()} == {1: 8, 2: 3, 4: 2}
        assert spark.sql("SELECT id, cat, s.x FROM refresh_subset ORDER BY id").collect() == [
            (i, i % 3, i % 2) for i in range(8)
        ]


def test_rewrite_data_files_partial_progress_inherits_and_self_heals_puffin(spark, tmp_path):
    name = "rewrite_partial_progress_puffin"
    path = tmp_path / name
    spark.sql(
        f"CREATE TABLE {name} (id INT, p STRING, cat STRING) USING iceberg PARTITIONED BY (p) "
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ('format-version'='3', 'write.delete.mode'='merge-on-read')"
    )
    try:
        for p in ("a", "b"):
            for i in range(2):
                spark.sql(
                    f"""
                    INSERT INTO {name}
                    SELECT cast(id AS INT), '{p}', concat('k', cast(id % 4 AS STRING))
                    FROM range({i * 50}, {(i + 1) * 50}, 1, 1)
                    """
                )
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()

        # Pure compaction with partial-progress: every committed snapshot inherits Puffin atomically.
        spark.sql(
            f"""
            CALL system.rewrite_data_files(
                table => '{name}',
                options => map(
                    'min-input-files', '2',
                    'partial-progress.enabled', 'true',
                    'partial-progress.max-commits', '2'
                )
            )
            """
        ).collect()
        after_pure = _find_latest_metadata(path)
        assert any(f["snapshot-id"] == after_pure["current-snapshot-id"] for f in after_pure["statistics"])

        # MoR DELETE across both partitions + partial-progress rewrite -> self-heals final snapshot once.
        spark.sql(f"DELETE FROM {name} WHERE cat IN ('k2', 'k3')")
        spark.sql(
            f"""
            CALL system.rewrite_data_files(
                table => '{name}',
                options => map(
                    'rewrite-all', 'true',
                    'partial-progress.enabled', 'true',
                    'partial-progress.max-commits', '2'
                )
            )
            """
        ).collect()
        after_mor = _find_latest_metadata(path)
        mor_stats = next(
            (f for f in after_mor["statistics"] if f["snapshot-id"] == after_mor["current-snapshot-id"]), None
        )
        assert mor_stats is not None
        assert _blobs(mor_stats)[3][0] == 2
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_rewrite_data_files_mor_self_healing_does_not_copy_stale_ancestor_foreign_blobs(spark, tmp_path):
    name = "rewrite_mor_no_stale_foreign_blobs"
    path = tmp_path / name
    spark.sql(
        f"CREATE TABLE {name} (id INT, cat STRING) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ('format-version'='3', 'write.delete.mode'='merge-on-read')"
    )
    try:
        spark.sql(
            f"INSERT INTO {name} SELECT cast(id AS INT), concat('c', cast(id % 4 AS STRING)) FROM range(0, 100, 1, 1)"
        )
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()

        meta_file = max((path / "metadata").glob("*.metadata.json"), key=lambda p: p.stat().st_mtime_ns)
        meta = json.loads(meta_file.read_text())
        s1_id = meta["current-snapshot-id"]
        s1_entry = next(f for f in meta["statistics"] if f["snapshot-id"] == s1_id)
        stats_path = _local_file_path(s1_entry["statistics-path"])
        content = stats_path.read_bytes()
        start = len(content) - s1_entry["file-footer-size-in-bytes"]
        body, footer = content[:start], json.loads(content[start + 4 : -12])
        custom_payload = b"stale-pre-delete-bloom"
        custom_desc = {
            "type": "custom-bloom-v1",
            "snapshot-id": s1_id,
            "sequence-number": 1,
            "fields": [1],
            "offset": len(body),
            "length": len(custom_payload),
            "properties": {"tag": "s1"},
        }
        footer["blobs"].append(custom_desc)
        body += custom_payload
        encoded = json.dumps(footer).encode()
        new_content = body + b"PFA1" + encoded + struct.pack("<ii", len(encoded), 0) + b"PFA1"
        stats_path.write_bytes(new_content)
        s1_entry["file-size-in-bytes"] = len(new_content)
        s1_entry["file-footer-size-in-bytes"] = len(encoded) + 16
        s1_entry["blob-metadata"].append({k: v for k, v in custom_desc.items() if k not in {"offset", "length"}})
        meta_file.write_text(json.dumps(meta))

        spark.sql(f"DELETE FROM {name} WHERE id >= 50")
        spark.sql(f"CALL system.rewrite_data_files(table => '{name}', options => map('rewrite-all', 'true'))").collect()

        after = _find_latest_metadata(path)
        s3_id = after["current-snapshot-id"]
        s3_entry = next(f for f in after["statistics"] if f["snapshot-id"] == s3_id)
        blob_types = [b["type"] for b in s3_entry["blob-metadata"]]
        assert "custom-bloom-v1" not in blob_types
        assert all(b["snapshot-id"] == s3_id for b in s3_entry["blob-metadata"])
        assert _blobs(s3_entry)[1][0] == 50
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_rewrite_data_files_where_scoped_commits_when_inline_stats_recompute_fails(spark, tmp_path):
    name = "rewrite_where_best_effort_stats"
    path = tmp_path / name
    spark.sql(
        f"CREATE TABLE {name} (id INT, p STRING, v BIGINT) USING iceberg PARTITIONED BY (p) "
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ('format-version'='3', 'write.delete.mode'='merge-on-read')"
    )
    try:
        spark.sql(
            f"INSERT INTO {name} SELECT cast(id AS INT) AS id, 'good' AS p, cast(id AS BIGINT) AS v "
            f"FROM range(0, 100, 1, 1)"
        )
        spark.sql(
            f"INSERT INTO {name} SELECT cast(id AS INT) AS id, 'bad' AS p, cast(id AS BIGINT) AS v "
            f"FROM range(100, 200, 1, 1)"
        )
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()
        spark.sql(f"DELETE FROM {name} WHERE p = 'good' AND id < 50")

        bad_files = list((path / "data" / "p=bad").glob("*.parquet"))
        assert len(bad_files) == 1
        saved_bytes = bad_files[0].read_bytes()
        bad_files[0].unlink()
        try:
            result = spark.sql(
                f"CALL system.rewrite_data_files(table => '{name}', where => \"p = 'good'\", options => map('rewrite-all', 'true'))"
            ).first()
            assert result.rewritten_data_files_count == 1
            assert result.added_data_files_count == 1
            assert spark.sql(f"SELECT COUNT(*) FROM {name} WHERE p = 'good'").first()[0] == 50
            meta = _find_latest_metadata(path)
            assert not any(f["snapshot-id"] == meta["current-snapshot-id"] for f in meta.get("statistics", []))
        finally:
            bad_files[0].write_bytes(saved_bytes)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("empty_table_blob_metadata", [False, True])
def test_rewrite_data_files_rejects_stale_expired_theta_blob_on_non_replace_snapshot(
    spark, tmp_path, empty_table_blob_metadata
):
    name = f"rewrite_reject_expired_stale_{'empty' if empty_table_blob_metadata else 'meta'}"
    path = tmp_path / name
    spark.sql(
        f"CREATE TABLE {name} (id INT, cat STRING) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(
            f"INSERT INTO {name} SELECT cast(id AS INT), concat('c', cast(id % 2 AS STRING)) FROM range(0, 100, 1, 1)"
        )
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()
        meta_s1 = _find_latest_metadata(path)
        s1_stats = next(f for f in meta_s1["statistics"] if f["snapshot-id"] == meta_s1["current-snapshot-id"])

        spark.sql(
            f"INSERT INTO {name} SELECT cast(id AS INT), concat('d', cast(id % 500 AS STRING)) FROM range(100, 5100, 1, 1)"
        )

        meta_file = max((path / "metadata").glob("*.metadata.json"), key=lambda p: p.stat().st_mtime_ns)
        meta = json.loads(meta_file.read_text())
        s2_id = meta["current-snapshot-id"]
        s2_stats = json.loads(json.dumps(s1_stats))
        s2_stats["snapshot-id"] = s2_id
        if empty_table_blob_metadata:
            s2_stats["blob-metadata"] = []
        meta["snapshots"] = [s for s in meta["snapshots"] if s["snapshot-id"] == s2_id]
        meta["statistics"] = [s2_stats]
        meta_file.write_text(json.dumps(meta))

        spark.sql(f"CALL system.rewrite_data_files(table => '{name}', options => map('rewrite-all', 'true'))").collect()
        after = _find_latest_metadata(path)
        s3_id = after["current-snapshot-id"]
        assert not any(f["snapshot-id"] == s3_id for f in after.get("statistics", []))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_rewrite_data_files_preserves_subset_blob_metadata_properties(spark, tmp_path):
    name = "rewrite_preserve_subset_blob_props"
    path = tmp_path / name
    spark.sql(
        f"CREATE TABLE {name} (id INT, cat STRING) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(
            f"INSERT INTO {name} SELECT cast(id AS INT), concat('c', cast(id % 4 AS STRING)) FROM range(0, 100, 1, 1)"
        )
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()

        meta_file = max((path / "metadata").glob("*.metadata.json"), key=lambda p: p.stat().st_mtime_ns)
        meta = json.loads(meta_file.read_text())
        s1_id = meta["current-snapshot-id"]
        s1_entry = next(f for f in meta["statistics"] if f["snapshot-id"] == s1_id)
        expected_blob_metadata = json.loads(json.dumps(s1_entry["blob-metadata"]))
        stats_path = _local_file_path(s1_entry["statistics-path"])
        content = stats_path.read_bytes()
        start = len(content) - s1_entry["file-footer-size-in-bytes"]
        body, footer = content[:start], json.loads(content[start + 4 : -12])
        for blob in footer["blobs"]:
            blob.setdefault("properties", {})["sketch-k"] = "4096"
        encoded = json.dumps(footer).encode()
        new_content = body + b"PFA1" + encoded + struct.pack("<ii", len(encoded), 0) + b"PFA1"
        stats_path.write_bytes(new_content)
        s1_entry["file-size-in-bytes"] = len(new_content)
        s1_entry["file-footer-size-in-bytes"] = len(encoded) + 16
        meta_file.write_text(json.dumps(meta))

        spark.sql(f"CALL system.rewrite_data_files(table => '{name}', options => map('rewrite-all', 'true'))").collect()
        after = _find_latest_metadata(path)
        s2_id = after["current-snapshot-id"]
        s2_entry = next((f for f in after.get("statistics", []) if f["snapshot-id"] == s2_id), None)
        assert s2_entry is not None
        assert s2_entry["blob-metadata"] == expected_blob_metadata
        new_raw = _raw_puffin_blobs(s2_entry)
        assert [blob["properties"] for blob, _ in new_raw] == [blob["properties"] for blob in footer["blobs"]]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.fixture
def collect_on_write_spark():
    with (
        spark_connect_server(envs={_COLLECT_ON_WRITE: "true"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        yield sessions.create()


def test_collect_on_write_is_opt_in(spark, tmp_path):
    path = tmp_path / "cow_default"
    spark.sql(
        f"CREATE TABLE cow_default USING iceberg LOCATION '{escape_sql_string_literal(str(path))}' AS "
        "SELECT id % 7 AS k FROM range(10000)"
    )
    try:
        assert not _find_latest_metadata(path).get("statistics")
        assert not list((path / "metadata").glob("*.stats"))

        spark.sql("CALL system.compute_table_stats('cow_default')").collect()
        [manual] = _find_latest_metadata(path)["statistics"]
        assert _blobs(manual)[1][0] == 7

        spark.sql("INSERT INTO cow_default SELECT 7 FROM range(10000)")
        meta = _find_latest_metadata(path)
        assert meta["current-snapshot-id"] != manual["snapshot-id"]
        assert meta["statistics"] == [manual]
    finally:
        spark.sql("DROP TABLE IF EXISTS cow_default")


def test_collect_on_write_ctas_rtas_overwrite_and_planner_ndv(tmp_path):
    ctas_path = tmp_path / "cow_ctas"
    with (
        spark_connect_server(envs={_COLLECT_ON_WRITE: "true", _COLLECT_ON_WRITE_MIN_ROWS: "0"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        # 1. CTAS writes Puffin statistics atomically in the initial metadata version.
        spark.sql(
            f"""
            CREATE TABLE cow_ctas USING iceberg LOCATION '{escape_sql_string_literal(str(ctas_path))}' AS
            SELECT
                cast(id AS INT) AS id,
                concat('cat_', cast(id % 4 AS STRING)) AS cat,
                (id % 2 = 0) AS flag,
                cast((id % 10) * 1.25 AS DECIMAL(10, 2)) AS amt,
                named_struct('x', cast(id % 3 AS INT)) AS nested
            FROM range(0, 200, 1, 1)
            """
        )
        meta_files = list((ctas_path / "metadata").glob("*.metadata.json"))
        assert len(meta_files) == 1
        meta = _find_latest_metadata(ctas_path)
        s1_id = meta["current-snapshot-id"]
        s1_stats = next(f for f in meta["statistics"] if f["snapshot-id"] == s1_id)
        assert {k: v[0] for k, v in _blobs(s1_stats).items()} == {1: 200, 2: 4, 3: 2, 4: 10}

        # Planner consumes collect-on-write Puffin NDV immediately without compute_table_stats.
        plan = "\n".join(
            str(r[0]) for r in spark.sql("EXPLAIN COST SELECT cat, COUNT(*) FROM cow_ctas GROUP BY cat").collect()
        )
        assert "Distinct=Inexact(4)" in plan

        # 2. Full INSERT OVERWRITE replaces data and publishes fresh Puffin stats atomically.
        versions_before = len(list((ctas_path / "metadata").glob("*.metadata.json")))
        spark.sql(
            """
            INSERT OVERWRITE cow_ctas
            SELECT
                cast(id AS INT) AS id,
                concat('new_', cast(id % 2 AS STRING)) AS cat,
                true AS flag,
                cast((id % 5) * 1.00 AS DECIMAL(10, 2)) AS amt,
                named_struct('x', cast(id AS INT)) AS nested
            FROM range(1000, 1050, 1, 1)
            """
        )
        assert len(list((ctas_path / "metadata").glob("*.metadata.json"))) == versions_before + 1
        meta = _find_latest_metadata(ctas_path)
        s2_id = meta["current-snapshot-id"]
        s2_stats = next(f for f in meta["statistics"] if f["snapshot-id"] == s2_id)
        assert {k: v[0] for k, v in _blobs(s2_stats).items()} == {1: 50, 2: 2, 3: 1, 4: 5}

        # 3. Empty (0-row) INSERT OVERWRITE skips Puffin; subsequent INSERT sees empty parent and builds fresh stats.
        spark.sql("INSERT OVERWRITE cow_ctas SELECT * FROM cow_ctas WHERE false")
        meta = _find_latest_metadata(ctas_path)
        s3_id = meta["current-snapshot-id"]
        assert not any(f["snapshot-id"] == s3_id for f in meta["statistics"])

        spark.sql(
            """
            INSERT INTO cow_ctas
            SELECT
                cast(id AS INT),
                concat('after_', cast(id % 3 AS STRING)),
                (id % 2 = 0),
                cast((id % 4) * 2.00 AS DECIMAL(10, 2)),
                named_struct('x', cast(id AS INT))
            FROM range(0, 30, 1, 1)
            """
        )
        meta = _find_latest_metadata(ctas_path)
        s4_id = meta["current-snapshot-id"]
        s4_stats = next(f for f in meta["statistics"] if f["snapshot-id"] == s4_id)
        assert {k: v[0] for k, v in _blobs(s4_stats).items()} == {1: 30, 2: 3, 3: 2, 4: 4}

        # 4. CREATE OR REPLACE TABLE AS SELECT (RTAS) writes fresh Puffin stats atomically.
        versions_before = len(list((ctas_path / "metadata").glob("*.metadata.json")))
        spark.sql(
            f"""
            CREATE OR REPLACE TABLE cow_ctas USING iceberg LOCATION '{escape_sql_string_literal(str(ctas_path))}' AS
            SELECT cast(id AS INT) AS k, concat('r', cast(id % 6 AS STRING)) AS v
            FROM range(0, 60, 1, 1)
            """
        )
        assert len(list((ctas_path / "metadata").glob("*.metadata.json"))) == versions_before + 1
        meta = _find_latest_metadata(ctas_path)
        s5_id = meta["current-snapshot-id"]
        s5_stats = next(f for f in meta["statistics"] if f["snapshot-id"] == s5_id)
        assert sorted(v[0] for v in _blobs(s5_stats).values()) == [6, 60]


def test_collect_on_write_incremental_append_union_foreign_blobs_and_compaction_chain(tmp_path):
    path = tmp_path / "cow_incremental"
    with (
        spark_connect_server(envs={_COLLECT_ON_WRITE: "true", _COLLECT_ON_WRITE_MIN_ROWS: "0"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        spark.sql(
            f"CREATE TABLE cow_inc (id INT, cat STRING, extra STRING) USING iceberg "
            f"LOCATION '{escape_sql_string_literal(str(path))}'"
        )
        spark.sql(
            """
            INSERT INTO cow_inc
            SELECT cast(id AS INT), concat('c', cast(id % 4 AS STRING)), concat('e', cast(id AS STRING))
            FROM range(0, 50, 1, 1)
            """
        )
        # Narrow parent Puffin to track only `id` (field 1) and inject an opaque lz4 foreign blob.
        meta_file = max((path / "metadata").glob("*.metadata.json"), key=lambda p: p.stat().st_mtime_ns)
        meta = json.loads(meta_file.read_text())
        s1_id = meta["current-snapshot-id"]
        meta["statistics"] = []
        meta_file.write_text(json.dumps(meta))

        spark.sql("CALL system.compute_table_stats(table => 'cow_inc', columns => array('id'))").collect()
        meta_file = max((path / "metadata").glob("*.metadata.json"), key=lambda p: p.stat().st_mtime_ns)
        meta = json.loads(meta_file.read_text())
        s1_entry = next(f for f in meta["statistics"] if f["snapshot-id"] == s1_id)
        stats_path = _local_file_path(s1_entry["statistics-path"])
        content = stats_path.read_bytes()
        start = len(content) - s1_entry["file-footer-size-in-bytes"]
        body, footer = content[:start], json.loads(content[start + 4 : -12])
        custom_payload = b"\x04\x22\x4d\x18opaque-lz4-cow-payload"
        custom_descriptor = {
            "type": "custom-lz4-v1",
            "snapshot-id": s1_id,
            "sequence-number": 1,
            "fields": [],
            "offset": len(body),
            "length": len(custom_payload),
            "compression-codec": "lz4",
            "properties": {"origin": "external"},
        }
        footer["blobs"].append(custom_descriptor)
        body += custom_payload
        encoded = json.dumps(footer).encode()
        new_content = body + b"PFA1" + encoded + struct.pack("<ii", len(encoded), 0) + b"PFA1"
        stats_path.write_bytes(new_content)
        s1_entry["file-size-in-bytes"] = len(new_content)
        s1_entry["file-footer-size-in-bytes"] = len(encoded) + 16
        s1_entry["blob-metadata"].append(
            {k: v for k, v in custom_descriptor.items() if k not in {"offset", "length", "compression-codec"}}
        )
        meta_file.write_text(json.dumps(meta))

        # Append overlapping [25..75): only tracked `id` is unioned (NDV=75), untracked cols not fabricated,
        # and foreign lz4 blob is preserved byte-for-byte in the same single metadata commit.
        versions_before = len(list((path / "metadata").glob("*.metadata.json")))
        spark.sql(
            """
            INSERT INTO cow_inc
            SELECT cast(id AS INT), concat('c', cast(id % 10 AS STRING)), concat('e', cast(id AS STRING))
            FROM range(25, 75, 1, 1)
            """
        )
        assert len(list((path / "metadata").glob("*.metadata.json"))) == versions_before + 1
        meta = _find_latest_metadata(path)
        s2_id = meta["current-snapshot-id"]
        s2_entry = next(f for f in meta["statistics"] if f["snapshot-id"] == s2_id)
        s2_raw = _raw_puffin_blobs(s2_entry)
        theta_ndvs = {
            b["fields"][0]: int(b["properties"]["ndv"])
            for b, _ in s2_raw
            if b["type"] == "apache-datasketches-theta-v1"
        }
        assert theta_ndvs == {1: 75}
        foreign_blobs = [(b, raw) for b, raw in s2_raw if b["type"] == "custom-lz4-v1"]
        assert len(foreign_blobs) == 1
        assert foreign_blobs[0][0]["compression-codec"] == "lz4"
        assert foreign_blobs[0][1] == custom_payload

        # Compact (Replace) and append again [75..100): union walks Replace chain cleanly -> NDV=100.
        spark.sql("CALL system.rewrite_data_files(table => 'cow_inc', options => map('rewrite-all', 'true'))").collect()
        spark.sql(
            """
            INSERT INTO cow_inc
            SELECT cast(id AS INT), 'c99', 'e99'
            FROM range(75, 100, 1, 1)
            """
        )
        meta = _find_latest_metadata(path)
        s4_id = meta["current-snapshot-id"]
        s4_entry = next(f for f in meta["statistics"] if f["snapshot-id"] == s4_id)
        s4_raw = _raw_puffin_blobs(s4_entry)
        theta_ndvs = {
            b["fields"][0]: int(b["properties"]["ndv"])
            for b, _ in s4_raw
            if b["type"] == "apache-datasketches-theta-v1"
        }
        assert theta_ndvs == {1: 100}
        assert any(b["type"] == "custom-lz4-v1" and raw == custom_payload for b, raw in s4_raw)


def test_collect_on_write_spark_uuid_sketch_requires_refresh(collect_on_write_spark, tmp_path):
    spark = collect_on_write_spark
    path = tmp_path / "cow_uuid"
    value = "CAST('00112233-4455-6677-8899-aabbccddeeff' AS UUID)"
    spark.sql(
        f"CREATE TABLE cow_uuid USING iceberg LOCATION '{escape_sql_string_literal(str(path))}' AS "
        f"SELECT {value} AS u, 1 AS i"
    )
    try:
        spark.sql("CALL system.compute_table_stats('cow_uuid')").collect()
        meta = _find_latest_metadata(path)
        [parent] = meta["statistics"]
        # Spark 4.1.4 / Iceberg 1.12.0 hashes this UUID as its UTF-8 string.
        (uuid_blob, _), (int_blob, int_data) = _raw_puffin_blobs(parent)
        uuid_data = bytes.fromhex("01030300003acc93f27800d0cb5c8e75")
        uuid_blob.pop("compression-codec")
        uuid_blob["length"] = len(uuid_data)
        uuid_blob["properties"] = parent["blob-metadata"][0]["properties"] = {"ndv": "1"}
        int_blob["offset"] = 4 + len(uuid_data)
        footer = json.dumps({"blobs": [uuid_blob, int_blob]}).encode()
        content = b"PFA1" + uuid_data + int_data + b"PFA1" + footer + struct.pack("<ii", len(footer), 0) + b"PFA1"
        _local_file_path(parent["statistics-path"]).write_bytes(content)
        parent["file-size-in-bytes"] = len(content)
        parent["file-footer-size-in-bytes"] = len(footer) + 16
        _write_metadata(path, meta)

        # Recomputing just i must leave the incompatible UUID sketch unmarked.
        for column, expected in [("i", {2: 2}), ("u", {1: 1, 2: 2})]:
            spark.sql(f"CALL system.compute_table_stats(table => 'cow_uuid', columns => array('{column}'))").collect()
            spark.sql(f"INSERT INTO cow_uuid SELECT {value}, 2 FROM range(10000)")
            meta = _find_latest_metadata(path)
            current = next(f for f in meta["statistics"] if f["snapshot-id"] == meta["current-snapshot-id"])
            assert {field: blob[0] for field, blob in _blobs(current).items()} == expected
    finally:
        spark.sql("DROP TABLE IF EXISTS cow_uuid")


@pytest.mark.parametrize("max_value_bytes", [5, 6])
def test_collect_on_write_schema_evolution_on_append(tmp_path, max_value_bytes):
    path = tmp_path / "cow_schema_evo"
    with (
        spark_connect_server(
            envs={
                _COLLECT_ON_WRITE: "true",
                _COLLECT_ON_WRITE_MIN_ROWS: "0",
                "SAIL_EXECUTION__ICEBERG_STATISTICS__COLLECT_ON_WRITE_MAX_VALUE_BYTES": str(max_value_bytes),
            }
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        spark.sql(
            f"""
            CREATE TABLE cow_evo (id INT, cat STRING, amt DECIMAL(10, 2), drop_me INT)
            USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'
            TBLPROPERTIES ('format-version'='3')
            """
        )
        spark.sql(
            """
            INSERT INTO cow_evo
            SELECT
                cast(id AS INT),
                CASE WHEN id % 2 = 0 THEN 'a' ELSE 'b' END,
                CASE WHEN id % 2 = 0 THEN cast(10.50 AS DECIMAL(10, 2)) ELSE cast(20.50 AS DECIMAL(10, 2)) END,
                cast(id % 5 AS INT)
            FROM range(0, 20, 1, 1)
            """
        )
        meta = _find_latest_metadata(path)
        s1_stats = next(f for f in meta["statistics"] if f["snapshot-id"] == meta["current-snapshot-id"])
        assert {k: v[0] for k, v in _blobs(s1_stats).items()} == {1: 20, 2: 2, 3: 2, 4: 5}

        spark.sql("ALTER TABLE cow_evo DROP COLUMN drop_me")
        spark.sql("ALTER TABLE cow_evo ALTER COLUMN id TYPE BIGINT")
        spark.sql("ALTER TABLE cow_evo ALTER COLUMN amt TYPE DECIMAL(18, 2)")
        spark.sql("ALTER TABLE cow_evo ADD COLUMN added_null STRING")
        spark.sql("ALTER TABLE cow_evo ADD COLUMN added_def STRING")
        # Set V3 `initial-default` on `added_def` in the current schema so pre-existing S1 rows read as 'legacy'.
        meta_file = max((path / "metadata").glob("*.metadata.json"), key=lambda p: p.stat().st_mtime_ns)
        meta = json.loads(meta_file.read_text())
        cur_schema = next(s for s in meta["schemas"] if s["schema-id"] == meta["current-schema-id"])
        for field in cur_schema["fields"]:
            if field["name"] == "added_def":
                field["initial-default"] = "legacy"
                field["write-default"] = "legacy"
        meta_file.write_text(json.dumps(meta))

        spark.sql(
            """
            INSERT INTO cow_evo
            SELECT
                cast(id AS BIGINT),
                CASE WHEN id % 2 = 0 THEN 'b' ELSE 'c' END,
                CASE WHEN id % 2 = 0 THEN cast(20.50 AS DECIMAL(18, 2)) ELSE cast(30.50 AS DECIMAL(18, 2)) END,
                CASE WHEN id % 2 = 0 THEN 'x' ELSE 'y' END,
                CASE WHEN id % 2 = 0 THEN 'new1' ELSE 'new2' END
            FROM range(10, 20, 1, 1)
            """
        )
        meta = _find_latest_metadata(path)
        s2_stats = next(f for f in meta["statistics"] if f["snapshot-id"] == meta["current-snapshot-id"])
        ndvs = {k: v[0] for k, v in _blobs(s2_stats).items()}
        # Field 1 (Int -> Long) dropped; Field 4 (drop_me) dropped;
        # Field 2 (cat): {a,b,c}=3; Field 3 (widened decimal): {10.50,20.50,30.50}=3;
        # Field 5 (added_null): {x,y}=2. Field 6 is disqualified if its V3 initial default exceeds the limit.
        expected = {2: 3, 3: 3, 5: 2}
        if max_value_bytes == 6:
            expected[6] = 3  # legacy, new1, new2
        assert ndvs == expected


@pytest.mark.parametrize("expire", [False, True])
@pytest.mark.parametrize("cherry_pick", [False, True])
def test_collect_on_write_restored_nullable_field(collect_on_write_spark, tmp_path, expire, cherry_pick):
    spark = collect_on_write_spark
    path = tmp_path / "cow_restore"
    spark.sql(f"CREATE TABLE cow_restore (id INT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'")
    try:
        if cherry_pick:
            spark.sql("INSERT INTO cow_restore VALUES (2)")
            base = _find_latest_metadata(path)["current-snapshot-id"]
        spark.sql("ALTER TABLE cow_restore ADD COLUMN tag STRING")
        spark.sql("INSERT INTO cow_restore SELECT 1, 'old' FROM range(10000)")
        original = _find_latest_metadata(path)
        if cherry_pick:
            spark.sql(f"CALL system.rollback_to_snapshot('cow_restore', {base})").collect()
        spark.sql("ALTER TABLE cow_restore DROP COLUMN tag")
        spark.sql("INSERT INTO cow_restore SELECT 2 FROM range(10000)")
        if cherry_pick:
            spark.sql(f"CALL system.cherrypick_snapshot('cow_restore', {original['current-snapshot-id']})").collect()
            spark.sql("CALL system.compute_table_stats('cow_restore')").collect()
        if expire:
            spark.sql(
                f"CALL system.expire_snapshots('cow_restore', snapshot_ids => array({original['current-snapshot-id']}L))"
            ).collect()

        # Iceberg permits rolling back a nullable field deletion by restoring the original schema.
        meta = _find_latest_metadata(path)
        meta["current-schema-id"] = original["current-schema-id"]
        _write_metadata(path, meta)
        spark.sql("INSERT INTO cow_restore SELECT 3, 'new' FROM range(10000)")
        assert spark.sql("SELECT count(DISTINCT id), count(DISTINCT tag) FROM cow_restore").first() == (3, 2)
        meta = _find_latest_metadata(path)
        current = next(f for f in meta["statistics"] if f["snapshot-id"] == meta["current-snapshot-id"])
        assert {field: blob[0] for field, blob in _blobs(current).items()} == {1: 3}
    finally:
        spark.sql("DROP TABLE IF EXISTS cow_restore")


def test_collect_on_write_after_expiring_promoted_column_schema(collect_on_write_spark, tmp_path):
    spark = collect_on_write_spark
    path = tmp_path / "cow_expired_schema"
    spark.sql(
        f"CREATE TABLE cow_expired_schema (id INT, tag STRING) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql("INSERT INTO cow_expired_schema SELECT int(id % 20), 'old' FROM range(0, 10000, 1, 2)")
        original = _find_latest_metadata(path)["current-snapshot-id"]
        spark.sql("ALTER TABLE cow_expired_schema ALTER COLUMN id TYPE BIGINT")
        spark.sql(
            "CALL system.rewrite_data_files(table => 'cow_expired_schema', options => map('rewrite-all', 'true'))"
        ).collect()
        spark.sql(
            f"CALL system.expire_snapshots('cow_expired_schema', snapshot_ids => array({original}L), "
            "clean_expired_metadata => true)"
        ).collect()
        assert len(_find_latest_metadata(path)["schemas"]) == 1

        # The inherited INT hashes cannot be unioned with BIGINT hashes of the same values.
        spark.sql("INSERT INTO cow_expired_schema SELECT id % 20, 'new' FROM range(10000)")
        meta = _find_latest_metadata(path)
        current = next(f for f in meta["statistics"] if f["snapshot-id"] == meta["current-snapshot-id"])
        assert spark.sql("SELECT count(DISTINCT id), count(DISTINCT tag) FROM cow_expired_schema").first() == (20, 2)
        assert {field: blob[0] for field, blob in _blobs(current).items()} == {2: 2}
    finally:
        spark.sql("DROP TABLE IF EXISTS cow_expired_schema")


@pytest.mark.parametrize("survivor", [False, True])
def test_collect_on_write_initial_default_after_position_deletes(collect_on_write_spark, tmp_path, survivor):
    spark = collect_on_write_spark
    path = tmp_path / "cow_defaults"
    spark.sql(
        f"CREATE TABLE cow_defaults (id INT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}' "
        "TBLPROPERTIES ('format-version'='3', 'write.delete.mode'='merge-on-read')"
    )
    try:
        spark.sql(f"INSERT INTO cow_defaults VALUES (1), (3), ({2 if survivor else 5})")
        spark.sql("DELETE FROM cow_defaults WHERE id % 2 = 1")
        spark.sql("CALL system.compute_table_stats('cow_defaults')").collect()
        spark.sql("ALTER TABLE cow_defaults ADD COLUMN tag STRING")
        meta = _find_latest_metadata(path)
        summary = _current_snapshot(meta)["summary"]
        assert summary["total-records"] == "3"
        assert summary["total-position-deletes"] == ("2" if survivor else "3")
        schema = next(s for s in meta["schemas"] if s["schema-id"] == meta["current-schema-id"])
        tag = next(field for field in schema["fields"] if field["name"] == "tag")
        tag["initial-default"] = tag["write-default"] = "legacy"
        _write_metadata(path, meta)

        spark.sql("INSERT INTO cow_defaults SELECT 7, 'new' FROM range(10000)")
        assert spark.sql("SELECT DISTINCT tag FROM cow_defaults ORDER BY tag").collect() == (
            [("legacy",), ("new",)] if survivor else [("new",)]
        )
        meta = _find_latest_metadata(path)
        stats = next(f for f in meta["statistics"] if f["snapshot-id"] == meta["current-snapshot-id"])
        # Without proof of a surviving row, omit the defaulted field and keep the tracked field.
        assert {k: v[0] for k, v in _blobs(stats).items()} == ({1: 2, 2: 2} if survivor else {1: 1})
    finally:
        spark.sql("DROP TABLE IF EXISTS cow_defaults")


def test_collect_on_write_guardrails_and_non_eligible_writes(tmp_path):
    # A. Disabled collect_on_write produces no Puffin files on CTAS / INSERT / OVERWRITE.
    disabled_path = tmp_path / "cow_disabled"
    with (
        spark_connect_server(
            envs={
                _COLLECT_ON_WRITE: "false",
                _COLLECT_ON_WRITE_MIN_ROWS: "0",
            }
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        spark.sql(
            f"CREATE TABLE cow_off USING iceberg LOCATION '{escape_sql_string_literal(str(disabled_path))}' AS "
            "SELECT cast(id AS INT) AS id FROM range(0, 50, 1, 1)"
        )
        spark.sql("INSERT INTO cow_off SELECT cast(id AS INT) FROM range(50, 100, 1, 1)")
        spark.sql("INSERT OVERWRITE cow_off SELECT cast(id AS INT) FROM range(0, 50, 1, 1)")
        assert _find_latest_metadata(disabled_path).get("statistics", []) == []

    # B. Micro-batch min_rows, wide-table max_columns, large-value max_value_bytes, and non-eligible DML.
    guard_path = tmp_path / "cow_guard"
    part_path = tmp_path / "cow_part"
    with (
        spark_connect_server(
            envs={
                _COLLECT_ON_WRITE: "true",
                _COLLECT_ON_WRITE_MIN_ROWS: "100",
                "SAIL_EXECUTION__ICEBERG_STATISTICS__COLLECT_ON_WRITE_MAX_COLUMNS": "2",
                "SAIL_EXECUTION__ICEBERG_STATISTICS__COLLECT_ON_WRITE_MAX_VALUE_BYTES": "32",
            }
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        spark.sql(
            f"CREATE TABLE cow_guard (c1 INT, c2 STRING, c3 INT, c4 INT) USING iceberg "
            f"LOCATION '{escape_sql_string_literal(str(guard_path))}'"
        )
        # 1. Below min_rows (40 < 100): skips Puffin file creation.
        spark.sql(
            "INSERT INTO cow_guard SELECT cast(id AS INT) AS c1, concat('s', cast(id % 4 AS STRING)) AS c2, "
            "cast(id AS INT) AS c3, cast(id AS INT) AS c4 FROM range(0, 40, 1, 1)"
        )
        assert _find_latest_metadata(guard_path).get("statistics", []) == []

        # 2. Appending 120 rows onto a non-empty table without parent Puffin must NOT fabricate partial stats.
        spark.sql(
            "INSERT INTO cow_guard SELECT cast(id AS INT) AS c1, concat('s', cast(id % 4 AS STRING)) AS c2, "
            "cast(id AS INT) AS c3, cast(id AS INT) AS c4 FROM range(40, 160, 1, 1)"
        )
        assert _find_latest_metadata(guard_path).get("statistics", []) == []

        # 3. Full OVERWRITE with 120 rows (>= 100): creates Puffin capped to max_columns=2 (fields 1 and 2 only).
        spark.sql(
            "INSERT OVERWRITE cow_guard SELECT cast(id AS INT) AS c1, concat('s', cast(id % 4 AS STRING)) AS c2, "
            "cast(id AS INT) AS c3, cast(id AS INT) AS c4 FROM range(0, 120, 1, 1)"
        )
        meta = _find_latest_metadata(guard_path)
        s3_id = meta["current-snapshot-id"]
        s3_stats = next(f for f in meta["statistics"] if f["snapshot-id"] == s3_id)
        assert {k: v[0] for k, v in _blobs(s3_stats).items()} == {1: 120, 2: 4}

        # 4. Micro-batch append of 10 rows (< 100): skips Puffin I/O (no new statistics entry).
        spark.sql(
            "INSERT INTO cow_guard SELECT cast(id AS INT) AS c1, 's0' AS c2, cast(id AS INT) AS c3, "
            "cast(id AS INT) AS c4 FROM range(120, 130, 1, 1)"
        )
        meta = _find_latest_metadata(guard_path)
        s4_id = meta["current-snapshot-id"]
        assert not any(f["snapshot-id"] == s4_id for f in meta["statistics"])

        # A later append cannot skip the missing batch. Refresh the parent and resume at the threshold.
        spark.sql("INSERT INTO cow_guard SELECT int(id), 's4', 0 AS c3, 0 AS c4 FROM range(130, 230, 1, 2)")
        meta = _find_latest_metadata(guard_path)
        assert not any(f["snapshot-id"] == meta["current-snapshot-id"] for f in meta["statistics"])
        # A manual refresh can track more columns than the writer's limit.
        spark.sql("CALL system.compute_table_stats('cow_guard')").collect()
        meta = _find_latest_metadata(guard_path)
        refreshed = next(f for f in meta["statistics"] if f["snapshot-id"] == meta["current-snapshot-id"])
        assert set(_blobs(refreshed)) == {1, 2, 3, 4}
        spark.sql("INSERT INTO cow_guard SELECT int(id), 's5', 0 AS c3, 0 AS c4 FROM range(230, 330, 1, 2)")
        meta = _find_latest_metadata(guard_path)
        resumed = next(f for f in meta["statistics"] if f["snapshot-id"] == meta["current-snapshot-id"])
        assert {k: v[0] for k, v in _blobs(resumed).items()} == {1: 330, 2: 6}
        assert spark.sql("SELECT count(distinct c1), count(distinct c2) FROM cow_guard").first() == (330, 6)

        # 5. Oversized value (> 32 bytes) in c2 disqualifies c2 while preserving exact NDV on c1.
        spark.sql(
            "INSERT OVERWRITE cow_guard SELECT cast(id AS INT) AS c1, "
            "CASE WHEN id = 99 THEN repeat('x', 64) ELSE concat('s', cast(id % 4 AS STRING)) END AS c2, "
            "cast(id AS INT) AS c3, cast(id AS INT) AS c4 FROM range(0, 120, 1, 1)"
        )
        meta = _find_latest_metadata(guard_path)
        s5_id = meta["current-snapshot-id"]
        s5_stats = next(f for f in meta["statistics"] if f["snapshot-id"] == s5_id)
        assert {k: v[0] for k, v in _blobs(s5_stats).items()} == {1: 120}

        # 6. CoW DELETE and UPDATE must NOT write Puffin statistics for their snapshots.
        spark.sql("DELETE FROM cow_guard WHERE c1 < 10")
        meta = _find_latest_metadata(guard_path)
        assert not any(f["snapshot-id"] == meta["current-snapshot-id"] for f in meta["statistics"])

        spark.sql("UPDATE cow_guard SET c1 = c1 + 1000 WHERE c1 < 20")
        meta = _find_latest_metadata(guard_path)
        assert not any(f["snapshot-id"] == meta["current-snapshot-id"] for f in meta["statistics"])

        # 7. Dynamic partition overwrite must NOT publish partial-partition stats as full-table Puffin.
        spark.sql(
            f"CREATE TABLE cow_part (id INT, p STRING) USING iceberg PARTITIONED BY (p) "
            f"LOCATION '{escape_sql_string_literal(str(part_path))}'"
        )
        spark.sql(
            "INSERT INTO cow_part SELECT cast(id AS INT), CASE WHEN id < 100 THEN 'a' ELSE 'b' END "
            "FROM range(0, 200, 1, 1)"
        )
        meta = _find_latest_metadata(part_path)
        assert any(f["snapshot-id"] == meta["current-snapshot-id"] for f in meta["statistics"])

        spark.sql("SELECT cast(id AS INT) AS id, 'a' AS p FROM range(1000, 1120, 1, 1)").writeTo(
            "cow_part"
        ).overwritePartitions()
        meta = _find_latest_metadata(part_path)
        assert not any(f["snapshot-id"] == meta["current-snapshot-id"] for f in meta["statistics"])


def test_collect_on_write_branch_target_independence(tmp_path):
    path = tmp_path / "cow_branch"
    with (
        spark_connect_server(envs={_COLLECT_ON_WRITE: "true", _COLLECT_ON_WRITE_MIN_ROWS: "0"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        spark.sql(
            f"CREATE TABLE cow_branch (id INT, cat STRING) USING iceberg "
            f"LOCATION '{escape_sql_string_literal(str(path))}'"
        )
        spark.sql(
            "INSERT INTO cow_branch SELECT cast(id AS INT), concat('c', cast(id % 4 AS STRING)) FROM range(0, 50, 1, 1)"
        )
        spark.sql("ALTER TABLE cow_branch CREATE BRANCH audit")

        spark.sql(
            "INSERT INTO cow_branch.branch_audit SELECT cast(id AS INT), concat('b', cast(id % 2 AS STRING)) "
            "FROM range(50, 75, 1, 1)"
        )
        spark.sql(
            "INSERT INTO cow_branch SELECT cast(id AS INT), concat('m', cast(id % 3 AS STRING)) "
            "FROM range(100, 130, 1, 1)"
        )

        meta = _find_latest_metadata(path)
        audit_snap = meta["refs"]["audit"]["snapshot-id"]
        main_snap = meta["current-snapshot-id"]
        assert audit_snap != main_snap
        stats_by_snap = {f["snapshot-id"]: {k: v[0] for k, v in _blobs(f).items()} for f in meta["statistics"]}
        assert stats_by_snap[audit_snap] == {1: 75, 2: 6}  # c0..c3 + b0..b1
        assert stats_by_snap[main_snap] == {1: 80, 2: 7}  # c0..c3 + m0..m2
