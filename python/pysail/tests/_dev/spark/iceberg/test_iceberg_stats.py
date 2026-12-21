# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: S608

import json
import os
import struct

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql.types import StringType, StructField, StructType

from pysail.testing._dev.spark.steps.iceberg import _find_latest_metadata
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.iceberg.utils import _local_file_path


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
