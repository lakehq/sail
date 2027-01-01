# SPDX-License-Identifier: Apache-2.0
# SPDX-FileComment: Credit: https://github.com/apache/iceberg/blob/6976e020b894f6a6777704df2b8c4458cb291ae9/spark/v4.0/spark-extensions/src/test/java/org/apache/iceberg/spark/extensions/TestAddFilesProcedure.java#L84

# ruff: noqa: S608
import hashlib
import json
import os
import struct
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyiceberg.manifest import ManifestContent
from pyspark.sql.types import LongType, StructField, StructType

from pysail.testing._dev.spark.steps.iceberg import _find_latest_metadata
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.iceberg.utils import _current_manifest_entries, _local_file_path


def _add(spark, name, source, arguments=""):
    frame = spark.sql(
        f"CALL system.add_files(table => '{name}', source_table => '{escape_sql_string_literal(source)}'{arguments})"
    )
    assert frame.schema == StructType(
        [StructField("added_files_count", LongType(), False), StructField("changed_partition_count", LongType(), True)]
    )
    return tuple(frame.first())


@pytest.mark.parametrize("version", [1, 2, 3])
@pytest.mark.parametrize("partitioned", [False, True])
def test_add_files_import_duplicates_and_reopen(spark, tmp_path, version, partitioned):
    source = tmp_path / "source"
    source.mkdir()
    for i, p in enumerate(["a", "b"]):
        directory = source / f"p={p}" if partitioned else source
        directory.mkdir(exist_ok=True)
        values = {"id": [i], "value": [f"row-{i}"]}
        if not partitioned:
            values["p"] = [p]
        pq.write_table(pa.table(values), directory / f"{i}.parquet")
    before = {str(p): hashlib.sha256(p.read_bytes()).hexdigest() for p in source.rglob("*.parquet")}
    name = "add_files_target"
    path = tmp_path / "target"
    partition = "PARTITIONED BY (p)" if partitioned else ""
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, value STRING, p STRING) USING iceberg {partition} "
        f"LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ('format-version'='{version}')"
    )
    try:
        source_name = f"parquet.`{source}`"
        changed = (2 if partitioned else 1) if version == 1 else None
        assert _add(spark, name, source_name) == (2, changed)
        assert [tuple(row) for row in spark.table(name).orderBy("id").collect()] == [
            (0, "row-0", "a"),
            (1, "row-1", "b"),
        ]
        metadata = _find_latest_metadata(path)
        assert "schema.name-mapping.default" in metadata["properties"]
        with pytest.raises(Exception, match="already referenced"):
            _add(spark, name, source_name)
        assert _find_latest_metadata(path) == metadata
        assert _add(spark, name, source_name, ", check_duplicate_files => false, parallelism => 2") == (
            2,
            changed,
        )
        assert spark.read.format("iceberg").load(str(path)).count() == 2 * len(before)
        assert {str(p): hashlib.sha256(p.read_bytes()).hexdigest() for p in source.rglob("*.parquet")} == before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("version", [1, 2, 3])
def test_add_files_parquet_footer_metrics(spark, tmp_path, version):
    source = tmp_path / "part.parquet"
    target = tmp_path / "target"
    table = pa.table(
        {
            "label": ["zeta", "abacus", None, "zero"],
            "extra": [8, 9, 10, 11],
            "id": [9, None, -2, 3],
            "s": [{"k": 7}, {"k": 9}, None, {"k": 3}],
            "xs": [[1], [2, 3], [], None],
            "d": [3.0, 4.0, None, 5.0],
            "no_stats": [1, 2, 3, 4],
            "ignored": [5, 6, 7, 8],
            "lookup": pa.array([[("a", 10)], [], None, [("b", 20)]], type=pa.map_(pa.string(), pa.int64())),
            "empty": pa.nulls(4, type=pa.int64()),
        }
    )
    pq.write_table(
        table,
        source,
        row_group_size=2,
        write_statistics=["id", "label", "s.k", "xs.list.element", "d", "ignored", "empty"],
    )
    spark.sql(
        f"CREATE TABLE imported_metrics (id BIGINT, label STRING, s STRUCT<k: BIGINT>, xs ARRAY<BIGINT>, "
        "d DOUBLE, no_stats BIGINT, ignored BIGINT, lookup MAP<STRING, BIGINT>, empty BIGINT) "
        f"USING iceberg LOCATION '{escape_sql_string_literal(str(target))}' "
        f"TBLPROPERTIES ('format-version'='{version}', 'write.metadata.metrics.column.label'='truncate(2)', "
        "'write.metadata.metrics.column.d'='counts', 'write.metadata.metrics.column.ignored'='none')"
    )
    try:
        assert _add(spark, "imported_metrics", f"parquet.`{source}`")[0] == 1
        (entry,) = _current_manifest_entries(target, ManifestContent.DATA)
        file = entry.data_file
        assert file.record_count == table.num_rows
        footer = pq.read_metadata(source)
        # Spark 4.1.4 + Iceberg 1.12.0 reports sizes only for repeated leaves and missing statistics.
        assert file.column_sizes == {
            field_id: sum(footer.row_group(i).column(index).total_compressed_size for i in range(footer.num_row_groups))
            for index, field_id in [(0, 2), (2, 1), (3, 10), (4, 11), (5, 5), (6, 6), (8, 12), (9, 13), (10, 9)]
        }
        assert file.value_counts == dict.fromkeys([1, 2, 5, 9, 10], 4)
        assert file.null_value_counts == {1: 1, 2: 1, 5: 1, 9: 4, 10: 1}
        assert not file.nan_value_counts
        assert not file.split_offsets
        assert file.lower_bounds == {1: struct.pack("<q", -2), 2: b"ab", 10: struct.pack("<q", 3)}
        assert file.upper_bounds == {1: struct.pack("<q", 9), 2: b"zf", 10: struct.pack("<q", 9)}
        result = spark.read.format("iceberg").load(str(target))
        assert result.filter("label = 'zero' AND s.k = 3").select("id").collect() == [(3,)]
    finally:
        spark.sql("DROP TABLE IF EXISTS imported_metrics")


def test_add_files_parquet_field_ids_and_aliases(spark, tmp_path):
    target = tmp_path / "target"
    spark.sql(
        f"CREATE TABLE import_ids (id BIGINT, ts TIMESTAMP_NTZ) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(target))}'"
    )
    try:
        source = tmp_path / "original.parquet"
        pq.write_table(pa.table({"id": [1]}), source)
        _add(spark, "import_ids", f"parquet.`{source}`")
        spark.sql("ALTER TABLE import_ids RENAME COLUMN id TO new_id")
        alias = tmp_path / "alias.parquet"
        pq.write_table(pa.table({"id": [2]}), alias)
        _add(spark, "import_ids", f"parquet.`{alias}`")
        physical = tmp_path / "physical.parquet"
        schema = pa.schema(
            [
                pa.field("old", pa.int64(), metadata={b"PARQUET:field_id": b"1"}),
                pa.field("ts", pa.timestamp("ms"), metadata={b"PARQUET:field_id": b"2"}),
            ]
        )
        pq.write_table(pa.Table.from_arrays([[3], [55555]], schema=schema), physical)
        _add(spark, "import_ids", f"parquet.`{physical}`")
        files = {
            _local_file_path(entry.data_file.file_path).name: entry.data_file
            for entry in _current_manifest_entries(target, ManifestContent.DATA)
        }
        assert files[alias.name].lower_bounds == {1: struct.pack("<q", 2)}
        assert files[physical.name].upper_bounds == {1: struct.pack("<q", 3), 2: struct.pack("<q", 55_555_000)}
        result = spark.read.format("iceberg").load(str(target))
        assert result.orderBy("new_id").select("new_id").collect() == [(1,), (2,), (3,)]
        assert result.filter("ts > TIMESTAMP_NTZ '1970-01-01 00:00:50'").select("new_id").collect() == [(3,)]

        before = _find_latest_metadata(target)
        ambiguous = tmp_path / "ambiguous.parquet"
        pq.write_table(pa.table({"id": [4], "new_id": [5]}), ambiguous)
        with pytest.raises(Exception, match="Multiple Parquet columns map to Iceberg field ID 1"):
            _add(spark, "import_ids", f"parquet.`{ambiguous}`")
        assert _find_latest_metadata(target) == before
    finally:
        spark.sql("DROP TABLE IF EXISTS import_ids")


def test_add_files_metrics_require_matching_parent_ids(spark, tmp_path):
    target = tmp_path / "target"
    spark.sql(
        f"CREATE TABLE metric_parents (id BIGINT, s STRUCT<k: BIGINT>) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(target))}'"
    )
    try:
        source = tmp_path / "part.parquet"
        # The nested leaf reuses a top-level ID. The reader resolves the
        # unannotated top-level column by name and never uses this leaf for id.
        leaf = pa.field("k", pa.int64(), metadata={b"PARQUET:field_id": b"1"})
        nested = pa.array([{"k": 7}, {"k": 7}], type=pa.struct([leaf]))
        pq.write_table(pa.table({"id": [3, None], "s": nested}), source)
        _add(spark, "metric_parents", f"parquet.`{source}`")
        (entry,) = _current_manifest_entries(target, ManifestContent.DATA)
        assert not entry.data_file.column_sizes
        assert not entry.data_file.null_value_counts
        assert not entry.data_file.lower_bounds
        assert not entry.data_file.upper_bounds
        assert spark.sql("SELECT id FROM metric_parents WHERE id = 3").collect() == [(3,)]
        assert spark.sql("SELECT id FROM metric_parents WHERE id IS NULL").collect() == [(None,)]
        assert spark.sql("SELECT count(id), min(id), max(id) FROM metric_parents").collect() == [(1, 3, 3)]
    finally:
        spark.sql("DROP TABLE IF EXISTS metric_parents")


@pytest.mark.parametrize("key", [b"parquet.field.id", b"delta.columnMapping.id"])
def test_add_files_conflicting_embedded_field_ids(spark, tmp_path, key):
    target = tmp_path / "target"
    source = tmp_path / "part.parquet"
    schema = pa.schema(
        [pa.field("a", pa.int64(), metadata={key: b"2"}), pa.field("b", pa.int64(), metadata={key: b"1"})]
    )
    pq.write_table(pa.Table.from_arrays([[7, 7], [42, None]], schema=schema), source)
    spark.sql(
        f"CREATE TABLE metric_conflicts (a BIGINT, b BIGINT) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(target))}'"
    )
    try:
        _add(spark, "metric_conflicts", f"parquet.`{source}`")
        (entry,) = _current_manifest_entries(target, ManifestContent.DATA)
        assert entry.data_file.record_count == 2
        assert not entry.data_file.null_value_counts
        assert not entry.data_file.lower_bounds
        assert not entry.data_file.upper_bounds
        # Compare projections and predicates with the data read by a full scan.
        values = [row.a for row in spark.table("metric_conflicts").collect()]
        assert spark.sql("SELECT a FROM metric_conflicts WHERE a IS NULL").collect() == [
            (v,) for v in values if v is None
        ]
        assert spark.sql("SELECT a FROM metric_conflicts WHERE a = 42").collect() == [(v,) for v in values if v == 42]
    finally:
        spark.sql("DROP TABLE IF EXISTS metric_conflicts")


@pytest.mark.parametrize("mode", ["counts", "full"])
@pytest.mark.parametrize(
    ("unit", "sql_type", "extreme", "error"),
    [("ms", "TIMESTAMP_NTZ", 2**54, "Overflow"), ("us", "TIMESTAMP", 2**63 - 1, "Cannot cast timezone")],
)
def test_add_files_metrics_timestamp_overflow(spark, tmp_path, mode, unit, sql_type, extreme, error):
    target = tmp_path / "target"
    source = tmp_path / "part.parquet"
    pq.write_table(pa.table({"ts": pa.array([1, extreme], type=pa.timestamp(unit))}), source, row_group_size=1)
    spark.sql(
        f"CREATE TABLE metric_overflow (ts {sql_type}) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(target))}' TBLPROPERTIES ('write.metadata.metrics.default'='{mode}')"
    )
    try:
        _add(spark, "metric_overflow", f"parquet.`{source}`")
        (entry,) = _current_manifest_entries(target, ManifestContent.DATA)
        assert set(entry.data_file.column_sizes) == {1}
        assert not entry.data_file.value_counts
        assert not entry.data_file.null_value_counts
        assert not entry.data_file.lower_bounds
        assert not entry.data_file.upper_bounds
        with pytest.raises(Exception, match=error):
            spark.sql("SELECT count(ts) FROM metric_overflow").collect()
    finally:
        spark.sql("DROP TABLE IF EXISTS metric_overflow")


@pytest.mark.parametrize("physical", [["old", "old"], [None, None], ["new", "new"]])
def test_add_files_metrics_respect_identity_partition(spark, tmp_path, physical):
    source = tmp_path / "source"
    directory = source / "p=new"
    directory.mkdir(parents=True)
    pq.write_table(pa.table({"id": [1, 2], "p": pa.array(physical, pa.string())}), directory / "file.parquet")
    target = tmp_path / "target"
    spark.sql(
        f"CREATE TABLE import_identity (id BIGINT, p STRING) USING iceberg PARTITIONED BY (p) "
        f"LOCATION '{escape_sql_string_literal(str(target))}'"
    )
    try:
        _add(spark, "import_identity", f"parquet.`{source}`")
        (entry,) = _current_manifest_entries(target, ManifestContent.DATA)
        file = entry.data_file
        assert file.column_sizes[2] > 0
        assert file.lower_bounds[1] == struct.pack("<q", 1)
        if physical[0] == "new":
            assert file.lower_bounds[2] == file.upper_bounds[2] == b"new"
            assert file.null_value_counts[2] == 0
        else:
            for values in (file.value_counts, file.null_value_counts, file.lower_bounds, file.upper_bounds):
                assert 2 not in values
        assert spark.sql("SELECT id FROM import_identity WHERE p = 'new' ORDER BY id").collect() == [(1,), (2,)]
    finally:
        spark.sql("DROP TABLE IF EXISTS import_identity")


@pytest.mark.parametrize("action", ["reuse", "unset", "empty", "partial", "custom"])
def test_add_files_metrics_after_mapping_change(spark, tmp_path, action):
    source = tmp_path / "source"
    source.mkdir()
    physical = "original" if action == "custom" else "a"
    pq.write_table(pa.table({physical: [42, 42], "b": [1, 2]}), source / "data.parquet")
    target = tmp_path / "target"
    spark.sql(
        f"CREATE TABLE mapped_metrics (a BIGINT, b BIGINT) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(target))}'"
    )

    def set_mapping(fields):
        mapping = json.dumps([{"field-id": i, "names": names} for i, names in fields])
        spark.sql(f"ALTER TABLE mapped_metrics SET TBLPROPERTIES ('schema.name-mapping.default'='{mapping}')")

    try:
        if action == "custom":
            set_mapping([(1, ["a", "original"]), (2, ["b"])])
        _add(spark, "mapped_metrics", f"parquet.`{source}`")
        (entry,) = _current_manifest_entries(target, ManifestContent.DATA)
        assert entry.data_file.lower_bounds[1] == struct.pack("<q", 42)
        column = "a"
        if action == "reuse":
            spark.sql("ALTER TABLE mapped_metrics RENAME COLUMN a TO old")
            spark.sql("ALTER TABLE mapped_metrics ADD COLUMN a BIGINT")
            column = "old"
        elif action == "unset":
            spark.sql("ALTER TABLE mapped_metrics UNSET TBLPROPERTIES ('schema.name-mapping.default')")
        elif action == "empty":
            set_mapping([])
        elif action == "partial":
            set_mapping([(2, ["b"])])
        else:
            set_mapping([(1, ["a"]), (2, ["b"])])
        for mode in ["true", "false"]:
            frame = spark.read.format("iceberg").option("metadataAsDataRead", mode).load(str(target))
            rows = frame.collect()
            assert len(rows) == 2
            assert all(row[column] is None for row in rows)
            assert frame.select(column).collect() == [(None,), (None,)]
            assert frame.selectExpr(f"count({column})", f"min({column})", f"max({column})").collect() == [
                (0, None, None)
            ]
            assert frame.filter(f"{column} IS NULL").collect() == rows
            assert frame.filter(f"{column} = 42").collect() == []
        if action == "custom":
            # Stale singleton bounds must not authorize a metadata-only file deletion.
            spark.sql("DELETE FROM mapped_metrics WHERE a = 42")
            assert spark.sql("SELECT * FROM mapped_metrics ORDER BY b").collect() == [(None, 1), (None, 2)]
            result = spark.sql(
                "CALL system.rewrite_data_files('mapped_metrics', where => 'a IS NULL', "
                "options => map('rewrite-all', 'true'))"
            ).first()
            assert result.rewritten_data_files_count == 1
            assert spark.sql("SELECT * FROM mapped_metrics ORDER BY b").collect() == [(None, 1), (None, 2)]
    finally:
        spark.sql("DROP TABLE IF EXISTS mapped_metrics")


def test_add_files_metrics_required_child_of_nullable_struct(spark, tmp_path):
    target = tmp_path / "target"
    source = tmp_path / "part.parquet"
    nested = pa.struct([pa.field("k", pa.int64(), nullable=False)])
    pq.write_table(pa.table({"s": pa.array([{"k": 56}, None, {"k": 42}], type=nested)}), source, row_group_size=2)
    spark.sql(
        f"CREATE TABLE required_child (s STRUCT<k: BIGINT NOT NULL>) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(target))}'"
    )
    try:
        _add(spark, "required_child", f"parquet.`{source}`")
        (entry,) = _current_manifest_entries(target, ManifestContent.DATA)
        file = entry.data_file
        assert file.value_counts == {2: 3}
        assert file.null_value_counts == {2: 1}
        assert file.lower_bounds == {2: struct.pack("<q", 42)}
        assert file.upper_bounds == {2: struct.pack("<q", 56)}
        assert spark.sql("SELECT s FROM required_child WHERE s.k IS NULL").collect() == [(None,)]
    finally:
        spark.sql("DROP TABLE IF EXISTS required_child")


def test_add_files_metrics_preserve_required_column_validation(spark, tmp_path):
    target = tmp_path / "target"
    source = tmp_path / "part.parquet"
    pq.write_table(pa.table({"x": [None, 42]}), source, row_group_size=1)
    spark.sql(
        f"CREATE TABLE required_values (x BIGINT NOT NULL) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(target))}'"
    )
    try:
        _add(spark, "required_values", f"parquet.`{source}`")
        # The only non-null value is 42. Its singleton bounds must not let
        # metadata-only aggregation bypass the reader's nullability check.
        for expr in ["x", "min(x), max(x)"]:
            with pytest.raises(Exception, match=r"non-nullable.*contains null values"):
                spark.sql(f"SELECT {expr} FROM required_values").collect()
        (entry,) = _current_manifest_entries(target, ManifestContent.DATA)
        assert not entry.data_file.null_value_counts
        assert not entry.data_file.lower_bounds
        assert not entry.data_file.upper_bounds
    finally:
        spark.sql("DROP TABLE IF EXISTS required_values")


@pytest.mark.parametrize("singleton", [False, True])
def test_add_files_uuid_bounds_require_singleton(spark, tmp_path, singleton):
    target = tmp_path / "target"
    spark.sql(f"CREATE TABLE import_uuid (u UUID) USING iceberg LOCATION '{escape_sql_string_literal(str(target))}'")
    try:
        source = tmp_path / "source.parquet"
        first = bytes.fromhex("40000000000040008000000000000001")
        second = first if singleton else bytes.fromhex("80000000000040008000000000000002")
        pq.write_table(pa.table({"u": pa.array([first, second], type=pa.uuid())}), source, row_group_size=1)
        _add(spark, "import_uuid", f"parquet.`{source}`")
        (entry,) = _current_manifest_entries(target, ManifestContent.DATA)
        file = entry.data_file
        assert file.value_counts[1] == 2
        assert file.null_value_counts[1] == 0
        if singleton:
            assert file.lower_bounds[1] == file.upper_bounds[1] == first
        else:
            assert not file.lower_bounds
            assert not file.upper_bounds
    finally:
        spark.sql("DROP TABLE IF EXISTS import_uuid")


@pytest.mark.parametrize("shredded", [False, True])
def test_add_files_variant_metrics(spark, tmp_path, shredded):
    source = tmp_path / "source"
    target = tmp_path / "target"
    try:
        for name, path in [("variant_src", source), ("variant_dst", target)]:
            shred = str(shredded and name == "variant_src").lower()
            spark.sql(
                f"CREATE TABLE {name} (id BIGINT, v VARIANT) USING iceberg "
                f"LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES "
                f"('format-version'='3', 'write.parquet.shred-variants'='{shred}')"
            )
        frame = spark.sql(
            """SELECT id, CASE WHEN id > 0 THEN parse_json('{"x":123}') ELSE CAST(NULL AS VARIANT) END AS v
               FROM range(3)"""
        )
        frame.coalesce(1).write.format("iceberg").mode("append").save(source.as_uri())
        (src,) = _current_manifest_entries(source, ManifestContent.DATA)
        _add(spark, "variant_dst", f"parquet.`{_local_file_path(src.data_file.file_path)}`")
        (entry,) = _current_manifest_entries(target, ManifestContent.DATA)
        file = entry.data_file
        assert file.value_counts[2] == 3
        assert file.null_value_counts[2] == 1
        assert 2 not in file.column_sizes
        if shredded:
            assert b"$['x']" in file.lower_bounds[2]
            assert file.lower_bounds[2] == file.upper_bounds[2]
        else:
            assert 2 not in file.lower_bounds
            assert 2 not in file.upper_bounds
        assert spark.sql("SELECT id FROM variant_dst WHERE v IS NULL").collect() == [(0,)]
        assert spark.sql("SELECT count(v) FROM variant_dst").collect() == [(2,)]
    finally:
        spark.sql("DROP TABLE IF EXISTS variant_dst")
        spark.sql("DROP TABLE IF EXISTS variant_src")


def test_add_files_metrics_respect_logical_types(spark, tmp_path):
    target = tmp_path / "target"
    spark.sql(
        f"CREATE TABLE metric_types (label STRING, amount DECIMAL(24,2), id BIGINT) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(target))}'"
    )
    try:
        source = tmp_path / "part.parquet"
        table = pa.table(
            {
                "label": pa.array([Decimal(65), Decimal(66)], type=pa.decimal128(2, 0)),
                "amount": pa.array([Decimal("-1.23"), Decimal("4.56")], type=pa.decimal128(20, 2)),
                "id": pa.array([5, 7], type=pa.int32()),
            }
        )
        pq.write_table(table, source, row_group_size=1)
        _add(spark, "metric_types", f"parquet.`{source}`")
        (entry,) = _current_manifest_entries(target, ManifestContent.DATA)
        file = entry.data_file
        # The decimal bytes for 65 and 66 spell A and B, while the cast produces "65" and "66".
        assert set(file.column_sizes) == {1, 2, 3}
        assert file.value_counts == {2: 2, 3: 2}
        assert file.lower_bounds == {2: b"\x85", 3: struct.pack("<q", 5)}
        assert file.upper_bounds == {2: b"\x01\xc8", 3: struct.pack("<q", 7)}
        assert spark.sql("SELECT id FROM metric_types WHERE label = '65'").collect() == [(5,)]
    finally:
        spark.sql("DROP TABLE IF EXISTS metric_types")


def test_add_files_protects_source_directory(spark, tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    data = source / "part.parquet"
    pq.write_table(pa.table({"id": [1]}), data)
    spark.sql(
        f"CREATE TABLE add_files_guard (id BIGINT) USING iceberg LOCATION '{(tmp_path / 'target').as_uri()}' "
        f"TBLPROPERTIES ('write.metadata.path'='{source.as_uri()}')"
    )
    try:
        with pytest.raises(Exception, match="overlap"):
            _add(spark, "add_files_guard", f"parquet.`{source}`")
        assert list(source.iterdir()) == [data]
        spark.sql(f"ALTER TABLE add_files_guard SET TBLPROPERTIES ('write.metadata.path'='{source.as_uri()}/metadata')")
        assert _add(spark, "add_files_guard", f"parquet.`{source}`")[0] == 1
        assert spark.table("add_files_guard").collect() == [(1,)]
    finally:
        spark.sql("DROP TABLE IF EXISTS add_files_guard")


@pytest.mark.parametrize("procedure", ["snapshot", "add_files"])
@pytest.mark.parametrize(
    "symlink",
    [None, "archive", pytest.param(r"archive\link", marks=pytest.mark.skipif(os.name == "nt", reason="Unix filename"))],
)
def test_import_protects_nested_catalog_directories(spark, tmp_path, procedure, symlink):
    source = tmp_path / "source"
    source.mkdir()
    pq.write_table(pa.table({"id": [1]}), source / "part.parquet")
    metadata = tmp_path / "external" if symlink else source / "archive"
    metadata.mkdir()
    if symlink:
        (source / symlink).symlink_to(metadata, target_is_directory=True)
    dest = (tmp_path / "dest").as_uri()
    spark.sql(f"CREATE TABLE src (id BIGINT) USING parquet LOCATION '{source.as_uri()}'")
    try:
        if procedure == "snapshot":
            call = (
                f"CALL system.snapshot('src', 'dst', '{dest}', "
                f"properties => map('write.metadata.path', '{metadata.as_uri()}'))"
            )
        else:
            spark.sql(
                f"CREATE TABLE dst (id BIGINT) USING iceberg LOCATION '{dest}' "
                f"TBLPROPERTIES ('write.metadata.path'='{metadata.as_uri()}')"
            )
            call = "CALL system.add_files('dst', 'src')"
        with pytest.raises(Exception, match="overlap"):
            spark.sql(call).collect()
        assert not list(metadata.iterdir())
        assert spark.table("src").collect() == [(1,)]
    finally:
        spark.sql("DROP TABLE IF EXISTS dst")
        spark.sql("DROP TABLE IF EXISTS src")


def test_add_files_protects_filtered_nested_symlink(spark, tmp_path):
    source = tmp_path / "source"
    partition = tmp_path / "external"
    partition.mkdir()
    (source / "p=a").mkdir(parents=True)
    (source / "p=a" / "q=x").symlink_to(partition, target_is_directory=True)
    selected = source / "p=b" / "q=y"
    selected.mkdir(parents=True)
    for path in [selected, partition]:
        pq.write_table(pa.table({"id": [1]}), path / "part.parquet")
    spark.sql(
        "CREATE TABLE add_files_guard (id BIGINT, p STRING, q STRING) USING iceberg PARTITIONED BY (p, q) "
        f"LOCATION '{(tmp_path / 'target').as_uri()}' TBLPROPERTIES ('write.metadata.path'='{partition.as_uri()}')"
    )
    try:
        args = ", partition_filter => map('p', 'b')"
        with pytest.raises(Exception, match="overlap"):
            _add(spark, "add_files_guard", f"parquet.`{source}`", args)
        assert not list(partition.glob("*.avro"))
        spark.sql(f"ALTER TABLE add_files_guard SET TBLPROPERTIES ('write.metadata.path'='{tmp_path.as_uri()}/meta')")
        assert _add(spark, "add_files_guard", f"parquet.`{source}`", args)[0] == 1
        assert spark.table("add_files_guard").collect() == [(1, "b", "y")]
    finally:
        spark.sql("DROP TABLE IF EXISTS add_files_guard")


def test_add_files_empty_and_invalid_parallelism(spark, tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    path = tmp_path / "target"
    spark.sql(
        f"CREATE TABLE add_files_empty (id BIGINT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        assert _add(spark, "add_files_empty", f"parquet.`{source}`") == (0, 0)
        assert spark.table("add_files_empty").count() == 0
        before = _find_latest_metadata(path)
        for parallelism in [0, -1]:
            with pytest.raises(Exception, match="Parallelism should be larger than 0"):
                _add(spark, "add_files_empty", f"parquet.`{source}`", f", parallelism => {parallelism}")
            assert _find_latest_metadata(path) == before
    finally:
        spark.sql("DROP TABLE IF EXISTS add_files_empty")


@pytest.mark.parametrize("catalog_source", [False, True])
@pytest.mark.parametrize("filter_value", [None, "a", "__HIVE_DEFAULT_PARTITION__"])
def test_add_files_partition_filter(spark, tmp_path, catalog_source, filter_value):
    source = tmp_path / "source"
    for i, value in enumerate(["a", "b", "__HIVE_DEFAULT_PARTITION__"]):
        directory = source / f"p={value}"
        directory.mkdir(parents=True)
        pq.write_table(pa.table({"id": [i]}), directory / "data.parquet")
    name = "add_files_filtered"
    path = tmp_path / "target"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, p STRING) USING iceberg PARTITIONED BY (p) "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    if catalog_source:
        spark.sql(
            "CREATE TABLE add_files_source (id BIGINT, p STRING) USING parquet PARTITIONED BY (p) "
            f"LOCATION '{escape_sql_string_literal(str(source))}'"
        )
    try:
        source_name = "add_files_source" if catalog_source else f"parquet.`{source}`"
        arguments = "" if filter_value is None else f", partition_filter => map('p', '{filter_value}')"
        assert _add(spark, name, source_name, arguments) == ((3 if filter_value is None else 1), None)
        expected = [(0, "a"), (1, "b"), (2, None)]
        if filter_value is not None:
            expected = [expected[0 if filter_value == "a" else 2]]
        assert [tuple(row) for row in spark.table(name).orderBy("id").collect()] == expected
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        spark.sql("DROP TABLE IF EXISTS add_files_source")


@pytest.mark.parametrize("columns", [{"id": [1], "extra": [7]}, {"value": ["x"]}])
def test_add_files_schema_missing_and_extra_columns(spark, tmp_path, columns):
    source = tmp_path / "source"
    source.mkdir()
    pq.write_table(pa.table(columns), source / "data.parquet")
    name = "add_files_schema"
    spark.sql(
        f"CREATE TABLE {name} (value STRING, id BIGINT) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(tmp_path / 'target'))}'"
    )
    try:
        assert _add(spark, name, f"parquet.`{source}`") == (1, None)
        assert tuple(spark.table(name).first()) == (columns.get("value", [None])[0], columns.get("id", [None])[0])
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_add_files_historical_partition_spec(spark, tmp_path):
    source = tmp_path / "source"
    (source / "p=a").mkdir(parents=True)
    pq.write_table(pa.table({"id": [1], "value": ["x"]}), source / "p=a" / "data.parquet")
    name = "add_files_evolved"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, value STRING, p STRING) USING iceberg PARTITIONED BY (p) "
        f"LOCATION '{escape_sql_string_literal(str(tmp_path / 'target'))}'"
    )
    try:
        spark.sql(f"ALTER TABLE {name} ADD PARTITION FIELD value")
        assert _add(spark, name, f"parquet.`{source}`") == (1, None)
        assert spark.table(name).first().asDict() == {"id": 1, "value": "x", "p": "a"}
        spark.sql(f"INSERT INTO {name} (id, value, p) VALUES (2, 'y', 'b')")
        assert [tuple(row) for row in spark.table(name).select("id", "value", "p").orderBy("id").collect()] == [
            (1, "x", "a"),
            (2, "y", "b"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def _write_source_file(path, file_format, rows):
    from pyarrow import orc
    from pyiceberg.avro.file import AvroOutputFile
    from pyiceberg.io.pyarrow import PyArrowFileIO
    from pyiceberg.schema import Schema
    from pyiceberg.typedef import Record
    from pyiceberg.types import LongType as IcebergLongType
    from pyiceberg.types import NestedField, StringType

    path.parent.mkdir(parents=True, exist_ok=True)
    names = ["id", "value", "p"][: len(rows[0])]
    if file_format == "avro":
        fields = [
            NestedField(i, name, IcebergLongType() if name == "id" else StringType()) for i, name in enumerate(names, 1)
        ]
        with AvroOutputFile(PyArrowFileIO().new_output(str(path)), Schema(*fields), "source") as writer:
            writer.write_block([Record(*row) for row in rows])
    else:
        table = pa.Table.from_pylist([dict(zip(names, row, strict=True)) for row in rows])
        if file_format == "orc":
            orc.write_table(table, path)
        else:
            pq.write_table(table, path)


@pytest.mark.parametrize("partitioned", [False, True])
def test_imported_file_metadata_as_data_filter(spark, tmp_path, partitioned):
    source = tmp_path / "source"
    directory = source / "p=a" if partitioned else source
    _write_source_file(directory / "data.avro", "avro", [(1, "first"), (2, "second")])
    name = "imported_file_filter"
    target = tmp_path / "target"
    columns = "id BIGINT, value STRING" + (", p STRING" if partitioned else "")
    partition = "PARTITIONED BY (p)" if partitioned else ""
    spark.sql(f"CREATE TABLE {name} ({columns}) USING iceberg {partition} LOCATION '{target}'")
    try:
        assert _add(spark, name, f"avro.`{source}`") == (1, None)
        frame = spark.read.format("iceberg").option("metadataAsDataRead", "true").load(str(target))
        matched = frame.where("id = 2").select("value")
        assert [row.value for row in matched.collect()] == ["second"]
        assert [row.value for row in matched.limit(1).collect()] == ["second"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_add_files_rejects_orc(spark, tmp_path):
    source = tmp_path / "data.orc"
    _write_source_file(source, "orc", [(1, "x")])
    target = tmp_path / "target"
    name = "add_files_orc"
    spark.sql(f"CREATE TABLE {name} (id BIGINT, value STRING) USING iceberg LOCATION '{target}'")
    try:
        before = _find_latest_metadata(target)
        with pytest.raises(Exception, match="Unsupported add_files source format: orc"):
            _add(spark, name, f"orc.`{source}`")
        assert _find_latest_metadata(target) == before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_scan_existing_orc_file(spark, sql_catalog, tmp_path):
    from pyiceberg.manifest import DataFile, DataFileContent, FileFormat
    from pyiceberg.schema import Schema
    from pyiceberg.typedef import Record
    from pyiceberg.types import LongType as IcebergLongType
    from pyiceberg.types import NestedField, StringType

    table = sql_catalog.create_table(
        "default.existing_orc",
        Schema(NestedField(1, "id", IcebergLongType()), NestedField(2, "value", StringType())),
    )
    try:
        source = tmp_path / "data.orc"
        _write_source_file(source, "orc", [(1, "x")])
        file = DataFile.from_args(
            content=DataFileContent.DATA,
            file_path=source.as_uri(),
            file_format=FileFormat.ORC,
            partition=Record(),
            record_count=1,
            file_size_in_bytes=source.stat().st_size,
            spec_id=table.spec().spec_id,
        )
        with table.transaction() as transaction, transaction.update_snapshot().fast_append() as append:
            append.append_data_file(file)
        for metadata_as_data in ("false", "true"):
            with pytest.raises(Exception, match="Unsupported Iceberg data file format: Orc"):
                spark.read.format("iceberg").option("metadataAsDataRead", metadata_as_data).load(
                    table.location()
                ).collect()
    finally:
        sql_catalog.drop_table("default.existing_orc")


def test_imported_file_row_level_operations(spark, tmp_path):
    source = tmp_path / "source"
    target = tmp_path / "target"
    rows = [(1, "first"), (2, "second")]
    _write_source_file(source / "p=a" / "data.avro", "avro", rows)
    name = "imported_file_dml"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, value STRING, p STRING) USING iceberg PARTITIONED BY (p) LOCATION '{target}'"
    )
    try:
        assert _add(spark, name, f"avro.`{source}`") == (1, None)
        spark.sql(f"INSERT INTO {name} VALUES (3, 'third', 'b')")
        metadata = _find_latest_metadata(target)
        for statement in [
            f"UPDATE {name} SET value = 'updated' WHERE id = 1",
            f"MERGE INTO {name} t USING (SELECT 1 AS id) s ON t.id = s.id "
            "WHEN MATCHED THEN UPDATE SET value = 'updated'",
            f"DELETE FROM {name} WHERE id = 1",
        ]:
            with pytest.raises(Exception, match="Row-level operations on imported Avro/ORC files are not supported"):
                spark.sql(statement).collect()
            assert _find_latest_metadata(target) == metadata
        assert [tuple(row) for row in spark.table(name).select("id", "value").orderBy("id").collect()] == [
            *rows,
            (3, "third"),
        ]
        spark.sql(f"DELETE FROM {name} WHERE p = 'a'").collect()
        assert [tuple(row) for row in spark.table(name).collect()] == [(3, "third", "b")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("partitioned", [False, True])
def test_add_files_source_formats(spark, tmp_path, partitioned):
    source = tmp_path / "source"
    if partitioned:
        for part, row in [("a", (1, "x")), ("__HIVE_DEFAULT_PARTITION__", (2, "y"))]:
            _write_source_file(source / f"p={part}" / "data.avro", "avro", [row])
    else:
        _write_source_file(source / "data.avro", "avro", [(1, "x", "a"), (2, "y", None)])
    name = "add_files_format"
    partition = "PARTITIONED BY (p)" if partitioned else ""
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, value STRING, p STRING) USING iceberg {partition} "
        f"LOCATION '{escape_sql_string_literal(str(tmp_path / 'target'))}'"
    )
    try:
        count = 2 if partitioned else 1
        assert _add(spark, name, f"avro.`{source}`") == (count, None)
        expected = [(1, "x", "a"), (2, "y", None)]
        assert [tuple(row) for row in spark.table(name).select("id", "value", "p").orderBy("id").collect()] == expected
        assert [row.value for row in spark.table(name).where("id = 2").select("value").collect()] == ["y"]
        spark.sql(f"INSERT INTO {name} (id, value, p) VALUES (3, 'z', 'b')")
        assert [tuple(row) for row in spark.table(name).select("id", "value", "p").orderBy("id").collect()] == [
            *expected,
            (3, "z", "b"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_add_files_mixed_formats_with_parquet_position_deletes(spark, tmp_path):
    name = "add_files_mixed_deletes"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, value STRING) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(tmp_path / 'target'))}' "
        "TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')"
    )
    try:
        source = tmp_path / "parquet"
        _write_source_file(source / "data.parquet", "parquet", [(1, "keep"), (2, "deleted")])
        assert _add(spark, name, f"parquet.`{source}`") == (1, None)
        spark.sql(f"DELETE FROM {name} WHERE id = 2")
        metadata = _find_latest_metadata(tmp_path / "target")
        assert metadata["snapshots"][-1]["summary"]["added-position-deletes"] == "1"
        source = tmp_path / "avro"
        _write_source_file(source / "data.avro", "avro", [(3, "avro")])
        assert _add(spark, name, f"avro.`{source}`") == (1, None)
        rows = spark.table(name).orderBy("id").select("value").collect()
        assert [row.value for row in rows] == ["keep", "avro"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("delete_applies_to_import", [False, True])
def test_add_files_mixed_formats_with_equality_deletes(spark, tmp_path, sql_catalog, delete_applies_to_import):
    from pyiceberg.schema import Schema
    from pyiceberg.types import LongType as IcebergLongType
    from pyiceberg.types import NestedField, StringType

    from pysail.tests._dev.spark.iceberg.test_iceberg_equality_delete import _append_equality_delete_snapshot

    name = "add_files_equality_deletes"
    identifier = f"default.{name}"
    table = sql_catalog.create_table(
        identifier,
        Schema(NestedField(1, "id", IcebergLongType()), NestedField(2, "value", StringType())),
        properties={"format-version": "2"},
    )
    try:
        table.append(pa.table({"id": [1, 2], "value": ["keep", "deleted"]}))
        key = pa.table({"id": [2]})
        if not delete_applies_to_import:
            _append_equality_delete_snapshot(table, key, [1])
        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{escape_sql_string_literal(table.location())}'")
        source = tmp_path / "avro"
        _write_source_file(source / "data.avro", "avro", [(2, "imported")])
        assert _add(spark, name, f"avro.`{source}`") == (1, None)
        if delete_applies_to_import:
            _append_equality_delete_snapshot(table, key, [1])
            with pytest.raises(Exception, match="Row-level operations on imported Avro/ORC files are not supported"):
                spark.read.format("iceberg").load(table.location()).collect()
        else:
            assert [row.value for row in spark.table(name).orderBy("id").collect()] == ["keep", "imported"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        sql_catalog.drop_table(identifier)


def test_add_files_mixed_formats_lazy_read_and_rewrite(spark, tmp_path):
    path = tmp_path / "target"
    name = "add_files_mixed_formats"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, value STRING) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        for index, file_format in enumerate(["avro", "parquet"]):
            source = tmp_path / file_format
            _write_source_file(source / f"data.{file_format}", file_format, [(index, file_format)])
            assert _add(spark, name, f"{file_format}.`{source}`") == (1, None)
        # Put both formats in one manifest batch on the reader.
        assert tuple(spark.sql(f"CALL system.rewrite_manifests('{name}')").first()) == (2, 1)
        frame = spark.read.format("iceberg").option("metadataAsDataRead", "true").load(str(path))
        assert [tuple(row) for row in frame.orderBy("id").collect()] == [(0, "avro"), (1, "parquet")]
        assert [row.value for row in frame.where("id = 0").select("value").collect()] == ["avro"]
        snapshot = _find_latest_metadata(path)["current-snapshot-id"]
        with pytest.raises(Exception, match="rewrite_data_files supports only Parquet"):
            spark.sql(f"CALL system.rewrite_data_files('{name}', options => map('rewrite-all', 'true'))").collect()
        assert _find_latest_metadata(path)["current-snapshot-id"] == snapshot
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize(
    ("partition_type", "partition_value", "expected"),
    [
        ("INT", "7", 7),
        ("STRING", "01", "01"),
        ("STRING", "%E4%B8%AD%E6%96%87%2F%25", "中文/%"),
        ("INT", "__HIVE_DEFAULT_PARTITION__", None),
    ],
)
def test_add_files_partition_value_types(spark, tmp_path, partition_type, partition_value, expected):
    source = tmp_path / "source"
    directory = source / f"p={partition_value}"
    directory.mkdir(parents=True)
    pq.write_table(pa.table({"id": [1]}), directory / "data.parquet")
    name = "add_files_partition_type"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, p {partition_type}) USING iceberg PARTITIONED BY (p) "
        f"LOCATION '{escape_sql_string_literal(str(tmp_path / 'target'))}'"
    )
    try:
        assert _add(spark, name, f"parquet.`{source}`") == (1, None)
        assert spark.table(name).first().asDict() == {"id": 1, "p": expected}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("partitioned", [False, True])
def test_add_files_delete_then_import_again(spark, tmp_path, partitioned):
    source = tmp_path / "source"
    directory = source / "p=a" if partitioned else source
    directory.mkdir(parents=True)
    values = {"id": [1]}
    if not partitioned:
        values["p"] = ["a"]
    pq.write_table(pa.table(values), directory / "data.parquet")
    name = "add_files_reimport"
    partition = "PARTITIONED BY (p)" if partitioned else ""
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, p STRING) USING iceberg {partition} "
        f"LOCATION '{escape_sql_string_literal(str(tmp_path / 'target'))}'"
    )
    try:
        assert _add(spark, name, f"parquet.`{source}`") == (1, None)
        spark.sql(f"DELETE FROM {name} WHERE id = 1")
        assert spark.table(name).count() == 0
        assert (directory / "data.parquet").exists()
        assert _add(spark, name, f"parquet.`{source}`") == (1, None)
        assert spark.table(name).first().asDict() == {"id": 1, "p": "a"}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize(
    ("source_partitioned", "target_partitioned", "arguments", "error"),
    [
        (True, False, "", "partition spec"),
        (False, True, "", "partition spec"),
        (False, False, ", partition_filter => map('p', 'a')", "partition"),
        (True, True, ", partition_filter => map('wrong', 'a')", "not partitioned"),
        (True, True, ", partition_filter => map('p', 'missing')", "matching partitions"),
    ],
)
def test_add_files_invalid_partition_import_preserves_state(
    spark, tmp_path, source_partitioned, target_partitioned, arguments, error
):
    source = tmp_path / "source"
    directory = source / "p=a" if source_partitioned else source
    directory.mkdir(parents=True)
    pq.write_table(pa.table({"id": [1]}), directory / "data.parquet")
    name = "add_files_invalid"
    path = tmp_path / "target"
    partition = "PARTITIONED BY (p)" if target_partitioned else ""
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, p STRING) USING iceberg {partition} LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        before = _find_latest_metadata(path)
        with pytest.raises(Exception, match=error):
            _add(spark, name, f"parquet.`{source}`", arguments)
        assert _find_latest_metadata(path) == before
        assert spark.table(name).count() == 0
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("file_format", ["avro", "parquet"])
def test_add_files_single_file_source(spark, tmp_path, file_format):
    source = tmp_path / f"input.{file_format}"
    _write_source_file(source, file_format, [(1, "x", "a"), (2, "y", None)])
    name = "add_files_single"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, value STRING, p STRING) USING iceberg LOCATION '{escape_sql_string_literal(str(tmp_path / 'target'))}'"
    )
    try:
        assert _add(spark, name, f"{file_format}.`{source}`") == (1, None)
        assert [tuple(row) for row in spark.table(name).orderBy("id").collect()] == [(1, "x", "a"), (2, "y", None)]
        assert [row.record_count for row in spark.table(f"{name}.files").collect()] == [2]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("filter_expression", ["map('day', '2021-01-01')", "map('day', '2021-01-01', 'dept', '01')"])
def test_add_files_date_and_string_composite_partition(spark, tmp_path, filter_expression):
    import datetime

    source = tmp_path / "source"
    for day, value in [("2021-01-01", 1), ("2021-01-02", 2)]:
        directory = source / f"day={day}" / "dept=01"
        directory.mkdir(parents=True)
        pq.write_table(pa.table({"id": [value]}), directory / "data.parquet")
    name = "add_files_composite"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, day DATE, dept STRING) USING iceberg PARTITIONED BY (day, dept) LOCATION '{escape_sql_string_literal(str(tmp_path / 'target'))}'"
    )
    try:
        assert _add(spark, name, f"parquet.`{source}`", f", partition_filter => {filter_expression}") == (1, None)
        assert spark.table(name).first().asDict() == {"id": 1, "day": datetime.date(2021, 1, 1), "dept": "01"}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_add_files_empty_partitioned_catalog_source(spark, tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    spark.sql(
        f"CREATE TABLE add_files_empty_source (id BIGINT, p STRING) USING parquet PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(source))}'"
    )
    spark.sql(
        f"CREATE TABLE add_files_empty_target (id BIGINT, p STRING) USING iceberg PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(tmp_path / 'target'))}'"
    )
    try:
        assert _add(
            spark, "add_files_empty_target", "add_files_empty_source", ", partition_filter => map('p', 'missing')"
        ) == (0, 0)
        assert spark.table("add_files_empty_target").count() == 0
    finally:
        spark.sql("DROP TABLE IF EXISTS add_files_empty_source")
        spark.sql("DROP TABLE IF EXISTS add_files_empty_target")


def test_add_files_mixed_case_partition_filter(spark, tmp_path):
    source = tmp_path / "source"
    directory = source / "name=John%20Doe"
    directory.mkdir(parents=True)
    pq.write_table(pa.table({"id": [1]}), directory / "data.parquet")
    spark.sql(
        f"CREATE TABLE add_files_case_source (id BIGINT, name STRING) USING parquet PARTITIONED BY (name) LOCATION '{escape_sql_string_literal(str(source))}'"
    )
    spark.sql(
        f"CREATE TABLE add_files_case_target (id BIGINT, `naMe` STRING) USING iceberg PARTITIONED BY (`naMe`) LOCATION '{escape_sql_string_literal(str(tmp_path / 'target'))}'"
    )
    try:
        assert _add(
            spark, "add_files_case_target", "add_files_case_source", ", partition_filter => map('naMe', 'John Doe')"
        ) == (1, None)
        assert spark.table("add_files_case_target").first().asDict() == {"id": 1, "naMe": "John Doe"}
    finally:
        spark.sql("DROP TABLE IF EXISTS add_files_case_source")
        spark.sql("DROP TABLE IF EXISTS add_files_case_target")


@pytest.mark.parametrize("version", [1, 2, 3])
def test_add_files_dropped_partition_spec(spark, tmp_path, version):
    source = tmp_path / "source"
    (source / "p=a").mkdir(parents=True)
    pq.write_table(pa.table({"id": [1], "q": ["x"]}), source / "p=a" / "data.parquet")
    name = "add_files_dropped_spec"
    path = tmp_path / "target"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, p STRING, q STRING) USING iceberg PARTITIONED BY (p, q) LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ('format-version'='{version}')"
    )
    try:
        spark.sql(f"ALTER TABLE {name} DROP PARTITION FIELD q")
        spark.sql(f"ALTER TABLE {name} ADD PARTITION FIELD q")
        before = _find_latest_metadata(path)
        if version == 1:
            with pytest.raises(Exception, match="partition spec"):
                _add(spark, name, f"parquet.`{source}`")
            assert _find_latest_metadata(path) == before
        else:
            assert _add(spark, name, f"parquet.`{source}`") == (1, None)
            assert spark.table(name).first().asDict() == {"id": 1, "p": "a", "q": "x"}
            compatible = next(spec["spec-id"] for spec in before["partition-specs"] if len(spec["fields"]) == 1)
            assert {row.spec_id for row in spark.table(f"{name}.files").collect()} == {compatible}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize(
    ("version", "inheritance", "min_count"), [(1, False, 100), (1, True, 100), (2, True, 2), (3, True, 2)]
)
def test_add_files_repeated_partition_import_with_snapshot_inheritance(
    spark, tmp_path, version, inheritance, min_count
):
    import uuid

    from pysail.testing._dev.spark.steps.iceberg import _current_manifest_list

    source = tmp_path / "source"
    for value in [1, 2]:
        directory = source / f"p={value}"
        directory.mkdir(parents=True)
        pq.write_table(pa.table({"id": [value]}), directory / "data.parquet")
    name = "add_files_inheritance"
    path = tmp_path / "target"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, p INT) USING iceberg PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ('format-version'='{version}', 'commit.manifest.min-count-to-merge'='{min_count}', "
        f"'compatibility.snapshot-id-inheritance.enabled'='{str(inheritance).lower()}')"
    )
    try:
        for value in [1, 2]:
            assert _add(
                spark, name, f"parquet.`{source}`", f", partition_filter => map('p', '{value}'), parallelism => 2"
            ) == (1, None if inheritance else 1)
        assert [tuple(row) for row in spark.table(name).select("id", "p").orderBy("id").collect()] == [(1, 1), (2, 2)]
        metadata = _find_latest_metadata(path)
        if version == 3:
            assert metadata["next-row-id"] == 3
            assert metadata["snapshots"][-1]["added-rows"] == 2
        manifests = _current_manifest_list(metadata)["manifests"]
        assert [(m["added-files-count"], m["existing-files-count"]) for m in manifests] == (
            [(1, 1)] if min_count == 2 else [(1, 0), (1, 0)]
        )
        for manifest in manifests:
            assert manifest["partition-spec-id"] == 0
            uuid.UUID(manifest["manifest-path"].rsplit("/", 1)[-1].removeprefix("add-files-").removesuffix(".avro"))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("metadata_as_data", ["false", "true"])
def test_add_files_reused_path_after_expiration_reads_new_file(spark, tmp_path, metadata_as_data):
    # A new file at the path of an expired data file must not reuse the cached footer of the
    # old file, even with the same size.
    source = tmp_path / "source"
    source.mkdir()
    data_file = source / "data.parquet"
    pq.write_table(pa.table({"id": pa.array([1], pa.int64())}), data_file)
    size = data_file.stat().st_size
    name = "add_files_reused_path"
    path = tmp_path / "target"
    spark.sql(f"CREATE TABLE {name} (id BIGINT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'")
    try:

        def ids(where):
            frame = spark.read.format("iceberg").option("metadataAsDataRead", metadata_as_data).load(str(path))
            return [row.id for row in frame.where(where).collect()]

        assert _add(spark, name, f"parquet.`{source}`") == (1, None)
        assert ids("id = 1") == [1]
        spark.sql(f"DELETE FROM {name} WHERE id = 1").collect()
        expired = spark.sql(
            f"CALL system.expire_snapshots(table => '{name}', older_than => TIMESTAMP '2999-01-01 00:00:00')"
        ).first()
        assert expired[0] == 1
        assert not data_file.exists()

        pq.write_table(pa.table({"id": pa.array([9], pa.int64())}), data_file)
        assert data_file.stat().st_size == size
        assert _add(spark, name, f"parquet.`{source}`") == (1, None)
        assert ids("id = 9") == [9]
        assert ids("true") == [9]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
