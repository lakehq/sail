# SPDX-License-Identifier: Apache-2.0

import json
import struct
import time

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyiceberg.manifest import DataFile, DataFileContent, FileFormat
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import BucketTransform
from pyiceberg.typedef import Record
from pyiceberg.types import DoubleType, FloatType, IntegerType, LongType, NestedField, StringType

from pysail.testing._dev.spark.steps.iceberg import _find_latest_metadata
from pysail.testing.spark.utils.sql import escape_sql_string_literal


def test_iceberg_metadata_tables(spark, tmp_path):
    table_name = "iceberg_metadata_tables_test"
    table_location = tmp_path.joinpath(table_name).as_uri()

    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(f"DROP DATABASE IF EXISTS {table_name} CASCADE")
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (id BIGINT, value STRING)
            USING ICEBERG
            PARTITIONED BY (id)
            LOCATION '{escape_sql_string_literal(table_location)}'
            """
        )

        assert spark.sql(f"SELECT * FROM {table_name}.snapshots").collect() == []  # noqa: S608
        assert spark.sql(f"SELECT * FROM {table_name}.history").collect() == []  # noqa: S608
        assert spark.sql(f"SELECT * FROM {table_name}.refs").collect() == []  # noqa: S608
        assert spark.sql(f"SELECT * FROM {table_name}.manifests").collect() == []  # noqa: S608
        empty_files = spark.table(f"{table_name}.files")
        assert empty_files.collect() == []
        assert empty_files.schema.names == [
            "content",
            "file_path",
            "file_format",
            "spec_id",
            "partition",
            "record_count",
            "file_size_in_bytes",
            "column_sizes",
            "value_counts",
            "null_value_counts",
            "nan_value_counts",
            "lower_bounds",
            "upper_bounds",
            "key_metadata",
            "split_offsets",
            "equality_ids",
            "sort_order_id",
            "first_row_id",
            "referenced_data_file",
            "content_offset",
            "content_size_in_bytes",
            "readable_metrics",
        ]
        initial_metadata_log = spark.sql(
            f"SELECT latest_snapshot_id FROM {table_name}.metadata_log_entries"  # noqa: S608
        ).collect()
        assert len(initial_metadata_log) == 1
        assert initial_metadata_log[0].latest_snapshot_id is None

        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'one')")  # noqa: S608
        spark.sql(f"INSERT INTO {table_name} VALUES (2, 'two')")  # noqa: S608

        snapshots = spark.sql(
            f"""
            SELECT committed_at, snapshot_id, parent_id, operation, manifest_list, summary
            FROM {table_name}.snapshots
            ORDER BY committed_at, snapshot_id
            """  # noqa: S608
        ).collect()
        assert len(snapshots) == 2
        assert [row.operation for row in snapshots] == ["append", "append"]
        assert snapshots[0].parent_id is None
        assert snapshots[1].parent_id == snapshots[0].snapshot_id
        assert all(row.manifest_list.endswith(".avro") for row in snapshots)
        assert all(isinstance(row.summary, dict) for row in snapshots)

        history = spark.sql(
            f"""
            SELECT snapshot_id, parent_id, is_current_ancestor
            FROM {table_name}.history
            ORDER BY made_current_at, snapshot_id
            """  # noqa: S608
        ).collect()
        assert [row.snapshot_id for row in history] == [row.snapshot_id for row in snapshots]
        assert [row.parent_id for row in history] == [None, snapshots[0].snapshot_id]
        assert all(row.is_current_ancestor for row in history)

        refs = spark.sql(
            f"""
            SELECT name, type, snapshot_id,
                   max_reference_age_in_ms, min_snapshots_to_keep, max_snapshot_age_in_ms
            FROM {table_name}.refs
            """  # noqa: S608
        ).collect()
        assert len(refs) == 1
        assert refs[0].name == "main"
        assert refs[0].type == "BRANCH"
        assert refs[0].snapshot_id == snapshots[-1].snapshot_id
        assert refs[0].max_reference_age_in_ms is None
        assert refs[0].min_snapshots_to_keep is None
        assert refs[0].max_snapshot_age_in_ms is None

        metadata_log = spark.sql(
            f"""
            SELECT file, latest_snapshot_id, latest_schema_id, latest_sequence_number
            FROM {table_name}.metadata_log_entries
            ORDER BY timestamp, file
            """  # noqa: S608
        ).collect()
        assert len(metadata_log) == 3
        assert metadata_log[0].latest_snapshot_id is None
        assert [row.latest_snapshot_id for row in metadata_log[1:]] == [
            snapshots[0].snapshot_id,
            snapshots[1].snapshot_id,
        ]
        assert [row.latest_sequence_number for row in metadata_log[1:]] == [1, 2]
        assert all(row.latest_schema_id is not None for row in metadata_log[1:])
        assert [row.file for row in metadata_log] == [
            (tmp_path / table_name / "metadata" / f"v{version}.metadata.json").as_uri() for version in range(1, 4)
        ]

        manifests = spark.sql(
            f"""
            SELECT content, path, length, partition_spec_id, added_snapshot_id,
                   added_data_files_count, existing_data_files_count,
                   deleted_data_files_count, added_delete_files_count,
                   existing_delete_files_count, deleted_delete_files_count,
                   partition_summaries
            FROM {table_name}.manifests
            ORDER BY path
            """  # noqa: S608
        ).collect()
        assert len(manifests) == 2
        assert all(row.content == 0 for row in manifests)
        assert all(row.path.endswith(".avro") and row.length > 0 for row in manifests)
        assert all(row.partition_spec_id == 0 for row in manifests)
        assert sum(row.added_data_files_count for row in manifests) == 2
        assert all(row.added_delete_files_count == 0 for row in manifests)
        summaries = [row.partition_summaries for row in manifests]
        assert all(len(summary) == 1 for summary in summaries)
        assert all(not summary[0].contains_null for summary in summaries)
        assert all(summary[0].contains_nan is False for summary in summaries)
        assert {(summary[0].lower_bound, summary[0].upper_bound) for summary in summaries} == {("1", "1"), ("2", "2")}

        files = spark.sql(
            f"""
            SELECT content, file_path, file_format, spec_id, partition.id AS partition_id,
                   record_count, file_size_in_bytes,
                   readable_metrics.id.value_count AS id_value_count,
                   readable_metrics.id.lower_bound AS id_lower_bound,
                   readable_metrics.id.upper_bound AS id_upper_bound
            FROM {table_name}.files
            ORDER BY partition_id, file_path
            """  # noqa: S608
        ).collect()
        assert len(files) == 2
        assert all(row.content == 0 for row in files)
        assert all(row.file_path.endswith(".parquet") for row in files)
        assert all(row.file_format == "PARQUET" for row in files)
        assert all(row.spec_id == 0 for row in files)
        assert [row.partition_id for row in files] == [1, 2]
        assert all(row.record_count == 1 and row.file_size_in_bytes > 0 for row in files)
        assert all(row.id_value_count == 1 for row in files)
        assert [(row.id_lower_bound, row.id_upper_bound) for row in files] == [(1, 1), (2, 2)]

        projected = spark.sql(
            f"""
            SELECT snapshot_id
            FROM {table_name}.snapshots
            WHERE operation = 'append'
            ORDER BY committed_at, snapshot_id
            """  # noqa: S608
        ).collect()
        assert [row.snapshot_id for row in projected] == [row.snapshot_id for row in snapshots]

        fully_qualified = spark.sql(
            f"SELECT snapshot_id FROM sail.default.{table_name}.snapshots ORDER BY committed_at, snapshot_id"  # noqa: S608
        ).collect()
        assert [row.snapshot_id for row in fully_qualified] == [row.snapshot_id for row in snapshots]

        data_files = spark.sql(
            f"SELECT file_path, content FROM {table_name}.data_files ORDER BY file_path"  # noqa: S608
        ).collect()
        assert len(data_files) == 2
        assert all(row.content == 0 for row in data_files)

        assert spark.sql(f"SELECT * FROM {table_name}.delete_files").collect() == []  # noqa: S608

        all_data_files = spark.sql(
            f"SELECT file_path FROM {table_name}.all_data_files"  # noqa: S608
        ).collect()
        assert len(all_data_files) == 2

        all_files = spark.sql(f"SELECT file_path FROM {table_name}.all_files").collect()  # noqa: S608
        assert len(all_files) == 2

        assert spark.sql(f"SELECT * FROM {table_name}.all_delete_files").collect() == []  # noqa: S608

        entries = spark.sql(
            f"SELECT status, data_file.file_path AS path, data_file.spec_id AS spec_id FROM {table_name}.entries"  # noqa: S608
        ).collect()
        assert len(entries) == 2
        assert all(row.status == 1 and row.spec_id == 0 for row in entries)

        all_entries = spark.sql(f"SELECT status FROM {table_name}.all_entries").collect()  # noqa: S608
        assert len(all_entries) == 2

        all_manifests = spark.sql(
            f"SELECT reference_snapshot_id, path FROM {table_name}.all_manifests"  # noqa: S608
        ).collect()
        # Snap 1 has 1 manifest; Snap 2 has 2 manifests => 3 rows across all snapshots.
        assert len(all_manifests) == 3

        partitions = spark.sql(
            f"""
            SELECT partition.id AS pid, spec_id, record_count, file_count
            FROM {table_name}.partitions
            ORDER BY pid
            """  # noqa: S608
        ).collect()
        assert [(row.pid, row.spec_id, row.record_count, row.file_count) for row in partitions] == [
            (1, 0, 1, 1),
            (2, 0, 1, 1),
        ]

        assert spark.sql(f"SELECT * FROM {table_name}.position_deletes").collect() == []  # noqa: S608

        with pytest.raises(Exception, match=r"(?i)(not found|table_or_view_not_found)"):
            spark.sql(f"SELECT * FROM {table_name}.unknown_relation").collect()  # noqa: S608

        with pytest.raises(
            Exception,
            match="time travel is not supported for lake relation 'snapshots'",
        ):
            spark.sql(
                f"SELECT * FROM {table_name}.snapshots VERSION AS OF 1"  # noqa: S608
            ).collect()
        with pytest.raises(
            Exception,
            match="time travel is not supported for lake relation 'history'",
        ):
            spark.sql(
                f"SELECT * FROM {table_name}.history TIMESTAMP AS OF '2026-01-01 00:00:00'"  # noqa: S608
            ).collect()

        spark.sql(f"CREATE DATABASE {table_name}")
        spark.sql(f"CREATE TABLE {table_name}.snapshots (marker BIGINT) USING parquet")
        spark.sql(f"INSERT INTO {table_name}.snapshots VALUES (42)")  # noqa: S608
        exact_table = spark.sql(f"SELECT marker FROM {table_name}.snapshots").collect()  # noqa: S608
        assert [row.marker for row in exact_table] == [42]
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {table_name} CASCADE")
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_static_iceberg_metadata_table_schemas_and_case_insensitive_names(spark, tmp_path):
    table_name = "iceberg_metadata_table_schema_test"
    table_location = tmp_path.joinpath(table_name).as_uri()

    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (id BIGINT)
            USING ICEBERG
            LOCATION '{escape_sql_string_literal(table_location)}'
            """
        )

        expected_schemas = {
            "SNAPSHOTS": [
                ("committed_at", "timestamp", False),
                ("snapshot_id", "bigint", False),
                ("parent_id", "bigint", True),
                ("operation", "string", True),
                ("manifest_list", "string", True),
                ("summary", "map<string,string>", True),
            ],
            "HiStOrY": [
                ("made_current_at", "timestamp", False),
                ("snapshot_id", "bigint", False),
                ("parent_id", "bigint", True),
                ("is_current_ancestor", "boolean", False),
            ],
            "REFS": [
                ("name", "string", False),
                ("type", "string", False),
                ("snapshot_id", "bigint", False),
                ("max_reference_age_in_ms", "bigint", True),
                ("min_snapshots_to_keep", "int", True),
                ("max_snapshot_age_in_ms", "bigint", True),
            ],
            "Metadata_Log_Entries": [
                ("timestamp", "timestamp", False),
                ("file", "string", False),
                ("latest_snapshot_id", "bigint", True),
                ("latest_schema_id", "int", True),
                ("latest_sequence_number", "bigint", True),
            ],
            "MANIFESTS": [
                ("content", "int", False),
                ("path", "string", False),
                ("length", "bigint", False),
                ("partition_spec_id", "int", False),
                ("added_snapshot_id", "bigint", False),
                ("added_data_files_count", "int", False),
                ("existing_data_files_count", "int", False),
                ("deleted_data_files_count", "int", False),
                ("added_delete_files_count", "int", False),
                ("existing_delete_files_count", "int", False),
                ("deleted_delete_files_count", "int", False),
                (
                    "partition_summaries",
                    "array<struct<contains_null:boolean,contains_nan:boolean,lower_bound:string,upper_bound:string>>",
                    False,
                ),
            ],
            "ALL_MANIFESTS": [
                ("content", "int", False),
                ("path", "string", False),
                ("length", "bigint", False),
                ("partition_spec_id", "int", True),
                ("added_snapshot_id", "bigint", True),
                ("added_data_files_count", "int", True),
                ("existing_data_files_count", "int", True),
                ("deleted_data_files_count", "int", True),
                ("added_delete_files_count", "int", False),
                ("existing_delete_files_count", "int", False),
                ("deleted_delete_files_count", "int", False),
                (
                    "partition_summaries",
                    "array<struct<contains_null:boolean,contains_nan:boolean,lower_bound:string,upper_bound:string>>",
                    True,
                ),
                ("reference_snapshot_id", "bigint", False),
                ("key_metadata", "binary", True),
            ],
            "PARTITIONS": [
                ("record_count", "bigint", False),
                ("file_count", "int", False),
                ("total_data_file_size_in_bytes", "bigint", False),
                ("position_delete_record_count", "bigint", False),
                ("position_delete_file_count", "int", False),
                ("equality_delete_record_count", "bigint", False),
                ("equality_delete_file_count", "int", False),
                ("last_updated_at", "timestamp", True),
                ("last_updated_snapshot_id", "bigint", True),
            ],
        }

        for relation_name, expected_schema in expected_schemas.items():
            dataframe = spark.table(f"{table_name}.{relation_name}")
            assert [
                (field.name, field.dataType.simpleString(), field.nullable) for field in dataframe.schema.fields
            ] == expected_schema
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_iceberg_metadata_tables_track_schema_evolution(spark, tmp_path):
    table_name = "iceberg_metadata_schema_evolution_test"
    table_location = tmp_path.joinpath(table_name).as_uri()

    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (id BIGINT)
            USING ICEBERG
            LOCATION '{escape_sql_string_literal(table_location)}'
            """
        )
        spark.sql(f"INSERT INTO {table_name} VALUES (1)")  # noqa: S608
        evolved = spark.createDataFrame([(2, "two")], schema="id BIGINT, value STRING")
        (evolved.write.format("iceberg").mode("append").option("mergeSchema", "true").save(table_location))

        snapshots = spark.sql(
            f"SELECT snapshot_id FROM {table_name}.snapshots ORDER BY committed_at, snapshot_id"  # noqa: S608
        ).collect()
        assert len(snapshots) == 2

        metadata_log = spark.sql(
            f"""
            SELECT latest_snapshot_id, latest_schema_id, latest_sequence_number
            FROM {table_name}.metadata_log_entries
            ORDER BY timestamp, file
            """  # noqa: S608
        ).collect()
        assert len(metadata_log) == 3
        assert [row.latest_snapshot_id for row in metadata_log] == [
            None,
            snapshots[0].snapshot_id,
            snapshots[1].snapshot_id,
        ]
        assert metadata_log[0].latest_schema_id is None
        assert metadata_log[1].latest_schema_id is not None
        assert metadata_log[2].latest_schema_id != metadata_log[1].latest_schema_id
        assert [row.latest_sequence_number for row in metadata_log] == [None, 1, 2]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_iceberg_metadata_tables_load_gzip_metadata(spark, tmp_path):
    table_name = "iceberg_gzip_metadata_table_test"
    table_location = tmp_path.joinpath(table_name).as_uri()

    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (id BIGINT)
            USING ICEBERG
            LOCATION '{escape_sql_string_literal(table_location)}'
            TBLPROPERTIES ('write.metadata.compression-codec' = 'gzip')
            """
        )
        spark.sql(f"INSERT INTO {table_name} VALUES (1)")  # noqa: S608

        metadata_files = spark.sql(
            f"SELECT file FROM {table_name}.metadata_log_entries ORDER BY timestamp, file"  # noqa: S608
        ).collect()
        assert len(metadata_files) == 2
        assert metadata_files[0].file.endswith("/v1.metadata.json")
        assert metadata_files[1].file.endswith("/v2.gz.metadata.json")
        assert spark.sql(f"SELECT count(*) FROM {table_name}.snapshots").first()[0] == 1  # noqa: S608
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_iceberg_metadata_relations_support_joins_and_aggregations(spark, tmp_path):
    table_name = "iceberg_metadata_relation_join_test"
    table_location = tmp_path.joinpath(table_name).as_uri()

    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (id BIGINT)
            USING ICEBERG
            LOCATION '{escape_sql_string_literal(table_location)}'
            """
        )
        spark.sql(f"INSERT INTO {table_name} VALUES (1)")  # noqa: S608
        spark.sql(f"INSERT INTO {table_name} VALUES (2)")  # noqa: S608

        joined = spark.sql(
            f"""
            SELECT h.is_current_ancestor, count(*) AS snapshot_count
            FROM {table_name}.snapshots AS s
            JOIN {table_name}.history AS h ON s.snapshot_id = h.snapshot_id
            GROUP BY h.is_current_ancestor
            """  # noqa: S608
        ).collect()
        assert [(row.is_current_ancestor, row.snapshot_count) for row in joined] == [(True, 2)]

        current_ref = spark.sql(
            f"""
            SELECT r.name, s.operation
            FROM {table_name}.refs AS r
            JOIN {table_name}.snapshots AS s ON r.snapshot_id = s.snapshot_id
            """  # noqa: S608
        ).collect()
        assert [(row.name, row.operation) for row in current_ref] == [("main", "append")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_partitions_distinguish_missing_and_null_fields_after_spec_evolution(spark, tmp_path):
    # Apache Iceberg 1.11.0 TestMetadataTableScansWithPartitionEvolution.testPartitionSpecEvolutionNullValues
    table = "metadata_partition_evolution"
    spark.sql(
        f"CREATE TABLE {table} (id INT, x STRING, y STRING) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(tmp_path))}' TBLPROPERTIES ('format-version'='2')"
    )
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a', 'a')")  # noqa: S608
        spark.sql(f"ALTER TABLE {table} ADD PARTITION FIELD x")
        spark.sql(f"INSERT INTO {table} VALUES (2, NULL, 'b')")  # noqa: S608
        spark.sql(f"ALTER TABLE {table} ADD PARTITION FIELD y")
        spark.sql(f"INSERT INTO {table} VALUES (3, NULL, NULL)")  # noqa: S608
        spark.sql(f"ALTER TABLE {table} DROP PARTITION FIELD x")
        spark.sql(f"INSERT INTO {table} VALUES (4, 'd', NULL)")  # noqa: S608

        first, second, third, fourth = (s["snapshot-id"] for s in _find_latest_metadata(tmp_path)["snapshots"])
        query = f"SELECT spec_id, file_count, record_count, last_updated_snapshot_id FROM {table}.partitions"  # noqa: S608
        where = "WHERE partition.x IS NULL AND partition.y IS NULL ORDER BY spec_id"
        assert spark.sql(f"{query} VERSION AS OF {second} {where}").collect() == [(0, 1, 1, first), (1, 1, 1, second)]
        # The one-field specs for x and y project to equal values and share the latest update.
        assert spark.sql(f"{query} {where}").collect() == [(0, 1, 1, first), (2, 1, 1, third), (3, 2, 2, fourth)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("format_version", [1, 2])
def test_metadata_tables_preserve_empty_and_absent_metric_maps(spark, tmp_path, sql_catalog, format_version):
    name = "metadata_metric_maps"
    identifier = f"default.{name}"
    table = sql_catalog.create_table(
        identifier, Schema(NestedField(1, "id", LongType())), properties={"format-version": str(format_version)}
    )
    metrics = ["column_sizes", "value_counts", "null_value_counts", "nan_value_counts", "lower_bounds", "upper_bounds"]
    try:
        schema = pa.schema([pa.field("id", pa.int64(), metadata={b"PARQUET:field_id": b"1"})])
        with table.transaction() as tx, tx.update_snapshot().fast_append() as append:
            for count, metric in [(1, None), (2, {})]:
                path = tmp_path / f"{count}.parquet"
                pq.write_table(pa.table({"id": range(count)}, schema=schema), path)
                append.append_data_file(
                    DataFile.from_args(
                        content=DataFileContent.DATA,
                        file_path=path.as_uri(),
                        file_format=FileFormat.PARQUET,
                        partition=Record(),
                        record_count=count,
                        file_size_in_bytes=path.stat().st_size,
                        spec_id=table.spec().spec_id,
                        **dict.fromkeys(metrics, metric),
                    )
                )

        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{escape_sql_string_literal(table.location())}'")
        for relation in ("files", "data_files", "all_data_files", "all_files", "entries", "all_entries"):
            prefix = "data_file." if relation.endswith("entries") else ""
            rows = (
                spark.table(f"{name}.{relation}")
                .orderBy(f"{prefix}record_count")
                .select(*(f"{prefix}{field}" for field in metrics))
            )
            assert list(map(tuple, rows.collect())) == [(None,) * len(metrics), ({},) * len(metrics)]

        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('commit.manifest.target-size-bytes'='1')")
        assert spark.sql(f"CALL system.rewrite_manifests(table => '{name}')").collect() == [(1, 2)]
        rewritten = spark.table(f"{name}.files").orderBy("record_count").select(*metrics)
        assert list(map(tuple, rewritten.collect())) == [(None,) * len(metrics), ({},) * len(metrics)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        sql_catalog.drop_table(identifier)


def test_metadata_tables_preserve_bounds_after_schema_evolution(spark, tmp_path, sql_catalog):
    name = "metadata_evolved_bounds"
    identifier = f"default.{name}"
    schema = Schema(
        NestedField(1, "id", IntegerType()),
        NestedField(2, "price", FloatType()),
        NestedField(3, "tag", StringType()),
        NestedField(4, "payload", StringType()),
    )
    table = sql_catalog.create_table(identifier, schema, properties={"format-version": "2"})
    try:
        path = tmp_path / "original.parquet"
        data = pa.table({"id": [1, 2], "price": [1.25, 2.75], "tag": ["alpha", "beta"], "payload": ["a", "b"]})
        pq.write_table(data.cast(schema.as_arrow()), path)
        lower = {1: struct.pack("<i", 1), 2: struct.pack("<f", 1.25), 3: b"alpha", 4: b"a"}
        upper = {1: struct.pack("<i", 2), 2: struct.pack("<f", 2.75), 3: b"beta", 4: b"b"}

        # A manifest rewritten with the current schema still contains the original file's bounds.
        with table.update_schema() as update:
            update.update_column("id", field_type=LongType())
            update.update_column("price", field_type=DoubleType())
            update.delete_column("payload")
        with table.transaction() as tx, tx.update_snapshot().fast_append() as append:
            append.append_data_file(
                DataFile.from_args(
                    content=DataFileContent.DATA,
                    file_path=path.as_uri(),
                    file_format=FileFormat.PARQUET,
                    partition=Record(),
                    record_count=2,
                    file_size_in_bytes=path.stat().st_size,
                    spec_id=table.spec().spec_id,
                    lower_bounds=lower,
                    upper_bounds=upper,
                )
            )

        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{escape_sql_string_literal(table.location())}'")
        for relation in ("files", "data_files", "all_data_files", "all_files", "entries", "all_entries"):
            prefix = "data_file." if relation.endswith("entries") else ""
            rows = spark.table(f"{name}.{relation}").select(
                f"{prefix}lower_bounds",
                f"{prefix}upper_bounds",
                "readable_metrics.id.lower_bound",
                "readable_metrics.price.upper_bound",
            )
            assert rows.collect() == [(lower, upper, 1, 2.75)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        sql_catalog.drop_table(identifier)


@pytest.mark.parametrize("value_type", ["FLOAT", "DOUBLE"])
def test_manifest_floating_point_bounds(spark, tmp_path, value_type):
    name = "metadata_float_bounds"
    try:
        spark.sql(
            f"CREATE TABLE {name} (id INT, value {value_type}) USING iceberg PARTITIONED BY (value) "
            f"LOCATION '{escape_sql_string_literal(tmp_path.as_uri())}'"
        )
        spark.sql(f"INSERT INTO {name} VALUES (1, -1.0), (2, 1.0)")  # noqa: S608
        for relation in ("all_manifests", "manifests"):
            summaries = [row.partition_summaries[0] for row in spark.table(f"{name}.{relation}").collect()]
            assert min(summary.lower_bound for summary in summaries) == "-1.0"
            assert max(summary.upper_bound for summary in summaries) == "1.0"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_manifest_timestamp_bounds(spark, tmp_path):
    name = "metadata_timestamp_bounds"
    try:
        spark.sql(
            f"CREATE TABLE {name} (id INT, ts TIMESTAMP, ntz TIMESTAMP_NTZ) USING iceberg "
            f"PARTITIONED BY (ts, ntz) LOCATION '{escape_sql_string_literal(tmp_path.as_uri())}'"
        )
        spark.sql(
            f"INSERT INTO {name} VALUES (1, TIMESTAMP '2021-07-01 00:00:00+00:00', "  # noqa: S608
            "TIMESTAMP_NTZ '2021-06-09 01:02:03.100000')"
        )
        for relation in ("all_manifests", "manifests"):
            summaries = spark.table(f"{name}.{relation}").first().partition_summaries
            assert [summary.lower_bound for summary in summaries] == [
                "2021-07-01T00:00:00+00:00",
                "2021-06-09T01:02:03.1",
            ]
            assert all(summary.upper_bound == summary.lower_bound for summary in summaries)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_readable_metrics_use_full_collection_paths(spark, tmp_path):
    name = "metadata_nested_metrics"
    try:
        spark.sql(
            f"CREATE TABLE {name} (a ARRAY<STRUCT<x: INT>>, b ARRAY<ARRAY<INT>>, c MAP<STRING, ARRAY<INT>>) "
            f"USING iceberg LOCATION '{escape_sql_string_literal(tmp_path.as_uri())}'"
        )
        spark.sql(f"INSERT INTO {name} SELECT array(named_struct('x', 1)), array(array(2)), map('k', array(3))")
        names = ["a.element.x", "b.element.element", "c.key", "c.value.element"]
        for relation in ("files", "data_files", "all_data_files", "all_files", "entries", "all_entries"):
            frame = spark.table(f"{name}.{relation}")
            assert frame.schema["readable_metrics"].dataType.names == names
            bounds = frame.select(*(f"readable_metrics.`{field}`.lower_bound" for field in names))
            assert bounds.collect() == [(1, 2, "k", 3)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("with_id", [True, False])
def test_readable_metrics_exclude_variant(spark, tmp_path, with_id):
    name = "metadata_variant_metrics"
    fields = "id INT, v VARIANT" if with_id else "v VARIANT"
    values = "1, parse_json('42')" if with_id else "parse_json('42')"
    expected = ["id"] if with_id else []
    try:
        spark.sql(
            f"CREATE TABLE {name} ({fields}) USING iceberg LOCATION '{escape_sql_string_literal(tmp_path.as_uri())}' "
            "TBLPROPERTIES ('format-version'='3')"
        )
        spark.sql(f"INSERT INTO {name} SELECT {values}")
        for relation in ("files", "data_files", "all_data_files", "all_files", "entries", "all_entries"):
            metrics = spark.table(f"{name}.{relation}").select("readable_metrics")
            assert metrics.schema["readable_metrics"].dataType.names == expected
            assert list(metrics.first().readable_metrics.asDict()) == expected
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("format_version", [1, 2])
@pytest.mark.parametrize("source_type", [StringType(), LongType()], ids=["string", "long"])
def test_files_retains_dropped_bucket_partition_type(spark, sql_catalog, format_version, source_type):
    name = "metadata_dropped_bucket"
    identifier = f"default.{name}"
    table = sql_catalog.create_table(
        identifier,
        Schema(NestedField(1, "value", source_type)),
        partition_spec=PartitionSpec(PartitionField(1, 1000, BucketTransform(8), "value_bucket")),
        properties={"format-version": str(format_version)},
    )
    try:
        value = "alpha" if isinstance(source_type, StringType) else 123
        table.append(pa.table({"value": [value]}))
        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{table.location()}'")
        before = spark.table(f"{name}.files").select("partition")
        expected_schema = before.schema
        expected_partitions = before.collect()

        with table.update_spec() as update:
            update.remove_field("value_bucket")

        after = spark.table(f"{name}.files").select("partition")
        assert after.collect() == expected_partitions
        assert after.schema == expected_schema
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        sql_catalog.drop_table(identifier)


@pytest.mark.parametrize(
    "entry", ["sql-column", "sql-wildcard", "dataframe-column", "sql-suffix", "sql-suffix-wildcard"]
)
def test_metadata_table_preserves_full_catalog_qualifier(spark, tmp_path, entry):
    table = "sail.default.qualified_metadata_table"
    location = tmp_path / "qualified_metadata_table"
    spark.sql(
        f"CREATE TABLE {table} (id BIGINT) USING iceberg LOCATION '{escape_sql_string_literal(location.as_uri())}'"
    )
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1)")  # noqa: S608
        metadata_file = sorted((location / "metadata").glob("*.metadata.json"))[-1]
        metadata = json.loads(metadata_file.read_text(encoding="utf-8"))
        relation = f"{table}.snapshots"

        if entry == "sql-column":
            result = spark.sql(f"SELECT {relation}.snapshot_id FROM {relation}")  # noqa: S608
        elif entry == "sql-wildcard":
            result = spark.sql(f"SELECT {relation}.* FROM {relation}")  # noqa: S608
        elif entry == "sql-suffix":
            result = spark.sql(f"SELECT default.qualified_metadata_table.snapshots.snapshot_id FROM {relation}")  # noqa: S608
        elif entry == "sql-suffix-wildcard":
            result = spark.sql(f"SELECT default.qualified_metadata_table.snapshots.* FROM {relation}")  # noqa: S608
        else:
            result = spark.table(relation).select(f"{relation}.snapshot_id")

        assert [row.snapshot_id for row in result.collect()] == [metadata["current-snapshot-id"]]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_iceberg_metadata_tables_with_mor_deletes_and_time_travel(spark, tmp_path):
    table_name = "iceberg_meta_mor_tt_test"
    table_location = tmp_path.joinpath(table_name).as_uri()

    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (id BIGINT NOT NULL, p STRING)
            USING ICEBERG
            PARTITIONED BY (p)
            LOCATION '{escape_sql_string_literal(table_location)}'
            TBLPROPERTIES (
                'format-version' = '2',
                'write.delete.mode' = 'merge-on-read'
            )
            """
        )

        # Snapshot 1: insert into partition 'a' and 'b'
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a'), (2, 'a'), (3, 'b')")  # noqa: S608
        time.sleep(0.05)
        # Snapshot 2: merge-on-read delete one row from partition 'a' (creates a position delete file)
        spark.sql(f"DELETE FROM {table_name} WHERE id = 1")  # noqa: S608
        time.sleep(0.05)
        # Snapshot 3: insert another row into partition 'b'
        spark.sql(f"INSERT INTO {table_name} VALUES (4, 'b')")  # noqa: S608

        snapshots = spark.sql(
            f"SELECT snapshot_id, committed_at FROM {table_name}.snapshots ORDER BY committed_at, snapshot_id"  # noqa: S608
        ).collect()
        assert len(snapshots) == 3
        snap1_id = snapshots[0].snapshot_id
        snap2_id = snapshots[1].snapshot_id
        snap3_id = snapshots[2].snapshot_id

        # Tag snapshot 1 for VERSION AS OF '<tag>' test
        spark.sql(f"ALTER TABLE {table_name} CREATE TAG tag_s1 AS OF VERSION {snap1_id}")

        # data_files vs delete_files vs files (current = snap3)
        data_files = spark.sql(
            f"SELECT content, file_path, partition.p AS p, record_count FROM {table_name}.data_files ORDER BY p, file_path"  # noqa: S608
        ).collect()
        assert len(data_files) == 3
        assert all(row.content == 0 for row in data_files)

        delete_files = spark.sql(
            f"SELECT content, file_path, partition.p AS p, record_count FROM {table_name}.delete_files"  # noqa: S608
        ).collect()
        assert len(delete_files) == 1
        assert delete_files[0].content == 1
        assert delete_files[0].p == "a"
        assert delete_files[0].record_count == 1

        all_live_files = spark.sql(f"SELECT content FROM {table_name}.files").collect()  # noqa: S608
        assert sorted(row.content for row in all_live_files) == [0, 0, 0, 1]

        # all_data_files, all_delete_files, all_files
        assert spark.sql(f"SELECT count(*) FROM {table_name}.all_data_files").first()[0] >= 3  # noqa: S608
        assert spark.sql(f"SELECT count(*) FROM {table_name}.all_delete_files").first()[0] == 1  # noqa: S608
        assert spark.sql(f"SELECT count(*) FROM {table_name}.all_files").first()[0] >= 4  # noqa: S608

        # entries and all_entries
        entries = spark.sql(
            f"""
            SELECT status, snapshot_id, data_file.content AS content, data_file.spec_id AS spec_id
            FROM {table_name}.entries
            """  # noqa: S608
        ).collect()
        assert len(entries) == 4
        assert all(row.spec_id == 0 for row in entries)
        assert sorted(row.content for row in entries) == [0, 0, 0, 1]
        assert spark.sql(f"SELECT count(*) FROM {table_name}.all_entries").first()[0] >= 4  # noqa: S608

        # all_manifests includes reference_snapshot_id for all 3 snapshots
        all_manifests = spark.sql(
            f"SELECT DISTINCT reference_snapshot_id FROM {table_name}.all_manifests ORDER BY reference_snapshot_id"  # noqa: S608
        ).collect()
        assert {row.reference_snapshot_id for row in all_manifests} == {snap1_id, snap2_id, snap3_id}

        # partitions reflects data + position delete counts
        partitions = spark.sql(
            f"""
            SELECT partition.p AS p, spec_id, record_count, file_count,
                   position_delete_record_count, position_delete_file_count,
                   equality_delete_record_count, equality_delete_file_count,
                   last_updated_snapshot_id
            FROM {table_name}.partitions
            ORDER BY p
            """  # noqa: S608
        ).collect()
        assert len(partitions) == 2
        part_a, part_b = partitions
        assert (part_a.p, part_a.spec_id, part_a.record_count, part_a.file_count) == ("a", 0, 2, 1)
        assert (part_a.position_delete_record_count, part_a.position_delete_file_count) == (1, 1)
        assert (part_a.equality_delete_record_count, part_a.equality_delete_file_count) == (0, 0)
        assert part_a.last_updated_snapshot_id == snap2_id
        assert (part_b.p, part_b.spec_id, part_b.record_count, part_b.file_count) == ("b", 0, 2, 2)
        assert (part_b.position_delete_record_count, part_b.position_delete_file_count) == (0, 0)
        assert part_b.last_updated_snapshot_id == snap3_id

        # position_deletes reads actual deleted (file_path, pos) rows
        pos_deletes = spark.sql(
            f"""
            SELECT file_path, pos, row, partition.p AS p, spec_id, delete_file_path
            FROM {table_name}.position_deletes
            """  # noqa: S608
        ).collect()
        assert len(pos_deletes) == 1
        assert pos_deletes[0].row is None
        assert pos_deletes[0].p == "a"
        assert pos_deletes[0].spec_id == 0
        assert pos_deletes[0].pos == 0
        assert pos_deletes[0].delete_file_path == delete_files[0].file_path
        assert pos_deletes[0].file_path.endswith(".parquet")

        # Time travel: VERSION AS OF <snap1_id> across all snapshot-scoped metadata tables
        assert spark.sql(f"SELECT count(*) FROM {table_name}.files VERSION AS OF {snap1_id}").first()[0] == 2  # noqa: S608
        assert spark.sql(f"SELECT count(*) FROM {table_name}.data_files VERSION AS OF {snap1_id}").first()[0] == 2  # noqa: S608
        assert spark.sql(f"SELECT count(*) FROM {table_name}.delete_files VERSION AS OF {snap1_id}").first()[0] == 0  # noqa: S608
        assert spark.sql(f"SELECT count(*) FROM {table_name}.entries VERSION AS OF {snap1_id}").first()[0] == 2  # noqa: S608
        assert spark.sql(f"SELECT count(*) FROM {table_name}.manifests VERSION AS OF {snap1_id}").first()[0] == 1  # noqa: S608
        assert (
            spark.sql(f"SELECT count(*) FROM {table_name}.position_deletes VERSION AS OF {snap1_id}").first()[0] == 0  # noqa: S608
        )
        tt_parts = spark.sql(
            f"""
            SELECT partition.p AS p, record_count, position_delete_file_count
            FROM {table_name}.partitions VERSION AS OF {snap1_id}
            ORDER BY p
            """  # noqa: S608
        ).collect()
        assert [(r.p, r.record_count, r.position_delete_file_count) for r in tt_parts] == [
            ("a", 2, 0),
            ("b", 1, 0),
        ]

        # Time travel: VERSION AS OF '<tag>'
        assert spark.sql(f"SELECT count(*) FROM {table_name}.files VERSION AS OF 'tag_s1'").first()[0] == 2  # noqa: S608

        # Time travel: TIMESTAMP AS OF at snap1's made_current_at (from history / snapshot-log)
        history = spark.sql(
            f"SELECT made_current_at FROM {table_name}.history ORDER BY made_current_at, snapshot_id"  # noqa: S608
        ).collect()
        snap1_ts = history[0].made_current_at.strftime("%Y-%m-%d %H:%M:%S.%f")
        assert (
            spark.sql(f"SELECT count(*) FROM {table_name}.files TIMESTAMP AS OF '{snap1_ts}'").first()[0] == 2  # noqa: S608
        )
        assert (
            spark.sql(f"SELECT count(*) FROM {table_name}.delete_files TIMESTAMP AS OF '{snap1_ts}'").first()[0] == 0  # noqa: S608
        )
        assert (
            spark.sql(f"SELECT count(*) FROM {table_name}.manifests TIMESTAMP AS OF '{snap1_ts}'").first()[0] == 1  # noqa: S608
        )

        # Time travel is rejected on all-snapshots and table-level metadata tables
        for relation in ["all_files", "all_data_files", "all_delete_files", "all_manifests", "all_entries"]:
            with pytest.raises(
                Exception,
                match=rf"time travel is not supported for lake relation '{relation}'",
            ):
                spark.sql(f"SELECT * FROM {table_name}.{relation} VERSION AS OF {snap1_id}").collect()  # noqa: S608
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_iceberg_unpartitioned_partitions_and_v3_position_deletes(spark, tmp_path):
    table_name = "iceberg_v3_unpart_meta_test"
    table_location = tmp_path.joinpath(table_name).as_uri()

    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (id BIGINT NOT NULL, val STRING)
            USING ICEBERG
            LOCATION '{escape_sql_string_literal(table_location)}'
            TBLPROPERTIES (
                'format-version' = '3',
                'write.delete.mode' = 'merge-on-read'
            )
            """
        )

        # Empty unpartitioned table: partitions has 0 rows and omits partition/spec_id
        empty_parts = spark.table(f"{table_name}.partitions")
        assert empty_parts.collect() == []
        assert "partition" not in empty_parts.schema.names
        assert "spec_id" not in empty_parts.schema.names

        # V3 position_deletes includes content_offset and content_size_in_bytes
        empty_pd = spark.table(f"{table_name}.position_deletes")
        assert empty_pd.collect() == []
        assert "partition" not in empty_pd.schema.names
        row = empty_pd.schema["row"]
        assert row.nullable
        assert not row.dataType["id"].nullable
        assert row.dataType["val"].nullable
        assert "content_offset" in empty_pd.schema.names
        assert "content_size_in_bytes" in empty_pd.schema.names

        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a'), (2, 'b'), (3, 'c')")  # noqa: S608
        spark.sql(f"DELETE FROM {table_name} WHERE id = 2")  # noqa: S608

        parts = spark.sql(
            f"SELECT record_count, file_count, position_delete_record_count, position_delete_file_count FROM {table_name}.partitions"  # noqa: S608
        ).collect()
        assert len(parts) == 1
        assert (
            parts[0].record_count,
            parts[0].file_count,
            parts[0].position_delete_record_count,
            parts[0].position_delete_file_count,
        ) == (3, 1, 1, 1)

        pos_deletes = spark.sql(
            f"SELECT file_path, pos, row, spec_id, delete_file_path, content_offset, content_size_in_bytes FROM {table_name}.position_deletes"  # noqa: S608
        ).collect()
        assert len(pos_deletes) == 1
        assert pos_deletes[0].pos == 1
        assert pos_deletes[0].row is None
        assert pos_deletes[0].spec_id == 0
        assert pos_deletes[0].delete_file_path.endswith(".puffin")
        assert pos_deletes[0].content_offset is not None
        assert pos_deletes[0].content_size_in_bytes is not None
        assert pos_deletes[0].content_size_in_bytes > 0
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
