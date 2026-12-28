# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: S608

import csv
import json
import shutil
from pathlib import Path

import pytest
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from pysail.testing._dev.spark.steps.iceberg import _metadata_files as _ordered_metadata_files
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.iceberg.utils import _local_file_path


def _execute_copy_plan(file_list_location: str) -> list[tuple[str, str]]:
    file_list_path = _local_file_path(file_list_location)
    pairs = []
    with file_list_path.open("r", encoding="utf-8", newline="") as handle:
        for row in csv.reader(handle):
            if not row:
                continue
            source, target = row
            src_path = _local_file_path(source)
            dst_path = _local_file_path(target)
            dst_path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src_path, dst_path)
            pairs.append((source, target))
    return pairs


def _metadata_files(table_path: Path) -> list[Path]:
    return _ordered_metadata_files(table_path / "metadata")


@pytest.mark.parametrize("custom_metadata", [False, True])
def test_rewrite_table_path_full_copy_and_register(spark, tmp_path, custom_metadata):
    src_name = "rtp_src_full"
    dst_name = "rtp_dst_full"
    src_path = tmp_path / "src_warehouse" / src_name
    dst_path = tmp_path / "dst_warehouse" / dst_name
    staging_path = tmp_path / "staging full dir"

    src_uri = src_path.as_uri()
    dst_uri = dst_path.as_uri()
    staging_uri = staging_path.as_uri()

    spark.sql(
        f"""
        CREATE TABLE {src_name} (id BIGINT, p STRING)
        USING iceberg
        PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(src_uri)}'
        """
    )
    try:
        if custom_metadata:
            directory = (src_path / "meta%20files").as_uri()
            spark.sql(f"ALTER TABLE {src_name} SET TBLPROPERTIES ('write.metadata.path'='{directory}')")
        spark.sql(f"INSERT INTO {src_name} VALUES (1, 'a'), (2, 'b')")
        spark.sql(f"INSERT INTO {src_name} VALUES (3, 'a'), (4, 'c')")

        df = spark.sql(
            f"""
            CALL system.rewrite_table_path(
                table => '{src_name}',
                source_prefix => '{escape_sql_string_literal(src_uri)}',
                target_prefix => '{escape_sql_string_literal(dst_uri)}',
                staging_location => '{escape_sql_string_literal(staging_uri)}'
            )
            """
        )
        assert df.schema == StructType(
            [
                StructField("latest_version", StringType(), True),
                StructField("file_list_location", StringType(), True),
                StructField("rewritten_manifest_file_paths_count", IntegerType(), True),
                StructField("rewritten_delete_file_paths_count", IntegerType(), True),
            ]
        )
        row = df.first()
        assert row is not None
        latest_meta = _metadata_files(src_path)[-1]
        assert row.latest_version == latest_meta.name
        assert row.file_list_location == f"{staging_uri}/file-list"
        assert row.rewritten_manifest_file_paths_count >= 2
        assert row.rewritten_delete_file_paths_count == 0

        pairs = _execute_copy_plan(row.file_list_location)
        assert len(pairs) > 0
        if custom_metadata:
            assert list((dst_path / "meta%20files").glob("manifest-*.avro"))

        target_meta = dst_path / "metadata" / row.latest_version
        assert target_meta.exists()
        target_meta_json = json.loads(target_meta.read_text(encoding="utf-8"))
        assert target_meta_json["location"].rstrip("/") == dst_uri.rstrip("/")
        for snap in target_meta_json["snapshots"]:
            assert snap["manifest-list"].startswith(dst_uri)

        spark.sql(
            f"""
            CALL system.register_table(
                table => '{dst_name}',
                metadata_file => '{escape_sql_string_literal(target_meta.as_uri())}'
            )
            """
        )
        rows = sorted(spark.sql(f"SELECT id, p FROM {dst_name}").collect())
        assert [(r.id, r.p) for r in rows] == [(1, "a"), (2, "b"), (3, "a"), (4, "c")]
        assert spark.table(f"{dst_name}.snapshots").count() == 2
        for file_row in spark.table(f"{dst_name}.files").collect():
            assert file_row.file_path.startswith(dst_uri)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {dst_name}")
        spark.sql(f"DROP TABLE IF EXISTS {src_name}")


def test_rewrite_table_path_default_staging_and_no_file_list(spark, tmp_path):
    name = "rtp_default_staging"
    src_path = tmp_path / "src_default" / name
    dst_path = tmp_path / "dst_default" / name
    src_uri = src_path.as_uri()
    dst_uri = dst_path.as_uri()

    spark.sql(
        f"""
        CREATE TABLE {name} (id BIGINT)
        USING iceberg
        LOCATION '{escape_sql_string_literal(src_uri)}'
        """
    )
    try:
        spark.sql(f"INSERT INTO {name} VALUES (10)")

        row_default = spark.sql(
            f"""
            CALL system.rewrite_table_path(
                table => '{name}',
                source_prefix => '{escape_sql_string_literal(src_uri)}',
                target_prefix => '{escape_sql_string_literal(dst_uri)}'
            )
            """
        ).first()
        assert row_default is not None
        assert "copy-table-staging-" in row_default.file_list_location
        assert _local_file_path(row_default.file_list_location).exists()

        staging_no_list = (tmp_path / "staging_no_list").as_uri()
        row_no_list = spark.sql(
            f"""
            CALL system.rewrite_table_path(
                table => '{name}',
                source_prefix => '{escape_sql_string_literal(src_uri)}',
                target_prefix => '{escape_sql_string_literal(dst_uri)}',
                staging_location => '{escape_sql_string_literal(staging_no_list)}',
                create_file_list => false
            )
            """
        ).first()
        assert row_no_list is not None
        assert row_no_list.file_list_location == "N/A"
        assert not (tmp_path / "staging_no_list" / "file-list").exists()
        assert (tmp_path / "staging_no_list" / "metadata" / row_no_list.latest_version).exists()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_rewrite_table_path_incremental_start_and_end_version(spark, tmp_path):
    src_name = "rtp_src_inc"
    dst_name = "rtp_dst_inc"
    src_path = tmp_path / "src_inc" / src_name
    dst_path = tmp_path / "dst_inc_longer_target_prefix" / dst_name
    src_uri = src_path.as_uri()
    dst_uri = dst_path.as_uri()

    spark.sql(
        f"""
        CREATE TABLE {src_name} (id BIGINT)
        USING iceberg
        LOCATION '{escape_sql_string_literal(src_uri)}'
        """
    )
    try:
        spark.sql(f"INSERT INTO {src_name} VALUES (1)")
        v1_meta = _metadata_files(src_path)[-1].name

        spark.sql(f"INSERT INTO {src_name} VALUES (2)")
        v2_meta = _metadata_files(src_path)[-1].name

        spark.sql(f"INSERT INTO {src_name} VALUES (3)")
        v3_meta = _metadata_files(src_path)[-1].name

        # Step 1: full rewrite up to v2
        stage1 = (tmp_path / "stage_inc_1").as_uri()
        r1 = spark.sql(
            f"""
            CALL system.rewrite_table_path(
                table => '{src_name}',
                source_prefix => '{escape_sql_string_literal(src_uri)}',
                target_prefix => '{escape_sql_string_literal(dst_uri)}',
                end_version => '{v2_meta}',
                staging_location => '{escape_sql_string_literal(stage1)}'
            )
            """
        ).first()
        assert r1 is not None
        assert r1.latest_version == v2_meta
        pairs1 = _execute_copy_plan(r1.file_list_location)
        data_files_1 = {dst for _, dst in pairs1 if dst.endswith(".parquet")}
        assert len(data_files_1) == 2

        # Step 2: incremental rewrite from v2 to v3
        stage2 = (tmp_path / "stage_inc_2").as_uri()
        r2 = spark.sql(
            f"""
            CALL system.rewrite_table_path(
                table => '{src_name}',
                source_prefix => '{escape_sql_string_literal(src_uri)}',
                target_prefix => '{escape_sql_string_literal(dst_uri)}',
                start_version => '{v2_meta}',
                end_version => '{v3_meta}',
                staging_location => '{escape_sql_string_literal(stage2)}'
            )
            """
        ).first()
        assert r2 is not None
        assert r2.latest_version == v3_meta
        assert r2.rewritten_manifest_file_paths_count == 1
        pairs2 = _execute_copy_plan(r2.file_list_location)
        data_files_2 = {dst for _, dst in pairs2 if dst.endswith(".parquet")}
        assert len(data_files_2) == 1
        assert data_files_2.isdisjoint(data_files_1)
        assert all(v1_meta not in dst and v2_meta not in dst for _, dst in pairs2)

        # Register v3 at target and verify all 3 snapshots' data is readable
        target_v3 = dst_path / "metadata" / v3_meta
        spark.sql(
            f"""
            CALL system.register_table(
                table => '{dst_name}',
                metadata_file => '{escape_sql_string_literal(target_v3.as_uri())}'
            )
            """
        )
        rows = sorted(r.id for r in spark.sql(f"SELECT id FROM {dst_name}").collect())
        assert rows == [1, 2, 3]
        for manifest in spark.table(f"{dst_name}.manifests").collect():
            assert manifest.length == _local_file_path(manifest.path).stat().st_size
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {dst_name}")
        spark.sql(f"DROP TABLE IF EXISTS {src_name}")


@pytest.mark.parametrize(("format_version", "delete_count"), [(2, 1), (3, 1), (2, 17)])
def test_rewrite_table_path_with_position_deletes(spark, tmp_path, format_version, delete_count):
    src_name = f"rtp_src_del_v{format_version}"
    dst_name = f"rtp_dst_del_v{format_version}"
    src_path = tmp_path / f"src_del_v{format_version}" / src_name
    dst_path = tmp_path / f"dst_del_v{format_version}" / dst_name
    staging_path = tmp_path / f"staging_del_v{format_version}"

    src_uri = src_path.as_uri()
    dst_uri = dst_path.as_uri()
    staging_uri = staging_path.as_uri()

    spark.sql(
        f"""
        CREATE TABLE {src_name} (id BIGINT, val STRING)
        USING iceberg
        LOCATION '{escape_sql_string_literal(src_uri)}'
        TBLPROPERTIES (
            'format-version' = '{format_version}',
            'write.delete.mode' = 'merge-on-read'
        )
        """
    )
    try:
        # Keep two live rows and generate a separate delete manifest per commit.
        deleted_ids = [2, *range(4, delete_count + 3)]
        deleted_rows = ", ".join(f"({i}, 'b')" for i in deleted_ids)
        spark.sql(f"INSERT INTO {src_name} VALUES (1, 'a'), {deleted_rows}, (3, 'c')")
        for i in deleted_ids:
            spark.sql(f"DELETE FROM {src_name} WHERE id = {i}")

        row = spark.sql(
            f"""
            CALL system.rewrite_table_path(
                table => '{src_name}',
                source_prefix => '{escape_sql_string_literal(src_uri)}',
                target_prefix => '{escape_sql_string_literal(dst_uri)}',
                staging_location => '{escape_sql_string_literal(staging_uri)}'
            )
            """
        ).first()
        assert row is not None
        assert row.rewritten_delete_file_paths_count == delete_count
        assert row.rewritten_manifest_file_paths_count >= delete_count + 1

        _execute_copy_plan(row.file_list_location)
        target_meta = dst_path / "metadata" / row.latest_version
        spark.sql(
            f"""
            CALL system.register_table(
                table => '{dst_name}',
                metadata_file => '{escape_sql_string_literal(target_meta.as_uri())}'
            )
            """
        )
        rows = sorted((r.id, r.val) for r in spark.sql(f"SELECT id, val FROM {dst_name}").collect())
        assert rows == [(1, "a"), (3, "c")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {dst_name}")
        spark.sql(f"DROP TABLE IF EXISTS {src_name}")


def test_rewrite_table_path_relative_metadata_and_escaped_partition_deletes(spark, tmp_path):
    src_name = "rtp_src_rel_del"
    dst_name = "rtp_dst_rel_del"
    src_path = tmp_path / "src_rel_del" / src_name
    dst_path = tmp_path / "dst_rel_del" / dst_name
    src_uri = src_path.as_uri()
    dst_uri = dst_path.as_uri()

    spark.sql(
        f"""
        CREATE TABLE {src_name} (id BIGINT, p STRING)
        USING iceberg
        PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(src_uri)}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.metadata.path' = 'meta%20files'
        )
        """
    )
    try:
        spark.sql(f"INSERT INTO {src_name} VALUES (1, 'a b'), (2, 'a b'), (3, 'c d')")
        spark.sql(f"DELETE FROM {src_name} WHERE id = 2")

        row = spark.sql(
            f"""
            CALL system.rewrite_table_path(
                table => '{src_name}',
                source_prefix => '{escape_sql_string_literal(src_uri)}',
                target_prefix => '{escape_sql_string_literal(dst_uri)}'
            )
            """
        ).first()
        assert row is not None
        assert row.rewritten_delete_file_paths_count == 1

        _execute_copy_plan(row.file_list_location)
        target_meta = dst_path / "metadata" / row.latest_version
        target_meta_json = json.loads(target_meta.read_text(encoding="utf-8"))
        assert target_meta_json["properties"]["write.metadata.path"] == "meta%20files"

        spark.sql(
            f"""
            CALL system.register_table(
                table => '{dst_name}',
                metadata_file => '{escape_sql_string_literal(target_meta.as_uri())}'
            )
            """
        )
        rows = sorted((r.id, r.p) for r in spark.sql(f"SELECT id, p FROM {dst_name}").collect())
        assert rows == [(1, "a b"), (3, "c d")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {dst_name}")
        spark.sql(f"DROP TABLE IF EXISTS {src_name}")


def test_rewrite_table_path_with_statistics(spark, tmp_path):
    name = "rtp_stats"
    src_path = tmp_path / "src_stats" / name
    dst_path = tmp_path / "dst_stats" / name
    staging_path = tmp_path / "staging_stats"
    src_uri = src_path.as_uri()
    dst_uri = dst_path.as_uri()
    staging_uri = staging_path.as_uri()

    spark.sql(
        f"""
        CREATE TABLE {name} (id BIGINT, p INT)
        USING iceberg
        PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(src_uri)}'
        """
    )
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 10), (2, 20)")
        table_stat_1 = spark.sql(f"CALL system.compute_table_stats('{name}')").first().statistics_file
        table_stat_2 = spark.sql(f"CALL system.compute_table_stats('{name}')").first().statistics_file
        part_stat = spark.sql(f"CALL system.compute_partition_stats('{name}')").first().partition_statistics_file

        row = spark.sql(
            f"""
            CALL system.rewrite_table_path(
                table => '{name}',
                source_prefix => '{escape_sql_string_literal(src_uri)}',
                target_prefix => '{escape_sql_string_literal(dst_uri)}',
                staging_location => '{escape_sql_string_literal(staging_uri)}'
            )
            """
        ).first()
        assert row is not None
        pairs = _execute_copy_plan(row.file_list_location)
        sources = {src for src, _ in pairs}
        assert table_stat_1 in sources
        assert table_stat_2 in sources
        assert part_stat in sources

        target_meta = json.loads((dst_path / "metadata" / row.latest_version).read_text(encoding="utf-8"))
        assert all(s["statistics-path"].startswith(dst_uri) for s in target_meta["statistics"])
        assert all(s["statistics-path"].startswith(dst_uri) for s in target_meta["partition-statistics"])
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_rewrite_table_path_validation_errors(spark, tmp_path):
    name = "rtp_validation"
    src_path = tmp_path / "src_val" / name
    src_uri = src_path.as_uri()
    dst_uri = (tmp_path / "dst_val" / name).as_uri()

    spark.sql(
        f"""
        CREATE TABLE {name} (id BIGINT)
        USING iceberg
        LOCATION '{escape_sql_string_literal(src_uri)}'
        """
    )
    staging_symlink = tmp_path / "staging_symlink"
    staging_symlink.symlink_to(src_path)
    staging_symlink_uri = staging_symlink.as_uri()
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1)")
        v1_meta = _metadata_files(src_path)[-1].name
        spark.sql(f"INSERT INTO {name} VALUES (2)")
        v2_meta = _metadata_files(src_path)[-1].name
        original_meta_text = _metadata_files(src_path)[-1].read_text(encoding="utf-8")

        for call, pattern in [
            (
                f"CALL system.rewrite_table_path('{name}', '', '{escape_sql_string_literal(dst_uri)}')",
                "Source prefix.*cannot be empty",
            ),
            (
                f"CALL system.rewrite_table_path('{name}', '{escape_sql_string_literal(src_uri)}', '')",
                "Target prefix.*cannot be empty",
            ),
            (
                f"CALL system.rewrite_table_path('{name}', '{escape_sql_string_literal(src_uri)}', '{escape_sql_string_literal(src_uri)}')",
                "Source prefix cannot be the same as target prefix",
            ),
            (
                f"CALL system.rewrite_table_path('{name}', '{escape_sql_string_literal(src_uri)}', '{escape_sql_string_literal(src_uri)}/')",
                "Source prefix cannot be the same as target prefix",
            ),
            (
                f"CALL system.rewrite_table_path(table => '{name}', source_prefix => '{escape_sql_string_literal(src_uri)}', target_prefix => '{escape_sql_string_literal(dst_uri)}', start_version => 'missing.metadata.json')",
                "Cannot find provided version file",
            ),
            (
                f"CALL system.rewrite_table_path(table => '{name}', source_prefix => '{escape_sql_string_literal(src_uri)}', target_prefix => '{escape_sql_string_literal(dst_uri)}', end_version => 'missing.metadata.json')",
                "Cannot find provided version file",
            ),
            (
                f"CALL system.rewrite_table_path(table => '{name}', source_prefix => '{escape_sql_string_literal(src_uri)}', target_prefix => '{escape_sql_string_literal(dst_uri)}', start_version => '{v2_meta}', end_version => '{v2_meta}')",
                "must precede end version",
            ),
            (
                f"CALL system.rewrite_table_path(table => '{name}', source_prefix => '{escape_sql_string_literal(src_uri)}', target_prefix => '{escape_sql_string_literal(dst_uri)}', start_version => '{v2_meta}', end_version => '{v1_meta}')",
                "must precede end version",
            ),
            (
                f"CALL system.rewrite_table_path(table => '{name}', source_prefix => '{escape_sql_string_literal(src_uri)}', target_prefix => '{escape_sql_string_literal(dst_uri)}', staging_location => '')",
                "Staging location.*cannot be empty",
            ),
            (
                f"CALL system.rewrite_table_path(table => '{name}', source_prefix => '{escape_sql_string_literal(src_uri)}', target_prefix => '{escape_sql_string_literal(dst_uri)}', staging_location => '{escape_sql_string_literal(src_uri)}')",
                "Staging location cannot be the same as source prefix",
            ),
            (
                f"CALL system.rewrite_table_path(table => '{name}', source_prefix => '{escape_sql_string_literal(src_uri)}', target_prefix => '{escape_sql_string_literal(dst_uri)}', staging_location => '{escape_sql_string_literal(staging_symlink_uri)}')",
                "Staging location cannot be the same as source prefix",
            ),
            (
                f"CALL system.rewrite_table_path('{name}', 'file:///wrong/prefix', '{escape_sql_string_literal(dst_uri)}')",
                "does not start with",
            ),
        ]:
            with pytest.raises(Exception, match=pattern):
                spark.sql(call).collect()
        assert _metadata_files(src_path)[-1].read_text(encoding="utf-8") == original_meta_text
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_rewrite_table_path_incremental_existing_delete_files_not_overcounted(spark, tmp_path):
    src_name = "rtp_src_inc_del"
    dst_name = "rtp_dst_inc_del"
    src_path = tmp_path / "src_inc_del" / src_name
    dst_path = tmp_path / "dst_inc_del" / dst_name
    stage1_path = tmp_path / "stage_inc_del_1"
    stage2_path = tmp_path / "stage_inc_del_2"

    src_uri = src_path.as_uri()
    dst_uri = dst_path.as_uri()
    stage1_uri = stage1_path.as_uri()
    stage2_uri = stage2_path.as_uri()

    spark.sql(
        f"""
        CREATE TABLE {src_name} (id BIGINT, val STRING)
        USING iceberg
        LOCATION '{escape_sql_string_literal(src_uri)}'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.granularity' = 'partition'
        )
        """
    )
    try:
        spark.sql(f"INSERT INTO {src_name} SELECT /*+ COALESCE(1) */ id, concat('v', id) FROM range(1, 7)")
        spark.sql(f"DELETE FROM {src_name} WHERE id = 1")
        v_start = _metadata_files(src_path)[-1].name

        # Full copy up to v_start first.
        row1 = spark.sql(
            f"""
            CALL system.rewrite_table_path(
                table => '{src_name}',
                source_prefix => '{escape_sql_string_literal(src_uri)}',
                target_prefix => '{escape_sql_string_literal(dst_uri)}',
                staging_location => '{escape_sql_string_literal(stage1_uri)}'
            )
            """
        ).first()
        assert row1 is not None
        assert row1.rewritten_delete_file_paths_count == 1
        _execute_copy_plan(row1.file_list_location)

        # Delete another row after v_start and rewrite manifests so the pre-start_version delete file
        # is carried over as Existing in a newly committed delete manifest alongside the new delete file.
        spark.sql(f"DELETE FROM {src_name} WHERE id = 2")
        spark.sql(f"CALL system.rewrite_manifests('{src_name}')").collect()

        row2 = spark.sql(
            f"""
            CALL system.rewrite_table_path(
                table => '{src_name}',
                source_prefix => '{escape_sql_string_literal(src_uri)}',
                target_prefix => '{escape_sql_string_literal(dst_uri)}',
                start_version => '{v_start}',
                staging_location => '{escape_sql_string_literal(stage2_uri)}'
            )
            """
        ).first()
        assert row2 is not None
        # Only the post-start_version delete file should be staged and counted, not the Existing pre-start_version one.
        assert row2.rewritten_delete_file_paths_count == 1
        staged_deletes = list((stage2_path / "data").glob("*.parquet"))
        assert len(staged_deletes) == 1
        _execute_copy_plan(row2.file_list_location)

        target_meta = dst_path / "metadata" / row2.latest_version
        spark.sql(
            f"CALL system.register_table('{dst_name}', '{escape_sql_string_literal(target_meta.as_uri())}')"
        ).collect()
        assert [r.id for r in spark.table(dst_name).orderBy("id").collect()] == [3, 4, 5, 6]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {dst_name}")
        spark.sql(f"DROP TABLE IF EXISTS {src_name}")


@pytest.mark.parametrize("property_updates", [0, 17])
def test_rewrite_table_path_missing_historical_metadata_log_file(spark, tmp_path, property_updates):
    name = "rtp_missing_hist_meta"
    src_path = tmp_path / "src_hist" / name
    dst_path = tmp_path / "dst_hist" / name
    stage_path = tmp_path / "stage_hist"
    src_uri = src_path.as_uri()
    dst_uri = dst_path.as_uri()
    stage_uri = stage_path.as_uri()

    spark.sql(
        f"""
        CREATE TABLE {name} (id BIGINT)
        USING iceberg
        LOCATION '{escape_sql_string_literal(src_uri)}'
        """
    )
    try:
        v0 = _metadata_files(src_path)[-1]
        spark.sql(f"INSERT INTO {name} VALUES (1)")
        v1 = _metadata_files(src_path)[-1]
        spark.sql(f"INSERT INTO {name} VALUES (2)")

        # Include a history longer than one batch of metadata reads.
        for i in range(property_updates):
            spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('revision' = '{i}')")
        versions = _metadata_files(src_path)[2:]

        # Remove the oldest historical metadata JSON file while it is still listed in metadata_log.
        v0.unlink()

        # Matching Apache Iceberg RewriteTablePathSparkAction, full rewrite fails when a referenced
        # metadata_log version file is missing on disk.
        with pytest.raises(Exception, match=r"Version file .* doesn't exist"):
            spark.sql(
                f"""
                CALL system.rewrite_table_path(
                    table => '{name}',
                    source_prefix => '{escape_sql_string_literal(src_uri)}',
                    target_prefix => '{escape_sql_string_literal(dst_uri)}',
                    staging_location => '{escape_sql_string_literal(stage_uri)}'
                )
                """
            ).collect()

        # Missing history must be detected before staging any historical version.
        assert [p.name for p in _metadata_files(stage_path)] == [versions[-1].name]
        assert not (stage_path / "file-list").exists()

        # Incremental rewrite starting at v1 stops before reaching the deleted v0 file and succeeds.
        row = spark.sql(
            f"""
            CALL system.rewrite_table_path(
                table => '{name}',
                source_prefix => '{escape_sql_string_literal(src_uri)}',
                target_prefix => '{escape_sql_string_literal(dst_uri)}',
                start_version => '{v1.name}',
                staging_location => '{escape_sql_string_literal(stage_uri)}'
            )
            """
        ).first()
        assert row is not None
        assert row.latest_version == versions[-1].name
        assert [p.name for p in _metadata_files(stage_path)] == [p.name for p in versions]
        for original in versions:
            staged = stage_path / "metadata" / original.name
            before = json.loads(original.read_text(encoding="utf-8"))
            after = json.loads(staged.read_text(encoding="utf-8"))
            assert after["properties"] == before["properties"]
            assert after["location"].rstrip("/") == dst_uri.rstrip("/")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
