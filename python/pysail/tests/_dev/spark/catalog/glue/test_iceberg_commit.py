# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Iceberg commit tests for Glue catalog tables."""

from __future__ import annotations

import json
import os
import re
import time
import urllib.parse
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING

import boto3
import pytest

from pysail.testing.spark.session import patch_spark_connect_session
from pysail.testing.spark.utils.sql import escape_sql_string_literal

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


UUID_METADATA_FILE_PATTERN = re.compile(
    r"^\d{5}-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\.metadata\.json$"
)


def _glue_parameters(moto_endpoint: str, database: str, table: str) -> dict[str, str]:
    client = _glue_client(moto_endpoint)
    return client.get_table(DatabaseName=database, Name=table)["Table"].get("Parameters", {})


def _glue_client(moto_endpoint: str):
    return boto3.client(
        "glue",
        region_name="us-east-1",
        endpoint_url=moto_endpoint,
    )


def _update_glue_parameters(moto_endpoint: str, database: str, table: str, parameters: dict[str, str]) -> None:
    client = _glue_client(moto_endpoint)
    table_value = client.get_table(DatabaseName=database, Name=table)["Table"]
    table_input = {
        "Name": table_value["Name"],
        "Parameters": parameters,
        "StorageDescriptor": table_value["StorageDescriptor"],
        "PartitionKeys": table_value.get("PartitionKeys", []),
        "TableType": table_value.get("TableType"),
    }
    client.update_table(DatabaseName=database, TableInput={k: v for k, v in table_input.items() if v is not None})


def _metadata_location(moto_endpoint: str, database: str, table: str) -> str:
    properties = _glue_parameters(moto_endpoint, database, table)
    return properties["metadata_location"]


def _metadata_filename(location: str) -> str:
    return PurePosixPath(urllib.parse.urlparse(location).path).name


def _assert_uuid_metadata_location(location: str, expected_version: int | None = None) -> None:
    filename = _metadata_filename(location)
    assert UUID_METADATA_FILE_PATTERN.match(filename), filename
    if expected_version is not None:
        assert filename.startswith(f"{expected_version:05}-"), filename


def _load_metadata_json(location: str) -> dict:
    parsed = urllib.parse.urlparse(location)
    assert parsed.scheme == "file", location
    return json.loads(Path(urllib.parse.unquote(parsed.path)).read_text(encoding="utf-8"))


def _current_schema_field_names(metadata: dict) -> list[str]:
    current_schema_id = metadata["current-schema-id"]
    current_schema = next(schema for schema in metadata["schemas"] if schema["schema-id"] == current_schema_id)
    return [field["name"] for field in current_schema["fields"]]


@pytest.mark.parametrize("second_create", ["CREATE TABLE", "CREATE OR REPLACE TABLE"])
def test_ctas_rejects_an_occupied_location(spark, tmp_path, second_create):
    location = tmp_path.as_uri()
    original = "test_db.original_ctas"
    other = "test_db.other_ctas"
    try:
        spark.sql(f"CREATE TABLE {original} USING iceberg LOCATION '{location}' AS SELECT 1 AS id")
        files = set(tmp_path.rglob("*"))
        with pytest.raises(Exception, match="Iceberg metadata already exists"):
            spark.sql(f"{second_create} {other} USING iceberg LOCATION '{location}' AS SELECT 2 AS id")
        assert not spark.catalog.tableExists(other)
        assert set(tmp_path.rglob("*")) == files
        assert spark.read.format("iceberg").load(location).collect() == [(1,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {other}")
        spark.sql(f"DROP TABLE IF EXISTS {original}")


def test_insert_preserves_glue_catalog_fields(spark, moto_endpoint, tmp_path):
    client = _glue_client(moto_endpoint)
    name = "catalog_fields"
    table = f"test_db.{name}"
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING iceberg LOCATION '{tmp_path.as_uri()}'")
        stored = client.get_table(DatabaseName="test_db", Name=name)["Table"]
        descriptor = stored["StorageDescriptor"]
        descriptor["Parameters"] = {"custom": "value"}
        client.update_table(
            DatabaseName="test_db",
            TableInput={
                "Name": name,
                "TableType": stored["TableType"],
                "Parameters": stored["Parameters"],
                "StorageDescriptor": descriptor,
                "Owner": "analytics",
                "Retention": 30,
            },
        )
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        updated = client.get_table(DatabaseName="test_db", Name=name)["Table"]
        assert updated["Parameters"]["previous_metadata_location"] == stored["Parameters"]["metadata_location"]
        assert updated["Owner"] == "analytics"
        assert updated["Retention"] == 30
        assert updated["StorageDescriptor"]["Parameters"] == {"custom": "value"}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_list_tables_keeps_entries_with_unreadable_metadata(spark, moto_endpoint, tmp_path):
    database = "glue_listing_db"
    spark.sql(f"CREATE DATABASE {database}")
    try:
        for table in ["healthy", "unreadable"]:
            location = (tmp_path / table).as_uri()
            spark.sql(f"CREATE TABLE {database}.{table} (id INT) USING iceberg LOCATION '{location}' COMMENT '{table}'")
        params = _glue_parameters(moto_endpoint, database, "unreadable")
        params["metadata_location"] = (tmp_path / "missing.metadata.json").as_uri()
        _update_glue_parameters(moto_endpoint, database, "unreadable", params)

        rows = {t.name: t for t in spark.catalog.listTables(database)}
        assert rows["healthy"].description == "healthy"
        assert rows["unreadable"].description is None
        assert rows["unreadable"].tableType is None
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


@pytest.mark.parametrize("mode", ["append", "error", "ignore"])
@pytest.mark.parametrize("merge", [False, True])
def test_glue_staged_create_validates_schema_options(spark, tmp_path, mode, merge):
    table = "test_db.invalid_schema_options"
    try:
        writer = spark.range(1).write.format("iceberg").mode(mode).option("path", tmp_path.as_uri())
        message = "Cannot set both" if merge else "overwriteSchema option can only be used with overwrite mode"
        with pytest.raises(Exception, match=message):
            writer.option("overwriteSchema", True).option("mergeSchema", merge).saveAsTable(table)
        assert not spark.catalog.tableExists(table)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("supplied_key", ["metadata_location", "metadata-location", " METADATA-LOCATION "])
def test_glue_create_publishes_materialized_pointer(spark, tmp_path, moto_endpoint, supplied_key):
    table = "test_db.materialized_pointer"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT) USING iceberg LOCATION '{tmp_path.as_uri()}' "
            f"TBLPROPERTIES ('{supplied_key}'='{(tmp_path / 'unused.json').as_uri()}')"
        )
        pointer = _metadata_location(moto_endpoint, "test_db", "materialized_pointer")
        _assert_uuid_metadata_location(pointer, 0)
        assert _current_schema_field_names(_load_metadata_json(pointer)) == ["id"]
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        assert spark.table(table).collect() == [(1,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_glue_detailed_properties_match_spark_projection(spark, tmp_path):
    table = "test_db.detailed_properties"
    setting = "spark.sql.redaction.options.regex"
    previous = spark.conf.get(setting)
    try:
        spark.conf.set(setting, "maskme")
        spark.sql(
            f"CREATE TABLE {table} (id INT) USING iceberg LOCATION '{tmp_path.as_uri()}' "
            "TBLPROPERTIES ('format-version'='3', 'password'='dummy-value', 'custom'='maskme-value')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        expected = {row.key: row.value for row in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
        assert expected["format-version"] == "3"
        assert expected["format"] == "iceberg/parquet"
        assert expected["current-snapshot-id"].isdigit()
        assert [expected[key] for key in ("password", "custom")] == ["*********(redacted)"] * 2
        desc = spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()
        properties = next(row.data_type for row in desc if row.col_name == "Table Properties")
        extended = spark.sql("SHOW TABLE EXTENDED IN test_db LIKE 'detailed_properties'").first().information
        for key, value in expected.items():
            assert f"{key}={value}" in properties
            assert f"{key}={value}" in extended
        assert "dummy-value" not in properties + extended
        assert "maskme-value" not in properties + extended
    finally:
        spark.conf.set(setting, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_glue_iceberg_metadata_scan_option_is_per_read(spark, tmp_path, capsys):
    table = "test_db.scan_option"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT) USING iceberg LOCATION '{tmp_path.as_uri()}' "
            "OPTIONS (metadataAsDataRead 'true')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        spark.table(table).explain()
        assert "IcebergManifestScanExec" not in capsys.readouterr().out
        scan = spark.read.option("metadataAsDataRead", True).table(table)
        scan.explain()
        assert "IcebergManifestScanExec" in capsys.readouterr().out
        assert scan.collect() == [(1,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_glue_uses_java_metadata_pointer_with_conflicting_alias(spark, tmp_path, moto_endpoint):
    table = "test_db.canonical_pointer"
    key = "canonical_pointer"
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING iceberg LOCATION '{tmp_path.as_uri()}'")
        original = _metadata_location(moto_endpoint, "test_db", key)
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        params = _glue_parameters(moto_endpoint, "test_db", key)
        params["metadata-location"] = original
        _update_glue_parameters(moto_endpoint, "test_db", key, params)
        assert spark.table(table).collect() == [(1,)]
        entries = spark.read.format("iceberg").load(f"sail.{table}.entries")
        assert entries.select("status", "data_file.record_count").collect() == [(1, 1)]
        assert spark.sql(f"SELECT record_count FROM {table}.all_files").collect() == [(1,)]
        spark.sql(f"INSERT INTO {table} VALUES (2)")
        assert spark.table(table).orderBy("id").collect() == [(1,), (2,)]
        spark.sql(f"CREATE OR REPLACE TABLE {table} USING iceberg AS SELECT 3 AS id")
        assert spark.table(table).collect() == [(3,)]
        assert _glue_parameters(moto_endpoint, "test_db", key)["metadata-location"] == original
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_table_listing_with_unknown_partition_transform(spark, moto_endpoint, tmp_path):
    table = "test_db.future_transform"
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING iceberg PARTITIONED BY (id) LOCATION '{tmp_path.as_uri()}'")
        params = _glue_parameters(moto_endpoint, "test_db", "future_transform")
        metadata = _load_metadata_json(params["metadata_location"])
        metadata["partition-specs"][0]["fields"][0]["transform"] = "future_transform"
        metadata["properties"]["comment"] = "future transform"
        path = tmp_path / "future.metadata.json"
        path.write_text(json.dumps(metadata))
        params["metadata_location"] = path.as_uri()
        _update_glue_parameters(moto_endpoint, "test_db", "future_transform", params)
        assert spark.catalog.getTable(table).description == "future transform"
        assert next(t.description for t in spark.catalog.listTables("test_db") if t.name == "future_transform") == (
            "future transform"
        )
        assert ("id", "int", None) in spark.sql(f"DESCRIBE TABLE {table}").collect()
        extended = spark.sql("SHOW TABLE EXTENDED IN test_db LIKE 'future_transform'").first()
        assert "id" in extended.information
        with pytest.raises(Exception, match="partition transform"):
            spark.catalog.listColumns(table)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_positional_insert_follows_iceberg_schema_order(spark, moto_endpoint, tmp_path):
    table = "test_db.variant_first"
    try:
        spark.sql(f"CREATE TABLE {table} (v VARIANT, id INT) USING iceberg LOCATION '{tmp_path.as_uri()}'")
        stored = _glue_client(moto_endpoint).get_table(DatabaseName="test_db", Name="variant_first")["Table"]
        assert [c["Type"] for c in stored["StorageDescriptor"]["Columns"]] == ["variant", "int"]
        spark.sql(f"INSERT INTO {table} SELECT parse_json('42'), 7")
        row = spark.sql(f"SELECT to_json(v) AS value, id FROM {table}").first()
        assert (row.value, row.id) == ("42", 7)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_glue_gc_rejects_ambiguous_relative_metadata_pointer(spark, moto_endpoint, tmp_path):
    database, table = "test_db", "ambiguous_path"
    name = f"{database}.{table}"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT) USING iceberg LOCATION '{escape_sql_string_literal(str(tmp_path))}'")
        spark.sql(f"INSERT INTO {name} VALUES (0)")
        spark.sql(f"INSERT OVERWRITE {name} VALUES (1)")
        stale = tmp_path / "metadata" / _metadata_filename(_metadata_location(moto_endpoint, database, table))
        spark.sql(f"INSERT OVERWRITE {name} VALUES (2)")
        properties = _glue_parameters(moto_endpoint, database, table)
        current = tmp_path / "metadata" / _metadata_filename(properties["metadata_location"])
        # The same table UUID appears at both keys, but only the reader's key contains row 2.
        pointer = current.as_posix().lstrip("/")
        shadow = tmp_path / pointer
        shadow.parent.mkdir(parents=True)
        shadow.write_bytes(stale.read_bytes())
        properties["metadata_location"] = pointer
        _update_glue_parameters(moto_endpoint, database, table, properties)
        assert spark.table(name).collect() == [(2,)]
        before = {path: path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()}
        old_time = time.time() - 7 * 24 * 60 * 60
        for path in before:
            os.utime(path, (old_time, old_time))

        clean = f"CALL system.remove_orphan_files('{name}', dry_run => false)"
        expire = f"CALL system.expire_snapshots('{name}', older_than => TIMESTAMP '2099-01-01', retain_last => 1)"
        for statement in (clean, expire):
            with pytest.raises(Exception, match="Ambiguous Iceberg metadata pointer"):
                spark.sql(statement).collect()
            assert {path: path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()} == before
            assert _glue_parameters(moto_endpoint, database, table) == properties
            assert spark.table(name).collect() == [(2,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize(
    ("directory", "other", "protect_alias"),
    [("new metadata", "new%20metadata", False), ("new%20metadata", "new metadata", True)],
)
def test_glue_gc_uses_literal_local_metadata_pointer(spark, moto_endpoint, tmp_path, directory, other, protect_alias):
    database, table = "test_db", "literal_path"
    name = f"{database}.{table}"
    metadata = tmp_path / "metadata" / directory
    try:
        spark.sql(
            f"CREATE TABLE {name} (id INT) USING iceberg LOCATION '{tmp_path.as_uri()}' "
            f"TBLPROPERTIES ('write.metadata.path' = '{metadata.as_uri()}')"
        )
        spark.sql(f"INSERT INTO {name} VALUES (1)")
        stale = metadata / _metadata_filename(_metadata_location(moto_endpoint, database, table))
        spark.sql(f"INSERT OVERWRITE {name} VALUES (2)")
        pointer = _metadata_location(moto_endpoint, database, table)
        current = metadata / _metadata_filename(pointer)
        # The catalog stores literal Hadoop paths. The other spelling contains a
        # stale snapshot with the same UUID and must never be used for cleanup.
        shadow = metadata.parent / other / current.name
        shadow.parent.mkdir()
        shadow.write_bytes(stale.read_bytes())
        old_time = time.time() - 7 * 24 * 60 * 60
        for path in (current, shadow):
            os.utime(path, (old_time, old_time))
        assert spark.table(name).collect() == [(2,)]
        deleted = spark.sql(f"CALL system.remove_orphan_files('{name}', dry_run => false)").collect()
        # Local orphan cleanup also protects the decoded alias of a live key
        # containing percent escapes for readers that interpret it as a URI.
        assert len(deleted) == (0 if protect_alias else 1)
        assert shadow.exists() == protect_alias
        assert current.is_file()
        assert _metadata_location(moto_endpoint, database, table) == pointer
        result = spark.sql(
            f"CALL system.expire_snapshots('{name}', older_than => TIMESTAMP '2099-01-01', retain_last => 1)"
        ).first()
        assert result.deleted_data_files_count == 1
        assert spark.table(name).collect() == [(2,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_glue_gc_does_not_discover_unpublished_metadata(spark, moto_endpoint, tmp_path):
    database, table = "test_db", "staged_pointer"
    name = f"{database}.{table}"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT) USING iceberg LOCATION '{escape_sql_string_literal(str(tmp_path))}'")
        spark.sql(f"INSERT INTO {name} VALUES (1)")
        stale = _metadata_location(moto_endpoint, database, table)
        spark.sql(f"INSERT OVERWRITE {name} VALUES (2)")
        properties = _glue_parameters(moto_endpoint, database, table)
        current = properties["metadata_location"]
        # An unpublished higher version would hide the current snapshot from directory discovery.
        source = tmp_path / "metadata" / _metadata_filename(stale)
        staged = source.with_name("99999-" + source.name.split("-", 1)[1])
        staged.write_bytes(source.read_bytes())
        before = {path: path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()}
        old_time = time.time() - 7 * 24 * 60 * 60
        for path in before:
            os.utime(path, (old_time, old_time))

        properties.pop("table_type")
        properties.pop("classification", None)
        _update_glue_parameters(moto_endpoint, database, table, properties)
        clean = f"CALL system.remove_orphan_files('{name}', dry_run => false)"
        expire = f"CALL system.expire_snapshots('{name}', older_than => TIMESTAMP '2099-01-01', retain_last => 1)"
        for statement in (clean, expire):
            with pytest.raises(Exception, match="pointer-authoritative registrations"):
                spark.sql(statement).collect()
            assert {path: path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()} == before
            assert _glue_parameters(moto_endpoint, database, table) == properties

        properties["table_type"] = "ICEBERG"
        _update_glue_parameters(moto_endpoint, database, table, properties)
        assert [_metadata_filename(row.orphan_file_location) for row in spark.sql(clean).collect()] == [staged.name]
        assert _metadata_location(moto_endpoint, database, table) == current
        assert spark.table(name).collect() == [(2,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_glue_gc_requires_unambiguous_legacy_metadata_locations(spark, moto_endpoint, tmp_path):
    database, table = "test_db", "legacy_pointers"
    name = f"{database}.{table}"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT) USING iceberg LOCATION '{escape_sql_string_literal(str(tmp_path))}'")
        spark.sql(f"INSERT INTO {name} VALUES (1)")
        stale = _metadata_location(moto_endpoint, database, table)
        spark.sql(f"INSERT OVERWRITE {name} VALUES (2)")
        properties = _glue_parameters(moto_endpoint, database, table)
        current = properties.pop("metadata_location")
        properties.update({"METADATA_LOCATION": current, "metadata-location": stale})
        _update_glue_parameters(moto_endpoint, database, table, properties)

        def inventory():
            return {path: path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()}

        before = inventory()
        old_time = time.time() - 7 * 24 * 60 * 60
        for path in before:
            os.utime(path, (old_time, old_time))
        expire = f"CALL system.expire_snapshots('{name}', older_than => TIMESTAMP '2099-01-01', retain_last => 1)"
        for statement in (f"CALL system.remove_orphan_files('{name}', dry_run => true)", expire):
            with pytest.raises(Exception, match="ambiguous Iceberg metadata location"):
                spark.sql(statement).collect()
            assert inventory() == before
            assert _glue_parameters(moto_endpoint, database, table) == properties

        properties["metadata-location"] = current
        _update_glue_parameters(moto_endpoint, database, table, properties)
        assert spark.sql(f"CALL system.remove_orphan_files('{name}', dry_run => true)").collect() == []
        assert spark.sql(expire).first()["deleted_data_files_count"] == 1
        assert _metadata_location(moto_endpoint, database, table) != current
        assert spark.table(name).collect() == [(2,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_expire_snapshots_and_remove_orphan_files_on_glue(spark, moto_endpoint, tmp_path):
    database = "glue_expiration_db"
    name = f"{database}.items"
    spark.sql(f"CREATE DATABASE {database}")
    try:
        spark.sql(f"CREATE TABLE {name} (id INT) USING iceberg LOCATION '{escape_sql_string_literal(str(tmp_path))}'")
        spark.sql(f"INSERT INTO {name} VALUES (1)")
        spark.sql(f"INSERT OVERWRITE {name} VALUES (2)")
        before_location = _metadata_location(moto_endpoint, database, "items")
        result = spark.sql(
            f"CALL system.expire_snapshots('{name}', older_than => TIMESTAMP '2099-01-01', retain_last => 1)"
        ).first()
        assert result["deleted_data_files_count"] == 1
        assert result["deleted_manifest_files_count"] >= 1
        assert result["deleted_manifest_lists_count"] >= 1
        after_location = _metadata_location(moto_endpoint, database, "items")
        assert after_location != before_location
        _assert_uuid_metadata_location(after_location)
        client = _glue_client(moto_endpoint)
        params = client.get_table(DatabaseName=database, Name="items")["Table"]["Parameters"]
        assert params.get("previous_metadata_location") == before_location
        assert [row.id for row in spark.table(name).collect()] == [2]

        # Verify remove_orphan_files (dry_run and delete) on the Glue table.
        orphan = tmp_path / "data" / "orphan.parquet"
        orphan.write_bytes(b"orphan")
        old_time = time.time() - 4 * 24 * 60 * 60
        for path in tmp_path.rglob("*"):
            if path.is_file():
                os.utime(path, (old_time, old_time))

        dry_run_rows = spark.sql(f"CALL system.remove_orphan_files('{name}', dry_run => true)").collect()
        assert [Path(urllib.parse.urlparse(row.orphan_file_location).path) for row in dry_run_rows] == [orphan]
        assert orphan.exists()

        deleted_rows = spark.sql(f"CALL system.remove_orphan_files('{name}', dry_run => false)").collect()
        assert deleted_rows == dry_run_rows
        assert not orphan.exists()
        assert [row.id for row in spark.table(name).collect()] == [2]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


@pytest.mark.parametrize("rows", [0, 3])
def test_append_to_new_glue_table_records_insert_count(spark, moto_endpoint, tmp_path, rows):
    table = "test_db.append_to_new"
    try:
        (
            spark.range(rows)
            .write.format("iceberg")
            .mode("append")
            .option("path", tmp_path.as_uri())
            .option("snapshot-property.spark.insert.num-inserted-rows", "999")
            .saveAsTable(table)
        )
        metadata = _load_metadata_json(_metadata_location(moto_endpoint, "test_db", "append_to_new"))
        (snapshot,) = metadata["snapshots"]
        assert snapshot["summary"]["spark.insert.num-inserted-rows"] == str(rows)
        assert spark.table(table).count() == rows
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_ctas_records_glue_iceberg_metadata_location(
    spark: SparkSession,
    moto_endpoint: str,
    tmp_path: Path,
) -> None:
    database = "glue_iceberg_ctas_db"
    table = "ctas_t"
    table_fqn = f"{database}.{table}"
    location = (tmp_path / "ctas_t").as_uri()

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")
    try:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(
            f"""
            CREATE TABLE {table_fqn}
            USING ICEBERG
            LOCATION '{location}'
            AS SELECT 1 AS id, 'a' AS name
            """
        )

        metadata_location = _metadata_location(moto_endpoint, database, table)
        assert metadata_location.startswith(location)
        _assert_uuid_metadata_location(metadata_location)

        rows = spark.sql(f"SELECT id, name FROM {table_fqn}").collect()
        assert [(row.id, row.name) for row in rows] == [(1, "a")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


def test_insert_advances_glue_iceberg_metadata_location(
    spark: SparkSession,
    moto_endpoint: str,
    tmp_path: Path,
) -> None:
    database = "glue_iceberg_commit_db"
    table = "commit_t"
    table_fqn = f"{database}.{table}"
    location = (tmp_path / "commit_t").as_uri()

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")
    try:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(
            f"""
            CREATE TABLE {table_fqn} (
              id INT,
              name STRING
            )
            USING ICEBERG
            LOCATION '{location}'
            """
        )
        created_location = _metadata_location(moto_endpoint, database, table)
        assert created_location.startswith(location)
        _assert_uuid_metadata_location(created_location, 0)
        created_metadata = _load_metadata_json(created_location)
        assert created_metadata["current-snapshot-id"] == -1
        assert created_metadata["snapshots"] == []
        rows = spark.sql(f"SELECT id, name FROM {table_fqn}").collect()
        assert rows == []

        spark.sql(f"INSERT INTO {table_fqn} VALUES (1, 'a'), (2, 'b')")
        first_location = _metadata_location(moto_endpoint, database, table)
        assert first_location != created_location
        assert first_location.startswith(location)
        _assert_uuid_metadata_location(first_location, 1)
        first_metadata = _load_metadata_json(first_location)
        assert len(first_metadata["metadata-log"]) == 1
        assert first_metadata["metadata-log"][0]["metadata-file"] == created_location

        spark.sql(f"INSERT INTO {table_fqn} VALUES (3, 'c')")
        second_location = _metadata_location(moto_endpoint, database, table)
        assert second_location != first_location
        assert second_location.startswith(location)
        _assert_uuid_metadata_location(second_location, 2)
        second_metadata = _load_metadata_json(second_location)
        assert [entry["metadata-file"] for entry in second_metadata["metadata-log"]] == [
            created_location,
            first_location,
        ]

        rows = spark.sql(f"SELECT id, name FROM {table_fqn} ORDER BY id").collect()
        assert [(row.id, row.name) for row in rows] == [(1, "a"), (2, "b"), (3, "c")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


def test_merge_schema_append_advances_glue_iceberg_metadata_location(
    spark: SparkSession,
    moto_endpoint: str,
    tmp_path: Path,
) -> None:
    database = "glue_iceberg_merge_schema_db"
    table = "merge_schema_t"
    table_fqn = f"{database}.{table}"
    location = (tmp_path / "merge_schema_t").as_uri()

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")
    try:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(
            f"""
            CREATE TABLE {table_fqn} (
              id INT,
              name STRING
            )
            USING ICEBERG
            LOCATION '{location}'
            """
        )
        spark.sql(f"INSERT INTO {table_fqn} VALUES (1, 'a')")
        before_location = _metadata_location(moto_endpoint, database, table)
        _assert_uuid_metadata_location(before_location, 1)

        evolved = spark.createDataFrame([(2, "b", 20)], schema="id INT, name STRING, age INT")
        (evolved.write.format("iceberg").mode("append").option("mergeSchema", "true").saveAsTable(table_fqn))

        after_location = _metadata_location(moto_endpoint, database, table)
        assert after_location != before_location
        assert after_location.startswith(location)
        _assert_uuid_metadata_location(after_location, 2)
        after_metadata = _load_metadata_json(after_location)
        assert after_metadata["metadata-log"][-1]["metadata-file"] == before_location
        assert _current_schema_field_names(after_metadata) == ["id", "name", "age"]

        rows = spark.sql(f"SELECT id, name, age FROM {table_fqn} ORDER BY id").collect()
        assert [(row.id, row.name, row.age) for row in rows] == [(1, "a", None), (2, "b", 20)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


def test_insert_overwrite_advances_glue_iceberg_metadata_location(
    spark: SparkSession,
    moto_endpoint: str,
    tmp_path: Path,
) -> None:
    database = "glue_iceberg_overwrite_db"
    table = "overwrite_t"
    table_fqn = f"{database}.{table}"
    location = (tmp_path / "overwrite_t").as_uri()

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")
    try:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(
            f"""
            CREATE TABLE {table_fqn} (
              id INT,
              name STRING
            )
            USING ICEBERG
            LOCATION '{location}'
            """
        )
        created_location = _metadata_location(moto_endpoint, database, table)
        _assert_uuid_metadata_location(created_location, 0)

        spark.sql(f"INSERT INTO {table_fqn} VALUES (1, 'old'), (2, 'old')")
        before_overwrite_location = _metadata_location(moto_endpoint, database, table)
        _assert_uuid_metadata_location(before_overwrite_location, 1)

        spark.sql(f"INSERT OVERWRITE TABLE {table_fqn} VALUES (3, 'new'), (4, 'new')")
        after_overwrite_location = _metadata_location(moto_endpoint, database, table)
        assert after_overwrite_location != before_overwrite_location
        assert after_overwrite_location.startswith(location)
        _assert_uuid_metadata_location(after_overwrite_location, 2)
        after_metadata = _load_metadata_json(after_overwrite_location)
        assert [entry["metadata-file"] for entry in after_metadata["metadata-log"]] == [
            created_location,
            before_overwrite_location,
        ]
        assert after_metadata["snapshots"][-1]["summary"]["operation"] == "overwrite"

        rows = spark.sql(f"SELECT id, name FROM {table_fqn} ORDER BY id").collect()
        assert [(row.id, row.name) for row in rows] == [(3, "new"), (4, "new")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


def test_create_table_validation_runs_before_glue_iceberg_metadata_materialization(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    database = "glue_iceberg_rejected_create_db"
    table = "bucket_t"
    table_fqn = f"{database}.{table}"
    table_path = tmp_path / table

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")
    try:
        with pytest.raises(Exception, match="BUCKET BY"):
            spark.sql(
                f"""
                CREATE TABLE {table_fqn} (
                  id INT,
                  name STRING
                )
                USING ICEBERG
                LOCATION '{table_path.as_uri()}'
                CLUSTERED BY (id) INTO 4 BUCKETS
                """
            )

        assert not (table_path / "metadata").exists()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


def test_sail_reads_and_appends_glue_iceberg_table_with_jvm_style_marker(
    spark: SparkSession,
    moto_endpoint: str,
    tmp_path: Path,
) -> None:
    database = "glue_iceberg_jvm_marker_db"
    table = "commit_t"
    table_fqn = f"{database}.{table}"
    location = (tmp_path / "jvm_marker").as_uri()

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")
    try:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(
            f"""
            CREATE TABLE {table_fqn} (
              id INT,
              name STRING
            )
            USING ICEBERG
            LOCATION '{location}'
            """
        )
        spark.sql(f"INSERT INTO {table_fqn} VALUES (1, 'a')")
        first_location = _metadata_location(moto_endpoint, database, table)

        parameters = _glue_parameters(moto_endpoint, database, table)
        parameters.pop("table_type", None)
        parameters.pop("classification", None)
        parameters["TABLE_TYPE"] = "ICEBERG"
        _update_glue_parameters(moto_endpoint, database, table, parameters)
        parameters = _glue_parameters(moto_endpoint, database, table)
        assert parameters.get("TABLE_TYPE") == "ICEBERG"
        assert "table_type" not in parameters

        rows = spark.sql(f"SELECT id, name FROM {table_fqn}").collect()
        assert [(row.id, row.name) for row in rows] == [(1, "a")]

        spark.sql(f"INSERT INTO {table_fqn} VALUES (2, 'b')")
        second_location = _metadata_location(moto_endpoint, database, table)
        assert second_location != first_location
        _assert_uuid_metadata_location(second_location)
        second_metadata = _load_metadata_json(second_location)
        assert second_metadata["metadata-log"][-1]["metadata-file"] == first_location

        rows = spark.sql(f"SELECT id, name FROM {table_fqn} ORDER BY id").collect()
        assert [(row.id, row.name) for row in rows] == [(1, "a"), (2, "b")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


def test_glue_rejects_stale_iceberg_metadata_location_update(
    spark: SparkSession,
    moto_endpoint: str,
    tmp_path: Path,
) -> None:
    database = "glue_iceberg_stale_commit_db"
    table = "commit_t"
    table_fqn = f"{database}.{table}"
    location = (tmp_path / "stale_commit").as_uri()

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")
    try:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(
            f"""
            CREATE TABLE {table_fqn} (
              id INT,
              name STRING
            )
            USING ICEBERG
            LOCATION '{location}'
            """
        )
        spark.sql(f"INSERT INTO {table_fqn} VALUES (1, 'a')")
        current_location = _metadata_location(moto_endpoint, database, table)

        with pytest.raises(Exception, match="catalog-managed Iceberg tables"):
            spark.sql(
                f"""
                ALTER TABLE {table_fqn}
                SET TBLPROPERTIES (
                  'metadata-location' = '{current_location}.new',
                  'previous_metadata_location' = '{current_location}.stale'
                )
                """
            )

        assert _metadata_location(moto_endpoint, database, table) == current_location
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


@pytest.mark.parametrize("operation", ["delete", "update", "merge"])
@pytest.mark.parametrize("unpublished_metadata", [False, True])
def test_copy_on_write_advances_glue_metadata_pointer(spark, moto_endpoint, tmp_path, operation, unpublished_metadata):
    database = "glue_iceberg_cow_db"
    table = "cow_t"
    table_fqn = f"{database}.{table}"
    location = (tmp_path / table).as_uri()
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")
    try:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(f"CREATE TABLE {table_fqn} (id INT, value INT) USING iceberg LOCATION '{location}'")
        spark.sql(f"INSERT INTO {table_fqn} VALUES (1, 10), (2, 20)")
        before_location = _metadata_location(moto_endpoint, database, table)
        before = _load_metadata_json(before_location)
        if unpublished_metadata:
            orphan = tmp_path / table / "metadata" / "00002-00000000-0000-0000-0000-000000000000.metadata.json"
            orphan.write_text(json.dumps(before))
        statements = {
            "delete": f"DELETE FROM {table_fqn} WHERE id = 1",
            "update": f"UPDATE {table_fqn} SET value = 100 WHERE id = 1",
            "merge": f"""MERGE INTO {table_fqn} AS t USING (SELECT 1 AS id) AS s ON t.id = s.id
                        WHEN MATCHED THEN UPDATE SET value = 100""",
        }
        spark.sql(statements[operation]).collect()
        after_location = _metadata_location(moto_endpoint, database, table)
        assert after_location != before_location
        _assert_uuid_metadata_location(after_location, 2)
        after = _load_metadata_json(after_location)
        if unpublished_metadata:
            assert orphan.read_text() == json.dumps(before)
            assert after_location != orphan.as_uri()
        assert after["table-uuid"] == before["table-uuid"]
        assert after["metadata-log"][-1]["metadata-file"] == before_location
        assert after["snapshots"][-1]["parent-snapshot-id"] == before["current-snapshot-id"]
        expected = [(2, 20)] if operation == "delete" else [(1, 100), (2, 20)]
        assert [tuple(row) for row in spark.sql(f"SELECT * FROM {table_fqn} ORDER BY id").collect()] == expected
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


@pytest.mark.parametrize("procedure", ["snapshot", "add_files"])
def test_import_protects_external_glue_partition(spark, moto_endpoint, tmp_path, procedure):
    import pyarrow as pa
    import pyarrow.parquet as pq

    source = "snapshot_source"
    external = tmp_path / "external"
    external.mkdir()
    data = external / "part.parquet"
    pq.write_table(pa.table({"id": [1]}), data)
    spark.sql(
        f"CREATE TABLE test_db.{source} (id BIGINT, p STRING) USING parquet PARTITIONED BY (p) "
        f"LOCATION '{(tmp_path / 'source').as_uri()}'"
    )
    try:
        _glue_client(moto_endpoint).create_partition(
            DatabaseName="test_db",
            TableName=source,
            PartitionInput={"Values": ["a"], "StorageDescriptor": {"Location": external.as_uri()}},
        )
        if procedure == "snapshot":
            call = (
                f"CALL system.snapshot('test_db.{source}', 'test_db.snapshot_dest', '{(tmp_path / 'dest').as_uri()}', "
                f"properties => map('write.metadata.path', '{external.as_uri()}'))"
            )
        else:
            selected = tmp_path / "selected"
            selected.mkdir()
            pq.write_table(pa.table({"id": [2]}), selected / "part.parquet")
            _glue_client(moto_endpoint).create_partition(
                DatabaseName="test_db",
                TableName=source,
                PartitionInput={"Values": ["b"], "StorageDescriptor": {"Location": selected.as_uri()}},
            )
            spark.sql(
                "CREATE TABLE test_db.snapshot_dest (id BIGINT, p STRING) USING iceberg PARTITIONED BY (p) "
                f"LOCATION '{(tmp_path / 'dest').as_uri()}' TBLPROPERTIES ('write.metadata.path'='{external.as_uri()}')"
            )
            call = (
                f"CALL system.add_files('test_db.snapshot_dest', 'test_db.{source}', partition_filter => map('p', 'b'))"
            )
        before = set(external.iterdir())
        with pytest.raises(Exception, match="overlap"):
            spark.sql(call).collect()
        assert set(external.iterdir()) == before
        if procedure == "add_files":
            # Registered partitions expose only their direct files.
            metadata = (tmp_path / "source" / "metadata").as_uri()
            spark.sql(f"ALTER TABLE test_db.snapshot_dest SET TBLPROPERTIES ('write.metadata.path'='{metadata}')")
            assert spark.sql(call).first()[0] == 1
            assert spark.table("test_db.snapshot_dest").collect() == [(2, "b")]
    finally:
        spark.sql("DROP TABLE IF EXISTS test_db.snapshot_dest")
        spark.sql(f"DROP TABLE IF EXISTS test_db.{source}")


def test_add_files_uses_registered_glue_partitions(spark, moto_endpoint, tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    database = "test_db"
    source = "glue_import_source"
    target = f"{database}.glue_import_target"
    root = tmp_path / "source"
    unregistered = root / "area=zone" / "p=unregistered"
    unregistered.mkdir(parents=True)
    pq.write_table(pa.table({"id": [99]}), unregistered / "part.parquet")
    spark.sql(
        f"CREATE TABLE {database}.{source} (id BIGINT, area STRING, p STRING) USING parquet PARTITIONED BY (area, p) "
        f"LOCATION '{escape_sql_string_literal(str(root))}'"
    )
    spark.sql(
        f"CREATE TABLE {target} (id BIGINT, area STRING, p STRING) USING iceberg PARTITIONED BY (area, p) "
        f"LOCATION '{escape_sql_string_literal(str(tmp_path / 'target'))}'"
    )
    try:
        call = f"CALL system.add_files('{target}', '{database}.{source}'"
        assert tuple(spark.sql(f"{call})").first()) == (0, 0)
        client = _glue_client(moto_endpoint)
        for value, row_id in [("a", 1), ("b", 2), ("orc", 3)]:
            location = tmp_path / f"part%20{value}"
            location.mkdir()
            descriptor = {"Location": location.as_uri().replace("%2520", "%20")}
            if value != "orc":
                pq.write_table(pa.table({"id": [row_id]}), location / "part.parquet")
            if value == "b":
                descriptor["InputFormat"] = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
            elif value == "orc":
                descriptor["InputFormat"] = "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat"
            client.create_partition(
                DatabaseName=database,
                TableName=source,
                PartitionInput={
                    "Values": ["zone", value],
                    "StorageDescriptor": descriptor,
                },
            )
        with pytest.raises(Exception, match="Unsupported add_files partition format: orc"):
            spark.sql(f"{call})").collect()
        assert spark.table(target).count() == 0
        assert tuple(spark.sql(f"{call}, partition_filter => map('p', 'b'))").first()) == (1, None)
        assert [tuple(row) for row in spark.table(target).collect()] == [(2, "zone", "b")]
        assert tuple(spark.sql(f"{call}, partition_filter => map('p', 'a', 'area', 'zone'))").first()) == (1, None)
        assert [tuple(row) for row in spark.table(target).orderBy("id").collect()] == [
            (1, "zone", "a"),
            (2, "zone", "b"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {target}")
        spark.sql(f"DROP TABLE IF EXISTS {database}.{source}")


def test_stats_procedures(spark, tmp_path, moto_endpoint):
    from pysail.tests._dev.spark.catalog.stats_utils import check_iceberg_stats
    from pysail.tests._dev.spark.iceberg.utils import _local_file_path

    def read_metadata():
        return json.loads(_local_file_path(_metadata_location(moto_endpoint, "test_db", "procedure_stats")).read_text())

    check_iceberg_stats(spark, "test_db.procedure_stats", read_metadata, tmp_path / "stats")


@pytest.mark.parametrize("transform", ["years(dt)", "months(dt)", "days(dt)", "hours(ts)", "bucket(16, id)"])
def test_stats_for_glue_partition_transforms(spark, tmp_path, moto_endpoint, transform):
    import pyarrow.parquet as pq

    from pysail.tests._dev.spark.iceberg.test_iceberg_stats import _blobs
    from pysail.tests._dev.spark.iceberg.utils import _local_file_path

    name = "test_db.transform_stats"
    spark.sql(
        f"CREATE TABLE {name} (id INT, dt DATE, ts TIMESTAMP) USING iceberg PARTITIONED BY ({transform}) "
        f"LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
    )
    try:
        spark.sql(f"""INSERT INTO {name} VALUES
            (1, DATE '2023-03-15', TIMESTAMP '2023-03-15 10:30:00'),
            (2, DATE '2024-06-20', TIMESTAMP '2024-06-20 14:45:00')""")
        stats = spark.sql(f"CALL system.compute_partition_stats('{name}')").first()[0]
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()
        pointer = _metadata_location(moto_endpoint, "test_db", "transform_stats")
        metadata = json.loads(_local_file_path(pointer).read_text())
        expected = {"years": "year", "months": "month", "days": "day", "hours": "hour", "bucket": "bucket[16]"}
        assert metadata["partition-specs"][0]["fields"][0]["transform"] == expected[transform.split("(")[0]]
        assert metadata["partition-statistics"][0]["statistics-path"] == stats
        assert sum(r["data_record_count"] for r in pq.read_table(_local_file_path(stats)).to_pylist()) == 2
        assert _blobs(metadata["statistics"][0])[1][0] == 2
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_snapshot_publication(spark, moto_endpoint, tmp_path):
    from pysail.testing._dev.spark.iceberg import exercise_snapshot_publication

    database = "glue_publication"
    table = f"{database}.items"
    spark.sql(f"CREATE DATABASE {database}")
    try:
        spark.sql(f"CREATE TABLE {table} (id BIGINT) USING iceberg LOCATION '{tmp_path.as_uri()}'")

        def load_table():
            pointer = _metadata_location(moto_endpoint, database, "items")
            return pointer, _load_metadata_json(pointer)

        exercise_snapshot_publication(spark, table, load_table)
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


def test_create_or_replace_table_as_select_glue_iceberg(
    spark: SparkSession,
    moto_endpoint: str,
    tmp_path: Path,
) -> None:
    database = "glue_iceberg_replace_db"
    table = "replace_t"
    table_fqn = f"{database}.{table}"
    location = (tmp_path / "replace_t").as_uri()
    other_location = (tmp_path / "other_t").as_uri()

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")
    try:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")

        # 1. CREATE OR REPLACE TABLE ... AS SELECT on a non-existent table
        spark.sql(
            f"""
            CREATE OR REPLACE TABLE {table_fqn}
            USING ICEBERG
            LOCATION '{location}'
            AS SELECT 1 AS id, 'a' AS name
            """
        )
        first_location = _metadata_location(moto_endpoint, database, table)
        assert first_location.startswith(location)
        _assert_uuid_metadata_location(first_location, 0)
        first_metadata = _load_metadata_json(first_location)
        rows = spark.sql(f"SELECT id, name FROM {table_fqn}").collect()
        assert [(row.id, row.name) for row in rows] == [(1, "a")]

        # 2. CREATE OR REPLACE TABLE ... AS SELECT on an existing table with new schema, partitioning, and properties
        spark.sql(
            f"""
            CREATE OR REPLACE TABLE {table_fqn}
            USING ICEBERG
            PARTITIONED BY (p)
            LOCATION '{location}'
            TBLPROPERTIES ('custom.prop' = 'v2')
            AS SELECT 2 AS id, 'x' AS p, 'b' AS label
            """
        )
        second_params = _glue_parameters(moto_endpoint, database, table)
        second_location = _metadata_location(moto_endpoint, database, table)
        assert second_location != first_location
        _assert_uuid_metadata_location(second_location, 1)
        assert second_params.get("previous_metadata_location") == first_location
        assert "custom.prop" not in second_params
        second_metadata = _load_metadata_json(second_location)
        assert second_metadata["properties"]["custom.prop"] == "v2"
        assert second_metadata["table-uuid"] == first_metadata["table-uuid"]
        assert _current_schema_field_names(second_metadata) == ["id", "p", "label"]
        assert len(second_metadata["snapshots"]) == 2
        assert any(entry["metadata-file"] == first_location for entry in second_metadata["metadata-log"])
        rows = spark.sql(f"SELECT id, p, label FROM {table_fqn}").collect()
        assert [(row.id, row.p, row.label) for row in rows] == [(2, "x", "b")]

        # 3. REPLACE TABLE ... AS SELECT without repeating LOCATION reuses existing table location
        spark.sql(
            f"""
            REPLACE TABLE {table_fqn}
            USING ICEBERG
            AS SELECT 3 AS k
            """
        )
        third_location = _metadata_location(moto_endpoint, database, table)
        assert third_location != second_location
        _assert_uuid_metadata_location(third_location, 2)
        rows = spark.sql(f"SELECT k FROM {table_fqn}").collect()
        assert [(row.k,) for row in rows] == [(3,)]

        # 4. Relocating an existing table during replacement is rejected
        with pytest.raises(Exception, match="relocating"):
            spark.sql(
                f"""
                CREATE OR REPLACE TABLE {table_fqn}
                USING ICEBERG
                LOCATION '{other_location}'
                AS SELECT 4 AS k
                """
            ).collect()

        # 5. REPLACE TABLE on a missing table fails
        with pytest.raises(Exception, match="missing_t"):
            spark.sql(
                f"""
                REPLACE TABLE {database}.missing_t
                USING ICEBERG
                LOCATION '{other_location}'
                AS SELECT 1 AS id
                """
            ).collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


def test_empty_create_or_replace_table_glue_iceberg(
    spark: SparkSession,
    moto_endpoint: str,
    tmp_path: Path,
) -> None:
    database = "glue_iceberg_empty_replace_db"
    table = "empty_replace_t"
    table_fqn = f"{database}.{table}"
    location = (tmp_path / "empty_replace_t").as_uri()

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")
    try:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")

        # 1. CREATE OR REPLACE TABLE (cols) on a non-existent table
        spark.sql(
            f"""
            CREATE OR REPLACE TABLE {table_fqn} (id INT NOT NULL, name STRING)
            USING ICEBERG
            LOCATION '{location}'
            """
        )
        first_location = _metadata_location(moto_endpoint, database, table)
        _assert_uuid_metadata_location(first_location, 0)
        first_metadata = _load_metadata_json(first_location)
        assert first_metadata.get("snapshots", []) == []
        assert spark.sql(f"SELECT id, name FROM {table_fqn}").collect() == []

        spark.sql(f"INSERT INTO {table_fqn} VALUES (1, 'old')")
        assert [(r.id, r.name) for r in spark.sql(f"SELECT id, name FROM {table_fqn}").collect()] == [(1, "old")]

        # 2. CREATE OR REPLACE TABLE (cols) on an existing table without repeating LOCATION
        spark.sql(
            f"""
            CREATE OR REPLACE TABLE {table_fqn} (k BIGINT NOT NULL, p STRING)
            USING ICEBERG
            PARTITIONED BY (p)
            TBLPROPERTIES ('custom.empty' = 'yes')
            """
        )
        replaced_location = _metadata_location(moto_endpoint, database, table)
        _assert_uuid_metadata_location(replaced_location, 2)
        replaced_metadata = _load_metadata_json(replaced_location)
        assert replaced_metadata["table-uuid"] == first_metadata["table-uuid"]
        assert _current_schema_field_names(replaced_metadata) == ["k", "p"]
        assert len(replaced_metadata["snapshots"]) == 1
        assert spark.sql(f"SELECT k, p FROM {table_fqn}").collect() == []

        spark.sql(f"INSERT INTO {table_fqn} VALUES (99, 'new')")
        assert [(r.k, r.p) for r in spark.sql(f"SELECT k, p FROM {table_fqn}").collect()] == [(99, "new")]

        # 3. REPLACE TABLE (cols) on an existing table
        spark.sql(f"REPLACE TABLE {table_fqn} (z INT) USING ICEBERG")
        assert spark.sql(f"SELECT z FROM {table_fqn}").collect() == []

        # 4. REPLACE TABLE (cols) on a missing table fails
        with pytest.raises(Exception, match="missing_empty_t"):
            spark.sql(
                f"""
                REPLACE TABLE {database}.missing_empty_t (id INT)
                USING ICEBERG
                LOCATION '{(tmp_path / "missing_empty_t").as_uri()}'
                """
            ).collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


def test_dynamic_partition_overwrite_glue_catalog(
    spark: SparkSession,
    remote: str,
    moto_endpoint: str,
    tmp_path: Path,
) -> None:
    """Dynamic partition overwrites on Glue catalog preserve untouched partitions across sessions."""
    from pyspark.sql import SparkSession as ConnectSparkSession
    from pyspark.sql import functions as F  # noqa: N812

    writers = 4
    table = "test_db.glue_dyn_ow"
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    spark.sql(
        f"""
        CREATE TABLE {table} (id BIGINT, part STRING)
        USING iceberg
        PARTITIONED BY (part)
        LOCATION '{escape_sql_string_literal(str(tmp_path / "glue_dyn_ow"))}'
        """
    )
    try:
        parts = [f"p{i}" for i in range(writers)]
        for part in parts:
            session = ConnectSparkSession.builder.remote(remote).create()
            patch_spark_connect_session(session)
            try:
                df = session.range(20).withColumn("part", F.lit(part))
                df.writeTo(table).overwritePartitions()
            finally:
                session.stop()

        _assert_uuid_metadata_location(_metadata_location(moto_endpoint, "test_db", "glue_dyn_ow"))
        result = spark.table(table)
        assert result.count() == writers * 20
        observed_parts = sorted(row["part"] for row in result.select("part").distinct().collect())
        assert observed_parts == parts
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("use_path_option", [False, True], ids=["location_property", "path_option_wins"])
def test_write_to_table_property_location_glue_iceberg(
    spark: SparkSession,
    moto_endpoint: str,
    tmp_path: Path,
    *,
    use_path_option: bool,
) -> None:
    """The reserved location sets the Glue Iceberg destination. Other properties remain metadata."""
    table_name = "write_to_prop_loc"
    table = f"test_db.{table_name}"
    location = (tmp_path / table_name).as_uri()
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    try:
        df = spark.createDataFrame([(1, "a"), (2, "b")], "id INT, name STRING")
        empty = df.writeTo(table).using("iceberg").tableProperty("location", "")
        with pytest.raises(Exception, match="table path cannot be empty"):
            empty.create()
        assert not spark.catalog.tableExists(table)
        writer = df.writeTo(table).using("iceberg")
        if use_path_option:
            writer = writer.option("path", location).tableProperty("location", "")
        else:
            writer = writer.tableProperty("location", location)
        writer = writer.tableProperty("path", "annotation")
        writer.tableProperty("custom.owner", "sail").create()

        params = _glue_parameters(moto_endpoint, "test_db", table_name)
        metadata_location = _metadata_location(moto_endpoint, "test_db", table_name)
        metadata = _load_metadata_json(metadata_location)
        assert metadata["location"].rstrip("/") == location
        assert "location" not in metadata["properties"]
        assert metadata["properties"]["custom.owner"] == "sail"
        assert metadata_location.startswith(f"{location}/metadata/"), metadata_location
        assert "custom.owner" not in params
        assert "location" not in params, params
        assert metadata["properties"]["path"] == "annotation"
        assert "path" not in params
        with pytest.raises(Exception, match="table path cannot be empty"):
            empty.replace()
        assert _metadata_location(moto_endpoint, "test_db", table_name) == metadata_location
        assert sorted(spark.table(table).collect()) == [(1, "a"), (2, "b")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_glue_iceberg_table_input_matches_iceberg_java(
    spark: SparkSession,
    moto_endpoint: str,
    tmp_path: Path,
) -> None:
    database = "glue_iceberg_java_parity_db"
    table = "orders"
    table_fqn = f"{database}.{table}"
    db_location = (tmp_path / "db_root").as_uri()
    data_location = (tmp_path / "custom_data").as_uri()
    meta_location = (tmp_path / "custom_meta").as_uri()

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database} LOCATION '{db_location}'")
    try:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(
            f"""
            CREATE TABLE {table_fqn} (
              id BIGINT NOT NULL COMMENT 'primary key',
              note STRING
            )
            USING ICEBERG
            COMMENT 'orders table'
            TBLPROPERTIES (
              'comment' = 'property comment',
              'write.data.path' = '{data_location}',
              'write.metadata.path' = '{meta_location}'
            )
            """
        )

        stored = _glue_client(moto_endpoint).get_table(DatabaseName=database, Name=table)["Table"]
        assert stored.get("TableType") == "EXTERNAL_TABLE"
        assert stored.get("Description") == "orders table"
        assert stored.get("PartitionKeys", []) == []

        params = stored.get("Parameters", {})
        assert params.get("table_type") == "ICEBERG"
        assert "EXTERNAL" not in params
        assert "classification" not in params
        assert "comment" not in params
        assert params["metadata_location"].startswith(f"{meta_location}/")

        sd = stored["StorageDescriptor"]
        assert sd["Location"] == f"{db_location}/{table}"
        assert "InputFormat" not in sd
        assert "OutputFormat" not in sd
        assert "SerdeInfo" not in sd
        assert sd.get("AdditionalLocations") == [data_location, meta_location]

        columns = {col["Name"]: col for col in sd["Columns"]}
        assert columns["id"]["Type"] == "bigint"
        assert columns["id"]["Parameters"]["iceberg.field.id"] == "1"
        assert columns["id"]["Parameters"]["iceberg.field.optional"] == "false"
        assert columns["id"]["Parameters"]["iceberg.field.current"] == "true"
        assert columns["note"]["Type"] == "string"
        assert columns["note"]["Parameters"]["iceberg.field.id"] == "2"
        assert columns["note"]["Parameters"]["iceberg.field.optional"] == "true"
        assert columns["note"]["Parameters"]["iceberg.field.current"] == "true"

        metadata = _load_metadata_json(params["metadata_location"])
        assert metadata["properties"].get("comment") == "orders table"

        registered = f"{database}.registered"
        spark.sql(
            f"CALL system.register_table(table => '{registered}', metadata_file => '{params['metadata_location']}')"
        )
        adopted = _glue_client(moto_endpoint).get_table(DatabaseName=database, Name="registered")["Table"]
        assert adopted["Description"] == "orders table"
        assert adopted["StorageDescriptor"]["AdditionalLocations"] == [data_location, meta_location]
        assert adopted["Parameters"]["metadata_location"] == params["metadata_location"]
        spark.sql(f"DROP TABLE {registered}")

        # Verify path-based adoption when metadata lives under the default table metadata directory.
        default_table = f"{database}.orders_default"
        default_loc = (tmp_path / "default_table").as_uri()
        spark.sql(
            f"""
            CREATE TABLE {default_table} (id BIGINT NOT NULL)
            USING ICEBERG
            LOCATION '{default_loc}'
            COMMENT 'default table'
            TBLPROPERTIES ('write.data.path' = '{data_location}')
            """
        )
        default_meta = _metadata_location(moto_endpoint, database, "orders_default")
        assert default_meta.startswith(f"{default_loc}/metadata/")
        spark.sql(f"CREATE TABLE {registered} USING ICEBERG LOCATION '{default_loc}'")
        adopted_default = _glue_client(moto_endpoint).get_table(DatabaseName=database, Name="registered")["Table"]
        assert adopted_default["Description"] == "default table"
        assert adopted_default["StorageDescriptor"]["AdditionalLocations"] == [data_location]
        assert adopted_default["Parameters"]["metadata_location"] == default_meta
        spark.sql(f"DROP TABLE {registered}")
        spark.sql(f"DROP TABLE {default_table}")

        # External clients can store the location properties only in Iceberg metadata.
        _update_glue_parameters(
            moto_endpoint,
            database,
            table,
            {k: v for k, v in params.items() if k not in {"write.data.path", "write.metadata.path"}},
        )
        spark.sql(f"INSERT INTO {table_fqn} VALUES (1, 'first')")
        client = _glue_client(moto_endpoint)
        assert client.get_table(DatabaseName=database, Name=table)["Table"]["StorageDescriptor"][
            "AdditionalLocations"
        ] == [data_location, meta_location]
        spark.sql(f"ALTER TABLE {table_fqn} UNSET TBLPROPERTIES ('write.data.path')")
        altered = client.get_table(DatabaseName=database, Name=table)["Table"]
        assert altered["StorageDescriptor"]["AdditionalLocations"] == [meta_location]
        assert altered["Parameters"]["metadata_location"].startswith(f"{meta_location}/"), altered["Parameters"][
            "metadata_location"
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


def test_glue_iceberg_failed_ctas_leaves_no_glue_table(
    spark: SparkSession,
    moto_endpoint: str,
    tmp_path: Path,
) -> None:
    database = "glue_iceberg_failed_ctas_db"
    table = "failing_ctas"
    table_fqn = f"{database}.{table}"
    location = (tmp_path / table).as_uri()

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")
    try:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        with pytest.raises(Exception, match="boom"):
            spark.sql(
                f"""
                CREATE TABLE {table_fqn}
                USING ICEBERG
                LOCATION '{location}'
                AS SELECT assert_true(false, 'boom') AS ok
                """
            ).collect()

        assert not spark.catalog.tableExists(table_fqn)
        tables = _glue_client(moto_endpoint).get_tables(DatabaseName=database).get("TableList", [])
        assert all(t["Name"] != table for t in tables)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


def test_glue_iceberg_create_in_missing_database_writes_no_metadata(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    table_path = tmp_path / "missing_db_table"
    with pytest.raises(Exception, match="nonexistent_glue_db_for_cleanup"):
        spark.sql(
            f"""
            CREATE TABLE nonexistent_glue_db_for_cleanup.items (id INT)
            USING ICEBERG
            LOCATION '{table_path.as_uri()}'
            """
        ).collect()

    metadata_files = (
        list((table_path / "metadata").glob("*.metadata.json")) if (table_path / "metadata").exists() else []
    )
    assert metadata_files == []


def test_glue_parquet_schema_evolution_preserves_field_id(spark, moto_endpoint, tmp_path):
    table = "test_db.parquet_field_ids"
    client = _glue_client(moto_endpoint)
    spark.sql(f"CREATE TABLE {table} (id INT) USING parquet LOCATION '{tmp_path.as_uri()}'")
    try:
        stored = client.get_table(DatabaseName="test_db", Name="parquet_field_ids")["Table"]
        stored["StorageDescriptor"]["Columns"][0]["Parameters"] = {"PARQUET:field_id": "17"}
        client.update_table(
            DatabaseName="test_db",
            TableInput={
                key: stored[key]
                for key in ("Name", "StorageDescriptor", "TableType", "Parameters", "PartitionKeys")
                if key in stored
            },
        )
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS (extra INT)")
        columns = client.get_table(DatabaseName="test_db", Name="parquet_field_ids")["Table"]["StorageDescriptor"][
            "Columns"
        ]
        assert columns[0]["Parameters"]["PARQUET:field_id"] == "17"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_glue_iceberg_schema_evolution_column_parameters(spark, moto_endpoint, tmp_path):
    table = "test_db.evolved_columns"
    spark.sql(f"CREATE TABLE {table} (id INT NOT NULL, a STRUCT<x: INT>) USING ICEBERG LOCATION '{tmp_path.as_uri()}'")
    try:
        client = _glue_client(moto_endpoint)
        original = client.get_table(DatabaseName="test_db", Name="evolved_columns")["Table"]
        descriptor = original["StorageDescriptor"]
        descriptor["Columns"][0]["Comment"] = "maintained in Glue"
        original["Parameters"]["external.annotation"] = "preserved"
        client.update_table(
            DatabaseName="test_db",
            TableInput={
                key: original[key]
                for key in ("Name", "StorageDescriptor", "TableType", "Parameters", "PartitionKeys")
                if key in original
            },
        )
        spark.sql(f"ALTER TABLE {table} RENAME COLUMN id TO identifier")
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS (b INT)")
        stored = _glue_client(moto_endpoint).get_table(DatabaseName="test_db", Name="evolved_columns")["Table"]
        metadata = _load_metadata_json(stored["Parameters"]["metadata_location"])
        schema = next(schema for schema in metadata["schemas"] if schema["schema-id"] == metadata["current-schema-id"])
        fields = {f["name"]: f for f in schema["fields"]}
        active = stored["StorageDescriptor"]["Columns"][:-1]
        retired = stored["StorageDescriptor"]["Columns"][-1]
        assert retired == {
            "Name": "id",
            "Type": "int",
            "Comment": "maintained in Glue",
            "Parameters": {
                "iceberg.field.id": "1",
                "iceberg.field.optional": "false",
                "iceberg.field.current": "false",
            },
        }
        assert "Comment" not in active[0]
        assert stored["Parameters"]["external.annotation"] == "preserved"
        assert [col["Name"] for col in active] == list(fields)
        for column in active:
            field = fields[column["Name"]]
            assert column["Parameters"] == {
                "iceberg.field.id": str(field["id"]),
                "iceberg.field.optional": str(not field["required"]).lower(),
                "iceberg.field.current": "true",
            }
        spark.sql(f"CREATE TABLE test_db.registered_evolution USING ICEBERG LOCATION '{tmp_path.as_uri()}'")
        try:
            registered = client.get_table(DatabaseName="test_db", Name="registered_evolution")["Table"]
            history = registered["StorageDescriptor"]["Columns"][-1]
            assert history["Name"] == "id"
            assert history["Parameters"] == retired["Parameters"]
            assert "Comment" not in history
            assert spark.table("test_db.registered_evolution").columns == list(fields)
        finally:
            spark.sql("DROP TABLE IF EXISTS test_db.registered_evolution")
        spark.sql(f"ALTER TABLE {table} ADD COLUMN id BIGINT")
        updated = client.get_table(DatabaseName="test_db", Name="evolved_columns")["Table"]
        (reused,) = [c for c in updated["StorageDescriptor"]["Columns"] if c["Name"] == "id"]
        assert reused["Type"] == "bigint"
        assert reused["Parameters"]["iceberg.field.current"] == "true"
        assert reused["Parameters"]["iceberg.field.id"] != "1"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("setting", ["spark.wap.id", "spark.wap.branch"])
def test_glue_iceberg_ctas_with_wap(spark, moto_endpoint, tmp_path, setting):
    table = "test_db.wap_create"
    spark.conf.set(setting, "audit")
    try:
        create = f"CREATE TABLE {table} USING ICEBERG LOCATION '{tmp_path.as_uri()}' TBLPROPERTIES ('write.wap.enabled'='true')"
        with pytest.raises(Exception, match="boom"):
            spark.sql(
                f"{create} AS SELECT CAST(IF(id=1, raise_error('boom'), id) AS BIGINT) AS v FROM range(3)"
            ).collect()
        assert not spark.catalog.tableExists(table)

        spark.sql(f"{create} AS SELECT 1 AS v")
        metadata = _load_metadata_json(_metadata_location(moto_endpoint, "test_db", "wap_create"))
        assert metadata.get("current-snapshot-id") in (None, -1)
        (snapshot,) = metadata["snapshots"]
        if setting == "spark.wap.id":
            assert snapshot["summary"]["wap.id"] == "audit"
        else:
            assert metadata["refs"]["audit"]["snapshot-id"] == snapshot["snapshot-id"]
    finally:
        spark.conf.unset(setting)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_glue_iceberg_ctas_with_explicit_branch(spark, tmp_path):
    table = "test_db.branch_create"
    writer = spark.range(1).writeTo(table).using("iceberg").option("path", tmp_path.as_uri())
    try:
        with pytest.raises(Exception, match="does not exist"):
            writer.option("branch", "missing").create()
        assert not spark.catalog.tableExists(table)
        writer.option("branch", "main").create()
        assert spark.table(table).collect() == [(0,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    "fault",
    [
        "post_create_lookup",
        "lost_create_response",
        "adopt_ddl",
        "adopt_ctas",
        "deny_get_database",
        "deny_get_tables",
        "deny_create",
        "timeout_update",
        "timeout_replace",
    ],
)
def test_glue_iceberg_registration_outcomes(spark, moto_endpoint, tmp_path, fault):
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    import requests

    from pysail.testing.spark.session import spark_connect_server, spark_session_factory

    name = f"uncertain_{fault}"
    table = f"test_db.{name}"
    creates = []
    original_pointer = None

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            nonlocal original_pointer
            body = self.rfile.read(int(self.headers["Content-Length"]))
            op = self.headers["X-Amz-Target"]
            if op == "AWSGlue.GetDatabase" and fault == "deny_get_database":
                status, payload = 400, b'{"__type":"AccessDeniedException","message":"no GetDatabase permission"}'
            elif op == "AWSGlue.GetTables" and fault == "deny_get_tables":
                status, payload = 400, b'{"__type":"AccessDeniedException","message":"no GetTables permission"}'
            elif op == "AWSGlue.CreateTable" and fault == "deny_create":
                creates.append(400)
                status, payload = 400, b'{"__type":"AccessDeniedException","message":"no CreateTable permission"}'
            elif op == "AWSGlue.UpdateTable" and fault.startswith("timeout_"):
                status, payload = 400, b'{"__type":"OperationTimeoutException","message":"timed out"}'
            elif op == "AWSGlue.GetTable" and fault == "post_create_lookup" and original_pointer:
                status, payload = 400, b'{"__type":"AccessDeniedException","message":"injected lookup failure"}'
            else:
                headers = {k: v for k, v in self.headers.items() if k.lower() not in {"host", "content-length"}}
                if op == "AWSGlue.CreateTable" and fault.startswith("adopt_") and not original_pointer:
                    # The metadata is discoverable by location before the first catalog registration.
                    spark.sql(f"CREATE TABLE {table} USING ICEBERG LOCATION '{tmp_path.as_uri()}'").collect()
                    original_pointer = _metadata_location(moto_endpoint, "test_db", name)
                response = requests.post(moto_endpoint + self.path, data=body, headers=headers, timeout=30)
                status, payload = response.status_code, response.content
                if op == "AWSGlue.CreateTable":
                    creates.append(status)
                    if response.ok:
                        original_pointer = _metadata_location(moto_endpoint, "test_db", name)
                        if fault == "lost_create_response":
                            # A second writer advances the pointer before the first writer can confirm its commit.
                            spark.sql(f"INSERT INTO {table} VALUES (2)").collect()
                            status, payload = 500, b'{"__type":"InternalServiceException","message":"lost response"}'
            self.send_response(status)
            self.send_header("Content-Type", "application/x-amz-json-1.1")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as proxy:
        thread = threading.Thread(target=proxy.serve_forever, daemon=True)
        thread.start()
        endpoint = f"http://127.0.0.1:{proxy.server_port}"
        config = (
            f'[{{name="sail", type="glue", catalog_id="123456789012", region="us-east-1", endpoint_url="{endpoint}"}}]'
        )
        try:
            with (
                spark_connect_server(
                    envs={
                        "SAIL_CATALOG__LIST": config,
                        "AWS_ACCESS_KEY_ID": "testing",
                        "AWS_SECRET_ACCESS_KEY": "testing",
                    }
                ) as server,
                spark_session_factory(server.remote) as sessions,
            ):
                session = sessions.create()
                create = f"CREATE TABLE {table}"
                storage = f"USING ICEBERG LOCATION '{tmp_path.as_uri()}'"
                if fault in {"deny_get_database", "deny_get_tables"}:
                    session.sql(f"{create} {storage} AS SELECT 1 AS id").collect()
                elif fault == "deny_create":
                    with pytest.raises(Exception, match=r"forbidden.*no CreateTable permission"):
                        session.sql(f"{create} (id INT) {storage}").collect()
                    assert creates == [400]
                    assert not spark.catalog.tableExists(table)
                    return
                elif fault.startswith("timeout_"):
                    session.sql(f"{create} (id INT) {storage}").collect()
                    update = (
                        f"INSERT INTO {table} VALUES (1)"
                        if fault == "timeout_update"
                        else f"CREATE OR REPLACE TABLE {table} {storage} AS SELECT 1 AS id"
                    )
                    with pytest.raises(Exception, match="commit state unknown"):
                        session.sql(update).collect()
                elif fault == "adopt_ctas":
                    session.sql(f"CREATE TABLE IF NOT EXISTS {table} {storage} AS SELECT 1 AS id").collect()
                elif fault == "adopt_ddl":
                    with pytest.raises(Exception, match="already exists"):
                        session.sql(f"{create} (id INT) {storage}").collect()
                elif fault == "lost_create_response":
                    session.sql(f"{create} {storage} AS SELECT 1 AS id").collect()
                else:
                    session.sql(f"{create} (id INT) {storage}").collect()
            assert creates == ([400] if fault.startswith("adopt_") else [200])
            assert original_pointer
            assert _load_metadata_json(original_pointer)["table-uuid"]
            expected = {
                "lost_create_response": [(1,), (2,)],
                "adopt_ctas": [(1,)],
                "deny_get_database": [(1,)],
                "deny_get_tables": [(1,)],
            }.get(fault, [])
            assert spark.table(table).orderBy("id").collect() == expected
        finally:
            proxy.shutdown()
            thread.join()
            spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_glue_iceberg_metadata_tables_and_write_metadata_path(spark, moto_endpoint, tmp_path):
    name = "meta_tables_and_path"
    table = f"test_db.{name}"
    location = (tmp_path / "table").as_uri()
    meta_path = (tmp_path / "custom_meta").as_uri()
    try:
        spark.sql(
            f"""
            CREATE TABLE {table} (id INT, val STRING)
            USING iceberg
            LOCATION '{location}'
            TBLPROPERTIES ('write.metadata.path' = '{meta_path}')
            """
        )
        pointer0 = _metadata_location(moto_endpoint, "test_db", name)
        assert pointer0.startswith(f"{meta_path}/"), pointer0

        spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
        pointer1 = _metadata_location(moto_endpoint, "test_db", name)
        assert pointer1.startswith(f"{meta_path}/"), pointer1
        assert pointer1 != pointer0

        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('custom.flag' = 'true')")
        pointer2 = _metadata_location(moto_endpoint, "test_db", name)
        assert pointer2.startswith(f"{meta_path}/"), pointer2
        assert pointer2 != pointer1

        assert not (tmp_path / "table" / "metadata" / "version-hint.text").exists()

        snapshots = spark.sql(f"SELECT manifest_list FROM {table}.snapshots").collect()
        assert len(snapshots) == 1
        assert snapshots[0].manifest_list.startswith(f"{meta_path}/"), snapshots[0].manifest_list
        assert spark.sql(f"SELECT count(*) FROM {table}.history").first()[0] == 1
        assert spark.sql(f"SELECT count(*) FROM {table}.files").first()[0] == 1
        manifests = spark.sql(f"SELECT path FROM {table}.manifests").collect()
        assert len(manifests) == 1
        assert manifests[0].path.startswith(f"{meta_path}/"), manifests[0].path
        assert spark.sql(f"SELECT count(*) FROM {table}.refs").first()[0] >= 1

        # Branch DML fallback and disallowed metadata-table writes on Glue.
        spark.sql(f"ALTER TABLE {table} CREATE BRANCH dev")
        spark.sql(f"INSERT INTO {table}.branch_dev VALUES (3, 'c')")
        assert [r.id for r in spark.sql(f"SELECT id FROM {table} ORDER BY id").collect()] == [1, 2]
        assert [r.id for r in spark.sql(f"SELECT id FROM {table}.branch_dev ORDER BY id").collect()] == [1, 2, 3]
        with pytest.raises(Exception, match="Cannot write to lake relation 'snapshots'"):
            spark.sql(f"INSERT INTO {table}.snapshots VALUES (4, 'd')").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_glue_invalid_table_does_not_redirect_to_branch(spark, moto_endpoint, tmp_path, remote):
    from pysail.testing.spark.session import spark_session_factory

    name = "ambiguous_sales"
    table = f"test_db.{name}"
    client = _glue_client(moto_endpoint)
    spark.sql(f"CREATE DATABASE {name}")
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING iceberg LOCATION '{tmp_path.as_uri()}'")
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        spark.sql(f"ALTER TABLE {table} CREATE BRANCH dev")
        client.create_table(
            DatabaseName=name,
            TableInput={
                "Name": "branch_dev",
                "TableType": "EXTERNAL_TABLE",
                "PartitionKeys": [{"Name": "p", "Type": "invalid_type"}],
            },
        )
        with spark_session_factory(remote) as sessions:
            session = sessions.create()
            session.sql("USE test_db")
            for statement in [
                f"SELECT * FROM {name}.branch_dev",
                f"INSERT INTO {name}.branch_dev VALUES (2)",
                f"DELETE FROM {name}.branch_dev WHERE id = 1",
                f"TRUNCATE TABLE {name}.branch_dev",
            ]:
                with pytest.raises(Exception, match="Invalid Hive type"):
                    session.sql(statement).collect()
        assert spark.table(f"{table}.branch_dev").collect() == [(1,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        spark.sql(f"DROP DATABASE IF EXISTS {name} CASCADE")


@pytest.mark.parametrize("directory", ["meta files", "meta%20files"])
@pytest.mark.parametrize("cleanup", [False, True])
def test_glue_local_metadata_uri(spark, moto_endpoint, tmp_path, directory, cleanup):
    from pyiceberg.table import StaticTable

    name = "local_metadata_uri"
    table = f"test_db.{name}"
    location = (tmp_path / "table").as_uri()
    metadata = tmp_path / directory
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT) USING iceberg LOCATION '{location}' "
            f"TBLPROPERTIES ('write.metadata.path' = '{metadata.as_uri()}')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('custom.flag' = 'true')")
        assert len(list(metadata.glob("*.metadata.json"))) == 3
        previous = _metadata_location(moto_endpoint, "test_db", name)
        spark.sql(
            f"ALTER TABLE {table} SET TBLPROPERTIES ('write.metadata.previous-versions-max'='1', "
            f"'write.metadata.delete-after-commit.enabled'='{str(cleanup).lower()}')"
        )
        pointer = _metadata_location(moto_endpoint, "test_db", name)
        # Iceberg publishes Hadoop paths with literal spaces and percent escapes.
        reference = StaticTable.from_metadata(pointer)
        assert reference.scan().to_arrow().to_pylist() == [{"id": 1}]
        assert [e.metadata_file for e in reference.metadata.metadata_log] == [previous]
        assert _glue_parameters(moto_endpoint, "test_db", name)["previous_metadata_location"] == previous
        assert len(list(metadata.glob("*.metadata.json"))) == (2 if cleanup else 4)
        assert (metadata / _metadata_filename(previous)).is_file()
        assert len(list(metadata.glob("*.avro"))) == 2
        assert spark.table(table).collect() == [(1,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("directory", ["custom", "custom//"])
def test_glue_relative_metadata_directory_moves_with_table(spark, moto_endpoint, tmp_path, directory):
    name = "relative_metadata"
    table = f"test_db.{name}"
    old = tmp_path / "original"
    moved = tmp_path / "moved"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT) USING iceberg LOCATION '{old.as_uri()}' "
            f"TBLPROPERTIES ('write.metadata.path' = '{directory}')"
        )
        previous = _metadata_location(moto_endpoint, "test_db", name)
        spark.sql(f"ALTER TABLE {table} SET LOCATION '{moved.as_uri()}'")
        pointer = _metadata_location(moto_endpoint, "test_db", name)
        assert pointer.startswith(f"{moved.as_uri()}/custom/")
        assert _load_metadata_json(pointer)["metadata-log"][-1]["metadata-file"] == previous
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        assert len(list((old / "custom").glob("*.metadata.json"))) == 1
        assert len(list((moved / "custom").glob("*.metadata.json"))) == 2
        assert spark.table(table).collect() == [(1,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("directory", ["orders archive", "orders%20archive"])
@pytest.mark.parametrize("custom", [False, True])
def test_glue_register_escaped_metadata_pointer(spark, moto_endpoint, tmp_path, directory, custom):
    name = "escaped_registration"
    table = f"test_db.{name}"
    registered = "test_db.escaped_copy"
    root = tmp_path / directory
    location = (tmp_path / "table" if custom else root).as_uri()
    properties = f"TBLPROPERTIES ('write.metadata.path' = '{(root / 'metadata').as_uri()}')" if custom else ""
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING iceberg LOCATION '{location}' {properties}")
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        pointer = _metadata_location(moto_endpoint, "test_db", name)
        spark.sql(f"CALL system.register_table(table => '{registered}', metadata_file => '{pointer}')")
        assert spark.table(registered).collect() == [(1,)]
        spark.sql(f"DROP TABLE {registered}")
        moved = root if custom else tmp_path / "moved"
        spark.sql(f"ALTER TABLE {table} SET LOCATION '{moved.as_uri()}'")
        spark.sql(f"INSERT INTO {table} VALUES (2)")
        assert spark.table(table).orderBy("id").collect() == [(1,), (2,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {registered}")
        spark.sql(f"DROP TABLE IF EXISTS {table}")
