# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Iceberg commit tests for HMS-backed catalog tables."""

from __future__ import annotations

import json
import re
import urllib.parse
from pathlib import PurePosixPath
from typing import TYPE_CHECKING

import pytest
from pyspark.errors import PySparkException

from pysail.tests._dev.spark.catalog.hms.conftest import _reference_catalog_table

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


UUID_METADATA_FILE_PATTERN = re.compile(
    r"^\d{5}-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\.metadata\.json$"
)


def _catalog_properties(reference_spark: SparkSession, database: str, table: str) -> dict[str, str]:
    scala_properties = _reference_catalog_table(reference_spark, database, table).properties()
    iterator = scala_properties.iterator()
    properties: dict[str, str] = {}
    while iterator.hasNext():
        entry = iterator.next()
        properties[str(entry.productElement(0))] = str(entry.productElement(1))
    return properties


def _set_catalog_properties(
    reference_spark: SparkSession, database: str, table: str, properties: dict[str, str]
) -> None:
    jvm = reference_spark._jvm  # noqa: SLF001
    hadoop_conf = reference_spark._jsc.hadoopConfiguration()  # noqa: SLF001
    hive_conf = jvm.org.apache.hadoop.hive.conf.HiveConf()
    hive_conf.set("hive.metastore.uris", hadoop_conf.get("hive.metastore.uris"))
    client = jvm.org.apache.hadoop.hive.metastore.HiveMetaStoreClient(hive_conf)
    try:
        hms_table = client.getTable(database, table)
        parameters = hms_table.getParameters()
        parameters.clear()
        for key, value in properties.items():
            parameters.put(key, value)
        if properties.get("spark.sql.sources.provider") == "iceberg":
            storage = hms_table.getSd()
            storage.getSerdeInfo().putToParameters("path", storage.getLocation())
        client.alter_table(database, table, hms_table)
    finally:
        client.close()


def _metadata_location(reference_spark: SparkSession, database: str, table: str) -> str:
    properties = _catalog_properties(reference_spark, database, table)
    location = properties.get("metadata_location") or properties.get("metadata-location")
    assert location
    return location


def _metadata_filename(location: str) -> str:
    return PurePosixPath(urllib.parse.urlparse(location).path).name


def _assert_uuid_metadata_location(location: str, expected_version: int | None = None) -> None:
    filename = _metadata_filename(location)
    assert UUID_METADATA_FILE_PATTERN.match(filename), filename
    if expected_version is not None:
        assert filename.startswith(f"{expected_version:05}-"), filename


def test_expire_snapshots_and_remove_orphan_files_on_hms(spark, jvm_spark, hms_s3_database, hms_s3_env):
    from pysail.tests._dev.spark.catalog.hms.test_lakehouse_ddl import _iceberg_metadata, _s3_client

    table = "hms_maintenance"
    name = f"{hms_s3_database}.{table}"
    spark.sql(f"CREATE TABLE {name} (id INT) USING iceberg")
    spark.sql(f"INSERT INTO {name} VALUES (1)")
    initial = _catalog_properties(jvm_spark, hms_s3_database, table)
    stale_pointer = initial["metadata_location"]
    spark.sql(f"INSERT OVERWRITE {name} VALUES (2)")
    before_pointer, metadata = _iceberg_metadata(jvm_spark, hms_s3_database, table, hms_s3_env)
    # The Hive Iceberg catalog uses metadata_location even when other spellings are present.
    properties = _catalog_properties(jvm_spark, hms_s3_database, table)
    assert properties["metadata_location"] == before_pointer != stale_pointer
    assert len(metadata["snapshots"]) == 2
    assert properties["snapshot-count"] == "2"
    current = next(s for s in metadata["snapshots"] if s["snapshot-id"] == metadata["current-snapshot-id"])
    assert properties["current-snapshot-id"] == str(current["snapshot-id"]) != initial["current-snapshot-id"]
    assert properties["current-snapshot-timestamp-ms"] == str(current["timestamp-ms"])
    summary = {k: v for k, v in current["summary"].items() if k != "operation"}
    assert json.loads(properties["current-snapshot-summary"]) == summary
    # Simulate a catalog that still displays statistics from the snapshot about to expire.
    stale_stats = {k: v for k, v in initial.items() if k.startswith("current-snapshot-")}
    _set_catalog_properties(
        jvm_spark, hms_s3_database, table, {**properties, **stale_stats, "metadata-location": stale_pointer}
    )
    spark.createDataFrame([(before_pointer,)], ["file_path"]).selectExpr(
        "file_path", "TIMESTAMP '2000-01-01' AS last_modified"
    ).createOrReplaceTempView("hms_current_metadata")
    try:
        candidates = spark.sql(
            f"CALL system.remove_orphan_files('{name}', dry_run => true, file_list_view => 'hms_current_metadata')"
        ).collect()
        assert candidates == []
    finally:
        spark.catalog.dropTempView("hms_current_metadata")
    result = spark.sql(
        f"CALL system.expire_snapshots('{name}', older_than => TIMESTAMP '2099-01-01', retain_last => 1)"
    ).first()
    assert result["deleted_data_files_count"] == 1
    assert result["deleted_manifest_files_count"] >= 1
    assert result["deleted_manifest_lists_count"] >= 1
    after_pointer, updated = _iceberg_metadata(jvm_spark, hms_s3_database, table, hms_s3_env)
    assert after_pointer != before_pointer
    _assert_uuid_metadata_location(after_pointer)
    properties = _catalog_properties(jvm_spark, hms_s3_database, table)
    assert properties.get("previous_metadata_location") == before_pointer
    assert len(updated["snapshots"]) == 1
    assert properties["snapshot-count"] == "1"
    assert properties["current-snapshot-id"] == str(updated["current-snapshot-id"]) == str(current["snapshot-id"])
    assert properties["current-snapshot-timestamp-ms"] == str(current["timestamp-ms"])
    assert json.loads(properties["current-snapshot-summary"]) == summary
    assert [row.id for row in spark.table(name).collect()] == [2]
    assert [row.id for row in jvm_spark.table(f"iceberg.{name}").collect()] == [2]

    location = urllib.parse.urlparse(metadata["location"])
    client = _s3_client(hms_s3_env)
    prefix = location.path.lstrip("/").rstrip("/") + "/"
    orphan_key = prefix + "data/orphan.parquet"
    orphan_uri = metadata["location"].rstrip("/") + "/data/orphan.parquet"
    client.put_object(Bucket=location.netloc, Key=orphan_key, Body=b"orphan")

    def inventory():
        return {
            item["Key"]: client.get_object(Bucket=location.netloc, Key=item["Key"])["Body"].read()
            for page in client.get_paginator("list_objects_v2").paginate(Bucket=location.netloc, Prefix=prefix)
            for item in page.get("Contents", [])
        }

    before = inventory()
    assert spark.sql(f"CALL system.remove_orphan_files('{name}', dry_run => true)").collect() == []
    # S3 assigns LastModified. Supply an older inventory for both live and orphan files.
    spark.createDataFrame(
        [(f"{location.scheme}://{location.netloc}/{key}",) for key in before], ["file_path"]
    ).selectExpr("file_path", "TIMESTAMP '2000-01-01' AS last_modified").createOrReplaceTempView("hms_inventory")
    try:
        for dry_run in ("true", "false"):
            rows = spark.sql(
                f"CALL system.remove_orphan_files('{name}', dry_run => {dry_run}, file_list_view => 'hms_inventory')"
            ).collect()
            assert [row.orphan_file_location for row in rows] == [orphan_uri]
            if dry_run == "false":
                del before[orphan_key]
            assert inventory() == before
    finally:
        spark.catalog.dropTempView("hms_inventory")
    assert _metadata_location(jvm_spark, hms_s3_database, table) == after_pointer
    jvm_spark.sql(f"INSERT INTO iceberg.{name} VALUES (3)")
    assert spark.table(name).orderBy("id").collect() == [(2,), (3,)]
    assert jvm_spark.sql(f"SELECT id FROM iceberg.{name} ORDER BY id").collect() == [(2,), (3,)]


def test_hms_orphan_authority_alias_does_not_redirect_metadata_reads(spark, jvm_spark, hms_s3_database, hms_s3_env):
    from pysail.tests._dev.spark.catalog.hms.test_lakehouse_ddl import _iceberg_metadata, _s3_client

    database, table = hms_s3_database, "metadata_authority"
    name = f"{database}.{table}"
    spark.sql(f"CREATE TABLE {name} (id INT) USING iceberg")
    spark.sql(f"INSERT INTO {name} VALUES (1)")
    stale = urllib.parse.urlparse(_metadata_location(jvm_spark, database, table))
    spark.sql(f"INSERT OVERWRITE {name} VALUES (2)")
    _, metadata = _iceberg_metadata(jvm_spark, database, table, hms_s3_env)
    current = next(s for s in metadata["snapshots"] if s["snapshot-id"] == metadata["current-snapshot-id"])
    properties = _catalog_properties(jvm_spark, database, table)
    # The same key in the table bucket still points to the old snapshot.
    bucket = f"metadata-{metadata['table-uuid']}"
    client = _s3_client(hms_s3_env)
    client.create_bucket(Bucket=bucket)
    client.put_object(Bucket=bucket, Key=stale.path.lstrip("/"), Body=json.dumps(metadata).encode())
    properties["metadata_location"] = stale._replace(netloc=bucket).geturl()
    _set_catalog_properties(jvm_spark, database, table, properties)
    assert spark.table(name).collect() == [(2,)]
    spark.createDataFrame([(current["manifest-list"],)], ["file_path"]).selectExpr(
        "file_path", "TIMESTAMP '2000-01-01' AS last_modified"
    ).createOrReplaceTempView("authority_inventory")
    try:
        for options in ("", f", equal_authorities => map('{bucket}', '{stale.netloc}')"):
            rows = spark.sql(
                f"CALL system.remove_orphan_files('{name}', file_list_view => 'authority_inventory', dry_run => true"
                f"{options})"
            ).collect()
            assert rows == []
    finally:
        spark.catalog.dropTempView("authority_inventory")


def test_hms_pointer_gc_requires_catalog_ownership(spark, jvm_spark, hms_s3_database, hms_s3_env):
    from pysail.tests._dev.spark.catalog.hms.test_lakehouse_ddl import _iceberg_metadata

    database, table = hms_s3_database, "spark_provider"
    name = f"{database}.{table}"
    spark.sql(f"CREATE TABLE {name} (id INT) USING iceberg")
    spark.sql(f"INSERT INTO {name} VALUES (1)")
    stale = _metadata_location(jvm_spark, database, table)
    spark.sql(f"INSERT OVERWRITE {name} VALUES (2)")
    current, metadata = _iceberg_metadata(jvm_spark, database, table, hms_s3_env)
    properties = _catalog_properties(jvm_spark, database, table)
    properties.pop("table_type")
    properties.pop("classification", None)
    # A Spark provider and a metadata.* property can select CAS without HiveCatalog ownership.
    properties["spark.sql.sources.provider"] = "iceberg"
    properties["metadata.table-uuid"] = metadata["table-uuid"]
    properties["metadata-location"] = stale
    _set_catalog_properties(jvm_spark, database, table, properties)
    spark.createDataFrame([(current,)], ["file_path"]).selectExpr(
        "file_path", "TIMESTAMP '2000-01-01' AS last_modified"
    ).createOrReplaceTempView("provider_inventory")
    clean = f"CALL system.remove_orphan_files('{name}', file_list_view => 'provider_inventory', dry_run => false)"
    expire = f"CALL system.expire_snapshots('{name}', older_than => TIMESTAMP '2099-01-01', retain_last => 1)"
    try:
        for statement in (clean, expire):
            with pytest.raises(PySparkException, match="requires table_type=ICEBERG"):
                spark.sql(statement).collect()
            assert _iceberg_metadata(jvm_spark, database, table, hms_s3_env) == (current, metadata)

        properties["table_type"] = "ICEBERG"
        _set_catalog_properties(jvm_spark, database, table, properties)
        assert spark.sql(clean).collect() == []
        assert spark.sql(expire).first()["deleted_data_files_count"] == 1
        assert _catalog_properties(jvm_spark, database, table)["previous_metadata_location"] == current
        assert jvm_spark.table(f"iceberg.{name}").collect() == [(2,)]
    finally:
        spark.catalog.dropTempView("provider_inventory")


def test_hms_gc_requires_unambiguous_legacy_metadata_locations(spark, jvm_spark, hms_s3_database, hms_s3_env):
    from pysail.tests._dev.spark.catalog.hms.test_lakehouse_ddl import _iceberg_metadata, _s3_client

    database, table = hms_s3_database, "legacy_pointers"
    name = f"{database}.{table}"
    spark.sql(f"CREATE TABLE {name} (id INT) USING iceberg")
    spark.sql(f"INSERT INTO {name} VALUES (1)")
    stale = _metadata_location(jvm_spark, database, table)
    spark.sql(f"INSERT OVERWRITE {name} VALUES (2)")
    properties = _catalog_properties(jvm_spark, database, table)
    current = properties.pop("metadata_location")
    properties.update({"METADATA_LOCATION": current, "metadata-location": stale})
    _set_catalog_properties(jvm_spark, database, table, properties)

    client = _s3_client(hms_s3_env)
    uri = urllib.parse.urlparse(current)

    def inventory():
        return {
            item["Key"]: item["ETag"]
            for page in client.get_paginator("list_objects_v2").paginate(Bucket=uri.netloc, Prefix=f"{database}/")
            for item in page.get("Contents", [])
        }

    before = inventory()
    expire = f"CALL system.expire_snapshots('{name}', older_than => TIMESTAMP '2099-01-01', retain_last => 1)"
    for statement in (f"CALL system.remove_orphan_files('{name}')", expire):
        with pytest.raises(PySparkException, match="ambiguous Iceberg metadata location"):
            spark.sql(statement).collect()
        assert inventory() == before
        assert "metadata_location" not in _catalog_properties(jvm_spark, database, table)

    properties["metadata-location"] = current
    _set_catalog_properties(jvm_spark, database, table, properties)
    assert spark.sql(expire).first()["deleted_data_files_count"] == 1
    pointer, metadata = _iceberg_metadata(jvm_spark, database, table, hms_s3_env)
    assert _catalog_properties(jvm_spark, database, table)["metadata_location"] == pointer != current
    assert len(metadata["snapshots"]) == 1
    assert jvm_spark.table(f"iceberg.{name}").collect() == [(2,)]


def test_hms_omits_oversized_snapshot_summary(spark, jvm_spark, hms_s3_database, hms_s3_env):
    from pysail.tests._dev.spark.catalog.hms.test_lakehouse_ddl import _iceberg_metadata

    table = "snapshot_summary"
    name = f"{hms_s3_database}.{table}"
    jvm_spark.sql(f"CREATE TABLE iceberg.{name} (id BIGINT) USING iceberg")
    jvm_spark.sql(f"INSERT INTO iceberg.{name} VALUES (1)")
    assert "current-snapshot-summary" in _catalog_properties(jvm_spark, hms_s3_database, table)

    value = "x" * 32_672
    spark.range(2, 3).writeTo(name).option("snapshot-property.note", value).append()
    _, metadata = _iceberg_metadata(jvm_spark, hms_s3_database, table, hms_s3_env)
    current = next(s for s in metadata["snapshots"] if s["snapshot-id"] == metadata["current-snapshot-id"])
    assert current["summary"]["note"] == value
    properties = _catalog_properties(jvm_spark, hms_s3_database, table)
    assert properties["current-snapshot-id"] == str(current["snapshot-id"])
    assert properties["current-snapshot-timestamp-ms"] == str(current["timestamp-ms"])
    assert "current-snapshot-summary" not in properties


def test_sail_insert_advances_hms_iceberg_metadata_location(
    spark: SparkSession,
    jvm_spark: SparkSession,
    hms_s3_database: str,
) -> None:
    table = "iceberg_commit"
    table_fqn = f"{hms_s3_database}.{table}"

    spark.sql(
        f"""
        CREATE TABLE {table_fqn}
        USING ICEBERG
        AS SELECT 1 AS id, 'a' AS name
        """
    )
    first_location = _metadata_location(jvm_spark, hms_s3_database, table)
    _assert_uuid_metadata_location(first_location, 0)

    spark.sql(f"INSERT INTO {table_fqn} VALUES (2, 'b'), (3, 'c')")
    second_location = _metadata_location(jvm_spark, hms_s3_database, table)
    assert second_location != first_location
    _assert_uuid_metadata_location(second_location, 1)

    rows = spark.sql(f"SELECT id, name FROM {table_fqn} ORDER BY id").collect()
    assert [(row.id, row.name) for row in rows] == [(1, "a"), (2, "b"), (3, "c")]

    query = "SELECT snapshot_id, data_file.file_path FROM {}.entries ORDER BY snapshot_id, data_file.file_path"
    expected = jvm_spark.sql(query.format(f"iceberg.{table_fqn}")).collect()
    assert expected
    assert spark.sql(query.format(f"sail.{table_fqn}")).collect() == expected
    with pytest.raises(PySparkException, match="only supports flat databases"):
        spark.table(f"sail.{table_fqn}.unknown_relation").collect()


def test_sail_reads_and_appends_hms_iceberg_table_with_jvm_style_marker(
    spark: SparkSession,
    jvm_spark: SparkSession,
    hms_s3_database: str,
) -> None:
    table = "iceberg_jvm_marker"
    table_fqn = f"{hms_s3_database}.{table}"

    spark.sql(
        f"""
        CREATE TABLE {table_fqn}
        USING ICEBERG
        AS SELECT 1 AS id, 'a' AS name
        """
    )
    first_location = _metadata_location(jvm_spark, hms_s3_database, table)

    properties = _catalog_properties(jvm_spark, hms_s3_database, table)
    properties.pop("spark.sql.sources.provider", None)
    properties.pop("table_type", None)
    properties["TABLE_TYPE"] = "ICEBERG"
    _set_catalog_properties(jvm_spark, hms_s3_database, table, properties)
    properties = _catalog_properties(jvm_spark, hms_s3_database, table)
    assert properties.get("TABLE_TYPE") == "ICEBERG"
    assert "spark.sql.sources.provider" not in properties
    assert "table_type" not in properties

    rows = spark.sql(f"SELECT id, name FROM {table_fqn}").collect()
    assert [(row.id, row.name) for row in rows] == [(1, "a")]

    spark.sql(f"INSERT INTO {table_fqn} VALUES (2, 'b')")
    second_location = _metadata_location(jvm_spark, hms_s3_database, table)
    assert second_location != first_location
    _assert_uuid_metadata_location(second_location)

    rows = spark.sql(f"SELECT id, name FROM {table_fqn} ORDER BY id").collect()
    assert [(row.id, row.name) for row in rows] == [(1, "a"), (2, "b")]


def test_hms_rejects_stale_iceberg_metadata_location_update(
    spark: SparkSession,
    jvm_spark: SparkSession,
    hms_s3_database: str,
) -> None:
    table = "iceberg_stale_commit"
    table_fqn = f"{hms_s3_database}.{table}"

    spark.sql(
        f"""
        CREATE TABLE {table_fqn}
        USING ICEBERG
        AS SELECT 1 AS id, 'a' AS name
        """
    )
    current_location = _metadata_location(jvm_spark, hms_s3_database, table)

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

    assert _metadata_location(jvm_spark, hms_s3_database, table) == current_location


def test_hms_plain_iceberg_create_records_metadata_location(
    spark: SparkSession,
    jvm_spark: SparkSession,
    hms_s3_database: str,
) -> None:
    table = "iceberg_plain_create"
    table_fqn = f"{hms_s3_database}.{table}"

    spark.sql(
        f"""
        CREATE TABLE {table_fqn} (
          id INT,
          name STRING
        )
        USING ICEBERG
        """
    )
    first_location = _metadata_location(jvm_spark, hms_s3_database, table)
    _assert_uuid_metadata_location(first_location, 0)

    rows = spark.sql(f"SELECT id, name FROM {table_fqn}").collect()
    assert rows == []

    spark.sql(f"INSERT INTO {table_fqn} VALUES (1, 'a')")
    second_location = _metadata_location(jvm_spark, hms_s3_database, table)
    assert second_location != first_location
    _assert_uuid_metadata_location(second_location, 1)

    rows = spark.sql(f"SELECT id, name FROM {table_fqn} ORDER BY id").collect()
    assert [(row.id, row.name) for row in rows] == [(1, "a")]


@pytest.mark.integration
def test_add_files_uses_registered_partition_locations(spark, jvm_spark, hms_s3_database):
    source = f"{hms_s3_database}.add_files_source"
    target = f"{hms_s3_database}.add_files_target"
    root = f"s3://hms-warehouse/{hms_s3_database}"
    jvm_spark.sql(
        f"CREATE TABLE {source} (id BIGINT, p STRING) USING parquet PARTITIONED BY (p) LOCATION '{root}/source'"
    )
    jvm_spark.createDataFrame([(1,)], "id long").coalesce(1).write.parquet(f"{root}/external")
    jvm_spark.createDataFrame([(99,)], "id long").coalesce(1).write.parquet(f"{root}/source/p=unregistered")
    jvm_spark.sql(f"ALTER TABLE {source} ADD PARTITION (p='external') LOCATION '{root}/external'")
    jvm_spark.sql(f"ALTER TABLE {source} ADD PARTITION (p='empty') LOCATION '{root}/empty'")
    spark.sql(f"CREATE TABLE {target} (id BIGINT, p STRING) USING iceberg PARTITIONED BY (p)")

    result = spark.sql(f"CALL system.add_files(table => '{target}', source_table => '{source}')").first()
    assert tuple(result) == (1, None)
    assert [tuple(row) for row in spark.table(target).select("id", "p").collect()] == [(1, "external")]
    assert [tuple(row) for row in jvm_spark.table(f"iceberg.{target}").select("id", "p").collect()] == [(1, "external")]
    result = spark.sql(
        f"CALL system.add_files(table => '{target}', source_table => '{source}', partition_filter => map('p', 'empty'))"
    ).first()
    assert tuple(result) == (0, 0)
    assert [row.id for row in spark.table(target).collect()] == [1]

    jvm_spark.sql(f"ALTER TABLE {source} ADD PARTITION (p='other') LOCATION 'file:///tmp/{hms_s3_database}/other'")
    call = f"CALL system.add_files(table => '{target}', source_table => '{source}'"
    with pytest.raises(PySparkException, match="same object store"):
        spark.sql(f"{call}, partition_filter => map('p', 'other'))").collect()
    with pytest.raises(PySparkException, match="not partitioned"):
        spark.sql(f"{call}, partition_filter => map('unknown', 'other'))").collect()
    assert tuple(spark.sql(f"{call}, partition_filter => map('p', 'empty'))").first()) == (0, 0)
    result = spark.sql(f"{call}, partition_filter => map('p', 'external'), check_duplicate_files => false)").first()
    assert tuple(result) == (1, None)
    jvm_spark.catalog.refreshTable(f"iceberg.{target}")
    assert [row.id for row in jvm_spark.table(f"iceberg.{target}").collect()] == [1, 1]


@pytest.mark.integration
def test_add_files_repeated_location_in_one_import(spark, jvm_spark, hms_s3_database):
    source = f"{hms_s3_database}.source"
    target = f"{hms_s3_database}.target"
    root = f"s3://hms-warehouse/{hms_s3_database}"
    jvm_spark.sql(
        f"CREATE TABLE {source} (id BIGINT, p STRING) USING parquet PARTITIONED BY (p) LOCATION '{root}/source'"
    )
    shared = f"{root}/shared"
    jvm_spark.range(1, 2).write.parquet(shared)
    for value in ["a", "b"]:
        jvm_spark.sql(f"ALTER TABLE {source} ADD PARTITION (p='{value}') LOCATION '{shared}'")
    spark.sql(f"CREATE TABLE {target} (id BIGINT, p STRING) USING iceberg PARTITIONED BY (p)")
    call = f"CALL system.add_files(table => '{target}', source_table => '{source}'"
    with pytest.raises(PySparkException, match="already referenced"):
        spark.sql(f"{call}, parallelism => 2)").collect()
    assert jvm_spark.table(f"iceberg.{target}.snapshots").count() == 0
    assert tuple(spark.sql(f"{call}, check_duplicate_files => false)").first()) == (2, None)
    assert [tuple(row) for row in spark.table(target).orderBy("p").collect()] == [(1, "a"), (1, "b")]


@pytest.mark.integration
@pytest.mark.parametrize("registered_partition", [False, True])
def test_add_files_catalog_location_with_literal_escape(spark, jvm_spark, hms_s3_database, registered_partition):
    source = f"{hms_s3_database}.source"
    target = f"{hms_s3_database}.target"
    root = f"s3://hms-warehouse/{hms_s3_database}"
    literal = f"{root}/with%20space"
    jvm_spark.range(11, 12).write.parquet(literal)
    jvm_spark.range(22, 23).write.parquet(f"{root}/with space")
    if registered_partition:
        jvm_spark.sql(f"CREATE TABLE {source} (id BIGINT) PARTITIONED BY (p STRING) STORED AS parquet")
        jvm_spark.sql(f"ALTER TABLE {source} ADD PARTITION (p='a') LOCATION '{literal}'")
        spark.sql(f"CREATE TABLE {target} (id BIGINT, p STRING) USING iceberg PARTITIONED BY (p)")
    else:
        jvm_spark.sql(f"CREATE TABLE {source} (id BIGINT) STORED AS parquet LOCATION '{literal}'")
        spark.sql(f"CREATE TABLE {target} (id BIGINT) USING iceberg")
    expected = [row.id for row in jvm_spark.table(source).collect()]
    assert expected == [11]
    spark.sql(f"CALL system.add_files('{target}', '{source}')").collect()
    assert [row.id for row in spark.table(target).collect()] == expected


def test_stats_procedures(spark, hms_s3_database, jvm_spark, hms_s3_env):
    from pysail.tests._dev.spark.catalog.hms.test_lakehouse_ddl import _iceberg_metadata
    from pysail.tests._dev.spark.catalog.stats_utils import check_iceberg_stats

    def read_metadata():
        return _iceberg_metadata(jvm_spark, hms_s3_database, "procedure_stats", hms_s3_env)[1]

    check_iceberg_stats(spark, f"{hms_s3_database}.procedure_stats", read_metadata)


def test_snapshot_publication(spark, jvm_spark, hms_s3_database, hms_s3_env):
    from pysail.testing._dev.spark.iceberg import exercise_snapshot_publication
    from pysail.tests._dev.spark.catalog.hms.test_lakehouse_ddl import _iceberg_metadata

    table = f"{hms_s3_database}.publication"
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING iceberg")
    exercise_snapshot_publication(
        spark, table, lambda: _iceberg_metadata(jvm_spark, hms_s3_database, "publication", hms_s3_env)
    )


def test_publish_jvm_staged_snapshots(spark, jvm_spark, hms_s3_database):
    table = f"{hms_s3_database}.staged"
    writer = jvm_spark.newSession()
    reference = f"iceberg.{table}"
    writer.sql(f"CREATE TABLE {reference} (id BIGINT) USING iceberg TBLPROPERTIES ('write.wap.enabled'='true')")
    for identifier in (1, 2):
        writer.conf.set("spark.wap.id", str(identifier))
        writer.sql(f"INSERT INTO {reference} VALUES ({identifier})")
    writer.conf.unset("spark.wap.id")
    assert writer.table(reference).collect() == []
    staged = {s.summary["wap.id"]: s.snapshot_id for s in writer.table(f"{reference}.snapshots").collect()}
    first = staged["1"]
    assert tuple(spark.sql(f"CALL system.cherrypick_snapshot('{table}', {first})").first()) == (first, first)
    source, head = spark.sql(f"CALL system.publish_changes('{table}', '2')").first()
    assert source == staged["2"]
    assert head != source
    writer.catalog.refreshTable(reference)
    assert [row.id for row in writer.sql(f"SELECT id FROM {reference} ORDER BY id").collect()] == [1, 2]


def test_sail_create_or_replace_table_as_select_hms_iceberg(
    spark: SparkSession,
    jvm_spark: SparkSession,
    hms_s3_database: str,
    hms_s3_env: dict[str, str],
) -> None:
    from pysail.tests._dev.spark.catalog.hms.test_lakehouse_ddl import _iceberg_metadata

    table = "iceberg_replace_as_select"
    table_fqn = f"{hms_s3_database}.{table}"
    reference = f"iceberg.{table_fqn}"

    # 1. CREATE OR REPLACE TABLE ... AS SELECT on a non-existent table
    spark.sql(
        f"""
        CREATE OR REPLACE TABLE {table_fqn}
        USING ICEBERG
        AS SELECT 1 AS id, 'a' AS name
        """
    )
    first_location, first_metadata = _iceberg_metadata(jvm_spark, hms_s3_database, table, hms_s3_env)
    _assert_uuid_metadata_location(first_location, 0)
    assert [(row.id, row.name) for row in spark.sql(f"SELECT id, name FROM {table_fqn}").collect()] == [(1, "a")]
    jvm_spark.catalog.refreshTable(reference)
    assert [(row.id, row.name) for row in jvm_spark.sql(f"SELECT id, name FROM {reference}").collect()] == [(1, "a")]

    # 2. CREATE OR REPLACE TABLE ... AS SELECT on an existing table with new schema, partitioning, and properties
    spark.sql(
        f"""
        CREATE OR REPLACE TABLE {table_fqn}
        USING ICEBERG
        PARTITIONED BY (p)
        TBLPROPERTIES ('custom.prop' = 'v2')
        AS SELECT 2 AS id, 'x' AS p, 'b' AS label
        """
    )
    second_location, second_metadata = _iceberg_metadata(jvm_spark, hms_s3_database, table, hms_s3_env)
    assert second_location != first_location
    _assert_uuid_metadata_location(second_location, 1)
    second_props = _catalog_properties(jvm_spark, hms_s3_database, table)
    assert second_props.get("previous_metadata_location") == first_location
    assert second_props.get("custom.prop") == "v2"
    assert second_metadata["table-uuid"] == first_metadata["table-uuid"]
    assert len(second_metadata["snapshots"]) == 2
    assert any(entry["metadata-file"] == first_location for entry in second_metadata["metadata-log"])
    assert [(row.id, row.p, row.label) for row in spark.sql(f"SELECT id, p, label FROM {table_fqn}").collect()] == [
        (2, "x", "b")
    ]
    jvm_spark.catalog.refreshTable(reference)
    assert [(row.id, row.p, row.label) for row in jvm_spark.sql(f"SELECT id, p, label FROM {reference}").collect()] == [
        (2, "x", "b")
    ]

    # 3. REPLACE TABLE ... AS SELECT on an existing table
    spark.sql(
        f"""
        REPLACE TABLE {table_fqn}
        USING ICEBERG
        AS SELECT 3 AS k
        """
    )
    third_location, _ = _iceberg_metadata(jvm_spark, hms_s3_database, table, hms_s3_env)
    assert third_location != second_location
    _assert_uuid_metadata_location(third_location, 2)
    assert [(row.k,) for row in spark.sql(f"SELECT k FROM {table_fqn}").collect()] == [(3,)]
    jvm_spark.catalog.refreshTable(reference)
    assert [(row.k,) for row in jvm_spark.sql(f"SELECT k FROM {reference}").collect()] == [(3,)]

    # 4. REPLACE TABLE on a missing table fails
    with pytest.raises(PySparkException):
        spark.sql(
            f"""
            REPLACE TABLE {hms_s3_database}.missing_replace_target
            USING ICEBERG
            AS SELECT 1 AS id
            """
        ).collect()


def test_sail_empty_create_or_replace_table_hms_iceberg(
    spark: SparkSession,
    jvm_spark: SparkSession,
    hms_s3_database: str,
    hms_s3_env: dict[str, str],
) -> None:
    from pysail.tests._dev.spark.catalog.hms.test_lakehouse_ddl import _iceberg_metadata

    table = "iceberg_empty_replace"
    table_fqn = f"{hms_s3_database}.{table}"
    reference = f"iceberg.{table_fqn}"

    # 1. CREATE OR REPLACE TABLE (cols) on a non-existent table
    spark.sql(f"CREATE OR REPLACE TABLE {table_fqn} (id INT NOT NULL, name STRING) USING ICEBERG")
    first_location, first_metadata = _iceberg_metadata(jvm_spark, hms_s3_database, table, hms_s3_env)
    _assert_uuid_metadata_location(first_location, 0)
    assert first_metadata.get("snapshots", []) == []
    assert spark.sql(f"SELECT id, name FROM {table_fqn}").collect() == []

    spark.sql(f"INSERT INTO {table_fqn} VALUES (1, 'old')")
    assert [(r.id, r.name) for r in spark.sql(f"SELECT id, name FROM {table_fqn}").collect()] == [(1, "old")]

    # 2. CREATE OR REPLACE TABLE (cols) on an existing table clears data and preserves UUID & history
    spark.sql(
        f"""
        CREATE OR REPLACE TABLE {table_fqn} (k BIGINT NOT NULL, p STRING)
        USING ICEBERG
        PARTITIONED BY (p)
        TBLPROPERTIES ('custom.empty' = 'yes')
        """
    )
    replaced_location, replaced_metadata = _iceberg_metadata(jvm_spark, hms_s3_database, table, hms_s3_env)
    _assert_uuid_metadata_location(replaced_location, 2)
    assert replaced_metadata["table-uuid"] == first_metadata["table-uuid"]
    assert len(replaced_metadata["snapshots"]) == 1
    assert spark.sql(f"SELECT k, p FROM {table_fqn}").collect() == []
    jvm_spark.catalog.refreshTable(reference)
    assert jvm_spark.sql(f"SELECT k, p FROM {reference}").collect() == []

    spark.sql(f"INSERT INTO {table_fqn} VALUES (99, 'new')")
    assert [(r.k, r.p) for r in spark.sql(f"SELECT k, p FROM {table_fqn}").collect()] == [(99, "new")]
    jvm_spark.catalog.refreshTable(reference)
    assert [(r.k, r.p) for r in jvm_spark.sql(f"SELECT k, p FROM {reference}").collect()] == [(99, "new")]

    # 3. REPLACE TABLE (cols) on an existing table clears data again
    spark.sql(f"REPLACE TABLE {table_fqn} (z INT) USING ICEBERG")
    assert spark.sql(f"SELECT z FROM {table_fqn}").collect() == []
    jvm_spark.catalog.refreshTable(reference)
    assert jvm_spark.sql(f"SELECT z FROM {reference}").collect() == []

    # 4. REPLACE TABLE (cols) on a missing table fails
    with pytest.raises(PySparkException):
        spark.sql(f"REPLACE TABLE {hms_s3_database}.missing_empty_replace (id INT) USING ICEBERG").collect()
