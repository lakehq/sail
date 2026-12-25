# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Iceberg REST DDL and cross-client metadata evolution."""

import datetime as dt
import json
from decimal import Decimal

import pytest
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.types import DoubleType

from pysail.testing._dev.spark.ddl import exercise_lakehouse_alter


def test_rest_identifier_fields(spark, reference_catalog):
    from pysail.testing._dev.spark.ddl import exercise_iceberg_identifier_fields

    namespace = "rest_identifiers"
    table = f"{namespace}.t"
    spark.sql(f"CREATE NAMESPACE {namespace}")
    try:
        spark.sql(f"CREATE TABLE {table} (id INT NOT NULL, key INT NOT NULL, value STRING) USING iceberg")
        original = reference_catalog.load_table(table).schema()
        exercise_iceberg_identifier_fields(spark, table)
        reference = reference_catalog.load_table(table)
        assert reference.schema().identifier_field_ids == [original.find_field("id").field_id]
        before = reference.metadata_location
        with pytest.raises(Exception, match="optional"):
            spark.sql(f"ALTER TABLE {table} SET IDENTIFIER FIELDS value")
        assert reference_catalog.load_table(table).metadata_location == before
        with reference.update_schema() as update:
            update.set_identifier_fields("key")
        spark.sql(f"ALTER TABLE {table} DROP IDENTIFIER FIELDS key")
        assert reference_catalog.load_table(table).schema().identifier_field_ids == []
        assert reference_catalog.load_table(table).scan().to_arrow().num_rows == 2
    finally:
        spark.sql(f"DROP NAMESPACE {namespace} CASCADE")


@pytest.fixture
def reference_catalog(iceberg_rest_endpoint, seaweedfs_host_endpoint):
    return RestCatalog(
        "reference",
        uri=iceberg_rest_endpoint,
        **{
            "s3.endpoint": seaweedfs_host_endpoint,
            "s3.access-key-id": "admin",
            "s3.secret-access-key": "password",
            "s3.region": "us-east-1",
        },
    )


def test_rest_lakehouse_ddl(spark, reference_catalog):
    namespace = "rest_ddl"
    table = f"{namespace}.t"
    spark.sql(f"CREATE NAMESPACE {namespace}")
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, value STRING, part STRING) USING iceberg "
            "PARTITIONED BY (bucket(4, id)) TBLPROPERTIES ('format-version'='3')"
        )
        exercise_lakehouse_alter(spark, table)
        reference = reference_catalog.load_table(table)
        assert str(reference.schema().find_field("id").field_type) == "long"
        assert reference.schema().find_field("value").write_default is None
        assert "custom" not in reference.properties
        assert str(reference.spec().fields[0].transform) == "bucket[4]"
        # A reference client's schema commit must remain visible to Sail.
        with reference.update_schema() as update:
            update.add_column("score", DoubleType())
        assert spark.table(table).schema["score"].dataType.simpleString() == "double"
        location = reference.location()
        spark.sql(f"DROP TABLE {table}")
        spark.sql(f"CREATE TABLE {table} USING iceberg LOCATION '{location}'")
        assert spark.table(table).count() == 3
        assert reference_catalog.load_table(table).schema() == reference.schema()
        spark.sql(f"DROP TABLE {table}")
        table = f"{namespace}.ctas"
        spark.sql(f"CREATE TABLE {table} USING iceberg AS SELECT 4 AS id")
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table} (other INT) USING iceberg")
        assert spark.table(table).first().id == 4
    finally:
        spark.sql(f"DROP NAMESPACE {namespace} CASCADE")


@pytest.mark.parametrize("operation", ["create", "alter"])
def test_rest_typed_defaults(spark, reference_catalog, operation):
    namespace = f"rest_defaults_{operation}"
    table = f"{namespace}.t"
    columns = [
        ("amount", "DECIMAL(5, 2)", "1.2"),
        ("d", "DATE", "DATE '2026-01-02'"),
        ("ts", "TIMESTAMP_NTZ", "TIMESTAMP_NTZ '2026-01-02 03:04:05.123456'"),
    ]
    definitions = ", ".join(
        f"{name} {data_type}" + (f" DEFAULT {value}" if operation == "create" else "")
        for name, data_type, value in columns
    )
    spark.sql(f"CREATE NAMESPACE {namespace}")
    try:
        spark.sql(f"CREATE TABLE {table} (id INT, {definitions}) USING iceberg TBLPROPERTIES ('format-version'='3')")
        if operation == "alter":
            for name, _, value in columns:
                spark.sql(f"ALTER TABLE {table} ALTER COLUMN {name} SET DEFAULT {value}")
        reference = reference_catalog.load_table(table)
        fields = json.loads(reference.schema().model_dump_json())["fields"]
        assert {f["name"]: f["write-default"] for f in fields if f["name"] != "id"} == {
            "amount": "1.20",
            "d": "2026-01-02",
            "ts": "2026-01-02T03:04:05.123456",
        }
        before = reference.metadata_location
        with pytest.raises(Exception, match="Decimal literal cannot be represented"):
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN amount SET DEFAULT 100000")
        assert reference_catalog.load_table(table).metadata_location == before
        with pytest.raises(Exception, match="Decimal literal cannot be represented"):
            spark.sql(
                f"CREATE TABLE {namespace}.invalid (amount DECIMAL(5, 2) DEFAULT 100000) "
                "USING iceberg TBLPROPERTIES ('format-version'='3')"
            )
        assert not reference_catalog.table_exists(f"{namespace}.invalid")
        spark.sql(f"INSERT INTO {table} (id) VALUES (1)")
        assert [tuple(r) for r in spark.table(table).collect()] == [
            (1, Decimal("1.20"), dt.date(2026, 1, 2), dt.datetime.fromisoformat("2026-01-02T03:04:05.123456"))
        ]
    finally:
        spark.sql(f"DROP NAMESPACE {namespace} CASCADE")


@pytest.mark.parametrize("session_timezone", ["America/New_York"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
@pytest.mark.parametrize("operation", ["create", "replace_new", "replace_existing", "alter"])
def test_rest_timestamp_defaults_session_timezone(spark, reference_catalog, operation):
    namespace = f"rest_ts_defaults_{operation}"
    table = f"{namespace}.t"
    columns = [
        ("ts_winter", "TIMESTAMP", "TIMESTAMP '2026-01-15 10:00:00'"),
        ("ts_summer", "TIMESTAMP", "TIMESTAMP '2026-07-15 10:00:00'"),
        ("ts_explicit", "TIMESTAMP", "TIMESTAMP '2026-01-15 10:00:00+02:00'"),
        ("ts_str", "TIMESTAMP", "'2026-01-15 10:00:00'"),
        ("ts_ntz", "TIMESTAMP_NTZ", "TIMESTAMP_NTZ '2026-01-15 10:00:00'"),
    ]
    expected_ny_json = {
        "ts_winter": "2026-01-15T15:00:00+00:00",
        "ts_summer": "2026-07-15T14:00:00+00:00",
        "ts_explicit": "2026-01-15T08:00:00+00:00",
        "ts_str": "2026-01-15T15:00:00+00:00",
        "ts_ntz": "2026-01-15T10:00:00",
    }
    definitions = ", ".join(
        f"{name} {data_type}" + (f" DEFAULT {value}" if operation != "alter" else "")
        for name, data_type, value in columns
    )
    spark.sql(f"CREATE NAMESPACE {namespace}")
    try:
        if operation == "create":
            spark.sql(
                f"CREATE TABLE {table} (id INT, {definitions}) USING iceberg TBLPROPERTIES ('format-version'='3')"
            )
        elif operation == "replace_new":
            spark.sql(
                f"CREATE OR REPLACE TABLE {table} (id INT, {definitions}) "
                "USING iceberg TBLPROPERTIES ('format-version'='3')"
            )
        elif operation == "replace_existing":
            spark.sql(f"CREATE TABLE {table} (id INT) USING iceberg TBLPROPERTIES ('format-version'='3')")
            spark.sql(
                f"CREATE OR REPLACE TABLE {table} (id INT, {definitions}) "
                "USING iceberg TBLPROPERTIES ('format-version'='3')"
            )
        else:
            spark.sql(
                f"CREATE TABLE {table} (id INT, {definitions}) USING iceberg TBLPROPERTIES ('format-version'='3')"
            )
            for name, _, value in columns:
                spark.sql(f"ALTER TABLE {table} ALTER COLUMN {name} SET DEFAULT {value}")

        reference = reference_catalog.load_table(table)
        fields = json.loads(reference.schema().model_dump_json())["fields"]
        assert {f["name"]: f["write-default"] for f in fields if f["name"] != "id"} == expected_ny_json
        if operation != "alter":
            assert {f["name"]: f["initial-default"] for f in fields if f["name"] != "id"} == expected_ny_json

        # Consecutive CREATE OR REPLACE after switching session TZ must resolve defaults in the active execution TZ.
        if operation == "replace_existing":
            spark.conf.set("spark.sql.session.timeZone", "Asia/Tokyo")
            spark.sql(
                f"CREATE OR REPLACE TABLE {table} (id INT, {definitions}) "
                "USING iceberg TBLPROPERTIES ('format-version'='3')"
            )
            expected_tokyo_json = {
                "ts_winter": "2026-01-15T01:00:00+00:00",
                "ts_summer": "2026-07-15T01:00:00+00:00",
                "ts_explicit": "2026-01-15T08:00:00+00:00",
                "ts_str": "2026-01-15T01:00:00+00:00",
                "ts_ntz": "2026-01-15T10:00:00",
            }
            ref_tokyo = reference_catalog.load_table(table)
            tokyo_fields = json.loads(ref_tokyo.schema().model_dump_json())["fields"]
            assert {f["name"]: f["write-default"] for f in tokyo_fields if f["name"] != "id"} == expected_tokyo_json
            assert {f["name"]: f["initial-default"] for f in tokyo_fields if f["name"] != "id"} == expected_tokyo_json
    finally:
        spark.sql(f"DROP NAMESPACE {namespace} CASCADE")


def test_rest_invalid_ddl_preserves_metadata(spark, reference_catalog):
    namespace = "rest_ddl_invalid"
    table = f"{namespace}.t"
    spark.sql(f"CREATE NAMESPACE {namespace}")
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING iceberg")
        before = reference_catalog.load_table(table).metadata_location
        for operation, error in [
            ("ALTER COLUMN id TYPE STRING", "Cannot change Iceberg column"),
            ("ALTER COLUMN id SET DEFAULT 1", "format-version=3"),
            ("UNSET TBLPROPERTIES ('absent')", "not set"),
            ("SET TBLPROPERTIES ('metadata_location'='s3://invalid/metadata.json')", "reserved property"),
        ]:
            with pytest.raises(Exception, match=error):
                spark.sql(f"ALTER TABLE {table} {operation}")
            assert reference_catalog.load_table(table).metadata_location == before
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('format-version'='3')")
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN id SET DEFAULT 7")
        assert reference_catalog.load_table(table).schema().find_field("id").write_default == 7
        spark.sql(f"INSERT INTO {table} VALUES (DEFAULT)")
        assert spark.table(table).first().id == 7
    finally:
        spark.sql(f"DROP NAMESPACE {namespace} CASCADE")


def test_rest_column_changes_preserve_ids_and_catalog_schema(spark, reference_catalog):
    from pysail.testing._dev.spark.ddl import exercise_lakehouse_column_changes

    namespace = "rest_column_changes"
    table = f"{namespace}.t"
    spark.sql(f"CREATE NAMESPACE {namespace}")
    try:
        spark.sql(f"CREATE TABLE {table} (id INT, value STRING) USING iceberg")
        before = reference_catalog.load_table(table).schema().find_field("value").field_id
        exercise_lakehouse_column_changes(spark, table)
        reference = reference_catalog.load_table(table)
        assert reference.schema().find_field("renamed").field_id == before
        assert reference.schema().find_field("renamed").doc == "renamed column"
        assert reference.scan().to_arrow().sort_by("id").to_pylist() == [
            {"renamed": "one", "id": 1},
            {"renamed": "two", "id": 2},
        ]
    finally:
        spark.sql(f"DROP NAMESPACE {namespace} CASCADE")


@pytest.mark.parametrize("same_namespace", [True, False], ids=["same-namespace", "cross-namespace"])
def test_rest_table_rename_then_read(spark, reference_catalog, same_namespace):
    source = "rest_rename_source"
    destination = source if same_namespace else "rest_rename_destination"
    spark.sql(f"CREATE NAMESPACE {source}")
    if not same_namespace:
        spark.sql(f"CREATE NAMESPACE {destination}")
    try:
        spark.sql(f"CREATE TABLE {source}.t (id INT) USING iceberg")
        spark.sql(f"INSERT INTO {source}.t VALUES (1)")
        assert [r.id for r in spark.table(f"{source}.t").collect()] == [1]
        before = reference_catalog.load_table(f"{source}.t")
        spark.sql(f"ALTER TABLE {source}.t RENAME TO {destination}.renamed")
        assert not reference_catalog.table_exists(f"{source}.t")
        after = reference_catalog.load_table(f"{destination}.renamed")
        assert after.metadata_location == before.metadata_location
        assert after.metadata.table_uuid == before.metadata.table_uuid
        assert [r.id for r in spark.table(f"{destination}.renamed").collect()] == [1]
        with pytest.raises(Exception, match=r"(?i)(not found|does not exist)"):
            spark.table(f"{source}.t").collect()
        spark.sql(f"INSERT INTO {destination}.renamed VALUES (2)")
        assert [r.id for r in spark.sql(f"SELECT * FROM {destination}.renamed ORDER BY id").collect()] == [1, 2]
    finally:
        spark.sql(f"DROP NAMESPACE {source} CASCADE")
        if not same_namespace:
            spark.sql(f"DROP NAMESPACE {destination} CASCADE")


def test_rest_replace_columns(spark, reference_catalog):
    from pysail.testing._dev.spark.ddl import exercise_lakehouse_replace_columns

    table = "rest_replace.t"
    spark.sql("CREATE NAMESPACE rest_replace")
    try:
        spark.sql(f"CREATE TABLE {table} (id INT, value STRING) USING iceberg")
        before = reference_catalog.load_table(table).schema()
        exercise_lakehouse_replace_columns(spark, table, "iceberg")
        after = reference_catalog.load_table(table).schema()
        assert after.find_field("id").field_id > before.highest_field_id
        assert after.find_field("value").doc == "123"
    finally:
        spark.sql("DROP NAMESPACE rest_replace CASCADE")


def test_rest_set_location(spark, reference_catalog):
    table = "rest_location.t"
    spark.sql("CREATE NAMESPACE rest_location")
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING iceberg")
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        location = reference_catalog.load_table(table).location() + "_moved"
        spark.sql(f"ALTER TABLE {table} SET LOCATION '{location}'")
        assert reference_catalog.load_table(table).location() == location
        spark.sql(f"INSERT INTO {table} VALUES (2)")
        assert [r.id for r in spark.table(table).orderBy("id").collect()] == [1, 2]
    finally:
        spark.sql("DROP NAMESPACE rest_location CASCADE")


def test_rest_write_order(spark, reference_catalog):
    from pysail.testing._dev.spark.ddl import exercise_iceberg_write_order

    table = "rest_order.t"
    spark.sql("CREATE NAMESPACE rest_order")
    try:
        spark.sql(f"CREATE TABLE {table} (id INT, value INT) USING iceberg")
        exercise_iceberg_write_order(spark, table)
        loaded = reference_catalog.load_table(table)
        assert len(loaded.sort_order().fields) == 2
        assert loaded.sort_order().fields[0].direction.value == "desc"
        assert loaded.properties["write.distribution-mode"] == "range"
        spark.sql(f"ALTER TABLE {table} WRITE UNORDERED")
        assert reference_catalog.load_table(table).sort_order().order_id == 0
    finally:
        spark.sql("DROP NAMESPACE rest_order CASCADE")


def test_rest_partition_evolution(spark, reference_catalog):
    from pysail.testing._dev.spark.ddl import exercise_iceberg_partition_evolution

    table = "rest_partitions.t"
    spark.sql("CREATE NAMESPACE rest_partitions")
    try:
        spark.sql(f"CREATE TABLE {table} (id INT, part STRING) USING iceberg PARTITIONED BY (part)")
        exercise_iceberg_partition_evolution(spark, table)
        loaded = reference_catalog.load_table(table)
        assert loaded.spec().fields[0].name == "part_prefix"
        assert str(loaded.spec().fields[0].transform) == "truncate[2]"
    finally:
        spark.sql("DROP NAMESPACE rest_partitions CASCADE")


def test_rest_identifier_fields_rely_and_pruning(spark, reference_catalog):
    import re

    namespace = "rest_rely_pruning"
    table = f"{namespace}.t"
    spark.sql(f"CREATE NAMESPACE {namespace}")
    try:
        spark.sql(f"CREATE TABLE {table} (id INT NOT NULL, val STRING) USING iceberg")
        spark.sql(f"ALTER TABLE {table} SET IDENTIFIER FIELDS id")
        spark.sql(f"INSERT INTO {table} VALUES (1, 'aaa'), (1, 'aab')")
        spark.sql(f"INSERT INTO {table} VALUES (2, 'bba'), (3, 'bbz'), (4, 'bb%z')")
        spark.sql(f"INSERT INTO {table} VALUES (5, NULL)")

        # Identifier inference is disabled by default.
        assert "AggregateExec:" in spark.sql(f"SELECT DISTINCT id, val FROM {table}")._explain_string()  # noqa: SLF001

        # Enable via REST catalog table property and verify PyIceberg observes it.
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('identifier-fields.rely' = 'true')")
        assert reference_catalog.load_table(table).properties.get("identifier-fields.rely") == "true"
        assert "AggregateExec:" not in spark.sql(f"SELECT DISTINCT id, val FROM {table}")._explain_string()  # noqa: SLF001

        # Session override disables inference even when table property is true.
        spark.conf.set("spark.sql.iceberg.identifier-fields-rely", "false")
        assert "AggregateExec:" in spark.sql(f"SELECT DISTINCT id, val FROM {table}")._explain_string()  # noqa: SLF001

        # Complex prefix LIKE prunes to the single matching S3 data file while keeping FilterExec.
        q = spark.sql(f"SELECT val FROM {table} WHERE val LIKE 'bb%z' ORDER BY val")
        plan = q._explain_string()  # noqa: SLF001
        assert len(re.findall(r"[^\s\[\],]+\.parquet", plan)) == 1
        assert "FilterExec:" in plan
        assert [r.val for r in q.collect()] == ["bb%z", "bbz"]
    finally:
        try:  # noqa: SIM105
            spark.conf.unset("spark.sql.iceberg.identifier-fields-rely")
        except Exception:  # noqa: BLE001, S110
            pass
        spark.sql(f"DROP NAMESPACE {namespace} CASCADE")


@pytest.mark.usefixtures("session_timezone")
@pytest.mark.parametrize("session_timezone", ["UTC"], indirect=True)
def test_rest_wide_temporal_defaults_and_time_precision_narrowing(spark, iceberg_rest_endpoint):
    import requests

    namespace = "rest_wide_temporal_defaults"
    table = f"{namespace}.t"
    spark.conf.set("spark.sql.timeType.enabled", "true")
    spark.sql(f"CREATE NAMESPACE {namespace}")
    try:
        with pytest.raises(Exception, match="microsecond"):
            spark.sql(
                f"CREATE TABLE {table} ("
                "id INT, "
                "tm TIME(6) DEFAULT TIME '10:00:00.123456789'"
                ") USING iceberg TBLPROPERTIES ('format-version'='3')"
            )

        spark.sql(
            f"CREATE TABLE {table} ("
            "id INT, "
            "d_y0 DATE DEFAULT DATE '0000-01-01', "
            "d_bce DATE DEFAULT DATE '-0044-03-15', "
            "d_wide DATE DEFAULT DATE '+200000-07-04', "
            "ts_wide TIMESTAMP DEFAULT TIMESTAMP '+200000-07-04 15:30:00', "
            "ts_frac TIMESTAMP DEFAULT TIMESTAMP '2026-01-15 10:00:12.120000', "
            "ts_zero TIMESTAMP DEFAULT TIMESTAMP '2026-01-15 10:00:00.000000'"
            ") USING iceberg TBLPROPERTIES ('format-version'='3')"
        )

        resp = requests.get(f"{iceberg_rest_endpoint}/v1/namespaces/{namespace}/tables/t", timeout=30)
        resp.raise_for_status()
        meta = resp.json()["metadata"]
        schema = next(s for s in meta["schemas"] if s["schema-id"] == meta["current-schema-id"])
        write_defaults = {f["name"]: f["write-default"] for f in schema["fields"] if f["name"] != "id"}
        assert write_defaults == {
            "d_y0": "0000-01-01",
            "d_bce": "-0044-03-15",
            "d_wide": "+200000-07-04",
            "ts_wide": "+200000-07-04T15:30:00+00:00",
            "ts_frac": "2026-01-15T10:00:12.12+00:00",
            "ts_zero": "2026-01-15T10:00:00+00:00",
        }

        spark.sql(f"INSERT INTO {table} (id) VALUES (1)")
        row = (
            spark.table(table)
            .selectExpr(
                "CAST(d_y0 AS STRING) AS d_y0",
                "CAST(d_bce AS STRING) AS d_bce",
                "CAST(d_wide AS STRING) AS d_wide",
                "CAST(ts_wide AS STRING) AS ts_wide",
                "CAST(ts_frac AS STRING) AS ts_frac",
                "CAST(ts_zero AS STRING) AS ts_zero",
            )
            .first()
        )
        assert row.asDict() == {
            "d_y0": "0000-01-01",
            "d_bce": "-0044-03-15",
            "d_wide": "+200000-07-04",
            "ts_wide": "+200000-07-04 15:30:00",
            "ts_frac": "2026-01-15 10:00:12.12",
            "ts_zero": "2026-01-15 10:00:00",
        }
    finally:
        try:  # noqa: SIM105
            spark.conf.unset("spark.sql.timeType.enabled")
        except Exception:  # noqa: BLE001, S110
            pass
        spark.sql(f"DROP NAMESPACE {namespace} CASCADE")
