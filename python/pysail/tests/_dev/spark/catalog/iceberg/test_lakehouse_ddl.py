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


def test_rest_create_table_layout_resolution_and_dynamic_overwrite(spark, reference_catalog):
    from pyspark.sql.functions import col

    ns = "rest_create_layout"
    key_case = "spark.sql.caseSensitive"
    key_overwrite = "spark.sql.sources.partitionOverwriteMode"
    prev_case = spark.conf.get(key_case)
    spark.sql(f"CREATE NAMESPACE {ns}")
    try:
        spark.conf.set(key_case, "false")
        spark.sql(f"CREATE TABLE {ns}.p_case (id INT, s STRING) USING iceberg PARTITIONED BY (ID)")
        loaded = reference_catalog.load_table(f"{ns}.p_case")
        id_field = loaded.schema().find_field("id").field_id
        assert [(f.source_id, f.name, str(f.transform)) for f in loaded.spec().fields] == [(id_field, "id", "identity")]
        spark.sql(f"INSERT INTO {ns}.p_case VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        spark.conf.set(key_overwrite, "dynamic")
        try:
            spark.sql(f"INSERT OVERWRITE {ns}.p_case VALUES (1, 'new')")
        finally:
            spark.conf.unset(key_overwrite)
        assert [tuple(r) for r in spark.table(f"{ns}.p_case").orderBy("id").collect()] == [
            (1, "new"),
            (2, "b"),
            (3, "c"),
        ]

        spark.sql(f"CREATE TABLE {ns}.p_bucket (id INT, s STRING) USING iceberg PARTITIONED BY (bucket(4, ID))")
        loaded = reference_catalog.load_table(f"{ns}.p_bucket")
        assert [(f.source_id, str(f.transform)) for f in loaded.spec().fields] == [
            (loaded.schema().find_field("id").field_id, "bucket[4]")
        ]

        spark.sql(
            f"CREATE TABLE {ns}.p_cluster_sort (id INT, s STRING) USING iceberg "
            "CLUSTERED BY (ID) SORTED BY (S DESC) INTO 4 BUCKETS"
        )
        loaded = reference_catalog.load_table(f"{ns}.p_cluster_sort")
        assert [(f.source_id, str(f.transform)) for f in loaded.spec().fields] == [
            (loaded.schema().find_field("id").field_id, "bucket[4]")
        ]
        assert [(f.source_id, str(f.transform), f.direction.value) for f in loaded.sort_order().fields] == [
            (loaded.schema().find_field("s").field_id, "identity", "desc")
        ]

        frame = spark.sql("SELECT 1 AS id, 'a' AS s")
        spark.sql(f"CREATE TABLE {ns}.ctas_case USING iceberg PARTITIONED BY (ID) AS SELECT 1 AS id, 'a' AS s")
        frame.writeTo(f"{ns}.v2_case").using("iceberg").partitionedBy(col("ID")).create()
        frame.write.format("iceberg").partitionBy("ID").saveAsTable(f"{ns}.v1_case")
        for created in ("ctas_case", "v2_case", "v1_case"):
            loaded = reference_catalog.load_table(f"{ns}.{created}")
            assert [f.source_id for f in loaded.spec().fields] == [loaded.schema().find_field("id").field_id]

        for idx, clause in enumerate(
            [
                "PARTITIONED BY (nope)",
                "PARTITIONED BY (id, nope)",
                "CLUSTERED BY (nope) INTO 4 BUCKETS",
                "CLUSTERED BY (id) SORTED BY (nope) INTO 4 BUCKETS",
                "PARTITIONED BY (id, ID)",
                "PARTITIONED BY (bucket(4, id), bucket(4, ID))",
                "CLUSTERED BY (id, ID) INTO 4 BUCKETS",
                "CLUSTERED BY (id) SORTED BY (s ASC, S DESC) INTO 4 BUCKETS",
            ]
        ):
            bad = f"{ns}.bad_{idx}"
            with pytest.raises(Exception, match=r"(?i)not found|duplicate"):
                spark.sql(f"CREATE TABLE {bad} (id INT, s STRING) USING iceberg {clause}")
            assert not reference_catalog.table_exists(bad)

        with pytest.raises(Exception, match=r"(?i)ambiguous"):
            spark.sql(f"CREATE TABLE {ns}.ambig (id INT, ID INT) USING iceberg PARTITIONED BY (id)")
        assert not reference_catalog.table_exists(f"{ns}.ambig")

        with pytest.raises(Exception, match=r"(?i)not found"):
            spark.sql(f"CREATE TABLE IF NOT EXISTS {ns}.p_case (id INT, s STRING) USING iceberg PARTITIONED BY (nope)")

        spark.conf.set(key_case, "true")
        for idx, sql in enumerate(
            [
                f"CREATE TABLE {ns}.cs_bad_{0} (id INT, s STRING) USING iceberg PARTITIONED BY (ID)",
                f"CREATE TABLE {ns}.cs_bad_{1} (id INT, s STRING) USING iceberg CLUSTERED BY (ID) INTO 4 BUCKETS",
                f"CREATE TABLE {ns}.cs_bad_{2} (id INT, s STRING) USING iceberg CLUSTERED BY (id) SORTED BY (S) INTO 4 BUCKETS",
                f"CREATE TABLE {ns}.cs_bad_{3} USING iceberg PARTITIONED BY (ID) AS SELECT 1 AS id, 'a' AS s",
            ]
        ):
            with pytest.raises(Exception, match=r"(?i)not found"):
                spark.sql(sql)
            assert not reference_catalog.table_exists(f"{ns}.cs_bad_{idx}")
        spark.sql(f"CREATE TABLE {ns}.cs_exact (id INT, ID INT) USING iceberg PARTITIONED BY (ID)")
        loaded = reference_catalog.load_table(f"{ns}.cs_exact")
        assert [f.source_id for f in loaded.spec().fields] == [loaded.schema().find_field("ID").field_id]
    finally:
        spark.conf.set(key_case, prev_case)
        spark.sql(f"DROP NAMESPACE {ns} CASCADE")


@pytest.mark.parametrize("props", ["", "TBLPROPERTIES ('format-version'='1')", "TBLPROPERTIES ('format-version'='2')"])
def test_rest_create_table_rejects_default_below_v3(spark, reference_catalog, props):
    ns = "rest_default_v2"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}")
    try:
        with pytest.raises(Exception, match="Iceberg column defaults require format-version=3"):
            spark.sql(f"CREATE TABLE {ns}.bad_default (id INT, c INT DEFAULT 5) USING iceberg {props}")
        assert not reference_catalog.table_exists(f"{ns}.bad_default")
        with pytest.raises(Exception, match="Iceberg column defaults require format-version=3"):
            spark.sql(f"CREATE OR REPLACE TABLE {ns}.bad_default (id INT, c INT DEFAULT 5) USING iceberg {props}")
        assert not reference_catalog.table_exists(f"{ns}.bad_default")
        if props == "":
            spark.sql(f"CREATE TABLE {ns}.existing_v2 (id INT) USING iceberg TBLPROPERTIES ('format-version'='2')")
            before = reference_catalog.load_table(f"{ns}.existing_v2").metadata_location
            with pytest.raises(Exception, match="Iceberg column defaults require format-version=3"):
                spark.sql(f"CREATE OR REPLACE TABLE {ns}.existing_v2 (id INT, c INT DEFAULT 5) USING iceberg")
            assert reference_catalog.load_table(f"{ns}.existing_v2").metadata_location == before
    finally:
        spark.sql(f"DROP NAMESPACE IF EXISTS {ns} CASCADE")


def test_rest_create_table_dotted_vs_nested_and_nested_sort_write(spark, reference_catalog):
    ns = "rest_dotted_nested"
    spark.sql(f"CREATE NAMESPACE {ns}")
    try:
        spark.sql(
            f"CREATE TABLE {ns}.p_dot (id INT, `p.x` INT) USING iceberg "
            "PARTITIONED BY (`p.x`) CLUSTERED BY (id) SORTED BY (`p.x` ASC) INTO 4 BUCKETS"
        )
        loaded_dot = reference_catalog.load_table(f"{ns}.p_dot")
        id_field_id = next(f.field_id for f in loaded_dot.schema().fields if f.name == "id")
        top_field_id = next(f.field_id for f in loaded_dot.schema().fields if f.name == "p.x")
        assert [(f.source_id, str(f.transform)) for f in loaded_dot.spec().fields] == [
            (top_field_id, "identity"),
            (id_field_id, "bucket[4]"),
        ]
        assert [f.source_id for f in loaded_dot.sort_order().fields] == [top_field_id]

        with pytest.raises(Exception, match=r"(?i)not found"):
            spark.sql(f"CREATE TABLE {ns}.bad_dot (`p.x` INT) USING iceberg PARTITIONED BY (p.x)")

        spark.sql(
            f"CREATE TABLE {ns}.p_nested (id INT, p STRUCT<x: INT>) USING iceberg "
            "PARTITIONED BY (p.x) CLUSTERED BY (id) SORTED BY (p.x DESC) INTO 4 BUCKETS"
        )
        loaded_nested = reference_catalog.load_table(f"{ns}.p_nested")
        nested_id_field = next(f.field_id for f in loaded_nested.schema().fields if f.name == "id")
        struct_field = next(f for f in loaded_nested.schema().fields if f.name == "p")
        nested_field_id = struct_field.field_type.fields[0].field_id
        assert [(f.source_id, str(f.transform)) for f in loaded_nested.spec().fields] == [
            (nested_field_id, "identity"),
            (nested_id_field, "bucket[4]"),
        ]
        assert [f.source_id for f in loaded_nested.sort_order().fields] == [nested_field_id]

        with pytest.raises(Exception, match=r"(?i)not found"):
            spark.sql(f"CREATE TABLE {ns}.bad_nested (p STRUCT<x: INT>) USING iceberg PARTITIONED BY (`p.x`)")

        spark.sql(
            f"CREATE TABLE {ns}.nested_sorted (id INT, nested STRUCT<id: INT>) USING iceberg "
            "CLUSTERED BY (id) SORTED BY (nested.id ASC) INTO 4 BUCKETS"
        )
        spark.sql(f"INSERT INTO {ns}.nested_sorted VALUES (1, named_struct('id', 20)), (2, named_struct('id', 10))")
        assert [tuple(r) for r in spark.sql(f"SELECT id, nested.id FROM {ns}.nested_sorted ORDER BY id").collect()] == [
            (1, 20),
            (2, 10),
        ]

        spark.sql(
            f"CREATE TABLE {ns}.literal_sort (id INT, `years(ts)` TIMESTAMP) USING iceberg "
            "CLUSTERED BY (id) SORTED BY (`years(ts)` ASC) INTO 4 BUCKETS"
        )
        loaded_literal_sort = reference_catalog.load_table(f"{ns}.literal_sort")
        literal_col_id = next(f.field_id for f in loaded_literal_sort.schema().fields if f.name == "years(ts)")
        assert [(f.source_id, str(f.transform)) for f in loaded_literal_sort.sort_order().fields] == [
            (literal_col_id, "identity")
        ]
    finally:
        spark.sql(f"DROP NAMESPACE IF EXISTS {ns} CASCADE")
