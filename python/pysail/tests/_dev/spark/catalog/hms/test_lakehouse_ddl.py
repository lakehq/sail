# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""DDL interoperability for Delta and Iceberg tables registered in HMS."""

import json
from decimal import Decimal
from urllib.parse import urlparse

import boto3
import pytest

from pysail.tests._dev.spark.catalog.hms.conftest import _describe_extended_properties, _reference_catalog_table
from pysail.tests._dev.spark.catalog.hms.test_iceberg_catalog_commit import _metadata_location


def test_hms_identifier_fields(spark, jvm_spark, hms_s3_database, hms_s3_env):
    from pysail.testing._dev.spark.ddl import exercise_iceberg_identifier_fields

    table = "identifiers"
    name = f"{hms_s3_database}.{table}"
    reference = f"iceberg.{name}"
    spark.sql(f"CREATE TABLE {name} (id INT NOT NULL, key INT NOT NULL, value STRING) USING iceberg")
    exercise_iceberg_identifier_fields(spark, name)
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    assert jvm_spark.table(reference).count() == 2
    _, stored = _iceberg_metadata(jvm_spark, hms_s3_database, table, hms_s3_env)
    schema = next(s for s in stored["schemas"] if s["schema-id"] == stored["current-schema-id"])
    assert schema["identifier-field-ids"] == [schema["fields"][0]["id"]]
    jvm_spark.sql(f"ALTER TABLE {reference} SET IDENTIFIER FIELDS key")
    spark.sql(f"ALTER TABLE {name} DROP IDENTIFIER FIELDS key")
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    _, stored = _iceberg_metadata(jvm_spark, hms_s3_database, table, hms_s3_env)
    schema = next(s for s in stored["schemas"] if s["schema-id"] == stored["current-schema-id"])
    assert not schema.get("identifier-field-ids")
    jvm_spark.sql(f"INSERT INTO {reference} SELECT 3, 30, 'reference'")
    assert spark.table(name).count() == 3


def _reference_name(database, table, fmt):
    return f"iceberg.{database}.{table}" if fmt == "iceberg" else f"{database}.{table}"


def test_iceberg_schema_follows_reference_changes_after_sail_rename(spark, jvm_spark, hms_s3_database):
    name = f"{hms_s3_database}.schema_evolution"
    reference = f"iceberg.{name}"
    jvm_spark.sql(f"CREATE TABLE {reference} (id INT, value STRING) USING iceberg")
    jvm_spark.sql(f"INSERT INTO {reference} VALUES (1, 'one')")
    spark.sql(f"ALTER TABLE {name} RENAME COLUMN value TO renamed")
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    jvm_spark.sql(f"ALTER TABLE {reference} ADD COLUMNS (fresh INT)")
    jvm_spark.sql(f"INSERT INTO {reference} VALUES (2, 'two', 20)")

    assert [r.col_name for r in spark.sql(f"DESCRIBE TABLE {name}").collect()] == ["id", "renamed", "fresh"]
    spark.sql(f"ALTER TABLE {name} RENAME COLUMN fresh TO newest")
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    expected = [(1, "one", None), (2, "two", 20)]
    assert [tuple(r) for r in spark.table(name).orderBy("id").collect()] == expected
    assert [tuple(r) for r in jvm_spark.sql(f"SELECT * FROM {reference} ORDER BY id").collect()] == expected
    assert jvm_spark.table(reference).columns == ["id", "renamed", "newest"]


@pytest.mark.parametrize("version", [1, 2, 3])
@pytest.mark.parametrize("alterer", ["sail", "spark"])
def test_iceberg_dropped_partition_source_remains_writable(spark, jvm_spark, hms_s3_database, version, alterer):
    name = f"{hms_s3_database}.drop_partition_source"
    reference = f"iceberg.{name}"
    jvm_spark.sql(
        f"CREATE TABLE {reference} (id INT, part INT) USING iceberg "
        f"PARTITIONED BY (part) TBLPROPERTIES ('format-version'='{version}')"
    )
    jvm_spark.sql(f"INSERT INTO {reference} VALUES (1, 10)")
    session, target = (spark, name) if alterer == "sail" else (jvm_spark, reference)
    session.sql(f"ALTER TABLE {target} DROP PARTITION FIELD part")
    session.sql(f"ALTER TABLE {target} DROP COLUMN part")
    session.sql(f"INSERT INTO {target} VALUES (2)")
    session.sql(f"UPDATE {target} SET id=3 WHERE id=1")
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    assert [row.id for row in jvm_spark.sql(f"SELECT * FROM {reference} ORDER BY id").collect()] == [2, 3]
    jvm_spark.sql(f"INSERT INTO {reference} VALUES (4)")
    assert [row.id for row in spark.table(name).orderBy("id").collect()] == [2, 3, 4]
    spark.sql(f"INSERT INTO {name} VALUES (5)")
    assert [row.id for row in spark.table(name).orderBy("id").collect()] == [2, 3, 4, 5]


def _s3_client(env):
    return boto3.client(
        "s3",
        endpoint_url=env["AWS_ENDPOINT"],
        aws_access_key_id=env["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=env["AWS_SECRET_ACCESS_KEY"],
        region_name=env["AWS_REGION"],
    )


def _iceberg_metadata(jvm_spark, database, table, env):
    location = _metadata_location(jvm_spark, database, table)
    url = urlparse(location)
    client = _s3_client(env)
    return location, json.loads(client.get_object(Bucket=url.netloc, Key=url.path.lstrip("/"))["Body"].read())


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
@pytest.mark.parametrize("creator", ["sail", "spark"])
def test_lakehouse_create_alter_drop(spark, jvm_spark, hms_s3_database, fmt, creator):
    table = "ddl_roundtrip"
    name = f"{hms_s3_database}.{table}"
    reference = _reference_name(hms_s3_database, table, fmt)
    properties = "'format-version'='3'" if fmt == "iceberg" else "'delta.enableTypeWidening'='true'"
    create_name = reference if creator == "spark" else name
    create_session = jvm_spark if creator == "spark" else spark
    create_session.sql(
        f"CREATE TABLE {create_name} (id INT, value STRING, part STRING) USING {fmt} "
        f"PARTITIONED BY (part) COMMENT 'lakehouse ddl' TBLPROPERTIES ({properties}, 'custom'='initial')"
    )
    location = _describe_extended_properties(spark, name)["Location"]
    assert spark.table(name).collect() == []
    assert jvm_spark.table(reference).collect() == []
    assert [tuple(r) for r in spark.sql(f"SHOW TBLPROPERTIES {name} ('custom')").collect()] == [("custom", "initial")]
    if fmt == "iceberg":
        assert _reference_catalog_table(jvm_spark, hms_s3_database, table).partitionColumnNames().isEmpty()

    spark.sql(f"INSERT INTO {name} VALUES (1, 'one', 'a')")
    spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('custom'='updated')")
    spark.sql(f"ALTER TABLE {name} ALTER COLUMN id TYPE BIGINT")
    spark.sql(f"ALTER TABLE {name} ALTER COLUMN value SET DEFAULT 'fallback'")
    spark.sql(f"INSERT INTO {name} (id, part) VALUES (2, 'b')")
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    assert {r.key: r.value for r in jvm_spark.sql(f"SHOW TBLPROPERTIES {reference}").collect()}["custom"] == "updated"
    assert {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {name}").collect()}["custom"] == "updated"
    assert spark.table(name).schema["id"].dataType.simpleString() == "bigint"
    if creator == "sail" or fmt == "iceberg":
        assert (
            next(r.data_type for r in spark.sql(f"DESCRIBE TABLE {name}").collect() if r.col_name == "id") == "bigint"
        )
    assert jvm_spark.table(reference).schema["id"].dataType.simpleString() == "bigint"
    assert [(r.id, r.value, r.part) for r in jvm_spark.sql(f"SELECT * FROM {reference} ORDER BY id").collect()] == [
        (1, "one", "a"),
        (2, "fallback", "b"),
    ]
    jvm_spark.sql(f"INSERT INTO {reference} (id, part) VALUES (3, 'c')")
    jvm_spark.sql(f"ALTER TABLE {reference} SET TBLPROPERTIES ('custom'='from-spark')")
    assert [tuple(r) for r in spark.sql(f"SHOW TBLPROPERTIES {name} ('custom')").collect()] == [
        ("custom", "from-spark")
    ]
    assert spark.table(name).where("id = 3").first().value == "fallback"
    spark.sql(f"ALTER TABLE {name} ALTER COLUMN value DROP DEFAULT")
    spark.sql(f"INSERT INTO {name} VALUES (4, DEFAULT, 'd')")
    assert spark.table(name).where("id = 4").first().value is None
    spark.sql(f"ALTER TABLE {name} UNSET TBLPROPERTIES ('custom')")
    spark.sql(f"ALTER TABLE {name} UNSET TBLPROPERTIES IF EXISTS ('absent')")
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    assert "custom" not in {r.key: r.value for r in jvm_spark.sql(f"SHOW TBLPROPERTIES {reference}").collect()}
    assert "custom" not in {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {name}").collect()}

    spark.sql(f"DROP TABLE {name}")
    spark.sql(f"DROP TABLE IF EXISTS {name}")
    assert not spark.catalog.tableExists(name)
    # HMS DROP removes the registration; both formats remain readable by location.
    assert spark.read.format(fmt).load(location).count() == 4


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_lakehouse_ctas_register_and_if_not_exists(spark, jvm_spark, hms_s3_database, fmt):
    name = f"{hms_s3_database}.ctas"
    partitioning = "PARTITIONED BY (bucket(4, id))" if fmt == "iceberg" else ""
    spark.sql(f"CREATE TABLE {name} USING {fmt} {partitioning} AS SELECT 1 AS id, 'a' AS value")
    location = _describe_extended_properties(spark, name)["Location"]
    spark.sql(f"CREATE TABLE IF NOT EXISTS {name} (different INT) USING {fmt}")
    assert [tuple(r) for r in spark.table(name).collect()] == [(1, "a")]
    with pytest.raises(Exception, match="already exists"):
        spark.sql(f"CREATE TABLE {name} (different INT) USING {fmt}")
    spark.sql(f"DROP TABLE {name}")
    spark.sql(f"CREATE TABLE {name} USING {fmt} LOCATION '{location}'")
    assert [(r.col_name, r.data_type) for r in spark.sql(f"DESCRIBE TABLE {name}").collect()][:2] == [
        ("id", "int"),
        ("value", "string"),
    ]
    spark.sql(f"INSERT INTO {name} VALUES (2, 'b')")
    reference = _reference_name(hms_s3_database, "ctas", fmt)
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    assert [tuple(r) for r in jvm_spark.sql(f"SELECT * FROM {reference} ORDER BY id").collect()] == [(1, "a"), (2, "b")]


def test_iceberg_partition_transforms_and_metadata_ddl(spark, jvm_spark, hms_s3_database, hms_s3_env):
    table = "transforms"
    name = f"{hms_s3_database}.{table}"
    reference = f"iceberg.{name}"
    spark.sql(f"CREATE TABLE {name} (id INT, value STRING) USING iceberg PARTITIONED BY (bucket(4, id))")
    before, initial = _iceberg_metadata(jvm_spark, hms_s3_database, table, hms_s3_env)
    spark.sql(f"INSERT INTO {name} VALUES (1, 'a'), (2, 'b')")
    inserted_location, inserted = _iceberg_metadata(jvm_spark, hms_s3_database, table, hms_s3_env)
    url = urlparse(inserted_location)
    # A failed writer may leave a higher-numbered metadata file that was never committed.
    orphan = dict(inserted, properties={"uncommitted": "true"})
    _s3_client(hms_s3_env).put_object(
        Bucket=url.netloc,
        Key=f"{url.path.lstrip('/').rsplit('/', 1)[0]}/99999-uncommitted.metadata.json",
        Body=json.dumps(orphan).encode(),
    )
    spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('custom'='v')")
    after, metadata = _iceberg_metadata(jvm_spark, hms_s3_database, table, hms_s3_env)
    assert before != after
    assert metadata["table-uuid"] == initial["table-uuid"]
    assert metadata["partition-specs"] == initial["partition-specs"]
    assert metadata["partition-specs"][0]["fields"][0]["transform"] == "bucket[4]"
    assert metadata["properties"]["custom"] == "v"
    assert "uncommitted" not in metadata["properties"]
    assert metadata["current-snapshot-id"] == inserted["current-snapshot-id"]
    assert metadata["schemas"] == inserted["schemas"]
    assert metadata["metadata-log"][-1]["metadata-file"].startswith("s3://")
    assert not _reference_catalog_table(jvm_spark, hms_s3_database, table).partitionColumnNames().nonEmpty()
    assert [tuple(r) for r in jvm_spark.sql(f"SELECT * FROM {reference} ORDER BY id").collect()] == [(1, "a"), (2, "b")]
    jvm_spark.sql(f"ALTER TABLE {reference} ALTER COLUMN id TYPE BIGINT")
    assert spark.table(name).schema["id"].dataType.simpleString() == "bigint"
    assert next(r.data_type for r in spark.sql(f"DESCRIBE TABLE {name}").collect() if r.col_name == "id") == "bigint"


def test_iceberg_invalid_alter_preserves_committed_metadata(spark, jvm_spark, hms_s3_database, hms_s3_env):
    table = "invalid_ddl"
    name = f"{hms_s3_database}.{table}"
    spark.sql(f"CREATE TABLE {name} (id INT) USING iceberg")
    before, _ = _iceberg_metadata(jvm_spark, hms_s3_database, table, hms_s3_env)
    for operation, error in [
        ("ALTER COLUMN id TYPE STRING", "Cannot change Iceberg column"),
        ("ALTER COLUMN id SET DEFAULT 1", "format-version=3"),
        ("UNSET TBLPROPERTIES ('absent')", "not set"),
        ("SET TBLPROPERTIES ('metadata_location'='s3://invalid/metadata.json')", "reserved property"),
        ("SET TBLPROPERTIES ('spark.sql.sources.provider'='delta')", "Spark-internal"),
    ]:
        with pytest.raises(Exception, match=error):
            spark.sql(f"ALTER TABLE {name} {operation}")
        assert _metadata_location(jvm_spark, hms_s3_database, table) == before
    spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('format-version'='3')")
    spark.sql(f"ALTER TABLE {name} ALTER COLUMN id SET DEFAULT 7")
    spark.sql(f"INSERT INTO {name} VALUES (DEFAULT)")
    assert jvm_spark.table(f"iceberg.{name}").first().id == 7


def test_iceberg_type_promotion_preserves_defaults(spark, jvm_spark, hms_s3_database, hms_s3_env):
    table = "promote_defaults"
    name = f"{hms_s3_database}.{table}"
    reference = f"iceberg.{name}"
    jvm_spark.sql(
        f"CREATE TABLE {reference} (score FLOAT, amount DECIMAL(9, 2)) "
        "USING iceberg TBLPROPERTIES ('format-version'='3')"
    )
    iceberg = jvm_spark._jvm.org.apache.iceberg  # noqa: SLF001  # noqa: SLF001
    iceberg_table = iceberg.spark.Spark3Util.loadIcebergTable(jvm_spark._jsparkSession, reference)  # noqa: SLF001
    # Spark SQL cannot create initial defaults; the reference Iceberg API can.
    iceberg_table.updateSchema().addColumn(
        "id", iceberg.types.Types.IntegerType.get(), iceberg.expressions.Literal.of(7)
    ).commit()
    _, before = _iceberg_metadata(jvm_spark, hms_s3_database, table, hms_s3_env)
    spark.sql(f"ALTER TABLE {name} ALTER COLUMN id SET DEFAULT 9")
    spark.sql(f"ALTER TABLE {name} ALTER COLUMN score SET DEFAULT 1.5")
    spark.sql(f"ALTER TABLE {name} ALTER COLUMN amount SET DEFAULT 12.34")
    for column, target in [("id", "BIGINT"), ("score", "DOUBLE"), ("amount", "DECIMAL(18, 2)")]:
        spark.sql(f"ALTER TABLE {name} ALTER COLUMN {column} TYPE {target}")
    _, after = _iceberg_metadata(jvm_spark, hms_s3_database, table, hms_s3_env)
    fields = next(s["fields"] for s in after["schemas"] if s["schema-id"] == after["current-schema-id"])
    original_fields = next(s["fields"] for s in before["schemas"] if s["schema-id"] == before["current-schema-id"])
    assert [f["id"] for f in fields] == [f["id"] for f in original_fields]
    assert [f.get("initial-default") for f in fields] == [f.get("initial-default") for f in original_fields]
    assert {f["name"]: f["write-default"] for f in fields} == {"id": 9, "score": 1.5, "amount": "12.34"}
    spark.sql(f"INSERT INTO {name} VALUES (DEFAULT, DEFAULT, DEFAULT)")
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    assert [tuple(r) for r in jvm_spark.sql(f"SELECT id, score, amount FROM {reference}").collect()] == [
        (9, 1.5, Decimal("12.34"))
    ]
    jvm_spark.sql(f"INSERT INTO {reference} VALUES (DEFAULT, DEFAULT, DEFAULT)")
    assert [tuple(r) for r in spark.sql(f"SELECT id, score, amount FROM {name}").collect()] == [
        (9, 1.5, Decimal("12.34"))
    ] * 2


def test_iceberg_typed_default_interoperability(spark, jvm_spark, hms_s3_database, hms_s3_env):
    table = "typed_defaults"
    name = f"{hms_s3_database}.{table}"
    reference = f"iceberg.{name}"
    spark.sql(
        f"CREATE TABLE {name} (id INT, amount DECIMAL(5, 2), d DATE, ts TIMESTAMP_NTZ) "
        "USING iceberg TBLPROPERTIES ('format-version'='3')"
    )
    for column, expression in [
        ("amount", "1.235"),
        ("d", "DATE '2026-01-02'"),
        ("ts", "TIMESTAMP_NTZ '2026-01-02 03:04:05.123456'"),
    ]:
        spark.sql(f"ALTER TABLE {name} ALTER COLUMN {column} SET DEFAULT {expression}")
    before, metadata = _iceberg_metadata(jvm_spark, hms_s3_database, table, hms_s3_env)
    fields = next(s["fields"] for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
    with pytest.raises(Exception, match="Decimal literal cannot be represented"):
        spark.sql(f"ALTER TABLE {name} ALTER COLUMN amount SET DEFAULT 100000")
    assert _metadata_location(jvm_spark, hms_s3_database, table) == before
    spark.sql(f"INSERT INTO {name} (id) VALUES (1)")
    expected = tuple(
        jvm_spark.sql(
            "SELECT CAST(1.235 AS DECIMAL(5, 2)), DATE '2026-01-02', TIMESTAMP_NTZ '2026-01-02 03:04:05.123456'"
        ).first()
    )
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    assert [tuple(r) for r in jvm_spark.sql(f"SELECT amount, d, ts FROM {reference}").collect()] == [expected]

    iceberg = jvm_spark._jvm.org.apache.iceberg  # noqa: SLF001  # noqa: SLF001
    iceberg_table = iceberg.spark.Spark3Util.loadIcebergTable(jvm_spark._jsparkSession, reference)  # noqa: SLF001
    # The Iceberg API accepts typed values; Spark SQL resolves and casts its default expressions first.
    update = iceberg_table.updateSchema()
    for column, value in [("amount", Decimal("1.24")), ("d", "2026-01-02"), ("ts", "2026-01-02T03:04:05.123456")]:
        update.updateColumnDefault(column, iceberg.expressions.Literal.of(value))
    update.commit()
    _, metadata = _iceberg_metadata(jvm_spark, hms_s3_database, table, hms_s3_env)
    reference_fields = next(s["fields"] for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
    assert reference_fields == fields
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    jvm_spark.sql(f"INSERT INTO {reference} (id) VALUES (2)")
    assert [tuple(r) for r in spark.sql(f"SELECT amount, d, ts FROM {name}").collect()] == [expected, expected]


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_lakehouse_column_changes(spark, jvm_spark, hms_s3_database, fmt):
    from pysail.testing._dev.spark.ddl import exercise_lakehouse_column_changes

    name = f"{hms_s3_database}.column_changes"
    reference = _reference_name(hms_s3_database, "column_changes", fmt)
    properties = "TBLPROPERTIES ('delta.columnMapping.mode'='name')" if fmt == "delta" else ""
    spark.sql(f"CREATE TABLE {name} (id INT, value STRING) USING {fmt} {properties}")
    exercise_lakehouse_column_changes(spark, name)
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    assert [tuple(row) for row in jvm_spark.sql(f"SELECT * FROM {reference} ORDER BY id").collect()] == [
        ("one", 1),
        ("two", 2),
    ]
    assert jvm_spark.table(reference).schema["renamed"].metadata["comment"] == "renamed column"


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_lakehouse_table_rename(spark, jvm_spark, hms_s3_database, fmt):
    database = hms_s3_database
    table = f"{database}.rename_source"
    target = f"{database}.rename_target"
    reference = f"iceberg.{target}" if fmt == "iceberg" else target
    spark.sql(f"CREATE TABLE {table} (id INT) USING {fmt}")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    spark.sql(f"ALTER TABLE {table} RENAME TO rename_target")
    assert not spark.catalog.tableExists(table)
    assert jvm_spark.sql(f"SELECT id FROM {reference}").first().id == 1
    spark.sql(f"INSERT INTO {target} VALUES (2)")
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    assert [r.id for r in jvm_spark.sql(f"SELECT id FROM {reference} ORDER BY id").collect()] == [1, 2]


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_lakehouse_replace_columns(spark, jvm_spark, hms_s3_database, fmt):
    from pysail.testing._dev.spark.ddl import exercise_lakehouse_replace_columns

    name = f"{hms_s3_database}.replace_columns"
    reference = _reference_name(hms_s3_database, "replace_columns", fmt)
    properties = "TBLPROPERTIES ('delta.columnMapping.mode'='name')" if fmt == "delta" else ""
    spark.sql(f"CREATE TABLE {name} (id INT, value STRING) USING {fmt} {properties}")
    expected = exercise_lakehouse_replace_columns(spark, name, fmt)
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    assert [tuple(row) for row in jvm_spark.sql(f"SELECT * FROM {reference} ORDER BY id").collect()] == expected
    assert jvm_spark.table(reference).schema["value"].metadata["comment"] == "123"


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_lakehouse_set_location(spark, jvm_spark, hms_s3_database, fmt):
    name = f"{hms_s3_database}.location_source"
    reference = _reference_name(hms_s3_database, "location_source", fmt)
    spark.sql(f"CREATE TABLE {name} (id INT) USING {fmt}")
    spark.sql(f"INSERT INTO {name} VALUES (1)")
    old_location = _describe_extended_properties(spark, name)["Location"]
    if fmt == "delta":
        target = f"{hms_s3_database}.location_target"
        spark.sql(f"CREATE TABLE {target} (id INT) USING delta")
        spark.sql(f"INSERT INTO {target} VALUES (2)")
        new_location = _describe_extended_properties(spark, target)["Location"]
        first = 2
    else:
        new_location = old_location + "_moved"
        first = 1
    spark.sql(f"ALTER TABLE {name} SET LOCATION '{new_location}'")
    assert _describe_extended_properties(spark, name)["Location"].rstrip("/") == new_location.rstrip("/")
    spark.sql(f"INSERT INTO {name} VALUES (3)")
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    assert [r.id for r in jvm_spark.sql(f"SELECT id FROM {reference} ORDER BY id").collect()] == [first, 3]
    jvm_spark.sql(f"INSERT INTO {reference} VALUES (4)")
    assert [r.id for r in spark.table(name).orderBy("id").collect()] == [first, 3, 4]
    if fmt == "iceberg":
        iceberg = jvm_spark._jvm.org.apache.iceberg  # noqa: SLF001
        loaded = iceberg.spark.Spark3Util.loadIcebergTable(jvm_spark._jsparkSession, reference)  # noqa: SLF001
        assert loaded.location().rstrip("/") == new_location.rstrip("/")
    # Verify the same catalog operation in the reference runtime, then write through Sail.
    reference_location = old_location if fmt == "delta" else new_location + "_reference"
    jvm_spark.sql(f"ALTER TABLE {reference} SET LOCATION '{reference_location}'")
    spark.sql(f"INSERT INTO {name} VALUES (5)")
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    expected = [1, 5] if fmt == "delta" else [1, 3, 4, 5]
    assert [r.id for r in jvm_spark.sql(f"SELECT id FROM {reference} ORDER BY id").collect()] == expected


def test_iceberg_write_order(spark, jvm_spark, hms_s3_database, hms_s3_env):
    from pysail.testing._dev.spark.ddl import exercise_iceberg_write_order

    name = f"{hms_s3_database}.write_order"
    reference = f"iceberg.{name}"
    spark.sql(f"CREATE TABLE {name} (id INT, value INT) USING iceberg")
    exercise_iceberg_write_order(spark, name)
    _, metadata = _iceberg_metadata(jvm_spark, hms_s3_database, "write_order", hms_s3_env)
    order_id = metadata["default-sort-order-id"]
    assert order_id != 0
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    assert jvm_spark.sql(f"SELECT * FROM {reference}").count() == 4
    jvm_spark.sql(f"ALTER TABLE {reference} WRITE UNORDERED")
    jvm_spark.sql(f"ALTER TABLE {reference} WRITE ORDERED BY id DESC NULLS LAST, value ASC")
    _, reference_metadata = _iceberg_metadata(jvm_spark, hms_s3_database, "write_order", hms_s3_env)
    assert reference_metadata["default-sort-order-id"] == order_id
    assert reference_metadata["sort-orders"] == metadata["sort-orders"]
    spark.sql(f"INSERT INTO {name} VALUES (5, 5)")
    assert spark.table(name).count() == 5


def test_iceberg_partition_evolution(spark, jvm_spark, hms_s3_database, hms_s3_env):
    from pysail.testing._dev.spark.ddl import exercise_iceberg_partition_evolution

    name = f"{hms_s3_database}.partition_evolution"
    reference = f"iceberg.{name}"
    spark.sql(f"CREATE TABLE {name} (id INT, part STRING) USING iceberg PARTITIONED BY (part)")
    exercise_iceberg_partition_evolution(spark, name)
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    assert [tuple(r) for r in jvm_spark.sql(f"SELECT * FROM {reference} ORDER BY id").collect()] == [
        (1, "zz"),
        (3, "updated"),
        (4, "longer"),
    ]
    _, metadata = _iceberg_metadata(jvm_spark, hms_s3_database, "partition_evolution", hms_s3_env)
    jvm_spark.sql(f"ALTER TABLE {reference} ADD PARTITION FIELD bucket(4, id) AS id_bucket")
    spark.sql(f"INSERT INTO {name} VALUES (5, 'after')")
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    assert jvm_spark.sql(f"SELECT * FROM {reference}").count() == 4
    _, updated = _iceberg_metadata(jvm_spark, hms_s3_database, "partition_evolution", hms_s3_env)
    assert updated["partition-specs"][: len(metadata["partition-specs"])] == metadata["partition-specs"]


def test_iceberg_v2_merge_on_read_update(spark, jvm_spark, hms_s3_database):
    name = f"{hms_s3_database}.mor_update"
    reference = f"iceberg.{name}"
    spark.sql(
        f"CREATE TABLE {name} (id INT, value INT) USING iceberg PARTITIONED BY (bucket(2, id)) TBLPROPERTIES ('format-version'='2', 'write.update.mode'='merge-on-read')"
    )
    spark.sql(f"INSERT INTO {name} VALUES (1, 10), (2, 20), (3, 30)")
    spark.sql(f"UPDATE {name} SET value=value+1 WHERE id<=2")
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    assert [tuple(r) for r in jvm_spark.sql(f"SELECT * FROM {reference} ORDER BY id").collect()] == [
        (1, 11),
        (2, 21),
        (3, 30),
    ]
    jvm_spark.sql(f"UPDATE {reference} SET value=value+1 WHERE id>=2")
    assert [tuple(r) for r in spark.sql(f"SELECT * FROM {name} ORDER BY id").collect()] == [(1, 11), (2, 22), (3, 31)]


def _iceberg_field_ids(schema_obj, prefix=""):
    ids = {}
    if isinstance(schema_obj, dict):
        if schema_obj.get("type") == "struct":
            for field in schema_obj["fields"]:
                path = f"{prefix}.{field['name']}" if prefix else field["name"]
                ids[path] = field["id"]
                ids.update(_iceberg_field_ids(field["type"], path))
        elif schema_obj.get("type") == "list":
            elem_path = f"{prefix}.element"
            ids[elem_path] = schema_obj["element-id"]
            ids.update(_iceberg_field_ids(schema_obj["element"], elem_path))
        elif schema_obj.get("type") == "map":
            key_path = f"{prefix}.key"
            val_path = f"{prefix}.value"
            ids[key_path] = schema_obj["key-id"]
            ids[val_path] = schema_obj["value-id"]
            ids.update(_iceberg_field_ids(schema_obj["key"], key_path))
            ids.update(_iceberg_field_ids(schema_obj["value"], val_path))
    return ids


def _delta_latest_metadata(location, env):
    parsed = urlparse(location)
    bucket = parsed.netloc
    prefix = f"{parsed.path.lstrip('/').rstrip('/')}/_delta_log/"
    client = _s3_client(env)
    keys = sorted(
        obj["Key"]
        for obj in client.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", [])
        if obj["Key"].endswith(".json") and not obj["Key"].endswith(".checkpoint.json")
    )
    assert keys, f"No Delta log JSON files found under {location}"
    latest_version = int(keys[-1].rsplit("/", 1)[-1].split(".", 1)[0])
    metadata = None
    for key in keys:
        body = client.get_object(Bucket=bucket, Key=key)["Body"].read().decode()
        for line in body.splitlines():
            action = json.loads(line)
            if "metaData" in action:
                metadata = action["metaData"]
    assert metadata is not None
    return latest_version, metadata, json.loads(metadata["schemaString"])


def _delta_column_mapping(schema_obj, prefix=""):
    mapping = {}
    if isinstance(schema_obj, dict):
        if schema_obj.get("type") == "struct":
            for field in schema_obj["fields"]:
                path = f"{prefix}.{field['name']}" if prefix else field["name"]
                meta = field.get("metadata", {})
                mapping[path] = (
                    meta.get("delta.columnMapping.id"),
                    meta.get("delta.columnMapping.physicalName"),
                )
                mapping.update(_delta_column_mapping(field["type"], path))
        elif schema_obj.get("type") == "array":
            mapping.update(_delta_column_mapping(schema_obj["elementType"], f"{prefix}.element"))
        elif schema_obj.get("type") == "map":
            mapping.update(_delta_column_mapping(schema_obj["keyType"], f"{prefix}.key"))
            mapping.update(_delta_column_mapping(schema_obj["valueType"], f"{prefix}.value"))
    return mapping


@pytest.mark.parametrize("creator", ["sail", "spark"])
def test_hms_iceberg_nested_type_widening(spark, jvm_spark, hms_s3_database, hms_s3_env, creator):
    table = f"iceberg_nested_widen_{creator}"
    name = f"{hms_s3_database}.{table}"
    reference = f"iceberg.{name}"
    create_session, create_target = (jvm_spark, reference) if creator == "spark" else (spark, name)
    create_session.sql(
        f"CREATE TABLE {create_target} ("
        "id INT, "
        "s STRUCT<a: INT, f: FLOAT, d: DECIMAL(5, 2), keep: STRING>, "
        "arr ARRAY<INT>, "
        "arr_struct ARRAY<STRUCT<x: INT, label: STRING>>, "
        "m MAP<INT, FLOAT>, "
        "m_nested MAP<STRUCT<k: INT>, ARRAY<STRUCT<v: DECIMAL(6, 2)>>>"
        ") USING iceberg"
    )
    create_session.sql(
        f"INSERT INTO {create_target} SELECT "
        "1, "
        "named_struct('a', 10, 'f', CAST(1.5 AS FLOAT), 'd', CAST(12.34 AS DECIMAL(5, 2)), 'keep', 'init'), "
        "array(1, 2), "
        "array(named_struct('x', 3, 'label', 'first')), "
        "map(1, CAST(2.5 AS FLOAT)), "
        "map(named_struct('k', 7), array(named_struct('v', CAST(45.67 AS DECIMAL(6, 2)))))"
    )

    _, before_meta = _iceberg_metadata(jvm_spark, hms_s3_database, table, hms_s3_env)
    before_schema = next(s for s in before_meta["schemas"] if s["schema-id"] == before_meta["current-schema-id"])
    before_ids = _iceberg_field_ids(before_schema)
    before_last_col_id = before_meta["last-column-id"]

    for column, target_type in [
        ("s.a", "BIGINT"),
        ("s.f", "DOUBLE"),
        ("s.d", "DECIMAL(12, 2)"),
        ("arr.element", "BIGINT"),
        ("arr_struct.element.x", "BIGINT"),
        ("m.value", "DOUBLE"),
        ("m_nested.value.element.v", "DECIMAL(14, 2)"),
    ]:
        spark.sql(f"ALTER TABLE {name} ALTER COLUMN {column} TYPE {target_type}")

    after_loc, after_meta = _iceberg_metadata(jvm_spark, hms_s3_database, table, hms_s3_env)
    after_schema = next(s for s in after_meta["schemas"] if s["schema-id"] == after_meta["current-schema-id"])
    assert _iceberg_field_ids(after_schema) == before_ids
    assert after_meta["last-column-id"] == before_last_col_id

    # Verify HMS catalog schema and Spark client schema match the widened Iceberg types.
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    expected_types = {
        "s": "struct<a:bigint,f:double,d:decimal(12,2),keep:string>",
        "arr": "array<bigint>",
        "arr_struct": "array<struct<x:bigint,label:string>>",
        "m": "map<int,double>",
        "m_nested": "map<struct<k:int>,array<struct<v:decimal(14,2)>>>",
    }
    hms_schema_fields = {
        field.name(): field.dataType().simpleString()
        for field in _reference_catalog_table(jvm_spark, hms_s3_database, table).schema().fields()
    }
    sail_schema_fields = {f.name: f.dataType.simpleString() for f in spark.table(name).schema.fields}
    spark_schema_fields = {f.name: f.dataType.simpleString() for f in jvm_spark.table(reference).schema.fields}
    for col, expected in expected_types.items():
        assert hms_schema_fields[col] == expected
        assert sail_schema_fields[col] == expected
        assert spark_schema_fields[col] == expected

    # Insert wide values from Sail and from Spark, then verify full readback from both engines.
    spark.sql(
        f"INSERT INTO {name} SELECT "
        "2, "
        "named_struct('a', 3000000000L, 'f', 3.25D, 'd', CAST(1234567890.12 AS DECIMAL(12, 2)), 'keep', 'sail'), "
        "array(3000000001L, 3000000002L), "
        "array(named_struct('x', 3000000003L, 'label', 'second')), "
        "map(2, 4.75D), "
        "map(named_struct('k', 8), array(named_struct('v', CAST(987654321012.34 AS DECIMAL(14, 2)))))"
    )
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    jvm_spark.sql(
        f"INSERT INTO {reference} SELECT "
        "3, "
        "named_struct('a', 4000000000L, 'f', 6.5D, 'd', CAST(2345678901.23 AS DECIMAL(12, 2)), 'keep', 'spark'), "
        "array(4000000001L), "
        "array(named_struct('x', 4000000002L, 'label', 'third')), "
        "map(3, 8.125D), "
        "map(named_struct('k', 9), array(named_struct('v', CAST(111111111111.11 AS DECIMAL(14, 2)))))"
    )

    def _normalize_rows(rows):
        return [
            (
                r.id,
                (r.s.a, r.s.f, r.s.d, r.s.keep),
                list(r.arr),
                [(item.x, item.label) for item in r.arr_struct],
                dict(r.m),
                {(k.k,): [v.v for v in vals] for k, vals in r.m_nested.items()},
            )
            for r in rows
        ]

    expected_rows = [
        (
            1,
            (10, 1.5, Decimal("12.34"), "init"),
            [1, 2],
            [(3, "first")],
            {1: 2.5},
            {(7,): [Decimal("45.67")]},
        ),
        (
            2,
            (3000000000, 3.25, Decimal("1234567890.12"), "sail"),
            [3000000001, 3000000002],
            [(3000000003, "second")],
            {2: 4.75},
            {(8,): [Decimal("987654321012.34")]},
        ),
        (
            3,
            (4000000000, 6.5, Decimal("2345678901.23"), "spark"),
            [4000000001],
            [(4000000002, "third")],
            {3: 8.125},
            {(9,): [Decimal("111111111111.11")]},
        ),
    ]
    assert _normalize_rows(spark.sql(f"SELECT * FROM {name} ORDER BY id").collect()) == expected_rows
    assert _normalize_rows(jvm_spark.sql(f"SELECT * FROM {reference} ORDER BY id").collect()) == expected_rows

    # Unsafe, narrowing, incompatible, map-key, and non-leaf nested alterations must be rejected.
    before_reject_loc = _metadata_location(jvm_spark, hms_s3_database, table)
    assert before_reject_loc != after_loc  # Inserts advanced metadata
    for invalid_alter, error in [
        ("ALTER COLUMN m.key TYPE BIGINT", r"(?i)map keys"),
        ("ALTER COLUMN m_nested.key.k TYPE BIGINT", r"(?i)map keys"),
        ("ALTER COLUMN s.a TYPE INT", r"(?i)cannot change iceberg column"),
        ("ALTER COLUMN s.a TYPE SMALLINT", r"(?i)not supported|cannot change"),
        ("ALTER COLUMN s.f TYPE FLOAT", r"(?i)cannot change iceberg column"),
        ("ALTER COLUMN s.d TYPE DECIMAL(10, 2)", r"(?i)cannot change iceberg column"),
        ("ALTER COLUMN s.d TYPE DECIMAL(14, 3)", r"(?i)cannot change iceberg column"),
        ("ALTER COLUMN arr.element TYPE INT", r"(?i)cannot change iceberg column"),
        ("ALTER COLUMN arr.element TYPE DOUBLE", r"(?i)cannot change iceberg column"),
        ("ALTER COLUMN m.value TYPE FLOAT", r"(?i)cannot change iceberg column"),
        ("ALTER COLUMN m.value TYPE STRING", r"(?i)cannot change iceberg column"),
        ("ALTER COLUMN s.keep TYPE BIGINT", r"(?i)cannot change iceberg column"),
        (
            "ALTER COLUMN s TYPE STRUCT<a: BIGINT, f: DOUBLE, d: DECIMAL(12, 2), keep: STRING>",
            r"(?i)primitive|cannot update",
        ),
        ("ALTER COLUMN arr TYPE ARRAY<BIGINT>", r"(?i)primitive|cannot update"),
    ]:
        with pytest.raises(Exception, match=error):
            spark.sql(f"ALTER TABLE {name} {invalid_alter}")
        assert _metadata_location(jvm_spark, hms_s3_database, table) == before_reject_loc


@pytest.mark.parametrize("creator", ["sail", "spark"])
def test_hms_delta_nested_type_widening(spark, jvm_spark, hms_s3_database, hms_s3_env, creator):
    table = f"delta_nested_widen_{creator}"
    name = f"{hms_s3_database}.{table}"
    reference = name
    create_session = jvm_spark if creator == "spark" else spark
    create_session.sql(
        f"CREATE TABLE {name} ("
        "id INT, "
        "s STRUCT<a: TINYINT, f: FLOAT, d: DECIMAL(5, 2), i2d: INT, i2dec: INT, dt: DATE, keep: STRING>, "
        "arr ARRAY<SMALLINT>, "
        "arr_struct ARRAY<STRUCT<x: INT, label: STRING>>, "
        "m MAP<TINYINT, SMALLINT>, "
        "m_nested MAP<INT, ARRAY<STRUCT<v: DECIMAL(6, 2)>>>"
        ") USING delta "
        "TBLPROPERTIES ("
        "'delta.columnMapping.mode'='name', "
        "'delta.enableTypeWidening'='true', "
        "'delta.feature.timestampNtz'='supported'"
        ")"
    )
    location = _describe_extended_properties(spark, name)["Location"]
    create_session.sql(
        f"INSERT INTO {name} SELECT "
        "1, "
        "named_struct('a', CAST(10 AS TINYINT), 'f', CAST(1.5 AS FLOAT), "
        "'d', CAST(12.34 AS DECIMAL(5, 2)), 'i2d', 42, 'i2dec', 77, "
        "'dt', DATE '2026-01-02', 'keep', 'init'), "
        "array(CAST(1 AS SMALLINT), CAST(2 AS SMALLINT)), "
        "array(named_struct('x', 3, 'label', 'first')), "
        "map(CAST(4 AS TINYINT), CAST(5 AS SMALLINT)), "
        "map(7, array(named_struct('v', CAST(45.67 AS DECIMAL(6, 2)))))"
    )

    _, before_meta, before_schema = _delta_latest_metadata(location, hms_s3_env)
    before_mapping = _delta_column_mapping(before_schema)
    before_max_col_id = before_meta["configuration"]["delta.columnMapping.maxColumnId"]
    assert all(col_id is not None and phys is not None for col_id, phys in before_mapping.values())

    for column, target_type in [
        ("s.a", "BIGINT"),
        ("s.f", "DOUBLE"),
        ("s.d", "DECIMAL(12, 4)"),
        ("s.i2d", "DOUBLE"),
        ("s.i2dec", "DECIMAL(12, 2)"),
        ("s.dt", "TIMESTAMP_NTZ"),
        ("arr.element", "BIGINT"),
        ("arr_struct.element.x", "BIGINT"),
        ("m.key", "BIGINT"),
        ("m.value", "BIGINT"),
        ("m_nested.key", "BIGINT"),
        ("m_nested.value.element.v", "DECIMAL(14, 4)"),
    ]:
        spark.sql(f"ALTER TABLE {name} ALTER COLUMN {column} TYPE {target_type}")

    _, after_meta, after_schema = _delta_latest_metadata(location, hms_s3_env)
    assert _delta_column_mapping(after_schema) == before_mapping
    assert after_meta["configuration"]["delta.columnMapping.maxColumnId"] == before_max_col_id

    # Verify delta.typeChanges metadata is recorded on the nearest ancestor StructField.
    fields_by_name = {f["name"]: f for f in after_schema["fields"]}
    s_fields = {f["name"]: f for f in fields_by_name["s"]["type"]["fields"]}
    assert s_fields["a"]["metadata"]["delta.typeChanges"] == [{"fromType": "byte", "toType": "long"}]
    assert s_fields["f"]["metadata"]["delta.typeChanges"] == [{"fromType": "float", "toType": "double"}]
    assert s_fields["d"]["metadata"]["delta.typeChanges"] == [{"fromType": "decimal(5,2)", "toType": "decimal(12,4)"}]
    assert s_fields["i2d"]["metadata"]["delta.typeChanges"] == [{"fromType": "integer", "toType": "double"}]
    assert s_fields["i2dec"]["metadata"]["delta.typeChanges"] == [{"fromType": "integer", "toType": "decimal(12,2)"}]
    assert s_fields["dt"]["metadata"]["delta.typeChanges"] == [{"fromType": "date", "toType": "timestamp_ntz"}]
    assert fields_by_name["arr"]["metadata"]["delta.typeChanges"] == [
        {"fromType": "short", "toType": "long", "fieldPath": "element"}
    ]
    arr_struct_fields = {f["name"]: f for f in fields_by_name["arr_struct"]["type"]["elementType"]["fields"]}
    assert arr_struct_fields["x"]["metadata"]["delta.typeChanges"] == [{"fromType": "integer", "toType": "long"}]
    assert fields_by_name["m"]["metadata"]["delta.typeChanges"] == [
        {"fromType": "byte", "toType": "long", "fieldPath": "key"},
        {"fromType": "short", "toType": "long", "fieldPath": "value"},
    ]
    assert fields_by_name["m_nested"]["metadata"]["delta.typeChanges"] == [
        {"fromType": "integer", "toType": "long", "fieldPath": "key"}
    ]
    m_nested_val_fields = {
        f["name"]: f for f in fields_by_name["m_nested"]["type"]["valueType"]["elementType"]["fields"]
    }
    assert m_nested_val_fields["v"]["metadata"]["delta.typeChanges"] == [
        {"fromType": "decimal(6,2)", "toType": "decimal(14,4)"}
    ]

    # Verify HMS catalog schema (for Sail-created tables) and Spark client schema match widened types.
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    expected_types = {
        "s": "struct<a:bigint,f:double,d:decimal(12,4),i2d:double,i2dec:decimal(12,2),dt:timestamp_ntz,keep:string>",
        "arr": "array<bigint>",
        "arr_struct": "array<struct<x:bigint,label:string>>",
        "m": "map<bigint,bigint>",
        "m_nested": "map<bigint,array<struct<v:decimal(14,4)>>>",
    }
    sail_schema_fields = {f.name: f.dataType.simpleString() for f in spark.table(name).schema.fields}
    spark_schema_fields = {f.name: f.dataType.simpleString() for f in jvm_spark.table(reference).schema.fields}
    for col, expected in expected_types.items():
        assert sail_schema_fields[col] == expected
        assert spark_schema_fields[col] == expected
    if creator == "sail":
        hms_schema_fields = {
            field.name(): field.dataType().simpleString()
            for field in _reference_catalog_table(jvm_spark, hms_s3_database, table).schema().fields()
        }
        for col, expected in expected_types.items():
            assert hms_schema_fields[col] == expected

    # Insert wide values from Sail and Spark and verify full readback across both engines.
    spark.sql(
        f"INSERT INTO {name} SELECT "
        "2, "
        "named_struct('a', 3000000000L, 'f', 3.25D, 'd', CAST(12345678.1234 AS DECIMAL(12, 4)), "
        "'i2d', 12.5D, 'i2dec', CAST(1234567890.25 AS DECIMAL(12, 2)), "
        "'dt', TIMESTAMP_NTZ '2026-02-03 04:05:06', 'keep', 'sail'), "
        "array(3000000001L, 3000000002L), "
        "array(named_struct('x', 3000000003L, 'label', 'second')), "
        "map(3000000004L, 3000000005L), "
        "map(3000000006L, array(named_struct('v', CAST(9876543210.1234 AS DECIMAL(14, 4)))))"
    )
    jvm_spark.sql(f"REFRESH TABLE {reference}")
    jvm_spark.sql(
        f"INSERT INTO {reference} SELECT "
        "3, "
        "named_struct('a', 4000000000L, 'f', 6.5D, 'd', CAST(23456789.5678 AS DECIMAL(12, 4)), "
        "'i2d', 99.75D, 'i2dec', CAST(2345678901.50 AS DECIMAL(12, 2)), "
        "'dt', TIMESTAMP_NTZ '2026-03-04 05:06:07', 'keep', 'spark'), "
        "array(4000000001L), "
        "array(named_struct('x', 4000000002L, 'label', 'third')), "
        "map(4000000004L, 4000000005L), "
        "map(4000000006L, array(named_struct('v', CAST(1111111111.2222 AS DECIMAL(14, 4)))))"
    )

    def _normalize_delta_rows(rows):
        return [
            (
                r.id,
                (r.s.a, r.s.f, r.s.d, r.s.i2d, r.s.i2dec, r.s.dt.isoformat(), r.s.keep),
                list(r.arr),
                [(item.x, item.label) for item in r.arr_struct],
                dict(r.m),
                {k: [v.v for v in vals] for k, vals in r.m_nested.items()},
            )
            for r in rows
        ]

    expected_rows = [
        (
            1,
            (10, 1.5, Decimal("12.3400"), 42.0, Decimal("77.00"), "2026-01-02T00:00:00", "init"),
            [1, 2],
            [(3, "first")],
            {4: 5},
            {7: [Decimal("45.6700")]},
        ),
        (
            2,
            (
                3000000000,
                3.25,
                Decimal("12345678.1234"),
                12.5,
                Decimal("1234567890.25"),
                "2026-02-03T04:05:06",
                "sail",
            ),
            [3000000001, 3000000002],
            [(3000000003, "second")],
            {3000000004: 3000000005},
            {3000000006: [Decimal("9876543210.1234")]},
        ),
        (
            3,
            (
                4000000000,
                6.5,
                Decimal("23456789.5678"),
                99.75,
                Decimal("2345678901.50"),
                "2026-03-04T05:06:07",
                "spark",
            ),
            [4000000001],
            [(4000000002, "third")],
            {4000000004: 4000000005},
            {4000000006: [Decimal("1111111111.2222")]},
        ),
    ]
    assert _normalize_delta_rows(spark.sql(f"SELECT * FROM {name} ORDER BY id").collect()) == expected_rows
    assert _normalize_delta_rows(jvm_spark.sql(f"SELECT * FROM {reference} ORDER BY id").collect()) == expected_rows

    # Unsafe, narrowing, invalid decimal, incompatible, and non-leaf nested alterations must be rejected.
    version_before_reject, _, _ = _delta_latest_metadata(location, hms_s3_env)
    for invalid_alter, error in [
        ("ALTER COLUMN s.a TYPE INT", r"(?i)unsupported.*type widening"),
        ("ALTER COLUMN s.f TYPE FLOAT", r"(?i)unsupported.*type widening"),
        ("ALTER COLUMN s.d TYPE DECIMAL(10, 4)", r"(?i)unsupported.*type widening"),
        ("ALTER COLUMN s.d TYPE DECIMAL(13, 6)", r"(?i)unsupported.*type widening"),
        ("ALTER COLUMN s.d TYPE DECIMAL(14, 2)", r"(?i)unsupported.*type widening"),
        ("ALTER COLUMN arr.element TYPE INT", r"(?i)unsupported.*type widening"),
        ("ALTER COLUMN m.key TYPE INT", r"(?i)unsupported.*type widening"),
        ("ALTER COLUMN m.value TYPE SHORT", r"(?i)unsupported.*type widening"),
        ("ALTER COLUMN s.a TYPE STRING", r"(?i)unsupported.*type widening"),
        ("ALTER COLUMN arr_struct.element.x TYPE FLOAT", r"(?i)unsupported.*type widening"),
        (
            "ALTER COLUMN s TYPE STRUCT<a: DECIMAL(20, 0), f: DOUBLE, d: DECIMAL(12, 4), i2d: DOUBLE, i2dec: DECIMAL(12, 2), dt: TIMESTAMP_NTZ, keep: STRING>",
            r"(?i)non-primitive|cannot update",
        ),
        ("ALTER COLUMN arr TYPE ARRAY<DECIMAL(20, 0)>", r"(?i)non-primitive|cannot update"),
        ("ALTER COLUMN m TYPE MAP<DECIMAL(20, 0), DECIMAL(20, 0)>", r"(?i)non-primitive|cannot update"),
    ]:
        with pytest.raises(Exception, match=error):
            spark.sql(f"ALTER TABLE {name} {invalid_alter}")
        version_after, _, _ = _delta_latest_metadata(location, hms_s3_env)
        assert version_after == version_before_reject


def test_hms_delta_nested_type_widening_after_spark_schema_evolution(spark, jvm_spark, hms_s3_database, hms_s3_env):
    table = "delta_nested_widen_spark_evolved"
    name = f"{hms_s3_database}.{table}"
    spark.sql(
        f"CREATE TABLE {name} (id INT, s STRUCT<a: INT>) USING delta "
        "TBLPROPERTIES ('delta.columnMapping.mode'='name', 'delta.enableTypeWidening'='true')"
    )
    location = _describe_extended_properties(spark, name)["Location"]
    spark.sql(f"INSERT INTO {name} SELECT 1, named_struct('a', 10)")

    # Second client (Spark + Delta-Spark) evolves nested fields without rewriting HMS sd.cols /
    # spark.sql.sources.schema: ADD COLUMNS, RENAME COLUMN, and mergeSchema=true append.
    jvm_spark.sql(f"REFRESH TABLE {name}")
    jvm_spark.sql(f"ALTER TABLE {name} ADD COLUMNS (s.b INT)")
    jvm_spark.sql(f"ALTER TABLE {name} RENAME COLUMN s.a TO a_renamed")
    jvm_spark.sql("SELECT 2 AS id, named_struct('a_renamed', 20, 'b', 30, 'c', 40) AS s").write.format("delta").mode(
        "append"
    ).option("mergeSchema", "true").saveAsTable(name)

    # Sail widens all Spark-evolved nested fields cleanly despite stale HMS catalog schema.
    for col in ("s.a_renamed", "s.b", "s.c"):
        spark.sql(f"ALTER TABLE {name} ALTER COLUMN {col} TYPE BIGINT")

    spark.sql(
        f"INSERT INTO {name} SELECT 3, named_struct('a_renamed', 3000000001L, 'b', 3000000002L, 'c', 3000000003L)"
    )
    jvm_spark.sql(f"REFRESH TABLE {name}")
    jvm_spark.sql(
        f"INSERT INTO {name} SELECT 4, named_struct('a_renamed', 4000000001L, 'b', 4000000002L, 'c', 4000000003L)"
    )

    expected_type = "struct<a_renamed:bigint,b:bigint,c:bigint>"
    assert spark.table(name).schema["s"].dataType.simpleString() == expected_type
    assert jvm_spark.table(name).schema["s"].dataType.simpleString() == expected_type

    expected_rows = [
        (1, (10, None, None)),
        (2, (20, 30, 40)),
        (3, (3000000001, 3000000002, 3000000003)),
        (4, (4000000001, 4000000002, 4000000003)),
    ]
    assert [
        (r.id, (r.s.a_renamed, r.s.b, r.s.c)) for r in spark.sql(f"SELECT * FROM {name} ORDER BY id").collect()
    ] == expected_rows
    assert [
        (r.id, (r.s.a_renamed, r.s.b, r.s.c)) for r in jvm_spark.sql(f"SELECT * FROM {name} ORDER BY id").collect()
    ] == expected_rows

    # Verify delta.typeChanges recorded for all three widened nested fields.
    _, _, after_schema = _delta_latest_metadata(location, hms_s3_env)
    s_field = next(f for f in after_schema["fields"] if f["name"] == "s")
    s_children = {f["name"]: f for f in s_field["type"]["fields"]}
    for child in ("a_renamed", "b", "c"):
        assert s_children[child]["metadata"]["delta.typeChanges"] == [{"fromType": "integer", "toType": "long"}]


def _hms_spark_sources_schema(jvm_spark, database, table):
    jvm = jvm_spark._jvm  # noqa: SLF001
    hadoop_conf = jvm_spark._jsc.hadoopConfiguration()  # noqa: SLF001
    hive_conf = jvm.org.apache.hadoop.hive.conf.HiveConf()
    hive_conf.set("hive.metastore.uris", hadoop_conf.get("hive.metastore.uris"))
    client = jvm.org.apache.hadoop.hive.metastore.HiveMetaStoreClient(hive_conf)
    try:
        params = client.getTable(database, table).getParameters()
        if params.containsKey("spark.sql.sources.schema"):
            raw = str(params.get("spark.sql.sources.schema"))
        else:
            num_parts = int(params.get("spark.sql.sources.schema.numParts"))
            raw = "".join(str(params.get(f"spark.sql.sources.schema.part.{i}")) for i in range(num_parts))
        return json.loads(raw)
    finally:
        client.close()


def test_hms_delta_nested_type_widening_noop_preserves_metadata(spark, jvm_spark, hms_s3_database, hms_s3_env):
    table = "delta_nested_widen_noop_meta"
    name = f"{hms_s3_database}.{table}"
    spark.sql(
        f"CREATE TABLE {name} (id INT, s STRUCT<a: INT COMMENT 'nested doc', b: INT>) USING delta "
        "TBLPROPERTIES ('delta.columnMapping.mode'='name', 'delta.enableTypeWidening'='true')"
    )
    location = _describe_extended_properties(spark, name)["Location"]
    spark.sql(f"INSERT INTO {name} SELECT 1, named_struct('a', 10, 'b', 20)")
    spark.sql(f"ALTER TABLE {name} ALTER COLUMN s.a TYPE BIGINT")

    version_before, _, delta_schema_before = _delta_latest_metadata(location, hms_s3_env)
    hms_schema_before = _hms_spark_sources_schema(jvm_spark, hms_s3_database, table)
    s_before = next(f for f in hms_schema_before["fields"] if f["name"] == "s")
    a_before = next(f for f in s_before["type"]["fields"] if f["name"] == "a")
    assert a_before["type"] == "long"
    assert a_before["metadata"] == {"comment": "nested doc"}

    # No-op non-leaf ALTER COLUMN TYPE must skip both Delta log commit and HMS catalog sync,
    # preserving nested field metadata in HMS spark.sql.sources.schema.
    spark.sql(f"ALTER TABLE {name} ALTER COLUMN s TYPE STRUCT<a: BIGINT, b: INT>")

    version_after, _, delta_schema_after = _delta_latest_metadata(location, hms_s3_env)
    assert version_after == version_before
    assert delta_schema_after == delta_schema_before

    hms_schema_after = _hms_spark_sources_schema(jvm_spark, hms_s3_database, table)
    assert hms_schema_after == hms_schema_before
    s_after = next(f for f in hms_schema_after["fields"] if f["name"] == "s")
    a_after = next(f for f in s_after["type"]["fields"] if f["name"] == "a")
    assert a_after["metadata"] == {"comment": "nested doc"}
    jvm_spark.sql(f"REFRESH TABLE {name}")
    assert jvm_spark.table(name).schema["s"].dataType["a"].metadata == {"comment": "nested doc"}
    assert "COMMENT 'nested doc'" in spark.sql(f"SHOW CREATE TABLE {name}").first()[0]
