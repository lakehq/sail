# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
import json

import pytest

from pysail.testing.spark.utils.sql import escape_sql_string_literal

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Lakehouse extensions are not configured for JVM Spark tests")


@pytest.fixture(params=["delta", "iceberg"])
def lake_table(spark, tmp_path, request):
    fmt = request.param
    name = f"ddl_columns_{fmt}"
    location = tmp_path / fmt
    escaped_location = escape_sql_string_literal(str(location))
    properties = "TBLPROPERTIES ('delta.columnMapping.mode'='name')" if fmt == "delta" else ""
    spark.sql(
        f"CREATE TABLE {name} (id INT NOT NULL, value STRING, nested STRUCT<a: INT, b: STRING>) "
        f"USING {fmt} LOCATION '{escaped_location}' {properties}"
    )
    spark.sql(f"INSERT INTO {name} VALUES (1, 'old', named_struct('a', 10, 'b', 'nested'))")
    try:
        yield name, location, fmt
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def metadata_schema(location, fmt):
    if fmt == "delta":
        metadata = None
        for log in sorted((location / "_delta_log").glob("*.json")):
            for line in log.read_text().splitlines():
                metadata = json.loads(line).get("metaData", metadata)
        return json.loads(metadata["schemaString"])
    from pysail.testing._dev.spark.steps.iceberg import _find_latest_metadata

    metadata = _find_latest_metadata(location)
    return next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])


def identity(field, fmt):
    if fmt == "delta":
        return field["metadata"]["delta.columnMapping.id"], field["metadata"]["delta.columnMapping.physicalName"]
    return field["id"]


def test_column_evolution_preserves_existing_data_and_ids(spark, lake_table):
    table, location, fmt = lake_table
    before = metadata_schema(location, fmt)
    old_value_id = identity(before["fields"][1], fmt)
    spark.sql(f"ALTER TABLE {table} RENAME COLUMN value TO renamed")
    spark.sql(f"ALTER TABLE {table} ADD COLUMNS (extra BIGINT COMMENT 'new column' AFTER id)")
    spark.sql(f"ALTER TABLE {table} ALTER COLUMN renamed FIRST")
    spark.sql(f"ALTER TABLE {table} ALTER COLUMN renamed COMMENT 'updated comment'")
    spark.sql(f"ALTER TABLE {table} ALTER COLUMN id DROP NOT NULL")
    assert spark.table(table).columns == ["renamed", "id", "extra", "nested"]
    assert spark.table(table).schema["id"].nullable
    assert spark.table(table).first().asDict(recursive=True) == {
        "renamed": "old",
        "id": 1,
        "extra": None,
        "nested": {"a": 10, "b": "nested"},
    }
    spark.sql(f"INSERT INTO {table} (id, renamed, extra) VALUES (2, 'new', 20)")
    spark.sql(f"UPDATE {table} SET extra = 11 WHERE id = 1")
    after = metadata_schema(location, fmt)
    assert identity(after["fields"][0], fmt) == old_value_id
    field = after["fields"][0]
    assert (field["metadata"]["comment"] if fmt == "delta" else field["doc"]) == "updated comment"
    assert [tuple(r) for r in spark.sql(f"SELECT id, renamed, extra FROM {table} ORDER BY id").collect()] == [
        (1, "old", 11),
        (2, "new", 20),
    ]
    spark.sql(f"ALTER TABLE {table} DROP COLUMNS (extra, nested)")
    assert [tuple(r) for r in spark.table(table).orderBy("id").collect()] == [("old", 1), ("new", 2)]
    spark.sql(f"ALTER TABLE {table} DROP COLUMN IF EXISTS absent")
    # A dropped name can be reused, but never its old field identity or values.
    spark.sql(f"ALTER TABLE {table} ADD COLUMN extra STRING")
    assert [r.extra for r in spark.table(table).collect()] == [None, None]


def test_nested_column_evolution(spark, lake_table):
    table, location, fmt = lake_table
    before = metadata_schema(location, fmt)
    old = before["fields"][2]["type"]["fields"][0]
    spark.sql(f"ALTER TABLE {table} RENAME COLUMN nested.a TO renamed")
    spark.sql(f"ALTER TABLE {table} ADD COLUMN nested.c BIGINT FIRST")
    spark.sql(f"ALTER TABLE {table} DROP COLUMN nested.b")
    assert spark.sql(f"SELECT nested FROM {table}").first().asDict(recursive=True) == {
        "nested": {"c": None, "renamed": 10}
    }
    after = metadata_schema(location, fmt)
    renamed = after["fields"][2]["type"]["fields"][1]
    assert identity(old, fmt) == identity(renamed, fmt)


@pytest.mark.parametrize(
    ("statement", "error"),
    [
        ("ADD COLUMNS (fresh INT, id INT)", "already exists"),
        ("RENAME COLUMN value TO id", "already exists"),
        ("DROP COLUMNS (value, absent)", "does not exist"),
        ("ALTER COLUMN value SET NOT NULL", "nullability"),
        ("ALTER COLUMN value AFTER value", "itself"),
        ("ADD COLUMN required INT NOT NULL", "required column"),
    ],
)
def test_invalid_column_change_is_atomic(spark, lake_table, statement, error):
    table, location, fmt = lake_table
    before = metadata_schema(location, fmt)
    with pytest.raises(Exception, match=error):
        spark.sql(f"ALTER TABLE {table} {statement}")
    assert metadata_schema(location, fmt) == before
    assert spark.table(table).count() == 1


def test_column_comments_remain_strings(spark, lake_table):
    table, location, fmt = lake_table
    spark.sql(f"ALTER TABLE {table} ALTER COLUMN value COMMENT '123'")
    spark.sql(f"ALTER TABLE {table} ADD COLUMN extra INT COMMENT 'true'")
    spark.sql(f"ALTER TABLE {table} RENAME COLUMN value TO renamed")
    fields = {field["name"]: field for field in metadata_schema(location, fmt)["fields"]}
    assert (fields["renamed"]["metadata"]["comment"] if fmt == "delta" else fields["renamed"]["doc"]) == "123"
    assert (fields["extra"]["metadata"]["comment"] if fmt == "delta" else fields["extra"]["doc"]) == "true"


def test_partition_column_rename_preserves_reads_and_writes(spark, tmp_path):
    table = "partition_rename"
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, part STRING) USING delta PARTITIONED BY (part) "
            f"LOCATION '{location}' TBLPROPERTIES ('delta.columnMapping.mode'='name')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a')")
        spark.sql(f"ALTER TABLE {table} RENAME COLUMN part TO renamed")
        spark.sql(f"INSERT INTO {table} VALUES (2, 'b')")
        assert [tuple(r) for r in spark.table(table).orderBy("id").collect()] == [(1, "a"), (2, "b")]
        assert next(c for c in spark.catalog.listColumns(table) if c.name == "renamed").isPartition
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_iceberg_nested_column_type_promotion(spark, tmp_path):
    table = "nested_type_promotion"
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.sql(
            f"CREATE TABLE {table} (payload STRUCT<value:INT>, items ARRAY<STRUCT<value:INT>>) "
            f"USING iceberg LOCATION '{location}'"
        )
        spark.sql(f"INSERT INTO {table} SELECT named_struct('value', 1), array(named_struct('value', 2))")
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN payload.value TYPE BIGINT")
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN items.element.value TYPE BIGINT")
        assert (
            spark.table(table).schema.simpleString()
            == "struct<payload:struct<value:bigint>,items:array<struct<value:bigint>>>"
        )
        assert spark.table(table).first().asDict(recursive=True) == {"payload": {"value": 1}, "items": [{"value": 2}]}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_iceberg_name_mapping_tracks_renames_and_reused_names(spark, tmp_path):
    table = "mapping_evolution"
    mapping = json.dumps([{"field-id": 1, "names": ["id", "old_id"]}])
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT) USING iceberg LOCATION '{location}' "
            f"TBLPROPERTIES ('schema.name-mapping.default'='{mapping}')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        spark.sql(f"ALTER TABLE {table} RENAME COLUMN id TO renamed")
        spark.sql(f"ALTER TABLE {table} ADD COLUMN id STRING")
        from pysail.testing._dev.spark.steps.iceberg import _find_latest_metadata

        metadata = _find_latest_metadata(tmp_path)
        mapping = json.loads(metadata["properties"]["schema.name-mapping.default"])
        assert mapping == [
            {"field-id": 1, "names": ["old_id", "renamed"]},
            {"field-id": 2, "names": ["id"]},
        ]
        assert tuple(spark.table(table).first()) == (1, None)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_table_rename_preserves_storage_and_schema(spark, lake_table):
    table, location, fmt = lake_table
    renamed = table + "_renamed"
    before = metadata_schema(location, fmt)
    try:
        spark.sql(f"ALTER TABLE {table} RENAME TO {renamed}")
        assert not spark.catalog.tableExists(table)
        assert spark.table(renamed).first().value == "old"
        assert metadata_schema(location, fmt) == before
        spark.sql(
            f"CREATE TABLE {table} (id INT) USING {fmt} "
            f"LOCATION '{escape_sql_string_literal(str(location.parent / 'collision'))}'"
        )
        with pytest.raises(Exception, match="already exists"):
            spark.sql(f"ALTER TABLE {renamed} RENAME TO {table}")
        assert spark.table(renamed).count() == 1
        spark.sql(f"DROP TABLE {table}")
        spark.sql(f"ALTER TABLE {renamed} RENAME TO {table}")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {renamed}")


@pytest.mark.parametrize("fmt", ["delta", "parquet", "iceberg"])
def test_managed_table_rename_keeps_recreated_name_isolated(spark, tmp_path, fmt):
    database = f"rename_location_{fmt}"
    original = f"{database}.original"
    renamed = f"{database}.renamed"
    try:
        spark.sql(f"CREATE DATABASE {database} LOCATION '{escape_sql_string_literal(str(tmp_path))}'")
        spark.sql(f"CREATE TABLE {original} (id INT) USING {fmt}")
        spark.sql(f"INSERT INTO {original} VALUES (1)")
        spark.sql(f"ALTER TABLE {original} RENAME TO {renamed}")
        spark.sql(f"CREATE TABLE {original} (id INT) USING {fmt}")
        assert spark.table(original).collect() == []
        spark.sql(f"INSERT INTO {original} VALUES (2)")
        assert [row.id for row in spark.table(renamed).collect()] == [1]
        assert [row.id for row in spark.table(original).collect()] == [2]
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


def test_delta_statistics_columns_follow_renames_and_drops(spark, tmp_path):
    table = "delta_stats_evolution"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, payload STRUCT<value:INT>, other STRING) USING delta "
            f"LOCATION '{escape_sql_string_literal(str(tmp_path))}' TBLPROPERTIES ('delta.columnMapping.mode'='name', "
            "'delta.dataSkippingStatsColumns'='id,payload.value,other')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, named_struct('value', 10), 'old')")
        spark.sql(f"ALTER TABLE {table} RENAME COLUMN payload TO `new.payload`")
        spark.sql(f"ALTER TABLE {table} DROP COLUMN other")
        description = {r.col_name: r.data_type for r in spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()}
        properties = dict(item.split("=", 1) for item in description["Table Properties"].strip("[]").split(", "))
        assert properties["delta.dataSkippingStatsColumns"] == "`id`,`new.payload`.`value`"
        spark.sql(f"INSERT INTO {table} VALUES (2, named_struct('value', 20))")
        assert [tuple(r) for r in spark.sql(f"SELECT id, `new.payload`.value FROM {table} ORDER BY id").collect()] == [
            (1, 10),
            (2, 20),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
@pytest.mark.parametrize(
    ("definition", "value", "column"),
    [
        ("Value INT", "2", "value"),
        ("Value STRUCT<Leaf: INT, other: INT>", "named_struct('Leaf', 2, 'other', 3)", "Value.leaf"),
    ],
)
def test_drop_column_respects_case_sensitive_resolution(spark, tmp_path, fmt, definition, value, column):
    table = "case_sensitive_drop"
    key = "spark.sql.caseSensitive"
    previous = spark.conf.get(key)
    location = escape_sql_string_literal(str(tmp_path))
    try:
        properties = "TBLPROPERTIES ('delta.columnMapping.mode'='name')" if fmt == "delta" else ""
        spark.sql(f"CREATE TABLE {table} (id INT, {definition}) USING {fmt} LOCATION '{location}' {properties}")
        spark.sql(f"INSERT INTO {table} VALUES (1, {value})")
        before = metadata_schema(tmp_path, fmt)
        rows = spark.table(table).collect()
        spark.conf.set(key, "true")

        with pytest.raises(Exception, match=r"(?i)not exist|not found|cannot be resolved"):
            spark.sql(f"ALTER TABLE {table} DROP COLUMN {column}")

        assert metadata_schema(tmp_path, fmt) == before
        assert spark.table(table).collect() == rows
    finally:
        spark.conf.set(key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
@pytest.mark.parametrize("case_sensitive", [False, True])
@pytest.mark.parametrize(
    ("operation", "expected"),
    [
        ("ADD COLUMN A INT", {"id": 1, "a": 2, "nested": {"leaf": 3}, "A": None}),
        ("RENAME COLUMN id TO A", {"A": 1, "a": 2, "nested": {"leaf": 3}}),
        ("ADD COLUMN nested.Leaf INT", {"id": 1, "a": 2, "nested": {"leaf": 3, "Leaf": None}}),
        ("ADD COLUMN extra STRUCT<x: INT, X: INT>", {"id": 1, "a": 2, "nested": {"leaf": 3}, "extra": None}),
    ],
)
def test_column_name_uniqueness_uses_format_rules(spark, tmp_path, fmt, case_sensitive, operation, expected):
    table = "column_name_uniqueness"
    key = "spark.sql.caseSensitive"
    previous = spark.conf.get(key)
    try:
        spark.conf.set(key, str(case_sensitive).lower())
        properties = "TBLPROPERTIES ('delta.columnMapping.mode'='name')" if fmt == "delta" else ""
        spark.sql(
            f"CREATE TABLE {table} (id INT, a INT, nested STRUCT<leaf: INT>) "
            f"USING {fmt} LOCATION '{escape_sql_string_literal(str(tmp_path))}' {properties}"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 2, named_struct('leaf', 3))")
        before = metadata_schema(tmp_path, fmt)
        rows = spark.table(table).collect()
        if fmt == "iceberg" and case_sensitive:
            spark.sql(f"ALTER TABLE {table} {operation}")
            assert spark.table(table).first().asDict(recursive=True) == expected
            after = metadata_schema(tmp_path, fmt)
            assert identity(after["fields"][1], fmt) == identity(before["fields"][1], fmt)
        else:
            with pytest.raises(Exception, match=r"(?i)already exists|duplicate"):
                spark.sql(f"ALTER TABLE {table} {operation}")
            assert metadata_schema(tmp_path, fmt) == before
            assert spark.table(table).collect() == rows
    finally:
        spark.conf.set(key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_nested_type_change_resolves_unicode_case(spark, tmp_path, fmt):
    table = f"nested_unicode_{fmt}"
    key = "spark.sql.caseSensitive"
    previous = spark.conf.get(key)
    location = escape_sql_string_literal(str(tmp_path))
    properties = "TBLPROPERTIES ('delta.enableTypeWidening'='true')" if fmt == "delta" else ""
    try:
        spark.sql(f"CREATE TABLE {table} (s STRUCT<`Ä`: INT>) USING {fmt} LOCATION '{location}' {properties}")
        spark.sql(f"INSERT INTO {table} SELECT named_struct('Ä', 1)")
        before = metadata_schema(tmp_path, fmt)
        spark.conf.set(key, "true")
        with pytest.raises(Exception, match=r"(?i)missing column|does not exist"):
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN s.`ä` TYPE BIGINT")
        assert metadata_schema(tmp_path, fmt) == before
        spark.conf.set(key, "false")
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN s.`ä` TYPE BIGINT")
        assert spark.table(table).schema["s"].dataType.simpleString() == "struct<Ä:bigint>"
        spark.sql(f"INSERT INTO {table} SELECT named_struct('Ä', 3000000000L)")
        assert sorted(r.s["Ä"] for r in spark.table(table).collect()) == [1, 3000000000]
    finally:
        spark.conf.set(key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_nested_type_change_resolves_exact_case(spark, tmp_path):
    table = "nested_type_case"
    key = "spark.sql.caseSensitive"
    previous = spark.conf.get(key)
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.conf.set(key, "true")
        spark.sql(f"CREATE TABLE {table} (s STRUCT<Val: INT, val: INT>) USING iceberg LOCATION '{location}'")
        spark.sql(f"INSERT INTO {table} SELECT named_struct('Val', 1, 'val', 2)")
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN s.val TYPE BIGINT")
        assert spark.table(table).schema["s"].dataType.simpleString() == "struct<Val:int,val:bigint>"
        spark.sql(f"INSERT INTO {table} SELECT named_struct('Val', 3, 'val', 2147483648L)")
        assert [tuple(row.s) for row in spark.table(table).orderBy("s.Val").collect()] == [
            (1, 2),
            (3, 2147483648),
        ]
    finally:
        spark.conf.set(key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_iceberg_rejects_map_key_and_non_primitive_type_changes(spark, tmp_path):
    table = "iceberg_reject_map_key"
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.sql(
            f"CREATE TABLE {table} ("
            "s STRUCT<a: INT>, "
            "m MAP<INT, FLOAT>, "
            "ms MAP<STRUCT<k: INT>, INT>"
            f") USING iceberg LOCATION '{location}'"
        )
        before = metadata_schema(tmp_path, "iceberg")
        for invalid, error in [
            ("ALTER COLUMN m.key TYPE BIGINT", r"(?i)map keys"),
            ("ALTER COLUMN ms.key.k TYPE BIGINT", r"(?i)map keys"),
            ("ALTER COLUMN s.a TYPE SMALLINT", r"(?i)not supported|cannot change"),
            ("ALTER COLUMN s TYPE STRUCT<a: BIGINT>", r"(?i)primitive|cannot update"),
            ("ALTER COLUMN m TYPE MAP<INT, DOUBLE>", r"(?i)primitive|cannot update"),
        ]:
            with pytest.raises(Exception, match=error):
                spark.sql(f"ALTER TABLE {table} {invalid}")
            assert metadata_schema(tmp_path, "iceberg") == before
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN m.value TYPE DOUBLE")
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN ms.value TYPE BIGINT")
        assert spark.table(table).schema["m"].dataType.simpleString() == "map<int,double>"
        assert spark.table(table).schema["ms"].dataType.simpleString() == "map<struct<k:int>,bigint>"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_delta_noop_non_leaf_type_alter_with_column_mapping(spark, tmp_path):
    table = "delta_noop_non_leaf_cm"
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.sql(
            f"CREATE TABLE {table} ("
            "id INT, "
            "s STRUCT<a: INT COMMENT 'nested doc', b: INT>, "
            "arr ARRAY<STRUCT<x: INT>>, "
            "m MAP<INT, STRUCT<v: INT>>"
            f") USING delta LOCATION '{location}' "
            "TBLPROPERTIES ('delta.columnMapping.mode'='name', 'delta.enableTypeWidening'='true')"
        )
        spark.sql(
            f"INSERT INTO {table} SELECT 1, named_struct('a', 10, 'b', 11), array(named_struct('x', 20)), "
            "map(1, named_struct('v', 30))"
        )
        # Widen a nested leaf so delta.typeChanges metadata is also present on the nested StructField.
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN s.a TYPE BIGINT")
        create_ddl_before = spark.sql(f"SHOW CREATE TABLE {table}").first()[0]
        assert "COMMENT 'nested doc'" in create_ddl_before
        before = metadata_schema(tmp_path, "delta")
        versions_before = len(list((tmp_path / "_delta_log").glob("*.json")))

        # Structurally identical non-leaf ALTER COLUMN TYPE statements must succeed as no-ops
        # without mutating Delta log metadata or wiping nested field metadata in the catalog.
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN s TYPE STRUCT<a: BIGINT, b: INT>")
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN arr TYPE ARRAY<STRUCT<x: INT>>")
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN m TYPE MAP<INT, STRUCT<v: INT>>")

        assert metadata_schema(tmp_path, "delta") == before
        assert len(list((tmp_path / "_delta_log").glob("*.json"))) == versions_before
        assert spark.sql(f"SHOW CREATE TABLE {table}").first()[0] == create_ddl_before
        assert (
            next(r.data_type for r in spark.sql(f"DESCRIBE TABLE {table}").collect() if r.col_name == "s")
            == "struct<a:bigint,b:int>"
        )

        # Non-identical non-leaf alteration must still be rejected.
        with pytest.raises(Exception, match=r"(?i)non-primitive|cannot update"):
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN s TYPE STRUCT<a: DECIMAL(20, 0), b: INT>")
        assert metadata_schema(tmp_path, "delta") == before
        assert spark.sql(f"SHOW CREATE TABLE {table}").first()[0] == create_ddl_before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_nested_type_change_rejects_ambiguous_fields_and_invalid_selectors(spark, tmp_path, fmt):
    table = f"nested_type_resolution_{fmt}"
    key = "spark.sql.caseSensitive"
    previous = spark.conf.get(key)
    location = escape_sql_string_literal(str(tmp_path))
    properties = "TBLPROPERTIES ('delta.enableTypeWidening'='true')" if fmt == "delta" else ""
    try:
        spark.conf.set(key, "true")
        spark.sql(
            f"CREATE TABLE {table} (s STRUCT<`\u0131`: INT, i: INT>, a ARRAY<INT>, m MAP<INT, INT>) "
            f"USING {fmt} LOCATION '{location}' {properties}"
        )
        before = metadata_schema(tmp_path, fmt)
        spark.conf.set(key, "false")
        for column, error in [
            ("s.I", "AMBIGUOUS_COLUMN_OR_FIELD"),
            ("s.i", "AMBIGUOUS_COLUMN_OR_FIELD"),
            ("a.ELEMENT", "expected 'element'|not a nested field"),
            ("m.KEY", "expected 'key'|not a nested field"),
            ("m.VALUE", "expected 'key'|not a nested field"),
        ]:
            with pytest.raises(Exception, match=error):
                spark.sql(f"ALTER TABLE {table} ALTER COLUMN {column} TYPE BIGINT")
            assert metadata_schema(tmp_path, fmt) == before
    finally:
        spark.conf.set(key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_delta_nested_type_change_history_uses_stored_names(spark, tmp_path):
    from pysail.testing._dev.spark.steps.delta import _latest_commit_info

    table = "delta_nested_type_history"
    key = "spark.sql.caseSensitive"
    previous = spark.conf.get(key)
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.conf.set(key, "false")
        spark.sql(
            f"CREATE TABLE {table} (Payload ARRAY<MAP<INT, STRUCT<Count: INT>>>) USING delta LOCATION '{location}' "
            "TBLPROPERTIES ('delta.enableTypeWidening'='true', 'delta.columnMapping.mode'='name')"
        )
        for path, stored_name, nullable in [
            ("payload.element.value.count", "Payload.element.value.Count", True),
            ("payload.element.key", "Payload.element.key", False),
        ]:
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN {path} TYPE BIGINT")
            info = _latest_commit_info(tmp_path)
            assert info["operation"] == "CHANGE COLUMN"
            column = json.loads(info["operationParameters"]["column"])
            assert (column["name"], column["type"], column["nullable"]) == (stored_name, "long", nullable)
    finally:
        spark.conf.set(key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("fields", "change", "column", "expected"),
    [
        ("v: INT", "ADD COLUMNS (s.i INT)", "s.I", "struct<v:int,i:bigint>"),
        ("i: INT, `\u0131`: INT", "DROP COLUMN s.`\u0131`", "s.i", "struct<i:bigint>"),
    ],
)
def test_delta_nested_type_change_refreshes_stale_registration(spark, tmp_path, fields, change, column, expected):
    table = "delta_stale_type"
    alias = "delta_other_registration"
    key = "spark.sql.caseSensitive"
    previous = spark.conf.get(key)
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.conf.set(key, "true")
        spark.sql(
            f"CREATE TABLE {table} (s STRUCT<{fields}>) USING delta LOCATION '{location}' "
            "TBLPROPERTIES ('delta.enableTypeWidening'='true', 'delta.columnMapping.mode'='name')"
        )
        spark.sql(f"CREATE TABLE {alias} USING delta LOCATION '{location}'")
        spark.sql(f"ALTER TABLE {alias} {change}")
        spark.conf.set(key, "false")
        for _ in range(2):
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN {column} TYPE BIGINT")
            assert spark.table(table).schema["s"].dataType.simpleString() == expected
            assert spark.sql(f"DESCRIBE TABLE {table}").first().data_type == expected
            assert len(list((tmp_path / "_delta_log").glob("*.json"))) == 3
    finally:
        spark.conf.set(key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {alias}")
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("generated", "error"),
    [
        (False, "DELTA_CONSTRAINT_DEPENDENT_COLUMN_CHANGE"),
        (True, "DELTA_GENERATED_COLUMNS_DEPENDENT_COLUMN_CHANGE"),
    ],
)
def test_delta_nested_type_change_checks_dependencies(spark, tmp_path, generated, error):
    table = "delta_nested_dependencies"
    location = escape_sql_string_literal(str(tmp_path))
    extra = ", g INT GENERATED ALWAYS AS (hash(s.x))" if generated else ""
    try:
        spark.sql(
            f"CREATE TABLE {table} (s STRUCT<x: INT, y: INT>{extra}) USING delta LOCATION '{location}' "
            "TBLPROPERTIES ('delta.enableTypeWidening'='true')"
        )
        insert = f"INSERT INTO {table} (s) SELECT named_struct('x', 2, 'y', 3)"
        spark.sql(insert)
        if not generated:
            spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT ck CHECK (hash(s.x) = 1765031574)")
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN s.y TYPE BIGINT")
        before = set((tmp_path / "_delta_log").glob("*.json"))
        with pytest.raises(Exception, match=error):
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN s.x TYPE BIGINT")
        assert set((tmp_path / "_delta_log").glob("*.json")) == before
        assert spark.table(table).schema["s"].dataType.simpleString() == "struct<x:int,y:bigint>"
        spark.sql(insert)
        assert spark.table(table).count() == 2
        if generated:
            assert spark.sql(f"SELECT * FROM {table} WHERE g != hash(s.x)").count() == 0
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("data_type", "value", "reference", "sibling", "paths"),
    [
        ("STRUCT<x: INT, y: INT>", "named_struct('x', 2, 'y', 3)", "s['x']", "s.y", ["s.x"]),
        (
            "ARRAY<STRUCT<x: INT, y: INT>>",
            "array(named_struct('x', 2, 'y', 3))",
            "s[0].x",
            "s.element.y",
            ["s.element.x"],
        ),
        (
            "ARRAY<STRUCT<x: INT, y: INT>>",
            "array(named_struct('x', 2, 'y', 3))",
            "element_at(s, 1).x",
            "s.element.y",
            ["s.element.x"],
        ),
        (
            "MAP<INT, STRUCT<x: INT, y: INT>>",
            "map(1, named_struct('x', 2, 'y', 3))",
            "element_at(s, 1).x",
            "s.value.y",
            ["s.key", "s.value.x"],
        ),
        (
            "ARRAY<STRUCT<nested: STRUCT<x: INT, y: INT>>>",
            "array(named_struct('nested', named_struct('x', 2, 'y', 3)))",
            "s[0]['nested']['x']",
            "s.element.nested.y",
            ["s.element.nested.x"],
        ),
        (
            "MAP<INT, STRUCT<x: INT, y: INT>>",
            "map(1, named_struct('x', 2, 'y', 3))",
            "s[1].x",
            "s.value.y",
            ["s.key", "s.value.x"],
        ),
        (
            "MAP<STRING, STRUCT<x: INT, y: INT>>",
            "map('foo', named_struct('x', 2, 'y', 3))",
            "s.foo.x",
            "s.value.y",
            ["s.value.x"],
        ),
    ],
)
def test_delta_nested_type_change_checks_subscript_dependencies(
    spark, tmp_path, data_type, value, reference, sibling, paths
):
    table = "delta_nested_subscript"
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.sql(
            f"CREATE TABLE {table} (s {data_type}) USING delta LOCATION '{location}' "
            "TBLPROPERTIES ('delta.enableTypeWidening'='true')"
        )
        spark.sql(f"INSERT INTO {table} SELECT {value}")
        spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT ck CHECK (hash({reference}) = 1765031574)")
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN {sibling} TYPE BIGINT")
        before = set((tmp_path / "_delta_log").glob("*.json"))
        for path in paths:
            with pytest.raises(Exception, match="DELTA_CONSTRAINT_DEPENDENT_COLUMN_CHANGE"):
                spark.sql(f"ALTER TABLE {table} ALTER COLUMN {path} TYPE BIGINT")
        assert set((tmp_path / "_delta_log").glob("*.json")) == before
        spark.sql(f"INSERT INTO {table} SELECT {value}")
        assert spark.table(table).count() == 2
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_delta_nested_dependency_distinguishes_case_sensitive_fields(spark, tmp_path):
    table = "delta_case_sensitive_check"
    key = "spark.sql.caseSensitive"
    previous = spark.conf.get(key)
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.conf.set(key, "true")
        spark.sql(
            f"CREATE TABLE {table} (s STRUCT<i: INT, `\u0131`: INT>) USING delta LOCATION '{location}' "
            "TBLPROPERTIES ('delta.enableTypeWidening'='true')"
        )
        spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT ck CHECK (hash(s.i) = 1765031574)")
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN s.`\u0131` TYPE BIGINT")
        with pytest.raises(Exception, match="DELTA_CONSTRAINT_DEPENDENT_COLUMN_CHANGE"):
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN s.i TYPE BIGINT")
        assert spark.table(table).schema["s"].dataType.simpleString() == "struct<i:int,\u0131:bigint>"
    finally:
        spark.conf.set(key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    "expression",
    [
        "hash(element_at(s['nested']['x'], 1))",
        "hash(element_at(s, 1).nested.x)",
        "hash(try_element_at(s, 1).nested.x)",
        "hash(get(s, 0).nested.x)",
        "hash(s['nested']['x'][0])",
        "hash(s['nested'][0]['x'])",
        "hash(s.nested['x'][0])",
    ],
)
def test_delta_nested_type_change_checks_array_struct_projection_dependencies(spark, tmp_path, expression):
    table = "delta_nested_array_projection"
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.sql(
            f"CREATE TABLE {table} ("
            "s ARRAY<STRUCT<nested: STRUCT<x: INT, y: INT>>>, "
            f"g INT GENERATED ALWAYS AS ({expression})"
            f") USING delta LOCATION '{location}' "
            "TBLPROPERTIES ('delta.enableTypeWidening'='true')"
        )
        insert = f"INSERT INTO {table} (s) SELECT array(named_struct('nested', named_struct('x', 2, 'y', 3)))"
        spark.sql(insert)
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN s.element.nested.y TYPE BIGINT")
        before = set((tmp_path / "_delta_log").glob("*.json"))
        with pytest.raises(Exception, match="DELTA_GENERATED_COLUMNS_DEPENDENT_COLUMN_CHANGE"):
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN s.element.nested.x TYPE BIGINT")
        assert set((tmp_path / "_delta_log").glob("*.json")) == before
        spark.sql(insert)
        assert spark.table(table).count() == 2
        assert spark.sql(f"SELECT * FROM {table} WHERE g != {expression}").count() == 0
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_delta_nested_type_change_checks_table_qualified_constraints(spark, tmp_path):
    table = "delta_qualified_check"
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.sql(
            f"CREATE TABLE {table} (x INT, s STRUCT<x: INT, y: INT>) USING delta LOCATION '{location}' "
            "TBLPROPERTIES ('delta.enableTypeWidening'='true')"
        )
        spark.sql(f"INSERT INTO {table} SELECT 1, named_struct('x', 2, 'y', 3)")
        spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT ck CHECK (hash({table}.s.x) = 1765031574)")
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN x TYPE BIGINT")
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN s.y TYPE BIGINT")
        before = set((tmp_path / "_delta_log").glob("*.json"))
        with pytest.raises(Exception, match="DELTA_CONSTRAINT_DEPENDENT_COLUMN_CHANGE"):
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN s.x TYPE BIGINT")
        assert set((tmp_path / "_delta_log").glob("*.json")) == before
        assert spark.table(table).schema["x"].dataType.simpleString() == "bigint"
        assert spark.table(table).schema["s"].dataType.simpleString() == "struct<x:int,y:bigint>"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_delta_nested_type_change_checks_lambda_constraints(spark, tmp_path):
    table = "delta_lambda_check"
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.sql(
            f"CREATE TABLE {table} (x INT, y INT) USING delta LOCATION '{location}' "
            "TBLPROPERTIES ('delta.enableTypeWidening'='true')"
        )
        spark.sql(f"INSERT INTO {table} SELECT 1, 2")
        spark.sql(
            f"ALTER TABLE {table} ADD CONSTRAINT ck CHECK (exists(array(1), x -> x > 0) AND hash(y) = 1765031574)"
        )
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN x TYPE BIGINT")
        before = set((tmp_path / "_delta_log").glob("*.json"))
        with pytest.raises(Exception, match="DELTA_CONSTRAINT_DEPENDENT_COLUMN_CHANGE"):
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN y TYPE BIGINT")
        assert set((tmp_path / "_delta_log").glob("*.json")) == before
        spark.sql(f"INSERT INTO {table} SELECT 10, 2")
        assert spark.table(table).count() == 2
        assert spark.table(table).schema["x"].dataType.simpleString() == "bigint"
        assert spark.table(table).schema["y"].dataType.simpleString() == "int"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_delta_nested_type_change_checks_legacy_field_invariants(spark, tmp_path):
    table = "delta_legacy_invariant_check"
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.sql(
            f"CREATE TABLE {table} (s STRUCT<x: INT, y: INT>) USING delta LOCATION '{location}' "
            "TBLPROPERTIES ('delta.enableTypeWidening'='true')"
        )
        commit_path = tmp_path / "_delta_log" / "00000000000000000000.json"
        lines = []
        for line in commit_path.read_text().splitlines():
            action = json.loads(line)
            if "metaData" in action:
                schema = json.loads(action["metaData"]["schemaString"])
                for field in schema["fields"]:
                    if field["name"] == "s":
                        for child in field["type"]["fields"]:
                            if child["name"] == "x":
                                child["metadata"]["delta.invariants"] = json.dumps(
                                    {"expression": {"expression": "hash(s.x) = 1765031574"}}
                                )
                action["metaData"]["schemaString"] = json.dumps(schema)
            lines.append(json.dumps(action))
        commit_path.write_text("\n".join(lines) + "\n")
        for crc in (tmp_path / "_delta_log").glob("*.crc"):
            crc.unlink()

        spark.sql(f"INSERT INTO {table} SELECT named_struct('x', 2, 'y', 3)")
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN s.y TYPE BIGINT")
        before = set((tmp_path / "_delta_log").glob("*.json"))
        with pytest.raises(Exception, match="DELTA_CONSTRAINT_DEPENDENT_COLUMN_CHANGE"):
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN s.x TYPE BIGINT")
        assert set((tmp_path / "_delta_log").glob("*.json")) == before
        assert spark.table(table).schema["s"].dataType.simpleString() == "struct<x:int,y:bigint>"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
