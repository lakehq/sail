# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
from __future__ import annotations

import json
from typing import TYPE_CHECKING

import pytest
from pyspark.sql import Row

from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _commits, _effective, _tree

if TYPE_CHECKING:
    from pathlib import Path


pytestmark = pytest.mark.spark(version=">=4", reason="Uses VARIANT SQL type and functions")


def _schema_fields(path: Path) -> dict[str, dict]:
    schema = json.loads(_effective(path, "metaData")["schemaString"])
    return {field["name"]: field for field in schema["fields"]}


def _column_mapping_identity(field: dict) -> tuple[int, str]:
    metadata = field["metadata"]
    return metadata["delta.columnMapping.id"], metadata["delta.columnMapping.physicalName"]


def test_delta_add_columns_variant_and_protocol_upgrade(spark, tmp_path: Path):
    table = "delta_variant_add_columns_upgrade"
    path = tmp_path / "add_columns_upgrade"
    location = escape_sql_string_literal(str(path))
    spark.sql(f"CREATE TABLE {table} (id INT, s STRUCT<a: INT>) USING delta LOCATION '{location}'").collect()
    try:
        assert _effective(path, "protocol") == {"minReaderVersion": 1, "minWriterVersion": 2}
        spark.sql(f"INSERT INTO {table} SELECT 1, named_struct('a', 10)").collect()

        spark.sql(f"ALTER TABLE {table} ADD COLUMNS (v VARIANT)").collect()
        protocol = _effective(path, "protocol")
        assert protocol["minReaderVersion"] == 3
        assert protocol["minWriterVersion"] == 7
        assert set(protocol["readerFeatures"]) == {"variantType"}
        assert set(protocol["writerFeatures"]) == {"variantType", "appendOnly", "invariants"}

        spark.sql(f"ALTER TABLE {table} ADD COLUMNS (st STRUCT<x: VARIANT>)").collect()
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS (arr ARRAY<VARIANT>)").collect()
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS (m MAP<STRING, VARIANT>)").collect()
        spark.sql(f"ALTER TABLE {table} ADD COLUMN s.v VARIANT").collect()

        fields = _schema_fields(path)
        assert fields["v"]["type"] == "variant"
        assert fields["st"]["type"]["fields"][0]["type"] == "variant"
        assert fields["arr"]["type"]["elementType"] == "variant"
        assert fields["m"]["type"]["valueType"] == "variant"
        nested_s_fields = {f["name"]: f for f in fields["s"]["type"]["fields"]}
        assert nested_s_fields["v"]["type"] == "variant"

        spark.sql(
            f"""
            INSERT INTO {table}
            SELECT
              2,
              named_struct('a', 20, 'v', parse_json('{{"nested":true}}')),
              parse_json('{{"k":1}}'),
              named_struct('x', parse_json('42')),
              array(parse_json('"elem"'), CAST(NULL AS VARIANT)),
              map('key', parse_json('[1,2]'))
            """
        ).collect()

        rows = spark.sql(
            f"""
            SELECT
              id,
              s.a AS sa,
              to_json(s.v) AS sv,
              to_json(v) AS v_json,
              variant_get(st.x, '$', 'int') AS st_x,
              to_json(arr[0]) AS arr0,
              arr[1] IS NULL AS arr1_null,
              to_json(m['key']) AS m_val
            FROM {table}
            ORDER BY id
            """
        ).collect()
        assert rows == [
            Row(id=1, sa=10, sv=None, v_json=None, st_x=None, arr0=None, arr1_null=True, m_val=None),
            Row(
                id=2,
                sa=20,
                sv='{"nested":true}',
                v_json='{"k":1}',
                st_x=42,
                arr0='"elem"',
                arr1_null=True,
                m_val="[1,2]",
            ),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}").collect()


def test_delta_add_columns_variant_with_column_mapping(spark, tmp_path: Path):
    table = "delta_variant_add_columns_mapped"
    path = tmp_path / "add_columns_mapped"
    location = escape_sql_string_literal(str(path))
    spark.sql(
        f"CREATE TABLE {table} (id INT, s STRUCT<a: INT>) USING delta LOCATION '{location}' "
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {table} SELECT 1, named_struct('a', 10)").collect()

        spark.sql(f"ALTER TABLE {table} ADD COLUMNS (v VARIANT)").collect()
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS (st STRUCT<x: VARIANT>)").collect()
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS (arr ARRAY<VARIANT>)").collect()
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS (m MAP<STRING, VARIANT>)").collect()
        spark.sql(f"ALTER TABLE {table} ADD COLUMN s.v VARIANT").collect()

        protocol = _effective(path, "protocol")
        assert protocol["minReaderVersion"] == 3
        assert protocol["minWriterVersion"] == 7
        assert set(protocol["readerFeatures"]) == {"columnMapping", "variantType"}
        assert set(protocol["writerFeatures"]) == {"columnMapping", "variantType", "appendOnly", "invariants"}

        fields = _schema_fields(path)
        for name in ("id", "s", "v", "st", "arr", "m"):
            assert "delta.columnMapping.id" in fields[name]["metadata"]
            assert "delta.columnMapping.physicalName" in fields[name]["metadata"]
        for nested in fields["s"]["type"]["fields"] + fields["st"]["type"]["fields"]:
            assert "delta.columnMapping.id" in nested["metadata"]
            assert "delta.columnMapping.physicalName" in nested["metadata"]
        v_identity = _column_mapping_identity(fields["v"])

        spark.sql(
            f"""
            INSERT INTO {table}
            SELECT
              2,
              named_struct('a', 20, 'v', parse_json('{{"nested":2}}')),
              parse_json('{{"k":"mapped"}}'),
              named_struct('x', parse_json('7')),
              array(parse_json('100')),
              map('k', parse_json('{{"m":true}}'))
            """
        ).collect()

        # Whole-column DDL operations on the VARIANT column itself remain supported.
        spark.sql(f"ALTER TABLE {table} RENAME COLUMN v TO v_renamed").collect()
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN v_renamed COMMENT 'variant payload'").collect()
        after_rename = _schema_fields(path)
        assert _column_mapping_identity(after_rename["v_renamed"]) == v_identity
        assert after_rename["v_renamed"]["metadata"]["comment"] == "variant payload"

        rows = spark.sql(
            f"""
            SELECT
              id,
              s.a AS sa,
              to_json(s.v) AS sv,
              to_json(v_renamed) AS v_json,
              variant_get(st.x, '$', 'int') AS st_x,
              variant_get(arr[0], '$', 'int') AS arr0,
              to_json(m['k']) AS m_val
            FROM {table}
            ORDER BY id
            """
        ).collect()
        assert rows == [
            Row(id=1, sa=10, sv=None, v_json=None, st_x=None, arr0=None, m_val=None),
            Row(
                id=2,
                sa=20,
                sv='{"nested":2}',
                v_json='{"k":"mapped"}',
                st_x=7,
                arr0=100,
                m_val='{"m":true}',
            ),
        ]

        spark.sql(f"ALTER TABLE {table} DROP COLUMN v_renamed").collect()
        assert "v_renamed" not in _schema_fields(path)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}").collect()


@pytest.mark.parametrize("initial_schema_kind", ["without_initial_variant", "with_initial_variant"])
def test_delta_variant_preview_preserved_across_add_and_replace_columns(
    spark, tmp_path: Path, initial_schema_kind: str
):
    initial_has_variant = initial_schema_kind == "with_initial_variant"
    table = f"delta_variant_preview_ddl_{initial_schema_kind}"
    path = tmp_path / table
    location = escape_sql_string_literal(str(path))
    if initial_has_variant:
        spark.sql(
            f"CREATE TABLE {table} (id INT, s STRING, v0 VARIANT) USING delta LOCATION '{location}' "
            "TBLPROPERTIES ('delta.feature.variantType-preview' = 'supported')"
        ).collect()
    else:
        spark.sql(f"CREATE TABLE {table} (id INT, s STRING) USING delta LOCATION '{location}'").collect()
        spark.sql(
            f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.feature.variantType-preview' = 'supported')"
        ).collect()
    try:
        initial_protocol = _effective(path, "protocol")
        assert set(initial_protocol["readerFeatures"]) == {"variantType-preview"}
        assert set(initial_protocol["writerFeatures"]) == {"variantType-preview", "appendOnly", "invariants"}
        commit_count_before = max(_commits(path))

        spark.sql(f"ALTER TABLE {table} ADD COLUMN v VARIANT").collect()
        spark.sql(
            f"ALTER TABLE {table} ADD COLUMNS (st STRUCT<x: VARIANT>, arr ARRAY<VARIANT>, m MAP<STRING, VARIANT>)"
        ).collect()

        base_cols = "id INT, s STRING, v0 VARIANT, " if initial_has_variant else "id INT, s STRING, "
        spark.sql(
            f"ALTER TABLE {table} REPLACE COLUMNS "
            f"({base_cols}v VARIANT, st STRUCT<x: VARIANT>, arr ARRAY<VARIANT>, m MAP<STRING, VARIANT>, v2 VARIANT)"
        ).collect()

        assert _effective(path, "protocol") == initial_protocol
        commits = _commits(path)
        for version in range(commit_count_before + 1, max(commits) + 1):
            assert not any("protocol" in action for action in commits[version])

        if initial_has_variant:
            spark.sql(
                f"""
                INSERT INTO {table}
                SELECT
                  1,
                  'a',
                  parse_json('0'),
                  parse_json('{{"v":1}}'),
                  named_struct('x', parse_json('2')),
                  array(parse_json('3')),
                  map('k', parse_json('4')),
                  parse_json('5')
                """
            ).collect()
        else:
            spark.sql(
                f"""
                INSERT INTO {table}
                SELECT
                  1,
                  'a',
                  parse_json('{{"v":1}}'),
                  named_struct('x', parse_json('2')),
                  array(parse_json('3')),
                  map('k', parse_json('4')),
                  parse_json('5')
                """
            ).collect()

        assert _effective(path, "protocol") == initial_protocol
        row = spark.sql(
            f"""
            SELECT
              id,
              to_json(v) AS v_json,
              variant_get(st.x, '$', 'int') AS st_x,
              variant_get(arr[0], '$', 'int') AS arr0,
              variant_get(m['k'], '$', 'int') AS m_val,
              variant_get(v2, '$', 'int') AS v2_val
            FROM {table}
            """
        ).first()
        assert row == Row(id=1, v_json='{"v":1}', st_x=2, arr0=3, m_val=4, v2_val=5)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}").collect()


def test_delta_replace_columns_variant_add_keep_and_reorder(spark, tmp_path: Path):
    table = "delta_variant_replace_columns_ok"
    path = tmp_path / "replace_ok"
    location = escape_sql_string_literal(str(path))
    spark.sql(f"CREATE TABLE {table} (id INT, note STRING) USING delta LOCATION '{location}'").collect()
    try:
        assert _effective(path, "protocol") == {"minReaderVersion": 1, "minWriterVersion": 2}
        spark.sql(f"INSERT INTO {table} VALUES (1, 'before')").collect()

        spark.sql(
            f"ALTER TABLE {table} REPLACE COLUMNS (id INT, note STRING, v VARIANT, st STRUCT<x: VARIANT>)"
        ).collect()
        protocol = _effective(path, "protocol")
        assert protocol["minReaderVersion"] == 3
        assert protocol["minWriterVersion"] == 7
        assert set(protocol["readerFeatures"]) == {"variantType"}
        assert set(protocol["writerFeatures"]) == {"variantType", "appendOnly", "invariants"}

        spark.sql(
            f"INSERT INTO {table} SELECT 2, 'after', parse_json('{{\"a\":1}}'), named_struct('x', parse_json('9'))"
        ).collect()
        rows = spark.sql(
            f"SELECT id, note, to_json(v) AS v_json, variant_get(st.x, '$', 'int') AS st_x FROM {table} ORDER BY id"
        ).collect()
        assert rows == [
            Row(id=1, note="before", v_json=None, st_x=None),
            Row(id=2, note="after", v_json='{"a":1}', st_x=9),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}").collect()

    mapped_table = "delta_variant_replace_columns_mapped"
    mapped_path = tmp_path / "replace_mapped"
    mapped_location = escape_sql_string_literal(str(mapped_path))
    spark.sql(
        f"""
        CREATE TABLE {mapped_table} (
          id INT,
          extra STRING,
          v VARIANT COMMENT 'initial',
          st STRUCT<x: VARIANT>,
          arr ARRAY<VARIANT>,
          m MAP<STRING, VARIANT>
        )
        USING delta
        LOCATION '{mapped_location}'
        TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
        """
    ).collect()
    try:
        spark.sql(
            f"""
            INSERT INTO {mapped_table}
            SELECT
              1,
              'dropme',
              parse_json('{{"kept":1}}'),
              named_struct('x', parse_json('10')),
              array(parse_json('20')),
              map('k', parse_json('30'))
            """
        ).collect()
        before_fields = _schema_fields(mapped_path)
        before_v_id = _column_mapping_identity(before_fields["v"])
        before_st_x_id = _column_mapping_identity(before_fields["st"]["type"]["fields"][0])

        spark.sql(
            f"""
            ALTER TABLE {mapped_table} REPLACE COLUMNS (
              v VARIANT COMMENT 'updated',
              st STRUCT<x: VARIANT>,
              arr ARRAY<VARIANT>,
              m MAP<STRING, VARIANT>,
              id INT
            )
            """
        ).collect()
        after_fields = _schema_fields(mapped_path)
        assert list(after_fields) == ["v", "st", "arr", "m", "id"]
        assert _column_mapping_identity(after_fields["v"]) == before_v_id
        assert after_fields["v"]["metadata"]["comment"] == "updated"
        assert _column_mapping_identity(after_fields["st"]["type"]["fields"][0]) == before_st_x_id

        spark.sql(
            f"""
            INSERT INTO {mapped_table}
            SELECT
              parse_json('{{"kept":2}}'),
              named_struct('x', parse_json('11')),
              array(parse_json('21')),
              map('k', parse_json('31')),
              2
            """
        ).collect()
        rows = spark.sql(
            f"""
            SELECT
              id,
              to_json(v) AS v_json,
              variant_get(st.x, '$', 'int') AS st_x,
              variant_get(arr[0], '$', 'int') AS arr0,
              variant_get(m['k'], '$', 'int') AS m_val
            FROM {mapped_table}
            ORDER BY id
            """
        ).collect()
        assert rows == [
            Row(id=1, v_json='{"kept":1}', st_x=10, arr0=20, m_val=30),
            Row(id=2, v_json='{"kept":2}', st_x=11, arr0=21, m_val=31),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {mapped_table}").collect()


@pytest.mark.parametrize(
    ("initial_schema", "replacement_schema", "error_pattern"),
    [
        (
            "id INT, col STRUCT<metadata: BINARY, value: BINARY>",
            "id INT, col VARIANT",
            r"(?i)structure|variant",
        ),
        (
            "id INT, col STRUCT<metadata: BINARY NOT NULL, value: BINARY NOT NULL>",
            "id INT, col VARIANT",
            r"(?i)structure|variant",
        ),
        (
            "id INT, col VARIANT",
            "id INT, col STRUCT<metadata: BINARY, value: BINARY>",
            r"(?i)structure|variant",
        ),
        (
            "id INT, col VARIANT",
            "id INT, col STRUCT<metadata: BINARY NOT NULL, value: BINARY NOT NULL>",
            r"(?i)structure|variant",
        ),
        (
            "id INT, col VARIANT",
            "id INT, col STRING",
            r"(?i)structure|type",
        ),
        (
            "id INT, col INT",
            "id INT, col VARIANT",
            r"(?i)structure|type",
        ),
        (
            "id INT, col ARRAY<STRUCT<metadata: BINARY, value: BINARY>>",
            "id INT, col ARRAY<VARIANT>",
            r"(?i)structure|variant",
        ),
        (
            "id INT, col MAP<STRING, STRUCT<metadata: BINARY, value: BINARY>>",
            "id INT, col MAP<STRING, VARIANT>",
            r"(?i)structure|variant",
        ),
        (
            "id INT, col VARIANT",
            "id INT, col VARIANT NOT NULL",
            r"(?i)nullability",
        ),
        (
            "id INT",
            "id INT, v VARIANT NOT NULL",
            r"(?i)required",
        ),
        (
            "id INT",
            "id INT, s STRUCT<x: VARIANT NOT NULL>",
            r"(?i)required",
        ),
        (
            "id INT",
            "id INT, s STRUCT<metadata: BINARY NOT NULL, value: BINARY NOT NULL>",
            r"(?i)required",
        ),
    ],
)
def test_delta_replace_columns_rejects_incompatible_variant_changes(
    spark, tmp_path: Path, initial_schema: str, replacement_schema: str, error_pattern: str
):
    table = "delta_variant_replace_reject"
    path = tmp_path / "replace_reject"
    location = escape_sql_string_literal(str(path))
    spark.sql(
        f"CREATE TABLE {table} ({initial_schema}) USING delta LOCATION '{location}' "
        "TBLPROPERTIES ('delta.enableTypeWidening' = 'true')"
    ).collect()
    try:
        before = _tree(path)
        with pytest.raises(Exception, match=error_pattern):
            spark.sql(f"ALTER TABLE {table} REPLACE COLUMNS ({replacement_schema})").collect()
        assert _tree(path) == before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}").collect()


@pytest.mark.parametrize(
    "alter_clause",
    [
        "ADD COLUMNS (v VARIANT NOT NULL)",
        "ADD COLUMNS (st STRUCT<x: VARIANT NOT NULL>)",
        "ADD COLUMN nested.v VARIANT NOT NULL",
        "ADD COLUMNS (arr ARRAY<STRUCT<x: VARIANT NOT NULL>>)",
        "ADD COLUMNS (m MAP<STRING, STRUCT<x: VARIANT NOT NULL>>)",
        "ADD COLUMNS (ordinary STRUCT<metadata: BINARY NOT NULL, value: BINARY NOT NULL>)",
        "ADD COLUMNS (arr ARRAY<STRUCT<metadata: BINARY NOT NULL, value: BINARY NOT NULL>>)",
    ],
)
def test_delta_add_columns_rejects_required_variant_and_ordinary_binary_structs(
    spark, tmp_path: Path, alter_clause: str
):
    table = "delta_variant_add_required_reject"
    path = tmp_path / "add_required_reject"
    location = escape_sql_string_literal(str(path))
    spark.sql(f"CREATE TABLE {table} (id INT, nested STRUCT<a: INT>) USING delta LOCATION '{location}'").collect()
    try:
        before = _tree(path)
        with pytest.raises(Exception, match=r"(?i)required column"):
            spark.sql(f"ALTER TABLE {table} {alter_clause}").collect()
        assert _tree(path) == before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}").collect()


@pytest.mark.parametrize(
    "alter_clause",
    [
        "ADD COLUMN v.sub INT",
        "DROP COLUMN v.value",
        "DROP COLUMN v.metadata",
        "RENAME COLUMN v.value TO val",
        "ALTER COLUMN v.metadata COMMENT 'bad'",
        "ALTER COLUMN v.value DROP NOT NULL",
        "ADD COLUMN nested.v.sub INT",
        "ADD COLUMN arr.element.sub INT",
        "DROP COLUMN m.value.value",
    ],
)
def test_delta_alter_columns_rejects_traversing_into_variant_storage(spark, tmp_path: Path, alter_clause: str):
    table = "delta_variant_nested_traverse_reject"
    path = tmp_path / "nested_traverse_reject"
    location = escape_sql_string_literal(str(path))
    spark.sql(
        f"""
        CREATE TABLE {table} (
          id INT,
          v VARIANT,
          nested STRUCT<v: VARIANT>,
          arr ARRAY<VARIANT>,
          m MAP<STRING, VARIANT>
        )
        USING delta
        LOCATION '{location}'
        TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
        """
    ).collect()
    try:
        before = _tree(path)
        with pytest.raises(Exception, match=r"(?i)variant"):
            spark.sql(f"ALTER TABLE {table} {alter_clause}").collect()
        assert _tree(path) == before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}").collect()


def test_delta_alter_columns_still_traverses_ordinary_binary_metadata_value_struct(spark, tmp_path: Path):
    table = "delta_ordinary_binary_struct_traverse"
    path = tmp_path / "ordinary_struct_traverse"
    location = escape_sql_string_literal(str(path))
    spark.sql(
        f"""
        CREATE TABLE {table} (
          id INT,
          ordinary STRUCT<metadata: BINARY, value: BINARY>
        )
        USING delta
        LOCATION '{location}'
        TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
        """
    ).collect()
    try:
        spark.sql(f"INSERT INTO {table} SELECT 1, named_struct('metadata', X'01', 'value', X'02')").collect()
        spark.sql(f"ALTER TABLE {table} ADD COLUMN ordinary.sub INT").collect()
        spark.sql(f"ALTER TABLE {table} DROP COLUMN ordinary.value").collect()
        rows = spark.sql(f"SELECT id, hex(ordinary.metadata) AS meta_hex, ordinary.sub AS sub FROM {table}").collect()
        assert rows == [Row(id=1, meta_hex="01", sub=None)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}").collect()
