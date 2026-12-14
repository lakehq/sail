# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

import json
from decimal import Decimal
from uuid import UUID

import pytest
from pyspark.sql.types import DecimalType, DoubleType, LongType

from pysail.testing._dev.spark.steps.iceberg import _find_latest_metadata, _latest_metadata_path
from pysail.testing.spark.utils.sql import escape_sql_string_literal

UUID_VALUE = "01234567-89ab-cdef-fedc-ba9876543210"
UUID_BYTES = UUID(UUID_VALUE).bytes


def _current_schema(metadata: dict) -> dict:
    return next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])


def _field_by_name(fields: list[dict], name: str) -> dict:
    return next(f for f in fields if f["name"] == name)


def _drop_tables(spark, *names: str) -> None:
    for name in names:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize(
    ("format_version", "merge_mode"),
    [
        ("2", "copy-on-write"),
        ("2", "merge-on-read"),
        ("3", "copy-on-write"),
        ("3", "merge-on-read"),
    ],
)
def test_iceberg_merge_with_schema_evolution_star_actions_cow_and_mor(spark, tmp_path, format_version, merge_mode):
    name = "iceberg_merge_evo_star"
    table_dir = tmp_path / "tbl"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"""
            CREATE TABLE {name} (id INT, value STRING) USING iceberg
            LOCATION '{location}'
            TBLPROPERTIES ('format-version' = '{format_version}', 'write.merge.mode' = '{merge_mode}')
            """
        )
        spark.sql(f"INSERT INTO {name} VALUES (1, 'old'), (2, 'keep')")

        before_meta = _find_latest_metadata(table_dir)
        assert len(before_meta["schemas"]) == 1
        assert before_meta["current-schema-id"] == 0
        assert before_meta["last-column-id"] == 2

        spark.sql(
            f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} AS target
            USING (SELECT * FROM VALUES (1, 'updated', 100), (3, 'inserted', 300) AS s(id, value, extra)) AS source
            ON target.id = source.id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        ).collect()

        rows = spark.sql(f"SELECT id, value, extra FROM {name} ORDER BY id").collect()
        assert [(r.id, r.value, r.extra) for r in rows] == [
            (1, "updated", 100),
            (2, "keep", None),
            (3, "inserted", 300),
        ]

        after_meta = _find_latest_metadata(table_dir)
        assert len(after_meta["schemas"]) == 2
        assert after_meta["current-schema-id"] == 1
        assert after_meta["last-column-id"] == 3
        fields = _current_schema(after_meta)["fields"]
        assert _field_by_name(fields, "id")["id"] == 1
        assert _field_by_name(fields, "value")["id"] == 2
        extra_field = _field_by_name(fields, "extra")
        assert extra_field["id"] == 3
        assert extra_field["required"] is False
    finally:
        _drop_tables(spark, name)


@pytest.mark.parametrize("merge_mode", ["copy-on-write", "merge-on-read"])
def test_iceberg_merge_with_schema_evolution_explicit_assignments_and_inserts(spark, tmp_path, merge_mode):
    name = "iceberg_merge_evo_explicit"
    table_dir = tmp_path / "tbl_explicit"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"""
            CREATE TABLE {name} (id INT, value STRING) USING iceberg
            LOCATION '{location}'
            TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = '{merge_mode}')
            """
        )
        spark.sql(f"INSERT INTO {name} VALUES (1, 'old'), (2, 'keep')")

        spark.sql(
            f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} AS target
            USING (SELECT * FROM VALUES (1, 'updated', 'tag-1'), (3, 'inserted', 'tag-3') AS s(id, value, new_col)) AS source
            ON target.id = source.id
            WHEN MATCHED THEN UPDATE SET target.value = source.value, target.new_col = source.new_col
            WHEN NOT MATCHED THEN INSERT (id, value, new_col) VALUES (source.id, source.value, source.new_col)
            """
        ).collect()

        rows = spark.sql(f"SELECT id, value, new_col FROM {name} ORDER BY id").collect()
        assert [(r.id, r.value, r.new_col) for r in rows] == [
            (1, "updated", "tag-1"),
            (2, "keep", None),
            (3, "inserted", "tag-3"),
        ]

        meta = _find_latest_metadata(table_dir)
        assert len(meta["schemas"]) == 2
        assert meta["current-schema-id"] == 1
        assert meta["last-column-id"] == 3
        new_col = _field_by_name(_current_schema(meta)["fields"], "new_col")
        assert new_col["id"] == 3
        assert new_col["required"] is False
    finally:
        _drop_tables(spark, name)


@pytest.mark.parametrize("merge_mode", ["copy-on-write", "merge-on-read"])
def test_iceberg_merge_with_schema_evolution_nested_struct_evolution(spark, tmp_path, merge_mode):
    name = "iceberg_merge_evo_struct"
    table_dir = tmp_path / "tbl_struct"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"""
            CREATE TABLE {name} (id INT, payload STRUCT<a: INT>) USING iceberg
            LOCATION '{location}'
            TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = '{merge_mode}')
            """
        )
        spark.sql(f"INSERT INTO {name} VALUES (1, named_struct('a', 10)), (2, named_struct('a', 20))")

        before_meta = _find_latest_metadata(table_dir)
        before_last_id = before_meta["last-column-id"]

        spark.sql(
            f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} AS target
            USING (SELECT * FROM VALUES
                (1, named_struct('a', 11, 'b', 'updated')),
                (3, named_struct('a', 30, 'b', 'inserted'))
                AS s(id, payload)) AS source
            ON target.id = source.id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        ).collect()

        rows = spark.sql(f"SELECT id, payload FROM {name} ORDER BY id").collect()
        assert [(r.id, (r.payload.a, r.payload.b)) for r in rows] == [
            (1, (11, "updated")),
            (2, (20, None)),
            (3, (30, "inserted")),
        ]

        after_meta = _find_latest_metadata(table_dir)
        assert len(after_meta["schemas"]) == 2
        assert after_meta["current-schema-id"] == 1
        assert after_meta["last-column-id"] == before_last_id + 1
        payload_field = _field_by_name(_current_schema(after_meta)["fields"], "payload")
        assert payload_field["type"]["type"] == "struct"
        payload_fields = payload_field["type"]["fields"]
        assert len(payload_fields) == 2
        b_field = _field_by_name(payload_fields, "b")
        assert b_field["id"] == before_last_id + 1
        assert b_field["required"] is False
    finally:
        _drop_tables(spark, name)


@pytest.mark.parametrize("merge_mode", ["copy-on-write", "merge-on-read"])
def test_iceberg_merge_with_schema_evolution_type_widening(spark, tmp_path, merge_mode):
    name = "iceberg_merge_evo_widen"
    table_dir = tmp_path / "tbl_widen"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"""
            CREATE TABLE {name} (id INT, cnt INT, score FLOAT, price DECIMAL(10, 2)) USING iceberg
            LOCATION '{location}'
            TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = '{merge_mode}')
            """
        )
        spark.sql(
            f"""
            INSERT INTO {name} VALUES
            (1, 10, CAST(1.5 AS FLOAT), CAST(12.34 AS DECIMAL(10, 2))),
            (2, 20, CAST(2.5 AS FLOAT), CAST(56.78 AS DECIMAL(10, 2)))
            """
        )

        before_meta = _find_latest_metadata(table_dir)
        assert before_meta["last-column-id"] == 4

        spark.sql(
            f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} AS target
            USING (SELECT * FROM VALUES
                (1, CAST(5000000000 AS BIGINT), CAST(1.25 AS DOUBLE), CAST(123456789012.34 AS DECIMAL(18, 2))),
                (3, CAST(9000000000 AS BIGINT), CAST(3.75 AS DOUBLE), CAST(987654321098.76 AS DECIMAL(18, 2)))
                AS s(id, cnt, score, price)) AS source
            ON target.id = source.id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        ).collect()

        df = spark.sql(f"SELECT id, cnt, score, price FROM {name} ORDER BY id")
        assert isinstance(df.schema["cnt"].dataType, LongType)
        assert isinstance(df.schema["score"].dataType, DoubleType)
        assert df.schema["price"].dataType == DecimalType(18, 2)

        rows = df.collect()
        assert [(r.id, r.cnt, r.price) for r in rows] == [
            (1, 5_000_000_000, Decimal("123456789012.34")),
            (2, 20, Decimal("56.78")),
            (3, 9_000_000_000, Decimal("987654321098.76")),
        ]
        assert rows[0].score == pytest.approx(1.25)
        assert rows[1].score == pytest.approx(2.5)
        assert rows[2].score == pytest.approx(3.75)

        after_meta = _find_latest_metadata(table_dir)
        assert len(after_meta["schemas"]) == 2
        assert after_meta["current-schema-id"] == 1
        assert after_meta["last-column-id"] == 4
        fields = _current_schema(after_meta)["fields"]
        assert _field_by_name(fields, "cnt")["type"] == "long"
        assert _field_by_name(fields, "score")["type"] == "double"
        assert _field_by_name(fields, "price")["type"] == "decimal(18,2)"
    finally:
        _drop_tables(spark, name)


def test_iceberg_merge_accept_any_schema_table_property(spark, tmp_path):
    name = "iceberg_merge_accept_any"
    table_dir = tmp_path / "tbl_accept_any"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"""
            CREATE TABLE {name} (id INT, value STRING) USING iceberg
            LOCATION '{location}'
            TBLPROPERTIES (
                'format-version' = '2',
                'write.merge.mode' = 'merge-on-read',
                'write.spark.accept-any-schema' = 'true'
            )
            """
        )
        spark.sql(f"INSERT INTO {name} VALUES (1, 'old'), (2, 'keep')")

        # Accepting unaligned input does not request a schema change for MERGE.
        spark.sql(
            f"""
            MERGE INTO {name} AS target
            USING (SELECT * FROM VALUES (1, 'new', 42), (3, 'ins', 99) AS s(id, value, extra)) AS source
            ON target.id = source.id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        ).collect()

        meta = _find_latest_metadata(table_dir)
        assert len(meta["schemas"]) == 1
        assert meta["current-schema-id"] == 0
        assert meta["last-column-id"] == 2

        spark.sql(
            f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} AS target
            USING (SELECT * FROM VALUES (1, 'new', 42), (3, 'ins', 99) AS s(id, value, extra)) AS source
            ON target.id = source.id
            WHEN MATCHED THEN UPDATE SET *
            """
        ).collect()

        rows = spark.sql(f"SELECT id, value, extra FROM {name} ORDER BY id").collect()
        assert [(r.id, r.value, r.extra) for r in rows] == [
            (1, "new", 42),
            (2, "keep", None),
            (3, "ins", 99),
        ]

        meta = _find_latest_metadata(table_dir)
        assert len(meta["schemas"]) == 2
        assert meta["current-schema-id"] == 1
        assert meta["last-column-id"] == 3
    finally:
        _drop_tables(spark, name)


def test_iceberg_merge_without_schema_evolution_rejects_unknown_columns(spark, tmp_path):
    name = "iceberg_merge_reject_unknown"
    table_dir = tmp_path / "tbl_reject"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"""
            CREATE TABLE {name} (id INT, value STRING) USING iceberg
            LOCATION '{location}'
            TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read')
            """
        )
        spark.sql(f"INSERT INTO {name} VALUES (1, 'old')")
        before_meta = _find_latest_metadata(table_dir)

        with pytest.raises(Exception, match="new_col"):
            spark.sql(
                f"""
                MERGE INTO {name} AS target
                USING (SELECT 1 AS id, 'new' AS value, 'extra' AS extra) AS source
                ON target.id = source.id
                WHEN MATCHED THEN UPDATE SET target.new_col = source.extra
                """
            ).collect()

        with pytest.raises(Exception, match="new_col"):
            spark.sql(
                f"""
                MERGE INTO {name} AS target
                USING (SELECT 2 AS id, 'ins' AS value, 'extra' AS extra) AS source
                ON target.id = source.id
                WHEN NOT MATCHED THEN INSERT (id, value, new_col) VALUES (source.id, source.value, source.extra)
                """
            ).collect()

        with pytest.raises(Exception, match="MERGE schema evolution cannot add reserved internal column"):
            spark.sql(
                f"""
                MERGE WITH SCHEMA EVOLUTION INTO {name} AS target
                USING (SELECT 1 AS id, 'new' AS value, 10 AS `__SAIL_OPERATION_TYPE`) AS source
                ON target.id = source.id
                WHEN MATCHED THEN UPDATE SET *
                """
            ).collect()

        after_meta = _find_latest_metadata(table_dir)
        assert after_meta["schemas"] == before_meta["schemas"]
        assert after_meta["current-schema-id"] == before_meta["current-schema-id"]
        assert after_meta["last-column-id"] == before_meta["last-column-id"]
    finally:
        _drop_tables(spark, name)


def test_iceberg_merge_with_schema_evolution_explicit_struct_and_type_widening(spark, tmp_path):
    name = "iceberg_merge_explicit_struct_widen"
    table_dir = tmp_path / "tbl_explicit_struct_widen"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"""
            CREATE TABLE {name} (id INT, cnt INT, payload STRUCT<a: INT>) USING iceberg
            LOCATION '{location}'
            TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read')
            """
        )
        spark.sql(f"INSERT INTO {name} VALUES (1, 10, named_struct('a', 1)), (2, 20, named_struct('a', 2))")

        spark.sql(
            f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} AS target
            USING (SELECT * FROM VALUES
                (1, CAST(5000000000 AS BIGINT), named_struct('a', 11, 'b', 'upd'), 'tag1'),
                (3, CAST(9000000000 AS BIGINT), named_struct('a', 33, 'b', 'ins'), 'tag3')
                AS s(id, cnt, payload, tag)) AS source
            ON target.id = source.id
            WHEN MATCHED THEN UPDATE SET target.cnt = source.cnt, target.payload = source.payload, target.tag = source.tag
            WHEN NOT MATCHED THEN INSERT (id, cnt, payload, tag) VALUES (source.id, source.cnt, source.payload, source.tag)
            WHEN NOT MATCHED BY SOURCE THEN UPDATE SET tag = 'unmatched'
            """
        ).collect()

        rows = spark.sql(f"SELECT id, cnt, payload, tag FROM {name} ORDER BY id").collect()
        assert [(r.id, r.cnt, (r.payload.a, r.payload.b), r.tag) for r in rows] == [
            (1, 5_000_000_000, (11, "upd"), "tag1"),
            (2, 20, (2, None), "unmatched"),
            (3, 9_000_000_000, (33, "ins"), "tag3"),
        ]
    finally:
        _drop_tables(spark, name)


@pytest.mark.parametrize("merge_mode", ["copy-on-write", "merge-on-read"])
def test_iceberg_merge_with_schema_evolution_insert_only_fast_append(spark, tmp_path, merge_mode):
    name = "iceberg_merge_insert_only"
    table_dir = tmp_path / "tbl_insert_only"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"""
            CREATE TABLE {name} (id INT, value STRING) USING iceberg
            LOCATION '{location}'
            TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = '{merge_mode}')
            """
        )
        spark.sql(f"INSERT INTO {name} VALUES (1, 'old')")

        spark.sql(
            f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} AS target
            USING (SELECT * FROM VALUES (1, 'ignored', 10), (2, 'inserted', 20) AS s(id, value, extra)) AS source
            ON target.id = source.id
            WHEN NOT MATCHED THEN INSERT *
            """
        ).collect()

        rows = spark.sql(f"SELECT id, value, extra FROM {name} ORDER BY id").collect()
        assert [(r.id, r.value, r.extra) for r in rows] == [
            (1, "old", None),
            (2, "inserted", 20),
        ]

        meta = _find_latest_metadata(table_dir)
        assert len(meta["schemas"]) == 2
        assert meta["current-schema-id"] == 1
        assert meta["last-column-id"] == 3
    finally:
        _drop_tables(spark, name)


def test_iceberg_merge_with_schema_evolution_rejects_incompatible_type(spark, tmp_path):
    name = "iceberg_merge_reject_incompat"
    table_dir = tmp_path / "tbl_incompat"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"""
            CREATE TABLE {name} (id INT, cnt INT) USING iceberg
            LOCATION '{location}'
            TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read')
            """
        )
        spark.sql(f"INSERT INTO {name} VALUES (1, 10)")
        before_meta = _find_latest_metadata(table_dir)

        with pytest.raises(Exception, match=r"INCOMPATIBLE_DATA_FOR_TABLE|Cannot safely cast"):
            spark.sql(
                f"""
                MERGE WITH SCHEMA EVOLUTION INTO {name} AS target
                USING (SELECT 1 AS id, 'not_an_int' AS cnt) AS source
                ON target.id = source.id
                WHEN MATCHED THEN UPDATE SET *
                """
            ).collect()

        after_meta = _find_latest_metadata(table_dir)
        assert after_meta["schemas"] == before_meta["schemas"]
        assert after_meta["current-schema-id"] == before_meta["current-schema-id"]
    finally:
        _drop_tables(spark, name)


def test_iceberg_merge_with_schema_evolution_source_has_fewer_columns(spark, tmp_path):
    name = "iceberg_merge_fewer_cols"
    table_dir = tmp_path / "tbl_fewer_cols"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"""
            CREATE TABLE {name} (id INT, dep STRING, salary INT) USING iceberg
            LOCATION '{location}'
            TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read')
            """
        )
        spark.sql(f"INSERT INTO {name} VALUES (1, 'hr', 100), (2, 'software', 200)")

        spark.sql(
            f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} AS target
            USING (SELECT * FROM VALUES (1, 'hr-updated'), (3, 'finance') AS s(id, dep)) AS source
            ON target.id = source.id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        ).collect()

        rows = spark.sql(f"SELECT id, dep, salary FROM {name} ORDER BY id").collect()
        assert [(r.id, r.dep, r.salary) for r in rows] == [
            (1, "hr-updated", 100),
            (2, "software", 200),
            (3, "finance", None),
        ]
    finally:
        _drop_tables(spark, name)


def test_iceberg_merge_with_schema_evolution_nested_struct_source_has_fewer_fields(spark, tmp_path):
    name = "iceberg_merge_struct_fewer"
    table_dir = tmp_path / "tbl_struct_fewer"
    location = escape_sql_string_literal(str(table_dir))
    setting = "spark.sql.mergeNestedTypeCoercion.enabled"
    original = spark.conf.get(setting, "false")
    try:
        spark.sql(
            f"""
            CREATE TABLE {name} (id INT, s STRUCT<c1: INT, c2: STRING, c3: INT>) USING iceberg
            LOCATION '{location}'
            TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read')
            """
        )
        spark.sql(
            f"""
            INSERT INTO {name} VALUES
            (1, named_struct('c1', 100, 'c2', 'aa', 'c3', 1000)),
            (2, named_struct('c1', 200, 'c2', 'bb', 'c3', 2000))
            """
        )

        merge = f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} AS target
            USING (SELECT * FROM VALUES
                (1, named_struct('c1', 10, 'c2', 'a')),
                (3, named_struct('c1', 30, 'c2', 'c'))
                AS src(id, s)) AS source
            ON target.id = source.id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """
        spark.conf.set(setting, "false")
        with pytest.raises(Exception, match="CANNOT_SAFELY_CAST"):
            spark.sql(merge).collect()

        spark.conf.set(setting, "true")
        spark.sql(merge).collect()

        rows = spark.sql(f"SELECT id, s FROM {name} ORDER BY id").collect()
        assert [(r.id, (r.s.c1, r.s.c2, r.s.c3)) for r in rows] == [
            (1, (10, "a", 1000)),
            (2, (200, "bb", 2000)),
            (3, (30, "c", None)),
        ]
    finally:
        spark.conf.set(setting, original)
        _drop_tables(spark, name)


def test_iceberg_merge_with_schema_evolution_disabled_by_table_property(spark, tmp_path):
    name = "iceberg_merge_evo_disabled"
    table_dir = tmp_path / "tbl_disabled"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"""
            CREATE TABLE {name} (id INT, dep STRING) USING iceberg
            LOCATION '{location}'
            TBLPROPERTIES (
                'format-version' = '2',
                'write.merge.mode' = 'merge-on-read',
                'write.spark.auto-schema-evolution.enabled' = 'false'
            )
            """
        )
        spark.sql(f"INSERT INTO {name} VALUES (1, 'hr'), (2, 'software')")

        spark.sql(
            f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} AS target
            USING (SELECT * FROM VALUES (1, 'hr-new', 100), (3, 'finance', 300) AS s(id, dep, salary)) AS source
            ON target.id = source.id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        ).collect()

        df = spark.sql(f"SELECT * FROM {name} ORDER BY id")
        assert len(df.columns) == 2
        assert [(r.id, r.dep) for r in df.collect()] == [
            (1, "hr-new"),
            (2, "software"),
            (3, "finance"),
        ]

        meta = _find_latest_metadata(table_dir)
        assert len(meta["schemas"]) == 1
        assert meta["current-schema-id"] == 0
        assert meta["last-column-id"] == 2
    finally:
        _drop_tables(spark, name)


def test_iceberg_merge_with_schema_evolution_nested_and_top_level_uuid_addition(spark, tmp_path):
    target_name = "iceberg_merge_evo_uuid_target"
    nested_src_name = "iceberg_merge_evo_uuid_nested_src"
    top_src_name = "iceberg_merge_evo_uuid_top_src"
    target_dir = tmp_path / "tbl_uuid_target"
    nested_src_dir = tmp_path / "tbl_uuid_nested_src"
    top_src_dir = tmp_path / "tbl_uuid_top_src"
    try:
        spark.sql(
            f"""
            CREATE TABLE {target_name} (id INT, v STRUCT<a: INT>) USING iceberg
            LOCATION '{escape_sql_string_literal(str(target_dir))}'
            TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write')
            """
        )
        spark.sql(f"INSERT INTO {target_name} VALUES (1, named_struct('a', 10))")

        spark.sql(
            f"""
            CREATE TABLE {nested_src_name} (id INT, v STRUCT<a: INT, u: UUID>) USING iceberg
            LOCATION '{escape_sql_string_literal(str(nested_src_dir))}'
            TBLPROPERTIES ('format-version' = '2')
            """
        )
        spark.sql(f"INSERT INTO {nested_src_name} SELECT 1, named_struct('a', 10, 'u', CAST('{UUID_VALUE}' AS UUID))")

        spark.sql(
            f"""
            MERGE WITH SCHEMA EVOLUTION INTO {target_name} t
            USING {nested_src_name} AS s ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET v.u = s.v.u
            """
        ).collect()

        meta = _find_latest_metadata(target_dir)
        v_field = _field_by_name(_current_schema(meta)["fields"], "v")
        assert v_field["type"]["type"] == "struct"
        u_field = _field_by_name(v_field["type"]["fields"], "u")
        assert u_field["type"] == "uuid"

        spark.sql(
            f"""
            CREATE TABLE {top_src_name} (id INT, top_u UUID) USING iceberg
            LOCATION '{escape_sql_string_literal(str(top_src_dir))}'
            TBLPROPERTIES ('format-version' = '2')
            """
        )
        spark.sql(f"INSERT INTO {top_src_name} SELECT 1, CAST('{UUID_VALUE}' AS UUID)")

        spark.sql(
            f"""
            MERGE WITH SCHEMA EVOLUTION INTO {target_name} t
            USING {top_src_name} AS s ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET top_u = s.top_u
            """
        ).collect()

        meta_after_top = _find_latest_metadata(target_dir)
        top_u_field = _field_by_name(_current_schema(meta_after_top)["fields"], "top_u")
        assert top_u_field["type"] == "uuid"

        rows = spark.sql(f"SELECT id, v.u AS nested_u, top_u FROM {target_name} ORDER BY id").collect()
        assert [(r.id, bytes(r.nested_u), bytes(r.top_u)) for r in rows] == [(1, UUID_BYTES, UUID_BYTES)]
    finally:
        _drop_tables(spark, target_name, nested_src_name, top_src_name)


def test_iceberg_merge_with_schema_evolution_safe_source_to_target_promotions(spark, tmp_path):
    name = "iceberg_merge_safe_promotions"
    table_dir = tmp_path / "tbl_safe_promotions"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"""
            CREATE TABLE {name} (id BIGINT, score DOUBLE, price DECIMAL(18, 2)) USING iceberg
            LOCATION '{location}'
            TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write')
            """
        )
        spark.sql(
            f"""
            INSERT INTO {name} VALUES
            (CAST(1 AS BIGINT), CAST(1.5 AS DOUBLE), CAST(12.34 AS DECIMAL(18, 2))),
            (CAST(2 AS BIGINT), CAST(2.5 AS DOUBLE), CAST(56.78 AS DECIMAL(18, 2)))
            """
        )

        spark.sql(
            f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} t
            USING (SELECT * FROM VALUES
                (1, CAST(3.25 AS FLOAT), CAST(99.95 AS DECIMAL(10, 2)), 'updated'),
                (3, CAST(4.5 AS FLOAT), CAST(10.00 AS DECIMAL(10, 2)), 'inserted')
                AS s(id, score, price, extra)) AS s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        ).collect()

        meta = _find_latest_metadata(table_dir)
        fields = _current_schema(meta)["fields"]
        assert _field_by_name(fields, "id")["type"] == "long"
        assert _field_by_name(fields, "score")["type"] == "double"
        assert _field_by_name(fields, "price")["type"] == "decimal(18,2)"
        assert _field_by_name(fields, "extra")["type"] == "string"

        rows = spark.sql(f"SELECT id, score, price, extra FROM {name} ORDER BY id").collect()
        assert [(r.id, r.score, r.price, r.extra) for r in rows] == [
            (1, 3.25, Decimal("99.95"), "updated"),
            (2, 2.5, Decimal("56.78"), None),
            (3, 4.5, Decimal("10.00"), "inserted"),
        ]
    finally:
        _drop_tables(spark, name)


def test_iceberg_merge_with_schema_evolution_rhs_references_added_column(spark, tmp_path):
    name = "iceberg_merge_rhs_added_col"
    table_dir = tmp_path / "tbl_rhs_added_col"
    location = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"""
            CREATE TABLE {name} (id INT, u INT) USING iceberg
            LOCATION '{location}'
            TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write')
            """
        )
        spark.sql(f"INSERT INTO {name} VALUES (1, 10), (2, 20)")

        spark.sql(
            f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} t
            USING (SELECT * FROM VALUES (1, 5) AS s(id, extra)) AS s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET extra = s.extra, u = coalesce(t.extra, 27)
            """
        ).collect()

        rows = spark.sql(f"SELECT id, u, extra FROM {name} ORDER BY id").collect()
        assert [(r.id, r.u, r.extra) for r in rows] == [
            (1, 27, 5),
            (2, 20, None),
        ]
    finally:
        _drop_tables(spark, name)


def test_iceberg_merge_with_schema_evolution_strips_source_nested_defaults(spark, tmp_path):
    target_name = "iceberg_merge_strip_defaults_target"
    src_name = "iceberg_merge_strip_defaults_src"
    target_dir = tmp_path / "tbl_strip_defaults_target"
    src_dir = tmp_path / "tbl_strip_defaults_src"
    try:
        spark.sql(
            f"""
            CREATE TABLE {target_name} (id INT, v STRUCT<a: INT>) USING iceberg
            LOCATION '{escape_sql_string_literal(str(target_dir))}'
            TBLPROPERTIES ('format-version' = '3', 'write.merge.mode' = 'merge-on-read')
            """
        )
        spark.sql(f"INSERT INTO {target_name} VALUES (1, named_struct('a', 10)), (2, named_struct('a', 20))")

        spark.sql(
            f"""
            CREATE TABLE {src_name} (id INT, v STRUCT<a: INT, b: INT>) USING iceberg
            LOCATION '{escape_sql_string_literal(str(src_dir))}'
            TBLPROPERTIES ('format-version' = '3')
            """
        )
        spark.sql(f"INSERT INTO {src_name} VALUES (1, named_struct('a', 11, 'b', 99))")

        src_meta_path = _latest_metadata_path(src_dir)
        src_meta = json.loads(src_meta_path.read_text())
        src_v = _field_by_name(_current_schema(src_meta)["fields"], "v")
        src_b = _field_by_name(src_v["type"]["fields"], "b")
        src_b["initial-default"] = 7
        src_b["write-default"] = 7
        src_meta_path.write_text(json.dumps(src_meta))

        src_meta_reloaded = _find_latest_metadata(src_dir)
        src_v_reloaded = _field_by_name(_current_schema(src_meta_reloaded)["fields"], "v")
        src_b_reloaded = _field_by_name(src_v_reloaded["type"]["fields"], "b")
        assert src_b_reloaded["initial-default"] == 7
        assert src_b_reloaded["write-default"] == 7

        spark.sql(
            f"""
            MERGE WITH SCHEMA EVOLUTION INTO {target_name} t
            USING {src_name} AS s ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET *
            """
        ).collect()

        target_meta = _find_latest_metadata(target_dir)
        target_v = _field_by_name(_current_schema(target_meta)["fields"], "v")
        target_b = _field_by_name(target_v["type"]["fields"], "b")
        assert "initial-default" not in target_b
        assert "write-default" not in target_b

        rows = spark.sql(f"SELECT id, v FROM {target_name} ORDER BY id").collect()
        assert [(r.id, (r.v.a, r.v.b)) for r in rows] == [
            (1, (11, 99)),
            (2, (20, None)),
        ]
    finally:
        _drop_tables(spark, target_name, src_name)


def test_iceberg_merge_case_sensitive_qualifier_stripping(spark, tmp_path):
    name = "t"
    table_dir = tmp_path / "tbl_case_sensitive_qual"
    location = escape_sql_string_literal(str(table_dir))
    setting = "spark.sql.caseSensitive"
    original = spark.conf.get(setting, "false")
    try:
        spark.conf.set(setting, "true")
        spark.sql(
            f"""
            CREATE TABLE {name} (id INT, a INT, T STRUCT<a: INT>) USING iceberg
            LOCATION '{location}'
            TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write')
            """
        )
        spark.sql(f"INSERT INTO {name} VALUES (1, 10, named_struct('a', 100))")

        spark.sql(
            f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name}
            USING (SELECT 1 AS id, named_struct('a', 200) AS T, 999 AS a) AS s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET T.a = s.T.a
            """
        ).collect()

        rows = spark.sql(f"SELECT id, a, T FROM {name} ORDER BY id").collect()
        assert [(r.id, r.a, (r.T.a,)) for r in rows] == [(1, 10, (200,))]
    finally:
        spark.conf.set(setting, original)
        _drop_tables(spark, name)


def test_iceberg_merge_nested_coercion_expands_required_child_under_nullable_parent(spark, tmp_path):
    name = "iceberg_merge_nullable_parent_required_child"
    table_dir = tmp_path / "tbl_nullable_parent_required_child"
    location = escape_sql_string_literal(str(table_dir))
    setting = "spark.sql.mergeNestedTypeCoercion.enabled"
    original = spark.conf.get(setting, "false")
    try:
        spark.conf.set(setting, "true")
        spark.sql(
            f"""
            CREATE TABLE {name} (id INT, v STRUCT<x: STRUCT<a: INT> NOT NULL>) USING iceberg
            LOCATION '{location}'
            TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write')
            """
        )
        spark.sql(f"INSERT INTO {name} VALUES (1, named_struct('x', named_struct('a', 10)))")

        spark.sql(
            f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} AS t
            USING (
                SELECT 1 AS id, named_struct('x', CAST(NULL AS STRUCT<a: INT, c: INT>)) AS v
            ) AS s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET *
            """
        ).collect()

        rows = spark.sql(f"SELECT id, v FROM {name} ORDER BY id").collect()
        assert [(r.id, (r.v.x.a, r.v.x.c)) for r in rows] == [(1, (None, None))]
    finally:
        spark.conf.set(setting, original)
        _drop_tables(spark, name)
