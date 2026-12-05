# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: S608

"""Integration tests for standalone Delta mergeSchema, has_truthy_option, and path-based SQL INSERT."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

import pyspark.sql.functions as F  # noqa: N812
import pytest
from pyspark.sql import Row

from pysail.testing.spark.utils.sql import escape_sql_identifier, escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _commits, _effective, _temp_delta_table

if TYPE_CHECKING:
    from pathlib import Path


def _latest_identity_high_water_mark(path: Path, column_name: str) -> int | None:
    schema = json.loads(_effective(path, "metaData")["schemaString"])
    for field in schema["fields"]:
        if field["name"] == column_name:
            return field.get("metadata", {}).get("delta.identity.highWaterMark")
    return None


@pytest.mark.parametrize("layout", ["unpartitioned", "partitioned"])
def test_standalone_save_merge_schema_with_not_null_columns(spark, tmp_path: Path, layout: str):
    partitioned = layout == "partitioned"
    path = tmp_path / f"range_merge_{layout}"
    base = spark.range(3).withColumn("p", F.lit("a"))
    writer = base.write.format("delta").mode("overwrite")
    if partitioned:
        writer = writer.partitionBy("p")
    writer.save(str(path))

    # Append a nullable extra column via standalone path write with mergeSchema=true.
    evolved = spark.createDataFrame([(3, "b", 42), (4, "a", 99)], "id BIGINT, p STRING, extra INT")
    evolved.write.format("delta").mode("append").option("mergeSchema", "true").save(str(path))

    rows = spark.read.format("delta").load(str(path)).orderBy("id").collect()
    assert rows == [
        Row(id=0, p="a", extra=None),
        Row(id=1, p="a", extra=None),
        Row(id=2, p="a", extra=None),
        Row(id=3, p="b", extra=42),
        Row(id=4, p="a", extra=99),
    ]

    # Reordered columns + case-mismatched existing column names also work with mergeSchema=true.
    reordered = spark.createDataFrame([("tag", "c", 5)], "note STRING, p STRING, ID BIGINT")
    reordered.write.format("delta").mode("append").option("mergeSchema", "true").save(str(path))

    rows = spark.read.format("delta").load(str(path)).orderBy("id").collect()
    assert rows[-1] == Row(id=5, p="c", extra=None, note="tag")

    # NOT NULL on existing column `id` must STILL be enforced when mergeSchema=true.
    commits_before = _commits(path)
    bad = spark.createDataFrame([(None, "a", 7)], "id BIGINT, p STRING, extra INT")
    with pytest.raises(Exception, match="DELTA_NOT_NULL_CONSTRAINT_VIOLATED"):
        bad.write.format("delta").mode("append").option("mergeSchema", "true").save(str(path))
    assert _commits(path) == commits_before


@pytest.mark.parametrize("api", ["path", "table"])
def test_merge_schema_enforces_check_constraints_and_omitted_columns(spark, tmp_path: Path, api: str):
    path = tmp_path / f"check_merge_{api}"
    loc = escape_sql_string_literal(str(path))
    with _temp_delta_table(
        spark,
        "delta_merge_check",
        f"CREATE TABLE {{name}} (id INT NOT NULL, val INT, opt INT) USING delta LOCATION '{loc}'",
    ) as table:
        spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT positive_id CHECK (id > 0)").collect()
        spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT valid_val CHECK (val > 0)").collect()
        spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT valid_opt CHECK (opt IS NULL OR opt > 0)").collect()
        spark.sql(f"INSERT INTO {table} VALUES (1, 10, 5)").collect()

        def _append(df):
            writer = df.write.format("delta").mode("append").option("mergeSchema", "true")
            if api == "path":
                writer.save(str(path))
            else:
                writer.saveAsTable(table)

        # Valid append with a new column and omitted nullable `opt` (allowed by `opt IS NULL OR opt > 0`).
        _append(spark.createDataFrame([(2, 20, "ok")], "id INT, val INT, extra STRING"))
        assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == [
            Row(id=1, val=10, opt=5, extra=None),
            Row(id=2, val=20, opt=None, extra="ok"),
        ]

        commits_before = _commits(path)

        # Violating CHECK on provided column `id <= 0` must STILL fail.
        with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
            _append(spark.createDataFrame([(0, 20, "bad")], "id INT, val INT, extra STRING"))

        # Violating NOT NULL on `id` must STILL fail.
        with pytest.raises(Exception, match="DELTA_NOT_NULL_CONSTRAINT_VIOLATED"):
            _append(spark.createDataFrame([(None, 20, "bad")], "id INT, val INT, extra STRING"))

        # Omitting nullable `val` binds `val` to NULL, which violates `val > 0`!
        with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
            _append(spark.createDataFrame([(3, "missing_val")], "id INT, extra STRING"))

        assert _commits(path) == commits_before


@pytest.mark.parametrize("api", ["path", "table"])
def test_merge_schema_enforces_generated_and_default_columns(spark, tmp_path: Path, api: str):
    path = tmp_path / f"gen_default_merge_{api}"
    loc = escape_sql_string_literal(str(path))
    with _temp_delta_table(
        spark,
        "delta_merge_gen_default",
        (
            f"CREATE TABLE {{name}} ("
            "id INT NOT NULL, "
            "doubled INT GENERATED ALWAYS AS (id * 2), "
            "tag STRING DEFAULT 'default_tag'"
            f") USING delta LOCATION '{loc}' "
            "TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')"
        ),
    ) as table:
        spark.sql(f"INSERT INTO {table} (id) VALUES (1)").collect()

        def _append(df):
            writer = df.write.format("delta").mode("append").option("mergeSchema", "true")
            if api == "path":
                writer.save(str(path))
            else:
                writer.saveAsTable(table)

        # Omitted generated and default columns must be computed while adding `extra`.
        _append(spark.createDataFrame([(3, "added")], "id INT, extra STRING"))
        assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == [
            Row(id=1, doubled=2, tag="default_tag", extra=None),
            Row(id=3, doubled=6, tag="default_tag", extra="added"),
        ]

        # Explicit mismatched generated column value must STILL be rejected with mergeSchema=true.
        commits_before = _commits(path)
        with pytest.raises(Exception, match="DELTA_GENERATED_COLUMNS_VALUE_MISMATCH"):
            _append(spark.createDataFrame([(4, 999, "custom", "bad")], "id INT, doubled INT, tag STRING, extra STRING"))
        assert _commits(path) == commits_before


@pytest.mark.parametrize("api", ["path", "table"])
@pytest.mark.parametrize("generation", ["ALWAYS", "BY DEFAULT"])
def test_merge_schema_enforces_and_tracks_identity_columns(spark, tmp_path: Path, api: str, generation: str):
    path = tmp_path / f"identity_merge_{api}_{generation.replace(' ', '_')}"
    loc = escape_sql_string_literal(str(path))
    with _temp_delta_table(
        spark,
        "delta_merge_identity",
        (
            f"CREATE TABLE {{name}} (id BIGINT GENERATED {generation} AS IDENTITY, label STRING) "
            f"USING delta LOCATION '{loc}'"
        ),
    ) as table:
        spark.sql(f"INSERT INTO {table} (label) VALUES ('first')").collect()
        hwm_before = _latest_identity_high_water_mark(path, "id")
        assert hwm_before is not None

        def _append(df):
            writer = df.write.format("delta").mode("append").option("mergeSchema", "true")
            if api == "path":
                writer.save(str(path))
            else:
                writer.saveAsTable(table)

        # Append omitting `id` while adding `extra`: identity must be generated and HWM updated.
        _append(spark.createDataFrame([("second", 200)], "label STRING, extra INT"))
        hwm_after = _latest_identity_high_water_mark(path, "id")
        assert hwm_after is not None
        assert hwm_after > hwm_before

        # Subsequent SQL insert must allocate strictly above the tracked high-water mark.
        spark.sql(f"INSERT INTO {table} (label) VALUES ('third')").collect()
        rows = spark.read.format("delta").load(str(path)).orderBy("id").collect()
        assert [row.label for row in rows] == ["first", "second", "third"]
        assert [row.extra for row in rows] == [None, 200, None]
        assert len({row.id for row in rows}) == 3

        # Explicit identity column insert: forbidden for ALWAYS, allowed for BY DEFAULT.
        explicit = spark.createDataFrame([(1000, "explicit", 999)], "id BIGINT, label STRING, extra INT")
        if generation == "ALWAYS":
            commits_before = _commits(path)
            with pytest.raises(Exception, match="GENERATED ALWAYS AS IDENTITY"):
                _append(explicit)
            assert _commits(path) == commits_before
        else:
            _append(explicit)
            assert spark.read.format("delta").load(str(path)).where("id = 1000").collect() == [
                Row(id=1000, label="explicit", extra=999)
            ]


@pytest.mark.parametrize("partition_nullability", ["not-null-part", "nullable-part"])
def test_standalone_merge_schema_rejects_missing_partition_column(spark, tmp_path: Path, partition_nullability: str):
    path = tmp_path / f"missing_part_{partition_nullability}"
    loc = escape_sql_string_literal(str(path))
    part_nullability = "" if partition_nullability == "nullable-part" else " NOT NULL"
    with _temp_delta_table(
        spark,
        "delta_merge_missing_part",
        f"CREATE TABLE {{name}} (id INT NOT NULL, p STRING{part_nullability}) USING delta PARTITIONED BY (p) LOCATION '{loc}'",
    ) as table:
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a')").collect()
        commits_before = _commits(path)
        missing_part = spark.createDataFrame([(2, 10)], "id INT, extra INT")
        with pytest.raises(Exception, match=r"(?i)(partition column|not found)"):
            missing_part.write.format("delta").mode("append").option("mergeSchema", "true").save(str(path))
        assert _commits(path) == commits_before


@pytest.mark.parametrize("type_widening", ["widening-off", "widening-on"])
def test_standalone_merge_schema_with_not_null_respects_type_widening(spark, tmp_path: Path, type_widening: str):
    widening_enabled = type_widening == "widening-on"
    path = tmp_path / f"not_null_widening_{type_widening}"
    loc = escape_sql_string_literal(str(path))
    props = " TBLPROPERTIES ('delta.enableTypeWidening' = 'true')" if widening_enabled else ""
    with _temp_delta_table(
        spark,
        "delta_merge_not_null_widening",
        f"CREATE TABLE {{name}} (id INT NOT NULL, v INT) USING delta LOCATION '{loc}'{props}",
    ) as table:
        spark.sql(f"INSERT INTO {table} VALUES (1, 10)").collect()
        widened = spark.createDataFrame([(2, 2**40, "ok")], "id INT, v BIGINT, extra STRING")
        if widening_enabled:
            widened.write.format("delta").mode("append").option("mergeSchema", "true").save(str(path))
            result = spark.read.format("delta").load(str(path)).orderBy("id")
            assert result.schema["v"].dataType.simpleString() == "bigint"
            assert result.collect() == [Row(id=1, v=10, extra=None), Row(id=2, v=2**40, extra="ok")]
        else:
            commits_before = _commits(path)
            with pytest.raises(Exception, match=r"(?i)(type widening|schema)"):
                widened.write.format("delta").mode("append").option("mergeSchema", "true").save(str(path))
            assert _commits(path) == commits_before


@pytest.mark.parametrize("api", ["path", "table"])
def test_merge_schema_option_last_wins_and_rejects_one(spark, tmp_path: Path, api: str):
    path = tmp_path / f"truthy_option_{api}"
    loc = escape_sql_string_literal(str(path))
    with _temp_delta_table(
        spark,
        "delta_truthy_option",
        f"CREATE TABLE {{name}} (id INT NOT NULL, v INT) USING delta LOCATION '{loc}'",
    ) as table:
        spark.sql(f"INSERT INTO {table} VALUES (1, 10)").collect()
        evolved = spark.createDataFrame([(2, 20, "extra_val")], "id INT, v INT, extra STRING")

        def _save(writer):
            if api == "path":
                writer.save(str(path))
            else:
                writer.saveAsTable(table)

        commits_before = _commits(path)

        # Last-wins: mergeSchema=true followed by mergeSchema=false must reject the extra column.
        with pytest.raises(Exception, match=r"(?i)(column not found|not found in table schema)"):
            _save(
                evolved.write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .option("mergeSchema", "false")
            )

        # Spark/Delta/Iceberg reject "1" for boolean options; has_truthy_option must NOT treat "1" as true.
        with pytest.raises(Exception, match=r"(?i)(column not found|not found in table schema|invalid)"):
            _save(evolved.write.format("delta").mode("append").option("mergeSchema", "1"))

        assert _commits(path) == commits_before

        # Last-wins in the opposite direction: mergeSchema=false followed by mergeSchema=true must succeed.
        _save(evolved.write.format("delta").mode("append").option("mergeSchema", "false").option("mergeSchema", "true"))
        assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == [
            Row(id=1, v=10, extra=None),
            Row(id=2, v=20, extra="extra_val"),
        ]


def test_sql_insert_into_and_overwrite_delta_path_table(spark, tmp_path: Path):
    path = tmp_path / "insert_path_table"
    target = f"delta.`{escape_sql_identifier(str(path))}`"

    # Initialize a partitioned Delta table on disk with NOT NULL and CHECK constraints.
    loc = escape_sql_string_literal(str(path))
    with _temp_delta_table(
        spark,
        "delta_path_insert_seed",
        f"CREATE TABLE {{name}} (id INT NOT NULL, p STRING, v STRING DEFAULT 'def') USING delta "
        f"PARTITIONED BY (p) LOCATION '{loc}' "
        "TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')",
    ) as seed:
        spark.sql(f"ALTER TABLE {seed} ADD CONSTRAINT id_positive CHECK (id > 0)").collect()
        spark.sql(f"INSERT INTO {seed} VALUES (1, 'a', 'init')").collect()

    # Positional INSERT INTO delta.`/path`
    spark.sql(f"INSERT INTO {target} VALUES (2, 'a', 'pos')").collect()

    # BY NAME INSERT INTO delta.`/path` (reordered columns)
    spark.sql(f"INSERT INTO {target} BY NAME SELECT 'by_name' AS v, 'b' AS p, 3 AS id").collect()

    # Explicit column list INSERT INTO delta.`/path` (omitting `v` -> picks up DEFAULT)
    spark.sql(f"INSERT INTO {target} (p, id) VALUES ('b', 4)").collect()

    # Static PARTITION INSERT INTO delta.`/path`
    spark.sql(f"INSERT INTO {target} PARTITION (p = 'c') VALUES (5, 'part_ins')").collect()

    assert spark.sql(f"SELECT id, p, v FROM {target} ORDER BY id").collect() == [
        Row(id=1, p="a", v="init"),
        Row(id=2, p="a", v="pos"),
        Row(id=3, p="b", v="by_name"),
        Row(id=4, p="b", v="def"),
        Row(id=5, p="c", v="part_ins"),
    ]

    # Constraints are enforced on path-based SQL INSERT.
    commits_before = _commits(path)
    with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
        spark.sql(f"INSERT INTO {target} VALUES (0, 'a', 'bad')").collect()
    with pytest.raises(Exception, match="DELTA_NOT_NULL_CONSTRAINT_VIOLATED"):
        spark.sql(f"INSERT INTO {target} VALUES (NULL, 'a', 'bad')").collect()
    assert _commits(path) == commits_before

    # Static PARTITION INSERT OVERWRITE replaces only partition p='a'.
    spark.sql(f"INSERT OVERWRITE {target} PARTITION (p = 'a') VALUES (10, 'over_a')").collect()
    assert spark.sql(f"SELECT id, p, v FROM {target} ORDER BY id").collect() == [
        Row(id=3, p="b", v="by_name"),
        Row(id=4, p="b", v="def"),
        Row(id=5, p="c", v="part_ins"),
        Row(id=10, p="a", v="over_a"),
    ]

    # Conditional INSERT INTO ... REPLACE WHERE on delta.`/path`
    spark.sql(f"INSERT INTO {target} REPLACE WHERE id = 4 SELECT 4, 'b', 'replaced'").collect()
    assert spark.sql(f"SELECT id, p, v FROM {target} WHERE id = 4").collect() == [
        Row(id=4, p="b", v="replaced"),
    ]

    # Self-referencing INSERT INTO delta.`/path` SELECT ... FROM delta.`/path`
    spark.sql(f"INSERT INTO {target} SELECT id + 100, p, v FROM {target} WHERE id = 5").collect()
    assert spark.sql(f"SELECT id, p, v FROM {target} WHERE id = 105").collect() == [
        Row(id=105, p="c", v="part_ins"),
    ]

    # Full INSERT OVERWRITE delta.`/path`
    spark.sql(f"INSERT OVERWRITE {target} VALUES (99, 'z', 'final')").collect()
    assert spark.sql(f"SELECT id, p, v FROM {target} ORDER BY id").collect() == [
        Row(id=99, p="z", v="final"),
    ]


def test_sql_insert_delta_path_errors_and_database_precedence(spark, tmp_path: Path):
    # Nonexistent absolute Delta path raises an error.
    missing_path = tmp_path / "does_not_exist"
    with pytest.raises(Exception, match=r"(?i)(not a delta table|not found|does not exist|no files|table)"):
        spark.sql(f"INSERT INTO delta.`{escape_sql_identifier(str(missing_path))}` VALUES (1)").collect()

    # Relative non-path identifier under `delta.` remains a catalog lookup and raises TABLE_OR_VIEW_NOT_FOUND.
    with pytest.raises(Exception, match="TABLE_OR_VIEW_NOT_FOUND"):
        spark.sql("INSERT INTO delta.nonexistent_catalog_table VALUES (1)").collect()

    # A real catalog database literally named `delta` must take precedence over path fallback.
    catalog_path = tmp_path / "real_delta_db_table"
    spark.sql("CREATE DATABASE IF NOT EXISTS delta").collect()
    try:
        spark.sql(
            f"CREATE TABLE delta.shadowed_tbl (id INT, note STRING) USING delta "
            f"LOCATION '{escape_sql_string_literal(str(catalog_path))}'"
        ).collect()
        spark.sql("INSERT INTO delta.shadowed_tbl VALUES (1, 'from_catalog')").collect()
        spark.sql("INSERT OVERWRITE delta.shadowed_tbl VALUES (2, 'overwritten')").collect()
        current_catalog = spark.catalog.currentCatalog()
        assert spark.table(f"{current_catalog}.delta.shadowed_tbl").collect() == [Row(id=2, note="overwritten")]
        assert spark.read.format("delta").load(str(catalog_path)).collect() == [Row(id=2, note="overwritten")]
    finally:
        spark.sql("DROP TABLE IF EXISTS delta.shadowed_tbl").collect()
        spark.sql("DROP DATABASE IF EXISTS delta").collect()
