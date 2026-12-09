# SPDX-License-Identifier: Apache-2.0

import pytest
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

from pysail.testing.spark.utils.sql import escape_sql_string_literal


def test_iceberg_wire_ordered_merge_schema_options_and_strict_booleans(spark, sql_catalog):
    identifier = "default.wire_order_merge_schema"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(field_id=2, name="name", field_type=StringType(), required=False),
        ),
    )
    try:
        spark.createDataFrame([(1, "seed")], "id LONG, name STRING").write.format("iceberg").mode("append").save(
            table.location()
        )
        extra_df = spark.createDataFrame([(2, "extra_row", 42)], "id LONG, name STRING, bonus INT")

        # Both `mergeSchema` and `merge-schema` spellings set to `"false"` must reject the extra column.
        for key in ("mergeSchema", "merge-schema"):
            with pytest.raises(Exception, match=r"(?i)(column|schema|not found|bonus)"):
                (
                    extra_df.write.format("iceberg")
                    .mode("append")
                    .option(key, "true")
                    .option(key, "false")
                    .save(table.location())
                )

        # Non-standard boolean strings `"1"` and `"0"` must be rejected cleanly.
        for bad_bool in ("1", "0"):
            with pytest.raises(Exception, match=r"(?i)boolean|invalid option"):
                extra_df.write.format("iceberg").mode("append").option("mergeSchema", bad_bool).save(table.location())

        # `merge-schema` set to `"true"` must evolve the schema.
        (
            extra_df.write.format("iceberg")
            .mode("append")
            .option("merge-schema", "false")
            .option("merge-schema", "true")
            .save(table.location())
        )
        rows = spark.read.format("iceberg").load(table.location()).orderBy("id").collect()
        assert [(r.id, r.name, r.bonus) for r in rows] == [(1, "seed", None), (2, "extra_row", 42)]
    finally:
        sql_catalog.drop_table(identifier)


def test_iceberg_catalog_table_write_preserves_metadata_location_and_properties(spark, tmp_path):
    table_name = "iceberg_catalog_props_and_merge"
    table_path = tmp_path / "iceberg_cat_tbl"
    escaped_path = escape_sql_string_literal(str(table_path))
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id INT,
              note STRING
            )
            USING iceberg
            LOCATION '{escaped_path}'
            TBLPROPERTIES ('custom.owner' = 'analytics')
            """
        )
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'seed')")  # noqa: S608

        # `saveAsTable("append")` with `merge-schema=true` adds `extra`, fills omitted nullable
        # columns with NULL, and preserves catalog properties (`metadata_location`, `custom.owner`).
        (
            spark.createDataFrame([(2, 99)], "id INT, extra INT")
            .write.format("iceberg")
            .mode("append")
            .option("merge-schema", "true")
            .saveAsTable(table_name)
        )
        spark.sql(f"INSERT INTO {table_name} (id, extra) VALUES (3, 77)")  # noqa: S608

        rows = spark.table(table_name).orderBy("id").collect()
        assert [(r.id, r.note, r.extra) for r in rows] == [
            (1, "seed", None),
            (2, None, 99),
            (3, None, 77),
        ]
        props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {table_name}").collect()}
        assert props.get("custom.owner") == "analytics"
        assert "current-snapshot-id" in props
        metadata_files = sorted((table_path / "metadata").glob("*.metadata.json"))
        assert len(metadata_files) >= 4
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
