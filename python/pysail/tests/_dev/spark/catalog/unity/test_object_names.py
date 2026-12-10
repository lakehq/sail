# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Unity Catalog object names that need quoting in SQL.

Since this module changes the current database it uses its own module-scoped Spark session.
"""

from __future__ import annotations

from typing import TYPE_CHECKING
from urllib.parse import quote

import pytest
import requests

from pysail.testing._dev.containers.unity_defaults import DEFAULT_CATALOG

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def test_set_current_database_with_dashes(spark: SparkSession, unity_rest_url: str) -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DEFAULT_CATALOG}.`default`")
    prev_catalog = spark.sql("SELECT current_catalog()").collect()[0][0]
    prev_db = spark.sql("SELECT current_database()").collect()[0][0]
    # Create the schema outside Sail, like a schema that already exists in the catalog.
    name = "dash-current-db-unity"
    response = requests.post(
        f"{unity_rest_url}/schemas",
        json={"catalog_name": DEFAULT_CATALOG, "name": name},
        timeout=10,
    )
    response.raise_for_status()
    try:
        spark.catalog.setCurrentDatabase(f"`{name}`")
        assert spark.catalog.currentDatabase() == f"`{name}`"

        spark.sql(f"USE SCHEMA {DEFAULT_CATALOG}.`{name}`")
        assert spark.sql("SELECT current_database()").collect()[0][0] == f"{DEFAULT_CATALOG}.`{name}`"
    finally:
        try:
            spark.sql(f"USE CATALOG `{prev_catalog}`")
            spark.sql(f"USE SCHEMA {prev_db}")
        finally:
            requests.delete(
                f"{unity_rest_url}/schemas/{quote(f'{DEFAULT_CATALOG}.{name}', safe='')}",
                timeout=10,
            ).raise_for_status()


def test_unity_four_part_relation_wildcard_and_dml(
    spark: SparkSession,
    database: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
) -> None:
    if not unity_uses_delta_api:
        pytest.skip("Unity Catalog v0.7.0 only")

    four_part = f"sail.{DEFAULT_CATALOG}.{database}.four_part_items"
    three_part = f"{DEFAULT_CATALOG}.{database}.four_part_items"
    peer_three_part = f"{DEFAULT_CATALOG}.{database}.join_peer"
    spark.sql(f"CREATE TABLE {three_part} (id INT, val INT, note STRING) USING DELTA")
    spark.sql(f"CREATE TABLE {peer_three_part} (id INT, tag STRING) USING DELTA")
    spark.sql(f"INSERT INTO {four_part} VALUES (1, 10, 'one'), (2, 20, 'two')")
    spark.sql(f"INSERT INTO {peer_three_part} VALUES (1, 'p1')")

    # 4-part qualified wildcard, `* EXCEPT`, and 5-part column reference on 4-part and short FROM references.
    rows = spark.sql(f"SELECT {four_part}.* FROM {four_part} WHERE {four_part}.id = 1").collect()
    assert [(r.id, r.val, r.note) for r in rows] == [(1, 10, "one")]

    short_from_rows = spark.sql(f"SELECT {four_part}.* FROM {three_part} WHERE {four_part}.id = 1").collect()
    assert [(r.id, r.val, r.note) for r in short_from_rows] == [(1, 10, "one")]

    mixed_join = spark.sql(
        f"SELECT {four_part}.id, {peer_three_part}.* "
        f"FROM {three_part} JOIN {peer_three_part} ON {four_part}.id = {peer_three_part}.id"
    ).collect()
    assert [(r[0], r[1], r[2]) for r in mixed_join] == [(1, 1, "p1")]

    except_rows = spark.sql(f"SELECT * EXCEPT (note) FROM {four_part} ORDER BY {four_part}.id").collect()
    assert [(r.id, r.val) for r in except_rows] == [(1, 10), (2, 20)]

    # Unaliased 4-part qualified UPDATE, MERGE, DELETE, and INSERT ... SELECT FROM 4-part.
    spark.sql(f"UPDATE {four_part} SET {four_part}.val = 15 WHERE {four_part}.id = 1")
    spark.sql(
        f"""
        MERGE INTO {four_part}
        USING (SELECT 2 AS src_id, 25 AS src_val UNION ALL SELECT 3 AS src_id, 30 AS src_val) AS src
        ON {four_part}.id = src.src_id
        WHEN MATCHED THEN UPDATE SET {four_part}.val = src.src_val
        WHEN NOT MATCHED THEN INSERT ({four_part}.id, {four_part}.val, {four_part}.note)
          VALUES (src.src_id, src.src_val, 'three')
        """
    )
    merged = spark.sql(f"SELECT id, val, note FROM {four_part} ORDER BY id").collect()
    assert [(r.id, r.val, r.note) for r in merged] == [
        (1, 15, "one"),
        (2, 25, "two"),
        (3, 30, "three"),
    ]

    spark.sql(f"DELETE FROM {four_part} WHERE {four_part}.id = 3")
    spark.sql(f"INSERT INTO {four_part} SELECT id + 10, val, note FROM {four_part} WHERE {four_part}.id = 1")
    after_dml = spark.sql(f"SELECT id, val, note FROM {four_part} ORDER BY id").collect()
    assert [(r.id, r.val, r.note) for r in after_dml] == [
        (1, 15, "one"),
        (2, 25, "two"),
        (11, 15, "one"),
    ]

    # 4-part, 3-part, and 1-part (after USE SCHEMA) TRUNCATE TABLE.
    spark.sql(f"TRUNCATE TABLE {four_part}")
    assert spark.sql(f"SELECT count(*) FROM {four_part}").collect()[0][0] == 0

    spark.sql(f"INSERT INTO {three_part} VALUES (5, 50, 'five')")
    spark.sql(f"TRUNCATE TABLE {three_part}")
    assert spark.sql(f"SELECT count(*) FROM {three_part}").collect()[0][0] == 0

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DEFAULT_CATALOG}.`default`")
    prev_catalog = spark.sql("SELECT current_catalog()").collect()[0][0]
    prev_db = spark.sql("SELECT current_database()").collect()[0][0]
    try:
        spark.sql(f"USE SCHEMA {DEFAULT_CATALOG}.{database}")
        spark.sql("INSERT INTO four_part_items VALUES (6, 60, 'six')")
        one_part_fqn = spark.sql(
            f"SELECT {four_part}.id, {four_part}.* FROM four_part_items WHERE {four_part}.id = 6"
        ).collect()
        assert [(r[0], r[1], r[2], r[3]) for r in one_part_fqn] == [(6, 6, 60, "six")]
        spark.sql("TRUNCATE TABLE four_part_items")
        assert spark.sql("SELECT count(*) FROM four_part_items").collect()[0][0] == 0
    finally:
        spark.sql(f"USE CATALOG `{prev_catalog}`")
        spark.sql(f"USE SCHEMA {prev_db}")
