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
    from pathlib import Path

    from pyspark.sql import SparkSession


def test_set_current_database_with_dashes(spark: SparkSession, unity_rest_url: str) -> None:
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
    spark.sql(f"CREATE TABLE {three_part} (id INT, val INT, note STRING) USING DELTA")
    spark.sql(f"INSERT INTO {four_part} VALUES (1, 10, 'one'), (2, 20, 'two')")

    # 4-part qualified wildcard, `* EXCEPT`, and 5-part column reference.
    rows = spark.sql(f"SELECT {four_part}.* FROM {four_part} WHERE {four_part}.id = 1").collect()
    assert [(r.id, r.val, r.note) for r in rows] == [(1, 10, "one")]

    except_rows = spark.sql(f"SELECT * EXCEPT (note) FROM {four_part} ORDER BY {four_part}.id").collect()
    assert [(r.id, r.val) for r in except_rows] == [(1, 10), (2, 20)]

    # Unaliased 4-part qualified UPDATE and MERGE target column assignments.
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

    # 4-part TRUNCATE TABLE.
    spark.sql(f"TRUNCATE TABLE {four_part}")
    assert spark.sql(f"SELECT count(*) FROM {four_part}").collect()[0][0] == 0


def test_unity_catalog_managed_add_constraint_and_path_vs_catalog_precedence(
    spark: SparkSession,
    database: str,
    tmp_path: Path,
    unity_uses_delta_api: bool,  # noqa: FBT001
) -> None:
    if not unity_uses_delta_api:
        pytest.skip("Unity Catalog v0.7.0 only")

    managed_tbl = f"{DEFAULT_CATALOG}.{database}.managed_checked_items"
    spark.sql(f"CREATE TABLE {managed_tbl} (id INT, amount INT) USING DELTA")
    spark.sql(f"INSERT INTO {managed_tbl} VALUES (1, 10)")

    # Reserved `__CHAR_VARCHAR_STRING_LENGTH_CHECK__` name must be rejected case-insensitively.
    with pytest.raises(Exception, match=r"(?i)__CHAR_VARCHAR_STRING_LENGTH_CHECK__"):
        spark.sql(
            f"ALTER TABLE {managed_tbl} ADD CONSTRAINT __char_varchar_string_length_check__ CHECK (amount > 0)",
        )

    # `ADD CONSTRAINT` succeeds on a `catalogManaged` UC v0.7.0 managed Delta table and enforces on writes.
    spark.sql(f"ALTER TABLE {managed_tbl} ADD CONSTRAINT pos_amount CHECK (amount > 0)")
    with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
        spark.sql(f"INSERT INTO {managed_tbl} VALUES (2, 0)")
    spark.sql(f"INSERT INTO {managed_tbl} VALUES (2, 25)")
    checked = spark.sql(f"SELECT id, amount FROM {managed_tbl} ORDER BY id").collect()
    assert [(r.id, r.amount) for r in checked] == [(1, 10), (2, 25)]

    # Direct path `delta.\`/path\`` vs catalog `delta.<tbl>` precedence when UC is active.
    direct_path = tmp_path / "uc_direct_delta_path"
    spark.createDataFrame([(40,)], "id INT").write.format("delta").save(str(direct_path))
    spark.sql(f"INSERT INTO delta.`{direct_path}` VALUES (42)")
    assert [r.id for r in spark.sql(f"SELECT id FROM delta.`{direct_path}` ORDER BY id").collect()] == [40, 42]

    with pytest.raises(Exception, match=r"(?i)not found"):
        spark.sql("SELECT * FROM delta.nonexistent_uc_table").collect()
