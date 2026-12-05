# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Real Unity Catalog integration tests for 4-part relation resolution (#10) and partition ordering (#38)."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from pysail.testing._dev.containers.unity_defaults import DEFAULT_CATALOG
from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_identifier
from pysail.tests._dev.spark.catalog.unity.conftest import (
    _location_to_path,
    _table_location,
    _unique_database,
    _unity_table_info,
)

if TYPE_CHECKING:
    from pathlib import Path

    from pyspark.sql import SparkSession


def _describe_extended_partition_columns(spark: SparkSession, table: str) -> list[str]:
    rows = spark.sql(f"DESCRIBE EXTENDED {table}").collect()
    in_partitions = False
    partition_columns: list[str] = []
    for row in rows:
        col_name = str(row["col_name"]).strip()
        if col_name == "# Partition Information":
            in_partitions = True
            continue
        if not in_partitions:
            continue
        if col_name == "# col_name":
            continue
        if not col_name or col_name.startswith("#"):
            break
        partition_columns.append(col_name)
    return partition_columns


def _partition_directory_paths(table_dir: Path) -> set[tuple[str, ...]]:
    paths: set[tuple[str, ...]] = set()
    for parquet_file in table_dir.rglob("*.parquet"):
        rel = parquet_file.relative_to(table_dir)
        if rel.parts and rel.parts[0] == "_delta_log":
            continue
        paths.add(rel.parts[:-1])
    return paths


def _unity_partition_index_by_column(unity_rest_url: str, table: str) -> dict[str, int | None]:
    info = _unity_table_info(unity_rest_url, table)
    return {col["name"]: col.get("partition_index") for col in info.get("columns") or []}


def _create_delta_table(
    spark: SparkSession,
    table: str,
    schema_ddl: str,
    table_kind: str,
    storage_root: Path,
    *,
    partition_by: str | None = None,
) -> None:
    partition_clause = f" PARTITIONED BY ({partition_by})" if partition_by else ""
    if table_kind == "external":
        location = (storage_root / table.replace(".", "_")).as_uri()
        spark.sql(f"CREATE TABLE {table} ({schema_ddl}) USING delta{partition_clause} LOCATION '{location}'")
    else:
        spark.sql(f"CREATE TABLE {table} ({schema_ddl}) USING delta{partition_clause}")


@pytest.mark.parametrize("table_kind", ["managed", "external"])
def test_unity_truncate_table_all_name_forms(
    spark: SparkSession,
    remote: str,
    unity_storage_root: Path,
    table_kind: str,
) -> None:
    database = _unique_database(f"truncate_{table_kind}")
    table_name = "items"
    two_part = f"{database}.{table_name}"
    three_part = f"{DEFAULT_CATALOG}.{database}.{table_name}"
    four_part = f"sail.{DEFAULT_CATALOG}.{database}.{table_name}"

    spark.sql(f"CREATE SCHEMA {database}")
    try:
        _create_delta_table(spark, two_part, "id INT, val STRING", table_kind, unity_storage_root)

        # 1-part name under a 2-level current schema (`unity.<db>`) expands to a 4-part canonical name.
        # Run USE SCHEMA inside a short-lived session so the module-scoped `spark` session is never mutated.
        with spark_session_factory(remote) as sessions:
            isolated = sessions.create()
            isolated.conf.set("spark.sql.warehouse.dir", str(unity_storage_root / "warehouse"))
            isolated.sql(f"USE SCHEMA {DEFAULT_CATALOG}.{database}")
            isolated.sql(f"INSERT INTO {table_name} VALUES (1, 'one'), (2, 'two')")
            assert [(r.id, r.val) for r in isolated.sql(f"SELECT id, val FROM {four_part} ORDER BY id").collect()] == [
                (1, "one"),
                (2, "two"),
            ]
            isolated.sql(f"TRUNCATE TABLE {table_name}")
            assert isolated.sql(f"SELECT * FROM {four_part}").collect() == []
            isolated.sql(f"INSERT INTO {table_name} VALUES (10, 'after_1part')")
            assert [(r.id, r.val) for r in isolated.sql(f"SELECT id, val FROM {four_part} ORDER BY id").collect()] == [
                (10, "after_1part"),
            ]

        # 2-part, 3-part (`unity.db.t`), and 4-part (`sail.unity.db.t`) TRUNCATE forms.
        for idx, target in enumerate([two_part, three_part, four_part], start=2):
            spark.sql(f"INSERT INTO {target} VALUES ({idx * 10}, 'before_{idx}')")
            assert spark.sql(f"SELECT count(*) FROM {four_part}").collect()[0][0] >= 1
            spark.sql(f"TRUNCATE TABLE {target}")
            assert spark.sql(f"SELECT * FROM {four_part}").collect() == []
            spark.sql(f"INSERT INTO {target} VALUES ({idx * 100}, 'after_{idx}')")
            assert [(r.id, r.val) for r in spark.sql(f"SELECT id, val FROM {four_part} ORDER BY id").collect()] == [
                (idx * 100, f"after_{idx}"),
            ]
    finally:
        spark.sql(f"DROP SCHEMA {database} CASCADE")


@pytest.mark.parametrize("table_kind", ["managed", "external"])
def test_unity_four_part_select_and_dml(
    spark: SparkSession,
    unity_storage_root: Path,
    table_kind: str,
) -> None:
    database = _unique_database(f"four_part_dml_{table_kind}")
    target_two_part = f"{database}.target_t"
    source_two_part = f"{database}.source_t"
    target_fqn = f"sail.{DEFAULT_CATALOG}.{database}.target_t"
    source_fqn = f"sail.{DEFAULT_CATALOG}.{database}.source_t"

    spark.sql(f"CREATE SCHEMA {database}")
    try:
        _create_delta_table(spark, target_two_part, "id INT, val STRING", table_kind, unity_storage_root)
        _create_delta_table(spark, source_two_part, "id INT, val STRING", table_kind, unity_storage_root)

        spark.sql(f"INSERT INTO {target_fqn} VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        spark.sql(f"INSERT INTO {source_fqn} VALUES (2, 'b_merged'), (4, 'd_inserted')")

        # 4-part SELECT with unqualified, suffix-qualified, full 4-part qualified columns, and 4-part wildcard.
        expected_initial = [(1, "a"), (2, "b"), (3, "c")]
        assert [(r.id, r.val) for r in spark.sql(f"SELECT * FROM {target_fqn} ORDER BY id").collect()] == (
            expected_initial
        )
        assert [
            (r.id, r.val)
            for r in spark.sql(f"SELECT target_t.id, target_t.val FROM {target_fqn} ORDER BY target_t.id").collect()
        ] == expected_initial
        assert [
            (r.id, r.val)
            for r in spark.sql(
                f"SELECT {database}.target_t.id, {target_fqn}.val FROM {target_fqn} ORDER BY {target_fqn}.id"
            ).collect()
        ] == expected_initial
        assert [(r.id, r.val) for r in spark.sql(f"SELECT {target_fqn}.* FROM {target_fqn} ORDER BY id").collect()] == (
            expected_initial
        )

        # 4-part UPDATE.
        spark.sql(f"UPDATE {target_fqn} SET val = 'a_updated' WHERE {target_fqn}.id = 1")
        assert [(r.id, r.val) for r in spark.sql(f"SELECT id, val FROM {target_fqn} ORDER BY id").collect()] == [
            (1, "a_updated"),
            (2, "b"),
            (3, "c"),
        ]

        # 4-part DELETE.
        spark.sql(f"DELETE FROM {target_fqn} WHERE {target_fqn}.id = 3")
        assert [(r.id, r.val) for r in spark.sql(f"SELECT id, val FROM {target_fqn} ORDER BY id").collect()] == [
            (1, "a_updated"),
            (2, "b"),
        ]

        # 4-part MERGE (both target and source addressed with 4-part names).
        spark.sql(
            f"""
            MERGE INTO {target_fqn} AS tgt
            USING {source_fqn} AS src
            ON tgt.id = src.id
            WHEN MATCHED THEN UPDATE SET tgt.val = src.val
            WHEN NOT MATCHED THEN INSERT (id, val) VALUES (src.id, src.val)
            """
        )
        assert [(r.id, r.val) for r in spark.sql(f"SELECT id, val FROM {target_fqn} ORDER BY id").collect()] == [
            (1, "a_updated"),
            (2, "b_merged"),
            (4, "d_inserted"),
        ]

        # Unaliased 4-part MERGE using 4-part qualified column references.
        spark.sql(
            f"""
            MERGE INTO {target_fqn}
            USING {source_fqn}
            ON {target_fqn}.id = {source_fqn}.id
            WHEN MATCHED AND {source_fqn}.id = 4 THEN DELETE
            """
        )
        assert [(r.id, r.val) for r in spark.sql(f"SELECT id, val FROM {target_fqn} ORDER BY id").collect()] == [
            (1, "a_updated"),
            (2, "b_merged"),
        ]
    finally:
        spark.sql(f"DROP SCHEMA {database} CASCADE")


def test_nested_memory_catalog_truncate_and_four_part_queries(tmp_path: Path) -> None:
    """Verify non-UC multi-level catalog namespaces support TRUNCATE and 4-part queries/DML."""
    envs = {
        "SAIL_CATALOG__DEFAULT_CATALOG": "mem",
        "SAIL_CATALOG__DEFAULT_DATABASE": '["default"]',
        "SAIL_CATALOG__LIST": '[{name="mem", type="memory", initial_database=["default"]}]',
    }
    with spark_connect_server(envs=envs) as server, spark_session_factory(server.remote) as sessions:
        session = sessions.create()
        session.sql("CREATE SCHEMA ns1.ns2")
        target_loc = (tmp_path / "nested_target").as_uri()
        source_loc = (tmp_path / "nested_source").as_uri()
        session.sql(f"CREATE TABLE ns1.ns2.items (id INT, val STRING) USING delta LOCATION '{target_loc}'")
        session.sql(f"CREATE TABLE ns1.ns2.src (id INT, val STRING) USING delta LOCATION '{source_loc}'")

        session.sql("INSERT INTO ns1.ns2.items VALUES (1, 'a'), (2, 'b')")
        session.sql("INSERT INTO ns1.ns2.src VALUES (2, 'b2'), (3, 'c')")

        # 4-part SELECT on a 2-level nested Memory catalog namespace.
        assert [(r.id, r.val) for r in session.sql("SELECT * FROM mem.ns1.ns2.items ORDER BY id").collect()] == [
            (1, "a"),
            (2, "b"),
        ]
        assert [
            (r.id, r.val)
            for r in session.sql("SELECT items.id, mem.ns1.ns2.items.val FROM mem.ns1.ns2.items ORDER BY id").collect()
        ] == [(1, "a"), (2, "b")]

        # 4-part UPDATE, DELETE, MERGE.
        session.sql("UPDATE mem.ns1.ns2.items SET val = 'a2' WHERE mem.ns1.ns2.items.id = 1")
        session.sql(
            """
            MERGE INTO mem.ns1.ns2.items AS tgt
            USING mem.ns1.ns2.src AS src
            ON tgt.id = src.id
            WHEN MATCHED THEN UPDATE SET tgt.val = src.val
            WHEN NOT MATCHED THEN INSERT (id, val) VALUES (src.id, src.val)
            """
        )
        session.sql("DELETE FROM mem.ns1.ns2.items WHERE mem.ns1.ns2.items.id = 1")
        assert [(r.id, r.val) for r in session.sql("SELECT id, val FROM mem.ns1.ns2.items ORDER BY id").collect()] == [
            (2, "b2"),
            (3, "c"),
        ]

        # 3-part (`ns1.ns2.items`) TRUNCATE resolves to canonical 4-part `mem.ns1.ns2.items`.
        session.sql("TRUNCATE TABLE ns1.ns2.items")
        assert session.sql("SELECT * FROM mem.ns1.ns2.items").collect() == []

        # 4-part (`mem.ns1.ns2.items`) TRUNCATE.
        session.sql("INSERT INTO mem.ns1.ns2.items VALUES (10, 'ten')")
        session.sql("TRUNCATE TABLE mem.ns1.ns2.items")
        assert session.sql("SELECT * FROM mem.ns1.ns2.items").collect() == []

        # 1-part TRUNCATE after USE SCHEMA on a 2-level namespace.
        session.sql("USE SCHEMA ns1.ns2")
        session.sql("INSERT INTO items VALUES (20, 'twenty')")
        session.sql("TRUNCATE TABLE items")
        assert session.sql("SELECT * FROM mem.ns1.ns2.items").collect() == []
        session.sql("INSERT INTO items VALUES (30, 'thirty')")
        assert [(r.id, r.val) for r in session.sql("SELECT id, val FROM mem.ns1.ns2.items").collect()] == [
            (30, "thirty"),
        ]


@pytest.mark.parametrize("table_kind", ["managed", "external"])
def test_unity_delta_partition_order_two_columns(
    spark: SparkSession,
    remote: str,
    unity_rest_url: str,
    unity_storage_root: Path,
    table_kind: str,
) -> None:
    database = _unique_database(f"part_order_2_{table_kind}")
    table = f"{database}.part_two"
    spark.sql(f"CREATE SCHEMA {database}")
    try:
        _create_delta_table(
            spark,
            table,
            "a INT, b INT, c INT",
            table_kind,
            unity_storage_root,
            partition_by="c, a",
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 10, 100), (2, 20, 200)")

        assert _unity_partition_index_by_column(unity_rest_url, table) == {"a": 1, "b": None, "c": 0}
        assert _describe_extended_partition_columns(spark, table) == ["c", "a"]
        assert spark.sql(f"DESCRIBE DETAIL {table}").first().partitionColumns == ["c", "a"]

        location = _location_to_path(_table_location(spark, table))
        assert _partition_directory_paths(location) == {("c=100", "a=1"), ("c=200", "a=2")}

        (
            spark.createDataFrame([(3, 30, 300)], "a INT, b INT, c INT")
            .write.format("delta")
            .partitionBy("c", "a")
            .mode("append")
            .saveAsTable(table)
        )
        assert _partition_directory_paths(location) == {
            ("c=100", "a=1"),
            ("c=200", "a=2"),
            ("c=300", "a=3"),
        }

        with pytest.raises(Exception, match="cannot specify a different partitioning"):
            (
                spark.createDataFrame([(4, 40, 400)], "a INT, b INT, c INT")
                .write.format("delta")
                .partitionBy("a", "c")
                .mode("append")
                .saveAsTable(table)
            )

        with spark_session_factory(remote) as sessions:
            reloaded = sessions.create()
            assert _describe_extended_partition_columns(reloaded, table) == ["c", "a"]
            assert reloaded.sql(f"DESCRIBE DETAIL {table}").first().partitionColumns == ["c", "a"]
            assert [(r.a, r.b, r.c) for r in reloaded.sql(f"SELECT a, b, c FROM {table} ORDER BY a").collect()] == [
                (1, 10, 100),
                (2, 20, 200),
                (3, 30, 300),
            ]

        # REPLACE TABLE preserving `(c, a)` must succeed (reads existing catalog partition order from UC).
        spark.sql(f"REPLACE TABLE {table} (a INT, b INT, c INT) USING delta PARTITIONED BY (c, a)")
        assert _describe_extended_partition_columns(spark, table) == ["c", "a"]
        assert spark.sql(f"DESCRIBE DETAIL {table}").first().partitionColumns == ["c", "a"]
        if table_kind == "external":
            with pytest.raises(Exception, match="cannot change the columns"):
                spark.sql(f"REPLACE TABLE {table} (a INT, b INT, c INT) USING delta PARTITIONED BY (a, c)")
    finally:
        spark.sql(f"DROP SCHEMA {database} CASCADE")


@pytest.mark.parametrize("table_kind", ["managed", "external"])
def test_unity_delta_partition_order_three_columns(
    spark: SparkSession,
    remote: str,
    unity_rest_url: str,
    unity_storage_root: Path,
    table_kind: str,
) -> None:
    database = _unique_database(f"part_order_3_{table_kind}")
    table = f"{database}.part_three"
    spark.sql(f"CREATE SCHEMA {database}")
    try:
        _create_delta_table(
            spark,
            table,
            "a INT, b STRING, c INT, d INT, e STRING",
            table_kind,
            unity_storage_root,
            partition_by="d, b, a",
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 'p', 10, 9, 'first'), (2, 'q', 20, 8, 'second')")

        assert _unity_partition_index_by_column(unity_rest_url, table) == {
            "a": 2,
            "b": 1,
            "c": None,
            "d": 0,
            "e": None,
        }
        assert _describe_extended_partition_columns(spark, table) == ["d", "b", "a"]
        assert spark.sql(f"DESCRIBE DETAIL {table}").first().partitionColumns == ["d", "b", "a"]

        location = _location_to_path(_table_location(spark, table))
        assert _partition_directory_paths(location) == {
            ("d=9", "b=p", "a=1"),
            ("d=8", "b=q", "a=2"),
        }

        with spark_session_factory(remote) as sessions:
            reloaded = sessions.create()
            assert _describe_extended_partition_columns(reloaded, table) == ["d", "b", "a"]
            assert reloaded.sql(f"DESCRIBE DETAIL {table}").first().partitionColumns == ["d", "b", "a"]
            assert [
                (r.a, r.b, r.c, r.d, r.e)
                for r in reloaded.sql(f"SELECT a, b, c, d, e FROM {table} ORDER BY a").collect()
            ] == [
                (1, "p", 10, 9, "first"),
                (2, "q", 20, 8, "second"),
            ]
            assert [
                (r.a, r.b, r.c, r.d, r.e)
                for r in reloaded.sql(f"SELECT a, b, c, d, e FROM {table} WHERE d = 9 AND b = 'p' AND a = 1").collect()
            ] == [(1, "p", 10, 9, "first")]
    finally:
        spark.sql(f"DROP SCHEMA {database} CASCADE")


def test_unity_parquet_external_partition_order(
    spark: SparkSession,
    remote: str,
    unity_rest_url: str,
    unity_storage_root: Path,
) -> None:
    """Parquet tables rely solely on Unity Catalog's TableStatus.partition_by for read/write layout."""
    database = _unique_database("part_order_parquet")
    table = f"{database}.pq_part"
    location = unity_storage_root / f"{database}_pq_part"
    spark.sql(f"CREATE SCHEMA {database}")
    try:
        spark.sql(
            f"CREATE TABLE {table} (a INT, b INT, c INT) USING parquet PARTITIONED BY (c, a) "
            f"LOCATION '{location.as_uri()}'"
        )
        assert _unity_partition_index_by_column(unity_rest_url, table) == {"a": 1, "b": None, "c": 0}
        assert _describe_extended_partition_columns(spark, table) == ["c", "a"]

        spark.sql(f"INSERT INTO {table} VALUES (1, 10, 100), (2, 20, 200)")
        assert _partition_directory_paths(location) == {("c=100", "a=1"), ("c=200", "a=2")}

        (
            spark.createDataFrame([(3, 30, 300)], "a INT, b INT, c INT")
            .write.format("parquet")
            .partitionBy("c", "a")
            .mode("append")
            .saveAsTable(table)
        )
        assert _partition_directory_paths(location) == {
            ("c=100", "a=1"),
            ("c=200", "a=2"),
            ("c=300", "a=3"),
        }

        with pytest.raises(Exception, match="cannot specify a different partitioning"):
            (
                spark.createDataFrame([(4, 40, 400)], "a INT, b INT, c INT")
                .write.format("parquet")
                .partitionBy("a", "c")
                .mode("append")
                .saveAsTable(table)
            )

        with spark_session_factory(remote) as sessions:
            reloaded = sessions.create()
            assert _describe_extended_partition_columns(reloaded, table) == ["c", "a"]
            assert [(r.a, r.b, r.c) for r in reloaded.sql(f"SELECT a, b, c FROM {table} ORDER BY a").collect()] == [
                (1, 10, 100),
                (2, 20, 200),
                (3, 30, 300),
            ]
    finally:
        spark.sql(f"DROP SCHEMA {database} CASCADE")


def test_unity_active_catalog_sql_insert_into_and_overwrite_delta_path(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """INSERT INTO and INSERT OVERWRITE against `delta.`/path`` succeed while Unity Catalog is active."""
    assert spark.catalog.currentCatalog() == "sail"

    table_path = tmp_path / "uc_active_delta_path"
    target = f"delta.`{escape_sql_identifier(str(table_path))}`"

    (
        spark.createDataFrame([(1, "init", "a")], "id INT, v STRING, p STRING")
        .write.format("delta")
        .partitionBy("p")
        .save(str(table_path))
    )

    spark.sql(f"INSERT INTO {target} VALUES (2, 'appended', 'a')").collect()
    spark.sql(f"INSERT INTO {target} BY NAME SELECT 'by_name' AS v, 'b' AS p, 3 AS id").collect()
    assert [(r.id, r.v, r.p) for r in spark.sql(f"SELECT id, v, p FROM {target} ORDER BY id").collect()] == [
        (1, "init", "a"),
        (2, "appended", "a"),
        (3, "by_name", "b"),
    ]

    spark.sql(f"INSERT OVERWRITE {target} PARTITION (p = 'a') VALUES (10, 'over_a')").collect()
    assert [(r.id, r.v, r.p) for r in spark.sql(f"SELECT id, v, p FROM {target} ORDER BY id").collect()] == [
        (3, "by_name", "b"),
        (10, "over_a", "a"),
    ]

    spark.sql(f"INSERT OVERWRITE {target} VALUES (99, 'final', 'z')").collect()
    assert [(r.id, r.v, r.p) for r in spark.sql(f"SELECT id, v, p FROM {target} ORDER BY id").collect()] == [
        (99, "final", "z"),
    ]
    assert [
        (r.id, r.v, r.p) for r in spark.read.format("delta").load(str(table_path)).select("id", "v", "p").collect()
    ] == [(99, "final", "z")]
