# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
from urllib.parse import urlparse
from urllib.request import url2pathname

import pyarrow.parquet as pq
import pytest
from pyiceberg.table import StaticTable

from pysail.testing._dev.spark.ddl import exercise_iceberg_write_order
from pysail.testing._dev.spark.steps.iceberg import _find_latest_metadata, _latest_metadata_path
from pysail.tests._dev.spark.iceberg.utils import pyiceberg_file_io_properties


def current_order(metadata):
    return next(order for order in metadata["sort-orders"] if order["order-id"] == metadata["default-sort-order-id"])


def test_write_order_metadata_and_data_files(spark, tmp_path):
    table = "write_order"
    try:
        spark.sql(f"CREATE TABLE {table} (id INT, value INT) USING iceberg LOCATION '{tmp_path.as_uri()}'")
        exercise_iceberg_write_order(spark, table)
        metadata = _find_latest_metadata(tmp_path)
        order = current_order(metadata)
        assert order["fields"] == [
            {"source-id": 1, "transform": "identity", "direction": "desc", "null-order": "nulls-last"},
            {"source-id": 2, "transform": "identity", "direction": "asc", "null-order": "nulls-first"},
        ]
        assert metadata["properties"]["write.distribution-mode"] == "range"
        # Inspect current data files, not removed files left behind by UPDATE.
        pointer = max((tmp_path / "metadata").glob("*.metadata.json"), key=lambda p: p.stat().st_mtime_ns)
        reference = StaticTable.from_metadata(pointer.as_uri(), properties=pyiceberg_file_io_properties())
        for task in reference.scan().plan_files():
            assert task.file.sort_order_id == order["order-id"]
            rows = pq.ParquetFile(url2pathname(urlparse(task.file.file_path).path)).read().to_pylist()
            assert rows == sorted(rows, key=lambda r: (r["id"] is None, -(r["id"] or 0), r["value"]))
        spark.sql(f"ALTER TABLE {table} WRITE UNORDERED")
        assert current_order(_find_latest_metadata(tmp_path))["order-id"] == 0
        spark.sql(f"ALTER TABLE {table} WRITE ORDERED BY id DESC NULLS LAST, value ASC")
        assert current_order(_find_latest_metadata(tmp_path))["order-id"] == order["order-id"]
        spark.sql(f"ALTER TABLE {table} WRITE LOCALLY ORDERED BY (value DESC)")
        local = _find_latest_metadata(tmp_path)
        assert local["properties"]["write.distribution-mode"] == "range"
        assert current_order(local)["fields"][0]["source-id"] == 2
        spark.sql(f"ALTER TABLE {table} WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY bucket(4, id)")
        distributed = _find_latest_metadata(tmp_path)
        assert distributed["properties"]["write.distribution-mode"] == "hash"
        assert current_order(distributed)["fields"][0]["transform"] == "bucket[4]"
        spark.sql(f"INSERT INTO {table} VALUES (5, 5)")
        assert spark.table(table).count() == 5
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("clause", ["ORDERED BY absent", "ORDERED BY bucket(0, id)", "UNORDERED ORDERED BY id"])
def test_invalid_write_order_is_atomic(spark, tmp_path, clause):
    table = "invalid_write_order"
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING iceberg LOCATION '{tmp_path.as_uri()}'")
        before = _find_latest_metadata(tmp_path)
        with pytest.raises(Exception, match=r"(?i)exist|bucket|duplicate|positive"):
            spark.sql(f"ALTER TABLE {table} WRITE {clause}")
        assert _find_latest_metadata(tmp_path) == before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("case_sensitive", [False, True])
@pytest.mark.parametrize(
    ("column", "nested", "exact_case"),
    [
        ("id", False, False),
        ("nested.value", True, False),
        ("Id", False, True),
        ("Nested.Value", True, True),
        ("bucket(4, id)", False, False),
    ],
)
def test_write_order_respects_case_sensitive_resolution(spark, tmp_path, case_sensitive, column, nested, exact_case):
    table = "write_order_case_sensitive"
    key = "spark.sql.caseSensitive"
    previous = spark.conf.get(key)
    try:
        spark.sql(
            f"CREATE TABLE {table} (Id INT, Nested STRUCT<Value: INT>) USING iceberg LOCATION '{tmp_path.as_uri()}'"
        )
        before = _find_latest_metadata(tmp_path)
        schema = next(schema for schema in before["schemas"] if schema["schema-id"] == before["current-schema-id"])
        field = schema["fields"][1]["type"]["fields"][0] if nested else schema["fields"][0]
        spark.conf.set(key, str(case_sensitive).lower())
        statement = f"ALTER TABLE {table} WRITE ORDERED BY {column} DESC"
        if case_sensitive and not exact_case:
            with pytest.raises(Exception, match=r"(?i)not exist|not found|cannot be resolved"):
                spark.sql(statement)
            assert _find_latest_metadata(tmp_path) == before
        else:
            spark.sql(statement)
            order = current_order(_find_latest_metadata(tmp_path))
            assert [sort_field["source-id"] for sort_field in order["fields"]] == [field["id"]]
        spark.sql(f"INSERT INTO {table} SELECT 1, named_struct('Value', 10)")
        assert [tuple(row) for row in spark.sql(f"SELECT Id, Nested.Value FROM {table}").collect()] == [(1, 10)]
    finally:
        spark.conf.set(key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("mode", ["copy-on-write", "merge-on-read"])
@pytest.mark.parametrize("version", [2, 3])
def test_sorted_partitioned_table_row_level_operations(spark, tmp_path, mode, version):
    table = "sorted_dml"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, value INT) USING iceberg PARTITIONED BY (bucket(2, id)) "
            f"LOCATION '{tmp_path.as_uri()}' TBLPROPERTIES ('write.update.mode'='{mode}', "
            f"'write.delete.mode'='{mode}', 'write.merge.mode'='{mode}', 'format-version'='{version}')"
        )
        spark.sql(f"ALTER TABLE {table} WRITE ORDERED BY id DESC NULLS LAST")
        spark.sql(f"INSERT INTO {table} VALUES (1, 1), (2, 2), (3, 3)")
        spark.sql(f"DELETE FROM {table} WHERE id=2")
        spark.sql(
            f"MERGE INTO {table} t USING (SELECT * FROM VALUES (1, 10), (4, 40) AS s(id, value)) s ON t.id=s.id "
            "WHEN MATCHED THEN UPDATE SET value=s.value WHEN NOT MATCHED THEN INSERT *"
        )
        spark.sql(f"UPDATE {table} SET value=30 WHERE id=3")
        assert [tuple(row) for row in spark.table(table).orderBy("id").collect()] == [(1, 10), (3, 30), (4, 40)]
        if version == 2 and mode == "merge-on-read":
            reference = StaticTable.from_metadata(
                _latest_metadata_path(tmp_path).as_uri(), properties=pyiceberg_file_io_properties()
            )
            assert sorted(reference.scan().to_arrow().to_pylist(), key=lambda row: row["id"]) == [
                {"id": 1, "value": 10},
                {"id": 3, "value": 30},
                {"id": 4, "value": 40},
            ]
            assert any(task.delete_files for task in reference.scan().plan_files())
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_iceberg_save_as_table_sort_by_nulls_first_and_append(spark, tmp_path):
    table = "iceberg_save_as_table_sort_by"
    try:
        df1 = spark.createDataFrame(
            [(30, "b"), (None, "n"), (10, "a"), (20, "c")],
            schema="MyCol INT, y STRING",
        )
        df1.coalesce(1).write.format("iceberg").mode("overwrite").option("path", str(tmp_path)).sortBy(
            "mycol"
        ).saveAsTable(table)

        metadata = _find_latest_metadata(tmp_path)
        order = current_order(metadata)
        assert order["order-id"] != 0
        assert order["fields"] == [
            {"source-id": 1, "transform": "identity", "direction": "asc", "null-order": "nulls-first"}
        ]

        df2 = spark.createDataFrame(
            [(99, "z"), (None, "m"), (5, "a"), (50, "k")],
            schema="MyCol INT, y STRING",
        )
        df2.coalesce(1).write.format("iceberg").mode("append").saveAsTable(table)
        spark.sql(f"INSERT INTO {table} VALUES (42, 'q'), (NULL, 'u'), (1, 'a')")

        reference = StaticTable.from_metadata(
            _latest_metadata_path(tmp_path).as_uri(), properties=pyiceberg_file_io_properties()
        )
        tasks = list(reference.scan().plan_files())
        assert len(tasks) >= 3
        for task in tasks:
            assert task.file.sort_order_id == order["order-id"]
            vals = pq.ParquetFile(url2pathname(urlparse(task.file.file_path).path)).read().column("MyCol").to_pylist()
            non_nulls = [v for v in vals if v is not None]
            assert vals == [None] * (len(vals) - len(non_nulls)) + sorted(non_nulls)

        assert [r.MyCol for r in spark.read.table(table).orderBy("MyCol").collect()] == [
            None,
            None,
            None,
            1,
            5,
            10,
            20,
            30,
            42,
            50,
            99,
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_iceberg_save_as_table_sort_by_rename_column_then_insert(spark, tmp_path):
    table = "iceberg_sort_by_rename_insert"
    try:
        df = spark.createDataFrame([(30, "c"), (10, "a"), (20, "b")], schema="x INT, y STRING")
        df.coalesce(1).write.format("iceberg").mode("overwrite").option("path", str(tmp_path)).sortBy("x").saveAsTable(
            table
        )

        spark.sql(f"ALTER TABLE {table} RENAME COLUMN x TO x2")
        spark.sql(f"INSERT INTO {table} VALUES (50, 'z'), (NULL, 'n'), (5, 'a'), (25, 'm')")

        metadata = _find_latest_metadata(tmp_path)
        order = current_order(metadata)
        assert order["order-id"] != 0
        reference = StaticTable.from_metadata(
            _latest_metadata_path(tmp_path).as_uri(), properties=pyiceberg_file_io_properties()
        )
        tasks = list(reference.scan().plan_files())
        assert len(tasks) >= 2
        for task in tasks:
            assert task.file.sort_order_id == order["order-id"]
            table_data = pq.ParquetFile(url2pathname(urlparse(task.file.file_path).path)).read()
            col_name = "x2" if "x2" in table_data.column_names else "x"
            vals = table_data.column(col_name).to_pylist()
            non_nulls = [v for v in vals if v is not None]
            assert vals == [None] * (len(vals) - len(non_nulls)) + sorted(non_nulls)

        assert [r.x2 for r in spark.read.table(table).orderBy("x2").collect()] == [None, 5, 10, 20, 25, 30, 50]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("sort_col", "schema_sql", "data"),
    [
        ("s", "id INT, s STRUCT<a: INT>", [(1, (10,)), (2, (20,))]),
        ("arr", "id INT, arr ARRAY<INT>", [(1, [3, 1]), (2, [2])]),
    ],
)
def test_iceberg_save_as_table_sort_by_rejects_non_primitive_columns(spark, tmp_path, sort_col, schema_sql, data):
    table = f"iceberg_sort_by_non_primitive_{sort_col}"
    try:
        df = spark.createDataFrame(data, schema=schema_sql)
        with pytest.raises(Exception, match=r"Cannot sort by non-primitive column"):
            df.write.format("iceberg").mode("overwrite").option("path", str(tmp_path)).sortBy(sort_col).saveAsTable(
                table
            )

        # A rejected non-primitive sortBy must not corrupt table metadata or block subsequent overwrites.
        df.write.format("iceberg").mode("overwrite").option("path", str(tmp_path)).sortBy("id").saveAsTable(table)
        assert [r.id for r in spark.read.table(table).orderBy("id").collect()] == [1, 2]
        df.write.format("iceberg").mode("overwrite").option("path", str(tmp_path)).saveAsTable(table)
        assert [r.id for r in spark.read.table(table).orderBy("id").collect()] == [1, 2]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
