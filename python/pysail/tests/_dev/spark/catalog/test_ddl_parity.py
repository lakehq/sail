# SPDX-License-Identifier: Apache-2.0
# [CREDIT]: https://github.com/apache/spark/blob/98bc0212c94705434471627068f41e374ccab143/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/CreateTableLikeExec.scala
# [CREDIT]: https://github.com/apache/spark/blob/98bc0212c94705434471627068f41e374ccab143/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/ShowCreateTableExec.scala
# [CREDIT]: https://github.com/apache/spark/blob/98bc0212c94705434471627068f41e374ccab143/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DropTableExec.scala
# [CREDIT]: https://github.com/apache/spark/blob/98bc0212c94705434471627068f41e374ccab143/sql/core/src/test/scala/org/apache/spark/sql/execution/command/ShowCreateTableSuiteBase.scala
# [CREDIT]: https://github.com/apache/spark/blob/98bc0212c94705434471627068f41e374ccab143/sql/core/src/test/scala/org/apache/spark/sql/execution/command/TruncateTableSuiteBase.scala
# [CREDIT]: https://github.com/delta-io/delta/blob/a81a18776480a060c33abb5930dc06fbd035a20f/spark/src/test/scala/org/apache/spark/sql/delta/DeltaCreateTableLikeSuite.scala
# [CREDIT]: https://github.com/delta-io/delta/blob/a81a18776480a060c33abb5930dc06fbd035a20f/spark/src/test/scala/org/apache/spark/sql/delta/TruncateTableSuite.scala
# [CREDIT]: https://github.com/apache/iceberg/blob/2234c549de60ae6bb9cf6f319dff0f6f94df76e3/spark/v4.1/spark/src/test/java/org/apache/iceberg/spark/TestRestDropPurgeTable.java

# ruff: noqa: S608
"""SQL DDL parity tests for CREATE TABLE LIKE, SHOW CREATE TABLE, TRUNCATE PARTITION, and DROP PURGE."""

import gzip
import json
import os
import re
from decimal import Decimal
from pathlib import Path
from urllib.parse import unquote

import pyarrow as pa
import pyarrow.ipc as pa_ipc
import pyarrow.parquet as pq
import pytest
from pyspark.sql import types as spark_types

from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_identifier, escape_sql_string_literal


def _delta_create_actions(path: Path) -> dict:
    log = path / "_delta_log" / "00000000000000000000.json"
    return {k: v for line in log.read_text().splitlines() for k, v in json.loads(line).items()}


def _escape(path: Path) -> str:
    return escape_sql_string_literal(str(path))


@pytest.fixture
def managed_db(spark, tmp_path):
    db = f"ddl_parity_db_{abs(hash(str(tmp_path))) % 1_000_000}"
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    spark.sql(f"CREATE DATABASE {db} LOCATION '{_escape(warehouse)}'")
    try:
        yield db
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


# ---------------------------------------------------------------------------
# 1. CREATE TABLE ... LIKE
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("fmt", ["parquet", "delta", "iceberg"])
def test_create_table_like_formats(spark, managed_db, fmt):
    src = f"{managed_db}.ddl_like_src_{fmt}"
    dst = f"{managed_db}.ddl_like_dst_{fmt}"
    try:
        spark.sql(f"DROP TABLE IF EXISTS {dst}")
        spark.sql(f"DROP TABLE IF EXISTS {src}")
        spark.sql(
            f"""
            CREATE TABLE {src} (
                id INT NOT NULL COMMENT 'identifier',
                name STRING COMMENT 'user name',
                p INT
            ) USING {fmt}
            PARTITIONED BY (p)
            """
        )
        spark.sql(f"INSERT INTO {src} VALUES (1, 'alice', 10), (2, 'bob', 20)")

        spark.sql(f"CREATE TABLE {dst} LIKE {src}")

        # Target table is empty (data is NOT copied).
        assert spark.table(dst).collect() == []

        # Schema (column names, types, nullability) matches source.
        src_fields = [(f.name, f.dataType, f.nullable) for f in spark.table(src).schema.fields]
        dst_fields = [(f.name, f.dataType, f.nullable) for f in spark.table(dst).schema.fields]
        assert dst_fields == src_fields

        # Can insert into the newly created table.
        spark.sql(f"INSERT INTO {dst} VALUES (3, 'charlie', 30)")
        rows = [(r.id, r.name, r.p) for r in spark.table(dst).collect()]
        assert rows == [(3, "charlie", 30)]

        # IF NOT EXISTS succeeds as a no-op and preserves existing data.
        spark.sql(f"CREATE TABLE IF NOT EXISTS {dst} LIKE {src}")
        rows_after = [(r.id, r.name, r.p) for r in spark.table(dst).collect()]
        assert rows_after == [(3, "charlie", 30)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {dst}")
        spark.sql(f"DROP TABLE IF EXISTS {src}")


@pytest.mark.parametrize(("separator", "clause"), [("delimiter", ""), ("sep", "USING CSV")])
@pytest.mark.parametrize("provider", ["CSV", "`org.apache.spark.sql.execution.datasources.csv.CSVFileFormat`"])
def test_create_table_like_file_options(spark, managed_db, tmp_path, separator, clause, provider):
    source = f"{managed_db}.source"
    target = f"{managed_db}.copy"
    path = tmp_path / "csv_src"
    spark.sql(
        f"CREATE TABLE {source} (id INT, txt STRING) USING {provider} "
        f"OPTIONS ({separator}='|', header='true', password='private') LOCATION '{_escape(path)}'"
    )
    spark.sql(f"INSERT INTO {source} VALUES (2, 'src')")
    spark.sql(f"CREATE TABLE {target} LIKE {source} {clause}")
    assert spark.table(target).collect() == []
    spark.sql(f"INSERT INTO {target} VALUES (1, 'abc')")
    files = list((tmp_path / "warehouse" / "copy").glob("*.csv"))
    assert [file.read_text() for file in files] == ["id|txt\n1|abc\n"]
    assert spark.table(target).collect() == [(1, "abc")]
    assert spark.table(source).collect() == [(2, "src")]
    ddl = spark.sql(f"SHOW CREATE TABLE {target}").first().createtab_stmt
    assert "password" not in ddl
    assert "LOCATION" not in ddl
    spark.sql(ddl.replace("`copy`", "`replay`"))
    assert spark.table(f"{managed_db}.replay").schema.fieldNames() == ["id", "txt"]


def test_create_table_like_preserves_shared_file_options(spark, managed_db, tmp_path):
    source, target = f"{managed_db}.source", f"{managed_db}.copy"
    spark.sql(
        f"CREATE TABLE {source} (id INT) USING parquet "
        "OPTIONS (compression='gzip', mergeSchema='true', password='private', basePath='source')"
    )
    spark.sql(f"CREATE TABLE {target} LIKE {source} USING json")
    spark.sql(f"INSERT INTO {target} VALUES (42)")
    files = list((tmp_path / "warehouse" / "copy").glob("*.json*"))
    assert len(files) == 1
    assert json.loads(gzip.decompress(files[0].read_bytes())) == {"id": 42}
    ddl = spark.sql(f"SHOW CREATE TABLE {target}").first().createtab_stmt
    assert "'compression' = 'gzip'" in ddl
    assert all(key not in ddl for key in ("mergeSchema", "password", "basePath"))


@pytest.mark.parametrize("fmt", ["parquet", "arrow", "avro"])
def test_create_table_like_preserves_partition_time_zone(spark, managed_db, tmp_path, fmt):
    source, target = f"{managed_db}.source", f"{managed_db}.copy"
    location = _escape(tmp_path / "parts")
    spark.sql(
        f"CREATE TABLE {source} (id INT, k TIMESTAMP) USING {fmt} OPTIONS (tImEzOnE='Asia/Tokyo') "
        f"PARTITIONED BY (k) LOCATION '{location}'"
    )
    spark.sql(f"INSERT INTO {source} SELECT 1, timestamp_micros(0)")
    spark.sql(f"CREATE TABLE {target} LIKE {source} LOCATION '{location}'")
    ddl = spark.sql(f"SHOW CREATE TABLE {target}").first().createtab_stmt
    assert "'Asia/Tokyo'" in ddl
    for table in [source, target]:
        assert spark.table(table).selectExpr("unix_micros(k)").collect() == [(0,)]


def test_create_table_like_preserves_recursive_lookup(spark, managed_db, tmp_path):
    source, target = f"{managed_db}.source", f"{managed_db}.copy"
    path = tmp_path / "parts"
    spark.sql("SELECT 1 AS id").write.parquet(str(path / "p=1"))
    spark.sql("SELECT 2 AS id").write.parquet(str(path / "q=2"))
    spark.sql(
        f"CREATE TABLE {source} (id INT) USING parquet "
        "OPTIONS (recursiveFileLookup='true', ignoreInvalidPartitionPaths='true')"
    )
    spark.sql(f"CREATE TABLE {target} LIKE {source} LOCATION '{_escape(path)}'")
    ddl = spark.sql(f"SHOW CREATE TABLE {target}").first().createtab_stmt
    assert "'recursiveFileLookup' = 'true'" in ddl
    assert "'ignoreInvalidPartitionPaths' = 'true'" in ddl
    assert spark.table(target).orderBy("id").collect() == [(1,), (2,)]


@pytest.mark.parametrize(
    ("fmt", "options"),
    [("parquet", ""), ("csv", "OPTIONS (header='true', delimiter='|', inferSchema='true')")],
)
def test_file_ddl_infers_registered_source_schema(spark, managed_db, tmp_path, fmt, options):
    written, alias, target = (f"{managed_db}.{name}" for name in ["written", "alias", "copy"])
    path = tmp_path / "source"
    storage = f"USING {fmt} {options} LOCATION '{_escape(path)}'"
    spark.sql(f"CREATE TABLE {written} (id INT, name STRING) {storage}")
    spark.sql(f"INSERT INTO {written} VALUES (5, 'oak')")
    spark.sql(f"CREATE TABLE {alias} {storage}")
    expected = spark.table(alias).schema
    assert expected.fieldNames() == ["id", "name"]
    ddl = spark.sql(f"SHOW CREATE TABLE {alias}").first().createtab_stmt
    assert "`id`" in ddl
    assert "`name` STRING" in ddl
    spark.sql(f"CREATE TABLE {target} LIKE {alias}")
    assert spark.table(target).schema.simpleString() == expected.simpleString()
    spark.sql(f"INSERT INTO {target} VALUES (6, 'ash')")
    assert spark.table(target).collect() == [(6, "ash")]
    assert spark.table(alias).collect() == [(5, "oak")]


def test_file_ddl_recovers_discovered_partitions(spark, managed_db, tmp_path):
    source, alias, target = (f"{managed_db}.{name}" for name in ["source", "alias", "copy"])
    location = _escape(tmp_path / "parts")
    spark.sql(f"CREATE TABLE {source} (id INT, p INT) USING parquet PARTITIONED BY (p) LOCATION '{location}'")
    spark.sql(f"INSERT INTO {source} VALUES (1, 1), (2, 2)")
    spark.sql(f"CREATE TABLE {alias} USING parquet LOCATION '{location}'")
    spark.sql(f"CREATE TABLE {target} LIKE {alias}")
    assert spark.table(target).schema.simpleString() == spark.table(alias).schema.simpleString()
    for table in [alias, target]:
        ddl = spark.sql(f"SHOW CREATE TABLE {table}").first().createtab_stmt
        assert "PARTITIONED BY (`p`)" in ddl
    spark.sql(f"INSERT INTO {target} VALUES (3, 1), (4, 2)")
    spark.sql(f"TRUNCATE TABLE {target} PARTITION (p=1)")
    assert spark.table(target).selectExpr("id", "CAST(p AS INT)").collect() == [(4, 2)]
    assert spark.table(source).orderBy("id").collect() == [(1, 1), (2, 2)]


@pytest.mark.parametrize("if_exists", [False, True])
def test_create_table_like_target_is_independent_of_temp_view(spark, managed_db, if_exists):
    previous = spark.catalog.currentDatabase()
    spark.sql(f"USE {managed_db}")
    try:
        spark.sql("CREATE TABLE source (id INT) USING parquet")
        spark.sql("CREATE TEMPORARY VIEW cpv AS SELECT 2 AS original")
        create = "CREATE TABLE IF NOT EXISTS" if if_exists else "CREATE TABLE"
        spark.sql(f"{create} cpv LIKE source")
        assert spark.table("cpv").collect() == [(2,)]
        assert spark.table(f"{managed_db}.cpv").schema.fieldNames() == ["id"]
    finally:
        spark.catalog.dropTempView("cpv")
        spark.sql(f"USE {previous}")


def test_create_table_like_rejects_unknown_provider(spark, managed_db):
    spark.sql(f"CREATE TABLE {managed_db}.source (id INT) USING parquet")
    with pytest.raises(Exception, match="unknownfmt"):
        spark.sql(f"CREATE TABLE {managed_db}.copy LIKE {managed_db}.source USING unknownfmt").collect()
    assert not spark.catalog.tableExists(f"{managed_db}.copy")


@pytest.mark.parametrize(
    "warehouse", ["shared", "uri", "symlink", "table-symlink", "dangling-symlink", "missing-parent", "symlink-parent"]
)
def test_create_table_like_avoids_empty_table_in_shared_warehouse(spark, managed_db, tmp_path, warehouse):
    path = tmp_path / "warehouse"
    if warehouse == "symlink":
        alias = tmp_path / "alias"
        alias.symlink_to(path, target_is_directory=True)
        path = alias
    source_location = ""
    if warehouse in ("table-symlink", "dangling-symlink"):
        target_dir = path / "item"
        if warehouse == "table-symlink":
            target_dir.mkdir()
        alias = tmp_path / "source_alias"
        alias.symlink_to(target_dir.relative_to(tmp_path), target_is_directory=True)
        source_location = f" LOCATION '{_escape(alias)}/'"
    elif warehouse in ("missing-parent", "symlink-parent"):
        if warehouse == "symlink-parent":
            physical = tmp_path / "other" / "nested"
            physical.mkdir(parents=True)
            (path / "nested").symlink_to(physical, target_is_directory=True)
        source_location = f" LOCATION '{_escape(path / 'nested' / '..' / 'item')}'"
    location = path.as_uri() if warehouse == "uri" else _escape(path)
    other = f"{managed_db}_other"
    source, target = f"{managed_db}.item", f"{other}.item"
    spark.sql(f"CREATE DATABASE {other} LOCATION '{location}'")
    try:
        spark.sql(f"CREATE TABLE {source} (id INT, p INT) USING parquet PARTITIONED BY (p){source_location}")
        spark.sql(f"CREATE TABLE {target} LIKE {source}")
        if warehouse == "dangling-symlink":
            (path / "item").mkdir()
        spark.sql(f"INSERT INTO {source} VALUES (11, 1), (12, 2)")
        assert spark.table(target).collect() == []
        with pytest.raises(Exception, match="PARTITIONS_NOT_FOUND"):
            spark.sql(f"TRUNCATE TABLE {target} PARTITION (p=1)").collect()
        spark.sql(f"INSERT INTO {target} VALUES (22, 1)")
        spark.sql(f"TRUNCATE TABLE {target} PARTITION (p=1)")
        spark.sql(f"DROP TABLE {target} PURGE")
        assert spark.table(source).orderBy("id").collect() == [(11, 1), (12, 2)]
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {other} CASCADE")


@pytest.mark.parametrize("location", ["file://otherhost/bad", ""], ids=["remote-host", "empty"])
def test_create_table_like_ignores_unrelated_unresolvable_locations(spark, managed_db, location):
    source, target = f"{managed_db}.source", f"{managed_db}.copy"
    spark.sql(f"CREATE TABLE {source} (id INT) USING parquet")
    spark.sql(f"CREATE TABLE {managed_db}.other (id INT) USING parquet LOCATION '{location}'")
    spark.sql(f"CREATE TABLE {target} LIKE {source}")
    spark.sql(f"INSERT INTO {target} VALUES (1)")
    assert spark.table(target).collect() == [(1,)]
    assert spark.table(source).collect() == []


def test_file_definition_respects_case_sensitive_schema_merge(spark, managed_db, tmp_path):
    setting = "spark.sql.caseSensitive"
    previous = spark.conf.get(setting)
    source, target = f"{managed_db}.source", f"{managed_db}.copy"
    path = tmp_path / "data"
    path.mkdir()
    for index, name in enumerate(("id", "ID")):
        nested = pa.array([{name: index}])
        pq.write_table(pa.table({name: [index], "nested": nested}), path / f"{index}.parquet")
    try:
        spark.conf.set(setting, "true")
        spark.sql(f"CREATE TABLE {source} USING parquet OPTIONS (mergeSchema='true') LOCATION '{_escape(path)}'")
        schema = spark.table(source).schema
        assert schema.names == ["id", "nested", "ID"]
        assert schema["nested"].dataType.names == ["id", "ID"]
        spark.conf.set(setting, "false")
        assert "`ID`" not in spark.sql(f"SHOW CREATE TABLE {source}").first().createtab_stmt
        spark.conf.set(setting, "true")
        spark.sql(f"CREATE TABLE {target} LIKE {source}")
        for table in (source, target):
            ddl = spark.sql(f"SHOW CREATE TABLE {table}").first().createtab_stmt
            assert ddl.count("`ID`") == ddl.count("`id`") == 2
        spark.sql(f"INSERT INTO {target} SELECT * FROM {source}")
        assert spark.table(target).schema == schema
        assert spark.table(target).orderBy("id").collect() == spark.table(source).orderBy("id").collect()
    finally:
        spark.conf.set(setting, previous)


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_table_definition_drops_obsolete_column_comments(spark, managed_db, tmp_path, fmt):
    source, alias, target = f"{managed_db}.source", f"{managed_db}.alias", f"{managed_db}.copy"
    path = tmp_path / "warehouse" / "source"
    props = "TBLPROPERTIES ('delta.columnMapping.mode'='name')" if fmt == "delta" else ""
    spark.sql(f"CREATE TABLE {source} (id INT COMMENT 'kept', amount STRING COMMENT 'obsolete') USING {fmt} {props}")
    spark.sql(f"CREATE TABLE {alias} USING {fmt} LOCATION '{_escape(path)}'")
    spark.sql(f"ALTER TABLE {alias} DROP COLUMN amount")
    spark.sql(f"ALTER TABLE {alias} ADD COLUMN amount BIGINT")
    spark.sql(f"CREATE TABLE {target} LIKE {source}")
    for table in (source, alias, target):
        ddl = spark.sql(f"SHOW CREATE TABLE {table}").first().createtab_stmt
        assert "`amount` BIGINT" in ddl
        assert "obsolete" not in ddl
        assert "COMMENT 'kept'" in ddl


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_table_definition_after_path_schema_evolution(spark, managed_db, tmp_path, fmt):
    source = f"{managed_db}.evolved"
    target = f"{managed_db}.copy"
    path = tmp_path / "warehouse" / "evolved"
    spark.sql(f"CREATE TABLE {source} (id BIGINT) USING {fmt}")
    spark.range(1).selectExpr("id", "CAST(id AS STRING) AS extra").write.format(fmt).mode("append").option(
        "mergeSchema", "true"
    ).save(str(path))
    assert spark.table(source).collect() == [(0, "0")]
    ddl = spark.sql(f"SHOW CREATE TABLE {source}").first().createtab_stmt
    assert "`extra` STRING" in ddl
    assert "metadata_location" not in ddl
    spark.sql(f"CREATE TABLE {target} LIKE {source}")
    assert spark.table(target).schema.fieldNames() == ["id", "extra"]
    assert spark.table(target).collect() == []


@pytest.mark.parametrize("fmt", ["parquet", "delta", "iceberg"])
def test_create_table_like_after_rename(spark, managed_db, fmt):
    table, previous = f"{managed_db}.sales", f"{managed_db}.previous"
    spark.sql(f"CREATE TABLE {table} (id INT, p INT) USING {fmt} PARTITIONED BY (p)")
    spark.sql(f"INSERT INTO {table} VALUES (1, 1), (2, 2)")
    spark.sql(f"ALTER TABLE {table} RENAME TO {previous}")
    spark.sql(f"CREATE TABLE {table} LIKE {previous}")
    assert spark.table(table).collect() == []
    if fmt == "parquet":
        with pytest.raises(Exception, match="PARTITIONS_NOT_FOUND"):
            spark.sql(f"TRUNCATE TABLE {table} PARTITION (p=1)").collect()
    spark.sql(f"INSERT INTO {table} VALUES (3, 1), (4, 2)")
    spark.sql(f"TRUNCATE TABLE {table} PARTITION (p=1)")
    assert spark.table(table).collect() == [(4, 2)]
    assert spark.table(previous).orderBy("id").collect() == [(1, 1), (2, 2)]


@pytest.mark.parametrize("fmt", ["parquet", "delta", "iceberg"])
def test_existing_external_table_ignores_occupied_default(spark, managed_db, tmp_path, fmt):
    table = f"{managed_db}.existing"
    source = f"{managed_db}.source"
    occupied = tmp_path / "warehouse" / "existing"
    occupied.mkdir()
    sentinel = occupied / "sentinel"
    sentinel.write_bytes(b"unrelated")
    external = tmp_path / "external"
    spark.sql(f"CREATE TABLE {table} (id INT) USING {fmt} LOCATION '{_escape(external)}'")
    spark.sql(f"INSERT INTO {table} VALUES (7)")
    spark.sql(f"CREATE TABLE {source} (other STRING) USING {fmt}")
    before = {file: file.read_bytes() for file in external.rglob("*") if file.is_file()}
    assert before
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} (other STRING) USING {fmt}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} LIKE {source}")
    assert spark.table(table).collect() == [(7,)]
    spark.sql(f"DROP TABLE {table} PURGE")
    assert {file: file.read_bytes() for file in external.rglob("*") if file.is_file()} == before
    assert list(occupied.iterdir()) == [sentinel]
    assert sentinel.read_bytes() == b"unrelated"


@pytest.mark.parametrize("like", [True, False])
@pytest.mark.parametrize("fmt", ["parquet", "delta", "iceberg"])
def test_managed_create_rejects_occupied_location(spark, managed_db, tmp_path, fmt, like):
    table = f"{managed_db}.occupied"
    path = tmp_path / "warehouse" / "occupied"
    path.mkdir()
    sentinel = path / "sentinel.txt"
    sentinel.write_bytes(b"unrelated")
    definition = f"(id INT) USING {fmt}"
    if like:
        spark.sql(f"CREATE TABLE {managed_db}.src {definition}")
        definition = f"LIKE {managed_db}.src"
    with pytest.raises(Exception, match="LOCATION_ALREADY_EXISTS"):
        spark.sql(f"CREATE TABLE {table} {definition}").collect()
    assert not spark.catalog.tableExists(table)
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    assert list(path.iterdir()) == [sentinel]
    assert sentinel.read_bytes() == b"unrelated"


@pytest.mark.parametrize(
    ("clause", "tag"), [("USING delta", "hello"), ("TBLPROPERTIES ('tag'='override')", "override")]
)
def test_delta_like_copies_configuration_and_enforces_checks(spark, managed_db, tmp_path, clause, tag):
    src, dst = f"{managed_db}.src", f"{managed_db}.dst"
    spark.sql(
        f"CREATE TABLE {src} (id INT) USING delta COMMENT 'sales' "
        "TBLPROPERTIES ('tag'='hello', 'delta.appendOnly'='true')"
    )
    spark.sql(f"ALTER TABLE {src} ADD CONSTRAINT onlypos CHECK (id > 0)")
    spark.sql(f"INSERT INTO {src} VALUES (1)")
    spark.sql(f"CREATE TABLE {dst} LIKE {src} {clause}")
    actions = _delta_create_actions(tmp_path / "warehouse" / "dst")
    assert actions["protocol"]["minWriterVersion"] == 3
    assert actions["metaData"]["description"] == "sales"
    assert actions["metaData"]["configuration"] == {
        "tag": tag,
        "delta.appendOnly": "true",
        "delta.constraints.onlypos": "id > 0",
    }
    with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
        spark.sql(f"INSERT INTO {dst} VALUES (-1)").collect()
    assert spark.table(dst).collect() == []
    spark.sql(f"INSERT INTO {dst} VALUES (2)")
    assert spark.table(dst).collect() == [(2,)]
    assert spark.table(src).collect() == [(1,)]


@pytest.mark.parametrize(
    ("source_by_path", "target_by_path", "clause"),
    [
        (False, False, "USING delta"),
        (False, True, "USING delta"),
        (True, False, ""),
        (True, False, "USING delta"),
        (True, True, ""),
    ],
)
def test_delta_like_preserves_source_protocol(spark, managed_db, tmp_path, source_by_path, target_by_path, clause):
    source_path = tmp_path / "warehouse" / "source"
    target_path = tmp_path / "warehouse" / "copy"
    source = f"delta.`{escape_sql_identifier(str(source_path))}`" if source_by_path else f"{managed_db}.source"
    target = f"delta.`{escape_sql_identifier(str(target_path))}`" if target_by_path else f"{managed_db}.copy"
    spark.sql(
        f"CREATE TABLE {source} (id INT, p INT) USING delta PARTITIONED BY (p) COMMENT 'source' "
        "TBLPROPERTIES ('delta.minReaderVersion'='2', 'delta.minWriterVersion'='5', 'tag'='version')"
    )
    spark.sql(f"INSERT INTO {source} VALUES (1, 2)")
    like_source = source
    if not source_by_path:
        like_source = f"{managed_db}.alias"
        spark.sql(f"CREATE TABLE {like_source} USING delta LOCATION '{_escape(source_path)}'")
    before = {p: p.read_bytes() for p in source_path.rglob("*") if p.is_file()}
    spark.sql(f"CREATE TABLE {target} LIKE {like_source} {clause}")
    assert spark.table(target).collect() == []
    actions = _delta_create_actions(target_path)
    assert actions["protocol"] == {"minReaderVersion": 2, "minWriterVersion": 5}
    assert actions["metaData"]["partitionColumns"] == ["p"]
    assert actions["metaData"]["description"] == "source"
    assert actions["metaData"]["configuration"] == {"tag": "version"}
    assert actions["metaData"]["id"] != _delta_create_actions(source_path)["metaData"]["id"]
    spark.sql(f"INSERT INTO {target} VALUES (3, 4)")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {target} LIKE {like_source} {clause}")
    assert spark.table(target).collect() == [(3, 4)]
    assert spark.table(source).collect() == [(1, 2)]
    assert {p: p.read_bytes() for p in source_path.rglob("*") if p.is_file()} == before


def test_delta_like_missing_path_leaves_no_target(spark, managed_db, tmp_path):
    source = tmp_path / "missing"
    target = f"{managed_db}.copy"
    with pytest.raises(Exception, match=r"(?i)not found"):
        spark.sql(f"CREATE TABLE {target} LIKE delta.`{escape_sql_identifier(str(source))}`").collect()
    assert not spark.catalog.tableExists(target)
    assert not (tmp_path / "warehouse" / "copy").exists()
    assert not source.exists()


def test_delta_like_resolves_named_source_in_delta_namespace(spark, managed_db, tmp_path):
    spark.sql(f"CREATE DATABASE delta LOCATION '{_escape(tmp_path / 'delta_db')}'")
    try:
        spark.sql("CREATE TABLE delta.named (id INT) USING parquet")
        spark.sql(f"CREATE TABLE {managed_db}.copy LIKE delta.named")
        ddl = spark.sql(f"SHOW CREATE TABLE {managed_db}.copy").first().createtab_stmt
        assert "USING parquet" in ddl
        assert spark.table(f"{managed_db}.copy").columns == ["id"]
    finally:
        spark.sql("DROP DATABASE delta CASCADE")


def test_delta_like_from_file_table_inherits_user_properties(spark, managed_db, tmp_path):
    source = f"{managed_db}.source"
    spark.sql(
        f"CREATE TABLE {source} (id INT) USING parquet OPTIONS (compression='snappy') "
        "COMMENT 'parquet example' TBLPROPERTIES ('tag'='sample', 'owner.team'='original')"
    )
    spark.sql(f"CREATE TABLE {managed_db}.copy LIKE {source} USING delta TBLPROPERTIES ('owner.team'='new')")
    metadata = _delta_create_actions(tmp_path / "warehouse" / "copy")["metaData"]
    assert metadata["description"] == "parquet example"
    assert metadata["configuration"] == {"tag": "sample", "owner.team": "new"}


def test_like_does_not_apply_delta_properties_to_parquet(spark, managed_db):
    source, target = f"{managed_db}.source", f"{managed_db}.target"
    spark.sql(f"CREATE TABLE {source} (id INT) USING delta COMMENT 'source' TBLPROPERTIES ('tag'='old')")
    spark.sql(f"CREATE TABLE {target} LIKE {source} USING parquet")
    ddl = spark.sql(f"SHOW CREATE TABLE {target}").first().createtab_stmt
    assert "USING parquet" in ddl
    assert "COMMENT" not in ddl
    assert "TBLPROPERTIES" not in ddl


def test_delta_like_and_show_create_refresh_storage_identities(spark, managed_db, tmp_path):
    source = f"{managed_db}.source"
    spark.sql(
        f"CREATE TABLE {source} (id INT) USING delta TBLPROPERTIES "
        "('custom.key'='value', 'delta.enableRowTracking'='true', 'delta.columnMapping.mode'='name')"
    )
    spark.sql(f"INSERT INTO {source} VALUES (1)")
    ddl = spark.sql(f"SHOW CREATE TABLE {source}").first().createtab_stmt
    assert "materialized" not in ddl
    assert "maxColumnId" not in ddl
    assert "delta.feature." not in ddl
    spark.sql(ddl.replace("`source`", "`replay`"))
    spark.sql(f"CREATE TABLE {managed_db}.copy LIKE {source}")
    identities = []
    for name in ("source", "replay", "copy"):
        actions = _delta_create_actions(tmp_path / "warehouse" / name)
        config = actions["metaData"]["configuration"]
        assert config["custom.key"] == "value"
        assert config["delta.enableRowTracking"] == "true"
        assert config["delta.columnMapping.mode"] == "name"
        identities.append(config["delta.rowTracking.materializedRowIdColumnName"])
    assert len(set(identities)) == 3


def test_create_table_like_overrides_format_location_and_properties(spark, tmp_path):
    src = "ddl_like_override_src"
    dst = "ddl_like_override_dst"
    dst_path = tmp_path / "like_ext_dst"
    try:
        spark.sql(f"DROP TABLE IF EXISTS {dst}")
        spark.sql(f"DROP TABLE IF EXISTS {src}")
        spark.sql(f"CREATE TABLE {src} (id INT, val STRING) USING parquet")
        spark.sql(f"INSERT INTO {src} VALUES (1, 'a')")

        spark.sql(
            f"""
            CREATE TABLE {dst} LIKE {src}
            USING delta
            LOCATION '{_escape(dst_path)}'
            TBLPROPERTIES ('owner.team' = 'analytics')
            """
        )
        assert spark.table(dst).collect() == []
        spark.sql(f"INSERT INTO {dst} VALUES (2, 'b')")
        assert [(r.id, r.val) for r in spark.table(dst).collect()] == [(2, "b")]
        assert (dst_path / "_delta_log").is_dir()

        props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {dst}").collect()}
        assert props.get("owner.team") == "analytics"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {dst}")
        spark.sql(f"DROP TABLE IF EXISTS {src}")


def test_create_table_like_from_views(spark):
    src_tbl = "ddl_like_view_base"
    perm_view = "ddl_like_perm_view"
    temp_view = "ddl_like_temp_view"
    dst_from_perm = "ddl_like_from_perm"
    dst_from_temp = "ddl_like_from_temp"
    try:
        for t in [dst_from_perm, dst_from_temp, src_tbl]:
            spark.sql(f"DROP TABLE IF EXISTS {t}")
        spark.sql(f"DROP VIEW IF EXISTS {perm_view}")
        spark.sql(f"DROP VIEW IF EXISTS {temp_view}")

        spark.sql(f"CREATE TABLE {src_tbl} (id INT, label STRING) USING parquet")
        spark.sql(f"INSERT INTO {src_tbl} VALUES (1, 'x')")
        spark.sql(f"CREATE VIEW {perm_view} AS SELECT id, label FROM {src_tbl}")
        spark.sql(f"CREATE TEMP VIEW {temp_view} AS SELECT id, label FROM {src_tbl}")

        spark.sql(f"CREATE TABLE {dst_from_perm} LIKE {perm_view}")
        spark.sql(f"CREATE TABLE {dst_from_temp} LIKE {temp_view}")

        assert spark.table(dst_from_perm).collect() == []
        assert spark.table(dst_from_temp).collect() == []
        assert [f.name for f in spark.table(dst_from_perm).schema.fields] == ["id", "label"]
        assert [f.name for f in spark.table(dst_from_temp).schema.fields] == ["id", "label"]

        spark.sql(f"INSERT INTO {dst_from_perm} VALUES (9, 'ok')")
        assert [(r.id, r.label) for r in spark.table(dst_from_perm).collect()] == [(9, "ok")]
    finally:
        for t in [dst_from_perm, dst_from_temp, src_tbl]:
            spark.sql(f"DROP TABLE IF EXISTS {t}")
        spark.sql(f"DROP VIEW IF EXISTS {perm_view}")
        spark.sql(f"DROP VIEW IF EXISTS {temp_view}")


def test_create_table_like_errors(spark):
    with pytest.raises(Exception, match=r"(?i)not found|does not exist"):
        spark.sql("CREATE TABLE ddl_like_err LIKE ddl_nonexistent_source_table").collect()
    with pytest.raises(Exception, match=r"(?i)OR REPLACE"):
        spark.sql("CREATE OR REPLACE TABLE ddl_like_err LIKE ddl_nonexistent_source_table").collect()
    with pytest.raises(Exception, match=r"(?i)columns"):
        spark.sql("CREATE TABLE ddl_like_err (a INT) LIKE ddl_nonexistent_source_table").collect()


@pytest.mark.parametrize(
    ("statement", "clause"),
    [
        ("CREATE TABLE {dst} LIKE {src} OPTIONS (path 'elsewhere')", "OPTIONS"),
        ("CREATE TABLE {dst} LIKE {src} COMMENT 'comment'", "COMMENT"),
        ("CREATE EXTERNAL TABLE {dst} LIKE {src}", "EXTERNAL"),
    ],
)
def test_like_rejects_unsupported_clauses(spark, managed_db, statement, clause):
    src, dst = f"{managed_db}.src", f"{managed_db}.dst"
    spark.sql(f"CREATE TABLE {src} (id INT) USING parquet")
    with pytest.raises(Exception, match=clause):
        spark.sql(statement.format(src=src, dst=dst)).collect()
    assert not spark.catalog.tableExists(dst)


# ---------------------------------------------------------------------------
# 2. SHOW CREATE TABLE
# ---------------------------------------------------------------------------


def test_show_create_table_parquet_and_roundtrip(spark, tmp_path):
    tbl = "ddl_show_create_parquet"
    recreated = "ddl_show_create_parquet_copy"
    ext_tbl = "ddl_show_create_ext"
    ext_path = tmp_path / "show_create_ext"
    try:
        for t in [tbl, recreated, ext_tbl]:
            spark.sql(f"DROP TABLE IF EXISTS {t}")

        spark.sql(
            f"""
            CREATE TABLE {tbl} (
                id BIGINT NOT NULL COMMENT 'primary id',
                amount DECIMAL(10, 2),
                tags ARRAY<STRING>,
                dt DATE
            ) USING parquet
            OPTIONS ('compression' = 'snappy')
            PARTITIONED BY (dt)
            COMMENT 'parquet test table'
            TBLPROPERTIES ('custom.key' = 'custom.val')
            """
        )

        df = spark.sql(f"SHOW CREATE TABLE {tbl}")
        assert df.columns == ["createtab_stmt"]
        ddl = df.collect()[0]["createtab_stmt"]
        assert f"`{tbl}`" in ddl
        assert "`id` BIGINT NOT NULL COMMENT 'primary id'" in ddl
        assert "`amount` DECIMAL(10, 2)" in ddl
        assert "`tags` ARRAY<STRING>" in ddl
        assert "USING parquet" in ddl
        assert "OPTIONS (" in ddl
        assert "'compression' = 'snappy'" in ddl
        assert "PARTITIONED BY (`dt`)" in ddl
        # Match Spark ShowCreateTableExec clause order: USING -> OPTIONS -> PARTITIONED BY -> COMMENT -> TBLPROPERTIES.
        assert ddl.index("USING parquet") < ddl.index("OPTIONS (") < ddl.index("PARTITIONED BY")
        assert ddl.index("PARTITIONED BY") < ddl.index("COMMENT 'parquet test table'") < ddl.index("TBLPROPERTIES (")
        assert "COMMENT 'parquet test table'" in ddl
        assert "'custom.key' = 'custom.val'" in ddl
        assert "LOCATION" not in ddl

        # Round-trip: execute the returned DDL under a new table name.
        recreated_ddl = re.sub(
            r"CREATE TABLE [^\n(]+",
            f"CREATE TABLE {recreated}",
            ddl,
            count=1,
        )
        spark.sql(recreated_ddl)
        orig_cols = [(f.name, f.dataType, f.nullable) for f in spark.table(tbl).schema.fields]
        copy_cols = [(f.name, f.dataType, f.nullable) for f in spark.table(recreated).schema.fields]
        assert copy_cols == orig_cols

        with pytest.raises(Exception, match="ON_DATA_SOURCE_TABLE_WITH_AS_SERDE"):
            spark.sql(f"SHOW CREATE TABLE {tbl} AS SERDE").collect()

        # External table includes LOCATION.
        spark.sql(f"CREATE TABLE {ext_tbl} (id INT) USING parquet LOCATION '{_escape(ext_path)}'")
        ext_ddl = spark.sql(f"SHOW CREATE TABLE {ext_tbl}").collect()[0]["createtab_stmt"]
        assert "LOCATION" in ext_ddl
    finally:
        for t in [tbl, recreated, ext_tbl]:
            spark.sql(f"DROP TABLE IF EXISTS {t}")


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_show_create_table_lakehouse_formats(spark, managed_db, fmt):
    tbl = f"{managed_db}.ddl_show_create_{fmt}"
    try:
        spark.sql(f"DROP TABLE IF EXISTS {tbl}")
        spark.sql(
            f"""
            CREATE TABLE {tbl} (
                id INT NOT NULL,
                region STRING
            ) USING {fmt}
            PARTITIONED BY (region)
            COMMENT '{fmt} table'
            """
        )
        ddl = spark.sql(f"SHOW CREATE TABLE {tbl}").collect()[0]["createtab_stmt"]
        assert f"`ddl_show_create_{fmt}`" in ddl
        assert f"USING {fmt}" in ddl
        assert "PARTITIONED BY (`region`)" in ddl
        assert f"COMMENT '{fmt} table'" in ddl

        # AS SERDE is rejected on lakehouse formats.
        with pytest.raises(Exception, match=r"(?i)serde|not supported"):
            spark.sql(f"SHOW CREATE TABLE {tbl} AS SERDE").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {tbl}")


@pytest.mark.parametrize(
    "sql_type",
    [
        "INTERVAL HOUR TO MINUTE",
        "INTERVAL YEAR",
        "INTERVAL MONTH",
        "GEOMETRY(0)",
        "GEOMETRY(3857)",
        "GEOMETRY(4326)",
        "GEOMETRY(ANY)",
        "GEOGRAPHY(4326)",
        "GEOGRAPHY(ANY)",
    ],
)
def test_show_create_preserves_logical_field_types(spark, managed_db, sql_type):
    source = f"{managed_db}.logical_src"
    copy = f"{managed_db}.logical_copy"
    spark.sql(f"CREATE TABLE {source} (a {sql_type}, b STRUCT<c: {sql_type}>) USING parquet")
    ddl = spark.sql(f"SHOW CREATE TABLE {source}").first().createtab_stmt
    assert f"`a` {sql_type}," in ddl
    assert f"`b` STRUCT<`c`: {sql_type}>" in ddl
    expected_copy_ddl = ddl.replace("`logical_src`", "`logical_copy`")
    spark.sql(expected_copy_ddl)
    assert spark.sql(f"SHOW CREATE TABLE {copy}").first().createtab_stmt == expected_copy_ddl
    if not sql_type.startswith(("GEOMETRY", "GEOGRAPHY")) or (
        hasattr(spark_types, "GeometryType") and hasattr(spark_types, "GeographyType")
    ):
        assert spark.table(copy).schema == spark.table(source).schema


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_show_create_preserves_nested_fields(spark, managed_db, fmt):
    source, target = f"{managed_db}.nested_src", f"{managed_db}.nested_copy"
    nested = r"STRUCT<`key`: INT NOT NULL, `x``y`: STRING COMMENT 'owner\'s note'> NOT NULL"
    items = "ARRAY<STRUCT<`k`: INT NOT NULL>>"
    spark.sql(f"CREATE TABLE {source} (payload {nested}, items {items}) USING {fmt}")
    ddl = spark.sql(f"SHOW CREATE TABLE {source}").first().createtab_stmt
    assert f"`payload` {nested}" in ddl
    assert f"`items` {items}" in ddl
    spark.sql(ddl.replace("`nested_src`", "`nested_copy`"))
    assert spark.table(target).schema == spark.table(source).schema
    if fmt == "iceberg":
        spark.sql(f"ALTER TABLE {target} SET IDENTIFIER FIELDS payload.key")


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_show_create_refreshes_changed_properties(spark, managed_db, tmp_path, fmt):
    table, alias = f"{managed_db}.sales", f"{managed_db}.alias"
    path = tmp_path / "warehouse" / "sales"
    spark.sql(
        f"CREATE TABLE {table} (id INT) USING {fmt} OPTIONS ('compression'='snappy') COMMENT 'sales' "
        "TBLPROPERTIES ('tag'='old', 'obsolete'='gone')"
    )
    spark.sql(f"CREATE TABLE {alias} USING {fmt} LOCATION '{_escape(path)}'")
    spark.sql(f"ALTER TABLE {alias} SET TBLPROPERTIES ('tag'='new', 'extra'='added', 'password'='private')")
    spark.sql(f"ALTER TABLE {alias} UNSET TBLPROPERTIES ('obsolete', 'comment')")
    ddl = spark.sql(f"SHOW CREATE TABLE {table}").first().createtab_stmt
    assert "OPTIONS (\n  'compression' = 'snappy')" in ddl
    assert "COMMENT" not in ddl
    assert ddl.split("TBLPROPERTIES (")[1] == (
        "\n  'extra' = 'added',\n  'password' = '*********(redacted)',\n  'tag' = 'new')\n"
    )


@pytest.mark.parametrize(
    ("fmt", "key", "value"), [("delta", "delta.minWriterVersion", "3"), ("iceberg", "format-version", "1")]
)
def test_show_create_preserves_explicit_format_version(spark, managed_db, fmt, key, value):
    table = f"{managed_db}.versioned"
    spark.sql(f"CREATE TABLE {table} (id INT) USING {fmt} TBLPROPERTIES ('{key}'='{value}')")
    ddl = spark.sql(f"SHOW CREATE TABLE {table}").first().createtab_stmt
    assert f"'{key}' = '{value}'" in ddl


@pytest.mark.parametrize("mapping", ["none", "name"])
def test_show_create_replays_delta_clustering(spark, managed_db, mapping):
    source = f"{managed_db}.cluster_source"
    properties = "TBLPROPERTIES ('delta.columnMapping.mode'='name')" if mapping == "name" else ""
    spark.sql(
        f"CREATE TABLE {source} (id INT, payload STRUCT<`x.y`: INT, v: STRING>, `a``b` STRING) "
        f"USING delta CLUSTER BY (payload.`x.y`, id) {properties}"
    )

    def check_replay(target, clause, columns):
        ddl = spark.sql(f"SHOW CREATE TABLE {source}").first().createtab_stmt
        assert [line for line in ddl.splitlines() if line.startswith("CLUSTER BY")] == [clause]
        spark.sql(ddl.replace("`cluster_source`", f"`{target}`", 1))
        detail = spark.sql(f"DESCRIBE DETAIL {managed_db}.{target}").first()
        assert detail.clusteringColumns == columns
        assert {"clustering", "domainMetadata"} <= set(detail.tableFeatures)

    check_replay("initial", "CLUSTER BY (`payload`.`x.y`, `id`)", ["payload.`x.y`", "id"])
    spark.sql(f"CREATE TABLE {managed_db}.like_copy LIKE {source}")
    copy = spark.sql(f"DESCRIBE DETAIL {managed_db}.like_copy").first()
    assert copy.clusteringColumns == []
    assert "clustering" in copy.tableFeatures

    spark.sql(f"ALTER TABLE {source} CLUSTER BY (`a``b`, payload.v)")
    check_replay("changed", "CLUSTER BY (`a``b`, `payload`.`v`)", ["`a``b`", "payload.v"])
    spark.sql(f"ALTER TABLE {source} CLUSTER BY NONE")
    check_replay("disabled", "CLUSTER BY NONE", [])


def test_show_create_table_preserves_identity(spark, managed_db):
    table = f"{managed_db}.identity_src"
    identity = "GENERATED BY DEFAULT AS IDENTITY (START WITH 10 INCREMENT BY 3)"
    spark.sql(f"CREATE TABLE {table} (id BIGINT {identity}, value INT) USING delta")
    ddl = spark.sql(f"SHOW CREATE TABLE {table}").first().createtab_stmt
    assert identity in ddl
    spark.sql(ddl.replace("`identity_src`", "`identity_copy`"))
    spark.sql(f"INSERT INTO {managed_db}.identity_copy (value) VALUES (1)")
    assert spark.table(f"{managed_db}.identity_copy").collect() == [(10, 1)]


@pytest.mark.parametrize(("key", "extra"), [("path", ""), ("PaTh", ", compression 'gzip'")])
def test_show_create_uses_catalog_location_once(spark, managed_db, tmp_path, key, extra):
    table = f"{managed_db}.located"
    replay = f"{managed_db}.replayed"
    path = tmp_path / "outside"
    spark.sql(f"CREATE TABLE {table} (id INT) USING parquet OPTIONS ({key} '{_escape(path)}'{extra})")
    spark.sql(f"INSERT INTO {table} VALUES (7)")
    metadata = spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()
    location = next(row.data_type for row in metadata if row.col_name == "Location")
    ddl = spark.sql(f"SHOW CREATE TABLE {table}").first().createtab_stmt
    assert ddl.count("LOCATION '") == 1
    assert f"LOCATION '{location}'" in ddl
    assert "'path'" not in ddl.lower()
    if extra:
        assert "'compression' = 'gzip'" in ddl
    else:
        assert "OPTIONS" not in ddl
    spark.sql(re.sub(r"CREATE TABLE [^\n(]+", f"CREATE TABLE {replay}", ddl, count=1))
    assert spark.table(replay).collect() == [(7,)]


def test_show_create_table_redacts_options_and_properties(spark, managed_db):
    table = f"{managed_db}.masked"
    setting = "spark.sql.redaction.options.regex"
    previous = spark.conf.get(setting)
    try:
        spark.conf.set(setting, "^maskme$")
        spark.sql(
            f"CREATE TABLE {table} (id INT) USING parquet "
            "OPTIONS ('maskme' = 'private-option', 'compression' = 'snappy') "
            "TBLPROPERTIES ('password' = 'private-prop', 'owner.team' = 'analytics')"
        )
        ddl = spark.sql(f"SHOW CREATE TABLE {table}").first().createtab_stmt
        assert "'maskme' = '*********(redacted)'" in ddl
        assert "'password' = '*********(redacted)'" in ddl
        assert "'compression' = 'snappy'" in ddl
        assert "'owner.team' = 'analytics'" in ddl
        assert "private-option" not in ddl
        assert "private-prop" not in ddl
    finally:
        spark.conf.set(setting, previous)


def test_show_create_table_view_and_temp_view(spark):
    base = "ddl_show_create_view_base"
    view = "ddl_show_create_view"
    temp_view = "ddl_show_create_temp_view"
    try:
        spark.sql(f"DROP VIEW IF EXISTS {view}")
        spark.sql(f"DROP VIEW IF EXISTS {temp_view}")
        spark.sql(f"DROP TABLE IF EXISTS {base}")

        spark.sql(f"CREATE TABLE {base} (id INT, name STRING) USING parquet")
        spark.sql(f"CREATE VIEW {view} COMMENT 'sample view' AS SELECT id, name FROM {base}")
        spark.sql(f"CREATE TEMP VIEW {temp_view} AS SELECT id FROM {base}")

        ddl = spark.sql(f"SHOW CREATE TABLE {view}").collect()[0]["createtab_stmt"]
        assert ddl.startswith("CREATE VIEW ")
        assert f"`{view}`" in ddl
        assert "COMMENT 'sample view'" in ddl
        assert re.search(rf"AS SELECT id\s*,\s*name FROM {base}", ddl)

        with pytest.raises(Exception, match=r"(?i)serde|not supported"):
            spark.sql(f"SHOW CREATE TABLE {view} AS SERDE").collect()

        with pytest.raises(Exception, match=r"(?i)temporary view|not supported"):
            spark.sql(f"SHOW CREATE TABLE {temp_view}").collect()
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {view}")
        spark.sql(f"DROP VIEW IF EXISTS {temp_view}")
        spark.sql(f"DROP TABLE IF EXISTS {base}")


# ---------------------------------------------------------------------------
# 3. TRUNCATE TABLE ... PARTITION (...)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("symlink", [False, True])
def test_truncate_uses_file_source_path_for_parent_segments(spark, managed_db, tmp_path, symlink):
    warehouse = tmp_path / "warehouse"
    other = tmp_path / "other"
    (other / "nested").mkdir(parents=True)
    if symlink:
        (warehouse / "nested").symlink_to(other / "nested", target_is_directory=True)
    db = f"{managed_db}_parent"
    table, unrelated = f"{db}.item", f"{managed_db}.unrelated"
    spark.sql(f"CREATE DATABASE {db} LOCATION '{_escape(warehouse / 'nested' / '..')}'")
    try:
        definition = "(id INT, p INT) USING parquet PARTITIONED BY (p)"
        spark.sql(f"CREATE TABLE {table} {definition}")
        spark.sql(f"INSERT INTO {table} VALUES (1, 1), (2, 2)")
        spark.sql(f"CREATE TABLE {unrelated} {definition} LOCATION '{_escape(other / 'item')}'")
        spark.sql(f"INSERT INTO {unrelated} VALUES (3, 1)")
        before = {p: p.read_bytes() for p in other.rglob("*.parquet")}
        assert before
        spark.sql(f"TRUNCATE TABLE {table} PARTITION (p=1)")
        assert {p: p.read_bytes() for p in other.rglob("*.parquet")} == before
        assert spark.table(unrelated).collect() == [(3, 1)]
        assert spark.table(table).collect() == [(2, 2)]
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


@pytest.mark.parametrize(("spec", "keep"), [("P='001'", {2}), ("P='a'", {1}), ("p='b', P='a'", {1, 3})])
def test_truncate_respects_case_sensitive_partition_columns(spark, managed_db, tmp_path, spec, keep):
    table = f"{managed_db}.sensitive"
    path = tmp_path / "warehouse" / "sensitive"
    setting = "spark.sql.caseSensitive"
    previous = spark.conf.get(setting)

    def files_by_id():
        return {
            row: file.read_bytes()
            for file in path.rglob("*.parquet")
            for row in pq.ParquetFile(file).read(columns=["id"])["id"].to_pylist()
        }

    try:
        spark.conf.set(setting, "true")
        if spec == "P='001'":
            spark.sql(f"CREATE TABLE {table} (id INT, p INT, P STRING) USING parquet PARTITIONED BY (P)")
            spark.sql(f"INSERT INTO {table} VALUES (1, 7, '001'), (2, 8, '1')")
            expected = {1, 2}
        else:
            spark.sql(f"CREATE TABLE {table} (id INT, p STRING, P STRING) USING parquet PARTITIONED BY (p, P)")
            spark.sql(f"INSERT INTO {table} VALUES (1, 'a', 'b'), (2, 'b', 'a'), (3, 'a', 'a')")
            expected = {1, 2, 3}
        before = files_by_id()
        assert before.keys() == expected
        spark.conf.set(setting, "false")
        with pytest.raises(Exception, match="ambiguous partition column"):
            spark.sql(f"TRUNCATE TABLE {table} PARTITION ({spec})").collect()
        assert files_by_id() == before
        spark.conf.set(setting, "true")
        spark.sql(f"TRUNCATE TABLE {table} PARTITION ({spec})")
        assert files_by_id() == {row: before[row] for row in keep}
    finally:
        spark.conf.set(setting, previous)


@pytest.mark.parametrize(
    ("data_type", "value"),
    [
        ("TIMESTAMP", "TIMESTAMP '2024-11-23 01:02:03.4'"),
        ("TIMESTAMP_NTZ", "TIMESTAMP_NTZ '2024-11-23 01:02:03.4'"),
        ("DOUBLE", "1.23E19"),
    ],
)
def test_truncate_partition_uses_writer_format(spark, managed_db, data_type, value):
    table = f"{managed_db}.typed"
    setting = "spark.sql.session.timeZone"
    previous = spark.conf.get(setting)
    try:
        spark.conf.set(setting, "Asia/Tokyo")
        spark.sql(f"CREATE TABLE {table} (id INT, p {data_type}) USING parquet PARTITIONED BY (p)")
        spark.sql(f"INSERT INTO {table} VALUES (1, {value}), (2, NULL)")
        spark.sql(f"TRUNCATE TABLE {table} PARTITION (p = {value})")
        assert spark.table(table).collect() == [(2, None)]
    finally:
        spark.conf.set(setting, previous)


@pytest.mark.parametrize(
    ("fmt", "change", "error"),
    [
        ("delta", None, "not a valid partition column"),
        ("iceberg", "DROP PARTITION FIELD p", "non-partitioned"),
        ("iceberg", "REPLACE PARTITION FIELD p WITH bucket(4, p) AS p_bucket", "only supported on identity"),
    ],
)
def test_truncate_rejects_stale_partition_spec(spark, managed_db, tmp_path, fmt, change, error):
    table = f"{managed_db}.sales"
    path = tmp_path / "warehouse" / "sales"
    spark.sql(f"CREATE TABLE {table} (id INT, p INT) USING {fmt} PARTITIONED BY (p)")
    spark.sql(f"INSERT INTO {table} VALUES (1, 1), (2, 2)")
    if fmt == "iceberg":
        alias = f"{managed_db}.alias"
        spark.sql(f"CREATE TABLE {alias} USING iceberg LOCATION '{_escape(path)}'")
        spark.sql(f"ALTER TABLE {alias} {change}")
    else:
        data = spark.createDataFrame([(1, 1), (2, 2)], "id INT, p INT")
        data.write.format(fmt).mode("overwrite").option("overwriteSchema", "true").partitionBy("id").save(str(path))
    before = {p: p.read_bytes() for p in path.rglob("*") if p.is_file()}
    assert before
    with pytest.raises(Exception, match=error):
        spark.sql(f"TRUNCATE TABLE {table} PARTITION (p=1)").collect()
    assert {p: p.read_bytes() for p in path.rglob("*") if p.is_file()} == before
    assert spark.table(table).orderBy("id").collect() == [(1, 1), (2, 2)]
    if fmt == "delta":
        spark.sql(f"TRUNCATE TABLE {table} PARTITION (id=2)")
        assert spark.table(table).collect() == [(1, 1)]


@pytest.mark.parametrize("fmt", ["parquet", "delta", "iceberg"])
@pytest.mark.parametrize("ansi", ["true", "false"])
def test_truncate_rejects_invalid_boolean_partitions(spark, managed_db, tmp_path, fmt, ansi):
    table = f"{managed_db}.flags"
    path = tmp_path / "warehouse" / "flags"
    spark.sql(f"CREATE TABLE {table} (id INT, p BOOLEAN) USING {fmt} PARTITIONED BY (p)")
    spark.sql(f"INSERT INTO {table} VALUES (11, true), (22, false), (33, NULL)")
    before = {p: p.read_bytes() for p in path.rglob("*") if p.is_file()}
    assert before
    setting = "spark.sql.ansi.enabled"
    previous = spark.conf.get(setting)
    try:
        spark.conf.set(setting, ansi)
        for value in ["on", "fals", "tru", "off"]:
            with pytest.raises(Exception, match="invalid boolean partition value"):
                spark.sql(f"TRUNCATE TABLE {table} PARTITION (p = '{value}')").collect()
        assert {p: p.read_bytes() for p in path.rglob("*") if p.is_file()} == before
        assert spark.table(table).orderBy("id").collect() == [(11, True), (22, False), (33, None)]
        spark.sql(f"TRUNCATE TABLE {table} PARTITION (p = ' YeS ')")
        assert spark.table(table).orderBy("id").collect() == [(22, False), (33, None)]
    finally:
        spark.conf.set(setting, previous)


@pytest.mark.parametrize(
    ("data_type", "value", "literal", "remaining"),
    [
        ("INT", "1", "1.5", 2),
        ("INT", "-1", " -1.9 ", 2),
        ("INT", "1", "invalid", 1),
        ("TINYINT", "1", "257", 1),
        ("SMALLINT", "1", "65537", 1),
        ("BIGINT", "1", "9223372036854775808", 1),
        ("DECIMAL(5,2)", "1.23", "1234.1", 1),
        ("DECIMAL(8,2)", "0", "0e999999999999", 1),
        ("DECIMAL(39,2)", "0", "0e999999999999", 1),
        ("DATE", "DATE '2001-02-01'", "2001-02-29", 1),
        ("TIMESTAMP_NTZ", "TIMESTAMP_NTZ '2001-02-01 00:01:03'", "2001-02-29 00:00:00", 1),
        ("TIMESTAMP", "TIMESTAMP '2001-02-01 00:01:03'", "2001-02-29 00:00:00", 1),
        ("TIME", "TIME '01:02:03'", "invalid", 1),
        ("TIME", "TIME '00:00:00.000001'", "1", 1),
        ("TIME", "TIME '00:01:00'", "00:00:60", 1),
        ("TIME(3)", "CAST(TIME '00:00:00.001' AS TIME(3))", "1", 1),
        ("TIME(0)", "CAST(TIME '00:00:01' AS TIME(0))", "1", 1),
    ],
)
def test_truncate_legacy_partition_casts(spark, managed_db, tmp_path, data_type, value, literal, remaining):
    table = f"{managed_db}.typed"
    path = tmp_path / "warehouse" / "typed"
    spark.sql(f"CREATE TABLE {table} (id INT, p {data_type}) USING parquet PARTITIONED BY (p)")
    spark.sql(f"INSERT INTO {table} VALUES (1, {value}), (2, NULL)")
    before = {p: p.read_bytes() for p in path.rglob("*.parquet")}
    assert len(before) == 2
    truncate = f"TRUNCATE TABLE {table} PARTITION (p='{literal}')"
    setting = "spark.sql.storeAssignmentPolicy"
    previous = spark.conf.get(setting)
    try:
        for policy in ["ANSI", "STRICT"]:
            spark.conf.set(setting, policy)
            with pytest.raises(
                Exception, match=r"(?i)cast|invalid timestamp|invalid decimal|(?:integer|time) partition value"
            ):
                spark.sql(truncate).collect()
            assert {p: p.read_bytes() for p in path.rglob("*.parquet")} == before

        spark.conf.set(setting, "LEGACY")
        spark.sql(truncate)
        assert spark.sql(f"SELECT id FROM {table}").collect() == [(remaining,)]
        files = list(path.rglob("*.parquet"))
        assert len(files) == 1
        assert files[0].read_bytes() == before[files[0]]
        assert pq.ParquetFile(files[0]).read()["id"].to_pylist() == [remaining]
    finally:
        spark.conf.set(setting, previous)


@pytest.mark.parametrize("policy", ["ANSI", "STRICT", "LEGACY"])
@pytest.mark.parametrize(
    ("data_type", "value", "literal"),
    [
        ("TIME", "TIME '01:02:03'", "1:2:3"),
        ("TIME", "TIME '13:02:03'", "01:02:03PM"),
        ("TIME(3)", "CAST(TIME '01:02:03' AS TIME(3))", "1:2:3"),
        ("DECIMAL(8,2)", "12.30", "\uff11\uff12.\uff13"),
        ("DECIMAL(39,2)", "12.30", "\uff11\uff12.\uff13"),
    ],
)
def test_truncate_valid_partition_literals(spark, managed_db, data_type, value, literal, policy):
    table = f"{managed_db}.typed"
    spark.sql(f"CREATE TABLE {table} (id INT, p {data_type}) USING parquet PARTITIONED BY (p)")
    spark.sql(f"INSERT INTO {table} VALUES (1, {value}), (2, NULL)")
    setting = "spark.sql.storeAssignmentPolicy"
    previous = spark.conf.get(setting)
    try:
        spark.conf.set(setting, policy)
        spark.sql(f"TRUNCATE TABLE {table} PARTITION (p='{literal}')")
        assert spark.sql(f"SELECT id FROM {table}").collect() == [(2,)]
    finally:
        spark.conf.set(setting, previous)


@pytest.mark.parametrize("policy", ["ANSI", "STRICT", "LEGACY"])
@pytest.mark.parametrize(
    ("qualifier", "literal", "other", "valid", "malformed"),
    [
        ("YEAR TO MONTH", "1-2", "1-3", "1-002", ("INTERVAL ' 1-2' YEAR TO MONTH",)),
        ("MONTH", "1", "12", "1", ("INTERVAL '1' MONTHS",)),
        ("DAY", "1", "2", "000000001", ("0000000001", "INTERVAL '1' DAYS")),
        ("HOUR", "1", "0", "0000000001", ("00000000001",)),
        ("MINUTE", "1", "2", "000000000001", ("0000000000001",)),
        ("SECOND", "1", "0.000001", "0000000000001.000000999", ("00000000000001", "1.", "1.0000000000")),
        (
            "DAY TO SECOND",
            "1 01:02:03",
            "1 01:02:04",
            "+1 1:2:3",
            ("1 001:02:03", "1 01:002:03", "1 01:02:003", "1  01:02:03", "1\t01:02:03"),
        ),
        (
            "HOUR TO MINUTE",
            "13:05",
            "13:06",
            " interval -'-13:05' HOUR TO  minute ",
            ("13:005", "INTERVAL '13:005' HOUR TO MINUTE", "INTERVAL '13:05' /*comment*/ HOUR TO MINUTE"),
        ),
    ],
)
def test_truncate_interval_partitions(spark, managed_db, tmp_path, policy, qualifier, literal, other, valid, malformed):
    table = f"{managed_db}.spans"
    path = tmp_path / "warehouse" / "spans"
    spark.sql(f"CREATE TABLE {table} (id INT, p INTERVAL {qualifier}) USING parquet PARTITIONED BY (p)")
    spark.sql(
        f"INSERT INTO {table} VALUES (1, INTERVAL '{literal}' {qualifier}), "
        f"(2, INTERVAL '{other}' {qualifier}), (3, NULL)"
    )
    before = {p: p.read_bytes() for p in path.rglob("*.parquet")}
    assert len(before) == 3
    setting = "spark.sql.storeAssignmentPolicy"
    previous = spark.conf.get(setting)
    try:
        spark.conf.set(setting, policy)
        for invalid in ["invalid", "%31" + literal[1:], *malformed]:
            with pytest.raises(Exception, match=r"(?i)interval|duration"):
                spark.sql(f"TRUNCATE TABLE {table} PARTITION (p='{escape_sql_string_literal(invalid)}')").collect()
            assert {p: p.read_bytes() for p in path.rglob("*.parquet")} == before
        assert spark.sql(f"SELECT id FROM {table} ORDER BY id").collect() == [(1,), (2,), (3,)]
        spark.sql(f"TRUNCATE TABLE {table} PARTITION (p='{escape_sql_string_literal(valid)}')")
        assert spark.sql(f"SELECT id FROM {table} ORDER BY id").collect() == [(2,), (3,)]
        files = list(path.rglob("*.parquet"))
        assert len(files) == 2
        assert all(p.read_bytes() == before[p] for p in files)
        assert sorted(pq.ParquetFile(p).read()["id"][0].as_py() for p in files) == [2, 3]
    finally:
        spark.conf.set(setting, previous)


@pytest.mark.parametrize("fmt", ["parquet", "delta", "iceberg"])
def test_truncate_legacy_assignment_policy(spark, managed_db, fmt):
    table = f"{managed_db}.typed"
    spark.sql(f"CREATE TABLE {table} (id INT, p INT) USING {fmt} PARTITIONED BY (p)")
    spark.sql(f"INSERT INTO {table} VALUES (11, 1), (22, 2), (33, NULL)")
    setting = "spark.sql.storeAssignmentPolicy"
    previous = spark.conf.get(setting)
    try:
        spark.conf.set(setting, "LEGACY")
        with pytest.raises(Exception, match=r"(?i)cast"):
            spark.sql(f"TRUNCATE TABLE {table} PARTITION (p='__HIVE_DEFAULT_PARTITION__')").collect()
        assert spark.table(table).orderBy("id").collect() == [(11, 1), (22, 2), (33, None)]
        spark.sql(f"TRUNCATE TABLE {table} PARTITION (p='1.5')")
        assert spark.table(table).orderBy("id").collect() == [(22, 2), (33, None)]
        spark.sql(f"TRUNCATE TABLE {table} PARTITION (p='invalid')")
        assert spark.table(table).collect() == [(22, 2)]
    finally:
        spark.conf.set(setting, previous)


def test_static_boolean_partition_assignment_policy(spark, managed_db):
    table = f"{managed_db}.flags"
    spark.sql(f"CREATE TABLE {table} (id INT, p BOOLEAN) USING parquet PARTITIONED BY (p)")
    spark.sql(f"INSERT INTO {table} PARTITION (p='no') SELECT 1")
    setting = "spark.sql.storeAssignmentPolicy"
    previous = spark.conf.get(setting)
    try:
        for policy in ["ANSI", "STRICT"]:
            spark.conf.set(setting, policy)
            with pytest.raises(Exception, match="invalid boolean partition value"):
                spark.sql(f"INSERT OVERWRITE {table} PARTITION (p='fals') SELECT 2")
            assert spark.table(table).collect() == [(1, False)]
        spark.conf.set(setting, "LEGACY")
        spark.sql(f"INSERT INTO {table} PARTITION (p='fals') SELECT 3")
        assert spark.table(table).orderBy("id").collect() == [(1, False), (3, None)]
        spark.sql(f"TRUNCATE TABLE {table} PARTITION (p='on')")
        assert spark.table(table).collect() == [(1, False)]
    finally:
        spark.conf.set(setting, previous)


@pytest.mark.parametrize(("data_type", "literal"), [("DOUBLE", "1D"), ("FLOAT", "0x1p0")])
def test_truncate_partition_accepts_java_float_literals(spark, managed_db, data_type, literal):
    table = f"{managed_db}.typed"
    spark.sql(f"CREATE TABLE {table} (id INT, p {data_type}) USING parquet PARTITIONED BY (p)")
    spark.sql(f"INSERT INTO {table} VALUES (1, 1), (2, NULL)")
    spark.sql(f"TRUNCATE TABLE {table} PARTITION (p = '{literal}')")
    assert spark.table(table).collect() == [(2, None)]


def test_truncate_partition_rejects_empty_value(spark, managed_db):
    table = f"{managed_db}.empty_value"
    spark.sql(f"CREATE TABLE {table} (id INT, p STRING) USING parquet PARTITIONED BY (p)")
    spark.sql(f"INSERT INTO {table} VALUES (1, NULL)")
    with pytest.raises(Exception, match="empty string"):
        spark.sql(f"TRUNCATE TABLE {table} PARTITION (p = '')").collect()
    assert spark.table(table).collect() == [(1, None)]


def test_truncate_partition_distinguishes_escaped_values_from_null(spark, managed_db, tmp_path):
    table = f"{managed_db}.escaped"
    root = tmp_path / "warehouse" / "escaped"
    spark.sql(f"CREATE TABLE {table} (id INT, p STRING) USING parquet PARTITIONED BY (p)")
    spark.sql(f"INSERT INTO {table} VALUES (1, NULL), (2, 'literal'), (3, 'a/b'), (4, 'a%2Fb')")
    # A percent-encoded marker denotes a literal string. Only the raw marker represents NULL.
    (root / "p=literal").rename(root / "p=%5F_HIVE_DEFAULT_PARTITION__")
    assert spark.table(table).orderBy("id").collect() == [
        (1, None),
        (2, "__HIVE_DEFAULT_PARTITION__"),
        (3, "a/b"),
        (4, "a%2Fb"),
    ]
    spark.sql(f"TRUNCATE TABLE {table} PARTITION (p = '__HIVE_DEFAULT_PARTITION__')")
    spark.sql(f"TRUNCATE TABLE {table} PARTITION (p = 'a%2Fb')")
    assert spark.table(table).orderBy("id").collect() == [(1, None), (3, "a/b")]
    spark.sql(f"TRUNCATE TABLE {table} PARTITION (p = NULL)")
    assert spark.table(table).collect() == [(3, "a/b")]


@pytest.mark.parametrize("symlink", ["", "p=1"])
def test_truncate_partition_rejects_symlink_ancestors_before_deletion(spark, managed_db, tmp_path, symlink):
    table = f"{managed_db}.links"
    root = tmp_path / "warehouse" / "links"
    spark.sql(f"CREATE TABLE {table} (id INT, p INT, q INT) USING parquet PARTITIONED BY (p, q)")
    spark.sql(f"INSERT INTO {table} VALUES (1, 1, 1), (2, 2, 1)")
    link = root / symlink
    target = tmp_path / "elsewhere"
    link.rename(target)
    link.symlink_to(target, target_is_directory=True)
    before = {p: p.read_bytes() for p in target.rglob("*.parquet")}
    assert before
    with pytest.raises(Exception, match="cannot follow a symlink"):
        spark.sql(f"TRUNCATE TABLE {table} PARTITION (q = 1)").collect()
    assert {p: p.read_bytes() for p in target.rglob("*.parquet")} == before
    assert spark.table(table).orderBy("id").collect() == [(1, 1, 1), (2, 2, 1)]
    if symlink:
        spark.sql(f"TRUNCATE TABLE {table} PARTITION (p = 2, q = 1)")
        assert spark.table(table).collect() == [(1, 1, 1)]


@pytest.mark.parametrize("fmt", ["parquet", "delta", "iceberg"])
def test_truncate_table_partition_full_and_partial(spark, managed_db, fmt):
    tbl = f"{managed_db}.ddl_trunc_part_{fmt}"
    try:
        spark.sql(f"DROP TABLE IF EXISTS {tbl}")
        spark.sql(
            f"""
            CREATE TABLE {tbl} (
                id INT,
                year INT,
                month INT
            ) USING {fmt}
            PARTITIONED BY (year, month)
            """
        )
        spark.sql(
            f"""
            INSERT INTO {tbl} VALUES
                (1, 2024, 1),
                (2, 2024, 2),
                (3, 2025, 1),
                (4, 2025, 2)
            """
        )

        # Full partition spec: remove only (2024, 1).
        spark.sql(f"TRUNCATE TABLE {tbl} PARTITION (year = 2024, month = 1)").collect()
        remaining = sorted((r.id, r.year, r.month) for r in spark.table(tbl).collect())
        assert remaining == [(2, 2024, 2), (3, 2025, 1), (4, 2025, 2)]

        # Partial partition spec: remove all remaining 2024 partitions.
        spark.sql(f"TRUNCATE TABLE {tbl} PARTITION (year = 2024)").collect()
        remaining = sorted((r.id, r.year, r.month) for r in spark.table(tbl).collect())
        assert remaining == [(3, 2025, 1), (4, 2025, 2)]

        # Only fully specified file partitions must exist (Spark SPARK-34418).
        if fmt == "parquet":
            with pytest.raises(Exception, match="PARTITIONS_NOT_FOUND"):
                spark.sql(f"TRUNCATE TABLE {tbl} PARTITION (year = 2025, month = 9)").collect()

        # A missing partial partition is a no-op.
        spark.sql(f"TRUNCATE TABLE {tbl} PARTITION (year = 1999)").collect()
        remaining = sorted((r.id, r.year, r.month) for r in spark.table(tbl).collect())
        assert remaining == [(3, 2025, 1), (4, 2025, 2)]

        # Verify Delta / Iceberg transaction logs recorded new commits/metadata on partition truncation.
        if fmt == "delta":
            desc = {r.col_name: r.data_type for r in spark.sql(f"DESCRIBE EXTENDED {tbl}").collect()}
            tbl_dir = Path(desc["Location"].removeprefix("file://"))
            commits = sorted((tbl_dir / "_delta_log").glob("[0-9]" * 20 + ".json"))
            assert len(commits) >= 4
        elif fmt == "iceberg":
            desc = {r.col_name: r.data_type for r in spark.sql(f"DESCRIBE EXTENDED {tbl}").collect()}
            tbl_dir = Path(desc["Location"].removeprefix("file://"))
            meta_files = sorted((tbl_dir / "metadata").glob("*.metadata.json"))
            assert len(meta_files) >= 4
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {tbl}")


@pytest.mark.parametrize("fmt", ["parquet", "delta", "iceberg"])
def test_truncate_table_partition_errors(spark, managed_db, fmt):
    unpart = f"{managed_db}.ddl_trunc_unpart_{fmt}"
    part = f"{managed_db}.ddl_trunc_part_err_{fmt}"
    try:
        spark.sql(f"DROP TABLE IF EXISTS {unpart}")
        spark.sql(f"DROP TABLE IF EXISTS {part}")

        spark.sql(f"CREATE TABLE {unpart} (id INT, p INT) USING {fmt}")
        spark.sql(f"INSERT INTO {unpart} VALUES (1, 1)")
        with pytest.raises(Exception, match=r"(?i)not.*partitioned|non-partitioned"):
            spark.sql(f"TRUNCATE TABLE {unpart} PARTITION (p = 1)").collect()

        spark.sql(f"CREATE TABLE {part} (id INT, p INT) USING {fmt} PARTITIONED BY (p)")
        spark.sql(f"INSERT INTO {part} VALUES (1, 1)")
        with pytest.raises(Exception, match=r"(?i)not a valid partition column"):
            spark.sql(f"TRUNCATE TABLE {part} PARTITION (id = 1)").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {unpart}")
        spark.sql(f"DROP TABLE IF EXISTS {part}")


def test_truncate_table_partition_rejects_external_parquet(spark, tmp_path):
    ext = "ddl_trunc_part_ext_parquet"
    ext_path = tmp_path / "trunc_part_ext"
    try:
        spark.sql(f"DROP TABLE IF EXISTS {ext}")
        spark.sql(
            f"""
            CREATE TABLE {ext} (id INT, p INT)
            USING parquet
            PARTITIONED BY (p)
            LOCATION '{_escape(ext_path)}'
            """
        )
        spark.sql(f"INSERT INTO {ext} VALUES (1, 1), (2, 2)")
        with pytest.raises(Exception, match=r"CANNOT_TRUNCATE_EXTERNAL_TABLE"):
            spark.sql(f"TRUNCATE TABLE {ext} PARTITION (p = 1)").collect()
        assert sorted(r.id for r in spark.table(ext).collect()) == [1, 2]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {ext}")


# ---------------------------------------------------------------------------
# 4. DROP TABLE ... PURGE
# ---------------------------------------------------------------------------


@pytest.fixture
def shadowed_table(spark, managed_db):
    previous = spark.catalog.currentDatabase()
    name = "ddl_shadow"
    spark.sql(f"USE {managed_db}")
    try:
        spark.sql(f"CREATE TABLE {name} (id INT, p INT) USING parquet PARTITIONED BY (p)")
        spark.sql(f"INSERT INTO {name} VALUES (1, 2)")
        spark.sql(f"CREATE TEMPORARY VIEW {name} AS SELECT 9 AS from_view")
        yield name
    finally:
        spark.catalog.dropTempView(name)
        spark.sql(f"USE {previous}")


def test_table_ddl_resolves_shadowing_temp_view(spark, managed_db, shadowed_table):
    spark.sql(f"CREATE TABLE view_copy LIKE {shadowed_table}")
    assert spark.table("view_copy").schema.fieldNames() == ["from_view"]
    with pytest.raises(Exception, match=r"(?i)temporary view"):
        spark.sql(f"SHOW CREATE TABLE {shadowed_table}").collect()
    with pytest.raises(Exception, match="EXPECT_TABLE_NOT_VIEW"):
        spark.sql(f"TRUNCATE TABLE {shadowed_table} PARTITION (p=2)").collect()
    assert spark.table(f"{managed_db}.{shadowed_table}").collect() == [(1, 2)]


@pytest.mark.parametrize("purge", [False, True])
@pytest.mark.parametrize("if_exists", [False, True])
def test_drop_table_resolves_shadowing_temp_view(spark, managed_db, shadowed_table, tmp_path, purge, if_exists):
    path = tmp_path / "warehouse" / shadowed_table
    files = {file: file.read_bytes() for file in path.rglob("*.parquet")}
    assert files
    drop = "DROP TABLE IF EXISTS" if if_exists else "DROP TABLE"
    suffix = " PURGE" if purge else ""
    spark.sql(f"{drop} {shadowed_table}{suffix}")
    assert spark.table(shadowed_table).collect() == [(1, 2)]
    assert {file: file.read_bytes() for file in path.rglob("*.parquet")} == files

    spark.sql(f"CREATE TEMPORARY VIEW {shadowed_table} AS SELECT 9 AS from_view")
    spark.sql(f"{drop} {managed_db}.{shadowed_table}{suffix}")
    assert spark.table(shadowed_table).collect() == [(9,)]
    assert not spark.catalog.tableExists(f"{managed_db}.{shadowed_table}")
    if purge:
        assert not path.exists()


@pytest.mark.parametrize("purge", [False, True])
@pytest.mark.parametrize(("sensitive", "qualified"), [(False, False), (False, True), (True, False), (True, True)])
def test_table_ddl_resolves_mixed_case_temp_view(spark, managed_db, tmp_path, sensitive, qualified, purge):
    setting = "spark.sql.caseSensitive"
    previous = spark.conf.get(setting)
    database = spark.catalog.currentDatabase()
    table = f"{managed_db}.sales"
    path = tmp_path / "warehouse" / "sales"
    target = table if qualified else "sales"
    try:
        spark.conf.set(setting, str(sensitive).lower())
        spark.sql(f"USE {managed_db}")
        spark.sql(f"CREATE TABLE {table} (id INT, p INT) USING parquet PARTITIONED BY (p)")
        spark.sql(f"INSERT INTO {table} VALUES (1, 2)")
        files = {p: p.read_bytes() for p in path.rglob("*.parquet")}
        assert files
        spark.sql("CREATE TEMPORARY VIEW Sales AS SELECT 9 AS from_view")
        spark.sql(f"CREATE TABLE view_copy LIKE {target}")
        shadowed = not sensitive and not qualified
        if shadowed:
            assert spark.table("view_copy").columns == ["from_view"]
            with pytest.raises(Exception, match="temporary view"):
                spark.sql(f"SHOW CREATE TABLE {target}").collect()
            with pytest.raises(Exception, match="EXPECT_TABLE_NOT_VIEW"):
                spark.sql(f"TRUNCATE TABLE {target} PARTITION (p=2)").collect()
        else:
            assert spark.table("view_copy").columns == ["id", "p"]
            assert "PARTITIONED BY" in spark.sql(f"SHOW CREATE TABLE {target}").first().createtab_stmt
        suffix = " PURGE" if purge else ""
        spark.sql(f"DROP TABLE {target}{suffix}")
        if shadowed:
            assert spark.table(table).collect() == [(1, 2)]
            assert {p: p.read_bytes() for p in path.rglob("*.parquet")} == files
            assert not any(
                row.isTemporary and row.tableName.lower() == "sales" for row in spark.sql("SHOW TABLES").collect()
            )
        else:
            assert spark.table("Sales").collect() == [(9,)]
            assert not spark.catalog.tableExists(table)
            if purge:
                assert not path.exists()
    finally:
        spark.sql("DROP VIEW IF EXISTS Sales")
        spark.sql(f"USE {database}")
        spark.conf.set(setting, previous)


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_mixed_case_temp_view_protects_lakehouse_table(spark, managed_db, tmp_path, fmt):
    database = spark.catalog.currentDatabase()
    path = tmp_path / "warehouse" / "sales"
    try:
        spark.sql(f"USE {managed_db}")
        spark.sql(f"CREATE TABLE sales (id INT, p INT) USING {fmt} PARTITIONED BY (p)")
        spark.sql("INSERT INTO sales VALUES (1, 2)")
        spark.sql("CREATE TEMPORARY VIEW Sales AS SELECT 9 AS from_view")
        files = {p: p.read_bytes() for p in path.rglob("*") if p.is_file()}
        assert files
        with pytest.raises(Exception, match="EXPECT_TABLE_NOT_VIEW"):
            spark.sql("TRUNCATE TABLE sales PARTITION (p=2)").collect()
        spark.sql("DROP TABLE IF EXISTS sales PURGE")
        assert spark.table(f"{managed_db}.sales").collect() == [(1, 2)]
        assert {p: p.read_bytes() for p in path.rglob("*") if p.is_file()} == files
    finally:
        spark.sql("DROP VIEW IF EXISTS Sales")
        spark.sql(f"USE {database}")


@pytest.mark.parametrize("sensitive", [False, True])
def test_table_ddl_resolves_global_temp_view_case(spark, managed_db, sensitive):
    setting = "spark.sql.caseSensitive"
    previous = spark.conf.get(setting)
    name = f"{managed_db}_Sales"
    target = f"GLOBAL_TEMP.{name if sensitive else name.lower()}"
    try:
        spark.conf.set(setting, str(sensitive).lower())
        spark.sql(f"CREATE GLOBAL TEMPORARY VIEW {name} AS SELECT 9 AS from_view")
        if sensitive:
            with pytest.raises(Exception, match="not found"):
                spark.sql(f"DROP TABLE global_temp.{name.lower()} PURGE").collect()
        else:
            spark.sql(f"CREATE TABLE {managed_db}.copy LIKE {target}")
            assert spark.table(f"{managed_db}.copy").columns == ["from_view"]
        with pytest.raises(Exception, match="temporary view"):
            spark.sql(f"SHOW CREATE TABLE {target}").collect()
        with pytest.raises(Exception, match="EXPECT_TABLE_NOT_VIEW"):
            spark.sql(f"TRUNCATE TABLE {target} PARTITION (from_view=9)").collect()
        spark.sql(f"DROP TABLE {target} PURGE")
        assert not spark.catalog.tableExists(f"global_temp.{name}")
    finally:
        spark.catalog.dropGlobalTempView(name)
        spark.conf.set(setting, previous)


@pytest.mark.parametrize("scope", ["TEMPORARY", "GLOBAL TEMPORARY"])
@pytest.mark.parametrize("if_exists", [False, True])
def test_drop_table_purge_temp_view_only(spark, managed_db, scope, if_exists):
    name = f"{managed_db}_view"
    table = f"global_temp.{name}" if scope == "GLOBAL TEMPORARY" else name
    drop = "DROP TABLE IF EXISTS" if if_exists else "DROP TABLE"
    spark.sql(f"CREATE {scope} VIEW {name} AS SELECT 9 AS id")
    try:
        spark.sql(f"{drop} {table} PURGE")
        assert not spark.catalog.tableExists(table)
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {table}")


def test_migrate_cannot_claim_another_physical_directory(spark, tmp_path):
    root = tmp_path / "my warehouse"
    other = tmp_path / "my%20warehouse" / "t"
    other.mkdir(parents=True)
    existing = other / "existing.parquet"
    pq.write_table(pa.table({"id": [73]}), existing)
    before = existing.read_bytes()
    spark.sql(f"CREATE DATABASE migration LOCATION '{_escape(root)}'")
    try:
        spark.sql("CREATE TABLE migration.t (id INT) USING parquet")
        spark.sql("INSERT INTO migration.t VALUES (42)")
        with pytest.raises(Exception, match="physical location"):
            spark.sql("CALL system.migrate('migration.t', drop_backup => true)").collect()
        assert spark.table("migration.t").collect() == [(42,)]
        spark.sql("DROP TABLE migration.t PURGE")
        assert existing.read_bytes() == before
    finally:
        spark.sql("DROP DATABASE migration CASCADE")


@pytest.mark.parametrize("as_select", [False, True])
@pytest.mark.parametrize(("source", "target"), [("iceberg", "parquet"), ("parquet", "iceberg")])
def test_replace_cannot_claim_another_physical_directory(spark, tmp_path, source, target, as_select):
    root = tmp_path / "my warehouse"
    other = (root if target == "parquet" else tmp_path / "my%20warehouse") / "t"
    other.mkdir(parents=True)
    existing = other / "existing.parquet"
    pq.write_table(pa.table({"id": [42]}), existing)
    before = existing.read_bytes()
    spark.sql(f"CREATE DATABASE formats LOCATION '{_escape(root)}'")
    try:
        spark.sql(f"CREATE TABLE formats.t (id INT) USING {source}")
        spark.sql("INSERT INTO formats.t VALUES (1)")
        spark.sql(f"CREATE TABLE IF NOT EXISTS formats.t (id INT) USING {target}")
        definition = f"USING {target} AS SELECT 9 AS id" if as_select else f"(id INT) USING {target}"
        with pytest.raises(Exception, match="physical location"):
            spark.sql(f"CREATE OR REPLACE TABLE formats.t {definition}")
        assert spark.table("formats.t").collect() == [(1,)]
        spark.sql("DROP TABLE formats.t PURGE")
        assert existing.read_bytes() == before
    finally:
        spark.sql("DROP DATABASE formats CASCADE")


@pytest.mark.parametrize("fmt", ["parquet", "delta", "iceberg"])
@pytest.mark.parametrize("writer", ["sql", "v1", "v2"])
def test_replace_preserves_external_table_ownership(spark, managed_db, tmp_path, fmt, writer):
    table = f"{managed_db}.external_table"
    path = tmp_path / "source"
    spark.sql(f"CREATE TABLE {table} (id INT) USING {fmt} LOCATION '{_escape(path)}'")
    spark.sql(f"INSERT INTO {table} VALUES (5)")
    if writer == "sql":
        spark.sql(f"CREATE OR REPLACE TABLE {table} USING {fmt} AS SELECT 9 AS id")
    elif writer == "v1":
        spark.sql("SELECT 9 AS id").write.mode("overwrite").format(fmt).saveAsTable(table)
    else:
        spark.sql("SELECT 9 AS id").writeTo(table).using(fmt).createOrReplace()
    assert spark.table(table).collect() == [(9,)]
    desc = {r.col_name: r.data_type for r in spark.sql(f"DESCRIBE EXTENDED {table}").collect()}
    assert desc["Type"] == "EXTERNAL"
    files = {p: p.read_bytes() for p in path.rglob("*") if p.is_file()}
    assert files
    purge = " PURGE" if fmt == "iceberg" else ""
    spark.sql(f"DROP TABLE {table}{purge}")
    assert not spark.catalog.tableExists(table)
    assert {p: p.read_bytes() for p in files} == files


@pytest.mark.parametrize("fmt", ["parquet", "delta", "iceberg"])
def test_drop_table_purge_managed_and_external(spark, managed_db, tmp_path, fmt):
    managed = f"{managed_db}.ddl_drop_purge_managed_{fmt}"
    external = f"{managed_db}.ddl_drop_purge_external_{fmt}"
    ext_path = tmp_path / f"drop_purge_ext_{fmt}"
    try:
        spark.sql(f"DROP TABLE IF EXISTS {managed}")
        spark.sql(f"DROP TABLE IF EXISTS {external}")

        # Managed table: PURGE deletes both catalog entry and underlying directory.
        spark.sql(f"CREATE TABLE {managed} (id INT) USING {fmt}")
        spark.sql(f"INSERT INTO {managed} VALUES (1), (2)")
        desc = {r.col_name: r.data_type for r in spark.sql(f"DESCRIBE EXTENDED {managed}").collect()}
        managed_loc = desc.get("Location")
        assert managed_loc
        managed_dir = Path(managed_loc.removeprefix("file://"))
        assert managed_dir.exists()

        spark.sql(f"DROP TABLE {managed} PURGE").collect()
        assert not spark.catalog.tableExists(managed)
        assert not managed_dir.exists()

        # External table: PURGE removes metadata only and preserves external data.
        spark.sql(f"CREATE TABLE {external} (id INT) USING {fmt} LOCATION '{_escape(ext_path)}'")
        spark.sql(f"INSERT INTO {external} VALUES (10)")
        assert ext_path.exists()

        spark.sql(f"DROP TABLE {external} PURGE").collect()
        assert not spark.catalog.tableExists(external)
        assert ext_path.exists()

        # IF EXISTS + PURGE on missing table succeeds.
        spark.sql(f"DROP TABLE IF EXISTS {managed} PURGE").collect()

        # Without IF EXISTS on missing table raises error.
        with pytest.raises(Exception, match=r"(?i)not found|does not exist"):
            spark.sql(f"DROP TABLE {managed} PURGE").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {managed}")
        spark.sql(f"DROP TABLE IF EXISTS {external}")


@pytest.mark.parametrize("scope", ["catalog", "session", "memory_store"])
@pytest.mark.parametrize("external", [False, True])
def test_drop_checks_other_memory_catalogs(tmp_path, scope, external):
    catalogs = '[{name="a", type="memory", initial_database=["default"]}, {name="b", type="memory", initial_database=["default"]}]'
    env = {"SAIL_CATALOG__LIST": catalogs, "SAIL_CATALOG__DEFAULT_CATALOG": "a"}
    if scope == "memory_store":
        env["SAIL_MODE"] = "local"
    with spark_connect_server(envs=env) as server, spark_session_factory(server.remote) as sessions:
        first = sessions.create()
        second = sessions.create() if scope == "session" else first
        warehouse = "memory:///shared" if scope == "memory_store" else _escape(tmp_path / "shared")
        other = "a" if scope == "session" else "b"
        first.sql(f"CREATE DATABASE a.db LOCATION '{warehouse}'")
        first.sql("CREATE TABLE a.db.t (id INT) USING parquet")
        second.sql(f"CREATE DATABASE {other}.db LOCATION '{warehouse}'")
        location = f" LOCATION '{warehouse}/t'" if external else ""
        second.sql(f"CREATE TABLE {other}.db.t (id INT) USING parquet{location}")
        second.sql(f"INSERT INTO {other}.db.t VALUES (99)")
        assert second.table(f"{other}.db.t").collect() == [(99,)]
        if not external:
            assert first.table("a.db.t").collect() == []
        first.sql("DROP TABLE a.db.t")
        assert second.table(f"{other}.db.t").collect() == [(99,)]


@pytest.mark.parametrize("suffix", ["dir space", "中文", "dir%20space"])
def test_drop_with_iceberg_sibling_preserves_literal_object_keys(spark, managed_db, tmp_path, suffix):
    table = f"{managed_db}.ordinary"
    sibling = f"{managed_db}.ice"
    spark.sql(f"CREATE TABLE {table} (id INT) USING parquet")
    spark.sql(f"INSERT INTO {table} VALUES (2)")
    spark.sql(f"CREATE TABLE {sibling} (id INT) USING iceberg LOCATION '{_escape(tmp_path / suffix)}'")
    spark.sql(f"INSERT INTO {sibling} VALUES (1)")
    spark.sql(f"DROP TABLE {table}")
    assert not (tmp_path / "warehouse" / "ordinary").exists()
    assert spark.table(sibling).collect() == [(1,)]


@pytest.mark.parametrize("memory_store", [False, True])
@pytest.mark.parametrize("directory", ["archive", "altered", "other_store"])
def test_drop_with_iceberg_snapshot_manifest_directory(tmp_path, memory_store, directory):
    # Snapshot imports keep the JSON in metadata/ even when the Avro
    # manifests are written elsewhere. memory:// is local to the runtime.
    with spark_connect_server(envs={"SAIL_MODE": "local"}) as server, spark_session_factory(server.remote) as sessions:
        spark = sessions.create()
        root = "memory:///warehouse" if memory_store else _escape(tmp_path / "warehouse")
        spark.sql(f"CREATE DATABASE db LOCATION '{root}'")
        for table in ["source", "other"]:
            spark.sql(f"CREATE TABLE db.{table} (id INT) USING parquet")
            spark.sql(f"INSERT INTO db.{table} VALUES (5)")
        path = "archive"
        if directory == "other_store":
            path = (tmp_path / "stats").as_uri() if memory_store else "memory:///stats"
        spark.sql(f"CALL system.snapshot('db.source', 'db.snap', properties => map('write.metadata.path', '{path}'))")
        if directory == "altered":
            spark.sql("ALTER TABLE db.snap SET TBLPROPERTIES ('write.metadata.path'='future')")
        spark.sql("DROP TABLE db.other")
        assert not spark.catalog.tableExists("db.other")
        spark.sql("CREATE TABLE db.other (id INT) USING parquet")
        assert spark.table("db.other").collect() == []
        spark.sql("DROP TABLE db.source")
        assert not spark.catalog.tableExists("db.source")
        assert spark.table("db.snap").collect() == [(5,)]


@pytest.mark.parametrize(
    "suffix",
    ["#2026", "?2026", pytest.param(r"\2026", marks=pytest.mark.skipif(os.name != "posix", reason="POSIX file name"))],
)
def test_drop_with_literal_iceberg_snapshot_source(spark, managed_db, tmp_path, suffix):
    database = f"{managed_db}_source"
    source = f"{database}.src"
    snapshot = f"{managed_db}.snap"
    other = f"{managed_db}.other"
    path = tmp_path / f"source{suffix}"
    spark.sql(f"CREATE DATABASE {database} LOCATION '{_escape(path)}'")
    try:
        spark.sql(f"CREATE TABLE {source} (id INT) USING parquet")
        spark.sql(f"INSERT INTO {source} VALUES (101)")
        spark.sql(f"CALL system.snapshot('{source}', '{snapshot}')")
        spark.sql(f"CREATE TABLE {other} (id INT) USING parquet")
        spark.sql(f"INSERT INTO {other} VALUES (301)")
        spark.sql(f"DROP TABLE {other}")
        assert not (tmp_path / "warehouse" / "other").exists()
        spark.sql(f"DROP TABLE {source}")
        assert list((path / "src").glob("*.parquet"))
        assert spark.table(snapshot).collect() == [(101,)]
    finally:
        spark.sql(f"DROP DATABASE {database} CASCADE")


@pytest.mark.parametrize("memory_store", [False, True])
def test_drop_with_iceberg_location_alias_after_expiration(tmp_path, memory_store):
    with spark_connect_server(envs={"SAIL_MODE": "local"}) as server, spark_session_factory(server.remote) as sessions:
        spark = sessions.create()
        root = "memory:///warehouse" if memory_store else _escape(tmp_path / "warehouse")
        spark.sql(f"CREATE DATABASE db LOCATION '{root}'")
        spark.sql("CREATE TABLE db.t (id INT) USING iceberg")
        spark.sql("INSERT INTO db.t VALUES (71)")
        spark.sql(f"CREATE TABLE db.alias USING iceberg LOCATION '{root}/t'")
        spark.sql("INSERT INTO db.t VALUES (95)")
        result = spark.sql(
            "CALL system.expire_snapshots('db.t', older_than => TIMESTAMP '2100-01-01', retain_last => 1)"
        ).collect()
        assert result[0].deleted_manifest_lists_count == 1
        spark.sql("CREATE TABLE db.other USING parquet AS SELECT 1 AS id")
        spark.sql("DROP TABLE db.other")
        assert not spark.catalog.tableExists("db.other")
        assert spark.sql("SELECT id FROM db.alias ORDER BY id").collect() == [(71,), (95,)]


def test_metadata_only_drop_skips_broken_iceberg_registration_in_other_session(tmp_path):
    with spark_connect_server(envs={"SAIL_MODE": "local"}) as server, spark_session_factory(server.remote) as sessions:
        owner, peer = sessions.create(), sessions.create()
        root = _escape(tmp_path / "owner")
        owner.sql(f"CREATE DATABASE db LOCATION '{root}'")
        owner.sql("CREATE TABLE db.t (id INT) USING iceberg")
        owner.sql("INSERT INTO db.t VALUES (71)")
        owner.sql(f"CALL system.register_table('db.alias', '{root}/t/metadata/v2.metadata.json')")
        owner.sql("INSERT INTO db.t VALUES (95)")
        owner.sql(
            "CALL system.expire_snapshots('db.t', older_than => TIMESTAMP '2100-01-01', retain_last => 1)"
        ).collect()

        root = _escape(tmp_path / "peer")
        peer.sql(f"CREATE DATABASE db LOCATION '{root}'")
        peer.sql("CREATE TABLE db.empty_table (id INT) USING parquet")
        peer.sql("CREATE TABLE db.shared USING parquet AS SELECT 12 AS id")
        peer.sql(f"CREATE TABLE db.keep (id INT) USING parquet LOCATION '{root}/shared'")
        peer.sql("DROP TABLE db.empty_table")
        peer.sql("DROP TABLE db.shared PURGE")
        assert not peer.catalog.tableExists("db.empty_table")
        assert not peer.catalog.tableExists("db.shared")
        assert peer.table("db.keep").collect() == [(12,)]

        # Uncertain references must still block physical deletion.
        peer.sql("CREATE TABLE db.owned USING parquet AS SELECT 13 AS id")
        with pytest.raises(Exception, match="Cannot verify Iceberg references in another session"):
            peer.sql("DROP TABLE db.owned")
        assert peer.table("db.owned").collect() == [(13,)]
        owner.sql("DROP TABLE db.alias")
        peer.sql("DROP TABLE db.owned")
        assert not (tmp_path / "peer" / "owned").exists()


@pytest.mark.parametrize("name", ["year end", "year%20end", "年度"])
def test_drop_with_registered_iceberg_metadata_path(spark, managed_db, tmp_path, name):
    source = f"{managed_db}.source"
    registered = f"{managed_db}.registered"
    other = f"{managed_db}.other"
    spark.sql(f"CREATE TABLE {source} (id INT) USING iceberg")
    spark.sql(f"INSERT INTO {source} VALUES (101)")
    spark.sql(f"DROP TABLE {source}")
    metadata = tmp_path / "warehouse" / "source" / "metadata"
    pointer = tmp_path / f"{name}.metadata.json"
    # A registered table may only keep Avro manifests in the default
    # directory. The catalog pointer is then the only source of metadata.
    (metadata / "v2.metadata.json").rename(pointer)
    for old in [*metadata.glob("*.json"), *metadata.glob("*.text")]:
        old.rename(tmp_path / old.name)
    spark.sql(f"CALL system.register_table('{registered}', '{_escape(pointer)}')")
    spark.sql(f"CREATE TABLE {other} (id INT) USING parquet")
    spark.sql(f"INSERT INTO {other} VALUES (301)")
    spark.sql(f"DROP TABLE {other}")
    assert not (tmp_path / "warehouse" / "other").exists()
    assert spark.table(registered).collect() == [(101,)]


def test_drop_preserves_files_in_previous_iceberg_data_directory(spark, managed_db, tmp_path):
    table = f"{managed_db}.managed"
    sibling = f"{managed_db}.ice"
    directory = tmp_path / "warehouse" / "managed"
    spark.sql(f"CREATE TABLE {table} (id INT) USING parquet")
    spark.sql(f"CREATE TABLE {sibling} (id INT) USING iceberg TBLPROPERTIES ('write.data.path'='{_escape(directory)}')")
    spark.sql(f"INSERT INTO {sibling} VALUES (1)")
    spark.sql(f"ALTER TABLE {sibling} UNSET TBLPROPERTIES ('write.data.path')")
    spark.sql(f"INSERT INTO {sibling} VALUES (2)")
    files = {path: path.read_bytes() for path in directory.rglob("*.parquet")}
    assert files
    spark.sql(f"DROP TABLE {table}")
    assert not spark.catalog.tableExists(table)
    assert {path: path.read_bytes() for path in files} == files
    assert sorted(spark.table(sibling).collect()) == [(1,), (2,)]


@pytest.mark.parametrize(
    ("scheme", "name"),
    [("file", "da\tta"), ("file", "da\nta"), ("file", "da\rta"), (" file", "data"), ("fi\tle", "data")],
)
def test_drop_protects_catalog_url_with_ignored_whitespace(spark, managed_db, tmp_path, scheme, name):
    table = f"{managed_db}.data"
    alias = f"{managed_db}.alias"
    root = (tmp_path / "warehouse").as_uri().removeprefix("file:")
    location = f"{scheme}:{root}/{name}"
    spark.sql(f"CREATE TABLE {table} (id INT) USING parquet")
    spark.sql(f"INSERT INTO {table} VALUES (2)")
    spark.sql(f"CREATE TABLE {alias} (id INT) USING parquet LOCATION '{location}'")
    assert spark.table(alias).collect() == [(2,)]
    spark.sql(f"DROP TABLE {table}")
    assert spark.table(alias).collect() == [(2,)]


def test_drop_and_recreate_managed_delta_with_literal_hash(spark, tmp_path):
    root = tmp_path.as_uri() + "/dir#sub"
    spark.sql(f"CREATE DATABASE literal_hash LOCATION '{root}'")
    try:
        spark.sql("CREATE TABLE literal_hash.t (id INT) USING delta")
        spark.sql("INSERT INTO literal_hash.t VALUES (2)")
        assert spark.table("literal_hash.t").collect() == [(2,)]
        spark.sql("DROP TABLE literal_hash.t")
        assert not (tmp_path / "dir#sub" / "t").exists()
        assert not (tmp_path / "dir").exists()
        spark.sql("CREATE TABLE literal_hash.t (id INT) USING delta")
        assert spark.table("literal_hash.t").collect() == []
    finally:
        spark.sql("DROP DATABASE literal_hash CASCADE")


@pytest.fixture
def memory_store_session():
    # The in-memory object store cannot share uploads between workers and the driver.
    with spark_connect_server(envs={"SAIL_MODE": "local"}) as server, spark_session_factory(server.remote) as sessions:
        yield sessions.create()


@pytest.mark.parametrize("fmt", ["parquet", "delta"])
def test_create_managed_table_rejects_occupied_remote_location(memory_store_session, tmp_path, fmt):
    spark = memory_store_session
    database = f"occupied_{fmt}"
    root = f"memory:///{tmp_path.name}/{database}"
    path = f"{root}/t"
    spark.sql(f"CREATE DATABASE {database} LOCATION '{root}'")
    try:
        spark.sql("SELECT CASE WHEN id >= 0 THEN 42 END AS id FROM range(1)").write.format(fmt).save(path)
        with pytest.raises(Exception, match="LOCATION_ALREADY_EXISTS"):
            spark.sql(f"CREATE TABLE {database}.t (id INT) USING {fmt}")
        assert not spark.catalog.tableExists(f"{database}.t")
        assert spark.read.format(fmt).load(path).collect() == [(42,)]
    finally:
        spark.sql(f"DROP DATABASE {database} CASCADE")


@pytest.mark.parametrize("fmt", ["parquet", "delta", "iceberg"])
def test_drop_table_without_purge_managed_and_external(spark, managed_db, tmp_path, fmt):
    managed = f"{managed_db}.ddl_drop_managed_{fmt}"
    external = f"{managed_db}.ddl_drop_external_{fmt}"
    ext_path = tmp_path / f"drop_ext_{fmt}"
    try:
        spark.sql(f"DROP TABLE IF EXISTS {managed}")
        spark.sql(f"DROP TABLE IF EXISTS {external}")

        spark.sql(f"CREATE TABLE {managed} (id INT, name STRING) USING {fmt}")
        spark.sql(f"INSERT INTO {managed} VALUES (1, 'a'), (2, 'b')")
        desc = {r.col_name: r.data_type for r in spark.sql(f"DESCRIBE EXTENDED {managed}").collect()}
        managed_loc = desc.get("Location")
        assert managed_loc
        managed_dir = Path(managed_loc.removeprefix("file://"))
        assert managed_dir.exists()

        spark.sql(f"DROP TABLE {managed}").collect()
        assert not spark.catalog.tableExists(managed)
        if fmt == "iceberg":
            assert managed_dir.exists()
        else:
            assert not managed_dir.exists()
            # Recreating the managed table with different partition columns succeeds.
            spark.sql(f"CREATE TABLE {managed} (id INT, name STRING) USING {fmt} PARTITIONED BY (name)")
            spark.sql(f"INSERT INTO {managed} VALUES (1, 'a'), (2, 'b')")
            assert sorted(spark.table(managed).collect()) == [(1, "a"), (2, "b")]

        spark.sql(f"CREATE TABLE {external} (id INT) USING {fmt} LOCATION '{_escape(ext_path)}'")
        spark.sql(f"INSERT INTO {external} VALUES (10)")
        assert ext_path.exists()

        spark.sql(f"DROP TABLE {external}").collect()
        assert not spark.catalog.tableExists(external)
        assert ext_path.exists()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {managed}")
        spark.sql(f"DROP TABLE IF EXISTS {external}")


def test_drop_and_recreate_delta_managed_table_dynamic_partition_overwrite(spark, managed_db):
    from pyspark.sql import functions as f

    t1 = f"{managed_db}.drop_recreate_owp"
    t2 = f"{managed_db}.drop_recreate_iodp"
    prev_mode = spark.conf.get("spark.sql.sources.partitionOverwriteMode")
    try:
        spark.createDataFrame([(1, "a", 10.0), (2, "b", 20.0)], "id int, name string, amount double").write.format(
            "delta"
        ).mode("overwrite").saveAsTable(t1)
        spark.sql(f"DROP TABLE IF EXISTS {t1}")
        spark.createDataFrame([(1, "a", 10.0), (2, "b", 20.0)], "id int, name string, amount double").writeTo(t1).using(
            "delta"
        ).partitionedBy(f.col("name")).create()
        spark.createDataFrame([(20, "b", 200.0)], "id int, name string, amount double").writeTo(
            t1
        ).overwritePartitions()
        assert sorted((r.id, r.amount) for r in spark.table(t1).collect()) == [(1, 10.0), (20, 200.0)]

        spark.createDataFrame([(1, "a", 10.0), (2, "b", 20.0)], "id int, name string, amount double").write.format(
            "delta"
        ).mode("overwrite").saveAsTable(t2)
        spark.sql(f"DROP TABLE IF EXISTS {t2}")
        spark.sql(f"CREATE TABLE {t2} (id INT, name STRING, amount DOUBLE) USING delta PARTITIONED BY (name)")
        spark.sql(f"INSERT INTO {t2} VALUES (1, 'a', 10.0), (2, 'b', 20.0)")
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        spark.sql(f"INSERT OVERWRITE {t2} SELECT 22, 'b', 220.0")
        assert sorted((r.id, r.amount) for r in spark.table(t2).collect()) == [(1, 10.0), (22, 220.0)]
    finally:
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", prev_mode)
        spark.sql(f"DROP TABLE IF EXISTS {t1}")
        spark.sql(f"DROP TABLE IF EXISTS {t2}")


@pytest.mark.skipif(os.name != "posix", reason="POSIX symlinks")
def test_drop_managed_table_at_symlink_does_not_delete_target(spark, managed_db, tmp_path):
    external_target = tmp_path / "external_symlink_target"
    external_target.mkdir(parents=True, exist_ok=True)
    sentinel = external_target / "precious.txt"
    sentinel.write_text("keep")

    table = f"{managed_db}.symlink_tbl"
    table_path = tmp_path / "warehouse" / "symlink_tbl"
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING parquet")
        if table_path.exists():
            import shutil

            shutil.rmtree(table_path)
        table_path.symlink_to(external_target, target_is_directory=True)

        spark.sql(f"DROP TABLE {table}")
        assert not spark.catalog.tableExists(table)
        assert external_target.exists()
        assert sentinel.read_text() == "keep"
        assert not table_path.is_symlink()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.skipif(os.name != "posix", reason="POSIX symlinks")
@pytest.mark.parametrize("chained", [False, True])
def test_drop_managed_table_preserves_symlink_alias(spark, managed_db, tmp_path, chained):
    external_target = tmp_path / "shared_symlink_target"
    external_target.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"id": pa.array([42], type=pa.int32())}), external_target / "part-0.parquet")

    warehouse_alias = tmp_path / "warehouse_parent_alias"
    warehouse_alias.symlink_to(tmp_path / "warehouse", target_is_directory=True)

    table = f"{managed_db}.shared_link_tbl"
    alias_tbl = f"{managed_db}.shared_link_ext"
    table_path = tmp_path / "warehouse" / "shared_link_tbl"
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING parquet")
        if table_path.exists():
            import shutil

            shutil.rmtree(table_path)
        table_path.symlink_to(external_target, target_is_directory=True)

        aliased_loc = warehouse_alias / "shared_link_tbl"
        if chained:
            alias = tmp_path / "external_alias"
            alias.symlink_to(aliased_loc, target_is_directory=True)
            aliased_loc = alias
        spark.sql(f"CREATE TABLE {alias_tbl} (id INT) USING parquet LOCATION '{_escape(aliased_loc)}'")

        spark.sql(f"DROP TABLE {table}")
        assert not spark.catalog.tableExists(table)
        assert table_path.is_symlink()
        assert spark.table(alias_tbl).collect() == [(42,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {alias_tbl}")
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.skipif(os.name != "posix", reason="literal question mark in file name")
@pytest.mark.parametrize("suffix", ["#part", "?part", "%23part", "%3Fpart", " ", "%20"])
def test_drop_managed_table_preserves_literal_uri_path(spark, managed_db, tmp_path, suffix):
    table = f"{managed_db}.literal"
    sibling = tmp_path / "dataset"
    sibling.mkdir()
    sentinel = sibling / "keep"
    sentinel.write_text("other data")
    location = sibling.as_uri() + suffix
    spark.sql(f"CREATE TABLE {table} (id INT) USING parquet")
    spark.sql(f"ALTER TABLE {table} SET LOCATION '{location}'")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    assert spark.table(table).collect() == [(1,)]
    target = tmp_path / f"dataset{unquote(suffix)}"
    assert target.is_dir()
    spark.sql(f"DROP TABLE {table}")
    assert sentinel.read_text() == "other data"
    assert not target.exists()


def test_drop_managed_table_at_regular_file_location(spark, managed_db, tmp_path):
    single_file = tmp_path / "single_table_file.parquet"
    single_file.write_bytes(b"placeholder")
    table = f"{managed_db}.single_file_tbl"
    try:
        spark.sql(f"CREATE TABLE {table} (id INT) USING parquet")
        spark.sql(f"ALTER TABLE {table} SET LOCATION '{_escape(single_file)}'")
        spark.sql(f"DROP TABLE {table}")
        assert not spark.catalog.tableExists(table)
        assert not single_file.exists()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_purge_protects_empty_location_reading_from_working_directory(spark, managed_db, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    table = f"{managed_db}.data"
    alias = f"{managed_db}.alias"
    spark.sql(f"CREATE TABLE {table} (id INT) USING parquet")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    spark.sql(f"CREATE TABLE {alias} (id INT) USING parquet LOCATION ''")
    assert spark.table(alias).collect() == [(1,)]
    spark.sql(f"DROP TABLE {table} PURGE")
    assert not spark.catalog.tableExists(table)
    assert spark.table(alias).collect() == [(1,)]


@pytest.mark.skipif(os.name != "posix", reason="POSIX file authorities")
@pytest.mark.parametrize("overlap", [False, True])
def test_purge_checks_nonlocal_file_authority_paths(spark, managed_db, tmp_path, overlap):
    table = f"{managed_db}.data"
    root = tmp_path / "warehouse" / "data"
    spark.sql(f"CREATE TABLE {table} (id INT) USING parquet")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    before = {p: p.read_bytes() for p in root.rglob("*.parquet")}
    assert before
    path = root if overlap else tmp_path / "other"
    spark.sql(f"CREATE TABLE {managed_db}.other (id INT) USING parquet LOCATION 'file://otherhost{_escape(path)}'")
    spark.sql(f"DROP TABLE {table} PURGE")
    assert not spark.catalog.tableExists(table)
    if overlap:
        assert {p: p.read_bytes() for p in root.rglob("*.parquet")} == before
    else:
        assert not root.exists()


@pytest.mark.parametrize("parent", ["missing", "symlink", "directory"])
def test_purge_preserves_parent_path_alias(spark, managed_db, tmp_path, parent):
    warehouse = tmp_path / "warehouse"
    root = warehouse / "item"
    nested = warehouse / "nested"
    if parent == "directory":
        nested.mkdir()
    elif parent == "symlink":
        physical = tmp_path / "other" / "nested"
        physical.mkdir(parents=True)
        nested.symlink_to(physical, target_is_directory=True)
    table, alias = f"{managed_db}.item", f"{managed_db}.alias"
    spark.sql(f"CREATE TABLE {table} (id INT) USING parquet")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    spark.sql(f"CREATE TABLE {alias} (id INT) USING parquet LOCATION '{_escape(nested / '..' / 'item')}'")
    assert spark.table(alias).collect() == [(1,)]
    before = {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}
    assert before
    spark.sql(f"DROP TABLE {table} PURGE")
    assert not spark.catalog.tableExists(table)
    assert {p: p.read_bytes() for p in root.rglob("*") if p.is_file()} == before
    assert spark.table(alias).collect() == [(1,)]


def test_purge_preserves_renamed_table_after_recreation(spark, managed_db):
    first = f"{managed_db}.original"
    renamed = f"{managed_db}.renamed"
    spark.sql(f"CREATE TABLE {first} (id INT) USING parquet")
    spark.sql(f"INSERT INTO {first} VALUES (1)")
    spark.sql(f"ALTER TABLE {first} RENAME TO {renamed}")
    spark.sql(f"CREATE TABLE {first} (id INT) USING parquet")
    spark.sql(f"DROP TABLE {first} PURGE")
    assert spark.table(renamed).collect() == [(1,)]


def test_purge_preserves_aliased_storage_in_other_database(spark, managed_db, tmp_path):
    alias = tmp_path / "warehouse_alias"
    alias.symlink_to(tmp_path / "warehouse", target_is_directory=True)
    other = f"{managed_db}_alias"
    spark.sql(f"CREATE DATABASE {other} LOCATION '{_escape(alias)}'")
    try:
        spark.sql(f"CREATE TABLE {managed_db}.item (id INT) USING parquet")
        spark.sql(f"CREATE TABLE {other}.item (id INT) USING parquet")
        spark.sql(f"INSERT INTO {managed_db}.item VALUES (1)")
        spark.sql(f"DROP TABLE {other}.item PURGE")
        with pytest.raises(Exception, match="LOCATION_ALREADY_EXISTS"):
            spark.sql(f"CREATE TABLE {other}.item (id INT) USING parquet").collect()
        assert spark.table(f"{managed_db}.item").collect() == [(1,)]
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {other} CASCADE")


@pytest.mark.parametrize(("fmt", "child"), [("delta", "_delta_log"), ("iceberg", "data")])
def test_purge_preserves_files_inside_another_table(spark, managed_db, tmp_path, fmt, child):
    parent = f"{managed_db}.parent"
    root = tmp_path / "warehouse" / "parent"
    other = f"{managed_db}_nested"
    spark.sql(f"CREATE DATABASE {other} LOCATION '{_escape(root)}'")
    try:
        spark.sql(f"CREATE TABLE {other}.{child} (id INT) USING parquet")
        spark.sql(f"CREATE TABLE {parent} (id INT) USING {fmt}")
        spark.sql(f"INSERT INTO {parent} VALUES (1)")
        before = {p: p.read_bytes() for p in (root / child).rglob("*") if p.is_file()}
        assert before
        spark.sql(f"DROP TABLE {other}.{child} PURGE")
        with pytest.raises(Exception, match="LOCATION_ALREADY_EXISTS"):
            spark.sql(f"CREATE TABLE {other}.{child} (id INT) USING parquet").collect()
        assert not spark.catalog.tableExists(f"{other}.{child}")
        assert {p: p.read_bytes() for p in (root / child).rglob("*") if p.is_file()} == before
        assert spark.table(parent).collect() == [(1,)]
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {other} CASCADE")


@pytest.mark.parametrize("via_alias", [False, True])
def test_purge_respects_iceberg_gc_disabled(spark, managed_db, tmp_path, via_alias):
    table = f"{managed_db}.protected"
    root = tmp_path / "warehouse" / "protected"
    properties = "" if via_alias else "TBLPROPERTIES ('gc.enabled'='false')"
    spark.sql(f"CREATE TABLE {table} (id INT) USING iceberg {properties}")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    if via_alias:
        alias = f"{managed_db}.other"
        spark.sql(f"CREATE TABLE {alias} USING iceberg LOCATION '{_escape(root)}'")
        spark.sql(f"ALTER TABLE {alias} SET TBLPROPERTIES ('gc.enabled'='false')")
        spark.sql(f"DROP TABLE {alias}")
    with pytest.raises(Exception, match="GC is disabled"):
        spark.sql(f"DROP TABLE {table} PURGE").collect()
    assert spark.table(table).collect() == [(1,)]


def test_show_create_and_like_discover_partitions_with_declared_columns(spark, managed_db, tmp_path):
    root = tmp_path / "declared_part_parquet"
    for p_val, id_val in [(1, 10), (2, 20)]:
        part_dir = root / f"p={p_val}"
        part_dir.mkdir(parents=True)
        pq.write_table(pa.table({"id": pa.array([id_val], type=pa.int32())}), part_dir / "part-0.parquet")

    src = f"{managed_db}.declared_part_src"
    copy = f"{managed_db}.declared_part_copy"
    spark.sql(f"CREATE TABLE {src} (id INT COMMENT 'row id', p INT) USING parquet LOCATION '{_escape(root)}'")

    ddl = spark.sql(f"SHOW CREATE TABLE {src}").first().createtab_stmt
    assert "PARTITIONED BY (`p`)" in ddl
    assert "COMMENT 'row id'" in ddl

    spark.sql(f"CREATE TABLE {copy} LIKE {src}")
    copy_ddl = spark.sql(f"SHOW CREATE TABLE {copy}").first().createtab_stmt
    assert "PARTITIONED BY (`p`)" in copy_ddl
    assert "COMMENT 'row id'" in copy_ddl
    spark.sql(f"INSERT INTO {copy} VALUES (100, 7)")
    assert sorted(spark.table(copy).collect()) == [(100, 7)]
    assert (tmp_path / "warehouse" / "declared_part_copy" / "p=7").is_dir()


def test_show_create_arrow_decimal32_and_decimal64(spark, managed_db, tmp_path):
    root = tmp_path / "arrow_decimals"
    root.mkdir()
    table = pa.table(
        {
            "d32": pa.array([Decimal("123.45")], type=pa.decimal32(5, 2)),
            "d64": pa.array([Decimal("1234567.890")], type=pa.decimal64(12, 3)),
        }
    )
    with pa_ipc.new_file(root / "part-0.arrow", table.schema) as writer:
        writer.write_table(table)

    src = f"{managed_db}.arrow_dec_src"
    copy = f"{managed_db}.arrow_dec_copy"
    spark.sql(f"CREATE TABLE {src} USING arrow LOCATION '{_escape(root)}'")
    ddl = spark.sql(f"SHOW CREATE TABLE {src}").first().createtab_stmt
    assert "`d32` DECIMAL(5, 2)" in ddl
    assert "`d64` DECIMAL(12, 3)" in ddl
    spark.sql(ddl.replace("`arrow_dec_src`", "`arrow_dec_copy`"))
    assert spark.table(copy).columns == ["d32", "d64"]


def test_truncate_file_partition_uses_table_timezone(spark, managed_db):
    setting = "spark.sql.session.timeZone"
    previous = spark.conf.get(setting)
    table = f"{managed_db}.tz_part_tbl"
    try:
        spark.conf.set(setting, "UTC")
        spark.sql(
            f"CREATE TABLE {table} (id INT, ts TIMESTAMP) USING parquet "
            f"PARTITIONED BY (ts) OPTIONS (timeZone 'Asia/Tokyo')"
        )
        # Epoch 0 in UTC -> written as 1970-01-01 09:00:00 in Asia/Tokyo.
        # 1969-12-31 15:00:00 UTC -> written as 1970-01-01 00:00:00 in Asia/Tokyo.
        spark.sql(
            f"INSERT INTO {table} VALUES (1, TIMESTAMP '1970-01-01 00:00:00'), (2, TIMESTAMP '1969-12-31 15:00:00')"
        )
        spark.sql(f"TRUNCATE TABLE {table} PARTITION (ts = TIMESTAMP '1970-01-01 00:00:00')")
        remaining = [row.id for row in spark.table(table).collect()]
        assert remaining == [2]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        spark.conf.set(setting, previous)


def test_show_create_and_like_merge_undeclared_discovered_partitions(spark, managed_db, tmp_path):
    root = tmp_path / "undeclared_part_parquet"
    for p_val, id_val in [(1, 10), (2, 20)]:
        part_dir = root / f"p={p_val}"
        part_dir.mkdir(parents=True)
        pq.write_table(pa.table({"id": pa.array([id_val], type=pa.int32())}), part_dir / "part-0.parquet")

    src = f"{managed_db}.undeclared_part_src"
    copy = f"{managed_db}.undeclared_part_copy"
    spark.sql(
        f"CREATE TABLE {src} (id INT COMMENT 'row id') USING parquet "
        f"OPTIONS (mergeSchema 'true') LOCATION '{_escape(root)}'"
    )

    ddl = spark.sql(f"SHOW CREATE TABLE {src}").first().createtab_stmt
    assert "PARTITIONED BY (`p`)" in ddl
    assert "COMMENT 'row id'" in ddl

    spark.sql(f"CREATE TABLE {copy} LIKE {src}")
    copy_ddl = spark.sql(f"SHOW CREATE TABLE {copy}").first().createtab_stmt
    assert "PARTITIONED BY (`p`)" in copy_ddl
    spark.sql(f"INSERT INTO {copy} VALUES (100, 7)")
    assert sorted(spark.table(copy).collect()) == [(100, 7)]


def test_truncate_file_partition_matches_typed_directory_values(spark, managed_db, tmp_path):
    table = f"{managed_db}.typed_part_tbl"
    spark.sql(f"CREATE TABLE {table} (id INT, p INT) USING parquet PARTITIONED BY (p)")
    table_dir = tmp_path / "warehouse" / "typed_part_tbl"
    for part_spelling, id_val in [("001", 10), ("002", 20)]:
        part_dir = table_dir / f"p={part_spelling}"
        part_dir.mkdir(parents=True)
        pq.write_table(pa.table({"id": pa.array([id_val], type=pa.int32())}), part_dir / "part-0.parquet")

    assert sorted(spark.table(table).collect()) == [(10, 1), (20, 2)]
    spark.sql(f"TRUNCATE TABLE {table} PARTITION (p = 1)")
    assert sorted(spark.table(table).collect()) == [(20, 2)]


def test_purge_normalizes_database_location_with_parent_segments(spark, tmp_path):
    db = f"ddl_norm_db_{abs(hash(str(tmp_path))) % 1_000_000}"
    warehouse = tmp_path / "norm_warehouse"
    warehouse.mkdir(parents=True)
    db_loc = warehouse / "missing" / ".."
    spark.sql(f"CREATE DATABASE {db} LOCATION '{_escape(db_loc)}'")
    try:
        table = f"{db}.item"
        spark.sql(f"CREATE TABLE {table} (id INT) USING parquet")
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        table_dir = warehouse / "item"
        assert table_dir.exists()
        spark.sql(f"DROP TABLE {table} PURGE")
        assert not spark.catalog.tableExists(table)
        assert not table_dir.exists()
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


def test_truncate_iceberg_nested_identity_partition(spark, managed_db):
    table = f"{managed_db}.iceberg_nested_part"
    spark.sql(f"CREATE TABLE {table} (id INT, s STRUCT<part: INT>) USING iceberg PARTITIONED BY (s.part)")
    spark.sql(f"INSERT INTO {table} VALUES (1, named_struct('part', 11)), (2, named_struct('part', 22))")
    spark.sql(f"TRUNCATE TABLE {table} PARTITION (`s.part` = 11)")
    rows = [(r.id, r.s.part) for r in spark.table(table).collect()]
    assert rows == [(2, 22)]


def test_truncate_file_partition_escapes_binary_values(spark, managed_db):
    table = f"{managed_db}.bin_part_tbl"
    spark.sql(f"CREATE TABLE {table} (id INT, p BINARY) USING parquet PARTITIONED BY (p)")
    spark.sql(f"INSERT INTO {table} VALUES (1, CAST('a/b' AS BINARY)), (2, CAST('a%2Fb' AS BINARY))")
    spark.sql(f"TRUNCATE TABLE {table} PARTITION (p = 'a/b')")
    remaining = [r.id for r in spark.table(table).collect()]
    assert remaining == [2]


def test_show_create_preserves_timestamp_types_and_precision(spark, managed_db):
    setting = "spark.sql.timestampType"
    previous = spark.conf.get(setting)
    src = f"{managed_db}.ts_src"
    copy = f"{managed_db}.ts_copy"
    try:
        spark.sql(
            f"CREATE TABLE {src} ("
            f"ts_ltz TIMESTAMP_LTZ, ts_ltz_ms TIMESTAMP_LTZ(3), "
            f"ts_ntz TIMESTAMP_NTZ, ts_ntz_ns TIMESTAMP_NTZ(9)"
            f") USING parquet"
        )
        ddl = spark.sql(f"SHOW CREATE TABLE {src}").first().createtab_stmt
        assert "`ts_ltz` TIMESTAMP_LTZ," in ddl
        assert "`ts_ltz_ms` TIMESTAMP_LTZ(3)," in ddl
        assert "`ts_ntz` TIMESTAMP_NTZ," in ddl
        assert "`ts_ntz_ns` TIMESTAMP_NTZ(9)" in ddl
        # Replaying under TIMESTAMP_NTZ default must preserve LTZ columns.
        spark.conf.set(setting, "TIMESTAMP_NTZ")
        expected_copy_ddl = ddl.replace("`ts_src`", "`ts_copy`")
        spark.sql(expected_copy_ddl)
        assert spark.sql(f"SHOW CREATE TABLE {copy}").first().createtab_stmt == expected_copy_ddl
    finally:
        spark.conf.set(setting, previous)
