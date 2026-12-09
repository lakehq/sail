# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
import json
from contextlib import contextmanager

import pytest

from pysail.testing.spark.utils.sql import escape_sql_identifier, escape_sql_string_literal


def _table_files(path):
    return {p.relative_to(path): p.read_bytes() for p in path.rglob("*") if p.is_file()}


@pytest.fixture
def partition_table(spark, tmp_path):
    table = "partition_clause"
    settings = {"spark.sql.caseSensitive": "false", "spark.sql.sources.partitionOverwriteMode": "dynamic"}
    previous = {key: spark.conf.get(key) for key in settings}

    def create(definition="(id INT, msg STRING) USING delta PARTITIONED BY (id)", query=""):
        spark.sql(f"CREATE TABLE {table} {definition} LOCATION '{escape_sql_string_literal(str(tmp_path))}' {query}")
        return table

    try:
        for key, value in settings.items():
            spark.conf.set(key, value)
        yield create
    finally:
        try:
            spark.sql(f"DROP TABLE IF EXISTS {table}")
        finally:
            for key, value in previous.items():
                spark.conf.set(key, value)


@contextmanager
def _reject_unchanged(spark, table, path, error):
    before = spark.table(table)
    rows, schema, files = before.orderBy(before.columns).collect(), before.schema, _table_files(path)
    with pytest.raises(Exception, match=error):
        yield
    after = spark.table(table)
    assert after.orderBy(after.columns).collect() == rows
    assert after.schema == schema
    assert _table_files(path) == files


@pytest.mark.parametrize(
    ("mode", "columns", "projection"),
    [
        ("static", "", "1 AS unused_id, 'new' AS unused_msg"),
        ("dynamic", "", "1 AS unused_id, 'new' AS unused_msg"),
        ("dynamic", "BY NAME", "'new' AS msg, 1 AS id"),
        ("dynamic", "(msg, id)", "'new', 1"),
    ],
    ids=["static-position", "dynamic-position", "name", "columns"],
)
def test_insert_dynamic_partition_clause_order_and_mode(spark, partition_table, mode, columns, projection):
    table = partition_table()
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", mode)
    spark.sql(f"INSERT INTO {table} VALUES (1, 'old'), (2, 'keep')")
    spark.sql(f"INSERT OVERWRITE {table} PARTITION (ID) {columns} SELECT {projection}")
    assert spark.table(table).orderBy("id").collect() == (
        [(1, "new"), (2, "keep")] if mode == "dynamic" else [(1, "new")]
    )


@pytest.mark.parametrize("clause", ["part, id", "id"])
def test_insert_dynamic_partition_clause_composite_and_subset(spark, partition_table, clause):
    table = partition_table("(id INT, msg STRING, part STRING) USING delta PARTITIONED BY (id, part)")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'old', 'a'), (1, 'keep-a', 'b'), (2, 'keep-b', 'a')")
    spark.sql(f"INSERT OVERWRITE {table} PARTITION ({clause}) SELECT 1, 'new', 'a'")
    assert spark.table(table).orderBy("msg").collect() == [(1, "keep-a", "b"), (2, "keep-b", "a"), (1, "new", "a")]


@pytest.mark.parametrize("mode", ["static", "dynamic"])
@pytest.mark.parametrize("clause", ["id = '1', part", "part, ID = 1", "id = 1"])
def test_insert_overwrite_mixed_partition(spark, tmp_path, partition_table, mode, clause):
    # DeltaInsertIntoTableSuite covers explicit, reordered, and implicit dynamic columns.
    table = partition_table("(id INT, msg STRING, part STRING) USING delta PARTITIONED BY (id, part)")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", mode)
    spark.sql(f"INSERT INTO {table} VALUES (1, 'old', 'a'), (1, 'sibling', 'b'), (2, 'keep', 'a')")
    logs = tmp_path / "_delta_log"

    def actions(key):
        log = max(logs.glob("*.json"))
        return [entry[key] for line in log.read_text().splitlines() if key in (entry := json.loads(line))]

    # Check the actual files retired by the commit, including the dynamic sibling.
    expected_removed = {
        add["path"]
        for add in actions("add")
        if add["partitionValues"]["id"] == "1" and (mode == "static" or add["partitionValues"]["part"] == "a")
    }
    spark.sql(f"INSERT OVERWRITE {table} PARTITION ({clause}) SELECT 'new', 'a'")
    expected = [(1, "new", "a"), (2, "keep", "a")]
    if mode == "dynamic":
        expected.insert(1, (1, "sibling", "b"))
    assert spark.table(table).orderBy("id", "part").collect() == expected
    assert {remove["path"] for remove in actions("remove")} == expected_removed


@pytest.mark.parametrize("mode", ["static", "dynamic"])
def test_insert_static_partition_empty_input(spark, partition_table, mode):
    table = partition_table()
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", mode)
    spark.sql(f"INSERT INTO {table} PARTITION (id = -1) VALUES ('old')")
    spark.sql(f"INSERT INTO {table} PARTITION (id = 2) BY NAME SELECT 'keep' AS msg")
    spark.sql(f"INSERT OVERWRITE {table} PARTITION (id = -1) (msg) SELECT 'new' WHERE false")
    expected = [(2, "keep")] if mode == "static" else [(-1, "old"), (2, "keep")]
    assert spark.table(table).orderBy("id").collect() == expected


def test_insert_static_composite_partition_with_null(spark, partition_table):
    table = partition_table(
        "(id INT, msg STRING, `p.x` STRING) USING delta PARTITIONED BY (id, `p.x`) "
        "TBLPROPERTIES ('delta.columnMapping.mode'='name')"
    )
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'old', NULL), (1, 'keep-a', 'x'), (2, 'keep-b', NULL)")
    spark.sql(f"INSERT OVERWRITE {table} PARTITION (`p.x` = NULL, id = 1) VALUES ('new')")
    assert spark.table(table).orderBy("msg").collect() == [(1, "keep-a", "x"), (2, "keep-b", None), (1, "new", None)]


def test_static_string_partition_numeric_literal(spark, partition_table):
    table = partition_table("(msg STRING, p STRING) USING delta PARTITIONED BY (p)")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
    spark.sql(f"INSERT INTO {table} VALUES ('old', '1.50'), ('keep', '1.5')")
    spark.sql(f"INSERT OVERWRITE {table} PARTITION (p = 1.50) VALUES ('new')")
    assert spark.table(table).orderBy("msg").collect() == [("keep", "1.5"), ("new", "1.50")]


@pytest.mark.parametrize("kind", ["TIMESTAMP", "TIMESTAMP_NTZ"])
def test_static_timestamp_partition_uses_session_timezone(spark, partition_table, tmp_path, kind):
    table = partition_table(f"(msg STRING, p {kind}) USING delta PARTITIONED BY (p)")
    key = "spark.sql.session.timeZone"
    previous = spark.conf.get(key)
    try:
        spark.conf.set(key, "America/Los_Angeles")
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
        spark.sql(
            f"INSERT INTO {table} VALUES ('old', {kind} '2025-01-11 00:00:00'), ('keep', {kind} '2025-01-12 00:00:00')"
        )
        for literal_type in ("", kind):
            with _reject_unchanged(spark, table, tmp_path, "invalid timestamp"):
                spark.sql(
                    f"INSERT OVERWRITE {table} PARTITION (p = {literal_type}'2025-01-10 23:59:60') VALUES ('bad')"
                )
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p = '  2025-01-11 00:00:00  ') VALUES ('new')")
        assert spark.table(table).select("msg").orderBy("msg").collect() == [("keep",), ("new",)]
    finally:
        spark.conf.set(key, previous)


@pytest.mark.parametrize(
    ("literal", "expected_key"),
    [
        ("TIMESTAMP '2025-01-01 00:00:00+00:00'", "2025-01-01 08:00:00"),
        ("TIMESTAMP '2025-01-01 00:00:00'", "2025-01-01 00:00:00"),
        ("TIMESTAMP_NTZ '2025-01-01 00:00:00+00:00'", "2025-01-01 00:00:00"),
        ("TIMESTAMP_LTZ '2025-01-01 00:00:00+00:00'", "2025-01-01 08:00:00"),
    ],
)
def test_timestamp_literal_overwrites_matching_string_partition(
    spark, partition_table, tmp_path, literal, expected_key
):
    table = partition_table("(msg STRING, p STRING) USING delta PARTITIONED BY (p)")
    settings = {"spark.sql.timestampType": "TIMESTAMP_NTZ", "spark.sql.session.timeZone": "Asia/Shanghai"}
    previous = {key: spark.conf.get(key) for key in settings}
    try:
        for key, value in settings.items():
            spark.conf.set(key, value)
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
        keys = ["2025-01-01 00:00:00", "2025-01-01 08:00:00"]
        spark.sql(f"INSERT INTO {table} VALUES ('old', '{keys[0]}'), ('old', '{keys[1]}')")
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p = {literal}) VALUES ('new')")
        assert spark.table(table).orderBy("p").collect() == [("new" if p == expected_key else "old", p) for p in keys]
        commit = max((tmp_path / "_delta_log").glob("*.json"))
        actions = map(json.loads, commit.read_text().splitlines())
        assert [a["remove"]["partitionValues"] for a in actions if "remove" in a] == [{"p": expected_key}]
    finally:
        for key, value in previous.items():
            spark.conf.set(key, value)


def test_time_literal_overwrites_matching_string_partition(spark, partition_table):
    table = partition_table("(msg STRING, p STRING) USING delta PARTITIONED BY (p)")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
    spark.sql(f"INSERT INTO {table} VALUES ('old', '12:34:56'), ('keep', '12:34:57')")
    spark.sql(f"INSERT OVERWRITE {table} PARTITION (p = TIME '12:34:56') VALUES ('new')")
    assert spark.table(table).orderBy("p").collect() == [("new", "12:34:56"), ("keep", "12:34:57")]


@pytest.mark.parametrize(("literal", "date"), [("+2025", "2025-01-01"), ("2025-02", "2025-02-01")])
def test_static_date_partition(spark, partition_table, tmp_path, literal, date):
    table = partition_table("(msg STRING, p DATE) USING delta PARTITIONED BY (p)")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
    spark.sql(f"INSERT INTO {table} VALUES ('old', DATE '{date}'), ('keep', DATE '2025-01-02')")
    with _reject_unchanged(spark, table, tmp_path, "CAST_INVALID_INPUT"):
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (p = '2025-02-30') VALUES ('bad')")
    spark.sql(f"INSERT OVERWRITE {table} PARTITION (p = '{literal}') VALUES ('new')")
    assert spark.table(table).select("msg").orderBy("msg").collect() == [("keep",), ("new",)]


def test_empty_static_string_partition(spark, partition_table, tmp_path):
    table = partition_table("(msg STRING, p STRING) USING delta PARTITIONED BY (p)")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
    spark.sql(f"INSERT INTO {table} VALUES ('keep', 'x'), ('old', NULL)")
    spark.sql(f"INSERT INTO {table} PARTITION (p = '') VALUES ('append')")
    expected = [("append", None), ("keep", "x"), ("old", None)]
    assert spark.table(table).orderBy("msg").collect() == expected

    def added_partitions():
        commit = max((tmp_path / "_delta_log").glob("*.json"))
        actions = map(json.loads, commit.read_text().splitlines())
        return [action["add"]["partitionValues"] for action in actions if "add" in action]

    assert added_partitions() == [{"p": None}]
    overwrite = f"INSERT OVERWRITE {table} PARTITION (p = '')"
    with _reject_unchanged(spark, table, tmp_path, "DELTA_REPLACE_WHERE_MISMATCH"):
        spark.sql(f"{overwrite} VALUES ('bad')")
    spark.sql(f"{overwrite} SELECT 'empty' WHERE false")
    assert spark.table(table).orderBy("msg").collect() == expected

    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    spark.sql(f"{overwrite} VALUES ('new')")
    assert spark.table(table).orderBy("msg").collect() == [("keep", "x"), ("new", None)]
    assert added_partitions() == [{"p": None}]


@pytest.mark.integration
def test_empty_string_partition_delta_spark_interop(spark, delta_jvm_spark, tmp_path, partition_table):
    delta_jvm_spark.sql("SELECT * FROM VALUES ('old', NULL), ('keep', 'x') AS t(msg, p)").write.format(
        "delta"
    ).partitionBy("p").save(str(tmp_path))
    table = partition_table("USING delta")
    spark.sql(f"INSERT OVERWRITE {table} PARTITION (p = '') VALUES ('new')")
    target = f"delta.`{escape_sql_identifier(str(tmp_path))}`"
    assert delta_jvm_spark.sql(f"SELECT * FROM {target} ORDER BY msg").collect() == [("keep", "x"), ("new", None)]
    delta_jvm_spark.sql(f"INSERT OVERWRITE {target} PARTITION (p = NULL) VALUES ('spark')")
    assert spark.table(table).orderBy("msg").collect() == [("keep", "x"), ("spark", None)]


@pytest.mark.integration
def test_insert_static_partition_delta_spark_interop(spark, delta_jvm_spark, tmp_path, partition_table):
    path = escape_sql_identifier(str(tmp_path))
    delta_jvm_spark.sql("SELECT * FROM VALUES ('old', 1), ('keep', 2) AS t(msg, id)").write.format("delta").partitionBy(
        "id"
    ).save(str(tmp_path))
    table = partition_table("USING delta")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
    spark.sql(f"INSERT OVERWRITE {table} PARTITION (id = 1) SELECT msg FROM {table} WHERE id = 2")
    assert delta_jvm_spark.sql(f"SELECT * FROM delta.`{path}` ORDER BY id").collect() == [("keep", 1), ("keep", 2)]
    delta_jvm_spark.sql(f"INSERT OVERWRITE delta.`{path}` PARTITION (id = 2) VALUES ('spark')")
    assert spark.table(table).orderBy("id").collect() == [("keep", 1), ("spark", 2)]


@pytest.mark.parametrize(
    ("clause", "query", "error"),
    [
        ("id = 1", "(ID) SELECT 2", "static partition column"),
        ("id = 1", "BY NAME SELECT 'bad' AS msg, 2 AS id", "static partition column"),
        ("id = 1", "SELECT 2, 'bad'", "input columns"),
        ("id = 'bad'", "SELECT 'bad'", "[Cc]ast|[Pp]ars"),
        ("id = 1.5", "SELECT 'bad'", "[Cc]ast|[Pp]ars"),
        ("id = msg", "SELECT 'bad'", "literal"),
    ],
)
def test_invalid_static_partition_preserves_state(spark, tmp_path, partition_table, clause, query, error):
    table = partition_table()
    spark.sql(f"INSERT INTO {table} VALUES (1, 'keep')")
    with _reject_unchanged(spark, table, tmp_path, error):
        spark.sql(f"INSERT OVERWRITE {table} PARTITION ({clause}) {query}")


def test_insert_dynamic_partition_column_omission_is_not_unresolved_input(spark, tmp_path, partition_table):
    table = partition_table()
    spark.sql(f"INSERT INTO {table} VALUES (1, 'old'), (2, 'keep')")
    schema = spark.table(table).schema
    with _reject_unchanged(spark, table, tmp_path, "msg"):
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (id) (msg) SELECT msg FROM (SELECT 1 AS id)")
    spark.sql(f"INSERT OVERWRITE {table} PARTITION (id) (id) SELECT 1")
    assert spark.table(table).orderBy("id").collect() == [(1, None), (2, "keep")]
    assert spark.table(table).schema == schema
    spark.sql(f"INSERT INTO {table} PARTITION (id) SELECT 1, 'appended'")
    assert spark.table(table).orderBy("id", "msg").collect() == [(1, None), (1, "appended"), (2, "keep")]


@pytest.mark.parametrize(
    ("clause", "partition_by", "error"),
    [
        ("unknown", "id, part", "non-partition column: unknown"),
        ("msg", "id, part", "non-partition column: msg"),
        ("id, ID", "id, part", "duplicate partition column"),
        ("id = 1, ID", "id, part", "duplicate partition column"),
        ("msg = 'a'", "id, part", "non-partition column: msg"),
        ("id", "", "non-partition column: id"),
    ],
)
def test_insert_partition_clause_failure_preserves_state(spark, tmp_path, partition_table, clause, partition_by, error):
    partitioning = f"PARTITIONED BY ({partition_by})" if partition_by else ""
    table = partition_table(f"(id INT, msg STRING, part STRING) USING delta {partitioning}")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'old', 'a'), (2, 'keep', 'b')")
    with _reject_unchanged(spark, table, tmp_path, error):
        spark.sql(f"INSERT OVERWRITE {table} PARTITION ({clause}) SELECT 3, 'new', 'c'")


def test_insert_partition_clause_keeps_unsupported_provider_rejected(spark, tmp_path, partition_table):
    # Iceberg represents a provider that does not support PARTITION clauses in INSERT.
    table = partition_table("(id INT, msg STRING) USING iceberg PARTITIONED BY (id)")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'old')")
    with _reject_unchanged(spark, table, tmp_path, "PARTITION for write"):
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (id) SELECT 2, 'new'")


@pytest.mark.parametrize("global_view", [False, True], ids=["local-query", "global-using"])
def test_insert_partition_clause_rejects_temporary_views(spark, tmp_path, partition_table, global_view):
    # Cover local shadowing and global qualification; both definitions use the temporary-view guard.
    table = partition_table()
    spark.sql(f"INSERT INTO {table} VALUES (1, 'old')")
    definition = (
        f"USING delta OPTIONS (path '{escape_sql_string_literal(str(tmp_path))}')"
        if global_view
        else "AS SELECT 0 AS id, 'view' AS msg"
    )
    spark.sql(f"CREATE {'GLOBAL ' if global_view else ''}TEMPORARY VIEW {table} {definition}")
    try:
        target = f"global_temp.{table}" if global_view else table
        with _reject_unchanged(spark, target, tmp_path, "PARTITION for writes to temporary views"):
            spark.sql(f"INSERT OVERWRITE {target} PARTITION (id) SELECT 2, 'new'")
        assert spark.read.format("delta").load(str(tmp_path)).collect() == [(1, "old")]
    finally:
        if global_view:
            spark.catalog.dropGlobalTempView(table)
        else:
            spark.catalog.dropTempView(table)


def test_insert_partition_clause_uses_registered_delta_metadata(spark, tmp_path, partition_table):
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
    spark.createDataFrame([("old", 1)], "msg STRING, `Part.Id` INT").write.format("delta").partitionBy("Part.Id").save(
        str(tmp_path)
    )
    table = partition_table("USING delta")
    spark.sql(f"INSERT OVERWRITE {table} PARTITION (`Part.Id`) SELECT 'new', 2")
    assert spark.table(table).select("`Part.Id`", "msg").collect() == [(2, "new")]


def test_insert_partition_clause_uses_canonical_ctas_metadata(spark, tmp_path, partition_table):
    table = partition_table("USING delta PARTITIONED BY (ID)", "AS SELECT 1 AS id, 'old' AS msg")
    spark.conf.set("spark.sql.caseSensitive", "true")
    with _reject_unchanged(spark, table, tmp_path, "non-partition column: ID"):
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (ID) SELECT 1, 'bad'")
    spark.sql(f"INSERT OVERWRITE {table} PARTITION (id) SELECT 1, 'new'")
    assert spark.table(table).select("id", "msg").collect() == [(1, "new")]


def test_insert_partition_clause_unicode_resolution(spark, tmp_path, partition_table):
    table = partition_table("(`É` INT, msg STRING) USING delta PARTITIONED BY (`É`)")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'old')")
    spark.sql(f"INSERT OVERWRITE {table} PARTITION (`é`) SELECT 1, 'new'")
    assert spark.table(table).select("É", "msg").collect() == [(1, "new")]
    with _reject_unchanged(spark, table, tmp_path, "duplicate partition column"):
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (`É`, `é`) SELECT 1, 'bad'")
    spark.conf.set("spark.sql.caseSensitive", "true")
    with _reject_unchanged(spark, table, tmp_path, "non-partition column: é"):
        spark.sql(f"INSERT OVERWRITE {table} PARTITION (`é`) SELECT 1, 'bad'")


@pytest.mark.parametrize("operation", ["INSERT INTO", "INSERT OVERWRITE"])
def test_insert_partition_clause_requires_existing_table(spark, operation):
    table = "missing_partition_clause"
    assert not spark.catalog.tableExists(table)
    with pytest.raises(Exception, match="TABLE_OR_VIEW_NOT_FOUND"):
        spark.sql(f"{operation} {table} PARTITION (id) SELECT 1 AS id, 'new' AS msg")
    assert not spark.catalog.tableExists(table)


@pytest.mark.parametrize("mapped", [False, True])
@pytest.mark.parametrize("api", ["option", "v2"])
def test_dynamic_overwrite_replaces_only_written_partitions(spark, tmp_path, mapped, api):
    table = "dynamic_delta"
    properties = "'delta.columnMapping.mode'='name'," if mapped else ""
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, part STRING) USING delta PARTITIONED BY (part) "
            f"LOCATION '{escape_sql_string_literal(str(tmp_path))}' TBLPROPERTIES ({properties}'delta.enableChangeDataFeed'='true')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b'), (3, NULL), (4, 'a')")
        replacement = spark.createDataFrame([(10, "a"), (30, None)], "id INT, part STRING")
        if api == "option":
            replacement.write.format("delta").mode("overwrite").option("partitionOverwriteMode", "dynamic").save(
                str(tmp_path)
            )
        else:
            replacement.writeTo(table).overwritePartitions()
        assert [tuple(r) for r in spark.table(table).orderBy("id").collect()] == [(2, "b"), (10, "a"), (30, None)]
        logs = sorted((tmp_path / "_delta_log").glob("*.json"))
        actions = [json.loads(line) for line in logs[-1].read_text().splitlines()]
        info = next(a["commitInfo"] for a in actions if "commitInfo" in a)
        assert info["operation"] == "WRITE"
        assert info["operationParameters"]["mode"] == "Overwrite"
        changes = (
            spark.read.format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", int(logs[-1].stem))
            .load(str(tmp_path))
        )
        assert sorted((r.id, r["_change_type"]) for r in changes.collect()) == [
            (1, "delete"),
            (3, "delete"),
            (4, "delete"),
            (10, "insert"),
            (30, "insert"),
        ]
        spark.createDataFrame([], "id INT, part STRING").writeTo(table).overwritePartitions()
        assert [r.id for r in spark.table(table).orderBy("id").collect()] == [2, 10, 30]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_dynamic_overwrite_rejects_schema_replacement_and_append_only(spark, tmp_path):
    spark.createDataFrame([(1, "a")], "id INT, part STRING").write.format("delta").option(
        "delta.appendOnly", "true"
    ).partitionBy("part").save(str(tmp_path))
    writer = spark.createDataFrame([(2, "a")], "id INT, part STRING").write.format("delta").mode("overwrite")
    with pytest.raises(Exception, match="overwriteSchema"):
        writer.option("partitionOverwriteMode", "dynamic").option("overwriteSchema", "true").save(str(tmp_path))
    with pytest.raises(Exception, match=r"[Aa]ppend.only|appendOnly"):
        spark.createDataFrame([(2, "a")], "id INT, part STRING").write.format("delta").mode("overwrite").option(
            "partitionOverwriteMode", "dynamic"
        ).save(str(tmp_path))
    assert [r.id for r in spark.read.format("delta").load(str(tmp_path)).collect()] == [1]


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_session_dynamic_overwrite_and_explicit_static_override(spark, tmp_path, fmt):
    table = "session_dynamic"
    key = "spark.sql.sources.partitionOverwriteMode"
    previous = spark.conf.get(key)
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, part STRING) USING {fmt} PARTITIONED BY (part) LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
        spark.conf.set(key, "dynamic")
        spark.sql(f"INSERT OVERWRITE {table} VALUES (3, 'a')")
        assert [r.id for r in spark.table(table).orderBy("id").collect()] == [2, 3]
        option = "partitionOverwriteMode" if fmt == "delta" else "overwrite-mode"
        spark.createDataFrame([(4, "a")], "id INT, part STRING").write.format(fmt).mode("overwrite").option(
            option, "static"
        ).save(str(tmp_path))
        assert [r.id for r in spark.table(table).collect()] == [4]
    finally:
        spark.conf.set(key, previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_dynamic_mode_on_unpartitioned_table_allows_schema_replacement(spark, tmp_path):
    spark.createDataFrame([(1,)], "id INT").write.format("delta").save(str(tmp_path))
    spark.createDataFrame([(2, "new")], "id INT, value STRING").write.format("delta").mode("overwrite").option(
        "partitionOverwriteMode", "dynamic"
    ).option("overwriteSchema", "true").save(str(tmp_path))
    assert [tuple(r) for r in spark.read.format("delta").load(str(tmp_path)).collect()] == [(2, "new")]


@pytest.mark.parametrize(
    ("partition_type", "first", "second"),
    [
        ("DOUBLE", "1.0", "2.0"),
        ("FLOAT", "1.0", "2.0"),
        ("TIMESTAMP", "TIMESTAMP '2024-01-01 01:02:03.000100'", "TIMESTAMP '2024-01-02 00:00:00'"),
        ("TIMESTAMP_NTZ", "TIMESTAMP_NTZ '2024-01-01 01:02:03.000100'", "TIMESTAMP_NTZ '2024-01-02 00:00:00'"),
    ],
)
@pytest.mark.parametrize("mapping", ["none", "name"])
@pytest.mark.integration
def test_dynamic_overwrite_matches_spark_partition_values(
    spark, delta_jvm_spark, tmp_path, partition_type, first, second, mapping
):
    delta_jvm_spark.sql(
        f"SELECT 1 AS id, CAST({first} AS {partition_type}) AS part "
        f"UNION ALL SELECT 2, CAST({second} AS {partition_type})"
    ).coalesce(1).write.format("delta").partitionBy("part").option("delta.columnMapping.mode", mapping).save(
        str(tmp_path)
    )
    assert [r.id for r in spark.read.format("delta").load(str(tmp_path)).orderBy("id").collect()] == [1, 2]

    spark.sql(f"SELECT 3 AS id, CAST({first} AS {partition_type}) AS part").write.format("delta").mode(
        "overwrite"
    ).option("partitionOverwriteMode", "dynamic").save(str(tmp_path))

    assert [r.id for r in spark.read.format("delta").load(str(tmp_path)).orderBy("id").collect()] == [2, 3]
    assert [r.id for r in delta_jvm_spark.sql(f"SELECT id FROM delta.`{tmp_path}` ORDER BY id").collect()] == [2, 3]


@pytest.mark.parametrize(
    ("initial_type", "updated_type", "new_value"),
    [("INT", "BIGINT", 3000000000), ("FLOAT", "DOUBLE", 1.00000001)],
)
def test_dynamic_overwrite_uses_widened_partition_type(spark, tmp_path, initial_type, updated_type, new_value):
    initial_value = 1 if initial_type == "INT" else 1.0
    spark.createDataFrame([(1, initial_value)], f"id INT, part {initial_type}").write.format("delta").partitionBy(
        "part"
    ).option("delta.enableTypeWidening", "true").save(str(tmp_path))
    spark.createDataFrame([(2, new_value)], f"id INT, part {updated_type}").write.format("delta").mode(
        "overwrite"
    ).option("partitionOverwriteMode", "dynamic").option("mergeSchema", "true").save(str(tmp_path))

    result = spark.read.format("delta").load(str(tmp_path))
    assert result.schema["part"].dataType.simpleString() == updated_type.lower()
    assert [r.id for r in result.orderBy("id").collect()] == [1, 2]


@pytest.mark.parametrize("partition_type", ["FLOAT", "DOUBLE"])
@pytest.mark.parametrize(("initial_zero", "replacement_zero"), [("-0.0", "0.0"), ("0.0", "-0.0")])
@pytest.mark.parametrize("mapping", ["none", "name"])
def test_dynamic_overwrite_matches_signed_zero_partitions(
    spark, tmp_path, partition_type, initial_zero, replacement_zero, mapping
):
    spark.sql(
        f"SELECT 1 AS id, CAST('{initial_zero}' AS {partition_type}) AS part "
        f"UNION ALL SELECT 2, CAST(1 AS {partition_type})"
    ).write.format("delta").partitionBy("part").option("delta.columnMapping.mode", mapping).save(str(tmp_path))
    logs = sorted((tmp_path / "_delta_log").glob("*.json"))
    initial_adds = [json.loads(line)["add"] for line in logs[0].read_text().splitlines() if "add" in json.loads(line)]
    zero_paths = {add["path"] for add in initial_adds if float(next(iter(add["partitionValues"].values()))) == 0.0}

    spark.sql(f"SELECT 3 AS id, CAST('{replacement_zero}' AS {partition_type}) AS part").write.format("delta").mode(
        "overwrite"
    ).option("partitionOverwriteMode", "dynamic").save(str(tmp_path))

    result = spark.read.format("delta").load(str(tmp_path))
    assert [r.id for r in result.orderBy("id").collect()] == [2, 3]
    latest_log = sorted((tmp_path / "_delta_log").glob("*.json"))[-1]
    removes = [
        json.loads(line)["remove"] for line in latest_log.read_text().splitlines() if "remove" in json.loads(line)
    ]
    assert {remove["path"] for remove in removes} == zero_paths
