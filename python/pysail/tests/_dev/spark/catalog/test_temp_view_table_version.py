# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

"""End-to-end tests for per-statement catalog lookup/snapshot consistency and temporary view refresh."""

from __future__ import annotations

import time
import uuid
from functools import partial

import pytest
from pyspark.sql.functions import col, udf
from pyspark.sql.types import IntegerType, StructField, StructType

from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.common import is_jvm_spark
from pysail.tests._dev.spark.catalog.temp_view_utils import (
    COLUMNS_CHANGED,
    FORMATS,
    KINDS,
    LAKE_FORMATS,
    NOT_FOUND,
    create_view,
    drop_view,
    error,
    rows,
)

pytestmark = pytest.mark.skipif(is_jvm_spark(), reason="Sail only: Delta Lake and Iceberg tables in the memory catalog")


@pytest.fixture(scope="module")
def remote():
    with spark_connect_server() as server:
        yield server.remote


@pytest.fixture(scope="module")
def observer(spark, remote):
    """Returns another session of the server of `spark`."""
    with spark_session_factory(remote) as sessions:
        session = sessions.create()
        assert session.session_id != spark.session_id
        yield session


@pytest.fixture
def table(tables, request):
    return tables(request.param)


# ---------------------------------------------------------------------------
# Fresh snapshots, DML visibility & intra-statement consistency
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("table", FORMATS, indirect=True)
@pytest.mark.parametrize("kind", KINDS)
def test_view_reads_the_rows_committed_after_its_creation(spark, table, kind):
    table.insert("(1)")
    view = table.create_view(kind)
    assert rows(spark, f"SELECT * FROM {view}") == [(1,)]
    table.insert("(2)")
    assert rows(spark, f"SELECT * FROM {view}") == [(1,), (2,)]
    # The view and the table are read at one version of the table.
    joined = f"SELECT v.id, t.id FROM {view} v FULL OUTER JOIN {table.name} t ON v.id = t.id"
    assert rows(spark, joined) == [(1, 1), (2, 2)]
    assert rows(spark, f"SELECT (SELECT count(*) FROM {view}), (SELECT count(*) FROM {table.name})") == [(2, 2)]
    table.insert("(3)")
    assert rows(spark, f"SELECT count(*) FROM {view} a JOIN {view} b ON a.id = b.id") == [(3,)]


@pytest.mark.parametrize("fmt", LAKE_FORMATS)
@pytest.mark.parametrize("kind", ["sv", "dv", "gv", "dgv"])
def test_view_sees_overwrite_update_delete_merge_and_truncate(spark, tables, fmt, kind):
    t = tables(fmt, "id INT, v STRING")
    t.insert("(1, 'a'), (2, 'b')")
    view = t.create_view(kind)
    assert rows(spark, f"SELECT * FROM {view}") == [(1, "a"), (2, "b")]

    spark.sql(f"INSERT OVERWRITE {t.name} VALUES (1, 'x'), (3, 'c')")
    assert rows(spark, f"SELECT * FROM {view}") == [(1, "x"), (3, "c")]

    spark.sql(f"UPDATE {t.name} SET v = 'y' WHERE id = 1")
    assert rows(spark, f"SELECT * FROM {view}") == [(1, "y"), (3, "c")]

    spark.sql(f"DELETE FROM {t.name} WHERE id = 3")
    assert rows(spark, f"SELECT * FROM {view}") == [(1, "y")]

    spark.sql(
        f"MERGE INTO {t.name} target USING (SELECT 1 AS id, 'z' AS v UNION ALL SELECT 4 AS id, 'd' AS v) src "
        f"ON target.id = src.id "
        f"WHEN MATCHED THEN UPDATE SET v = src.v "
        f"WHEN NOT MATCHED THEN INSERT (id, v) VALUES (src.id, src.v)"
    )
    assert rows(spark, f"SELECT * FROM {view}") == [(1, "z"), (4, "d")]

    spark.sql(f"TRUNCATE TABLE {t.name}")
    assert rows(spark, f"SELECT * FROM {view}") == []


@pytest.mark.parametrize("table", FORMATS, indirect=True)
@pytest.mark.parametrize("kind", ["sv", "dv", "dgv"])
def test_view_reads_fresh_rows_through_volatile_cte_and_subqueries(spark, table, kind):
    table.insert("(1)")
    query = (
        f"WITH c AS (SELECT id, rand() AS r FROM {table.name}) "
        f"SELECT a.id, a.r = b.r AS same_r FROM c a JOIN c b ON a.id = b.id"
    )
    view = table.create_view(kind, query)
    assert rows(spark, f"SELECT * FROM {view}") == [(1, True)]
    table.insert("(2)")
    assert rows(spark, f"SELECT * FROM {view}") == [(1, True), (2, True)]


@pytest.mark.parametrize("fmt", FORMATS)
@pytest.mark.parametrize("kind", ["sv", "dv", "gv"])
def test_view_over_nested_view_and_database_switch(spark, tmp_path, fmt, kind):
    databases = [f"db_{uuid.uuid4().hex}" for _ in range(2)]
    previous = spark.catalog.currentDatabase()
    views = []
    try:
        for i, db in enumerate(databases, start=1):
            spark.sql(f"CREATE DATABASE {db}")
            spark.sql(f"CREATE TABLE {db}.t (id INT) USING {fmt} LOCATION '{tmp_path / db}'")
            spark.sql(f"INSERT INTO {db}.t VALUES ({i})")
        spark.catalog.setCurrentDatabase(databases[0])
        v1 = create_view(spark, kind, "SELECT id FROM t")
        v2 = create_view(spark, kind, f"SELECT id + 10 AS id FROM {v1}")
        views.extend([v1, v2])
        spark.catalog.setCurrentDatabase(databases[1])
        # Views stay bound to db0.t even after USE DATABASE db1.
        assert rows(spark, f"SELECT * FROM {v1}") == [(1,)]
        assert rows(spark, f"SELECT * FROM {v2}") == [(11,)]
        spark.sql(f"INSERT INTO {databases[0]}.t VALUES (2)")
        assert rows(spark, f"SELECT * FROM {v1}") == [(1,), (2,)]
        assert rows(spark, f"SELECT * FROM {v2}") == [(11,), (12,)]
        # Dropping v1 does not break v2 (V2Reference leaf was captured in v2).
        drop_view(spark, v1)
        views.remove(v1)
        assert rows(spark, f"SELECT * FROM {v2}") == [(11,), (12,)]
    finally:
        spark.catalog.setCurrentDatabase(previous)
        for v in views:
            drop_view(spark, v)
        for db in databases:
            spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


@pytest.mark.spark(version=">=4", reason="Uses DataFrame arguments in spark.sql()")
@pytest.mark.parametrize("fmt", LAKE_FORMATS)
def test_sql_view_with_dataframe_parameter_refreshes_table(spark, tables, fmt):
    t = tables(fmt, "id INT")
    t.insert("(1)")
    view = f"param_v_{uuid.uuid4().hex}"
    try:
        spark.sql(f"CREATE TEMPORARY VIEW {view} AS SELECT id FROM {{df}}", df=spark.table(t.name))
        assert rows(spark, f"SELECT * FROM {view}") == [(1,)]
        t.insert("(2)")
        assert rows(spark, f"SELECT * FROM {view}") == [(1,), (2,)]
    finally:
        drop_view(spark, view)


# ---------------------------------------------------------------------------
# Schema validation (ALLOW_NEW_TOP_LEVEL_FIELDS)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("fmt", FORMATS)
@pytest.mark.parametrize("kind", KINDS)
def test_view_allows_extra_top_level_reordered_case_renamed_and_comment_changes(spark, tables, fmt, kind):
    t = tables(fmt, "a INT, b STRING")
    t.insert("(1, 'x')")
    view = t.create_view(kind, f"SELECT * FROM {t.name}")
    assert rows(spark, f"SELECT * FROM {view}") == [(1, "x")]

    # Extra top-level column + reordered columns + case-only column rename + comment change.
    t.recreate("extra DOUBLE, B STRING COMMENT 'label', A INT", values="(9.5, 'y', 2)")
    assert rows(spark, f"SELECT * FROM {view}") == [(2, "y")]
    assert spark.table(view).columns == ["a", "b"]


@pytest.mark.parametrize("fmt", LAKE_FORMATS)
@pytest.mark.parametrize("kind", ["sv", "dv", "dgv"])
@pytest.mark.parametrize(
    ("init_ddl", "new_ddl", "vals", "reason"),
    [
        ("a INT, b STRING", "a INT", "(1)", "dropped_unread_column"),
        ("a INT, b STRING", "a INT, c STRING", "(1, 'x')", "renamed_unread_column"),
        ("a INT, b INT", "a INT, b BIGINT", "(1, 2)", "widened_unread_column"),
        ("a INT, b INT NOT NULL", "a INT, b INT", "(1, 2)", "not_null_to_null_unread"),
        ("a INT, b INT", "a INT, b INT NOT NULL", "(1, 2)", "null_to_not_null_unread"),
        (
            "a INT, s STRUCT<x: INT>",
            "a INT, s STRUCT<x: INT, y: INT>",
            "(1, named_struct('x', 1, 'y', 2))",
            "added_nested_struct_field_unread",
        ),
        (
            "a INT, s STRUCT<x: INT, y: STRING>",
            "a INT, s STRUCT<y: STRING, x: INT>",
            "(1, named_struct('y', 'k', 'x', 2))",
            "reordered_nested_struct_field_unread",
        ),
    ],
)
def test_view_rejects_incompatible_schema_changes_even_on_unread_columns(
    spark, tables, fmt, kind, init_ddl, new_ddl, vals, reason
):
    t = tables(fmt, init_ddl)
    view = t.create_view(kind, f"SELECT a FROM {t.name}")
    t.recreate(new_ddl, values=vals)
    msg = error(spark, f"SELECT * FROM {view}")
    assert COLUMNS_CHANGED in msg, f"{reason}: {msg}"


def test_view_allows_format_swap_preserving_spark_string_schema(spark, tables):
    # Delta uses Utf8 while Parquet uses Utf8View for STRING; recreating with identical Spark
    # schema across formats should cast cleanly back to the stored Arrow schema.
    t = tables("delta", "id INT, name STRING")
    t.insert("(1, 'alice')")
    view = t.create_view("sv", f"SELECT * FROM {t.name}")
    assert rows(spark, f"SELECT * FROM {view}") == [(1, "alice")]
    t.recreate("id INT, name STRING", values="(2, 'bob')", fmt="parquet")
    assert rows(spark, f"SELECT * FROM {view}") == [(2, "bob")]


# ---------------------------------------------------------------------------
# Dropped tables, nested struct renames, and format-mismatch enforcement
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("fmt", FORMATS)
@pytest.mark.parametrize("kind", ["sv", "dv", "gv", "dgv"])
def test_dropped_table_fails_collect_schema_columns_and_pivot(spark, tables, fmt, kind):
    t = tables(fmt, "id INT")
    t.insert("(1)")
    view = t.create_view(kind, f"SELECT id FROM {t.name}")
    spark.sql(f"DROP TABLE {t.name}")
    for action in (
        lambda: spark.table(view).collect(),
        lambda: spark.table(view).schema,
        lambda: spark.table(view).columns,
        lambda: spark.table(view).groupBy().pivot("id").count().columns,
    ):
        with pytest.raises(Exception) as exc:  # noqa: PT011
            action()
        assert NOT_FOUND in str(exc.value)
    # Recreating the table makes the view work again.
    t.create("id INT")
    t.insert("(42)")
    assert rows(spark, f"SELECT * FROM {view}") == [(42,)]


def test_delta_cdf_temp_view_refreshes_and_reports_format_mismatch(spark, tables):
    t = tables("delta", "id INT", properties=" TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
    t.insert("(1)")
    view = t.create_view("sv", f"SELECT id, _change_type FROM table_changes('{t.name}', 0)")
    assert rows(spark, f"SELECT * FROM {view}") == [(1, "insert")]
    t.insert("(2)")
    assert rows(spark, f"SELECT * FROM {view}") == [(1, "insert"), (2, "insert")]
    # Join table_changes with the base table in the same statement.
    joined = f"SELECT a.id, b._change_type FROM {t.name} a JOIN {view} b ON a.id = b.id"
    assert rows(spark, joined) == [(1, "insert"), (2, "insert")]
    # Replacing with a Parquet table reports "is not a delta table".
    t.recreate("id INT", fmt="parquet")
    msg = error(spark, f"SELECT * FROM {view}")
    assert "is not a delta table" in msg.lower(), msg
    assert "is not an delta table" not in msg.lower(), msg


@pytest.mark.parametrize("fmt", LAKE_FORMATS)
def test_view_handles_nested_struct_case_only_rename(spark, tables, fmt):
    t = tables(
        fmt,
        "s STRUCT<x: INT>, s_nn STRUCT<x: INT> NOT NULL, arr ARRAY<STRUCT<x: INT>>, mp MAP<STRING, STRUCT<x: INT>>",
    )
    t.insert(
        "(named_struct('x', 1), named_struct('x', 2), array(named_struct('x', 3)), map('k', named_struct('x', 4)))"
    )
    view = t.create_view("sv", f"SELECT s.x AS sx, s_nn.x AS snnx, arr[0].x AS ax, mp['k'].x AS mx FROM {t.name}")
    assert rows(spark, f"SELECT * FROM {view}") == [(1, 2, 3, 4)]

    t.recreate(
        "s STRUCT<X: INT>, s_nn STRUCT<X: INT> NOT NULL, arr ARRAY<STRUCT<X: INT>>, mp MAP<STRING, STRUCT<X: INT>>",
        values="(named_struct('X', 10), named_struct('X', 20), array(named_struct('X', 30)), map('k', named_struct('X', 40)))",
    )
    assert rows(spark, f"SELECT * FROM {view}") == [(10, 20, 30, 40)]


@pytest.mark.parametrize("fmt", ["delta", "parquet", "arrow"])
def test_view_preserves_and_clears_top_level_column_metadata(spark, tmp_path, fmt):
    t_clear = f"t_meta_clear_{uuid.uuid4().hex}"
    vs_clear = f"vs_meta_clear_{uuid.uuid4().hex}"
    vd_clear = f"vd_meta_clear_{uuid.uuid4().hex}"
    v2_clear = f"v2_meta_clear_{uuid.uuid4().hex}"
    t_keep = f"t_meta_keep_{uuid.uuid4().hex}"
    vs_keep = f"vs_meta_keep_{uuid.uuid4().hex}"
    vd_keep = f"vd_meta_keep_{uuid.uuid4().hex}"
    try:
        # Direction 1: SQL DDL table without metadata -> recreate with comment metadata ->
        # views must keep `{}` (no metadata leak).
        spark.sql(f"CREATE TABLE {t_clear} (id INT) USING {fmt} LOCATION '{tmp_path / t_clear}'")
        spark.sql(f"INSERT INTO {t_clear} VALUES (1)")
        spark.sql(f"CREATE TEMPORARY VIEW {vs_clear} AS SELECT id FROM {t_clear}")
        spark.table(t_clear).createOrReplaceTempView(vd_clear)

        spark.sql(f"DROP TABLE {t_clear}")
        (
            spark.createDataFrame(
                [(2,)],
                StructType([StructField("id", IntegerType(), True, {"comment": "updated"})]),
            )
            .write.format(fmt)
            .option("path", str(tmp_path / f"{t_clear}_v2"))
            .saveAsTable(t_clear)
        )

        assert spark.table(t_clear).schema["id"].metadata == {"comment": "updated"}
        assert spark.table(vs_clear).schema["id"].metadata == {}
        assert spark.table(vd_clear).schema["id"].metadata == {}
        assert rows(spark, f"SELECT * FROM {vs_clear}") == [(2,)]
        assert rows(spark, f"SELECT * FROM {vd_clear}") == [(2,)]
        assert rows(spark, f"SELECT COUNT(*) FROM {vs_clear}") == [(1,)]
        assert rows(spark, f"SELECT id FROM {vs_clear} WHERE id > 0") == [(2,)]

        # Nested view created over `vs_clear` after `t_clear` gained comment must also stay `{}`.
        spark.sql(f"CREATE TEMPORARY VIEW {v2_clear} AS SELECT id FROM {vs_clear}")
        assert spark.table(v2_clear).schema["id"].metadata == {}
        assert rows(spark, f"SELECT * FROM {v2_clear}") == [(2,)]

        # Direction 2: table with comment metadata -> recreate via SQL DDL without metadata ->
        # views must preserve the original comment metadata.
        (
            spark.createDataFrame(
                [(10,)],
                StructType([StructField("id", IntegerType(), True, {"comment": "original"})]),
            )
            .write.format(fmt)
            .option("path", str(tmp_path / t_keep))
            .saveAsTable(t_keep)
        )
        spark.sql(f"CREATE TEMPORARY VIEW {vs_keep} AS SELECT id FROM {t_keep}")
        spark.table(t_keep).createOrReplaceTempView(vd_keep)

        spark.sql(f"DROP TABLE {t_keep}")
        keep_v2_path = tmp_path / f"{t_keep}_v2"
        spark.sql(f"CREATE TABLE {t_keep} (id INT) USING {fmt} LOCATION '{keep_v2_path}'")
        spark.sql(f"INSERT INTO {t_keep} VALUES (20)")

        assert spark.table(t_keep).schema["id"].metadata == {}
        assert spark.table(vs_keep).schema["id"].metadata == {"comment": "original"}
        assert spark.table(vd_keep).schema["id"].metadata == {"comment": "original"}
        assert rows(spark, f"SELECT * FROM {vs_keep}") == [(20,)]
        assert rows(spark, f"SELECT * FROM {vd_keep}") == [(20,)]
    finally:
        for view in (v2_clear, vs_clear, vd_clear, vs_keep, vd_keep):
            spark.sql(f"DROP VIEW IF EXISTS {view}")
        for tbl in (t_clear, t_keep):
            spark.sql(f"DROP TABLE IF EXISTS {tbl}")


def test_view_handles_nested_empty_struct_rename(spark, tmp_path):
    tbl = f"t_empty_struct_{uuid.uuid4().hex}"
    view = f"v_empty_struct_{uuid.uuid4().hex}"
    try:
        (
            spark.sql("SELECT named_struct('a', struct()) AS s")
            .write.format("arrow")
            .option("path", str(tmp_path / f"{tbl}_v1"))
            .saveAsTable(tbl)
        )
        spark.sql(f"CREATE TEMPORARY VIEW {view} AS SELECT s FROM {tbl}")
        before = spark.table(view).collect()
        assert len(before) == 1
        assert before[0].s.asDict() == {"a": before[0].s.a}

        spark.sql(f"DROP TABLE {tbl}")
        (
            spark.sql("SELECT named_struct('A', struct()) AS s")
            .write.format("arrow")
            .option("path", str(tmp_path / f"{tbl}_v2"))
            .saveAsTable(tbl)
        )
        after = spark.table(view).collect()
        assert len(after) == 1
        assert list(after[0].s.asDict().keys()) == ["a"]
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {view}")
        spark.sql(f"DROP TABLE IF EXISTS {tbl}")


@pytest.mark.parametrize("order", ["format_first", "plain_first"])
def test_view_preserves_format_required_across_shared_scans(spark, tables, order):
    t = tables("iceberg", "id INT")
    t.insert("(1)")
    df_req = spark.read.format("iceberg").load(t.name)
    df_plain = spark.table(t.name)
    combined = df_req.union(df_plain) if order == "format_first" else df_plain.union(df_req)
    view = t.create_view("dv", frame=combined)
    assert rows(spark, f"SELECT * FROM {view}") == [(1,), (1,)]

    t.recreate("id INT", values="(2)", fmt="parquet")
    msg = error(spark, f"SELECT * FROM {view}")
    assert "is not an iceberg table" in msg.lower(), msg


# ---------------------------------------------------------------------------
# Time travel, Iceberg metadata tables, lake path views, USING views
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("kind", ["sv", "dv", "gv", "dgv"])
def test_time_travel_view_stays_pinned_to_its_version(spark, tables, kind):
    t = tables("delta", "id INT")
    t.insert("(1)")
    t.insert("(2)")
    if kind in ("dv", "dgv"):
        frame = spark.read.option("versionAsOf", "1").table(t.name)
        view = t.create_view(kind, frame=frame)
    else:
        view = t.create_view(kind, f"SELECT * FROM {t.name} VERSION AS OF 1")
    assert rows(spark, f"SELECT * FROM {view}") == [(1,)]
    t.insert("(3)")
    assert rows(spark, f"SELECT * FROM {view}") == [(1,)]


@pytest.mark.parametrize("kind", ["sv", "dv"])
def test_view_over_iceberg_metadata_table_reads_current_snapshots(spark, tables, kind):
    t = tables("iceberg", "id INT")
    t.insert("(1)")
    view = t.create_view(kind, f"SELECT count(*) AS n FROM {t.name}.snapshots")
    assert rows(spark, f"SELECT * FROM {view}") == [(1,)]
    t.insert("(2)")
    assert rows(spark, f"SELECT * FROM {view}") == [(2,)]


PATH_KINDS = [*KINDS, "using"]
PATH_VIEWS = [(fmt, kind) for fmt in LAKE_FORMATS for kind in PATH_KINDS if (fmt, kind) != ("iceberg", "using")]


def create_path_view(spark, kind, fmt, path, version=None):
    if kind == "using":
        view = f"using_{uuid.uuid4().hex}"
        options = f"path '{path}'" + (f", versionAsOf '{version}'" if version is not None else "")
        spark.sql(f"CREATE TEMPORARY VIEW {view} USING {fmt} OPTIONS ({options})")
        return view
    query = f"SELECT * FROM {fmt}.`{path}`" + (f" VERSION AS OF {version}" if version is not None else "")
    reader = spark.read.format(fmt)
    if version is not None:
        reader = reader.option("versionAsOf", str(version))
    return create_view(spark, kind, query, reader.load(str(path)))


@pytest.mark.parametrize(("fmt", "kind"), PATH_VIEWS)
def test_view_over_lake_table_path_reads_rows_committed_after_creation(spark, tmp_path, fmt, kind):
    path = tmp_path / f"path_{fmt}_{kind}"
    spark.createDataFrame([(1,)], "id INT").write.format(fmt).save(str(path))
    view = create_path_view(spark, kind, fmt, path)
    try:
        assert rows(spark, f"SELECT * FROM {view}") == [(1,)]
        spark.createDataFrame([(2,)], "id INT").write.format(fmt).mode("append").save(str(path))
        assert rows(spark, f"SELECT * FROM {view}") == [(1,), (2,)]
    finally:
        drop_view(spark, view)


def test_view_over_delta_path_with_time_travel_stays_pinned(spark, tmp_path):
    path = tmp_path / "path_delta_tt"
    spark.createDataFrame([(1,)], "id INT").write.format("delta").save(str(path))
    spark.createDataFrame([(2,)], "id INT").write.format("delta").mode("append").save(str(path))
    view = create_path_view(spark, "sv", "delta", path, version=0)
    try:
        assert rows(spark, f"SELECT * FROM {view}") == [(1,)]
        spark.createDataFrame([(3,)], "id INT").write.format("delta").mode("append").save(str(path))
        assert rows(spark, f"SELECT * FROM {view}") == [(1,)]
    finally:
        drop_view(spark, view)


# ---------------------------------------------------------------------------
# Cross-session Global Temporary Views over session-local MemoryCatalogProvider
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("fmt", FORMATS)
@pytest.mark.parametrize("kind", ["gv", "dgv"])
def test_global_view_reads_fresh_rows_from_creating_sessions_memory_catalog(spark, observer, tables, fmt, kind):
    t = tables(fmt, "id INT")
    t.insert("(1)")
    view = t.create_view(kind)
    assert rows(observer, f"SELECT * FROM {view}") == [(1,)]
    t.insert("(2)")
    assert rows(observer, f"SELECT * FROM {view}") == [(1,), (2,)]
    # Same session reading both base table and global temp view shares lookup & snapshot.
    assert rows(spark, f"SELECT a.id, b.id FROM {t.name} a JOIN {view} b ON a.id = b.id") == [(1, 1), (2, 2)]


# ---------------------------------------------------------------------------
# Mid-statement planning concurrency hooks
# ---------------------------------------------------------------------------


def planning_hook(name, signals):
    from pyspark.sql.datasource import DataSource, DataSourceReader
    from pyspark.sql.types import IntegerType, StructField, StructType

    directory = str(signals)

    class Reader(DataSourceReader):
        def read(self, partition):  # noqa: ARG002
            yield (1,)

    class Hook(DataSource):
        @classmethod
        def name(cls):
            return name

        def schema(self):
            import pathlib
            import time as _time

            path = pathlib.Path(directory)
            if (path / "armed").exists():
                (path / "armed").unlink()
                (path / "fire").write_text("1")
                deadline = _time.time() + 60
                while not (path / "done").exists() and _time.time() < deadline:
                    _time.sleep(0.02)
            return StructType([StructField("h", IntegerType())])

        def reader(self, schema):  # noqa: ARG002
            return Reader()

    return Hook


def execution_hook(tmp_path):
    directory = str(tmp_path / "signals")

    @udf("int")
    def hook(x):
        import pathlib
        import time as _time

        path = pathlib.Path(directory)
        try:
            (path / "armed").unlink()
        except FileNotFoundError:
            return x
        (path / "fire").write_text("1")
        deadline = _time.time() + 60
        while not (path / "done").exists() and _time.time() < deadline:
            _time.sleep(0.02)
        return x

    return hook


@pytest.fixture
def run_while_planning(spark, tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    signals = tmp_path / "signals"
    signals.mkdir()
    name = f"hook_{uuid.uuid4().hex}"
    spark.dataSource.register(planning_hook(name, signals))
    spark.sql(f"CREATE TABLE hook USING {name}")

    def watch(action):
        deadline = time.time() + 60
        while not (signals / "fire").exists():
            if time.time() > deadline:
                pytest.fail("the statement did not reach the hook")
            time.sleep(0.02)
        (signals / "fire").unlink()
        try:
            action()
        finally:
            (signals / "done").write_text("1")

    def run(sql, action):
        (signals / "done").unlink(missing_ok=True)
        (signals / "armed").write_text("1")
        with ThreadPoolExecutor(max_workers=1) as executor:
            watched = executor.submit(watch, action)
            try:
                return sql() if callable(sql) else rows(spark, sql)
            finally:
                watched.result(60)

    yield run
    spark.sql("DROP TABLE IF EXISTS hook")


READS_AROUND_HOOK = (
    "SELECT (SELECT max(x) FROM {r}) AS a, (SELECT count(*) FROM hook) AS h, (SELECT max(x) FROM {r}) AS b"
)


@pytest.mark.spark(version=">=4", reason="Uses the Python DataSource API")
@pytest.mark.parametrize("change", ["replace_global", "drop_global", "replace_temporary", "drop_shadowing"])
def test_statement_reads_one_definition_of_a_view_changed_while_it_is_planned(
    spark, observer, tmp_path, run_while_planning, change
):
    name = f"v_{uuid.uuid4().hex}"
    if change == "replace_global":
        observer.sql(f"CREATE OR REPLACE GLOBAL TEMPORARY VIEW {name} AS SELECT 1 AS x")
        reference = f"global_temp.{name}"
        action = partial(observer.sql, f"CREATE OR REPLACE GLOBAL TEMPORARY VIEW {name} AS SELECT 2 AS x")
    elif change == "drop_global":
        observer.sql(f"CREATE OR REPLACE GLOBAL TEMPORARY VIEW {name} AS SELECT 1 AS x")
        reference = f"global_temp.{name}"
        action = partial(observer.sql, f"DROP VIEW global_temp.{name}")
    elif change == "replace_temporary":
        spark.sql(f"CREATE OR REPLACE TEMPORARY VIEW {name} AS SELECT 1 AS x")
        reference = name
        action = partial(spark.sql, f"CREATE OR REPLACE TEMPORARY VIEW {name} AS SELECT 2 AS x")
    else:
        spark.sql(f"CREATE TABLE {name} (x INT) USING parquet LOCATION '{tmp_path / name}'")
        spark.sql(f"INSERT INTO {name} VALUES (100)")
        spark.sql(f"CREATE OR REPLACE TEMPORARY VIEW {name} AS SELECT 1 AS x")
        reference = name
        action = partial(spark.sql, f"DROP VIEW {name}")
    try:
        assert run_while_planning(READS_AROUND_HOOK.format(r=reference), action) == [(1, 1, 1)]
    finally:
        observer.sql(f"DROP VIEW IF EXISTS global_temp.{name}")
        spark.sql(f"DROP VIEW IF EXISTS {name}")
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.spark(version=">=4", reason="Uses the Python DataSource API")
def test_statement_reads_one_table_of_a_name_when_the_database_changes_while_it_is_planned(
    spark, tmp_path, run_while_planning
):
    databases = [f"db_{uuid.uuid4().hex}" for _ in range(2)]
    previous = spark.catalog.currentDatabase()
    try:
        for value, database in enumerate(databases, start=1):
            spark.sql(f"CREATE DATABASE {database}")
            spark.sql(f"CREATE TABLE {database}.u (x INT) USING parquet LOCATION '{tmp_path / database}'")
            spark.sql(f"INSERT INTO {database}.u VALUES ({value})")
        spark.catalog.setCurrentDatabase(databases[0])
        statement = READS_AROUND_HOOK.format(r="u").replace("FROM hook", f"FROM {previous}.hook")
        assert run_while_planning(statement, partial(spark.catalog.setCurrentDatabase, databases[1])) == [(1, 1, 1)]
    finally:
        spark.catalog.setCurrentDatabase(previous)
        for database in databases:
            spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


@pytest.mark.spark(version=">=4", reason="Uses the Python DataSource API")
@pytest.mark.parametrize("statement", ["insert", "view"])
def test_statement_that_persists_its_reads_reads_one_definition_of_a_view(
    spark, observer, tmp_path, run_while_planning, statement
):
    # Use USING delta for the INSERT target (Delta writes emit Empty output, avoiding
    # PySpark UInt64 count batch issues).
    name = f"v_{uuid.uuid4().hex}"
    observer.sql(f"CREATE OR REPLACE GLOBAL TEMPORARY VIEW {name} AS SELECT 1 AS x")
    query = f"SELECT x FROM global_temp.{name} UNION ALL SELECT h FROM hook UNION ALL SELECT x FROM global_temp.{name}"
    action = partial(observer.sql, f"CREATE OR REPLACE GLOBAL TEMPORARY VIEW {name} AS SELECT 2 AS x")
    try:
        if statement == "insert":
            spark.sql(f"CREATE TABLE {name} (x INT) USING delta LOCATION '{tmp_path / name}'")
            run_while_planning(f"INSERT INTO {name} {query}", action)
        else:
            run_while_planning(f"CREATE TEMPORARY VIEW {name} AS {query}", action)
        assert rows(spark, f"SELECT * FROM {name}") == [(1,), (1,), (1,)]
    finally:
        observer.sql(f"DROP VIEW IF EXISTS global_temp.{name}")
        spark.sql(f"DROP VIEW IF EXISTS {name}")
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.spark(version=">=4", reason="Uses the Python DataSource API")
@pytest.mark.parametrize("mode", ["sql", "empty_sql", "dataframe", "replace_where"])
def test_self_reading_delta_overwrite_fails_cleanly_on_concurrent_append(
    spark, observer, tmp_path, run_while_planning, mode
):
    spark.sql(f"CREATE TABLE t (x INT) USING delta LOCATION '{tmp_path / 't'}'")
    try:
        if mode != "empty_sql":
            spark.sql("INSERT INTO t VALUES (1), (2)")

        def append_concurrent():
            observer.createDataFrame([(100,)], "x INT").write.format("delta").mode("append").save(str(tmp_path / "t"))

        def overwrite_df(**options):
            (
                spark.read.format("delta")
                .load(str(tmp_path / "t"))
                .crossJoin(spark.table("hook"))
                .select((col("x") + 10).alias("x"))
                .write.format("delta")
                .mode("overwrite")
                .options(**options)
                .save(str(tmp_path / "t"))
            )

        if mode == "sql":
            stmt = "INSERT OVERWRITE t SELECT x + 10 FROM t WHERE x < (SELECT count(*) + 100 FROM hook)"
        elif mode == "empty_sql":
            stmt = "INSERT OVERWRITE t SELECT x + 10 FROM t UNION ALL SELECT h + 20 FROM hook"
        elif mode == "dataframe":
            stmt = overwrite_df
        else:
            stmt = partial(overwrite_df, replaceWhere="x > 0")

        with pytest.raises(Exception, match=r"(?i)commit|version|conflict|max"):
            run_while_planning(stmt, append_concurrent)
        # Concurrent append (100) must NOT be silently lost!
        expected = [(100,)] if mode == "empty_sql" else [(1,), (2,), (100,)]
        assert rows(spark, spark.read.format("delta").load(str(tmp_path / "t"))) == expected
    finally:
        spark.sql("DROP TABLE IF EXISTS t")


@pytest.mark.spark(version=">=4", reason="Uses the Python DataSource API")
@pytest.mark.parametrize(
    "mode", ["sql", "empty_sql", "dataframe", "replace_where", "uri_query", "uri_fragment", "table_marker", "retention"]
)
def test_self_reading_iceberg_overwrite_fails_cleanly_on_concurrent_append(
    spark, observer, tmp_path, run_while_planning, mode
):
    spark.sql(f"CREATE TABLE t (x INT) USING iceberg LOCATION '{tmp_path / 't'}'")
    try:
        if mode != "empty_sql":
            spark.sql("INSERT INTO t VALUES (1), (2)")

        def append_concurrent():
            observer.createDataFrame([(100,)], "x INT").write.format("iceberg").mode("append").save(str(tmp_path / "t"))

        def overwrite_df(**options):
            path = tmp_path / "t"
            suffix = {"uri_query": "?alias=1", "uri_fragment": "#fragment"}.get(mode)
            source = path.as_uri() + suffix if suffix else str(path)
            (
                spark.read.format("iceberg")
                .load(source)
                .crossJoin(spark.table("hook"))
                .select((col("x") + 10).alias("x"))
                .write.format("iceberg")
                .mode("overwrite")
                .options(**options)
                .save(str(tmp_path / "t"))
            )

        if mode == "sql":
            stmt = "INSERT OVERWRITE t SELECT x + 10 FROM t, hook"
        elif mode == "empty_sql":
            stmt = "INSERT OVERWRITE t SELECT x + 10 FROM t UNION ALL SELECT h + 20 FROM hook"
        else:
            options = {
                "replace_where": {"replaceWhere": "x > 0"},
                "table_marker": {"table_type": "ICEBERG"},
                "retention": {"metadata.previous-versions-max": "2"},
            }
            stmt = partial(overwrite_df, **options.get(mode, {}))

        with pytest.raises(Exception, match=r"(?i)commit|snapshot|conflict"):
            run_while_planning(stmt, append_concurrent)
        # Concurrent append (100) must NOT be silently lost!
        expected = [(100,)] if mode == "empty_sql" else [(1,), (2,), (100,)]
        assert rows(spark, spark.read.format("iceberg").load(str(tmp_path / "t"))) == expected
    finally:
        spark.sql("DROP TABLE IF EXISTS t")


@pytest.mark.spark(version=">=4", reason="Uses the Python DataSource API")
@pytest.mark.parametrize(
    ("when", "statement", "expected"),
    [
        ("planned", "INSERT INTO t SELECT x + 10 FROM t, hook", [1, 2, 11, 12, 100]),
        ("running", "INSERT INTO t SELECT ehook(x) + 10 FROM t", [1, 2, 11, 12, 100]),
    ],
)
def test_iceberg_write_that_reads_its_table_commits_after_another_statement_appended(
    spark, tmp_path, run_while_planning, when, statement, expected
):
    if when == "running":
        spark.udf.register("ehook", execution_hook(tmp_path))
    spark.sql(f"CREATE TABLE t (x INT) USING iceberg LOCATION '{tmp_path / 't'}'")
    try:
        spark.sql("INSERT INTO t VALUES (1), (2)")
        run_while_planning(statement, lambda: spark.sql("INSERT INTO t VALUES (100)").collect())
        assert rows(spark, "SELECT * FROM t") == [(x,) for x in expected]
    finally:
        spark.sql("DROP TABLE IF EXISTS t")


def test_temp_view_preserves_case_sensitivity_across_join_orders(spark, tmp_path):
    delta_loc = tmp_path / "delta_cs"
    iceberg_loc = tmp_path / "iceberg_cs"
    prev_cs = spark.conf.get("spark.sql.caseSensitive", "false")
    try:
        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql(f"CREATE TABLE t_d (a INT) USING delta LOCATION '{delta_loc}'")
        spark.sql("INSERT INTO t_d VALUES (1)")
        spark.table("t_d").select("a").createOrReplaceTempView("v_d_ci")
        spark.read.format("delta").load(str(delta_loc)).select("a").createOrReplaceTempView("v_dp_ci")

        spark.conf.set("spark.sql.caseSensitive", "true")
        spark.sql("SELECT t.a AS a1, v.a AS a2 FROM t_d t JOIN v_d_ci v ON t.a = v.a").createOrReplaceTempView(
            "v_d_t_first"
        )
        spark.sql("SELECT v.a AS a1, t.a AS a2 FROM v_d_ci v JOIN t_d t ON v.a = t.a").createOrReplaceTempView(
            "v_d_v_first"
        )
        spark.read.format("delta").load(str(delta_loc)).select("a").unionAll(
            spark.table("v_dp_ci")
        ).createOrReplaceTempView("v_dp_p_first")
        spark.table("v_dp_ci").unionAll(
            spark.read.format("delta").load(str(delta_loc)).select("a")
        ).createOrReplaceTempView("v_dp_v_first")

        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql("DROP TABLE t_d")
        delta_loc2 = tmp_path / "delta_cs2"
        spark.sql(f"CREATE TABLE t_d (A INT) USING delta LOCATION '{delta_loc2}'")
        spark.sql("INSERT INTO t_d VALUES (2)")
        spark.createDataFrame([(2,)], "A INT").write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).save(str(delta_loc))

        assert rows(spark, "SELECT * FROM v_d_ci") == [(2,)]
        for view in ("v_d_t_first", "v_d_v_first", "v_dp_p_first", "v_dp_v_first"):
            with pytest.raises(Exception, match="INCOMPATIBLE_COLUMN_CHANGES_AFTER_VIEW_WITH_PLAN_CREATION"):
                spark.table(view).collect()

        # Iceberg mixing format("iceberg").load("t_i") (cs=false) with direct read (cs=true) in both orders.
        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql(f"CREATE TABLE t_i (a INT) USING iceberg LOCATION '{iceberg_loc}'")
        spark.sql("INSERT INTO t_i VALUES (1)")
        spark.read.format("iceberg").load("t_i").select("a").createOrReplaceTempView("v_i_req")

        spark.conf.set("spark.sql.caseSensitive", "true")
        spark.table("v_i_req").unionAll(spark.table("t_i").select("a")).createOrReplaceTempView("v_i_req_first")
        spark.table("t_i").select("a").unionAll(spark.table("v_i_req")).createOrReplaceTempView("v_i_direct_first")

        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql("DROP TABLE t_i")
        iceberg_loc2 = tmp_path / "iceberg_cs2"
        spark.sql(f"CREATE TABLE t_i (A INT) USING iceberg LOCATION '{iceberg_loc2}'")
        spark.sql("INSERT INTO t_i VALUES (2)")

        assert rows(spark, "SELECT * FROM v_i_req") == [(2,)]
        for view in ("v_i_req_first", "v_i_direct_first"):
            with pytest.raises(Exception, match="INCOMPATIBLE_COLUMN_CHANGES_AFTER_VIEW_WITH_PLAN_CREATION"):
                spark.table(view).collect()
    finally:
        spark.conf.set("spark.sql.caseSensitive", prev_cs)
        for view in (
            "v_d_ci",
            "v_d_t_first",
            "v_d_v_first",
            "v_dp_ci",
            "v_dp_p_first",
            "v_dp_v_first",
            "v_i_req",
            "v_i_req_first",
            "v_i_direct_first",
        ):
            spark.sql(f"DROP VIEW IF EXISTS {view}")
        spark.sql("DROP TABLE IF EXISTS t_d")
        spark.sql("DROP TABLE IF EXISTS t_i")


def test_delta_lake_path_source_key_preserves_option_order(spark, tmp_path):
    p = tmp_path / "cdf_opt_order"
    try:
        spark.sql(
            f"CREATE TABLE t_cdf_ord (id INT) USING delta LOCATION '{p}' "
            "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
        )
        spark.sql("INSERT INTO t_cdf_ord VALUES (1)")
        spark.sql("INSERT INTO t_cdf_ord VALUES (2)")
        spark.sql("INSERT INTO t_cdf_ord VALUES (3)")

        spark.sql(
            f"CREATE OR REPLACE TEMP VIEW v_ord1 USING delta "
            f"OPTIONS (path '{p}', readChangeFeed 'true', startingVersion '1', startingversion '3')"
        )
        spark.sql(
            f"CREATE OR REPLACE TEMP VIEW v_ord2 USING delta "
            f"OPTIONS (path '{p}', readChangeFeed 'true', startingversion '3', startingVersion '1')"
        )
        result = rows(
            spark,
            "SELECT 'v1', id FROM v_ord1 UNION ALL SELECT 'v2', id FROM v_ord2",
        )
        assert sorted(result) == [("v1", 3), ("v2", 1), ("v2", 2), ("v2", 3)]
    finally:
        spark.sql("DROP VIEW IF EXISTS v_ord1")
        spark.sql("DROP VIEW IF EXISTS v_ord2")
        spark.sql("DROP TABLE IF EXISTS t_cdf_ord")


def test_delta_cdf_bool_one_pinned_and_empty_options_refresh(spark, tmp_path):
    p = tmp_path / "cdf_pin_opts"
    try:
        spark.sql(
            f"CREATE TABLE t_cdf_pin (id INT) USING delta LOCATION '{p}' "
            "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
        )
        spark.sql("INSERT INTO t_cdf_pin VALUES (1)")
        spark.sql("INSERT INTO t_cdf_pin VALUES (2)")

        (
            spark.read.option("readChangeFeed", "TRUE")
            .option("startingVersion", "1")
            .option("endingVersion", "2")
            .table("t_cdf_pin")
            .select("id", "_commit_version")
            .createOrReplaceTempView("v_cdf_one")
        )
        (spark.read.option("versionAsOf", "").table("t_cdf_pin").select("id").createOrReplaceTempView("v_empty_ver"))
        (
            spark.read.option("readChangeFeed", "true")
            .option("startingVersion", "1")
            .option("endingVersion", "1")
            .option("ending_version", "")
            .table("t_cdf_pin")
            .select("id", "_commit_version")
            .createOrReplaceTempView("v_empty_end")
        )

        spark.sql("INSERT INTO t_cdf_pin VALUES (3)")
        assert rows(spark, "SELECT * FROM v_empty_ver") == [(1,), (2,), (3,)]
        assert rows(spark, "SELECT * FROM v_empty_end") == [(1, 1), (2, 2), (3, 3)]

        spark.sql("DROP TABLE t_cdf_pin")
        assert rows(spark, "SELECT * FROM v_cdf_one") == [(1, 1), (2, 2)]
    finally:
        for view in ("v_cdf_one", "v_empty_ver", "v_empty_end"):
            spark.sql(f"DROP VIEW IF EXISTS {view}")
        spark.sql("DROP TABLE IF EXISTS t_cdf_pin")


def test_temp_view_rejects_case_insensitive_ambiguity_with_exact_match(spark, tmp_path):
    p1 = tmp_path / "ci_ambig_1"
    p2 = tmp_path / "ci_ambig_2"
    prev_cs = spark.conf.get("spark.sql.caseSensitive", "false")
    try:
        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql(f"CREATE TABLE t_ambig (id INT, a INT) USING parquet LOCATION '{p1}'")
        spark.sql("INSERT INTO t_ambig VALUES (1, 10)")
        spark.sql("CREATE OR REPLACE TEMP VIEW v_ambig_unproj AS SELECT id FROM t_ambig")
        spark.sql("CREATE OR REPLACE TEMP VIEW v_ambig_proj AS SELECT a FROM t_ambig")

        spark.sql("DROP TABLE t_ambig")
        spark.conf.set("spark.sql.caseSensitive", "true")
        spark.sql(f"CREATE TABLE t_ambig (id INT, a INT, A INT) USING parquet LOCATION '{p2}'")
        spark.sql("INSERT INTO t_ambig VALUES (2, 20, 30)")

        spark.conf.set("spark.sql.caseSensitive", "false")
        for view in ("v_ambig_unproj", "v_ambig_proj"):
            with pytest.raises(Exception, match="INCOMPATIBLE_COLUMN_CHANGES_AFTER_VIEW_WITH_PLAN_CREATION"):
                spark.table(view).collect()
    finally:
        spark.conf.set("spark.sql.caseSensitive", prev_cs)
        spark.sql("DROP VIEW IF EXISTS v_ambig_unproj")
        spark.sql("DROP VIEW IF EXISTS v_ambig_proj")
        spark.sql("DROP TABLE IF EXISTS t_ambig")


def test_temp_view_fixed_size_list_zero_non_null(spark, tmp_path):
    import pyarrow as pa
    from pyarrow import ipc

    d1 = tmp_path / "fsl0_v1"
    d2 = tmp_path / "fsl0_v2"
    d1.mkdir()
    d2.mkdir()

    def write_arrow(path, table):
        with ipc.new_file(path / "part-0.arrow", table.schema) as writer:
            writer.write_table(table)

    fsl_v1 = pa.list_(pa.field("element", pa.string(), True), 0)
    fsl_v2 = pa.list_(pa.field("item", pa.string_view(), True), 0)
    t1 = pa.table(
        {
            "fsl": pa.array([[], [], []], type=fsl_v1),
            "s": pa.array([{"f": []}, {"f": []}, {"f": []}], type=pa.struct([pa.field("f", fsl_v1, True)])),
            "l": pa.array([[[]], [[]], [[]]], type=pa.list_(fsl_v1)),
            "m": pa.array([[("k", [])], [("k", [])], [("k", [])]], type=pa.map_(pa.string(), fsl_v1)),
        }
    )
    t2 = pa.table(
        {
            "fsl": pa.array([[], [], []], type=fsl_v2),
            "s": pa.array([{"F": []}, {"F": []}, {"F": []}], type=pa.struct([pa.field("F", fsl_v2, True)])),
            "l": pa.array([[[]], [[]], [[]]], type=pa.list_(fsl_v2)),
            "m": pa.array([[("k", [])], [("k", [])], [("k", [])]], type=pa.map_(pa.string_view(), fsl_v2)),
        }
    )
    write_arrow(d1, t1)
    write_arrow(d2, t2)

    tbl = f"t_fsl0_{uuid.uuid4().hex}"
    view = f"v_fsl0_{uuid.uuid4().hex}"
    try:
        spark.sql(f"CREATE TABLE {tbl} USING arrow LOCATION '{d1}'")
        spark.sql(f"CREATE OR REPLACE TEMP VIEW {view} AS SELECT * FROM {tbl}")
        assert spark.table(view).count() == 3

        spark.sql(f"DROP TABLE {tbl}")
        spark.sql(f"CREATE TABLE {tbl} USING arrow LOCATION '{d2}'")
        res = spark.table(view).collect()
        assert len(res) == 3
        assert [r["fsl"] for r in res] == [[], [], []]
        assert [r["s"]["f"] for r in res] == [[], [], []]
        assert [r["l"] for r in res] == [[[]], [[]], [[]]]
        assert [r["m"] for r in res] == [{"k": []}, {"k": []}, {"k": []}]
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {view}")
        spark.sql(f"DROP TABLE IF EXISTS {tbl}")


@pytest.mark.parametrize(
    ("stored_expr", "current_expr"),
    [
        ("named_struct('a', 10, 'a', 'hello')", "named_struct('A', 30, 'a', 'world')"),
        ("named_struct('a', 10, 'a', 'hello')", "named_struct('a', 30, 'A', 'world')"),
        ("named_struct('a', 10, 'a', 'hello')", "named_struct('A', 30, 'A', 'world')"),
        ("named_struct('a', 10, 'A', 'hello')", "named_struct('A', 30, 'A', 'world')"),
        ("named_struct('A', 10, 'a', 'hello')", "named_struct('a', 30, 'a', 'world')"),
        ("named_struct('A', 10, 'a', 'hello')", "named_struct('A', 30, 'A', 'world')"),
    ],
)
def test_temp_view_duplicate_and_case_variant_struct_renames(spark, tmp_path, stored_expr, current_expr):
    p1 = tmp_path / f"dup_s1_{uuid.uuid4().hex}"
    p2 = tmp_path / f"dup_s2_{uuid.uuid4().hex}"
    tbl = f"t_dup_s_{uuid.uuid4().hex}"
    view = f"v_dup_s_{uuid.uuid4().hex}"
    prev_cs = spark.conf.get("spark.sql.caseSensitive", "false")
    try:
        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql(f"CREATE TABLE {tbl} USING parquet LOCATION '{p1}' AS SELECT 1 AS id, {stored_expr} AS s")
        spark.sql(f"CREATE OR REPLACE TEMP VIEW {view} AS SELECT * FROM {tbl}")

        spark.sql(f"DROP TABLE {tbl}")
        spark.sql(f"CREATE TABLE {tbl} USING parquet LOCATION '{p2}' AS SELECT 2 AS id, {current_expr} AS s")
        res = rows(spark, f"SELECT id, CAST(s AS STRING) FROM {view}")
        assert res == [(2, "{30, world}")]
    finally:
        spark.conf.set("spark.sql.caseSensitive", prev_cs)
        spark.sql(f"DROP VIEW IF EXISTS {view}")
        spark.sql(f"DROP TABLE IF EXISTS {tbl}")


def test_iceberg_catalog_and_path_reads_distinguish_table_uuids(spark, tmp_path):
    import json

    path = tmp_path / "iceberg"
    name = f"t_{uuid.uuid4().hex}"
    try:
        spark.sql("SELECT CAST(NULL AS INT) AS x WHERE false").write.format("iceberg").save(str(path))
        spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{path}' TBLPROPERTIES ('table_type'='ICEBERG')")

        # The catalog still points to the empty table. Path discovery now sees a different table.
        metadata = json.loads(_latest_iceberg_metadata(path).read_bytes())
        metadata["table-uuid"] = str(uuid.uuid4())
        (path / "metadata" / "v2.metadata.json").write_text(json.dumps(metadata))
        spark.sql("SELECT 2 AS x").write.format("iceberg").mode("append").save(str(path))

        catalog_read = f"SELECT x FROM {name}"
        path_read = f"SELECT x FROM iceberg.`{path}`"
        assert rows(spark, catalog_read) == []
        assert rows(spark, path_read) == [(2,)]
        assert rows(spark, f"{path_read} UNION ALL {catalog_read}") == [(2,)]
        assert rows(spark, f"{catalog_read} UNION ALL {path_read}") == [(2,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_iceberg_metadata_location_pin_key_isolation(spark, tmp_path):
    import shutil

    t1 = tmp_path / "ice_pin_t1"
    t2 = tmp_path / "ice_pin_t2"
    name1 = f"t_ice_pin1_{uuid.uuid4().hex}"
    name2 = f"t_ice_pin2_{uuid.uuid4().hex}"
    try:
        spark.sql(f"CREATE TABLE {name1} (id INT) USING iceberg LOCATION '{t1}'")
        spark.sql(f"INSERT INTO {name1} VALUES (111)")
        spark.sql(f"CREATE TABLE {name2} (id INT) USING iceberg LOCATION '{t2}'")
        spark.sql(f"INSERT INTO {name2} VALUES (222)")

        meta1 = sorted((t1 / "metadata").glob("*.metadata.json"))[-1]
        meta2 = sorted((t2 / "metadata").glob("*.metadata.json"))[-1]

        # Place t1's metadata at `<t1>/<t2_without_leading_slash>/metadata/<meta2.name>` so
        # `table_metadata_location(t1, str(meta2))` would collide with `file://<nested>` if
        # `IcebergPinKey` conflated store-relative object paths with table-prefixed URLs.
        nested = t1 / str(meta2).lstrip("/")
        nested.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(meta1, nested)

        r1 = (
            spark.read.format("iceberg")
            .option("table_type", "ICEBERG")
            .option("metadata_location", str(meta2))
            .load(str(t1))
            .selectExpr("'r1' AS src", "id")
        )
        r2 = (
            spark.read.format("iceberg")
            .option("table_type", "ICEBERG")
            .option("metadata_location", nested.as_uri())
            .load(str(t1))
            .selectExpr("'r2' AS src", "id")
        )
        assert sorted(tuple(r) for r in r1.unionAll(r2).collect()) == [("r1", 222), ("r2", 111)]

        # A non-existent relative `metadata_location` must not be masked by an earlier valid pin.
        valid = (
            spark.read.format("iceberg")
            .option("table_type", "ICEBERG")
            .option("metadata_location", meta1.as_uri())
            .load(str(t1))
        )
        missing = (
            spark.read.format("iceberg")
            .option("table_type", "ICEBERG")
            .option("metadata_location", f"metadata/{meta1.name}")
            .load(str(t1))
        )
        with pytest.raises(Exception, match=r"No such file|not found|NotFound|os error 2"):
            valid.unionAll(missing).collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name1}")
        spark.sql(f"DROP TABLE IF EXISTS {name2}")


@pytest.mark.spark(version=">=4", reason="Uses the Python DataSource API")
def test_iceberg_self_reading_write_consistent_with_concurrent_ddl(spark, observer, tmp_path, run_while_planning):
    # Case 1: Concurrent ADD COLUMNS + INSERT during self-reading INSERT OVERWRITE must fail
    # schema validation instead of wiping out the concurrent row.
    p1 = tmp_path / f"ice_ddl_ow_{uuid.uuid4().hex}"
    t1 = f"t_ice_ow_{uuid.uuid4().hex}"
    tmp_obs1 = f"obs_ow_{uuid.uuid4().hex}"
    # Case 2: Concurrent RENAME COLUMN during positional self-reading INSERT INTO must succeed.
    p2 = tmp_path / f"ice_ddl_ren_{uuid.uuid4().hex}"
    t2 = f"t_ice_ren_{uuid.uuid4().hex}"
    tmp_obs2 = f"obs_ren_{uuid.uuid4().hex}"
    try:
        spark.sql(f"CREATE TABLE {t1} (id INT) USING iceberg LOCATION '{p1}'")
        spark.sql(f"INSERT INTO {t1} VALUES (1)")

        def add_col_and_insert():
            observer.sql(f"CREATE TABLE {tmp_obs1} USING iceberg LOCATION '{p1}'")
            observer.sql(f"ALTER TABLE {tmp_obs1} ADD COLUMNS (extra STRING)")
            observer.sql(f"INSERT INTO {tmp_obs1} VALUES (999, 'keep_me')")

        # Case 1: Concurrent ADD COLUMNS + INSERT during self-reading INSERT OVERWRITE must fail
        # commit/schema validation instead of wiping out the concurrent row.
        with pytest.raises(Exception, match=r"(?i)fields|schema|snapshot|conflict"):
            run_while_planning(
                lambda: (
                    spark.table(t1)
                    .unionAll(spark.table("hook").selectExpr("h AS id"))
                    .write.insertInto(t1, overwrite=True)
                ),
                add_col_and_insert,
            )
        assert sorted(tuple(r) for r in spark.read.format("iceberg").load(str(p1)).collect()) == [
            (1, None),
            (999, "keep_me"),
        ]

        spark.sql(f"CREATE TABLE {t2} (id INT) USING iceberg LOCATION '{p2}'")
        spark.sql(f"INSERT INTO {t2} VALUES (1)")

        def rename_col():
            observer.sql(f"CREATE TABLE {tmp_obs2} USING iceberg LOCATION '{p2}'")
            observer.sql(f"ALTER TABLE {tmp_obs2} RENAME COLUMN id TO id_renamed")

        run_while_planning(
            lambda: (
                spark.table(t2)
                .unionAll(spark.table("hook").selectExpr("h * 100 AS id"))
                .write.insertInto(t2, overwrite=False)
            ),
            rename_col,
        )
        df2 = spark.read.format("iceberg").load(str(p2))
        assert [f.name for f in df2.schema] == ["id_renamed"]
        assert sorted(tuple(r) for r in df2.collect()) == [(1,), (1,), (100,)]
    finally:
        observer.sql(f"DROP TABLE IF EXISTS {tmp_obs1}")
        observer.sql(f"DROP TABLE IF EXISTS {tmp_obs2}")
        spark.sql(f"DROP TABLE IF EXISTS {t1}")
        spark.sql(f"DROP TABLE IF EXISTS {t2}")


@pytest.mark.spark(version=">=4", reason="Uses the Python DataSource API")
@pytest.mark.parametrize("fmt", ["delta", "parquet", "iceberg"])
@pytest.mark.parametrize("db2_exists", [True, False])
def test_save_as_table_overwrite_mid_statement_use_database_no_aliasing(
    spark, tmp_path, run_while_planning, fmt, db2_exists
):
    db1 = f"db1_{uuid.uuid4().hex}"
    db2 = f"db2_{uuid.uuid4().hex}"
    tbl = f"t_{fmt}_{int(db2_exists)}_{uuid.uuid4().hex}"
    loc1 = tmp_path / f"{tbl}_db1"
    loc2 = tmp_path / f"{tbl}_db2"
    previous = spark.catalog.currentDatabase()
    try:
        spark.sql(f"CREATE DATABASE {db1}")
        spark.sql(f"CREATE DATABASE {db2}")
        spark.sql(f"CREATE TABLE {db1}.{tbl} (id INT, v INT) USING {fmt} LOCATION '{loc1}'")
        spark.sql(f"INSERT INTO {db1}.{tbl} VALUES (1, 10)")
        if db2_exists:
            spark.sql(f"CREATE TABLE {db2}.{tbl} (id INT, v INT) USING {fmt} LOCATION '{loc2}'")
            spark.sql(f"INSERT INTO {db2}.{tbl} VALUES (100, 1000)")

        spark.catalog.setCurrentDatabase(db1)

        def write_overwrite():
            df = (
                spark.table(tbl)
                .alias("a")
                .crossJoin(spark.table(f"{previous}.hook").alias("b"))
                .selectExpr("a.id + 5 AS id", "a.v AS v")
            )
            df.write.format(fmt).mode("overwrite").saveAsTable(tbl)

        run_while_planning(write_overwrite, partial(spark.catalog.setCurrentDatabase, db2))

        assert rows(spark, f"SELECT id, v FROM {db1}.{tbl}") == [(6, 10)]
        loc1_now = [r[1] for r in spark.sql(f"DESCRIBE EXTENDED {db1}.{tbl}").collect() if r[0] == "Location"]
        assert loc1_now == [str(loc1)]

        if db2_exists:
            assert rows(spark, f"SELECT id, v FROM {db2}.{tbl}") == [(100, 1000)]
            loc2_now = [r[1] for r in spark.sql(f"DESCRIBE EXTENDED {db2}.{tbl}").collect() if r[0] == "Location"]
            assert loc2_now == [str(loc2)]
            assert loc1_now != loc2_now
        else:
            assert not spark.catalog.tableExists(f"{db2}.{tbl}")
    finally:
        spark.catalog.setCurrentDatabase(previous)
        spark.sql(f"DROP DATABASE IF EXISTS {db1} CASCADE")
        spark.sql(f"DROP DATABASE IF EXISTS {db2} CASCADE")


@pytest.mark.spark(version=">=4", reason="Uses the Python DataSource API")
def test_non_self_reading_delta_overwrite_does_not_pin_target(spark, observer, tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

    signals = tmp_path / "phys_signals"
    signals.mkdir()
    hook_name = f"phys_hook_{uuid.uuid4().hex}"
    directory = str(signals)

    class PhysReader(DataSourceReader):
        def partitions(self):
            import pathlib
            import time as _time

            path = pathlib.Path(directory)
            if (path / "armed").exists():
                (path / "armed").unlink()
                (path / "fire").write_text("1")
                deadline = _time.time() + 60
                while not (path / "done").exists() and _time.time() < deadline:
                    _time.sleep(0.02)
            return [InputPartition(0)]

        def read(self, partition):  # noqa: ARG002
            yield (2, 20)

    class PhysHook(DataSource):
        @classmethod
        def name(cls):
            return hook_name

        def schema(self):
            return StructType([StructField("id", IntegerType()), StructField("v", IntegerType())])

        def reader(self, schema):  # noqa: ARG002
            return PhysReader()

    spark.dataSource.register(PhysHook)
    spark.sql(f"CREATE TABLE {hook_name} USING {hook_name}")

    src = f"src_{uuid.uuid4().hex[:8]}"
    dst = f"dst_{uuid.uuid4().hex[:8]}"
    src_loc = tmp_path / src
    dst_loc = tmp_path / dst
    try:
        spark.sql(f"CREATE TABLE {src} (id INT, v INT) USING delta LOCATION '{src_loc}'")
        spark.sql(
            f"CREATE TABLE {dst} (id INT, v INT) USING delta LOCATION '{dst_loc}' "
            "TBLPROPERTIES ('delta.checkpointInterval' = '1')"
        )
        spark.sql(f"INSERT INTO {src} VALUES (77, 770)")
        spark.sql(f"INSERT INTO {dst} VALUES (1, 10)")

        def commit_and_clean_dst():
            observer.createDataFrame([(99, 990)], "id INT, v INT").write.format("delta").mode("append").save(
                str(dst_loc)
            )
            log_dir = dst_loc / "_delta_log"
            assert (log_dir / "00000000000000000002.checkpoint.parquet").exists()
            (log_dir / "00000000000000000000.json").unlink()
            (log_dir / "00000000000000000001.json").unlink()

        def watch():
            deadline = time.time() + 60
            while not (signals / "fire").exists():
                if time.time() > deadline:
                    pytest.fail("the statement did not reach the physical hook")
                time.sleep(0.02)
            (signals / "fire").unlink()
            try:
                commit_and_clean_dst()
            finally:
                (signals / "done").write_text("1")

        (signals / "armed").write_text("1")
        with ThreadPoolExecutor(max_workers=1) as executor:
            watched = executor.submit(watch)
            try:
                spark.sql(f"INSERT OVERWRITE {dst} SELECT id, v FROM {src} UNION ALL SELECT id, v FROM {hook_name}")
            finally:
                watched.result(60)

        assert rows(spark, f"SELECT id, v FROM {dst}") == [(2, 20), (77, 770)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {hook_name}")
        spark.sql(f"DROP TABLE IF EXISTS {src}")
        spark.sql(f"DROP TABLE IF EXISTS {dst}")


@pytest.mark.spark(version=">=4", reason="Uses the Python DataSource API and DataFrame.scalar")
def test_delta_cdf_path_reads_skip_source_cache_and_plain_path_options_normalize(
    spark, observer, tmp_path, run_while_planning
):
    import re

    tbl = f"cdf_path_{uuid.uuid4().hex[:8]}"
    loc = tmp_path / tbl
    p = str(loc)
    try:
        spark.sql(
            f"CREATE TABLE {tbl} (id INT, v INT) USING delta LOCATION '{p}' "
            "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
        )
        spark.sql(f"INSERT INTO {tbl} VALUES (1, 10)")

        # Repeated table_changes_by_path calls must not share a cached TableSource.
        res = run_while_planning(
            f"SELECT 'left' AS b, id FROM table_changes_by_path('{p}', 0) "
            "UNION ALL SELECT 'hook' AS b, h AS id FROM hook "
            f"UNION ALL SELECT 'right' AS b, id FROM table_changes_by_path('{p}', 0)",
            lambda: observer.createDataFrame([(2, 20)], "id INT, v INT").write.format("delta").mode("append").save(p),
        )
        left_ids = sorted(r[1] for r in res if r[0] == "left")
        right_ids = sorted(r[1] for r in res if r[0] == "right")
        assert left_ids == [1]
        assert right_ids == [1, 2]

        # Repeated multi-option Spark Connect CDF path reads must deterministically skip
        # TableSource caching regardless of option insertion order.
        for trial in range(6):
            next_id = 10 + trial

            def run_cdf(reversed_right=bool(trial % 2)):
                df_left = (
                    spark.read.format("delta")
                    .option("readChangeFeed", "true")
                    .option("startingVersion", "0")
                    .load(p)
                    .selectExpr("'left' AS b", "id")
                )
                right_reader = spark.read.format("delta")
                if reversed_right:
                    right_reader = right_reader.option("startingVersion", "0").option("readChangeFeed", "true")
                else:
                    right_reader = right_reader.option("readChangeFeed", "true").option("startingVersion", "0")
                df_right = right_reader.load(p).selectExpr("'right' AS b", "id")
                df_hook = spark.table("hook").selectExpr("'hook' AS b", "h AS id")
                return [tuple(r) for r in df_left.unionAll(df_hook).unionAll(df_right).collect()]

            cdf_rows = run_while_planning(
                run_cdf,
                lambda val=next_id: (
                    observer.createDataFrame([(val, val * 10)], "id INT, v INT")
                    .write.format("delta")
                    .mode("append")
                    .save(p)
                ),
            )
            left_count = sum(1 for r in cdf_rows if r[0] == "left")
            right_count = sum(1 for r in cdf_rows if r[0] == "right")
            assert right_count == left_count + 1

        # Plain multi-option Delta path scalar subqueries must deterministically share one slot.
        slots_re = re.compile(r"ScalarSubqueryExec: subqueries=(\d+)")
        for trial in range(6):
            left = (
                spark.read.format("delta")
                .option("metadataAsDataRead", "false")
                .option("customOpt", "1")
                .load(p)
                .selectExpr("count(*)")
            )
            right_reader = spark.read.format("delta")
            if trial % 2:
                right_reader = right_reader.option("customOpt", "1").option("metadataAsDataRead", "false")
            else:
                right_reader = right_reader.option("metadataAsDataRead", "false").option("customOpt", "1")
            right = right_reader.load(p).selectExpr("count(*)")
            df = spark.range(1).select(left.scalar().alias("a"), right.scalar().alias("b"))
            slots = [int(n) for n in slots_re.findall(df._explain_string())]  # noqa: SLF001
            assert slots == [1]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {tbl}")


def _latest_iceberg_metadata(table_path):
    import re

    def version_key(path):
        match = re.match(r"v?(\d+)(?:[-.].*)?\.metadata\.json$", path.name)
        return (int(match.group(1)) if match else -1, path.stat().st_mtime_ns, path.name)

    files = list((table_path / "metadata").glob("*.metadata.json"))
    assert files, f"no Iceberg metadata files found under {table_path}"
    return max(files, key=version_key)


def _pyiceberg_read_dict(table_path):
    from pyiceberg.table import StaticTable

    latest = _latest_iceberg_metadata(table_path)
    return StaticTable.from_metadata(str(latest)).scan().to_arrow().to_pydict()


@pytest.mark.parametrize("suffix", ["?alias=1", "#fragment"])
def test_iceberg_self_append_does_not_publish_read_url_suffix(spark, observer, tmp_path, suffix):
    path = tmp_path / "uri_alias"
    spark.sql("SELECT 1 AS x").write.format("iceberg").save(str(path))
    source = spark.read.format("iceberg").load(path.as_uri() + suffix)
    source.selectExpr("x + 1 AS x").write.format("iceberg").mode("append").save(str(path))

    assert rows(observer, observer.read.format("iceberg").load(str(path))) == [(1,), (2,)]
    assert sorted(_pyiceberg_read_dict(path)["x"]) == [1, 2]


@pytest.mark.spark(version=">=4", reason="Uses the Python DataSource API")
def test_iceberg_merge_schema_preserves_historical_schema_ids(spark, observer, tmp_path, run_while_planning):
    import json

    path = tmp_path / "schema_history"
    table = f"t_{uuid.uuid4().hex}"
    other = f"obs_{uuid.uuid4().hex}"
    try:
        spark.sql(f"CREATE TABLE {table} (id INT NOT NULL) USING iceberg LOCATION '{path}'")
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        committed = {}

        def evolve_and_restore():
            observer.sql(f"CREATE TABLE {other} USING iceberg LOCATION '{path}'")
            observer.sql(f"ALTER TABLE {other} SET IDENTIFIER FIELDS id")
            observer.sql(f"INSERT INTO {other} VALUES (2)")
            observer.sql(f"ALTER TABLE {other} DROP IDENTIFIER FIELDS id")
            # The original schema is current again, but the new snapshot still uses schema 1.
            committed.update(json.loads(_latest_iceberg_metadata(path).read_bytes()))
            assert committed["current-schema-id"] == 0
            assert committed["snapshots"][-1]["schema-id"] == 1

        def append():
            source = spark.read.format("iceberg").load(str(path))
            data = source.crossJoin(spark.table("hook")).selectExpr("id", "h AS extra")
            data.write.format("iceberg").mode("append").option("mergeSchema", "true").save(str(path))

        with pytest.raises(Exception, match="Cannot replace Iceberg schema 1"):
            run_while_planning(append, evolve_and_restore)

        assert json.loads(_latest_iceberg_metadata(path).read_bytes()) == committed
        history = spark.read.format("iceberg").option("snapshot-id", str(committed["current-snapshot-id"]))
        frame = history.load(str(path))
        assert frame.columns == ["id"]
        assert rows(spark, frame) == [(1,), (2,)]
    finally:
        observer.sql(f"DROP TABLE IF EXISTS {other}")
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.spark(version=">=4", reason="Uses the Python DataSource API")
@pytest.mark.parametrize("mode", ["reuse_spec", "add_spec", "data_only"])
def test_iceberg_self_overwrite_preserves_concurrent_partition_ddl(spark, observer, tmp_path, run_while_planning, mode):
    import json

    path = tmp_path / "partition_ddl"
    table = f"t_{uuid.uuid4().hex}"
    other = f"obs_{uuid.uuid4().hex}"
    try:
        spark.sql(f"CREATE TABLE {table} (x INT, v INT) USING iceberg LOCATION '{path}'")
        spark.sql(f"INSERT INTO {table} VALUES (1, 101)")
        base = json.loads(_latest_iceberg_metadata(path).read_bytes())

        def change_partitioning():
            observer.sql(f"CREATE TABLE {other} USING iceberg LOCATION '{path}'")
            observer.sql(f"ALTER TABLE {other} ADD PARTITION FIELD x")
            if mode == "add_spec":
                # Restore the original default while keeping the new field ID allocated.
                observer.sql(f"ALTER TABLE {other} DROP PARTITION FIELD x")

        def overwrite():
            data = spark.table(table).crossJoin(spark.table("hook")).selectExpr("x + 1 AS x", "v")
            writer = data.write.format("iceberg").mode("overwrite")
            if mode != "data_only":
                writer = writer.option("overwriteSchema", "true")
            if mode == "add_spec":
                writer = writer.partitionBy("v")
            writer.save(str(path))

        if mode == "data_only":
            run_while_planning(overwrite, change_partitioning)
        else:
            conflict = "default partition spec id" if mode == "reuse_spec" else "last assigned partition id"
            with pytest.raises(Exception, match=f"expected {conflict}"):
                run_while_planning(overwrite, change_partitioning)

        latest = json.loads(_latest_iceberg_metadata(path).read_bytes())
        assert latest["default-spec-id"] == (0 if mode == "add_spec" else 1)
        assert latest["last-partition-id"] == 1000
        assert latest["current-schema-id"] == base["current-schema-id"]
        if mode != "data_only":
            assert latest["current-snapshot-id"] == base["current-snapshot-id"]
        expected_x = 2 if mode == "data_only" else 1
        assert rows(spark, spark.read.format("iceberg").load(str(path))) == [(expected_x, 101)]
        assert _pyiceberg_read_dict(path) == {"x": [expected_x], "v": [101]}
    finally:
        observer.sql(f"DROP TABLE IF EXISTS {other}")
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.spark(version=">=4", reason="Uses the Python DataSource API")
@pytest.mark.parametrize(
    "scenario",
    [
        "pinned_append_overwrite_string",
        "pinned_append_overwrite_struct",
        "pinned_append_replace_table_string",
        "unpinned_append_overwrite_string",
        "snapshot_merge_overwrite_string",
    ],
)
def test_iceberg_non_evolving_writes_reject_incompatible_concurrent_schema_changes(
    spark, observer, tmp_path, run_while_planning, scenario
):
    p = tmp_path / f"ice_f1_{scenario}_{uuid.uuid4().hex[:8]}"
    tbl = f"t_f1_{uuid.uuid4().hex[:8]}"
    src_tbl = f"src_f1_{uuid.uuid4().hex[:8]}"
    obs_tbl = f"obs_f1_{uuid.uuid4().hex[:8]}"
    try:
        props = (
            " TBLPROPERTIES ('write.merge.isolation-level'='snapshot')"
            if scenario == "snapshot_merge_overwrite_string"
            else ""
        )
        spark.sql(f"CREATE TABLE {tbl} (x INT) USING iceberg LOCATION '{p}'{props}")
        spark.sql(f"INSERT INTO {tbl} VALUES (1), (2)")

        if scenario in {"unpinned_append_overwrite_string", "snapshot_merge_overwrite_string"}:
            spark.udf.register("ehook_f1", execution_hook(tmp_path))
            spark.sql(f"CREATE TABLE {src_tbl} (x INT) USING iceberg LOCATION '{tmp_path / src_tbl}'")
            spark.sql(f"INSERT INTO {src_tbl} VALUES (1), (2)")

        def concurrent_change():
            if scenario == "pinned_append_overwrite_struct":
                (
                    observer.sql("SELECT named_struct('a', 1) AS x")
                    .write.format("iceberg")
                    .mode("overwrite")
                    .option("overwriteSchema", "true")
                    .save(str(p))
                )
            elif scenario == "pinned_append_replace_table_string":
                observer.sql(f"CREATE OR REPLACE TABLE {obs_tbl} (x STRING) USING iceberg LOCATION '{p}'")
                observer.sql(f"INSERT INTO {obs_tbl} VALUES ('hello')")
            else:
                (
                    observer.createDataFrame([("hello",)], "x STRING")
                    .write.format("iceberg")
                    .mode("overwrite")
                    .option("overwriteSchema", "true")
                    .save(str(p))
                )

        if scenario.startswith("pinned_append_"):
            stmt = f"INSERT INTO {tbl} SELECT x + 10 FROM {tbl}, hook"
        elif scenario == "unpinned_append_overwrite_string":
            stmt = f"INSERT INTO {tbl} SELECT ehook_f1(x) + 10 FROM {src_tbl}"
        else:
            stmt = (
                f"MERGE INTO {tbl} dst "
                f"USING (SELECT ehook_f1(x) + 10 AS x FROM {src_tbl}) src "
                "ON dst.x = src.x "
                "WHEN NOT MATCHED THEN INSERT (x) VALUES (src.x)"
            )

        with pytest.raises(Exception, match=r"(?i)incompatible|schema|commit"):
            run_while_planning(stmt, concurrent_change)

        # Both Sail and PyIceberg must still read the concurrent writer's clean state.
        if scenario == "pinned_append_overwrite_struct":
            assert [tuple(r) for r in spark.read.format("iceberg").load(str(p)).collect()] == [((1,),)]
            assert _pyiceberg_read_dict(p) == {"x": [{"a": 1}]}
        else:
            assert rows(spark, spark.read.format("iceberg").load(str(p))) == [("hello",)]
            assert _pyiceberg_read_dict(p) == {"x": ["hello"]}
    finally:
        observer.sql(f"DROP TABLE IF EXISTS {obs_tbl}")
        spark.sql(f"DROP TABLE IF EXISTS {tbl}")
        spark.sql(f"DROP TABLE IF EXISTS {src_tbl}")


@pytest.mark.spark(version=">=4", reason="Uses the Python DataSource API")
def test_iceberg_non_evolving_append_allows_compatible_concurrent_ddl(spark, observer, tmp_path, run_while_planning):
    p = tmp_path / f"ice_compat_ddl_{uuid.uuid4().hex[:8]}"
    tbl = f"t_compat_{uuid.uuid4().hex[:8]}"
    obs_tbl = f"obs_compat_{uuid.uuid4().hex[:8]}"
    try:
        spark.sql(f"CREATE TABLE {tbl} (x INT, f FLOAT) USING iceberg LOCATION '{p}'")
        spark.sql(f"INSERT INTO {tbl} VALUES (1, CAST(1.5 AS FLOAT))")

        def compatible_ddl():
            observer.sql(f"CREATE TABLE {obs_tbl} USING iceberg LOCATION '{p}'")
            observer.sql(f"ALTER TABLE {obs_tbl} RENAME COLUMN x TO x_renamed")
            observer.sql(f"ALTER TABLE {obs_tbl} ALTER COLUMN x_renamed TYPE BIGINT")
            observer.sql(f"ALTER TABLE {obs_tbl} ALTER COLUMN f TYPE DOUBLE")
            observer.sql(f"ALTER TABLE {obs_tbl} ADD COLUMNS (extra STRING)")

        run_while_planning(
            lambda: (
                spark.table(tbl)
                .unionAll(spark.table("hook").selectExpr("h + 10 AS x", "CAST(2.5 AS FLOAT) AS f"))
                .write.insertInto(tbl, overwrite=False)
            ),
            compatible_ddl,
        )

        df = spark.read.format("iceberg").load(str(p))
        assert [field.name for field in df.schema] == ["x_renamed", "f", "extra"]
        assert sorted(tuple(r) for r in df.collect()) == [
            (1, 1.5, None),
            (1, 1.5, None),
            (11, 2.5, None),
        ]
        py_data = _pyiceberg_read_dict(p)
        assert sorted(zip(py_data["x_renamed"], py_data["f"], py_data["extra"], strict=True)) == [
            (1, 1.5, None),
            (1, 1.5, None),
            (11, 2.5, None),
        ]
    finally:
        observer.sql(f"DROP TABLE IF EXISTS {obs_tbl}")
        spark.sql(f"DROP TABLE IF EXISTS {tbl}")


@pytest.mark.spark(version=">=4", reason="Uses the Python DataSource API")
@pytest.mark.parametrize(
    "mode",
    [
        "path_to_catalog_df",
        "path_to_catalog_sql",
        "catalog_to_path_df",
        "aliased_catalog_tables",
    ],
)
def test_iceberg_mixed_path_and_catalog_self_overwrite_shares_snapshot_pin(spark, tmp_path, run_while_planning, mode):
    p = tmp_path / f"ice_mixed_{mode}_{uuid.uuid4().hex[:8]}"
    t1 = f"t_mix1_{uuid.uuid4().hex[:8]}"
    t2 = f"t_mix2_{uuid.uuid4().hex[:8]}"
    view = f"v_mix_{uuid.uuid4().hex[:8]}"
    try:
        spark.sql(f"CREATE TABLE {t1} (x INT) USING iceberg LOCATION '{p}' TBLPROPERTIES ('table_type'='ICEBERG')")
        spark.sql(f"INSERT INTO {t1} VALUES (1), (2)")
        if mode == "aliased_catalog_tables":
            spark.sql(f"CREATE TABLE {t2} USING iceberg LOCATION '{p}' TBLPROPERTIES ('table_type'='ICEBERG')")

        def concurrent_append():
            target = t2 if mode == "aliased_catalog_tables" else t1
            spark.sql(f"INSERT INTO {target} VALUES (100)").collect()

        if mode == "path_to_catalog_df":
            stmt = lambda: (  # noqa: E731
                spark.read.format("iceberg")
                .load(str(p))
                .crossJoin(spark.table("hook"))
                .select((col("x") + 10).alias("x"))
                .write.insertInto(t1, overwrite=True)
            )
        elif mode == "path_to_catalog_sql":
            spark.sql(f"CREATE OR REPLACE TEMP VIEW {view} AS SELECT * FROM iceberg.`{p}`")
            stmt = f"INSERT OVERWRITE {t1} SELECT x + 10 FROM {view}, hook"
        elif mode == "catalog_to_path_df":
            stmt = lambda: (  # noqa: E731
                spark.table(t1)
                .crossJoin(spark.table("hook"))
                .select((col("x") + 10).alias("x"))
                .write.format("iceberg")
                .mode("overwrite")
                .save(str(p))
            )
        else:
            stmt = f"INSERT OVERWRITE {t2} SELECT x + 10 FROM {t1}, hook"

        with pytest.raises(Exception, match=r"(?i)commit|snapshot|conflict"):
            run_while_planning(stmt, concurrent_append)

        check_target = t2 if mode == "aliased_catalog_tables" else t1
        assert rows(spark, f"SELECT * FROM {check_target}") == [(1,), (2,), (100,)]
        assert rows(spark, spark.read.format("iceberg").load(str(p))) == [(1,), (2,), (100,)]
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {view}")
        spark.sql(f"DROP TABLE IF EXISTS {t1}")
        spark.sql(f"DROP TABLE IF EXISTS {t2}")


@pytest.mark.spark(version=">=4", reason="Uses the Python DataSource API")
def test_iceberg_explicit_metadata_location_read_stays_isolated_from_live_write(spark, tmp_path, run_while_planning):
    p = tmp_path / f"ice_explicit_meta_{uuid.uuid4().hex[:8]}"
    tbl = f"t_exp_meta_{uuid.uuid4().hex[:8]}"
    try:
        spark.sql(f"CREATE TABLE {tbl} (x INT) USING iceberg LOCATION '{p}'")
        spark.sql(f"INSERT INTO {tbl} VALUES (1), (2)")
        meta_v1 = _latest_iceberg_metadata(p)

        # Reading an explicit metadata_location file must NOT pin the live TableRoot of `tbl`,
        # so overwriting `tbl` picks up concurrent appends rather than colliding with the explicit file read.
        run_while_planning(
            lambda: (
                spark.read.format("iceberg")
                .option("table_type", "ICEBERG")
                .option("metadata_location", str(meta_v1))
                .load(str(p))
                .crossJoin(spark.table("hook"))
                .select((col("x") + 10).alias("x"))
                .write.format("iceberg")
                .mode("overwrite")
                .save(str(p))
            ),
            lambda: spark.sql(f"INSERT INTO {tbl} VALUES (100)").collect(),
        )
        assert rows(spark, spark.read.format("iceberg").load(str(p))) == [(11,), (12,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {tbl}")


@pytest.mark.spark(version=">=4", reason="Uses the Python DataSource API")
@pytest.mark.parametrize("when", ["planning", "execution", "execution_merge_schema"])
@pytest.mark.parametrize("replacement", [None, "with_uuid", "without_uuid"])
def test_iceberg_self_append_to_legacy_table_without_uuid(spark, tmp_path, run_while_planning, when, replacement):
    import json

    path = tmp_path / "legacy"
    name = f"legacy_{uuid.uuid4().hex}"
    try:
        spark.sql(
            f"CREATE TABLE {name} (x INT, v INT) USING iceberg LOCATION '{path}' TBLPROPERTIES ('format-version'='1')"
        )
        file = _latest_iceberg_metadata(path)
        metadata = json.loads(file.read_bytes())
        del metadata["table-uuid"]
        file.write_text(json.dumps(metadata))

        def change_table():
            if replacement is None:
                return
            # Reuse the same metadata filename, schema ID and field IDs for a different empty table.
            if replacement == "with_uuid":
                metadata["table-uuid"] = str(uuid.uuid4())
            else:
                for schema in [metadata["schema"], *metadata["schemas"]]:
                    schema["fields"][0]["name"], schema["fields"][1]["name"] = "v", "x"
            file.write_text(json.dumps(metadata))

        if when != "planning":
            spark.udf.register("legacy_hook", execution_hook(tmp_path))
            extra = spark.range(1, 2).selectExpr("legacy_hook(CAST(id AS INT)) AS x", "101 AS v")
        else:
            extra = spark.table("hook").selectExpr("h AS x", "h + 100 AS v")

        def append():
            source = spark.read.format("iceberg").load(str(path))
            data = source.unionAll(extra)
            evolve = when == "execution_merge_schema"
            if evolve:
                data = data.selectExpr("x", "v", "42 AS extra")
            data.write.format("iceberg").mode("append").option("mergeSchema", evolve).save(str(path))

        if replacement is None:
            run_while_planning(append, change_table)
            expected = (1, 101, 42) if when == "execution_merge_schema" else (1, 101)
            assert rows(spark, f"SELECT * FROM iceberg.`{path}`") == [expected]
        else:
            with pytest.raises(Exception, match=r"UUID|schema"):
                run_while_planning(append, change_table)
            assert rows(spark, f"SELECT x, v FROM iceberg.`{path}`") == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.spark(version=">=4", reason="Uses the Python DataSource API")
@pytest.mark.parametrize("recreate_mode", ["incompatible_string", "identical_int", "delete_only"])
def test_iceberg_self_reading_append_rejects_drop_and_recreate_or_delete(
    spark, observer, tmp_path, run_while_planning, recreate_mode
):
    import shutil

    p = tmp_path / f"ice_f3_{recreate_mode}_{uuid.uuid4().hex[:8]}"
    tbl = f"t_f3_{uuid.uuid4().hex[:8]}"
    obs_tbl = f"obs_f3_{uuid.uuid4().hex[:8]}"
    try:
        spark.sql(f"CREATE TABLE {tbl} (x INT) USING iceberg LOCATION '{p}'")

        def drop_and_mutate():
            spark.sql(f"DROP TABLE IF EXISTS {tbl}").collect()
            if p.exists():
                shutil.rmtree(p)
            if recreate_mode == "incompatible_string":
                observer.sql(f"CREATE TABLE {obs_tbl} (x STRING) USING iceberg LOCATION '{p}'")
                observer.sql(f"INSERT INTO {obs_tbl} VALUES ('brand_new')")
            elif recreate_mode == "identical_int":
                observer.sql(f"CREATE TABLE {obs_tbl} (x INT) USING iceberg LOCATION '{p}'")
                observer.sql(f"INSERT INTO {obs_tbl} VALUES (999)")

        if recreate_mode == "delete_only":
            stmt = lambda: (  # noqa: E731
                spark.read.format("iceberg")
                .load(str(p))
                .unionAll(spark.table("hook").selectExpr("h + 20 AS x"))
                .write.format("iceberg")
                .mode("append")
                .option("path", str(p))
                .saveAsTable(tbl)
            )
        else:
            stmt = lambda: (  # noqa: E731
                spark.read.format("iceberg")
                .load(str(p))
                .unionAll(spark.table("hook").selectExpr("h + 20 AS x"))
                .write.format("iceberg")
                .mode("append")
                .save(str(p))
            )

        with pytest.raises(Exception, match="UUID") as exc_info:
            run_while_planning(stmt, drop_and_mutate)
        assert "Missing schema for bootstrap" not in str(exc_info.value)

        if recreate_mode == "incompatible_string":
            assert rows(spark, spark.read.format("iceberg").load(str(p))) == [("brand_new",)]
            assert _pyiceberg_read_dict(p) == {"x": ["brand_new"]}
        elif recreate_mode == "identical_int":
            assert rows(spark, spark.read.format("iceberg").load(str(p))) == [(999,)]
            assert _pyiceberg_read_dict(p) == {"x": [999]}
    finally:
        observer.sql(f"DROP TABLE IF EXISTS {obs_tbl}")
        spark.sql(f"DROP TABLE IF EXISTS {tbl}")


@pytest.mark.spark(version=">=4", reason="Uses the Python DataSource API")
@pytest.mark.parametrize("case", ["cor_concurrent_append", "save_as_table_concurrent_append", "cor_drop_and_delete"])
def test_iceberg_path_authority_staged_replacement_bypasses_read_pin(
    spark, observer, tmp_path, run_while_planning, case
):
    import shutil

    p = tmp_path / f"ice_f4_{case}_{uuid.uuid4().hex[:8]}"
    tbl = f"t_f4_{uuid.uuid4().hex[:8]}"
    try:
        spark.sql(f"CREATE TABLE {tbl} (x INT) USING iceberg LOCATION '{p}'")
        if case != "cor_drop_and_delete":
            spark.sql(f"INSERT INTO {tbl} VALUES (1), (2)")

        def mutate():
            if case == "cor_drop_and_delete":
                spark.sql(f"DROP TABLE {tbl}").collect()
                if p.exists():
                    shutil.rmtree(p)
            else:
                observer.createDataFrame([(100,)], "x INT").write.format("iceberg").mode("append").save(str(p))

        if case == "cor_drop_and_delete":
            stmt = (
                f"CREATE OR REPLACE TABLE {tbl} USING iceberg LOCATION '{p}' AS "
                f"SELECT x FROM {tbl} UNION ALL SELECT h + 20 AS x FROM hook"
            )
            expected = [(21,)]
        elif case == "cor_concurrent_append":
            stmt = f"CREATE OR REPLACE TABLE {tbl} USING iceberg LOCATION '{p}' AS SELECT x + 10 AS x FROM {tbl}, hook"
            expected = [(11,), (12,)]
        else:
            stmt = lambda: (  # noqa: E731
                spark.table(tbl)
                .crossJoin(spark.table("hook"))
                .select((col("x") + 10).alias("x"))
                .write.format("iceberg")
                .mode("overwrite")
                .saveAsTable(tbl)
            )
            expected = [(11,), (12,)]

        run_while_planning(stmt, mutate)
        assert rows(spark, f"SELECT * FROM {tbl}") == expected
        assert _pyiceberg_read_dict(p) == {"x": [row[0] for row in expected]}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {tbl}")
