# SPDX-License-Identifier: Apache-2.0

import json
from datetime import timedelta
from decimal import Decimal

import pytest
import requests
from pyspark.errors import AnalysisException, PySparkException

from pysail.testing._dev.containers.unity_defaults import DEFAULT_CATALOG
from pysail.tests._dev.spark.catalog.unity._fault_proxy import table_api_column
from pysail.tests._dev.spark.catalog.unity.conftest import _unity_table_info


def test_view_resolution_after_changing_database(spark, database, unity_rest_url, unity_uses_delta_api):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    spark.sql("CREATE SCHEMA IF NOT EXISTS default")
    spark.sql(f"USE {database}")
    try:
        spark.sql("CREATE VIEW source_view AS SELECT 7 AS id")
        spark.sql("CREATE VIEW derived_view (n) AS SELECT id FROM source_view")
    finally:
        spark.sql("USE default")
    view = f"{database}.derived_view"
    info = _unity_table_info(unity_rest_url, view)
    assert info["table_type"] == "VIEW"
    assert info["view_definition"].strip().lower() == "select id from source_view"
    assert info.get("storage_location") is None
    properties = info["properties"]
    assert properties["view.catalogAndNamespace.part.0"] == DEFAULT_CATALOG
    assert properties["view.catalogAndNamespace.part.1"] == database
    assert properties["view.query.out.numCols"] == "1"
    assert properties["view.query.out.col.0"] == "id"
    assert spark.table(view).select("n").collect() == [(7,)]
    expected = ["derived_view", "source_view"]
    assert sorted(row.tableName for row in spark.sql(f"SHOW VIEWS IN {database}").collect()) == expected
    assert sorted(row.tableName for row in spark.sql(f"SHOW TABLES IN {database}").collect()) == expected
    spark.sql(f"DROP VIEW {view}")
    spark.sql(f"DROP VIEW IF EXISTS {view}")
    assert [row.tableName for row in spark.sql(f"SHOW VIEWS IN {database}").collect()] == ["source_view"]


def test_view_query_columns_follow_original_names_and_types(spark, database, unity_uses_delta_api):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    source = f"{database}.src"
    target = f"{database}.projected"
    spark.sql(f"CREATE VIEW {source} AS SELECT 1 AS a, 2 AS b")
    spark.sql(f"CREATE VIEW {target} (x, y) AS SELECT * FROM {source}")  # noqa: S608
    spark.sql(f"DROP VIEW {source}")
    spark.sql(f"CREATE VIEW {source} AS SELECT 3 AS extra, 2 AS b, '1' AS a")
    result = spark.table(target)
    assert result.schema.simpleString() == "struct<x:int,y:int>"
    assert result.collect() == [(1, 2)]
    spark.sql(f"DROP VIEW {source}")
    spark.sql(f"CREATE VIEW {source} AS SELECT 1 AS a, 3 AS other")
    with pytest.raises(AnalysisException, match="incompatible schema change"):
        spark.table(target).collect()


def test_recursive_view_replacement_rejects_namespace_aliases(spark, database, unity_uses_delta_api):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    spark.sql("CREATE SCHEMA IF NOT EXISTS default")
    spark.sql(f"USE {database}")
    try:
        spark.sql("CREATE VIEW source_v AS SELECT 1 AS id")
        spark.sql("CREATE VIEW nested_v AS SELECT id FROM source_v")
        with pytest.raises(AnalysisException, match="Recursive cycle in view"):
            spark.sql("CREATE OR REPLACE VIEW source_v AS SELECT id FROM nested_v").collect()
        assert spark.table("nested_v").collect() == [(1,)]
    finally:
        spark.sql("USE default")


def test_view_without_query_names_uses_stored_schema(spark, database, unity_rest_url, unity_uses_delta_api):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    from pysail import _native

    catalog = _native._catalog._unity.UnityCatalogProvider(  # noqa: SLF001
        "native", unity_rest_url, DEFAULT_CATALOG
    )
    spark.sql(f"CREATE VIEW {database}.src AS SELECT 2 AS b, 1 AS a")
    columns = [("a", "int32", False, None), ("b", "int32", False, None)]
    catalog.create_view([database], "saved", columns, "SELECT * FROM src")
    assert spark.table(f"{database}.saved").collect() == [(1, 2)]


def test_view_uses_creation_settings(spark, database, unity_rest_url, unity_uses_delta_api):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    creator = {
        "spark.sql.caseSensitive": "false",
        "spark.sql.ansi.enabled": "false",
        "spark.sql.session.timeZone": "UTC",
    }
    reader = {
        "spark.sql.caseSensitive": "true",
        "spark.sql.ansi.enabled": "true",
        "spark.sql.session.timeZone": "Asia/Shanghai",
    }
    original = {key: spark.conf.get(key) for key in creator}
    try:
        for key, value in creator.items():
            spark.conf.set(key, value)
        spark.sql(
            f"CREATE VIEW {database}.saved AS SELECT id, CAST('bad' AS INT) AS n, "  # noqa: S608
            "unix_micros(TIMESTAMP '1970-01-01 00:00:00') AS t FROM (SELECT 7 AS ID) s"
        )
        info = _unity_table_info(unity_rest_url, f"{database}.saved")
        for key, value in creator.items():
            assert info["properties"][f"view.sqlConfig.{key}"] == value
        for key, value in reader.items():
            spark.conf.set(key, value)
        assert spark.table(f"{database}.saved").collect() == [(7, None, 0)]
        assert {key: spark.conf.get(key) for key in reader} == reader
    finally:
        for key, value in original.items():
            spark.conf.set(key, value)


def test_unsupported_schema_mode_preserves_view_metadata(spark, database, unity_rest_url, unity_uses_delta_api):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    requests.post(
        f"{unity_rest_url}/tables",
        json={
            "name": "bound",
            "catalog_name": DEFAULT_CATALOG,
            "schema_name": database,
            "table_type": "VIEW",
            "view_definition": "SELECT 1 AS id",
            "columns": [table_api_column("id", "INT", 0)],
            "properties": {"view.schemaMode": "BINDING"},
        },
        timeout=10,
    ).raise_for_status()
    assert spark.catalog.tableExists(f"{database}.bound")
    assert [row.tableName for row in spark.sql(f"SHOW VIEWS IN {database}").collect()] == ["bound"]
    with pytest.raises(PySparkException, match="schema mode BINDING"):
        spark.table(f"{database}.bound").collect()


def test_view_timestamp_type_and_compensation(spark, database, unity_uses_delta_api):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    timestamp_type = "spark.sql.timestampType"
    timezone = "spark.sql.session.timeZone"
    original = {key: spark.conf.get(key) for key in [timestamp_type, timezone]}
    source = f"{database}.src"
    target = f"{database}.saved"
    try:
        spark.conf.set(timestamp_type, "TIMESTAMP_NTZ")
        spark.sql(f"CREATE VIEW {database}.kind AS SELECT typeof(CAST(NULL AS TIMESTAMP)) AS t")
        spark.conf.set(timestamp_type, "TIMESTAMP_LTZ")
        assert spark.table(f"{database}.kind").collect() == [("timestamp_ntz",)]

        spark.conf.set(timezone, "Asia/Shanghai")
        spark.sql(
            f"CREATE VIEW {database}.nested_ltz AS SELECT "
            "named_struct('ts', CAST('1970-01-01 08:00:00' AS TIMESTAMP_LTZ)) AS s"
        )
        assert spark.table(f"{database}.nested_ltz").selectExpr("unix_micros(s.ts)").collect() == [(0,)]
        spark.sql(
            f"CREATE VIEW {database}.day_v AS SELECT CAST(t AS DATE) AS d, to_date(t) AS d2, unix_date(t) AS n "  # noqa: S608
            "FROM (SELECT TIMESTAMP_LTZ '1970-01-01 01:00:00' AS t) s"
        )
        spark.sql(f"CREATE VIEW {source} AS SELECT TIMESTAMP_LTZ '1970-01-01 08:00:00' AS t")
        spark.sql(f"CREATE VIEW {target} AS SELECT * FROM {source}")  # noqa: S608
        spark.conf.set(timezone, "UTC")
        days = spark.table(f"{database}.day_v").selectExpr("unix_date(d)", "unix_date(d2)", "n")
        assert days.collect() == [(0, 0, 0)]
        for value, micros in [("1L", 1_000_000), ("TIMESTAMP_NTZ '1970-01-01 08:00:00'", 0)]:
            spark.sql(f"DROP VIEW {source}")
            spark.sql(f"CREATE VIEW {source} AS SELECT {value} AS t")
            assert spark.table(target).selectExpr("unix_micros(t)").collect() == [(micros,)]

        spark.conf.set(timezone, "+12:00")
        spark.sql(
            f"CREATE VIEW {database}.today AS SELECT current_date() AS d, curdate() AS c, "
            "CAST(current_timestamp() AS DATE) AS t, current_timezone() AS zone"
        )
        spark.conf.set(timezone, "-12:00")
        row = spark.table(f"{database}.today").selectExpr("*", "current_date() AS outer_day").first()
        assert row.d == row.c == row.t
        assert (row.d - row.outer_day).days == 1
        assert row.zone == "-12:00"
    finally:
        for key, value in original.items():
            spark.conf.set(key, value)


def test_delta_replacement_over_view_never_modifies_storage(spark, database, unity_uses_delta_api, tmp_path):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    view = f"{database}.saved"
    spark.sql(f"CREATE VIEW {view} AS SELECT 7 AS id")
    path = tmp_path / "existing"
    spark.range(1, 3).write.format("delta").save(str(path))
    commits = sorted((path / "_delta_log").glob("*.json"))
    assert len(commits) == 1
    for sql in [
        f"CREATE OR REPLACE TABLE {view} (id BIGINT) USING DELTA LOCATION '{path}'",
        f"CREATE OR REPLACE TABLE {view} USING DELTA LOCATION '{path}' AS SELECT 8L AS id",
    ]:
        with pytest.raises(PySparkException):
            spark.sql(sql).collect()
        assert sorted((path / "_delta_log").glob("*.json")) == commits
        assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == [(1,), (2,)]
        assert spark.table(view).collect() == [(7,)]


def test_view_blocks_file_writes_even_with_ignore_or_append(spark, database, unity_uses_delta_api, tmp_path):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    view = f"{database}.saved"
    spark.sql(f"CREATE VIEW {view} AS SELECT 7 AS id")
    path = tmp_path / "unused"
    spark.sql(f"CREATE TABLE IF NOT EXISTS {view} USING PARQUET LOCATION '{path}' AS SELECT 42 AS id")
    assert not path.exists()
    with pytest.raises(PySparkException):
        spark.range(1, 3).write.mode("append").format("parquet").option("path", str(path)).saveAsTable(view)
    assert not path.exists()
    assert spark.table(view).collect() == [(7,)]


def test_view_interval_qualifiers_in_catalog_schema(spark, database, unity_rest_url, unity_uses_delta_api):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    view = f"{database}.intervals"
    spark.sql(f"CREATE VIEW {view} AS SELECT CAST(1 AS INTERVAL HOUR) AS x, CAST(1 AS INTERVAL YEAR) AS y")
    columns = _unity_table_info(unity_rest_url, view)["columns"]
    assert [c["type_text"] for c in columns] == ["interval hour", "interval year"]
    for column in columns:
        field = json.loads(column["type_json"])
        assert field["type"] == column["type_text"]
        assert "SAIL::spark::interval" not in field["metadata"]
    assert spark.table(view).schema.simpleString() == "struct<x:interval hour,y:interval year>"


def test_view_interval_compensation_uses_declared_units(spark, database, unity_uses_delta_api):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    source = f"{database}.source_v"
    view = f"{database}.saved"
    spark.sql(f"CREATE VIEW {source} AS SELECT CAST(1 AS INTERVAL HOUR) AS x, CAST(1 AS INTERVAL YEAR) AS y")
    spark.sql(f"CREATE VIEW {view} AS SELECT * FROM {source}")  # noqa: S608
    for values in [
        "2 AS x, 2 AS y",
        "CAST(125 AS INTERVAL MINUTE) AS x, CAST(25 AS INTERVAL MONTH) AS y",
    ]:
        spark.sql(f"DROP VIEW {source}")
        spark.sql(f"CREATE VIEW {source} AS SELECT {values}")
        df = spark.table(view)
        assert df.schema.simpleString() == "struct<x:interval hour,y:interval year>"
        assert df.selectExpr("x", "CAST(y AS INT)").collect() == [(timedelta(hours=2), 2)]


def test_view_integer_compensation_uses_source_interval_units(spark, database, unity_uses_delta_api):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    source = f"{database}.source_v"
    view = f"{database}.saved"
    spark.sql(f"CREATE VIEW {source} AS SELECT 1 AS x, 1 AS y")
    spark.sql(f"CREATE VIEW {view} AS SELECT * FROM {source}")  # noqa: S608
    for values, expected in [
        ("CAST(2 AS INTERVAL HOUR) AS x, CAST(2 AS INTERVAL YEAR) AS y", (2, 2)),
        ("CAST(-125 AS INTERVAL MINUTE) AS x, CAST(25 AS INTERVAL MONTH) AS y", (-125, 25)),
    ]:
        spark.sql(f"DROP VIEW {source}")
        spark.sql(f"CREATE VIEW {source} AS SELECT {values}")
        df = spark.table(view)
        assert df.schema.simpleString() == "struct<x:int,y:int>"
        assert df.collect() == [expected]


def test_view_decimal_compensation_preserves_interval_units_and_fraction(spark, database, unity_uses_delta_api):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    source = f"{database}.source_v"
    view = f"{database}.saved"
    spark.sql(f"CREATE VIEW {source} AS SELECT CAST(1 AS DECIMAL(10,2)) AS x, CAST(1 AS DECIMAL(20,6)) AS y")
    spark.sql(f"CREATE VIEW {view} AS SELECT * FROM {source}")  # noqa: S608
    spark.sql(f"DROP VIEW {source}")
    spark.sql(f"CREATE VIEW {source} AS SELECT CAST(2 AS INTERVAL HOUR) AS x, INTERVAL '1.234567' SECOND AS y")
    assert spark.table(view).collect() == [(Decimal("2.00"), Decimal("1.234567"))]


def test_view_variant_compensation_uses_variant_cast(spark, database, unity_uses_delta_api):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    source = f"{database}.source_v"
    view = f"{database}.saved"
    spark.sql(f"CREATE VIEW {source} AS SELECT CAST(1 AS VARIANT) AS x")
    spark.sql(f"CREATE VIEW {view} AS SELECT * FROM {source}")  # noqa: S608
    spark.sql(f"DROP VIEW {source}")
    spark.sql(f"CREATE VIEW {source} AS SELECT 2 AS x")
    assert spark.table(view).selectExpr("CAST(x AS INT)").collect() == [(2,)]


def test_view_decimal_to_interval_rounds_storage_units(spark, database, unity_uses_delta_api):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    source = f"{database}.source_v"
    view = f"{database}.saved"
    spark.sql(
        f"CREATE VIEW {source} AS SELECT CAST(1 AS INTERVAL YEAR) AS x, CAST(1 AS INTERVAL MONTH) AS y, "
        "INTERVAL '1' SECOND AS z"
    )
    spark.sql(f"CREATE VIEW {view} AS SELECT * FROM {source}")  # noqa: S608
    spark.sql(f"DROP VIEW {source}")
    spark.sql(
        f"CREATE VIEW {source} AS SELECT CAST(2.0 AS DECIMAL(3,1)) AS x, CAST(-1.5 AS DECIMAL(3,1)) AS y, "
        "CAST(1.2345675 AS DECIMAL(10,7)) AS z"
    )
    assert spark.table(view).selectExpr("CAST(x AS INT)", "CAST(y AS INT)", "z").collect() == [
        (2, -2, timedelta(microseconds=1_234_568))
    ]


@pytest.mark.parametrize(("old", "new"), [("7", "DATE '1970-01-02'"), ("DATE '1970-01-02'", "7")])
def test_view_compensation_rejects_date_integer_reinterpretation(spark, database, unity_uses_delta_api, old, new):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    source = f"{database}.source_v"
    view = f"{database}.saved"
    spark.sql(f"CREATE VIEW {source} AS SELECT {old} AS x")
    spark.sql(f"CREATE VIEW {view} AS SELECT * FROM {source}")  # noqa: S608
    spark.sql(f"DROP VIEW {source}")
    spark.sql(f"CREATE VIEW {source} AS SELECT {new} AS x")
    with pytest.raises(AnalysisException, match="incompatible schema change"):
        spark.table(view).collect()


def test_view_timestamp_compensation_uses_epoch_seconds(spark, database, unity_uses_delta_api):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    source = f"{database}.source_v"
    view = f"{database}.saved"
    spark.sql(f"CREATE VIEW {source} AS SELECT 1L AS x")
    spark.sql(f"CREATE VIEW {view} AS SELECT * FROM {source}")  # noqa: S608
    spark.sql(f"DROP VIEW {source}")
    spark.sql(f"CREATE VIEW {source} AS SELECT timestamp_micros(-1L) AS x")
    assert spark.table(view).collect() == [(-1,)]

    spark.sql(f"DROP VIEW {source}")
    spark.sql(f"CREATE VIEW {source} AS SELECT array(1L) AS x")
    spark.sql(f"CREATE VIEW {database}.nested AS SELECT * FROM {source}")  # noqa: S608
    spark.sql(f"DROP VIEW {source}")
    spark.sql(f"CREATE VIEW {source} AS SELECT array(timestamp_micros(1000000L)) AS x")
    # Arrow's direct array cast would silently produce microseconds instead of seconds.
    with pytest.raises(AnalysisException, match="incompatible schema change"):
        spark.table(f"{database}.nested").collect()


def test_view_timestamp_decimal_compensation_preserves_microseconds(spark, database, unity_uses_delta_api):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    source = f"{database}.source_v"
    decimals = f"{database}.decimals"
    timestamps = f"{database}.timestamps"
    spark.sql(f"CREATE VIEW {source} AS SELECT CAST(1 AS DECIMAL(10,2)) AS x, CAST(1 AS DECIMAL(20,6)) AS y")
    spark.sql(f"CREATE VIEW {decimals} AS SELECT * FROM {source}")  # noqa: S608
    spark.sql(f"DROP VIEW {source}")
    spark.sql(
        f"CREATE VIEW {source} AS SELECT timestamp_micros(1005000L) AS x, timestamp_micros(9007199254740993L) AS y"
    )
    assert spark.table(decimals).collect() == [(Decimal("1.01"), Decimal("9007199254.740993"))]
    spark.sql(f"CREATE VIEW {timestamps} AS SELECT * FROM {source}")  # noqa: S608
    spark.sql(f"DROP VIEW {source}")
    spark.sql(
        f"CREATE VIEW {source} AS SELECT CAST(-1.005 AS DECIMAL(10,3)) AS x, "
        "CAST(9007199254.740993 AS DECIMAL(20,6)) AS y"
    )
    assert spark.table(timestamps).selectExpr("unix_micros(x)", "unix_micros(y)").collect() == [
        (-1_005_000, 9_007_199_254_740_993)
    ]


def test_view_implicit_timestamp_comparison_uses_creation_zone(spark, database, unity_uses_delta_api):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    timezone = "spark.sql.session.timeZone"
    original = spark.conf.get(timezone)
    view = f"{database}.wall_clock"
    instant = "timestamp_micros(0L)"
    wall = "TIMESTAMP_NTZ '1970-01-01 08:00:00'"
    comparison = f"{instant} = {wall}"
    try:
        spark.conf.set(timezone, "Asia/Shanghai")
        spark.sql(
            f"CREATE VIEW {view} AS SELECT {comparison} AS matches, {instant} - {wall} AS elapsed, "
            f"{instant} IN ({wall}) AS included, {instant} BETWEEN {wall} AND {wall} AS in_range"
        )
        expected = (True, timedelta(), True, True)
        assert spark.table(view).collect() == [expected]
        spark.conf.set(timezone, "UTC")
        assert spark.table(view).selectExpr("*", comparison).collect() == [(*expected, False)]
        assert spark.conf.get(timezone) == "UTC"
    finally:
        spark.conf.set(timezone, original)


def test_view_duplicate_output_names_rejected_before_replacement(spark, database, unity_uses_delta_api):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    view = f"{database}.original"
    case_sensitive = "spark.sql.caseSensitive"
    original = spark.conf.get(case_sensitive)
    try:
        spark.conf.set(case_sensitive, "false")
        spark.sql(f"CREATE VIEW {view} AS SELECT 7 AS id")
        for names in ["x, x", "x, X"]:
            with pytest.raises(AnalysisException, match="COLUMN_ALREADY_EXISTS"):
                spark.sql(f"CREATE OR REPLACE VIEW {view} ({names}) AS SELECT 1 AS a, 2 AS b").collect()
            assert spark.table(view).collect() == [(7,)]
        spark.sql(f"CREATE VIEW {database}.distinct_names (a, b) AS SELECT 1 AS x, 2 AS x")
        assert spark.table(f"{database}.distinct_names").collect() == [(1, 2)]
        spark.conf.set(case_sensitive, "true")
        spark.sql(f"CREATE VIEW {database}.distinct_case (x, X) AS SELECT 1 AS a, 2 AS b")
        assert spark.table(f"{database}.distinct_case").collect() == [(1, 2)]
    finally:
        spark.conf.set(case_sensitive, original)


def test_view_does_not_bind_session_functions(spark, database, unity_uses_delta_api):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    view = f"{database}.builtin"
    spark.sql(f"CREATE VIEW {view} AS SELECT abs(-7) AS n")
    spark.udf.register("abs", lambda x: x + 1, "long")
    try:
        with pytest.raises(AnalysisException, match="references temporary function"):
            spark.sql(f"CREATE OR REPLACE VIEW {view} AS SELECT abs(-1) AS n").collect()
        assert spark.table(view).collect() == [(7,)]
    finally:
        spark.sql("DROP TEMPORARY FUNCTION abs")


def test_view_cannot_capture_outer_query_columns(spark, database, unity_uses_delta_api):
    if not unity_uses_delta_api:
        pytest.skip("UC 0.4 does not support views")
    source = f"{database}.source_v"
    view = f"{database}.filtered"
    spark.sql(f"CREATE VIEW {source} AS SELECT 7 AS id")
    spark.sql(f"CREATE VIEW {view} AS SELECT 7 AS x FROM {source} WHERE id = 7")  # noqa: S608
    outer = "SELECT id FROM VALUES (7), (8) AS p(id)"
    # The caller can still correlate its own WHERE clause after the view expands.
    assert spark.sql(f"{outer} WHERE EXISTS (SELECT 1 FROM {view} WHERE x = p.id)").collect() == [(7,)]  # noqa: S608
    spark.sql(f"DROP VIEW {source}")
    spark.sql(f"CREATE VIEW {source} AS SELECT 1 AS other")
    with pytest.raises(AnalysisException, match="cannot resolve attribute"):
        spark.sql(f"{outer} WHERE EXISTS (SELECT 1 FROM {view})").collect()  # noqa: S608
