# SPDX-License-Identifier: Apache-2.0

import json
from contextlib import nullcontext
from datetime import UTC, date, datetime
from decimal import Decimal

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pandas.testing import assert_frame_equal
from pyspark.errors import AnalysisException
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql.types import Row

from pysail.testing._dev.spark.utils.files import assert_file_lifecycle, get_data_files
from pysail.testing._dev.spark.utils.jvm import classic_spark_mode
from pysail.testing.spark.utils.common import pyspark_version
from pysail.testing.spark.utils.sql import escape_sql_identifier, escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _effective, _settings, _table_name, _tree


@pytest.fixture(scope="module")
def delta_test_data():
    """Test data"""
    return [
        Row(id=10, event="A", score=0.98),
        Row(id=11, event="B", score=0.54),
        Row(id=12, event="A", score=0.76),
    ]


@pytest.fixture(scope="module")
def expected_pandas_df():
    """Expected pandas DataFrame"""
    return pd.DataFrame({"id": [10, 11, 12], "event": ["A", "B", "A"], "score": [0.98, 0.54, 0.76]}).astype(
        {"id": "int32", "event": "string", "score": "float64"}
    )


@pytest.mark.parametrize(
    ("case", "condition"),
    [("missing", "PATH_NOT_FOUND"), ("empty", "DELTA_TABLE_NOT_FOUND"), ("empty_log", "DELTA_TABLE_NOT_FOUND")],
)
@pytest.mark.parametrize(
    "options",
    [{}, {"versionAsOf": "0"}, {"timestampAsOf": "2020-01-01T00:00:00Z"}],
    ids=["latest", "version", "timestamp"],
)
def test_delta_read_without_commits(spark, tmp_path, case, condition, options):
    path = tmp_path / case
    if case == "empty":
        path.mkdir()
    elif case == "empty_log":
        (path / "_delta_log").mkdir(parents=True)

    with pytest.raises(AnalysisException, match=rf"\[{condition}\]") as error:
        spark.read.format("delta").options(**options).load(str(path)).collect()
    if pyspark_version() >= (4,):
        assert error.value.getCondition() == condition
        assert error.value.getSqlState() == ("42K03" if case == "missing" else "42P01")
    assert path.as_posix() in str(error.value)


def test_delta_empty_object_store_root(spark):
    with pytest.raises(AnalysisException, match=r"\[DELTA_TABLE_NOT_FOUND\]") as error:
        spark.read.format("delta").load("memory:///").collect()
    assert "memory:///" in str(error.value)
    assert "No commits found in _delta_log" in str(error.value)

    missing = "memory:///missing-table"
    with pytest.raises(AnalysisException, match=r"\[PATH_NOT_FOUND\]") as error:
        spark.read.format("delta").load(missing).collect()
    assert missing in str(error.value)


def test_delta_time_travel_unavailable_history(spark, tmp_path):
    path = str(tmp_path / "table")
    spark.range(1).write.format("delta").save(path)
    with pytest.raises(Exception, match="Missing commit file"):
        spark.read.format("delta").option("versionAsOf", 1).load(path).collect()
    with pytest.raises(Exception, match="No version of the Delta table exists at or before timestamp"):
        spark.read.format("delta").option("timestampAsOf", "1970-01-01T00:00:00Z").load(path).collect()


def test_delta_io_write_with_input_partitions(spark, tmp_path):
    delta_path = tmp_path / "delta_table"

    spark.range(1).write.format("delta").save(str(delta_path))
    assert spark.read.format("delta").load(f"{delta_path}").count() == 1

    spark.range(1, 101, 1, 10).write.format("delta").mode("overwrite").save(str(delta_path))
    assert spark.read.format("delta").load(f"{delta_path}").count() == 100


def test_delta_io_basic_overwrite_and_read(spark, delta_test_data, expected_pandas_df, tmp_path):
    """Test basic Delta Lake write and read operations"""
    delta_path = tmp_path / "delta_table"

    df = spark.createDataFrame(delta_test_data)

    df.write.format("delta").mode("overwrite").save(str(delta_path))

    result_df = spark.read.format("delta").load(f"{delta_path}").sort("id")

    assert_frame_equal(
        result_df.toPandas(), expected_pandas_df.sort_values("id").reset_index(drop=True), check_dtype=False
    )


def test_delta_io_create_table_with_sql(spark, delta_test_data, expected_pandas_df, tmp_path):
    """Test creating Delta table with SQL and querying"""
    delta_path = tmp_path / "delta_table"
    delta_table_path = f"{delta_path}"

    df = spark.createDataFrame(delta_test_data)

    df.write.format("delta").mode("overwrite").save(str(delta_path))

    spark.sql(f"CREATE TABLE my_delta USING delta LOCATION '{escape_sql_string_literal(delta_table_path)}'")

    try:
        result_df = spark.sql("SELECT * FROM my_delta").sort("id")

        assert_frame_equal(
            result_df.toPandas(), expected_pandas_df.sort_values("id").reset_index(drop=True), check_dtype=False
        )
    finally:
        spark.sql("DROP TABLE IF EXISTS my_delta")


def test_delta_io_create_table_materializes_empty_log(spark, tmp_path):
    delta_path = tmp_path / "delta_empty_table"
    table_name = "delta_empty_materialized_test"

    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id INT,
              name STRING
            )
            USING DELTA
            LOCATION '{escape_sql_string_literal(str(delta_path))}'
            """
        )

        commit0 = delta_path / "_delta_log" / "00000000000000000000.json"
        assert commit0.exists()
        actions = [json.loads(line) for line in commit0.read_text(encoding="utf-8").splitlines()]
        assert any("protocol" in action for action in actions)
        assert any("metaData" in action for action in actions)
        assert not any("add" in action for action in actions)
        assert spark.sql(f"SELECT id, name FROM {table_name} ORDER BY id").collect() == []  # noqa: S608

        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'one')")  # noqa: S608
        commit1 = delta_path / "_delta_log" / "00000000000000000001.json"
        assert commit1.exists()
        assert spark.sql(f"SELECT id, name FROM {table_name} ORDER BY id").collect() == [  # noqa: S608
            Row(id=1, name="one")
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_delta_io_create_table_if_not_exists_does_not_materialize_new_location(spark, tmp_path):
    delta_path = tmp_path / "delta_if_not_exists_table"
    alternate_path = tmp_path / "delta_if_not_exists_alternate"
    table_name = "delta_if_not_exists_materialized_test"

    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id INT,
              name STRING
            )
            USING DELTA
            LOCATION '{escape_sql_string_literal(str(delta_path))}'
            """
        )
        assert (delta_path / "_delta_log" / "00000000000000000000.json").exists()

        spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {table_name} (
              id INT,
              name STRING
            )
            USING DELTA
            LOCATION '{escape_sql_string_literal(str(alternate_path))}'
            """
        )

        assert not (alternate_path / "_delta_log").exists()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_delta_io_create_table_rejects_mismatched_existing_log_schema(spark, tmp_path):
    delta_path = tmp_path / "delta_existing_schema"
    table_name = "delta_existing_schema_mismatch_test"

    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.createDataFrame([Row(id=1, name="one")]).write.format("delta").save(str(delta_path))
    try:
        with pytest.raises(Exception, match="different schema"):
            spark.sql(
                f"""
                CREATE TABLE {table_name} (
                  id STRING,
                  name STRING
                )
                USING DELTA
                LOCATION '{escape_sql_string_literal(str(delta_path))}'
                """
            )
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_delta_io_create_table_rejects_mismatched_existing_log_nullability(spark, tmp_path):
    delta_path = tmp_path / "delta_existing_nullability"
    table_name = "delta_existing_nullability_mismatch_test"

    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.createDataFrame([Row(id=1, name="one")]).write.format("delta").save(str(delta_path))
    try:
        with pytest.raises(Exception, match=r"different schema.*nullable"):
            spark.sql(
                f"""
                CREATE TABLE {table_name} (
                  id BIGINT NOT NULL,
                  name STRING
                )
                USING DELTA
                LOCATION '{escape_sql_string_literal(str(delta_path))}'
                """
            )
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_delta_io_create_table_if_not_exists_on_existing_location_with_map_columns(spark, tmp_path):
    delta_path = tmp_path / "delta_existing_map_columns"
    escaped_path = escape_sql_string_literal(str(delta_path))
    table_name = "delta_existing_map_columns_test"
    reregistered_name = "delta_existing_map_columns_reregistered_test"
    mismatched_name = "delta_existing_map_columns_mismatch_test"
    mismatched_struct_name = "delta_existing_map_columns_struct_mismatch_test"

    for name in (table_name, reregistered_name, mismatched_name, mismatched_struct_name):
        spark.sql(f"DROP TABLE IF EXISTS {name}")

    try:
        ddl_columns = """
            m MAP<STRING, STRING>,
            nested_m MAP<STRING, MAP<STRING, STRING>>,
            arr_m ARRAY<MAP<STRING, STRING>>,
            s STRUCT<k: STRING>,
            a STRING
        """
        spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {table_name} ({ddl_columns})
            USING DELTA
            LOCATION '{escaped_path}'
            """
        )
        spark.sql(
            f"""
            INSERT INTO {table_name}
            VALUES (
              map('k', 'v'),
              map('outer', map('inner', 'val')),
              array(map('ak', 'av')),
              named_struct('k', 'sv'),
              'x'
            )
            """  # noqa: S608
        )

        # Re-register the existing Delta location under a table name not in the catalog.
        spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {reregistered_name} ({ddl_columns})
            USING DELTA
            LOCATION '{escaped_path}'
            """
        )
        rows = spark.sql(f"SELECT m, nested_m, arr_m, s, a FROM {reregistered_name}").collect()  # noqa: S608
        assert rows == [
            Row(
                m={"k": "v"},
                nested_m={"outer": {"inner": "val"}},
                arr_m=[{"ak": "av"}],
                s=Row(k="sv"),
                a="x",
            )
        ]

        # A real map value type mismatch must still be rejected.
        with pytest.raises(Exception, match="different schema"):
            spark.sql(
                f"""
                CREATE TABLE IF NOT EXISTS {mismatched_name} (
                  m MAP<STRING, INT>,
                  nested_m MAP<STRING, MAP<STRING, STRING>>,
                  arr_m ARRAY<MAP<STRING, STRING>>,
                  s STRUCT<k: STRING>,
                  a STRING
                )
                USING DELTA
                LOCATION '{escaped_path}'
                """
            )

        # A struct field name mismatch must still be rejected.
        with pytest.raises(Exception, match="different schema"):
            spark.sql(
                f"""
                CREATE TABLE IF NOT EXISTS {mismatched_struct_name} (
                  m MAP<STRING, STRING>,
                  nested_m MAP<STRING, MAP<STRING, STRING>>,
                  arr_m ARRAY<MAP<STRING, STRING>>,
                  s STRUCT<other: STRING>,
                  a STRING
                )
                USING DELTA
                LOCATION '{escaped_path}'
                """
            )
    finally:
        for name in (table_name, reregistered_name, mismatched_name, mismatched_struct_name):
            spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_delta_io_create_or_replace_existing_table_with_same_schema_clears_rows(spark, tmp_path):
    delta_path = tmp_path / "delta_replace_existing"
    table_name = "delta_create_or_replace_existing_test"

    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id BIGINT,
              name STRING
            )
            USING DELTA
            LOCATION '{escape_sql_string_literal(str(delta_path))}'
            """
        )
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'one')")  # noqa: S608

        spark.sql(
            f"""
            CREATE OR REPLACE TABLE {table_name} (
              id BIGINT,
              name STRING
            )
            USING DELTA
            LOCATION '{escape_sql_string_literal(str(delta_path))}'
            """
        )

        rows = spark.sql(f"SELECT id, name FROM {table_name} ORDER BY id").collect()  # noqa: S608
        assert rows == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_delta_io_create_or_replace_existing_table_replaces_metadata_and_clears_rows(spark, tmp_path):
    delta_path = tmp_path / "delta_replace_existing_clears_rows"
    table_name = "delta_create_or_replace_existing_clear_test"

    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id BIGINT,
              name STRING
            )
            USING DELTA
            LOCATION '{escape_sql_string_literal(str(delta_path))}'
            """
        )
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'one')")  # noqa: S608

        spark.sql(
            f"""
            CREATE OR REPLACE TABLE {table_name} (
              replacement STRING
            )
            USING DELTA
            LOCATION '{escape_sql_string_literal(str(delta_path))}'
            """
        )

        rows = spark.sql(f"SELECT replacement FROM {table_name}").collect()  # noqa: S608
        assert rows == []

        latest_log = sorted((delta_path / "_delta_log").glob("*.json"))[-1]
        latest_actions = [json.loads(line) for line in latest_log.read_text(encoding="utf-8").splitlines()]
        metadata_actions = [action["metaData"] for action in latest_actions if "metaData" in action]
        remove_actions = [action["remove"] for action in latest_actions if "remove" in action]
        assert len(metadata_actions) == 1
        assert json.loads(metadata_actions[0]["schemaString"])["fields"][0]["name"] == "replacement"
        assert [action["path"] for action in remove_actions]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_delta_io_create_or_replace_existing_table_requires_schema(spark, tmp_path):
    delta_path = tmp_path / "delta_replace_existing_no_schema"
    table_name = "delta_create_or_replace_no_schema_test"

    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id BIGINT
            )
            USING DELTA
            LOCATION '{escape_sql_string_literal(str(delta_path))}'
            """
        )

        with pytest.raises(Exception, match="schema is not provided"):
            spark.sql(
                f"""
                CREATE OR REPLACE TABLE {table_name}
                USING DELTA
                LOCATION '{escape_sql_string_literal(str(delta_path))}'
                """
            )
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_delta_io_replace_table_missing_errors_without_materializing_log(spark, tmp_path):
    delta_path = tmp_path / "delta_replace_missing"
    table_name = "delta_replace_missing_test"

    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    try:
        with pytest.raises(Exception, match=r"(?i)(not found|does not exist|table_or_view_not_found)"):
            spark.sql(
                f"""
                REPLACE TABLE {table_name} (
                  id BIGINT
                )
                USING DELTA
                LOCATION '{escape_sql_string_literal(str(delta_path))}'
                """
            )

        assert not (delta_path / "_delta_log").exists()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_delta_io_replace_table_as_select_missing_errors_without_materializing_log(spark, tmp_path):
    delta_path = tmp_path / "delta_replace_as_select_missing"
    table_name = "delta_replace_as_select_missing_test"

    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    try:
        with pytest.raises(Exception, match=r"(?i)(not found|does not exist|table_or_view_not_found)"):
            spark.sql(
                f"""
                REPLACE TABLE {table_name}
                USING DELTA
                LOCATION '{escape_sql_string_literal(str(delta_path))}'
                AS SELECT 1 AS id
                """
            )

        assert not (delta_path / "_delta_log").exists()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_delta_io_append_mode(spark, delta_test_data, tmp_path):
    """Test Delta Lake append mode"""
    delta_path = tmp_path / "delta_table"
    delta_table_path = f"{delta_path}"

    df1 = spark.createDataFrame(delta_test_data)

    df1.write.format("delta").mode("overwrite").save(str(delta_path))

    # Keep lifecycle assertion in Python tests (BDD covers structural layout separately).
    files_v0 = set(get_data_files(str(delta_path)))
    assert len(files_v0) > 0, "Initial write should create files"

    append_data = [
        Row(id=13, event="C", score=0.89),
        Row(id=14, event="D", score=0.67),
    ]
    df2 = spark.createDataFrame(append_data)

    df2.write.format("delta").mode("append").save(str(delta_path))

    files_v1 = set(get_data_files(str(delta_path)))
    assert_file_lifecycle(files_v0, files_v1, "append")

    result_df = spark.read.format("delta").load(delta_table_path).sort("id")

    expected_data = pd.DataFrame(
        {
            "id": [10, 11, 12, 13, 14],
            "event": ["A", "B", "A", "C", "D"],
            "score": [0.98, 0.54, 0.76, 0.89, 0.67],
        }
    ).astype({"id": "int32", "event": "string", "score": "float64"})

    assert_frame_equal(result_df.toPandas(), expected_data.sort_values("id").reset_index(drop=True), check_dtype=False)


def test_delta_io_overwrite_mode(spark, delta_test_data, tmp_path):
    """Test Delta Lake overwrite mode"""
    delta_path = tmp_path / "delta_table"
    delta_table_path = f"{delta_path}"

    df1 = spark.createDataFrame(delta_test_data)

    df1.write.format("delta").mode("overwrite").save(str(delta_path))

    files_v0 = set(get_data_files(str(delta_path)))
    assert len(files_v0) > 0, "Initial write should create files"

    new_data = [
        Row(id=20, event="X", score=0.95),
        Row(id=21, event="Y", score=0.88),
    ]
    df2 = spark.createDataFrame(new_data)

    df2.write.format("delta").mode("overwrite").save(str(delta_path))

    files_v1 = set(get_data_files(str(delta_path)))
    assert len(files_v1) > len(files_v0), "Overwrite should create new data files"

    result_df = spark.read.format("delta").load(delta_table_path).sort("id")

    expected_data = pd.DataFrame({"id": [20, 21], "event": ["X", "Y"], "score": [0.95, 0.88]}).astype(
        {"id": "int32", "event": "string", "score": "float64"}
    )

    assert_frame_equal(result_df.toPandas(), expected_data.sort_values("id").reset_index(drop=True), check_dtype=False)


REPLACE_WHERE_CHECK = "spark.databricks.delta.replaceWhere.constraintCheck.enabled"


@pytest.fixture
def replace_where_check(spark, request):
    previous = spark.conf.get(REPLACE_WHERE_CHECK, None)
    value = getattr(request, "param", None)
    if value is None:
        spark.conf.unset(REPLACE_WHERE_CHECK)
    else:
        spark.conf.set(REPLACE_WHERE_CHECK, value)
    try:
        yield
    finally:
        if previous is None:
            spark.conf.unset(REPLACE_WHERE_CHECK)
        else:
            spark.conf.set(REPLACE_WHERE_CHECK, previous)


def _delta_commits(path):
    return {file.name: file.read_bytes() for file in sorted((path / "_delta_log").glob("*.json"))}


def _delta_metadata(path):
    return next(
        action["metaData"]
        for commit in reversed(list(_delta_commits(path).values()))
        for line in commit.splitlines()
        if "metaData" in (action := json.loads(line))
    )


def _conditional_overwrite(spark, frame, path, table, api, predicate):
    writer = frame.write.format("delta").mode("overwrite").option("replaceWhere", predicate)
    if api == "path":
        writer.save(str(path))
    elif api == "sink":
        writer.option("path", str(path)).save()
    elif api == "table":
        writer.saveAsTable(table)
    elif api == "v2":
        frame.writeTo(table).overwrite(F.expr(predicate))
    else:
        view = f"{table}_input"
        frame.createOrReplaceTempView(view)
        try:
            spark.sql(f"INSERT INTO {table} REPLACE WHERE {predicate} SELECT * FROM {view}")  # noqa: S608
        finally:
            spark.catalog.dropTempView(view)


@pytest.mark.parametrize("api", ["table", "path", "sink", "v2", "sql"])
@pytest.mark.parametrize("partitioned", [False, True], ids=["data", "partition"])
@pytest.mark.usefixtures("replace_where_check")
def test_delta_io_conditional_overwrite_validates_input(spark, tmp_path, api, partitioned):
    path = tmp_path / "conditional_input"
    table = "delta_conditional_input"
    partition = "PARTITIONED BY (p)" if partitioned else ""
    spark.sql(
        f"CREATE TABLE {table} (p INT, v INT) USING DELTA {partition} LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql("INSERT INTO delta_conditional_input VALUES (NULL, 0), (1, 10), (2, 11)")
        before = _delta_commits(path)
        initial = spark.table(table).orderBy("v").collect()
        # A matching row must not hide an invalid row in the same input.
        invalid = spark.createDataFrame([(1, 20), (2, 21)], "p INT, v INT")
        with pytest.raises(Exception, match="DELTA_REPLACE_WHERE_MISMATCH"):
            _conditional_overwrite(spark, invalid, path, table, api, "p = 1")
        assert _delta_commits(path) == before
        assert spark.table(table).orderBy("v").collect() == initial

        valid = spark.createDataFrame([(1, 20)], "p INT, v INT")
        _conditional_overwrite(spark, valid, path, table, api, "p = 1")
        assert spark.table(table).orderBy("v").collect() == [(None, 0), (2, 11), (1, 20)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("predicate", "incoming", "expected", "error"),
    [
        ("p = 1", [], [(None, 0), (2, 11)], None),
        ("p = 1", [(None, 20)], None, "DELTA_REPLACE_WHERE_MISMATCH"),
        ("p IS NULL", [(None, 20)], [(1, 10), (2, 11), (None, 20)], None),
        ("p = 1 OR NULL", [(2, 20)], None, "DELTA_REPLACE_WHERE_MISMATCH"),
        ("true", [(1, 20)], [(1, 20)], None),
        ("false", [(1, 20)], [(None, 0), (1, 10), (2, 11), (1, 20)], None),
        ("p = 1 AND false", [(1, 20)], [(None, 0), (1, 10), (2, 11), (1, 20)], None),
        ("false AND p = 1", [(2, 20)], None, "DELTA_REPLACE_WHERE_MISMATCH"),
        ("p = 1 AND NULL", [(1, 20)], [(None, 0), (1, 10), (2, 11), (1, 20)], None),
    ],
    ids=["empty", "null-input", "is-null", "or-null", "true", "false", "and-false", "and-invalid", "and-null"],
)
@pytest.mark.usefixtures("replace_where_check")
def test_delta_io_replace_where_constraint_selection(spark, tmp_path, predicate, incoming, expected, error):
    # Constraint extraction selects column-bearing conjuncts.
    path = tmp_path / "constraint_selection"
    initial = [(None, 0), (1, 10), (2, 11)]
    spark.createDataFrame(initial, "p INT, v INT").write.format("delta").save(str(path))
    before = _delta_commits(path)
    frame = spark.createDataFrame(incoming, "p INT, v INT")
    if error:
        with pytest.raises(Exception, match=error):
            _conditional_overwrite(spark, frame, path, None, "path", predicate)
        assert _delta_commits(path) == before
        expected = initial
    else:
        _conditional_overwrite(spark, frame, path, None, "path", predicate)
    assert spark.read.format("delta").load(str(path)).orderBy("v").collect() == expected


@pytest.mark.usefixtures("replace_where_check")
def test_delta_io_replace_where_session_timestamp(spark, tmp_path):
    path = tmp_path / "replace_where_timestamp"
    with _settings(spark, **{"spark.sql.session.timeZone": "America/Los_Angeles"}):
        # Spark moves a missing local time forward and chooses the earlier instant of an overlap.
        rows = spark.sql(
            """
            SELECT * FROM VALUES
              (TIMESTAMP_NTZ '2024-03-10 02:30:00', TIMESTAMP '2024-03-10 03:30:00-07:00', 1),
              (TIMESTAMP_NTZ '2024-11-03 01:30:00', TIMESTAMP '2024-11-03 01:30:00-07:00', 2),
              (TIMESTAMP_NTZ '2024-11-03 01:30:00', TIMESTAMP '2024-11-03 01:30:00-08:00', 3)
            AS input(wall, instant, id)
            """
        )
        rows.write.format("delta").save(str(path))
        source = spark.read.format("delta").load(str(path))
        before = _delta_commits(path)
        with pytest.raises(Exception, match="DELTA_REPLACE_WHERE_MISMATCH"):
            _conditional_overwrite(spark, source.where("id = 3"), path, None, "path", "wall = instant")
        assert _delta_commits(path) == before

        replacement = source.where("id < 3").selectExpr("wall", "instant", "id + 10 AS id")
        _conditional_overwrite(spark, replacement, path, None, "path", "wall = instant")
        assert spark.read.format("delta").load(str(path)).select("id").orderBy("id").collect() == [(3,), (11,), (12,)]


@pytest.mark.usefixtures("replace_where_check")
@pytest.mark.parametrize(
    ("columns", "expected_v", "omittable"),
    [
        pytest.param("p INT, v INT", None, True, id="nullable"),
        pytest.param("p INT NOT NULL, v INT", None, True, id="unrelated-not-null"),
        pytest.param("p INT, v INT DEFAULT 7", 7, True, id="default"),
        pytest.param("p INT, v INT GENERATED ALWAYS AS (p + 10)", 11, True, id="generated"),
        pytest.param("p INT, v INT NOT NULL", None, False, id="required"),
    ],
)
@pytest.mark.parametrize("merge_schema", [None, "false", "true"], ids=["default-option", "no-merge", "merge"])
def test_delta_io_save_as_table_replace_where_completes_omitted_columns(
    spark, tmp_path, columns, expected_v, omittable, merge_schema
):
    # Spark 4.2.0 / Delta 4.4.0 completes omitted columns with either mergeSchema setting.
    path = tmp_path / "omitted_columns"
    table = "delta_replace_where_omitted_columns"
    properties = " TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')" if "DEFAULT" in columns else ""
    spark.sql(
        f"CREATE TABLE {table} ({columns}) USING DELTA LOCATION '{escape_sql_string_literal(str(path))}'{properties}"
    )
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1, 11), (2, 12)")  # noqa: S608
        metadata = _delta_metadata(path)
        before = {file.relative_to(path): file.read_bytes() for file in path.rglob("*") if file.is_file()}
        writer = (
            spark.createDataFrame([(1,)], "p INT")
            .write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", "p = 1")
        )
        if merge_schema is not None:
            writer = writer.option("mergeSchema", merge_schema)
        if omittable:
            writer.saveAsTable(table)
            expected = [(1, expected_v), (2, 12)]
        else:
            with pytest.raises(Exception, match=r"(?i)(missing|not found|not.null)"):
                writer.saveAsTable(table)
            assert {file.relative_to(path): file.read_bytes() for file in path.rglob("*") if file.is_file()} == before
            expected = [(1, 11), (2, 12)]
        assert spark.table(table).orderBy("p").collect() == expected
        assert spark.read.format("delta").load(str(path)).orderBy("p").collect() == expected
        assert _delta_metadata(path) == metadata
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetAttributionText: Credit: https://github.com/delta-io/delta/blob/88c008d55b38fb8f49a9a80982004cb5b06a2b59/spark/src/test/scala/org/apache/spark/sql/delta/GeneratedColumnSuite.scala#L815-L839
@pytest.mark.parametrize("merge_schema", [None, "false", "true"], ids=["default-option", "no-merge", "merge"])
@pytest.mark.parametrize("case_sensitive", ["false", "true"])
@pytest.mark.parametrize(
    ("kind", "row", "input_schema", "valid", "expected_row"),
    [
        pytest.param("plain", (1, 99), "p INT, v INT", True, (1, 99), id="plain"),
        pytest.param("plain", (99, 1), "V INT, P INT", True, (1, 99), id="plain-case-reordered"),
        pytest.param("default", (1, None), "p INT, v INT", True, (1, None), id="default-explicit-null"),
        pytest.param("generated", (1, 11), "p INT, v INT", True, (1, 11), id="generated-correct"),
        pytest.param("generated", (1, 999), "p INT, v INT", False, None, id="generated-wrong"),
        pytest.param("generated", (1, None), "p INT, v INT", False, None, id="generated-null"),
        pytest.param("generated", (None, None), "p INT, v INT", True, (None, None), id="generated-both-null"),
        pytest.param("generated", (None, 11), "p INT, v INT", False, None, id="generated-source-null"),
        pytest.param("generated", (None,), "p INT", True, (None, None), id="generated-omitted-null"),
        pytest.param("generated", (11, 1), "V INT, P INT", True, (1, 11), id="generated-case-reordered"),
        pytest.param("generated", (999, 1), "V INT, P INT", False, None, id="generated-case-wrong"),
    ],
)
@pytest.mark.usefixtures("replace_where_check")
def test_delta_io_replace_where_compatible_input(
    spark, tmp_path, merge_schema, case_sensitive, kind, row, input_schema, valid, expected_row
):
    # Generated-column NULL cases re-express Delta 4.4.0 GeneratedColumnSuite's null-safe check.
    previous = spark.conf.get("spark.sql.caseSensitive")
    path = tmp_path / "compatible_input"
    table = "delta_replace_where_compatible_input"
    expression = {"plain": "", "default": "DEFAULT 7", "generated": "GENERATED ALWAYS AS (p + 10)"}[kind]
    properties = " TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')" if kind == "default" else ""
    spark.sql(
        f"CREATE TABLE {table} (p INT, v INT {expression}) USING DELTA "
        f"LOCATION '{escape_sql_string_literal(str(path))}'{properties}"
    )
    try:
        spark.conf.set("spark.sql.caseSensitive", case_sensitive)
        spark.sql(f"INSERT INTO {table} VALUES (1, 11), (2, 12)")  # noqa: S608
        metadata = _delta_metadata(path)
        schema = spark.table(table).schema
        before = {file.relative_to(path): file.read_bytes() for file in path.rglob("*") if file.is_file()}
        writer = (
            spark.createDataFrame([row], input_schema)
            .write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", "p = 1 OR p IS NULL")
        )
        if merge_schema is not None:
            writer = writer.option("mergeSchema", merge_schema)
        if valid:
            writer.saveAsTable(table)
            expected = [expected_row, (2, 12)]
        else:
            with pytest.raises(Exception, match="DELTA_GENERATED_COLUMNS_VALUE_MISMATCH"):
                writer.saveAsTable(table)
            after = {file.relative_to(path): file.read_bytes() for file in path.rglob("*") if file.is_file()}
            assert {file: after[file] for file in before} == before
            # A failed task can leave uncommitted files from the retained-row branch,
            # as in Delta Spark. No log may be published and no invalid row written.
            for file in after.keys() - before.keys():
                assert file.suffix == ".parquet"
                assert pq.read_table(path / file).to_pylist() == [{"p": 2, "v": 12}]
            expected = [(1, 11), (2, 12)]
        assert spark.table(table).orderBy("p").collect() == expected
        reopened = spark.read.format("delta").load(str(path))
        assert reopened.orderBy("p").collect() == expected
        assert reopened.schema == schema
        assert _delta_metadata(path) == metadata
    finally:
        spark.conf.set("spark.sql.caseSensitive", previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetEnd


@pytest.mark.parametrize("merge_schema", [None, "false", "true"], ids=["default-option", "no-merge", "merge"])
@pytest.mark.parametrize("generation", ["ALWAYS", "BY DEFAULT"])
@pytest.mark.usefixtures("replace_where_check")
def test_delta_io_replace_where_preserves_identity_rules(spark, tmp_path, merge_schema, generation):
    path = tmp_path / "identity_input"
    table = "delta_replace_where_identity_input"
    spark.sql(
        f"CREATE TABLE {table} (p INT, v BIGINT GENERATED {generation} AS IDENTITY) USING DELTA "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(f"INSERT INTO {table} (p) VALUES (1)")  # noqa: S608
        spark.sql(f"INSERT INTO {table} (p) VALUES (2)")  # noqa: S608
        before = {file.relative_to(path): file.read_bytes() for file in path.rglob("*") if file.is_file()}
        writer = (
            spark.createDataFrame([(1, 40)], "p INT, v BIGINT")
            .write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", "p = 1")
        )
        if merge_schema is not None:
            writer = writer.option("mergeSchema", merge_schema)
        if generation == "ALWAYS":
            with pytest.raises(Exception, match="GENERATED ALWAYS AS IDENTITY"):
                writer.saveAsTable(table)
            assert {file.relative_to(path): file.read_bytes() for file in path.rglob("*") if file.is_file()} == before
            expected = [(1, 1), (2, 2)]
        else:
            writer.saveAsTable(table)
            expected = [(1, 40), (2, 2)]
        assert spark.table(table).orderBy("p").collect() == expected
        assert spark.read.format("delta").load(str(path)).orderBy("p").collect() == expected
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("row", "input_schema"),
    [
        pytest.param((1, 99), "p INT, extra INT", id="extra-and-omitted"),
        pytest.param((1, 11, 99), "p INT, v INT, extra INT", id="extra"),
        pytest.param((1,), "p BIGINT", id="type-change-and-omitted"),
        pytest.param((1, 11), "p BIGINT, v INT", id="type-change"),
        pytest.param(("1",), "p STRING", id="string-and-omitted"),
    ],
)
@pytest.mark.usefixtures("replace_where_check")
def test_delta_io_replace_where_merge_does_not_discard_schema_changes(spark, tmp_path, row, input_schema):
    path = tmp_path / "merge_schema_changes"
    table = "delta_merge_schema_changes"
    spark.sql(f"CREATE TABLE {table} (p INT, v INT) USING DELTA LOCATION '{escape_sql_string_literal(str(path))}'")
    try:
        spark.sql("INSERT INTO delta_merge_schema_changes VALUES (1, 11), (2, 12)")
        before = {file.relative_to(path): file.read_bytes() for file in path.rglob("*") if file.is_file()}
        # Conditional schema evolution is unsupported; completion must not drop extra
        # fields or cast away a type mismatch to make the write succeed.
        with pytest.raises(Exception, match=r"(?i)(schema|field|type)"):
            spark.createDataFrame([row], input_schema).write.format("delta").mode("overwrite").option(
                "replaceWhere", "p = 1"
            ).option("mergeSchema", "true").saveAsTable(table)
        assert {file.relative_to(path): file.read_bytes() for file in path.rglob("*") if file.is_file()} == before
        assert spark.table(table).orderBy("p").collect() == [(1, 11), (2, 12)]
        assert spark.read.format("delta").load(str(path)).orderBy("p").collect() == [(1, 11), (2, 12)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("case_sensitive", ["false", "true"])
@pytest.mark.parametrize("full_width", [False, True], ids=["omitted", "full-width"])
@pytest.mark.parametrize(
    ("row", "input_schema", "ambiguous"),
    [
        pytest.param((1,), "P INT", False, id="case-match"),
        pytest.param((1, 1), "p INT, p INT", True, id="duplicate"),
        pytest.param((1, 1), "p INT, P INT", True, id="case-duplicate"),
    ],
)
@pytest.mark.usefixtures("replace_where_check")
def test_delta_io_replace_where_merge_omitted_column_names(
    spark, tmp_path, case_sensitive, full_width, row, input_schema, ambiguous
):
    if full_width:
        row = (*row, 21) if ambiguous else (*row, 11, 21)
        input_schema += ", w INT" if ambiguous else ", V INT, W INT"
    previous = spark.conf.get("spark.sql.caseSensitive")
    path = tmp_path / "merge_column_names"
    table = "delta_merge_column_names"
    spark.sql(
        f"CREATE TABLE {table} (p INT, v INT, w INT) USING DELTA LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.conf.set("spark.sql.caseSensitive", case_sensitive)
        spark.sql("INSERT INTO delta_merge_column_names VALUES (1, 11, 21), (2, 12, 22)")
        metadata = _delta_metadata(path)
        before = {file.relative_to(path): file.read_bytes() for file in path.rglob("*") if file.is_file()}
        writer = (
            spark.createDataFrame([row], input_schema)
            .write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", "p = 1")
            .option("mergeSchema", "true")
        )
        if ambiguous:
            with pytest.raises(Exception, match=r"(?i)(schema|field|ambiguous|duplicate)"):
                writer.saveAsTable(table)
            assert {file.relative_to(path): file.read_bytes() for file in path.rglob("*") if file.is_file()} == before
            expected = [(1, 11, 21), (2, 12, 22)]
        else:
            writer.saveAsTable(table)
            expected = [(1, 11, 21), (2, 12, 22)] if full_width else [(1, None, None), (2, 12, 22)]
        assert spark.table(table).orderBy("p").collect() == expected
        assert spark.read.format("delta").load(str(path)).orderBy("p").collect() == expected
        assert _delta_metadata(path) == metadata
    finally:
        spark.conf.set("spark.sql.caseSensitive", previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_delta_io_save_as_table_replace_where_preserves_metadata(spark, tmp_path):
    path = tmp_path / "table_identity"
    table = "delta_replace_where_identity"
    spark.sql(
        f"CREATE TABLE {table} (p INT NOT NULL, v INT) USING DELTA PARTITIONED BY (p) "
        f"LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ('owner.tag' = 'retained')"
    )
    try:
        spark.sql("INSERT INTO delta_replace_where_identity VALUES (1, 10), (2, 11)")
        metadata = _delta_metadata(path)
        schema = spark.table(table).schema
        description = spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()
        # Reordered columns exercise saveAsTable's name-based matching.
        frame = spark.createDataFrame([(20, 1)], "v INT, p INT")
        frame.write.format("DELTA").mode("overwrite").option("RePlAcEwHeRe", "p = 1").saveAsTable(table)
        assert spark.table(table).orderBy("v").collect() == [(2, 11), (1, 20)]
        assert spark.table(table).schema == schema
        assert spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect() == description
        assert _delta_metadata(path) == metadata

        before = _delta_commits(path)
        for frame, options, partition in [
            (spark.createDataFrame([(None, 21)], "p INT, v INT"), {}, None),
            (spark.createDataFrame([(1, 21)], "p INT, v INT"), {}, "v"),
            (spark.createDataFrame([(1, 21)], "p INT, v INT"), {"partitionOverwriteMode": "dynamic"}, None),
        ]:
            writer = frame.write.format("delta").mode("overwrite").option("replaceWhere", "p = 1").options(**options)
            if partition:
                writer = writer.partitionBy(partition)
            with pytest.raises(Exception, match=r"(?i)(null|partition)"):
                writer.saveAsTable(table)
            assert _delta_commits(path) == before
            assert spark.table(table).schema == schema
            assert _delta_metadata(path) == metadata
        assert spark.table(table).orderBy("v").collect() == [(2, 11), (1, 20)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("existing", "provider", "predicate", "method"),
    [
        (None, "delta", "p = 1", "saveAsTable"),
        ("parquet", "parquet", "p = 1", "saveAsTable"),
        ("delta", "parquet", "p = 1", "saveAsTable"),
        ("delta", "delta", None, "saveAsTable"),
        ("delta", "delta", "p = 1", "insertInto"),
    ],
    ids=["create", "non-delta", "provider-replacement", "ordinary-overwrite", "insert-into"],
)
def test_delta_io_v1_overwrite_intent_boundaries(spark, tmp_path, existing, provider, predicate, method):
    path = tmp_path / "overwrite_intent"
    table = "delta_overwrite_intent"
    try:
        if existing:
            spark.sql(
                f"CREATE TABLE {table} (p INT, v INT) USING {existing} LOCATION '{escape_sql_string_literal(str(path))}'"
            )
            spark.sql("INSERT INTO delta_overwrite_intent VALUES (1, 10), (2, 11)")
        writer = spark.createDataFrame([(2, 20)], "p INT, v INT").write.format(provider).mode("overwrite")
        if predicate:
            writer = writer.option("replaceWhere", predicate)
        if not existing:
            writer = writer.option("path", str(path))
        getattr(writer, method)(table)
        assert spark.table(table).collect() == [(2, 20)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.usefixtures("replace_where_check")
def test_delta_io_replace_where_check_switch(spark, tmp_path):
    path = tmp_path / "check_switch"
    table = "delta_replace_where_check_switch"
    spark.sql(
        f"CREATE TABLE {table} (p INT NOT NULL, v INT) USING DELTA LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT positive CHECK (v >= 0)")
        spark.sql("INSERT INTO delta_replace_where_check_switch VALUES (1, 10), (2, 11)")
        outside = spark.createDataFrame([(2, 20)], "p INT, v INT")
        for setting in [None, "true", "false", "true"]:
            if setting is None:
                spark.conf.unset(REPLACE_WHERE_CHECK)
            else:
                spark.conf.set(REPLACE_WHERE_CHECK, setting)
            writer = outside.write.format("delta").mode("overwrite").option("replaceWhere", "p = 1")
            # This is a session setting, not a per-write option.
            writer = writer.option(REPLACE_WHERE_CHECK, "false")
            before = _delta_commits(path)
            if setting == "false":
                writer.saveAsTable(table)
                assert spark.table(table).orderBy("v").collect() == [(2, 11), (2, 20)]
                for rows, schema, error in [
                    ([(None, 30)], "p INT, v INT", "NOT_NULL"),
                    ([(2, -1)], "p INT, v INT", "CONSTRAINT"),
                    ([(2,)], "p INT", "DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"),
                ]:
                    before_failure = _delta_commits(path)
                    with pytest.raises(Exception, match=error):
                        _conditional_overwrite(
                            spark, spark.createDataFrame(rows, schema), path, table, "table", "p = 1"
                        )
                    assert _delta_commits(path) == before_failure
            else:
                with pytest.raises(Exception, match="DELTA_REPLACE_WHERE_MISMATCH"):
                    writer.saveAsTable(table)
                assert _delta_commits(path) == before
        assert REPLACE_WHERE_CHECK not in _delta_metadata(path)["configuration"]
        before = _delta_commits(path)

        def overwrite_with_invalid_setting():
            spark.conf.set(REPLACE_WHERE_CHECK, "not-a-boolean")
            _conditional_overwrite(spark, outside, path, table, "v2", "p = 1")

        with pytest.raises(Exception, match="boolean"):
            overwrite_with_invalid_setting()
        assert _delta_commits(path) == before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetAttributionText: Credit: https://github.com/delta-io/delta/blob/051aac5e0d4dee202e1a2172437337317b3180a1/spark/src/test/scala/org/apache/spark/sql/delta/schema/SchemaEnforcementSuite.scala#L555-L570
@pytest.mark.parametrize("replace_where_check", [None, "false"], indirect=True)
@pytest.mark.parametrize("not_null", [False, True], ids=["nullable", "not-null"])
@pytest.mark.parametrize(
    ("row", "input_schema"),
    [((1, 20, 30), "p INT, v INT, extra INT"), ((1, 30), "p INT, extra INT")],
    ids=["extra", "extra-and-omitted"],
)
@pytest.mark.usefixtures("replace_where_check")
def test_delta_io_save_as_table_replace_where_rejects_extra_columns(spark, tmp_path, not_null, row, input_schema):
    # Semantic port of Delta 3.3.2's overwriteSchema/replaceWhere rejection, via saveAsTable.
    path = tmp_path / "extra_columns"
    table = "delta_replace_where_extra_columns"
    nullability = "NOT NULL" if not_null else ""
    spark.sql(
        f"CREATE TABLE {table} (p INT {nullability}, v INT) USING DELTA "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql("INSERT INTO delta_replace_where_extra_columns VALUES (1, 10), (2, 11)")
        before = _delta_commits(path)
        schema = spark.table(table).schema
        metadata = _delta_metadata(path)
        with pytest.raises(Exception, match=r"(?i)(schema|column)"):
            spark.createDataFrame([row], input_schema).write.format("delta").mode("overwrite").option(
                "replaceWhere", "p = 1"
            ).option("overwriteSchema", "true").saveAsTable(table)
        assert _delta_commits(path) == before
        assert spark.table(table).orderBy("v").collect() == [(1, 10), (2, 11)]
        assert spark.table(table).schema == schema
        assert _delta_metadata(path) == metadata

        # A valid retry still aligns columns by name and preserves the target metadata.
        spark.createDataFrame([(20, 1)], "v INT, p INT").write.format("delta").mode("overwrite").option(
            "replaceWhere", "p = 1"
        ).option("overwriteSchema", "true").saveAsTable(table)
        assert spark.table(table).orderBy("v").collect() == [(2, 11), (1, 20)]
        assert len(_delta_commits(path)) == len(before) + 1
        assert spark.table(table).schema == schema
        assert _delta_metadata(path) == metadata
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetEnd


@pytest.mark.parametrize("conditional", [False, True], ids=["ordinary-overwrite", "replace-where-merge-schema"])
def test_delta_io_save_as_table_overwrite_schema_evolution(spark, tmp_path, conditional):
    path = tmp_path / "schema_evolution"
    table = "delta_overwrite_schema_evolution"
    spark.sql(
        f"CREATE TABLE {table} (p INT NOT NULL, v INT) USING DELTA LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql("INSERT INTO delta_overwrite_schema_evolution VALUES (1, 10), (2, 11)")
        writer = (
            spark.createDataFrame([(1, 20, 30)], "p INT, v INT, extra INT")
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
        )
        if conditional:
            # Conditional schema evolution is not supported yet; it must not drop the extra column.
            before = _delta_commits(path)
            with pytest.raises(Exception, match="schema evolution not yet implemented"):
                writer.option("replaceWhere", "p = 1").option("mergeSchema", "true").saveAsTable(table)
            assert _delta_commits(path) == before
            expected = [(1, 10), (2, 11)]
            assert spark.table(table).columns == ["p", "v"]
        else:
            writer.saveAsTable(table)
            expected = [(1, 20, 30)]
            assert spark.table(table).columns == ["p", "v", "extra"]
        assert spark.table(table).orderBy("v").collect() == expected
        assert spark.read.format("delta").load(str(path)).orderBy("v").collect() == expected
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetAttributionText: Credit: https://github.com/delta-io/delta/blob/88c008d55b38fb8f49a9a80982004cb5b06a2b59/spark/src/test/scala/org/apache/spark/sql/delta/schema/SchemaUtilsSuite.scala#L2382-L2399
@pytest.mark.parametrize("api", ["path", "table"])
@pytest.mark.parametrize("overwrite_schema", [False, True], ids=["merge-only", "both-flags"])
@pytest.mark.usefixtures("replace_where_check")
def test_delta_io_replace_where_merge_preserves_field_metadata(spark, tmp_path, api, overwrite_schema):
    # Re-expresses the top-level nullable/metadata invariant from Delta 4.4.0 SchemaUtilsSuite.
    path = tmp_path / "merge_field_metadata"
    table = "delta_merge_field_metadata"
    spark.sql(
        f"CREATE TABLE {table} (p INT NOT NULL, v INT COMMENT 'keep') USING DELTA "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql("INSERT INTO delta_merge_field_metadata VALUES (1, 10), (2, 11)")
        metadata = _delta_metadata(path)
        fields = json.loads(metadata["schemaString"])["fields"]
        assert fields[0]["nullable"] is False
        assert fields[1]["metadata"]["comment"] == "keep"
        writer = (
            spark.createDataFrame([(1, 20)], "p INT, v INT")
            .write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", "p = 1")
            .option("mergeSchema", "true")
            .option("overwriteSchema", str(overwrite_schema).lower())
        )
        if api == "path":
            writer.save(str(path))
        else:
            writer.saveAsTable(table)
        expected = [(2, 11), (1, 20)]
        assert spark.read.format("delta").load(str(path)).orderBy("v").collect() == expected
        assert _delta_metadata(path) == metadata
        before = _delta_commits(path)
        # Reopening by path must still enforce the persisted NOT NULL constraint.
        with pytest.raises(Exception, match=r"(?i)(NOT_NULL|not null)"):
            spark.createDataFrame([(None, 30)], "p INT, v INT").write.format("delta").mode("append").save(str(path))
        assert _delta_commits(path) == before
        assert _delta_metadata(path) == metadata
        assert spark.read.format("delta").load(str(path)).orderBy("v").collect() == expected
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetEnd


@pytest.mark.parametrize("api", ["path", "table"])
@pytest.mark.usefixtures("replace_where_check")
def test_delta_io_replace_where_late_failure_does_not_commit(spark, tmp_path, api):
    path = tmp_path / "late_failure"
    table = "delta_replace_where_late_failure"
    spark.sql(f"CREATE TABLE {table} (p INT, v INT) USING DELTA LOCATION '{escape_sql_string_literal(str(path))}'")
    try:
        spark.sql("INSERT INTO delta_replace_where_late_failure VALUES (1, 10), (2, 11)")
        before = _delta_commits(path)
        active_files = {file: file.read_bytes() for file in path.rglob("*.parquet")}
        frame = spark.range(0, 50000, 1, 4).selectExpr(
            "CASE WHEN id = 49999 THEN 2 ELSE 1 END AS p", "CAST(id AS INT) AS v"
        )
        with pytest.raises(Exception, match="DELTA_REPLACE_WHERE_MISMATCH"):
            _conditional_overwrite(spark, frame, path, table, api, "p = 1")
        assert _delta_commits(path) == before
        assert all(file.read_bytes() == contents for file, contents in active_files.items())
        assert spark.read.format("delta").load(str(path)).orderBy("v").collect() == [(1, 10), (2, 11)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetAttributionText: Credit: https://github.com/delta-io/delta/blob/88c008d55b38fb8f49a9a80982004cb5b06a2b59/spark/src/test/scala/org/apache/spark/sql/delta/DeltaSuite.scala#L469-L536
@pytest.mark.parametrize("partitioned", [False, True], ids=["unpartitioned", "partitioned"])
@pytest.mark.parametrize("mapping", ["none", "name"])
@pytest.mark.parametrize(
    ("predicate", "incoming", "deleted_values"),
    [
        ("p = 1", [(1, 20)], [10, 12]),
        ("p = 1 AND v != 12", [(1, 20)], [10]),
        ("p = 1", [], [10, 12]),
        ("p IS NULL", [(None, 20)], [0]),
        ("true", [(1, 20)], [0, 10, 11, 12]),
    ],
    ids=["partition", "partial", "empty-input", "null-partition", "all-rows"],
)
@pytest.mark.usefixtures("replace_where_check")
def test_delta_io_replace_where_change_data(spark, tmp_path, partitioned, mapping, predicate, incoming, deleted_values):
    # Re-expresses the replacement CDC assertions in Delta 4.4.0 DeltaSuite.testReplaceWhereWithCdf.
    path = tmp_path / "replace_where_cdf"
    table = "delta_replace_where_cdf"
    partition = "PARTITIONED BY (p)" if partitioned else ""
    spark.sql(
        f"CREATE TABLE {table} (p INT, v INT) USING DELTA {partition} "
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true', 'delta.columnMapping.mode' = '{mapping}')"
    )
    try:
        initial = [(None, 0), (1, 10), (2, 11), (1, 12)]
        spark.createDataFrame(initial, "p INT, v INT").coalesce(1).write.format("delta").mode("append").save(str(path))
        metadata = _delta_metadata(path)
        frame = spark.createDataFrame(incoming, "p INT, v INT")
        _conditional_overwrite(spark, frame, path, table, "path", predicate)
        expected = sorted([row for row in initial if row[1] not in deleted_values] + incoming, key=lambda row: row[1])
        assert spark.read.format("delta").load(str(path)).orderBy("v").collect() == expected
        expected_changes = [(p, v, "delete", 2) for p, v in initial if v in deleted_values]
        expected_changes += [(p, v, "insert", 2) for p, v in incoming]
        expected_changes.sort(key=lambda row: row[1])
        changes = (
            spark.read.format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", 2)
            .option("endingVersion", 2)
            .load(str(path))
            .select("p", "v", "_change_type", "_commit_version")
            .orderBy("v")
            .collect()
        )
        assert changes == expected_changes
        # Explicit CDC is authoritative: remove actions cannot fill in missing change rows.
        actions = [json.loads(line) for line in _delta_commits(path)["00000000000000000002.json"].splitlines()]
        cdc = [action["cdc"] for action in actions if "cdc" in action]
        if cdc:
            fields = json.loads(metadata["schemaString"])["fields"]
            names = [field["metadata"].get("delta.columnMapping.physicalName", field["name"]) for field in fields]
            persisted = []
            for action in cdc:
                assert action["dataChange"] is False
                for row in pq.ParquetFile(path / action["path"]).read().to_pylist():
                    values = []
                    for name in names:
                        if name in action["partitionValues"]:
                            value = action["partitionValues"][name]
                            values.append(int(value) if value is not None else None)
                        else:
                            values.append(row[name])
                    persisted.append((*values, row["_change_type"], 2))
            assert sorted(persisted, key=lambda row: row[1]) == expected_changes
        assert _delta_metadata(path) == metadata
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetEnd


@pytest.mark.integration
@pytest.mark.usefixtures("replace_where_check")
def test_delta_io_replace_where_cross_engine_lifecycle(delta_jvm_spark, spark, tmp_path):
    path = tmp_path / "mapped_replace_where"
    table = "delta_mapped_replace_where"
    jvm_table = f"delta.`{escape_sql_identifier(str(path))}`"
    delta_jvm_spark.sql(
        f"CREATE TABLE {jvm_table} (p INT, v INT) USING DELTA PARTITIONED BY (p) "
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'name', 'delta.enableChangeDataFeed' = 'true')"
    )
    # The generated path in jvm_table is escaped as a SQL identifier above.
    delta_jvm_spark.sql(f"INSERT INTO {jvm_table} VALUES (NULL, 0), (1, 10), (2, 11)")  # noqa: S608
    spark.sql(f"CREATE TABLE {table} USING DELTA LOCATION '{escape_sql_string_literal(str(path))}'")
    try:
        metadata = _delta_metadata(path)
        incoming = spark.createDataFrame([(1, 20)], "p INT, v INT")
        _conditional_overwrite(spark, incoming, path, table, "table", "p = 1")
        with classic_spark_mode():
            assert delta_jvm_spark.read.format("delta").load(str(path)).orderBy("v").collect() == [
                (None, 0),
                (2, 11),
                (1, 20),
            ]
            delta_jvm_spark.createDataFrame([(2, 21)], "p INT, v INT").writeTo(jvm_table).overwrite(F.expr("p = 2"))
        expected = [(None, 0), (1, 20), (2, 21)]
        for engine in [spark, delta_jvm_spark]:
            with classic_spark_mode() if engine is delta_jvm_spark else nullcontext():
                assert engine.read.format("delta").load(str(path)).orderBy("v").collect() == expected
                before = _delta_commits(path)
                with pytest.raises(Exception, match="DELTA_REPLACE_WHERE_MISMATCH"):
                    engine.createDataFrame([(1, 30), (None, 31)], "p INT, v INT").write.format("delta").mode(
                        "overwrite"
                    ).option("replaceWhere", "p = 1").save(str(path))
                assert _delta_commits(path) == before
                changes = (
                    engine.read.format("delta")
                    .option("readChangeFeed", "true")
                    .option("startingVersion", 2)
                    .option("endingVersion", 3)
                    .load(str(path))
                    .select("p", "v", "_change_type", "_commit_version")
                    .orderBy("_commit_version", "v")
                    .collect()
                )
                assert changes == [
                    (1, 10, "delete", 2),
                    (1, 20, "insert", 2),
                    (2, 11, "delete", 3),
                    (2, 21, "insert", 3),
                ]
        assert _delta_metadata(path) == metadata
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/test/scala/org/apache/spark/sql/delta/DeltaInsertReplaceOnDFWriterTests.scala
@pytest.mark.parametrize(
    ("api", "condition", "deleted"),
    [
        ("save", "t.k < s.k AND abs(t.v) < 15", [10, 11, 12]),
        ("table", "t.k <=> s.k", [13, 14]),
        ("insert", "t.k = s.k", [13]),
        ("save", "s.k = t.k AND t.v > s.v", []),
        ("save", "t.k <=> s.k AND s.v - 7 = t.v", [13, 14]),
        ("sql", "t.k < s.k AND abs(t.v) < 15", [10, 11, 12]),
        ("sql_by_name", "t.k <=> s.k", [13, 14]),
    ],
)
def test_delta_io_replace_on(spark, tmp_path, api, condition, deleted):
    # Writer results and change events checked with Spark 4.3.0 and Delta 4.5.0.
    path = tmp_path / "replace_on"
    table = "delta_replace_on"
    spark.sql(
        f"CREATE TABLE {table} (k INT, v INT) USING DELTA PARTITIONED BY (k) "
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
    )
    try:
        initial = [(1, 10), (1, 11), (2, 12), (3, 13), (None, 14), (1, 15), (4, 16)]
        spark.createDataFrame(initial, "k INT, v INT").coalesce(1).write.format("delta").mode("append").save(str(path))
        before = _delta_commits(path)
        incoming = [(3, 20), (3, 20), (None, 21)]
        frame = spark.sql("SELECT * FROM VALUES (3, 20), (3, 20), (NULL, 21) AS x(k, v)")
        if api == "sql":
            spark.sql(
                f"INSERT INTO {table} AS t REPLACE ON {condition} "  # noqa: S608
                "SELECT * FROM VALUES (3, 20), (3, 20), (NULL, 21) AS s(k, v)"
            )
        elif api == "sql_by_name":
            spark.sql(
                f"INSERT INTO {table} t BY NAME REPLACE ON ({condition}) "  # noqa: S608
                "(SELECT * FROM VALUES (20, 3), (20, 3), (21, NULL) AS src(v, k)) s"
            )
        else:
            if api == "table":
                frame = frame.select("v", "k")
            writer = (
                frame.alias("s").write.format("delta").mode("overwrite").options(replaceOn=condition, targetAlias="T")
            )
            if api == "table":
                writer.saveAsTable(table)
            elif api == "insert":
                writer.insertInto(table)
            else:
                writer.save(str(path))

        expected = [row for row in initial if row[1] not in deleted] + incoming
        assert spark.read.format("delta").load(str(path)).orderBy("v").collect() == expected
        after = _delta_commits(path)
        assert len(after) == len(before) + 1
        assert before.items() <= after.items()
        actions = [json.loads(line) for line in after[f"{len(before):020}.json"].splitlines()]
        [commit] = [action["commitInfo"] for action in actions if "commitInfo" in action]
        assert commit["operation"] == "WRITE"
        params = commit["operationParameters"]
        assert params["mode"] == "Overwrite"
        assert "replaceOnCond" in params
        assert "replaceUsingCols" not in params
        if api in ("save", "insert", "table"):
            assert params["replaceOnCond"] == condition
        changed_partitions = {None if k is None else str(k) for k, v in initial if v in deleted}
        initial_actions = [json.loads(line) for line in before[f"{len(before) - 1:020}.json"].splitlines()]
        initial_adds = [action["add"] for action in initial_actions if "add" in action]
        assert {a["remove"]["path"] for a in actions if "remove" in a} == {
            add["path"] for add in initial_adds if add["partitionValues"]["k"] in changed_partitions
        }
        changes = (
            spark.read.format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", len(before))
            .load(str(path))
            .select("k", "v", "_change_type")
            .orderBy("v")
            .collect()
        )
        assert changes == [(k, v, "delete") for k, v in initial if v in deleted] + [
            (k, v, "insert") for k, v in incoming
        ]
        frame.limit(0).write.format("delta").mode("overwrite").option("replaceOn", "true").save(str(path))
        assert _delta_commits(path) == after
        assert spark.table(table).orderBy("v").collect() == expected
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_delta_io_replace_on_errors_preserve_target(spark, tmp_path):
    path = tmp_path / "replace_on"
    frame = spark.createDataFrame([(1, 10)], "k INT, v INT")
    frame.write.format("delta").save(str(path))
    before = _delta_commits(path)
    files = get_data_files(str(path))
    for condition, alias, error in [
        ("s.k = s.k", "s", "DELTA_INSERT_REPLACE_ON_AMBIGUOUS_COLUMNS_IN_CONDITION"),
        ("t.k = s.k AND v <> s.v", "t", "DELTA_INSERT_REPLACE_ON_AMBIGUOUS_COLUMNS_IN_CONDITION"),
        ("t.k = wrong.k", "t", "DELTA_INSERT_REPLACE_ON_UNRESOLVED_COLUMNS_IN_CONDITION"),
        ("t.k", "t", "DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN"),
        ("NULL", "t", "DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN"),
        ("rand() < 0.5", "t", "INVALID_NON_DETERMINISTIC_EXPRESSIONS"),
    ]:
        with pytest.raises(Exception, match=error):
            frame.alias("s").write.format("delta").mode("overwrite").options(
                replaceOn=condition, targetAlias=alias
            ).save(str(path))
    for options, error in [
        ({"replaceWhere": "k = 1"}, "DELTA_OVERWRITE_BY_FILTER_INCOMPATIBLE"),
        ({"dataChange": False}, "DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS"),
        ({"overwriteSchema": True}, "DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS"),
        ({"partitionOverwriteMode": "static"}, "DELTA_DYNAMIC_PARTITION_OVERWRITE"),
    ]:
        with pytest.raises(Exception, match=error):
            frame.write.format("delta").mode("overwrite").options(replaceOn="true", **options).save(str(path))
    assert _delta_commits(path) == before
    assert get_data_files(str(path)) == files
    assert spark.read.format("delta").load(str(path)).collect() == [(1, 10)]


# SPDX-SnippetEnd


@pytest.mark.parametrize(
    ("condition", "remaining"), [("true", []), ("false", [1, 2]), ("t.k = 2", [1]), ("s.k = 3", [])]
)
def test_delta_io_replace_on_one_sided(spark, tmp_path, condition, remaining):
    path = tmp_path / "one_sided"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(f"CREATE TABLE {target} (k INT) USING delta")
    spark.sql(f"INSERT INTO {target} VALUES (1), (2)")  # noqa: S608
    spark.sql(f"INSERT INTO {target} AS t REPLACE ON {condition} SELECT * FROM VALUES (3) AS s(k)")  # noqa: S608
    assert spark.table(target).orderBy("k").collect() == [(k,) for k in [*remaining, 3]]


def test_delta_io_replace_on_positional_assignment(spark, tmp_path):
    path = tmp_path / "positional"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.createDataFrame([(1, 10), (2, 11)], "k INT, v INT").write.format("delta").save(str(path))
    incoming = spark.sql("SELECT 30 AS v, 1 AS k").alias("s")
    incoming.write.format("delta").mode("overwrite").options(
        targetAlias="old rows", replaceOn="`old rows`.k = s.k"
    ).insertInto(target)
    assert spark.table(target).orderBy("k").collect() == [(2, 11), (30, 1)]


@pytest.mark.parametrize("api", ["sql", "insertInto"])
def test_delta_io_replace_on_duplicate_positional_names(spark, tmp_path, api):
    path = tmp_path / "duplicate_names"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql("SELECT 1 AS k, 10 AS v, 11 AS w").write.format("delta").save(str(path))
    source = "SELECT 1 AS k, 2 AS x, 3 AS x"

    def replace(condition):
        if api == "sql":
            spark.sql(f"INSERT INTO {target} AS t REPLACE ON {condition} ({source}) AS s")
        else:
            spark.sql(source).alias("s").write.format("delta").mode("overwrite").options(
                targetAlias="t", replaceOn=condition
            ).insertInto(target)

    # Delta Spark 4.5.0 permits repeated names unless the predicate refers to them.
    before = _delta_commits(path)
    with pytest.raises(Exception, match="ambiguous attribute"):
        replace("t.k = s.x")
    assert _delta_commits(path) == before
    replace("t.k = s.k")
    assert spark.table(target).collect() == [(1, 2, 3)]


@pytest.mark.parametrize("api", ["sql", "insertInto"])
def test_delta_io_replace_on_pre_assignment_values(spark, tmp_path, api):
    path = tmp_path / "pre_assignment"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.createDataFrame([(1, 10), (2, 11)], "k INT, v INT").write.format("delta").save(str(path))
    # Delta Spark 4.5.0 compares the original decimal and string, then stores integers.
    source = "SELECT 1.75 AS k, '02' AS v"
    condition = "t.k = s.k OR (t.k = 2 AND length(s.v) = 2)"
    if api == "sql":
        spark.sql(f"INSERT INTO {target} AS t REPLACE ON {condition} ({source}) AS s")
    else:
        spark.sql(source).alias("s").write.format("delta").mode("overwrite").options(
            targetAlias="t", replaceOn=condition
        ).insertInto(target)
    result = spark.table(target)
    assert result.schema.simpleString() == "struct<k:int,v:int>"
    assert result.orderBy("v").collect() == [(1, 2), (1, 10)]


def test_delta_io_replace_on_default_values(spark, tmp_path):
    spark.sql(
        "CREATE TABLE replace_on_defaults (k INT, v INT DEFAULT 7) USING DELTA "
        f"LOCATION '{escape_sql_string_literal(str(tmp_path / 'defaults'))}' "
        "TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')"
    )
    try:
        spark.sql("INSERT INTO replace_on_defaults VALUES (1, 10), (2, 20)")
        # Both defaults must be expanded, but only 2.00 matches before assignment to INT.
        spark.sql("INSERT INTO replace_on_defaults AS t REPLACE ON t.k = col1 VALUES (1.75, DEFAULT), (2.00, DEFAULT)")
        assert spark.table("replace_on_defaults").orderBy("k", "v").collect() == [(1, 7), (1, 10), (2, 7)]
    finally:
        spark.sql("DROP TABLE IF EXISTS replace_on_defaults")


@pytest.mark.parametrize("column", ["s", "t"])
@pytest.mark.parametrize(
    ("value", "error"),
    [
        ("named_struct('k', 2)", "DELTA_INSERT_REPLACE_ON_AMBIGUOUS_COLUMNS_IN_CONDITION"),
        ("array(1, 2)", "DELTA_INSERT_REPLACE_ON_AMBIGUOUS_COLUMNS_IN_CONDITION"),
        ("named_struct('other', 2)", "cannot resolve attribute"),
        ("2", "cannot resolve attribute"),
    ],
)
def test_delta_io_replace_on_alias_matching_column(spark, tmp_path, column, value, error):
    path = tmp_path / "ambiguous_nested"
    # Delta Spark resolves the nested path on the opposite side even when a qualifier matches.
    spark.sql(f"SELECT 1 AS k, {value} AS {column}").write.format("delta").save(str(path))
    before = _delta_commits(path)
    files = get_data_files(str(path))
    incoming = spark.sql(f"SELECT 1 AS k, {value} AS {column}").alias("s")
    with pytest.raises(Exception, match=error):
        incoming.write.format("delta").mode("overwrite").options(targetAlias="t", replaceOn="t.k = s.k").save(str(path))
    assert _delta_commits(path) == before
    assert get_data_files(str(path)) == files


@pytest.mark.parametrize(
    ("condition", "error"),
    [
        ("s.* IS NOT NULL", "INVALID_USAGE_OF_STAR_OR_REGEX"),
        ("* IS NULL", "INVALID_USAGE_OF_STAR_OR_REGEX"),
        ("user IS NOT NULL", "DELTA_INSERT_REPLACE_ON_UNRESOLVED_COLUMNS_IN_CONDITION"),
        ("current_date IS NOT NULL", "DELTA_INSERT_REPLACE_ON_UNRESOLVED_COLUMNS_IN_CONDITION"),
        ("wrong IS NULL OR k = s.k", "DELTA_INSERT_REPLACE_ON_AMBIGUOUS_COLUMNS_IN_CONDITION"),
    ],
)
def test_delta_io_replace_on_invalid_references(spark, tmp_path, condition, error):
    path = tmp_path / "invalid_references"
    spark.sql("SELECT 1 AS k").write.format("delta").save(str(path))
    before = _delta_commits(path)
    files = get_data_files(str(path))
    with pytest.raises(Exception, match=error):
        spark.sql("SELECT 2 AS k").alias("s").write.format("delta").mode("overwrite").options(
            targetAlias="t", replaceOn=condition
        ).save(str(path))
    assert _delta_commits(path) == before
    assert get_data_files(str(path)) == files


@pytest.mark.parametrize("mode", ["append", "ignore", "error", None])
def test_delta_io_replace_on_save_as_table_cannot_create(spark, tmp_path, mode):
    table = "replace_on_missing_table"
    path = tmp_path / "missing"
    writer = (
        spark.sql("SELECT 1 AS k")
        .alias("s")
        .write.format("delta")
        .options(path=str(path), targetAlias="t", replaceOn="t.k = s.k")
    )
    if mode is not None:
        writer = writer.mode(mode)
    try:
        # Delta Spark 4.5.0 routes these saveAsTable modes through table creation.
        with pytest.raises(Exception, match="DELTA_DFV2_CREATE_REPLACE_INCOMPATIBLE_REPLACE_ON_OR_USING"):
            writer.saveAsTable(table)
        assert not spark.catalog.tableExists(table)
        assert not path.exists()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("mode", ["append", "ignore", "error"])
def test_delta_io_replace_on_path_validates_syntax(spark, tmp_path, mode):
    path = tmp_path / "invalid_syntax"
    frame = spark.sql("SELECT 1 AS k")
    frame.write.format("delta").save(str(path))
    before = _delta_commits(path)
    with pytest.raises(Exception, match="invalid replaceOn expression"):
        frame.write.format("delta").mode(mode).option("replaceOn", "t.k =").save(str(path))
    assert _delta_commits(path) == before


@pytest.mark.parametrize("api", ["save", "saveAsTable"])
def test_delta_io_replace_on_case_sensitive_assignment(spark, tmp_path, api):
    path = tmp_path / "case_sensitive"
    table = "replace_on_case_sensitive"
    previous = spark.conf.get("spark.sql.caseSensitive")
    spark.sql(f"CREATE TABLE {table} (k INT, v INT) USING DELTA LOCATION '{escape_sql_string_literal(str(path))}'")
    try:
        spark.sql("INSERT INTO replace_on_case_sensitive VALUES (1, 10), (2, 20)")
        spark.conf.set("spark.sql.caseSensitive", "true")
        before = _delta_commits(path)

        def replace(condition, merge):
            source = spark.sql("SELECT 1 AS K, 30 AS V" + (", 40 AS extra" if merge else "")).alias("s")
            writer = (
                source.write.format("delta")
                .mode("overwrite")
                .options(replaceOn=condition, targetAlias="t", mergeSchema=merge)
            )
            if api == "save":
                writer.save(str(path))
            else:
                writer.saveAsTable(table)

        # Delta Spark checks the predicate against original names, then assigns by name ignoring case.
        with pytest.raises(Exception, match="DELTA_INSERT_REPLACE_ON_UNRESOLVED_COLUMNS_IN_CONDITION"):
            replace("t.k = s.k", False)
        assert _delta_commits(path) == before
        replace("t.k = s.K", False)
        assert spark.table(table).orderBy("k").collect() == [(1, 30), (2, 20)]
        replace("t.k = s.K AND t.v = s.V", True)
        result = spark.read.format("delta").load(str(path))
        assert result.columns == ["k", "v", "extra"]
        assert result.orderBy("k").collect() == [(1, 30, 40), (2, 20, None)]
    finally:
        spark.conf.set("spark.sql.caseSensitive", previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("name", ["current_date", "current_timestamp", "current_user"])
def test_delta_io_replace_on_sql_literal_names(spark, tmp_path, name):
    path = tmp_path / "literal_names"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(f"SELECT 1 AS `{name}`").write.format("delta").save(str(path))
    before = _delta_commits(path)
    with pytest.raises(Exception, match="DELTA_INSERT_REPLACE_ON_AMBIGUOUS_COLUMNS_IN_CONDITION"):
        spark.sql(f"INSERT INTO {target} AS t REPLACE ON {name} IS NOT NULL SELECT 2 AS `{name}`")
    assert _delta_commits(path) == before
    spark.sql(f"INSERT INTO {target} AS t REPLACE ON {name}() IS NOT NULL SELECT 2 AS `{name}`")
    assert spark.table(target).collect() == [(2,)]


def test_delta_io_replace_on_lambda_capture(spark, tmp_path):
    path = tmp_path / "lambda_capture"
    spark.sql("SELECT * FROM VALUES (1, 10), (2, 11) AS rows(k, v)").write.format("delta").save(str(path))
    # Delta Spark 4.5 resolves the captured k in the source before looking at the target.
    spark.sql("SELECT 2 AS k, 20 AS v").alias("s").write.format("delta").mode("overwrite").options(
        targetAlias="t", replaceOn="exists(array(t.k), x -> x = k)"
    ).save(str(path))
    assert spark.read.format("delta").load(str(path)).orderBy("k").collect() == [(1, 10), (2, 20)]


def test_delta_io_replace_on_lambda_scope(spark, tmp_path):
    path = tmp_path / "lambda_scope"
    # The lambda variable shadows a struct with the same name on both sides.
    query = "SELECT array(named_struct('x', 1)) AS k, named_struct('x', 2) AS p"
    spark.sql(query).write.format("delta").save(str(path))
    spark.sql(query).alias("s").write.format("delta").mode("overwrite").options(
        targetAlias="t", replaceOn="exists(t.k, p -> p.x = 1)"
    ).save(str(path))
    assert spark.read.format("delta").load(str(path)).selectExpr("k[0].x", "p.x").collect() == [(1, 2)]


def test_delta_io_replace_on_map_comparison(spark, tmp_path):
    path = tmp_path / "map_comparison"
    spark.sql("SELECT map(1, 1) AS k, 10 AS v").write.format("delta").save(str(path))
    before = _delta_commits(path)
    files = get_data_files(str(path))
    incoming = spark.sql("SELECT map(1, 1) AS k, 20 AS v").alias("s")
    for condition in ["t.k = s.k", "t.k <=> s.k", "t.k IN (s.k)", "t.k BETWEEN s.k AND s.k"]:
        with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.INVALID_ORDERING_TYPE"):
            incoming.write.format("delta").mode("overwrite").options(targetAlias="t", replaceOn=condition).save(
                str(path)
            )
        assert _delta_commits(path) == before
        assert get_data_files(str(path)) == files
    incoming.write.format("delta").mode("overwrite").options(targetAlias="t", replaceOn="t.k[1] = s.k[1]").save(
        str(path)
    )
    assert spark.read.format("delta").load(str(path)).collect() == [({1: 1}, 20)]


@pytest.mark.parametrize("api", ["save", "saveAsTable"])
def test_delta_io_replace_on_incompatible_schema(spark, tmp_path, api):
    path = tmp_path / "incompatible_schema"
    table = "replace_on_incompatible_schema"
    spark.sql(f"CREATE TABLE {table} (k INT) USING DELTA LOCATION '{escape_sql_string_literal(str(path))}'")
    try:
        before = _delta_commits(path)
        writer = (
            spark.sql("SELECT '1' AS k")
            .alias("s")
            .write.format("delta")
            .mode("overwrite")
            .options(targetAlias="t", replaceOn="k = s.k")
        )
        write, destination = (writer.save, str(path)) if api == "save" else (writer.saveAsTable, table)
        # Delta validates the incoming schema before checking predicate ambiguity.
        with pytest.raises(Exception, match="DELTA_FAILED_TO_MERGE_FIELDS"):
            write(destination)
        assert _delta_commits(path) == before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_delta_io_replace_on_nested_source_names(spark, tmp_path):
    path = tmp_path / "nested_source"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql("SELECT named_struct('a', 1, 'b', 2) AS k, 10 AS v").write.format("delta").save(str(path))
    source = spark.sql("SELECT named_struct('c', 1, 'd', 3) AS k, 20 AS v")
    source.alias("s").write.format("delta").mode("overwrite").options(
        targetAlias="t", replaceOn="t.k.a = s.k.c"
    ).insertInto(target)
    assert spark.table(target).select("k.a", "k.b", "v").collect() == [(1, 3, 20)]


@pytest.mark.parametrize(
    ("condition", "remaining"),
    [
        ("sqrt(-t.k) < s.k", [1, 2, 3]),
        ("sqrt(-t.k) <=> double('NaN')", []),
        ("sqrt(-t.k) IN (double('NaN'), 1D)", []),
        ("array(sqrt(-t.k)) = array(double('NaN'))", []),
    ],
)
def test_delta_io_replace_on_nan_comparisons(spark, tmp_path, condition, remaining):
    path = tmp_path / "nan_comparisons"
    # Delta Spark 4.5.0 compares computed NaNs as equal and greater than all numbers.
    spark.sql("SELECT * FROM VALUES (1), (2), (3) AS t(k)").write.format("delta").save(str(path))
    spark.sql("SELECT 4 AS k").alias("s").write.format("delta").mode("overwrite").options(
        targetAlias="t", replaceOn=condition
    ).save(str(path))
    assert spark.read.format("delta").load(str(path)).orderBy("k").collect() == [(k,) for k in [*remaining, 4]]


def test_delta_io_replace_on_statement_time(spark, tmp_path):
    path = tmp_path / "statement_time"
    spark.sql("SELECT 1 AS k, TIMESTAMP '2020-01-01' AS ts").write.format("delta").save(str(path))
    source = spark.sql("SELECT 1 AS k, current_timestamp() AS ts")
    source.alias("s").write.format("delta").mode("overwrite").options(
        targetAlias="t", replaceOn="t.k = s.k AND s.ts = current_timestamp()"
    ).save(str(path))
    rows = spark.read.format("delta").load(str(path)).collect()
    assert len(rows) == 1
    assert rows[0].ts.year > 2020


def test_delta_io_replace_on_schema_evolution(spark, tmp_path):
    path = tmp_path / "schema_evolution"
    # Specify a nullable schema so both engines can fill omitted fields.
    spark.createDataFrame([(1, 10), (2, 11)], "k INT, v INT").write.format("delta").save(str(path))
    incoming = spark.sql("SELECT 3 AS k, 13 AS v, 2 AS previous").alias("s")
    incoming.write.format("delta").mode("overwrite").options(
        targetAlias="t", replaceOn="t.k = s.previous", mergeSchema=True
    ).save(str(path))
    assert spark.read.format("delta").load(str(path)).orderBy("k").collect() == [(1, 10, None), (3, 13, 2)]
    spark.sql("SELECT 3 AS k").alias("s").write.format("delta").mode("overwrite").options(
        targetAlias="t", replaceOn="t.k = s.k"
    ).save(str(path))
    assert spark.read.format("delta").load(str(path)).orderBy("k").collect() == [(1, 10, None), (3, None, None)]


def test_delta_io_replace_on_nested_target_evolution(spark, tmp_path):
    path = str(tmp_path / "nested_evolution")
    initial = spark.createDataFrame([((1,), 10), ((2,), 20)], "k STRUCT<a: INT>, v INT")
    initial.coalesce(1).write.format("delta").save(path)
    # Delta Spark 4.5.0 matches against the one-field struct, then fills b in the copied row.
    source = spark.sql("SELECT named_struct('a', 3, 'b', 4) AS k, 30 AS v")
    source.write.format("delta").mode("overwrite").options(
        targetAlias="t", replaceOn="to_csv(t.k) = '1'", mergeSchema=True
    ).save(path)
    result = spark.read.format("delta").load(path)
    assert result.schema.simpleString() == "struct<k:struct<a:int,b:int>,v:int>"
    assert result.select("k.a", "k.b", "v").orderBy("v").collect() == [(2, None, 20), (3, 4, 30)]


def test_delta_io_replace_on_self_read(spark, tmp_path):
    path = tmp_path / "self_read"
    spark.range(8).coalesce(1).write.format("delta").save(str(path))

    def record(key):
        # Fail if the join and insert evaluate the same source row twice.
        (tmp_path / f"evaluated-{key}").touch(exist_ok=False)
        return key

    observe = F.udf(record, "long").asNondeterministic()
    source = spark.read.format("delta").load(str(path)).where("id < 4").select(observe("id").alias("id"))
    source.alias("s").write.format("delta").mode("overwrite").options(
        replaceOn="t.id = s.id + 4", targetAlias="t"
    ).save(str(path))
    assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == [
        (i,) for i in range(4) for _ in range(2)
    ]
    assert {p.name for p in tmp_path.glob("evaluated-*")} == {f"evaluated-{i}" for i in range(4)}


def test_delta_io_replace_on_single_source_evaluation(spark, tmp_path):
    path = tmp_path / "single_evaluation"
    # Each random key must delete the corresponding old row and insert exactly one replacement.
    spark.range(64).selectExpr("id", "false AS fresh").coalesce(1).write.format("delta").save(str(path))
    incoming = spark.range(32, numPartitions=3).selectExpr("2 * id + CAST(rand() * 2 AS BIGINT) AS id", "true AS fresh")
    incoming.alias("s").write.format("delta").mode("overwrite").options(replaceOn="t.id = s.id", targetAlias="t").save(
        str(path)
    )
    rows = spark.read.format("delta").load(str(path)).orderBy("id").collect()
    assert [r.id for r in rows] == list(range(64))
    assert sum(r.fresh for r in rows) == 32


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetAttributionText: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/test/scala/org/apache/spark/sql/delta/DeltaInsertReplaceUsingDFWriterTests.scala#L255-L353
@pytest.mark.parametrize(
    ("api", "keys", "removed", "partitioned"),
    [
        ("sql", "p", [10, 11, 12], True),
        ("save", "K", [10, 11, 13], True),
        ("table", "p, k", [10, 11], True),
        ("save", " p , p ", [10, 11, 12], True),
        ("insert", "k", [10, 11, 13], False),
    ],
)
def test_delta_io_replace_using(spark, tmp_path, api, keys, removed, partitioned):
    # Delta 4.5.0 DeltaInsertReplaceUsingDFWriterTests, with Spark 4.3.0 and ANSI assignment.
    path = tmp_path / "replace_using"
    table = "delta_replace_using"
    partition = "PARTITIONED BY (p)" if partitioned else ""
    spark.sql(
        f"CREATE TABLE {table} (p INT, k INT, v INT) USING DELTA {partition} "
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
    )
    try:
        initial = [(1, 1, 10), (1, 1, 11), (1, 2, 12), (2, 1, 13), (None, None, 14), (3, 3, 15)]
        schema = "p INT, k INT, v INT"
        spark.createDataFrame(initial, schema).coalesce(1).write.format("delta").mode("append").save(str(path))
        before = _delta_commits(path)
        metadata = _delta_metadata(path)
        incoming = [(1, 1, 20), (1, 1, 21), (None, None, 22), (4, 4, 23)]
        frame = spark.createDataFrame(incoming, schema).repartition(3)
        if api == "sql":
            spark.sql(
                "INSERT INTO delta_replace_using REPLACE USING (p) "
                "SELECT * FROM VALUES (1, 1, 20), (1, 1, 21), (NULL, NULL, 22), (4, 4, 23) AS src(p, k, v)"
            )
        else:
            if api == "table":
                frame = frame.select("v", "k", "p")
            writer = frame.write.format("delta").mode("overwrite").option("RePlAcEuSiNg", keys)
            if api == "table":
                writer.saveAsTable(table)
            elif api == "insert":
                writer.insertInto(table)
            else:
                writer.save(str(path))

        expected = [row for row in initial if row[2] not in removed] + incoming
        assert spark.read.format("delta").load(str(path)).orderBy("v").collect() == expected
        assert _delta_metadata(path) == metadata
        after = _delta_commits(path)
        assert len(after) == len(before) + 1
        assert before.items() <= after.items()
        actions = [json.loads(line) for line in after[f"{len(before):020}.json"].splitlines()]
        [commit] = [action["commitInfo"] for action in actions if "commitInfo" in action]
        assert commit["operation"] == "WRITE"
        assert commit["operationParameters"]["replaceUsingCols"] == f"({keys})"
        assert commit["operationParameters"]["mode"] == "Overwrite"
        assert any("add" in action for action in actions)
        removed_files = [action["remove"] for action in actions if "remove" in action]
        assert removed_files
        if partitioned:
            assert {action["partitionValues"]["p"] for action in removed_files} == (
                {"1", "2"} if keys == "K" else {"1"}
            )
        changes = (
            spark.read.format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", len(before))
            .load(str(path))
            .select("v", "_change_type")
            .orderBy("v")
            .collect()
        )
        assert changes == [(v, "delete") for v in removed] + [(v, "insert") for _, _, v in incoming]

        files = get_data_files(str(path))
        frame.limit(0).write.format("delta").mode("overwrite").option("replaceUsing", keys).save(str(path))
        assert _delta_commits(path) == after
        assert get_data_files(str(path)) == files
        assert spark.table(table).orderBy("v").collect() == expected
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetEnd


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetAttributionText: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/test/scala/org/apache/spark/sql/delta/DeltaInsertReplaceUsingDFWriterV1InsertIntoSuite.scala#L134-L155
@pytest.mark.parametrize("api", ["sql", "insert", "path"])
def test_delta_io_replace_using_assignment_casts(spark, tmp_path, api):
    # DeltaInsertReplaceUsingDFWriterV1InsertIntoSuite matches TIMESTAMP keys after assignment to DATE.
    path = tmp_path / "replace_using_casts"
    table = "delta_replace_using_casts"
    spark.sql(f"CREATE TABLE {table} (d DATE, v BIGINT) USING DELTA LOCATION '{escape_sql_string_literal(str(path))}'")
    try:
        spark.sql("INSERT INTO delta_replace_using_casts VALUES (DATE '2025-09-23', 1), (DATE '2025-09-24', 2)")
        if api == "sql":
            spark.sql(
                "WITH src AS (SELECT TIMESTAMP '2025-09-23 07:55:51' AS d, 3 AS v) "
                "INSERT INTO TABLE delta_replace_using_casts REPLACE USING (d) SELECT * FROM src"
            )
        else:
            frame = spark.sql("SELECT TIMESTAMP '2025-09-23 07:55:51' AS d, 3 AS v")
            target = table if api == "insert" else f"delta.`{escape_sql_identifier(str(path))}`"
            frame.write.format("delta").mode("overwrite").option("replaceUsing", "d").insertInto(target)
        assert spark.table(table).orderBy("d").collect() == [(date(2025, 9, 23), 3), (date(2025, 9, 24), 2)]
        assert spark.table(table).schema.simpleString() == "struct<d:date,v:bigint>"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetEnd


@pytest.mark.parametrize("api", ["sql", "insert", "path"])
def test_delta_io_replace_using_timestamp_seconds(spark, tmp_path, api):
    # Delta 4.5.0 applies the insert casts before comparing the source and target.
    path = tmp_path / "replace_timestamp"
    table = "delta_replace_timestamp"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(
        f"CREATE TABLE {table} (t TIMESTAMP, i BIGINT, d DECIMAL(8,3), v INT) USING DELTA "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(
            "INSERT INTO delta_replace_timestamp VALUES "
            "(TIMESTAMP '1970-01-01 00:00:01.25', -2, 1.125, 10), "
            "(TIMESTAMP '1970-01-01 00:00:00.000001', -1100000, 1.125, 11)"
        )
        before = _delta_commits(path)
        source = (
            "SELECT 1.25D AS t, TIMESTAMP '1969-12-31 23:59:58.9' AS i, "
            "TIMESTAMP '1970-01-01 00:00:01.125' AS d, 20 AS v"
        )
        if api == "sql":
            spark.sql(f"INSERT INTO delta_replace_timestamp REPLACE USING (t,i,d) {source}")
        else:
            writer = spark.sql(source).write.format("delta").mode("overwrite").option("replaceUsing", "t,i,d")
            writer.insertInto(table if api == "insert" else target)
        assert len(_delta_commits(path)) == len(before) + 1
        result = spark.table(table).selectExpr("unix_micros(t)", "i", "CAST(d AS DOUBLE)", "v").orderBy("v")
        assert result.collect() == [(1, -1100000, 1.125, 11), (1250000, -2, 1.125, 20)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_delta_io_replace_using_assignment_policy(spark, tmp_path):
    path = tmp_path / "replace_assignment"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(f"CREATE TABLE {target} (k INT, v INT) USING DELTA")
    spark.sql(f"INSERT INTO {target} VALUES (1, 10)")  # noqa: S608
    before = _delta_commits(path)
    for policy, value, error in [
        ("ANSI", "DATE '1970-01-02'", "DATATYPE_MISMATCH.CAST_WITH_FUNC_SUGGESTION"),
        ("ANSI", "TIMESTAMP_NTZ '1970-01-01 00:00:00.000001'", "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION"),
        ("STRICT", "1L", "CANNOT_UP_CAST_DATATYPE"),
    ]:
        with _settings(spark, **{"spark.sql.storeAssignmentPolicy": policy}):
            frame = spark.sql(f"SELECT {value} AS k, 20 AS v")
            with pytest.raises(Exception, match=error):
                frame.write.format("delta").mode("overwrite").option("replaceUsing", "k").insertInto(target)
            assert _delta_commits(path) == before
    with _settings(spark, **{"spark.sql.storeAssignmentPolicy": "LEGACY"}):
        spark.sql(f"INSERT INTO {target} REPLACE USING (k) SELECT DATE '1970-01-02' AS k, 20 AS v")
    assert spark.read.format("delta").load(str(path)).orderBy("v").collect() == [(1, 10), (None, 20)]


def test_delta_io_replace_using_nested_assignment_casts(spark, tmp_path):
    path = tmp_path / "replace_nested_time"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(f"CREATE TABLE {target} (k STRUCT<t: TIMESTAMP>, a ARRAY<TIMESTAMP>, v MAP<INT, TIMESTAMP>) USING DELTA")
    spark.sql(
        f"INSERT INTO {target} SELECT named_struct('t', t), array(t), map(1, t) "  # noqa: S608
        "FROM (SELECT TIMESTAMP '1970-01-01 00:00:01' AS t)"
    )
    frame = spark.sql("SELECT named_struct('t', 1L) AS k, array(1L) AS a, map(1, 2L) AS v")
    frame.write.format("delta").mode("overwrite").option("replaceUsing", "k,a").insertInto(target)
    result = spark.read.format("delta").load(str(path))
    values = result.selectExpr("unix_micros(k.t)", "unix_micros(a[0])", "unix_micros(v[1])")
    assert values.collect() == [(1000000, 1000000, 2000000)]


def test_delta_io_replace_using_nested_timestamp_ntz_key(spark, tmp_path):
    path = tmp_path / "nested_ntz"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    with _settings(spark, **{"spark.sql.session.timeZone": "America/Los_Angeles"}):
        spark.sql(f"CREATE TABLE {target} (k ARRAY<TIMESTAMP_NTZ>, v INT) USING DELTA")
        spark.sql(f"INSERT INTO {target} VALUES (array(TIMESTAMP_NTZ '2025-01-23 23:55:00'), 1)")  # noqa: S608
        incoming = spark.sql("SELECT array(TIMESTAMP '2025-01-23 23:55:00') AS k, 2 AS v")
        incoming.write.format("delta").mode("overwrite").option("replaceUsing", "k").insertInto(target)
        result = spark.read.format("delta").load(str(path))
        assert result.selectExpr("k[0]", "v").collect() == [(datetime(2025, 1, 23, 23, 55), 2)]  # noqa: DTZ001


@pytest.mark.parametrize(
    ("policy", "target_type", "original", "source", "expected"),
    [
        ("ANSI", "DOUBLE", "1D", "' 1d'", [(1.0, 2)]),
        ("ANSI", "STRING", "'{1, 2}'", "named_struct('a', 1, 'b', 2)", [("{1, 2}", 2)]),
        ("ANSI", "STRING", "'{1 -> 2}'", "map(1, 2)", [("{1 -> 2}", 2)]),
        ("ANSI", "BOOLEAN", "true", "1.5", [(True, 2)]),
        ("ANSI", "DECIMAL(5,2)", "1.00", "true", [(1, 2)]),
        ("LEGACY", "TINYINT", "1Y", "257.00", [(1, 2)]),
        ("LEGACY", "BIGINT", "1L", "18446744073709551617", [(1, 2)]),
        ("LEGACY", "BIGINT", "0L", "'.1'", [(0, 2)]),
        ("LEGACY", "TINYINT", "1Y", "TIMESTAMP '1970-01-01 00:04:17'", [(1, 1), (None, 2)]),
        ("LEGACY", "DECIMAL(4,2)", "1.00", "100.001", [(1, 1), (None, 2)]),
        ("LEGACY", "STRING", "'1.0E-7'", "0.00000010", [("1.0E-7", 2)]),
        ("LEGACY", "BINARY", "X'00000001'", "1", [(bytes.fromhex("00000001"), 2)]),
        ("LEGACY", "BOOLEAN", "true", "TIMESTAMP '1970-01-01 00:00:01'", [(True, 2)]),
        (
            "LEGACY",
            "TIMESTAMP",
            "TIMESTAMP '1970-01-01 00:00:00.000001'",
            "true",
            [(datetime(1970, 1, 1, 0, 0, 0, 1), 2)],  # noqa: DTZ001
        ),
        ("LEGACY", "SMALLINT", "1S", "'1.1'", [(1, 2)]),
        ("LEGACY", "TINYINT", "1Y", "257", [(1, 2)]),
        ("LEGACY", "INT", "2147483647", "1E20D", [(2147483647, 2)]),
        ("LEGACY", "BOOLEAN", "true", "'bad'", [(True, 1), (None, 2)]),
    ],
)
def test_delta_io_replace_using_key_conversions(spark, tmp_path, policy, target_type, original, source, expected):
    path = tmp_path / "key_conversions"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(f"CREATE TABLE {target} (k {target_type}, v INT) USING DELTA")
    spark.sql(f"INSERT INTO {target} VALUES ({original}, 1)")  # noqa: S608
    before = _delta_commits(path)
    with _settings(spark, **{"spark.sql.storeAssignmentPolicy": policy}):
        spark.sql(f"INSERT INTO {target} REPLACE USING (k) SELECT {source} AS k, 2 AS v")
    assert len(_delta_commits(path)) == len(before) + 1
    assert spark.read.format("delta").load(str(path)).orderBy("v").collect() == expected


@pytest.mark.spark(skip_if_jvm=True, reason="Arrow IPC format is a Sail extension")
@pytest.mark.parametrize("replace", ["REPLACE USING (k)", "AS t REPLACE ON t.k = s.v * 6"])
@pytest.mark.parametrize(
    "source_type",
    [pa.float16(), pa.decimal32(9, 2), pa.decimal64(18, 2), pa.decimal128(10, 2), pa.decimal256(10, 2)],
    ids=str,
)
def test_delta_io_replace_legacy_integer_from_arrow_types(spark, tmp_path, source_type, replace):
    source = tmp_path / "source"
    source.mkdir()
    values = [12.25, 257.25]
    if pa.types.is_decimal(source_type):
        values = [Decimal(str(value)) for value in values]
    keys = pa.array(values, type=source_type)
    table = pa.table({"k": keys, "b": keys, "v": pa.array([2, 3], type=pa.int32())})
    with pa.OSFile(str(source / "part0.arrow"), "wb") as sink, pa.ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    spark.read.format("arrow").load(str(source)).createOrReplaceTempView("replace_arrow_source")

    path = tmp_path / "target"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(f"CREATE TABLE {target} (k INT, b TINYINT, v INT) USING DELTA")
    spark.sql(f"INSERT INTO {target} VALUES (12, 12Y, 1), (13, 13Y, 1)")  # noqa: S608
    with _settings(spark, **{"spark.sql.storeAssignmentPolicy": "LEGACY"}):
        spark.sql(f"INSERT INTO {target} {replace} SELECT * FROM replace_arrow_source AS s")  # noqa: S608
    result = spark.read.format("delta").load(str(path)).orderBy("k")
    assert result.collect() == [(12, 12, 2), (13, 13, 1), (257, 1, 3)]


def test_delta_io_replace_using_rejects_scalar_for_array_key(spark, tmp_path):
    path = tmp_path / "array_key"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql("SELECT array(1) AS k, 10 AS v").write.format("delta").save(str(path))
    before = _delta_commits(path)
    frame = spark.sql("SELECT 1 AS k, 20 AS v")
    with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.CAST_WITHOUT_SUGGESTION"):
        frame.write.format("delta").mode("overwrite").option("replaceUsing", "k").insertInto(target)
    assert _delta_commits(path) == before


def test_delta_io_replace_using_decimal_and_string_casts(spark, tmp_path):
    path = tmp_path / "replace_decimal"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(f"CREATE TABLE {target} (k DECIMAL(5,2), s STRING, d DATE, v INT) USING DELTA")
    spark.sql(f"INSERT INTO {target} VALUES (1.01, '1.0E-6', DATE '2025-01-01', 10)")  # noqa: S608
    frame = spark.sql("SELECT 1.005D AS k, 1E-6D AS s, '2025' AS d, 20 AS v")
    frame.write.format("delta").mode("overwrite").option("replaceUsing", "k,s,d").insertInto(target)
    result = spark.read.format("delta").load(str(path))
    assert result.selectExpr("CAST(k AS STRING)", "s", "d", "v").collect() == [("1.01", "1.0E-6", date(2025, 1, 1), 20)]


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetAttributionText: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/test/scala/org/apache/spark/sql/delta/DeltaInsertReplaceUsingDFWriterTests.scala#L764-L786
@pytest.mark.parametrize("api", ["save", "table", "insert", "path"])
def test_delta_io_replace_using_merge_schema(spark, tmp_path, api):
    path = tmp_path / "replace_using_merge"
    table = "delta_replace_using_merge"
    spark.sql(f"CREATE TABLE {table} (k INT, v STRING) USING DELTA LOCATION '{escape_sql_string_literal(str(path))}'")
    try:
        spark.sql("INSERT INTO delta_replace_using_merge VALUES (1, 'old'), (2, 'keep')")
        before = _delta_commits(path)
        incoming = spark.createDataFrame([(100, "new", 1), (300, "new", 3)], "extra INT, v STRING, k INT")
        if api in ("insert", "path"):
            incoming = incoming.selectExpr("CAST(k AS BIGINT) AS k", "v AS payload", "extra")
        writer = incoming.write.format("delta").mode("overwrite").options(replaceUsing="k", mergeSchema="true")
        if api == "table":
            writer.saveAsTable(table)
        elif api in ("insert", "path"):
            writer.insertInto(table if api == "insert" else f"delta.`{escape_sql_identifier(str(path))}`")
        else:
            writer.save(str(path))
        assert len(_delta_commits(path)) == len(before) + 1
        assert spark.read.format("delta").load(str(path)).orderBy("k").collect() == [
            (1, "new", 100),
            (2, "keep", None),
            (3, "new", 300),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetEnd


def test_delta_io_replace_using_insert_requires_generated_column(spark, tmp_path):
    path = tmp_path / "generated_position"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(f"CREATE TABLE {target} (k INT, v INT GENERATED ALWAYS AS (k + 1)) USING DELTA")
    spark.sql(f"INSERT INTO {target} VALUES (1, 2)")  # noqa: S608
    before = _delta_commits(path)
    frame = spark.sql("SELECT 1 AS k")
    with pytest.raises(Exception, match="DELTA_INSERT_COLUMN_ARITY_MISMATCH"):
        frame.write.mode("overwrite").option("replaceUsing", "k").insertInto(target)
    with pytest.raises(Exception, match="DELTA_INSERT_COLUMN_ARITY_MISMATCH"):
        spark.sql(f"INSERT INTO {target} REPLACE USING (k) SELECT 1 AS k")
    assert _delta_commits(path) == before


@pytest.mark.parametrize("api", ["save", "table"])
def test_delta_io_replace_using_merge_schema_generated_column(spark, tmp_path, api):
    path = tmp_path / "evolve_generated"
    table = "delta_replace_evolve_generated"
    spark.sql(
        f"CREATE TABLE {table} (k INT, v INT, t INT GENERATED ALWAYS AS (k + v)) USING DELTA "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql("INSERT INTO delta_replace_evolve_generated VALUES (1, 1, 2), (2, 3, 5)")
        before = _delta_commits(path)

        def replace(frame):
            writer = frame.write.format("delta").mode("overwrite").options(replaceUsing="k", mergeSchema=True)
            if api == "save":
                writer.save(str(path))
            else:
                writer.saveAsTable(table)

        incoming = spark.sql("SELECT 9 AS extra, 1 AS k, 2 AS v")
        with pytest.raises(Exception, match="DELTA_GENERATED_COLUMNS_VALUE_MISMATCH"):
            replace(incoming.withColumn("t", F.lit(5)))
        assert _delta_commits(path) == before
        replace(incoming)
        assert len(_delta_commits(path)) == len(before) + 1
        result = spark.read.format("delta").load(str(path))
        assert result.schema.simpleString() == "struct<k:int,v:int,t:int,extra:int>"
        assert result.orderBy("k").collect() == [(1, 2, 3, 9), (2, 3, 5, None)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetAttributionText: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/test/scala/org/apache/spark/sql/delta/DeltaInsertReplaceUsingDFWriterTests.scala#L865-L891
@pytest.mark.parametrize("api", ["save", "table", "insert", "path"])
def test_delta_io_replace_using_widens_keys(spark, tmp_path, api):
    path = tmp_path / "replace_using_widen"
    table = "delta_replace_using_widen"
    spark.sql(
        f"CREATE TABLE {table} (k TINYINT, v INT) USING DELTA LOCATION '{escape_sql_string_literal(str(path))}' "
        "TBLPROPERTIES ('delta.enableTypeWidening' = 'true')"
    )
    try:
        spark.sql("INSERT INTO delta_replace_using_widen VALUES (125, 1), (126, 2), (127, 3)")
        before = _delta_commits(path)
        incoming = spark.createDataFrame([(126, 4), (127, 5), (10000, 6)], "k SMALLINT, v INT")
        writer = incoming.write.format("delta").mode("overwrite").options(replaceUsing="k", mergeSchema="true")
        if api == "save":
            writer.save(str(path))
        elif api == "table":
            writer.saveAsTable(table)
        else:
            writer.insertInto(table if api == "insert" else f"delta.`{escape_sql_identifier(str(path))}`")
        assert len(_delta_commits(path)) == len(before) + 1
        result = spark.read.format("delta").load(str(path))
        assert result.schema.simpleString() == "struct<k:smallint,v:int>"
        assert result.orderBy("k").collect() == [(125, 1), (126, 4), (127, 5), (10000, 6)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# SPDX-SnippetEnd


@pytest.mark.parametrize("api", ["insert", "path"])
def test_delta_io_replace_using_widens_nested_keys(spark, tmp_path, api):
    path = tmp_path / "replace_using_nested_widen"
    table = "delta_replace_using_nested_widen"
    spark.sql(
        f"CREATE TABLE {table} (k STRUCT<a: TINYINT>, l ARRAY<TINYINT>, v INT) USING DELTA "
        f"LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ('delta.enableTypeWidening' = 'true')"
    )
    try:
        spark.sql(
            "INSERT INTO delta_replace_using_nested_widen VALUES "
            "(named_struct('a', 1Y), array(1Y), 10), (named_struct('a', 2Y), array(2Y), 11)"
        )
        before = _delta_commits(path)
        incoming = spark.sql(
            "SELECT named_struct('a', x) AS k, array(x) AS l, v FROM VALUES (2S, 20), (1000S, 21) AS t(x, v)"
        )
        target = table if api == "insert" else f"delta.`{escape_sql_identifier(str(path))}`"
        incoming.write.format("delta").mode("overwrite").options(replaceUsing="k,l", mergeSchema=True).insertInto(
            target
        )
        assert len(_delta_commits(path)) == len(before) + 1
        result = spark.read.format("delta").load(str(path))
        assert result.schema.simpleString() == "struct<k:struct<a:smallint>,l:array<smallint>,v:int>"
        assert result.selectExpr("k.a", "l[0]", "v").orderBy("v").collect() == [
            (1, 1, 10),
            (2, 2, 20),
            (1000, 1000, 21),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("api", ["save", "table"])
def test_delta_io_replace_using_by_name_nested_types(spark, tmp_path, api):
    path = tmp_path / "replace_using_nested_types"
    table = "delta_replace_using_nested_types"
    spark.sql(
        f"CREATE TABLE {table} (k STRUCT<a: BIGINT>, v MAP<STRING, BIGINT>) USING DELTA "
        f"LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ('delta.enableTypeWidening' = 'true')"
    )
    try:
        spark.sql("INSERT INTO delta_replace_using_nested_types VALUES (named_struct('a', 1L), map('x', 10L))")
        before = _delta_commits(path)
        for key, value in [("1", "20L"), ("1L", "20")]:
            incoming = spark.sql(f"SELECT named_struct('a', {key}) AS k, map('x', {value}) AS v")
            writer = incoming.write.format("delta").mode("overwrite").options(replaceUsing="k", mergeSchema=True)
            write, target = (writer.save, str(path)) if api == "save" else (writer.saveAsTable, table)
            with pytest.raises(Exception, match="DELTA_FAILED_TO_MERGE_FIELDS"):
                write(target)
            assert _delta_commits(path) == before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_delta_io_replace_using_untyped_nulls(spark, tmp_path):
    path = tmp_path / "replace_using_nulls"
    spark.createDataFrame([(1, 10)], "k INT, v INT").write.format("delta").save(str(path))
    before = _delta_commits(path)
    for source in ("SELECT NULL AS k", "SELECT NULL AS k, NULL AS v WHERE false"):
        with pytest.raises(Exception, match="empty group"):
            spark.sql(source).write.format("delta").mode("overwrite").option("replaceUsing", "k").save(str(path))
        assert _delta_commits(path) == before
    incoming = spark.sql("SELECT CAST(NULL AS INT) AS k, NULL AS v")
    incoming.write.format("delta").mode("overwrite").option("replaceUsing", "k").save(str(path))
    assert spark.read.format("delta").load(str(path)).orderBy("k").collect() == [(None, None), (1, 10)]


def test_delta_io_replace_using_untyped_array_element(spark, tmp_path):
    path = tmp_path / "untyped_array"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql("SELECT array(CAST(NULL AS INT)) AS k, 1 AS v").write.format("delta").save(str(path))
    before = _delta_commits(path)
    incoming = spark.sql("SELECT array(NULL) AS k, 2 AS v")
    writer = incoming.write.format("delta").mode("overwrite").option("replaceUsing", "k")
    with pytest.raises(Exception, match="DELTA_COMPLEX_TYPE_COLUMN_CONTAINS_NULL_TYPE"):
        writer.save(str(path))
    assert _delta_commits(path) == before
    writer.insertInto(target)
    assert spark.read.format("delta").load(str(path)).collect() == [([None], 2)]


@pytest.mark.parametrize(("api", "merge"), [("save", False), ("table", True)])
def test_delta_io_replace_using_partition_columns(spark, tmp_path, api, merge):
    path = tmp_path / "replace_using_partition_columns"
    table = "delta_replace_using_partition_columns"
    spark.sql(
        f"CREATE TABLE {table} (p INT, k INT, v INT) USING DELTA PARTITIONED BY (p) "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql("INSERT INTO delta_replace_using_partition_columns VALUES (1, 1, 10), (2, 2, 11)")
        before = _delta_commits(path)
        incoming = spark.createDataFrame([(1, 1, 20)], "p INT, k INT, v INT")
        for columns, key, error in [
            (["k", "v"], "k", "DELTA_PARTITION_COLUMN_NOT_FOUND"),
            ([F.lit(None).alias("p"), "k", "v"], "p", "DELTA_PARTITION_COLUMN_NOT_FOUND"),
            (["p"], "p", "DELTA_NON_PARTITION_COLUMN_ABSENT"),
        ]:
            writer = incoming.select(*columns).write.format("delta").mode("overwrite")
            writer = writer.options(replaceUsing=key, mergeSchema=merge)
            write, target = (writer.save, str(path)) if api == "save" else (writer.saveAsTable, table)
            with pytest.raises(Exception, match=error):
                write(target)
            assert _delta_commits(path) == before
        incoming.select("p", "k").write.format("delta").mode("overwrite").options(
            replaceUsing="p", mergeSchema=merge
        ).save(str(path))
        assert spark.table(table).orderBy("p").collect() == [(1, 1, None), (2, 2, 11)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_delta_io_replace_using_dynamic_insert(spark, tmp_path):
    path = tmp_path / "replace_using_dynamic"
    table = "delta_replace_using_dynamic"
    spark.sql(
        f"CREATE TABLE {table} (k INT, v INT, p INT) USING DELTA PARTITIONED BY (p) "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql("INSERT INTO delta_replace_using_dynamic VALUES (1, 10, 1), (2, 11, 1)")
        before = _delta_commits(path)
        with _settings(spark, **{"spark.sql.sources.partitionOverwriteMode": "dynamic"}):
            frame = spark.sql("SELECT 1 AS k, 20 AS v, 1 AS p")
            for target in (table, f"delta.`{escape_sql_identifier(str(path))}`"):
                writer = frame.write.format("delta").mode("overwrite").option("replaceUsing", "k")
                with pytest.raises(Exception, match="DELTA_DYNAMIC_PARTITION_OVERWRITE_INCOMPATIBLE"):
                    writer.insertInto(target)
                assert _delta_commits(path) == before
            frame.write.format("delta").mode("overwrite").option("replaceUsing", "k").save(str(path))
        assert spark.table(table).orderBy("k").collect() == [(1, 20, 1), (2, 11, 1)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("api", ["save", "table", "insert", "path"])
def test_delta_io_replace_using_assignment_with_type_widening(spark, tmp_path, api):
    path = tmp_path / "replace_using_assignment"
    table = "delta_replace_using_assignment"
    spark.sql(
        f"CREATE TABLE {table} (k BIGINT, v INT) USING DELTA LOCATION '{escape_sql_string_literal(str(path))}' "
        "TBLPROPERTIES ('delta.enableTypeWidening' = 'true')"
    )
    try:
        spark.sql("INSERT INTO delta_replace_using_assignment VALUES (1, 10), (2, 11)")
        before = _delta_commits(path)
        if api in ("save", "table"):
            writer = spark.sql("SELECT 1 AS k, 20 AS v").write.format("delta").mode("overwrite")
            writer = writer.options(replaceUsing="k", mergeSchema=True)
            write, target = (writer.save, str(path)) if api == "save" else (writer.saveAsTable, table)
            with pytest.raises(Exception, match="DELTA_FAILED_TO_MERGE_FIELDS"):
                write(target)
            assert _delta_commits(path) == before
        else:
            target = table if api == "insert" else f"delta.`{escape_sql_identifier(str(path))}`"
            writer = spark.sql("SELECT 1.1D AS k, 20 AS v").write.format("delta").mode("overwrite")
            writer.options(replaceUsing="k", mergeSchema=True).insertInto(target)
            assert len(_delta_commits(path)) == len(before) + 1
            assert spark.table(table).schema.simpleString() == "struct<k:bigint,v:int>"
            assert spark.table(table).orderBy("k").collect() == [(1, 20), (2, 11)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("api", "merge"), [("save", False), ("save", True), ("table", True), ("insert", False), ("path", False)]
)
def test_delta_io_replace_using_struct_key_order(spark, tmp_path, api, merge):
    # Delta 4.5.0 compares struct fields by position, even on a by-name write.
    path = tmp_path / "replace_using_struct"
    table = "delta_replace_using_struct"
    spark.sql(
        f"CREATE TABLE {table} (k STRUCT<a: INT, b: INT>, v INT) USING DELTA "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(
            "INSERT INTO delta_replace_using_struct VALUES "
            "(named_struct('a', 1, 'b', 2), 10), (named_struct('a', 2, 'b', 1), 11)"
        )
        before = _delta_commits(path)
        incoming = spark.sql("SELECT named_struct('b', 2, 'a', 1) AS k, 20 AS v")
        writer = incoming.write.format("delta").mode("overwrite").options(replaceUsing="k", mergeSchema=merge)
        if api == "save":
            writer.save(str(path))
        elif api == "table":
            writer.saveAsTable(table)
        else:
            writer.insertInto(table if api == "insert" else f"delta.`{escape_sql_identifier(str(path))}`")
        assert len(_delta_commits(path)) == len(before) + 1
        payload = (1, 2) if api in ("save", "table") else (2, 1)
        assert spark.table(table).select("k.a", "k.b", "v").orderBy("v").collect() == [(1, 2, 10), (*payload, 20)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("merge", [False, True])
def test_delta_io_replace_using_rejects_different_struct_key_arity(spark, tmp_path, merge):
    path = tmp_path / "replace_struct_arity"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(f"CREATE TABLE {target} (k STRUCT<a: INT, b: INT>, v INT) USING DELTA")
    spark.sql(f"INSERT INTO {target} VALUES (named_struct('a', 1, 'b', 2), 10)")  # noqa: S608
    before = _delta_commits(path)
    for key, error in [
        ("named_struct('a', 1)", "DELTA_INSERT_COLUMN_ARITY_MISMATCH"),
        ("named_struct('a', 1, 'b', 2, 'z', 8)", "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES"),
    ]:
        frame = spark.sql(f"SELECT {key} AS k, 20 AS v")
        writer = frame.write.format("delta").mode("overwrite").options(replaceUsing="k", mergeSchema=merge)
        with pytest.raises(Exception, match=error):
            writer.insertInto(target)
        assert _delta_commits(path) == before


@pytest.mark.parametrize("api", ["save", "insert"])
def test_delta_io_replace_using_evolves_struct_payload(spark, tmp_path, api):
    path = tmp_path / "replace_struct_payload"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(f"CREATE TABLE {target} (k INT, v STRUCT<a: INT, b: INT>) USING DELTA")
    spark.sql(
        f"INSERT INTO {target} VALUES (1, named_struct('a', 1, 'b', 2)), (2, named_struct('a', 3, 'b', 4))"  # noqa: S608
    )
    before = _delta_commits(path)
    frame = spark.sql("SELECT 1 AS k, named_struct('a', 5, 'b', 6, 'z', 8) AS v")
    writer = frame.write.format("delta").mode("overwrite").option("replaceUsing", "k")
    write, destination = (writer.save, str(path)) if api == "save" else (writer.insertInto, target)
    with pytest.raises(Exception, match=r"DELTA_METADATA_MISMATCH|DELTA_FAILED_TO_MERGE_FIELDS"):
        write(destination)
    assert _delta_commits(path) == before
    writer.option("mergeSchema", True)
    write(destination)
    assert len(_delta_commits(path)) == len(before) + 1
    result = spark.read.format("delta").load(str(path))
    assert result.schema.simpleString() == "struct<k:int,v:struct<a:int,b:int,z:int>>"
    assert result.select("k", "v.a", "v.b", "v.z").orderBy("k").collect() == [(1, 5, 6, 8), (2, 3, 4, None)]


@pytest.mark.parametrize("api", ["save", "insert"])
def test_delta_io_replace_using_array_of_structs(spark, tmp_path, api):
    path = tmp_path / "replace_array_struct"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(f"CREATE TABLE {target} (k ARRAY<STRUCT<a: INT, b: INT>>, v INT) USING DELTA")
    spark.sql(
        f"INSERT INTO {target} VALUES "  # noqa: S608
        "(array(named_struct('a', 1, 'b', 2)), 10), (array(named_struct('a', 2, 'b', 1)), 11)"
    )
    incoming = spark.sql("SELECT array(named_struct('B', 2, 'A', 1)) AS k, 20 AS v")
    writer = incoming.write.format("delta").mode("overwrite").option("replaceUsing", "k")
    if api == "save":
        writer.save(str(path))
    else:
        writer.insertInto(target)
    payload = (1, 2) if api == "save" else (2, 1)
    result = spark.read.format("delta").load(str(path))
    assert result.selectExpr("k[0].a", "k[0].b", "v").orderBy("v").collect() == [(1, 2, 10), (*payload, 20)]


def test_delta_io_replace_using_incompatible_struct_key_order(spark, tmp_path):
    path = tmp_path / "replace_using_mixed_struct"
    spark.sql("SELECT named_struct('a', 1, 'b', '2') AS k, 10 AS v").write.format("delta").save(str(path))
    before = _delta_commits(path)
    incoming = spark.sql("SELECT named_struct('b', '2', 'a', 1) AS k, 20 AS v")
    with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.BINARY_OP_DIFF_TYPES"):
        incoming.write.format("delta").mode("overwrite").option("replaceUsing", "k").save(str(path))
    assert _delta_commits(path) == before

    # Pre-cast types match positionally, but post-cast BY NAME types swap (SMALLINT, TINYINT)
    # against target (TINYINT, SMALLINT) and must fail at analysis instead of in StructRename.
    narrow_path = tmp_path / "replace_using_swapped_narrow_struct"
    narrow_target = f"delta.`{escape_sql_identifier(str(narrow_path))}`"
    spark.sql(f"CREATE TABLE {narrow_target} (k STRUCT<a: TINYINT, b: SMALLINT>, v INT) USING DELTA")
    spark.sql(
        f"INSERT INTO {narrow_target} VALUES "  # noqa: S608
        "(named_struct('a', CAST(1 AS TINYINT), 'b', CAST(2 AS SMALLINT)), 10), "
        "(named_struct('a', CAST(2 AS TINYINT), 'b', CAST(1 AS SMALLINT)), 11)"
    )
    narrow_before = _delta_commits(narrow_path)
    with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.BINARY_OP_DIFF_TYPES"):
        spark.sql(
            f"INSERT INTO {narrow_target} BY NAME REPLACE USING (k) "
            "SELECT named_struct('b', CAST(2 AS TINYINT), 'a', CAST(1 AS SMALLINT)) AS k, 99 AS v"
        )
    assert _delta_commits(narrow_path) == narrow_before
    assert spark.read.format("delta").load(str(narrow_path)).select("k.a", "k.b", "v").orderBy("v").collect() == [
        (1, 2, 10),
        (2, 1, 11),
    ]

    # DataFrameWriter save() matches uncast source struct keys positionally, while SQL BY NAME
    # casts struct fields before positional comparison.
    cast_path = tmp_path / "replace_using_cast_struct_key"
    cast_target = f"delta.`{escape_sql_identifier(str(cast_path))}`"
    spark.sql(f"CREATE TABLE {cast_target} (k STRUCT<a: INT, b: INT>, v INT) USING DELTA")
    spark.sql(
        f"INSERT INTO {cast_target} VALUES "  # noqa: S608
        "(named_struct('a', 1, 'b', 2), 10), (named_struct('a', 2, 'b', 1), 11)"
    )
    cast_before = _delta_commits(cast_path)
    with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.BINARY_OP_DIFF_TYPES"):
        spark.sql("SELECT named_struct('b', CAST(2 AS SMALLINT), 'a', CAST(1 AS TINYINT)) AS k, 99 AS v").write.format(
            "delta"
        ).mode("overwrite").option("replaceUsing", "k").save(str(cast_path))
    assert _delta_commits(cast_path) == cast_before

    spark.sql(
        f"INSERT INTO {cast_target} BY NAME REPLACE USING (k) SELECT named_struct('b', 2L, 'a', 1L) AS k, 20 AS v"
    )
    assert spark.read.format("delta").load(str(cast_path)).select("k.a", "k.b", "v").orderBy("v").collect() == [
        (1, 2, 10),
        (1, 2, 20),
    ]

    spark.sql("SELECT named_struct('a', CAST(1 AS TINYINT), 'b', CAST(2 AS SMALLINT)) AS k, 30 AS v").write.format(
        "delta"
    ).mode("overwrite").option("replaceUsing", "k").save(str(cast_path))
    assert spark.read.format("delta").load(str(cast_path)).select("k.a", "k.b", "v").orderBy("v").collect() == [
        (1, 2, 30)
    ]


@pytest.mark.parametrize("by_path", [False, True])
def test_delta_io_replace_using_sql_source_keys(spark, tmp_path, by_path):
    path = tmp_path / "replace_sql_keys"
    table = "delta_replace_sql_keys"
    target = f"delta.`{escape_sql_identifier(str(path))}`" if by_path else table
    spark.sql(f"CREATE TABLE {table} (k INT, v INT) USING DELTA LOCATION '{escape_sql_string_literal(str(path))}'")
    try:
        spark.sql("INSERT INTO delta_replace_sql_keys VALUES (1, 10)")
        before = _delta_commits(path)
        for keys, source, error in [
            ("k", "SELECT 99 AS v WHERE false", "DELTA_INSERT_COLUMN_ARITY_MISMATCH"),
            ("k", "SELECT 1 AS other, 99 AS v", "UNRESOLVED_INSERT_REPLACE_USING_COLUMN"),
            ("k", "SELECT 1 AS other, 99 AS v WHERE false", "UNRESOLVED_INSERT_REPLACE_USING_COLUMN"),
            ("k", "VALUES (1, 99)", "UNRESOLVED_INSERT_REPLACE_USING_COLUMN"),
            ("k", "SELECT 99 AS v, 1 AS k", "INSERT_REPLACE_USING_DISALLOW_MISALIGNED_COLUMNS"),
            ("k, v", "SELECT 99 AS other, 1 AS k", "UNRESOLVED_INSERT_REPLACE_USING_COLUMN"),
            ("k", "SELECT 1 AS k, 99 AS K", "AMBIGUOUS_REFERENCE"),
        ]:
            with pytest.raises(Exception, match=error):
                spark.sql(f"INSERT INTO {target} REPLACE USING ({keys}) {source}")
            assert _delta_commits(path) == before
        spark.sql(f"INSERT INTO {target} REPLACE USING (k) SELECT 1 AS k, 99 AS v WHERE false")
        assert _delta_commits(path) == before
        assert spark.table(table).collect() == [(1, 10)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_delta_io_replace_using_errors_preserve_target(spark, tmp_path):
    path = tmp_path / "replace_using_errors"
    table = "delta_replace_using_errors"
    spark.sql(f"CREATE TABLE {table} (k INT, v INT) USING DELTA LOCATION '{escape_sql_string_literal(str(path))}'")
    try:
        spark.sql("INSERT INTO delta_replace_using_errors VALUES (1, 10), (2, 11)")
        before = _delta_commits(path)
        frame = spark.createDataFrame([(1, 20)], "k INT, v INT")
        for options, error in [
            ({"replaceUsing": "k,"}, "DELTA_ILLEGAL_OPTION.NO_EMPTY_COLUMN_NAMES"),
            ({"replaceUsing": "missing"}, "UNRESOLVED_INSERT_REPLACE_USING_COLUMN"),
            ({"replaceUsing": "k", "replaceWhere": "k = 1"}, "DELTA_OVERWRITE_BY_FILTER_INCOMPATIBLE"),
            ({"replaceUsing": "k", "overwriteSchema": "true"}, "DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS"),
            ({"replaceUsing": "k", "dataChange": "false"}, "DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS"),
            ({"replaceUsing": "k", "partitionOverwriteMode": "static"}, "DELTA_DYNAMIC_PARTITION_OVERWRITE"),
            ({"replaceUsing": "k", "partitionOverwriteMode": "dynamic"}, "DELTA_DYNAMIC_PARTITION_OVERWRITE"),
        ]:
            with pytest.raises(Exception, match=error):
                frame.write.format("delta").mode("overwrite").options(**options).save(str(path))
        with pytest.raises(Exception, match="INSERT_REPLACE_USING_DISALLOW_MISALIGNED_COLUMNS"):
            frame.select("v", "k").write.mode("overwrite").option("replaceUsing", "k").insertInto(table)
        with pytest.raises(Exception, match="DELTA_FAILED_TO_MERGE_FIELDS"):
            frame.selectExpr("CAST(k AS BIGINT) AS k", "v").write.format("delta").mode("overwrite").option(
                "replaceUsing", "k"
            ).save(str(path))
        with pytest.raises(Exception, match="UNRESOLVED_INSERT_REPLACE_USING_COLUMN"):
            frame.select("v").write.format("delta").mode("overwrite").option("replaceUsing", "k").saveAsTable(table)
        assert _delta_commits(path) == before
        assert spark.table(table).orderBy("v").collect() == [(1, 10), (2, 11)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("key", ["a.b", "user-id", "β", "42"])
def test_delta_io_replace_using_writer_identifier(spark, tmp_path, key):
    path = tmp_path / "writer_key"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(f"SELECT 1 AS `{key}`, 10 AS v").write.format("delta").save(str(path))
    before = _delta_commits(path)
    frame = spark.sql(f"SELECT 1 AS `{key}`, 20 AS v")
    for name in (key, f"`{key}`"):
        writer = frame.write.format("delta").mode("overwrite").option("replaceUsing", name)
        error = "UNRESOLVED_INSERT_REPLACE_USING_COLUMN" if name == "a.b" else "INVALID_IDENTIFIER"
        with pytest.raises(Exception, match=error):
            writer.save(str(path))
        assert _delta_commits(path) == before
    spark.sql(f"INSERT INTO {target} REPLACE USING (`{key}`) SELECT 1 AS `{key}`, 20 AS v")
    assert spark.read.format("delta").load(str(path)).collect() == [(1, 20)]


def test_delta_io_replace_using_writer_dotted_key(spark, tmp_path):
    # Delta 4.5 resolves a.b as a path before matching the literal top-level key.
    path = tmp_path / "dotted_key"
    spark.sql("SELECT 1 AS `a.b`, named_struct('b', 1) AS a, 10 AS v").write.format("delta").save(str(path))
    before = _delta_commits(path)
    frame = spark.sql("SELECT 1 AS `a.b`, named_struct('b', 2) AS a, 20 AS v")
    with pytest.raises(Exception, match="UNRESOLVED_INSERT_REPLACE_USING_COLUMN"):
        frame.drop("a").write.format("delta").mode("overwrite").option("replaceUsing", "a.b").save(str(path))
    assert _delta_commits(path) == before
    frame.write.format("delta").mode("overwrite").option("replaceUsing", "a.b").save(str(path))
    assert spark.read.format("delta").load(str(path)).select("`a.b`", "a.b", "v").collect() == [(1, 2, 20)]


def test_delta_io_replace_using_user_columns(spark, tmp_path):
    path = tmp_path / "user_columns"
    schema = (
        "__sail_replace_matched INT, __sail_replace_touched INT, __sail_replace_row INT, __sail_replace_matched_ INT"
    )
    spark.createDataFrame([(1, 10, 11, 12), (2, 13, 14, 15)], schema).write.format("delta").save(str(path))
    frame = spark.createDataFrame([(1, 20, 21, 22)], schema)
    frame.write.format("delta").mode("overwrite").option("replaceUsing", "__sail_replace_matched").save(str(path))
    result = spark.read.format("delta").load(str(path))
    assert result.orderBy("__sail_replace_matched").collect() == [(1, 20, 21, 22), (2, 13, 14, 15)]


def test_delta_io_replace_using_case_sensitive_synthetic_path_column(spark, tmp_path):
    path = tmp_path / "case_sensitive_sail_file_path"
    with _settings(spark, **{"spark.sql.caseSensitive": "true"}):
        schema = "id INT, __SAIL_FILE_PATH STRING, v STRING"
        spark.createDataFrame([(1, "f1", "old1"), (2, "f2", "old2")], schema).write.format("delta").save(str(path))
        incoming = spark.createDataFrame([(1, "f1_new", "new1"), (3, "f3_new", "new3")], schema)
        incoming.write.format("delta").mode("overwrite").option("replaceUsing", "id").save(str(path))
        result = spark.read.format("delta").load(str(path)).orderBy("id").collect()
        assert result == [
            Row(id=1, __SAIL_FILE_PATH="f1_new", v="new1"),
            Row(id=2, __SAIL_FILE_PATH="f2", v="old2"),
            Row(id=3, __SAIL_FILE_PATH="f3_new", v="new3"),
        ]


def test_delta_io_replace_using_by_name_not_null_struct_key(spark, tmp_path):
    path = tmp_path / "by_name_not_null_struct_key"
    table = "delta_replace_by_name_not_null_struct_key"
    spark.sql(
        f"CREATE TABLE {table} (k STRUCT<a: INT NOT NULL, b: INT>, v STRING) "
        f"USING DELTA LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(f"INSERT INTO {table} VALUES (named_struct('a', 1, 'b', 2), 'orig')")  # noqa: S608
        # Reordered BY NAME source puts NULL in positional slot 0 (which is NOT NULL `a` in target)
        # while the stored payload (a=1, b=NULL) is valid.
        spark.sql(
            f"INSERT INTO {table} BY NAME REPLACE USING (k) "
            "SELECT named_struct('b', CAST(NULL AS INT), 'a', 1) AS k, 'new' AS v"
        )
        rows = spark.sql(f"SELECT k.a, k.b, v FROM {table} ORDER BY v").collect()  # noqa: S608
        assert rows == [Row(a=1, b=None, v="new"), Row(a=1, b=2, v="orig")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_delta_io_replace_using_duplicate_decoded_add_uris(spark, tmp_path):
    path = tmp_path / "dup_decoded_add_uris"
    spark.createDataFrame([(1, "orig")], "id INT, v STRING").write.format("delta").save(str(path))
    log_dir = path / "_delta_log"
    commit0 = log_dir / "00000000000000000000.json"
    lines = [json.loads(line) for line in commit0.read_text(encoding="utf-8").splitlines() if line.strip()]
    add_entry = next(entry["add"] for entry in lines if "add" in entry)
    orig_file = path / add_entry["path"]
    utf8_name = "café.parquet"
    encoded_name = "caf%C3%A9.parquet"
    orig_file.rename(path / utf8_name)
    add_utf8 = dict(add_entry, path=utf8_name)
    add_encoded = dict(add_entry, path=encoded_name)
    rewritten = [entry for entry in lines if "add" not in entry]
    rewritten.append({"add": add_utf8})
    rewritten.append({"add": add_encoded})
    commit0.write_text("\n".join(json.dumps(entry) for entry in rewritten) + "\n", encoding="utf-8")

    spark.createDataFrame([(1, "updated")], "id INT, v STRING").write.format("delta").mode("overwrite").option(
        "replaceUsing", "id"
    ).save(str(path))

    commit1 = log_dir / "00000000000000000001.json"
    removed_paths = {
        entry["remove"]["path"]
        for line in commit1.read_text(encoding="utf-8").splitlines()
        if line.strip() and "remove" in (entry := json.loads(line))
    }
    assert removed_paths == {utf8_name, encoded_name}
    assert spark.read.format("delta").load(str(path)).collect() == [Row(id=1, v="updated")]


def test_delta_io_replace_using_duplicate_source_struct_field_names(spark, tmp_path):
    path = tmp_path / "replace_dup_struct_names"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(
        f"CREATE TABLE {target} (k STRUCT<a: TIMESTAMP, b: TIMESTAMP>, v STRUCT<a: TIMESTAMP, b: TIMESTAMP>) USING DELTA"
    )
    spark.sql(
        f"INSERT INTO {target} VALUES "  # noqa: S608
        "(named_struct('a', TIMESTAMP '1970-01-01 00:00:01', 'b', TIMESTAMP '1970-01-01 00:00:02'), "
        "named_struct('a', TIMESTAMP '1970-01-01 00:00:03', 'b', TIMESTAMP '1970-01-01 00:00:04'))"
    )
    spark.sql(
        f"INSERT INTO {target} REPLACE USING (k) "
        "SELECT named_struct('x', 1L, 'x', 2L) AS k, named_struct('y', 10L, 'y', 20L) AS v"
    )
    rows = (
        spark.read.format("delta")
        .load(str(path))
        .selectExpr("unix_micros(k.a)", "unix_micros(k.b)", "unix_micros(v.a)", "unix_micros(v.b)")
        .collect()
    )
    assert rows == [(1000000, 2000000, 10000000, 20000000)]


@pytest.mark.parametrize("route", ["table", "delta_path", "temp_view"])
def test_delta_io_replace_using_sql_by_name_struct_key_order(spark, tmp_path, route):
    path = tmp_path / f"sql_byname_struct_{route}"
    table = f"delta_replace_byname_struct_{route}"
    view = f"v_replace_byname_struct_{route}"
    spark.sql(
        f"CREATE TABLE {table} (k STRUCT<a: INT, b: INT>, v INT) USING DELTA "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(
            f"INSERT INTO {table} VALUES "  # noqa: S608
            "(named_struct('a', 1, 'b', 2), 10), (named_struct('a', 2, 'b', 1), 11)"
        )
        if route == "table":
            target = table
        elif route == "delta_path":
            target = f"delta.`{escape_sql_identifier(str(path))}`"
        else:
            spark.sql(
                f"CREATE OR REPLACE TEMP VIEW {view} USING DELTA "
                f"OPTIONS (path '{escape_sql_string_literal(str(path))}')"
            )
            target = view
        spark.sql(f"INSERT INTO {target} BY NAME REPLACE USING (k) SELECT 20 AS v, named_struct('b', 2, 'a', 1) AS k")
        rows = spark.read.format("delta").load(str(path)).select("k.a", "k.b", "v").orderBy("v").collect()
        assert rows == [(1, 2, 10), (1, 2, 20)]
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {view}")
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_delta_io_replace_using_by_name_duplicate_fields_rejected(spark, tmp_path):
    key_path = tmp_path / "byname_dup_key"
    key_table = "delta_replace_byname_dup_key"
    key_view = "v_replace_byname_dup_key"
    payload_path = tmp_path / "byname_dup_payload"
    top_path = tmp_path / "byname_dup_top"
    spark.sql(
        f"CREATE TABLE {key_table} (k STRUCT<a: INT, b: INT>, v INT) USING DELTA "
        f"LOCATION '{escape_sql_string_literal(str(key_path))}'"
    )
    spark.sql(
        f"CREATE TABLE delta.`{escape_sql_identifier(str(payload_path))}` "
        "(k INT, s STRUCT<a: INT, b: INT>, arr ARRAY<STRUCT<a: INT, b: INT>>, "
        "m MAP<INT, STRUCT<a: INT, b: INT>>) USING DELTA"
    )
    spark.sql(f"CREATE TABLE delta.`{escape_sql_identifier(str(top_path))}` (k INT, v INT) USING DELTA")
    prev_cs = spark.conf.get("spark.sql.caseSensitive")
    try:
        spark.sql(f"INSERT INTO {key_table} VALUES (named_struct('a', 1, 'b', 2), 10)")  # noqa: S608
        spark.sql(
            f"CREATE OR REPLACE TEMP VIEW {key_view} USING DELTA "
            f"OPTIONS (path '{escape_sql_string_literal(str(key_path))}')"
        )
        key_before = _delta_commits(key_path)
        for query in [
            "SELECT named_struct('a', 1, 'a', 2) AS k, 20 AS v",
            "SELECT named_struct('a', 1, 'A', 2) AS k, 20 AS v",
        ]:
            df = spark.sql(query)
            with pytest.raises(Exception, match="DELTA_DUPLICATE_COLUMNS_FOUND"):
                df.write.format("delta").mode("overwrite").option("replaceUsing", "k").save(str(key_path))
            with pytest.raises(Exception, match="DELTA_DUPLICATE_COLUMNS_FOUND"):
                df.write.format("delta").mode("overwrite").option("replaceUsing", "k").saveAsTable(key_table)
            for target in [key_table, f"delta.`{escape_sql_identifier(str(key_path))}`", key_view]:
                with pytest.raises(Exception, match="DELTA_DUPLICATE_COLUMNS_FOUND"):
                    spark.sql(f"INSERT INTO {target} BY NAME REPLACE USING (k) {query}")
        assert _delta_commits(key_path) == key_before
        assert spark.read.format("delta").load(str(key_path)).select("k.a", "k.b", "v").collect() == [(1, 2, 10)]

        spark.sql(
            f"INSERT INTO delta.`{escape_sql_identifier(str(payload_path))}` VALUES "  # noqa: S608
            "(1, named_struct('a', 1, 'b', 2), array(named_struct('a', 1, 'b', 2)), "
            "map(1, named_struct('a', 1, 'b', 2)))"
        )
        payload_before = _delta_commits(payload_path)
        for query in [
            "SELECT 1 AS k, named_struct('a', 1, 'A', 2) AS s",
            "SELECT 1 AS k, array(named_struct('a', 1, 'a', 2)) AS arr",
            "SELECT 1 AS k, map(1, named_struct('a', 1, 'A', 2)) AS m",
        ]:
            df = spark.sql(query)
            for merge_schema in ("false", "true"):
                with pytest.raises(Exception, match="DELTA_DUPLICATE_COLUMNS_FOUND"):
                    df.write.format("delta").mode("overwrite").option("replaceUsing", "k").option(
                        "mergeSchema", merge_schema
                    ).save(str(payload_path))
        assert _delta_commits(payload_path) == payload_before

        spark.sql(f"INSERT INTO delta.`{escape_sql_identifier(str(top_path))}` VALUES (1, 10)")  # noqa: S608
        top_before = _delta_commits(top_path)
        spark.conf.set("spark.sql.caseSensitive", "true")
        with pytest.raises(Exception, match="DELTA_DUPLICATE_COLUMNS_FOUND"):
            spark.sql("SELECT 1 AS k, 20 AS v, 30 AS V").write.format("delta").mode("overwrite").option(
                "replaceUsing", "k"
            ).save(str(top_path))
        assert _delta_commits(top_path) == top_before
        assert spark.read.format("delta").load(str(top_path)).collect() == [(1, 10)]
    finally:
        spark.conf.set("spark.sql.caseSensitive", prev_cs)
        spark.sql(f"DROP VIEW IF EXISTS {key_view}")
        spark.sql(f"DROP TABLE IF EXISTS {key_table}")


def test_delta_io_replace_using_writer_v2_and_append_options(spark, tmp_path):
    path = tmp_path / "replace_using_v2_opts"
    new_path = tmp_path / "replace_using_v2_new"
    table = "delta_replace_using_v2_opts"
    new_table = "delta_replace_using_v2_new"
    spark.sql(
        f"CREATE TABLE {table} (k INT, v INT) USING DELTA PARTITIONED BY (k) "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1, 10), (2, 11)")  # noqa: S608
        before = _delta_commits(path)
        incoming = spark.createDataFrame([(1, 20)], "k INT, v INT")

        for action, error in [
            (
                lambda: incoming.writeTo(new_table)
                .using("delta")
                .tableProperty("location", str(new_path))
                .option("replaceUsing", "k")
                .create(),
                "DELTA_DFV2_CREATE_REPLACE_INCOMPATIBLE_REPLACE_ON_OR_USING",
            ),
            (
                lambda: incoming.writeTo(table).using("delta").option("replaceUsing", "k").replace(),
                "DELTA_DFV2_CREATE_REPLACE_INCOMPATIBLE_REPLACE_ON_OR_USING",
            ),
            (
                lambda: incoming.writeTo(table).option("replaceUsing", "k").createOrReplace(),
                "DELTA_DFV2_CREATE_REPLACE_INCOMPATIBLE_REPLACE_ON_OR_USING",
            ),
            (
                lambda: incoming.writeTo(new_table)
                .using("delta")
                .tableProperty("location", str(new_path))
                .option("replaceOn", "k = 1")
                .create(),
                "DELTA_DFV2_CREATE_REPLACE_INCOMPATIBLE_REPLACE_ON_OR_USING",
            ),
            (
                lambda: incoming.writeTo(table).option("replaceUsing", "k").overwrite(F.col("k") == 1),
                "DELTA_OVERWRITE_BY_FILTER_INCOMPATIBLE_REPLACE_ON_OR_USING",
            ),
            (
                lambda: incoming.writeTo(table).option("replaceUsing", "k").overwritePartitions(),
                "DELTA_DYNAMIC_PARTITION_OVERWRITE_INCOMPATIBLE_REPLACE_ON_OR_USING",
            ),
        ]:
            with pytest.raises(Exception, match=error):
                action()
        assert _delta_commits(path) == before
        assert not new_path.exists()

        for opts, error in [
            ({"replaceUsing": "k", "dataChange": "false"}, "DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS"),
            ({"replaceUsing": "k", "replaceWhere": "k = 1"}, "DELTA_OVERWRITE_BY_FILTER_INCOMPATIBLE"),
            ({"replaceUsing": "k", "partitionOverwriteMode": "dynamic"}, "DELTA_DYNAMIC_PARTITION_OVERWRITE"),
            ({"replaceUsing": "k", "replaceOn": "k = 1"}, "DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS"),
            ({"replaceUsing": ""}, "DELTA_ILLEGAL_OPTION.NO_EMPTY_COLUMN_NAMES"),
        ]:
            with pytest.raises(Exception, match=error):
                incoming.write.format("delta").mode("append").options(**opts).save(str(path))
            with pytest.raises(Exception, match=error):
                incoming.writeTo(table).options(**opts).append()
        # Existing table: ignore is a no-op and error reports already-exists before option checks,
        # while empty replaceUsing column syntax is still rejected.
        for opts in ({"replaceUsing": "k", "dataChange": "false"}, {"replaceUsing": "k", "replaceWhere": "k = 1"}):
            incoming.write.format("delta").mode("ignore").options(**opts).save(str(path))
            incoming.write.format("delta").mode("ignore").options(**opts).saveAsTable(table)
            with pytest.raises(Exception, match=r"(?i)already exists"):
                incoming.write.format("delta").mode("error").options(**opts).save(str(path))
            with pytest.raises(Exception, match=r"(?i)already exists"):
                incoming.write.format("delta").mode("error").options(**opts).saveAsTable(table)
        with pytest.raises(Exception, match=r"DELTA_ILLEGAL_OPTION\.NO_EMPTY_COLUMN_NAMES"):
            incoming.write.format("delta").mode("ignore").option("replaceUsing", "").save(str(path))
        # Non-existent path/table: incompatible replaceUsing combinations are rejected without creating the table.
        for mode in ("ignore", "error"):
            for opts, error in [
                ({"replaceUsing": "k", "dataChange": "false"}, "DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS"),
                ({"replaceUsing": "k", "replaceWhere": "k = 1"}, "DELTA_OVERWRITE_BY_FILTER_INCOMPATIBLE"),
                ({"replaceUsing": "k", "partitionOverwriteMode": "dynamic"}, "DELTA_DYNAMIC_PARTITION_OVERWRITE"),
                ({"replaceUsing": "k", "replaceOn": "k = 1"}, "DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS"),
            ]:
                with pytest.raises(Exception, match=error):
                    incoming.write.format("delta").mode(mode).options(**opts).save(str(new_path))
            with pytest.raises(Exception, match="DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS"):
                incoming.write.format("delta").mode(mode).options(
                    replaceUsing="k", dataChange="false", path=str(new_path)
                ).saveAsTable(new_table)
        assert not new_path.exists()
        assert not spark.catalog.tableExists(new_table)
        assert _delta_commits(path) == before

        incoming.write.format("delta").mode("ignore").option("replaceUsing", "k").save(str(new_path))
        assert spark.read.format("delta").load(str(new_path)).collect() == [(1, 20)]

        incoming.write.format("delta").mode("append").options(replaceUsing="k", overwriteSchema="false").save(str(path))
        incoming.writeTo(table).option("replaceUsing", "k").append()
        assert spark.table(table).orderBy("k", "v").collect() == [(1, 10), (1, 20), (1, 20), (2, 11)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {new_table}")
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("api", ["save", "saveAsTable"])
def test_delta_io_replace_using_case_sensitive_non_key_columns(spark, tmp_path, api):
    previous = spark.conf.get("spark.sql.caseSensitive")
    path = tmp_path / f"replace_using_case_sensitive_{api}"
    table = f"delta_replace_using_case_sensitive_{api}"
    spark.sql(
        f"CREATE TABLE {table} (p INT, id INT, v INT) USING DELTA PARTITIONED BY (p) "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1, 1, 10), (2, 2, 11)")  # noqa: S608
        spark.conf.set("spark.sql.caseSensitive", "true")
        before = _delta_commits(path)

        def write(frame, **opts):
            writer = frame.write.format("delta").mode("overwrite").options(**opts)
            if api == "save":
                writer.save(str(path))
            else:
                writer.saveAsTable(table)

        # Key resolution honors spark.sql.caseSensitive=true.
        with pytest.raises(Exception, match="UNRESOLVED_INSERT_REPLACE_USING_COLUMN"):
            write(spark.sql("SELECT 1 AS p, 1 AS id, 20 AS v"), replaceUsing="ID")
        # Incompatible type on a case-differing non-key column must still fail schema merge.
        with pytest.raises(Exception, match="DELTA_FAILED_TO_MERGE_FIELDS"):
            write(spark.sql("SELECT 1 AS p, 1 AS id, '20' AS V"), replaceUsing="id")
        assert _delta_commits(path) == before

        # Non-key and partition columns match Delta's case-insensitive table schema even with mergeSchema=true.
        write(spark.sql("SELECT 1 AS P, 1 AS id, 20 AS V"), replaceUsing="id")
        assert spark.table(table).orderBy("id").collect() == [(1, 1, 20), (2, 2, 11)]

        write(spark.sql("SELECT 1 AS P, 1 AS id, 30 AS V, 99 AS extra"), replaceUsing="id", mergeSchema="true")
        assert spark.table(table).orderBy("id").collect() == [(1, 1, 30, 99), (2, 2, 11, None)]
    finally:
        spark.conf.set("spark.sql.caseSensitive", previous)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_delta_io_replace_using_nested_struct_key_order(spark, tmp_path):
    path = tmp_path / "replace_using_nested_struct_key"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(f"CREATE TABLE {target} (k STRUCT<a: STRUCT<x: INT>, b: STRUCT<y: INT>>, v INT) USING DELTA")
    spark.sql(
        f"INSERT INTO {target} VALUES "  # noqa: S608
        "(named_struct('a', named_struct('x', 1), 'b', named_struct('y', 2)), 10), "
        "(named_struct('a', named_struct('x', 2), 'b', named_struct('y', 1)), 11)"
    )
    incoming = spark.sql("SELECT named_struct('b', named_struct('y', 2), 'a', named_struct('x', 1)) AS k, 20 AS v")
    incoming.write.format("delta").mode("overwrite").option("replaceUsing", "k").save(str(path))
    rows = spark.read.format("delta").load(str(path)).select("k.a.x", "k.b.y", "v").orderBy("v").collect()
    assert rows == [(1, 2, 10), (1, 2, 20)]

    # Mismatched inner field types at swapped positions must still be rejected.
    bad_path = tmp_path / "replace_using_nested_struct_bad"
    bad_target = f"delta.`{escape_sql_identifier(str(bad_path))}`"
    spark.sql(f"CREATE TABLE {bad_target} (k STRUCT<a: STRUCT<x: INT>, b: STRUCT<y: STRING>>, v INT) USING DELTA")
    spark.sql(
        f"INSERT INTO {bad_target} VALUES (named_struct('a', named_struct('x', 1), 'b', named_struct('y', 's')), 10)"  # noqa: S608
    )
    before = _delta_commits(bad_path)
    bad = spark.sql("SELECT named_struct('b', named_struct('y', 's'), 'a', named_struct('x', 1)) AS k, 20 AS v")
    with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.BINARY_OP_DIFF_TYPES"):
        bad.write.format("delta").mode("overwrite").option("replaceUsing", "k").save(str(bad_path))
    assert _delta_commits(bad_path) == before


def test_delta_io_replace_using_save_as_table_delta_path(spark, tmp_path):
    path = tmp_path / "replace_using_sat_delta_path"
    other_path = tmp_path / "replace_using_sat_other"
    missing_path = tmp_path / "replace_using_sat_missing"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.createDataFrame([(1, "t1"), (2, "t2")], "id INT, v STRING").write.format("delta").save(str(path))

    spark.createDataFrame([(1, "s1"), (3, "s3")], "id INT, v STRING").write.format("delta").mode("overwrite").option(
        "replaceUsing", "id"
    ).saveAsTable(target)
    assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == [(1, "s1"), (2, "t2"), (3, "s3")]

    spark.createDataFrame([(2, "s2", 99)], "id INT, v STRING, extra INT").write.format("delta").mode(
        "overwrite"
    ).options(replaceUsing="id", mergeSchema="true").saveAsTable(target)
    assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == [
        (1, "s1", None),
        (2, "s2", 99),
        (3, "s3", None),
    ]

    before = _delta_commits(path)
    with pytest.raises(Exception, match="DELTA_AMBIGUOUS_PATHS_IN_CREATE_TABLE"):
        spark.createDataFrame([(1, "x")], "id INT, v STRING").write.format("delta").mode("overwrite").options(
            replaceUsing="id", path=str(other_path)
        ).saveAsTable(target)
    with pytest.raises(Exception, match="TABLE_OR_VIEW_NOT_FOUND"):
        spark.createDataFrame([(1, "x")], "id INT, v STRING").write.format("parquet").mode("overwrite").option(
            "replaceUsing", "id"
        ).saveAsTable(target)
    with pytest.raises(Exception, match=r"REPLACE USING requires an existing Delta table"):
        spark.createDataFrame([(1, "x")], "id INT, v STRING").write.format("delta").mode("overwrite").option(
            "replaceUsing", "id"
        ).saveAsTable(f"delta.`{escape_sql_identifier(str(missing_path))}`")
    assert _delta_commits(path) == before
    assert not other_path.exists()
    assert not missing_path.exists()


def test_delta_io_replace_using_deletion_vectors_and_cdf(spark, tmp_path):
    path = tmp_path / "replace_using_dv_cdf"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(
        f"CREATE TABLE {target} (k INT, v INT) USING DELTA "
        "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true', 'delta.enableChangeDataFeed' = 'true')"
    )
    spark.sql(f"INSERT INTO {target} VALUES (1, 10), (2, 20), (3, 30)")  # noqa: S608
    spark.sql(f"DELETE FROM {target} WHERE k = 2")  # noqa: S608
    before = _delta_commits(path)
    spark.createDataFrame([(1, 100), (4, 40)], "k INT, v INT").repartition(2).write.format("delta").mode(
        "overwrite"
    ).option("replaceUsing", "k").save(str(path))
    assert spark.read.format("delta").load(str(path)).orderBy("k").collect() == [(1, 100), (3, 30), (4, 40)]
    changes = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", len(before))
        .load(str(path))
        .select("k", "v", "_change_type")
        .orderBy("k", "_change_type")
        .collect()
    )
    assert changes == [(1, 10, "delete"), (1, 100, "insert"), (4, 40, "insert")]


def test_delta_io_replace_using_float_keys(spark, tmp_path):
    path = tmp_path / "replace_using_float"
    schema = "k DOUBLE, v INT"
    spark.createDataFrame([(0.0, 1), (float("nan"), 2), (1.0, 3)], schema).write.format("delta").save(str(path))
    incoming = spark.createDataFrame([(-0.0, 4), (float("nan"), 5)], schema)
    incoming.write.format("delta").mode("overwrite").option("replaceUsing", "k").save(str(path))
    rows = spark.read.format("delta").load(str(path)).orderBy("v").collect()
    assert [row.v for row in rows] == [3, 4, 5]
    assert rows[1].k.hex() == (-0.0).hex()


def test_delta_io_replace_using_compatible_keys(spark, tmp_path):
    path = tmp_path / "replace_using_compatible"
    spark.sql("SELECT 1 AS k, TIMESTAMP '2025-01-01 12:00:00' AS ts, 1 AS v").write.format("delta").save(str(path))
    incoming = spark.sql("SELECT CAST(1 AS SHORT) AS k, TIMESTAMP '2025-01-01 12:00:00' AS ts, 2 AS v")
    incoming.write.format("delta").mode("overwrite").option("replaceUsing", "k, ts").save(str(path))
    assert spark.read.format("delta").load(str(path)).select("k", "v").collect() == [(1, 2)]


def test_delta_io_replace_using_non_orderable_key(spark, tmp_path):
    path = tmp_path / "replace_using_map"
    frame = spark.sql("SELECT map(1, 2) AS k, 3 AS v")
    frame.write.format("delta").save(str(path))
    before = _delta_commits(path)
    with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.INVALID_ORDERING_TYPE"):
        frame.write.format("delta").mode("overwrite").option("replaceUsing", "k").save(str(path))
    assert _delta_commits(path) == before


def test_delta_io_replace_using_self_read(spark, tmp_path):
    path = tmp_path / "replace_using_self"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.createDataFrame([(1, 10), (1, 11), (2, 12)], "k INT, v INT").write.format("delta").save(str(path))
    spark.sql(
        f"INSERT INTO {target} BY NAME REPLACE USING (k) SELECT v + 10 AS v, k FROM {target} WHERE v = 11"  # noqa: S608
    )
    assert spark.read.format("delta").load(str(path)).orderBy("v").collect() == [(2, 12), (1, 21)]
    before = _delta_commits(path)
    spark.sql(f"INSERT INTO {target} REPLACE USING (k) SELECT * FROM {target} WHERE k = 3")  # noqa: S608
    assert _delta_commits(path) == before


def test_delta_io_replace_using_variant(spark, tmp_path):
    # Top-level VARIANT across SQL positional/BY NAME, DataFrameWriter save/insertInto, NULL,
    # self-read, mergeSchema, and shredded Variant tables.
    path = tmp_path / "replace_using_variant"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(f"CREATE TABLE {target} (k INT, v VARIANT) USING DELTA")
    spark.sql(f"INSERT INTO {target} SELECT 1, parse_json('{{\"a\":1}}') UNION ALL SELECT 2, parse_json('[1,2]')")

    spark.sql(f"INSERT INTO {target} REPLACE USING (k) SELECT 1 AS k, parse_json('{{\"a\":10}}')")
    assert spark.sql(f"SELECT k, to_json(v) FROM {target} ORDER BY k").collect() == [  # noqa: S608
        (1, '{"a":10}'),
        (2, "[1,2]"),
    ]

    spark.sql(f"INSERT INTO {target} BY NAME REPLACE USING (k) SELECT parse_json('{{\"a\":20}}') AS v, 1 AS k")
    assert spark.sql(f"SELECT k, to_json(v) FROM {target} ORDER BY k").collect() == [  # noqa: S608
        (1, '{"a":20}'),
        (2, "[1,2]"),
    ]

    spark.sql("SELECT 1 AS k, parse_json('{\"a\":30}') AS v").write.mode("overwrite").option(
        "replaceUsing", "k"
    ).insertInto(target)
    spark.sql("SELECT 2 AS k, parse_json('[9,8]') AS v").write.format("delta").mode("overwrite").option(
        "replaceUsing", "k"
    ).save(str(path))
    assert spark.sql(f"SELECT k, to_json(v) FROM {target} ORDER BY k").collect() == [  # noqa: S608
        (1, '{"a":30}'),
        (2, "[9,8]"),
    ]

    spark.sql(f"INSERT INTO {target} REPLACE USING (k) SELECT k, v FROM {target} WHERE k = 1")  # noqa: S608
    spark.sql("SELECT 2 AS k, NULL AS v").write.mode("overwrite").option("replaceUsing", "k").insertInto(target)
    assert spark.sql(f"SELECT k, to_json(v) FROM {target} ORDER BY k").collect() == [  # noqa: S608
        (1, '{"a":30}'),
        (2, None),
    ]

    spark.sql("SELECT 1 AS k, parse_json('{\"a\":40}') AS v, parse_json('\"extra\"') AS w").write.mode(
        "overwrite"
    ).option("replaceUsing", "k").option("mergeSchema", "true").insertInto(target)
    assert spark.sql(f"SELECT k, to_json(v), to_json(w) FROM {target} ORDER BY k").collect() == [  # noqa: S608
        (1, '{"a":40}', '"extra"'),
        (2, None, None),
    ]

    # Shredded Variant table
    shred_path = tmp_path / "replace_using_variant_shredded"
    shred_target = f"delta.`{escape_sql_identifier(str(shred_path))}`"
    spark.sql(
        f"CREATE TABLE {shred_target} (k INT, v VARIANT) USING DELTA "
        "TBLPROPERTIES ('delta.enableVariantShredding' = 'true')"
    )
    spark.sql(
        f"INSERT INTO {shred_target} SELECT 1, parse_json('{{\"a\":1}}') UNION ALL SELECT 2, parse_json('{{\"a\":2}}')"
    )
    spark.sql(f"INSERT INTO {shred_target} REPLACE USING (k) SELECT 1 AS k, parse_json('{{\"a\":99}}')")
    assert spark.sql(f"SELECT k, to_json(v) FROM {shred_target} ORDER BY k").collect() == [  # noqa: S608
        (1, '{"a":99}'),
        (2, '{"a":2}'),
    ]

    # Nested VARIANT in STRUCT (renamed fields + sibling cast in ANSI/LEGACY + NULL), ARRAY, and MAP
    nested_path = tmp_path / "replace_using_variant_nested"
    nested_target = f"delta.`{escape_sql_identifier(str(nested_path))}`"
    spark.sql(
        f"CREATE TABLE {nested_target} ("
        "k INT, "
        "s STRUCT<a: TIMESTAMP, v: VARIANT>, "
        "arr ARRAY<VARIANT>, "
        "m MAP<STRING, VARIANT>"
        ") USING DELTA"
    )
    spark.sql(
        f"INSERT INTO {nested_target} SELECT 1, "
        "named_struct('a', TIMESTAMP '2024-01-01 00:00:00', 'v', parse_json('{\"x\":1}')), "
        "array(parse_json('1')), map('m1', parse_json('true'))"
    )
    for policy, expected_x in [("ANSI", 2), ("LEGACY", 3)]:
        with _settings(spark, **{"spark.sql.storeAssignmentPolicy": policy}):
            spark.sql(
                f"SELECT 1 AS k, named_struct('p', 1704067200L, 'q', parse_json('{{\"x\":{expected_x}}}')) AS s, "
                "array(parse_json('2'), CAST(NULL AS VARIANT)) AS arr, "
                "map('m1', parse_json('false')) AS m"
            ).write.mode("overwrite").option("replaceUsing", "k").insertInto(nested_target)
        assert spark.sql(
            f"SELECT k, CAST(s.a AS STRING), to_json(s.v), "  # noqa: S608
            "transform(arr, x -> to_json(x)), transform_values(m, (mk, mv) -> to_json(mv)) "
            f"FROM {nested_target} ORDER BY k"
        ).collect() == [(1, "2024-01-01 00:00:00", f'{{"x":{expected_x}}}', ["2", None], {"m1": "false"})]

    spark.sql(
        f"INSERT INTO {nested_target} REPLACE USING (k) SELECT 1 AS k, "
        "named_struct('p', TIMESTAMP '2024-01-02 00:00:00', 'q', NULL), "
        "array(CAST(NULL AS VARIANT)), map('m1', CAST(NULL AS VARIANT))"
    )
    assert spark.sql(
        f"SELECT k, to_json(s.v), transform(arr, x -> to_json(x)), "  # noqa: S608
        f"transform_values(m, (mk, mv) -> to_json(mv)) FROM {nested_target} ORDER BY k"
    ).collect() == [(1, None, [None], {"m1": None})]

    # Store-assignment casts between VARIANT and scalar columns in positional insertInto
    cast_str_path = tmp_path / "replace_using_variant_to_str"
    cast_str_target = f"delta.`{escape_sql_identifier(str(cast_str_path))}`"
    spark.sql(f"CREATE TABLE {cast_str_target} (k INT, v STRING, s STRUCT<a: INT, v: STRING>) USING DELTA")
    spark.sql(f"INSERT INTO {cast_str_target} VALUES (1, 'init', named_struct('a', 1, 'v', 'init'))")  # noqa: S608
    for policy in ["ANSI", "LEGACY"]:
        with _settings(spark, **{"spark.sql.storeAssignmentPolicy": policy}):
            spark.sql(
                "SELECT 1 AS k, parse_json('{\"a\":1}') AS v, named_struct('p', 2, 'q', parse_json('{\"b\":2}')) AS s"
            ).write.mode("overwrite").option("replaceUsing", "k").insertInto(cast_str_target)
        assert spark.read.format("delta").load(str(cast_str_path)).collect() == [
            Row(k=1, v='{"a":1}', s=Row(a=2, v='{"b":2}'))
        ]
    with (
        _settings(spark, **{"spark.sql.storeAssignmentPolicy": "STRICT"}),
        pytest.raises(Exception, match="CANNOT_UP_CAST_DATATYPE"),
    ):
        spark.sql("SELECT 1 AS k, parse_json('{\"a\":1}') AS v, named_struct('p', 2, 'q', 'ok') AS s").write.mode(
            "overwrite"
        ).option("replaceUsing", "k").insertInto(cast_str_target)

    cast_var_path = tmp_path / "replace_using_scalar_to_variant"
    cast_var_target = f"delta.`{escape_sql_identifier(str(cast_var_path))}`"
    spark.sql(f"CREATE TABLE {cast_var_target} (k INT, v VARIANT, s STRUCT<a: INT, v: VARIANT>) USING DELTA")
    spark.sql(f"INSERT INTO {cast_var_target} SELECT 1, parse_json('0'), named_struct('a', 0, 'v', parse_json('0'))")
    with _settings(spark, **{"spark.sql.storeAssignmentPolicy": "ANSI"}):
        spark.sql("SELECT 1 AS k, 42 AS v, named_struct('p', 5, 'q', 'hello') AS s").write.mode("overwrite").option(
            "replaceUsing", "k"
        ).insertInto(cast_var_target)
    assert spark.sql(f"SELECT k, to_json(v), s.a, to_json(s.v) FROM {cast_var_target}").collect() == [  # noqa: S608
        (1, "42", 5, '"hello"')
    ]
    # ARRAY<VARIANT> and nested ARRAY<ARRAY<VARIANT>> cast into VARIANT without wrapping storage structs.
    spark.sql(
        "SELECT 1 AS k, array(parse_json('1'), parse_json('\"hi\"')) AS v, "
        "named_struct('p', 6, 'q', array(parse_json('1'), CAST(NULL AS VARIANT))) AS s "
        "UNION ALL "
        "SELECT 2 AS k, CAST(NULL AS ARRAY<VARIANT>) AS v, "
        "named_struct('p', 7, 'q', CAST(NULL AS ARRAY<VARIANT>)) AS s"
    ).write.mode("overwrite").option("replaceUsing", "k").insertInto(cast_var_target)
    assert spark.sql(f"SELECT k, to_json(v), s.a, to_json(s.v) FROM {cast_var_target} ORDER BY k").collect() == [  # noqa: S608
        (1, '[1,"hi"]', 6, "[1,null]"),
        (2, None, 7, None),
    ]
    spark.sql(
        f"INSERT INTO {cast_var_target} REPLACE USING (k) "
        "SELECT 2 AS k, array(array(parse_json('1')), CAST(NULL AS ARRAY<VARIANT>)) AS v, "
        "named_struct('p', 8, 'q', array(array(parse_json('2')))) AS s"
    )
    assert spark.sql(f"SELECT k, to_json(v), s.a, to_json(s.v) FROM {cast_var_target} ORDER BY k").collect() == [  # noqa: S608
        (1, '[1,"hi"]', 6, "[1,null]"),
        (2, "[[1],null]", 8, "[[2]]"),
    ]
    with (
        _settings(spark, **{"spark.sql.storeAssignmentPolicy": "STRICT"}),
        pytest.raises(Exception, match="CANNOT_UP_CAST_DATATYPE"),
    ):
        spark.sql("SELECT 1 AS k, 42 AS v, named_struct('p', 5, 'q', parse_json('1')) AS s").write.mode(
            "overwrite"
        ).option("replaceUsing", "k").insertInto(cast_var_target)


def test_delta_io_replace_using_variant_rejected(spark, tmp_path):
    path = tmp_path / "replace_using_variant_rejected"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(
        f"CREATE TABLE {target} ("
        "k INT, v VARIANT, s STRUCT<a: INT, v: VARIANT>, arr ARRAY<VARIANT>, m MAP<STRING, VARIANT>"
        ") USING DELTA"
    )
    spark.sql(
        f"INSERT INTO {target} SELECT 1, parse_json('{{\"orig\":1}}'), "
        "named_struct('a', 1, 'v', parse_json('1')), array(parse_json('1')), map('a', parse_json('1'))"
    )
    before = _delta_commits(path)

    # Plain STRUCT<metadata: BINARY, value: BINARY> (either field order) must never write into VARIANT.
    for fake_struct in [
        "named_struct('metadata', X'010000', 'value', X'00')",
        "named_struct('value', X'00', 'metadata', X'010000')",
    ]:
        top_df = spark.sql(
            f"SELECT 1 AS k, {fake_struct} AS v, named_struct('a', 1, 'v', parse_json('1')) AS s, "
            "array(parse_json('1')) AS arr, map('a', parse_json('1')) AS m"
        )
        for merge in ["false", "true"]:
            with pytest.raises(Exception, match="DELTA_FAILED_TO_MERGE_FIELDS"):
                top_df.write.format("delta").mode("overwrite").option("replaceUsing", "k").option(
                    "mergeSchema", merge
                ).save(str(path))
        with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.CAST_WITHOUT_SUGGESTION"):
            top_df.write.mode("overwrite").option("replaceUsing", "k").insertInto(target)

    with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.CAST_WITHOUT_SUGGESTION"):
        spark.sql(
            f"INSERT INTO {target} REPLACE USING (k) SELECT 1 AS k, "
            "named_struct('metadata', X'010000', 'value', X'00'), "
            "named_struct('a', 1, 'v', parse_json('1')), array(parse_json('1')), map('a', parse_json('1'))"
        )
    with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.CAST_WITHOUT_SUGGESTION"):
        spark.sql(
            f"INSERT INTO {target} BY NAME REPLACE USING (k) "
            "SELECT 1 AS k, named_struct('metadata', X'010000', 'value', X'00') AS v, "
            "named_struct('a', 1, 'v', parse_json('1')) AS s, array(parse_json('1')) AS arr, map('a', parse_json('1')) AS m"
        )

    # Nested STRUCT / ARRAY / MAP plain struct into VARIANT must reject on both save and insertInto.
    nested_fake = spark.sql(
        "SELECT 1 AS k, parse_json('1') AS v, "
        "named_struct('a', 1, 'v', named_struct('metadata', X'010000', 'value', X'00')) AS s, "
        "array(parse_json('1')) AS arr, map('a', parse_json('1')) AS m"
    )
    with pytest.raises(Exception, match="DELTA_FAILED_TO_MERGE_FIELDS"):
        nested_fake.write.format("delta").mode("overwrite").option("replaceUsing", "k").option(
            "mergeSchema", "true"
        ).save(str(path))
    with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.CAST_WITHOUT_SUGGESTION"):
        nested_fake.write.mode("overwrite").option("replaceUsing", "k").insertInto(target)

    arr_fake = spark.sql(
        "SELECT 1 AS k, parse_json('1') AS v, named_struct('a', 1, 'v', parse_json('1')) AS s, "
        "array(named_struct('metadata', X'010000', 'value', X'00')) AS arr, map('a', parse_json('1')) AS m"
    )
    with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.CAST_WITHOUT_SUGGESTION"):
        arr_fake.write.mode("overwrite").option("replaceUsing", "k").insertInto(target)

    map_fake = spark.sql(
        "SELECT 1 AS k, parse_json('1') AS v, named_struct('a', 1, 'v', parse_json('1')) AS s, "
        "array(parse_json('1')) AS arr, map('a', named_struct('metadata', X'010000', 'value', X'00')) AS m"
    )
    with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.CAST_WITHOUT_SUGGESTION"):
        map_fake.write.mode("overwrite").option("replaceUsing", "k").insertInto(target)

    # Unsupported non-primitive / interval / array-of-non-castable sources into VARIANT must reject
    # at analysis time (including on empty inputs).
    for invalid_v in [
        "array(named_struct('a', 1))",
        "array(named_struct('metadata', X'010000', 'value', X'00'))",
        "array(map('a', 1))",
        "array(NULL, NULL)",
        "INTERVAL '1' DAY",
    ]:
        for filter_clause in ["", " WHERE 1 = 0"]:
            invalid_df = spark.sql(
                f"SELECT 1 AS k, {invalid_v} AS v, named_struct('a', 1, 'v', parse_json('1')) AS s, "
                f"array(parse_json('1')) AS arr, map('a', parse_json('1')) AS m{filter_clause}"
            )
            with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.CAST_WITHOUT_SUGGESTION"):
                invalid_df.write.mode("overwrite").option("replaceUsing", "k").insertInto(target)

    nested_invalid_arr = spark.sql(
        "SELECT 1 AS k, parse_json('1') AS v, "
        "named_struct('a', 1, 'v', array(named_struct('a', 1))) AS s, "
        "array(parse_json('1')) AS arr, map('a', parse_json('1')) AS m WHERE 1 = 0"
    )
    with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.CAST_WITHOUT_SUGGESTION"):
        nested_invalid_arr.write.mode("overwrite").option("replaceUsing", "k").insertInto(target)

    # Scalar into VARIANT on save must reject with DELTA_FAILED_TO_MERGE_FIELDS.
    with pytest.raises(Exception, match="DELTA_FAILED_TO_MERGE_FIELDS"):
        spark.sql(
            "SELECT 1 AS k, 42 AS v, named_struct('a', 1, 'v', parse_json('1')) AS s, "
            "array(parse_json('1')) AS arr, map('a', parse_json('1')) AS m"
        ).write.format("delta").mode("overwrite").option("replaceUsing", "k").save(str(path))

    # VARIANT or nested VARIANT columns cannot be REPLACE USING keys.
    valid_df = spark.sql(
        "SELECT 1 AS k, parse_json('1') AS v, named_struct('a', 1, 'v', parse_json('1')) AS s, "
        "array(parse_json('1')) AS arr, map('a', parse_json('1')) AS m"
    )
    for key_col in ["v", "s", "arr", "m"]:
        with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.INVALID_ORDERING_TYPE"):
            valid_df.write.format("delta").mode("overwrite").option("replaceUsing", key_col).save(str(path))

    assert _delta_commits(path) == before
    assert spark.sql(f"SELECT k, to_json(v) FROM {target}").collect() == [(1, '{"orig":1}')]  # noqa: S608

    # VARIANT into plain STRUCT<metadata: BINARY, value: BINARY> or STRING via save must reject.
    struct_path = tmp_path / "replace_using_var_to_struct_rejected"
    struct_target = f"delta.`{escape_sql_identifier(str(struct_path))}`"
    spark.sql(f"CREATE TABLE {struct_target} (k INT, v STRUCT<metadata: BINARY, value: BINARY>) USING DELTA")
    spark.sql(f"INSERT INTO {struct_target} SELECT 1, named_struct('metadata', X'01', 'value', X'02')")
    struct_before = _delta_commits(struct_path)
    var_df = spark.sql("SELECT 1 AS k, parse_json('{\"a\":1}') AS v")
    with pytest.raises(Exception, match="DELTA_FAILED_TO_MERGE_FIELDS"):
        var_df.write.format("delta").mode("overwrite").option("replaceUsing", "k").save(str(struct_path))
    with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.CAST_WITHOUT_SUGGESTION"):
        var_df.write.mode("overwrite").option("replaceUsing", "k").insertInto(struct_target)
    assert _delta_commits(struct_path) == struct_before


@pytest.mark.parametrize("api", ["save", "table"])
def test_delta_io_replace_using_missing_nested_struct_fields(spark, tmp_path, api):
    path = tmp_path / f"replace_missing_nested_{api}"
    table = f"delta_replace_missing_nested_{api}"
    spark.sql(
        f"CREATE TABLE {table} ("
        "k INT, "
        "gen INT GENERATED ALWAYS AS (k * 10), "
        "arr ARRAY<STRUCT<a: INT, b: INT, c: INT>>, "
        "m MAP<STRING, STRUCT<a: INT, b: INT>>, "
        "deep STRUCT<arr: ARRAY<STRUCT<x: INT, y: INT>>, m: MAP<STRING, ARRAY<STRUCT<p: INT, q: INT>>>>, "
        "var_arr ARRAY<STRUCT<a: INT, v: VARIANT>>"
        f") USING DELTA LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(
            f"INSERT INTO {table} (k, arr, m, deep, var_arr) VALUES "  # noqa: S608
            "(1, array(named_struct('a', 1, 'b', 2, 'c', 3)), "
            " map('x', named_struct('a', 1, 'b', 2)), "
            " named_struct('arr', array(named_struct('x', 1, 'y', 2)), "
            "              'm', map('k', array(named_struct('p', 1, 'q', 2)))), "
            " array(named_struct('a', 1, 'v', parse_json('{\"init\":1}')))), "
            "(2, array(named_struct('a', 2, 'b', 3, 'c', 4)), "
            " map('y', named_struct('a', 2, 'b', 3)), "
            " named_struct('arr', array(named_struct('x', 2, 'y', 3)), "
            "              'm', map('k', array(named_struct('p', 2, 'q', 3)))), "
            " array(named_struct('a', 2, 'v', parse_json('2'))))"
        )

        def write_df(df):
            writer = df.write.format("delta").mode("overwrite").option("replaceUsing", "k")
            if api == "save":
                writer.save(str(path))
            else:
                writer.saveAsTable(table)

        # Omit nullable nested struct fields (including reordered/case-insensitive/widened,
        # NULL/empty containers, and omitted/retained VARIANT fields) with mergeSchema=false.
        write_df(
            spark.sql(
                "SELECT 1 AS k, "
                "array(named_struct('C', CAST(30 AS SMALLINT), 'A', CAST(10 AS TINYINT)), "
                "      CAST(NULL AS STRUCT<C: SMALLINT, A: TINYINT>)) AS arr, "
                "map('x', named_struct('a', 10), 'n', CAST(NULL AS STRUCT<a: INT>)) AS m, "
                "named_struct('arr', array(named_struct('x', 10)), "
                "             'm', map('k', array(named_struct('p', 10)))) AS deep, "
                "array(named_struct('a', 10)) AS var_arr"
            )
        )
        write_df(
            spark.sql(
                "SELECT 3 AS k, "
                "CAST(NULL AS ARRAY<STRUCT<a: INT>>) AS arr, "
                "CAST(NULL AS MAP<STRING, STRUCT<a: INT>>) AS m, "
                "named_struct('arr', CAST(array() AS ARRAY<STRUCT<x: INT>>)) AS deep, "
                "array(named_struct('v', parse_json('{\"ok\":true}'))) AS var_arr"
            )
        )

        rows = spark.sql(
            f"SELECT k, gen, get(arr, 0).a, get(arr, 0).b, get(arr, 0).c, "  # noqa: S608
            f"size(arr), get(arr, 1) IS NULL, "
            f"m['x'].a, m['x'].b, m['n'] IS NULL, "
            f"size(deep.arr), get(deep.arr, 0).x, get(deep.arr, 0).y, "
            f"get(deep.m['k'], 0).p, get(deep.m['k'], 0).q, "
            f"get(var_arr, 0).a, to_json(get(var_arr, 0).v) "
            f"FROM {table} ORDER BY k"
        ).collect()
        assert rows == [
            (1, 10, 10, None, 30, 2, True, 10, None, True, 1, 10, None, 10, None, 10, None),
            (2, 20, 2, 3, 4, 1, True, None, None, True, 1, 2, 3, 2, 3, 2, "2"),
            (3, 30, None, None, None, None, True, None, None, True, 0, None, None, None, None, None, '{"ok":true}'),
        ]

        # Extra unexpected nested struct fields must still be rejected when mergeSchema=false.
        before = _delta_commits(path)
        for bad_sql in [
            "SELECT 1 AS k, array(named_struct('a', 1, 'extra', 2)) AS arr",
            "SELECT 1 AS k, map('x', named_struct('a', 1, 'extra', 2)) AS m",
        ]:
            with pytest.raises(Exception, match=r"DELTA_FAILED_TO_MERGE_FIELDS|DELTA_METADATA_MISMATCH"):
                write_df(spark.sql(bad_sql))
        # Regular SQL INSERT (positional and BY NAME, without REPLACE USING) must still reject
        # missing nested struct fields inside ARRAY/MAP containers rather than fabricating NULLs.
        for bad_insert in [
            f"INSERT INTO {table} BY NAME SELECT 1 AS k, array(named_struct('a', 1)) AS arr",
            f"INSERT INTO {table} BY NAME SELECT 1 AS k, map('x', named_struct('a', 1)) AS m",
            (
                f"INSERT INTO {table} SELECT 1, 10, array(named_struct('a', 1)), "
                "map('x', named_struct('a', 1, 'b', 2)), "
                "named_struct('arr', array(named_struct('x', 1, 'y', 2)), 'm', map('k', array(named_struct('p', 1, 'q', 2)))), "
                "array(named_struct('a', 1, 'v', parse_json('1')))"
            ),
        ]:
            with pytest.raises(Exception, match="Cannot automatically convert"):
                spark.sql(bad_insert)
        assert _delta_commits(path) == before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("route", ["table", "delta_path", "temp_view"])
def test_delta_io_replace_using_sql_by_name_column_features(spark, tmp_path, route):
    path = tmp_path / f"replace_sql_bn_feat_{route}"
    always_path = tmp_path / f"replace_sql_bn_aid_{route}"
    table = f"delta_replace_sql_bn_feat_{route}"
    always_table = f"delta_replace_sql_bn_aid_{route}"
    view = f"v_replace_sql_bn_feat_{route}"
    always_view = f"v_replace_sql_bn_aid_{route}"
    spark.sql(
        f"CREATE TABLE {table} ("
        "id BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 1 INCREMENT BY 1), "
        "k STRUCT<a: INT, b: INT>, "
        "v INT DEFAULT 55, "
        "g INT GENERATED ALWAYS AS (k.a + v), "
        "opt STRING"
        f") USING DELTA LOCATION '{escape_sql_string_literal(str(path))}' "
        "TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')"
    )
    spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT pos_v CHECK (v > 0)")
    spark.sql(
        f"CREATE TABLE {always_table} ("
        "id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 10 INCREMENT BY 5), "
        "k INT, v INT"
        f") USING DELTA LOCATION '{escape_sql_string_literal(str(always_path))}'"
    )
    try:
        spark.sql(
            f"INSERT INTO {table} (k, v, opt) VALUES "  # noqa: S608
            "(named_struct('a', 1, 'b', 2), 10, 'init1'), "
            "(named_struct('a', 2, 'b', 1), 20, 'init2')"
        )
        spark.sql(f"INSERT INTO {always_table} (k, v) VALUES (1, 100), (2, 200)")  # noqa: S608

        if route == "table":
            target, always_target = table, always_table
        elif route == "delta_path":
            target = f"delta.`{escape_sql_identifier(str(path))}`"
            always_target = f"delta.`{escape_sql_identifier(str(always_path))}`"
        else:
            spark.sql(
                f"CREATE OR REPLACE TEMP VIEW {view} USING DELTA "
                f"OPTIONS (path '{escape_sql_string_literal(str(path))}')"
            )
            spark.sql(
                f"CREATE OR REPLACE TEMP VIEW {always_view} USING DELTA "
                f"OPTIONS (path '{escape_sql_string_literal(str(always_path))}')"
            )
            target, always_target = view, always_view

        # Omitting identity, DEFAULT, GENERATED ALWAYS AS, and nullable columns must preserve
        # all Delta column features across table, delta.`path`, and temp view routes.
        spark.sql(f"INSERT INTO {target} BY NAME REPLACE USING (k) SELECT named_struct('b', 2, 'a', 1) AS k")
        assert spark.sql(f"SELECT id, k.a, k.b, v, g, opt FROM {table} ORDER BY id").collect() == [  # noqa: S608
            (1, 1, 2, 10, 11, "init1"),
            (3, 1, 2, 55, 56, None),
        ]

        spark.sql(f"INSERT INTO {target} BY NAME REPLACE USING (k) SELECT named_struct('a', 1, 'b', 2) AS k, 100 AS v")
        assert spark.sql(f"SELECT id, k.a, k.b, v, g, opt FROM {table} ORDER BY id").collect() == [  # noqa: S608
            (4, 1, 2, 100, 101, None),
        ]

        before = _delta_commits(path)
        with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
            spark.sql(
                f"INSERT INTO {target} BY NAME REPLACE USING (k) SELECT named_struct('a', 1, 'b', 2) AS k, -1 AS v"
            )
        assert _delta_commits(path) == before

        spark.sql(f"INSERT INTO {always_target} BY NAME REPLACE USING (k) SELECT 1 AS k, 999 AS v")
        spark.sql(f"INSERT INTO {always_table} (k, v) VALUES (3, 300)")  # noqa: S608
        assert spark.table(always_table).orderBy("k").collect() == [
            (20, 1, 999),
            (15, 2, 200),
            (25, 3, 300),
        ]
        if route == "temp_view":
            pq_path = tmp_path / "replace_sql_pq_view"
            pq_view = "v_replace_sql_pq_view"
            spark.sql("SELECT 1 AS k, 10 AS v").write.format("parquet").save(str(pq_path))
            spark.sql(
                f"CREATE OR REPLACE TEMP VIEW {pq_view} USING PARQUET "
                f"OPTIONS (path '{escape_sql_string_literal(str(pq_path))}')"
            )
            try:
                with pytest.raises(Exception, match="REPLACE USING requires a Delta table"):
                    spark.sql(f"INSERT INTO {pq_view} BY NAME REPLACE USING (k) SELECT 1 AS k")
            finally:
                spark.sql(f"DROP VIEW IF EXISTS {pq_view}")
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {view}")
        spark.sql(f"DROP VIEW IF EXISTS {always_view}")
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        spark.sql(f"DROP TABLE IF EXISTS {always_table}")


@pytest.mark.parametrize("route", ["table", "delta_path", "temp_view"])
def test_delta_io_replace_using_sql_by_name_omitted_columns(spark, tmp_path, route):
    path = tmp_path / f"replace_sql_bn_omit_{route}"
    nn_path = tmp_path / f"replace_sql_bn_omit_nn_{route}"
    table = f"delta_replace_sql_bn_omit_{route}"
    nn_table = f"delta_replace_sql_bn_omit_nn_{route}"
    view = f"v_replace_sql_bn_omit_{route}"
    nn_view = f"v_replace_sql_bn_omit_nn_{route}"
    spark.sql(
        f"CREATE TABLE {table} ("
        "k INT, v INT, s STRUCT<a: INT, b: INT>, "
        "arr ARRAY<STRUCT<a: INT, b: INT>>, "
        "m MAP<STRING, STRUCT<a: INT, b: INT>>"
        f") USING DELTA LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    spark.sql(
        f"CREATE TABLE {nn_table} (k INT, v INT NOT NULL) USING DELTA "
        f"LOCATION '{escape_sql_string_literal(str(nn_path))}'"
    )
    try:
        spark.sql(
            f"INSERT INTO {table} VALUES "  # noqa: S608
            "(1, 10, named_struct('a', 1, 'b', 2), array(named_struct('a', 1, 'b', 2)), "
            " map('x', named_struct('a', 1, 'b', 2))), "
            "(2, 20, named_struct('a', 3, 'b', 4), array(named_struct('a', 3, 'b', 4)), "
            " map('y', named_struct('a', 3, 'b', 4)))"
        )
        spark.sql(f"INSERT INTO {nn_table} VALUES (1, 10)")  # noqa: S608

        if route == "table":
            target, nn_target = table, nn_table
        elif route == "delta_path":
            target = f"delta.`{escape_sql_identifier(str(path))}`"
            nn_target = f"delta.`{escape_sql_identifier(str(nn_path))}`"
        else:
            spark.sql(
                f"CREATE OR REPLACE TEMP VIEW {view} USING DELTA "
                f"OPTIONS (path '{escape_sql_string_literal(str(path))}')"
            )
            spark.sql(
                f"CREATE OR REPLACE TEMP VIEW {nn_view} USING DELTA "
                f"OPTIONS (path '{escape_sql_string_literal(str(nn_path))}')"
            )
            target, nn_target = view, nn_view

        # Omitting nullable top-level columns works across catalog table, delta.`path`, and temp view.
        spark.sql(f"INSERT INTO {target} BY NAME REPLACE USING (k) SELECT 1 AS k")
        assert spark.read.format("delta").load(str(path)).select("k", "v", "s.a", "s.b", "arr", "m").orderBy(
            "k"
        ).collect() == [
            (1, None, None, None, None, None),
            (2, 20, 3, 4, [(3, 4)], {"y": (3, 4)}),
        ]

        # Reordered complete nested struct fields remain accepted in SQL BY NAME.
        spark.sql(
            f"INSERT INTO {target} BY NAME REPLACE USING (k) "
            "SELECT 1 AS k, 11 AS v, named_struct('b', 20, 'a', 10) AS s, "
            "array(named_struct('b', 21, 'a', 11)) AS arr, "
            "map('x', named_struct('b', 22, 'a', 12)) AS m"
        )
        assert spark.read.format("delta").load(str(path)).selectExpr(
            "k", "v", "s.a", "s.b", "arr[0].a", "arr[0].b", "m['x'].a", "m['x'].b"
        ).where("k = 1").collect() == [(1, 11, 10, 20, 11, 21, 12, 22)]

        # Missing nested struct fields in SQL BY NAME must reject with DELTA_INSERT_COLUMN_ARITY_MISMATCH.
        before = _delta_commits(path)
        for missing_sql in [
            "SELECT 1 AS k, named_struct('a', 10) AS s",
            "SELECT 1 AS k, array(named_struct('a', 10)) AS arr",
            "SELECT 1 AS k, map('x', named_struct('a', 10)) AS m",
        ]:
            with pytest.raises(Exception, match="DELTA_INSERT_COLUMN_ARITY_MISMATCH"):
                spark.sql(f"INSERT INTO {target} BY NAME REPLACE USING (k) {missing_sql}")
        assert _delta_commits(path) == before

        # Omitting a NOT NULL top-level column must reject across all routes.
        nn_before = _delta_commits(nn_path)
        with pytest.raises(Exception, match="column not found for INSERT by name"):
            spark.sql(f"INSERT INTO {nn_target} BY NAME REPLACE USING (k) SELECT 1 AS k")
        assert _delta_commits(nn_path) == nn_before
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {view}")
        spark.sql(f"DROP VIEW IF EXISTS {nn_view}")
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        spark.sql(f"DROP TABLE IF EXISTS {nn_table}")


def test_delta_io_replace_using_nullable_struct_casts(spark, tmp_path):
    path = tmp_path / "replace_nullable_struct_casts"
    nn_path = tmp_path / "replace_nullable_struct_casts_nn"
    ms_path = tmp_path / "replace_nullable_struct_casts_ms"
    table = "delta_replace_nullable_struct_casts"
    nn_table = "delta_replace_nullable_struct_casts_nn"
    ms_table = "delta_replace_nullable_struct_casts_ms"
    spark.sql(
        f"CREATE TABLE {table} ("
        "k INT, "
        "s STRUCT<a: INT, t: TIMESTAMP, v: VARIANT>, "
        "deep STRUCT<a: INT, inner: STRUCT<t: TIMESTAMP, v: VARIANT>>, "
        "arr ARRAY<STRUCT<a: INT, v: VARIANT>>, "
        "m MAP<STRING, STRUCT<a: INT, t: TIMESTAMP>>"
        f") USING DELTA LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    spark.sql(
        f"CREATE TABLE {nn_table} ("
        "k INT, "
        "s STRUCT<a: INT NOT NULL, t: TIMESTAMP, v: VARIANT>"
        f") USING DELTA LOCATION '{escape_sql_string_literal(str(nn_path))}'"
    )
    spark.sql(
        f"CREATE TABLE {ms_table} ("
        "k INT, "
        "s STRUCT<a: INT, t: TIMESTAMP>"
        f") USING DELTA LOCATION '{escape_sql_string_literal(str(ms_path))}'"
    )
    try:
        with _settings(spark, **{"spark.sql.session.timeZone": "America/Los_Angeles"}):
            # Nullable structs (top-level, nested, and inside ARRAY/MAP) with non-null child literals
            # undergoing TIMESTAMP and VARIANT casts must succeed under non-UTC session time zones.
            spark.sql(
                f"INSERT INTO {table} REPLACE USING (k) "  # noqa: S608
                "SELECT id AS k, "
                "CASE WHEN id = 1 THEN named_struct('x', 10, 'y', 1704067200L, 'z', 'hello') END AS s, "
                "CASE WHEN id = 1 THEN named_struct('x', 10, 'y', named_struct('p', 1704067200L, 'q', 'hi')) "
                "WHEN id = 2 THEN named_struct('x', 20, 'y', CAST(NULL AS STRUCT<p: BIGINT, q: STRING>)) END AS deep, "
                "CASE WHEN id = 1 THEN array(named_struct('x', 10, 'y', 'a'), NULL) END AS arr, "
                "CASE WHEN id = 1 THEN map('m1', named_struct('x', 5, 'y', 1704067200L), 'm2', NULL) END AS m "
                "FROM VALUES (1), (2), (3) AS v(id)"
            )
            # Reordered SQL BY NAME REPLACE USING with VARIANT -> TIMESTAMP and BIGINT -> TIMESTAMP casts.
            spark.sql(
                f"INSERT INTO {table} BY NAME REPLACE USING (k) "  # noqa: S608
                "SELECT id AS k, "
                "CASE WHEN id = 2 THEN named_struct('v', 'world', 't', parse_json('\"2024-01-01T00:01:00Z\"'), 'a', 22) END AS s, "
                "CASE WHEN id = 2 THEN named_struct('inner', named_struct('v', 'nested', 't', 1704067260L), 'a', 22) END AS deep, "
                "array(named_struct('v', 'b', 'a', 22), NULL) AS arr, "
                "map('m1', named_struct('t', 1704067260L, 'a', 22), 'm2', NULL) AS m "
                "FROM VALUES (2) AS v(id)"
            )
            assert spark.sql(
                f"SELECT k, s IS NULL, s.a, CAST(s.t AS BIGINT), to_json(s.v), "  # noqa: S608
                "deep IS NULL, deep.a, deep.inner IS NULL, CAST(deep.inner.t AS BIGINT), to_json(deep.inner.v), "
                "arr IS NULL, get(arr, 0).a, to_json(get(arr, 0).v), get(arr, 1) IS NULL, "
                "m IS NULL, m['m1'].a, CAST(m['m1'].t AS BIGINT), m['m2'] IS NULL "
                f"FROM {table} ORDER BY k"
            ).collect() == [
                (
                    1,
                    False,
                    10,
                    1704067200,
                    '"hello"',
                    False,
                    10,
                    False,
                    1704067200,
                    '"hi"',
                    False,
                    10,
                    '"a"',
                    True,
                    False,
                    5,
                    1704067200,
                    True,
                ),
                (
                    2,
                    False,
                    22,
                    1704067260,
                    '"world"',
                    False,
                    22,
                    False,
                    1704067260,
                    '"nested"',
                    False,
                    22,
                    '"b"',
                    True,
                    False,
                    22,
                    1704067260,
                    True,
                ),
                (
                    3,
                    True,
                    None,
                    None,
                    None,
                    True,
                    None,
                    True,
                    None,
                    None,
                    True,
                    None,
                    None,
                    True,
                    True,
                    None,
                    None,
                    True,
                ),
            ]

            # Target NOT NULL nested struct field with a statically nullable parent struct succeeds when
            # all runtime rows are non-null and enforces DELTA_NOT_NULL_CONSTRAINT_VIOLATED on NULL rows.
            spark.sql(
                f"INSERT INTO {nn_table} REPLACE USING (k) "  # noqa: S608
                "SELECT id AS k, CASE WHEN id > 0 THEN named_struct('x', 10, 'y', 1704067200L, 'z', 'ok') END AS s "
                "FROM VALUES (1), (2) AS v(id)"
            )
            assert spark.sql(
                f"SELECT k, s.a, CAST(s.t AS BIGINT), to_json(s.v) FROM {nn_table} ORDER BY k"  # noqa: S608
            ).collect() == [
                (1, 10, 1704067200, '"ok"'),
                (2, 10, 1704067200, '"ok"'),
            ]
            nn_before = _delta_commits(nn_path)
            with pytest.raises(Exception, match="DELTA_NOT_NULL_CONSTRAINT_VIOLATED"):
                spark.sql(
                    f"INSERT INTO {nn_table} REPLACE USING (k) "  # noqa: S608
                    "SELECT id AS k, CASE WHEN id = 1 THEN named_struct('x', 10, 'y', 1704067200L, 'z', 'ok') END AS s "
                    "FROM VALUES (1), (2) AS v(id)"
                )
            assert _delta_commits(nn_path) == nn_before

            # mergeSchema=true adding a new literal nested field inside a nullable struct keeps the added
            # field nullable so untouched rows in the rewritten file read NULL without error.
            spark.sql(
                f"INSERT INTO {ms_table} SELECT id AS k, "  # noqa: S608
                "named_struct('a', id, 't', CAST(1704067200L AS TIMESTAMP)) AS s "
                "FROM VALUES (1), (2) AS v(id)"
            )
            spark.sql(
                "SELECT id AS k, CASE WHEN id = 2 THEN named_struct('a', 20, 't', 1704067260L, 'extra', 99) END AS s "
                "FROM VALUES (2), (3) AS v(id)"
            ).write.format("delta").mode("overwrite").option("replaceUsing", "k").option(
                "mergeSchema", "true"
            ).insertInto(ms_table)
            assert spark.sql(
                f"SELECT k, s IS NULL, s.a, CAST(s.t AS BIGINT), s.extra FROM {ms_table} ORDER BY k"  # noqa: S608
            ).collect() == [
                (1, False, 1, 1704067200, None),
                (2, False, 20, 1704067260, 99),
                (3, True, None, None, None),
            ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        spark.sql(f"DROP TABLE IF EXISTS {nn_table}")
        spark.sql(f"DROP TABLE IF EXISTS {ms_table}")


@pytest.mark.integration
@pytest.mark.parametrize("replace", ["using", "on"])
def test_delta_io_replace_matching_cross_engine(delta_jvm_spark, spark, tmp_path, replace):
    path = tmp_path / "mapped_replace"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    delta_jvm_spark.sql(
        f"CREATE TABLE {target} (p INT, k INT, v INT) USING DELTA PARTITIONED BY (p) "
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'name', 'delta.enableChangeDataFeed' = 'true')"
    )
    delta_jvm_spark.sql(f"INSERT INTO {target} VALUES (1, 1, 10), (1, 2, 11), (2, 1, 12)")  # noqa: S608
    before = _delta_commits(path)
    clause = "REPLACE USING (k)" if replace == "using" else "AS t REPLACE ON t.k <= src.k"
    spark.sql(
        f"INSERT INTO {target} {clause} SELECT * FROM VALUES (2, 1, 20), (2, 1, 21) AS src(p, k, v)"  # noqa: S608
    )
    with classic_spark_mode():
        assert delta_jvm_spark.read.format("delta").load(str(path)).orderBy("v").collect() == [
            (1, 2, 11),
            (2, 1, 20),
            (2, 1, 21),
        ]
        cdf = (
            delta_jvm_spark.read.format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", len(before))
            .load(str(path))
            .select("p", "k", "v", "_change_type")
            .orderBy("v")
            .collect()
        )
        assert cdf == [
            (1, 1, 10, "delete"),
            (2, 1, 12, "delete"),
            (2, 1, 20, "insert"),
            (2, 1, 21, "insert"),
        ]
        delta_jvm_spark.createDataFrame([(3, 3, 30)], "p INT, k INT, v INT").write.format("delta").mode("append").save(
            str(path)
        )
    assert spark.read.format("delta").load(str(path)).orderBy("v").collect() == [
        (1, 2, 11),
        (2, 1, 20),
        (2, 1, 21),
        (3, 3, 30),
    ]

    # Sail creates and replaces, Delta Spark reads and appends, then Sail reopens.
    sail_path = tmp_path / "sail_created_replace"
    spark.createDataFrame([(1, 10), (2, 20), (3, 30)], "k INT, v INT").write.format("delta").save(str(sail_path))
    incoming = spark.createDataFrame([(2, 200), (4, 400)], "k INT, v INT").alias("s")
    options = {"replaceUsing": "k"} if replace == "using" else {"replaceOn": "t.k = s.k", "targetAlias": "t"}
    incoming.write.format("delta").mode("overwrite").options(**options).save(str(sail_path))
    with classic_spark_mode():
        assert delta_jvm_spark.read.format("delta").load(str(sail_path)).orderBy("k").collect() == [
            (1, 10),
            (2, 200),
            (3, 30),
            (4, 400),
        ]
        delta_jvm_spark.createDataFrame([(5, 500)], "k INT, v INT").write.format("delta").mode("append").save(
            str(sail_path)
        )
    assert spark.read.format("delta").load(str(sail_path)).orderBy("k").collect() == [
        (1, 10),
        (2, 200),
        (3, 30),
        (4, 400),
        (5, 500),
    ]


def test_delta_io_overwrite_partitions_with_replace_where(spark, tmp_path):
    """Test Delta Lake overwrite with replaceWhere option."""
    delta_path = tmp_path / "delta_replace_where"
    delta_table_path = f"{delta_path}"

    data = [
        Row(id=1, category="A", value=10),
        Row(id=2, category="B", value=20),
        Row(id=3, category="A", value=30),
        Row(id=4, category="B", value=40),
    ]
    df = spark.createDataFrame(data)
    df.write.format("delta").mode("overwrite").save(str(delta_path))

    new_data = [
        Row(id=5, category="A", value=100),
        Row(id=6, category="A", value=200),
    ]
    new_df = spark.createDataFrame(new_data)
    new_df.write.format("delta").mode("overwrite").option("replaceWhere", "category = 'A'").save(str(delta_path))

    result_df = spark.read.format("delta").load(delta_table_path).sort("id")
    result = result_df.collect()

    assert {row.id for row in result} == {2, 4, 5, 6}
    assert {row.category for row in result if row.category == "A"} == {"A"}
    assert {row.value for row in result if row.category == "A"} == {100, 200}
    assert {row.value for row in result if row.category == "B"} == {20, 40}


@pytest.mark.parametrize("api", ["replace_where", "v2"])
@pytest.mark.parametrize("predicate", ["rand(0) > p", "p + rand(0) < 1.0 AND v >= 0"])
def test_delta_io_conditional_overwrite_rejects_nondeterministic_predicates(spark, tmp_path, api, predicate):
    delta_path = tmp_path / "nondeterministic_overwrite"
    table_name = "delta_nondeterministic_overwrite"
    data = [Row(p=0.5, v=value) for value in range(4)]
    frame = spark.createDataFrame(data)
    frame.coalesce(1).write.format("delta").partitionBy("p").save(str(delta_path))
    replacement = spark.createDataFrame([], frame.schema)
    try:
        if api == "v2":
            spark.sql(f"CREATE TABLE {table_name} USING DELTA LOCATION '{escape_sql_string_literal(str(delta_path))}'")
        files_before = {
            file.relative_to(delta_path): file.read_bytes() for file in delta_path.rglob("*") if file.is_file()
        }
        error_message = "Non-deterministic expressions are not allowed in OVERWRITE conditions"
        if api == "replace_where":
            with pytest.raises(AnalysisException, match=error_message):
                replacement.write.format("delta").mode("overwrite").option("replaceWhere", predicate).save(
                    str(delta_path)
                )
        else:
            with pytest.raises(AnalysisException, match=error_message):
                replacement.writeTo(table_name).overwrite(F.expr(predicate))
        assert spark.read.format("delta").load(str(delta_path)).select("p", "v").orderBy("v").collect() == data
        assert {
            file.relative_to(delta_path): file.read_bytes() for file in delta_path.rglob("*") if file.is_file()
        } == files_before
    finally:
        if api == "v2":
            spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("replace_where_check", ["false"], indirect=True)
@pytest.mark.usefixtures("replace_where_check")
def test_delta_io_overwrite_partitions_with_v2_api(spark, tmp_path):
    """Test Delta Lake overwrite with a condition using the V2 API."""
    delta_path = tmp_path / "delta_condition_v2"
    delta_table_path = f"{delta_path}"
    table_name = "delta_v2_overwrite_test"

    table_columns = "(id bigint, category string, value bigint)"

    data = [
        Row(id=1, category="A", value=10),
        Row(id=2, category="B", value=20),
        Row(id=3, category="A", value=30),
        Row(id=4, category="B", value=40),
    ]
    df = spark.createDataFrame(data)
    df.write.format("delta").mode("overwrite").save(str(delta_path))

    spark.sql(
        f"CREATE TABLE {table_name} {table_columns} USING DELTA LOCATION '{escape_sql_string_literal(delta_table_path)}'"
    )

    try:
        new_data = [
            Row(id=5, category="A", value=100),
            Row(id=6, category="A", value=200),
            Row(id=7, category="A", value=10),
            Row(id=8, category="B", value=999),
        ]
        new_df = spark.createDataFrame(new_data)

        condition = (F.col("category") == "A") & (F.col("value") < F.lit(50).cast("bigint"))
        new_df.writeTo(table_name).overwrite(condition)

        result_df = spark.read.format("delta").load(delta_table_path).sort("id")
        result = result_df.collect()

        assert {row.id for row in result} == {2, 4, 5, 6, 8, 7}
        assert {row.value for row in result if row.category == "A" and row.value < 50} == {10}
        assert {row.value for row in result if row.category == "A" and row.value >= 100} == {100, 200}
        assert {row.value for row in result if row.category == "B"} == {20, 40, 999}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("replace_where_check", ["false"], indirect=True)
@pytest.mark.usefixtures("replace_where_check")
def test_delta_io_overwrite_partitions_with_sql_condition(spark, tmp_path):
    """Test Delta Lake overwrite with a complex condition using SQL REPLACE WHERE."""
    delta_path = tmp_path / "delta_condition_sql"
    delta_table_path = f"{delta_path}"
    table_name = "delta_sql_overwrite_test"
    table_columns = "(id bigint, category string, value bigint)"

    data = [
        Row(id=1, category="A", value=10),
        Row(id=2, category="B", value=20),
        Row(id=3, category="A", value=30),
        Row(id=4, category="B", value=40),
    ]
    df = spark.createDataFrame(data)
    df.write.format("delta").mode("overwrite").save(str(delta_path))

    spark.sql(
        f"CREATE TABLE {table_name} {table_columns} USING DELTA LOCATION '{escape_sql_string_literal(delta_table_path)}'"
    )

    try:
        spark.sql(
            f"INSERT INTO TABLE {table_name} REPLACE WHERE category = 'A' AND value < CAST(50 AS BIGINT) SELECT * FROM VALUES (5, 'A', 100), (6, 'A', 200), (7, 'A', 10), (8, 'B', 999) AS tab(id, category, value)"  # noqa: S608
        )

        result_df = spark.read.format("delta").load(delta_table_path).sort("id")
        result = result_df.collect()

        assert {row.id for row in result} == {2, 4, 5, 6, 8, 7}
        assert {row.value for row in result if row.category == "A" and row.value < 50} == {10}
        assert {row.value for row in result if row.category == "A" and row.value >= 100} == {100, 200}
        assert {row.value for row in result if row.category == "B"} == {20, 40, 999}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_delta_io_all_data_types(spark, tmp_path):
    """Test Delta Lake support for different data types"""
    delta_path = tmp_path / "delta_table"
    delta_table_path = f"{delta_path}"
    complex_data = [
        Row(
            id=1,
            name="Alice",
            age=30,
            salary=50000.50,
            is_active=True,
            birth_date=date(1993, 5, 15),
            created_at=datetime(2025, 1, 1, 10, 30, 0, tzinfo=UTC),
            tags=["python", "spark"],
            metadata={"department": "engineering", "level": "senior"},
        ),
        Row(
            id=2,
            name="Bob",
            age=25,
            salary=45000.75,
            is_active=False,
            birth_date=date(1998, 8, 22),
            created_at=datetime(2025, 2, 1, 14, 45, 0, tzinfo=UTC),
            tags=["java", "scala"],
            metadata={"department": "product", "level": "junior"},
        ),
    ]

    df = spark.createDataFrame(complex_data)

    df.write.format("delta").mode("overwrite").save(str(delta_path))

    result_df = spark.read.format("delta").load(delta_table_path).sort("id")

    result_pandas = result_df.toPandas()

    assert len(result_pandas) == 2
    assert result_pandas["id"].tolist() == [1, 2]
    assert result_pandas["name"].tolist() == ["Alice", "Bob"]
    assert result_pandas["age"].tolist() == [30, 25]
    assert result_pandas["is_active"].tolist() == [True, False]


def test_delta_io_ignore_mode(spark, delta_test_data, tmp_path):
    """Test Delta Lake ignore mode (ignore if table exists)"""
    delta_path = tmp_path / "delta_table"
    delta_table_path = f"{delta_path}"

    # Create initial table
    df1 = spark.createDataFrame(delta_test_data)
    df1.write.format("delta").mode("overwrite").save(str(delta_path))

    # Read initial data
    initial_result = spark.read.format("delta").load(delta_table_path).sort("id")
    initial_data = initial_result.collect()
    assert len(initial_data) == 3
    commit_files_before = sorted((delta_path / "_delta_log").glob("*.json"))
    files_before = {path.relative_to(delta_path): path.read_bytes() for path in delta_path.rglob("*") if path.is_file()}

    # Try to write new data with ignore mode - should be ignored since table exists
    new_data = [
        Row(id=20, event="X", score=0.95),
        Row(id=21, event="Y", score=0.88),
    ]
    df2 = spark.createDataFrame(new_data)
    df2.write.format("delta").mode("ignore").partitionBy("missing").save(str(delta_path))
    # Ignoring an existing path must not execute the input, even via the path option.
    spark.range(1).selectExpr("raise_error('ignored input was executed') AS id").write.format("delta").mode(
        "ignore"
    ).option("path", str(delta_path)).save()
    assert {
        path.relative_to(delta_path): path.read_bytes() for path in delta_path.rglob("*") if path.is_file()
    } == files_before

    # Read data again - should be unchanged
    result_df = spark.read.format("delta").load(delta_table_path).sort("id")
    result_data = result_df.collect()
    commit_files_after = sorted((delta_path / "_delta_log").glob("*.json"))

    # Data should remain the same as initial data
    assert commit_files_after == commit_files_before
    assert len(result_data) == 3
    assert result_data[0].id == 10
    assert result_data[1].id == 11
    assert result_data[2].id == 12
    assert result_data[0].event == "A"
    assert result_data[1].event == "B"
    assert result_data[2].event == "A"


def test_delta_io_ignore_mode_new_table(spark, tmp_path):
    """Test Delta Lake ignore mode when table doesn't exist (should create table)"""
    delta_path = tmp_path / "delta_table_new"
    delta_table_path = f"{delta_path}"

    # Write data with ignore mode to non-existent table - should create table
    new_data = [
        Row(id=30, event="Z", score=0.92),
        Row(id=31, event="W", score=0.85),
    ]
    df = spark.createDataFrame(new_data)
    df.write.format("delta").mode("ignore").save(str(delta_path))

    # Read data - should contain the new data
    result_df = spark.read.format("delta").load(delta_table_path).sort("id")
    result_data = result_df.collect()

    assert len(result_data) == 2
    assert result_data[0].id == 30
    assert result_data[1].id == 31
    assert result_data[0].event == "Z"
    assert result_data[1].event == "W"
    assert result_data[0].score == 0.92
    assert result_data[1].score == 0.85


def test_delta_io_error_on_read_nonexistent_table(spark, tmp_path):
    """Test Delta Lake error handling"""
    delta_path = tmp_path / "delta_table"
    delta_table_path = f"{delta_path}"

    with pytest.raises(Exception, match=r".*"):
        spark.read.format("delta").load(delta_table_path).collect()

    # Create table and try again
    test_data = [Row(id=1, name="test")]
    df = spark.createDataFrame(test_data)
    df.write.format("delta").mode("overwrite").save(str(delta_path))

    result = spark.read.format("delta").load(delta_table_path).collect()
    assert result == [Row(id=1, name="test")]


# Reference behavior from Spark 4.3.0 with Delta Lake 4.5.0 (default SQL settings).
@pytest.mark.parametrize(
    ("key", "value", "error"),
    [
        ("delta.constraints.c", "missing > 0", "DELTA_INVALID_CHECK_CONSTRAINT_REFERENCES"),
        ("delta.constraints.c", "id + 1", "DELTA_NON_BOOLEAN_CHECK_CONSTRAINT"),
        ("delta.constraints.c", "max(id) > 0", "DELTA_AGGREGATE_IN_CHECK_CONSTRAINT"),
        ("delta.constraints.c", "rand() > 0", "DELTA_NON_DETERMINISTIC_EXPRESSION_IN_CHECK_CONSTRAINT"),
        ("delta.constraints.c", "id > (SELECT 1)", "DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT"),
        ("delta.constraints.c", "id BETWEEN 0 AND 10", "DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT"),
        ("delta.constraints.c", "array(struct(id)).id IS NOT NULL", "DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT"),
        ("delta.constraints.c", "current_user() IS NOT NULL", "DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT"),
        ("delta.constraints.c", "session_user IS NOT NULL", "DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT"),
        (
            "delta.constraints.c",
            "exists(array(id), x -> session_user IS NOT NULL)",
            "DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT",
        ),
        ("delta.constraints.c", "is_valid_utf8(cast(id as string))", "DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT"),
        ("delta.constraints.c", "user() IS NOT NULL", "DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT"),
        ("delta.constraints.c", "current_schema() IS NOT NULL", "DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT"),
        ("delta.constraints.c", "localtimestamp() IS NOT NULL", "DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT"),
        ("delta.constraints.c", "version() IS NOT NULL", "DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT"),
        ("delta.constraints.c", "current_catalog() IS NOT NULL", "DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT"),
        ("delta.constraints.c", "current_database() IS NOT NULL", "DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT"),
        ("delta.constraints.c", "current_timezone() IS NOT NULL", "DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT"),
        ("delta.inCommitTimestampEnablementVersion", "1", "DELTA_CANNOT_MODIFY_TABLE_PROPERTY"),
        ("DELTA.inCommitTimestampEnablementTIMESTAMP", "123", "DELTA_CANNOT_MODIFY_TABLE_PROPERTY"),
    ],
)
def test_delta_rejects_invalid_table_properties_before_create(spark, tmp_path, key, value, error):
    name = _table_name("invalid_property")
    path = tmp_path / "invalid"
    location = escape_sql_string_literal(str(path))
    try:
        with pytest.raises(Exception, match=error):
            spark.sql(
                f"CREATE TABLE {name} (id INT) USING delta LOCATION '{location}' TBLPROPERTIES ('{key}'='{value}')"
            ).collect()
        assert not spark.catalog.tableExists(name)
        assert not _tree(path)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def test_delta_check_validates_before_replace_or_add(spark, tmp_path):
    name = _table_name("check_validation")
    path = tmp_path / "checked"
    definition = f"TABLE {name} (id INT) USING delta LOCATION '{escape_sql_string_literal(str(path))}'"
    try:
        # A bound lambda parameter shadows the session function.
        check = "exists(array(id), session_user -> session_user > 0)"
        spark.sql(f"CREATE {definition} TBLPROPERTIES ('delta.constraints.c'='{check}')").collect()
        spark.sql(f"INSERT INTO {name} VALUES (1)").collect()  # noqa: S608
        before = _tree(path)
        with pytest.raises(Exception, match="DELTA_INVALID_CHECK_CONSTRAINT_REFERENCES"):
            spark.sql(f"CREATE OR REPLACE {definition} TBLPROPERTIES ('delta.constraints.c'='bad > 0')").collect()
        with pytest.raises(Exception, match="DELTA_NON_BOOLEAN_CHECK_CONSTRAINT"):
            spark.sql(f"CREATE OR REPLACE {definition} OPTIONS ('delta.constraints.c'='id + 1')").collect()
        with pytest.raises(Exception, match="DELTA_NON_DETERMINISTIC_EXPRESSION_IN_CHECK_CONSTRAINT"):
            spark.sql(f"ALTER TABLE {name} ADD CONSTRAINT random_check CHECK (rand() > 0)").collect()
        with pytest.raises(Exception, match="DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT"):
            spark.sql(f"ALTER TABLE {name} ADD CONSTRAINT bad_user CHECK (current_user IS NOT NULL)").collect()
        assert _tree(path) == before
        assert spark.table(name).collect() == [Row(id=1)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def test_delta_create_preserves_existing_field_order(spark, tmp_path):
    name = _table_name("field_order")
    path = tmp_path / "fields"
    location = escape_sql_string_literal(str(path))
    schema = "a INT, b INT, items ARRAY<STRUCT<x:INT, y:INT>>"
    spark.createDataFrame([(1, 2, [(3, 4)])], schema).write.format("delta").save(str(path))
    before = _tree(path)
    try:
        for reordered in (
            schema.replace("a INT, b INT", "b INT, a INT"),
            schema.replace("x:INT, y:INT", "y:INT, x:INT"),
        ):
            with pytest.raises(Exception, match="DELTA_CREATE_TABLE_SCHEME_MISMATCH"):
                spark.sql(f"CREATE TABLE {name} ({reordered}) USING delta LOCATION '{location}'").collect()
            assert not spark.catalog.tableExists(name)
            assert _tree(path) == before
        spark.sql(f"CREATE TABLE {name} ({schema}) USING delta LOCATION '{location}'").collect()
        assert spark.table(name).collect() == [Row(a=1, b=2, items=[Row(x=3, y=4)])]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def test_delta_replace_inherits_only_omitted_comments(spark, tmp_path):
    name = _table_name("inherited_comments")
    path = tmp_path / "comments"
    location = escape_sql_string_literal(str(path))
    try:
        spark.sql(
            f"CREATE TABLE {name} (id INT COMMENT 'identifier', value INT COMMENT 'before', "
            "items ARRAY<STRUCT<x:INT COMMENT 'nested'>>, old INT COMMENT 'gone') "
            f"USING delta COMMENT 'table comment' LOCATION '{location}'"
        ).collect()
        spark.sql(
            f"CREATE OR REPLACE TABLE {name} (value INT COMMENT 'after', ID BIGINT, "
            f"items ARRAY<STRUCT<x:INT>>, added INT) USING delta LOCATION '{location}'"
        ).collect()
        metadata = _effective(path, "metaData")
        assert metadata["description"] == "table comment"
        fields = json.loads(metadata["schemaString"])["fields"]
        assert [(f["name"], f["metadata"].get("comment")) for f in fields] == [
            ("value", "after"),
            ("ID", "identifier"),
            ("items", None),
            ("added", None),
        ]
        assert fields[2]["type"]["elementType"]["fields"][0]["metadata"]["comment"] == "nested"
        spark.sql(f"CREATE OR REPLACE TABLE {name} USING delta LOCATION '{location}' AS SELECT 2 AS ID").collect()
        metadata = _effective(path, "metaData")
        assert metadata["description"] == "table comment"
        assert json.loads(metadata["schemaString"])["fields"][0]["metadata"]["comment"] == "identifier"
        spark.sql(
            f"REPLACE TABLE {name} (ID INT) USING delta OPTIONS (overwriteSchema='true') LOCATION '{location}'"
        ).collect()
        metadata = _effective(path, "metaData")
        assert metadata["description"] == "table comment"
        assert "comment" not in json.loads(metadata["schemaString"])["fields"][0]["metadata"]
        spark.sql(f"REPLACE TABLE {name} (ID BIGINT COMMENT '') USING delta COMMENT '' LOCATION '{location}'").collect()
        metadata = _effective(path, "metaData")
        assert metadata["description"] == ""
        assert json.loads(metadata["schemaString"])["fields"][0]["metadata"]["comment"] == ""
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


@pytest.mark.parametrize("action", ["infer-schema", "if-not-exists", "conflict-explicit", "conflict-inferred"])
def test_delta_check_on_existing_table(spark, tmp_path, action):
    name = _table_name("checked")
    alias = _table_name("registered")
    path = tmp_path / "checked"
    source = f"USING delta LOCATION '{escape_sql_string_literal(str(path))}'"
    properties = "TBLPROPERTIES ('delta.constraints.positive'='id > 0')"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT) {source} {properties}").collect()
        spark.sql(f"INSERT INTO {name} VALUES (1)").collect()  # noqa: S608
        before = _tree(path)
        if action == "infer-schema":
            spark.sql(f"CREATE TABLE {alias} {source} {properties}").collect()
            assert spark.table(alias).collect() == [Row(id=1)]
        elif action == "if-not-exists":
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {name} (id INT) {source} TBLPROPERTIES ('delta.constraints.c'='bad > 0')"
            ).collect()
        else:
            columns = "(id INT)" if action == "conflict-explicit" else ""
            with pytest.raises(Exception, match="DELTA_CREATE_TABLE_WITH_DIFFERENT_PROPERTY"):
                spark.sql(
                    f"CREATE TABLE {alias} {columns} {source} TBLPROPERTIES ('delta.constraints.positive'='id < 1')"
                ).collect()
            assert not spark.catalog.tableExists(alias)
        assert _tree(path) == before
        assert spark.table(name).collect() == [Row(id=1)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {alias}").collect()
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


@pytest.mark.parametrize(
    "properties",
    ["'delta.constraints.positive'='id > 0'", "'delta.enableChangeDataFeed'='true'"],
    ids=["partial-checks", "different-cdf"],
)
def test_delta_path_create_or_replace_verifies_declared_properties(spark, tmp_path, properties):
    path = tmp_path / "properties"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    definition = f"CREATE OR REPLACE TABLE {table} (id INT) USING delta"
    spark.sql(
        f"{definition} TBLPROPERTIES ('delta.constraints.positive'='id > 0', 'delta.constraints.small'='id < 10')"
    ).collect()
    spark.sql(f"INSERT INTO {table} VALUES (1)").collect()  # noqa: S608
    before = _tree(path)
    with pytest.raises(Exception, match="DELTA_CREATE_TABLE_WITH_DIFFERENT_PROPERTY"):
        spark.sql(f"{definition} TBLPROPERTIES ({properties})").collect()
    assert _tree(path) == before
    assert spark.table(table).collect() == [Row(id=1)]


@pytest.mark.parametrize("by_path", [True, False])
def test_delta_create_or_replace_verifies_unregistered_location(spark, tmp_path, by_path):
    # Delta 4.5 CreateDeltaTableCommand verifies existing metadata before first registration.
    path = tmp_path / "unregistered"
    source = f"delta.`{escape_sql_identifier(str(path))}`"
    name = _table_name("first_registration")
    target = source if by_path else name
    location = "" if by_path else f" LOCATION '{escape_sql_string_literal(str(path))}'"
    definition = "(id INT, p INT) USING delta PARTITIONED BY (p)"
    try:
        spark.sql(f"CREATE OR REPLACE TABLE {source} {definition}").collect()
        spark.sql(f"INSERT INTO {source} VALUES (1,2),(3,4)").collect()  # noqa: S608
        before = _tree(path)
        for schema, error in (
            ("(p INT, id INT) USING delta PARTITIONED BY (p)", "DELTA_CREATE_TABLE_SCHEME_MISMATCH"),
            ("(id BIGINT, p INT) USING delta PARTITIONED BY (p)", "DELTA_CREATE_TABLE_SCHEME_MISMATCH"),
            ("(id INT, p INT) USING delta", "DELTA_CREATE_TABLE_WITH_DIFFERENT_PARTITIONING"),
        ):
            with pytest.raises(Exception, match=error):
                spark.sql(f"CREATE OR REPLACE TABLE {target} {schema}{location}").collect()
            assert not spark.catalog.tableExists(name)
            assert _tree(path) == before
        spark.sql(f"CREATE OR REPLACE TABLE {target} {definition}{location}").collect()
        assert _tree(path) == before
        assert spark.sql(f"SELECT * FROM {target} ORDER BY id").collect() == [Row(1, 2), Row(3, 4)]  # noqa: S608
        assert spark.sql(f"SHOW PARTITIONS {target}").schema["p"].nullable
        if by_path:
            spark.sql(f"CREATE OR REPLACE TABLE {target} USING delta AS SELECT 5 AS id, 6 AS p").collect()
            assert spark.sql(f"SELECT * FROM {target}").collect() == [Row(5, 6)]  # noqa: S608
            spark.sql(f"REPLACE TABLE {target} (id INT, p INT) USING delta").collect()
        else:
            spark.sql(f"CREATE OR REPLACE TABLE {target} {definition}{location}").collect()
        assert spark.sql(f"SELECT * FROM {target}").collect() == []  # noqa: S608
    finally:
        if not by_path:
            spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def test_delta_check_respects_temporal_functions_and_column_names(spark, tmp_path):
    name = _table_name("check_names")
    path = tmp_path / "check_names"
    try:
        spark.sql(
            f"CREATE TABLE {name} (`session_user` INT, version INT) USING delta "
            f"LOCATION '{escape_sql_string_literal(str(path))}' "
            "TBLPROPERTIES ('delta.constraints.c'='session_user < version AND current_date IS NOT NULL "
            "AND current_timestamp IS NOT NULL AND now() IS NOT NULL')"
        ).collect()
        spark.sql(f"INSERT INTO {name} VALUES (1,2)").collect()  # noqa: S608
        before = _tree(path)
        with pytest.raises(Exception, match="DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT"):
            spark.sql(f"ALTER TABLE {name} ADD CONSTRAINT nested CHECK (length(SeSsIoN_UsEr()) > 0)").collect()
        assert _tree(path) == before
        assert spark.table(name).collect() == [Row(1, 2)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def test_delta_registration_matches_complete_mapped_properties(spark, tmp_path):
    path = tmp_path / "mapped_properties"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    definition = f"CREATE OR REPLACE TABLE {table} (id INT) USING delta"
    properties = "'delta.columnMapping.mode'='name', 'delta.enableChangeDataFeed'='true', 'xk'='xv'"
    spark.sql(f"{definition} TBLPROPERTIES ({properties})").collect()
    before = _tree(path)
    for clause in ("", "OPTIONS ('mergeSchema'='true')", f"TBLPROPERTIES ({properties}, 'delta.minWriterVersion'='5')"):
        spark.sql(f"{definition} {clause}").collect()
        assert _tree(path) == before
    for clause in (
        "TBLPROPERTIES ('delta.minWriterVersion'='5')",
        "OPTIONS ('delta.enableChangeDataFeed'='true')",
        f"TBLPROPERTIES ({properties.replace('true', 'TRUE')})",
    ):
        with pytest.raises(Exception, match="DELTA_CREATE_TABLE_WITH_DIFFERENT_PROPERTY"):
            spark.sql(f"{definition} {clause}").collect()
        assert _tree(path) == before


def test_delta_registration_compares_cluster_columns_and_properties(spark, tmp_path):
    path = tmp_path / "mapped_cluster"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    definition = f"CREATE OR REPLACE TABLE {table} (id INT, v INT) USING delta"
    properties = "TBLPROPERTIES ('delta.columnMapping.mode'='name', 'xk'='xv')"
    spark.sql(f"{definition} CLUSTER BY (id) {properties}").collect()
    spark.sql(f"INSERT INTO {table} VALUES (1,2)").collect()  # noqa: S608
    before = _tree(path)
    for clause in ("", "CLUSTER BY (v)", properties):
        with pytest.raises(Exception, match="DELTA_CREATE_TABLE_WITH_DIFFERENT_CLUSTERING"):
            spark.sql(f"{definition} {clause}").collect()
    for cluster_clause in ("CLUSTER BY (id)", "CLUSTER BY (ID)"):
        with pytest.raises(Exception, match="DELTA_CREATE_TABLE_WITH_DIFFERENT_PROPERTY"):
            spark.sql(f"{definition} {cluster_clause}").collect()
        spark.sql(f"{definition} {cluster_clause} {properties}").collect()
        assert _tree(path) == before
    name = _table_name("mapped_cluster_reg")
    try:
        spark.sql(
            f"CREATE TABLE {name} USING delta CLUSTER BY (ID) "
            f"LOCATION '{escape_sql_string_literal(str(path))}' {properties}"
        ).collect()
        assert _tree(path) == before
        assert spark.table(name).collect() == [Row(1, 2)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()
    assert spark.table(table).collect() == [Row(1, 2)]
