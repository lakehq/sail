# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import io
import json
import time
from contextlib import redirect_stdout
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlparse
from urllib.request import url2pathname

import pyarrow as pa
import pytest
from jinja2 import Template
from pyspark.sql import functions as F  # noqa: N812
from pytest_bdd import given, parsers, then, when

try:
    from pyspark.sql.types import VariantVal
except ImportError:
    VariantVal = None

from pysail.testing.spark.utils.sql import escape_sql_string_literal, parse_show_string


@pytest.fixture
def variables():
    """Per-scenario variables used by `.feature` templates."""
    return {}


@given(parsers.parse("variable {name} for JSON value {definition}"), target_fixture="variables")
def variable_for_json_value(name, definition, variables):
    """Defines a variable with a JSON value."""
    variables[name] = json.loads(definition)
    return variables


class PathWrapper:
    """A wrapper around a path with additional methods for rendering in templates."""

    def __init__(self, path):
        self.path = path

    @property
    def string(self):
        """The string representation of the path."""
        return str(self.path)

    @property
    def sql(self):
        """The corresponding SQL string literal for the path."""
        return f"'{escape_sql_string_literal(str(self.path))}'"

    @property
    def uri(self):
        """The file URI representation of the path."""
        return f"'{self.path.absolute().as_uri()}'"

    @property
    def file_uri(self):
        """The unquoted file URI representation of the path."""
        return self.path.absolute().as_uri()


@given(parsers.parse("variable {name} for temporary directory {directory}"), target_fixture="variables")
def variable_for_temporary_directory(name, directory, tmp_path, variables):
    """Defines a variable for a temporary directory with the given name.

    This step does not create the directory, it only stores its absolute path.
    """
    variables[name] = PathWrapper(tmp_path / directory)
    return variables


@given(parsers.parse("variable {name} for location of table {table}"), target_fixture="variables")
def variable_for_table_location(name: str, table: str, spark, variables: dict) -> dict:
    """Defines a variable for the directory of a table, taken from `DESCRIBE EXTENDED`.

    A `file:` URI is percent-decoded, as Sail does when it reads and writes the table;
    a bare path is used as is.
    """
    rows = spark.sql(f"DESCRIBE EXTENDED {table}").collect()
    location = next(r.data_type for r in rows if r.col_name == "Location")
    if location[:5].lower() == "file:":
        uri = urlparse(location)
        location = url2pathname(f"//{uri.netloc}{uri.path}" if uri.netloc and uri.netloc != "localhost" else uri.path)
    variables[name] = PathWrapper(Path(location))
    return variables


@given(parsers.parse("variable {name} for subdirectory {subdir} of {location_var}"), target_fixture="variables")
def variable_for_subdirectory(name: str, subdir: str, location_var: str, variables: dict) -> dict:
    """Defines a variable pointing to a subdirectory of a location."""
    location = variables.get(location_var)
    assert location is not None, f"Variable {location_var!r} not found"
    variables[name] = PathWrapper(Path(location.path) / subdir)
    return variables


@given(parsers.parse("variable {name} for delta log of {location_var}"), target_fixture="variables")
def variable_for_delta_log(name: str, location_var: str, variables: dict) -> dict:
    """Defines a variable pointing to the _delta_log subdirectory of a Delta table location."""
    location = variables.get(location_var)
    assert location is not None, f"Variable {location_var!r} not found"
    variables[name] = PathWrapper(Path(location.path) / "_delta_log")
    return variables


@given(parsers.parse("config {key} = {value}"))
def spark_config_override(key, value, spark, variables):
    """Sets a Spark configuration value. Restores the original value or unsets the value after the scenario."""
    rendered_value = Template(value).render(**variables)
    try:
        old_value = spark.conf.get(key)
    except Exception:  # noqa: BLE001
        old_value = None
    spark.conf.set(key, rendered_value)
    yield
    if old_value is None:
        spark.conf.unset(key)
    else:
        spark.conf.set(key, old_value)


@given(parsers.re("statement(?P<template>( template)?)"))
def statement(template, docstring, spark, variables):
    """Executes a SQL statement that is expected to succeed."""
    s = Template(docstring).render(**variables) if template else docstring
    spark.sql(s)


@given(parsers.parse("sample with replacement fraction {fraction} seed {seed} as temporary view {view}"))
def sample_with_replacement_as_temporary_view(fraction, seed, view, spark):
    """Create a seeded replacement sample for parity scenarios."""
    sampled = spark.range(10, numPartitions=1).sample(True, float(fraction), int(seed))
    sampled.createOrReplaceTempView(view)


@given(parsers.parse("scalar Python UDF {name} returns {value:d}"))
def scalar_python_udf(name, value, spark):
    """Register a scalar Python UDF that ignores its argument."""
    spark.udf.register(name, lambda _value: value, "long")


@given(parsers.parse("scalar Python UDF {name} raises {message}"))
def failing_scalar_python_udf(name, message, spark):
    """Register a scalar Python UDF that always raises an error."""

    def fail(_value):
        raise RuntimeError(message)

    spark.udf.register(name, fail, "string")


@given(parsers.re(r"statement(?P<template>( template)?) with error (?P<error>.*)"))
def statement_with_error(template, error, docstring, spark, variables):
    """Executes a SQL statement that is expected to fail with an error."""
    s = Template(docstring).render(**variables) if template else docstring
    with pytest.raises(Exception, match=error):
        spark.sql(s)


@given(parsers.re("final statement(?P<template>( template)?)"))
def final_statement(template, docstring, spark, variables):
    """Executes a SQL statement at the end of a scenario."""
    s = Template(docstring).render(**variables) if template else docstring
    yield
    spark.sql(s)


@given(parsers.parse("sleep for {seconds:d} seconds"))
def sleep_for_seconds(seconds: int) -> None:
    time.sleep(seconds)


@when(parsers.re("query(?P<template>( template)?)"), target_fixture="query")
def query(template, docstring, variables):
    """Defines a SQL query (not executed here)."""
    return Template(docstring).render(**variables) if template else docstring


@then("query schema")
def query_schema(docstring, query, spark):
    """Analyze the SQL query and compare schema with expected schema tree string."""
    df = spark.sql(query)
    assert_schema_tree(df, docstring)


@then("query column types")
def query_column_types(datatable, query, spark):
    """Compare ordered column names and types, without nullability or metadata."""
    header, *columns = datatable
    assert header == ["column", "type"]
    assert [list(column) for column in spark.sql(query).dtypes] == columns


@when(parsers.parse("dataframe for {case}"), target_fixture="dataframe")
def dataframe_for(case, spark):
    """Builds a DataFrame for a named BDD case."""

    def cast_input():
        return spark.range(1).select(F.col("id").cast("int").alias("k"))

    cases = {
        "cast of a column": lambda: cast_input().select(F.col("k").cast("bigint")),
        "chained casts of a column": lambda: cast_input().select(F.col("k").cast("bigint").cast("string")),
        "cast of a column in arithmetic": lambda: cast_input().select(F.col("k").cast("bigint") + 1),
        "chained casts of a column from a string expression": lambda: cast_input().selectExpr(
            "CAST(CAST(k AS BIGINT) AS STRING)"
        ),
        "group by a cast of a column": lambda: cast_input().groupBy(F.col("k").cast("bigint")).count(),
        "group by chained casts of a column": lambda: cast_input()
        .groupBy(F.col("k").cast("bigint").cast("string"))
        .count(),
        "rollup by a cast of a column": lambda: cast_input().rollup(F.col("k").cast("bigint")).count(),
        "pivot grouped by a cast of a column": lambda: cast_input()
        .groupBy(F.col("k").cast("bigint"))
        .pivot("k", [0])
        .count(),
        "aggregate a cast of a column": lambda: cast_input().groupBy("k").agg(F.col("k").cast("bigint")),
        "aggregate a cast of an aggregate": lambda: cast_input().groupBy("k").agg(F.max("k").cast("string")),
        "null literal": lambda: spark.range(1).select(F.lit(None).alias("result")),
        "null literal alias projection": lambda: (
            spark.range(1).select(F.lit(None).alias("value")).select(F.col("value").alias("result"))
        ),
        "null literal with column": lambda: spark.range(1).withColumn("result", F.lit(None)).select("result"),
        "to_timestamp null literal": lambda: spark.range(1).select(F.to_timestamp(F.lit(None)).alias("result")),
        "to_timestamp null literal with format": lambda: spark.range(1).select(
            F.to_timestamp(F.lit(None), "yyyy-MM-dd").alias("result")
        ),
        "try_to_timestamp null literal with format": lambda: spark.range(1).select(
            F.try_to_timestamp(F.lit(None), F.lit("yyyy-MM-dd")).alias("result")
        ),
        "try_to_timestamp value with null format": lambda: spark.range(1).select(
            F.try_to_timestamp(F.lit("2024-01-02"), F.lit(None)).alias("result")
        ),
        "to_timestamp_ltz null literal with format": lambda: spark.range(1).select(
            F.to_timestamp_ltz(F.lit(None), F.lit("yyyy-MM-dd")).alias("result")
        ),
        "to_timestamp_ltz value with null format": lambda: spark.range(1).select(
            F.to_timestamp_ltz(F.lit("2024-01-02"), F.lit(None)).alias("result")
        ),
        "to_timestamp_ntz null literal with format": lambda: spark.range(1).select(
            F.to_timestamp_ntz(F.lit(None), F.lit("yyyy-MM-dd")).alias("result")
        ),
        "to_timestamp_ntz value with null format": lambda: spark.range(1).select(
            F.to_timestamp_ntz(F.lit("2024-01-02"), F.lit(None)).alias("result")
        ),
        "cast of a double to decimal to string": lambda: (
            spark.range(1).select(F.lit(0.145).alias("d")).select(F.col("d").cast("decimal(10,2)").cast("string"))
        ),
        "empty columns": lambda: spark.range(2).select(),
    }
    try:
        return cases[case]()
    except KeyError:
        pytest.fail(f"Unknown DataFrame case: {case}")


@when(
    parsers.parse("dataframe sample without replacement with bounds {lower_bound} and {upper_bound}"),
    target_fixture="dataframe",
)
def dataframe_sample_without_replacement_with_bounds(lower_bound, upper_bound, spark):
    """Build a Spark Connect sample plan with independently controlled bounds."""
    dataframe = spark.range(10, numPartitions=1).sample(False, 0.0, 1)
    dataframe._plan.lower_bound = float(lower_bound)  # noqa: SLF001
    dataframe._plan.upper_bound = float(upper_bound)  # noqa: SLF001
    return dataframe


def _sample_input(case, spark):
    cases = {
        "failing projection": lambda: spark.range(1, numPartitions=1).selectExpr(
            "raise_error('projection-error') AS result"
        ),
        "failing filter": lambda: spark.range(1, numPartitions=1).filter("raise_error('filter-error') IS NULL"),
        "unresolved projection": lambda: spark.range(1, numPartitions=1).select("missing"),
        "zero-step range": lambda: spark.range(0, 1, 0, numPartitions=1),
    }
    try:
        return cases[case]()
    except KeyError:
        pytest.fail(f"Unknown sample input: {case}")


@when(
    parsers.parse("dataframe replacement sample fraction {fraction} over {case}"),
    target_fixture="dataframe",
)
def dataframe_replacement_sample(fraction, case, spark):
    """Build a replacement sample over a named input plan."""
    return _sample_input(case, spark).sample(True, float(fraction), 1)


@when(
    parsers.parse("dataframe sample fraction {fraction} over {case}"),
    target_fixture="dataframe",
)
def dataframe_sample(fraction, case, spark):
    """Build a sample without replacement over a named input plan."""
    return _sample_input(case, spark).sample(False, float(fraction), 1)


@then("dataframe schema")
def dataframe_schema(docstring, dataframe):
    """Compare a DataFrame schema with expected schema tree string."""
    assert_schema_tree(dataframe, docstring)


@then(parsers.parse("dataframe error {error}"))
def dataframe_error(error, dataframe):
    """Collect the DataFrame and expect it to fail with an error."""
    with pytest.raises(Exception, match=error):
        _ = dataframe.collect()


@then("dataframe is empty")
def dataframe_is_empty(dataframe):
    """Collect the DataFrame and verify that it has no rows."""
    assert dataframe.collect() == []


def _is_variant_arrow_type(arrow_type: pa.DataType) -> bool:
    return (
        pa.types.is_struct(arrow_type)
        and any(
            field.name == "metadata" and field.metadata is not None and field.metadata.get(b"variant") == b"true"
            for field in arrow_type
        )
        and any(field.name == "value" for field in arrow_type)
    )


def _format_arrow_type(arrow_type: pa.DataType) -> str:
    if _is_variant_arrow_type(arrow_type):
        return f"{arrow_type} [variant]"
    return str(arrow_type)


def _format_arrow_value(value, arrow_type: pa.DataType | None = None) -> str:
    if value is None:
        return "NULL"
    if arrow_type is not None and _is_variant_arrow_type(arrow_type):
        assert VariantVal is not None, "VariantVal is required to format Arrow Variant values"
        return VariantVal(value["value"], value["metadata"]).toJson()
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, bytes):
        return f"0x{value.hex()}"
    if isinstance(value, list):
        if arrow_type is not None and (pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type)):
            return "[" + ", ".join(_format_arrow_value(v, arrow_type.value_type) for v in value) + "]"
        if arrow_type is not None and pa.types.is_map(arrow_type):
            return (
                "["
                + ", ".join(
                    f"({_format_arrow_value(k, arrow_type.key_type)}, {_format_arrow_value(v, arrow_type.item_type)})"
                    for k, v in value
                )
                + "]"
            )
        return "[" + ", ".join(_format_arrow_value(v) for v in value) + "]"
    if isinstance(value, tuple):
        return "(" + ", ".join(_format_arrow_value(v) for v in value) + ")"
    if isinstance(value, dict):
        if arrow_type is not None and pa.types.is_struct(arrow_type):
            return (
                "{"
                + ", ".join(f"{k}: {_format_arrow_value(v, arrow_type.field(k).type)}" for k, v in value.items())
                + "}"
            )
        return "{" + ", ".join(f"{k}: {_format_arrow_value(v)}" for k, v in value.items()) + "}"
    return str(value)


def _assert_arrow_column_types(table, datatable) -> None:
    assert isinstance(table, pa.Table)
    header, *columns = datatable
    assert header == ["column", "type"]
    actual = [[field.name, _format_arrow_type(field.type)] for field in table.schema]
    assert actual == columns


def _assert_arrow_result(table, datatable, *, ordered: bool) -> None:
    assert isinstance(table, pa.Table)
    expected_header, *expected_rows = datatable
    assert expected_header == table.column_names
    columns = [table.column(i).to_pylist() for i in range(table.num_columns)]
    field_types = [field.type for field in table.schema]
    actual = [
        [_format_arrow_value(value, field_type) for value, field_type in zip(row, field_types, strict=True)]
        for row in zip(*columns, strict=True)
    ]
    if ordered:
        assert actual == expected_rows
    else:
        assert sorted(actual) == sorted(expected_rows)


@then("dataframe arrow column types")
def dataframe_arrow_column_types(datatable, dataframe):
    """Convert the DataFrame with toArrow() and compare ordered column names and Arrow types."""
    _assert_arrow_column_types(dataframe.toArrow(), datatable)


@then(parsers.re("dataframe arrow result(?P<ordered>( ordered)?)"))
def dataframe_arrow_result(datatable, ordered, dataframe):
    """Convert the DataFrame with toArrow() and compare result rows with expected data table."""
    _assert_arrow_result(dataframe.toArrow(), datatable, ordered=bool(ordered))


@then("dataframe arrow is empty")
def dataframe_arrow_is_empty(dataframe):
    """Convert the DataFrame with toArrow() and require zero columns and zero rows."""
    table = dataframe.toArrow()
    assert isinstance(table, pa.Table)
    assert table.num_columns == 0
    assert table.num_rows == 0


@then("query arrow column types")
def query_arrow_column_types(datatable, query, spark):
    """Execute the SQL query with toArrow() and compare ordered column names and Arrow types."""
    _assert_arrow_column_types(spark.sql(query).toArrow(), datatable)


@then(parsers.re("query arrow result(?P<ordered>( ordered)?)"))
def query_arrow_result(datatable, ordered, query, spark):
    """Execute the SQL query with toArrow() and compare result rows with expected data table."""
    _assert_arrow_result(spark.sql(query).toArrow(), datatable, ordered=bool(ordered))


@then(parsers.parse("query arrow error {error}"))
def query_arrow_error(error, query, spark):
    """Execute the SQL query with toArrow() and expect it to fail with an error (regex match)."""
    with pytest.raises(Exception, match=error):
        _ = spark.sql(query).toArrow()


def assert_schema_tree(df, docstring):
    """Compare a DataFrame schema with expected schema tree string."""
    if hasattr(df.schema, "treeString"):
        actual = df.schema.treeString()
    else:
        # PySpark < 4.x has no StructType.treeString(); capture printSchema() output instead.
        buf = io.StringIO()
        with redirect_stdout(buf):
            df.printSchema()
        actual = buf.getvalue()
    assert docstring.strip() == actual.strip()


@then("query result is empty")
def query_result_is_empty(query, spark):
    """Execute once and require an empty command schema and zero result rows."""
    df = spark.sql(query)
    assert df.schema.fields == []
    assert df.collect() == []


@then(parsers.re("query result(?P<ordered>( ordered)?)"))
def query_result(datatable, ordered, query, spark):
    """Execute the SQL query and compare result with expected data table."""
    header, *rows = datatable
    df = spark.sql(query)
    [h, *r] = parse_show_string(df._show_string(n=0x7FFFFFFF, truncate=False))  # noqa: SLF001
    assert header == h
    if ordered:
        assert rows == r
    else:
        assert sorted(rows) == sorted(r)


def _format_collected_value(value) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return str(value).lower()
    return str(value)


@then(parsers.re("query result collected(?P<ordered>( ordered)?)"))
def query_result_collected(datatable, ordered, query, spark):
    """Execute the SQL query with collect() and compare result with expected data table."""
    expected_header, *expected_rows = datatable
    df = spark.sql(query)
    actual = [[_format_collected_value(value) for value in row] for row in df.collect()]
    assert expected_header == df.schema.names
    if ordered:
        assert expected_rows == actual
    else:
        assert sorted(expected_rows) == sorted(actual)


@then(parsers.parse("query error {error}"))
def query_error(error, query, spark):
    """Executes the SQL query and expects it to fail with an error (regex match)."""
    with pytest.raises(Exception, match=error):
        _ = spark.sql(query).collect()


@then(parsers.parse('query result has row where "{match_column}" is "{match_value}"'))
def query_result_has_row(match_column: str, match_value: str, query: str, spark) -> None:
    rows = spark.sql(query).collect()
    assert any(str(row[match_column]) == match_value for row in rows)


@then(parsers.parse('query result does not have row where "{match_column}" is "{match_value}"'))
def query_result_does_not_have_row(match_column: str, match_value: str, query: str, spark) -> None:
    rows = spark.sql(query).collect()
    assert all(str(row[match_column]) != match_value for row in rows)


@then(
    parsers.parse(
        'query result row where "{match_column}" is "{match_value}" has "{value_column}" containing "{substring}"'
    )
)
def query_result_row_value_contains(
    match_column: str,
    match_value: str,
    value_column: str,
    substring: str,
    query: str,
    spark,
) -> None:
    rows = spark.sql(query).collect()
    matches = [row for row in rows if str(row[match_column]) == match_value]
    assert matches
    assert substring in str(matches[0][value_column])


@then(
    parsers.re(
        r'query result row where "(?P<match_column>[^"]+)" is "(?P<match_value>[^"]+)" has "(?P<value_column>[^"]+)" equal to "(?P<expected>[^"]*)"'
    )
)
def query_result_row_value_equals(
    match_column: str,
    match_value: str,
    value_column: str,
    expected: str,
    query: str,
    spark,
) -> None:
    rows = spark.sql(query).collect()
    matches = [row for row in rows if str(row[match_column]) == match_value]
    assert matches
    assert str(matches[0][value_column]) == expected
