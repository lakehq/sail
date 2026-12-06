# SPDX-License-Identifier: Apache-2.0

import datetime as dt
import sys

import pyarrow as pa
import pytest
from pyspark import Row
from pyspark.sql import functions as F  # noqa: N812

from pysail.testing.spark.session import spark_connect_server, spark_session_factory


@pytest.fixture(scope="module")
def struct_converter():
    with (
        spark_connect_server(envs={"SAIL_MODE": "local"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        identity = F.udf(lambda value: value, "long", useArrow=False)
        assert spark.range(1).select(identity("id").alias("value")).collect() == [Row(value=0)]
        yield sys.modules["utils.spark"].StructConverter


def test_struct_input_preserves_duplicate_fields_and_parent_nulls(struct_converter):
    timestamp = dt.datetime(2024, 1, 15, 10, 30, tzinfo=dt.timezone.utc)
    date = timestamp.date()
    array = pa.StructArray.from_arrays(
        [pa.array([timestamp, timestamp, None], type=pa.timestamp("us", tz="UTC")), pa.array([date, date, None])],
        names=["value", "value"],
        mask=pa.array([False, True, False]),
    )
    result = struct_converter(array.type).to_pyspark(array)
    assert result == [Row("value", "value")(timestamp, date), None, Row("value", "value")(None, None)]
    assert result[0].value == timestamp
    assert result[0][1] == date


def test_struct_input_preserves_empty_rows(struct_converter):
    array = pa.array([{}, None, {}], type=pa.struct([])).slice(1)
    assert struct_converter(array.type).to_pyspark(array) == [None, Row()()]


@pytest.mark.parametrize(
    ("expression", "shape"),
    [
        ("named_struct('value', value)", "struct"),
        ("named_struct('value', array(value, NULL))", "struct-array"),
        ("array(named_struct('value', value))", "array-struct"),
    ],
)
@pytest.mark.parametrize(
    ("sql_type", "value_type"),
    [("timestamp", dt.datetime), ("timestamp_ntz", dt.datetime), ("date", dt.date)],
)
def test_row_udf_accepts_temporal_struct_fields(spark, expression, shape, sql_type, value_type):
    source = spark.sql(f"SELECT CAST('2024-01-15' AS {sql_type}) AS value")

    def has_expected_type(value):
        if shape == "array-struct":
            value = value[0]
        assert isinstance(value, Row)
        value = value.value
        if shape == "struct-array":
            assert value[1] is None
            value = value[0]
        return type(value) is value_type

    check = F.udf(has_expected_type, "boolean", useArrow=False)
    assert source.select(check(F.expr(expression)).alias("valid")).collect() == [Row(valid=True)]
