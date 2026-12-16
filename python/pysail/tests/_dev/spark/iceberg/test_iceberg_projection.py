# SPDX-License-Identifier: Apache-2.0

import re

import pyarrow as pa
import pytest
from pyiceberg.schema import Schema
from pyiceberg.types import IntegerType, NestedField, StringType, StructType

from pysail.tests._dev.spark.iceberg.utils import create_sql_catalog


def test_column_projection_subset_and_order(spark, tmp_path):
    catalog = create_sql_catalog(tmp_path)
    identifier = "default.test_projection_subset"
    schema = Schema(
        NestedField(1, "a", IntegerType(), required=False),
        NestedField(2, "b", StringType(), required=False),
        NestedField(3, "c", IntegerType(), required=False),
    )
    table = catalog.create_table(identifier=identifier, schema=schema)
    try:
        table.append(
            pa.table(
                {
                    "a": pa.array([1, 2], type=pa.int32()),
                    "b": pa.array(["x", "y"], type=pa.string()),
                    "c": pa.array([3, 4], type=pa.int32()),
                }
            )
        )
        path = table.location()

        df = spark.read.format("iceberg").load(path).select("c", "a")
        rows = sorted([(r[0], r[1]) for r in df.collect()])
        assert rows == [(3, 1), (4, 2)]
    finally:
        catalog.drop_table(identifier)


def test_nested_struct_projection_and_nulls(spark, tmp_path):
    catalog = create_sql_catalog(tmp_path)
    identifier = "default.test_projection_nested"
    inner = StructType(
        NestedField(10, "x", IntegerType(), required=False), NestedField(11, "y", StringType(), required=False)
    )
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=False),
        NestedField(2, "s", inner, required=False),
    )
    table = catalog.create_table(identifier=identifier, schema=schema)
    try:
        struct_type = pa.struct([("x", pa.int32()), ("y", pa.string())])
        t1 = pa.Table.from_arrays(
            [
                pa.array([1], type=pa.int32()),
                pa.array([None], type=struct_type),
            ],
            names=["id", "s"],
        )
        t2 = pa.Table.from_arrays(
            [
                pa.array([2], type=pa.int32()),
                pa.array([{"x": 7, "y": "z"}], type=struct_type),
            ],
            names=["id", "s"],
        )
        table.append(t1)
        table.append(t2)
        path = table.location()

        df = spark.read.format("iceberg").load(path).select("id", "s.x")
        result = sorted([(r[0], r[1]) for r in df.collect()])
        assert result == [(1, None), (2, 7)]
    finally:
        catalog.drop_table(identifier)


def _scan_projections(spark, query):
    plan = spark.sql(f"EXPLAIN {query}").collect()[0][0]
    return [line.split("projection=[", 1)[1].split("]", 1)[0] for line in plan.splitlines() if "DataSourceExec" in line]


@pytest.mark.parametrize("partitioned", [False, True], ids=["unpartitioned", "partitioned"])
@pytest.mark.parametrize(
    ("query", "expected"),
    [
        (
            "SELECT id, s.a, s.inner.x, dt FROM t",
            [(1, None, None, "d1"), (2, None, None, "d1"), (3, 3, 30, "d2"), (4, 4, None, "d2")],
        ),
        ("SELECT id, s.a FROM t WHERE id > 1", [(2, None), (3, 3), (4, 4)]),
        ("SELECT id, s.inner.x FROM t WHERE s.a > 3", [(4, None)]),
    ],
)
def test_struct_field_access_reads_only_the_leaf(spark, tmp_path, partitioned, query, expected):
    path = tmp_path / "struct_fields"
    writer = (
        spark.createDataFrame(
            [(1, "d1", None), (2, "d1", (None, "b2", None)), (3, "d2", (3, "b3", (30,))), (4, "d2", (4, "b4", None))],
            "id INT, dt STRING, s STRUCT<a: INT, b: STRING, inner: STRUCT<x: INT>>",
        )
        .coalesce(1)
        .write.format("iceberg")
    )
    if partitioned:
        writer = writer.partitionBy("dt")
    writer.save(path.as_uri())
    spark.read.format("iceberg").load(path.as_uri()).createOrReplaceTempView("t")

    assert sorted(tuple(row) for row in spark.sql(query).collect()) == expected
    # Partition columns turn the scan into a union of scans, and the filter stays above
    # the scan. Neither may keep the scan from decoding only the accessed leaves.
    projections = _scan_projections(spark, query)
    assert projections
    for projection in projections:
        assert "get_field(s@" in projection, projections
        assert not re.search(r"(^|, )s(@\d+)?( as [^,]+)?(, |$)", projection), projections
