# SPDX-License-Identifier: Apache-2.0

"""Tests for the null ordering of tables declared with `SORTED BY`."""

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pysail.testing.spark.utils.common import is_jvm_spark

VALUES = list(range(1000))
NULLS = [None] * 3


@pytest.fixture(
    params=[
        # Spark sorts nulls first in ascending order and last in descending order.
        ("ASC", NULLS + VALUES),
        ("DESC", VALUES[::-1] + NULLS),
    ],
    ids=["ascending", "descending"],
)
def sorted_table(spark, tmp_path, request):
    direction, rows = request.param
    pq.write_table(pa.table({"id": pa.array(rows, pa.int64())}), tmp_path / "part-0.parquet")
    name = f"sorted_null_order_{direction.lower()}"
    spark.sql(f"DROP TABLE IF EXISTS {name}")
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT) USING parquet "
        f"CLUSTERED BY (id) SORTED BY (id {direction}) INTO 1 BUCKETS "
        f"LOCATION '{tmp_path.as_uri()}'"
    )
    try:
        yield name, direction, rows
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("direction", ["ASC", "DESC"])
@pytest.mark.parametrize("null_order", ["FIRST", "LAST"])
def test_order_by_sorted_table_respects_null_order(spark, sorted_table, direction, null_order):
    name, _, _ = sorted_table
    ordered = sorted(VALUES, reverse=direction == "DESC")
    expected = NULLS + ordered if null_order == "FIRST" else ordered + NULLS
    rows = spark.sql(f"SELECT id FROM {name} ORDER BY id {direction} NULLS {null_order}").collect()  # noqa: S608
    assert [row.id for row in rows] == expected


@pytest.mark.skipif(is_jvm_spark(), reason="the physical plan is specific to Sail")
def test_order_by_declared_order_needs_no_sort(spark, sorted_table):
    name, direction, _ = sorted_table
    plan = spark.sql(f"EXPLAIN SELECT id FROM {name} ORDER BY id {direction}").collect()[0][0]  # noqa: S608
    assert "SortExec" not in plan
