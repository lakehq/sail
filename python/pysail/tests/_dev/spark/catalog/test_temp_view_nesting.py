# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

"""Temporary views over other temporary views keep the definitions that they were created with,
however deep the views are nested, and even when the views read their own names."""

from __future__ import annotations

import uuid

import pytest

from pysail.testing.spark.utils.common import is_jvm_spark
from pysail.tests._dev.spark.catalog.temp_view_utils import LAKE_FORMATS, rows

pytestmark = pytest.mark.skipif(is_jvm_spark(), reason="Sail only: Spark rejects views that read their own names")


@pytest.fixture
def names(spark):
    """Returns new names of views, which are dropped after the test."""
    created = []

    def new(prefix="v"):
        created.append(f"{prefix}_{uuid.uuid4().hex}")
        return created[-1]

    yield new
    for name in created:
        spark.sql(f"DROP VIEW IF EXISTS {name}")


@pytest.mark.parametrize("depth", [101, pytest.param(300, marks=pytest.mark.suite(name="slow"))])
def test_chain_of_views(spark, names, depth):
    views = [names()]
    spark.sql(f"CREATE TEMPORARY VIEW {views[0]} AS SELECT 0L AS id")
    for _ in range(depth):
        views.append(names())
        spark.sql(f"CREATE TEMPORARY VIEW {views[-1]} AS SELECT id + 1 AS id FROM {views[-2]}")
    assert rows(spark, f"SELECT * FROM {views[-1]}") == [(depth,)]


def replace_with_query_over_itself(spark, kind, view):
    if kind == "sv":
        spark.sql(f"CREATE OR REPLACE TEMPORARY VIEW {view} AS SELECT id + 1 AS id FROM {view}")
    else:
        spark.table(view).selectExpr("id + 1 AS id").createOrReplaceTempView(view)


@pytest.mark.parametrize("count", [5, pytest.param(150, marks=pytest.mark.suite(name="slow"))])
@pytest.mark.parametrize("kind", ["sv", "dv"])
def test_view_replaced_many_times_by_a_query_over_itself(spark, names, kind, count):
    view = names()
    spark.sql(f"CREATE TEMPORARY VIEW {view} AS SELECT 0L AS id")
    for _ in range(count):
        replace_with_query_over_itself(spark, kind, view)
    assert rows(spark, f"SELECT * FROM {view}") == [(count,)]


@pytest.mark.parametrize(
    ("count", "step"),
    [(6, 2), pytest.param(150, 50, marks=pytest.mark.suite(name="slow"))],
)
@pytest.mark.parametrize("fmt", LAKE_FORMATS)
@pytest.mark.parametrize("kind", ["sv", "dv"])
def test_view_replaced_many_times_by_a_query_over_itself_reads_the_current_rows(
    spark, tables, names, kind, fmt, count, step
):
    table = tables(fmt)
    values = [0]
    table.insert("(0)")
    view = names()
    spark.sql(f"CREATE TEMPORARY VIEW {view} AS SELECT * FROM {table.name}")
    for i in range(1, count + 1):
        replace_with_query_over_itself(spark, kind, view)
        if i % step == 0:
            # Each definition of the view reads the rows committed after it was replaced.
            values.append(1000 * i)
            table.insert(f"({values[-1]})")
            assert rows(spark, f"SELECT * FROM {view}") == [(x + i,) for x in values]


@pytest.mark.parametrize("count", [6, pytest.param(150, marks=pytest.mark.suite(name="slow"))])
def test_views_that_read_each_other(spark, names, count):
    a, b = names("a"), names("b")
    spark.sql(f"CREATE TEMPORARY VIEW {b} AS SELECT 1 AS id")
    spark.sql(f"CREATE TEMPORARY VIEW {a} AS SELECT id + 10 AS id FROM {b}")
    spark.sql(f"CREATE OR REPLACE TEMPORARY VIEW {b} AS SELECT id + 100 AS id FROM {a}")
    assert rows(spark, f"SELECT * FROM {b}") == [(111,)]
    assert rows(spark, f"SELECT * FROM {a}") == [(11,)]
    # Each view is replaced in turn by a query over the other one.
    values = {a: 11, b: 111}
    for i in range(count):
        view, other = (a, b) if i % 2 == 0 else (b, a)
        spark.sql(f"CREATE OR REPLACE TEMPORARY VIEW {view} AS SELECT id + 1 AS id FROM {other}")
        values[view] = values[other] + 1
    assert rows(spark, f"SELECT * FROM {a}") == [(values[a],)]
    assert rows(spark, f"SELECT * FROM {b}") == [(values[b],)]


@pytest.mark.parametrize("kind", ["sv", "dv"])
def test_view_keeps_the_inner_view_that_it_was_created_with(spark, names, kind):
    inner, view = names("inner"), names()
    spark.sql(f"CREATE TEMPORARY VIEW {inner} AS SELECT 1 AS id")
    if kind == "sv":
        spark.sql(f"CREATE TEMPORARY VIEW {view} AS SELECT * FROM {inner}")
    else:
        spark.table(inner).createOrReplaceTempView(view)
    spark.sql(f"CREATE OR REPLACE TEMPORARY VIEW {inner} AS SELECT 2 AS id")
    assert rows(spark, f"SELECT * FROM {view}") == [(1,)]
    spark.sql(f"DROP VIEW {inner}")
    assert rows(spark, f"SELECT * FROM {view}") == [(1,)]
