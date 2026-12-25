# SPDX-License-Identifier: Apache-2.0

"""`approx_top_k` and related sketch functions on cluster workers.

The physical plan crosses the distributed codec, so these tests cover the paths that workers
run: the partial sketch states sent between workers, their merge in the final aggregation, and
the `approx_top_k_accumulate`, `approx_top_k_combine` and `approx_top_k_estimate` functions.
All counts are distinct so the expected results do not depend on the order of tied items.
"""

import pytest

from pysail.testing.spark.session import spark_connect_server, spark_session_factory

pytestmark = [
    pytest.mark.spark(skip_if_jvm=True, reason="Sail local-cluster mode"),
    pytest.mark.spark(version=">=4.1", reason="approx_top_k functions are available in Spark 4.1+"),
]


@pytest.fixture(scope="module")
def local_cluster_spark():
    with (
        spark_connect_server(envs={"SAIL_MODE": "local-cluster"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        yield sessions.create()


@pytest.fixture(scope="module")
def items(local_cluster_spark):
    spark = local_cluster_spark
    # group 1: a x 40, b x 30, c x 20, d x 10; group 2: x x 5, y x 3
    data = (
        [(1, "a")] * 40
        + [(1, "b")] * 30
        + [(1, "c")] * 20
        + [(1, "d")] * 10
        + [(2, "x")] * 5
        + [(2, "y")] * 3
        + [(2, None)] * 2
    )
    spark.createDataFrame(data, "g int, v string").repartition(4).createOrReplaceTempView("approx_top_k_items")
    yield spark
    spark.catalog.dropTempView("approx_top_k_items")


def pairs(array):
    return [(row["item"], row["count"]) for row in array]


def test_top_k_merges_partial_states(items):
    actual = items.sql("SELECT approx_top_k(v, 3) FROM approx_top_k_items").collect()[0][0]
    assert pairs(actual) == [("a", 40), ("b", 30), ("c", 20)]


def test_top_k_by_group_counts_nulls(items):
    actual = items.sql("SELECT g, approx_top_k(v, 3) FROM approx_top_k_items GROUP BY g ORDER BY g").collect()
    assert pairs(actual[0][1]) == [("a", 40), ("b", 30), ("c", 20)]
    assert pairs(actual[1][1]) == [("x", 5), ("y", 3), (None, 2)]


def test_accumulate_and_estimate(items):
    actual = items.sql(
        "SELECT approx_top_k_estimate(approx_top_k_accumulate(v, 100), 2) FROM approx_top_k_items"
    ).collect()[0][0]
    assert pairs(actual) == [("a", 40), ("b", 30)]


def test_combine_per_group_sketches(items):
    actual = items.sql(
        """
        SELECT approx_top_k_estimate(approx_top_k_combine(sketch, 100), 3)
        FROM (SELECT g, approx_top_k_accumulate(v) AS sketch FROM approx_top_k_items GROUP BY g)
        """
    ).collect()[0][0]
    assert pairs(actual) == [("a", 40), ("b", 30), ("c", 20)]
