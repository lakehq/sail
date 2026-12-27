# SPDX-License-Identifier: Apache-2.0

"""Sliding window frames for boolean and bitwise aggregates and `mode` on cluster workers.

The physical plan crosses the distributed codec, so this checks that workers decode
the Sail aggregate functions that support retraction, rather than the DataFusion
built-in functions with the same names.
"""

import pytest

from pysail.testing.spark.session import spark_connect_server, spark_session_factory

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail local-cluster mode")


@pytest.fixture(scope="module")
def local_cluster_spark():
    with (
        spark_connect_server(envs={"SAIL_MODE": "local-cluster"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        yield sessions.create()


def test_sliding_window_bool_bit_mode(local_cluster_spark):
    actual = local_cluster_spark.sql(
        """
        SELECT
          o,
          bool_and(o > 1) OVER (ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_and,
          bool_or(o > 1) OVER (ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_or,
          bit_and(o) OVER (ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS bit_and,
          bit_or(o) OVER (ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS bit_or,
          bit_xor(o) OVER (ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS bit_xor,
          mode(v) OVER (ORDER BY o ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS m
        FROM VALUES (1, 'a'), (2, 'a'), (3, 'b'), (4, 'b') AS t(o, v)
        ORDER BY o
        """
    )
    assert [tuple(row) for row in actual.collect()] == [
        (1, False, False, 1, 1, 1, "a"),
        (2, False, True, 0, 3, 3, "a"),
        (3, True, True, 2, 3, 1, "a"),
        (4, True, True, 0, 7, 7, "b"),
    ]


def test_window_filter_local_cluster(local_cluster_spark):
    actual = local_cluster_spark.sql(
        """
        SELECT
          id,
          sum(CAST(s AS INT)) FILTER (WHERE ok) OVER (
            PARTITION BY p ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING
          ) AS s_slide,
          mode(v) FILTER (WHERE ok) OVER (
            PARTITION BY p ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
          ) AS md,
          first_value(CAST(s AS INT)) FILTER (WHERE ok) OVER (
            PARTITION BY p ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING
          ) AS fv
        FROM VALUES
          (1, 1, '10', 'a', true),
          (2, 1, 'bad', 'b', false),
          (3, 1, '20', CAST(NULL AS STRING), true),
          (4, 1, '30', 'a', true),
          (5, 1, 'bad2', 'b', false)
        AS t(id, p, s, v, ok)
        ORDER BY id
        """
    )
    assert [tuple(row) for row in actual.collect()] == [
        (1, 10, "a", 10),
        (2, 30, "a", 10),
        (3, 50, "a", 20),
        (4, 50, "a", 20),
        (5, 30, "a", 30),
    ]
