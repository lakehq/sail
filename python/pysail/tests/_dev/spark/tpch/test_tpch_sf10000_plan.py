# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import pytest

from pysail.tests._dev.spark.tpch.conftest import (
    TPCH_QUERIES,
    TPCH_QUERY_IDS,
    assert_tpch_query_plan_matches_snapshot,
    sparse_tpch_views,
)


@pytest.fixture(scope="module", autouse=True)
def sparse_tpch_tables(spark, tmp_path_factory):
    with sparse_tpch_views(spark, tmp_path_factory, scale_factor=10000):
        yield


@pytest.mark.parametrize("query", TPCH_QUERIES, ids=TPCH_QUERY_IDS)
@pytest.mark.spark(skip_if_jvm=True, reason="different plans in JVM Spark")
@pytest.mark.yamlsnapshot(group="plan")
def test_tpch_sf10000_query_plan(spark, query, snapshot):
    assert_tpch_query_plan_matches_snapshot(spark, query, snapshot)
