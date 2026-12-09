# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import pytest

from pysail.tests._dev.spark.tpcds.conftest import (
    TPCDS_QUERIES,
    TPCDS_QUERY_IDS,
    assert_tpcds_query_plan_matches_snapshot,
    sparse_tpcds_views,
)


@pytest.fixture(scope="module", autouse=True)
def sparse_tpcds_tables(spark, tmp_path_factory):
    with sparse_tpcds_views(spark, tmp_path_factory, scale_factor=10000):
        yield


@pytest.mark.parametrize("query", TPCDS_QUERIES, ids=TPCDS_QUERY_IDS)
@pytest.mark.spark(skip_if_jvm=True, reason="different plans in JVM Spark")
@pytest.mark.yamlsnapshot(group="plan")
def test_tpcds_sf10000_query_plan(spark, query, snapshot):
    assert_tpcds_query_plan_matches_snapshot(spark, query, snapshot)
