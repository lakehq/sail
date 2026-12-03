# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import pytest

from pysail.testing._dev.spark.tpcds import (
    SparseFileUnsupportedError,
    format_sparse_plan_snapshot,
    materialize_sparse_tpcds_dataset,
    read_tpcds_sql_statements,
)
from pysail.testing.spark.session import spark_connect_server


@pytest.fixture(scope="module")
def remote():
    with spark_connect_server(
        envs={
            "SAIL_MODE": "local",
            "SAIL_EXECUTION__DEFAULT_PARALLELISM": "256",
            "SAIL_EXECUTION__COLLECT_STATISTICS": "true",
            "SAIL_OPTIMIZER__ENABLE_JOIN_REORDER": "true",
            "SAIL_OPTIMIZER__ENABLE_JOIN_SWAP": "true",
            "SAIL_OPTIMIZER__PREFER_HASH_JOIN": "true",
        }
    ) as server:
        yield server.remote


@pytest.fixture(scope="module", autouse=True)
def sparse_tpcds_tables(spark, tmp_path_factory):
    data_dir = tmp_path_factory.mktemp("tpcds_sf3000_sparse")
    try:
        dataset = materialize_sparse_tpcds_dataset(data_dir)
    except SparseFileUnsupportedError as err:
        pytest.skip(str(err))

    for table in dataset.tables:
        parquet_path = dataset.directory / f"{table}.parquet"
        spark.read.parquet(str(parquet_path)).createOrReplaceTempView(table)
    yield
    for table in dataset.tables:
        spark.catalog.dropTempView(table)


@pytest.mark.parametrize("query", [f"q{x + 1}" for x in range(99)], ids=[f"{x + 1:02}" for x in range(99)])
@pytest.mark.spark(skip_if_jvm=True, reason="different plans in JVM Spark")
@pytest.mark.yamlsnapshot(group="plan")
def test_tpcds_sf3000_query_plan(spark, query, snapshot):
    for sql in read_tpcds_sql_statements(query):
        raw_plan = spark.sql(sql)._explain_string()  # noqa: SLF001
        assert "Physical plan error" not in raw_plan
        assert format_sparse_plan_snapshot(raw_plan) == snapshot
