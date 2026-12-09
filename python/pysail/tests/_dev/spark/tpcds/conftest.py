# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import contextlib

import pytest

from pysail.testing._dev.spark.tpc import (
    SparseFileUnsupportedError,
    format_sparse_plan_snapshot,
    materialize_sparse_dataset,
    read_tpc_sql_statements,
    sparse_metadata_yaml_path,
)
from pysail.testing.spark.session import spark_connect_server

TPCDS_QUERIES = [f"q{x + 1}" for x in range(99)]
TPCDS_QUERY_IDS = [f"{x + 1:02}" for x in range(99)]


@pytest.fixture(scope="package")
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


@contextlib.contextmanager
def sparse_tpcds_views(spark, tmp_path_factory, scale_factor: int):
    data_dir = tmp_path_factory.mktemp(f"tpcds_sf{scale_factor}_sparse")
    try:
        dataset = materialize_sparse_dataset(data_dir, sparse_metadata_yaml_path("tpcds", scale_factor))
    except SparseFileUnsupportedError as err:
        pytest.skip(str(err))

    for table in dataset.tables:
        parquet_path = dataset.directory / f"{table}.parquet"
        spark.read.parquet(str(parquet_path)).createOrReplaceTempView(table)
    try:
        yield
    finally:
        for table in dataset.tables:
            spark.catalog.dropTempView(table)


def assert_tpcds_query_plan_matches_snapshot(spark, query: str, snapshot) -> None:
    for sql in read_tpc_sql_statements("tpcds", query):
        raw_plan = spark.sql(sql)._explain_string()  # noqa: SLF001
        assert "Physical plan error" not in raw_plan
        assert format_sparse_plan_snapshot(raw_plan) == snapshot
