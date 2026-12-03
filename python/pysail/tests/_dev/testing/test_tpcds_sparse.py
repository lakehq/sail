# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import json
import tarfile

import pyarrow.parquet as pq
import pytest

from pysail.testing._dev.spark.tpcds import (
    DEFAULT_SF3000_SPARSE_ARCHIVE,
    PARQUET_MAGIC,
    SparseFileUnsupportedError,
    collapse_plan_file_groups,
    format_sparse_plan_snapshot,
    materialize_sparse_tpcds_dataset,
    read_tpcds_sql_statements,
    summarize_physical_plan,
)


def test_materialize_sf3000_sparse_dataset_preserves_parquet_footers(tmp_path):
    try:
        dataset = materialize_sparse_tpcds_dataset(tmp_path)
    except SparseFileUnsupportedError as err:
        pytest.skip(str(err))

    assert dataset.scale_factor == 3000.0
    assert len(dataset.tables) == 25

    with tarfile.open(DEFAULT_SF3000_SPARSE_ARCHIVE, mode="r:xz") as tar:
        manifest_file = tar.extractfile("manifest.json")
        assert manifest_file is not None
        manifest = json.loads(manifest_file.read().decode("utf-8"))

    total_logical = 0
    total_allocated = 0
    for entry in manifest["tables"]:
        table = entry["table"]
        parquet_file = tmp_path / f"{table}.parquet"
        assert parquet_file.is_file()

        st = parquet_file.stat()
        assert st.st_size == entry["logical_bytes"]
        total_logical += st.st_size
        if hasattr(st, "st_blocks"):
            total_allocated += st.st_blocks * 512

        with parquet_file.open("rb") as f:
            assert f.read(4) == PARQUET_MAGIC
            f.seek(st.st_size - 4)
            assert f.read(4) == PARQUET_MAGIC

        metadata = pq.read_metadata(parquet_file)
        assert metadata.num_rows == entry["rows"]
        assert metadata.num_row_groups == entry["row_groups"]

    assert total_logical == manifest["total_logical_bytes"]
    if total_allocated > 0:
        assert total_allocated < 128 * 1024 * 1024


def test_collapse_plan_file_groups_handles_unsplit_and_ranged_layouts():
    raw = (
        "== Physical Plan ==\n"
        "DataSourceExec: file_groups={0 groups: []}, projection=[r_reason_sk], file_type=parquet\n"
        "DataSourceExec: file_groups={1 group: [[/tmp/tpcds/reason.parquet]]}, "
        "projection=[r_reason_sk], file_type=parquet\n"
        "DataSourceExec: file_groups={2 groups: "
        "[[C:\\tmp\\tpcds\\store_sales.parquet:4..1024, C:\\tmp\\tpcds\\store_sales.parquet:1024..2048], "
        "[/tmp/tpcds/store_sales.parquet:2048..4096]]}, projection=[ss_item_sk], file_type=parquet"
    )
    collapsed = collapse_plan_file_groups(raw)
    assert "file_groups={0 groups: []}" in collapsed
    assert "file_groups={1 group: [reason.parquet]}" in collapsed
    assert "file_groups={2 groups: [store_sales.parquet]}" in collapsed


def test_format_sparse_plan_snapshot_builds_summary_header():
    sample_plan = (
        "== Physical Plan ==\n"
        "SharedCteExec: ctes=[cte_a#0]\n"
        "  HashJoinExec: mode=Partitioned, join_type=Inner, on=[(k@0, k@0)]\n"
        "    RepartitionExec: partitioning=Hash([k@0], 256), input_partitions=256\n"
        "      SharedCteScanExec: cte=cte_a#0, projection=[0]\n"
        "    RepartitionExec: partitioning=Hash([k@0], 256), input_partitions=256\n"
        "      HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(d@0, d@0)]\n"
        "        DataSourceExec: file_groups={1 group: [[/tmp/x/date_dim.parquet]]}, "
        "projection=[d_date_sk], file_type=parquet\n"
        "        DataSourceExec: file_groups={256 groups: "
        "[[/tmp/x/store_sales.parquet:0..100], [/tmp/x/store_sales.parquet:100..200]]}, "
        "projection=[ss_sold_date_sk, ss_item_sk], file_type=parquet"
    )
    formatted = format_sparse_plan_snapshot(sample_plan)
    first_line = formatted.splitlines()[0]
    assert first_line == ("-- Summary: joins=2 (CollectLeft=1, Partitioned=1), hash_repartitions=2, shared_cte_scans=1")
    assert "file_groups={1 group: [date_dim.parquet]}" in formatted
    assert "file_groups={256 groups: [store_sales.parquet]}" in formatted
    assert summarize_physical_plan("== Physical Plan ==\n  EmptyExec") == (
        "-- Summary: joins=0, hash_repartitions=0, shared_cte_scans=0"
    )


def test_read_tpcds_sql_statements_handles_multi_statement_queries():
    assert len(read_tpcds_sql_statements("q1")) == 1
    assert len(read_tpcds_sql_statements("q14")) == 2
    assert len(read_tpcds_sql_statements("q23")) == 2
    assert len(read_tpcds_sql_statements("q24")) == 2
    assert len(read_tpcds_sql_statements("q39")) == 2
