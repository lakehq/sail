# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import datetime
from decimal import Decimal

import pyarrow.parquet as pq
import pytest

from pysail.testing._dev.spark.tpcds import (
    DEFAULT_SF3000_METADATA_YAML,
    PARQUET_MAGIC,
    SparseFileUnsupportedError,
    collapse_plan_file_groups,
    format_sparse_plan_snapshot,
    load_sparse_tpcds_catalog,
    materialize_sparse_tpcds_dataset,
    read_tpcds_sql_statements,
    summarize_physical_plan,
    synthesize_parquet_footer,
)


def test_materialize_sf3000_sparse_dataset_from_readable_yaml(tmp_path):
    try:
        dataset = materialize_sparse_tpcds_dataset(tmp_path)
    except SparseFileUnsupportedError as err:
        pytest.skip(str(err))

    assert dataset.scale_factor == 3000.0
    assert len(dataset.tables) == 25

    catalog = load_sparse_tpcds_catalog(DEFAULT_SF3000_METADATA_YAML)
    total_rows = 0
    total_allocated = 0
    for table, spec in catalog["tables"].items():
        parquet_file = tmp_path / f"{table}.parquet"
        assert parquet_file.is_file()

        st = parquet_file.stat()
        assert st.st_size > len(PARQUET_MAGIC)
        if hasattr(st, "st_blocks"):
            total_allocated += st.st_blocks * 512

        with parquet_file.open("rb") as f:
            assert f.read(4) == PARQUET_MAGIC
            f.seek(st.st_size - 4)
            assert f.read(4) == PARQUET_MAGIC

        pf = pq.ParquetFile(parquet_file)
        metadata = pf.metadata
        assert metadata.num_rows == spec["rows"]
        assert metadata.num_row_groups == spec["row_groups"]
        assert len(pf.schema_arrow) == len(spec["columns"])
        total_rows += metadata.num_rows

    assert total_rows == catalog["total_output_rows"]
    if total_allocated > 0:
        assert total_allocated < 128 * 1024 * 1024


def test_synthesize_parquet_footer_encodes_typed_statistics_and_distinct_count(tmp_path):
    custom_spec = {
        "rows": 100,
        "row_groups": 2,
        "columns": [
            {"name": "k_id", "type": "int32", "nullable": False, "field_id": 1},
            {"name": "state", "type": "string_view", "nullable": True, "field_id": 2},
            {"name": "sold_date", "type": "date32", "nullable": True, "field_id": 3},
            {"name": "price", "type": "decimal128(7, 2)", "nullable": True, "field_id": 4},
            {"name": "big_cost", "type": "decimal128(15, 2)", "nullable": True, "field_id": 5},
        ],
        "templates": [
            {
                "chunk_index": 0,
                "rows": 50,
                "columns": {
                    "k_id": {"compressed": 200, "uncompressed": 200, "dict_bytes": 40, "nulls": 0, "min": 1, "max": 50},
                    "state": {
                        "compressed": 120,
                        "uncompressed": 300,
                        "dict_bytes": 30,
                        "nulls": 5,
                        "distinct": 12,
                        "min": "AL",
                        "max": "WY",
                    },
                    "sold_date": {
                        "compressed": 100,
                        "uncompressed": 200,
                        "nulls": 0,
                        "min": "2000-01-01",
                        "max": "2000-12-31",
                    },
                    "price": {"compressed": 150, "uncompressed": 200, "nulls": 2, "min": "0.50", "max": "199.95"},
                    "big_cost": {
                        "compressed": 300,
                        "uncompressed": 400,
                        "nulls": 0,
                        "min": "-1000.25",
                        "max": "999999.99",
                    },
                },
            }
        ],
    }
    footer_offset, footer_bytes = synthesize_parquet_footer(custom_spec)
    out = tmp_path / "custom.parquet"
    with out.open("wb") as f:
        f.write(PARQUET_MAGIC)
        f.seek(footer_offset)
        f.write(footer_bytes)

    pf = pq.ParquetFile(out)
    assert pf.metadata.num_rows == 100
    assert pf.metadata.num_row_groups == 2
    rg0 = pf.metadata.row_group(0)
    assert rg0.column(0).statistics.min == 1
    assert rg0.column(0).statistics.max == 50
    assert rg0.column(1).statistics.min == "AL"
    assert rg0.column(1).statistics.max == "WY"
    assert rg0.column(1).statistics.null_count == 5
    assert rg0.column(1).statistics.distinct_count == 12
    assert rg0.column(2).statistics.min == datetime.date(2000, 1, 1)
    assert rg0.column(2).statistics.max == datetime.date(2000, 12, 31)
    assert rg0.column(3).statistics.min == Decimal("0.50")
    assert rg0.column(3).statistics.max == Decimal("199.95")
    assert rg0.column(4).statistics.min == Decimal("-1000.25")
    assert rg0.column(4).statistics.max == Decimal("999999.99")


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
